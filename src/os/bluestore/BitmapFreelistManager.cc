// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "BitmapFreelistManager.h"

#include <bit>
#include "kv/KeyValueDB.h"
#include "os/kv.h"
#include "include/stringify.h"

#include "common/debug.h"
#include "common/strtol.h" // for strict_iecstrtoll()

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore
#undef dout_prefix
#define dout_prefix *_dout << "freelist "

using std::string;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::decode;
using ceph::encode;

// 用键覆盖区的设备字节起点生成可按地址排序的二进制键。
void make_offset_key(uint64_t offset, std::string *key)
{
  key->reserve(10);
  // 追加八字节大端整数，使字典序与无符号偏移顺序一致。
  _key_encode_u64(offset, key);
}

// 合并操作数中每个一位表示翻转一次对应块的占用状态。
struct XorMergeOperator : public KeyValueDB::MergeOperator {
  // 缺失键代表全空闲，零值与掩码异或的结果就是掩码本身。
  void merge_nonexistent(
    const char *rdata, size_t rlen, std::string *new_value) override {
    *new_value = std::string(rdata, rlen);
  }
  // 合并已有位图时只翻转掩码选中的位，同一位重复翻转两次会抵消。
  void merge(
    const char *ldata, size_t llen,
    const char *rdata, size_t rlen,
    std::string *new_value) override {
    // 两个值必须覆盖相同数量的块，长度不符说明布局不一致。
    ceph_assert(llen == rlen);
    // 先复制旧值，避免直接改写数据库提供的输入缓冲。
    *new_value = std::string(ldata, llen);
    // 逐字节合并，掩码中的零位保留原占用状态。
    for (size_t i = 0; i < rlen; ++i) {
      (*new_value)[i] ^= rdata[i];
    }
  }
  // We use each operator name and each prefix to construct the
  // overall RocksDB operator name for consistency check at open time.
  // 固定名称参与数据库打开时的合并规则一致性检查。
  const char *name() const override {
    return "bitwise_xor";
  }
};

// 由空闲表工厂在数据库打开前为位图前缀注册合并规则。
void BitmapFreelistManager::setup_merge_operator(KeyValueDB *db, string prefix)
{
  std::shared_ptr<XorMergeOperator> merge_op(new XorMergeOperator);
  // 将共享对象交给数据库，后续事务只需按该前缀提交掩码。
  db->set_merge_operator(prefix, merge_op);
}

// 分开保存布局与位图前缀，实际容量参数待创建或打开时填入。
BitmapFreelistManager::BitmapFreelistManager(CephContext* cct,
					     string meta_prefix,
					     string bitmap_prefix)
  : FreelistManager(cct),
    meta_prefix(meta_prefix),
    bitmap_prefix(bitmap_prefix),
    enumerate_bl_pos(0)
{
}

// 在调用方的创建事务中写入位图布局，并封住设备末尾的填充位。
int BitmapFreelistManager::create(uint64_t new_size, uint64_t granularity,
				  KeyValueDB::Transaction txn)
{
  // 每一位覆盖一个上层指定的分配单位，掩码对齐要求其为二次幂。
  bytes_per_block = granularity;
  ceph_assert(std::has_single_bit(bytes_per_block));
  // 丢弃不足一个完整块的设备尾部，避免分配越界。
  size = p2align(new_size, bytes_per_block);
  // 仅新建时读取每键位数，之后按保存的布局解释旧值。
  blocks_per_key = cct->_conf->bluestore_freelist_blocks_per_key;

  // 在生成第一条翻转记录前准备好键跨度和掩码。
  _init_misc();

  // 按完整键补齐位数，实际设备边界仍由字节容量决定。
  blocks = size_2_block_count(size);
  // 仅最后一键超出真实容量时需要额外的占用标记。
  if (blocks * bytes_per_block > size) {
    dout(10) << __func__ << " rounding blocks up from 0x" << std::hex << size
	     << " to 0x" << (blocks * bytes_per_block)
	     << " (0x" << blocks << " blocks)" << std::dec << dendl;
    // set past-eof blocks as allocated
    // 新位图默认全零，一次翻转即可把设备外的块标成占用。
    _xor(size, blocks * bytes_per_block - size, txn);
  }
  dout(1) << __func__
	   << " size 0x" << std::hex << size
	   << " bytes_per_block 0x" << bytes_per_block
	   << " blocks 0x" << blocks
	   << " blocks_per_key 0x" << blocks_per_key
	   << std::dec << dendl;
  {
    bufferlist bl;
    // 将单块字节数编码进布局前缀，供挂载时把位号还原为偏移。
    encode(bytes_per_block, bl);
    txn->set(meta_prefix, "bytes_per_block", bl);
  }
  {
    bufferlist bl;
    // 固化每键位数，防止配置变化改变已有键的解读方式。
    encode(blocks_per_key, bl);
    txn->set(meta_prefix, "blocks_per_key", bl);
  }
  {
    bufferlist bl;
    // 单独保存补齐后的覆盖块数，不能用它替代设备容量。
    encode(blocks, bl);
    txn->set(meta_prefix, "blocks", bl);
  }
  {
    bufferlist bl;
    // 保存不含填充的字节边界，供枚举与后续扩容比较。
    encode(size, bl);
    txn->set(meta_prefix, "size", bl);
  }
  // 成功仅指已构造事务内容，提交由创建方负责。
  return 0;
}

// 在一笔事务内撤销旧尾部填充、设置新填充并更新容量记录。
int BitmapFreelistManager::_expand(uint64_t old_size, KeyValueDB* db)
{
  // 成员中存放目标容量，参数须是严格更小的旧边界。
  ceph_assert(old_size < size);
  ceph_assert(std::has_single_bit(bytes_per_block));

  KeyValueDB::Transaction txn;
  // 这里自行取得事务，以便尾部位图和容量字段一起提交。
  txn = db->get_transaction();

  // 按旧容量推算旧末键覆盖范围，不能直接使用目标块数。
  auto blocks0 = size_2_block_count(old_size);
  // 原容量恰好占满整键时没有旧填充需要撤销。
  if (blocks0 * bytes_per_block > old_size) {
    dout(10) << __func__ << " rounding1 blocks up from 0x" << std::hex
             << old_size << " to 0x" << (blocks0 * bytes_per_block)
	     << " (0x" << blocks0 << " blocks)" << std::dec << dendl;
    // reset past-eof blocks to unallocated
    // 翻回旧填充的全部占用位，仍在新边界外的部分稍后会再次翻转。
    _xor(old_size, blocks0 * bytes_per_block - old_size, txn);
  }

  // 按整块确定新容量，再单独计算位图所需的完整键覆盖量。
  size = p2align(size, bytes_per_block);
  blocks = size_2_block_count(size);

  // 新末键未占满时才需要补设占用位。
  if (blocks * bytes_per_block > size) {
    dout(10) << __func__ << " rounding2 blocks up from 0x" << std::hex
             << size << " to 0x" << (blocks * bytes_per_block)
	     << " (0x" << blocks << " blocks)" << std::dec << dendl;
    // set past-eof blocks as allocated
    // 即使新旧边界同在一键，重叠填充区也会因两次翻转保持原状。
    _xor(size, blocks * bytes_per_block - size, txn);
  }

  dout(10) << __func__
	   << " size 0x" << std::hex << size
	   << " bytes_per_block 0x" << bytes_per_block
	   << " blocks 0x" << blocks
	   << " blocks_per_key 0x" << blocks_per_key
	   << std::dec << dendl;
  {
    bufferlist bl;
    // 更新补齐后的总位数，每位粒度和每键位数沿用旧布局。
    encode(blocks, bl);
    txn->set(meta_prefix, "blocks", bl);
  }
  {
    bufferlist bl;
    // 写入真实字节边界，后续同步以此判断数据库是否已经扩展。
    encode(size, bl);
    txn->set(meta_prefix, "size", bl);
  }
  // 调用同步提交接口但未检查其返回码，后面的零值不传递提交失败。
  db->submit_transaction_sync(txn);

  return 0;
}

// 在线扩容先保存旧容量，再以成员值传递目标边界。
int BitmapFreelistManager::expand(uint64_t new_size, KeyValueDB* db){
  // 相同大小直接返回，避免再次翻转原来的尾部填充。
  if (new_size == size){
    return 0;
  }
  // 先保留旧值供撤销填充使用，更新成员后没有回滚分支。
  uint64_t old_size = size;
  size = new_size;
  // 内部扩容会检查增长方向并按完整块校正目标大小。
  return _expand(old_size ,db);
}

// 只取数据库里的设备容量，与外部记录比较时不覆盖其他字段。
int BitmapFreelistManager::read_size_meta_from_db(KeyValueDB* kvdb,
  uint64_t* res)
{
  bufferlist v;
  // 在布局前缀中读取单个二进制容量值。
  int r = kvdb->get(meta_prefix, "size", &v);
  // 所有负返回都在这里折算为缺少记录，上层同步要求读取成功。
  if (r < 0) {
    derr << __func__ << " missing size meta in DB" << dendl;
    return -ENOENT;
  } else {
    // 按创建时的编码还原字节容量，交由调用方判断新旧关系。
    auto p = v.cbegin();
    decode(*res, p);
    r = 0;
  }
  return r;
}

// 从数据库逐项恢复旧版空闲表布局，供缺少外部参数或容量落后时使用。
void BitmapFreelistManager::_load_from_db(KeyValueDB* kvdb)
{
  // 把迭代范围限制在布局前缀，避免把位图内容当成元数据。
  KeyValueDB::Iterator it = kvdb->get_iterator(meta_prefix);
  // 从空键的下界开始，覆盖此前缀下的全部字段。
  it->lower_bound(string());

  // load meta
  // 每轮解码一个已知字段，字段顺序不影响赋值。
  while (it->valid()) {
    string k = it->key();
    // 恢复单个位图块对应的物理字节数。
    if (k == "bytes_per_block") {
      bufferlist bl = it->value();
      auto p = bl.cbegin();
      decode(bytes_per_block, p);
      dout(10) << __func__ << " bytes_per_block 0x" << std::hex
        << bytes_per_block << std::dec << dendl;
    // 恢复含末键填充的覆盖块数。
    } else if (k == "blocks") {
      bufferlist bl = it->value();
      auto p = bl.cbegin();
      decode(blocks, p);
      dout(10) << __func__ << " blocks 0x" << std::hex << blocks << std::dec
        << dendl;
    // 恢复有效设备上界，扫描不能把补齐位当成可用空间。
    } else if (k == "size") {
      bufferlist bl = it->value();
      auto p = bl.cbegin();
      decode(size, p);
      dout(10) << __func__ << " size 0x" << std::hex << size << std::dec
        << dendl;
    // 恢复每个键值中的位数，以便随后重算键跨度。
    } else if (k == "blocks_per_key") {
      bufferlist bl = it->value();
      auto p = bl.cbegin();
      decode(blocks_per_key, p);
      dout(10) << __func__ << " blocks_per_key 0x" << std::hex << blocks_per_key
        << std::dec << dendl;
    } else {
      // 未识别的字段仅记录错误，不终止其余字段的读取。
      derr << __func__ << " unrecognized meta " << k << dendl;
    }
    // 无论字段是否识别都前进到下一条。
    it->next();
  }
}


// 打开时先确定布局来源，再根据只读标志核对容量。
int BitmapFreelistManager::init(KeyValueDB *kvdb, bool db_in_read_only,
  std::function<int(const std::string&, std::string*)> cfg_reader)
{
  dout(1) << __func__ << dendl;
  // 优先通过 BlueStore 的元数据读取回调取出文本参数。
  int r = _read_cfg(cfg_reader);
  // 任一字段读取或解析失败都会改走旧版数据库路径。
  if (r != 0) {
    dout(1) << __func__ << " fall back to legacy meta repo" << dendl;
    // 按数据库实际存在的键逐个覆盖成员，未检查四项是否齐全。
    _load_from_db(kvdb);
  }
  // 此时尚未调用下方的掩码初始化，若同步触发尾部翻转需留意这一依赖。
  _sync(kvdb, db_in_read_only);

  dout(10) << __func__ << std::hex
	   << " size 0x" << size
	   << " bytes_per_block 0x" << bytes_per_block
	   << " blocks 0x" << blocks
	   << " blocks_per_key 0x" << blocks_per_key
	   << std::dec << dendl;
  // 最终采用的块粒度与每键块数决定所有派生值。
  _init_misc();
  return 0;
}

// 按固定键表逐个读取外部布局参数，首个错误即结束本次尝试。
int BitmapFreelistManager::_read_cfg(
  std::function<int(const std::string&, std::string*)> cfg_reader)
{
  dout(1) << __func__ << dendl;

  string err;

  // 四个文本键与导出元数据时写入的名称一一对应。
  const size_t key_count = 4;
  string keys[key_count] = {
    "bfm_size",
    "bfm_blocks",
    "bfm_bytes_per_block",
    "bfm_blocks_per_key"};
  // 同下标指针指向要更新的成员，读取过程直接写入实例。
  uint64_t* vals[key_count] = {
    &size,
    &blocks,
    &bytes_per_block,
    &blocks_per_key};

  // 依次读取容量、覆盖块数和两种粒度。
  for (size_t i = 0; i < key_count; i++) {
    string val;
    // 由上层决定元数据读取位置，本层只处理返回的文本。
    int r = cfg_reader(keys[i], &val);
    // 读取成功后仍须检查严格数值解析结果。
    if (r == 0) {
      *(vals[i]) = strict_iecstrtoll(val, &err);
      // 解析错误统一返回参数错误，初始化方将尝试数据库副本。
      if (!err.empty()) {
        derr << __func__ << " Failed to parse - "
          << keys[i] << ":" << val
          << ", error: " << err << dendl;
        return -EINVAL;
      }
    } else {
      // this is expected for legacy deployed OSDs
      dout(0) << __func__ << " " << keys[i] << " not found in bdev meta" << dendl;
      // 读取失败原样返回，旧部署缺少这些键时也走此分支。
      return r;
    }
  }

  return 0;
}

// 为已确定的位图布局生成按块和按键寻址所需的常量。
void BitmapFreelistManager::_init_misc()
{
  // 每八个块占一个缓冲字节，整键掩码的每一位都要置一。
  bufferptr z(blocks_per_key >> 3);
  memset(z.c_str(), 0xff, z.length());
  // 先丢弃原缓冲再挂入新值，保持操作数恰好一个键长。
  all_set_bl.clear();
  all_set_bl.append(z);

  // 二次幂块长减一覆盖块内偏移，取反后保留块基址。
  block_mask = ~(bytes_per_block - 1);

  // 用每块字节数乘每键位数得到设备跨度，按位取基址要求跨度为二次幂。
  bytes_per_key = bytes_per_block * blocks_per_key;
  key_mask = ~(bytes_per_key - 1);
  dout(10) << __func__ << std::hex << " bytes_per_key 0x" << bytes_per_key
	   << ", key_mask 0x" << key_mask << std::dec
	   << dendl;
}

// 外部同步入口固定按只读方式核对，不会主动补写较小的数据库容量。
void BitmapFreelistManager::sync(KeyValueDB* kvdb)
{
  _sync(kvdb, true);
}

// 根据数据库容量、当前容量和写权限选择同步方向。
void BitmapFreelistManager::_sync(KeyValueDB* kvdb, bool read_only)
{
  dout(10) << __func__ << " checks if size sync is needed" << dendl;
  uint64_t size_db = 0;
  // 先单独读取数据库边界，保留外部读取的目标容量供比较。
  int r = read_size_meta_from_db(kvdb, &size_db);
  // 容量读取失败触发断言，不能当作空设备继续扩容。
  ceph_assert(r >= 0);
  // 只有可写且数据库记录较小时才把外部扩容结果补入数据库。
  if (!read_only && size_db < size) {
    dout(1) << __func__ << " committing new size 0x" << std::hex << size
      << std::dec << dendl;
    // 传入数据库中仍生效的旧边界，供内部撤销原填充。
    r = _expand(size_db, kvdb);
    ceph_assert(r == 0);
  // 数据库容量更大时即使只读也采用它，避免内存视图退回旧容量。
  } else if (size_db > size) {
    // this might hapen when OSD passed the following sequence:
    // upgrade -> downgrade -> expand -> upgrade
    // One needs to run expand once again to syncup
    dout(1) << __func__ << " fall back to legacy meta repo" << dendl;
    // 整套重新载入，令覆盖块数与较大的容量来自同一来源。
    _load_from_db(kvdb);
  }
}

// 此实现关闭时没有私有待写批次，位图更新随传入的事务提交。
void BitmapFreelistManager::shutdown()
{
  dout(1) << __func__ << dendl;
}

// 放弃当前枚举会话，让下一次读取重新定位到首键。
void BitmapFreelistManager::enumerate_reset()
{
  // 与单次取段共用锁，避免遍历中途清掉迭代器或位图缓冲。
  std::lock_guard l(lock);
  // 基址和位号同时归零是首次读取的判据。
  enumerate_offset = 0;
  enumerate_bl_pos = 0;
  // 清掉缓存值并释放数据库迭代器，避免继续使用旧位置。
  enumerate_bl.clear();
  enumerate_p.reset();
}

// 从指定位开始寻找第一个零位，对应空闲段的起点。
int get_next_clear_bit(bufferlist& bl, int start)
{
  const char *p = bl.c_str();
  // 按缓冲字节数换算可检查的总位数。
  int bits = bl.length() << 3;
  // 每轮只检查一个块，当前字节内按低位到高位扫描。
  while (start < bits) {
    // byte = start / 8 (or start >> 3)
    // bit = start % 8 (or start & 7)
    unsigned char byte_mask = 1 << (start & 7);
    // 当前掩码位未置位即找到可用块，返回键内位号。
    if ((p[start >> 3] & byte_mask) == 0) {
      return start;
    }
    ++start;
  }
  // 本键剩余部分全被占用，调用者需转向后续键。
  return -1; // not found
}

// 从当前位起查找首个占用块，用作空闲段的排他右端。
int get_next_set_bit(bufferlist& bl, int start)
{
  const char *p = bl.c_str();
  int bits = bl.length() << 3;
  // 逐位推进到本键末尾，字节号与字节内位号分别计算。
  while (start < bits) {
    int which_byte = start / 8;
    int which_bit = start % 8;
    unsigned char byte_mask = 1 << which_bit;
    // 命中一位即停止，该块本身不能计入空闲长度。
    if (p[which_byte] & byte_mask) {
      return start;
    }
    ++start;
  }
  // 未找到占用位时空闲区可能延伸到后续键或设备末尾。
  return -1; // not found
}

// 从共享游标恢复扫描，跨越缺失键拼出下一段连续空闲范围。
bool BitmapFreelistManager::enumerate_next(KeyValueDB *kvdb, uint64_t *offset, uint64_t *length)
{
  // 锁只覆盖一次取段，多个调用者不会各自得到独立的扫描进度。
  std::lock_guard l(lock);

  // initial base case is a bit awkward
  // 两项都为零时才重新开迭代器，首块占用保证有效起点不会停在零位。
  if (enumerate_offset == 0 && enumerate_bl_pos == 0) {
    dout(10) << __func__ << " start" << dendl;
    // 按位图前缀从最小键开始，键序对应设备地址顺序。
    enumerate_p = kvdb->get_iterator(bitmap_prefix);
    enumerate_p->lower_bound(string());
    // we assert that the first block is always allocated; it's true,
    // and it simplifies our lives a bit.
    // 首键必须存在，创建时预留的设备头部使这个前提成立。
    ceph_assert(enumerate_p->valid());
    string k = enumerate_p->key();
    const char *p = k.c_str();
    // 解出当前键覆盖区的字节基址，同时缓存其占用位。
    _key_decode_u64(p, &enumerate_offset);
    enumerate_bl = enumerate_p->value();
    // 要求首键从零开始且第一位已占用，缺失头部不能按普通空洞处理。
    ceph_assert(enumerate_offset == 0);
    ceph_assert(get_next_set_bit(enumerate_bl, 0) == 0);
  }

  // 已经返回最后一段时不再移动数据库迭代器。
  if (enumerate_offset >= size) {
    dout(10) << __func__ << " end" << dendl;
    return false;
  }

  // skip set bits to find offset
  // 先跳过连续占用块，直到遇到零位或没有存储记录的键。
  while (true) {
    // 从上次停下的位号继续，已返回的空闲前缀不会再次输出。
    enumerate_bl_pos = get_next_clear_bit(enumerate_bl, enumerate_bl_pos);
    // 非负位号表示在当前值内找到起点。
    if (enumerate_bl_pos >= 0) {
      // 输出的是设备字节偏移，不能直接把键内位号交给分配器。
      *offset = _get_offset(enumerate_offset, enumerate_bl_pos);
      dout(30) << __func__ << " found clear bit, key 0x" << std::hex
	       << enumerate_offset << " bit 0x" << enumerate_bl_pos
	       << " offset 0x" << *offset
	       << std::dec << dendl;
      break;
    }
    dout(30) << " no more clear bits in 0x" << std::hex << enumerate_offset
	     << std::dec << dendl;
    // 当前键余下全忙，前进到下一个实际存在的键并丢弃旧值。
    enumerate_p->next();
    enumerate_bl.clear();
    // 后面再无记录时，先把下一键基址当作可能的尾部空闲起点。
    if (!enumerate_p->valid()) {
      enumerate_offset += bytes_per_key;
      enumerate_bl_pos = 0;
      // 是否仍在容量内由下方尾段分支决定。
      *offset = _get_offset(enumerate_offset, enumerate_bl_pos);
      break;
    }
    string k = enumerate_p->key();
    const char *p = k.c_str();
    // 覆盖当前基址前先保存紧邻下一键的预期位置。
    uint64_t next = enumerate_offset + bytes_per_key;
    // 加载实际后继并把扫描位号重置到该值开头。
    _key_decode_u64(p, &enumerate_offset);
    enumerate_bl = enumerate_p->value();
    enumerate_bl_pos = 0;
    // 实际基址更大意味着中间键缺失，按全零位图解释。
    if (enumerate_offset > next) {
      dout(30) << " no key at 0x" << std::hex << next << ", got 0x"
	       << enumerate_offset << std::dec << dendl;
      // 从首个缺失键开始计长，同时保留已读后继供寻找右端。
      *offset = next;
      break;
    }
  }

  // skip clear bits to find the end
  uint64_t end = 0;
  // 已有空闲起点时，在剩余记录中寻找首个占用位。
  if (enumerate_p->valid()) {
    while (true) {
      // 跨键继续找一位，缺失键和全零键都不会截断连续空闲区。
      enumerate_bl_pos = get_next_set_bit(enumerate_bl, enumerate_bl_pos);
      // 找到占用块时用其起点作为本段尾后偏移。
      if (enumerate_bl_pos >= 0) {
	end = _get_offset(enumerate_offset, enumerate_bl_pos);
	dout(30) << __func__ << " found set bit, key 0x" << std::hex
		 << enumerate_offset << " bit 0x" << enumerate_bl_pos
		 << " offset 0x" << end << std::dec
		 << dendl;
	// 将右端限制在设备内完整块的末尾，排除末键补齐范围。
	end = std::min(get_alloc_units() * bytes_per_block, end);
	// 以字节差返回长度，游标留在占用位供下次跳过。
	*length = end - *offset;
        dout(10) << __func__ << std::hex << " 0x" << *offset << "~" << *length
		 << std::dec << dendl;
	return true;
      }
      dout(30) << " no more set bits in 0x" << std::hex << enumerate_offset
	       << std::dec << dendl;
      // 当前键没有占用位，保留原空闲起点并移到下一个实际键。
      enumerate_p->next();
      enumerate_bl.clear();
      enumerate_bl_pos = 0;
      // 迭代器耗尽时交由尾段分支按设备边界收尾。
      if (!enumerate_p->valid()) {
	break;
      }
      string k = enumerate_p->key();
      const char *p = k.c_str();
      // 直接跳到实际后继的基址，跨过的缺失键自然计入空闲长度。
      _key_decode_u64(p, &enumerate_offset);
      enumerate_bl = enumerate_p->value();
    }
  }

  // 没有后续占用位且仍在设备内时，最后一段一直延伸至有效上界。
  if (enumerate_offset < size) {
    end = get_alloc_units() * bytes_per_block;
    *length = end - *offset;
    dout(10) << __func__ << std::hex << " 0x" << *offset << "~" << *length
	     << std::dec << dendl;
    // 记录结束哨兵，下一次取段直接返回假值。
    enumerate_offset = size;
    enumerate_bl_pos = blocks_per_key;
    return true;
  }

  dout(10) << __func__ << " end" << dendl;
  // 若最后一个全忙键已覆盖设备末尾，则没有尾部空闲段可交付。
  return false;
}

void BitmapFreelistManager::dump(KeyValueDB *kvdb)
{
  enumerate_reset();
  uint64_t offset, length;
  while (enumerate_next(kvdb, &offset, &length)) {
    dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
	     << std::dec << dendl;
  }
}

// 将已由内存分配器选定的整块范围记入上层键值事务。
void BitmapFreelistManager::allocate(
  uint64_t offset, uint64_t length,
  KeyValueDB::Transaction txn)
{
  dout(10) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << std::dec << dendl;
  // 空管理器模式跳过日常位图更新，不能据此推断内存分配失败。
  if (!is_null_manager()) {
    // 原位应为空闲，翻转后表示占用，本函数不负责提交事务。
    _xor(offset, length, txn);
  }
}

// 为上层确认释放的区间追加持久位图变更。
void BitmapFreelistManager::release(
  uint64_t offset, uint64_t length,
  KeyValueDB::Transaction txn)
{
  dout(10) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << std::dec << dendl;
  // 仅启用位图记账时才写掩码，内存复用由事务收尾路径另行安排。
  if (!is_null_manager()) {
    // 同样使用异或，重复释放同一块会把位再次翻回占用。
    _xor(offset, length, txn);
  }
}

// 按键切分非空字节区间，为每个受影响的键构造等长异或掩码。
void BitmapFreelistManager::_xor(
  uint64_t offset, uint64_t length,
  KeyValueDB::Transaction txn)
{
  // must be block aligned
  // 起点与长度均须是完整块的倍数，禁止翻转部分块。
  ceph_assert((offset & block_mask) == offset);
  ceph_assert((length & block_mask) == length);

  // 用首字节和最后一个有效字节定位键，长度必须非零。
  uint64_t first_key = offset & key_mask;
  uint64_t last_key = (offset + length - 1) & key_mask;
  dout(20) << __func__ << " first_key 0x" << std::hex << first_key
	   << " last_key 0x" << last_key << std::dec << dendl;

  // 首尾在同一键时只需一次合并，避免重复覆盖共同部分。
  if (first_key == last_key) {
    // 缓冲长度按每键位数换算，先清零以保留请求外的原状态。
    bufferptr p(blocks_per_key >> 3);
    p.zero();
    // 取键内字节偏移除以粒度，得到两端都包含的位号。
    unsigned s = (offset & ~key_mask) / bytes_per_block;
    unsigned e = ((offset + length - 1) & ~key_mask) / bytes_per_block;
    // 从首位翻到末位，低三位选择字节内的掩码。
    for (unsigned i = s; i <= e; ++i) {
      p[i >> 3] ^= 1ull << (i & 7);
    }
    string k;
    // 以覆盖区基址编码键，不能使用请求在键内的实际起点。
    make_offset_key(first_key, &k);
    bufferlist bl;
    // 把局部掩码交给缓冲链，供事务作为完整键长的操作数使用。
    bl.append(p);
    dout(30) << __func__ << " 0x" << std::hex << first_key << std::dec << ": ";
    bl.hexdump(*_dout, false);
    *_dout << dendl;
    // 这里只向写批次追加合并记录，原位图由数据库合并算子解释。
    txn->merge(bitmap_prefix, k, bl);
  } else {
    // first key
    {
      // 跨键时先为首键建立掩码，保留起点之前的位。
      bufferptr p(blocks_per_key >> 3);
      p.zero();
      // 起点落在首键内部，右端则取每键位数作为排他边界。
      unsigned s = (offset & ~key_mask) / bytes_per_block;
      unsigned e = blocks_per_key;
      // 从起始块一直翻转到首键最后一位。
      for (unsigned i = s; i < e; ++i) {
	p[i >> 3] ^= 1ull << (i & 7);
      }
      string k;
      // 首键仍使用对齐后的字节基址作为数据库键。
      make_offset_key(first_key, &k);
      bufferlist bl;
      bl.append(p);
      dout(30) << __func__ << " 0x" << std::hex << first_key << std::dec << ": ";
      bl.hexdump(*_dout, false);
      *_dout << dendl;
      // 先记录首键后缀，再将游标推进一个完整的设备跨度。
      txn->merge(bitmap_prefix, k, bl);
      first_key += bytes_per_key;
    }
    // middle keys
    // 严格早于尾键的中间键全部被覆盖，相邻两键时循环为空。
    while (first_key < last_key) {
      string k;
      // 每轮按当前基址生成新的键名。
      make_offset_key(first_key, &k);
      dout(30) << __func__ << " 0x" << std::hex << first_key << std::dec
      	 << ": ";
      all_set_bl.hexdump(*_dout, false);
      *_dout << dendl;
      // 完整覆盖时复用全一掩码，一次合并翻转整键。
      txn->merge(bitmap_prefix, k, all_set_bl);
      // 按设备覆盖跨度推进，不能按掩码的缓冲长度推进。
      first_key += bytes_per_key;
    }
    // 循环退出后恰好落在尾键，避免漏键或重复处理。
    ceph_assert(first_key == last_key);
    {
      // 尾键从零掩码开始，保留请求终点之后的原状态。
      bufferptr p(blocks_per_key >> 3);
      p.zero();
      // 最后一个有效字节决定末位，恰逢键边界时仍属于前一键。
      unsigned e = ((offset + length - 1) & ~key_mask) / bytes_per_block;
      // 从尾键第一位翻到目标末位，包含末位本身。
      for (unsigned i = 0; i <= e; ++i) {
	p[i >> 3] ^= 1ull << (i & 7);
      }
      string k;
      // 此时游标已等于尾键基址，沿用相同的大端编码。
      make_offset_key(first_key, &k);
      bufferlist bl;
      bl.append(p);
      dout(30) << __func__ << " 0x" << std::hex << first_key << std::dec << ": ";
      bl.hexdump(*_dout, false);
      *_dout << dendl;
      // 尾键前缀与此前各键进入同一事务，提交时机由上层控制。
      txn->merge(bitmap_prefix, k, bl);
    }
  }
}

// 把目标字节容量换算成按整键补齐的覆盖块数。
uint64_t BitmapFreelistManager::size_2_block_count(uint64_t target_size) const
{
  // 先只计完整块，末尾不足一块的字节不贡献位数。
  auto target_blocks = target_size / bytes_per_block;
  // 仅有余块时才补一键，整除时不能再多算一个整键。
  if (target_blocks / blocks_per_key * blocks_per_key != target_blocks) {
    target_blocks = (target_blocks / blocks_per_key + 1) * blocks_per_key;
  }
  return target_blocks;
}

// 导出供 BlueStore 写入外部元数据的文本键值，不直接修改当前布局。
void BitmapFreelistManager::get_meta(
  uint64_t target_size,
  std::vector<std::pair<string, string>>* res) const
{
  // 零目标表示读取现有覆盖块数与有效容量。
  if (target_size == 0) {
    res->emplace_back("bfm_blocks", stringify(blocks));
    res->emplace_back("bfm_size", stringify(size));
  } else {
    // 指定目标时先截到整块，再按整键推算扩容后的覆盖位数。
    target_size = p2align(target_size, bytes_per_block);
    auto target_blocks = size_2_block_count(target_size);

    // 生成目标容量对应的两项记录，当前实例仍保留原容量。
    res->emplace_back("bfm_blocks", stringify(target_blocks));
    res->emplace_back("bfm_size", stringify(target_size));
  }
  // 扩容不改变每位粒度或每键位数，两种导出路径都附上这两项。
  res->emplace_back("bfm_bytes_per_block", stringify(bytes_per_block));
  res->emplace_back("bfm_blocks_per_key", stringify(blocks_per_key));
}

// 校验最小分配是否能由持久位图精确表示。
bool BitmapFreelistManager::validate(uint64_t min_alloc_size) const
{
  bool ret = true;
  // 读出位图粒度，两种单位都必须非零才能进行整除检查。
  auto my_alloc_size = get_alloc_size();
  ceph_assert(my_alloc_size);
  ceph_assert(min_alloc_size);
  // 启用记账时最小分配不能小于一位，也不能留下不足一位的余数。
  if (!is_null_manager() &&
       ((min_alloc_size < my_alloc_size) || (min_alloc_size % my_alloc_size))) {
    derr << __func__ << " inconsistent alloc units:" << std::hex
         << "0x" << get_alloc_size() << " vs. 0x" << min_alloc_size
         << std::dec << dendl;
    // 返回不兼容结果，由 BlueStore 打开路径决定如何终止。
    ret = false;
  }
  return ret;
}
