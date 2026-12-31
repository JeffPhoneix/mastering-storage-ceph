// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <algorithm>
#include "bluefs_types.h"
#include "BlueFS.h"
#include "common/Formatter.h"
#include "include/byteorder.h"
#include "include/denc.h"
#include "include/encoding.h"
#include "include/uuid.h"
#include "include/stringify.h"

using std::list;
using std::ostream;

using ceph::bufferlist;
using ceph::Formatter;

// bluefs_extent_t
void bluefs_extent_t::dump(Formatter *f) const
{
  f->dump_unsigned("offset", offset);
  f->dump_unsigned("length", length);
  f->dump_unsigned("bdev", bdev);
}

list<bluefs_extent_t> bluefs_extent_t::generate_test_instances()
{
  list<bluefs_extent_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().offset = 1;
  ls.back().length = 2;
  ls.back().bdev = 1;
  return ls;
}

ostream& operator<<(ostream& out, const bluefs_extent_t& e)
{
  return out << (int)e.bdev << ":0x" << std::hex << e.offset << "~" << e.length
	     << std::dec;
}

// 按设备字节范围推算两种对齐方案，当前 BlueFS::_init_alloc 另行直接填写头段和普通尾段。
bluefs_locked_extents_t::bluefs_locked_extents_t(uint64_t head_reserved,
  uint64_t full_size, uint64_t alloc_size)
{
  // Calculating three extents which are potential candidates for locking:
  // [start, end]
  // - head: [reserved, p2nphase(reserved, alloc_size)]
  // - gray_tail: an area which should be locked if head becomes void
  // - tail: [p2align(full_size, alloc_size), full_size]
  // Final decision whether locked extents to be maintained is made after
  // BlueFS replay depending on existing allocations.
  // This class performs that recalculation on  reset_intercepted() calls
  // which indicate existing allocations to it.
  //

  // 设备前缀已经保留，头段只覆盖前缀之后到下一个分配边界的空隙。
  head_offset = head_reserved;
  // 分配粒度须为二的幂，前缀已对齐时无需再扣头段。
  head_length = p2nphase(head_reserved, alloc_size);
  // 有保留前缀时，另算从前缀末端直接开始分配会留下的尾段。
  if (head_reserved) {
    // 非空前缀必须小于设备容量，才能从剩余字节数推算整单元数。
    ceph_assert(full_size > head_reserved);
    // 先从可用长度中截出整数个分配单元，再加回前缀得到设备偏移。
    uint64_t gray_free_end = p2align(full_size - head_reserved, alloc_size);
    gray_free_end += head_reserved;
    // 剩余空间恰好整除时，备用尾段保持为空。
    if (gray_free_end < full_size) {
      gray_tail_offset = gray_free_end;
      gray_tail_length = full_size - gray_free_end;
    }
  }
  // 普通方案以设备零点为对齐原点，和备用方案的起点可能不同。
  uint64_t free_end = p2align(full_size, alloc_size);
  // 仅把最后一个不完整单元中实际存在的字节列为候选。
  if (free_end < full_size) {
    tail_offset = free_end;
    tail_length = full_size - free_end;
  }
}

// 挂载重放后，调用者已按设备选好候选集，用现存文件段排除冲突。
void bluefs_locked_extents_t::reset_intersected(const bluefs_extent_t& e)
{
  // 两个半开区间只碰到端点时不冲突，有重叠则撤销整个头段候选。
  if (e.offset < head_end() && e.end() > head_offset) {
    head_offset = 0;
    head_length = 0;
  }
  // 两种尾段可能同时被同一笔分配覆盖，必须分别检查。
  if (e.offset < gray_tail_end() && e.end() > gray_tail_offset) {
    gray_tail_offset = 0;
    gray_tail_length = 0;
  }
  // 撤销普通尾段后，挂载方仍会单独从空闲表扣除文件实际占用的范围。
  if (e.offset < tail_end() && e.end() > tail_offset) {
    tail_offset = 0;
    tail_length = 0;
  }
}

// 格式化时先挡住两种方案可能占用的区域，避免初始日志分配落进去。
bluefs_locked_extents_t bluefs_locked_extents_t::get_merged() const
{
  // 在新对象中保留头段，合并结果只使用一个尾段槽位。
  bluefs_locked_extents_t res;
  res.head_offset = head_offset;
  res.head_length = head_length;
  // 备用尾段非空时，还要判断普通尾段是否也需要临时预留。
  if (gray_tail_length) {
    if (tail_length) {
      // 两个候选都有长度时，要求它们的起点均不在设备零点。
      ceph_assert(gray_tail_offset > 0);
      ceph_assert(tail_offset > 0);
      // 两段都延伸到设备末端，取最早起点和最晚终点可避免重复扣减。
      res.tail_offset = std::min(tail_offset, gray_tail_offset);
      res.tail_length = std::max(tail_end(), gray_tail_end()) - res.tail_offset;
    } else {
      // 只有备用尾段时也放入普通尾段槽，供调用方统一扣除。
      res.tail_offset = gray_tail_offset;
      res.tail_length = gray_tail_length;
    }
  } else {
    // 没有备用尾段时直接沿用普通尾段，长度为零就无需扣除。
    res.tail_offset = tail_offset;
    res.tail_length = tail_length;
  }
  return res;
}

// 挂载按重放后的头段状态选定一种方案，返回需要额外扣除的范围。
bluefs_locked_extents_t bluefs_locked_extents_t::finalize() const
{
  bluefs_locked_extents_t res;
  // 仍能预留头段时，文件分配可从设备对齐边界开始。
  if (head_length) {
    res.head_offset = head_offset;
    res.head_length = head_length;
    // 普通尾段若已因冲突撤销，就不再额外扣尾部空间。
    if (tail_length) {
      res.tail_offset = tail_offset;
      res.tail_length = tail_length;
    }
  } else {
    // 头段为零时只取备用尾段，即使普通尾段仍有长度也不会选它。
    res.tail_offset = gray_tail_offset;
    res.tail_length = gray_tail_length;
  }
  return res;
}

ostream& operator<<(ostream& out, const bluefs_locked_extents_t& e)
{
  return out << std::hex
             << "<0x" << e.head_offset << "~" << e.head_length
             << ", [0x"  << e.gray_tail_offset << "~" << e.gray_tail_length
             << "], 0x"  << e.tail_offset << "~" << e.tail_length << ">"
	     << std::dec;
}

// bluefs_layout_t

// 把设备角色写成独立的版本化记录，供超级块保存。
void bluefs_layout_t::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  // 先写共享设备编号，再分别记录数据库与预写日志是否有专用设备。
  encode(shared_bdev, bl);
  encode(dedicated_db, bl);
  encode(dedicated_wal, bl);
  ENCODE_FINISH(bl);
}

// 还原格式化或迁移时记下的设备角色，供挂载布局校验使用。
void bluefs_layout_t::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  // 两个布尔值按数据库、预写日志的固定顺序跟在共享设备编号之后。
  decode(shared_bdev, p);
  decode(dedicated_db, p);
  decode(dedicated_wal, p);
  DECODE_FINISH(p);
}

void bluefs_layout_t::dump(Formatter *f) const
{
  f->dump_stream("shared_bdev") << shared_bdev;
  f->dump_stream("dedicated_db") << dedicated_db;
  f->dump_stream("dedicated_wal") << dedicated_wal;
}

list<bluefs_layout_t> bluefs_layout_t::generate_test_instances()
{
  list<bluefs_layout_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().shared_bdev = 1;
  ls.back().dedicated_db = true;
  ls.back().dedicated_wal = true;
  return ls;
}

// bluefs_super_t
// 默认按 4096 字节块初始化，格式化时再取数据库设备的实际块大小。
bluefs_super_t::bluefs_super_t() : seq(0), block_size(4096) {
}

// 序列化定位元数据日志所需的超级块，外层由 _write_super 另算校验码。
void bluefs_super_t::encode(bufferlist& bl) const
{
  // 新写出的超级块至少使用带可选设备布局的版本。
  ceph_assert(_version >= BASELINE);
  // 基线格式允许旧读者跳过末尾扩展。
  __u8 _compat = 1;
  // 启用封装后要求读者也支持版本三，避免旧实现按普通文件解释数据。
  if (_version == ENVELOPE_MODE_ENABLED) {
    _compat = ENVELOPE_MODE_ENABLED;
  }
  ENCODE_START(_version, _compat, bl);
  // 分别保存文件系统身份和所属 OSD 身份，日志事务使用前者。
  encode(uuid, bl);
  encode(osd_uuid, bl);
  // 记录本次超级块写入序号及读写对齐所需的块字节数。
  encode(seq, bl);
  encode(block_size, bl);
  // 先保存重放入口文件的映射，再附上可选的设备布局。
  encode(log_fnode, bl);
  encode(memorized_layout, bl);
  ENCODE_FINISH(bl);
}

// 读取超级块中的日志入口，写出版本由 _write_super 在下次写入前决定。
void bluefs_super_t::decode(bufferlist::const_iterator& p)
{

  // 这里的版本三是解码能力上限，实际记录版本由结构头提供。
  DECODE_START(3, p);
  // 依照固定前缀恢复两级身份、超级块序号和块大小。
  decode(uuid, p);
  decode(osd_uuid, p);
  decode(seq, p);
  decode(block_size, p);
  // 日志节点解码时会重建段索引，重放可据此定位第一笔事务。
  decode(log_fnode, p);
  // 版本一没有布局字段，不能从后续数据中继续取值。
  if (struct_v >= 2) {
    decode(memorized_layout, p);
  }
  DECODE_FINISH(p);
}

void bluefs_super_t::dump(Formatter *f) const
{
  f->dump_stream("uuid") << uuid;
  f->dump_stream("osd_uuid") << osd_uuid;
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("block_size", block_size);
  f->dump_object("log_fnode", log_fnode);
}

list<bluefs_super_t> bluefs_super_t::generate_test_instances()
{
  list<bluefs_super_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().seq = 1;
  ls.back().block_size = 4096;
  return ls;
}

ostream& operator<<(ostream& out, const bluefs_super_t& s)
{
  return out << "super(uuid " << s.uuid
	     << " osd " << s.osd_uuid
	     << " seq " << s.seq
	     << " block_size 0x" << std::hex << s.block_size
	     << " log_fnode 0x" << s.log_fnode
	     << std::dec << ")";
}

// bluefs_fnode_t

// 把文件字节偏移换成物理段迭代器和段内偏移，查找范围以已分配容量为界。
mempool::bluefs::vector<bluefs_extent_t>::iterator bluefs_fnode_t::seek(
  uint64_t offset, uint64_t *x_off)
{
  auto p = extents.begin();

  // 至多四段时直接顺序扣减，段数更多才先查逻辑起点索引。
  if (extents_index.size() > 4) {
    // 找第一个严格大于目标的起点，恰好落在边界时会选中新段。
    auto it = std::upper_bound(extents_index.begin(), extents_index.end(),
      offset);
    // 非空索引应从零开始，搜索结果必须有前驱。
    ceph_assert(it != extents_index.begin());
    --it;
    ceph_assert(offset >= *it);
    // 用起点在索引中的位置定位同下标的设备段。
    uint32_t skip = it - extents_index.begin();
    ceph_assert(skip <= extents.size());
    p += skip;
    // 后续比较使用相对于该段起点的剩余字节数。
    offset -= *it;
  }

  // 顺序路径从首段开始，索引路径还需排除目标超出末段的情况。
  while (p != extents.end()) {
    // 等于段长时已越过本段最后一个字节，下一段从零开始。
    if (offset >= p->length) {
      offset -= p->length;
      ++p;
    } else {
      // 剩余偏移落在本段内，设备读写地址为段起点加该偏移。
      break;
    }
  }
  // 若返回尾迭代器，输出的是超出已分配容量的字节数。
  *x_off = offset;
  return p;
}

// 取出上次记录之后追加的映射，增量本身仍携带当前文件属性。
bluefs_fnode_delta_t* bluefs_fnode_t::make_delta(bluefs_fnode_delta_t* delta) {
  // 输出对象由调用方提供，提取过程不推进源节点的增量边界。
  ceph_assert(delta);
  // 即使没有新增分配，大小和修改时间也可能需要更新。
  delta->ino = ino;
  delta->size = size;
  delta->mtime = mtime;
  // 重放方用这个逻辑字节位置核对新段是否接在原有映射之后。
  delta->offset = allocated_commited;
  // 复用输出对象时先丢弃上一次收集的段。
  delta->extents.clear();

  // 封装模式还需传递去掉封装开销后的有效载荷长度。
  delta->encoding = encoding;
  delta->content_size = content_size;
  // 只有容量增长才复制映射，缩短映射不能靠这段追加逻辑表达。
  if (allocated_commited < allocated) {
    uint64_t x_off = 0;
    // 旧边界可能落在合并后的末段中，不能仅按段数判断增量。
    auto p = seek(allocated_commited, &x_off);
    // 既然还有新增字节，旧边界必须命中某个现存段。
    ceph_assert(p != extents.end());
    // 命中段中部时，跳过之前已经记录的物理前缀。
    if (x_off > 0) {
      ceph_assert(x_off < p->length);
      // 同时前移设备起点并缩短长度，保持原来的物理终点。
      delta->extents.emplace_back(p->bdev, p->offset + x_off, p->length - x_off);
      // 已写入后缀的段不能再整段加入。
      ++p;
    }
    // 若边界恰在段首，从该段开始按文件顺序复制所有剩余映射。
    while (p != extents.end()) {
      delta->extents.push_back(*p);
      ++p;
    }
  }
  return delta;
}

void bluefs_fnode_t::dump(Formatter *f) const
{
  f->dump_unsigned("ino", ino);
  f->dump_unsigned("size", size);
  f->dump_stream("mtime") << mtime;
  f->open_array_section("extents");
  for (auto& p : extents)
    f->dump_object("extent", p);
  f->close_section();
}

list<bluefs_fnode_t> bluefs_fnode_t::generate_test_instances()
{
  list<bluefs_fnode_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().ino = 123;
  ls.back().size = 1048576;
  ls.back().mtime = utime_t(123,45);
  ls.back().extents.push_back(bluefs_extent_t(0, 1048576, 4096));
  ls.back().__unused__ = 1;
  ls.back().encoding = 0;
  return ls;
}

ostream& operator<<(ostream& out, const bluefs_fnode_t& file)
{
  out << "file(ino " << file.ino
	     << " size 0x" << std::hex << file.size << std::dec
	     << " mtime " << file.mtime
	     << " allocated " << std::hex << file.allocated << std::dec
	     << " alloc_commit " << std::hex << file.allocated_commited << std::dec
	     << " extents " << file.extents;
  if (file.encoding == ENVELOPE || file.encoding == ENVELOPE_FIN) {
    out << " content-size 0x" << std::hex << file.content_size << std::dec << std::hex;
    if (file.encoding == ENVELOPE)
      out << " ENVELOPE " << std::dec;
    if (file.encoding == ENVELOPE_FIN)
      out << " ENVELOPE-FIN " << std::dec;
  }
  out << ")";
  return out;
}

// bluefs_fnode_delta_t

std::ostream& operator<<(std::ostream& out, const bluefs_fnode_delta_t& delta)
{
  out << "delta(ino " << delta.ino
    << " size 0x" << std::hex << delta.size << std::dec
    << " mtime " << delta.mtime
    << " offset " << std::hex << delta.offset << std::dec
    << " extents " << delta.extents;
  if (delta.encoding == ENVELOPE || delta.encoding == ENVELOPE_FIN) {
    out << " content-size 0x" << std::hex << delta.content_size << std::dec << std::hex;
    if (delta.encoding == ENVELOPE)
      out << " ENVELOPE" << std::dec;
    if (delta.encoding == ENVELOPE_FIN)
      out << " ENVELOPE-FIN" << std::dec;
  }
  out << ")";
  return out;
}

// bluefs_transaction_t

// 累加事务编码所需字节上界，供 _need_extend_log 判断剩余日志空间。
void bluefs_transaction_t::bound_encode(size_t &s) const {
  // 只需计入校验字段的宽度，估算阶段无需扫描操作内容。
  uint32_t crc = -1;
  // 先计入版本、最低兼容版本和结构长度共六字节。
  s += 1; // version
  s += 1; // compat
  s += 4; // size
  // 再按写出顺序计入身份、序号、带长度的操作串和校验值。
  denc(uuid, s);
  denc(seq, s);
  denc(op_bl, s);
  denc(crc, s);
}

// 把已经排好序的操作封装成一笔事务，块对齐填充由日志写入方追加。
void bluefs_transaction_t::encode(bufferlist& bl) const
{
  // 校验范围仅为操作串，不包含事务头、文件系统标识或序号。
  uint32_t crc = op_bl.crc32c(-1);
  ENCODE_START(1, 1, bl);
  // 重放先用文件系统标识和序号判断是否应继续读这条记录。
  encode(uuid, bl);
  encode(seq, bl);
  // not using bufferlist encode method, as it merely copies the bufferptr and not
  // contents, meaning we're left with fragmented target bl
  // 显式写入操作串的字节数，使读取方仍能按标准缓冲链格式解码。
  __u32 len = op_bl.length();
  encode(len, bl);
  // 按原顺序复制各缓冲片段的内容，避免目标沿用源链的碎片布局。
  for (auto& it : op_bl.buffers()) {
    bl.append(it.c_str(),  it.length());
  }
  // 校验值紧跟操作串，最后回填整条结构的编码长度。
  encode(crc, bl);
  ENCODE_FINISH(bl);
}

// 先读完整笔事务并验证操作串，成功返回后重放方才逐条解释操作码。
void bluefs_transaction_t::decode(bufferlist::const_iterator& p)
{
  uint32_t crc;
  DECODE_START(1, p);
  // 还原事务所属实例与序号，再按长度取出操作串及其后保存的校验值。
  decode(uuid, p);
  decode(seq, p);
  decode(op_bl, p);
  decode(crc, p);
  DECODE_FINISH(p);
  // 使用与编码端相同的初值和范围重算校验码。
  uint32_t actual = op_bl.crc32c(-1);
  // 不匹配时抛出缓冲区异常，由 _replay 区分可停止的跨块尾记录和读入错误。
  if (actual != crc)
    throw ceph::buffer::malformed_input("bad crc " + stringify(actual)
				  + " expected " + stringify(crc));
}

void bluefs_transaction_t::dump(Formatter *f) const
{
  f->dump_stream("uuid") << uuid;
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("op_bl_length", op_bl.length());
  f->dump_unsigned("crc", op_bl.crc32c(-1));
}

list<bluefs_transaction_t> bluefs_transaction_t::generate_test_instances()
{
  list<bluefs_transaction_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().op_init();
  ls.back().op_dir_create("dir");
  ls.back().op_dir_create("dir2");
  bluefs_fnode_t fnode;
  fnode.ino = 2;
  ls.back().op_file_update(fnode);
  ls.back().op_dir_link("dir", "file1", 2);
  ls.back().op_dir_unlink("dir", "file1");
  ls.back().op_file_remove(2);
  ls.back().op_dir_remove("dir2");
  return ls;
}

ostream& operator<<(ostream& out, const bluefs_transaction_t& t)
{
  return out << "txn(seq " << t.seq
	     << " len 0x" << std::hex << t.op_bl.length()
	     << " crc 0x" << t.op_bl.crc32c(-1)
	     << std::dec << ")";
}
