// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "mdstypes.h"
#include "metareqid_t.h"
#include "include/cephfs/types.h"
#include "MDSContext.h"
#include "common/ceph_json.h"
#include "common/Formatter.h"
#include "common/StackStringStream.h"
#include "include/ceph_fs_encoder.h"

#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>

// 全局守护进程编号零表示未指定实例，与文件系统内的零号 rank 区分。
const mds_gid_t MDS_GID_NONE = mds_gid_t(0);

using std::list;
using std::make_pair;
using std::ostream;
using std::set;
using std::vector;

using ceph::bufferlist;
using ceph::Formatter;

void mds_role_t::print(std::ostream& out) const {
  out << fscid << ":" << rank;
}

std::ostream& operator<<(std::ostream &out, const vinodeno_t &vino) {
  out << vino.ino;
  if (vino.snapid == CEPH_NOSNAP)
    out << ".head";
  else if (vino.snapid)
    out << '.' << vino.snapid;
  return out;
}

/*
 * frag_info_t
 */

// 将目录直接子项的统计量连同变更标记写入同一版本记录。
void frag_info_t::encode(bufferlist &bl) const
{
  ENCODE_START(3, 2, bl);
  // 统计版本和修改时间用于区分不同轮次的目录更新。
  encode(version, bl);
  encode(mtime, bl);
  // 文件和子目录分别计数，不能用递归子树总数替代。
  encode(nfiles, bl);
  encode(nsubdirs, bl);
  // 第三版在原有字段之后追加目录变更号。
  encode(change_attr, bl);
  ENCODE_FINISH(bl);
}

// 从新旧目录统计记录恢复直接子项计数。
void frag_info_t::decode(bufferlist::const_iterator &bl)
{
  // 兼容旧头部，先确定版本再决定是否读取追加字段。
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  decode(version, bl);
  decode(mtime, bl);
  decode(nfiles, bl);
  decode(nsubdirs, bl);
  // 只有第三版及以后才携带变更号。
  if (struct_v >= 3)
    decode(change_attr, bl);
  else
    // 旧记录缺少该值，显式清零以免沿用对象上一次的变更号。
    change_attr = 0;
  DECODE_FINISH(bl);
}

void frag_info_t::dump(Formatter *f) const
{
  f->dump_unsigned("version", version);
  f->dump_stream("mtime") << mtime;
  f->dump_unsigned("num_files", nfiles);
  f->dump_unsigned("num_subdirs", nsubdirs);
  f->dump_unsigned("change_attr", change_attr);
}

void frag_info_t::decode_json(JSONObj *obj){

  JSONDecoder::decode_json("version", version, obj, true);
  JSONDecoder::decode_json("mtime", mtime, obj, true);
  JSONDecoder::decode_json("num_files", nfiles, obj, true);
  JSONDecoder::decode_json("num_subdirs", nsubdirs, obj, true);
  JSONDecoder::decode_json("change_attr", change_attr, obj, true);
}

std::list<frag_info_t> frag_info_t::generate_test_instances()
{
  std::list<frag_info_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().version = 1;
  ls.back().mtime = utime_t(2, 3);
  ls.back().nfiles = 4;
  ls.back().nsubdirs = 5;
  return ls;
}

ostream& operator<<(ostream &out, const frag_info_t &f)
{
  if (f == frag_info_t())
    return out << "f()";
  out << "f(v" << f.version;
  if (f.mtime != utime_t())
    out << " m" << f.mtime;
  if (f.nfiles || f.nsubdirs)
    out << " " << f.size() << "=" << f.nfiles << "+" << f.nsubdirs;
  out << ")";
  return out;
}


/*
 * nest_info_t
 */

// 保存整棵子树的累计量，供上层目录计算递归统计差值。
void nest_info_t::encode(bufferlist &bl) const
{
  ENCODE_START(3, 2, bl);
  // 先写统计版本，再写字节数、文件数和子目录数。
  encode(version, bl);
  encode(rbytes, bl);
  encode(rfiles, bl);
  encode(rsubdirs, bl);
  {
    // removed field
    // 废弃的锚点计数仍占八字节，以零填充使旧读取方能找到快照计数。
    int64_t ranchors = 0;
    encode(ranchors, bl);
  }
  // 快照数量与递归变更时间保留在兼容占位之后。
  encode(rsnaps, bl);
  encode(rctime, bl);
  ENCODE_FINISH(bl);
}

// 按历史字段布局恢复递归统计。
void nest_info_t::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  // 依次恢复统计版本和三类子树累计值。
  decode(version, bl);
  decode(rbytes, bl);
  decode(rfiles, bl);
  decode(rsubdirs, bl);
  {
    int64_t ranchors;
    // 读出并丢弃旧锚点数，防止后续字段错位。
    decode(ranchors, bl);
  }
  // 从占位字段之后恢复快照数与时间。
  decode(rsnaps, bl);
  decode(rctime, bl);
  DECODE_FINISH(bl);
}

void nest_info_t::dump(Formatter *f) const
{
  f->dump_unsigned("version", version);
  f->dump_unsigned("rbytes", rbytes);
  f->dump_unsigned("rfiles", rfiles);
  f->dump_unsigned("rsubdirs", rsubdirs);
  f->dump_unsigned("rsnaps", rsnaps);
  f->dump_stream("rctime") << rctime;
}

void nest_info_t::decode_json(JSONObj *obj){

  JSONDecoder::decode_json("version", version, obj, true);
  JSONDecoder::decode_json("rbytes", rbytes, obj, true);
  JSONDecoder::decode_json("rfiles", rfiles, obj, true);
  JSONDecoder::decode_json("rsubdirs", rsubdirs, obj, true);
  JSONDecoder::decode_json("rsnaps", rsnaps, obj, true);
  JSONDecoder::decode_json("rctime", rctime, obj, true);
}

std::list<nest_info_t> nest_info_t::generate_test_instances()
{
  std::list<nest_info_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().version = 1;
  ls.back().rbytes = 2;
  ls.back().rfiles = 3;
  ls.back().rsubdirs = 4;
  ls.back().rsnaps = 6;
  ls.back().rctime = utime_t(7, 8);
  return ls;
}

ostream& operator<<(ostream &out, const nest_info_t &n)
{
  if (n == nest_info_t())
    return out << "n()";
  out << "n(v" << n.version;
  if (n.rctime != utime_t())
    out << " rc" << n.rctime;
  if (n.rbytes)
    out << " b" << n.rbytes;
  if (n.rsnaps)
    out << " rs" << n.rsnaps;
  if (n.rfiles || n.rsubdirs)
    out << " " << n.rsize() << "=" << n.rfiles << "+" << n.rsubdirs;
  out << ")";    
  return out;
}

/*
 * quota_info_t
 */
void quota_info_t::dump(Formatter *f) const
{
  f->dump_int("max_bytes", max_bytes);
  f->dump_int("max_files", max_files);
}

void  quota_info_t::decode_json(JSONObj *obj){

  JSONDecoder::decode_json("max_bytes", max_bytes, obj, true);
  JSONDecoder::decode_json("max_files", max_files, obj, true);
}

std::list<quota_info_t> quota_info_t::generate_test_instances()
{
  std::list<quota_info_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().max_bytes = 16;
  ls.back().max_files = 16;
  return ls;
}

ostream& operator<<(ostream &out, const quota_info_t &n)
{
  out << "quota("
      << "max_bytes = " << n.max_bytes
      << " max_files = " << n.max_files
      << ")";
  return out;
}

/*
 * client_writeable_range_t
 */

// 将客户端可写字节范围和它所跟随的快照边界一起保存。
void client_writeable_range_t::encode(bufferlist &bl) const
{
  ENCODE_START(2, 2, bl);
  // 两个端点使用文件字节位置，后面的快照号不参与长度计算。
  encode(range.first, bl);
  encode(range.last, bl);
  encode(follows, bl);
  ENCODE_FINISH(bl);
}

// 恢复写范围时一并取回快照边界，供旧版本裁剪客户端范围。
void client_writeable_range_t::decode(bufferlist::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 先读写入边界，再读与该范围关联的快照号。
  decode(range.first, bl);
  decode(range.last, bl);
  decode(follows, bl);
  DECODE_FINISH(bl);
}

void client_writeable_range_t::dump(Formatter *f) const
{
  f->open_object_section("byte range");
  f->dump_unsigned("first", range.first);
  f->dump_unsigned("last", range.last);
  f->close_section();
  f->dump_unsigned("follows", follows);
}

void client_writeable_range_t::byte_range_t::decode_json(JSONObj *obj){

  JSONDecoder::decode_json("first", first, obj, true);
  JSONDecoder::decode_json("last", last, obj, true);
}

std::list<client_writeable_range_t> client_writeable_range_t::generate_test_instances()
{
  std::list<client_writeable_range_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().range.first = 123;
  ls.back().range.last = 456;
  ls.back().follows = 12;
  return ls;
}

ostream& operator<<(ostream& out, const client_writeable_range_t& r)
{
  return out << r.range.first << '-' << r.range.last << "@" << r.follows;
}

/*
 * inline_data_t
 */
// 内联内容以版本和带长度的字节串表示，空内容也要写长度。
void inline_data_t::encode(bufferlist &bl) const
{
  using ceph::encode;
  encode(version, bl);
  // 有缓冲区时直接使用其长度和内容。
  if (blp)
    encode(*blp, bl);
  else
    // 空指针编码成零长度串，使后续字段仍从约定位置开始。
    encode(bufferlist(), bl);
}
// 用输入中的版本和数据替换已有内联内容。
void inline_data_t::decode(bufferlist::const_iterator &p)
{
  using ceph::decode;
  decode(version, p);
  uint32_t inline_len;
  // 长度以字节计，读完后迭代器已经指向正文。
  decode(inline_len, p);
  // 仅非空内容需要构造数据缓冲区。
  if (inline_len > 0) {
    ceph::buffer::list bl;
    // 按已知长度取正文，避免把内容开头再次解释为长度。
    decode_nohead(inline_len, bl, p);
    // 将本轮读出的内容交给内联数据对象保存。
    set_data(bl);
  } else
    // 零长度必须释放原有内容，避免对象复用时残留旧数据。
    free_data();
}

void inline_data_t::dump(Formatter *f) const
{
  f->dump_unsigned("version", version);
  f->dump_unsigned("length", length());
}

std::list<inline_data_t> inline_data_t::generate_test_instances()
{
  std::list<inline_data_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  bufferlist bl;
  bl.append("inline data");
  ls.back().set_data(bl);
  return ls;
}


/*
 * fnode_t
 */
// 写出目录分片头，保留统计现值和上次已计入父级的基线。
void fnode_t::encode(bufferlist &bl) const
{
  // 第四版追加巡检进度，最低兼容版本仍为三。
  ENCODE_START(4, 3, bl);
  // 分片版本和已清理的快照上界先于各组统计。
  encode(version, bl);
  encode(snap_purged_thru, bl);
  // 直接子项统计与已入账值成对保存，供恢复后继续计算增量。
  encode(fragstat, bl);
  encode(accounted_fragstat, bl);
  // 递归统计另存一对，避免把后代变化重复累加到祖先。
  encode(rstat, bl);
  encode(accounted_rstat, bl);
  // 损坏标志位于两组统计之后。
  encode(damage_flags, bl);
  // 递归巡检与本地巡检分别保存完成版本和时间。
  encode(recursive_scrub_version, bl);
  encode(recursive_scrub_stamp, bl);
  encode(localized_scrub_version, bl);
  encode(localized_scrub_stamp, bl);
  ENCODE_FINISH(bl);
}

// 按分片头的实际版本选择可恢复的状态。
void fnode_t::decode(bufferlist::const_iterator &bl)
{
  // 兼容性检查允许最低要求为三的第四版记录进入后续分支。
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  // 先恢复分片版本和快照清理进度。
  decode(version, bl);
  decode(snap_purged_thru, bl);
  // 将当前统计与对应基线配对读回。
  decode(fragstat, bl);
  decode(accounted_fragstat, bl);
  decode(rstat, bl);
  decode(accounted_rstat, bl);
  // 第三版才开始携带分片损坏标志。
  if (struct_v >= 3) {
    decode(damage_flags, bl);
  }
  // 第四版才有两套巡检位置，旧版不会在此改写这些字段。
  if (struct_v >= 4) {
    decode(recursive_scrub_version, bl);
    decode(recursive_scrub_stamp, bl);
    decode(localized_scrub_version, bl);
    decode(localized_scrub_stamp, bl);
  }
  // 检查消费长度并跳过兼容版本附加的尾部数据。
  DECODE_FINISH(bl);
}

void fnode_t::dump(Formatter *f) const
{
  f->dump_unsigned("version", version);
  f->dump_unsigned("snap_purged_thru", snap_purged_thru);

  f->open_object_section("fragstat");
  fragstat.dump(f);
  f->close_section();

  f->open_object_section("accounted_fragstat");
  accounted_fragstat.dump(f);
  f->close_section();

  f->open_object_section("rstat");
  rstat.dump(f);
  f->close_section();

  f->open_object_section("accounted_rstat");
  accounted_rstat.dump(f);
  f->close_section();
}
void fnode_t::decode_json(JSONObj *obj){
  JSONDecoder::decode_json("version", version, obj, true);
  uint64_t tmp;
  JSONDecoder::decode_json("snap_purged_thru", tmp, obj, true);
  snap_purged_thru.val = tmp;
  JSONDecoder::decode_json("fragstat", fragstat, obj, true);
  JSONDecoder::decode_json("accounted_fragstat", accounted_fragstat, obj, true);
  JSONDecoder::decode_json("rstat", rstat, obj, true);
  JSONDecoder::decode_json("accounted_rstat", accounted_rstat, obj, true);
}
std::list<fnode_t> fnode_t::generate_test_instances()
{
  std::list<fnode_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().version = 1;
  ls.back().snap_purged_thru = 2;
  list<frag_info_t> fls = frag_info_t::generate_test_instances();
  ls.back().fragstat = fls.back();
  ls.back().accounted_fragstat = fls.front();
  list<nest_info_t> nls = nest_info_t::generate_test_instances();
  ls.back().rstat = nls.front();
  ls.back().accounted_rstat = nls.back();
  return ls;
}


/*
 * old_rstat_t
 */
// 将历史快照区间的递归统计和入账基线一起保存。
void old_rstat_t::encode(bufferlist& bl) const
{
  ENCODE_START(2, 2, bl);
  // 起点在值内编码，区间终点由外层映射提供。
  encode(first, bl);
  encode(rstat, bl);
  encode(accounted_rstat, bl);
  ENCODE_FINISH(bl);
}

// 恢复旧快照区间尚需向上汇总的统计依据。
void old_rstat_t::decode(bufferlist::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 读回区间起点后保留两份统计，差额留待汇总时计算。
  decode(first, bl);
  decode(rstat, bl);
  decode(accounted_rstat, bl);
  DECODE_FINISH(bl);
}

void old_rstat_t::dump(Formatter *f) const
{
  f->dump_unsigned("snapid", first);
  f->open_object_section("rstat");
  rstat.dump(f);
  f->close_section();
  f->open_object_section("accounted_rstat");
  accounted_rstat.dump(f);
  f->close_section();
}

std::list<old_rstat_t> old_rstat_t::generate_test_instances()
{
  std::list<old_rstat_t> ls;
  ls.push_back(old_rstat_t());
  ls.push_back(old_rstat_t());
  ls.back().first = 12;
  list<nest_info_t> nls = nest_info_t::generate_test_instances();
  ls.back().rstat = nls.back();
  ls.back().accounted_rstat = nls.front();
  return ls;
}

void old_rstat_t::print(std::ostream& out) const {
  out << "old_rstat(first " << first << " " << rstat << " " << accounted_rstat << ")";
}

/*
 * feature_bitset_t
 */
// 将整数当作低位掩码构造集合，输入值本身并非位号。
feature_bitset_t::feature_bitset_t(unsigned long value)
{
  // 零掩码保留空向量，无需分配全零块。
  if (value) {
    // 从最低位开始按块拆分，保持位号从低到高排列。
    for (size_t i = 0; i < sizeof(value) * 8; i += bits_per_block) {
      _vec.push_back((block_type)(value >> i));
    }
  }
}

// 根据非递减位号表一次分配所需的全部块。
void feature_bitset_t::init_array(const vector<size_t>& array)
{
  // 空表没有末项，直接保留初始空集合。
  if (!array.empty()) {
    // 末项是最大位号，所需块数等于其块下标加一。
    size_t n = array.back();
    n += bits_per_block;
    n /= bits_per_block;
    // 未被列出的位保持为零。
    _vec.resize(n, 0);

    size_t last = 0;
    // 逐个置位并记住上一位号，允许多个名称指向同一位。
    for (auto& bit : array) {
      // 只有更大的编号才推进当前上界。
      if (bit > last)
	last = bit;
      else
	// 未递增时只允许相等，逆序输入会触发断言。
	ceph_assert(bit == last);
      // 商定位存储块，余数定位块内位，重复置位不改变结果。
      _vec[bit / bits_per_block] |= (block_type)1 << (bit % bits_per_block);
    }
  }
}

// 从逗号分隔的十进制位号构造集合。
feature_bitset_t::feature_bitset_t(std::string_view str)
{
  std::stringstream ss;
  std::vector<size_t> v;
  std::string atom;

  ss << str;
  // 每个分段交给无符号整数转换，转换异常直接传给调用方。
  while (std::getline(ss, atom, ',')) {
    v.push_back(std::stoul(atom));
  }
  // 先排序使最大位号落在末尾，满足批量分配的前提。
  std::sort(v.begin(), v.end());

  // 与位号数组共用相同的重复位处理规则。
  init_array(v);
}

// 数组入口依赖调用方按非递减顺序提供位号。
feature_bitset_t::feature_bitset_t(const vector<size_t>& array)
{
  init_array(array);
}

// 从本集合扣除对方已具备的位，供会话检查缺少哪些必需特性。
feature_bitset_t& feature_bitset_t::operator-=(const feature_bitset_t& other)
{
  // 仅遍历自身已有的块，对方额外的高位不会产生新要求。
  for (size_t i = 0; i < _vec.size(); ++i) {
    // 对方未表示的高位视为零，剩余要求全部保留。
    if (i >= other._vec.size())
      break;
    // 逐块清除共有位，结果可能留下全零尾块，判空须检查实际内容。
    _vec[i] &= ~other._vec[i];
  }
  return *this;
}

// 位集在线上使用字节长度前缀和连续的整数块。
void feature_bitset_t::encode(bufferlist& bl) const {
  using ceph::encode;
  using ceph::encode_nohead;
  // 前缀记录总字节数，不能直接写向量元素数。
  uint32_t len = _vec.size() * sizeof(block_type);
  encode(len, bl);
  // 省略容器自带的元素计数，避免出现第二个长度头。
  encode_nohead(_vec, bl);
}

// 按字节长度读入位集，兼容末尾不足一个完整块的发送方。
void feature_bitset_t::decode(bufferlist::const_iterator &p) {
  using ceph::decode;
  using ceph::decode_nohead;
  uint32_t len;
  decode(len, p);

  // 清除旧块，零长度输入也应覆盖原有集合。
  _vec.clear();
  // 整块部分按元素个数解码，剩余字节单独处理。
  if (len >= sizeof(block_type))
    decode_nohead(len / sizeof(block_type), _vec, p);

  // 有尾数时只复制实际收到的字节，不能读入下一字段。
  if (len % sizeof(block_type)) {
    // 小端临时值先清零，发送方省略的高位自然保持未设置。
    ceph_le64 buf{};
    p.copy(len % sizeof(block_type), (char*)&buf);
    // 转成本机整数后作为最后一个块追加。
    _vec.push_back((block_type)buf);
  }
}

void feature_bitset_t::dump(Formatter *f) const {
  CachedStackStringStream css;
  print(*css);
  f->dump_string("feature_bits", css->strv());
}

std::list<feature_bitset_t> feature_bitset_t::generate_test_instances()
{
  std::list<feature_bitset_t> ls;
  ls.push_back(feature_bitset_t());
  ls.push_back(feature_bitset_t());
  ls.back()._vec.push_back(1);
  ls.back()._vec.push_back(2);
  ls.back()._vec.push_back(3);
  return ls;
}

void feature_bitset_t::print(ostream& out) const
{
  std::ios_base::fmtflags f(out.flags());
  int size = _vec.size();
  if (!size) {
    out << "0x0";
  } else {
    out << "0x";
    for (int i = size - 1; i >= 0; --i)
      out << std::setfill('0') << std::setw(sizeof(block_type) * 2)
          << std::hex << _vec[i];
  }
  out.flags(f);
}

/*
 * metric_spec_t
 */
// 为客户端可上报的指标集合单独封装版本信息。
void metric_spec_t::encode(bufferlist& bl) const {
  using ceph::encode;
  ENCODE_START(1, 1, bl);
  // 只写指标种类位集，实际采样值由指标消息传递。
  encode(metric_flags, bl);
  ENCODE_FINISH(bl);
}

// 从指标规格的独立版本记录中恢复支持位。
void metric_spec_t::decode(bufferlist::const_iterator &p) {
  using ceph::decode;
  DECODE_START(1, p);
  // 复用变长位集解码以容纳新增指标编号。
  decode(metric_flags, p);
  DECODE_FINISH(p);
}

void metric_spec_t::dump(Formatter *f) const {
  f->dump_object("metric_flags", metric_flags);
}

std::list<metric_spec_t> metric_spec_t::generate_test_instances()
{
  std::list<metric_spec_t> ls;
  ls.push_back(metric_spec_t());
  ls.push_back(metric_spec_t());
  ls.back().metric_flags = 1;
  return ls;
}

void metric_spec_t::print(ostream& out) const
{
  out << "{metric_flags: '" << metric_flags << "'}";
}

/*
 * client_metadata_t
 */
// 将会话描述、协议特性和指标能力依次装入客户端元数据。
void client_metadata_t::encode(bufferlist& bl) const
{
  ENCODE_START(3, 1, bl);
  // 键值表保留在首部，后两项按引入版本依次追加。
  encode(kv_map, bl);
  encode(features, bl);
  encode(metric_spec, bl);
  ENCODE_FINISH(bl);
}

// 先读各版共有的键值表，再按记录版本读取能力信息。
void client_metadata_t::decode(bufferlist::const_iterator& p)
{
  DECODE_START(3, p);
  decode(kv_map, p);
  // 第二版起携带客户端声明的文件系统特性。
  if (struct_v >= 2)
    decode(features, p);
  // 第三版才追加独立的指标规格。
  if (struct_v >= 3) {
    decode(metric_spec, p);
  }
  DECODE_FINISH(p);
}

void client_metadata_t::dump(Formatter *f) const
{
  f->dump_object("client_features", features);
  f->dump_object("metric_spec", metric_spec);
  for (const auto& [name, val] : kv_map)
    f->dump_string(name.c_str(), val);
}

std::list<client_metadata_t> client_metadata_t::generate_test_instances()
{
  std::list<client_metadata_t> ls;
  ls.push_back(client_metadata_t());
  ls.push_back(client_metadata_t());
  ls.back().kv_map["key1"] = "val1";
  ls.back().kv_map["key2"] = "val2";
  ls.back().features = 0x12345678;
  ls.back().metric_spec.metric_flags = 0x12345678;
  return ls;
}

/*
 * session_info_t
 */
// 编码会话的持久部分，让恢复后的 MDS 能识别已经办结的请求。
void session_info_t::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(7, 7, bl);
  // 外层特性掩码控制实例地址编码，客户端声明的位集另存于末尾。
  encode(inst, bl, features);
  // 事务号和创建出的 inode 号成对写出，重放时可补回创建结果。
  encode(completed_requests, bl);
  // 保存可用预分配区间，并为历史已用区间写入空集合。
  encode(prealloc_inos, bl);   // hacky, see below.
  encode((__u32)0, bl); // used_inos
  // 能力刷新事务单独去重，不能与元数据请求共用完成表。
  encode(completed_flushes, bl);
  // 认证主体和包含特性位的完整客户端元数据位于末尾。
  encode(auth_name, bl);
  encode(client_metadata, bl);
  ENCODE_FINISH(bl);
}

// 将各代会话记录转换为当前的请求完成表和预分配区间。
void session_info_t::decode(bufferlist::const_iterator& p)
{
  DECODE_START_LEGACY_COMPAT_LEN(7, 2, 2, p);
  // 先恢复来源实例，后续事务号均属于该会话。
  decode(inst, p);
  // 前两版只保存已完成事务号，无法从记录取得创建结果。
  if (struct_v <= 2) {
    set<ceph_tid_t> s;
    decode(s, p);
    // 逐项迁入映射，零号表示没有可返回的创建编号。
    while (!s.empty()) {
      completed_requests[*s.begin()] = inodeno_t();
      // 每轮移除已迁移的最小事务号，直到旧集合耗尽。
      s.erase(s.begin());
    }
  } else {
    // 新格式直接恢复事务号到所创建 inode 号的映射。
    decode(completed_requests, p);
  }
  // 先读可用区间，再处理旧格式分开保存的编号。
  decode(prealloc_inos, p);
  {
    interval_set<inodeno_t> used_inos;
    // 即使新版仅写入空集合，也必须消费此位置的长度前缀。
    decode(used_inos, p);
    // 把历史已用区间并回恢复出的预分配集合。
    prealloc_inos.insert(used_inos);
  }
  // 第四至第六版将客户端键值表放在刷新记录之前。
  if (struct_v >= 4 && struct_v < 7) {
    decode(client_metadata.kv_map, p);
  }
  // 第五版起可恢复已完成的能力刷新事务。
  if (struct_v >= 5) {
    decode(completed_flushes, p);
  }
  // 第六版起另存认证主体，不能从客户端实例编号推断。
  if (struct_v >= 6) {
    decode(auth_name, p);
  }
  // 第七版将完整客户端元数据移至尾部，不能再读取前面的旧键值表。
  if (struct_v >= 7) {
    decode(client_metadata, p);
  }
  // 完成本条会话的边界检查后才能继续读取下一条。
  DECODE_FINISH(p);
}

void session_info_t::dump(Formatter *f) const
{
  f->dump_stream("inst") << inst;

  f->open_array_section("completed_requests");
  for (const auto& [tid, ino] : completed_requests) {
    f->open_object_section("request");
    f->dump_unsigned("tid", tid);
    f->dump_stream("created_ino") << ino;
    f->close_section();
  }
  f->close_section();

  f->open_array_section("prealloc_inos");
  for (const auto& [start, len] : prealloc_inos) {
    f->open_object_section("ino_range");
    f->dump_stream("start") << start;
    f->dump_unsigned("length", len);
    f->close_section();
  }
  f->close_section();

  f->dump_object("client_metadata", client_metadata);
}

std::list<session_info_t> session_info_t::generate_test_instances()
{
  std::list<session_info_t>ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().inst = entity_inst_t(entity_name_t::MDS(12), entity_addr_t());
  ls.back().completed_requests.insert(make_pair(234, inodeno_t(111222)));
  ls.back().completed_requests.insert(make_pair(237, inodeno_t(222333)));
  ls.back().prealloc_inos.insert(333, 12);
  ls.back().prealloc_inos.insert(377, 112);
  // we can't add used inos; they're cleared on decode
  return ls;
}

/*
 * dentry_key_t
 */
void dentry_key_t::print(std::ostream& out) const {
  out << "(" << name << "," << snapid << ")";
}

// 需要二进制记录时，沿用目录对象键的文本形式并加上字符串长度。
void dentry_key_t::encode(ceph::buffer::list& bl) const {
  std::string key;
  // 先生成与目录存储使用的键完全相同的后缀。
  encode(key);
  using ceph::encode;
  // 让接收端能按普通字符串读出整枚键。
  encode(key, bl);
}

// 将同名目录项的不同快照版本映射到不同的存储键。
void dentry_key_t::encode(std::string& key) const {
  char b[20];
  // 历史版本用十六进制表示区间上界。
  if (snapid != CEPH_NOSNAP) {
    uint64_t val(snapid);
    snprintf(b, sizeof(b), "%" PRIx64, val);
  } else {
    // 当前版本使用固定标记，避免把哨兵值写成普通快照号。
    snprintf(b, sizeof(b), "%s", "head");
  }
  CachedStackStringStream css;
  // 名称可以含下划线，解码只把最后一个下划线当作边界。
  *css << name << "_" << b;
  key = css->strv();
}

// 从带长度的字符串记录还原名称和快照上界。
void dentry_key_t::decode_helper(ceph::buffer::list::const_iterator& bl, std::string& nm,
				 snapid_t& sn) {
  std::string key;
  using ceph::decode;
  // 消费完整键后再拆分，保证后续记录从正确位置开始。
  decode(key, bl);
  // 与直接读取目录对象键共用后缀解释规则。
  decode_helper(key, nm, sn);
}

// 解析已取出的目录键，名称复制到调用方提供的字符串。
void dentry_key_t::decode_helper(std::string_view key, std::string& nm, snapid_t& sn) {
  // 从末尾分隔以保留文件名内部的下划线。
  size_t i = key.find_last_of('_');
  // 缺少分隔符会触发断言，此处没有返回格式错误的分支。
  ceph_assert(i != std::string::npos);
  // 只有完整匹配当前版本标记才恢复无快照哨兵。
  if (key.compare(i+1, std::string_view::npos, "head") == 0) {
    // name_head
    sn = CEPH_NOSNAP;
  } else {
    // name_%x
    long long unsigned x = 0;
    std::string x_str(key.substr(i+1));
    // 未检查转换返回值，完全无法解析的后缀会保留初值零。
    sscanf(x_str.c_str(), "%llx", &x);
    sn = x;
  }
  // 只复制分隔符之前的名称，分片哈希需由调用方另算。
  nm = key.substr(0, i);
}

/*
 * string_snap_t
 */
void string_snap_t::print(std::ostream& out) const {
  out << "(" << name << "," << snapid << ")";
}

// 将自有名称和快照号分字段编码，区别于目录对象键的文本后缀。
void string_snap_t::encode(bufferlist& bl) const
{
  ENCODE_START(2, 2, bl);
  // 名称自带长度，因此无需转义其中的下划线。
  encode(name, bl);
  encode(snapid, bl);
  ENCODE_FINISH(bl);
}

// 按版本封装恢复名称与快照号这对索引分量。
void string_snap_t::decode(bufferlist::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 直接读取两个字段，不走目录键的十六进制解析。
  decode(name, bl);
  decode(snapid, bl);
  DECODE_FINISH(bl);
}

void string_snap_t::dump(Formatter *f) const
{
  f->dump_string("name", name);
  f->dump_unsigned("snapid", snapid);
}

std::list<string_snap_t> string_snap_t::generate_test_instances()
{
  std::list<string_snap_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().name = "foo";
  ls.back().snapid = 123;
  ls.emplace_back();
  ls.back().name = "bar";
  ls.back().snapid = 456;
  return ls;
}


/*
 * MDSCacheObjectInfo
 */
// 把远端定位缓存对象所需的两种地址放进同一记录。
void MDSCacheObjectInfo::encode(bufferlist& bl) const
{
  ENCODE_START(2, 2, bl);
  // 即使只使用其中一种地址，也按固定顺序写出 inode、分片和名称。
  encode(ino, bl);
  encode(dirfrag, bl);
  encode(dname, bl);
  // 快照号让接收端能在同名对象的多个版本中定位目标。
  encode(snapid, bl);
  ENCODE_FINISH(bl);
}

// 恢复对象地址，具体查找由缓存或锁管理器完成。
void MDSCacheObjectInfo::decode(bufferlist::const_iterator& p)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, p);
  // 所有地址字段均占据编码位置，不能按 inode 号提前结束解码。
  decode(ino, p);
  decode(dirfrag, p);
  decode(dname, p);
  decode(snapid, p);
  DECODE_FINISH(p);
}

void MDSCacheObjectInfo::dump(Formatter *f) const
{
  f->dump_unsigned("ino", ino);
  f->dump_object("dirfrag", dirfrag);
  f->dump_string("name", dname);
  f->dump_unsigned("snapid", snapid);
}

void MDSCacheObjectInfo::print(std::ostream& out) const {
  if (ino) {
    out << ino << "." << snapid;
  } else if (dname.length()) {
    out << dirfrag << "/" << dname
        << " snap " << snapid;
  } else {
    out << dirfrag;
  }
}

std::list<MDSCacheObjectInfo> MDSCacheObjectInfo::generate_test_instances()
{
  std::list<MDSCacheObjectInfo> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().ino = 1;
  ls.back().dirfrag = dirfrag_t(2, frag_t((1<<22), 2));
  ls.back().dname = "fooname";
  ls.back().snapid = CEPH_NOSNAP;
  ls.emplace_back();
  ls.back().ino = 121;
  ls.back().dirfrag = dirfrag_t(222, frag_t((1<<19), 8));
  ls.back().dname = "bar foo";
  ls.back().snapid = 21322;
  return ls;
}

/*
 * mds_table_pending_t
 */
// 保存表服务已准备但尚未提交或回滚的事务。
void mds_table_pending_t::encode(bufferlist& bl) const
{
  ENCODE_START(2, 2, bl);
  // 用原请求号和发起方关联应答，另存表服务分配的事务版本。
  encode(reqid, bl);
  encode(mds, bl);
  encode(tid, bl);
  ENCODE_FINISH(bl);
}

// 恢复待决记录供表服务重新发送同一笔准备应答。
void mds_table_pending_t::decode(bufferlist::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 发起方区分各自的请求号，最后的事务号用来匹配提交或回滚。
  decode(reqid, bl);
  decode(mds, bl);
  decode(tid, bl);
  DECODE_FINISH(bl);
}

void mds_table_pending_t::dump(Formatter *f) const
{
  f->dump_unsigned("reqid", reqid);
  f->dump_unsigned("mds", mds);
  f->dump_unsigned("tid", tid);
}

std::list<mds_table_pending_t> mds_table_pending_t::generate_test_instances()
{
  std::list<mds_table_pending_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().reqid = 234;
  ls.back().mds = 2;
  ls.back().tid = 35434;
  return ls;
}

// 请求键没有独立版本头，外层记录直接嵌入两个分量。
void metareqid_t::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  // 先写来源实体，再写其事务号，重试次数不属于身份。
  encode(name, bl);
  encode(tid, bl);
}

// 从消息或日志中重建可用于查找在途请求的联合键。
void metareqid_t::decode(ceph::buffer::list::const_iterator &p) {
  using ceph::decode;
  // 依照写入顺序同时恢复来源和事务号。
  decode(name, p);
  decode(tid, p);
}

void metareqid_t::dump(ceph::Formatter* f) const {
  f->dump_object("entity", name);
  f->dump_unsigned("tid", tid);
}

void metareqid_t::print(std::ostream& out) const {
  out << name << ":" << tid;
}

std::list<metareqid_t> metareqid_t::generate_test_instances() {
  std::list<metareqid_t> ls;
  ls.emplace_back();
  ls.push_back(metareqid_t(entity_name_t::CLIENT(123), 456));
  return ls;
}

// 为不支持文件锁重连的对端写出最早的能力记录。
void old_cap_reconnect_t::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  // 路径后紧跟旧定长结构，没有锁数据长度或锁正文。
  encode(path, bl);
  encode(capinfo, bl);
}

// 按早期重连格式读取路径和能力信息。
void old_cap_reconnect_t::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  // 旧结构已包含历史占位字段，读取后不再消费锁数据。
  decode(path, bl);
  decode(capinfo, bl);
}

/*
 * dirfrag_t
 */
void dirfrag_t::print(std::ostream& out) const {
  out << ino;
  if (!frag.is_root()) {
    out << "." << frag;
  }
}

// 将目录编号与分片标识连续写出，供跨节点引用同一分片。
void dirfrag_t::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  // 分片仅在所属目录内有意义，目录编号必须一同传输。
  encode(ino, bl);
  encode(frag, bl);
}

// 从外层记录中恢复目录分片的复合地址。
void dirfrag_t::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  // 依次取回目录编号和描述哈希范围的分片值。
  decode(ino, bl);
  decode(frag, bl);
}

void dirfrag_t::dump(ceph::Formatter *f) const {
  f->dump_unsigned("ino", ino);
  f->dump_unsigned("frag", frag);
}

std::list<dirfrag_t> dirfrag_t::generate_test_instances() {
  std::list<dirfrag_t> ls;
  ls.emplace_back();
  ls.push_back(dirfrag_t(1, frag_t((1<<23), 2)));
  ls.push_back(dirfrag_t(2, frag_t()));
  return ls;
}

/*
 * inode_load_vec_t
 */
// 按固定槽位顺序写出 inode 的读写热度。
void inode_load_vec_t::encode(bufferlist &bl) const
{
  ENCODE_START(2, 2, bl);
  // 每个计数器独立编码，外层没有额外的数组长度字段。
  for (const auto &i : vec) {
    encode(i, bl);
  }
  ENCODE_FINISH(bl);
}

// 用本地固定槽数读取 inode 负载记录。
void inode_load_vec_t::decode(bufferlist::const_iterator &p)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, p);
  // 保持先读后写的槽位含义，避免交换两类热度。
  for (auto &i : vec) {
    decode(i, p);
  }
  DECODE_FINISH(p);
}

void inode_load_vec_t::dump(Formatter *f) const
{
  f->open_array_section("Decay Counters");
  for (const auto &i : vec) {
    f->open_object_section("Decay Counter");
    i.dump(f);
    f->close_section();
  }
  f->close_section();
}

std::list<inode_load_vec_t> inode_load_vec_t::generate_test_instances()
{
  std::list<inode_load_vec_t> ls;
  ls.push_back(inode_load_vec_t(DecayRate()));
  return ls;
}


/*
 * dirfrag_load_vec_t
 */

// 将目录分片的五类操作热度保存为一个版本记录。
void dirfrag_load_vec_t::encode(ceph::buffer::list &bl) const {
  ENCODE_START(2, 2, bl);
  // 每轮写一个衰减计数器，槽位编号由数组顺序隐含。
  for (const auto &i : vec) {
    encode(i, bl);
  }
  ENCODE_FINISH(bl);
}

// 恢复可继续参与目录负载计算的分类计数。
void dirfrag_load_vec_t::decode(ceph::buffer::list::const_iterator &p) {
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, p);
  // 按固定顺序填回所有槽位，流中不另带操作类型。
  for (auto &i : vec) {
    decode(i, p);
  }
  DECODE_FINISH(p);
}

void dirfrag_load_vec_t::dump(Formatter *f) const
{
  f->open_array_section("Decay Counters");
  for (const auto &i : vec) {
    f->open_object_section("Decay Counter");
    i.dump(f);
    f->close_section();
  }
  f->close_section();
}

void dirfrag_load_vec_t::dump(Formatter *f, const DecayRate& rate) const
{
  f->dump_float("meta_load", meta_load());
  f->dump_float("IRD", get(META_POP_IRD).get());
  f->dump_float("IWR", get(META_POP_IWR).get());
  f->dump_float("READDIR", get(META_POP_READDIR).get());
  f->dump_float("FETCH", get(META_POP_FETCH).get());
  f->dump_float("STORE", get(META_POP_STORE).get());
}

void dirfrag_load_vec_t::print(std::ostream& out) const {
  CachedStackStringStream css;
  *css << std::setprecision(1) << std::fixed
       << "[pop"
          " IRD:" << vec[0]
       << " IWR:" << vec[1]
       << " RDR:" << vec[2]
       << " FET:" << vec[3]
       << " STR:" << vec[4]
       << " *LOAD:" << meta_load() << "]";
  out << css->strv();
}

std::list<dirfrag_load_vec_t> dirfrag_load_vec_t::generate_test_instances()
{
  std::list<dirfrag_load_vec_t> ls;
  ls.push_back(dirfrag_load_vec_t(DecayRate()));
  return ls;
}

/*
 * mds_load_t
 */
void mds_load_t::print(std::ostream& out) const {
  out << "mdsload<" << auth << "/" << all
      << ", req " << req_rate
      << ", hr " << cache_hit_rate
      << ", qlen " << queue_len
	<< ", cpu " << cpu_load_avg
      << ">";
}

// 将同一轮采集的权威负载、总体负载和运行指标发给其他 MDS。
void mds_load_t::encode(bufferlist &bl) const {
  ENCODE_START(2, 2, bl);
  // 两种统计范围分开保存，接收端可按均衡模式选择权重。
  encode(auth, bl);
  encode(all, bl);
  // 请求速率、命中率、队列长度和处理器负载随两组热度传输。
  encode(req_rate, bl);
  encode(cache_hit_rate, bl);
  encode(queue_len, bl);
  encode(cpu_load_avg, bl);
  ENCODE_FINISH(bl);
}

// 从均衡心跳恢复发送方的负载样本。
void mds_load_t::decode(bufferlist::const_iterator &bl) {
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 先还原两组分类热度，保留各自的统计范围。
  decode(auth, bl);
  decode(all, bl);
  // 按发送顺序恢复各个标量，综合得分留给本地均衡器计算。
  decode(req_rate, bl);
  decode(cache_hit_rate, bl);
  decode(queue_len, bl);
  decode(cpu_load_avg, bl);
  DECODE_FINISH(bl);
}

void mds_load_t::dump(Formatter *f) const
{
  f->dump_float("request rate", req_rate);
  f->dump_float("cache hit rate", cache_hit_rate);
  f->dump_float("queue length", queue_len);
  f->dump_float("cpu load", cpu_load_avg);
  f->open_object_section("auth dirfrag");
  auth.dump(f);
  f->close_section();
  f->open_object_section("all dirfrags");
  all.dump(f);
  f->close_section();
}

std::list<mds_load_t> mds_load_t::generate_test_instances()
{
  std::list<mds_load_t> ls;
  ls.push_back(mds_load_t(DecayRate()));
  return ls;
}

/*
 * cap_reconnect_t
 */
// 为重连能力加版本头，复用带文件锁数据的旧格式作为前缀。
void cap_reconnect_t::encode(bufferlist& bl) const {
  ENCODE_START(2, 1, bl);
  // 先写路径、能力头和文件锁正文，保证旧读取方能消费公共部分。
  encode_old(bl); // extract out when something changes
  // 第二版在锁数据之后追加快照刷新边界。
  encode(snap_follows, bl);
  ENCODE_FINISH(bl);
}

// 生成支持文件锁但不要求独立版本头的能力记录。
void cap_reconnect_t::encode_old(bufferlist& bl) const {
  using ceph::encode;
  // 先写相对路径，其起点保存在后面的能力头中。
  encode(path, bl);
  // 编码前按实际锁数据字节数更新头部，即使正文为空也要覆盖旧长度。
  capinfo.flock_len = flockbl.length();
  // 先发送含长度的能力头，让接收端知道随后需读取多少字节。
  encode(capinfo, bl);
  // 锁正文不再附加长度，否则会使下一个字段错位。
  ceph::encode_nohead(flockbl, bl);
}

// 从带版本头的能力记录恢复公共内容和可选快照进度。
void cap_reconnect_t::decode(bufferlist::const_iterator& bl) {
  DECODE_START(2, bl);
  // 先消费可变长锁数据，迭代器才指向追加字段。
  decode_old(bl); // extract out when something changes
  // 第一版没有快照进度，只有第二版及以后才读取它。
  if (struct_v >= 2)
    decode(snap_follows, bl);
  DECODE_FINISH(bl);
}

// 读取带锁数据的旧重连格式，供新版解码复用。
void cap_reconnect_t::decode_old(bufferlist::const_iterator& bl) {
  using ceph::decode;
  // 先取路径和能力头，取得正文的字节长度。
  decode(path, bl);
  decode(capinfo, bl);
  // 仅收集锁状态字节，实际恢复锁还需结合客户端身份和目标 inode。
  ceph::decode_nohead(capinfo.flock_len, flockbl, bl);
}

void cap_reconnect_t::dump(Formatter *f) const
{
  f->dump_string("path", path);
  f->dump_int("cap_id", capinfo.cap_id);
  f->dump_string("cap wanted", ccap_string(capinfo.wanted));
  f->dump_string("cap issued", ccap_string(capinfo.issued));
  f->dump_int("snaprealm", capinfo.snaprealm);
  f->dump_int("path base ino", capinfo.pathbase);
  f->dump_string("has file locks", capinfo.flock_len ? "true" : "false");
}

std::list<cap_reconnect_t> cap_reconnect_t::generate_test_instances()
{
  std::list<cap_reconnect_t> ls;
  ls.emplace_back();
  ls.back().path = "/test/path";
  ls.back().capinfo.cap_id = 1;
  return ls;
}

/*
 * snaprealm_reconnect_t
 */
// 新版重连消息给每个快照域添加独立版本边界。
void snaprealm_reconnect_t::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 域编号、序列号和父域沿用旧版字段布局。
  encode_old(bl); // extract out when something changes
  ENCODE_FINISH(bl);
}

// 旧消息直接嵌入快照域结构，不额外写版本头。
void snaprealm_reconnect_t::encode_old(bufferlist& bl) const {
  using ceph::encode;
  encode(realm, bl);
}

// 解码带版本边界的快照域记录。
void snaprealm_reconnect_t::decode(bufferlist::const_iterator& bl) {
  DECODE_START(1, bl);
  // 公共域信息读完后由外层结束宏处理兼容尾部。
  decode_old(bl); // extract out when something changes
  DECODE_FINISH(bl);
}

// 旧版按定长布局恢复域标识及其父子关系。
void snaprealm_reconnect_t::decode_old(bufferlist::const_iterator& bl) {
  using ceph::decode;
  decode(realm, bl);
}

void snaprealm_reconnect_t::dump(Formatter *f) const
{
  f->dump_int("ino", realm.ino);
  f->dump_int("seq", realm.seq);
  f->dump_int("parent", realm.parent);
}

std::list<snaprealm_reconnect_t> snaprealm_reconnect_t::generate_test_instances()
{
  std::list<snaprealm_reconnect_t> ls;
  ls.emplace_back();
  ls.back().realm.ino = 0x10000000001ULL;
  ls.back().realm.seq = 2;
  ls.back().realm.parent = 1;
  return ls;
}

void EstimatedReplayTime::print(std::ostream& out) {
  out << "replay: " << percent_complete << "% complete - elapsed time: "
      << elapsed_time << ", estimated time remaining: " << estimated_time;
}

/*
 * file block diffs
 */
// 请求成功时将本轮快照差异和续扫位置打包到额外应答。
void BlockDiff::encode(bufferlist& bl) const {
  using ceph::encode;
  ENCODE_START(1, 1, bl);
  // 先写扫描结果和对象下标，再写按文件字节位置合并的差异区间。
  encode(rval, bl);
  encode(scan_idx, bl);
  encode(blocks, bl);
  ENCODE_FINISH(bl);
}

// 客户端在请求成功后从额外应答读取本批差异。
void BlockDiff::decode(bufferlist::const_iterator &p) {
  using ceph::decode;
  DECODE_START(1, p);
  // 扫描结果与下次起始对象分别恢复，后续区间使用字节单位。
  decode(rval, p);
  decode(scan_idx, p);
  decode(blocks, p);
  DECODE_FINISH(p);
}

void BlockDiff::dump(Formatter *f) const {
  f->dump_int("rval", rval);
  f->dump_unsigned("scan_idx", scan_idx);
  f->dump_stream("blocks") << blocks;
}

std::list<BlockDiff> BlockDiff::generate_test_instances()
{
  std::list<BlockDiff> ls;
  ls.push_back(BlockDiff());
  ls.push_back(BlockDiff());
  ls.back().rval = 0;
  ls.back().scan_idx = 1;
  ls.back().blocks.union_insert(0, 200);
  return ls;
}

void BlockDiff::print(ostream& out) const
{
  out << "{rval: " << rval << ", scan_idx=" << scan_idx << ", blocks=" << blocks << "}";
}

void SubvolumeMetric::dump(Formatter *f) const {
  f->dump_string("subvolume_path", subvolume_path);
  f->dump_unsigned("read_ops", read_ops);
  f->dump_unsigned("write_ops", write_ops);
  f->dump_unsigned("read_size", read_size);
  f->dump_unsigned("write_size", write_size);
  f->dump_unsigned("avg_read_latency", avg_read_latency);
  f->dump_unsigned("avg_write_latency", avg_write_latency);
  f->dump_unsigned("time_window_sec", time_stamp);
  f->dump_unsigned("quota_bytes", quota_bytes);
  f->dump_unsigned("used_bytes", used_bytes);
}

std::ostream& operator<<(std::ostream& os, const SubvolumeMetric &m) {
  os << "{subv_path=" << m.subvolume_path
     << ", read_ops=" << m.read_ops
     << ", write_ops=" << m.write_ops
     << ", read_size=" << m.read_size
     << ", write_size=" << m.write_size
     << ", avg_read_lat=" << m.avg_read_latency
     << ", avg_write_lat=" << m.avg_write_latency
     << ", time_window_sec=" << m.time_stamp
     << ", quota_bytes=" << m.quota_bytes
     << ", used_bytes=" << m.used_bytes << "}";
  return os;
}
