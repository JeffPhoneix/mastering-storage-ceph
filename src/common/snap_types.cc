// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "snap_types.h"
#include "common/Formatter.h"
#include "include/ceph_fs_encoder.h"
#include "include/container_ios.h"
#include "include/types.h" // for the ceph_mds_snap_realm encoder

// 将基础快照域追加到轨迹，头部计数决定后续两个数组的边界。
void SnapRealmInfo::encode(ceph::buffer::list& bl) const
{
  // 在编码前按实际元素数回填，不能沿用上次编码时的长度。
  h.num_snaps = my_snaps.size();
  h.num_prior_parent_snaps = prior_parent_snaps.size();
  using ceph::encode;
  // 先写固定头，让读端在取数组前得到两组计数。
  encode(h, bl);
  // 省去容器自身的长度，先放本域快照再放旧父域快照。
  ceph::encode_nohead(my_snaps, bl);
  ceph::encode_nohead(prior_parent_snaps, bl);
}

// 消费一段基础快照域，游标随后可用于解码下一个域。
void SnapRealmInfo::decode(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  // 先取头部，两个计数都以快照号个数为单位。
  decode(h, bl);
  // 按各自计数顺序读取，无需再从数组开头取长度。
  ceph::decode_nohead(h.num_snaps, my_snaps, bl);
  ceph::decode_nohead(h.num_prior_parent_snaps, prior_parent_snaps, bl);
}

void SnapRealmInfo::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("ino", ino());
  f->dump_unsigned("parent", parent());
  f->dump_unsigned("seq", seq());
  f->dump_unsigned("parent_since", parent_since());
  f->dump_unsigned("created", created());

  f->open_array_section("snaps");
  for (auto p = my_snaps.begin(); p != my_snaps.end(); ++p)
    f->dump_unsigned("snap", *p);
  f->close_section();

  f->open_array_section("prior_parent_snaps");
  for (auto p = prior_parent_snaps.begin(); p != prior_parent_snaps.end(); ++p)
    f->dump_unsigned("snap", *p);
  f->close_section();
}

std::list<SnapRealmInfo> SnapRealmInfo::generate_test_instances()
{
  std::list<SnapRealmInfo> o;
  o.emplace_back();
  o.push_back(SnapRealmInfo(1, 10, 10, 0));
  o.push_back(SnapRealmInfo(1, 10, 10, 0));
  o.back().my_snaps.push_back(10);
  o.push_back(SnapRealmInfo(1, 10, 10, 5));
  o.back().my_snaps.push_back(10);
  o.back().prior_parent_snaps.push_back(3);
  o.back().prior_parent_snaps.push_back(5);
  return o;
}

// -- "new" SnapRealmInfo --

// 为支持扩展域信息的客户端生成带版本的轨迹段。
void SnapRealmInfoNew::encode(ceph::buffer::list& bl) const
{
  using ceph::encode;
  // 版本二保留版本一前缀，新增标志位放在末尾。
  ENCODE_START(2, 1, bl);
  // 内层基础域沿用固定头和无长度数组的格式。
  encode(info, bl);
  // 修改时间和属性变更号随域信息一起传递。
  encode(last_modified, bl);
  encode(change_attr, bl);
  // 末尾标志包含快照目录可见性。
  encode(flags, bl);
  ENCODE_FINISH(bl);
}

// 恢复一个扩展快照域，外层版本独立于内部域序号。
void SnapRealmInfoNew::decode(ceph::buffer::list::const_iterator& bl)
{
  using ceph::decode;
  DECODE_START(2, bl);
  // 先取两个版本共有的基础域和变更元数据。
  decode(info, bl);
  decode(last_modified, bl);
  decode(change_attr, bl);
  // 版本一不改写标志，客户端用新实例解码时其值为零。
  if (struct_v >= 2) {
    decode(flags, bl);
  }
  // 跳过可兼容的未知尾部，避免影响下一域的解码。
  DECODE_FINISH(bl);
}

void SnapRealmInfoNew::dump(ceph::Formatter *f) const
{
  info.dump(f);
  f->dump_stream("last_modified") << last_modified;
  f->dump_unsigned("change_attr", change_attr);
  f->dump_bool("is_snapdir_visible", flags & SNAPDIR_VISIBILITY);
}

std::list<SnapRealmInfoNew> SnapRealmInfoNew::generate_test_instances()
{
  std::list<SnapRealmInfoNew> o;
  o.emplace_back();
  o.push_back(SnapRealmInfoNew(SnapRealmInfo(1, 10, 10, 0), utime_t(), 0, 1));
  o.push_back(SnapRealmInfoNew(SnapRealmInfo(1, 10, 10, 0), utime_t(), 1, 1));
  o.back().info.my_snaps.push_back(10);
  o.push_back(SnapRealmInfoNew(SnapRealmInfo(1, 10, 10, 5), utime_t(), 2, 1));
  o.back().info.my_snaps.push_back(10);
  o.back().info.prior_parent_snaps.push_back(3);
  o.back().info.prior_parent_snaps.push_back(5);
  return o;
}

// -----

// 在替换写上下文前检查快照序列，失败时调用方可保留原上下文。
bool SnapContext::is_valid() const
{
  // seq is a valid snapid
  // 拒绝超过普通快照号范围的保留值。
  if (seq > CEPH_MAXSNAP)
    return false;
  // 没有存活快照时只检查序号上限。
  if (!snaps.empty()) {
    // seq >= snaps[0]
    // 最新存活快照不能晚于上下文序号。
    if (snaps[0] > seq)
      return false;
    // snaps[] is descending
    // 用前一项作严格上界，逐项检查剩余快照。
    snapid_t t = snaps[0];
    for (unsigned i=1; i<snaps.size(); i++) {
      // 相等也会失败，零不能再有后继，但末项为零不会单独被拒绝。
      if (snaps[i] >= t || t == 0)
	return false;
      // 当前项成为下一轮上界。
      t = snaps[i];
    }
  }
  return true;
}

// 将写入序号与同一时刻的快照列表一起追加。
void SnapContext::encode(ceph::buffer::list& bl) const {
  using ceph::encode;
  // 先写序号，即使没有存活快照也要保留它。
  encode(seq, bl);
  // 普通向量编码自带计数，与快照域的无头数组不同。
  encode(snaps, bl);
}

// 从缓冲区还原上下文，格式解码不执行顺序校验。
void SnapContext::decode(ceph::buffer::list::const_iterator& bl) {
  using ceph::decode;
  // 依次恢复序号和列表，保持发送端的快照顺序。
  decode(seq, bl);
  decode(snaps, bl);
}

void SnapContext::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("seq", seq);
  f->open_array_section("snaps");
  for (auto p = snaps.cbegin(); p != snaps.cend(); ++p)
    f->dump_unsigned("snap", *p);
  f->close_section();
}

std::list<SnapContext> SnapContext::generate_test_instances()
{
  std::list<SnapContext> o;
  o.emplace_back();
  std::vector<snapid_t> v;
  o.push_back(SnapContext(10, v));
  v.push_back(18);
  v.push_back(3);
  v.push_back(1);
  o.push_back(SnapContext(20, v));
  return o;
}

std::ostream& operator<<(std::ostream& out, const SnapContext& snapc) {
  return out << snapc.seq << "=" << snapc.snaps;
}
