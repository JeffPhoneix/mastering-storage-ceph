// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004- Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "snap.h"
#include "common/Formatter.h"
#include "common/debug.h"

#include <ostream>
#include <sstream>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds.snap "

using namespace std;
/*
 * SnapInfo
 */

// 写入第四版快照描述，保留第二版可读的基础字段顺序。
void SnapInfo::encode(bufferlist& bl) const
{
  // 兼容版本为二，后续扩展追加在基础字段之后。
  ENCODE_START(4, 2, bl);
  // 快照号和创建目录号共同定位描述的来源。
  encode(snapid, bl);
  encode(ino, bl);
  // 时间和短名随记录保存，派生长名不参与编码。
  encode(stamp, bl);
  encode(name, bl);
  // 第三版加入键值元数据，第四版再追加备用名称。
  encode(metadata, bl);
  encode(alternate_name, bl);
  // 回填本条记录的编码长度。
  ENCODE_FINISH(bl);
}

// 按版本读取快照描述，避免从旧记录后方误取扩展字段。
void SnapInfo::decode(bufferlist::const_iterator& bl)
{
  // 兼容早于第二版长度头的旧记录。
  DECODE_START_LEGACY_COMPAT_LEN(4, 2, 2, bl);
  // 按写入顺序恢复快照身份和目录归属。
  decode(snapid, bl);
  decode(ino, bl);
  // 时间戳与短名属于所有版本共有的部分。
  decode(stamp, bl);
  decode(name, bl);
  // 从第三版开始才有元数据映射。
  if (struct_v >= 3) {
    decode(metadata, bl);
  }
  // 第四版才携带独立的备用名称。
  if (struct_v >= 4) {
    decode(alternate_name, bl);
  }
  // 按记录边界结束解码，跳过可兼容的未知尾部。
  DECODE_FINISH(bl);
}

void SnapInfo::dump(Formatter *f) const
{
  f->dump_unsigned("snapid", snapid);
  f->dump_unsigned("ino", ino);
  f->dump_stream("stamp") << stamp;
  f->dump_string("name", name);
  f->open_object_section("metadata");
  for (auto &[key, value] : metadata) {
    f->dump_string(key, value);
  }
  f->close_section();
}

/* Will metadata operation succeed?
 *
 * NOTE: Call this method before projecting the inode to check if snap metadata
 * will be mutated successfully. This avoids un-projecting the inode and rolling
 * back the transaction in case the mutation fails.
 */
// 用操作模式和键是否存在预判能否修改，值的内容不参与判断。
bool SnapInfo::will_md_op_succeed(const string& key, const string& val,
                                  const unsigned int op_flag) const {
  // 普通创建允许新增和覆盖，两种情况都通过。
  if (op_flag == CEPH_SNAP_MD_OP_CREATE) {
    // CREATE flags adds k-v pair if absent and updates if k-v is present.
    if (metadata.count(key) == 0) {
      dout(10) << __func__ << " snapshot metadata op will pass: create is "
               << "being attempted with CREATE flag. op_flag=" << op_flag
               << dendl;
    } else if (metadata.count(key) > 0) {
      dout(10) << __func__ << " snapshot metadata op will pass: update is "
               << "being attempted with CREATE flag. op_flag=" << op_flag
               << dendl;
    }
  } else if (op_flag == (CEPH_SNAP_MD_OP_CREATE | CEPH_SNAP_MD_OP_EXCL)) {
    // 排他创建要求键尚不存在。
    // 已有同名键时拒绝覆盖，调用方可在投影前返回错误。
    if (metadata.count(key) > 0) {
      dout(10) << __func__ << " snapshot metadata op will fail: update would "
               << "be attempted in with EXCL flag. op_flag=" << op_flag
               << dendl;
      return false;
    }
  } else if (op_flag == CEPH_SNAP_MD_OP_REMOVE) {
    // 删除必须针对现有键，缺失时不能视为成功。
    // 预检失败时保持原映射不变。
    if (metadata.count(key) == 0) {
      dout(10) << __func__ << " snapshot metadata op will fail: remove would "
               << "be attempted for a non-existing key. op_flag=" << op_flag
               << dendl;
      return false;
    }
  } else if (op_flag == CEPH_SNAP_MD_OP_UPDATE) {
    // 仅更新模式与普通创建不同，不允许补建缺失的键。
    // 拦住缺键更新，避免执行阶段的赋值操作意外插入。
    if (metadata.count(key) == 0) {
      dout(10) << __func__ << " snapshot metadata op will fail: update would "
               << "be attempted for a non-existing key. op_flag=" << op_flag
               << dendl;
      return false;
    }
  } else {
    // 其余标志组合均按无效请求拒绝。
    // NOTE: in case of wrong mode/op_flag value, client code exits with
    // appropriate error number instead of contacting MDS with wrong
    // mode/op_flag value.
    // NOTE: Aborting on receiving wrong flag (via ceph_assert() or otherwise)
    // is to be avoided since a corrupted client can be used to deliberately
    // crash MDS by sending wrong op_mode flag.
    return false;
  }

  // 通过预检只表示可以执行，尚未改变键值或提交日志。
  return true;
}

// Perform metadata operation indicated by op_flag.
//
// NOTE: to avoid unprojecting the inode and rolling back the transaction for
// snap metadata mutation in case of failure, call this method only when success
// is guaranteed. whether success is guaranted or not, can be found out by
// will_md_op_succeed(), which is present here as well as in SnapRealm.cc.
// 在投影快照描述中应用已经通过预检的元数据操作。
void SnapInfo::do_md_op(const string& key, const string& val,
                        const unsigned int op_flag) {
  // 普通创建兼有写入和覆盖语义。
  if (op_flag == CEPH_SNAP_MD_OP_CREATE) {
    metadata.insert_or_assign(key, val);
  } else if (op_flag == (CEPH_SNAP_MD_OP_CREATE | CEPH_SNAP_MD_OP_EXCL)) {
    // 排他创建只插入，由预检确保键未被占用。
    metadata.emplace(key, val);
  } else if (op_flag == CEPH_SNAP_MD_OP_REMOVE) {
    // 删除只使用键，忽略请求值。
    metadata.erase(key);
  } else if (op_flag == CEPH_SNAP_MD_OP_UPDATE) {
    // 更新依赖预检保证键存在，赋值接口自身也能插入新键。
    metadata.insert_or_assign(key, val);
  }
}

std::list<SnapInfo> SnapInfo::generate_test_instances()
{
  std::list<SnapInfo> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().snapid = 1;
  ls.back().ino = 2;
  ls.back().stamp = utime_t(3, 4);
  ls.back().name = "foo";
  ls.back().metadata = {{"foo", "bar"}};
  return ls;
}

ostream& operator<<(ostream& out, const SnapInfo &sn)
{
  return out << "snap(" << sn.snapid
	     << " " << sn.ino
	     << " '" << sn.name
	     << "' " << sn.stamp << ")";
}

// 为其他目录下展示的快照构造可反查来源的长名。
std::string_view SnapInfo::get_long_name() const
{
  // 首次使用或原名变化时重建，末个分隔符位置还能识别改名为旧名前缀的情况。
  if (long_name.empty() ||
      long_name.compare(1, name.size(), name) ||
      long_name.find_last_of("_") != name.size() + 1) {
    std::ostringstream oss;
    // 将目录号放在最后，解析方从末尾切分以保留名称内的下划线。
    oss << "_" << name << "_" << (unsigned long long)ino;
    // 把拼接结果保存在描述中，避免返回临时字符串的视图。
    long_name = oss.str();
  }
  // 返回值借用缓存，重建长名后旧视图可能失效。
  return long_name;
}

/*
 * snaplink_t
 */

// 编码旧父域关联，区间终点由外层映射的键提供。
void snaplink_t::encode(bufferlist& bl) const
{
  // 使用第二版的带长度记录头。
  ENCODE_START(2, 2, bl);
  // 先写父域节点号，再写关联开始的快照号。
  encode(ino, bl);
  encode(first, bl);
  ENCODE_FINISH(bl);
}

// 从旧域记录中还原一次父域关联。
void snaplink_t::decode(bufferlist::const_iterator& bl)
{
  // 兼容早期没有长度头的关联记录。
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 按编码顺序读取父域节点号和包含式起点。
  decode(ino, bl);
  decode(first, bl);
  DECODE_FINISH(bl);
}

void snaplink_t::dump(Formatter *f) const
{
  f->dump_unsigned("ino", ino);
  f->dump_unsigned("first", first);
}

std::list<snaplink_t> snaplink_t::generate_test_instances()
{
  std::list<snaplink_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().ino = 2;
  ls.back().first = 123;
  return ls;
}

ostream& operator<<(ostream& out, const snaplink_t &l)
{
  return out << l.ino << "@" << l.first;
}

/*
 * sr_t
 */

// 写出第八版域状态，保留第四版以来的字段布局前缀。
void sr_t::encode(bufferlist& bl) const
{
  // 第八版沿用标志字段表达可见性，兼容版本仍为四。
  ENCODE_START(8, 4, bl);
  // 先记录本域变更与创建序号。
  encode(seq, bl);
  encode(created, bl);
  // 分开保留最近创建进度与删除或全局父域所用的序号。
  encode(last_created, bl);
  encode(last_destroyed, bl);
  // 当前继承起点决定如何截取父域的快照集合。
  encode(current_parent_since, bl);
  // 先保存本域快照，再保存旧式父域区间。
  encode(snaps, bl);
  encode(past_parents, bl);
  // 独立保存旧父域快照号，换父后无需靠打开旧父域恢复这些编号。
  encode(past_parent_snaps, bl);
  // 标志位后追加修改时间和属性计数。
  encode(flags, bl);
  encode(last_modified, bl);
  encode(change_attr, bl);
  // 封闭本条域记录，便于旧读者跳过兼容的扩展字段。
  ENCODE_FINISH(bl);
}

// 按历史布局恢复快照域，并保留新版显式关闭快照目录的选择。
void sr_t::decode(bufferlist::const_iterator& p)
{
  // 兼容性检查使用版本六，实际字段布局由输入记录的版本决定。
  DECODE_START_LEGACY_COMPAT_LEN(6, 4, 4, p);
  // 第二版多写了一个字节，先消费它以对齐后续序号。
  if (struct_v == 2) {
    __u8 struct_v;
    decode(struct_v, p);  // yes, really: extra byte for v2 encoding only, see 6ee52e7d.
  }
  // 基础区按原顺序还原变更、创建和删除进度。
  decode(seq, p);
  decode(created, p);
  decode(last_created, p);
  decode(last_destroyed, p);
  // 读取当前继承下界、本域快照和旧父域关联。
  decode(current_parent_since, p);
  decode(snaps, p);
  decode(past_parents, p);
  // 第五版起直接保存历史快照号集合。
  if (struct_v >= 5)
    decode(past_parent_snaps, p);
  // 第六版才包含标志字，旧格式先清零再补默认可见位。
  if (struct_v >= 6)
    decode(flags, p);
  else
    flags = 0;
  // 第七版追加域修改时间和属性计数，供客户端辨别属性变化。
  if (struct_v >= 7) {
    decode(last_modified, p);
    decode(change_attr, p);
  }
  // ensure that after a cluster upgrade, snapshot visibility is enabled
  // by default.
  // 更早的记录没有任何标志，直接采用默认可见状态。
  if (struct_v < 6) {
    // struct_v < 6: `flags` member did not exist - initialize to default
    // state i.e. with snapshot visibility enabled.
    flags = SNAPDIR_VISIBILITY;
  } else if (struct_v < 8) {
    // 第六、七版保留已有属性并补上可见位，第八版起尊重原值。
    // struct_v 6-7: `flags` member exists but didn't have the snapshot
    // visibility bit set. So, set it in-memory.
    flags |= SNAPDIR_VISIBILITY;
  }
  // 结束本条记录的读取，保留迭代器供外层继续解码。
  DECODE_FINISH(p);
}

void sr_t::dump(Formatter *f) const
{
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("created", created);
  f->dump_unsigned("last_created", last_created);
  f->dump_unsigned("last_destroyed", last_destroyed);
  f->dump_stream("last_modified") << last_modified;
  f->dump_unsigned("change_attr", change_attr);
  f->dump_unsigned("is_snapdir_visible", is_snapdir_visible());
  f->dump_unsigned("current_parent_since", current_parent_since);

  f->open_array_section("snaps");
  for (map<snapid_t,SnapInfo>::const_iterator p = snaps.begin(); p != snaps.end(); ++p) {
    f->open_object_section("snapinfo");
    f->dump_unsigned("last", p->first);
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("past_parents");
  for (map<snapid_t,snaplink_t>::const_iterator p = past_parents.begin(); p != past_parents.end(); ++p) {
    f->open_object_section("past_parent");
    f->dump_unsigned("last", p->first);
    p->second.dump(f);
    f->close_section();
  }
  f->close_section();

  f->open_array_section("past_parent_snaps");
  for (auto p = past_parent_snaps.begin(); p != past_parent_snaps.end(); ++p) {
    f->open_object_section("snapinfo");
    f->dump_unsigned("snapid", *p);
    f->close_section();
  }
  f->close_section();
}

std::list<sr_t> sr_t::generate_test_instances()
{
  std::list<sr_t> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().seq = 1;
  ls.back().created = 2;
  ls.back().last_created = 3;
  ls.back().last_destroyed = 4;
  ls.back().current_parent_since = 5;
  ls.back().snaps[123].snapid = 7;
  ls.back().snaps[123].ino = 8;
  ls.back().snaps[123].stamp = utime_t(9, 10);
  ls.back().snaps[123].name = "name1";
  ls.back().past_parents[12].ino = 12;
  ls.back().past_parents[12].first = 3;

  ls.back().past_parent_snaps.insert(5);
  ls.back().past_parent_snaps.insert(6);
  ls.back().last_modified = utime_t(9, 10);
  ls.back().change_attr++;
  return ls;
}

void sr_t::print(std::ostream& out) const {
  out << "sr_t(seq=" << seq
      << " created=" << created
      << " last_created=" << last_created
      << " last_destroyed=" << last_destroyed
      << " flags=" << flags << ")";
}

