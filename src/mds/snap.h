// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MDS_SNAP_H
#define CEPH_MDS_SNAP_H

#include <iosfwd>
#include <list>
#include <map>
#include <set>
#include <string>
#include <string_view>

#include "common/snap_types.h"
#include "include/buffer.h"
#include "include/object.h" // for snapid_t
#include "include/utime.h"

namespace ceph { class Formatter; }

/*
 * generic snap descriptor.
 */
// 快照描述既用于目录域记录，也用于快照表的创建和更新。
struct SnapInfo {
  // 写出持久字段，长名缓存可由名称和目录号重建。
  void encode(ceph::buffer::list &bl) const;
  // 按输入版本恢复基本信息和可选扩展字段。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;

  // 在投影前检查操作标志与键的存在性是否相容。
  bool will_md_op_succeed(const std::string& key, const std::string& val,
                          const unsigned int op_flag) const;
  // 仅对已通过预检的操作修改当前记录的键值表。
  void do_md_op(const std::string& key, const std::string& val,
                const unsigned int op_flag);

  static std::list<SnapInfo> generate_test_instances();

  // 借用按需生成的长名，记录改变后应重新取值。
  std::string_view get_long_name() const;

  // 创建时分配的快照号，重命名沿用此号。
  snapid_t snapid;
  // 创建快照的目录号，跨目录解析长名时用于消歧。
  inodeno_t ino;
  // 随描述保存的时间戳，目录元数据变更也可更新它。
  utime_t stamp;
  // 创建目录下使用的原名。
  std::string name;
  // 客户端创建请求附带的备用名称，独立于派生长名。
  std::string alternate_name;

  // 实际拼接顺序为下划线、原名、下划线、十进制目录号。
  mutable std::string long_name; ///< cached _$ino_$name
  // 以字符串键保存该快照的附加元数据。
  std::map<std::string,std::string> metadata;
};
WRITE_CLASS_ENCODER(SnapInfo)

// 相等比较只看编号、目录、时间和原名，元数据差异不会影响结果。
inline bool operator==(const SnapInfo &l, const SnapInfo &r)
{
  return l.snapid == r.snapid && l.ino == r.ino &&
	 l.stamp == r.stamp && l.name == r.name;
}

std::ostream& operator<<(std::ostream& out, const SnapInfo &sn);

/*
 * SnapRealm - a subtree that shares the same set of snapshots.
 */
struct SnapRealm;

// 旧父域关联把父目录号和生效起点保存在同一条记录中。
struct snaplink_t {
  // 区间终点由外层映射编码，此处只写父目录号和起点。
  void encode(ceph::buffer::list &bl) const;
  // 从历史关联恢复父域身份与起始快照号。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<snaplink_t> generate_test_instances();

  // 曾作为父域根的节点号。
  inodeno_t ino;
  // 关联生效的首个快照号，包含该号。
  snapid_t first;
};
WRITE_CLASS_ENCODER(snaplink_t)

std::ostream& operator<<(std::ostream& out, const snaplink_t &l);

// carry data about a specific version of a SnapRealm
// 保存可随节点投影和日志更新的一版快照域状态。
struct sr_t {
  // 让父域查找转向全局域，保留其余属性位。
  void mark_parent_global() { flags |= PARENT_GLOBAL; }
  // 解除全局父标志，恢复按目录连接查找父域。
  void clear_parent_global() { flags &= ~PARENT_GLOBAL; }
  // 查询本域是否继承全局域，与本域自身是否为全局域分开。
  bool is_parent_global() const { return flags & PARENT_GLOBAL; }

  // 标记此节点为子卷根，供后代判断创建快照的限制。
  void mark_subvolume() { flags |= SUBVOLUME; }
  // 解除本节点的子卷根标记，不改变祖先的标记。
  void clear_subvolume() { flags &= ~SUBVOLUME; }
  // 只检查本域标记，继承后的归属由域缓存计算。
  bool is_subvolume() const { return flags & SUBVOLUME; }

  // 打开快照目录可见位，不改变已有快照集合。
  void set_snapdir_visibility() { flags |= SNAPDIR_VISIBILITY; }
  // 清除可见位，保留全局父域与子卷属性。
  void unset_snapdir_visibility() { flags &= ~SNAPDIR_VISIBILITY; }
  // 查询编码给客户端的快照目录可见性。
  bool is_snapdir_visible() const { return flags & SNAPDIR_VISIBILITY; }

  // 编码本域进度、继承信息及客户端可见属性。
  void encode(ceph::buffer::list &bl) const;
  // 恢复域记录，并为缺少可见位的旧格式补默认值。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<sr_t> generate_test_instances();
  void print(std::ostream&) const;

  // 本域的变更序号，删除时也推进，零为初值。
  snapid_t seq = 0;                     // basically, a version/seq # for changes to _this_ realm.
  // 域记录中的创建序号，按快照序号而非墙钟时间表达。
  snapid_t created = 0;                 // when this realm was created.
  // 本域最近一次创建的快照号，删除时不回退。
  snapid_t last_created = 0;            // last snap created in _this_ realm.
  // 普通目录记录删除序号，切换到全局父域的文件借此保存原继承起点。
  snapid_t last_destroyed = 0;          // seq for last removal
  // 当前父域快照的包含式下界，默认从一开始继承。
  snapid_t current_parent_since = 1;
  // 以快照号索引本域直接创建的描述。
  std::map<snapid_t, SnapInfo> snaps;
  // 旧格式以关联终点为键，值记录父域和区间起点。
  std::map<snapid_t, snaplink_t> past_parents;  // key is "last" (or NOSNAP)
  // 换父时保留的历史快照号，读取时仍须过滤已删项。
  std::set<snapid_t> past_parent_snaps;
  // 本域修改时间，供缓存校验和新版客户端编码使用。
  utime_t last_modified;                // timestamp when this realm
                                        // was last changed.
  // 属性变更计数使同一时间戳内的修改也能被识别。
  uint64_t change_attr = 0;             // tracks changes to snap
                                        // realm attrs.

  // 各属性占独立位，可随同一份域记录持久化。
  enum {
    // 父域选择全局域。
    PARENT_GLOBAL	= 1 << 0,
    // 本节点具有子卷根属性。
    SUBVOLUME		= 1 << 1,
    // 第八版起可显式保存快照目录是否可见。
    SNAPDIR_VISIBILITY = 1 << 2,
  };

  // 新域默认显示快照目录，旧记录解码时另作兼容。
  __u32 flags = SNAPDIR_VISIBILITY; // snapdir visibility is always on by default
};
WRITE_CLASS_ENCODER(sr_t)

class MDCache;
#endif
