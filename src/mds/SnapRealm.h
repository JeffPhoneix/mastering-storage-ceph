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

#ifndef CEPH_MDS_SNAPREALM_H
#define CEPH_MDS_SNAPREALM_H

#include <map>
#include <set>
#include <string_view>

#include "Capability.h"
#include "snap.h"
#include "include/xlist.h"
#include "include/elist.h"
#include "common/snap_types.h"

class CInode;
class MDCache;

// 一个快照域把共享快照继承关系的节点和需要通知的客户端组织在一起。
struct SnapRealm {
public:
  // 由所属节点创建，借用元数据缓存和节点本身。
  SnapRealm(MDCache *c, CInode *in);

  // 创建前只检查本域短名，继承快照使用带目录号的长名。
  bool exists(std::string_view name) const {
    // 本域记录按快照号索引，查重需逐条比较名称。
    for (auto p = srnode.snaps.begin(); p != srnode.snaps.end(); ++p) {
      // 任一同名记录都会使创建请求冲突。
      if (p->second.name == name)
	return true;
    }
    // 遍历结束仍未命中才允许继续检查新名称。
    return false;
  }

  // 调用者须先确认快照属于本域，预检不会修改元数据。
  bool will_md_op_succeed(const snapid_t snap_id, const std::string& md_key,
                          const std::string& md_val,
                          const unsigned int op_flag) const;

  // 从域记录中移除已不在可见集合里的旧父域快照。
  void prune_past_parent_snaps();
  // 判断是否还保存历史编号，其中可能有尚未清理的删除项。
  bool has_past_parent_snaps() const {
    return !srnode.past_parent_snaps.empty();
  }

  // 用本域和适用的父域记录重建快照号集合。
  void build_snap_set() const;
  // 在闭区间内收集快照描述的借用指针，默认查全部。
  void get_snap_info(std::map<snapid_t, const SnapInfo*>& infomap, snapid_t first=0, snapid_t last=CEPH_NOSNAP);

  // 获取从本域到祖先的旧格式客户端编码。
  const ceph::buffer::list& get_snap_trace() const;
  // 获取带修改时间、属性计数和标志的新版编码。
  const ceph::buffer::list& get_snap_trace_new() const;
  // 同时生成两种格式，供不同特性的客户端选用。
  void build_snap_trace() const;

  // 给定可见快照号，按访问目录决定返回短名或长名。
  std::string_view get_snapname(snapid_t snapid, inodeno_t atino);
  // 在指定区间反查名称，所有可用来源都未命中时返回零。
  snapid_t resolve_snapname(std::string_view name, inodeno_t atino, snapid_t first=0, snapid_t last=CEPH_NOSNAP);

  // 返回域持有的升序快照号集合，后续重建会修改它。
  const std::set<snapid_t>& get_snaps() const;
  // 返回带域序号及降序快照列表的对象操作上下文。
  const SnapContext& get_snap_context() const;
  // 祖先发生变化时由元数据缓存逐域标记失效。
  void invalidate_cached_snaps() {
    // 清零序号使后续检查能发现需要重新合并的快照。
    cached_seq = 0;
  }
  // 取创建进度，最近创建的快照可能已经删除。
  snapid_t get_last_created() {
    // 合并继承信息后再读取创建上界。
    check_cache();
    return cached_last_created;
  }
  // 取检查缓存时看到的全局删除进度。
  snapid_t get_last_destroyed() {
    // 即便本域未变，历史父域中的删除也会影响集合。
    check_cache();
    return cached_last_destroyed;
  }
  // 只查仍存在的最大快照号，空集合返回零。
  snapid_t get_newest_snap() {
    // 先排除已从历史父域删除的快照。
    check_cache();
    // 空域没有可供解引用的末项。
    if (cached_snaps.empty())
      return 0;
    else
      // 有序集合的末项就是最新可见快照。
      return *cached_snaps.rbegin();
  }
  // 取包含删除等变更在内的域序号。
  snapid_t get_newest_seq() {
    // 先合并适用的父域进度，避免只读本域序号。
    check_cache();
    return cached_seq;
  }

  // 查找严格晚于客户端已跟随序号的第一个快照。
  snapid_t get_snap_following(snapid_t follows) {
    // 先更新继承集合，再确定下一条快照边界。
    check_cache();
    const std::set<snapid_t>& s = get_snaps();
    // 跳过与输入相等的快照，避免重复处理。
    auto p = s.upper_bound(follows);
    // 有后继时返回其快照号。
    if (p != s.end())
      return *p;
    // 没有后继时用头版本哨兵表示。
    return CEPH_NOSNAP;
  }

  // 判断闭区间是否与当前可见快照集合相交。
  bool has_snaps_in_range(snapid_t first, snapid_t last) {
    // 使用已过滤删除项的域视图。
    check_cache();
    const auto& s = get_snaps();
    // 定位首个不小于下界的号即可判定整个区间。
    auto p = s.lower_bound(first);
    // 候选必须存在且不越过包含在内的上界。
    return (p != s.end() && *p <= last);
  }

  // 返回继承到的子卷根编号，零表示没有子卷根。
  inodeno_t get_subvolume_ino() {
    // 父域变化后重新确定子卷归属。
    check_cache();
    return cached_subvolume_ino;
  }

  // 根据当前目录连接或全局标志修正双向父子关系。
  void adjust_parent();

  // 从本域分出新域覆盖的子域和持有能力的节点。
  void split_at(SnapRealm *child);
  // 并入指定域或现有父域，返回后本对象已被释放。
  void merge_to(SnapRealm *newparent);

  // 按能力所属客户端登记通知对象。
  void add_cap(client_t client, Capability *cap) {
    // 同一客户端复用已有链表，键取自能力对象。
    auto em = client_caps.emplace(cap->get_client(),
				  member_offset(Capability, item_snaprealm_caps));
    // 挂入能力自带的链表节点，能力仍归原文件节点管理。
    em.first->second.push_back(&cap->item_snaprealm_caps);
  }
  // 从通知索引摘下能力，最后一项离开时删除客户端条目。
  void remove_cap(client_t client, Capability *cap) {
    // 必须在脱链前判断它是否为该客户端在域内的唯一能力。
    bool last_cap = cap->item_snaprealm_caps.is_singular();
    // 只解绑本域链表，不销毁能力。
    cap->item_snaprealm_caps.remove_myself();
    // 其余能力仍在时客户端仍需接收域通知。
    if (last_cap) {
      auto it = client_caps.find(client);
      // 传入的客户端必须与刚摘下的能力所属链表一致。
      ceph_assert(it != client_caps.end());
      // 空链表才能删除，否则会遗漏该客户端的通知。
      ceph_assert(it->second.empty());
      // 通知遍历依赖索引中的每条链表都非空。
      client_caps.erase(it);
    }
  }

  // realm state
  // 随节点编码保存的域状态，不包含运行时指针。
  sr_t srnode;

  // in-memory state
  // 通过所属元数据缓存访问全局域和本节点的快照表客户端。
  MDCache *mdcache;
  // 拥有本域的节点，关闭域时负责释放本对象。
  CInode *inode;

  // 当前打开的父域，无上级时为空。
  SnapRealm *parent = nullptr;
  // 仅跟踪已打开的直接子域，供拆分及递归失效使用。
  std::set<SnapRealm*> open_children;    // active children that are currently open

  // 以节点内嵌链表项跟踪本域持有客户端能力的节点。
  elist<CInode*> inodes_with_caps;             // for efficient realm splits
  // 按客户端汇集能力，域更新时据此选择通知接收者。
  std::map<client_t, elist<Capability*> > client_caps;   // to identify clients who need snap notifications

protected:
  // 读取派生数据前按序号、删除进度和域属性决定是否重建。
  void check_cache() const;

private:
  // 仅特殊全局节点为真，普通域也可能以它为父域。
  bool global;

  // cache
  // 合并后的变更序号，主动失效时清零。
  mutable snapid_t cached_seq;           // max seq over self and all past+present parents.
  // 创建进度可超过现存快照号的最大值。
  mutable snapid_t cached_last_created;  // max last_created over all past+present parents
  // 上次重建采用的全局删除序号。
  mutable snapid_t cached_last_destroyed;
  // 合并本域、历史父域及当前父域后去重的有序集合。
  mutable std::set<snapid_t> cached_snaps;
  // 按需从升序集合反向生成，重建时清空。
  mutable SnapContext cached_snap_context;
  // 旧格式按本域在前、祖先在后排列。
  mutable ceph::buffer::list cached_snap_trace;
  // 新格式独立缓存，不能与旧格式祖先记录混拼。
  mutable ceph::buffer::list cached_snap_trace_new;
  // 优先继承祖先的子卷根编号，零表示尚未找到。
  mutable inodeno_t cached_subvolume_ino = 0;
  // 上次重建采纳的域修改时间，时间变化也会使编码失效。
  mutable utime_t cached_last_modified = utime_t();
  // 上次编码的属性计数，捕获未分配新快照号的变更。
  mutable uint64_t cached_change_attr = 0;
};

std::ostream& operator<<(std::ostream& out, const SnapRealm &realm);
#endif
