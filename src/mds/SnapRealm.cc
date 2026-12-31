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

#include "SnapRealm.h"
#include "CInode.h"
#include "CDentry.h"
#include "CDir.h"
#include "MDCache.h"
#include "MDSRank.h"
#include "SnapClient.h"
#include "common/debug.h"
#include "include/ceph_assert.h"

#include <string_view>


/*
 * SnapRealm
 */

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix _prefix(_dout, mdcache->mds->get_nodeid(), inode, srnode.seq, this)

using namespace std;

static std::ostream& _prefix(std::ostream *_dout, int whoami, const CInode *inode,
			     uint64_t seq, const SnapRealm *realm) {
  return *_dout << " mds." << whoami
		<< ".cache.snaprealm(" << inode->ino()
		<< " seq " << seq << " " << realm << ") ";
}

ostream& operator<<(ostream& out, const SnapRealm& realm) 
{
  out << "snaprealm(" << realm.inode->ino()
      << " seq " << realm.srnode.seq
      << " lc " << realm.srnode.last_created
      << " cr " << realm.srnode.created;
  if (realm.srnode.created != realm.srnode.current_parent_since)
    out << " cps " << realm.srnode.current_parent_since;
  out << " snaps=" << realm.srnode.snaps;
  if (realm.srnode.past_parent_snaps.size() > 0) {
    out << " past_parent_snaps=" << realm.srnode.past_parent_snaps;
  }

  if (realm.srnode.is_parent_global()) {
    out << " global";
  }
  if (realm.srnode.is_subvolume()) {
    out << " subvol";
  }
  out << " last_modified " << realm.srnode.last_modified
      << " change_attr " << realm.srnode.change_attr
      << " is_snapdir_visible " << realm.srnode.is_snapdir_visible()
      << " " << &realm << ")";
  return out;
}

// 建立节点与域的关联，用节点内嵌项组织持有能力的节点。
SnapRealm::SnapRealm(MDCache *c, CInode *in) :
    mdcache(c), inode(in), inodes_with_caps(member_offset(CInode, item_caps))
{
  // 全局域由保留的节点号识别，和以全局域为父的普通域分开处理。
  global = (inode->ino() == CEPH_INO_GLOBAL_SNAPREALM);
  // 根目录以节点修改时间初始化域时间。
  if (inode->ino() == CEPH_INO_ROOT) {
    srnode.last_modified = in->get_inode()->mtime;
  }
}

/*
 * get list of snaps for this realm.  we must include parents' snaps
 * for the intervals during which they were our parent.
 */
// 按继承区间合并可见快照，并更新域序号与创建进度。
void SnapRealm::build_snap_set() const
{
  dout(10) << "build_snap_set on " << *this << dendl;

  // 重建前丢弃旧集合，避免保留已删除或已不再继承的快照。
  cached_snaps.clear();

  // 全局域直接采用表客户端的完整视图。
  if (global) {
    // 由表客户端同时应用已收到提交信号的准备项。
    mdcache->mds->snapclient->get_snaps(cached_snaps);
    // 全局域不再沿目录层次继承。
    return;
  }

  // include my snaps
  // 本域创建的快照不受当前父域继承起点限制。
  for (const auto& p : srnode.snaps)
    cached_snaps.insert(p.first);

  // 换父时只保存了历史编号，旧父域可能已删除其中的快照。
  if (!srnode.past_parent_snaps.empty()) {
    // 先与当前快照表求交，无须重新打开旧父目录。
    set<snapid_t> snaps = mdcache->mds->snapclient->filter(srnode.past_parent_snaps);
    // 全部已删除时不能再取末项或据此推进序号。
    if (!snaps.empty()) {
      // 仍存的最大历史号同时约束变更和创建进度。
      snapid_t last = *snaps.rbegin();
      cached_seq = std::max(cached_seq, last);
      // 保留本域可能已经更高的创建进度。
      cached_last_created = std::max(cached_last_created, last);
    }
    // 集合插入会合并来自不同来源的同一快照号。
    cached_snaps.insert(snaps.begin(), snaps.end());
  }

  // 递归检查父域进度，无父域时用零与继承起点比较。
  snapid_t parent_seq = parent ? parent->get_newest_seq() : snapid_t(0);
  // 父域尚未达到继承起点时，不能带入它的早期快照。
  if (parent_seq >= srnode.current_parent_since) {
    // 从父域已合并的集合中继续截取本域可继承的部分。
    auto& snaps = parent->get_snaps();
    // 等于继承起点的快照也属于当前父域区间。
    auto p = snaps.lower_bound(srnode.current_parent_since);
    // 继承从下界到最新快照的整个后缀。
    cached_snaps.insert(p, snaps.end());
    // 即使区间内的快照已删光，父域变更序号仍可推进。
    cached_seq = std::max(cached_seq, parent_seq);
    // 创建进度单独合并，以免把删除序号当作快照号。
    cached_last_created = std::max(cached_last_created, parent->get_last_created());
  }
}

// 校验派生缓存，本域序号之外还要检查全局删除和属性变更。
void SnapRealm::check_cache() const
{
  snapid_t seq;
  snapid_t last_created;
  // 旧父域快照可在别处被删除，所有域都检查表客户端的删除进度。
  snapid_t last_destroyed = mdcache->mds->snapclient->get_last_destroyed();
  // 名称或元数据变更可能只更新域时间和属性计数。
  utime_t last_modified = srnode.last_modified;
  uint64_t change_attr = srnode.change_attr;
  // 全局域及其带全局父标志的子域按表客户端进度判断。
  if (global || srnode.is_parent_global()) {
    last_created = mdcache->mds->snapclient->get_last_created();
    // 创建和删除中较新的操作决定基准序号。
    seq = std::max(last_created, last_destroyed);
  } else {
    // 普通域先取自身记录，祖先变更还依靠逐域失效通知。
    last_created = srnode.last_created;
    seq = srnode.seq;
  }
  // 合并后的序号可能更大，但删除进度和时间须一致，属性计数也不能落后。
  if (cached_seq >= seq &&
      cached_last_destroyed == last_destroyed &&
      cached_last_modified == last_modified &&
      cached_change_attr >= change_attr) {
    // 四项均满足时复用集合、上下文和两种客户端编码。
    return;
  }

  // 旧上下文包含旧快照列表，下次使用时再按新集合构造。
  cached_snap_context.clear();

  // 保存本轮基准，合并父域时还可提高序号和创建进度。
  cached_seq = seq;
  cached_last_created = last_created;
  // 记录此次重建所依据的删除进度和属性状态。
  cached_last_destroyed = last_destroyed;
  cached_last_modified = last_modified;
  cached_change_attr = change_attr;

  // 先清除旧归属，避免换父后沿用原子卷根。
  cached_subvolume_ino = 0;
  // 有父域时优先继承其已确定的子卷根。
  if (parent)
    cached_subvolume_ino = parent->get_subvolume_ino();
  // 沿父链未找到子卷根时才采用本节点的子卷标志。
  if (!cached_subvolume_ino && srnode.is_subvolume())
    cached_subvolume_ino = inode->ino();

  // 先合并集合，全局域编码需要合并后的序号和列表。
  build_snap_set();

  // 用同一轮状态重新编码两份客户端域链。
  build_snap_trace();
  
  dout(10) << "check_cache rebuilt " << cached_snaps
	   << " seq " << seq
	   << " cached_seq " << cached_seq
	   << " cached_last_created " << cached_last_created
	   << " cached_last_destroyed " << cached_last_destroyed
     	   << " cached_last_modified " << cached_last_modified
           << " cached_change_attr " << cached_change_attr
	   << ")" << dendl;
}

// 返回经过继承和删除过滤的快照集合。
const set<snapid_t>& SnapRealm::get_snaps() const
{
  // 每次访问都检查主动失效及全局删除进度。
  check_cache();
  dout(10) << "get_snaps " << cached_snaps
	   << " (seq " << srnode.seq << " cached_seq " << cached_seq << ")"
	   << dendl;
  return cached_snaps;
}

/*
 * build vector in reverse sorted order
 */
// 首次使用时将域缓存转换为对象操作需要的快照上下文。
const SnapContext& SnapRealm::get_snap_context() const
{
  // 先检查域是否变化，重建会清除旧上下文。
  check_cache();

  // 序号为零时按当前集合填充，后续可直接复用。
  if (!cached_snap_context.seq) {
    // 变更序号可以大于向量中的所有快照号。
    cached_snap_context.seq = cached_seq;
    // 按去重后的数量分配位置，空集合也保留变更序号。
    cached_snap_context.snaps.resize(cached_snaps.size());
    unsigned i = 0;
    // 从最新快照向前填入，保持上下文要求的降序。
    for (set<snapid_t>::reverse_iterator p = cached_snaps.rbegin();
	 p != cached_snaps.rend();
	 ++p)
      cached_snap_context.snaps[i++] = *p;
  }

  return cached_snap_context;
}

// 按闭区间汇集本域、旧父域和当前父域的快照描述。
void SnapRealm::get_snap_info(map<snapid_t, const SnapInfo*>& infomap, snapid_t first, snapid_t last)
{
  // 同步域缓存后再分别从各来源查找记录。
  const set<snapid_t>& snaps = get_snaps();
  dout(10) << "get_snap_info snaps " << snaps << dendl;

  // include my snaps within interval [first,last]
  // 从本域首个达到下界的记录开始，包含等于上界的项。
  for (auto p = srnode.snaps.lower_bound(first); // first element >= first
       p != srnode.snaps.end() && p->first <= last;
       ++p)
    // 直接借用域内记录，调用者无需复制完整元数据。
    infomap[p->first] = &p->second;

  // 历史父域仅留下编号，需要向快照表补查描述。
  if (!srnode.past_parent_snaps.empty()) {
    set<snapid_t> snaps;
    // 先按调用方区间缩小待查的历史编号集合。
    for (auto p = srnode.past_parent_snaps.lower_bound(first); // first element >= first
	p != srnode.past_parent_snaps.end() && *p <= last;
	++p) {
      snaps.insert(*p);
    }

    map<snapid_t, const SnapInfo*> _infomap;
    // 批量查询时过滤已删除的旧父域快照。
    mdcache->mds->snapclient->get_snap_infos(_infomap, snaps);
    // 合并时保留已有的同号记录。
    infomap.insert(_infomap.begin(), _infomap.end());
  }

  // 当前父域的继承区间与请求相交时才继续上溯。
  if (srnode.current_parent_since <= last && parent)
    // 每层都收紧下界，避免带入成为父域之前的快照。
    parent->get_snap_info(infomap, std::max(first, srnode.current_parent_since), last);
}

// 为已知可见的快照选择访问目录下的显示名称。
std::string_view SnapRealm::get_snapname(snapid_t snapid, inodeno_t atino)
{
  // 优先查本域持有的快照描述。
  auto srnode_snaps_entry = srnode.snaps.find(snapid);
  if (srnode_snaps_entry != srnode.snaps.end()) {
    // 在创建目录访问时直接使用原名。
    if (atino == inode->ino())
      return srnode_snaps_entry->second.name;
    else
      // 其他目录需要附带创建目录号以区分同名快照。
      return srnode_snaps_entry->second.get_long_name();
  }

  // 旧父域已不在当前父链上，先查保存的历史编号。
  if (!srnode.past_parent_snaps.empty()) {
    // 只有曾经继承的编号才能从全局表取名。
    if (srnode.past_parent_snaps.count(snapid)) {
      // 查询可能因快照已被删除而返回空指针。
      const SnapInfo *sinfo = mdcache->mds->snapclient->get_snap_info(snapid);
      // 找到描述后按原创建目录判断是否需要长名。
      if (sinfo) {
	if (atino == sinfo->ino)
	  return sinfo->name;
	else
	  return sinfo->get_long_name();
      }
    }
  }

  // 未命中本域和历史记录时，输入必须落在当前父域的有效区间。
  ceph_assert(srnode.current_parent_since <= snapid);
  // 此接口要求传入可解析的编号，父链耗尽会触发断言。
  ceph_assert(parent);
  // 上溯时保留原访问目录，避免把祖先快照误显示成短名。
  return parent->get_snapname(snapid, atino);
}

// 在限定区间内将短名或带创建目录号的长名解析为快照号。
snapid_t SnapRealm::resolve_snapname(std::string_view n, inodeno_t atino, snapid_t first, snapid_t last)
{
  // first try me
  dout(10) << "resolve_snapname '" << n << "' in [" << first << "," << last << "]" << dendl;

  // 是否允许短名取决于访问目录与当前查找的域根是否相同。
  bool actual = (atino == inode->ino());
  string pname;
  inodeno_t pino;
  // 下划线开头的名字可能是继承快照的长名。
  if (n.length() && n[0] == '_') {
    // 从末尾切分，让快照原名中间仍能含下划线。
    size_t next_ = n.find_last_of('_');
    // 分隔符两侧都要有内容才提取名称和目录号。
    if (next_ > 1 && next_ + 1 < n.length()) {
      pname = n.substr(1, next_ - 1);
      // 按十进制读取目录号后缀，后续还需与记录中的编号比较。
      pino = atoll(n.data() + next_ + 1);
      dout(10) << " " << n << " parses to name '" << pname << "' dirino " << pino << dendl;
    }
  }

  // 只扫描本域中编号落在闭区间内的快照。
  for (auto p = srnode.snaps.lower_bound(first); // first element >= first
       p != srnode.snaps.end() && p->first <= last;
       ++p) {
    dout(15) << " ? " << p->second << dendl;
    //if (num && p->second.snapid == num)
    //return p->first;
    // 创建目录下直接比较完整输入名称。
    if (actual && p->second.name == n)
      return p->first;
    // 继承快照必须同时匹配解析出的短名和来源目录号。
    if (!actual && p->second.name == pname && p->second.ino == pino)
      return p->first;
  }

  // 本域未命中时再查换父前继承的快照。
  if (!srnode.past_parent_snaps.empty()) {
    set<snapid_t> snaps;
    // 从历史编号中选出落在查询范围内的部分。
    for (auto p = srnode.past_parent_snaps.lower_bound(first); // first element >= first
	 p != srnode.past_parent_snaps.end() && *p <= last;
	 ++p)
      snaps.insert(*p);

    map<snapid_t, const SnapInfo*> _infomap;
    // 从表副本批量取得仍存在的历史记录。
    mdcache->mds->snapclient->get_snap_infos(_infomap, snaps);

    // 历史集合可涉及多个目录，每条记录分别判断名称形式。
    for (auto& it : _infomap) {
      dout(15) << " ? " << *it.second << dendl;
      // 用记录的创建目录重新决定短名是否有效。
      actual = (it.second->ino == atino);
      if (actual && it.second->name == n)
	return it.first;
      // 长名中的目录号可区分不同旧父域的同名记录。
      if (!actual && it.second->name == pname && it.second->ino == pino)
	return it.first;
    }
  }

  // 父域存在且继承区间未越过上界时，继续查当前父链。
  if (parent && srnode.current_parent_since <= last)
    // 保留原访问目录与上界，只向前收紧继承下界。
    return parent->resolve_snapname(n, atino, std::max(first, srnode.current_parent_since), last);
  // 所有有效来源均未命中，用零表示查找失败。
  return 0;
}


// 在投影节点前，借本域已有快照预检元数据键操作。
bool SnapRealm::will_md_op_succeed(const snapid_t snap_id, const string& md_key,
                                   const string& md_val,
                                   const unsigned int op_flag) const
{
  // 按号直接取本域记录，调用方必须先确认该号在本域存在。
  return srnode.snaps.at(snap_id).will_md_op_succeed(md_key, md_val, op_flag);
}


// 目录连接或全局父标志改变后，重新挂接已打开的域树。
void SnapRealm::adjust_parent()
{
  SnapRealm *newparent;
  // 全局父标志优先于节点的实际目录位置。
  if (srnode.is_parent_global()) {
    // 从元数据缓存取得共享的全局域。
    newparent = mdcache->get_global_snaprealm();
  } else {
    // 普通节点沿当前父目录项寻找最近的快照域。
    CDentry *pdn = inode->get_parent_dn();
    // 没有父目录项时解除父域关联。
    newparent = pdn ? pdn->get_dir()->get_inode()->find_snaprealm() : NULL;
  }
  // 父域未变时无需改动双向索引或使缓存失效。
  if (newparent != parent) {
    dout(10) << "adjust_parent " << parent << " -> " << newparent << dendl;
    // 先解除旧父域对本域的反向引用。
    if (parent)
      parent->open_children.erase(this);
    // 替换向上查找继承信息使用的父指针。
    parent = newparent;
    // 有新父域时加入其子域集合，以便后续接收失效通知。
    if (parent)
      parent->open_children.insert(this);
    
    // 下次读取需按新的父链重算快照和子卷归属。
    invalidate_cached_snaps();
  }
}

// 在新域建立时转移其覆盖的子域和能力索引，保留其余成员。
void SnapRealm::split_at(SnapRealm *child)
{
  dout(10) << __func__ << ": " << *child
	   << " on " << *child->inode << dendl;

  // 原域位于 MDS 专用目录或新域根不是目录时只处理节点自身。
  if (inode->is_mdsdir() || !child->inode->is_dir()) {
    // it's not a dir.
    // 已登记能力归属才需要从旧域迁出。
    if (child->inode->containing_realm) {
      //  - no open children.
      //  - only need to move this child's inode's caps.
      // 同步转移节点链表项和每个客户端的能力链表项。
      child->inode->move_to_realm(child);
    } else {
      // no caps, nothing to move/split.
      dout(20) << " split no-op, no caps to move on file " << *child->inode << dendl;
      // 没有归属域时应当也没有已发放的能力。
      ceph_assert(!child->inode->is_any_caps());
    }
    // 单节点路径无需扫描子域。
    return;
  }

  // it's a dir.

  // 用投影父目录识别正在移入孤儿目录的已解绑目录。
  if (child->inode->get_projected_parent_dir()->inode->is_stray()) {
    // 已解绑目录只需迁移自身尚持有的能力。
    if (child->inode->containing_realm) {
      dout(10) << " moving unlinked directory inode" << dendl;
      // 让后续通知从新域找到仍持有该目录能力的客户端。
      child->inode->move_to_realm(child);
    } else {
      /* This shouldn't happen because an unlinked directory will have caps
       * issued to the caller executing rmdir (for today's clients).
       */
      dout(10) << " skipping unlinked directory inode w/o caps" << dendl;
    }
    // 即使没有能力，也不继续拆分普通目录子树。
    return;
  }

  // split open_children
  if (!open_children.empty()) {
    dout(10) << " open_children are " << open_children << dendl;
  }
  // 遍历当前直接子域，将新边界之下的域改挂到新域。
  for (set<SnapRealm*>::iterator p = open_children.begin();
       p != open_children.end(); ) {
    SnapRealm *realm = *p;
    // 祖先判断包括节点自身，必须排除新域以免形成自环。
    if (realm != child &&
	child->inode->is_ancestor_of(realm->inode)) {
      dout(20) << " child gets child realm " << *realm << " on " << *realm->inode << dendl;
      // 同时维护向上的父指针和向下的子域索引。
      realm->parent = child;
      child->open_children.insert(realm);
      // 先推进迭代器再从旧集合摘除当前子域。
      open_children.erase(p++);
    } else {
      dout(20) << "    keeping child realm " << *realm << " on " << *realm->inode << dendl;
      // 不属于新子树的域留在原集合。
      ++p;
    }
  }

  // split inodes_with_caps
  // 本次拆分内复用目录祖先判断，共享路径只需向上查找一次。
  std::unordered_map<CInode const*,bool> visited;
  uint64_t count = 0;
  dout(20) << " reserving space for " << CDir::count() << " dirs" << dendl;
  // 用缓存目录分片数估算容量，实际访问的目录数仍可增长。
  visited.reserve(CDir::count()); /* a reasonable starting poing: keep in mind there may be CInode directories without fragments in cache */
  // 仅检查持有能力的节点，无需枚举整个目录树。
  for (auto p = inodes_with_caps.begin(); !p.end(); ) {
    CInode *in = *p;
    // 移动会摘除当前链表项，必须提前取得下一项。
    ++p;
    // does inode fall within the child realm?
    // 沿节点的祖先链判断它是否落在新域内，包括新域根自身。
    if (child->inode->is_ancestor_of(in, &visited)) {
      dout(25) << " child gets " << *in << dendl;
      // 由节点统一迁移客户端能力索引和所属域指针。
      in->move_to_realm(child);
      ++count;
    } else {
      dout(25) << "    keeping " << *in << dendl;
    }
  }
  dout(20) << " visited " << visited.size() << " directories" << dendl;

  dout(10) << __func__ << ": split " << count << " inodes" << dendl;
}

// 撤销本域边界，把仍打开的子域和持有能力的节点交给目标域。
void SnapRealm::merge_to(SnapRealm *newparent)
{
  // 未指定目标时沿用当前父域，调用方须保证有可接收的域。
  if (!newparent)
    newparent = parent;
  dout(10) << "merge to " << *newparent << " on " << *newparent->inode << dendl;

  dout(10) << " open_children are " << open_children << dendl;
  // 逐个转交直接子域，保持更深层的继承关系。
  for (auto realm : open_children) {
    dout(20) << " child realm " << *realm << " on " << *realm->inode << dendl;
    // 先加入目标域索引，再改写子域的父指针。
    newparent->open_children.insert(realm);
    realm->parent = newparent;
  }
  // 所有子域都有新归属后清空旧索引。
  open_children.clear();

  // 逐个迁出仍持有能力的节点。
  for (auto p = inodes_with_caps.begin(); !p.end(); ) {
    CInode *in = *p;
    // 迁移会改变原链表，先保存下一位置。
    ++p;
    // 让目标域后续可按客户端发送快照通知。
    in->move_to_realm(newparent);
  }
  // 关闭前不能遗留指向本域的节点链表项。
  ceph_assert(inodes_with_caps.empty());

  // delete this
  // 所属节点从父域摘除并删除本对象，调用后不能再访问成员。
  inode->close_snaprealm();
}

// 为使用旧格式的客户端返回完整域链。
const bufferlist& SnapRealm::get_snap_trace() const
{
  // 编码依赖继承状态，先检查是否需要重建。
  check_cache();
  return cached_snap_trace;
}

// 为支持扩展属性的客户端返回新版域链。
const bufferlist& SnapRealm::get_snap_trace_new() const
{
  // 新版编码还依赖修改时间和属性计数。
  check_cache();
  return cached_snap_trace_new;
}

// 将本域与祖先信息分别编码成两条格式一致的客户端记录链。
void SnapRealm::build_snap_trace() const
{
  // 清空两份旧链，防止重复追加祖先。
  cached_snap_trace.clear();
  cached_snap_trace_new.clear();

  // 全局域没有上级，直接把全表集合编码为自身快照。
  if (global) {
    // 全局域使用合并后的变更序号，创建和继承起点填零。
    SnapRealmInfo info(inode->ino(), 0, cached_seq, 0);
    info.my_snaps.reserve(cached_snaps.size());
    // 从大到小输出全局快照号。
    for (auto p = cached_snaps.rbegin(); p != cached_snaps.rend(); ++p)
      info.my_snaps.push_back(*p);

    dout(10) << "build_snap_trace my_snaps " << info.my_snaps << dendl;

    // 新版在共同信息上补入域修改时间、属性计数和标志。
    SnapRealmInfoNew ninfo(info, srnode.last_modified,
                           srnode.change_attr, srnode.flags);
    // 两种编码各写入独立缓冲区。
    encode(info, cached_snap_trace);
    encode(ninfo, cached_snap_trace_new);
    // 全局记录已经是域链终点。
    return;
  }

  // 普通域发送自身序号和继承起点，由客户端结合父链还原视图。
  SnapRealmInfo info(inode->ino(), srnode.created, srnode.seq, srnode.current_parent_since);
  // 存在父域时记录其节点号及需单独传递的历史快照。
  if (parent) {
    info.h.parent = parent->inode->ino();

    set<snapid_t> past;
    // 历史编号可能尚未清理，发送前先去掉已删除项。
    if (!srnode.past_parent_snaps.empty()) {
      past = mdcache->mds->snapclient->filter(srnode.past_parent_snaps);
      // 以全局域为父时，起点以后的快照已经由全局域覆盖。
      if (srnode.is_parent_global()) {
	// 从包含起点的位置截去重复后缀，只保留此前的历史。
	auto p = past.lower_bound(srnode.current_parent_since);
	past.erase(p, past.end());
      }
    }

    // 仅将过滤后留下的编号写入旧父域列表。
    if (!past.empty()) {
      info.prior_parent_snaps.reserve(past.size());
      // 与本域快照一样按降序编码历史号。
      for (set<snapid_t>::reverse_iterator p = past.rbegin(); p != past.rend(); ++p)
	info.prior_parent_snaps.push_back(*p);
      dout(10) << "build_snap_trace prior_parent_snaps from [1," << *past.rbegin() << "] "
	       << info.prior_parent_snaps << dendl;
    }
  }

  // 本域列表只包含直接创建的快照，继承部分由其他字段表达。
  info.my_snaps.reserve(srnode.snaps.size());
  // 从本域最大快照号开始依次写入。
  for (auto p = srnode.snaps.rbegin();
       p != srnode.snaps.rend();
       ++p)
    info.my_snaps.push_back(p->first);
  dout(10) << "build_snap_trace my_snaps " << info.my_snaps << dendl;

  // 扩展格式复用相同的本域和历史列表。
  SnapRealmInfoNew ninfo(info, srnode.last_modified,
                         srnode.change_attr, srnode.flags);

  // 先写本域记录，随后才能追加祖先链。
  encode(info, cached_snap_trace);
  encode(ninfo, cached_snap_trace_new);

  // 无父域时本条记录即为末项。
  if (parent) {
    // 分别追加同格式的父域缓存，父域访问时也会检查失效。
    cached_snap_trace.append(parent->get_snap_trace());
    cached_snap_trace_new.append(parent->get_snap_trace_new());
  }
}

// 在清理历史记录时只删去已不属于可见集合的编号。
void SnapRealm::prune_past_parent_snaps()
{
  dout(10) << __func__ << dendl;
  // 先吸收全局删除进度，避免用过期集合判断存活。
  check_cache();

  // 逐个核对持久域状态中的旧父域快照号。
  for (auto p = srnode.past_parent_snaps.begin();
       p != srnode.past_parent_snaps.end(); ) {
    auto q = cached_snaps.find(*p);
    // 合并后仍找不到的编号可以从历史中移除。
    if (q == cached_snaps.end()) {
      dout(10) << __func__ << " pruning " << *p << dendl;
      // 先取下一位置再删除当前项，保持迭代有效。
      srnode.past_parent_snaps.erase(p++);
    } else {
      dout(10) << __func__ << " keeping " << *p << dendl;
      // 仍可见的快照继续保留供换父后查询。
      ++p;
    }
  }
}

