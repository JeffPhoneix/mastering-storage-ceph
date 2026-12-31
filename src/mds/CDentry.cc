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



#include "CDentry.h"
#include "CInode.h"
#include "CDir.h"
#include "SnapClient.h"
#include "SnapRealm.h"
#include "BatchOp.h"
#include "MDSRank.h"
#include "MDCache.h"
#include "Locker.h"
#include "LogSegment.h"

#include "messages/MLock.h"

#include "common/debug.h"
#include "common/strescape.h" // for binstrprint()
#include "common/filepath.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << dir->mdcache->mds->get_nodeid() << ".cache.den(" << dir->dirfrag() << " " << name << ") "

using namespace std;

// 分片先构造空目录项，创建主链接时再由分片安装目标及反向关系。
CDentry::CDentry(std::string_view n, __u32 h,
		 mempool::mds_co::string alternate_name,
		 snapid_t f, snapid_t l) :
  // 保存父目录算出的名称哈希，避免查找时再算。
  hash(h),
  // 同名历史项按快照区间区分，当前项以上界 CEPH_NOSNAP 表示。
  first(f), last(l),
  // 日志段可从脏链节点取回本目录项。
  item_dirty(this),
  // 路径读取和名称替换共用这把目录项锁。
  lock(this, &lock_type),
  // 本地版本锁单独约束同一名称的日志变更能否并行排队。
  versionlock(this, &versionlock_type),
  // 复制借用的名称视图并接管备用名称，生命周期不再依赖调用方。
  name(n),
  alternate_name(std::move(alternate_name))
{}

// 加载远程目录项时，目标编号与类型足以建立映射。
CDentry::CDentry(std::string_view n, __u32 h,
		 mempool::mds_co::string alternate_name,
		 inodeno_t ino, unsigned char dt,
		 snapid_t f, snapid_t l) :
  // 远程项也按本目录的名称哈希和快照范围定位。
  hash(h),
  first(f), last(l),
  // 远程项独立参与脏项跟踪和名称锁定。
  item_dirty(this),
  lock(this, &lock_type),
  versionlock(this, &versionlock_type),
  // 名称属于本项，目标对象稍后打开也不影响名称查找。
  name(n),
  alternate_name(std::move(alternate_name))
{
  // 直接记录远程编号，目标指针先保持为空。
  linkage.remote_ino = ino;
  // 保存目录项类型，打开目标时可据此区分目录和其他文件。
  linkage.remote_d_type = dt;
}

// 销毁目录项时不能再有批量查询依附于它。
CDentry::~CDentry() {
  ceph_assert(batch_ops.empty());
}

ostream& CDentry::print_db_line_prefix(ostream& out) const
{
  return out << ceph_clock_now() << " mds." << dir->mdcache->mds->get_nodeid() << ".cache.den(" << dir->ino() << " " << name << ") ";
}

// 名称锁参与跨节点状态同步。
const LockType CDentry::lock_type(CEPH_LOCK_DN);
// 版本锁只在本地协调主请求和协作请求的日志更新。
const LockType CDentry::versionlock_type(CEPH_LOCK_DVERSION);


// CDentry

ostream& operator<<(ostream& out, const CDentry& dn)
{
  filepath path;
  dn.make_trimmed_path(path);
  
  out << "[dentry " << path;
  
  if (true || dn.first != 0 || dn.last != CEPH_NOSNAP) {
    out << " [" << dn.first << ",";
    if (dn.last == CEPH_NOSNAP) 
      out << "head";
    else
      out << dn.last;
    out << ']';
  }

  if (dn.is_auth()) {
    out << " auth";
    if (dn.is_replicated()) 
      out << dn.get_replicas();
  } else {
    mds_authority_t a = dn.authority();
    out << " rep@" << a.first;
    if (a.second != CDIR_AUTH_UNKNOWN)
      out << "," << a.second;
    out << "." << dn.get_replica_nonce();
  }

  if (dn.get_linkage()->is_null()) out << " NULL";
  if (dn.get_linkage()->is_remote()) {
    out << " REMOTE(";
    out << dn.get_linkage()->get_remote_d_type_string();
    out << ")";
  }

  if (!dn.lock.is_sync_and_unlocked())
    out << " " << dn.lock;
  if (!dn.versionlock.is_sync_and_unlocked())
    out << " " << dn.versionlock;

  if (dn.get_projected_version() != dn.get_version())
    out << " pv=" << dn.get_projected_version();
  out << " v=" << dn.get_version();

  if (dn.get_num_auth_pins()) {
    out << " ap=" << dn.get_num_auth_pins();
#ifdef MDS_AUTHPIN_SET
    dn.print_authpin_set(out);
#endif
  }

  {
    const CInode *inode = dn.get_linkage()->get_inode();
    out << " ino=";
     if (inode) {
       out << inode->ino();
     } else {
       out << "(nil)";
     }
  }

  out << " state=" << dn.get_state();
  if (dn.is_new()) out << "|new";
  if (dn.state_test(CDentry::STATE_BOTTOMLRU)) out << "|bottomlru";

  if (dn.get_num_ref()) {
    out << " |";
    dn.print_pin_set(out);
  }

  if (dn.get_alternate_name().size()) {
    out << " altname=" << binstrprint(dn.get_alternate_name(), 16);
  }

  out << " " << &dn;
  out << "]";
  return out;
}


// 对已挂入分片的目录项建立与对象地址无关的比较顺序。
bool operator<(const CDentry& l, const CDentry& r)
{
  // 先比较父目录编号，同一目录的不同分片仍按名称继续比较。
  if ((l.get_dir()->ino() < r.get_dir()->ino()) ||
      (l.get_dir()->ino() == r.get_dir()->ino() &&
       // 名称相同时再比较快照上界，以区分同名的历史版本。
       (l.get_name() < r.get_name() ||
	(l.get_name() == r.get_name() && l.last < r.last))))
    return true;
  // 三项相同也返回假，快照下界和目标编号不参与排序。
  return false;
}


void CDentry::print(ostream& out) const
{
  out << *this;
}


/*
inodeno_t CDentry::get_ino()
{
  if (get_inode()) 
    return get_inode()->ino();
  return inodeno_t();
}
*/

// 名称的权威归属取自所在分片，远程目标可归另一节点管理。
mds_authority_t CDentry::authority() const
{
  return dir->authority();
}


// 按等待条件的实际解除位置分派回调。
void CDentry::add_waiter(uint64_t tag, MDSContext *c)
{
  // wait on the directory?
  // 解冻或恢复单一权威归属由分片推进，命中任一位就转交整个等待请求。
  if (tag & (WAIT_UNFREEZE|WAIT_SINGLEAUTH)) {
    // 交给分片后直接返回，避免同一回调再挂入目录项。
    dir->add_waiter(tag, c);
    return;
  }
  // 其余条件由本缓存对象的等待队列跟踪。
  MDSCacheObject::add_waiter(tag, c);
}


// 在所属分片的版本序列中为本次变更预留位置。
version_t CDentry::pre_dirty(version_t min)
{
  // 分片先取当前预留值和下限的较大者再加一，此处尚未更新已应用版本。
  projected_version = dir->pre_dirty(min);
  dout(10) << __func__ << " " << *this << dendl;
  // 调用方保存本次版本，完成时即使又有新投影也能按原版本标脏。
  return projected_version;
}


// 将脏目录项分别登记到分片提交路径和日志段回收路径。
void CDentry::_mark_dirty(LogSegmentRef const& ls)
{
  // state+pin
  // 只有干净转脏时才增加引用和分片计数。
  if (!state_test(STATE_DIRTY)) {
    state_set(STATE_DIRTY);
    // 写回前固定本项，避免缓存淘汰丢失待提交的变更。
    get(PIN_DIRTY);
    // 分片按脏项数量计数，每个目录项只在分片链上出现一次。
    dir->inc_num_dirty();
    dir->dirty_dentries.push_back(&item_dir_dirty);
    // 首次登记必须有日志段负责跟踪。
    ceph_assert(ls);
  }
  // 已脏项可以不换段，提供新段时链表会先将同一节点从旧段摘下。
  if (ls) 
    ls->dirty_dentries.push_back(&item_dirty);
}

// 把本次变更推进到已应用版本，并使分片也进入待提交状态。
void CDentry::mark_dirty(version_t pv, LogSegmentRef const& ls) 
{
  dout(10) << __func__ << " " << *this << dendl;

  // i now live in this new dir version
  // 后续更新可能已经预留更高版本，所以允许本次版本落后。
  ceph_assert(pv <= projected_version);
  // 仅更新当前版本，保留后续请求的预留进度。
  version = pv;
  // 先登记目录项，确保分片提交时能枚举到它。
  _mark_dirty(ls);

  // mark dir too
  // 将同一次变更的版本和日志段传给所属分片。
  dir->mark_dirty(ls, pv);
}


// 解除本地脏项跟踪，分片提交覆盖该版本或迁移交接时均可调用。
void CDentry::mark_clean() 
{
  dout(10) << __func__ << " " << *this << dendl;
  // 只有仍在脏项计数内的对象才能执行一次清理。
  ceph_assert(is_dirty());

  // not always true for recalc_auth_bits during resolve finish
  //assert(dir->get_version() == 0 || version <= dir->get_version());  // hmm?

  // 同时清除新建标记，后续删除不能再按未写出的新项处理。
  state_clear(STATE_DIRTY|STATE_NEW);
  // 与首次标脏时增加的分片计数配对。
  dir->dec_num_dirty();

  // 从分片提交列表和日志段回收列表分别摘除。
  item_dir_dirty.remove_myself();
  item_dirty.remove_myself();

  // 两条链都不再引用本项后才归还脏引用。
  put(PIN_DIRTY);
}

// 记录新建状态，让分片能识别写出前又被解除的链接。
void CDentry::mark_new() 
{
  dout(10) << __func__ << " " << *this << dendl;
  state_set(STATE_NEW);
}

// 接管权威职责时同步调整缓存中的淘汰优先级。
void CDentry::mark_auth()
{
  // 已经是权威项时无需再次调整队列。
  if (!is_auth()) {
    state_set(STATE_AUTH);
    // 分片结合自身权威状态和当前链接类型决定是否移动节点。
    dir->adjust_dentry_lru(this);
  }
}

// 放弃权威职责时重新分类副本的淘汰优先级。
void CDentry::clear_auth()
{
  // 仅在权威标记实际发生变化时处理。
  if (is_auth()) {
    state_clear(STATE_AUTH);
    // 非权威分片上的空项可进入低优先级队列，远程链接仍留在普通队列。
    dir->adjust_dentry_lru(this);
  }
}

// 先按选定视图构造父路径，再追加本级名称。
void CDentry::make_path_string(string& s, bool projected,
			       int path_comp_count) const
{
  // 已挂入分片时由父目录节点选择当前父链或投影父链。
  if (dir) {
    dir->inode->make_path_string(s, projected, NULL, path_comp_count);
  } else {
    // 尚未挂入分片时仍保留名称，用占位符表示未知前缀。
    s = "???";
  }
  s += "/";
  // 按字节长度追加，避免依赖名称以零结尾。
  s.append(name.data(), name.length());
}

/* path_comp_count = path component count. default value is 10 which implies
 * generate entire path.
 *
 * XXX Generating more than 10 components of a path for printing in logs will
 * consume too much time when the path is too long (imagine a path with 2000
 * components) since the path would've to be generated indidividually for each
 * log entry.
 *
 * Besides consuming too much time, such long paths in logs are not only not
 * useful but also it makes reading logs harder. Therefore, shorten the path
 * when used for logging.
 */
void CDentry::make_trimmed_path_string(string& s, bool projected,
				       int path_comp_count) const
{
  make_path_string(s, projected, path_comp_count);
}

/* path_comp_count = path component count. default value is -1 which implies
 * generate entire path.
 */
// 构建带基准节点编号的路径，按目录项层数限制向上追溯的范围。
void CDentry::make_path(filepath& fp, bool projected,
		        int path_comp_count) const
{
  // 先标记可能截短，追到基准节点时父链会重建路径对象。
  fp.set_trimmed();

  // 负一沿父链追到基准节点，递归时不消耗层数。
  if (path_comp_count == -1) {
    // 结构化路径需要所属分片提供父目录节点。
    ceph_assert(dir);
    dir->inode->make_path(fp, projected, path_comp_count);
    // 递归返回时从父到子依次追加名称。
    fp.push_dentry(get_name());
  // 正数先给本项留一层，预算为零时不再追加任何分量。
  } else if (path_comp_count >= 1) {
    --path_comp_count;

    ceph_assert(dir);
    // 只将剩余层数交给父链，投影视图选择保持不变。
    dir->inode->make_path(fp, projected, path_comp_count);
    fp.push_dentry(get_name());
  }
}

/* path_comp_count = path component count. default value is 10 which implies
 * generate entire path.
 *
 * XXX Generating more than 10 components of a path for printing in logs will
 * consume too much time when the path is too long (imagine a path with 2000
 * components) since the path would've to be generated indidividually for each
 * log entry.
 *
 * Besides consuming too much time, such long paths in logs are not only not
 * useful but also it makes reading logs harder. Therefore, shorten the path
 * when used for logging.
 */
void CDentry::make_trimmed_path(filepath& fp, bool projected,
				int path_comp_count) const
{
  make_path(fp, projected, path_comp_count);
}
/*
 * we only add ourselves to remote_parents when the linkage is
 * active (no longer projected).  if the passed dnl is projected,
 * don't link in, and do that work later in pop_projected_linkage().
 */
// 将打开的目标对象附到指定远程链接，区分投影与当前链接的反向登记时机。
void CDentry::link_remote(CDentry::linkage_t *dnl, CInode *in)
{
  // 只允许为仍指向同一编号的远程链接安装缓存指针。
  ceph_assert(dnl->is_remote());
  ceph_assert(in->ino() == dnl->get_remote_ino());
  // 在传入的视图上记录解析结果，远程编号继续保留。
  dnl->inode = in;

  // 当前链接立即登记反向关系，投影要等队首变更应用时才登记。
  if (dnl == &linkage)
    in->add_remote_parent(this);

  // check for reintegration
  // 让孤儿项管理器检查最新投影中的名称能否接回暂存于孤儿目录的主链接。
  dir->mdcache->eval_remote(this);
}

// 断开远程目标的缓存关联，名称仍可通过原编号再次解析。
void CDentry::unlink_remote(CDentry::linkage_t *dnl)
{
  // 只有已关联对象的远程链接才有指针可解除。
  ceph_assert(dnl->is_remote());
  ceph_assert(dnl->inode);
  
  // 投影尚未登记反向关系，不能从目标的远程父项集合中删除它。
  if (dnl == &linkage)
    dnl->inode->remove_remote_parent(this);

  // 只清空指针，保留远程编号和类型。
  dnl->inode = 0;
}

// 排入删除投影，已应用链接由完成路径另行解除。
void CDentry::push_projected_linkage()
{
  // 默认节点没有编号和目标，队尾读者会看到名称已空。
  _project_linkage();

  // 只有权威端负责更新孤儿项统计。
  if (is_auth()) {
    CInode *diri = dir->inode;
    // 从孤儿目录移除名称时就在投影阶段减记数量。
    if (diri->is_stray())
      diri->mdcache->notify_stray_removed();
  }
}


// 排入主链接变更，让目录项和目标节点的投影视图同步指向彼此。
void CDentry::push_projected_linkage(CInode *inode)
{
  // dirty rstat tracking is in the projected plane
  // 递归统计的脏链跟随投影父目录，换父项前先记住是否在链上。
  bool dirty_rstat = inode->is_dirty_rstat();
  // 若有待汇总统计，先从旧父目录的跟踪链摘除。
  if (dirty_rstat)
    inode->clear_dirty_rstat();

  // 新节点只填目标指针，远程编号为零表示主链接。
  _project_linkage()->inode = inode;
  // 后续查找投影父项时应沿新名称向上走。
  inode->push_projected_parent(this);

  // 仅恢复原来已有的脏标记，按新父项的权威状态重新登记。
  if (dirty_rstat)
    inode->mark_dirty_rstat();

  // 副本不重复统计权威端投影出的孤儿项。
  if (is_auth()) {
    CInode *diri = dir->inode;
    // 新父目录是孤儿目录时，在实际应用前就记入新增数量。
    if (diri->is_stray())
      diri->mdcache->notify_stray_created();
  }
}

// 完成回调按先进先出应用一份链接投影，后续投影继续留队。
CDentry::linkage_t *CDentry::pop_projected_linkage()
{
  // 每次完成都必须有对应的待应用记录。
  ceph_assert(projected.size());
  
  // 队尾可能已包含下一笔操作，这次只兑现最早的一笔。
  linkage_t& n = projected.front();

  /*
   * the idea here is that the link_remote_inode(), link_primary_inode(), 
   * etc. calls should make linkage identical to &n (and we assert as
   * much).
   */

  // 有远程编号时即使已有目标指针也必须走远程链接分支。
  if (n.remote_ino) {
    // 分片要求旧链接已解除，并负责更新链接分类计数和淘汰队列。
    dir->link_remote_inode(this, n.remote_ino, n.remote_d_type);
    // 投影期间已打开目标时，补回分片安装远程编号时清空的指针。
    if (n.inode) {
      linkage.inode = n.inode;
      // 到这里链接才正式生效，目标现在可以反查该目录项。
      linkage.inode->add_remote_parent(this);
    }
  } else {
    // 无远程编号但有目标才需建立主链接，空投影要求调用方已解除旧链接。
    if (n.inode) {
      // 分片负责安装当前父子关系及配套引用。
      dir->link_primary_inode(this, n.inode);
      // 将目标最早的父项投影转为当前父项，并同步出队。
      n.inode->pop_projected_parent();
    }
  }

  // 三个字段都必须吻合，空投影也在这里验证旧链接确已移除。
  ceph_assert(n.inode == linkage.inode);
  ceph_assert(n.remote_ino == linkage.remote_ino);
  ceph_assert(n.remote_d_type == linkage.remote_d_type);

  // 核对完成后才销毁队首节点，不能再使用指向它的引用。
  projected.pop_front();

  // 返回持久存在于目录项内的当前链接，后续队尾视图可能不同。
  return &linkage;
}



// ----------------------------
// auth pins

// 分片搬移目录项时，计算应随该项一起转移的权威引用数。
int CDentry::get_num_dir_auth_pins() const
{
  // 仍有链接投影时父子归属尚未确定，不能按当前链接搬移计数。
  ceph_assert(!is_projected());
  // 只有主链接把目标节点的权威引用计入本分片。
  if (get_linkage()->is_primary())
    return auth_pins + get_linkage()->get_inode()->get_num_auth_pins();
  // 空链接和远程链接只带走目录项自身的计数。
  return auth_pins;
}

// 尝试固定权威归属前先向分片查询冻结限制。
bool CDentry::can_auth_pin(int *err_ret) const
{
  // 目录项必须已经挂到分片才能判断能否固定。
  ceph_assert(dir);
  // 原样传递可选错误输出，让调用方按分片拒绝原因选择等待路径。
  return dir->can_auth_pin(err_ret);
}

// 为一次操作固定权威归属，阻止分片在操作期间完成冻结。
void CDentry::auth_pin(void *by)
{
  // 所有权威引用共享一份缓存引用，首次获取时才固定对象。
  if (auth_pins == 0)
    get(PIN_AUTHPIN);
  // 各持有者仍逐次计数，释放时必须逐次配对。
  auth_pins++;

#ifdef MDS_AUTHPIN_SET
  auth_pin_set.insert(by);
#endif

  dout(10) << "auth_pin by " << by << " on " << *this << " now " << auth_pins << dendl;

  // 每次新增都计入分片，正在冻结的子树也要看到该增量。
  dir->adjust_nested_auth_pins(1, by);
}

// 释放一次权威引用，最后一次释放可能使等待中的冻结继续。
void CDentry::auth_unpin(void *by)
{
  // 先更新本地计数，再通知分片重新判断冻结条件。
  auth_pins--;

#ifdef MDS_AUTHPIN_SET
  {
    auto it = auth_pin_set.find(by);
    ceph_assert(it != auth_pin_set.end());
    auth_pin_set.erase(it);
  }
#endif

  // 仅最后一个持有者负责归还共享的缓存引用。
  if (auth_pins == 0)
    put(PIN_AUTHPIN);

  dout(10) << "auth_unpin by " << by << " on " << *this << " now " << auth_pins << dendl;
  // 负数表示释放次数超过了获取次数。
  ceph_assert(auth_pins >= 0);

  // 分片扣减嵌套计数后会尝试完成挂起的冻结。
  dir->adjust_nested_auth_pins(-1, by);
}

// 下层引用沿父目录项上报，不改变本项自身的权威引用数。
void CDentry::adjust_nested_auth_pins(int diradj, void *by)
{
  // 保留增量符号和持有者身份，由分片统一更新冻结计数。
  dir->adjust_nested_auth_pins(diradj, by);
}

// 目录项是否已冻结由所属分片决定。
bool CDentry::is_frozen() const
{
  return dir->is_frozen();
}

// 查询冻结是否仍在推进，供调用方区分等待阶段。
bool CDentry::is_freezing() const
{
  return dir->is_freezing();
}

// ----------------------------
// locking

// 为跨节点锁操作填写能定位同一目录项的对象信息。
void CDentry::set_object_info(MDSCacheObjectInfo &info)
{
  // 先定位父目录的具体分片，再用名称和快照上界区分同名版本。
  info.dirfrag = dir->dirfrag();
  info.dname = name;
  info.snapid = last;
}

// 目录项锁同步只发送已应用视图，投影队列仍留在本地。
void CDentry::encode_lock_state(int type, bufferlist& bl)
{
  // 所有链接形态都发送快照下界，空链接到此结束。
  encode(first, bl);

  // null, ino, or remote_ino?
  char c;
  // 主链接使用标记一，目标编号取自必定存在的缓存对象。
  if (linkage.is_primary()) {
    c = 1;
    encode(c, bl);
    encode(linkage.get_inode()->ino(), bl);
  }
  // 远程链接使用标记二，无须为编码专门打开目标。
  else if (linkage.is_remote()) {
    c = 2;
    encode(c, bl);
    // 从链接本身取编号，未关联本地对象也能发送。
    encode(linkage.get_remote_ino(), bl);
  }
  // 空链接没有额外类型字节，接收端用缓冲区结束判定。
  else if (linkage.is_null()) {
    // encode nothing.
  }
  // 三种形态应穷尽所有合法链接。
  else ceph_abort();
}

// 读取对端锁状态，推进副本快照下界并检查本地链接形态。
void CDentry::decode_lock_state(int type, const bufferlist& bl)
{  
  auto p = bl.cbegin();

  snapid_t newfirst;
  // 先消费各类目录项共有的下界，再判断是否还有目标信息。
  decode(newfirst, p);

  // 权威端保留自己的下界，副本只在收到不同值时更新。
  if (!is_auth() && newfirst != first) {
    dout(10) << __func__ << " first " << first << " -> " << newfirst << dendl;
    // 下界只允许前移，回退会扩大该项覆盖的快照范围。
    ceph_assert(newfirst > first);
    first = newfirst;
  }

  // 下界之后没有剩余字节表示对端发送了空链接。
  if (p.end()) {
    // null
    // 本地也必须已为空，此处不会替调用方解除链接。
    ceph_assert(linkage.is_null());
    return;
  }

  char c;
  inodeno_t ino;
  // 还有数据时先取类型标记，再按对应格式消费目标。
  decode(c, p);

  switch (c) {
  // 主链接和远程链接在锁消息里都只再携带一个编号。
  case 1:
  case 2:
    decode(ino, p);
    // newly linked?
    // 空副本收到非空目标时这里只记录提示，没有执行淘汰或安装链接。
    if (linkage.is_null() && !is_auth()) {
      // force trim from cache!
      dout(10) << __func__ << " replica dentry null -> non-null, must trim" << dendl;
      //assert(get_num_ref() == 0);
    } else {
      // verify?
      
    }
    break;
  // 未知标记无法按现有锁协议解释，立即中止。
  default: 
    ceph_abort();
  }
}


MEMPOOL_DEFINE_OBJECT_FACTORY(ClientLease, mds_client_lease, mds_co);

// 租约集合直接使用所属会话的客户端编号作为键。
client_t ClientLease::get_client() const
{
  return session->get_client();
}

// 按客户端创建或复用租约，实际有效期由 Locker 发放时设置。
ClientLease *CDentry::add_client_lease(Session *session)
{
  // 同一目录项按客户端区分租约，重复发放沿用原记录。
  client_t client = session->get_client();
  ClientLease* l = nullptr;
  // 一次查找同时得到可能匹配的节点和新记录的插入位置。
  auto it = client_leases.lower_bound(client);
  // 到达末尾或遇到更大的键都表示该客户端尚无租约。
  if (it == client_leases.end() || it->get_client() != client) {
    // 新记录绑定目录项和会话，随后由发放方挂入两条期限管理链。
    l = new ClientLease(this, session);
    dout(20) << __func__ << " client." << client << " on " << lock << dendl;
    // 从零变为一份租约时才需要固定目录项和设置锁标志。
    if (client_leases.empty()) {
      // 防止客户端仍能使用该名称时本项已被淘汰。
      get(PIN_CLIENTLEASE);
      // 锁转换会检查是否仍有租约，不兼容的状态需等待租约撤回。
      lock.get_client_lease();
    }
    // 利用先前找到的位置插入，保持客户端键有序。
    client_leases.insert_before(it, *l);
    // 从会话序号取得起点，Locker 编码发放消息时还会递增租约序号。
    l->seq = ++session->lease_seq;
  } else {
    // 返回已有节点，保留当前序号供发放方继续递增。
    l = &(*it);
  }
  return l;
}

// 撤销一份租约，最后一份离开后才有可能解除锁转换的等待。
void CDentry::remove_client_lease(ClientLease *l, Locker *locker) 
{
  // 侵入式节点必须从它实际所属的目录项集合中删除。
  ceph_assert(l->parent == this);

  // 默认无需重查锁状态，最后一份租约才可能改变这一决定。
  bool gather = false;
  dout(20) << __func__ << " client." << l->get_client() << " on " << lock << dendl;

  // 先从缓存到期队列摘除，避免定时回收再访问它。
  l->item_lease.remove_myself();
  // 同时解除会话关闭时的清理入口。
  l->item_session_lease.remove_myself();
  // 用节点本身定位并移出目录项索引，集合不会替调用方释放对象。
  client_leases.erase(client_leases.iterator_to(*l));
  // 三处索引都已解除，此后不能再访问该租约。
  delete l;

  // 只要还有其他客户端持有租约，就保留共享引用和锁标志。
  if (client_leases.empty()) {
    // 锁仍处于转换中才需要重新检查其余条件。
    gather = !lock.is_stable();
    // 先清除锁上的租约标志，后续检查才能看到最新状态。
    lock.put_client_lease();
    // 与首份租约取得的缓存引用配对。
    put(PIN_CLIENTLEASE);
  }

  // 最后一份租约消失并不保证其他锁持有者也已退出。
  if (gather)
    // 交由锁管理器判断能否完成转换并唤醒等待者。
    locker->eval_gather(&lock);
}

// 批量撤销时复用单项删除的摘链、释放和锁检查顺序。
void CDentry::remove_client_leases(Locker *locker)
{
  // 每次重新取首节点，避免沿已删除节点继续迭代。
  while (!client_leases.empty())
    remove_client_lease(&(*client_leases.begin()), locker);
}

// 孤儿项释放引用后，判断是否值得排队重查清理条件。
void CDentry::_put()
{
  // 脏标志占一份引用，主链接目标被固定时还可能占一份。
  if (get_num_ref() <= ((int)is_dirty() + 1)) {
    // 按最新投影判断目标，避免重新评估已经投影删除的旧链接。
    CDentry::linkage_t *dnl = get_projected_linkage();
    // 只有主链接负责跟踪目标的孤儿清理。
    if (dnl->is_primary()) {
      CInode *in = dnl->get_inode();
      // 目标无论有多少引用都只固定父项一次，不能把目标引用总数直接相加。
      if (get_num_ref() == (int)is_dirty() + !!in->get_num_ref())
	// 请求延后检查，缓存还要核对链接数、恢复阶段和清理状态。
	in->mdcache->maybe_eval_stray(in, true);
    }
  }
}

// 为目录记录编码远程链接，保留旧读取方可识别的字段顺序。
void CDentry::encode_remote(inodeno_t& ino, unsigned char d_type,
                            std::string_view alternate_name,
                            bufferlist &bl)
{
  // 小写标记表示后面带有版本封装。
  bl.append('l');  // remote link

  // marker, name, ino
  // 写入第二版并声明最低兼容第一版，备用名称放在旧字段之后。
  ENCODE_START(2, 1, bl);
  // WARNING: always put new fields at the end of bl
  // 编号和目录项类型是两版共有的字段。
  encode(ino, bl);
  encode(d_type, bl);
  // 备用名称按字节编码，允许为空。
  encode(alternate_name, bl);
  ENCODE_FINISH(bl);
}

// 按已读出的记录标记区分带版本的远程链接和旧布局。
void CDentry::decode_remote(char icode, inodeno_t& ino, unsigned char& d_type,
                            mempool::mds_co::string& alternate_name,
                            ceph::buffer::list::const_iterator& bl)
{
  // 小写标记带结构版本和长度，可据版本判断尾部字段。
  if (icode == 'l') {
    DECODE_START(2, bl);
    // 两个基础字段始终按编号、类型的顺序读取。
    decode(ino, bl);
    decode(d_type, bl);
    // 第一版没有备用名称，调用方传入的值会保持不变。
    if (struct_v >= 2)
      decode(alternate_name, bl);
    DECODE_FINISH(bl);
  // 大写标记沿用无版本头的旧布局，只读编号和类型。
  } else if (icode == 'L') {
    decode(ino, bl);
    decode(d_type, bl);
  // 其他记录标记不能交给远程链接解码器。
  } else ceph_assert(0);
}

void CDentry::dump(Formatter *f) const
{
  ceph_assert(f != NULL);

  filepath path;
  make_path(path);

  f->dump_string("path", path.get_path());
  if (auto s =  get_alternate_name(); !s.empty()) {
    bufferlist bl, b64;
    bl.append(s);
    bl.encode_base64(b64);
    auto encoded = std::string_view(b64.c_str(), b64.length());
    f->dump_string("alternate_name", encoded);
  } else {
    f->dump_string("alternate_name", "");
  }
  f->dump_unsigned("path_ino", path.get_ino().val);
  f->dump_unsigned("snap_first", first);
  f->dump_unsigned("snap_last", last);
  
  f->dump_bool("is_primary", get_linkage()->is_primary());
  f->dump_bool("is_remote", get_linkage()->is_remote());
  f->dump_bool("is_null", get_linkage()->is_null());
  f->dump_bool("is_new", is_new());
  if (get_linkage()->get_inode()) {
    f->dump_unsigned("inode", get_linkage()->get_inode()->ino());
  } else {
    f->dump_unsigned("inode", 0);
  }

  if (linkage.is_remote()) {
    f->dump_string("remote_type", linkage.get_remote_d_type_string());
  } else {
    f->dump_string("remote_type", "");
  }

  f->dump_unsigned("version", get_version());
  f->dump_unsigned("projected_version", get_projected_version());

  f->dump_int("auth_pins", auth_pins);

  MDSCacheObject::dump(f);

  f->open_object_section("lock");
  lock.dump(f);
  f->close_section();

  f->open_object_section("versionlock");
  versionlock.dump(f);
  f->close_section();

  f->open_array_section("states");
  MDSCacheObject::dump_states(f);
  if (state_test(STATE_NEW))
    f->dump_string("state", "new");
  if (state_test(STATE_FRAGMENTING))
    f->dump_string("state", "fragmenting");
  if (state_test(STATE_PURGING))
    f->dump_string("state", "purging");
  if (state_test(STATE_BADREMOTEINO))
    f->dump_string("state", "badremoteino");
  if (state_test(STATE_STRAY))
    f->dump_string("state", "stray");
  f->close_section();
}

std::string CDentry::linkage_t::get_remote_d_type_string() const
{
  switch (DTTOIF(remote_d_type)) {
    case S_IFSOCK: return "sock";
    case S_IFLNK: return "lnk";
    case S_IFREG: return "reg";
    case S_IFBLK: return "blk";
    case S_IFDIR: return "dir";
    case S_IFCHR: return "chr";
    case S_IFIFO: return "fifo";
    default: ceph_abort(); return "";
  }
}

// 递归巡检检查目录项的快照区间，返回真时上层会报告损坏。
bool CDentry::scrub(snapid_t next_seq)
{
  dout(20) << "scrubbing " << *this << " next_seq = " << next_seq << dendl;

  /* attempt to locate damage in first of CDentry, see:
   * https://tracker.ceph.com/issues/56140
   */
  /* skip projected dentries as first/last may have placeholder values */
  // 在途投影可能暂用占位边界，本轮跳过以免误报。
  if (!is_projected()) {
    CDir* dir = get_dir();

    // 起点最多可等于全局最新快照序号加一，再大就超出已知范围。
    if (first > next_seq) {
      derr << __func__ << ": first > next_seq (" << next_seq << ") " << *this << dendl;
      // 按名称和快照上界登记损坏，交给分片判断是否致命。
      dir->go_bad_dentry(last, get_name());
      // 发现一处非法边界即返回，避免为同一项重复报错。
      return true;
    // 即使起点未越过全局上界，也可能晚于本项终点。
    } else if (first > last) {
      derr << __func__ << ": first > last " << *this << dendl;
      // 区间倒置与起点越界使用相同的损坏登记路径。
      dir->go_bad_dentry(last, get_name());
      return true;
    }

    // 通过父目录所在快照域判断历史项是否仍有快照引用。
    auto&& realm = dir->get_inode()->find_snaprealm();
    // 缺少快照域时无法判断过期，保留前面的边界检查结果。
    if (realm) {
      auto&& snaps = realm->get_snaps();
      // 找到首个不早于区间起点的快照，端点相等也算命中。
      auto it = snaps.lower_bound(first);
      // 只对历史项判断过期，候选不存在或越过终点都说明区间内没有快照。
      bool stale = last != CEPH_NOSNAP && (it == snaps.end() || *it > last);
      // 过期只记日志，本轮既不删除也不作为边界损坏上报。
      if (stale) {
        dout(20) << "is stale" << dendl;
        /* TODO: maybe trim? */
      }
    }
  }
  // 跳过检查和未发现边界损坏都会返回假。
  return false;
}

// 区分首次发现的快照区间异常与提交前新出现的异常。
bool CDentry::check_corruption(bool load)
{
  // 通过分片取得本节点的快照客户端，核对序号前需考虑同步进度。
  auto&& snapclient = dir->mdcache->mds->snapclient;
  // 最新快照之后的第一次变更可以使用紧邻的下一个序号。
  auto next_snap = snapclient->get_last_seq()+1;
  // 区间倒置始终非法，只有同步完成后才能用本地序号判定起点过大。
  if (first > last || (snapclient->is_synced() && first > next_snap)) {
    // 加载检查记录已有异常，提交检查则按新损坏处理。
    if (load) {
      dout(1) << "loaded already corrupt dentry: " << *this << dendl;
      // 分片提交前会跳过已标记的项，避免把既有损坏归为本次写入引入。
      corrupt_first_loaded = true;
    } else {
      derr << "newly corrupt dentry to be committed: " << *this << " with next_snap: " << next_snap << dendl;
    }
    // 是否登记到损坏表由配置独立控制，两种检查都可触发。
    if (g_conf().get_val<bool>("mds_go_bad_corrupt_dentry")) {
      // 分片将名称和快照上界交给损坏表，致命结果可使本节点停止服务。
      dir->go_bad_dentry(last, get_name());
    }
    // 只有提交前发现异常并启用中止策略时才走此保护分支。
    if (!load && g_conf().get_val<bool>("mds_abort_on_newly_corrupt_dentry")) {
      dir->mdcache->mds->clog->error() << "MDS abort because newly corrupt dentry to be committed: " << *this;
      // 在异常目录项写出之前主动中止本节点。
      dir->mdcache->mds->abort("detected newly corrupt dentry"); /* avoid writing out newly corrupted dn */
    }
    // 若策略允许继续运行，仍向调用方报告发现了异常。
    return true;
  }
  // 未触发可判定的越界条件，快照尚未同步时只排除了区间倒置。
  return false;
}

MEMPOOL_DEFINE_OBJECT_FACTORY(CDentry, co_dentry, mds_co);
