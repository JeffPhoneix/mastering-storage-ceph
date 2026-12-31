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

#include "Mutation.h"
#include "ScatterLock.h"
#include "SimpleLock.h"
#include "BatchOp.h"
#include "CDentry.h"
#include "CInode.h"
#include "CDir.h"
#include "include/Context.h"
#include "include/container_ios.h"
#include "messages/MClientRequest.h"
#include "messages/MMDSPeerRequest.h"

using namespace std;

// MutationImpl

// 为本次变更保留缓存对象，跨越等待和重新分派期间的缓存淘汰。
void MutationImpl::pin(MDSCacheObject *o)
{
  // 同一对象的普通引用、本地和远端权威固定共用一条记录。
  auto& stat = object_states[o];
  // 重试或两条路径再次遇到同一对象时只记一次。
  if (!stat.pinned) {
    // 取得请求专用引用，使后续保存的裸指针仍可使用。
    o->get(MDSCacheObject::PIN_REQUEST);
    // 标记已持有并按对象数计数，重复调用无需多次归还。
    stat.pinned = true;
    ++num_pins;
  }      
}

// 提前归还单个对象的请求引用，保留其他种类的固定记录。
void MutationImpl::unpin(MDSCacheObject *o)
{
  auto& stat = object_states[o];
  // 每个对象最多归还一次，未固定或重复归还都违反调用约定。
  ceph_assert(stat.pinned);
  // 释放后只修改请求自己的记录，不能依赖对象仍驻留缓存。
  o->put(MDSCacheObject::PIN_REQUEST);
  // 清除标记，结束时批量清理会跳过该项。
  stat.pinned = false;
  --num_pins;
}

// 跨 MDS 重命名远端主目录项时，保留源目录已打开的分片，便于逐片补齐。
void MutationImpl::set_stickydirs(CInode *in)
{
  // 等待远端分片后会重新进入这里，同一个目录无需重复增加引用。
  if (!stickydiri || stickydiri != in) {
    // 先取得新目录的引用，首次固定时由 inode 固定现有各分片。
    in->get_stickydirs();
    // 切换目录时归还旧引用，每个请求只保留一个这样的目录。
    if (stickydiri)
      stickydiri->put_stickydirs();
    // 记下最终清理时应归还引用的 inode。
    stickydiri = in;
  }
}

// 请求清理时撤销对目录分片的保留。
void MutationImpl::put_stickydirs()
{
  // 没有设置过或已经归还时无需操作。
  if (stickydiri) {
    // 只有最后一个持有者退出时，inode 才会解除各分片的固定。
    stickydiri->put_stickydirs();
    // 清空指针，防止后续清理重复归还。
    stickydiri = nullptr;

  }
}

// 批量归还本次变更尚持有的普通缓存引用。
void MutationImpl::drop_pins()
{
  // 遍历包含各种固定状态的对象表，不能仅凭表项存在就归还引用。
  for (auto& p : object_states) {
    // 跳过只有权威固定或已单独释放的对象。
    if (p.second.pinned) {
      // 每个已固定对象只归还一次请求引用。
      p.first->put(MDSCacheObject::PIN_REQUEST);
      // 同步标记和剩余计数，析构时要求普通引用已清零。
      p.second.pinned = false;
      --num_pins;
    }
  }
}

// 为可能跨越异步等待的取锁操作记录当前目标。
void MutationImpl::start_locking(SimpleLock *lock, int target)
{
  // 每次只能跟踪一把正在申请的锁，重试不能覆盖旧目标。
  ceph_assert(locking == NULL);
  // 锁嵌在缓存对象中，等待期间必须保住其父对象。
  pin(lock->get_parent());
  // 记录锁地址供完成或放弃申请时核对。
  locking = lock;
  // 远端申请同时记录目标 MDS，本地默认值为负一。
  locking_target_mds = target;
}

// 结束当前申请的跟踪，父对象的普通引用仍由请求管理。
void MutationImpl::finish_locking(SimpleLock *lock)
{
  // 防止迟到的完成路径清除另一把锁的申请。
  ceph_assert(locking == lock);
  // 同时清空锁和目标，允许继续申请下一把锁。
  locking = NULL;
  locking_target_mds = -1;
}

// 查找本请求直接持有或从目录锁缓存借用的读锁。
bool MutationImpl::is_rdlocked(SimpleLock *lock) const {
  auto it = locks.find(lock);
  // 集合按锁地址查找，命中后仍要核对读模式。
  if (it != locks.end() && it->is_rdlock())
    return true;
  // 本地未命中时，已挂接的缓存也可能持有路径读锁。
  if (lock_cache)
    return static_cast<const MutationImpl*>(lock_cache)->is_rdlocked(lock);
  // 两处均无读锁，调用者不能跳过取读锁步骤。
  return false;
}

// 检查本地写模式，远端写锁另有独立标志。
bool MutationImpl::is_wrlocked(SimpleLock *lock) const {
  auto it = locks.find(lock);
  // 同一锁记录可能只含远端写模式，不能据此认为已持有本地写锁。
  if (it != locks.end() && it->is_wrlock())
    return true;
  // 缓存继承同一套持锁记录，复用时也要检查其写模式。
  if (lock_cache)
    return static_cast<const MutationImpl*>(lock_cache)->is_wrlocked(lock);
  // 仅在请求和可用缓存均未命中时返回假。
  return false;
}

void MutationImpl::LockOp::print(std::ostream& out) const {
  CachedStackStringStream css;
  *css << "0x" << std::hex << flags;
  out << "LockOp(l=" << *lock << ",f=" << css->strv();
  if (wrlock_target != MDS_RANK_NONE) {
    out << ",wt=" << wrlock_target;
  }
  out << ")";
}

// 从待申请列表撤销最后一个匹配的读锁项，不释放实际持锁。
void MutationImpl::LockOpVec::erase_rdlock(SimpleLock* lock)
{
  // 从尾部回查，保留更早阶段为同一把锁登记的需求。
  for (int i = size() - 1; i >= 0; --i) {
    auto& op = (*this)[i];
    // 同时匹配锁地址与读标志，避免误删单独的写锁项。
    if (op.lock == lock && op.is_rdlock()) {
      // 只删除这一项，立即返回以免继续使用失效的位置。
      erase(begin() + i);
      return;
    }
  }
}
// 保留调用方安排的跨对象顺序，在同一对象的连续区间内排序并合并重复需求。
void MutationImpl::LockOpVec::sort_and_merge()
{
  // sort locks on the same object
  auto cmp = [](const LockOp &l, const LockOp &r) {
    // 比较器仅用于同一父对象，跨目录的先后次序由路径比较决定。
    ceph_assert(l.lock->get_parent() == r.lock->get_parent());
    // 按锁类型编号确定同一对象内的申请顺序。
    return l.lock->type->type < r.lock->type->type;
  };
  // 用 j 记住当前区间起点，i 向前探测父对象是否变化。
  for (auto i = begin(), j = i; ; ++i) {
    // 到末尾仍有最后一段需要排序。
    if (i == end()) {
      std::sort(j, i, cmp);
      break;
    }
    // 遇到新对象时先排好前一段，新对象留到下一轮。
    if (j->lock->get_parent() != i->lock->get_parent()) {
      std::sort(j, i, cmp);
      // 以当前项作为下一段的首项。
      j = i;
    }
  }
  // merge ops on the same lock
  // 从右向左压缩相邻的同锁项，删除右侧元素后继续处理左侧。
  for (auto i = end() - 1; i > begin(); ) {
    auto j = i;
    // 向前找出这组同锁项的左边界。
    while (--j >= begin()) {
      // 遇到另一把锁便停止扩展，保留它供下一组处理。
      if (i->lock != j->lock)
	break;
    }
    // 单项无需合并，直接转向左邻。
    if (i - j == 1) {
      i = j;
      continue;
    }
    // merge
    // 回到本组首项，用它保存全部模式和远端目标。
    ++j;
    // 逐个折叠其余项，首项本身已有的标志也要保留。
    for (auto k = i; k > j; --k) {
      // 远端写请求除了模式位还携带目标 MDS。
      if (k->is_remote_wrlock()) {
	// 一组只能指定一次远端写目标，不能静默覆盖已有目标。
	ceph_assert(!j->is_remote_wrlock());
	// 将目标移到即将保留的首项。
	j->wrlock_target = k->wrlock_target;
      }
      // 合并各项的模式位，使本地写与远端写需求可以共存。
      j->flags |= k->flags;
    }
    // 若还要求独占，则用独占模式覆盖其他本地需求。
    if (j->is_xlock()) {
      // xlock overwrites other types
      // 独占不能与远端写合并，否则会丢失对端申请。
      ceph_assert(!j->is_remote_wrlock());
      j->flags = LockOp::XLOCK;
    }
    // 只保留合并结果，继续检查它左侧尚未处理的项。
    erase(j + 1, i + 1);
    i = j - 1;
  }
}

// auth pins
// 判断本请求是否已在本地或对端固定该对象的权威归属。
bool MutationImpl::is_auth_pinned(MDSCacheObject *object) const
{ 
  auto stat_p = find_object_state(object);
  // 没有记录时直接返回，查询不创建空表项。
  if (!stat_p)
    return false;
  // 远端确认也算已固定，单独持有普通缓存引用不算。
  return stat_p->auth_pinned || stat_p->remote_auth_pinned != MDS_RANK_NONE;
}

// 在本地权威对象上登记本变更，阻止冻结在操作中途完成。
void MutationImpl::auth_pin(MDSCacheObject *object)
{
  auto &stat = object_states[object];
  // 重试复用已有固定，避免本请求自身多占一个冻结名额。
  if (!stat.auth_pinned) {
    // 以本变更为持有者，归还时使用同一身份。
    object->auth_pin(this);
    // 对象登记成功后才更新本地标志和对象数。
    stat.auth_pinned = true;
    ++num_auth_pins;
  }
}

// 单独解除本请求在权威端持有的一份固定。
void MutationImpl::auth_unpin(MDSCacheObject *object)
{
  auto &stat = object_states[object];
  // 只有本地登记过的固定才能由本地直接释放。
  ceph_assert(stat.auth_pinned);
  // 对象可据剩余固定数重新判断能否完成冻结。
  object->auth_unpin(this);
  // 撤销本地记账，保留普通和远端状态。
  stat.auth_pinned = false;
  --num_auth_pins;
}

// 放弃本轮取锁或结束变更时，成批归还本地权威固定。
void MutationImpl::drop_local_auth_pins()
{
  // 逐项筛选本地持有的对象，远端记录由对端协议处理。
  for (auto& p : object_states) {
    if (p.second.auth_pinned) {
      // 固定存续期间对象应仍由本 MDS 掌权。
      ceph_assert(p.first->is_auth());
      // 归还对象侧的固定，可能使冻结等待者具备唤醒条件。
      p.first->auth_unpin(this);
      // 清除对应标志并扣减本地计数。
      p.second.auth_pinned = false;
      --num_auth_pins;
    }
  }
}

// 收到对端确认后，按对象记录实际持有权威固定的 MDS。
void MutationImpl::set_remote_auth_pinned(MDSCacheObject *object, mds_rank_t from)
{
  auto &stat = object_states[object];
  // 首次确认才占用一个远端计数。
  if (stat.remote_auth_pinned == MDS_RANK_NONE) {
    // 保存应答来源，供后续对端状态核对。
    stat.remote_auth_pinned = from;
    ++num_remote_auth_pins;
  } else {
    // 重复确认必须来自同一端，换端前应先清除旧记录。
    ceph_assert(stat.remote_auth_pinned == from);
  }
}

// 撤销一条远端固定的本地记录，此处不发送释放消息。
void MutationImpl::_clear_remote_auth_pinned(ObjectState &stat)
{
  // 只有已确认的对象才占用远端计数。
  ceph_assert(stat.remote_auth_pinned != MDS_RANK_NONE);
  // 恢复无目标标记，使后续重试能登记新的权威端。
  stat.remote_auth_pinned = MDS_RANK_NONE;
  --num_remote_auth_pins;
}

// 暂存需要在应用变更时标脏的分散锁。
void MutationImpl::add_updated_lock(ScatterLock *lock)
{
  // 留到投影写回内存后再标记统计信息有更新。
  updated_locks.push_back(lock);
}

// 登记快照写时复制产生的 inode，留待应用时标脏。
void MutationImpl::add_cow_inode(CInode *in)
{
  // 先固定对象，使列表中的指针在日志等待期间有效。
  pin(in);
  // 这类 inode 在应用时直接标脏，无需从投影队列取版本。
  dirty_cow_inodes.push_back(in);
}

// 保存写时复制目录项和本次变更对应的版本。
void MutationImpl::add_cow_dentry(CDentry *dn)
{
  // 目录项也必须留在缓存中直到完成标脏。
  pin(dn);
  // 立即取投影版本，避免后续变更推进版本后误用更新的值。
  dirty_cow_dentries.emplace_back(dn, dn->get_projected_version());
}

// 把本次投影应用到内存并关联日志段，持久化和客户端应答由外层安排。
void MutationImpl::apply()
{
  // 先遍历混合对象集，只应用 inode 的队首投影。
  for (auto& obj : projected_nodes) {
    if (CInode *in = dynamic_cast<CInode*>(obj))
      // 关联本次日志段，供后续脏对象写回和日志段回收使用。
      in->pop_and_dirty_projected_inode(ls, nullptr);
  }

  // 将写时复制出的 inode 直接挂入同一日志段的脏对象记录。
  for (const auto& in : dirty_cow_inodes) {
    in->_mark_dirty(ls);
  }

  // 目录项按登记时的版本标脏，每项使用自己的版本号。
  for (const auto& [dn, v] : dirty_cow_dentries) {
    dn->mark_dirty(v, ls);
  }

  // 再遍历同一集合，处理目录分片的元数据投影。
  for (auto& obj : projected_nodes) {
    if (CDir *dir = dynamic_cast<CDir*>(obj))
      // 弹出分片的队首投影并在本日志段中标脏。
      dir->pop_and_dirty_projected_fnode(ls, nullptr);
  }

  // 对象变更应用后，再通知分散锁其汇总内容需要更新。
  for (const auto& lock : updated_locks) {
    lock->mark_dirty();
  }

  // 这里只清空投影集合，写时复制和锁列表仍保留，不能据此重复应用。
  projected_nodes.clear();
}

// 基类清理只归还两种本地固定，锁由 Locker 另行释放。
void MutationImpl::cleanup()
{
  // 先解除权威固定，此时普通引用仍能保住对象。
  drop_local_auth_pins();
  // 最后归还请求的普通缓存引用。
  drop_pins();
}

void MutationImpl::_dump_op_descriptor(ostream& stream) const
{
  stream << "Mutation";
}

// MDRequestImpl

// 在消息类型定义完整处生成参数对象的默认构造与析构。
MDRequestImpl::Params::Params() = default;
MDRequestImpl::Params::~Params() noexcept = default;

// 用入口提供的身份、轮次和起始时间建立可跨重试保留的请求。
MDRequestImpl::MDRequestImpl(const Params* params, OpTracker *tracker) :
  // 将发起方和对端角色交给基类，同一请求重入时沿用这些信息。
  MutationImpl(tracker, params->initiated,
	       params->reqid, params->attempt, params->peer_to),
  // 会话链表节点指回请求，同时保留客户端消息引用。
  item_session_request(this), client_request(params->client_req),
  // 内部操作码决定没有客户端或对端消息时的分派路径。
  internal_op(params->internal_op) {}

// 最后一个请求引用释放后，销毁按需分配的扩展状态。
MDRequestImpl::~MDRequestImpl()
{
  delete _more;
}

// 首次需要跨节点协调等附加信息时才分配扩展区。
MDRequestImpl::More* MDRequestImpl::more()
{ 
  // 已有扩展区必须复用，避免重试丢失对端确认。
  if (!_more)
    _more = new More();
  return _more;
}

// 只读访问不会补建扩展区，调用方须先确认其存在。
MDRequestImpl::More const* MDRequestImpl::more() const
{
  ceph_assert(_more);
  return _more;
}

// 允许调用方在不分配内存的情况下检查扩展状态。
bool MDRequestImpl::has_more() const
{
  return _more != nullptr;
}

// 只有已收到见证确认才算存在见证者，仅分配扩展区还不够。
bool MDRequestImpl::has_witnesses()
{
  return (_more != nullptr) && (!_more->witnessed.empty());
}

// 以尚待执行的提交或中止回调判断对端是否已进入准备阶段。
bool MDRequestImpl::peer_did_prepare()
{
  return has_more() && more()->peer_commit;
}

// 回滚期间保留请求，供协调路径判断是否还要等待。
bool MDRequestImpl::peer_rolling_back()
{
  return has_more() && more()->peer_rolling_back;
}

// 重命名准备前阻止其他请求新增权威固定，避免持锁后再等对方解除固定。
bool MDRequestImpl::freeze_auth_pin(CInode *inode)
{
  // 同一次冻结及其重试必须针对同一个源 inode。
  ceph_assert(!more()->rename_inode || more()->rename_inode == inode);
  // 先记录目标和冻结意图，即使随后进入等待也能按阶段撤销。
  more()->rename_inode = inode;
  more()->is_freeze_authpin = true;
  // 保留本请求自己的权威固定，重复进入不会增加份数。
  auth_pin(inode);
  // 允许保留这一份，其他固定未退尽或父目录禁止冻结时仍需等待。
  if (!inode->freeze_inode(1)) {
    // 调用方登记 WAIT_FROZEN 后重试，此处保留冻结进度。
    return false;
  }
  // 完整冻结成功后，先设置禁止新增权威固定的状态。
  inode->freeze_auth_pin();
  // 再解除完整冻结，继续保留对新增固定的限制。
  inode->unfreeze_inode();
  return true;
}

// 按冻结进度撤销限制，调用者可选择同时忘记源 inode。
void MDRequestImpl::unfreeze_auth_pin(bool clear_inode)
{
  // 只允许发起过本地冻结的请求走此路径。
  ceph_assert(more()->is_freeze_authpin);
  CInode *inode = more()->rename_inode;
  // 已切换到只禁止新增固定的阶段时，解除该限制并检查等待者。
  if (inode->is_frozen_auth_pin())
    inode->unfreeze_auth_pin();
  else
    // 尚未切换时撤销进行中或已完成的整 inode 冻结。
    inode->unfreeze_inode();
  // 标记本请求不再承担解冻责任。
  more()->is_freeze_authpin = false;
  // 放弃当前目标时清空指针，后续阶段仍需它时则保留。
  if (clear_inode)
    more()->rename_inode = NULL;
}

// 在发起端记录对端已经冻结的源 inode，实际冻结状态由对端维护。
void MDRequestImpl::set_remote_frozen_auth_pin(CInode *inode)
{
  more()->rename_inode = inode;
  // 与本地冻结分开记账，避免清理时在本地解冻远端对象。
  more()->is_remote_frozen_authpin = true;
}

// 重命名期间暂时标记 inode 权威归属未定。
void MDRequestImpl::set_ambiguous_auth(CInode *inode)
{
  // 冻结和权威不明状态必须对应同一 inode。
  ceph_assert(!more()->rename_inode || more()->rename_inode == inode);
  // 同一请求只能承担一次清除该标记的责任。
  ceph_assert(!more()->is_ambiguous_auth);

  // 先让依赖唯一权威端的路径看到归属未定。
  inode->set_ambiguous_auth();
  // 记下恢复目标，正常结束或异常清理时据此撤销标记。
  more()->rename_inode = inode;
  more()->is_ambiguous_auth = true;
}

// 权威归属确定或请求清理时，允许等待唯一权威端的操作继续。
void MDRequestImpl::clear_ambiguous_auth()
{
  CInode *inode = more()->rename_inode;
  // 只清除本请求为已记录 inode 设置的状态。
  ceph_assert(inode && more()->is_ambiguous_auth);
  // 由 inode 收集并唤醒等待权威归属明确的操作。
  inode->clear_ambiguous_auth();
  // 清掉请求侧标记，避免清理路径重复撤销。
  more()->is_ambiguous_auth = false;
}

// 允许冻结发起者重用自己已取得的固定，防止重试被自身阻塞。
bool MDRequestImpl::can_auth_pin(MDSCacheObject *object)
{
  // 通常遵循对象的准入判断，只有已固定且正由本请求冻结的同一 inode 例外。
  return object->can_auth_pin(nullptr) ||
         (is_auth_pinned(object) && has_more() &&
	  more()->is_freeze_authpin &&
	  more()->rename_inode == object);
}

// 请求级清理还需撤销本地冻结，普通变更没有这一步。
void MDRequestImpl::drop_local_auth_pins()
{
  // 仅远端冻结时不在本地解冻。
  if (has_more() && more()->is_freeze_authpin)
    // 先撤销冻结并清除目标，再交还作为冻结保留额度的固定。
    unfreeze_auth_pin(true);
  // 统一释放其余本地权威固定。
  MutationImpl::drop_local_auth_pins();
}

// 客户端请求直接借用消息中的第一条路径，内部操作使用扩展区。
const filepath& MDRequestImpl::get_filepath() const
{
  if (client_request)
    return client_request->get_filepath();
  // 无客户端消息时必须已准备好扩展区。
  return more()->filepath1;
}

// 第二条路径也沿用原请求的存储，双路径操作可分别遍历。
const filepath& MDRequestImpl::get_filepath2() const
{
  if (client_request)
    return client_request->get_filepath2();
  // 内部操作从同一扩展区取第二条路径。
  return more()->filepath2;
}

// 为没有客户端消息的请求保存第一条查找路径。
void MDRequestImpl::set_filepath(const filepath& fp)
{
  // 客户端路径由原消息提供，禁止另存一份造成分歧。
  ceph_assert(!client_request);
  more()->filepath1 = fp;
}

// 为内部双路径操作保存第二条查找路径。
void MDRequestImpl::set_filepath2(const filepath& fp)
{
  // 同样要求路径来源不受客户端消息控制。
  ceph_assert(!client_request);
  more()->filepath2 = fp;
}

// 只有客户端消息能携带排入重放队列的标志。
bool MDRequestImpl::is_queued_for_replay() const
{
  return client_request ? client_request->is_queued_for_replay() : false;
}

// 在 Server 已确认存在客户端请求后，初筛可共享查询结果的请求。
bool MDRequestImpl::can_batch()
{
  // 已固定权威端、借用锁缓存或直接持锁的请求不能挂到其他批头下等待。
  if (num_auth_pins || num_remote_auth_pins || lock_cache || !locks.empty())
    return false;

  // 普通缓存引用不排除合批，接着检查操作和相对路径形状。
  auto op = client_request->get_op();
  auto& path = client_request->get_filepath();
  // 按 inode 直接取属性时，目标可用 inode 上的批次表定位。
  if (op == CEPH_MDS_OP_GETATTR) {
    // 相对路径必须为空，含子路径的属性查询走常规路径。
    if (path.depth() == 0)
      return true;
  } else if (op == CEPH_MDS_OP_LOOKUP) {
    // 要按末级目录项合批，只接受单个路径分量，并排除进入快照目录的形式。
    if (path.depth() == 1 && !path.is_last_snap())
      return true;
  }

  // 其他操作仍独立执行，实际合批还需 Server 检查路径和独占锁。
  return false;
}

// 批头在应答或转发前从目标对象的表中取走批次所有权。
std::unique_ptr<BatchOp> MDRequestImpl::release_batch_op()
{
  // 表已由目标 inode 或目录项选定，表内再按属性掩码区分请求。
  int mask = client_request->head.args.getattr.mask;
  auto it = batch_op_map->find(mask);
  // 仍自认批头时，对应条目必须存在。
  ceph_assert(it != batch_op_map->end());
  // 先移出唯一指针，擦除表项后批次仍可分发结果。
  std::unique_ptr<BatchOp> bop = std::move(it->second);
  // 让后来同掩码的请求可以建立新批次。
  batch_op_map->erase(it);
  /* we do not own an entry in that map anymore; leaving the pointer set
   * would make is_batch_head() lie and the next find() would return end()
   */
  // 清除批头身份，避免后续清理再次查找已移出的条目。
  batch_op_map = nullptr;
  return bop;
}

// 为双路径操作比较取锁次序，先比树根编号，再比从根到目录的距离。
int MDRequestImpl::compare_paths()
{
  // 第一条路径的根编号较小时排在前面。
  if (dir_root[0] < dir_root[1])
    return -1;
  // 根编号较大时第二条路径优先。
  if (dir_root[0] > dir_root[1])
    return 1;
  // 同根时先处理层次较浅的目录。
  if (dir_depth[0] < dir_depth[1])
    return -1;
  // 第一条路径较深时返回正值。
  if (dir_depth[0] > dir_depth[1])
    return 1;
  // 两项相等仍可能是不同目录，调用方再用目录编号等条件区分。
  return 0;
}

// 给转发路径返回客户端消息引用，请求本身仍保留一份。
cref_t<MClientRequest> MDRequestImpl::release_client_request()
{
  // 与请求状态读取方共用跟踪对象的锁，避免读到交换期间的空引用。
  std::lock_guard l(lock);
  cref_t<MClientRequest> req;
  // 先把原引用换到局部变量中。
  req.swap(client_request);
  // 在锁内复制回成员，后续清理仍可读取消息的重放标志。
  client_request = req;
  return req;
}

// 在请求跟踪锁下替换当前对端消息，空参数表示清除本轮消息。
void MDRequestImpl::reset_peer_request(const cref_t<MMDSPeerRequest>& req)
{
  // 与读取对端消息的跟踪路径互斥，避免读取过程中释放旧消息。
  std::lock_guard l(lock);
  peer_request = req;
}

void MDRequestImpl::print(ostream &out) const
{
  out << "request(" << reqid << " nref=" << nref;
  //if (request) out << " " << *request;
  if (is_peer()) out << " peer_to mds." << peer_to_mds;
  if (client_request) out << " cr=" << client_request;
  if (peer_request) out << " sr=" << peer_request;
  out << ")";
}

void MDRequestImpl::_dump(Formatter *f, bool has_mds_lock) const
{
  std::lock_guard l(lock);
  if (result) {
    f->dump_int("result", *result);
  } else {
    f->dump_null("result");
  }
  f->dump_string("flag_point", _get_state_string());
  f->dump_object("reqid", reqid);
  if (client_request) {
    f->dump_string("op_type", "client_request");
  } else if (is_peer()) { // replies go to an existing mdr
    f->dump_string("op_type", "peer_request");
    f->open_object_section("leader_info");
    f->dump_stream("leader") << peer_to_mds;
    f->close_section(); // leader_info

    if (peer_request) {
      f->open_object_section("request_info");
      f->dump_int("attempt", peer_request->get_attempt());
      f->dump_string("op_type",
         MMDSPeerRequest::get_opname(peer_request->get_op()));
      f->dump_int("lock_type", peer_request->get_lock_type());
      f->dump_stream("object_info") << peer_request->get_object_info();
      f->dump_stream("srcdnpath") << peer_request->srcdnpath;
      f->dump_stream("destdnpath") << peer_request->destdnpath;
      f->dump_stream("witnesses") << peer_request->witnesses;
      f->dump_bool("has_inode_export",
         peer_request->inode_export_v != 0);
      f->dump_int("inode_export_v", peer_request->inode_export_v);
      f->dump_stream("op_stamp") << peer_request->op_stamp;
      f->close_section(); // request_info
    }
  }
  else if (internal_op != -1) { // internal request
    f->dump_string("op_type", "internal_op");
    f->dump_int("internal_op", internal_op);
    f->dump_string("op_name", ceph_mds_op_name(internal_op));
  }
  else {
    f->dump_string("op_type", "no_available_op_found");
  }

  {
    f->open_array_section("events");
    for (auto& i : events) {
      f->dump_object("event", i);
    }
    f->close_section(); // events
  }

  if (has_mds_lock) {
    f->open_array_section("locks");
    for (auto& l : locks) {
      f->open_object_section("lock");
      {
        auto* mdsco = l.lock->get_parent();
        f->dump_object("object", *mdsco);
        CachedStackStringStream css;
        *css << *mdsco;
        f->dump_string("object_string", css->strv());
        f->dump_object("lock", *l.lock);
        f->dump_int("flags", l.flags);
        f->dump_int("wrlock_target", l.wrlock_target);
      }
      f->close_section();
    }
    f->close_section();
  } else {
    f->dump_null("locks");
  }
}

void MDRequestImpl::_dump_op_descriptor(ostream& os) const
{
  if (client_request) {
    client_request->print(os);
  } else if (peer_request) {
    peer_request->print(os);
  } else if (is_peer()) {
    os << "peer_request:" << reqid;
  } else if (internal_op >= 0) {
    os << "internal op " << ceph_mds_op_name(internal_op) << ":" << reqid;
    if (has_more()) {
      auto& fp = get_filepath();
      if (!fp.empty()) {
        os << " fp=" << fp;
      }
      auto& fp2 = get_filepath2();
      if (!fp2.empty()) {
        os << " fp2=" << fp2;
      }
    }
  } else {
    // drat, it's triggered by a peer request, but we don't have a message
    // FIXME
    os << "rejoin:" << reqid;
  }
}

// 让每把已缓存的锁都能反查依赖它的缓存，便于锁状态变化时使缓存失效。
void MDLockCache::attach_locks()
{
  // 同一批持锁记录只能挂接一次。
  ceph_assert(!items_lock);
  // 为每把锁分配地址稳定的独立链表节点。
  items_lock.reset(new LockItem[locks.size()]);
  int i = 0;
  // 按持锁集合的顺序建立对应关系，拆除前须保持这一顺序。
  for (auto& p : locks) {
    // 从锁侧节点可以回到所属缓存。
    items_lock[i].parent = this;
    // 将节点登记到对应锁，供 Locker 枚举依赖者。
    p.lock->add_cache(items_lock[i]);
    ++i;
  }
}

// 建立从已固定目录分片到锁缓存的反向索引。
void MDLockCache::attach_dirfrags(std::vector<CDir*>&& dfv)
{
  // 按指针排序，使多条路径收集到的同一分片彼此相邻。
  std::sort(dfv.begin(), dfv.end());
  // 把每个分片压缩为一个登记项，避免重复挂入同一链表。
  auto last = std::unique(dfv.begin(), dfv.end());
  // 删除压缩后多出的尾部元素。
  dfv.erase(last, dfv.end());
  // 接管去重后的分片列表，最后一个引用释放时仍需遍历它。
  auth_pinned_dirfrags = std::move(dfv);

  // 已有挂接节点时不能覆盖其存储。
  ceph_assert(!items_dir);
  // 每个不同的目录分片使用一个独立节点。
  items_dir.reset(new DirItem[auth_pinned_dirfrags.size()]);
  int i = 0;
  // 分片准备冻结时可沿这些节点找到需要失效的缓存。
  for (auto dir : auth_pinned_dirfrags) {
    // 记录反向指针，供失效路径从分片找到缓存。
    items_dir[i].parent = this;
    // 将节点挂入该分片受权威固定影响的缓存列表。
    dir->lock_caches_with_auth_pins.push_back(&items_dir[i].item_dir);
    ++i;
  }
}

// 最后一个缓存引用释放时解除锁侧登记，实际放锁由后续回调执行。
void MDLockCache::detach_locks()
{
  // 只有挂接过的缓存才有待摘除的节点。
  ceph_assert(items_lock);
  int i = 0;
  // 沿挂接时的顺序逐把锁取回对应节点。
  for (auto& p : locks) {
    auto& item = items_lock[i];
    // 先通知锁移除反向索引，避免锁继续访问已释放的节点。
    p.lock->remove_cache(item);
    ++i;
  }
  // 所有锁都已脱链，才可释放整组节点。
  items_lock.reset();
}

// 首次失效时先脱离分片列表，仍在使用缓存的请求可以稍后归还引用。
void MDLockCache::detach_dirfrags()
{
  // 重复失效不能再次拆除同一批节点。
  ceph_assert(items_dir);
  int i = 0;
  // 逐个摘除分片侧链表节点，保留分片向量供最终清理使用。
  for (auto dir : auth_pinned_dirfrags) {
    (void)dir;
    // 节点自身保存链表链接，无需通过目录再次查找。
    items_dir[i].item_dir.remove_myself();
    ++i;
  }
  // 全部脱链后归还节点数组。
  items_dir.reset();
}

void MDLockCache::print(std::ostream& out) const {
  out << "MDLockCache(o=" << ceph_mds_op_name(opcode)
      << " diri=" << diri->ino();
  if (client_cap) {
    out << " c=" << client_cap->get_client();
  } else {
    out << " c=(nil)";
  }
  out << " r=" << ref;
  if (invalidating) {
    out << " invalidating";
  }
  out << ")";
}

// 选择锁缓存依赖的目录能力位，供 Locker 发放和撤销能力时核对。
int MDLockCache::get_cap_bit_for_lock_cache(int opcode)
{
  switch(opcode) {
    // 创建操作依赖目录创建权。
    case CEPH_MDS_OP_CREATE:
      return CEPH_CAP_DIR_CREATE;
    // 删除目录项依赖目录移除权。
    case CEPH_MDS_OP_UNLINK:
      return CEPH_CAP_DIR_UNLINK;
    default:
      // 其他操作没有定义可复用的能力位，传入即违反调用约定。
      ceph_abort("unsupported opcode");
      return 0;
  }
}
