// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "StrayManager.h"
#include "BatchOp.h"
#include "MDSContext.h"
#include "MDSRank.h"
#include "Mutation.h"

#include "common/debug.h"
#include "common/perf_counters.h"

#include "mds/MDSRank.h"
#include "mds/MDCache.h"
#include "mds/MDLog.h"
#include "mds/CDir.h"
#include "mds/CDentry.h"
#include "mds/PurgeQueue.h"
#include "mds/ScrubStack.h"
#include "mds/SnapRealm.h"
#include "events/EUpdate.h"
#include "messages/MClientRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix _prefix(_dout, mds)

using namespace std;

static ostream& _prefix(std::ostream *_dout, MDSRank *mds) {
  return *_dout << "mds." << mds->get_nodeid() << ".cache.strays ";
}

// 外部队列的完成通知经此基类回到 MDS 主锁保护的缓存路径。
class StrayManagerIOContext : public virtual MDSIOContextBase {
protected:
  // 借用发起清理的管理器，定位回调所属的 rank。
  StrayManager *sm;
  // 供 I/O 完成入口在执行具体回调前获取主锁。
  MDSRank *get_mds() override
  {
    return sm->mds;
  }
public:
  // 保存管理器供派生回调继续更新 stray 状态。
  explicit StrayManagerIOContext(StrayManager *sm_) : sm(sm_) {}
};

// MDLog 用这组回调在安全写入后应用元数据投影。
class StrayManagerLogContext : public virtual MDSLogContextBase {
protected:
  // 持有管理器指针，具体变更由派生类保存。
  StrayManager *sm;
  // 单项和批量日志完成都使用同一 rank 的主锁。
  MDSRank *get_mds() override
  {
    return sm->mds;
  }
public:
  // 绑定负责在日志安全后释放引用的管理器。
  explicit StrayManagerLogContext(StrayManager *sm_) : sm(sm_) {}
};

// 用于已在 MDS 主锁下运行的解冻等待和重评回调。
class StrayManagerContext : public virtual MDSContext {
protected:
  // 保存等待结束后要重新进入的管理器。
  StrayManager *sm;
  // 为普通上下文的持锁检查提供 rank。
  MDSRank *get_mds() override
  {
    return sm->mds;
  }
public:
  // 重试沿用原管理器的入队和评估状态。
  explicit StrayManagerContext(StrayManager *sm_) : sm(sm_) {}
};


/**
 * Context wrapper for _purge_stray_purged completion
 */
// 本回调交给 PurgeQueue 的刷写等待者，触发时对象清理可能尚未完成。
class C_IO_PurgeStrayPurged : public StrayManagerIOContext {
  // 入队前取得的清理引用保证等待期间目录项仍在。
  CDentry *dn;
  // 真值表示只截断当前版本，假值表示移除整个 stray。
  bool only_head;
public:
  // 保存后续元数据分支所需的目录项和操作语义。
  C_IO_PurgeStrayPurged(StrayManager *sm_, CDentry *d, bool oh) : 
    StrayManagerIOContext(sm_), dn(d), only_head(oh) { }
  // 在主锁下从队列持久化阶段切换到元数据记日志阶段。
  void finish(int r) override {
    // 这里只接受成功或不存在，其他传到此处的结果触发断言。
    ceph_assert(r == 0 || r == -ENOENT);
    // 启动后续更新，仍保留清理引用和目录分片授权引用。
    sm->_purge_stray_purged(dn, only_head);
  }
  void print(ostream& out) const override {
    CInode *in = dn->get_projected_linkage()->get_inode();
    out << "purge_stray(" << in->ino() << ")";
  }
};


// 将完整删除所需信息复制到持久任务，之后执行端无需查找原 inode。
void StrayManager::purge(CDentry *dn)
{
  // 从投影主链接取出本轮实际要清理的 inode。
  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  CInode *in = dnl->get_inode();
  dout(10) << __func__ << " " << *dn << " " << *in << dendl;
  // 其他 rank 仍持有目录项副本时不得开始删除。
  ceph_assert(!dn->is_replicated());

  // CHEAT.  there's no real need to journal our intent to purge, since
  // that is implicit in the dentry's presence and non-use in the stray
  // dir.  on recovery, we'll need to re-eval all strays anyway.
  
  // 无快照域的现行版本使用空快照上下文。
  SnapContext nullsnapc;

  PurgeItem item;
  // 用 inode 号定位对象，同时记下生成任务的时刻。
  item.ino = in->ino();
  item.stamp = ceph_clock_now();
  // 目录删除由元数据池中的分片布局决定。
  if (in->is_dir()) {
    item.action = PurgeItem::PURGE_DIR;
    // 复制整棵分片树，消费者据此枚举叶分片并补删根对象。
    item.fragtree = in->dirfragtree;
  } else {
    // 非目录统一走文件清理，即使没有数据范围也可能存在回溯对象。
    item.action = PurgeItem::PURGE_FILE;

    const SnapContext *snapc;
    // 查找生效的快照域，以便对象删除遵循现有快照序列。
    SnapRealm *realm = in->find_snaprealm();
    if (realm) {
      dout(10) << " realm " << *realm << dendl;
      // 从域中取得当前快照上下文，入队前再按值保存。
      snapc = &realm->get_snap_context();
    } else {
      dout(10) << " NO realm, using null context" << dendl;
      // 找不到域时仅允许现行版本使用空上下文。
      snapc = &nullsnapc;
      ceph_assert(in->last == CEPH_NOSNAP);
    }

    // 从最新投影取得长度、布局和历史池。
    const auto& pi = in->get_projected_inode();

    uint64_t to = 0;
    // 只有普通文件需要按数据长度计算对象范围。
    if (in->is_file()) {
      // 客户端授权上界可能大于已记录的文件长度，二者取大。
      to = std::max(pi->size, pi->get_max_size());
      // when truncating a file, the filer does not delete stripe objects that are
      // truncated to zero. so we need to purge stripe objects up to the max size
      // the file has ever been.
      // 再覆盖历史最大长度，避免遗漏截短后仍存在的条带对象。
      to = std::max(pi->max_size_ever, to);
    }

    // 保存逻辑字节上界，实际对象数由消费者结合布局换算。
    item.size = to;
    item.layout = pi->layout;
    // 预留历史池空间，逐一排除当前布局已经覆盖的池。
    item.old_pools.reserve(pi->old_pools.size());
    for (const auto &p : pi->old_pools) {
      // 当前池的回溯由文件清理主路径处理，不重复加入。
      if (p != pi->layout.pool_id)
	item.old_pools.push_back(p);
    }
    // 保存快照上下文副本，使队列不依赖快照域的生命周期。
    item.snapc = *snapc;
  }

  // 提交完整删除任务，回调中的假值选择批量移除元数据。
  purge_queue.push(item, new C_IO_PurgeStrayPurged(
        this, dn, false));
}

// 每个分片的一批移除共用一个 MDLog 完成回调。
class C_PurgeStraysLogged : public StrayManagerLogContext {
  // 入队阶段取得的授权引用使分片在整个批次完成前不能冻结。
  CDir *dir;
  // 保存各项原 inode 及其空链接投影对应的版本。
  std::vector<StrayManager::PurgedStray> strays;
  // 共享变更对象保留目录投影和所属日志段。
  MutationRef mut;
public:
  // 移入整批上下文，避免引用提交函数的局部容器。
  C_PurgeStraysLogged(StrayManager *sm_, CDir *d,
		      std::vector<StrayManager::PurgedStray>&& s, MutationRef& m) :
    StrayManagerLogContext(sm_), dir(d), strays(std::move(s)), mut(m) { }
  // 在日志完成路径中按原批次解除实际链接。
  void finish(int r) override {
    // 正常完成路径在本回调返回后才推进 MDLog 用于段清理的安全位置。
    sm->_purge_strays_logged(dir, strays, mut);
  }
};

// 截断更新独立记日志，完成后仍需保留主链接。
class C_TruncateStrayLogged : public StrayManagerLogContext {
  // 定位需要重新评估的原目录项。
  CDentry *dn;
  // 保留长度清零和父目录版本的投影。
  MutationRef mut;
public:
  // 让回调跨越日志等待期持有变更引用。
  C_TruncateStrayLogged(StrayManager *sm, CDentry *d, MutationRef& m) :
    StrayManagerLogContext(sm), dn(d), mut(m) {}
  // 交回管理器应用投影并释放本轮清理占用。
  void finish(int r) override {
    // 应用截断投影后，MDLog 才能把本次完成计入段清理的安全范围。
    sm->_truncate_stray_logged(dn, mut);
  }
};

// 队列确认任务写入后，截断立即记日志，完整移除则按分片合批。
void StrayManager::_purge_stray_purged(
    CDentry *dn, bool only_head)
{
  // 清理引用尚在，仍可通过投影链接找到原 inode。
  CInode *in = dn->get_projected_linkage()->get_inode();
  dout(10) << "_purge_stray_purged " << *dn << " " << *in << dendl;

  logger->inc(l_mdc_strays_enqueued);
  // 结束等待队列确认的计数，尚未完成的 MDLog 更新另行管理。
  num_strays_enqueuing--;
  logger->set(l_mdc_num_strays_enqueuing, num_strays_enqueuing);

  // 只截断头版本时必须保留快照仍需的 inode 和目录项。
  if (only_head) {
    /* This was a ::truncate */
    // 为文件和父分片建立同一次变更，记录脏对象所属的当前日志段。
    MutationRef mut(new MutationImpl());
    mut->ls = mds->mdlog->get_current_segment();
    
    // 在投影副本上清零文件长度，等日志回调再应用。
    auto pi = in->project_inode(mut);
    pi.inode->size = 0;
    // 重置历史上界、客户端可写范围和截断区间。
    pi.inode->max_size_ever = 0;
    pi.inode->client_ranges.clear();
    pi.inode->truncate_size = 0;
    pi.inode->truncate_from = 0;
    // 预留新 inode 版本供日志记录和后续标脏使用。
    pi.inode->version = in->pre_dirty();
    pi.inode->client_ranges.clear();
    // 移除客户端可写状态，避免继续按旧授权追踪文件。
    in->clear_clientwriteable();

    // 同步投影父分片并预留版本，使主目录项更新可随父目录写回。
    CDir *dir = dn->get_dir();
    auto pf = dir->project_fnode(mut);
    pf->version = dir->pre_dirty();

    // 建立可重放的截断更新事件。
    EUpdate *le = new EUpdate(mds->mdlog, "purge_stray truncate");

    // 保存目录上下文和脏分片记录以定位主链接。
    le->metablob.add_dir_context(dir);
    auto& dl = le->metablob.add_dir(dn->dir, true);
    // 写入完整主目录项，重放可恢复清零后的 inode。
    le->metablob.add_primary_dentry(dl, dn, in, EMetaBlob::fullbit::STATE_DIRTY);

    // 提交后继续持有引用，直到日志安全回调应用变更。
    mds->mdlog->submit_entry(le, new C_TruncateStrayLogged(this, dn, mut));
  } else {
    // 完整移除前只允许脏引用、分片操作、子 inode 带来的引用及清理引用。
    if (in->get_num_ref() != (int)in->is_dirty() ||
        dn->get_num_ref() !=
	  (int)dn->is_dirty() +
	  !!dn->state_test(CDentry::STATE_FRAGMENTING) +
	  !!in->get_num_ref() + 1 /* PIN_PURGING */) {
      // Nobody should be taking new references to an inode when it
      // is being purged (aside from it were 

      derr << "Rogue reference after purge to " << *dn << " " << *in << dendl;
      // 出现额外引用时不能安全销毁缓存对象，立即中止。
      ceph_abort_msg("rogue reference to purging inode");
    }

    /*
     * Journal the removal together with the other strays of this dirfrag
     * purged meanwhile.  Nothing waits for it but the cache, so a short
     * delay costs nothing, while journaling each purge on its own costs
     * the MDS an event per unlinked file.
     */
    // 同一分片累计到六十四项就提交。
    static constexpr size_t max_batch = 64;
    // 首个待提交批次启动十毫秒定时器，其他分片可共享这次唤醒。
    static constexpr double max_delay = 0.01;
    CDir *dir = dn->get_dir();
    // 按父分片分组，保证每批只更新一份目录统计。
    auto& dns = purged_strays[dir];
    dns.push_back(dn);
    // A stopping rank caps its log once its strays are journaled; do not
    // hold any back for a timer that may fire after that.
    // 达到批量阈值或正在停机时立即提交本片，避免等待封日志之后才触发。
    if (dns.size() >= max_batch || mds->is_stopping()) {
      // 先移出并删除当前桶，后来的同片任务将进入新批次。
      auto batch = std::move(dns);
      purged_strays.erase(dir);
      // 本次只提交已取出的分片，其他分片沿用原定时器。
      _journal_purged_strays(dir, batch);
    } else if (!purged_strays_timer) {
      // 尚无定时器时才调度，后续入队不会延长已有等待期。
      purged_strays_timer = mds->timer.add_event_after(
	max_delay, new LambdaContext([this](int) {
	  // 先释放定时器槽位，再提交所有当时积压的批次。
	  purged_strays_timer = nullptr;
	  _journal_purged_strays();
	}));
    }
  }
}

// 停机封闭元数据日志前主动取走待提交的移除事件。
bool StrayManager::flush_purged_strays()
{
  // 若还有定时器则撤销，防止之后再次触发批量提交。
  if (purged_strays_timer) {
    mds->timer.cancel_event(purged_strays_timer);
    purged_strays_timer = nullptr;
  }
  // A stray that trim_lru() queued for delayed eval after this pass's
  // advance_delayed() would be purged, and journaled, after the cap.
  // 取提交前的状态，等待入队确认和延迟评估也可能产生新事件。
  const bool idle = purged_strays.empty() && num_strays_enqueuing == 0 &&
                    num_strays_delayed == 0;
  // 即便本轮返回假，也先把已有批次交给 MDLog。
  _journal_purged_strays();
  // 返回真仅说明没有这些待提交工作，不能代替日志安全回调。
  return idle;
}

// 一次取走当前所有分片的积压项。
void StrayManager::_journal_purged_strays()
{
  // 先切出本轮批次并清空原表，后续任务另行收集。
  auto all = std::move(purged_strays);
  purged_strays.clear();
  // 每个分片单独生成一个事件，共享该分片的统计变更。
  for (auto& [dir, dns] : all)
    _journal_purged_strays(dir, dns);
}

// 把同一分片的空链接、销毁编号和统计调整写进同一条更新。
void StrayManager::_journal_purged_strays(CDir *dir,
					  const std::vector<CDentry*>& dns)
{
  dout(10) << __func__ << " " << dns.size() << " in " << *dir << dendl;

  // 整批使用同一个变更对象及当前日志段。
  MutationRef mut(new MutationImpl());
  mut->ls = mds->mdlog->get_current_segment();

  // kill dentries.
  std::vector<PurgedStray> strays;
  // 按目录项数预留空间，保存每个投影在回调时所需的上下文。
  strays.reserve(dns.size());
  // 逐项取出旧目标，压入空链接后不能再从最新投影读到它。
  for (auto dn : dns) {
    CInode *in = dn->get_projected_linkage()->get_inode();
    // 先分配目录项版本，再建立待提交的空链接。
    version_t pdv = dn->pre_dirty();
    dn->push_projected_linkage(); // NULL
    // 保存旧 inode 和版本，安全回调要逐个应用。
    strays.push_back({dn, in, pdv});
  }

  // 一个更新事件承载本片全部移除信息。
  EUpdate *le = new EUpdate(mds->mdlog, "purge_stray");

  // update dirfrag fragstat, rstat
  // 所有增减都累积到同一份父分片投影，只预留一次分片版本。
  auto pf = dir->project_fnode(mut);
  pf->version = dir->pre_dirty();
  // 编入父路径和脏分片，使重放能找到这些空目录项。
  le->metablob.add_dir_context(dir);
  auto& dl = le->metablob.add_dir(dir, true);
  // 按被移除对象的类型扣减本片直接子项计数。
  for (const auto& s : strays) {
    if (s.in->is_dir())
      pf->fragstat.nsubdirs--;
    else
      pf->fragstat.nfiles--;
    // 只减去先前已经计入父目录的递归统计量。
    pf->rstat.sub(s.in->get_inode()->accounted_rstat);
    // 记录脏空链接，使重放能恢复名字已被移除的状态。
    le->metablob.add_null_dentry(dl, s.dn, true);
    // 另记销毁编号，让重放清理缓存 inode 并通知打开文件表。
    le->metablob.add_destroyed_inode(s.in->ino());
  }

  // 把批次移入安全回调，提交返回时实际链接仍待解除。
  mds->mdlog->submit_entry(le, new C_PurgeStraysLogged(this, dir, std::move(strays), mut));
}

// MDLog 确认后先应用整批链接变更，再逐个释放缓存对象。
void StrayManager::_purge_strays_logged(CDir *dir, std::vector<PurgedStray>& strays,
					MutationRef& mut)
{
  dout(10) << "_purge_strays_logged " << strays.size() << " in " << *dir << dendl;
  // 分片授权引用应一直保持到此处，冻结完成会破坏更新前提。
  ceph_assert(!dir->is_frozen_dir());

  // unlink
  // 保存修改前是否为新目录项，决定稍后能否直接移出缓存。
  std::vector<bool> new_dns;
  new_dns.reserve(strays.size());
  // 第一遍遍历核对并解除每个原主链接。
  for (const auto& s : strays) {
    dout(20) << " " << *s.dn << " " << *s.in << dendl;
    // 文件大小恢复不能与销毁交叠，所有成员也必须仍属该分片。
    ceph_assert(!s.in->state_test(CInode::STATE_RECOVERING));
    ceph_assert(s.dn->get_dir() == dir);
    // 在解除链接前记录新建状态，后面按相同下标读取。
    bool new_dn = s.dn->is_new();
    new_dns.push_back(new_dn);
    // 核实提交的删除投影仍在，防止误删已改变的链接。
    ceph_assert(s.dn->get_projected_linkage()->is_null());
    // 新建项马上移除，解除链接时传假以跳过可选的淘汰链调整。
    dir->unlink_inode(s.dn, !new_dn);
    // 实际链接已解除，弹出投影并按预留版本挂入日志段脏链。
    s.dn->pop_projected_linkage();
    // 按本项版本挂入日志段脏链，段过期时据此找到须提交的父分片。
    s.dn->mark_dirty(s.pdv, mut->ls);
  }

  // 全部链接处理后再应用共享目录统计投影。
  mut->apply();

  // 第二遍按原次序释放清理引用并移除 inode。
  for (size_t i = 0; i < strays.size(); i++) {
    CDentry *dn = strays[i].dn;
    CInode *in = strays[i].in;

    // 清除孤儿和清理标记，再放掉入队时取得的目录项引用。
    in->state_clear(CInode::STATE_ORPHAN);
    dn->state_clear(CDentry::STATE_PURGING | CDentry::STATE_PURGINGPINNED);
    dn->put(CDentry::PIN_PURGING);

    // drop dentry?
    // 新建目录项可直接撤掉，已有项保留脏空链接供目录提交。
    if (new_dns[i]) {
      dout(20) << " dn is new, removing" << dendl;
      // 从脏链摘除后再删除不需写回的新目录项。
      dn->mark_clean();
      dir->remove_dentry(dn);
    }

    // drop inode
    // 先保存编号，移除缓存 inode 后停机通知仍要使用它。
    inodeno_t ino = in->ino();
    // 销毁前清掉残留脏状态，避免后续日志段再写回该 inode。
    if (in->is_dirty())
      in->mark_clean();
    // 从元数据缓存移除原目标，对象删除由清理队列独立负责。
    mds->mdcache->remove_inode(in);

    // 同片每项入队时各取一次授权引用，此处也要逐项归还。
    dir->auth_unpin(this);

    // 停机时按保存的编号通知缓存继续导出剩余 stray。
    if (mds->is_stopping())
      mds->mdcache->shutdown_export_stray_finish(ino);
  }
}

// 首次入队统一登记清理状态，可能等待解冻的部分另由 _enqueue 执行。
void StrayManager::enqueue(CDentry *dn, bool trunc)
{
  // 必须有投影链接和实际目标才能固定待清理对象。
  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  ceph_assert(dnl);
  CInode *in = dnl->get_inode();
  ceph_assert(in);

  //remove inode from scrub stack if it is being purged
  // 若巡检栈仍保存该 inode，先摘除以免继续巡检待删对象。
  if(mds->scrubstack->remove_inode_if_stacked(in)) {
    dout(20) << "removed " << *in << " from the scrub stack" << dendl;
  }

  /* We consider a stray to be purging as soon as it is enqueued, to avoid
   * enqueing it twice */
  // 同时标记目录项和 inode，等待解冻期间也阻止重复进入清理。
  dn->state_set(CDentry::STATE_PURGING);
  in->state_set(CInode::STATE_PURGING);

  /* We must clear this as soon as enqueuing it, to prevent the journal
   * expiry code from seeing a dirty parent and trying to write a backtrace */
  // 完整删除才撤销脏父关系，截断仍须保留回溯。
  if (!trunc) {
    // 已在脏父链中时先摘除，避免日志段过期路径再写回回溯对象。
    if (in->is_dirty_parent()) {
      in->clear_dirty_parent();
    }
  }

  dout(20) << __func__ << ": purging dn: " << *dn << dendl;

  // 尚未持有清理引用时才增加一次，等待期间目录项不可被淘汰。
  if (!dn->state_test(CDentry::STATE_PURGINGPINNED)) {
    dn->get(CDentry::PIN_PURGING);
    // 用独立标志记录引用已取得，收尾时成对清除。
    dn->state_set(CDentry::STATE_PURGINGPINNED);
  }

  // 从这里起计入尚未获持久队列确认的任务，包含等待解冻的时间。
  ++num_strays_enqueuing;
  logger->set(l_mdc_num_strays_enqueuing, num_strays_enqueuing);

  // Resources are available, acquire them and execute the purge
  // 转入可重试阶段，重试不会再次增加计数或清理引用。
  _enqueue(dn, trunc);

  dout(10) << __func__ << ": purging this dentry immediately: "
    << *dn << dendl;
}

// 父分片解冻后只重试获取授权和提交任务。
class C_RetryEnqueue : public StrayManagerContext {
  // 原目录项已由入队路径固定。
  CDentry *dn;
  // 保持第一次评估选定的截断或完整删除语义。
  bool trunc;
  public:
    // 保存重试所需参数，不另取清理引用。
    C_RetryEnqueue(StrayManager *sm_, CDentry *dn_, bool t) :
      StrayManagerContext(sm_), dn(dn_), trunc(t) { }
    // 唤醒后重新检查能否固定权威分片。
    void finish(int r) override {
      sm->_enqueue(dn, trunc);
    }
};

// 尝试固定父分片，成功后才向独立日志交付清理任务。
void StrayManager::_enqueue(CDentry *dn, bool trunc)
{
  // 管理器激活后才能使用清理队列。
  ceph_assert(started);

  // 重试时从目录项重新取得当前父分片。
  CDir *dir = dn->get_dir();
  // 冻结过程中不能增加授权引用，转为等待解冻。
  if (!dir->can_auth_pin()) {
    dout(10) << " can't auth_pin (freezing?) " << *dir << ", waiting" << dendl;
    // 挂上重试上下文后直接返回，保留已有标志、引用和入队计数。
    dir->add_waiter(CDir::WAIT_UNFREEZE, new C_RetryEnqueue(this, dn, trunc));
    return;
  }

  // 成功固定分片后，直到相应 MDLog 回调结束才释放。
  dn->get_dir()->auth_pin(this);
  // 截断只处理当前版本，完整删除还要处理目录项或历史池。
  if (trunc) {
    // 构造保留主链接的截断任务。
    truncate(dn);
  } else {
    // 构造独立执行的完整清理任务。
    purge(dn);
  }
}

// 将可能引发清理的评估挪到当前元数据操作结束之后。
void StrayManager::queue_delayed(CDentry *dn)
{
  // 初始扫描尚未启用管理器时不接收延迟评估。
  if (!started)
    return;

  // 同一目录项正在评估时跳过递归触发的排队请求。
  if (dn->state_test(CDentry::STATE_EVALUATINGSTRAY))
    return;

  // 用目录项内嵌节点去重，只有首次挂链才增加等待计数。
  if (!dn->item_stray.is_on_list()) {
    delayed_eval_stray.push_back(&dn->item_stray);
    num_strays_delayed++;
    logger->set(l_mdc_num_strays_delayed, num_strays_delayed);
  }
}

// 从延迟链逐项重查当前链接，等待期间目录项可能已经改变。
void StrayManager::advance_delayed()
{
  // 未激活时保留现状，不消费等待链。
  if (!started)
    return;

  // 每轮取队首，先摘链再调用可能改变链表的评估逻辑。
  while (!delayed_eval_stray.empty()) {
    CDentry *dn = delayed_eval_stray.front();
    dn->item_stray.remove_myself();
    // 即使下面因空链接跳过，也已消耗一次延迟请求。
    num_strays_delayed--;

    // 等待期间若已投影为空链接，就没有可供评估的目标。
    if (dn->get_projected_linkage()->is_null()) {
      /* A special case: a stray dentry can go null if its inode is being
       * re-linked into another MDS's stray dir during a shutdown migration. */
      dout(4) << __func__ << ": delayed dentry is now null: " << *dn << dendl;
      continue;
    }

    // 对仍有链接的目录项重新执行全部资格检查。
    eval_stray(dn);
  }
  logger->set(l_mdc_num_strays_delayed, num_strays_delayed);
}

// 接收启动扫描统计的本 rank 初始 stray 数。
void StrayManager::set_num_strays(uint64_t num)
{
  // 激活后增减由通知维护，不能再覆盖为初始统计。
  ceph_assert(!started);
  num_strays = num;
  logger->set(l_mdc_num_strays, num_strays);
}

// 创建或迁入时同时更新当前存量和累计创建计数。
void StrayManager::notify_stray_created()
{
  num_strays++;
  logger->set(l_mdc_num_strays, num_strays);
  logger->inc(l_mdc_strays_created);
}

// 删除或迁出只减少当前存量，累计创建数保持不变。
void StrayManager::notify_stray_removed()
{
  num_strays--;
  logger->set(l_mdc_num_strays, num_strays);
}

// 此上下文定义了在 MDS 主锁下重新评估单个目录项的入口。
struct C_EvalStray : public StrayManagerContext {
  // 保存需要重新检查投影链接的目录项。
  CDentry *dn;
  // 将管理器和目标绑定到同一个回调。
  C_EvalStray(StrayManager *sm_, CDentry *d) : StrayManagerContext(sm_), dn(d) {}
  // 忽略通知结果，重新按当前缓存状态判断。
  void finish(int r) override {
    sm->eval_stray(dn);
  }
};

// 另一种重评上下文同样直接进入带递归保护的入口。
struct C_MDC_EvalStray : public StrayManagerContext {
  // 这里只保存指针，构造时没有额外固定目录项。
  CDentry *dn;
  // 绑定重评目标，未在此处决定清理方式。
  C_MDC_EvalStray(StrayManager *sm_, CDentry *d) : StrayManagerContext(sm_), dn(d) {}
  // 收到通知后由管理器重新检查资格。
  void finish(int r) override {
    sm->eval_stray(dn);
  }
};

// 以权威主链接为起点，在删除、保留快照和迁回硬链接之间分流。
bool StrayManager::_eval_stray(CDentry *dn)
{
  dout(10) << "eval_stray " << *dn << dendl;
  // 按当前投影确认目录项仍是携带 inode 的主链接。
  CDentry::linkage_t *dnl = dn->get_projected_linkage();
  ceph_assert(dnl->is_primary());
  dout(10) << " inode is " << *dnl->get_inode() << dendl;
  CInode *in = dnl->get_inode();
  ceph_assert(in);
  // 重加入期间尚未补全的 inode 不能据此决定清理范围。
  ceph_assert(!in->state_test(CInode::STATE_REJOINUNDEF));

  // The only dentries elegible for purging are those
  // in the stray directories
  // 只允许专用 stray 目录中的条目进入此路径。
  ceph_assert(dn->get_dir()->get_inode()->is_stray());

  // Inode may not pass through this function if it
  // was already identified for purging (i.e. cannot
  // call eval_stray() after purge()
  // 调用方应跳过已在清理的条目，避免再次登记同一任务。
  ceph_assert(!dn->state_test(CDentry::STATE_PURGING));

  // 副本不决定主链接去留，交给权威 rank 评估。
  if (!dn->is_auth())
    return false;

  // 初始化阶段不发出清理或重命名请求。
  if (!started)
    return false;

  // 直接评估若抢先处理了延迟项，先摘链并冲销等待计数。
  if (dn->item_stray.is_on_list()) {
    dn->item_stray.remove_myself();
    num_strays_delayed--;
    logger->set(l_mdc_num_strays_delayed, num_strays_delayed);
  }

  // purge?
  // 以当前 inode 的链接数判断是否还存在有效硬链接。
  if (in->get_inode()->nlink <= 0) {
    // past snaprealm parents imply snapped dentry remote links.
    // only important for directories.  normal file data snaps are handled
    // by the object store.
    // 有快照域时先清理过期依赖，避免被已删除的快照阻塞。
    if (in->snaprealm) {
      // 先修剪历史父域快照，再按剩余快照集合清理旧版本数据。
      in->snaprealm->prune_past_parent_snaps();
      in->purge_stale_snap_data(in->snaprealm->get_snaps());
    }
    // 目录还需处理快照父关系、脏分片和残留远端链接。
    if (in->is_dir()) {
      // 旧父目录快照仍引用该目录时，必须保留目录分片。
      if (in->snaprealm && in->snaprealm->has_past_parent_snaps()) {
	dout(20) << "  directory has past parents "
		 << in->snaprealm << dendl;
	// 此时仍需的分片若曾因对象缺失提交失败，不能按可丢弃对象忽略。
	if (in->state_test(CInode::STATE_MISSINGOBJS)) {
	  mds->clog->error() << "previous attempt at committing dirfrag of ino "
			     << in->ino() << " has failed, missing object";
	  // 把缺失对象交给 rank 的写错误策略。
	  mds->handle_write_error(-ENOENT);
	}
	// 即便没有写错也需等待快照约束解除后重评。
	return false;  // not until some snaps are deleted.
      }

      // 目录不再由旧父快照保留，先清理可撤销的分片脏状态。
      mds->mdcache->clear_dirty_bits_for_stray(in);

      // 链接数已归零，缓存中残留的远端父项不能用于重新接回。
      if (!in->remote_parents.empty()) {
	// unlink any stale remote dentries (both snap and non-snap).
	// When nlink <= 0, the inode has been fully deleted and all
	// remote parents are stale.  Snap dentries are created during
	// snapshot operations; non-snap dentries may remain from
	// incomplete hardlink cleanup (e.g. after MDS failover).
	// 遍历所有残留父项，包括快照版本和现行版本。
	for (auto it = in->remote_parents.begin(); it != in->remote_parents.end(); ) {
	  CDentry *remote_dn = *it;
	  // 解除远端链接会修改父项集合，提前保存下一迭代位置。
	  ++it;
	  dout(10) << __func__ << ": unlinking stale remote "
	           << (remote_dn->last != CEPH_NOSNAP ? "snap " : "")
	           << "dentry " << *remote_dn << dendl;
	  // 从当前实际链接断开远端引用，释放其对目标的占用。
	  remote_dn->unlink_remote(remote_dn->get_linkage());
	}
      }
    }
    // 还有目录项副本时等待副本撤销再清理。
    if (dn->is_replicated()) {
      dout(20) << " replicated" << dendl;
      return false;
    }
    // 目录项租约或 inode 能力仍在客户端手中时不可删除。
    if (dn->is_any_leases() || in->is_any_caps()) {
      dout(20) << " caps | leases" << dendl;
      return false;  // wait
    }
    // 待恢复和恢复中都要等待，避免与文件大小探测同时操作对象。
    if (in->state_test(CInode::STATE_NEEDSRECOVER) ||
	in->state_test(CInode::STATE_RECOVERING)) {
      dout(20) << " pending recovery" << dendl;
      return false;  // don't mess with file size probing
    }
    // inode 只容许自身脏状态和脏父关系带来的引用。
    if (in->get_num_ref() > (int)in->is_dirty() + (int)in->is_dirty_parent()) {
      dout(20) << " too many inode refs" << dendl;
      return false;
    }
    // 目录项只容许自身脏引用以及被引用的子 inode 带来的一份引用。
    if (dn->get_num_ref() > (int)dn->is_dirty() + !!in->get_num_ref()) {
      dout(20) << " too many dn refs" << dendl;
      return false;
    }
    // don't purge multiversion inode with snap data
    // 历史父快照和旧 inode 版本同时存在时保留历史数据。
    if (in->snaprealm && in->snaprealm->has_past_parent_snaps() &&
	in->is_any_old_inodes()) {
      // A file with snapshots: we will truncate the HEAD revision
      // but leave the metadata intact.
      // 目录已在前面的快照判断中返回，此处只能是非目录。
      ceph_assert(!in->is_dir());
      dout(20) << " file has past parents "
        << in->snaprealm << dendl;
      // 仅普通文件且投影长度非零时才需清理当前头版本。
      if (in->is_file() && in->get_projected_inode()->size > 0) {
	// 真值保留主链接，待截断记日志后再次评估。
	enqueue(dn, true); // truncate head objects    
      }
    } else {
      // A straightforward file, ready to be purged.  Enqueue it.
      // 完整清理目录之前关闭缓存中打开的分片。
      if (in->is_dir()) {
	in->close_dirfrags();
      }

      // 假值选择删除整个 stray，后续由队列确认回调安排移除日志。
      enqueue(dn, false);
    }

    // 头版本原本为空时也返回真，不能据此断言已提交清理任务。
    return true;
  } else {
    /*
     * Where a stray has some links, they should be remotes, check
     * if we can do anything with them if we happen to have them in
     * cache.
     */
    // 尚有硬链接时从缓存寻找合适的远端父项，空指针表示没有指定候选。
    _eval_stray_remote(dn, NULL);
    // 即使已发出迁回请求，本轮也没有选择删除。
    return false;
  }
}

// 初始存量设置完成后开放评估并启动历史清理任务消费。
void StrayManager::activate()
{
  dout(10) << __func__ << dendl;
  // 先允许处理新 stray，再唤醒独立队列。
  started = true;
  purge_queue.activate();
}

// 为单个目录项设置同步递归保护，异步清理由另外的状态位标识。
bool StrayManager::eval_stray(CDentry *dn)
{
  // avoid nested eval_stray
  // 本次评估释放引用可能再次进入同一入口，重入时直接跳过。
  if (dn->state_test(CDentry::STATE_EVALUATINGSTRAY))
      return false;

  // 在所有资格检查和派发期间保持评估标记。
  dn->state_set(CDentry::STATE_EVALUATINGSTRAY);
  bool ret = _eval_stray(dn);
  // 内层提前返回也会经过这里，清除标记后允许后续重评。
  dn->state_clear(CDentry::STATE_EVALUATINGSTRAY);
  return ret;
}

// 从一次远端目录项访问寻找可迁回的 stray 主链接。
void StrayManager::eval_remote(CDentry *remote_dn)
{
  dout(10) << __func__ << " " << *remote_dn << dendl;

  // 调用方提供的投影必须为远端链接。
  CDentry::linkage_t *dnl = remote_dn->get_projected_linkage();
  ceph_assert(dnl->is_remote());
  CInode *in = dnl->get_inode();

  // 目标 inode 尚未在缓存中关联时无法定位主链接。
  if (!in) {
    dout(20) << __func__ << ": no inode, cannot evaluate" << dendl;
    return;
  }

  // 快照中的名字不能作为当前版本的重命名目标。
  if (remote_dn->last != CEPH_NOSNAP) {
    dout(20) << __func__ << ": snap dentry, cannot evaluate" << dendl;
    return;
  }

  // refers to stray?
  // 查询投影主父项，以包含正在进行的父关系变化。
  CDentry *primary_dn = in->get_projected_parent_dn();
  ceph_assert(primary_dn != NULL);
  // 仅当主链接仍在 stray 目录时才使用本次访问的名字作为候选。
  if (primary_dn->get_dir()->get_inode()->is_stray()) {
    _eval_stray_remote(primary_dn, remote_dn);
  } else {
    dout(20) << __func__ << ": inode's primary dn not stray" << dendl;
  }
}

// 远端父分片解冻期间固定候选目录项，唤醒后重新验证链接类型。
class C_RetryEvalRemote : public StrayManagerContext {
  // 保存的是候选远端目录项，主链接稍后重新查找。
  CDentry *dn;
  public:
    // 创建等待上下文时取得指针引用，防止目录项在等待期间被回收。
    C_RetryEvalRemote(StrayManager *sm_, CDentry *dn_) :
      StrayManagerContext(sm_), dn(dn_) {
      dn->get(CDentry::PIN_PTRWAITER);
    }
    // 解冻通知到达时目录项可能已经被重命名或解除。
    void finish(int r) override {
      // 仍是远端链接才重新解析目标并检查主父项。
      if (dn->get_projected_linkage()->is_remote())
	sm->eval_remote(dn);
      // 不论是否重试，都归还等待期间持有的引用。
      dn->put(CDentry::PIN_PTRWAITER);
    }
};

// 有有效硬链接时选择迁回目标，并根据双方权威位置决定由谁发起。
void StrayManager::_eval_stray_remote(CDentry *stray_dn, CDentry *remote_dn)
{
  dout(20) << __func__ << " " << *stray_dn << dendl;
  // 源必须是 stray 目录内的主链接，且指向现行版本。
  ceph_assert(stray_dn != NULL);
  ceph_assert(stray_dn->get_dir()->get_inode()->is_stray());
  CDentry::linkage_t *stray_dnl = stray_dn->get_projected_linkage();
  ceph_assert(stray_dnl->is_primary());
  CInode *stray_in = stray_dnl->get_inode();
  // 快照版本不能作为此处的重命名源。
  ceph_assert(stray_in->last == CEPH_NOSNAP);

  // 故障恢复后可能仍见陈旧远端名字，链接数非正时禁止据此复活文件。
  if (stray_in->get_inode()->nlink <= 0) {
    /*
     * When nlink reaches 0, the inode has been fully deleted and is
     * pending purge from the stray directory.  Any remote parents that
     * still point here are stale dentries that haven't been cleaned
     * up yet (e.g. after an MDS failover, stale remote dentries may
     * still reside on disk and get loaded during dirfrag fetch).
     *
     * We must NOT attempt to reintegrate a stray with nlink <= 0,
     * because reintegration assumes at least one valid hard link
     * remains.  Instead, just return; the normal _eval_stray path
     * will handle cleanup when it processes this inode via the
     * nlink <= 0 purge path.
     */
    dout(10) << __func__ << ": stray inode " << *stray_in
             << " nlink <= 0, skipping reintegration" << dendl;
    return;
  }

  /* If no remote_dn hinted, pick one arbitrarily */
  // 没有指定候选时，从目标 inode 已缓存的远端父项中寻找。
  if (remote_dn == NULL) {
    // 没有缓存父项时不主动发起远端查找。
    if (!stray_in->remote_parents.empty()) {
      // 扫描直到找到本地权威且可固定的候选，或用尽缓存项。
      for (const auto &dn : stray_in->remote_parents) {
	// 略过快照名字和带未完成投影的目录项。
	if (dn->last == CEPH_NOSNAP && !dn->is_projected()) {
	  // 本地权威候选可覆盖此前暂存的非权威候选。
	  if (dn->is_auth()) {
	    remote_dn = dn;
	    // 目标分片可固定时立即停止搜索，否则继续寻找更合适的项。
	    if (remote_dn->dir->can_auth_pin())
	      break;
	  } else if (!remote_dn) {
	    // 没有候选时才保留非权威链接，供跨 rank 迁移使用。
	    remote_dn = dn;
	  }
	}
      }
    }
    // 本轮找不到有效目标就等待后续访问触发评估。
    if (!remote_dn) {
      dout(20) << __func__ << ": not reintegrating (no remote parents in cache)" << dendl;
      return;
    }
  }
  // 显式传入的候选也必须属于现行版本。
  ceph_assert(remote_dn->last == CEPH_NOSNAP);
  // NOTE: we repeat this check in _rename(), since our submission path is racey.
  // 目标有未提交投影时暂不重命名，避免使用正在改变的链接。
  if (!remote_dn->is_projected()) {
    // 目标由本地负责时，可直接尝试把主链接接回该名字。
    if (remote_dn->is_auth()) {
      // 先确认目标分片允许授权固定，避免与冻结过程冲突。
      if (remote_dn->dir->can_auth_pin()) {
	// 发出从 stray 路径到剩余硬链接路径的内部重命名。
	reintegrate_stray(stray_dn, remote_dn);
      } else {
	// 暂时无法固定时等待解冻，回调会重新检查候选是否仍有效。
	remote_dn->dir->add_waiter(CDir::WAIT_UNFREEZE, new C_RetryEvalRemote(this, remote_dn));
	dout(20) << __func__ << ": not reintegrating (can't authpin remote parent)" << dendl;
      }

    } else if (stray_dn->is_auth()) {
      // 仅源由本地负责时迁往目标的主权威方，双方均非本地时不发请求。
      migrate_stray(stray_dn, remote_dn->authority().first);
    } else {
      dout(20) << __func__ << ": not reintegrating" << dendl;
    }
  } else {
    // don't do anything if the remote parent is projected, or we may
    // break user-visible semantics!
    dout(20) << __func__ << ": not reintegrating (projected)" << dendl;
  }
}

// 利用内部重命名把 stray 主链接接回已有硬链接的位置。
void StrayManager::reintegrate_stray(CDentry *straydn, CDentry *rdn)
{
  dout(10) << __func__ << " " << *straydn << " to " << *rdn << dendl;

  // 已登记的迁移或迁回请求尚未释放，不能再次发送。
  if (straydn->reintegration_reqid) {
    dout(20) << __func__ << ": stray dentry " << *straydn
             << " is already under reintegrating" << dendl;
    return;
  }

  // 由目标名字的权威 rank 处理重命名。
  mds_rank_t to = rdn->authority().first;
  // 目标不在线时不登记等待，避免留下无法收到答复的请求。
  if (!mds->mdsmap->is_up(to)) {
    // send_message_mds() would drop the request and nothing would reply
    dout(10) << __func__ << ": mds." << to << " is not up" << dendl;
    return;
  }

  logger->inc(l_mdc_strays_reintegrated);

  // rename it to remote linkage .
  // 源和目的分别用父目录号及相对名字定位，避免拼接完整路径。
  filepath src(straydn->get_name(), straydn->get_dir()->ino());
  filepath dst(rdn->get_name(), rdn->get_dir()->ino());

  // 分配本地事务号，用于匹配内部请求表和应答。
  ceph_tid_t tid = mds->issue_tid();

  // 构造内部重命名消息，第一路径放目标，第二路径放来源。
  auto req = make_message<MClientRequest>(CEPH_MDS_OP_RENAME);
  req->set_filepath(dst);
  req->set_filepath2(src);
  // 消息和本地等待记录必须使用同一事务号。
  req->set_tid(tid);

  // 创建等待记录时固定源目录项，并设置防重复的事务号。
  auto ptr = std::make_unique<StrayEvalRequest>(CEPH_MDS_OP_RENAME, tid, straydn, to);
  // 发送之前先登记所有权，回包或目标失效时由擦除操作释放引用。
  mds->internal_client_requests.emplace(tid, std::move(ptr));

  // 请求交给目标 rank，发送返回时主链接尚不能视作已迁回。
  mds->send_message_mds(req, to);
}

// 将主链接移到另一个 rank 的 stray 目录，供迁回或停机导出使用。
void StrayManager::migrate_stray(CDentry *dn, mds_rank_t to)
{
  dout(10) << __func__ << " " << *dn << " to mds." << to << dendl;

  // 目录项上的事务号同时排斥重复迁移和并发迁回。
  if (dn->reintegration_reqid) {
    dout(20) << __func__ << ": stray dentry " << *dn
             << " is already under migrating" << dendl;
    return;
  }

  // 目的 rank 已下线时保持原链接，等待后续重新评估。
  if (!mds->mdsmap->is_up(to)) {
    // send_message_mds() would drop the request and nothing would reply
    dout(10) << __func__ << ": mds." << to << " is not up" << dendl;
    return;
  }

  logger->inc(l_mdc_strays_migrated);

  // rename it to another mds.
  // 从现有专用目录号提取分桶序号，源目录必须属于 stray 集合。
  inodeno_t dirino = dn->get_dir()->ino();
  ceph_assert(MDS_INO_IS_STRAY(dirino));

  // 源路径相对当前 stray 目录定位。
  filepath src(dn->get_name(), dirino);
  // 保持原名和分桶序号，只替换目标目录所属的 rank。
  filepath dst(dn->get_name(), MDS_INO_STRAY(to, MDS_INO_STRAY_INDEX(dirino)));

  // 为本次迁移申请独立事务号。
  ceph_tid_t tid = mds->issue_tid();

  // 复用重命名协议，把目标路径和源路径依次放入请求。
  auto req = make_message<MClientRequest>(CEPH_MDS_OP_RENAME);
  req->set_filepath(dst);
  req->set_filepath2(src);
  req->set_tid(tid);

  // 等待记录同时固定目录项并保存目标 rank，以便故障时筛选。
  auto ptr = std::make_unique<StrayEvalRequest>(CEPH_MDS_OP_RENAME, tid, dn, to);
  // 先将请求移交内部表，再把消息发给目标。
  mds->internal_client_requests.emplace(tid, std::move(ptr));

  // 对端答复由 Server 按事务号移除等待记录。
  mds->send_message_mds(req, to);
}

// 对端失效后解除本地等待，停机时再按编号恢复导出进度。
void StrayManager::drop_requests_to(mds_rank_t who)
{
  // 先暂存仍需跟进的 inode 号，避免请求析构后继续借用目录项。
  std::vector<inodeno_t> migrating;
  auto& reqs = mds->internal_client_requests;
  // 遍历共享的内部请求表，删除时由 erase 提供下一位置。
  for (auto it = reqs.begin(); it != reqs.end(); ) {
    // 只识别本管理器的迁移和迁回请求。
    auto req = dynamic_cast<StrayEvalRequest*>(it->second.get());
    // 其他业务或发往其他 rank 的请求继续保留。
    if (!req || req->get_target() != who) {
      ++it;
      continue;
    }
    // 取目标信息必须早于擦除，因为请求仍持有源目录项引用。
    CDentry *dn = req->dentry;
    dout(5) << __func__ << ": mds." << who << " will not reply to tid "
            << it->first << ", dropping it for " << *dn << dendl;
    auto dnl = dn->get_projected_linkage();
    // 源仍为主链接时才有本地 inode 可供停机导出重查。
    if (dnl->is_primary())
      migrating.push_back(dnl->get_inode()->ino());
    // releases the dentry
    // 擦除会析构请求、清空事务号并释放清理引用。
    it = reqs.erase(it);
  }

  // a stopping mds waits for each stray it migrates, see
  // MDCache::shutdown_export_strays(). A rename that send_message_mds()
  // deferred until the target was active may still go out later. If it
  // moves the stray first, the next migration gets -ENOENT, and its
  // reply releases that request.
  // 仅停机导出需要逐个续办，移除本地等待不能撤回可能延迟发送的消息。
  if (mds->is_stopping()) {
    // 退出请求表遍历后再通知缓存，后续迁移可以登记新事务。
    for (auto ino : migrating)
      mds->mdcache->shutdown_export_stray_finish(ino);
  }
}

// 用目录项内嵌节点的偏移初始化延迟链，并借用所属 rank 的持久队列。
StrayManager::StrayManager(MDSRank *mds, PurgeQueue &purge_queue_)
  : delayed_eval_stray(member_offset(CDentry, item_stray)),
    mds(mds), purge_queue(purge_queue_)
{
  // 管理器依赖 rank 提供主锁和缓存服务。
  ceph_assert(mds != NULL);
}

// 快照仍保留旧版本时，只提交清理当前头数据所需的布局和范围。
void StrayManager::truncate(CDentry *dn)
{
  // 从投影主链接取目标，目录项不应再有远端副本。
  const CDentry::linkage_t *dnl = dn->get_projected_linkage();
  const CInode *in = dnl->get_inode();
  ceph_assert(in);
  dout(10) << __func__ << ": " << *dn << " " << *in << dendl;
  ceph_assert(!dn->is_replicated());

  // 此分支依赖有效快照域，必须携带相应快照上下文。
  const SnapRealm *realm = in->find_snaprealm();
  ceph_assert(realm);
  dout(10) << " realm " << *realm << dendl;
  // 取出当前快照序列，确保头版本操作携带快照信息。
  const SnapContext *snapc = &realm->get_snap_context();

  // 以 inode 现有长度和客户端最大授权范围的较大者作为初始字节上界。
  uint64_t to = std::max(in->get_inode()->size, in->get_inode()->get_max_size());
  // when truncating a file, the filer does not delete stripe objects that are
  // truncated to zero. so we need to purge stripe objects up to the max size
  // the file has ever been.
  // 计入曾经的最大长度，覆盖缩短后遗留的条带对象。
  to = std::max(in->get_inode()->max_size_ever, to);

  // 空头无需进入本路径，待清理范围必须非零。
  ceph_assert(to > 0);

  PurgeItem item;
  // 截断动作保留回溯，不需要列出历史数据池。
  item.action = PurgeItem::TRUNCATE_FILE;
  item.ino = in->ino();
  // 按值复制布局、快照上下文和字节范围，另记任务生成时间。
  item.layout = in->get_inode()->layout;
  item.snapc = *snapc;
  item.size = to;
  item.stamp = ceph_clock_now();

  // 真值要求队列写入安全后记录长度清零，保留目录项和 inode。
  purge_queue.push(item, new C_IO_PurgeStrayPurged(
        this, dn, true));
}

// 截断事件安全后应用投影，随后用新的文件状态重新判断能否完整清理。
void StrayManager::_truncate_stray_logged(CDentry *dn, MutationRef& mut)
{
  // 截断保留主链接，因此仍可从目录项取到原 inode。
  CInode *in = dn->get_projected_linkage()->get_inode();

  dout(10) << __func__ << ": " << *dn << " " << *in << dendl;

  // 先使清零后的长度和目录版本生效，再允许外部重新评估。
  mut->apply();

  // 成对清除 inode 和目录项的清理状态，归还目录项引用。
  in->state_clear(CInode::STATE_PURGING);
  dn->state_clear(CDentry::STATE_PURGING | CDentry::STATE_PURGINGPINNED);
  dn->put(CDentry::PIN_PURGING);

  // 释放本轮入队取得的父分片授权引用。
  dn->get_dir()->auth_unpin(this);

  // 等待日志期间快照依赖可能消失，此时可以继续完整删除。
  eval_stray(dn);

  // 若重评又发起了清理，停机通知留给下一轮完成路径。
  if (!dn->state_test(CDentry::STATE_PURGING) &&  mds->is_stopping())
    mds->mdcache->shutdown_export_stray_finish(in->ino());
}

