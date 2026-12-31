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

#include "common/config.h"
#include "common/debug.h"
#include "osdc/Journaler.h"
#include "events/ESubtreeMap.h"
#include "events/ESession.h"
#include "events/ESessions.h"

#include "events/EMetaBlob.h"
#include "events/EResetJournal.h"
#include "events/ENoOp.h"

#include "events/EUpdate.h"
#include "events/EPeerUpdate.h"
#include "events/EOpen.h"
#include "events/ECommitted.h"
#include "events/EPurged.h"

#include "events/EExport.h"
#include "events/EImportStart.h"
#include "events/EImportFinish.h"
#include "events/EFragment.h"

#include "events/ETableClient.h"
#include "events/ETableServer.h"
#include "events/ESegment.h"
#include "events/ELid.h"


#include "include/denc.h"
#include "include/random.h" // for ceph::util::generate_random_number()
#include "include/stringify.h"

#include "messages/MMDSTableRequest.h"

#include "LogSegment.h"

#include "MDSContext.h" // for MDSIOContext
#include "MDSRank.h"
#include "MDLog.h"
#include "MDCache.h"
#include "Server.h"
#include "Migrator.h"
#include "Mutation.h"
#include "SnapRealm.h"

#include "InoTable.h"
#include "MDSTableClient.h"
#include "MDSTableServer.h"

#include "Locker.h"
#include "LogSegmentRef.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << ".journal "

using std::list;
using std::map;
using std::ostream;
using std::pair;
using std::set;
using std::string;
using std::vector;


// -----------------------
// LogSegment

/*
 * The backtrace writes of one expiring segment.  MDLog issues them, with
 * those of the other expiring segments, at most
 * mds_log_expire_backtrace_max_inflight at a time.
 */
// 同一段按目标池拆批，队列和在途回调共同持有批次，出队后仍可按下标收尾。
struct BacktraceBatch {
  // 回调借此回到所属秩的完成线程和元数据锁。
  MDSRank *mds;
  // 整批只占日志段汇合器的一个子回调。
  MDSContext *fin;
  // 入队后保持槽位稳定，每项对应一个 inode 在一个目标池的写入。
  std::vector<CInodeCommitOperations> ops_vec;
  // 完成线程独占派发游标，零表示尚未发出首项。
  size_t next = 0;     // next entry of ops_vec to issue
  // 在元数据锁下统计尚未收尾的项，包含还没派发的部分。
  size_t pending;      // entries not stored yet, under mds_lock
  // 在同一把锁下保留首个有效错误，零表示尚未遇到错误。
  int ret = 0;         // under mds_lock

  // 接管操作数组，按总项数初始化倒计数，避免早到的回调提前结束批次。
  BacktraceBatch(MDSRank *m, MDSContext *f,
		 std::vector<CInodeCommitOperations>&& ops) :
    mds(m), fin(f), ops_vec(std::move(ops)), pending(ops_vec.size()) {}
};

/*
 * The backtrace of one inode of the batch is stored: unpin that inode now
 * rather than when the whole batch is done, so that it does not hold up
 * freezes and exports while the rest of the segment drains.  The segment
 * is expired once its last inode is stored.
 */
// 通过 MDSIOContext 进入持锁阶段，分别处理写回结果和段级等待。
struct C_BacktraceStored : public MDSIOContext {
  // 保持批次存活到本项更新完共享计数。
  std::shared_ptr<BacktraceBatch> batch;
  // 完成顺序可变，用派发时的下标找回版本和目标池。
  size_t idx;

  // 先用所属秩初始化基类，再移交批次引用。
  C_BacktraceStored(std::shared_ptr<BacktraceBatch> b, size_t i) :
    MDSIOContext(b->mds), batch(std::move(b)), idx(i) {}
  // 基类持有 mds_lock，停机时跳过本回调，超时或被列入阻止名单时请求重启。
  void finish(int r) override {
    // 发送缓冲已清空，槽位仍保有收尾所需的 inode 和版本。
    auto &op = batch->ops_vec[idx];
    // An ENOENT from a deleted pool is not an error of the segment.
    int rr;
    // 旧池按保存的池号核对 ENOENT，确认池已删除也算成功，只释放本项的权威引用。
    if (op.old_pool >= 0)
      rr = op.in->_stored_old_pool_backtrace(r, op.old_pool);
    else
      // 当前池按回调时的 inode 取池号核对 ENOENT，成功且回溯版本仍匹配才清除父路径和池脏位。
      rr = op.in->_stored_backtrace(r, op.version, nullptr);
    // 其余写入错误由 inode 层上报，错误路径在释放权威引用前返回。
    if (rr < 0 && batch->ret == 0)
      // 按持锁收尾顺序保留首个负值。
      batch->ret = rr;
    // 每项只能扣减一次，即使失败也要等其他项收尾。
    ceph_assert(batch->pending > 0);
    // 最后一项只完成本池的子回调，其他池和目录提交可能仍在进行。
    if (--batch->pending == 0)
      // 全段汇合后由 C_MaybeExpiredSegment 报告负值，仍可写时重新检查过期条件。
      batch->fin->complete(batch->ret);
  }
  void print(ostream& out) const override {
    out << "batch backtrace_store";
  }
};

// Back to the finisher thread, where MDLog keeps its count.
// 在完成线程串行归还派发额度，避免对象写回线程同时修改队列。
struct C_BacktraceOpDone : public Context {
  // 保留本项所在批次，供补发后进入持锁回调。
  std::shared_ptr<BacktraceBatch> batch;
  // 下标随完成结果返回，不能用已经前移的派发游标。
  size_t idx;
  // 接收对象写入汇合回调转交的引用和槽号。
  C_BacktraceOpDone(std::shared_ptr<BacktraceBatch> b, size_t i) :
    batch(std::move(b)), idx(i) {}
  // 原样转交汇合结果，池是否仍存在留给 inode 层确认。
  void finish(int r) override {
    // 由同一 MDLog 维护跨段共享的在途数。
    batch->mds->mdlog->backtrace_op_done(batch, idx, r);
  }
};

// 汇合单个槽位的对象写入，最后一个子操作完成后切换线程。
struct C_BacktraceOpCommitted : public Context {
  // 持有批次直到完成线程接管。
  std::shared_ptr<BacktraceBatch> batch;
  // 记录这组对象操作对应的唯一槽位。
  size_t idx;
  // 在派发前绑定回调，允许各组独立完成。
  C_BacktraceOpCommitted(std::shared_ptr<BacktraceBatch> b, size_t i) :
    batch(std::move(b)), idx(i) {}
  // 此时仅对象操作已结束，尚未核对 inode 版本。
  void finish(int r) override {
    // 将批次引用和真实返回码交给完成线程，避免对象回调直接修改派发计数。
    batch->mds->finisher->queue(new C_BacktraceOpDone(std::move(batch), idx), r);
  }
};

// Queued to the finisher, which always completes it with 0.
// 把持锁阶段准备的单池操作移交给完成线程。
struct BatchCommitBacktrace : public Context {
  // 用所属秩定位接收批次的日志实例。
  MDSRank *mds;
  // 保存该池全部操作共用的段级完成通知。
  MDSContext *fin;
  // 暂存已固定 inode 的操作，排队时转移所有权。
  std::vector<CInodeCommitOperations> ops_vec;

  // 接管向量以便调用方离开过期检查后仍能派发。
  BatchCommitBacktrace(MDSRank *m, MDSContext *f,
		       std::vector<CInodeCommitOperations>&& ops) :
    mds(m), fin(f), ops_vec(std::move(ops)) {}
  // 这里的成功仅表示排队回调被执行，实际写入尚未开始。
  void finish(int r) override {
    // 空批次没有最后一个回调来解除段等待。
    ceph_assert(!ops_vec.empty());
    // 转为共享批次，让队列和已发出的操作分别持有它。
    mds->mdlog->queue_backtrace_batch(
      std::make_shared<BacktraceBatch>(mds, fin, std::move(ops_vec)));
  }
};

// 新批次从队尾加入，与其他过期段共用派发额度。
void MDLog::queue_backtrace_batch(std::shared_ptr<BacktraceBatch> batch)
{
  backtrace_batches.push_back(std::move(batch));
  // 有空位就立即发出，满额时由完成路径续发。
  issue_backtraces();
}

// 仅在完成线程推进队首游标和在途计数，无需持有元数据锁。
void MDLog::issue_backtraces()
{
  // 每轮读取并发上限，计量单位为已派发且尚未归还额度的槽位。
  const uint64_t max = g_conf().get_val<uint64_t>(
    "mds_log_expire_backtrace_max_inflight");
  // 零表示不限流，否则在队列耗尽或达到上限时停止。
  while (!backtrace_batches.empty() &&
	 (max == 0 || backtrace_inflight < max)) {
    // 先保留队首引用，最后一项出队后还要构造回调。
    auto batch = backtrace_batches.front();
    // 每派发一次只消费一个下标。
    const size_t idx = batch->next++;
    auto &op = batch->ops_vec[idx];
    // 全部发出即可出队，批内完成数由 pending 另计。
    if (batch->next == batch->ops_vec.size())
      backtrace_batches.pop_front();
    // 在提交前占用额度，让后续循环看到本项。
    ++backtrace_inflight;
    // 每个槽位单独汇合，对象写入全部返回才归还一次额度。
    C_GatherBuilder gather(g_ceph_context,
			   new C_BacktraceOpCommitted(batch, idx));
    // 零表示准备阶段没有错误，实际写请求由 Objecter 接收。
    op.in->_commit_ops(0, gather, op.ops_vec, op.bt);
    // 请求构造完即可释放操作和路径内容，保留槽位供回调定位。
    op.ops_vec.clear();
    op.bt.clear();
    // 确认已登记对象回调，再允许汇合器触发完成通知。
    ceph_assert(gather.has_subs());
    gather.activate();
  }
}

// 单项写完先补满队列，再进入需要元数据锁的收尾阶段。
void MDLog::backtrace_op_done(std::shared_ptr<BacktraceBatch> batch,
			      size_t idx, int r)
{
  // 防止重复归还导致无符号计数下溢。
  ceph_assert(backtrace_inflight > 0);
  --backtrace_inflight;
  // 先利用空出的额度，避免等锁期间停发。
  issue_backtraces();
  // Takes mds_lock.
  // 基类在此取锁，使版本核对和清脏与并发元数据变更互斥。
  (new C_BacktraceStored(std::move(batch), idx))->complete(r);
}

// 常规裁剪要求本段已无排队项且段尾不超过 MDLog 回调完成位置，调用方持有 mds_lock。
void LogSegment::try_to_expire(MDSRank *mds, MDSGatherBuilder &gather_bld, int op_prio)
{
  // 同一分片可能同时有脏目录项和脏 inode，本轮按分片去重提交。
  set<CDir*> commit;

  dout(6) << "LogSegment(" << seq << "/" << offset << ").try_to_expire" << dendl;

  ceph_assert(g_conf()->mds_kill_journal_expire_at != 1);

  // commit dirs
  // 新分片即使没有脏目录项也须建立持久副本。
  for (elist<CDir*>::iterator p = new_dirfrags.begin(); !p.end(); ++p) {
    dout(20) << " new_dirfrag " << **p << dendl;
    // 只有权威端可以承担分片写回。
    ceph_assert((*p)->is_auth());
    commit.insert(*p);
  }
  // 把分片自身的脏状态并入提交集合。
  for (elist<CDir*>::iterator p = dirty_dirfrags.begin(); !p.end(); ++p) {
    dout(20) << " dirty_dirfrag " << **p << dendl;
    ceph_assert((*p)->is_auth());
    commit.insert(*p);
  }
  // 目录项随所属分片写入，按所在目录归并。
  for (elist<CDentry*>::iterator p = dirty_dentries.begin(); !p.end(); ++p) {
    dout(20) << " dirty_dentry " << **p << dendl;
    ceph_assert((*p)->is_auth());
    commit.insert((*p)->get_dir());
  }
  // 逐个检查脏 inode 的持久化位置。
  for (elist<CInode*>::iterator p = dirty_inodes.begin(); !p.end(); ++p) {
    dout(20) << " dirty_inode " << **p << dendl;
    ceph_assert((*p)->is_auth());
    // 基础 inode 没有可承载其内容的普通父目录项。
    if ((*p)->is_base()) {
      // 单独存储基础 inode，并把完成通知计入本轮等待。
      (*p)->store(gather_bld.new_sub());
    } else
      // 普通 inode 随主目录项写入父分片。
      commit.insert((*p)->get_parent_dn()->get_dir());
  }

  // 逐个提交去重后的分片，冻结中的分片只登记唤醒。
  if (!commit.empty()) {
    for (set<CDir*>::iterator p = commit.begin();
	 p != commit.end();
	 ++p) {
      CDir *dir = *p;
      // 提交前核对本端仍持有分片权威。
      ceph_assert(dir->is_auth());
      // 能固定权威时才能在写入期间阻止冻结完成。
      if (dir->can_auth_pin()) {
	dout(15) << "try_to_expire committing " << *dir << dendl;
	// 零指定当前版本，false 要求可固定权威，写入沿用本轮过期优先级。
	dir->commit(0, gather_bld.new_sub(), false, op_prio);
      } else {
	dout(15) << "try_to_expire waiting for unfreeze on " << *dir << dendl;
	// 解冻只触发重新检查，本轮尚未提交该分片。
	dir->add_waiter(CDir::WAIT_UNFREEZE, gather_bld.new_sub());
      }
    }
  }

  // leader ops with possibly uncommitted peers
  // 本端主导的跨秩请求须等参与方提交记录收齐。
  for (set<metareqid_t>::iterator p = uncommitted_leaders.begin();
       p != uncommitted_leaders.end();
       ++p) {
    dout(10) << "try_to_expire waiting for peers to ack commit on " << *p << dendl;
    // 按请求号登记等待，保留仍可能用于恢复的主导方日志。
    mds->mdcache->wait_for_uncommitted_leader(*p, gather_bld.new_sub());
  }

  // peer ops that haven't been committed
  // 本端参与的请求仍可能回滚，等待主导方的决定。
  for (set<metareqid_t>::iterator p = uncommitted_peers.begin();
       p != uncommitted_peers.end();
       ++p) {
    dout(10) << "try_to_expire waiting for leader to ack OP_FINISH on " << *p << dendl;
    // 将参与方未决记录的解除纳入段级等待。
    mds->mdcache->wait_for_uncommitted_peer(*p, gather_bld.new_sub());
  }

  // uncommitted fragments
  // 逐个检查尚未结束的分片拆分或合并。
  for (set<dirfrag_t>::iterator p = uncommitted_fragments.begin();
       p != uncommitted_fragments.end();
       ++p) {
    dout(10) << "try_to_expire waiting for uncommitted fragment " << *p << dendl;
    // 等分片事务收尾后再允许丢弃其恢复依据。
    mds->mdcache->wait_for_uncommitted_fragment(*p, gather_bld.new_sub());
  }

  // nudge scatterlocks
  // 逐个推动目录统计从分片汇总到 inode。
  for (elist<CInode*>::iterator p = dirty_dirfrag_dir.begin(); !p.end(); ++p) {
    CInode *in = *p;
    dout(10) << "try_to_expire waiting for dirlock flush on " << *in << dendl;
    // 文件锁承载目录统计，等待本次分散锁更新完成。
    mds->locker->scatter_nudge(&in->filelock, gather_bld.new_sub());
  }
  // 分片树变更有独立的脏链表。
  for (elist<CInode*>::iterator p = dirty_dirfrag_dirfragtree.begin(); !p.end(); ++p) {
    CInode *in = *p;
    dout(10) << "try_to_expire waiting for dirfragtreelock flush on " << *in << dendl;
    // 推动分片树锁同步，避免仅保存目录项而遗漏布局。
    mds->locker->scatter_nudge(&in->dirfragtreelock, gather_bld.new_sub());
  }
  // 递归统计独立于目录直接子项的统计。
  for (elist<CInode*>::iterator p = dirty_dirfrag_nest.begin(); !p.end(); ++p) {
    CInode *in = *p;
    dout(10) << "try_to_expire waiting for nest flush on " << *in << dendl;
    // 通过嵌套统计锁推动祖先所需的汇总更新。
    mds->locker->scatter_nudge(&in->nestlock, gather_bld.new_sub());
  }

  ceph_assert(g_conf()->mds_kill_journal_expire_at != 2);

  // open files and snap inodes 
  // 旧段仍跟踪打开项时，先把需要恢复的快照迁到新段。
  if (!open_files.empty()) {
    // 此路径可能追加事件，要求日志尚未封尾。
    ceph_assert(!mds->mdlog->is_capped()); // hmm FIXME
    EOpen *le = 0;
    // 当前段必须与待过期段不同，否则迁移无法解除依赖。
    auto&& ls = mds->mdlog->get_current_segment();
    ceph_assert(ls.get() != this);
    elist<CInode*>::iterator p = open_files.begin(member_offset(CInode, item_open_file));
    // 遍历期间节点会被迁走或摘除，先推进迭代器。
    while (!p.end()) {
      CInode *in = *p;
      ++p;
      // 只有本端权威且仍有客户端快照能力的历史版本需要重记。
      if (in->last != CEPH_NOSNAP && in->is_auth() && !in->client_snap_caps.empty()) {
	// journal snap inodes that need flush. This simplify the mds failover hanlding
	dout(20) << "try_to_expire requeueing snap needflush inode " << *in << dendl;
	// 首次命中才创建事件，其余快照共用同一条记录。
	if (!le) {
	  le = new EOpen(mds->mdlog);
	}
	// 记录干净副本供故障切换后继续等待快照刷回。
	le->add_clean_inode(in);
	// 把后续过期检查责任移给当前段。
	ls->open_files.push_back(&in->item_open_file);
      } else {
	// open files are tracked by open file table, no need to journal them again
	// 普通打开文件由打开文件表跟踪，其他无需重记的项也从旧段摘除。
	in->item_open_file.remove_myself();
      }
    }
    // 没有待迁移快照时无需追加空事件。
    if (le) {
      // 先提交替代记录，再在同一日志序列中登记安全点。
      mds->mdlog->submit_entry(le);
      // 有积压时等待项排在事件之后，否则直接等 Journaler 当前写尾安全，实际刷写由本轮末尾推动。
      mds->mdlog->wait_for_safe(gather_bld.new_sub());
      dout(10) << "try_to_expire waiting for open files to rejournal" << dendl;
    }
  }

  // 读取打开文件表已提交的日志序号，比较的是段序号而非字节位置。
  auto const oft_cseq = mds->mdcache->open_file_table.get_committed_log_seq();
  // 未封尾时即使序号相等也要等待，下一轮重新读取提交进度。
  if (!mds->mdlog->is_capped() && seq >= oft_cseq) {
    dout(10) << *this << ".try_to_expire"
             << " defer expire for oft_committed_seq (" << oft_cseq
             << ") <= seq (" << seq << ")" << dendl;
    // 提交序号达到本段即可唤醒，若恰好相等且仍未封尾，复查时会再次挂起。
    mds->mdcache->open_file_table.wait_for_commit(seq, gather_bld.new_sub());
  }

  ceph_assert(g_conf()->mds_kill_journal_expire_at != 3);

  // 按目标池编号分组，一个 inode 可能同时进入多个批次。
  std::map<int64_t, std::vector<CInodeCommitOperations>> ops_vec_map;
  // backtraces to be stored/updated
  // 父路径变更需要更新对象上用于反查 inode 的路径。
  for (elist<CInode*>::iterator p = dirty_parent_inodes.begin(); !p.end(); ++p) {
    CInode *in = *p;
    ceph_assert(in->is_auth());
    // 先确认能固定权威，避免写回跨越冻结和迁移。
    if (in->can_auth_pin()) {
      dout(15) << "try_to_expire waiting for storing backtrace on " << *in << dendl;
      // 目录的回溯写入元数据池，非目录按 inode 布局选池，旧池也要指向这个池号。
      auto pool_id = in->get_backtrace_pool();

      // this is for the default data pool
      dout(20) << __func__ << ": updating pool=" << pool_id << dendl;
      // 为当前池预留独立槽位以保存写入时的版本。
      ops_vec_map[pool_id].push_back(CInodeCommitOperations());
      // 这里只准备操作并固定权威，传入 true 让旧池另行分批。
      in->store_backtrace(ops_vec_map[pool_id].back(), op_prio, true);


      // 池归属没有变脏时，当前池操作已覆盖此次更新。
      if (!in->state_test(CInode::STATE_DIRTYPOOL)) {
	dout(20) << __func__ << ": no dirtypool" << dendl;
	continue;
      }

      // dispatch separate ops for backtrace updates for old pools
      // 对每个历史池单独准备一项，允许它们与当前池乱序完成。
      for (auto _pool_id : in->get_inode()->old_pools) {
	// 历史列表中的当前池已经安排过写入。
	if (_pool_id == pool_id) {
	  continue;
	}

	// 每个旧池各自固定一次权威，成功时由对应回调释放。
	in->auth_pin(in); // CInode::_stored_old_pool_backtrace() does auth_unpin()
	dout(20) << __func__ << ": updating old_pool=" << _pool_id << dendl;

	auto cco = CInodeCommitOperations();
	// 保留原 inode，便于旧池回调释放自己的引用。
	cco.in = in;
	// use backtrace from the main pool so as to pickup the main
	// pool-id for old pool updates.
	// 复制当前池路径内容，让旧池对象指向新的归属池。
	cco.bt = ops_vec_map[pool_id].back().bt;
	// 旧池操作只写 parent 属性，布局和可选的符号链接目标由当前池操作写入。
	cco.ops_vec.emplace_back(op_prio, _pool_id);
	// 保存准备时的版本，旧池收尾由非负池号分流。
	cco.version = in->get_inode()->backtrace_version;
	cco.old_pool = _pool_id;
	// 按实际写入目标归批，而非按路径中记录的当前池归批。
	ops_vec_map[_pool_id].push_back(cco);
      }
    } else {
      dout(15) << "try_to_expire waiting for unfreeze on " << *in << dendl;
      // 冻结期间不准备写入，等解冻后重新读取路径和池归属。
      in->add_waiter(CInode::WAIT_UNFREEZE, gather_bld.new_sub());
    }
  }

  // 每个非空池批次只向段级汇合器申请一个等待项。
  for (auto& [pool_id, ops_vec] : ops_vec_map) {
    // 把派发交给完成线程，本轮不在元数据锁下逐项发送。
    mds->finisher->queue(new BatchCommitBacktrace(mds, gather_bld.new_sub(), std::move(ops_vec)));
  }

  ceph_assert(g_conf()->mds_kill_journal_expire_at != 4);

  // idalloc
  // 分配表已提交版本不足时，本段仍是恢复 inode 号分配的依据。
  if (inotablev > mds->inotable->get_committed_version()) {
    dout(10) << "try_to_expire saving inotable table, need " << inotablev
	      << ", committed is " << mds->inotable->get_committed_version()
	      << " (" << mds->inotable->get_committing_version() << ")"
	      << dendl;
    // 等指定版本保存完成，正在提交的版本不能代替完成通知。
    mds->inotable->save(gather_bld.new_sub(), inotablev);
  }

  // sessionmap
  // 会话表也要覆盖本段记录的版本才能放行。
  if (sessionmapv > mds->sessionmap.get_committed()) {
    dout(10) << "try_to_expire saving sessionmap, need " << sessionmapv 
	      << ", committed is " << mds->sessionmap.get_committed()
	      << " (" << mds->sessionmap.get_committing() << ")"
	      << dendl;
    // 将会话表持久化结果并入本轮等待。
    mds->sessionmap.save(gather_bld.new_sub(), sessionmapv);
  }

  // updates to sessions for completed_requests
  // 已完成请求的去重记录可能只改了单个会话，另按客户端检查脏状态。
  mds->sessionmap.save_if_dirty(touched_sessions, &gather_bld);
  // 保存路径已接管本轮等待，清空本段的触达集合。
  touched_sessions.clear();

  // pending commit atids
  // 按表编号查找负责跟踪提交确认的客户端。
  for (auto p = pending_commit_tids.begin();
       p != pending_commit_tids.end();
       ++p) {
    MDSTableClient *client = mds->get_table_client(p->first);
    ceph_assert(client);
    // 同一张表的每个未决事务都要独立收到确认。
    for (auto q = p->second.begin(); q != p->second.end(); ++q) {
      dout(10) << "try_to_expire " << get_mdstable_name(p->first) << " transaction " << *q 
	       << " pending commit (not yet acked), waiting" << dendl;
      // 已经确认的事务应已从集合移除。
      ceph_assert(!client->has_committed(*q));
      // 等待确认入账，避免丢弃重发提交所需的事务号。
      client->wait_for_ack(*q, gather_bld.new_sub());
    }
  }
  
  // table servers
  // 逐表核对本段要求的服务端版本。
  for (map<int, version_t>::iterator p = tablev.begin();
       p != tablev.end();
       ++p) {
    MDSTableServer *server = mds->get_table_server(p->first);
    ceph_assert(server);
    // 已持久化的版本覆盖本段时无需重复保存。
    if (p->second > server->get_committed_version()) {
      dout(10) << "try_to_expire waiting for " << get_mdstable_name(p->first) 
	       << " to save, need " << p->second << dendl;
      // 等表服务端保存完成后重新检查版本。
      server->save(gather_bld.new_sub());
    }
  }

  // truncating
  // 截断开始记录仍在本段时，等待对应 inode 的截断结束。
  for (set<CInode*>::iterator p = truncating_inodes.begin();
       p != truncating_inodes.end();
       ++p) {
    dout(10) << "try_to_expire waiting for truncate of " << **p << dendl;
    // 截断唤醒后由下一轮核实段内集合已更新。
    (*p)->add_waiter(CInode::WAIT_TRUNC, gather_bld.new_sub());
  }
  // purge inodes
  // 尚有待清除的 inode 号区间时保留整段。
  if (purging_inodes.size()) {
    dout(10) << "try_to_expire waiting for purge of " << purging_inodes << dendl;
    // 全部区间共用一个回调，由最后一批清除通知触发。
    set_purged_cb(gather_bld.new_sub());
  }
  
  // 无等待项时由 MDLog 调用 _expired，尚未进入关闭流程时仍会保留当前段。
  if (gather_bld.has_subs()) {
    dout(6) << "LogSegment(" << seq << "/" << offset << ").try_to_expire waiting" << dendl;
    // 刷出后仍要等汇合并重新检查，连续已过期的前缀还需到主段边界才能裁剪。
    mds->mdlog->flush();
  } else {
    ceph_assert(g_conf()->mds_kill_journal_expire_at != 5);
    dout(6) << "LogSegment(" << seq << "/" << offset << ").try_to_expire success" << dendl;
  }
}

// 按已完成的 inode 号区间注销清除任务。
void LogSegment::purge_inodes_finish(interval_set<inodeno_t>& inos){
  // 一次通知可能只覆盖本段的一部分。
  purging_inodes.subtract(inos);
  // 只有已登记等待且剩余区间为空时才解除段阻塞。
  if (NULL != purged_cb &&
      purging_inodes.empty())
    purged_cb->complete(0);
}

// -----------------------
// EMetaBlob

// 从目标分片沿投影父链向上收集重放时需要的祖先。
void EMetaBlob::add_dir_context(CDir *dir, int mode)
{
  MDSRank *mds = dir->mdcache->mds;

  // 必须写入的父项按祖先在前排列，便于重放逐层建树。
  list<CDentry*> parents;

  // it may be okay not to include the maybe items, if
  //  - we journaled the maybe child inode in this segment
  //  - that subtree turns out to be unambiguously auth
  // 暂存可能由此前日志覆盖的路径，等确认权威边界再决定取舍。
  list<CDentry*> maybe;
  // 初始不能省略祖先，遇到已记录的 inode 才改变策略。
  bool maybenot = false;

  // 每轮上移一个父分片，直到已有上下文或抵达边界。
  while (true) {
    // already have this dir?  (we must always add in order)
    // 已有分片必须保持原来的写入顺序，无需继续向上补链。
    if (lump_map.count(dir->dirfrag())) {
      dout(20) << "EMetaBlob::add_dir_context(" << dir << ") have lump " << dir->dirfrag() << dendl;
      break;
    }

    // stop at root/stray
    CInode *diri = dir->get_inode();
    // 使用投影父项，才能反映本次事务尚未应用的目录移动。
    CDentry *parent = diri->get_projected_parent_dn();

    // 仅按权威子树截断的模式允许依据权威和日志历史省略路径。
    if (mode == TO_AUTH_SUBTREE_ROOT) {
      // subtree root?
      // 子树根可能只是迁移期间的临时边界。
      if (dir->is_subtree_root()) {
	// match logic in MDCache::create_subtree_map()
	// 先判断本端是否为该子树的首要权威。
	if (dir->get_dir_auth().first == mds->get_nodeid()) {
	  // 没有父项时用未定义权威表示树顶。
	  mds_authority_t parent_auth = parent ? parent->authority() : CDIR_AUTH_UNDEF;
	  // 父子同属本端时需检查为何仍有独立边界。
	  if (parent_auth.first == dir->get_dir_auth().first) {
	    // 排除权威未决、导出边界和辅助子树后，同权威边界违反缓存约束。
	    if (parent_auth.second == CDIR_AUTH_UNKNOWN &&
		!dir->is_ambiguous_dir_auth() &&
		!dir->state_test(CDir::STATE_EXPORTBOUND) &&
		!dir->state_test(CDir::STATE_AUXSUBTREE) &&
		!diri->state_test(CInode::STATE_AMBIGUOUSAUTH)) {
	      dout(0) << "EMetaBlob::add_dir_context unexpected subtree " << *dir << dendl;
	      ceph_abort();
	    }
	    dout(20) << "EMetaBlob::add_dir_context(" << dir << ") ambiguous or transient subtree " << dendl;
	  } else {
	    // it's an auth subtree, we don't need maybe (if any), and we're done.
	    dout(20) << "EMetaBlob::add_dir_context(" << dir << ") reached unambig auth subtree, don't need " << maybe
		     << " at " << *dir << dendl;
	    // 已到本端与外部权威的分界，可丢弃此前暂存的祖先。
	    maybe.clear();
	    break;
	  }
	} else {
	  dout(20) << "EMetaBlob::add_dir_context(" << dir << ") reached ambig or !auth subtree, need " << maybe
		   << " at " << *dir << dendl;
	  // we need the maybe list after all!
	  // 跨入非本端子树时恢复暂存路径，不能依赖本地旧记录补齐。
	  parents.splice(parents.begin(), maybe);
	  // 后续父项重新按必需项收集。
	  maybenot = false;
	}
      }

      // was the inode journaled in this blob?
      // 当前元数据块已包含该 inode 时无需重复补父链。
      if (touched.contains(diri)) {
	dout(20) << "EMetaBlob::add_dir_context(" << dir << ") already have diri this blob " << *diri << dendl;
	break;
      }

      // have we journaled this inode since the last subtree map?
      // 以最近一次主段起点作为重放可依赖的历史界限。
      auto last_major_segment_seq = mds->mdlog->get_last_major_segment_seq();
      // 此后已记过的 inode 允许暂缓记录其祖先，仍要继续核实边界。
      if (!maybenot && diri->last_journaled >= last_major_segment_seq) {
	dout(20) << "EMetaBlob::add_dir_context(" << dir << ") already have diri in this segment (" 
		 << diri->last_journaled << " >= " << last_major_segment_seq << "), setting maybenot flag "
		 << *diri << dendl;
	maybenot = true;
      }
    }

    // 没有投影父项就无法再上溯。
    if (!parent)
      break;

    // 按能否省略分开头插，保持父项先于子项。
    if (maybenot) {
      dout(25) << "EMetaBlob::add_dir_context(" << dir << ")      maybe " << *parent << dendl;
      maybe.push_front(parent);
    } else {
      dout(25) << "EMetaBlob::add_dir_context(" << dir << ") definitely " << *parent << dendl;
      parents.push_front(parent);
    }
    
    // 进入父项所在分片，继续向上查找。
    dir = parent->get_dir();
  }
  
  // 未明确获准丢弃的暂存项都要补回路径前端。
  parents.splice(parents.begin(), maybe);

  dout(20) << "EMetaBlob::add_dir_context final: " << parents << dendl;
  // 从最高层祖先向目标补入主目录项。
  for (const auto& dentry : parents) {
    // 只有主链接能提供重建祖先所需的 inode 内容。
    ceph_assert(dentry->get_projected_linkage()->is_primary());
    // 仅作为上下文加入，不把祖先目录项标脏。
    add_dentry(dentry, false);
  }
}

// 把事件依赖的持久表版本登记到所属段，供过期时核对。
void EMetaBlob::update_segment(LogSegmentRef const &ls)
{
  // dirty inode mtimes
  // -> handled directly by Server.cc, replay()

  // alloc table update?
  // 零表示本次没有分配表版本更新，保留段内既有要求。
  if (inotablev)
    ls->inotablev = inotablev;
  // 会话表独立推进，不能用分配表版本代替。
  if (sessionmapv)
    ls->sessionmapv = sessionmapv;

  // truncated inodes
  // -> handled directly by Server.cc

  // client requests
  //  note the newest request per client
  //if (!client_reqs.empty())
    //    ls->last_client_tid[client_reqs.rbegin()->client] = client_reqs.rbegin()->tid);
}

// EMetaBlob::fullbit

// 主链接记录同时保存目录项的快照范围和完整 inode 副本。
void EMetaBlob::fullbit::encode(bufferlist& bl, uint64_t features) const {
  // 以第九版布局写出，最低兼容版本为五。
  ENCODE_START(9, 5, bl);
  // 名称、起止快照号和目录项版本共同确定要恢复的链接。
  encode(dn, bl);
  encode(dnfirst, bl);
  encode(dnlast, bl);
  encode(dnv, bl);
  // 按集群特性编码 inode，随后写扩展属性映射。
  encode(*inode, bl, features);
  // 没有扩展属性时仍写零个元素，保持后续字段对齐。
  if (xattrs)
    encode(*xattrs, bl);
  else
    encode((__u32)0, bl);

  // 只有符号链接附带目标路径。
  if (inode->is_symlink())
    encode(symlink, bl);
  // 目录的分片树和快照域紧随 inode 附属数据。
  if (inode->is_dir()) {
    encode(dirfragtree, bl);
    encode(snapbl, bl);
  }
  // 状态位决定重放时哪些内容需要重新写回。
  encode(state, bl);
  // 用存在标志区分是否还需读取历史 inode 映射。
  if (!old_inodes || old_inodes->empty()) {
    encode(false, bl);
  } else {
    encode(true, bl);
    // 历史版本与当前 inode 使用同一组编码特性。
    encode(*old_inodes, bl, features);
  }
  // 非目录的快照域位于历史版本之后，与目录布局不同。
  if (!inode->is_dir())
    encode(snapbl, bl);
  // 最早快照号之后追加备用名称。
  encode(oldest_snap, bl);
  encode(alternate_name, bl);
  ENCODE_FINISH(bl);
}

// 按 inode 类型和记录版本恢复主链接，顺序必须匹配写端。
void EMetaBlob::fullbit::decode(bufferlist::const_iterator &bl) {
  DECODE_START(9, bl);
  // 先恢复目录项身份和有效快照区间。
  decode(dn, bl);
  decode(dnfirst, bl);
  decode(dnlast, bl);
  decode(dnv, bl);
  {
    // 在独立对象上完成解码，再移交给记录持有。
    auto _inode = CInode::allocate_inode();
    decode(*_inode, bl);
    inode = std::move(_inode);
  }
  {
    CInode::mempool_xattr_map tmp;
    // 扩展属性独立保存，避免长期引用整块日志缓冲。
    decode_noshare(tmp, bl);
    // 空映射沿用未分配状态。
    if (!tmp.empty())
      xattrs = CInode::allocate_xattr_map(std::move(tmp));
  }
  // 由已解出的文件类型决定是否消费链接目标。
  if (inode->is_symlink())
    decode(symlink, bl);
  // 目录在状态位之前读取分片树和快照域。
  if (inode->is_dir()) {
    decode(dirfragtree, bl);
    decode(snapbl, bl);
  }
  decode(state, bl);
  bool old_inodes_present;
  // 历史版本存在标志决定是否分配并读取旧 inode 表。
  decode(old_inodes_present, bl);
  if (old_inodes_present) {
    auto _old_inodes = CInode::allocate_old_inode_map();
    decode(*_old_inodes, bl);
    old_inodes = std::move(_old_inodes);
  }
  // 非目录从尾部恢复快照域。
  if (!inode->is_dir()) {
    decode(snapbl, bl);
  }
  decode(oldest_snap, bl);
  // 第九版才有备用名称，旧记录不能多读该字段。
  if (struct_v >= 9) {
    decode(alternate_name, bl);
  }
  DECODE_FINISH(bl);
}

void EMetaBlob::fullbit::dump(Formatter *f) const
{
  f->dump_string("dentry", dn);
  f->dump_stream("snapid.first") << dnfirst;
  f->dump_stream("snapid.last") << dnlast;
  f->dump_int("dentry version", dnv);
  f->open_object_section("inode");
  inode->dump(f);
  f->close_section(); // inode
  f->open_object_section("xattrs");
  if (xattrs) {
    for (const auto &p : *xattrs) {
      std::string s(p.second.c_str(), p.second.length());
      f->dump_string(p.first.c_str(), s);
    }
  }
  f->close_section(); // xattrs
  if (inode->is_symlink()) {
    f->dump_string("symlink", symlink);
  }
  if (inode->is_dir()) {
    f->dump_stream("frag tree") << dirfragtree;
    f->dump_string("has_snapbl", snapbl.length() ? "true" : "false");
    if (inode->has_layout()) {
      f->open_object_section("file layout policy");
      // FIXME
      f->dump_string("layout", "the layout exists");
      f->close_section(); // file layout policy
    }
  }
  f->dump_string("state", state_string());
  if (old_inodes && !old_inodes->empty()) {
    f->open_array_section("old inodes");
    for (const auto &p : *old_inodes) {
      f->open_object_section("inode");
      f->dump_int("snapid", p.first);
      p.second.dump(f);
      f->close_section(); // inode
    }
    f->close_section(); // old inodes
  }
  f->dump_string("alternate_name", alternate_name);
}

std::list<EMetaBlob::fullbit> EMetaBlob::fullbit::generate_test_instances()
{
  std::list<EMetaBlob::fullbit> ls;
  auto _inode = CInode::allocate_inode();
  fragtree_t fragtree;
  auto _xattrs = CInode::allocate_xattr_map();
  bufferlist empty_snapbl;
  ls.emplace_back("/testdn", "", 0, 0, 0,
		  _inode, fragtree, _xattrs, "", 0, empty_snapbl,
		  false, nullptr);
  return ls;
}

// 将完整记录移入缓存 inode，修正分片布局和快照可见范围。
void EMetaBlob::fullbit::update_inode(MDSRank *mds, CInode *in)
{
  // 用日志中的属性整体替换旧值，空扩展属性也会清掉旧映射。
  in->reset_inode(std::move(inode));
  in->reset_xattrs(std::move(xattrs));
  // 只有目录需要恢复导出策略和分片树。
  if (in->is_dir()) {
    // 记录带随机临时固定标志时恢复对应状态。
    if (is_export_ephemeral_random()) {
      dout(15) << "random ephemeral pin on " << *in << dendl;
      in->set_ephemeral_pin(false, true);
    }
    // 根据恢复后的目录属性重新评估导出位置。
    in->maybe_export_pin();
    // 树形没有变化时沿用现有分片，避免无谓调整。
    if (!(in->dirfragtree == dirfragtree)) {
      dout(10) << "EMetaBlob::fullbit::update_inode dft " << in->dirfragtree << " -> "
	       << dirfragtree << " on " << *in << dendl;
      // 先替换分片树，再强制已打开分片与新叶节点对齐。
      in->dirfragtree = std::move(dirfragtree);
      in->force_dirfrags();
      // 权威未定义且仍有打开分片时，检查能否回收多余缓存。
      if (in->get_num_dirfrags() && in->authority() == CDIR_AUTH_UNDEF) {
	// 取出嵌套分片集合，逐个检查关闭条件。
	auto&& ls = in->get_nested_dirfrags();
	for (const auto& dir : ls) {
	  // 空分片还需通过非权威裁剪检查，避免丢掉仍被引用的边界。
	  if (dir->get_num_any() == 0 &&
	      mds->mdcache->can_trim_non_auth_dirfrag(dir)) {
	    dout(10) << " closing empty non-auth dirfrag " << *dir << dendl;
	    // 按分片编号关闭已确认可回收的缓存。
	    in->close_dirfrag(dir->get_frag());
	  }
	}
      }
    }
  } else if (in->is_symlink()) {
    // 符号链接直接恢复目标字符串。
    in->symlink = symlink;
  }
  // 替换旧版本映射，避免继续暴露已从记录消失的历史版本。
  in->reset_old_inodes(std::move(old_inodes));
  // 有历史版本时，当前版本不能与最后一个历史区间重叠。
  if (in->is_any_old_inodes()) {
    // 最大历史结束快照号的下一号是当前起点的下界。
    snapid_t min_first = in->get_old_inodes()->rbegin()->first + 1;
    // 只向后收紧起点，不扩大可见区间。
    if (min_first > in->first)
      in->first = min_first;
  }

  /*
   * we can do this before linking hte inode bc the split_at would
   * be a no-op.. we have no children (namely open snaprealms) to
   * divy up
   */
  // 先恢复最早快照号，再解码快照域。
  in->oldest_snap = oldest_snap;
  in->decode_snap_blob(snapbl);

  /*
   * In case there was anything malformed in the journal that we are
   * replaying, do sanity checks on the inodes we're replaying and
   * go damaged instead of letting any trash into a live cache
   */
  // 普通文件需要可用的数据布局才能进入后续服务阶段。
  if (in->is_file()) {
    // Files must have valid layouts with a pool set
    // 未指定数据池或布局参数非法都视为日志损坏。
    if (in->get_inode()->layout.pool_id == -1 ||
	!in->get_inode()->layout.is_valid()) {
      dout(0) << "EMetaBlob.replay invalid layout on ino " << *in
              << ": " << in->get_inode()->layout << dendl;
      CachedStackStringStream css;
      *css << "Invalid layout for inode " << in->ino() << " in journal";
      mds->clog->error() << css->strv();
      // 通知秩进入损坏处理路径，禁止带着非法布局继续重放。
      mds->damaged();
      ceph_abort();  // Should be unreachable because damaged() calls respawn()
    }
  }
}

// EMetaBlob::remotebit

// 远程链接只保存目标编号和类型，不携带目标 inode 副本。
void EMetaBlob::remotebit::encode(bufferlist& bl) const
{
  ENCODE_START(3, 2, bl);
  // 名称后按固定顺序写快照范围、版本、目标和脏标志。
  encode(dn, bl);
  encode(std::tuple{
    dnfirst,
      dnlast,
      dnv,
      ino,
      d_type,
      dirty,
  }, bl, 0);
  // 备用名称追加在旧格式末尾。
  encode(alternate_name, bl);
  ENCODE_FINISH(bl);
}

// 读取远程链接并兼容旧版的长度头。
void EMetaBlob::remotebit::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  decode(dn, bl);
  // 以快照范围和版本定位链接，再读取目标及写回标志。
  decode(dnfirst, bl);
  decode(dnlast, bl);
  decode(dnv, bl);
  decode(ino, bl);
  decode(d_type, bl);
  decode(dirty, bl);
  // 第三版之前没有备用名称。
  if (struct_v >= 3)
    decode(alternate_name, bl);
  DECODE_FINISH(bl);
}

void EMetaBlob::remotebit::dump(Formatter *f) const
{
  f->dump_string("dentry", dn);
  f->dump_int("snapid.first", dnfirst);
  f->dump_int("snapid.last", dnlast);
  f->dump_int("dentry version", dnv);
  f->dump_int("inodeno", ino);
  uint32_t type = DTTOIF(d_type) & S_IFMT; // convert to type entries
  string type_string;
  switch(type) {
  case S_IFREG:
    type_string = "file"; break;
  case S_IFLNK:
    type_string = "symlink"; break;
  case S_IFDIR:
    type_string = "directory"; break;
  case S_IFIFO:
    type_string = "fifo"; break;
  case S_IFCHR:
    type_string = "chr"; break;
  case S_IFBLK:
    type_string = "blk"; break;
  case S_IFSOCK:
    type_string = "sock"; break;
  default:
    assert (0 == "unknown d_type!");
  }
  f->dump_string("d_type", type_string);
  f->dump_string("dirty", dirty ? "true" : "false");
  f->dump_string("alternate_name", alternate_name);
}

std::list<EMetaBlob::remotebit> EMetaBlob::remotebit::generate_test_instances()
{
  std::list<EMetaBlob::remotebit> ls;
  auto remote = remotebit("/test/dn", "", 0, 10, 15, 1, IFTODT(S_IFREG), false);
  ls.push_back(std::move(remote));
  remote = remotebit("/test/dn2", "foo", 0, 10, 15, 1, IFTODT(S_IFREG), false);
  ls.push_back(remote);
  return ls;
}

// EMetaBlob::nullbit

// 空目录项保留名称和版本范围，用于重放删除后的状态。
void EMetaBlob::nullbit::encode(bufferlist& bl) const
{
  ENCODE_START(2, 2, bl);
  encode(dn, bl);
  // 没有目标字段，结束快照号和目录项版本之后直接写脏标志。
  encode(std::tuple{
    dnfirst,
    dnlast,
    dnv,
    dirty,
  }, bl, 0);
  ENCODE_FINISH(bl);
}

// 恢复空项的快照边界和是否需要持久化删除。
void EMetaBlob::nullbit::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  // 按名称和结束快照号匹配旧链接时仍需保留起始快照号。
  decode(dn, bl);
  decode(dnfirst, bl);
  decode(dnlast, bl);
  decode(dnv, bl);
  decode(dirty, bl);
  DECODE_FINISH(bl);
}

void EMetaBlob::nullbit::dump(Formatter *f) const
{
  f->dump_string("dentry", dn);
  f->dump_int("snapid.first", dnfirst);
  f->dump_int("snapid.last", dnlast);
  f->dump_int("dentry version", dnv);
  f->dump_string("dirty", dirty ? "true" : "false");
}

auto EMetaBlob::nullbit::generate_test_instances() -> std::list<nullbit>
{
  std::list<nullbit> ls;
  nullbit sample("/test/dentry", 0, 10, 15, false);
  nullbit sample2("/test/dirty", 10, 20, 25, true);
  ls.push_back(std::move(sample));
  ls.push_back(std::move(sample2));
  return ls;
}

// EMetaBlob::dirlump

// 将一个目录分片的头部和三类目录项分别封装。
void EMetaBlob::dirlump::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(2, 2, bl);
  // 分片元数据之后写状态和各类项数，供延迟解码划分边界。
  encode(*fnode, bl);
  encode(std::tuple{
    state,
    nfull,
    nremote,
    nnull,
  }, bl, 0);
  // 按特性打包主链接、远程链接和空项，再写入整体缓冲。
  _encode_bits(features);
  encode(dnbl, bl);
  ENCODE_FINISH(bl);
}

// 先解出分片头，目录项内容留到实际遍历时展开。
void EMetaBlob::dirlump::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl)
  {
    // 单独分配分片元数据，重放时可直接移入目录缓存。
    auto _fnode = CDir::allocate_fnode();
    decode(*_fnode, bl);
    fnode = std::move(_fnode);
  }
  // 三个计数分别限定完整项、远程项和空项的读取次数。
  decode(state, bl);
  decode(nfull, bl);
  decode(nremote, bl);
  decode(nnull, bl);
  // 保存原始目录项缓冲并标为尚未展开。
  decode(dnbl, bl);
  dn_decoded = false;      // don't decode bits unless we need them.
  DECODE_FINISH(bl);
}

void EMetaBlob::dirlump::dump(Formatter *f) const
{
  if (!dn_decoded) {
    dirlump *me = const_cast<dirlump*>(this);
    me->_decode_bits();
  }
  f->open_object_section("fnode");
  fnode->dump(f);
  f->close_section(); // fnode
  f->dump_string("state", state_string());
  f->dump_int("nfull", nfull);
  f->dump_int("nremote", nremote);
  f->dump_int("nnull", nnull);

  f->open_array_section("full bits");
  for (const auto& iter : dfull) {
    f->open_object_section("fullbit");
    iter.dump(f);
    f->close_section(); // fullbit
  }
  f->close_section(); // full bits
  f->open_array_section("remote bits");
  for (const auto& iter : dremote) {
    f->open_object_section("remotebit");
    iter.dump(f);
    f->close_section(); // remotebit
  }
  f->close_section(); // remote bits
  f->open_array_section("null bits");
  for (const auto& iter : dnull) {
    f->open_object_section("null bit");
    iter.dump(f);
    f->close_section(); // null bit
  }
  f->close_section(); // null bits
}

auto EMetaBlob::dirlump::generate_test_instances() -> std::list<dirlump>
{
  std::list<dirlump> ls;
  ls.emplace_back();
  dirlump& dl = ls.back();
  dl.fnode = CDir::allocate_fnode();
  return ls;
}

/**
 * EMetaBlob proper
 */
// 同一元数据块按固定布局保存目录变更及其关联的恢复信息。
void EMetaBlob::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(8, 5, bl);
  // 单列分片遍历顺序，避免映射的键排序打乱父子依赖。
  encode(lump_order, bl);
  encode(lump_map, bl, features);
  // 无需依附父项的根记录在重放时先应用。
  encode(roots, bl, features);
  // 保存各表已达成协议的事务号，供客户端恢复待确认状态。
  encode(table_tids, bl);
  // 区分打开、直接分配和消耗会话预分配的 inode 号。
  encode(std::tuple{
    opened_ino,
    allocated_ino,
    used_preallocated_ino,
  }, bl, 0);
  // 新预分配区间随客户端身份写入，后续两个版本分别对应分配表和会话表。
  encode(preallocated_inos, bl);
  encode(client_name, bl);
  encode(std::tuple{
    inotablev,
    sessionmapv,
  }, bl, 0);
  // 截断开始按 inode 记录，结束还需指回开始所在段。
  encode(truncate_start, bl);
  encode(truncate_finish, bl);
  // 销毁列表和请求去重记录用于恢复打开文件表与会话状态。
  encode(destroyed_inodes, bl);
  encode(client_reqs, bl);
  // 改名额外记录目录及需要恢复的分片边界。
  encode(renamed_dirino, bl);
  encode(renamed_dir_frags, bl);
  {
    // make MDSRank use v6 format happy
    // 保留第六版读端预期的整数和布尔占位，不能直接省去。
    int64_t i = -1;
    bool b = false;
    encode(std::tuple{
      i,
      b,
    }, bl, 0);
  }
  // 第八版在尾部增加客户端刷回去重信息。
  encode(client_flushes, bl);
  ENCODE_FINISH(bl);
}
// 按版本还原元数据块，将早期记录转换成当前重放所用结构。
void EMetaBlob::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(8, 5, 5, bl);
  // 同时恢复遍历顺序和按分片查找的内容。
  decode(lump_order, bl);
  decode(lump_map, bl);
  // 第四版起直接存储多个根记录。
  if (struct_v >= 4) {
    decode(roots, bl);
  } else {
    bufferlist rootbl;
    // 更早格式只有一段可空的根缓冲。
    decode(rootbl, bl);
    // 非空时从缓冲起点构造唯一根记录。
    if (rootbl.length()) {
      auto p = rootbl.cbegin();
      roots.emplace_back(p);
    }
  }
  // 表事务之后依次取回打开和分配信息。
  decode(table_tids, bl);
  decode(opened_ino, bl);
  decode(allocated_ino, bl);
  decode(used_preallocated_ino, bl);
  decode(preallocated_inos, bl);
  // 客户端身份确定预分配归属，版本用于跳过已持久化的变更。
  decode(client_name, bl);
  decode(inotablev, bl);
  decode(sessionmapv, bl);
  // 恢复跨段截断配对和已销毁编号。
  decode(truncate_start, bl);
  decode(truncate_finish, bl);
  decode(destroyed_inodes, bl);
  // 第二版起每笔请求还带有可裁剪的事务边界。
  if (struct_v >= 2) {
    decode(client_reqs, bl);
  } else {
    list<metareqid_t> r;
    decode(r, bl);
    // 旧格式逐笔补零，表示没有可用的裁剪提示。
    while (!r.empty()) {
	client_reqs.push_back(pair<metareqid_t,uint64_t>(r.front(), 0));
	r.pop_front();
    }
  }
  // 第三版起才能从记录中恢复改名目录和导入边界。
  if (struct_v >= 3) {
    decode(renamed_dirino, bl);
    decode(renamed_dir_frags, bl);
  }
  // 第六版起需消费兼容占位，避免错读后续字段。
  if (struct_v >= 6) {
    // ignore
    int64_t i;
    bool b;
    decode(i, bl);
    decode(b, bl);
  }
  // 第八版起才有独立的刷回记录。
  if (struct_v >= 8) {
    decode(client_flushes, bl);
  }
  DECODE_FINISH(bl);
}


/**
 * Get all inodes touched by this metablob.  Includes the 'bits' within
 * dirlumps, and the inodes of the dirs themselves.
 */
void EMetaBlob::get_inodes(
    std::set<inodeno_t> &inodes) const
{
  // For all dirlumps in this metablob
  for (std::map<dirfrag_t, dirlump>::const_iterator i = lump_map.begin(); i != lump_map.end(); ++i) {
    // Record inode of dirlump
    inodeno_t const dir_ino = i->first.ino;
    inodes.insert(dir_ino);

    // Decode dirlump bits
    dirlump const &dl = i->second;
    dl._decode_bits();

    // Record inodes of fullbits
    for (const auto& iter : dl.get_dfull()) {
      inodes.insert(iter.inode->ino);
    }

    // Record inodes of remotebits
    for (const auto& iter : dl.get_dremote()) {
      inodes.insert(iter.ino);
    }
  }
}


/**
 * Get a map of dirfrag to set of dentries in that dirfrag which are
 * touched in this operation.
 */
void EMetaBlob::get_dentries(std::map<dirfrag_t, std::set<std::string> > &dentries) const
{
  for (std::map<dirfrag_t, dirlump>::const_iterator i = lump_map.begin(); i != lump_map.end(); ++i) {
    dirlump const &dl = i->second;
    dirfrag_t const &df = i->first;

    // Get all bits
    dl._decode_bits();

    // For all bits, store dentry
    for (const auto& iter : dl.get_dfull()) {
      dentries[df].insert(iter.dn);
    }
    for (const auto& iter : dl.get_dremote()) {
      dentries[df].insert(iter.dn);
    }
    for (const auto& iter : dl.get_dnull()) {
      dentries[df].insert(iter.dn);
    }
  }
}



/**
 * Calculate all paths that we can infer are touched by this metablob.  Only uses
 * information local to this metablob so it may only be the path within the
 * subtree.
 */
void EMetaBlob::get_paths(
    std::vector<std::string> &paths) const
{
  // Each dentry has a 'location' which is a 2-tuple of parent inode and dentry name
  typedef std::pair<inodeno_t, std::string> Location;

  // Whenever we see a dentry within a dirlump, we remember it as a child of
  // the dirlump's inode
  std::map<inodeno_t, std::vector<std::string> > children;

  // Whenever we see a location for an inode, remember it: this allows us to
  // build a path given an inode
  std::map<inodeno_t, Location> ino_locations;

  // Special case: operations on root inode populate roots but not dirlumps
  if (lump_map.empty() && !roots.empty()) {
    paths.push_back("/");
    return;
  }

  // First pass
  // ==========
  // Build a tiny local metadata cache for the path structure in this metablob
  for (std::map<dirfrag_t, dirlump>::const_iterator i = lump_map.begin(); i != lump_map.end(); ++i) {
    inodeno_t const dir_ino = i->first.ino;
    dirlump const &dl = i->second;
    dl._decode_bits();

    for (const auto& iter : dl.get_dfull()) {
      std::string_view dentry = iter.dn;
      children[dir_ino].emplace_back(dentry);
      ino_locations[iter.inode->ino] = Location(dir_ino, dentry);
    }

    for (const auto& iter : dl.get_dremote()) {
      std::string_view dentry = iter.dn;
      children[dir_ino].emplace_back(dentry);
    }

    for (const auto& iter : dl.get_dnull()) {
      std::string_view dentry = iter.dn;
      children[dir_ino].emplace_back(dentry);
    }
  }

  std::vector<Location> leaf_locations;

  // Second pass
  // ===========
  // Output paths for all childless nodes in the metablob
  for (std::map<dirfrag_t, dirlump>::const_iterator i = lump_map.begin(); i != lump_map.end(); ++i) {
    inodeno_t const dir_ino = i->first.ino;
    dirlump const &dl = i->second;
    dl._decode_bits();

    for (const auto& iter : dl.get_dfull()) {
      std::string_view dentry = iter.dn;
      if (children.find(iter.inode->ino) == children.end()) {
        leaf_locations.push_back(Location(dir_ino, dentry));
      }
    }

    for (const auto& iter : dl.get_dremote()) {
      std::string_view dentry = iter.dn;
      leaf_locations.push_back(Location(dir_ino, dentry));
    }

    for (const auto& iter : dl.get_dnull()) {
      std::string_view dentry = iter.dn;
      leaf_locations.push_back(Location(dir_ino, dentry));
    }
  }

  // For all the leaf locations identified, generate paths
  for (std::vector<Location>::iterator i = leaf_locations.begin(); i != leaf_locations.end(); ++i) {
    Location const &loc = *i;
    std::string path = loc.second;
    inodeno_t ino = loc.first;
    std::map<inodeno_t, Location>::iterator iter = ino_locations.find(ino);
    while(iter != ino_locations.end()) {
      Location const &loc = iter->second;
      if (!path.empty()) {
        path = loc.second + "/" + path;
      } else {
        path = loc.second + path;
      }
      iter = ino_locations.find(loc.first);
    }

    paths.push_back(path);
  }
}


void EMetaBlob::dump(Formatter *f) const
{
  f->open_array_section("lumps");
  for (const auto& d : lump_order) {
    f->open_object_section("lump");
    f->open_object_section("dirfrag");
    f->dump_stream("dirfrag") << d;
    f->close_section(); // dirfrag
    f->open_object_section("dirlump");
    lump_map.at(d).dump(f);
    f->close_section(); // dirlump
    f->close_section(); // lump
  }
  f->close_section(); // lumps
  
  f->open_array_section("roots");
  for (const auto& iter : roots) {
    f->open_object_section("root");
    iter.dump(f);
    f->close_section(); // root
  }
  f->close_section(); // roots

  f->open_array_section("tableclient tranactions");
  for (const auto& p : table_tids) {
    f->open_object_section("transaction");
    f->dump_int("tid", p.first);
    f->dump_int("version", p.second);
    f->close_section(); // transaction
  }
  f->close_section(); // tableclient transactions
  
  f->dump_int("renamed directory inodeno", renamed_dirino);
  
  f->open_array_section("renamed directory fragments");
  for (const auto& p : renamed_dir_frags) {
    f->dump_int("frag", p);
  }
  f->close_section(); // renamed directory fragments

  f->dump_int("inotable version", inotablev);
  f->dump_int("SessionMap version", sessionmapv);
  f->dump_int("allocated ino", allocated_ino);
  
  f->dump_stream("preallocated inos") << preallocated_inos;
  f->dump_int("used preallocated ino", used_preallocated_ino);

  f->open_object_section("client name");
  client_name.dump(f);
  f->close_section(); // client name

  f->open_array_section("inodes starting a truncate");
  for(const auto& ino : truncate_start) {
    f->dump_int("inodeno", ino);
  }
  f->close_section(); // truncate inodes
  f->open_array_section("inodes finishing a truncated");
  for(const auto& p : truncate_finish) {
    f->open_object_section("inode+segment");
    f->dump_int("inodeno", p.first);
    f->dump_int("truncate starting segment", p.second);
    f->close_section(); // truncated inode
  }
  f->close_section(); // truncate finish inodes

  f->open_array_section("destroyed inodes");
  for(vector<inodeno_t>::const_iterator i = destroyed_inodes.begin();
      i != destroyed_inodes.end(); ++i) {
    f->dump_int("inodeno", *i);
  }
  f->close_section(); // destroyed inodes

  f->open_array_section("client requests");
  for(const auto& p : client_reqs) {
    f->open_object_section("Client request");
    f->dump_stream("request ID") << p.first;
    f->dump_int("oldest request on client", p.second);
    f->close_section(); // request
  }
  f->close_section(); // client requests
}

std::list<EMetaBlob> EMetaBlob::generate_test_instances()
{
  std::list<EMetaBlob> ls;
  ls.emplace_back();
  return ls;
}

// 按日志顺序重建缓存关系和段内未完成工作，参与方准备阶段还要留存可回滚对象。
void EMetaBlob::replay(MDSRank *mds, LogSegmentRef const& logseg, int type, MDPeerUpdate *peerup)
{
  dout(10) << "EMetaBlob.replay " << lump_map.size() << " dirlumps by " << client_name << dendl;

  // 脏对象和跨段任务必须能挂回一个实际日志段。
  ceph_assert(logseg);

  ceph_assert(g_conf()->mds_kill_journal_replay_at != 1);

  // 先恢复独立根，再处理依赖这些根的目录项。
  for (auto& p : roots) {
    // 按编号复用已有根，避免同一 inode 重复进入缓存。
    CInode *in = mds->mdcache->get_inode(p.inode->ino);
    bool isnew = in ? false:true;
    // 缺失时先构造非权威的当前版本，后续再恢复子树权威。
    if (!in)
      in = new CInode(mds->mdcache, false, 2, CEPH_NOSNAP);
    // 用完整记录填充属性，新对象填好后才加入缓存。
    p.update_inode(mds, in);

    if (isnew)
      mds->mdcache->add_inode(in);
    // 根记录带脏标志时仍须由本段承担写回。
    if (p.is_dirty()) in->_mark_dirty(logseg);
    dout(10) << "EMetaBlob.replay " << (isnew ? " added root ":" updated root ") << *in << dendl;    
  }

  // 保存改名前的目录对象和旧父分片，供重接子树使用。
  CInode *renamed_diri = 0;
  CDir *olddir = 0;
  // 仅目录改名需要跨分片追踪原有父子关系。
  if (renamed_dirino) {
    // 在应用新链接前查找，区分原有目录与本次导入的目录。
    renamed_diri = mds->mdcache->get_inode(renamed_dirino);
    if (renamed_diri)
      dout(10) << "EMetaBlob.replay renamed inode is " << *renamed_diri << dendl;
    else
      dout(10) << "EMetaBlob.replay don't have renamed ino " << renamed_dirino << dendl;

    // 统计所有分片的空项，确认可唯一识别改名前的位置。
    int nnull = 0;
    for (const auto& lp : lump_order) {
      dirlump &lump = lump_map[lp];
      // 以记录头中的项数累加，无需提前解码目录项。
      if (lump.nnull) {
	dout(10) << "EMetaBlob.replay found null dentry in dir " << lp << dendl;
	nnull += lump.nnull;
      }
    }
    // 多个空项会使后面保存的旧父分片不唯一。
    ceph_assert(nnull <= 1);
  }

  // keep track of any inodes we unlink and don't relink elsewhere
  // 按 inode 记下断链前的父分片，暂不删除可能稍后重接的对象。
  map<CInode*, CDir*> unlinked;
  // 单独记录已重接对象，供整块应用后排除。
  set<CInode*> linked;

  // walk through my dirs (in order!)
  // 各轮共用工作计数，长时间重放时按配置间隔刷新心跳。
  int count = 0;
  // 按写入时的路径顺序处理，子分片依赖前面恢复的目录 inode。
  for (const auto& lp : lump_order) {
    dout(10) << "EMetaBlob.replay dir " << lp << dendl;
    dirlump &lump = lump_map[lp];

    // the dir 
    // 优先从已有目录树取得指定分片。
    CDir *dir = mds->mdcache->get_force_dirfrag(lp, true);
    // 分片尚未打开时先查找其所属目录。
    if (!dir) {
      // hmm.  do i have the inode?
      CInode *diri = mds->mdcache->get_inode((lp).ino);
      // 缺失的普通父目录无法靠分片头还原。
      if (!diri) {
	// 其他秩的系统目录可按保留编号补建。
	if (MDS_INO_IS_MDSDIR(lp.ino)) {
	  // 本秩系统目录应已存在，不能在此补为非权威副本。
	  ceph_assert(MDS_INO_MDSDIR(mds->get_nodeid()) != lp.ino);
	  // 按系统目录权限创建占位 inode，并撤销本端权威标志。
	  diri = mds->mdcache->create_system_inode(lp.ino, S_IFDIR|0755);
	  diri->state_clear(CInode::STATE_AUTH);
	  dout(10) << "EMetaBlob.replay created base " << *diri << dendl;
	} else {
	  dout(0) << "EMetaBlob.replay missing dir ino  " << lp.ino << dendl;
          mds->clog->error() << "failure replaying journal (EMetaBlob)";
          // 找不到普通目录说明重放上下文断裂，进入损坏处理。
          mds->damaged();
          ceph_abort();  // Should be unreachable because damaged() calls respawn()
	}
      }

      // create the dirfrag
      // 父 inode 就绪后按日志中的分片编号打开目录。
      dir = diri->get_or_open_dirfrag(mds->mdcache, lp.frag);

      // 基础目录建立独立子树，暂以未定义权威作为边界。
      if (MDS_INO_IS_BASE(lp.ino))
	mds->mdcache->adjust_subtree_auth(dir, CDIR_AUTH_UNDEF);

      dout(10) << "EMetaBlob.replay added dir " << *dir << dendl;  
    }
    // 安装分片头后同步投影版本，后续变更从恢复值继续递增。
    dir->reset_fnode(std::move(lump.fnode));
    dir->update_projected_version();

    // 正在导入的分片归本端处理，但不能沿用原缓存的完整标记。
    if (lump.is_importing()) {
      dir->state_set(CDir::STATE_AUTH);
      dir->state_clear(CDir::STATE_COMPLETE);
    }
    // 脏分片先挂回日志段，再检查尚未汇总的统计。
    if (lump.is_dirty()) {
      dir->_mark_dirty(logseg);

      // 递归统计与已入账值不同，说明祖先统计仍待传播。
      if (!(dir->get_fnode()->rstat == dir->get_fnode()->accounted_rstat)) {
	dout(10) << "EMetaBlob.replay      dirty nestinfo on " << *dir << dendl;
	// 标记嵌套统计锁已更新，并登记到段过期会推动的链表。
	mds->locker->mark_updated_scatterlock(&dir->inode->nestlock);
	logseg->dirty_dirfrag_nest.push_back(&dir->inode->item_dirty_dirfrag_nest);
      } else {
	dout(10) << "EMetaBlob.replay      clean nestinfo on " << *dir << dendl;
      }
      // 分片直接统计独立核对，不能由递归统计是否一致推断。
      if (!(dir->get_fnode()->fragstat == dir->get_fnode()->accounted_fragstat)) {
	dout(10) << "EMetaBlob.replay      dirty fragstat on " << *dir << dendl;
	// 文件锁跟踪直接统计，挂链后过期阶段会推动汇总。
	mds->locker->mark_updated_scatterlock(&dir->inode->filelock);
	logseg->dirty_dirfrag_dir.push_back(&dir->inode->item_dirty_dirfrag_dir);
      } else {
	dout(10) << "EMetaBlob.replay      clean fragstat on " << *dir << dendl;
      }
    }
    // 分片树变更独立于分片头脏标志。
    if (lump.is_dirty_dft()) {
      dout(10) << "EMetaBlob.replay      dirty dirfragtree on " << *dir << dendl;
      // 恢复本地脏位，同时让锁管理器和日志段都能找到待同步的树。
      dir->state_set(CDir::STATE_DIRTYDFT);
      mds->locker->mark_updated_scatterlock(&dir->inode->dirfragtreelock);
      logseg->dirty_dirfrag_dirfragtree.push_back(&dir->inode->item_dirty_dirfrag_dirfragtree);
    }
    // 新分片需要在过期阶段建立持久副本。
    if (lump.is_new())
      dir->mark_new(logseg);
    // 只有日志明确记录完整时才按完整分片使用。
    if (lump.is_complete())
      dir->mark_complete();
    
    dout(10) << "EMetaBlob.replay updated dir " << *dir << dendl;  

    // decode bits
    // 此时才按头部计数展开三类目录项。
    lump._decode_bits();

    // full dentry+inode pairs
    // 先恢复带完整 inode 的主链接。
    for (auto& fb : lump._get_dfull()) {
      // 同名项可跨多个快照存在，按结束快照号精确查找。
      CDentry *dn = dir->lookup_exact_snap(fb.dn, fb.dnlast);
      // 缺失时先建空占位，等 inode 就绪再接主链接。
      if (!dn) {
	dn = dir->add_null_dentry(fb.dn, fb.dnfirst, fb.dnlast);
	// 还原目录项版本，只有日志标脏才登记写回。
	dn->set_version(fb.dnv);
	if (fb.is_dirty()) dn->_mark_dirty(logseg);
	dout(10) << "EMetaBlob.replay added (full) " << *dn << dendl;
      } else {
	// 已有项也要同步版本和起点，结束快照号必须与查找键一致。
	dn->set_version(fb.dnv);
	if (fb.is_dirty()) dn->_mark_dirty(logseg);
	dout(10) << "EMetaBlob.replay for [" << fb.dnfirst << "," << fb.dnlast << "] had " << *dn << dendl;
	dn->first = fb.dnfirst;
	ceph_assert(dn->last == fb.dnlast);
      }
      // The fullbit has the alternate_name the MDS set when it used the
      // dentry again (create, link, rename) or when a client set
      // ceph.alternate_name. A nullbit has none, so a dentry that replay
      // unlinked has no alternate_name or the one of the old name.
      // 复用旧目录项时可能仍带改名前的备用名称。
      if (dn->get_alternate_name() != fb.alternate_name) {
        dout(10) << "EMetaBlob.replay updating alternate_name on " << *dn << dendl;
        dn->set_alternate_name(mempool::mds_co::string(fb.alternate_name));
      }
      // 导入中的目录项跟随分片取得权威。
      if (lump.is_importing())
	dn->mark_auth();

      // 用编号和快照定位正确版本，避免拿当前 inode 覆盖历史副本。
      CInode *in = mds->mdcache->get_inode(fb.inode->ino, fb.dnlast);
      // 缺失版本继承目录项权威和可见区间。
      if (!in) {
	in = new CInode(mds->mdcache, dn->is_auth(), fb.dnfirst, fb.dnlast);
	// 先安装完整内容，再把新版本放入缓存。
	fb.update_inode(mds, in);
	mds->mdcache->add_inode(in);
	// 目标位置已有链接时必须先腾空。
	if (!dn->get_linkage()->is_null()) {
	  // 被替换的主链接需要保留旧父位置，远程链接无需托管目标。
	  if (dn->get_linkage()->is_primary()) {
	    unlinked[dn->get_linkage()->get_inode()] = dir;
	    CachedStackStringStream css;
	    *css << "EMetaBlob.replay FIXME had dentry linked to wrong inode " << *dn
	       << " " << *dn->get_linkage()->get_inode() << " should be " << in->ino();
	    dout(0) << css->strv() << dendl;
	    mds->clog->warn() << css->strv();
	  }
	  // 解除旧指向，保留目录项以便原位重接。
	  dir->unlink_inode(dn, false);
	}
	// 若此前已登记断链，则从最终删除候选中排除。
	if (unlinked.count(in))
	  linked.insert(in);
	// 将空占位接到新建 inode。
	dir->link_primary_inode(dn, in);
	dout(10) << "EMetaBlob.replay added " << *in << dendl;
      } else {
	// 复用 inode 时先更新起点，历史版本可能进一步收紧它。
	in->first = fb.dnfirst;
	fb.update_inode(mds, in);
	// 目标尚未指向此 inode 且旧父仍在时，先解除旧主链接。
	if (dn->get_linkage()->get_inode() != in && in->get_parent_dn()) {
	  dout(10) << "EMetaBlob.replay unlinking " << *in << dendl;
	  // 断开前记录原父分片，后面调整子树还要用到。
	  unlinked[in] = in->get_parent_dir();
	  in->get_parent_dir()->unlink_inode(in->get_parent_dn());
	}
	// 已正确链接时跳过拆接，保留现有层次。
	if (dn->get_linkage()->get_inode() != in) {
	  // 目标可能是远程链接，也可能已有另一个主链接。
	  if (!dn->get_linkage()->is_null()) { // note: might be remote.  as with stray reintegration.
	    // 只有被覆盖的主链接需要加入待清理集合。
	    if (dn->get_linkage()->is_primary()) {
	      unlinked[dn->get_linkage()->get_inode()] = dir;
	      CachedStackStringStream css;
	      *css << "EMetaBlob.replay FIXME had dentry linked to wrong inode " << *dn
		 << " " << *dn->get_linkage()->get_inode() << " should be " << in->ino();
	      dout(0) << css->strv() << dendl;
	      mds->clog->warn() << css->strv();
	    }
	    // 清空目标槽位后才能安装新的主链接。
	    dir->unlink_inode(dn, false);
	  }
	  // 已从旧父移走的 inode 现在确认得到新父。
	  if (unlinked.count(in))
	    linked.insert(in);
	  // 在新位置建立唯一主链接。
	  dir->link_primary_inode(dn, in);
	  dout(10) << "EMetaBlob.replay linked " << *in << dendl;
	} else {
	  dout(10) << "EMetaBlob.replay for [" << fb.dnfirst << "," << fb.dnlast << "] had " << *in << dendl;
	}
	// 多版本 inode 可因历史区间而晚于目录项起点，不能更早。
	ceph_assert(in->first == fb.dnfirst ||
	       (in->is_multiversion() && in->first > fb.dnfirst));
      }
      // inode 内容脏与父路径脏分别登记。
      if (fb.is_dirty())
	in->_mark_dirty(logseg);
      // 把 inode 挂回本段的 dirty_parent_inodes，池变更标志决定过期时是否另写旧池。
      if (fb.is_dirty_parent())
	in->mark_dirty_parent(logseg, fb.is_dirty_pool());
      // 仍需快照刷回的版本纳入本段打开文件链表。
      if (fb.need_snapflush())
	logseg->open_files.push_back(&in->item_open_file);
      // 用主目录项权威覆盖 inode 的旧状态，迁出时也要撤销。
      if (dn->is_auth())
	in->state_set(CInode::STATE_AUTH);
      else
	in->state_clear(CInode::STATE_AUTH);
      ceph_assert(g_conf()->mds_kill_journal_replay_at != 2);

      {
        auto do_corruption = mds->get_inject_journal_corrupt_dentry_first();
        if (unlikely(do_corruption > 0.0)) {
          auto r = ceph::util::generate_random_number(0.0, 1.0);
          if (r < do_corruption) {
            dout(0) << "corrupting dn: " << *dn << dendl;
            dn->first = -10;
          }
        }
      }

      // 按累计处理项数刷新心跳，避免大分片长时间占用重放线程。
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();
    }

    // remote dentries
    // 远程项只恢复引用，不在此创建目标 inode。
    for (const auto& rb : lump.get_dremote()) {
      // 同样按名称和结束快照号定位目标槽位。
      CDentry *dn = dir->lookup_exact_snap(rb.dn, rb.dnlast);
      // 新远程项直接记录编号、类型、备用名称和可见区间。
      if (!dn) {
	dn = dir->add_remote_dentry(rb.dn, rb.ino, rb.d_type, mempool::mds_co::string(rb.alternate_name), rb.dnfirst, rb.dnlast);
	// 恢复版本，脏远程项由所属分片负责写回。
	dn->set_version(rb.dnv);
	if (rb.dirty) dn->_mark_dirty(logseg);
	dout(10) << "EMetaBlob.replay added " << *dn << dendl;
      } else {
	// 复用目录项时先解除任何原有目标。
	if (!dn->get_linkage()->is_null()) {
	  dout(10) << "EMetaBlob.replay unlinking " << *dn << dendl;
	  // 主链接被覆盖时保留 inode，等整块重放后再判断去留。
	  if (dn->get_linkage()->is_primary()) {
	    unlinked[dn->get_linkage()->get_inode()] = dir;
	    CachedStackStringStream css;
	    *css << "EMetaBlob.replay FIXME had dentry linked to wrong inode " << *dn
	       << " " << *dn->get_linkage()->get_inode() << " should be remote " << rb.ino;
	    dout(0) << css->strv() << dendl;
	  }
	  // 保留目录项本身以便重新绑定。
	  dir->unlink_inode(dn, false);
	}
        // 先同步备用名称，再按编号和类型建立远程链接。
        dn->set_alternate_name(mempool::mds_co::string(rb.alternate_name));
	dir->link_remote_inode(dn, rb.ino, rb.d_type);
	// 覆盖旧版本和起点，结束快照号应保持不变。
	dn->set_version(rb.dnv);
	if (rb.dirty) dn->_mark_dirty(logseg);
	dout(10) << "EMetaBlob.replay for [" << rb.dnfirst << "," << rb.dnlast << "] had " << *dn << dendl;
	dn->first = rb.dnfirst;
	ceph_assert(dn->last == rb.dnlast);
      }
      // 新建与复用两条路径应恢复相同的备用名称。
      ceph_assert(dn->get_alternate_name() == rb.alternate_name);
      // 导入的远程项也要切换为本端权威。
      if (lump.is_importing())
	dn->mark_auth();

      // 远程项计入同一心跳间隔。
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();
    }

    // null dentries
    // 最后应用空项，重现删除或改名留下的空位置。
    for (const auto& nb : lump.get_dnull()) {
      // 精确匹配快照，避免删除同名的其他版本。
      CDentry *dn = dir->lookup_exact_snap(nb.dn, nb.dnlast);
      // 即使此前没有目录项也要保留空项的版本信息。
      if (!dn) {
	dn = dir->add_null_dentry(nb.dn, nb.dnfirst, nb.dnlast);
	dn->set_version(nb.dnv);
	// 只有脏空项需要在分片提交时传播删除。
	if (nb.dirty) dn->_mark_dirty(logseg);
	dout(10) << "EMetaBlob.replay added (nullbit) " << *dn << dendl;
      } else {
	// 已有槽位沿用结束快照号并更新起点。
	dn->first = nb.dnfirst;
	// 仍指向对象时检查是否可以立即断链。
	if (!dn->get_linkage()->is_null()) {
	  dout(10) << "EMetaBlob.replay unlinking " << *dn << dendl;
	  CInode *in = dn->get_linkage()->get_inode();
	  // For renamed inode, We may call CInode::force_dirfrag() later.
	  // CInode::force_dirfrag() doesn't work well when inode is detached
	  // from the hierarchy.
	  // 待改名目录在强制调整分片时仍需父链，交由主链接路径移动。
	  if (!renamed_diri || renamed_diri != in) {
	    // 普通主链接先记下旧父，再解除目录项指向。
	    if (dn->get_linkage()->is_primary())
	      unlinked[in] = dir;
	    dir->unlink_inode(dn);
	  }
	}
	// 即使原来已为空也要更新版本和写回状态。
	dn->set_version(nb.dnv);
	if (nb.dirty) dn->_mark_dirty(logseg);
	dout(10) << "EMetaBlob.replay had " << *dn << dendl;
	ceph_assert(dn->last == nb.dnlast);
      }
      // 改名时唯一空项所在分片提供旧父位置。
      olddir = dir;
      // 导入期间空项也继承本端权威。
      if (lump.is_importing())
	dn->mark_auth();

      // Make null dentries the first things we trim
      dout(10) << "EMetaBlob.replay pushing to bottom of lru " << *dn << dendl;

      // 大量删除记录同样需要周期性刷新心跳。
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();
    }
  }

  ceph_assert(g_conf()->mds_kill_journal_replay_at != 3);

  // 全部目录项就位后才能依据新旧父关系调整子树。
  if (renamed_dirino) {
    // 原缓存已有该目录时必须同时看到断链与重接。
    if (renamed_diri) {
      ceph_assert(unlinked.count(renamed_diri));
      ceph_assert(linked.count(renamed_diri));
      // 用实际断链位置确定旧父，避免依赖分片遍历次序。
      olddir = unlinked[renamed_diri];
    } else {
      // we imported a diri we haven't seen before
      // 新导入的目录应已由完整记录创建。
      renamed_diri = mds->mdcache->get_inode(renamed_dirino);
      ceph_assert(renamed_diri);  // it was in the metablob
    }

    // 知道旧父时才有原子树关系可调整。
    if (olddir) {
      // 从权威已知区域移入未定义区域时，参与方需保留回滚边界。
      if (olddir->authority() != CDIR_AUTH_UNDEF &&
	  renamed_diri->authority() == CDIR_AUTH_UNDEF) {
	// 此路径必须持有准备阶段的参与方状态。
	ceph_assert(peerup); // auth to non-auth, must be peer prepare
        frag_vec_t leaves;
	// 枚举新树的全部叶分片，逐个恢复边界角色。
	renamed_diri->dirfragtree.get_leaves(leaves);
	for (const auto& leaf : leaves) {
	  CDir *dir = renamed_diri->get_dirfrag(leaf);
	  // 此时这些叶分片应已打开。
	  ceph_assert(dir);
	  // 权威未定义的分片在提交前仍要保留旧目录。
	  if (dir->get_dir_auth() == CDIR_AUTH_UNDEF)
	    // preserve subtree bound until peer commit
	    peerup->olddirs.insert(dir->inode);
	  else
	    // 其余叶分片恢复本端权威标志。
	    dir->state_set(CDir::STATE_AUTH);

          // 分片很多时在边界调整期间续报心跳。
          if (!(++count % mds->heartbeat_reset_grace()))
            mds->heartbeat_reset();
	}
      }

      // 链接已移动，按原父重新划分改名后的子树。
      mds->mdcache->adjust_subtree_after_rename(renamed_diri, olddir, false);
      
      // see if we can discard the subtree we renamed out of
      // 重新查找旧父所属子树，判断能否清理原边界。
      CDir *root = mds->mdcache->get_subtree_root(olddir);
      // 权威未定义的旧子树可能已不需要保留。
      if (root->get_dir_auth() == CDIR_AUTH_UNDEF) {
	// 参与方须等最终决定，其他情况可尝试立即裁剪。
	if (peerup) // preserve the old dir until peer commit
	  peerup->olddirs.insert(olddir->inode);
	else
	  mds->mdcache->try_trim_non_auth_subtree(root);
      }
    }

    // if we are the srci importer, we'll also have some dirfrags we have to open up...
    // 接收目录的一侧还要打开记录中列出的导入边界。
    if (renamed_diri->authority() != CDIR_AUTH_UNDEF) {
      // 逐个按分片编号查找，避免重复调整已有边界。
      for (const auto& p : renamed_dir_frags) {
	CDir *dir = renamed_diri->get_dirfrag(p);
	// 已打开的边界应已在有旧父的路径中调整。
	if (dir) {
	  // we already had the inode before, and we already adjusted this subtree accordingly.
	  dout(10) << " already had+adjusted rename import bound " << *dir << dendl;
	  ceph_assert(olddir); 
	  continue;
	}
	// 缺失边界需要显式打开，不能从新父继承本端权威。
	dir = renamed_diri->get_or_open_dirfrag(mds->mdcache, p);
	dout(10) << " creating new rename import bound " << *dir << dendl;
	// 清除权威标志并登记未定义权威的子树根。
	dir->state_clear(CDir::STATE_AUTH);
	mds->mdcache->adjust_subtree_auth(dir, CDIR_AUTH_UNDEF);

        // 每补建一批边界检查一次心跳预算。
        if (!(++count % mds->heartbeat_reset_grace()))
          mds->heartbeat_reset();
      }
    }

    // rename may overwrite an empty directory and move it into stray dir.
    // 主改名目录已处理，剩余对象中可能还有被覆盖后移入孤儿目录的目录。
    unlinked.erase(renamed_diri);
    for (map<CInode*, CDir*>::iterator p = unlinked.begin(); p != unlinked.end(); ++p) {
      // 只为已经重接的目录调整子树，未重接项留给清理阶段。
      if (!linked.count(p->first))
	continue;
      // 此处额外移动的对象必须是目录。
      ceph_assert(p->first->is_dir());
      // 按各自的原父分片修复子树归属。
      mds->mdcache->adjust_subtree_after_rename(p->first, p->second, false);

      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();
    }
  }

  // 所有链接都已处理完，才可判断哪些 inode 最终失去父项。
  if (!unlinked.empty()) {
    // 排除本次已重新挂接的对象。
    for (set<CInode*>::iterator p = linked.begin(); p != linked.end(); ++p)
      unlinked.erase(*p);
    dout(10) << " unlinked set contains " << unlinked << dendl;
    // 逐个处置仍未重接的 inode。
    for (map<CInode*, CDir*>::iterator p = unlinked.begin(); p != unlinked.end(); ++p) {
      CInode *in = p->first;
      // 参与方可能回滚，先转交给未决事务保管。
      if (peerup) { // preserve unlinked inodes until peer commit
	peerup->unlinked.insert(in);
	// 已有快照域需要同步断链后的父域关系。
	if (in->snaprealm)
	  in->snaprealm->adjust_parent();
      } else
	// 无需保留回滚状态时递归移除失去主链接的对象。
	mds->mdcache->remove_inode_recursive(in);

      // 递归清理后按累计工作量刷新心跳。
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();
    }
  }

  // table client transactions
  // 逐笔恢复元数据表客户端已经记入日志的同意结果。
  for (const auto& p : table_tids) {
    dout(10) << "EMetaBlob.replay noting " << get_mdstable_name(p.first)
	     << " transaction " << p.second << dendl;
    // 按表号选择客户端，只有存在对应实例时才登记待确认事务。
    MDSTableClient *client = mds->get_table_client(p.first);
    if (client)
      // 关联事务号与本段，使过期检查能等到提交确认。
      client->got_journaled_agree(p.second, logseg);

    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  // opened ino?
  // 非零编号表示还需恢复打开文件跟踪。
  if (opened_ino) {
    CInode *in = mds->mdcache->get_inode(opened_ino);
    // 打开记录依赖此前已恢复的 inode。
    ceph_assert(in);
    dout(10) << "EMetaBlob.replay noting opened inode " << *in << dendl;
    // 将打开项挂到重放事件所属段。
    logseg->open_files.push_back(&in->item_open_file);
  }

  bool skip_replaying_inotable = g_conf()->mds_inject_skip_replaying_inotable;

  // allocated_inos
  // 分配表版本非零才有分配状态需要核对。
  if (inotablev) {
    // 表已覆盖此记录时跳过重复分配。
    if (mds->inotable->get_version() >= inotablev ||
	unlikely(type == EVENT_UPDATE && skip_replaying_inotable)) {
      dout(10) << "EMetaBlob.replay inotable tablev " << inotablev
	       << " <= table " << mds->inotable->get_version() << dendl;
      // 即使跳过分配，仍需向缓存登记被占用的编号。
      if (allocated_ino)
        mds->mdcache->insert_taken_inos(allocated_ino);
    } else {
      dout(10) << "EMetaBlob.replay inotable v " << inotablev
	       << " - 1 == table " << mds->inotable->get_version()
	       << " allocated+used " << allocated_ino
	       << " prealloc " << preallocated_inos
	       << dendl;
      // 表落后时先重放单个直接分配的编号。
      if (allocated_ino)
	mds->inotable->replay_alloc_id(allocated_ino);
      // 再恢复批量预分配区间，两项可分别推进版本。
      if (preallocated_inos.size())
	mds->inotable->replay_alloc_ids(preallocated_inos);

      // repair inotable updates in case inotable wasn't persist in time
      // 重放后仍落后时记录不一致并强制追到日志版本。
      if (inotablev > mds->inotable->get_version()) {
        mds->clog->error() << "journal replay inotablev mismatch "
            << mds->inotable->get_version() << " -> " << inotablev
            << ", will force replay it.";
        mds->inotable->force_replay_version(inotablev);
      }

      // 超过预期版本同样违反顺序约束。
      ceph_assert(inotablev == mds->inotable->get_version());
    }
  }
  // 会话中的预分配记录使用独立版本判断。
  if (sessionmapv) {
    // 会话表已覆盖变更时不再消耗一次预分配号。
    if (mds->sessionmap.get_version() >= sessionmapv ||
	unlikely(type == EVENT_UPDATE && skip_replaying_inotable)) {
      dout(10) << "EMetaBlob.replay sessionmap v " << sessionmapv
	       << " <= table " << mds->sessionmap.get_version() << dendl;
      // 对已消耗的会话编号仍登记占用。
      if (used_preallocated_ino)
        mds->mdcache->insert_taken_inos(used_preallocated_ino);
    } else {
      dout(10) << "EMetaBlob.replay sessionmap v " << sessionmapv
	       << ", table " << mds->sessionmap.get_version()
	       << " prealloc " << preallocated_inos
	       << " used " << used_preallocated_ino
	       << dendl;
      // 按日志中的客户端身份查找预分配的拥有者。
      Session *session = mds->sessionmap.get_session(client_name);
      // 会话尚在时同时修复实际区间和会话表版本。
      if (session) {
	dout(20) << " (session prealloc " << session->info.prealloc_inos << ")" << dendl;
	// 非零表示本次使用了会话预留的编号。
	if (used_preallocated_ino) {
	  // 尚有预分配记录时核对实际取出的编号。
	  if (!session->info.prealloc_inos.empty()) {
	    inodeno_t ino = session->take_ino(used_preallocated_ino);
            dout(5) "received ino " << ino << " from the session" << dendl;
	    // 必须取到日志指定值，再从持久会话信息移除。
	    ceph_assert(ino == used_preallocated_ino);
	    session->info.prealloc_inos.erase(ino);
	  }
          // 即使集合已空也要重放这次会话版本变更。
          mds->sessionmap.replay_dirty_session(session);
	}
	// 新预分配范围同时加入可用集合和持久化集合。
	if (!preallocated_inos.empty()) {
	  session->free_prealloc_inos.insert(preallocated_inos);
	  session->info.prealloc_inos.insert(preallocated_inos);
          // 新增区间独立计入一次会话变更。
          mds->sessionmap.replay_dirty_session(session);
	}
      } else {
	dout(10) << "EMetaBlob.replay no session for " << client_name << dendl;
	// 会话已不存在时仅补齐消耗编号对应的版本步进。
	if (used_preallocated_ino)
	  mds->sessionmap.replay_advance_version();

	// 新增区间还需再推进一次，不能把两笔合并。
	if (!preallocated_inos.empty())
	  mds->sessionmap.replay_advance_version();
      }

      // repair sessionmap updates in case sessionmap wasn't persist in time
      // 补齐后仍落后则报告会话表版本缺口。
      if (sessionmapv > mds->sessionmap.get_version()) {
        mds->clog->error() << "EMetaBlob.replay sessionmapv mismatch "
            << sessionmapv << " -> " << mds->sessionmap.get_version()
            << ", will force replay it.";
        // 仅配置允许时才清空会话，随后对齐日志版本。
        if (g_conf()->mds_wipe_sessions) {
          mds->sessionmap.wipe();
        }
        // force replay sessionmap version
        mds->sessionmap.set_version(sessionmapv);
      }
      // 最终版本必须精确相等，不能静默回退超前的表。
      ceph_assert(sessionmapv == mds->sessionmap.get_version());
    }
  }

  // truncating inodes
  // 按开始记录恢复尚未配对的截断任务。
  for (const auto& ino : truncate_start) {
    CInode *in = mds->mdcache->get_inode(ino);
    // 截断依赖对应 inode 已由前面的目录记录恢复。
    ceph_assert(in);
    // 将未完成任务挂在开始段，防止过早清理。
    mds->mdcache->add_recovered_truncate(in, logseg);

    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }
  // 结束记录按 inode 号和开始段序号配对。
  for (const auto& p : truncate_finish) {
    // 查找原段，不能从结束事件所在段直接删除。
    auto&& ls = mds->mdlog->get_segment(p.second);
    // 原段已不在重放范围时无需注销。
    if (ls) {
      CInode *in = mds->mdcache->get_inode(p.first);
      ceph_assert(in);
      // 移除已完成任务，避免恢复阶段重复截断。
      mds->mdcache->remove_recovered_truncate(in, ls);
    }

    // 处理跨段配对时继续累计心跳工作量。
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  // destroyed inodes
  // 销毁记录既要更新缓存也要通知打开文件表。
  if (!destroyed_inodes.empty()) {
    // 逐个查找已销毁编号，允许缓存中已无对应对象。
    for (vector<inodeno_t>::iterator p = destroyed_inodes.begin();
	p != destroyed_inodes.end();
	++p) {
      CInode *in = mds->mdcache->get_inode(*p);
      // 对仍在缓存的对象先保存父项以核对断链结果。
      if (in) {
	dout(10) << "EMetaBlob.replay destroyed " << *p << ", dropping " << *in << dendl;
	CDentry *parent = in->get_parent_dn();
	// 从缓存移除 inode，原父项若存在应已变为空项。
	mds->mdcache->remove_inode(in);
	if (parent) {
	  dout(10) << "EMetaBlob.replay unlinked from dentry " << *parent << dendl;
	  ceph_assert(parent->get_linkage()->is_null());
	}
      } else {
	dout(10) << "EMetaBlob.replay destroyed " << *p << ", not in cache" << dendl;
      }

      // 销毁列表较长时按间隔刷新心跳。
      if (!(++count % mds->heartbeat_reset_grace()))
        mds->heartbeat_reset();
    }
    // 无论缓存是否命中，都按段序号登记全部已销毁编号。
    mds->mdcache->open_file_table.note_destroyed_inos(logseg->seq, destroyed_inodes);
  }

  // client requests
  // 按请求号恢复重试时可复用的完成结果。
  for (const auto& p : client_reqs) {
    // 只有客户端请求才有对应的会话去重表。
    if (p.first.name.is_client()) {
      dout(10) << "EMetaBlob.replay request " << p.first << " trim_to " << p.second << dendl;
      // 优先使用直接分配号，否则返回本次消耗的预分配号。
      inodeno_t created = allocated_ino ? allocated_ino : used_preallocated_ino;
      // if we allocated an inode, there should be exactly one client request id.
      // 带创建结果时只能对应一笔请求，防止编号归属不明。
      ceph_assert(created == inodeno_t() || client_reqs.size() == 1);

      // 仅为仍存在的会话补回完成记录。
      Session *session = mds->sessionmap.get_session(p.first.name);
      if (session) {
	// 先记录事务号和创建结果，再依据非零下界裁剪旧请求。
	session->add_completed_request(p.first.tid, created);
	if (p.second)
	  session->trim_completed_requests(p.second);
      }
    }

    // 每笔请求都计入心跳预算，即使对应会话已消失。
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  // client flushes
  // 刷回事务有独立的完成集合，不能与普通请求混用。
  for (const auto& p : client_flushes) {
    // 排除不属于客户端会话的身份。
    if (p.first.name.is_client()) {
      dout(10) << "EMetaBlob.replay flush " << p.first << " trim_to " << p.second << dendl;
      Session *session = mds->sessionmap.get_session(p.first.name);
      // 会话仍在才恢复刷回事务号。
      if (session) {
	session->add_completed_flush(p.first.tid);
	// 非零下界允许删除此前已无重试需要的刷回记录。
	if (p.second)
	  session->trim_completed_flushes(p.second);
      }
    }

    // 沿用跨列表的心跳计数。
    if (!(++count % mds->heartbeat_reset_grace()))
      mds->heartbeat_reset();
  }

  // update segment
  // 最后恢复段对分配表和会话表的版本要求，供后续过期检查。
  update_segment(logseg);

  ceph_assert(g_conf()->mds_kill_journal_replay_at != 4);
}

// -----------------------
// EPurged
// 清除完成事件只在实际归还编号时提高本段的分配表要求。
void EPurged::update_segment()
{
  // 非空区间和有效版本必须同时存在。
  if (inos.size() && inotablev)
    get_segment()->inotablev = inotablev;
  return;
}

// 重放清除完成事件，分别注销原段任务和恢复可分配编号。
void EPurged::replay(MDSRank *mds)
{
  // 空区间不改变清除进度或编号分配。
  if (inos.size()) {
    // 按事件携带的序号定位登记清除任务的旧段。
    auto&& ls = mds->mdlog->get_segment(seq);
    // 旧段可能已裁剪，仍在时只扣除本批区间。
    if (ls)
      ls->purging_inodes.subtract(inos);

    // 分配表已覆盖该版本就不能再次释放编号。
    if (mds->inotable->get_version() >= inotablev) {
      dout(10) << "EPurged.replay inotable " << mds->inotable->get_version()
	       << " >= " << inotablev << ", noop" << dendl;
    } else {
      dout(10) << "EPurged.replay inotable " << mds->inotable->get_version()
	       << " < " << inotablev << " " << dendl;
      // 表落后时重放整批归还，结果版本应正好对应此事件。
      mds->inotable->replay_release_ids(inos);
      ceph_assert(mds->inotable->get_version() == inotablev);
    }
  }
  // 无论旧段是否存在，都要更新完成事件所属段。
  update_segment();
}

// 把清除区间、释放后的表版本及原段序号一起写入。
void EPurged::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  encode(inos, bl);
  encode(inotablev, bl);
  // 此序号用于反查原段，与当前事件所属段可以不同。
  encode(seq, bl);
  ENCODE_FINISH(bl);
}

// 解出已清除范围及两个独立的恢复依据。
void EPurged::decode(bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(inos, bl);
  // 表版本判断是否重复释放，段序号定位待清除集合。
  decode(inotablev, bl);
  decode(seq, bl);
  DECODE_FINISH(bl);
}

void EPurged::dump(Formatter *f) const
{
  f->dump_stream("inos") << inos;
  f->dump_int("inotable version", inotablev);
  f->dump_int("segment seq", seq);
}

// -----------------------
// ESession

// 会话事件同时约束会话表和可能被修改的分配表。
void ESession::update_segment()
{
  // 记录本次打开或关闭后的会话表版本。
  get_segment()->sessionmapv = cmapv;
  // 只有直接归还的编号才在此登记分配表依赖。
  if (inos_to_free.size() && inotablev)
    get_segment()->inotablev = inotablev;
}

// 按各自的版本恢复会话状态和编号归还，异步清除另行跟踪。
void ESession::replay(MDSRank *mds)
{
  // 即使会话已持久化，也要等清除完成事件抵消这些区间。
  if (inos_to_purge.size())
    get_segment()->purging_inodes.insert(inos_to_purge);
  
  // 会话表已覆盖事件时跳过开关操作，仍继续核对分配表。
  if (mds->sessionmap.get_version() >= cmapv) {
    dout(10) << "ESession.replay sessionmap " << mds->sessionmap.get_version() 
	     << " >= " << cmapv << ", noop" << dendl;
  } else if (mds->sessionmap.get_version() + 1 == cmapv) {
    dout(10) << "ESession.replay sessionmap " << mds->sessionmap.get_version()
	     << " < " << cmapv << " " << (open ? "open":"close") << " " << client_inst << dendl;
    // 单会话事件只允许从紧邻的前一版本正常推进。
    Session *session;
    // 打开时复用或创建客户端会话。
    if (open) {
      session = mds->sessionmap.get_or_add_session(client_inst);
      // 恢复打开状态和客户端元数据。
      mds->sessionmap.set_state(session, Session::STATE_OPEN);
      session->set_client_metadata(client_metadata);
      // 已知认证身份优先，只用日志补齐空值。
      if (session->info.auth_name.to_str().empty()) {
        session->info.auth_name = auth_name;
      }
      dout(10) << " opened session " << session->info.inst << dendl;
    } else {
      // 关闭时只查找已有会话，不能凭关闭记录新建。
      session = mds->sessionmap.get_session(client_inst.name);
      if (session) { // there always should be a session, but there's a bug
	// 没有活动连接时可以从会话表删除对象。
	if (session->get_connection() == NULL) {
	  dout(10) << " removed session " << session->info.inst << dendl;
	  mds->sessionmap.remove_session(session);
          // 清空本地指针，后续只推进版本。
          session = NULL;
	} else {
	  // 客户端已重连时保留连接所在对象，重置旧会话内容。
	  session->clear();    // the client has reconnected; keep the Session, but reset
	  dout(10) << " reset session " << session->info.inst << " (they reconnected)" << dendl;
	}
      } else {
	// 找不到关闭目标时报告异常，仍需消费这次版本变更。
	mds->clog->error() << "replayed stray Session close event for " << client_inst
			  << " from time " << stamp << ", ignoring";
      }
    }
    // 存活会话需要重记为脏，删除或缺失时仅推进版本。
    if (session) {
      mds->sessionmap.replay_dirty_session(session);
    } else {
      mds->sessionmap.replay_advance_version();
    }
    // 一次开关处理必须恰好到达事件版本。
    ceph_assert(mds->sessionmap.get_version() == cmapv);
  } else {
    mds->clog->error() << "ESession.replay sessionmap v " << cmapv
		       << " - 1 > table " << mds->sessionmap.get_version();
    // 出现版本缺口时只有显式允许清空会话才能继续。
    ceph_assert(g_conf()->mds_wipe_sessions);
    // 丢弃无法连续恢复的旧状态，改从记录版本继续。
    mds->sessionmap.wipe();
    mds->sessionmap.set_version(cmapv);
  }
  
  // 直接释放编号与等待清除是两条独立路径。
  if (inos_to_free.size() && inotablev) {
    // 已释放过的区间不能再次归还。
    if (mds->inotable->get_version() >= inotablev) {
      dout(10) << "ESession.replay inotable " << mds->inotable->get_version()
	       << " >= " << inotablev << ", noop" << dendl;
    } else {
      dout(10) << "ESession.replay inotable " << mds->inotable->get_version()
	       << " < " << inotablev << " " << (open ? "add":"remove") << dendl;
      // 当前只有关闭事件可以释放这些预留号。
      ceph_assert(!open);  // for now
      // 重放释放后核对分配表版本，防止区间与版本脱节。
      mds->inotable->replay_release_ids(inos_to_free);
      ceph_assert(mds->inotable->get_version() == inotablev);
    }
  }

  // 恢复本段过期时需要等待的表版本。
  update_segment();
}

// 会话日志区分可立即释放和仍需清除的编号。
void ESession::encode(bufferlist &bl, uint64_t features) const
{
  ENCODE_START(7, 5, bl);
  encode(stamp, bl);
  // 客户端实例、开关方向和目标版本标识一次会话变更。
  encode(client_inst, bl, features);
  encode(open, bl);
  encode(cmapv, bl);
  // 直接释放的区间与分配表版本配对。
  encode(inos_to_free, bl);
  encode(inotablev, bl);
  // 客户端资料之后另写待清除区间和认证身份。
  encode(client_metadata, bl);
  encode(inos_to_purge, bl);
  encode(auth_name, bl);
  ENCODE_FINISH(bl);
}

// 分版本读取会话事件，避免把旧版键值表当成完整客户端资料。
void ESession::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(7, 3, 3, bl);
  // 第二版起事件带时间戳。
  if (struct_v >= 2)
    decode(stamp, bl);
  // 先恢复会话目标和操作方向，再读两个表的版本及释放区间。
  decode(client_inst, bl);
  decode(open, bl);
  decode(cmapv, bl);
  decode(inos_to_free, bl);
  decode(inotablev, bl);
  // 第四版只存元数据键值映射。
  if (struct_v == 4) {
    decode(client_metadata.kv_map, bl);
  } else if (struct_v >= 5) {
    // 第五版起按完整客户端元数据结构解码。
    decode(client_metadata, bl);
  }
  // 第六版起将仍需清除的区间独立恢复。
  if (struct_v >= 6){
    decode(inos_to_purge, bl);
  }
  // 第七版才提供可用于补全会话的认证名。
  if (struct_v >= 7) {
    decode(auth_name, bl);
  }
    
  DECODE_FINISH(bl);
}

void ESession::dump(Formatter *f) const
{
  f->dump_stream("client instance") << client_inst;
  f->dump_string("open", open ? "true" : "false");
  f->dump_int("client map version", cmapv);
  f->dump_stream("inos_to_free") << inos_to_free;
  f->dump_int("inotable version", inotablev);
  f->open_object_section("client_metadata");
  f->dump_stream("inos_to_purge") << inos_to_purge;
  client_metadata.dump(f);
  f->close_section();  // client_metadata
}

std::list<ESession> ESession::generate_test_instances()
{
  std::list<ESession> ls;
  ls.emplace_back();
  return ls;
}

// -----------------------
// ESessions

// 批量打开事件用同一会话表版本关联客户端实例与元数据。
void ESessions::encode(bufferlist &bl, uint64_t features) const
{
  ENCODE_START(2, 1, bl);
  // 实例地址按特性编码，元数据映射在时间戳之后追加。
  encode(client_map, bl, features);
  encode(cmapv, bl);
  encode(stamp, bl);
  encode(client_metadata_map, bl);
  ENCODE_FINISH(bl);
}

// 旧批量记录没有新版结构头，靠剩余字节判断可选时间戳。
void ESessions::decode_old(bufferlist::const_iterator &bl)
{
  using ceph::decode;
  decode(client_map, bl);
  decode(cmapv, bl);
  // 缓冲已结束时不能再读取时间字段。
  if (!bl.end())
    decode(stamp, bl);
}

// 新批量记录按结构版本判断是否附带客户端资料。
void ESessions::decode_new(bufferlist::const_iterator &bl)
{
  DECODE_START(2, bl);
  decode(client_map, bl);
  decode(cmapv, bl);
  decode(stamp, bl);
  // 第二版开始才有独立的元数据映射。
  if (struct_v >= 2)
    decode(client_metadata_map, bl);
  DECODE_FINISH(bl);
}

void ESessions::dump(Formatter *f) const
{
  f->dump_int("client map version", cmapv);

  f->open_array_section("client map");
  for (map<client_t,entity_inst_t>::const_iterator i = client_map.begin();
       i != client_map.end(); ++i) {
    f->open_object_section("client");
    f->dump_int("client id", i->first.v);
    f->dump_stream("client entity") << i->second;
    f->close_section(); // client
  }
  f->close_section(); // client map
}

std::list<ESessions> ESessions::generate_test_instances()
{
  std::list<ESessions> ls;
  ls.emplace_back();
  return ls;
}

// 让整批会话共用一个段级持久化版本要求。
void ESessions::update_segment()
{
  get_segment()->sessionmapv = cmapv;
}

// 会话表落后时一次恢复整批打开状态。
void ESessions::replay(MDSRank *mds)
{
  // 版本相等也已覆盖整批，避免重复打开。
  if (mds->sessionmap.get_version() >= cmapv) {
    dout(10) << "ESessions.replay sessionmap " << mds->sessionmap.get_version()
	     << " >= " << cmapv << ", noop" << dendl;
  } else {
    dout(10) << "ESessions.replay sessionmap " << mds->sessionmap.get_version()
	     << " < " << cmapv << dendl;
    // 把实例和元数据按客户端配对交给会话表。
    mds->sessionmap.replay_open_sessions(cmapv, client_map, client_metadata_map);
  }
  // 即使跳过应用也保留段级版本依据。
  update_segment();
}


// -----------------------
// ETableServer

// 表服务端事件既记录发起请求，也记录事务和目标版本。
void ETableServer::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(3, 3, bl);
  encode(stamp, bl);
  // 表号选择服务端，操作码区分准备、提交、回滚和内部更新。
  encode(table, bl);
  encode(op, bl);
  // 请求号与发起秩配对，变更内容供准备或内部更新重放。
  encode(reqid, bl);
  encode(bymds, bl);
  encode(mutation, bl);
  // 事务号定位已准备操作，版本约束应用顺序。
  encode(tid, bl);
  encode(version, bl);
  ENCODE_FINISH(bl);
}

// 解出服务端按序恢复表事务所需的标识及变更内容。
void ETableServer::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, bl);
  // 旧版缺少时间戳时直接从表号开始读取。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(table, bl);
  decode(op, bl);
  // 请求来源与事务号分别用于准备和后续决议。
  decode(reqid, bl);
  decode(bymds, bl);
  decode(mutation, bl);
  decode(tid, bl);
  decode(version, bl);
  DECODE_FINISH(bl);
}

void ETableServer::dump(Formatter *f) const
{
  f->dump_int("table id", table);
  f->dump_int("op", op);
  f->dump_int("request id", reqid);
  f->dump_int("by mds", bymds);
  f->dump_int("tid", tid);
  f->dump_int("version", version);
}

std::list<ETableServer> ETableServer::generate_test_instances()
{
  std::list<ETableServer> ls;
  ls.emplace_back();
  return ls;
}


// 按表编号分别登记本段需要持久化的服务端版本。
void ETableServer::update_segment()
{
  get_segment()->tablev[table] = version;
}

// 只对尚未覆盖且版本连续的表事件重演状态转换。
void ETableServer::replay(MDSRank *mds)
{
  MDSTableServer *server = mds->get_table_server(table);
  // 本端没有对应表服务时不在此应用该事件。
  if (!server)
    return;

  // 已达到或超过目标版本时直接返回，避免重复应用事务。
  if (server->get_version() >= version) {
    dout(10) << "ETableServer.replay " << get_mdstable_name(table)
	     << " " << get_mdstableserver_opname(op)
	     << " event " << version
	     << " <= table " << server->get_version() << dendl;
    return;
  }
  
  dout(10) << " ETableServer.replay " << get_mdstable_name(table)
	   << " " << get_mdstableserver_opname(op)
	   << " event " << version << " - 1 == table " << server->get_version() << dendl;
  // 未覆盖的事件必须紧接当前版本，不能跳过中间操作。
  ceph_assert(version-1 == server->get_version());

  // 按日志中的阶段恢复表内容及事务登记。
  switch (op) {
  case TABLESERVER_OP_PREPARE: {
    // 先以重放模式登记发起秩和请求号。
    server->_note_prepare(bymds, reqid, true);
    bufferlist out;
    // 执行准备并接收表实现返回的变更内容。
    server->_prepare(mutation, reqid, bymds, out);
    // 接管准备输出，替换事件中的原始输入。
    mutation = std::move(out);
    break;
  }
  case TABLESERVER_OP_COMMIT:
    // 用事务号提交已准备的修改，重放时没有待回复的实时消息。
    server->_commit(tid, ref_t<MMDSTableRequest>());
    // 提交后更新服务端的未决事务记录。
    server->_note_commit(tid, true);
    break;
  case TABLESERVER_OP_ROLLBACK:
    // 先撤销表内准备结果，再登记回滚完成。
    server->_rollback(tid);
    server->_note_rollback(tid, true);
    break;
  case TABLESERVER_OP_SERVER_UPDATE:
    // 内部更新直接应用变更内容，并同步服务端记账。
    server->_server_update(mutation);
    server->_note_server_update(mutation, true);
    break;
  default:
    mds->clog->error() << "invalid tableserver op in ETableServer";
    // 未知操作无法确定正确表状态，转入损坏处理。
    mds->damaged();
    ceph_abort();  // Should be unreachable because damaged() calls respawn()
  }
  
  // 验证操作恰好推进一个版本，再记录段级保存要求。
  ceph_assert(version == server->get_version());
  update_segment();
}


// ---------------------
// ETableClient

// 表客户端只需保存确认所属的表、操作码和事务号。
void ETableClient::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(3, 3, bl);
  encode(stamp, bl);
  // 同一事务号必须在指定表的客户端中解释。
  encode(table, bl);
  encode(op, bl);
  encode(tid, bl);
  ENCODE_FINISH(bl);
}

// 还原表客户端确认事件，操作合法性由重放入口检查。
void ETableClient::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, bl);
  // 第二版之前从表号直接开始。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(table, bl);
  decode(op, bl);
  decode(tid, bl);
  DECODE_FINISH(bl);
}

void ETableClient::dump(Formatter *f) const
{
  f->dump_int("table", table);
  f->dump_int("op", op);
  f->dump_int("tid", tid);
}

std::list<ETableClient> ETableClient::generate_test_instances()
{
  std::list<ETableClient> ls;
  ls.emplace_back();
  return ls;
}

// 重放已记入日志的提交确认，解除对应事务的等待。
void ETableClient::replay(MDSRank *mds)
{
  dout(10) << " ETableClient.replay " << get_mdstable_name(table)
	   << " op " << get_mdstableserver_opname(op)
	   << " tid " << tid << dendl;
    
  MDSTableClient *client = mds->get_table_client(table);
  // 没有对应客户端实例时无需恢复本地确认状态。
  if (!client)
    return;

  // 这里仅接受确认事件，准备同意记录来自元数据块。
  ceph_assert(op == TABLESERVER_OP_ACK);
  // 按事务号从客户端及关联段的待确认状态中注销。
  client->got_journaled_ack(tid);
}


// -----------------------
// ESnap
/*
void ESnap::update_segment()
{
  get_segment()->tablev[TABLE_SNAP] = version;
}

void ESnap::replay(MDSRank *mds)
{
  if (mds->snaptable->get_version() >= version) {
    dout(10) << "ESnap.replay event " << version
	     << " <= table " << mds->snaptable->get_version() << dendl;
    return;
  } 
  
  dout(10) << " ESnap.replay event " << version
	   << " - 1 == table " << mds->snaptable->get_version() << dendl;
  ceph_assert(version-1 == mds->snaptable->get_version());

  if (create) {
    version_t v;
    snapid_t s = mds->snaptable->create(snap.dirino, snap.name, snap.stamp, &v);
    ceph_assert(s == snap.snapid);
  } else {
    mds->snaptable->remove(snap.snapid);
  }

  ceph_assert(version == mds->snaptable->get_version());
}
*/



// -----------------------
// EUpdate

// 普通更新将目录变更、可选会话信息和跨秩请求身份封装在同一事件。
void EUpdate::encode(bufferlist &bl, uint64_t features) const
{
  ENCODE_START(4, 4, bl);
  encode(stamp, bl);
  // 操作描述之后写入按集群特性编码的元数据块。
  encode(type, bl);
  encode(metablob, bl, features);
  // 会话缓冲与其版本配对，空缓冲表示无需批量恢复会话。
  encode(client_map, bl);
  encode(cmapv, bl);
  // 请求号与参与方标志供恢复主导方未决记录。
  encode(reqid, bl);
  encode(had_peers, bl);
  ENCODE_FINISH(bl);
}
 
// 按历史布局读取普通更新，保留会话缓冲供版本检查后再展开。
void EUpdate::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(4, 4, 4, bl);
  // 第二版起包含事件时间戳。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(type, bl);
  // 元数据块先于可选会话数据恢复。
  decode(metablob, bl);
  decode(client_map, bl);
  // 第三版起才单列会话表版本。
  if (struct_v >= 3)
    decode(cmapv, bl);
  // 用请求号关联后续提交完成事件。
  decode(reqid, bl);
  decode(had_peers, bl);
  DECODE_FINISH(bl);
}

void EUpdate::dump(Formatter *f) const
{
  f->open_object_section("metablob");
  metablob.dump(f);
  f->close_section(); // metablob

  f->dump_string("type", type);
  f->dump_int("client map length", client_map.length());
  f->dump_int("client map version", cmapv);
  f->dump_stream("reqid") << reqid;
  f->dump_string("had peers", had_peers ? "true" : "false");
}

std::list<EUpdate> EUpdate::generate_test_instances()
{
  std::list<EUpdate> ls;
  ls.emplace_back();
  return ls;
}


// MDLog 提交时把普通更新的表依赖和跨秩等待挂到所属段。
void EUpdate::update_segment()
{
  // 正常提交时先登记段依赖，提交线程随后才把事件追加到 Journaler。
  auto&& segment = get_segment();
  // 先登记元数据块内部的分配表和会话表版本。
  metablob.update_segment(segment);

  // 事件另带会话批次时，以批次版本作为本段保存目标。
  if (client_map.length())
    segment->sessionmapv = cmapv;

  // 有参与方的请求需等最终提交记录，日志写安全仍不足以清段。
  if (had_peers)
    segment->uncommitted_leaders.insert(reqid);
}

// 重放普通更新后补回跨秩决议和批量会话状态。
void EUpdate::replay(MDSRank *mds)
{
  // MDLog 已按日志边界关联当前段，并持有 mds_lock 防止缓存更新与重放交错。
  auto&& segment = get_segment();
  dout(10) << "EUpdate::replay" << dendl;
  // 先恢复目录树、脏链表和客户端去重信息。
  metablob.replay(mds, segment, EVENT_UPDATE);
  
  // 只有涉及其他秩时才建立主导方未决状态。
  if (had_peers) {
    dout(10) << "EUpdate.replay " << reqid << " had peers, expecting a matching ECommitted" << dendl;
    // 段集合阻止过早清理，缓存索引便于按请求号找到原段。
    segment->uncommitted_leaders.insert(reqid);
    // 此事件只记录是否有参与方，重放时以空名单登记。
    set<mds_rank_t> peers;
    // true 表示主导方更新已写安全，重放到配对的 ECommitted 才从原段移除请求号。
    mds->mdcache->add_uncommitted_leader(reqid, segment, peers, true);
  }
  
  // 非空会话缓冲才有可供恢复的客户端批次。
  if (client_map.length()) {
    // 会话表版本已覆盖时连缓冲解码也可跳过。
    if (mds->sessionmap.get_version() >= cmapv) {
      dout(10) << "EUpdate.replay sessionmap v " << cmapv
	       << " <= table " << mds->sessionmap.get_version() << dendl;
    } else {
      dout(10) << "EUpdate.replay sessionmap " << mds->sessionmap.get_version()
	       << " < " << cmapv << dendl;
      // open client sessions?
      // 实例和附加资料分别按客户端编号索引。
      map<client_t,entity_inst_t> cm;
      map<client_t,client_metadata_t> cmm;
      auto blp = client_map.cbegin();
      using ceph::decode;
      // 先读取必有的客户端实例映射。
      decode(cm, blp);
      // 旧缓冲可能只有实例，仍有内容才读取附加资料。
      if (!blp.end())
	decode(cmm, blp);
      // 按事件版本恢复这批会话。
      mds->sessionmap.replay_open_sessions(cmapv, cm, cmm);
    }
  }
  // 补齐段依赖，集合插入不会重复计算同一请求号。
  update_segment();
}


// ------------------------
// EOpen

// 打开事件分别保存普通编号和含快照号的版本标识。
void EOpen::encode(bufferlist &bl, uint64_t features) const {
  ENCODE_START(4, 3, bl);
  encode(stamp, bl);
  // 元数据上下文用于先恢复随后列表引用的对象。
  encode(metablob, bl, features);
  encode(inos, bl);
  // 历史版本必须保留快照号才能定位同名 inode 的正确副本。
  encode(snap_inos, bl);
  ENCODE_FINISH(bl);
} 

// 兼容仅跟踪普通打开文件的旧事件。
void EOpen::decode(bufferlist::const_iterator &bl) {
  DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, bl);
  // 第二版起先读时间戳，再读元数据和普通编号。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(metablob, bl);
  decode(inos, bl);
  // 第四版起才包含快照版本列表。
  if (struct_v >= 4)
    decode(snap_inos, bl);
  DECODE_FINISH(bl);
}

void EOpen::dump(Formatter *f) const
{
  f->open_object_section("metablob");
  metablob.dump(f);
  f->close_section(); // metablob
  f->open_array_section("inos involved");
  for (vector<inodeno_t>::const_iterator i = inos.begin();
       i != inos.end(); ++i) {
    f->dump_int("ino", *i);
  }
  f->close_section(); // inos
}

std::list<EOpen> EOpen::generate_test_instances()
{
  std::list<EOpen> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().add_ino(0);
  return ls;
}

// 此钩子不登记打开项，过期迁移时直接挂链，恢复时由重放补回。
void EOpen::update_segment()
{
  // ??
}

// 先重放对象内容，再将两个版本列表重新挂到所属段。
void EOpen::replay(MDSRank *mds)
{
  dout(10) << "EOpen.replay " << dendl;
  auto&& segment = get_segment();
  // 打开列表中的对象必须先在缓存中可查。
  metablob.replay(mds, segment, EVENT_OPEN);

  // note which segments inodes belong to, so we don't have to start rejournaling them
  // 普通文件按编号查找当前版本。
  for (const auto &ino : inos) {
    CInode *in = mds->mdcache->get_inode(ino);
    // 缺失目标违反打开记录对上下文的要求。
    if (!in) {
      dout(0) << "EOpen.replay ino " << ino << " not in metablob" << dendl;
      ceph_assert(in);
    }
    // 复用 inode 内嵌节点，将跟踪责任移到该段。
    segment->open_files.push_back(&in->item_open_file);
  }
  // 快照项按编号与快照号联合定位。
  for (const auto &vino : snap_inos) {
    CInode *in = mds->mdcache->get_inode(vino);
    // 不能用当前版本代替缺失的快照副本。
    if (!in) {
      dout(0) << "EOpen.replay ino " << vino << " not in metablob" << dendl;
      ceph_assert(in);
    }
    // 让过期路径能找到仍需刷回的历史版本。
    segment->open_files.push_back(&in->item_open_file);
  }
}


// -----------------------
// ECommitted

// 最终提交事件按请求号解除主导方原段的未决依赖。
void ECommitted::replay(MDSRank *mds)
{
  // 只有缓存中仍有未决记录时才能反查原段。
  if (mds->mdcache->uncommitted_leaders.count(reqid)) {
    dout(10) << "ECommitted.replay " << reqid << dendl;
    // 先从原段删除请求号，再释放持有段引用的缓存索引。
    mds->mdcache->uncommitted_leaders[reqid].ls->uncommitted_leaders.erase(reqid);
    mds->mdcache->uncommitted_leaders.erase(reqid);
  } else {
    dout(10) << "ECommitted.replay " << reqid << " -- didn't see original op" << dendl;
  }
}

// 提交完成记录只需时间和能反查原请求的标识。
void ECommitted::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(3, 3, bl);
  encode(stamp, bl);
  encode(reqid, bl);
  ENCODE_FINISH(bl);
} 

// 从完成事件恢复用于配对的请求号。
void ECommitted::decode(bufferlist::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, bl);
  // 旧格式无时间戳时直接读取请求号。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(reqid, bl);
  DECODE_FINISH(bl);
}

void ECommitted::dump(Formatter *f) const {
  f->dump_stream("stamp") << stamp;
  f->dump_stream("reqid") << reqid;
}

std::list<ECommitted> ECommitted::generate_test_instances()
{
  std::list<ECommitted> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().stamp = utime_t(1, 2);
  ls.back().reqid = metareqid_t(entity_name_t::CLIENT(123), 456);
  return ls;
}

// -----------------------
// EPeerUpdate

// 保存链接计数变更方向及撤销时需要恢复的时间和快照状态。
void link_rollback::encode(bufferlist &bl) const
{
  ENCODE_START(3, 2, bl);
  encode(reqid, bl);
  // 目标编号定位 inode，方向标志决定回滚时应增还是减。
  encode(ino, bl);
  encode(was_inc, bl);
  // 分别保留 inode 变更时间、目录修改时间和递归变更时间。
  encode(old_ctime, bl);
  encode(old_dir_mtime, bl);
  encode(old_dir_rctime, bl);
  encode(snapbl, bl);
  ENCODE_FINISH(bl);
}

// 按写入顺序重建链接回滚所需的旧值。
void link_rollback::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  decode(reqid, bl);
  decode(ino, bl);
  // 原操作是否递增决定反向操作。
  decode(was_inc, bl);
  decode(old_ctime, bl);
  decode(old_dir_mtime, bl);
  decode(old_dir_rctime, bl);
  // 第三版才有用于恢复快照域的缓冲。
  if (struct_v >= 3)
    decode(snapbl, bl);
  DECODE_FINISH(bl);
}

void link_rollback::dump(Formatter *f) const
{
  f->dump_stream("metareqid") << reqid;
  f->dump_int("ino", ino);
  f->dump_string("was incremented", was_inc ? "true" : "false");
  f->dump_stream("old_ctime") << old_ctime;
  f->dump_stream("old_dir_mtime") << old_dir_mtime;
  f->dump_stream("old_dir_rctime") << old_dir_rctime;
}

std::list<link_rollback> link_rollback::generate_test_instances()
{
  std::list<link_rollback> ls;
  ls.push_back(link_rollback());
  return ls;
}

// 删除目录的回滚记录保存移动前后的父目录和名称。
void rmdir_rollback::encode(bufferlist& bl) const
{
  ENCODE_START(3, 2, bl);
  encode(reqid, bl);
  // 每个父目录与对应名称配对，定位原位置和临时去向。
  encode(src_dir, bl);
  encode(src_dname, bl);
  encode(dest_dir, bl);
  encode(dest_dname, bl);
  encode(snapbl, bl);
  ENCODE_FINISH(bl);
}

// 恢复删除目录前后的两处链接位置。
void rmdir_rollback::decode(bufferlist::const_iterator& bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  decode(reqid, bl);
  decode(src_dir, bl);
  decode(src_dname, bl);
  decode(dest_dir, bl);
  decode(dest_dname, bl);
  // 旧记录不含第三版追加的快照域。
  if (struct_v >= 3)
    decode(snapbl, bl);
  DECODE_FINISH(bl);
}

void rmdir_rollback::dump(Formatter *f) const
{
  f->dump_stream("metareqid") << reqid;
  f->dump_stream("source directory") << src_dir;
  f->dump_string("source dname", src_dname);
  f->dump_stream("destination directory") << dest_dir;
  f->dump_string("destination dname", dest_dname);
}

std::list<rmdir_rollback> rmdir_rollback::generate_test_instances()
{
  std::list<rmdir_rollback> ls;
  ls.push_back(rmdir_rollback());
  return ls;
}

// 记录改名前一个目录项的位置、链接种类和相关时间。
void rename_rollback::drec::encode(bufferlist &bl) const
{
  ENCODE_START(2, 2, bl);
  // 父分片标识及旧统计时间用于撤销目录变更。
  encode(dirfrag, bl);
  encode(dirfrag_old_mtime, bl);
  encode(dirfrag_old_rctime, bl);
  // 主链接和远程目标分别存号，远程项另带目标类型。
  encode(ino, bl);
  encode(remote_ino, bl);
  encode(dname, bl);
  encode(remote_d_type, bl);
  encode(old_ctime, bl);
  ENCODE_FINISH(bl);
}

// 恢复改名涉及的单个目录项原貌。
void rename_rollback::drec::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  decode(dirfrag, bl);
  // 先读父分片旧时间，再还原链接目标和名称。
  decode(dirfrag_old_mtime, bl);
  decode(dirfrag_old_rctime, bl);
  decode(ino, bl);
  decode(remote_ino, bl);
  decode(dname, bl);
  // 远程类型与目标旧变更时间位于记录尾部。
  decode(remote_d_type, bl);
  decode(old_ctime, bl);
  DECODE_FINISH(bl);
}

void rename_rollback::drec::dump(Formatter *f) const
{
  f->dump_stream("directory fragment") << dirfrag;
  f->dump_stream("directory old mtime") << dirfrag_old_mtime;
  f->dump_stream("directory old rctime") << dirfrag_old_rctime;
  f->dump_int("ino", ino);
  f->dump_int("remote ino", remote_ino);
  f->dump_string("dname", dname);
  uint32_t type = DTTOIF(remote_d_type) & S_IFMT; // convert to type entries
  string type_string;
  switch(type) {
  case S_IFREG:
    type_string = "file"; break;
  case S_IFLNK:
    type_string = "symlink"; break;
  case S_IFDIR:
    type_string = "directory"; break;
  default:
    type_string = "UNKNOWN-" + stringify((int)type); break;
  }
  f->dump_string("remote dtype", type_string);
  f->dump_stream("old ctime") << old_ctime;
}

auto rename_rollback::drec::generate_test_instances() -> std::list<drec>
{
  std::list<drec> ls;
  ls.push_back(drec());
  ls.back().remote_d_type = IFTODT(S_IFREG);
  return ls;
}

// 一次改名回滚同时保留源项、被覆盖的目标项和孤儿目录位置。
void rename_rollback::encode(bufferlist &bl) const
{
  ENCODE_START(3, 2, bl);
  encode(reqid, bl);
  // 三处位置固定排序，撤销覆盖时需分别还原。
  encode(orig_src, bl);
  encode(orig_dest, bl);
  encode(stray, bl);
  encode(ctime, bl);
  // 源和目标各自保存快照域，不能共用一份。
  encode(srci_snapbl, bl);
  encode(desti_snapbl, bl);
  ENCODE_FINISH(bl);
}

// 恢复改名之前的链接布局及双方快照状态。
void rename_rollback::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 2, 2, bl);
  decode(reqid, bl);
  // 按源、目标、孤儿目录的顺序恢复三个位置。
  decode(orig_src, bl);
  decode(orig_dest, bl);
  decode(stray, bl);
  decode(ctime, bl);
  // 第三版起才成对读取两端快照域。
  if (struct_v >= 3) {
    decode(srci_snapbl, bl);
    decode(desti_snapbl, bl);
  }
  DECODE_FINISH(bl);
}

void rename_rollback::dump(Formatter *f) const
{
  f->dump_stream("request id") << reqid;
  f->open_object_section("original src drec");
  orig_src.dump(f);
  f->close_section(); // original src drec
  f->open_object_section("original dest drec");
  orig_dest.dump(f);
  f->close_section(); // original dest drec
  f->open_object_section("stray drec");
  stray.dump(f);
  f->close_section(); // stray drec
  f->dump_stream("ctime") << ctime;
}

std::list<rename_rollback> rename_rollback::generate_test_instances()
{
  std::list<rename_rollback> ls;
  ls.push_back(rename_rollback());
  ls.back().orig_src.remote_d_type = IFTODT(S_IFREG);
  ls.back().orig_dest.remote_d_type = IFTODT(S_IFREG);
  ls.back().stray.remote_d_type = IFTODT(S_IFREG);
  return ls;
}

// 参与方事件同时记录事务阶段、原操作和反向恢复材料。
void EPeerUpdate::encode(bufferlist &bl, uint64_t features) const
{
  ENCODE_START(3, 3, bl);
  encode(stamp, bl);
  encode(type, bl);
  // 请求号与主导秩共同标识跨秩请求。
  encode(reqid, bl);
  encode(leader, bl);
  // 当前阶段决定重放分支，原操作决定如何解释回滚缓冲。
  encode(op, bl);
  encode(origop, bl);
  // 元数据块保存本阶段要应用的修改，回滚材料另行封装。
  encode(commit, bl, features);
  encode(rollback, bl);
  ENCODE_FINISH(bl);
} 

// 解出参与方事件，保留原操作及回滚缓冲供未决事务接管。
void EPeerUpdate::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, bl);
  // 仅带时间字段的版本需要先消费时间戳。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(type, bl);
  // 先识别请求来源和阶段，再读取两类恢复数据。
  decode(reqid, bl);
  decode(leader, bl);
  decode(op, bl);
  decode(origop, bl);
  decode(commit, bl);
  decode(rollback, bl);
  DECODE_FINISH(bl);
}

void EPeerUpdate::dump(Formatter *f) const
{
  f->open_object_section("metablob");
  commit.dump(f);
  f->close_section(); // metablob

  f->dump_int("rollback length", rollback.length());
  f->dump_string("type", type);
  f->dump_stream("metareqid") << reqid;
  f->dump_int("leader", leader);
  f->dump_int("op", op);
  f->dump_int("original op", origop);
}

std::list<EPeerUpdate> EPeerUpdate::generate_test_instances()
{
  std::list<EPeerUpdate> ls;
  ls.emplace_back();
  return ls;
}

// 按参与方决议阶段重放，准备时应用的修改在提交时无需再做。
void EPeerUpdate::replay(MDSRank *mds)
{
  MDPeerUpdate *su;
  auto&& segment = get_segment();
  switch (op) {
  // 准备记录既要恢复可见修改，也要保留撤销依据。
  case EPeerUpdate::OP_PREPARE:
    dout(10) << "EPeerUpdate.replay prepare " << reqid << " for mds." << leader
	     << ": applying commit, saving rollback info" << dendl;
    // 用原操作类型和回滚材料建立未决状态。
    su = new MDPeerUpdate(origop, rollback);
    // 传入未决对象，让改名路径保留断链对象及旧子树边界。
    commit.replay(mds, segment, EVENT_PEERUPDATE, su);
    // 把未决状态交给缓存，并将请求绑定到准备段。
    mds->mdcache->add_uncommitted_peer(reqid, segment, leader, su);
    break;

  case EPeerUpdate::OP_COMMIT:
    dout(10) << "EPeerUpdate.replay commit " << reqid << " for mds." << leader << dendl;
    // 提交只解除未决状态，传入 false 允许准备记录已不在缓存。
    mds->mdcache->finish_uncommitted_peer(reqid, false);
    break;

  case EPeerUpdate::OP_ROLLBACK:
    dout(10) << "EPeerUpdate.replay abort " << reqid << " for mds." << leader
	     << ": applying rollback commit blob" << dendl;
    // 回滚事件的元数据块已经描述补偿修改，先将其应用。
    commit.replay(mds, segment, EVENT_PEERUPDATE);
    // 补偿完成后再释放准备阶段保存的对象和段依赖。
    mds->mdcache->finish_uncommitted_peer(reqid, false);
    break;

  default:
    mds->clog->error() << "invalid op in EPeerUpdate";
    // 无法识别的阶段不能推断为提交或回滚，报告日志损坏。
    mds->damaged();
    ceph_abort();  // Should be unreachable because damaged() calls respawn()
  }
}


// -----------------------
// ESubtreeMap

// 主段的子树图保存路径上下文、权威边界及恢复位置。
void ESubtreeMap::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(6, 5, bl);
  encode(stamp, bl);
  // 元数据块负责重建根与边界间的路径。
  encode(metablob, bl, features);
  // 每个子树根对应一组边界，未决导入另列。
  encode(subtrees, bl);
  encode(ambiguous_subtrees, bl);
  // 过期位置是日志字节偏移，后面的序号用于标识日志段。
  encode(expire_pos, bl);
  encode(seq, bl);
  ENCODE_FINISH(bl);
}
 
// 兼容没有独立段序号或导入未决集合的旧子树图。
void ESubtreeMap::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(6, 5, 5, bl);
  // 第二版起时间戳位于路径上下文之前。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(metablob, bl);
  decode(subtrees, bl);
  // 第四版起可显式区分尚未完成导入的子树。
  if (struct_v >= 4)
    decode(ambiguous_subtrees, bl);
  // 第三版起记录可供推进的过期偏移。
  if (struct_v >= 3)
    decode(expire_pos, bl);
  // 第六版起从事件中读取独立段序号。
  if (struct_v >= 6)
    decode(seq, bl);
  DECODE_FINISH(bl);
}

void ESubtreeMap::dump(Formatter *f) const
{
  f->open_object_section("metablob");
  metablob.dump(f);
  f->close_section(); // metablob
  
  f->open_array_section("subtrees");
  for(map<dirfrag_t,vector<dirfrag_t> >::const_iterator i = subtrees.begin();
      i != subtrees.end(); ++i) {
    f->open_object_section("tree");
    f->dump_stream("root dirfrag") << i->first;
    for (vector<dirfrag_t>::const_iterator j = i->second.begin();
	 j != i->second.end(); ++j) {
      f->dump_stream("bound dirfrag") << *j;
    }
    f->close_section(); // tree
  }
  f->close_section(); // subtrees

  f->open_array_section("ambiguous subtrees");
  for(set<dirfrag_t>::const_iterator i = ambiguous_subtrees.begin();
      i != ambiguous_subtrees.end(); ++i) {
    f->dump_stream("dirfrag") << *i;
  }
  f->close_section(); // ambiguous subtrees

  f->dump_int("expire position", expire_pos);
}

std::list<ESubtreeMap> ESubtreeMap::generate_test_instances()
{
  std::list<ESubtreeMap> ls;
  ls.emplace_back();
  return ls;
}

// 用首份子树图建立权威范围，已有子树时只核对边界。
void ESubtreeMap::replay(MDSRank *mds) 
{
  // 只接受更大的非零过期字节偏移，避免旧图使日志回退。
  if (expire_pos && expire_pos > mds->mdlog->journaler->get_expire_pos())
    mds->mdlog->journaler->set_expire_pos(expire_pos);

  // suck up the subtree map?
  // 缓存已有子树时保留逐事件恢复的状态，不重复应用整份图。
  if (mds->mdcache->is_subtrees()) {
    dout(10) << "ESubtreeMap.replay -- i already have import map; verifying" << dendl;
    int errors = 0;

    for (map<dirfrag_t, vector<dirfrag_t> >::iterator p = subtrees.begin();
	 p != subtrees.end();
	 ++p) {
      CDir *dir = mds->mdcache->get_dirfrag(p->first);
      if (!dir) {
	mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			  << " subtree root " << p->first << " not in cache";
	++errors;
	continue;
      }
      
      if (!mds->mdcache->is_subtree(dir)) {
	mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			  << " subtree root " << p->first << " not a subtree in cache";
	++errors;
	continue;
      }
      if (dir->get_dir_auth().first != mds->get_nodeid()) {
	mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			  << " subtree root " << p->first
			  << " is not mine in cache (it's " << dir->get_dir_auth() << ")";
	++errors;
	continue;
      }

      for (vector<dirfrag_t>::iterator q = p->second.begin(); q != p->second.end(); ++q)
	mds->mdcache->get_force_dirfrag(*q, true);

      set<CDir*> bounds;
      mds->mdcache->get_subtree_bounds(dir, bounds);
      for (vector<dirfrag_t>::iterator q = p->second.begin(); q != p->second.end(); ++q) {
	CDir *b = mds->mdcache->get_dirfrag(*q);
	if (!b) {
	  mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			    << " subtree " << p->first << " bound " << *q << " not in cache";
	++errors;
	  continue;
	}
	if (bounds.count(b) == 0) {
	  mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			    << " subtree " << p->first << " bound " << *q << " not a bound in cache";
	++errors;
	  continue;
	}
	bounds.erase(b);
      }
      for (set<CDir*>::iterator q = bounds.begin(); q != bounds.end(); ++q) {
	mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			  << " subtree " << p->first << " has extra bound in cache " << (*q)->dirfrag();
	++errors;
      }
      
      if (ambiguous_subtrees.count(p->first)) {
	if (!mds->mdcache->have_ambiguous_import(p->first)) {
	  mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			    << " subtree " << p->first << " is ambiguous but is not in our cache";
	  ++errors;
	}
      } else {
	if (mds->mdcache->have_ambiguous_import(p->first)) {
	  mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			    << " subtree " << p->first << " is not ambiguous but is in our cache";
	  ++errors;
	}
      }
    }
    
    std::vector<CDir*> dirs;
    mds->mdcache->get_subtrees(dirs);
    for (const auto& dir : dirs) {
      if (dir->get_dir_auth().first != mds->get_nodeid())
	continue;
      if (subtrees.count(dir->dirfrag()) == 0) {
	mds->clog->error() << " replayed ESubtreeMap at " << get_start_off()
			  << " does not include cache subtree " << dir->dirfrag();
	++errors;
      }
    }

    if (errors) {
      dout(0) << "journal subtrees: " << subtrees << dendl;
      dout(0) << "journal ambig_subtrees: " << ambiguous_subtrees << dendl;
      mds->mdcache->show_subtrees();
      ceph_assert(!mds->mdlog->get_debug_subtrees() || errors == 0);
    }
    return;
  }

  dout(10) << "ESubtreeMap.replay -- reconstructing (auth) subtree spanning tree" << dendl;
  
  // first, stick the spanning tree in my cache
  //metablob.print(*_dout);
  // 首次建立子树图时先重放连接各边界的目录路径。
  metablob.replay(mds, get_segment(), EVENT_SUBTREEMAP);
  
  // restore import/export maps
  // 按根分片逐棵恢复有明确边界的权威范围。
  for (map<dirfrag_t, vector<dirfrag_t> >::iterator p = subtrees.begin();
       p != subtrees.end();
       ++p) {
    CDir *dir = mds->mdcache->get_dirfrag(p->first);
    // 上一步的元数据块必须已建立子树根。
    ceph_assert(dir);
    // 导入尚无最终决议的根不能按普通本地权威恢复。
    if (ambiguous_subtrees.count(p->first)) {
      // ambiguous!
      // 保存未决导入的边界，供后续完成事件决定去留。
      mds->mdcache->add_ambiguous_import(p->first, p->second);
      // 以本秩同时填入两个权威位置，保留导入未决状态。
      mds->mdcache->adjust_bounded_subtree_auth(dir, p->second,
						mds_authority_t(mds->get_nodeid(), mds->get_nodeid()));
    } else {
      // not ambiguous
      // 普通子树只设置本秩为权威，不越过列出的边界。
      mds->mdcache->adjust_bounded_subtree_auth(dir, p->second, mds->get_nodeid());
    }
  }

  // 所有边界确定后统一重新计算缓存对象的权威标志。
  mds->mdcache->recalc_auth_bits(true);

  mds->mdcache->show_subtrees();
}



// -----------------------
// EFragment

// 先按分片事务阶段调整已有缓存，再用元数据块补齐分片内容。
void EFragment::replay(MDSRank *mds)
{
  dout(10) << "EFragment.replay " << op_name(op) << " " << ino << " " << basefrag << " by " << bits << dendl;

  // 分片调整接口分别收集结果分片和等待上下文。
  std::vector<CDir*> resultfrags;
  MDSContext::vec waiters;

  // in may be NULL if it wasn't in our cache yet.  if it's a prepare
  // it will be once we replay the metablob , but first we need to
  // refragment anything we already have in the cache.
  // 准备事件可能首次带来这个目录，查不到时仍需恢复事务记录。
  CInode *in = mds->mdcache->get_inode(ino);

  auto&& segment = get_segment();
  // 以基础分片为键配对准备、回滚、提交和结束事件。
  switch (op) {
  case OP_PREPARE:
    // 登记调整位数、原分片和回滚材料，准备段在事务结束前仍有依赖。
    mds->mdcache->add_uncommitted_fragment(dirfrag_t(ino, basefrag), bits, orig_frags, segment, &rollback);

    // 只对已缓存的目录预先调整，传入 true 使用重放路径。
    if (in)
      mds->mdcache->adjust_dir_fragments(in, basefrag, bits, &resultfrags, waiters, true);
    break;

  case OP_ROLLBACK: {
    // 暂存撤销前的叶分片，供后续清理被替换的布局。
    frag_vec_t old_frags;
    // 没有缓存目录时跳过树操作，仍通知未决事务管理器。
    if (in) {
      // 只收集基础分片覆盖范围内的叶节点。
      in->dirfragtree.get_leaves_under(basefrag, old_frags);
      // 缺少原始分片列表的旧记录只能反转位数恢复。
      if (orig_frags.empty()) {
	// old format EFragment
	// 对原拆分执行合并，或反向撤销合并。
	mds->mdcache->adjust_dir_fragments(in, basefrag, -bits, &resultfrags, waiters, true);
      } else {
	// 有精确列表时逐个强制恢复原叶节点。
	for (const auto& fg : orig_frags)
	  mds->mdcache->force_dir_fragment(in, fg);
      }
    }
    // 未决记录原有待清理分片时换入回滚前的叶节点，否则解除原段依赖并唤醒等待者。
    mds->mdcache->rollback_uncommitted_fragment(dirfrag_t(ino, basefrag), std::move(old_frags));
    break;
  }

  // 提交后若还有旧分片待清理，仍需等结束事件。
  case OP_COMMIT:
  case OP_FINISH:
    // 将阶段一并传入，只有可移除未决记录时才解除段等待。
    mds->mdcache->finish_uncommitted_fragment(dirfrag_t(ino, basefrag), op);
    break;

  default:
    // 未知阶段不能安全推断分片布局。
    ceph_abort();
  }

  // 布局调整完成后再应用对应的目录项和分片头。
  metablob.replay(mds, segment, EVENT_FRAGMENT);
  if (in && g_conf()->mds_debug_frag)
    in->verify_dirfrags();
}

// 将分片变更的阶段、范围及回滚依据写在同一事件中。
void EFragment::encode(bufferlist &bl, uint64_t features) const {
  ENCODE_START(5, 4, bl);
  encode(stamp, bl);
  encode(op, bl);
  // 目录编号和基础分片确定范围，带符号位数描述调整方向。
  encode(ino, bl);
  encode(basefrag, bl);
  encode(bits, bl);
  // 分片内容之后保存原布局及撤销所需的旧值。
  encode(metablob, bl, features);
  encode(orig_frags, bl);
  encode(rollback, bl);
  ENCODE_FINISH(bl);
}

// 兼容没有显式阶段或原分片列表的早期事件。
void EFragment::decode(bufferlist::const_iterator &bl) {
  DECODE_START_LEGACY_COMPAT_LEN(5, 4, 4, bl);
  // 第二版开始读取记录时间。
  if (struct_v >= 2)
    decode(stamp, bl);
  // 第三版起有独立操作码。
  if (struct_v >= 3)
    decode(op, bl);
  // 先恢复调整范围和位数，再读取结果元数据。
  decode(ino, bl);
  decode(basefrag, bl);
  decode(bits, bl);
  decode(metablob, bl);
  // 第五版起才能按原叶节点列表精确回滚。
  if (struct_v >= 5) {
    decode(orig_frags, bl);
    decode(rollback, bl);
  }
  DECODE_FINISH(bl);
}

void EFragment::dump(Formatter *f) const
{
  /*f->open_object_section("Metablob");
  metablob.dump(f); // sadly we don't have this; dunno if we'll get it
  f->close_section();*/
  f->dump_string("op", op_name(op));
  f->dump_stream("ino") << ino;
  f->dump_stream("base frag") << basefrag;
  f->dump_int("bits", bits);
}

std::list<EFragment> EFragment::generate_test_instances()
{
  std::list<EFragment> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().op = OP_PREPARE;
  ls.back().ino = 1;
  ls.back().bits = 5;
  return ls;
}

// 回滚记录单独保存分片变更前的目录头。
void dirfrag_rollback::encode(bufferlist &bl) const
{
  ENCODE_START(1, 1, bl);
  encode(*fnode, bl);
  ENCODE_FINISH(bl);
}

// 将旧目录头恢复为可交给目录缓存的独立对象。
void dirfrag_rollback::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(1, bl);
  {
    // 在新分配的分片头中解码，完成后移交所有权。
    auto _fnode = CDir::allocate_fnode();
    decode(*_fnode, bl);
    fnode = std::move(_fnode);
  }
  DECODE_FINISH(bl);
}



// =========================================================================

// -----------------------
// EExport

// 导出重放先恢复边界对象，再撤销范围内的本端权威。
void EExport::replay(MDSRank *mds)
{
  dout(10) << "EExport.replay " << base << dendl;
  auto&& segment = get_segment();
  // 先应用路径上下文，后面才能按编号找到根和边界。
  metablob.replay(mds, segment, EVENT_EXPORT);
  
  // 导出根必须包含在已恢复的目录树中。
  CDir *dir = mds->mdcache->get_dirfrag(base);
  ceph_assert(dir);
  
  // 将日志中的分片标识转换为缓存对象集合。
  set<CDir*> realbounds;
  // 边界限定导出范围，每个边界都必须可查。
  for (set<dirfrag_t>::iterator p = bounds.begin();
       p != bounds.end();
       ++p) {
    CDir *bd = mds->mdcache->get_dirfrag(*p);
    // 缺失边界会扩大权威调整范围，不能跳过。
    ceph_assert(bd);
    realbounds.insert(bd);
  }

  // adjust auth away
  // 撤销本地权威时以未定义值表示，不直接把目标秩设为权威。
  mds->mdcache->adjust_bounded_subtree_auth(dir, realbounds, CDIR_AUTH_UNDEF);

  // 仅尝试回收可裁剪的非权威子树。
  mds->mdcache->try_trim_non_auth_subtree(dir);
}

// 保存导出时的路径、根、边界集合及接收秩。
void EExport::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(4, 3, bl);
  encode(stamp, bl);
  // 元数据块与导出范围配套，供恢复时重建边界对象。
  encode(metablob, bl, features);
  encode(base, bl);
  encode(bounds, bl);
  encode(target, bl);
  ENCODE_FINISH(bl);
}

// 按版本恢复导出范围，旧版可能不带接收秩。
void EExport::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, bl);
  // 第二版起时间戳先于元数据块。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(metablob, bl);
  decode(base, bl);
  decode(bounds, bl);
  // 第四版才在边界列表之后附带目标秩。
  if (struct_v >= 4)
    decode(target, bl);
  DECODE_FINISH(bl);
}

void EExport::dump(Formatter *f) const
{
  f->dump_float("stamp", (double)stamp);
  /*f->open_object_section("Metablob");
  metablob.dump(f); // sadly we don't have this; dunno if we'll get it
  f->close_section();*/
  f->dump_stream("base dirfrag") << base;
  f->open_array_section("bounds dirfrags");
  for (set<dirfrag_t>::const_iterator i = bounds.begin();
      i != bounds.end(); ++i) {
    f->dump_stream("dirfrag") << *i;
  }
  f->close_section(); // bounds dirfrags
}

std::list<EExport> EExport::generate_test_instances()
{
  std::list<EExport> ls;
  ls.emplace_back();
  return ls;
}


// -----------------------
// EImportStart

// 导入带来的会话变更必须在本段过期前持久化。
void EImportStart::update_segment()
{
  get_segment()->sessionmapv = cmapv;
}

// 导入开始时先恢复目录和会话，将权威保留为未决直到完成事件。
void EImportStart::replay(MDSRank *mds)
{
  dout(10) << "EImportStart.replay " << base << " bounds " << bounds << dendl;
  //metablob.print(*_dout);
  auto&& segment = get_segment();
  // 重放导入内容，建立根及边界所在的目录树。
  metablob.replay(mds, segment, EVENT_IMPORTSTART);

  // put in ambiguous import list
  // 按根登记未决导入及其边界，供成功或取消路径查找。
  mds->mdcache->add_ambiguous_import(base, bounds);

  // set auth partially to us so we don't trim it
  // 从刚恢复的缓存核实导入根存在。
  CDir *dir = mds->mdcache->get_dirfrag(base);
  ceph_assert(dir);

  // 将边界编号解析为权威调整接口需要的目录指针。
  set<CDir*> realbounds;
  // 逐个核实导入范围的外边界，不能遗漏未导入的子树。
  for (vector<dirfrag_t>::iterator p = bounds.begin();
       p != bounds.end();
       ++p) {
    CDir *bd = mds->mdcache->get_dirfrag(*p);
    ceph_assert(bd);
    // 已有独立子树根保留原状态，其余边界撤销继承来的权威。
    if (!bd->is_subtree_root())
      bd->state_clear(CDir::STATE_AUTH);
    // 两类边界都要排除在新权威范围之外。
    realbounds.insert(bd);
  }

  // 以双重本秩标识表示导入尚待裁决。
  mds->mdcache->adjust_bounded_subtree_auth(dir, realbounds,
					    mds_authority_t(mds->get_nodeid(), mds->get_nodeid()));

  // open client sessions?
  // 会话表已覆盖导入版本时不再重复打开客户端会话。
  if (mds->sessionmap.get_version() >= cmapv) {
    dout(10) << "EImportStart.replay sessionmap " << mds->sessionmap.get_version() 
	     << " >= " << cmapv << ", noop" << dendl;
  } else {
    dout(10) << "EImportStart.replay sessionmap " << mds->sessionmap.get_version() 
	     << " < " << cmapv << dendl;
    // 表落后时分别恢复客户端实例和附加资料。
    map<client_t,entity_inst_t> cm;
    map<client_t,client_metadata_t> cmm;
    auto blp = client_map.cbegin();
    using ceph::decode;
    // 实例映射必有，旧记录可能没有后续资料。
    decode(cm, blp);
    // 仅在仍有字节时读取客户端元数据。
    if (!blp.end())
      decode(cmm, blp);
    // 由会话表按导入记录的目标版本批量打开。
    mds->sessionmap.replay_open_sessions(cmapv, cm, cmm);
  }
  // 登记导入所属段的会话表保存要求。
  update_segment();
}

// 导入开始记录同时保存子树范围和需要接管的客户端。
void EImportStart::encode(bufferlist &bl, uint64_t features) const {
  ENCODE_START(4, 3, bl);
  encode(stamp, bl);
  // 根和边界之间的元数据块用于重建导入内容。
  encode(base, bl);
  encode(metablob, bl, features);
  encode(bounds, bl);
  // 会话表版本与客户端缓冲配对，最后附上来源秩。
  encode(cmapv, bl);
  encode(client_map, bl);
  encode(from, bl);
  ENCODE_FINISH(bl);
}

// 读取恢复未决导入所需的目录与会话信息。
void EImportStart::decode(bufferlist::const_iterator &bl) {
  DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, bl);
  // 第二版起先读时间戳。
  if (struct_v >= 2)
    decode(stamp, bl);
  // 先确定导入根和边界，再取得会话表版本与批量数据。
  decode(base, bl);
  decode(metablob, bl);
  decode(bounds, bl);
  decode(cmapv, bl);
  decode(client_map, bl);
  // 第四版起才带有导出方的秩编号。
  if (struct_v >= 4)
    decode(from, bl);
  DECODE_FINISH(bl);
}

void EImportStart::dump(Formatter *f) const
{
  f->dump_stream("base dirfrag") << base;
  f->open_array_section("boundary dirfrags");
  for (vector<dirfrag_t>::const_iterator iter = bounds.begin();
      iter != bounds.end(); ++iter) {
    f->dump_stream("frag") << *iter;
  }
  f->close_section();
}

std::list<EImportStart> EImportStart::generate_test_instances()
{
  std::list<EImportStart> ls;
  ls.emplace_back();
  return ls;
}

// -----------------------
// EImportFinish

// 按导入根匹配未决记录，成功和撤销都要结束未决状态。
void EImportFinish::replay(MDSRank *mds)
{
  // 完成事件必须对应先前导入开始或子树图恢复的未决项。
  if (mds->mdcache->have_ambiguous_import(base)) {
    dout(10) << "EImportFinish.replay " << base << " success=" << success << dendl;
    // 成功时由缓存确认导入并收束权威边界。
    if (success) {
      mds->mdcache->finish_ambiguous_import(base);
    } else {
      // 失败时先取回导入根，撤销范围仍依赖原记录。
      CDir *dir = mds->mdcache->get_dirfrag(base);
      ceph_assert(dir);
      vector<dirfrag_t> bounds;
      // 在删除未决记录之前读取原边界。
      mds->mdcache->get_ambiguous_import_bounds(base, bounds);
      // 仅在原导入范围内撤销权威。
      mds->mdcache->adjust_bounded_subtree_auth(dir, bounds, CDIR_AUTH_UNDEF);
      // 注销未决状态后才可尝试裁剪非权威缓存。
      mds->mdcache->cancel_ambiguous_import(dir);
      mds->mdcache->try_trim_non_auth_subtree(dir);
   }
  } else {
    // this shouldn't happen unless this is an old journal
    dout(10) << "EImportFinish.replay " << base << " success=" << success
	     << " on subtree not marked as ambiguous" 
	     << dendl;
    mds->clog->error() << "failure replaying journal (EImportFinish)";
    // 缺少配对记录无法确定导入范围，进入损坏处理。
    mds->damaged();
    ceph_abort();  // Should be unreachable because damaged() calls respawn()
  }
}

// 导入完成只保存根和结果，边界由未决记录提供。
void EImportFinish::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(3, 3, bl);
  encode(stamp, bl);
  encode(base, bl);
  encode(success, bl);
  ENCODE_FINISH(bl);
}

// 解出与导入开始配对的根及最终决定。
void EImportFinish::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(3, 3, 3, bl);
  // 第二版起时间戳位于根标识之前。
  if (struct_v >= 2)
    decode(stamp, bl);
  decode(base, bl);
  decode(success, bl);
  DECODE_FINISH(bl);
}

void EImportFinish::dump(Formatter *f) const
{
  f->dump_stream("base dirfrag") << base;
  f->dump_string("success", success ? "true" : "false");
}
std::list<EImportFinish> EImportFinish::generate_test_instances()
{
  std::list<EImportFinish> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().success = true;
  return ls;
}


// ------------------------
// EResetJournal

// 重置事件只记录时间，恢复范围由本秩身份决定。
void EResetJournal::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(2, 2, bl);
  encode(stamp, bl);
  ENCODE_FINISH(bl);
}
 
// 读取重置时间，事件本身不带旧会话或目录映像。
void EResetJournal::decode(bufferlist::const_iterator &bl)
{
  DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
  decode(stamp, bl);
  DECODE_FINISH(bl);
}

void EResetJournal::dump(Formatter *f) const
{
  f->dump_stream("timestamp") << stamp;
}

std::list<EResetJournal> EResetJournal::generate_test_instances()
{
  std::list<EResetJournal> ls;
  ls.emplace_back();
  return ls;
}

// 重置日志后重新建立本秩负责的基础目录和表状态。
void EResetJournal::replay(MDSRank *mds)
{
  dout(1) << "EResetJournal" << dendl;

  // 清空旧会话，避免沿用缺少日志依据的客户端状态。
  mds->sessionmap.wipe();
  // 由分配表执行重放专用的重置逻辑。
  mds->inotable->replay_reset();

  // 只有根目录所属秩负责恢复文件系统根的权威。
  if (mds->mdsmap->get_root() == mds->get_nodeid()) {
    // 打开根目录的基础分片，再把子树归给本秩。
    CDir *rootdir = mds->mdcache->get_root()->get_or_open_dirfrag(mds->mdcache, frag_t());
    mds->mdcache->adjust_subtree_auth(rootdir, mds->get_nodeid());   
  }

  // 每个秩都需恢复自身系统目录的基础分片和权威。
  CDir *mydir = mds->mdcache->get_myin()->get_or_open_dirfrag(mds->mdcache, frag_t());
  mds->mdcache->adjust_subtree_auth(mydir, mds->get_nodeid());   

  // 两类基础边界就绪后统一重算权威位。
  mds->mdcache->recalc_auth_bits(true);

  mds->mdcache->show_subtrees();
}

// 普通分段标记只携带段序号，无需复制子树图。
void ESegment::encode(bufferlist &bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  encode(seq, bl);
  ENCODE_FINISH(bl);
}

// 取回供 MDLog 建立段索引的序号。
void ESegment::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(seq, bl);
  DECODE_FINISH(bl);
}

// MDLog 在分派前已经创建日志段，此处没有额外缓存变更。
void ESegment::replay(MDSRank *mds)
{
  dout(4) << "ESegment::replay, seq " << seq << dendl;
}

void ESegment::dump(Formatter *f) const
{
  f->dump_int("seq", seq);
}

std::list<ESegment> ESegment::generate_test_instances()
{
  std::list<ESegment> ls;
  ls.emplace_back();
  return ls;
}

// 封尾标记只保存段序号，边界含义由事件类型决定。
void ELid::encode(bufferlist &bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  encode(seq, bl);
  ENCODE_FINISH(bl);
}

// 解出封尾边界的段序号，交给日志层判断所在位置。
void ELid::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(1, bl);
  decode(seq, bl);
  DECODE_FINISH(bl);
}

// MDLog 已处理边界，非首段的封尾标记会在分派前跳过。
void ELid::replay(MDSRank *mds)
{
  dout(4) << "ELid::replay, seq " << seq << dendl;
}

void ELid::dump(Formatter *f) const
{
  f->dump_int("seq", seq);
}

std::list<ELid> ELid::generate_test_instances()
{
  std::list<ELid> ls;
  ls.emplace_back();
  return ls;
}

// 空操作以定长填充占用日志空间，不改变元数据。
void ENoOp::encode(bufferlist &bl, uint64_t features) const
{
  ENCODE_START(2, 2, bl);
  // 先写填充字节数，长度不含该计数字段。
  encode(pad_size, bl);
  uint8_t const pad = 0xff;
  // 逐字节写入固定填充值，保持记录占用长度。
  for (unsigned int i = 0; i < pad_size; ++i) {
    encode(pad, bl);
  }
  ENCODE_FINISH(bl);
}


// 按声明长度跳过空操作，拒绝与剩余空间不符的记录。
void ENoOp::decode(bufferlist::const_iterator &bl)
{
  DECODE_START(2, bl);
  decode(pad_size, bl);
  // 多余字节和不足字节都会破坏记录边界。
  if (bl.get_remaining() != pad_size) {
    // This is spiritually an assertion, but expressing in a way that will let
    // journal debug tools catch it and recognise a malformed entry.
    // 长度不一致交给上层按解码失败处理。
    throw buffer::end_of_buffer();
  } else {
    // 只推进字节游标，不逐个核查填充值。
    bl += pad_size;
  }
  DECODE_FINISH(bl);
}


// 填充内容在解码时已跳过，重放无需更改缓存。
void ENoOp::replay(MDSRank *mds)
{
  dout(4) << "ENoOp::replay, " << pad_size << " bytes skipped in journal" << dendl;
}

/**
 * If re-formatting an old journal that used absolute log position
 * references as segment sequence numbers, use this function to update
 * it.
 *
 * @param mds
 * MDSRank instance, just used for logging
 * @param old_to_new
 * Map of old journal segment sequence numbers to new journal segment sequence numbers
 *
 * @return
 * True if the event was modified.
 */
// 旧日志换格式时修正截断结束记录对开始段的引用。
bool EMetaBlob::rewrite_truncate_finish(MDSRank const *mds,
    std::map<LogSegment::seq_t, LogSegment::seq_t> const &old_to_new)
{
  // 仅当至少一个旧段号命中映射时才要求调用者重新编码。
  bool modified = false;
  // 另建以 inode 号为键的映射，避免遍历时改动原表。
  map<inodeno_t, LogSegment::seq_t> new_trunc_finish;
  // 每次只转换开始段号，保留截断对象的编号。
  for (const auto& p : truncate_finish) {
    // 用旧段序号查找改写后的对应值。
    auto q = old_to_new.find(p.second);
    // 命中时替换引用并记下事件需要重新编码。
    if (q != old_to_new.end()) {
      dout(20) << __func__ << " applying segment seq mapping "
        << p.second << " -> " << q->second << dendl;
      new_trunc_finish.emplace(p.first, q->second);
      modified = true;
    } else {
      dout(20) << __func__ << " no segment seq mapping found for "
        << p.second << dendl;
      // 找不到映射则原样保留，不能丢掉这一笔截断结束记录。
      new_trunc_finish.insert(p);
    }
  }
  // 完整遍历后一次替换，保留已转换和未命中的两类条目。
  truncate_finish.swap(new_trunc_finish);

  // 返回是否命中过映射，供 MDLog 决定是否沿用原始编码。
  return modified;
}

