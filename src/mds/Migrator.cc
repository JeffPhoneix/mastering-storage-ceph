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

#include "Migrator.h"
#include "MDSRank.h"
#include "MDCache.h"
#include "CInode.h"
#include "CDir.h"
#include "CDentry.h"
#include "Locker.h"
#include "RetryMessage.h"
#include "Server.h"

#include "MDBalancer.h"
#include "MDLog.h"
#include "MDSMap.h"
#include "Mutation.h"

#include "common/filepath.h"
#include "common/debug.h"
#include "common/likely.h"

#include "events/EExport.h"
#include "events/EImportStart.h"
#include "events/EImportFinish.h"
#include "events/ESessions.h"

#include "msg/Messenger.h"

#include "messages/MClientCaps.h"
#include "messages/MExportCaps.h"
#include "messages/MExportCapsAck.h"
#include "messages/MExportDir.h"
#include "messages/MExportDirAck.h"
#include "messages/MExportDirCancel.h"
#include "messages/MExportDirDiscover.h"
#include "messages/MExportDirDiscoverAck.h"
#include "messages/MExportDirFinish.h"
#include "messages/MExportDirNotify.h"
#include "messages/MExportDirNotifyAck.h"
#include "messages/MExportDirPrep.h"
#include "messages/MExportDirPrepAck.h"
#include "messages/MGatherCaps.h"

/*
 * this is what the dir->dir_auth values look like
 *
 *   dir_auth  authbits  
 * export
 *   me         me      - before
 *   me, me     me      - still me, but preparing for export
 *   me, them   me      - send MExportDir (peer is preparing)
 *   them, me   me      - journaled EExport
 *   them       them    - done
 *
 * import:
 *   them       them    - before
 *   me, them   me      - journaled EImportStart
 *   me         me      - done
 *
 * which implies:
 *  - auth bit is set if i am listed as first _or_ second dir_auth.
 */

#include "common/config.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << ".mig " << __func__ << " "

using namespace std;

// 每个导出根独立记录交接进度，取消时按阶段判断要释放哪些引用、是否还需等待旁观者。
struct Migrator::export_state_t {
  // 新记录尚未计入任何阶段，首次切换才开始计时。
  export_state_t() {}

  // 离开旧阶段时结算耗时，再为新阶段记录起点。
  void set_state(int s) {
    // 禁止原地切换，以免刚结算的耗时又被同一阶段的新记录覆盖。
    ceph_assert(s != state);
    // 初始取消态没有可结算的历史记录。
    if (state != EXPORT_CANCELLED) {
	auto& t = state_history.at(state);
	// 起止时间转成秒再相减，保留不足一秒的部分。
	t.second = double(ceph_clock_now()) - double(t.first);
    }
    state = s;
    // 同一阶段再次出现时只保留最近一次进入的时间。
    state_history[state] = std::pair<utime_t, double>(ceph_clock_now(), 0.0);
  }
  utime_t get_start_time(int s) const {
    ceph_assert(state_history.count(s) > 0);
    return state_history.at(s).first;
  }
  double get_time_spent(int s) const {
    ceph_assert(state_history.count(s) > 0);
    const auto& t = state_history.at(s);
    return s == state ? double(ceph_clock_now()) - double(t.first) : t.second;
  }
  double get_freeze_tree_time() const {
    ceph_assert(state >= EXPORT_DISCOVERING);
    ceph_assert(state_history.count((int)EXPORT_DISCOVERING) > 0);
    return double(ceph_clock_now()) - double(state_history.at((int)EXPORT_DISCOVERING).first);
  };

  // 零值同时用作尚未启动和无需再等撤销确认的标记。
  int state = EXPORT_CANCELLED;
  // 目标排名在建立内部导出请求后填入。
  mds_rank_t peer = MDS_RANK_NONE;
  // 用内部请求号区分同一目录先后发起的迁移。
  uint64_t tid = 0;
  // 等待旁观者确认双权威，必要时还用特殊排名代表会话刷新。
  std::set<mds_rank_t> warning_ack_waiting;
  // 单独保留最终通知名单，警告应答不会消耗这份名单。
  std::set<mds_rank_t> notify_ack_waiting;
  // 按索引节点号和客户端保存接收端返回的新能力标识及序号。
  std::map<inodeno_t,std::map<client_t,Capability::Import> > peer_imported;
  // 先持有取锁请求，冻结后改由独立变更对象持锁。
  MutationRef mut;
  // 估算的迁移字节数，取锁阶段尚未估算时为零。
  size_t approx_size = 0;
  // record the start time and time spent of each export state
  // 每个阶段只记最近一次进入时间和该次耗时（秒），尚未离开时耗时栏为零。
  std::map<int, std::pair<utime_t, double> > state_history;
  // record the clients whose sessions need to be flushed
  // 汇集子树中持有能力的客户端，供发送目录前刷新会话。
  std::set<client_t> export_client_set;
  // for freeze tree deadlock detection
  // 最近一次观察到冻结范围内权威引用数改变的时间。
  utime_t last_cum_auth_pins_change;
  // 上次采样的累计引用数，用于识别冻结是否仍在推进。
  int last_cum_auth_pins = 0;
  // 累计远端等待事件，超时扫描以非零值判断是否可能互等。
  int num_remote_waiters = 0; // number of remote authpin waiters
  // 拆分出的兄弟任务共享父任务，最后一个结束时决定是否重排。
  std::shared_ptr<export_base_t> parent;
};

// 以目录分片号保存导入进度，发现路径时本地可能还没有目录对象。
struct Migrator::import_state_t {
  // 导入准备阶段取得锁之前无需持有变更对象。
  import_state_t() : mut() {}
  // 从路径发现开始推进，故障时据此决定撤销还是等待裁决。
  int state = 0;
  // 保存旧权威排名，恢复时只接受对应来源的交接信息。
  mds_rank_t peer = 0;
  // 沿用导出方事务号，识别异步重入时已经失效的消息。
  uint64_t tid = 0;
  // 记录可能收到权威警告的副本所在排名，撤销时逐个等待确认。
  std::set<mds_rank_t> bystanders;
  // 保存源端给出的边界分片，清理时还需映射到本地叶分片。
  std::list<dirfrag_t> bound_ls;
  // 记录解码遇到的脏分散锁，登记更新时也会直接通知锁管理器。
  std::list<ScatterLock*> updated_scatterlocks;
  // 日志回调移交每个客户端的会话和状态序号，零表示本次没有发起打开。
  std::map<client_t,std::pair<Session*,uint64_t> > session_map;
  // 按本地索引节点和客户端暂存源端能力，供日志完成后接管。
  std::map<CInode*, std::map<client_t,Capability::Export> > peer_exports;
  // 持有导入根的锁，直到撤销或完成交接。
  MutationRef mut;
};

// 普通迁移回调要求调用方已持有所属排名的主锁，才能查看和推进迁移记录。
class MigratorContext : public MDSContext {
protected:
  // 借用缓存持有的迁移器，回调自身不负责销毁它。
  Migrator *mig;
  // 让上下文基类定位执行回调的排名。
  MDSRank *get_mds() override {
    return mig->mds;
  }
public:
  // 创建时必须已经关联有效的迁移器。
  explicit MigratorContext(Migrator *mig_) : mig(mig_) {
    ceph_assert(mig != NULL);
  }
};

// 日志批量完成时由 MDLog 持有排名主锁，单独完成时由 I/O 上下文取锁后再推进迁移。
class MigratorLogContext : public MDSLogContextBase {
protected:
  // 日志完成后通过原迁移器查找仍在进行的事务。
  Migrator *mig;
  // 由迁移器提供日志所属的排名。
  MDSRank *get_mds() override {
    return mig->mds;
  }
public:
  // 日志回调依赖迁移器在等待期间继续存活。
  explicit MigratorLogContext(Migrator *mig_) : mig(mig_) {
    ceph_assert(mig != NULL);
  }
};

// 排名层按消息端口分流后，这里再按协议步骤交给相应角色。
void Migrator::dispatch(const cref_t<Message> &m)
{
  switch (m->get_type()) {
    // import
  // 接收端先沿路径找到迁移根。
  case MSG_MDS_EXPORTDIRDISCOVER:
    handle_export_discover(ref_cast<MExportDirDiscover>(m));
    break;
  // 根据源端路径补齐迁移边界。
  case MSG_MDS_EXPORTDIRPREP:
    handle_export_prep(ref_cast<MExportDirPrep>(m));
    break;
  case MSG_MDS_EXPORTDIR:
    if (unlikely(inject_session_race)) {
      dout(0) << "waiting for inject_session_race" << dendl;
      mds->wait_for_any_client_connection(new C_MDS_RetryMessage(mds, m));
    } else {
      // 接收完整目录数据并提交导入开始日志。
      handle_export_dir(ref_cast<MExportDir>(m));
    }
    break;
  // 由结束消息决定只接管能力还是同时解冻。
  case MSG_MDS_EXPORTDIRFINISH:
    handle_export_finish(ref_cast<MExportDirFinish>(m));
    break;
  // 撤销目标端已建立的发现或准备状态。
  case MSG_MDS_EXPORTDIRCANCEL:
    handle_export_cancel(ref_cast<MExportDirCancel>(m));
    break;

    // export 
  // 目标已找到根后，源端才能放开阻止冻结完成的引用。
  case MSG_MDS_EXPORTDIRDISCOVERACK:
    handle_export_discover_ack(ref_cast<MExportDirDiscoverAck>(m));
    break;
  // 边界准备成功后才能警告其他副本。
  case MSG_MDS_EXPORTDIRPREPACK:
    handle_export_prep_ack(ref_cast<MExportDirPrepAck>(m));
    break;
  // 目标已记下导入开始，源端可以提交交接日志。
  case MSG_MDS_EXPORTDIRACK:
    handle_export_ack(ref_cast<MExportDirAck>(m));
    break;
  // 警告、提交和撤销共用应答类型，接收时再按阶段区分。
  case MSG_MDS_EXPORTDIRNOTIFYACK:
    handle_export_notify_ack(ref_cast<MExportDirNotifyAck>(m));
    break;

    // export 3rd party (dir_auth adjustments)
  // 旁观者根据旧权威是否匹配决定是否更新缓存。
  case MSG_MDS_EXPORTDIRNOTIFY:
    handle_export_notify(ref_cast<MExportDirNotify>(m));
    break;

    // caps
  // 单独接收索引节点能力，不启动目录迁移。
  case MSG_MDS_EXPORTCAPS:
    handle_export_caps(ref_cast<MExportCaps>(m));
    break;
  // 依据接收端返回的能力标识通知客户端。
  case MSG_MDS_EXPORTCAPSACK:
    handle_export_caps_ack(ref_cast<MExportCapsAck>(m));
    break;
  // 权威方请求副本交回仍持有的能力。
  case MSG_MDS_GATHERCAPS:
    handle_gather_caps(ref_cast<MGatherCaps>(m));
    break;

  // 未知类型无法推断交接阶段，直接终止。
  default:
    derr << "migrator unknown message " << m->get_type() << dendl;
    ceph_abort_msg("migrator unknown message");
  }
}

// 空子树可交还给目录索引节点的权威方，消除额外的管理边界。
void Migrator::export_empty_import(CDir *dir)
{
  dout(7) << *dir << dendl;
  ceph_assert(dir->is_subtree_root());

  // 本地已同时管理索引节点时无需跨排名交还。
  if (dir->inode->is_auth()) {
    dout(7) << " inode is auth" << dendl;
    return;
  }
  // 只有分片权威方有权发起导出。
  if (!dir->is_auth()) {
    dout(7) << " not auth" << dendl;
    return;
  }
  // 正在冻结或已经冻结的目录不能叠加迁移。
  if (dir->is_freezing() || dir->is_frozen()) {
    dout(7) << " freezing or frozen" << dendl;
    return;
  }
  // 只检查当前版本的条目，历史快照条目不计入这个判断。
  if (dir->get_num_head_items() > 0) {
    dout(7) << " not actually empty" << dendl;
    return;
  }
  // 根目录不参加这条空目录回迁路径。
  if (dir->inode->is_root()) {
    dout(7) << " root" << dendl;
    return;
  }
  
  // 以索引节点的首选权威为目的地。
  mds_rank_t dest = dir->inode->authority().first;
  //if (mds->is_shutting_down()) dest = 0;  // this is more efficient.
  
  dout(7) << " really empty, exporting to " << dest << dendl;
  assert (dest != mds->get_nodeid());
  
  dout(7) << "exporting to mds." << dest 
           << " empty import " << *dir << dendl;
  // 仍由普通导出入口复核目标和目录状态。
  export_dir( dir, dest );
}

// 周期扫描冻结停滞且可能存在循环等待的导出。
void Migrator::find_stale_export_freeze()
{
  utime_t now = ceph_clock_now();
  utime_t cutoff = now;
  // 用配置的超时秒数计算最近一次进展的截止时间。
  cutoff -= g_conf()->mds_freeze_tree_timeout;


  /*
   * We could have situations like:
   *
   * - mds.0 authpins an item in subtree A
   * - mds.0 sends request to mds.1 to authpin an item in subtree B
   * - mds.0 freezes subtree A
   * - mds.1 authpins an item in subtree B
   * - mds.1 sends request to mds.0 to authpin an item in subtree A
   * - mds.1 freezes subtree B
   * - mds.1 receives the remote authpin request from mds.0
   *   (wait because subtree B is freezing)
   * - mds.0 receives the remote authpin request from mds.1
   *   (wait because subtree A is freezing)
   *
   *
   * - client request authpins items in subtree B
   * - freeze subtree B
   * - import subtree A which is parent of subtree B
   *   (authpins parent inode of subtree B, see CDir::set_dir_auth())
   * - freeze subtree A
   * - client request tries authpinning items in subtree A
   *   (wait because subtree A is freezing)
   */
  for (map<CDir*,export_state_t>::iterator p = export_state.begin();
       p != export_state.end(); ) {
    CDir* dir = p->first;
    export_state_t& stat = p->second;
    // 取消可能删除当前记录，先保存下一项。
    ++p;
    // 仅发现和等待冻结阶段可能卡在权威引用排空上。
    if (stat.state != EXPORT_DISCOVERING && stat.state != EXPORT_FREEZING)
      continue;
    ceph_assert(dir->freeze_tree_state);
    // 引用数只要改变就重新计时，本轮不取消。
    if (stat.last_cum_auth_pins != dir->freeze_tree_state->auth_pins) {
      stat.last_cum_auth_pins = dir->freeze_tree_state->auth_pins;
      stat.last_cum_auth_pins_change = now;
      continue;
    }
    // 刚好到达截止时间也继续等待。
    if (stat.last_cum_auth_pins_change >= cutoff)
      continue;
    // 超时还须有远端等待者或父目录也在冻结，才尝试打破互等。
    if (stat.num_remote_waiters > 0 ||
	(!dir->inode->is_root() && dir->get_parent_dir()->is_freezing())) {
      export_try_cancel(dir);
    }
  }
}

// 静默请求只抢占尚未越过冻结阶段的导出。
void Migrator::quiesce_overdrive_export(CDir *dir) {
  map<CDir*, export_state_t>::iterator it = export_state.find(dir);
  // 静默检查到达时导出可能已经结束。
  if (it == export_state.end()) {
    return;
  }
  auto state = it->second.state;
  // 已进入准备阶段的迁移保留原有完成路径。
  if (state <= EXPORT_FREEZING) {
    dout(10) << "will try to cancel in state: (" << state << ") " << get_export_statename(state) << dendl;
    // 发现和冻结阶段可通知对端，取锁阶段尚无远端记录，已在撤销的事务继续等应答。
    export_try_cancel(dir, true);
  } else {
    dout(10) << "won't cancel in state: (" << state << ") " << get_export_statename(state) << dendl;
  }
}

// 按进入取消前的阶段释放资源，必要时保留记录等待旁观者回复。
void Migrator::export_try_cancel(CDir *dir, bool notify_peer)
{
  dout(10) << *dir << dendl;

  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  ceph_assert(it != export_state.end());

  int state = it->second.state;
  switch (state) {
  case EXPORT_LOCKING:
    dout(10) << "export state=locking : dropping locks and removing auth_pin" << dendl;
    // 尚未计入估算字节预算，只归还取锁名额。
    num_locking_exports--;
    it->second.set_state(EXPORT_CANCELLED);
    // 释放发起导出时阻止其他冻结完成的引用。
    dir->auth_unpin(this);
    break;
  case EXPORT_DISCOVERING:
    dout(10) << "export state=discovering : canceling freeze and removing auth_pin" << dendl;
    // 先标记取消，避免解冻触发的回调继续准备导出。
    it->second.set_state(EXPORT_CANCELLED);
    dir->unfreeze_tree();  // cancel the freeze
    // 发现应答尚未替本端释放这份引用。
    dir->auth_unpin(this);
    // 降级期间仅向仍可处理交接消息的目标发送取消。
    if (notify_peer &&
	(!mds->is_cluster_degraded() ||
	 mds->mdsmap->is_clientreplay_or_active_or_stopping(it->second.peer))) // tell them.
      mds->send_message_mds(make_message<MExportDirCancel>(dir->dirfrag(),
							   it->second.tid),
			    it->second.peer);
    break;

  case EXPORT_FREEZING:
    dout(10) << "export state=freezing : canceling freeze" << dendl;
    it->second.set_state(EXPORT_CANCELLED);
    // 发现应答已释放额外引用，这里只需撤销树冻结。
    dir->unfreeze_tree();  // cancel the freeze
    // 若冻结留下独立子树，尝试与同权威父树合并。
    if (dir->is_subtree_root())
      mdcache->try_subtree_merge(dir);
    // 对端已固定发现的索引节点，需要取消消息来解除。
    if (notify_peer &&
	(!mds->is_cluster_degraded() ||
	 mds->mdsmap->is_clientreplay_or_active_or_stopping(it->second.peer))) // tell them.
      mds->send_message_mds(make_message<MExportDirCancel>(dir->dirfrag(),
							   it->second.tid),
			    it->second.peer);
    break;

    // NOTE: state order reversal, warning comes after prepping
  case EXPORT_WARNING:
    dout(10) << "export state=warning : unpinning bounds, unfreezing, notifying" << dendl;
    // 旁观者可能已经切换到双权威，清理后还要等待更正。
    it->second.set_state(EXPORT_CANCELLING);
    // fall-thru

  case EXPORT_PREPPING:
    // 只发过准备消息时无需等待旁观者。
    if (state != EXPORT_WARNING) {
      dout(10) << "export state=prepping : unpinning bounds, unfreezing" << dendl;
      it->second.set_state(EXPORT_CANCELLED);
    }

    {
      // unpin bounds
      set<CDir*> bounds;
      // 找回准备阶段固定的全部边界。
      mdcache->get_subtree_bounds(dir, bounds);
      for (set<CDir*>::iterator q = bounds.begin();
          q != bounds.end();
          ++q) {
        CDir *bd = *q;
        // 释放边界引用并允许后续子树调整。
        bd->put(CDir::PIN_EXPORTBOUND);
        bd->state_clear(CDir::STATE_EXPORTBOUND);
      }
      if (state == EXPORT_WARNING) {
	// notify bystanders
	// 恢复旁观者的单一权威视图并决定是否保留根引用。
	export_notify_abort(dir, it->second, bounds);
	// process delayed expires
	// 由本端继续负责目录，补处理交接期间暂缓的副本过期消息。
	mdcache->process_delayed_expire(dir);
      }
    }
    // 撤销局部冻结后再尝试消除临时权威边界。
    dir->unfreeze_tree();
    mdcache->try_subtree_merge(dir);
    // 允许通知且目标仍可接收时，请它撤销准备工作。
    if (notify_peer &&
	(!mds->is_cluster_degraded() ||
	 mds->mdsmap->is_clientreplay_or_active_or_stopping(it->second.peer))) // tell them.
      mds->send_message_mds(make_message<MExportDirCancel>(dir->dirfrag(),
							   it->second.tid),
			    it->second.peer);
    break;

  case EXPORT_EXPORTING:
    dout(10) << "export state=exporting : reversing, and unfreezing" << dendl;
    // 已发送目录内容，须释放编码时固定的对象并恢复权威视图。
    it->second.set_state(EXPORT_CANCELLING);
    export_reverse(dir, it->second);
    break;

  // 开始记录导出完成后不能再单方逆转权威。
  case EXPORT_LOGGINGFINISH:
  case EXPORT_NOTIFYING:
    dout(10) << "export state=loggingfinish|notifying : ignoring dest failure, we were successful." << dendl;
    // leave export_state, don't clean up now.
    break;
  // 已经发过撤销通知，继续等待剩余应答。
  case EXPORT_CANCELLING:
    break;

  default:
    ceph_abort();
  }

  // finish clean-up?
  // 只有真正进入取消路径才移走持锁对象。
  if (it->second.state == EXPORT_CANCELLING ||
      it->second.state == EXPORT_CANCELLED) {
    MutationRef mut;
    mut.swap(it->second.mut);

    // 无需再等应答时立即归还预算并移除导出记录。
    if (it->second.state == EXPORT_CANCELLED) {
      export_cancel_finish(it);
    }

    // drop locks
    // 早期持锁对象仍是内部请求，必须通过请求层终止重试。
    if (state == EXPORT_LOCKING || state == EXPORT_DISCOVERING) {
      MDRequestRef mdr = static_cast<MDRequestImpl*>(mut.get());
      ceph_assert(mdr);
      mdcache->request_kill(mdr);
    // 冻结后使用独立变更对象，先释放锁再清理引用。
    } else if (mut) {
      mds->locker->drop_locks(mut.get());
      mut->cleanup();
    }

    mdcache->show_subtrees();

    // 释放资源后尝试推进队列中的其他目录。
    maybe_do_queued_export();
  }
}

// 撤销应答收齐或根本无需通知时统一结束导出。
void Migrator::export_cancel_finish(export_state_iterator& it)
{
  CDir *dir = it->first;
  // 只有异步撤销期间额外固定了根。
  bool unpin = (it->second.state == EXPORT_CANCELLING);
  // 先移出父任务，删除记录后仍要向它报告失败。
  auto parent = std::move(it->second.parent);

  // 按本次实际记入的估算量归还并发预算。
  total_exporting_size -= it->second.approx_size;
  export_state.erase(it);

  ceph_assert(dir->state_test(CDir::STATE_EXPORTING));
  // 清除目录上的导出标记，允许后续请求重新选中它。
  dir->clear_exporting();

  if (unpin) {
    // pinned by Migrator::export_notify_abort()
    // 最后一个旁观者已退出等待集合，根可以重新参与冻结。
    dir->auth_unpin(this);
  }
  // send pending import_maps?  (these need to go out when all exports have finished.)
  // 检查此前被在途迁移阻挡的恢复消息能否发出。
  mdcache->maybe_send_pending_resolves();

  if (parent)
    // 通知拆分任务本次未成功交接。
    child_export_finish(parent, false);
}

// ==========================================================
// mds failure handling

// 排名退出时分别检查它作为交接对端和旁观者的影响。
void Migrator::handle_mds_failure_or_stop(mds_rank_t who)
{
  dout(5) << who << dendl;

  // check my exports

  // first add an extra auth_pin on any freezes, so that canceling a
  // nested freeze doesn't complete one further up the hierarchy and
  // confuse the shit out of us.  we'll remove it after canceling the
  // freeze.  this way no freeze completions run before we want them
  // to.
  std::vector<CDir*> pinned_dirs;
  for (map<CDir*,export_state_t>::iterator p = export_state.begin();
       p != export_state.end();
       ++p) {
    // 先固定所有正等待冻结的根，避免清理其他事务时推进这些冻结。
    if (p->second.state == EXPORT_FREEZING) {
      CDir *dir = p->first;
      dout(10) << "adding temp auth_pin on freezing " << *dir << dendl;
      dir->auth_pin(this);
      // 保存本轮额外固定的目录，遍历结束后统一释放。
      pinned_dirs.push_back(dir);
    }
  }

  map<CDir*,export_state_t>::iterator p = export_state.begin();
  while (p != export_state.end()) {
    // 取消或完成可能擦除当前记录，提前取得后继。
    map<CDir*,export_state_t>::iterator next = p;
    ++next;
    CDir *dir = p->first;
    
    // abort exports:
    //  - that are going to the failed node
    //  - that aren't frozen yet (to avoid auth_pin deadlock)
    //  - they havne't prepped yet (they may need to discover bounds to do that)
    // 取锁至准备阶段可能依赖其他排名，任一排名退出都尝试取消；之后只在目标退出时尝试取消。
    if ((p->second.peer == who &&
	 p->second.state != EXPORT_CANCELLING) ||
	p->second.state == EXPORT_LOCKING ||
	p->second.state == EXPORT_DISCOVERING ||
	p->second.state == EXPORT_FREEZING ||
	p->second.state == EXPORT_PREPPING) {
      // the guy i'm exporting to failed, or we're just freezing.
      dout(10) << "cleaning up export state (" << p->second.state << ")"
	       << get_export_statename(p->second.state) << " of " << *dir << dendl;
      export_try_cancel(dir);
    } else if (p->second.peer != who) {
      // bystander failed.
      // 旁观者退出后不再指望收到它的警告确认。
      if (p->second.warning_ack_waiting.erase(who)) {
	if (p->second.state == EXPORT_WARNING) {
	  // 未完成警告的旁观者也无需再接收最终通知。
	  p->second.notify_ack_waiting.erase(who);   // they won't get a notify either.
	  // exporter waiting for warning acks, let's fake theirs.
	  dout(10) << "faking export_warning_ack from mds." << who
		   << " on " << *dir << " to mds." << p->second.peer
		   << dendl;
	  // 最后一个警告等待项消失后可以启动日志同步。
	  if (p->second.warning_ack_waiting.empty())
	    export_go(dir);
	}
      }
      // 对已确认过警告的旁观者也要清除最终应答依赖。
      if (p->second.notify_ack_waiting.erase(who)) {
	// exporter is waiting for notify acks, fake it
	dout(10) << "faking export_notify_ack from mds." << who
		 << " on " << *dir << " to mds." << p->second.peer
		 << dendl;
	if (p->second.state == EXPORT_NOTIFYING) {
	  // 提交路径已无等待者，完成源端降权。
	  if (p->second.notify_ack_waiting.empty())
	    export_finish(dir);
	} else if (p->second.state == EXPORT_CANCELLING) {
	  // 撤销路径已无等待者，释放保留的导出根。
	  if (p->second.notify_ack_waiting.empty()) {
	    export_cancel_finish(p);
	  }
	}
      }
    }
    
    // next!
    p = next;
  }


  // check my imports
  map<dirfrag_t,import_state_t>::iterator q = import_state.begin();
  while (q != import_state.end()) {
    // 导入回滚同样可能立即删除当前分片的记录。
    map<dirfrag_t,import_state_t>::iterator next = q;
    ++next;
    dirfrag_t df = q->first;
    // 发现阶段可能只找到索引节点，分片还未打开。
    CInode *diri = mdcache->get_inode(df.ino);
    CDir *dir = mdcache->get_dirfrag(df);

    // 只有旧权威退出才按导入进度裁决。
    if (q->second.peer == who) {
      if (dir)
	dout(10) << "cleaning up import state (" << q->second.state << ")"
		 << get_import_statename(q->second.state) << " of " << *dir << dendl;
      else
	dout(10) << "cleaning up import state (" << q->second.state << ")"
		 << get_import_statename(q->second.state) << " of " << df << dendl;

      switch (q->second.state) {
      case IMPORT_DISCOVERING:
	dout(10) << "import state=discovering : clearing state" << dendl;
	// 尚未固定路径对象，删除发现记录即可。
	import_reverse_discovering(df);
	break;

      case IMPORT_DISCOVERED:
	ceph_assert(diri);
	dout(10) << "import state=discovered : unpinning inode " << *diri << dendl;
	// 已固定根索引节点，撤销时归还引用。
	import_reverse_discovered(df, diri);
	break;

      case IMPORT_PREPPING:
	ceph_assert(dir);
	dout(10) << "import state=prepping : unpinning base+bounds " << *dir << dendl;
	// 边界尚在打开，按已取得的准备资源回退。
	import_reverse_prepping(dir, q->second);
	break;

      case IMPORT_PREPPED:
	ceph_assert(dir);
	dout(10) << "import state=prepped : unpinning base+bounds, unfreezing " << *dir << dendl;
	{
	  set<CDir*> bounds;
	  mdcache->get_subtree_bounds(dir, bounds);
	  // 准备完成后先撤销导入根及边界上的固定。
	  import_remove_pins(dir, bounds);
	  
	  // adjust auth back to the exporter
	  // 尚未接收目录内容，权威退回源端。
	  mdcache->adjust_subtree_auth(dir, q->second.peer);

	  // notify bystanders ; wait in aborting state
	  // 旁观者可能已经收到警告，等更正确认后再解冻。
	  q->second.state = IMPORT_ABORTING;
	  import_notify_abort(dir, bounds);
	  ceph_assert(g_conf()->mds_kill_import_at != 10);
	}
	break;

      case IMPORT_LOGGINGSTART:
	ceph_assert(dir);
	dout(10) << "import state=loggingstart : reversing import on " << *dir << dendl;
	// 尚未向源端确认导入日志，可以直接回滚。
	import_reverse(dir);
	break;

      case IMPORT_ACKING:
	ceph_assert(dir);
	// hrm.  make this an ambiguous import, and wait for exporter recovery to disambiguate
	dout(10) << "import state=acking : noting ambiguous import " << *dir << dendl;
	{
	  set<CDir*> bounds;
	  mdcache->get_subtree_bounds(dir, bounds);
	  // 保留边界供 handle_resolve 核对，旧权威仍声明管辖该根就回滚，否则完成接管。
	  mdcache->add_ambiguous_import(dir, bounds);
	}
	break;
	
      case IMPORT_FINISHING:
	ceph_assert(dir);
	dout(10) << "import state=finishing : finishing import on " << *dir << dendl;
	// 已收到首轮结束消息，源端退出也可在本地完成接管并通知副本。
	import_finish(dir, true);
	break;

      // 正在等待撤销确认，无需再次发起回滚。
      case IMPORT_ABORTING:
	ceph_assert(dir);
	dout(10) << "import state=aborting : ignoring repeat failure " << *dir << dendl;
	break;
      }
    } else {
      auto bystanders_entry = q->second.bystanders.find(who);
      if (bystanders_entry != q->second.bystanders.end()) {
	// 退出的是旁观者，只消除它对后续通知的依赖。
	q->second.bystanders.erase(bystanders_entry);
	if (q->second.state == IMPORT_ABORTING) {
	  ceph_assert(dir);
	  dout(10) << "faking export_notify_ack from mds." << who
		   << " on aborting import " << *dir << " from mds." << q->second.peer
		   << dendl;
	  // 撤销所需的最后一个应答不再可能到达，直接推进解冻。
	  if (q->second.bystanders.empty())
	    import_reverse_unfreeze(dir);
	}
      }
    }

    // next!
    q = next;
  }

  // 所有导入导出记录检查完毕，逐一解除为遍历加的临时引用。
  for (const auto& dir : pinned_dirs) {
    dout(10) << "removing temp auth_pin on " << *dir << dendl;
    dir->auth_unpin(this);
  }  
}



void Migrator::show_importing()
{  
  dout(10) << dendl;
  for (map<dirfrag_t,import_state_t>::iterator p = import_state.begin();
       p != import_state.end();
       ++p) {
    CDir *dir = mdcache->get_dirfrag(p->first);
    if (dir) {
      dout(10) << " importing from " << p->second.peer
	       << ": (" << p->second.state << ") " << get_import_statename(p->second.state)
	       << " " << p->first << " " << *dir << dendl;
    } else {
      dout(10) << " importing from " << p->second.peer
	       << ": (" << p->second.state << ") " << get_import_statename(p->second.state)
	       << " " << p->first << dendl;
    }
  }
}

void Migrator::show_exporting() 
{
  dout(10) << dendl;
  for (const auto& [dir, state] : export_state) {
    dout(10) << " exporting to " << state.peer
	     << ": (" << state.state << ") " << get_export_statename(state.state)
	     << " " << dir->dirfrag() << " " << *dir << dendl;
  }
}

// 返回导出阶段号，未登记的目录返回零。
int Migrator::is_exporting(CDir *dir) const {
  auto it = export_state.find(dir);
  if (it != export_state.end()) return it->second.state;
  return 0;
}

// 允许在本地目录尚未打开时按分片号查询导入阶段。
int Migrator::is_importing(dirfrag_t df) const {
  auto it = import_state.find(df);
  if (it != import_state.end()) return it->second.state;
  return 0;
}

// 判断恢复时应按权威尚未完全确定来处理的导入。
bool Migrator::is_ambiguous_import(dirfrag_t df) const {
  auto it = import_state.find(df);
  if (it == import_state.end())
    return false;
  // 从提交导入开始日志到完成接管都在范围内，撤销阶段除外。
  if (it->second.state >= IMPORT_LOGGINGSTART &&
	it->second.state < IMPORT_ABORTING)
    return true;
  return false;
}

// 调用方须先确认导入记录仍存在。
int Migrator::get_import_state(dirfrag_t df) const {
  auto it = import_state.find(df);
  ceph_assert(it != import_state.end());
  return it->second.state;
}

// 恢复时用源排名核对收到的子树声明。
int Migrator::get_import_peer(dirfrag_t df) const {
  auto it = import_state.find(df);
  ceph_assert(it != import_state.end());
  return it->second.peer;
}

// 只对正在导出的目录读取精确阶段。
int Migrator::get_export_state(CDir *dir) const {
  auto it = export_state.find(dir);
  ceph_assert(it != export_state.end());
  return it->second.state;
}

// 警告阶段以不在等待集合中表示无需再等该排名。
bool Migrator::export_has_warned(CDir *dir, mds_rank_t who) {
  auto it = export_state.find(dir);
  ceph_assert(it != export_state.end());
  ceph_assert(it->second.state == EXPORT_WARNING);
  return (it->second.warning_ack_waiting.count(who) == 0);
}

// 最终通知阶段检查指定副本是否仍欠应答。
bool Migrator::export_has_notified(CDir *dir, mds_rank_t who) const {
  auto it = export_state.find(dir);
  ceph_assert(it != export_state.end());
  ceph_assert(it->second.state == EXPORT_NOTIFYING);
  return (it->second.notify_ack_waiting.count(who) == 0);
}

// 记录遇到冻结的远端权威引用请求，供停滞检查判断互等。
void Migrator::export_freeze_inc_num_waiters(CDir *dir) {
  auto it = export_state.find(dir);
  ceph_assert(it != export_state.end());
  it->second.num_remote_waiters++;
}

void Migrator::audit()
{
  if (!g_conf()->subsys.should_gather<ceph_subsys_mds, 5>())
    return;  // hrm.

  // import_state
  show_importing();
  for (map<dirfrag_t,import_state_t>::iterator p = import_state.begin();
       p != import_state.end();
       ++p) {
    if (p->second.state == IMPORT_DISCOVERING)
      continue;
    if (p->second.state == IMPORT_DISCOVERED) {
      CInode *in = mdcache->get_inode(p->first.ino);
      ceph_assert(in);
      continue;
    }
    CDir *dir = mdcache->get_dirfrag(p->first);
    ceph_assert(dir);
    if (p->second.state == IMPORT_PREPPING)
      continue;
    if (p->second.state == IMPORT_ABORTING) {
      ceph_assert(!dir->is_ambiguous_dir_auth());
      ceph_assert(dir->get_dir_auth().first != mds->get_nodeid());
      continue;
    }
    ceph_assert(dir->is_ambiguous_dir_auth());
    ceph_assert(dir->authority().first  == mds->get_nodeid() ||
	   dir->authority().second == mds->get_nodeid());
  }

  // export_state
  show_exporting();
  for (map<CDir*,export_state_t>::iterator p = export_state.begin();
       p != export_state.end();
       ++p) {
    CDir *dir = p->first;
    if (p->second.state == EXPORT_LOCKING ||
	p->second.state == EXPORT_DISCOVERING ||
	p->second.state == EXPORT_FREEZING ||
	p->second.state == EXPORT_CANCELLING)
      continue;
    ceph_assert(dir->is_ambiguous_dir_auth());
    ceph_assert(dir->authority().first  == mds->get_nodeid() ||
	   dir->authority().second == mds->get_nodeid());
  }

  // ambiguous+me subtrees should be importing|exporting

  // write me
}





// ==========================================================
// EXPORT

// 将均衡请求放入限流队列，允许当前调用立即启动导出。
void Migrator::export_dir_nicely(CDir *dir, mds_rank_t dest)
{
  // enqueue
  dout(7) << *dir << " to " << dest << dendl;
  // 队列只保存分片号和目的排名，排队期间无需固定目录对象。
  export_queue.push_back(pair<dirfrag_t,mds_rank_t>(dir->dirfrag(), dest));

  // 有可用预算就从队首开始处理。
  maybe_do_queued_export();
}

// 同时按已估算字节和仍在取锁的任务限制排队导出。
void Migrator::maybe_do_queued_export()
{
  static bool running;
  // 同步取消可能再次调用调度函数，交给外层循环继续取队首。
  if (running)
    return;
  running = true;

  // 总预算取单次目标字节数的两倍。
  uint64_t max_total_size = max_export_size * 2;

  // 给每个尚未估算的任务和即将启动的任务各预留一份额度。
  while (!export_queue.empty() &&
	 max_total_size > total_exporting_size &&
	 max_total_size - total_exporting_size >=
	 max_export_size * (num_locking_exports + 1)) {

    dirfrag_t df = export_queue.front().first;
    mds_rank_t dest = export_queue.front().second;
    // 先出队再发起请求，失效的候选项不会反复阻塞队首。
    export_queue.pop_front();
    
    // 重新查找分片，跳过已被淘汰或已移交权威的目录。
    CDir *dir = mdcache->get_dirfrag(df);
    if (!dir) continue;
    if (!dir->is_auth()) continue;

    dout(7) << "nicely exporting to mds." << dest << " " << *dir << dendl;

    // 由直接导出入口复查冻结、隔离和目标可用性。
    export_dir(dir, dest);
  }

  // 结束本轮遍历，允许后续释放预算时再次调度。
  running = false;
}




// 树冻结等待者同时保留目录对象和注册时的事务号。
class C_MDC_ExportFreeze : public MigratorContext {
  // 固定的是导出根对象，权威引用可在冻结完成前释放。
  CDir *dir;   // dir i'm exporting
  // 回调到达时原迁移可能已被另一轮替代。
  uint64_t tid;
public:
  // 在注册等待期间防止目录指针失效。
  C_MDC_ExportFreeze(Migrator *m, CDir *e, uint64_t t) :
    MigratorContext(m), dir(e), tid(t) {
    dir->get(CDir::PIN_PTRWAITER);
  }
  // 取消冻结也会唤醒等待者，只有成功才发送准备消息。
  void finish(int r) override {
    if (r >= 0)
      mig->export_frozen(dir, tid);
    // 无论成功与否都归还等待期间的引用。
    dir->put(CDir::PIN_PTRWAITER);
  }
};


// 冻结后重新尝试取锁，任何一项不能立即取得就交给调用者取消。
bool Migrator::export_try_grab_locks(CDir *dir, MutationRef& mut)
{
  CInode *diri = dir->get_inode();

  // 先检查根上的目录统计和递归统计能否同时写入。
  if (!diri->filelock.can_wrlock(diri->get_loner()) ||
      !diri->nestlock.can_wrlock(diri->get_loner()))
    return false;

  MutationImpl::LockOpVec lov;

  set<CDir*> wouldbe_bounds;
  set<CInode*> bound_inodes;
  // 重新计算潜在边界，发现阶段释放锁后分片布局可能已变。
  mdcache->get_wouldbe_subtree_bounds(dir, wouldbe_bounds);
  // 同一索引节点可对应多个边界分片，先去重再锁分片树。
  for (auto& bound : wouldbe_bounds)
    bound_inodes.insert(bound->get_inode());
  for (auto& in : bound_inodes)
    lov.add_rdlock(&in->dirfragtreelock);

  // 根自身的分片布局也必须保持稳定。
  lov.add_rdlock(&diri->dirfragtreelock);

  CInode* in = diri;
  // 沿投影父链逐级保护快照关系，直到没有父目录项。
  while (true) {
    lov.add_rdlock(&in->snaplock);
    CDentry* pdn = in->get_projected_parent_dn();
    if (!pdn)
      break;
    in = pdn->get_dir()->get_inode();
  }

  // 这里使用普通变更对象，失败不会排队重试，已取的锁由取消路径释放。
  if (!mds->locker->rdlock_try_set(lov, mut))
    return false;

  // 读锁齐备后把两把统计写锁登记到同一变更对象。
  mds->locker->wrlock_force(&diri->filelock, mut);
  mds->locker->wrlock_force(&diri->nestlock, mut);

  return true;
}


/** export_dir(dir, dest)
 * public method to initiate an export.
 * will fail if the directory is freezing, frozen, unpinnable, or root. 
 */
// 发起一次本地权威分片到其他活动排名的直接迁移。
void Migrator::export_dir(CDir *dir, mds_rank_t dest)
{
  ceph_assert(dir->is_auth());
  ceph_assert(dest != mds->get_nodeid());
   
  // 按投影父目录判断正在变动的目录归属。
  CDir* parent = dir->inode->get_projected_parent_dir();
  // 停机迁出和没有当前条目的分片可以绕过此处的导出策略检查。
  if (!mds->is_stopping() && !dir->is_exportable(dest) && dir->get_num_head_items() > 0) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": dir is export pinned" << dendl;
    return;
  // 仅活动或正在停止的本端可发起迁移。
  } else if (!(mds->is_active() || mds->is_stopping())) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": not active" << dendl;
    return;
  // 只读缓存不能记录权威变更。
  } else if (mdcache->is_readonly()) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": read-only FS, no exports for now" << dendl;
    return;
  // 接收方必须已进入活动状态。
  } else if (!mds->mdsmap->is_active(dest)) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": destination not active" << dendl;
    return;
  // 集群降级时不启动新的交接。
  } else if (mds->is_cluster_degraded()) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": cluster degraded" << dendl;
    return;
  // 系统目录不走普通子树迁移。
  } else if (dir->inode->is_system()) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": is a system directory" << dendl;
    return;
  // 避免与已有冻结操作争用同一目录。
  } else if (dir->is_frozen() || dir->is_freezing()) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": is frozen" << dendl;
    return;
  // 每个分片只能绑定一个导出事务。
  } else if (dir->state_test(CDir::STATE_EXPORTING)) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": already exporting" << dendl;
    return;
  // 孤儿目录下的分片只允许交给该孤儿目录所属的排名。
  } else if (parent && parent->inode->is_stray()
             && parent->get_parent_dir()->ino() != MDS_INO_MDSDIR(dest)) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": in stray directory" << dendl;
    return;
  // 已静默的索引节点不能启动迁移。
  } else if (dir->inode->is_quiesced()) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": is quiesced" << dendl;
    return;
  // 沿快照域检查子卷隔离状态，子卷根未缓存时此检查不会据此拒绝导出。
  } else if (dir->inode->is_under_quarantine()) {
    dout(7) << "Cannot export to mds." << dest << " " << *dir << ": is under quarantine" << dendl;
    return;
  }

  if (unlikely(g_conf()->mds_thrash_exports)) {
    // create random subtree bound (which will not be exported)
    std::vector<CDir*> ls;
    for (auto p = dir->begin(); p != dir->end(); ++p) {
      auto dn = p->second;
      CDentry::linkage_t *dnl= dn->get_linkage();
      if (dnl->is_primary()) {
	CInode *in = dnl->get_inode();
	if (in->is_dir()) {
          auto&& dirs = in->get_nested_dirfrags();
          ls.insert(std::end(ls), std::begin(dirs), std::end(dirs));
        }
      }
    }
    if (ls.size() > 0) {
      int n = rand() % ls.size();
      auto p = ls.begin();
      while (n--) ++p;
      CDir *bd = *p;
      if (!(bd->is_frozen() || bd->is_freezing())) {
	ceph_assert(bd->is_auth());
	dir->state_set(CDir::STATE_AUXSUBTREE);
	mdcache->adjust_subtree_auth(dir, mds->get_nodeid());
	dout(7) << "create aux subtree " << *bd << " under " << *dir << dendl;
      }
    }
  }

  dout(4) << "Starting export to mds." << dest << " " << *dir << dendl;

  // 用默认增量维持目标活跃度，以便后续等待映射认可目的排名。
  mds->hit_export_target(dest, -1);

  // 这份权威引用使树冻结必须等到发现应答或取消才能结束。
  dir->auth_pin(this);
  // 在分派前标记目录，阻止重复选择。
  dir->mark_exporting();

  // 借用内部请求的取锁、等待和重派机制。
  MDRequestRef mdr = mdcache->request_start_internal(CEPH_MDS_OP_EXPORTDIR);
  mdr->more()->export_dir = dir;
  // 请求额外固定目录对象，独立于阻止冻结的权威引用。
  mdr->pin(dir);

  ceph_assert(export_state.count(dir) == 0);
  export_state_t& stat = export_state[dir];
  // 还没有估算大小，暂按取锁任务占用调度名额。
  num_locking_exports++;
  stat.set_state(EXPORT_LOCKING);
  stat.peer = dest;
  // 让对端消息和本地回调都能核对同一个请求号。
  stat.tid = mdr->reqid.tid;
  // 记录保留请求，供发现成功时结束或取消时终止。
  stat.mut = mdr;

  // 经缓存内部请求分派进入导出取锁流程。
  mdcache->dispatch_request(mdr);
}

/*
 * check if directory is too large to be export in whole. If it is,
 * choose some subdirs, whose total size is suitable.
 */
// 按估算字节深度优先选择可整体迁出的分片，允许返回多个较小子树。
void Migrator::maybe_split_export(CDir* dir, uint64_t max_size, bool null_okay,
				  vector<pair<CDir*, size_t> >& results)
{
  // 以下常量是分片、索引节点、能力及不同链接的估算开销，并非实际编码长度。
  static const unsigned frag_size = 800;
  static const unsigned inode_size = 1000;
  static const unsigned cap_size = 80;
  static const unsigned remote_size = 10;
  static const unsigned null_size = 1;

  // state for depth-first search
  // 每层保存遍历断点和已完成的子树，回退时再决定能否整体迁出。
  struct LevelData {
    // 本层对应一个目录分片。
    CDir *dir;
    // 从子目录返回后继续处理下一条目录项。
    CDir::dentry_key_map::iterator iter;
    // 本层只累计分片自身和直属条目的估算字节。
    size_t dirfrag_size = frag_size;
    // 可完整迁出的下层分片另行累计，避免重复计算。
    size_t subdirs_size = 0;
    // 遇到不能同行的分片时沿栈向上清除此标记。
    bool complete = true;
    // 同一目录尚待访问的其他分片。
    vector<CDir*> siblings;
    // 暂存能被本层合并的子树根和各自的总大小。
    vector<pair<CDir*, size_t> > subdirs;
    // 栈扩容时保留已有遍历进度。
    LevelData(const LevelData&) = default;
    // 新层从分片首个缓存目录项开始。
    LevelData(CDir *d) :
      dir(d), iter(d->begin()) {}
  };

  vector<LevelData> stack;
  stack.emplace_back(dir);

  // 只累计已遍历完整的层本身，控制本批选择规模。
  size_t found_size = 0;
  // 不完整层自身的估算量用于判断是否可以返回空结果。
  size_t skipped_size = 0;

  // 每轮扫描栈顶分片，遇到子目录先下钻再回到断点。
  for (;;) {
    auto& data = stack.back();
    CDir *cur = data.dir;
    auto& it = data.iter;
    auto& dirfrag_size = data.dirfrag_size;

    while(it != cur->end()) {
      CDentry *dn = it->second;
      // 先推进迭代器，避免返回父层后重复计算同一条目。
      ++it;

      // 所有链接类型都要传输名称。
      dirfrag_size += dn->name.size();
      // 空链接不携带目标索引节点。
      if (dn->get_linkage()->is_null()) {
	dirfrag_size += null_size;
	continue;
      }
      // 远程链接只估算引用本身，不沿它继续遍历。
      if (dn->get_linkage()->is_remote()) {
	dirfrag_size += remote_size;
	continue;
      }

      CInode *in = dn->get_linkage()->get_inode();
      // 主链接还要携带索引节点和每个客户端的能力。
      dirfrag_size += inode_size;
      dirfrag_size += in->get_client_caps().size() * cap_size;

      if (in->is_dir()) {
	// 只进入嵌套分片，倒排后可从末尾依次取出。
	auto ls = in->get_nested_dirfrags();
	std::reverse(ls.begin(), ls.end());

	bool complete = true;
	for (auto p = ls.begin(); p != ls.end(); ) {
	  // 正在导出或单独冻结的分片不加入候选。
	  if ((*p)->state_test(CDir::STATE_EXPORTING) ||
	      (*p)->is_freezing_dir() || (*p)->is_frozen_dir()) {
	    complete = false;
	    p = ls.erase(p);
	  } else {
	    ++p;
	  }
	}
	if (!complete) {
	  // skip exporting dir's ancestors. because they can't get
	  // frozen (exporting dir's parent inode is auth pinned).
	  // 任一后代被跳过，沿途祖先都不能作为完整子树合并。
	  for (auto p = stack.rbegin(); p < stack.rend(); ++p) {
	    if (!p->complete)
	      break;
	    p->complete = false;
	  }
	}
	if (!ls.empty()) {
	  // 先处理一个可用分片，把同级剩余分片交给新栈帧。
	  stack.emplace_back(ls.back());
	  ls.pop_back();
	  stack.back().siblings.swap(ls);
	  break;
	}
      }
    }
    // did above loop push new dirfrag into the stack?
    // 已下钻时从新栈顶继续，暂不结算父层。
    if (stack.back().dir != cur)
      continue;

    if (data.complete) {
      // 本层完整时才把下级总量合入候选大小。
      auto cur_size = data.subdirs_size + dirfrag_size;
      // we can do nothing with large dirfrag
      // 已找到超过半份预算且当前整树达到上限时，保留下层候选并停止合并。
      if (cur_size >= max_size && found_size * 2 > max_size)
	break;

      // 下级已各自计过，此处只加本层直属开销。
      found_size += dirfrag_size;

      if (stack.size() > 1) {
	auto& parent = stack[stack.size() - 2];
	// 将整棵子树作为父层的一个候选，之后可被更大的完整子树替代。
	parent.subdirs.emplace_back(cur, cur_size);
	parent.subdirs_size += cur_size;
      }
    } else {
      // can't merge current dirfrag to its parent if there is skipped subdir
      // 本层无法整体导出，直接收下已完成的下级候选。
      results.insert(results.end(), data.subdirs.begin(), data.subdirs.end());
      skipped_size += dirfrag_size;
    }

    vector<CDir*> ls;
    // 弹栈前保留同级分片，以便遍历完一个分片后切到下一个。
    ls.swap(data.siblings);

    stack.pop_back();
    // 已回退到根之外，遍历结束。
    if (stack.empty())
      break;

    // 达到估算目标后不再展开其他分片。
    if (found_size >= max_size)
      break;

    // next dirfrag
    if (!ls.empty()) {
      // 同级分片共享父层，各自重新计算直属开销。
      stack.emplace_back(ls.back());
      ls.pop_back();
      stack.back().siblings.swap(ls);
    }
  }

  // 提前停止时收集所有尚未合并到上层的完整候选。
  for (auto& p : stack)
    results.insert(results.end(), p.subdirs.begin(), p.subdirs.end());

  // 没有更小候选时通常退回原根，允许空结果且跳过了部分内容时例外。
  if (results.empty() && (!skipped_size || !null_okay))
    results.emplace_back(dir, found_size + skipped_size);
}

// 等待映射或目录创建后，用原请求重新检查导出条件。
class C_M_ExportDirWait : public MigratorContext {
  // 持有内部请求直到等待回调完成。
  MDRequestRef mdr;
  // 保存重新检查目标资格时使用的计数。
  int count;
public:
  // 注册时捕获下一次分派所需的请求和计数。
  C_M_ExportDirWait(Migrator *m, MDRequestRef mdr, int count)
    : MigratorContext(m), mdr(mdr), count(count) {}
  // 唤醒本身不保证仍可迁移，重新进入完整检查。
  void finish(int r) override {
    mig->dispatch_export_dir(mdr, count);
  }
};

// 驱动内部导出请求取锁，再决定整体冻结还是拆成子任务。
void Migrator::dispatch_export_dir(const MDRequestRef& mdr, int count)
{
  CDir *dir = mdr->more()->export_dir;
  auto* diri = dir->get_inode();
  dout(7) << *mdr << " " << *dir << dendl;

  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  // 已撤销或同一目录已换事务时，旧回调不能操作新记录。
  if (it == export_state.end() || it->second.tid != mdr->reqid.tid) {
    // export must have aborted.
    dout(7) << "export must have aborted " << *mdr << dendl;
    ceph_assert(mdr->killed || mdr->aborted);
    // 中止的旧请求要清掉中止标志再交给请求层终止。
    if (mdr->aborted) {
      mdr->aborted = false;
      mdcache->request_kill(mdr);
    }
    return;
  }
  ceph_assert(it->second.state == EXPORT_LOCKING);

  // 对端取锁出错或等待期间出现其他冻结时撤销本次导出。
  if (mdr->more()->peer_error || dir->is_frozen() || dir->is_freezing()) {
    dout(7) << "wouldblock|freezing|frozen, canceling export" << dendl;
    export_try_cancel(dir);
    return;
  }

  mds_rank_t dest = it->second.peer;
  // 活动排名还须出现在本端认可的导出目标中。
  if (!mds->is_export_target(dest)) {
    dout(7) << "dest is not yet an export target" << dendl;
    // 计数超过三时仍未获准就取消，避免无限等待映射。
    if (count > 3) {
      dout(7) << "dest has not been added as export target after three MDSMap epochs, canceling export" << dendl;
      export_try_cancel(dir);
      return;
    }

    // 等映射前释放请求持有的锁和本地权威引用，迁移器另持的根引用仍阻止冻结完成。
    mds->locker->drop_locks(mdr.get());
    mdr->drop_local_auth_pins();

    // 将递增后的计数交给映射等待者。
    mds->wait_for_mdsmap(mds->mdsmap->get_epoch(), new C_M_ExportDirWait(this, mdr, count+1));
    return;
  }

  // 父目录项尚未建立时无法构造发现路径。
  if (!dir->inode->get_parent_dn()) {
    dout(7) << "waiting for dir to become stable before export: " << *dir << dendl;
    // 等待目录创建完成后从计数一重新分派。
    dir->add_waiter(CDir::WAIT_CREATED, new C_M_ExportDirWait(this, mdr, 1));
    return;
  }

  // locks?
  // 已取齐锁的重入请求无需重复登记锁。
  if (!(mdr->locking_state & MutationImpl::ALL_LOCKED)) {
    /* We cannot afford blocking for quiesce with tree frozen.
     * Otherwise, this can create deadlock where some quiesce_inode requests
     * (on inodes in the dirfrag) are blocked on a frozen tree and the
     * export_dir request is blocked on the queiscelock for the directory
     * inode's quiescelock.
     */
    // 不让导出等待静默锁，否则静默子请求也可能反过来等待树解冻。
    if (diri->will_block_for_quiesce(mdr)) {
      dout(10) << __func__ << ": aborting to avoid a deadlock with quiesce" << dendl;
      // 标明请求已中止，再由统一取消路径释放引用。
      mdr->aborted = true;
      export_try_cancel(dir);
      return;
    }

    MutationImpl::LockOpVec lov;
    // If auth MDS of the subtree root inode is neither the exporter MDS
    // nor the importer MDS and it gathers subtree root's fragstat/neststat
    // while the subtree is exporting. It's possible that the exporter MDS
    // and the importer MDS both are auth MDS of the subtree root or both
    // are not auth MDS of the subtree root at the time they receive the
    // lock messages. So the auth MDS of the subtree root inode may get no
    // or duplicated fragstat/neststat for the subtree root dirfrag.
    // 协调目录与递归统计的汇集，避免交接两端重复上报或同时漏报。
    lov.lock_scatter_gather(&dir->get_inode()->filelock);
    lov.lock_scatter_gather(&dir->get_inode()->nestlock);
    // 本地掌管根索引节点时主动请求两把统计锁进入分散状态。
    if (dir->get_inode()->is_auth()) {
      dir->get_inode()->filelock.set_scatter_wanted();
      dir->get_inode()->nestlock.set_scatter_wanted();
    }
    // 读锁固定根的分片划分，防止取锁过程中重新分片。
    lov.add_rdlock(&dir->get_inode()->dirfragtreelock);

    // 未取得整组锁时退出本轮，仅已中止的请求立即撤销。
    if (!mds->locker->acquire_locks(mdr, lov, nullptr, {}, true)) {
      if (mdr->aborted)
	export_try_cancel(dir);
      return;
    }

    // 清空待申请列表，已取得的锁仍由请求持有。
    lov.clear();
    // bound dftlocks:
    // NOTE: We need to take an rdlock on bounding dirfrags during
    //  migration for a rather irritating reason: when we export the
    //  bound inode, we need to send scatterlock state for the dirfrags
    //  as well, so that the new auth also gets the correct info.  If we
    //  race with a refragment, this info is useless, as we can't
    //  redivvy it up.  And it's needed for the scatterlocks to work
    //  properly: when the auth is in a sync/lock state it keeps each
    //  dirfrag's portion in the local (auth OR replica) dirfrag.
    set<CDir*> wouldbe_bounds;
    set<CInode*> bound_inodes;
    // 按当前布局找出迁移范围外的子树根。
    mdcache->get_wouldbe_subtree_bounds(dir, wouldbe_bounds);
    // 多个边界分片可能共用一棵分片树，每棵只读锁一次。
    for (auto& bound : wouldbe_bounds)
      bound_inodes.insert(bound->get_inode());
    for (auto& in : bound_inodes)
      lov.add_rdlock(&in->dirfragtreelock);

    // 请求版取锁失败会登记重试并释放已有锁和本地权威引用。
    if (!mds->locker->rdlock_try_set(lov, mdr))
      return;

    // 再沿祖先取得快照读锁，失败后由锁等待者重新分派。
    if (!mds->locker->try_rdlock_snap_layout(dir->get_inode(), mdr))
      return;

    // 根、边界和快照关系都受保护后才标记取锁完成。
    mdr->locking_state |= MutationImpl::ALL_LOCKED;
  }

  ceph_assert(g_conf()->mds_kill_export_at != 1);

  auto parent = it->second.parent;

  vector<pair<CDir*, size_t> > results;
  // 已拆出的子任务允许因遇到忙分片而暂时选不到候选。
  maybe_split_export(dir, max_export_size, (bool)parent, results);

  // 仅当候选只有原根时才沿用当前事务。
  if (results.size() == 1 && results.front().first == dir) {
    // 从按任务预留转为按估算字节记账。
    num_locking_exports--;
    it->second.set_state(EXPORT_DISCOVERING);
    // send ExportDirDiscover (ask target)
    filepath path;
    // 发送可供接收端遍历的路径，同时携带精确分片号及事务号。
    dir->inode->make_path(path);
    auto discover = make_message<MExportDirDiscover>(dir->dirfrag(), path,
						     mds->get_nodeid(),
						     it->second.tid);
    mds->send_message_mds(discover, dest);
    ceph_assert(g_conf()->mds_kill_export_at != 2);

    // 从发现阶段开始监测冻结引用数是否停滞。
    it->second.last_cum_auth_pins_change = ceph_clock_now();
    it->second.approx_size = results.front().second;
    // 把估算大小计入全部在途导出的预算。
    total_exporting_size += it->second.approx_size;

    // start the freeze, but hold it up with an auth_pin.
    // 先启动冻结，发起阶段保留的权威引用仍会阻止其完成。
    dir->freeze_tree();
    ceph_assert(dir->is_freezing_tree());
    // 发现成功只释放迁移器自己的权威引用，树内其他引用排空后才会收到冻结成功回调。
    dir->add_waiter(CDir::WAIT_FROZEN, new C_MDC_ExportFreeze(this, dir, it->second.tid));
    return;
  }

  // 递归拆分时把新增子任务并入原有计数。
  if (parent) {
    parent->pending_children += results.size();
  } else {
    // 首次拆分保留原根、目的地和队列代次，供最后一个子任务重排。
    parent = std::make_shared<export_base_t>(dir->dirfrag(), dest,
					     results.size(), export_queue_gen);
  }

  if (results.empty()) {
    dout(7) << "subtree's children all are under exporting, retry rest parts of parent export "
	    << parent->dirfrag << dendl;
    // 暂无可迁出的子树也要给原根保留重新尝试的机会。
    parent->restart = true;
  } else {
    dout(7) << "subtree is too large, splitting it into: " <<  dendl;
  }

  // 每个候选独立创建请求，分别取锁和等待发现。
  for (auto& p : results) {
    CDir *sub = p.first;
    ceph_assert(sub != dir);
    dout(7) << " sub " << *sub << dendl;

    // 为子树建立独立的冻结阻挡引用和导出标记。
    sub->auth_pin(this);
    sub->mark_exporting();

    // 子事务必须使用自己的请求号，不能沿用父目录的回调身份。
    MDRequestRef _mdr = mdcache->request_start_internal(CEPH_MDS_OP_EXPORTDIR);
    _mdr->more()->export_dir = sub;
    _mdr->pin(sub);

    ceph_assert(export_state.count(sub) == 0);
    auto& stat = export_state[sub];
    // 新任务重新参与取锁预算，实际大小在其分派时重新估算。
    num_locking_exports++;
    stat.set_state(EXPORT_LOCKING);
    stat.peer = dest;
    stat.tid = _mdr->reqid.tid;
    stat.mut = _mdr;
    // 在分派前关联父任务，以便同步失败时也能正确扣减计数。
    stat.parent = parent;
    mdcache->dispatch_request(_mdr);
  }

  // cancel the original one
  // 子任务已接手迁移，取消原请求以释放原根持锁和引用。
  export_try_cancel(dir);
}

// 收齐拆分任务结果后，按原队列代次决定是否再试原根。
void Migrator::child_export_finish(std::shared_ptr<export_base_t>& parent, bool success)
{
  // 任一子树成功迁出都可能使剩余部分适合整体导出。
  if (success)
    parent->restart = true;
  // 只有最后一个结束的子任务负责安排重试。
  if (--parent->pending_children == 0) {
    // 清队列会改变代次，阻止旧计划重新进入新队列。
    if (parent->restart &&
	parent->export_queue_gen == export_queue_gen) {
      // 重新按分片号查找原根并核实本端仍是权威。
      CDir *origin = mdcache->get_dirfrag(parent->dirfrag);
      if (origin && origin->is_auth()) {
	dout(7) << "child_export_finish requeue " << *origin << dendl;
	// 剩余部分放到队首，等待下一次调度。
	export_queue.emplace_front(origin->dirfrag(), parent->dest);
      }
    }
  }
}

/*
 * called on receipt of MExportDirDiscoverAck
 * the importer now has the directory's _inode_ in memory, and pinned.
 */
// 接收方确认已固定根索引节点后，源端才允许冻结完成。
void Migrator::handle_export_discover_ack(const cref_t<MExportDirDiscoverAck> &m)
{
  CDir *dir = mdcache->get_dirfrag(m->get_dirfrag());
  mds_rank_t dest(m->get_source().num());
  ceph_assert(dir);
  
  dout(7) << "from " << m->get_source()
	  << " on " << *dir << dendl;

  // 收到对端响应时刷新导出目标活跃度。
  mds->hit_export_target(dest, -1);

  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  // 同时核对记录、事务号和来源，忽略上一轮发现的迟到回复。
  if (it == export_state.end() ||
      it->second.tid != m->get_tid() ||
      it->second.peer != dest) {
    dout(7) << "must have aborted" << dendl;
  } else {
    ceph_assert(it->second.state == EXPORT_DISCOVERING);

    if (m->is_success()) {
      // move to freezing the subtree
      // 先切换阶段，结束请求时唤起的其他操作才能看到新状态。
      it->second.set_state(EXPORT_FREEZING);
      // 将内部请求移出记录，为冻结后的独立持锁对象腾出位置。
      auto&& mdr = boost::static_pointer_cast<MDRequestImpl>(std::move(it->second.mut));
      ceph_assert(!it->second.mut); // should have been moved out of

      // release locks to avoid deadlock
      ceph_assert(mdr);
      // We should only call request_finish after we changed the state.
      // Other requests may run as part of the finish here, so we want them
      // to see this export in the updated state.
      // 结束请求释放原有锁，避免持锁等待树内操作排空。
      mdcache->request_finish(mdr);

      // 放开发现期间保留的引用，冻结可能从这里继续推进。
      dir->auth_unpin(this);
      ceph_assert(g_conf()->mds_kill_export_at != 3);

    } else {
      dout(7) << "peer failed to discover (not active or quiesced), canceling" << dendl;
      // 接收方已明确拒绝，无需再向它发取消消息。
      export_try_cancel(dir, false);
    }
  }
}

// 会话刷新与目标准备并行，汇合回调只解除会话这一项等待。
class C_M_ExportSessionsFlushed : public MigratorContext {
  // 保留导出根以查找对应的警告集合。
  CDir *dir;
  // 保存刷新发起时的事务号。
  uint64_t tid;
public:
  // 等待期间额外固定目录，取消迁移也不会留下悬空指针。
  C_M_ExportSessionsFlushed(Migrator *m, CDir *d, uint64_t t) :
    MigratorContext(m), dir(d), tid(t) {
    dir->get(CDir::PIN_PTRWAITER);
  }
  // 汇合后重新核对事务，再释放回调自己的引用。
  void finish(int r) override {
    mig->export_sessions_flushed(dir, tid);
    dir->put(CDir::PIN_PTRWAITER);
  }
};

// 允许会话刷新先于准备应答或晚于旁观者警告完成。
void Migrator::export_sessions_flushed(CDir *dir, uint64_t tid)
{
  dout(7) << *dir << dendl;

  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  // 已撤销、正在撤销或事务号不同的回调不能消耗当前等待项。
  if (it == export_state.end() ||
      it->second.state == EXPORT_CANCELLING ||
      it->second.tid != tid) {
    // export must have aborted.
    dout(7) << "export must have aborted on " << dir << dendl;
    return;
  }

  ceph_assert(it->second.state == EXPORT_PREPPING || it->second.state == EXPORT_WARNING);
  ceph_assert(it->second.warning_ack_waiting.count(MDS_RANK_NONE) > 0);
  // 特殊排名只代表会话刷新，不对应真实旁观者。
  it->second.warning_ack_waiting.erase(MDS_RANK_NONE);
  // 必须已进入警告阶段且所有等待项都消失才能同步日志。
  if (it->second.state == EXPORT_WARNING && it->second.warning_ack_waiting.empty())
    export_go(dir);     // start export.
}

// 从边界上溯构造副本路径，让接收端能自上而下补齐目录。
void Migrator::encode_export_prep_trace(bufferlist &final_bl, CDir *bound, 
                                        CDir *dir, export_state_t &es, 
                                        set<inodeno_t> &inodes_added, 
                                        set<dirfrag_t> &dirfrags_added)
{
  ENCODE_START(1, 1, final_bl);

  dout(7) << " started to encode dir " << *bound << dendl;
  CDir *cur = bound;
  bufferlist tracebl;
  // 默认没有新路径内容，后续按首个编码对象改写标记。
  char start = '-';
  
  while (1) {
    // don't repeat inodes
    // 已在其他路径中发送过该索引节点时可复用已有前缀。
    if (inodes_added.count(cur->inode->ino()))
      break;
    inodes_added.insert(cur->inode->ino());

    // prepend dentry + inode
    ceph_assert(cur->inode->is_auth());
    bufferlist bl;
    // 先编码父目录项，再编码它指向的权威索引节点。
    mdcache->encode_replica_dentry(cur->inode->parent, es.peer, bl);
    dout(7) << "  added " << *cur->inode->parent << dendl;
    mdcache->encode_replica_inode(cur->inode, es.peer, bl, mds->mdsmap->get_up_features());
    dout(7) << "  added " << *cur->inode << dendl;
    // 把新找到的祖先放在已编码的后代之前。
    bl.claim_append(tracebl);
    tracebl = std::move(bl);

    cur = cur->get_parent_dir();
    // don't repeat dirfrags
    // 到达已发送分片或导出根时，接收端可直接从目录项开始。
    if (dirfrags_added.count(cur->dirfrag()) || cur == dir) {
      start = 'd';  // start with dentry
      break;
    }
    // 首次遇到的父分片也要传送副本状态。
    dirfrags_added.insert(cur->dirfrag());

    // prepend dir
    mdcache->encode_replica_dir(cur, es.peer, bl);
    dout(7) << "  added " << *cur << dendl;
    bl.claim_append(tracebl);
    tracebl = std::move(bl);
    // 告知解码端先读取分片，再读取目录项和索引节点。
    start = 'f';  // start with dirfrag
  }
  dirfrag_t df = cur->dirfrag();
  // 写入起始分片和首对象类型，再接上去重后的路径内容。
  encode(df, final_bl);
  encode(start, final_bl);
  final_bl.claim_append(tracebl);
  
  ENCODE_FINISH(final_bl);
}

// 冻结完成后重新取锁、固定边界并启动目标准备和会话刷新。
void Migrator::export_frozen(CDir *dir, uint64_t tid)
{
  dout(7) << *dir << dendl;

  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  // 冻结等待者可能晚于取消到达，先核对原事务号。
  if (it == export_state.end() || it->second.tid != tid) {
    dout(7) << "export must have aborted" << dendl;
    return;
  }

  ceph_assert(it->second.state == EXPORT_FREEZING);
  ceph_assert(dir->is_frozen_tree_root());

  // 发现请求已结束，后续锁交给独立变更对象持有。
  it->second.mut = new MutationImpl();

  // ok, try to grab all my locks.
  CInode *diri = dir->get_inode();
  // 本地权威索引节点已经冻结或无法立即重新取齐锁时放弃迁移。
  if ((diri->is_auth() && diri->is_frozen()) ||
      !export_try_grab_locks(dir, it->second.mut)) {
    dout(7) << "export_dir couldn't acquire all needed locks, failing. "
	    << *dir << dendl;
    export_try_cancel(dir);
    return;
  }

  // 仅本端掌管根索引节点时额外固定它的权威。
  if (diri->is_auth())
    it->second.mut->auth_pin(diri);

  mdcache->show_subtrees();

  // CDir::_freeze_tree() should have forced it into subtree.
  // 此时冻结根的两个权威位置都仍指向本端。
  ceph_assert(dir->get_dir_auth() == mds_authority_t(mds->get_nodeid(), mds->get_nodeid()));
  // note the bounds.
  set<CDir*> bounds;
  // 按冻结后的实际子树划分确定不随迁移移动的边界。
  mdcache->get_subtree_bounds(dir, bounds);

  // generate prep message, log entry.
  // 准备消息与发现阶段沿用同一事务号。
  auto prep = make_message<MExportDirPrep>(dir->dirfrag(), it->second.tid);

  // include list of bystanders
  for (const auto &p : dir->get_replicas()) {
    // 接收方以外的根副本都可能需要获知权威变化。
    if (p.first != it->second.peer) {
      dout(10) << "bystander mds." << p.first << dendl;
      prep->add_bystander(p.first);
    }
  }

  // include base dirfrag
  // 先提供根分片副本，作为后续路径的解码起点。
  mdcache->encode_replica_dir(dir, it->second.peer, prep->basedir);
  
  /*
   * include spanning tree for all nested exports.
   * these need to be on the destination _before_ the final export so that
   * dir_auth updates on any nested exports are properly absorbed.
   * this includes inodes and dirfrags included in the subtree, but
   * only the inodes at the bounds.
   *
   * each trace is: df ('-' | ('f' dir | 'd') dentry inode (dir dentry inode)*)
   */
  // 各条边界路径共享去重集合，公共祖先只需发送一次。
  set<inodeno_t> inodes_added;
  set<dirfrag_t> dirfrags_added;

  // check bounds
  for (auto &bound : bounds){
    // pin it.
    // 固定边界并标记，使后续递归编码停在此处。
    bound->get(CDir::PIN_EXPORTBOUND);
    bound->state_set(CDir::STATE_EXPORTBOUND);

    dout(7) << "  export bound " << *bound << dendl;
    // 分开列出边界号和抵达它所需的路径。
    prep->add_bound( bound->dirfrag() );
    
    bufferlist final_bl;
    // 只补齐缺少的祖先，边界内部的目录内容不随迁移发送。
    encode_export_prep_trace(final_bl, bound, dir, it->second, inodes_added, dirfrags_added);
    prep->add_trace(final_bl);
  }

  // send.
  // 先登记等待准备应答，再向目标发送边界信息。
  it->second.set_state(EXPORT_PREPPING);
  mds->send_message_mds(prep, it->second.peer);
  ceph_assert(g_conf()->mds_kill_export_at != 4);

  // make sure any new instantiations of caps are flushed out
  ceph_assert(it->second.warning_ack_waiting.empty());

  ceph_assert(it->second.export_client_set.empty());
  // 收集本次实际随迁的客户端，避免遗漏仍在途的能力消息。
  get_export_client_set(dir, it->second.export_client_set);

  MDSGatherBuilder gather(g_ceph_context);
  // 让服务器刷新相关客户端会话，和目标打开边界并行进行。
  mds->server->flush_client_sessions(it->second.export_client_set, gather);
  // 有异步子任务时才添加会话等待项。
  if (gather.has_subs()) {
    it->second.warning_ack_waiting.insert(MDS_RANK_NONE);
    // 先安装最终回调再激活汇合，兼容子任务已完成的情况。
    gather.set_finisher(new C_M_ExportSessionsFlushed(this, dir, it->second.tid));
    gather.activate();
  }
}

// 只在迁移范围内遍历主链接，按客户端去重。
void Migrator::get_export_client_set(CDir *dir, set<client_t>& client_set)
{
  deque<CDir*> dfs;
  dfs.push_back(dir);
  // 逐个取出待扫描分片，把下一层分片追加到队尾。
  while (!dfs.empty()) {
    CDir *dir = dfs.front();
    dfs.pop_front();
    for (auto& p : *dir) {
      CDentry *dn = p.second;
      // 空链接和远程链接都不携带本地权威索引节点。
      if (!dn->get_linkage()->is_primary())
	continue;
      CInode *in = dn->get_linkage()->get_inode();
      if (in->is_dir()) {
	// directory?
	auto&& ls = in->get_dirfrags();
	for (auto& q : ls) {
	  // 边界分片属于独立子树，不能继续向内收集。
	  if (!q->state_test(CDir::STATE_EXPORTBOUND)) {
	    // include nested dirfrag
	    ceph_assert(q->get_dir_auth().first == CDIR_AUTH_PARENT);
	    dfs.push_back(q); // it's ours, recurse (later)
	  }
	}
      }
      // 同一客户端持有多个节点的能力也只需刷新一次会话。
      for (auto& q : in->get_client_caps()) {
	client_set.insert(q.first);
      }
    }
  }
}

// 单节点迁移只收集该索引节点的能力持有者。
void Migrator::get_export_client_set(CInode *in, set<client_t>& client_set)
{
  for (const auto &p : in->get_client_caps()) {
    client_set.insert(p.first);
  }
}

// 目标确认准备完成后，通知旁观者进入双权威过渡期。
void Migrator::handle_export_prep_ack(const cref_t<MExportDirPrepAck> &m)
{
  CDir *dir = mdcache->get_dirfrag(m->get_dirfrag());
  mds_rank_t dest(m->get_source().num());
  ceph_assert(dir);

  dout(7) << *dir << dendl;

  // 更新目标活跃度以维持迁移关系。
  mds->hit_export_target(dest, -1);

  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  // 忽略已经取消或来源、事务号不匹配的准备应答。
  if (it == export_state.end() ||
      it->second.tid != m->get_tid() ||
      it->second.peer != mds_rank_t(m->get_source().num())) {
    // export must have aborted.  
    dout(7) << "export must have aborted" << dendl;
    return;
  }
  ceph_assert(it->second.state == EXPORT_PREPPING);

  // 对端准备失败已自行回退，源端只撤销本地准备。
  if (!m->is_success()) {
    dout(7) << "peer couldn't acquire all needed locks or wasn't active, canceling" << dendl;
    export_try_cancel(dir, false);
    return;
  }

  ceph_assert(g_conf()->mds_kill_export_at != 5);
  // send warnings
  set<CDir*> bounds;
  // 警告消息携带边界，防止旁观者把嵌套子树划入迁移范围。
  mdcache->get_subtree_bounds(dir, bounds);

  // 此前唯一可能存在的等待项是尚未完成的会话刷新。
  ceph_assert(it->second.warning_ack_waiting.empty() ||
         (it->second.warning_ack_waiting.size() == 1 &&
	  it->second.warning_ack_waiting.count(MDS_RANK_NONE) > 0));
  ceph_assert(it->second.notify_ack_waiting.empty());

  for (const auto &p : dir->get_replicas()) {
    // 接收方直接参与交接，不作为旁观者等待。
    if (p.first == it->second.peer) continue;
    // 降级时跳过当前不能处理警告的副本所在排名。
    if (mds->is_cluster_degraded() &&
	!mds->mdsmap->is_clientreplay_or_active_or_stopping(p.first))
      continue;  // only if active
    // 两轮确认分开记账，首轮完成后还要等待最终权威通知。
    it->second.warning_ack_waiting.insert(p.first);
    it->second.notify_ack_waiting.insert(p.first);  // we'll eventually get a notifyack, too!

    // 要求副本把源端单独负责改为源端在前、目标在后的双权威。
    auto notify = make_message<MExportDirNotify>(dir->dirfrag(), it->second.tid, true,
        mds_authority_t(mds->get_nodeid(),CDIR_AUTH_UNKNOWN),
        mds_authority_t(mds->get_nodeid(),it->second.peer));
    // 将同一组边界附到每个副本的警告中。
    for (auto &cdir : bounds) {
      notify->get_bounds().push_back(cdir->dirfrag());
    }
    mds->send_message_mds(notify, p.first);
    
  }

  // 完成名单登记后才能由应答或会话回调触发发送。
  it->second.set_state(EXPORT_WARNING);

  ceph_assert(g_conf()->mds_kill_export_at != 6);
  // nobody to warn?
  // 无旁观者且会话也已刷新时可直接开始同步。
  if (it->second.warning_ack_waiting.empty())
    export_go(dir);  // start export.
}


// 日志到达安全位置后，按原事务号继续发送目录。
class C_M_ExportGo : public MigratorContext {
  // 等待日志期间持有根对象引用。
  CDir *dir;
  // 区分同步前后同一目录上的不同事务。
  uint64_t tid;
public:
  // 在登记日志回调前固定根指针。
  C_M_ExportGo(Migrator *m, CDir *d, uint64_t t) :
    MigratorContext(m), dir(d), tid(t) {
    dir->get(CDir::PIN_PTRWAITER);
  }
  // 交回同步后的发送步骤，再归还等待引用。
  void finish(int r) override {
    mig->export_go_synced(dir, tid);
    dir->put(CDir::PIN_PTRWAITER);
  }
};

// 将目录发送排在此前的日志操作达到安全位置之后。
void Migrator::export_go(CDir *dir)
{
  auto it = export_state.find(dir);
  ceph_assert(it != export_state.end());
  dout(7) << *dir << " to " << it->second.peer << dendl;

  // first sync log to flush out e.g. any cap imports
  // 有待提交事件时把回调排在其后，否则直接等待日志刷出，避免先发走尚未记稳的能力状态。
  mds->mdlog->wait_for_safe(new C_M_ExportGo(this, dir, it->second.tid));
  // 主动推动日志刷出，真正的编码由回调执行。
  mds->mdlog->flush();
}

// 日志同步完成后才改变本地权威视图并序列化冻结子树。
void Migrator::export_go_synced(CDir *dir, uint64_t tid)
{
  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  // 等待日志时可能已取消或重启，旧回调不得发送新事务的数据。
  if (it == export_state.end() ||
      it->second.state == EXPORT_CANCELLING ||
      it->second.tid != tid) {
    // export must have aborted.  
    dout(7) << "export must have aborted on " << dir << dendl;
    return;
  }
  ceph_assert(it->second.state == EXPORT_WARNING);
  mds_rank_t dest = it->second.peer;

  dout(7) << *dir << " to " << dest << dendl;

  mdcache->show_subtrees();

  // 进入已经可能向对端移交内容的阶段，撤销时须逆转编码副作用。
  it->second.set_state(EXPORT_EXPORTING);
  ceph_assert(g_conf()->mds_kill_export_at != 7);

  ceph_assert(dir->is_frozen_tree_root());

  // set ambiguous auth
  // 保持本端为第一权威，把接收端登记为第二权威。
  mdcache->adjust_subtree_auth(dir, mds->get_nodeid(), dest);

  // take away the popularity we're sending.
  // 从各级祖先的嵌套负载统计中扣除待迁出子树的热度。
  mds->balancer->subtract_export(dir);
  
  // fill export message with cache data
  // 用原事务号封装目录数据和重建会话所需的信息。
  auto req = make_message<MExportDir>(dir->dirfrag(), it->second.tid);
  map<client_t,entity_inst_t> exported_client_map;
  map<client_t,client_metadata_t> exported_client_metadata_map;
  uint64_t num_exported_inodes = 0;
  // 递归编码时同时汇集客户端实例、元数据和目录项数。
  encode_export_dir(req->export_data, dir, // recur start point
                    exported_client_map, exported_client_metadata_map,
                    num_exported_inodes);
  // 按接收端解码顺序依次写入两个客户端映射。
  encode(exported_client_map, req->client_map, mds->mdsmap->get_up_features());
  encode(exported_client_metadata_map, req->client_map);

  // add bounds to message
  set<CDir*> bounds;
  // 再列出实际边界，供目标限定权威调整范围。
  mdcache->get_subtree_bounds(dir, bounds);
  for (set<CDir*>::iterator p = bounds.begin();
       p != bounds.end();
       ++p)
    req->add_export((*p)->dirfrag());

  // send
  // 数据发出后仍保持冻结，等待目标记录导入开始并确认。
  mds->send_message_mds(req, dest);
  ceph_assert(g_conf()->mds_kill_export_at != 8);

  // 按目录项数加一更新目标活跃度。
  mds->hit_export_target(dest, num_exported_inodes+1);

  // stats
  if (mds->logger) mds->logger->inc(l_mds_exported);
  if (mds->logger) mds->logger->inc(l_mds_exported_inodes, num_exported_inodes);

  mdcache->show_subtrees();
}


/** encode_export_inode
 * update our local state for this inode to export.
 * encode relevant state to be sent over the wire.
 * used by: encode_export_dir, file_rename (if foreign)
 *
 * FIXME: the separation between CInode.encode_export and these methods 
 * is pretty arbitrary and dumb.
 */
// 目录迁移和跨排名重命名共用索引节点及能力的编码顺序。
void Migrator::encode_export_inode(CInode *in, bufferlist& enc_state, 
				   map<client_t,entity_inst_t>& exported_client_map,
				   map<client_t,client_metadata_t>& exported_client_metadata_map)
{
  ENCODE_START(1, 1, enc_state);
  dout(7) << *in << dendl;
  ceph_assert(!in->is_replica(mds->get_nodeid()));

  // 节点号与快照区间末端共同标识要接管的版本。
  encode(in->ino(), enc_state);
  encode(in->last, enc_state);
  // 序列化节点的权威状态，后续还需完成或撤销导出。
  in->encode_export(enc_state);

  // caps 
  // 随权威移交能力时还要携带其他排名的能力需求。
  encode_export_inode_caps(in, true, enc_state, exported_client_map, exported_client_metadata_map);
  ENCODE_FINISH(enc_state);
}

// 按客户端导出能力，并汇集目标重建会话所需的身份信息。
void Migrator::encode_export_inode_caps(CInode *in, bool auth_cap, bufferlist& bl,
					map<client_t,entity_inst_t>& exported_client_map,
					map<client_t,client_metadata_t>& exported_client_metadata_map)
{
  ENCODE_START(1, 1, bl);
  dout(20) << *in << dendl;
  // encode caps
  map<client_t,Capability::Export> cap_map;
  // 先取得每个客户端的能力导出记录，再统一编码。
  in->export_client_caps(cap_map);
  encode(cap_map, bl);
  // 只有权威能力交接才附加排名需求并固定索引节点。
  if (auth_cap) {
    encode(in->get_mds_caps_wanted(), bl);

    // 标记能力正在迁出，直到完成或逆转时解除。
    in->state_set(CInode::STATE_EXPORTINGCAPS);
    in->get(CInode::PIN_EXPORTINGCAPS);
  }

  // make note of clients named by exported capabilities
  for (const auto &p : in->get_client_caps()) {
    // 同一客户端可能持有多个节点的能力，实例信息只发送一次。
    if (exported_client_map.count(p.first))
      continue;
    // 从本端会话中取出实例和客户端元数据，按相同客户端号保存。
    Session *session =  mds->sessionmap.get_session(entity_name_t::CLIENT(p.first.v));
    exported_client_map[p.first] = session->info.inst;
    exported_client_metadata_map[p.first] = session->info.client_metadata;
  }
  ENCODE_FINISH(bl);
}

// 用接收端返回的能力身份通知旧客户端，再清除本地能力。
void Migrator::finish_export_inode_caps(CInode *in, mds_rank_t peer,
					map<client_t,Capability::Import>& peer_imported)
{
  dout(20) << *in << dendl;

  // 解除权威能力编码时设置的状态和额外引用。
  in->state_clear(CInode::STATE_EXPORTINGCAPS);
  in->put(CInode::PIN_EXPORTINGCAPS);

  // tell (all) clients about migrating caps.. 
  // 对每个旧能力分别构造迁出消息，保留原标识和迁移序号。
  for (const auto &p : in->get_client_caps()) {
    const Capability *cap = &p.second;
    dout(7) << p.first
	    << " exported caps on " << *in << dendl;
    auto m = make_message<MClientCaps>(CEPH_CAP_OP_EXPORT, in->ino(), 0,
				       cap->get_cap_id(), cap->get_mseq(),
				       mds->get_osd_epoch_barrier());
    // 目标必须为每个旧客户端提供一条结果，允许新能力号为零。
    map<client_t,Capability::Import>::iterator q = peer_imported.find(p.first);
    ceph_assert(q != peer_imported.end());
    // 只有新能力号有效时才把接收排名作为客户端的接续端。
    m->set_cap_peer(q->second.cap_id, q->second.issue_seq, q->second.mseq,
		    (q->second.cap_id > 0 ? peer : -1), 0);
    // 通过会话计数路径发送，维持客户端消息的顺序记录。
    mds->send_message_client_counted(m, p.first);
  }
  // 发完所有通知后才能清空旧能力并重新评估相关锁。
  in->clear_client_caps_after_export();
  mds->locker->eval(in, CEPH_CAP_LOCKS);
}

// 将已移交的权威索引节点转换成本端副本，暂存需要重新调度的等待者。
void Migrator::finish_export_inode(CInode *in, mds_rank_t peer,
				   map<client_t,Capability::Import>& peer_imported,
				   MDSContext::vec& finished)
{
  dout(12) << *in << dendl;

  // clean
  // 脏状态已交给新权威，旧端不再负责刷写。
  if (in->is_dirty())
    in->mark_clean();
  
  // clear/unpin cached_by (we're no longer the authority)
  // 副本不再管理其他排名的副本名单。
  in->clear_replica_map();
  
  // twiddle lock states for auth -> replica transition
  // 将各类元数据锁从权威端状态转换成副本端状态。
  in->authlock.export_twiddle();
  in->linklock.export_twiddle();
  in->dirfragtreelock.export_twiddle();
  in->filelock.export_twiddle();
  in->nestlock.export_twiddle();
  in->xattrlock.export_twiddle();
  in->snaplock.export_twiddle();
  in->flocklock.export_twiddle();
  in->policylock.export_twiddle();
  
  // mark auth
  ceph_assert(in->is_auth());
  // 清除权威位，并用交接专用序号标识本端副本。
  in->state_clear(CInode::STATE_AUTH);
  in->replica_nonce = CInode::EXPORT_NONCE;
  
  // 本端不再负责传播该节点的递归统计增量。
  in->clear_dirty_rstat();

  // no more auth subtree? clear scatter dirty
  // 若仍管理该节点下的其他子树，就必须保留分散统计的脏状态。
  if (!in->has_subtree_root_dirfrag(mds->get_nodeid()))
    in->clear_scatter_dirty();

  // 移除旧端的父关系回写责任。
  in->clear_dirty_parent();

  // 清除客户端可写跟踪和已转移的文件锁。
  in->clear_clientwriteable();

  in->clear_file_locks();

  // waiters
  // 先取走等待者，待整棵树权威调整完成后统一排队。
  in->take_waiting(CInode::WAIT_ANY_MASK, finished);

  // 完成节点内部清理，再向各客户端发送能力迁出结果。
  in->finish_export();
  
  finish_export_inode_caps(in, peer, peer_imported);
}

// 先写完整个分片，再依次写入不跨越边界的下级分片。
void Migrator::encode_export_dir(bufferlist& exportbl,
				CDir *dir,
				map<client_t,entity_inst_t>& exported_client_map,
				map<client_t,client_metadata_t>& exported_client_metadata_map,
                                uint64_t &num_exported)
{
  // This has to be declared before ENCODE_STARTED as it will need to be referenced after ENCODE_FINISH.
  std::vector<CDir*> subdirs;
  
  ENCODE_START(1, 1, exportbl);
  dout(7) << *dir << " " << dir->get_num_head_items() << " head items" << dendl;
  
  // 冻结后不能残留尚未应用的投影版本。
  ceph_assert(dir->get_projected_version() == dir->get_version());

#ifdef MDS_VERIFY_FRAGSTAT
  if (dir->is_complete())
    dir->verify_fragstat();
#endif

  // dir 
  dirfrag_t df = dir->dirfrag();
  // 先写分片身份及状态，再写本层目录项数。
  encode(df, exportbl);
  dir->encode_export(exportbl);
  
  __u32 nden = dir->items.size();
  encode(nden, exportbl);
  
  // dentries
  // 逐项记录名称、快照版本和链接内容。
  for (auto &p : *dir) {
    CDentry *dn = p.second;
    CInode *in = dn->get_linkage()->get_inode();

    // 在区分链接类型前计数，因此空链接和远程链接也计入。
    num_exported++;
    
    // -- dentry
    dout(7) << " exporting " << *dn << dendl;
    
    // dn name
    // 名称相同的历史条目依靠快照区间末端区分。
    encode(dn->get_name(), exportbl);
    encode(dn->last, exportbl);
    
    // state
    // 编码目录项自身状态，链接载荷随后按类型写入。
    dn->encode_export(exportbl);
    
    // points to...
    
    // null dentry?
    // 空目录项只有类型标记，后面没有索引节点。
    if (dn->get_linkage()->is_null()) {
      exportbl.append("N", 1);  // null dentry
      continue;
    }
    
    // 远程链接携带目标号、类型和备用名称，无需迁移目标实体。
    if (dn->get_linkage()->is_remote()) {
      inodeno_t ino = dn->get_linkage()->get_remote_ino();
      unsigned char d_type = dn->get_linkage()->get_remote_d_type();
      auto& alternate_name = dn->alternate_name;
      // remote link
      CDentry::encode_remote(ino, d_type, alternate_name, exportbl);
      continue;
    }

    // primary link
    // -- inode
    // 主链接在独立版本段中附带完整节点和备用名称。
    exportbl.append("i", 1);    // inode dentry

    ENCODE_START(2, 1, exportbl);
    // 编码节点时同时更新导出状态并收集客户端信息。
    encode_export_inode(in, exportbl, exported_client_map, exported_client_metadata_map);  // encode, and (update state for) export
    encode(dn->alternate_name, exportbl);
    ENCODE_FINISH(exportbl);

    // directory?
    auto&& dfs = in->get_dirfrags();
    for (const auto& t : dfs) {
      // 只递归继承父权威的分片，独立子树在边界处截断。
      if (!t->state_test(CDir::STATE_EXPORTBOUND)) {
	// include nested dirfrag
	ceph_assert(t->get_dir_auth().first == CDIR_AUTH_PARENT);
	subdirs.push_back(t);  // it's ours, recurse (later)
      }
    }
  }

  ENCODE_FINISH(exportbl);
  // subdirs
  // 本层编码段闭合后再追加各子分片，使接收方能逐段解码。
  for (const auto &dir : subdirs) {
    encode_export_dir(exportbl, dir, exported_client_map, exported_client_metadata_map, num_exported);
  }
}

// 按迁移范围递归降为副本，累计可尝试淘汰的目录项数量。
void Migrator::finish_export_dir(CDir *dir, mds_rank_t peer,
				 map<inodeno_t,map<client_t,Capability::Import> >& peer_imported,
				 MDSContext::vec& finished, int *num_dentries)
{
  dout(10) << *dir << dendl;

  // release open_by 
  // 放弃维护其他副本的职责。
  dir->clear_replica_map();

  // mark
  ceph_assert(dir->is_auth());
  // 清除权威位和用于目录查找的布隆过滤器，设置交接副本序号。
  dir->state_clear(CDir::STATE_AUTH);
  dir->remove_bloom();
  dir->replica_nonce = CDir::EXPORT_NONCE;

  // 源端不再把已移交的分片列为待刷写对象。
  if (dir->is_dirty())
    dir->mark_clean();

  // suck up all waiters
  // 暂存分片等待者，避免它们看到仅转换了一部分的树。
  dir->take_waiting(CDir::WAIT_ANY_MASK, finished);    // all dir waiters
  
  // pop
  // 完成分片自身清理，再逐项转换链接及其节点。
  dir->finish_export();

  // dentries
  std::vector<CDir*> subdirs;
  for (auto &p : *dir) {
    CDentry *dn = p.second;
    CInode *in = dn->get_linkage()->get_inode();

    // dentry
    // 所有链接类型都要结束目录项自身的导出。
    dn->finish_export();

    // inode?
    // 只有主链接关联的节点需要降权和交接能力。
    if (dn->get_linkage()->is_primary()) {
      finish_export_inode(in, peer, peer_imported[in->ino()], finished);

      // subdirs?
      // 收集继承本层权威的子分片，留待本层处理完后递归。
      auto&& dirs = in->get_nested_dirfrags();
      subdirs.insert(std::end(subdirs), std::begin(dirs), std::end(dirs));
    }

    // 将迁出的条目移到缓存淘汰队尾，并累计清理额度。
    mdcache->touch_dentry_bottom(dn); // move dentry to tail of LRU
    ++(*num_dentries);
  }

  // subdirs
  // 子分片共用同一能力映射、等待列表和计数器。
  for (const auto& dir : subdirs) {
    finish_export_dir(dir, peer, peer_imported, finished, num_dentries);
  }
}

// 由导出日志完成回调启动最终权威通知。
class C_MDS_ExportFinishLogged : public MigratorLogContext {
  // 冻结中的导出根用于找回尚未结束的事务。
  CDir *dir;
public:
  // 提交日志时保存对应根，等待写入完成。
  C_MDS_ExportFinishLogged(Migrator *m, CDir *d) : MigratorLogContext(m), dir(d) {}
  // 日志完成后才允许向旁观者宣布目标单独负责。
  void finish(int r) override {
    mig->export_logged_finish(dir);
  }
};


/*
 * i should get an export_ack from the export target.
 */
// 接收导入开始确认，把源端交接决定写入日志。
void Migrator::handle_export_ack(const cref_t<MExportDirAck> &m)
{
  CDir *dir = mdcache->get_dirfrag(m->get_dirfrag());
  mds_rank_t dest(m->get_source().num());
  ceph_assert(dir);
  // 目标回执到达时源端仍应冻结整棵树。
  ceph_assert(dir->is_frozen_tree_root());  // i'm exporting!

  // yay!
  dout(7) << *dir << dendl;

  // 刷新已确认接收目录的目标活跃度。
  mds->hit_export_target(dest, -1);

  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  ceph_assert(it != export_state.end());
  // 只有等待数据确认的同一事务才能进入日志阶段。
  ceph_assert(it->second.state == EXPORT_EXPORTING);
  ceph_assert(it->second.tid == m->get_tid());

  auto bp = m->imported_caps.cbegin();
  // 保留新能力号和序号，待源端最终降权时通知客户端。
  decode(it->second.peer_imported, bp);

  // 从这里起故障清理不再执行源端逆转。
  it->second.set_state(EXPORT_LOGGINGFINISH);
  ceph_assert(g_conf()->mds_kill_export_at != 9);
  set<CDir*> bounds;
  // 固定本次日志覆盖的目录范围。
  mdcache->get_subtree_bounds(dir, bounds);

  // log completion. 
  //  include export bounds, to ensure they're in the journal.
  // 导出事件记录根及接收排名，供重放恢复权威归属。
  EExport *le = new EExport(mds->mdlog, dir, it->second.peer);;

  // 写入通往根的上下文，使重放时可以定位迁出目录。
  le->metablob.add_dir_context(dir, EMetaBlob::TO_ROOT);
  le->metablob.add_dir(dir, false);
  for (set<CDir*>::iterator p = bounds.begin();
       p != bounds.end();
       ++p) {
    CDir *bound = *p;
    // 逐个保存排除在交接之外的边界号及恢复该边界所需的目录信息。
    le->get_bounds().insert(bound->dirfrag());
    le->metablob.add_dir_context(bound);
    le->metablob.add_dir(bound, false);
  }

  // list us second, them first.
  // this keeps authority().first in sync with subtree auth state in the journal.
  // 先把接收方置于第一权威位置，本端仍保留第二位置。
  mdcache->adjust_subtree_auth(dir, it->second.peer, mds->get_nodeid());

  ceph_assert(g_conf()->mds_kill_export_at != 10);
  // log export completion, then finish (unfreeze, trigger finish context, etc.)
  // 提交后主动刷日志，最终通知由日志完成回调发起。
  mds->mdlog->submit_entry(le, new C_MDS_ExportFinishLogged(this, dir));
  mds->mdlog->flush();
}

// 告知旁观者撤回双权威视图，恢复源端单独负责。
void Migrator::export_notify_abort(CDir *dir, export_state_t& stat, set<CDir*>& bounds)
{
  dout(7) << *dir << dendl;

  ceph_assert(stat.state == EXPORT_CANCELLING);

  // 没有待通知副本时可同步取消，无需额外固定根。
  if (stat.notify_ack_waiting.empty()) {
    stat.set_state(EXPORT_CANCELLED);
    return;
  }

  // 异步等待撤销确认期间保留权威引用，防止新的冻结完成。
  dir->auth_pin(this);

  // 只向仍在最终通知集合中的旁观者发送更正。
  for (set<mds_rank_t>::iterator p = stat.notify_ack_waiting.begin();
       p != stat.notify_ack_waiting.end();
       ++p) {
    // 旧视图必须匹配本轮警告，新视图去掉接收端并要求应答。
    auto notify = make_message<MExportDirNotify>(dir->dirfrag(), stat.tid, true,
        pair<int,int>(mds->get_nodeid(), stat.peer),
        pair<int,int>(mds->get_nodeid(), CDIR_AUTH_UNKNOWN));
    // 携带原有边界，避免更正覆盖独立子树。
    for (set<CDir*>::iterator i = bounds.begin(); i != bounds.end(); ++i)
      notify->get_bounds().push_back((*i)->dirfrag());
    mds->send_message_mds(notify, *p);
  }
}

/*
 * this happens if the dest failes after i send the export data but before it is acked
 * that is, we don't know they safely received and logged it, so we reverse our changes
 * and go on.
 */
// 目录内容已发出但尚未获确认时，恢复源端的权威缓存状态。
void Migrator::export_reverse(CDir *dir, export_state_t& stat)
{
  dout(7) << *dir << dendl;

  set<CInode*> to_eval;

  set<CDir*> bounds;
  // 先保留原边界，用于解除固定和发送撤销通知。
  mdcache->get_subtree_bounds(dir, bounds);

  // remove exporting pins
  std::deque<CDir*> rq;
  rq.push_back(dir);
  // 从导出根逐层撤销分片、目录项和节点的编码副作用。
  while (!rq.empty()) {
    CDir *t = rq.front(); 
    rq.pop_front();
    // 先释放编码时固定的分片引用，再逐项释放目录项的临时引用。
    t->abort_export();
    for (auto &p : *t) {
      CDentry *dn = p.second;
      dn->abort_export();
      // 非主链接没有随本次迁移导出的本地节点。
      if (!dn->get_linkage()->is_primary())
	continue;
      CInode *in = dn->get_linkage()->get_inode();
      // 节点还须清除能力导出标记并归还配对引用。
      in->abort_export();
      // 记录迁移期间推迟的过期能力检查，等解冻后再评估。
      if (in->state_test(CInode::STATE_EVALSTALECAPS)) {
	in->state_clear(CInode::STATE_EVALSTALECAPS);
	to_eval.insert(in);
      }
      if (in->is_dir()) {
        // 只继续访问本次实际导出的嵌套分片。
        auto&& dirs = in->get_nested_dirfrags();
        for (const auto& dir : dirs) {
          rq.push_back(dir);
        }
      }
    }
  }
  
  // unpin bounds
  // 逐个解除准备阶段的边界固定和标记。
  for (auto bd : bounds) {
    bd->put(CDir::PIN_EXPORTBOUND);
    bd->state_clear(CDir::STATE_EXPORTBOUND);
  }

  // notify bystanders
  // 旁观者可能仍认为目标参与管理，先发更正通知。
  export_notify_abort(dir, stat, bounds);

  // unfreeze tree, with possible subtree merge.
  // 恢复冻结期间由本端占据两个权威位置的状态。
  mdcache->adjust_subtree_auth(dir, mds->get_nodeid(), mds->get_nodeid());

  // process delayed expires
  // 本端继续负责副本，因此必须处理积压的过期消息。
  mdcache->process_delayed_expire(dir);

  // 解冻后尝试把临时子树并回父树。
  dir->unfreeze_tree();
  mdcache->try_subtree_merge(dir);

  // revoke/resume stale caps
  // 重新检查导出期间暂缓评估的节点。
  for (auto in : to_eval) {
    bool need_issue = false;
    for (auto &p : in->client_caps) {
      Capability *cap = &p.second;
      // 仍有未过期能力时才需要考虑重新授予。
      if (!cap->is_stale()) {
	need_issue = true;
	break;
      }
    }
    // 非权威节点跳过锁评估，权威节点在评估未触发发放时也显式尝试发放能力。
    if (need_issue &&
	(!in->is_auth() || !mds->locker->eval(in, CEPH_CAP_LOCKS)))
      mds->locker->issue_caps(in);
  }

  mdcache->show_cache();
}


/*
 * once i get the ack, and logged the EExportFinish(true),
 * send notifies (if any), otherwise go straight to finish.
 * 
 */
// 源端导出日志完成后，向旁观者宣布目标成为唯一权威。
void Migrator::export_logged_finish(CDir *dir)
{
  dout(7) << *dir << dendl;

  export_state_t& stat = export_state[dir];

  // send notifies
  set<CDir*> bounds;
  // 按当前边界限定每份权威通知的作用范围。
  mdcache->get_subtree_bounds(dir, bounds);

  // 仅通知警告阶段登记且尚未退出的排名。
  for (set<mds_rank_t>::iterator p = stat.notify_ack_waiting.begin();
       p != stat.notify_ack_waiting.end();
       ++p) {
    // 从警告中的双权威切到目标单独负责，并要求确认。
    auto notify = make_message<MExportDirNotify>(dir->dirfrag(), stat.tid, true,
        pair<int,int>(mds->get_nodeid(), stat.peer),
        pair<int,int>(stat.peer, CDIR_AUTH_UNKNOWN));

    // 将不应随根变更权威的嵌套子树逐个列出。
    for (set<CDir*>::iterator i = bounds.begin(); i != bounds.end(); ++i)
      notify->get_bounds().push_back((*i)->dirfrag());
    
    mds->send_message_mds(notify, *p);
  }

  // wait for notifyacks
  // 进入最终通知阶段，后续应答将触发源端降权。
  stat.set_state(EXPORT_NOTIFYING);
  ceph_assert(g_conf()->mds_kill_export_at != 11);
  
  // no notifies to wait for?
  // 名单为空就跳过非末次 Finish，直接进入源端收尾，由 export_finish 检查目标是否可达。
  if (stat.notify_ack_waiting.empty()) {
    export_finish(dir);  // skip notify/notify_ack stage.
  } else {
    // notify peer to send cap import messages to clients
    // 目标仍可接收消息时允许它先接管能力，暂不解冻。
    if (!mds->is_cluster_degraded() ||
	mds->mdsmap->is_clientreplay_or_active_or_stopping(stat.peer)) {
      // 非最终消息让接收端保留冻结和事务记录。
      mds->send_message_mds(make_message<MExportDirFinish>(dir->dirfrag(), false, stat.tid), stat.peer);
    } else {
      dout(7) << "not sending MExportDirFinish, dest has failed" << dendl;
    }
  }
}

/*
 * warning:
 *  i'll get an ack from each bystander.
 *  when i get them all, do the export.
 * notify:
 *  i'll get an ack from each bystander.
 *  when i get them all, unfreeze and send the finish.
 */
// 通知应答按分片、阶段和发送排名匹配，此处不比较事务号。
void Migrator::handle_export_notify_ack(const cref_t<MExportDirNotifyAck> &m)
{
  CDir *dir = mdcache->get_dirfrag(m->get_dirfrag());
  mds_rank_t dest(m->get_source().num());
  ceph_assert(dir);
  mds_rank_t from = mds_rank_t(m->get_source().num());

  // 更新回复通知的排名活跃度。
  mds->hit_export_target(dest, -1);

  auto export_state_entry = export_state.find(dir);
  // 本地有导出记录时优先按源端阶段处理。
  if (export_state_entry != export_state.end()) {
    export_state_t& stat = export_state_entry->second;
    // 仅首次移除待警告排名时检查是否能继续。
    if (stat.state == EXPORT_WARNING &&
	stat.warning_ack_waiting.erase(from)) {
      // exporting. process warning.
      dout(7) << "from " << m->get_source()
	      << ": exporting, processing warning on " << *dir << dendl;
      // 会话刷新也在同一集合中，全部清空才同步日志。
      if (stat.warning_ack_waiting.empty())
	export_go(dir);     // start export.
    // 提交后的确认只消耗最终通知集合。
    } else if (stat.state == EXPORT_NOTIFYING &&
	       stat.notify_ack_waiting.erase(from)) {
      // exporting. process notify.
      dout(7) << "from " << m->get_source()
	      << ": exporting, processing notify on " << *dir << dendl;
      // 最后一个旁观者确认后结束源端迁移。
      if (stat.notify_ack_waiting.empty())
	export_finish(dir);
    // 撤销期间还可能收到旧警告应答，只接受已恢复单一权威的确认。
    } else if (stat.state == EXPORT_CANCELLING &&
	       m->get_new_auth().second == CDIR_AUTH_UNKNOWN && // not warning ack
	       stat.notify_ack_waiting.erase(from)) {
      dout(7) << "from " << m->get_source()
	      << ": cancelling export, processing notify on " << *dir << dendl;
      // 撤销确认收齐后释放额外引用和在途额度。
      if (stat.notify_ack_waiting.empty()) {
	export_cancel_finish(export_state_entry);
      }
    }
  }
  else {
    // 没有导出记录时还可能是接收端主动撤销后的应答。
    auto import_state_entry = import_state.find(dir->dirfrag());
    if (import_state_entry != import_state.end()) {
      import_state_t& stat = import_state_entry->second;
      if (stat.state == IMPORT_ABORTING) {
	// reversing import
	dout(7) << "from " << m->get_source()
	  << ": aborting import on " << *dir << dendl;
	// 只允许仍在撤销名单内的旁观者确认。
	ceph_assert(stat.bystanders.count(from));
	stat.bystanders.erase(from);
	// 名单清空即可解冻，旁观者即使没有缓存该分片也能应答。
	if (stat.bystanders.empty())
	  import_reverse_unfreeze(dir);
      }
    }
  }
}

// 完成源端交接，释放冻结、持锁对象和调度预算。
void Migrator::export_finish(CDir *dir)
{
  dout(3) << *dir << dendl;

  ceph_assert(g_conf()->mds_kill_export_at != 12);
  map<CDir*,export_state_t>::iterator it = export_state.find(dir);
  // 记录已经清理时无需再次发送结束消息。
  if (it == export_state.end()) {
    dout(7) << "target must have failed, not sending final commit message.  export succeeded anyway." << dendl;
    return;
  }

  // send finish/commit to new auth
  // 目标仍能接收时发送最终消息，失联时本端仍继续已提交的清理。
  if (!mds->is_cluster_degraded() ||
      mds->mdsmap->is_clientreplay_or_active_or_stopping(it->second.peer)) {
    // 最终标志允许目标完成日志收尾并解冻。
    mds->send_message_mds(make_message<MExportDirFinish>(dir->dirfrag(), true, it->second.tid), it->second.peer);
  } else {
    dout(7) << "not sending MExportDirFinish last, dest has failed" << dendl;
  }
  ceph_assert(g_conf()->mds_kill_export_at != 13);
  
  // finish export (adjust local cache state)
  int num_dentries = 0;
  MDSContext::vec finished;
  // 递归降权并收集等待者，此时尚不执行它们。
  finish_export_dir(dir, it->second.peer,
		    it->second.peer_imported, finished, &num_dentries);

  ceph_assert(!dir->is_auth());
  // 移除本端第二权威位置，令目标单独管理子树。
  mdcache->adjust_subtree_auth(dir, it->second.peer);

  // unpin bounds
  set<CDir*> bounds;
  // 找回所有独立边界，解除准备阶段设置的引用与标记。
  mdcache->get_subtree_bounds(dir, bounds);
  for (set<CDir*>::iterator p = bounds.begin();
       p != bounds.end();
       ++p) {
    CDir *bd = *p;
    bd->put(CDir::PIN_EXPORTBOUND);
    bd->state_clear(CDir::STATE_EXPORTBOUND);
  }

  // 辅助子树标记到本次交接完成为止。
  if (dir->state_test(CDir::STATE_AUXSUBTREE))
    dir->state_clear(CDir::STATE_AUXSUBTREE);

  // discard delayed expires
  // 已失去权威，丢弃旧端积压的副本过期消息。
  mdcache->discard_delayed_expire(dir);

  dout(7) << "unfreezing" << dendl;

  // unfreeze tree, with possible subtree merge.
  //  (we do this _after_ removing EXPORTBOUND pins, to allow merges)
  // 解冻后再尝试合并同权威的相邻子树。
  dir->unfreeze_tree();
  mdcache->try_subtree_merge(dir);

  // no more auth subtree? clear scatter dirty
  // 根索引节点及其下所有子树都不归本端时才清除分散统计脏状态。
  if (!dir->get_inode()->is_auth() &&
      !dir->get_inode()->has_subtree_root_dirfrag(mds->get_nodeid())) {
    dir->get_inode()->clear_scatter_dirty();
    // wake up scatter_nudge waiters
    // 将该节点上因权威变化需重试的请求一并带走。
    dir->get_inode()->take_waiting(CInode::WAIT_ANY_MASK, finished);
  }

  // 缓存视图已经切换，等待者现在可排队重查。
  if (!finished.empty())
    mds->queue_waiters(finished);

  // 删除状态前移出持锁对象和共用父任务。
  MutationRef mut = std::move(it->second.mut);
  auto parent = std::move(it->second.parent);
  // remove from exporting list, clean up state
  // 归还估算字节额度并移除本次事务。
  total_exporting_size -= it->second.approx_size;
  export_state.erase(it);

  ceph_assert(dir->state_test(CDir::STATE_EXPORTING));
  // 清除导出标记，目录不再处于迁移中。
  dir->clear_exporting();

  mdcache->show_subtrees();
  audit();

  // 按本次处理的目录项数尝试回收副本缓存。
  mdcache->trim(num_dentries); // try trimming exported dentries

  // send pending import_maps?
  // 重新检查被导出阻挡的恢复消息。
  mdcache->maybe_send_pending_resolves();

  // drop locks, unpin path
  // 释放冻结后重取的锁及变更对象保留的引用。
  if (mut) {
    mds->locker->drop_locks(mut.get());
    mut->cleanup();
  }

  // 子任务成功时允许原根在同一轮计划内重试。
  if (parent)
    child_export_finish(parent, true);

  // 额度已归还，继续调度排队分片。
  maybe_do_queued_export();
}



// 路径发现等待者保留原消息，唤醒时按已有导入重入。
class C_MDS_ExportDiscover : public MigratorContext {
public:
  // 持有消息引用，使异步查找后仍能核对事务。
  C_MDS_ExportDiscover(Migrator *mig, const cref_t<MExportDirDiscover>& m) : MigratorContext(mig), m(m) {}
  // 唤醒后重查缓存和排名状态，不直接认定路径已找到。
  void finish(int r) override {
    mig->handle_export_discover(m, true);
  }
private:
  // 保存来源、路径和分片身份。
  cref_t<MExportDirDiscover> m;
};

// 供路径遍历在确实需要等待时创建独立回调。
class C_MDS_ExportDiscoverFactory : public MDSContextFactory {
public:
  // 将本轮迁移器和发现请求绑定到工厂。
  C_MDS_ExportDiscoverFactory(Migrator *mig, cref_t<MExportDirDiscover> m) : mig(mig), m(m) {}
  // 每个等待点获得自己的回调实例。
  MDSContext *build() {
    return new C_MDS_ExportDiscover(mig, m);
  }
private:
  // 回调通过此迁移器重入接收流程。
  Migrator *mig;
  // 各等待者共享同一只读发现消息。
  cref_t<MExportDirDiscover> m;
};

// ==========================================================
// IMPORT

// 找到并固定导入根索引节点后才向源端确认发现成功。
void Migrator::handle_export_discover(const cref_t<MExportDirDiscover> &m, bool started)
{
  mds_rank_t from = m->get_source_mds();
  ceph_assert(from != mds->get_nodeid());

  dout(7) << m->get_path() << dendl;

  // note import state
  dirfrag_t df = m->get_dirfrag();

  // 非活动排名拒绝新发现，不建立导入记录。
  if (!started && !mds->is_active()) {
    dout(7) << " not active, send NACK " << dendl;
    mds->send_message_mds(make_message<MExportDirDiscoverAck>(df, m->get_tid(), false), from);
    return;
  }

  // only start discovering on this message once.
  import_state_t *p_state;
  map<dirfrag_t,import_state_t>::iterator it = import_state.find(df);
  // 首次到达才按分片创建记录并保存源排名和事务号。
  if (!started) {
    ceph_assert(it == import_state.end());
    p_state = &import_state[df];
    p_state->state = IMPORT_DISCOVERING;
    p_state->peer = from;
    p_state->tid = m->get_tid();
  } else {
    // am i retrying after ancient path_traverse results?
    // 重入时先排除已取消或被新事务替代的发现。
    if (it == import_state.end() ||
	it->second.peer != from ||
	it->second.tid != m->get_tid()) {
      dout(7) << " dropping obsolete message" << dendl;
      return;
    }
    ceph_assert(it->second.state == IMPORT_DISCOVERING);
    // 等待期间本端退出活动状态时撤回记录并回复失败。
    if (!mds->is_active()) {
      // e.g. went up:stopping while waiting on path_traverse; nothing is
      // pinned yet, so just drop the import state and NACK the exporter.
      dout(7) << " no longer active, send NACK " << dendl;
      import_reverse_discovering(df);
      mds->send_message_mds(make_message<MExportDirDiscoverAck>(df, m->get_tid(), false), from);
      return;
    }
    p_state = &it->second;
  }

  // 后续缓存打开和路径查找共用同一种重试入口。
  C_MDS_ExportDiscoverFactory cf(this, m);
  // 本地缓存尚未打开时将发现请求挂到打开完成事件上。
  if (!mdcache->is_open()) {
    dout(10) << " waiting for root" << dendl;
    mds->mdcache->wait_for_open(cf.build());
    return;
  }

  ceph_assert(g_conf()->mds_kill_import_at != 1);

  // do we have it?
  // 优先按节点号命中缓存，不要求目标分片已打开。
  CInode *in = mdcache->get_inode(m->get_dirfrag().ino);
  if (!in) {
    // must discover it!
    // 未命中时使用源端提供的路径发起发现。
    filepath fpath(m->get_path());
    vector<CDentry*> trace;
    MDRequestRef null_ref;
    // 按导入发现模式遍历，采用路径已锁定的约定。
    static constexpr int flags = 0
       | MDS_TRAVERSE_DISCOVER
       | MDS_TRAVERSE_PATH_LOCKED
       | MDS_TRAVERSE_IMPORT;
    int r = mdcache->path_traverse(null_ref, cf, fpath, flags, &trace);
    // 正值表示已安排异步等待，回调会重新按节点号查找。
    if (r > 0) return;
    if (r < 0) {
      // 可重试错误在此结束本轮发现，向源端明确回复失败。
      if (r == -EAGAIN) {
        dout(5) << "blocking import during quiesce" << dendl;
        import_reverse_discovering(df);
        mds->send_message_mds(make_message<MExportDirDiscoverAck>(df, m->get_tid(), false), from);
        return;
      } else {
        dout(7) << "failed to discover or not dir " << m->get_path() << ", NAK" << dendl;
        // 其他错误违反源端应维持路径有效的前提。
        ceph_abort();    // this shouldn't happen if the auth pins its path properly!!!!
      }
    }

    // 此处同步成功与先前节点缺失的前提冲突。
    ceph_abort(); // this shouldn't happen; the get_inode above would have succeeded.
  }

  // yay
  dout(7) << "have " << df << " inode " << *in << dendl;
  
  // 从此阶段起撤销必须释放根索引节点引用。
  p_state->state = IMPORT_DISCOVERED;

  // pin inode in the cache (for now)
  ceph_assert(in->is_dir());
  // 固定根节点直到准备阶段将引用转交给目录分片。
  in->get(CInode::PIN_IMPORTING);

  // reply
  dout(7) << " sending export_discover_ack on " << *in << dendl;
  // 回复成功后源端才可释放发现阶段的权威引用。
  mds->send_message_mds(make_message<MExportDirDiscoverAck>(df, m->get_tid()), p_state->peer);
  ceph_assert(g_conf()->mds_kill_import_at != 2);
}

// 尚未取得根引用，删除记录即可使迟到回调失效。
void Migrator::import_reverse_discovering(dirfrag_t df)
{
  import_state.erase(df);
}

// 已发现根时先归还节点引用，再移除事务。
void Migrator::import_reverse_discovered(dirfrag_t df, CInode *diri)
{
  // unpin base
  diri->put(CInode::PIN_IMPORTING);
  import_state.erase(df);
}

// 准备中断时按当前可见分片撤销已经建立的固定。
void Migrator::import_reverse_prepping(CDir *dir, import_state_t& stat)
{
  set<CDir*> bounds;
  // 将源端边界号映射到本地分片，兼容尚未全部打开的边界。
  mdcache->map_dirfrag_set(stat.bound_ls, bounds);
  // 先清理导入标记和引用，再统一释放持锁状态。
  import_remove_pins(dir, bounds);
  import_reverse_final(dir);
}

// 普通取消按分片查找并按阶段回退，不核对消息的来源和事务号。
void Migrator::handle_export_cancel(const cref_t<MExportDirCancel> &m)
{
  dout(7) << "on " << m->get_dirfrag() << dendl;
  dirfrag_t df = m->get_dirfrag();
  map<dirfrag_t,import_state_t>::iterator it = import_state.find(df);
  // 拒绝发现和源端主动取消可能交错，未知分片可以忽略。
  if (it == import_state.end()) {
    // don't assert here: we could NACK a discovery and also
    // receive an async cancel.
    // In general, it shouldn't be fatal error to receive a cancel
    // for an opration we don't know about.
    dout(3) << "got export_cancel for an unknown fragment " << df << dendl;
  // 路径仍未找到时只删除发现记录。
  } else if (it->second.state == IMPORT_DISCOVERING) {
    import_reverse_discovering(df);
  // 发现成功后需要归还根索引节点引用。
  } else if (it->second.state == IMPORT_DISCOVERED) {
    CInode *in = mdcache->get_inode(df.ino);
    ceph_assert(in);
    import_reverse_discovered(df, in);
  // 仍在准备时按已打开的边界清理。
  } else if (it->second.state == IMPORT_PREPPING) {
    CDir *dir = mdcache->get_dirfrag(df);
    ceph_assert(dir);
    import_reverse_prepping(dir, it->second);
  // 准备已完成时还须恢复单一权威并解冻。
  } else if (it->second.state == IMPORT_PREPPED) {
    CDir *dir = mdcache->get_dirfrag(df);
    ceph_assert(dir);
    set<CDir*> bounds;
    // 此时可直接按实际子树边界解除固定。
    mdcache->get_subtree_bounds(dir, bounds);
    import_remove_pins(dir, bounds);
    // adjust auth back to the exportor
    // 先恢复源端负责，再允许本地等待者继续。
    mdcache->adjust_subtree_auth(dir, it->second.peer);
    import_reverse_unfreeze(dir);
  } else {
    // 数据接收后不能再用普通取消消息逆转交接。
    ceph_abort_msg("got export_cancel in weird state");
  }
}

// 边界发现完成后重入准备流程，跳过已解码的副本路径。
class C_MDS_ExportPrep : public MigratorContext {
public:
  // 保留本次准备消息直到异步等待结束。
  C_MDS_ExportPrep(Migrator *mig, const cref_t<MExportDirPrep>& m) : MigratorContext(mig), m(m) {}
  // 传入已吸收路径的标记，防止重复建立副本。
  void finish(int r) override {
    mig->handle_export_prep(m, true);
  }
private:
  // 继续使用原消息中的边界和事务号。
  cref_t<MExportDirPrep> m;
};

// 为每个需要等待的边界创建准备回调。
class C_MDS_ExportPrepFactory : public MDSContextFactory {
public:
  // 捕获本次准备所属的迁移器和消息。
  C_MDS_ExportPrepFactory(Migrator *mig, cref_t<MExportDirPrep> m) : mig(mig), m(m) {}
  // 按需创建可独立完成的等待者。
  MDSContext *build() {
    return new C_MDS_ExportPrep(mig, m);
  }
private:
  // 指向维护导入状态的本地迁移器。
  Migrator *mig;
  // 让多个异步等待点复用同一份准备内容。
  cref_t<MExportDirPrep> m;
};

// 按路径首标记复用已有前缀，逐层建立通往边界的副本。
void Migrator::decode_export_prep_trace(bufferlist::const_iterator& blp, mds_rank_t oldauth, MDSContext::vec& finished)
{
  DECODE_START(1, blp);
  dirfrag_t df;
  // 先读路径起点的分片号，再判断缺失的首个对象。
  decode(df, blp);
  char start;
  decode(start, blp);
  dout(10) << " trace from " << df << " start " << start << dendl;
  
  CDir *cur = nullptr;
  // 从目录项开始时，其所在分片已经由前面的路径建立。
  if (start == 'd') {
    cur = mdcache->get_dirfrag(df);
    ceph_assert(cur);
    dout(10) << "  had " << *cur << dendl;
  // 从分片开始时只需已有索引节点，再解码它的目录副本。
  } else if (start == 'f') {
    CInode *in = mdcache->get_inode(df.ino);
    ceph_assert(in); 
    dout(10) << "  had " << *in << dendl; 
    mdcache->decode_replica_dir(cur, blp, in, oldauth, finished);
    dout(10) << "  added " << *cur << dendl;
  // 空路径表示此次边界无需增加任何祖先对象。
  } else if (start == '-') {
    // nothing
  } else
    // 无法识别首对象类型时不能继续解释后续字节。
    ceph_abort_msg("unrecognized start char");

  // 每轮按父目录项、目标索引节点、下级目录的顺序向下恢复。
  while (!blp.end()) {
    CDentry *dn = nullptr;
    // 累积副本建立时解除等待的请求，稍后统一调度。
    mdcache->decode_replica_dentry(dn, blp, cur, finished);
    dout(10) << "  added " << *dn << dendl;
    CInode *in = nullptr;
    mdcache->decode_replica_inode(in, blp, dn, finished);
    dout(10) << "  added " << *in << dendl;
    // 到达边界节点即结束，边界分片本身留给准备流程打开。
    if (blp.end())
      break;
    mdcache->decode_replica_dir(cur, blp, in, oldauth, finished);
    dout(10) << "  added " << *cur << dendl;
  }
  
  DECODE_FINISH(blp);
}

// 首次准备时吸收副本路径，异步重入时只复查边界是否全部就绪。
void Migrator::handle_export_prep(const cref_t<MExportDirPrep> &m, bool did_assim)
{
  mds_rank_t oldauth = mds_rank_t(m->get_source().num());
  ceph_assert(oldauth != mds->get_nodeid());

  CDir *dir;
  CInode *diri;
  MDSContext::vec finished;

  // assimilate root dir.
  map<dirfrag_t,import_state_t>::iterator it = import_state.find(m->get_dirfrag());
  // 首次准备必须接续同一源端已成功的发现操作。
  if (!did_assim) {
    ceph_assert(it != import_state.end());
    ceph_assert(it->second.state == IMPORT_DISCOVERED);
    ceph_assert(it->second.peer == oldauth);
    diri = mdcache->get_inode(m->get_dirfrag().ino);
    ceph_assert(diri);
    auto p = m->basedir.cbegin();
    // 在已固定的根索引节点下解码根分片副本。
    mdcache->decode_replica_dir(dir, p, diri, oldauth, finished);
    dout(7) << "on " << *dir << " (first pass)" << dendl;
  } else {
    // 打开远端边界期间事务可能已取消或更换，过期回调直接退出。
    if (it == import_state.end() ||
	it->second.peer != oldauth ||
	it->second.tid != m->get_tid()) {
      dout(7) << "obsolete message, dropping" << dendl;
      return;
    }
    ceph_assert(it->second.state == IMPORT_PREPPING);
    ceph_assert(it->second.peer == oldauth);

    // 重入时复用首次解码的根分片。
    dir = mdcache->get_dirfrag(m->get_dirfrag());
    ceph_assert(dir);
    dout(7) << "on " << *dir << " (subsequent pass)" << dendl;
    diri = dir->get_inode();
  }
  // 准备期间接收端尚未取得分片权威位。
  ceph_assert(dir->is_auth() == false);

  mdcache->show_subtrees();

  // build import bound map
  map<inodeno_t, fragset_t> import_bound_fragset;
  // 先按索引节点号归组，便于按本地分片树展开源端边界。
  for (const auto &bound : m->get_bounds()) {
    dout(10) << " bound " << bound << dendl;
    import_bound_fragset[bound.ino].insert_raw(bound.frag);
  }
  // assimilate contents?
  // 只有第一次进入才记录旁观者、转移引用和解码路径。
  if (!did_assim) {
    dout(7) << "doing assim on " << *dir << dendl;

    // change import state
    it->second.state = IMPORT_PREPPING;
    // 保留原始边界名单，准备中途失败也能定位需要解除的引用。
    it->second.bound_ls = m->get_bounds();
    it->second.bystanders = m->get_bystanders();
    ceph_assert(g_conf()->mds_kill_import_at != 3);

    // bystander list
    dout(7) << "bystanders are " << it->second.bystanders << dendl;

    // move pin to dir
    // 将发现阶段的节点引用转交给根分片，并标明导入正在进行。
    diri->put(CInode::PIN_IMPORTING);
    dir->get(CDir::PIN_IMPORTING);  
    dir->state_set(CDir::STATE_IMPORTING);

    // assimilate traces to exports
    // each trace is: df ('-' | ('f' dir | 'd') dentry inode (dir dentry inode)*)
    // 顺序解码各条路径，后面的路径可能引用前面已建立的祖先。
    for (const auto &bl : m->traces) {
      auto blp = bl.cbegin();
      decode_export_prep_trace(blp, oldauth, finished);
    }

    // make bound sticky
    for (map<inodeno_t,fragset_t>::iterator p = import_bound_fragset.begin();
	 p != import_bound_fragset.end();
	 ++p) {
      // 合并可简化的边界范围，同一个节点只取得一次目录驻留引用。
      p->second.simplify();
      CInode *in = mdcache->get_inode(p->first);
      ceph_assert(in);
      // 防止等待其他边界时已经打开的分片被淘汰。
      in->get_stickydirs();
      dout(7) << " set stickydirs on bound inode " << *in << dendl;
    }

  } else {
    dout(7) << " not doing assim on " << *dir << dendl;
  }

  MDSGatherBuilder gather(g_ceph_context);

  // 副本路径已经建立，可调度此前等待这些对象的请求。
  if (!finished.empty())
    mds->queue_waiters(finished);


  bool success = true;
  // 每次重入都要确认本端仍处于活动状态。
  if (mds->is_active()) {
    // open all bounds
    set<CDir*> import_bounds;
    // 逐个边界节点查找本地当前的叶分片。
    for (map<inodeno_t,fragset_t>::iterator p = import_bound_fragset.begin();
	 p != import_bound_fragset.end();
	 ++p) {
      CInode *in = mdcache->get_inode(p->first);
      ceph_assert(in);

      // map fragset into a frag_t list, based on the inode fragtree
      frag_vec_t leaves;
      // 源端一个边界范围在本地可能覆盖多个叶分片。
      for (const auto& frag : p->second) {
	in->dirfragtree.get_leaves_under(frag, leaves);
      }
      dout(10) << " bound inode " << p->first << " fragset " << p->second << " maps to " << leaves << dendl;

      // 每个叶分片都要存在并被固定才能确定交接范围。
      for (const auto& leaf : leaves) {
	CDir *bound = mdcache->get_dirfrag(dirfrag_t(p->first, leaf));
	if (!bound) {
	  dout(7) << "  opening bounding dirfrag " << leaf << " on " << *in << dendl;
	  // 缺失的分片异步从远端打开，本轮继续检查其余边界。
	  mdcache->open_remote_dirfrag(in, leaf, gather.new_sub());
	  continue;
	}

	// 重入时跳过已固定分片，避免重复增加引用。
	if (!bound->state_test(CDir::STATE_IMPORTBOUND)) {
	  dout(7) << "  pinning import bound " << *bound << dendl;
	  bound->get(CDir::PIN_IMPORTBOUND);
	  bound->state_set(CDir::STATE_IMPORTBOUND);
	} else {
	  dout(7) << "  already pinned import bound " << *bound << dendl;
	}
	// 不论何时完成固定，都纳入本轮实际边界集合。
	import_bounds.insert(bound);
      }
    }

    // 只要还有异步打开操作，就等全部结束后重新检查。
    if (gather.has_subs()) {
      C_MDS_ExportPrepFactory cf(this, m);
      // 先安装携带原消息的汇合回调，再允许它触发。
      gather.set_finisher(cf.build());
      gather.activate();
      return;
    }

    dout(7) << " all ready, noting auth and freezing import region" << dendl;

    // 缓存可写且两把统计锁都能立即写入时才允许接管。
    if (!mdcache->is_readonly() &&
	// for pinning scatter gather. loner has a higher chance to get wrlock
	diri->filelock.can_wrlock(diri->get_loner()) &&
	diri->nestlock.can_wrlock(diri->get_loner())) {
      // 用独立变更对象跨消息持有根的统计写锁。
      it->second.mut = new MutationImpl();
      // force some locks.  hacky.
      // 固定目录和递归统计的汇集状态，避免交接中途切换。
      mds->locker->wrlock_force(&dir->inode->filelock, it->second.mut);
      mds->locker->wrlock_force(&dir->inode->nestlock, it->second.mut);

      // note that i am an ambiguous auth for this subtree.
      // specify bounds, since the exporter explicitly defines the region.
      // 只在已确定边界内登记双权威，源端仍排在第一位。
      mdcache->adjust_bounded_subtree_auth(dir, import_bounds,
					 pair<int,int>(oldauth, mds->get_nodeid()));
      // 核对缓存划出的实际边界和刚打开的分片一致。
      mdcache->verify_subtree_bounds(dir, import_bounds);
      // freeze.
      // 先冻结导入区域，再声明可以接收目录内容。
      dir->_freeze_tree();
      // note new state
      it->second.state = IMPORT_PREPPED;
    } else {
      dout(7) << " couldn't acquire all needed locks, failing. " << *dir << dendl;
      // 只读或无法立即取得统计锁时拒绝准备。
      success = false;
    }
  } else {
    dout(7) << " not active, failing. " << *dir << dendl;
    // 等待期间退出活动状态也要撤销已建立的准备资源。
    success = false;
  }

  // 失败时先清理本端引用，源端收到拒绝后不会再发取消。
  if (!success)
    import_reverse_prepping(dir, it->second);

  // ok!
  dout(7) << " sending export_prep_ack on " << *dir << dendl;
  // 沿原连接回复本轮事务的准备结果。
  mds->send_message(make_message<MExportDirPrepAck>(dir->dirfrag(), success, m->get_tid()), m->get_connection());

  ceph_assert(g_conf()->mds_kill_import_at != 4);
}




// 导入开始日志回调持有根分片和待完成的会话信息。
class C_MDS_ImportDirLoggedStart : public MigratorLogContext {
  // 记录提交日志时的分片身份。
  dirfrag_t df;
  // 指针由等待引用固定到日志回调返回。
  CDir *dir;
  // 记录应接收导入确认的旧权威。
  mds_rank_t from;
public:
  // 保存会话及其状态序号，供日志完成后核对等待期间的会话变化。
  map<client_t,pair<Session*,uint64_t> > imported_session_map;

  // 构造时取得额外引用，保护异步日志完成路径。
  C_MDS_ImportDirLoggedStart(Migrator *m, CDir *d, mds_rank_t f) :
    MigratorLogContext(m), df(d->dirfrag()), dir(d), from(f) {
    dir->get(CDir::PIN_PTRWAITER);
  }
  // 将预备会话交给导入状态机后释放回调自己的根引用。
  void finish(int r) override {
    mig->import_logged_start(df, dir, from, imported_session_map);
    dir->put(CDir::PIN_PTRWAITER);
  }
};

// 在已冻结的目标范围内重建目录缓存，并提交可供恢复的导入开始事件。
void Migrator::handle_export_dir(const cref_t<MExportDir> &m)
{
  ceph_assert(g_conf()->mds_kill_import_at != 5);
  CDir *dir = mdcache->get_dirfrag(m->dirfrag);
  ceph_assert(dir);

  mds_rank_t oldauth = mds_rank_t(m->get_source().num());
  dout(7) << "importing " << *dir << " from " << oldauth << dendl;

  // 此时分片仍是冻结副本，尚未解码源端权威内容。
  ceph_assert(!dir->is_auth());
  ceph_assert(dir->freeze_tree_state);
  
  map<dirfrag_t,import_state_t>::iterator it = import_state.find(m->dirfrag);
  ceph_assert(it != import_state.end());
  // 必须已经准备成功，且来源和事务号都匹配。
  ceph_assert(it->second.state == IMPORT_PREPPED);
  ceph_assert(it->second.tid == m->get_tid());
  ceph_assert(it->second.peer == oldauth);

  // 需要时将导入根强制恢复成分片树中的叶子。
  if (!dir->get_inode()->dirfragtree.is_leaf(dir->get_frag()))
    dir->get_inode()->dirfragtree.force_to_leaf(g_ceph_context, dir->get_frag());

  mdcache->show_subtrees();

  // 先创建日志回调，让它接收后续准备的会话表。
  C_MDS_ImportDirLoggedStart *onlogged = new C_MDS_ImportDirLoggedStart(this, dir, oldauth);

  // start the journal entry
  // 事件记下导入根、排除边界及旧权威，便于重放后裁决。
  EImportStart *le = new EImportStart(mds->mdlog, dir->dirfrag(), m->bounds, oldauth);

  // 将定位导入根所需的父目录上下文加入日志。
  le->metablob.add_dir_context(dir);
  
  // adjust auth (list us _first_)
  // 把本端提到第一权威位置，保留旧端以表示交接未决。
  mdcache->adjust_subtree_auth(dir, mds->get_nodeid(), oldauth);

  // new client sessions, open these after we journal
  // include imported sessions in EImportStart
  auto cmp = m->client_map.cbegin();
  map<client_t,entity_inst_t> client_map;
  map<client_t,client_metadata_t> client_metadata_map;
  // 按源端编码顺序读取客户端实例和元数据。
  decode(client_map, cmp);
  decode(client_metadata_map, cmp);
  ceph_assert(cmp.end());
  // 过滤被封禁的客户端后预备会话，日志回调保存各会话的状态序号，导入事件记录会话表版本。
  le->cmapv = mds->server->prepare_force_open_sessions(client_map, client_metadata_map,
						       onlogged->imported_session_map);
  // 将会话恢复所需信息与目录变更写进同一个事件。
  encode(client_map, le->client_map, mds->mdsmap->get_up_features());
  encode(client_metadata_map, le->client_map);

  auto blp = m->export_data.cbegin();
  int num_imported_inodes = 0;
  // 逐段消费源端依次追加的分片，共享能力表和脏分散锁列表。
  while (!blp.end()) {
    // 用当前日志段跟踪各分片导入后需要回写的状态。
    decode_import_dir(blp,
                      oldauth, 
                      dir,                 // import root
                      le,
                      mds->mdlog->get_current_segment(),
                      it->second.peer_exports,
                      it->second.updated_scatterlocks,
                      num_imported_inodes);
  }
  dout(10) << " " << m->bounds.size() << " imported bounds" << dendl;
  
  // include bounds in EImportStart
  set<CDir*> import_bounds;
  // 边界自身不在迁移内容中，单独把它们补入日志上下文。
  for (const auto &bound : m->bounds) {
    CDir *bd = mdcache->get_dirfrag(bound);
    ceph_assert(bd);
    le->metablob.add_dir(bd, false);  // note that parent metadata is already in the event
    import_bounds.insert(bd);
  }
  // 确认收到的边界与缓存中的子树切分一致。
  mdcache->verify_subtree_bounds(dir, import_bounds);

  // adjust popularity
  // 将接收子树的热度加到各级祖先的嵌套负载统计中。
  mds->balancer->add_import(dir);

  dout(7) << "did " << *dir << dendl;

  // note state
  // 先进入等待日志阶段，此时源端还没有收到数据确认。
  it->second.state = IMPORT_LOGGINGSTART;
  ceph_assert(g_conf()->mds_kill_import_at != 6);

  // log it
  // 提交并推动刷出，只有完成回调才会发确认消息。
  mds->mdlog->submit_entry(le, onlogged);
  mds->mdlog->flush();

  // some stats
  if (mds->logger) {
    mds->logger->inc(l_mds_imported);
    mds->logger->inc(l_mds_imported_inodes, num_imported_inodes);
  }
}


/*
 * this is an import helper
 *  called by import_finish, and import_reverse and friends.
 */
// 在成功和失败路径对称释放导入根、边界节点和叶分片引用。
void Migrator::import_remove_pins(CDir *dir, set<CDir*>& bounds)
{
  import_state_t& stat = import_state[dir->dirfrag()];
  // root
  // 根分片不再需要准备阶段的固定与导入标记。
  dir->put(CDir::PIN_IMPORTING);
  dir->state_clear(CDir::STATE_IMPORTING);

  // bounding inodes
  set<inodeno_t> did;
  // 按原始边界名单遍历，同一节点只释放一次目录驻留引用。
  for (list<dirfrag_t>::iterator p = stat.bound_ls.begin();
       p != stat.bound_ls.end();
       ++p) {
    // 一个节点下多个边界分片共享此前取得的引用。
    if (did.count(p->ino))
      continue;
    did.insert(p->ino);
    CInode *in = mdcache->get_inode(p->ino);
    ceph_assert(in);
    // 允许缓存重新淘汰不再需要的目录分片。
    in->put_stickydirs();
  }

  // 准备尚未完成时部分边界可能还没来得及固定。
  if (stat.state == IMPORT_PREPPING) {
    for (auto bd : bounds) {
      // 只释放已经设置导入边界标记的分片。
      if (bd->state_test(CDir::STATE_IMPORTBOUND)) {
	bd->put(CDir::PIN_IMPORTBOUND);
	bd->state_clear(CDir::STATE_IMPORTBOUND);
      }
    }
  // 准备完成后所有实际边界都应持有配对引用。
  } else if (stat.state >= IMPORT_PREPPED) {
    // bounding dirfrags
    for (auto bd : bounds) {
      // 缺失标记意味着准备和收尾看到的边界不一致。
      ceph_assert(bd->state_test(CDir::STATE_IMPORTBOUND));
      bd->put(CDir::PIN_IMPORTBOUND);
      bd->state_clear(CDir::STATE_IMPORTBOUND);
    }
  }
}

// 把回退期间收集的请求推迟到树解冻后再调度。
class C_MDC_QueueContexts : public MigratorContext {
public:
  // 保存从各个索引节点取下的等待者。
  MDSContext::vec contexts;
  // 创建空列表，供回退遍历逐步填充。
  C_MDC_QueueContexts(Migrator *m) : MigratorContext(m) {}
  // 解冻回调把这些请求放到排名等待队列前端。
  void finish(int r) override {
    // execute contexts immediately after 'this' context
    get_mds()->queue_waiters_front(contexts);
  }
};

/*
 * note: this does teh full work of reversing and import and cleaning up
 *  state.  
 * called by both handle_mds_failure and by handle_resolve (if we are
 *  a survivor coping with an exporter failure+recovery).
 */
// 源端未提交交接时撤销已解码的权威内容，恢复本端副本身份。
void Migrator::import_reverse(CDir *dir)
{
  dout(7) << *dir << dendl;

  import_state_t& stat = import_state[dir->dirfrag()];

  set<CDir*> bounds;
  // 在改变权威前记下本次回退不能跨越的子树边界。
  mdcache->get_subtree_bounds(dir, bounds);

  // remove pins
  // 解除准备时固定的根和所有边界。
  import_remove_pins(dir, bounds);

  // update auth, with possible subtree merge.
  ceph_assert(dir->is_subtree_root());
  // 恢复裁决阶段先尝试裁剪非权威子树缓存。
  if (mds->is_resolve())
    mdcache->trim_non_auth_subtree(dir);

  // 将整段子树的管理权退回旧权威。
  mdcache->adjust_subtree_auth(dir, stat.peer);

  // 建立统一的解冻等待者，暂存回退中需要重试的请求。
  auto fin = new C_MDC_QueueContexts(this);
  // 只有根节点和其下子树都不再由本端管理时才清除分散统计。
  if (!dir->get_inode()->is_auth() &&
      !dir->get_inode()->has_subtree_root_dirfrag(mds->get_nodeid())) {
    dir->get_inode()->clear_scatter_dirty();
    // wake up scatter_nudge waiters
    // 将受根权威变化影响的等待者移入延迟队列。
    dir->get_inode()->take_waiting(CInode::WAIT_ANY_MASK, fin->contexts);
  }

  int num_dentries = 0;
  // adjust auth bits.
  std::deque<CDir*> q;
  q.push_back(dir);
  // 广度遍历接收过的分片，逐层撤销解码产生的权威状态。
  while (!q.empty()) {
    CDir *cur = q.front();
    q.pop_front();
    
    // dir
    // 先让分片自身回到导入前的角色。
    cur->abort_import();

    for (auto &p : *cur) {
      CDentry *dn = p.second;

      // dentry
      // 目录项恢复副本序号，不再管理其他副本。
      dn->clear_auth();
      dn->clear_replica_map();
      dn->set_replica_nonce(CDentry::EXPORT_NONCE);
      // 回退后不能继续以权威身份刷写目录项。
      if (dn->is_dirty()) 
	dn->mark_clean();

      // inode?
      // 只有主链接的目标节点随本次导入改变过权威。
      if (dn->get_linkage()->is_primary()) {
	CInode *in = dn->get_linkage()->get_inode();
	// 将节点改回副本并清理权威端的副本名单。
	in->state_clear(CInode::STATE_AUTH);
	in->clear_replica_map();
	in->set_replica_nonce(CInode::EXPORT_NONCE);
	// 清除不再由本端回写的节点和递归统计脏状态。
	if (in->is_dirty()) 
	  in->mark_clean();
	in->clear_dirty_rstat();
	// 仍管理独立子树时保留该节点的分散统计责任。
	if (!in->has_subtree_root_dirfrag(mds->get_nodeid())) {
	  in->clear_scatter_dirty();
	  in->take_waiting(CInode::WAIT_ANY_MASK, fin->contexts);
	}

	// 撤回父关系回写、客户端可写和恢复标记。
	in->clear_dirty_parent();

	in->clear_clientwriteable();
	in->state_clear(CInode::STATE_NEEDSRECOVER);

	// 旧权威重新负责锁汇集，本端不再等这些副本应答。
	in->authlock.clear_gather();
	in->linklock.clear_gather();
	in->dirfragtreelock.clear_gather();
	in->filelock.clear_gather();

	// 清除随权威内容导入的文件锁。
	in->clear_file_locks();

	// non-bounding dir?
	auto&& dfs = in->get_dirfrags();
	for (const auto& dir : dfs) {
	  // 遇到原有独立子树就停止下钻，避免误撤销其他权威范围。
	  if (bounds.count(dir) == 0)
	    q.push_back(dir);
        }
      }

      // 将回退的目录项放到淘汰队尾，累计本轮可尝试裁剪的数量。
      mdcache->touch_dentry_bottom(dn); // move dentry to tail of LRU
      ++num_dentries;
    }
  }

  // 先挂上解冻等待者，保证同步完成撤销时也能唤醒这些请求。
  dir->add_waiter(CDir::WAIT_UNFREEZE, fin);

  // 只有已确认导入开始的事务才在这里逐项撤销预建能力。
  if (stat.state == IMPORT_ACKING) {
    // remove imported caps
    // 按节点找回源端导出的客户端能力记录。
    for (map<CInode*,map<client_t,Capability::Export> >::iterator p = stat.peer_exports.begin();
	 p != stat.peer_exports.end();
	 ++p) {
      CInode *in = p->first;
      for (map<client_t,Capability::Export>::iterator q = p->second.begin();
	   q != p->second.end();
	   ++q) {
	// 对照现有能力区分本次新建和原本就存在的能力。
	Capability *cap = in->get_client_cap(q->first);
	if (!cap) {
	  // 没有建立对应会话时才允许找不到能力。
	  ceph_assert(!stat.session_map.count(q->first));
	  continue;
	}
	// 新建的临时能力直接删除，原有能力仅清除可写标记。
	if (cap->is_importing())
	  in->remove_client_cap(q->first);
	else
	  cap->clear_clientwriteable();
      }
      // 该节点的客户端均已检查，归还解码时增加的能力引用。
      in->put(CInode::PIN_IMPORTINGCAPS);
    }
  }

  // 这里只能递减已移交给导入记录的会话计数，LOGGINGSTART 时会话表还在日志回调中。
  if (stat.state == IMPORT_LOGGINGSTART || stat.state == IMPORT_ACKING) {
    for (auto& p : stat.session_map) {
      Session *session = p.second.first;
      session->dec_importing();
    }
    // 仅关闭本次强制打开、状态序号未变且客户端未主动打开的会话。
    mds->server->close_forced_opened_sessions(stat.session_map);
  }
	 
  // log our failure
  // 提交失败结束事件，使日志重放可以识别已撤销的导入。
  mds->mdlog->submit_entry(new EImportFinish(dir, false));	// log failure

  // 按已降权目录项数量尝试回收缓存。
  mdcache->trim(num_dentries); // try trimming dentries

  // notify bystanders; wait in aborting state
  // 先标明正在撤销，待旁观者恢复旧权威后再解冻。
  stat.state = IMPORT_ABORTING;
  import_notify_abort(dir, bounds);
}

// 恢复确认本端接管时，代替失联源端通知其他副本。
void Migrator::import_notify_finish(CDir *dir, set<CDir*>& bounds)
{
  dout(7) << *dir << dendl;

  import_state_t& stat = import_state[dir->dirfrag()];
  // 逐个更正仍在名单中的旁观者。
  for (set<mds_rank_t>::iterator p = stat.bystanders.begin();
       p != stat.bystanders.end();
       ++p) {
    // 通知从双权威切到本端单独负责，这条恢复路径不要求应答。
    auto notify = make_message<MExportDirNotify>(dir->dirfrag(), stat.tid, false,
        pair<int,int>(stat.peer, mds->get_nodeid()),
        pair<int,int>(mds->get_nodeid(), CDIR_AUTH_UNKNOWN));
    // 用原边界限制每个旁观者要调整的范围。
    for (set<CDir*>::iterator i = bounds.begin(); i != bounds.end(); ++i)
      notify->get_bounds().push_back((*i)->dirfrag());
    mds->send_message_mds(notify, *p);
  }
}

// 导入失败时通知旁观者恢复源端单独负责，并等待确认。
void Migrator::import_notify_abort(CDir *dir, set<CDir*>& bounds)
{
  dout(7) << *dir << dendl;
  
  import_state_t& stat = import_state[dir->dirfrag()];
  for (set<mds_rank_t>::iterator p = stat.bystanders.begin();
       p != stat.bystanders.end(); ) {
    // 降级时剔除不能处理通知的排名，避免永远等不到它们的应答。
    if (mds->is_cluster_degraded() &&
	!mds->mdsmap->is_clientreplay_or_active_or_stopping(*p)) {
      // this can happen if both exporter and bystander fail in the same mdsmap epoch
      stat.bystanders.erase(p++);
      continue;
    }
    // 要求其余副本确认从双权威退回源端。
    auto notify = make_message<MExportDirNotify>(dir->dirfrag(), stat.tid, true,
        mds_authority_t(stat.peer, mds->get_nodeid()),
        mds_authority_t(stat.peer, CDIR_AUTH_UNKNOWN));
    // 同时发送边界，保留嵌套子树各自的权威。
    for (set<CDir*>::iterator i = bounds.begin(); i != bounds.end(); ++i)
      notify->get_bounds().push_back((*i)->dirfrag());
    mds->send_message_mds(notify, *p);
    ++p;
  }
  // 无需等待任何旁观者时可以立即解除冻结。
  if (stat.bystanders.empty()) {
    dout(7) << "no bystanders, finishing reverse now" << dendl;
    import_reverse_unfreeze(dir);
  } else {
    ceph_assert(g_conf()->mds_kill_import_at != 10);
  }
}

// 撤销通知完成后，以副本身份解冻并清除导入记录。
void Migrator::import_reverse_unfreeze(CDir *dir)
{
  dout(7) << *dir << dendl;
  ceph_assert(!dir->is_auth());
  // 本端已非权威，丢弃过渡期间积压的副本过期消息。
  mdcache->discard_delayed_expire(dir);
  // 释放树冻结并触发此前挂起的重试。
  dir->unfreeze_tree();
  // 仍为子树根时尝试合并恢复后的同权威区域。
  if (dir->is_subtree_root())
    mdcache->try_subtree_merge(dir);
  // 把事务删除和持锁清理交给共用收尾步骤。
  import_reverse_final(dir);
}

// 准备失败和完整回滚最终都在此解除事务与锁的关联。
void Migrator::import_reverse_final(CDir *dir) 
{
  dout(7) << *dir << dendl;

  // clean up
  map<dirfrag_t, import_state_t>::iterator it = import_state.find(dir->dirfrag());
  ceph_assert(it != import_state.end());

  // 删除记录前保留变更对象，避免丢失尚待释放的锁。
  MutationRef mut = it->second.mut;
  import_state.erase(it);

  // send pending import_maps?
  // 重新检查能否发送因迁移而延迟的恢复消息。
  mdcache->maybe_send_pending_resolves();

  // 只有准备阶段确实取得统计锁时才需要释放和清理。
  if (mut) {
    mds->locker->drop_locks(mut.get());
    mut->cleanup();
  }

  mdcache->show_subtrees();
  //audit();  // this fails, bc we munge up the subtree map during handle_import_map (resolve phase)
}




// 导入开始日志完成后预建能力，向旧权威返回对应标识。
void Migrator::import_logged_start(dirfrag_t df, CDir *dir, mds_rank_t from,
				   map<client_t,pair<Session*,uint64_t> >& imported_session_map)
{
  dout(7) << *dir << dendl;

  map<dirfrag_t, import_state_t>::iterator it = import_state.find(dir->dirfrag());
  ceph_assert(it != import_state.end());
  // 此处要求导入记录仍在，若已转入撤销阶段就跳过会话移交和成功应答。
  if (it->second.state != IMPORT_LOGGINGSTART) {
    dout(7) << "import " << df << " must have aborted" << dendl;
    return;
  }

  // note state
  // 进入等待源端决定的阶段，源端失联时需要恢复裁决。
  it->second.state = IMPORT_ACKING;

  ceph_assert(g_conf()->mds_kill_import_at != 7);

  // force open client sessions and finish cap import
  // false 保留会话导入计数，首次接管能力或回滚时再递减。
  mds->server->finish_force_open_sessions(imported_session_map, false);
  
  map<inodeno_t,map<client_t,Capability::Import> > imported_caps;
  // 按节点生成源端通知客户端所需的能力接续信息。
  for (map<CInode*, map<client_t,Capability::Export> >::iterator p = it->second.peer_exports.begin();
       p != it->second.peer_exports.end();
       ++p) {
    // parameter 'peer' is NONE, delay sending cap import messages to client
    // 使用无效排名推迟合并及客户端通知，直到源端确认交接。
    finish_import_inode_caps(p->first, MDS_RANK_NONE, true, imported_session_map,
			     p->second, imported_caps[p->first->ino()]);
  }

  // 将会话表从日志回调转交给跨消息存活的导入记录。
  it->second.session_map.swap(imported_session_map);
  
  // send notify's etc.
  dout(7) << "sending ack for " << *dir << " to old auth mds." << from << dendl;

  // test surviving observer of a failed migration that did not complete
  //assert(dir->replica_map.size() < 2 || mds->get_nodeid() != 0);

  // 应答关联原事务，并按节点和客户端携带新能力标识。
  auto ack = make_message<MExportDirAck>(dir->dirfrag(), it->second.tid);
  encode(imported_caps, ack->imported_caps);

  // 源端收到确认后才能开始记录导出决定。
  mds->send_message_mds(ack, from);
  ceph_assert(g_conf()->mds_kill_import_at != 8);

  mdcache->show_subtrees();
}

// 核对结束消息所属事务，再按最终标志推进接管。
void Migrator::handle_export_finish(const cref_t<MExportDirFinish> &m)
{
  CDir *dir = mdcache->get_dirfrag(m->get_dirfrag());
  ceph_assert(dir);
  dout(7) << *dir << (m->is_last() ? " last" : "") << dendl;

  map<dirfrag_t,import_state_t>::iterator it = import_state.find(m->get_dirfrag());
  ceph_assert(it != import_state.end());
  // 防止旧结束消息完成同一分片上的新事务。
  ceph_assert(it->second.tid == m->get_tid());

  // 正常流程由源端通知旁观者，本端只按消息决定是否解冻。
  import_finish(dir, false, m->is_last());
}

// 首次结束时合并能力，最终结束时才释放冻结和导入记录。
void Migrator::import_finish(CDir *dir, bool notify, bool last)
{
  dout(7) << *dir << dendl;

  map<dirfrag_t,import_state_t>::iterator it = import_state.find(dir->dirfrag());
  ceph_assert(it != import_state.end());
  ceph_assert(it->second.state == IMPORT_ACKING || it->second.state == IMPORT_FINISHING);

  // 只在第一次收到结束决定时把旧权威从冻结根的权威对中移除。
  if (it->second.state == IMPORT_ACKING) {
    ceph_assert(dir->is_auth());
    mdcache->adjust_subtree_auth(dir, mds->get_nodeid(), mds->get_nodeid());
  }

  // log finish
  ceph_assert(g_conf()->mds_kill_import_at != 9);

  // 分两次结束时不能重复合并能力或重复递减会话计数。
  if (it->second.state == IMPORT_ACKING) {
    // 遍历导入开始阶段暂存的节点和客户端能力。
    for (map<CInode*, map<client_t,Capability::Export> >::iterator p = it->second.peer_exports.begin();
	p != it->second.peer_exports.end();
	++p) {
      CInode *in = p->first;
      ceph_assert(in->is_auth());
      for (map<client_t,Capability::Export>::iterator q = p->second.begin();
	  q != p->second.end();
	  ++q) {
	// 没有相应导入会话就跳过该客户端。
	auto r = it->second.session_map.find(q->first);
	if (r == it->second.session_map.end())
	  continue;

	Session *session = r->second.first;
	Capability *cap = in->get_client_cap(q->first);
	ceph_assert(cap);
	// 合入源端权威能力并结束临时导入标记。
	cap->merge(q->second, true);
	cap->clear_importing();
	// 用旧能力号和迁移前序号通知客户端接管，缓存层同时附上快照域信息。
	mdcache->do_cap_import(session, in, cap, q->second.cap_id, q->second.seq,
				    q->second.mseq - 1, it->second.peer, CEPH_CAP_FLAG_AUTH);
      }
      // 清空已消费的能力载荷，保留节点键供最终解冻后释放引用。
      p->second.clear();
      in->replica_caps_wanted = 0;
    }
    // 每个会话只减一次导入计数，与持有的节点数无关。
    for (auto& p : it->second.session_map) {
      Session *session = p.second.first;
      session->dec_importing();
    }
  }

  // 非末次 Finish 后保留冻结和统计锁，等末次消息或源端退出时再收尾。
  if (!last) {
    ceph_assert(it->second.state == IMPORT_ACKING);
    it->second.state = IMPORT_FINISHING;
    return;
  }

  // remove pins
  set<CDir*> bounds;
  // 最终阶段再取边界，供恢复通知和固定引用清理共用。
  mdcache->get_subtree_bounds(dir, bounds);

  // 仅代替源端收尾时由接收端主动通知旁观者。
  if (notify)
    import_notify_finish(dir, bounds);

  // 解除根和边界上与导入准备配对的固定。
  import_remove_pins(dir, bounds);

  map<CInode*, map<client_t,Capability::Export> > peer_exports;
  // 先移出节点集合，删除事务后仍需逐个评估能力锁。
  it->second.peer_exports.swap(peer_exports);

  // clear import state (we're done!)
  // 保留持锁对象后删除导入记录。
  MutationRef mut = it->second.mut;
  import_state.erase(it);

  // 提交成功结束事件，此处没有等待该事件刷出再解冻。
  mds->mdlog->submit_entry(new EImportFinish(dir, true));

  // process delayed expires
  // 本端已接管权威，须处理过渡期间暂缓的副本过期消息。
  mdcache->process_delayed_expire(dir);

  // unfreeze tree, with possible subtree merge.
  // 解冻后再尝试消除不必要的子树边界。
  dir->unfreeze_tree();
  mdcache->try_subtree_merge(dir);

  mdcache->show_subtrees();
  //audit();  // this fails, bc we munge up the subtree map during handle_import_map (resolve phase)

  // 释放准备时取得的统计写锁及其附带引用。
  if (mut) {
    mds->locker->drop_locks(mut.get());
    mut->cleanup();
  }

  // re-eval imported caps
  // 遍历保留下来的节点键，完成推迟的能力锁评估。
  for (map<CInode*, map<client_t,Capability::Export> >::iterator p = peer_exports.begin();
       p != peer_exports.end();
       ++p) {
    // 只评估仍归本端的节点，但每个节点都要归还导入能力引用。
    if (p->first->is_auth())
      mds->locker->eval(p->first, CEPH_CAP_LOCKS, true);
    p->first->put(CInode::PIN_IMPORTINGCAPS);
  }

  // send pending import_maps?
  // 导入已退出在途集合，重查待发的恢复消息。
  mdcache->maybe_send_pending_resolves();

  // did i just import mydir?
  // 接回本排名的专用目录时补齐本地目录内容。
  if (dir->ino() == MDS_INO_MDSDIR(mds->get_nodeid()))
    mdcache->populate_mydir();

  // is it empty?
  // 当前条目为空且节点权威在别处时，尝试把分片一并交还。
  if (dir->get_num_head_items() == 0 &&
      !dir->inode->is_auth()) {
    // reexport!
    export_empty_import(dir);
  }
}

void Migrator::dump_export_states(Formatter *f)
{
  f->open_array_section("states");
  for (const auto& [dir, state] : export_state) {
    f->open_object_section("state");

    f->dump_unsigned("tid", state.tid);

    dir->dump(f, CDir::DUMP_PATH | CDir::DUMP_DIRFRAG);

    f->dump_string("state", get_export_statename(state.state));

    f->open_object_section("state_history");
    for (const auto& [s, _1] : state.state_history) {
      f->open_object_section(get_export_statename(s));
      f->dump_stream("start_at") << state.get_start_time(s);
      f->dump_float("time_spent", state.get_time_spent(s));
      f->close_section();
    }
    f->close_section();

    f->dump_int("peer", state.peer);

    switch (state.state) {
    case EXPORT_DISCOVERING:
    case EXPORT_FREEZING:
      f->dump_stream("last_cum_auth_pins_change") << state.last_cum_auth_pins_change;
      f->dump_int("last_cum_auth_pins", state.last_cum_auth_pins);
      f->dump_int("num_remote_waiters", state.num_remote_waiters);

      break;

    case EXPORT_PREPPING:
    case EXPORT_WARNING:
      f->open_array_section("flushed_clients");
      for (const auto &client : state.export_client_set)
	f->dump_int("client", client.v);
      f->close_section();

      f->open_array_section("warning_ack_waiting");
      for (const auto &rank : state.warning_ack_waiting)
	f->dump_int("rank", rank);
      f->close_section();

      if (state.state == EXPORT_PREPPING)
	break;
      // fall-thru

    case EXPORT_EXPORTING:
    case EXPORT_LOGGINGFINISH:
    case EXPORT_NOTIFYING:
      f->open_array_section("notify_ack_waiting");
      for (const auto &rank : state.notify_ack_waiting)
	f->dump_int("rank", rank);
      f->close_section();

      break;

    default:
      break;
    }

    if (state.state >= EXPORT_DISCOVERING) {
      f->dump_unsigned("approx_size", state.approx_size);
      f->dump_unsigned("unfreeze_tree_waiters", dir->count_unfreeze_tree_waiters());
      f->dump_float("freeze_tree_time", state.get_freeze_tree_time());
    }

    f->close_section();
  }
  f->close_section();
}

// 恢复主链接对应的节点版本、权威状态和仍待接管的能力。
void Migrator::decode_import_inode(CDentry *dn, bufferlist::const_iterator& blp,
				   mds_rank_t oldauth, LogSegmentRef const& ls,
				   map<CInode*, map<client_t,Capability::Export> >& peer_exports,
				   list<ScatterLock*>& updated_scatterlocks)
{ 
  CInode *in;
  bool added = false;
  DECODE_START(1, blp); 
  dout(15) << " on " << *dn << dendl;

  inodeno_t ino;
  snapid_t last;
  // 节点号和快照区间末端共同定位缓存版本。
  decode(ino, blp);
  decode(last, blp);

  in = mdcache->get_inode(ino, last);
  // 仅在没有同版本副本时新建节点，已有对象直接接收权威状态。
  if (!in) {
    in = new CInode(mds->mdcache, true, 2, last);
    added = true;
  }

  // state after link  -- or not!  -sage
  // 解码节点内容并关联日志段，能力另行暂存。
  in->decode_import(blp, ls);  // cap imports are noted for later action

  // caps
  // 权威导入还要读取各排名的能力需求。
  decode_import_inode_caps(in, true, blp, peer_exports);

  DECODE_FINISH(blp);

  // add inode?
  // 新节点解码出完整身份后才放入缓存索引。
  if (added) {
    mdcache->add_inode(in);
    dout(10) << "added " << *in << dendl;
  } else {
    dout(10) << "  had " << *in << dendl;
  }

  // link before state  -- or not!  -sage
  // 目录项尚未指向该对象时只能从空链接建立主链接。
  if (dn->get_linkage()->get_inode() != in) {
    ceph_assert(!dn->get_linkage()->get_inode());
    dn->dir->link_primary_inode(dn, in);
  }

  // 子目录还要加入父分片的热度跟踪列表。
  if (in->is_dir())
    dn->dir->pop_lru_subdirs.push_back(&in->item_pop_lru);
 
  // 恢复源端尚未向上汇总的递归统计标记。
  if (in->get_inode()->is_dirty_rstat())
    in->mark_dirty_rstat();

  // 存在客户端写范围时重新纳入可写节点跟踪。
  if (!in->get_inode()->client_ranges.empty())
    in->mark_clientwriteable();
  
  // clear if dirtyscattered, since we're going to journal this
  //  but not until we _actually_ finish the import...
  // 文件统计锁带有脏状态时，既记录到导入列表也通知锁管理器。
  if (in->filelock.is_dirty()) {
    updated_scatterlocks.push_back(&in->filelock);
    mds->locker->mark_updated_scatterlock(&in->filelock);
  }

  // 分片树的待汇集变化同样要重新登记。
  if (in->dirfragtreelock.is_dirty()) {
    updated_scatterlocks.push_back(&in->dirfragtreelock);
    mds->locker->mark_updated_scatterlock(&in->dirfragtreelock);
  }

  // adjust replica list
  //assert(!in->is_replica(oldauth));  // not true on failed export
  // 旧权威转成副本，本端从接收的副本名单中移除自身。
  in->add_replica(oldauth, CInode::EXPORT_NONCE);
  if (in->is_replica(mds->get_nodeid()))
    in->remove_replica(mds->get_nodeid());

  // 快照锁稳定但未同步时，由新权威尝试重新评估。
  if (in->snaplock.is_stable() &&
      in->snaplock.get_state() != LOCK_SYNC)
      mds->locker->try_eval(&in->snaplock, NULL);

  // 策略锁也只在稳定且尚未同步时触发评估。
  if (in->policylock.is_stable() &&
      in->policylock.get_state() != LOCK_SYNC)
      mds->locker->try_eval(&in->policylock, NULL);
}

// 先解出源端能力和排名需求，实际授予留给会话准备之后。
void Migrator::decode_import_inode_caps(CInode *in, bool auth_cap,
					bufferlist::const_iterator &blp,
					map<CInode*, map<client_t,Capability::Export> >& peer_exports)
{
  DECODE_START(1, blp);
  map<client_t,Capability::Export> cap_map;
  decode(cap_map, blp);
  // 只有权威迁移载荷包含其他排名所需的能力位。
  if (auth_cap) {
    mempool::mds_co::compact_map<int32_t,int32_t> mds_wanted;
    decode(mds_wanted, blp);
    // 本端已是新权威，不能再把自己列为请求能力的副本。
    mds_wanted.erase(mds->get_nodeid());
    in->set_mds_caps_wanted(mds_wanted);
  }
  // 即使没有客户端能力，权威侧存在固定引用以外的需求也要保留节点。
  if (!cap_map.empty() ||
      (auth_cap && (in->get_caps_wanted() & ~CEPH_CAP_PIN))) {
    // 将能力表转交给后续完成路径并固定节点。
    peer_exports[in].swap(cap_map);
    in->get(CInode::PIN_IMPORTINGCAPS);
  }
  DECODE_FINISH(blp);
}

// 为导入能力配对会话和写范围，按来源排名决定是否立即通知客户端。
void Migrator::finish_import_inode_caps(CInode *in, mds_rank_t peer, bool auth_cap,
					const map<client_t,pair<Session*,uint64_t> >& session_map,
					const map<client_t,Capability::Export> &export_map,
					map<client_t,Capability::Import> &import_map)
{
  // 以投影版本的客户端写范围为准，与按客户端排序的能力表同步遍历。
  const auto& client_ranges = in->get_projected_inode()->client_ranges;
  auto r = client_ranges.cbegin();
  bool needs_recover = false;

  // 逐个核对导出的能力是否有可用的本地会话。
  for (auto& it : export_map) {
    dout(10) << "for client." << it.first << " on " << *in << dendl;

    auto p = session_map.find(it.first);
    // 被封禁的客户端可能没有会话，仍留一条默认结果供源端清理旧能力。
    if (p == session_map.end()) {
      dout(10) << " no session for client." << it.first << dendl;
      (void)import_map[it.first];
      continue;
    }

    Session *session = p->second.first;

    Capability *cap = in->get_client_cap(it.first);
    // 优先复用已有客户端能力，缺失时才加入对应会话。
    if (!cap) {
      cap = in->add_client_cap(it.first, session);
      // 延迟交接时只给新建能力打临时标记，便于失败时有选择地删除。
      if (peer < 0)
	cap->mark_importing();
    }

    // 只有接管权威时才负责检查客户端写范围是否完整。
    if (auth_cap) {
      // 跳过的写范围未能配对导入能力，需要后续恢复。
      while (r != client_ranges.cend() && r->first < it.first) {
	needs_recover = true;
	++r;
      }
      // 范围与当前客户端匹配时标明可写，并前移范围游标。
      if (r != client_ranges.cend() && r->first == it.first) {
	cap->mark_clientwriteable();
	++r;
      }
    }

    // Always ask exporter mds to send cap export messages for auth caps.
    // For non-auth caps, ask exporter mds to send cap export messages to
    // clients who haven't opened sessions. The cap export messages will
    // make clients open sessions.
    // 已有会话时，权威迁移总回传新能力标识，副本交回仅在会话无连接时回传。
    if (auth_cap || !session->get_connection()) {
      Capability::Import& im = import_map[it.first];
      im.cap_id = cap->get_cap_id();
      // 权威迁移沿用导出迁移序号，副本交回则采用本地能力的序号。
      im.mseq = auth_cap ? it.second.mseq : cap->get_mseq();
      // 回传下一次发放将使用的序号。
      im.issue_seq = cap->get_last_seq() + 1;
    }

    // 已知实际来源排名时立即合并，否则等目录交接结束。
    if (peer >= 0) {
      cap->merge(it.second, auth_cap);
      // 按权威接管或释放副本能力选择标志，并携带旧端上一次迁移序号。
      mdcache->do_cap_import(session, in, cap, it.second.cap_id,
				  it.second.seq, it.second.mseq - 1, peer,
				  auth_cap ? CEPH_CAP_FLAG_AUTH : CEPH_CAP_FLAG_RELEASE);
    }
  }

  if (auth_cap) {
    // 能力遍历结束后仍有写范围未配对，也必须标记恢复。
    if (r != client_ranges.cend())
      needs_recover = true;
    if (needs_recover)
      in->state_set(CInode::STATE_NEEDSRECOVER);
  }

  // 立即接管路径在这里清除副本需求并释放能力引用。
  if (peer >= 0) {
    in->replica_caps_wanted = 0;
    in->put(CInode::PIN_IMPORTINGCAPS);
  }
}

// 按一个编码段恢复分片和所有目录项，子分片由外层循环继续读取。
void Migrator::decode_import_dir(bufferlist::const_iterator& blp,
				mds_rank_t oldauth,
				CDir *import_root,
				EImportStart *le,
				LogSegmentRef const& ls,
				map<CInode*,map<client_t,Capability::Export> >& peer_exports,
				list<ScatterLock*>& updated_scatterlocks, int &num_imported)
{
  DECODE_START(1, blp);
  // set up dir
  dirfrag_t df;
  decode(df, blp);

  // 分片所属节点应由发现流程或之前的父目录项建立。
  CInode *diri = mdcache->get_inode(df.ino);
  ceph_assert(diri);
  // 按收到的分片号复用或打开本地分片。
  CDir *dir = diri->get_or_open_dirfrag(mds->mdcache, df.frag);
  ceph_assert(dir);
  
  dout(7) << *dir << dendl;

  // 新开的零版本分片尚未冻结，需要接入导入根的冻结状态。
  if (!dir->freeze_tree_state) {
    ceph_assert(dir->get_version() == 0);
    dir->freeze_tree_state = import_root->freeze_tree_state;
  }

  // assimilate state
  // 将分片元数据和待回写状态接入当前日志段。
  dir->decode_import(blp, ls);

  // adjust replica list
  //assert(!dir->is_replica(oldauth));    // not true on failed export
  // 以交接序号登记旧权威副本，并移除本端原来的副本身份。
  dir->add_replica(oldauth, CDir::EXPORT_NONCE);
  if (dir->is_replica(mds->get_nodeid()))
    dir->remove_replica(mds->get_nodeid());

  // add to journal entry
  // 存在导入事件时把分片状态纳入可重放内容。
  if (le) 
    le->metablob.add_import_dir(dir);

  // take all waiters on this dir
  // NOTE: a pass of imported data is guaranteed to get all of my waiters because
  // a replica's presense in my cache implies/forces it's presense in authority's.
  MDSContext::vec waiters;
  // 原来等待各种分片事件的请求统一改为等待解冻。
  dir->take_waiting(CDir::WAIT_ANY_MASK, waiters);
  // 成功和回退都会解冻，等待者届时再按最终权威重查。
  for (auto c : waiters)
    dir->add_waiter(CDir::WAIT_UNFREEZE, c);  // UNFREEZE will get kicked both on success or failure
  
  dout(15) << "doing contents" << dendl;
  
  // contents
  __u32 nden;
  // 按段内目录项数量消费载荷，避免把下一分片误读为链接。
  decode(nden, blp);
  
  for (; nden>0; nden--) {
    // 每条目录项均计数，包括空链接与远程链接。
    num_imported++;
    
    // dentry
    string dname;
    snapid_t last;
    // 先读名称和快照末端，不能只按名称命中当前版本。
    decode(dname, blp);
    decode(last, blp);
    
    // 查找完全匹配的版本，缺失时先建立空目录项供后续填充。
    CDentry *dn = dir->lookup_exact_snap(dname, last);
    if (!dn)
      dn = dir->add_null_dentry(dname, 1, last);
    
    // 恢复目录项自身状态，链接目标由后面的类型标记决定。
    dn->decode_import(blp, ls);

    // 目录项的副本名单同样要用旧权威替换本端。
    dn->add_replica(oldauth, CDentry::EXPORT_NONCE);
    if (dn->is_replica(mds->get_nodeid()))
      dn->remove_replica(mds->get_nodeid());

    // dentry lock in unreadable state can block path traverse
    // 目录项锁未同步时交给锁管理器尝试重新评估。
    if (dn->lock.get_state() != LOCK_SYNC)
      mds->locker->try_eval(&dn->lock, NULL);

    dout(15) << " got " << *dn << dendl;
    
    // points to...
    char icode;
    decode(icode, blp);
    
    // 空链接不带后续目标，已有缓存也必须为空。
    if (icode == 'N') {
      // null dentry
      ceph_assert(dn->get_linkage()->is_null());  
      
      // fall thru
    }
    // 兼容两种远程链接编码，按类型标记解释备用名称。
    else if (icode == 'L' || icode == 'l') {
      // remote link
      inodeno_t ino;
      unsigned char d_type;
      mempool::mds_co::string alternate_name;

      CDentry::decode_remote(icode, ino, d_type, alternate_name, blp);

      // 已有远程链接须与收到的节点号和备用名称一致。
      if (dn->get_linkage()->is_remote()) {
	ceph_assert(dn->get_linkage()->get_remote_ino() == ino);
        ceph_assert(dn->get_alternate_name() == alternate_name);
      } else {
	// 尚未建立远程链接时补入目标类型、节点号和备用名称。
	dir->link_remote_inode(dn, ino, d_type);
        dn->set_alternate_name(std::move(alternate_name));
      }
    }
    // 主链接包含完整节点，需有可记录该导入的日志事件。
    else if (icode == 'I' || icode == 'i') {
      // inode
      ceph_assert(le);
      // 新格式在独立版本段内同时保存节点和备用名称。
      if (icode == 'i') {
        DECODE_START(2, blp);
        decode_import_inode(dn, blp, oldauth, ls,
                            peer_exports, updated_scatterlocks);
        // 写入备用名称前不能有待应用的目录项投影。
        ceph_assert(!dn->is_projected());
        decode(dn->alternate_name, blp);
        DECODE_FINISH(blp);
      } else {
        // 旧格式直接读取节点，不额外消费备用名称字段。
        decode_import_inode(dn, blp, oldauth, ls,
                            peer_exports, updated_scatterlocks);
      }
    }
    
    // add dentry to journal entry
    // 链接内容完整后再把目录项加入导入事件。
    if (le)
      le->metablob.add_import_dentry(dn);
  }
  
#ifdef MDS_VERIFY_FRAGSTAT
  if (dir->is_complete())
    dir->verify_fragstat();
#endif

  // 分片恢复完毕后重新检查节点的导出固定策略。
  dir->inode->maybe_export_pin();

  dout(7) << " done " << *dir << dendl;
  DECODE_FINISH(blp);
}





// authority bystander

// 旁观者只在当前权威匹配通知前提时更新本地子树。
void Migrator::handle_export_notify(const cref_t<MExportDirNotify> &m)
{
  // 只有客户端重放、活动或停止阶段才参与通知和应答。
  if (!(mds->is_clientreplay() || mds->is_active() || mds->is_stopping())) {
    return;
  }

  CDir *dir = mdcache->get_dirfrag(m->get_dirfrag());

  mds_rank_t from = mds_rank_t(m->get_source().num());
  mds_authority_t old_auth = m->get_old_auth();
  mds_authority_t new_auth = m->get_new_auth();
  
  // 未缓存该分片时无须凭通知创建目录。
  if (!dir) {
    dout(7) << old_auth << " -> " << new_auth
	    << " on missing dir " << m->get_dirfrag() << dendl;
  // 本地视图已变化时跳过更新，避免旧通知覆盖后来的权威。
  } else if (dir->authority() != old_auth) {
    dout(7) << "old_auth was " << dir->authority() 
	    << " != " << old_auth << " -> " << new_auth
	    << " on " << *dir << dendl;
  } else {
    dout(7) << old_auth << " -> " << new_auth
	    << " on " << *dir << dendl;
    // adjust auth
    set<CDir*> have;
    // 将消息中的边界换成本地已有的分片集合。
    mdcache->map_dirfrag_set(m->get_bounds(), have);
    // 只调整边界之内的权威，再尝试合并相邻同权威子树。
    mdcache->adjust_bounded_subtree_auth(dir, have, new_auth);
    
    // induce a merge?
    mdcache->try_subtree_merge(dir);
  }
  
  // send ack
  // 即使分片缺失或旧权威不匹配，只要要求应答也会返回确认。
  if (m->wants_ack()) {
    mds->send_message_mds(make_message<MExportDirNotifyAck>(m->get_dirfrag(), m->get_tid(), m->get_new_auth()), from);
  } else {
    // aborted.  no ack.
    dout(7) << "no ack requested" << dendl;
  }
}

/** cap exports **/
// 将副本上的客户端能力单独送回确定的权威排名。
void Migrator::export_caps(CInode *in)
{
  mds_rank_t dest = in->authority().first;
  dout(7) << "to mds." << dest << " " << *in << dendl;

  // 必须仍有能力、本端不是权威且没有正在进行的权威能力导出。
  ceph_assert(in->is_any_caps());
  ceph_assert(!in->is_auth());
  ceph_assert(!in->is_ambiguous_auth());
  ceph_assert(!in->state_test(CInode::STATE_EXPORTINGCAPS));

  // 单独的能力消息只需标识节点，无需传递目录边界。
  auto ex = make_message<MExportCaps>();
  ex->ino = in->ino();

  // 使用副本格式编码，不附加权威端维护的排名需求。
  encode_export_inode_caps(in, false, ex->cap_bl, ex->client_map, ex->client_metadata_map);

  // 发送后保留旧能力，待客户端交接或匹配的应答清理。
  mds->send_message_mds(ex, dest);
}

// 副本收到接管结果后只移除仍与原能力号匹配的能力。
void Migrator::handle_export_caps_ack(const cref_t<MExportCapsAck> &ack)
{
  mds_rank_t from = ack->get_source().num();
  CInode *in = mdcache->get_inode(ack->ino);
  // 等待期间节点可能已被淘汰，此时无需再通知客户端。
  if (in) {
    ceph_assert(!in->is_auth());

    dout(10) << *ack << " from "
	     << ack->get_source() << " on " << *in << dendl;

    map<client_t,Capability::Import> imported_caps;
    map<client_t,uint64_t> caps_ids;
    auto blp = ack->cap_bl.cbegin();
    // 分别读取接收端分配的新身份和用于核对旧能力的原标识。
    decode(imported_caps, blp);
    decode(caps_ids, blp);

    // 只遍历权威端明确要求副本协助通知的客户端。
    for (auto& it : imported_caps) {
      Capability *cap = in->get_client_cap(it.first);
      // 能力已移除或同一客户端已换能力号时忽略旧回执。
      if (!cap || cap->get_cap_id() != caps_ids.at(it.first))
	continue;

      dout(7) << " telling client." << it.first
	      << " exported caps on " << *in << dendl;
      // 用旧能力身份构造迁出消息，附上权威端返回的新身份。
      auto m = make_message<MClientCaps>(CEPH_CAP_OP_EXPORT, in->ino(), 0,
				       cap->get_cap_id(), cap->get_mseq(),
				       mds->get_osd_epoch_barrier());
      m->set_cap_peer(it.second.cap_id, it.second.issue_seq, it.second.mseq, from, 0);
      // 先发送客户端通知，再移除本地旧能力。
      mds->send_message_client_counted(m, it.first);

      in->remove_client_cap(it.first);
    }

    // 按剩余需求向权威申请文件能力并重评本地锁。
    mds->locker->request_inode_file_caps(in);
    mds->locker->try_eval(in, CEPH_CAP_LOCKS);
  }
}

// 应权威请求汇回副本能力，先检查当前归属是否仍允许发送。
void Migrator::handle_gather_caps(const cref_t<MGatherCaps> &m)
{
  CInode *in = mdcache->get_inode(m->ino);
  // 本端没有缓存该节点就没有可回传的能力。
  if (!in)
    return;

  dout(10) << *m << " from " << m->get_source()
           << " on " << *in << dendl;

  // 有能力且权威唯一、位于远端并未处于能力导出状态时才发送。
  if (in->is_any_caps() &&
      !in->is_auth() &&
      !in->is_ambiguous_auth() &&
      !in->state_test(CInode::STATE_EXPORTINGCAPS))
    export_caps(in);
}

// 单独交回能力时，由会话日志回调持有待合并的能力表。
class C_M_LoggedImportCaps : public MigratorLogContext {
  // 权威引用保证日志完成期间节点仍由本端负责。
  CInode *in;
  // 保存发送能力的副本排名，用于后续应答。
  mds_rank_t from;
public:
  // 记录待完成的会话及其状态序号。
  map<client_t,pair<Session*,uint64_t> > imported_session_map;
  // 保留解码出的原能力标识，以便应答时核对旧能力。
  map<CInode*, map<client_t,Capability::Export> > peer_exports;

  // 将节点和来源绑定到此次会话日志提交。
  C_M_LoggedImportCaps(Migrator *m, CInode *i, mds_rank_t f) : MigratorLogContext(m), in(i), from(f) {}
  // 日志完成后才合并副本能力并按需应答。
  void finish(int r) override {
    mig->logged_import_caps(in, from, imported_session_map, peer_exports);
  }  
};

// 权威端先记录为接管副本能力而打开的客户端会话。
void Migrator::handle_export_caps(const cref_t<MExportCaps> &ex)
{
  dout(10) << *ex << " from " << ex->get_source() << dendl;
  CInode *in = mdcache->get_inode(ex->ino);
  
  ceph_assert(in);
  ceph_assert(in->is_auth());

  // FIXME
  // 当前无法固定权威时直接返回，此处分支不发送确认。
  if (!in->can_auth_pin()) {
    return;
  }

  // 持有权威引用直到日志回调完成能力接管。
  in->auth_pin(this);

  // 复制消息中的实例及元数据供会话准备过程更新。
  map<client_t,entity_inst_t> client_map{ex->client_map};
  map<client_t,client_metadata_t> client_metadata_map{ex->client_metadata_map};

  // 由日志回调保存发送方和跨越异步提交所需的两张表。
  C_M_LoggedImportCaps *finish = new C_M_LoggedImportCaps(
      this, in, mds_rank_t(ex->get_source().num()));

  // 预备打开会话并取得要记录的会话表版本。
  version_t pv = mds->server->prepare_force_open_sessions(client_map, client_metadata_map,
							  finish->imported_session_map);
  // decode new caps
  auto blp = ex->cap_bl.cbegin();
  // 按副本格式解码，非空能力表还会固定节点本身。
  decode_import_inode_caps(in, false, blp, finish->peer_exports);
  ceph_assert(!finish->peer_exports.empty());   // thus, inode is pinned.

  // journal open client sessions
  // 将会话版本和客户端信息写入独立会话事件。
  ESessions *le = new ESessions(pv, std::move(client_map),
				std::move(client_metadata_map));
  // 提交并推动刷出，后续合并由日志回调继续。
  mds->mdlog->submit_entry(le, finish);
  mds->mdlog->flush();
}


// 会话日志完成后接管副本能力，并向需要协助的旧端回传结果。
void Migrator::logged_import_caps(CInode *in, 
				  mds_rank_t from,
				  map<client_t,pair<Session*,uint64_t> >& imported_session_map,
				  map<CInode*, map<client_t,Capability::Export> >& peer_exports)
{
  dout(10) << *in << dendl;
  // see export_go() vs export_go_synced()
  ceph_assert(in->is_auth());

  // force open client sessions and finish cap import
  // 完成强制打开的会话，为客户端能力建立关联。
  mds->server->finish_force_open_sessions(imported_session_map);

  // 找回本次节点对应的原始能力表。
  auto it = peer_exports.find(in);
  ceph_assert(it != peer_exports.end());

  // clients will release caps from the exporter when they receive the cap import message.
  map<client_t,Capability::Import> imported_caps;
  // 传入实际来源排名，立即合并并按副本释放方式通知客户端。
  finish_import_inode_caps(in, from, false, imported_session_map, it->second, imported_caps);
  // 能力需求已改变，重新评估节点上的能力锁。
  mds->locker->eval(in, CEPH_CAP_LOCKS, true);

  // 只有需要旧端发送迁出通知的客户端才产生应答。
  if (!imported_caps.empty()) {
    auto ack = make_message<MExportCapsAck>(in->ino());
    map<client_t,uint64_t> peer_caps_ids;
    // 从源端能力表提取旧编号，避免迟到应答误删后来重新发放的能力。
    for (auto &p : imported_caps )
      peer_caps_ids[p.first] = it->second.at(p.first).cap_id;

    // 按副本解码顺序写入新能力信息和旧编号。
    encode(imported_caps, ack->cap_bl);
    encode(peer_caps_ids, ack->cap_bl);
    // 将需要协助通知的结果发回原副本排名。
    mds->send_message_mds(ack, from);
  }

  // 即使无需发送应答也要解除跨日志持有的权威引用。
  in->auth_unpin(this);
}

// 迁移器由元数据缓存创建，借用所属排名和缓存。
Migrator::Migrator(MDSRank *m, MDCache *c) : mds(m), mdcache(c) {
  // 读取以字节计的导出目标大小，用于拆分和队列限流。
  max_export_size = g_conf().get_val<Option::size_t>("mds_max_export_size");
  inject_session_race = g_conf().get_val<bool>("mds_inject_migrator_session_race");
}

// 迁移器不负责销毁所属排名和缓存。
Migrator::~Migrator() noexcept = default;

// 配置变更后按变更项刷新迁移器保存的配置值。
void Migrator::handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map)
{
  // 新的大小目标用于后续估算与调度，已有记录保留原估算量。
  if (changed.count("mds_max_export_size"))
    max_export_size = g_conf().get_val<Option::size_t>("mds_max_export_size");
  if (changed.count("mds_inject_migrator_session_race")) {
    inject_session_race = g_conf().get_val<bool>("mds_inject_migrator_session_race");
    dout(0) << "mds_inject_migrator_session_race is " << inject_session_race << dendl;
  }
}
