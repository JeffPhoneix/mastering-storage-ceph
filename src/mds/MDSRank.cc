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

#include "MDSRank.h"
#include "osdc/Journaler.h"

#include <typeinfo>
#include <fstream>
#include <iterator>
#include <vector>
#include <cstdlib>
#include "common/Cond.h"
#include "common/DecayCounter.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/fair_mutex.h"
#include "common/JSONFormatterFile.h"
#include "common/likely.h"
#include "common/Timer.h"
#include "common/async/blocked_completion.h"
#include "common/cmdparse.h"
#include "log/Log.h"

#include "msg/Messenger.h"
#include "messages/MClientRequest.h"
#include "messages/MClientRequestForward.h"
#include "messages/MMDSLoadTargets.h"
#include "messages/MMDSMap.h"
#include "messages/MMDSTableRequest.h"
#include "messages/MMDSMetrics.h"
#include "msg/Messenger.h"

#include "mgr/MgrClient.h"

#include "Beacon.h"
#include "MDCache.h"
#include "MDLog.h"
#include "MDSDaemon.h"
#include "MDSMap.h"
#include "MetricAggregator.h"
#include "Server.h"
#include "SnapClient.h"
#include "SnapServer.h"
#include "MDBalancer.h"
#include "Migrator.h"
#include "Locker.h"
#include "InoTable.h"
#include "mon/MonClient.h"
#include "osdc/Objecter.h"
#include "common/HeartbeatMap.h"
#include "ScrubStack.h"
#include "events/ESubtreeMap.h"
#include "events/ELid.h"
#include "Mutation.h"

#include "QuiesceDbManager.h"
#include "QuiesceAgent.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << whoami << '.' << incarnation << ' '

using std::ostream;
using std::set;
using std::string;
using std::vector;
using TOPNSPC::common::cmd_getval;
using TOPNSPC::common::cmd_getval_or;

// 用同一个上下文串起日志分段、过期等待和日志头更新。
class C_Flush_Journal : public MDSInternalContext {
public:
  // 借用当前秩的缓存和日志，最终结果交给调用方提供的回调。
  C_Flush_Journal(MDCache *mdcache, MDLog *mdlog, MDSRank *mds,
                  std::ostream *ss, Context *on_finish)
    : MDSInternalContext(mds),
      mdcache(mdcache), mdlog(mdlog), ss(ss), on_finish(on_finish),
      whoami(mds->whoami), incarnation(mds->incarnation) {
  }

  // 持有主锁检查缓存和秩状态，早退也通过完成回调返回。
  void send() {
    ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

    dout(20) << __func__ << dendl;

    // 只读检查优先，即使尚未激活也要报告写入受限。
    if (mdcache->is_readonly()) {
      dout(5) << __func__ << ": read-only FS" << dendl;
      complete(-EROFS);
      return;
    }

    // 非活动秩直接返回成功，不创建新的日志段。
    if (!mds->is_active()) {
      dout(5) << __func__ << ": MDS not active, no-op" << dendl;
      complete(0);
      return;
    }

    // 只有可写的活动秩才实际推进日志边界。
    flush_mdlog();
  }

private:

  // 以子树权威分布为新段起点，给此前的段建立过期条件。
  void flush_mdlog() {
    dout(20) << __func__ << dendl;

    // I need to seal off the current segment, and then mark all
    // previous segments for expiry
    // 从当前缓存生成重放时可用的子树映射事件。
    auto* sle = mdcache->create_subtree_map();
    // 事件交给提交线程编码并释放，返回的序号标识新段，不能据此判断写入完成。
    seq = mdlog->submit_entry(sle);

    // 回调只捕获裸指针，刷新请求一直保留到某条收尾路径调用 complete。
    Context *ctx = new LambdaContext([this](int r) {
        handle_clear_mdlog(r);
      });

    // Flush initially so that all the segments older than our new one
    // will be elegible for expiry
    // 主动催写积压事件，避免只挂等待者却没有触发刷新。
    mdlog->flush();
    // 有待提交事件时把回调排在队尾，否则直接等 Journaler 刷新，两条路径都在主锁内回调。
    mdlog->wait_for_safe(new MDSInternalContextWrapper(mds, ctx));
  }

  // 在主锁下消费安全等待结果，失败时保留原错误码。
  void handle_clear_mdlog(int r) {
    ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
    dout(20) << __func__ << ": r=" << r << dendl;

    // 刷新失败就结束，不再尝试让旧段过期。
    if (r != 0) {
      *ss << "Error " << r << " (" << cpp_strerror(r) << ") while flushing journal";
      complete(r);
      return;
    }

    // 现在可以检查安全位置之前的旧段。
    trim_mdlog();
  }

  // 发起段过期和等待段过期是两个阶段。
  void trim_mdlog() {
    // Put all the old log segments into expiring or expired state
    dout(5) << __func__ << ": beginning segment expiry" << dendl;

    // 段表非空时 trim_to 以当前末段为界，只处理末段之前且结束偏移严格小于安全位置的段。
    int ret = mdlog->trim_to(seq);
    // 遇到仍有待提交事件的段就向外返回 -EAGAIN，不重试也不回滚此前发起的过期工作。
    if (ret != 0) {
      *ss << "Error " << ret << " (" << cpp_strerror(ret) << ") while trimming log";
      complete(ret);
      return;
    }

    // 发起成功后还要等各段依赖的元数据写回。
    expire_segments();
  }

  // 汇合当前正在过期的段，避免提前推进日志头。
  void expire_segments() {
    dout(20) << __func__ << dendl;

    // Attach contexts to wait for all expiring segments to expire
    MDSGatherBuilder expiry_gather(g_ceph_context);

    // 以日志维护的过期中集合为准，已完成的段无需再挂等待者。
    const auto &expiring_segments = mdlog->get_expiring_segments();
    for (auto p : expiring_segments) {
      // 每段分配一个子回调，最后一个完成才放行后续清理。
      p->wait_for_expiry(expiry_gather.new_sub());
    }
    dout(5) << __func__ << ": waiting for " << expiry_gather.num_subs_created()
            << " segments to expire" << dendl;

    // 没有在途段时直接沿当前持锁路径继续。
    if (!expiry_gather.has_subs()) {
      trim_expired_segments();
      return;
    }

    /* Because this context may be finished with the MDLog::submit_mutex held,
     * complete it in the MDS finisher thread.
     */
    // 转交完成线程，避免在日志提交锁内再次进入日志裁剪。
    Context *ctx = new C_OnFinisher(new LambdaContext([this,mds=mds](int r) {
        ceph_assert(r == 0); // MDLog is not allowed to raise errors via
                             // wait_for_expiry
        // 换线程后重新取得主锁再访问日志和秩状态。
        std::lock_guard locker(mds->mds_lock);
        trim_expired_segments();
      }), mds->finisher);
    // 先安装汇合回调再激活，覆盖子任务已经完成的情况。
    expiry_gather.set_finisher(new MDSInternalContextWrapper(mds, ctx));
    expiry_gather.activate();
  }

  // 清理可连续回收的过期段，并把最终完成交给日志头更新路径。
  void trim_expired_segments() {
    ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
    dout(5) << __func__ << ": expiry complete, expire_pos/trim_pos is now "
            << std::hex << mdlog->get_journaler()->get_expire_pos() << "/"
            << mdlog->get_journaler()->get_trimmed_pos() << dendl;

    // Now everyone I'm interested in is expired
    // 先接好收尾回调，日志层可能在本次调用内就完成并释放刷新请求。
    auto* ctx = new MDSInternalContextWrapper(mds, new LambdaContext([this](int r) {
      handle_write_head(r);
    }));
    // 按主段边界回收连续过期段，只有过期位置超过上次发起写入的值才另挂日志头提交等待者。
    mdlog->trim_expired_segments(ctx);
  }

  // 只转述传到此处的结果，底层写头失败由 Journaler 走写错误路径。
  void handle_write_head(int r) {
    if (r != 0) {
      *ss << "Error " << r << " (" << cpp_strerror(r) << ") while writing header";
    } else {
      dout(5) << __func__ << ": write_head complete, all done!" << dendl;
    }

    // 无论成功失败，都从这里进入统一收尾。
    complete(r);
  }

  // 将早退或最后一个异步步骤的结果原样传给外层。
  void finish(int r) override {
    /* We don't need the mds_lock but MDLog::write_head takes an MDSContext so
     * we are expected to have it.
     */
    ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
    dout(20) << __func__ << ": r=" << r << dendl;

    dout(5) << __func__ << ": trimming is complete; wait for journal head write. Journal expire_pos/trim_pos is now "
            << std::hex << mdlog->get_journaler()->get_expire_pos() << "/"
            << mdlog->get_journaler()->get_trimmed_pos() << dendl;
    on_finish->complete(r);
  }

  // 读取只读标志并生成子树事件的缓存。
  MDCache *mdcache;
  // 负责提交、维护安全位置及跟踪段过期的日志。
  MDLog *mdlog;
  // 记录开始新段的事件序号，零是提交前的初值。
  SegmentBoundary::seq_t seq = 0;
  // 调用方持有的错误说明流，需覆盖异步等待期。
  std::ostream *ss;
  // 接收整次刷新结果的一次性回调。
  Context *on_finish;

  // so as to use dout
  mds_rank_t whoami;
  int incarnation;
};

// 回收客户端能力后刷新日志，再尝试释放剩余目录项。
class C_Drop_Cache : public MDSInternalContext {
public:
  // 从创建请求起按单调时钟累计召回耗时。
  C_Drop_Cache(Server *server, MDCache *mdcache, MDLog *mdlog,
               MDSRank *mds, uint64_t recall_timeout,
               Formatter *f, Context *on_finish)
    : MDSInternalContext(mds),
      server(server), mdcache(mdcache), mdlog(mdlog),
      recall_timeout(recall_timeout), recall_start(mono_clock::now()),
      f(f), on_finish(on_finish),
      whoami(mds->whoami), incarnation(mds->incarnation) {
  }

  // 在秩锁保护下开始第一轮召回。
  void send() {
    // not really a hard requirement here, but lets ensure this in
    // case we change the logic here.
    ceph_assert(ceph_mutex_is_locked(mds->mds_lock));

    dout(20) << __func__ << dendl;
    f->open_object_section("result");
    recall_client_state();
  }

private:
  // context which completes itself (with -ETIMEDOUT) after a specified
  // timeout or when explicitly completed, whichever comes first. Note
  // that the context does not detroy itself after completion -- it
  // needs to be explicitly freed.
  // 让定时器与汇合通知竞争同一个后续动作。
  class C_ContextTimeout : public MDSInternalContext {
  public:
    // 保存以秒计的等待上限和可被取走一次的回调。
    C_ContextTimeout(MDSRank *mds, uint64_t timeout, Context *on_finish)
      : MDSInternalContext(mds),
        timeout(timeout),
        on_finish(on_finish) {
    }
    // 销毁前要求定时器引用已清空。
    ~C_ContextTimeout() {
      ceph_assert(timer_task == nullptr);
    }

    // 零秒表示不安排超时事件。
    void start_timer() {
      if (!timeout) {
        return;
      }

      // 定时器先清除自身指针，避免完成时取消正在执行的事件。
      timer_task = new LambdaContext([this](int) {
          timer_task = nullptr;
          complete(-ETIMEDOUT);
        });
      mds->timer.add_event_after(timeout, timer_task);
    }

    // 在私锁内取走回调，解锁后才允许回调重入。
    void finish(int r) override {
      Context *ctx = nullptr;
      {
        std::lock_guard locker(lock);
        std::swap(on_finish, ctx);
      }
      // 迟到的一方取得空指针，不会再次推进召回。
      if (ctx != nullptr) {
        ctx->complete(r);
      }
    }
    // 外部先完成时取消定时事件，此重载并不自行销毁上下文。
    void complete(int r) override {
      if (timer_task != nullptr) {
        mds->timer.cancel_event(timer_task);
      }

      finish(r);
    }

    // 本次等待的整秒数，与整个召回阶段的预算分开。
    uint64_t timeout;
    // 只串行化后续回调的取走操作。
    ceph::mutex lock = ceph::make_mutex("mds::context::timeout");
    // 被第一位完成者取走后保持为空。
    Context *on_finish = nullptr;
    // 保存定时事件供提前完成路径取消。
    Context *timer_task = nullptr;
  };

  // 请求尽量多地裁剪，并跨轮累计实际移除的目录项。
  auto do_trim() {
    auto [throttled, count] = mdcache->trim(UINT64_MAX);
    dout(10) << __func__
             << (throttled ? " (throttled)" : "")
             << " trimmed " << count << " caps" << dendl;
    dentries_trimmed += count;
    return std::make_pair(throttled, count);
  }

  // 根据本轮进展和剩余时间选择重试、等待或结束召回。
  void recall_client_state() {
    dout(20) << __func__ << dendl;
    auto now = mono_clock::now();
    // 每轮都从同一起点计算秒数，避免重试重置预算。
    auto duration = std::chrono::duration<double>(now-recall_start).count();

    MDSGatherBuilder gather(g_ceph_context);
    // 以稳定召回和裁剪标志请求客户端释放能力。
    auto flags = Server::RecallFlags::STEADY|Server::RecallFlags::TRIM;
    // 汇合的是会话刷新通知，客户端可能仍持有本轮要求归还的能力。
    auto [throttled, count] = server->recall_client_state(&gather, flags);
    dout(10) << __func__
             << (throttled ? " (throttled)" : "")
             << " recalled " << count << " caps" << dendl;

    // 累加发起召回的数量，不代表客户端均已归还。
    caps_recalled += count;
    // 仍受限或有进展且预算未耗尽时，继续下一轮。
    if ((throttled || count > 0) && (recall_timeout == 0 || duration < recall_timeout)) {
      // 一秒定时器和本轮汇合任一先到即可重试，忽略这一轮的结果码。
      C_ContextTimeout *ctx = new C_ContextTimeout(
        mds, 1, new LambdaContext([this](int r) {
          recall_client_state();
      }));
      ctx->start_timer();
      // 未登记会话刷新时激活空汇合点不会触发回调，只能等一秒定时器重试。
      gather.set_finisher(new MDSInternalContextWrapper(mds, ctx));
      gather.activate();
      mdlog->flush(); /* use down-time to incrementally flush log */
      // 在两轮之间先释放已可回收的目录项。
      do_trim(); /* use down-time to incrementally trim cache */
    } else {
      // 没有待等操作就立即结束召回。
      if (!gather.has_subs()) {
        return handle_recall_client_state(0);
      } else if (recall_timeout > 0 && duration > recall_timeout) {
        // 超出非零预算后让剩余通知自行收尾，向本阶段报告超时。
        gather.set_finisher(new C_MDSInternalNoop);
        gather.activate();
        return handle_recall_client_state(-ETIMEDOUT);
      } else {
        // 剩余秒数转为整数，不足一秒会截为零并停用定时器。
        uint64_t remaining = (recall_timeout == 0 ? 0 : recall_timeout-duration);
        C_ContextTimeout *ctx = new C_ContextTimeout(
          mds, remaining, new LambdaContext([this](int r) {
              handle_recall_client_state(r);
            }));

        // 最后一轮将等待结果直接传给召回收尾函数。
        ctx->start_timer();
        gather.set_finisher(new MDSInternalContextWrapper(mds, ctx));
        gather.activate();
      }
    }
  }

  // 召回超时只记录阶段结果，仍继续刷新日志。
  void handle_recall_client_state(int r) {
    dout(20) << __func__ << ": r=" << r << dendl;

    // client recall section
    f->open_object_section("client_recall");
    f->dump_int("return_code", r);
    f->dump_string("message", cpp_strerror(r));
    f->dump_int("recalled", caps_recalled);
    f->close_section();

    // we can still continue after recall timeout
    flush_journal();
  }

  // 复用独立刷新流程，并把完成结果接回缓存回收请求。
  void flush_journal() {
    dout(20) << __func__ << dendl;

    Context *ctx = new LambdaContext([this](int r) {
        handle_flush_journal(r);
      });

    // 错误流保存在外层对象中，跨越日志异步回调。
    C_Flush_Journal *flush_journal = new C_Flush_Journal(mdcache, mdlog, mds, &ss, ctx);
    flush_journal->send();
  }

  // 刷新错误会终止整个请求，成功才进入最终裁剪。
  void handle_flush_journal(int r) {
    dout(20) << __func__ << ": r=" << r << dendl;

    // 保留日志阶段的错误码，跳过后续缓存操作。
    if (r != 0) {
      // 用刷新错误说明替换已写出的阶段结果。
      cmd_err(f, ss.str());
      complete(r);
      return;
    }

    // journal flush section
    f->open_object_section("flush_journal");
    f->dump_int("return_code", r);
    f->dump_string("message", ss.str());
    f->close_section();

    trim_cache();
  }

  // 仅当裁剪受限且本轮有进展时才延迟一秒再试。
  void trim_cache() {
    dout(20) << __func__ << dendl;

    auto [throttled, count] = do_trim();
    if (throttled && count > 0) {
      auto timer = new LambdaContext([this](int) {
        trim_cache();
      });
      mds->timer.add_event_after(1.0, timer);
    } else {
      // 无进展也结束，避免反复尝试释放仍被引用的目录项。
      cache_status();
    }
  }

  // 记录剩余缓存后完成请求，成功并不保证缓存为空。
  void cache_status() {
    dout(20) << __func__ << dendl;

    f->open_object_section("trim_cache");
    f->dump_int("trimmed", dentries_trimmed);
    f->close_section();

    // cache status section
    mdcache->cache_status(f);

    complete(0);
  }

  // 以整个请求的耗时和最终结果通知发起者。
  void finish(int r) override {
    dout(20) << __func__ << ": r=" << r << dendl;

    auto d = std::chrono::duration<double>(mono_clock::now()-recall_start);
    f->dump_float("duration", d.count());

    f->close_section();
    on_finish->complete(r);
  }

  // 负责向客户端发起能力召回。
  Server *server;
  // 各轮共用同一元数据缓存。
  MDCache *mdcache;
  // 召回间隙和最终刷新使用同一日志。
  MDLog *mdlog;
  // 召回总预算以秒计，零表示不限时。
  uint64_t recall_timeout;
  // 单调时间起点用于跨轮核算预算。
  mono_time recall_start;
  // 各阶段共用调用方的输出对象。
  Formatter *f;
  // 接收整个回收流程的最终结果。
  Context *on_finish;

  int retval = 0;
  // 跨日志回调保留错误详情。
  std::stringstream ss;
  // 累计各轮请求召回的能力数量。
  uint64_t caps_recalled = 0;
  // 累计增量和最终裁剪移除的目录项数量。
  uint64_t dentries_trimmed = 0;

  // so as to use dout
  mds_rank_t whoami;
  int incarnation;

  void cmd_err(Formatter *f, std::string_view err) {
    f->reset();
    f->open_object_section("result");
    f->dump_string("error", err);
    f->close_section();
  }
};

// 将守护进程共享的通信和锁设施接到本秩独立的元数据子系统。
MDSRank::MDSRank(
    mds_rank_t whoami_,
    ceph::fair_mutex &mds_lock_,
    LogChannelRef &clog_,
    CommonSafeTimer<ceph::fair_mutex> &timer_,
    Beacon &beacon_,
    std::unique_ptr<MDSMap>& mdsmap_,
    Messenger *msgr,
    MonClient *monc_,
    MgrClient *mgrc,
    Context *respawn_hook_,
    Context *suicide_hook_,
    boost::asio::io_context& ioc) :
    cct(msgr->cct), mds_lock(mds_lock_), clog(clog_),
    timer(timer_), mdsmap(mdsmap_),
    // 对象请求复用守护进程的消息通道和异步执行环境。
    objecter(new Objecter(g_ceph_context, msgr, monc_, ioc)),
    damage_table(whoami_), sessionmap(this),
    op_tracker(g_ceph_context, g_conf()->mds_enable_op_tracker,
               g_conf()->osd_num_op_tracker_shard),
    phase_tracker(msgr->cct, mds_lock_),
    progress_thread(this), whoami(whoami_),
    // 清理队列按秩和元数据池定位持久状态。
    purge_queue(g_ceph_context, whoami_,
      mdsmap_->get_metadata_pool(), objecter,
      new LambdaContext([this](int r) {
	  // 队列异步报错时先取得主锁，再执行秩级写错误策略。
	  std::lock_guard l(mds_lock);
	  handle_write_error(r);
	}
      )
    ),
    metrics_handler(cct, this),
    beacon(beacon_),
    messenger(msgr), monc(monc_), mgrc(mgrc),
    respawn_hook(respawn_hook_),
    suicide_hook(suicide_hook_),
    inject_journal_corrupt_dentry_first(g_conf().get_val<double>("mds_inject_journal_corrupt_dentry_first")),
    starttime(mono_clock::now()),
    ioc(ioc)
{
  hb = g_ceph_context->get_heartbeat_map()->add_worker("MDSRank", pthread_self());

  // The metadata pool won't change in the whole life time
  // of the fs, with this we can get rid of the mds_lock
  // in many places too.
  // 缓存文件系统生命周期内固定的元数据池编号。
  metadata_pool = mdsmap->get_metadata_pool();

  // 用当前映射初始化后台清理的并发上限。
  purge_queue.update_op_limit(*mdsmap);

  // 取消对象客户端对池满的常规限制，池迁移仍须遵守源端路由。
  objecter->unset_honor_pool_full();
  // Clients must direct ops to the source of a pool migration
  objecter->set_honor_pool_migration();

  // 为需要脱离原调用栈的完成动作分配专用线程。
  finisher = new Finisher(cct, "MDSRank", "mds-rank-fin");

  // 缓存持有迁移器，并向清理队列移交待删除对象。
  mdcache = new MDCache(this, purge_queue);
  // 每个秩独立记录元数据变更并据此恢复。
  mdlog = new MDLog(this);
  // 均衡器根据负载决定何时发起子树迁移。
  balancer = new MDBalancer(this, messenger, monc);

  scrubstack = new ScrubStack(mdcache, clog, finisher);

  // 本秩的 inode 编号分配状态随日志一同恢复。
  inotable = new InoTable(this);
  // 每个秩都构造快照表两端，服务端职责由映射指定。
  snapserver = new SnapServer(this, monc);
  snapclient = new SnapClient(this);

  // 请求处理和锁管理共享同一秩的会话与缓存。
  server = new Server(this, &metrics_handler);
  locker = new Locker(this, mdcache);

  // 先建立静默数据库管理器，成员关系随后由映射驱动更新。
  quiesce_db_manager.reset(new QuiesceDbManager());

  // 分开保存长循环的重置间隔和心跳宽限秒数。
  _heartbeat_reset_grace = g_conf().get_val<uint64_t>("mds_heartbeat_reset_grace");
  heartbeat_grace = g_conf().get_val<double>("mds_heartbeat_grace");
  // 建立请求调度器，激活时再按配置尝试启用服务质量控制。
  mds_dmclock_scheduler = new MDSDmclockScheduler(this);

  op_tracker.set_complaint_and_threshold(cct->_conf->mds_op_complaint_time,
                                         cct->_conf->mds_op_log_threshold);
  op_tracker.set_history_size_and_duration(cct->_conf->mds_op_history_size,
                                           cct->_conf->mds_op_history_duration);
  op_tracker.set_history_slow_op_size_and_threshold(cct->_conf->mds_op_history_slow_op_size,
                                                    cct->_conf->mds_op_history_slow_op_threshold);

  phase_tracker.set_enabled(cct->_conf.get_val<bool>("mds_enable_phase_tracker"));

  schedule_update_timer_task();
}

// 释放秩拥有的对象，共享的守护进程设施由外层管理。
MDSRank::~MDSRank()
{
  // 正常关闭已移除心跳时不重复注销。
  if (hb) {
    g_ceph_context->get_heartbeat_map()->remove_worker(hb);
    hb = nullptr;
  }

  // 先释放引用缓存的巡检栈，再销毁缓存与日志。
  if (scrubstack) { delete scrubstack; scrubstack = NULL; }
  if (mdcache) { delete mdcache; mdcache = NULL; }
  if (mdlog) { delete mdlog; mdlog = NULL; }
  if (balancer) { delete balancer; balancer = NULL; }
  // 分配表与快照表两端均由本秩创建并释放。
  if (inotable) { delete inotable; inotable = NULL; }
  if (snapserver) { delete snapserver; snapserver = NULL; }
  if (snapclient) { delete snapclient; snapclient = NULL; }

  // 销毁请求处理、锁管理和调度对象。
  if (server) { delete server; server = 0; }
  if (locker) { delete locker; locker = 0; }
  if (mds_dmclock_scheduler) { delete mds_dmclock_scheduler; mds_dmclock_scheduler = 0; }

  if (logger) {
    g_ceph_context->get_perfcounters_collection()->remove(logger);
    delete logger;
    logger = 0;
  }
  if (mlogger) {
    g_ceph_context->get_perfcounters_collection()->remove(mlogger);
    delete mlogger;
    mlogger = 0;
  }

  // 工作线程的停止由关闭路径负责，此处释放其对象。
  delete finisher;
  finisher = NULL;

  // 只回收尚未被完成路径消费的守护进程钩子。
  delete suicide_hook;
  suicide_hook = NULL;

  delete respawn_hook;
  respawn_hook = NULL;

  // 最后释放供元数据子系统使用的对象客户端。
  delete objecter;
  objecter = nullptr;
}

// 接通对象消息分发后再启动依赖它的后台处理。
void MDSRankDispatcher::init()
{
  // 先初始化对象客户端，再把它放到消息分发链尾部。
  objecter->init();
  messenger->add_dispatcher_tail(objecter); // the default priority

  // 分发入口就绪后启动对象请求处理。
  objecter->start();

  update_log_config();
  create_logger();

  // Expose the OSDMap (already populated during MDS::init) to anyone
  // who is interested in it.
  // 主动处理已有映射，避免必须等下一版才看到存储状态。
  handle_osd_map();

  // 即使没有新消息到达，也能推进已经就绪的回调。
  progress_thread.create("mds-rank-progr");

  // 初始化后台清理资源，持久队列的打开留给启动阶段。
  purge_queue.init();

  // 开始接收需要切换线程执行的完成动作。
  finisher->start();
}

// 将本地衰减计数换算为应向监视器发布的完整迁移目标集。
void MDSRank::update_targets()
{
  // get MonMap's idea of my export_targets
  // 对照本秩在当前映射中已经公布的目标。
  const set<mds_rank_t>& map_targets = mdsmap->get_mds_info(get_nodeid()).export_targets;

  dout(20) << "updating export targets, currently " << map_targets.size() << " ranks are targets" << dendl;

  bool send = false;
  set<mds_rank_t> new_map_targets;

  auto it = export_targets.begin();
  // 逐个检查本地候选，删除时在当前分支推进迭代器。
  while (it != export_targets.end()) {
    mds_rank_t rank = it->first;
    auto &counter = it->second;
    dout(20) << "export target mds." << rank << " is " << counter << dendl;

    // 按衰减后的值判断目标是否还值得保留。
    double val = counter.get();
    // 等于阈值也淘汰，下一次命中可重新建立计数。
    if (val <= 0.01) {
      dout(15) << "export target mds." << rank << " is no longer an export target" << dendl;
      // 先取得下一项再删除当前项，跳过本轮集合插入。
      export_targets.erase(it++);
      send = true;
      continue;
    }
    // 映射缺少任一有效目标都要重报，即使新旧集合等大。
    if (!map_targets.count(rank)) {
      dout(15) << "export target mds." << rank << " not in map's export_targets" << dendl;
      send = true;
    }
    // 收集全部仍有效的目标，包含已经公布的秩。
    new_map_targets.insert(rank);
    it++;
  }
  // 仅有旧目标消失时也要上报，空集可清除最后一个目标。
  if (new_map_targets.size() < map_targets.size()) {
    dout(15) << "export target map holds stale targets, sending update" << dendl;
    send = true;
  }

  // 没有变动就省去本轮监视器消息。
  if (send) {
    dout(15) << "updating export_targets, now " << new_map_targets.size() << " ranks are targets" << dendl;
    // 用进程全局标识标明上报者，目标本身仍按秩编号。
    auto m = make_message<MMDSLoadTargets>(mds_gid_t(monc->get_global_id()), new_map_targets);
    // 移交消息后仍需等待新映射，发送本身不改变子树权威。
    monc->send_mon_message(m.detach());
  }
}

// 迁移尝试和实际导出量都能延长目标在本地集合中的保留时间。
void MDSRank::hit_export_target(mds_rank_t rank, double amount)
{
  double rate = g_conf().get_val<double>("mds_bal_target_decay");
  // 负数请求默认增量，用于尚无实际导出数量的阶段。
  if (amount < 0.0) {
    amount = 100.0/rate; /* a good default for "i am trying to keep this export_target active" */
  }
  // 首次命中才按当前衰减参数建项，已有目标继续累计。
  auto em = export_targets.emplace(std::piecewise_construct, std::forward_as_tuple(rank), std::forward_as_tuple(DecayRate(rate)));
  auto &counter = em.first->second;
  // 此处只更新本地热度，周期任务再对照映射上报。
  counter.hit(amount);
  if (em.second) {
    dout(15) << "hit export target (new) is " << counter << dendl;
  } else {
    dout(15) << "hit export target is " << counter << dendl;
  }
}

// 让命令文本和监视器输出存活到异步应答到达。
class C_MDS_MonCommand : public MDSInternalContext {
  // 保存独立副本，发送后不再依赖原命令向量。
  std::string cmd;
public:
  // 供监视器客户端异步填入应答说明。
  std::string outs;
  // 复制命令文本并绑定回调所属的秩。
  C_MDS_MonCommand(MDSRank *m, std::string_view c)
    : MDSInternalContext(m), cmd(c) {}
  // 回到所属秩处理命令结果。
  void finish(int r) override {
    mds->_mon_command_finish(r, cmd, outs);
  }
};

// 这里只记录应答，能力开关仍从后续映射读取。
void MDSRank::_mon_command_finish(int r, std::string_view cmd, std::string_view outs)
{
  if (r < 0) {
    dout(0) << __func__ << ": mon command " << cmd << " failed with errno " << r
	    << " (" << outs << ")" << dendl;
  } else {
    dout(1) << __func__ << ": mon command " << cmd << " succeed" << dendl;
  }
}

// 请监视器为当前文件系统开启多活动秩快照支持。
void MDSRank::set_mdsmap_multimds_snaps_allowed()
{
  // 静态标志跨调用保留，即使命令失败也不会在下次巡检重发。
  static bool already_sent = false;
  if (already_sent)
    return;

  // 将文件系统名和兼容性确认一起交给监视器。
  CachedStackStringStream css;
  *css << "{\"prefix\":\"fs set\", \"fs_name\":\"" <<  mdsmap->get_fs_name() << "\", ";
  *css << "\"var\":\"allow_multimds_snaps\", \"val\":\"true\", ";
  *css << "\"confirm\":\"--yes-i-am-really-a-mds\"}";
  std::vector<std::string> cmd = {css->str()};

  dout(0) << __func__ << ": sending mon command: " << cmd[0] << dendl;

  // 在移交命令向量前复制命令，输出缓冲区归完成上下文持有。
  C_MDS_MonCommand *fin = new C_MDS_MonCommand(this, cmd[0]);
  monc->start_mon_command(std::move(cmd), {}, nullptr, &fin->outs, new C_IO_Wrapper(this, fin));

  // 标记的是已经发出请求，并未等待监视器确认。
  already_sent = true;
}

// 按映射阶段推进维护任务和有序停机。
void MDSRankDispatcher::tick()
{
  MDSPhaseTracker::Timer phase_timer(&phase_tracker, l_mdsp_tick);

  // 先刷新主锁持有者的心跳，再决定是否跳过维护。
  heartbeat_reset();

  /* mds_lock accounting is cumulative in the mutex itself; fold it into the
   * perf counters here rather than on every acquisition. */
  phase_tracker.update_lock_stats();

  // 监视器应答滞后时暂停本轮维护，避免按过期视图推进迁移。
  if (beacon.is_laggy()) {
    dout(1) << "skipping upkeep work because connection to Monitors appears laggy" << dendl;
    return;
  }

  check_ops_in_flight();

  // Wake up thread in case we use to be laggy and have waiting_for_nolaggy
  // messages to progress.
  // 恢复联通后唤醒可能因滞后而积压的消息。
  progress_thread.signal();

  // make sure mds log flushes, trims periodically
  // 周期催写日志，不在此等待安全位置。
  mdlog->flush();

  // update average session uptime
  // 更新会话年龄统计供后续会话管理使用。
  sessionmap.update_average_session_age();

  // ...
  // 客户端重放起就要维护会话，停机期间仍需回收能力。
  if (is_clientreplay() || is_active() || is_stopping()) {
    MDSPhaseTracker::Timer locker_timer(&phase_tracker, l_mdsp_locker_tick);
    // 清空上一轮收集的滞后客户端集合，供本轮会话检查重新判断。
    server->clear_laggy_clients();
    // 检查空闲会话并推进超时处理。
    server->find_idle_sessions();
    // 对长期不响应能力撤回的客户端执行驱逐策略。
    server->evict_cap_revoke_non_responders();
    // 推进锁和能力维护，释放等待中的操作。
    locker->tick();
  }

  // log
  if (logger) {
    logger->set(l_mds_subtrees, mdcache->num_subtrees());
    mdcache->log_stat();
  }

  // 重连窗口由服务端单独检查超时。
  if (is_reconnect())
    server->reconnect_tick();

  // 仅在活动阶段启动均衡和冻结超时检查。
  if (is_active()) {
    {
      MDSPhaseTracker::Timer balancer_timer(&phase_tracker, l_mdsp_balancer_tick);
      // 让均衡器按当前负载评估子树分配。
      balancer->tick();
    }
    // 目录分片与子树导出各自跟踪冻结，分别检查停滞。
    mdcache->find_stale_fragment_freeze();
    // 发现或冻结阶段的权威固定数停滞超时后，还须有远端等待者或父目录正在冻结才尝试取消。
    mdcache->migrator->find_stale_export_freeze();

    // 只有映射指定的表服务秩能推进快照清理和兼容性升级。
    if (mdsmap->get_tableserver() == whoami) {
      // 非强制检查可在快照表版本未变时跳过，避免每轮都扫描待删除快照。
      snapserver->check_osd_map(false);
      // Filesystem was created by pre-mimic mds. Allow multi-active mds after
      // all old snapshots are deleted.
      // 开关未启用且快照表为空或最早快照已达到新版边界时才申请。
      if (!mdsmap->allows_multimds_snaps() &&
	  snapserver->can_allow_multimds_snaps()) {
	set_mdsmap_multimds_snaps_allowed();
      }
    }

    if (whoami == 0) {
      scrubstack->advance_scrub_status();
      scrubstack->purge_old_scrub_counters();
    }
  }

  // 停机移交子树也需要持续公布导出目标。
  if (is_active() || is_stopping()) {
    update_targets();
  }

  // shut down?
  // 先等缓存移交完成，再检查后台删除是否排空。
  if (is_stopping()) {
    if (mdcache->shutdown_pass()) {
      uint64_t pq_progress = 0 ;
      uint64_t pq_total = 0;
      size_t pq_in_flight = 0;
      // 队列仍有工作时留在停止中，下一轮重新检查。
      if (!purge_queue.drain(&pq_progress, &pq_total, &pq_in_flight)) {
        dout(5) << "shutdown_pass=true, but still waiting for purge queue"
                << dendl;
        // This takes unbounded time, so we must indicate progress
        // to the administrator: we do it in a slightly imperfect way
        // by sending periodic (tick frequency) clog messages while
        // in this state.
        clog->info() << "MDS rank " << whoami << " waiting for purge queue ("
          << std::dec << pq_progress << "/" << pq_total << " " << pq_in_flight
          << " files purging" << ")";
      } else {
        dout(5) << "shutdown_pass=true, finished w/ shutdown, moving to "
                   "down:stopped" << dendl;
        // 两项条件都满足后才向监视器请求停止完成。
        stopping_done();
      }
    }
    else {
      dout(5) << "shutdown_pass=false" << dendl;
    }
  }

  // Expose ourselves to Beacon to update health indicators
  // 让下一次信标携带本轮更新后的健康状态。
  beacon.notify_health(this);
}

// 关闭进程内的秩服务，区别于映射中的有序停止阶段。
void MDSRankDispatcher::shutdown()
{
  // It should never be possible for shutdown to get called twice, because
  // anyone picking up mds_lock checks if stopping is true and drops
  // out if it is.
  // 持锁发布退出标志，使随后取得主锁的工作线程能够退出。
  ceph_assert(stopping == false);
  stopping = true;

  dout(1) << __func__ << ": shutting down rank " << whoami << dendl;

  // 先撤销配置观察，避免关闭过程中再动态调整子系统。
  g_conf().remove_observer(this);

  // 停止共享定时器，阻止新的定时维护进入。
  timer.shutdown();

  // MDLog has to shut down before the finisher, because some of its
  // threads block on IOs that require finisher to complete.
  // 日志线程仍可能等待完成线程处理对象回调，必须先停日志。
  mdlog->shutdown();

  // shut down cache
  // 先停缓存，再停接收缓存清理工作的队列。
  mdcache->shutdown();

  purge_queue.shutdown();

  // shutdown metrics handler/updater -- this is ok even if it was not
  // inited.
  metrics_handler.shutdown();

  // shutdown metric aggergator
  if (metric_aggregator != nullptr) {
    metric_aggregator->shutdown();
  }

  // 释放主锁让已经运行的完成回调有机会退出。
  mds_lock.unlock();
  // 停止完成线程并不承诺排空积压回调。
  finisher->stop(); // no flushing
  // 重新持锁后继续拆除对象和监视器通信。
  mds_lock.lock();

  // 未初始化的对象客户端无需关闭。
  if (objecter->initialized)
    objecter->shutdown();

  monc->shutdown();

  op_tracker.on_shutdown();

  // 唤醒推进线程，使它观察先前写入的退出标志。
  progress_thread.shutdown();

  // release mds_lock for finisher/messenger threads (e.g.
  // MDSDaemon::ms_handle_reset called from Messenger).
  // 消息线程的连接重置路径也会取主锁，等待前必须让锁。
  mds_lock.unlock();

  // shut down messenger
  messenger->shutdown();

  // the quiesce db membership is
  // managed by the mds map update, no need to address that here
  // 代理可能尚未建立，已建立时撤销本地跟踪的静默根。
  if (quiesce_agent) {
    // reset any tracked roots
    quiesce_agent->shutdown();
  }

  // 恢复调用方要求的持锁状态再清理心跳。
  mds_lock.lock();

  // Workaround unclean shutdown: HeartbeatMap will assert if
  // worker is not removed (as we do in ~MDS), but ~MDS is not
  // always called after suicide.
  // 进程退出可能绕过析构，因此在关闭路径也注销工作者。
  if (hb) {
    g_ceph_context->get_heartbeat_map()->remove_worker(hb);
    hb = NULL;
  }
}

/**
 * Helper for simple callbacks that call a void fn with no args.
 */
// 把无参状态转换函数接成内部完成回调。
class C_MDS_VoidFn : public MDSInternalContext
{
  // 限定目标为本秩上无返回值的无参成员函数。
  typedef void (MDSRank::*fn_ptr)();
  protected:
   // 保存下一步要执行的状态动作。
   fn_ptr fn;
  public:
  // 构造时同时校验目标秩和成员函数指针。
  C_MDS_VoidFn(MDSRank *mds_, fn_ptr fn_)
    : MDSInternalContext(mds_), fn(fn_)
  {
    ceph_assert(mds_);
    ceph_assert(fn_);
  }

  // 不传递结果码，调用点须自行决定是否适合这种完成方式。
  void finish(int r) override
  {
    (mds->*fn)();
  }
};

// 表请求按编号选择客户端，旧锚点表没有实例，未知编号直接中止。
MDSTableClient *MDSRank::get_table_client(int t)
{
  switch (t) {
  case TABLE_ANCHOR: return NULL;
  case TABLE_SNAP: return snapclient;
  default: ceph_abort();
  }
}

// 服务端同样只提供快照表，实际服务角色由映射决定。
MDSTableServer *MDSRank::get_table_server(int t)
{
  switch (t) {
  case TABLE_ANCHOR: return NULL;
  case TABLE_SNAP: return snapserver;
  default: ceph_abort();
  }
}

// 信标记录期望状态，可能领先于监视器已确认的状态。
MDSMap::DaemonState MDSRank::get_want_state() const
{
  return beacon.get_want_state();
}

// 从监视器会话获取本进程身份，同一秩重启后身份可能变化。
uint64_t MDSRank::get_global_id() const {
  return monc->get_global_id();
}

// 把退出交给守护进程，若返回则清除已消费的钩子。
void MDSRank::suicide()
{
  if (suicide_hook) {
    suicide_hook->complete(0);
    suicide_hook = NULL;
  }
}

// 触发守护进程重启，避免再次使用已经完成的上下文。
void MDSRank::respawn()
{
  if (respawn_hook) {
    respawn_hook->complete(0);
    respawn_hook = NULL;
  }
}

// 异常中止前先要求监视器客户端刷新集群日志。
void MDSRank::abort(std::string_view msg)
{
  monc->flush_log();
  ceph_abort(msg);
}

// 无法恢复秩级持久状态时上报损坏并放弃本次接管。
void MDSRank::damaged()
{
  // 报告必须对应已分配的秩，主锁保护映射与信标更新。
  ceph_assert(whoami != MDS_RANK_NONE);
  ceph_assert(ceph_mutex_is_locked_by_me(mds_lock));

  // 在发送最后一次信标前写入损坏状态和最新健康信息。
  beacon.set_want_state(*mdsmap, MDSMap::STATE_DAMAGED);
  monc->flush_log();  // Flush any clog error from before we were called
  beacon.notify_health(this);  // Include latest status in our swan song
  // 只等待配置的超时时间，未获确认也继续重启。
  beacon.send_and_wait(g_conf()->mds_mon_shutdown_timeout);

  // It's okay if we timed out and the mon didn't get our beacon, because
  // another daemon (or ourselves after respawn) will eventually take the
  // rank and report DAMAGED again when it hits same problem we did.

  // 重启后由监视器重新分配工作，避免沿用损坏的内存状态。
  respawn();  // Respawn into standby in case mon has other work for us
}

// 为未持主锁的错误路径补齐损坏上报的锁前提。
void MDSRank::damaged_unlocked()
{
  std::lock_guard l(mds_lock);
  damaged();
}

// 返回距信标上次解除滞后经过的秒数。
double MDSRank::last_cleared_laggy() const
{
  return beacon.last_cleared_laggy();
}

// 先判断是否已被存储层隔离，再应用普通写错误策略。
void MDSRank::handle_write_error(int err)
{
  // 当前身份已被封禁时必须重启，不能按忽略错误的策略继续。
  if (err == -EBLOCKLISTED) {
    derr << "we have been blocklisted (fenced), respawning..." << dendl;
    respawn();
    return;
  }

  // 策略值至少为二时重启进程，值为一时只将缓存切为只读。
  if (g_conf()->mds_action_on_write_error >= 2) {
    derr << "unhandled write error " << cpp_strerror(err) << ", suicide..." << dendl;
    respawn();
  } else if (g_conf()->mds_action_on_write_error == 1) {
    derr << "unhandled write error " << cpp_strerror(err) << ", force readonly..." << dendl;
    mdcache->force_readonly();
  } else {
    // ignore;
    // 其余取值仅记录错误，不在这里重试写入。
    derr << "unhandled write error " << cpp_strerror(err) << ", ignore..." << dendl;
  }
}

// 从未持锁的写完成路径进入时串行化只读或重启动作。
void MDSRank::handle_write_error_with_lock(int err)
{
  std::scoped_lock l(mds_lock);
  handle_write_error(err);
}

// 在没有新网络消息时独立推进完成回调与滞留消息。
void *MDSRank::ProgressThread::entry()
{
  // 与入队方共用主锁，使检查队列和进入等待之间不会漏掉唤醒。
  std::unique_lock l(mds->mds_lock);
  while (true) {
    // 等待时释放主锁，醒后重查退出标志和两类可执行工作。
    cond.wait(l, [this] {
      return (mds->stopping ||
	      // 内部完成回调无需等待信标恢复，滞留消息则必须等解除滞后。
	      !mds->finished_queue.empty() ||
	      (!mds->waiting_for_nolaggy.empty() && !mds->beacon.is_laggy()));
    });

    // 退出优先于处理剩余队列。
    if (mds->stopping) {
      break;
    }

    // 在主锁内与消息分发路径共用同一套推进逻辑。
    mds->_advance_queues();
  }

  return NULL;
}


// 停止请求必须先在主锁内发布，再唤醒推进线程。
void MDSRank::ProgressThread::shutdown()
{
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
  ceph_assert(mds->stopping);

  // 若关闭由本线程的回调触发，就让外层循环自然退出。
  if (am_self()) {
    // Stopping is set, we will fall out of our main loop naturally
  } else {
    // Kick the thread to notice mds->stopping, and join it
    // 先通知再释放主锁，否则被唤醒的线程无法检查退出标志。
    cond.notify_all();
    mds->mds_lock.unlock();
    // 仅等待已启动的线程，返回前恢复主锁。
    if (is_started())
      join();
    mds->mds_lock.lock();
  }
}

// 从守护进程接收新消息，标记分发层次并更新客户端活跃时间。
bool MDSRankDispatcher::ms_dispatch(const cref_t<Message> &m)
{
  // 来自元数据服务的消息应符合秩间操作的类型约定。
  if (m->get_source().is_mds()) {
    const Message *msg = m.get();
    const MMDSOp *op = dynamic_cast<const MMDSOp*>(msg);
    if (!op)
      dout(0) << typeid(*msg).name() << " is not an MMDSOp type" << dendl;
    ceph_assert(op);
  }
  else if (m->get_source().is_client()) {
    // 连接可能还未绑定会话，只为已有会话刷新最后活动时间。
    Session *session = static_cast<Session*>(m->get_connection()->get_priv().get());
    if (session)
      session->last_seen = Session::clock::now();
  }

  // 用深度区分最外层分发与完成回调触发的嵌套重试。
  inc_dispatch_depth();
  // 新消息需要遵守已有滞留队列的顺序。
  bool ret = _dispatch(m, true);
  dec_dispatch_depth();
  return ret;
}

// 先分流静默协议，再决定普通消息应丢弃、延迟还是立即处理。
bool MDSRank::_dispatch(const cref_t<Message> &m, bool new_msg)
{
  // 成功解码的静默清单和确认由专用入口消费，不经过下面的滞后队列。
  if (quiesce_dispatch(m)) {
    return true;
  }

  // 过期消息视为已消费，避免交给其他分发器再次解释。
  if (is_stale_message(m)) {
    return true;
  }
  // do not proceed if this message cannot be handled
  // 不属于本秩协议的类型返回未处理，允许后续分发器接手。
  if (!is_valid_message(m)) {
    return false;
  }

  // 信标滞后时保留消息引用，等监视器通信恢复再处理。
  if (beacon.is_laggy()) {
    dout(5) << " laggy, deferring " << *m << dendl;
    waiting_for_nolaggy.push_back(m);
  } else if (new_msg && !waiting_for_nolaggy.empty()) {
    dout(5) << " there are deferred messages, deferring " << *m << dendl;
    // 已恢复但仍有积压时，新到消息排在旧消息后面。
    waiting_for_nolaggy.push_back(m);
  } else {
    // 重试消息在非滞后时可以直接执行，不必重新排到队尾。
    handle_message(m);
    heartbeat_reset();
  }

  // 嵌套调用把推进队列的责任留给外层，避免递归排空。
  if (dispatch_depth > 1)
    return true;

  // finish any triggered contexts
  // 在返回消息线程前执行就绪回调并尝试消化积压。
  _advance_queues();

  // 回调可能改变滞后状态，继续前再检查一次。
  if (beacon.is_laggy()) {
    // We've gone laggy during dispatch, don't do any
    // more housekeeping
    return true;
  }

  // hack: thrash exports
  static utime_t start;
  utime_t now = ceph_clock_now();
  if (start == utime_t())
    start = now;
  /*double el = now - start;
  if (el > 30.0 &&
    el < 60.0)*/
  for (int i=0; i<g_conf()->mds_thrash_exports; i++) {
    set<mds_rank_t> s;
    if (!is_active()) break;
    mdsmap->get_mds_set(s, MDSMap::STATE_ACTIVE);
    if (s.size() < 2 || CInode::count() < 10)
      break;  // need peers for this to work.
    if (mdcache->migrator->get_num_exporting() > g_conf()->mds_thrash_exports * 5 ||
	mdcache->migrator->get_export_queue_size() > g_conf()->mds_thrash_exports * 10)
      break;

    dout(7) << "mds thrashing exports pass " << (i+1) << "/" << g_conf()->mds_thrash_exports << dendl;

    // pick a random dir inode
    CInode *in = mdcache->hack_pick_random_inode();

    auto&& ls = in->get_dirfrags();
    if (!ls.empty()) {	// must be an open dir.
      const auto& dir = ls[rand() % ls.size()];
      if (!dir->get_parent_dir()) continue;    // must be linked.
      if (!dir->is_auth()) continue;           // must be auth.

      mds_rank_t dest;
      do {
        int k = rand() % s.size();
        set<mds_rank_t>::iterator p = s.begin();
        while (k--) ++p;
        dest = *p;
      } while (dest == whoami);
      mdcache->migrator->export_dir_nicely(dir,dest);
    }
  }
  // hack: thrash fragments
  for (int i=0; i<g_conf()->mds_thrash_fragments; i++) {
    if (!is_active()) break;
    if (mdcache->get_num_fragmenting_dirs() > 5 * g_conf()->mds_thrash_fragments) break;
    dout(7) << "mds thrashing fragments pass " << (i+1) << "/" << g_conf()->mds_thrash_fragments << dendl;

    // pick a random dir inode
    CInode *in = mdcache->hack_pick_random_inode();

    auto&& ls = in->get_dirfrags();
    if (ls.empty()) continue;                // must be an open dir.
    CDir *dir = ls.front();
    if (!dir->get_parent_dir()) continue;    // must be linked.
    if (!dir->is_auth()) continue;           // must be auth.
    frag_t fg = dir->get_frag();
    if ((fg == frag_t() || (rand() % (1 << fg.bits()) == 0))) {
      mdcache->split_dir(dir, 1);
    } else {
      balancer->queue_merge(dir);
    }
  }

  // hack: force hash root?
  /*
  if (false &&
      mdcache->get_root() &&
      mdcache->get_root()->dir &&
      !(mdcache->get_root()->dir->is_hashed() ||
        mdcache->get_root()->dir->is_hashing())) {
    dout(0) << "hashing root" << dendl;
    mdcache->migrator->hash_dir(mdcache->get_root()->dir);
  }
  */

  update_mlogger();
  return true;
}

void MDSRank::update_mlogger()
{
  if (mlogger) {
    mlogger->set(l_mdm_ino, CInode::count());
    mlogger->set(l_mdm_dir, CDir::count());
    mlogger->set(l_mdm_dn, CDentry::count());
    mlogger->set(l_mdm_cap, Capability::count());
    mlogger->set(l_mdm_inoa, CInode::increments());
    mlogger->set(l_mdm_inos, CInode::decrements());
    mlogger->set(l_mdm_dira, CDir::increments());
    mlogger->set(l_mdm_dirs, CDir::decrements());
    mlogger->set(l_mdm_dna, CDentry::increments());
    mlogger->set(l_mdm_dns, CDentry::decrements());
    mlogger->set(l_mdm_capa, Capability::increments());
    mlogger->set(l_mdm_caps, Capability::decrements());
  }
}

// message types that the mds can handle
// 判断普通分发器是否接收此类型，来源约束在具体分支校验。
bool MDSRank::is_valid_message(const cref_t<Message> &m) {
  // 按类型高字节识别整组缓存和迁移协议。
  int port = m->get_type() & 0xff00;
  int type = m->get_type();

  // 其余操作按完整消息编号逐一接受。
  if (port == MDS_PORT_CACHE ||
      port == MDS_PORT_MIGRATOR ||
      type == CEPH_MSG_CLIENT_SESSION ||
      type == CEPH_MSG_CLIENT_RECONNECT ||
      type == CEPH_MSG_CLIENT_RECLAIM ||
      type == CEPH_MSG_CLIENT_REQUEST ||
      type == CEPH_MSG_CLIENT_REPLY ||
      type == MSG_MDS_PEER_REQUEST ||
      type == MSG_MDS_HEARTBEAT ||
      type == MSG_MDS_TABLE_REQUEST ||
      type == MSG_MDS_LOCK ||
      type == MSG_MDS_INODEFILECAPS ||
      type == MSG_MDS_SCRUB ||
      type == MSG_MDS_SCRUB_STATS ||
      type == CEPH_MSG_CLIENT_CAPS ||
      type == CEPH_MSG_CLIENT_CAPRELEASE ||
      type == CEPH_MSG_CLIENT_LEASE) {
    return true;
  }

  // 未匹配的消息不能进入普通处理函数。
  return false;
}

/*
 * lower priority messages we defer if we seem laggy
 */

#define ALLOW_MESSAGES_FROM(peers)                                      \
  do {                                                                  \
    if (m->get_connection() && (m->get_connection()->get_peer_type() & (peers)) == 0) { \
      dout(0) << __FILE__ << "." << __LINE__ << ": filtered out request, peer=" << m->get_connection()->get_peer_type() \
              << " allowing=" << #peers << " message=" << *m << dendl;  \
      return;                                                           \
    }                                                                   \
  } while (0)

// 根据协议端口和具体操作把消息交给拥有相应状态的子系统。
void MDSRank::handle_message(const cref_t<Message> &m)
{
  MDSPhaseTracker::Timer phase_timer(
    &phase_tracker, MDSPhaseTracker::phase_for_message(m->get_type()));

  int port = m->get_type() & 0xff00;

  switch (port) {
  case MDS_PORT_CACHE:
    // 有连接的缓存协议消息只接受元数据服务对端。
    ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MDS);
    // 由缓存解释发现、恢复等缓存协议操作。
    mdcache->dispatch(m);
    break;

  case MDS_PORT_MIGRATOR:
    // 先检查对端类型，避免客户端连接直接驱动迁移状态机。
    ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MDS);
    // 导出方收到 ExportAck 后先记录 EExport，日志回调再按旁观秩确认集合决定能否收尾。
    mdcache->migrator->dispatch(m);
    break;

  default:
    // 不属于整组端口的消息按完整类型分派。
    switch (m->get_type()) {
      // SERVER
    case CEPH_MSG_CLIENT_SESSION:
    case CEPH_MSG_CLIENT_RECONNECT:
    case CEPH_MSG_CLIENT_RECLAIM:
      // 会话管理消息校验客户端来源后与请求共用服务端入口。
      ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_CLIENT);
      // fall-thru
    case CEPH_MSG_CLIENT_REQUEST:
    case CEPH_MSG_CLIENT_REPLY:
      // 请求和回复直接进入服务端，不经过上面的会话来源分支。
      server->dispatch(m);
      break;
    case MSG_MDS_PEER_REQUEST:
      ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MDS);
      // 秩间协作请求也由服务端维护其请求状态。
      server->dispatch(m);
      break;

    case MSG_MDS_HEARTBEAT:
      ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MDS);
      // 均衡器用对端心跳更新负载视图。
      balancer->proc_message(m);
      break;

    case MSG_MDS_TABLE_REQUEST:
      ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MDS);
      {
        const cref_t<MMDSTableRequest> &req = ref_cast<MMDSTableRequest>(m);
        // 表操作码的符号区分客户端接收的回复和服务端接收的请求。
        if (req->op < 0) {
          // 负操作码交给对应表客户端推进在途事务。
          MDSTableClient *client = get_table_client(req->table);
          client->handle_request(req);
        } else {
           // 非负操作码交给表服务端，快照表由本秩的快照服务对象承接。
           MDSTableServer *server = get_table_server(req->table);
           server->handle_request(req);
        }
      }
      break;

    // 常规入口已优先消费静默消息，这里保留按类型分派的路径。
    case MSG_MDS_QUIESCE_DB_LISTING:
    case MSG_MDS_QUIESCE_DB_ACK:
      ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MDS);
      quiesce_dispatch(m);
      break;


    case MSG_MDS_LOCK:
    case MSG_MDS_INODEFILECAPS:
      ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MDS);
      // 秩间锁和文件能力协调统一交给锁管理器。
      locker->dispatch(m);
      break;

    case CEPH_MSG_CLIENT_CAPS:
    case CEPH_MSG_CLIENT_CAPRELEASE:
    case CEPH_MSG_CLIENT_LEASE:
      ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_CLIENT);
      // 客户端能力、释放和租约操作共用客户端来源检查。
      locker->dispatch(m);
      break;

    case MSG_MDS_SCRUB:
    case MSG_MDS_SCRUB_STATS:
      ALLOW_MESSAGES_FROM(CEPH_ENTITY_TYPE_MDS);
      scrubstack->dispatch(m);
      break;

    default:
      derr << "unrecognized message " << *m << dendl;
    }
  }
}

/**
 * Advance finished_queue and waiting_for_nolaggy.
 *
 * Usually drain both queues, but may not drain waiting_for_nolaggy
 * if beacon is currently laggy.
 */
// 持锁先执行就绪回调，再按到达顺序处理可恢复的积压消息。
void MDSRank::_advance_queues()
{
  // 主锁串行化推进线程和消息线程对两条队列的访问。
  ceph_assert(ceph_mutex_is_locked_by_me(mds_lock));

  if (!finished_queue.empty()) {
    MDSPhaseTracker::Timer phase_timer(&phase_tracker, l_mdsp_finished_contexts);
    dout(7) << "mds has " << finished_queue.size() << " queued contexts" << dendl;
    // 回调可能继续入队，每次都重新检查队首。
    while (!finished_queue.empty()) {
      auto fin = finished_queue.front();
      // 先摘除再调用，回调即使重入也不会再次取到自身。
      finished_queue.pop_front();

      dout(10) << " finish " << fin << dendl;
      // 用成功码唤醒等待者，业务条件由各回调重新判断。
      fin->complete(0);

      // 长队列逐项刷新心跳，避免持续持锁被当作停滞。
      heartbeat_reset();
    }
  }

  // 逐条消化监视器滞后期间暂存的消息。
  while (!waiting_for_nolaggy.empty()) {
    // stop if we're laggy now!
    // 一旦再次滞后就保留尚未取出的队尾。
    if (beacon.is_laggy())
      break;

    // 用局部引用维持出队消息的生命周期。
    cref_t<Message> old = waiting_for_nolaggy.front();
    waiting_for_nolaggy.pop_front();

    // 等待期间对端可能已经换代，必须按最新映射重新检查。
    if (!is_stale_message(old)) {
      dout(7) << " processing laggy deferred " << *old << dendl;
      // 类型在首次入队前已通过检查。
      ceph_assert(is_valid_message(old));
      // 直接分派旧消息，避免作为新到消息再次排队。
      handle_message(old);
    }

    heartbeat_reset();
  }
}

/**
 * Call this when you take mds_lock, or periodically if you're going to
 * hold the lock for a long time (e.g. iterating over clients/inodes)
 */
// 长时间持有主锁的路径用此入口延长工作者心跳期限。
void MDSRank::heartbeat_reset()
{
  // Any thread might jump into mds_lock and call us immediately
  // after a call to suicide() completes, in which case MDSRank::hb
  // has been freed and we are a no-op.
  // 心跳句柄已注销只允许发生在退出期间。
  if (!hb) {
      ceph_assert(stopping);
      return;
  }

  // NB not enabling suicide grace, because the mon takes care of killing us
  // (by blocklisting us) when we fail to send beacons, and it's simpler to
  // only have one way of dying.
  // 将配置的宽限秒数转为心跳使用的时长。
  g_ceph_context->get_heartbeat_map()->reset_timeout(hb,
    ceph::make_timespan(heartbeat_grace),
    ceph::timespan::zero());
}

// 识别来自已下线秩或旧连接的消息，同时保留协议例外。
bool MDSRank::is_stale_message(const cref_t<Message> &m) const
{
  // from bad mds?
  // 此检查只针对元数据服务来源。
  if (m->get_source().is_mds()) {
    mds_rank_t from = mds_rank_t(m->get_source().num());
    bool bad = false;
    // 映射判为下线时无需再建立连接进行比较。
    if (mdsmap->is_down(from)) {
      bad = true;
    } else {
      // FIXME: this is a convoluted check.  we should be maintaining a nice
      // clean map of current ConnectionRefs for current mdses!!!
      // 按当前地址取得连接，不能只凭复用的秩编号认定发送者。
      auto c = messenger->connect_to(CEPH_ENTITY_TYPE_MDS,
				     mdsmap->get_addrs(from));
      // 连接对象不同意味着消息可能来自上一实例。
      if (c != m->get_connection()) {
	bad = true;
	dout(5) << " mds." << from << " should be " << c << " "
		<< c->get_peer_addrs() << " but this message is "
		<< m->get_connection() << " " << m->get_source_addrs()
		<< dendl;
      }
    }
    if (bad) {
      // bogus mds?
      // 映射消息本身可能带来更新，不能仅凭现有映射丢弃。
      if (m->get_type() == CEPH_MSG_MDS_MAP) {
	dout(5) << "got " << *m << " from old/bad/imposter mds " << m->get_source()
		<< ", but it's an mdsmap, looking at it" << dendl;
      } else if (m->get_type() == MSG_MDS_CACHEEXPIRE &&
		 mdsmap->get_addrs(from) == m->get_source_addrs()) {
	// 缓存过期通知还允许来自映射所列相同地址的旧连接。
	dout(5) << "got " << *m << " from down mds " << m->get_source()
		<< ", but it's a cache_expire, looking at it" << dendl;
      } else {
	dout(5) << "got " << *m << " from down/old/bad/imposter mds " << m->get_source()
		<< ", dropping" << dendl;
	// 其他来自可疑对端的消息在此丢弃。
	return true;
      }
    }
  }
  return false;
}

// 以连接绑定为起点，在客户端打开会话时接回已导入的会话。
Session *MDSRank::get_session(const cref_t<Message> &m)
{
  // do not carry ref
  // 连接私有数据可能为空，此时不主动创建会话。
  auto session = static_cast<Session *>(m->get_connection()->get_priv().get());
  if (session) {
    dout(20) << "get_session have " << session << " " << session->info.inst
	     << " state " << session->get_state_name() << dendl;
    // Check if we've imported an open session since (new sessions start closed)
    // 仅在关闭状态收到会话消息时检查导入与新连接相遇的情况。
    if (session->is_closed() && m->get_type() == CEPH_MSG_CLIENT_SESSION) {
      // 按客户端实体名寻找迁移过程中已进入会话表的对象。
      Session *imported_session = sessionmap.get_session(session->info.inst.name);
      // 两个对象确实不同时才把新连接并到导入会话。
      if (imported_session && imported_session != session) {
        dout(10) << __func__ << " replacing connection bootstrap session "
		 << session << " with imported session " << imported_session
		 << dendl;
        // 保留当前连接认证得到的身份。
        imported_session->info.auth_name = session->info.auth_name;
        //assert(session->info.auth_name == imported_session->info.auth_name);
        // 验证客户端实例相同后再转接连接。
        ceph_assert(session->info.inst == imported_session->info.inst);
        imported_session->set_connection(session->get_connection().get());
        // send out any queued messages
        // 按原顺序发送临时会话在连接就绪前积压的消息。
        while (!session->preopen_out_queue.empty()) {
          imported_session->get_connection()->send_message2(std::move(session->preopen_out_queue.front()));
          // 消息引用移交连接后移除队首。
          session->preopen_out_queue.pop_front();
        }
        // 将认证权限和最近活动时间一并带到导入会话。
        imported_session->auth_caps = session->auth_caps;
        imported_session->last_seen = session->last_seen;
        // 替换连接私有引用前要求旧会话只剩这一份引用。
        ceph_assert(session->get_nref() == 1);
        // 为连接取得导入会话的引用，后续消息直接找到它。
        imported_session->get_connection()->set_priv(imported_session->get());
        // 本次调用也返回替换后的会话。
        session = imported_session;
      }
    }
  } else {
    dout(20) << "get_session dne for " << m->get_source_inst() << dendl;
  }
  return session;
}

// 调用方已选定有效连接时直接提交消息。
void MDSRank::send_message(const ref_t<Message>& m, const ConnectionRef& c)
{
  ceph_assert(c);
  c->send_message2(m);
}

void MDSRank::kick_waiters_for_any_client_connection() {
  finish_contexts(g_ceph_context, waiting_for_any_client_connection);
}

// 在目标秩引导期间保留待发消息，收到映射通知后重试。
class C_MDS_RetrySendMessageMDS : public MDSInternalContext {
public:
  // 持有消息引用和逻辑秩，不缓存可能过期的目标地址。
  C_MDS_RetrySendMessageMDS(MDSRank* mds, mds_rank_t who, ref_t<Message> m)
    : MDSInternalContext(mds), who(who), m(std::move(m)) {}
  // 重新走按秩发送路径，以便再次核对在线状态和地址。
  void finish(int r) override {
    mds->send_message_mds(m, who);
  }
private:
  // 等待引导完成的目标秩。
  mds_rank_t who;
  // 异步等待期间保持消息存活。
  ref_t<Message> m;
};


// 按秩发送时先判断目标能否接收，再决定是否先发送映射。
int MDSRank::send_message_mds(const ref_t<Message>& m, mds_rank_t mds)
{
  // 不在线的目标直接返回正值错误码，不登记重试。
  if (!mdsmap->is_up(mds)) {
    dout(10) << "send_message_mds mds." << mds << " not up, dropping " << *m << dendl;
    return ENOENT;
  } else if (mdsmap->is_bootstrapping(mds)) {
    dout(5) << __func__ << "mds." << mds << " is bootstrapping, deferring " << *m << dendl;
    // 对端仍处于创建、启动或重放时按秩登记重试，等后续映射解除引导限制。
    wait_for_bootstrapped_peer(mds, new C_MDS_RetrySendMessageMDS(this, mds, m));
    // 零也可能只表示已排队，尚无网络发送结果。
    return 0;
  }

  // send mdsmap first?
  // 使用本次检查对应的映射地址发送。
  auto addrs = mdsmap->get_addrs(mds);
  // 对端尚未知当前版本时先发映射，发给自身则跳过。
  if (mds != whoami && peer_mdsmap_epoch[mds] < mdsmap->get_epoch()) {
    auto _m = make_message<MMDSMap>(monc->get_fsid(), *mdsmap);
    // 按地址发送映射，避免递归触发版本检查。
    send_message_mds(_m, addrs);
    // 记录已经尝试发送的版本，此处没有等待对端确认。
    peer_mdsmap_epoch[mds] = mdsmap->get_epoch();
  }

  // send message
  // 向同一地址提交原消息，并返回这次提交的结果。
  return send_message_mds(m, addrs);
}

// 已知地址的调用方直接把消息引用移交给通信层。
int MDSRank::send_message_mds(const ref_t<Message>& m, const entity_addrvec_t &addr)
{
  return messenger->send_to_mds(ref_t<Message>(m).detach(), addr);
}

// 通知客户端改向其他秩重发原请求。
void MDSRank::forward_message_mds(const MDRequestRef& mdr, mds_rank_t mds)
{
  // 禁止把请求重新指向本秩。
  ceph_assert(mds != whoami);

  // 从请求上下文取走原消息，以便复用事务号和转发次数。
  auto m = mdr->release_client_request();

  /*
   * don't actually forward if non-idempotent!
   * client has to do it.  although the MDS will ignore duplicate requests,
   * the affected metadata may migrate, in which case the new authority
   * won't have the metareq_id in the completed request map.
   */
  // NEW: always make the client resend!
  // 当前路径始终要求客户端自行重发。
  bool client_must_resend = true;  //!creq->can_forward();

  // tell the client where it should go
  // 重新取得可能已随迁移替换的客户端会话。
  auto session = get_session(m);
  // 会话已消失时无法通知原客户端。
  if (!session) {
    dout(1) << "no session found, failed to forward client request " << mdr << dendl;
    return;
  }
  // 保持事务号不变并递增转发次数，使客户端识别同一请求。
  auto f = make_message<MClientRequestForward>(m->get_tid(), mds, m->get_num_fwd()+1, client_must_resend);
  // 通过客户端会话发送转向通知。
  send_message_client(f, session);
}

// 按客户端编号查找会话，找不到时不创建推送序号。
void MDSRank::send_message_client_counted(const ref_t<Message>& m, client_t client)
{
  Session *session = sessionmap.get_session(entity_name_t::CLIENT(client.v));
  if (session) {
    // 统一由会话重载执行计数与发送。
    send_message_client_counted(m, session);
  } else {
    dout(10) << "send_message_client_counted no session for client." << client << " " << *m << dendl;
  }
}

// 通过连接绑定取得会话，未绑定时放弃本次推送。
void MDSRank::send_message_client_counted(const ref_t<Message>& m, const ConnectionRef& connection)
{
  // do not carry ref
  auto session = static_cast<Session *>(connection->get_priv().get());
  if (session) {
    // 复用会话发送路径以保持推送计数一致。
    send_message_client_counted(m, session);
  } else {
    dout(10) << "send_message_client_counted has no session for " << m->get_source_inst() << dendl;
    // another Connection took over the Session
  }
}

// 在发送或排队之前为本次推送计数。
void MDSRank::send_message_client_counted(const ref_t<Message>& m, Session* session)
{
  // 序号随会话递增，即使还没有可用连接也会占用一个序号。
  version_t seq = session->inc_push_seq();
  dout(10) << "send_message_client_counted " << session->info.inst.name << " seq "
	   << seq << " " << *m << dendl;
  // 有连接时直接提交，否则等待会话打开再发。
  if (session->get_connection()) {
    session->get_connection()->send_message2(m);
  } else {
    // 留存消息引用，稍后按队列顺序发送。
    session->preopen_out_queue.push_back(m);
  }
}

// 无需推进推送序号的消息仍遵守连接就绪条件。
void MDSRank::send_message_client(const ref_t<Message>& m, Session* session)
{
  dout(10) << "send_message_client " << session->info.inst << " " << *m << dendl;
  if (session->get_connection()) {
    session->get_connection()->send_message2(m);
  } else {
    // 尚未绑定连接时与其他预打开消息共用队列。
    session->preopen_out_queue.push_back(m);
  }
}

/**
 * This is used whenever a RADOS operation has been cancelled
 * or a RADOS client has been blocklisted, to cause the MDS and
 * any clients to wait for this OSD epoch before using any new caps.
 *
 * See doc/cephfs/eviction
 */
// 直接保存调用方给出的存储映射版本，作为使用新能力的屏障。
void MDSRank::set_osd_epoch_barrier(epoch_t e)
{
  dout(4) << __func__ << ": epoch=" << e << dendl;
  osd_epoch_barrier = e;
}

// 内部重试也纳入分发深度，但不受新消息排在积压之后的限制。
void MDSRank::retry_dispatch(const cref_t<Message> &m)
{
  inc_dispatch_depth();
  _dispatch(m, false);
  dec_dispatch_depth();
}

// 取通信层最大排队秒数，服务端将其加到会话超时阈值上。
double MDSRank::get_dispatch_queue_max_age(utime_t now) const
{
  return messenger->get_dispatch_queue_max_age(now);
}

// 查询本地关闭标志，区别于监视器分配的停止中状态。
bool MDSRank::is_daemon_stopping() const
{
  return stopping;
}

// 通过信标申请下一状态，本地实际状态等待新映射确认。
void MDSRank::request_state(MDSMap::DaemonState s)
{
  dout(3) << "request_state " << ceph_mds_state_name(s) << dendl;
  // 先基于当前映射设置期望值，再立即发送信标。
  beacon.set_want_state(*mdsmap, s);
  beacon.send();
}


// 用回调把前一阶段的结果和下一启动步骤一起送回状态机。
class C_MDS_BootStart : public MDSInternalContext {
  // 记录汇合后应进入的步骤。
  MDSRank::BootStep nextstep;
public:
  // 绑定本次启动所属的秩与后继步骤。
  C_MDS_BootStart(MDSRank *m, MDSRank::BootStep n)
    : MDSInternalContext(m), nextstep(n) {}
  // 与无参回调不同，这里保留异步错误码。
  void finish(int r) override {
    mds->boot_start(nextstep, r);
  }
};


// 分阶段装载已有秩的持久状态，正常启动与故障重放共享入口。
void MDSRank::boot_start(BootStep step, int r)
{
  // Handle errors from previous step
  // 先解释上一阶段的失败，避免在缺少基础表时继续打开根目录。
  if (r < 0) {
    // 跟随重放遇到暂时无法继续的错误时通过重启重新追赶。
    if (is_standby_replay() && (r == -EAGAIN)) {
      dout(0) << "boot_start encountered an error EAGAIN"
              << ", respawning since we fell behind journal" << dendl;
      respawn();
    } else if (r == -EINVAL || r == -ENOENT) {
      // Invalid or absent data, indicates damaged on-disk structures
      clog->error() << "Error loading MDS rank " << whoami << ": "
        << cpp_strerror(r);
      // 无效或缺失的持久数据按秩损坏上报。
      damaged();
      ceph_assert(r == 0);  // Unreachable, damaged() calls respawn()
    } else if (r == -EROFS) {
      // 只读错误允许尝试继续当前步骤，此分支本身没有切换缓存模式。
      dout(0) << "boot error forcing transition to read-only; MDS will try to continue" << dendl;
    } else {
      // Completely unexpected error, give up and die
      dout(0) << "boot_start encountered an error, failing" << dendl;
      // 其余错误结束进程内服务，不再启动下一阶段。
      suicide();
      return;
    }
  }

  // 只有正常启动和两种日志重放状态能进入这套步骤。
  ceph_assert(is_starting() || is_any_replay());

  switch(step) {
    case MDS_BOOT_INITIAL:
      {
        // 先由映射确定布局，后续表和目录读取依赖这些参数。
        mdcache->init_layouts();

        // 将本轮需要等待的加载操作汇合到打开根目录阶段。
        MDSGatherBuilder gather(g_ceph_context,
            new C_MDS_BootStart(this, MDS_BOOT_OPEN_ROOT));
        dout(2) << "Booting: " << step << ": opening inotable" << dendl;
        // 按本秩编号定位并读取 inode 分配表。
        inotable->set_rank(whoami);
        inotable->load(gather.new_sub());

        dout(2) << "Booting: " << step << ": opening sessionmap" << dendl;
        // 同时恢复本秩会话表，后续重放将在此基础上应用增量。
        sessionmap.set_rank(whoami);
        sessionmap.load(gather.new_sub());

        dout(2) << "Booting: " << step << ": opening mds log" << dendl;
        // 打开已有元数据日志，此时还没有开始重放事件。
        mdlog->open(gather.new_sub());

	// 正常启动把清理队列打开也列入本轮等待条件。
	if (is_starting()) {
	  dout(2) << "Booting: " << step << ": opening purge queue" << dendl;
	  purge_queue.open(new C_IO_Wrapper(this, gather.new_sub()));
	} else if (!standby_replaying) {
	  dout(2) << "Booting: " << step << ": opening purge queue (async)" << dendl;
	  // 接管重放可并行恢复清理队列，跟随重放暂不接手这些工作。
	  purge_queue.open(NULL);
	  dout(2) << "Booting: " << step << ": loading open file table (async)" << dendl;
	  // 提前启动打开文件表的加载，不占本轮汇合计数。
	  mdcache->open_file_table.load(nullptr);
	}

        // 只有映射指定的表服务秩加载快照表持久状态。
        if (mdsmap->get_tableserver() == whoami) {
          dout(2) << "Booting: " << step << ": opening snap table" << dendl;
          // 先绑定表所属秩，再把加载结果并入本轮。
          snapserver->set_rank(whoami);
          snapserver->load(gather.new_sub());
        }

        // 所有子回调注册完毕后才允许转入下一步。
        gather.activate();
      }
      break;
    // 基础表就绪后建立重放或追加日志所需的目录对象。
    case MDS_BOOT_OPEN_ROOT:
      {
        dout(2) << "Booting: " << step << ": loading/discovering base inodes" << dendl;

        // 汇合本秩私有目录和可能需要从磁盘加载的根 inode。
        MDSGatherBuilder gather(g_ceph_context,
            new C_MDS_BootStart(this, MDS_BOOT_PREPARE_LOG));

	// 正常启动直接打开私有目录分片，重放阶段先只打开 inode。
	if (is_starting()) {
	  // load mydir frag for the first log segment (creating subtree map)
	  mdcache->open_mydir_frag(gather.new_sub());
	} else {
	  mdcache->open_mydir_inode(gather.new_sub());
	}

	// 在应用日志中的快照关系之前建立全局快照域。
	mdcache->create_global_snaprealm();

	// 根目录权威秩从磁盘恢复根 inode。
	if (whoami == mdsmap->get_root()) {  // load root inode off disk if we are auth
	  mdcache->open_root_inode(gather.new_sub());
	} else if (is_any_replay()) {
	  // replay.  make up fake root inode to start with
	  // 其他重放秩先构造根对象供日志引用。
	  mdcache->create_root_inode();
	}
        // 等待异步打开结束后再准备日志。
        gather.activate();
      }
      break;
    case MDS_BOOT_PREPARE_LOG:
      // 重放路径将日志读取和必要的清理队列恢复汇合。
      if (is_any_replay()) {
	dout(2) << "Booting: " << step << ": replaying mds log" << dendl;
	MDSGatherBuilder gather(g_ceph_context,
	    new C_MDS_BootStart(this, MDS_BOOT_REPLAY_DONE));

	// 接管者须等先前异步打开的清理队列恢复完毕。
	if (!standby_replaying) {
	  dout(2) << "Booting: " << step << ": waiting for purge queue recovered" << dendl;
	  purge_queue.wait_for_recovery(new C_IO_Wrapper(this, gather.new_sub()));
	}

	// 日志事件应用结束后才能校验恢复出的会话。
	mdlog->replay(gather.new_sub());
	gather.activate();
      } else {
        dout(2) << "Booting: " << step << ": positioning at end of old mds log" << dendl;
        // 正常启动改为追加，先记录当前子树权威分布。
        mdlog->append();
        auto sle = mdcache->create_subtree_map();
        // 提交新段起点并催写，防止过早申请活动状态。
        mdlog->submit_entry(sle);
        mdlog->flush();
        // 以日志安全通知触发启动完成。
        mdlog->wait_for_safe(new C_MDS_VoidFn(this, &MDSRank::starting_done));
      }
      break;
    // 仅重放路径通过这一阶段汇合。
    case MDS_BOOT_REPLAY_DONE:
      ceph_assert(is_any_replay());

      // Sessiontable and inotable should be in sync after replay, validate
      // that they are consistent.
      // 对照恢复后的编号分配表检查会话预分配范围。
      validate_sessions();

      // 根据是否仍是跟随者决定再次追赶或推进恢复。
      replay_done();
      break;
  }
}

// 检查会话已预留的 inode 编号是否仍被分配表视为空闲。
void MDSRank::validate_sessions()
{
  // 持主锁同时读取会话表与编号表，避免检查期间发生分配。
  ceph_assert(ceph_mutex_is_locked_by_me(mds_lock));
  bool valid = true;

  // Identify any sessions which have state inconsistent with other,
  // after they have been loaded from rados during startup.
  // Mitigate bugs like: http://tracker.ceph.com/issues/16842
  // 逐个检查所有会话，发现冲突仍继续收集其余错误。
  for (const auto &i : sessionmap.get_sessions()) {
    Session *session = i.second;
    // 重放结束时会话持久预分配集合应与可用预分配集合一致。
    ceph_assert(session->info.prealloc_inos == session->free_prealloc_inos);

    interval_set<inodeno_t> badones;
    // 两表有交集意味着同一编号可能再次分配。
    if (inotable->intersects_free(session->info.prealloc_inos, &badones)) {
      clog->error() << "client " << *session
		    << "loaded with preallocated inodes that are inconsistent with inotable";
      valid = false;
    }
  }

  // 任一冲突都使本秩不能安全继续服务。
  if (!valid) {
    damaged();
    ceph_assert(valid);
  }
}

// 正常启动的首段安全后申请激活并启动快照客户端同步。
void MDSRank::starting_done()
{
  dout(3) << "starting_done" << dendl;
  ceph_assert(is_starting());
  request_state(MDSMap::STATE_ACTIVE);

  // sync snaptable cache
  // 同步使用空完成回调，状态申请不等待这次同步。
  snapclient->sync(new C_MDSInternalNoop);
}


// 为跨秩恢复重新计算需要交换状态的对端集合。
void MDSRank::calc_recovery_set()
{
  // initialize gather sets
  set<mds_rank_t> rs;
  // 从最新映射取恢复参与者，排除本秩后交给缓存。
  mdsmap->get_recovery_mds_set(rs);
  rs.erase(whoami);
  mdcache->set_recovery_set(rs);

  dout(1) << " recovery set is " << rs << dendl;
}

// 首次重放前确保存储映射已覆盖上次故障隔离所需的版本。
void MDSRank::replay_start()
{
  dout(1) << "replay_start" << dendl;

  // 记住本轮以跟随者身份开始，即使重放途中映射发生变化也可识别。
  if (is_standby_replay()) {
    standby_replaying = true;
    if (unlikely(g_conf().get_val<bool>("mds_standby_replay_damaged"))) {
      damaged();
    }
  }

  // Check if we need to wait for a newer OSD map before starting
  // 在对象客户端提供的映射视图内检查版本下限。
  bool const ready = objecter->with_osdmap(
    [this](const OSDMap& o) {
      return o.get_epoch() >= mdsmap->get_last_failure_osd_epoch();
    });

  // 已看到故障对应的存储映射才能开始读取持久状态。
  if (ready) {
    boot_start();
  } else {
    dout(1) << " waiting for osdmap " << mdsmap->get_last_failure_osd_epoch()
	    << " (which blocklists prior instance)" << dendl;
    // 版本落后时挂起启动，等目标映射到达再从初始步骤进入。
    Context *fin = new C_IO_Wrapper(this, new C_MDS_BootStart(this, MDS_BOOT_INITIAL));
    // 由对象客户端等待指定版本，完成包装器负责接回秩上下文。
    objecter->wait_for_map(
      mdsmap->get_last_failure_osd_epoch(),
      lambdafy(fin));
  }
}


// 跨越日志头重读保留原读位置，用来检测跟随者是否落后过远。
class MDSRank::C_MDS_StandbyReplayRestartFinish : public MDSIOContext {
  // 保存探测前的日志字节偏移。
  uint64_t old_read_pos;
public:
  // 在发起异步探测时固定旧偏移，避免回调时读到更新后的位置。
  C_MDS_StandbyReplayRestartFinish(MDSRank *mds_, uint64_t old_read_pos_) :
    MDSIOContext(mds_), old_read_pos(old_read_pos_) {}
  // 输入输出基类已取得主锁并过滤关闭、封禁及超时情形，再转交探测结果和旧位置。
  void finish(int r) override {
    mds->_standby_replay_restart_finish(r, old_read_pos);
  }
  void print(ostream& out) const override {
    out << "standby_replay_restart";
  }
};

// 以重读后的裁剪边界判断内存缓存能否继续增量重放。
void MDSRank::_standby_replay_restart_finish(int r, uint64_t old_read_pos)
{
  // 取日志已裁剪位置，与上轮读取终点比较。
  auto trimmed_pos = mdlog->get_journaler()->get_trimmed_pos();
  dout(20) << __func__ << ":"
           << " old_read_pos=" << old_read_pos
           << " trimmed_pos=" << trimmed_pos << dendl;
  // 旧读位置严格落在已裁剪范围内才说明缺了事件。
  if (old_read_pos < trimmed_pos) {
    dout(0) << "standby MDS fell behind active MDS journal's expire_pos, restarting" << dendl;
    // 无法从现有缓存补齐缺口，重启后重新加载基础状态。
    respawn(); /* we're too far back, and this is easier than
		  trying to reset everything in the cache, etc */
  } else {
    // 仍可续读时先清除跟随者不再需要的旧段。
    mdlog->standby_trim_segments();
    // 复用日志准备阶段检查结果并重放增量，无需重载全部表。
    boot_start(MDS_BOOT_PREPARE_LOG, r);
  }
}

// 将追赶定时器或存储映射等待接回同一重放入口。
class MDSRank::C_MDS_StandbyReplayRestart : public MDSInternalContext {
public:
  explicit C_MDS_StandbyReplayRestart(MDSRank *m) : MDSInternalContext(m) {}
  // 仅接受成功通知，具体使用哪种重放模式由执行时的标志决定。
  void finish(int r) override {
    ceph_assert(!r);
    mds->standby_replay_restart();
  }
};

// 跟随期间周期探测日志，接管前另做一次有隔离保障的最终探测。
void MDSRank::standby_replay_restart()
{
  // 本轮仍按跟随模式运行时不打开后台清理队列。
  if (standby_replaying) {
    /* Go around for another pass of replaying in standby */
    dout(5) << "Restarting replay as standby-replay" << dendl;
    // 重读日志头并探测新尾部，同时保留当前读位置。
    mdlog->get_journaler()->reread_head_and_probe(
      new C_MDS_StandbyReplayRestartFinish(
        this,
	mdlog->get_journaler()->get_read_pos()));
  } else {
    /* We are transitioning out of standby: wait for OSD map update
       before making final pass */
    dout(1) << "standby_replay_restart (final takeover pass)" << dendl;
    // 准备接管时再次检查最新故障对应的存储映射版本。
    bool ready = objecter->with_osdmap(
      [this](const OSDMap& o) {
	return o.get_epoch() >= mdsmap->get_last_failure_osd_epoch();
      });
    // 已可见隔离信息才开始最终日志探测。
    if (ready) {
      mdlog->get_journaler()->reread_head_and_probe(
        new C_MDS_StandbyReplayRestartFinish(
          this,
	  mdlog->get_journaler()->get_read_pos()));

      dout(1) << " opening purge_queue (async)" << dendl;
      // 并行打开持久清理队列，稍后在日志准备阶段等待恢复。
      purge_queue.open(NULL);
      dout(1) << " opening open_file_table (async)" << dendl;
      // 提前加载打开文件表，为接管后的文件恢复提供依据。
      mdcache->open_file_table.load(nullptr);
    } else {
      // 未达到版本时将重试交给映射等待回调。
      auto fin = new C_IO_Wrapper(this, new C_MDS_StandbyReplayRestart(this));
      dout(1) << " waiting for osdmap " << mdsmap->get_last_failure_osd_epoch()
	      << " (which blocklists prior instance)" << dendl;
      // 等待结束仍会重新检查版本，期间可能又有故障发生。
      objecter->wait_for_map(mdsmap->get_last_failure_osd_epoch(),
			     lambdafy(fin));
    }
  }
}

// 根据当前映射和刚完成一轮的身份决定是否可以转为写入者。
void MDSRank::replay_done()
{
  if (!standby_replaying) {
    dout(1) << "Finished replaying journal" << dendl;
  } else {
    dout(5) << "Finished replaying journal as standby-replay" << dendl;
  }

  // 映射仍要求跟随时只预约下一轮，不进入可写路径。
  if (is_standby_replay()) {
    // The replay was done in standby state, and we are still in that state
    ceph_assert(standby_replaying);
    dout(10) << "setting replay timer" << dendl;
    // 按配置的秒数间隔调度下一次追赶。
    timer.add_event_after(g_conf()->mds_replay_interval,
                          new C_MDS_StandbyReplayRestart(this));
    return;
  } else if (standby_replaying) {
    // The replay was done in standby state, we have now _left_ that state
    // 映射已提升本秩但刚结束的是跟随轮，不能直接接管写入。
    dout(10) << " last replay pass was as a standby; making final pass" << dendl;
    // 清除跟随标志，使重启入口执行最终一轮并检查隔离版本。
    standby_replaying = false;
    standby_replay_restart();
    return;
  } else {
    // Replay is complete, journal read should be up to date
    // 正式接管前要求读位置已经追上已知写位置。
    ceph_assert(mdlog->get_journaler()->get_read_pos() == mdlog->get_journaler()->get_write_pos());
    ceph_assert(!is_standby_replay());

    // Reformat and come back here
    // 日志格式过旧时先重新打开并转换，回调再走完成检查。
    if (mdlog->get_journaler()->get_stream_format() < g_conf()->mds_journal_format) {
        dout(4) << "reformatting journal on standby-replay->replay transition" << dendl;
        mdlog->reopen(new C_MDS_BootStart(this, MDS_BOOT_REPLAY_DONE));
        return;
    }
  }

  dout(1) << "making mds journal writeable" << dendl;
  // 只有最终重放和格式检查都结束后才开放日志写入。
  mdlog->get_journaler()->set_writeable();
  // 清理有效日志尾部之后的残留。
  mdlog->get_journaler()->trim_tail();

  // 仅表服务秩检查并升级已恢复的快照表格式。
  if (mdsmap->get_tableserver() == whoami &&
      snapserver->upgrade_format()) {
    dout(1) << "upgrading snaptable format" << dendl;
    // 格式发生变化才异步保存，恢复状态机不在这里等待。
    snapserver->save(new C_MDSInternalNoop);
  }

  if (g_conf()->mds_wipe_sessions) {
    dout(1) << "wiping out client sessions" << dendl;
    sessionmap.wipe();
    sessionmap.save(new C_MDSInternalNoop);
  }
  if (g_conf()->mds_wipe_ino_prealloc) {
    dout(1) << "wiping out ino prealloc from sessions" << dendl;
    sessionmap.wipe_ino_prealloc();
    sessionmap.save(new C_MDSInternalNoop);
  }
  if (g_conf()->mds_skip_ino) {
    inodeno_t i = g_conf()->mds_skip_ino;
    dout(1) << "skipping " << i << " inodes" << dendl;
    inotable->skip_inos(i);
    inotable->save(new C_MDSInternalNoop);
  }

  // 仅剩本秩且没有失败秩时，无需与其他秩核对权威。
  if (mdsmap->get_num_in_mds() == 1 &&
      mdsmap->get_num_failed_mds() == 0) { // just me!
    dout(2) << "i am alone, moving to state reconnect" << dendl;
    // 直接申请客户端重连，跳过跨秩决议。
    request_state(MDSMap::STATE_RECONNECT);
    // sync snaptable cache
    // 跳过决议时在这里发起快照同步。
    snapclient->sync(new C_MDSInternalNoop);
  } else {
    dout(2) << "i am not alone, moving to state resolve" << dendl;
    // 其他情况先交换恢复状态，消解未决操作和子树归属。
    request_state(MDSMap::STATE_RESOLVE);
  }
}

// 恢复日志写入后的这一步只触发未提交目录分片操作的回滚。
void MDSRank::reopen_log()
{
  dout(1) << "reopen_log" << dendl;
  mdcache->rollback_uncommitted_fragments();
}

// 开始跨秩决议，由缓存接管未决事务和权威归属核对。
void MDSRank::resolve_start()
{
  dout(1) << "resolve_start" << dendl;

  // 先启动未提交分片的回滚，再让缓存进入决议。
  reopen_log();

  // 依据当前映射确定要等待的其他恢复秩。
  calc_recovery_set();

  // 缓存完成决议后通过回调申请重连。
  mdcache->resolve_start(new C_MDS_VoidFn(this, &MDSRank::resolve_done));
  // 此处唤醒的是等待进入决议阶段的操作，无需等决议完成。
  finish_contexts(g_ceph_context, waiting_for_resolve);
}

// 跨秩决议结束后申请重连，并启动快照客户端同步。
void MDSRank::resolve_done()
{
  dout(1) << "resolve_done" << dendl;
  request_state(MDSMap::STATE_RECONNECT);
  // sync snaptable cache
  // 使用空回调，重连申请不依赖本次同步的完成。
  snapclient->sync(new C_MDSInternalNoop);
}

// 按服务端匹配到的封禁会话数决定是否设置存储版本屏障。
void MDSRank::apply_blocklist(const std::set<entity_addr_t> &addrs, epoch_t epoch) {
  // 服务端自行判断受封禁的会话，传入的地址集合仅用于计数。
  auto victims = server->apply_blocklist();
  dout(4) << __func__ << ": killed " << victims << ", blocklisted sessions ("
          << addrs.size() << " blocklist entries, "
          << sessionmap.get_sessions().size() << ")" << dendl;
  // 存在匹配会话就设置屏障，不等待会话关闭日志完成。
  if (victims) {
    set_osd_epoch_barrier(epoch);
  }
}


// 在接收客户端恢复状态前先处理已被封禁的旧会话。
void MDSRank::reconnect_start()
{
  dout(1) << "reconnect_start" << dendl;

  // 直接从重放跳过决议时，在这里补做分片回滚。
  if (last_state == MDSMap::STATE_REPLAY) {
    reopen_log();
  }

  // Drop any blocklisted clients from the SessionMap before going
  // into reconnect, so that we don't wait for them.
  // 先开启增量事件跟踪，再读取当前封禁列表，衔接后续更新。
  objecter->enable_blocklist_events();
  std::set<entity_addr_t> blocklist;
  std::set<entity_addr_t> range;
  epoch_t epoch = 0;
  // 在同一映射视图中取地址、范围和对应版本。
  objecter->with_osdmap([&blocklist, &range, &epoch](const OSDMap& o) {
    o.get_blocklist(&blocklist, &range);
      epoch = o.get_epoch();
  });

  // 在开启重连窗口之前清退已被封禁的会话。
  apply_blocklist(blocklist, epoch);

  // 由服务端跟踪客户端重连，窗口结束后回调申请重新加入。
  server->reconnect_clients(new C_MDS_VoidFn(this, &MDSRank::reconnect_done));
  // 立即放行等待重连阶段开始的操作。
  finish_contexts(g_ceph_context, waiting_for_reconnect);
}
// 客户端重连阶段结束后申请与其他秩重建缓存关系。
void MDSRank::reconnect_done()
{
  dout(1) << "reconnect_done" << dendl;
  request_state(MDSMap::STATE_REJOIN);    // move to rejoin state
}

// 集群进入联合重建时，已在服务的秩也需参与状态交换。
void MDSRank::rejoin_joint_start()
{
  dout(1) << "rejoin_joint_start" << dendl;
  // Refresh recovery_set so a creating->active rank picks up peers already
  // in recovery, and a recovering rank picks up newly active survivors.
  // 重新计算参与者后发送本地重建消息。
  calc_recovery_set();
  mdcache->rejoin_send_rejoins();
}
// 本秩进入重建阶段时安装完成回调并放行阶段等待者。
void MDSRank::rejoin_start()
{
  dout(1) << "rejoin_start" << dendl;
  // 缓存负责收集对端状态，收齐后再检查分片和子树。
  mdcache->rejoin_start(new C_MDS_VoidFn(this, &MDSRank::rejoin_done));
  finish_contexts(g_ceph_context, waiting_for_rejoin);
}
// 重建完成后根据未提交分片、子树和客户端工作选择下一状态。
void MDSRank::rejoin_done()
{
  dout(1) << "rejoin_done" << dendl;
  mdcache->show_subtrees();
  mdcache->show_cache();

  // 未提交分片仍会改变缓存结构，暂不能据此判断子树是否为空。
  if (mdcache->is_any_uncommitted_fragment()) {
    dout(1) << " waiting for uncommitted fragments" << dendl;
    // 等提交结束后从本函数重新检查全部条件。
    mdcache->wait_for_uncommitted_fragments(new C_MDS_VoidFn(this, &MDSRank::rejoin_done));
    return;
  }

  // funny case: is our cache empty?  no subtrees?
  // 没有子树时区分根秩异常丢失状态和无需继续服务的秩。
  if (!mdcache->is_subtrees()) {
    // 零号秩日志超过一个事件却没有子树时按损坏处理。
    if (whoami == 0 && mdlog->get_num_events() > 1) {
      // The root should always have a subtree except when
      // the mdlog contains only the ELid event
      clog->error() << "No subtrees found for root MDS rank!";
      damaged();
      ceph_assert(mdcache->is_subtrees());
    } else {
      dout(1) << " empty cache, no subtrees, leaving cluster" << dendl;
      // 其余无子树情形申请停止，不再重放客户端请求。
      request_state(MDSMap::STATE_STOPPED);
    }
    return;
  }

  // 请求队列与待回收会话均为空时可以直接激活。
  if (replay_queue.empty() && !server->get_num_pending_reclaim()) {
    request_state(MDSMap::STATE_ACTIVE);
  } else {
    // 即使仅剩会话回收也要进入客户端重放，并记住请求部分已经结束。
    replaying_requests_done = replay_queue.empty();
    request_state(MDSMap::STATE_CLIENTREPLAY);
  }
}

// 开放客户端重放等待者后只调度队首一项。
void MDSRank::clientreplay_start()
{
  dout(1) << "clientreplay_start" << dendl;
  finish_contexts(g_ceph_context, waiting_for_replay);  // kick waiters
  // 后续请求由前一项处理路径继续推进。
  queue_one_replay();
}

// 将至多一个重放请求转入就绪队列，返回值表示是否调度了请求。
bool MDSRank::queue_one_replay()
{
  // 队列非空时按原顺序移交，避免一次放行全部重放请求。
  if (!replay_queue.empty()) {
    queue_waiter(replay_queue.front());
    // 已进入就绪队列的上下文不再由重放队列持有。
    replay_queue.pop_front();
    dout(10) << " queued next replay op" << dendl;
    return true;
  }
  // 首次观察到请求耗尽时记录完成并催写日志。
  if (!replaying_requests_done) {
    replaying_requests_done = true;
    mdlog->flush();
  }
  // 还需核对会话回收与日志安全条件。
  maybe_clientreplay_done();
  dout(10) << " journaled last replay op" << dendl;
  return false;
}

// 请求重放和会话回收都可以触发此完成检查。
void MDSRank::maybe_clientreplay_done()
{
  // 已申请离开客户端重放时不再为旧阶段安排完成动作。
  if (is_clientreplay() && get_want_state() == MDSMap::STATE_CLIENTREPLAY) {

    // don't go to active if there are session waiting for being reclaimed
    // 等请求链结束且没有待回收会话后才挂日志安全回调。
    if (replaying_requests_done && !server->get_num_pending_reclaim()) {
      // 以安全位置推进作为申请活动状态前的最后一道条件。
      mdlog->wait_for_safe(new C_MDS_VoidFn(this, &MDSRank::clientreplay_done));
      return;
    }

    dout(1) << " still have " << replay_queue.size() + (int)!replaying_requests_done
	    << " requests need to be replayed, " << server->get_num_pending_reclaim()
	    << " sessions need to be reclaimed" << dendl;
  }
}

// 客户端重放产生的日志安全后向监视器申请激活。
void MDSRank::clientreplay_done()
{
  dout(1) << "clientreplay_done" << dendl;
  request_state(MDSMap::STATE_ACTIVE);
}

// 映射确认活动状态后开启服务，恢复能力并接入本地静默代理。
void MDSRank::active_start()
{
  dout(1) << "active_start" << dendl;

  // 向不持主锁的读取方发布已激活标志。
  m_is_active = true;
  // 先通知调度器本秩可服务，再按配置尝试启用服务质量控制。
  mds_dmclock_scheduler->set_mds_is_active(true);
  mds_dmclock_scheduler->try_enable_qos_feature();

  // 创建和正常启动路径需要在激活时打开根目录。
  if (last_state == MDSMap::STATE_CREATING ||
      last_state == MDSMap::STATE_STARTING) {
    mdcache->open_root();
  }

  dout(10) << __func__ << ": initializing metrics handler" << dendl;
  metrics_handler.init();
  messenger->add_dispatcher_tail(&metrics_handler, Dispatcher::PRIORITY_HIGH);

  // metric aggregation is solely done by rank 0
  if (is_rank0()) {
    dout(10) << __func__ << ": initializing metric aggregator" << dendl;
    ceph_assert(metric_aggregator == nullptr);
    metric_aggregator = std::make_unique<MetricAggregator>(cct, this, mgrc);
    metric_aggregator->init();
    messenger->add_dispatcher_tail(metric_aggregator.get());
  }

  // 清理恢复期间维护的打开文件列表。
  mdcache->clean_open_file_lists();
  // 处理仍待转出的导入能力，再放行依赖重放的操作。
  mdcache->export_remaining_imported_caps();
  // 直接进入活动状态的路径也必须唤醒重放等待者。
  finish_contexts(g_ceph_context, waiting_for_replay);  // kick waiters

  // 根据恢复后的锁与会话状态重新发放能力。
  mdcache->reissue_all_caps();

  // 能力重发后才通知等待活动状态的调用方。
  finish_contexts(g_ceph_context, waiting_for_active);  // kick waiters

  // 代理把静默根转交本地缓存，实际提交时会在主锁内拒绝降级集群的新请求。
  quiesce_agent_setup();
}

// 从恢复阶段进入可处理客户端工作的状态时重启遗留后台操作。
void MDSRank::recovery_done(int oldstate)
{
  dout(1) << "recovery_done -- successful recovery!" << dendl;
  ceph_assert(is_clientreplay() || is_active());

  // 新建秩没有上一实例留下的操作可恢复。
  if (oldstate == MDSMap::STATE_CREATING)
    return;

  // 恢复日志中尚未完成的文件截断。
  mdcache->start_recovered_truncates();
  // 启动待清除 inode 的后续删除工作。
  mdcache->start_purge_inodes();
  // 启动待恢复文件的处理。
  mdcache->start_files_to_recover();

  // 充实本秩私有目录的缓存内容。
  mdcache->populate_mydir();
}

// 初始结构创建汇合后申请激活并异步同步快照表。
void MDSRank::creating_done()
{
  dout(1)<< "creating_done" << dendl;
  request_state(MDSMap::STATE_ACTIVE);
  // sync snaptable cache
  snapclient->sync(new C_MDSInternalNoop);
}

// 新建秩从空结构起步，把各持久化步骤汇合到创建完成回调。
void MDSRank::boot_create()
{
  dout(3) << "boot_create" << dendl;

  // 先建立共同完成点，注册完全部子任务后再激活。
  MDSGatherBuilder fin(g_ceph_context, new C_MDS_VoidFn(this, &MDSRank::creating_done));

  // 初始化布局供新目录层次和持久对象使用。
  mdcache->init_layouts();

  // 分配表和会话表均以新秩编号定位。
  inotable->set_rank(whoami);
  sessionmap.set_rank(whoami);

  // start with a fresh journal
  dout(10) << "boot_create creating fresh journal" << dendl;
  // 创建本秩日志并纳入完成条件。
  mdlog->create(fin.new_sub());

  // open new journal segment, but do not journal subtree map (yet)
  // 在初始子树图之前先提交日志起始事件。
  auto le = new ELid();
  mdlog->submit_entry(le);

  // 只有映射指定的根秩负责创建文件系统根层次。
  if (whoami == mdsmap->get_root()) {
    dout(3) << "boot_create creating fresh hierarchy" << dendl;
    mdcache->create_empty_hierarchy(fin.get());
  }

  dout(3) << "boot_create creating mydir hierarchy" << dendl;
  // 每个新秩都需要自己的私有目录层次。
  mdcache->create_mydir_hierarchy(fin.get());

  dout(3) << "boot_create creating global snaprealm" << dendl;
  // 为后续快照关系建立全局快照域。
  mdcache->create_global_snaprealm();

  // fixme: fake out inotable (reset, pretend loaded)
  dout(10) << "boot_create creating fresh inotable table" << dendl;
  // 重置本秩编号分配范围并等待初始表写入。
  inotable->reset();
  inotable->save(fin.new_sub());

  // write empty sessionmap
  // 保存初始会话表，使后续启动有表可读。
  sessionmap.save(fin.new_sub());

  // Create empty purge queue
  // 通过输入输出包装器把持久清理队列创建并入汇合点。
  purge_queue.create(new C_IO_Wrapper(this, fin.new_sub()));

  // initialize tables
  // 只有表服务秩创建快照表，避免多个秩重置同一份状态。
  if (mdsmap->get_tableserver() == whoami) {
    dout(10) << "boot_create creating fresh snaptable" << dendl;
    // 按秩绑定、初始化并保存快照表。
    snapserver->set_rank(whoami);
    snapserver->reset();
    snapserver->save(fin.new_sub());
  }

  ceph_assert(g_conf()->mds_kill_create_at != 1);

  // ok now journal it
  // 用已经创建的目录层次生成首份子树权威映射。
  auto sle = mdcache->create_subtree_map();
  mdlog->submit_entry(sle);
  // 催写后把日志安全通知列入创建完成条件。
  mdlog->flush();
  mdlog->wait_for_safe(fin.new_sub());

  // Usually we do this during reconnect, but creation skips that.
  // 在进入服务前开启封禁事件跟踪。
  objecter->enable_blocklist_events();

  // 所有依赖均已挂接，现在允许最后一个子回调触发创建完成。
  fin.activate();
}

// 有序停止先关闭调度功能，再按剩余秩数决定是否清退客户端。
void MDSRank::stopping_start()
{
  dout(2) << "Stopping..." << dendl;

  // 先尝试禁用服务质量控制，再撤销调度器的活动标记。
  mds_dmclock_scheduler->try_disable_qos_feature();
  mds_dmclock_scheduler->set_mds_is_active(false);

  // 只剩一个秩时没有其他秩接收会话，收集本地客户端。
  if (mdsmap->get_num_in_mds() == 1 && !sessionmap.empty()) {
    std::vector<Session*> victims;
    const auto& sessions = sessionmap.get_sessions();
    // 先遍历会话表建立快照，避免驱逐时修改正在遍历的表。
    for (const auto& p : sessions)  {
      // 跳过非客户端实体。
      if (!p.first.is_client()) {
        continue;
      }

      Session *s = p.second;
      victims.push_back(s);
    }

    dout(20) << __func__ << " matched " << victims.size() << " sessions" << dendl;
    ceph_assert(!victims.empty());

    // 异步驱逐共用空完成回调，缓存停机不在此处等待汇合。
    C_GatherBuilder gather(g_ceph_context, new C_MDSInternalNoop);
    for (const auto &s : victims) {
      CachedStackStringStream css;
      // 逐个发起非阻塞驱逐，是否同时封禁地址取决于会话策略。
      evict_client(s->get_client().v, false,
                   g_conf()->mds_session_blocklist_on_evict, *css, gather.new_sub());
    }
    gather.activate();
  }

  // 开始缓存移交，周期任务随后检查缓存和清理队列进度。
  mdcache->shutdown_start();
}

// 缓存与清理队列均已通过停机检查后申请停止。
void MDSRank::stopping_done()
{
  dout(2) << "Finished stopping..." << dendl;

  // tell monitor we shut down cleanly.
  request_state(MDSMap::STATE_STOPPED);
}

// 守护进程已替换共享映射，这里对照旧图推进本秩和对端状态机。
void MDSRankDispatcher::handle_mds_map(
    const cref_t<MMDSMap> &m,
    const MDSMap &oldmap)
{
  // I am only to be passed MDSMaps in which I hold a rank
  // 只有已分配逻辑秩的实例才处理秩级映射变化。
  ceph_assert(whoami != MDS_RANK_NONE);

  // 以进程全局标识查找自身，避免把同秩上一实例的状态当成本次状态。
  mds_gid_t mds_gid = mds_gid_t(monc->get_global_id());
  MDSMap::DaemonState oldstate = oldmap.get_state_gid(mds_gid);
  // 旧图没有本进程记录时按初始待命状态衔接。
  if (oldstate == MDSMap::STATE_NULL) {
    // monitor may skip sending me the STANDBY map (e.g. if paxos_propose_interval is high)
    // Assuming I have passed STANDBY state if I got a rank in the first map.
    oldstate = MDSMap::STATE_STANDBY;
  }
  // I should not miss map update
  // 先确认内存状态与旧图一致，再采用新图分配的状态。
  ceph_assert(state == oldstate);
  state = mdsmap->get_state_gid(mds_gid);
  // 只有真正转换时才更新上一不同状态和实例代次。
  if (state != oldstate) {
    last_state = oldstate;
    incarnation = mdsmap->get_inc_gid(mds_gid);
  }

  version_t epoch = m->get_epoch();

  // note source's map version
  // 若映射来自对端，记住它至少已知该版本，避免原样发回。
  if (m->get_source().is_mds() &&
      peer_mdsmap_epoch[mds_rank_t(m->get_source().num())] < epoch) {
    dout(15) << " peer " << m->get_source()
	     << " has mdsmap epoch >= " << epoch
	     << dendl;
    peer_mdsmap_epoch[mds_rank_t(m->get_source().num())] = epoch;
  }

  // Validate state transitions while I hold a rank
  // 非法状态跳转无法靠本地补步骤恢复，直接重启。
  if (!MDSMap::state_transition_valid(oldstate, state)) {
    derr << "Invalid state transition " << ceph_mds_state_name(oldstate)
      << "->" << ceph_mds_state_name(state) << dendl;
    respawn();
  }

  // 仅在阶段发生变化时更新消息身份。
  if (oldstate != state) {
    // update messenger.
    auto sleep_rank_change = g_conf().get_val<double>("mds_sleep_rank_change");
    if (unlikely(sleep_rank_change > 0)) {
      // This is to trigger a race where another rank tries to connect to this
      // MDS before an update to the messenger "myname" is processed. This race
      // should be closed by ranks holding messages until the rank is out of a
      // "bootstrapping" state.
      usleep(sleep_rank_change);
    } if (state == MDSMap::STATE_STANDBY_REPLAY) {
      dout(1) << "handle_mds_map I am now mds." << mds_gid << "." << incarnation
          << " replaying mds." << whoami << "." << incarnation << dendl;
      // 跟随重放者使用全局标识，避免与正在服务的同秩实例重名。
      messenger->set_myname(entity_name_t::MDS(mds_gid));
    } else {
      dout(1) << "handle_mds_map I am now mds." << whoami << "." << incarnation << dendl;
      // 正式承担秩职责时使用逻辑秩编号通信。
      messenger->set_myname(entity_name_t::MDS(whoami));
    }
  }

  // tell objecter my incarnation
  // 将新代次同步给对象客户端，区分不同实例的对象请求。
  if (objecter->get_client_incarnation() != incarnation)
    objecter->set_client_incarnation(incarnation);

  // 客户端必需特性变化后由服务端重新检查要求。
  if (mdsmap->get_required_client_features() != oldmap.get_required_client_features())
    server->update_required_client_features();

  // for debug
  if (g_conf()->mds_dump_cache_on_map)
    mdcache->dump_cache();

  // 缓存当前降级状态，后续与旧图比较决定是否唤醒等待者。
  cluster_degraded = mdsmap->is_degraded();

  // mdsmap and oldmap can be discontinuous. failover might happen in the missing mdsmap.
  // the 'restart' set tracks ranks that have restarted since the old mdsmap
  // 记录本轮识别的重启秩，即使状态集合不变也要重新通知子系统。
  set<mds_rank_t> restart;
  // replaying mds does not communicate with other ranks
  // 本秩进入决议或更后阶段才参与对端故障处理。
  if (state >= MDSMap::STATE_RESOLVE) {
    // did someone fail?
    //   new down?
    set<mds_rank_t> olddown, down;
    // 比较两版下线集合，只处理新发生的失联。
    oldmap.get_down_mds_set(&olddown);
    mdsmap->get_down_mds_set(&down);
    // 逐个检查当前下线秩是否在旧映射中有可断开的实例。
    for (const auto& r : down) {
      if (oldmap.have_inst(r) && olddown.count(r) == 0) {
	// 先断开旧地址连接，再清理由该实例参与的恢复和迁移工作。
	messenger->mark_down_addrs(oldmap.get_addrs(r));
	handle_mds_failure(r);
      }
    }

    // did someone fail?
    //   did their addr/inst change?
    set<mds_rank_t> up;
    // 还要检查仍显示在线的秩，映射可能跨过了中间下线阶段。
    mdsmap->get_up_mds_set(up);
    for (const auto& r : up) {
      auto& info = mdsmap->get_info(r);
      // 已知旧实例时可直接比较代次。
      if (oldmap.have_inst(r)) {
	auto& oldinfo = oldmap.get_info(r);
	// 同秩代次变化表示实例已替换，先作废旧连接。
	if (info.inc != oldinfo.inc) {
	  messenger->mark_down_addrs(oldinfo.get_addrs());
	  // 新实例处于重放或决议时走完整故障处理。
	  if (info.state == MDSMap::STATE_REPLAY ||
	      info.state == MDSMap::STATE_RESOLVE) {
	    // 记入重启集合，后续恢复通知不能只比较阶段。
	    restart.insert(r);
	    handle_mds_failure(r);
	  } else {
	    // 已到启动或活动阶段的替换实例走较窄的清理路径。
	    ceph_assert(info.state == MDSMap::STATE_STARTING ||
		   info.state == MDSMap::STATE_ACTIVE);
	    // -> stopped (missing) -> starting -> active
	    restart.insert(r);
	    // 迁移器按当前导入导出阶段决定撤销、保留未决归属或继续收尾。
	    mdcache->migrator->handle_mds_failure_or_stop(r);
	    // 丢弃指向旧实例的孤儿目录相关请求。
	    mdcache->drop_stray_requests_to(r);
	    // 若本秩提供快照表服务，也要清理旧对端的表协议状态。
	    if (mdsmap->get_tableserver() == whoami)
	      snapserver->handle_mds_failure_or_stop(r);
	  }
	}
      } else {
	// 旧图无实例而新图已在恢复时，也按中间发生过故障处理。
	if (info.state == MDSMap::STATE_REPLAY ||
	    info.state == MDSMap::STATE_RESOLVE) {
	  // -> starting/creating (missing) -> active (missing) -> replay -> resolve
	  restart.insert(r);
	  handle_mds_failure(r);
	} else {
	  // 其余新出现的秩只能处于创建、启动或活动阶段。
	  ceph_assert(info.state == MDSMap::STATE_CREATING ||
		 info.state == MDSMap::STATE_STARTING ||
		 info.state == MDSMap::STATE_ACTIVE);
	}
      }
    }
  }

  // did it change?
  // 状态入口只在本秩跨阶段时执行，避免每个映射版本重复启动。
  if (oldstate != state) {
    dout(1) << "handle_mds_map state change "
	    << ceph_mds_state_name(oldstate) << " --> "
	    << ceph_mds_state_name(state) << dendl;
    // 用监视器确认的状态更新信标，后续入口可继续申请下一状态。
    beacon.set_want_state(*mdsmap, state);

    // 跟随者提升只能进入正式重放，由现有重放链完成最后一轮。
    if (oldstate == MDSMap::STATE_STANDBY_REPLAY) {
        dout(10) << "Monitor activated us! Deactivating replay loop" << dendl;
        ceph_assert (state == MDSMap::STATE_REPLAY);
    } else {
      // did i just recover?
      // 从指定恢复入口进入客户端重放或活动阶段时先恢复后台工作。
      if ((is_active() || is_clientreplay()) &&
          (oldstate == MDSMap::STATE_CREATING ||
	   oldstate == MDSMap::STATE_REJOIN ||
	   oldstate == MDSMap::STATE_RECONNECT))
        recovery_done(oldstate);

      // 映射确认激活后才重发能力并建立静默代理。
      if (is_active()) {
        active_start();
      } else if (is_any_replay()) {
        // 首次进入任一重放模式均先检查故障隔离版本。
        replay_start();
      } else if (is_resolve()) {
        // 决议阶段处理跨秩未决操作和权威归属。
        resolve_start();
      } else if (is_reconnect()) {
        // 重连阶段由服务端接收客户端恢复信息。
        reconnect_start();
      } else if (is_rejoin()) {
	// 本秩开始重建缓存，联合发送另由集群阶段变化触发。
	rejoin_start();
      } else if (is_clientreplay()) {
        // 逐项推进客户端在故障前尚未完成的请求。
        clientreplay_start();
      } else if (is_creating()) {
        // 新分配的秩从空表和初始目录层次开始。
        boot_create();
      } else if (is_starting()) {
        // 已有秩正常启动时加载持久表，随后进入日志追加模式。
        boot_start();
      } else if (is_stopping()) {
        // 仅允许活动秩进入有序停止。
        ceph_assert(oldstate == MDSMap::STATE_ACTIVE);
        stopping_start();
      }
    }
  }

  // RESOLVE
  // is someone else newly resolving?
  // 从决议阶段起，表服务和跨秩决议都要跟踪参与者变化。
  if (state >= MDSMap::STATE_RESOLVE) {
    // recover snaptable
    // 只有表服务秩负责恢复快照表服务端的对端状态。
    if (mdsmap->get_tableserver() == whoami) {
      // 本秩首次跨过决议门槛时用完整参与集合启动表端恢复收尾。
      if (oldstate < MDSMap::STATE_RESOLVE) {
	set<mds_rank_t> s;
	// 收集已达到决议及后续阶段的秩。
	mdsmap->get_mds_set_lower_bound(s, MDSMap::STATE_RESOLVE);
	// 有未决事务且重新发出准备通知时须等参与秩确认，否则直接推进表端恢复。
	snapserver->finish_recovery(s);
      } else {
	set<mds_rank_t> old_set, new_set;
	// 已在服务时比较新旧集合，只补处理新加入或重启的对端。
	oldmap.get_mds_set_lower_bound(old_set, MDSMap::STATE_RESOLVE);
	mdsmap->get_mds_set_lower_bound(new_set, MDSMap::STATE_RESOLVE);
	for (const auto& r : new_set) {
	  // 排除本秩，避免给自己重复发送对端恢复通知。
	  if (r == whoami)
	    continue; // not me
	  // 新增或换代的对端先加入参与集合，表端已恢复时才立即补发同意回复和就绪通知。
	  if (!old_set.count(r) || restart.count(r)) {  // newly so?
	    snapserver->handle_mds_recovery(r);
	  }
	}
      }
    }

    // 首次进入联合决议或决议期间有重启时都要重新交换信息。
    if ((!oldmap.is_resolving() || !restart.empty()) && mdsmap->is_resolving()) {
      set<mds_rank_t> resolve;
      mdsmap->get_mds_set(resolve, MDSMap::STATE_RESOLVE);
      dout(10) << " resolve set is " << resolve << dendl;
      // 按新映射重算参与者，排除本秩。
      calc_recovery_set();
      // 存活的导入方核对源端声明及其边界，源端仍认领该子树就撤销未决导入，否则完成导入。
      mdcache->send_resolves();
    }
  }

  // REJOIN
  // is everybody finally rejoining?
  // 已达到重建阶段的秩才参与联合重建和对端发现恢复。
  if (state >= MDSMap::STATE_REJOIN) {
    // did we start?
    // 集群刚进入联合重建时统一发起缓存状态交换。
    if (!oldmap.is_rejoining() && mdsmap->is_rejoining())
      rejoin_joint_start();

    // did we finish?
    if (g_conf()->mds_dump_cache_after_rejoin &&
	oldmap.is_rejoining() && !mdsmap->is_rejoining())
      mdcache->dump_cache();      // for DEBUG only

    // 本秩先前已能参与重建或来自正常启动时，检查新增可用对端。
    if (oldstate >= MDSMap::STATE_REJOIN ||
	oldstate == MDSMap::STATE_STARTING) {
      // ACTIVE|CLIENTREPLAY|REJOIN => we can discover from them.
      set<mds_rank_t> olddis, dis;
      // 比较两版达到重建门槛的秩集合。
      oldmap.get_mds_set_lower_bound(olddis, MDSMap::STATE_REJOIN);
      mdsmap->get_mds_set_lower_bound(dis, MDSMap::STATE_REJOIN);
      bool send_rejoins = false;
      // 逐个筛选本秩以外新可用或已换代的对端。
      for (const auto& r : dis) {
	if (r == whoami)
	  continue; // not me
	if (!olddis.count(r) || restart.count(r)) {  // newly so?
	  // 重新推动因对端不可用而搁置的目录发现。
	  mdcache->kick_discovers(r);
	  // 同时重试需要向该对端查询的 inode 打开请求。
	  mdcache->kick_open_ino_peers(r);
	  // 记录有新对端可用，等本轮遍历结束再统一检查重建消息。
	  send_rejoins = true;
	}
      }
      // Retry OP_WEAK that was skipped while this peer was still below
      // rejoin. Only from rejoin, and only if an OP_WEAK was deferred:
      // an active rank can still be importing/exporting.
      // 只有本秩仍在重建时才补发等待发送的消息。
      if (send_rejoins && is_rejoin())
	mdcache->rejoin_send_rejoins_if_pending();
    }
  }

  // 集群从降级恢复且本秩至少已激活时唤醒整群等待者。
  if (oldmap.is_degraded() && !cluster_degraded && state >= MDSMap::STATE_ACTIVE) {
    dout(1) << "cluster recovered." << dendl;
    // 特殊秩键代表等待整个集群恢复。
    auto it = waiting_for_active_peer.find(MDS_RANK_NONE);
    if (it != waiting_for_active_peer.end()) {
      // 转移到就绪队列后删除旧桶，避免重复唤醒。
      queue_waiters(it->second);
      waiting_for_active_peer.erase(it);
    }
  }

  // did someone leave a "bootstrapping" state? We can't connect until then to
  // allow messenger "myname" updates.
  {
    // 遍历时暂存待删除键，保持当前等待表迭代有效。
    std::vector<mds_rank_t> erase;
    for (auto& [rank, queue] : waiting_for_bootstrapping_peer) {
      // 逐秩读取新图状态，判断能否重新尝试发送。
      auto state = mdsmap->get_state(rank);
      // 严格超过重放阶段才释放引导等待者。
      if (state > MDSMap::STATE_REPLAY) {
        queue_waiters(queue);
        erase.push_back(rank);
      }
    }
    // 在遍历结束后删除已经转移的等待队列。
    for (const auto& rank : erase) {
      waiting_for_bootstrapping_peer.erase(rank);
    }
  }
  // for testing...
  if (unlikely(g_conf().get_val<bool>("mds_connect_bootstrapping"))) {
    std::set<mds_rank_t> bootstrapping;
    mdsmap->get_mds_set(bootstrapping, MDSMap::STATE_REPLAY);
    mdsmap->get_mds_set(bootstrapping, MDSMap::STATE_CREATING);
    mdsmap->get_mds_set(bootstrapping, MDSMap::STATE_STARTING);
    for (const auto& rank : bootstrapping) {
      auto m = make_message<MMDSMap>(monc->get_fsid(), *mdsmap);
      send_message_mds(std::move(m), rank);
    }
  }

  // did someone go active?
  // 本秩在两版映射中均已达到客户端重放阶段才补发对端恢复通知。
  if (state >= MDSMap::STATE_CLIENTREPLAY &&
      oldstate >= MDSMap::STATE_CLIENTREPLAY) {
    set<mds_rank_t> oldactive, active;
    // 比较达到客户端重放门槛的新旧成员。
    oldmap.get_mds_set_lower_bound(oldactive, MDSMap::STATE_CLIENTREPLAY);
    mdsmap->get_mds_set_lower_bound(active, MDSMap::STATE_CLIENTREPLAY);
    for (const auto& r : active) {
      // 本秩的阶段由前面的状态入口处理。
      if (r == whoami)
	continue; // not me
      // 新达到门槛或同秩重启都需要唤醒等待该对端的操作。
      if (!oldactive.count(r) || restart.count(r))  // newly so?
	handle_mds_recovery(r);
    }
  }

  // 在可处理客户端工作或正在停机时清理刚停止的对端。
  if (is_clientreplay() || is_active() || is_stopping()) {
    // did anyone stop?
    set<mds_rank_t> oldstopped, stopped;
    // 比较两版已停止集合，避免重复清理。
    oldmap.get_stopped_mds_set(oldstopped);
    mdsmap->get_stopped_mds_set(stopped);
    for (const auto& r : stopped)
      if (oldstopped.count(r) == 0) {     // newly so?
	// 正常停止也可能留下迁移等待，交由迁移器按阶段收尾。
	mdcache->migrator->handle_mds_failure_or_stop(r);
	// 清除发往该秩的孤儿目录请求。
	mdcache->drop_stray_requests_to(r);
	// 表服务秩还需撤下停止对端的快照表协议状态。
	if (mdsmap->get_tableserver() == whoami)
	  snapserver->handle_mds_failure_or_stop(r);
      }
  }

  {
    // 从最小目标版本开始逐桶释放映射等待者。
    std::map<epoch_t,MDSContext::vec >::iterator p = waiting_for_mdsmap.begin();
    // 包含等于当前版本的桶，因此一次跨版本更新可唤醒多批重试。
    while (p != waiting_for_mdsmap.end() && p->first <= mdsmap->get_epoch()) {
      MDSContext::vec ls;
      // 先取走回调并删除原桶，避免同一批等待者重复入队。
      ls.swap(p->second);
      waiting_for_mdsmap.erase(p++);
      // 唤醒只表示版本条件满足，导出重试仍要核对事务号和映射中的目标集合。
      queue_waiters(ls);
    }
  }

  // 活动秩按当前存储视图更新能力屏障和日志缓存提示。
  if (is_active()) {
    // Before going active, set OSD epoch barrier to latest (so that
    // we don't risk handing out caps to clients with old OSD maps that
    // might not include barriers from the previous incarnation of this MDS)
    // 用当前存储映射版本覆盖前一实例可能遗留的隔离要求。
    set_osd_epoch_barrier(objecter->with_osdmap(
			    std::mem_fn(&OSDMap::get_epoch)));

    /* Now check if we should hint to the OSD that a read may follow */
    // 有跟随者可能很快读取新日志，取消写后可丢弃的缓存提示。
    if (mdsmap->has_standby_replay(whoami))
      mdlog->set_write_iohint(0);
    else
      // 无跟随者时提示存储层无需保留写入数据的缓存。
      mdlog->set_write_iohint(CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);
  }

  // 最大秩数变化后重新分配后台清理并发额度。
  if (oldmap.get_max_mds() != mdsmap->get_max_mds()) {
    purge_queue.update_op_limit(*mdsmap);
  }

  if (mdsmap->get_inline_data_enabled() && !oldmap.get_inline_data_enabled())
    dout(0) << "WARNING: inline_data support has been deprecated and will be removed in a future release" << dendl;

  // 让缓存对照新旧映射更新自身状态。
  mdcache->handle_mdsmap(*mdsmap, oldmap);

  if (metric_aggregator != nullptr) {
    metric_aggregator->notify_mdsmap(*mdsmap);
  }
  metrics_handler.notify_mdsmap(*mdsmap);

  // 降级时静默主节点注入全部取消请求，非活动秩则换用应答回调并异步重置已有代理。
  quiesce_cluster_update();
}

// 对端恢复后先修复缓存依赖，再调度等待该秩的回调。
void MDSRank::handle_mds_recovery(mds_rank_t who)
{
  dout(5) << "handle_mds_recovery mds." << who << dendl;

  // 让缓存先处理恢复带来的对端状态变化。
  mdcache->handle_mds_recovery(who);

  // 将等待者转入就绪队列并移除已消费的秩键。
  queue_waiters(waiting_for_active_peer[who]);
  waiting_for_active_peer.erase(who);
}

// 将对端失败传给缓存、快照表两端及巡检流程。
void MDSRank::handle_mds_failure(mds_rank_t who)
{
  // 自身状态由本地恢复流程接管，不能当成远端清理。
  if (who == whoami) {
    dout(5) << "handle_mds_failure for myself; not doing anything" << dendl;
    return;
  }
  dout(5) << "handle_mds_failure mds." << who << dendl;

  // 源端失效时，迁移器对 IMPORT_ACKING 保存边界待决议，对 IMPORT_FINISHING 直接完成导入。
  mdcache->handle_mds_failure(who);
  // 清除仍指向失效对端的孤儿目录请求。
  mdcache->drop_stray_requests_to(who);

  // 表服务秩回滚尚未回复该对端的准备操作，并从其他通知的确认集合中移除它。
  if (mdsmap->get_tableserver() == whoami)
    snapserver->handle_mds_failure_or_stop(who);

  // 快照客户端仅在表服务秩失效时清除就绪标志。
  snapclient->handle_mds_failure(who);

  scrubstack->handle_mds_failure(who);
}

// 同步命令共用末尾应答，异步操作移交完成回调后直接返回。
void MDSRankDispatcher::handle_asok_command(
  std::string_view command,
  const cmdmap_t& cmdmap,
  Formatter *f,
  const bufferlist &inbl,
  asok_finisher on_finish)
{
  int r = 0;
  CachedStackStringStream css;
  bufferlist outbl;
  dout(10) << __func__ << ": " << command << dendl;

  // 将异步刷新结果和错误说明保留到命令应答时。
  struct AsyncResponse : Context {
    // 应答时用调用方的格式化器写出本次结果。
    Formatter* f;
    // 保存发起方交出的应答函数。
    decltype(on_finish) do_respond;
    // 让日志清理各阶段能够追加错误详情。
    std::basic_ostringstream<char> ss;

    // 移动保存应答动作，允许命令分发先行返回。
    AsyncResponse(Formatter* f, decltype(on_finish)&& respond_action)
      : f(f), do_respond(std::forward<decltype(on_finish)>(respond_action)) {}

    // 即使刷新失败也把返回码与详细原因一同交还。
    void finish(int rc) override {
      f->open_object_section("result");
      f->dump_string("message", ss.view());
      f->dump_int("return_code", rc);
      f->close_section();

      bufferlist outbl;
      f->flush(outbl); /* even for errors, dump f */
      do_respond(rc, ss.view(), outbl);
    }
  };

  if (command == "dump_ops_in_flight") {
    if (!op_tracker.dump_ops_in_flight(f)) {
      *css << "op_tracker disabled; set mds_enable_op_tracker=true to enable";
    }
  } else if (command == "ops") {
    vector<string> flags;
    cmd_getval(cmdmap, "flags", flags);
    string path;
    cmd_getval(cmdmap, "path", path);
    std::unique_lock l(mds_lock, std::defer_lock);
    auto lambda = OpTracker::default_dumper;
    if (flags.size()) {
      /* use std::function if we actually want to capture flags someday */
      lambda = [](const TrackedOp& op, Formatter* f) {
        auto* req = dynamic_cast<const MDRequestImpl*>(&op);
        if (req) {
          req->dump_with_mds_lock(f);
        } else {
          op.dump_type(f);
        }
      };
      l.lock();
    }
    if (!path.empty()) {
      auto ff = JSONFormatterFile(path, false);
      if (!op_tracker.dump_ops_in_flight(&ff, false, {""}, false, lambda)) {
        *css << "op_tracker disabled; set mds_enable_op_tracker=true to enable";
      }
      f->open_object_section("result");
      f->dump_string("path", path);
      f->close_section();
    } else {
      if (!op_tracker.dump_ops_in_flight(f, false, {""}, false, lambda)) {
        *css << "op_tracker disabled; set mds_enable_op_tracker=true to enable";
      }
    }
  } else if (command == "op get") {
    vector<string> flags;
    cmd_getval(cmdmap, "flags", flags);

    std::string id;
    if(!cmd_getval(cmdmap, "id", id)) {
      *css << "malformed id";
      r = -EINVAL;
      goto out;
    }
    metareqid_t mrid;
    try {
      mrid = metareqid_t(id);
    } catch (const std::exception& e) {
      *css << "malformed id: " << e.what();
      r = -EINVAL;
      goto out;
    }

    auto dumper = OpTracker::default_dumper;
    if (flags.size()) {
      if (flags.size()) {
        /* use std::function if we actually want to capture flags someday */
        dumper = [](const TrackedOp& op, Formatter* f) {
          auto* req = dynamic_cast<const MDRequestImpl*>(&op);
          if (req) {
            req->dump_with_mds_lock(f);
          } else {
            op.dump_type(f);
          }
        };
      }
    }

    std::lock_guard l(mds_lock);
    if (!mdcache->have_request(mrid)) {
      *css << "request does not exist";
      r = -ENOENT;
      goto out;
    }
    auto mdr = mdcache->request_get(mrid);

    f->open_object_section("op");
    mdr->dump(ceph_clock_now(), f, dumper);
    f->close_section();
    r = 0;
  } else if (command == "op kill") {
    std::string id;
    if(!cmd_getval(cmdmap, "id", id)) {
      *css << "malformed id";
      r = -EINVAL;
      goto out;
    }
    metareqid_t mrid;
    try {
      mrid = metareqid_t(id);
    } catch (const std::exception& e) {
      *css << "malformed id: " << e.what();
      r = -EINVAL;
      goto out;
    }
    std::lock_guard l(mds_lock);
    if (!mdcache->have_request(mrid)) {
      *css << "request does not exist";
      r = -ENOENT;
      goto out;
    }
    auto mdr = mdcache->request_get(mrid);
    {
      f->open_object_section("result");
      f->dump_int("result", 0);
      f->dump_object("request", *mdr);
      f->close_section();
    }
    mdcache->request_kill(mdr);
    r = 0;
  } else if (command == "dump_blocked_ops") {
    if (!op_tracker.dump_ops_in_flight(f, true)) {
      *css << "op_tracker disabled; set mds_enable_op_tracker=true to enable";
    }
  } else if (command == "dump_blocked_ops_count") {
    if (!op_tracker.dump_ops_in_flight(f, true, {""}, true)) {
      *css << "op_tracker disabled; set mds_enable_op_tracker=true to enable";
    }
  } else if (command == "dump_historic_ops") {
    if (!op_tracker.dump_historic_ops(f)) {
      *css << "op_tracker disabled; set mds_enable_op_tracker=true to enable";
    }
  } else if (command == "dump_historic_ops_by_duration") {
    if (!op_tracker.dump_historic_ops(f, true)) {
      *css << "op_tracker disabled; set mds_enable_op_tracker=true to enable";
    }
  } else if (command == "dump_export_states") {
    std::lock_guard l(mds_lock);
    mdcache->migrator->dump_export_states(f);
  } else if (command == "osdmap barrier") {
    int64_t target_epoch = 0;
    bool got_val = cmd_getval(cmdmap, "target_epoch", target_epoch);

    if (!got_val) {
      *css << "no target epoch given";
      r = -EINVAL;
      goto out;
    }
    {
      std::lock_guard l(mds_lock);
      set_osd_epoch_barrier(target_epoch);
    }
    boost::system::error_code ec;
    dout(4) << __func__ << ": possibly waiting for OSD epoch " << target_epoch << dendl;
    objecter->wait_for_map(target_epoch, ceph::async::use_blocked[ec]);
  } else if (command == "session ls" ||
	     command == "client ls") {
    std::lock_guard l(mds_lock);
    bool cap_dump = false;
    std::vector<std::string> filter_args;
    cmd_getval(cmdmap, "cap_dump", cap_dump);
    cmd_getval(cmdmap, "filters", filter_args);

    SessionFilter filter;
    r = filter.parse(filter_args, css.get());
    if (r != 0) {
      goto out;
    }
    dump_sessions(filter, f, cap_dump);
  } else if (command == "session evict" ||
	     command == "client evict") {
    // 持主锁筛选会话并发起批量驱逐。
    std::lock_guard l(mds_lock);
    std::vector<std::string> filter_args;
    cmd_getval(cmdmap, "filters", filter_args);

    SessionFilter filter;
    // 筛选条件解析失败时直接返回参数错误，避免误选全部会话。
    r = filter.parse(filter_args, css.get());
    if (r != 0) {
      r = -EINVAL;
      goto out;
    }
    // 应答交给驱逐汇合回调，不能再走公共出口。
    evict_clients(filter, on_finish);
    return;
  } else if (command == "session kill") {
    std::string client_id;
    if (!cmd_getval(cmdmap, "client_id", client_id)) {
      *css << "Invalid client_id specified";
      r = -ENOENT;
      goto out;
    }
    // 单会话驱逐选择同步等待，内部会在等待期间临时释放主锁。
    std::lock_guard l(mds_lock);
    bool evicted = evict_client(strtol(client_id.c_str(), 0, 10), true,
        g_conf()->mds_session_blocklist_on_evict, *css);
    // 此命令把未能发起驱逐统一映射为找不到会话。
    if (!evicted) {
      dout(15) << css->strv() << dendl;
      r = -ENOENT;
    }
  } else if (command == "session config" ||
	     command == "client config") {
    int64_t client_id;
    std::string option;
    std::string value;

    cmd_getval(cmdmap, "client_id", client_id);
    cmd_getval(cmdmap, "option", option);
    bool got_value = cmd_getval(cmdmap, "value", value);

    // 在主锁内修改会话元数据，省略值表示删除该项。
    std::lock_guard l(mds_lock);
    r = config_client(client_id, !got_value, option, value, *css);
  } else if (command == "scrub start" ||
	     command == "scrub_start") {
    if (!is_active()) {
      *css << "MDS is not active";
      r = -EINVAL;
      goto out;
    }
    else if (whoami != 0) {
      *css << "Not rank 0";
      r = -EXDEV;
      goto out;
    }

    string path;
    string tag;
    vector<string> scrubop_vec;
    cmd_getval(cmdmap, "scrubops", scrubop_vec);
    cmd_getval(cmdmap, "path", path);
    cmd_getval(cmdmap, "tag", tag);

    finisher->queue(
      new LambdaContext(
	[this, on_finish, f, path, tag, scrubop_vec](int r) {
	  command_scrub_start(
	    f, path, tag, scrubop_vec,
	    new LambdaContext(
	      [on_finish](int r) {
		bufferlist outbl;
		on_finish(r, {}, outbl);
	      }));
	}));
    return;
  } else if (command == "scrub abort") {
    if (!is_active()) {
      *css << "MDS is not active";
      r = -EINVAL;
      goto out;
    }
    else if (whoami != 0) {
      *css << "Not rank 0";
      r = -EXDEV;
      goto out;
    }

    auto respond = new AsyncResponse(f, std::move(on_finish));
    finisher->queue(
      new LambdaContext(
        [this, respond](int r) {
          std::lock_guard l(mds_lock);
          scrubstack->scrub_abort(respond);
        }));
    return;
  } else if (command == "scrub pause") {
    if (!is_active()) {
      *css << "MDS is not active";
      r = -EINVAL;
      goto out;
    }
    else if (whoami != 0) {
      *css << "Not rank 0";
      r = -EXDEV;
      goto out;
    }

    auto respond = new AsyncResponse(f, std::move(on_finish));
    finisher->queue(
      new LambdaContext(
        [this, respond](int r) {
          std::lock_guard l(mds_lock);
          scrubstack->scrub_pause(respond);
        }));
    return;
  } else if (command == "scrub resume") {
    if (!is_active()) {
      *css << "MDS is not active";
      r = -EINVAL;
      goto out;
    }
    else if (whoami != 0) {
      *css << "Not rank 0";
      r = -EXDEV;
      goto out;
    }
    command_scrub_resume(f);
  } else if (command == "scrub status") {
    command_scrub_status(f);
  } else if (command == "scrub purge_status") {
    if (whoami != 0) {
      *css << "Not rank 0";
      r = -EXDEV;
      goto out;
    }
    string tag;
    cmd_getval(cmdmap, "tag", tag);
    command_scrub_purge_status(tag);
  } else if (command == "tag path") {
    if (whoami != 0) {
      *css << "Not rank 0";
      r = -EXDEV;
      goto out;
    }
    string path;
    cmd_getval(cmdmap, "path", path);
    string tag;
    cmd_getval(cmdmap, "tag", tag);
    command_tag_path(f, path, tag);
  } else if (command == "flush_path") {
    string path;
    cmd_getval(cmdmap, "path", path);

    // 持锁发起目录项刷新，由异步上下文返回结果。
    std::lock_guard l(mds_lock);
    mdcache->flush_dentry(path, new AsyncResponse(f, std::move(on_finish)));
    return;
  } else if (command == "flush journal") {
    // 应答上下文同时持有错误流，生命周期覆盖日志刷新各阶段。
    auto respond = new AsyncResponse(f, std::move(on_finish));
    C_Flush_Journal* flush_journal = new C_Flush_Journal(mdcache, mdlog, this, &respond->ss, respond);

    // 持锁核对只读和活动状态，早退也可能在当前调用栈完成应答。
    std::lock_guard locker(mds_lock);
    flush_journal->send();
    return;
  } else if (command == "get subtrees") {
    command_get_subtrees(f);
  } else if (command == "export dir") {
    string path;
    // 路径和目标秩缺一不可，参数错误直接走公共应答。
    if(!cmd_getval(cmdmap, "path", path)) {
      *css << "malformed path";
      r = -EINVAL;
      goto out;
    }
    int64_t rank;
    // 未指定目标时不自动选择迁移目的地。
    if(!cmd_getval(cmdmap, "rank", rank)) {
      *css << "malformed rank";
      r = -EINVAL;
      goto out;
    }
    // 迁移入口的返回码写入结果对象，外层命令不等待迁移协议结束。
    command_export_dir(f, path, (mds_rank_t)rank);
  } else if (command == "dump cache") {
    std::lock_guard l(mds_lock);
    int64_t timeout = 0;
    cmd_getval(cmdmap, "timeout", timeout);
    auto mds_beacon_interval = g_conf().get_val<double>("mds_beacon_interval");
    if (timeout <= 0)
      timeout = mds_beacon_interval / 2;
    else if (timeout > mds_beacon_interval)
      timeout = mds_beacon_interval;
    string path;
    if (!cmd_getval(cmdmap, "path", path)) {
      r = mdcache->dump_cache(f, timeout);
    } else {
      r = mdcache->dump_cache(path, timeout);
    }
  } else if (command == "cache drop") {
    // 默认零秒表示召回阶段不设总时限。
    int64_t timeout = 0;
    cmd_getval(cmdmap, "timeout", timeout);
    // 把缓存回收移到完成线程启动，最终回调负责应答。
    finisher->queue(
      new LambdaContext(
	[this, on_finish, f, timeout](int r) {
	  command_cache_drop(
	    timeout, f,
	    new LambdaContext(
	      [on_finish](int r) {
		bufferlist outbl;
		on_finish(r, {}, outbl);
	      }));
	}));
    return;
  } else if (command == "cache status") {
    std::lock_guard l(mds_lock);
    mdcache->cache_status(f);
  } else if (command == "quiesce path") {
    // 移交应答函数，由路径静默入口决定立即回复还是等待。
    command_quiesce_path(f, cmdmap, std::move(on_finish));
    return;
  } else if (command == "lock path") {
    command_lock_path(f, cmdmap, std::move(on_finish));
    return;
  } else if (command == "dump tree") {
    command_dump_tree(cmdmap, *css, f);
  } else if (command == "dump loads") {
    std::lock_guard l(mds_lock);
    int64_t depth = -1;
    bool got = cmd_getval(cmdmap, "depth", depth);
    if (!got || depth < 0) {
      dout(10) << "no depth limit when dirfrags dump_load" << dendl;
    }
    r = balancer->dump_loads(f, depth);
  } else if (command == "dump snaps") {
    std::lock_guard l(mds_lock);
    string server;
    cmd_getval(cmdmap, "server", server);
    if (server == "--server") {
      if (mdsmap->get_tableserver() == whoami) {
	snapserver->dump(f);
      } else {
	r = -EXDEV;
	*css << "Not snapserver";
      }
    } else {
      r = snapclient->dump_cache(f);
    }
  } else if (command == "force_readonly") {
    std::lock_guard l(mds_lock);
    // 在主锁内强制缓存进入只读模式。
    mdcache->force_readonly();
  } else if (command == "dirfrag split") {
    command_dirfrag_split(cmdmap, *css);
  } else if (command == "dirfrag merge") {
    command_dirfrag_merge(cmdmap, *css);
  } else if (command == "dirfrag ls") {
    command_dirfrag_ls(cmdmap, *css, f);
  } else if (command == "openfiles ls") {
    command_openfiles_ls(f);
  } else if (command == "dump inode") {
    command_dump_inode(f, cmdmap, *css);
  } else if (command == "dump dir") {
    command_dump_dir(f, cmdmap, *css);
  } else if (command == "damage ls") {
    std::lock_guard l(mds_lock);
    damage_table.dump(f);
  } else if (command == "damage rm") {
    std::lock_guard l(mds_lock);
    damage_entry_id_t id = 0;
    if (!cmd_getval(cmdmap, "damage_id", (int64_t&)id)) {
      r = -EINVAL;
      goto out;
    }
    damage_table.erase(id);
  } else if (command == "quiesce db") {
    // 集群静默操作由数据库请求路径负责完成应答。
    command_quiesce_db(cmdmap, on_finish);
    return;
  } else if (command == "dump stray") {
    dout(10) << "dump_stray start" <<  dendl;
    // the context is a wrapper for formatter to be used while scanning stray dir
    auto ctx = new MDCache::C_MDS_DumpStrayDirCtx(mdcache, f, on_finish);
    std::lock_guard l(mds_lock);
    mdcache->stray_status(ctx);
    return;
  } else if (command == "dump phase times") {
    /* deliberately without mds_lock: the whole point is to report how busy
     * the lock is, and taking it here would both perturb that and block on
     * whatever phase we are trying to measure */
    phase_tracker.dump(f);
  } else if (command == "dump qos") {
    std::lock_guard l(mds_lock);
    mds_dmclock_scheduler->dump(f);
  } else if (command == "qos set") {
    std::lock_guard l(mds_lock);
    mds_dmclock_scheduler->process_asok_qos_set(cmdmap, *css, f);
  } else if (command == "qos rm") {
    std::lock_guard l(mds_lock);
    mds_dmclock_scheduler->process_asok_qos_rm(cmdmap, *css, f);
  } else if (command == "qos get") {
    std::lock_guard l(mds_lock);
    mds_dmclock_scheduler->process_asok_qos_get(cmdmap, *css, f);
  } else if (command == "quarantine enable") {
    // 隔离启用先由权威秩核对子卷根，内部请求成功后仍须等跟踪器汇合撤权工作。
    command_quarantine_dir(cmdmap, std::move(on_finish), QUARANTINE_ADD);
    return;
  } else if (command == "quarantine disable") {
    // 解除隔离也按子卷根登记跟踪器，同一根已有未完成操作时返回忙。
    command_quarantine_dir(cmdmap, std::move(on_finish), QUARANTINE_DEL);
    return;
  } else {
    r = -ENOSYS;
  }
out:
  // 同步操作和参数检查错误在此统一返回。
  on_finish(r, css->str(), outbl);
}

/**
 * This function drops the mds_lock, so don't do anything with
 * MDSRank after calling it (we could have gone into shutdown): just
 * send your result back to the calling client and finish.
 */
// 按筛选条件收集客户端，所有驱逐子回调汇合后应答。
void MDSRankDispatcher::evict_clients(
  const SessionFilter &filter,
  asok_finisher on_finish)
{
  bufferlist outbl;
  // 两种日志重放阶段都不允许更改会话，通知调用方稍后重试。
  if (is_any_replay()) {
    on_finish(-EAGAIN, "MDS is replaying log", outbl);
    return;
  }

  std::vector<Session*> victims;
  const auto& sessions = sessionmap.get_sessions();
  // 先遍历并收集目标，避免驱逐动作改变当前会话表。
  for (const auto& p : sessions)  {
    // 跳过元数据服务等非客户端实体。
    if (!p.first.is_client()) {
      continue;
    }

    Session *s = p.second;

    // 过滤器需要重连状态时向服务端查询。
    if (filter.match(*s, std::bind(&Server::waiting_for_reconnect, server,
				   std::placeholders::_1))) {
      victims.push_back(s);
    }
  }

  dout(20) << __func__ << " matched " << victims.size() << " sessions" << dendl;

  // 无匹配项视为成功，无需等待异步完成。
  if (victims.empty()) {
    on_finish(0, "no hosts match", outbl);
    return;
  }

  // 最后一个子任务完成后把汇合结果传给原命令。
  C_GatherBuilder gather(g_ceph_context,
			 new LambdaContext([on_finish](int r) {
					     bufferlist bl;
					     on_finish(r, {}, bl);
					   }));
  // 逐会话发起非阻塞驱逐，是否封禁地址沿用配置。
  for (const auto s : victims) {
    CachedStackStringStream css;
    evict_client(s->get_client().v, false,
                 g_conf()->mds_session_blocklist_on_evict, *css, gather.new_sub());
  }
  // 全部子回调登记后才激活汇合点。
  gather.activate();
}

void MDSRankDispatcher::dump_sessions(const SessionFilter &filter, Formatter *f, bool cap_dump) const
{
  // Dump sessions, decorated with recovery/replay status
  f->open_array_section("sessions");
  for (auto& [name, s] : sessionmap.get_sessions()) {
    if (!name.is_client()) {
      continue;
    }

    if (!filter.match(*s, std::bind(&Server::waiting_for_reconnect, server, std::placeholders::_1))) {
      continue;
    }

    f->open_object_section("session");
    s->dump(f, cap_dump);
    f->close_section();
  }
  f->close_section(); // sessions
}

void MDSRank::command_scrub_start(Formatter *f,
                                  std::string_view path, std::string_view tag,
                                  const vector<string>& scrubop_vec, Context *on_finish)
{
  bool force = false;
  bool recursive = false;
  bool repair = false;
  bool scrub_mdsdir = false;
  for (auto &op : scrubop_vec) {
    if (op == "force")
      force = true;
    else if (op == "recursive")
      recursive = true;
    else if (op == "repair")
      repair = true;
    else if (op == "scrub_mdsdir" && path == "/")
      scrub_mdsdir = true;
  }

  std::lock_guard l(mds_lock);
  mdcache->enqueue_scrub(path, tag, force, recursive, repair, scrub_mdsdir,
                         f, on_finish);
  // scrub_dentry() finishers will dump the data for us; we're done!
}

void MDSRank::command_tag_path(Formatter *f,
    std::string_view path, std::string_view tag)
{
  C_SaferCond scond;
  {
    std::lock_guard l(mds_lock);
    mdcache->enqueue_scrub(path, tag, true, true, false, false, f, &scond);
  }
  scond.wait();
}

void MDSRank::command_scrub_resume(Formatter *f) {
  std::lock_guard l(mds_lock);
  int r = scrubstack->scrub_resume();

  f->open_object_section("result");
  f->dump_int("return_code", r);
  f->close_section();
}

void MDSRank::command_scrub_status(Formatter *f) {
  std::lock_guard l(mds_lock);
  scrubstack->scrub_status(f);
}

void MDSRank::command_scrub_purge_status(std::string_view tag) {
  std::lock_guard l(mds_lock);
  scrubstack->purge_scrub_counters(tag);
}

void MDSRank::command_get_subtrees(Formatter *f)
{
  ceph_assert(f != NULL);
  std::lock_guard l(mds_lock);

  std::vector<CDir*> subtrees;
  mdcache->get_subtrees(subtrees);

  f->open_array_section("subtrees");
  for (const auto& dir : subtrees) {
    f->open_object_section("subtree");
    {
      f->dump_bool("is_auth", dir->is_auth());
      f->dump_int("auth_first", dir->get_dir_auth().first);
      f->dump_int("auth_second", dir->get_dir_auth().second); {
	mds_rank_t export_pin = dir->inode->get_export_pin(false);
	f->dump_int("export_pin", export_pin >= 0 ? export_pin : -1);
	f->dump_bool("distributed_ephemeral_pin", export_pin == MDS_RANK_EPHEMERAL_DIST);
	f->dump_bool("random_ephemeral_pin", export_pin == MDS_RANK_EPHEMERAL_RAND);
	f->dump_string("bal_rank_mask", dir->inode->get_bal_rank_mask_from_xattrs());
      }
      f->dump_int("export_pin_target", dir->get_export_pin(false));
      f->open_object_section("dir");
      dir->dump(f);
      f->close_section();
    }
    f->close_section();
  }
  f->close_section();
}


// 返回本地导出入口的检查结果，迁移协议有独立完成路径。
void MDSRank::command_export_dir(Formatter *f,
    std::string_view path,
    mds_rank_t target)
{
  int r = _command_export_dir(path, target);
  f->open_object_section("results");
  f->dump_int("return_code", r);
  f->close_section(); // results
}

// 仅允许把本秩缓存中具有权威的根分片交给其他在线成员。
int MDSRank::_command_export_dir(
    std::string_view path,
    mds_rank_t target)
{
  // 忽略末尾分隔符后按缓存路径查找目录。
  auto fp = filepath(path, {.drop_trailing = true});

  // 在同一主锁范围内核对目标和本地权威，避免映射切换穿插其间。
  std::lock_guard l(mds_lock);

  // 排除自身、离线秩和已不在成员集合中的目标。
  if (target == whoami || !mdsmap->is_up(target) || !mdsmap->is_in(target)) {
    derr << "bad MDS target " << target << dendl;
    return -ENOENT;
  }

  // 只遍历已有缓存，未命中时不发起远端加载。
  CInode *in = mdcache->cache_traverse(fp);
  // 此处找不到路径也可能只是本秩未缓存该 inode。
  if (!in) {
    derr << "bad path '" << path << "'" << dendl;
    return -ENOENT;
  }
  // 只取空前缀对应的目录分片，不遍历已拆分的所有叶分片。
  CDir *dir = in->get_dirfrag(frag_t());
  // 缺少该分片或本地无权威均返回参数错误。
  if (!dir || !(dir->is_auth())) {
    derr << "bad export_dir path dirfrag frag_t() or dir not auth" << dendl;
    return -EINVAL;
  }

  // 迁移器还会拒绝静默或隔离中的目录，即便这里返回零也可能尚未开始导出。
  mdcache->migrator->export_dir(dir, target);
  return 0;
}

void MDSRank::command_dump_tree(const cmdmap_t &cmdmap, std::ostream &ss, Formatter *f) 
{
  std::string path;
  cmd_getval(cmdmap, "path", path);
  std::string root;
  cmd_getval(cmdmap, "root", root);
  int64_t depth;
  if (!cmd_getval(cmdmap, "depth", depth)) {
    depth = -1;
  }
  if (root.empty()) {
    root = "/";
  }

  auto dump = [&](Formatter *f) {
    auto fp = filepath(root, {.drop_trailing = true});
    std::lock_guard l(mds_lock);
    CInode *in = mdcache->cache_traverse(fp);
    if (!in) {
      ss << "inode for path '" << fp << "' is not in cache";
      return;
    }
    f->open_array_section("inodes");
    mdcache->dump_tree(in, 0, depth, f);
    f->close_section();
  };

  if (!path.empty()) {
    auto ff = JSONFormatterFile(path, false);
    dump(&ff);
    f->open_object_section("result");
    f->dump_string("path", path);
    f->close_section();
  } else {
    dump(f);
  }
}

// 根据路径和分片标识查找本地可操作的权威目录分片。
CDir *MDSRank::_command_dirfrag_get(
    const cmdmap_t &cmdmap,
    std::ostream &ss)
{
  std::string path;
  bool got = cmd_getval(cmdmap, "path", path);
  // 缺少路径时无法定位所属 inode。
  if (!got) {
    ss << "missing path argument";
    return NULL;
  }

  std::string frag_str;
  // 分片标识必须显式给出，不默认选取根分片。
  if (!cmd_getval(cmdmap, "frag", frag_str)) {
    ss << "missing frag argument";
    return NULL;
  }

  auto fp = filepath(path, {.drop_trailing = true});
  // 只在缓存中定位目录，失败时不触发加载。
  CInode *in = mdcache->cache_traverse(fp);
  if (!in) {
    // TODO really we should load something in if it's not in cache,
    // but the infrastructure is harder, and we might still be unable
    // to act on it if someone else is auth.
    ss << "directory '" << path << "' inode not in cache";
    return NULL;
  }

  frag_t fg;

  // 将分片前缀解析失败与分片未缓存分开报告。
  if (!fg.parse(frag_str.c_str())) {
    ss << "frag " << frag_str << " failed to parse";
    return NULL;
  }

  // 在目标 inode 下查找指定前缀的分片。
  CDir *dir = in->get_dirfrag(fg);
  if (!dir) {
    ss << "frag " << in->ino() << "/" << fg << " not in cache ("
          "use `dirfrag ls` to see if it should exist)";
    return NULL;
  }

  // 即使本地有副本，也只允许权威秩受理分裂。
  if (!dir->is_auth()) {
    ss << "frag " << dir->dirfrag() << " not auth (auth = "
       << dir->authority() << ")";
    return NULL;
  }

  return dir;
}

// 在主锁下校验新增前缀位数和分片权威后发起分裂。
bool MDSRank::command_dirfrag_split(
    cmdmap_t cmdmap,
    std::ostream &ss)
{
  std::lock_guard l(mds_lock);
  int64_t by = 0;
  // 缺少位数或位数非正均不提交操作。
  if (!cmd_getval(cmdmap, "bits", by)) {
    ss << "missing bits argument";
    return false;
  }

  if (by <= 0) {
    ss << "must split by >0 bits";
    return false;
  }

  // 复用缓存定位与本地权威检查。
  CDir *dir = _command_dirfrag_get(cmdmap, ss);
  if (!dir) {
    return false;
  }

  // 把新增的位数交给缓存层，不在此等待分裂提交。
  mdcache->split_dir(dir, by);

  return true;
}

// 合并按目录 inode 与目标前缀发起，无需先找到同名前缀的叶分片。
bool MDSRank::command_dirfrag_merge(
    cmdmap_t cmdmap,
    std::ostream &ss)
{
  // 持主锁保持路径查找与合并发起期间目录结构一致。
  std::lock_guard l(mds_lock);
  std::string path;
  bool got = cmd_getval(cmdmap, "path", path);
  // 未给路径时无法确定要合并的目录。
  if (!got) {
    ss << "missing path argument";
    return false;
  }

  std::string frag_str;
  // 未给分片前缀时无法确定合并范围。
  if (!cmd_getval(cmdmap, "frag", frag_str)) {
    ss << "missing frag argument";
    return false;
  }

  auto fp = filepath(path, {.drop_trailing = true});
  // 目录必须已在本秩缓存中。
  CInode *in = mdcache->cache_traverse(fp);
  if (!in) {
    ss << "directory '" << path << "' inode not in cache";
    return false;
  }

  frag_t fg;
  // 只有可解析的前缀才交给缓存执行合并。
  if (!fg.parse(frag_str.c_str())) {
    ss << "frag " << frag_str << " failed to parse";
    return false;
  }

  // 返回值表示已调用合并入口，未等待异步结果。
  mdcache->merge_dir(in, fg);

  return true;
}

bool MDSRank::command_dirfrag_ls(
    cmdmap_t cmdmap,
    std::ostream &ss,
    Formatter *f)
{
  std::lock_guard l(mds_lock);
  std::string path;
  bool got = cmd_getval(cmdmap, "path", path);
  if (!got) {
    ss << "missing path argument";
    return false;
  }

  auto fp = filepath(path, {.drop_trailing = true});
  CInode *in = mdcache->cache_traverse(fp);
  if (!in) {
    ss << "directory inode not in cache";
    return false;
  }

  f->open_array_section("frags");
  frag_vec_t leaves;
  // NB using get_leaves_under instead of get_dirfrags to give
  // you the list of what dirfrags may exist, not which are in cache
  in->dirfragtree.get_leaves_under(frag_t(), leaves);
  for (const auto& leaf : leaves) {
    f->open_object_section("frag");
    f->dump_int("value", leaf.value());
    f->dump_int("bits", leaf.bits());
    CachedStackStringStream css;
    *css << std::hex << leaf.value() << "/" << std::dec << leaf.bits();
    f->dump_string("str", css->strv());
    f->close_section();
  }
  f->close_section();

  return true;
}

void MDSRank::command_openfiles_ls(Formatter *f) 
{
  std::lock_guard l(mds_lock);
  mdcache->dump_openfiles(f);
}

// 用一次性应答函数衔接路径静默的即时返回与后续完成。
class C_MDS_QuiescePathCommand : public MDCache::C_MDS_QuiescePath {
public:
  // 复用缓存静默上下文保存内部请求及静默进度。
  C_MDS_QuiescePathCommand(MDCache* cache) : C_MDS_QuiescePath(cache) {}
  // 两条完成路径都先移走应答函数，迟到的调用不重复回复。
  void finish(int rc) override {
    if (auto fin = std::move(finish_once)) {
      fin(rc, *this);
    }
  }
  // 此函数只负责命令应答，内部静默请求可以继续存活。
  std::function<void(int, C_MDS_QuiescePathCommand const&)> finish_once;
};

// 按等待选项决定返回当前请求状态还是等缓存回调。
void MDSRank::command_quiesce_path(Formatter* f, const cmdmap_t& cmdmap, asok_finisher on_finish)
{
  std::string path;
  // 缺少路径直接报参数错误，不分配内部请求。
  if (!cmd_getval(cmdmap, "path", path)) {
    bufferlist bl;
    on_finish(-EINVAL, "missing path", bl);
    return;
  }

  // 默认不等待静默完成。
  bool await = cmd_getval_or<bool>(cmdmap, "await", false);

  C_SaferCond cond;
  // 将内部请求与应答逻辑绑定到同一静默上下文。
  auto* quiesce_ctx = new C_MDS_QuiescePathCommand(mdcache);

  // 保存应答函数，执行时读取该请求当时的操作和静默状态。
  quiesce_ctx->finish_once = [f, respond = std::move(on_finish)](int cephrc, C_MDS_QuiescePathCommand const& cmd) {
    f->open_object_section("response");
    f->dump_object("op", *cmd.mdr);
    f->dump_object("state", *cmd.qs);
    f->close_section();

    bufferlist bl;
    // need to do this manually, because the default asok
    // on_finish handler doesn't flush the formatter for rc < 0
    f->flush(bl);
    // 负错误码转为宿主系统编号，非负结果保持原值。
    auto rc = cephrc < 0 ? -ceph_to_hostos_errno(-cephrc) : cephrc;
    respond(rc, "", bl);
  };

  // 持主锁覆盖提交和回调存活检查，避免异步完成在两者间释放上下文。
  std::lock_guard l(mds_lock);

  // 缓存可能在分发内部请求时就完成并销毁回调。
  auto mdr = mdcache->quiesce_path(filepath(path), quiesce_ctx, f);

  // This is a little ugly, apologies.
  // We should still be under the mds lock for this test to be valid.
  // MDCache will delete the quiesce_ctx if it manages  
  // so we are testing the `mdr->internal_op_finish` to see if that has happend
  // 仅在无需等待且请求仍挂有完成上下文时主动回复。
  if (!await && mdr && mdr->internal_op_finish) {
    // 确认挂接的仍是本次上下文，避免访问已被替换的对象。
    ceph_assert(mdr->internal_op_finish == quiesce_ctx);
    // 尚无结果时用零回复当前进度，此调用不销毁内部完成上下文。
    quiesce_ctx->finish(mdr->result.value_or(0));
  }
}

void MDSRank::command_lock_path(Formatter* f, const cmdmap_t& cmdmap, asok_finisher on_finish)
{
  std::string path;

  if (!cmd_getval(cmdmap, "path", path)) {
    bufferlist bl;
    on_finish(-EINVAL, "missing path", bl);
    return;
  }

  MDCache::LockPathConfig config;

  cmd_getval(cmdmap, "locks", config.locks);
  config.ap_dont_block = cmd_getval_or<bool>(cmdmap, "ap_dont_block", false);
  config.ap_freeze = cmd_getval_or<bool>(cmdmap, "ap_freeze", false);
  config.fpath = filepath(path);
  if (double lifetime; cmd_getval(cmdmap, "lifetime", lifetime)) {
    using std::chrono::duration_cast;
    config.lifetime = duration_cast<MDCache::LockPathConfig::Lifetime>(std::chrono::duration<double>(lifetime));
  }
  bool await = cmd_getval_or<bool>(cmdmap, "await", false);

  auto respond = [f, on_finish=std::move(on_finish)](MDRequestRef const& req) {
    f->open_object_section("response");
    req->dump_with_mds_lock(f);
    f->close_section();

    bufferlist bl;
    // need to do this manually, because the default asock
    // on_finish handler doesn't flush the formatter for rc < 0
    f->flush(bl);
    auto cephrc = req->result.value_or(0); // SUCCESS makes more sense for this API than EINPROGRESS
    auto rc = cephrc < 0 ? -ceph_to_hostos_errno(-cephrc) : cephrc;
    on_finish(rc, "", bl);
  };

  {
    std::lock_guard l(mds_lock);
    if (await) {
      mdcache->lock_path(std::move(config), std::move(respond));
    } else {
      auto mdr = mdcache->lock_path(std::move(config));
      // respond at once
      respond(mdr);
    }
  }
}

void MDSRank::command_dump_inode(Formatter *f, const cmdmap_t &cmdmap, std::ostream &ss)
{
  std::lock_guard l(mds_lock);
  int64_t number;
  bool got = cmd_getval(cmdmap, "number", number);
  if (!got) {
    ss << "missing inode number";
    return;
  }
  
  bool success = mdcache->dump_inode(f, number);
  if (!success) {
    ss << "dump inode failed, wrong inode number or the inode is not cached";
  }
}

void MDSRank::command_dump_dir(Formatter *f, const cmdmap_t &cmdmap, std::ostream &ss)
{
  std::lock_guard l(mds_lock);
  std::string path;
  bool got = cmd_getval(cmdmap, "path", path);
  if (!got) {
    ss << "missing path argument";
    return;
  }

  bool dentry_dump = false;
  cmd_getval(cmdmap, "dentry_dump", dentry_dump);

  auto fp = filepath(path, {.drop_trailing = true});
  CInode *in = mdcache->cache_traverse(fp);
  if (!in) {
    ss << "directory inode not in cache";
    return;
  }

  f->open_array_section("dirs");
  frag_vec_t leaves;
  in->dirfragtree.get_leaves_under(frag_t(), leaves);
  for (const auto& leaf : leaves) {
    CDir *dir = in->get_dirfrag(leaf);
    if (dir) {
      mdcache->dump_dir(f, dir, dentry_dump);
    } else {
      f->open_object_section("frag");
      f->dump_stream("frag") << leaf;
      f->dump_string("status", "dirfrag not in cache");
      f->close_section();
    }
  }
  f->close_section();
}

void MDSRank::dump_status(Formatter *f) const
{
  f->dump_string("fs_name", std::string(mdsmap->get_fs_name()));
  if (state == MDSMap::STATE_REPLAY ||
      state == MDSMap::STATE_STANDBY_REPLAY) {
    mdlog->dump_replay_status(f);
  } else if (state == MDSMap::STATE_RESOLVE) {
    mdcache->dump_resolve_status(f);
  } else if (state == MDSMap::STATE_RECONNECT) {
    server->dump_reconnect_status(f);
  } else if (state == MDSMap::STATE_REJOIN) {
    mdcache->dump_rejoin_status(f);
  } else if (state == MDSMap::STATE_CLIENTREPLAY) {
    dump_clientreplay_status(f);
  }
  f->dump_float("rank_uptime", get_uptime().count());
}

void MDSRank::dump_clientreplay_status(Formatter *f) const
{
  f->open_object_section("clientreplay_status");
  f->dump_unsigned("clientreplay_queue", replay_queue.size());
  f->dump_unsigned("active_replay", mdcache->get_num_client_requests());
  f->close_section();
}

void MDSRankDispatcher::update_log_config()
{
  auto parsed_options = clog->parse_client_options(g_ceph_context);
  dout(10) << __func__ << " log_to_monitors " << parsed_options.log_to_monitors << dendl;
}

void MDSRank::create_logger()
{
  dout(10) << "create_logger" << dendl;
  {
    PerfCountersBuilder mds_plb(g_ceph_context, "mds", l_mds_first, l_mds_last);

    // super useful (high prio) perf stats
    mds_plb.add_u64_counter(l_mds_request, "request", "Requests", "req",
                            PerfCountersBuilder::PRIO_CRITICAL);
    mds_plb.add_time_avg(l_mds_reply_latency, "reply_latency", "Reply latency", "rlat",
                         PerfCountersBuilder::PRIO_CRITICAL);
    mds_plb.add_u64(l_mds_inodes, "inodes", "Inodes", "inos",
                    PerfCountersBuilder::PRIO_CRITICAL);
    mds_plb.add_u64_counter(l_mds_forward, "forward", "Forwarding request", "fwd",
                            PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64(l_mds_caps, "caps", "Capabilities", "caps",
                    PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mds_exported_inodes, "exported_inodes", "Exported inodes",
                            "exi", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mds_imported_inodes, "imported_inodes", "Imported inodes",
                            "imi", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mds_slow_reply, "slow_reply", "Slow replies", "slr",
                              PerfCountersBuilder::PRIO_INTERESTING);

    // caps msg stats
    mds_plb.add_u64_counter(l_mdss_handle_client_caps, "handle_client_caps",
                           "Client caps msg", "hcc", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_handle_client_caps_dirty, "handle_client_caps_dirty",
                           "Client dirty caps msg", "hccd", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_handle_client_cap_release, "handle_client_cap_release",
                           "Client cap release msg", "hccr", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_process_request_cap_release, "process_request_cap_release",
                           "Process request cap release", "prcr", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_ceph_cap_op_revoke, "ceph_cap_op_revoke",
                           "Revoke caps", "crev", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_ceph_cap_op_grant, "ceph_cap_op_grant",
                           "Grant caps", "cgra", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_ceph_cap_op_trunc, "ceph_cap_op_trunc",
                           "caps truncate notify", "ctru", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_ceph_cap_op_flushsnap_ack, "ceph_cap_op_flushsnap_ack",
                           "caps truncate notify", "cfsa", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_ceph_cap_op_flush_ack, "ceph_cap_op_flush_ack",
                           "caps truncate notify", "cfa", PerfCountersBuilder::PRIO_INTERESTING);
    mds_plb.add_u64_counter(l_mdss_handle_inode_file_caps, "handle_inode_file_caps",
                           "Inter mds caps msg", "hifc", PerfCountersBuilder::PRIO_INTERESTING);

    // useful dir/inode/subtree stats
    mds_plb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
    mds_plb.add_u64(l_mds_root_rfiles, "root_rfiles", "root inode rfiles");
    mds_plb.add_u64(l_mds_root_rbytes, "root_rbytes", "root inode rbytes");
    mds_plb.add_u64(l_mds_root_rsnaps, "root_rsnaps", "root inode rsnaps");
    mds_plb.add_u64_counter(l_mds_dir_fetch_complete,
			    "dir_fetch_complete", "Fetch complete dirfrag");
    mds_plb.add_u64_counter(l_mds_dir_fetch_keys,
			    "dir_fetch_keys", "Fetch keys from dirfrag");
    mds_plb.add_u64_counter(l_mds_dir_fetch_background,
			    "dir_fetch_background", "Background full dirfrag prefetch");
    mds_plb.add_u64_counter(l_mds_dir_commit, "dir_commit", "Directory commit");
    mds_plb.add_u64_counter(l_mds_dir_split, "dir_split", "Directory split");
    mds_plb.add_u64_counter(l_mds_dir_merge, "dir_merge", "Directory merge");
    mds_plb.add_u64(l_mds_inodes_pinned, "inodes_pinned", "Inodes pinned");
    mds_plb.add_u64(l_mds_inodes_expired, "inodes_expired", "Inodes expired");
    mds_plb.add_u64(l_mds_inodes_with_caps, "inodes_with_caps",
                    "Inodes with capabilities");
    mds_plb.add_u64(l_mds_subtrees, "subtrees", "Subtrees");
    mds_plb.add_u64(l_mds_load_cent, "load_cent", "Load per cent");
    mds_plb.add_u64_counter(l_mds_openino_dir_fetch, "openino_dir_fetch",
                            "OpenIno incomplete directory fetchings");

    // low prio stats
    mds_plb.set_prio_default(PerfCountersBuilder::PRIO_DEBUGONLY);
    mds_plb.add_u64_counter(l_mds_reply, "reply", "Replies");
    mds_plb.add_u64(l_mds_inodes_top, "inodes_top", "Inodes on top");
    mds_plb.add_u64(l_mds_inodes_bottom, "inodes_bottom", "Inodes on bottom");
    mds_plb.add_u64(
      l_mds_inodes_pin_tail, "inodes_pin_tail", "Inodes on pin tail");
    mds_plb.add_u64_counter(l_mds_traverse, "traverse", "Traverses");
    mds_plb.add_u64_counter(l_mds_traverse_hit, "traverse_hit", "Traverse hits");
    mds_plb.add_u64_counter(l_mds_traverse_forward, "traverse_forward",
                            "Traverse forwards");
    mds_plb.add_u64_counter(l_mds_traverse_discover, "traverse_discover",
                            "Traverse directory discovers");
    mds_plb.add_u64_counter(l_mds_traverse_dir_fetch, "traverse_dir_fetch",
                            "Traverse incomplete directory content fetchings");
    mds_plb.add_u64_counter(l_mds_traverse_remote_ino, "traverse_remote_ino",
                            "Traverse remote dentries");
    mds_plb.add_u64_counter(l_mds_traverse_lock, "traverse_lock",
                            "Traverse locks");
    mds_plb.add_u64(l_mds_dispatch_queue_len, "q", "Dispatch queue length");
    mds_plb.add_u64_counter(l_mds_exported, "exported", "Exports");
    mds_plb.add_u64_counter(l_mds_imported, "imported", "Imports");
    mds_plb.add_u64_counter(l_mds_openino_backtrace_fetch, "openino_backtrace_fetch",
                            "OpenIno backtrace fetchings");
    mds_plb.add_u64_counter(l_mds_openino_peer_discover, "openino_peer_discover",
                            "OpenIno peer inode discovers");
    mds_plb.add_u64_counter(l_mds_closed_session_caps_skipped,
                            "closed_session_caps_skipped",
                            "Caps not issued or reconnected to closed sessions");

    // scrub stats
    mds_plb.add_u64(l_mds_scrub_backtrace_fetch, "scrub_backtrace_fetch",
                    "Scrub backtrace fetchings");
    mds_plb.add_u64(l_mds_scrub_set_tag, "scrub_set_tag",
                    "Scrub set tags");
    mds_plb.add_u64(l_mds_scrub_backtrace_repaired, "scrub_backtrace_repaired",
                    "Scrub backtraces repaired");
    mds_plb.add_u64(l_mds_scrub_inotable_repaired, "scrub_inotable_repaired",
                    "Scrub inotable repaired");
    mds_plb.add_u64(l_mds_scrub_dir_inodes, "scrub_dir_inodes",
                    "Scrub directory inodes");
    mds_plb.add_u64(l_mds_scrub_dir_base_inodes, "scrub_dir_base_inodes",
                    "Scrub directory base inodes");
    mds_plb.add_u64(l_mds_scrub_dirfrag_rstats, "scrub_dirfrag_rstats",
                    "Scrub dirfrags rstates");
    mds_plb.add_u64(l_mds_scrub_file_inodes, "scrub_file_inodes",
                    "Scrub file inodes");

    logger = mds_plb.create_perf_counters();
    g_ceph_context->get_perfcounters_collection()->add(logger);
  }

  {
    PerfCountersBuilder mdm_plb(g_ceph_context, "mds_mem", l_mdm_first, l_mdm_last);
    mdm_plb.add_u64(l_mdm_ino, "ino", "Inodes", "ino",
                    PerfCountersBuilder::PRIO_INTERESTING);
    mdm_plb.add_u64(l_mdm_dn, "dn", "Dentries", "dn",
                    PerfCountersBuilder::PRIO_INTERESTING);
    // mds rss metric is set to PRIO_USEFUL as it can be useful to detect mds cache oversizing
    mdm_plb.add_u64(l_mdm_rss, "rss", "RSS", "rss",
                    PerfCountersBuilder::PRIO_USEFUL);

    mdm_plb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
    mdm_plb.add_u64_counter(l_mdm_inoa, "ino+", "Inodes opened");
    mdm_plb.add_u64_counter(l_mdm_inos, "ino-", "Inodes closed");
    mdm_plb.add_u64(l_mdm_dir, "dir", "Directories");
    mdm_plb.add_u64_counter(l_mdm_dira, "dir+", "Directories opened");
    mdm_plb.add_u64_counter(l_mdm_dirs, "dir-", "Directories closed");
    mdm_plb.add_u64_counter(l_mdm_dna, "dn+", "Dentries opened");
    mdm_plb.add_u64_counter(l_mdm_dns, "dn-", "Dentries closed");
    mdm_plb.add_u64(l_mdm_cap, "cap", "Capabilities");
    mdm_plb.add_u64_counter(l_mdm_capa, "cap+", "Capabilities added");
    mdm_plb.add_u64_counter(l_mdm_caps, "cap-", "Capabilities removed");
    mdm_plb.add_u64(l_mdm_heap, "heap", "Heap size");

    mlogger = mdm_plb.create_perf_counters();
    g_ceph_context->get_perfcounters_collection()->add(mlogger);
  }

  mdlog->create_logger();
  server->create_logger();
  purge_queue.create_logger();
  sessionmap.register_perfcounters();
  mdcache->register_perfcounters();
}

void MDSRank::check_ops_in_flight()
{
  string summary;
  vector<string> warnings;
  int slow = 0;
  if (op_tracker.check_ops_in_flight(&summary, warnings, &slow)) {
    clog->warn() << summary;
    for (const auto& warning : warnings) {
      clog->warn() << warning;
    }
  }
 
  // set mds slow request count 
  mds_slow_req_count = slow;
  return;
}

// 收到存储映射后推进快照清除、会话隔离和后台清理限额更新。
void MDSRankDispatcher::handle_osd_map()
{
  // 只有活动表服务秩才强制重新检查待清除快照。
  if (is_active() &&
      mdsmap->get_tableserver() == whoami) {
    // 即使表版本未变也要核对各池，池已消失或快照已标记移除时更新表，其余再向监视器请求删除。
    snapserver->check_osd_map(true);
  }

  // 服务端读取元数据池的满标志，更新后续请求使用的空间状态。
  server->handle_osd_map();

  // 根据集群布局重新计算持久清理队列的并发上限。
  purge_queue.update_op_limit(*mdsmap);

  // it's ok if replay state is reached via standby-replay, the
  // reconnect state will journal blocklisted clients (journal
  // is opened for writing in `replay_done` before moving to
  // up:resolve).
  // 重放时日志尚未开放写入，封禁会话由后续重连阶段处理。
  if (!is_any_replay()) {
    std::set<entity_addr_t> newly_blocklisted;
    // 取走积累的封禁事件，再读取屏障所用的映射版本。
    objecter->consume_blocklist_events(&newly_blocklisted);
    auto epoch = objecter->with_osdmap([](const OSDMap &o){return o.get_epoch();});
    // 服务端按当前存储映射扫描会话，即使增量集合为空也会执行。
    apply_blocklist(newly_blocklisted, epoch);
  }

  // By default the objecter only requests OSDMap updates on use,
  // we would like to always receive the latest maps in order to
  // apply policy based on the FULL flag.
  // 即便没有新的对象请求也继续请求映射，以便及时获知池满状态。
  objecter->maybe_request_map();
}

// 对已有客户端会话设置或删除超时覆盖值。
int MDSRank::config_client(int64_t session_id, bool remove,
			   const std::string& option, const std::string& value,
			   std::ostream& ss)
{
  // 按客户端实体编号查找，不为配置操作创建新会话。
  Session *session = sessionmap.get_session(entity_name_t(CEPH_ENTITY_TYPE_CLIENT, session_id));
  if (!session) {
    ss << "session " << session_id << " not in sessionmap!";
    return -ENOENT;
  }

  // 此入口只接受超时选项。
  if (option == "timeout") {
    if (remove) {
      auto it = session->info.client_metadata.find("timeout");
      // 会话存在但没有该选项时返回无数据，区别于找不到会话。
      if (it == session->info.client_metadata.end()) {
	ss << "Nonexistent config: " << option;
	return -ENODATA;
      }
      // 删除覆盖值后不在本地写入替代默认值。
      session->info.client_metadata.erase(it);
    } else {
      char *end;
      // 按自动进制解析并检查尾部字符，保存时仍使用原字符串。
      strtoul(value.c_str(), &end, 0);
      if (*end) {
	ss << "Invalid config for timeout: " << value;
	return -EINVAL;
      }
      // 通过检查后直接更新当前会话的元数据。
      session->info.client_metadata[option] = value;
    }
    //sessionmap._mark_dirty(session, true);
  } else {
    // 未支持的配置键统一返回参数错误。
    ss << "Invalid config option: " << option;
    return -EINVAL;
  }

  return 0;
}

// 按需先请求存储层封禁，再同步等待或异步发起会话关闭。
bool MDSRank::evict_client(int64_t session_id,
    bool wait, bool blocklist, std::ostream& err_ss,
    Context *on_killed)
{
  // 主锁保护会话查找和关闭状态，阻塞等待时需临时释放。
  ceph_assert(ceph_mutex_is_locked_by_me(mds_lock));

  // Mutually exclusive args
  // 同步等待和外部完成回调互斥，避免两套完成通知并存。
  ceph_assert(!(wait && on_killed != nullptr));

  // 重放阶段或会话不存在时直接返回失败，不触发外部回调。
  if (is_any_replay()) {
    err_ss << "MDS is replaying log";
    return false;
  }

  // 先确认会话存在，才能取得要封禁的客户端实例地址。
  Session *session = sessionmap.get_session(
      entity_name_t(CEPH_ENTITY_TYPE_CLIENT, session_id));
  if (!session) {
    err_ss << "session " << session_id << " not in sessionmap!";
    return false;
  }

  // 用当前会话的地址构造封禁命令，后续关闭按编号重新查找。
  auto& addr = session->info.inst.addr;
  {
    CachedStackStringStream css;
    *css << "Evicting " << (blocklist ? "(and blocklisting) " : "")
         << "client session " << session_id << " (" << addr << ")";
    dout(1) << css->strv() << dendl;
    clog->info() << css->strv();
  }

  dout(4) << "Preparing blocklist command... (wait=" << wait << ")" << dendl;
  CachedStackStringStream css;
  // 请求监视器把该地址加入存储层封禁列表。
  *css << "{\"prefix\":\"osd blocklist\", \"blocklistop\":\"add\",";
  *css << "\"addr\":\"";
  *css << addr;
  *css << "\"}";
  std::vector<std::string> cmd = {css->str()};

  // 延迟动作只保留会话编号，避免异步等待后使用悬空会话指针。
  auto kill_client_session = [this, session_id, wait, on_killed](){
    ceph_assert(ceph_mutex_is_locked_by_me(mds_lock));
    // 在重新持锁的执行点查表，等待期间会话可能已经消失。
    Session *session = sessionmap.get_session(
        entity_name_t(CEPH_ENTITY_TYPE_CLIENT, session_id));
    if (session) {
      // 非阻塞模式把完成责任交给服务端，允许调用方不提供回调。
      if (on_killed || !wait) {
        // 服务端按会话状态决定记录关闭日志、等待已有关闭或立即完成。
        server->kill_session(session, on_killed);
      } else {
        // 同步模式等待服务端通知，正在导入的会话可立即收到成功通知而不写关闭日志。
        C_SaferCond on_safe;
        server->kill_session(session, &on_safe);

        // 释放主锁让日志回调推进，等待结束后恢复调用方的锁状态。
        mds_lock.unlock();
        on_safe.wait();
        mds_lock.lock();
      }
    } else {
      dout(1) << "session " << session_id << " was removed while we waited "
      "for blocklist" << dendl;

      // Even though it wasn't us that removed it, kick our completion
      // as the session has been removed.
      // 等待期间目标已经消失也要完成外部回调，避免批量驱逐一直等待。
      if (on_killed) {
        on_killed->complete(0);
      }
    }
  };

  // 将封禁命令、最新存储映射等待和后续动作串联起来。
  auto apply_blocklist = [this, &cmd](std::function<void ()> fn){
    ceph_assert(ceph_mutex_is_locked_by_me(mds_lock));

    // 这里未按监视器返回码分支，收到回调便开始等待最新映射。
    Context *on_blocklist_done = new LambdaContext([this, fn](int r) {
      objecter->wait_for_latest_osdmap(
      // 把后续操作切换到秩完成线程，避免直接在对象客户端回调栈取主锁。
      lambdafy((new C_OnFinisher(
         new LambdaContext([this, fn](int r) {
              // 重新持锁后读取本地存储映射版本，映射等待结果码也未单独判断。
              std::lock_guard l(mds_lock);
              auto epoch = objecter->with_osdmap([](const OSDMap &o){
                  return o.get_epoch();
              });

              // 先设置能力屏障，再唤醒同步调用者或执行异步关闭。
              set_osd_epoch_barrier(epoch);

              fn();
            }), finisher)
      )));
    });

    dout(4) << "Sending mon blocklist command: " << cmd[0] << dendl;
    // 移交命令和完成上下文，提交本身不代表地址已经被封禁。
    monc->start_mon_command(std::move(cmd), {}, nullptr, nullptr, on_blocklist_done);
  };

  // 同步模式分两步等待，先等可选的封禁流程，再等会话关闭。
  if (wait) {
    if (blocklist) {
      C_SaferCond inline_ctx;
      // 用局部条件对象接收屏障设置后的通知。
      apply_blocklist([&inline_ctx](){inline_ctx.complete(0);});
      // 等待时释放主锁，否则完成线程无法取得锁来设置屏障。
      mds_lock.unlock();
      inline_ctx.wait();
      mds_lock.lock();
    }

    // We dropped mds_lock, so check that session still exists
    // 释放过主锁后必须重新查找，旧会话指针可能已失效。
    session = sessionmap.get_session(entity_name_t(CEPH_ENTITY_TYPE_CLIENT,
          session_id));
    // 目标已经消失时视为达到驱逐目的。
    if (!session) {
      dout(1) << "session " << session_id << " was removed while we waited "
                 "for blocklist" << dendl;
      client_eviction_dump = true;
      return true;
    }
    // 会话仍存在才进入同步关闭。
    kill_client_session();
  } else {
    // 异步模式有封禁要求时把关闭动作挂到映射等待之后。
    if (blocklist) {
      apply_blocklist(kill_client_session);
    } else {
      // 无需封禁则直接调用服务端关闭路径。
      kill_client_session();
    }
  }

  client_eviction_dump = true;
  // 异步路径的真值仅表示已受理，不能据此断定会话已关闭。
  return true;
}

// 复用秩的资源初始化，并把外层分发器注册为配置观察者。
MDSRankDispatcher::MDSRankDispatcher(
    mds_rank_t whoami_,
    ceph::fair_mutex &mds_lock_,
    LogChannelRef &clog_,
    CommonSafeTimer<ceph::fair_mutex> &timer_,
    Beacon &beacon_,
    std::unique_ptr<MDSMap> &mdsmap_,
    Messenger *msgr,
    MonClient *monc_,
    MgrClient *mgrc,
    Context *respawn_hook_,
    Context *suicide_hook_,
    boost::asio::io_context& ioc)
  : MDSRank(whoami_, mds_lock_, clog_, timer_, beacon_, mdsmap_,
            msgr, monc_, mgrc, respawn_hook_, suicide_hook_, ioc)
{
    // 与关闭时移除观察者配对。
    g_conf().add_observer(this);
}

// 在完成线程取得主锁并启动跨多轮回调的缓存回收。
void MDSRank::command_cache_drop(uint64_t timeout, Formatter *f, Context *on_finish) {
  dout(20) << __func__ << dendl;

  std::lock_guard locker(mds_lock);
  // 将召回秒数预算、输出对象和最终通知交给请求上下文。
  C_Drop_Cache *request = new C_Drop_Cache(server, mdcache, mdlog, this,
                                           timeout, f, on_finish);
  request->send();
}

// 在对象客户端保护的映射视图中读取当前版本。
epoch_t MDSRank::get_osd_epoch() const
{
  return objecter->with_osdmap(std::mem_fn(&OSDMap::get_epoch));
}

std::string MDSRank::get_path(inodeno_t ino) {
  std::lock_guard locker(mds_lock);
  CInode* inode = mdcache->get_inode(ino);
  if (!inode) return {};
  std::string res;
  inode->make_path_string(res);
  return res;
}

uint64_t MDSRank::get_inode_rbytes(inodeno_t ino) {
  std::lock_guard locker(mds_lock);
  CInode* inode = mdcache->get_inode(ino);
  if (!inode) return 0;
  const auto& pi = inode->get_projected_inode();
  return pi->rstat.rbytes > 0 ? static_cast<uint64_t>(pi->rstat.rbytes) : 0;
}

// 声明本秩及其各子系统需要接收变更通知的配置键。
std::vector<std::string> MDSRankDispatcher::get_tracked_keys()
    const noexcept
{
  static constexpr auto as_sv = std::to_array<std::string_view>({
    "clog_to_graylog",
    "clog_to_graylog_host",
    "clog_to_graylog_port",
    "clog_to_monitors",
    "clog_to_syslog",
    "clog_to_syslog_facility",
    "clog_to_syslog_level",
    "fsid",
    "host",
    "mds_allow_async_dirops",
    "mds_allow_batched_ops",
    "mds_alternate_name_max",
    // 目录导出固定策略、分片与负载均衡参数共用这条通知路径。
    "mds_bal_export_pin",
    "mds_bal_fragment_dirs",
    "mds_bal_fragment_fast_factor",
    "mds_bal_fragment_interval",
    "mds_bal_fragment_size_max",
    "mds_bal_interval",
    "mds_bal_max",
    "mds_bal_max_until",
    "mds_bal_merge_size",
    "mds_bal_mode",
    "mds_bal_replicate_threshold",
    "mds_bal_sample_interval",
    "mds_bal_split_bits",
    "mds_bal_split_rd",
    "mds_bal_split_size",
    "mds_bal_split_wr",
    "mds_bal_unreplicate_threshold",
    "mds_cache_memory_limit",
    "mds_cache_mid",
    // 静默任务的衰减、休眠与阈值由缓存侧消费。
    "mds_cache_quiesce_decay_rate",
    "mds_cache_quiesce_sleep",
    "mds_cache_quiesce_threshold",
    "mds_cache_reservation",
    "mds_cache_trim_decay_rate",
    "mds_cap_acquisition_throttle_retry_request_time",
    "mds_cap_revoke_eviction_timeout",
    "mds_debug_subtrees",
    "mds_defer_rejoin_send_for_testing",
    "mds_dir_max_entries",
    "mds_dir_prefetch",
    "mds_dir_prefetch_backend",
    "mds_dir_prefetch_backend_hit_threshold",
    "mds_dir_prefetch_backend_max",
    "mds_dmclock_enable",
    "mds_dmclock_limit",
    "mds_dmclock_reservation",
    "mds_dmclock_weight",
    "mds_dump_cache_threshold_file",
    "mds_dump_cache_threshold_formatter",
    "mds_enable_op_tracker",
    "mds_enable_phase_tracker",
    "mds_export_ephemeral_distributed",
    "mds_export_ephemeral_random",
    "mds_export_ephemeral_random_max",
    "mds_extraordinary_events_dump_interval",
    "mds_forward_all_requests_to_auth",
    "mds_health_cache_threshold",
    "mds_heartbeat_grace",
    "mds_heartbeat_reset_grace",
    "mds_inject_journal_corrupt_dentry_first",
    "mds_inject_migrator_session_race",
    "mds_inject_rename_corrupt_dentry_first",
    "mds_kill_dirfrag_at",
    "mds_kill_shutdown_at",
    // 日志分段、批量安全通知与裁剪参数随配置变更转交日志层。
    "mds_log_event_large_threshold",
    "mds_log_events_per_segment",
    "mds_log_major_segment_event_ratio",
    "mds_log_max_events",
    "mds_log_max_segments",
    "mds_log_pause",
    "mds_log_safe_batch_max",
    "mds_log_safe_batch_max_us",
    "mds_log_skip_corrupt_events",
    "mds_log_skip_unbounded_events",
    "mds_log_trim_decay_rate",
    "mds_log_trim_threshold",
    "mds_max_caps_per_client",
    // 同时跟踪导出规模、后台清理并发和目录快照上限。
    "mds_max_export_size",
    "mds_max_purge_files",
    "mds_max_purge_ops",
    "mds_max_purge_ops_per_pg",
    "mds_max_snaps_per_dir",
    "mds_op_complaint_time",
    "mds_op_history_duration",
    "mds_op_history_size",
    "mds_op_log_threshold",
    "mds_recall_max_decay_rate",
    "mds_recall_warning_decay_rate",
    "mds_request_load_average_decay_rate",
    "mds_server_dispatch_client_request_delay",
    "mds_server_dispatch_killpoint_random",
    "mds_session_cache_liveness_decay_rate",
    "mds_session_cap_acquisition_decay_rate",
    "mds_session_cap_acquisition_throttle",
    "mds_session_max_caps_throttle_ratio",
    "mds_session_metadata_threshold",
    "mds_symlink_recovery",
    "mds_use_global_snaprealm_seq_for_subvol"
  });
  // 编译期校验键名有序，避免新增配置破坏列表顺序。
  static_assert(std::is_sorted(as_sv.begin(), as_sv.end()),
                "keys are not sorted!");
  return {as_sv.begin(), as_sv.end()};
}

// 配置回调可能已持有主锁，需要主锁的子系统更新延后执行。
void MDSRankDispatcher::handle_conf_change(const ConfigProxy& conf, const std::set<std::string>& changed)
{
  // XXX with or without mds_lock!
  dout(2) << __func__ << ": " << changed << dendl;

  // 更新长循环中按处理次数计算的心跳重置间隔。
  if (changed.count("mds_heartbeat_reset_grace")) {
    _heartbeat_reset_grace = conf.get_val<uint64_t>("mds_heartbeat_reset_grace");
  }
  // 单独更新心跳超时使用的宽限秒数。
  if (changed.count("mds_heartbeat_grace")) {
    heartbeat_grace = conf.get_val<double>("mds_heartbeat_grace");
  }
  if (changed.count("mds_op_complaint_time") || changed.count("mds_op_log_threshold")) {
    op_tracker.set_complaint_and_threshold(conf->mds_op_complaint_time, conf->mds_op_log_threshold);
  }
  if (changed.count("mds_op_history_size") || changed.count("mds_op_history_duration")) {
    op_tracker.set_history_size_and_duration(conf->mds_op_history_size, conf->mds_op_history_duration);
  }
  if (changed.count("mds_op_history_slow_op_size") || changed.count("mds_op_history_slow_op_threshold")) {
    op_tracker.set_history_slow_op_size_and_threshold(conf->mds_op_history_slow_op_size, conf->mds_op_history_slow_op_threshold);
  }
  if (changed.count("mds_enable_op_tracker")) {
    op_tracker.set_tracking(conf->mds_enable_op_tracker);
  }
  if (changed.count("mds_enable_phase_tracker")) {
    phase_tracker.set_enabled(conf.get_val<bool>("mds_enable_phase_tracker"));
  }
  if (changed.count("mds_extraordinary_events_dump_interval")) {
    reset_event_flags();
    extraordinary_events_dump_interval = conf.get_val<std::chrono::seconds>
      ("mds_extraordinary_events_dump_interval").count();

    //Enable the logging only during low level debugging
    if (extraordinary_events_dump_interval) {
      uint64_t log_level, gather_level;
      std::string debug_mds = g_conf().get_val<std::string>("debug_mds");
      auto delim = debug_mds.find("/");
      std::istringstream(debug_mds.substr(0, delim)) >> log_level;
      std::istringstream(debug_mds.substr(delim + 1)) >> gather_level;

      if (log_level < 10 && gather_level >= 10) {
        dout(0) << __func__ << " Enabling in-memory log dump..." << dendl;
        std::scoped_lock lock(mds_lock);
        schedule_inmemory_logger();
      }
      else {
        dout(0) << __func__ << " Enabling in-memory log dump failed. debug_mds=" << log_level
                << "/" << gather_level << dendl;
        extraordinary_events_dump_interval = 0;
      }
    }
    else {
      //The user set mds_extraordinary_events_dump_interval = 0
      dout(0) << __func__ << " In-memory log dump disabled" << dendl;
    }
  }
  if (changed.count("clog_to_monitors") ||
      changed.count("clog_to_syslog") ||
      changed.count("clog_to_syslog_level") ||
      changed.count("clog_to_syslog_facility") ||
      changed.count("clog_to_graylog") ||
      changed.count("clog_to_graylog_host") ||
      changed.count("clog_to_graylog_port") ||
      changed.count("host") ||
      changed.count("fsid")) {
    update_log_config();
  }
  if (changed.count("mds_inject_journal_corrupt_dentry_first")) {
    inject_journal_corrupt_dentry_first = g_conf().get_val<double>("mds_inject_journal_corrupt_dentry_first");
  }

  // 按值保留本批变更键，提交给完成线程以避开原调用栈的锁状态。
  finisher->queue(new LambdaContext([this, changed](int) {
    // 在完成线程统一取主锁，与映射替换和消息分发串行执行。
    std::scoped_lock lock(mds_lock);

    dout(10) << "flushing conf change to components: " << changed << dendl;

    // 先更新会话表，再由服务端应用请求与会话策略。
    sessionmap.handle_conf_change(changed);
    server->handle_conf_change(changed);
    // 缓存、日志和清理队列使用执行时的当前映射调整参数。
    mdcache->handle_conf_change(changed, *mdsmap);
    mdlog->handle_conf_change(changed, *mdsmap);
    purge_queue.handle_conf_change(changed, *mdsmap);
    scrubstack->handle_conf_change(changed);
    // 让请求调度器按变更键重新应用服务质量设置。
    mds_dmclock_scheduler->handle_conf_change(changed);
  }));
}

void MDSRank::get_task_status(std::map<std::string, std::string> *status) {
  dout(20) << __func__ << dendl;

  // scrub summary for now..
  std::string_view scrub_summary = scrubstack->scrub_summary();
  if (!ScrubStack::is_idle(scrub_summary)) {
    send_status = true;
    status->emplace(SCRUB_STATUS_KEY, scrub_summary);
  }
}

void MDSRank::schedule_update_timer_task() {
  dout(20) << __func__ << dendl;

  timer.add_event_after(g_conf().get_val<double>("mds_task_status_update_interval"),
                        new LambdaContext([this](int) {
                            send_task_status();
                          }));
}

void MDSRank::send_task_status() {
  std::map<std::string, std::string> status;
  get_task_status(&status);

  if (send_status) {
    if (status.empty()) {
      send_status = false;
    }

    dout(20) << __func__ << ": updating " << status.size() << " status keys" << dendl;
    int r = mgrc->service_daemon_update_task_status(std::move(status));
    if (r < 0) {
      derr << ": failed to update service daemon status: " << cpp_strerror(r) << dendl;
    }

  }

  schedule_update_timer_task();
}

void MDSRank::schedule_inmemory_logger() {
  dout(20) << __func__ << dendl;
  timer.add_event_after(extraordinary_events_dump_interval,
                        new LambdaContext([this]() {
                          inmemory_logger();
                        }));
}

void MDSRank::inmemory_logger() {
  if (client_eviction_dump ||
      beacon.missed_beacon_ack_dump ||
      beacon.missed_internal_heartbeat_dump) {
    //dump the in-memory logs if any of these events occured recently
    dout(0) << __func__ << " client_eviction_dump "<< client_eviction_dump
            << ", missed_beacon_ack_dump " << beacon.missed_beacon_ack_dump
            << ", missed_internal_heartbeat_dump " << beacon.missed_internal_heartbeat_dump
            << dendl;
    reset_event_flags();
    g_ceph_context->_log->dump_recent();
  }

  //reschedule if it's enabled
  if (extraordinary_events_dump_interval) {
    schedule_inmemory_logger();
  }
}

void MDSRank::reset_event_flags() {
  client_eviction_dump = false;
  beacon.missed_beacon_ack_dump = false;
  beacon.missed_internal_heartbeat_dump = false;
}
