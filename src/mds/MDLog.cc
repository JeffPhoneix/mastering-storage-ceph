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

#include "MDLog.h"
#include "MDSRank.h"
#include "MDCache.h"
#include "LogEvent.h"
#include "MDSContext.h"

#include "osdc/Journaler.h"
#include "mds/JournalPointer.h"

#include "common/debug.h"
#include "common/entity_name.h"
#include "common/perf_counters.h"
#include "common/Cond.h"
#include "common/ceph_time.h"

#include "events/ESubtreeMap.h"
#include "events/ESegment.h"
#include "events/ELid.h"

#include "common/config.h"
#include "common/errno.h"
#include "include/ceph_assert.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << ".log "

using namespace std;

// 建立每个秩独立的日志管理状态，实际日志流稍后才创建或恢复。
MDLog::MDLog(MDSRank* m)
  :
    mds(m),
    // 三个线程对象都借用当前实例，此时尚未启动它们。
    replay_thread(this),
    recovery_thread(this),
    submit_thread(this),
    // 按配置衰减近期过期工作量，供周期裁剪限速。
    log_trim_counter(DecayCounter(g_conf().get_val<double>("mds_log_trim_decay_rate")))
{
  debug_subtrees = g_conf().get_val<bool>("mds_debug_subtrees");
  event_large_threshold = g_conf().get_val<uint64_t>("mds_log_event_large_threshold");
  // 切段按单段事件数判断，裁剪另有全局规模限制。
  events_per_segment = g_conf().get_val<uint64_t>("mds_log_events_per_segment");
  // 初始暂停状态决定消费者启动后是否立即取队。
  pause = g_conf().get_val<bool>("mds_log_pause");
  // 周期裁剪同时考虑保留段数和事件数。
  max_segments = g_conf().get_val<uint64_t>("mds_log_max_segments");
  max_events = g_conf().get_val<int64_t>("mds_log_max_events");
  // 解码失败和缺少主边界分别由两个开关控制。
  skip_corrupt_events = g_conf().get_val<bool>("mds_log_skip_corrupt_events");
  skip_unbounded_events = g_conf().get_val<bool>("mds_log_skip_unbounded_events");
  log_warn_factor = g_conf().get_val<double>("mds_log_warn_factor");
  // 普通段累计超过阈值后，下一轮维护将追加主边界。
  minor_segments_per_major_segment = g_conf().get_val<uint64_t>("mds_log_minor_segments_per_major_segment");
  // 整个运行期固定回调模式，批量大小和微秒预算可以热更新。
  safe_batch = g_conf().get_val<bool>("mds_log_safe_batch");
  safe_batch_max = g_conf().get_val<uint64_t>("mds_log_safe_batch_max");
  safe_batch_max_us = g_conf().get_val<uint64_t>("mds_log_safe_batch_max_us");
  // 先装载维护线程会读取的配置，再允许它获取秩锁。
  upkeep_thread = std::thread(&MDLog::log_trim_upkeep, this);
}

// 后台线程由关闭流程回收，这里释放仍归管理器持有的资源。
MDLog::~MDLog()
{
  // 创建未完成或切换期间可能没有可释放的日志流。
  if (journaler) { delete journaler; journaler = 0; }
  if (logger) {
    g_ceph_context->get_perfcounters_collection()->remove(logger);
    delete logger;
    logger = 0;
  }
}

void MDLog::create_logger()
{
  PerfCountersBuilder plb(g_ceph_context, "mds_log", l_mdl_first, l_mdl_last);

  plb.add_u64_counter(l_mdl_evadd, "evadd", "Events submitted", "subm",
                      PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64(l_mdl_ev, "ev", "Events", "evts",
              PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_u64(l_mdl_seg, "seg", "Segments", "segs",
              PerfCountersBuilder::PRIO_INTERESTING);

  plb.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  plb.add_u64(l_mdl_evlrg, "evlrg", "Large events");
  plb.add_u64(l_mdl_evexg, "evexg", "Expiring events");
  plb.add_u64(l_mdl_evexd, "evexd", "Current expired events");
  plb.add_u64(l_mdl_segexg, "segexg", "Expiring segments");
  plb.add_u64(l_mdl_segexd, "segexd", "Current expired segments");
  plb.add_u64(l_mdl_segmjr, "segmjr", "Major Segments");
  plb.add_u64_counter(l_mdl_replayed, "replayed", "Events replayed",
		      "repl", PerfCountersBuilder::PRIO_INTERESTING);
  plb.add_time_avg(l_mdl_jlat, "jlat", "Journaler flush latency");
  plb.add_u64_counter(l_mdl_evex, "evex", "Total expired events");
  plb.add_u64_counter(l_mdl_evtrm, "evtrm", "Trimmed events");
  plb.add_u64_counter(l_mdl_segadd, "segadd", "Segments added");
  plb.add_u64_counter(l_mdl_segex, "segex", "Total expired segments");
  plb.add_u64_counter(l_mdl_segtrm, "segtrm", "Trimmed segments");

  plb.set_prio_default(PerfCountersBuilder::PRIO_DEBUGONLY);
  plb.add_u64(l_mdl_expos, "expos", "Journaler xpire position");
  plb.add_u64(l_mdl_wrpos, "wrpos", "Journaler  write position");
  plb.add_u64(l_mdl_rdpos, "rdpos", "Journaler  read position");

  // logger
  logger = plb.create_perf_counters();
  g_ceph_context->get_perfcounters_collection()->add(logger);
}

// 将调用方选定的写入提示转交当前日志流。
void MDLog::set_write_iohint(unsigned iohint_flags)
{
  journaler->set_write_iohint(iohint_flags);
}

// 日志写入失败会影响后续恢复，单独采用秩级故障处理。
class C_MDL_WriteError : public MDSIOContextBase {
  protected:
  // 借用所属日志管理器取得发生写错误的秩。
  MDLog *mdlog;
  // 供通用输入输出回调取得秩锁和停机状态。
  MDSRank *get_mds() override {return mdlog->mds;}

  // 基类遇到隔离或超时会先重启进程，其他写入错误才交给这里处理。
  void finish(int r) override {
    MDSRank *mds = get_mds();
    // assume journal is reliable, so don't choose action based on
    // g_conf()->mds_action_on_write_error.
    // 已被存储端隔离的实例不能继续写，要求重新启动。
    if (r == -EBLOCKLISTED) {
      derr << "we have been blocklisted (fenced), respawning..." << dendl;
      mds->respawn();
    } else {
      derr << "unhandled error " << cpp_strerror(r) << ", shutting down..." << dendl;
      // Although it's possible that this could be something transient,
      // it's severe and scary, so disable this rank until an administrator
      // intervenes.
      mds->clog->error() << "Unhandled journal write error on MDS rank " <<
        mds->get_nodeid() << ": " << cpp_strerror(r) << ", shutting down.";
      // 其他未处理错误将该秩标为损坏，阻止沿用未确认的日志。
      mds->damaged();
      ceph_abort();  // damaged should never return
    }
  }

  public:
  // 写错误处理器长期挂在日志流上，构造时关闭普通在途回调跟踪。
  explicit C_MDL_WriteError(MDLog *m) :
    MDSIOContextBase(false), mdlog(m) {}
  void print(ostream& out) const override {
    out << "mdlog_write_error";
  }
};


// 日志头写入完成后重新核对实际提交进度。
class C_MDL_WriteHead : public MDSIOContextBase {
public:
  // 启用在途跟踪并保存等待队列所属的管理器。
  explicit C_MDL_WriteHead(MDLog* m)
    : MDSIOContextBase(true)
    , mdlog(m)
    {}
  void print(ostream& out) const override {
    out << "mdlog_write_head";
  }
protected:
  // 按已提交头释放等待者，不能只看本次回调对应的目标值。
  void finish(int r) override {
    mdlog->finish_head_waiters();
  }
  // 由基类在所属秩的锁内执行完成逻辑。
  MDSRank *get_mds() override {return mdlog->mds;}

  // 保存回调所需的队列入口，不接管管理器生命周期。
  MDLog *mdlog;
};

// 一次头提交可以同时满足多个较早的过期位置。
void MDLog::finish_head_waiters()
{
  // 与写头时登记等待者共用秩锁，防止遍历时插入新目标。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  // 只认底层已确认的头，排队中的更新不能提前放行。
  auto&& last_committed = journaler->get_last_committed();
  auto& expire_pos = last_committed.expire_pos;

  dout(20) << __func__ << " expire_pos=" << std::hex << expire_pos << dendl;

  {
    // 上界指向第一个尚未覆盖的位置，恰好相等的目标也能完成。
    auto last = waiting_for_expire.upper_bound(expire_pos);
    // 按目标位置从小到大完成每组通知。
    for (auto it = waiting_for_expire.begin(); it != last; it++) {
      finish_contexts(g_ceph_context, it->second);
    }
    // 一并移除已通知的前缀，后续写头回调不会重复完成。
    waiting_for_expire.erase(waiting_for_expire.begin(), last);
  }
}

// 仅当内存过期位置超出上次发出的日志头时提交更新。
void MDLog::write_head(MDSContext *c) 
{
  // 持秩锁协调等待队列与写头完成回调。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  // 这里比较的是最近发出的头，可能领先于已经提交的头。
  auto&& last_written = journaler->get_last_written();
  // 取本轮裁剪推进后的逻辑过期字节位置。
  auto expire_pos = journaler->get_expire_pos();
  dout(10) << __func__ << " last_written=" << last_written << " current expire_pos=" << std::hex << expire_pos << dendl;

  // 只有新增可过期范围才安排一次头写入。
  if (last_written.expire_pos < expire_pos) {
    // 周期裁剪可以不带通知，显式等待则按目标位置登记。
    if (c != NULL) {
      dout(25) << __func__ << " queueing waiter " << c << dendl;
      waiting_for_expire[expire_pos].push_back(c);
    }

    // 即便本次没有等待者，也让回调检查较早的目标。
    auto* fin = new C_MDL_WriteHead(this);
    // 把完成对象移交日志流，返回时头写入可能仍在途。
    journaler->write_head(fin);
  } else {
    // 没有超出上次写出范围时直接成功，不等待在途头再次确认。
    if (c) {
      c->complete(0);
    }
  }
}

// 查询日志流下一条记录的读取起点。
uint64_t MDLog::get_read_pos() const
{
  return journaler->get_read_pos(); 
}

// 查询包含已缓冲追加在内的写入末尾。
uint64_t MDLog::get_write_pos() const
{
  return journaler->get_write_pos(); 
}

// 读取底层连续安全字节位置，此时对应业务回调可能仍在排队。
uint64_t MDLog::get_safe_pos() const
{
  return journaler->get_write_safe_pos(); 
}

// estimate the replay completion time based on mdlog journal pointers
EstimatedReplayTime MDLog::get_estimated_replay_finish_time() {
  ceph_assert(mds->is_replay());

  EstimatedReplayTime estimated_time{0, std::chrono::seconds::zero(), std::chrono::seconds::zero()};
  if (!journaler) {
    return estimated_time;
  }

  auto read_pos = journaler->get_read_pos();
  auto write_pos = journaler->get_write_pos();
  auto trimmed_pos = journaler->get_trimmed_pos();

  dout(20) << __func__ << ": read_pos=" << read_pos << ", write_pos="
	   << write_pos << ", trimmed_pos=" << trimmed_pos << dendl;

  if (read_pos == trimmed_pos || write_pos == trimmed_pos) {
    return estimated_time;
  }

  auto total_bytes = write_pos - trimmed_pos;
  double percent_complete = ((double)(read_pos - trimmed_pos)) / (double)total_bytes;
  auto elapsed_time = std::chrono::duration_cast<std::chrono::seconds>
    (ceph::coarse_mono_clock::now() - replay_start_time);
  auto time = ((1 - percent_complete) / percent_complete) * elapsed_time;

  dout(20) << __func__ << "percent_complete=" << percent_complete
	   << ", elapsed_time=" << elapsed_time
	   << ", estimated_time=" << std::chrono::round<std::chrono::seconds>(time)
	   << dendl;

  estimated_time.percent_complete = percent_complete * 100;
  estimated_time.elapsed_time = elapsed_time;
  estimated_time.estimated_time = std::chrono::round<std::chrono::seconds>(time);
  dout(20) << __func__ << "estimated_time.percent_complete=" << estimated_time.percent_complete
	   << ", estimated_time.elapsed_time=" << estimated_time.elapsed_time
	   << ", estimated_time.estimated_time=" << estimated_time.estimated_time
	   << dendl;
  return estimated_time;
}

// 为新秩并行建立日志头和指向它的固定对象。
void MDLog::create(MDSContext *c)
{
  // 在秩锁下发布新日志流，防止启动状态与完成通知交错。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  dout(5) << "create empty log" << dendl;

  // 指针写和头写各占一个子项，头写失败由 Journaler 转交写错误处理器。
  C_GatherBuilder gather(g_ceph_context);
  // This requires an OnFinisher wrapper because Journaler will call back the completion for write_head inside its own lock
  // XXX but should maybe that be handled inside Journaler?
  // 汇聚完成时先把包装器排到完成线程，再由它持秩锁通知创建方。
  gather.set_finisher(new C_IO_Wrapper(mds, c));

  // The inode of the default Journaler we will create
  // 首次创建选择本秩默认日志，之后重写允许切换到另一编号。
  ino = MDS_INO_LOG_OFFSET + mds->get_nodeid();

  // Instantiate Journaler and start async write to RADOS
  // 不允许直接覆盖已经安装的日志流。
  ceph_assert(journaler == NULL);
  // 在元数据池绑定日志格式标识、对象访问器和完成线程。
  journaler = new Journaler("mdlog", ino, mds->get_metadata_pool(),
                            CEPH_FS_ONDISK_MAGIC, mds->objecter, logger,
                            l_mdl_jlat, mds->finisher);
  // 新实例初始只读，先安装写失败处理再开放写入。
  ceph_assert(journaler->is_readonly());
  journaler->set_write_error_handler(new C_MDL_WriteError(this));
  journaler->set_writeable();
  // 按默认布局和配置的流格式初始化空日志。
  journaler->create(&mds->mdcache->default_log_layout, g_conf()->mds_journal_format);
  // 异步写入首个日志头，占用第一个汇聚子项。
  journaler->write_head(gather.new_sub());

  // Async write JournalPointer to RADOS
  // 固定指针与日志数据位于同一元数据池。
  JournalPointer jp(mds->get_nodeid(), mds->get_metadata_pool());
  // 初始只有活动日志，不存在需要恢复时清理的副本。
  jp.front = ino;
  jp.back = 0;
  // 交给异步重载，指针对象离开作用域也无需等待。
  jp.save(mds->objecter, gather.new_sub());

  // 两项都登记后才允许汇聚完成，避免先返回的一项提前结束创建。
  gather.activate();

  logger->set(l_mdl_expos, journaler->get_expire_pos());
  logger->set(l_mdl_wrpos, journaler->get_write_pos());

  // 此处启动消费者不以两个写回调已经完成为前提。
  submit_thread.create("mds-log-submit");
}

// 打开已有日志时把阻塞式恢复移到独立线程。
void MDLog::open(MDSContext *c)
{
  dout(5) << "open discovering log bounds" << dendl;

  // 首次打开要求尚无恢复线程，重开另有回收旧线程的路径。
  ceph_assert(!recovery_thread.is_started());
  // 在线程启动前交付打开通知，恢复结束才决定下一步。
  recovery_thread.set_completion(c);
  recovery_thread.create("mds-log-recvr");

  // 同时准备提交线程，重放期间仍禁止在线事件入队。
  submit_thread.create("mds-log-submit");
  // either append() or replay() will follow.
}

/**
 * Final part of reopen() procedure, after recovery_thread
 * has done its thing we call append()
 */
// 重开完成时把已读完的日志切回可追加状态。
class C_ReopenComplete : public MDSInternalContext {
  // 保存需要切换读写状态的管理器。
  MDLog *mdlog;
  // 保存上层启动流程的后续通知。
  MDSContext *on_complete;
public:
  // 将追加动作和上层通知绑定到同一秩。
  C_ReopenComplete(MDLog *mdlog_, MDSContext *on_complete_) : MDSInternalContext(mdlog_->mds), mdlog(mdlog_), on_complete(on_complete_) {}
  // 此处没有按结果码分支，先调用追加再原样转交恢复状态。
  void finish(int r) override {
    mdlog->append();
    on_complete->complete(r);
  }
};

/**
 * Given that open() has been called in the past, go through the journal
 * recovery procedure again, potentially reformatting the journal if it
 * was in an old format.
 */
// 读完原日志后重新发现活动副本，允许接管时升级旧格式。
void MDLog::reopen(MDSContext *c)
{
  dout(5) << "reopen" << dendl;

  // Because we will call append() at the completion of this, check that we have already
  // read the whole journal.
  // 追加会直接移到尾端，因此必须先确认没有未读事件。
  ceph_assert(journaler != NULL);
  ceph_assert(journaler->get_read_pos() == journaler->get_write_pos());

  // 释放旧实例并清空入口，让恢复线程重新安装日志流。
  delete journaler;
  journaler = NULL;

  // recovery_thread was started at some point in the past.  Although
  // it has called it's completion if we made it back here, it might
  // still not have been cleaned up: join it.
  // 上轮已发出完成通知仍可能尚未退出，复用线程对象前先等待。
  recovery_thread.join();

  // 新一轮使用会切换追加状态的回调，沿用已有提交线程。
  recovery_thread.set_completion(new C_ReopenComplete(this, c));
  recovery_thread.create("mds-log-reopen");
}

// 调用方已决定无需继续读取当前日志内容。
void MDLog::append()
{
  dout(5) << "append positioning at end and marking writeable" << dendl;
  // 将待读和可过期位置同时移到写尾，旧范围不再参与本轮读取。
  journaler->set_read_pos(journaler->get_write_pos());
  journaler->set_expire_pos(journaler->get_write_pos());
  
  // 定位完成后再开放追加。
  journaler->set_writeable();

  logger->set(l_mdl_expos, journaler->get_write_pos());
}



// -------------------------------------------------

// 用边界事件自己的序号建立新段，字节位置留给提交线程填写。
LogSegmentRef const& MDLog::_start_new_segment(SegmentBoundary* sb)
{
  // 段表变更和缓存中孤儿目录的轮换都在秩锁下进行。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  // 此时边界尚未编码，构造函数用占位值初始化两个偏移。
  auto ls = std::make_shared<LogSegment>(event_seq);
  // 先发布新段，让边界事件本身也归入该段。
  segments[event_seq] = ls;
  logger->inc(l_mdl_segadd);
  logger->set(l_mdl_seg, segments.size());
  // 将段表键交给边界事件，重放能从带序号的载荷中恢复同一个键。
  sb->set_seq(event_seq);

  dout(20) << __func__ << ": starting new segment " << *ls << dendl;

  // Adjust to next stray dir
  // 停止阶段不再推进孤儿目录的轮换。
  if (!mds->is_stopping()) {
    mds->mdcache->advance_stray();
  }
  // 返回表中保存的引用，避免引用局部共享指针。
  return segments[event_seq];
}

// 在生产者侧完成编号和段依赖登记，再把事件交给后台消费者。
LogSegment::seq_t MDLog::_submit_entry(LogEvent *le, MDSLogContextBase* c)
{
  dout(20) << __func__ << " " << *le << dendl;
  // 秩锁保护缓存依赖，提交锁让段队列与消费者串行交接。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));
  // 重放和封口后都不能混入新的在线事件。
  ceph_assert(!mds->is_any_replay());
  ceph_assert(!mds_is_shutting_down);

  // 普通事件也占一个序号，所以相邻段号无需连续。
  event_seq++;

  // 依据事件实现的边界接口切段，普通事件沿用末段。
  if (auto sb = dynamic_cast<SegmentBoundary*>(le); sb) {
    auto ls = _start_new_segment(sb);
    // 主段可接替重放起点，需要单独索引。
    if (sb->is_major_segment_boundary()) {
      major_segments.insert(ls->seq);
      logger->set(l_mdl_segmjr, major_segments.size());
      // 主边界重新开始统计后续普通段。
      minor_segments_since_last_major_segment = 0;
    } else {
      // 普通边界累加，供下一次维护判断是否需要子树图。
      ++minor_segments_since_last_major_segment;
    }
  }

  // 只有携带元数据载荷的事件才有本次涉及的 inode 列表。
  EMetaBlob *metablob = le->get_metablob();
  if (metablob) {
    // 逐个记下最近入日志的事件序号，此时还没有实际写偏移。
    for (auto& in : metablob->get_touched_inodes()) {
      in->last_journaled = event_seq;
    }
  }

  // let the event register itself in the segment
  // 首个在线事件必须已经建立段，例如新建日志时提交的封口事件。
  ceph_assert(!segments.empty());
  // 选择最新段并计入当前事件，边界事件也计数。
  auto&& ls = segments.rbegin()->second;
  ls->num_events++;

  // 先绑定共享引用，子类登记表版本和未提交请求时需要访问该段。
  le->_segment = ls;
  // 在事件交给后台线程前完成对段依赖的修改。
  le->update_segment();
  // 时间戳记录入队阶段，不能据此判断写入安全。
  le->set_stamp(ceph_clock_now());

  // 刷新共享特性掩码，提交线程实际取队时再复制。
  mdsmap_up_features = mds->mdsmap->get_up_features();
  // 以段号分组并尾插，保留同段内的调用顺序和可选完成通知。
  pending_events[ls->seq].push_back(PendingEvent(le, c));
  // 加入保留事件总数，直到整段移出才扣除。
  num_events++;

  if (logger) {
    logger->inc(l_mdl_evadd);
    logger->set(l_mdl_ev, num_events);
  }

  // 标记存在刷写需求，返回的是事件号而非日志偏移。
  unflushed++;
  return event_seq;
}

// 每次在线提交后至多追加一个维护事件。
void MDLog::_segment_upkeep()
{
  // 在同一次持锁范围内判断并追加，避免其他请求插到边界之前。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));
  // 布局周期以字节计，除以周期可判断段首尾是否跨界。
  uint64_t period = journaler->get_layout_period();
  // 保留本次要检查的段，即使后面切段也不改用新末段。
  auto ls = get_current_segment();
  // start a new segment?
  // 超过普通段数量限制时优先生成主段，相等时仍走后续判断。
  if (minor_segments_since_last_major_segment > minor_segments_per_major_segment) {
    dout(10) << __func__ << ": starting new major segment, current " << *ls << dendl;
    // 从缓存生成子树图，为后续重放提供新的起点。
    auto sle = mds->mdcache->create_subtree_map();
    // 直接调用内部提交以免递归执行切段维护。
    _submit_entry(sle, NULL);
  // 首尾跨周期或事件数达标就切普通段，尚未追加的事件只计入条数。
  } else if (ls->end/period != ls->offset/period || ls->num_events >= events_per_segment) {
    dout(10) << __func__ << ": starting new segment, current " << *ls << dendl;
    // 普通边界只携带切段信息，仍依赖前面的主边界。
    auto sb = new ESegment();
    // 无业务回调的边界也要排队并跟踪写入安全位置。
    _submit_entry(sb, nullptr);
  } else if (debug_subtrees && ls->num_events > 1) {
    // debug: journal this every time to catch subtree replay bugs.
    // use a different event id so it doesn't get interpreted as a
    // LogSegment boundary on replay.
    dout(10) << __func__ << ": creating test subtree map" << dendl;
    auto sle = mds->mdcache->create_subtree_map();
    sle->set_type(EVENT_SUBTREEMAP_TEST);
    _submit_entry(sle, NULL);
  }
}

/**
 * Invoked on the flush after each entry submitted
 */
// 把普通等待者或无回调事件纳入带写位置的日志完成流程。
class C_MDL_Flushed : public MDSLogContextBase {
protected:
  // 借用日志管理器以定位所属秩。
  MDLog *mdlog;
  // 基类通过此入口取得执行回调所需的秩。
  MDSRank *get_mds() override {return mdlog->mds;}
  // 可选的上层等待对象，单纯推进安全位置时为空。
  Context *wrapped;

  // 有实际等待者才转交结果，位置更新由外层完成路径负责。
  void finish(int r) override {
    if (wrapped)
      wrapped->complete(r);
  }

public:
  // 独立等待项的写位置在提交线程取到该项时补填。
  C_MDL_Flushed(MDLog *m, Context *w)
    : mdlog(m), wrapped(w) {}
  // 没有业务回调的事件也要携带追加末尾以推进裁剪上界。
  C_MDL_Flushed(MDLog *m, uint64_t wp) : mdlog(m), wrapped(NULL) {
    set_write_pos(wp);
  }
};

/*
 * Registered with the journaler for each submitted event.  Its event's
 * completion sits in safe_waiters; by the time this runs the journal has
 * made that event safe, and usually a whole flush worth of events after it
 * as well, so they all complete here under one mds_lock acquisition rather
 * than one each.  The kicks for events already completed find nothing to do.
 */
// 一次成功通知可按写入顺序完成多个已到安全位置的回调。
class C_MDL_SafeKick : public Context {
  // 唤醒对象只引用管理器，真正的业务回调保存在有序队列。
  MDLog *mdlog;
  // 关闭失败和正常就绪采用不同的队列收尾路径。
  void finish(int r) override {
    // 负值时转交错误并退出，不能按成功批次调用业务完成逻辑。
    if (r < 0) {  // journaler shutting down
      mdlog->_drop_safe_events(r);
      return;
    }
    // 较早的唤醒可能已处理本事件，队列为空时直接返回。
    mdlog->_complete_safe_events();
  }
public:
  // 每次注册独立唤醒对象，多个通知共享同一批等待者。
  explicit C_MDL_SafeKick(MDLog *m) : mdlog(m) {}
};

// 由完成线程独占就绪数组，按条数和持锁时间分批执行安全回调。
void MDLog::_complete_safe_events()
{
  /*
   * Bound how long one batch keeps dispatch off mds_lock, by count and
   * by time: completions differ a lot in cost (an unlink's does much more
   * than a create's), and a request that arrives meanwhile waits for the
   * whole batch.
   */
  // 条数下限为一，避免配置为零时循环无法前进。
  const size_t max_batch = std::max<uint64_t>(1, safe_batch_max);
  // 一次唤醒固定使用同一微秒预算，零表示只限制条数。
  const auto max_time = std::chrono::microseconds(safe_batch_max_us);

  // 只处理本次快照已覆盖的位置，后来推进的部分由后续通知接手。
  const uint64_t safe = journaler->get_write_safe_pos();
  // 每轮释放一次秩锁，让请求分发有机会穿插执行。
  while (true) {
    {
      // 与提交线程串行移交队首，离开此作用域才执行回调。
      std::lock_guard l(safe_waiters_lock);
      // 前批没有剩余且队首尚不安全或队列为空时，本次唤醒结束。
      if (safe_ready.empty() &&
          (safe_waiters.empty() ||
           safe_waiters.front()->get_write_pos() > safe))
        return;
      // 仅补足批次剩余容量，写位置相等的多个通知可以一起进入。
      while (safe_ready.size() < max_batch && !safe_waiters.empty() &&
             safe_waiters.front()->get_write_pos() <= safe) {
        // 从等待队列移入私有数组，后续唤醒不会再次取到同一项。
        safe_ready.push_back(safe_waiters.front());
        safe_waiters.pop_front();
      }
    }
    // pre_finish() needs no mds_lock; run it before taking the lock, as
    // MDSLogContextBase::complete() does, so that its op event marks when
    // the journal made the event safe rather than when the lock came free.
    // 上批超时留下的前缀已预处理，只对本轮新增部分调用。
    for (; safe_prepared < safe_ready.size(); safe_prepared++)
      safe_ready[safe_prepared]->pre_finish(0);

    // 记录本轮真正执行的数量，便于保留超时未执行的尾部。
    size_t done = 0;
    {
      // 取得秩锁后才应用业务变更，计时不包括等锁时间。
      std::lock_guard l(mds->mds_lock);
      const auto start = ceph::mono_clock::now();
      do {
        // 按原日志顺序逐项取出，避免后面的等待者先看到完成状态。
        auto fin = safe_ready[done++];
        // 回调可能销毁自身，必须先复制它对应的末尾位置。
        const uint64_t pos = fin->get_write_pos();
        // 已持秩锁，直接走锁内完成入口。
        fin->complete_safe_locked();  // frees fin
        // As MDSLogContextBase::complete() does, advance safe_pos after
        // each completion rather than once per batch: a later completion
        // in the batch, such as a wait_for_safe() waiter that goes on to
        // trim the log, must see the events before it as safe.
        // 每个回调返回后再发布位置，让同批后续裁剪看到前项已完成。
        set_safe_pos(pos);
      // 至少执行一项，再检查是否耗尽本次持锁预算。
      } while (done < safe_ready.size() &&
               (max_time.count() == 0 ||
                ceph::mono_clock::now() - start < max_time));
    }
    // 退出秩锁后只移除已执行前缀，剩余项下轮优先处理。
    safe_ready.erase(safe_ready.begin(), safe_ready.begin() + done);
    // 同步缩短已预处理前缀，避免重复执行预处理。
    safe_prepared -= done;
  }
}

// 关闭时将仍在队列中的等待者一次取走并传递底层错误。
void MDLog::_drop_safe_events(int r)
{
  std::deque<MDSLogContextBase*> ls;
  {
    // 锁内交换整个队列，避开完成线程已取走的就绪数组。
    std::lock_guard l(safe_waiters_lock);
    ls.swap(safe_waiters);
  }
  // 解锁后逐项走单个完成入口，守护进程停止时基类会跳过业务 finish。
  for (auto fin : ls)
    fin->complete(r);  // frees fin
}

// 为本次追加或等待标记登记写安全通知。
void MDLog::_wait_for_flush(MDSLogContextBase *fin)
{
  // 关闭批处理时每个日志回调自行取得秩锁并推进位置。
  if (!safe_batch) {
    // mds_log_safe_batch=false: each completion takes mds_lock on its own
    // 这里只登记等待，是否主动刷写由提交项另行决定。
    journaler->wait_for_flush(fin);
    return;
  }
  // queue fin before the kick, which may run as soon as it is registered
  {
    // 在队列锁内先公布真实回调，避免底层立即通知时找不到它。
    std::lock_guard l(safe_waiters_lock);
    safe_waiters.push_back(fin);
  }
  // 停止中的日志流会同步回调 -EAGAIN，须先解锁以免清理队列时重复取锁。
  journaler->wait_for_flush(new C_MDL_SafeKick(this));
}

// 单个提交线程依次消费事件、等待通知和刷写标记。
void MDLog::_submit_thread()
{
  dout(10) << "_submit_thread start" << dendl;

  // 用同一把锁检查队列和进入等待，避免错过生产者通知。
  std::unique_lock locker{submit_mutex};

  // 每次唤醒都重新检查守护进程状态，停止时不再取新项。
  while (!mds->is_daemon_stopping()) {
    // 暂停期间即使队列有数据也要释放锁等待恢复。
    if (pause) {
      submit_cond.wait(locker);
      continue;
    }

    // 从最早的段取队，后续段的控制项不能越过前段事件。
    map<uint64_t,list<PendingEvent> >::iterator it = pending_events.begin();
    // 暂无段时原子释放提交锁休眠，醒来后重新查表。
    if (it == pending_events.end()) {
      submit_cond.wait(locker);
      continue;
    }

    // 上一项的锁外处理已结束，空段键此时才可从待提交表删除。
    if (it->second.empty()) {
      pending_events.erase(it);
      continue;
    }

    // 在解锁前复制当前公共特性和队首内容。
    int64_t features = mdsmap_up_features;
    PendingEvent data = it->second.front();
    // 从链表取走事件但暂留段键，裁剪仍能识别正在处理的段。
    it->second.pop_front();

    // 编码和追加可能耗时或等待缓冲额度，期间允许生产者继续入队。
    locker.unlock();

    // 非空事件才会占用日志字节。
    if (data.le) {
      LogEvent *le = data.le;
      // 事件持有段引用，直到更新段末并销毁事件为止。
      auto&& ls = le->_segment;
      // encode it, with event type
      bufferlist bl;
      // 使用出队时复制的特性掩码生成带类型头的载荷。
      le->encode_with_header(bl, features);

      // 追加前的写尾就是本事件起点。
      uint64_t write_pos = journaler->get_write_pos();

      // 记录起始偏移，边界事件还要替换段的占位起点。
      le->set_start_off(write_pos);
      if (dynamic_cast<SegmentBoundary*>(le)) {
	ls->offset = write_pos;
      }

      if (bl.length() >= event_large_threshold.load()) {
        dout(5) << "large event detected!" << dendl;
        logger->inc(l_mdl_evlrg);
      }

      dout(5) << "_submit_thread " << write_pos << "~" << bl.length()
	      << " : " << *le << dendl;

      // journal it.
      // 返回的写尾包含日志流封装，跨布局周期时可能只写出部分字节，仍须等整条记录安全。
      const uint64_t new_write_pos = journaler->append_entry(bl);  // bl is destroyed.
      // 段末跟随最新追加，后续须与回调完成位置比较。
      ls->end = new_write_pos;

      MDSLogContextBase *fin;
      // 业务完成对象必须支持保存本次写入的目标位置。
      if (data.fin) {
	fin = dynamic_cast<MDSLogContextBase*>(data.fin);
	ceph_assert(fin);
	// 将完成条件绑定到整条事件之后，不能只等待到事件起点。
	fin->set_write_pos(new_write_pos);
      } else {
	// 边界等无业务回调的事件也要在完成后推进安全位置。
	fin = new C_MDL_Flushed(this, new_write_pos);
      }

      // 在释放事件前把独立的完成对象移交给写安全等待路径。
      _wait_for_flush(fin);

      // 请求显式刷写时，在登记回调后推动缓冲区写出。
      if (data.flush)
	journaler->flush();

      if (logger)
	logger->set(l_mdl_wrpos, ls->end);

      // 此后完成路径只需要回调和写位置，事件本体可释放。
      delete le;
    } else {
      // 空事件带通知时形成顺序等待点，不向日志追加数据。
      if (data.fin) {
	Context* fin = dynamic_cast<Context*>(data.fin);
	ceph_assert(fin);
	// 将普通回调包装为可参与有序完成的日志回调。
	C_MDL_Flushed *fin2 = new C_MDL_Flushed(this, fin);
	// 取此刻写尾才能覆盖排在等待标记之前的所有追加。
	fin2->set_write_pos(journaler->get_write_pos());
	// 与真实事件共用相同的批处理或单项完成路径。
	_wait_for_flush(fin2);
      }
      // 纯刷写标记即使没有回调也必须触发写出。
      if (data.flush)
	journaler->flush();
    }

    // 回到队列锁内更新刷写记账，再检查下一个队首。
    locker.lock();
    // 已要求刷写则清零，否则实际追加也会增加记账值。
    if (data.flush)
      unflushed = 0;
    else if (data.le)
      unflushed++;
  }
}

// 为此前提交的内容安排通知，不在此处主动发起刷写。
void MDLog::wait_for_safe(Context* c)
{
  // 在提交锁内区分尚有排队工作和可以直接等待底层的情况。
  submit_mutex.lock();

  bool no_pending = true;
  // 段键仍在也可能表示最后一个事件正处于锁外追加阶段。
  if (!pending_events.empty()) {
    // 将等待项放到最后一段尾部，待消费者处理时再确定目标位置。
    pending_events.rbegin()->second.push_back(PendingEvent(NULL, c));
    no_pending = false;
    // 唤醒消费者处理新增的等待项。
    submit_cond.notify_all();
  }

  // 避免在提交锁内进入底层回调注册路径。
  submit_mutex.unlock();

  // 无待提交项时由包装器转交通知，绕过日志回调队列，不更新 MDLog 的 safe_pos。
  if (no_pending && c)
    journaler->wait_for_flush(new C_IO_Wrapper(mds, c));
}

// 让刷写请求排在此前所有事件之后。
void MDLog::flush()
{
  // 与出队记账串行决定是提交标记还是直接刷写。
  submit_mutex.lock();

  // 先取走当前刷写需求，计数归零不代表写入已确认。
  bool do_flush = unflushed > 0;
  unflushed = 0;
  // 有待处理段时，即使记账为零也追加一个刷写标记。
  if (!pending_events.empty()) {
    pending_events.rbegin()->second.push_back(PendingEvent(NULL, NULL, true));
    // 已由消费者负责刷写，调用线程无需提前刷旧写尾。
    do_flush = false;
    submit_cond.notify_all();
  }

  // 先释放提交锁，再调用内部会自行加锁的日志流接口。
  submit_mutex.unlock();

  // 没有待提交项且存在刷写需求时由当前线程发起。
  if (do_flush)
    journaler->flush();
}

// 恢复运行时唤醒消费者重新检查暂停状态。
void MDLog::kick_submitter()
{
  // 与消费者进入条件等待共用提交锁，避免通知落在检查和休眠之间。
  std::lock_guard l(submit_mutex);
  submit_cond.notify_all();
}

// 封口阻止新事件入队，同时解除当前段不能过期的限制。
void MDLog::cap()
{
  dout(5) << "mark mds is shutting down" << dendl;
  mds_is_shutting_down = true;
}

// 停机先结束追加和裁剪，再中断日志读取并等待后台线程退出。
void MDLog::shutdown()
{
  // 调用者持有秩锁，等待依赖该锁的线程时须暂时释放。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));

  dout(5) << "shutdown" << dendl;
  // 未打开日志时提交线程可能尚未启动。
  if (submit_thread.is_started()) {
    // 先确认退出条件已成立，否则唤醒后消费者可能再次睡眠。
    ceph_assert(mds->is_daemon_stopping());

    // 本线程发起停止时不能等待自己退出。
    if (submit_thread.am_self()) {
      // Called suicide from the thread: trust it to do no work after
      // returning from suicide, and subsequently respect mds->is_daemon_stopping()
      // and fall out of its loop.
    } else {
      // 停机状态已发布，暂放秩锁再与消费者协调唤醒。
      mds->mds_lock.unlock();
      // Because MDS::stopping is true, it's safe to drop mds_lock: nobody else
      // picking it up will do anything with it.

      // 在提交锁内通知，暂停和空队列两种等待都能退出。
      submit_mutex.lock();
      submit_cond.notify_all();
      submit_mutex.unlock();

      // 恢复调用者的秩锁状态，再等待提交循环结束。
      mds->mds_lock.lock();

      submit_thread.join();
    }
  }

  // 先设置退出标志再通知，维护线程不必等到下一周期。
  upkeep_log_trim_shutdown = true;
  cond.notify_one();

  // 维护线程醒来需要重新取得秩锁，等待退出期间让出该锁。
  mds->mds_lock.unlock();
  upkeep_thread.join();
  mds->mds_lock.lock();

  // Replay thread can be stuck inside e.g. Journaler::wait_for_readable,
  // so we need to shutdown the journaler first.
  // 先关闭已安装的日志流，解除重放线程对可读数据的等待。
  if (journaler) {
    journaler->shutdown();
  }

  // 只回收已启动的其他线程，释放秩锁让重放收尾检查停机状态。
  if (replay_thread.is_started() && !replay_thread.am_self()) {
    mds->mds_lock.unlock();
    replay_thread.join();
    mds->mds_lock.lock();
  }

  // 恢复线程也可能正在等秩锁发布结果，等待它时同样让锁。
  if (recovery_thread.is_started() && !recovery_thread.am_self()) {
    mds->mds_lock.unlock();
    recovery_thread.join();
    mds->mds_lock.lock();
  }
}

// 推进打开文件表的持久化进度，让旧段能够解除对该表的依赖。
void MDLog::try_to_commit_open_file_table(uint64_t last_seq)
{
  // 调用者持有提交锁，发起表提交时会短暂释放。
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));

  // 日志已封口时过期路径不再等待打开文件表推进。
  if (mds_is_shutting_down) // shutting down the MDS
    return;

  // 已有提交在途就留给后续轮次复查，不重复发起。
  if (mds->mdcache->open_file_table.is_any_committing())
    return;

  // when there have dirty items, maybe there has no any new log event
  // 表有脏项或提交序号落后任一成立都需要写，即使没有新增日志。
  if (mds->mdcache->open_file_table.is_any_dirty() ||
      last_seq > mds->mdcache->open_file_table.get_committed_log_seq()) {
    // 释放提交锁后高优先级提交到指定段号，返回后恢复持锁约定。
    submit_mutex.unlock();
    mds->mdcache->open_file_table.commit(nullptr, last_seq, CEPH_MSG_PRIO_HIGH);
    submit_mutex.lock();
  }
}

bool MDLog::is_trim_slow() const {
  return (segments.size() > (size_t)(max_segments * log_warn_factor));
}

// 周期检查日志保留规模，停机通知可提前结束休眠。
void MDLog::log_trim_upkeep(void) {
  ceph_pthread_setname("mds-log-trim");

  dout(10) << dendl;

  // 持秩锁读取运行阶段并检查缓存依赖。
  std::unique_lock mds_lock(mds->mds_lock);
  // 唤醒后首先检查停止标志，避免停机时再开始一轮。
  while (!upkeep_log_trim_shutdown.load()) {
    // 仅活动和正在停止的秩负责主动裁剪，备机跟随头中的位置。
    if (mds->is_active() || mds->is_stopping()) {
      MDSPhaseTracker::Timer phase_timer(&mds->phase_tracker, l_mdsp_log_trim);
      // 本轮只发起可进行的过期工作，不阻塞等待所有写回。
      trim();
    }

    // 等待时释放秩锁，按毫秒配置超时或收到通知后重新取得。
    cond.wait_for(mds_lock, g_conf().get_val<std::chrono::milliseconds>("mds_log_trim_upkeep_interval"));
  }
  dout(10) << __func__ << ": finished" << dendl;
}

// 从最旧段开始按压力和速率限制发起过期，再收回连续可移除的前缀。
void MDLog::trim()
{
  // 本轮单独调整事件上限，不改写配置值。
  int max_ev = max_events;

  // 过期可能需要写回元数据，只读文件系统跳过整轮。
  if (mds->mdcache->is_readonly()) {
    dout(10) << "trim, ignoring read-only FS" <<  dendl;
    return;
  }

  // Clamp max_ev to not be smaller than events per segment
  // 正的事件上限至少容纳一个满段再多一项，负值保留为禁用标记。
  if (max_ev > 0 && (uint64_t)max_ev <= events_per_segment) {
    max_ev = events_per_segment + 1;
  }

  // 已持秩锁，再取提交锁以协调待提交段和回调完成位置。
  std::unique_lock locker{submit_mutex};

  // trim!
  dout(10) << "trim " 
	   << segments.size() << " / " << max_segments << " segments, " 
	   << num_events << " / " << max_ev << " events"
	   << ", " << expiring_segments.size() << " (" << expiring_events << ") expiring"
	   << ", " << expired_segments.size() << " (" << expired_events << ") expired"
	   << dendl;

  // 没有段就不能读取最新段号，也无需推动表提交。
  if (segments.empty()) {
    return;
  }

  // 按正在过期的段数相对保留目标的比例提高写回优先级。
  int op_prio = CEPH_MSG_PRIO_LOW +
		(CEPH_MSG_PRIO_HIGH - CEPH_MSG_PRIO_LOW) *
		expiring_segments.size() / max_segments;
  // 积压超过目标时也不超过高优先级上限。
  if (op_prio > CEPH_MSG_PRIO_HIGH)
    op_prio = CEPH_MSG_PRIO_HIGH;

  // 本轮仅统计新进入过期流程的段。
  unsigned new_expiring_segments = 0;

  // 尚存的重放基线不能大于当前段表规模。
  if (pre_segments_size > 0) {
    ceph_assert(segments.size() >= pre_segments_size);
  }

  // 从最小段号向后选择候选，不能越过未完成提交的段。
  map<uint64_t,LogSegmentRef>::iterator p = segments.begin();

  auto trim_start = ceph::coarse_mono_clock::now();
  std::optional<ceph::coarse_mono_time> trim_end;

  // 固定本轮开始时的衰减值，再叠加本轮新发起的数量。
  auto log_trim_counter_start = log_trim_counter.get();
  auto log_trim_threshold = g_conf().get_val<Option::size_t>("mds_log_trim_threshold");

  // 每次重新计算仍需保留的规模，达到目标或限速即停止选择。
  while (p != segments.end()) {
    // throttle - break out of trimmming if we've hit the threshold
    // 达到近期工作量阈值只停止新增过期，稍后仍会处理已过期前缀。
    if (log_trim_counter_start + new_expiring_segments >= log_trim_threshold) {
      auto time_spent = std::chrono::duration<double>::zero();
      if (trim_end) {
	time_spent = std::chrono::duration<double>(*trim_end - trim_start);
      }
      dout(10) << __func__ << ": breaking out of trim loop - trimmed "
	       << new_expiring_segments << " segment(s) in " << time_spent.count()
	       << "s" << dendl;
      break;
    }

    // 正在过期和已过期的段都已计入回收计划，不再作为新增压力。
    unsigned num_remaining_segments = (segments.size() - expired_segments.size() - expiring_segments.size());
    dout(10) << __func__ << ": new_expiring_segments=" << new_expiring_segments
	     << ", num_remaining_segments=" << num_remaining_segments
	     << ", max_segments=" << max_segments << dendl;

    // 段数和启用的事件数约束都满足时结束，负事件上限免除此项。
    if ((num_remaining_segments <= max_segments) &&
	(max_ev < 0 || (num_events - expiring_events - expired_events) <= (uint64_t)max_ev)) {
      dout(10) << __func__ << ": breaking out of trim loop - segments/events fell below ceiling"
	       << " max_segments/max_ev" << dendl;
      break;
    }

    // look at first segment
    // 取出当前段并先移动迭代器，已处理的段可直接跳过。
    auto&& ls = p->second;
    ceph_assert(ls);
    ++p;
    
    // 有待提交段键或段末超过业务回调完成位置时停止，末尾相等可通过位置检查。
    if (pending_events.count(ls->seq) ||
	ls->end > safe_pos) {
      dout(5) << "trim " << *ls << " is not fully flushed yet: safe "
	      << journaler->get_write_safe_pos() << " < end " << ls->end << dendl;
      break;
    }

    // 已有写回在途或已经过期的段都不能再次记账。
    if (expiring_segments.count(ls)) {
      dout(5) << "trim already expiring " << *ls << dendl;
    } else if (expired_segments.count(ls)) {
      dout(5) << "trim already expired " << *ls << dendl;
    } else {
      ceph_assert(expiring_segments.count(ls) == 0);
      // 先把段及事件数计入在途集合，再允许其他路径观察。
      new_expiring_segments++;
      expiring_segments.insert(ls);
      expiring_events += ls->num_events;
      // 过期检查可能提交新事件或同步重新取锁，必须先放开提交锁。
      locker.unlock();

      // 保存段号供返回后重新定位，不能依赖原迭代器仍有效。
      uint64_t last_seq = ls->seq;
      // 以当前积压计算出的优先级尝试兑现本段依赖。
      try_expire(ls, op_prio);
      // 限速按发起次数计，即使异步写回尚未完成也消耗额度。
      log_trim_counter.hit();
      trim_end = ceph::coarse_mono_clock::now();

      // 恢复提交锁后从更大的第一个现存段号继续。
      locker.lock();
      p = segments.lower_bound(last_seq + 1);
    }
  }

  ceph_assert(locker.owns_lock());

  // 即使本轮没有新候选，也推动打开文件表追上最新段。
  try_to_commit_open_file_table(get_last_segment_seq());

  // 尝试发布已有的连续过期范围，内部在写头前释放提交锁。
  _trim_expired_segments(locker);
}

// 一轮依赖全部返回后重新检查段，完成一次等待未必已经满足过期条件。
class C_MaybeExpiredSegment : public MDSInternalContext {
  // 借用负责重试的日志管理器。
  MDLog *mdlog;
  // 跨异步等待持有共享引用，防止段对象提前销毁。
  LogSegmentRef ls;
  // 保留首次发起时选定的写回优先级。
  int op_prio;
  public:
  // 将本轮汇聚结果绑定到具体段及其所属秩。
  C_MaybeExpiredSegment(MDLog *mdl, LogSegmentRef const& s, int p) :
    MDSInternalContext(mdl->mds), mdlog(mdl), ls(s), op_prio(p) {}
  // 先按秩的写错误策略处理失败，若仍可继续则复查依赖。
  void finish(int res) override {
    dout(10) << __func__ << ": ls=" << *ls << ", r=" << res << dendl;
    // 子项失败可能导致缓存转为只读，后续重试入口会检查。
    if (res < 0)
      mdlog->mds->handle_write_error(res);
    // 沿用原优先级重查，不能把一次解冻通知当作目录已提交。
    mdlog->_maybe_expired(ls, op_prio);
  }
};

/**
 * Like MDLog::trim, but instead of trimming to max_segments, trim all but the latest
 * segment.
 */
// 显式发起旧段过期，返回值只报告本次扫描能否继续。
int MDLog::trim_to(SegmentBoundary::seq_t seq)
{
  // 与提交线程串行检查段键和回调进度。
  std::unique_lock locker(submit_mutex);

  dout(10) << __func__ << ": "
           << seq
	   << " " << segments.size()
           << "/" << expiring_segments.size()
           << "/" << expired_segments.size() << dendl;

  uint64_t last_seq = seq;
  // 条件使用逻辑或，段表非空就会覆盖传入序号，传零还要求已有段。
  if (last_seq == 0 || !segments.empty()) {
    last_seq = get_last_segment_seq();
    // 先推动打开文件表，避免旧段长期等待其提交序号。
    try_to_commit_open_file_table(last_seq);
  }

  map<uint64_t,LogSegmentRef>::iterator p = segments.begin();
  // 只处理截止段之前且末尾严格小于安全位置的段，等于时也停下。
  while (p != segments.end() &&
	 p->first < last_seq &&
	 p->second->end < safe_pos) { // next segment should have been started
    auto&& ls = p->second;
    ++p;

    // Caller should have flushed journaler before calling this
    // 即便位置满足要求，队列里仍有段键就需调用方稍后重试。
    if (pending_events.count(ls->seq)) {
      dout(5) << __func__ << ": " << *ls << " has pending events" << dendl;
      // 放锁并报告暂不可继续，前面已发起的过期工作不会回滚。
      locker.unlock();
      return -EAGAIN;
    }

    // 复查时跳过已在过期流程或已过期的段，避免重复累计。
    if (expiring_segments.count(ls)) {
      dout(5) << "trim already expiring " << *ls << dendl;
    } else if (expired_segments.count(ls)) {
      dout(5) << "trim already expired " << *ls << dendl;
    } else {
      ceph_assert(expiring_segments.count(ls) == 0);
      // 持锁登记在途段和对应事件数。
      expiring_segments.insert(ls);
      expiring_events += ls->num_events;
      // 放锁后按默认优先级发起依赖检查，期间可能发生新的提交。
      locker.unlock();

      // 记下下一个可能的序号，实际段号之间允许有间隔。
      uint64_t next_seq = ls->seq + 1;
      try_expire(ls, CEPH_MSG_PRIO_DEFAULT);

      // 重新持锁查表，跳过已经移除的段。
      locker.lock();
      p = segments.lower_bound(next_seq);
    }
  }

  // 只移除当前已满足边界条件的前缀，异步依赖仍可在途。
  _trim_expired_segments(locker);

  return 0;
}


// 在秩锁下检查单段的全部依赖，按是否产生子回调决定下一步。
void MDLog::try_expire(LogSegmentRef const& ls, int op_prio)
{
  // 检查涉及缓存对象和分布式事务状态，需要秩锁保护。
  ceph_assert(ceph_mutex_is_locked(mds->mds_lock));
  // 每轮重新建立汇聚器，避免把前一轮完成当成本轮写回完成。
  MDSGatherBuilder gather_bld(g_ceph_context);
  // 除目录等写回外，未封口且打开文件表的已提交段号不大于本段号时也须等待。
  ls->try_to_expire(mds, gather_bld, op_prio);

  // 只要产生子项就等它们全部返回再复查。
  if (gather_bld.has_subs()) {
    dout(5) << "try_expire expiring " << *ls << dendl;
    // 汇聚回调持有段引用，安装后才允许分发完成通知。
    gather_bld.set_finisher(new C_MaybeExpiredSegment(this, ls, op_prio));
    gather_bld.activate();
  } else {
    dout(10) << "try_expire expired " << *ls << dendl;
    // 没有子项时重新取提交锁，把本段从正在过期状态移出。
    submit_mutex.lock();
    ceph_assert(expiring_segments.count(ls));
    // 同步扣除在途计数，随后由当前段保护条件决定能否计入已过期。
    expiring_segments.erase(ls);
    expiring_events -= ls->num_events;
    // 登记过期并在锁内触发该段等待者。
    _expired(ls);
    submit_mutex.unlock();
  }
  
  logger->set(l_mdl_segexg, expiring_segments.size());
  logger->set(l_mdl_evexg, expiring_events);
}

// 异步依赖返回后判断是否还能开始新一轮写回。
void MDLog::_maybe_expired(LogSegmentRef const& ls, int op_prio)
{
  // 写错后若已转只读，保留在途状态且不再发起写入。
  if (mds->mdcache->is_readonly()) {
    dout(10) << "_maybe_expired, ignoring read-only FS" <<  dendl;
    return;
  }

  dout(10) << "_maybe_expired " << *ls << dendl;
  // 重新枚举依赖，例如上轮只等到解冻时这轮才能提交目录。
  try_expire(ls, op_prio);
}

// 按段号寻找连续过期前缀，只在后继主边界处截断日志。
void MDLog::_trim_expired_segments(auto& locker, MDSContext* ctx)
{
  // 调用者传入已持有的提交锁，函数负责在写头之前释放。
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));
  ceph_assert(locker.owns_lock());

  // trim expired segments?
  // 此值记录已检查的最后过期段号，零表示还没有可截断前缀。
  uint64_t end = 0;
  // 按序扫描，遇到首个未过期段即停止扩展前缀。
  for (auto it = segments.begin(); it != segments.end(); ++it) {
    auto& [seq, ls] = *it;
    dout(20) << __func__ << ": examining " << *ls << dendl;

    // 当前主段自身无需过期，只要它之前已有连续过期段就能保留它作为新起点。
    if (auto msit = major_segments.find(seq); msit != major_segments.end() && end > 0) {
      dout(10) << __func__ << ": expiring up to this major segment seq=" << seq << dendl;
      // 单独累计要交给日志流的字节偏移，不能把段号用作位置。
      uint64_t expire_pos = 0;
      // 再从现存表首逐段结算，遇到本主边界就停。
      for (auto& [seq2, ls2] : segments) {
        if (seq <= seq2) {
          break;
        }
        dout(20) << __func__ << ": expiring " << *ls2 << dendl;
        // 移除已过期记账，段引用还由段表持有。
        expired_events -= ls2->num_events;
        expired_segments.erase(ls2);
        // 每移除一段都相应缩减剩余重放基线，不能减到零以下。
        if (pre_segments_size > 0)
          pre_segments_size--;
        // 此时才扣减保留事件总数。
        num_events -= ls2->num_events;
        logger->inc(l_mdl_evtrm, ls2->num_events);
        logger->inc(l_mdl_segtrm);
        // 最后移除段的末尾就是本次逻辑过期位置。
        expire_pos = ls2->end;
      }
      // 批量擦除前缀，当前主段及其迭代器仍有效。
      segments.erase(segments.begin(), it);
      logger->set(l_mdl_seg, segments.size());
      // 主段索引同样只移除当前边界之前的键。
      major_segments.erase(major_segments.begin(), msit);
      logger->set(l_mdl_segmjr, major_segments.size());

      // 比较底层现有位置，避免回退已推进的过期范围。
      auto jexpire_pos = journaler->get_expire_pos();
      if (jexpire_pos < expire_pos) {
        // 先更新内存位置，底层回收还要等头提交并按布局周期对齐。
        journaler->set_expire_pos(expire_pos);
        logger->set(l_mdl_expos, expire_pos);
      } else {
        logger->set(l_mdl_expos, jexpire_pos);
      }
    }

    // 首个未过期段阻断后续裁剪，即使更晚的段已全部写回。
    if (!expired_segments.count(ls)) {
      dout(10) << __func__ << " waiting for expiry " << *ls << dendl;
      break;
    }

    // 记下连续前缀进度，若后面没有主边界则本段仍保留。
    end = seq;
    dout(10) << __func__ << ": maybe expiring " << *ls << dendl;
  }

  // 放开提交锁，让写头路径的即时完成通知可以重新进入提交逻辑。
  locker.unlock();

  // 即使没有新前缀也要让写头路径处理调用方的可选通知。
  write_head(ctx);
}

// 在依赖清空后决定该段能否正式进入已过期集合。
void MDLog::_expired(LogSegmentRef const& ls)
{
  // 保持在途计数转移和等待者通知处于同一提交锁范围。
  ceph_assert(ceph_mutex_is_locked_by_me(submit_mutex));

  dout(5) << "_expired " << *ls << dendl;

  // 未封口的当前段仍可接收新事件，本次既不标记也不通知。
  if (!mds_is_shutting_down && ls == peek_current_segment()) {
    dout(5) << "_expired not expiring current segment, and !mds_is_shutting_down" << dendl;
  } else {
    // expired.
    // 先发布过期状态并增加已过期事件数，仍保留段表项。
    expired_segments.insert(ls);
    expired_events += ls->num_events;

    // Trigger all waiters
    // 此通知只表示段依赖已解除，后续若需再取提交锁应转到完成线程。
    finish_contexts(g_ceph_context, ls->expiry_waiters);
    
    logger->inc(l_mdl_evex, ls->num_events);
    logger->inc(l_mdl_segex);
  }

  logger->set(l_mdl_ev, num_events);
  logger->set(l_mdl_evexd, expired_events);
  logger->set(l_mdl_segexd, expired_segments.size());
}



// 从已恢复的只读日志启动一轮重放，空区间直接完成。
void MDLog::replay(MDSContext *c)
{
  // 必须已探明日志范围，重放期间不能同时在线追加。
  ceph_assert(journaler->is_active());
  ceph_assert(journaler->is_readonly());

  // empty?
  // 读尾与写尾重合时没有待应用事件，无需启动线程。
  if (journaler->get_read_pos() == journaler->get_write_pos()) {
    dout(10) << "replay - journal empty, done." << dendl;
    // 即使本轮为空也尝试收缩缓存。
    mds->mdcache->trim();
    if (mds->is_standby_replay())
      mds->update_mlogger();
    // 有调用方等待时在当前路径立即报告成功。
    if (c) {
      c->complete(0);
    }
    return;
  }

  // add waiter
  // 非空区间把可选通知留给重放线程统一完成。
  if (c)
    waitfor_replay.push_back(c);

  // go!
  dout(10) << "replay start, from " << journaler->get_read_pos()
	   << " to " << journaler->get_write_pos() << dendl;

  // 首轮不得继承已有事件计数，后续跟随重放可以保留旧段。
  ceph_assert(num_events == 0 || already_replayed);
  // 再次启动前先等待上一轮线程完全退出。
  if (already_replayed) {
    // Ensure previous instance of ReplayThread is joined before
    // we create another one
    replay_thread.join();
  }
  // 记录线程已启动过，供下一轮判断是否需要回收。
  already_replayed = true;

  // 异步读取和应用记录，调用者通过等待列表收到结果。
  replay_thread.create("mds-log-replay");
}


/**
 * Resolve the JournalPointer object to a journal file, and
 * instantiate a Journaler object.  This may re-write the journal
 * if the journal in RADOS appears to be in an old format.
 *
 * This is a separate thread because of the way it is initialized from inside
 * the mds lock, which is also the global objecter lock -- rather than split
 * it up into hard-to-read async operations linked up by contexts, 
 *
 * When this function completes, the `journaler` attribute will be set to
 * a Journaler instance using the latest available serialization format.
 */
// 找到本秩活动日志，处理上次重写残留，再决定能否直接打开。
void MDLog::_recovery_thread(MDSContext *completion)
{
  // 首次打开或重开都应从未安装日志流的状态进入。
  ceph_assert(journaler == NULL);
  // 配置要求的目标格式超出本程序能力时不能开始迁移。
  if (g_conf()->mds_journal_format > JOURNAL_FORMAT_MAX) {
      dout(0) << "Configuration value for mds_journal_format is out of bounds, max is "
              << JOURNAL_FORMAT_MAX << dendl;

      // Oh dear, something unreadable in the store for this rank: require
      // operator intervention.
      // 此处未持秩锁，通过无锁入口报告损坏并终止启动。
      mds->damaged_unlocked();
      ceph_abort();  // damaged should not return
  }

  // First, read the pointer object.
  // If the pointer object is not present, then create it with
  // front = default ino and back = null
  // 使用秩和元数据池定位固定对象，不预设当前活动副本。
  JournalPointer jp(mds->get_nodeid(), mds->get_metadata_pool());
  // 在恢复线程阻塞读取，只有成功时才使用解出的两个位置。
  const int read_result = jp.load(mds->objecter);
  // 仅对象不存在时补建兼容指针，不能把坏内容当成空日志。
  if (read_result == -ENOENT) {
    // 沿用该秩的默认日志编号，back 保持构造时的零值。
    inodeno_t const default_log_ino = MDS_INO_LOG_OFFSET + mds->get_nodeid();
    jp.front = default_log_ino;
    // 先同步保存补建结果，防止随后按未确认的指针打开。
    int write_result = jp.save(mds->objecter);
    // 保存失败时在秩锁内区分正在停机和需要报告损坏的情况。
    if (write_result < 0) {
      std::lock_guard l(mds->mds_lock);
      // 已进入停机就结束线程，不再驱动启动回调。
      if (mds->is_daemon_stopping()) {
        return;
      }
      // 仍在启动却无法建立指针时停止使用该秩。
      mds->damaged();
      ceph_abort();  // damaged should never return
    }
  // 被存储端隔离时重启进程，不尝试改写指针。
  } else if (read_result == -EBLOCKLISTED) {
    derr << "Blocklisted during JournalPointer read!  Respawning..." << dendl;
    mds->respawn();
    ceph_abort(); // Should be unreachable because respawn calls execv
  // 其他读取错误包括解码失败，不能推断任一副本有效。
  } else if (read_result != 0) {
    mds->clog->error() << "failed to read JournalPointer: " << read_result
                       << " (" << cpp_strerror(read_result) << ")";
    // 尚未持有秩锁，交给相应入口报告故障。
    mds->damaged_unlocked();
    ceph_abort();  // Should be unreachable because damaged() calls respawn()
  }

  // If the back pointer is non-null, that means that a journal
  // rewrite failed part way through.  Erase the back journal
  // to clean up.
  // back 非零可能指向切换前的半成品，也可能指向切换后未删的旧日志。
  if (jp.back) {
    // 跟随重放的备机不参与删除，交给活动端完成切换和清理。
    if (mds->is_standby_replay()) {
      dout(1) << "Journal " << jp.front << " is being rewritten, "
        << "cannot replay in standby until an active MDS completes rewrite" << dendl;
      // 取得秩锁后复查停机，避免在退出过程中继续启动。
      std::lock_guard l(mds->mds_lock);
      if (mds->is_daemon_stopping()) {
        return;
      }
      // 备机启动流程收到重试错误后会重启进程，重新读取指针。
      completion->complete(-EAGAIN);
      return;
    }
    dout(1) << "Erasing journal " << jp.back << dendl;
    C_SaferCond erase_waiter;
    // 临时日志流只打开待清理的后端，活动端选择保持不变。
    Journaler back("mdlog", jp.back, mds->get_metadata_pool(),
        CEPH_FS_ONDISK_MAGIC, mds->objecter, logger, l_mdl_jlat,
        mds->finisher);

    // Read all about this journal (header + extents)
    C_SaferCond recover_wait;
    // 先探明后端的布局及范围，再决定能否安全删除。
    back.recover(&recover_wait);
    // 等恢复回调结束后才使用结果，临时对象仍在作用域内。
    int recovery_result = recover_wait.wait();
    // 探测后端时被隔离也必须重启。
    if (recovery_result == -EBLOCKLISTED) {
      derr << "Blocklisted during journal recovery!  Respawning..." << dendl;
      mds->respawn();
      ceph_abort(); // Should be unreachable because respawn calls execv
    // 除被隔离外，恢复 back 的错误均按损坏处理，只有后续擦除才容许 -ENOENT。
    } else if (recovery_result != 0) {
      // Journaler.recover succeeds if no journal objects are present: an error
      // means something worse like a corrupt header, which we can't handle here.
      mds->clog->error() << "Error recovering journal " << jp.front << ": "
        << cpp_strerror(recovery_result);
      // 将恢复失败上报为秩损坏，即使此时处理的是后端。
      mds->damaged_unlocked();
      ceph_assert(recovery_result == 0); // Unreachable because damaged() calls respawn()
    }

    // We could read journal, so we can erase it.
    // 根据已恢复的范围异步擦除后端并等待结果。
    back.erase(&erase_waiter);
    int erase_result = erase_waiter.wait();

    // If we are successful, or find no data, we can update the JournalPointer to
    // reflect that the back journal is gone.
    // 删除结果既非成功也非对象缺失时保留 back，随后仍按 front 打开日志。
    if (erase_result != 0 && erase_result != -ENOENT) {
      derr << "Failed to erase journal " << jp.back << ": " << cpp_strerror(erase_result) << dendl;
    } else {
      dout(1) << "Successfully erased journal, updating journal pointer" << dendl;
      // 删除成功或对象已不存在时才解除清理标记。
      jp.back = 0;
      // 同步覆盖指针，写回失败通过断言终止。
      int write_result = jp.save(mds->objecter);
      // Nothing graceful we can do for this
      ceph_assert(write_result >= 0);
    }
  }

  /* Read the header from the front journal */
  // 始终按前端编号构造要用于重放的日志流。
  Journaler *front_journal = new Journaler("mdlog", jp.front,
      mds->get_metadata_pool(), CEPH_FS_ONDISK_MAGIC, mds->objecter,
      logger, l_mdl_jlat, mds->finisher);

  // Assign to ::journaler so that we can be aborted by ::shutdown while
  // waiting for journaler recovery
  {
    // 在秩锁内发布正在恢复的对象，让停机路径能够中断它。
    std::lock_guard l(mds->mds_lock);
    journaler = front_journal;
    // 从活动日志开始恢复时记录单调时钟起点。
    replay_start_time = ceph::coarse_mono_clock::now();
  }

  C_SaferCond recover_wait;
  // 放开秩锁后读取头并探测实际写尾。
  front_journal->recover(&recover_wait);
  dout(4) << "Waiting for journal " << jp.front << " to recover..." << dendl;
  // 阻塞等待探测完成，此后才能判断磁盘流格式。
  int recovery_result = recover_wait.wait();
  // 当前实例已被隔离时走重启路径。
  if (recovery_result == -EBLOCKLISTED) {
    derr << "Blocklisted during journal recovery!  Respawning..." << dendl;
    mds->respawn();
    ceph_abort(); // Should be unreachable because respawn calls execv
  // 活动日志恢复失败时不能改用 back，它可能指向未写完的副本。
  } else if (recovery_result != 0) {
    mds->clog->error() << "Error recovering journal " << jp.front << ": "
      << cpp_strerror(recovery_result);
    mds->damaged_unlocked();
    ceph_assert(recovery_result == 0); // Unreachable because damaged() calls respawn()
  }
  dout(4) << "Journal " << jp.front << " recovered." << dendl;

  /* Check whether the front journal format is acceptable or needs re-write */
  // 磁盘格式超过可读上限时，即使备机也不能继续。
  if (front_journal->get_stream_format() > JOURNAL_FORMAT_MAX) {
    dout(0) << "Journal " << jp.front << " is in unknown format " << front_journal->get_stream_format()
            << ", does this MDS daemon require upgrade?" << dendl;
    {
      // 对已发布对象的撤销和启动通知都在秩锁内完成。
      std::lock_guard l(mds->mds_lock);
      // 停机时先撤销共享入口再销毁本次恢复的对象。
      if (mds->is_daemon_stopping()) {
        journaler = NULL;
        delete front_journal;
        return;
      }
      // 未停机时向打开方报告不支持的磁盘格式。
      completion->complete(-EINVAL);
    }
  // 备机容忍可读旧格式，其他实例只在格式低于配置时升级。
  } else if (mds->is_standby_replay() || front_journal->get_stream_format() >= g_conf()->mds_journal_format) {
    /* The journal is of configured format, or we are in standbyreplay and will
     * tolerate replaying old journals until we have to go active. Use front_journal as
     * our journaler attribute and complete */
    dout(4) << "Recovered journal " << jp.front << " in format " << front_journal->get_stream_format() << dendl;
    {
      // 持秩锁为将来转入写模式安装错误处理器。
      std::lock_guard l(mds->mds_lock);
      journaler->set_write_error_handler(new C_MDL_WriteError(this));
      // 停机后不再发出会推动启动状态机的通知。
      if (mds->is_daemon_stopping()) {
        return;
      }
      // 打开成功只说明日志可用，具体重放或追加由调用方选择。
      completion->complete(0);
    }
  } else {
    /* Hand off to reformat routine, which will ultimately set the
     * completion when it has done its thing */
    dout(1) << "Journal " << jp.front << " has old format "
      << front_journal->get_stream_format() << ", it will now be updated" << dendl;
    // 迁移流程接管旧日志及完成通知，当前分支不再重复回调。
    _reformat_journal(jp, front_journal, completion);
  }
}

/**
 * Blocking rewrite of the journal to a new file, followed by
 * swap of journal pointer to point to the new one.
 *
 * We write the new journal to the 'back' journal from the JournalPointer,
 * swapping pointers to make that one the front journal only when we have
 * safely completed.
 */
// 在另一 inode 上转写旧流，通过分阶段保存指针确定重启时的有效副本。
void MDLog::_reformat_journal(JournalPointer const &jp_in, Journaler *old_journal, MDSContext *completion)
{
  // 迁移依赖已解析的指针、原日志流和最终通知。
  ceph_assert(!jp_in.is_null());
  ceph_assert(completion != NULL);
  ceph_assert(old_journal != NULL);

  // 使用本地副本逐步构造要持久化的双日志状态。
  JournalPointer jp = jp_in;

  /* Set JournalPointer.back to the location we will write the new journal */
  // 同一秩的两个保留编号可在多次格式升级之间交替使用。
  inodeno_t primary_ino = MDS_INO_LOG_OFFSET + mds->get_nodeid();
  inodeno_t secondary_ino = MDS_INO_LOG_BACKUP_OFFSET + mds->get_nodeid();
  // 选择非活动编号作为目标，转写期间前端仍指向旧日志。
  jp.back = (jp.front == primary_ino ? secondary_ino : primary_ino);
  // 先持久化清理标记，再写目标文件，中断后恢复线程能找到残留。
  int write_result = jp.save(mds->objecter);
  ceph_assert(write_result == 0);

  /* Create the new Journaler file */
  // 为后端创建独立写入流，不改变已发布的活动日志入口。
  Journaler *new_journal = new Journaler("mdlog", jp.back,
      mds->get_metadata_pool(), CEPH_FS_ONDISK_MAGIC, mds->objecter, logger, l_mdl_jlat, mds->finisher);
  dout(4) << "Writing new journal header " << jp.back << dendl;
  // 保留原文件布局，仅按配置更新日志流格式。
  file_layout_t new_layout = old_journal->get_layout();
  // 新流默认只读，创建前先允许写入。
  new_journal->set_writeable();
  // 初始化新流的起始位置和目标封装格式。
  new_journal->create(&new_layout, g_conf()->mds_journal_format);

  /* Write the new journal header to RADOS */
  C_SaferCond write_head_wait;
  // 先提交新头再转写事件，等待器在当前线程阻塞。
  new_journal->write_head(&write_head_wait);
  // 此处等待完成但没有单独检查等待返回码。
  write_head_wait.wait();

  // Read in the old journal, and whenever we have readable events,
  // write them to the new journal.
  // 外层状态保存源日志读取错误，后面单条读取另有同名布尔值。
  int r = 0;

  // In old format journals before event_seq was introduced, the serialized
  // offset of a SubtreeMap message in the log is used as the unique ID for
  // a log segment.  Because we change serialization, this will end up changing
  // for us, so we have to explicitly update the fields that point back to that
  // log segment.
  // 未携带序号的边界以偏移作段号，转写后须修正截断完成记录引用的旧起点。
  std::map<LogSegment::seq_t, LogSegment::seq_t> segment_pos_rewrite;

  // The logic in here borrowed from replay_thread expects mds_lock to be held,
  // e.g. between checking readable and doing wait_for_readable so that journaler
  // state doesn't change in between.
  uint32_t events_transcribed = 0;
  // 按源日志顺序逐条转写，让后续事件能够查到前面建立的段号映射。
  while (1) {
    // 底层自行等待完整记录、读尾或错误，等待期间会释放日志流内部锁。
    old_journal->check_isreadable();
    // 记录读取错误并退出循环，后续断言阻止切换活动副本。
    if (old_journal->get_error()) {
      r = old_journal->get_error();
      dout(0) << "_replay journaler got error " << r << ", aborting" << dendl;
      break;
    }

    // 没有可读记录且到达写尾才正常结束复制。
    if (!old_journal->is_readable() &&
	old_journal->get_read_pos() == old_journal->get_write_pos())
      break;

    // Read one serialized LogEvent
    // 经过等待并排除尾端后应当有完整事件可取。
    ceph_assert(old_journal->is_readable());
    bufferlist bl;
    // 先记源记录起点，读取成功后读位置将前移。
    uint64_t le_pos = old_journal->get_read_pos();
    // 局部布尔量只表示本次是否取到一条记录。
    bool r = old_journal->try_read_entry(bl);
    // 若取记录时才出现错误，回到循环顶部由外层状态统一接收。
    if (!r && old_journal->get_error())
      continue;
    ceph_assert(r);

    // Update segment_pos_rewrite
    // 先解码以查找需要修正的位置引用，未改动时仍复用原字节。
    auto le = LogEvent::decode_event(bl.cbegin());
    if (le) {
      bool modified = false;

      // 只有段边界可能为后续记录提供新的段号映射。
      if (auto sb = dynamic_cast<SegmentBoundary*>(le.get()); sb) {
        // 显式序号不依赖字节布局，零序号才按位置换算。
        if (sb->get_seq() == 0) {
          // A non-explicit event seq: the effective sequence number 
          // of this segment is it's position in the old journal and
          // the new effective sequence number will be its position
          // in the new journal.
          // 当前目标写尾正是这条边界即将占用的新起点。
          segment_pos_rewrite[le_pos] = new_journal->get_write_pos();
          dout(20) << __func__ << " discovered segment seq mapping "
            << le_pos << " -> " << new_journal->get_write_pos() << dendl;
        }
      } else {
        // 非边界事件沿用普通事件的序号递增规则。
        event_seq++;
      }

      // Rewrite segment references if necessary
      // 部分事件没有元数据载荷，只有存在时才检查截断完成引用。
      EMetaBlob *blob = le->get_metablob();
      if (blob) {
        // 只改写命中映射的旧段号，返回值决定是否重新编码。
        modified = blob->rewrite_truncate_finish(mds, segment_pos_rewrite);
      }

      // Zero-out expire_pos in subtreemap because offsets have changed
      // (expire_pos is just an optimization so it's safe to eliminate it)
      // 子树图内的过期位置属于旧流，不能直接带入新的字节布局。
      if (le->get_type() == EVENT_SUBTREEMAP
          || le->get_type() == EVENT_SUBTREEMAP_TEST) {
        auto& sle = dynamic_cast<ESubtreeMap&>(*le);
        dout(20) << __func__ << " zeroing expire_pos in subtreemap event at "
          << le_pos << " seq=" << sle.get_seq() << dendl;
        // 清零使重放跳过这条位置提示，强制重新编码子树图。
        sle.expire_pos = 0;
        modified = true;
      }

      // 仅内容发生变化时替换原载荷。
      if (modified) {
        // 清空旧字节后按当前在线秩共同特性编码完整事件。
        bl.clear();
        le->encode_with_header(bl, mds->mdsmap->get_up_features());
      }
    // 解码返回空时仍保留原始载荷，迁移本身不执行重放的损坏策略。
    } else {
      // Failure from LogEvent::decode, our job is to change the journal wrapper,
      // not validate the contents, so pass it through.
      dout(1) << __func__ << " transcribing un-decodable LogEvent at old position "
        << old_journal->get_read_pos() << ", new position " << new_journal->get_write_pos()
        << dendl;
    }

    // Write (buffered, synchronous) one serialized LogEvent
    events_transcribed += 1;
    // 无论是否重新编码，都让新日志流按目标格式追加一条记录。
    new_journal->append_entry(bl);
  }

  dout(1) << "Transcribed " << events_transcribed << " events, flushing new journal" << dendl;
  C_SaferCond flush_waiter;
  // 若写尾已等于发出位置，Journaler 可直接通知，不能仅凭此回调断定在途写已完成。
  new_journal->flush(&flush_waiter);
  // 等待结果未赋给外层状态，下一条断言检查的是源读取状态。
  flush_waiter.wait();

  // If failed to rewrite journal, leave the part written journal
  // as garbage to be cleaned up next startup.
  // 源读取失败则在交换前中止，已保存的后端标记可供下次清理。
  ceph_assert(r == 0);

  /* Now that the new journal is safe, we can flip the pointers */
  // 交换后 front 指向新日志，back 指向待删除的旧日志。
  inodeno_t const tmp = jp.front;
  jp.front = jp.back;
  jp.back = tmp;
  // 同步保存这次交换，确认成功前不能删除旧日志。
  write_result = jp.save(mds->objecter);
  ceph_assert(write_result == 0);

  /* Delete the old journal to free space */
  dout(1) << "New journal flushed, erasing old journal" << dendl;
  C_SaferCond erase_waiter;
  // 只在指针切换成功后擦除原日志的数据和头。
  old_journal->erase(&erase_waiter);
  // 此处要求删除结果严格成功，区别于重启清理时允许对象已缺失。
  int erase_result = erase_waiter.wait();
  ceph_assert(erase_result == 0);
  {
    // 在秩锁下协调旧实例释放、新实例发布和停机。
    std::lock_guard l(mds->mds_lock);
    // 停机时释放未发布的新实例，已交换的磁盘指针仍可指引下次恢复。
    if (mds->is_daemon_stopping()) {
      delete new_journal;
      return;
    }
    // 确认全局入口仍指向原实例，清空后再销毁。
    ceph_assert(journaler == old_journal);
    journaler = NULL;
    delete old_journal;

    /* Update the pointer to reflect we're back in clean single journal state. */
    // 原日志已删除，最后一次保存解除后端清理标记。
    jp.back = 0;
    // 持有秩锁同步保存清理结果，确认固定指针只指向新日志。
    write_result = jp.save(mds->objecter);
    ceph_assert(write_result == 0);

    /* Reset the Journaler object to its default state */
    dout(1) << "Journal rewrite complete, continuing with normal startup" << dendl;
    // 发布前再次检查退出条件，未移交的新实例由本线程释放。
    if (mds->is_daemon_stopping()) {
      delete new_journal;
      return;
    }
    // 把新流交给管理器并恢复为打开流程需要的只读模式。
    journaler = new_journal;
    journaler->set_readonly();
    // 为后续允许写入时的失败安装秩级处理器。
    journaler->set_write_error_handler(new C_MDL_WriteError(this));

    /* Trigger completion */
    // 已发布后若停机，只跳过通知，对象由管理器负责释放。
    if (mds->is_daemon_stopping()) {
      return;
    }
    // 指针和内存入口均已切换，通知启动流程继续。
    completion->complete(0);
  }
}


// i am a separate thread
// 逐条重建段索引和元数据缓存，向本轮等待者返回读取结果。
void MDLog::_replay_thread()
{
  dout(10) << __func__ << ": start time: " << replay_start_time << ", now: "
           << ceph::coarse_mono_clock::now() << dendl;

  // loop
  // 外层状态保存本轮最终结果，单次取记录的布尔值另有作用域。
  int r = 0;
  // 每轮先等待可读性，再区分出错、到尾和取得完整事件。
  while (1) {
    auto sleep_time = g_conf().get_val<std::chrono::milliseconds>("mds_delay_journal_replay_for_testing");
    if (unlikely(sleep_time > 0ms)) {
      dout(10) << __func__ << ": sleeping for " << sleep_time << "ms" << dendl;
      std::this_thread::sleep_for(sleep_time);
    }
    // wait for read?
    // 等待数据时不持秩锁，日志流内部在唤醒后重新检查读写位置。
    journaler->check_isreadable(); 
    // 先处理底层错误，不能仅因读写位置相同就宣告成功。
    if (journaler->get_error()) {
      r = journaler->get_error();
      dout(0) << "_replay journaler got error " << r << ", aborting" << dendl;
      // 对象缺失是否可恢复取决于当前是否跟随其他写入者。
      if (r == -ENOENT) {
        // 备机可能落后于活动端的裁剪进度，启动流程收到重试错误后会重启进程。
        if (mds->is_standby_replay()) {
          // journal has been trimmed by somebody else
          r = -EAGAIN;
        } else {
          // 非备机缺失日志对象时不能跳过未知范围，报告秩损坏。
          mds->clog->error() << "missing journal object";
          mds->damaged_unlocked();
          ceph_abort();  // Should be unreachable because damaged() calls respawn()
        }
      // 偏移无效时先判断已知的过期位置是否越过读游标。
      } else if (r == -EINVAL) {
        // 读游标落在已过期范围内时，按日志流是否只读决定如何收尾。
        if (journaler->get_read_pos() < journaler->get_expire_pos()) {
          // this should only happen if you're following somebody else
          // 此分支实际检查只读标志，满足时把错误转换为可重试。
          if(journaler->is_readonly()) {
            dout(0) << "expire_pos is higher than read_pos, returning EAGAIN" << dendl;
            r = -EAGAIN;
          } else {
            // 可写流出现这种位置关系被视为损坏。
            mds->clog->error() << "invalid journaler offsets";
            mds->damaged_unlocked();
            ceph_abort();  // Should be unreachable because damaged() calls respawn()
          }
        } else {
          /* re-read head and check it
           * Given that replay happens in a separate thread and
           * the MDS is going to either shut down or restart when
           * we return this error, doing it synchronously is fine
           * -- as long as we drop the main mds lock--. */
          // 现有头不能解释偏移错误时重新读取，避免用过时的过期位置判断。
          C_SaferCond reread_fin;
          // 在重放线程等待头更新，无需持有秩锁阻塞其他工作。
          journaler->reread_head(&reread_fin);
          int err = reread_fin.wait();
          // 重新读取失败时只有备机发现头消失可以转为重试。
          if (err) {
            // 活动端重写可能移走旧头，备机须重新发现当前日志。
            if (err == -ENOENT && mds->is_standby_replay()) {
              r = -EAGAIN;
              dout(1) << "Journal header went away while in standby replay, journal rewritten?"
                      << dendl;
              break;
            } else {
                dout(0) << "got error while reading head: " << cpp_strerror(err)
                        << dendl;

                mds->clog->error() << "error reading journal header";
                // 其他头读取失败无法确认剩余范围，终止恢复。
                mds->damaged_unlocked();
                ceph_abort();  // Should be unreachable because damaged() calls
                            // respawn()
            }
          }
	  // 按新头的过期位置清理本地旧段。
	  standby_trim_segments();
          // 若新位置仍未越过读游标，保留原参数错误交给上层。
          if (journaler->get_read_pos() < journaler->get_expire_pos()) {
            dout(0) << "expire_pos is higher than read_pos, returning EAGAIN" << dendl;
            r = -EAGAIN;
          }
        }
      }
      // 所有底层错误均结束本轮，重试由外层启动流程决定。
      break;
    }

    // 没有错误且读到当前写尾，才正常结束本轮。
    if (journaler->get_read_pos() == journaler->get_write_pos()) {
      dout(10) << "_replay: read_pos == write_pos" << dendl;
      break;
    }
    
    // read it
    // 读取会推进游标，先保留事件的起始字节位置。
    uint64_t pos = journaler->get_read_pos();
    bufferlist bl;
    // 本地布尔量只说明本次读取是否成功，不覆盖外层返回码。
    bool r = journaler->try_read_entry(bl);
    // 取记录过程中出现错误时回到顶部统一分类。
    if (!r && journaler->get_error())
      continue;
    // 排除错误和读尾后仍未得到完整记录则违反读取约定。
    ceph_assert(r);
    
    // unpack event
    // 解开公共头并按类型构造子类，当前迭代器只覆盖一条事件。
    auto le = LogEvent::decode_event(bl.cbegin());
    // 返回空表示无法得到可重放事件，下面按配置决定是否丢弃。
    if (!le) {
      dout(0) << "_replay " << pos << "~" << bl.length() << " / " << journaler->get_write_pos() 
	      << " -- unable to decode event" << dendl;
      dout(0) << "dump of unknown or corrupt event:\n";
      bl.hexdump(*_dout);
      *_dout << dendl;

      mds->clog->error() << "corrupt journal event at " << pos << "~"
                         << bl.length() << " / "
                         << journaler->get_write_pos();
      // 显式允许跳过时游标已经前移，本条不会计入段内事件。
      if (skip_corrupt_events) {
        continue;
      } else {
        // 不允许跳过时报告损坏，不能继续应用后续依赖事件。
        mds->damaged_unlocked();
        ceph_abort();  // Should be unreachable because damaged() calls
                    // respawn()
      }
    // 已有段时忽略中途出现的封口事件，后续普通记录仍归前段。
    } else if (!segments.empty() && dynamic_cast<ELid*>(le.get())) {
      /* This can reasonably happen when a up:stopping MDS restarts after
       * writing ELid. We will merge with the previous segment.
       * We are enforcing the constraint that ESubtreeMap should begin
       * the journal.
       */
      dout(20) << "found ELid not at the start of the journal" << dendl;
      continue;
    }
    // 起始位置供子类重放使用，末尾另取读取后的游标。
    le->set_start_off(pos);

    // 重放按边界接口恢复段表，无需重新运行在线切段策略。
    if (auto sb = dynamic_cast<SegmentBoundary*>(le.get()); sb) {
      // 先读取边界中持久化的序号。
      auto seq = sb->get_seq();
      // 正序号直接恢复事件计数基准，避免依赖当前流布局。
      if (seq > 0) {
        event_seq = seq;
      } else {
        // 旧格式边界和只编码时间戳的 EResetJournal 都用记录起始偏移作段号。
        event_seq = pos;
      }
      // 用实际起点创建段，后面计入本事件时再推进段末。
      segments[event_seq] = std::make_shared<LogSegment>(event_seq, pos);
      logger->set(l_mdl_seg, segments.size());
      // 主边界可建立重放起点，并重置普通段计数。
      if (sb->is_major_segment_boundary()) {
        major_segments.insert(event_seq);
        logger->set(l_mdl_segmjr, major_segments.size());
	minor_segments_since_last_major_segment = 0;
      } else {
	// 普通段也计入后续切段维护，但不能替代主边界。
	++minor_segments_since_last_major_segment;
      }
    } else {
      // 非边界事件从最近恢复出的序号继续递增。
      event_seq++;
    }

    // 即使已有普通段，缺少主边界仍无法确定重放所需的初始状态。
    if (major_segments.empty()) {
      dout(0) << __func__ << " " << pos << "~" << bl.length() << " / "
              << journaler->get_write_pos() << " " << le->get_stamp()
              << " -- waiting for major segment."
              << dendl;
      dout(0) << " Log event is " << *le << dendl;
      // 允许跳过时继续寻找主边界，本条不进入子类重放。
      if (skip_unbounded_events) {
        dout(5) << __func__ << " skipping!" << dendl;
        continue;
      } else {
        // 严格模式下缺失主边界会中断启动。
        mds->damaged_unlocked();
        ceph_abort();  // Should be unreachable because damaged() calls
                       // respawn()
      }
    }

    dout(10) << "_replay " << pos << "~" << bl.length() << " / " << journaler->get_write_pos()
             << " " << le->get_stamp() << ": " << *le << dendl;
    // 先绑定当前段，让更新事件能恢复脏对象和事务依赖。
    le->_segment = get_current_segment();    // replay may need this
    // 本段事件数包含实际应用的边界事件。
    le->_segment->num_events++;
    // 读取后的游标指向下一条记录，段的有效范围不含该位置。
    le->_segment->end = journaler->get_read_pos();
    // 同步恢复全局保留事件数，供接管后的裁剪判断使用。
    num_events++;
    logger->set(l_mdl_ev, num_events);

    {
      // 取得秩锁后再修改共享缓存，读取和解码均在锁外完成。
      std::lock_guard l(mds->mds_lock);
      // 若守护进程已经退出服务，放弃本条及本轮启动通知。
      if (mds->is_daemon_stopping()) {
        return;
      }
      logger->inc(l_mdl_replayed);
      // 由具体事件应用元数据，例如更新事件还会恢复未提交的主导请求。
      le->replay(mds);
    }

    logger->set(l_mdl_rdpos, pos);
    logger->set(l_mdl_expos, journaler->get_expire_pos());
    logger->set(l_mdl_wrpos, journaler->get_write_pos());
  }

  // done!
  // 正常退出必须已经消费到本轮写尾，错误退出可停在中间。
  if (r == 0) {
    ceph_assert(journaler->get_read_pos() == journaler->get_write_pos());
    dout(10) << "_replay - complete, " << num_events
	     << " events" << dendl;

    logger->set(l_mdl_expos, journaler->get_expire_pos());
  }

  // 重放没有在线提交回调，收尾时直接从底层写安全位置初始化裁剪上界。
  safe_pos = journaler->get_write_safe_pos();

  dout(10) << "_replay_thread kicking waiters" << dendl;
  {
    // 在秩锁下统一交还重放结果，防止与停机状态切换交错。
    std::lock_guard l(mds->mds_lock);
    // 已进入停机时不再启动后续阶段。
    if (mds->is_daemon_stopping()) {
      return;
    }
    // 在回调可能触发下一阶段前记录本轮留存的段数基线。
    pre_segments_size = segments.size();  // get num of logs when replay is finished
    // 将外层状态一次分发给本轮等待者，包括需要重新定位的重试错误。
    finish_contexts(g_ceph_context, waitfor_replay, r);  
  }

  dout(10) << "_replay_thread finish" << dendl;
}

// 备机依据活动端已公布的过期位置清理本地缓存和段引用。
void MDLog::standby_trim_segments()
{
  dout(10) << "standby_trim_segments" << dendl;
  // 一轮使用同一个字节位置快照，保持各项清理范围一致。
  uint64_t expire_pos = journaler->get_expire_pos();
  dout(10) << " expire_pos=" << expire_pos << dendl;

  // 先让打开文件表清理不再需要的已销毁 inode 记录。
  mds->mdcache->open_file_table.trim_destroyed_inos(expire_pos);

  bool removed_segment = false;
  // 从最旧段开始逐段删除，每轮重新取得表首。
  while (have_any_segments()) {
    auto&& ls = get_oldest_segment();
    dout(10) << " maybe trim " << *ls << dendl;

    // 最旧段尚有字节超出过期位置时，后面的段也应保留。
    if (ls->end > expire_pos) {
      dout(10) << " won't remove, not expired!" << dendl;
      break;
    }

    // 即使最后一段完全落在过期范围内，也保留它承接后续记录。
    if (segments.size() == 1) {
      dout(10) << " won't remove, last segment!" << dendl;
      break;
    }

    dout(10) << " removing segment" << dendl;
    // 趁段引用仍有效时先清理关联的缓存状态。
    mds->mdcache->standby_trim_segment(ls);
    // 移除表首后本轮借用的引用不再可用。
    remove_oldest_segment();
    // 对应减少重放结束时记录的基线，零时避免下溢。
    if (pre_segments_size > 0) {
      --pre_segments_size;
    }
    removed_segment = true;
  }

  // 只有实际释放过段依赖才进一步尝试收缩缓存。
  if (removed_segment) {
    dout(20) << " calling mdcache->trim!" << dendl;
    mds->mdcache->trim();
  } else {
    dout(20) << " removed no segments!" << dendl;
  }
}

void MDLog::dump_replay_status(Formatter *f) const
{
  f->open_object_section("replay_status");
  f->dump_unsigned("journal_read_pos", journaler ? journaler->get_read_pos() : 0);
  f->dump_unsigned("journal_write_pos", journaler ? journaler->get_write_pos() : 0);
  f->dump_unsigned("journal_expire_pos", journaler ? journaler->get_expire_pos() : 0);
  f->dump_unsigned("num_events", get_num_events());
  f->dump_unsigned("num_segments", get_num_segments());
  f->close_section();
}


// 按变更键分别更新运行参数，批量回调模式仍沿用启动时的选择。
void MDLog::handle_conf_change(const std::set<std::string>& changed, const MDSMap& mdsmap)
{
  if (changed.count("mds_debug_subtrees")) {
    debug_subtrees = g_conf().get_val<bool>("mds_debug_subtrees");
  }
  if (changed.count("mds_log_event_large_threshold")) {
    event_large_threshold = g_conf().get_val<uint64_t>("mds_log_event_large_threshold");
  }
  // 修改下一次在线切段检查使用的事件数阈值。
  if (changed.count("mds_log_events_per_segment")) {
    events_per_segment = g_conf().get_val<uint64_t>("mds_log_events_per_segment");
  }
  // 完成线程在下一次批量唤醒时重新读取条数上限。
  if (changed.count("mds_log_safe_batch_max")) {
    safe_batch_max = g_conf().get_val<uint64_t>("mds_log_safe_batch_max");
  }
  // 更新每批持秩锁的微秒预算，零取消时间限制。
  if (changed.count("mds_log_safe_batch_max_us")) {
    safe_batch_max_us = g_conf().get_val<uint64_t>("mds_log_safe_batch_max_us");
  }
  // 修改周期裁剪的事件规模目标，负值禁用该项限制。
  if (changed.count("mds_log_max_events")) {
    max_events = g_conf().get_val<int64_t>("mds_log_max_events");
  }
  // 新段数目标也参与过期写回的优先级计算。
  if (changed.count("mds_log_max_segments")) {
    max_segments = g_conf().get_val<uint64_t>("mds_log_max_segments");
  }
  // 先更新暂停状态，恢复时还需要唤醒休眠中的消费者。
  if (changed.count("mds_log_pause")) {
    pause = g_conf().get_val<bool>("mds_log_pause");
    // 只有取消暂停才需要主动通知，暂停不会撤回正在追加的事件。
    if (!pause) {
      kick_submitter();
    }
  }
  // 单独控制事件解码返回空时能否继续重放。
  if (changed.count("mds_log_skip_corrupt_events")) {
    skip_corrupt_events = g_conf().get_val<bool>("mds_log_skip_corrupt_events");
  }
  // 单独控制缺少主段起点时能否越过该条记录。
  if (changed.count("mds_log_skip_unbounded_events")) {
    skip_unbounded_events = g_conf().get_val<bool>("mds_log_skip_unbounded_events");
  }
  // 用新衰减率重建计数器，之前累计的工作量不沿用。
  if (changed.count("mds_log_trim_decay_rate")){
    log_trim_counter = DecayCounter(g_conf().get_val<double>("mds_log_trim_decay_rate"));
  }
  if (changed.count("mds_log_warn_factor")) {
    log_warn_factor = g_conf().get_val<double>("mds_log_warn_factor");
  }
  // 下一次切段维护按新阈值比较已有普通段计数。
  if (changed.count("mds_log_minor_segments_per_major_segment")) {
    minor_segments_per_major_segment = g_conf().get_val<uint64_t>("mds_log_minor_segments_per_major_segment");
  }
}
