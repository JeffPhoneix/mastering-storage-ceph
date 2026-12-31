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
#ifndef CEPH_MDLOG_H
#define CEPH_MDLOG_H

#include "common/fair_mutex.h"
#include "include/common_fwd.h"

enum {
  l_mdl_first = 5000,
  l_mdl_evlrg,
  l_mdl_evadd,
  l_mdl_evex,
  l_mdl_evtrm,
  l_mdl_ev,
  l_mdl_evexg,
  l_mdl_evexd,
  l_mdl_segadd,
  l_mdl_segex,
  l_mdl_segtrm,
  l_mdl_seg,
  l_mdl_segmjr,
  l_mdl_segexg,
  l_mdl_segexd,
  l_mdl_expos,
  l_mdl_wrpos,
  l_mdl_rdpos,
  l_mdl_jlat,
  l_mdl_replayed,
  l_mdl_last,
};

#include "include/fs_types.h" // for inodeno_t
#include "include/types.h"
#include "include/Context.h"

#include "common/DecayCounter.h"
#include "common/Thread.h"

#include "LogSegment.h"
#include "SegmentBoundary.h"
#include "LogSegmentRef.h"

#include <atomic>
#include <deque>
#include <list>
#include <map>
#include <set>
#include <string>
#include <vector>

struct EstimatedReplayTime;
class Journaler;
class JournalPointer;
class LogEvent;
class MDSContext;
class MDSLogContextBase;
class MDSMap;
class MDSRank;
class LogSegment;
class ESubtreeMap;

struct BacktraceBatch;

// 管理单个秩的元数据日志，连接请求排队、恢复重放和按段回收。
class MDLog {
public:

  // 绑定所属秩并启动周期裁剪，日志流另由创建或打开路径建立。
  MDLog(MDSRank *m);
  // 调用方应先停止后台线程，再释放日志流及统计资源。
  ~MDLog();

  // 返回正在等待依赖的段集合，调用方可逐段登记过期通知。
  const std::set<LogSegmentRef> &get_expiring_segments() const
  {
    return expiring_segments;
  }

  void create_logger();
  // 将写提示交给已建立的日志流。
  void set_write_iohint(unsigned iohint_flags);

  // 探测最新段，尚未建段时返回可引用的空指针。
  LogSegmentRef const& peek_current_segment() {
    static LogSegmentRef const nullsegment = nullptr;
    return segments.empty() ? nullsegment : segments.rbegin()->second;
  }

  // 已有边界事件时取序号最大的段，跨段表变更须自行保存共享引用。
  LogSegmentRef const& get_current_segment() { 
    ceph_assert(!segments.empty());
    return segments.rbegin()->second;
  }

  // 按边界序号查找，未找到时返回指向静态空共享指针的引用。
  LogSegmentRef const& get_segment(LogSegment::seq_t seq) {
    static LogSegmentRef const nullsegment = nullptr;
    auto it = segments.find(seq);
    if (it != segments.end()) {
      return it->second;
    } else {
      return nullsegment;
    }
  }

  // 供备机逐轮确认仍有可检查的旧段。
  bool have_any_segments() const {
    return !segments.empty();
  }

  void flush_logger();

  // 在线裁剪移除段时扣减事件数，备机清理本地段时不扣减。
  uint64_t get_num_events() const { return num_events; }
  // 段表覆盖当前段和等待裁剪的历史段。
  uint64_t get_num_segments() const { return segments.size(); }

  auto get_debug_subtrees() const {
    return events_per_segment;
  }
  // 返回周期裁剪采用的段数上限。
  auto get_max_segments() const {
    return max_segments;
  }

  // 返回下一条待读记录的字节位置。
  uint64_t get_read_pos() const;
  // 返回追加末尾的字节位置，可能仍有数据在缓冲区。
  uint64_t get_write_pos() const;
  // 暴露底层写安全位置，裁剪另查本类回调完成后维护的成员。
  uint64_t get_safe_pos() const;
  // 借出当前日志流，重新打开时原对象会被释放。
  Journaler *get_journaler() { return journaler; }
  // 用段表判断是否已建段，不能据此推断磁盘上是否有数据。
  bool empty() const { return segments.empty(); }

  // 取最近主边界的序号，调用前必须已有主段。
  uint64_t get_last_major_segment_seq() const {
    ceph_assert(!major_segments.empty());
    return *major_segments.rbegin();
  }
  // 取段表最大键，普通段也参与比较。
  uint64_t get_last_segment_seq() const {
    ceph_assert(!segments.empty());
    return segments.rbegin()->first;
  }

  // 封口后不再接收新事件，当前段也可被标为过期。
  bool is_capped() const { return mds_is_shutting_down; }
  // 在停机流程中封闭在线追加入口。
  void cap();

  // 唤醒因暂停或无任务而睡眠的提交线程。
  void kick_submitter();
  // 在秩锁下开始停机，唤醒并回收仍在运行的后台线程。
  void shutdown();

  // 根据已提交日志头的过期位置完成对应等待者。
  void finish_head_waiters();

  // 调用方持有秩锁并移交事件，返回值是本次事件序号。
  LogSegment::seq_t submit_entry(LogEvent *e, MDSLogContextBase* c = 0) {
    // 先持秩锁再持提交锁，使事件与其触发的切段标记连续入队。
    std::lock_guard l(submit_mutex);
    // 保存原事件序号，随后追加边界可能再次增加全局序号。
    auto seq = _submit_entry(e, c);
    // 在唤醒提交线程前检查下一条事件是否应切入新段。
    _segment_upkeep();
    // 通知消费者重新检查队列，实际编码仍在后台进行。
    submit_cond.notify_all();
    return seq;
  }

  // 等此前追加的写尾达到底层安全位置，调用方若要主动推动写出还需调用 flush。
  void wait_for_safe(Context* c);
  // 排队或直接要求刷写，返回时仍可能有在途写入。
  void flush();
  // 只检查刷写记账是否归零，不能替代安全回调。
  bool is_flushed() const {
    return unflushed == 0;
  }

  // 尝试移除主边界之前连续过期的段，并把可选通知交给写头路径。
  void trim_expired_segments(MDSContext* ctx=nullptr) {
    // 与后台提交线程串行检查段表，内部会在写头前解锁。
    std::unique_lock locker(submit_mutex);
    _trim_expired_segments(locker, ctx);
  }
  // 以零请求保留最新段，返回成功也可能仍有过期依赖在途。
  int trim_all() {
    return trim_to(0);
  }
  // 发起旧段过期，遇到尚有排队事件的候选段可返回重试。
  int trim_to(SegmentBoundary::seq_t);

  // 新建空日志，初始头和固定指针共用一个完成通知。
  void create(MDSContext *onfinish);  // fresh, empty log! 
  // 异步找回活动日志及其范围，完成后由启动流程选择重放或追加。
  void open(MDSContext *onopen);      // append() or replay() to follow!
  // 读到末尾后重新检查格式并在恢复回调中转为追加。
  void reopen(MDSContext *onopen);
  // 将读位置和过期位置移到尾端并允许写入。
  void append();
  // 对只读日志执行一轮重放，空区间可能同步完成。
  void replay(MDSContext *onfinish);
  EstimatedReplayTime get_estimated_replay_finish_time();

  // 备机跟随活动端的过期位置释放本地段，保留最后一段。
  void standby_trim_segments();

  // 按变更键刷新运行参数，批处理开关仍使用启动值。
  void handle_conf_change(const std::set<std::string>& changed, const MDSMap& mds_map);

  void dump_replay_status(Formatter *f) const;

  // 所属秩提供缓存、对象访问器、完成线程和全局锁。
  MDSRank *mds;
  // replay state
  // 预留按 inode 号组织的导出集合，当前重放循环未据此决定完成。
  std::map<inodeno_t, std::set<inodeno_t>> pending_exports;

  // beacon needs me too
  bool is_trim_slow() const;

  // Called from the finisher thread.
  // 在完成线程接收按池归集的反向路径写入批次。
  void queue_backtrace_batch(std::shared_ptr<BacktraceBatch> batch);
  // 归还一项在途额度并按批内下标传递结果。
  void backtrace_op_done(std::shared_ptr<BacktraceBatch> batch, size_t idx,
			 int r);

protected:
  // 同一队列同时承载事件、等待通知和显式刷写标记。
  struct PendingEvent {
    // 省略刷写标志时只按队列顺序追加或登记回调。
    PendingEvent(LogEvent *e, Context* c, bool f=false) : le(e), fin(c), flush(f) {}
    // 非空时由提交线程编码并销毁，空值表示不写事件体。
    LogEvent *le;
    // 事件可附带日志回调，单独等待时也可传普通完成对象。
    Context* fin;
    // 为真时在本项处理后要求日志流刷写。
    bool flush;
  };

  // -- replay --
  // 重放线程依次读取记录，应用元数据时再取得秩锁。
  class ReplayThread : public Thread {
  public:
    // 借用所属日志管理器，其生命周期覆盖线程运行期。
    explicit ReplayThread(MDLog *l) : log(l) {}
    // 由线程入口驱动一轮重放，结果经等待列表通知。
    void* entry() override {
      log->_replay_thread();
      return 0;
    }
  private:
    // 指向拥有本轮重放状态的管理器。
    MDLog *log;
  } replay_thread;

  // Journal recovery/rewrite logic
  // 让指针读取和格式迁移可以在启动调用栈之外阻塞等待。
  class RecoveryThread : public Thread {
  public:
    // 绑定需要恢复日志流的管理器。
    explicit RecoveryThread(MDLog *l) : log(l) {}
    // 每次启动前安装本轮打开或重开对应的完成对象。
    void set_completion(MDSContext *c) {completion = c;}
    // 将本轮通知交给恢复流程，线程退出值不携带恢复结果。
    void* entry() override {
      log->_recovery_thread(completion);
      return 0;
    }
  private:
    // 所属管理器接收恢复出的活动日志流。
    MDLog *log;
    // 未启动时可为空，重开时由追加包装回调替换。
    MDSContext *completion = nullptr;
  } recovery_thread;

  // 独立消费者按段号和入队顺序串行追加。
  class SubmitThread : public Thread {
  public:
    // 绑定生产者和消费者共用的队列所有者。
    explicit SubmitThread(MDLog *l) : log(l) {}
    // 进入提交循环，直到守护进程停止。
    void* entry() override {
      log->_submit_thread();
      return 0;
    }
  private:
    // 借用拥有提交锁和条件变量的日志管理器。
    MDLog *log;
  } submit_thread;

  friend class ReplayThread;
  friend class C_MDL_Replay;
  friend class MDSLogContextBase;
  friend class SubmitThread;
  // -- subtreemaps --
  friend class ESubtreeMap;
  friend class MDCache;

  // 保留旧重放入口声明，当前线程调用下方实现。
  void _replay();         // old way
  // 解码并应用事件，最终将整轮状态分发给等待者。
  void _replay_thread();  // new way

  // 从固定指针恢复日志流，必要时移交格式迁移。
  void _recovery_thread(MDSContext *completion);
  // 在另一份日志转写完成后切换指针并接管打开通知。
  void _reformat_journal(JournalPointer const &jp, Journaler *old_journal, MDSContext *completion);

  // 在线路径执行完对应回调后才发布供裁剪使用的位置。
  void set_safe_pos(uint64_t pos)
  {
    // 与裁剪读取共用提交锁，使检查与更新不可分割。
    std::lock_guard l(submit_mutex);
    // 回调须按日志顺序完成，允许多个等待者共享同一位置。
    ceph_assert(pos >= safe_pos);
    safe_pos = pos;
  }

  // 持锁取队首，释放提交锁后编码并向日志流注册完成通知。
  void _submit_thread();
  // 按启动时选定的模式移交单个回调或登记批量唤醒。
  void _wait_for_flush(MDSLogContextBase *fin);
  // 由完成线程按安全位置取出有序前缀，分批持秩锁执行。
  void _complete_safe_events();
  // 关闭期间取走仍在等待队列中的回调并传递失败码。
  void _drop_safe_events(int r);

  // 备机在已确认段表非空后取出最早的段。
  LogSegmentRef const& get_oldest_segment() {
    return segments.begin()->second;
  }
  // 备机只移除段表首项，此处不更新主段索引和事件总数。
  void remove_oldest_segment() {
    ceph_assert(!segments.empty());
    segments.erase(segments.begin());
  }

  // 在线入队和重放应用前均累加，活动端裁剪连续过期前缀时扣减。
  uint64_t num_events = 0; // in events
  // 入队和后台追加都会增加此值，只以是否为零判断刷写需求。
  uint64_t unflushed = 0;
  // 封口标志独立于守护进程停止状态，提交线程仍可能在运行。
  bool mds_is_shutting_down = false;

  // Log position which is persistent *and* for which
  // submit_entry wait_for_safe callbacks have already
  // been called.
  // 在线裁剪使用日志回调返回后发布的字节位置，直接交给 Journaler 的等待者不负责推进它。
  uint64_t safe_pos = 0;

  // 新建时按秩分配的默认日志 inode，恢复另从固定指针选取。
  inodeno_t ino;
  // 当前管理的日志流，打开前和切换间隙可为空。
  Journaler *journaler = nullptr;

  PerfCounters *logger = nullptr;

  // 记录是否启动过重放线程，以便下一轮先回收旧线程。
  bool already_replayed = false;

  // 等待本轮重放结果的上下文，收尾时统一传入状态码。
  std::vector<MDSContext*> waitfor_replay;

  // -- segments --
  // 以边界序号升序保留各段，末项接收后续事件。
  std::map<uint64_t,LogSegmentRef> segments;
  // 每轮重放收尾记录的段数基线，移除旧段时随之扣减。
  std::size_t pre_segments_size = 0;            // the num of segments when the mds finished replay-journal, to calc the num of segments growing
  // 当前事件序号，只有边界事件才把它用作新段键。
  LogSegment::seq_t event_seq = 0;
  // 已发起过期但尚未完成检查的事件数。
  uint64_t expiring_events = 0;
  // 已满足过期条件且仍在段表中的事件数。
  uint64_t expired_events = 0;

  // 入队时刷新在线秩的共同特性，消费者出队时取当时的共享值。
  int64_t mdsmap_up_features = 0;
  // 外层按段序号排序，内层按入队顺序保存事件和控制项。
  std::map<uint64_t,std::list<PendingEvent> > pending_events; // log segment -> event list
  // 协调生产者、提交线程和裁剪对队列及回调进度的访问。
  ceph::fair_mutex submit_mutex{"MDLog::submit_mutex"};
  // 暂停或队列空时释放提交锁等待，唤醒后重新检查条件。
  std::condition_variable_any submit_cond;

  // Completions of submitted events, in journal order, waiting for the
  // journal to make them safe.  The submit thread appends; the finisher
  // runs every safe one under a single mds_lock acquisition.
  // 仅在交接有序回调队列时持有，执行回调前释放。
  ceph::mutex safe_waiters_lock = ceph::make_mutex("MDLog::safe_waiters_lock");
  // 队首写位置若超出安全点，后面的回调也须等待。
  std::deque<MDSLogContextBase*> safe_waiters;
  // Safe completions taken off safe_waiters and not yet run, the first
  // safe_prepared of them past pre_finish().  Finisher thread only: every
  // C_MDL_SafeKick runs on the Journaler's finisher.  The one exception is
  // Journaler::wait_for_flush() completing a kick inline, with -EAGAIN,
  // when the Journaler is already STATE_STOPPING; that only happens after
  // shutdown() has joined the submit thread, and such a kick only goes to
  // _drop_safe_events(), which does not touch these.
  // 完成线程私有的就绪项，超出持锁时间预算的部分留待下一批。
  std::vector<MDSLogContextBase*> safe_ready;
  // 已完成预处理的连续前缀长度，跨批次保留以免重复调用。
  size_t safe_prepared = 0;
  // mds_log_safe_batch, read once at startup and never changed, so that
  // every completion of the process takes the same path
  // 启动时固定回调方式，维持整条提交流的完成顺序。
  bool safe_batch = true;
  // mds_log_safe_batch_max{,_us}, read by the finisher thread
  // 每批回调数上限，执行时至少取一项。
  std::atomic_uint64_t safe_batch_max;
  // 每次持秩锁的微秒预算，零表示不按时间截断。
  std::atomic_uint64_t safe_batch_max_us;
  // Backtrace writes of expiring segments, issued at most
  // mds_log_expire_backtrace_max_inflight at a time, so that a segment
  // full of new files does not flood the OSDs and hold up the journal.
  // Finisher thread only.
  // 按到达顺序保存还有操作未发出的反向路径批次。
  std::deque<std::shared_ptr<BacktraceBatch>> backtrace_batches;
  // 已发出但尚未收回完成通知的操作数，跨批次共用额度。
  uint64_t backtrace_inflight = 0;

private:
  friend class C_MaybeExpiredSegment;
  friend class C_MDL_Flushed;
  friend class C_MDL_SafeKick;
  friend class C_OFT_Committed;

  // 在没有并行提交时推进打开文件表的持久化段号。
  void try_to_commit_open_file_table(uint64_t last_seq);
  // 由完成线程按在途额度从批次队首继续发出操作。
  void issue_backtraces();
  // 为边界事件建段并把当前序号写回事件。
  LogSegmentRef const& _start_new_segment(SegmentBoundary* sb);
  // 按普通段数、布局周期或事件数决定是否追加边界。
  void _segment_upkeep();
  // 在秩锁和提交锁内登记段依赖并排队，调用者负责唤醒线程。
  LogSegment::seq_t _submit_entry(LogEvent* e, MDSLogContextBase* c);

  // 一轮检查有异步依赖就等待，无依赖才尝试标记过期。
  void try_expire(LogSegmentRef const& ls, int op_prio);
  // 汇聚完成后复查只读状态及本段剩余依赖。
  void _maybe_expired(LogSegmentRef const& ls, int op_prio);
  // 登记已过期段并通知等待者，正常运行时保护当前段。
  void _expired(LogSegmentRef const& ls);
  // 只移除可由后续主边界接替的连续前缀，返回前释放传入的锁。
  void _trim_expired_segments(auto& locker, MDSContext* ctx=nullptr);
  // 过期位置超过上次发出的头时才发起新写。
  void write_head(MDSContext *onfinish);

  // 按保留规模和近期裁剪速率选择待过期段。
  void trim();
  // 在活动或停止阶段周期执行裁剪，休眠时释放秩锁。
  void log_trim_upkeep(void);

  bool debug_subtrees;
  std::atomic_uint64_t event_large_threshold; // accessed by submit thread
  // 每段事件数达到该值时触发普通切段。
  uint64_t events_per_segment;
  // 保留事件数上限，负值关闭事件数约束。
  int64_t max_events;
  // 保留段数目标，也用来估算过期写入优先级。
  uint64_t max_segments;
  // 两个主段之间的普通段计数严格超过此值时触发主边界。
  uint64_t minor_segments_per_major_segment;
  // 暂停消费者取队，已排队事件仍由队列持有。
  bool pause;
  // 解码返回空时是否允许跳过该条记录。
  bool skip_corrupt_events;
  // 尚未见到主段时是否允许跳过缺少起点的事件。
  bool skip_unbounded_events;

  // 有序记录可接替重放起点的主边界序号。
  std::set<uint64_t> major_segments;
  // 已满足依赖但可能还需等待下一主边界的段。
  std::set<LogSegmentRef> expired_segments;
  // 正在检查或等待写回的段，防止下一轮重复发起。
  std::set<LogSegmentRef> expiring_segments;
  // 在线建段和重放都在主边界清零此计数。
  uint64_t minor_segments_since_last_major_segment = 0;
  double log_warn_factor;

  // log trimming decay counter
  // 近期新发起过期的段数随时间衰减，用于限制每轮工作量。
  DecayCounter log_trim_counter;

  // log trimming upkeeper thread
  // 由构造函数启动，关闭时显式等待退出。
  std::thread upkeep_thread;
  // guarded by mds_lock
  // 周期等待与停机唤醒共用秩锁。
  std::condition_variable_any cond;
  // 维护线程退出标志，通知前先置位。
  std::atomic<bool> upkeep_log_trim_shutdown{false};

  // 以目标过期字节位置归组，持秩锁按已提交头释放等待者。
  std::map<uint64_t, std::vector<Context*>> waiting_for_expire; // protected by mds_lock

  ceph::coarse_mono_time replay_start_time = ceph::coarse_mono_clock::zero();
};
#endif
