// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 New Dream Network/Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef TRACKEDREQUEST_H_
#define TRACKEDREQUEST_H_

#include "common/ceph_mutex.h"
#include "common/Thread.h"
#include "common/Clock.h"
#include "common/zipkin_trace.h"
#include "include/spinlock.h"

#include <boost/intrusive/list.hpp>
#include <boost/intrusive_ptr.hpp>

#include <atomic>
#include <list>
#include <set>
#include <vector>

// 初次预留二十个事件槽，超过后向量仍能扩容。
#define OPTRACKER_PREALLOC_EVENTS 20

struct pow2_hist_t;
class TrackedOp;
// Declare intrusive_ptr functions in global namespace for boost ADL
// 侵入式指针复制时通过此入口增加对象内部的引用数。
inline void intrusive_ptr_add_ref(TrackedOp *o);
// 指针释放统一进入请求自己的状态分流逻辑。
inline void intrusive_ptr_release(TrackedOp *o);
class OpHistory;

// 队列和历史索引通过此强引用延长请求对象寿命。
typedef boost::intrusive_ptr<TrackedOp> TrackedOpRef;

// 将完成请求从业务线程移交给后台线程建立历史索引。
class OpHistoryServiceThread : public Thread
{
private:
  // 共享队列逐项保存移交时刻和请求引用，线程按批取走。
  std::list<std::pair<utime_t, TrackedOpRef>> _external_queue;
  // 借用所属历史对象，销毁前由该对象停止线程。
  OpHistory* _ophistory;
  // 串行化追加、交换队列和停机标志读写。
  mutable ceph::spinlock queue_spinlock;
  // 线程在下一次取批前检查，当前本地批次另由历史层判断停机。
  bool _break_thread;
public:
  // 构造时只关联父对象，待父对象准备好后启动。
  explicit OpHistoryServiceThread(OpHistory* parent)
    : _ophistory(parent),
      _break_thread(false) { }

  // 丢弃共享队列并要求线程退出，等待由调用方完成。
  void break_thread();
  // 复制请求引用到队尾，返回时尚未建立索引。
  void insert_op(const utime_t& now, TrackedOpRef op) {
    // 与消费者交换队列互斥，锁内不进行历史排序。
    queue_spinlock.lock();
    _external_queue.emplace_back(now, op);
    queue_spinlock.unlock();
  }

  // 批量取走待登记项，在自旋锁外逐条交给历史对象。
  void *entry() override;
};

enum {
  l_trackedop_slow_op_first = 1000,
  l_trackedop_slow_op_count,
  l_trackedop_slow_op_last,
};

// 管理已结束请求的异步接收、按序保留和引用释放。
class OpHistory {
  // 借用上下文注册及注销历史计数器。
  CephContext* cct = nullptr;
  // 以请求开始时间和引用排序，最早开始者优先接受过期检查。
  std::set<std::pair<utime_t, TrackedOpRef> > arrived;
  // 以耗时秒数和引用排序，超量时先移除耗时最短者。
  std::set<std::pair<double, TrackedOpRef> > duration;
  // 达到耗时门槛的请求另按起始时间持有，独立限制条数。
  std::set<std::pair<utime_t, TrackedOpRef> > slow_op;
  // 保护三组索引的联合更新和清空，独立于入队自旋锁。
  ceph::mutex ops_history_lock = ceph::make_mutex("OpHistory::ops_history_lock");
  // 持历史锁按传入时间和当前容量淘汰旧引用。
  void cleanup(utime_t now);
  // 普通历史条数上限，零会清空普通索引。
  std::atomic_size_t history_size{0};
  // 从请求开始时算起的保留秒数。
  std::atomic_uint32_t history_duration{0};
  // 慢请求索引单独保留的最大条数。
  std::atomic_size_t history_slow_op_size{0};
  // 以秒为单位的慢请求门槛，等于门槛也入选。
  std::atomic<float> history_slow_op_threshold{0};
  // 首次置真后阻止后续入库，并选出执行停机的调用者。
  std::atomic_bool shutdown{false};
  // 内嵌消费线程必须在索引和计数器销毁前退出。
  OpHistoryServiceThread opsvc;
  friend class OpHistoryServiceThread;
  // 历史对象持有计数器，注销后才释放。
  std::unique_ptr<PerfCounters> logger;

public:
  // 初始化计数器并启动后台消费线程。
  OpHistory(CephContext *c);
  // 要求各历史索引已由停机路径清空。
  ~OpHistory();
  // 请求结束时尝试异步交出引用。
  void insert(const utime_t& now, TrackedOpRef op)
  {
    // 已观察到停机则直接返回，形参析构归还本次引用。
    if (shutdown)
      return;

    // 检查与入队分属两步，消费者还会复查停机状态。
    opsvc.insert_op(now, op);
  }

  // 后台线程在历史锁内登记请求并淘汰过期或超量的引用。
  void _insert_delayed(const utime_t& now, TrackedOpRef op);
  void dump_ops(utime_t now, ceph::Formatter *f, std::set<std::string> filters = {""}, bool by_duration=false);
  void dump_slow_ops(utime_t now, ceph::Formatter *f, std::set<std::string> filters = {""});
  // 停止接收、回收线程，再清空历史引用。
  void on_shutdown();
  // 分别更新条数和保留秒数，清理在后续访问时执行。
  void set_size_and_duration(size_t new_size, uint32_t new_duration) {
    history_size = new_size;
    history_duration = new_duration;
  }
  // 设置独立慢请求容量及新记录的入选秒数。
  void set_slow_op_size_and_threshold(size_t new_size, float new_threshold) {
    history_slow_op_size = new_size;
    history_slow_op_threshold = new_threshold;
  }
};

struct ShardedTrackingData;
// 用分片链表管理在途请求，完成后按开关决定是否转入历史。
class OpTracker {
  friend class OpHistory;
  // 原子递增分配序号，首个注册请求取得一。
  std::atomic<int64_t> seq = { 0 };
  // 每个槽持有独立分片，构造时分配，析构时逐个删除。
  std::vector<ShardedTrackingData*> sharded_in_flight_list;
  // 负责接收从在途链表摘下的请求引用。
  OpHistory history;
  // 用作取模除数，启用跟踪时必须为正且注册后保持稳定。
  uint32_t num_optracker_shards;
  float complaint_time;
  int log_threshold;
  // 控制新请求注册和完成时是否保留历史，已挂链请求仍须摘除。
  std::atomic<bool> tracking_enabled;
  // 注册和遍历可并行持共享锁，链表改动另由分片锁互斥。
  ceph::shared_mutex lock = ceph::make_shared_mutex("OpTracker::lock");

public:
  using dumper = std::function<void(const TrackedOp&, Formatter*)>;

  // 所属服务提供的上下文也传给历史对象。
  CephContext *cct;
  // 按给定开关和固定分片数建立跟踪器。
  OpTracker(CephContext *cct_, bool tracking, uint32_t num_shards);
      
  void set_complaint_and_threshold(float time, int threshold) {
    complaint_time = time;
    log_threshold = threshold;
  }
  // 将普通历史的容量与保留秒数交给后台索引使用。
  void set_history_size_and_duration(uint32_t new_size, uint32_t new_duration) {
    history.set_size_and_duration(new_size, new_duration);
  }
  // 独立调整慢请求留存条数与入选耗时。
  void set_history_slow_op_size_and_threshold(uint32_t new_size, float new_threshold) {
    history.set_slow_op_size_and_threshold(new_size, new_threshold);
  }
  // 返回当前开关快照，不能代替单个请求的注册状态。
  bool is_tracking() const {
    return tracking_enabled;
  }
  // 切换开关不会遍历现有链表或主动注销请求。
  void set_tracking(bool enable) {
    tracking_enabled = enable;
  }
  static void default_dumper(const TrackedOp& op, Formatter* f);
  bool dump_ops_in_flight(ceph::Formatter *f, bool print_only_blocked = false, std::set<std::string> filters = {""}, bool count_only = false, dumper lambda = default_dumper);
  bool dump_historic_ops(ceph::Formatter *f, bool by_duration = false, std::set<std::string> filters = {""});
  bool dump_historic_slow_ops(ceph::Formatter *f, std::set<std::string> filters = {""});
  // 成功时将请求挂到一个分片，关闭跟踪则返回假。
  bool register_inflight_op(TrackedOp *i);
  // 用注册序号定位并摘链，调用方仍持有对象引用。
  void unregister_inflight_op(TrackedOp *i);
  // 汇总分片原子计数，各项可能采自不同瞬间。
  uint64_t get_num_ops_in_flight();
  // 将脱离在途链表的请求引用转交历史队列。
  void record_history_op(TrackedOpRef&& i);

  void get_age_ms_histogram(pow2_hist_t *h);

  /**
   * walk through ops in flight
   *
   * @param oldest_sec the amount of time since the oldest op was initiated
   * @param check a function consuming tracked ops, the function returns
   *              false if it don't want to be fed with more ops
   * @return True if there are any Ops to warn on, false otherwise
   */
  // 收集强引用后在锁外调用访问者，返回假可提前停止遍历。
  bool visit_ops_in_flight(utime_t* oldest_secs,
			   std::function<bool(TrackedOp&)>&& visit);
  /**
   * walk through slow ops in flight
   *
   * @param[out] oldest_sec the amount of time since the oldest op was initiated
   * @param[out] num_slow_ops total number of slow ops
   * @param[out] num_warned_ops total number of warned ops
   * @param on_warn a function consuming tracked ops, the function returns
   *                false if it don't want to be fed with more ops
   * @return True if there are any Ops to warn on, false otherwise
   */
  bool with_slow_ops_in_flight(utime_t* oldest_secs,
			       int* num_slow_ops,
			       int* num_warned_ops,
			       std::function<void(TrackedOp&)>&& on_warn);
  /**
   * Look for Ops which are too old, and insert warning
   * strings for each Op that is too old.
   *
   * @param summary[out] a std::string summarizing slow Ops.
   * @param warning_strings[out] A std::vector<std::string> reference which is filled
   * with a warning std::string for each old Op.
   * @param slow[out] total number of slow ops
   * @return True if there are any Ops to warn on, false otherwise.
   */
  bool check_ops_in_flight(std::string* summary,
			   std::vector<std::string> &warning_strings,
			   int* slow = nullptr);

  // 显式停止历史线程，分片仍由跟踪器析构释放。
  void on_shutdown() {
    history.on_shutdown();
  }
  // 销毁前调用方须停止新的注册和依赖跟踪器的请求活动。
  ~OpTracker();

  // NB: P is ref-like, i.e. `params` should be dereferenced for members
  // 从消息构造具体请求并在交给业务分派前启动跟踪。
  template <typename R, typename P>
  typename R::Ref create_request(P params)
  {
    // 编译期同时检测消息的持续标志和请求的标记接口。
    constexpr bool enable_mark_continuous = requires(typename R::Ref r, P p) {
      { p->is_continuous() } -> std::same_as<bool>;
      r->mark_continuous();
    };
    // 先建立首个强引用，再把构造完成的对象挂入分片。
    typename R::Ref retval(new R(params, this));
    // 即使跟踪关闭也返回可供业务处理的请求。
    retval->tracking_start();
    // 启用时补记消息到达分派层之前的时间戳。
    if (is_tracking()) {
      // 头部读入时刻来自消息，不能用当前构造时刻替代。
      retval->mark_event("header_read", params->get_recv_stamp());
      // 保留消息层记录的限流阶段时间。
      retval->mark_event("throttled", params->get_throttle_stamp());
      // 区分整条消息读完与实际进入分派的时刻。
      retval->mark_event("all_read", params->get_recv_complete_stamp());
      // 最后补记分派时间，后续事件由业务路径追加。
      retval->mark_event("dispatched", params->get_dispatch_stamp());
    }
    // 仅支持持续请求接口的类型才生成此分支。
    if constexpr (enable_mark_continuous) {
      // 持续消息在遍历估算最早待告警时间时会被跳过。
      if (params->is_continuous()) {
        retval->mark_continuous();
      }
    }
    return retval;
  }
};

// 请求既可被强引用持有，也可借嵌入节点挂在跟踪器的在途链表。
class TrackedOp : public boost::intrusive::list_base_hook<> {
public:
  friend class OpHistory;
  friend class OpTracker;

  // 持续请求使用独立标志位，不改变引用释放状态。
  static const uint64_t FLAG_CONTINUOUS = (1<<1);

private:
  // 在途分片使用此成员挂链，独立于继承的链表钩子。
  boost::intrusive::list_member_hook<> tracker_item;
public:
  // 侵入式链表只链接现有对象，挂链本身不增加引用数。
  typedef boost::intrusive::list<
  TrackedOp,
  boost::intrusive::constant_time_size<false>,
  boost::intrusive::member_hook<
    TrackedOp,
    boost::intrusive::list_member_hook<>,
    &TrackedOp::tracker_item> > tracked_op_list_t;

  // for use when clearing lists.  e.g.,
  //   ls.clear_and_dispose(TrackedOp::Putter());
  // 供需要在清链时归还所持引用的容器使用。
  struct Putter {
    // 每个被移除对象走一次正常释放路径。
    void operator()(TrackedOp *op) {
      op->put();
    }
  };


protected:
  // 借用所属跟踪器，活跃请求摘链时仍需访问它。
  OpTracker *tracker;          ///< the tracker we are associated with
  // 初始为零，首个侵入式指针建立后才持有引用。
  std::atomic_int nref = {0};  ///< ref count

  // 请求起始时刻，供计算耗时和历史过期使用。
  utime_t initiated_at;

  // 每个事件拥有时间戳与名称副本。
  struct Event {
    // 允许使用接收层记录的早期时刻。
    utime_t stamp;
    // 复制事件名称，使调用方可传入临时字符串视图。
    std::string str;

    // 在追加时固化事件内容，向量扩容后仍持有名字。
    Event(utime_t t, std::string_view s) : stamp(t), str(s) {}

    // 返回零表示名称相同，供识别末项完成事件。
    int compare(const char *s) const {
      return str.compare(s);
    }

    // 指针借用内部字符串，不能跨事件销毁继续使用。
    const char *c_str() const {
      return str.c_str();
    }

    void dump(ceph::Formatter *f) const;
  };

  // 依追加次序保存事件，最后一项决定耗时是否已固定。
  std::vector<Event> events;    ///< std::list of events and their times
  // 串行化事件追加与末项读取，派生通知在锁外执行。
  mutable ceph::mutex lock = ceph::make_mutex("TrackedOp::lock"); ///< to protect the events list
  // 注册后用于找回分片，零是尚未分配的初值。
  uint64_t seq = 0;        ///< a unique value std::set by the OpTracker

  uint32_t warn_interval_multiplier = 1; //< limits output of a given op warning

  // 最后一次释放根据对象所处阶段选择清理路径。
  enum {
    // 从未登记的对象也须调用派生类清理钩子。
    STATE_UNTRACKED = 0,
    // 仍在分片中，结束时须先记完成事件并摘链。
    STATE_LIVE,
    // 已离开业务阶段，历史引用耗尽时直接销毁。
    STATE_HISTORY
  };
  // 初始未跟踪，登记成功及移交历史时分别推进状态。
  std::atomic<int> state = {STATE_UNTRACKED};
  // 持续标志与跟踪状态分开记录。
  uint64_t flags = 0;

  // 保留其他位并标记该请求预期长期存续。
  void mark_continuous() {
    flags |= FLAG_CONTINUOUS;
  }
  // 只检查持续位，供在途遍历筛选。
  bool is_continuous() const {
    return flags & FLAG_CONTINUOUS;
  }

  // 构造阶段保存起点，注册推迟到派生对象构造完成后。
  TrackedOp(OpTracker *_tracker, const utime_t& initiated) :
    tracker(_tracker),
    initiated_at(initiated)
  {
    // 预留事件空间以减少常见请求追加时的重新分配。
    events.reserve(OPTRACKER_PREALLOC_EVENTS);
  }

  /// output any type-specific data you want to get when dump() is called
  virtual void _dump(ceph::Formatter *f) const {}
  // 派生类可在事件写入并解锁后接收通知。
  /// if you want something else to happen when events are marked, implement
  virtual void _event_marked() {}
  /// return a unique descriptor of the Op; eg the message it's attached to
  virtual void _dump_op_descriptor(std::ostream& stream) const = 0;
  // 业务引用收尾时释放无需随历史保留的消息资源。
  /// called when the last non-OpTracker reference is dropped
  virtual void _unregistered() {}

  virtual bool filter_out(const std::set<std::string>& filters) { return true; }

public:
  ZTracer::Trace osd_trace;
  ZTracer::Trace pg_trace;
  ZTracer::Trace store_trace;
  ZTracer::Trace journal_trace;

  // 通过基类释放最后引用时也执行具体请求的析构。
  virtual ~TrackedOp() {}

  // 每个新持有者在对象内增加一次原子引用。
  void get() {
    ++nref;
  }
  // 最后一次业务释放可能将引用改交历史线程。
  void put();

  std::string get_desc() const;

private:
  mutable ceph::mutex desc_lock = ceph::make_mutex("OpTracker::desc_lock");
  mutable std::string desc;   ///< protected by desc_lock
  mutable std::atomic<bool> want_new_desc = {false};

public:
  void reset_desc() {
    want_new_desc = true;
  }

  void dump_type(Formatter* f) const {
    return _dump(f);
  }

  // 返回对象内保存的起始时刻，引用寿命随请求结束。
  const utime_t& get_initiated() const {
    return initiated_at;
  }

  // 返回从发起到完成事件或当前时刻的秒数。
  double get_duration() const {
    // 持事件锁同时判断末项名称和读取其时间。
    std::lock_guard l(lock);
    // 只有末项恰为完成标记才固定耗时。
    if (!events.empty() && events.rbegin()->compare("done") == 0)
      return events.rbegin()->stamp - get_initiated();
    else
      // 没有完成标记时按当前时间动态计算。
      return ceph_clock_now() - get_initiated();
  }

  // 可传入已有时间戳，省略时取调用时刻。
  void mark_event(std::string_view event, utime_t stamp=ceph_clock_now());

  void mark_nowarn() {
    warn_interval_multiplier = 0;
  }

  std::string state_string() const {
    std::lock_guard l(lock);
    return _get_state_string();
  }

  void dump(utime_t now, ceph::Formatter *f, OpTracker::dumper lambda) const;

  // 派生对象就绪后尝试在跟踪器中登记。
  void tracking_start() {
    // 登记失败时保持未跟踪状态，后续事件会被忽略。
    if (tracker->register_inflight_op(this)) {
      // 先补入起始事件再发布活跃状态。
      events.emplace_back(initiated_at, "initiated");
      state = STATE_LIVE;
    }
  }

  // ref counting via intrusive_ptr, with special behavior on final
  // put for historical op tracking
  // 侵入式指针接管新引用时递增内部计数。
  friend void intrusive_ptr_add_ref(TrackedOp *o) {
    o->get();
  }
  // 指针销毁时交由状态机判断是否仍需历史留存。
  friend void intrusive_ptr_release(TrackedOp *o) {
    o->put();
  }

protected:
  virtual std::string _get_state_string() const {
    return events.empty() ? std::string() : std::string(events.rbegin()->str);
  }
};

inline void OpTracker::default_dumper(const TrackedOp& op, Formatter* f) {
  op._dump(f);
}

#endif
