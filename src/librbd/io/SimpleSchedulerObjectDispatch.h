// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_SIMPLE_SCHEDULER_OBJECT_DISPATCH_H
#define CEPH_LIBRBD_IO_SIMPLE_SCHEDULER_OBJECT_DISPATCH_H

#include "common/ceph_mutex.h"
#include "include/interval_set.h"
#include "include/utime.h"

#include "librbd/io/ObjectDispatchInterface.h"
#include "librbd/io/TypeTraits.h"

#include <list>
#include <map>
#include <memory>

namespace librbd {

// 生产实例从镜像上下文取得对象分派器、配置和定时器。
class ImageCtx;

namespace io {

// 按在途序号管理冲刷等待者，独立于对象批次的寿命。
template <typename> class FlushTracker;
// 自动模式下保存跨对象共享的近期写耗时。
class LatencyStats;

/**
 * Simple scheduler plugin for object dispatcher layer.
 */
// 在对象核心层之前按对象号暂存普通写，并把相邻数据合并下发。
template <typename ImageCtxT = ImageCtx>
class SimpleSchedulerObjectDispatch : public ObjectDispatchInterface {
private:
  // mock unit testing support
  typedef ::librbd::io::TypeTraits<ImageCtxT> TypeTraits;
  // 通过上下文类型选择定时器接口，实际实例由镜像提供。
  typedef typename TypeTraits::SafeTimer SafeTimer;
public:
  // 打开流程先创建调度器，再调用 init 将其接入分派链。
  static SimpleSchedulerObjectDispatch* create(ImageCtxT* image_ctx) {
    return new SimpleSchedulerObjectDispatch(image_ctx);
  }

  // 构造阶段准备跟踪器和定时资源，尚未接收对象请求。
  SimpleSchedulerObjectDispatch(ImageCtxT* image_ctx);
  // 释放本层创建的冲刷跟踪器。
  ~SimpleSchedulerObjectDispatch() override;

  // 返回注册顺序，合并请求也以该层为续发起点。
  ObjectDispatchLayer get_dispatch_layer() const override {
    return OBJECT_DISPATCH_LAYER_SCHEDULER;
  }

  // 向镜像的对象分派器登记本实例。
  void init();
  // 释放尚在等待的冲刷回调后通知关闭完成。
  void shut_down(Context* on_finish) override;

  // 读段与延迟写相交时先下发该对象的整批写，原读继续向下。
  bool read(
      uint64_t object_no, ReadExtents* extents, IOContext io_context,
      int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
      uint64_t* version, int* object_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 丢弃先切换批次，再作为在途操作接受冲刷跟踪。
  bool discard(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      IOContext io_context, int discard_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 仅成功托管的普通写返回真，其原回调在合并段完成时恢复。
  bool write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, int write_flags,
      std::optional<uint64_t> assert_version,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 重复写保留原模式下发，其完成可触发后继普通写。
  bool write_same(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
      IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 比较和写入由下层一起执行，本层只调整前后写的下发时机。
  bool compare_and_write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
      ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
      int* object_dispatch_flags, uint64_t* journal_tid,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 提交全部延迟段，待相关原请求完成后继续向下冲刷。
  bool flush(
      FlushSource flush_source, const ZTracer::Trace &parent_trace,
      uint64_t* journal_tid, DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 快照差异查询直接交给后续对象层。
  bool list_snaps(
      uint64_t object_no, io::Extents&& extents, SnapIds&& snap_ids,
      int list_snap_flags, const ZTracer::Trace &parent_trace,
      SnapshotDelta* snapshot_delta, int* object_dispatch_flags,
      DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  // 调度器没有可供此接口失效的读缓存。
  bool invalidate_cache(Context* on_finish) override {
    return false;
  }
  // 对象是否存在由其他层维护，本层不接管重置回调。
  bool reset_existence_cache(Context* on_finish) override {
    return false;
  }

  // 覆盖通知不改变已登记的延迟段或日志序号。
  void extent_overwritten(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      uint64_t journal_tid, uint64_t new_journal_tid) override {
  }

  // 复制到子对象前无需在调度层改写快照数据，返回成功继续准备。
  int prepare_copyup(
      uint64_t object_no,
      SnapshotSparseBufferlist* snapshot_sparse_bufferlist) override {
    return 0;
  }

private:
  // 一个连续对象区间共用一笔下层写，但仍保存每笔原写的通知。
  struct MergedRequests {
    // 按对象偏移递增拼接的字节，发送时移入新请求。
    ceph::bufferlist data;
    // 每项都是原对象请求的分派回调，由合并段的完成回调逐一调用。
    std::list<Context *> requests;
  };

  // 一笔直通操作及其后续延迟写共享一轮记录，由外层调度锁保护。
  class ObjectRequests {
  public:
    // 保存可直接交给定时器的实时时钟时间点。
    using clock_t = ceph::real_clock;

    // 新记录绑定对象号，首次接纳延迟写时才设置下发时间。
    ObjectRequests(uint64_t object_no) : m_object_no(object_no) {
    }

    // 定时任务按此对象号重新查找记录。
    uint64_t get_object_no() const {
      return m_object_no;
    }

    // 把开启本轮的直通请求序号写入对象记录。
    void set_dispatch_seq(uint64_t dispatch_seq) {
      m_dispatch_seq = dispatch_seq;
    }

    // 供迟到的直通完成回调校验是否仍属于当前批次。
    uint64_t get_dispatch_seq() const {
      return m_dispatch_seq;
    }

    // 返回队首注册定时事件所需的绝对时间。
    clock_t::time_point get_dispatch_time() const {
      return m_dispatch_time;
    }

    // 首笔延迟写确定截止时间，后续写沿用该值。
    void set_scheduled_dispatch(const clock_t::time_point &dispatch_time) {
      m_dispatch_time = dispatch_time;
    }

    // 非零时间表示仍待下发，队列中也可能留有已发的零时间项。
    bool is_scheduled_dispatch() const {
      return !clock_t::is_zero(m_dispatch_time);
    }

    // 统计合并后的连续段数，一段可包含多笔原写。
    size_t delayed_requests_size() const {
      return m_delayed_requests.size();
    }

    // 只检查延迟写的对象内字节范围，不包含已直通的前驱。
    bool intersects(uint64_t object_off, uint64_t len) const {
      return m_delayed_request_extents.intersects(object_off, len);
    }

    // 成功才转移数据和回调，调用方可在拒绝后继续发送原写。
    bool try_delay_request(uint64_t object_off, ceph::bufferlist&& data,
                           IOContext io_context, int op_flags,
                           int object_dispatch_flags, Context* on_dispatched);

    // 每个连续段单独续发，统计器可为空，非空时回调持给定锁采样。
    void dispatch_delayed_requests(ImageCtxT *image_ctx,
                                   LatencyStats *latency_stats,
                                   ceph::mutex *latency_stats_lock);

  private:
    // 同一记录中所有偏移都相对于此数据对象。
    uint64_t m_object_no;
    // 直通前驱的序号，零表示尚未登记。
    uint64_t m_dispatch_seq = 0;
    // 绝对下发时间兼作队列有效标记，发送后清零。
    clock_t::time_point m_dispatch_time;
    // 第一笔延迟写提供共享的读写快照等上下文。
    IOContext m_io_context;
    // 要求各笔延迟写具有相同的底层操作提示。
    int m_op_flags = 0;
    // 对本轮延迟写的对象分派位按位求并。
    int m_object_dispatch_flags = 0;
    // 键为对象内起始字节，按地址查找相邻段并顺序下发。
    std::map<uint64_t, MergedRequests> m_delayed_requests;
    // 记录已接纳的覆盖区间，供读冲突和写重叠检查。
    interval_set<uint64_t> m_delayed_request_extents;

    // 仅当左段末尾紧接右段时吸收右段并删除其映射项。
    void try_merge_delayed_requests(
        typename std::map<uint64_t, MergedRequests>::iterator &iter,
        typename std::map<uint64_t, MergedRequests>::iterator &iter2);
  };

  // 对象表和定时队列分别持有引用，可以在不同时间释放。
  typedef std::shared_ptr<ObjectRequests> ObjectRequestsRef;
  // 按对象号定位仍可接纳后继写的当前记录。
  typedef std::map<uint64_t, ObjectRequestsRef> Requests;

  // 借用所属镜像，供下发请求和转交异步任务使用。
  ImageCtxT *m_image_ctx;

  // 按原请求登记在途状态，不随合并段数减少。
  FlushTracker<ImageCtxT>* m_flush_tracker;

  // 串行化对象表、队列、序号和耗时窗口的读写。
  ceph::mutex m_lock;
  // 共享定时器上最多为本调度器挂一个队首事件。
  SafeTimer *m_timer;
  // 保护事件指针和定时器操作，需要两把锁时在调度锁之后获取。
  ceph::mutex *m_timer_lock;
  // 非零值为固定等待毫秒数，零表示启用动态估算。
  uint64_t m_max_delay;
  // 每个被跟踪的原操作递增一次，用于冲刷和区分同号对象的新旧记录。
  uint64_t m_dispatch_seq = 0;

  // 对象表还包含只有直通前驱、尚未积累延迟写的记录。
  Requests m_requests;
  // 按首次延迟的入队顺序保存批次，提前发出的非队首项稍后清理。
  std::list<ObjectRequestsRef> m_dispatch_queue;
  // 定时器锁下访问，空指针表示未挂事件或事件已经触发。
  Context *m_timer_task = nullptr;
  // 仅动态模式分配，保存近期下发耗时的滚动统计。
  std::unique_ptr<LatencyStats> m_latency_stats;

  // 检查采样和前驱条件，成功接纳首笔延迟写时将对象入队。
  bool try_delay_write(uint64_t object_no, uint64_t object_off,
                       ceph::bufferlist&& data, IOContext io_context,
                       int op_flags, int object_dispatch_flags,
                       Context* on_dispatched);
  // 持锁按对象号和对象内字节范围判断读写冲突。
  bool intersects(uint64_t object_no, uint64_t object_off, uint64_t len) const;

  // 冲刷时遍历并清空当前对象表。
  void dispatch_all_delayed_requests();
  // 按号下发后清除对象索引，已移除时无操作。
  void dispatch_delayed_requests(uint64_t object_no);
  // 按引用发出有效批次并维护队首，由调用方清除对象索引。
  void dispatch_delayed_requests(ObjectRequestsRef object_requests);
  // 包装直通请求的最终回调，空起始时间表示不采样。
  void register_in_flight_request(uint64_t object_no, const utime_t &start_time,
                                  Context** on_finish);

  // 取消旧事件并为首个有效队列项重新设置唤醒时间。
  void schedule_dispatch_delayed_requests();
};

} // namespace io
} // namespace librbd

// 生产实例由实现文件统一实例化。
extern template class librbd::io::SimpleSchedulerObjectDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_SIMPLE_SCHEDULER_OBJECT_DISPATCH_H
