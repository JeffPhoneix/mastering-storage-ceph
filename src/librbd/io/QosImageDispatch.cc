// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/QosImageDispatch.h"
#include "common/dout.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/io/FlushTracker.h"
#include <utility>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::QosImageDispatch: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace io {

namespace {

// 计算本次镜像请求对应的逻辑字节数。
uint64_t get_extent_length(const Extents& extents) {
  uint64_t length = 0;
  // 逐段累加长度，范围之间未请求的间隙不占带宽。
  for (auto& extent : extents) {
    length += extent.second;
  }
  return length;
}

// 把请求折算为当前限速维度需要扣减的令牌数。
uint64_t calculate_tokens(bool read_op, uint64_t extent_length, uint64_t flag) {
  // 读请求跳过专用于写的桶。
  if (read_op && ((flag & IMAGE_DISPATCH_FLAG_QOS_WRITE_MASK) != 0)) {
    return 0;
  // 修改类请求同样不消耗读方向的额度。
  } else if (!read_op && ((flag & IMAGE_DISPATCH_FLAG_QOS_READ_MASK) != 0)) {
    return 0;
  }

  // 带宽按字节扣减，次数限制对多个范围组成的一笔请求只扣一次。
  return (((flag & IMAGE_DISPATCH_FLAG_QOS_BPS_MASK) != 0) ? extent_length : 1);
}

// 总量、读、写各有次数和带宽两种独立的就绪位。
static const std::pair<uint64_t, const char*> throttle_flags[] = {
  {IMAGE_DISPATCH_FLAG_QOS_IOPS_THROTTLE,       "rbd_qos_iops_throttle"       },
  {IMAGE_DISPATCH_FLAG_QOS_BPS_THROTTLE,        "rbd_qos_bps_throttle"        },
  {IMAGE_DISPATCH_FLAG_QOS_READ_IOPS_THROTTLE,  "rbd_qos_read_iops_throttle"  },
  {IMAGE_DISPATCH_FLAG_QOS_WRITE_IOPS_THROTTLE, "rbd_qos_write_iops_throttle" },
  {IMAGE_DISPATCH_FLAG_QOS_READ_BPS_THROTTLE,   "rbd_qos_read_bps_throttle"   },
  {IMAGE_DISPATCH_FLAG_QOS_WRITE_BPS_THROTTLE,  "rbd_qos_write_bps_throttle"  }
};

} // anonymous namespace

// 初始化本镜像的冲刷跟踪器和六只令牌桶。
template <typename I>
QosImageDispatch<I>::QosImageDispatch(I* image_ctx)
  : m_image_ctx(image_ctx), m_flush_tracker(new FlushTracker<I>(image_ctx)) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "ictx=" << image_ctx << dendl;

  SafeTimer *timer;
  ceph::mutex *timer_lock;
  // 取得共享定时器及其配套锁，供桶安排补充令牌的回调。
  ImageCtx::get_timer_instance(cct, &timer, &timer_lock);
  // 各维度从零速率起步，稍后由镜像配置启用。
  for (auto [flag, name] : throttle_flags) {
    // 保存标志到桶的映射，后续配置和请求使用同一组标志。
    m_throttles.emplace_back(
      flag,
      new TokenBucketThrottle(cct, name, 0, 0, timer, timer_lock));
  }
}

// 释放构造时逐个分配的桶。
template <typename I>
QosImageDispatch<I>::~QosImageDispatch() {
  // 遍历所有维度，包括从未启用的桶。
  for (auto t : m_throttles) {
    delete t.second;
  }
}

// 关闭时让仍在本层等待的冲刷继续。
template <typename I>
void QosImageDispatch<I>::shut_down(Context* on_finish) {
  // 跟踪器取出等待者并在锁外通知，不再等待写逐一注销。
  m_flush_tracker->shut_down();
  // 向调度器报告本层已结束关闭处理。
  on_finish->complete(0);
}

// 统一配置各维度计算补充周期时使用的下限。
template <typename I>
void QosImageDispatch<I>::apply_qos_schedule_tick_min(uint64_t tick) {
  // 所有桶接收同一个毫秒值，桶会忽略零值。
  for (auto pair : m_throttles) {
    pair.second->set_schedule_tick_min(tick);
  }
}

// 更新单个速率维度及其启用状态。
template <typename I>
void QosImageDispatch<I>::apply_qos_limit(uint64_t flag, uint64_t limit,
                                          uint64_t burst, uint64_t burst_seconds) {
  auto cct = m_image_ctx->cct;
  TokenBucketThrottle *throttle = nullptr;
  // 遍历固定的维度表，调用者应传入单个桶的标志。
  for (auto pair : m_throttles) {
    // 精确匹配后结束查找，避免把组合掩码当成一个桶。
    if (flag == pair.first) {
      throttle = pair.second;
      break;
    }
  }
  // 未知维度违反配置接口的约定。
  ceph_assert(throttle != nullptr);

  // 桶根据平均速率重算调度周期，突发窗口按秒传入。
  int r = throttle->set_limit(limit, burst, burst_seconds);
  // 非零突发速率低于平均值时设置会失败。
  if (r < 0) {
    lderr(cct) << throttle->get_name() << ": invalid qos parameter: "
               << "burst(" << burst << ") is less than "
               << "limit(" << limit << ")" << dendl;
    // if apply failed, we should at least make sure the limit works.
    // 退回以平均速率为桶上限的一秒窗口，保留基本限制。
    throttle->set_limit(limit, 0, 1);
  }

  // 非零速率使后续请求开始检查这个维度。
  if (limit) {
    m_qos_enabled_flag |= flag;
  } else {
    // 零速率仅关闭当前桶，其余维度保持原状。
    m_qos_enabled_flag &= ~flag;
  }
}

// 整体替换排除掩码，下次按操作类型检查。
template <typename I>
void QosImageDispatch<I>::apply_qos_exclude_ops(uint64_t exclude_ops) {
  m_qos_exclude_ops = exclude_ops;
}

// 在读数据拆分为对象请求前申请额度。
template <typename I>
bool QosImageDispatch<I>::read(
    AioCompletion* aio_comp, Extents &&image_extents, ReadResult &&read_result,
    IOContext io_context, int op_flags, int read_flags,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 显式排除读或没有启用的桶时直接放行。
  if (m_qos_exclude_ops & RBD_IO_OPERATION_READ ||
      m_qos_enabled_flag == 0) {
    return false;
  }

  // 读方向仍缺令牌才由回调接手。
  if (needs_throttle(true, image_extents, tid, image_dispatch_flags,
                     dispatch_result, on_finish, on_dispatched)) {
    return true;
  }

  // 已就绪时当前调度循环可以继续。
  return false;
}

// 按镜像写范围计费并跟踪写完成。
template <typename I>
bool QosImageDispatch<I>::write(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 被排除或未开启限速的写也跳过本层冲刷登记。
  if (m_qos_exclude_ops & RBD_IO_OPERATION_WRITE ||
      m_qos_enabled_flag == 0) {
    return false;
  }

  // 有桶尚在等待时暂停写的下发。
  if (needs_throttle(false, image_extents, tid, image_dispatch_flags,
                     dispatch_result, on_finish, on_dispatched)) {
    return true;
  }

  // 同步取得额度后仍会保留写完成回调。
  return false;
}

// 将丢弃作为修改类请求纳入限速。
template <typename I>
bool QosImageDispatch<I>::discard(
    AioCompletion* aio_comp, Extents &&image_extents,
    uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 丢弃有独立的排除位，未启用任何限制时同样放行。
  if (m_qos_exclude_ops & RBD_IO_OPERATION_DISCARD ||
      m_qos_enabled_flag == 0) {
    return false;
  }

  // 以当前范围长度申请额度，下层才会应用丢弃粒度。
  if (needs_throttle(false, image_extents, tid, image_dispatch_flags,
                     dispatch_result, on_finish, on_dispatched)) {
    return true;
  }

  // 无需等待令牌时继续处理丢弃。
  return false;
}

// 按重复写覆盖的镜像字节数进行限速。
template <typename I>
bool QosImageDispatch<I>::write_same(
    AioCompletion* aio_comp, Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 重复写的排除位与普通写分开判断。
  if (m_qos_exclude_ops & RBD_IO_OPERATION_WRITE_SAME ||
      m_qos_enabled_flag == 0) {
    return false;
  }

  // 只传递范围，短模式也可能产生很大的带宽需求。
  if (needs_throttle(false, image_extents, tid, image_dispatch_flags,
                     dispatch_result, on_finish, on_dispatched)) {
    return true;
  }

  // 额度已满足时不另行投递回调。
  return false;
}

// 比较写以单次修改的身份进入限速流程。
template <typename I>
bool QosImageDispatch<I>::compare_and_write(
    AioCompletion* aio_comp, Extents &&image_extents,
    bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 检查比较写专用排除位和总开关。
  if (m_qos_exclude_ops & RBD_IO_OPERATION_COMPARE_AND_WRITE ||
      m_qos_enabled_flag == 0) {
    return false;
  }

  // 比较数据与新数据共用同一段范围，带宽不重复累加。
  if (needs_throttle(false, image_extents, tid, image_dispatch_flags,
                     dispatch_result, on_finish, on_dispatched)) {
    return true;
  }

  // 就绪时交由后续层执行实际比较。
  return false;
}

// 冲刷在限速层等待此前登记的写结束。
template <typename I>
bool QosImageDispatch<I>::flush(
    AioCompletion* aio_comp, FlushSource flush_source,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 预先指定等待完成后从下一层继续。
  *dispatch_result = DISPATCH_RESULT_CONTINUE;
  // 即使现在关闭了限速，也要顾及此前已登记的写。
  m_flush_tracker->flush(on_dispatched);
  return true;
}

// 写的成功与失败都会结束本层等待。
template <typename I>
void QosImageDispatch<I>::handle_finished(int r, uint64_t tid) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 按原事务编号从在途集合移除并检查是否可以解除冲刷等待。
  m_flush_tracker->finish_io(tid);
}

// 用原子读改写合并提交线程和各桶回调的结果。
template <typename I>
bool QosImageDispatch<I>::set_throttle_flags(
    std::atomic<uint32_t>* image_dispatch_flags, uint32_t flags) {
  // 以当前调度位图为起点，保留其他层已经写入的位。
  uint32_t expected = image_dispatch_flags->load();
  uint32_t desired;
  do {
    // 比较失败会更新预期值，每轮都要重新并入本次就绪位。
    desired = expected | flags;
  // 其他桶抢先更新或发生弱比较伪失败时重试。
  } while (!image_dispatch_flags->compare_exchange_weak(expected, desired));

  // 只检查限速位是否齐全，其他调度标志不影响放行。
  return ((desired & IMAGE_DISPATCH_FLAG_QOS_MASK) ==
             IMAGE_DISPATCH_FLAG_QOS_MASK);
}

// 在提交线程汇总无需等待的维度，其余维度由桶回调补齐。
template <typename I>
bool QosImageDispatch<I>::needs_throttle(
    bool read_op, const Extents& image_extents, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  // 多个带宽桶共用同一次长度计算。
  auto extent_length = get_extent_length(image_extents);
  // 暂存本线程负责的就绪位，遍历结束才一次发布。
  uint32_t flags_to_set = 0;

  // 读无需阻挡冲刷，修改则从申请额度前开始计入。
  if (!read_op) {
    // 先登记写，即使所有桶立即放行也要等写最终结束。
    m_flush_tracker->start_io(tid);
    // 捕获原完成回调，让本层注销动作串入最终完成链。
    // 此处登记持续到镜像调度完成链执行，取得令牌时还不能注销。
    *on_finish = new LambdaContext([this, tid, on_finish=*on_finish](int r) {
        // 先注销本层事务再把结果交给外层。
        handle_finished(r, tid);
        // 保留原错误码，令牌到达本身不能决定写入结果。
        on_finish->complete(r);
      });
  }
  // 恢复时越过限速层，避免同一请求再次扣费。
  *dispatch_result = DISPATCH_RESULT_CONTINUE;

  // 本次遍历使用同一份启用掩码。
  auto qos_enabled_flag = m_qos_enabled_flag;
  // 各桶独立申请，某一桶排队后仍需检查其他维度。
  for (auto [flag, throttle] : m_throttles) {
    // 禁用的桶不会回调，直接记为就绪。
    if ((qos_enabled_flag & flag) == 0) {
      flags_to_set |= flag;
      continue;
    }

    // 按方向和维度算出当前桶的需求。
    auto tokens = calculate_tokens(read_op, extent_length, flag);
    // 需求非零且取令牌返回真才表示已入等待队列。
    if (tokens > 0 &&
        throttle->get(tokens, this, &QosImageDispatch<I>::handle_throttle_ready,
                      Tag{image_dispatch_flags, on_dispatched}, flag)) {
      ldout(cct, 15) << "on_dispatched=" << on_dispatched << ", "
                     << "flag=" << flag << dendl;
    } else {
      // 无需令牌或已立即取得时由当前线程置位。
      flags_to_set |= flag;
    }
  }

  // flags_to_set should never be zero because a single op cannot
  // activate all throttles (and m_throttles cannot be empty)
  // 一个请求只属于一个方向，另一方向必然留下同步置位的机会。
  ceph_assert(flags_to_set != 0);

  // 若回调已先到齐则直接放行，否则由最后补齐位图的回调续派。
  return !set_throttle_flags(image_dispatch_flags, flags_to_set);
}

// 定时器发放等待的令牌后合并该维度的结果。
template <typename I>
void QosImageDispatch<I>::handle_throttle_ready(Tag&& tag, uint64_t flag) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 15) << "on_dispatched=" << tag.on_dispatched << ", "
                 << "flag=" << flag << dendl;

  // 仅当本次置位补齐全部维度时才负责唤醒。
  if (set_throttle_flags(tag.image_dispatch_flags, flag)) {
    // timer_lock is held -- so dispatch from outside the timer thread
    // 通过执行器离开持有定时器锁的调用栈，避免下层同步重入。
    m_image_ctx->asio_engine->post(tag.on_dispatched, 0);
  }
}

} // namespace io
} // namespace librbd

template class librbd::io::QosImageDispatch<librbd::ImageCtx>;
