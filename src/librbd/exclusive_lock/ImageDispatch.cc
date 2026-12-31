// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/exclusive_lock/ImageDispatch.h"
#include "include/Context.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/exclusive_lock/Policy.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ImageDispatcherInterface.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::exclusive_lock::ImageDispatch: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace exclusive_lock {

using util::create_context_callback;
using util::create_async_context_callback;

// 为每个镜像分派实例建立独立的读写锁，区分并发检查与队列变更。
template <typename I>
ImageDispatch<I>::ImageDispatch(I* image_ctx)
  : m_image_ctx(image_ctx),
    m_lock(ceph::make_shared_mutex(
      util::unique_lock_name("librbd::exclusive_lock::ImageDispatch::m_lock",
                             this))) {
}

// 分派层退出时交还所有尚未取得结果的等待请求。
template <typename I>
void ImageDispatch<I>::shut_down(Context* on_finish) {
  // release any IO waiting on exclusive lock
  Contexts on_dispatches;
  {
    // 独占队列以免取锁回调同时取走同一批请求。
    std::unique_lock locker{m_lock};
    // 交换后成员队列为空，局部列表负责逐个唤醒。
    std::swap(on_dispatches, m_on_dispatches);
  }

  // 在锁外恢复分派，回调重新进入分派链时不会递归持锁。
  for (auto ctx : on_dispatches) {
    // 分派器已移除本层，返回零让等待者重新分派并越过已移除的层。
    ctx->complete(0);
  }

  // 所有等待者都已收到恢复信号，本层才确认退出。
  on_finish->complete(0);
}

// 开启指定方向的取锁要求，并按需等待已越过本层的写入。
template <typename I>
void ImageDispatch<I>::set_require_lock(bool init_shutdown,
                                        io::Direction direction,
                                        Context* on_finish) {
  // pause any matching IO from proceeding past this layer
  // 先改变后续请求的准入条件，再向下层发刷新。
  set_require_lock(direction, true);

  // 只限制读时无需等待在途写，可以在当前调用栈完成。
  if (direction == io::DIRECTION_READ) {
    on_finish->complete(0);
    return;
  }

  // push through a flush for any in-flight writes at lower levels
  // 把完成通知交给异步刷写，调用方将收到下层刷写结果。
  auto aio_comp = io::AioCompletion::create_and_start(
    on_finish, util::get_image_ctx(m_image_ctx), io::AIO_TYPE_FLUSH);
  // 从独占锁层之后下发，避免刷新被刚设置的限制拦住。
  auto req = io::ImageDispatchSpec::create_flush(
    *m_image_ctx, io::IMAGE_DISPATCH_LAYER_EXCLUSIVE_LOCK, aio_comp,
    // 初始化或关闭时跳过镜像元数据刷新，普通让锁时仍可检查元数据。
    (init_shutdown ?
      io::FLUSH_SOURCE_EXCLUSIVE_LOCK_SKIP_REFRESH :
      io::FLUSH_SOURCE_EXCLUSIVE_LOCK), {});
  // 提交后由完成对象接续，当前函数不等待下层返回。
  req->send();
}

// 持锁初始化成功或释放准备中止时恢复指定方向的通行。
template <typename I>
void ImageDispatch<I>::unset_require_lock(io::Direction direction) {
  // 这里只清除标志，不主动遍历取锁等待队列。
  set_require_lock(direction, false);
}

// 在同一临界区修改方向标志并计算整体限制是否改变。
template <typename I>
bool ImageDispatch<I>::set_require_lock(io::Direction direction, bool enabled) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "direction=" << direction << ", enabled=" << enabled
                 << dendl;

  // 与请求入队前的复查互斥，避免只观察到双向更新的一半。
  std::unique_lock locker{m_lock};
  // 先记录是否已有任一方向受限，供更新后比较。
  auto prev_require_lock = (m_require_lock_on_read || m_require_lock_on_write);

  switch (direction) {
  // 单独改变读限制，保留写方向原值。
  case io::DIRECTION_READ:
    m_require_lock_on_read = enabled;
    break;
  // 单独改变写限制，读请求仍按原策略分派。
  case io::DIRECTION_WRITE:
    m_require_lock_on_write = enabled;
    break;
  // 同时限制或放行两种方向，其他线程解锁后才可见。
  case io::DIRECTION_BOTH:
    m_require_lock_on_read = enabled;
    m_require_lock_on_write = enabled;
    break;
  }

  // 任一方向仍受限就不能视为完全放行。
  bool require_lock = (m_require_lock_on_read || m_require_lock_on_write);
  // 已限制写时再限制读会更新标志，但整体状态不变，返回假。
  return ((enabled && !prev_require_lock && require_lock) ||
          (!enabled && prev_require_lock && !require_lock));
}

// 按读方向决定是否暂存本次读取。
template <typename I>
bool ImageDispatch<I>::read(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    io::ReadResult &&read_result, IOContext io_context, int op_flags,
    int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 读时复制等情形要求先持锁，接管后调用者应停止本轮下发。
  if (needs_exclusive_lock(true, tid, dispatch_result, on_dispatched)) {
    return true;
  }

  // 保留原读范围和结果对象供下层使用。
  return false;
}

// 普通写入在消费数据缓冲区之前检查独占锁。
template <typename I>
bool ImageDispatch<I>::write(
    io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 写方向受限且本层接管回调时，禁止重复提交写入。
  if (needs_exclusive_lock(false, tid, dispatch_result, on_dispatched)) {
    return true;
  }

  // 未接管时由下层继续分派原写请求。
  return false;
}

// 把可能改变对象内容的丢弃操作纳入写侧取锁。
template <typename I>
bool ImageDispatch<I>::discard(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 需要等锁时保留原丢弃范围和以字节计的粒度。
  if (needs_exclusive_lock(false, tid, dispatch_result, on_dispatched)) {
    return true;
  }

  // 允许下层按原粒度执行丢弃。
  return false;
}

// 在下层展开重复写模式前检查一次写权限。
template <typename I>
bool ImageDispatch<I>::write_same(
    io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 已接管分派时不在本轮继续传递模式缓冲区。
  if (needs_exclusive_lock(false, tid, dispatch_result, on_dispatched)) {
    return true;
  }

  // 放行后由下层处理重复数据。
  return false;
}

// 整个比较写请求按写操作检查，避免把比较阶段单独放行。
template <typename I>
bool ImageDispatch<I>::compare_and_write(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << ", image_extents=" << image_extents
                 << dendl;

  // 等锁期间保留比较值、新值和失配位置输出参数。
  if (needs_exclusive_lock(false, tid, dispatch_result, on_dispatched)) {
    return true;
  }

  // 下层接手后才会比较数据并报告失配。
  return false;
}

// 区分用户刷写与分派链内部排空在途请求的刷新。
template <typename I>
bool ImageDispatch<I>::flush(
    io::AioCompletion* aio_comp, io::FlushSource flush_source,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // don't attempt to grab the exclusive lock if were are just internally
  // clearing out our in-flight IO queue
  // 内部刷新直接通过，避免释放流程反过来等待重新取锁。
  if (flush_source != io::FLUSH_SOURCE_USER) {
    return false;
  }

  // 用户刷新与普通写入遵循同一取锁要求。
  if (needs_exclusive_lock(false, tid, dispatch_result, on_dispatched)) {
    return true;
  }

  // 无需接管时把刷新交给下层。
  return false;
}

// 在调用方持锁期间读取该操作对应的方向标志。
template <typename I>
bool ImageDispatch<I>::is_lock_required(bool read_op) const {
  // 初查允许共享持锁，入队前复查则持有独占锁。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 读写标志彼此独立，写受限时普通读仍可能通过。
  return ((read_op && m_require_lock_on_read) ||
          (!read_op && m_require_lock_on_write));
}

// 决定直接放行、返回缺锁错误，或把分派回调挂到取锁队列。
template <typename I>
bool ImageDispatch<I>::needs_exclusive_lock(bool read_op, uint64_t tid,
                                            io::DispatchResult* dispatch_result,
                                            Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  bool lock_required = false;
  {
    // 先共享读取限制，离开作用域后才申请镜像所有权锁。
    std::shared_lock locker{m_lock};
    lock_required = is_lock_required(read_op);
  }

  // 只有初查受限的请求才需要访问镜像的独占锁实例。
  if (lock_required) {
    // 共享持锁期间关闭路径不能更换锁指针，随后再独占本层队列。
    std::shared_lock owner_locker{m_image_ctx->owner_lock};
    // 两次加锁之间可能已经禁用独占锁，此时直接继续分派。
    if (m_image_ctx->exclusive_lock == nullptr) {
      // raced with the exclusive lock being disabled
      return false;
    }

    ldout(cct, 5) << "exclusive lock required: delaying IO" << dendl;
    // 显式持锁策略不允许用本次 I/O 触发取锁。
    if (!m_image_ctx->get_exclusive_lock_policy()->may_auto_request_lock()) {
      lderr(cct) << "op requires exclusive lock" << dendl;

      // 选择继续分派的错误路径，负值会直接传给异步完成对象。
      *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
      // 观察者被列入阻止名单时返回 -EBLOCKLISTED，否则返回 -EROFS。
      on_dispatched->complete(
        m_image_ctx->exclusive_lock->get_unlocked_op_error());
      return true;
    }

    // block potential races with other incoming IOs
    // 将队首判定与追加放在同一临界区，防止并发请求各自发起取锁。
    std::unique_lock locker{m_lock};
    // 用回调地址识别正在复查的队首，判断不依赖请求编号。
    bool retesting_lock = (
      !m_on_dispatches.empty() && m_on_dispatches.front() == on_dispatched);
    // 已有等待者且本次并非队首复查时，复用正在进行的申请。
    if (!m_on_dispatches.empty() && !retesting_lock) {
      // 唤醒后要重新经过本层，届时锁可能已再次交出。
      *dispatch_result = io::DISPATCH_RESULT_RESTART;
      // 只保存分派回调，原请求及缓冲区仍由 ImageDispatchSpec 持有。
      m_on_dispatches.push_back(on_dispatched);
      return true;
    }

    // 等待独占访问队列期间可能已解除限制，发起申请前再次确认。
    if (!is_lock_required(read_op)) {
      return false;
    }

    // 只有空队列或队首复查路径能走到新的取锁申请。
    ceph_assert(m_on_dispatches.empty() || retesting_lock);
    // 提交前先登记等待者，确保完成回调可找到对应请求。
    m_on_dispatches.push_back(on_dispatched);
    // 调用锁管理器前释放本层互斥量，避免阻塞其更新方向标志。
    locker.unlock();

    // 即便取锁返回成功，也要在重新分派时确认当前方向仍可通过。
    *dispatch_result = io::DISPATCH_RESULT_RESTART;
    // 将取锁结果转入镜像工作队列，脱离当前持锁调用栈处理。
    auto ctx = create_async_context_callback(
      *m_image_ctx, create_context_callback<
        ImageDispatch<I>, &ImageDispatch<I>::handle_acquire_lock>(this));
    // 向当前独占锁实例提交申请，返回真表示已接管分派。
    m_image_ctx->exclusive_lock->acquire_lock(ctx);
    return true;
  }

  // 初查未受限时不取得镜像所有权锁。
  return false;
}

// 每轮取锁至多向队首传递一次普通错误，其余请求重新分派。
template <typename I>
void ImageDispatch<I>::handle_acquire_lock(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 独占队列以划定本轮唤醒范围，隔离随后到达的请求。
  std::unique_lock locker{m_lock};
  // 发起取锁前已经登记发起者，完成时应至少有一个等待者。
  ceph_assert(!m_on_dispatches.empty());

  Context* failed_dispatch = nullptr;
  Contexts on_dispatches;
  // 与关闭竞争时保留整批请求，重启后重新判断独占锁层是否仍在。
  if (r == -ERESTART) {
    ldout(cct, 5) << "IO raced with exclusive lock shutdown" << dendl;
  // 其他负值只终止本轮队首请求。
  } else if (r < 0) {
    lderr(cct) << "failed to acquire exclusive lock: " << cpp_strerror(r)
               << dendl;
    // 从待重启列表摘出失败者，避免同一回调再收到成功信号。
    failed_dispatch = m_on_dispatches.front();
    m_on_dispatches.pop_front();
  }

  // re-test if lock is still required (i.e. it wasn't acquired/lost) via a
  // restart dispatch
  // 一次移出剩余等待者，使下一轮取锁可使用空队列。
  std::swap(on_dispatches, m_on_dispatches);
  // 释放队列锁后再调用可能立即重入本层的分派回调。
  locker.unlock();

  // 有普通错误时先将原错误交给队首的异步完成对象。
  if (failed_dispatch != nullptr) {
    failed_dispatch->complete(r);
  }
  // 逐个恢复其余请求，各自根据最新策略和方向标志复查。
  for (auto ctx : on_dispatches) {
    // 零表示允许重启分派，不能据此判定原 I/O 成功。
    ctx->complete(0);
  }
}

} // namespace exclusive_lock
} // namespace librbd

template class librbd::exclusive_lock::ImageDispatch<librbd::ImageCtx>;
