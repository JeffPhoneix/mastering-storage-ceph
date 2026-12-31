// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/cache/WriteAroundObjectDispatch.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::WriteAroundObjectDispatch: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace cache {

using librbd::util::data_object_name;

// 保存配置容量，按初始直写要求决定当前能否提前应答。
template <typename I>
WriteAroundObjectDispatch<I>::WriteAroundObjectDispatch(
    I* image_ctx, size_t max_dirty, bool writethrough_until_flush)
  : m_image_ctx(image_ctx), m_init_max_dirty(max_dirty), m_max_dirty(max_dirty),
    m_lock(ceph::make_mutex(util::unique_lock_name(
      "librbd::cache::WriteAroundObjectDispatch::lock", this))) {
  // 若需先观察用户刷新，暂时将有效额度设为零。
  if (writethrough_until_flush) {
    m_max_dirty = 0;
  }
}

// 析构时没有额外排空逻辑。
template <typename I>
WriteAroundObjectDispatch<I>::~WriteAroundObjectDispatch() {
}

// 注册绕写策略前先处理提前应答引起的缓冲区寿命问题。
template <typename I>
void WriteAroundObjectDispatch<I>::init() {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // add ourself to the IO object dispatcher chain
  // 即使当前处于直写期，也按后续可能启用的额度判断。
  if (m_init_max_dirty > 0) {
    // 调用方收到成功后可以复用输入，后端写仍可能在使用数据。
    m_image_ctx->disable_zero_copy = true;
  }
  // 此后由本层协调对象请求的下发时机。
  m_image_ctx->io_object_dispatcher->register_dispatch(this);
}

// 直接通知关闭完成，此处没有等待在途写的步骤。
template <typename I>
void WriteAroundObjectDispatch<I>::shut_down(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  on_finish->complete(0);
}

// 逐段查询读范围是否与已预留的写冲突。
template <typename I>
bool WriteAroundObjectDispatch<I>::read(
    uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
    int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
    uint64_t* version, int* object_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  // 默认不截留读请求。
  bool handled = false;
  // 同一对象的各段共享继续分派回调。
  for (auto& extent: *extents) {
    // 按位或不会短路，已有冲突时仍会检查后续区间。
    handled |= dispatch_unoptimized_io(object_no, extent.offset, extent.length,
                                       dispatch_result, on_dispatched);
  }
  // 只要有一段被截留，就由本层负责恢复分派。
  return handled;
}

// 将丢弃视作覆盖目标范围的操作。
template <typename I>
bool WriteAroundObjectDispatch<I>::discard(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    IOContext io_context, int discard_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;

  // 按对象区间计入额度，此入口没有额外访问标志。
  return dispatch_io(object_no, object_off, object_len, 0, dispatch_result,
                     on_finish, on_dispatched);
}

// 普通写只调度发送时机，保留数据供下层使用。
template <typename I>
bool WriteAroundObjectDispatch<I>::write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
    IOContext io_context, int op_flags, int write_flags,
    std::optional<uint64_t> assert_version,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context**on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << data.length() << dendl;

  // 按实际数据长度申请额度，并由访问标志决定能否提前应答。
  return dispatch_io(object_no, object_off, data.length(), op_flags,
                     dispatch_result, on_finish, on_dispatched);
}

// 对重复写调度整个目标区间。
template <typename I>
bool WriteAroundObjectDispatch<I>::write_same(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    io::LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
    IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context**on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;

  // 使用展开后的目标长度，不能用较短的模式长度代替。
  return dispatch_io(object_no, object_off, object_len, op_flags,
                     dispatch_result, on_finish, on_dispatched);
}

// 比较写必须保留真实的比较与替换结果。
template <typename I>
bool WriteAroundObjectDispatch<I>::compare_and_write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
    ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
    int* object_dispatch_flags, uint64_t* journal_tid,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  // 只对比较范围检查冲突，不替换最终回调。
  return dispatch_unoptimized_io(object_no, object_off, cmp_data.length(),
                                 dispatch_result, on_dispatched);
}

// 将刷新下发和通知调用方分成两次顺序检查。
template <typename I>
bool WriteAroundObjectDispatch<I>::flush(
    io::FlushSource flush_source, const ZTracer::Trace &parent_trace,
    uint64_t* journal_tid, io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 把策略切换、在途检查和刷新登记与写完成串行化。
  std::lock_guard locker{m_lock};
  // 内部刷新不会结束首次用户刷新前的直写期。
  if (flush_source == io::FLUSH_SOURCE_USER && !m_user_flushed) {
    // 此处记录收到刷新，尚未取得下层结果。
    m_user_flushed = true;
    // 只有初始配置允许提前应答时才恢复额度。
    if (m_max_dirty == 0 && m_init_max_dirty > 0) {
      ldout(cct, 5) << "first user flush: enabling write-around" << dendl;
      // 后续写按配置字节数限流。
      m_max_dirty = m_init_max_dirty;
    }
  }

  // 无在途绕写时直接透传，未在此取走此前暂存的错误。
  if (m_in_flight_io_tids.empty()) {
    // no in-flight IO (also implies no queued/blocked IO)
    return false;
  }

  // 刷新与写共用序号，便于区分刷新前后的操作。
  auto tid = ++m_last_tid;
  // 保存异步包装的原通知，可能要等其他写完成才使用。
  auto ctx = util::create_async_context_callback(*m_image_ctx, *on_finish);

  // 仍需下层执行实际刷新。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 截获下层结果，由本层核对前序写是否完成。
  *on_finish = new LambdaContext([this, tid](int r) {
      // 按序号找回被替换的原通知。
      handle_in_flight_flush_complete(r, tid);
    });

  // 所有早先绕写均已放行时，刷新可直接下发。
  if (m_queued_ios.empty() && m_blocked_ios.empty()) {
    // immediately allow the flush to be dispatched
    ldout(cct, 20) << "dispatching: tid=" << tid << dendl;
    // 先登记最终通知，以便下层立即返回时能找到它。
    m_in_flight_flushes.emplace(tid, ctx);
    // 返回假允许继续分派，最终回调已经被本层替换。
    return false;
  }

  // cannot dispatch the flush until after preceeding IO is dispatched
  ldout(cct, 20) << "queueing: tid=" << tid << dendl;
  // 前序写尚在等待范围或容量，保留恢复入口和完成入口。
  m_queued_flushes.emplace(tid, QueuedFlush{ctx, on_dispatched});
  // 返回真暂停本次刷新，等待写完成路径重新检查。
  return true;
}

// 普通读、比较写和强制单元访问写仅在范围冲突时等待。
template <typename I>
bool WriteAroundObjectDispatch<I>::dispatch_unoptimized_io(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    io::DispatchResult* dispatch_result, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;

  // 锁内完成冲突检查和登记，避免错过并发写释放区间的通知。
  m_lock.lock();
  // 仅查询同一对象上已预留的区间。
  auto in_flight_extents_it = m_in_flight_extents.find(object_no);
  // 对象没有预留范围或范围相离时可直接下发。
  if (in_flight_extents_it == m_in_flight_extents.end() ||
      !in_flight_extents_it->second.intersects(object_off, object_len)) {
    // no IO in-flight to the specified extent
    // 透传前释放锁，不改动原完成回调。
    m_lock.unlock();
    return false;
  }

  // write IO is in-flight -- it needs to complete before the unoptimized
  // IO can be dispatched
  // 为需要等待的操作分配序号，以便按序恢复。
  auto tid = ++m_last_tid;
  ldout(cct, 20) << "blocked by in-flight IO: tid=" << tid << dendl;
  // 唤醒后继续向下执行原操作。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 保存范围与恢复回调，空完成指针表示无需提前应答。
  m_blocked_unoptimized_ios[object_no].emplace(
    tid, BlockedIO{object_off, object_len, nullptr, on_dispatched});
  // 等待期间不占用调度锁。
  m_lock.unlock();

  return true;
}

// 为可提前应答的请求分别检查范围冲突和字节额度。
template <typename I>
bool WriteAroundObjectDispatch<I>::dispatch_io(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    int op_flags, io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;

  // 将模式判断、序号分配和排队同完成路径串行化。
  m_lock.lock();
  // 有效上限为零时保留原回调，等待下层真实结果。
  if (m_max_dirty == 0) {
    // write-through mode is active -- no-op the cache
    // 直写透传前解除调度锁。
    m_lock.unlock();
    return false;
  }

  // 强制单元访问要求真实完成，不能走提前成功路径。
  if ((op_flags & LIBRADOS_OP_FLAG_FADVISE_FUA) != 0) {
    // force unit access flag is set -- disable write-around
    // 后续范围检查会自行取锁，必须先释放当前锁。
    m_lock.unlock();
    // 即使不能提前应答，也不能越过相交的已预留写。
    return dispatch_unoptimized_io(object_no, object_off, object_len,
                                   dispatch_result, on_dispatched);
  }

  // 分配与刷新可比较的本地序号。
  auto tid = ++m_last_tid;
  // 保存对上通知，稍后在放行时异步报告成功。
  auto ctx = util::create_async_context_callback(*m_image_ctx, *on_finish);

  // 数据仍沿原分派链向下传递。
  *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
  // 下层完成只负责回收额度、记录错误和推进队列。
  *on_finish = new LambdaContext(
    [this, tid, object_no, object_off, object_len](int r) {
      // 保留对象范围以便完成时准确释放预留。
      handle_in_flight_io_complete(r, tid, object_no, object_off, object_len);
    });

  // 在申请字节额度之前先尝试独占目标范围。
  bool blocked = block_overlapping_io(&m_in_flight_extents[object_no],
                                      object_off, object_len);
  // 已被占用时先等待范围，不能再重复登记区间。
  if (blocked) {
    ldout(cct, 20) << "blocked on overlap: tid=" << tid << dendl;
    // 将尚未下发的序号纳入刷新判断。
    m_queued_or_blocked_io_tids.insert(tid);
    // 按对象保存起点、长度和两个不同阶段的回调。
    m_blocked_ios[object_no].emplace(tid, BlockedIO{object_off, object_len, ctx,
                                                    on_dispatched});
    // 后续由释放区间的写完成路径唤醒。
    m_lock.unlock();
  // 无冲突且获得额度时已登记为在途。
  } else if (can_dispatch_io(tid, object_len)) {
    // 继续分派可能同步完成，必须先解锁。
    m_lock.unlock();

    ldout(cct, 20) << "dispatching: tid=" << tid << dendl;
    // 先让原对象请求进入下层。
    on_dispatched->complete(0);
    // 再向调用方提前应答，无需等待后端写结果。
    ctx->complete(0);
  } else {
    ldout(cct, 20) << "queueing: tid=" << tid << dendl;
    // 仅容量不足时仍需阻止后续刷新越过本次写。
    m_queued_or_blocked_io_tids.insert(tid);
    // 此时范围已预留，队列只需保存长度和回调。
    m_queued_ios.emplace(tid, QueuedIO{object_len, ctx, on_dispatched});
    // 让后端完成路径取得锁并释放容量。
    m_lock.unlock();
  }
  // 无论已经放行还是暂存，本层都已接管分派回调。
  return true;
}

// 在同一临界区内判定冲突并预留空闲范围。
template <typename I>
bool WriteAroundObjectDispatch<I>::block_overlapping_io(
    InFlightObjectExtents* in_flight_object_extents, uint64_t object_off,
    uint64_t object_len) {
  // 与任一已占用字节重叠就等待，不修改集合。
  if (in_flight_object_extents->intersects(object_off, object_len)) {
    return true;
  }

  // 即使之后要排队等额度，也先阻止相交请求越过本次写。
  in_flight_object_extents->insert(object_off, object_len);
  return false;
}

// 释放完成范围，先检查普通操作，再尝试为阻塞的绕写预留区间。
template <typename I>
void WriteAroundObjectDispatch<I>::unblock_overlapping_ios(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    Contexts* unoptimized_io_dispatches) {
  auto cct = m_image_ctx->cct;
  // 调用方持锁，保证释放和重新预留之间不会插入新写。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 找到刚完成的写所属对象。
  auto in_flight_extents_it = m_in_flight_extents.find(object_no);
  // 获准发送时必已登记对应范围。
  ceph_assert(in_flight_extents_it != m_in_flight_extents.end());

  auto& in_flight_object_extents = in_flight_extents_it->second;
  // 只移除本次写覆盖的字节，保留其他预留。
  in_flight_object_extents.erase(object_off, object_len);

  // handle unoptimized IOs that were blocked by in-flight IO
  // 临时合并仍被阻塞的普通操作范围，供后续绕写避让。
  InFlightObjectExtents blocked_unoptimized_ios;
  // 只需复查同一对象的等待者。
  auto blocked_unoptimized_ios_it = m_blocked_unoptimized_ios.find(object_no);
  // 没有普通等待者时直接检查绕写队列。
  if (blocked_unoptimized_ios_it != m_blocked_unoptimized_ios.end()) {
    auto& blocked_unoptimized_object_ios = blocked_unoptimized_ios_it->second;
    // 按序逐个复查，后面的不相交操作也有机会放行。
    for (auto it = blocked_unoptimized_object_ios.begin();
         it != blocked_unoptimized_object_ios.end();) {
      auto& blocked_io = it->second;
      // 与所有剩余预留都不相交时才可恢复。
      if (!in_flight_object_extents.intersects(blocked_io.offset,
                                               blocked_io.length)) {
        // 先收集继续分派回调，留到解锁后调用。
        unoptimized_io_dispatches->emplace(it->first, blocked_io.on_dispatched);
        // 删除已选中的等待项并取得下一个迭代位置。
        it = blocked_unoptimized_object_ios.erase(it);
      } else {
        // 合并仍冲突的范围，后面的绕写本轮不能占用这些字节。
        blocked_unoptimized_ios.union_insert(blocked_io.offset,
                                             blocked_io.length);
        // 保留该项供下一次释放后复查。
        ++it;
      }
    }

    // 最后一项移走后删除空的对象索引。
    if (blocked_unoptimized_object_ios.empty()) {
      m_blocked_unoptimized_ios.erase(blocked_unoptimized_ios_it);
    }
  }

  // handle optimized IOs that were blocked
  // 查找因本对象区间冲突而暂停的绕写。
  auto blocked_io_it = m_blocked_ios.find(object_no);
  // 有等待项才尝试按序重新预留。
  if (blocked_io_it != m_blocked_ios.end()) {
    auto& blocked_object_ios = blocked_io_it->second;

    // 从本对象最早被阻塞的绕写开始。
    auto blocked_object_ios_it = blocked_object_ios.begin();
    // 只推进能连续取得范围的队首请求。
    while (blocked_object_ios_it != blocked_object_ios.end()) {
      // 预存下一位置，避免删除当前项后使用失效迭代器。
      auto next_blocked_object_ios_it = blocked_object_ios_it;
      ++next_blocked_object_ios_it;

      auto& blocked_io = blocked_object_ios_it->second;
      // 先避开尚在等待的普通操作，再尝试预留现有空闲范围。
      if (blocked_unoptimized_ios.intersects(blocked_io.offset,
                                             blocked_io.length) ||
          block_overlapping_io(&in_flight_object_extents, blocked_io.offset,
                               blocked_io.length)) {
        // 首个冲突即停止，后续绕写留待下次检查。
        break;
      }

      // move unblocked IO to the queued list, which will get processed when
      // there is capacity
      // 沿用原序号，使已有刷新仍能识别这笔前序写。
      auto tid = blocked_object_ios_it->first;
      ldout(cct, 20) << "queueing unblocked: tid=" << tid << dendl;
      // 获得范围后转入容量队列，此时还没有提前应答。
      m_queued_ios.emplace(tid, blocked_io);

      // 从冲突队列删除已转移的节点。
      blocked_object_ios.erase(blocked_object_ios_it);
      blocked_object_ios_it = next_blocked_object_ios_it;
    }

    // 不再有冲突等待时释放该对象的队列。
    if (blocked_object_ios.empty()) {
      m_blocked_ios.erase(blocked_io_it);
    }
  }

  // 没有剩余或新预留的区间时删除对象索引。
  if (in_flight_object_extents.empty()) {
    m_in_flight_extents.erase(in_flight_extents_it);
  }
}

// 判断是否可下发，成功时立即扣用在途额度。
template <typename I>
bool WriteAroundObjectDispatch<I>::can_dispatch_io(
    uint64_t tid, uint64_t length) {
  // 容量判断和记账必须与其他发送及完成操作互斥。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 在途字节为零时允许单笔超限请求前进，否则合计不能超限。
  if (m_in_flight_bytes == 0 || m_in_flight_bytes + length <= m_max_dirty) {
    // no in-flight IO or still under max write-around in-flight limit.
    // allow the dispatcher to proceed to send the IO but complete it back
    // to the invoker.
    // 先计入本次字节数，再让调用方恢复分派。
    m_in_flight_bytes += length;
    // 登记序号供刷新完成路径查找前序写。
    m_in_flight_io_tids.insert(tid);
    return true;
  }

  // 额度不足时不记账，等待下一次写完成。
  return false;
}

// 处理真实写结果，在锁内更新队列，在锁外依次执行通知。
template <typename I>
void WriteAroundObjectDispatch<I>::handle_in_flight_io_complete(
    int r, uint64_t tid, uint64_t object_no, uint64_t object_off,
    uint64_t object_len) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << ", tid=" << tid << dendl;

  // 释放额度与选取下一批可发送请求共用同一临界区。
  m_lock.lock();
  // 移除已返回的写，使后续刷新可以越过该序号。
  m_in_flight_io_tids.erase(tid);
  // 防止回收长度超过已登记字节数造成无符号下溢。
  ceph_assert(m_in_flight_bytes >= object_len);
  // 失败也归还额度，否则等待者可能一直无法下发。
  m_in_flight_bytes -= object_len;

  // 早先已向上应答，后端失败只能另行记录。
  if (r < 0) {
    lderr(cct) << "IO error encountered: tid=" << tid << ": "
               << cpp_strerror(r) << dendl;
    // 有未取走的错误时保留最先记录的负值。
    if (m_pending_flush_error == 0) {
      m_pending_flush_error = r;
    }
  }

  // any overlapping blocked IOs can be queued now
  Contexts unoptimized_io_dispatches;
  // 解除本笔范围占用并收集无需提前应答的可恢复操作。
  unblock_overlapping_ios(object_no, object_off, object_len,
                          &unoptimized_io_dispatches);

  // collect any flushes that are ready for completion
  int pending_flush_error = 0;
  // 筛出下层已返回且不再等待前序写的刷新。
  auto finished_flushes = collect_finished_flushes();
  // 没有可完成的刷新时继续保留错误。
  if (!finished_flushes.empty()) {
    // 把错误转移给本批回调，同时清零共享错误槽。
    std::swap(pending_flush_error, m_pending_flush_error);
  }

  // collect any queued IOs that are ready for dispatch
  // 用刚释放的容量放行已经预留区间的写。
  auto ready_ios = collect_ready_ios();

  // collect any queued flushes that were tied to queued IOs
  // 更新待发写序号后才能判断哪些刷新可以继续。
  auto ready_flushes = collect_ready_flushes();
  // 所有外部回调均移到锁外，避免同步重入调度逻辑。
  m_lock.unlock();

  // dispatch any ready unoptimized IOs
  // 先恢复普通操作，随后才下发新获额度的绕写。
  for (auto& it : unoptimized_io_dispatches) {
    ldout(cct, 20) << "dispatching unoptimized IO: tid=" << it.first << dendl;
    // 仅允许继续分派，最终结果仍由下层决定。
    it.second->complete(0);
  }

  // complete flushes that were waiting on in-flight IO
  // (and propagate any IO error to first flush)
  // 这里循环内没有清零，本批每个刷新都收到同一个暂存结果。
  for (auto& it : finished_flushes) {
    ldout(cct, 20) << "completing flush: tid=" << it.first << ", "
                   << "r=" << pending_flush_error << dendl;
    // 通过保存的原通知传回本批结果。
    it.second->complete(pending_flush_error);
  }

  // dispatch any ready queued IOs
  // 按序处理已经完成容量记账的写。
  for (auto& it : ready_ios) {
    ldout(cct, 20) << "dispatching IO: tid=" << it.first << dendl;
    // 放行实际的对象操作。
    it.second.on_dispatched->complete(0);
    // 独立通知原调用方成功，后端仍可能报错。
    it.second.on_finish->complete(0);
  }

  // dispatch any ready flushes
  // 前序写都已放行，最后恢复对应的刷新。
  for (auto& it : ready_flushes) {
    ldout(cct, 20) << "dispatching flush: tid=" << it.first << dendl;
    // 此处仅继续分派，最终刷新回调仍保存在在途表中。
    it.second->complete(0);
  }
}

// 下层刷新返回后，等待更早的绕写完成再通知调用方。
template <typename I>
void WriteAroundObjectDispatch<I>::handle_in_flight_flush_complete(
    int r, uint64_t tid) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << ", tid=" << tid << dendl;

  // 在锁内与写完成路径协调，避免两边重复取走同一个刷新。
  m_lock.lock();

  // move the in-flight flush to the pending completion list
  // 用分派前登记的序号找回原通知。
  auto it = m_in_flight_flushes.find(tid);
  // 每个下层刷新回调都应有唯一在途记录。
  ceph_assert(it != m_in_flight_flushes.end());

  // 进入待完成表，仍可能有更早的在途写。
  m_pending_flushes.emplace(it->first, it->second);
  // 移除已收到下层通知的记录。
  m_in_flight_flushes.erase(it);

  // collect any flushes that are ready for completion
  int pending_flush_error = 0;
  // 重新核对最早的在途写，可能同时放行多个刷新。
  auto finished_flushes = collect_finished_flushes();
  // 仅有可通知的刷新时才消费累计写错误。
  if (!finished_flushes.empty()) {
    // 这里取的是暂存写错误，形参中的下层刷新结果未参与赋值。
    std::swap(pending_flush_error, m_pending_flush_error);
  }
  // 解锁后才调用保存的上层回调。
  m_lock.unlock();

  // complete flushes that were waiting on in-flight IO
  // (and propagate any IO errors)
  // 按序号依次返回已经满足条件的刷新。
  for (auto& it : finished_flushes) {
    ldout(cct, 20) << "completing flush: tid=" << it.first << dendl;
    // 首个通知取得本次取出的写错误。
    it.second->complete(pending_flush_error);
    // 此路径在每轮后清零，同批后续刷新收到成功。
    pending_flush_error = 0;
  }
}

// 按序从待发写队列中取出能立即分配额度的前缀。
template <typename I>
typename WriteAroundObjectDispatch<I>::QueuedIOs
WriteAroundObjectDispatch<I>::collect_ready_ios() {
  // 锁内同时维护容量、在途集合和刷新依赖。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  QueuedIOs queued_ios;

  // 每轮处理当前最小序号，成功移除后才检查下一笔。
  while (true) {
    auto it = m_queued_ios.begin();
    // 队列为空或首笔无法获额度时停止，不跳过大请求。
    if (it == m_queued_ios.end() ||
        !can_dispatch_io(it->first, it->second.length)) {
      break;
    }

    // 保存已完成在途登记的请求供锁外下发。
    queued_ios.emplace(it->first, it->second);
    // 从刷新要等待的未下发集合中移除该序号。
    m_queued_or_blocked_io_tids.erase(it->first);
    // 移走回调后删去原容量等待项。
    m_queued_ios.erase(it);
  }
  return queued_ios;
}

// 筛出所有更早绕写均已获准发送的刷新。
template <typename I>
typename WriteAroundObjectDispatch<I>::Contexts
WriteAroundObjectDispatch<I>::collect_ready_flushes() {
  // 持锁保证检查期间未下发写的最小序号稳定。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  Contexts ready_flushes;
  // 容量不足和范围冲突两类等待都能阻止刷新下发。
  auto io_tid_it = m_queued_or_blocked_io_tids.begin();
  // 每轮检查最早排队的刷新。
  while (true) {
    auto it = m_queued_flushes.begin();
    // 队列耗尽或仍有更早的待发写时停止。
    if (it == m_queued_flushes.end() ||
        (io_tid_it != m_queued_or_blocked_io_tids.end() &&
         *io_tid_it < it->first)) {
      break;
    }

    // 先将原完成通知转入在途表。
    m_in_flight_flushes.emplace(it->first, it->second.on_finish);
    // 将继续分派入口交给锁外调用者。
    ready_flushes.emplace(it->first, it->second.on_dispatched);
    // 两个回调都已转移，删除等待记录。
    m_queued_flushes.erase(it);
  }

  return ready_flushes;
}

// 从已返回的刷新中取出不再依赖前序写的通知。
template <typename I>
typename WriteAroundObjectDispatch<I>::Contexts
WriteAroundObjectDispatch<I>::collect_finished_flushes() {
  // 与写完成时移除在途序号的操作共用同一把锁。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  Contexts finished_flushes;
  // 最早未完成的写决定本轮可以通知的刷新范围。
  auto io_tid_it = m_in_flight_io_tids.begin();
  // 每轮选取待完成表中序号最小的刷新。
  while (true) {
    auto it = m_pending_flushes.begin();
    // 若仍有更早的写未完成，本次和更晚的刷新都继续等待。
    if (it == m_pending_flushes.end() ||
        (io_tid_it != m_in_flight_io_tids.end() && *io_tid_it < it->first)) {
      break;
    }

    // 将已满足条件的原完成通知移交给锁外执行。
    finished_flushes.emplace(it->first, it->second);
    // 删除已取走的记录，避免另一条完成路径再次通知。
    m_pending_flushes.erase(it);
  }
  return finished_flushes;
}

} // namespace cache
} // namespace librbd

template class librbd::cache::WriteAroundObjectDispatch<librbd::ImageCtx>;
