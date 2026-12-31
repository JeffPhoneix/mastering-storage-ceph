// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/ImageWatcher.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/internal.h"
#include "librbd/TaskFinisher.h"
#include "librbd/Types.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/exclusive_lock/Policy.h"
#include "librbd/image_watcher/NotifyLockOwner.h"
#include "librbd/io/AioCompletion.h"
#include "include/encoding.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"
#include "common/perf_counters.h"
#include <boost/bind/bind.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ImageWatcher: "

namespace librbd {

using namespace image_watcher;
using namespace watch_notify;
using util::create_async_context_callback;
using util::create_context_callback;
using util::create_rados_callback;

using ceph::encode;
using ceph::decode;

using namespace boost::placeholders;

// 让锁请求遇到一般错误时默认等一秒再发。
static const double	RETRY_DELAY_SECONDS = 1.0;

// 刷新异步返回前保存整条载荷，避免引用已销毁的解码结果。
template <typename I>
struct ImageWatcher<I>::C_ProcessPayload : public Context {
  // 刷新完成后仍由原镜像监听器决定是否分发。
  ImageWatcher *image_watcher;
  // 通知编号用于把应答关联到原始广播。
  uint64_t notify_id;
  // 保留收到通知时的监听句柄，重连后也按原句柄应答。
  uint64_t handle;
  // 独占载荷直到刷新回调完成分派。
  std::unique_ptr<watch_notify::Payload> payload;

  // 从解码消息移入载荷，并复制后续应答所需的两个标识。
  C_ProcessPayload(ImageWatcher *image_watcher, uint64_t notify_id,
                   uint64_t handle,
                   std::unique_ptr<watch_notify::Payload> &&payload)
    : image_watcher(image_watcher), notify_id(notify_id), handle(handle),
      payload(std::move(payload)) {
  }

  // 此处不按刷新返回码分支，回调时重新判断是否已阻塞通知。
  void finish(int r) override {
    // 只为本次回调中的分发阶段记账，注销会等待它退出。
    image_watcher->m_async_op_tracker.start_op();
    // 刷新期间关闭流程可能已经开始阻塞新通知。
    if (image_watcher->notifications_blocked()) {
      // requests are blocked -- just ack the notification
      bufferlist bl;
      // 用空应答结束本次广播，不再启动镜像操作。
      image_watcher->acknowledge_notify(notify_id, handle, bl);
    } else {
      // 载荷只借给分发过程，延迟执行所需参数由各处理器保存。
      image_watcher->process_payload(notify_id, handle, payload.get());
    }
    // 分发返回即可销账，后续完成通知有自己的在途计数。
    image_watcher->m_async_op_tracker.finish_op();
  }
};

// 在元数据池的镜像头上监听，各镜像分别维护任务和请求状态。
template <typename I>
ImageWatcher<I>::ImageWatcher(I &image_ctx)
  : Watcher(image_ctx.md_ctx, image_ctx.op_work_queue, image_ctx.header_oid),
    m_image_ctx(image_ctx),
    // 任务调度器的键空间属于当前监听器。
    m_task_finisher(new TaskFinisher<Task>(*m_image_ctx.cct)),
    // 请求表和持锁身份分别加锁，锁名带实例地址以区分镜像。
    m_async_request_lock(ceph::make_shared_mutex(
      util::unique_lock_name("librbd::ImageWatcher::m_async_request_lock", this))),
    m_owner_client_id_lock(ceph::make_mutex(
      util::unique_lock_name("librbd::ImageWatcher::m_owner_client_id_lock", this)))
{
}

// 镜像完成注销和回调清理后释放本实例的调度器。
template <typename I>
ImageWatcher<I>::~ImageWatcher()
{
  delete m_task_finisher;
}

// 先唤醒本端远程操作等待者，再注销监听并排空剩余异步工作。
template <typename I>
void ImageWatcher<I>::unregister_watch(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " unregistering image watcher" << dendl;

  // 交回重试信号，避免请求在停止接收结果后继续等待。
  cancel_async_requests();

  // flush the task finisher queue before completing
  // 让最终回调也经过任务队列，排在此前入队的工作之后。
  on_finish = create_async_context_callback(m_task_finisher, on_finish);

  // 基类注销回调只启动清理，原返回码没有直接传给最终回调。
  on_finish = new LambdaContext([this, on_finish](int r) {
    // 移除尚未应答的静默记录，使迟到的本地完成路径转入解冻。
    cancel_quiesce_requests();
    // 取消有键任务，已安排的静默定时器会收到取消回调。
    m_task_finisher->cancel_all();
    // 等待本层跟踪的通知和解冻回调退出后才交还关闭流程。
    m_async_op_tracker.wait_for_ops(on_finish);
  });
  // 把清理包装成注销完成回调，确保基类先停止监听。
  Watcher::unregister_watch(on_finish);
}

// 在关闭前阻止新通知进入，并清理已发出的远程等待。
template <typename I>
void ImageWatcher<I>::block_notifies(Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " "  << __func__ << dendl;

  // 基类已等待其跟踪的通知处理退出，此时再清理等待表。
  on_finish = new LambdaContext([this, on_finish](int r) {
      // 保留静默应答供稍后的注销阶段处理。
      cancel_async_requests();
      // 将基类阻塞操作的结果传回关闭流程。
      on_finish->complete(r);
    });
  // 基类在监听锁下增加阻塞计数，并等待其在途工作结束。
  Watcher::block_notifies(on_finish);
}

// 执行端复制本次进度快照，交给任务线程发送。
template <typename I>
void ImageWatcher<I>::schedule_async_progress(const AsyncRequestId &request,
					      uint64_t offset, uint64_t total) {
  auto ctx = new LambdaContext([this, request, offset, total](int r) {
    // 被同键任务合并或关闭流程取消时直接丢弃这次进度。
    if (r != -ECANCELED) {
      // 保留原操作提供的计量单位，不在通知层换算。
      notify_async_progress(request, offset, total);
    }
  });
  // 同一请求已有进度任务排队时，新任务可被取消。
  m_task_finisher->queue(Task(TASK_CODE_ASYNC_PROGRESS, request), ctx);
}

// 进度广播无需收集业务响应，返回零只表示本端已发起通知。
template <typename I>
int ImageWatcher<I>::notify_async_progress(const AsyncRequestId &request,
				           uint64_t offset, uint64_t total) {
  ldout(m_image_ctx.cct, 20) << this << " remote async request progress: "
			     << request << " @ " << offset
			     << "/" << total << dendl;

  // 携带完整请求身份，其他监听者可据此忽略无关进度。
  send_notify(new AsyncProgressPayload(request, offset, total));
  return 0;
}

// 将最终结果和发送任务的调度状态分开保存。
template <typename I>
void ImageWatcher<I>::schedule_async_complete(const AsyncRequestId &request,
                                              int r) {
  // 排队前先增加计数，防止注销在任务尚未运行时提前结束。
  m_async_op_tracker.start_op();
  // 捕获的 ret_val 是业务结果，回调参数 r 是调度结果。
  auto ctx = new LambdaContext([this, request, ret_val=r](int r) {
    // 调度返回取消码时跳过发送，普通完成任务通过无键队列执行。
    if (r != -ECANCELED) {
      notify_async_complete(request, ret_val);
    }
  });
  // 无任务键的完成通知独立排队，不与进度消息合并。
  m_task_finisher->queue(ctx);
}

// 把执行结果装进消息，同时保留副本供发送回调重试。
template <typename I>
void ImageWatcher<I>::notify_async_complete(const AsyncRequestId &request,
                                            int r) {
  ldout(m_image_ctx.cct, 20) << this << " remote async request finished: "
			     << request << "=" << r << dendl;

  // 回调的最后一个参数接收广播结果，前面的 r 仍是操作结果。
  send_notify(new AsyncCompletePayload(request, r),
    new LambdaContext(boost::bind(&ImageWatcher<I>::handle_async_complete,
                        this, request, r, _1)));
}

// 根据通知发送结果决定重发，最终缓存的始终是业务结果。
template <typename I>
void ImageWatcher<I>::handle_async_complete(const AsyncRequestId &request,
                                            int r, int ret_val) {
  ldout(m_image_ctx.cct, 20) << this << " " << __func__ << ": "
                             << "request=" << request << ", r=" << ret_val
                             << dendl;
  // 通知失败并不改变已经执行完的操作结果。
  if (ret_val < 0) {
    lderr(m_image_ctx.cct) << this << " failed to notify async complete: "
			   << cpp_strerror(ret_val) << dendl;
    // 仅在广播超时且监听尚未注销时重发完成消息。
    if (ret_val == -ETIMEDOUT && !is_unregistered()) {
      // 先给下一次发送记账，避免两次尝试之间在途数短暂归零。
      schedule_async_complete(request, r);
      // 当前尝试已移交重试，暂时保留执行中记录。
      m_async_op_tracker.finish_op();
      return;
    }
  }

  // 写锁下将执行中记录转为完成缓存，避免重发请求穿过两者间隙。
  std::unique_lock async_request_locker{m_async_request_lock};
  // 即使广播最终失败，也记录操作本身的结果供重复请求查询。
  mark_async_request_complete(request, r);
  // 完成缓存已可查询，本次发送不再阻挡注销。
  m_async_op_tracker.finish_op();
}

// 将克隆展平委托给持锁端，父镜像检查由执行端完成。
template <typename I>
void ImageWatcher<I>::notify_flatten(uint64_t request_id,
                                     ProgressContext &prog_ctx,
                                     Context *on_finish) {
  // 调用方持有本地 owner_lock，确保检查期间独占锁对象仍可用。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  // 进入远程分支时必须启用独占锁且本端尚未持锁。
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 将当前监听身份和操作序号组合，区分不同客户端的同号请求。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 先登记展平进度和完成回调，再向镜像头广播。
  notify_async_request(async_request_id, new FlattenPayload(async_request_id),
                       prog_ctx, on_finish);
}

// 转发目标容量及是否允许缩小，供持锁端执行调整。
template <typename I>
void ImageWatcher<I>::notify_resize(uint64_t request_id, uint64_t size,
			            bool allow_shrink,
                                    ProgressContext &prog_ctx,
                                    Context *on_finish) {
  // 在调用方的归属锁下确认本端仍需远程调整容量。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 为容量调整的进度、超时和完成消息建立共同索引。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 按字节传递目标大小，保留调用者对缩小操作的限制。
  notify_async_request(async_request_id,
                       new ResizePayload(async_request_id, size, allow_shrink),
                       prog_ctx, on_finish);
}

// 远程创建快照时保留命名空间、创建标志及进度通道。
template <typename I>
void ImageWatcher<I>::notify_snap_create(uint64_t request_id,
                                         const cls::rbd::SnapshotNamespace &snap_namespace,
					 const std::string &snap_name,
                                         uint64_t flags,
                                         ProgressContext &prog_ctx,
                                         Context *on_finish) {
  // 在归属锁保护下确认快照创建仍需由其他持锁者执行。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 重试时沿用调用方分配的序号，监听身份相同即可命中去重记录。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 将创建标志一并传递，执行端据此决定静默和对象映射步骤。
  notify_async_request(async_request_id,
                       new SnapCreatePayload(async_request_id, snap_namespace,
                                             snap_name, flags),
                       prog_ctx, on_finish);
}

// 用稳定的源快照编号请求持锁者改名。
template <typename I>
void ImageWatcher<I>::notify_snap_rename(uint64_t request_id,
                                         const snapid_t &src_snap_id,
				         const std::string &dst_snap_name,
					 Context *on_finish) {
  // 镜像归属锁保护独占锁指针，实际持锁者才走本地改名。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 将改名请求关联到本次监听，便于按编号接收结果。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 只关注最终结果，以非空的空操作对象占据进度槽。
  notify_async_request(
      async_request_id,
      new SnapRenamePayload(async_request_id, src_snap_id, dst_snap_name),
      m_no_op_prog_ctx, on_finish);
}

// 将删除目标限定在指定快照命名空间内。
template <typename I>
void ImageWatcher<I>::notify_snap_remove(
    uint64_t request_id, const cls::rbd::SnapshotNamespace &snap_namespace,
    const std::string &snap_name, Context *on_finish) {
  // 仅在本端未持有已启用的独占锁时委托删除。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 请求序号用于区分同一快照上的多次删除尝试。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 传递命名空间供接收端区分回收站删除和普通删除。
  notify_async_request(
      async_request_id,
      new SnapRemovePayload(async_request_id, snap_namespace, snap_name),
      m_no_op_prog_ctx, on_finish);
}

// 请求远端保护快照，完成后由调用方继续后续操作。
template <typename I>
void ImageWatcher<I>::notify_snap_protect(
    uint64_t request_id, const cls::rbd::SnapshotNamespace &snap_namespace,
    const std::string &snap_name, Context *on_finish) {
  // 调用方在归属锁内确认保护操作需要远程执行。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 使用独立请求键等待保护结果，避免按快照名匹配回调。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 保护操作不向调用者报告中间进度。
  notify_async_request(
      async_request_id,
      new SnapProtectPayload(async_request_id, snap_namespace, snap_name),
      m_no_op_prog_ctx, on_finish);
}

// 将解除保护交给持锁端，通知层不自行判断克隆依赖。
template <typename I>
void ImageWatcher<I>::notify_snap_unprotect(
    uint64_t request_id, const cls::rbd::SnapshotNamespace &snap_namespace,
    const std::string &snap_name, Context *on_finish) {
  // 本地归属锁稳定独占锁指针，未持锁才可走此路径。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 解除保护使用自己的请求序号，与保护请求分别跟踪。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 使用解除保护专用载荷，仍按命名空间和名称定位目标。
  notify_async_request(
      async_request_id,
      new SnapUnprotectPayload(async_request_id, snap_namespace, snap_name),
      m_no_op_prog_ctx, on_finish);
}

// 将对象映射重建放到持锁端执行，并保留进度反馈。
template <typename I>
void ImageWatcher<I>::notify_rebuild_object_map(uint64_t request_id,
                                                ProgressContext &prog_ctx,
                                                Context *on_finish) {
  // 在归属锁内确认本端不能直接执行重建。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 以监听身份和序号关联可能持续多轮的重建进度。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 仅发送重建意图，执行端从自身镜像上下文读取对象布局。
  notify_async_request(async_request_id,
                       new RebuildObjectMapPayload(async_request_id),
                       prog_ctx, on_finish);
}

// 请求持锁者更改镜像名称，监听目标仍是镜像头对象。
template <typename I>
void ImageWatcher<I>::notify_rename(uint64_t request_id,
                                    const std::string &image_name,
                                    Context *on_finish) {
  // 归属锁下排除本端已经持锁的本地执行路径。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 用请求身份跟踪改名结果，无需以可能变化的名称查表。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 载荷携带目标名称，调用方只等待最终状态。
  notify_async_request(async_request_id,
                       new RenamePayload(async_request_id, image_name),
                       m_no_op_prog_ctx, on_finish);
}

// 以掩码和统一开关方向转发特性变更。
template <typename I>
void ImageWatcher<I>::notify_update_features(uint64_t request_id,
                                             uint64_t features, bool enabled,
                                             Context *on_finish) {
  // 在归属锁下确认该变更仍由其他持锁者执行。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 用请求身份将返回值交还发起本次变更的调用者。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // enabled 为真时启用选中位，为假时禁用选中位。
  notify_async_request(async_request_id,
      new UpdateFeaturesPayload(async_request_id, features, enabled),
      m_no_op_prog_ctx, on_finish);
}

// 委托持锁方推进迁移并回传执行进度。
template <typename I>
void ImageWatcher<I>::notify_migrate(uint64_t request_id,
                                     ProgressContext &prog_ctx,
                                     Context *on_finish) {
  // 调用方持归属锁确认本端尚未取得独占锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 迁移请求按当前监听身份匹配后续进度和结果。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 迁移参数来自执行端的镜像状态，消息只需携带请求身份。
  notify_async_request(async_request_id, new MigratePayload(async_request_id),
                       prog_ctx, on_finish);
}

// 转发稀疏化操作并保留发起端选择的处理粒度。
template <typename I>
void ImageWatcher<I>::notify_sparsify(uint64_t request_id, size_t sparse_size,
                                      ProgressContext &prog_ctx,
                                      Context *on_finish) {
  // 归属锁下确认已启用独占锁且操作需交给远端。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 将稀疏化进度关联到发起端本轮操作。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 按字节发送稀疏粒度，同时登记进度回调以便收到更新后续期。
  notify_async_request(async_request_id,
                       new SparsifyPayload(async_request_id, sparse_size),
                       prog_ctx, on_finish);
}

// 通过当前监听器异步通知各端镜像头已经变化。
template <typename I>
void ImageWatcher<I>::notify_header_update(Context *on_finish) {
  ldout(m_image_ctx.cct, 10) << this << ": " << __func__ << dendl;

  // supports legacy (empty buffer) clients
  // 只发送更新提示，各端自行决定何时刷新元数据。
  send_notify(new HeaderUpdatePayload(), on_finish);
}

// 无监听实例时直接在指定对象上同步发出头部更新通知。
template <typename I>
void ImageWatcher<I>::notify_header_update(librados::IoCtx &io_ctx,
				           const std::string &oid) {
  // supports legacy (empty buffer) clients
  bufferlist bl;
  // 发出带操作类型的消息，接收端另兼容旧式空载荷。
  encode(NotifyMessage(new HeaderUpdatePayload()), bl);
  // 等待 notify2 返回，接口不向调用者传递应答内容或错误码。
  io_ctx.notify2(oid, bl, watcher::Notifier::NOTIFY_TIMEOUT, nullptr);
}

// 分配一次静默操作的身份，重发和后续解冻复用这个序号。
template <typename I>
void ImageWatcher<I>::notify_quiesce(uint64_t *request_id,
                                     ProgressContext &prog_ctx,
                                     Context *on_finish) {
  // 先向调用方写回序号，便于失败收尾时也能发出解冻通知。
  *request_id = util::reserve_async_request_id();

  ldout(m_image_ctx.cct, 10) << this << " " << __func__ << ": request_id="
                             << request_id << dendl;

  // 加入当前客户端和监听句柄，区分并发发起的静默轮次。
  AsyncRequestId async_request_id(get_client_id(), *request_id);

  // 配置限制的是总尝试次数，包含第一次广播。
  auto total_attempts = m_image_ctx.config.template get_val<uint64_t>(
    "rbd_quiesce_notification_attempts");

  // 从第一次尝试开始累计进度，所有重试共享最终回调。
  notify_quiesce(async_request_id, 1, total_attempts, prog_ctx, on_finish);
}

// 收集本轮静默应答，仅在通知超时且还有配额时重新广播。
template <typename I>
void ImageWatcher<I>::notify_quiesce(const AsyncRequestId &async_request_id,
                                     size_t attempt, size_t total_attempts,
                                     ProgressContext &prog_ctx,
                                     Context *on_finish) {
  // 尝试编号从一开始，不能超过配置上限。
  ceph_assert(attempt <= total_attempts);
  ldout(m_image_ctx.cct, 10) << this << " " << __func__ << ": async_request_id="
                             << async_request_id << " attempts @ "
                             << attempt << "/" << total_attempts << dendl;

  // 每轮单独收集应答，避免把超时轮次的部分结果带入下一轮。
  auto notify_response = new watcher::NotifyResponse();
  auto on_notify = new LambdaContext(
    // 回调接管应答容器，直至本轮返回并解析完毕。
    [notify_response=std::unique_ptr<watcher::NotifyResponse>(notify_response),
     this, async_request_id, attempt, total_attempts, &prog_ctx,
     on_finish](int r) {
      // 进度表示已尝试轮数，即使超时也计入一次。
      prog_ctx.update_progress(attempt, total_attempts);
      // 超时时不解析不完整的应答集。
      if (r == -ETIMEDOUT) {
        ldout(m_image_ctx.cct, 10) << this << " " << __func__
                                   << ": async_request_id=" << async_request_id
                                   << " timed out" << dendl;
        // 配额用完则保留超时错误交给调用者。
        if (attempt < total_attempts) {
          // 使用相同身份重发，接收端可复用正在执行或已完成的静默。
          notify_quiesce(async_request_id, attempt + 1, total_attempts,
                         prog_ctx, on_finish);
          // 最终回调已交给下一轮，本轮不得再次完成。
          return;
        }
      // 广播成功后仍需检查每个参与端报告的业务结果。
      } else if (r == 0) {
        // 依次检查所有应答，遇到第一个有效错误便停止。
        for (auto &[client_id, bl] : notify_response->acks) {
          // 空应答没有业务状态，不影响其余参与者的结果。
          if (bl.length() == 0) {
            continue;
          }
          try {
            auto iter = bl.cbegin();

            ResponseMessage response_message;
            using ceph::decode;
            // 将非空载荷解码为接收端的静默结果。
            decode(response_message, iter);

            // 允许不支持静默协议的客户端继续共存。
            if (response_message.result != -EOPNOTSUPP) {
              r = response_message.result;
            }
          } catch (const buffer::error &err) {
            // 损坏的应答按参数错误处理，不能视为静默成功。
            r = -EINVAL;
          }
          // 保留首个失败，避免后续成功应答覆盖错误。
          if (r < 0) {
            break;
          }
        }
      }
      if (r < 0) {
        lderr(m_image_ctx.cct) << this << " failed to notify quiesce: "
                               << cpp_strerror(r) << dendl;
      }
      // 最后一轮将传输或业务结果交还快照等上层流程。
      on_finish->complete(r);
    });

  bufferlist bl;
  // 每轮消息都使用同一个静默请求键。
  encode(NotifyMessage(new QuiescePayload(async_request_id)), bl);
  // 直接调用基类以收集各监听者应答，普通广播无需该容器。
  Watcher::send_notify(bl, notify_response, on_notify);
}

// 使用静默时输出的序号通知各端恢复。
template <typename I>
void ImageWatcher<I>::notify_unquiesce(uint64_t request_id, Context *on_finish) {
  ldout(m_image_ctx.cct, 10) << this << " " << __func__ << ": request_id="
                             << request_id << dendl;

  // 与当前监听身份组合，接收端按完整请求键寻找定时器。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 只等待广播返回，不汇总各客户端本地恢复的业务结果。
  send_notify(new UnquiescePayload(async_request_id), on_finish);
}

// 将元数据设置请求交给当前持锁者。
template <typename I>
void ImageWatcher<I>::notify_metadata_set(uint64_t request_id,
                                          const std::string &key,
                                          const std::string &value,
                                          Context *on_finish) {
  // 在本地归属锁内确认需要远程修改元数据。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 为本次设置操作登记可独立匹配的身份。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 显式构造有值的可选项，空字符串也必须走写入分支。
  notify_async_request(
      async_request_id,
      new MetadataUpdatePayload(async_request_id, key,
                                std::optional<std::string>{value}),
      m_no_op_prog_ctx,  on_finish);
}

// 用同一种元数据消息表示删除操作。
template <typename I>
void ImageWatcher<I>::notify_metadata_remove(uint64_t request_id,
                                             const std::string &key,
                                             Context *on_finish) {
  // 本端尚未取得独占锁时才交由持锁端移除键。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock &&
              !m_image_ctx.exclusive_lock->is_lock_owner());

  // 独立请求键使删除结果不会按元数据键名误配。
  AsyncRequestId async_request_id(get_client_id(), request_id);

  // 以缺失值表示删除，与写入空字符串严格区分。
  notify_async_request(
      async_request_id,
      new MetadataUpdatePayload(async_request_id, key, std::nullopt),
      m_no_op_prog_ctx,  on_finish);
}

// 把持锁端变化引起的取消移出当前通知处理栈。
template <typename I>
void ImageWatcher<I>::schedule_cancel_async_requests() {
  auto ctx = new LambdaContext([this](int r) {
    // 任务被合并或注销取消时无需再遍历等待表。
    if (r != -ECANCELED) {
      cancel_async_requests();
    }
  });
  // 同一镜像尚未执行的多次取消请求可以合并。
  m_task_finisher->queue(TASK_CODE_CANCEL_ASYNC_REQUESTS, ctx);
}

// 结束本端等待的普通操作，让 Operations 刷新后重新选择执行端。
template <typename I>
void ImageWatcher<I>::cancel_async_requests() {
  // 独占等待表，避免结果通知或超时任务同时取走回调。
  std::unique_lock l{m_async_request_lock};
  // 删除普通请求时使用 erase 返回的下一项继续遍历。
  for (auto iter = m_async_requests.begin(); iter != m_async_requests.end(); ) {
    // 空进度指针标识收到的静默请求，其应答留给本地静默完成或注销路径。
    if (iter->second.second == nullptr) {
      // Quiesce notify request. Skip.
      iter++;
    } else {
      // 锁内完成包装回调，撤销计时并要求上层重选执行端，远端操作仍可能继续。
      iter->second.first->complete(-ERESTART);
      // 完成后立即移除，迟到的远程结果将找不到等待者。
      iter = m_async_requests.erase(iter);
    }
  }
}

// 更新从锁公告获知的身份，实际持锁状态仍向 ExclusiveLock 查询。
template <typename I>
void ImageWatcher<I>::set_owner_client_id(const ClientId& client_id) {
  // 调用方负责把旧身份比较和本次写入放在同一把锁内。
  ceph_assert(ceph_mutex_is_locked(m_owner_client_id_lock));
  m_owner_client_id = client_id;
  ldout(m_image_ctx.cct, 10) << this << " current lock owner: "
                             << m_owner_client_id << dendl;
}

// 生成可区分同一客户端不同监听实例的身份。
template <typename I>
ClientId ImageWatcher<I>::get_client_id() {
  // 共享监听锁，避免读取句柄时与重新注册写入交错。
  std::shared_lock l{this->m_watch_lock};
  // 元数据池客户端实例号与监听句柄共同构成请求来源。
  return ClientId(m_image_ctx.md_ctx.get_instance_id(), this->m_watch_handle);
}

// 本端取得独占锁后先更新身份缓存，再对其他监听者公告。
template <typename I>
void ImageWatcher<I>::notify_acquired_lock() {
  ldout(m_image_ctx.cct, 10) << this << " notify acquired lock" << dendl;

  // 本次公告与本地缓存使用同一份监听身份。
  ClientId client_id = get_client_id();
  {
    // 在身份锁内写入，使收到本端公告时可识别为重复。
    std::lock_guard owner_client_id_locker{m_owner_client_id_lock};
    set_owner_client_id(client_id);
  }

  // 释放身份锁后发出广播，避免把锁延伸到通知路径。
  send_notify(new AcquiredLockPayload(client_id));
}

// 普通释放成功或关闭分派层后广播释放者身份，关闭路径不以释放返回码为条件。
template <typename I>
void ImageWatcher<I>::notify_released_lock() {
  ldout(m_image_ctx.cct, 10) << this << " notify released lock" << dendl;

  {
    // 与远端取得锁公告串行修改本地身份记录。
    std::lock_guard owner_client_id_locker{m_owner_client_id_lock};
    // 默认构造的身份表示当前没有已知持锁者。
    set_owner_client_id(ClientId());
  }

  // 公告只携带本端身份，不携带释放结果，其他客户端仍需实际尝试取锁。
  send_notify(new ReleasedLockPayload(get_client_id()));
}

// 仅在仍需让锁且监听有效时安排下一次请求。
template <typename I>
void ImageWatcher<I>::schedule_request_lock(bool use_timer, int timer_delay) {
  // 调用者须稳定独占锁对象，任务真正运行时还要复查。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));

  // see notify_request_lock()
  // 独占锁已禁用或本端已持锁时无需再次询问。
  if (m_image_ctx.exclusive_lock == nullptr ||
      m_image_ctx.exclusive_lock->is_lock_owner()) {
    return;
  }

  // 未注册时没有可用于标识本端的有效监听。
  if (is_registered()) {
    ldout(m_image_ctx.cct, 15) << this << " requesting exclusive lock" << dendl;

    auto ctx = new LambdaContext([this](int r) {
      // 收到释放公告取消任务后，不再发出多余请求。
      if (r != -ECANCELED) {
        notify_request_lock();
      }
    });

    // 延迟重试与立即请求共享同一个任务键。
    if (use_timer) {
      // 未指定延迟时采用默认的一秒间隔。
      if (timer_delay < 0) {
        timer_delay = RETRY_DELAY_SECONDS;
      }
      // 已有同键任务时不会再叠加第二个定时器。
      m_task_finisher->add_event_after(TASK_CODE_REQUEST_LOCK,
                                       timer_delay, ctx);
    } else {
      // 立即排队可替换尚可撤销的延迟任务。
      m_task_finisher->queue(TASK_CODE_REQUEST_LOCK, ctx);
    }
  }
}

// 请求对方按策略让锁，后续取锁由 ExclusiveLock 自行推进。
template <typename I>
void ImageWatcher<I>::notify_request_lock() {
  // 先读锁定归属再读锁定镜像，检查当前独占锁对象及其状态。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  std::shared_lock image_locker{m_image_ctx.image_lock};

  // ExclusiveLock state machine can be dynamically disabled or
  // race with task cancel
  // 排队后可能已禁用独占锁或自行取得锁，此时丢弃旧任务。
  if (m_image_ctx.exclusive_lock == nullptr ||
      m_image_ctx.exclusive_lock->is_lock_owner()) {
    return;
  }

  ldout(m_image_ctx.cct, 10) << this << " notify request lock" << dendl;

  // 携带本端身份并将强制标志置为假，响应交给让锁回调。
  notify_lock_owner(new RequestLockPayload(get_client_id(), false),
      create_context_callback<
        ImageWatcher, &ImageWatcher<I>::handle_request_lock>(this));
}

// 区分没有持锁端答复、明确拒绝及已应答但尚未释放。
template <typename I>
void ImageWatcher<I>::handle_request_lock(int r) {
  // 重新按归属锁、镜像锁的顺序读取异步等待后的状态。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  std::shared_lock image_locker{m_image_ctx.image_lock};

  // ExclusiveLock state machine cannot transition -- but can be
  // dynamically disabled
  // 等待期间独占锁可能已被移除，此时没有状态机可唤醒。
  if (m_image_ctx.exclusive_lock == nullptr) {
    return;
  }

  // 未得到有效持锁端应答时，允许等待者重新探测锁。
  if (r == -ETIMEDOUT) {
    ldout(m_image_ctx.cct, 5) << this << " timed out requesting lock: retrying"
                              << dendl;

    // treat this is a dead client -- so retest acquiring the lock
    // 零表示可以推进等待动作，并不能证明锁已经归本端。
    m_image_ctx.exclusive_lock->handle_peer_notification(0);
  // 对方明确拒绝让锁时保留只读错误。
  } else if (r == -EROFS) {
    ldout(m_image_ctx.cct, 5) << this << " peer will not release lock" << dendl;
    // 由正在等待锁的状态机消费拒绝结果。
    m_image_ctx.exclusive_lock->handle_peer_notification(r);
  // 其他错误不直接判定锁已释放。
  } else if (r < 0) {
    lderr(m_image_ctx.cct) << this << " error requesting lock: "
                           << cpp_strerror(r) << dendl;
    // 使用默认短延迟再次请求，避免立即重复广播。
    schedule_request_lock(true);
  } else {
    // lock owner acked -- but resend if we don't see them release the lock
    // 收到肯定应答后按客户端通知超时秒数等待释放公告。
    int retry_timeout = m_image_ctx.cct->_conf.template get_val<int64_t>(
      "client_notify_timeout");
    ldout(m_image_ctx.cct, 15) << this << " will retry in " << retry_timeout
                               << " seconds" << dendl;
    // 若期间未收到释放通知，再次提醒持锁者。
    schedule_request_lock(true, retry_timeout);
  }
}

// 通过镜像头广播寻找持锁者，由专用对象筛选应答。
template <typename I>
void ImageWatcher<I>::notify_lock_owner(Payload *payload, Context *on_finish) {
  // 必须提供响应消费者，且调用方仍持有镜像归属锁。
  ceph_assert(on_finish != nullptr);
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));

  bufferlist bl;
  // 临时消息接管载荷，异步阶段只保留编码后的缓冲区。
  encode(NotifyMessage(payload), bl);

  // 移交缓冲区和完成回调，多个非空应答会被判为无效。
  NotifyLockOwner *notify_lock_owner = NotifyLockOwner::create(
    m_image_ctx, this->m_notifier, std::move(bl), on_finish);
  // 即使广播超时也会检查应答，缺少非空应答返回超时，多份则返回参数错误。
  notify_lock_owner->send();
}

// 在执行端判断请求是否首次到达。
template <typename I>
bool ImageWatcher<I>::is_new_request(const AsyncRequestId &id) const {
  // 调用者在请求锁内检查，首次登记也需保持同一临界区。
  ceph_assert(ceph_mutex_is_locked(m_async_request_lock));

  // 正在执行和仍有缓存结果的请求都不能重复启动。
  return m_async_pending.count(id) == 0 && m_async_complete.count(id) == 0;
}

// 将请求移出执行集合，顺带淘汰过期结果并维护去重期限。
template <typename I>
bool ImageWatcher<I>::mark_async_request_complete(const AsyncRequestId &id,
                                                  int r) {
  // 修改执行集合和两个缓存索引期间须独占请求表。
  ceph_assert(ceph_mutex_is_locked(m_async_request_lock));

  // 记录此前是否仍在执行，重复命中缓存时这里可为假。
  bool found = m_async_pending.erase(id);

  // 本次清理和续期共用同一个时间基准。
  auto now = ceph_clock_now();

  // 从最早过期的记录开始扫描。
  auto it = m_async_complete_expiration.begin();
  // 只在标记完成时清理严格早于当前时间的项，遇到未过期项即停止。
  while (it != m_async_complete_expiration.end() && it->first < now) {
    // 按索引中的请求键移除对应返回码。
    m_async_complete.erase(it->second);
    // 删除时间索引后继续检查下一项。
    it = m_async_complete_expiration.erase(it);
  }

  // 已有结果时保留原返回码，只替换到期索引。
  if (!m_async_complete.insert({id, r}).second) {
    // 时间索引按时间优先排序，需要逐项寻找相同请求。
    for (it = m_async_complete_expiration.begin();
         it != m_async_complete_expiration.end(); it++) {
      // 找到原到期项后移除，防止旧期限提前淘汰续期结果。
      if (it->second == id) {
        m_async_complete_expiration.erase(it);
        break;
      }
    }
  }
  auto expiration_time = now;
  // 从当前时刻起再保留六百秒，实际删除依赖后续清理。
  expiration_time += 600;
  // 用请求身份区分到期时刻相同的缓存项。
  m_async_complete_expiration.insert({expiration_time, id});

  // 返回是否移除了执行记录，与操作成功与否无关。
  return found;
}

// 供超时、发送失败和完成通知竞争同一个等待回调。
template <typename I>
Context *ImageWatcher<I>::remove_async_request(const AsyncRequestId &id) {
  // 写锁将查找和删除合成一次不可分割的移交。
  std::unique_lock async_request_locker{m_async_request_lock};

  // 复用已持锁版本，返回后调用方可在锁外执行回调。
  return remove_async_request(id, m_async_request_lock);
}

// 在调用者已有的请求表临界区内摘取回调。
template <typename I>
Context *ImageWatcher<I>::remove_async_request(const AsyncRequestId &id,
                                               ceph::shared_mutex &lock) {
  // 锁参数用于检查持锁前提，本重载不会重新加锁。
  ceph_assert(ceph_mutex_is_locked(lock));

  ldout(m_image_ctx.cct, 20) << __func__ << ": " << id << dendl;

  // 用完整请求键查找，避免不同客户端的相同序号相互干扰。
  auto it = m_async_requests.find(id);
  // 只有首个命中的收尾路径能取走完成权。
  if (it != m_async_requests.end()) {
    // 在移除表项前保存回调，进度指针由原调用方管理。
    Context *on_complete = it->second.first;
    // 摘除后迟到的进度和完成消息均不能再访问该项。
    m_async_requests.erase(it);
    return on_complete;
  }
  // 空指针表示无需再次完成。
  return nullptr;
}

// 每次收到进度都从当前时刻重新计算远程等待期限。
template <typename I>
void ImageWatcher<I>::schedule_async_request_timed_out(const AsyncRequestId &id) {
  ldout(m_image_ctx.cct, 20) << "scheduling async request time out: " << id
                             << dendl;

  auto ctx = new LambdaContext([this, id](int r) {
    // 续期取消旧任务时会收到取消码，此时不能触发超时。
    if (r != -ECANCELED) {
      async_request_timed_out(id);
    }
  });

  // 同一请求始终复用一个超时任务键。
  Task task(TASK_CODE_ASYNC_REQUEST, id);
  // 先撤销旧计时，否则同键定时器会拒绝重复登记。
  m_task_finisher->cancel(task);

  // 按镜像配置的秒数等待下一次进度或最终结果。
  m_task_finisher->add_event_after(
    task, m_image_ctx.config.template get_val<uint64_t>("rbd_request_timed_out_seconds"),
    ctx);
}

// 本地等待到期只触发上层恢复，不撤销持锁端已经开始的操作。
template <typename I>
void ImageWatcher<I>::async_request_timed_out(const AsyncRequestId &id) {
  // 与正常完成争取同一表项，避免回调两次。
  Context *on_complete = remove_async_request(id);
  // 已被其他路径移除的请求直接忽略。
  if (on_complete != nullptr) {
    ldout(m_image_ctx.cct, 5) << "async request timed out: " << id << dendl;
    // 切回镜像工作队列向 Operations 报告超时。
    m_image_ctx.op_work_queue->queue(on_complete, -ETIMEDOUT);
  }
}

// 请求方先建立可接收进度和结果的等待记录，再向持锁者发送。
template <typename I>
void ImageWatcher<I>::notify_async_request(
    const AsyncRequestId &async_request_id, Payload *payload,
    ProgressContext& prog_ctx, Context *on_finish) {
  // 最终回调不能为空，远程分支仍须处于归属锁保护下。
  ceph_assert(on_finish != nullptr);
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));

  ldout(m_image_ctx.cct, 10) << this << " async request: " << async_request_id
                             << dendl;

  // 首次通知回调仅负责处理受理失败。
  Context *on_notify = new LambdaContext([this, async_request_id](int r) {
    // 非负应答仍须等独立的完成消息或本地超时。
    if (r < 0) {
      // notification failed -- don't expect updates
      // 远端可能已先发回结果，失败路径也必须先竞争等待表项。
      Context *on_complete = remove_async_request(async_request_id);
      // 只有取回回调时才向上层传播本次通知错误。
      if (on_complete != nullptr) {
        on_complete->complete(r);
      }
    }
  });

  // 把所有结束路径统一到撤销计时再交付结果的回调。
  Context *on_complete = new LambdaContext(
    [this, async_request_id, on_finish](int r) {
      // 防止已完成请求的旧定时器影响后续同键重试。
      m_task_finisher->cancel(Task(TASK_CODE_ASYNC_REQUEST, async_request_id));
      // 计时清理完毕后才允许调用方继续或重试。
      on_finish->complete(r);
    });

  {
    // 独占请求表发布完成回调及借用的进度对象。
    std::unique_lock async_request_locker{m_async_request_lock};
    // 即使不展示进度也传入非空对象，保留空值给静默请求。
    m_async_requests[async_request_id] = AsyncRequest(on_complete, &prog_ctx);
  }

  // 发送前启动超时保护，覆盖最初等待受理的时间。
  schedule_async_request_timed_out(async_request_id);
  // 在请求表锁外发出通知，允许快速返回的结果找到等待者。
  notify_lock_owner(payload, on_notify);
}

// 执行端按请求身份去重，只有首次受理才创建远程回调。
template <typename I>
int ImageWatcher<I>::prepare_async_request(const AsyncRequestId& async_request_id,
                                           bool* new_request, Context** ctx,
                                           ProgressContext** prog_ctx) {
  // 广播回到发起者且本端已能受理时，要求上层重新选择执行路径。
  if (async_request_id.client_id == get_client_id()) {
    return -ERESTART;
  } else {
    // 同一写锁覆盖去重检查和首次登记，防止并发重发启动两次。
    std::unique_lock l{m_async_request_lock};
    // 执行集合和结果缓存均未命中才能创建执行上下文。
    if (is_new_request(async_request_id)) {
      // 先占用请求键，再把执行权交给操作队列。
      m_async_pending.insert(async_request_id);
      // 调用方只有在该标志为真且返回零时才使用输出回调。
      *new_request = true;
      // 进度适配器把持锁端进度发回原请求身份。
      *prog_ctx = new RemoteProgressContext(*this, async_request_id);
      // 完成适配器接管进度对象，并在操作结束时安排结果通知。
      *ctx = new RemoteContext(*this, async_request_id, *prog_ctx);
    } else {
      // 重复请求不再创建回调，也不再次排队执行。
      *new_request = false;
      // 区分已有结果与尚在执行的重复请求。
      auto it = m_async_complete.find(async_request_id);
      // 已完成时把缓存返回码写入本次受理应答。
      if (it != m_async_complete.end()) {
        // 续期可能清理原表项，先复制操作结果。
        int r = it->second;
        // reset complete request expiration time
        // 重复命中时刷新缓存期限，不重新发送完成广播。
        mark_async_request_complete(async_request_id, r);
        return r;
      }
    }
  }
  // 首次请求和仍在执行的重复请求都返回零，由标志区分执行权。
  return 0;
}

// 为收到的静默请求管理重复应答、超时解冻和注销等待。
template <typename I>
Context *ImageWatcher<I>::prepare_quiesce_request(
    const AsyncRequestId &request, C_NotifyAck *ack_ctx) {
  // 串行检查去重记录与待应答指针，避免本地静默完成时替换错对象。
  std::unique_lock locker{m_async_request_lock};

  // 通知超时以毫秒计，取两倍并转换为秒作为自动解冻期限。
  auto timeout = 2 * watcher::Notifier::NOTIFY_TIMEOUT / 1000;

  // 重发同一轮静默时复用已有工作。
  if (!is_new_request(request)) {
    // 等待表中仍有应答说明本地静默尚未交付结果。
    auto it = m_async_requests.find(request);
    // 重发时丢弃旧通知的应答上下文，改为响应最新一轮。
    if (it != m_async_requests.end()) {
      delete it->second.first;
      // 原本地完成回调稍后会从表中取走新应答。
      it->second.first = ack_ctx;
    } else {
      // 等待表已无记录时应能从完成缓存取回静默结果。
      auto it = m_async_complete.find(request);
      ceph_assert(it != m_async_complete.end());
      // 把缓存结果排队送给本次通知，无需再次调用本地监听者。
      m_task_finisher->queue(new C_ResponseMessage(ack_ctx), it->second);
      // reset complete request expiration time
      // 延长去重期限，使后续重发仍可复用结果。
      mark_async_request_complete(request, it->second);
    }
    // 退出请求表临界区后再尝试调整解冻定时器。
    locker.unlock();

    // 只延长已有定时器，尚未完成静默时定时器可能还未建立。
    m_task_finisher->reschedule_event_after(Task(TASK_CODE_QUIESCE, request),
                                            timeout);
    // 重复请求的应答已接管，调用方不能再启动静默或立即应答。
    return nullptr;
  }

  // 首次请求先登记为执行中，阻止并发广播重复静默。
  m_async_pending.insert(request);
  // 以空进度指针标识应答，普通远程请求取消时会跳过它。
  m_async_requests[request] = AsyncRequest(ack_ctx, nullptr);
  // 在途计数贯穿本地静默和后续解冻，注销需等到恢复结束。
  m_async_op_tracker.start_op();

  // 返回给 ImageState 的回调在本地静默结束时取得业务结果。
  return new LambdaContext(
    [this, request, timeout](int r) {
      // 定时器自然到期和显式取消都进入同一解冻回调。
      auto unquiesce_ctx = new LambdaContext(
        [this, request](int r) {
          // 只有正常到期才记录超时，取消同样继续执行恢复。
          if (r == 0) {
            ldout(m_image_ctx.cct, 10) << this << " quiesce request "
                                       << request << " timed out" << dendl;
          }

          // 等本地恢复通知完成后才释放最初的在途计数。
          auto on_finish = new LambdaContext(
            [this](int r) {
              m_async_op_tracker.finish_op();
            });

          // 即使定时器因主动解冻或关闭而取消，也通知本地恢复。
          m_image_ctx.state->notify_unquiesce(on_finish);
        });

      // 在应答前安排兜底恢复，避免对端收不到结果后长期保持静默。
      m_task_finisher->add_event_after(Task(TASK_CODE_QUIESCE, request),
                                       timeout, unquiesce_ctx);

      // 锁内同时缓存结果和取走最新应答，重发者只会看到完整状态。
      std::unique_lock async_request_locker{m_async_request_lock};
      // 将本次静默结果提供给后续重复通知。
      mark_async_request_complete(request, r);
      // 取出的可能是超时重发时替换的新应答。
      auto ctx = remove_async_request(request, m_async_request_lock);
      // 释放请求锁后再执行外部应答或取消回调。
      async_request_locker.unlock();
      // 应答仍在时，把本地静默结果编码给发起端。
      if (ctx != nullptr) {
        ctx = new C_ResponseMessage(static_cast<C_NotifyAck *>(ctx));
        // 发送当前轮次的结果，定时器继续等待显式解冻。
        ctx->complete(r);
      } else {
        // 注销已移除应答，立即取消定时器触发本地恢复。
        m_task_finisher->cancel(Task(TASK_CODE_QUIESCE, request));
      }
    });
}

// 仅为已完成静默的请求尝试提前触发解冻。
template <typename I>
void ImageWatcher<I>::prepare_unquiesce_request(const AsyncRequestId &request) {
  {
    // 在请求表写锁内检查完成记录并续期。
    std::unique_lock async_request_locker{m_async_request_lock};
    auto it = m_async_complete.find(request);
    // 未知或仍在静默的请求不在此处建立新定时器。
    if (it == m_async_complete.end()) {
      ldout(m_image_ctx.cct, 20) << this << " " << request
                                 << ": not found in complete" << dendl;
      return;
    }
    // reset complete request expiration time
    // 继续保留结果，避免迟到的同轮静默通知重复执行。
    mark_async_request_complete(request, it->second);
  }

  // 释放请求锁后取消定时器，取消回调会发起本地解冻。
  bool canceled = m_task_finisher->cancel(Task(TASK_CODE_QUIESCE, request));
  // 定时器已触发或已取消时无需再次解冻。
  if (!canceled) {
    ldout(m_image_ctx.cct, 20) << this << " " << request
                               << ": timer task not found" << dendl;
  }
}

// 注销时清理仍在等待本地静默完成的通知。
template <typename I>
void ImageWatcher<I>::cancel_quiesce_requests() {
  // 写锁排除重复请求替换应答以及静默完成同时取走应答。
  std::unique_lock l{m_async_request_lock};
  // 逐项查找静默记录，保留其他类型的等待者。
  for (auto it = m_async_requests.begin(); it != m_async_requests.end(); ) {
    // 只有静默请求将进度指针置空。
    if (it->second.second == nullptr) {
      // Quiesce notify request.
      // 先结束执行中记录，本地静默回调仍负责后续解冻和销账。
      mark_async_request_complete(it->first, 0);
      // 直接销毁待应答对象，不向已注销的监听发送结果。
      delete it->second.first;
      // 删除后继续检查下一项，迟到回调将发现应答已被取走。
      it = m_async_requests.erase(it);
    } else {
      // 普通请求由独立的批量取消路径处理。
      it++;
    }
  }
}

// 统一决定谁能执行远程操作，以及本次广播应立即应答还是等待业务完成。
template <typename I>
bool ImageWatcher<I>::handle_operation_request(
    const AsyncRequestId& async_request_id,
    exclusive_lock::OperationRequestType request_type, Operation operation,
    std::function<void(ProgressContext &prog_ctx, Context*)> execute,
    C_NotifyAck *ack_ctx) {
  // 持归属读锁检查独占锁指针并提交操作，异步开始时仍须复查锁状态。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};

  // 未启用独占锁的监听者不代为执行，只返回空应答。
  if (m_image_ctx.exclusive_lock != nullptr) {
    int r = 0;
    // 由独占锁状态和阻塞策略共同判断该类操作能否进入队列。
    if (m_image_ctx.exclusive_lock->accept_request(request_type, &r)) {
      bool new_request;
      Context *ctx;
      ProgressContext *prog_ctx;
      bool complete;
      // 非默认请求身份支持独立的进度和完成通知。
      if (async_request_id) {
        // 区分首次请求、重复请求和本端发出的请求，避免重复执行。
        r = prepare_async_request(async_request_id, &new_request, &ctx,
                                  &prog_ctx);
        // 将受理状态或缓存结果放入本次应答，实际完成另行通知。
        encode(ResponseMessage(r), ack_ctx->out);
        // 分发层可以立即发送应答，无需等操作排到队首。
        complete = true;
      } else {
        // 缺少异步身份时按一次独立操作处理，无法按请求键去重。
        new_request = true;
        // 将原通知应答交给最终回调，直接在应答中返回操作结果。
        ctx = new C_ResponseMessage(ack_ctx);
        // 没有请求身份可用于进度广播，提供空操作进度对象。
        prog_ctx = &m_no_op_prog_ctx;
        // 告知分发层暂不应答，避免提前消费同一个应答上下文。
        complete = false;
      }
      // 只有首次成功受理的请求可占用操作队列。
      if (r == 0 && new_request) {
        // 内层回调负责让出同类操作的执行位置。
        ctx = new LambdaContext(
          [this, operation, ctx](int r) {
            // 先唤醒同类队列的下一项，必要时把重试错误沿队列传递。
            m_image_ctx.operations->finish_op(operation, r);
            // 再按请求协议发送独立完成通知或填充原应答。
            ctx->complete(r);
          });
        // 外层回调在 Operations 允许当前操作启动时执行。
        ctx = new LambdaContext(
          [this, execute, prog_ctx, ctx](int r) {
            // 排队期间失锁等错误也需走内层收尾，不能直接遗弃队列位置。
            if (r < 0) {
              ctx->complete(r);
              return;
            }
            // 回调重新取得归属读锁，满足各 execute 方法的调用前提。
            std::shared_lock l{m_image_ctx.owner_lock};
            // 传入本轮进度适配器和必须最终完成的回调。
            execute(*prog_ctx, ctx);
          });
        // 按操作种类串行排队，启动前由 Operations 复核独占锁。
        m_image_ctx.operations->start_op(operation, ctx);
      }
      // 返回的是应答归属，业务状态另经消息传递。
      return complete;
    // 策略明确拒绝时返回错误，否则未持锁的监听者保持空应答。
    } else if (r < 0) {
      encode(ResponseMessage(r), ack_ctx->out);
    }
  }
  // 未接管操作的路径由分发层完成应答。
  return true;
}

// 镜像头变化后通知本地状态机，并在需要时延迟网络应答。
template <typename I>
bool ImageWatcher<I>::handle_payload(const HeaderUpdatePayload &payload,
			             C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " image header updated" << dendl;

  // 推进刷新序号，后续访问可据此发现本地元数据过期。
  m_image_ctx.state->handle_update_notification();
  m_image_ctx.perfcounter->inc(l_librbd_notify);
  // 重连产生的本地更新没有对应的网络应答。
  if (ack_ctx != nullptr) {
    // 等本地更新监听者排空再应答，这一步不保证镜像已重新读取。
    m_image_ctx.state->flush_update_watchers(new C_ResponseMessage(ack_ctx));
    // 应答已移交给排空回调，分发层不能重复完成。
    return false;
  }
  return true;
}

// 从取得锁公告识别持锁者是否变化，决定是否重启远程等待。
template <typename I>
bool ImageWatcher<I>::handle_payload(const AcquiredLockPayload &payload,
                                     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " image exclusively locked announcement"
                             << dendl;

  // 缺少有效身份时无法排除归属变化，默认允许取消旧请求。
  bool cancel_async_requests = true;
  // 有效身份才可用于更新缓存和识别重复公告。
  if (payload.client_id.is_valid()) {
    // 同一把互斥锁覆盖旧身份比较和新身份写入。
    std::lock_guard owner_client_id_locker{m_owner_client_id_lock};
    // 同一持锁者重复声明时仍可继续等待原操作。
    if (payload.client_id == m_owner_client_id) {
      cancel_async_requests = false;
    }
    // 发布最新身份后释放身份锁，再访问独占锁状态机。
    set_owner_client_id(payload.client_id);
  }

  // 归属读锁防止处理公告期间独占锁对象被替换。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  // 仅启用独占锁时才有可能存在等待取锁的动作。
  if (m_image_ctx.exclusive_lock != nullptr) {
    // potentially wake up the exclusive lock state machine now that
    // a lock owner has advertised itself
    // 状态机只在等待锁时消费这次提示。
    m_image_ctx.exclusive_lock->handle_peer_notification(0);
  }
  // 归属可能改变且本端未持锁时，原远程等待者需要重选执行端。
  if (cancel_async_requests &&
      (m_image_ctx.exclusive_lock == nullptr ||
       !m_image_ctx.exclusive_lock->is_lock_owner())) {
    // 异步取消以免在当前归属锁内完成所有等待回调。
    schedule_cancel_async_requests();
  }
  return true;
}

// 释放公告同时影响旧操作的等待和新取锁动作，两者判据不同。
template <typename I>
bool ImageWatcher<I>::handle_payload(const ReleasedLockPayload &payload,
                                     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " exclusive lock released" << dendl;

  // 旧协议缺少有效释放者身份时，按可能发生交接处理。
  bool cancel_async_requests = true;
  // 能识别释放者时才检查公告是否已经过时。
  if (payload.client_id.is_valid()) {
    // 在身份锁内比较并按需清空，避免覆盖并发到达的新持锁者。
    std::lock_guard l{m_owner_client_id_lock};
    // 释放者与缓存不符时保留缓存，也保留当前远程请求。
    if (payload.client_id != m_owner_client_id) {
      ldout(m_image_ctx.cct, 10) << this << " unexpected owner: "
                                 << payload.client_id << " != "
                                 << m_owner_client_id << dendl;
      cancel_async_requests = false;
    } else {
      // 释放者匹配才将持锁身份重置为未知。
      set_owner_client_id(ClientId());
    }
  }

  // 放开身份锁后，在归属读锁下检查本地是否已持锁。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  // 仅在释放可能影响当前等待且本端未持锁时取消普通请求。
  if (cancel_async_requests &&
      (m_image_ctx.exclusive_lock == nullptr ||
       !m_image_ctx.exclusive_lock->is_lock_owner())) {
    // 让等待者经 Operations 重新检查镜像和锁归属。
    schedule_cancel_async_requests();
  }

  // alert the exclusive lock state machine that the lock is available
  // 即使释放者身份不符，未持锁的状态机仍可重新探测。
  if (m_image_ctx.exclusive_lock != nullptr &&
      !m_image_ctx.exclusive_lock->is_lock_owner()) {
    // 先撤销排队的让锁请求，避免继续催促已经释放的对端。
    m_task_finisher->cancel(TASK_CODE_REQUEST_LOCK);
    // 提示等待者推进取锁，最终归属仍由取锁结果决定。
    m_image_ctx.exclusive_lock->handle_peer_notification(0);
  }
  return true;
}

// 收到让锁广播时，仅由本地持锁者按当前策略给出业务回应。
template <typename I>
bool ImageWatcher<I>::handle_payload(const RequestLockPayload &payload,
                                     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " exclusive lock requested" << dendl;
  // 忽略本端广播回环，避免要求自己释放锁。
  if (payload.client_id == get_client_id()) {
    return true;
  }

  // 归属读锁覆盖持锁判断和策略调用。
  std::shared_lock l{m_image_ctx.owner_lock};
  // 未持锁的监听者只回空应答，避免被识别为另一个持锁端。
  if (m_image_ctx.exclusive_lock != nullptr &&
      m_image_ctx.exclusive_lock->is_lock_owner()) {
    int r = 0;
    // 让锁使用一般请求的准入条件，阻塞期间可能得到拒绝码。
    bool accept_request = m_image_ctx.exclusive_lock->accept_request(
      exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL, &r);

    // 只有准入通过才询问策略是否安排释放。
    if (accept_request) {
      ceph_assert(r == 0);
      // 在身份锁下排除本端已清除持锁公告身份的窗口。
      std::lock_guard owner_client_id_locker{m_owner_client_id_lock};
      // 已无有效身份时不再代表持锁者返回业务消息。
      if (!m_owner_client_id.is_valid()) {
        return true;
      }

      // potentially queue release of exclusive lock
      // 强制标志交给策略解释，返回零也不意味着释放已完成。
      r = m_image_ctx.get_exclusive_lock_policy()->lock_requested(
        payload.force);
    }
    ldout(m_image_ctx.cct, 10) << this << " responding with r=" << r << dendl;
    // 只将准入或策略的返回码写入本次应答。
    encode(ResponseMessage(r), ack_ctx->out);
  }
  return true;
}

// 进度消息既向调用方报告完成量，也延长等待结果的期限。
template <typename I>
bool ImageWatcher<I>::handle_payload(const AsyncProgressPayload &payload,
                                     C_NotifyAck *ack_ctx) {
  // 持共享锁使用借用的进度对象，阻止并发收尾删除等待项。
  std::shared_lock l{m_async_request_lock};
  // 完整请求身份确保广播只交给匹配的发起端。
  std::map<AsyncRequestId, AsyncRequest>::iterator req_it =
    m_async_requests.find(payload.async_request_id);
  // 无关请求或已完成请求的迟到进度不会重新建立计时器。
  if (req_it != m_async_requests.end()) {
    ldout(m_image_ctx.cct, 20) << this << " request progress: "
			       << payload.async_request_id << " @ "
			       << payload.offset << "/" << payload.total
			       << dendl;
    // 先续期再回调，避免把持续报告进度的操作当成停滞。
    schedule_async_request_timed_out(payload.async_request_id);
    // 进度单位由具体业务决定，回调返回值不影响此次应答。
    req_it->second.second->update_progress(payload.offset, payload.total);
  }
  return true;
}

// 收到独立完成广播后向仍在等待的发起方交付业务结果。
template <typename I>
bool ImageWatcher<I>::handle_payload(const AsyncCompletePayload &payload,
                                     C_NotifyAck *ack_ctx) {
  // 与超时和取消路径竞争唯一的完成回调。
  Context *on_complete = remove_async_request(payload.async_request_id);
  // 若请求已经结束，重复广播只需正常应答。
  if (on_complete != nullptr) {
    ldout(m_image_ctx.cct, 10) << this << " request finished: "
                               << payload.async_request_id << "="
			       << payload.result << dendl;
    // 在等待表锁外传递远程结果，包装回调会撤销计时。
    on_complete->complete(payload.result);
  }
  return true;
}

// 将展平请求交给持锁端检查克隆关系并执行。
template <typename I>
bool ImageWatcher<I>::handle_payload(const FlattenPayload &payload,
				     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote flatten request: "
                             << payload.async_request_id << dendl;

  // 使用一般准入规则，具体父镜像检查由 execute_flatten 完成。
  return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      // 两个占位参数分别接收进度对象和操作结束回调。
      OPERATION_FLATTEN, std::bind(&Operations<I>::execute_flatten,
                                   m_image_ctx.operations,
                                   std::placeholders::_1,
                                   std::placeholders::_2),
      ack_ctx);
}

// 收到容量变更后保留请求方的缩小限制。
template <typename I>
bool ImageWatcher<I>::handle_payload(const ResizePayload &payload,
				     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote resize request: "
                             << payload.async_request_id << " "
                             << payload.size << " "
                             << payload.allow_shrink << dendl;

  // 经统一准入和去重后进入容量调整队列。
  return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      // 绑定目标字节数和许可标志，末尾的零表示未传入已有日志操作编号。
      OPERATION_RESIZE, std::bind(&Operations<I>::execute_resize,
                                  m_image_ctx.operations, payload.size,
                                  payload.allow_shrink, std::placeholders::_1,
                                  std::placeholders::_2, 0), ack_ctx);
}

// 按快照命名空间选择持锁端的创建准入规则。
template <typename I>
bool ImageWatcher<I>::handle_payload(const SnapCreatePayload &payload,
			             C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote snap_create request: "
                             << payload.async_request_id << " "
                             << payload.snap_namespace << " "
                             << payload.snap_name << " "
                             << payload.flags << dendl;

  // 普通快照和非孤立镜像快照默认按一般请求处理。
  auto request_type = exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL;

  // rbd-mirror needs to accept forced promotion orphan snap create requests
  // 先检查变体类型，只有镜像快照命名空间才提供孤立状态。
  auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
    &payload.snap_namespace);
  // 仅孤立镜像快照申请强制提升专用准入，是否接受仍由锁策略决定。
  if (mirror_ns != nullptr && mirror_ns->is_orphan()) {
    request_type = exclusive_lock::OPERATION_REQUEST_TYPE_FORCE_PROMOTION;
  }

  // 使用选定的准入类型，但与普通创建共享快照创建队列。
  return handle_operation_request(
      payload.async_request_id, request_type,
      // 执行端复查同名快照，创建请求写入镜像头后才按条件保存对象映射。
      OPERATION_SNAP_CREATE, std::bind(&Operations<I>::execute_snap_create,
                                       m_image_ctx.operations,
                                       payload.snap_namespace,
                                       payload.snap_name, std::placeholders::_2,
                                       // 日志操作编号置零，保留控制静默和对象映射的创建标志及进度对象。
                                       0, payload.flags, std::placeholders::_1),
      ack_ctx);
}

// 将快照编号和新名称交给持锁者执行改名。
template <typename I>
bool ImageWatcher<I>::handle_payload(const SnapRenamePayload &payload,
			             C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote snap_rename request: "
                             << payload.async_request_id << " "
                             << payload.snap_id << " to "
                             << payload.snap_name << dendl;

  // 通过一般请求准入后按快照改名类型排队。
  return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      // 绑定源编号以免依赖旧名称，第二个占位参数接收完成回调。
      OPERATION_SNAP_RENAME, std::bind(&Operations<I>::execute_snap_rename,
                                       m_image_ctx.operations, payload.snap_id,
                                       payload.snap_name,
                                       std::placeholders::_2), ack_ctx);
}

// 区分快照回收站清理与普通快照删除的准入条件。
template <typename I>
bool ImageWatcher<I>::handle_payload(const SnapRemovePayload &payload,
			             C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote snap_remove request: "
                             << payload.snap_name << dendl;

  // 一般命名空间使用默认策略。
  auto request_type = exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL;
  // 依据命名空间类型识别回收站快照，无需解析名称。
  if (cls::rbd::get_snap_namespace_type(payload.snap_namespace) ==
      cls::rbd::SNAPSHOT_NAMESPACE_TYPE_TRASH) {
    // 特殊请求类型允许锁策略单独决定是否放行清理。
    request_type = exclusive_lock::OPERATION_REQUEST_TYPE_TRASH_SNAP_REMOVE;
  }

  // 两种准入路径最终共用删除操作的串行队列。
  return handle_operation_request(
      payload.async_request_id, request_type, OPERATION_SNAP_REMOVE,
      // 将命名空间和名称交给执行端解析当前快照。
      std::bind(&Operations<I>::execute_snap_remove, m_image_ctx.operations,
                payload.snap_namespace, payload.snap_name,
                std::placeholders::_2), ack_ctx);
}

// 按发起端指定的命名空间保护快照。
template <typename I>
bool ImageWatcher<I>::handle_payload(const SnapProtectPayload& payload,
                                     C_NotifyAck *ack_ctx) {
    ldout(m_image_ctx.cct, 10) << this << " remote snap_protect request: "
                               << payload.async_request_id << " "
                               << payload.snap_name << dendl;

    // 保护操作使用一般准入规则并独立排队。
    return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      // 绑定目标快照，由执行端检查状态并调用完成回调。
      OPERATION_SNAP_PROTECT, std::bind(&Operations<I>::execute_snap_protect,
                                        m_image_ctx.operations,
                                        payload.snap_namespace,
                                        payload.snap_name,
                                        std::placeholders::_2), ack_ctx);
}

// 将解除保护请求送到持锁端验证快照依赖。
template <typename I>
bool ImageWatcher<I>::handle_payload(const SnapUnprotectPayload& payload,
                                     C_NotifyAck *ack_ctx) {
    ldout(m_image_ctx.cct, 10) << this << " remote snap_unprotect request: "
                               << payload.async_request_id << " "
                               << payload.snap_name << dendl;

    // 解除保护有独立操作类型，不能按保护操作分派。
    return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      // 保留命名空间和快照名，实际依赖检查在下游执行。
      OPERATION_SNAP_UNPROTECT, std::bind(&Operations<I>::execute_snap_unprotect,
                                          m_image_ctx.operations,
                                          payload.snap_namespace,
                                          payload.snap_name,
                                          std::placeholders::_2), ack_ctx);
}

// 转交对象映射重建请求，监听器自身不改动映射内容。
template <typename I>
bool ImageWatcher<I>::handle_payload(const RebuildObjectMapPayload& payload,
                                     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote rebuild object map request: "
                             << payload.async_request_id << dendl;

  // 通过一般准入条件后进入重建队列。
  return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      OPERATION_REBUILD_OBJECT_MAP,
      // execute_rebuild_object_map 检查特性位，再把进度对象交给重建请求。
      std::bind(&Operations<I>::execute_rebuild_object_map,
                m_image_ctx.operations, std::placeholders::_1,
                std::placeholders::_2), ack_ctx);
}

// 把镜像改名与快照改名分派到不同操作类型。
template <typename I>
bool ImageWatcher<I>::handle_payload(const RenamePayload& payload,
                                     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote rename request: "
                             << payload.async_request_id << " "
                             << payload.image_name << dendl;

  // 使用镜像改名队列串行处理同类请求。
  return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      // 保存目标镜像名，异步执行无需继续持有原载荷。
      OPERATION_RENAME, std::bind(&Operations<I>::execute_rename,
                                  m_image_ctx.operations, payload.image_name,
                                  std::placeholders::_2), ack_ctx);
}

// 将特性变更的位掩码和启停方向一起交给持锁端。
template <typename I>
bool ImageWatcher<I>::handle_payload(const UpdateFeaturesPayload& payload,
                                     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote update_features request: "
                             << payload.async_request_id << " "
                             << payload.features << " "
                             << (payload.enabled ? "enabled" : "disabled")
                             << dendl;

  // 按特性更新类型排队，避免同类操作同时启动。
  return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      OPERATION_UPDATE_FEATURES,
      // 使用原始开关值和完成回调，不传入已有日志操作编号。
      std::bind(&Operations<I>::execute_update_features, m_image_ctx.operations,
                payload.features, payload.enabled, std::placeholders::_2, 0),
      ack_ctx);
}

// 请求持锁端继续镜像迁移。
template <typename I>
bool ImageWatcher<I>::handle_payload(const MigratePayload &payload,
				     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote migrate request: "
                             << payload.async_request_id << dendl;

  // 将迁移登记为可报告进度的远程操作。
  return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      // 执行参数由本地镜像状态提供，分派时只补入进度和完成回调。
      OPERATION_MIGRATE, std::bind(&Operations<I>::execute_migrate,
                                   m_image_ctx.operations,
                                   std::placeholders::_1,
                                   std::placeholders::_2), ack_ctx);
}

// 接收远端指定的稀疏化粒度并转入持锁端执行。
template <typename I>
bool ImageWatcher<I>::handle_payload(const SparsifyPayload &payload,
				     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " remote sparsify request: "
                             << payload.async_request_id << dendl;

  // 按稀疏化类型排队，进度仍关联原请求身份。
  return handle_operation_request(
      payload.async_request_id, exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
      // 按值保存粒度，待轮到本操作时再传入进度和完成回调。
      OPERATION_SPARSIFY, std::bind(&Operations<I>::execute_sparsify,
                                    m_image_ctx.operations,
                                    payload.sparse_size, std::placeholders::_1,
                                    std::placeholders::_2), ack_ctx);
}

// 设置和删除元数据共享消息及操作队列，按可选值分流。
template <typename I>
bool ImageWatcher<I>::handle_payload(const MetadataUpdatePayload &payload,
                                     C_NotifyAck *ack_ctx) {
  // 有值即执行设置，空字符串也满足这个条件。
  if (payload.value) {
    ldout(m_image_ctx.cct, 10) << this << " remote metadata_set request: "
                               << payload.async_request_id << " "
                               << "key=" << payload.key << ", value="
                               << *payload.value << dendl;

    // 使用统一元数据更新类型，与删除操作按同类任务排队。
    return handle_operation_request(
        payload.async_request_id,
        exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
        OPERATION_METADATA_UPDATE,
        // 解引用后按值绑定键和值，异步执行不再访问消息对象。
        std::bind(&Operations<I>::execute_metadata_set,
                  m_image_ctx.operations, payload.key, *payload.value,
                  std::placeholders::_2),
        ack_ctx);
  } else {
    ldout(m_image_ctx.cct, 10) << this << " remote metadata_remove request: "
                               << payload.async_request_id << " "
                               << "key=" << payload.key << dendl;

    // 无值时进入同一个队列，避免与设置操作并发启动。
    return handle_operation_request(
        payload.async_request_id,
        exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
        OPERATION_METADATA_UPDATE,
        // 删除只传键和完成回调，不构造替代值。
        std::bind(&Operations<I>::execute_metadata_remove,
                  m_image_ctx.operations, payload.key, std::placeholders::_2),
        ack_ctx);
  }
}

// 收到静默广播时将应答责任交给去重和本地静默流程。
template <typename I>
bool ImageWatcher<I>::handle_payload(const QuiescePayload &payload,
				     C_NotifyAck *ack_ctx) {
  // 先登记应答再通知本地监听者，允许后续重发替换应答。
  auto on_finish = prepare_quiesce_request(payload.async_request_id, ack_ctx);
  // 重复请求已复用在途工作或缓存结果，分发层不能再应答。
  if (on_finish == nullptr) {
    ldout(m_image_ctx.cct, 10) << this << " duplicate quiesce request: "
                               << payload.async_request_id << dendl;
    return false;
  }

  ldout(m_image_ctx.cct, 10) << this << " quiesce request: "
                             << payload.async_request_id << dendl;
  // 仅首次请求会通知本地静默监听者。
  m_image_ctx.state->notify_quiesce(on_finish);
  // 本地回调负责安排兜底解冻并交付静默结果。
  return false;
}

// 收到解除静默广播时按原请求键触发恢复。
template <typename I>
bool ImageWatcher<I>::handle_payload(const UnquiescePayload &payload,
				     C_NotifyAck *ack_ctx) {
  ldout(m_image_ctx.cct, 10) << this << " unquiesce request: "
                             << payload.async_request_id << dendl;

  // 取消对应定时器，由取消回调启动本地解冻。
  prepare_unquiesce_request(payload.async_request_id);
  // 可以立即应答广播，本地恢复结束由在途计数单独跟踪。
  return true;
}

// 未知操作只由能代表持锁者的客户端报告协议不支持。
template <typename I>
bool ImageWatcher<I>::handle_payload(const UnknownPayload &payload,
			             C_NotifyAck *ack_ctx) {
  // 在归属读锁下检查独占锁是否存在以及是否能响应。
  std::shared_lock l{m_image_ctx.owner_lock};
  if (m_image_ctx.exclusive_lock != nullptr) {
    int r;
    // 能接受请求或明确返回阻塞错误时才填充非空应答。
    if (m_image_ctx.exclusive_lock->accept_request(
          exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL, &r) || r < 0) {
      // 返回不支持使远端 Operations 可以改为尝试取锁后本地执行。
      encode(ResponseMessage(-EOPNOTSUPP), ack_ctx->out);
    }
  }
  return true;
}

// 按解码得到的操作码选择具体载荷处理器，并统一处理立即应答。
template <typename I>
void ImageWatcher<I>::process_payload(uint64_t notify_id, uint64_t handle,
                                      Payload *payload) {
  // 用原通知编号和监听句柄创建一次性应答上下文。
  auto ctx = new Watcher::C_NotifyAck(this, notify_id, handle);
  // 真表示由当前分发层应答，假表示处理器已接手应答。
  bool complete;

  // 操作码与解码时创建的载荷类型对应，转换后调用相应重载。
  switch (payload->get_notify_op()) {
  // 取得锁公告可能使旧持锁端上的等待失效。
  case NOTIFY_OP_ACQUIRED_LOCK:
    complete = handle_payload(*(static_cast<AcquiredLockPayload *>(payload)),
                              ctx);
    break;
  // 释放公告允许等待取锁的客户端重新探测。
  case NOTIFY_OP_RELEASED_LOCK:
    complete = handle_payload(*(static_cast<ReleasedLockPayload *>(payload)),
                              ctx);
    break;
  // 让锁请求需要本地持锁策略参与决策。
  case NOTIFY_OP_REQUEST_LOCK:
    complete = handle_payload(*(static_cast<RequestLockPayload *>(payload)),
                              ctx);
    break;
  // 头部更新可将应答延迟到本地更新监听者排空。
  case NOTIFY_OP_HEADER_UPDATE:
    complete = handle_payload(*(static_cast<HeaderUpdatePayload *>(payload)),
                              ctx);
    break;
  // 进度通知仅为仍有等待记录的请求续期。
  case NOTIFY_OP_ASYNC_PROGRESS:
    complete = handle_payload(*(static_cast<AsyncProgressPayload *>(payload)),
                              ctx);
    break;
  // 完成通知携带独立于原受理应答的业务结果。
  case NOTIFY_OP_ASYNC_COMPLETE:
    complete = handle_payload(*(static_cast<AsyncCompletePayload *>(payload)),
                              ctx);
    break;
  // 展平克隆由持锁端处理父镜像依赖。
  case NOTIFY_OP_FLATTEN:
    complete = handle_payload(*(static_cast<FlattenPayload *>(payload)), ctx);
    break;
  // 容量调整同时传递目标大小和缩小许可。
  case NOTIFY_OP_RESIZE:
    complete = handle_payload(*(static_cast<ResizePayload *>(payload)), ctx);
    break;
  // 快照创建需先按命名空间选择准入类型。
  case NOTIFY_OP_SNAP_CREATE:
    complete = handle_payload(*(static_cast<SnapCreatePayload *>(payload)),
                              ctx);
    break;
  // 快照删除可能走回收站清理规则。
  case NOTIFY_OP_SNAP_REMOVE:
    complete = handle_payload(*(static_cast<SnapRemovePayload *>(payload)),
                              ctx);
    break;
  // 快照改名按源编号定位。
  case NOTIFY_OP_SNAP_RENAME:
    complete = handle_payload(*(static_cast<SnapRenamePayload *>(payload)),
                              ctx);
    break;
  // 保护和解除保护分别进入不同操作队列。
  case NOTIFY_OP_SNAP_PROTECT:
    complete = handle_payload(*(static_cast<SnapProtectPayload *>(payload)),
                              ctx);
    break;
  // 解除保护需交由相应执行路径检查依赖。
  case NOTIFY_OP_SNAP_UNPROTECT:
    complete = handle_payload(*(static_cast<SnapUnprotectPayload *>(payload)),
                              ctx);
    break;
  // 重建请求通过进度通道向发起者报告处理量。
  case NOTIFY_OP_REBUILD_OBJECT_MAP:
    complete = handle_payload(*(static_cast<RebuildObjectMapPayload *>(payload)),
                              ctx);
    break;
  // 镜像改名使用镜像级目标名称。
  case NOTIFY_OP_RENAME:
    complete = handle_payload(*(static_cast<RenamePayload *>(payload)), ctx);
    break;
  // 特性更新按掩码统一启用或禁用。
  case NOTIFY_OP_UPDATE_FEATURES:
    complete = handle_payload(*(static_cast<UpdateFeaturesPayload *>(payload)),
                              ctx);
    break;
  // 迁移请求由当前镜像上下文提供迁移状态。
  case NOTIFY_OP_MIGRATE:
    complete = handle_payload(*(static_cast<MigratePayload *>(payload)), ctx);
    break;
  // 稀疏化使用发起者指定的粒度。
  case NOTIFY_OP_SPARSIFY:
    complete = handle_payload(*(static_cast<SparsifyPayload *>(payload)), ctx);
    break;
  // 静默应答需等待本地结果或复用去重记录。
  case NOTIFY_OP_QUIESCE:
    complete = handle_payload(*(static_cast<QuiescePayload *>(payload)), ctx);
    break;
  // 解除静默只需按请求身份触发恢复。
  case NOTIFY_OP_UNQUIESCE:
    complete = handle_payload(*(static_cast<UnquiescePayload *>(payload)), ctx);
    break;
  // 元数据更新载荷同时承载设置和删除。
  case NOTIFY_OP_METADATA_UPDATE:
    complete = handle_payload(*(static_cast<MetadataUpdatePayload *>(payload)), ctx);
    break;
  default:
    // 默认分支只接受解码器标记的未知操作。
    ceph_assert(payload->get_notify_op() == static_cast<NotifyOp>(-1));
    // 仍交给持锁准入逻辑决定是否报告不支持。
    complete = handle_payload(*(static_cast<UnknownPayload *>(payload)), ctx);
  }

  // 仅在处理器未接管应答时完成上下文。
  if (complete) {
    // 外层零值触发应答发送，实际业务错误可已写入应答体。
    ctx->complete(0);
  }
}

// 从监听入口解码消息，并决定是否需要先刷新再处理。
template <typename I>
void ImageWatcher<I>::handle_notify(uint64_t notify_id, uint64_t handle,
			            uint64_t notifier_id, bufferlist &bl) {
  NotifyMessage notify_message;
  // 只有空消息沿用旧协议的头部更新语义。
  if (bl.length() == 0) {
    // legacy notification for header updates
    notify_message = NotifyMessage(new HeaderUpdatePayload());
  } else {
    try {
      auto iter = bl.cbegin();
      // 非空消息按协议还原具体载荷和操作类型。
      decode(notify_message, iter);
    } catch (const buffer::error &err) {
      lderr(m_image_ctx.cct) << this << " error decoding image notification: "
			     << err.what() << dendl;
      // 解码出错直接返回，不创建应答也不把损坏消息当作头更新。
      return;
    }
  }

  // if an image refresh is required, refresh before processing the request
  // 只有载荷要求检查刷新且本地状态已过期时才推迟分派。
  if (notify_message.check_for_refresh() &&
      m_image_ctx.state->is_refresh_required()) {

    // 先提交异步刷新，完成回调会复查通知是否被阻塞。
    m_image_ctx.state->refresh(
      new C_ProcessPayload(this, notify_id, handle,
                           // 将载荷所有权移入回调，保证离开当前栈后仍可读取。
                           std::move(notify_message.payload)));
  } else {
    // 无需等待刷新时直接借用消息中的载荷完成分发。
    process_payload(notify_id, handle, notify_message.payload.get());
  }
}

// 监听失效可能漏掉锁交接公告，先丢弃缓存身份。
template <typename I>
void ImageWatcher<I>::handle_error(uint64_t handle, int err) {
  lderr(m_image_ctx.cct) << this << " image watch failed: " << handle << ", "
                         << cpp_strerror(err) << dendl;

  {
    // 与取得和释放公告串行清空缓存，避免读到部分更新。
    std::lock_guard l{m_owner_client_id_lock};
    set_owner_client_id(ClientId());
  }

  // 交给基类判定监听状态并调度重新注册。
  Watcher::handle_error(handle, err);
}

// 重连回调同时修复锁凭据并补偿监听中断期间可能遗漏的更新。
template <typename I>
void ImageWatcher<I>::handle_rewatch_complete(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << r << dendl;

  {
    // 在归属读锁内检查重连时独占锁对象是否仍存在。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    // 此处只检查独占锁指针，没有按重连返回码提前退出。
    if (m_image_ctx.exclusive_lock != nullptr) {
      // update the lock cookie with the new watch handle
      // 请求状态机按新句柄更新锁凭据，不在此等待重新获取结果。
      m_image_ctx.exclusive_lock->reacquire_lock(nullptr);
    }
  }

  // image might have been updated while we didn't have active watch
  // 释放归属锁后模拟本地头部更新，空应答指针表示无需网络回包。
  handle_payload(HeaderUpdatePayload(), nullptr);
}

// 普通广播只关心发送状态，不收集各端业务应答。
template <typename I>
void ImageWatcher<I>::send_notify(Payload *payload, Context *ctx) {
  bufferlist bl;

  // 临时消息接管并编码载荷，发送阶段使用独立缓冲区。
  encode(NotifyMessage(payload), bl);
  // 空响应容器表示忽略应答内容，可选回调接收通知结果。
  Watcher::send_notify(bl, nullptr, ctx);
}

// 执行端操作完成后把原请求身份和返回码交给发送队列。
template <typename I>
void ImageWatcher<I>::RemoteContext::finish(int r) {
  // 排队时复制所需参数，随后本上下文可释放进度适配器。
  m_image_watcher.schedule_async_complete(m_async_request_id, r);
}

// 将延迟完成的业务状态封装为原通知的响应。
template <typename I>
void ImageWatcher<I>::C_ResponseMessage::finish(int r) {
  CephContext *cct = notify_ack->cct;
  ldout(cct, 10) << this << " C_ResponseMessage: r=" << r << dendl;

  // 在应答缓冲区中保留操作返回码，包括负错误码。
  encode(ResponseMessage(r), notify_ack->out);
  // 完成应答上下文以发送缓冲区，零值不会覆盖消息内的业务错误。
  notify_ack->complete(0);
}

} // namespace librbd

template class librbd::ImageWatcher<librbd::ImageCtx>;
