// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ImageSync.h"
#include "InstanceWatcher.h"
#include "ProgressContext.h"
#include "common/debug.h"
#include "common/Timer.h"
#include "common/errno.h"
#include "librbd/DeepCopyRequest.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Utils.h"
#include "librbd/internal.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/deep_copy/Handler.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_sync/SyncPointCreateRequest.h"
#include "tools/rbd_mirror/image_sync/SyncPointPruneRequest.h"
#include "tools/rbd_mirror/image_sync/Types.h"

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::ImageSync: " \
                           << this << " " << __func__

namespace rbd {
namespace mirror {

using namespace image_sync;
using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::unique_lock_name;

// 只接收深复制进度，其余事件沿用空实现。
template <typename I>
class ImageSync<I>::ImageCopyProgressHandler
  : public librbd::deep_copy::NoOpHandler {
public:
  // 由外层请求创建并在本轮复制回调结束时回收。
  ImageCopyProgressHandler(ImageSync *image_sync) : image_sync(image_sync) {
  }

  // 深复制按连续完成区间报告，乱序完成的对象要等前面的空缺补齐。
  int update_progress(uint64_t object_no, uint64_t object_count) override {
    // 外层负责合并进度，返回零让复制继续。
    image_sync->handle_copy_image_update_progress(object_no, object_count);
    return 0;
  }

  // 借用所属请求，生命周期由复制完成路径约束。
  ImageSync *image_sync;
};

// 引导请求已打开两端镜像，并为日志客户端创建了同步点处理器。
template <typename I>
ImageSync<I>::ImageSync(
    Threads<I>* threads,
    I *local_image_ctx,
    I *remote_image_ctx,
    const std::string &local_mirror_uuid,
    image_sync::SyncPointHandler* sync_point_handler,
    InstanceWatcher<I> *instance_watcher,
    ProgressContext *progress_ctx,
    Context *on_finish)
  // 基类保存最终回调，完成后释放请求自身的引用。
  : CancelableRequest("rbd::mirror::ImageSync", local_image_ctx->cct,
                      on_finish),
    m_threads(threads),
    m_local_image_ctx(local_image_ctx),
    m_remote_image_ctx(remote_image_ctx),
    m_local_mirror_uuid(local_mirror_uuid),
    m_sync_point_handler(sync_point_handler),
    m_instance_watcher(instance_watcher),
    m_progress_ctx(progress_ctx),
    m_lock(ceph::make_mutex(unique_lock_name("ImageSync::m_lock", this))),
    // 读取本地配置的更新间隔，定时器按秒调度。
    m_update_sync_point_interval(
      m_local_image_ctx->cct->_conf.template get_val<double>(
        "rbd_mirror_sync_point_update_age")) {
}

// 退出时不能再有会访问本请求的复制回调或计时事件。
template <typename I>
ImageSync<I>::~ImageSync() {
  ceph_assert(m_image_copy_request == nullptr);
  ceph_assert(m_image_copy_prog_handler == nullptr);
  ceph_assert(m_update_sync_ctx == nullptr);
}

// 先申请同步名额，启动回调成功前不改动远端快照。
template <typename I>
void ImageSync<I>::send() {
  send_notify_sync_request();
}

// 取消可能发生在排队、准备快照或复制过程中。
template <typename I>
void ImageSync<I>::cancel() {
  // 与提交申请和释放复制引用互斥，避免取消访问已回收的请求。
  std::lock_guard locker{m_lock};

  dout(10) << dendl;

  // 即使当前没有可取消的子请求，后续阶段仍能看到取消。
  m_canceled = true;

  // 观察者接手取消后，由申请回调返回结果。
  if (m_instance_watcher->cancel_sync_request(m_local_image_ctx->id)) {
    return;
  }

  // 若已开始复制，只向仍持有引用的请求传递取消。
  if (m_image_copy_request != nullptr) {
    m_image_copy_request->cancel();
  }
}

// 在同一临界区检查取消并登记申请，避免取消漏掉刚发出的请求。
template <typename I>
void ImageSync<I>::send_notify_sync_request() {
  update_progress("NOTIFY_SYNC_REQUEST");

  dout(10) << dendl;

  m_lock.lock();
  // 尚未登记同步，无需通知完成，解锁后直接回调引导请求。
  if (m_canceled) {
    m_lock.unlock();
    CancelableRequest::finish(-ECANCELED);
    return;
  }

  // 将启动回调转到工作队列，避免在观察者回调栈内重入本锁。
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      ImageSync<I>, &ImageSync<I>::handle_notify_sync_request>(this));
  // 用本地镜像标识关联后续启动和完成通知。
  m_instance_watcher->notify_sync_request(m_local_image_ctx->id, ctx);
  m_lock.unlock();
}

// 申请返回时可能已有取消请求抢先取得锁。
template <typename I>
void ImageSync<I>::handle_notify_sync_request(int r) {
  dout(10) << ": r=" << r << dendl;

  m_lock.lock();
  // 启动回调在队列中等待时也可能收到取消，此处只覆盖成功结果。
  if (r == 0 && m_canceled) {
    r = -ECANCELED;
  }
  m_lock.unlock();

  // 申请阶段失败直接走基类收尾，跳过本类的完成通知。
  if (r < 0) {
    CancelableRequest::finish(r);
    return;
  }

  // 启动回调成功后先校验上次引导留下的断点。
  send_prune_catch_up_sync_point();
}

// 恢复时最多保留一个有效的主同步点。
template <typename I>
void ImageSync<I>::send_prune_catch_up_sync_point() {
  update_progress("PRUNE_CATCH_UP_SYNC_POINT");

  // 首次同步没有历史记录，直接进入创建阶段。
  if (m_sync_point_handler->get_sync_points().empty()) {
    send_create_sync_point();
    return;
  }

  dout(10) << dendl;

  // prune will remove sync points with missing snapshots and
  // ensure we have a maximum of one sync point (in case we
  // restarted)
  Context *ctx = create_context_callback<
    ImageSync<I>, &ImageSync<I>::handle_prune_catch_up_sync_point>(this);
  // 传入未完成标志，按重启规则检查远端快照，不能直接弹出队首。
  SyncPointPruneRequest<I> *request = SyncPointPruneRequest<I>::create(
    m_remote_image_ctx, false, m_sync_point_handler, ctx);
  request->send();
}

// 等裁剪后的同步点列表写回再决定复制起点。
template <typename I>
void ImageSync<I>::handle_prune_catch_up_sync_point(int r) {
  dout(10) << ": r=" << r << dendl;

  // 裁剪失败时列表可能与快照不一致，通知同步结束并向上报错。
  if (r < 0) {
    derr << ": failed to prune catch-up sync point: "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 重新读取处理器中的列表，允许复用保留下来的主同步点。
  send_create_sync_point();
}

// 让同一次未完成的同步继续使用原来的快照边界。
template <typename I>
void ImageSync<I>::send_create_sync_point() {
  update_progress("CREATE_SYNC_POINT");

  // TODO: when support for disconnecting laggy clients is added,
  //       re-connect and create catch-up sync point
  // 已有有效断点时跳过建快照，保留对象进度。
  if (!m_sync_point_handler->get_sync_points().empty()) {
    send_copy_image();
    return;
  }

  dout(10) << dendl;

  Context *ctx = create_context_callback<
    ImageSync<I>, &ImageSync<I>::handle_create_sync_point>(this);
  // 由创建请求先登记同步点，再以本地站点标识生成的名称创建远端快照。
  SyncPointCreateRequest<I> *request = SyncPointCreateRequest<I>::create(
    m_remote_image_ctx, m_local_mirror_uuid, m_sync_point_handler, ctx);
  request->send();
}

// 只有创建请求完成后才能按名称解析远端快照。
template <typename I>
void ImageSync<I>::handle_create_sync_point(int r) {
  dout(10) << ": r=" << r << dendl;

  // 创建失败交由下次引导检查残留记录，本轮不启动复制。
  if (r < 0) {
    derr << ": failed to create sync point: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 从刚写入的同步点读取复制边界。
  send_copy_image();
}

// 一轮只复制队首指定的远端快照区间。
template <typename I>
void ImageSync<I>::send_copy_image() {
  // 起始编号为零表示没有指定前序快照。
  librados::snap_t snap_id_start = 0;
  librados::snap_t snap_id_end;
  librbd::deep_copy::ObjectNumber object_number;
  int r = 0;

  // 复制使用自己的映射和列表副本，写回结果由处理器确认。
  m_snap_seqs_copy = m_sync_point_handler->get_snap_seqs();
  m_sync_points_copy = m_sync_point_handler->get_sync_points();
  // 调用前必须已有可用同步点，后续各阶段都操作同一队首。
  ceph_assert(!m_sync_points_copy.empty());
  auto &sync_point = m_sync_points_copy.front();

  {
    // 共享锁覆盖两次名称解析，避免期间远端镜像的快照索引被改写。
    std::shared_lock image_locker{m_remote_image_ctx->image_lock};
    // 以用户快照命名空间内的同步快照为终点。
    snap_id_end = m_remote_image_ctx->get_snap_id(
	cls::rbd::UserSnapshotNamespace(), sync_point.snap_name);
    // 找不到终点时不能改为读取不断变化的镜像头。
    if (snap_id_end == CEPH_NOSNAP) {
      derr << ": failed to locate snapshot: " << sync_point.snap_name << dendl;
      r = -ENOENT;
    // 仅追赶区间指定前序快照，需把名称转换成源端编号。
    } else if (!sync_point.from_snap_name.empty()) {
      snap_id_start = m_remote_image_ctx->get_snap_id(
        cls::rbd::UserSnapshotNamespace(), sync_point.from_snap_name);
      // 指定的基线缺失也必须报错，不能静默扩大复制范围。
      if (snap_id_start == CEPH_NOSNAP) {
        derr << ": failed to locate from snapshot: "
             << sync_point.from_snap_name << dendl;
        r = -ENOENT;
      }
    }
    // 可选值记录最后连续完成的对象，未设置时从头开始。
    object_number = sync_point.object_number;
  }
  // 离开镜像锁后再通知失败，避免上层关闭镜像时重入。
  if (r < 0) {
    finish(r);
    return;
  }

  // 将最后一次取消检查与发布复制指针放在同一临界区。
  m_lock.lock();
  // 准备快照期间收到取消时，仍需结束观察者中的同步登记。
  if (m_canceled) {
    m_lock.unlock();
    finish(-ECANCELED);
    return;
  }

  dout(10) << dendl;

  // 最终结果和中间进度使用不同回调，只有前者能回收复制请求。
  Context *ctx = create_context_callback<
    ImageSync<I>, &ImageSync<I>::handle_copy_image>(this);
  m_image_copy_prog_handler = new ImageCopyProgressHandler(this);
  // 从远端复制到本地，目标起始快照传零，不要求扁平化父子关系。
  m_image_copy_request = librbd::DeepCopyRequest<I>::create(
      m_remote_image_ctx, m_local_image_ctx, snap_id_start, snap_id_end,
      0, false, object_number, m_threads->work_queue, &m_snap_seqs_copy,
      m_image_copy_prog_handler, ctx);
  // 另持一份引用供取消路径使用，直到完成回调配对释放。
  m_image_copy_request->get();
  m_lock.unlock();

  update_progress("COPY_IMAGE");

  // 在锁外发送，允许深复制回调重新取得进度锁。
  m_image_copy_request->send();
}

// 复制结束后停止进度采样，并决定由哪个回调完成本轮。
template <typename I>
void ImageSync<I>::handle_copy_image(int r) {
  dout(10) << ": r=" << r << dendl;

  {
    // 同时保护计时事件和请求状态，防止更新回调在撤销期间重新挂定时器。
    std::scoped_lock locker{m_threads->timer_lock, m_lock};
    // 归还发送前保留的引用并撤下取消入口。
    m_image_copy_request->put();
    m_image_copy_request = nullptr;
    // 深复制已不再报告进度，可以释放适配器。
    delete m_image_copy_prog_handler;
    m_image_copy_prog_handler = nullptr;
    // 复制成功与取消交错时优先报告取消，已有错误则原样保留。
    if (r == 0 && m_canceled) {
      r = -ECANCELED;
    }

    // 撤销尚未触发的检查，避免它在最终提交后再次访问请求。
    if (m_update_sync_ctx != nullptr) {
      m_threads->timer->cancel_event(m_update_sync_ctx);
      m_update_sync_ctx = nullptr;
    }

    // 已发出的元数据更新无法靠撤销定时器收回，由其回调接续收尾。
    if (m_updating_sync_point) {
      m_ret_val = r;
      return;
    }
  }

  // 取消不清除断点，允许下次引导从已确认的位置继续。
  if (r == -ECANCELED) {
    dout(10) << ": image copy canceled" << dendl;
    finish(r);
    return;
  // 复制错误直接返回，不能把部分复制标记为完成。
  } else if (r < 0) {
    derr << ": failed to copy image: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 没有在途更新时由复制回调提交最终位置。
  send_flush_sync_point();
}

// 展示用百分比与可恢复的对象位置分开处理。
template <typename I>
void ImageSync<I>::handle_copy_image_update_progress(uint64_t object_no,
                                                     uint64_t object_count) {
  // 按对象个数做整数除法，百分比舍去小数部分。
  int percent = 100 * object_no / object_count;
  update_progress("COPY_IMAGE " + stringify(percent) + "%");

  // 持锁同时替换计数，并检查是否已有更新或计时事件负责推进。
  std::lock_guard locker{m_lock};
  m_image_copy_object_no = object_no;
  m_image_copy_object_count = object_count;

  // 空闲时立即尝试提交，否则只保留最新进度供下次读取。
  if (m_update_sync_ctx == nullptr && !m_updating_sync_point) {
    send_update_sync_point();
  }
}

// 进度回调和定时回调都在持锁状态下进入这里。
template <typename I>
void ImageSync<I>::send_update_sync_point() {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 消费本次检查对应的定时事件，允许后续进度重新触发检查。
  m_update_sync_ctx = nullptr;

  // 取消后不再发起新的周期写入。
  if (m_canceled) {
    return;
  }

  // 更新本轮队首，不能提前改动后续区间的位置。
  ceph_assert(!m_sync_points_copy.empty());
  auto sync_point = &m_sync_points_copy.front();

  // 比较的是本地副本中的上次尝试值，即使上次写失败也可能相等。
  if (sync_point->object_number &&
      (m_image_copy_object_no - 1) == sync_point->object_number.get()) {
    // update sync point did not progress since last sync
    return;
  }

  // 在异步提交之前置位，让复制完成路径知道必须等待。
  m_updating_sync_point = true;

  // 连续完成数大于零时才有合法的从零开始的末对象编号。
  if (m_image_copy_object_no > 0) {
    sync_point->object_number = m_image_copy_object_no - 1;
  }

  auto ctx = create_context_callback<
    ImageSync<I>, &ImageSync<I>::handle_update_sync_point>(this);
  // 同时提交快照映射和断点，完成标志为假，客户端仍在同步。
  m_sync_point_handler->update_sync_points(m_snap_seqs_copy,
                                           m_sync_points_copy, false, ctx);
}

// 周期更新的错误不会替代复制结果，最终提交另行检查。
template <typename I>
void ImageSync<I>::handle_update_sync_point(int r) {
  CephContext *cct = m_local_image_ctx->cct;
  ldout(cct, 20) << ": r=" << r << dendl;

  {
    // 与复制结束互斥，清除在途标志后再检查由谁推进。
    std::scoped_lock locker{m_threads->timer_lock, m_lock};
    m_updating_sync_point = false;

    // 复制请求仍存在时，从本次返回起等待一个配置间隔。
    if (m_image_copy_request != nullptr) {
      m_update_sync_ctx = new LambdaContext(
        [this](int r) {
	  // 定时器触发后再取进度锁，读取等待期间积累的最新计数。
	  std::lock_guard locker{m_lock};
          this->send_update_sync_point();
        });
      // 将事件句柄留给复制完成路径，以便提前结束时取消。
      m_threads->timer->add_event_after(
        m_update_sync_point_interval, m_update_sync_ctx);
      return;
    }
  }

  // 复制已先返回，此回调负责检查暂存结果并完成最后一次写入。
  send_flush_sync_point();
}

// 最终写入不受周期检查的间隔和去重条件限制。
template <typename I>
void ImageSync<I>::send_flush_sync_point() {
  // 等待周期更新期间保存的复制失败或取消在此交付。
  if (m_ret_val < 0) {
    finish(m_ret_val);
    return;
  }

  update_progress("FLUSH_SYNC_POINT");

  // 仍使用当前队首，只有后续裁剪才推进列表。
  ceph_assert(!m_sync_points_copy.empty());
  auto sync_point = &m_sync_points_copy.front();

  // 把最后的连续完成数转换成包含在已完成范围内的对象编号。
  if (m_image_copy_object_no > 0) {
    sync_point->object_number = m_image_copy_object_no - 1;
  } else {
    // 没有对象进度时清空可选值，避免把对象零误记为已完成。
    sync_point->object_number = boost::none;
  }

  auto ctx = create_context_callback<
    ImageSync<I>, &ImageSync<I>::handle_flush_sync_point>(this);
  // 先确认最终位置，完成标志仍为假，裁剪时才报告本轮完成。
  m_sync_point_handler->update_sync_points(m_snap_seqs_copy,
                                           m_sync_points_copy, false, ctx);
}

// 最后一次元数据写入是清理远端快照的前提。
template <typename I>
void ImageSync<I>::handle_flush_sync_point(int r) {
  dout(10) << ": r=" << r << dendl;

  // 写失败保留同步点，向引导流程返回错误。
  if (r < 0) {
    derr << ": failed to update client data: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 客户端数据已更新，可以按完成规则清理本轮快照。
  send_prune_sync_points();
}

// 让裁剪请求判断下一段是否还要引用当前快照。
template <typename I>
void ImageSync<I>::send_prune_sync_points() {
  dout(10) << dendl;

  update_progress("PRUNE_SYNC_POINTS");

  Context *ctx = create_context_callback<
    ImageSync<I>, &ImageSync<I>::handle_prune_sync_points>(this);
  // 完成标志为真时移除队首，列表清空后日志客户端才切换到回放状态。
  SyncPointPruneRequest<I> *request = SyncPointPruneRequest<I>::create(
    m_remote_image_ctx, true, m_sync_point_handler, ctx);
  request->send();
}

// 以处理器确认的剩余列表决定是否继续下一段复制。
template <typename I>
void ImageSync<I>::handle_prune_sync_points(int r) {
  dout(10) << ": r=" << r << dendl;

  // 即使对象已复制完，清理失败也要返回给引导请求。
  if (r < 0) {
    derr << ": failed to prune sync point: "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 若仍有追赶区间，重新读取其快照和对象边界。
  if (!m_sync_point_handler->get_sync_points().empty()) {
    send_copy_image();
    return;
  }

  // 所有区间均已清理，向引导请求交付成功。
  finish(0);
}

// 将同步子阶段归入引导进度，报告本身不提交断点。
template <typename I>
void ImageSync<I>::update_progress(const std::string &description) {
  dout(20) << ": " << description << dendl;

  // 未提供进度接收器时不影响复制流程。
  if (m_progress_ctx) {
    m_progress_ctx->update_progress("IMAGE_SYNC/" + description);
  }
}

// 开始准备快照后的成功、取消和错误都通过这里收尾。
template <typename I>
void ImageSync<I>::finish(int r) {
  dout(20) << ": r=" << r << dendl;

  // 先摘除同步登记并排队处理延迟应答，上层回收同步点处理器无需等待应答送达。
  m_instance_watcher->notify_sync_complete(m_local_image_ctx->id);
  // 基类回调后释放自身引用，此后不能再访问成员。
  CancelableRequest::finish(r);
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::ImageSync<librbd::ImageCtx>;
