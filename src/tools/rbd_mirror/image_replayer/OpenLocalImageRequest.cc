// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/compat.h"
#include "CloseImageRequest.h"
#include "OpenLocalImageRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/exclusive_lock/Policy.h"
#include "librbd/journal/Policy.h"
#include "librbd/mirror/GetInfoRequest.h"

#include <shared_mutex> // for std::shared_lock
#include <type_traits>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::OpenLocalImageRequest: " \
                           << this << " " << __func__ << " "

namespace rbd {
namespace mirror {
namespace image_replayer {

using librbd::util::create_context_callback;

namespace {

// 回放进程显式控制独占锁的取得、让出以及受阻请求的例外。
template <typename I>
struct MirrorExclusiveLockPolicy : public librbd::exclusive_lock::Policy {
  // 借用安装该策略的镜像上下文来检查日志所有权。
  I *image_ctx;

  // 绑定当前镜像，后续让锁判断读取其最新状态。
  MirrorExclusiveLockPolicy(I *image_ctx) : image_ctx(image_ctx) {
  }

  // 禁止普通访问隐式抢锁，接管由本地打开流程发起。
  bool may_auto_request_lock() override {
    return false;
  }

  // 其他客户端请求让锁时根据日志状态决定，强制参数不改变此判断。
  int lock_requested(bool force) override {
    // 默认拒绝，避免回放中的非主镜像让出写入权。
    int r = -EROFS;
    {
      // 先共享持有所有权锁，再取镜像读锁，稳定检查日志指针和标签归属。
      std::shared_lock owner_locker{image_ctx->owner_lock};
      std::shared_lock image_locker{image_ctx->image_lock};
      // 没有日志或本地已成为标签所有者时才允许让锁。
      if (image_ctx->journal == nullptr || image_ctx->journal->is_tag_owner()) {
        r = 0;
      }
    }

    // 离开上述读锁作用域再发起释放，避免在状态检查期间切换锁状态。
    if (r == 0) {
      // if the local image journal has been closed or if it was (force)
      // promoted allow the lock to be released to another client
      // 不等待释放完成，返回值表达让锁决定。
      image_ctx->exclusive_lock->release_lock(nullptr);
    }
    return r;
  }

  // 为已阻塞的代理操作划定可继续执行的范围。
  bool accept_blocked_request(
      librbd::exclusive_lock::OperationRequestType request_type) override {
    // 只放行回收站快照删除和强制升主，其他操作继续受阻。
    switch (request_type) {
    case librbd::exclusive_lock::OPERATION_REQUEST_TYPE_TRASH_SNAP_REMOVE:
    case librbd::exclusive_lock::OPERATION_REQUEST_TYPE_FORCE_PROMOTION:
      return true;
    default:
      return false;
    }
  }
};

// 保留日志能力，同时防止回放写入再次生成本地日志事件。
struct MirrorJournalPolicy : public librbd::journal::Policy {
  // 借用工作队列异步答复标签分配请求。
  librbd::asio::ContextWQ *work_queue;

  // 队列须覆盖策略随镜像使用的整个期间。
  MirrorJournalPolicy(librbd::asio::ContextWQ *work_queue)
    : work_queue(work_queue) {
  }

  // 禁止向本地日志追加回放产生的事件。
  bool append_disabled() const override {
    // avoid recording any events to the local journal
    return true;
  }
  // 仍允许打开日志，以便读取并管理标签。
  bool journal_disabled() const override {
    return false;
  }

  // 获取锁时跳过自动分配标签，回放会从对端复制标签。
  void allocate_tag_on_lock(Context *on_finish) override {
    // rbd-mirror will manually create tags by copying them from the peer
    // 将成功通知排队，保持标签分配接口的异步完成方式。
    work_queue->queue(on_finish, 0);
  }
};

} // anonymous namespace

// 把本地池、镜像标识和上层句柄槽绑定到本轮接管。
template <typename I>
OpenLocalImageRequest<I>::OpenLocalImageRequest(
    librados::IoCtx &local_io_ctx,
    I **local_image_ctx,
    const std::string &local_image_id,
    librbd::asio::ContextWQ *work_queue,
    Context *on_finish)
  : m_local_io_ctx(local_io_ctx), m_local_image_ctx(local_image_ctx),
    m_local_image_id(local_image_id), m_work_queue(work_queue),
    m_on_finish(on_finish) {
}

// 从创建带回放策略的本地上下文开始。
template <typename I>
void OpenLocalImageRequest<I>::send() {
  send_open_image();
}

// 打开前配置写入权限和锁、日志两项策略。
template <typename I>
void OpenLocalImageRequest<I>::send_open_image() {
  dout(20) << dendl;

  // 按标识以非只读方式打开当前镜像头。
  *m_local_image_ctx = I::create("", m_local_image_id, nullptr,
                                 m_local_io_ctx, false);

  // ensure non-primary images can be modified
  // 仅忽略非主角色带来的只读限制，保留其余只读原因。
  (*m_local_image_ctx)->read_only_mask =
    ~librbd::IMAGE_READ_ONLY_FLAG_NON_PRIMARY;

  {
    // 同时独占所有权锁与镜像锁，防止读者看到只替换了一项的策略。
    std::scoped_lock locker{(*m_local_image_ctx)->owner_lock,
			    (*m_local_image_ctx)->image_lock};
    // 明确由回放控制让锁和代理请求。
    (*m_local_image_ctx)->set_exclusive_lock_policy(
      new MirrorExclusiveLockPolicy<I>(*m_local_image_ctx));
    // 抑制本地重复记账并保留读取日志的能力。
    (*m_local_image_ctx)->set_journal_policy(
      new MirrorJournalPolicy(m_work_queue));
  }

  // 释放两把策略锁后再让状态机异步打开镜像。
  Context *ctx = create_context_callback<
    OpenLocalImageRequest<I>, &OpenLocalImageRequest<I>::handle_open_image>(
      this);
  // 使用默认打开标志，等待完成后再查询镜像身份。
  (*m_local_image_ctx)->state->open(0, ctx);
}

// 区分打开本身失败与打开后资格检查失败的清理方式。
template <typename I>
void OpenLocalImageRequest<I>::handle_open_image(int r) {
  dout(20) << ": r=" << r << dendl;

  // 打开未成功时没有可交接的句柄，缺失码留给上层决定是否补建。
  if (r < 0) {
    if (r == -ENOENT) {
      dout(10) << ": local image does not exist" << dendl;
    } else {
      derr << ": failed to open image '" << m_local_image_id << "': "
           << cpp_strerror(r) << dendl;
    }
    // 在通知上层之前清空构建器中的本地指针。
    *m_local_image_ctx = nullptr;
    finish(r);
    return;
  }

  // 重新查询，防止沿用探测阶段之后已变化的角色。
  send_get_mirror_info();
}

// 使用已打开的镜像读取当前镜像关系。
template <typename I>
void OpenLocalImageRequest<I>::send_get_mirror_info() {
  dout(20) << dendl;

  Context *ctx = create_context_callback<
    OpenLocalImageRequest<I>,
    &OpenLocalImageRequest<I>::handle_get_mirror_info>(
      this);
  // 查询同时返回模式、角色和主站点身份。
  auto request = librbd::mirror::GetInfoRequest<I>::create(
    **m_local_image_ctx, &m_mirror_image, &m_promotion_state,
    &m_primary_mirror_uuid, ctx);
  // 角色查询完成前不发起独占锁请求，避免抢占已经升主的镜像。
  request->send();
}

// 在请求独占锁前排除缺失、禁用和本地升主。
template <typename I>
void OpenLocalImageRequest<I>::handle_get_mirror_info(int r) {
  dout(20) << ": r=" << r << dendl;

  // 镜像记录已消失，但句柄已打开，必须先关闭。
  if (r == -ENOENT) {
    dout(5) << ": local image is not mirrored" << dendl;
    send_close_image(r);
    return;
  } else if (r < 0) {
    // 其他查询错误也不能绕过角色验证。
    derr << ": error querying local image primary status: " << cpp_strerror(r)
         << dendl;
    send_close_image(r);
    return;
  }

  // 将正在禁用的镜像视作缺失，关闭后返回给启动流程。
  if (m_mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_DISABLING) {
    dout(5) << ": local image mirroring is being disabled" << dendl;
    send_close_image(-ENOENT);
    return;
  }

  // if the local image owns the tag -- don't steal the lock since
  // we aren't going to mirror peer data into this image anyway
  // 本地已升主时以角色冲突结束，避免夺取锁后覆盖主镜像。
  if (m_promotion_state == librbd::mirror::PROMOTION_STATE_PRIMARY) {
    dout(10) << ": local image is primary -- skipping image replay" << dendl;
    send_close_image(-EREMOTEIO);
    return;
  }

  // 只有通过角色检查才进入独占锁处理。
  send_lock_image();
}

// 检查独占锁支持，并在请求接管前阻止普通代理操作。
template <typename I>
void OpenLocalImageRequest<I>::send_lock_image() {
  // 共享持有所有权锁，防止检查到提交期间独占锁对象被替换。
  std::shared_lock owner_locker{(*m_local_image_ctx)->owner_lock};
  // 没有独占锁对象时按镜像模式判断能否继续。
  if ((*m_local_image_ctx)->exclusive_lock == nullptr) {
    // 提前释放读锁，后续完成或关闭可能重入镜像操作。
    owner_locker.unlock();
    // 快照模式允许无独占锁打开，日志模式则返回参数错误。
    if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
      finish(0);
    } else {
      derr << ": image does not support exclusive lock" << dendl;
      send_close_image(-EINVAL);
    }
    return;
  }

  dout(20) << dendl;

  // disallow any proxied maintenance operations before grabbing lock
  // 抢锁前先阻塞请求，未获策略豁免的代理操作收到只读错误。
  (*m_local_image_ctx)->exclusive_lock->block_requests(-EROFS);

  Context *ctx = create_context_callback<
    OpenLocalImageRequest<I>, &OpenLocalImageRequest<I>::handle_lock_image>(
      this);

  // 异步取得独占锁，函数返回时释放进程内读锁。
  (*m_local_image_ctx)->exclusive_lock->acquire_lock(ctx);
}

// 回调成功仍需复核所有权，锁状态可能在等待期间改变。
template <typename I>
void OpenLocalImageRequest<I>::handle_lock_image(int r) {
  dout(20) << ": r=" << r << dendl;

  // 获取失败时保留底层错误并关闭已打开的镜像。
  if (r < 0) {
    derr << ": failed to lock image '" << m_local_image_id << "': "
       << cpp_strerror(r) << dendl;
    send_close_image(r);
    return;
  }

  {
    // 重新取得所有权读锁，在同一次检查中确认锁对象及其归属。
    std::shared_lock owner_locker{(*m_local_image_ctx)->owner_lock};
    // 锁对象消失或当前已非持有者都按忙碌退出。
    if ((*m_local_image_ctx)->exclusive_lock == nullptr ||
	!(*m_local_image_ctx)->exclusive_lock->is_lock_owner()) {
      derr << ": image is not locked" << dendl;
      send_close_image(-EBUSY);
      return;
    }
  }

  // 退出读锁作用域后再把可用句柄交给上层。
  finish(0);
}

// 将打开后的首个失败原因跨关闭回调保存下来。
template <typename I>
void OpenLocalImageRequest<I>::send_close_image(int r) {
  dout(20) << dendl;

  // 只记录首个负值，避免后续清理改写原始结果。
  if (m_ret_val == 0 && r < 0) {
    m_ret_val = r;
  }

  Context *ctx = create_context_callback<
    OpenLocalImageRequest<I>, &OpenLocalImageRequest<I>::handle_close_image>(
      this);
  // 传入同一输出槽，由关闭请求在完成前清空。
  CloseImageRequest<I> *request = CloseImageRequest<I>::create(
    m_local_image_ctx, ctx);
  // 等待关闭结束才允许启动层重用句柄槽。
  request->send();
}

// 关闭请求屏蔽底层关闭错误，这里返回触发清理的错误。
template <typename I>
void OpenLocalImageRequest<I>::handle_close_image(int r) {
  dout(20) << dendl;

  // 此断言检查关闭请求的回调契约。
  ceph_assert(r == 0);
  finish(m_ret_val);
}

// 先交还结果，再释放请求自身，成功时镜像仍由构建器持有。
template <typename I>
void OpenLocalImageRequest<I>::finish(int r) {
  dout(20) << ": r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::OpenLocalImageRequest<librbd::ImageCtx>;
