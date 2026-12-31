// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_deleter/TrashMoveRequest.h"
#include "include/rbd_types.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "common/errno.h"
#include "common/WorkQueue.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/TrashWatcher.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/journal/ResetRequest.h"
#include "librbd/mirror/ImageRemoveRequest.h"
#include "librbd/mirror/GetInfoRequest.h"
#include "librbd/trash/MoveRequest.h"
#include "tools/rbd_mirror/image_deleter/Types.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_deleter::TrashMoveRequest: " \
                           << this << " " << __func__ << ": "
namespace rbd {
namespace mirror {
namespace image_deleter {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 删除和重同步共用此入口，先把跨站点标识解析到本地。
template <typename I>
void TrashMoveRequest<I>::send() {
  get_mirror_image_id();
}

// 从当前池的镜像目录读取全局标识对应的本地标识。
template <typename I>
void TrashMoveRequest<I>::get_mirror_image_id() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 把反向映射查询编码进读操作，避免依赖可变的镜像名称。
  librbd::cls_client::mirror_image_get_image_id_start(&op, m_global_image_id);

  // 让完成回调负责解码，接收缓冲区由请求持有。
  auto aio_comp = create_rados_callback<
    TrashMoveRequest<I>,
    &TrashMoveRequest<I>::handle_get_mirror_image_id>(this);
  // 清空输出后向镜像目录提交读取。
  m_out_bl.clear();
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op, &m_out_bl);
  // 此处只校验提交成功，释放调用方的完成句柄引用。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 只有读取和解码都成功时才能按本地标识继续。
template <typename I>
void TrashMoveRequest<I>::handle_get_mirror_image_id(int r) {
  dout(10) << "r=" << r << dendl;

  // 底层读失败时没有可用的映射结果。
  if (r == 0) {
    auto bl_it = m_out_bl.cbegin();
    // 解码错误也交由下方错误分支处理。
    r = librbd::cls_client::mirror_image_get_image_id_finish(&bl_it,
                                                             &m_image_id);
  }
  // 映射不存在时原样返回缺失错误，不尝试操作镜像。
  if (r == -ENOENT) {
    dout(10) << "image " << m_global_image_id << " is not mirrored" << dendl;
    finish(r);
    return;
  // 其他查询错误同样不能证明本地目标身份。
  } else if (r < 0) {
    derr << "error retrieving local id for image " << m_global_image_id << ": "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 查到本地标识后再核实镜像角色。
  get_mirror_info();
}

// 委托镜像信息请求按复制模式解析主从关系。
template <typename I>
void TrashMoveRequest<I>::get_mirror_info() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    TrashMoveRequest<I>, &TrashMoveRequest<I>::handle_get_mirror_info>(this);
  // 传入本地标识和工作队列，让子请求把模式、角色和主站写入成员。
  auto req = librbd::mirror::GetInfoRequest<I>::create(
    m_io_ctx, m_op_work_queue, m_image_id, &m_mirror_image, &m_promotion_state,
    &m_primary_mirror_uuid, ctx);
  // 等待子请求完成后再读取这些输出。
  req->send();
}

// 在写入禁用状态前判断本次操作是否允许移走该镜像。
template <typename I>
void TrashMoveRequest<I>::handle_get_mirror_info(int r) {
  dout(10) << "r=" << r << dendl;

  // 两次查询之间复制记录可能消失，此时停止移入。
  if (r == -ENOENT) {
    dout(5) << "image " << m_global_image_id << " is not mirrored" << dendl;
    finish(r);
    return;
  // 无法取得角色信息时不尝试禁用。
  } else if (r < 0) {
    derr << "error retrieving image primary info for image "
         << m_global_image_id << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 即使为了重同步，也不能移走本地主镜像。
  if (m_promotion_state == librbd::mirror::PROMOTION_STATE_PRIMARY) {
    dout(10) << "image " << m_global_image_id << " is local primary" << dendl;
    finish(-EPERM);
    return;
  // 孤立镜像只有显式重同步时才放行。
  } else if (m_promotion_state == librbd::mirror::PROMOTION_STATE_ORPHAN &&
             !m_resync) {
    dout(10) << "image " << m_global_image_id << " is orphaned" << dendl;
    finish(-EPERM);
    return;
  }

  // 通过上述排除检查后再修改镜像目录。
  disable_mirror_image();
}

// 先把复制记录标为正在禁用，此时镜像仍未移入回收站。
template <typename I>
void TrashMoveRequest<I>::disable_mirror_image() {
  dout(10) << dendl;

  // 保留查询得到的模式和全局标识，更新状态字段。
  m_mirror_image.state = cls::rbd::MIRROR_IMAGE_STATE_DISABLING;

  librados::ObjectWriteOperation op;
  // 以本地标识为键提交整条复制记录。
  librbd::cls_client::mirror_image_set(&op, m_image_id, m_mirror_image);

  auto aio_comp = create_rados_callback<
    TrashMoveRequest<I>,
    &TrashMoveRequest<I>::handle_disable_mirror_image>(this);
  // 异步写入镜像目录，等回调确认后才进入打开阶段。
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op);
  // 断言只检查提交结果，完成句柄的调用方引用可立即释放。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 区分记录消失、标识冲突与其他写入错误。
template <typename I>
void TrashMoveRequest<I>::handle_disable_mirror_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 复制关系已不存在，终止对这个本地标识的删除。
  if (r == -ENOENT) {
    dout(10) << "local image is not mirrored, aborting deletion." << dendl;
    finish(r);
    return;
  // 按标识改变或复用处理这两类错误，避免继续移走目标。
  } else if (r == -EEXIST || r == -EINVAL) {
    derr << "cannot disable mirroring for image " << m_global_image_id
         << ": global_image_id has changed/reused: "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  // 其他写入失败也直接返回，尚无打开的镜像要关闭。
  } else if (r < 0) {
    derr << "cannot disable mirroring for image " << m_global_image_id
         << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 禁用标记写入成功后才开始访问镜像本体。
  open_image();
}

// 为移入操作打开本地镜像，隔离正常日志打开流程。
template <typename I>
void TrashMoveRequest<I>::open_image() {
  dout(10) << dendl;

  // 按本地标识打开当前版本，不指定快照或只读模式。
  m_image_ctx = I::create("", m_image_id, nullptr, m_io_ctx, false);

  // ensure non-primary images can be modified
  // 仅解除非主角色引起的只读限制。
  m_image_ctx->read_only_mask &= ~librbd::IMAGE_READ_ONLY_FLAG_NON_PRIMARY;

  {
    // don't attempt to open the journal
    // 在镜像写锁内安装禁止打开和追加日志的策略。
    std::unique_lock image_locker{m_image_ctx->image_lock};
    m_image_ctx->set_journal_policy(new JournalPolicy());
  }

  // 用回调区分镜像缺失和其他打开失败。
  Context *ctx = create_context_callback<
    TrashMoveRequest<I>, &TrashMoveRequest<I>::handle_open_image>(this);
  // 移入只需本镜像的信息，跳过父镜像打开。
  m_image_ctx->state->open(librbd::OPEN_FLAG_SKIP_OPEN_PARENT, ctx);
}

// 根据打开结果选择清残留记录、报错或继续准备移入。
template <typename I>
void TrashMoveRequest<I>::handle_open_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 镜像本体缺失时仍需删除已标为禁用中的复制记录。
  if (r == -ENOENT) {
    dout(5) << "mirror image does not exist, removing orphaned metadata" << dendl;
    // 没有可关闭的上下文，也不会置位移入成功标志。
    m_image_ctx = nullptr;
    remove_mirror_image();
    return;
  }

  // 其他错误无法确认镜像不存在，保留复制记录并返回。
  if (r < 0) {
    derr << "failed to open image: " << cpp_strerror(r) << dendl;
    m_image_ctx = nullptr;
    finish(r);
    return;
  }

  // 旧格式不支持移入回收站，已打开的上下文仍须关闭。
  if (m_image_ctx->old_format) {
    derr << "cannot move v1 image to trash" << dendl;
    // 保存格式错误，避免关闭路径按成功结束。
    m_ret_val = -EINVAL;
    close_image();
    return;
  }

  // 先按复制模式处理原日志，再检查独占锁。
  reset_journal();
}

// 为日志镜像重建日志历史，防止从回收站恢复后沿旧历史续接。
template <typename I>
void TrashMoveRequest<I>::reset_journal() {
  // 快照复制无需重置日志，直接进入锁检查。
  if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    // snapshot-based mirroring doesn't require journal feature
    acquire_lock();
    return;
  }

  dout(10) << dendl;

  // TODO use Journal thread pool for journal ops until converted to ASIO
  ContextWQ* context_wq;
  // 取得日志子系统自己的工作队列供重置请求使用。
  librbd::Journal<>::get_work_queue(
    reinterpret_cast<CephContext*>(m_io_ctx.cct()), &context_wq);

  // ensure that if the image is recovered any peers will split-brain
  // 重置结果决定能否继续移入，不在提交时提前取锁。
  auto ctx = create_context_callback<
    TrashMoveRequest<I>, &TrashMoveRequest<I>::handle_reset_journal>(this);
  // 用镜像客户端标识和本地主站标识重建日志及其标签。
  auto req = librbd::journal::ResetRequest<I>::create(
    m_io_ctx, m_image_id, librbd::Journal<>::IMAGE_CLIENT_ID,
    librbd::Journal<>::LOCAL_MIRROR_UUID, context_wq, ctx);
  // 由子请求完成旧日志移除和新日志创建。
  req->send();
}

// 日志不存在可继续，其他重置失败通过关闭路径返回。
template <typename I>
void TrashMoveRequest<I>::handle_reset_journal(int r) {
  dout(10) << "r=" << r << dendl;

  // 仅容忍缺失错误，不能把其他重置失败当作已切断旧历史。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to reset journal: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  // 重置成功或日志缺失时检查独占锁要求。
  acquire_lock();
}

// 区分允许无独占锁的快照模式和要求独占锁的日志模式。
template <typename I>
void TrashMoveRequest<I>::acquire_lock() {
  // 持所有权读锁检查独占锁指针，防止关闭路径同时替换它。
  m_image_ctx->owner_lock.lock_shared();
  // 没有锁对象时先释放本地读锁，再按模式选择去向。
  if (m_image_ctx->exclusive_lock == nullptr) {
    m_image_ctx->owner_lock.unlock_shared();

    // 快照模式可直接使用已打开的镜像生成回收站条目。
    if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
      // snapshot-based mirroring doesn't require exclusive-lock
      trash_move();
    } else {
      derr << "exclusive lock feature not enabled" << dendl;
      // 日志模式缺少必需的锁功能，按参数错误关闭并退出。
      m_ret_val = -EINVAL;
      close_image();
    }
    return;
  }

  dout(10) << dendl;

  // 存在锁对象时两种模式都等待独占锁申请结果。
  Context *ctx = create_context_callback<
    TrashMoveRequest<I>, &TrashMoveRequest<I>::handle_acquire_lock>(this);
  // 增加请求阻塞计数，锁策略仍可放行特定请求。
  m_image_ctx->exclusive_lock->block_requests(0);
  // 提交独占锁申请后立即释放本地读锁，不跨回调等待。
  m_image_ctx->exclusive_lock->acquire_lock(ctx);
  m_image_ctx->owner_lock.unlock_shared();
}

// 申请失败不能转入无锁分支，即便是快照模式也要关闭。
template <typename I>
void TrashMoveRequest<I>::handle_acquire_lock(int r) {
  dout(10) << "r=" << r << dendl;

  // 保存锁错误，跳过移入和新增通知。
  if (r < 0) {
    derr << "failed to acquire exclusive lock: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  // 取锁成功后才开始计算本次删除的延期时间。
  trash_move();
}

// 构造带延迟截止时间的镜像来源条目，交由回收站请求移走目录映射。
template <typename I>
void TrashMoveRequest<I>::trash_move() {
  dout(10) << dendl;

  // 使用当前实时时钟作为移入时间和计算延期的共同起点。
  utime_t delete_time{ceph_clock_now()};
  utime_t deferment_end_time{delete_time};
  // 配置值以秒为单位，加到起点得到绝对截止时间。
  deferment_end_time +=
    m_image_ctx->config.template get_val<uint64_t>("rbd_mirroring_delete_delay");

  // 记录镜像复制来源供监听器筛选，并保留原名供目录移除使用。
  m_trash_image_spec = {
    cls::rbd::TRASH_IMAGE_SOURCE_MIRRORING, m_image_ctx->name, delete_time,
    deferment_end_time};

  Context *ctx = create_context_callback<
    TrashMoveRequest<I>, &TrashMoveRequest<I>::handle_trash_move>(this);
  // 底层先添加回收站记录，再移除名称标识对象和普通目录项。
  auto req = librbd::trash::MoveRequest<I>::create(
    m_io_ctx, m_image_id, m_trash_image_spec, ctx);
  // 只有子请求回调成功才认定整个移入步骤完成。
  req->send();
}

// 移入结果决定后续是否清理复制关系并发送新增通知。
template <typename I>
void TrashMoveRequest<I>::handle_trash_move(int r) {
  dout(10) << "r=" << r << dendl;

  // 子步骤可能已写入回收站，失败时这里只记录错误并关闭。
  if (r < 0) {
    derr << "failed to move image to trash: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  // 先记下移入已成功，后续清理复制记录失败也要通知监听者。
  m_moved_to_trash = true;
  // 移入完成后解除本地标识对应的复制关系。
  remove_mirror_image();
}

// 清除复制记录并由子请求通知镜像状态观察者。
template <typename I>
void TrashMoveRequest<I>::remove_mirror_image() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    TrashMoveRequest<I>,
    &TrashMoveRequest<I>::handle_remove_mirror_image>(this);
  // 传入全局和本地标识，区分复制状态通知与稍后的回收站通知。
  auto req = librbd::mirror::ImageRemoveRequest<I>::create(
    m_io_ctx, m_global_image_id, m_image_id, ctx);
  req->send();
}

// 清理复制关系失败不撤销已完成的移入。
template <typename I>
void TrashMoveRequest<I>::handle_remove_mirror_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 复制记录本已不存在时视为清理目标已达成。
  if (r == -ENOENT) {
    dout(10) << "local image is not mirrored" << dendl;
  // 其余错误保留到最终回调，仍继续执行关闭。
  } else if (r < 0) {
    derr << "failed to remove mirror image state for " << m_global_image_id
         << ": " << cpp_strerror(r) << dendl;
    m_ret_val = r;
  }

  // 镜像未打开和已打开两条路径都进入统一收尾。
  close_image();
}

// 仅在存在有效镜像上下文时委托状态机关闭。
template <typename I>
void TrashMoveRequest<I>::close_image() {
  dout(10) << dendl;

  // 清理孤立元数据的路径直接进入关闭后的判断。
  if (m_image_ctx == nullptr) {
    handle_close_image(0);
    return;
  }
  Context *ctx = create_context_callback<
    TrashMoveRequest<I>, &TrashMoveRequest<I>::handle_close_image>(this);
  // 等待异步关闭完成再广播回收站条目。
  m_image_ctx->state->close(ctx);
}

// 关闭错误只记录，是否通知由移入步骤的结果决定。
template <typename I>
void TrashMoveRequest<I>::handle_close_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 关闭回调后不再通过上下文访问镜像。
  m_image_ctx = nullptr;

  if (r < 0) {
    derr << "failed to close image: " << cpp_strerror(r) << dendl;
  }

  // don't send notification if we failed
  // 未成功移入时跳过通知，先前保存的错误仍由完成函数返回。
  if (!m_moved_to_trash) {
    finish(0);
    return;
  }

  // 即使移入后的元数据清理失败，已移入的条目仍需通知。
  notify_trash_add();
}

// 广播新增条目，让监听者按截止时间安排实际删除。
template <typename I>
void TrashMoveRequest<I>::notify_trash_add() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    TrashMoveRequest<I>, &TrashMoveRequest<I>::handle_notify_trash_add>(this);
  // 沿用移入时的描述和本地标识，避免关闭后重新访问镜像。
  librbd::TrashWatcher<I>::notify_image_added(m_io_ctx, m_image_id,
                                              m_trash_image_spec, ctx);
}

// 通知结果不改变移入结果，也不等待监听者实际删除镜像。
template <typename I>
void TrashMoveRequest<I>::handle_notify_trash_add(int r) {
  dout(10) << "r=" << r << dendl;

  // 广播失败仅记日志，条目仍可由后续目录扫描发现。
  if (r < 0) {
    derr << "failed to notify trash watchers: " << cpp_strerror(r) << dendl;
  }

  finish(0);
}

// 合并直接返回的错误与跨关闭阶段保存的错误。
template <typename I>
void TrashMoveRequest<I>::finish(int r) {
  // 有已记录错误时优先返回，避免被收尾阶段的零覆盖。
  if (m_ret_val < 0) {
    r = m_ret_val;
  }

  dout(10) << "r=" << r << dendl;

  // 先通知调用方继续其状态机，再释放一次性请求。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image_deleter
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_deleter::TrashMoveRequest<librbd::ImageCtx>;

