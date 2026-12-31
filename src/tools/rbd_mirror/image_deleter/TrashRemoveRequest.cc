// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_deleter/TrashRemoveRequest.h"
#include "include/ceph_assert.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/WorkQueue.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/TrashWatcher.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/trash/RemoveRequest.h"
#include "tools/rbd_mirror/image_deleter/SnapshotPurgeRequest.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_deleter::TrashRemoveRequest: " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_deleter {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 每次调度都重新确定失败策略和条目状态。
template <typename I>
void TrashRemoveRequest<I>::send() {
  // 先覆盖上一次的分类，只有明确的忙分支才改用短间隔。
  *m_error_result = ERROR_RESULT_RETRY;

  // 延期由删除器调度，此处只复查当前回收站记录。
  get_trash_image_spec();
}

// 按本地标识异步读取回收站条目。
template <typename I>
void TrashRemoveRequest<I>::get_trash_image_spec() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 编码单条查询，避免依据监听时的旧状态删除。
  librbd::cls_client::trash_get_start(&op, m_image_id);

  // 将读取完成事件交给条目校验阶段。
  auto aio_comp = create_rados_callback<
    TrashRemoveRequest<I>,
    &TrashRemoveRequest<I>::handle_get_trash_image_spec>(this);
  // 清空接收区后读取回收站目录对象。
  m_out_bl.clear();
  int r = m_io_ctx.aio_operate(RBD_TRASH, aio_comp, &op, &m_out_bl);
  // 此时只确认提交成功，释放本地持有的完成句柄引用。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 重新校验来源和状态，确保仅处理仍归镜像删除器负责的条目。
template <typename I>
void TrashRemoveRequest<I>::handle_get_trash_image_spec(int r) {
  dout(10) << "r=" << r << dendl;

  // 只在读取成功后解码，解码错误与读取错误一同上报。
  if (r == 0) {
    auto bl_it = m_out_bl.cbegin();
    r = librbd::cls_client::trash_get_finish(&bl_it, &m_trash_image_spec);
  }

  // 条目已消失或来源不属于镜像复制时按成功结束，不碰镜像数据。
  if (r == -ENOENT || (r >= 0 && m_trash_image_spec.source !=
                                   cls::rbd::TRASH_IMAGE_SOURCE_MIRRORING)) {
    dout(10) << "image id " << m_image_id << " not in mirroring trash" << dendl;
    finish(0);
    return;
  // 其他失败不能推断条目已消失，沿用普通重试分类。
  } else if (r < 0) {
    derr << "error getting image id " << m_image_id << " info from trash: "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 只接受正常或正在删除的条目，避免与其他状态转换冲突。
  if (m_trash_image_spec.state != cls::rbd::TRASH_IMAGE_STATE_NORMAL &&
      m_trash_image_spec.state != cls::rbd::TRASH_IMAGE_STATE_REMOVING) {
    dout(10) << "image " << m_image_id << " is not in an expected trash state: "
             << m_trash_image_spec.state << dendl;
    // 状态暂不允许删除时返回忙，让删除器按忙间隔重查。
    *m_error_result = ERROR_RESULT_RETRY_IMMEDIATELY;
    finish(-EBUSY);
    return;
  }

  // 通过检查后先标记删除意图，再处理快照。
  set_trash_state();
}

// 利用对象类的条件更新协调删除与其他回收站操作。
template <typename I>
void TrashRemoveRequest<I>::set_trash_state() {
  // 上次尝试已标记正在删除时可从读取快照上下文继续。
  if (m_trash_image_spec.state == cls::rbd::TRASH_IMAGE_STATE_REMOVING) {
    get_snap_context();
    return;
  }

  dout(10) << dendl;

  librados::ObjectWriteOperation op;
  // 要求当前为正常状态才改写，服务端也接受已处于目标状态的情况。
  librbd::cls_client::trash_state_set(&op, m_image_id,
                                      cls::rbd::TRASH_IMAGE_STATE_REMOVING,
                                      cls::rbd::TRASH_IMAGE_STATE_NORMAL);

  // 交由写完成回调判断并发状态变化或兼容性错误。
  auto aio_comp = create_rados_callback<
    TrashRemoveRequest<I>,
    &TrashRemoveRequest<I>::handle_set_trash_state>(this);
  // 提交到回收站目录，提交成功不代表条件更新已经通过。
  int r = m_io_ctx.aio_operate(RBD_TRASH, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放调用方引用，异步完成仍由回调接收。
  aio_comp->release();
}

// 决定状态更新后能否继续读镜像头。
template <typename I>
void TrashRemoveRequest<I>::handle_set_trash_state(int r) {
  dout(10) << "r=" << r << dendl;

  // 复查后条目又被移走时无需继续删除。
  if (r == -ENOENT) {
    dout(10) << "image id " << m_image_id << " not in mirroring trash" << dendl;
    finish(0);
    return;
  // 兼容不支持状态更新的对象类，其他错误包括状态冲突均上报。
  } else if (r < 0 && r != -EOPNOTSUPP) {
    derr << "error setting trash image state for image id " << m_image_id
         << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 更新成功或兼容路径放行后才探测快照。
  get_snap_context();
}

// 先轻量读取快照上下文，避免总是打开镜像清理。
template <typename I>
void TrashRemoveRequest<I>::get_snap_context() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 只请求快照上下文，具体名称和保护状态留给清理请求。
  librbd::cls_client::get_snapcontext_start(&op);

  // 按本地标识构造镜像头对象名，读取目标已从回收站切换到镜像头。
  std::string header_oid = librbd::util::header_name(m_image_id);

  auto aio_comp = create_rados_callback<
    TrashRemoveRequest<I>,
    &TrashRemoveRequest<I>::handle_get_snap_context>(this);
  // 清除上次条目查询的响应，复用缓冲区接收快照数据。
  m_out_bl.clear();
  int r = m_io_ctx.aio_operate(header_oid, aio_comp, &op, &m_out_bl);
  // 提交成功即可放弃本地完成句柄引用，结果仍待回调。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 允许镜像头已经消失的删除任务继续收尾。
template <typename I>
void TrashRemoveRequest<I>::handle_get_snap_context(int r) {
  dout(10) << "r=" << r << dendl;

  ::SnapContext snapc;
  // 读成功时解码并校验快照上下文，缺失时保留默认空上下文。
  if (r == 0) {
    auto bl_it = m_out_bl.cbegin();
    r = librbd::cls_client::get_snapcontext_finish(&bl_it, &snapc);
  }
  // 除缺失外，读取或解码失败都不能据此跳过清理。
  if (r < 0 && r != -ENOENT) {
    derr << "error retrieving snapshot context for image "
         << m_image_id << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 这里的空判断检查序号是否为零，序号非零时实际快照列表仍可能为空。
  m_has_snapshots = (!snapc.empty());
  purge_snapshots();
}

// 仅在需要核实快照列表时创建独立清理请求。
template <typename I>
void TrashRemoveRequest<I>::purge_snapshots() {
  // 上下文为空时直接进入底层移除，仍需清理回收站记录。
  if (!m_has_snapshots) {
    remove_image();
    return;
  }

  dout(10) << dendl;
  // 等清理请求关闭镜像并回传结果后再决定是否移除。
  auto ctx = create_context_callback<
    TrashRemoveRequest<I>,
    &TrashRemoveRequest<I>::handle_purge_snapshots>(this);
  // 子请求按本地标识重新打开镜像，串行解除保护并删除快照。
  auto req = SnapshotPurgeRequest<I>::create(m_io_ctx, m_image_id, ctx);
  req->send();
}

// 把逐项清理结果转换为继续删除或外层重试。
template <typename I>
void TrashRemoveRequest<I>::handle_purge_snapshots(int r) {
  dout(10) << "r=" << r << dendl;

  // 快照仍忙时本轮停止，下一轮会重新读取剩余快照。
  if (r == -EBUSY) {
    dout(10) << "snapshots still in-use" << dendl;
    // 保留忙错误并提示删除器使用较短的忙间隔。
    *m_error_result = ERROR_RESULT_RETRY_IMMEDIATELY;
    finish(r);
    return;
  // 其他清理错误保持默认重试策略，不提交整镜像删除。
  } else if (r < 0) {
    derr << "failed to purge image snapshots: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 清理请求成功结束后才移除镜像。
  remove_image();
}

// 委托底层完成镜像和回收站条目的移除。
template <typename I>
void TrashRemoveRequest<I>::remove_image() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    TrashRemoveRequest<I>,
    &TrashRemoveRequest<I>::handle_remove_image>(this);
  // 强制参数为真仍可能遇到快照依赖，进度回调为空操作。
  auto req = librbd::trash::RemoveRequest<I>::create(
    m_io_ctx, m_image_id, m_op_work_queue, true, m_progress_ctx,
    ctx);
  // 等待底层请求完成再决定是否通知观察者。
  req->send();
}

// 把残留依赖映射为可重试的忙状态。
template <typename I>
void TrashRemoveRequest<I>::handle_remove_image(int r) {
  dout(10) << "r=" << r << dendl;
  // 清理后仍可能有第二版克隆关联的快照，不能视为删除成功。
  if (r == -ENOTEMPTY) {
    // image must have clone v2 snapshot still associated to child
    dout(10) << "snapshots still in-use" << dendl;
    // 将非空错误改报为忙，同时选择忙间隔重试。
    *m_error_result = ERROR_RESULT_RETRY_IMMEDIATELY;
    finish(-EBUSY);
    return;
  }

  // 目标已不存在也可发送移除通知，其他错误留给删除器重试。
  if (r < 0 && r != -ENOENT) {
    derr << "error removing image " << m_image_id << " "
         << "(" << m_image_id << ") from local pool: "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 底层成功或目标已缺失时广播该本地标识。
  notify_trash_removed();
}

// 异步发布移除事件，等待通知回调再结束本轮。
template <typename I>
void TrashRemoveRequest<I>::notify_trash_removed() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    TrashRemoveRequest<I>,
    &TrashRemoveRequest<I>::handle_notify_trash_removed>(this);
  // 观察者只需本地标识即可识别被移除的条目。
  librbd::TrashWatcher<I>::notify_image_removed(m_io_ctx, m_image_id, ctx);
}

// 删除已经生效，通知错误不再触发数据删除重试。
template <typename I>
void TrashRemoveRequest<I>::handle_notify_trash_removed(int r) {
  dout(10) << "r=" << r << dendl;

  // 记录广播失败后仍向删除器报告成功。
  if (r < 0) {
    derr << "failed to notify trash watchers: " << cpp_strerror(r) << dendl;
  }

  finish(0);
}

// 在错误分类已经写定后完成删除器的回调。
template <typename I>
void TrashRemoveRequest<I>::finish(int r) {
  dout(10) << "r=" << r << dendl;

  // 回调可立即消费本轮结果，请求随后自行释放。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image_deleter
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_deleter::TrashRemoveRequest<librbd::ImageCtx>;
