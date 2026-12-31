// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/trash/RemoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/image/RemoveRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::trash::RemoveRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace trash {

using util::create_context_callback;
using util::create_rados_callback;

// 先尝试标记删除中，让并发的恢复请求能发现状态冲突。
template <typename I>
void RemoveRequest<I>::send() {
  set_state();
}

// 在回收站对象内比较并更新状态，已处于目标状态也算成功。
template <typename I>
void RemoveRequest<I>::set_state() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectWriteOperation op;
  // 当前状态既非期望值也非目标值时，对象类返回 -ESTALE 并保留原状态。
  cls_client::trash_state_set(&op, m_image_id, m_trash_set_state,
                              m_trash_expect_state);

  // 两个方向共用回调，回调读取目标状态来区分首次标记和失败恢复。
  auto aio_comp = create_rados_callback<
      RemoveRequest<I>, &RemoveRequest<I>::handle_set_state>(this);
  // 此处只验证提交成功，状态是否匹配要等对象类返回。
  int r = m_io_ctx.aio_operate(RBD_TRASH, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放提交方引用，在途操作继续持有完成对象。
  aio_comp->release();
}

// 按写入阶段分流，兼容不支持回收站状态更新的对象类。
template <typename I>
void RemoveRequest<I>::handle_set_state(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 不支持状态更新时仍可进入镜像删除，其他错误阻止本次状态切换。
  if (r < 0 && r != -EOPNOTSUPP) {
    lderr(m_cct) << "error setting trash image state: " << cpp_strerror(r)
                 << dendl;
    // 恢复状态也失败时保留先前的镜像删除错误。
    if (m_ret_val == 0) {
      m_ret_val = r;
    }
    // 首次标记失败，镜像层还没有接手调用方传入的已打开镜像。
    if (m_trash_set_state == cls::rbd::TRASH_IMAGE_STATE_REMOVING) {
      close_image();
    } else {
      // 恢复失败不再循环写状态，条目可能仍处于删除中。
      finish(m_ret_val);
    }
    return;
  }

  // 已处于 REMOVING 的重试也会进入这里，状态写入不授予镜像独占锁。
  if (m_trash_set_state == cls::rbd::TRASH_IMAGE_STATE_REMOVING) {
    remove_image();
  } else {
    // 反向写入只能恢复到 NORMAL，即使恢复成功也要报告删除失败。
    ceph_assert(m_trash_set_state == cls::rbd::TRASH_IMAGE_STATE_NORMAL);
    finish(m_ret_val < 0 ? m_ret_val : r);
  };
}

// 在删除尚未开始时收回已打开镜像的资源。
template <typename I>
void RemoveRequest<I>::close_image() {
  // 按 ID 发起时还没有打开镜像，可直接返回标记错误。
  if (m_image_ctx == nullptr) {
    finish(m_ret_val);
    return;
  }

  ldout(m_cct, 10) << dendl;

  // 等关闭完成再通知上层，避免调用方提前结束这次清理。
  auto ctx = create_context_callback<
      RemoveRequest<I>, &RemoveRequest<I>::handle_close_image>(this);
  // 由镜像关闭流程负责关闭已启用的独占锁及关联资源。
  m_image_ctx->state->close(ctx);
}

// 关闭回调只结束资源清理，不能改变首次状态写入的结果。
template <typename I>
void RemoveRequest<I>::handle_close_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 即便关闭报错也不再使用该镜像上下文。
  if (r < 0) {
    ldout(m_cct, 5) << "failed to close image:" << cpp_strerror(r) << dendl;
  }

  m_image_ctx = nullptr;
  // 将阻止删除开始的错误交回调用方。
  finish(m_ret_val);
}

// 镜像层负责独占锁和快照检查、裁剪数据、解除父子关系及清理对象映射。
template <typename I>
void RemoveRequest<I>::remove_image() {
  ldout(m_cct, 10) << dendl;

  // 两条入口汇入同一回调，由镜像删除结果决定回收站条目的去留。
  auto ctx = create_context_callback<
      RemoveRequest<I>, &RemoveRequest<I>::handle_remove_image>(this);
  // 解除克隆关系时可直接复用已打开的父镜像，后续关闭责任一并移交。
  if (m_image_ctx != nullptr) {
    // force 透传给删除检查，紧随的 true 让镜像层跳过原名对象和目录删除。
    auto req = librbd::image::RemoveRequest<I>::create(
        m_io_ctx, m_image_ctx, m_force, true, m_prog_ctx, m_op_work_queue, ctx);
    req->send();
  } else {
    // 原名可能已指向新镜像，传空名称让下层按 ID 打开并沿用回收站删除路径。
    auto req = librbd::image::RemoveRequest<I>::create(
        m_io_ctx, "", m_image_id, m_force, true, m_prog_ctx, m_op_work_queue,
        ctx);
    req->send();
  }
}

// 镜像层已负责关闭镜像，失败时本层只补偿回收站状态。
template <typename I>
void RemoveRequest<I>::handle_remove_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 例如仍有用户快照时下层返回 -ENOTEMPTY，需保留条目供以后重试。
  if (r < 0) {
    ldout(m_cct, 5) << "failed to remove image:" << cpp_strerror(r) << dendl;

    // 先保存主错误，后续状态写入的结果不能掩盖它。
    m_ret_val = r;
    // 只尝试将删除中改回正常，无法恢复下层已裁剪的数据。
    m_trash_set_state = cls::rbd::TRASH_IMAGE_STATE_NORMAL;
    m_trash_expect_state = cls::rbd::TRASH_IMAGE_STATE_REMOVING;
    // 交由状态回调结束请求，不能继续删除条目。
    set_state();
    return;
  }

  // 成功后只需保留 ID 来定位回收站键。
  m_image_ctx = nullptr;
  remove_trash_entry();
}

// 镜像删除成功后另行删除条目，两步之间可能留下尚未清理的记录。
template <typename I>
void RemoveRequest<I>::remove_trash_entry() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectWriteOperation op;
  // 对象类仅按 ID 移除对应键，此步不再比较状态。
  cls_client::trash_remove(&op, m_image_id);

  // 等条目删除回调到达后才完成整个请求。
  auto aio_comp = create_rados_callback<
      RemoveRequest<I>, &RemoveRequest<I>::handle_remove_trash_entry>(this);
  int r = m_io_ctx.aio_operate(RBD_TRASH, aio_comp, &op);
  ceph_assert(r == 0);
  // 提交成功即可释放本地引用，最终结果仍由回调接收。
  aio_comp->release();
}

// 以镜像删除结果为准，条目清理失败不会触发状态恢复。
template <typename I>
void RemoveRequest<I>::handle_remove_trash_entry(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 条目已不存在时静默收尾，其他错误只记录日志。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "error removing trash entry: " << cpp_strerror(r) << dendl;
  }

  // 即使条目仍残留，普通回收站 API 也会收到成功并尝试发送移除通知。
  finish(0);
}

// 将主操作结果交给等待者或上层异步请求。
template <typename I>
void RemoveRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  // 所有后续步骤均已结束，释放本请求，借用的队列和进度对象归调用方管理。
  delete this;
}

} // namespace trash
} // namespace librbd

template class librbd::trash::RemoveRequest<librbd::ImageCtx>;
