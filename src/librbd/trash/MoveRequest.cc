// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/trash/MoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::trash::MoveRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace trash {

using util::create_context_callback;
using util::create_rados_callback;

// 普通移入时若成功打开镜像，上层会按需检查独占锁并在发送前关闭镜像。
template <typename I>
void MoveRequest<I>::send() {
  // 先登记再撤下原名，避免登记失败时丢失原有访问入口。
  trash_add();
}

// 仅提交回收站写入，后续两次删除各自独立完成。
template <typename I>
void MoveRequest<I>::trash_add() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectWriteOperation op;
  // 对象类用镜像 ID 构造键，值中保留原名和延迟删除期限。
  librbd::cls_client::trash_add(&op, m_image_id, m_trash_image_spec);

  // 写入结果由回调接收，提交返回零只说明请求已受理。
  auto aio_comp = create_rados_callback<
    MoveRequest<I>, &MoveRequest<I>::handle_trash_add>(this);
  int r = m_io_ctx.aio_operate(RBD_TRASH, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放提交方的完成对象引用，在途操作仍可触发回调。
  aio_comp->release();
}

// 判断是否已有回收站记录可供后续清理使用。
template <typename I>
void MoveRequest<I>::handle_trash_add(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 同一 ID 已有记录时不覆盖旧值，也不比较两次传入的名称或期限。
  if (r == -EEXIST) {
    ldout(m_cct, 10) << "previous unfinished deferred remove for image: "
                     << m_image_id << dendl;
  } else if (r < 0) {
    // 其他错误无法确认登记成功，本次不再删除名称对象和目录项。
    lderr(m_cct) << "failed to add image to trash: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 首次登记与重试都从本次传入的原名开始清理。
  remove_id();
}

// 从原名构造 ID 对象名，这次删除不校验对象里保存的 ID。
template <typename I>
void MoveRequest<I>::remove_id() {
  ldout(m_cct, 10) << dendl;

  // 等名称对象删除完成后再决定是否撤下目录映射。
  auto aio_comp = create_rados_callback<
    MoveRequest<I>, &MoveRequest<I>::handle_remove_id>(this);
  // 删除的是按名打开镜像时读取的对象，镜像头仍可按 ID 定位。
  int r = m_io_ctx.aio_remove(util::id_obj_name(m_trash_image_spec.name),
                              aio_comp);
  ceph_assert(r == 0);
  // 提交后交还本地引用，删除结果留给回调处理。
  aio_comp->release();
}

// 允许从名称对象已删除、目录尚未更新的中间状态继续。
template <typename I>
void MoveRequest<I>::handle_remove_id(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 其他错误立即上报，不撤销已写入的回收站记录。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to remove image id object: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 名称对象缺失也不能推断目录中的两个键已经删除。
  directory_remove();
}

// 最后清理共享目录中的名称到 ID 和 ID 到名称两条映射。
template <typename I>
void MoveRequest<I>::directory_remove() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectWriteOperation op;
  // 对象类核对两个方向，若读到的映射与参数不符则返回 -ESTALE。
  librbd::cls_client::dir_remove_image(&op, m_trash_image_spec.name,
                                       m_image_id);

  // 目录更新的实际结果决定本请求的最终返回值。
  auto aio_comp = create_rados_callback<
    MoveRequest<I>, &MoveRequest<I>::handle_directory_remove>(this);
  int r = m_io_ctx.aio_operate(RBD_DIRECTORY, aio_comp, &op);
  ceph_assert(r == 0);
  // 放下提交方引用，不等待目录操作完成。
  aio_comp->release();
}

// 归并目录删除结果，不回建此前删掉的名称对象。
template <typename I>
void MoveRequest<I>::handle_directory_remove(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 任一方向查键缺失都可能返回此码，这里按成功收尾，不再核查另一方向。
  if (r == -ENOENT) {
    r = 0;
  }
  // 映射冲突等错误原样传回，调用方可区分部分完成与成功。
  if (r < 0) {
    lderr(m_cct) << "failed to remove image from directory: " << cpp_strerror(r)
                 << dendl;
  }

  // 普通回收站 API 等待此结果后另行尝试将 MOVING 改为 NORMAL。
  finish(r);
}

// 各终止分支汇合于此，通知后不再发起新的对象操作。
template <typename I>
void MoveRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  // 回调链已结束，释放请求及其持有的条目副本。
  delete this;
}

} // namespace trash
} // namespace librbd

template class librbd::trash::MoveRequest<librbd::ImageCtx>;
