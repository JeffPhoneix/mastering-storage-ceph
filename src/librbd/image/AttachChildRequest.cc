// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/AttachChildRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/image/RefreshRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::AttachChildRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace image {

using util::create_context_callback;
using util::create_rados_callback;

// 借用三份镜像上下文，复制新旧快照编号供异步阶段使用。
template <typename I>
AttachChildRequest<I>::AttachChildRequest(
    I *image_ctx, I *parent_image_ctx, const librados::snap_t &parent_snap_id,
    I *old_parent_image_ctx, const librados::snap_t &old_parent_snap_id,
    uint32_t clone_format, Context* on_finish)
    : m_image_ctx(image_ctx), m_parent_image_ctx(parent_image_ctx),
      m_parent_snap_id(parent_snap_id),
      m_old_parent_image_ctx(old_parent_image_ctx),
      m_old_parent_snap_id(old_parent_snap_id), m_clone_format(clone_format),
      m_on_finish(on_finish), m_cct(m_image_ctx->cct) {
}

// 按克隆格式选择反向记录的存放位置。
template <typename I>
void AttachChildRequest<I>::send() {
  // 旧格式直接登记共享索引，新格式先标记子镜像头。
  if (m_clone_format == 1) {
    v1_add_child();
  } else {
    v2_set_op_feature();
  }
}

// 将子镜像编号加入旧格式父快照对应的集合。
template <typename I>
void AttachChildRequest<I>::v1_add_child() {
  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 旧索引键以空命名空间编码父池、镜像和快照编号。
  cls_client::add_child(&op, {m_parent_image_ctx->md_ctx.get_id(), "",
                              m_parent_image_ctx->id,
                              m_parent_snap_id}, m_image_ctx->id);

  using klass = AttachChildRequest<I>;
  // 写完成后再判断是否需要检查保护状态。
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_v1_add_child>(this);
  // 在子镜像元数据池提交索引写，返回零仅表示已受理。
  int r = m_image_ctx->md_ctx.aio_operate(RBD_CHILDREN, comp, &op);
  ceph_assert(r == 0);
  // 放掉本地完成句柄引用，异步操作仍会触发回调。
  comp->release();
}

// 区分重挂时的重复登记和新建时的冲突。
template <typename I>
void AttachChildRequest<I>::handle_v1_add_child(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    // 重挂可能在写入新端后中断，重试仍需检查保护并清理旧端。
    if (r == -EEXIST && m_old_parent_image_ctx != nullptr) {
      ldout(m_cct, 5) << "child already exists" << dendl;
    } else {
      lderr(m_cct) << "couldn't add child: " << cpp_strerror(r) << dendl;
      // 其他错误交给上层，保留原父快照记录。
      finish(r);
      return;
    }
  }

  // 登记前看到的保护状态可能已经过期，写完再刷新。
  v1_refresh();
}

// 重新载入目标父镜像，供回调核对快照表。
template <typename I>
void AttachChildRequest<I>::v1_refresh() {
  ldout(m_cct, 15) << dendl;

  using klass = AttachChildRequest<I>;
  // 此次刷新不处于获取锁阶段，也不跳过父链打开。
  RefreshRequest<I> *req = RefreshRequest<I>::create(
      *m_parent_image_ctx, false, false,
      create_context_callback<klass, &klass::handle_v1_refresh>(this));
  // 刷新异步完成后才可读取更新后的保护状态。
  req->send();
}

// 将刷新失败、快照消失和保护失效统一报告为无效父快照。
template <typename I>
void AttachChildRequest<I>::handle_v1_refresh(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  bool snap_protected = false;
  // 仅在刷新成功后使用本地快照信息。
  if (r == 0) {
    // 共享锁覆盖快照查找和保护状态读取，避免刷新替换表项。
    std::shared_lock image_locker{m_parent_image_ctx->image_lock};
    // 按登记时的编号检查，只有完全受保护才返回真。
    r = m_parent_image_ctx->is_snap_protected(m_parent_snap_id,
                                              &snap_protected);
  }

  // 无法确认保护时停止，此处不回删已写入的新索引项。
  if (r < 0 || !snap_protected) {
    lderr(m_cct) << "validate protected failed" << dendl;
    finish(-EINVAL);
    return;
  }

  // 离开读锁范围后才进入原关系清理。
  v1_remove_child_from_old_parent();
}

// 从子池共享索引移除迁移前的关联。
template <typename I>
void AttachChildRequest<I>::v1_remove_child_from_old_parent() {
  // 普通克隆没有旧端，保护检查通过即可成功。
  if (m_old_parent_image_ctx == nullptr) {
    finish(0);
    return;
  }

  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 这里从旧父上下文取命名空间，配合原快照编号定位旧键。
  cls_client::remove_child(&op, {m_old_parent_image_ctx->md_ctx.get_id(),
                                 m_old_parent_image_ctx->md_ctx.get_namespace(),
                                 m_old_parent_image_ctx->id,
                                 m_old_parent_snap_id}, m_image_ctx->id);

  using klass = AttachChildRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
      klass, &klass::handle_v1_remove_child_from_old_parent>(this);
  // 仍向子池提交，旧父镜像只提供索引键。
  int r = m_image_ctx->md_ctx.aio_operate(RBD_CHILDREN, comp, &op);
  ceph_assert(r == 0);
  // 释放提交方引用，删除结果由完成回调接收。
  comp->release();
}

// 将旧索引项已不存在视为解除成功。
template <typename I>
void AttachChildRequest<I>::handle_v1_remove_child_from_old_parent(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 其余错误上报，此时新映射已登记。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "couldn't remove child: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  finish(0);
}

// 在修改父快照之前标记子镜像使用新版克隆协议。
template <typename I>
void AttachChildRequest<I>::v2_set_op_feature() {
  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 值与掩码使用同一位，保留其他操作特性。
  cls_client::op_features_set(&op, RBD_OPERATION_FEATURE_CLONE_CHILD,
                              RBD_OPERATION_FEATURE_CLONE_CHILD);

  using klass = AttachChildRequest<I>;
  auto aio_comp = create_rados_callback<
      klass, &klass::handle_v2_set_op_feature>(this);
  // 先写子镜像头，后续解除关系时将据此选择协议。
  int r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, aio_comp,
                                          &op);
  ceph_assert(r == 0);
  // 释放本地引用，等待特性写入结果。
  aio_comp->release();
}

// 以子镜像头更新成功为登记父端的前提。
template <typename I>
void AttachChildRequest<I>::handle_v2_set_op_feature(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 标记失败时不向父快照增加子项。
  if (r < 0) {
    lderr(m_cct) << "failed to enable clone v2: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 现在开始写入父端反向记录。
  v2_child_attach();
}

// 把子镜像加入新版父快照的子项集合。
template <typename I>
void AttachChildRequest<I>::v2_child_attach() {
  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 快照编号选定集合，池、命名空间和镜像编号共同标识子项。
  cls_client::child_attach(&op, m_parent_snap_id,
                           {m_image_ctx->md_ctx.get_id(),
                            m_image_ctx->md_ctx.get_namespace(),
                            m_image_ctx->id});

  using klass = AttachChildRequest<I>;
  auto aio_comp = create_rados_callback<
      klass, &klass::handle_v2_child_attach>(this);
  // 使用父池上下文写父镜像头，与子头写分开完成。
  int r = m_parent_image_ctx->md_ctx.aio_operate(m_parent_image_ctx->header_oid,
                                                 aio_comp, &op);
  ceph_assert(r == 0);
  // 本地释放句柄后由父端完成回调推进。
  aio_comp->release();
}

// 判断登记结果是否允许继续清理原父快照。
template <typename I>
void AttachChildRequest<I>::handle_v2_child_attach(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    // 仅重挂允许目标已登记，普通克隆仍要报告冲突。
    if (r == -EEXIST && m_old_parent_image_ctx != nullptr) {
      ldout(m_cct, 5) << "child already exists" << dendl;
    } else {
      lderr(m_cct) << "failed to attach child image: " << cpp_strerror(r)
                   << dendl;
      // 失败时保留旧关系，此处也不清除子头特性位。
      finish(r);
      return;
    }
  }

  // 确认新端记录存在后再移除原关联。
  v2_child_detach_from_old_parent();
}

// 在新版重挂的最后一步解除旧父快照的反向关系。
template <typename I>
void AttachChildRequest<I>::v2_child_detach_from_old_parent() {
  // 新建克隆无需再发一次父头写入。
  if (m_old_parent_image_ctx == nullptr) {
    finish(0);
    return;
  }

  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 子镜像身份不变，改用旧父快照编号定位待删项。
  cls_client::child_detach(&op, m_old_parent_snap_id,
                           {m_image_ctx->md_ctx.get_id(),
                            m_image_ctx->md_ctx.get_namespace(),
                            m_image_ctx->id});

  using klass = AttachChildRequest<I>;
  auto aio_comp = create_rados_callback<
      klass, &klass::handle_v2_child_detach_from_old_parent>(this);
  // 请求发往旧父镜像头，等待其独立返回。
  int r = m_old_parent_image_ctx->md_ctx.aio_operate(
      m_old_parent_image_ctx->header_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 提交方释放句柄引用，不能据此判定旧项已删除。
  aio_comp->release();
}

// 汇报重挂最后一次写入的结果。
template <typename I>
void AttachChildRequest<I>::handle_v2_child_detach_from_old_parent(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 旧项缺失符合目标状态，其他错误意味着旧端清理未确认。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to detach child image: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  finish(0);
}

// 先通知外层流程，再销毁本次登记请求。
template <typename I>
void AttachChildRequest<I>::finish(int r) {
  ldout(m_cct, 5) << "r=" << r << dendl;

  // 回调可能启动失败清理，此后不再访问镜像。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::AttachChildRequest<librbd::ImageCtx>;
