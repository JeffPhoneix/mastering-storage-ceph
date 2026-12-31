// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/UnlockRequest.h"
#include "cls/lock/cls_lock_client.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::UnlockRequest: "

namespace librbd {
namespace object_map {

using util::create_rados_callback;

// 在解锁应答到达前保留镜像引用和关闭回调。
template <typename I>
UnlockRequest<I>::UnlockRequest(I &image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx), m_on_finish(on_finish) {
}

// 关闭流程已等待在途更新结束，这里只发起一次解锁。
template <typename I>
void UnlockRequest<I>::send() {
  send_unlock();
}

// 释放可写头对象映射上的对象类排他锁。
template <typename I>
void UnlockRequest<I>::send_unlock() {
  CephContext *cct = m_image_ctx.cct;
  // 快照映射关闭时跳过此请求，因此固定定位可写头。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, CEPH_NOSNAP));
  ldout(cct, 10) << this << " " << __func__ << ": oid=" << oid << dendl;

  librados::ObjectWriteOperation op;
  // 使用加锁时相同的锁名和空凭据，作用范围仅是该映射对象。
  rados::cls::lock::unlock(&op, RBD_LOCK_NAME, "");

  using klass = UnlockRequest<I>;
  // 适配器会用处理后的返回码通知关闭方，再销毁当前请求。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_unlock>(this);
  // 通过元数据池提交解锁，远端结果在回调中取得。
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op);
  ceph_assert(r == 0);
  // 释放本地完成句柄引用，解锁应答仍会触发回调。
  rados_completion->release();
}

// 记录需要关注的解锁失败，同时允许上层继续释放镜像资源。
template <typename I>
Context *UnlockRequest<I>::handle_unlock(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 对象或锁已不存在时无需告警，其他错误只记录而不重试。
  if (*ret_val < 0 && *ret_val != -ENOENT) {
    lderr(m_image_ctx.cct) << "failed to release object map lock: "
                           << cpp_strerror(*ret_val) << dendl;

  }

  // 所有异步解锁结果都转为成功，关闭成功不能证明远端解锁成功。
  *ret_val = 0;
  // 交回关闭上下文，由适配器发出通知，避免重复完成。
  return m_on_finish;
}

} // namespace object_map
} // namespace librbd

template class librbd::object_map::UnlockRequest<librbd::ImageCtx>;
