// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/MetadataRemoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::MetadataRemoveRequest: "

namespace librbd {
namespace operation {

// 由基类保管完成回调，请求自身保存待删除的键。
template <typename I>
MetadataRemoveRequest<I>::MetadataRemoveRequest(I &image_ctx,
                                                Context *on_finish,
                                                const std::string &key)
  : Request<I>(image_ctx, on_finish), m_key(key) {
}

// 操作入口已排除快照视图，直接发起镜像头修改。
template <typename I>
void MetadataRemoveRequest<I>::send_op() {
  send_metadata_remove();
}

// 删除只有一次异步写入，无需根据结果切换阶段。
template <typename I>
bool MetadataRemoveRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << " r=" << r << dendl;

  // 负值原样交回上层，失败路径跳过更新通知。
  if (r < 0) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }
  return true;
}

// 通过对象类方法删除单个元数据键。
template <typename I>
void MetadataRemoveRequest<I>::send_metadata_remove() {
  I &image_ctx = this->m_image_ctx;
  // 提交时要求持有本地所有权锁，日志场景的持锁资格由入口核验。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  librados::ObjectWriteOperation op;
  // 将键名编码进头对象操作，不删除镜像头本身。
  cls_client::metadata_remove(&op, m_key);

  // 将存储端完成事件接到请求基类的完成路径。
  librados::AioCompletion *comp = this->create_callback_completion();
  // 异步写入镜像头，返回值只反映是否成功提交。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, comp, &op);
  ceph_assert(r == 0);
  // 释放本地句柄引用后仍由回调报告删除结果。
  comp->release();
}

} // namespace operation
} // namespace librbd

template class librbd::operation::MetadataRemoveRequest<librbd::ImageCtx>;
