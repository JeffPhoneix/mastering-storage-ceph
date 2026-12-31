// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/RemoveImageStateRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/mirror/snapshot/Types.h"
#include "librbd/mirror/snapshot/Utils.h"

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::RemoveImageStateRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

using librbd::util::create_rados_callback;

// 删除前先读取对象总数，确定从哪个下标开始。
template <typename I>
void RemoveImageStateRequest<I>::send() {
  get_object_count();
}


// 状态头与正文前缀同在零号对象中。
template <typename I>
void RemoveImageStateRequest<I>::get_object_count() {
  CephContext *cct = m_image_ctx->cct;

  // 先按镜像和快照编号定位唯一携带计数的对象。
  auto oid = util::image_state_object_name(m_image_ctx, m_snap_id, 0);
  ldout(cct, 15) << oid << dendl;

  librados::ObjectReadOperation op;
  // 从字节偏移零读取整个对象，后续只解码头部。
  op.read(0, 0, &m_bl, nullptr);

  librados::AioCompletion *comp = create_rados_callback<
    RemoveImageStateRequest<I>,
    &RemoveImageStateRequest<I>::handle_get_object_count>(this);
  // 将读取结果保存在请求内，等待回调解析。
  int r = m_image_ctx->md_ctx.aio_operate(oid, comp, &op, nullptr);
  // 断言检查提交结果，释放本地引用不影响异步回调。
  ceph_assert(r == 0);
  comp->release();
}

// 根据零号对象确定倒序删除的起点。
template <typename I>
void RemoveImageStateRequest<I>::handle_get_object_count(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 初次读取缺失也原样上报，由外层快照删除请求容忍该错误。
  if (r < 0) {
    lderr(cct) << "failed to read image state object: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 已知至少读到了零号对象，先用一个对象作为解码失败时的后备值。
  ImageStateHeader header(1);
  auto iter = m_bl.cbegin();
  try {
    using ceph::decode;
    
    // 只取头部计数，不依赖镜像状态正文能否解码。
    decode(header, iter);
  } catch (const buffer::error &err) {
    lderr(cct) << "failed to decode image state object header" << dendl;
    // still try to remove it
  }

  // 即使头部给出零也至少尝试删除零号对象。
  m_object_count = header.object_count > 0 ? header.object_count : 1;

  // 从最后一片开始，保留计数供中途失败后重新读取。
  remove_object();
}

// 把剩余数量换算成当前要删除的零基下标。
template <typename I>
void RemoveImageStateRequest<I>::remove_object() {
  CephContext *cct = m_image_ctx->cct;

  // 先确认仍有对象，防止无符号计数下溢。
  ceph_assert(m_object_count > 0);
  m_object_count--;

  // 用递减后的下标构造对象名，最后一轮才指向头部。
  auto oid = util::image_state_object_name(m_image_ctx, m_snap_id,
                                           m_object_count);
  ldout(cct, 15) << oid << dendl;

  librados::ObjectWriteOperation op;
  // 删除整个状态分片，不修改镜像数据对象。
  op.remove();

  librados::AioCompletion *comp = create_rados_callback<
    RemoveImageStateRequest<I>,
    &RemoveImageStateRequest<I>::handle_remove_object>(this);
  // 当前删除完成后才会提交下一个更小的下标。
  int r = m_image_ctx->md_ctx.aio_operate(oid, comp, &op);
  // 提交方释放句柄引用，实际删除结果交给回调。
  ceph_assert(r == 0);
  comp->release();
}

// 判断当前分片是否已经消失以及是否仍有待删对象。
template <typename I>
void RemoveImageStateRequest<I>::handle_remove_object(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 重试时高下标对象可能已删，只有其他错误才中止清理。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to remove image state object: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 下标为零说明最后一个带头部的对象已处理。
  if (m_object_count == 0) {
    finish(0);
    return;
  }

  // 继续向低下标删除，直到处理完零号对象。
  remove_object();
}

// 完成状态对象清理，把后续编号释放交给外层。
template <typename I>
void RemoveImageStateRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 回调后销毁本请求，不再复用读取缓冲区。
  m_on_finish->complete(r);
  delete this;
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::RemoveImageStateRequest<librbd::ImageCtx>;
