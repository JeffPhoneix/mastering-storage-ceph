// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/AttachParentRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::AttachParentRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace image {

using util::create_rados_callback;

// 从新版父关系接口开始一次挂接。
template <typename I>
void AttachParentRequest<I>::send() {
  // 由同一写入入口承接初次提交和可能的兼容重试。
  attach_parent();
}

// 在子镜像头记录继承来源及从起点算起的重叠字节数。
template <typename I>
void AttachParentRequest<I>::attach_parent() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "parent_image_spec=" << m_parent_image_spec << dendl;

  librados::ObjectWriteOperation op;
  // 新接口能携带命名空间和替换旧关系的意图。
  if (!m_legacy_parent) {
    librbd::cls_client::parent_attach(&op, m_parent_image_spec,
                                      m_parent_overlap, m_reattach);
  } else {
    // 旧接口只传父规格和重叠长度，无法表达重挂。
    librbd::cls_client::set_parent(&op, m_parent_image_spec, m_parent_overlap);
  }

  // 两种写法共用应答处理，由请求状态区分当前尝试。
  auto aio_comp = create_rados_callback<
    AttachParentRequest<I>,
    &AttachParentRequest<I>::handle_attach_parent>(this);
  // 提交到子镜像的元数据池，父快照反向记录不在此次写入内。
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放本地句柄引用，最终状态从完成回调取得。
  aio_comp->release();
}

// 仅对旧服务端能够表达的普通挂接尝试一次降级。
template <typename I>
void AttachParentRequest<I>::handle_attach_parent(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 重挂不能丢失替换语义，旧接口失败也不能再次降级。
  if (!m_legacy_parent && r == -EOPNOTSUPP && !m_reattach) {
    // 父子同命名空间时允许省略显式命名空间。
    if (m_parent_image_spec.pool_namespace ==
          m_image_ctx.md_ctx.get_namespace()) {
      // 只修改请求保存的副本，保留调用方所传规格。
      m_parent_image_spec.pool_namespace = "";
    }
    // 原来就是空串的规格也能通过这一检查。
    if (m_parent_image_spec.pool_namespace.empty()) {
      ldout(cct, 10) << "retrying using legacy parent method" << dendl;
      // 先标记已降级，使下一次应答不再重试。
      m_legacy_parent = true;
      // 重新组装旧操作，结果交给下一次回调。
      attach_parent();
      return;
    }

    // namespaces require newer OSDs
    // 剩余非空命名空间无法编码，向上报告跨域错误。
    r = -EXDEV;
  }

  // 不能降级或重试失败时返回最终错误。
  if (r < 0) {
    lderr(cct) << "attach parent encountered an error: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 子头写入成功后，克隆流程才继续登记子项。
  finish(0);
}

// 将最后一次尝试的结果交还外层并释放请求。
template <typename I>
void AttachParentRequest<I>::finish(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::AttachParentRequest<librbd::ImageCtx>;
