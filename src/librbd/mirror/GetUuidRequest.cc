// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/GetUuidRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::GetUuidRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {

using librbd::util::create_rados_callback;

// 为池级镜像标识查询建立独立的访问上下文。
template <typename I>
GetUuidRequest<I>::GetUuidRequest(
    librados::IoCtx& io_ctx, std::string* mirror_uuid, Context* on_finish)
  : m_mirror_uuid(mirror_uuid), m_on_finish(on_finish),
    m_cct(reinterpret_cast<CephContext*>(io_ctx.cct())) {
  // 复制上下文后再切换命名空间，避免影响调用方后续操作。
  m_io_ctx.dup(io_ctx);
  // 池级镜像标识存放在默认命名空间。
  m_io_ctx.set_namespace("");
}

// 从默认命名空间的镜像对象读取池标识。
template <typename I>
void GetUuidRequest<I>::send() {
  get_mirror_uuid();
}

// 构造异步查询并将响应保留到完成回调。
template <typename I>
void GetUuidRequest<I>::get_mirror_uuid() {
  ldout(m_cct, 20) << dendl;

  librados::ObjectReadOperation op;
  // 此处查询池的镜像标识，无需提供具体映像编号。
  librbd::cls_client::mirror_uuid_get_start(&op);

  auto aio_comp = create_rados_callback<
    GetUuidRequest<I>, &GetUuidRequest<I>::handle_get_mirror_uuid>(this);
  // 提交成功后释放本地完成对象引用，读取结果由回调检查。
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 将空标识与缺少记录统一为未找到。
template <typename I>
void GetUuidRequest<I>::handle_get_mirror_uuid(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 读取成功才解码到调用者提供的字符串。
  if (r >= 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_uuid_get_finish(&it, m_mirror_uuid);
    // 即使解码成功，空字符串也不代表有效的池标识。
    if (r >= 0 && m_mirror_uuid->empty()) {
      r = -ENOENT;
    }
  }

  // 所有错误路径都清空输出，避免沿用上一次查询结果。
  if (r < 0) {
    // 缺少标识与其他错误分开记录，仍向调用者返回原错误。
    if (r == -ENOENT) {
      ldout(m_cct, 5) << "mirror uuid missing" << dendl;
    } else {
      lderr(m_cct) << "failed to retrieve mirror uuid: " << cpp_strerror(r)
                   << dendl;
    }
    // 清除可能残留的旧值或部分解码结果。
    *m_mirror_uuid = "";
  }

  finish(r);
}

// 输出确定后完成调用者回调并释放查询请求。
template <typename I>
void GetUuidRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace mirror
} // namespace librbd

template class librbd::mirror::GetUuidRequest<librbd::ImageCtx>;
