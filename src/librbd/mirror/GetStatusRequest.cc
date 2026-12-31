// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/GetStatusRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/mirror/GetInfoRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::GetStatusRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace mirror {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 预置本地站点的未知状态，供没有状态记录时返回。
template <typename I>
void GetStatusRequest<I>::send() {
  *m_mirror_image_status = cls::rbd::MirrorImageStatus(
    {{cls::rbd::MirrorImageSiteStatus::LOCAL_MIRROR_UUID,
      cls::rbd::MIRROR_IMAGE_STATUS_STATE_UNKNOWN, "status not found"}});

  // 先取得镜像登记和角色，确定是否需要查询站点状态。
  get_info();
}

// 借用调用者的输出位置接收登记和角色。
template <typename I>
void GetStatusRequest<I>::get_info() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  auto ctx = create_context_callback<
    GetStatusRequest<I>, &GetStatusRequest<I>::handle_get_info>(this);
  // 主站标识只供内部查询使用，状态查询另用全局映像标识。
  auto req = GetInfoRequest<I>::create(m_image_ctx, m_mirror_image,
                                       m_promotion_state,
                                       &m_primary_mirror_uuid, ctx);
  req->send();
}

// 仅对已启用的映像读取各站点上报的状态。
template <typename I>
void GetStatusRequest<I>::handle_get_info(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 登记查询失败直接传递给调用者，包括记录不存在。
  if (r < 0) {
    // 登记不存在时省略错误日志，返回码仍然保留。
    if (r != -ENOENT) {
      lderr(cct) << "failed to retrieve mirroring state: " << cpp_strerror(r)
                 << dendl;
    }
    finish(r);
    return;
  // 查询成功但尚未启用时保留默认未知状态并返回成功。
  } else if (m_mirror_image->state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
    finish(0);
    return;
  }

  // 已有可用的全局标识，再读取站点状态。
  get_status();
}

// 按跨站共享的映像标识查找状态记录。
template <typename I>
void GetStatusRequest<I>::get_status() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  librados::ObjectReadOperation op;
  // 使用登记中的全局标识作为状态查询键。
  cls_client::mirror_image_status_get_start(
    &op, m_mirror_image->global_image_id);

  librados::AioCompletion *comp = create_rados_callback<
    GetStatusRequest<I>, &GetStatusRequest<I>::handle_get_status>(this);
  // 提交镜像对象读取，响应由请求成员保存到回调执行。
  int r = m_image_ctx.md_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

// 区分缺少站点状态和无法解析状态数据。
template <typename I>
void GetStatusRequest<I>::handle_get_status(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 仅在读取成功后把响应解码到调用者的状态对象。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = cls_client::mirror_image_status_get_finish(&iter,
                                                   m_mirror_image_status);
  }

  // 此阶段允许状态缺失，其他读取或解码错误继续上报。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve mirror image status: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 无站点记录也成功完成，调用者仍可读取预置的未知状态。
  finish(0);
}

// 通知调用方读取输出后销毁查询请求。
template <typename I>
void GetStatusRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace mirror
} // namespace librbd

template class librbd::mirror::GetStatusRequest<librbd::ImageCtx>;
