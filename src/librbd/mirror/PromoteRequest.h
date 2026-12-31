// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// PromoteRequest 在 send 后查询借用映像的登记和角色，完成回调返回后自行销毁。
// m_mirror_image 提供启用状态、模式和全局标识，m_primary_mirror_uuid 接收查询返回的主站标识。
// m_promotion_state 决定能否接管，m_force 只允许越过明确非主角色的限制。
// promote 按模式选择日志或快照实现，handle_promote 将后端结果经 finish 交给 m_on_finish。
#ifndef CEPH_LIBRBD_MIRROR_PROMOTE_REQUEST_H
#define CEPH_LIBRBD_MIRROR_PROMOTE_REQUEST_H

#include "cls/rbd/cls_rbd_types.h"
#include "librbd/mirror/Types.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {

template <typename ImageCtxT = librbd::ImageCtx>
class PromoteRequest {
public:
  static PromoteRequest *create(ImageCtxT &image_ctx, bool force,
                                Context *on_finish) {
    return new PromoteRequest(image_ctx, force, on_finish);
  }

  PromoteRequest(ImageCtxT &image_ctx, bool force, Context *on_finish)
    : m_image_ctx(image_ctx), m_force(force), m_on_finish(on_finish) {
  }

  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_INFO
   *    |
   *    v
   * GET_TAG_OWNER
   *    |
   *    v
   * PROMOTE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  ImageCtxT &m_image_ctx;
  bool m_force;
  Context *m_on_finish;

  cls::rbd::MirrorImage m_mirror_image;
  PromotionState m_promotion_state = PROMOTION_STATE_PRIMARY;
  std::string m_primary_mirror_uuid;

  void get_info();
  void handle_get_info(int r);

  void promote();
  void handle_promote(int r);

  void finish(int r);

};

} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::PromoteRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_PROMOTE_REQUEST_H
