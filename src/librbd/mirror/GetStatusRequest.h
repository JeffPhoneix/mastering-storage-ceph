// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// GetStatusRequest 借用打开的映像，调用方需保留状态、镜像登记和角色输出至完成回调。
// send 预设本地站点状态未知，get_info 用 m_primary_mirror_uuid 暂存主站标识。
// 仅已启用的登记会触发 get_status，查询键为全局映像标识，响应暂存于 m_out_bl。
// 登记缺失会返回错误，站点状态缺失则保留默认值，finish 通知 m_on_finish 后释放请求。
#ifndef CEPH_LIBRBD_MIRROR_GET_STATUS_REQUEST_H
#define CEPH_LIBRBD_MIRROR_GET_STATUS_REQUEST_H

#include "include/buffer.h"
#include "librbd/mirror/Types.h"
#include <string>

struct Context;
namespace cls { namespace rbd { struct MirrorImage; } }
namespace cls { namespace rbd { struct MirrorImageStatus; } }

namespace librbd {

struct ImageCtx;

namespace mirror {

template <typename ImageCtxT = librbd::ImageCtx>
class GetStatusRequest {
public:
  static GetStatusRequest *create(ImageCtxT &image_ctx,
                                  cls::rbd::MirrorImageStatus *status,
                                  cls::rbd::MirrorImage *mirror_image,
                                  PromotionState *promotion_state,
                                  Context *on_finish) {
    return new GetStatusRequest(image_ctx, status, mirror_image,
                                promotion_state, on_finish);
  }

  GetStatusRequest(ImageCtxT &image_ctx, cls::rbd::MirrorImageStatus *status,
                   cls::rbd::MirrorImage *mirror_image,
                   PromotionState *promotion_state, Context *on_finish)
    : m_image_ctx(image_ctx), m_mirror_image_status(status),
      m_mirror_image(mirror_image), m_promotion_state(promotion_state),
      m_on_finish(on_finish) {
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
   * GET_STATUS
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  ImageCtxT &m_image_ctx;
  cls::rbd::MirrorImageStatus *m_mirror_image_status;
  cls::rbd::MirrorImage *m_mirror_image;
  PromotionState *m_promotion_state;
  Context *m_on_finish;

  bufferlist m_out_bl;
  std::string m_primary_mirror_uuid;

  void get_info();
  void handle_get_info(int r);

  void get_status();
  void handle_get_status(int r);

  void finish(int r);

};

} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::GetStatusRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_GET_STATUS_REQUEST_H

