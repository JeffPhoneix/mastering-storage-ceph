// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_SET_FLAGS_REQUEST_H
#define CEPH_LIBRBD_IMAGE_SET_FLAGS_REQUEST_H

#include "include/buffer.h"
#include <map>
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 对 HEAD 和当前已知的每个快照分别修改镜像头中的标志。
template <typename ImageCtxT = ImageCtx>
class SetFlagsRequest {
public:
  // 分配一次性请求，调用方在发起后通过完成回调取得汇总结果。
  static SetFlagsRequest *create(ImageCtxT *image_ctx, uint64_t flags,
				 uint64_t mask, Context *on_finish) {
    return new SetFlagsRequest(image_ctx, flags, mask, on_finish);
  }

  // 异步提交所有版本的更新，部分成功时不撤销已写入的版本。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |   .  .  .
   *    v   v     .
   * SET_FLAGS    . (for every snapshot)
   *    |   .     .
   *    v   .  .  .
   * <finis>
   *
   * @endverbatim
   */

  // 保存本批版本共用的位值和掩码，版本列表到发送时才确定。
  SetFlagsRequest(ImageCtxT *image_ctx, uint64_t flags, uint64_t mask,
		  Context *on_finish);

  // 借用镜像的快照索引、元数据池上下文和头对象名。
  ImageCtxT *m_image_ctx;
  // 掩码选中位的目标值，传零可清除这些位。
  uint64_t m_flags;
  // 只允许改动置一的位，其余位沿用每个版本自己的旧值。
  uint64_t m_mask;
  // 所有子写结束后由回调适配器完成一次。
  Context *m_on_finish;

  // 在镜像锁内枚举版本并为每次写入登记子回调。
  void send_set_flags();
  // 保留汇总错误码并交还最终回调。
  Context *handle_set_flags(int *result);
};

} // namespace image
} // namespace librbd

extern template class librbd::image::SetFlagsRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_SET_FLAGS_REQUEST_H
