// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_CREATE_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_CREATE_REQUEST_H

#include "include/buffer.h"
#include <map>
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 启用对象映射时，为当前可写版本（HEAD）和已有快照分别准备映射对象。
template <typename ImageCtxT = ImageCtx>
class CreateRequest {
public:
  // 分配一次性请求，调用方随后用 send 启动整批创建。
  static CreateRequest *create(ImageCtxT *image_ctx, Context *on_finish) {
    return new CreateRequest(image_ctx, on_finish);
  }

  // 先校验最大版本，再并发调整各版本的映射长度。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |         .  .  .
   *    v         v     .
   * OBJECT_MAP_RESIZE  . (for every snapshot)
   *    |         .     .
   *    v         .  .  .
   * <finis>
   *
   * @endverbatim
   */

  // 暂存镜像和完成通知，版本清单推迟到发送时采集。
  CreateRequest(ImageCtxT *image_ctx, Context *on_finish);

  // 借用镜像的条带布局、快照目录和元数据池连接。
  ImageCtxT *m_image_ctx;
  // 整批共用一个完成入口，参数不兼容时也通过它报错。
  Context *m_on_finish;

  // 首项 CEPH_NOSNAP 代表 HEAD，其余项是快照 ID。
  std::vector<uint64_t> m_snap_ids;

  // 在镜像锁内读取各版本字节数并登记聚合回调。
  void send_object_map_resize();
  // 把所有子操作汇总出的结果原样转交给启用特性的请求。
  Context *handle_object_map_resize(int *result);
};

} // namespace object_map
} // namespace librbd

extern template class librbd::object_map::CreateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_CREATE_REQUEST_H
