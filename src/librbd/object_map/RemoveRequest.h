// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_REMOVE_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_REMOVE_REQUEST_H

#include "include/buffer.h"
#include "common/ceph_mutex.h"
#include <map>
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 关闭对象映射特性时并发删除各版本的映射元数据。
template <typename ImageCtxT = ImageCtx>
class RemoveRequest {
public:
  // 创建一次性删除请求，完成通知由最后一个子回调交付。
  static RemoveRequest *create(ImageCtxT *image_ctx, Context *on_finish) {
    return new RemoveRequest(image_ctx, on_finish);
  }

  // 启动整批删除，包括没有任何快照时的 HEAD。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |          .  .  .
   *    v          v     .
   * REMOVE_OBJECT_MAP   . (for every snapshot)
   *    |          .     .
   *    v          .  .  .
   * <finis>
   *
   * @endverbatim
   */

  // 绑定待清理的镜像和禁用特性的后续步骤。
  RemoveRequest(ImageCtxT *image_ctx, Context *on_finish);

  // 借用镜像的快照目录和元数据池连接。
  ImageCtxT *m_image_ctx;
  // 收齐删除结果后才允许上层继续设置特性位。
  Context *m_on_finish;

  // 零表示尚无实质错误，否则保存最近记下的非 ENOENT 负值。
  int m_error_result = 0;
  // 已登记而尚未在回调中扣减的删除操作数。
  int m_ref_counter = 0;
  // 串行化整批登记和回调记账，保护计数与错误码。
  mutable ceph::mutex m_lock =
    ceph::make_mutex("object_map::RemoveRequest::m_lock");

  // 枚举版本并向每个映射对象提交一次删除。
  void send_remove_object_map();
  // 非末次返回空指针，末次选定整批返回码并交出完成通知。
  Context *handle_remove_object_map(int *result);
};

} // namespace object_map
} // namespace librbd

extern template class librbd::object_map::RemoveRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_REMOVE_REQUEST_H
