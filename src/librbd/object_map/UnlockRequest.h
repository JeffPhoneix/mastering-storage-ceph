// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_UNLOCK_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_UNLOCK_REQUEST_H

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 关闭可写头映射时释放其对象锁，镜像排他锁由外层另行释放。
template <typename ImageCtxT = ImageCtx>
class UnlockRequest {
public:
  // 为关闭流程分配一次性请求，完成适配器负责回收。
  static UnlockRequest *create(ImageCtxT &image_ctx, Context *on_finish) {
    return new UnlockRequest(image_ctx, on_finish);
  }

  // 借用镜像上下文并保存关闭流程的完成通知。
  UnlockRequest(ImageCtxT &image_ctx, Context *on_finish);

  // 调用方排空受跟踪的映射更新后再发起解锁。
  void send();

private:
  /**
   * @verbatim
   *
   * <start> ----> UNLOCK ----> <finish>
   *
   * @endverbatim
   */

  // 提供可写头对象名所需的镜像标识和元数据池连接。
  ImageCtxT &m_image_ctx;
  // 解锁应答到达后交还给适配器的关闭回调。
  Context *m_on_finish;

  // 向可写头映射对象提交解锁操作。
  void send_unlock();
  // 将应答归为成功，返回后续应通知的上下文。
  Context* handle_unlock(int *ret_val);
};

} // namespace object_map
} // namespace librbd

extern template class librbd::object_map::UnlockRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_UNLOCK_REQUEST_H
