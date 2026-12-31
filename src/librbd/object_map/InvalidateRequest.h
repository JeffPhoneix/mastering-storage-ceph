// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_INVALIDATE_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_INVALIDATE_REQUEST_H

#include "include/int_types.h"
#include "librbd/AsyncRequest.h"

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 先禁止本客户端使用目标映射，再尝试把失效位写入镜像头。
template <typename ImageCtxT = ImageCtx>
class InvalidateRequest : public AsyncRequest<ImageCtxT> {
public:
  // 创建指定版本的失效请求，强制模式仍要求存在镜像监听器才能写盘。
  static InvalidateRequest* create(ImageCtxT &image_ctx, uint64_t snap_id,
                                   bool force, Context *on_finish);

  // 向异步基类登记完成通知，保存本次写入权限检查所需参数。
  InvalidateRequest(ImageCtxT &image_ctx, uint64_t snap_id, bool force,
                    Context *on_finish)
    : AsyncRequest<ImageCtxT>(image_ctx, on_finish),
      m_snap_id(snap_id), m_force(force) {
  }

  // 调用者须持有所有权锁和镜像写锁，短路结果也异步通知。
  void send() override;

protected:
  // 本地短路或头对象写入返回后均可结束。
  bool should_complete(int r) override;

private:
  // 选择 HEAD 的全局标志或某个快照自己的标志。
  uint64_t m_snap_id;
  // 为真时豁免 HEAD 独占锁持有者检查，不负责取得锁。
  bool m_force;
};

} // namespace object_map
} // namespace librbd

extern template class librbd::object_map::InvalidateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_INVALIDATE_REQUEST_H
