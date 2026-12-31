// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_TRANSIENT_POLICY_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_TRANSIENT_POLICY_H

#include "librbd/exclusive_lock/Policy.h"

namespace librbd {

struct ImageCtx;

namespace exclusive_lock {

// 短期显式持锁期间让对端等待当前持有者自行释放。
template <typename ImageCtxT = ImageCtx>
class TransientPolicy : public Policy {
public:
  // 将这次短期持锁策略关联到指定镜像。
  TransientPolicy(ImageCtxT* image_ctx) : m_image_ctx(image_ctx) {
  }

  // 短期锁释放后，本地 I/O 不能凭此策略重新取锁。
  bool may_auto_request_lock() override {
    return false;
  }

  // 接受等待请求，释放时机仍由当前持有者决定。
  int lock_requested(bool force) override;

private:
  // 借用镜像以检查让锁通知所针对的锁实例。
  ImageCtxT* m_image_ctx;
};

} // namespace exclusive_lock
} // namespace librbd

extern template class librbd::exclusive_lock::TransientPolicy<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_TRANSIENT_POLICY_H
