// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_STANDARD_POLICY_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_STANDARD_POLICY_H

#include "librbd/exclusive_lock/Policy.h"

namespace librbd {

struct ImageCtx;

namespace exclusive_lock {

// 显式独占模式由调用者控制取锁和让锁时机。
template <typename ImageCtxT = ImageCtx>
class StandardPolicy : public Policy {
public:
  // 保存所属镜像以核对通知到达时的锁状态。
  StandardPolicy(ImageCtxT* image_ctx) : m_image_ctx(image_ctx) {
  }

  // 缺锁的 I/O 应收到错误，不能代替调用者申请锁。
  bool may_auto_request_lock() override {
    return false;
  }

  // 即使对端指定强制请求也拒绝让锁。
  int lock_requested(bool force) override;

private:
  // 镜像拥有策略，策略只借用指针检查当前独占锁。
  ImageCtxT* m_image_ctx;
};

} // namespace exclusive_lock
} // namespace librbd

extern template class librbd::exclusive_lock::StandardPolicy<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_STANDARD_POLICY_H
