// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_AUTOMATIC_POLICY_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_AUTOMATIC_POLICY_H

#include "librbd/exclusive_lock/Policy.h"

namespace librbd {

struct ImageCtx;

namespace exclusive_lock {

// 自动模式让需要锁的本地请求与其他客户端按需交接独占锁。
class AutomaticPolicy : public Policy {
public:
  // 绑定创建策略的镜像，实际让锁时再查当前锁实例。
  AutomaticPolicy(ImageCtx *image_ctx) : m_image_ctx(image_ctx) {
  }

  // 允许调度层为被拦下的 I/O 请求独占锁。
  bool may_auto_request_lock() override {
    return true;
  }

  // 普通和强制请求均可触发异步让锁。
  int lock_requested(bool force) override;

private:
  // 借用所属镜像，通过其所有权锁保护独占锁指针。
  ImageCtx *m_image_ctx;
};

} // namespace exclusive_lock
} // namespace librbd

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_AUTOMATIC_POLICY_H
