// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_POLICY_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_POLICY_H

namespace librbd {
namespace exclusive_lock {

// 独占锁已屏蔽管理请求时，策略可按操作类型决定是否例外放行。
enum OperationRequestType {
  // 普通管理操作和对端请求让锁都走这一类。
  OPERATION_REQUEST_TYPE_GENERAL           = 0,
  // 删除回收站命名空间中的快照时单独判定。
  OPERATION_REQUEST_TYPE_TRASH_SNAP_REMOVE = 1,
  // 镜像强制提升时创建孤立镜像快照的请求可单独放行。
  OPERATION_REQUEST_TYPE_FORCE_PROMOTION   = 2,
};

// 每个镜像分别决定本地能否自动取锁以及如何回应对端让锁请求。
struct Policy {
  // 镜像更换策略时可通过基类指针销毁旧实例。
  virtual ~Policy() {
  }

  // 返回真才允许需要独占锁的 I/O 自行触发取锁。
  virtual bool may_auto_request_lock() = 0;
  // 返回值写入对端应答，零只说明未拒绝，强制标志由具体策略解释。
  virtual int lock_requested(bool force) = 0;

  // 仅在锁已持有且请求被屏蔽时询问此例外。
  virtual bool accept_blocked_request(OperationRequestType) {
    // 默认所有类型都受屏蔽，沿用锁管理器记录的拒绝结果。
    return false;
  }
};

} // namespace exclusive_lock
} // namespace librbd

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_POLICY_H
