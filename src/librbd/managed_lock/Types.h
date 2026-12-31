// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MANAGED_LOCK_TYPES_H
#define CEPH_LIBRBD_MANAGED_LOCK_TYPES_H

#include "msg/msg_types.h"
#include <string>

namespace librbd {
namespace managed_lock {

// 一次查锁得到的持有者信息，破锁前用第二次查询核对目标。
struct Locker {
  // 客户端实体与原始 cookie 共同标识对象锁中的一条记录。
  entity_name_t entity;
  // 保留完整锁标识，空串表示取锁请求尚无可供破锁的目标。
  std::string cookie;
  // 旧格式的地址字符串，用于比对观察者和指定封禁地址。
  std::string address;
  // 从 cookie 提取的观察句柄，初始为零，供匹配 watcher.cookie。
  uint64_t handle = 0;

  // 默认构造的空记录也用于清除已失效的持有者信息。
  Locker() {
  }
  // 同时保存锁记录的键和观察者身份，供异步步骤按值传递。
  Locker(const entity_name_t& entity, const std::string &cookie,
         const std::string &address, uint64_t handle)
    : entity(entity), cookie(cookie), address(address), handle(handle) {
  }

  // 两次查询的四个字段都一致，才视为同一持有者记录。
  inline bool operator==(const Locker &rhs) const {
    return (entity == rhs.entity &&
            cookie == rhs.cookie &&
            address == rhs.address &&
            handle == rhs.handle);
  }
  // 任一字段变化都要求破锁流程放弃原目标。
  inline bool operator!=(const Locker &rhs) const {
    return !(*this == rhs);
  }
};

// ManagedLock 将模式转换为各请求的 exclusive 参数。
enum Mode {
  // 独占模式下，已有持有者会阻止另一客户端取锁。
  EXCLUSIVE,
  // 共享模式允许多个使用相同标签的共享持有者共存。
  SHARED
};


} // namespace managed_lock
} // namespace librbd

#endif // CEPH_LIBRBD_MANAGED_LOCK_TYPES_H
