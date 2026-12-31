// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_INSTANCES_TYPES_H
#define CEPH_RBD_MIRROR_INSTANCES_TYPES_H

#include <string>
#include <vector>

namespace rbd {
namespace mirror {
namespace instances {

// Instances 在工作队列中通知成员变动，调用监听器时不持有实例表锁。
struct Listener {
  // 每批只列出本次变动的 rbd-mirror 实例标识，回调返回后仍需使用时应自行复制。
  typedef std::vector<std::string> InstanceIds;

  // Instances 只持有监听器引用，所有在途通知结束后才能销毁监听器。
  virtual ~Listener() {
  }

  // 初始列表和心跳应答都可触发加入通知，派发前只保留仍处于 ADDING 的实例。
  virtual void handle_added(const InstanceIds& instance_ids) = 0;
  // 超时实例的移除操作整批成功后才通知，回调返回后 Instances 才从本地表中删去这些实例。
  virtual void handle_removed(const InstanceIds& instance_ids) = 0;
};

} // namespace instances
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_INSTANCES_TYPES_H
