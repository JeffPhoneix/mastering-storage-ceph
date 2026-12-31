// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_POOL_WATCHER_TYPES_H
#define CEPH_RBD_MIRROR_POOL_WATCHER_TYPES_H

#include "tools/rbd_mirror/Types.h"
#include <string>

namespace rbd {
namespace mirror {
namespace pool_watcher {

// 接收 PoolWatcher 合并目录清单和在途通知后算出的镜像成员变化。
struct Listener {
  // 允许通过监听接口析构具体实现。
  virtual ~Listener() {
  }

  // 观察者在锁外传入来源池的镜像 UUID，并允许监听者移走新增和移除集合。
  // 同一全局 ID 的池内 ID 改变时，旧条目列入移除集合，新条目列入新增集合。
  virtual void handle_update(const std::string &mirror_uuid,
                             ImageIds &&added_image_ids,
                             ImageIds &&removed_image_ids) = 0;
};

} // namespace pool_watcher
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_POOL_WATCHER_TYPES_H
