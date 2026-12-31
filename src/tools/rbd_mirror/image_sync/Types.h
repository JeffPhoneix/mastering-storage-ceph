// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_SYNC_TYPES_H
#define RBD_MIRROR_IMAGE_SYNC_TYPES_H

#include "cls/rbd/cls_rbd_types.h"
#include "librbd/Types.h"
#include <list>
#include <string>
#include <boost/optional.hpp>

struct Context;

namespace rbd {
namespace mirror {
namespace image_sync {

// 一个同步点记录远端复制区间和该区间内可以续传的位置。
struct SyncPoint {
  // 可选值区分尚无进度与已经复制完编号为零的对象。
  typedef boost::optional<uint64_t> ObjectNumber;

  // 新建同步点先留空两端名称，交给创建请求填写。
  SyncPoint() {
  }
  // 从日志客户端记录恢复同步点时，同时带回快照边界和对象进度。
  SyncPoint(const cls::rbd::SnapshotNamespace& snap_namespace,
            const std::string& snap_name,
            const std::string& from_snap_name,
            const ObjectNumber& object_number)
    : snap_namespace(snap_namespace), snap_name(snap_name),
      from_snap_name(from_snap_name), object_number(object_number) {
  }

  // 日志元数据保留命名空间，本模块创建和查找同步快照都使用用户命名空间。
  cls::rbd::SnapshotNamespace snap_namespace =
    {cls::rbd::UserSnapshotNamespace{}};
  // 复制终点在远端的快照名，复制前要据此查出快照编号。
  std::string snap_name;
  // 非空时指定增量复制的起始快照，首轮复制不指定基线。
  std::string from_snap_name;
  // 从零计数的最后一个连续完成的对象编号，深复制从下一对象续传。
  ObjectNumber object_number = boost::none;

  // 即使区间相同，对象进度不同也代表不同的同步状态。
  bool operator==(const SyncPoint& rhs) const {
    return (snap_namespace == rhs.snap_namespace &&
            snap_name == rhs.snap_name &&
            from_snap_name == rhs.from_snap_name &&
            object_number == rhs.object_number);
  }
};

// 队首是当前复制区间，后继可以引用队首的终点作为起点。
typedef std::list<SyncPoint> SyncPoints;

// ImageSync 通过此接口读写进度，日志镜像将其存入远端日志客户端元数据。
struct SyncPointHandler {
public:
  // 禁止复制处理器，调用方通过同一实例读写同步状态。
  SyncPointHandler(const SyncPointHandler&) = delete;
  // 禁止用另一个处理器覆盖当前实例的状态。
  SyncPointHandler& operator=(const SyncPointHandler&) = delete;

  // 允许通过接口指针析构具体的进度处理器。
  virtual ~SyncPointHandler() {}
  // 引导流程在镜像同步回调中通过状态构建器释放处理器。
  virtual void destroy() {
    delete this;
  }

  // 返回按复制顺序排列的副本，修改副本不会提交进度。
  virtual SyncPoints get_sync_points() const = 0;
  // 返回深复制维护的远端源快照编号到本地目标快照编号的映射副本。
  virtual librbd::SnapSeqs get_snap_seqs() const = 0;

  // 一并提交快照映射和同步点，以回调报告结果，日志实现仅在完成且列表为空时标记可重放。
  virtual void update_sync_points(const librbd::SnapSeqs& snap_seq,
                                  const SyncPoints& sync_points,
                                  bool sync_complete,
                                  Context* on_finish) = 0;

protected:
  // 由具体实现构造，创建和裁剪请求只借用接口。
  SyncPointHandler() {}
};

} // namespace image_sync
} // namespace mirror
} // namespace rbd

#endif // RBD_MIRROR_IMAGE_SYNC_TYPES_H
