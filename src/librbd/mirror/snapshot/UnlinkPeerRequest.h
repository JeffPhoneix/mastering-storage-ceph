// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_UNLINK_PEER_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_UNLINK_PEER_REQUEST_H

#include "include/buffer.h"
#include "cls/rbd/cls_rbd_client.h"

#include <string>
#include <set>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 解除指定对端对镜像快照的依赖，条件允许时连同旧快照一起清理。
template <typename ImageCtxT = librbd::ImageCtx>
class UnlinkPeerRequest {
public:
  // 创建一次性请求，调用方在发送前须保证镜像上下文能存活到完成回调。
  static UnlinkPeerRequest *create(ImageCtxT *image_ctx, uint64_t snap_id,
                                   const std::string &mirror_peer_uuid,
                                   bool allow_remove, Context *on_finish) {
    return new UnlinkPeerRequest(image_ctx, snap_id, mirror_peer_uuid,
                                 allow_remove, on_finish);
  }

  // 保存快照编号和对端标识的副本，供刷新后重新判断。
  UnlinkPeerRequest(ImageCtxT *image_ctx, uint64_t snap_id,
                    const std::string &mirror_peer_uuid, bool allow_remove,
                    Context *on_finish)
    : m_image_ctx(image_ctx), m_snap_id(snap_id),
      m_mirror_peer_uuid(mirror_peer_uuid), m_allow_remove(allow_remove),
      m_on_finish(on_finish) {
  }

  // 启动检查，缓存已能判定结果时可能在返回前完成。
  void send();

private:
  /*
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * REFRESH_IMAGE <--------------------------\
   *    |                     ^ (not found    |
   *    |                     *  or last)     |
   *    |                     *               |
   *    |\---------------> UNLINK_PEER --> NOTIFY_UPDATE
   *    |   (not last peer or
   *    |    no newer mirror
   *    |    snap exists)
   *    |
   *    |\---------------> REMOVE_SNAPSHOT
   *    |   (last peer and    |
   *    |    newer mirror     |
   *    |    snap exists)     |
   *    |                     |
   *    |(peer not found)     |
   *    v                     |
   * <finish> <---------------/
   *
   * @endverbatim
   */

  // 借用目标镜像的快照表、元数据连接和快照操作接口。
  ImageCtxT *m_image_ctx;
  // 每次刷新后仍按同一编号查找，避免复用旧迭代器。
  uint64_t m_snap_id;
  // 只解除集合中与此标识相符的对端。
  std::string m_mirror_peer_uuid;
  // 控制是否可直接删除旧快照，收到最后一个对端的重试信号后可改为允许。
  bool m_allow_remove;
  // 所有终止路径共用的完成回调，在请求销毁后调用。
  Context *m_on_finish;

  // 重新载入镜像状态，以便复查快照及对端集合。
  void refresh_image();
  // 刷新失败即结束，成功才重新选择清理方式。
  void handle_refresh_image(int r);

  // 按快照类型、后继快照和剩余对端决定删除、解绑或直接完成。
  void unlink_peer();
  // 根据镜像头写入结果决定刷新重判、报错或通知观察者。
  void handle_unlink_peer(int r);

  // 向镜像头的观察者通报对端集合已改变。
  void notify_update();
  // 区分可容忍的通知失败和必须上报的错误。
  void handle_notify_update(int r);

  // 用锁内复制的命名空间和名称提交整份快照的删除请求。
  void remove_snapshot(const cls::rbd::SnapshotNamespace& snap_namespace,
                       const std::string& snap_name);
  // 删除时目标已消失也视为清理成功。
  void handle_remove_snapshot(int r);

  // 释放本请求后把最终状态交给调用者。
  void finish(int r);
};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::UnlinkPeerRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_UNLINK_PEER_REQUEST_H
