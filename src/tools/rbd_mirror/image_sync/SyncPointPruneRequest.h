// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_SYNC_SYNC_POINT_PRUNE_REQUEST_H
#define RBD_MIRROR_IMAGE_SYNC_SYNC_POINT_PRUNE_REQUEST_H

#include "tools/rbd_mirror/image_sync/Types.h"
#include <list>
#include <string>

class Context;
namespace journal { class Journaler; }
namespace librbd { class ImageCtx; }
namespace librbd { namespace journal { struct MirrorPeerClientMeta; } }

namespace rbd {
namespace mirror {
namespace image_sync {

// 复制前清理不可续传的记录，复制后回收已完成区间不再使用的快照。
template <typename ImageCtxT = librbd::ImageCtx>
class SyncPointPruneRequest {
public:
  // 返回待发送的清理请求，结束时由请求自行释放。
  static SyncPointPruneRequest* create(
      ImageCtxT *remote_image_ctx,
      bool sync_complete,
      SyncPointHandler* sync_point_handler,
      Context *on_finish) {
    return new SyncPointPruneRequest(remote_image_ctx, sync_complete,
                                     sync_point_handler, on_finish);
  }

  // 完成模式要求已有队首同步点，恢复模式允许列表为空。
  SyncPointPruneRequest(
      ImageCtxT *remote_image_ctx,
      bool sync_complete,
      SyncPointHandler* sync_point_handler,
      Context *on_finish);

  // 先选出待删快照，删除和刷新成功后才更新同步点记录。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |    . . . . .
   *    |    .       .
   *    v    v       . (repeat if from snap
   * REMOVE_SNAP . . .  unused by other sync)
   *    |
   *    v
   * REFRESH_IMAGE
   *    |
   *    v
   * UPDATE_CLIENT
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用远端源镜像上下文，用于查找和删除用户快照。
  ImageCtxT *m_remote_image_ctx;
  // 真表示队首区间已复制完毕，假表示复制前检查能否续传。
  bool m_sync_complete;
  // 借用同一进度处理器读取旧列表并提交裁剪结果。
  SyncPointHandler* m_sync_point_handler;
  // 通知 ImageSync 继续复制或结束本轮同步的一次性回调。
  Context *m_on_finish;

  // 请求私有的同步点列表，保留原始顺序直到远端刷新成功。
  SyncPoints m_sync_points_copy;
  // 按删除顺序保存远端快照名，队首在删除回调到达前保持有效。
  std::list<std::string> m_snap_names;

  // 恢复检查发现队首缺少终点快照或带有起点时置位，提交前据此清空列表。
  bool m_invalid_master_sync_point = false;

  // 每次只删除队首快照，队列耗尽后转入刷新。
  void send_remove_snap();
  // 已不存在的快照按删除成功处理，其他错误中止本次清理。
  void handle_remove_snap(int r);

  // 在更新进度记录前重新读取远端镜像状态。
  void send_refresh_image();
  // 刷新失败时保留原进度记录并报告错误。
  void handle_refresh_image(int r);

  // 按调用模式裁剪列表，并把完成标志传给进度处理器。
  void send_update_sync_points();
  // 等待客户端元数据更新结果后再通知上层。
  void handle_update_sync_points(int r);

  // 将结果交还调用方并释放本次清理请求。
  void finish(int r);
};

} // namespace image_sync
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_sync::SyncPointPruneRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_SYNC_SYNC_POINT_PRUNE_REQUEST_H
