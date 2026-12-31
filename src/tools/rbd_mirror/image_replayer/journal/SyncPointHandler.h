// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_SYNC_POINT_HANDLER_H
#define RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_SYNC_POINT_HANDLER_H

#include "tools/rbd_mirror/image_sync/Types.h"
#include "librbd/journal/Types.h"

struct Context;
namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

template <typename> class StateBuilder;

// 在映像复制进度与远端日志客户端元数据之间转换。
template <typename ImageCtxT>
class SyncPointHandler : public image_sync::SyncPointHandler {
public:
  // 一个同步点描述快照范围和可选的对象进度。
  using SyncPoint = image_sync::SyncPoint;
  // 同步点按复制流程给出的顺序保留。
  using SyncPoints = image_sync::SyncPoints;

  // 由状态构造器创建，供本轮基础同步使用。
  static SyncPointHandler* create(StateBuilder<ImageCtxT>* state_builder) {
    return new SyncPointHandler(state_builder);
  }
  // 以当前客户端记录初始化工作副本。
  SyncPointHandler(StateBuilder<ImageCtxT>* state_builder);

  // 返回工作副本中的同步点，供选择复制范围和续传位置。
  SyncPoints get_sync_points() const override;
  // 返回远端快照编号到本地编号的映射副本。
  librbd::SnapSeqs get_snap_seqs() const override;

  // 整批替换进度，只有确认同步结束且无剩余点才切换阶段。
  void update_sync_points(const librbd::SnapSeqs& snap_seqs,
                          const SyncPoints& sync_points,
                          bool sync_complete,
                          Context* on_finish) override;

private:
  // 借用共享状态取得远端句柄并发布成功的更新。
  StateBuilder<ImageCtxT>* m_state_builder;

  // 读接口直接使用此副本，写入失败不会自动回滚它。
  librbd::journal::MirrorPeerClientMeta m_client_meta_copy;

  // 将远端结果传给同步流程，成功时更新共享映射和同步点。
  void handle_update_sync_points(int r, Context* on_finish);

};

} // namespace journal
} // namespace image_sync
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::journal::SyncPointHandler<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_SYNC_POINT_HANDLER_H
