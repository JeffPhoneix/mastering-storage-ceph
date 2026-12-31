// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_REMOVE_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_REMOVE_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados.h" // for CEPH_NOSNAP
#include "common/bit_vector.hpp"
#include "librbd/AsyncRequest.h"

namespace librbd {
namespace object_map {

// 负责快照删除中的映射清理，并维护后继版本的快速差异信息。
class SnapshotRemoveRequest : public AsyncRequest<> {
public:
  /**
   * Snapshot rollback goes through the following state machine:
   *
   * @verbatim
   *
   * <start> -----------> STATE_LOAD_MAP ----\
   *    .                      *             |
   *    .                      * (error)     |
   *    . (invalid object map) v             |
   *    . . . > STATE_INVALIDATE_NEXT_MAP    |
   *    .                      |             |
   *    .                      |             |
   *    . (fast diff disabled) v             v
   *    . . . . . . . . . . > STATE_REMOVE_MAP
   *                                 |
   *                                 v
   *                             <finish>
   *
   * @endverbatim
   *
   * The _LOAD_MAP state is skipped if the fast diff feature is disabled.
   * If the fast diff feature is enabled and the snapshot is flagged as
   * invalid, the next snapshot / HEAD object mapis flagged as invalid;
   * otherwise, the state machine proceeds to remove the object map.
   */

  // 借用当前位图及其锁，由基类在清理结束时通知上层。
  SnapshotRemoveRequest(ImageCtx &image_ctx, ceph::shared_mutex* object_map_lock,
                        ceph::BitVector<2> *object_map, uint64_t snap_id,
                        Context *on_finish)
    : AsyncRequest(image_ctx, on_finish),
      m_object_map_lock(object_map_lock), m_object_map(*object_map),
      m_snap_id(snap_id), m_next_snap_id(CEPH_NOSNAP) {
  }

  // 调用方须持有所有权锁和镜像写锁，且待删快照仍在表中。
  void send() override;

protected:
  // 各阶段自行衔接，只有终止路径调用完成接口，因此无需继续调度。
  bool should_complete(int r) override {
    return true;
  }

private:
  // 由外层对象映射持有，独占时才能改写共享位图。
  ceph::shared_mutex* m_object_map_lock;
  // 当前打开版本的两位状态表，每个下标对应一个镜像对象。
  ceph::BitVector<2> &m_object_map;
  // 待删快照号，用于读取和最终删除源映射。
  uint64_t m_snap_id;
  // 相邻的较新快照号，无后继快照时用可写头标识。
  uint64_t m_next_snap_id;

  // 快速差异路径在发起读取前保存的源快照标志。
  uint64_t m_flags = 0;

  // 请求私有的源位图，供远端合并与本地修正共用。
  ceph::BitVector<2> m_snap_object_map;
  // 保存异步读取的编码响应，解码后才得到源位图。
  bufferlist m_out_bl;

  // 读取待删快照的对象映射。
  void load_map();
  // 解码源位图并区分重复删除和读取异常。
  void handle_load_map(int r);

  // 修正后继映射，源无效时改走失效路径。
  void remove_snapshot();
  // 检查后继合并结果，决定能否进入源对象清理。
  void handle_remove_snapshot(int r);

  // 请求将后继映射标为不可用。
  void invalidate_next_map();
  // 失效成功才继续删除，失败则结束请求。
  void handle_invalidate_next_map(int r);

  // 向元数据池提交源映射删除操作。
  void remove_map();
  // 接受源对象已不存在的结果并通知上层。
  void handle_remove_map(int r);

  // 在镜像锁内确定差异基准受影响的下一版本。
  void compute_next_snap_id();
  // 仅在当前可写头受影响时同步其内存状态。
  void update_object_map();
};

} // namespace object_map
} // namespace librbd

#endif // CEPH_LIBRBD_OBJECT_MAP_SNAPSHOT_REMOVE_REQUEST_H
