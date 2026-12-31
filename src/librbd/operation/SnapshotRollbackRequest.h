// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_SNAPSHOT_ROLLBACK_REQUEST_H
#define CEPH_LIBRBD_OPERATION_SNAPSHOT_ROLLBACK_REQUEST_H

#include "librbd/operation/Request.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/journal/Types.h"
#include <string>

class Context;

namespace librbd {

class ProgressContext;

namespace operation {

// 在阻写期间把当前镜像恢复到目标快照的大小、对象内容和映射状态。
template <typename ImageCtxT = ImageCtx>
class SnapshotRollbackRequest : public Request<ImageCtxT> {
public:
  /**
   * Snap Rollback goes through the following state machine:
   *
   * @verbatim
   *
   * <start> ---------\
   *                  |
   *                  v
   *            STATE_BLOCK_WRITES
   *                  |
   *                  v
   *            STATE_RESIZE_IMAGE (skip if resize not
   *                  |             required)
   *                  v
   *            STATE_GET_SNAP_OBJECT_MAP (skip if object)
   *                  |                    map disabled)
   *                  v
   *            STATE_ROLLBACK_OBJECT_MAP (skip if object
   *                  |                    map disabled)
   *                  v
   *            STATE_ROLLBACK_OBJECTS
   *                  |
   *                  v
   *            STATE_REFRESH_OBJECT_MAP  (skip if object
   *                  |                    map disabled)
   *                  v
   *            STATE_INVALIDATE_CACHE (skip if cache
   *                  |                 disabled)
   *                  v
   *              <finish>
   *
   * @endverbatim
   *
   * The _RESIZE_IMAGE state is skipped if the image doesn't need to be resized.
   * The _ROLLBACK_OBJECT_MAP state is skipped if the object map isn't enabled.
   * The _INVALIDATE_CACHE state is skipped if the cache isn't enabled.
   */

  // 调用者提供已解析的快照编号、原始字节数和对象进度接收者。
  SnapshotRollbackRequest(ImageCtxT &image_ctx, Context *on_finish,
			  const cls::rbd::SnapshotNamespace &snap_namespace,
                          const std::string &snap_name,
			  uint64_t snap_id,
                          uint64_t snap_size, ProgressContext &prog_ctx);
  // 无论在哪一阶段退出，都由析构释放阻写和请求持有的映射。
  ~SnapshotRollbackRequest() override;

protected:
  // 基类完成日志准备后才开始阻写。
  void send_op() override;
  // 分阶段回调负责推进，通用完成入口无需再判断中间状态。
  bool should_complete(int r) override {
    return true;
  }

  // 回滚日志以命名空间和名称记录目标快照。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::SnapRollbackEvent(op_tid, m_snap_namespace, m_snap_name);
  }

private:
  // 与名称一起标识日志中的目标快照。
  cls::rbd::SnapshotNamespace m_snap_namespace;
  // 保存快照名称以便重放时重新定位。
  std::string m_snap_name;
  // 数据对象回滚和快照映射读取共用的编号。
  uint64_t m_snap_id;
  // 快照记录的原始字节数，也是嵌套调容的目标。
  uint64_t m_snap_size;
  // 调容前当前版本覆盖的对象数，限制可用双映射跳过的范围。
  uint64_t m_head_num_objects;
  // 借用调用者的进度对象报告回滚对象序号。
  ProgressContext &m_prog_ctx;

  // 嵌套调容使用空进度接收者，避免混入对象回滚进度。
  NoOpProgressContext m_no_op_prog_ctx;

  // 发起阻写前置位，使失败退出也能配对解除。
  bool m_blocking_writes = false;
  // 交换前指向新载入的当前版本映射，交换后接管旧映射。
  decltype(ImageCtxT::object_map) m_object_map;
  // 可选的目标快照映射，仅供判断哪些对象可跳过。
  decltype(ImageCtxT::object_map) m_snap_object_map;

  // 在更改容量和对象数据前请求排空写入。
  void send_block_writes();
  // 阻写成功才允许比较并调整容量。
  Context *handle_block_writes(int *result);

  // 记录原对象范围，按需发起不单独写日志的调容。
  void send_resize_image();
  // 调容失败时终止后续对象回滚。
  Context *handle_resize_image(int *result);

  // 尝试载入可用于跳过空对象的快照映射。
  void send_get_snap_object_map();
  // 打开失败时放弃跳过优化，仍继续回滚。
  Context *handle_get_snap_object_map(int *result);

  // 若存在当前映射，先恢复其持久内容。
  void send_rollback_object_map();
  // 映射回滚失败时撤下本地旧映射。
  Context *handle_rollback_object_map(int *result);

  // 按调容后的对象范围限并发执行数据回滚。
  void send_rollback_objects();
  // 汇总取消或失败结果，成功才重新载入映射。
  Context *handle_rollback_objects(int *result);

  // 为回滚后的当前版本创建独立的映射实例。
  Context *send_refresh_object_map();
  // 载入失败时避免继续使用回滚前的映射。
  Context *handle_refresh_object_map(int *result);

  // 切换映射后使旧数据缓存失效。
  Context *send_invalidate_cache();
  // 用缓存清理结果进入日志收尾。
  Context *handle_invalidate_cache(int *result);

  // 在镜像写锁内把候选映射与镜像持有的映射交换。
  void apply();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::SnapshotRollbackRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_SNAPSHOT_ROLLBACK_REQUEST_H
