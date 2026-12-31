// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_SNAPSHOT_UNPROTECT_REQUEST_H
#define CEPH_LIBRBD_OPERATION_SNAPSHOT_UNPROTECT_REQUEST_H

#include "librbd/operation/Request.h"
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// // 按名称定位父快照，跨池检查旧式克隆依赖后再解除保护。
template <typename ImageCtxT = ImageCtx>
class SnapshotUnprotectRequest : public Request<ImageCtxT> {
public:
  /**
   * Snap Unprotect goes through the following state machine:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * STATE_UNPROTECT_SNAP_START
   *    |
   *    v
   * STATE_SCAN_POOL_CHILDREN * * * * > STATE_UNPROTECT_SNAP_ROLLBACK
   *    |                                  |
   *    v                                  |
   * STATE_UNPROTECT_SNAP_FINISH           |
   *    |                                  |
   *    v                                  |
   * <finish> <----------------------------/
   *
   * @endverbatim
   *
   * If the unprotect operation needs to abort, the error path is followed
   * to rollback the unprotect in-progress status on the image.
   */
  // // 回调按刚完成的步骤推进，扫描和最终写入失败都可进入回滚。
  enum State {
    // // 等待镜像头记录正在解除保护。
    STATE_UNPROTECT_SNAP_START,
    // // 等待各候选池的子镜像索引查询汇合。
    STATE_SCAN_POOL_CHILDREN,
    // // 等待镜像头确认已解除保护。
    STATE_UNPROTECT_SNAP_FINISH,
    // // 等待恢复保护的尝试结束，随后返回最初的错误。
    STATE_UNPROTECT_SNAP_ROLLBACK
  };

  // // 复制快照标识，最终结果经基类交给调用方的完成上下文。
  SnapshotUnprotectRequest(ImageCtxT &image_ctx, Context *on_finish,
		           const cls::rbd::SnapshotNamespace &snap_namespace,
			   const std::string &snap_name);

protected:
  // // 在调用方持有所有权锁时发起首轮校验和写入。
  void send_op() override;
  // // 返回假表示已有后续步骤接管请求，基类暂不能销毁它。
  bool should_complete(int r) override;

  // // 回滚回调的结果不能替换触发回滚的错误。
  int filter_return_code(int r) const override {
    // // 负值只在首次失败时保存，即使恢复成功也要上报。
    if (m_ret_val < 0) {
      return m_ret_val;
    }
    // // 各阶段都未记录失败时统一报告成功。
    return 0;
  }

  // // 用操作事务号和原始快照名称构造可供日志重放的事件。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::SnapUnprotectEvent(op_tid, m_snap_namespace, m_snap_name);
  }

private:
  // // 快照命名空间与名称共同作为本地快照表的查找键。
  cls::rbd::SnapshotNamespace m_snap_namespace;
  // // 保存调用方传入的名称，供异步启动和记录日志使用。
  std::string m_snap_name;
  // // 发出异步操作前设置，供同一完成入口识别结果来源。
  State m_state;

  // // 零表示尚未失败，负值跨回滚步骤保留。
  int m_ret_val;
  // // 查名前为 CEPH_NOSNAP，查到后所有头更新都使用同一快照编号。
  uint64_t m_snap_id;

  // // 判断失败时是否还欠一次恢复保护的写入。
  bool should_complete_error();

  // // 将本地校验错误也转入异步完成路径。
  void send_unprotect_snap_start();
  // // 按池编号查询当前命名空间内引用该快照的子镜像。
  void send_scan_pool_children();
  // // 在扫描通过后提交解除保护的最终状态。
  void send_unprotect_snap_finish();
  // // 尝试撤销中间状态，失败时不递归回滚。
  void send_unprotect_snap_rollback();

  // // 返回零表示首笔头写入已提交，负值表示本地校验未通过。
  int verify_and_send_unprotect_snap_start();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::SnapshotUnprotectRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_SNAPSHOT_UNPROTECT_REQUEST_H
