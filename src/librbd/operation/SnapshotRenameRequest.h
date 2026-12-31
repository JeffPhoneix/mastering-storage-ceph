// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_SNAPSHOT_RENAME_REQUEST_H
#define CEPH_LIBRBD_OPERATION_SNAPSHOT_RENAME_REQUEST_H

#include "librbd/operation/Request.h"
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 按稳定的快照编号修改名称，日志另行保存可查到的原名。
template <typename ImageCtxT = ImageCtx>
class SnapshotRenameRequest : public Request<ImageCtxT> {
public:
  /**
   * Snap Rename goes through the following state machine:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * STATE_RENAME_SNAP
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   *
   */
  // 表示仅需一次头部修改的重命名阶段。
  enum State {
    // 从提交到完成均使用这一阶段标识。
    STATE_RENAME_SNAP
  };

  // 接收源快照编号和用户命名空间下的目标名称。
  SnapshotRenameRequest(ImageCtxT &image_ctx, Context *on_finish,
                        uint64_t snap_id, const std::string &snap_name);

  // 记录编号和新旧名称，找不到旧名时仍可构造事件。
  journal::Event create_event(uint64_t op_tid) const override;

protected:
  // 在基类安排好日志后发出重命名操作。
  void send_op() override;
  // 重名错误和其他头部结果均为终态。
  bool should_complete(int r) override;

private:
  // 源快照编号不随名称变化。
  uint64_t m_snap_id;
  // 保存新名称，供日志和实际修改共用。
  std::string m_snap_name;
  // 标记当前唯一的头部重命名阶段。
  State m_state;

  // 按旧版或新版头部协议编码同一重命名请求。
  void send_rename_snap();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::SnapshotRenameRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_SNAPSHOT_RENAME_REQUEST_H
