// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_SNAPSHOT_PROTECT_REQUEST_H
#define CEPH_LIBRBD_OPERATION_SNAPSHOT_PROTECT_REQUEST_H

#include "librbd/operation/Request.h"
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 为支持分层的镜像设置快照保护状态，阻止直接删除受保护快照。
template <typename ImageCtxT = ImageCtx>
class SnapshotProtectRequest : public Request<ImageCtxT> {
public:
  /**
   * Snap Protect goes through the following state machine:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * STATE_PROTECT_SNAP
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   *
   */
  // 标识本请求唯一的保护操作阶段。
  enum State {
    // 本地校验和头部更新共用该阶段。
    STATE_PROTECT_SNAP
  };

  // 以命名空间与名称定位待保护快照，发送时再解析编号。
  SnapshotProtectRequest(ImageCtxT &image_ctx, Context *on_finish,
		         const cls::rbd::SnapshotNamespace &snap_namespace,
			 const std::string &snap_name);

protected:
  // 日志准备完成后进入保护校验。
  void send_op() override;
  // 本地错误和头部响应都由同一完成入口收尾。
  bool should_complete(int r) override;

  // 日志按命名空间与名称保存保护目标。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::SnapProtectEvent(op_tid, m_snap_namespace, m_snap_name);
  }

private:
  // 与名称共同构成快照索引键。
  cls::rbd::SnapshotNamespace m_snap_namespace;
  // 保存调用者指定的名称，供异步发送时重新查找。
  std::string m_snap_name;
  // 从构造到结束均处于单一保护阶段。
  State m_state;

  // 将立即校验失败转交异步完成队列。
  void send_protect_snap();

  // 返回零表示已提交，负值表示尚未安排头部回调。
  int verify_and_send_protect_snap();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::SnapshotProtectRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_SNAPSHOT_PROTECT_REQUEST_H
