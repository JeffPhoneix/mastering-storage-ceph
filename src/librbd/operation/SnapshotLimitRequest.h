// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_SNAPSHOT_LIMIT_REQUEST_H
#define CEPH_LIBRBD_OPERATION_SNAPSHOT_LIMIT_REQUEST_H

#include "librbd/operation/Request.h"
#include <iosfwd>
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 通过一次头部操作改变镜像可保留的快照数量上限。
template <typename ImageCtxT = ImageCtx>
class SnapshotLimitRequest : public Request<ImageCtxT> {
public:
  // 接收目标数量，是否低于已有快照数由对象类判断。
  SnapshotLimitRequest(ImageCtxT &image_ctx, Context *on_finish,
		       uint64_t limit);

protected:
  // 基类完成可选的日志准备后再发起限制变更。
  void send_op() override;
  // 头部响应无论成败都结束本次请求。
  bool should_complete(int r) override;

  // 重放时使用提交时的上限值恢复限制。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::SnapLimitEvent(op_tid, m_snap_limit);
  }

private:
  // 单位为快照个数，无符号六十四位最大值表示撤销限制。
  uint64_t m_snap_limit;

  // 向元数据池提交限制变更并由通用完成入口收尾。
  void send_limit_snaps();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::SnapshotLimitRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_SNAPSHOT_LIMIT_REQUEST_H
