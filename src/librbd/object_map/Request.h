// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_REQUEST_H
#define CEPH_LIBRBD_OBJECT_MAP_REQUEST_H

#include "include/int_types.h"
#include "librbd/AsyncRequest.h"

class Context;

namespace librbd {

class ImageCtx;

namespace object_map {

// 统一映射写请求的成功收尾、超时策略和失败后的失效通知。
class Request : public AsyncRequest<> {
public:
  // 登记异步请求并固定目标版本，初始回调对应原始写操作。
  Request(ImageCtx &image_ctx, uint64_t snap_id, Context *on_finish)
    : AsyncRequest(image_ctx, on_finish), m_snap_id(snap_id),
      m_state(STATE_REQUEST)
  {
  }

  // 由派生类提交具体写入并把结果接回异步完成入口。
  void send() override = 0;

protected:
  // 失效标记所属的版本，CEPH_NOSNAP 指向 HEAD。
  const uint64_t m_snap_id;

  // 返回假表示还有失效操作在途，基类暂不能通知或删除请求。
  bool should_complete(int r) override;
  // 完成前按停留的阶段选择向调用方暴露的结果。
  int filter_return_code(int r) const override {
    // 未切到超时或失效阶段时，即使跳过了失效请求也返回成功。
    if (m_state == STATE_REQUEST) {
      // never propagate an error back to the caller
      return 0;
    }
    // 超时直接返回原错误，进入失效阶段后返回失效操作的结果。
    return r;
  }
  // 成功路径的内存更新钩子，默认无需更改本地映射。
  virtual void finish_request() {
  }

private:
  /**
   *              STATE_TIMEOUT --------\
   *                   ^                |
   *                   |                v
   * <start> ---> STATE_REQUEST ---> <finish>
   *                   |                ^
   *                   v                |
   *            STATE_INVALIDATE -------/
   */
  // 区分原写入回调、直接上报的超时和补救写入回调。
  enum State {
    // 等待派生类提交的映射更新。
    STATE_REQUEST,
    // 保留超时错误供返回码过滤器使用，不再发起操作。
    STATE_TIMEOUT,
    // 下一次完成由失效请求驱动。
    STATE_INVALIDATE
  };

  // 跨回调保存阶段，决定如何解释本次结果。
  State m_state;

  // 已失效或无法查标志时直接收尾，否则等待标志更新。
  bool invalidate();
};

} // namespace object_map
} // namespace librbd

#endif // CEPH_LIBRBD_OBJECT_MAP_REQUEST_H
