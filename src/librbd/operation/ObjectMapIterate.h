// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_OBJECT_MAP_ITERATE_H
#define CEPH_LIBRBD_OPERATION_OBJECT_MAP_ITERATE_H

#include <iostream>
#include <atomic>

#include "include/int_types.h"
#include "include/rbd/object_map_types.h"
#include "librbd/AsyncRequest.h"

namespace librbd {

class ImageCtx;
class ProgressContext;

namespace operation {

// 差异回调接收对象号、映射旧值和推导值，返回真要求整张映射失效。
template <typename ImageCtxT = ImageCtx>
using ObjectIterateWork = bool(*)(ImageCtxT &image_ctx,
				  uint64_t object_no,
				  uint8_t current_state,
				  uint8_t new_state);

// 从数据对象的快照版本推导状态，供检查和重建共用。
template <typename ImageCtxT = ImageCtx>
class ObjectMapIterateRequest : public AsyncRequest<ImageCtxT> {
public:
  // 由调用者注入差异处理策略，遍历器负责汇总并发结果。
  ObjectMapIterateRequest(ImageCtxT &image_ctx, Context *on_finish,
			  ProgressContext &prog_ctx,
			  ObjectIterateWork<ImageCtxT> handle_mismatch)
    : AsyncRequest<ImageCtxT>(image_ctx, on_finish), m_image_ctx(image_ctx),
    m_prog_ctx(prog_ctx), m_handle_mismatch(handle_mismatch)
  {
  }

  // 数据池可用才会启动逐对象查询。
  void send() override;

protected:
  // 扫描结束后按汇总标记决定是否追加失效请求。
  bool should_complete(int r) override;

private:
  // 区分对象批次完成和失效操作完成。
  enum State {
    // 遍历当前镜像版本覆盖的对象。
    STATE_VERIFY_OBJECTS,
    // 等待当前版本的无效标志更新。
    STATE_INVALIDATE_OBJECT_MAP
  };

  // 借用镜像上下文读取快照、布局和映射。
  ImageCtxT &m_image_ctx;
  // 由调度器按派发对象号汇报进度。
  ProgressContext &m_prog_ctx;
  // 只在实际状态与映射项不一致时调用。
  ObjectIterateWork<ImageCtxT> m_handle_mismatch;
  // 所有对象共享的原子标志，任一回调置位后保留到汇总。
  std::atomic_flag m_invalidate = ATOMIC_FLAG_INIT;
  // 初始等待对象核验，发起失效前切换阶段。
  State m_state = STATE_VERIFY_OBJECTS;

  // 固定本轮快照编号和对象上界再并发派发。
  void send_verify_objects();
  // 请求将当前版本的映射标记为不可信。
  void send_invalidate_object_map();

  // 可考虑队首调整目标的大小查询，本轮派发直接使用镜像上下文。
  uint64_t get_image_size() const;
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::ObjectMapIterateRequest<librbd::ImageCtx>;

#endif
