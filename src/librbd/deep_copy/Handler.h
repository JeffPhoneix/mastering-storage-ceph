// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_HANDLER_H
#define CEPH_LIBRBD_DEEP_COPY_HANDLER_H

#include "include/int_types.h"
#include "include/rbd/librbd.hpp"

namespace librbd {
namespace deep_copy {

// 将单次读取的字节统计和整幅镜像的连续复制进度分开通知。
struct Handler {
  // 允许派生处理器通过基类析构，复制请求只借用处理器。
  virtual ~Handler() {}

  // 每个成功读回的缓冲区按实际字节数上报，多个对象可并行回调。
  virtual void handle_read(uint64_t bytes_read) = 0;

  // 进度按已连续完成的对象数和目标对象总数表示，调度器不检查返回值。
  virtual int update_progress(uint64_t object_number,
                              uint64_t object_count) = 0;
};

// 为无需统计的调用方提供默认实现，也允许只覆盖一种通知。
struct NoOpHandler : public Handler {
  // 丢弃读流量，避免要求调用方维护字节计数。
  void handle_read(uint64_t bytes_read) override {
  }

  // 忽略进度并返回成功。
  int update_progress(uint64_t object_number,
                      uint64_t object_count) override {
    return 0;
  }
};

// 将对象进度转发给公开接口，沿用基类的空读回调。
class ProgressHandler : public NoOpHandler {
public:
  // 调用方须让进度上下文存活到复制结束。
  ProgressHandler(ProgressContext* progress_ctx)
    : m_progress_ctx(progress_ctx) {
  }

  // 原样传递对象计数和上下文返回码，不换算为字节。
  int update_progress(uint64_t object_number,
                      uint64_t object_count) override {
    return m_progress_ctx->update_progress(object_number, object_count);
  }

private:
  // 保存外部进度接收者，回调时直接解引用。
  librbd::ProgressContext* m_progress_ctx;
};

} // namespace deep_copy
} // namespace librbd

#endif // CEPH_LIBRBD_DEEP_COPY_HANDLER_H
