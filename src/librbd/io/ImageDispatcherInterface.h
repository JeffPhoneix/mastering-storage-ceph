// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_IMAGE_DISPATCHER_INTERFACE_H
#define CEPH_LIBRBD_IO_IMAGE_DISPATCHER_INTERFACE_H

#include "include/int_types.h"
#include "librbd/io/DispatcherInterface.h"
#include "librbd/io/ImageDispatchInterface.h"
#include "librbd/io/Types.h"

struct Context;

namespace librbd {
namespace io {

// 在通用分层调度之上提供镜像限流、写阻塞和缓存控制。
struct ImageDispatcherInterface
  : public DispatcherInterface<ImageDispatchInterface> {
public:
  // 以毫秒设置令牌桶调度的最小间隔。
  virtual void apply_qos_schedule_tick_min(uint64_t tick) = 0;
  // 按限流标志选择操作数或字节速率，突发时长按秒计。
  virtual void apply_qos_limit(uint64_t flag, uint64_t limit,
                               uint64_t burst, uint64_t burst_seconds) = 0;
  // 以操作类型位图指定跳过限流的请求。
  virtual void apply_qos_exclude_ops(uint64_t exclude_ops) = 0;

  // 查询当前是否尚有写阻塞者。
  virtual bool writes_blocked() const = 0;
  // 持有所有权锁时请求阻塞新写并同步等待结果。
  virtual int block_writes() = 0;
  // 异步等待已有写退出及相应刷新，调用时须持有所有权锁。
  virtual void block_writes(Context *on_blocked) = 0;

  // 撤销一份阻塞，最后一份撤销后才恢复挂起写。
  virtual void unblock_writes() = 0;
  // 在所有权锁下登记等待，未阻塞时可直接回调。
  virtual void wait_on_writes_unblocked(Context *on_unblocked) = 0;

  // 从镜像层开始逐层请求缓存失效。
  virtual void invalidate_cache(Context* on_finish) = 0;
};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_IMAGE_DISPATCHER_INTERFACE_H
