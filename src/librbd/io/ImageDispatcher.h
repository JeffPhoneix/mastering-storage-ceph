// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_IMAGE_DISPATCHER_H
#define CEPH_LIBRBD_IO_IMAGE_DISPATCHER_H

#include "include/int_types.h"
#include "common/ceph_mutex.h"
#include "librbd/io/Dispatcher.h"
#include "librbd/io/ImageDispatchInterface.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/Types.h"
#include <atomic>
#include <map>

struct Context;

namespace librbd {

struct ImageCtx;

namespace io {

template <typename> struct QosImageDispatch;
template <typename> struct WriteBlockImageDispatch;

// 负责首次校验镜像请求，并将同一规格送到各个已注册层。
template <typename ImageCtxT = ImageCtx>
class ImageDispatcher : public Dispatcher<ImageCtxT, ImageDispatcherInterface> {
public:
  // 初始化镜像默认层并保存控制操作需要的层指针。
  ImageDispatcher(ImageCtxT* image_ctx);

  // 从首个有效层开始异步遍历缓存失效接口。
  void invalidate_cache(Context* on_finish) override;

  // 先等更早的镜像操作，再拆除注册层。
  void shut_down(Context* on_finish) override;

  // 将毫秒间隔应用到镜像限流器。
  void apply_qos_schedule_tick_min(uint64_t tick) override;
  // 按限流类型更新常规速率、突发速率与持续秒数。
  void apply_qos_limit(uint64_t flag, uint64_t limit, uint64_t burst,
                       uint64_t burst_seconds) override;
  // 更新无需消耗限流令牌的操作集合。
  void apply_qos_exclude_ops(uint64_t exclude_ops) override;

  // 读取写阻塞层当前状态。
  bool writes_blocked() const override;
  // 同步等到阻塞写操作的流程返回结果。
  int block_writes() override;
  // 异步接收写阻塞建立结果。
  void block_writes(Context *on_blocked) override;

  // 释放一份写阻塞请求。
  void unblock_writes() override;
  // 等所有写阻塞者退出后通知调用方。
  void wait_on_writes_unblocked(Context *on_unblocked) override;

protected:
  // 首次调用分配编号并校验，恢复时直接访问当前层。
  bool send_dispatch(
    ImageDispatchInterface* image_dispatch,
    ImageDispatchSpec* image_dispatch_spec) override;

private:
  // 将变体中的具体操作展开为单层接口调用。
  struct SendVisitor;
  // 为不同操作选择范围裁剪和只读检查。
  struct PreprocessVisitor;

  // 复用基类逐层推进的缓存失效上下文。
  using typename Dispatcher<ImageCtxT, ImageDispatcherInterface>::C_InvalidateCache;

  // 请求编号从一开始分配，零留给尚未进入首层的规格。
  std::atomic<uint64_t> m_next_tid{0};

  // 指向注册表管理的限流层，用于在线更新策略。
  QosImageDispatch<ImageCtxT>* m_qos_image_dispatch = nullptr;
  // 指向注册表管理的写阻塞层，集中维护阻塞计数。
  WriteBlockImageDispatch<ImageCtxT>* m_write_block_dispatch = nullptr;

  // 返回真表示预处理已终结请求，调用者须停止下发。
  bool preprocess(ImageDispatchSpec* image_dispatch_spec);

};

} // namespace io
} // namespace librbd

extern template class librbd::io::ImageDispatcher<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_IMAGE_DISPATCHER_H
