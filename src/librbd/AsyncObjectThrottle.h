// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_ASYNC_OBJECT_THROTTLE_H
#define CEPH_LIBRBD_ASYNC_OBJECT_THROTTLE_H

#include "include/int_types.h"
#include "include/Context.h"

#include <boost/function.hpp>

namespace librbd
{
template <typename ImageCtxT> class AsyncRequest;
class ProgressContext;
struct ImageCtx;

// 单项上下文只需知道向谁归还并发名额。
class AsyncObjectThrottleFinisher {
public:
  // 允许派生调度器沿基类接口析构。
  virtual ~AsyncObjectThrottleFinisher() {};
  // 每个异步项完成一次，提交时已结束的项不走这里。
  virtual void finish_op(int r) = 0;
};

// 将派生类发出的单项请求接回批次调度器。
template <typename ImageCtxT = ImageCtx>
class C_AsyncObjectThrottle : public Context {
public:
  // 借用同一镜像和批次，二者都要活到单项回调。
  C_AsyncObjectThrottle(AsyncObjectThrottleFinisher &finisher,
                        ImageCtxT &image_ctx)
    : m_image_ctx(image_ctx), m_finisher(finisher) {
  }

  // 零表示稍后回调，正值表示同步结束，负值表示启动失败。
  virtual int send() = 0;

protected:
  // 派生请求从这里访问镜像的锁和对象映射。
  ImageCtxT &m_image_ctx;

  // Context 完成时将结果交给批次，后者可能就此销毁。
  void finish(int r) override {
    m_finisher.finish_op(r);
  }

private:
  // 在途计数归零前由调度器自身维持生命周期。
  AsyncObjectThrottleFinisher &m_finisher;
};

// 限制一批编号任务的在途数，并向上层交付一次汇总结果。
template <typename ImageCtxT = ImageCtx>
class AsyncObjectThrottle : public AsyncObjectThrottleFinisher {
public:
  // 工厂按编号创建上下文，复制写入路径可把编号解释成快照数组下标。
  typedef boost::function<
    C_AsyncObjectThrottle<ImageCtxT>* (AsyncObjectThrottle&,
                                       uint64_t)> ContextFactory;

  // 保存左闭右开的任务范围，启动前不会调用工厂。
  AsyncObjectThrottle(const AsyncRequest<ImageCtxT> *async_request,
                      ImageCtxT &image_ctx,
                      const ContextFactory& context_factory, Context *ctx,
		      ProgressContext *prog_ctx, uint64_t object_no,
		      uint64_t end_object_no);

  // 调用者持有所有权锁，启动后不能再假定调度器存活。
  void start_ops(uint64_t max_concurrent);
  // 回收一个名额并尝试补发，最后一个回调负责收尾。
  void finish_op(int r) override;

private:
  // 串行化首批派发、回调补发和最终结果判定。
  ceph::mutex m_lock;
  // 可空的上层请求，仅用于检查取消。
  const AsyncRequest<ImageCtxT> *m_async_request;
  // 借用镜像的所有权锁和异步完成队列。
  ImageCtxT &m_image_ctx;
  // 保存工厂副本，供后续回调继续创建单项请求。
  ContextFactory m_context_factory;
  // 全批完成后移交的唯一回调。
  Context *m_ctx;
  // 可选的派发进度接收者，返回错误可中止后续派发。
  ProgressContext *m_prog_ctx;
  // 下一项的编号，起点允许非零。
  uint64_t m_object_no;
  // 排他上界，同时作为进度通知的第二个参数。
  uint64_t m_end_object_no;
  // 已接收且仍需回调的项数。
  uint64_t m_current_ops;
  // 零表示可继续派发，首个有效错误会阻止补发。
  int m_ret;

  // 持锁跳过同步完成项，最多新增一个异步项。
  void start_next_op();
};

} // namespace librbd

extern template class librbd::AsyncObjectThrottle<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_ASYNC_OBJECT_THROTTLE_H
