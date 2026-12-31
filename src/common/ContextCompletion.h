// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_ASYNC_COMPLETION_H
#define CEPH_ASYNC_COMPLETION_H

#include "include/Context.h"

namespace ceph {

// 把一批可在登记期间返回的子操作汇合为一次通知，结束登记且计数归零后自行销毁。
class ContextCompletion {
public:
  // 调用方交出最终回调，并决定是否把对象不存在视为已达到目标。
  ContextCompletion(Context *ctx, bool ignore_enoent);

  // 全部子操作登记完后只调用一次，空批次也会在这里完成。
  void finish_adding_requests();

  // 发出请求前先占一个名额，避免同步回调先于登记到达。
  void start_op();
  // 每次登记必须恰好回报一次，最后一次回报可能释放本对象。
  void finish_op(int r);

private:
  // 登记方和回调方共用此锁，串行更新计数、首错和登记状态。
  ceph::mutex m_lock = ceph::make_mutex("ContextCompletion::m_lock");
  // 汇合时调用一次 complete，回调自身按 Context 契约管理寿命。
  Context *m_ctx;
  // 为真时忽略所有子操作的 ENOENT，其他负值仍参与首错选择。
  bool m_ignore_enoent;
  // 零表示尚无须上报的错误，成功回报不会覆盖已有错误。
  int m_ret;
  // 登记尚未结束时，即使当前没有在途请求也要保留汇合对象。
  bool m_building;
  // 已登记但尚未回报的操作数，重复回报可能导致无符号下溢。
  uint64_t m_current_ops;
};

// 为每个对象请求提供独立的 Context，构造和完成分别配对一次计数。
class C_ContextCompletion : public Context {
public:
  // 借用整批请求共用的汇合对象，包装器自身交给请求完成路径。
  C_ContextCompletion(ContextCompletion &context_completion)
    : m_context_completion(context_completion)
  {
    // 在调用方拿到回调并提交请求之前就计入在途数。
    m_context_completion.start_op();
  }

  // 基类 complete 在此函数返回后删除包装器。
  void finish(int r) override {
    // 转交结果后汇合对象可能已销毁，不能再访问该引用。
    m_context_completion.finish_op(r);
  }

private:
  // 依靠未完成的名额维持汇合对象寿命，无需另加引用计数。
  ContextCompletion &m_context_completion;
};

} // namespace ceph

#endif // CEPH_ASYNC_COMPLETION_H
