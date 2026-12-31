// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ContextCompletion.h"

namespace ceph
{

// 初始允许继续登记，零个在途操作尚不足以触发最终回调。
ContextCompletion::ContextCompletion(Context *ctx, bool ignore_enoent)
  : m_ctx(ctx),
    m_ignore_enoent(ignore_enoent), m_ret(0), m_building(true), m_current_ops(0)
{
}

// 登记方负责收尾空批次以及所有子操作都已提前返回的批次。
void ContextCompletion::finish_adding_requests() {
  bool complete;
  {
    // 与最后一个 finish_op 互斥，使双方只有一方能同时看到两个完成条件。
    std::lock_guard l(m_lock);
    // 此后调用方不得再登记新操作。
    m_building = false;
    // 仍有请求时把通知责任留给最后一个回调。
    complete = (m_current_ops == 0);
  }
  // 离开锁作用域后才运行外部代码，允许回调立即推进上层状态机。
  if (complete) {
    // 传出此前各次回报累积的结果，空批次传零。
    m_ctx->complete(m_ret);
    // 最终回调已接手结果，释放堆上的汇合对象。
    delete this;
  }
}

// 每发出一个独立请求就增加一次等待计数。
void ContextCompletion::start_op() {
  // 与并发回报串行，避免一次加计数覆盖另一次减计数。
  std::lock_guard l(m_lock);
  ++m_current_ops;
}

// 记下首个有效错误，仍等待其余请求交还各自的名额。
void ContextCompletion::finish_op(int r) {
  bool complete;
  {
    // 锁内先记结果再减计数，确保看到归零的一方能读到末次错误。
    std::lock_guard l(m_lock);
    // 首错按取得锁的顺序确定，忽略缺失对象时仍可记录后来的其他错误。
    if (r < 0 && m_ret == 0 && (!m_ignore_enoent || r != -ENOENT)) {
      m_ret = r;
    }

    // 失败和被忽略的回报也各消耗一个名额。
    --m_current_ops;
    // 登记期间暂时归零也不能销毁对象，下一段范围可能尚未提交。
    complete = (m_current_ops == 0 && !m_building);
  }
  // 仅由登记结束后的最后一个回调在锁外通知上层。
  if (complete) {
    // 裁剪请求在此把汇总结果交给异步完成入口，后续状态转换由上层调度。
    m_ctx->complete(m_ret);
    // 所有名额都已归还，回调返回后不再保留批次状态。
    delete this;
  }
}

} // namespace ceph
