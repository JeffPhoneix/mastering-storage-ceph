// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/asio/ContextWQ.h"
#include "include/Context.h"
#include "common/Cond.h"
#include "common/dout.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::asio::ContextWQ: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace asio {

// 在共享事件循环上新建队列专用的 strand，初始没有待完成的回调。
ContextWQ::ContextWQ(CephContext* cct, boost::asio::io_context& io_context)
  : m_cct(cct), m_io_context(io_context),
    m_strand(std::make_unique<boost::asio::strand<executor_type>>(
      boost::asio::make_strand(io_context))),
    m_queued_ops(0) {
  ldout(m_cct, 20) << dendl;
}

// 已投递的闭包捕获了 this，销毁队列前要等它们完成记账。
ContextWQ::~ContextWQ() {
  ldout(m_cct, 20) << dendl;
  // 排空期间回调仍可能向同一条 strand 追加工作。
  drain();
  // 复查结束后再释放队列持有的 strand。
  m_strand.reset();
}

// 将可能跨多轮投递的排空检查转成调用线程上的同步等待。
void ContextWQ::drain() {
  ldout(m_cct, 20) << dendl;
  // 栈上的等待对象重写了 complete，收到通知时只记录结果并唤醒等待者。
  C_SaferCond ctx;
  // 首次直接检查，空队列无需等待事件循环调度。
  drain_handler(&ctx);
  // 在锁内检查完成标志，既能接住先到的通知，也让 ctx 在异步复查期间保持有效。
  ctx.wait();
}

// 以在途计数判断是否排空，排队位置无法涵盖前序回调后来追加的任务。
void ContextWQ::drain_handler(Context* ctx) {
  // 零只说明此刻没有已登记的工作，之后仍可有新的投递。
  if (m_queued_ops == 0) {
    // 零表示排空完成，业务错误已分别交给各自的 Context。
    ctx->complete(0);
    return;
  }

  // new items might be queued while we are trying to drain, so we
  // might need to post the handler multiple times
  // 直接投递复查以便其他回调先运行，若走 queue 则复查自身也会占用计数。
  boost::asio::post(*m_strand, [this, ctx]() { drain_handler(ctx); });
}

} // namespace asio
} // namespace librbd
