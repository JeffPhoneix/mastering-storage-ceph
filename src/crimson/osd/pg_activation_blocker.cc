// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "crimson/osd/pg.h"
#include "crimson/osd/pg_activation_blocker.h"

namespace crimson::osd {

void PGActivationBlocker::dump_detail(Formatter *f) const
{
  f->dump_stream("pgid") << pg->get_pgid();
}

// 解除本轮等待，让可中断的后续步骤重新检查区间。
void PGActivationBlocker::unblock()
{
  // 兑现本轮共享承诺，唤醒所有已登记的等待者。
  p.set_value();
  // 旧的 future 仍指向已完成的状态，后来的等待者使用新承诺。
  p = {};
}

// 按调用当下的对等状态决定是否挂起请求。
seastar::future<>
PGActivationBlocker::wait(PGActivationBlocker::BlockingEvent::TriggerI&& trigger)
{
  // 仅完成对等协商仍可能没有达到激活条件。
  if (pg->get_peering_state().is_active()) {
    return seastar::now();
  } else {
    // 将本轮共享等待关联到请求，多个请求无需分别注册唤醒回调。
    return trigger.maybe_record_blocking(p.get_shared_future(), *this);
  }
}

// 让未激活的 PG 在停止时也能结束请求等待。
seastar::future<> PGActivationBlocker::stop()
{
  // 向整批等待者传播关停异常，返回时无需等其各自收尾。
  p.set_exception(crimson::common::system_shutdown_exception());
  return seastar::now();
}

} // namespace crimson::osd
