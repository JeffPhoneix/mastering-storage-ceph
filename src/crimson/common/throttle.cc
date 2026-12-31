// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "throttle.h"

namespace crimson::common {

// 为无需等待的占用直接记账，返回更新后的总量。
int64_t Throttle::take(int64_t c)
{
  // 关闭限制时跳过记账并返回零。
  if (max == 0u) {
    return 0;
  }
  // 这里不检查上限，调用者可直接增加在途量。
  count += c;
  return count;
}

// 归还额度后返回剩余占用，计数使用无符号存储，归还量须与占用匹配。
int64_t Throttle::put(int64_t c)
{
  // 关闭期间不修改原计数，也不通知等待者。
  if (max == 0u) {
    return 0;
  }
  // 归还零不产生可用空间，直接报告当前占用。
  if (!c) {
    return count;
  }
  // 先发出重查通知，本分片随后扣减占用，通知本身不为等待者预留额度。
  on_free_slots.signal();
  count -= c;
  return count;
}

// 网络接收方在读取消息前等待对应字节额度。
seastar::future<> Throttle::get(size_t c)
{
  // 上限为零直接返回就绪结果，不增加等待数或占用。
  if (max == 0u) {
    return seastar::make_ready_future<>();
  }
  // 每次申请只登记一次，条件被反复检查不会重复计数。
  pending++;
  // 捕获申请量供唤醒后复查，限流器本身需活到回调结束。
  return on_free_slots.wait([this, c] {
    // 条件变量要求真值才放行，因此对等待判断取反。
    return !_should_wait(c);
  }).then([this, c] {
    // 成功回调将申请从等待数移到实际占用，异常路径不会执行这两步。
    pending--;
    count += c;
    // 至此后续读取才能把本次额度视为已取得。
    return seastar::make_ready_future<>();
  });
}

// 运行时只更新配置上限，原占用继续保留。
void Throttle::reset_max(size_t m) {
  // 相同上限不会引发额外唤醒。
  if (max == m) {
    return;
  }

  // 仅数值增大时发通知，从正数改成零也不会走这条分支。
  if (m > max) {
    on_free_slots.signal();
  }
  // 缩小上限不强制收回已使用的额度。
  max = m;
}

// 普通申请按加入后的总量判断，超大申请只看加入前是否已超限。
bool Throttle::_should_wait(size_t c) const {
  // 已在等待的申请重新检查到零上限时也可通过。
  if (!max) {
    return false;
  }
  // 申请恰等于上限时需原占用为零，严格大于上限时原占用等于上限仍可通过。
  return ((c <= max && count + c > max) || // normally stay under max
          (c >= max && count > max));      // except for large c
}

} // namespace crimson::common
