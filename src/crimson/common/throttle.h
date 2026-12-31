// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/condition-variable.hh>
// pull seastar::timer<...>::timer definitions. FIX SEASTAR or reactor.hh
// is obligatory and should be included everywhere?
#include <seastar/core/reactor.hh>

#include "common/ThrottleInterface.h"

namespace crimson::common {

// 本分片按调用方指定的单位限制在途量，网络接收路径以消息字节数计量。
class Throttle final : public ThrottleInterface {
  // 零表示关闭限制，新请求会绕过记账。
  size_t max = 0;
  // 已占用的额度，超大请求获准后可以超过上限。
  size_t count = 0;
  // 记录进入 get 且尚未执行成功回调的请求数，单位是次。
  size_t pending = 0;
  // we cannot change the "count" of seastar::semaphore after it is created,
  // so use condition_variable instead.
  // 释放额度或调高上限时通知等待者重新检查自己的申请量。
  seastar::condition_variable on_free_slots;
public:
  // 初始只设置额度上限，尚无占用或等待者。
  explicit Throttle(size_t m)
    : max(m)
  {}
  // 直接增加占用，不检查剩余额度。
  int64_t take(int64_t c = 1) override;
  // 归还先前占用的额度，调用者负责避免多还。
  int64_t put(int64_t c = 1) override;
  // 返回的 future 成功时已完成本次准入，关闭限流时直接放行。
  seastar::future<> get(size_t c);
  // 查询当前记账量，不含仍在等待的申请量。
  size_t get_current() const {
    return count;
  }
  // 读取配置上限，不能当作剩余额度。
  size_t get_max() const {
    return max;
  }
  // 读取未完成准入的次数，不按消息大小加权。
  size_t get_pending() const {
    return pending;
  }
  // 调整上限不会撤销已获准的请求。
  void reset_max(size_t m);
private:
  // 返回真表示这次申请仍需等待。
  bool _should_wait(size_t c) const;
};

} // namespace crimson::common
