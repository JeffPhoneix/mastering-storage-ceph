// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/shared_future.hh>

#include "crimson/common/operation.h"
#include "crimson/osd/osd_operation.h"

namespace crimson::osd {

class PG;

// 同一 PG 上尚未通过激活检查的请求共用一轮等待。
class PGActivationBlocker : public crimson::BlockerT<PGActivationBlocker> {
  // 阻塞器嵌在 PG 内，只借用宿主指针查询实时状态。
  PG *pg;

  // 构造时未从宿主复制标识，实际查询使用上面的 PG 指针。
  const spg_t pgid;
  // 每次唤醒后更换共享承诺，隔开前后两批等待者。
  seastar::shared_promise<> p;

protected:
  void dump_detail(Formatter *f) const;

public:
  static constexpr const char *type_name = "PGActivationBlocker";
  // 供阻塞事件模板定位负责唤醒的对象类型。
  using Blocker = PGActivationBlocker;

  // 由宿主构造时传入自身，等待期间须维持宿主存活。
  PGActivationBlocker(PG *pg) : pg(pg) {}
  // 激活或区间变化均可唤醒当前批次。
  void unblock();
  // 已激活时立即返回，否则把等待交给调用方的阻塞事件。
  seastar::future<> wait(PGActivationBlocker::BlockingEvent::TriggerI&&);
  // 停止时以关停异常结束等待，不再开启下一轮。
  seastar::future<> stop();
};

} // namespace crimson::osd
