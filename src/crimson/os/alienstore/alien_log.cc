// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "alien_log.h"
#include "log/SubsystemMap.h"
#include <seastar/core/alien.hh>
#include "crimson/common/log.h"

namespace ceph::logging {
// 基类使用传统子系统配置，跨线程投递则沿用启动 AlienStore 时的实例和分片号。
CnLog::CnLog(const SubsystemMap *s, seastar::alien::instance& inst, unsigned shard)
  :Log(s)
  ,inst(inst)
  ,shard(shard) {
}

// 投递的闭包自行持有条目，析构时这里没有额外的等待步骤。
CnLog::~CnLog() {
}

// 普通刷新和崩溃转储走同一条转发路径，未按 crash 切换成同步输出。
void CnLog::_flush(EntryVector& q, bool crash) {
  // 忽略投递返回的 future，日志线程不会在这里等待或重试异步失败。
  std::ignore = seastar::alien::submit_to(inst, shard,
    // 把整批条目移入闭包，使目标分片读取消息时仍持有字符串存储。
    [entries = std::move(q)] {
    // 按批内顺序逐条转发，保留各自的子系统和优先级。
    for (const auto& it : entries) {
      // 按子系统选择 Crimson 日志器，将传统优先级转换成对应日志级别。
      crimson::get_logger(it.m_subsys).log(
        crimson::to_log_level(it.m_prio),
        "{}",
        it.strv());
    }
    // 此时本批的日志调用已返回，没有等待存储设备刷盘。
    return seastar::make_ready_future<>();
  });
}

} //namespace ceph::logging
