// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "pg_interval_interrupt_condition.h"
#include "pg.h"

#include "crimson/common/log.h"

SET_SUBSYS(osd);

namespace crimson::interruptible {
// 为各反应器线程分别保存当前可中断调用链的条件上下文。
template thread_local interrupt_cond_t<crimson::osd::IOInterruptCondition>
interrupt_cond<crimson::osd::IOInterruptCondition>;
}

namespace crimson::osd {

// 复制 PG 引用和起始纪元，避免续接时拿最新地图覆盖起点。
IOInterruptCondition::IOInterruptCondition(Ref<PG>& pg, epoch_t epoch_started)
  : pg(pg), epoch_started(epoch_started) {}

// 在此处析构才能对完整的 PG 类型执行引用计数操作。
IOInterruptCondition::~IOInterruptCondition() {
  // for the sake of forward declaring PG (which is a detivate of
  // intrusive_ref_counter<...>)
}

// 检查这次操作是否已落在当前对等区间之前。
bool IOInterruptCondition::new_interval_created() {
  LOG_PREFIX(IOInterruptCondition::new_interval_created);
  // 从 PG 历史读取当前区间的起始纪元。
  const epoch_t interval_start = pg->get_interval_start_epoch();
  // 起点相等仍在同一区间，单纯收到更新的地图不会触发中断。
  bool ret = epoch_started < interval_start;
  if (ret) {
    DEBUGDPP("stored epoch_started e{} < interval_start e{}", *pg, epoch_started, interval_start);
  }
  return ret;
}

// 即使地图不再推进，也要让停止中的 PG 退出后续工作。
bool IOInterruptCondition::is_stopping() {
  LOG_PREFIX(IOInterruptCondition::is_stopping);
  if (pg->stopping) {
    DEBUGDPP("pg stopping", *pg);
  }
  return pg->stopping;
}

// 取检查时的主副本角色，区间切换后该角色可能已变。
bool IOInterruptCondition::is_primary() {
  return pg->is_primary();
}

} // namespace crimson::osd
