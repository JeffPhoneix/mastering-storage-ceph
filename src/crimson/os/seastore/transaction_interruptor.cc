// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/transaction_interruptor.h"

#include "crimson/os/seastore/transaction.h"

namespace crimson::interruptible {
// 为事务冲突条件显式实例化线程局部存储，异步回调按上下文恢复当前条件。
template
thread_local interrupt_cond_t<::crimson::os::seastore::TransactionConflictCondition>
interrupt_cond<::crimson::os::seastore::TransactionConflictCondition>;
}

namespace crimson::os::seastore {

// 将中断判断委托给事务，统一使用读者资格、失效代次和实例有效性。
bool TransactionConflictCondition::is_conflicted() const
{
  // 只有读者确认所读实例已失效才报告冲突，写者占用许可本身不会中断读者。
  return t.is_reader_stale();
}

}
