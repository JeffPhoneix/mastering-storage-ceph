// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "LogOperation.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::ssd::LogOperation: " \
                           << this << " " <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {
namespace ssd {

// 丢弃是否等到日志完成才通知持久化，取决于本次请求的策略。
void DiscardLogOperation::init_op(
    uint64_t current_sync_gen, bool persist_on_flush,
    uint64_t last_op_sequence_num, Context *write_persist,
    Context *write_append) {
  // 先为丢弃条目记录同步代次和策略对应的顺序信息。
  log_entry->init(current_sync_gen, persist_on_flush, last_op_sequence_num);
  // 延至刷盘时持久化的模式把两个通知都挂到追加阶段。
  if (persist_on_flush) {
    this->on_write_append = new LambdaContext(
        [write_persist, write_append] (int r) {
        // 先通知操作已进入追加队列，再以相同结果唤醒持久化等待方。
        write_append->complete(r);
        // 此处完成的是请求侧回调，不能据此判断超级块已经写完。
        write_persist->complete(r);
        });
  } else {
    // 逐次持久化时由 appending 取走追加回调。
    this->on_write_append = write_append;
    // 留给通用操作的 complete 在日志完成后单独触发。
    this->on_write_persist = write_persist;
  }
}

} // namespace ssd
} // namespace pwl
} // namespace cache
} // namespace librbd
