// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_ASYNC_OP_TRACKER_H
#define CEPH_ASYNC_OP_TRACKER_H

#include "common/ceph_mutex.h"
#include "include/Context.h"

// 用同一计数跟踪一组异步操作，停机方还需自行阻止新操作进入。
class AsyncOpTracker {
public:
  // 初始没有在途操作，也没有登记等待者。
  AsyncOpTracker();
  // 销毁前必须配平所有启动和完成调用。
  ~AsyncOpTracker();

  // 在对外提交前占一份计数，允许下游同步完成。
  void start_op();
  // 成功和失败都应各自归还一次计数。
  void finish_op();

  // 登记唯一的非空排空回调，空闲时可能在本次调用内完成。
  void wait_for_ops(Context *on_finish);

  // 仅查询此刻的计数，不阻止随后启动新操作。
  bool empty();

private:
  // 将计数增减与等待者的登记、摘取串行化。
  ceph::mutex m_lock = ceph::make_mutex("AsyncOpTracker::m_lock");
  // 记录已启动而尚未归还的操作数，不保存各操作的结果。
  uint32_t m_pending_ops = 0;
  // 仅在还有操作时暂存回调，归零线程取走后负责完成。
  Context *m_on_finish = nullptr;

};

// 把业务回调的执行时间也计入在途期，适用于镜像重放的启动和重启。
class C_TrackedOp : public Context {
public:
  // 构造即登记，直接删除包装对象不会自动抵消这次登记。
  C_TrackedOp(AsyncOpTracker& async_op_tracker, Context* on_finish)
    : m_async_op_tracker(async_op_tracker), m_on_finish(on_finish) {
    // 先记账再把包装回调交给异步执行方。
    m_async_op_tracker.start_op();
  }

  // 先向业务方传递原结果，再允许排空等待者继续。
  void finish(int r) override {
    // 只关心生命周期的调用方可以省略业务回调。
    if (m_on_finish != nullptr) {
      // 内层回调可能再次发起操作，此时外层计数仍有效。
      m_on_finish->complete(r);
    }
    // 即便业务结果为负也要归还计数，此后跟踪器可能被销毁。
    m_async_op_tracker.finish_op();
  }

private:
  // 借用调用方的跟踪器，生命周期至少覆盖最后一次归还。
  AsyncOpTracker& m_async_op_tracker;
  // 可选的单次结果接收者，与跟踪器中的排空回调分开。
  Context* m_on_finish;
};

#endif // CEPH_ASYNC_OP_TRACKER_H
