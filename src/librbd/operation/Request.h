// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_REQUEST_H
#define CEPH_LIBRBD_OPERATION_REQUEST_H

#include "librbd/AsyncRequest.h"
#include "include/Context.h"
#include "librbd/Utils.h"
#include "librbd/Journal.h"

namespace librbd {

class ImageCtx;

namespace operation {

// 把镜像管理操作的异步生命周期与日志起止事件关联起来。
template <typename ImageCtxT = ImageCtx>
class Request : public AsyncRequest<ImageCtxT> {
public:
  // 传入重放已有的事务号，普通新操作可留零等待分配。
  Request(ImageCtxT &image_ctx, Context *on_finish,
          uint64_t journal_op_tid = 0);

  // 调用者持有所有权锁，启动后由请求链负责通知和回收。
  void send();

protected:
  // 在日志收尾责任确定后才从镜像的在途请求中注销。
  void finish(int r) override;
  // 派生类在这里启动自己的状态机，入口仍需持有所有权锁。
  virtual void send_op() = 0;

  // 默认可先记日志，影响并发读写的操作需自行选择记录时点。
  virtual bool can_affect_io() const {
    return false;
  }
  // 用同一事务号封装派生操作的重放参数。
  virtual journal::Event create_event(uint64_t op_tid) const = 0;

  // 由影响读写的请求在选定阶段调用，返回真表示后续由回调驱动。
  template <typename T, Context*(T::*MF)(int*)>
  bool append_op_event(T *request) {
    ImageCtxT &image_ctx = this->m_image_ctx;

    // 只有自行安排日志顺序的请求才走此入口。
    ceph_assert(can_affect_io());
    // 同时锁住所有权和镜像状态，防止选择日志路径时日志对象被替换。
    std::scoped_lock locker{image_ctx.owner_lock, image_ctx.image_lock};
    // 未打开日志时由调用者直接进入下一阶段。
    if (image_ctx.journal != nullptr) {
      // 重放时已有开始事件，只需登记恢复执行的回调。
      if (image_ctx.journal->is_journal_replaying()) {
        Context *ctx = util::create_context_callback<T, MF>(request);
        // 把派生状态机的下一步交给重放器调度。
        replay_op_ready(ctx);
        return true;
      // 仅在允许追加时为新操作生成事件。
      } else if (image_ctx.journal->is_journal_appending()) {
        Context *ctx = util::create_context_callback<T, MF>(request);
        // 由日志安全回调把结果交还派生请求。
        append_op_event(ctx);
        return true;
      }
    }
    // 没有注册回调，调用者不能停下来等待。
    return false;
  }

  // 普通元数据请求用返回值判断是否要等日志再启动。
  bool append_op_event();

  // NOTE: temporary until converted to new state machine format
  // 供返回上下文的状态回调使用，空指针表示本轮不再完成和销毁请求。
  Context *create_context_finisher(int r);
  // 供走异步请求通用完成入口的操作使用，必要时延迟销毁。
  void finish_and_destroy(int r) override;

private:
  // 在启动后续阶段前记录开始事件是否成功。
  struct C_AppendOpEvent : public Context {
    // 指向仍在等待日志结果的请求。
    Request *request;
    // 保存普通入口或派生类选择的后续回调。
    Context *on_safe;
    // 将本次追加与唯一的恢复入口绑定。
    C_AppendOpEvent(Request *request, Context *on_safe)
      : request(request), on_safe(on_safe) {
    }
    // 先更新请求标记，后续回调可能立即进入收尾。
    void finish(int r) override {
      // 追加失败时不应再为该事件提交结束记录。
      if (r >= 0) {
        request->m_appended_op_event = true;
      }
      // 无论成功失败都让等待方处理结果。
      on_safe->complete(r);
    }
  };

  // 日志接管收尾后，由这个回调完成并释放请求。
  struct C_CommitOpEvent : public Context {
    // 在结束事件回调之前保留请求对象。
    Request *request;
    // 单独保留业务结果，避免日志错误覆盖先前失败。
    int ret_val;
    // 将提交前的结果带过异步边界。
    C_CommitOpEvent(Request *request, int ret_val)
      : request(request), ret_val(ret_val) {
    }
    // 先合并两次结果并通知上层，再销毁请求。
    void finish(int r) override {
      request->handle_commit_op_event(r, ret_val);
      delete request;
    }
  };

  // 零表示尚无可配对的日志事务号。
  uint64_t m_op_tid = 0;
  // 开始事件追加成功或重放已接管时置位。
  bool m_appended_op_event = false;
  // 表示已经走过提交判断，即使日志停止追加也不会再试。
  bool m_committed_op_event = false;

  // 用现有事务号与重放器协调恢复时机。
  void replay_op_ready(Context *on_safe);
  // 为新事件分配事务号并转交安全回调。
  void append_op_event(Context *on_safe);
  // 普通操作只在开始事件成功后才执行。
  void handle_op_event_safe(int r);

  // 返回真表示结束事件回调接管请求的最终释放。
  bool commit_op_event(int r);
  // 业务失败优先，否则把日志提交结果交给上层。
  void handle_commit_op_event(int r, int original_ret_val);

};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::Request<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_REQUEST_H
