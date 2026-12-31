// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_EXCLUSIVE_LOCK_H
#define CEPH_LIBRBD_EXCLUSIVE_LOCK_H

#include "common/AsyncOpTracker.h"
#include "librbd/ManagedLock.h"
#include "librbd/exclusive_lock/Policy.h"
#include "librbd/io/Types.h"
#include "common/RefCountedObj.h"

struct Context;

namespace librbd {

// 镜像分发层按读写方向拦住需要先持锁的请求。
namespace exclusive_lock { template <typename> struct ImageDispatch; }

// 将镜像头上的独占锁与镜像资源准备、操作准入和通知绑定在一起。
template <typename ImageCtxT = ImageCtx>
class ExclusiveLock : public RefCountedObject,
                      public ManagedLock<ImageCtxT> {
public:
  // 返回带初始引用的锁对象，调用方还需在镜像所有权锁下初始化。
  static ExclusiveLock *create(ImageCtxT &image_ctx) {
    return new ExclusiveLock<ImageCtxT>(image_ctx);
  }

  // 从镜像上下文取得头对象和监听器，构造期间不向集群取锁。
  ExclusiveLock(ImageCtxT &image_ctx);

  // 仅查询当前能否接收指定类型的管理请求。
  bool accept_request(exclusive_lock::OperationRequestType request_type) const;
  // 同时输出阻塞方指定的返回码，零值也可能表示本端不接单。
  bool accept_request(exclusive_lock::OperationRequestType request_type,
                      int *ret_val) const;
  // 查询依赖持锁资源的操作能否启动，允许取锁后处理阶段进入。
  bool accept_ops() const;

  // 按方向暂停直通，初始化或关闭时让下层写刷新跳过镜像刷新。
  void set_require_lock(bool init_shutdown, io::Direction direction,
                        Context* on_finish);
  // 解除指定方向的持锁要求，另一方向的设置可独立保留。
  void unset_require_lock(io::Direction direction);

  // 叠加一次管理请求限制，保留这一轮首个非零返回码。
  void block_requests(int r);
  // 撤销一层限制，最后一层退出才清除返回码。
  void unblock_requests();

  // 注册分发层并按特性设置拦截方向，完成时尚未主动申请对象锁。
  void init(uint64_t features, Context *on_init);
  // 排入关闭动作并唤醒可能正在等待对端的取锁请求。
  void shut_down(Context *on_shutdown);

  // 仅在等待让锁时消费对端通知，触发同一个取锁动作继续。
  void handle_peer_notification(int r);

  // 区分客户端已被封禁和普通无锁时的只读错误。
  int get_unlocked_op_error() const;
  // 成功时调用方须完成返回的上下文以撤销计数，只有失败返回空时才写 ret_val。
  Context *start_op(int* ret_val);

protected:
  // 未持锁关闭时移除镜像入口和分发层，再等待已发通知完成。
  void shutdown_handler(int r, Context *on_finish) override;
  // 在提交对象取锁前处理对端拒绝并准备镜像状态。
  void pre_acquire_lock_handler(Context *on_finish) override;
  // 将对象取锁结果转为等待对端、结束请求或打开镜像资源。
  void post_acquire_lock_handler(int r, Context *on_finish) override;
  // 交还锁前让镜像停止依赖本轮所有权的工作。
  void pre_release_lock_handler(bool shutting_down,
                                Context *on_finish) override;
  // 普通释放保留分发层，关闭路径还要撤下镜像锁入口。
  void post_release_lock_handler(bool shutting_down, int r,
                                 Context *on_finish) override;
  // 监听句柄更新成功后向其他客户端重新宣告持锁。
  void post_reacquire_lock_handler(int r, Context *on_finish) override;

private:

  /**
   * @verbatim
   *
   * <start>                              * * > WAITING_FOR_REGISTER --------\
   *    |                                 * (watch not registered)           |
   *    |                                 *                                  |
   *    |                                 * * > WAITING_FOR_PEER ------------\
   *    |                                 * (request_lock busy)              |
   *    |                                 *                                  |
   *    |                                 * * * * * * * * * * * * * *        |
   *    |                                                           *        |
   *    v            (init)            (try_lock/request_lock)      *        |
   * UNINITIALIZED  -------> UNLOCKED ------------------------> ACQUIRING <--/
   *                            ^                                   |
   *                            |                                   v
   *                         RELEASING                        POST_ACQUIRING
   *                            |                                   |
   *                            |                                   |
   *                            |          (release_lock)           v
   *                      PRE_RELEASING <------------------------ LOCKED
   *
   * <LOCKED state>
   *    |
   *    v
   * REACQUIRING -------------------------------------> <finish>
   *    .                                                 ^
   *    .                                                 |
   *    . . . > <RELEASE action> ---> <ACQUIRE action> ---/
   *
   * <UNLOCKED/LOCKED states>
   *    |
   *    |
   *    v
   * PRE_SHUTTING_DOWN ---> SHUTTING_DOWN ---> SHUTDOWN ---> <finish>
   *
   * @endverbatim
   */

  // 借用所属镜像，访问其锁指针时遵循 owner_lock 的约束。
  ImageCtxT& m_image_ctx;
  // 初始化时注册的分发层，关闭回调将该指针置空。
  exclusive_lock::ImageDispatch<ImageCtxT>* m_image_dispatch = nullptr;
  // 保存基类等待的后处理回调，最终结果到达后只取出一次。
  Context *m_pre_post_callback = nullptr;

  // 统计由 start_op 放行的镜像操作，释放前由 PreReleaseRequest 等待。
  AsyncOpTracker m_async_op_tracker;

  // 由基类互斥锁保护的嵌套阻塞次数，零表示无需询问例外策略。
  uint32_t m_request_blocked_count = 0;
  // 本轮阻塞的首个非零结果，全部解除后恢复为零。
  int m_request_blocked_ret_val = 0;

  // 对端答复暂存到下一次取锁准备，取出时复位。
  int m_acquire_lock_peer_ret_val = 0;

  // 调用者已持有状态锁，便于把准入判断和在途登记连在一起。
  bool accept_ops(const ceph::mutex &lock) const;

  // 对象映射阶段结束后允许启动内部操作，日志可能尚未就绪。
  void handle_post_acquiring_lock(int r);
  // 成功才解除读写拦截，失败也要通知基类回退对象锁。
  void handle_post_acquired_lock(int r);
};

} // namespace librbd

#endif // CEPH_LIBRBD_EXCLUSIVE_LOCK_H
