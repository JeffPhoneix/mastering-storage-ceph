// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MANAGED_LOCK_H
#define CEPH_LIBRBD_MANAGED_LOCK_H

#include "include/int_types.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "common/AsyncOpTracker.h"
#include "cls/lock/cls_lock_types.h"
#include "librbd/watcher/Types.h"
#include "librbd/managed_lock/Types.h"
#include <list>
#include <string>
#include <utility>

namespace librbd {

struct AsioEngine;
struct ImageCtx;
namespace asio { struct ContextWQ; }
namespace managed_lock { struct Locker; }

// 将同一对象的锁动作串行推进，允许派生类在各阶段异步准备和清理资源。
template <typename ImageCtxT = librbd::ImageCtx>
class ManagedLock {
private:
  // 由镜像类型选择监听器接口，使取锁使用对应的监听句柄。
  typedef watcher::Traits<ImageCtxT> TypeTraits;
  // 监听器提供当前注册句柄和客户端封禁状态。
  typedef typename TypeTraits::Watcher Watcher;

public:
  // 创建指定对象的共享或独占锁管理器，破锁封禁期限以秒计。
  static ManagedLock *create(librados::IoCtx& ioctx,
                             AsioEngine& asio_engine,
                             const std::string& oid, Watcher *watcher,
                             managed_lock::Mode mode,
                             bool blocklist_on_break_lock,
                             uint32_t blocklist_expire_seconds) {
    return new ManagedLock(ioctx, asio_engine, oid, watcher, mode,
                           blocklist_on_break_lock, blocklist_expire_seconds);
  }
  // 调用方须先确保锁已退出活动阶段且没有待访问本对象的回调。
  void destroy() {
    delete this;
  }

  // 借用池上下文、异步引擎和监听器，初始状态为未持锁。
  ManagedLock(librados::IoCtx& ioctx, AsioEngine& asio_engine,
              const std::string& oid, Watcher *watcher,
              managed_lock::Mode mode, bool blocklist_on_break_lock,
              uint32_t blocklist_expire_seconds);
  // 销毁时核对锁状态和独立查询、破锁请求的完成情况。
  virtual ~ManagedLock();

  // 返回本地状态机的所有权判断，包含部分过渡阶段。
  bool is_lock_owner() const;

  // 关闭一经排队即拒绝新申请，最终回调前等待独立在途请求。
  void shut_down(Context *on_shutdown);
  // 申请持锁，镜像实现遇到竞争时可请求对端让锁。
  void acquire_lock(Context *on_acquired);
  // 尝试申请但不要求对端让锁，回调成功后仍应复查所有权。
  void try_acquire_lock(Context *on_acquired);
  // 按队列顺序释放，已无锁且无排队动作时可直接完成。
  void release_lock(Context *on_released);
  // 监听恢复后唤醒取锁或更新锁标识，必要时退回释放再申请。
  void reacquire_lock(Context *on_reacquired);
  // 异步查询匹配模式的持锁者，共享锁也只返回一项，输出空间须保留到回调。
  void get_locker(managed_lock::Locker *locker, Context *on_finish);
  // 按所给持锁者尝试破锁，强制标志允许越过存活监听检查。
  void break_lock(const managed_lock::Locker &locker, bool force_break_lock,
                  Context *on_finish);

  // 同步向对象端核对当前锁模式、标识和标签。
  int assert_header_locked();

  // 在互斥锁下同时检查当前阶段及队尾是否已有关闭动作。
  bool is_shutdown() const {
    std::lock_guard l{m_lock};
    return is_state_shutdown();
  }

protected:
  // 保护本实例的状态、动作队列和锁标识，不能替代对象端的锁。
  mutable ceph::mutex m_lock;

  // 派生类构造时可退回未初始化状态，以便先安装镜像分发层。
  inline void set_state_uninitialized() {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    ceph_assert(m_state == STATE_UNLOCKED);
    m_state = STATE_UNINITIALIZED;
  }
  // 仅未初始化的实例可开始准备镜像层。
  inline void set_state_initializing() {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    ceph_assert(m_state == STATE_UNINITIALIZED);
    m_state = STATE_INITIALIZING;
  }
  // 初始化结束或释放完成后恢复未持锁状态。
  inline void set_state_unlocked() {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    ceph_assert(m_state == STATE_INITIALIZING || m_state == STATE_RELEASING);
    m_state = STATE_UNLOCKED;
  }
  // 取锁遇到竞争时保留队首，等待让锁通知重新驱动。
  inline void set_state_waiting_for_lock() {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    ceph_assert(m_state == STATE_ACQUIRING);
    m_state = STATE_WAITING_FOR_LOCK;
  }
  // 已取得对象锁，镜像的后续准备仍在进行。
  inline void set_state_post_acquiring() {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    ceph_assert(m_state == STATE_ACQUIRING);
    m_state = STATE_POST_ACQUIRING;
  }

  // 调用方已持锁，检查关闭是否已排队或正在执行。
  bool is_state_shutdown() const;
  // 判断是否仍在申请阶段，供失败路径核对状态。
  inline bool is_state_acquiring() const {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    return m_state == STATE_ACQUIRING;
  }
  // 后处理阶段已具备部分操作所需的所有权。
  inline bool is_state_post_acquiring() const {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    return m_state == STATE_POST_ACQUIRING;
  }
  // 判断普通释放是否已越过准备阶段。
  inline bool is_state_releasing() const {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    return m_state == STATE_RELEASING;
  }
  // 准备释放时本端仍按持锁者处理。
  inline bool is_state_pre_releasing() const {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    return m_state == STATE_PRE_RELEASING;
  }
  // 只有稳定持锁阶段满足此判断，更新标识期间也不满足。
  inline bool is_state_locked() const {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    return m_state == STATE_LOCKED;
  }
  // 仅等待对端的动作可以消费让锁答复。
  inline bool is_state_waiting_for_lock() const {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    return m_state == STATE_WAITING_FOR_LOCK;
  }

  // 区分主动申请和试取锁，只有前者向对端请求让锁。
  inline bool is_action_acquire_lock() const {
    ceph_assert(ceph_mutex_is_locked(m_lock));
    return get_active_action() == ACTION_ACQUIRE_LOCK;
  }

  // 未持锁关闭时由派生类完成额外清理。
  virtual void shutdown_handler(int r, Context *on_finish);
  // 准备失败可阻止提交底层取锁请求。
  virtual void pre_acquire_lock_handler(Context *on_finish);
  // 派生类可等待对端或准备持锁资源，失败时由基类判断是否回滚。
  virtual void post_acquire_lock_handler(int r, Context *on_finish);
  // 关闭标志决定准备失败后是否仍要尝试解锁。
  virtual void pre_release_lock_handler(bool shutting_down,
                                        Context *on_finish);
  // 派生类按关闭标志选择保留或移除镜像层入口。
  virtual void post_release_lock_handler(bool shutting_down, int r,
                                          Context *on_finish);
  // 通知派生类锁标识更新结果，再决定是否退回重新申请。
  virtual void post_reacquire_lock_handler(int r, Context *on_finish);

  // 调用方持有状态锁，按队首类型启动或恢复动作。
  void execute_next_action();

private:
  /**
   * @verbatim
   *
   *       <start>
   *          |
   *          |
   *          v           (acquire_lock)
   *       UNLOCKED -----------------------------------------> ACQUIRING
   *          ^                                                    |
   *          |                                                    |
   *      RELEASING                                                |
   *          |                                                    |
   *          |                                                    |
   *          |                    (release_lock)                  v
   *    PRE_RELEASING <----------------------------------------- LOCKED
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
  // 描述本端对锁的认知和异步阶段，等待期间队首动作仍在。
  enum State {
    // 镜像分发层尚未初始化。
    STATE_UNINITIALIZED,
    // 正在安装分发层并设置持锁要求。
    STATE_INITIALIZING,
    // 本地没有可用的对象锁。
    STATE_UNLOCKED,
    // 已完成取锁及后处理，可接受正常请求。
    STATE_LOCKED,
    // 从取锁准备到首次公布所有权前的阶段。
    STATE_ACQUIRING,
    // 本地查询已视为持锁，尚未向其他客户端广播取锁成功。
    STATE_POST_ACQUIRING,
    // 缺少可编码到锁标识的监听句柄。
    STATE_WAITING_FOR_REGISTER,
    // 等待持锁方答复或释放通知。
    STATE_WAITING_FOR_LOCK,
    // 保持本地所有权判断并尝试更新锁标识。
    STATE_REACQUIRING,
    // 普通释放前排空依赖所有权的操作。
    STATE_PRE_RELEASING,
    // 普通释放已结束准备，等待解锁结果或后处理。
    STATE_RELEASING,
    // 持锁关闭时仍需执行释放准备。
    STATE_PRE_SHUTTING_DOWN,
    // 正在关闭，禁止再启动新的锁请求。
    STATE_SHUTTING_DOWN,
    // 已从队列取走最终回调，可由调用方销毁。
    STATE_SHUTDOWN,
  };

  // 动作类型同时是合并等待者的键，试取与主动申请分开排队。
  enum Action {
    // 不向对端请求让锁的尝试。
    ACTION_TRY_LOCK,
    // 可等待对端的主动取锁。
    ACTION_ACQUIRE_LOCK,
    // 监听变化后协调现有锁标识。
    ACTION_REACQUIRE_LOCK,
    // 交还所有权但保留管理器。
    ACTION_RELEASE_LOCK,
    // 最后一项动作负责结束管理器的生命周期。
    ACTION_SHUT_DOWN
  };

  // 同一动作结果的所有非空接收者。
  typedef std::list<Context *> Contexts;
  // 每个队列项把动作与等待其完成的回调绑定。
  typedef std::pair<Action, Contexts> ActionContexts;
  // 队首正在执行，其余不同类型的动作按入队顺序等待。
  typedef std::list<ActionContexts> ActionsContexts;

  // 把持锁关闭的释放准备移交工作队列。
  struct C_ShutDownRelease : public Context {
    // 关闭尚未完成，回调通过此指针继续推进原管理器。
    ManagedLock *lock;
    // 保存关闭发起方，队列执行时再进入释放路径。
    C_ShutDownRelease(ManagedLock *lock)
      : lock(lock) {
    }
    // 队列唤醒只负责启动清理，解锁结果由后续回调提供。
    void finish(int r) override {
      lock->send_shutdown_release();
    }
  };

  // 借用目标对象所在池和命名空间的访问上下文。
  librados::IoCtx& m_ioctx;
  // 从池上下文取得的集群客户端环境。
  CephContext *m_cct;
  // 为取锁和破锁请求提供异步执行环境。
  AsioEngine& m_asio_engine;
  // 从引擎取得的队列，用于移交发送和派生类回调。
  asio::ContextWQ* m_work_queue;
  // 本实例操作的对象名，镜像独占锁使用镜像头。
  std::string m_oid;
  // 借用与对象关联的监听器，恢复时重新读取句柄。
  Watcher *m_watcher;
  // 决定底层锁请求及所有权断言使用共享还是独占模式。
  managed_lock::Mode m_mode;
  // 决定破锁时是否先封禁原客户端，也影响同标识更新的快速路径。
  bool m_blocklist_on_break_lock;
  // 传给破锁请求的封禁期限，单位为秒。
  uint32_t m_blocklist_expire_seconds;

  // 从监听句柄编码的取锁标识，申请期间已有值，不能凭它判断持锁。
  std::string m_cookie;
  // 重新监听后待提交的标识，成功后才覆盖原值。
  std::string m_new_cookie;

  // 当前阶段决定能否直接启动下一动作。
  State m_state;
  // 保存底层结果对应的目标状态，派生类回调可另行调整返回码。
  State m_post_next_state;

  // 同类型动作共用队列项，关闭排在末尾时也会阻止新请求。
  ActionsContexts m_actions_contexts;
  // 只统计绕过动作队列的查询和破锁，区别于镜像操作计数。
  AsyncOpTracker m_async_op_tracker;

  // 已持互斥锁的调用方可直接查询本地所有权。
  bool is_lock_owner(ceph::mutex &lock) const;
  // 判断是否已有异步阶段占用状态机。
  bool is_transition_state() const;

  // 按动作类型合并回调，空回调也可创建动作。
  void append_context(Action action, Context *ctx);
  // 登记动作后仅在没有过渡阶段时驱动队首。
  void execute_action(Action action, Context *ctx);

  // 读取当前队首类型，调用前须确认非空。
  Action get_active_action() const;
  // 发布下一状态，在锁外交付结果，再复查是否需要继续。
  void complete_active_action(State next_state, int r);

  // 检查监听句柄并安排取锁准备。
  void send_acquire_lock();
  // 准备成功才构造对象端申请。
  void handle_pre_acquire_lock(int r);
  // 记下取锁结果对应的目标状态并调用派生类。
  void handle_acquire_lock(int r);
  // 原标识仍有效时直接结束更新动作。
  void handle_no_op_reacquire_lock(int r);

  // 决定完成、保留等待中的动作或撤销本轮持锁。
  void handle_post_acquire_lock(int r);
  // 后处理失败时绕过常规释放钩子直接退锁。
  void revert_to_unlock_state(int r);

  // 根据当前监听句柄选择跳过、更新或重新取锁。
  void send_reacquire_lock();
  // 更新成功才替换标识，否则准备回退。
  void handle_reacquire_lock(int r);
  // 未排队关闭时才把更新等待者转交主动取锁动作。
  void release_acquire_lock();

  // 普通释放从镜像清理开始，已无锁则直接完成。
  void send_release_lock();
  // 准备失败时跳过对象解锁，转交释放结果处理。
  void handle_pre_release_lock(int r);
  // 决定是否丢弃旧标识并安排释放后处理。
  void handle_release_lock(int r);
  // 按此前保存的目标状态通知释放等待者。
  void handle_post_release_lock(int r);

  // 按是否持锁分流到直接关闭或先释放。
  void send_shutdown();
  // 未持锁关闭完成后进入共同的等待阶段。
  void handle_shutdown(int r);
  // 启动带关闭标志的释放准备。
  void send_shutdown_release();
  // 关闭准备失败仍尝试解锁，优先保留准备错误。
  void handle_shutdown_pre_release(int r);
  // 将关闭时的释放结果转交在途请求等待阶段。
  void handle_shutdown_post_release(int r);
  // 等待查询和破锁结束，同时保留先前结果。
  void wait_for_tracked_ops(int r);
  // 发布终态并在锁外回调，之后不再访问本对象。
  void complete_shutdown(int r);
};

} // namespace librbd

extern template class librbd::ManagedLock<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MANAGED_LOCK_H
