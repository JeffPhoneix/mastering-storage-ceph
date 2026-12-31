// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_LEADER_WATCHER_H
#define CEPH_RBD_MIRROR_LEADER_WATCHER_H

#include <list>
#include <memory>
#include <string>

#include "common/AsyncOpTracker.h"
#include "librbd/ManagedLock.h"
#include "librbd/Watcher.h"
#include "librbd/managed_lock/Types.h"
#include "librbd/watcher/Types.h"
#include "Instances.h"
#include "tools/rbd_mirror/instances/Types.h"
#include "tools/rbd_mirror/leader_watcher/Types.h"

namespace librbd {
class ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {

template <typename> struct Threads;

// 在池的选主对象上组合独占锁和通知，向池重放器报告角色及成员变化。
template <typename ImageCtxT = librbd::ImageCtx>
class LeaderWatcher : protected librbd::Watcher {
  using librbd::Watcher::unregister_watch; // Silence overloaded virtual warning
public:
  // 返回尚未注册观察的对象，调用者负责初始化和释放。
  static LeaderWatcher* create(Threads<ImageCtxT> *threads,
                               librados::IoCtx &io_ctx,
                               leader_watcher::Listener *listener) {
    return new LeaderWatcher(threads, io_ctx, listener);
  }

  // 借用共享线程和池监听器，用本地连接标识本实例。
  LeaderWatcher(Threads<ImageCtxT> *threads, librados::IoCtx &io_ctx,
                leader_watcher::Listener *listener);
  // 销毁前应先结束成员跟踪和定时调度。
  ~LeaderWatcher() override;

  // 同步等待观察注册结果，选主在后台继续。
  int init();
  // 等待锁、观察和定时任务依次退出。
  void shut_down();

  // 异步创建选主对象并注册观察，失败由同一回调返回。
  void init(Context *on_finish);
  // 保存独立的关闭回调，允许锁的阶段回调先完成。
  void shut_down(Context *on_finish);

  // 供池重放器检查重新注册观察时发现的封禁。
  bool is_blocklisted() const;
  // 已取得锁且尚在准备成员表时也返回真。
  bool is_leader() const;
  // 仅识别普通释放前阶段，关闭流程有独立的锁状态。
  bool is_releasing_leader() const;
  // 有可用的本机身份或持锁者缓存时才填写输出。
  bool get_leader_instance_id(std::string *instance_id) const;
  // 仅当前领导者会异步发起让位。
  void release_leader();
  // 用本次成员快照覆盖输出，尚无跟踪器时返回空列表。
  void list_instances(std::vector<std::string> *instance_ids);

  // 返回本地 RADOS 客户端编号的字符串形式。
  std::string get_instance_id();

private:
  /**
   * @verbatim
   *
   *  <uninitialized> <------------------------------ WAIT_FOR_TASKS
   *     | (init)            ^                                ^
   *     v                   *                                |
   *  CREATE_OBJECT  * * * * *  (error)               UNREGISTER_WATCH
   *     |                   *                                ^
   *     v                   *                                |
   *  REGISTER_WATCH * * * * *                        SHUT_DOWN_LEADER_LOCK
   *     |                                                    ^
   *     |           (no leader heartbeat and acquire failed) |
   *     | BREAK_LOCK <-------------------------------------\ |
   *     |    |                 (no leader heartbeat)       | | (shut down)
   *     |    |  /----------------------------------------\ | |
   *     |    |  |              (lock_released received)    | |
   *     |    |  |  /-------------------------------------\ | |
   *     |    |  |  |                   (lock_acquired or | | |
   *     |    |  |  |                 heartbeat received) | | |
   *     |    |  |  |       (ENOENT)        /-----------\ | | |
   *     |    |  |  |  * * * * * * * * * *  |           | | | |
   *     v    v  v  v  v  (error)        *  v           | | | |
   *  ACQUIRE_LEADER_LOCK  * * * * *> GET_LOCKER ---> <secondary>
   *     |                   *                           ^
   * ....|...................*....................  .....|.....................
   * .   v                   *                   .  .    |       post_release .
   * .INIT_INSTANCES * * * * *                   .  .NOTIFY_LOCK_RELEASED     .
   * .   |                                       .  .....^.....................
   * .   v                                       .       |
   * .NOTIFY_LISTENER                            .   RELEASE_LEADER_LOCK
   * .   |                                       .       ^
   * .   v                                       .  .....|.....................
   * .NOTIFY_LOCK_ACQUIRED                       .  .    |                    .
   * .   |                          post_acquire .  .SHUT_DOWN_INSTANCES      .
   * ....|........................................  .    ^                    .
   *     v                                          .    |                    .
   *  <leader> -----------------------------------> .NOTIFY_LISTENER          .
   *            (shut_down, release_leader,         .             pre_release .
   *             notify error)                      ...........................
   * @endverbatim
   */

  // 把成员跟踪器的批量变动转交给池级监听器。
  struct InstancesListener : public instances::Listener {
    // 回指拥有此适配器的观察者，借此访问外部监听器。
    LeaderWatcher* leader_watcher;

    // 绑定宿主，后续成员事件沿用同一个监听器。
    InstancesListener(LeaderWatcher* leader_watcher)
      : leader_watcher(leader_watcher) {
    }

    // 让池重放器获知可参与镜像分配的新实例。
    void handle_added(const InstanceIds& instance_ids) override {
      leader_watcher->m_listener->handle_instances_added(instance_ids);
    }

    // 通知上层重新考虑已移除实例负责的镜像。
    void handle_removed(const InstanceIds& instance_ids) override {
      leader_watcher->m_listener->handle_instances_removed(instance_ids);
    }
  };

  // 把托管锁的三个转换阶段接到池角色切换流程。
  class LeaderLock : public librbd::ManagedLock<ImageCtxT> {
  public:
    // 通过基类访问托管锁自身的互斥量和状态。
    typedef librbd::ManagedLock<ImageCtxT> Parent;

    // 在被观察的同一对象上申请独占锁，破锁时按配置封禁旧连接。
    LeaderLock(librados::IoCtx& ioctx, librbd::AsioEngine& asio_engine,
               const std::string& oid, LeaderWatcher *watcher,
               bool blocklist_on_break_lock,
               uint32_t blocklist_expire_seconds)
      : Parent(ioctx, asio_engine, oid, watcher,
               librbd::managed_lock::EXCLUSIVE, blocklist_on_break_lock,
               blocklist_expire_seconds),
        watcher(watcher) {
    }

    // 在锁状态互斥量下同时识别接管中和稳定持锁两种状态。
    bool is_leader() const {
      std::lock_guard locker{Parent::m_lock};
      return Parent::is_state_post_acquiring() || Parent::is_state_locked();
    }

    // 检查普通释放前状态，关闭时的清理虽共用钩子却不匹配此判断。
    bool is_releasing_leader() const {
      std::lock_guard locker{Parent::m_lock};
      return Parent::is_state_pre_releasing();
    }

  protected:
    // 先发布已持锁状态，再交由观察者异步准备领导职责。
    void post_acquire_lock_handler(int r, Context *on_finish) {
      // 申请失败时保持原状态，仍需把错误交回托管锁。
      if (r == 0) {
        // lock is owned at this point
	std::lock_guard locker{Parent::m_lock};
        // 让接下来的监听器选择接管分支。
        Parent::set_state_post_acquiring();
      }
      // 离开基类锁作用域再进入观察者，避免与角色查询反向取锁。
      watcher->handle_post_acquire_leader_lock(r, on_finish);
    }
    // 主动让位和关闭共用解锁前的业务清理。
    void pre_release_lock_handler(bool shutting_down,
                                  Context *on_finish) {
      watcher->handle_pre_release_leader_lock(on_finish);
    }
    // 实际解锁结果决定能否向其他实例广播。
    void post_release_lock_handler(bool shutting_down, int r,
                                   Context *on_finish) {
      watcher->handle_post_release_leader_lock(r, on_finish);
    }
  private:
    // 宿主持有这把锁，阶段回调通过此指针返回宿主。
    LeaderWatcher *watcher;
  };

  // 将解码后的消息类型和本次应答上下文一起分派。
  struct HandlePayloadVisitor : public boost::static_visitor<void> {
    // 由观察者根据本机角色决定是否调整选举。
    LeaderWatcher *leader_watcher;
    // 每条通知只移交给一个载荷处理函数完成应答。
    Context *on_notify_ack;

    // 绑定这次通知对应的观察者和应答句柄。
    HandlePayloadVisitor(LeaderWatcher *leader_watcher, Context *on_notify_ack)
      : leader_watcher(leader_watcher), on_notify_ack(on_notify_ack) {
    }

    // 由具体载荷类型选择重载，未知类型也有应答路径。
    template <typename Payload>
    inline void operator()(const Payload &payload) const {
      leader_watcher->handle_payload(payload, on_notify_ack);
    }
  };

  // 让查询输出和完成回调具有相同的异步生命周期。
  struct C_GetLocker : public Context {
    // 查询完成后由原观察者决定是否重试或破锁。
    LeaderWatcher *leader_watcher;
    // 托管锁在回调前填入持锁者身份和锁凭据。
    librbd::managed_lock::Locker locker;

    // 记住发起这一轮查询的观察者。
    C_GetLocker(LeaderWatcher *leader_watcher)
      : leader_watcher(leader_watcher) {
    }

    // 在上下文销毁前把结果交给选举逻辑。
    void finish(int r) override {
      leader_watcher->handle_get_locker(r, locker);
    }
  };

  // 到期动作在定时器锁和观察者锁下执行。
  typedef void (LeaderWatcher<ImageCtxT>::*TimerCallback)();

  // 上轮异步工作未结束时，只保留最后一次到期的动作。
  struct C_TimerGate : public Context {
    // 由宿主的在途计数决定何时允许继续。
    LeaderWatcher *leader_watcher;

    // 保存动作要求的领导身份，执行前重新核对。
    bool leader = false;
    // 新的到期动作可以覆盖尚未执行的回调。
    TimerCallback timer_callback = nullptr;

    // 等待期间观察者由关闭流程负责保活。
    C_TimerGate(LeaderWatcher *leader_watcher)
      : leader_watcher(leader_watcher) {
    }

    // 上轮计数归零时先腾出等待位置，再尝试执行最新动作。
    void finish(int r) override {
      leader_watcher->m_timer_gate = nullptr;
      leader_watcher->execute_timer_task(leader, timer_callback);
    }
  };

  // 借用池间共享的定时器、工作队列和异步引擎。
  Threads<ImageCtxT> *m_threads;
  // 由池重放器提供，接收角色转换和实例变更。
  leader_watcher::Listener *m_listener;

  // 把领导任期内的成员事件转给池重放器。
  InstancesListener m_instances_listener;
  // 保护持锁者缓存、阶段回调和成员跟踪器，调度时还需定时器锁。
  mutable ceph::mutex m_lock;
  // 数值型客户端编号用于过滤自己发出的通知。
  uint64_t m_notifier_id;
  // 字符串形式供成员表和上层实例路由使用。
  std::string m_instance_id;
  // 独占锁决定池级协调权，生命周期由观察者管理。
  LeaderLock *m_leader_lock;
  // 初始化与各锁转换阶段串行复用此完成槽。
  Context *m_on_finish = nullptr;
  // 非空表示已开始关闭，阻止普通任务再次排期。
  Context *m_on_shut_down_finish = nullptr;
  // 记录本轮申请次数，结合持锁者变化判断是否需要破锁。
  uint64_t m_acquire_attempts = 0;
  // 暂存监听器或接管广播的错误，供申请结束时决定是否让位。
  int m_ret_val = 0;
  // 仅在接管后创建，解锁前停止并销毁。
  Instances<ImageCtxT> *m_instances = nullptr;
  // 从托管锁读取的远端持锁者，空凭据表示尚无可用身份。
  librbd::managed_lock::Locker m_locker;

  // 重新观察遇到封禁后置位，供上层重建连接。
  bool m_blocklisted = false;

  // 一次计数覆盖从定时触发到最后一个异步步骤的完整链路。
  AsyncOpTracker m_timer_op_tracker;
  // 尚可从定时器撤销的事件，到期即清空。
  Context *m_timer_task = nullptr;
  // 已到期但仍等待上轮结束的动作，与未到期事件分开保存。
  C_TimerGate *m_timer_gate = nullptr;

  // 本轮心跳的应答与超时集合，只用应答刷新成员。
  librbd::watcher::NotifyResponse m_heartbeat_response;

  // 已持观察者锁的调用者直接查询托管锁。
  bool is_leader(ceph::mutex &m_lock) const;
  // 在同一临界区辨别本机是否仍处于释放前阶段。
  bool is_releasing_leader(ceph::mutex &m_lock) const;

  // 仅撤销未到期事件，不取消已经发出的异步操作。
  void cancel_timer_task();
  // 延迟以心跳周期为单位，只有收尾动作可在关闭中排期。
  void schedule_timer_task(const std::string &name,
                           int delay_factor, bool leader,
                           TimerCallback callback, bool shutting_down);
  // 再验角色后为整条异步链登记一次在途操作。
  void execute_timer_task(bool leader, TimerCallback timer_callback);

  // 非排他创建所有实例共用的选主对象。
  void create_leader_object();
  // 创建成功才注册观察，否则交还初始化错误。
  void handle_create_leader_object(int r);

  // 在争锁前接入选主通知。
  void register_watch();
  // 注册成功安排首次争锁，随即结束初始化。
  void handle_register_watch(int r);

  // 先让托管锁完成必要的让位步骤。
  void shut_down_leader_lock();
  // 即使锁关闭失败也继续注销观察。
  void handle_shut_down_leader_lock(int r);

  // 异步移除选主对象上的观察。
  void unregister_watch();
  // 注销返回后仍需等待已启动的定时工作。
  void handle_unregister_watch(int r);

  // 通过同一调度机制把关闭排到在途操作之后。
  void wait_for_tasks();
  // 在工作队列上完成关闭，允许调用者释放对象。
  void handle_wait_for_tasks();

  // 以查询到的旧持锁者为目标强制破锁。
  void break_leader_lock();
  // 旧锁消失可直接争锁，其他错误延迟重试。
  void handle_break_leader_lock(int r);

  // 可选择丢弃旧身份和次数，再按心跳周期延迟查询。
  void schedule_get_locker(bool reset_leader, uint32_t delay_factor);
  // 异步读取实际持锁者供选举判断。
  void get_locker();
  // 区分无锁、查询失败、换主和连续争锁失败。
  void handle_get_locker(int r, librbd::managed_lock::Locker& locker);

  // 按允许漏收的心跳数换算下一次争锁时间。
  void schedule_acquire_leader_lock(uint32_t delay_factor);
  // 递增尝试次数后发起一次非等待式申请。
  void acquire_leader_lock();
  // 申请失败查询对手，成功后检查接管错误再发送心跳。
  void handle_acquire_leader_lock(int r);

  // 启动包括业务退出在内的托管锁释放流程。
  void release_leader_lock();
  // 释放成功后留出其他实例接管的时间。
  void handle_release_leader_lock(int r);

  // 为本次任期创建并初始化成员跟踪器。
  void init_instances();
  // 初始化失败回传锁钩子，成功再通知池重放器。
  void handle_init_instances(int r);

  // 在上层让位后停止成员跟踪。
  void shut_down_instances();
  // 释放成员表后才允许实际解锁。
  void handle_shut_down_instances(int r);

  // 按当前角色排队调用接管或让位钩子。
  void notify_listener();
  // 保存上层结果，继续广播接管或销毁成员表。
  void handle_notify_listener(int r);

  // 将接管事件发给选主对象的观察者。
  void notify_lock_acquired();
  // 决定是否开放成员事件并结束接管钩子。
  void handle_notify_lock_acquired(int r);

  // 实际解锁后通知其他实例重新查锁。
  void notify_lock_released();
  // 将广播结果交回释放后钩子。
  void handle_notify_lock_released(int r);

  // 领导者广播心跳并收集各观察者的应答。
  void notify_heartbeat();
  // 用实际应答更新成员活跃性或因发送错误让位。
  void handle_notify_heartbeat(int r);

  // 持锁成功后接管成员管理，失败直接返回。
  void handle_post_acquire_leader_lock(int r, Context *on_finish);
  // 等待上层和成员跟踪器退出后才放行解锁。
  void handle_pre_release_leader_lock(Context *on_finish);
  // 仅在实际释放成功时广播让位。
  void handle_post_release_leader_lock(int r, Context *on_finish);

  // 过滤自身通知，解码后移交唯一的应答上下文。
  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist &bl) override;

  // 重新观察后检查封禁或尝试更新锁凭据。
  void handle_rewatch_complete(int r) override;

  // 已知持锁者时用心跳推迟下一次争锁。
  void handle_heartbeat(Context *on_ack);
  // 收到接管事件后重新确认实际持锁者。
  void handle_lock_acquired(Context *on_ack);
  // 收到释放事件后查锁以处理并发接管。
  void handle_lock_released(Context *on_ack);

  // 心跳载荷交给超时调度逻辑。
  void handle_payload(const leader_watcher::HeartbeatPayload &payload,
                      Context *on_notify_ack);
  // 接管载荷触发身份刷新。
  void handle_payload(const leader_watcher::LockAcquiredPayload &payload,
                      Context *on_notify_ack);
  // 释放载荷触发重新查锁。
  void handle_payload(const leader_watcher::LockReleasedPayload &payload,
                      Context *on_notify_ack);
  // 兼容未知消息，直接确认接收。
  void handle_payload(const leader_watcher::UnknownPayload &payload,
                      Context *on_notify_ack);
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_LEADER_WATCHER_H
