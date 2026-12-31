// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "LeaderWatcher.h"
#include "common/Cond.h"
#include "common/Timer.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "include/stringify.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/watcher/Types.h"
#include "Threads.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::LeaderWatcher: " \
                           << this << " " << __func__ << ": "
namespace rbd {
namespace mirror {

using namespace leader_watcher;

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 将本地池连接、通知身份和选主锁绑定到同一观察者。
template <typename I>
LeaderWatcher<I>::LeaderWatcher(Threads<I> *threads, librados::IoCtx &io_ctx,
                                leader_watcher::Listener *listener)
  // 在池的选主对象上收发通知，回调沿用共享工作队列。
  : Watcher(io_ctx, threads->work_queue, RBD_MIRROR_LEADER),
    m_threads(threads), m_listener(listener), m_instances_listener(this),
    m_lock(ceph::make_mutex("rbd::mirror::LeaderWatcher " +
			    io_ctx.get_pool_name())),
    // 同一客户端编号既用于识别自发通知，也用作上层实例名。
    m_notifier_id(librados::Rados(io_ctx).get_instance_id()),
    m_instance_id(stringify(m_notifier_id)),
    // 破锁时启用旧客户端封禁，配置值给出封禁秒数。
    m_leader_lock(new LeaderLock(m_ioctx, *m_threads->asio_engine, m_oid, this,
                                 true, m_cct->_conf.get_val<uint64_t>(
                                   "rbd_blocklist_expire_seconds"))) {
}

// 析构只回收托管锁，成员表和定时事件须在此前退出。
template <typename I>
LeaderWatcher<I>::~LeaderWatcher() {
  ceph_assert(m_instances == nullptr);
  ceph_assert(m_timer_task == nullptr);

  delete m_leader_lock;
}

// 返回构造时固定的本地身份，不随选举结果变化。
template <typename I>
std::string LeaderWatcher<I>::get_instance_id() {
  return m_instance_id;
}

// 同步调用者只等待选主观察注册结束。
template <typename I>
int LeaderWatcher<I>::init() {
  C_SaferCond init_ctx;
  // 将栈上条件交给异步入口，等待期间保持其有效。
  init(&init_ctx);
  return init_ctx.wait();
}

// 启动初始化，创建对象和注册观察共用一个完成回调。
template <typename I>
void LeaderWatcher<I>::init(Context *on_finish) {
  dout(10) << "notifier_id=" << m_notifier_id << dendl;

  // 在观察者锁下占用阶段回调槽，防止覆盖尚未完成的操作。
  std::lock_guard locker{m_lock};

  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;

  // 先保证被观察对象存在，再接入通知。
  create_leader_object();
}

// 各个实例均可发起创建，已有选主对象可以复用。
template <typename I>
void LeaderWatcher<I>::create_leader_object() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  librados::ObjectWriteOperation op;
  // 非排他创建允许其他实例先一步建好对象。
  op.create(false);

  // 用完成回调接收对象操作的实际结果。
  librados::AioCompletion *aio_comp = create_rados_callback<
    LeaderWatcher<I>, &LeaderWatcher<I>::handle_create_leader_object>(this);
  // 返回零只说明提交成功，注册观察要等回调。
  int r = m_ioctx.aio_operate(m_oid, aio_comp, &op);
  ceph_assert(r == 0);
  // 放掉提交方引用，异步请求仍持有完成对象。
  aio_comp->release();
}

// 创建成功移交给注册步骤，失败则结束初始化。
template <typename I>
void LeaderWatcher<I>::handle_create_leader_object(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    // 持锁决定继续使用还是取走初始化回调。
    std::lock_guard locker{m_lock};

    // 只有对象就绪才允许注册，成功路径保留原回调。
    if (r == 0) {
      register_watch();
      return;
    }

    derr << "error creating " << m_oid << " object: " << cpp_strerror(r)
         << dendl;

    // 取走回调并清空槽位，失败路径不会发起争锁。
    std::swap(on_finish, m_on_finish);
  }
  // 锁外返回创建错误，允许调用者立即清理。
  on_finish->complete(r);
}

// 将注册结果转到工作队列，避免在当前锁内重入。
template <typename I>
void LeaderWatcher<I>::register_watch() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
      LeaderWatcher<I>, &LeaderWatcher<I>::handle_register_watch>(this));

  // 由基类维护选主对象的观察句柄。
  librbd::Watcher::register_watch(ctx);
}

// 观察成功后立即安排首次争锁，注册失败则停止启动。
template <typename I>
void LeaderWatcher<I>::handle_register_watch(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    // 按定时器回调的取锁顺序同时保护排期和阶段回调。
    std::lock_guard timer_locker(m_threads->timer_lock);
    std::lock_guard locker{m_lock};

    // 注册失败时没有可用于争锁的观察句柄。
    if (r < 0) {
      derr << "error registering leader watcher for " << m_oid << " object: "
           << cpp_strerror(r) << dendl;
    } else {
      // 零延迟仍经过定时器，争锁结果由后续回调处理。
      schedule_acquire_leader_lock(0);
    }

    ceph_assert(m_on_finish != nullptr);
    // 在争锁钩子复用槽位前取出初始化回调。
    std::swap(on_finish, m_on_finish);
  }

  // 返回观察注册结果，此时尚不能据此认定本机持锁。
  on_finish->complete(r);
}

// 同步等待最后的关闭任务从工作队列返回。
template <typename I>
void LeaderWatcher<I>::shut_down() {
  C_SaferCond shut_down_ctx;
  shut_down(&shut_down_ctx);
  // 等待期间无需持有观察者锁，后台回调可继续收尾。
  int r = shut_down_ctx.wait();
  ceph_assert(r == 0);
}

// 先阻止普通任务重新排期，再关闭锁和观察。
template <typename I>
void LeaderWatcher<I>::shut_down(Context *on_finish) {
  dout(10) << dendl;

  // 联合持锁让关闭标志和撤销事件对定时回调同时生效。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};

  ceph_assert(m_on_shut_down_finish == nullptr);
  // 独立保存关闭回调，正在运行的锁钩子仍可用原槽位。
  m_on_shut_down_finish = on_finish;
  // 撤销尚未到期的事件，在途操作留给最后的等待步骤。
  cancel_timer_task();
  // 保留观察直到托管锁完成让位所需的通知。
  shut_down_leader_lock();
}

// 让托管锁按当前状态决定是否需要执行释放钩子。
template <typename I>
void LeaderWatcher<I>::shut_down_leader_lock() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 通过队列接收关闭结果，避免在持锁提交时同步重入。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
      LeaderWatcher<I>, &LeaderWatcher<I>::handle_shut_down_leader_lock>(this));

  // 锁关闭完成后才轮到注销观察。
  m_leader_lock->shut_down(ctx);
}

// 锁层返回错误也要继续拆除通知入口。
template <typename I>
void LeaderWatcher<I>::handle_shut_down_leader_lock(int r) {
  dout(10) << "r=" << r << dendl;

  // 在观察者锁内发起下一阶段，串行访问观察状态。
  std::lock_guard locker{m_lock};

  // 此错误只记日志，不中断后续清理。
  if (r < 0) {
    derr << "error shutting down leader lock: " << cpp_strerror(r) << dendl;
  }

  // 锁不再需要观察句柄，可以注销。
  unregister_watch();
}

// 将基类注销结果转回工作队列后再等待定时链。
template <typename I>
void LeaderWatcher<I>::unregister_watch() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
      LeaderWatcher<I>, &LeaderWatcher<I>::handle_unregister_watch>(this));

  // 由基类注销实际的对象观察。
  librbd::Watcher::unregister_watch(ctx);
}

// 无论注销结果如何，都要等已启动的定时工作结束。
template <typename I>
void LeaderWatcher<I>::handle_unregister_watch(int r) {
  dout(10) << "r=" << r << dendl;

  // 记录注销失败，最终关闭回调仍按正常路径完成。
  if (r < 0) {
    derr << "error unregistering leader watcher for " << m_oid << " object: "
         << cpp_strerror(r) << dendl;
  }
  // 通过定时任务自身的串行机制等待旧操作。
  wait_for_tasks();
}

// 安排一个关闭期间仍允许执行的零延迟任务。
template <typename I>
void LeaderWatcher<I>::wait_for_tasks() {
  dout(10) << dendl;

  // 同时锁住定时事件和角色状态，防止与旧任务交错排期。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};
  // 锁已经关闭，按非领导者角色排到旧操作之后。
  schedule_timer_task("wait for tasks", 0, false,
                      &LeaderWatcher<I>::handle_wait_for_tasks, true);
}

// 最后一个定时动作只负责交还关闭回调。
template <typename I>
void LeaderWatcher<I>::handle_wait_for_tasks() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_on_shut_down_finish != nullptr);

  // 等待动作自身也占用一次计数，先归还再通知外层。
  ceph_assert(!m_timer_op_tracker.empty());
  m_timer_op_tracker.finish_op();

  // 将最终完成移出定时回调，避免调用者在持锁期间销毁宿主。
  auto ctx = new LambdaContext([this](int r) {
      Context *on_finish;
      {
        // ensure lock isn't held when completing shut down
	std::lock_guard locker{m_lock};
        ceph_assert(m_on_shut_down_finish != nullptr);
        // 在观察者锁内取出关闭时保存的回调。
        on_finish = m_on_shut_down_finish;
      }
      // 关闭接口统一返回成功，前面的清理错误只记录日志。
      on_finish->complete(0);
    });
  // 由工作队列执行最终通知。
  m_work_queue->queue(ctx, 0);
}

// 报告重新观察时检测到的客户端封禁。
template <typename I>
bool LeaderWatcher<I>::is_blocklisted() const {
  std::lock_guard locker{m_lock};
  return m_blocklisted;
}

// 对外查询角色时先取得观察者锁。
template <typename I>
bool LeaderWatcher<I>::is_leader() const {
  std::lock_guard locker{m_lock};
  return is_leader(m_lock);
}

// 已持观察者锁时直接读取托管锁的阶段。
template <typename I>
bool LeaderWatcher<I>::is_leader(ceph::mutex &lock) const {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 角色以本地锁状态为准，远端持锁者缓存可能过期。
  bool leader = m_leader_lock->is_leader();
  dout(10) << leader << dendl;
  return leader;
}

// 提供释放前阶段的独立查询入口。
template <typename I>
bool LeaderWatcher<I>::is_releasing_leader() const {
  std::lock_guard locker{m_lock};
  return is_releasing_leader(m_lock);
}

// 复用调用者持有的观察者锁检查让位阶段。
template <typename I>
bool LeaderWatcher<I>::is_releasing_leader(ceph::mutex &lock) const {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 托管锁在自身互斥量下识别释放前钩子。
  bool releasing = m_leader_lock->is_releasing_leader();
  dout(10) << releasing << dendl;
  return releasing;
}

// 在一次加锁期间判断本机角色和缓存的远端身份。
template <typename I>
bool LeaderWatcher<I>::get_leader_instance_id(std::string *instance_id) const {
  dout(10) << dendl;

  std::lock_guard locker{m_lock};

  // 本机持锁或处于普通释放前阶段时仍返回本机编号，关闭前阶段不在此列。
  if (is_leader(m_lock) || is_releasing_leader(m_lock)) {
    *instance_id = m_instance_id;
    return true;
  }

  // 有有效锁凭据时才从远端实体提取客户端编号。
  if (!m_locker.cookie.empty()) {
    *instance_id = stringify(m_locker.entity.num());
    return true;
  }

  // 尚未查到持锁者时保留调用者原有输出。
  return false;
}

// 主动让位只对当前已持锁的实例生效。
template <typename I>
void LeaderWatcher<I>::release_leader() {
  dout(10) << dendl;

  // 将角色检查和释放请求放在同一观察者临界区。
  std::lock_guard locker{m_lock};
  // 跟随者或已进入释放前阶段的实例无需重复申请释放。
  if (!is_leader(m_lock)) {
    return;
  }

  // 这里只提交释放，实际解锁需等监听器退出。
  release_leader_lock();
}

// 在成员跟踪器可能被销毁前复制当前实例列表。
template <typename I>
void LeaderWatcher<I>::list_instances(std::vector<std::string> *instance_ids) {
  dout(10) << dendl;

  // 用观察者锁固定成员跟踪器的生命周期。
  std::lock_guard locker{m_lock};

  // 先清掉调用者上次结果，尚未建立成员表时自然返回空。
  instance_ids->clear();
  // 跟踪器存在时由它读取内部成员集合。
  if (m_instances != nullptr) {
    m_instances->list(instance_ids);
  }
}

// 只取消仍登记在定时器上的事件。
template <typename I>
void LeaderWatcher<I>::cancel_timer_task() {
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 空指针也可能表示事件已触发，异步链仍在运行。
  if (m_timer_task == nullptr) {
    return;
  }

  dout(10) << m_timer_task << dendl;
  // 定时器锁阻止事件同时到期，有句柄时取消必须成功。
  bool canceled = m_threads->timer->cancel_event(m_timer_task);
  ceph_assert(canceled);
  // 清空句柄使后续排期可安全替换事件。
  m_timer_task = nullptr;
}

// 同一时刻仅保留一个未到期事件，到期后与在途工作串行。
template <typename I>
void LeaderWatcher<I>::schedule_timer_task(const std::string &name,
                                           int delay_factor, bool leader,
                                           TimerCallback timer_callback,
                                           bool shutting_down) {
  // 定时器锁保护事件和等待者，观察者锁保护关闭与角色状态。
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 关闭开始后只有专门的等待任务可替换已有事件。
  if (!shutting_down && m_on_shut_down_finish != nullptr) {
    return;
  }

  // 新的心跳或锁通知会改变下一次检查的时点。
  cancel_timer_task();

  // 捕获排期时要求的角色和动作，执行时还要复查角色。
  m_timer_task = new LambdaContext(
    [this, leader, timer_callback](int r) {
      ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
      // 事件已被定时器取出，不能再通过原句柄撤销。
      m_timer_task = nullptr;

      // 无在途链时补取观察者锁，直接进入角色检查。
      if (m_timer_op_tracker.empty()) {
	std::lock_guard locker{m_lock};
        execute_timer_task(leader, timer_callback);
        return;
      }

      // old timer task is still running -- do not start next
      // task until the previous task completes
      // 只注册一个归零回调，后续到期任务共用它。
      if (m_timer_gate == nullptr) {
        m_timer_gate = new C_TimerGate(this);
        // 最后一次结束计数会同步唤起等待者。
        m_timer_op_tracker.wait_for_ops(m_timer_gate);
      }
      // 等待期间以最后到期的角色和动作为准。
      m_timer_gate->leader = leader;
      m_timer_gate->timer_callback = timer_callback;
    });

  // 将周期倍数换算为秒，零倍表示尽快调度。
  int after = delay_factor * m_cct->_conf.get_val<uint64_t>(
    "rbd_mirror_leader_heartbeat_interval");

  dout(10) << "scheduling " << name << " after " << after << " sec (task "
           << m_timer_task << ")" << dendl;
  // 交给共享定时器，等待时间本身不占在途计数。
  m_threads->timer->add_event_after(after, m_timer_task);
}

// 立即触发和等待归零两条路径在此汇合。
template <typename I>
void LeaderWatcher<I>::execute_timer_task(bool leader,
                                          TimerCallback timer_callback) {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_timer_op_tracker.empty());

  // 排队期间角色可能变化，丢弃已不适用的动作。
  if (is_leader(m_lock) != leader) {
    return;
  }

  // 先计数再调用，后续异步步骤共同负责一次结束。
  m_timer_op_tracker.start_op();
  (this->*timer_callback)();
}

// 接到实际争锁结果后决定是否开始本任期的准备。
template <typename I>
void LeaderWatcher<I>::handle_post_acquire_leader_lock(int r,
                                                       Context *on_finish) {
  dout(10) << "r=" << r << dendl;

  // 申请失败时没有成员表需要建立。
  if (r < 0) {
    // 已有持锁者是正常竞争，其余错误单独记录。
    if (r == -EAGAIN) {
      dout(10) << "already locked" << dendl;
    } else {
      derr << "error acquiring leader lock: " << cpp_strerror(r) << dendl;
    }
    // 将原错误交回托管锁，外层申请回调再查询持锁者。
    on_finish->complete(r);
    return;
  }

  // 持锁保存接管钩子，直到成员表和监听器准备结束。
  std::lock_guard locker{m_lock};
  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;
  // 清除上一轮通知错误，避免本次接管被误判失败。
  m_ret_val = 0;

  // 先建立成员表，暂缓向上层派发成员事件。
  init_instances();
}

// 在实际解锁前等待池重放器停止领导职责。
template <typename I>
void LeaderWatcher<I>::handle_pre_release_leader_lock(Context *on_finish) {
  dout(10) << dendl;

  // 将释放前回调独占保存在阶段槽，成员表关闭后再取走。
  std::lock_guard locker{m_lock};
  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;
  // 进入新的释放阶段，清除接管阶段留下的结果。
  m_ret_val = 0;

  // 先让上层退出，再拆除其依赖的成员表。
  notify_listener();
}

// 仅在底层解锁成功时向其他实例宣布释放。
template <typename I>
void LeaderWatcher<I>::handle_post_release_leader_lock(int r,
                                                       Context *on_finish) {
  dout(10) << "r=" << r << dendl;

  // 解锁失败直接结束钩子，避免发出错误的让位信号。
  if (r < 0) {
    on_finish->complete(r);
    return;
  }

  // 持锁保留释放后回调，交由广播完成路径取走。
  std::lock_guard locker{m_lock};
  ceph_assert(m_on_finish == nullptr);
  m_on_finish = on_finish;

  // 唤醒其他实例重新检查当前锁归属。
  notify_lock_released();
}

// 达到重试阈值后针对缓存的持锁者发起破锁。
template <typename I>
void LeaderWatcher<I>::break_leader_lock() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_timer_op_tracker.empty());

  // 缺少凭据时沿用本次计数先查锁，不能猜测破锁目标。
  if (m_locker.cookie.empty()) {
    get_locker();
    return;
  }

  // 破锁结果经工作队列返回，再决定如何争锁。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
      LeaderWatcher<I>, &LeaderWatcher<I>::handle_break_leader_lock>(this));

  // 强制破锁仍指定已查询的持锁者，封禁策略由构造参数决定。
  m_leader_lock->break_lock(m_locker, true, ctx);
}

// 破锁成功或目标已消失时，在同一条任务链内立即争锁。
template <typename I>
void LeaderWatcher<I>::handle_break_leader_lock(int r) {
  dout(10) << "r=" << r << dendl;

  // 同时保护下一次排期和本轮计数的结束。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};
  ceph_assert(!m_timer_op_tracker.empty());

  // 关闭已接管后续工作，只归还当前计数。
  if (m_leader_lock->is_shutdown()) {
    dout(10) << "canceling due to shutdown" << dendl;
    m_timer_op_tracker.finish_op();
    return;
  }

  // 除目标已消失外的错误都退回延迟争锁路径。
  if (r < 0 && r != -ENOENT) {
    derr << "error breaking leader lock: " << cpp_strerror(r)  << dendl;
    // 下轮由新事件计数，本轮在此结束。
    schedule_acquire_leader_lock(1);
    m_timer_op_tracker.finish_op();
    return;
  }

  // 旧锁已不再是依据，清除身份和尝试次数。
  m_locker = {};
  m_acquire_attempts = 0;
  // 沿用破锁任务的计数，申请回调负责后续收尾。
  acquire_leader_lock();
}

// 以心跳周期为单位安排跟随者查询持锁者。
template <typename I>
void LeaderWatcher<I>::schedule_get_locker(bool reset_leader,
                                           uint32_t delay_factor) {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 换主通知或查询错误会使旧身份和连续失败次数失效。
  if (reset_leader) {
    m_locker = {};
    m_acquire_attempts = 0;
  }

  // 查询仅对跟随者有效，关闭时不再新增。
  schedule_timer_task("get locker", delay_factor, false,
                      &LeaderWatcher<I>::get_locker, false);
}

// 让异步上下文同时保存查询结果和回调目标。
template <typename I>
void LeaderWatcher<I>::get_locker() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_timer_op_tracker.empty());

  // 输出存入堆上上下文，直到工作队列处理完才释放。
  C_GetLocker *get_locker_ctx = new C_GetLocker(this);
  Context *ctx = create_async_context_callback(m_work_queue, get_locker_ctx);

  // 从托管锁查询实际持有者，通知本身不提供可信锁凭据。
  m_leader_lock->get_locker(&get_locker_ctx->locker, ctx);
}

// 根据查询时的锁归属决定争锁、破锁或等待心跳。
template <typename I>
void LeaderWatcher<I>::handle_get_locker(int r,
                                         librbd::managed_lock::Locker& locker) {
  dout(10) << "r=" << r << dendl;

  // 在双锁下核对当前角色并更新缓存和后续排期。
  std::scoped_lock l{m_threads->timer_lock, m_lock};
  ceph_assert(!m_timer_op_tracker.empty());

  // 关闭期间返回的旧查询只需结束在途操作。
  if (m_leader_lock->is_shutdown()) {
    dout(10) << "canceling due to shutdown" << dendl;
    m_timer_op_tracker.finish_op();
    return;
  }

  // 查询返回时若本机已接管，丢弃远端缓存并停止跟随者流程。
  if (is_leader(m_lock)) {
    m_locker = {};
    m_timer_op_tracker.finish_op();
    return;
  }

  // 无持锁者时重置计数，直接沿当前任务链争锁。
  if (r == -ENOENT) {
    m_locker = {};
    m_acquire_attempts = 0;
    acquire_leader_lock();
    return;
  // 其他查询错误无法证明锁空闲。
  } else if (r < 0) {
    derr << "error retrieving leader locker: " << cpp_strerror(r) << dendl;
    // 清空旧判断依据，隔一个心跳周期重查并结束本轮。
    schedule_get_locker(true, 1);
    m_timer_op_tracker.finish_op();
    return;
  }

  bool notify_listener = false;
  // 只有锁记录发生变化才需要通知池重放器。
  if (m_locker != locker) {
    m_locker = locker;
    notify_listener = true;
    // 多次失败后发现新持锁者，不能把旧主的失败次数算给它。
    if (m_acquire_attempts > 1) {
      dout(10) << "new lock owner detected -- resetting heartbeat counter"
               << dendl;
      m_acquire_attempts = 0;
    }
  }

  // 按申请次数判断破锁阈值，漏收心跳数只控制等待时长。
  if (m_acquire_attempts >= m_cct->_conf.get_val<uint64_t>(
        "rbd_mirror_leader_max_acquire_attempts_before_break")) {
    dout(0) << "breaking leader lock after " << m_acquire_attempts << " "
            << "failed attempts to acquire" << dendl;
    // 破锁回调接手本轮计数，暂不派发持锁者变化。
    break_leader_lock();
    return;
  }

  // 先安排心跳缺失时的争锁，期间收到心跳可重新计时。
  schedule_acquire_leader_lock(1);

  // 身份未变时无需排队通知，直接结束本轮。
  if (!notify_listener) {
    m_timer_op_tracker.finish_op();
    return;
  }

  // 外部监听器在工作队列运行，避免持双锁调用上层。
  auto ctx = new LambdaContext(
    [this](int r) {
      std::string instance_id;
      // 排队期间身份可能过期，执行时重新取得可用编号。
      if (get_leader_instance_id(&instance_id)) {
        // 将最新的领导者身份交给上层更新路由。
        m_listener->update_leader_handler(instance_id);
      }
      // 归还计数可能同步执行等待动作，因此需重新取得双锁。
      std::scoped_lock locker{m_threads->timer_lock, m_lock};
      m_timer_op_tracker.finish_op();
    });
  // 在通知真正执行完之前保留本轮在途计数。
  m_work_queue->queue(ctx, 0);
}

// 把争锁延迟换算为允许漏收的心跳周期数。
template <typename I>
void LeaderWatcher<I>::schedule_acquire_leader_lock(uint32_t delay_factor) {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 首次争锁传零，常规重试传一以等待完整的失联窗口。
  schedule_timer_task("acquire leader lock",
                      delay_factor *
                        m_cct->_conf.get_val<uint64_t>("rbd_mirror_leader_max_missed_heartbeats"),
                      false, &LeaderWatcher<I>::acquire_leader_lock, false);
}

// 在同一条定时任务链上尝试一次独占申请。
template <typename I>
void LeaderWatcher<I>::acquire_leader_lock() {
  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_timer_op_tracker.empty());

  // 每次实际发出申请才计数，单纯等待不累加。
  ++m_acquire_attempts;
  dout(10) << "acquire_attempts=" << m_acquire_attempts << dendl;

  // 通过工作队列接收包含接管钩子结果的申请完成通知。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
      LeaderWatcher<I>, &LeaderWatcher<I>::handle_acquire_leader_lock>(this));
  // 只尝试一次，遇到竞争由本观察者决定何时再试。
  m_leader_lock->try_acquire_lock(ctx);
}

// 将申请结果与接管期间暂存的通知错误合并判断。
template <typename I>
void LeaderWatcher<I>::handle_acquire_leader_lock(int r) {
  dout(10) << "r=" << r << dendl;

  // 在双锁下决定继续当前链还是结束并让位。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};
  ceph_assert(!m_timer_op_tracker.empty());

  // 关闭期间不再启动查锁或心跳。
  if (m_leader_lock->is_shutdown()) {
    dout(10) << "canceling due to shutdown" << dendl;
    m_timer_op_tracker.finish_op();
    return;
  }

  // 申请失败统一转入查锁，区分正常竞争与其他错误日志。
  if (r < 0) {
    if (r == -EAGAIN) {
      dout(10) << "already locked" << dendl;
    } else {
      derr << "error acquiring lock: " << cpp_strerror(r) << dendl;
    }

    // 查询继续占用本轮计数，以便按实际持锁者判断是否破锁。
    get_locker();
    return;
  }

  // 本机已持锁，清除跟随期间积累的身份和次数。
  m_locker = {};
  m_acquire_attempts = 0;

  // 接管钩子可能返回成功但另存了监听器或广播错误。
  if (m_ret_val) {
    dout(5) << "releasing due to error on notify" << dendl;
    // 发起独立的释放流程并结束本次选举任务。
    release_leader_lock();
    m_timer_op_tracker.finish_op();
    return;
  }

  // 首次心跳直接沿用争锁任务的在途计数。
  notify_heartbeat();
}

// 将让位请求提交给托管锁，由其驱动释放前后钩子。
template <typename I>
void LeaderWatcher<I>::release_leader_lock() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 把最终结果转到队列，避免释放回调在观察者锁内重入。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
      LeaderWatcher<I>, &LeaderWatcher<I>::handle_release_leader_lock>(this));

  // 此处不直接销毁成员表，释放前钩子负责有序退出。
  m_leader_lock->release_lock(ctx);
}

// 主动释放完成后决定是否恢复跟随者排期。
template <typename I>
void LeaderWatcher<I>::handle_release_leader_lock(int r) {
  dout(10) << "r=" << r << dendl;

  // 同时保护角色检查所依赖的状态和新事件。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};

  // 释放报错时本回调不再安排争锁。
  if (r < 0) {
    derr << "error releasing lock: " << cpp_strerror(r) << dendl;
    return;
  }

  // 正常让位后等待一个失联窗口再参与竞争。
  schedule_acquire_leader_lock(1);
}

// 用本机编号和成员事件适配器建立本任期的跟踪器。
template <typename I>
void LeaderWatcher<I>::init_instances() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 同一次接管只能有一个成员跟踪器。
  ceph_assert(m_instances == nullptr);

  // 传入本机身份供跟踪器区分本机与其他实例。
  m_instances = Instances<I>::create(m_threads, m_ioctx, m_instance_id,
                                     m_instances_listener);

  Context *ctx = create_context_callback<
    LeaderWatcher<I>, &LeaderWatcher<I>::handle_init_instances>(this);

  // 异步加载成员，完成后才允许上层接管。
  m_instances->init(ctx);
}

// 成员初始化失败时直接终止接管钩子。
template <typename I>
void LeaderWatcher<I>::handle_init_instances(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  // 初始化未完成，无需走正常的成员关闭流程。
  if (r < 0) {
    std::lock_guard locker{m_lock};
    derr << "error initializing instances: " << cpp_strerror(r) << dendl;
    // 在观察者锁下销毁失败对象并撤销对外可见的指针。
    m_instances->destroy();
    m_instances = nullptr;

    ceph_assert(m_on_finish != nullptr);
    // 取回托管锁等待的接管回调。
    std::swap(m_on_finish, on_finish);
  } else {
    std::lock_guard locker{m_lock};
    // 成员表已就绪，接下来等待池重放器取得领导职责。
    notify_listener();
    return;
  }

  // 锁外返回初始化错误，托管锁会直接释放刚取得的锁，跳过正常让位钩子。
  on_finish->complete(r);
}

// 等上层让位后停止成员跟踪及相关回调。
template <typename I>
void LeaderWatcher<I>::shut_down_instances() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(m_instances != nullptr);

  // 由工作队列接收停止结果，再释放跟踪器。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<LeaderWatcher<I>,
      &LeaderWatcher<I>::handle_shut_down_instances>(this));

  // 成员跟踪器仍须存活到异步关闭结束。
  m_instances->shut_down(ctx);
}

// 销毁成员跟踪器后完成释放前钩子。
template <typename I>
void LeaderWatcher<I>::handle_shut_down_instances(int r) {
  dout(10) << "r=" << r << dendl;
  // 此路径要求成员关闭成功才继续解锁。
  ceph_assert(r == 0);

  Context *on_finish = nullptr;
  {
    // 锁住指针和阶段回调，防止列举成员时并发销毁。
    std::lock_guard locker{m_lock};

    m_instances->destroy();
    m_instances = nullptr;

    ceph_assert(m_on_finish != nullptr);
    // 取走释放前回调，避免与释放后阶段共用同一槽位。
    std::swap(m_on_finish, on_finish);
  }
  // 锁外允许托管锁继续执行实际解锁。
  on_finish->complete(r);
}

// 将上层角色切换和完成处理分别放到工作队列。
template <typename I>
void LeaderWatcher<I>::notify_listener() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 内层回调接收池重放器完成各命名空间切换的结果。
  Context *ctx = create_async_context_callback(
    m_work_queue, create_context_callback<
      LeaderWatcher<I>, &LeaderWatcher<I>::handle_notify_listener>(this));

  // 接管阶段已经算作领导者，释放前阶段走另一分支。
  if (is_leader(m_lock)) {
    ctx = new LambdaContext(
      [this, ctx](int r) {
        // 上层完成接管后才继续广播。
        m_listener->post_acquire_handler(ctx);
      });
  } else {
    ctx = new LambdaContext(
      [this, ctx](int r) {
        // 上层结束领导职责后才允许停止成员跟踪。
        m_listener->pre_release_handler(ctx);
      });
  }
  // 排入外层调用，避免持观察者锁进入池重放器。
  m_work_queue->queue(ctx, 0);
}

// 上层回调返回后沿对应的锁转换阶段继续。
template <typename I>
void LeaderWatcher<I>::handle_notify_listener(int r) {
  dout(10) << "r=" << r << dendl;

  // 锁内记录结果并选择下一步，阶段回调仍由本对象持有。
  std::lock_guard locker{m_lock};

  // 暂存错误，接管路径会在申请结束后检查是否需要让位。
  if (r < 0) {
    derr << "error notifying listener: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
  }

  // 即使上层报错也继续接管广播或释放清理。
  if (is_leader(m_lock)) {
    notify_lock_acquired();
  } else {
    // 让位路径继续拆除成员表，不再发送接管通知。
    shut_down_instances();
  }
}

// 将本机已取得锁的事件编码到选主通知。
template <typename I>
void LeaderWatcher<I>::notify_lock_acquired() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  Context *ctx = create_context_callback<
    LeaderWatcher<I>, &LeaderWatcher<I>::handle_notify_lock_acquired>(this);

  bufferlist bl;
  // 载荷只标明事件类型，接收者另行查询锁记录。
  encode(NotifyMessage{LockAcquiredPayload{}}, bl);

  // 接管只需广播结果，无需收集成员列表。
  send_notify(bl, nullptr, ctx);
}

// 在接管钩子完成前决定能否开始投递成员事件。
template <typename I>
void LeaderWatcher<I>::handle_notify_lock_acquired(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    std::lock_guard locker{m_lock};
    // 部分观察者应答超时可容忍，其余错误留待申请回调处理。
    if (r < 0 && r != -ETIMEDOUT) {
      derr << "error notifying leader lock acquired: " << cpp_strerror(r)
           << dendl;
      m_ret_val = r;
    }

    ceph_assert(m_on_finish != nullptr);
    // 先清空阶段槽，再允许托管锁继续转换。
    std::swap(m_on_finish, on_finish);

    // 监听器和广播均未留下错误时才放开成员事件。
    if (m_ret_val == 0) {
      // listener should be ready for instance add/remove events now
      m_instances->unblock_listener();
    }
  }
  // 钩子统一报告成功，暂存错误由外层申请完成路径触发让位。
  on_finish->complete(0);
}

// 实际解锁后广播释放事件，提示其他实例重新查锁。
template <typename I>
void LeaderWatcher<I>::notify_lock_released() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_lock));

  Context *ctx = create_context_callback<
    LeaderWatcher<I>, &LeaderWatcher<I>::handle_notify_lock_released>(this);

  bufferlist bl;
  // 编码释放事件，不指定接替者。
  encode(NotifyMessage{LockReleasedPayload{}}, bl);

  // 释放广播无需保留各实例应答内容。
  send_notify(bl, nullptr, ctx);
}

// 将释放广播的原始结果交还托管锁。
template <typename I>
void LeaderWatcher<I>::handle_notify_lock_released(int r) {
  dout(10) << "r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    std::lock_guard locker{m_lock};
    // 超时只免去错误日志，下面仍会传回该结果。
    if (r < 0 && r != -ETIMEDOUT) {
      derr << "error notifying leader lock released: " << cpp_strerror(r)
           << dendl;
    }

    ceph_assert(m_on_finish != nullptr);
    // 在锁内取走释放后回调，防止重复完成。
    std::swap(m_on_finish, on_finish);
  }
  // 锁外传回广播结果，实际解锁已在此前结束。
  on_finish->complete(r);
}

// 首次接管和后续周期任务共用同一心跳发送路径。
template <typename I>
void LeaderWatcher<I>::notify_heartbeat() {
  dout(10) << dendl;

  ceph_assert(ceph_mutex_is_locked(m_threads->timer_lock));
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_timer_op_tracker.empty());

  // 失去领导身份后停止本轮，避免继续刷新成员。
  if (!is_leader(m_lock)) {
    dout(5) << "not leader, canceling" << dendl;
    m_timer_op_tracker.finish_op();
    return;
  }

  // 等待通知结果后再决定下一次发送时间。
  Context *ctx = create_context_callback<
    LeaderWatcher<I>, &LeaderWatcher<I>::handle_notify_heartbeat>(this);

  bufferlist bl;
  // 心跳只携带事件类型，成员身份来自应答元数据。
  encode(NotifyMessage{HeartbeatPayload{}}, bl);

  // 清掉上轮应答，避免误把旧响应当成本轮活跃证据。
  m_heartbeat_response.acks.clear();
  // 提供响应容器以便超时时仍能利用已收到的应答。
  send_notify(bl, &m_heartbeat_response, ctx);
}

// 处理心跳结果并按当前角色决定是否维持任期。
template <typename I>
void LeaderWatcher<I>::handle_notify_heartbeat(int r) {
  dout(10) << "r=" << r << dendl;

  // 保护成员表和定时排期，归还计数可能唤醒等待动作。
  std::scoped_lock locker{m_threads->timer_lock, m_lock};
  ceph_assert(!m_timer_op_tracker.empty());

  // 先结束本轮计数，再核对关闭状态和当前角色。
  m_timer_op_tracker.finish_op();
  // 关闭后不再安排周期心跳。
  if (m_leader_lock->is_shutdown()) {
    dout(10) << "canceling due to shutdown" << dendl;
    return;
  // 已经让位时不能再访问原任期的成员表。
  } else if (!is_leader(m_lock)) {
    return;
  }

  // 超时允许处理部分应答，其他发送错误触发主动让位。
  if (r < 0 && r != -ETIMEDOUT) {
    derr << "error notifying heartbeat: " << cpp_strerror(r)
         <<  ", releasing leader" << dendl;
    // 将后续清理交给释放前后钩子，本轮不再重排心跳。
    release_leader_lock();
    return;
  }

  dout(10) << m_heartbeat_response.acks.size() << " acks received, "
           << m_heartbeat_response.timeouts.size() << " timed out" << dendl;

  std::vector<std::string> instance_ids;
  // 只提取实际应答者的客户端编号，超时项不续期。
  for (auto &it: m_heartbeat_response.acks) {
    uint64_t notifier_id = it.first.gid;
    instance_ids.push_back(stringify(notifier_id));
  }
  // 有应答时批量交给跟踪器更新活跃情况。
  if (!instance_ids.empty()) {
    m_instances->acked(instance_ids);
  }

  // 下次发送间隔为一个心跳周期，到期还会复核领导身份。
  schedule_timer_task("heartbeat", 1, true,
                      &LeaderWatcher<I>::notify_heartbeat, false);
}

// 收到心跳时按本机角色决定是否重置争锁等待。
template <typename I>
void LeaderWatcher<I>::handle_heartbeat(Context *on_notify_ack) {
  dout(10) << dendl;

  {
    // 双锁覆盖撤销、计数归零和新事件登记。
    std::scoped_lock locker{m_threads->timer_lock, m_lock};
    // 已持锁时忽略其他心跳，不据此主动让位。
    if (is_leader(m_lock)) {
      dout(5) << "got another leader heartbeat, ignoring" << dendl;
    // 仅在已知持锁者时续等，未知时保留原查锁流程。
    } else if (!m_locker.cookie.empty()) {
      // 取消原截止时间，从这次心跳重新计算失联窗口。
      cancel_timer_task();
      m_acquire_attempts = 0;
      schedule_acquire_leader_lock(1);
    }
  }

  // 即使未调整排期也在锁外确认收到心跳。
  on_notify_ack->complete(0);
}

// 收到其他实例接管通知后核实锁归属。
template <typename I>
void LeaderWatcher<I>::handle_lock_acquired(Context *on_notify_ack) {
  dout(10) << dendl;

  {
    // 将角色判断与替换定时事件置于同一临界区。
    std::scoped_lock locker{m_threads->timer_lock, m_lock};
    // 已经持锁时不因迟到的接管消息更换本机角色。
    if (is_leader(m_lock)) {
      dout(5) << "got another leader lock_acquired, ignoring" << dendl;
    } else {
      // 跟随者取消旧排期，清除旧身份并尽快重查。
      cancel_timer_task();
      schedule_get_locker(true, 0);
    }
  }

  // 应答只确认已处理通知，不等待查锁返回。
  on_notify_ack->complete(0);
}

// 收到释放通知也要检查是否已有其他实例抢先接管。
template <typename I>
void LeaderWatcher<I>::handle_lock_released(Context *on_notify_ack) {
  dout(10) << dendl;

  {
    // 在双锁下替换跟随者的失联等待。
    std::scoped_lock locker{m_threads->timer_lock, m_lock};
    // 本机已接管时旧主的释放事件无需再触发选举。
    if (is_leader(m_lock)) {
      dout(5) << "got another leader lock_released, ignoring" << dendl;
    } else {
      // 立即重查锁，只有查无持锁者才直接尝试接管。
      cancel_timer_task();
      schedule_get_locker(true, 0);
    }
  }

  // 锁外应答，无需等待后续选举结束。
  on_notify_ack->complete(0);
}

// 用通知编号和观察句柄关联一次应答，再按载荷分派。
template <typename I>
void LeaderWatcher<I>::handle_notify(uint64_t notify_id, uint64_t handle,
                                     uint64_t notifier_id, bufferlist &bl) {
  dout(10) << "notify_id=" << notify_id << ", handle=" << handle << ", "
           << "notifier_id=" << notifier_id << dendl;

  // 所有早退路径也必须完成该应答。
  Context *ctx = new C_NotifyAck(this, notify_id, handle);

  // 自发通知只回执，避免自己的广播干扰当前排期。
  if (notifier_id == m_notifier_id) {
    dout(10) << "our own notification, ignoring" << dendl;
    ctx->complete(0);
    return;
  }

  NotifyMessage notify_message;
  try {
    auto iter = bl.cbegin();
    // 从通知缓冲区解析事件类型和对应载荷。
    decode(notify_message, iter);
  // 解码失败仍确认收到，避免发送者一直等待。
  } catch (const buffer::error &err) {
    derr << "error decoding image notification: " << err.what() << dendl;
    ctx->complete(0);
    return;
  }

  // 将应答所有权交给唯一匹配的载荷处理函数。
  std::visit(HandlePayloadVisitor(this, ctx), notify_message.payload);
}

// 重新建立观察后区分客户端封禁和锁凭据更新。
template <typename I>
void LeaderWatcher<I>::handle_rewatch_complete(int r) {
  dout(5) << "r=" << r << dendl;

  // 被封禁的连接不再尝试恢复原锁。
  if (r == -EBLOCKLISTED) {
    dout(1) << "blocklisted detected" << dendl;
    // 池线程通过查询接口发现封禁后会停止，此处写标志未持查询侧的观察者锁。
    m_blocklisted = true;
    return;
  }

  // 其余结果交由托管锁判断是否需要按新观察句柄重新取得锁。
  m_leader_lock->reacquire_lock(nullptr);
}

// 心跳消息由角色判断路径决定是否延长等待。
template <typename I>
void LeaderWatcher<I>::handle_payload(const HeartbeatPayload &payload,
                                      Context *on_notify_ack) {
  dout(10) << "heartbeat" << dendl;

  handle_heartbeat(on_notify_ack);
}

// 接管消息只触发查锁，不直接采信发送者身份。
template <typename I>
void LeaderWatcher<I>::handle_payload(const LockAcquiredPayload &payload,
                                      Context *on_notify_ack) {
  dout(10) << "lock_acquired" << dendl;

  handle_lock_acquired(on_notify_ack);
}

// 释放消息交给跟随者重新确认当前持锁情况。
template <typename I>
void LeaderWatcher<I>::handle_payload(const LockReleasedPayload &payload,
                                      Context *on_notify_ack) {
  dout(10) << "lock_released" << dendl;

  handle_lock_released(on_notify_ack);
}

// 未知类型不改变选举状态，仍完成协议应答。
template <typename I>
void LeaderWatcher<I>::handle_payload(const UnknownPayload &payload,
                                      Context *on_notify_ack) {
  dout(10) << "unknown" << dendl;

  on_notify_ack->complete(0);
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::LeaderWatcher<librbd::ImageCtx>;
