// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/ManagedLock.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Watcher.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/managed_lock/AcquireRequest.h"
#include "librbd/managed_lock/BreakRequest.h"
#include "librbd/managed_lock/GetLockerRequest.h"
#include "librbd/managed_lock/ReleaseRequest.h"
#include "librbd/managed_lock/ReacquireRequest.h"
#include "librbd/managed_lock/Types.h"
#include "librbd/managed_lock/Utils.h"
#include "cls/lock/cls_lock_client.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ManagedLock: " << this << " " \
                           <<  __func__ << ": "

namespace librbd {

using std::string;
using namespace managed_lock;

namespace {

// 将已经构造的锁请求推迟到工作队列中发送。
template <typename R>
struct C_SendLockRequest : public Context {
  // 请求自身管理发送后的生命周期，队列这里只保留入口指针。
  R* request;
  // 包装请求供只接收 Context 的工作队列调用。
  explicit C_SendLockRequest(R* request) : request(request) {
  }
  // 队列唤醒时才启动请求，实际结果走请求自带的回调。
  void finish(int r) override {
    request->send();
  }
};

// 把独立于动作队列的查询和破锁纳入关闭等待范围。
struct C_Tracked : public Context {
  // 借用管理器的在途计数器，关闭流程等它归零。
  AsyncOpTracker &tracker;
  // 保存业务方的完成回调，先交付结果再退出计数。
  Context *ctx;
  // 创建包装时立即登记，覆盖请求提交到回调返回的整个区间。
  C_Tracked(AsyncOpTracker &tracker, Context *ctx)
    : tracker(tracker), ctx(ctx) {
    tracker.start_op();
  }
  // 包装对象销毁时才减计数，避免关闭早于业务回调返回。
  ~C_Tracked() override {
    tracker.finish_op();
  }
  // 原样转交底层查询或破锁结果。
  void finish(int r) override {
    ctx->complete(r);
  }
};

} // anonymous namespace

using librbd::util::create_context_callback;
using librbd::util::unique_lock_name;
using managed_lock::util::decode_lock_cookie;
using managed_lock::util::encode_lock_cookie;

// 将目标对象、锁模式及破锁策略固定在管理器中，初始不持锁。
template <typename I>
ManagedLock<I>::ManagedLock(librados::IoCtx &ioctx, AsioEngine& asio_engine,
                            const string& oid, Watcher *watcher, Mode mode,
                            bool blocklist_on_break_lock,
                            uint32_t blocklist_expire_seconds)
  : m_lock(ceph::make_mutex(unique_lock_name("librbd::ManagedLock<I>::m_lock", this))),
    m_ioctx(ioctx), m_cct(reinterpret_cast<CephContext *>(ioctx.cct())),
    m_asio_engine(asio_engine),
    // 后续发送和阶段回调通过同一引擎提供的工作队列移交。
    m_work_queue(asio_engine.get_work_queue()),
    m_oid(oid),
    m_watcher(watcher),
    m_mode(mode),
    m_blocklist_on_break_lock(blocklist_on_break_lock),
    m_blocklist_expire_seconds(blocklist_expire_seconds),
    m_state(STATE_UNLOCKED) {
}

// 销毁前核对没有仍需本实例推进的持锁或过渡阶段。
template <typename I>
ManagedLock<I>::~ManagedLock() {
  // 在状态锁下检查是否已关闭、已释放或从未初始化。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_SHUTDOWN || m_state == STATE_UNLOCKED ||
              m_state == STATE_UNINITIALIZED);
  // 未初始化对象可能跳过正常关闭，仍要等待独立请求结束。
  if (m_state == STATE_UNINITIALIZED) {
    // never initialized -- ensure any in-flight ops are complete
    // since we wouldn't expect shut_down to be invoked
    C_SaferCond ctx;
    // 让最后一个在途操作唤醒条件变量，已空时可直接完成。
    m_async_op_tracker.wait_for_ops(&ctx);
    ctx.wait();
  }
  // 其他允许销毁的路径也必须已清空查询和破锁计数。
  ceph_assert(m_async_op_tracker.empty());
}

// 读取本地状态快照，不向对象端发起验证。
template <typename I>
bool ManagedLock<I>::is_lock_owner() const {
  std::lock_guard locker{m_lock};

  return is_lock_owner(m_lock);
}

// 按当前阶段判断是否仍承担持锁者职责。
template <typename I>
bool ManagedLock<I>::is_lock_owner(ceph::mutex &lock) const {

  ceph_assert(ceph_mutex_is_locked(m_lock));

  bool lock_owner;

  // 标识更新、取锁后处理及释放准备期间仍视为本端持锁。
  switch (m_state) {
  case STATE_LOCKED:
  case STATE_REACQUIRING:
  case STATE_PRE_SHUTTING_DOWN:
  case STATE_POST_ACQUIRING:
  case STATE_PRE_RELEASING:
    lock_owner = true;
    break;
  // 进入实际释放或关闭阶段后，本地已不再声明所有权。
  default:
    lock_owner = false;
    break;
  }

  ldout(m_cct, 20) << lock_owner << dendl;
  return lock_owner;
}

// 在动作队列末尾登记关闭，并处理无法等到监听恢复的申请。
template <typename I>
void ManagedLock<I>::shut_down(Context *on_shut_down) {
  ldout(m_cct, 10) << dendl;

  // 将重复关闭检查与队列操作串行化。
  std::lock_guard locker{m_lock};
  ceph_assert(!is_state_shutdown());

  // 等待注册的申请没有底层请求可回调，关闭时主动结束它。
  if (m_state == STATE_WAITING_FOR_REGISTER) {
    // abort stalled acquire lock state
    ldout(m_cct, 10) << "woke up waiting (re)acquire" << dendl;
    // 只有两种取锁动作会因缺少句柄停在这里。
    Action active_action = get_active_action();
    ceph_assert(active_action == ACTION_TRY_LOCK ||
                active_action == ACTION_ACQUIRE_LOCK);
    // 通知原等待者重新开始，恢复未持锁状态后才能继续关闭。
    complete_active_action(STATE_UNLOCKED, -ERESTART);
  }

  // 已在执行的其他动作仍先走完，关闭排队后新申请会被拒绝。
  execute_action(ACTION_SHUT_DOWN, on_shut_down);
}

// 主动申请允许镜像层在冲突时向现持锁方请求让锁。
template <typename I>
void ManagedLock<I>::acquire_lock(Context *on_acquired) {
  int r = 0;
  {
    // 同时检查稳定状态和队列，避免跨过已排队的释放直接报成功。
    std::lock_guard locker{m_lock};
    // 关闭已开始或排队时交由上层重新发起操作。
    if (is_state_shutdown()) {
      r = -ERESTART;
    } else if (m_state != STATE_LOCKED || !m_actions_contexts.empty()) {
      ldout(m_cct, 10) << dendl;
      // 有其他排队动作时即使当前持锁也要入队，由主动申请动作接管回调。
      execute_action(ACTION_ACQUIRE_LOCK, on_acquired);
      return;
    }
  }

  // 快速路径在互斥锁外回调，允许调用方立即查询所有权。
  if (on_acquired != nullptr) {
    on_acquired->complete(r);
  }
}

// 试取锁独立排队，使派生类能在竞争时选择不等待对端。
template <typename I>
void ManagedLock<I>::try_acquire_lock(Context *on_acquired) {
  int r = 0;
  {
    std::lock_guard locker{m_lock};
    // 已进入关闭流程时拒绝新的尝试。
    if (is_state_shutdown()) {
      r = -ERESTART;
    } else if (m_state != STATE_LOCKED || !m_actions_contexts.empty()) {
      ldout(m_cct, 10) << dendl;
      // 只要尚未稳定持锁或队列非空，就单独登记试取，避免与主动申请合并。
      execute_action(ACTION_TRY_LOCK, on_acquired);
      return;
    }
  }

  // 无需排队时直接交付已持锁或关闭的结果。
  if (on_acquired != nullptr) {
    on_acquired->complete(r);
  }
}

// 普通释放只在已经无锁且没有其他动作时可以省略。
template <typename I>
void ManagedLock<I>::release_lock(Context *on_released) {
  int r = 0;
  {
    std::lock_guard locker{m_lock};
    // 关闭动作自行负责必要的解锁，不再追加普通释放。
    if (is_state_shutdown()) {
      r = -ERESTART;
    } else if (m_state != STATE_UNLOCKED || !m_actions_contexts.empty()) {
      ldout(m_cct, 10) << dendl;
      // 即使当前无锁，前序动作也可能随后取锁，因此仍须登记释放。
      execute_action(ACTION_RELEASE_LOCK, on_released);
      return;
    }
  }

  // 退出状态锁后通知无需再解锁或需要重启的调用方。
  if (on_released != nullptr) {
    on_released->complete(r);
  }
}

// 监听恢复既可重启停住的申请，也可为已有所有权更新标识。
template <typename I>
void ManagedLock<I>::reacquire_lock(Context *on_reacquired) {
  {
    std::lock_guard locker{m_lock};

    // 两种等待状态都有尚未完成的申请，直接重用原队首。
    if (m_state == STATE_WAITING_FOR_REGISTER ||
        m_state == STATE_WAITING_FOR_LOCK) {
      // restart the acquire lock process now that watch is valid
      ldout(m_cct, 10) << "woke up waiting (re)acquire" << dendl;
      Action active_action = get_active_action();
      ceph_assert(active_action == ACTION_TRY_LOCK ||
                  active_action == ACTION_ACQUIRE_LOCK);
      // 重新检查最新句柄，原申请结果仍交给原来的等待者。
      execute_next_action();
    } else if (!is_state_shutdown() &&
               (m_state == STATE_LOCKED ||
                m_state == STATE_ACQUIRING ||
                m_state == STATE_POST_ACQUIRING)) {
      // interlock the lock operation with other state ops
      ldout(m_cct, 10) << dendl;
      // 尚未关闭且处于持锁或取锁阶段才登记更新，轮到执行时还会复查。
      execute_action(ACTION_REACQUIRE_LOCK, on_reacquired);
      return;
    }
  }

  // ignore request if shutdown or not in a locked-related state
  // 仅唤醒原申请或无需更新时，本次调用直接成功，不等待原申请结束。
  if (on_reacquired != nullptr) {
    on_reacquired->complete(0);
  }
}

// 在动作队列之外查询对象持锁者，关闭仍须等待查询回调。
template <typename I>
void ManagedLock<I>::get_locker(managed_lock::Locker *locker,
                                Context *on_finish) {
  ldout(m_cct, 10) << dendl;

  int r;
  {
    // 在同一锁内检查关闭和登记请求，避免关闭遗漏并发查询。
    std::lock_guard l{m_lock};
    // 已停止接收请求时不触碰输出缓冲。
    if (is_state_shutdown()) {
      r = -ERESTART;
    } else {
      // 先登记再发送，回调返回后由包装对象销账。
      on_finish = new C_Tracked(m_async_op_tracker, on_finish);
      // 按预期锁模式查询，结果写入调用方提供的持锁者结构。
      auto req = managed_lock::GetLockerRequest<I>::create(
        m_ioctx, m_oid, m_mode == EXCLUSIVE, locker, on_finish);
      req->send();
      return;
    }
  }

  // 拒绝路径未创建计数包装，在锁外直接完成。
  on_finish->complete(r);
}

// 按指定持锁者身份发起破锁，本端被认定为持锁者时拒绝。
template <typename I>
void ManagedLock<I>::break_lock(const managed_lock::Locker &locker,
                                bool force_break_lock, Context *on_finish) {
  ldout(m_cct, 10) << dendl;

  int r;
  {
    // 在状态锁下把本地所有权判断与在途登记连起来。
    std::lock_guard l{m_lock};
    // 关闭后不能再启动独立的破锁请求。
    if (is_state_shutdown()) {
      r = -ERESTART;
    } else if (is_lock_owner(m_lock)) {
      // 即使要求强制破锁，也不能绕过本地持锁检查。
      r = -EBUSY;
    } else {
      // 让关闭等待整个破锁流程及其最终回调。
      on_finish = new C_Tracked(m_async_op_tracker, on_finish);
      // 传入封禁开关和秒数，强制标志仅允许跳过活跃监听者的阻拦。
      auto req = managed_lock::BreakRequest<I>::create(
        m_ioctx, m_asio_engine, m_oid, locker, m_mode == EXCLUSIVE,
        m_blocklist_on_break_lock, m_blocklist_expire_seconds, force_break_lock,
        on_finish);
      // 由请求核对远端持锁者，提交后通过包装回调交付结果。
      req->send();
      return;
    }
  }

  // 未发送请求时在锁外返回重启或忙错误。
  on_finish->complete(r);
}

// 用对象端断言核实本端记录的持锁身份。
template <typename I>
int ManagedLock<I>::assert_header_locked() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectReadOperation op;
  {
    // 在锁内把模式、当前标识和监听锁标签写入同一次读操作。
    std::lock_guard locker{m_lock};
    rados::cls::lock::assert_locked(&op, RBD_LOCK_NAME,
                                    (m_mode == EXCLUSIVE ? ClsLockType::EXCLUSIVE :
                                                           ClsLockType::SHARED),
                                    m_cookie,
                                    managed_lock::util::get_watcher_lock_tag());
  }

  // 放开本地互斥锁再同步访问对象，结果只反映断言执行时的情况。
  int r = m_ioctx.operate(m_oid, &op, nullptr);
  // 区分客户端被封禁、锁不存在和持锁者不符，保留其他访问错误。
  if (r < 0) {
    if (r == -EBLOCKLISTED) {
      ldout(m_cct, 5) << "client is not lock owner -- client blocklisted"
                      << dendl;
    } else if (r == -ENOENT) {
      ldout(m_cct, 5) << "client is not lock owner -- no lock detected"
                      << dendl;
    } else if (r == -EBUSY) {
      ldout(m_cct, 5) << "client is not lock owner -- owned by different client"
                      << dendl;
    } else {
      lderr(m_cct) << "failed to verify lock ownership: " << cpp_strerror(r)
                   << dendl;
    }

    // 将对象端错误原样传回，调用者可据此区分不同失败原因。
    return r;
  }

  return 0;
}

// 默认没有未持锁关闭时的额外资源，直接传递结果。
template <typename I>
void ManagedLock<I>::shutdown_handler(int r, Context *on_finish) {
  on_finish->complete(r);
}

// 通用锁无需准备镜像资源，可立即进入取锁阶段。
template <typename I>
void ManagedLock<I>::pre_acquire_lock_handler(Context *on_finish) {
  on_finish->complete(0);
}

// 默认不改写取锁结果，交给基类完成动作。
template <typename I>
void  ManagedLock<I>::post_acquire_lock_handler(int r, Context *on_finish) {
  on_finish->complete(r);
}

// 默认无需排空镜像操作，普通释放与关闭均允许继续。
template <typename I>
void  ManagedLock<I>::pre_release_lock_handler(bool shutting_down,
                                               Context *on_finish) {
  on_finish->complete(0);
}

// 通用锁没有额外的释放后处理，保留此前结果。
template <typename I>
void  ManagedLock<I>::post_release_lock_handler(bool shutting_down, int r,
                                                Context *on_finish) {
  on_finish->complete(r);
}

// 默认直接交还标识更新结果，失败由状态机决定回退。
template <typename I>
void ManagedLock<I>::post_reacquire_lock_handler(int r, Context *on_finish) {
  on_finish->complete(r);
}

// 判断是否必须等当前异步阶段返回，避免同一队首被重复启动。
template <typename I>
bool ManagedLock<I>::is_transition_state() const {
  switch (m_state) {
  // 等待注册或对端时虽无底层取锁请求在执行，队首仍被占用。
  case STATE_ACQUIRING:
  case STATE_WAITING_FOR_REGISTER:
  case STATE_REACQUIRING:
  case STATE_RELEASING:
  case STATE_PRE_SHUTTING_DOWN:
  case STATE_SHUTTING_DOWN:
  case STATE_INITIALIZING:
  case STATE_WAITING_FOR_LOCK:
  case STATE_POST_ACQUIRING:
  case STATE_PRE_RELEASING:
    return true;
  // 这些阶段没有正在推进的异步步骤，能否接单由各入口另行判断。
  case STATE_UNLOCKED:
  case STATE_LOCKED:
  case STATE_SHUTDOWN:
  case STATE_UNINITIALIZED:
    break;
  }
  return false;
}

// 在状态锁内按动作种类合并等待者，搜索范围包括正在执行的队首。
template <typename I>
void ManagedLock<I>::append_context(Action action, Context *ctx) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 遍历整个队列，遇到首个同类动作就停止，即使中间隔着其他类型。
  for (auto &action_ctxs : m_actions_contexts) {
    if (action == action_ctxs.first) {
      // 空回调只要求执行动作，无需向等待列表添加元素。
      if (ctx != nullptr) {
        action_ctxs.second.push_back(ctx);
      }
      // 已复用现有动作，不再追加同类队列项。
      return;
    }
  }

  Contexts contexts;
  // 新动作可没有等待者，例如更新标识失败后的内部释放。
  if (ctx != nullptr) {
    contexts.push_back(ctx);
  }
  // 将新动作和它的首批回调一起移到队尾。
  m_actions_contexts.push_back({action, std::move(contexts)});
}

// 先登记请求，再判断是否需要当前调用负责启动队首。
template <typename I>
void ManagedLock<I>::execute_action(Action action, Context *ctx) {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 先完成合并，确保同步结束的动作也能通知本次调用方。
  append_context(action, ctx);
  // 过渡过程中由已有回调或唤醒路径继续驱动。
  if (!is_transition_state()) {
    execute_next_action();
  }
}

// 调用方持有互斥锁，按当前队首分派且暂不出队。
template <typename I>
void ManagedLock<I>::execute_next_action() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_actions_contexts.empty());
  switch (get_active_action()) {
  // 两类申请共用对象取锁流程，遇到竞争时再区分策略。
  case ACTION_ACQUIRE_LOCK:
  case ACTION_TRY_LOCK:
    send_acquire_lock();
    break;
  // 重新监听后单独处理标识更新。
  case ACTION_REACQUIRE_LOCK:
    send_reacquire_lock();
    break;
  // 普通交锁允许准备失败后保留所有权。
  case ACTION_RELEASE_LOCK:
    send_release_lock();
    break;
  // 关闭根据当时是否持锁选择清理路径。
  case ACTION_SHUT_DOWN:
    send_shutdown();
    break;
  // 未知动作没有对应的完成路径，不能静默丢弃。
  default:
    ceph_abort();
    break;
  }
}

// 队首记录当前动作类型，在完成或转交回调前始终保留。
template <typename I>
typename ManagedLock<I>::Action ManagedLock<I>::get_active_action() const {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_actions_contexts.empty());
  return m_actions_contexts.front().first;
}

// 先提交本地状态再通知等待者，回调可能重入并启动后续动作。
template <typename I>
void ManagedLock<I>::complete_active_action(State next_state, int r) {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  ceph_assert(!m_actions_contexts.empty());

  // 移出整组回调，重入提交的同类请求不会混入本轮结果。
  ActionContexts action_contexts(std::move(m_actions_contexts.front()));
  m_actions_contexts.pop_front();
  // 在解锁前发布目标状态，后续回调查询时状态可能已被先执行的回调改变。
  m_state = next_state;

  // 临时释放互斥锁，避免外部回调再次申请同一把锁。
  m_lock.unlock();
  // 按登记顺序向本轮合并的每个等待者交付相同结果。
  for (auto ctx : action_contexts.second) {
    ctx->complete(r);
  }
  // 恢复调用方的持锁约定，重新检查回调期间发生的变化。
  m_lock.lock();

  // 仅当没有其他路径启动新阶段且队列仍有动作时继续。
  if (!is_transition_state() && !m_actions_contexts.empty()) {
    execute_next_action();
  }
}

// 关闭从排队时生效，不能只检查当前正在执行的阶段。
template <typename I>
bool ManagedLock<I>::is_state_shutdown() const {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 持锁关闭的准备阶段已拒绝新申请，普通释放准备仍允许申请排队。
  switch (m_state) {
  case STATE_PRE_SHUTTING_DOWN:
  case STATE_SHUTTING_DOWN:
  case STATE_SHUTDOWN:
    return true;
  default:
    break;
  }

  // 前序动作尚在执行时，通过队尾识别已经登记的关闭。
  return (!m_actions_contexts.empty() &&
          m_actions_contexts.back().first == ACTION_SHUT_DOWN);
}

// 为本轮申请选择监听句柄，缺少句柄时保留动作等待恢复。
template <typename I>
void ManagedLock<I>::send_acquire_lock() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 前一个动作可能已取得锁，轮到当前申请时先复查。
  if (m_state == STATE_LOCKED) {
    complete_active_action(STATE_LOCKED, 0);
    return;
  }

  ldout(m_cct, 10) << dendl;

  // 每次重启都重新读取监听句柄，避免复用已经失效的注册身份。
  uint64_t watch_handle = m_watcher->get_watch_handle();
  // 零句柄不能生成本轮持锁标识。
  if (watch_handle == 0) {
    // 已知客户端被封禁时立即失败，不能指望重新注册来继续。
    if (m_watcher->is_blocklisted()) {
      lderr(m_cct) << "watcher not registered - client blocklisted" << dendl;
      complete_active_action(STATE_UNLOCKED, -EBLOCKLISTED);
    } else {
      lderr(m_cct) << "watcher not registered - delaying request" << dendl;
      // 保留队首等待重新监听，恢复回调会再次执行该动作。
      m_state = STATE_WAITING_FOR_REGISTER;

      // shut down might race w/ release/re-acquire of the lock
      // 若回退申请与关闭相遇，不能让已排队的关闭一直等待注册。
      if (is_state_shutdown()) {
        complete_active_action(STATE_UNLOCKED, -ERESTART);
      }
    }
    return;
  }

  // 进入申请阶段后，后续请求只排队，不会再次发起同一轮取锁。
  m_state = STATE_ACQUIRING;
  // 把监听句柄写进锁标识，供其他客户端核对持锁者是否仍在监听。
  m_cookie = encode_lock_cookie(watch_handle);

  // 在工作队列调用派生类准备逻辑，避免持状态锁进入镜像层。
  m_work_queue->queue(new LambdaContext([this](int r) {
    pre_acquire_lock_handler(create_context_callback<
        ManagedLock<I>, &ManagedLock<I>::handle_pre_acquire_lock>(this));
  }));
}

// 准备结束后决定是否向对象提交实际取锁请求。
template <typename I>
void ManagedLock<I>::handle_pre_acquire_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 准备失败直接进入统一结果路径，跳过对象操作。
  if (r < 0) {
    handle_acquire_lock(r);
    return;
  }

  using managed_lock::AcquireRequest;
  // 将对象、监听身份、锁模式以及处理旧持锁者的封禁策略交给申请请求。
  AcquireRequest<I>* req = AcquireRequest<I>::create(
    m_ioctx, m_watcher, m_asio_engine, m_oid, m_cookie, m_mode == EXCLUSIVE,
    m_blocklist_on_break_lock, m_blocklist_expire_seconds,
    create_context_callback<
        ManagedLock<I>, &ManagedLock<I>::handle_acquire_lock>(this));
  // 请求先查持锁者，发现锁模式或标签不兼容就返回 -EBUSY，不尝试破锁。
  m_work_queue->queue(new C_SendLockRequest<AcquireRequest<I>>(req), 0);
}

// 先根据申请结果记录所有权，再让派生类决定如何向等待者报告。
template <typename I>
void ManagedLock<I>::handle_acquire_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  if (r == -EBUSY || r == -EAGAIN || r == -EROFS) {
    ldout(m_cct, 5) << "unable to acquire exclusive lock" << dendl;
  } else if (r < 0) {
    lderr(m_cct) << "failed to acquire exclusive lock: " << cpp_strerror(r)
               << dendl;
  } else {
    ldout(m_cct, 5) << "successfully acquired exclusive lock" << dendl;
  }

  // 将底层是否取得锁与后处理返回码分开，试取失败也可能向上返回零。
  m_post_next_state = (r < 0 ? STATE_UNLOCKED : STATE_LOCKED);

  // 捕获原始结果并在工作队列启动后处理，动作此时尚未完成。
  m_work_queue->queue(new LambdaContext([this, r](int ret) {
    post_acquire_lock_handler(r, create_context_callback<
        ManagedLock<I>, &ManagedLock<I>::handle_post_acquire_lock>(this));
  }));
}

// 结合底层所有权和后处理结果决定是否回滚或保留队首。
template <typename I>
void ManagedLock<I>::handle_post_acquire_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 在状态锁下协调后处理完成和对端通知可能触发的重试。
  std::lock_guard locker{m_lock};

  // 对象锁已经取得但镜像准备失败，先退锁再向调用方报告错误。
  if (r < 0 && m_post_next_state == STATE_LOCKED) {
    // release_lock without calling pre and post handlers
    revert_to_unlock_state(r);
  } else if (r != -ECANCELED) {
    // fail the lock request
    // 按底层结果选状态并报告后处理结果，取消码则让等待中的队首留在原位。
    complete_active_action(m_post_next_state, r);
  }
}

// 直接撤销本次申请已取得的锁，避免再次进入常规镜像清理流程。
template <typename I>
void ManagedLock<I>::revert_to_unlock_state(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  using managed_lock::ReleaseRequest;
  // 使用本轮申请的标识提交释放，捕获最初的后处理错误。
  ReleaseRequest<I>* req = ReleaseRequest<I>::create(m_ioctx, m_watcher,
      m_work_queue, m_oid, m_cookie,
      new LambdaContext([this, r](int ret) {
        std::lock_guard locker{m_lock};
        // ReleaseRequest 会把底层解锁结果归一为零，此处检查的是回调契约。
        ceph_assert(ret == 0);
        // 等释放回调到达后恢复未持锁，并将原始准备错误交给等待者。
        complete_active_action(STATE_UNLOCKED, r);
      }));
  // 将回滚请求交给工作队列，回调前仍占用当前动作。
  m_work_queue->queue(new C_SendLockRequest<ReleaseRequest<I>>(req));
}

// 为恢复后的监听身份更新锁标识，无法原地更新时重新走交锁流程。
template <typename I>
void ManagedLock<I>::send_reacquire_lock() {
  ceph_assert(ceph_mutex_is_locked(m_lock));

  // 前序申请可能失败或锁已释放，无现有锁时无需更新。
  if (m_state != STATE_LOCKED) {
    complete_active_action(m_state, 0);
    return;
  }

  ldout(m_cct, 10) << dendl;
  // 标记更新进行中，期间仍认为本端持锁。
  m_state = STATE_REACQUIRING;

  // 重新读取恢复后的句柄，排队期间监听可能再次失效。
  uint64_t watch_handle = m_watcher->get_watch_handle();
  // 失去有效句柄时无法更新，按丢锁路径安排释放和重新申请。
  if (watch_handle == 0) {
    // watch (re)failed while recovering
    lderr(m_cct) << "aborting reacquire due to invalid watch handle"
                 << dendl;

    // treat double-watch failure as a lost lock and invoke the
    // release/acquire handlers
    // 非关闭时将等待者移交后续申请，避免在此提前报告恢复完成。
    release_acquire_lock();
    // 结束更新动作并让排队的释放从持锁状态开始。
    complete_active_action(STATE_LOCKED, 0);
    return;
  }

  // 新标识单独保存，更新失败时仍需用旧标识释放。
  m_new_cookie = encode_lock_cookie(watch_handle);
  // 仅在标识未变且破锁会封禁旧客户端时省去对象端更新。
  if (m_cookie == m_new_cookie && m_blocklist_on_break_lock) {
    ldout(m_cct, 10) << "skipping reacquire since cookie still valid"
                     << dendl;
    // 这条路径已持有状态锁，使用不再加锁的完成函数。
    auto ctx = create_context_callback<
      ManagedLock, &ManagedLock<I>::handle_no_op_reacquire_lock>(this);
    // 即使未发送更新请求也要给派生类重新广播持锁的机会。
    post_reacquire_lock_handler(0, ctx);
    return;
  }

  // 为真实的对象端更新安装会重新获取状态锁的完成函数。
  auto ctx = create_context_callback<
    ManagedLock, &ManagedLock<I>::handle_reacquire_lock>(this);
  ctx = new LambdaContext([this, ctx](int r) {
      // 先让派生类处理更新结果，再回到基类决定是否回退。
      post_reacquire_lock_handler(r, ctx);
    });

  using managed_lock::ReacquireRequest;
  // 用原标识定位现有锁，在对象端按模式替换为新标识。
  ReacquireRequest<I>* req = ReacquireRequest<I>::create(m_ioctx, m_oid,
      m_cookie, m_new_cookie, m_mode == EXCLUSIVE, ctx);
  // 工作队列负责启动请求，完成前不修改当前标识。
  m_work_queue->queue(new C_SendLockRequest<ReacquireRequest<I>>(req));
}

// 处理异步更新的最终结果，必要时把等待者迁移到新的申请。
template <typename I>
void ManagedLock<I>::handle_reacquire_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 与排队关闭互斥，决定还能否补排恢复动作。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_REACQUIRING);

  // 旧对象端不支持更新和其他更新失败都走相同回退路径。
  if (r < 0) {
    if (r == -EOPNOTSUPP) {
      ldout(m_cct, 10) << "updating lock is not supported" << dendl;
    } else {
      lderr(m_cct) << "failed to update lock cookie: " << cpp_strerror(r)
                   << dendl;
    }

    // 保留旧标识，供后续释放请求使用。
    release_acquire_lock();
  } else {
    // 更新成功后才让以后的断言和释放使用新标识。
    m_cookie = m_new_cookie;
  }

  // 结束更新阶段，已转移的回调将由后续取锁动作完成。
  complete_active_action(STATE_LOCKED, 0);
}

// 省略对象端更新时沿用调用方持有的状态锁，直接回到稳定持锁。
template <typename I>
void ManagedLock<I>::handle_no_op_reacquire_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;
  ceph_assert(m_state == STATE_REACQUIRING);
  // 快速路径只接受成功结果，不走异步失败回退。
  ceph_assert(r >= 0);
  complete_active_action(STATE_LOCKED, 0);
}

// 将原地更新转换为释放和申请，并保留等待者的完成语义。
template <typename I>
void ManagedLock<I>::release_acquire_lock() {
  assert(ceph_mutex_is_locked(m_lock));

  // 若关闭已排队，等待者留在更新动作上，由调用方以零完成，随后由关闭路径清理。
  if (!is_state_shutdown()) {
    // queue a release and re-acquire of the lock since cookie cannot
    // be updated on older OSDs
    // 释放和申请都会复用队列中的同类动作，已有申请不会因这次登记而移到释放之后。
    execute_action(ACTION_RELEASE_LOCK, nullptr);

    ceph_assert(!m_actions_contexts.empty());
    // 队首仍是当前更新动作，后面可能已有其他类型的动作。
    ActionContexts &action_contexts(m_actions_contexts.front());

    // reacquire completes when the request lock completes
    Contexts contexts;
    // 移走所有等待者，防止结束当前更新动作时提前通知。
    std::swap(contexts, action_contexts.second);
    // 没有外部等待者也要恢复所有权。
    if (contexts.empty()) {
      execute_action(ACTION_ACQUIRE_LOCK, nullptr);
    } else {
      // 将每个原始等待者并入主动申请，共享最终申请结果。
      for (auto ctx : contexts) {
        execute_action(ACTION_ACQUIRE_LOCK, ctx);
      }
    }
  }
}

// 普通释放先让派生类停止使用持锁资源。
template <typename I>
void ManagedLock<I>::send_release_lock() {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 动作排队期间可能已经失去所有权，此时无需再次解锁。
  if (m_state == STATE_UNLOCKED) {
    complete_active_action(STATE_UNLOCKED, 0);
    return;
  }

  ldout(m_cct, 10) << dendl;
  // 准备阶段仍算持锁，镜像层已停止接收新的管理请求。
  m_state = STATE_PRE_RELEASING;

  // 在工作队列传入非关闭标志，允许清理失败时放弃本次释放。
  m_work_queue->queue(new LambdaContext([this](int r) {
    pre_release_lock_handler(false, create_context_callback<
        ManagedLock<I>, &ManagedLock<I>::handle_pre_release_lock>(this));
  }));
}

// 普通释放准备结束后才决定是否发送对象解锁。
template <typename I>
void ManagedLock<I>::handle_pre_release_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  {
    // 在互斥锁下切换到释放阶段，使本地查询停止认定本端持锁。
    std::lock_guard locker{m_lock};
    ceph_assert(m_state == STATE_PRE_RELEASING);
    m_state = STATE_RELEASING;
  }

  // 准备失败不发解锁请求，将错误交给统一的状态选择逻辑。
  if (r < 0) {
    handle_release_lock(r);
    return;
  }

  using managed_lock::ReleaseRequest;
  // 绑定当前标识，只对本轮持有的对象锁发起释放。
  ReleaseRequest<I>* req = ReleaseRequest<I>::create(m_ioctx, m_watcher,
      m_work_queue, m_oid, m_cookie,
      create_context_callback<
        ManagedLock<I>, &ManagedLock<I>::handle_release_lock>(this));
  // 发送交给队列，实际结果通过请求回调返回。
  m_work_queue->queue(new C_SendLockRequest<ReleaseRequest<I>>(req), 0);
}

// 依据释放路径交回的结果决定是否保留当前锁标识。
template <typename I>
void ManagedLock<I>::handle_release_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 在状态锁内一起设置标识和后处理结束时的目标状态。
  std::lock_guard locker{m_lock};
  ceph_assert(m_state == STATE_RELEASING);

  // 成功、已封禁或目标不存在都丢弃标识，底层解锁回调本身会归一为成功。
  if (r >= 0 || r == -EBLOCKLISTED || r == -ENOENT) {
    m_cookie = "";
    m_post_next_state = STATE_UNLOCKED;
  } else {
    // 其他失败保留标识，后处理结束后恢复本地持锁状态。
    m_post_next_state = STATE_LOCKED;
  }

  // 异步交给派生类处理普通释放通知，保留此前选择的目标状态。
  m_work_queue->queue(new LambdaContext([this, r](int ret) {
    post_release_lock_handler(false, r, create_context_callback<
        ManagedLock<I>, &ManagedLock<I>::handle_post_release_lock>(this));
  }));
}

// 将后处理结果交付整组释放等待者并推进队列。
template <typename I>
void ManagedLock<I>::handle_post_release_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  std::lock_guard locker{m_lock};
  // 状态由释放路径决定，返回码取自最终回调。
  complete_active_action(m_post_next_state, r);
}

// 关闭动作按当前是否仍持锁选择清理流程。
template <typename I>
void ManagedLock<I>::send_shutdown() {
  ldout(m_cct, 10) << dendl;
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 没有对象锁时跳过释放准备，直接执行派生类关闭钩子。
  if (m_state == STATE_UNLOCKED) {
    m_state = STATE_SHUTTING_DOWN;
    // 转到工作队列执行关闭，回调后仍需排空独立请求。
    m_work_queue->queue(new LambdaContext([this](int r) {
      shutdown_handler(r, create_context_callback<
          ManagedLock<I>, &ManagedLock<I>::handle_shutdown>(this));
    }));
    return;
  }

  // 其余合法入口为稳定持锁，关闭前必须尝试交还所有权。
  ceph_assert(m_state == STATE_LOCKED);
  m_state = STATE_PRE_SHUTTING_DOWN;

  // 先公布关闭准备状态再临时解锁，将释放工作交给队列。
  m_lock.unlock();
  m_work_queue->queue(new C_ShutDownRelease(this), 0);
  // 恢复调用方的持锁约定，后续清理由异步回调继续。
  m_lock.lock();
}

// 未持锁分支完成派生类清理后，同样需要等待查询和破锁。
template <typename I>
void ManagedLock<I>::handle_shutdown(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  wait_for_tracked_ops(r);
}

// 在持锁关闭路径启动专用的释放准备。
template <typename I>
void ManagedLock<I>::send_shutdown_release() {
  ldout(m_cct, 10) << dendl;

  std::lock_guard locker{m_lock};

  // 传入关闭标志让镜像层跳过 ImageState 的准备，回调前仍处于 PRE_SHUTTING_DOWN。
  m_work_queue->queue(new LambdaContext([this](int r) {
    pre_release_lock_handler(true, create_context_callback<
        ManagedLock<I>, &ManagedLock<I>::handle_shutdown_pre_release>(this));
  }));
}

// 关闭期间即使准备失败也继续解锁，优先报告先发生的错误。
template <typename I>
void ManagedLock<I>::handle_shutdown_pre_release(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  std::string cookie;
  {
    // 在同一临界区保存待释放标识并结束仍被视作持锁的准备阶段。
    std::lock_guard locker{m_lock};
    cookie = m_cookie;

    ceph_assert(m_state == STATE_PRE_SHUTTING_DOWN);
    m_state = STATE_SHUTTING_DOWN;
  }

  using managed_lock::ReleaseRequest;
  // 用保存的标识提交释放，避免在异步回调中重新读取成员。
  ReleaseRequest<I>* req = ReleaseRequest<I>::create(m_ioctx, m_watcher,
      m_work_queue, m_oid, cookie,
      new LambdaContext([this, r](int l) {
        // 若准备失败则保留其错误，否则采用释放请求返回值。
        int rst = r < 0 ? r : l;
        // 通知派生类按关闭路径撤下入口，完成后进入共同等待阶段。
        post_release_lock_handler(true, rst, create_context_callback<
            ManagedLock<I>, &ManagedLock<I>::handle_shutdown_post_release>(this));
      }));
  // 已在准备回调中且不持状态锁，直接启动解锁请求。
  req->send();

}

// 持锁关闭完成释放后处理，最终结果还要等独立请求退出。
template <typename I>
void ManagedLock<I>::handle_shutdown_post_release(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  wait_for_tracked_ops(r);
}

// 汇合两条关闭路径，在查询和破锁全部结束后交付原结果。
template <typename I>
void ManagedLock<I>::wait_for_tracked_ops(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 捕获关闭结果，等待计数清零的回调值不覆盖此前错误。
  Context *ctx = new LambdaContext([this, r](int ret) {
      complete_shutdown(r);
    });

  // 最后一个计数包装销毁后才能继续，无在途请求时可立即完成。
  m_async_op_tracker.wait_for_ops(ctx);
}

// 发布不可再用的终态，最终回调可能直接销毁管理器。
template <typename I>
void ManagedLock<I>::complete_shutdown(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "failed to shut down lock: " << cpp_strerror(r)
               << dendl;
  }

  ActionContexts action_contexts;
  {
    // 在状态锁下取走最后一个动作，此时关闭之后不应再有请求。
    std::lock_guard locker{m_lock};
    ceph_assert(ceph_mutex_is_locked(m_lock));
    ceph_assert(m_actions_contexts.size() == 1);

    // 将回调列表移到局部变量，防止调用方销毁对象后再访问成员。
    action_contexts = std::move(m_actions_contexts.front());
    m_actions_contexts.pop_front();
    // 即便清理报告错误也进入终态，不能重新接受锁动作。
    m_state = STATE_SHUTDOWN;
  }

  // expect to be destroyed after firing callback
  // 离开互斥锁后只访问局部列表，逐一交付关闭结果。
  for (auto ctx : action_contexts.second) {
    ctx->complete(r);
  }
}

} // namespace librbd

template class librbd::ManagedLock<librbd::ImageCtx>;
