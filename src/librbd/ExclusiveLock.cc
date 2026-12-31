// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/cache/Utils.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageWatcher.h"
#include "librbd/ImageState.h"
#include "librbd/exclusive_lock/ImageDispatch.h"
#include "librbd/exclusive_lock/PreAcquireRequest.h"
#include "librbd/exclusive_lock/PostAcquireRequest.h"
#include "librbd/exclusive_lock/PreReleaseRequest.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "common/ceph_mutex.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/dout.h"
#include "common/perf_counters.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ExclusiveLock: " << this << " " \
                           <<  __func__

namespace librbd {

using namespace exclusive_lock;
using librbd::util::create_context_callback;

// 用同一镜像类型访问基类的动作队列和状态锁。
template <typename I>
using ML = ManagedLock<I>;

// 在元数据池的镜像头上使用独占模式，破锁时是否封禁旧客户端及封禁秒数取自镜像配置。
template <typename I>
ExclusiveLock<I>::ExclusiveLock(I &image_ctx)
  : RefCountedObject(image_ctx.cct),
    ML<I>(image_ctx.md_ctx, *image_ctx.asio_engine, image_ctx.header_oid,
          image_ctx.image_watcher, managed_lock::EXCLUSIVE,
          image_ctx.config.template get_val<bool>("rbd_blocklist_on_break_lock"),
          image_ctx.config.template get_val<uint64_t>("rbd_blocklist_expire_seconds")),
    m_image_ctx(image_ctx) {
  // 在基类状态锁下撤回默认的未持锁状态，等分发层初始化后再开放。
  std::lock_guard locker{ML<I>::m_lock};
  ML<I>::set_state_uninitialized();
}

// 只关心是否接单的调用方可以忽略拒绝码。
template <typename I>
bool ExclusiveLock<I>::accept_request(OperationRequestType request_type) const {
  int ret_val; // ignored
  return accept_request(request_type, &ret_val);
}

// 同时返回接单决定和可向请求方报告的阻塞结果。
template <typename I>
bool ExclusiveLock<I>::accept_request(OperationRequestType request_type,
                                      int *ret_val) const {
  // 在同一临界区核对关闭队列、持锁阶段和嵌套阻塞计数。
  std::lock_guard locker{ML<I>::m_lock};

  bool accept_request;
  // 关闭已排队或只走到取锁后处理时，都不能接收新的管理请求。
  if (!ML<I>::is_state_shutdown() && ML<I>::is_state_locked()) {
    // 没有限制时直接接收，否则按操作类型询问策略是否豁免。
    if (m_request_blocked_count == 0 ||
        m_image_ctx.get_exclusive_lock_policy()->accept_blocked_request(
          request_type)) {
      accept_request = true;
      *ret_val = 0;
    } else {
      // 已稳定持锁但策略不放行，向调用方提供本轮阻塞结果。
      accept_request = false;
      // 例如组操作可指定忙错误，传入零的阻塞则不会附带负错误码。
      *ret_val = m_request_blocked_ret_val;
    }
  } else {
    // ImageWatcher 收到拒绝且返回码为零时只发空应答，不替持锁方报告操作结果。
    accept_request = false;
    *ret_val = 0;
  }

  ldout(m_image_ctx.cct, 20) << "=" << accept_request << " ret_val=" << *ret_val
                             << " (request_type=" << request_type << ")" << dendl;
  return accept_request;
}

// 在状态锁下取得一次操作准入判断，单独查询不会登记在途操作。
template <typename I>
bool ExclusiveLock<I>::accept_ops() const {
  std::lock_guard locker{ML<I>::m_lock};
  bool accept = accept_ops(ML<I>::m_lock);
  ldout(m_image_ctx.cct, 20) << "=" << accept << dendl;
  return accept;
}

// 内部操作可在日志等资源仍在准备时启动，关闭排队后立即停止放行。
template <typename I>
bool ExclusiveLock<I>::accept_ops(const ceph::mutex &lock) const {
  return (!ML<I>::is_state_shutdown() &&
          (ML<I>::is_state_locked() || ML<I>::is_state_post_acquiring()));
}

// 指定方向包含写时等待下层写刷新，初始化和关闭阶段跳过刷新镜像元数据。
template <typename I>
void ExclusiveLock<I>::set_require_lock(bool init_shutdown,
                                        io::Direction direction,
                                        Context* on_finish) {
  m_image_dispatch->set_require_lock(init_shutdown, direction, on_finish);
}

// 由分发层清除相应方向的拦截标志。
template <typename I>
void ExclusiveLock<I>::unset_require_lock(io::Direction direction) {
  m_image_dispatch->unset_require_lock(direction);
}

// 多个调用方可独立限制管理请求，由计数配对解除。
template <typename I>
void ExclusiveLock<I>::block_requests(int r) {
  // 与接单判断共用状态锁，避免只看见计数变化却读到旧返回码。
  std::lock_guard locker{ML<I>::m_lock};

  m_request_blocked_count++;
  // 先前传入零仍可补充错误，一旦记录非零值就不再覆盖。
  if (m_request_blocked_ret_val == 0) {
    m_request_blocked_ret_val = r;
  }

  ldout(m_image_ctx.cct, 20) << ": r=" << r << dendl;
}

// 每次解除只抵消一次阻塞，不能提前放开其他调用方的限制。
template <typename I>
void ExclusiveLock<I>::unblock_requests() {
  std::lock_guard locker{ML<I>::m_lock};

  // 在锁内核对配对关系，防止无符号计数下溢。
  ceph_assert(m_request_blocked_count > 0);
  m_request_blocked_count--;
  // 最后一层撤销时清空错误，下一轮阻塞重新选择返回码。
  if (m_request_blocked_count == 0) {
    m_request_blocked_ret_val = 0;
  }

  ldout(m_image_ctx.cct, 20) << dendl;
}

// 根据监听器已知的封禁状态选择无锁操作的失败原因。
template <typename I>
int ExclusiveLock<I>::get_unlocked_op_error() const {
  // 被集群封禁时保留专用错误，便于上层区分普通只读拒绝。
  if (m_image_ctx.image_watcher->is_blocklisted()) {
    return -EBLOCKLISTED;
  }
  // 无封禁记录时按当前不能写入处理。
  return -EROFS;
}

// 安装镜像独占锁分发层，首次需要持锁的访问再驱动取锁。
template <typename I>
void ExclusiveLock<I>::init(uint64_t features, Context *on_init) {
  // 调用方持有镜像所有权锁，使初始化与替换镜像锁指针协调。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));

  // 将初始化结果转交原回调，分发层设置完成后才通知调用方。
  on_init = create_context_callback<Context>(on_init, this);

  ldout(m_image_ctx.cct, 10) << ": features=" << features << dendl;

  {
    // 先标记初始化中，避免安装分发层期间按稳定状态推进动作。
    std::lock_guard locker{ML<I>::m_lock};
    ML<I>::set_state_initializing();
  }

  // 为当前镜像建立拦截层并接入其 I/O 分发链。
  m_image_dispatch = exclusive_lock::ImageDispatch<I>::create(&m_image_ctx);
  m_image_ctx.io_image_dispatcher->register_dispatch(m_image_dispatch);

  // 把设置拦截条件的完成点转接给初始化调用方。
  on_init = new LambdaContext([this, on_init](int r) {
      {
        std::lock_guard locker{ML<I>::m_lock};
        // 即使下层刷新失败也先离开初始化状态，错误另由回调传回。
        ML<I>::set_state_unlocked();
      }

      // 释放状态锁后交付结果，允许调用方继续推进镜像刷新。
      on_init->complete(r);
    });

  // 只有编入 SSD 缓存支持且持久缓存模式未设为 disabled 时，缓存才要求读也取锁。
  bool pwl_enabled = cache::util::is_pwl_enabled(m_image_ctx);
  // 克隆读时复制可能写入子镜像，启用日志或持久写缓存时也拦截读。
  if (m_image_ctx.clone_copy_on_read ||
      (features & RBD_FEATURE_JOURNALING) != 0 ||
      pwl_enabled) {
    // 初始化期间对两个方向设限并刷新已下发的写。
    m_image_dispatch->set_require_lock(true, io::DIRECTION_BOTH, on_init);
  } else {
    // 普通镜像允许读直接通过，只要求写先取锁。
    m_image_dispatch->set_require_lock(true, io::DIRECTION_WRITE, on_init);
  }
}

// 先登记关闭意图，再让等待对端的队首动作有机会退出。
template <typename I>
void ExclusiveLock<I>::shut_down(Context *on_shut_down) {
  ldout(m_image_ctx.cct, 10) << dendl;

  // 局部引用让对象在排入关闭和唤醒等待者期间保持存活。
  auto ref = ceph::ref_t<ExclusiveLock<I>>(this);
  on_shut_down = create_context_callback<Context>(on_shut_down, this);

  // 交给基类按现有动作顺序执行关闭。
  ML<I>::shut_down(on_shut_down);

  // if stalled in request state machine -- abort
  // 零只让等待让锁的队首重走申请流程，关闭动作仍排在它之后。
  handle_peer_notification(0);
}

// 对端答复只唤醒仍在等待让锁的主动取锁动作。
template <typename I>
void ExclusiveLock<I>::handle_peer_notification(int r) {
  // 将状态检查和重新启动放在同一把锁下，避免重复通知启动两次。
  std::lock_guard locker{ML<I>::m_lock};
  // 忽略在动作已恢复或结束后才到达的通知。
  if (!ML<I>::is_state_waiting_for_lock()) {
    return;
  }

  ldout(m_image_ctx.cct, 10) << dendl;
  // 试取锁不会进入请求对端让锁的等待阶段。
  ceph_assert(ML<I>::is_action_acquire_lock());

  // 请求超时也会收到零以重试取锁，只有 -EROFS 会在准备阶段终止申请。
  m_acquire_lock_peer_ret_val = r;
  // 重新读取监听句柄并从取锁入口继续执行。
  ML<I>::execute_next_action();
}

// 将持锁资格检查与登记在途操作合为一步，供释放路径等待。
template <typename I>
Context *ExclusiveLock<I>::start_op(int* ret_val) {
  // 先持有镜像所有权锁，再用状态锁排除同时开始的释放。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  std::lock_guard locker{ML<I>::m_lock};

  // 未获准时只写失败码，不增加释放路径需等待的计数。
  if (!accept_ops(ML<I>::m_lock)) {
    *ret_val = get_unlocked_op_error();
    return nullptr;
  }

  // 先登记再交还完成上下文，释放路径只等到调用方完成该上下文。
  m_async_op_tracker.start_op();
  return new LambdaContext([this](int r) {
      // 例如 Operations 在启动回调返回后就归还计数，后续异步工作可能尚未完成。
      m_async_op_tracker.finish_op();
    });
}

// 无需解对象锁时，关闭仍需撤下分发层并排空外发通知。
template <typename I>
void ExclusiveLock<I>::shutdown_handler(int r, Context *on_finish) {
  ldout(m_image_ctx.cct, 10) << dendl;

  {
    // 独占修改镜像锁指针，后续在 owner_lock 下查找将看不到旧锁。
    std::unique_lock owner_locker{m_image_ctx.owner_lock};
    m_image_ctx.exclusive_lock = nullptr;
  }

  // 分发层关闭后清除借用指针，最终完成交给通知队列。
  on_finish = new LambdaContext([this, on_finish](int r) {
      m_image_dispatch = nullptr;
      // 此处等待外发通知，不将分发层回调的结果作为关闭结果。
      m_image_ctx.image_watcher->flush(on_finish);
    });
  // 按层号移除独占锁拦截层，完成前仍保留层指针。
  m_image_ctx.io_image_dispatcher->shut_down_dispatch(
    m_image_dispatch->get_dispatch_layer(), on_finish);
}

// 先消费上次让锁答复，再决定是否进入镜像准备流程。
template <typename I>
void ExclusiveLock<I>::pre_acquire_lock_handler(Context *on_finish) {
  ldout(m_image_ctx.cct, 10) << dendl;

  int acquire_lock_peer_ret_val = 0;
  {
    std::lock_guard locker{ML<I>::m_lock};
    // 在锁内以零换出结果，避免一次拒绝影响下次独立申请。
    std::swap(acquire_lock_peer_ret_val, m_acquire_lock_peer_ret_val);
  }

  // 对端明确拒绝时直接结束准备，不启动 ImageState 的准备动作。
  if (acquire_lock_peer_ret_val == -EROFS) {
    ldout(m_image_ctx.cct, 10) << ": peer nacked lock request" << dendl;
    on_finish->complete(acquire_lock_peer_ret_val);
    return;
  }

  // 准备请求会协调镜像状态并等待此前的通知发完。
  PreAcquireRequest<I> *req = PreAcquireRequest<I>::create(m_image_ctx,
                                                           on_finish);
  // 将发送移交镜像工作队列，完成后由基类决定是否提交对象取锁。
  m_image_ctx.op_work_queue->queue(new LambdaContext([req](int r) {
    req->send();
  }));
}

// 根据取锁结果决定是否等待对端，或继续打开本端的持锁资源。
template <typename I>
void ExclusiveLock<I>::post_acquire_lock_handler(int r, Context *on_finish) {
  ldout(m_image_ctx.cct, 10) << ": r=" << r << dendl;

  // 对端拒绝在准备前就已返回，直接传递只读错误。
  if (r == -EROFS) {
    // peer refused to release the exclusive lock
    on_finish->complete(r);
    return;
  } else if (r < 0) {
    // 持状态锁核对当前动作，防止等待状态和通知处理交错。
    ML<I>::m_lock.lock();
    ceph_assert(ML<I>::is_state_acquiring());

    // PostAcquire state machine will not run, so we need complete prepare
    // 后处理请求不会创建，须在这里结束此前的镜像准备动作。
    m_image_ctx.state->handle_prepare_lock_complete();

    // if lock is in-use by another client, request the lock
    // 仅主动取锁遇到竞争时请求让锁，试取锁留给上层选择远程执行。
    if (ML<I>::is_action_acquire_lock() && (r == -EBUSY || r == -EAGAIN)) {
      // 先公布等待状态再解锁，确保快速到达的答复能唤醒当前动作。
      ML<I>::set_state_waiting_for_lock();
      ML<I>::m_lock.unlock();

      // request the lock from a peer
      // 在状态锁外通过镜像监听器向持锁方发出请求。
      m_image_ctx.image_watcher->notify_request_lock();

      // inform manage lock that we have interrupted the state machine
      // 基类看到取消码会保留队首及回调，等待通知重启。
      r = -ECANCELED;
    } else {
      ML<I>::m_lock.unlock();

      // clear error if peer owns lock
      // 试取只消去 -EAGAIN，保留 -EBUSY，快照创建在试取返回零后仍须复查所有权。
      if (r == -EAGAIN) {
        r = 0;
      }
    }

    // 将本轮处理结果交还基类，由它决定是否完成队首。
    on_finish->complete(r);
    return;
  }

  // 保存唯一的最终回调，并将持锁可见和资源就绪拆成两个通知点。
  std::lock_guard locker{ML<I>::m_lock};
  m_pre_post_callback = on_finish;
  using EL = ExclusiveLock<I>;
  // 刷新或打开对象映射时若已决定回退，请求会跳过中间回调并在析构时释放它。
  PostAcquireRequest<I> *req = PostAcquireRequest<I>::create(m_image_ctx,
      util::create_context_callback<EL, &EL::handle_post_acquiring_lock>(this),
      util::create_context_callback<EL, &EL::handle_post_acquired_lock>(this));

  // 在镜像工作队列启动后处理，队首仍等待最终回调。
  m_image_ctx.op_work_queue->queue(new LambdaContext([req](int r) {
    req->send();
  }));
}

// 在判断是否启用日志之前进入中间状态，此时对象映射尚未挂到镜像上。
template <typename I>
void ExclusiveLock<I>::handle_post_acquiring_lock(int r) {
  ldout(m_image_ctx.cct, 10) << dendl;

  std::lock_guard locker{ML<I>::m_lock};

  // 对象映射过大时可丢弃映射继续到这里，其他打开错误则直接走最终回调。
  ceph_assert(r == 0);

  // lock is owned at this point
  // 放行内部操作，管理请求仍需等待稳定持锁状态。
  ML<I>::set_state_post_acquiring();
}

// 资源准备结束后取回基类回调，成功才放行镜像读写。
template <typename I>
void ExclusiveLock<I>::handle_post_acquired_lock(int r) {
  ldout(m_image_ctx.cct, 10) << ": r=" << r << dendl;

  Context *on_finish = nullptr;
  {
    std::lock_guard locker{ML<I>::m_lock};
    // 失败可能早于中间回调，因此两种取锁阶段均可在此结束。
    ceph_assert(ML<I>::is_state_acquiring() ||
                ML<I>::is_state_post_acquiring());

    assert (m_pre_post_callback != nullptr);
    // 锁内移走回调，锁外执行以允许基类重新进入状态机。
    std::swap(m_pre_post_callback, on_finish);
  }

  // 将准备失败交给基类直接释放已取得的对象锁。
  if (r < 0) {
    on_finish->complete(r);
    return;
  }

  m_image_ctx.perfcounter->tset(l_librbd_lock_acquired_time,
                                ceph_clock_now());
  // 向其他监听者宣告持锁，发送通知本身不等待对端确认。
  m_image_ctx.image_watcher->notify_acquired_lock();
  // 资源已就绪，读写都无需再被本层拦截取锁。
  m_image_dispatch->unset_require_lock(io::DIRECTION_BOTH);

  // 交回成功结果，由基类发布稳定持锁状态并完成等待者。
  on_finish->complete(0);
}

// 交锁前让镜像层停止新工作并收回本轮持锁资源。
template <typename I>
void ExclusiveLock<I>::pre_release_lock_handler(bool shutting_down,
                                                Context *on_finish) {
  ldout(m_image_ctx.cct, 10) << dendl;
  std::lock_guard locker{ML<I>::m_lock};

  // 先取消异步请求并按需拦截 I/O，等 start_op 计数归零后再清理插件、缓存、日志和对象映射。
  auto req = PreReleaseRequest<I>::create(
    m_image_ctx, m_image_dispatch, shutting_down, m_async_op_tracker,
    on_finish);
  // 由镜像工作队列执行清理，结果决定基类下一步如何解锁。
  m_image_ctx.op_work_queue->queue(new LambdaContext([req](int r) {
    req->send();
  }));
}

// 普通释放后保留再次取锁的能力，关闭时拆除镜像入口。
template <typename I>
void ExclusiveLock<I>::post_release_lock_handler(bool shutting_down, int r,
                                                 Context *on_finish) {
  ldout(m_image_ctx.cct, 10) << ": r=" << r << " shutting_down="
                             << shutting_down << dendl;
  // 普通释放保留分发层，仍可为后续访问重新申请锁。
  if (!shutting_down) {
    {
      // 在状态锁下确认回调属于本轮释放阶段。
      std::lock_guard locker{ML<I>::m_lock};
      ceph_assert(ML<I>::is_state_pre_releasing() ||
                  ML<I>::is_state_releasing());
    }

    // 只有本层收到非负结果才广播释放，底层解锁错误可能已被吸收。
    if (r >= 0) {
      m_image_ctx.image_watcher->notify_released_lock();
    }

    // 让基类按预先选定的状态完成本次释放。
    on_finish->complete(r);
  } else {
    {
      // 关闭期间独占移除锁指针，避免新访问再取得此对象。
      std::unique_lock owner_locker{m_image_ctx.owner_lock};
      m_image_ctx.exclusive_lock = nullptr;
    }

    // 保留先前的释放结果，分发层关闭结果不覆盖它。
    on_finish = new LambdaContext([this, r, on_finish](int) {
        m_image_dispatch = nullptr;
        // 关闭分支即使收到负值也发送释放通知，随后传回原结果。
        m_image_ctx.image_watcher->notify_released_lock();
        on_finish->complete(r);
      });
    // 等分发层退出后才清空层指针并完成关闭路径的后处理。
    m_image_ctx.io_image_dispatcher->shut_down_dispatch(
      m_image_dispatch->get_dispatch_layer(), on_finish);
  }
}

// 监听恢复后重新宣告持锁，让其他客户端更新持锁方信息。
template <typename I>
void ExclusiveLock<I>::post_reacquire_lock_handler(int r, Context *on_finish) {
  ldout(m_image_ctx.cct, 10) << dendl;
  // 只有更新成功或基类判定无需更新时才广播。
  if (r >= 0) {
    m_image_ctx.image_watcher->notify_acquired_lock();
  }

  // 失败交给基类，只有关闭尚未排队时才补排释放和重新申请。
  on_finish->complete(r);
}

} // namespace librbd

template class librbd::ExclusiveLock<librbd::ImageCtx>;
