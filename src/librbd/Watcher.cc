// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/Watcher.h"
#include "librbd/watcher/RewatchRequest.h"
#include "librbd/Utils.h"
#include "librbd/TaskFinisher.h"
#include "librbd/asio/ContextWQ.h"
#include "include/encoding.h"
#include "common/errno.h"
#include <boost/bind/bind.hpp>

// re-include our assert to clobber the system one; fix dout:
#include "include/ceph_assert.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd

namespace librbd {

using namespace boost::placeholders;

using namespace watcher;

using util::create_context_callback;
using util::create_rados_callback;
using std::string;

namespace {

// 在同一上下文中串联撤销监听和排空回调，两步都结束后才交付结果。
struct C_UnwatchAndFlush : public Context {
  // 从池上下文取得客户端引用，供第二阶段提交监听刷新。
  librados::Rados rados;
  // 保存注销发起方的回调，直到两个阶段都完成。
  Context *on_finish;
  // 首次进入处理撤销结果，置位后再次进入处理刷新结果。
  bool flushing = false;
  // 仅保留两步中最早出现的负值，零表示尚未失败。
  int ret_val = 0;

  // 让客户端引用跨越两次异步完成。
  C_UnwatchAndFlush(librados::IoCtx &io_ctx, Context *on_finish)
    : rados(io_ctx), on_finish(on_finish) {
  }

  // 自行控制上下文销毁时机，首次回调后还要复用本对象。
  void complete(int r) override {
    // 撤销失败仍继续刷新，后续错误不覆盖先前失败。
    if (ret_val == 0 && r < 0) {
      ret_val = r;
    }

    // 只有第一次完成需要发起监听回调排空。
    if (!flushing) {
      // 提交前先切换阶段，下一次回调即可进入最终清理。
      flushing = true;

      // 再次使用当前上下文接收排空结果。
      librados::AioCompletion *aio_comp = create_rados_callback(this);
      // 等待底层监听回调退出，与通知器等待外发通知是两条路径。
      r = rados.aio_watch_flush(aio_comp);
      ceph_assert(r == 0);
      // 释放本地提交引用，保留本上下文等待第二次完成。
      aio_comp->release();
      return;
    }

    // ensure our reference to the RadosClient is released prior
    // to completing the callback to avoid racing an explicit
    // librados shutdown
    // 销毁前移出回调和结果，避免调用方关闭客户端时仍持有额外引用。
    Context *ctx = on_finish;
    r = ret_val;
    delete this;

    // 此时已不能再访问原上下文，只向发起方报告最早的错误。
    ctx->complete(r);
  }

  // 两阶段逻辑由重写的 complete 接管，无需默认的单次完成处理。
  void finish(int r) override {
  }
};

} // anonymous namespace

#undef dout_prefix
#define dout_prefix *_dout << "librbd::Watcher::C_NotifyAck " << this << " " \
                           << __func__ << ": "

// 保存通知到达时的身份，延迟应答不能改用重新注册后的句柄。
Watcher::C_NotifyAck::C_NotifyAck(Watcher *watcher, uint64_t notify_id,
                                  uint64_t handle)
  : watcher(watcher), cct(watcher->m_cct), notify_id(notify_id),
    handle(handle) {
  ldout(cct, 10) << "id=" << notify_id << ", " << "handle=" << handle << dendl;
}

// 将已准备好的响应缓冲交给原监听器。
void Watcher::C_NotifyAck::finish(int r) {
  ldout(cct, 10) << "r=" << r << dendl;
  // 完成码必须为零，业务响应由输出缓冲承载。
  ceph_assert(r == 0);
  // 用原通知和原句柄配对应答，发送后无需在此等待回包。
  watcher->acknowledge_notify(notify_id, handle, out);
}

#undef dout_prefix
#define dout_prefix *_dout << "librbd::Watcher: " << this << " " << __func__ \
                           << ": "

// 初始化为空闲且无句柄，收发两侧起初使用同一个对象名。
Watcher::Watcher(librados::IoCtx& ioctx, asio::ContextWQ *work_queue,
                          const string& oid)
  : m_ioctx(ioctx), m_work_queue(work_queue), m_oid(oid),
    m_cct(reinterpret_cast<CephContext *>(ioctx.cct())),
    m_watch_lock(ceph::make_shared_mutex(
      util::unique_lock_name("librbd::Watcher::m_watch_lock", this))),
    m_watch_handle(0), m_notifier(work_queue, ioctx, oid),
    m_watch_state(WATCH_STATE_IDLE), m_watch_ctx(*this) {
}

// 在共享锁下核对没有活动注册或正在执行的恢复。
Watcher::~Watcher() {
  std::shared_lock l{m_watch_lock};
  ceph_assert(is_unregistered(m_watch_lock));
}

// 启动首次监听注册，以异步完成结果决定是否建立监听。
void Watcher::register_watch(Context *on_finish) {
  ldout(m_cct, 10) << dendl;

  // 独占检查并切换阶段，避免两个注册请求共用句柄输出位置。
  std::unique_lock watch_locker{m_watch_lock};
  ceph_assert(is_unregistered(m_watch_lock));
  // 注册期间到来的注销需要延后，旧的封禁记录也在此清除。
  m_watch_state = WATCH_STATE_REGISTERING;
  m_watch_blocklisted = false;

  // 将底层结果接回注册状态机，不能直接完成外部回调。
  librados::AioCompletion *aio_comp = create_rados_callback(
    new C_RegisterWatch(this, on_finish));
  // 让底层填入句柄，后续通知和异常通过成员适配器送达。
  int r = m_ioctx.aio_watch(m_oid, aio_comp, &m_watch_handle, &m_watch_ctx);
  // 这里只验证提交成功，最终结果由 handle_register_watch 接收。
  ceph_assert(r == 0);
  // 释放提交方的完成句柄引用，不取消已提交的注册。
  aio_comp->release();
}

// 首次注册结束时优先兑现延迟注销，否则再处理期间发生的监听错误。
void Watcher::handle_register_watch(int r, Context *on_finish) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  bool watch_error = false;
  Context *unregister_watch_ctx = nullptr;
  {
    // 注册结果与错误、注销在写锁下汇合，确定唯一的后续动作。
    std::unique_lock watch_locker{m_watch_lock};
    ceph_assert(m_watch_state == WATCH_STATE_REGISTERING);

    // 先回到空闲，再根据结果决定是否马上进入恢复阶段。
    m_watch_state = WATCH_STATE_IDLE;
    // 注册失败时清零句柄，使未注册判断成立。
    if (r < 0) {
      lderr(m_cct) << "failed to register watch: " << cpp_strerror(r)
                   << dendl;
      m_watch_handle = 0;
    }

    // 取走暂存的注销，避免关闭时再启动不必要的恢复。
    if (m_unregister_watch_ctx != nullptr) {
      std::swap(unregister_watch_ctx, m_unregister_watch_ctx);
    } else if (r == 0 && m_watch_error) {
      lderr(m_cct) << "re-registering watch after error" << dendl;
      // 注册虽成功但已收到异常，需立即转入恢复阶段。
      m_watch_state = WATCH_STATE_REWATCHING;
      watch_error = true;
    } else {
      // 常规完成路径按本次返回码更新封禁记录。
      m_watch_blocklisted = (r == -EBLOCKLISTED);
    }
  }

  // 在锁外先报告本次注册结果，延迟注销或恢复另行执行。
  on_finish->complete(r);

  // 暂存的回调会重新进入注销入口并检查最终句柄。
  if (unregister_watch_ctx != nullptr) {
    unregister_watch_ctx->complete(0);
  } else if (watch_error) {
    // 没有待注销请求才处理先前记下的异常。
    rewatch();
  }
}

// 撤销监听时区分注册未结束、已有句柄以及当前无监听三种情况。
void Watcher::unregister_watch(Context *on_finish) {
  ldout(m_cct, 10) << dendl;

  {
    // 独占读取阶段和句柄，避免撤销错误的一轮注册。
    std::unique_lock watch_locker{m_watch_lock};
    // 注册或恢复尚未返回时不能直接使用可能变化的句柄。
    if (m_watch_state != WATCH_STATE_IDLE) {
      ldout(m_cct, 10) << "delaying unregister until register completed"
                       << dendl;

      // 只提供一个暂存位置，不允许覆盖先前的注销回调。
      ceph_assert(m_unregister_watch_ctx == nullptr);
      // 保存重新进入注销的动作，届时再根据最新状态选择路径。
      m_unregister_watch_ctx = new LambdaContext([this, on_finish](int r) {
          unregister_watch(on_finish);
        });
      return;
    } else if (is_registered(m_watch_lock)) {
      // 只有稳定注册时才撤销监听，撤销完成后还要排空回调。
      librados::AioCompletion *aio_comp = create_rados_callback(
        new C_UnwatchAndFlush(m_ioctx, on_finish));
      // 传入当前注册的句柄，后续完成无需再从成员取值。
      int r = m_ioctx.aio_unwatch(m_watch_handle, aio_comp);
      ceph_assert(r == 0);
      aio_comp->release();

      // 提交后立即清除本地句柄和封禁记录，底层回调此时可能尚未排空。
      m_watch_handle = 0;
      m_watch_blocklisted = false;
      return;
    }
  }

  // 空闲且无句柄时没有撤销工作，离开锁后直接成功。
  on_finish->complete(0);
}

// 共享读取限制层数，任意一层有效都阻止进入派生类。
bool Watcher::notifications_blocked() const {
  std::shared_lock locker{m_watch_lock};

  bool blocked = (m_blocked_count > 0);
  ldout(m_cct, 5) << "blocked=" << blocked << dendl;
  return blocked;
}

// 先关闭入站分发，再等待可能已通过检查的通知处理返回。
void Watcher::block_notifies(Context *on_finish) {
  {
    // 以写锁增加限制，与通知入口读取计数互斥。
    std::unique_lock locker{m_watch_lock};
    ++m_blocked_count;
    ldout(m_cct, 5) << "blocked_count=" << m_blocked_count << dendl;
  }
  // 离开监听锁再等在途分发，允许已经登记的通知继续检查限制。
  m_async_op_tracker.wait_for_ops(on_finish);
}

// 成对撤销限制，剩余层数大于零时仍只发送空应答。
void Watcher::unblock_notifies() {
  std::unique_lock locker{m_watch_lock};
  // 只有已经设置过限制的调用方才可递减，避免计数下溢。
  ceph_assert(m_blocked_count > 0);
  --m_blocked_count;
  ldout(m_cct, 5) << "blocked_count=" << m_blocked_count << dendl;
}

// 最后一条外发通知销账时先排入等待者，再排入该通知自己的完成回调。
void Watcher::flush(Context *on_finish) {
  m_notifier.flush(on_finish);
}

// 在共享锁内复制对象名，使返回值不依赖成员后续变更。
std::string Watcher::get_oid() const {
  std::shared_lock locker{m_watch_lock};
  return m_oid;
}

// 仅无活动注册时允许修改后续监听和应答所用的对象名。
void Watcher::set_oid(const string& oid) {
  std::unique_lock watch_locker{m_watch_lock};
  // 注册或重新监听期间即便句柄为零也不能改目标。
  ceph_assert(is_unregistered(m_watch_lock));

  // 此处只更新监听器字段，通知器仍保存构造时传入的名称。
  m_oid = oid;
}

// 记住监听异常，稳定注册时由首次错误负责启动恢复。
void Watcher::handle_error(uint64_t handle, int err) {
  lderr(m_cct) << "handle=" << handle << ": " << cpp_strerror(err) << dendl;

  // 把错误标记与阶段切换串行化，让注册完成路径也能观察到异常。
  std::unique_lock watch_locker{m_watch_lock};
  m_watch_error = true;

  // 已在注册或恢复中时只保留错误标记，不并发发起第二次恢复。
  if (is_registered(m_watch_lock)) {
    // 先标记恢复中，让随后的注销请求转为延迟执行。
    m_watch_state = WATCH_STATE_REWATCHING;
    // 明确收到封禁错误时立即供锁管理器查询。
    if (err == -EBLOCKLISTED) {
      m_watch_blocklisted = true;
    }

    // 切换到工作队列执行恢复，避免在底层错误回调中直接重新注册。
    auto ctx = new LambdaContext(
        boost::bind(&Watcher::rewatch, this));
    m_work_queue->queue(ctx);
  }
}

// 使用通知携带的句柄确认原事件，输出可为空。
void Watcher::acknowledge_notify(uint64_t notify_id, uint64_t handle,
	                         bufferlist &out) {
  m_ioctx.notify_ack(m_oid, notify_id, handle, out);
}

// 开始一轮恢复，发出新请求前复查是否已要求注销。
void Watcher::rewatch() {
  ldout(m_cct, 10) << dendl;

  Context *unregister_watch_ctx = nullptr;
  {
    // 在独占锁内协调待注销动作和旧句柄的移交。
    std::unique_lock watch_locker{m_watch_lock};
    ceph_assert(m_watch_state == WATCH_STATE_REWATCHING);

    // 注销先到时取消本轮恢复，交还空闲状态以便按现有句柄撤销。
    if (m_unregister_watch_ctx != nullptr) {
      m_watch_state = WATCH_STATE_IDLE;
      // 取出并清空唯一的延迟回调，离开锁后再执行。
      std::swap(unregister_watch_ctx, m_unregister_watch_ctx);
    } else {
      // 清除上一轮异常，之后到达的错误将触发下一轮判断。
      m_watch_error = false;
      auto ctx = create_context_callback<
        Watcher, &Watcher::handle_rewatch>(this);
      // 请求移走旧句柄并在同一监听锁下发布新句柄，复用原事件入口。
      auto req = RewatchRequest::create(m_ioctx, m_oid, m_watch_lock,
                                        &m_watch_ctx, &m_watch_handle, ctx);
      // 无旧句柄时直接注册，有旧句柄时先撤销，撤销报封禁则跳过注册。
      req->send();
      return;
    }
  }

  // 锁外恢复延迟注销，避免重新进入时重复获取写锁。
  unregister_watch_ctx->complete(0);
}

// 处理底层重新监听结果，区分可重试错误和要交付派生类的结果。
void Watcher::handle_rewatch(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  bool watch_error = false;
  Context *unregister_watch_ctx = nullptr;
  {
    // 在同一临界区检查本轮结果、并发异常和中途到达的注销。
    std::unique_lock watch_locker{m_watch_lock};
    ceph_assert(m_watch_state == WATCH_STATE_REWATCHING);

    // 先清理上轮封禁记录，本轮若仍被封禁则重新置位。
    m_watch_blocklisted = false;
    // 已请求关闭时优先处理注销，跳过派生类恢复回调。
    if (m_unregister_watch_ctx != nullptr) {
      ldout(m_cct, 10) << "image is closing, skip rewatch" << dendl;
      m_watch_state = WATCH_STATE_IDLE;
      std::swap(unregister_watch_ctx, m_unregister_watch_ctx);
    } else if (r  == -EBLOCKLISTED) {
      lderr(m_cct) << "client blocklisted" << dendl;
      // 客户端被封禁时停止本层重试，保留标志让上层选择错误。
      m_watch_blocklisted = true;
    } else if (r == -ENOENT) {
      // 对象已不存在时也交给派生类决定后续行为。
      ldout(m_cct, 5) << "object does not exist" << dendl;
    } else if (r < 0) {
      lderr(m_cct) << "failed to rewatch: " << cpp_strerror(r) << dendl;
      // 其他失败仍保持恢复阶段，离开锁后发起下一轮。
      watch_error = true;
    } else if (m_watch_error) {
      lderr(m_cct) << "re-registering watch after error" << dendl;
      // 即使本次注册成功，期间再次收到异常也需要重试。
      watch_error = true;
    }
  }

  // 在锁外重新进入注销，使用请求更新后的句柄。
  if (unregister_watch_ctx != nullptr) {
    unregister_watch_ctx->complete(0);
    return;
  } else if (watch_error) {
    // 非终止错误直接恢复，不将中间结果交给派生类。
    rewatch();
    return;
  }

  // 将成功或停止重试的结果交给工作队列，阶段仍保持恢复中。
  auto ctx = create_context_callback<
    Watcher, &Watcher::handle_rewatch_callback>(this);
  m_work_queue->queue(ctx, r);
}

// 派生类处理完结果后再结束恢复，避免漏掉回调期间的新事件。
void Watcher::handle_rewatch_callback(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;
  // 在监听锁外通知派生类，例如 ImageWatcher 即使收到失败也会让现有独占锁复查句柄。
  handle_rewatch_complete(r);

  bool watch_error = false;
  Context *unregister_watch_ctx = nullptr;
  {
    // 重新取得写锁，复查派生回调期间到来的注销和异常。
    std::unique_lock watch_locker{m_watch_lock};
    ceph_assert(m_watch_state == WATCH_STATE_REWATCHING);

    // 延迟注销优先，先回到空闲以允许注销入口继续。
    if (m_unregister_watch_ctx != nullptr) {
      m_watch_state = WATCH_STATE_IDLE;
      std::swap(unregister_watch_ctx, m_unregister_watch_ctx);
    } else if (r == -EBLOCKLISTED || r == -ENOENT) {
      // 封禁和对象不存在均停止重试，句柄是否有效仍由注册结果决定。
      m_watch_state = WATCH_STATE_IDLE;
    } else if (r < 0 || m_watch_error) {
      // 其余错误或回调期间的新异常要求继续恢复。
      watch_error = true;
    } else {
      // 只有没有待处理异常或注销时才正常结束本轮恢复。
      m_watch_state = WATCH_STATE_IDLE;
    }
  }

  // 离开写锁后执行已选定的注销，避免递归获取监听锁。
  if (unregister_watch_ctx != nullptr) {
    unregister_watch_ctx->complete(0);
  } else if (watch_error) {
    // 保持恢复阶段重试，下一轮开始时还会检查注销。
    rewatch();
  }
}

// 将广播及可选响应、完成回调交给负责在途计数的通知器。
void Watcher::send_notify(bufferlist& payload,
                          watcher::NotifyResponse *response,
                          Context *on_finish) {
  m_notifier.notify(payload, response, on_finish);
}

// 在底层通知入口登记本次分发，再决定是否交给派生类。
void Watcher::WatchCtx::handle_notify(uint64_t notify_id, uint64_t handle,
                                      uint64_t notifier_id, bufferlist& bl) {
  // if notifications are blocked, finish the notification w/o
  // bubbling the notification up to the derived class
  // 检查限制前就计入在途，确保已通过检查的分发不会被阻塞方漏等。
  watcher.m_async_op_tracker.start_op();
  // 受限时不解析原始载荷，使用空响应结束发送方对此监听者的等待。
  if (watcher.notifications_blocked()) {
    bufferlist bl;
    watcher.acknowledge_notify(notify_id, handle, bl);
  } else {
    // 未受限时连同发送者身份转交原消息，由派生类安排应答。
    watcher.handle_notify(notify_id, handle, notifier_id, bl);
  }
  // 这里只跟踪分发函数返回，派生类延迟的业务完成或应答可晚于此时。
  watcher.m_async_op_tracker.finish_op();
}

// 将注册句柄和错误码原样转交，允许派生类先清理自身状态。
void Watcher::WatchCtx::handle_error(uint64_t handle, int err) {
  watcher.handle_error(handle, err);
}

} // namespace librbd
