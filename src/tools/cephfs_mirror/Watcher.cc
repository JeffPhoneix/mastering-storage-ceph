// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/WorkQueue.h"
#include "include/rados.h" // for EBLOCKLISTED
#include "include/stringify.h"
#include "aio_utils.h"
#include "watcher/RewatchRequest.h"
#include "Watcher.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::Watcher " << __func__

using cephfs::mirror::watcher::RewatchRequest;

namespace cephfs {
namespace mirror {

namespace {

// 用同一个上下文依次接收取消监听和排空回调的完成结果。
struct C_UnwatchAndFlush : public Context {
  // 从池上下文保留客户端引用，供第二阶段提交排空操作。
  librados::Rados rados;
  // 只有第二阶段返回后才能完成外层注销请求。
  Context *on_finish;
  // 首次回调来自取消监听，置位后下次回调来自排空操作。
  bool flushing = false;
  // 保存两个阶段中最先出现的负错误码，零表示尚无错误。
  int ret_val = 0;

  // 将客户端和最终通知目标一起保留到两阶段结束。
  C_UnwatchAndFlush(librados::IoCtx &ioctx, Context *on_finish)
    : rados(ioctx), on_finish(on_finish) {
  }

  // 覆盖默认完成行为，第一次回调后还需要复用本对象。
  void complete(int r) override {
    // 后续成功或失败都不能覆盖先前的错误。
    if (ret_val == 0 && r < 0) {
      ret_val = r;
    }

    // 即使取消监听失败，也要等已排队的监听回调退出。
    if (!flushing) {
      // 提交前先切换阶段，防止第二次完成再次发起排空。
      flushing = true;

      // 把排空结果送回本对象的 complete 方法。
      librados::AioCompletion *aio_comp =
        librados::Rados::aio_create_completion(
          this, &rados_callback<Context, &Context::complete>);
      // 等待该客户端先前的监听回调处理完毕。
      r = rados.aio_watch_flush(aio_comp);

      // 断言检查提交结果，实际排空结果由回调返回。
      ceph_assert(r == 0);
      // 释放提交方的完成对象引用，等待异步调用再次进入。
      aio_comp->release();
      return;
    }

    // ensure our reference to the RadosClient is released prior
    // to completing the callback to avoid racing an explicit
    // librados shutdown
    // 销毁自身前暂存最终接收者和两阶段合并结果。
    Context *ctx = on_finish;
    r = ret_val;
    // 先释放所持客户端引用，外层完成后可能立即关闭集群连接。
    delete this;

    // 将最早的错误或零交还注销调用者。
    ctx->complete(r);
  }

  // 两个阶段均由 complete 接管，无需默认的完成钩子。
  void finish(int r) override {
  }
};

} // anonymous namespace

// 绑定监听对象及回调目标，注册时才由底层写入监听句柄。
Watcher::Watcher(librados::IoCtx &ioctx, std::string_view oid, ContextWQ *work_queue)
  : m_oid(oid),
    m_ioctx(ioctx),
    m_work_queue(work_queue),
    m_lock(ceph::make_shared_mutex("cephfs::mirror::snap_watcher")),
    m_state(STATE_IDLE),
    m_watch_ctx(*this) {
}

// 析构不等待底层回调，注销收尾由使用方安排。
Watcher::~Watcher() {
}

// 发起首次监听，把底层完成结果先交给内部注册回调。
void Watcher::register_watch(Context *on_finish) {
  dout(20) << dendl;

  // 独占状态锁，使注销和错误处理看到一致的注册阶段。
  std::scoped_lock locker(m_lock);
  // 在提交前标记进行中，让并发注销走延迟路径。
  m_state = STATE_REGISTERING;

  // 包装调用者的上下文，以便先更新内部状态再通知调用者。
  on_finish = new C_RegisterWatch(this, on_finish);
  // 让异步完成对象把操作结果传给注册上下文。
  librados::AioCompletion *aio_comp =
    librados::Rados::aio_create_completion(on_finish, &rados_callback<Context, &Context::complete>);
  // 由底层填入句柄，后续通知和错误经内嵌回调对象送达。
  int r = m_ioctx.aio_watch(m_oid, aio_comp, &m_watch_handle, &m_watch_ctx);
  // 零只表示提交被接受，注册是否成功要等回调。
  ceph_assert(r == 0);
  // 释放本方引用，异步操作继续持有完成对象。
  aio_comp->release();
}

// 初次注册返回后先处理注销与监听错误的优先级。
void Watcher::handle_register_watch(int r, Context *on_finish) {
  dout(20) << ": r=" << r << dendl;

  bool watch_error = false;
  Context *unregister_watch_ctx = nullptr;
  {
    // 持锁接收本轮结果，防止同时取走延迟注销请求。
    std::scoped_lock locker(m_lock);
    // 只有初次注册流程应进入此回调。
    ceph_assert(m_state == STATE_REGISTERING);

    // 暂时恢复空闲，随后按并发事件决定后续动作。
    m_state = STATE_IDLE;
    // 失败时清零句柄，避免注销路径对失败的注册执行取消。
    if (r < 0) {
      derr << ": failed to register watch: " << cpp_strerror(r) << dendl;
      m_watch_handle = 0;
    }

    // 已有注销请求时优先取走，跳过错误恢复。
    if (m_unregister_watch_ctx != nullptr) {
      // 交换后成员为空，局部变量负责在锁外唤醒注销。
      std::swap(unregister_watch_ctx, m_unregister_watch_ctx);
    // 注册成功仍可能在完成前收到监听错误。
    } else if (r == 0 && m_watch_error) {
      derr << ": re-registering after watch error" << dendl;
      // 此处分支写入注册中，与下方 rewatch 要求的重监听中状态不符。
      m_state = STATE_REGISTERING;
      watch_error = true;
    } else {
      // 未转入上述分支时按本次结果刷新隔离标记。
      m_watch_blocklisted = (r == -EBLOCKLISTED);
    }
  }

  // 解锁后先交付初次注册结果，允许上层回调重新进入监听器。
  on_finish->complete(r);
  // 唤醒的是重新检查状态的注销逻辑，尚未完成最终注销。
  if (unregister_watch_ctx != nullptr) {
    unregister_watch_ctx->complete(0);
  // 注册期间已报错时尝试直接进入恢复入口。
  } else if (watch_error) {
    rewatch();
  }
}

// 根据当前阶段决定延后、异步取消或立即完成注销。
void Watcher::unregister_watch(Context *on_finish) {
  dout(20) << dendl;

  {
    // 在锁内检查阶段并保留注销请求，防止与注册收尾错过彼此。
    std::scoped_lock locker(m_lock);
    // 初次注册和重监听都可能更换句柄，需要等待结果。
    if (m_state != STATE_IDLE) {
      dout(10) << ": delaying unregister -- watch register in progress" << dendl;
      // 同一时刻只支持一个等待中的注销请求。
      ceph_assert(m_unregister_watch_ctx == nullptr);
      // 保存原始完成目标，唤醒时重新检查届时的句柄。
      m_unregister_watch_ctx = new LambdaContext([this, on_finish](int r) {
                                                   // 忽略唤醒参数，由实际注销操作决定最终结果。
                                                   unregister_watch(on_finish);
                                                 });
      return;
    // 仅在空闲且持有有效句柄时向底层取消监听。
    } else if (is_registered()) {
      // watch is registered -- unwatch
      // 将取消结果交给两阶段上下文，随后还需排空回调。
      librados::AioCompletion *aio_comp =
        librados::Rados::aio_create_completion(new C_UnwatchAndFlush(m_ioctx, on_finish),
                                               &rados_callback<Context, &Context::complete>);
      // 以本轮句柄提交取消请求，不依赖对象名查找监听。
      int r = m_ioctx.aio_unwatch(m_watch_handle, aio_comp);
      // 提交失败触发断言，异步错误由两阶段上下文收集。
      ceph_assert(r == 0);
      // 调用者不再持有异步完成对象。
      aio_comp->release();
      // 提交后立即停用本地句柄，此时旧回调仍可能在途。
      m_watch_handle = 0;
      // 同时清除本地隔离标记。
      m_watch_blocklisted = false;
      return;
    }
  }

  // 没有可注销的句柄时在锁外直接通知成功。
  on_finish->complete(0);
}

// 收到监听错误后先记录，再判断是否应当启动新一轮恢复。
void Watcher::handle_error(uint64_t handle, int err) {
  derr << ": handle=" << handle << ": " << cpp_strerror(err) << dendl;

  // 与注册完成和注销串行判断，避免并发错误重复排队。
  std::scoped_lock locker(m_lock);
  // 即使已有恢复在途，也保留本次错误供完成路径复查。
  m_watch_error = true;

  // 仅空闲且仍有句柄时立即排队，此处未按传入句柄过滤错误。
  if (is_registered()) {
    // 排队之前先占用重监听阶段，后来的注销会等待。
    m_state = STATE_REWATCHING;
    // 单独记录客户端被集群隔离的错误。
    if (err == -EBLOCKLISTED) {
      m_watch_blocklisted = true;
    }
    // 交给工作队列发起恢复，避免在持锁的错误回调里再次取锁。
    m_work_queue->queue(new LambdaContext([this] {
                                            rewatch();
                                          }), 0);
  }
}

// 重监听开始前先查看排队期间是否收到注销请求。
void Watcher::rewatch() {
  dout(20) << dendl;

  Context *unregister_watch_ctx = nullptr;
  {
    // 请求启动时要求独占同一把锁，以便取走旧句柄。
    std::unique_lock locker(m_lock);
    // 入口要求调用者已经切换到重监听阶段。
    ceph_assert(m_state == STATE_REWATCHING);

    // 若上层已要求停止，就不再安装新监听。
    if (m_unregister_watch_ctx != nullptr) {
      // 恢复空闲，使后续注销能直接检查旧句柄。
      m_state = STATE_IDLE;
      // 取走待执行的注销动作，避免在锁内递归进入。
      std::swap(unregister_watch_ctx, m_unregister_watch_ctx);
    } else {
      // 以此刻为界，只让本轮之后到达的错误触发下一轮。
      m_watch_error = false;
      // 将重监听请求的最终结果送回当前监听器。
      Context *ctx = new C_CallbackAdapter<Watcher, &Watcher::handle_rewatch>(this);
      // 共享状态锁和句柄地址，请求在锁内发布替换后的句柄。
      auto req = RewatchRequest::create(m_ioctx, m_oid, m_lock,
                                        &m_watch_ctx, &m_watch_handle, ctx);
      // 请求先注销非零旧句柄，再尝试监听同一对象。
      req->send();
      return;
    }
  }

  // 在锁外唤醒注销路径，由它决定是否还需要取消句柄。
  unregister_watch_ctx->complete(0);
}

// 底层重监听结束后，区分可重试错误和需向上层报告的结果。
void Watcher::handle_rewatch(int r) {
  dout(20) << ": r=" << r << dendl;

  bool watch_error = false;
  Context *unregister_watch_ctx = nullptr;
  {
    // 独占检查请求执行期间累积的错误和注销动作。
    std::scoped_lock locker(m_lock);
    // 此时仍未完成工作队列上的业务回调。
    ceph_assert(m_state == STATE_REWATCHING);

    // 先清除上一轮隔离标记，再按本轮结果判断。
    m_watch_blocklisted = false;
    // 注销优先于错误重试和派生类通知。
    if (m_unregister_watch_ctx != nullptr) {
      dout(10) << ": skipping rewatch -- unregistering" << dendl;
      // 允许注销逻辑检查请求刚刚发布的句柄。
      m_state = STATE_IDLE;
      std::swap(unregister_watch_ctx, m_unregister_watch_ctx);
    // 被隔离时交给上层记录时间，不在此处立即重试。
    } else if (r == -EBLOCKLISTED) {
      m_watch_blocklisted = true;
      derr << ": client blocklisted" << dendl;
    // 对象不存在时也交给上层，避免持续监听已删除的对象。
    } else if (r == -ENOENT) {
      dout(5) << ": object " << m_oid << " does not exist" << dendl;
    // 其他负错误保持重监听阶段，在锁外再次尝试。
    } else if  (r < 0) {
      derr << ": failed to rewatch: " << cpp_strerror(r) << dendl;
      watch_error = true;
    // 即使请求成功，期间又收到错误也要重新建立监听。
    } else if (m_watch_error) {
      derr << ": re-registering watch after error" << dendl;
      watch_error = true;
    }
  }

  // 取走的注销上下文需要在锁外执行，执行后不再分发结果。
  if (unregister_watch_ctx != nullptr) {
    unregister_watch_ctx->complete(0);
    return;
  // 直接开始下一轮，入口会再次检查是否需要注销。
  } else if (watch_error) {
    rewatch();
    return;
  }

  // 将成功或停止重试的结果封装为工作队列回调。
  Context *ctx = new C_CallbackAdapter<Watcher, &Watcher::handle_rewatch_callback>(this);
  // 传递原结果码，排队期间仍保持重监听状态。
  m_work_queue->queue(ctx, r);
}

// 工作队列执行派生类通知后，再决定是否真正结束恢复。
void Watcher::handle_rewatch_callback(int r) {
  dout(10) << ": r=" << r << dendl;
  // 不持基类状态锁调用派生类，使其可独立更新文件系统故障时间。
  handle_rewatch_complete(r);

  bool watch_error = false;
  Context *unregister_watch_ctx = nullptr;
  {
    // 重新取锁，覆盖排队和执行派生类回调期间到达的事件。
    std::scoped_lock locker(m_lock);
    // 状态须保持到业务通知返回，避免提前开始另一轮恢复。
    ceph_assert(m_state == STATE_REWATCHING);

    // 若通知期间请求了注销，优先让它接管句柄。
    if (m_unregister_watch_ctx != nullptr) {
      m_state = STATE_IDLE;
      std::swap(unregister_watch_ctx, m_unregister_watch_ctx);
    // 隔离或对象消失时结束本轮，即使另有错误也不立即重试。
    } else if (r == -EBLOCKLISTED || r == -ENOENT) {
      m_state = STATE_IDLE;
    // 其余失败或新到的错误要求再次恢复。
    } else if (r < 0 || m_watch_error) {
      watch_error = true;
    } else {
      // 成功且无新错误时才按新句柄恢复正常监听。
      m_state = STATE_IDLE;
    }
  }

  // 锁外继续先前延迟的注销，避免重入同一把锁。
  if (unregister_watch_ctx != nullptr) {
    unregister_watch_ctx->complete(0);
  // 没有注销请求且需要恢复时才开始下一轮。
  } else if (watch_error) {
    rewatch();
  }
}

// 使用通知自带的句柄应答，避免误用重监听后得到的新句柄。
void Watcher::acknowledge_notify(uint64_t notify_id, uint64_t handle, bufferlist &bl) {
  // 只回送派生类提供的载荷，不等待目录快照复制完成。
  m_ioctx.notify_ack(m_oid, notify_id, handle, bl);
}

// 将底层通知原样转发，具体消息格式由派生类解释。
void Watcher::WatchCtx::handle_notify(uint64_t notify_id, uint64_t handle,
                                        uint64_t notifier_id, bufferlist& bl) {
  dout(20) << ": notify_id=" << notify_id << ", handle=" << handle
           << ", notifier_id=" << notifier_id << dendl;
  // 区分通知编号、接收句柄与发送方实例号，供派生类处理和应答。
  watcher.handle_notify(notify_id, handle, notifier_id, bl);
}

// 监听通道出错时进入公共恢复流程。
void Watcher::WatchCtx::handle_error(uint64_t handle, int err) {
  dout(20) << dendl;
  // 传递底层报告的句柄和错误码，由外层状态机判断是否排队。
  watcher.handle_error(handle, err);
}

} // namespace mirror
} // namespace cephfs
