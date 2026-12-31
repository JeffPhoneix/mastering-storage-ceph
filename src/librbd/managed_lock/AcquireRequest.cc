// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/managed_lock/AcquireRequest.h"
#include "librbd/Watcher.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_types.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/managed_lock/BreakRequest.h"
#include "librbd/managed_lock/GetLockerRequest.h"
#include "librbd/managed_lock/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::managed_lock::AcquireRequest: " << this \
                           << " " << __func__ << ": "

using std::string;

namespace librbd {

using librbd::util::detail::C_AsyncCallback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

namespace managed_lock {

// 为 ManagedLock 创建一次取锁请求，发送时机由上层工作队列决定。
template <typename I>
AcquireRequest<I>* AcquireRequest<I>::create(librados::IoCtx& ioctx,
                                             Watcher *watcher,
                                             AsioEngine& asio_engine,
                                             const string& oid,
                                             const string& cookie,
                                             bool exclusive,
					     bool blocklist_on_break_lock,
					     uint32_t blocklist_expire_seconds,
                                             Context *on_finish) {
    // 把本地身份和破锁参数一起传给请求，使后续重试沿用同一组设置。
    return new AcquireRequest(ioctx, watcher, asio_engine, oid, cookie,
                              exclusive, blocklist_on_break_lock,
                              blocklist_expire_seconds, on_finish);
}

// 保存跨回调使用的对象名和 cookie，并为最终通知指定执行队列。
template <typename I>
AcquireRequest<I>::AcquireRequest(librados::IoCtx& ioctx, Watcher *watcher,
                                  AsioEngine& asio_engine,
                                  const string& oid,
                                  const string& cookie, bool exclusive,
                                  bool blocklist_on_break_lock,
                                  uint32_t blocklist_expire_seconds,
                                  Context *on_finish)
  : m_ioctx(ioctx), m_watcher(watcher),
    m_cct(reinterpret_cast<CephContext *>(m_ioctx.cct())),
    m_asio_engine(asio_engine), m_oid(oid), m_cookie(cookie),
    m_exclusive(exclusive),
    m_blocklist_on_break_lock(blocklist_on_break_lock),
    m_blocklist_expire_seconds(blocklist_expire_seconds),
    // 包装层在完成时把外层回调入队，避免直接在对象操作回调中推进 ManagedLock。
    m_on_finish(new C_AsyncCallback<asio::ContextWQ>(
      asio_engine.get_work_queue(), on_finish)) {
}

// 析构只回收请求成员，已取得的对象锁由独立的释放流程解除。
template <typename I>
AcquireRequest<I>::~AcquireRequest() {
}

// 先取得可能需要核验的竞争者身份，再尝试写锁。
template <typename I>
void AcquireRequest<I>::send() {
  send_get_locker();
}

// 查询当前锁记录，供本轮加锁遇到竞争时使用。
template <typename I>
void AcquireRequest<I>::send_get_locker() {
  ldout(m_cct, 10) << dendl;

  // 子请求完成后回到本请求判断是否允许尝试加锁。
  Context *ctx = create_context_callback<
    AcquireRequest<I>, &AcquireRequest<I>::handle_get_locker>(this);
  // 让子请求按目标模式筛选持有者，并直接写入本请求的缓存。
  auto req = GetLockerRequest<I>::create(m_ioctx, m_oid, m_exclusive,
                                         &m_locker, ctx);
  // 异步查询期间保留父请求，等回调给出查锁结果。
  req->send();
}

// 只有未发现锁或读到兼容的内部锁时才继续竞争。
template <typename I>
void AcquireRequest<I>::handle_get_locker(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 未找到记录时仍可尝试加锁，最终归属由对象类裁决。
  if (r == -ENOENT) {
    ldout(m_cct, 20) << "no lockers detected" << dendl;
    // 清掉先前的身份，避免随后锁忙时对过期目标发起破锁。
    m_locker = {};
  // 查锁阶段的锁忙表示无法安全接管，直接返回给上层。
  } else if (r == -EBUSY) {
    ldout(m_cct, 5) << "incompatible lock detected" << dendl;
    finish(r);
    return;
  // 其他读取错误不能按空闲处理，保留原始错误码。
  } else if (r < 0) {
    lderr(m_cct) << "failed to retrieve lockers: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 即使查到持有者也先申请锁，对方可能已释放，兼容的共享锁也可能直接成功。
  send_lock();
}

// 组装对象类加锁操作，实际结果在写完成回调中判定。
template <typename I>
void AcquireRequest<I>::send_lock() {
  ldout(m_cct, 10) << "entity=client." << m_ioctx.get_instance_id() << ", "
                   << "cookie=" << m_cookie << dendl;

  librados::ObjectWriteOperation op;
  // 使用本地 cookie 和内部标签申请指定模式，零时长不设置锁到期时间。
  rados::cls::lock::lock(&op, RBD_LOCK_NAME,
                         m_exclusive ? ClsLockType::EXCLUSIVE : ClsLockType::SHARED, m_cookie,
                         util::get_watcher_lock_tag(), "", utime_t(), 0);

  using klass = AcquireRequest;
  // 将对象类返回值送到竞争处理分支。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_lock>(this);
  // 对目标对象提交写操作，此时尚不能宣告持锁。
  int r = m_ioctx.aio_operate(m_oid, rados_completion, &op);
  // 同步返回值只用于检查提交是否成功。
  ceph_assert(r == 0);
  // 释放提交方的完成句柄引用，操作完成后仍会回调本请求。
  rados_completion->release();
}

// 按写锁结果决定完成、刷新持有者或检查旧锁能否清除。
template <typename I>
void AcquireRequest<I>::handle_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 对象类已确认加锁，上层还需完成取锁后的初始化。
  if (r == 0) {
    finish(0);
    return;
  // 查锁未发现持有者或刚清除旧缓存时遇到锁忙，尚无可核验的竞争者记录。
  } else if (r == -EBUSY && m_locker.cookie.empty()) {
    ldout(m_cct, 5) << "already locked, refreshing locker" << dendl;
    // 再查当前持有者，不能用空身份破锁。
    send_get_locker();
    return;
  // 只有锁忙才进入竞争处理，其他错误直接结束本次尝试。
  } else if (r != -EBUSY) {
    lderr(m_cct) << "failed to lock: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 现在既遇到锁忙又有候选持有者，交给破锁请求复核。
  send_break_lock();
}

// 委托子请求检查观察者和锁记录，必要时先封禁再破锁。
template <typename I>
void AcquireRequest<I>::send_break_lock() {
  ldout(m_cct, 10) << dendl;

  // 保留父请求，等待破锁结果决定是否重试写锁。
  Context *ctx = create_context_callback<
    AcquireRequest<I>, &AcquireRequest<I>::handle_break_lock>(this);
  // 最后的布尔参数为假，自动取锁不能强制清除仍有匹配观察者的锁。
  auto req = BreakRequest<I>::create(
    m_ioctx, m_asio_engine, m_oid, m_locker, m_exclusive,
    m_blocklist_on_break_lock, m_blocklist_expire_seconds, false, ctx);
  // 子请求接管核验步骤，父请求此时不并发提交新的取锁操作。
  req->send();
}

// 破锁只清除旧记录，必须重新提交加锁操作才能取得所有权。
template <typename I>
void AcquireRequest<I>::handle_break_lock(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 观察者仍在或持有者已变化都可能要求稍后重试，交由上层决定如何等待。
  if (r == -EAGAIN) {
    ldout(m_cct, 5) << "lock owner is still alive" << dendl;
    finish(r);
    return;
  // 其他破锁错误也终止本轮取锁，避免跳过失败的封禁或核验步骤。
  } else if (r < 0) {
    lderr(m_cct) << "failed to break lock : " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 原目标已清除或已不存在，不能再用它处理下一轮竞争。
  m_locker = {};
  // 若第三方抢先拿锁，新的锁忙结果会触发重新查询。
  send_lock();
}

// 所有终止分支都通过同一个异步包装层交回结果。
template <typename I>
void AcquireRequest<I>::finish(int r) {
  // 将上层回调与结果交给工作队列，无需等待上层状态切换。
  m_on_finish->complete(r);
  // 后续通知不再依赖本请求，可释放缓存和对象名副本。
  delete this;
}

} // namespace managed_lock
} // namespace librbd

template class librbd::managed_lock::AcquireRequest<librbd::ImageCtx>;
