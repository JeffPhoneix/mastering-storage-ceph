// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/watcher/RewatchRequest.h"
#include "common/ceph_mutex.h"
#include "common/errno.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::watcher::RewatchRequest: " \
                           << this << " " << __func__ << " "

namespace librbd {

using util::create_context_callback;
using util::create_rados_callback;

namespace watcher {

using std::string;

// 将本轮恢复绑定到原 Watcher 的监听上下文和共享句柄槽。
RewatchRequest::RewatchRequest(librados::IoCtx& ioctx, const string& oid,
                               ceph::shared_mutex &watch_lock,
                               librados::WatchCtx2 *watch_ctx,
                               uint64_t *watch_handle, Context *on_finish)
  : m_ioctx(ioctx), m_oid(oid), m_watch_lock(watch_lock),
    m_watch_ctx(watch_ctx), m_watch_handle(watch_handle),
    m_on_finish(on_finish) {
}

// 从旧监听的清理开始，后续阶段由异步回调推进。
void RewatchRequest::send() {
  // 沿用 Watcher 启动请求时已取得的写锁。
  unwatch();
}

// 先让旧句柄对读取者失效，再异步注销对应的监听。
void RewatchRequest::unwatch() {
  // 必须独占监听锁，避免读取句柄的线程看到检查与取走之间的状态。
  ceph_assert(ceph_mutex_is_wlocked(m_watch_lock));
  // 上次注册失败后重试时，共享槽可能已经为空。
  if (*m_watch_handle == 0) {
    // 没有可注销的句柄，直接提交新监听并结束本阶段。
    rewatch();
    return;
  }

  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << dendl;

  // 用零作为交换值，让共享槽在恢复期间表示尚无可用句柄。
  uint64_t watch_handle = 0;
  // 局部变量接管旧句柄，此后只用它发起注销。
  std::swap(*m_watch_handle, watch_handle);

  // 注销结果回到当前请求，由回调决定能否继续注册。
  librados::AioCompletion *aio_comp = create_rados_callback<
                        RewatchRequest, &RewatchRequest::handle_unwatch>(this);
  // 按旧句柄异步注销，调用者退出启动路径后即可释放写锁。
  int r = m_ioctx.aio_unwatch(watch_handle, aio_comp);
  // 同步返回值只确认注销已提交。
  ceph_assert(r == 0);
  // 交回提交方的引用，异步完成时仍会调用注销回调。
  aio_comp->release();
}

// 区分禁止该客户端继续访问的错误和可以继续注册的注销失败。
void RewatchRequest::handle_unwatch(int r) {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << "r=" << r << dendl;

  // 客户端已被列入阻止名单，本轮不再发起新监听。
  if (r == -EBLOCKLISTED) {
    lderr(cct) << "client blocklisted" << dendl;
    // 共享句柄已清零，直接把原错误交给外层并销毁请求。
    finish(r);
    return;
  // 其他注销错误只记日志，不恢复已取走的旧句柄。
  } else if (r < 0) {
    lderr(cct) << "failed to unwatch: " << cpp_strerror(r) << dendl;
  }
  // 继续尝试注册，本轮最终状态将取自注册结果。
  rewatch();
}

// 用原监听回调注册同一对象，先把新句柄保存在请求内。
void RewatchRequest::rewatch() {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << dendl;

  // 让注册完成回调负责校验并发布候选句柄。
  librados::AioCompletion *aio_comp = create_rados_callback<
                        RewatchRequest, &RewatchRequest::handle_rewatch>(this);
  // 异步输出指向请求成员，避免直接改写其他线程正在读取的共享槽。
  int r = m_ioctx.aio_watch(m_oid, aio_comp, &m_rewatch_handle, m_watch_ctx);
  // 提交成功尚不能证明新监听已建立。
  ceph_assert(r == 0);
  // 释放本地引用，保留请求本身直到注册回调结束。
  aio_comp->release();
}

// 根据注册结果确定可见句柄，再把控制权交还 Watcher。
void RewatchRequest::handle_rewatch(int r) {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << "r=" << r << dendl;
  // 注册失败时不能信任异步接口写入的候选值。
  if (r < 0) {
    lderr(cct) << "failed to watch object: " << cpp_strerror(r)
               << dendl;
    // 将失败统一表示为无句柄，下轮恢复可跳过注销。
    m_rewatch_handle = 0;
  }

  {
    // 回调重新取得写锁，与读取客户端标识的共享锁互斥。
    std::unique_lock watch_locker{m_watch_lock};
    // 一次写回新句柄或零值，监听状态仍由外层回调推进。
    *m_watch_handle = m_rewatch_handle;
  }

  // 先释放写锁，Watcher 的完成处理还要取得同一把锁。
  finish(r);
}

// 结束当前尝试，外层可在回调中启动另一个恢复请求。
void RewatchRequest::finish(int r) {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << "r=" << r << dendl;

  // 同步交付结果，让上层先检查是否已有注销请求在等待。
  m_on_finish->complete(r);
  // 注销或注册路径已到终点，回收本轮请求及其私有句柄存储。
  delete this;
}

} // namespace watcher
} // namespace librbd

