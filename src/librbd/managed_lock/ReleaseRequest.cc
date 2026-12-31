// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/managed_lock/ReleaseRequest.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_types.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/Watcher.h"
#include "librbd/asio/ContextWQ.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::managed_lock::ReleaseRequest: " \
                            << this << " " << __func__ << ": "

using std::string;

namespace librbd {
namespace managed_lock {

using util::detail::C_AsyncCallback;
using util::create_context_callback;
using util::create_rados_callback;

// 为正常释放、取锁后回退或关闭路径创建一次解锁请求。
template <typename I>
ReleaseRequest<I>* ReleaseRequest<I>::create(librados::IoCtx& ioctx,
                                             Watcher *watcher,
                                             asio::ContextWQ *work_queue,
                                             const string& oid,
                                             const string& cookie,
                                             Context *on_finish) {
  // 传递指定的持锁标识和通知队列，实际解锁由发送入口触发。
  return new ReleaseRequest(ioctx, watcher, work_queue, oid, cookie,
                            on_finish);
}

// 保存本次释放的对象名和 cookie，使异步解锁使用调用时选定的记录。
template <typename I>
ReleaseRequest<I>::ReleaseRequest(librados::IoCtx& ioctx, Watcher *watcher,
                                  asio::ContextWQ *work_queue,
                                  const string& oid, const string& cookie,
                                  Context *on_finish)
  : m_ioctx(ioctx), m_watcher(watcher), m_oid(oid), m_cookie(cookie),
    // 通过队列包装最终通知，让上层在其工作队列上继续收尾。
    m_on_finish(new C_AsyncCallback<asio::ContextWQ>(work_queue, on_finish)) {
}

// 请求析构不注销观察者，也不再次尝试解锁。
template <typename I>
ReleaseRequest<I>::~ReleaseRequest() {
}


// 直接按已知身份解锁，无需像破锁那样查询其他观察者。
template <typename I>
void ReleaseRequest<I>::send() {
  send_unlock();
}

// 用原持锁连接向对象类请求删除自身的锁记录。
template <typename I>
void ReleaseRequest<I>::send_unlock() {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << "entity=client." << m_ioctx.get_instance_id() << ", "
                 << "cookie=" << m_cookie << dendl;

  librados::ObjectWriteOperation op;
  // 对象类从请求来源取得实体，再用给定 cookie 匹配具体记录。
  rados::cls::lock::unlock(&op, RBD_LOCK_NAME, m_cookie);

  using klass = ReleaseRequest;
  // 将对象类应答送到统一的解锁完成处理。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_unlock>(this);
  // 提交写操作后仍需等回调，不能在此清除上层持锁状态。
  int r = m_ioctx.aio_operate(m_oid, rados_completion, &op);
  // 断言检查的是本地提交结果。
  ceph_assert(r == 0);
  // 交还完成句柄的本地引用，异步应答仍由回调接收。
  rados_completion->release();
}

// 将解锁错误限制在本层记录，继续执行上层释放流程。
template <typename I>
void ReleaseRequest<I>::handle_unlock(int r) {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << "r=" << r << dendl;

  // 记录已经消失无需报错，其他失败仅记日志，本层不重试。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to unlock: " << cpp_strerror(r) << dendl;
  }

  // 收尾接口不接收 r，因此解锁失败也会走相同的通知路径。
  finish();
}

// 完成的是本次释放尝试，无法由此确认对象端已无锁。
template <typename I>
void ReleaseRequest<I>::finish() {
  // 固定将零送入工作队列，正常释放路径据此清空本地 cookie。
  m_on_finish->complete(0);
  // 通知已移交队列，本请求无需等上层执行完毕。
  delete this;
}

} // namespace managed_lock
} // namespace librbd

template class librbd::managed_lock::ReleaseRequest<librbd::ImageCtx>;

