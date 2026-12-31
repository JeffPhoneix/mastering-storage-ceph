// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/managed_lock/ReacquireRequest.h"
#include "librbd/Watcher.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_types.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/managed_lock/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::managed_lock::ReacquireRequest: " \
                           << this << ": " << __func__

using std::string;

namespace librbd {
namespace managed_lock {

using librbd::util::create_rados_callback;

// 固定本轮更新所依据的旧标识和希望写入的新标识。
template <typename I>
ReacquireRequest<I>::ReacquireRequest(librados::IoCtx& ioctx,
                                      const string& oid,
                                      const string& old_cookie,
                                      const string &new_cookie,
                                      bool exclusive,
                                      Context *on_finish)
  : m_ioctx(ioctx), m_oid(oid), m_old_cookie(old_cookie),
    m_new_cookie(new_cookie), m_exclusive(exclusive), m_on_finish(on_finish) {
}


// 直接请求更换 cookie，正常路径无需先释放对象锁。
template <typename I>
void ReacquireRequest<I>::send() {
  set_cookie();
}

// 把原锁的校验条件和新标识放进同一次对象类调用。
template <typename I>
void ReacquireRequest<I>::set_cookie() {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << dendl;

  librados::ObjectWriteOperation op;
  // 对象类核对模式、标签及本客户端的旧记录，新键已占用时也会拒绝更新。
  rados::cls::lock::set_cookie(&op, RBD_LOCK_NAME,
                               m_exclusive ? ClsLockType::EXCLUSIVE : ClsLockType::SHARED,
                               m_old_cookie, util::get_watcher_lock_tag(),
                               m_new_cookie);

  // 由完成回调向上层报告能否改用新 cookie。
  librados::AioCompletion *rados_completion = create_rados_callback<
    ReacquireRequest, &ReacquireRequest::handle_set_cookie>(this);
  // 向原锁对象提交写入，此时上层仍保留旧 cookie。
  int r = m_ioctx.aio_operate(m_oid, rados_completion, &op);
  // 同步返回值仅确认操作已提交。
  ceph_assert(r == 0);
  // 释放本地完成句柄引用，等待异步写结果。
  rados_completion->release();
}

// 区分不支持更新与普通写入故障，二者都保留原始返回值。
template <typename I>
void ReacquireRequest<I>::handle_set_cookie(int r) {
  CephContext *cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
  ldout(cct, 10) << ": r=" << r << dendl;

  // 旧版对象类可能没有更新接口，交由上层安排兼容路径。
  if (r == -EOPNOTSUPP) {
    ldout(cct, 10) << ": OSD doesn't support updating lock" << dendl;
  // 其他失败也不能让上层直接采用新标识。
  } else if (r < 0) {
    lderr(cct) << ": failed to update lock: " << cpp_strerror(r) << dendl;
  }

  // ManagedLock 成功时更新本地 cookie，失败且未关闭时排队释放再取锁。
  m_on_finish->complete(r);
  // 上层已有自己的新旧标识副本，通知后可释放请求。
  delete this;
}

} // namespace managed_lock
} // namespace librbd

template class librbd::managed_lock::ReacquireRequest<librbd::ImageCtx>;
