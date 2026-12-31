// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/managed_lock/GetLockerRequest.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/lock/cls_lock_types.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/stringify.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/managed_lock/Types.h"
#include "librbd/managed_lock/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::managed_lock::GetLockerRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace managed_lock {

using librbd::util::create_rados_callback;

// 复制目标对象名，借用调用方提供的结果槽跨越异步读取。
template <typename I>
GetLockerRequest<I>::GetLockerRequest(librados::IoCtx& ioctx,
				      const std::string& oid, bool exclusive,
                                      Locker *locker, Context *on_finish)
  : m_ioctx(ioctx), m_cct(reinterpret_cast<CephContext *>(m_ioctx.cct())),
    m_oid(oid), m_exclusive(exclusive), m_locker(locker),
    m_on_finish(on_finish) {
}

// 从对象类查询锁信息，观察者是否在线由破锁请求另查。
template <typename I>
void GetLockerRequest<I>::send() {
  send_get_lockers();
}

// 将查锁操作和用于解码的应答缓冲区关联起来。
template <typename I>
void GetLockerRequest<I>::send_get_lockers() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectReadOperation op;
  // 按 RBD 锁名读取持有者、模式和标签，暂不判断能否接管。
  rados::cls::lock::get_lock_info_start(&op, RBD_LOCK_NAME);

  using klass = GetLockerRequest<I>;
  // 让读取完成事件携带操作结果进入解码阶段。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_get_lockers>(this);
  // 清空接收区，使完成回调能从缓冲区起点读取本次应答。
  m_out_bl.clear();
  // 提交读操作，结果保存在请求成员中直到回调执行。
  int r = m_ioctx.aio_operate(m_oid, rados_completion, &op, &m_out_bl);
  // 断言只检查提交是否成功，读取错误由完成回调接收。
  ceph_assert(r == 0);
  // 交还本地完成句柄引用，异步操作仍可触发回调。
  rados_completion->release();
}

// 将对象类应答筛选为一条能与观察者匹配的内部锁记录。
template <typename I>
void GetLockerRequest<I>::handle_get_lockers(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 映射的键包含客户端实体和 cookie，值提供持有者地址。
  std::map<rados::cls::lock::locker_id_t,
           rados::cls::lock::locker_info_t> lockers;
  // 模式和标签属于整把锁，所有持有者共用这两项。
  ClsLockType lock_type = ClsLockType::NONE;
  std::string lock_tag;
  // 只有读取成功时才解码，防止用空应答覆盖原始错误。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    // 从同一份应答提取集合和锁属性，解码错误也通过 r 传递。
    r = rados::cls::lock::get_lock_info_finish(&it, &lockers, &lock_type,
                                               &lock_tag);
  }

  // 读取或解码失败时原样返回，不能根据未填充的集合判断锁空闲。
  if (r < 0) {
    lderr(m_cct) << "failed to retrieve lockers: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 集合为空时用缺失状态通知上层，取锁可继续，破锁可直接结束。
  if (lockers.empty()) {
    ldout(m_cct, 20) << "no lockers detected" << dendl;
    finish(-ENOENT);
    return;
  }

  // 非内部标签的锁不参与自动接管，避免干预其他加锁机制。
  if (lock_tag != util::get_watcher_lock_tag()) {
    ldout(m_cct, 5) <<"locked by external mechanism: tag=" << lock_tag << dendl;
    finish(-EBUSY);
    return;
  }

  // 请求独占却查到共享锁时，不能选取其中一个持有者强行清除。
  if (m_exclusive && lock_type == ClsLockType::SHARED) {
    ldout(m_cct, 5) << "incompatible shared lock type detected" << dendl;
    finish(-EBUSY);
    return;
  // 共享请求同样不能把独占持有者当作共享成员处理。
  } else if (!m_exclusive && lock_type == ClsLockType::EXCLUSIVE) {
    ldout(m_cct, 5) << "incompatible exclusive lock type detected" << dendl;
    finish(-EBUSY);
    return;
  }

  // 即使共享锁有多条记录也只取映射首项，后续校验失败不会改选下一项。
  std::map<rados::cls::lock::locker_id_t,
           rados::cls::lock::locker_info_t>::iterator iter = lockers.begin();
  // 先提取用于比对观察者的句柄，无法识别的 cookie 按锁忙返回。
  if (!util::decode_lock_cookie(iter->first.cookie, &m_locker->handle)) {
    ldout(m_cct, 5) << "locked by external mechanism: "
		    << "cookie=" << iter->first.cookie << dendl;
    finish(-EBUSY);
    return;
  }

  // 地址为空就无法可靠比对观察者，即使已写入句柄也要拒绝该记录。
  if (iter->second.addr.is_blank_ip()) {
    ldout(m_cct, 5) << "locker has a blank address" << dendl;
    finish(-EBUSY);
    return;
  }
  // 保留实体和原始 cookie，破锁时按这两个字段指定删除目标。
  m_locker->entity = iter->first.locker;
  m_locker->cookie = iter->first.cookie;
  // 转成与观察者列表可比的旧格式地址字符串。
  m_locker->address = iter->second.addr.get_legacy_str();

  ldout(m_cct, 10) << "retrieved exclusive locker: "
                 << m_locker->entity << "@" << m_locker->address << dendl;
  // 到这里输出的四个字段才全部可用。
  finish(0);
}

// 将最终状态交给等候查锁的请求或直接查询者。
template <typename I>
void GetLockerRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 回调可能立即推进上层状态机，之后不再访问外部结果槽。
  m_on_finish->complete(r);
  // 释放本次读取的应答缓冲区及请求自身。
  delete this;
}

} // namespace managed_lock
} // namespace librbd

template class librbd::managed_lock::GetLockerRequest<librbd::ImageCtx>;
