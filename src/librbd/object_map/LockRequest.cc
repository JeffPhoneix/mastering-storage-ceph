// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/LockRequest.h"
#include "cls/lock/cls_lock_client.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::LockRequest: "

namespace librbd {
namespace object_map {

using util::create_rados_callback;

// 初始化本轮加锁状态，尚未用过破锁机会。
template <typename I>
LockRequest<I>::LockRequest(I &image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx), m_on_finish(on_finish), m_broke_lock(false) {
}

// 从申请映射锁开始，不预先读取持有者。
template <typename I>
void LockRequest<I>::send() {
  send_lock();
}

// 在 HEAD 映射对象上申请锁，镜像头上的独占锁由另一流程管理。
template <typename I>
void LockRequest<I>::send_lock() {
  CephContext *cct = m_image_ctx.cct;
  // 初次申请和重试都定位到同一 HEAD 映射。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, CEPH_NOSNAP));
  ldout(cct, 10) << this << " " << __func__ << ": oid=" << oid << dendl;

  librados::ObjectWriteOperation op;
  // 使用空凭据和零期限申请独占锁，与后续写入的锁断言相配。
  rados::cls::lock::lock(&op, RBD_LOCK_NAME, ClsLockType::EXCLUSIVE, "", "", "",
                           utime_t(), 0);

  using klass = LockRequest<I>;
  // 把对象类返回码交给加锁回调，供其决定继续查询还是结束。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_lock>(this);
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op);
  // 只验证请求已提交，释放完成句柄引用不会解锁。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 仅在尚未破锁且返回忙时才转去查询持有者。
template <typename I>
Context *LockRequest<I>::handle_lock(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 加锁成功后由刷新流程继续读取，锁留给 ObjectMap 关闭时释放。
  if (*ret_val == 0) {
    return m_on_finish;
  // 相同持有者重复申请按成功处理，无需破坏自己的锁。
  } else if (*ret_val == -EEXIST) {
    // already locked by myself
    *ret_val = 0;
    return m_on_finish;
  // 破锁后再遇忙或遇到其他错误都停止重试。
  } else if (m_broke_lock || *ret_val != -EBUSY) {
    lderr(cct) << "failed to lock object map: " << cpp_strerror(*ret_val)
               << dendl;
    // 清零以允许继续加载，后续需要锁的写操作另有服务端断言。
    *ret_val = 0;
    return m_on_finish;
  }

  // 异步查询接管进度，返回空指针保留当前请求。
  send_get_lock_info();
  return nullptr;
}

// 读取发生冲突的映射锁，取得定向破锁所需的身份。
template <typename I>
void LockRequest<I>::send_get_lock_info() {
  CephContext *cct = m_image_ctx.cct;
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, CEPH_NOSNAP));
  ldout(cct, 10) << this << " " << __func__ << ": oid=" << oid << dendl;

  librados::ObjectReadOperation op;
  // 按申请时相同的锁名查询，避免混用其他命名锁。
  rados::cls::lock::get_lock_info_start(&op, RBD_LOCK_NAME);

  using klass = LockRequest<I>;
  // 查询结果写入成员缓冲区，留给对应回调解码。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_get_lock_info>(this);
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op, &m_out_bl);
  // 确认提交后交还句柄引用，持有者列表尚待解析。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 区分查询期间目标消失、查询失败和可用的持有者列表。
template <typename I>
Context *LockRequest<I>::handle_get_lock_info(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 遇忙到查询之间目标可能消失，直接重试且不消耗破锁机会。
  if (*ret_val == -ENOENT) {
    send_lock();
    return nullptr;
  }

  ClsLockType lock_type;
  std::string lock_tag;
  // 读取成功才解码，锁类型和标签只作为输出接收。
  if (*ret_val == 0) {
    auto it = m_out_bl.cbegin();
    // 把解码结果写回返回码，后续统一判断读取和解析错误。
    *ret_val = rados::cls::lock::get_lock_info_finish(&it, &m_lockers,
                                                      &lock_type, &lock_tag);
  }
  // 拿不到可靠的持有者列表就不发破锁操作。
  if (*ret_val < 0) {
    lderr(cct) << "failed to list object map locks: " << cpp_strerror(*ret_val)
               << dendl;
    // 向刷新流程报告零，结束本轮锁处理。
    *ret_val = 0;
    return m_on_finish;
  }

  // 查询完成后按返回的身份破锁，当前回调暂不完成上层。
  send_break_locks();
  return nullptr;
}

// 把所有查到的持有者放进同一个映射对象写操作。
template <typename I>
void LockRequest<I>::send_break_locks() {
  CephContext *cct = m_image_ctx.cct;
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, CEPH_NOSNAP));
  ldout(cct, 10) << this << " " << __func__ << ": oid=" << oid << ", "
                 << "num_lockers=" << m_lockers.size() << dendl;

  librados::ObjectWriteOperation op;
  // 逐项使用查询时的凭据与客户端身份指定要解除的锁。
  for (auto &locker : m_lockers) {
    rados::cls::lock::break_lock(&op, RBD_LOCK_NAME, locker.first.cookie,
                                 locker.first.locker);
  }

  using klass = LockRequest<I>;
  // 一次异步完成负责判断整组破锁后是否重试。
  librados::AioCompletion *rados_completion =
    create_rados_callback<klass, &klass::handle_break_locks>(this);
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op);
  // 提交后只释放本地完成句柄，重试由回调发起。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 根据破锁结果选择重新申请或结束，不循环清理新持有者。
template <typename I>
Context *LockRequest<I>::handle_break_locks(int *ret_val) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *ret_val << dendl;

  // 先记下已经尝试过破锁，下一次加锁遇忙将直接收尾。
  m_broke_lock = true;
  // 旧锁已解除或已不存在都可以重试，仍需真正申请自己的锁。
  if (*ret_val == 0 || *ret_val == -ENOENT) {
    send_lock();
    return nullptr;
  }

  lderr(cct) << "failed to break object map lock: " << cpp_strerror(*ret_val)
             << dendl;
  // 破锁失败只记录错误，刷新仍可尝试读取映射。
  *ret_val = 0;
  return m_on_finish;
}

} // namespace object_map
} // namespace librbd

template class librbd::object_map::LockRequest<librbd::ImageCtx>;
