// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/DemoteRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/mirror/GetInfoRequest.h"
#include "librbd/mirror/snapshot/DemoteRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::DemoteRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace mirror {

using librbd::util::create_context_callback;

// 降级前先确认镜像登记和当前角色，避免提前阻塞其他客户端。
template <typename I>
void DemoteRequest<I>::send() {
  get_info();
}

// 将模式、角色和主站标识保存在请求中，供查询完成后判断。
template <typename I>
void DemoteRequest<I>::get_info() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  auto ctx = create_context_callback<
    DemoteRequest<I>, &DemoteRequest<I>::handle_get_info>(this);
  // 从已打开的映像查询，快照模式可直接使用刷新后的快照表。
  auto req = GetInfoRequest<I>::create(m_image_ctx, &m_mirror_image,
                                       &m_promotion_state,
                                       &m_primary_mirror_uuid, ctx);
  req->send();
}

// 只有启用中的本地主映像才进入取锁阶段。
template <typename I>
void DemoteRequest<I>::handle_get_info(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 查无记录时由下方状态检查拒绝，其余查询错误原样交还。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve mirroring state: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  // 缺失的登记默认为禁用，创建中或禁用中也不能降级。
  } else if (m_mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
    lderr(cct) << "mirroring is not currently enabled" << dendl;
    finish(-EINVAL);
    return;
  // 已失去主角色时不再发起第二次降级。
  } else if (m_promotion_state != PROMOTION_STATE_PRIMARY) {
    lderr(cct) << "image is not primary" << dendl;
    finish(-EINVAL);
    return;
  }

  // 资格检查通过后才开始限制对端请求。
  acquire_lock();
}

// 在映像所有权锁保护下检查独占锁组件并决定是否需要异步取锁。
template <typename I>
void DemoteRequest<I>::acquire_lock() {
  CephContext *cct = m_image_ctx.cct;

  // 共享持锁期间组件不会被并发替换，离开前需结束对指针的访问。
  m_image_ctx.owner_lock.lock_shared();
  if (m_image_ctx.exclusive_lock == nullptr) {
    // 先放开本地读锁，再回调上层或进入快照操作。
    m_image_ctx.owner_lock.unlock_shared();
    // 日志降级依赖独占锁，快照降级允许映像没有该组件。
    if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_JOURNAL) {
      lderr(cct) << "exclusive lock is not active" << dendl;
      finish(-EINVAL);
    } else {
      demote();
    }
    return;
  }

  // avoid accepting new requests from peers while we demote
  // the image
  // 先阻止接收对端请求，覆盖等待取得独占锁的时间。
  m_image_ctx.exclusive_lock->block_requests(0);
  // 记下本次阻塞，取锁失败也要在结束时配对解除。
  m_blocked_requests = true;

  // 已是持有者时省去异步申请，降级后仍会释放独占锁。
  if (m_image_ctx.exclusive_lock->is_lock_owner()) {
    m_image_ctx.owner_lock.unlock_shared();
    demote();
    return;
  }

  ldout(cct, 20) << dendl;

  // 先绑定取锁回调，等待期间不持有本地所有权读锁。
  auto ctx = create_context_callback<
    DemoteRequest<I>,
    &DemoteRequest<I>::handle_acquire_lock>(this, m_image_ctx.exclusive_lock);
  // 发起申请后即放开本地读锁，实际所有权在回调中复查。
  m_image_ctx.exclusive_lock->acquire_lock(ctx);
  m_image_ctx.owner_lock.unlock_shared();
}

// 区分取锁操作的返回值与回调时仍持有独占锁这两个条件。
template <typename I>
void DemoteRequest<I>::handle_acquire_lock(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 申请失败直接走解除阻塞路径，无需主动释放独占锁。
  if (r < 0) {
    lderr(cct) << "failed to lock image: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 等待期间组件可能变化，重新在共享锁下查看当前组件。
  m_image_ctx.owner_lock.lock_shared();
  // 组件仍存在却已经失锁时，按该组件给出的错误终止。
  if (m_image_ctx.exclusive_lock != nullptr &&
      !m_image_ctx.exclusive_lock->is_lock_owner()) {
    r = m_image_ctx.exclusive_lock->get_unlocked_op_error();
    m_image_ctx.owner_lock.unlock_shared();
    lderr(cct) << "failed to acquire exclusive lock" << dendl;
    finish(r);
    return;
  }
  // 组件已消失或仍持锁都继续，调用下层前释放本地锁。
  m_image_ctx.owner_lock.unlock_shared();

  demote();
}

// 按登记模式把降级交给日志或快照实现。
template <typename I>
void DemoteRequest<I>::demote() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  auto ctx = create_context_callback<
    DemoteRequest<I>, &DemoteRequest<I>::handle_demote>(this);
  // 日志路径通过日志所有权变更表达降级。
  if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_JOURNAL) {
    Journal<I>::demote(&m_image_ctx, ctx);
  // 快照路径以全局映像标识关联此次降级操作。
  } else if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    auto req = mirror::snapshot::DemoteRequest<I>::create(
      &m_image_ctx, m_mirror_image.global_image_id, ctx);
    req->send();
  } else {
    lderr(cct) << "unknown image mirror mode: " << m_mirror_image.mode << dendl;
    // 未支持的模式也要先走释放流程，再报告错误。
    m_ret_val = -EOPNOTSUPP;
    release_lock();
  }
}

// 保存降级结果，失败时同样交还独占锁。
template <typename I>
void DemoteRequest<I>::handle_demote(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 先记下业务错误，防止后续解锁结果覆盖它。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to demote image: " << cpp_strerror(r) << dendl;
  }

  release_lock();
}

// 重新查看当前独占锁组件，决定是否需要等待释放回调。
template <typename I>
void DemoteRequest<I>::release_lock() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  // 共享锁保护从读取组件到提交释放的这段访问。
  m_image_ctx.owner_lock.lock_shared();
  // 无组件时跳过释放，结束函数仍会检查已保存的降级错误。
  if (m_image_ctx.exclusive_lock == nullptr) {
    m_image_ctx.owner_lock.unlock_shared();
    finish(0);
    return;
  }

  // 将释放结果交给独立回调，以便与此前的降级错误合并。
  auto ctx = create_context_callback<
    DemoteRequest<I>,
    &DemoteRequest<I>::handle_release_lock>(this, m_image_ctx.exclusive_lock);
  // 提交后放开本地锁，由释放回调继续收尾。
  m_image_ctx.exclusive_lock->release_lock(ctx);
  m_image_ctx.owner_lock.unlock_shared();
}

// 将释放结果送入统一的错误选择和解除阻塞路径。
template <typename I>
void DemoteRequest<I>::handle_release_lock(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 释放失败时保留现场日志，最终返回码还取决于降级结果。
  if (r < 0) {
    lderr(cct) << "failed to release exclusive lock: " << cpp_strerror(r)
               << dendl;
  }

  finish(r);
}

// 先恢复对端请求的接收条件，再让上层恢复映像只读掩码。
template <typename I>
void DemoteRequest<I>::finish(int r) {
  // 降级失败优先，只有降级成功才向上暴露解锁错误。
  if (m_ret_val < 0) {
    r = m_ret_val;
  }

  {
    // 在所有权读锁内核对当前组件，避免解除阻塞时指针失效。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    // 只撤销本请求登记过的阻塞，组件消失时无需再操作。
    if (m_blocked_requests && m_image_ctx.exclusive_lock != nullptr) {
      m_image_ctx.exclusive_lock->unblock_requests();
    }
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 在本地锁外通知调用者，完成后请求自行销毁。
  m_on_finish->complete(r);
  delete this;
}

} // namespace mirror
} // namespace librbd

template class librbd::mirror::DemoteRequest<librbd::ImageCtx>;
