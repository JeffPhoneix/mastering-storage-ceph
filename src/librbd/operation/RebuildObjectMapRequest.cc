// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/RebuildObjectMapRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "osdc/Striper.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/ObjectMap.h"
#include "librbd/operation/ResizeRequest.h"
#include "librbd/operation/TrimRequest.h"
#include "librbd/operation/ObjectMapIterate.h"
#include "librbd/Utils.h"
#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::RebuildObjectMapRequest: "

namespace librbd {
namespace operation {

using util::create_context_callback;

// 先确保待扫描的对象号有对应映射项。
template <typename I>
void RebuildObjectMapRequest<I>::send() {
  send_resize_object_map();
}

// 每次回调只推进当前阶段，仍有请求在途时返回假。
template <typename I>
bool RebuildObjectMapRequest<I>::should_complete(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " should_complete: " << " r=" << r << dendl;

  // 重新持有所有权读锁，保护下一阶段对锁组件的访问。
  std::shared_lock owner_lock{m_image_ctx.owner_lock};
  switch (m_state) {
  case STATE_RESIZE_OBJECT_MAP:
    ldout(cct, 5) << "RESIZE_OBJECT_MAP" << dendl;
    // 收缩时若尾部仍有非默认项，只允许一次裁剪恢复。
    if (r == -ESTALE && !m_attempted_trim) {
      // objects are still flagged as in-use -- delete them
      // 发出裁剪前置位，使再次遇到同一错误时直接结束。
      m_attempted_trim = true;
      send_trim_image();
      // 保留外层请求，等待裁剪结果替代这次长度错误。
      return false;
    // 调整成功后按实际对象版本核对各项。
    } else if (r == 0) {
      send_verify_objects();
    }
    break;

  case STATE_TRIM_IMAGE:
    ldout(cct, 5) << "TRIM_IMAGE" << dendl;
    // 只有尾部清理成功才重新计算并尝试调整长度。
    if (r == 0) {
      send_resize_object_map();
    }
    break;

  case STATE_VERIFY_OBJECTS:
    ldout(cct, 5) << "VERIFY_OBJECTS" << dendl;
    // 扫描成功后才能保存修正过的映射。
    if (r == 0) {
      send_save_object_map();
    }
    break;

  case STATE_SAVE_OBJECT_MAP:
    ldout(cct, 5) << "SAVE_OBJECT_MAP" << dendl;
    // 映射保存成功才允许清除头对象的无效标志。
    if (r == 0) {
      send_update_header();
    }
    break;
  case STATE_UPDATE_HEADER:
    ldout(cct, 5) << "UPDATE_HEADER" << dendl;
    // 最后一次头对象写入成功才报告重建成功。
    if (r == 0) {
      return true;
    }
    break;

  default:
    // 未定义状态无法解释回调来源。
    ceph_abort();
    break;
  }

  // 取消等重启信号向上传递，当前请求不自行重启。
  if (r == -ERESTART) {
    ldout(cct, 5) << "rebuild object map operation interrupted" << dendl;
    return true;
  // 其他未被恢复分支接管的错误也直接结束。
  } else if (r < 0) {
    lderr(cct) << "rebuild object map encountered an error: " << cpp_strerror(r)
               << dendl;
    return true;
  }
  // 已启动后续步骤，继续等待其完成。
  return false;
}

// 比较当前映射项数与目标版本所需的对象数。
template <typename I>
void RebuildObjectMapRequest<I>::send_resize_object_map() {
  // 上层持有 owner_lock，后续可核对独占锁状态。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  CephContext *cct = m_image_ctx.cct;

  // 在镜像读锁下取得映射、大小和布局的一致视图。
  m_image_ctx.image_lock.lock_shared();
  ceph_assert(m_image_ctx.object_map != nullptr);

  // 先取字节数，再按条带布局换算成映射项数。
  uint64_t size = get_image_size();
  uint64_t num_objects = Striper::get_num_objects(m_image_ctx.layout, size);

  // 数量相同只省去调整，仍需检查每个对象的状态。
  if (m_image_ctx.object_map->size() == num_objects) {
    // 先解镜像锁，遍历器会自行加锁确定扫描范围。
    m_image_ctx.image_lock.unlock_shared();
    send_verify_objects();
    return;
  }

  ldout(cct, 5) << this << " send_resize_object_map" << dendl;
  // 记录回调来源，以便识别可裁剪恢复的错误。
  m_state = STATE_RESIZE_OBJECT_MAP;

  // should have been canceled prior to releasing lock
  // 更改持久映射前确认有锁组件时本端仍是所有者。
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  // 接口接收字节数，新增项以对象不存在为默认状态。
  m_image_ctx.object_map->aio_resize(size, OBJECT_NONEXISTENT,
                                     this->create_callback_context());
  // 发出后释放镜像读锁，由异步结果推动下一步。
  m_image_ctx.image_lock.unlock_shared();
}

// 处理缩短映射时仍标为占用的尾部对象。
template <typename I>
void RebuildObjectMapRequest<I>::send_trim_image() {
  CephContext *cct = m_image_ctx.cct;

  // 共享持有所有权锁，保护裁剪请求发出前的所有权检查。
  std::shared_lock l{m_image_ctx.owner_lock};

  // should have been canceled prior to releasing lock
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());
  ldout(cct, 5) << this << " send_trim_image" << dendl;
  // 裁剪完成后回到长度检查，不能直接保存映射。
  m_state = STATE_TRIM_IMAGE;

  uint64_t new_size;
  uint64_t orig_size;
  {
    // 在同一镜像读锁内确定裁剪的起止字节位置。
    std::shared_lock l{m_image_ctx.image_lock};
    ceph_assert(m_image_ctx.object_map != nullptr);

    // 目标取当前版本所需字节数。
    new_size = get_image_size();
    // 用对象字节数乘映射项数估算原范围上界。
    orig_size = m_image_ctx.get_object_size() *
                m_image_ctx.object_map->size();
  }
  // 从原范围裁到目标大小，进度沿用重建请求的接收器。
  TrimRequest<I> *req = TrimRequest<I>::create(m_image_ctx,
                                               this->create_callback_context(),
                                               orig_size, new_size, m_prog_ctx);
  // 交给裁剪请求清理尾部并异步回报。
  req->send();
}

// 重建策略直接尝试修正单项，不要求遍历器另行作废整张表。
template <typename I>
bool update_object_map(I& image_ctx, uint64_t object_no, uint8_t current_state,
		      uint8_t new_state) {
  CephContext *cct = image_ctx.cct;
  // 区分可并发写的 HEAD 和历史快照。
  uint64_t snap_id = image_ctx.snap_id;

  // 再读映射项，缩短从取得比较值到条件更新的时间。
  current_state = (*image_ctx.object_map)[object_no];
  // HEAD 已标存在但查询未见对象时，可能有写入尚未到达存储端。
  if (current_state == OBJECT_EXISTS && new_state == OBJECT_NONEXISTENT &&
      snap_id == CEPH_NOSNAP) {
    // might be writing object to OSD concurrently
    // 保留存在状态，避免后续读取跳过正在创建的对象。
    new_state = current_state;
  }

  // 过滤掉重新读取后已一致和需要保守保留的项。
  if (new_state != current_state) {
    ldout(cct, 15) << image_ctx.get_object_name(object_no)
                   << " rebuild updating object map "
                   << static_cast<uint32_t>(current_state) << "->"
                   << static_cast<uint32_t>(new_state) << dendl;
    // 映射内部加锁比较旧值，期间已变化的项不会被本次覆盖。
    image_ctx.object_map->set_state(object_no, new_state, current_state);
  }
  // 假表示无需整表失效，与本次是否改动单项无关。
  return false;
}

// 用共用遍历器重建当前版本的内存映射。
template <typename I>
void RebuildObjectMapRequest<I>::send_verify_objects() {
  // 首轮派发沿用当前所有权读锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  CephContext *cct = m_image_ctx.cct;

  // 让扫描回调成功后转入保存阶段。
  m_state = STATE_VERIFY_OBJECTS;
  ldout(cct, 5) << this << " send_verify_objects" << dendl;

  // 注入条件修正策略，避免按普通检查策略作废整表。
  ObjectMapIterateRequest<I> *req =
    new ObjectMapIterateRequest<I>(m_image_ctx,
				   this->create_callback_context(),
				   m_prog_ctx, update_object_map);

  // 等待所有对象回调退出后再保存。
  req->send();
}

// 将本轮修正后的对象映射持久化。
template <typename I>
void RebuildObjectMapRequest<I>::send_save_object_map() {
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  CephContext *cct = m_image_ctx.cct;

  ldout(cct, 5) << this << " send_save_object_map" << dendl;
  // 保存完成与头对象更新是两个独立的阶段。
  m_state = STATE_SAVE_OBJECT_MAP;

  // should have been canceled prior to releasing lock
  // 保存前再次确认独占锁所有权。
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  // 共享锁防止取用映射并提交保存期间组件被替换。
  std::shared_lock image_locker{m_image_ctx.image_lock};
  ceph_assert(m_image_ctx.object_map != nullptr);
  // 保存回调成功后才会进入清除无效位的阶段。
  m_image_ctx.object_map->aio_save(this->create_callback_context());
}

// 提交当前版本的头对象更新，并同步修改本地标志。
template <typename I>
void RebuildObjectMapRequest<I>::send_update_header() {
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));

  // should have been canceled prior to releasing lock
  // 在已有本地所有权锁下检查跨客户端写入资格。
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  ldout(m_image_ctx.cct, 5) << this << " send_update_header" << dendl;
  // 接下来收到的头对象结果决定最终成败。
  m_state = STATE_UPDATE_HEADER;

  librados::ObjectWriteOperation op;

  // 同时选中映射与快速差异无效位，其他标志保持原值。
  uint64_t flags = RBD_FLAG_OBJECT_MAP_INVALID | RBD_FLAG_FAST_DIFF_INVALID;
  // 目标值为零，只清除当前快照或 HEAD 的这两个标志。
  cls_client::set_flags(&op, m_image_ctx.snap_id, 0, flags);

  // 把头对象异步写入结果送回请求状态机。
  librados::AioCompletion *comp = this->create_callback_completion();
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op);
  // 此处只确认提交成功，未等待存储端应答。
  ceph_assert(r == 0);
  comp->release();

  // 独占镜像锁更新本地标志，此时尚未依据写入结果确认成功。
  std::unique_lock image_locker{m_image_ctx.image_lock};
  // 本地清位与远端完成分离，后续写失败时这里没有回滚步骤。
  m_image_ctx.update_flags(m_image_ctx.snap_id, flags, false);
}

// 为调整和裁剪选择同一套目标大小规则。
template <typename I>
uint64_t RebuildObjectMapRequest<I>::get_image_size() const {
  // 镜像锁保护当前版本、调整队列以及大小字段。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  // HEAD 需要考虑正在进行的大小调整。
  if (m_image_ctx.snap_id == CEPH_NOSNAP) {
    // 有排队请求时以队首目标大小为准。
    if (!m_image_ctx.resize_reqs.empty()) {
      return m_image_ctx.resize_reqs.front()->get_image_size();
    } else {
      // 否则沿用当前 HEAD 的字节数。
      return m_image_ctx.size;
    }
  }
  // 快照使用其自身大小，不受 HEAD 调整队列影响。
  return  m_image_ctx.get_image_size(m_image_ctx.snap_id);
}

} // namespace operation
} // namespace librbd

template class librbd::operation::RebuildObjectMapRequest<librbd::ImageCtx>;
