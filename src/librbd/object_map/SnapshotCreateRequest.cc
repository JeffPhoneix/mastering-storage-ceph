// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/SnapshotCreateRequest.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "cls/lock/cls_lock_client.h"

#include <iostream>
#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::SnapshotCreateRequest: "

namespace librbd {
namespace object_map {

namespace {

std::ostream& operator<<(std::ostream& os,
                         const SnapshotCreateRequest::State& state) {
  switch(state) {
  case SnapshotCreateRequest::STATE_READ_MAP:
    os << "READ_MAP";
    break;
  case SnapshotCreateRequest::STATE_WRITE_MAP:
    os << "WRITE_MAP";
    break;
  case SnapshotCreateRequest::STATE_ADD_SNAPSHOT:
    os << "ADD_SNAPSHOT";
    break;
  default:
    os << "UNKNOWN (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return os;
}

} // anonymous namespace

// 镜像头已新增快照，先取清洁状态重置之前的 HEAD 映射。
void SnapshotCreateRequest::send() {
  send_read_map();
}

// 按最近一次提交推进复制，只有没有后续异步工作时才允许销毁请求。
bool SnapshotCreateRequest::should_complete(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": state=" << m_state << ", "
                << "r=" << r << dendl;
  // 锁存首个错误，后续失效回调即使成功也不能恢复复制。
  if (r < 0 && m_ret_val == 0) {
    m_ret_val = r;
  }
  // 交给基类的是本次结果，基类以新快照 ID 检查失效位。
  if (m_ret_val < 0) {
    // pass errors down to base class to invalidate the object map
    return Request::should_complete(r);
  }

  // 共享持有所有权锁推进当前步骤，离开回调时释放。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  bool finished = false;
  switch (m_state) {
  // 读到完整原始内容后才能构造快照副本。
  case STATE_READ_MAP:
    send_write_map();
    break;
  // 快照写入成功后再判断是否需要改动 HEAD。
  case STATE_WRITE_MAP:
    finished = send_add_snapshot();
    break;
  // 服务端已更新 HEAD，此时才把相同变更发布到内存。
  case STATE_ADD_SNAPSHOT:
    update_object_map();
    finished = true;
    break;
  // 只有三个阶段会提交回调，其他值说明状态流转异常。
  default:
    ceph_abort();
    break;
  }
  // 返回假时异步基类保留本请求及读缓冲区。
  return finished;
}

// 利用上层已经阻塞写入的窗口，从元数据池读取稳定的映射副本。
void SnapshotCreateRequest::send_read_map() {
  // 发起读取时沿用 ObjectMap::snapshot_add 调用方持有的镜像锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));

  CephContext *cct = m_image_ctx.cct;
  // 源对象固定为 HEAD，不能用新快照 ID 取名。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, CEPH_NOSNAP));
  ldout(cct, 5) << this << " " << __func__ << ": oid=" << oid << dendl;
  // 先记录读阶段，再允许完成回调进入状态机。
  m_state = STATE_READ_MAP;

  // IO is blocked due to the snapshot creation -- consistent to read from disk
  librados::ObjectReadOperation op;
  // 从偏移零读到对象末尾，保留原始编码及校验信息。
  op.read(0, 0, NULL, NULL);

  // 由请求成员接收读取内容，回调可直接将它交给下一次写操作。
  librados::AioCompletion *rados_completion = create_callback_completion();
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op,
                                         &m_read_bl);
  // 这里只核对读取已提交并释放本地句柄引用。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 在修改 HEAD 之前固化快照当时的状态。
void SnapshotCreateRequest::send_write_map() {
  CephContext *cct = m_image_ctx.cct;
  // 目标对象名包含新快照 ID，避免覆盖源映射。
  std::string snap_oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  ldout(cct, 5) << this << " " << __func__ << ": snap_oid=" << snap_oid
                << dendl;
  // 本次完成将决定是否继续重置 HEAD。
  m_state = STATE_WRITE_MAP;

  librados::ObjectWriteOperation op;
  // 整对象覆盖，避免旧内容在新编码末尾残留。
  op.write_full(m_read_bl);

  // 写结果仍回到当前状态机，失败时不会继续标记清洁。
  librados::AioCompletion *rados_completion = create_callback_completion();
  int r = m_image_ctx.md_ctx.aio_operate(snap_oid, rados_completion, &op);
  // 提交后交还句柄引用，等待回调确认副本写入。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 只有快速差异需要在快照边界重新开始跟踪变化。
bool SnapshotCreateRequest::send_add_snapshot() {
  // 在所有权锁之后取镜像读锁，使特性判断与本次提交处于同一锁域。
  std::shared_lock image_locker{m_image_ctx.image_lock};
  // 未启用快速差异时，快照副本写完即是终点。
  if ((m_image_ctx.features & RBD_FEATURE_FAST_DIFF) == 0) {
    return true;
  }

  CephContext *cct = m_image_ctx.cct;
  // 清洁转换只针对 HEAD，刚写好的快照仍保留旧状态。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, CEPH_NOSNAP));
  ldout(cct, 5) << this << " " << __func__ << ": oid=" << oid << dendl;
  // 下一次成功回调负责同步本地 HEAD。
  m_state = STATE_ADD_SNAPSHOT;

  librados::ObjectWriteOperation op;
  // 在同一个对象操作内先验证映射独占锁，失锁时不能继续修改。
  rados::cls::lock::assert_locked(&op, RBD_LOCK_NAME, ClsLockType::EXCLUSIVE, "", "");
  // 要求对象类把存在且未标清洁的条目转换为清洁状态。
  cls_client::object_map_snap_add(&op);

  // 提交到 HEAD 映射，回调结果决定是否更新本地副本。
  librados::AioCompletion *rados_completion = create_callback_completion();
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op);
  ceph_assert(r == 0);
  // 释放句柄引用并返回假，让基类等待这次异步完成。
  rados_completion->release();
  return false;
}

// 按服务端相同的转换规则刷新内存，保留不存在和待定条目。
void SnapshotCreateRequest::update_object_map() {
  // 独占映射锁完成整表扫描，避免读者看到部分转换。
  std::unique_lock object_map_locker{*m_object_map_lock};

  auto it = m_object_map.begin();
  auto end_it = m_object_map.end();
  // 逐个检查两位状态，只有 OBJECT_EXISTS 需要改写。
  for (; it != end_it; ++it) {
    if (*it == OBJECT_EXISTS) {
      // 后续差异计算可据此识别快照以来仍未改写的对象。
      *it = OBJECT_EXISTS_CLEAN;
    }
  }
}

} // namespace object_map
} // namespace librbd
