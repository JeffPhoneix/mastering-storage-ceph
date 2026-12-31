// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/rbd/cls_rbd_types.h"
#include "librbd/operation/SnapshotCreateRequest.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageWatcher.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/mirror/snapshot/SetImageStateRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::SnapshotCreateRequest: "

namespace librbd {
namespace operation {

using util::create_async_context_callback;
using util::create_context_callback;
using util::create_rados_callback;

// 从同一组选项分别提取对象映射、静默通知和错误容忍策略。
template <typename I>
SnapshotCreateRequest<I>::SnapshotCreateRequest(I &image_ctx,
                                                Context *on_finish,
						const cls::rbd::SnapshotNamespace &snap_namespace,
                                                const std::string &snap_name,
                                                uint64_t journal_op_tid,
                                                uint64_t flags,
                                                ProgressContext &prog_ctx)
  : Request<I>(image_ctx, on_finish, journal_op_tid),
    m_snap_namespace(snap_namespace), m_snap_name(snap_name),
    m_skip_object_map(flags & SNAP_CREATE_FLAG_SKIP_OBJECT_MAP),
    m_skip_notify_quiesce(flags & SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE),
    m_ignore_notify_quiesce_error(flags & SNAP_CREATE_FLAG_IGNORE_NOTIFY_QUIESCE_ERROR),
    m_prog_ctx(prog_ctx) {
}

// 先验证能否申请自管理快照号，再影响观察者和本地写入。
template <typename I>
void SnapshotCreateRequest<I>::send_op() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 数据池上下文无效时异步返回设备不可用，不进入暂停流程。
  if (!image_ctx.data_ctx.is_valid()) {
    lderr(cct) << "missing data pool" << dendl;
    this->async_complete(-ENODEV);
    return;
  }

  // 从可选的应用静默阶段开始。
  send_notify_quiesce();
}

// 将应用静默与镜像内部阻写分开控制。
template <typename I>
void SnapshotCreateRequest<I>::send_notify_quiesce() {
  // 跳过外部通知仍须在所有权锁下进入本地阻写。
  if (m_skip_notify_quiesce) {
    send_suspend_requests();
    return;
  }

  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 保存本轮通知编号，并经工作队列接收观察者协调结果。
  image_ctx.image_watcher->notify_quiesce(
      &m_request_id, m_prog_ctx, create_async_context_callback(
      image_ctx, create_context_callback<SnapshotCreateRequest<I>,
      &SnapshotCreateRequest<I>::handle_notify_quiesce>(this)));
}

// 在通知返回后判断是否可以冻结本地写入。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_notify_quiesce(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 不容忍通知失败时也要让已经静默的观察者恢复。
  if (*result < 0 && !m_ignore_notify_quiesce_error) {
    lderr(cct) << "failed to notify quiesce: " << cpp_strerror(*result)
               << dendl;
    // 先保存通知错误，避免解除通知的结果覆盖它。
    save_result(result);
    // 此分支已经发起过静默通知，等待对应的解除回调。
    send_notify_unquiesce();
    return nullptr;
  }

  // 异步通知返回时重新获取阻写入口要求的所有权读锁。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  // 通知成功或允许忽略错误时继续。
  send_suspend_requests();
  return nullptr;
}

// 当前尚未挂起其他管理请求，直接进入写入暂停阶段。
template <typename I>
void SnapshotCreateRequest<I>::send_suspend_requests() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // TODO suspend (shrink) resize to ensure consistent RBD mirror
  // 此调用本身没有等待并发缩容结束。
  send_suspend_aio();
}

// 保留暂停管理请求后的衔接点，当前发送函数未安装此回调。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_suspend_requests(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // TODO
  // 若进入此回调，会直接继续阻写。
  send_suspend_aio();
  return nullptr;
}

// 在镜像所有权锁保护下登记本次阻写。
template <typename I>
void SnapshotCreateRequest<I>::send_suspend_aio() {
  I &image_ctx = this->m_image_ctx;
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 分发层排空在途写入并刷新后才回调。
  image_ctx.io_image_dispatcher->block_writes(create_context_callback<
    SnapshotCreateRequest<I>,
    &SnapshotCreateRequest<I>::handle_suspend_aio>(this));
}

// 根据排空结果决定是否可以建立快照写入边界。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_suspend_aio(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 失败时阻写成功标记仍为假，后面的公共清理不会调用解除阻写。
  if (*result < 0) {
    lderr(cct) << "failed to block writes: " << cpp_strerror(*result) << dendl;
    // 保存排空失败并转入观察者恢复流程。
    save_result(result);
    return send_notify_unquiesce();
  }

  // 标记后续退出路径需要恢复本地写入。
  m_writes_blocked = true;

  // 写入已暂停，现在才安排操作开始事件。
  send_append_op_event();
  return nullptr;
}

// 在快照号分配前接入新日志或已存在的重放事务。
template <typename I>
void SnapshotCreateRequest<I>::send_append_op_event() {
  I &image_ctx = this->m_image_ctx;
  // 没有安装日志回调时由当前路径直接发起编号分配。
  if (!this->template append_op_event<
        SnapshotCreateRequest<I>,
        &SnapshotCreateRequest<I>::handle_append_op_event>(this)) {
    send_allocate_snap_id();
    return;
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
}

// 日志回调决定是否继续占用数据池快照号。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_append_op_event(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 失败时尚无编号要回收，只需保留错误并恢复写入和通知。
  if (*result < 0) {
    lderr(cct) << "failed to commit journal entry: " << cpp_strerror(*result)
               << dendl;
    save_result(result);
    return send_notify_unquiesce();
  }

  // 开始事件已获准继续，进入数据池分配阶段。
  send_allocate_snap_id();
  return nullptr;
}

// 为本次尝试向数据池异步申请编号。
template <typename I>
void SnapshotCreateRequest<I>::send_allocate_snap_id() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 将分配结果交给专用回调，编号由数据池写入请求字段。
  librados::AioCompletion *rados_completion = create_rados_callback<
    SnapshotCreateRequest<I>,
    &SnapshotCreateRequest<I>::handle_allocate_snap_id>(this);
  // 这里只取得自管理编号，尚未把名称写入镜像头部。
  image_ctx.data_ctx.aio_selfmanaged_snap_create(&m_snap_id, rados_completion);
  // 释放本地完成句柄引用，异步请求仍持有回调。
  rados_completion->release();
}

// 以分配结果决定是否可使用请求中的编号。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_allocate_snap_id(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << ", "
                << "snap_id=" << m_snap_id << dendl;

  // 编号申请失败时不发送头部操作，也不回收未取得的编号。
  if (*result < 0) {
    lderr(cct) << "failed to allocate snapshot id: " << cpp_strerror(*result)
               << dendl;
    save_result(result);
    return send_notify_unquiesce();
  }

  // 数据池已分配编号，接下来在元数据池登记快照。
  send_create_snap();
  return nullptr;
}

// 取当前镜像信息并按头部格式登记新快照。
template <typename I>
void SnapshotCreateRequest<I>::send_create_snap() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 按所有权锁再镜像锁的顺序共享读取锁归属、容量和父信息。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  std::shared_lock image_locker{image_ctx.image_lock};

  // should have been canceled prior to releasing lock
  // 配置了独占锁时必须仍是锁持有者。
  ceph_assert(image_ctx.exclusive_lock == nullptr ||
              image_ctx.exclusive_lock->is_lock_owner());

  // save current size / parent info for creating snapshot record in ImageCtx
  // 保存同一临界区内的容量和继承关系，供异步成功后建立本地记录。
  m_size = image_ctx.size;
  m_parent_info = image_ctx.parent_md;

  librados::ObjectWriteOperation op;
  // 旧格式只携带编号和名称。
  if (image_ctx.old_format) {
    cls_client::old_snapshot_add(&op, m_snap_id, m_snap_name);
  } else {
    // 新格式还需写入快照所属的命名空间。
    cls_client::snapshot_add(&op, m_snap_id, m_snap_name, m_snap_namespace);
  }

  // 在头部响应中区分重试和编号回收。
  librados::AioCompletion *rados_completion = create_rados_callback<
    SnapshotCreateRequest<I>,
    &SnapshotCreateRequest<I>::handle_create_snap>(this);
  // 把添加操作提交到元数据池的头对象。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid,
                                       rados_completion, &op);
  // 提交成功后释放句柄引用，最终创建结果仍待回调。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 将过期编号重试与普通创建失败的补偿路径分开。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_create_snap(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 新格式编号落后于头部快照序列时保持阻写并重取编号，这里未先释放旧编号。
  if (*result == -ESTALE) {
    send_allocate_snap_id();
    return nullptr;
  // 其他头部错误需先保存，再异步归还数据池编号。
  } else if (*result < 0) {
    save_result(result);
    send_release_snap_id();
    return nullptr;
  }

  // 头部记录已存在，此后的附加步骤失败也不走编号回收。
  return send_create_object_map();
}

// 在头部创建成功后按需保留该时点的对象映射。
template <typename I>
Context *SnapshotCreateRequest<I>::send_create_object_map() {
  I &image_ctx = this->m_image_ctx;

  // 在读锁内检查并使用当前映射，避免与映射替换交错。
  image_ctx.image_lock.lock_shared();
  // 无映射或要求跳过时先解锁，后续可能取镜像写锁。
  if (image_ctx.object_map == nullptr || m_skip_object_map) {
    image_ctx.image_lock.unlock_shared();

    // 仍需判断是否有镜像同步状态要保存。
    return send_create_image_state();
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 以新快照号请求保存映射，等待完成后再推进。
  image_ctx.object_map->snapshot_add(
    m_snap_id, create_context_callback<
      SnapshotCreateRequest<I>,
      &SnapshotCreateRequest<I>::handle_create_object_map>(this));
  // 映射操作已提交，等待期间释放镜像读锁。
  image_ctx.image_lock.unlock_shared();
  return nullptr;
}

// 处理快照已经登记但对象映射可能失败的部分成功状态。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_create_object_map(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 失败时跳过额外的镜像状态保存，保留映射错误。
  if (*result < 0) {
    lderr(cct) << this << " " << __func__ << ": failed to snapshot object map: "
               << cpp_strerror(*result) << dendl;

    save_result(result);
    // 头部快照仍然有效，恢复写入前必须切换写上下文。
    update_snap_context();
    return send_notify_unquiesce();
  }

  // 映射已就绪，继续检查镜像同步命名空间。
  return send_create_image_state();
}

// 仅在主端镜像同步快照上写入额外的镜像状态。
template <typename I>
Context *SnapshotCreateRequest<I>::send_create_image_state() {
  I &image_ctx = this->m_image_ctx;
  // 用命名空间的实际类型识别镜像同步快照。
  auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
    &m_snap_namespace);
  // 普通快照和非主端快照可直接发布上下文并恢复写入。
  if (mirror_ns == nullptr || !mirror_ns->is_primary()) {
    update_snap_context();
    return send_notify_unquiesce();
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 用已登记的快照号关联镜像状态子请求。
  auto req = mirror::snapshot::SetImageStateRequest<I>::create(
      &image_ctx, m_snap_id, create_context_callback<
      SnapshotCreateRequest<I>,
      &SnapshotCreateRequest<I>::handle_create_image_state>(this));
  // 由子请求完成回调接管后续发布和恢复。
  req->send();
  return nullptr;
}

// 将镜像状态保存结果与已生效的快照记录分开处理。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_create_image_state(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 即使附加状态保存失败，也要让数据写入使用新序列。
  update_snap_context();
  // 保存失败会返回给上层，但不删除头部记录。
  if (*result < 0) {
    lderr(cct) << this << " " << __func__ << ": failed to create image state: "
               << cpp_strerror(*result) << dendl;
    save_result(result);
  }

  // 上下文已切换，可以恢复写入并结束静默期。
  return send_notify_unquiesce();
}

// 对头部添加失败的尝试执行数据池编号回收。
template <typename I>
void SnapshotCreateRequest<I>::send_release_snap_id() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 只允许归还已经分配的编号。
  ceph_assert(m_snap_id != CEPH_NOSNAP);

  librados::AioCompletion *rados_completion = create_rados_callback<
    SnapshotCreateRequest<I>,
    &SnapshotCreateRequest<I>::handle_release_snap_id>(this);
  // 在分配编号的同一数据池发起移除。
  image_ctx.data_ctx.aio_selfmanaged_snap_remove(m_snap_id, rados_completion);
  // 本地放弃句柄引用，清理完成由回调继续。
  rados_completion->release();
}

// 回收回调不再保存新错误，继续走恢复流程。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_release_snap_id(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 跳过解除通知且无需提交日志时，适配器仍会把本次回收结果传给完成上下文。
  return send_notify_unquiesce();
}

// 先按标记恢复本地写入，再决定是否需等待解除静默通知。
template <typename I>
Context *SnapshotCreateRequest<I>::send_notify_unquiesce() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 只有阻写成功回调置位后才会撤销一次阻写。
  if (m_writes_blocked) {
    image_ctx.io_image_dispatcher->unblock_writes();
  }

  // 跳过通知时仅把保存的结果传给收尾工厂，没有改写当前回调的返回码。
  if (m_skip_notify_quiesce) {
    return this->create_context_finisher(m_ret_val);
  }

  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 使用最初的请求号通知观察者恢复，等待回调再结束请求。
  image_ctx.image_watcher->notify_unquiesce(
    m_request_id, create_context_callback<
      SnapshotCreateRequest<I>,
      &SnapshotCreateRequest<I>::handle_notify_unquiesce>(this));

  return nullptr;
}

// 恢复通知只作清理，最终返回此前保存的创建结果。
template <typename I>
Context *SnapshotCreateRequest<I>::handle_notify_unquiesce(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": r=" << *result << dendl;

  // 解除静默失败只记录错误，不替换创建结果。
  if (*result < 0) {
    lderr(cct) << "failed to notify unquiesce: " << cpp_strerror(*result)
               << dendl;
    // ignore error
  }

  // 同时修正适配器传给完成上下文的返回码。
  *result = m_ret_val;
  // 日志提交路径也使用同一保存结果。
  return this->create_context_finisher(m_ret_val);
}

// 在恢复数据写入前把已登记的快照发布到本地镜像。
template <typename I>
void SnapshotCreateRequest<I>::update_snap_context() {
  I &image_ctx = this->m_image_ctx;

  // 持所有权读锁及镜像写锁，串行更新快照索引和写上下文。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  std::unique_lock image_locker{image_ctx.image_lock};
  // 若刷新路径已经载入该编号，避免重复插入并重复推进序列。
  if (image_ctx.get_snap_info(m_snap_id) != NULL) {
    return;
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // should have been canceled prior to releasing lock
  // 本地切换前再次确认启用独占锁时仍有所有权。
  ceph_assert(image_ctx.exclusive_lock == nullptr ||
              image_ctx.exclusive_lock->is_lock_owner());

  // immediately add a reference to the new snapshot
  // 使用当前时间及提交头部时保留的信息建立本地快照记录。
  utime_t snap_time = ceph_clock_now();
  // 同步维护编号和名称索引，初始保护状态为未保护。
  image_ctx.add_snap(m_snap_namespace, m_snap_name, m_snap_id, m_size,
		     m_parent_info, RBD_PROTECTION_STATUS_UNPROTECTED,
		     0, snap_time);

  // immediately start using the new snap context if we
  // own the exclusive lock
  std::vector<snapid_t> snaps;
  // 新编号放在写快照列表首位，后面保留已有编号的顺序。
  snaps.push_back(m_snap_id);
  snaps.insert(snaps.end(), image_ctx.snapc.snaps.begin(),
               image_ctx.snapc.snaps.end());

  // 以新编号推进写序列并替换整份列表。
  image_ctx.snapc.seq = m_snap_id;
  image_ctx.snapc.snaps.swap(snaps);
  // 向原数据池上下文设置写序列和镜像快照列表。
  image_ctx.data_ctx.selfmanaged_snap_set_write_ctx(
    image_ctx.snapc.seq, image_ctx.snaps);
  // 重建并发布供后续数据请求使用的新上下文。
  image_ctx.rebuild_data_io_context();

  // 迁移期间还需检查源端当前版本对应的目标快照列表。
  if (!image_ctx.migration_info.empty()) {
    // 当前版本以无快照哨兵作为键，映射值必须至少有一个目标。
    auto it = image_ctx.migration_info.snap_map.find(CEPH_NOSNAP);
    ceph_assert(it != image_ctx.migration_info.snap_map.end());
    ceph_assert(!it->second.empty());
    // 仅将仍指向当前版本的首项固定到新快照，保留已有明确映射。
    if (it->second[0] == CEPH_NOSNAP) {
      ldout(cct, 5) << this << " " << __func__
                    << ": updating migration snap_map" << dendl;
      it->second[0] = m_snap_id;
    }
  }
}

} // namespace operation
} // namespace librbd

template class librbd::operation::SnapshotCreateRequest<librbd::ImageCtx>;
