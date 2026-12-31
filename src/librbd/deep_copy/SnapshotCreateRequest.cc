// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "SetHeadRequest.h"
#include "SnapshotCreateRequest.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ObjectMap.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "osdc/Striper.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::deep_copy::SnapshotCreateRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace deep_copy {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 固定待创建版本的元数据，使异步各阶段使用同一组参数。
template <typename I>
SnapshotCreateRequest<I>::SnapshotCreateRequest(
    I *dst_image_ctx, const std::string &snap_name,
    const cls::rbd::SnapshotNamespace &snap_namespace,
    uint64_t size, const cls::rbd::ParentImageSpec &spec,
    uint64_t parent_overlap, Context *on_finish)
  : m_dst_image_ctx(dst_image_ctx), m_snap_name(snap_name),
    m_snap_namespace(snap_namespace), m_size(size),
    m_parent_spec(spec), m_parent_overlap(parent_overlap),
    m_on_finish(on_finish), m_cct(dst_image_ctx->cct) {

  ldout(m_cct, 20) << "dst_image_id=" << m_dst_image_ctx->id
                   << ", snap_name=" << m_snap_name
                   << ", snap_namespace=" << m_snap_namespace
                   << ", size=" << m_size
                   << ", parent_spec=" << m_parent_spec
                   << ", parent_overlap=" << m_parent_overlap
		   << dendl;
}

// 启动一次目标用户快照重建。
template <typename I>
void SnapshotCreateRequest<I>::send() {
  // 快照会记录当前 HEAD 属性，必须先调整它们。
  send_set_head();
}

// 将容量和父关系修改委托给独立请求。
template <typename I>
void SnapshotCreateRequest<I>::send_set_head() {
  ldout(m_cct, 20) << dendl;

  // 由 HEAD 的最终回调决定能否继续创建。
  auto ctx = create_context_callback<
    SnapshotCreateRequest<I>, &SnapshotCreateRequest<I>::handle_set_head>(this);
  // 用本快照的历史大小和继承范围配置目标镜像。
  auto req = SetHeadRequest<I>::create(m_dst_image_ctx, m_size, m_parent_spec,
                                       m_parent_overlap, ctx);
  // 等待必要的调整完成，属性全匹配时可能同步回调。
  req->send();
}

// 检查目标 HEAD 是否已准备好。
template <typename I>
void SnapshotCreateRequest<I>::handle_set_head(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 任一头属性更新失败都不能据此创建目标快照。
  if (r < 0) {
    lderr(m_cct) << "failed to set head: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 只有 HEAD 已匹配才提交快照操作。
  send_create_snap();
}

// 创建用户快照，暂缓初始化其对象映射。
template <typename I>
void SnapshotCreateRequest<I>::send_create_snap() {
  ldout(m_cct, 20) << "snap_name=" << m_snap_name << dendl;

  int r;
  // 为创建操作单独登记，避免独占锁释放流程漏等此步骤。
  auto finish_op_ctx = start_lock_op(&r);
  // 登记失败时保留已经完成的 HEAD 调整并上报错误。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 先处理快照结果，随后归还该次操作的跟踪计数。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_create_snap(r);
      finish_op_ctx->complete(0);
    });
  // 跳过常规映射复制及静默通知，稍后按实际快照大小建空映射。
  uint64_t flags = SNAP_CREATE_FLAG_SKIP_OBJECT_MAP |
                   SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE;
  // 按本地执行入口的约定持有所有权共享锁。
  std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
  // 使用指定命名空间和名称创建快照，日志操作编号传零。
  m_dst_image_ctx->operations->execute_snap_create(
      m_snap_namespace, m_snap_name.c_str(), ctx, 0U, flags, m_prog_ctx);
}

// 将成功创建的快照交给独立映射初始化阶段。
template <typename I>
void SnapshotCreateRequest<I>::handle_create_snap(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 创建失败时不能依名称为它写对象映射。
  if (r < 0) {
    lderr(m_cct) << "failed to create snapshot '" << m_snap_name << "': "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 为刚建好的快照检查是否需要独立的映射对象。
  send_create_object_map();
}
// 按本地快照编号和历史镜像大小初始化对象映射。
template <typename I>
void SnapshotCreateRequest<I>::send_create_object_map() {

  // 目标未启用对象映射时，快照创建成功即完成。
  if (!m_dst_image_ctx->test_features(RBD_FEATURE_OBJECT_MAP)) {
    finish(0);
    return;
  }

  // 在镜像共享锁下读取名称索引，避免刷新使迭代器失效。
  m_dst_image_ctx->image_lock.lock_shared();
  // 用用户命名空间查找目标分配的编号，不能直接使用源编号。
  auto snap_it = m_dst_image_ctx->snap_ids.find(
    {cls::rbd::UserSnapshotNamespace(), m_snap_name});
  // 创建回调成功仍须核对索引，找不到时无法确定映射对象名。
  if (snap_it == m_dst_image_ctx->snap_ids.end()) {
    lderr(m_cct) << "failed to locate snap: " << m_snap_name << dendl;
    // 先释放共享锁，再通知上层编号缺失。
    m_dst_image_ctx->image_lock.unlock_shared();
    finish(-ENOENT);
    return;
  }
  // 复制编号后即可解锁，不再持有索引迭代器。
  librados::snap_t local_snap_id = snap_it->second;
  m_dst_image_ctx->image_lock.unlock_shared();

  // 用目标镜像标识和本地快照号生成版本专属的映射对象名。
  std::string object_map_oid(librbd::ObjectMap<>::object_map_name(
    m_dst_image_ctx->id, local_snap_id));
  // 按目标条带布局把快照字节大小折算成对象条目数。
  uint64_t object_count = Striper::get_num_objects(m_dst_image_ctx->layout,
                                                   m_size);
  ldout(m_cct, 20) << "object_map_oid=" << object_map_oid << ", "
                   << "object_count=" << object_count << dendl;

  // initialize an empty object map of the correct size (object sync
  // will populate the object map)
  librados::ObjectWriteOperation op;
  // 以不存在作为新增条目的默认状态，后续对象复制再标记存在。
  librbd::cls_client::object_map_resize(&op, object_count, OBJECT_NONEXISTENT);

  int r;
  // 映射写入与快照创建分别登记，期间独占锁状态可能变化。
  auto finish_op_ctx = start_lock_op(&r);
  // 拒绝写映射时返回锁错误，已建快照仍然保留。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 在映射写回调交付结果后注销本步独占锁操作。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_create_object_map(r);
      finish_op_ctx->complete(0);
    });
  // 将状态机回调转换为元数据池写入使用的异步完成句柄。
  librados::AioCompletion *comp = create_rados_callback(ctx);
  // 在元数据池写映射对象，和镜像头是两个不同的对象。
  r = m_dst_image_ctx->md_ctx.aio_operate(object_map_oid, comp, &op);
  // 断言只检查提交结果，实际映射状态由异步回调确认。
  ceph_assert(r == 0);
  // 释放提交方引用，不影响后续完成通知。
  comp->release();
}

// 向外层报告最后一次映射操作的结果。
template <typename I>
void SnapshotCreateRequest<I>::handle_create_object_map(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 写失败时只上报错误，不在此删除已创建的快照。
  if (r < 0) {
    lderr(m_cct) << "failed to create object map: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 空映射可供后续逐对象填充，快照准备完成。
  finish(0);
}

// 在目标所有权锁下申请一次独占锁操作跟踪。
template <typename I>
Context *SnapshotCreateRequest<I>::start_lock_op(int* r) {
  // 保持独占锁指针稳定，登记后即可退出共享锁。
  std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
  // 没有独占锁时仍返回可统一调用的空操作回调。
  if (m_dst_image_ctx->exclusive_lock == nullptr) {
    return new LambdaContext([](int r) {});
  }
  // 交由独占锁判断是否还能接收新的异步操作。
  return m_dst_image_ctx->exclusive_lock->start_op(r);
}

// 通知外层继续处理快照序列并回收本请求。
template <typename I>
void SnapshotCreateRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 由外层根据结果决定是否记录源到目标的编号配对。
  m_on_finish->complete(r);
  // 快照进度上下文随请求一起销毁。
  delete this;
}

} // namespace deep_copy
} // namespace librbd

template class librbd::deep_copy::SnapshotCreateRequest<librbd::ImageCtx>;
