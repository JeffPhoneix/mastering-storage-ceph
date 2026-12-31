// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/SetImageStateRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/image/GetMetadataRequest.h"
#include "librbd/mirror/snapshot/WriteImageStateRequest.h"

#include <boost/algorithm/string/predicate.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror_snapshot::SetImageStateRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 从目录名称开始收集主快照对应的镜像状态。
template <typename I>
void SetImageStateRequest<I>::send() {
  get_name();
}

// 按源镜像编号向目录查询名称。
template <typename I>
void SetImageStateRequest<I>::get_name() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  librados::ObjectReadOperation op;
  // 编码编号到名称的反向查询，避免直接沿用缓存名。
  cls_client::dir_get_name_start(&op, m_image_ctx->id);

  librados::AioCompletion *comp = create_rados_callback<
    SetImageStateRequest<I>,
    &SetImageStateRequest<I>::handle_get_name>(this);
  // 准备接收目录结果，后续查询会复用同一缓冲区。
  m_bl.clear();
  // 从镜像所在命名空间的目录对象异步读取。
  int r = m_image_ctx->md_ctx.aio_operate(RBD_DIRECTORY, comp, &op, &m_bl);
  // 提交成功后释放句柄引用，名称仍待回调解码。
  ceph_assert(r == 0);
  comp->release();
}

// 取得镜像名后再查询其快照数量限制。
template <typename I>
void SetImageStateRequest<I>::handle_get_name(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 目录读取成功才解码，直接填入待保存状态。
  if (r == 0) {
    auto it = m_bl.cbegin();
    r = cls_client::dir_get_name_finish(&it, &m_image_state.name);
  }

  // 查询或解码失败都不能以空名称继续。
  if (r < 0) {
    lderr(cct) << "failed to retrieve image name: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  ldout(cct, 15) << "name=" << m_image_state.name << dendl;

  // 名称已经独立保存，可以复用接收缓冲区。
  get_snap_limit();
}

// 从镜像头获取快照个数上限。
template <typename I>
void SetImageStateRequest<I>::get_snap_limit() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  librados::ObjectReadOperation op;
  // 读取配置的上限值，不能用现有快照数量替代。
  cls_client::snapshot_get_limit_start(&op);

  librados::AioCompletion *comp = create_rados_callback<
    SetImageStateRequest<I>,
    &SetImageStateRequest<I>::handle_get_snap_limit>(this);
  // 清除目录应答，避免下一次解码读到旧内容。
  m_bl.clear();
  // 此次查询发往镜像头，回调负责解释上限值。
  int r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, comp, &op,
                                          &m_bl);
  // 仅断言提交成功，异步结果仍可能失败。
  ceph_assert(r == 0);
  comp->release();
}

// 将快照数量上限纳入待复制的属性。
template <typename I>
void SetImageStateRequest<I>::handle_get_snap_limit(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 成功时把返回值解码到状态中的上限字段。
  if (r == 0) {
    auto it = m_bl.cbegin();
    r = cls_client::snapshot_get_limit_finish(&it, &m_image_state.snap_limit);
  }

  // 无法取得上限时停止，避免把初始零值当作实际配置。
  if (r < 0) {
    lderr(cct) << "failed to retrieve snapshot limit: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  ldout(cct, 15) << "snap_limit=" << m_image_state.snap_limit << dendl;

  // 头对象的其他键值交给分页读取请求。
  get_metadata();
}

// 获取可复制的元数据，排除本地内部控制键。
template <typename I>
void SetImageStateRequest<I>::get_metadata() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  auto ctx = create_context_callback<
     SetImageStateRequest<I>,
     &SetImageStateRequest<I>::handle_get_metadata>(this);
  // 启用内部键过滤，空前缀和起始键从头遍历，零表示不限制结果总数。
  auto req = image::GetMetadataRequest<I>::create(
    m_image_ctx->md_ctx, m_image_ctx->header_oid, true, "", "", 0,
    &m_image_state.metadata, ctx);
  // 子请求直接填充状态中的映射，待全部页面返回再采集快照。
  req->send();
}

// 补入源镜像的特性和用户快照，形成供对端应用的状态。
template <typename I>
void SetImageStateRequest<I>::handle_get_metadata(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 元数据读取失败时不写出缺少键值的状态。
  if (r < 0) {
    lderr(cct) << "failed to retrieve metadata: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  {
    // 共享锁使特性和快照表在遍历期间保持稳定，防止并发增删使引用失效。
    std::shared_lock image_locker{m_image_ctx->image_lock};

    // 去掉隐式启用的特性位，只把其余位写入状态。
    m_image_state.features =
      m_image_ctx->features & ~RBD_FEATURES_IMPLICIT_ENABLE;

    // 按源端快照编号扫描，每个保留项都沿用原编号作为键。
    for (auto &[snap_id, snap_info] : m_image_ctx->snap_info) {
      auto type = cls::rbd::get_snap_namespace_type(snap_info.snap_namespace);
      // 排除镜像等非用户命名空间，避免复制内部快照。
      if (type != cls::rbd::SNAPSHOT_NAMESPACE_TYPE_USER) {
        // only replicate user snapshots -- trash snapshots will be
        // replicated by an implicit delete if required
        continue;
      }
      // 保存命名空间、名称和保护状态，供回放时对齐用户快照。
      m_image_state.snapshots[snap_id] = {snap_info.snap_namespace,
                                          snap_info.name,
                                          snap_info.protection_status};
    }
  }

  // 离开镜像读锁后再启动异步状态写入。
  write_image_state();
}

// 将完整属性交给分片写请求，关联到当前主快照编号。
template <typename I>
void SetImageStateRequest<I>::write_image_state() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  auto ctx = create_context_callback<
    SetImageStateRequest<I>,
    &SetImageStateRequest<I>::handle_write_image_state>(this);

  // 写请求负责编码并从高下标写到带头部的零号对象。
  auto req = WriteImageStateRequest<I>::create(m_image_ctx, m_snap_id,
                                               m_image_state, ctx);
  // 等待所有分片写完，不能在提交时就发布完成位。
  req->send();
}

// 以分片写入结果决定能否发布主快照。
template <typename I>
void SetImageStateRequest<I>::handle_write_image_state(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 中途失败不设置完成位，这里也不删除已经写出的分片。
  if (r < 0) {
    lderr(cct) << "failed to write image state: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 所有状态对象都写完后才更新镜像头。
  update_primary_snapshot();
}

// 把主快照标记为可供回放器读取的完成状态。
template <typename I>
void SetImageStateRequest<I>::update_primary_snapshot() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 将完成标志设为真，对象进度填零，此时没有对端数据复制进度可报告。
  librbd::cls_client::mirror_image_snapshot_set_copy_progress(
    &op, m_snap_id, true, 0);

  auto aio_comp = create_rados_callback<
    SetImageStateRequest<I>,
    &SetImageStateRequest<I>::handle_update_primary_snapshot>(this);
  // 以独立的头对象写入发布完成位，与状态对象写入分两步完成。
  int r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, aio_comp,
                                          &op);
  // 提交成功后释放本地引用，等回调确认发布结果。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 检查最终完成位是否写入成功。
template <typename I>
void SetImageStateRequest<I>::handle_update_primary_snapshot(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 失败时状态对象可能已齐全，仍须向创建流程报告更新错误。
  if (r < 0) {
    lderr(cct) << "failed to update primary snapshot: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 状态和主快照完成标记均已写入。
  finish(0);
}

// 汇合采集、写状态和发布完成位的结果。
template <typename I>
void SetImageStateRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 回调交还快照创建流程，随后销毁请求内的状态副本。
  m_on_finish->complete(r);
  delete this;
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::SetImageStateRequest<librbd::ImageCtx>;
