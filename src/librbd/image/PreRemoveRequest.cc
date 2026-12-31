// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/PreRemoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/Utils.h"
#include "librbd/exclusive_lock/StandardPolicy.h"
#include "librbd/image/ListWatchersRequest.h"
#include "librbd/journal/DisabledPolicy.h"
#include "librbd/operation/SnapshotRemoveRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::PreRemoveRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace image {

namespace {

// 根据快照所属命名空间判断预检是否有权自动清理。
bool auto_delete_snapshot(const SnapInfo& snap_info) {
  // 从快照记录提取类型，不能仅凭快照名称判断用途。
  auto snap_namespace_type = cls::rbd::get_snap_namespace_type(
    snap_info.snap_namespace);
  switch (snap_namespace_type) {
  // 只有已进入回收站的快照进入自动删除队列。
  case cls::rbd::SNAPSHOT_NAMESPACE_TYPE_TRASH:
    return true;
  // 普通快照等其他类型都不由这里自动删除。
  default:
    return false;
  }
}

// 识别由后续停用复制阶段处理的快照。
bool ignore_snapshot(const SnapInfo& snap_info) {
  // 按命名空间类型区分复制快照与用户快照。
  auto snap_namespace_type = cls::rbd::get_snap_namespace_type(
    snap_info.snap_namespace);
  switch (snap_namespace_type) {
  // 复制快照暂不阻塞本轮预检，也不加入回收站清理队列。
  case cls::rbd::SNAPSHOT_NAMESPACE_TYPE_MIRROR:
    return true;
  // 其他未获准自动删除的类型会阻止整幅镜像删除。
  default:
    return false;
  }
}

} // anonymous namespace

using util::create_context_callback;
using util::create_rados_callback;

// 先确认客户端有权执行变更，再准备独占访问。
template <typename I>
void PreRemoveRequest<I>::send() {
  auto cct = m_image_ctx->cct;
  // 未识别的操作特性会禁用变更，强制标志不能越过此限制。
  if (m_image_ctx->operations_disabled) {
    lderr(cct) << "image operations disabled due to unsupported op features"
               << dendl;
    finish(-EROFS);
    return;
  }

  // 取锁策略必须在扫描快照和裁剪数据之前决定。
  acquire_exclusive_lock();
}

// 串行替换所有权策略并发起跨客户端的独占锁申请。
template <typename I>
void PreRemoveRequest<I>::acquire_exclusive_lock() {
  // lock for write for set_exclusive_lock_policy()
  // 独占持有本地所有权锁，避免锁组件被并发摘除或策略被替换。
  std::unique_lock owner_locker{m_image_ctx->owner_lock};
  // 当前没有锁组件时无需发起申请。
  if (m_image_ctx->exclusive_lock == nullptr) {
    // 先解锁再进入校验，后面的监听者筛选也要读取所有权状态。
    owner_locker.unlock();
    validate_image_removal();
    return;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // refuse to release exclusive lock when (in the midst of) removing
  // the image
  // 标准策略会拒绝其他客户端要求让锁的请求，包括强制请求。
  m_image_ctx->set_exclusive_lock_policy(
    new exclusive_lock::StandardPolicy<I>(m_image_ctx));

  // do not attempt to open the journal when removing the image in case
  // it's corrupt
  // 仅启用日志的镜像需要改变取锁后的日志打开行为。
  if (m_image_ctx->test_features(RBD_FEATURE_JOURNALING)) {
    // 按所有权锁在前、镜像锁在后的顺序独占修改日志策略。
    std::unique_lock image_locker{m_image_ctx->image_lock};
    // 禁止取锁过程中打开日志，避免损坏的日志妨碍删除。
    m_image_ctx->set_journal_policy(new journal::DisabledPolicy());
  }

  // 保存本次申请的锁组件，供构造回调和发起申请使用。
  m_exclusive_lock = m_image_ctx->exclusive_lock;

  // 将锁对象连同回调目标交给回调适配器。
  auto ctx = create_context_callback<
    PreRemoveRequest<I>,
    &PreRemoveRequest<I>::handle_exclusive_lock>(this, m_exclusive_lock);
  // 提交独占锁申请后本地写锁随作用域释放，申请结果稍后核实。
  m_exclusive_lock->acquire_lock(ctx);
}

// 区分取锁请求返回成功与当前确实拥有镜像锁。
template <typename I>
void PreRemoveRequest<I>::handle_exclusive_lock(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 申请出错或回调时已不是持有者都按未取得锁处理。
  if (r < 0 || !m_image_ctx->exclusive_lock->is_lock_owner()) {
    // 普通删除统一报告忙，交由上层关闭镜像。
    if (!m_force) {
      lderr(cct) << "cannot obtain exclusive lock - not removing" << dendl;
      finish(-EBUSY);
    } else {
      ldout(cct, 5) << "cannot obtain exclusive lock - "
                    << "proceeding due to force flag set" << dendl;
      // 强制删除先停用本地锁组件，仍须通过后续预检。
      shut_down_exclusive_lock();
    }
    return;
  }

  // 取得的独占锁留给调用方后续操作，预检不主动让锁。
  validate_image_removal();
}

// 强制路径重新查看当前锁指针，再异步关闭组件。
template <typename I>
void PreRemoveRequest<I>::shut_down_exclusive_lock() {
  // 共享持锁防止读取指针和提交关闭之间发生并发替换。
  std::shared_lock owner_locker{m_image_ctx->owner_lock};
  // 组件已经摘除时不重复关闭。
  if (m_image_ctx->exclusive_lock == nullptr) {
    // 释放本地读锁后再发起可能回调上层的校验。
    owner_locker.unlock();
    validate_image_removal();
    return;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  auto ctx = create_context_callback<
    PreRemoveRequest<I>,
    &PreRemoveRequest<I>::handle_shut_down_exclusive_lock>(this);

  // 以本轮持锁看到的组件为准，供关闭回调释放引用。
  m_exclusive_lock = m_image_ctx->exclusive_lock;
  // 提交后退出读锁范围，关闭过程可取得所有权写锁摘除组件。
  m_exclusive_lock->shut_down(ctx);
}

// 关闭完成后回收锁引用并核实镜像已解除关联。
template <typename I>
void PreRemoveRequest<I>::handle_shut_down_exclusive_lock(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 无论关闭结果如何都放回引用，清空指针避免再次使用。
  m_exclusive_lock->put();
  m_exclusive_lock = nullptr;

  // 强制标志只容忍取锁失败，关闭本身失败仍需终止。
  if (r < 0) {
    lderr(cct) << "error shutting down exclusive lock: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 成功关闭应已在所有权写锁下清除镜像上的锁指针。
  ceph_assert(m_image_ctx->exclusive_lock == nullptr);
  // 关闭完成才允许按无锁组件的路径继续校验。
  validate_image_removal();
}

// 检查迁移状态，避免删除仍参与迁移的镜像。
template <typename I>
void PreRemoveRequest<I>::validate_image_removal() {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 只有打开上下文明确允许忽略迁移时才跳过迁移特性检查。
  if (!m_image_ctx->ignore_migrating &&
      m_image_ctx->test_features(RBD_FEATURE_MIGRATING)) {
    lderr(cct) << "image in migration state - not removing" << dendl;
    finish(-EBUSY);
    return;
  }

  // 迁移条件通过后再收集可清理快照。
  check_image_snaps();
}

// 在稳定的本地快照表中筛选需要清理的记录。
template <typename I>
void PreRemoveRequest<I>::check_image_snaps() {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 共享持锁阻止刷新或快照移除在遍历中改写本地表。
  m_image_ctx->image_lock.lock_shared();
  // 按编号逐项检查，遇到阻塞项立即终止，尚未实际删除任何快照。
  for (auto& snap_info : m_image_ctx->snap_info) {
    // 回收站记录复制到请求私有表，解锁后可独立遍历。
    if (auto_delete_snapshot(snap_info.second)) {
      m_snap_infos.insert(snap_info);
    } else if (!ignore_snapshot(snap_info.second)) {
      // 非复制且不可自动删除的快照使镜像非空，先解锁再通知上层。
      m_image_ctx->image_lock.unlock_shared();

      ldout(cct, 5) << "image has snapshots - not removing" << dendl;
      finish(-ENOTEMPTY);
      return;
    }
  }
  // 完成遍历后释放读锁，不跨监听查询或快照删除持有。
  m_image_ctx->image_lock.unlock_shared();

  // 确认其他使用者和组关系之前不动待删快照。
  list_image_watchers();
}

// 查询可能仍在使用镜像的其他客户端。
template <typename I>
void PreRemoveRequest<I>::list_image_watchers() {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 排除本次打开产生的监听和可识别的复制实例。
  int flags = LIST_WATCHERS_FILTER_OUT_MY_INSTANCE |
              LIST_WATCHERS_FILTER_OUT_MIRROR_INSTANCES;
  auto ctx = create_context_callback<
    PreRemoveRequest<I>,
    &PreRemoveRequest<I>::handle_list_image_watchers>(this);
  // 将过滤结果写入请求成员，保证异步期间列表仍有效。
  auto req = ListWatchersRequest<I>::create(*m_image_ctx, flags, &m_watchers,
                                            ctx);
  // 由列举回调区分查询失败与确实无人监听。
  req->send();
}

// 只有查询成功才能解释结果列表。
template <typename I>
void PreRemoveRequest<I>::handle_list_image_watchers(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 无法列出镜像头监听者时原样返回错误。
  if (r < 0) {
    lderr(cct) << "error listing image watchers: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 根据已过滤的记录判断占用情况。
  check_image_watchers();
}

// 检查是否仍有不能忽略的监听者。
template <typename I>
void PreRemoveRequest<I>::check_image_watchers() {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 任意剩余记录都会返回忙，强制标志不跳过该判断。
  if (!m_watchers.empty()) {
    lderr(cct) << "image has watchers - not removing" << dendl;
    finish(-EBUSY);
    return;
  }

  // 无其他占用后再检查组关系。
  check_group();
}

// 检查镜像是否必须先从组中移除。
template <typename I>
void PreRemoveRequest<I>::check_group() {
  // 旧格式直接完成预检，不进入组查询和后续自动清理。
  if (m_image_ctx->old_format) {
    finish(0);
    return;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  librados::ObjectReadOperation op;
  // 从新格式镜像头查询所属组的标识。
  librbd::cls_client::image_group_get_start(&op);

  auto rados_completion = create_rados_callback<
    PreRemoveRequest<I>, &PreRemoveRequest<I>::handle_check_group>(this);
  // 清空返回缓冲区，交给异步读操作填充。
  m_out_bl.clear();
  int r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid,
                                          rados_completion, &op, &m_out_bl);
  // 提交成功即可放回句柄引用，组归属仍待回调解码。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 依据解码后的组引用决定能否开始清理快照。
template <typename I>
void PreRemoveRequest<I>::handle_check_group(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "r=" << r << dendl;

  cls::rbd::GroupSpec s;
  // 读取成功时才解码，未支持的查询保留默认组描述。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::image_group_get_finish(&it, &s);
  }
  // 兼容不支持组查询的服务端，其他读取或解码错误直接返回。
  if (r < 0 && r != -EOPNOTSUPP) {
    lderr(cct) << "error fetching group for image: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 有效组引用表示仍有成员关系，返回链接过多错误。
  if (s.is_valid()) {
    lderr(cct) << "image is in a group - not removing" << dendl;
    finish(-EMLINK);
    return;
  }

  // 所有阻塞条件均已检查，开始逐个清理回收站快照。
  remove_snapshot();
}

// 用一次一个在途请求的方式串行删除快照。
template <typename I>
void PreRemoveRequest<I>::remove_snapshot() {
  // 队列耗尽后交给完成函数判断是否曾遇到子镜像引用。
  if (m_snap_infos.empty()) {
    finish(0);
    return;
  }

  auto cct = m_image_ctx->cct;
  // 本轮取最小编号和配套记录，直到回调返回才移出队列。
  auto snap_id = m_snap_infos.begin()->first;
  auto& snap_info = m_snap_infos.begin()->second;
  ldout(cct, 20) << "snap_id=" << snap_id << ", "
                 << "snap_name=" << snap_info.name << dendl;

  // 共享持有所有权锁启动快照操作，函数返回即释放本地锁。
  std::shared_lock owner_lock{m_image_ctx->owner_lock};
  auto ctx = create_context_callback<
    PreRemoveRequest<I>, &PreRemoveRequest<I>::handle_remove_snapshot>(this);
  // 直接提交快照移除子请求，同时给出命名空间、名称和编号。
  auto req = librbd::operation::SnapshotRemoveRequest<I>::create(
    *m_image_ctx, snap_info.snap_namespace, snap_info.name,
    snap_id, ctx);
  // 等待当前项完成，不在这里并发推进下一项。
  req->send();

}

// 对仍有子引用的快照暂记错误，继续尝试清理其他项。
template <typename I>
void PreRemoveRequest<I>::handle_remove_snapshot(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 忙在此按仍挂接子镜像解释，保留快照但不在本轮重试。
  if (r == -EBUSY) {
    ldout(cct, 5) << "skipping attached child" << dendl;
    // 首次遇忙记录子引用错误，后续成功不能将其清除。
    if (m_ret_val == 0) {
      m_ret_val = -ECHILD;
    }
  } else if (r < 0 && r != -ENOENT) {
    // 快照已不存在视同清理完成，其他失败则停止剩余遍历。
    auto snap_id = m_snap_infos.begin()->first;
    lderr(cct) << "failed to auto-prune snapshot " << snap_id << ": "
               << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 每次回调必须对应尚未弹出的首项。
  ceph_assert(!m_snap_infos.empty());
  // 只从本地待办表移除该项，不代表忙快照已从存储删除。
  m_snap_infos.erase(m_snap_infos.begin());

  // 取下一项或在队列耗尽时统一上报。
  remove_snapshot();
}

// 合并暂存的子引用错误与结束状态。
template <typename I>
void PreRemoveRequest<I>::finish(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 先前已记录的子引用错误优先于后续成功或其他失败。
  if (m_ret_val == 0) {
    m_ret_val = r;
  }

  // 通知上层后仅销毁预检请求，镜像关闭仍由上层负责。
  m_on_finish->complete(m_ret_val);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::PreRemoveRequest<librbd::ImageCtx>;
