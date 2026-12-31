// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "SyncPointPruneRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"

#include <set>
#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_sync::SyncPointPruneRequest: " \
                           << this << " " << __func__
namespace rbd {
namespace mirror {
namespace image_sync {

using librbd::util::create_context_callback;

// 固定本轮清理模式和待检查的同步点，后续异步删除沿用这份记录。
template <typename I>
SyncPointPruneRequest<I>::SyncPointPruneRequest(
    I *remote_image_ctx,
    bool sync_complete,
    SyncPointHandler* sync_point_handler,
    Context *on_finish)
  : m_remote_image_ctx(remote_image_ctx),
    m_sync_complete(sync_complete),
    m_sync_point_handler(sync_point_handler),
    m_on_finish(on_finish) {
  // 按值取得列表，先安排快照删除，刷新成功后才裁剪副本。
  m_sync_points_copy = m_sync_point_handler->get_sync_points();
}

// 根据复制是否已完成，分别选择可回收的快照和需要保留的续传边界。
template <typename I>
void SyncPointPruneRequest<I>::send() {
  // 空列表无需检查快照，仍走刷新和更新流程，完成模式由调用者保证有队首。
  if (m_sync_points_copy.empty()) {
    send_remove_snap();
    return;
  }

  // 完成模式只清理刚复制完的队首区间。
  if (m_sync_complete) {
    // if sync is complete, we can remove the master sync point
    // 记住当前终点，再检查紧邻的后继是否仍依赖它。
    auto it = m_sync_points_copy.begin();
    auto& sync_point = *it;

    ++it;
    // 没有后继或后继另有起点时，当前终点才可删除。
    if (it == m_sync_points_copy.end() ||
        it->from_snap_name != sync_point.snap_name) {
      // 将不再充当增量基线的终点加入删除队列。
      m_snap_names.push_back(sync_point.snap_name);
    }

    // 当前区间若有起点，复制完成后也可回收该旧基线。
    if (!sync_point.from_snap_name.empty()) {
      m_snap_names.push_back(sync_point.from_snap_name);
    }
  } else {
    // if we have more than one sync point or invalid sync points,
    // trim them off
    // 共享锁保护按名称查询的快照索引，阻止增删快照的写方在检查期间改动索引。
    std::shared_lock image_locker{m_remote_image_ctx->image_lock};
    // 用集合为本轮待删名称去重，实际删除次序由队列保存。
    std::set<std::string> snap_names;
    // 从尾部向前收集多余区间的快照，最后单独判断队首能否续传。
    for (auto it = m_sync_points_copy.rbegin();
         it != m_sync_points_copy.rend(); ++it) {
      auto& sync_point = *it;
      // 只有队首有机会保留，后继即使快照存在也要裁掉。
      if (&sync_point == &m_sync_points_copy.front()) {
        // 在远端上下文的用户快照索引中找不到终点时，不能按原对象进度续传。
        if (m_remote_image_ctx->get_snap_id(
	      cls::rbd::UserSnapshotNamespace(), sync_point.snap_name) ==
              CEPH_NOSNAP) {
          derr << ": failed to locate sync point snapshot: "
               << sync_point.snap_name << dendl;
        } else if (!sync_point.from_snap_name.empty()) {
          // 即使终点存在，带起点的增量区间也不能作为本次恢复的首个区间。
          derr << ": unexpected from_snap_name in primary sync point: "
               << sync_point.from_snap_name << dendl;
        } else {
          // first sync point is OK -- keep it
          // 找到可用的独立终点，跳过下方入队逻辑以保留其快照和进度。
          break;
        }
        // 标记队首也需从记录移除，并继续收集它引用的快照。
        m_invalid_master_sync_point = true;
      }

      // 不同区间可能引用同一快照，每个终点名称只排队一次。
      if (snap_names.count(sync_point.snap_name) == 0) {
        snap_names.insert(sync_point.snap_name);
        m_snap_names.push_back(sync_point.snap_name);
      }

      // 检查起点引用时要为尚未判定有效性的队首保留终点。
      auto& front_sync_point = m_sync_points_copy.front();
      // 仅收集非空、尚未排队且不等于队首终点的起点，失效队首会自行安排删除。
      if (!sync_point.from_snap_name.empty() &&
          snap_names.count(sync_point.from_snap_name) == 0 &&
          sync_point.from_snap_name != front_sync_point.snap_name) {
        snap_names.insert(sync_point.from_snap_name);
        m_snap_names.push_back(sync_point.from_snap_name);
      }
    }
  }

  // 先释放检查索引的共享锁，删除操作会自行取锁，并可能直接回调。
  send_remove_snap();
}

// 串行处理删除队列，用队首名称关联操作和回调。
template <typename I>
void SyncPointPruneRequest<I>::send_remove_snap() {
  // 即使最初没有待删快照，也要刷新后再提交保留的同步点。
  if (m_snap_names.empty()) {
    send_refresh_image();
    return;
  }

  // 暂不出队，保证回调能取得这次操作对应的名称。
  const std::string &snap_name = m_snap_names.front();

  dout(20) << ": snap_name=" << snap_name << dendl;

  // 每个删除结果都回到同一入口，由它决定是否继续下一项。
  Context *ctx = create_context_callback<
    SyncPointPruneRequest<I>, &SyncPointPruneRequest<I>::handle_remove_snap>(
      this);
  // 只按用户命名空间和名称删除远端同步快照。
  m_remote_image_ctx->operations->snap_remove(cls::rbd::UserSnapshotNamespace(),
					      snap_name.c_str(),
					      ctx);
}

// 消费一次删除结果，允许前一次清理已删掉部分快照的情况。
template <typename I>
void SyncPointPruneRequest<I>::handle_remove_snap(int r) {
  dout(20) << ": r=" << r << dendl;

  // 每次发出删除时都留有一个队首，先复制名称供出队后报错使用。
  ceph_assert(!m_snap_names.empty());
  std::string snap_name = m_snap_names.front();
  m_snap_names.pop_front();

  // 快照索引查无此名时删除可直接回报缺失，按成功继续以兼容重复清理。
  if (r == -ENOENT) {
    r = 0;
  }
  // 其余错误立即上报，已删除的快照不回滚，剩余队列也不再发送。
  if (r < 0) {
    derr << ": failed to remove snapshot '" << snap_name << "': "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 上一项已删除或确认缺失，继续处理下一项或转入刷新。
  send_remove_snap();
}

// 在快照清理结束后同步远端镜像视图，再决定是否更新进度。
template <typename I>
void SyncPointPruneRequest<I>::send_refresh_image() {
  dout(20) << dendl;

  Context *ctx = create_context_callback<
    SyncPointPruneRequest<I>, &SyncPointPruneRequest<I>::handle_refresh_image>(
      this);
  // 将控制权交给镜像状态机，等刷新回调再修改同步点副本。
  m_remote_image_ctx->state->refresh(ctx);
}

// 刷新结果决定本轮能否提交裁剪后的客户端记录。
template <typename I>
void SyncPointPruneRequest<I>::handle_refresh_image(int r) {
  dout(20) << ": r=" << r << dendl;

  // 刷新失败时快照可能已经删除，原客户端记录仍需在下次引导时复核。
  if (r < 0) {
    derr << ": remote image refresh failed: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 远端视图已刷新，可以根据先前的检查结果裁剪记录。
  send_update_sync_points();
}

// 分别按完成和恢复规则生成要写回的同步点列表。
template <typename I>
void SyncPointPruneRequest<I>::send_update_sync_points() {
  dout(20) << dendl;

  // 完成模式由 ImageSync 在队首复制及最终进度写回成功后调用。
  if (m_sync_complete) {
    // 只移除已完成的队首，即使其终点快照还被后继用作起点。
    m_sync_points_copy.pop_front();
  } else {
    // 恢复模式从尾部逐个丢弃后继，最多保留一个可续传的区间。
    while (m_sync_points_copy.size() > 1) {
      m_sync_points_copy.pop_back();
    }
    // 若队首也未通过检查，清空后由 ImageSync 创建新的同步点。
    if (m_invalid_master_sync_point) {
      // all subsequent sync points would have been pruned
      m_sync_points_copy.clear();
    }
  }

  // 将提交结果交给更新回调，删除完成本身还不能宣告清理成功。
  auto ctx = create_context_callback<
    SyncPointPruneRequest<I>,
    &SyncPointPruneRequest<I>::handle_update_sync_points>(this);
  // 保留快照编号映射，日志处理器仅在完成标志为真且列表为空时写入重放状态。
  m_sync_point_handler->update_sync_points(
    m_sync_point_handler->get_snap_seqs(), m_sync_points_copy,
    m_sync_complete, ctx);
}

// 将元数据更新结果返回给等待继续复制或结束同步的 ImageSync。
template <typename I>
void SyncPointPruneRequest<I>::handle_update_sync_points(int r) {
  dout(20) << ": r=" << r << dendl;

  // 更新失败不重建已删快照，后续恢复须重新核对记录与快照。
  if (r < 0) {
    derr << ": failed to update client data: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 由上层检查剩余列表，决定是否还需复制另一区间。
  finish(0);
}

// 统一结束清理请求，后续同步阶段由调用方负责。
template <typename I>
void SyncPointPruneRequest<I>::finish(int r) {
  dout(20) << ": r=" << r << dendl;

  // 回调可能触发引导流程释放处理器，此后不再引用它。
  m_on_finish->complete(r);
  // 终止路径不再发送删除或更新操作，释放请求及其私有队列。
  delete this;
}

} // namespace image_sync
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_sync::SyncPointPruneRequest<librbd::ImageCtx>;
