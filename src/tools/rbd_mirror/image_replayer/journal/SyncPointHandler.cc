// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "SyncPointHandler.h"
#include "StateBuilder.h"
#include "include/ceph_assert.h"
#include "include/Context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "librbd/ImageCtx.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::journal::" \
                           << "SyncPointHandler: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

// 从引导取得的客户端元数据开始，保留上次复制留下的断点。
template <typename I>
SyncPointHandler<I>::SyncPointHandler(StateBuilder<I>* state_builder)
  : m_state_builder(state_builder),
    m_client_meta_copy(state_builder->remote_client_meta) {
}

// 将日志格式的同步点逐项还原为复制接口使用的结构。
template <typename I>
typename SyncPointHandler<I>::SyncPoints
SyncPointHandler<I>::get_sync_points() const {
  SyncPoints sync_points;
  // 保留顺序，让调用方仍按原先的快照区间推进。
  for (auto& sync_point : m_client_meta_copy.sync_points) {
    // 同时传递命名空间、目标与起始快照名以及可空的对象编号。
    sync_points.emplace_back(
      sync_point.snap_namespace,
      sync_point.snap_name,
      sync_point.from_snap_name,
      sync_point.object_number);
  }
  return sync_points;
}

// 复制映射供调用方修改，显式更新前不影响工作副本。
template <typename I>
librbd::SnapSeqs SyncPointHandler<I>::get_snap_seqs() const {
  return m_client_meta_copy.snap_seqs;
}

// 在同一份客户端记录中保存快照关系、复制断点和阶段。
template <typename I>
void SyncPointHandler<I>::update_sync_points(
    const librbd::SnapSeqs& snap_seqs, const SyncPoints& sync_points,
    bool sync_complete, Context* on_finish) {
  dout(10) << dendl;

  // 清空无效同步点也可能得到空列表，必须同时确认复制完成。
  if (sync_complete && sync_points.empty()) {
    m_client_meta_copy.state = librbd::journal::MIRROR_PEER_STATE_REPLAYING;
  }

  // 以调用方整批进度替换旧列表，避免保留已移除的同步点。
  m_client_meta_copy.snap_seqs = snap_seqs;
  m_client_meta_copy.sync_points.clear();
  // 逐个转换到日志格式，并根据已有对象进度更新计数。
  for (auto& sync_point : sync_points) {
    m_client_meta_copy.sync_points.emplace_back(
      sync_point.snap_namespace,
      sync_point.snap_name,
      sync_point.from_snap_name,
      sync_point.object_number);

    // 可选值存在时才计数，编号为零表示第一个对象已有进度。
    if (sync_point.object_number) {
      // 零起始编号加一换算为对象数，保留历次记录中的较大值。
      m_client_meta_copy.sync_object_count = std::max(
        m_client_meta_copy.sync_object_count, *sync_point.object_number + 1);
    }
  }

  dout(20) << "client_meta=" << m_client_meta_copy << dendl;
  bufferlist client_data_bl;
  // 编码完整工作副本，包含本轮可能改变的复制阶段。
  librbd::journal::ClientData client_data{m_client_meta_copy};
  encode(client_data, client_data_bl);

  // 回调使用同一工作副本，调用方应等待更新完成再改动它。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_update_sync_points(r, on_finish);
    });
  // 通过远端客户端记录保存复制进度，与日志事件提交位置分开。
  m_state_builder->remote_journaler->update_client(client_data_bl, ctx);
}

// 仅在远端确认后向共享状态发布本轮快照关系和断点。
template <typename I>
void SyncPointHandler<I>::handle_update_sync_points(int r, Context* on_finish) {
  dout(10) << "r=" << r << dendl;

  // 此处没有把副本的复制阶段和对象计数一并赋回。
  if (r >= 0) {
    m_state_builder->remote_client_meta.snap_seqs =
      m_client_meta_copy.snap_seqs;
    m_state_builder->remote_client_meta.sync_points =
      m_client_meta_copy.sync_points;
  } else {
    // 失败只记录错误，共享状态保留原值，工作副本仍是本轮值。
    derr << "failed to update remote journal client meta for image "
         << m_state_builder->global_image_id << ": " << cpp_strerror(r)
         << dendl;
  }

  // 将实际更新结果交给同步流程决定后续动作。
  on_finish->complete(r);
}

} // namespace journal
} // namespace image_sync
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::journal::SyncPointHandler<librbd::ImageCtx>;
