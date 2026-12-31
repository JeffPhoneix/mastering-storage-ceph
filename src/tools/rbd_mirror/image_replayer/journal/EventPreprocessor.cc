// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "EventPreprocessor.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/journal/Types.h"

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror

#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::journal::" \
                           << "EventPreprocessor: " << this << " " << __func__ \
                           << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

using librbd::util::create_context_callback;

// 复用回放器持有的资源，让映射变更能传给后续事件。
template <typename I>
EventPreprocessor<I>::EventPreprocessor(I &local_image_ctx,
                                        Journaler &remote_journaler,
                                        const std::string &local_mirror_uuid,
                                        MirrorPeerClientMeta *client_meta,
                                        librbd::asio::ContextWQ *work_queue)
  : m_local_image_ctx(local_image_ctx), m_remote_journaler(remote_journaler),
    m_local_mirror_uuid(local_mirror_uuid), m_client_meta(client_meta),
    m_work_queue(work_queue) {
}

// 回调还会访问处理器，析构前须已结束本轮操作。
template <typename I>
EventPreprocessor<I>::~EventPreprocessor() {
  ceph_assert(!m_in_progress);
}

// 即使事件本身无需改写，过期映射也会触发预处理。
template <typename I>
bool EventPreprocessor<I>::is_required(const EventEntry &event_entry) {
  // 探测时只删除副本中的条目，避免提前修改共享状态。
  SnapSeqs snap_seqs(m_client_meta->snap_seqs);
  // 重命名总要将远端快照编号转换为本地编号。
  return (prune_snap_map(&snap_seqs) ||
          event_entry.get_event_type() ==
            librbd::journal::EVENT_TYPE_SNAP_RENAME);
}

// 保存本轮借用的事件和完成回调，直到完成路径清空它们。
template <typename I>
void EventPreprocessor<I>::preprocess(EventEntry *event_entry,
                                      Context *on_finish) {
  // 只有一组暂存字段，调用方不能并发提交第二条事件。
  ceph_assert(!m_in_progress);
  m_in_progress = true;
  m_event_entry = event_entry;
  m_on_finish = on_finish;

  // 先刷新目录，让实际改写依据最新可见的快照集合。
  refresh_image();
}

// 向本地映像状态机提交刷新，等待其回调再查表。
template <typename I>
void EventPreprocessor<I>::refresh_image() {
  dout(20) << dendl;

  Context *ctx = create_context_callback<
    EventPreprocessor<I>, &EventPreprocessor<I>::handle_refresh_image>(this);
  // 刷新结果决定能否信任本地名称索引。
  m_local_image_ctx.state->refresh(ctx);
}

// 刷新错误原样返回，避免据过期信息删除映射。
template <typename I>
void EventPreprocessor<I>::handle_refresh_image(int r) {
  dout(20) << "r=" << r << dendl;

  // 此时未改写事件，也没有向远端提交元数据。
  if (r < 0) {
    derr << "error encountered during image refresh: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 刷新完成后重新评估需要清理的条目。
  preprocess_event();
}

// 合并本轮删除和新增，最多发起一次客户端更新。
template <typename I>
void EventPreprocessor<I>::preprocess_event() {
  dout(20) << dendl;

  // 重新复制共享映射，探测阶段的副本不跨刷新使用。
  m_snap_seqs = m_client_meta->snap_seqs;
  // 记录删除结果，使普通事件也能带回清理进度。
  m_snap_seqs_updated = prune_snap_map(&m_snap_seqs);

  // 按具体事件类型原地改写，通用分支直接成功。
  int r = std::visit(PreprocessEventVisitor(this),
                     m_event_entry->event);
  // 转换失败时连同本轮删除一起放弃写回。
  if (r < 0) {
    finish(r);
    return;
  }

  // 由变更标志决定是否需要远端往返。
  update_client();
}

// 将远端重命名操作指向同一个本地用户快照。
template <typename I>
int EventPreprocessor<I>::preprocess_snap_rename(
    librbd::journal::SnapRenameEvent &event) {
  dout(20) << "remote_snap_id=" << event.snap_id << ", "
           << "src_snap_name=" << event.src_snap_name << ", "
           << "dest_snap_name=" << event.dst_snap_name << dendl;

  // 已知编号关系优先于名称，避免依赖已经变更的原名。
  auto snap_seq_it = m_snap_seqs.find(event.snap_id);
  // 命中时无需为本次改写新增映射。
  if (snap_seq_it != m_snap_seqs.end()) {
    dout(20) << "remapping remote snap id " << snap_seq_it->first << " "
             << "to local snap id " << snap_seq_it->second << dendl;
    // 后续本地回放直接消费替换后的编号。
    event.snap_id = snap_seq_it->second;
    return 0;
  }

  // 回退查找限定在用户命名空间，使用改名前的名称。
  auto snap_id_it = m_local_image_ctx.snap_ids.find({cls::rbd::UserSnapshotNamespace(),
						     event.src_snap_name});
  // 两种依据均缺失，无法确定操作目标。
  if (snap_id_it == m_local_image_ctx.snap_ids.end()) {
    dout(20) << "cannot map remote snapshot '" << event.src_snap_name << "' "
             << "to local snapshot" << dendl;
    // 清除远端编号并返回缺失错误，阻止误用同号本地快照。
    event.snap_id = CEPH_NOSNAP;
    return -ENOENT;
  }

  dout(20) << "mapping remote snap id " << event.snap_id << " "
           << "to local snap id " << snap_id_it->second << dendl;
  // 新发现的对应关系需要随客户端记录保存。
  m_snap_seqs_updated = true;
  // 先以原远端编号作键，再覆盖事件字段。
  m_snap_seqs[event.snap_id] = snap_id_it->second;
  event.snap_id = snap_id_it->second;
  return 0;
}

// 把变更后的整张映射表随对端元数据写回远端日志。
template <typename I>
void EventPreprocessor<I>::update_client() {
  // 只改写了事件而映射未变时无需更新客户端。
  if (!m_snap_seqs_updated) {
    finish(0);
    return;
  }

  dout(20) << dendl;
  // 从共享记录复制其他字段，仅替换候选映射。
  librbd::journal::MirrorPeerClientMeta client_meta(*m_client_meta);
  client_meta.snap_seqs = m_snap_seqs;

  // 按日志客户端变体格式编码整个注册数据。
  librbd::journal::ClientData client_data(client_meta);
  bufferlist data_bl;
  encode(client_data, data_bl);

  Context *ctx = create_context_callback<
    EventPreprocessor<I>, &EventPreprocessor<I>::handle_update_client>(
      this);
  // 提交后仍保留旧共享映射，等更新回调决定是否替换。
  m_remote_journaler.update_client(data_bl, ctx);
}

// 按远端写入结果决定能否继续本地回放。
template <typename I>
void EventPreprocessor<I>::handle_update_client(int r) {
  dout(20) << "r=" << r << dendl;

  // 即便事件已改写，元数据更新失败仍须向回放器报错。
  if (r < 0) {
    derr << "failed to update mirror peer journal client: "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 先发布新映射，再允许调用方继续处理。
  m_client_meta->snap_seqs = m_snap_seqs;
  finish(0);
}

// 删除指向已不存在的本地快照的映射。
template <typename I>
bool EventPreprocessor<I>::prune_snap_map(SnapSeqs *snap_seqs) {
  bool pruned = false;

  // 共享锁覆盖整次遍历，防止检查期间本地快照目录发生修改。
  std::shared_lock image_locker{m_local_image_ctx.image_lock};
  // 逐项检查映射值所指的本地编号。
  for (auto it = snap_seqs->begin(); it != snap_seqs->end(); ) {
    // 先保存下一项的位置，删除当前项不会使遍历失效。
    auto current_it(it++);
    // 仅凭本地编号是否存在判断，不按名称猜测替代快照。
    if (m_local_image_ctx.snap_info.count(current_it->second) == 0) {
      snap_seqs->erase(current_it);
      // 任一删除都要求调用者考虑写回。
      pruned = true;
    }
  }
  return pruned;
}

// 在排队通知前清空本轮引用，允许下一条事件复用处理器。
template <typename I>
void EventPreprocessor<I>::finish(int r) {
  dout(20) << "r=" << r << dendl;

  // 暂存唯一的完成回调，避免清理时丢失通知。
  Context *on_finish = m_on_finish;
  m_on_finish = nullptr;
  m_event_entry = nullptr;
  // 解除占用并清除变更标志，下一轮会重新复制映射。
  m_in_progress = false;
  m_snap_seqs_updated = false;
  // 成功和失败都经工作队列交回回放器。
  m_work_queue->queue(on_finish, r);
}

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::journal::EventPreprocessor<librbd::ImageCtx>;
