// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "SnapshotCopyRequest.h"
#include "SetHeadRequest.h"
#include "SnapshotCreateRequest.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ObjectMap.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "osdc/Striper.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::deep_copy::SnapshotCopyRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace deep_copy {

namespace {

// 从按命名空间和名称索引的表中反查快照名。
template <typename I>
const std::string &get_snapshot_name(I *image_ctx, librados::snap_t snap_id) {
  // 编号保存在映射值中，需要逐项比较而不能直接按键查询。
  auto snap_it = std::find_if(image_ctx->snap_ids.begin(),
                              image_ctx->snap_ids.end(),
                              [snap_id](
				const std::pair<
					  std::pair<cls::rbd::SnapshotNamespace,
						    std::string>,
					  librados::snap_t> &pair) {
    // 匹配同一镜像内的快照编号，不跨镜像比较名称。
    return pair.second == snap_id;
  });
  // 调用处假定选中的编号仍存在，缺失会触发断言。
  ceph_assert(snap_it != image_ctx->snap_ids.end());
  // 返回表内名称引用，调用者将其复制到请求成员。
  return snap_it->first.second;
}

} // anonymous namespace

using librbd::util::create_context_callback;
using librbd::util::unique_lock_name;

// 记录现有版本配对并分别取得两端待扫描的编号集合。
template <typename I>
SnapshotCopyRequest<I>::SnapshotCopyRequest(I *src_image_ctx,
                                            I *dst_image_ctx,
                                            librados::snap_t src_snap_id_start,
                                            librados::snap_t src_snap_id_end,
                                            librados::snap_t dst_snap_id_start,
                                            bool flatten,
                                            asio::ContextWQ *work_queue,
                                            SnapSeqs *snap_seqs,
                                            Context *on_finish)
  : RefCountedObject(dst_image_ctx->cct), m_src_image_ctx(src_image_ctx),
    m_dst_image_ctx(dst_image_ctx), m_src_snap_id_start(src_snap_id_start),
    m_src_snap_id_end(src_snap_id_end), m_dst_snap_id_start(dst_snap_id_start),
    m_flatten(flatten), m_work_queue(work_queue), m_snap_seqs_result(snap_seqs),
    m_snap_seqs(*snap_seqs), m_on_finish(on_finish), m_cct(dst_image_ctx->cct),
    m_lock(ceph::make_mutex(unique_lock_name("SnapshotCopyRequest::m_lock", this))) {
  // 两端都从零开始或都给出增量基线，禁止只为一端指定起点。
  ceph_assert((m_src_snap_id_start == 0 && m_dst_snap_id_start == 0) ||
              (m_src_snap_id_start > 0 && m_dst_snap_id_start > 0));

  // snap ids ordered from oldest to newest
  // 源镜像共享锁覆盖快照列表复制，后续扫描只持有编号副本。
  m_src_image_ctx->image_lock.lock_shared();
  // 插入有序集合，使扫描按创建编号从旧到新推进。
  m_src_snap_ids.insert(src_image_ctx->snaps.begin(),
                        src_image_ctx->snaps.end());
  // 先释放源锁，再独立读取目标列表。
  m_src_image_ctx->image_lock.unlock_shared();

  // 在目标镜像共享锁下保存清理阶段的初始范围。
  m_dst_image_ctx->image_lock.lock_shared();
  m_dst_snap_ids.insert(dst_image_ctx->snaps.begin(),
                        dst_image_ctx->snaps.end());
  // 后续删除会改变镜像列表，不影响请求保存的编号集合。
  m_dst_image_ctx->image_lock.unlock_shared();

  // 终点指定了实际快照时排除更晚的源版本。
  if (m_src_snap_id_end != CEPH_NOSNAP) {
    // 从首个严格大于终点的编号开始删除，保留终点本身。
    m_src_snap_ids.erase(m_src_snap_ids.upper_bound(m_src_snap_id_end),
                         m_src_snap_ids.end());
  }

  ldout(m_cct, 20) << "src_image_id=" << m_src_image_ctx->id
                   << ", dst_image_id=" << m_dst_image_ctx->id
                   << ", src_snap_id_start=" << m_src_snap_id_start
                   << ", src_snap_id_end=" << m_src_snap_id_end
                   << ", dst_snap_id_start=" << m_dst_snap_id_start
                   << ", src_snap_ids=" << m_src_snap_ids
                   << ", dst_snap_ids=" << m_dst_snap_ids
		   << dendl;
}

// 先分别验证两幅镜像内部的父关系，再开始修改目标。
template <typename I>
void SnapshotCopyRequest<I>::send() {
  cls::rbd::ParentImageSpec src_parent_spec;
  // 源端只需确认各版父规格一致，不将其直接用作目标父标识。
  int r = validate_parent(m_src_image_ctx, &src_parent_spec);
  // 源端存在多个有效父规格时，尚未发起任何目标变更。
  if (r < 0) {
    lderr(m_cct) << "source image parent spec mismatch" << dendl;
    // 将入口失败排队返回，不进入解除保护阶段。
    error(r);
    return;
  }

  // 单独提取目标端可复用的父规格，允许与源端标识不同。
  r = validate_parent(m_dst_image_ctx, &m_dst_parent_spec);
  // 目标内部父规格冲突也无法用单一父关系重建快照。
  if (r < 0) {
    lderr(m_cct) << "destination image parent spec mismatch" << dendl;
    // 通过同一工作队列交付目标校验错误。
    error(r);
    return;
  }

  // 删除前先处理目标保护关系，避免直接删除仍受保护的快照。
  send_snap_unprotect();
}

// 向串行状态机提出取消请求。
template <typename I>
void SnapshotCopyRequest<I>::cancel() {
  // 只与回调中的标志读取互斥，不持锁等待远端操作。
  std::lock_guard locker{m_lock};

  ldout(m_cct, 20) << dendl;
  // 在途操作仍可生效，后续检查点负责交付取消。
  m_canceled = true;
}

// 查找下一份已不需保留保护状态的目标快照。
template <typename I>
void SnapshotCopyRequest<I>::send_snap_unprotect() {

  // 没有断点时从目标最旧编号开始。
  SnapIdSet::iterator snap_id_it = m_dst_snap_ids.begin();
  // 回调重入时跳过上次提交的编号。
  if (m_prev_snap_id != CEPH_NOSNAP) {
    snap_id_it = m_dst_snap_ids.upper_bound(m_prev_snap_id);
  // 首轮增量复制保留目标基线及其以前的保护状态。
  } else if (m_dst_snap_id_start > 0) {
    snap_id_it = m_dst_snap_ids.upper_bound(m_dst_snap_id_start);
  }

  // 逐个检查目标快照，找到一个需修改的版本便暂停扫描。
  for (; snap_id_it != m_dst_snap_ids.end(); ++snap_id_it) {
    librados::snap_t dst_snap_id = *snap_id_it;

    // 在共享锁内读取当前目标保护状态，编号集合本身不含状态。
    m_dst_image_ctx->image_lock.lock_shared();

    bool dst_unprotected;
    // 明确查询是否已解除保护，不能仅凭映射是否存在判断。
    int r = m_dst_image_ctx->is_snap_unprotected(dst_snap_id, &dst_unprotected);
    // 目标状态查询失败时不能安全决定是否需要解除保护。
    if (r < 0) {
      lderr(m_cct) << "failed to retrieve destination snap unprotect status: "
           << cpp_strerror(r) << dendl;
      // 先释放目标镜像锁再回传查询错误。
      m_dst_image_ctx->image_lock.unlock_shared();
      finish(r);
      return;
    }
    // 反查配对和访问源镜像时不再占用目标锁。
    m_dst_image_ctx->image_lock.unlock_shared();

    // 已解除保护的版本无需重复提交操作。
    if (dst_unprotected) {
      // snap is already unprotected -- check next snap
      continue;
    }

    // if destination snapshot is protected and (1) it isn't in our mapping
    // table, or (2) the source snapshot isn't protected, unprotect it
    // 配对表以源编号为键，按目标编号需遍历映射值。
    auto snap_seq_it = std::find_if(
      m_snap_seqs.begin(), m_snap_seqs.end(),
      [dst_snap_id](const SnapSeqs::value_type& pair) {
        return pair.second == dst_snap_id;
      });

    // 有配对时还要检查源版本是否仍需保护。
    if (snap_seq_it != m_snap_seqs.end()) {
      // 源端保护状态在其自身的镜像共享锁下查询。
      m_src_image_ctx->image_lock.lock_shared();
      bool src_unprotected;
      // 以配对的源编号读取状态，两端编号可能不同。
      r = m_src_image_ctx->is_snap_unprotected(snap_seq_it->first,
                                               &src_unprotected);
      ldout(m_cct, 20) << "m_src_image_ctx->is_snap_unprotected("
                       << snap_seq_it->first << "): r=" << r
                       << ", src_unprotected=" << src_unprotected << dendl;
      // 源快照已消失时视为不再受保护，允许清理目标保护。
      if (r == -ENOENT) {
        src_unprotected = true;
        r = 0;
      }
      // 其余错误不能推断为已解除保护。
      if (r < 0) {
        lderr(m_cct) << "failed to retrieve source snap unprotect status: "
                     << cpp_strerror(r) << dendl;
        // 释放源共享锁后结束，避免回调重新进入镜像操作时仍持锁。
        m_src_image_ctx->image_lock.unlock_shared();
        finish(r);
        return;
      }
      // 只把状态值带到锁外参与选择。
      m_src_image_ctx->image_lock.unlock_shared();

      // 源端已解除保护则选中当前目标，否则继续检查下一个。
      if (src_unprotected) {
        // source is unprotected -- unprotect destination snap
        break;
      }
    } else {
      // source snapshot doesn't exist -- unprotect destination snap
      // 没有源配对时先解除保护，供后续删除阶段使用。
      break;
    }
  }

  // 扫描耗尽表示可以切换到删除阶段。
  if (snap_id_it == m_dst_snap_ids.end()) {
    // no destination snapshots to unprotect
    // 重置游标，让删除阶段从自己的目标基线重新扫描。
    m_prev_snap_id = CEPH_NOSNAP;
    // 重新筛选待删除项，解除保护并不意味着一定删除。
    send_snap_remove();
    return;
  }

  // 保存目标编号，回调要靠它更新保护缓存并恢复扫描。
  m_prev_snap_id = *snap_id_it;
  // 操作入口接受名称，按已选目标编号反查。
  m_snap_name = get_snapshot_name(m_dst_image_ctx, m_prev_snap_id);

  ldout(m_cct, 20) << "snap_name=" << m_snap_name << ", "
                   << "snap_id=" << m_prev_snap_id << dendl;

  int r;
  // 在调用本地快照操作前登记目标独占锁在途计数。
  auto finish_op_ctx = start_lock_op(&r);
  // 锁不再接收操作时停止，避免在失去所有权后修改保护。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 先把解除保护结果交给状态机，再注销这一操作的计数。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_snap_unprotect(r);
      finish_op_ctx->complete(0);
    });
  // 按本地操作入口要求持有目标所有权共享锁。
  std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
  // 使用用户命名空间和目标名称执行解除保护。
  m_dst_image_ctx->operations->execute_snap_unprotect(
    cls::rbd::UserSnapshotNamespace(), m_snap_name.c_str(), ctx);
}

// 解除保护成功后立即更新本地快照记录，供后续删除检查。
template <typename I>
void SnapshotCopyRequest<I>::handle_snap_unprotect(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 解除失败时不能继续删除，原错误优先于取消标志。
  if (r < 0) {
    lderr(m_cct) << "failed to unprotect snapshot '" << m_snap_name << "': "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  {
    // avoid the need to refresh to delete the newly unprotected snapshot
    // 此处实际持共享锁查找并修改缓存，不能据此推断写者独占。
    std::shared_lock image_locker{m_dst_image_ctx->image_lock};
    // 按提交前保存的目标编号重新定位记录。
    auto snap_info_it = m_dst_image_ctx->snap_info.find(m_prev_snap_id);
    // 记录仍在时才改状态，不为已消失的快照重新插入条目。
    if (snap_info_it != m_dst_image_ctx->snap_info.end()) {
      // 让后续删除检查直接看到未保护状态，无需等待镜像刷新。
      snap_info_it->second.protection_status =
        RBD_PROTECTION_STATUS_UNPROTECTED;
    }
  }

  // 已生效的解除保护不会因取消而撤销。
  if (handle_cancellation()) {
    return;
  }

  // 继续扫描严格大于当前目标编号的版本。
  send_snap_unprotect();
}

// 从目标用户快照中筛选没有源配对的版本并逐个删除。
template <typename I>
void SnapshotCopyRequest<I>::send_snap_remove() {
  // 全量清理默认从目标集合首项开始。
  SnapIdSet::iterator snap_id_it = m_dst_snap_ids.begin();
  // 续扫使用已删编号的上界，不依赖镜像索引仍保留该项。
  if (m_prev_snap_id != CEPH_NOSNAP) {
    snap_id_it = m_dst_snap_ids.upper_bound(m_prev_snap_id);
  // 首轮跳过增量基线及之前的目标历史。
  } else if (m_dst_snap_id_start > 0) {
    snap_id_it = m_dst_snap_ids.upper_bound(m_dst_snap_id_start);
  }

  // 遍历构造时保存的目标集合，每次至多发起一个删除。
  for (; snap_id_it != m_dst_snap_ids.end(); ++snap_id_it) {
    librados::snap_t dst_snap_id = *snap_id_it;

    cls::rbd::SnapshotNamespace snap_namespace;
    // 在目标镜像共享锁内按编号读取命名空间。
    m_dst_image_ctx->image_lock.lock_shared();
    int r = m_dst_image_ctx->get_snap_namespace(dst_snap_id, &snap_namespace);
    // 复制出的命名空间可在解锁后继续检查。
    m_dst_image_ctx->image_lock.unlock_shared();
    // 无法识别命名空间时终止，避免误删其他类别的快照。
    if (r < 0) {
      lderr(m_cct) << "failed to retrieve destination snap namespace: "
                   << m_snap_name << dendl;
      finish(r);
      return;
    }

    // 非用户快照不属于此处的删除范围。
    if (!std::holds_alternative<cls::rbd::UserSnapshotNamespace>(snap_namespace)) {
      continue;
    }

    // if the destination snapshot isn't in our mapping table, remove it
    // 按目标编号搜索已有配对，保留仍被引用的目标版本。
    auto snap_seq_it = std::find_if(
      m_snap_seqs.begin(), m_snap_seqs.end(),
      [dst_snap_id](const SnapSeqs::value_type& pair) {
        return pair.second == dst_snap_id;
      });

    // 首个没有源配对的用户快照就是本轮删除对象。
    if (snap_seq_it == m_snap_seqs.end()) {
      break;
    }
  }

  // 无待删目标时，切换到源端创建扫描。
  if (snap_id_it == m_dst_snap_ids.end()) {
    // no destination snapshots to delete
    // 清除目标游标，避免将其误作源编号。
    m_prev_snap_id = CEPH_NOSNAP;
    // 清理完目标后才创建缺失的用户快照。
    send_snap_create();
    return;
  }

  // 保存待删编号以便回调从其后一项续扫。
  m_prev_snap_id = *snap_id_it;
  // 在删除导致索引变化之前取出操作所需的名称。
  m_snap_name = get_snapshot_name(m_dst_image_ctx, m_prev_snap_id);

  ldout(m_cct, 20) << ""
           << "snap_name=" << m_snap_name << ", "
           << "snap_id=" << m_prev_snap_id << dendl;

  int r;
  // 为每次删除独立登记锁操作，前一次成功不能替代本轮检查。
  auto finish_op_ctx = start_lock_op(&r);
  // 登记失败时目标快照尚未删除，直接报告锁错误。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 删除结果处理完后再结束本次独占锁跟踪。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_snap_remove(r);
      finish_op_ctx->complete(0);
    });
  // 共享持有所有权锁以满足本地删除操作的前提。
  std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
  // 由目标操作层复查用户快照及保护状态并执行删除。
  m_dst_image_ctx->operations->execute_snap_remove(
    cls::rbd::UserSnapshotNamespace(), m_snap_name.c_str(), ctx);
}

// 处理一次删除结果，再决定是否继续清理。
template <typename I>
void SnapshotCopyRequest<I>::handle_snap_remove(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 删除失败时不进入创建阶段，也不重建先前已删除的版本。
  if (r < 0) {
    lderr(m_cct) << "failed to remove snapshot '" << m_snap_name << "': "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }
  // 已完成的删除不会回滚，取消只阻止后续工作。
  if (handle_cancellation()) {
    return;
  }

  // 从本次删除的编号之后继续选择目标。
  send_snap_remove();
}

// 按源版本顺序补齐用户快照，并处理不可直接创建的终点。
template <typename I>
void SnapshotCopyRequest<I>::send_snap_create() {
  // 从已按终点裁剪的源编号集合开始。
  SnapIdSet::iterator snap_id_it = m_src_snap_ids.begin();
  // 创建回调返回后跳过刚刚配对的源版本。
  if (m_prev_snap_id != CEPH_NOSNAP) {
    snap_id_it = m_src_snap_ids.upper_bound(m_prev_snap_id);
  // 增量首轮不重复创建基线快照。
  } else if (m_src_snap_id_start > 0) {
    snap_id_it = m_src_snap_ids.upper_bound(m_src_snap_id_start);
  }

  // 逐个检查源版本，已有配对的版本无需创建。
  for (; snap_id_it != m_src_snap_ids.end(); ++snap_id_it) {
    librados::snap_t src_snap_id = *snap_id_it;

    cls::rbd::SnapshotNamespace snap_namespace;
    // 在源镜像共享锁下读取快照所属命名空间。
    m_src_image_ctx->image_lock.lock_shared();
    int r = m_src_image_ctx->get_snap_namespace(src_snap_id, &snap_namespace);
    // 解锁后只使用命名空间副本和请求自己的配对表。
    m_src_image_ctx->image_lock.unlock_shared();
    // 查询失败时无法区分用户版本与特殊终点，直接终止。
    if (r < 0) {
      lderr(m_cct) << "failed to retrieve source snap namespace: "
                   << m_snap_name << dendl;
      finish(r);
      return;
    }

    // 仅缺少配对的版本需要决定如何在目标表示。
    if (m_snap_seqs.find(src_snap_id) == m_snap_seqs.end()) {
      // the source snapshot is not in our mapping table, ...
      // 选中用户快照后暂停遍历，待创建回调补入新编号。
      if (std::holds_alternative<cls::rbd::UserSnapshotNamespace>(snap_namespace)) {
        // ... create it since it's a user snapshot
        break;
      // 非用户快照只有恰为终点时才补一个目标 HEAD 配对。
      } else if (src_snap_id == m_src_snap_id_end) {
        // ... map it to destination HEAD since it's not a user snapshot that we
        // will create (e.g. MirrorSnapshotNamespace)
        // 保留这个版本的数据复制边界，不在目标新建同名快照。
        m_snap_seqs[src_snap_id] = CEPH_NOSNAP;
      }
    }
  }

  // 源端没有更多待建版本后，开始对齐保护状态。
  if (snap_id_it == m_src_snap_ids.end()) {
    // no source snapshots to create
    // 重置源游标，保护阶段还需检查之前已配对的版本。
    m_prev_snap_id = CEPH_NOSNAP;
    // 先完成全部配对，保护阶段才可按源编号定位目标。
    send_snap_protect();
    return;
  }

  // 保存源编号和名称，供异步创建后查找目标编号。
  m_prev_snap_id = *snap_id_it;
  m_snap_name = get_snapshot_name(m_src_image_ctx, m_prev_snap_id);

  // 重新持有源镜像共享锁，读取同一版本的大小和父元数据。
  m_src_image_ctx->image_lock.lock_shared();
  auto snap_info_it = m_src_image_ctx->snap_info.find(m_prev_snap_id);
  // 扫描编号存在不代表快照信息仍可用，缺失时返回不存在。
  if (snap_info_it == m_src_image_ctx->snap_info.end()) {
    // 在交付失败前释放源镜像锁。
    m_src_image_ctx->image_lock.unlock_shared();
    lderr(m_cct) << "failed to retrieve source snap info: " << m_snap_name
                 << dendl;
    finish(-ENOENT);
    return;
  }

  // 使用历史快照的字节大小，不能套用当前 HEAD 容量。
  uint64_t size = snap_info_it->second.size;
  // 复制命名空间，避免在解锁后继续使用源表迭代器。
  m_snap_namespace = snap_info_it->second.snap_namespace;
  cls::rbd::ParentImageSpec parent_spec;
  // 默认不继承父数据，展平路径保留这一设置。
  uint64_t parent_overlap = 0;
  // 仅在保留克隆关系且源版本有父镜像时设置父参数。
  if (!m_flatten && snap_info_it->second.parent.spec.pool_id != -1) {
    // 父标识采用目标端校验结果，重叠字节数采用源快照记录。
    parent_spec = m_dst_parent_spec;
    parent_overlap = snap_info_it->second.parent.overlap;
  }
  // 所需参数已复制，目标操作期间不再持源锁。
  m_src_image_ctx->image_lock.unlock_shared();

  ldout(m_cct, 20) << "snap_name=" << m_snap_name << ", "
                   << "snap_id=" << m_prev_snap_id << ", "
                   << "size=" << size << ", "
                   << "parent_info=["
                   << "pool_id=" << parent_spec.pool_id << ", "
                   << "image_id=" << parent_spec.image_id << ", "
                   << "snap_id=" << parent_spec.snap_id << ", "
                   << "overlap=" << parent_overlap << "]" << dendl;

  int r;
  // 为完整创建子请求登记外层操作，涵盖 HEAD 调整和可选映射写入。
  Context *finish_op_ctx = start_lock_op(&r);
  // 目标独占锁不接收操作时停止创建，不生成配对。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 子请求结束后先核对新编号，再归还外层锁计数。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_snap_create(r);
      finish_op_ctx->complete(0);
    });
  // 把该版名称、容量和父关系交给单快照创建状态机。
  SnapshotCreateRequest<I> *req = SnapshotCreateRequest<I>::create(
    m_dst_image_ctx, m_snap_name, m_snap_namespace, size, parent_spec,
    parent_overlap, ctx);
  // 等待子请求完成后再推进源游标。
  req->send();
}

// 将新建目标快照的本地编号加入私有配对表。
template <typename I>
void SnapshotCopyRequest<I>::handle_snap_create(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 子步骤失败时不发布配对，此时目标可能已经建好快照。
  if (r < 0) {
    lderr(m_cct) << "failed to create snapshot '" << m_snap_name << "': "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }
  // 取消检查在记录配对之前，不能据取消结果断言目标未改变。
  if (handle_cancellation()) {
    return;
  }

  // 创建回调必须仍关联刚才选中的源快照。
  ceph_assert(m_prev_snap_id != CEPH_NOSNAP);

  // 按用户命名空间和名称反查目标自行分配的编号。
  auto snap_it = m_dst_image_ctx->snap_ids.find(
      {cls::rbd::UserSnapshotNamespace(), m_snap_name});
  // 此路径要求成功后名称索引已经可见，否则触发断言。
  ceph_assert(snap_it != m_dst_image_ctx->snap_ids.end());
  librados::snap_t dst_snap_id = snap_it->second;

  ldout(m_cct, 20) << "mapping source snap id " << m_prev_snap_id << " to "
                   << dst_snap_id << dendl;
  // 先只写请求副本，整个快照阶段成功后再交给调用方。
  m_snap_seqs[m_prev_snap_id] = dst_snap_id;

  // 从刚建版本之后继续补齐缺失快照。
  send_snap_create();
}

// 以源端已保护版本为准，查找仍需在目标执行保护的快照。
template <typename I>
void SnapshotCopyRequest<I>::send_snap_protect() {
  // 重新从源集合选择候选，与创建阶段的游标相互独立。
  SnapIdSet::iterator snap_id_it = m_src_snap_ids.begin();
  // 续扫时跳过上一次处理的源编号。
  if (m_prev_snap_id != CEPH_NOSNAP) {
    snap_id_it = m_src_snap_ids.upper_bound(m_prev_snap_id);
  // 增量基线及更早的保护状态不在本轮调整范围。
  } else if (m_src_snap_id_start > 0) {
    snap_id_it = m_src_snap_ids.upper_bound(m_src_snap_id_start);
  }

  // 每轮最多选出一个需要保护的目标，其他版本在回调后继续检查。
  for (; snap_id_it != m_src_snap_ids.end(); ++snap_id_it) {
    librados::snap_t src_snap_id = *snap_id_it;

    // 先在源共享锁下检查当前版本是否明确受保护。
    m_src_image_ctx->image_lock.lock_shared();

    bool src_protected;
    // 使用源编号查保护状态，不把未解除保护简单等同于已保护。
    int r = m_src_image_ctx->is_snap_protected(src_snap_id, &src_protected);
    // 源状态不可用时停止同步，不能猜测目标应处的状态。
    if (r < 0) {
      lderr(m_cct) << "failed to retrieve source snap protect status: "
                   << cpp_strerror(r) << dendl;
      // 释放源镜像锁后再通知调用方失败。
      m_src_image_ctx->image_lock.unlock_shared();
      finish(r);
      return;
    }
    // 后面检查目标时不与源镜像锁嵌套。
    m_src_image_ctx->image_lock.unlock_shared();

    // 源版本未保护时无需追加保护操作。
    if (!src_protected) {
      // snap is not protected -- check next snap
      continue;
    }

    // if destination snapshot is not protected, protect it
    // 已保护的源版本应在前一阶段获得配对。
    auto snap_seq_it = m_snap_seqs.find(src_snap_id);
    ceph_assert(snap_seq_it != m_snap_seqs.end());
    // 配到 HEAD 时没有目标快照状态可查，跳出扫描后仍走下方名称路径。
    if (snap_seq_it->second == CEPH_NOSNAP) {
      // implies src end snapshot is mapped to a non-copyable snapshot
      // 只有复制终点允许使用这种特殊配对。
      ceph_assert(src_snap_id == m_src_snap_id_end);
      break;
    }

    // 在目标共享锁内核对已配对版本的实际保护状态。
    m_dst_image_ctx->image_lock.lock_shared();
    bool dst_protected;
    // 目标查询必须使用配对值，不能直接使用源编号。
    r = m_dst_image_ctx->is_snap_protected(snap_seq_it->second, &dst_protected);
    // 目标版本无法查询时不继续按名称发起保护。
    if (r < 0) {
      lderr(m_cct) << "failed to retrieve destination snap protect status: "
                   << cpp_strerror(r) << dendl;
      // 解锁后交付目标状态错误。
      m_dst_image_ctx->image_lock.unlock_shared();
      finish(r);
      return;
    }
    // 已复制出的保护状态足以决定是否继续扫描。
    m_dst_image_ctx->image_lock.unlock_shared();

    // 找到尚未保护的目标即停止扫描，已保护的版本直接略过。
    if (!dst_protected) {
      break;
    }
  }

  // 只有迭代器耗尽才切换到最终 HEAD 调整。
  if (snap_id_it == m_src_snap_ids.end()) {
    // no destination snapshots to protect
    // 清除版本游标，后续不再遍历保护状态。
    m_prev_snap_id = CEPH_NOSNAP;
    // 检查复制终点是否需要反映在目标 HEAD。
    send_set_head();
    return;
  }

  // 记录源编号，回调将从它之后恢复。
  m_prev_snap_id = *snap_id_it;
  // 本地保护操作按用户快照名称定位，名称来自源版本。
  m_snap_name = get_snapshot_name(m_src_image_ctx, m_prev_snap_id);

  ldout(m_cct, 20) << "snap_name=" << m_snap_name << ", "
                   << "snap_id=" << m_prev_snap_id << dendl;

  int r;
  // 提交每个保护请求前重新申请独占锁跟踪。
  auto finish_op_ctx = start_lock_op(&r);
  // 登记失败就结束，保留此前已设置的保护状态。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 把实际保护结果传入状态机，再完成独立的锁跟踪回调。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_snap_protect(r);
      finish_op_ctx->complete(0);
    });
  // 保持所有权共享锁直至本地保护调用返回。
  std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
  // 按源名称请求目标操作层保护对应用户快照。
  m_dst_image_ctx->operations->execute_snap_protect(
    cls::rbd::UserSnapshotNamespace(), m_snap_name.c_str(), ctx);
}

// 当前保护完成后检查是否还需继续扫描。
template <typename I>
void SnapshotCopyRequest<I>::handle_snap_protect(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 保护失败时停止，不能把部分配对当成完整结果交付。
  if (r < 0) {
    lderr(m_cct) << "failed to protect snapshot '" << m_snap_name << "': "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }
  // 操作成功后才处理并发取消，已生效的保护仍然保留。
  if (handle_cancellation()) {
    return;
  }

  // 从下一个源编号继续查找未对齐的保护状态。
  send_snap_protect();
}

// 根据复制终点决定是否需要单独设置目标 HEAD。
template <typename I>
void SnapshotCopyRequest<I>::send_set_head() {
  // 查找实际源终点是否被显式映射到目标 HEAD。
  auto snap_seq_it = m_snap_seqs.find(m_src_snap_id_end);
  // 源终点非 HEAD 且未配到目标 HEAD 时直接结束快照阶段。
  if (m_src_snap_id_end != CEPH_NOSNAP &&
      (snap_seq_it == m_snap_seqs.end() ||
       snap_seq_it->second != CEPH_NOSNAP)) {
    // not copying to src nor dst HEAD revision
    // 此分支也跳过下面的 HEAD 对象映射调整。
    finish(0);
    return;
  }

  ldout(m_cct, 20) << dendl;

  uint64_t size;
  cls::rbd::ParentImageSpec parent_spec;
  // 展平时保持空父规格和零重叠。
  uint64_t parent_overlap = 0;
  {
    // 在源镜像共享锁内读取终点快照或当前 HEAD 的大小和继承信息。
    std::shared_lock src_locker{m_src_image_ctx->image_lock};
    // 用源终点查找历史版本记录。
    auto snap_info_it = m_src_image_ctx->snap_info.find(m_src_snap_id_end);
    // 找到快照记录时，目标 HEAD 应呈现该历史版本的属性。
    if (snap_info_it != m_src_image_ctx->snap_info.end()) {
      auto& snap_info = snap_info_it->second;
      size = snap_info.size;
      // 保留父关系时组合目标父规格和该源版本的重叠长度。
      if (!m_flatten && snap_info.parent.spec.pool_id != -1) {
        parent_spec = m_dst_parent_spec;
        parent_overlap = snap_info.parent.overlap;
      }
    } else {
      // 未找到快照记录时改用源 HEAD 的字节容量。
      size = m_src_image_ctx->size;
      // 不展平时沿用目标当前父标识，并取源 HEAD 的重叠范围。
      if (!m_flatten) {
        parent_spec = m_dst_image_ctx->parent_md.spec;
        parent_overlap = m_src_image_ctx->parent_md.overlap;
      }
    }
  }

  // HEAD 设置完成后再评估目标对象映射容量。
  auto ctx = create_context_callback<
    SnapshotCopyRequest<I>, &SnapshotCopyRequest<I>::handle_set_head>(this);
  // 将选定的终点属性交给分步修改头对象的请求。
  auto req = SetHeadRequest<I>::create(m_dst_image_ctx, size, parent_spec,
                                       parent_overlap, ctx);
  // 不持源镜像锁等待目标侧变更。
  req->send();
}

// 确认最终 HEAD 已就绪，再决定是否调整映射。
template <typename I>
void SnapshotCopyRequest<I>::handle_set_head(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 头更新失败时停止，已完成的快照操作不会在此回滚。
  if (r < 0) {
    lderr(m_cct) << "failed to set head: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 在发出映射调整之前给取消请求一次生效机会。
  if (handle_cancellation()) {
    return;
  }

  // 以调整后的目标大小检查对象映射条目数。
  send_resize_object_map();
}

// 只在目标已有映射且条目数不匹配时提交调整。
template <typename I>
void SnapshotCopyRequest<I>::send_resize_object_map() {
  // 默认没有调整需求，锁登记被拒绝时改为对应错误码。
  int r = 0;

  // 未启用对象映射时无需访问映射实例。
  if (m_dst_image_ctx->test_features(RBD_FEATURE_OBJECT_MAP)) {
    // 先持所有权共享锁，再持镜像共享锁稳定映射指针和容量。
    std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
    std::shared_lock image_locker{m_dst_image_ctx->image_lock};

    // 比较目标布局所需对象数和已有条目数，空指针直接跳过。
    if (m_dst_image_ctx->object_map != nullptr &&
        Striper::get_num_objects(m_dst_image_ctx->layout,
                                 m_dst_image_ctx->size) !=
          m_dst_image_ctx->object_map->size()) {

      ldout(m_cct, 20) << dendl;

      // 复用已持有的所有权锁登记，避免再次加锁。
      auto finish_op_ctx = start_lock_op(m_dst_image_ctx->owner_lock, &r);
      // 只有登记成功才发异步调整，否则在退出锁作用域后返回错误。
      if (finish_op_ctx != nullptr) {
        // 先交付调整结果，再注销锁操作，闭包不依赖请求继续存活。
        auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
            handle_resize_object_map(r);
            finish_op_ctx->complete(0);
          });

        // 接口接收镜像字节大小，新增映射条目默认标为不存在。
        m_dst_image_ctx->object_map->aio_resize(m_dst_image_ctx->size,
                                                OBJECT_NONEXISTENT, ctx);
        // 由异步回调接管收尾，离开作用域释放两把共享锁。
        return;
      }

      lderr(m_cct) << "lost exclusive lock" << dendl;
    }
  }

  // 无需调整时返回成功，登记失败时保留独占锁报告的错误。
  finish(r);
}

// 以最终 HEAD 对象映射的调整结果结束快照阶段。
template <typename I>
void SnapshotCopyRequest<I>::handle_resize_object_map(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 调整失败时不发布配对，先前的 HEAD 修改仍然保留。
  if (r < 0) {
    lderr(m_cct) << "failed to resize object map: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 映射调整成功，允许发布完整配对。
  finish(0);
}

// 在操作间隙消费取消标志，返回值指示调用者是否必须停止。
template <typename I>
bool SnapshotCopyRequest<I>::handle_cancellation() {
  {
    // 用与取消入口相同的互斥锁读取标志。
    std::lock_guard locker{m_lock};
    // 未收到取消时让当前回调继续推进。
    if (!m_canceled) {
      return false;
    }
  }
  ldout(m_cct, 10) << "snapshot copy canceled" << dendl;
  // 锁外报告取消，完成回调可能释放最后的外部引用。
  finish(-ECANCELED);
  // 返回真后调用者不得再访问请求成员。
  return true;
}

// 将入口校验失败转成异步完成通知。
template <typename I>
void SnapshotCopyRequest<I>::error(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 捕获原始校验错误，忽略队列执行回调时传入的状态。
  m_work_queue->queue(new LambdaContext([this, r](int r1) { finish(r); }));
}

// 验证单幅镜像的 HEAD 和全部历史快照至多引用一种有效父规格。
template <typename I>
int SnapshotCopyRequest<I>::validate_parent(I *image_ctx,
                                            cls::rbd::ParentImageSpec *spec) {
  // 按所有权锁、镜像锁的顺序共享加锁，核对同一镜像的父记录。
  std::shared_lock owner_locker{image_ctx->owner_lock};
  std::shared_lock image_locker{image_ctx->image_lock};

  // ensure source image's parent specs are still consistent
  // 优先用当前 HEAD 的父规格作为比较基准。
  *spec = image_ctx->parent_md.spec;
  // 遍历完整快照信息表，校验范围不限于本次复制区间。
  for (auto &snap_info_pair : image_ctx->snap_info) {
    auto &parent_spec = snap_info_pair.second.parent.spec;
    // 池编号为负一表示该版本没有父镜像，不参与一致性比较。
    if (parent_spec.pool_id == -1) {
      continue;
    // HEAD 无父时采用首次遇到的有效历史父规格。
    } else if (spec->pool_id == -1) {
      *spec = parent_spec;
      continue;
    }

    // 后续有效父规格必须一致，重叠长度允许随版本变化。
    if (*spec != parent_spec) {
      // 多种父规格无法用一个目标父标识表达，两把锁随返回释放。
      return -EINVAL;
    }
  }
  // 全部无父也通过校验，输出保持空规格。
  return 0;
}

// 为未持锁的快照操作取得目标所有权共享锁并登记。
template <typename I>
Context *SnapshotCopyRequest<I>::start_lock_op(int* r) {
  // 在独占锁指针检查和操作登记之间阻止所有权入口被替换。
  std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
  // 转交已持锁重载，返回时释放本地共享锁。
  return start_lock_op(m_dst_image_ctx->owner_lock, r);
}

// 在已有所有权锁保护下加入独占锁操作跟踪。
template <typename I>
Context *SnapshotCopyRequest<I>::start_lock_op(ceph::shared_mutex &owner_lock, int* r) {
  // 校验调用侧确实持有目标镜像的所有权锁。
  ceph_assert(ceph_mutex_is_locked(m_dst_image_ctx->owner_lock));
  // 无独占锁实例时用空回调维持统一的完成约定。
  if (m_dst_image_ctx->exclusive_lock == nullptr) {
    return new LambdaContext([](int r) {});
  }
  // 锁释放期间可能拒绝新操作，空指针配合输出错误码返回。
  return m_dst_image_ctx->exclusive_lock->start_op(r);
}

// 发布成功结果并归还请求自身引用。
template <typename I>
void SnapshotCopyRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 失败或取消保留调用者原表，已发生的目标修改不随之撤销。
  if (r == 0) {
    // 在通知上层之前复制配对，允许回调立即据此调度数据复制。
    *m_snap_seqs_result = m_snap_seqs;
  }

  // 上层可在回调中清除取消入口并释放它持有的引用。
  m_on_finish->complete(r);
  // 最后释放初始引用，之后不再访问任何成员。
  put();
}

} // namespace deep_copy
} // namespace librbd

template class librbd::deep_copy::SnapshotCopyRequest<librbd::ImageCtx>;
