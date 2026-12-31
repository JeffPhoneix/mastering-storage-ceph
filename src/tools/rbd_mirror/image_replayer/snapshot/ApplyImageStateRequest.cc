// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ApplyImageStateRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/image/GetMetadataRequest.h"
#include "tools/rbd_mirror/image_replayer/snapshot/Utils.h"
#include <boost/algorithm/string/predicate.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::snapshot::" \
                           << "ApplyImageStateRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 为本次应用保存目标状态，并固定比较特性和快照所需的本地基线。
template <typename I>
ApplyImageStateRequest<I>::ApplyImageStateRequest(
    const std::string& local_mirror_uuid,
    const std::string& remote_mirror_uuid,
    I* local_image_ctx,
    I* remote_image_ctx,
    librbd::mirror::snapshot::ImageState image_state,
    Context* on_finish)
  : m_local_mirror_uuid(local_mirror_uuid),
    m_remote_mirror_uuid(remote_mirror_uuid),
    m_local_image_ctx(local_image_ctx),
    m_remote_image_ctx(remote_image_ctx),
    m_image_state(image_state),
    m_on_finish(on_finish) {
  dout(15) << "image_state=" << m_image_state << dendl;

  // 共享锁覆盖特性读取和快照表遍历，防止刷新在两者之间替换本地状态。
  std::shared_lock image_locker{m_local_image_ctx->image_lock};
  // 隐式启用位不由本请求显式开关，两端比较前都要屏蔽。
  m_features = m_local_image_ctx->features & ~RBD_FEATURES_IMPLICIT_ENABLE;
  // 趁本地表仍受保护，结合远端记录计算跨站点编号映射。
  compute_local_to_remote_snap_ids();
}

// 从映像名称开始，后续步骤由前一步的完成回调推进。
template <typename I>
void ApplyImageStateRequest<I>::send() {
  // 名称相同时也要继续检查其余属性。
  rename_image();
}

// 比较本地当前名称与目标快照中保存的名称。
template <typename I>
void ApplyImageStateRequest<I>::rename_image() {
  // 先取所有权读锁以便提交操作，再取映像读锁检查名称。
  std::shared_lock owner_locker{m_local_image_ctx->owner_lock};
  std::shared_lock image_locker{m_local_image_ctx->image_lock};
  // 名称一致时无需发起改名请求。
  if (m_local_image_ctx->name == m_image_state.name) {
    // 下一阶段可能重新取得所有权锁，先逆序释放两把锁。
    image_locker.unlock();
    owner_locker.unlock();

    // 直接比较特性，不等待不存在的改名回调。
    update_features();
    return;
  }
  // 提交改名前放开映像锁，只保留操作入口要求的所有权锁。
  image_locker.unlock();

  dout(15) << "local_image_name=" << m_local_image_ctx->name << ", "
           << "remote_image_name=" << m_image_state.name << dendl;

  auto ctx = create_context_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_rename_image>(this);
  // 按目标快照中的名称改名，若本地禁用操作，入口可直接回调 -EROFS。
  m_local_image_ctx->operations->execute_rename(m_image_state.name, ctx);
}

// 将改名结果作为后续特性更新的前提。
template <typename I>
void ApplyImageStateRequest<I>::handle_rename_image(int r) {
  dout(15) << "r=" << r << dendl;

  // 失败时把原错误交还回放器，不再尝试应用其他差异。
  if (r < 0) {
    derr << "failed to rename image to '" << m_image_state.name << "': "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 名称已对齐，开始按方向调整特性。
  update_features();
}

// 一次操作只有一个开关方向，先禁用多余位再启用缺失位。
template <typename I>
void ApplyImageStateRequest<I>::update_features() {
  uint64_t feature_updates = 0UL;
  bool enabled = false;

  // 与构造时的本地位图采用相同的隐式位掩码。
  auto image_state_features =
    m_image_state.features & ~RBD_FEATURES_IMPLICIT_ENABLE;
  // 本地独有的位组成禁用批次，默认方向为关闭。
  feature_updates = (m_features & ~image_state_features);
  // 没有待关闭位时才计算目标独有的位。
  if (feature_updates == 0UL) {
    feature_updates = (image_state_features & ~m_features);
    // 非空的第二批才使用启用方向。
    enabled = (feature_updates != 0UL);
  }

  // 两个方向都没有差异后才读取本地元数据。
  if (feature_updates == 0UL) {
    get_image_meta();
    return;
  }

  dout(15) << "image_features=" << m_features << ", "
           << "state_features=" << image_state_features << ", "
           << "feature_updates=" << feature_updates << ", "
           << "enabled=" << enabled << dendl;

  // 先更新请求私有的预期位图，只有操作成功才用它推算下一批。
  if (enabled) {
    m_features |= feature_updates;
  } else {
    // 禁用时只清除本批差异，保留共有特性。
    m_features &= ~feature_updates;
  }

  // 持有所有权读锁进入特性操作，避免在提交时切换所有权状态。
  std::shared_lock owner_lock{m_local_image_ctx->owner_lock};
  auto ctx = create_context_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_update_features>(this);
  // 整批特性共用一个开关方向，末参零表示没有传入已有的日志操作编号。
  m_local_image_ctx->operations->execute_update_features(
    feature_updates, enabled, ctx, 0U);
}

// 每批完成后决定私有位图能否用作下一轮基线。
template <typename I>
void ApplyImageStateRequest<I>::handle_update_features(int r) {
  dout(15) << "r=" << r << dendl;

  // 变更失败时直接结束，不能继续使用预先推算的特性。
  if (r < 0) {
    derr << "failed to update image features: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 重新比较可发现先前因禁用优先而推迟的启用位。
  update_features();
}

// 从本地映像头读出可与快照状态比较的元数据。
template <typename I>
void ApplyImageStateRequest<I>::get_image_meta() {
  dout(15) << dendl;

  auto ctx = create_context_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_get_image_meta>(this);
  // 从头分页读取，不限总条数，过滤 .rbd 前缀的内部键以免将其列入待删集合。
  auto req = librbd::image::GetMetadataRequest<I>::create(
    m_local_image_ctx->md_ctx, m_local_image_ctx->header_oid, true, "", "", 0U,
    &m_metadata, ctx);
  // 等待读取回调后再生成差异，避免在读取途中删键。
  req->send();
}

// 下层将 -ENOENT 和 -EOPNOTSUPP 转为成功，此时按已收集的键值比较。
template <typename I>
void ApplyImageStateRequest<I>::handle_get_image_meta(int r) {
  dout(15) << "r=" << r << dendl;

  // 读取失败时保留现有元数据并向上返回错误。
  if (r < 0) {
    derr << "failed to fetch local image metadata: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 用刚读出的本地表和目标表做双向比较。
  update_image_meta();
}

// 将本地独有的键与目标新增或变化的键分开收集。
template <typename I>
void ApplyImageStateRequest<I>::update_image_meta() {
  std::set<std::string> keys_to_remove;
  // 遍历本地键，目标中消失的键必须显式删除。
  for (const auto& [key, value] : m_metadata) {
    // 只有键缺失才删除，空值仍是有效的目标值。
    if (m_image_state.metadata.count(key) == 0) {
      dout(15) << "removing image-meta key '" << key << "'" << dendl;
      keys_to_remove.insert(key);
    }
  }

  std::map<std::string, bufferlist> metadata_to_update;
  // 再从目标表出发检查本地是否需要写入。
  for (const auto& [key, value] : m_image_state.metadata) {
    auto it = m_metadata.find(key);
    // 已有键按缓冲区内容比较，忽略底层分片方式。
    if (it == m_metadata.end() || !it->second.contents_equal(value)) {
      dout(15) << "updating image-meta key '" << key << "'" << dendl;
      metadata_to_update.insert({key, value});
    }
  }

  // 没有差异时省去头对象写入，直接使用初始游标扫描用户快照。
  if (keys_to_remove.empty() && metadata_to_update.empty()) {
    unprotect_snapshot();
    return;
  }

  dout(15) << dendl;

  librados::ObjectWriteOperation op;
  // 将每个删除动作追加到同一次头对象操作。
  for (const auto& key : keys_to_remove) {
    librbd::cls_client::metadata_remove(&op, key);
  }
  // 有新值时将它们批量追加到删除动作之后。
  if (!metadata_to_update.empty()) {
    librbd::cls_client::metadata_set(&op, metadata_to_update);
  }

  auto aio_comp = create_rados_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_update_image_meta>(this);
  // 只向本地映像头提交一次，写入结果由异步回调接收。
  int r = m_local_image_ctx->md_ctx.aio_operate(m_local_image_ctx->header_oid, aio_comp,
                                          &op);
  // 断言只检查提交结果，释放调用方引用不会替代完成通知。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 元数据写入确认后才开始变更快照保护关系。
template <typename I>
void ApplyImageStateRequest<I>::handle_update_image_meta(int r) {
  dout(15) << "r=" << r << dendl;

  // 写失败不继续清理快照，之前完成的改名和特性更新仍保留。
  if (r < 0) {
    derr << "failed to update image metadata: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 后续只比较快照状态，可释放本地键值缓存。
  m_metadata.clear();

  // 以从头扫描的哨兵开始解保护，先满足快照删除的条件。
  m_prev_snap_id = CEPH_NOSNAP;
  unprotect_snapshot();
}

// 逐个选出需要解除保护的本地用户快照。
template <typename I>
void ApplyImageStateRequest<I>::unprotect_snapshot() {
  // 共享锁保证筛选期间快照迭代器和名称有效。
  std::shared_lock image_locker{m_local_image_ctx->image_lock};

  auto snap_it = m_local_image_ctx->snap_info.begin();
  // 续扫时从上次编号之后开始，避免重复操作同一快照。
  if (m_prev_snap_id != CEPH_NOSNAP) {
    snap_it = m_local_image_ctx->snap_info.upper_bound(m_prev_snap_id);
  }

  // 按编号递增寻找首个候选，选中后暂停扫描并等待回调。
  for (; snap_it != m_local_image_ctx->snap_info.end(); ++snap_it) {
    auto snap_id = snap_it->first;
    const auto& snap_info = snap_it->second;

    auto user_ns = std::get_if<cls::rbd::UserSnapshotNamespace>(
      &snap_info.snap_namespace);
    // 跳过镜像等内部快照，保留复制所依赖的同步点。
    if (user_ns == nullptr) {
      dout(20) << "snapshot " << snap_id << " is not a user snapshot" << dendl;
      continue;
    }

    // 已无保护的快照可直接留给下一阶段判断是否删除。
    if (snap_info.protection_status == RBD_PROTECTION_STATUS_UNPROTECTED) {
      dout(20) << "snapshot " << snap_id << " is already unprotected" << dendl;
      continue;
    }

    auto snap_id_map_it = m_local_to_remote_snap_ids.find(snap_id);
    // 本地编号不在构造时的索引中，也按待解除保护处理。
    if (snap_id_map_it == m_local_to_remote_snap_ids.end()) {
      dout(15) << "snapshot " << snap_id << " does not exist in remote image"
               << dendl;
      break;
    }

    auto remote_snap_id = snap_id_map_it->second;
    auto snap_state_it = m_image_state.snapshots.find(remote_snap_id);
    // 映射值未命中目标状态时要先解保护，后续才能删除。
    if (snap_state_it == m_image_state.snapshots.end()) {
      dout(15) << "snapshot " << snap_id << " does not exist in remote image "
               << "state" << dendl;
      break;
    }

    const auto& snap_state = snap_state_it->second;
    // 目标仍保留此快照但已取消保护，也需跟随变更。
    if (snap_state.protection_status == RBD_PROTECTION_STATUS_UNPROTECTED) {
      dout(15) << "snapshot " << snap_id << " is unprotected in remote image"
               << dendl;
      break;
    }
  }

  // 本轮没有更多候选，先释放读锁再切换阶段。
  if (snap_it == m_local_image_ctx->snap_info.end()) {
    image_locker.unlock();

    // no local snapshots to unprotect
    // 删除阶段要重查全部用户快照，不能沿用解保护游标。
    m_prev_snap_id = CEPH_NOSNAP;
    remove_snapshot();
    return;
  }

  // 在锁内复制编号和当前名称，异步回调不持有表中引用。
  m_prev_snap_id = snap_it->first;
  m_snap_name = snap_it->second.name;
  image_locker.unlock();

  dout(15) << "snap_name=" << m_snap_name << ", "
           << "snap_id=" << m_prev_snap_id << dendl;

  // 释放映像锁后再取所有权读锁，避免反转两把锁的获取顺序。
  std::shared_lock owner_locker{m_local_image_ctx->owner_lock};
  auto ctx = create_context_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_unprotect_snapshot>(this);
  // 按用户命名空间和当前名称解除保护。
  m_local_image_ctx->operations->execute_snap_unprotect(
    cls::rbd::UserSnapshotNamespace{}, m_snap_name.c_str(), ctx);
}

// 等本次解保护返回后再扫描下一项。
template <typename I>
void ApplyImageStateRequest<I>::handle_unprotect_snapshot(int r) {
  dout(15) << "r=" << r << dendl;

  // 失败时停止，避免继续尝试删除仍受保护的快照。
  if (r < 0) {
    derr << "failed to unprotect snapshot " << m_snap_name << ": "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 重新加锁并按已保存的编号续扫。
  unprotect_snapshot();
}

// 清除无法在目标快照状态中找到对应项的本地用户快照。
template <typename I>
void ApplyImageStateRequest<I>::remove_snapshot() {
  // 在映像读锁内核对当前快照表和构造时的映射。
  std::shared_lock image_locker{m_local_image_ctx->image_lock};

  auto snap_it = m_local_image_ctx->snap_info.begin();
  // 上次删除可能使迭代器失效，用编号定位后继。
  if (m_prev_snap_id != CEPH_NOSNAP) {
    snap_it = m_local_image_ctx->snap_info.upper_bound(m_prev_snap_id);
  }

  // 每轮至多挑选一个待删项，等删除回调后再继续。
  for (; snap_it != m_local_image_ctx->snap_info.end(); ++snap_it) {
    auto snap_id = snap_it->first;
    const auto& snap_info = snap_it->second;

    auto user_ns = std::get_if<cls::rbd::UserSnapshotNamespace>(
      &snap_info.snap_namespace);
    // 目标状态只描述用户快照，不能据此删除内部快照。
    if (user_ns == nullptr) {
      dout(20) << "snapshot " << snap_id << " is not a user snapshot" << dendl;
      continue;
    }

    auto snap_id_map_it = m_local_to_remote_snap_ids.find(snap_id);
    // 没有本地编号映射的用户快照列为删除对象。
    if (snap_id_map_it == m_local_to_remote_snap_ids.end()) {
      dout(15) << "snapshot " << snap_id << " does not exist in remote image"
               << dendl;
      break;
    }

    auto remote_snap_id = snap_id_map_it->second;
    auto snap_state_it = m_image_state.snapshots.find(remote_snap_id);
    // 即使存在映射，远端编号不在目标状态中也要删除。
    if (snap_state_it == m_image_state.snapshots.end()) {
      dout(15) << "snapshot " << snap_id << " does not exist in remote image "
               << "state" << dendl;
      break;
    }
  }

  // 扫描结束后放锁，准备对保留项恢复保护。
  if (snap_it == m_local_image_ctx->snap_info.end()) {
    image_locker.unlock();

    // no local snapshots to remove
    // 重置游标，让保护阶段重新检查较小的编号。
    m_prev_snap_id = CEPH_NOSNAP;
    protect_snapshot();
    return;
  }

  // 锁内保存当前名称供删除使用，编号留作下次扫描边界。
  m_prev_snap_id = snap_it->first;
  m_snap_name = snap_it->second.name;
  image_locker.unlock();

  dout(15) << "snap_name=" << m_snap_name << ", "
           << "snap_id=" << m_prev_snap_id << dendl;

  // 不跨删除持有快照表读锁，改在所有权读锁下提交。
  std::shared_lock owner_locker{m_local_image_ctx->owner_lock};
  auto ctx = create_context_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_remove_snapshot>(this);
  // 指定用户命名空间，按刚才复制的本地名称删除。
  m_local_image_ctx->operations->execute_snap_remove(
    cls::rbd::UserSnapshotNamespace{}, m_snap_name.c_str(), ctx);
}

// 删除结果决定是否继续清理其他用户快照。
template <typename I>
void ApplyImageStateRequest<I>::handle_remove_snapshot(int r) {
  dout(15) << "r=" << r << dendl;

  // 即使返回 -ENOENT 也会跳过后续保护和改名，由回放器决定是否写完成位。
  if (r < 0) {
    derr << "failed to remove snapshot " << m_snap_name << ": "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 用编号重新定位下一项，不再访问已删除的记录。
  remove_snapshot();
}

// 仅为保留下来且目标明确要求保护的用户快照加保护。
template <typename I>
void ApplyImageStateRequest<I>::protect_snapshot() {
  // 在读锁下同时核对快照类型、保护状态和当前名称。
  std::shared_lock image_locker{m_local_image_ctx->image_lock};

  auto snap_it = m_local_image_ctx->snap_info.begin();
  // 续扫跳过刚完成保护的本地编号。
  if (m_prev_snap_id != CEPH_NOSNAP) {
    snap_it = m_local_image_ctx->snap_info.upper_bound(m_prev_snap_id);
  }

  // 逐项核对映射，找到一个确定需要保护的快照就暂停。
  for (; snap_it != m_local_image_ctx->snap_info.end(); ++snap_it) {
    auto snap_id = snap_it->first;
    const auto& snap_info = snap_it->second;

    auto user_ns = std::get_if<cls::rbd::UserSnapshotNamespace>(
      &snap_info.snap_namespace);
    // 镜像快照不参与用户保护策略。
    if (user_ns == nullptr) {
      dout(20) << "snapshot " << snap_id << " is not a user snapshot" << dendl;
      continue;
    }

    // 已受保护的记录无需再次提交。
    if (snap_info.protection_status == RBD_PROTECTION_STATUS_PROTECTED) {
      dout(20) << "snapshot " << snap_id << " is already protected" << dendl;
      continue;
    }

    auto snap_id_map_it = m_local_to_remote_snap_ids.find(snap_id);
    // 缺少编号对应关系时无法从目标推断保护要求。
    if (snap_id_map_it == m_local_to_remote_snap_ids.end()) {
      dout(15) << "snapshot " << snap_id << " does not exist in remote image"
               << dendl;
      continue;
    }

    auto remote_snap_id = snap_id_map_it->second;
    auto snap_state_it = m_image_state.snapshots.find(remote_snap_id);
    // 远端编号没有状态记录时也不主动添加保护。
    if (snap_state_it == m_image_state.snapshots.end()) {
      dout(15) << "snapshot " << snap_id << " does not exist in remote image "
               << "state" << dendl;
      continue;
    }

    const auto& snap_state = snap_state_it->second;
    // 仅明确的已保护状态触发本地操作。
    if (snap_state.protection_status == RBD_PROTECTION_STATUS_PROTECTED) {
      dout(15) << "snapshot " << snap_id << " is protected in remote image"
               << dendl;
      break;
    }
  }

  // 候选耗尽后放锁，转入独立的名称比较。
  if (snap_it == m_local_image_ctx->snap_info.end()) {
    image_locker.unlock();

    // no local snapshots to protect
    // 从最小编号重新检查名称，覆盖此前跳过的已保护快照。
    m_prev_snap_id = CEPH_NOSNAP;
    rename_snapshot();
    return;
  }

  // 按当前名称执行保护，不能提前使用下一阶段的目标名称。
  m_prev_snap_id = snap_it->first;
  m_snap_name = snap_it->second.name;
  image_locker.unlock();

  dout(15) << "snap_name=" << m_snap_name << ", "
           << "snap_id=" << m_prev_snap_id << dendl;

  // 改持所有权读锁提交保护，不阻塞快照表更新。
  std::shared_lock owner_locker{m_local_image_ctx->owner_lock};
  auto ctx = create_context_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_protect_snapshot>(this);
  // 将本地名称限定在用户命名空间内。
  m_local_image_ctx->operations->execute_snap_protect(
    cls::rbd::UserSnapshotNamespace{}, m_snap_name.c_str(), ctx);
}

// 保护操作逐个确认，避免多个回调共享同一游标。
template <typename I>
void ApplyImageStateRequest<I>::handle_protect_snapshot(int r) {
  dout(15) << "r=" << r << dendl;

  // 任一保护失败即停止，尚未进入改名阶段。
  if (r < 0) {
    derr << "failed to protect snapshot " << m_snap_name << ": "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 从本次编号之后查找下一项保护差异。
  protect_snapshot();
}

// 通过两端编号识别同一用户快照，名称只作为比较值。
template <typename I>
void ApplyImageStateRequest<I>::rename_snapshot() {
  // 读锁下检查当前名称，选择完毕后不再依赖表项引用。
  std::shared_lock image_locker{m_local_image_ctx->image_lock};

  auto snap_it = m_local_image_ctx->snap_info.begin();
  // 跳过已改名的编号，名称变化不影响扫描顺序。
  if (m_prev_snap_id != CEPH_NOSNAP) {
    snap_it = m_local_image_ctx->snap_info.upper_bound(m_prev_snap_id);
  }

  // 每轮寻找第一对编号匹配但名称不同的快照。
  for (; snap_it != m_local_image_ctx->snap_info.end(); ++snap_it) {
    auto snap_id = snap_it->first;
    const auto& snap_info = snap_it->second;

    auto user_ns = std::get_if<cls::rbd::UserSnapshotNamespace>(
      &snap_info.snap_namespace);
    // 内部快照名称不由目标用户快照表决定。
    if (user_ns == nullptr) {
      dout(20) << "snapshot " << snap_id << " is not a user snapshot" << dendl;
      continue;
    }

    auto snap_id_map_it = m_local_to_remote_snap_ids.find(snap_id);
    // 缺少编号映射时不按名称猜测快照身份。
    if (snap_id_map_it == m_local_to_remote_snap_ids.end()) {
      dout(15) << "snapshot " << snap_id << " does not exist in remote image"
               << dendl;
      continue;
    }

    auto remote_snap_id = snap_id_map_it->second;
    auto snap_state_it = m_image_state.snapshots.find(remote_snap_id);
    // 找不到目标记录就没有可用的新名称。
    if (snap_state_it == m_image_state.snapshots.end()) {
      dout(15) << "snapshot " << snap_id << " does not exist in remote image "
               << "state" << dendl;
      continue;
    }

    const auto& snap_state = snap_state_it->second;
    // 只有同一快照的名称发生变化才发起改名。
    if (snap_info.name != snap_state.name) {
      dout(15) << "snapshot " << snap_id << " has been renamed from '"
               << snap_info.name << "' to '" << snap_state.name << "'"
               << dendl;
      // 保存远端目标名称，源快照由本地编号指定。
      m_snap_name = snap_state.name;
      break;
    }
  }

  // 改名扫描结束后释放读锁，进入数量限制设置。
  if (snap_it == m_local_image_ctx->snap_info.end()) {
    image_locker.unlock();

    // no local snapshots to protect
    // 至此所有逐快照阶段已结束，清除扫描位置。
    m_prev_snap_id = CEPH_NOSNAP;
    set_snapshot_limit();
    return;
  }

  // 在解锁前记录源编号，它同时也是下一次续扫的边界。
  m_prev_snap_id = snap_it->first;
  image_locker.unlock();

  dout(15) << "snap_name=" << m_snap_name << ", "
           << "snap_id=" << m_prev_snap_id << dendl;

  // 在所有权读锁下提交，操作可自行访问映像快照表。
  std::shared_lock owner_locker{m_local_image_ctx->owner_lock};
  auto ctx = create_context_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_rename_snapshot>(this);
  // 按本地编号定位源，传入保存的目标名称。
  m_local_image_ctx->operations->execute_snap_rename(
    m_prev_snap_id, m_snap_name.c_str(), ctx);
}

// 这里接收的是改名结果，即使下方旧日志写的是保护失败。
template <typename I>
void ApplyImageStateRequest<I>::handle_rename_snapshot(int r) {
  dout(15) << "r=" << r << dendl;

  // 改名失败时不再设置快照上限。
  if (r < 0) {
    derr << "failed to protect snapshot " << m_snap_name << ": "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 重新检查后续编号的名称差异。
  rename_snapshot();
}

// 在用户快照调整完成后直接设置目标数量上限。
template <typename I>
void ApplyImageStateRequest<I>::set_snapshot_limit() {
  dout(15) << "snap_limit=" << m_image_state.snap_limit << dendl;

  // no need to even check the current limit -- just set it
  // 保持所有权读锁直到设置请求提交。
  std::shared_lock owner_locker{m_local_image_ctx->owner_lock};
  auto ctx = create_context_callback<
    ApplyImageStateRequest<I>,
    &ApplyImageStateRequest<I>::handle_set_snapshot_limit>(this);
  // 传入快照个数上限，最终结果由回调返回。
  m_local_image_ctx->operations->execute_snap_set_limit(
    m_image_state.snap_limit, ctx);
}

// 将最后一次属性操作的返回值原样上交。
template <typename I>
void ApplyImageStateRequest<I>::handle_set_snapshot_limit(int r) {
  dout(15) << "r=" << r << dendl;

  // 记录设置上限失败，前面完成的变更不会在此撤销。
  if (r < 0) {
    derr << "failed to update snapshot limit: " << cpp_strerror(r)
         << dendl;
  }

  // 成功和失败都通过同一个出口通知回放器。
  finish(r);
}

// 结束请求自身的生命周期，由回放器决定是否写入完成标记。
template <typename I>
void ApplyImageStateRequest<I>::finish(int r) {
  dout(15) << "r=" << r << dendl;

  // 先传递结果，回调返回后立即释放本请求。
  m_on_finish->complete(r);
  delete this;
}

// 优先使用本地非主快照的映射，必要时从远端反向查找。
template <typename I>
uint64_t ApplyImageStateRequest<I>::compute_remote_snap_id(
    uint64_t local_snap_id) {
  // 两张快照表都必须在锁保护下，避免查找途中记录被替换。
  ceph_assert(ceph_mutex_is_locked(m_local_image_ctx->image_lock));
  ceph_assert(ceph_mutex_is_locked(m_remote_image_ctx->image_lock));

  // Search our local non-primary snapshots for a mapping to the remote
  // snapshot. The non-primary mirror snapshot with the mappings will always
  // come at or after the snapshot we are searching against
  // 按远端镜像站点限定来源，避免混用不同站点的快照编号。
  auto remote_snap_id = util::compute_remote_snap_id(
    m_local_image_ctx->image_lock, m_local_image_ctx->snap_info,
    local_snap_id, m_remote_mirror_uuid);
  // 本地历史已给出有效编号时无需遍历远端。
  if (remote_snap_id != CEPH_NOSNAP) {
    return remote_snap_id;
  }

  // if we failed to find a match to a remote snapshot in our local non-primary
  // snapshots, check the remote image for non-primary snapshot mappings back
  // to our snapshot
  // 角色互换后，远端曾作为非主时保存的记录也可能指向本站。
  for (auto snap_it = m_remote_image_ctx->snap_info.begin();
       snap_it != m_remote_image_ctx->snap_info.end(); ++snap_it) {
    auto snap_id = snap_it->first;
    auto mirror_ns = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
      &snap_it->second.snap_namespace);
    // 只检查能记录主端来源的远端非主快照。
    if (mirror_ns == nullptr || !mirror_ns->is_non_primary()) {
      continue;
    }

    // 来源不是本站时，即使数字编号相同也不能匹配。
    if (mirror_ns->primary_mirror_uuid != m_local_mirror_uuid) {
      dout(20) << "remote snapshot " << snap_id << " not tied to local"
               << dendl;
      continue;
    } else if (mirror_ns->primary_snap_id == local_snap_id) {
        dout(15) << "local snapshot " << local_snap_id << " maps to "
                 << "remote snapshot " << snap_id << dendl;
        // 直接指向本地编号时，当前远端镜像快照本身就是对应项。
        return snap_id;
    }

    const auto& snap_seqs = mirror_ns->snap_seqs;
    // 远端为非主时映射方向为本地主端编号到远端副本编号。
    for (auto [local_snap_id_seq, remote_snap_id_seq] : snap_seqs) {
      // 匹配键后返回表中对应值，而非承载映射的镜像快照编号。
      if (local_snap_id_seq == local_snap_id) {
        dout(15) << "local snapshot " << local_snap_id << " maps to "
                 << "remote snapshot " << remote_snap_id_seq << dendl;
        return remote_snap_id_seq;
      }
    }
  }

  // 两侧历史都无法定位时保留未匹配哨兵。
  return CEPH_NOSNAP;
}

// 在应用变更前一次性建立本地编号索引。
template <typename I>
void ApplyImageStateRequest<I>::compute_local_to_remote_snap_ids() {
  // 调用方已持本地锁，再获取远端读锁以稳定反向查找所需的表。
  ceph_assert(ceph_mutex_is_locked(m_local_image_ctx->image_lock));
  std::shared_lock remote_image_locker{m_remote_image_ctx->image_lock};

  // 遍历全部本地快照，查找失败也保留键并写入哨兵。
  for (const auto& [snap_id, snap_info] : m_local_image_ctx->snap_info) {
    m_local_to_remote_snap_ids[snap_id] = compute_remote_snap_id(snap_id);
  }

  dout(15) << "local_to_remote_snap_ids=" << m_local_to_remote_snap_ids
           << dendl;
}

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::snapshot::ApplyImageStateRequest<librbd::ImageCtx>;
