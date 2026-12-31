// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/SnapshotRemoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/object_map/InvalidateRequest.h"
#include "cls/lock/cls_lock_client.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::SnapshotRemoveRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace object_map {

// 删除快照映射前，先处理后继版本对该快照差异信息的依赖。
void SnapshotRemoveRequest::send() {
  // 调用方先持有所有权锁再写锁镜像，选取后继期间快照表和标志不会被替换。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(ceph_mutex_is_wlocked(m_image_ctx.image_lock));

  // 只有快速差异比较依赖相邻版本之间的干净标记。
  if ((m_image_ctx.features & RBD_FEATURE_FAST_DIFF) != 0) {
    // 保存待删快照的有效性，异步读到位图后仍须按此标志判断能否使用。
    int r = m_image_ctx.get_flags(m_snap_id, &m_flags);
    // 上层此时尚未移除快照记录，取不到标志违反入口前提。
    ceph_assert(r == 0);

    // 在释放镜像锁前确定要修正的版本。
    compute_next_snap_id();
    // 先读取旧基准，供后继映射逐对象合并变化。
    load_map();
  } else {
    // 未启用快速差异比较时可直接删除独立的快照映射对象。
    remove_map();
  }
}

// 异步加载待删快照的两位对象状态表。
void SnapshotRemoveRequest::load_map() {
  CephContext *cct = m_image_ctx.cct;
  // 用镜像标识和快照号定位源映射，后继对象留到合并阶段再选。
  std::string snap_oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  ldout(cct, 5) << "snap_oid=" << snap_oid << dendl;

  librados::ObjectReadOperation op;
  // 让对象类读取映射，返回内容由完成回调解码。
  cls_client::object_map_load_start(&op);

  // 把读结果交给当前请求，回调决定是否还能合并。
  auto rados_completion = librbd::util::create_rados_callback<
    SnapshotRemoveRequest, &SnapshotRemoveRequest::handle_load_map>(this);
  // 通过元数据池提交读操作，响应缓冲区随请求保留到回调。
  int r = m_image_ctx.md_ctx.aio_operate(snap_oid, rados_completion, &op,
                                         &m_out_bl);
  // 这里只检查提交是否成功，读取错误由回调接收。
  ceph_assert(r == 0);
  // 交回提交方的完成对象引用，异步操作仍持有自己的引用。
  rados_completion->release();
}

// 区分源映射已删除、无法使用和可供合并三种结果。
void SnapshotRemoveRequest::handle_load_map(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 只有读取成功才解析响应，避免用空缓冲区掩盖原始读错。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    // 解码失败返回负值，与读取失败共用后继失效路径。
    r = cls_client::object_map_load_finish(&it, &m_snap_object_map);
  }
  // 源对象已不存在时按重复删除处理，直接结束整个映射请求。
  if (r == -ENOENT) {
    // implies we have already deleted this snapshot and handled the
    // necessary fast-diff cleanup
    complete(0);
    return;
  // 其他错误使旧基准不可信，不能继续沿用后继的干净标记。
  } else if (r < 0) {
    std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
    lderr(cct) << "failed to load object map " << oid << ": "
               << cpp_strerror(r) << dendl;

    // 读回调已脱离入口锁作用域，按所有权锁、镜像写锁的顺序重新保护标志更新。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    std::unique_lock image_locker{m_image_ctx.image_lock};
    // 交给失效回调决定能否继续删除源对象。
    invalidate_next_map();
    return;
  }

  // 源位图解码成功后再检查其有效性标志。
  remove_snapshot();
}

// 将待删快照相对前一版本的变化传递给紧邻的后继。
void SnapshotRemoveRequest::remove_snapshot() {
  // 映射即使可读也可能已标为无效，此时不能用它推断哪些对象未变。
  if ((m_flags & RBD_FLAG_OBJECT_MAP_INVALID) != 0) {
    // snapshot object map exists on disk but is invalid. cannot clean fast-diff
    // on next snapshot if current snapshot was invalid.
    // 在持有所有权读锁时独占镜像元数据，允许子请求修改后继标志。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    std::unique_lock image_locker{m_image_ctx.image_lock};
    // 跳过位图合并，改为让后继放弃映射优化。
    invalidate_next_map();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  // 本次写入目标是后继快照或当前可写版本，源对象暂时保留。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_next_snap_id));
  ldout(cct, 5) << "oid=" << oid << dendl;

  librados::ObjectWriteOperation op;
  // 仅可写版本需要在同一次对象操作中校验映射对象的排他锁。
  if (m_next_snap_id == CEPH_NOSNAP) {
    rados::cls::lock::assert_locked(&op, RBD_LOCK_NAME, ClsLockType::EXCLUSIVE, "", "");
  }
  // 对象类将源中已变或超出源范围的后继干净项改为普通存在项。
  cls_client::object_map_snap_remove(&op, m_snap_object_map);

  // 等待后继更新结果，再决定同步内存还是标记失效。
  auto rados_completion = librbd::util::create_rados_callback<
    SnapshotRemoveRequest,
    &SnapshotRemoveRequest::handle_remove_snapshot>(this);
  // 向后继映射提交合并，目标为可写头时由同一操作先校验锁。
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op);
  ceph_assert(r == 0);
  // 释放本地完成句柄，合并结果仍由异步回调接收。
  rados_completion->release();
}

// 后继处理结束后选择失效补救或继续清理源映射。
void SnapshotRemoveRequest::handle_remove_snapshot(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;
  // 后继缺失也允许继续清理，只有其他负值才触发失效请求。
  if (r < 0 && r != -ENOENT) {
    std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id,
                                                 m_next_snap_id));
    lderr(cct) << "failed to remove object map snapshot " << oid << ": "
               << cpp_strerror(r) << dendl;

    // 重新按序取锁，避免并发切换镜像状态时改错失效标志。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    std::unique_lock image_locker{m_image_ctx.image_lock};
    // 等待失效结果，不能在这里提前删除源映射。
    invalidate_next_map();
    return;
  }

  // 读锁固定当前打开的版本，位图内容另由映射锁保护。
  std::shared_lock image_locker{m_image_ctx.image_lock};
  // 即使后继返回对象不存在，也会按当前版本条件检查内存副本。
  update_object_map();
  // 内存修正结束后才发起源对象删除。
  remove_map();
}

// 让后继版本停止依赖无法正确合并的对象映射。
void SnapshotRemoveRequest::invalidate_next_map() {
  // 子请求要检查镜像所有权相关状态并写入内存标志。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(ceph_mutex_is_wlocked(m_image_ctx.image_lock));

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 将失效结果接回删除流程，保留源对象直到回调作出决定。
  auto ctx = librbd::util::create_context_callback<
    SnapshotRemoveRequest,
    &SnapshotRemoveRequest::handle_invalidate_next_map>(this);
  // 强制模式跳过可写头的持锁者检查，写入镜像头时仍要求观察器可用。
  InvalidateRequest<> *req = new InvalidateRequest<>(m_image_ctx,
                                                     m_next_snap_id, true, ctx);
  // 子请求先检查内存标志，需要时再向镜像头提交标志更新。
  req->send();
}

// 按后继失效请求的结果决定是否保留旧基准。
void SnapshotRemoveRequest::handle_invalidate_next_map(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 失效失败时内存标志可能已改，停止删除并将本次错误交给上层。
  if (r < 0) {
    std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id,
                                                 m_next_snap_id));
    lderr(cct) << "failed to invalidate object map " << oid << ": "
               << cpp_strerror(r) << dendl;
    // 完成后请求会被销毁，不能再进入源对象删除步骤。
    complete(r);
    return;
  }

  // 后继已标为无效或原本就无效，可以清除旧映射。
  remove_map();
}

// 删除以待删快照号命名的映射对象。
void SnapshotRemoveRequest::remove_map() {
  CephContext *cct = m_image_ctx.cct;
  // 切回源快照号，避免误删刚处理过的后继映射。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  ldout(cct, 5) << "oid=" << oid << dendl;

  librados::ObjectWriteOperation op;
  // 移除整个映射对象，镜像快照记录由外层请求另行清理。
  op.remove();

  // 将实际删除结果交给最后一个回调归并。
  auto rados_completion = librbd::util::create_rados_callback<
    SnapshotRemoveRequest, &SnapshotRemoveRequest::handle_remove_map>(this);
  // 向元数据池提交删除，返回零仅表示提交成功。
  int r = m_image_ctx.md_ctx.aio_operate(oid, rados_completion, &op);
  ceph_assert(r == 0);
  // 释放提交方引用，无需在这里等待删除应答。
  rados_completion->release();
}

// 把重复删除归为成功，其余删除错误原样返回。
void SnapshotRemoveRequest::handle_remove_map(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 源对象缺失已经满足删除目标，其他失败不会撤销此前的后继更新。
  if (r < 0 && r != -ENOENT) {
    std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
    lderr(cct) << "failed to remove object map " << oid << ": "
               << cpp_strerror(r) << dendl;
    // 上层收到错误后停止本轮快照清理。
    complete(r);
    return;
  }

  // 通知上层继续清理镜像状态并结束本请求。
  complete(0);
}

// 在按快照号排序的记录中寻找待删快照的直接后继。
void SnapshotRemoveRequest::compute_next_snap_id() {
  // 遍历期间须保持快照表稳定，避免迭代器因删除记录失效。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));

  // 若删除的是最新快照，后继就是当前可写版本。
  m_next_snap_id = CEPH_NOSNAP;
  std::map<librados::snap_t, SnapInfo>::const_iterator it =
    m_image_ctx.snap_info.find(m_snap_id);
  // 源快照必须仍在表中才能从它的位置向后移动。
  ceph_assert(it != m_image_ctx.snap_info.end());

  // 只前进一步，因为下一版本的干净标记直接以该快照为基准。
  ++it;
  // 存在更新的快照时，用其编号替换默认的可写版本标识。
  if (it != m_image_ctx.snap_info.end()) {
    m_next_snap_id = it->first;
  }
}

// 在当前可写版本的内存位图上复现对象类的合并规则。
void SnapshotRemoveRequest::update_object_map() {
  // 镜像锁固定当前版本，随后独占位图以串行化逐项修改和范围更新。
  assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  std::unique_lock object_map_locker{*m_object_map_lock};
  // 只有后继和当前打开的版本同为可写头时才改这份缓存。
  if (m_next_snap_id == m_image_ctx.snap_id && m_next_snap_id == CEPH_NOSNAP) {
    CephContext *cct = m_image_ctx.cct;
    ldout(cct, 5) << dendl;

    // 以目标位图长度为准，源快照可能因镜像扩容而更短。
    auto it = m_object_map.begin();
    auto end_it = m_object_map.end();
    // 源迭代器与目标按对象号对齐，耗尽后保持在末尾。
    auto snap_it = m_snap_object_map.begin();
    uint64_t i = 0;
    // 遍历所有目标对象，逐个判断原先的干净结论是否仍成立。
    for (; it != end_it; ++it) {
      // 只重判干净项，先检查源范围，越界时短路以免解引用末尾。
      if (*it == OBJECT_EXISTS_CLEAN &&
          (i >= m_snap_object_map.size() ||
           *snap_it == OBJECT_EXISTS)) {
        // 源中有变化或没有对应项时，保留存在性并撤掉未变保证。
        *it = OBJECT_EXISTS;
      }
      // 源耗尽后仍需处理目标尾部，但不能继续推进源迭代器。
      if (i < m_snap_object_map.size()) {
        ++snap_it;
      }
      // 对象号随目标递增，供下一轮判断源是否仍覆盖该位置。
      ++i;
    }
  }
}

} // namespace object_map
} // namespace librbd
