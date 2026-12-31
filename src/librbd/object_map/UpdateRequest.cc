// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/UpdateRequest.h"
#include "include/rbd/object_map_types.h"
#include "include/stringify.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "cls/lock/cls_lock_client.h"

#include <shared_mutex> // for std::shared_lock
#include <string>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::UpdateRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace object_map {

namespace {

// keep aligned to bit_vector 4K block sizes
// 每批最多更新 262144 个对象，每项两位，满批对应 64 KiB 位图数据。
const uint64_t MAX_OBJECTS_PER_UPDATE = 256 * (1 << 10);

}

// 首批沿用调用方已持有的锁，后续批次由完成回调接续。
template <typename I>
void UpdateRequest<I>::send() {
  update_object_map();
}

// 在目标版本的映射上提交一个有大小上限的条件更新。
template <typename I>
void UpdateRequest<I>::update_object_map() {
  // 镜像锁保护当前版本，映射锁保护位图，首批和续批都在两把锁内发起。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  ceph_assert(ceph_mutex_is_locked(*m_object_map_lock));
  CephContext *cct = m_image_ctx.cct;

  // break very large requests into manageable batches
  // 按对象个数截断本批，最后一批的排他上界不能超过请求终点。
  m_update_end_object_no = std::min(
    m_end_object_no, m_update_start_object_no + MAX_OBJECTS_PER_UPDATE);

  // 目标由请求的快照号决定，可能与当前打开的版本不同。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));
  ldout(cct, 20) << "ictx=" << &m_image_ctx << ", oid=" << oid << ", "
                 << "[" << m_update_start_object_no << ","
                        << m_update_end_object_no << ") = "
		 << (m_current_state ?
		       stringify(static_cast<uint32_t>(*m_current_state)) : "")
		 << "->" << static_cast<uint32_t>(m_new_state)
		 << dendl;

  librados::ObjectWriteOperation op;
  // 只有目标为可写头时才把映射排他锁断言放在同一远端操作中。
  if (m_snap_id == CEPH_NOSNAP) {
    rados::cls::lock::assert_locked(&op, RBD_LOCK_NAME, ClsLockType::EXCLUSIVE, "", "");
  }
  // 将半开对象号区间、目标值和可选旧值交给对象类逐项判断。
  cls_client::object_map_update(&op, m_update_start_object_no,
                                m_update_end_object_no, m_new_state,
                                m_current_state);

  // 当前批应答后才推进游标，避免多个回调共用并改写同一范围。
  auto rados_completion = librbd::util::create_rados_callback<
    UpdateRequest<I>, &UpdateRequest<I>::handle_update_object_map>(this);
  // 映射版本已经体现在对象名中，元数据写使用空快照列表。
  std::vector<librados::snap_t> snaps;
  // 通过元数据池提交本批，跟踪有效时才传递跟踪信息。
  int r = m_image_ctx.md_ctx.aio_operate(
    oid, rados_completion, &op, 0, snaps,
    (m_trace.valid() ? m_trace.get_info() : nullptr));
  // 返回零只表示提交成功，远端条件更新的结果仍待回调。
  ceph_assert(r == 0);
  // 交还本地完成句柄引用，保留请求供异步回调继续分批。
  rados_completion->release();
}

// 累计首个错误并逐批同步内存，直到整个范围处理完毕。
template <typename I>
void UpdateRequest<I>::handle_update_object_map(int r) {
  ldout(m_image_ctx.cct, 20) << "r=" << r << dendl;

  // 只有调用方明确允许缺失时才消去本批的对象不存在错误。
  if (r == -ENOENT && m_ignore_enoent) {
    r = 0;
  }
  // 保留首个未忽略的负值，后续成功或失败都不会替换它。
  if (r < 0 && m_ret_val == 0) {
    m_ret_val = r;
  }

  {
    // 回调重新读锁镜像以固定版本，再独占映射以防并发修改位图。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    std::unique_lock object_map_locker{*m_object_map_lock};
    // 即使本批远端失败也尝试更新本地项，所有批次结束后再统一处理错误。
    update_in_memory_object_map();

    // 尚未覆盖请求末尾时继续下一批，先前出错也不提前退出。
    if (m_update_end_object_no < m_end_object_no) {
      // 上批排他上界就是下批首项，避免遗漏或重复更新边界对象。
      m_update_start_object_no = m_update_end_object_no;
      // 在锁仍持有时提交下一批，本轮返回后释放两把锁。
      update_object_map();
      return;
    }
  }

  // no more batch updates to send
  // 退出锁作用域再交给基类，避免失效路径重新获取镜像写锁时自锁。
  complete(m_ret_val);
}

// 在缓存覆盖的范围内复现远端对象类的状态匹配规则。
template <typename I>
void UpdateRequest<I>::update_in_memory_object_map() {
  // 调用方已锁定当前版本和位图，遍历时不能并发调整位图大小。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.image_lock));
  ceph_assert(ceph_mutex_is_locked(*m_object_map_lock));

  // rebuilding the object map might update on-disk only
  // 重建其他版本的映射时只更新远端，不能污染当前打开的位图。
  if (m_snap_id == m_image_ctx.snap_id) {
    ldout(m_image_ctx.cct, 20) << dendl;

    // 以回调时的位图长度裁剪起点，整批越界时从末尾开始。
    auto it = m_object_map.begin() +
      std::min(m_update_start_object_no, m_object_map.size());
    // 终点也裁到末尾，使部分重叠的批次只修改仍存在的槽位。
    auto end_it = m_object_map.begin() +
      std::min(m_update_end_object_no, m_object_map.size());
    // 按对象号逐项复查当前状态，未命中条件的项保持原值。
    for (; it != end_it; ++it) {
      // 保留可回写的位代理，另取数值副本用于判断。
      auto state_ref = *it;
      uint8_t state = state_ref;
      // 无条件或旧值相等时可写，要求存在时也接受干净的存在项。
      if (!m_current_state || state == *m_current_state ||
          (*m_current_state == OBJECT_EXISTS && state == OBJECT_EXISTS_CLEAN)) {
        // 通过代理只替换该对象的两位状态。
        state_ref = m_new_state;
      }
    }
  }
}

// 每批已在应答时同步内存，正常完成钩子无需再次遍历。
template <typename I>
void UpdateRequest<I>::finish_request() {
}

} // namespace object_map
} // namespace librbd

template class librbd::object_map::UpdateRequest<librbd::ImageCtx>;
