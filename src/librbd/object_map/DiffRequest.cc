// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/DiffRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "osdc/Striper.h"

#include <shared_mutex> // for std::shared_lock
#include <string>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::DiffRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace object_map {

using util::create_rados_callback;

// 固定比较端点和输出位置，不在构造时访问可能变化的快照目录。
template <typename I>
DiffRequest<I>::DiffRequest(I* image_ctx,
                            uint64_t snap_id_start, uint64_t snap_id_end,
                            uint64_t start_object_no, uint64_t end_object_no,
                            BitVector<2>* object_diff_state,
                            Context* on_finish)
    : m_image_ctx(image_ctx), m_snap_id_start(snap_id_start),
      m_snap_id_end(snap_id_end), m_start_object_no(start_object_no),
      m_end_object_no(end_object_no), m_object_diff_state(object_diff_state),
      m_on_finish(on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "snap_id_start=" << m_snap_id_start
                 << ", snap_id_end=" << m_snap_id_end
                 << ", start_object_no=" << m_start_object_no
                 << ", end_object_no=" << m_end_object_no
                 << dendl;
}

// 深拷贝使用从零到最大整数的特殊范围，其余合法范围按区间遍历。
template <typename I>
bool DiffRequest<I>::is_diff_iterate() const {
  return m_start_object_no != 0 || m_end_object_no != UINT64_MAX;
}

// 每次选定版本后重新核对能否使用快速差异，并记下该版逻辑长度。
template <typename I>
int DiffRequest<I>::prepare_for_object_map() {
  // 调用方的镜像锁让版本大小和失效标志来自同一次受保护的查询。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->image_lock));

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "snap_id=" << m_current_snap_id << dendl;

  // 没有快速差异特性就无法依赖清洁状态，返回错误让上层回退。
  if ((m_image_ctx->features & RBD_FEATURE_FAST_DIFF) == 0) {
    ldout(cct, 10) << "fast-diff feature not enabled" << dendl;
    return -EINVAL;
  }

  // HEAD 直接取镜像字节数，无需在快照目录中查找。
  if (m_current_snap_id == CEPH_NOSNAP) {
    m_current_size = m_image_ctx->size;
  } else {
    // 之前收集的快照 ID 在上一次异步读取期间可能已被删除。
    auto snap_it = m_image_ctx->snap_info.find(m_current_snap_id);
    // 用 ENOENT 区分版本消失，调用者再按是否为端点决定能否跳过。
    if (snap_it == m_image_ctx->snap_info.end()) {
      ldout(cct, 10) << "snapshot " << m_current_snap_id << " does not exist"
                     << dendl;
      return -ENOENT;
    }
    // 历史版本可比 HEAD 更大，必须按自身大小验证映射覆盖范围。
    m_current_size = snap_it->second.size;
  }

  uint64_t flags;
  // 与上面的版本查询共用镜像锁，已确认存在的版本应能读到标志。
  int r = m_image_ctx->get_flags(m_current_snap_id, &flags);
  ceph_assert(r == 0);

  // 即使表可读，快速差异失效位也禁止把清洁条目当作未变化。
  if ((flags & RBD_FLAG_FAST_DIFF_INVALID) != 0) {
    ldout(cct, 1) << "cannot perform fast diff on invalid object map"
                  << dendl;
    return -EINVAL;
  }

  return 0;
}

// 合并当前版本与此前累积的结果，先处理重叠区，再初始化新增位置。
template <typename I>
int DiffRequest<I>::process_object_map(const BitVector<2>& object_map) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "snap_id=" << m_current_snap_id << dendl;

  // 按该版本的字节长度和条带布局计算有效对象号上界。
  uint64_t num_objs = Striper::get_num_objects(m_image_ctx->layout,
                                               m_current_size);
  // 即使只比较局部区间，映射也必须覆盖该版本全部对象。
  if (object_map.size() < num_objs) {
    ldout(cct, 1) << "object map too small: "
                  << object_map.size() << " < " << num_objs << dendl;
    return -EINVAL;
  }

  uint64_t start_object_no, end_object_no;
  // 调整输出长度前保存旧条目数，用于区分已有状态和新增位置。
  uint64_t prev_object_diff_state_size = m_object_diff_state->size();
  // 遍历模式把两个端点分别裁到当前版本，区间完全越界时长度为零。
  if (is_diff_iterate()) {
    start_object_no = std::min(m_start_object_no, num_objs);
    end_object_no = std::min(m_end_object_no, num_objs);
    // 输出只保存相交对象，首项对应裁剪后的起始对象号。
    uint64_t num_objs_in_range = end_object_no - start_object_no;
    // 随版本增长或收缩调整结果长度，收缩时丢弃越界尾项。
    if (m_object_diff_state->size() != num_objs_in_range) {
      m_object_diff_state->resize(num_objs_in_range);
    }
  } else {
    // for deep-copy, the object diff state should be the largest of
    // all versions in the set, so it's only ever grown
    // shrink is handled by flagging trimmed objects as non-existent
    // and comparing against the previous object diff state as usual
    // 深拷贝保留历史最大长度，以便后续版本仍能记录尾部删除。
    if (m_object_diff_state->size() < num_objs) {
      m_object_diff_state->resize(num_objs);
    }
    // 全范围模式从对象零扫描到历次最大对象数。
    start_object_no = 0;
    end_object_no = m_object_diff_state->size();
  }

  // 两轮结果共同覆盖的前缀才有旧状态可供转换。
  uint64_t overlap = std::min(m_object_diff_state->size(),
                              prev_object_diff_state_size);
  // 源表按绝对对象号定位，差异表按区间内相对下标定位。
  auto it = object_map.begin() + start_object_no;
  auto diff_it = m_object_diff_state->begin();
  uint64_t ono = start_object_no;
  // 逐项折叠旧状态，已发生的变化不能被后续清洁条目抹去。
  for (; ono < start_object_no + overlap; ++diff_it, ++ono) {
    // 深拷贝缩容后的尾部视为不存在，不越过当前版本读取源表。
    uint8_t object_map_state = (ono < num_objs ? *it++ : OBJECT_NONEXISTENT);
    uint8_t prev_object_diff_state = *diff_it;
    // 旧值是累积差异状态，当前值是映射状态，两者编码语义不同。
    switch (prev_object_diff_state) {
    // 起点为空洞且尚未记录变化时，继续为空洞就保持原值。
    case DIFF_STATE_HOLE:
      // 任何非空条目都要结合比较模式判断是否记录新增。
      if (object_map_state != OBJECT_NONEXISTENT) {
        // stay in HOLE on intermediate snapshots for diff-iterate
        // 深拷贝保留中间写入，区间遍历只在终点仍有数据时报告新增。
        if (!is_diff_iterate() || m_current_snap_id == m_snap_id_end) {
          *diff_it = DIFF_STATE_DATA_UPDATED;
        }
      }
      break;
    // 原有数据尚未记录变化，当前不存在意味着发生了删除。
    case DIFF_STATE_DATA:
      if (object_map_state == OBJECT_NONEXISTENT) {
        *diff_it = DIFF_STATE_HOLE_UPDATED;
      // 仍有数据时只有清洁标记能维持未变化，待定条目也按变化处理。
      } else if (object_map_state != OBJECT_EXISTS_CLEAN) {
        *diff_it = DIFF_STATE_DATA_UPDATED;
      }
      break;
    // 已记录删除后重新出现数据，即使标为清洁也要报告数据变化。
    case DIFF_STATE_HOLE_UPDATED:
      if (object_map_state != OBJECT_NONEXISTENT) {
        *diff_it = DIFF_STATE_DATA_UPDATED;
      }
      break;
    // 已记录数据变化后又被删除，保留变化事实并将结果改为空洞。
    case DIFF_STATE_DATA_UPDATED:
      if (object_map_state == OBJECT_NONEXISTENT) {
        *diff_it = DIFF_STATE_HOLE_UPDATED;
      }
      break;
    // 两位差异表只允许上述四种状态。
    default:
      ceph_abort();
    }

    ldout(cct, 20) << "object state: " << ono << " "
                   << static_cast<uint32_t>(prev_object_diff_state)
                   << "->" << static_cast<uint32_t>(*diff_it) << " ("
                   << static_cast<uint32_t>(object_map_state) << ")"
                   << dendl;
  }
  ldout(cct, 20) << "computed overlap diffs" << dendl;

  // 若还有新增位置待初始化，它们必须能在当前源表内直接读取。
  ceph_assert(diff_it == m_object_diff_state->end() ||
              end_object_no <= num_objs);
  // 首次读取和扩容都从重叠区末尾开始，为没有旧值的位置建立状态。
  for (; ono < end_object_no; ++it, ++diff_it, ++ono) {
    uint8_t object_map_state = *it;
    // 首次见到的条目不存在时没有删除证据，按普通空洞初始化。
    if (object_map_state == OBJECT_NONEXISTENT) {
      *diff_it = DIFF_STATE_HOLE;
    // 非起点版本才首次覆盖的对象以隐含空洞为基线。
    } else if (m_current_snap_id != m_snap_id_start) {
      // diffing against the beginning of time or image was grown
      // (implicit) starting state is HOLE, this is the first object
      // map after
      // 区间遍历只关心从空洞出发到终点的结果。
      if (is_diff_iterate()) {
        // for diff-iterate, if the object is discarded prior to or
        // in the end version, result should be HOLE
        // since DATA_UPDATED can transition only to HOLE_UPDATED,
        // stay in HOLE on intermediate snapshots -- another way to
        // put this is that when starting with a hole, intermediate
        // snapshots can be ignored as the result depends only on the
        // end version
        // 终点还有数据才算新增，中间版本暂留空洞以抵消之后的删除。
        if (m_current_snap_id == m_snap_id_end) {
          *diff_it = DIFF_STATE_DATA_UPDATED;
        } else {
          *diff_it = DIFF_STATE_HOLE;
        }
      } else {
        // for deep-copy, if the object is discarded prior to or
        // in the end version, result should be HOLE_UPDATED
        // 深拷贝立即记下写入，使随后删除能留下已变化的空洞。
        *diff_it = DIFF_STATE_DATA_UPDATED;
      }
    } else {
      // diffing against a snapshot, this is its object map
      // 显式起点的已有数据作为基线，待定状态无法证明稳定，保守计为变化。
      if (object_map_state != OBJECT_PENDING) {
        *diff_it = DIFF_STATE_DATA;
      } else {
        *diff_it = DIFF_STATE_DATA_UPDATED;
      }
    }

    ldout(cct, 20) << "object state: " << ono << " "
                   << "->" << static_cast<uint32_t>(*diff_it) << " ("
                   << static_cast<uint32_t>(*it) << ")" << dendl;
  }
  ldout(cct, 20) << "computed resize diffs" << dendl;

  // 本轮必须覆盖整个输出，不能留下未初始化的尾项。
  ceph_assert(diff_it == m_object_diff_state->end());
  return 0;
}

// 先排除无效或空范围，再选择内存快路径或按版本依次读取。
template <typename I>
void DiffRequest<I>::send() {
  auto cct = m_image_ctx->cct;

  // HEAD 只能作为终点，起点也不能排在终点之后。
  if (m_snap_id_start == CEPH_NOSNAP || m_snap_id_start > m_snap_id_end) {
    lderr(cct) << "invalid start/end snap ids: "
               << "snap_id_start=" << m_snap_id_start << ", "
               << "snap_id_end=" << m_snap_id_end << dendl;
    finish(-EINVAL);
    return;
  }
  // 最大整数仅允许作为全范围结束标记，同时拒绝反向对象区间。
  if (m_start_object_no == UINT64_MAX || m_start_object_no > m_end_object_no ||
      (m_start_object_no != 0 && m_end_object_no == UINT64_MAX)) {
    lderr(cct) << "invalid start/end object numbers: "
               << "start_object_no=" << m_start_object_no << ", "
               << "end_object_no=" << m_end_object_no << dendl;
    finish(-EINVAL);
    return;
  }

  // 参数有效后清除调用方旧结果，后续空比较也能返回空表。
  m_object_diff_state->clear();

  // 同一版本无需读取映射，直接通知成功并释放请求。
  if (m_snap_id_start == m_snap_id_end) {
    // no delta between the same snapshot
    finish(0);
    return;
  }
  // 半开区间首尾相等时不包含任何对象。
  if (m_start_object_no == m_end_object_no) {
    // no objects in the provided range (half-open)
    finish(0);
    return;
  }

  // 共享镜像锁稳定当前版本、映射指针和候选快照目录。
  std::shared_lock image_locker{m_image_ctx->image_lock};
  // 仅从空初态遍历到当前打开版本且有内存表时，才可省去全部盘上读取。
  if (is_diff_iterate() &&
      m_snap_id_start == 0 &&
      m_snap_id_end == m_image_ctx->snap_id &&
      m_image_ctx->object_map != nullptr) {
    ldout(cct, 10) << "using in-memory object map" << dendl;
    // 对空初态的区间比较只需折入终点映射。
    m_current_snap_id = m_snap_id_end;

    // 内存表也必须通过特性及失效标志检查。
    int r = prepare_for_object_map();
    if (r == 0) {
      // 在镜像读锁内再由 ObjectMap 取映射读锁，防止折叠时位图被替换。
      r = m_image_ctx->object_map->with_object_map(
        [this](const BitVector<2>& object_map) {
          // 走与盘上表相同的长度校验和状态转换，错误直接交给调用方。
          return process_object_map(object_map);
        });
    }
    // 完成通知可能重入镜像操作，先释放镜像读锁。
    image_locker.unlock();

    // 快路径就此结束，失败时由上层决定如何回退。
    finish(r);
    return;
  }

  // collect all the snap ids in the provided range (inclusive) unless
  // this is diff-iterate against the beginning of time, in which case
  // only the end version matters
  // 深拷贝需要中间历史，区间遍历从实际快照出发时也要跟踪期间变化。
  if (!is_diff_iterate() || m_snap_id_start != 0) {
    // 零是虚拟空基线，只有真实起点才需要加入待读集合。
    if (m_snap_id_start != 0) {
      m_snap_ids.insert(m_snap_id_start);
    }
    // 用严格大于起点和不小于终点的迭代器界定中间版本。
    auto snap_info_it = m_image_ctx->snap_info.upper_bound(m_snap_id_start);
    auto snap_info_it_end = m_image_ctx->snap_info.lower_bound(m_snap_id_end);
    // 逐个复制中间 ID，不让目录迭代器跨越异步等待。
    for (; snap_info_it != snap_info_it_end; ++snap_info_it) {
      m_snap_ids.insert(snap_info_it->first);
    }
  }
  // 终点始终参与，即使目录中找不到也要显式检查并报告错误。
  m_snap_ids.insert(m_snap_id_end);

  // 移交当前读锁，首轮选择版本时不必重新加锁。
  load_object_map(&image_locker);
}

// 串行消费有序版本集合，每一轮只允许一个映射读取在途。
template <typename I>
void DiffRequest<I>::load_object_map(
    std::shared_lock<ceph::shared_mutex>* image_locker) {
  // 选择版本和查标志期间必须持有调用方传来的镜像锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx->image_lock));

  // 集合耗尽表示所有需要的版本已折叠，先解锁再通知成功。
  if (m_snap_ids.empty()) {
    image_locker->unlock();

    finish(0);
    return;
  }

  // 取出最早版本并立即移除，跳过或回调续读时都从下一项开始。
  m_current_snap_id = *m_snap_ids.begin();
  m_snap_ids.erase(m_current_snap_id);

  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "snap_id=" << m_current_snap_id << dendl;

  // ignore ENOENT with intermediate snapshots since deleted
  // snaps will get merged with later snapshots
  // 只有中间快照删除后可以依赖后续合并结果，缺少端点会改变比较目标。
  m_ignore_enoent = (m_current_snap_id != m_snap_id_start &&
                     m_current_snap_id != m_snap_id_end);

  // 在发起读取前重新取该版字节数并检查失效位。
  int r = prepare_for_object_map();
  // 目录中的中间版本已消失，沿用读锁继续选取，不提交无效读取。
  if (r == -ENOENT && m_ignore_enoent) {
    load_object_map(image_locker);
    return;
  // 端点缺失或特性无效时释放读锁，终止整次快速比较。
  } else if (r < 0) {
    image_locker->unlock();

    finish(r);
    return;
  }
  // 已保存本轮版本和大小，等待元数据池回复时不阻塞镜像更新。
  image_locker->unlock();

  // 按当前版本生成映射对象名，HEAD 使用专用命名。
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx->id,
                                               m_current_snap_id));

  librados::ObjectReadOperation op;
  // 请求对象类返回这一版完整的两位状态表。
  cls_client::object_map_load_start(&op);

  // 清除上一版的回复，本次读取完成前不会选择下一版。
  m_out_bl.clear();
  // 使用接收整数结果的回调，最终释放由 finish 显式负责。
  auto aio_comp = create_rados_callback<
    DiffRequest<I>, &DiffRequest<I>::handle_load_object_map>(this);
  // 回复写入请求持有的缓冲区，提交返回值只表示是否受理。
  r = m_image_ctx->md_ctx.aio_operate(oid, aio_comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  // 释放提交方引用，读取结果稍后由回调消费。
  aio_comp->release();
}

// 在本轮完成中解码并合并，失败时不能把部分结果当作完整差异。
template <typename I>
void DiffRequest<I>::handle_load_object_map(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 本轮源表只在此回调中使用，跨轮保存的是调用方的差异表。
  BitVector<2> object_map;
  std::string oid(ObjectMap<>::object_map_name(m_image_ctx->id,
                                               m_current_snap_id));

  // 读取成功才解码，把解码错误纳入同一失败路径。
  if (r == 0) {
    auto bl_it = m_out_bl.cbegin();
    r = cls_client::object_map_load_finish(&bl_it, &object_map);
  }
  // 目录检查通过后映射仍可能被删除，仅中间版本可跳过。
  if (r == -ENOENT && m_ignore_enoent) {
    ldout(cct, 10) << "object map " << oid << " does not exist" << dendl;
  // 端点缺失和其他读取错误都结束请求，不再处理后续版本。
  } else if (r < 0) {
    lderr(cct) << "failed to load object map: " << oid << dendl;
    finish(r);
    return;
  } else {
    // 先折入当前表，保证下一轮看到按版本顺序累积的状态。
    r = process_object_map(object_map);
    // 表太短时立即报告失败，调用方不能利用已经写入的前缀。
    if (r < 0) {
      finish(r);
      return;
    }
  }

  // 重新取得镜像读锁，下轮会复查等待期间可能变化的快照信息。
  std::shared_lock image_locker{m_image_ctx->image_lock};
  // 下一轮负责释放读锁，也可能在集合为空时直接销毁请求。
  load_object_map(&image_locker);
}

// 同步短路与异步链共用同一终点，结果位图仍归调用方。
template <typename I>
void DiffRequest<I>::finish(int r) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 先通知调用方采用结果或放弃快速差异，再释放请求自身。
  m_on_finish->complete(r);
  delete this;
}

} // namespace object_map
} // namespace librbd

template class librbd::object_map::DiffRequest<librbd::ImageCtx>;
