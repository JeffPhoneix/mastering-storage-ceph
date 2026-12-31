// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/container_ios.h"
#include "common/debug.h"
#include "Utils.h"
#include <set>

namespace librbd {
namespace deep_copy {
namespace util {

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::deep_copy::util::" << __func__ << ": "

// 合并快照配对表和目标现存快照，为每个源版本保存当时的目标版本序列。
void compute_snap_map(CephContext* cct,
                      librados::snap_t src_snap_id_start,
                      librados::snap_t src_snap_id_end,
                      const SnapIds& dst_snap_ids,
                      const SnapSeqs &snap_seqs,
                      SnapMap *snap_map) {
  // 将目标编号去重并按升序排列，便于跨轮推进同一游标。
  std::set<librados::snap_t> ordered_dst_snap_ids{
    dst_snap_ids.begin(), dst_snap_ids.end()};
  // 从最旧目标快照开始补齐配对表中的空缺。
  auto dst_snap_id_it = ordered_dst_snap_ids.begin();

  // 累积列表用头插维持新到旧的顺序，不能在每轮清空。
  SnapIds snap_ids;
  // 按源编号递增扫描，配对的目标版本也应依次向前推进。
  for (auto &it : snap_seqs) {
    // ensure all dst snap ids are included in the mapping table since
    // deep copy will skip non-user snapshots
    // 只消费不晚于当前目标版本的编号。
    while (dst_snap_id_it != ordered_dst_snap_ids.end()) {
      // 更旧的目标快照即使没有源端配对，也属于本轮历史。
      if (*dst_snap_id_it < it.second) {
        snap_ids.insert(snap_ids.begin(), *dst_snap_id_it);
      // 较新的编号留待下一轮，避免提前进入旧版本的写上下文。
      } else if (*dst_snap_id_it > it.second) {
        break;
      }
      // 相等时只移动游标，由下面统一插入当前配对，防止重复。
      ++dst_snap_id_it;
    }

    // we should only have the HEAD revision in the last snap seq
    // HEAD 只能作为末项，否则后续版本会把它当作历史快照。
    ceph_assert(snap_ids.empty() || snap_ids[0] != CEPH_NOSNAP);
    // 即使目标列表没有该编号，也把显式配对放在首位。
    snap_ids.insert(snap_ids.begin(), it.second);

    // 起点以前的配对只累积历史，供区间内的首个版本使用。
    if (it.first < src_snap_id_start) {
      continue;
    // 源编号已经越过闭区间，后续配对均无需输出。
    } else if (it.first > src_snap_id_end) {
      break;
    }

    // 保存本轮列表副本，后续头插不会改变已生成的映射。
    (*snap_map)[it.first] = snap_ids;
  }

  ldout(cct, 10) << "src_snap_id_start=" << src_snap_id_start << ", "
                 << "src_snap_id_end=" << src_snap_id_end << ", "
                 << "dst_snap_ids=" << dst_snap_ids << ", "
                 << "snap_seqs=" << snap_seqs << ", "
                 << "snap_map=" << *snap_map << dendl;
}

} // namespace util
} // namespace deep_copy
} // namespace librbd
