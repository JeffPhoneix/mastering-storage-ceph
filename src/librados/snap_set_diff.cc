// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "snap_set_diff.h"
#include "common/ceph_context.h"
#include "include/container_ios.h"
#include "include/rados/librados.hpp"
#include "include/interval_set.h"
#include "common/debug.h"

#include <vector>

#define dout_subsys ceph_subsys_rados

using namespace std;
// 沿相邻克隆逐段扣除共享范围，再合并各步可能变化的字节，无需读取对象内容。
/**
 * calculate intervals/extents that vary between two snapshots
 */
void calc_snap_set_diff(CephContext *cct, const librados::snap_set_t& snap_set,
			librados::snap_t start, librados::snap_t end,
			interval_set<uint64_t> *diff, uint64_t *end_size,
                        bool *end_exists, librados::snap_t *clone_end_snap_id,
                        bool *whole_object)
{
  ldout(cct, 10) << "calc_snap_set_diff start " << start << " end " << end
		 << ", snap_set seq " << snap_set.seq << dendl;
  // 只在首次遇到覆盖起点或晚于起点的克隆时确定基线。
  bool saw_start = false;
  // 起点长度以字节计，后续截断要区分原有数据与途中新增的数据。
  uint64_t start_size = 0;
  // 丢弃调用方上一次计算留下的区间。
  diff->clear();
  // 默认终点对象缺失，命中克隆时即使大小为零也会单独标为存在。
  *end_size = 0;
  *end_exists = false;
  // 尚无可读的终点克隆，只有命中时才写入该克隆的快照上界。
  *clone_end_snap_id = 0;
  // 先尝试精确划分范围，遇到无法定位的历史克隆再要求整对象读取。
  *whole_object = false;

  // 按时间从最旧克隆向 HEAD 推进，每轮先确定当前版本覆盖的快照闭区间。
  auto r = snap_set.clones.begin();
  while (r != snap_set.clones.end()) {
    // make an interval, and hide the fact that the HEAD doesn't
    // include itself in the snaps list
    librados::snap_t a, b;
    // HEAD 没有普通快照列表，用快照集序号之后的范围表示当前版本。
    if (r->cloneid == librados::SNAP_HEAD) {
      // head is valid starting from right after the last seen seq
      a = snap_set.seq + 1;
      b = librados::SNAP_HEAD;
    // 历史克隆缺少快照号时无法判断起止点是否落在此版本。
    } else if (r->snaps.empty()) {
      ldout(cct, 1) << "clone " << r->cloneid
                    << ": empty snaps, return whole object" << dendl;
      // 放弃已累积的局部差异，让上层按布局中的完整对象大小重新定界。
      diff->clear();
      *whole_object = true;
      return;
    } else {
      // 取仍保留的首尾快照号，裁剪后不能直接拿克隆编号充当上界。
      a = r->snaps[0];
      // note: b might be < r->cloneid if a snap has been trimmed.
      b = r->snaps[r->snaps.size()-1];
    }
    ldout(cct, 20) << " clone " << r->cloneid << " snaps " << r->snaps
		   << " -> [" << a << "," << b << "]"
		   << " size " << r->size << " overlap to next " << r->overlap << dendl;

    // 整段都早于起点，跨到下一版本的变化也无需计入。
    if (b < start) {
      // this is before start
      ++r;
      continue;
    }

    // 每轮都会前移克隆，起点状态一经确定就不能再被后续大小覆盖。
    if (!saw_start) {
      // 起点落在首个可用版本之前，按从无到有计入该版本的全部字节。
      if (start < a) {
	ldout(cct, 20) << "  start, after " << start << dendl;
	// this means the object didn't exist at start
	// 空对象只改变存在状态，不插入零长度区间。
	if (r->size)
	  diff->insert(0, r->size);
	// 起点没有对象，后续新增又删除的尾部无需报告。
	start_size = 0;
      } else {
	ldout(cct, 20) << "  start" << dendl;
	// 起点位于当前闭区间内，此版本自身相对起点没有变化。
	start_size = r->size;
      }
      saw_start = true;
    }

    // 当前版本已经晚于终点，转到循环后的对象缺失分支。
    if (end < a) {
      break;
    }
    // 已知终点不早于下界，命中上界也属于本版本，无需再比较下一克隆。
    if (end <= b) {
      ldout(cct, 20) << " end" << dendl;
      // 长度和存在性分别返回，保留长度为零的有效对象。
      *end_size = r->size;
      *end_exists = true;
      // 同一版本可从较新的快照读取，调用方还会按复制截止点限制此上界。
      *clone_end_snap_id = b;
      return;
    }

    // start with the largest possible diff to next, and subtract off
    // any overlap
    // 共享范围记录在较旧的克隆上，移动迭代器前先保留它的地址。
    const vector<pair<uint64_t, uint64_t> > *overlap = &r->overlap;
    // 本步差集单独计算，避免误删更早步骤已发现的变化。
    interval_set<uint64_t> diff_to_next;
    // 候选范围从偏移零开始，右端字节偏移不包含在内。
    uint64_t diff_boundary;
    // 保存旧长度再前进，下一轮将从这个新版本继续判断终点。
    uint64_t prev_size = r->size;
    ++r;
    // 没有后继版本时不再计算相邻差异，循环结束后按终点缺失收尾。
    if (r != snap_set.clones.end()) {
      // 等长或扩展时覆盖新长度，新增尾部不会被旧版本的共享范围扣除。
      if (r->size >= prev_size) {
        diff_boundary = r->size;
      // 旧长度未超过起点，截去的尾部也在原对象内，必须保留到旧边界。
      } else if (prev_size <= start_size) {
        // truncated range below size at start
        diff_boundary = prev_size;
      } else {
        // truncated range (partially) above size at start -- drop that
        // part from the running diff
        // 只去掉既超出起点长度又超出新长度的临时尾部。
        diff_boundary = std::max(r->size, start_size);
        ldout(cct, 20) << "  no more diff beyond " << diff_boundary << dendl;
        // 这段尾部在先前扩展时已计入累计差集，本次截断将其抵消。
        diff->erase(diff_boundary, prev_size - diff_boundary);
      }
      // 非空时先把整个候选范围视作可能变化。
      if (diff_boundary) {
        diff_to_next.insert(0, diff_boundary);
      }
      // 每对数值分别是对象内字节偏移和长度，逐段排除两版本共享的数据。
      for (auto p = overlap->begin(); p != overlap->end(); ++p) {
        diff_to_next.erase(p->first, p->second);
      }
      ldout(cct, 20) << "  diff_to_next " << diff_to_next << dendl;
      // 取并集保留任一步发生过的变化，重复修改同一段只占一份范围。
      diff->union_of(diff_to_next);
      ldout(cct, 20) << "  diff now " << *diff << dendl;
    }
  }

  if (r != snap_set.clones.end()) {
    ldout(cct, 20) << " past end " << end
                   << ", end object does not exist" << dendl;
  } else {
    ldout(cct, 20) << " ran out of clones before reaching end " << end
                   << ", end object does not exist" << dendl;
  }
  // 终点落在版本空隙或遍历耗尽，途中产生的数据都不再存在。
  diff->clear();
  // 只报告起点原有字节的消失，起点为空或不存在时差集保持为空。
  if (start_size) {
    diff->insert(0, start_size);
  }
}
