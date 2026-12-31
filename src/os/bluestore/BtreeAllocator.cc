// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "BtreeAllocator.h"

#include <bit>
#include <limits>

#include "common/config_proxy.h"
#include "common/debug.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore
#undef  dout_prefix
#define dout_prefix *_dout << "BtreeAllocator "

/*
 * This is a helper function that can be used by the allocator to find
 * a suitable block to allocate. This will search the specified B-tree
 * looking for a block that matches the specified criteria.
 */
// 从游标起循环查找首个足额段，直接使用段首而不另调对齐。
uint64_t BtreeAllocator::_pick_block_after(uint64_t *cursor,
					   uint64_t size,
					   uint64_t align)
{
  // 按段起点定位，覆盖游标但起点更早的段留到回绕时检查。
  auto rs_start = range_tree.lower_bound(*cursor);
  // 第一趟从下界扫描到最高地址。
  for (auto rs = rs_start; rs != range_tree.end(); ++rs) {
    uint64_t offset = rs->first;
    // 从段首取满请求后不能越过段尾。
    if (offset + size <= rs->second) {
      // 命中后将游标推进到本次领取的排他终点。
      *cursor = offset + size;
      return offset;
    }
  }
  // 已从零开始就没有遗漏的前半段。
  if (*cursor == 0) {
    // If we already started from beginning, don't bother with searching from beginning
    return -1ULL;
  }
  // If we reached end, start from beginning till cursor.
  // 第二趟只扫描第一趟尚未访问的低地址段。
  for (auto rs = range_tree.begin(); rs != rs_start; ++rs) {
    uint64_t offset = rs->first;
    // 回绕命中也要更新调用者的游标。
    if (offset + size <= rs->second) {
      *cursor = offset + size;
      return offset;
    }
  }
  // 全树无足额段，用无符号最大值通知上层缩小请求。
  return -1ULL;
}

// 按长度选最小足额段，沿用现有段首地址。
uint64_t BtreeAllocator::_pick_block_fits(uint64_t size,
                                        uint64_t align)
{
  // instead of searching from cursor, just pick the smallest range which fits
  // the needs
  // 零起点构成同长度键的下界，不会跳过等长候选。
  auto rs_start = range_size_tree.lower_bound(range_value_t{0,size});
  // 从最短可能满足请求的条目开始按长度递增查找。
  for (auto rs = rs_start; rs != range_size_tree.end(); ++rs) {
    uint64_t offset = rs->start;
    // 找到能放下整段的起点即返回，不改变地址搜索游标。
    if (offset + size <= rs->start + rs->size) {
      return offset;
    }
  }
  // 没有足额候选时使用与地址搜索相同的失败哨兵。
  return -1ULL;
}

// 登记一个尚未空闲的区间，并按两侧连续性维护双索引。
void BtreeAllocator::_add_to_tree(uint64_t start, uint64_t size)
{
  // 正长度是构造有效半开区间的前提。
  ceph_assert(size != 0);

  // 排他终点用于检查右侧邻接。
  uint64_t end = start + size;

  // 取起点严格大于新段起点的第一段作为右侧候选。
  auto rs_after = range_tree.upper_bound(start);

  /* Make sure we don't overlap with either of our neighbors */
  auto rs_before = range_tree.end();
  // 仅当右侧候选之前还有条目时才有左邻。
  if (rs_after != range_tree.begin()) {
    rs_before = std::prev(rs_after);
  }

  // 左邻终点与新段起点重合才可向左扩展。
  bool merge_before = (rs_before != range_tree.end() && rs_before->second == start);
  // 右邻起点与新段终点重合才可向右扩展。
  bool merge_after = (rs_after != range_tree.end() && rs_after->first == end);

  // 新段连接左右两段时，用左节点承载整个合并结果。
  if (merge_before && merge_after) {
    // | before   |//////| after |
    // | before >>>>>>>>>>>>>>>  |
    // 提前保存原始边界，修改后仍要删除两个旧长度键。
    range_seg_t seg_before{rs_before->first, rs_before->second};
    range_seg_t seg_after{rs_after->first, rs_after->second};
    // expand the head seg before rs_{before,after} are invalidated
    // 左节点起点不变，只把终点延伸到右邻末端。
    rs_before->second = seg_after.end;
    // remove the tail seg from offset tree
    // 右邻已被覆盖，不再保留独立地址条目。
    range_tree.erase(rs_after);
    // remove the head and tail seg from size tree
    // 移除两个旧长度键，换成一条跨越三段的新键。
    range_size_tree.erase(seg_before);
    range_size_tree.erase(seg_after);
    // insert the merged seg into size tree
    range_size_tree.emplace(seg_before.start, seg_after.end);
  } else if (merge_before) {
    // | before   |//////|
    // | before >>>>>>>> |
    // remove the head seg from the size tree
    // 只向左合并时无需更换地址键。
    // 在延长左段前按原始长度撤销旧键。
    range_seg_t seg_before{rs_before->first, rs_before->second};
    range_size_tree.erase(seg_before);
    // expand the head seg in the offset tree
    // 原位延长地址条目，再登记新的连续长度。
    rs_before->second = end;
    // insert the merged seg into size tree
    range_size_tree.emplace(seg_before.start, end);
  } else if (merge_after) {
    // |//////| after |
    // | merge after  |
    // remove the tail seg from size tree
    // 只向右合并会改变起点，地址键也必须替换。
    // 保存右端并从长度索引撤下旧右邻。
    range_seg_t seg_after{rs_after->first, rs_after->second};
    range_size_tree.erase(seg_after);
    // remove the tail seg from offset tree
    // 删除旧起点后用新起点重建两套键。
    range_tree.erase(rs_after);
    // insert the merged seg
    range_tree.emplace(start, seg_after.end);
    range_size_tree.emplace(start, seg_after.end);
  } else {
    // no neighbours
    // 两侧均不连续，利用右邻作插入提示并新建长度键。
    range_tree.emplace_hint(rs_after, start, end);
    range_size_tree.emplace(start, end);
  }
  // 邻段已在余额内，只增加此次归还的字节。
  num_free += size;
}

// 在一个已确认覆盖请求的节点上裁掉指定区间。
void BtreeAllocator::_process_range_removal(uint64_t start, uint64_t end,
  BtreeAllocator::range_tree_t::iterator rs)
{
  // 两端是否保留决定原节点能否复用及是否要新建节点。
  bool left_over = (rs->first != start);
  bool right_over = (rs->second != end);

  // 先保留整段边界，所有切分形式都要移除原长度键。
  range_seg_t seg_whole{rs->first, rs->second};
  range_size_tree.erase(seg_whole);

  // | left <|////|  right |
  // 中间挖空会产生两个独立的空闲段。
  if (left_over && right_over) {
    // shink the left seg in offset tree
    // this should be done before calling any emplace/emplace_hint
    // on range_tree since they invalidate rs iterator.
    // 左残段仍用原起点，仅缩短终点并登记新长度。
    rs->second = start;
    // insert the shrinked left seg back into size tree
    range_size_tree.emplace(seg_whole.start, start);

    // add the spin-off right seg
    // 右残段从领取终点开始，需新建地址键和长度键。
    range_seg_t seg_after{end, seg_whole.end};
    range_tree.emplace_hint(rs, seg_after.start, seg_after.end);
    range_size_tree.emplace(seg_after);
  } else if (left_over) {
    // | left <|///////////|
    // shrink the left seg in the offset tree
    // 只剩左段时保留原节点，不再新增地址条目。
    // 原终点改为领取起点，长度索引随之缩短。
    rs->second = start;
    // insert the shrinked left seg back into size tree
    range_size_tree.emplace(seg_whole.start, start);
  } else if (right_over) {
    // |//////////| right |
    // remove the whole seg from offset tree
    // 只剩右段时原起点已被取走。
    // 起点是不可原位修改的键，须先删除旧节点。
    range_tree.erase(rs);
    // add the spin-off right seg
    // 用领取终点和原段终点恢复右残段的两套索引。
    range_seg_t seg_after{end, seg_whole.end};
    range_tree.emplace(seg_after.start, seg_after.end);
    range_size_tree.emplace(seg_after);
  } else {
    // 整段取走时没有残余需要登记。
    range_tree.erase(rs);
  }
  // 只扣本次领取的区间长度，剩余部分仍计为空闲。
  auto length = end - start;
  // 确认余额足够再做无符号减法。
  ceph_assert(num_free >= length);
  num_free -= length;
}

// 从空闲树严格扣除一个连续范围。
void BtreeAllocator::_remove_from_tree(uint64_t start, uint64_t size)
{
  uint64_t end = start + size;

  // 总空闲量必须足够，随后还需核实单段连续性。
  ceph_assert(size != 0);
  ceph_assert(size <= num_free);

  // Make sure we completely overlap with someone
  // 查找起点相同的节点，未命中时检查包含它的前驱。
  auto rs = range_tree.lower_bound(start);
  // 下界已在请求右侧或树尾时，只有前驱可能覆盖请求。
  if ((rs == range_tree.end() || rs->first > start) && rs != range_tree.begin()) {
    --rs;
  }
  // 找到的单段必须同时覆盖请求左右边界。
  ceph_assert(rs != range_tree.end());
  ceph_assert(rs->first <= start);
  ceph_assert(rs->second >= end);

  // 交给共用切分逻辑修改索引和余额。
  _process_range_removal(start, end, rs);
}

// 允许跨过占用区间，逐段回报主树命中和缺口。
void BtreeAllocator::_try_remove_from_tree(uint64_t start, uint64_t size,
  std::function<void(uint64_t, uint64_t, bool)> cb)
{
  // 固定窗口右界，用起点追踪尚未处理的范围。
  uint64_t end = start + size;

  // 内部扫描只接受非空请求。
  ceph_assert(size != 0);

  // lower_bound() returns the first range starting at or past 'start', hence
  // it skips a range which begins before 'start' but reaches into
  // [start, end). Step back to the preceding range only if it actually does
  // so - otherwise lower_bound()'s result is already the one we want.
  // 先找起点不小于窗口起点的首段。
  auto rs = range_tree.lower_bound(start);
  // 若前驱跨过左界，扫描必须从前驱开始。
  if (rs != range_tree.begin()) {
    auto prev_rs = std::prev(rs);
    // 恰好结束在左界的前驱没有可领取字节。
    if (prev_rs->second > start) {
      rs = prev_rs;
    }
  }

  // 没有空闲交集时回调一次完整缺口即可结束。
  if (rs == range_tree.end() || rs->first >= end) {
    cb(start, size, false);
    return;
  }

  // 每轮先报告段前缺口，再移除一个空闲交集。
  do {
    // 当前段更靠右时把未覆盖的前缀标为未命中。
    if (start < rs->first) {
      cb(start, rs->first - start, false);
      start = rs->first;
    }
    // 在窗口右界处截断，保留窗口外的空闲尾部。
    auto range_end = std::min(rs->second, end);
    // 实际移除后才可向调用方报告领取成功。
    _process_range_removal(start, range_end, rs);
    // _process_range_removal() may erase from / emplace into range_tree,
    // invalidating rs - re-acquire the range following the removed one.
    // 树修改可能使原迭代器失效，按本轮终点重新定位。
    rs = range_tree.lower_bound(range_end);
    // 真值表示这段已扣账，回调接收起点和字节长度。
    cb(start, range_end - start, true);
    start = range_end;
  // 只要窗口尚有余量且下一段与窗口相交就继续。
  } while (rs != range_tree.end() && rs->first < end && start < end);
  // 补报末段和窗口右界之间未被覆盖的范围。
  if (start < end) {
    cb(start, end - start, false);
  }
}

// 领取指定窗口内所有空闲交集，跳过已占用部分。
int64_t BtreeAllocator::claim_range(
  uint64_t offset,
  uint64_t length,
  PExtentVector *extents)
{
  // 空窗口不追加结果也不进入非空扫描。
  if (length == 0) {
    return 0;
  }
  // 检查起点及长度按块对齐，且请求不超出设备。
  check_claim_range_args(offset, length);

  // 主锁覆盖交集查找和删除，防止并发重复领取。
  std::lock_guard l(lock);
  return _claim_range(offset, length, extents);
}

// 将被移除的连续区间拆成物理段字段能表示的长度。
int64_t BtreeAllocator::_claim_range(
  uint64_t offset,
  uint64_t length,
  PExtentVector *extents)
{
  ldout(cct, 10) << __func__ << std::hex
                 << " offset 0x" << offset
                 << " length 0x" << length
                 << std::dec << dendl;

  // bluestore_pextent_t::length is 32 bit, so a longer run has to be reported
  // as several extents. Round down and align - the cap itself is not a
  // multiple of block_size.
  // 用结果类型的长度字段上界限制单段字节数。
  constexpr auto cap =
    std::numeric_limits<decltype(bluestore_pextent_t::length)>::max();
  // 向下取整块，使分段后的边界保持块对齐。
  const uint64_t max_extent_len = p2align(uint64_t(cap), (uint64_t)block_size);

  uint64_t sum = 0;
  // 按地址扫描并同步接收每一段的删除结果。
  _try_remove_from_tree(offset, length,
    [&](uint64_t o, uint64_t l, bool found){
      // 缺口不追加也不计入返回量。
      if (found) {
        // 分拆前一次累计完整交集，避免重复计数。
        sum += l;
        // 逐次输出最大可表示段并向前推进位置。
        while (l > max_extent_len) {
          extents->emplace_back(o, max_extent_len);
          o += max_extent_len;
          l -= max_extent_len;
        }
        // 余量非零且已能放入单条记录。
        extents->emplace_back(o, l);
      }
  });
  // 无空闲交集时返回零，区别于普通分配的空间不足。
  return sum;
}

// 按单段上限反复领取，直到足额或无可用段。
int64_t BtreeAllocator::_allocate(
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint,
  PExtentVector* extents)
{
  uint64_t allocated = 0;
  // 本次累计量独立于向量中调用前已有的段。
  while (allocated < want) {
    uint64_t offset, length;
    // 用剩余量和上限的较小值发起一次连续分配。
    int r = _allocate(std::min(max_alloc_size, want - allocated),
                      unit, hint, &offset, &length);
    // 本轮失败就停止，保留已从树中扣除的前几段。
    if (r < 0) {
      // Allocation failed.
      break;
    }
    // 只有成功才读取输出参数并按实际长度累计。
    extents->emplace_back(offset, length);
    allocated += length;
  }
  // 完成后逐段对应的两套索引应保持相同条目数。
  ceph_assert(range_size_tree.size() == range_tree.size());
  // 部分成功返回正数，调用方需要自行检查是否足额。
  return allocated ? allocated : -ENOSPC;
}

// 在持锁状态选择一次连续分配的长度、策略及起点。
int BtreeAllocator::_allocate(
  uint64_t size,
  uint64_t unit,
  int64_t  hint,
  uint64_t *offset,
  uint64_t *length)
{
  uint64_t max_size = 0;
  // 长度树末项给出最大连续空间，空树保持零。
  if (auto p = range_size_tree.rbegin(); p != range_size_tree.rend()) {
    max_size = p->size;
  }

  bool force_range_size_alloc = false;
  // 单段无法满足整轮请求时尝试缩短。
  if (max_size < size) {
    // 连一个分配单元也容不下就不能继续。
    if (max_size < unit) {
      return -ENOSPC;
    }
    // 将最长段向下对齐，尾部不足一个单元的字节仍留在树中。
    size = p2align(max_size, unit);
    ceph_assert(size > 0);
    // 已被迫缩短时直接走长度索引。
    force_range_size_alloc = true;
  }

  // 用设备总容量计算向下取整的空闲百分比。
  const int free_pct = num_free * 100 / device_size;
  uint64_t start = 0;
  /*
   * If we're running low on space switch to using the size
   * sorted B-tree (best-fit).
   */
  // 被迫缩短、最长段偏小或空闲百分比偏低时按长度找段。
  if (force_range_size_alloc ||
      max_size < range_size_alloc_threshold ||
      free_pct < range_size_alloc_free_pct) {
    do {
      // 查找足额候选中长度最小的一段。
      start = _pick_block_fits(size, unit);
      dout(20) << __func__ << " best fit=" << start << " size=" << size << dendl;
      // 有效地址包括零，只有全一哨兵表示未找到。
      if (start != uint64_t(-1ULL)) {
        break;
      }
      // try to collect smaller extents as we could fail to retrieve
      // that large block due to misaligned extents
      // 失败时减半并向下对齐，不足一个单元就停止。
      size = p2align(size >> 1, unit);
    } while (size >= unit);
  } else {
    // 空间较充裕时改按地址顺序寻找首个可用段。
    do {
      /*
       * Find the largest power of 2 block size that evenly divides the
       * requested size. This is used to try to allocate blocks with similar
       * alignment from the same area (i.e. same cursor bucket) but it does
       * not guarantee that other allocations sizes may exist in the same
       * region.
       */
      // 显式提示只使用局部游标，更新不会跨请求保存。
      uint64_t dummy_cursor = (uint64_t)hint;
      // 提示为负一才复用按请求长度最高有效位分组的游标。
      uint64_t* cursor = hint == -1 ? &lbas[cbits(size) - 1] : &dummy_cursor;
      // 从选定游标向后再回绕找段，命中会推进该游标。
      start = _pick_block_after(cursor, size, unit);
      dout(20) << __func__ << " first fit=" << start << " size=" << size << dendl;
      // 找到有效起点后保留本轮长度。
      if (start != uint64_t(-1ULL)) {
        break;
      }
      // try to collect smaller extents as we could fail to retrieve
      // that large block due to misaligned extents
      // 地址搜索失败也逐轮减半，下轮按新长度重新选游标。
      size = p2align(size >> 1, unit);
    } while (size >= unit);
  }
  // 两种策略用同一哨兵报告失败，此时尚未扣除空间。
  if (start == -1ULL) {
    return -ENOSPC;
  }

  // 确认候选后先从双索引移除，防止下一轮重复取段。
  _remove_from_tree(start, size);

  // 输出实际起点和可能缩短的长度，返回零只代表本轮成功。
  *offset = start;
  *length = size;
  return 0;
}

// 归还集合中的每个区间并恢复空闲总量。
void BtreeAllocator::_release(const interval_set<uint64_t>& release_set)
{
  // 以区间迭代器给出的起点和字节长度逐项处理。
  for (auto p = release_set.begin(); p != release_set.end(); ++p) {
    const auto offset = p.get_start();
    const auto length = p.get_len();
    // 归还范围不得延伸到设备之外。
    ceph_assert(offset + length <= uint64_t(device_size));
    ldout(cct, 10) << __func__ << std::hex
      << " offset 0x" << offset
      << " length 0x" << length
      << std::dec << dendl;
    // 统一走邻段合并，按新长度更新索引。
    _add_to_tree(offset, length);
  }
}

// 直接归还物理段列表，无需先合成区间集合。
void BtreeAllocator::_release(const PExtentVector& release_set) {
  // 各条目的设备偏移和长度分别决定归还范围。
  for (auto& e : release_set) {
    ldout(cct, 10) << __func__ << std::hex
      << " offset 0x" << e.offset
      << " length 0x" << e.length
      << std::dec << dendl;
    // 合并时已计入本段长度，外层不再累加。
    _add_to_tree(e.offset, e.length);
  }
}

// 释放两套树的节点，此处没有重置余额和查找游标。
void BtreeAllocator::_shutdown()
{
  range_size_tree.clear();
  range_tree.clear();
}

// 初始化两种选段策略共用的设备参数和切换阈值。
BtreeAllocator::BtreeAllocator(CephContext* cct,
			       int64_t device_size,
			       int64_t block_size,
			       uint64_t max_mem,
			       std::string_view name) :
  AllocatorBase(name, device_size, block_size),
  AllocatorPerf(cct, name),
  // 沿用平衡树分配器的最大连续段字节阈值配置。
  range_size_alloc_threshold(
    cct->_conf.get_val<uint64_t>("bluestore_avl_alloc_bf_threshold")),
  // 空闲百分比是独立的策略切换条件。
  range_size_alloc_free_pct(
    cct->_conf.get_val<uint64_t>("bluestore_avl_alloc_bf_free_pct")),
  // 将预算折为条目数，当前插入逻辑不据此迁出段。
  range_count_cap(max_mem / sizeof(range_seg_t)),
  cct(cct)
{}

// 公开入口委托给零预算构造方式。
BtreeAllocator::BtreeAllocator(CephContext* cct,
			       int64_t device_size,
			       int64_t block_size,
			       std::string_view name) :
  BtreeAllocator(cct, device_size, block_size, 0 /* max_mem */, name)
{}

// 析构时复用持锁的索引清理路径。
BtreeAllocator::~BtreeAllocator()
{
  shutdown();
}

// 规范化请求参数后，在同一主锁内完成多段分配。
int64_t BtreeAllocator::allocate(
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint,
  PExtentVector* extents)
{
  ldout(cct, 10) << __func__ << std::hex
                 << " want 0x" << want
                 << " unit 0x" << unit
                 << " max_alloc_size 0x" << max_alloc_size
                 << " hint 0x" << hint
                 << std::dec << dendl;
  // 非零二次幂粒度才能用于掩码对齐。
  ceph_assert(std::has_single_bit(unit));
  // 总请求须能分成整数个分配单元。
  ceph_assert(want % unit == 0);

  // 零上限表示可尝试一次领取总需求。
  if (max_alloc_size == 0) {
    max_alloc_size = want;
  }
  // 限制物理段长度字段，并向下对齐至设备块。
  if (constexpr auto cap = std::numeric_limits<decltype(bluestore_pextent_t::length)>::max();
      max_alloc_size >= cap) {
    max_alloc_size = p2align(uint64_t(cap), (uint64_t)block_size);
  }
  auto lock_wait_start = mono_clock::now();

  // 从选段到扣账独占两棵树，其他请求不能插入各轮之间。
  std::lock_guard l(lock);

  auto lock_acquired = mono_clock::now();

  // 将归一化后的单段限制和原始提示交给分轮入口。
  auto ret = _allocate(want, unit, max_alloc_size, hint, extents);

  logger->tinc_with_max(
      l_bluestore_allocator_alloc_process_lat,
      mono_clock::now() - lock_acquired);
  logger->tinc_with_max(
      l_bluestore_allocator_lock_wait_lat,
      lock_acquired - lock_wait_start);

  // 返回累计字节数或负错误码，离开作用域释放主锁。
  return ret;
}

// 把允许复用的区间批量交回分配器。
void BtreeAllocator::release(const interval_set<uint64_t>& release_set) {
  // 一次取锁完成整组归还，避免分配看到合并中的树。
  std::lock_guard l(lock);
  _release(release_set);
}

// 查询当前可分配字节数。
uint64_t BtreeAllocator::get_free()
{
  // 与切分和合并共用主锁，读取更新完成后的余额。
  std::lock_guard l(lock);
  return num_free;
}

// 根据空闲块和区间数计算碎片率。
double BtreeAllocator::get_fragmentation()
{
  // 在同一临界区读取段数和余额，避免分子分母来自两次更新。
  std::lock_guard l(lock);
  return _get_fragmentation();
}

void BtreeAllocator::dump()
{
  std::lock_guard l(lock);
  _dump();
}

void BtreeAllocator::_dump() const
{
  ldout(cct, 0) << __func__ << " range_tree: " << dendl;
  for (auto& rs : range_tree) {
    ldout(cct, 0) << std::hex
      << "0x" << rs.first << "~" << rs.second
      << std::dec
      << dendl;
  }

  ldout(cct, 0) << __func__ << " range_size_tree: " << dendl;
  for (auto& rs : range_size_tree) {
    ldout(cct, 0) << std::hex
      << "0x" << rs.size << "@" << rs.start
      << std::dec
      << dendl;
  }
}

// 依次向调用方报告每段空闲空间。
void BtreeAllocator::foreach(std::function<void(uint64_t offset, uint64_t length)> notify)
{
  // 回调在主锁内执行，不可重入同一把锁。
  std::lock_guard l(lock);
  // 地址树自然按起点递增，终点减起点得到回调长度。
  for (auto& rs : range_tree) {
    notify(rs.first, rs.second - rs.first);
  }
}

// 在半开窗口中分页查询空闲段，不改变分配状态。
uint64_t BtreeAllocator::get_free_extents(
  uint64_t range_begin,
  uint64_t range_end,
  size_t max_count,
  free_extent_vector_t* out)
{
  // 查询右界不能在左界之前。
  ceph_assert(range_begin <= range_end);
  // 空窗口立即返回终点。
  if (range_begin == range_end) {
    return range_end;
  }

  // 扫描期间固定地址树，避免切分使迭代器失效。
  std::lock_guard l(lock);
  // lower_bound gives first segment with start >= range_begin.
  // The previous segment may start before range_begin but extend into the range.
  // 从首个起点达到左界的条目开始定位。
  auto it = range_tree.lower_bound(range_begin);
  // 前驱可能从窗口外延伸到窗口内。
  if (it != range_tree.begin()) {
    auto prev = std::prev(it);
    // 仅当前驱越过左界时回退。
    if (prev->second > range_begin) {
      it = prev;
    }
  }
  size_t n = 0;
  // 数量减一后按末下标比较，零回绕表示不限制条目数。
  max_count--;  // if 0, wraps to SIZE_MAX so n <= max_count is always true (unbounded)
  // 达到窗口末端、树尾或条目上限时停止。
  while (it != range_tree.end() && it->first < range_end &&
         (n <= max_count)) {
    // 只输出与窗口重叠的部分，左右都可能被裁剪。
    uint64_t lo = std::max(it->first, range_begin);
    uint64_t hi = std::min(it->second, range_end);
    out->emplace_back(lo, hi - lo);
    ++it;
    ++n;
  }
  // 已无窗口内候选就返回查询终点。
  if (it == range_tree.end() || it->first >= range_end) {
    return range_end;
  }
  // Stopped on the count cap: resume from the next, not-yet-emitted extent.
  // 因配额停止时返回下一未读段的起点。
  return it->first;
}

// 恢复已知空闲段并与现有记录合并。
void BtreeAllocator::init_add_free(uint64_t offset, uint64_t length)
{
  // 空段无需插入任何索引。
  if (!length)
    return;
  // 取锁后检查设备边界，并保持到双索引更新结束。
  std::lock_guard l(lock);
  ceph_assert(offset + length <= uint64_t(device_size));
  ldout(cct, 10) << __func__ << std::hex
                 << " offset 0x" << offset
                 << " length 0x" << length
                 << std::dec << dendl;
  // 与正常释放共用邻段合并和计账路径。
  _add_to_tree(offset, length);
}

// 初始化时扣除保留区或已知占用区间。
void BtreeAllocator::init_rm_free(uint64_t offset, uint64_t length)
{
  // 零长度跳过严格删除。
  if (!length)
    return;
  // 持锁核对设备边界，避免与普通分配交错。
  std::lock_guard l(lock);
  ceph_assert(offset + length <= uint64_t(device_size));
  ldout(cct, 10) << __func__ << std::hex
                 << " offset 0x" << offset
                 << " length 0x" << length
                 << std::dec << dendl;
  // 要求一个现有空闲段覆盖整个待扣范围。
  _remove_from_tree(offset, length);
}

// 停用时串行释放树节点。
void BtreeAllocator::shutdown()
{
  // 等待正在查找或修改索引的操作离开临界区。
  std::lock_guard l(lock);
  _shutdown();
}
