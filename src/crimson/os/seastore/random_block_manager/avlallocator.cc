// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

//
#include "avlallocator.h"
#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

// 挂载恢复时直接按已有物理地址标记占用。
void AvlAllocator::mark_extent_used(rbm_abs_addr addr, size_t size) 
{
  LOG_PREFIX(AvlAllocator::mark_extent_used);
  DEBUG("addr: {}, size: {}, avail: {}", addr, size, available_size);
  // 只扣空闲空间，已存活的区间无需进入预留集合。
  _remove_from_tree(addr, size);
}

// 管理器传入日志之后的数据区，初始视为整段空闲。
void AvlAllocator::init(rbm_abs_addr addr, size_t size, size_t b_size) 
{
  LOG_PREFIX(AvlAllocator::init);
  DEBUG("addr: {}, size: {}", addr, size);
  // 将起点加字节数转换成半开区间的尾后地址。
  auto r = new extent_range_t{ addr, addr + size };
  // 同一节点先按地址入树，再按长度入树。
  extent_tree.insert(*r);
  extent_size_tree.insert(*r);
  // 初始化直接赋总量，后续增减由长度索引维护。
  available_size = size;
  // 保存块粒度用于分配时核对对齐。
  block_size = b_size;
  // 保留原始容量与基址，空闲量变化不影响管理区末端。
  total_size = size;
  base_addr = addr;
}

// 从一段完整覆盖目标的空洞中切走指定字节。
void AvlAllocator::_remove_from_tree(rbm_abs_addr start, rbm_abs_addr size)
{
  LOG_PREFIX(AvlAllocator::_remove_from_tree);
  // 右侧剩余部分从目标的尾后地址开始。
  rbm_abs_addr end = start + size;

  // 空区间不能参与相交查找，总空闲量也必须够扣。
  ceph_assert(size != 0);
  ceph_assert(size <= available_size);

  // 地址比较器把相交视作等价，命中后仍需核实两端。
  auto rs = extent_tree.find(extent_range_t{start, end}, extent_tree.key_comp());
  DEBUG("rs start: {}, rs end: {}", rs->start, rs->end);
  // 跨越已占用间隙的请求不能靠多个空洞拼成一次删除。
  ceph_assert(rs != extent_tree.end());
  ceph_assert(rs->start <= start);
  ceph_assert(rs->end >= end);

  // 分别判断切口两边是否还留有空闲字节。
  bool left_over = (rs->start != start);
  bool right_over = (rs->end != end);

  // 节点即将销毁，先复制两端供重建使用。
  auto range = extent_range_t{rs->start, rs->end};
  // 先从长度树扣掉原段全长，避免留下指向已释放节点的挂钩。
  _extent_size_tree_rm(*rs);
  // 删除后返回的后继是残段在地址树中的插入位置。
  auto insert_pos = extent_tree.erase_and_dispose(rs, dispose_rs{});

  // 从中间切出目标会产生两个互不相接的残段。
  if (left_over && right_over) {
    auto prange = new extent_range_t(range);
    // 截短左段前保留原上界，供右段沿用。
    auto old_right_end = prange->end;
    prange->end = start;

    // 跳过被取走的字节，从切口末端重建右段。
    auto r = new extent_range_t{end, old_right_end};
    // 先把右段插到后继之前，再以它为位置插入左段。
    insert_pos = extent_tree.insert_before(insert_pos, *r);
    extent_tree.insert_before(insert_pos, *prange);
    // 两个残段分别加回，净减少量恰好是请求长度。
    _extent_size_tree_try_insert(*r);
    _extent_size_tree_try_insert(*prange);
  // 切走原段尾部时只保留前缀。
  } else if (left_over) {
    auto prange = new extent_range_t(range);
    // 新的尾后地址必须落在块边界。
    assert(is_aligned(start, block_size));
    prange->end = start;
    // 恢复前缀的地址位置并按缩短后的长度记账。
    extent_tree.insert_before(insert_pos, *prange);
    _extent_size_tree_try_insert(*prange);
  // 切走头部只留下后缀，整段取尽则无需重新插入。
  } else if (right_over) {
    auto prange = new extent_range_t(range);
    // 后缀首地址要能作为下一次分配起点。
    assert(is_aligned(end, block_size));
    prange->start = end;
    // 后缀仍位于原后继之前，按剩余长度加回容量。
    extent_tree.insert_before(insert_pos, *prange);
    _extent_size_tree_try_insert(*prange);
  }
}

// 连续请求按长度找能完整容纳它的最短空洞。
rbm_abs_addr AvlAllocator::find_block(size_t size)
{
  const auto comp = extent_size_tree.key_comp();
  // 用数据区基址作次键，等长候选从最低地址开始。
  auto iter = extent_size_tree.lower_bound(
    extent_range_t{base_addr, base_addr + size}, comp);
  // 沿长度递增方向核实候选，无需拼接碎片。
  for (; iter != extent_size_tree.end(); ++iter) {
    assert(is_aligned(iter->start, block_size));
    rbm_abs_addr off = iter->start;
    // 从洞首分配，只有尾后地址未越界才返回。
    if (off + size <= iter->end) {
      return off;
    } 
  }
  // 没有足够长的单段时用管理区末端表示失败。
  return get_end();
}

// 多段请求优先尝试提示附近的空洞，允许本轮只取部分字节。
extent_len_t AvlAllocator::find_block(
  size_t size,
  rbm_abs_addr &start)
{
  uint64_t max_size = 0;
  // 长度树最后一个节点提供全局最大连续长度。
  auto p = extent_size_tree.rbegin();
  // 空树时保留零值，后面的断言要求调用方已检查余量。
  if (p != extent_size_tree.rend()) {
    max_size = p->end - p->start;
  }
  const auto compare = extent_tree.key_comp();
  // 下界比较用候选末端与提示起点，跳过完全位于提示之前的空洞。
  auto rs = extent_tree.lower_bound(extent_range_t{start, size}, compare);
  // 只尝试地址下界这一段，放不下就转到长度索引。
  if (rs != extent_tree.end()) {
    // 提示落在洞内时仍从洞首取，实际地址可以小于提示。
    uint64_t offset = rs->start;
    // 完整放得下就回填起点并返回本轮所需长度。
    if (offset + size <= rs->end) {
      start = offset;
      return size;
    }
  }

  // 尚有未满足的请求时，至少应存在一个非空空洞。
  assert(max_size);
  // 最长段也不超过需求时整段取走，余量交给下一轮。
  if (max_size <= size) {
    start = p->start;
    return max_size;
  }

  // 存在更长的段时改用最小适配，避免直接消耗最大洞。
  const auto comp = extent_size_tree.key_comp();
  auto iter = extent_size_tree.lower_bound(
    extent_range_t{base_addr, base_addr + size}, comp);
  // 已知最大长度足够，查找失败或边界不对齐都违反索引约束。
  ceph_assert(iter != extent_size_tree.end());
  ceph_assert(is_aligned(iter->start, block_size));
  ceph_assert(size <= iter->length());
  // 输出选中段首，本轮只消耗请求的字节数。
  start = iter->start;
  return size;
}


// 归还范围必须尚未空闲，这里只合并相接的邻居。
void AvlAllocator::_add_to_tree(rbm_abs_addr start, rbm_abs_addr size)
{
  LOG_PREFIX(AvlAllocator::_add_to_tree);
  // 零长度没有可归还的块。
  ceph_assert(size != 0);
  DEBUG("addr: {}, size: {}", start, size);

  rbm_abs_addr end = start + size;

  // 找到起点不早于归还范围末端的右邻。
  auto rs_after = extent_tree.upper_bound(extent_range_t{start, end},
					 extent_tree.key_comp());

  auto rs_before = extent_tree.end();
  // 只有右邻位置之前还有节点时才可回退一步。
  if (rs_after != extent_tree.begin()) {
    rs_before = std::prev(rs_after);
  }

  // 两端恰好相接才合并，不能跨过仍在使用的字节。
  bool merge_before = (rs_before != extent_tree.end() && rs_before->end == start);
  bool merge_after = (rs_after != extent_tree.end() && rs_after->start == end);

  // 归还范围填平中间缺口，左右两洞合成一段。
  if (merge_before && merge_after) {
    auto range = new extent_range_t{rs_before->start, rs_after->end};
    // 先扣除两段已有空闲量，避免新段重复计算邻居。
    _extent_size_tree_rm(*rs_before);
    _extent_size_tree_rm(*rs_after);
    // 顺次摘除旧节点，第二次删除留下合并段的后继。
    rs_after = extent_tree.erase_and_dispose(rs_before, dispose_rs{});
    auto insert_pos = extent_tree.erase_and_dispose(rs_after, dispose_rs{});
    // 按完整新长度记账并恢复地址顺序。
    _extent_size_tree_try_insert(*range);
    extent_tree.insert_before(insert_pos, *range);
  // 仅左侧相接时沿用左邻起点并延长其末端。
  } else if (merge_before) {
    auto range = new extent_range_t{rs_before->start, end};
    // 用扩展后的长度替换左邻原来的计数。
    _extent_size_tree_rm(*rs_before);
    _extent_size_tree_try_insert(*range);
    // 销毁左邻后把新节点放回同一位置。
    auto insert_pos = extent_tree.erase_and_dispose(rs_before, dispose_rs{});
    extent_tree.insert_before(insert_pos, *range);
  // 仅右侧相接时向低地址扩展右邻。
  } else if (merge_after) {
    auto range = new extent_range_t{start, rs_after->end};
    // 右邻原有容量已计入，只净增归还长度。
    _extent_size_tree_rm(*rs_after);
    _extent_size_tree_try_insert(*range);
    // 替换地址节点以反映改变后的起点。
    auto insert_pos = extent_tree.erase_and_dispose(rs_after, dispose_rs{});
    extent_tree.insert_before(insert_pos, *range);
  } else {
    // 两边都不相接，新增独立空洞并计入容量。
    auto r = new extent_range_t{start, end};
    extent_tree.insert(*r);
    _extent_size_tree_try_insert(*r);
  }
}

// 单段分配只有整段成功和无结果两种返回。
std::optional<interval_set<rbm_abs_addr>> AvlAllocator::alloc_extent(
  size_t size)
{
  LOG_PREFIX(AvlAllocator::alloc_extent);
  // 总量不足时在改树前拒绝。
  if (available_size < size) {
    return std::nullopt;
  }
  // 没有空闲节点时不再查找。
  if (extent_size_tree.empty()) {
    return std::nullopt;
  }
  // 非空请求必须按块对齐且不超过一次选段上限。
  ceph_assert(size > 0);
  ceph_assert(is_aligned(size, block_size));
  ceph_assert(size <= max_alloc_size);

  interval_set<rbm_abs_addr> result;

  // 用返回长度区分成功与失败，地址零本身不表示失败。
  auto try_to_alloc_block = [this, &result, FNAME] (uint64_t alloc_size) -> uint64_t
  {
    // 先只读选址，避免连续空间不足时留下部分扣账。
    rbm_abs_addr start = find_block(alloc_size);
    // 排除尾后哨兵后才从两棵树移除目标。
    if (start != get_end()) {
      _remove_from_tree(start, alloc_size);
      DEBUG("allocate addr: {}, allocate size: {}, available size: {}",
	start, alloc_size, available_size);
      // 结果保存起点和长度，第二项不存尾后地址。
      result.insert(start, alloc_size);
      return alloc_size;
    }
    return 0;
  };
  
  // 只尝试一次完整请求，碎片过多时即使总量足够也可能失败。
  rbm_abs_addr ret = try_to_alloc_block(size);
  if (ret == 0) {
    return std::nullopt;
  }

  // 成功结果应恰好含一个连续段。
  assert(!result.empty());
  assert(result.num_intervals() == 1);
  // 在交出地址之前按需登记预留。
  for (auto p : result) {
    DEBUG("result start: {}, end: {}", p.first, p.first + p.second);
    // 详细模式检查该段尚未被完整登记。
    if (detailed) {
      assert(!reserved_extent_tracker.contains(p.first, p.second));
      reserved_extent_tracker.insert(p.first, p.second);
    }
  }
  return result;
}

// 多段分配先核对总量，再循环扣除空洞直至凑齐。
std::optional<interval_set<rbm_abs_addr>> AvlAllocator::alloc_extents(
  size_t size, rbm_abs_addr hint)
{
  LOG_PREFIX(AvlAllocator::alloc_extents);
  // 总量不足时直接失败，循环内没有部分分配回滚路径。
  if (available_size < size) {
    return std::nullopt;
  }
  // 空树无法提供首轮候选。
  if (extent_size_tree.empty()) {
    return std::nullopt;
  }
  // 请求整体须为正且按块对齐，单轮上限在循环内应用。
  ceph_assert(size > 0);
  ceph_assert(is_aligned(size, block_size));

  interval_set<rbm_abs_addr> result;

  auto try_to_alloc_block = [this, hint, &result, FNAME] (uint64_t alloc_size)
  {
    // 第一轮用调用方提示，后续沿用上轮回填的实际起点。
    rbm_abs_addr start = hint;
    // 每轮按实际取得的字节数推进，允许选中比目标小的碎片。
    while (alloc_size) {
      // 同时限制单轮大小和剩余需求。
      extent_len_t len = find_block(std::min(max_alloc_size, alloc_size), start);
      // 零长度会使循环无法推进，视为索引状态异常。
      ceph_assert(len);
      // 立即扣掉已选范围，下一轮不能再次选中。
      _remove_from_tree(start, len);
      DEBUG("allocate addr: {}, allocate size: {}, available size: {}",
	start, len, available_size);
      // 区间集合会合并相接结果，返回段数可能少于选址次数。
      result.insert(start, len);
      // 只减本轮实际取得的长度。
      alloc_size -= len;
    }
    return 0;
  };
  
  // 结果通过引用累积，循环退出时全部字节已从空闲树扣除。
  try_to_alloc_block(size);

  assert(!result.empty());
  // 遍历合并后的区间登记最终交付范围。
  for (auto p : result) {
    DEBUG("result start: {}, end: {}", p.first, p.first + p.second);
    // 只有详细模式记录待提交状态。
    if (detailed) {
      assert(!reserved_extent_tracker.contains(p.first, p.second));
      reserved_extent_tracker.insert(p.first, p.second);
    }
  }
  return result;
}

// 撤销预留和回收已分配区间共用归还入口。
void AvlAllocator::free_extent(rbm_abs_addr addr, size_t size)
{
  // 已初始化且仍有占用才允许归还。
  assert(total_size);
  assert(total_size > available_size);
  // 先恢复空闲索引和可用容量。
  _add_to_tree(addr, size);
  // 若归还的是尚未确认的范围，同时撤掉预留标记。
  if (detailed && reserved_extent_tracker.contains(addr, size)) {
    reserved_extent_tracker.erase(addr, size);
  }
}

// 查询整个范围是否可用，部分重叠不算空闲。
bool AvlAllocator::is_free_extent(rbm_abs_addr start, size_t size)
{
  rbm_abs_addr end = start + size;
  ceph_assert(size != 0);
  // 管理区之外的字节不能由该分配器提供。
  if (start < base_addr || get_end() < end) {
    return false;
  }

  // 先用相交关系定位，再核实命中段完整包含查询范围。
  auto rs = extent_tree.find(extent_range_t{start, end}, extent_tree.key_comp());
  if (rs != extent_tree.end() && rs->start <= start && rs->end >= end) {
    return true;
  }
  // 未命中或只覆盖部分字节都返回否。
  return false;
}
}
