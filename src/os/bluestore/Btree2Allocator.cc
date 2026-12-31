// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Btree2Allocator.h"

#include <limits>

#include "common/debug.h"

#define dout_context (get_context())
#define dout_subsys ceph_subsys_bluestore
#undef  dout_prefix
#define dout_prefix *_dout << (std::string(this->get_type()) + "::").c_str()

/*
 * class Btree2Allocator
 *
 *
 */
// 为长度索引中的区间对象登记内存池。
MEMPOOL_DEFINE_OBJECT_FACTORY(Btree2Allocator::range_seg_t, btree2_range_seg_t, bluestore_alloc);

// 建立设备几何信息和分桶策略，初始没有可分配范围。
Btree2Allocator::Btree2Allocator(CephContext* _cct,
  int64_t device_size,
  int64_t block_size,
  uint64_t max_mem,
  double _rweight_factor,
  bool with_cache,
  std::string_view name) :
    AllocatorBase(name, device_size, block_size),
    AllocatorPerf(_cct, name),
    myTraits(RANGE_SIZE_BUCKET_COUNT),
    cct(_cct),
    // 字节预算折成段条目数，后续按双索引估算占用。
    range_count_cap(max_mem / sizeof(range_seg_t))
{
  // 先设定大段侧的倍率，供跨桶选择方向。
  set_weight_factor(_rweight_factor);
  // 只在启用快路径时分配独立缓存。
  if (with_cache) {
    cache = new OpportunisticExtentCache();
  }
  // 预建全部长度桶，之后可直接按桶号访问。
  range_size_set.resize(myTraits.num_buckets);
}

// 恢复空闲空间时绕过缓存，便于后续按位置扣除保留区。
void Btree2Allocator::init_add_free(uint64_t offset, uint64_t length)
{
  ldout(cct, 10) << __func__ << std::hex
    << " offset 0x" << offset
    << " length 0x" << length
    << std::dec << dendl;
  // 空区间无需进入要求正长度的合并路径。
  if (!length)
    return;
  // 在同一临界区内检查边界并更新地址树和长度桶。
  std::lock_guard l(lock);
  // 恢复记录的排他终点不得越过设备。
  ceph_assert(offset + length <= uint64_t(device_size));
  // 虚调用允许混合层先吸收位图中的相邻空闲段。
  _add_to_tree(offset, length);
}

// 初始化时从已知空闲段中排除占用区域。
void Btree2Allocator::init_rm_free(uint64_t offset, uint64_t length)
{
  ldout(cct, 10) << __func__ << std::hex
    << " offset 0x" << offset
    << " length 0x" << length
    << std::dec << dendl;
  // 零长度不触发严格删除的存在性断言。
  if (!length)
    return;
  // 持锁直到原段拆分并重新记账，防止分配取得同一范围。
  std::lock_guard l(lock);
  // 越界的初始化记录属于调用方错误。
  ceph_assert(offset + length <= uint64_t(device_size));
  // 要求整段在树中，跨层扣除由混合实现覆盖。
  _remove_from_tree(offset, length);
}

// 先试整段缓存，未命中再持主锁分轮找空间。
int64_t Btree2Allocator::allocate(
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint, // unused and likely unneeded
  PExtentVector* extents)
{
  ldout(cct, 10) << __func__ << std::hex
    << " want 0x" << want
    << " unit 0x" << unit
    << " max_alloc_size 0x" << max_alloc_size
    << " hint 0x" << hint
    << std::dec << dendl;
  // 分配粒度必须是非零的二次幂。
  ceph_assert(std::has_single_bit(unit));
  // 请求量必须能拆成整数个分配单元。
  ceph_assert(want % unit == 0);

  // 上限为零表示允许一次取完整个请求。
  if (max_alloc_size == 0) {
    max_alloc_size = want;
  }
  // 物理段长度字段有限，达到上界时向下对齐到设备块。
  if (constexpr auto cap = std::numeric_limits<decltype(bluestore_pextent_t::length)>::max();
    max_alloc_size >= cap) {
    max_alloc_size = p2align(uint64_t(cap), (uint64_t)block_size);
  }
  uint64_t cached_chunk_offs = 0;
  auto fast_alloc_start = mono_clock::now();
  // 快路径直接按总需求查缓存，不经过分轮的单段上限。
  if (cache && cache->try_get(&cached_chunk_offs, want)) {
    // 命中段已离开缓存，只扣原子余额，无需修改树。
    num_free -= want;
    // 将设备偏移和请求长度追加到调用方已有结果之后。
    extents->emplace_back(cached_chunk_offs, want);
    logger->tinc_with_max(
        l_bluestore_allocator_nolock_process_lat,
        mono_clock::now() - fast_alloc_start);
    // 整笔已满足，不再竞争主锁。
    return want;
  }
  auto lock_wait_start = mono_clock::now();

  // 将候选查找与删除置于同一主锁下，防止并发重复领取。
  std::lock_guard l(lock);

  auto lock_acquired = mono_clock::now();

  // 由内部循环累计树和缓存实际交付的字节数。
  auto ret = _allocate(want, unit, max_alloc_size, hint, extents);

  logger->tinc_with_max(
      l_bluestore_allocator_alloc_process_lat,
      mono_clock::now() - lock_acquired);
  logger->tinc_with_max(
      l_bluestore_allocator_lock_wait_lat,
      lock_acquired - lock_wait_start);

  // 保留短分配结果，让要求足额的调用方决定是否归还。
  return ret;
}

// 归还已允许复用的区间，此处不等待设备写入或丢弃完成。
void Btree2Allocator::release(const release_set_t& release_set)
{
  // 无缓存或条目达到数组容量时，整批直接走主树。
  if (!cache || release_set.num_intervals() >= pextent_array_size) {
    // 一次取锁完成整批合并，避免逐段重复加锁。
    std::lock_guard l(lock);
    _release(release_set);
    return;
  }
  // 数组借用输入条目，只暂存未能放入缓存的部分。
  PExtentArray to_release;
  size_t count = 0;
  auto p = release_set.begin();
  // 逐段尝试缓存，成功项无需再次进入树。
  while (p != release_set.end()) {
    if (cache->try_put(p.get_start(), p.get_len())) {
      // 缓存与主树共用余额，命中后立即计入空闲字节。
      num_free += p.get_len();
    } else {
      // 保留原条目的地址以便稍后统一合并。
      to_release[count++] = &*p;
    }
    ++p;
  }
  // 全部缓存成功时跳过主锁。
  if (count > 0) {
    // 锁内只接收失败项，避免重复计入已缓存的区间。
    std::lock_guard l(lock);
    _release(count, &to_release.at(0));
  }
}

// 将地址树与缓存的空闲记录按起点归并，返回续扫游标。
uint64_t Btree2Allocator::get_free_extents(
  uint64_t range_begin,
  uint64_t range_end,
  size_t max_count,
  free_extent_vector_t* out)
{
  // 窗口为半开区间，反向范围无效。
  ceph_assert(range_begin <= range_end);
  // 空窗口已扫描完毕，不向输出追加条目。
  if (range_begin == range_end) {
    return range_end;
  }
  // 固定地址树的迭代位置，缓存快路径仍由缓存自身的锁协调。
  std::lock_guard l(lock);

  // Extents released via the fast path (see release()) sit in 'cache'
  // rather than range_tree until they're reused or evicted. They must be
  // folded in here too, same as _foreach() already does via cache->foreach,
  // otherwise a foreach_interruptible() walk driven by get_free_extents()
  // would silently skip whatever free space currently lives in the cache.
  // The cache is small and bounded (<= 256 entries), so collecting it
  // wholesale on every call is cheap; entries are non-overlapping, so a
  // simple offset-sorted merge with the range_tree scan below is safe.
  // 缓存按长度组织，先复制相关条目再按地址排序。
  std::vector<std::pair<uint64_t, uint64_t>> cached;
  // 未启用缓存时只需遍历地址树。
  if (cache) {
    // Bounded at 256 (BUCKET_COUNT * EXTENTS_PER_BUCKET, see
    // AllocatorBase::OpportunisticExtentCache)
    cached.reserve(256);
    // 缓存独占遍历期间复制值，退出后不再引用桶内对象。
    cache->foreach([&](uint64_t offset, uint64_t length) {
      // 只保留有正长度交集的段，两端相接不算重叠。
      if (offset < range_end && offset + length > range_begin) {
        cached.emplace_back(offset, length);
      }
    });
    // 按起点排序后可用单向游标与地址树合并。
    std::sort(cached.begin(), cached.end());
  }

  // 先找起点不小于窗口左端的第一段。
  auto it = range_tree.lower_bound(range_begin);
  // An extent whose start < range_begin may still span into the window.
  // 前驱可能从窗口外延伸进来。
  if (it != range_tree.begin()) {
    auto prev = std::prev(it);
    // 前驱终点越过左界才需要回退。
    if (prev->second > range_begin) {
      it = prev;
    }
  }
  // 分开记录本次输出数和缓存读取位置。
  size_t n = 0;
  size_t ci = 0;
  // 把数量限制变为最后一个允许的下标，零回绕表示不限。
  max_count--; // if 0, wraps to SIZE_MAX so n <= max_count is always true (unbounded)
  // 两路至少一路尚有段且未耗尽配额时继续。
  while (((it != range_tree.end() && it->first < range_end) || ci < cached.size()) &&
         (n <= max_count)) {
    // 每轮只消费起点较小的一路，起点相同先取树。
    bool take_tree = (it != range_tree.end() && it->first < range_end) &&
      (ci >= cached.size() || it->first <= cached[ci].first);
    uint64_t start, end;
    // 地址树直接存储排他终点。
    if (take_tree) {
      start = it->first;
      end = it->second;
      ++it;
    } else {
      // 缓存存的是长度，需先还原终点。
      start = cached[ci].first;
      end = cached[ci].first + cached[ci].second;
      ++ci;
    }
    // 按查询窗口裁剪两端，输出仍采用偏移和长度。
    uint64_t lo = std::max(start, range_begin);
    uint64_t hi = std::min(end, range_end);
    out->emplace_back(lo, hi - lo);
    ++n;
  }

  // 默认已到窗口末尾，若有剩余则取两路最早的未读地址。
  uint64_t cursor = range_end;
  // 数量截断时保留树中尚未输出的起点。
  if (it != range_tree.end() && it->first < range_end) {
    cursor = std::min(cursor, it->first);
  }
  // 缓存剩余段可能排在树游标之前。
  if (ci < cached.size()) {
    cursor = std::min(cursor, cached[ci].first);
  }
  return cursor;
}

// 停用分配器时释放索引资源，此路径没有重建空闲计数。
void Btree2Allocator::_shutdown()
{
  // 清空指针使后续析构再次清理时不会重复释放。
  if (cache) {
    delete cache;
    cache = nullptr;
  }
  // 各桶保存独立段键，清理地址树不会自动清掉这些键。
  for (auto& tree : range_size_set) {
    tree.clear();
  }
  // 最后丢弃按地址组织的全部空闲记录。
  range_tree.clear();
}

void Btree2Allocator::_dump(bool full) const
{
  if (full) {
    ldout(cct, 0) << " >>>range_tree: " << dendl;
    for (auto& rs : range_tree) {
      ldout(cct, 0) << std::hex
        << "0x" << rs.first << "~" << (rs.second - rs.first)
        << std::dec
        << dendl;
    }
    ldout(cct, 0) << " >>>range_size_trees: " << dendl;
    size_t i = 0;
    for (auto& rs_tree : range_size_set) {
      ldout(cct, 0) << " >>>bucket[" << i << "]" << dendl;
      ++i;
      for (auto& rs : rs_tree)
        ldout(cct, 0) << std::hex
          << "0x" << rs.start << "~" << (rs.end - rs.start)
          << std::dec << dendl;
    }
    if (cache) {
      ldout(cct, 0) << " >>>cache: " << dendl;
      auto cb = [&](uint64_t offset, uint64_t length) {
        ldout(cct, 0) << std::hex
          << "0x" << offset << "~" << length
          << std::dec << dendl;
      };
      cache->foreach(cb);
    }
    ldout(cct, 0) << " >>>>>>>>>>>" << dendl;
  }
  if (cache) {
    ldout(cct, 0) << " >>>cache stats: " << dendl;
    ldout(cct, 0) << " hits: " << cache->get_hit_count() << dendl;
  }
}

// 向调用方同步枚举两种存储中的空闲范围。
void Btree2Allocator::_foreach(
  std::function<void(uint64_t offset, uint64_t length)> notify)
{
  // 地址树按起点有序，回调需要的是长度而非右端点。
  for (auto& rs : range_tree) {
    notify(rs.first, rs.second - rs.first);
  }
  // 缓存段未入树，须另行枚举才能覆盖全部空闲空间。
  if (cache) {
    cache->foreach(notify);
  }
}

// 累加本次调用的分配量，保留调用前向量中的条目。
int64_t Btree2Allocator::_allocate(
  uint64_t want,
  uint64_t unit,
  uint64_t max_alloc_size,
  int64_t  hint, // unused and likely unneeded
  PExtentVector* extents)
{
  uint64_t allocated = 0;
  // 每轮只请求尚缺的字节，直到足额或本轮失败。
  while (allocated < want) {
    // 同时受剩余需求和单个物理段长度上限约束。
    auto want_now = std::min(max_alloc_size, want - allocated);
    // 整笔请求已在外层试过缓存，拆小后才有新的匹配机会。
    if (cache && want_now != want) {
      uint64_t cached_chunk_offs = 0;
      // 命中子请求后扣账并直接进入下一轮。
      if (cache->try_get(&cached_chunk_offs, want_now)) {
        num_free -= want_now;
        extents->emplace_back(cached_chunk_offs, want_now);
        allocated += want_now;
        continue;
      }
    }
    // 按本轮需求定位首选桶，允许实际返回较短的段。
    size_t bucket0 = myTraits._get_bucket(want_now);
    int64_t r = __allocate(bucket0, want_now,
      unit, extents);
    // 本轮无可用段就停止，前面成功的轮次不在这里撤销。
    if (r < 0) {
      // Allocation failed.
      break;
    }
    // 按实际取得量推进，避免把短段当成整轮需求。
    allocated += r;
  }
  // 只要此前取得过空间就返回正数，零进展才报空间不足。
  return allocated ? allocated : -ENOSPC;
}

// 持锁归还整个区间集合，逐段校验设备边界。
void Btree2Allocator::_release(const release_set_t& release_set)
{
  // 迭代器给出起点和字节长度，集合中的每个区间只归还一次。
  for (auto p = release_set.begin(); p != release_set.end(); ++p) {
    const auto offset = p.get_start();
    const auto length = p.get_len();
    // 防止把设备末端以外的地址纳入空闲树。
    ceph_assert(offset + length <= uint64_t(device_size));
    ldout(cct, 10) << __func__ << std::hex
      << " offset 0x" << offset
      << " length 0x" << length
      << std::dec << dendl;
    // 进入可由混合层扩展的邻段合并路径。
    _add_to_tree(offset, length);
  }
}

// 允许混合层回滚直接交回物理段向量。
void Btree2Allocator::_release(const PExtentVector& release_set)
{
  // 按向量中的实际段逐一归还，不要求预先排成地址顺序。
  for (auto& e : release_set) {
    ldout(cct, 10) << __func__ << std::hex
      << " offset 0x" << e.offset
      << " length 0x" << e.length
      << std::dec << dendl;
    // 重新参与合并和溢出判断，恢复相应空闲量。
    _add_to_tree(e.offset, e.length);
  }
}

// 批量接收缓存未能保存的区间。
void Btree2Allocator::_release(size_t count, const release_set_entry_t** to_release)
{
  // 只访问已填充的指针，数组剩余位置未初始化。
  for (size_t i = 0; i < count; i++) {
    auto* e = to_release[i];
    ldout(cct, 10) << __func__ << std::hex
      << " offset 0x" << e->first
      << " length 0x" << e->second
      << std::dec << dendl;
    // 集合条目的第二个值是长度，直接交给合并入口。
    _add_to_tree(e->first, e->second);
  }
}

// 把归还区间与地址连续的左右邻段合成一个新键。
void Btree2Allocator::_add_to_tree(uint64_t start, uint64_t size)
{
  // 空段不能参与长度分桶。
  ceph_assert(size != 0);

  // 先算出排他终点，用它判断右邻是否紧接。
  uint64_t end = start + size;

  // Make sure we don't overlap with either of our neighbors
  // 查找起点严格靠后的第一段，再据此定位左邻。
  auto rt_p_after = range_tree.upper_bound(start);
  auto rt_p_before = range_tree.end();
  // 位于树首时没有前驱，保留尾迭代器作哨兵。
  if (rt_p_after != range_tree.begin()) {
    rt_p_before = std::prev(rt_p_after);
  }
  // 左邻终点等于本段起点才能向左合并。
  bool merge_before = (rt_p_before != range_tree.end() && rt_p_before->second == start);
  // 右邻起点等于本段终点才能向右合并。
  bool merge_after = (rt_p_after != range_tree.end() && rt_p_after->first == end);

  range_seg_t rs(start, end);
  // 新段填平两邻之间的空隙，合并后只保留最外侧端点。
  if (merge_before && merge_after) {
    rs = range_seg_t{ rt_p_before->first, rt_p_after->second};
    // 先撤销两个旧长度键及其记账，随后整段重新入桶。
    _range_size_tree_rm(range_seg_t{ rt_p_before->first, rt_p_before->second });
    _range_size_tree_rm(range_seg_t{ rt_p_after->first, rt_p_after->second });
    // 擦除可能使旧迭代器失效，连续使用返回的后继。
    rt_p_after = range_tree.erase(rt_p_before);
    rt_p_after = range_tree.erase(rt_p_after);
  } else if (merge_before) {
    // 仅左侧连续时保留左邻起点，延长到本段终点。
    rs = range_seg_t(rt_p_before->first, end);
    // 旧段长度已改变，需从两套索引同时移除。
    _range_size_tree_rm(range_seg_t{ rt_p_before->first, rt_p_before->second });
    rt_p_after = range_tree.erase(rt_p_before);
  } else if (merge_after) {
    // 仅右侧连续时把右邻起点前移到归还位置。
    rs = range_seg_t(start, rt_p_after->second);
    // 右邻原地址键和原长度键都将失效。
    _range_size_tree_rm(range_seg_t{ rt_p_after->first, rt_p_after->second });
    rt_p_after = range_tree.erase(rt_p_after);
  }
  // create new entry at both range_tree and range_size_set
  // 用合并后的长度决定留树或迁出，无邻段时插入原区间。
  __try_insert_range(rs, &rt_p_after);
}

// 遍历请求区间，把已移除的交集和主树缺口分别报告给调用方。
void Btree2Allocator::_try_remove_from_tree(uint64_t start, uint64_t size,
  std::function<void(uint64_t, uint64_t, bool)> cb)
{
  // 固定请求右界，循环中只向右推进起点。
  uint64_t end = start + size;

  // 此内部入口要求有实际待移除的字节。
  ceph_assert(size != 0);

  // 定位首个从请求起点或更右侧开始的段。
  auto rt_p = range_tree.lower_bound(start);
  // lower_bound() returns the first range starting at or past 'start', hence
  // it skips a range which begins before 'start' but reaches into
  // [start, end). Step back to the preceding range only if it actually does
  // so - otherwise lower_bound()'s result is already the one we want.
  // 还要检查前驱，避免漏掉包含请求起点的段。
  if (rt_p != range_tree.begin()) {
    auto prev_rt_p = std::prev(rt_p);
    // 恰在起点结束的前驱与请求没有交集。
    if (prev_rt_p->second > start) {
      rt_p = prev_rt_p;
    }
  }

  // 没有相交段时整段按缺口报告，树保持不变。
  if (rt_p == range_tree.end() || rt_p->first >= end) {
    cb(start, size, false);
    return;
  }
  // 每轮处理一个空闲段及其前面的缺口。
  do {
    // 先把未命中部分交给回调，再将起点移至树中段首。
    if (start < rt_p->first) {
      cb(start, rt_p->first - start, false);
      start = rt_p->first;
    }
    // 只扣除落在请求右界内的部分。
    auto range_end = std::min(rt_p->second, end);

    // 删除可能拆分节点，后续必须使用返回的迭代器。
    rt_p = _remove_from_tree(rt_p, start, range_end);

    // 回调收到真值时双索引已扣除该交集。
    cb(start, range_end - start, true);
    start = range_end;

  // 请求耗尽或下一段已经越过窗口时停止。
  } while (rt_p != range_tree.end() && rt_p->first < end && start < end);
  // 最后一个命中段之后的尾部也要报告给后备层。
  if (start < end) {
    cb(start, end - start, false);
  }
}

// 按指定窗口领取当前可用的物理空间。
int64_t Btree2Allocator::claim_range(
  uint64_t offset,
  uint64_t length,
  PExtentVector *extents)
{
  // 空请求无需校验或排空缓存。
  if (length == 0) {
    return 0;
  }
  // 非空窗口须按设备块对齐且完全位于设备内。
  check_claim_range_args(offset, length);

  // 主锁覆盖缓存迁移和树上扣除，阻止另一条树路径抢走交集。
  std::lock_guard l(lock);
  return _claim_range(offset, length, extents);
}

// 将缓存段并入树后按地址提取空闲交集。
int64_t Btree2Allocator::_claim_range(
  uint64_t offset,
  uint64_t length,
  PExtentVector *extents)
{
  // release() may park free extents in the lockless cache instead of the
  // tree, where _try_remove_from_tree() cannot see them. Fold the whole
  // cache into the tree first so no free space in the range is missed.
  // 缓存段不在地址树里，直接扫描会漏领。
  if (cache) {
    // 排空时缓存持独占锁，并发试取或试放会快速失败。
    cache->drain([&](uint64_t o, uint64_t l) {
      // try_put_cache() already counted these as free, and _add_to_tree()
      // counts them again
      // 先冲销缓存余额，重新入树时会按合并后的长度计账。
      ceph_assert(num_free >= l);
      num_free -= l;
      // 经虚调用合并邻段，混合层也可能把段转入位图。
      _add_to_tree(o, l);
    });
  }

  // bluestore_pextent_t::length is 32 bit, so a longer run has to be reported
  // as several extents. Round down and align - the cap itself is not a
  // multiple of block_size.
  // 一次命中的连续区间可能超过物理段长度字段的上限。
  constexpr auto cap =
    std::numeric_limits<decltype(bluestore_pextent_t::length)>::max();
  // 按整块向下取可表示的最大单段长度。
  const uint64_t max_extent_len = p2align(uint64_t(cap), (uint64_t)block_size);

  uint64_t sum = 0;
  // 让删除路径同步报告每个命中和缺口。
  _try_remove_from_tree(offset, length,
    [&](uint64_t o, uint64_t l, bool found){
      // 只累计实际从树中移除的部分，跳过已占用范围。
      if (found) {
        sum += l;
        // 超长交集分多条输出，每次同步推进偏移并缩短余量。
        while (l > max_extent_len) {
          extents->emplace_back(o, max_extent_len);
          o += max_extent_len;
          l -= max_extent_len;
        }
        // 追加最后一段，恰好达到上限也能一次表示。
        extents->emplace_back(o, l);
      }
  });
  // 返回实际领取字节数，完全无交集时为零。
  return sum;
}

// 在一次分配轮次内按桶选择候选，必要时向位图借用空间。
int64_t Btree2Allocator::__allocate(
  size_t bucket0,
  uint64_t size,
  uint64_t unit,
  PExtentVector* extents)
{
  int64_t allocated = 0;

  // 先在请求所在桶内选段，无需先比较两侧权重。
  auto rs_tree = &range_size_set[bucket0];
  auto rs_p = _pick_block(0, rs_tree, size);

  // 本桶为空才启动跨桶搜索。
  if (rs_p == rs_tree->end()) {
    // 用固定字节阈值换算出大小段分界桶。
    auto bucket_center = myTraits._get_bucket(weight_center);

    // requested size is to the left of weight center
    // hence we try to search up toward it first
    //
    size_t bucket = bucket0; // using unsigned for bucket is crucial
                             // as bounds checking when walking downsize
                             // depends on signed->unsigned value
                             // transformation
    // 请求桶低于分界时先逐桶向上查到分界桶。
    while (++bucket <= bucket_center) {
      rs_tree = &range_size_set[bucket];
      // 较大桶取最短段，减少对长连续空间的切割。
      rs_p = _pick_block(1, rs_tree, size);
      // 找到候选就结束搜索，直接进入双索引扣除。
      if (rs_p != rs_tree->end()) {
        goto found;
      }
    }

    // 小段侧权重严格较大才先向下搜，平局先向上。
    int dir = left_weight() > right_weight() ? -1 : 1; // lookup direction
    // 保存首选方向，反向两次表示两侧都已尝试。
    int dir0 = dir;

    // Start from the initial bucket if searching downhill to
    // run through that bucket again as we haven't check extents shorter
    // than requested size if any.
    // Start from bucket_center + 1 if walking uphill.
    // 向下从请求桶开始，向上从分界桶之后开始。
    bucket = dir < 0 ? bucket0 : bucket_center + 1;
    do {
      // try spilled over or different direction if bucket index is out of bounds
      // 无符号下标向下越过零也会落到桶数之外。
      if (bucket >= myTraits.num_buckets) {
        // 只有走完向下搜索的桶才调用后备分配。
        if (dir < 0) {
          // reached the bottom while going downhill,
          // time to try spilled over extents
          // 本轮剩余量同时作为位图请求和单段上限，提示位置置零。
          uint64_t r = _spillover_allocate(size,
            unit,
            size,
            0,
            extents); // 0 is returned if error were detected.
          // 位图已追加的字节计入本轮，之后只搜索剩余需求。
          allocated += r;
          ceph_assert(size >= (uint64_t)r);
          size -= r;
          // 后备层足额时无需再访问树。
          if (size == 0) {
            return allocated;
          }
        }
        // change direction
        // 一侧越界后切换方向并重设起始桶。
        dir = -dir;
        bucket = dir < 0 ? bucket0 : bucket_center + 1; // See above on new bucket
                                                        // selection rationales
        ceph_assert(bucket < myTraits.num_buckets); // this should never happen
        // 两侧都走完就返回负值，此处分支不会撤回已追加的位图段。
        if (dir == dir0 ) {
          // stop if both directions already attempted
          return -ENOSPC;
        }
      }
      // 按当前方向选取该桶的一端。
      rs_tree = &range_size_set[bucket];
      rs_p = _pick_block(dir, rs_tree, size);
      // 提前移动下标，空桶才会继续搜索。
      bucket += dir; // this might wrap over zero and trigger direction
                     //  change on the next loop iteration.
    } while (rs_p == rs_tree->end());
  }

found:
  // 找到树中候选后从其低地址端领取。
  if (rs_p != rs_tree->end()) {
    auto o = rs_p->start;
    // 候选短于需求时只交付其实际长度。
    auto l = std::min(size, rs_p->length());
    // 以相同起点核对地址索引，两个索引必须同时命中。
    auto rt_p = range_tree.find(o);
    ceph_assert(rt_p != range_tree.end());
    // 先扣除并重插余段，再把物理范围交给调用方。
    _remove_from_tree(rs_tree, rs_p, rt_p, o, o + l);
    extents->emplace_back(o, l);
    // 合计本轮从位图和主树取得的字节。
    allocated += l;
    return allocated;
  }
  // should never get here
  // 正常搜索只会找到候选或提前返回，落到这里违反内部约束。
  ceph_assert(false);
  return -EFAULT;
}

// 根据查找方向决定桶内选段策略，空桶返回尾迭代器。
Btree2Allocator::range_size_tree_t::iterator
Btree2Allocator::_pick_block(int dir,
                              Btree2Allocator::range_size_tree_t* tree,
                              uint64_t size)
{
  // 向小段侧搜索时优先用桶中最长段。
  if (dir < 0) {
    // use the largest available chunk from 'shorter chunks' buckets
    // given the preliminary check before the function's call
    // we should get the result in a single step
    auto p = tree->end();
    // 非空才能从尾后位置回退到最后一项。
    if (p != tree->begin()) {
      --p;
      return p;
    }
  } else if (dir > 0) {
    // 向大段侧搜索时优先用桶中最短段。
    auto p = tree->begin();
    if (p != tree->end()) {
      return p;
    }
  } else if (tree->size()) {
    //For the 'best matching' bucket
    //look for a chunk with the best size matching.
    // Start checking from the last item to
    // avoid lookup if possible
    // 首选桶非空时先看最长段是否足够。
    auto p = tree->end();
    --p;
    // 最长段仍偏短时允许短分配，超过需求才查最小足额段。
    if (p->length() > size) {
      // 用零起点作次键，避免跳过恰好等长的候选。
      p = tree->lower_bound(range_seg_t{ 0, size });
      ceph_assert(p != tree->end());
    }
    return p;
  }
  // 无候选让外层继续换桶。
  return tree->end();
}

// 严格扣除初始化阶段已知完全空闲的一段。
void Btree2Allocator::_remove_from_tree(uint64_t start, uint64_t size)
{
  // 正长度且总余额足够只是必要条件，还需验证连续覆盖。
  ceph_assert(size != 0);
  ceph_assert(size <= num_free);
  auto end = start + size;

  // Find chunk we completely overlap with
  // 先尝试精确匹配起点，未命中时检查前驱。
  auto rt_p = range_tree.lower_bound(start);
  // 后一段不可能包含更早的起点，因此回退一个位置。
  if ((rt_p == range_tree.end() || rt_p->first > start) && rt_p != range_tree.begin()) {
    --rt_p;
  }

  /// Make sure we completely overlap with someone
  // 单个地址条目必须同时覆盖请求两端，不能跨洞删除。
  ceph_assert(rt_p != range_tree.end());
  ceph_assert(rt_p->first <= start);
  ceph_assert(rt_p->second >= end);
  // 由地址节点反查长度桶并执行实际切分。
  _remove_from_tree(rt_p, start, end);
}

// 从原始地址边界还原完整段键，定位对应长度索引。
Btree2Allocator::range_tree_iterator
Btree2Allocator::_remove_from_tree(
  Btree2Allocator::range_tree_iterator rt_p,
  uint64_t start,
  uint64_t end)
{
  range_seg_t rs(rt_p->first, rt_p->second);
  // 用切分前的整段长度选桶，不能用待扣除部分的长度。
  size_t bucket = myTraits._get_bucket(rs.length());
  range_size_tree_t* rs_tree = &range_size_set[bucket];
  // 起点区分桶内等长段，找不到表示双索引不一致。
  auto rs_p = rs_tree->find(rs);
  ceph_assert(rs_p != rs_tree->end());

  // 将一对有效迭代器传给统一的删除路径。
  return _remove_from_tree(rs_tree, rs_p, rt_p, start, end);
}

// 从双索引撤销原段，按剩余范围分别决定是否重新入树。
Btree2Allocator::range_tree_iterator
Btree2Allocator::_remove_from_tree(
  Btree2Allocator::range_size_tree_t* rs_tree,
  Btree2Allocator::range_size_tree_t::iterator rs_p,
  Btree2Allocator::range_tree_iterator rt_p,
  uint64_t start,
  uint64_t end)
{
  // 比较两端以区分整段删除、截头、截尾和中间挖空。
  bool left_over = (rt_p->first != start);
  bool right_over = (rt_p->second != end);

  // 先拷贝段键，擦除后原迭代器不再可读。
  range_seg_t rs = *rs_p;
  // 先整段扣账，重新插入的残余会加回空闲量。
  _range_size_tree_rm(rs_tree, rs_p);
  // 保留地址树返回的后继，作为残余插入提示。
  rt_p = range_tree.erase(rt_p); // It's suboptimal to do the removal every time.
                                 // Some paths might avoid that but coupled with
                                 // spillover handling this looks non-trivial.
                                 // Hence leaving as-is.
  // 中间被取走时左右各剩一个互不相连的空闲段。
  if (left_over && right_over) {
    range_seg_t rs_before(rs.start, start);
    range_seg_t rs_after(end, rs.end);
    // insert rs_after first since this updates rt_p which starts to point to
    // newly inserted item.
    // 先插右段，再用更新后的位置提示插入更靠前的左段。
    __try_insert_range(rs_after, &rt_p);
    __try_insert_range(rs_before, &rt_p);
  } else if (left_over) {
    // 只剩左段时把终点缩至领取起点。
    rs.end = start;
    // when spillover happens, the rt_p still points to the next extent, not the
    // re-inserted remainder
    // 左段留在树中才需越过它，迁出时位置已指向后继。
    if (__try_insert_range(rs, &rt_p)) {
      ++rt_p;
    }
  } else if (right_over) {
    // 只剩右段时把起点移到领取终点。
    rs.start = end;
    // 右段可能留树也可能迁出，由插入函数更新位置。
    __try_insert_range(rs, &rt_p);
  }
  // 整段删除时直接返回原节点的后继。
  return rt_p;
}

// 为地址树中已有的段补登记长度桶，迁出时删除地址键。
void Btree2Allocator::_try_insert_range(const range_seg_t& rs)
{
  // 空提示只做留树决策，长度索引由本层补写。
  if (__try_insert_range(rs, nullptr)) {
    _range_size_tree_add(rs);
  }
  else {
    // 迁出的段已交给后备层，不能再由地址树分配。
    range_tree.erase(rs.start);
  }
}

// 按条目预算和段长选择迁出新段、迁出旧段或直接留树。
bool Btree2Allocator::__try_insert_range(
  const Btree2Allocator::range_seg_t& rs,
  Btree2Allocator::range_tree_iterator* rt_p_insert)
{
  // 只有正长度区间才能写入索引。
  ceph_assert(rs.end > rs.start);
  // Check if amount of range_seg_t entries isn't above the threshold,
  // use doubled range_tree's size for the estimation
  // 每个段按两份索引估算，零预算禁用此触发条件。
  bool spillover_input = range_count_cap && uint64_t(2 * range_tree.size()) >= range_count_cap;
  range_size_tree_t* lowest_rs_tree = nullptr;
  range_size_tree_t::iterator lowest_rs_p;
  // 达到预算才扫描最短段，正常入树无需遍历所有桶。
  if (spillover_input) {
    lowest_rs_tree = _get_lowest(&lowest_rs_p);
    // 存在旧段时比较长度，平局优先保留原段。
    if (lowest_rs_tree) {
      ceph_assert(lowest_rs_p != lowest_rs_tree->end());
      spillover_input = rs.length() <= lowest_rs_p->length();
    }
    // make sure we never spill over chunks larger than weight_center
    // 新段不比最短段长时只考虑迁出新段。
    if (spillover_input) {
      // 超过分界的大段允许突破预算留树。
      spillover_input = rs.length() <= weight_center;
      lowest_rs_tree = nullptr;
    } else if (lowest_rs_tree && lowest_rs_p->length () > weight_center) {
      // 即便新段更长，也不驱逐已超过分界的旧段。
      lowest_rs_tree = nullptr;
    }
  }
  // 新段直接交给后备层时不增加主树余额。
  if (spillover_input) {
    _spillover_range(rs.start, rs.end);
  } else {
    // NB:  we should be careful about iterators (lowest_rs_p & rt_p_insert)
    // Relevant trees' updates might invalidate any of them hence
    // a bit convoluted logic below.
    range_seg_t lowest_rs;
    range_tree_t new_rt_p;
    // 新段更长且旧最短段可迁出时腾出一项。
    if (lowest_rs_tree) {
      // 在删除迭代器之前保存迁出区间的两端。
      lowest_rs = *lowest_rs_p;
      // 从主树两套索引移除旧段并冲销其余额。
      _range_size_tree_rm(lowest_rs_tree, lowest_rs_p);
      range_tree.erase(lowest_rs.start);
      // refresh the iterator to be returned
      // due to the above range_tree removal invalidated it.
      // 地址树擦除后原插入提示可能失效，须重新查找。
      if (rt_p_insert) {
        *rt_p_insert = range_tree.lower_bound(rs.start);
      }
      // 把旧段的空闲归属转给后备位图。
      _spillover_range(lowest_rs.start, lowest_rs.end);
    }
    // 有位置参数时同时建立地址键、长度键并回传新位置。
    if (rt_p_insert) {
      *rt_p_insert = range_tree.emplace_hint(*rt_p_insert, rs.start, rs.end);
      // 只在这里为新入树的段增加主树余额。
      _range_size_tree_add(rs);
    }
  }
  // 返回值描述新段是否留树，与旧段是否迁出无关。
  return !spillover_input;
}

// 把空闲段加入长度桶，并同步更新总量与搜索权重。
void Btree2Allocator::_range_size_tree_add(const range_seg_t& rs) {
  auto l = rs.length();
  ceph_assert(rs.end > rs.start);
  // 按实际段长定位桶，相同长度用起点区分。
  size_t bucket = myTraits._get_bucket(l);
  range_size_set[bucket].insert(rs);
  // 主树只在长度索引入口计一次空闲字节。
  num_free += l;

  // 严格超过分界才计入大段侧，等于分界计入小段侧。
  if (l > weight_center) {
    rsum += l;
  } else {
    lsum += l;
  }

}
// 撤销合并前的旧段时按完整段键查找。
void Btree2Allocator::_range_size_tree_rm(const range_seg_t& rs)
{
  // 以旧长度计算桶号，合并后的新长度可能属于另一桶。
  size_t bucket = myTraits._get_bucket(rs.length());
  range_size_tree_t* rs_tree = &range_size_set[bucket];
  // 桶和段都应存在，否则地址索引与长度索引已经失配。
  ceph_assert(rs_tree->size() > 0);
  auto rs_p = rs_tree->find(rs);
  ceph_assert(rs_p != rs_tree->end());
  // 统一走带迭代器的扣账路径。
  _range_size_tree_rm(rs_tree, rs_p);
}

// 删除已定位的段并对称撤销入桶时的统计。
void Btree2Allocator::_range_size_tree_rm(
    Btree2Allocator::range_size_tree_t* rs_tree,
    Btree2Allocator::range_size_tree_t::iterator rs_p)
{
  // 删除前取出完整段长，以便检查余额下溢。
  auto l = rs_p->length();
  ceph_assert(num_free >= l);
  // 先扣原段全部字节，切分后的空闲部分由插入路径补回。
  num_free -= l;
  // 按入桶时相同的严格阈值选择要扣减的权重。
  if (l > weight_center) {
    ceph_assert(rsum >= l);
    rsum -= l;
  } else {
    // 小段侧同样要求现有字节数覆盖待删段。
    ceph_assert(lsum >= l);
    lsum -= l;
  }
  // 完成记账后使桶内迭代器失效。
  rs_tree->erase(rs_p);
}
