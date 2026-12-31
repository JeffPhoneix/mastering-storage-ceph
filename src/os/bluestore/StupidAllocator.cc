// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "StupidAllocator.h"

#include <limits>

#include "bluestore_types.h"
#include "common/debug.h"

#define dout_context cct
#define dout_subsys ceph_subsys_bluestore
#undef dout_prefix
#define dout_prefix *_dout << "stupidalloc 0x" << this << " "

// 初始化设备参数和十个空闲区间桶，设备容量不会自动计入余额。
StupidAllocator::StupidAllocator(CephContext* cct,
                                 int64_t capacity,
                                 int64_t _block_size,
                                 std::string_view name)
  : AllocatorBase(name, capacity, _block_size),
    AllocatorPerf(cct, name),
    // 空闲字节从零开始，随后由初始化入口逐段补入。
    cct(cct), num_free(0),
    free(10)
{
  // 日志和配置读取依赖有效上下文。
  ceph_assert(cct != nullptr);
  // 块大小用于分桶除法，必须为正。
  ceph_assert(block_size > 0);
}

// 空闲区间由成员容器自动销毁，无需逐段释放设备空间。
StupidAllocator::~StupidAllocator()
{
}

// 将字节长度映射到按块数位宽划分的桶。
unsigned StupidAllocator::_choose_bin(uint64_t orig_len)
{
  // 先折算整块数，不足一块的余量不提升桶号。
  uint64_t len = orig_len / block_size;
  // 超过桶数能区分的长度统一进入最后一桶。
  int bin = std::min((int)cbits(len), (int)free.size() - 1);
  ldout(cct, 30) << __func__ << " len 0x" << std::hex << orig_len
		 << std::dec << " -> " << bin << dendl;
  return bin;
}

// 在调用方持锁时插入空闲段，合并后按新长度重新分桶。
void StupidAllocator::_insert_free(uint64_t off, uint64_t len)
{
  // 以待插入段的当前长度选择首个目标桶。
  unsigned bin = _choose_bin(len);
  ldout(cct, 30) << __func__ << " 0x" << std::hex << off << "~" << len
		 << std::dec << " in bin " << bin << dendl;
  // 跨桶重插仍可能遇到相邻段，直到合并结果留在当前桶。
  while (true) {
    // 区间集合通过输出参数交回同桶合并后的完整起点和长度。
    free[bin].insert(off, len, &off, &len);
    // 合并后的段可能跨过桶边界，须用新长度重新判断。
    unsigned newbin = _choose_bin(len);
    // 桶号稳定时保留已插入的条目。
    if (newbin == bin)
      break;
    ldout(cct, 30) << __func__ << " promoting 0x" << std::hex << off << "~" << len
		   << std::dec << " to bin " << newbin << dendl;
    // 先删除旧桶里的整个合并段，再转入新桶，迁移不改变余额。
    free[bin].erase(off, len);
    bin = newbin;
  }
}

// 尝试领取一个连续物理段，返回状态并另行输出起点和长度。
int64_t StupidAllocator::allocate_int(
  uint64_t want_size, uint64_t alloc_unit, int64_t hint,
  uint64_t *offset, uint32_t *length)
{
  auto lock_wait_start = mono_clock::now();

  // 每次单段查找持锁到残余重新入桶，防止另一请求选中同一段。
  std::lock_guard l(lock);

  auto lock_acquired = mono_clock::now();

  ldout(cct, 10) << __func__ << " want_size 0x" << std::hex << want_size
	   	 << " alloc_unit 0x" << alloc_unit
	   	 << " hint 0x" << hint << std::dec
	   	 << dendl;
  // 起始桶至少按一个分配单元的长度选择。
  uint64_t want = std::max(alloc_unit, want_size);
  int bin = _choose_bin(want);
  // 保存首选桶号，回绕及短分配都从同一级重新搜索。
  int orig_bin = bin;

  auto p = free[0].begin();

  // 负提示沿用上次成功领取的终点，零表示从低地址开始。
  if (hint < 0)
    hint = last_alloc;

  // search up (from hint)
  // 先从首选桶向大桶扫描，优先争取一次满足整轮。
  for (bin = orig_bin; bin < (int)free.size(); ++bin) {
    // 区间下界也会返回包含提示位置的段，实际仍从段首领取。
    p = free[bin].lower_bound(hint);
    // 逐项检查本桶从下界到末尾的候选。
    while (p != free[bin].end()) {
      // 足额即停止，避免继续占用更大桶的空间。
      if (p.get_len() >= want_size) {
        goto found;
      }
      ++p;
    }
  }

  // search up (from origin, and skip searched extents by hint)
  // 非零提示可能略过低地址段，需要回绕补查。
  if (hint) {
    // 仍按从小到大的桶顺序寻找足额段。
    for (bin = orig_bin; bin < (int)free.size(); ++bin) {
      p = free[bin].begin();
      // 仅检查此前下界之前的部分，避免重复扫描。
      auto end = free[bin].lower_bound(hint);
      while (p != end) {
        // 回绕找到足额段也直接进入统一扣除路径。
        if (p.get_len() >= want_size) {
	  goto found;
        }
        ++p;
      }
    }
  }

  // search down (hint)
  // 找不到足额段时改向小桶搜索，允许本轮只取部分。
  for (bin = orig_bin; bin >= 0; --bin) {
    // 每桶仍先从包含提示位置或位于其后的段开始。
    p = free[bin].lower_bound(hint);
    while (p != free[bin].end()) {
      // 能交付至少一个完整分配单元就可以推进外层循环。
      if (p.get_len() >= alloc_unit) {
        goto found;
      }
      ++p;
    }
  }

  // search down (from origin, and skip searched extents by hint)
  // 短分配也要补查非零提示之前的低地址范围。
  if (hint) {
    // 依次检查首选桶至最小桶内此前略过的前缀。
    for (bin = orig_bin; bin >= 0; --bin) {
      p = free[bin].begin();
      // 以本桶第一次扫描的起点为停止位置。
      auto end = free[bin].lower_bound(hint);
      while (p != end) {
        // 只接受能容纳一个单元的段，跳过更小碎片。
        if (p.get_len() >= alloc_unit) {
	  goto found;
        }
        ++p;
      }
    }
  }

  // 四轮搜索都失败，尚未改动空闲集合和游标。
  return -ENOSPC;

 found:
  // 提示只影响扫描顺序，最终偏移取所选区间的起点。
  *offset = p.get_start();
  // 段长向下对齐到分配粒度，再以本轮目标限制领取量。
  *length = std::min(std::max(alloc_unit, want_size), p2align(p.get_len(), alloc_unit));

  if (cct->_conf->bluestore_debug_small_allocations) {
    uint64_t max =
      alloc_unit * (rand() % cct->_conf->bluestore_debug_small_allocations);
    if (max && *length > max) {
      ldout(cct, 10) << __func__ << " shortening allocation of 0x" << std::hex
	       	     << *length << " -> 0x"
	       	     << max << " due to debug_small_allocations" << std::dec
		     << dendl;
      *length = max;
    }
  }
  ldout(cct, 30) << __func__ << " got 0x" << std::hex << *offset << "~" << *length
	   	 << " from bin " << std::dec << bin << dendl;

  // 从原桶删掉实际交付范围，剩余段可能需要更换桶。
  free[bin].erase(*offset, *length);
  uint64_t off, len;
  // 偏移非零才能检查前一字节，判断左侧是否仍有相邻段。
  if (*offset && free[bin].contains(*offset - 1, &off, &len)) {
    // 用左侧完整区间的长度复核桶号。
    int newbin = _choose_bin(len);
    // 只有归属变化才移出原桶重新尝试合并。
    if (newbin != bin) {
      ldout(cct, 30) << __func__ << " demoting 0x" << std::hex << off << "~" << len
	       	     << std::dec << " to bin " << newbin << dendl;
      free[bin].erase(off, len);
      // 复用插入路径，避免漏掉目标桶中可合并的邻段。
      _insert_free(off, len);
    }
  }
  // 从本次领取终点查找尚未用完的右侧区间。
  if (free[bin].contains(*offset + *length, &off, &len)) {
    // 右侧余量缩短后可能降到较小桶。
    int newbin = _choose_bin(len);
    // 归属不变时保留原条目，无需再次计账。
    if (newbin != bin) {
      ldout(cct, 30) << __func__ << " demoting 0x" << std::hex << off << "~" << len
	       	     << std::dec << " to bin " << newbin << dendl;
      free[bin].erase(off, len);
      // 重插时使用整个右残段，不能只插入此次分配长度。
      _insert_free(off, len);
    }
  }

  // 迁桶不改变余额，只扣调用方实际拿走的字节。
  num_free -= *length;
  // 负余额表示区间记录与总量不一致。
  ceph_assert(num_free >= 0);
  // 保存排他终点供下一次负提示搜索。
  last_alloc = *offset + *length;

  logger->tinc_with_max(
      l_bluestore_allocator_alloc_process_lat,
      mono_clock::now() - lock_acquired);
  logger->tinc_with_max(
      l_bluestore_allocator_lock_wait_lat,
      lock_acquired - lock_wait_start);
  // 零表示单段操作成功，字节数通过长度参数交回。
  return 0;
}

// 组合多次单段分配，并在长度限制内合并地址连续的输出。
int64_t StupidAllocator::allocate(
  uint64_t want_size,
  uint64_t alloc_unit,
  uint64_t max_alloc_size,
  int64_t hint,
  PExtentVector *extents)
{
  // 仅累计本次取得的字节，即使向量原先已有条目。
  uint64_t allocated_size = 0;
  uint64_t offset = 0;
  uint32_t length = 0;
  int res = 0;

  // 未指定上限时按总需求确定首次尝试长度。
  if (max_alloc_size == 0) {
    max_alloc_size = want_size;
  }
  // cap with 32-bit val
  // 单轮上限还受256 MiB减一个分配单元的限制。
  max_alloc_size = std::min(max_alloc_size, 0x10000000 - alloc_unit);

  // 每次单段调用独立加锁，两轮之间其他请求也可分配。
  while (allocated_size < want_size) {
    // 只申请剩余需求和单段上限中的较小值。
    res = allocate_int(std::min(max_alloc_size, (want_size - allocated_size)),
       alloc_unit, hint, &offset, &length);
    // 本轮失败时停止，先前成功的段仍保留在输出中。
    if (res != 0) {
      /*
       * Allocation failed.
       */
      break;
    }
    // 默认新增一条物理段，只有满足拼接条件才改写末段。
    bool can_append = true;
    // 向量可能已有调用方传入的段，也参与连续性检查。
    if (!extents->empty()) {
      bluestore_pextent_t &last_extent  = extents->back();
      // 仅在旧段排他终点恰为新段起点时考虑拼接。
      if (last_extent.end() == offset) {
        // 先用宽整数求和，避免长度字段溢出后误判。
        uint64_t l64 = last_extent.length;
        l64 += length;
        // 合并结果必须同时能用三十二位表示且不超过单段上限。
        if (l64 < 0x100000000 && l64 <= max_alloc_size) {
	  // 在原记录上扩长后禁止再次追加同一段。
	  can_append = false;
	  last_extent.length += length;
        }
      }
    }
    // 不连续或超出限制时单独保存新段。
    if (can_append) {
      extents->emplace_back(bluestore_pextent_t(offset, length));
    }

    // 无论是否合并都只累计本轮得到的长度。
    allocated_size += length;
    // 下一轮显式从当前段末尾附近继续搜索。
    hint = offset + length;
  }

  // 整笔没有进展才返回空间不足。
  if (allocated_size == 0) {
    return -ENOSPC;
  }
  // 已有进展时由调用方判断短分配是否可以接受。
  return allocated_size;
}

// 把一批可复用区间交回各自长度桶。
void StupidAllocator::release(
  const interval_set<uint64_t>& release_set)
{
  // 持锁覆盖整批插入和余额更新，防止并发取走迁移中的段。
  std::lock_guard l(lock);
  // 逐项取得起点和字节长度，分别参与同桶邻段合并。
  for (interval_set<uint64_t>::const_iterator p = release_set.begin();
       p != release_set.end();
       ++p) {
    const auto offset = p.get_start();
    const auto length = p.get_len();
    ldout(cct, 10) << __func__ << " 0x" << std::hex << offset << "~" << length
		   << std::dec << dendl;
    // 由插入路径根据合并后的段长决定最终桶号。
    _insert_free(offset, length);
    // 已有邻段此前已记账，只加本次归还的长度。
    num_free += length;
  }
}

// 查询所有桶合计的空闲字节。
uint64_t StupidAllocator::get_free()
{
  // 与分配和归还使用同一把锁，避免读取更新中的余额。
  std::lock_guard l(lock);
  return num_free;
}

// 根据实际段数与按块拆分时的最大段数估算碎片率。
double StupidAllocator::get_fragmentation()
{
  // 块大小将用作除数，必须已初始化。
  ceph_assert(get_block_size());
  double res;
  uint64_t max_intervals = 0;
  uint64_t intervals = 0;
  {
    // 在同一个锁范围内读取余额和各桶段数。
    std::lock_guard l(lock);
    // 空闲量向上折成块数，作为可容纳区间数的上界。
    max_intervals = p2roundup<uint64_t>(num_free,
                                        get_block_size()) / get_block_size();
    // 每个桶独立维护区间，需把所有桶的条目数相加。
    for (unsigned bin = 0; bin < free.size(); ++bin) {
      intervals += free[bin].num_intervals();
    }
  }
  ldout(cct, 30) << __func__ << " " << intervals << "/" << max_intervals 
                 << dendl;
  // 实际段数不能超过按块拆分的上界。
  ceph_assert(intervals <= max_intervals);
  // 没有空闲段或最多一块时直接视为无碎片。
  if (!intervals || max_intervals <= 1) {
    return 0.0;
  }
  // 分子分母同时减去连续单段基准，再计算额外段数比例。
  intervals--;
  max_intervals--;
  res = (double)intervals / max_intervals;
  return res;
}

void StupidAllocator::dump()
{
  std::lock_guard l(lock);
  for (unsigned bin = 0; bin < free.size(); ++bin) {
    ldout(cct, 0) << __func__ << " free bin " << bin << ": "
	    	  << free[bin].num_intervals() << " extents" << dendl;
    for (auto p = free[bin].begin();
	 p != free[bin].end();
	 ++p) {
      ldout(cct, 0) << __func__ << "  0x" << std::hex << p.get_start() << "~"
	      	    << p.get_len() << std::dec << dendl;
    }
  }
}

// 按桶顺序同步访问全部空闲段。
void StupidAllocator::foreach(std::function<void(uint64_t offset, uint64_t length)> notify)
{
  // 遍历期间保持主锁，回调不得重入需要此锁的方法。
  std::lock_guard l(lock);
  // 桶之间按大小分组，只有单个桶内按地址排列。
  for (unsigned bin = 0; bin < free.size(); ++bin) {
    // 每个区间输出起点和长度，回调无需自行换算终点。
    for (auto p = free[bin].begin(); p != free[bin].end(); ++p) {
      notify(p.get_start(), p.get_len());
    }
  }
}

// TODO: Naveen: A better alternative approach is min-heap merge
// 跨桶收集并排序，按设备地址分页返回空闲范围。
uint64_t StupidAllocator::get_free_extents(
  uint64_t range_begin,
  uint64_t range_end,
  size_t max_count,
  free_extent_vector_t *out)
{
  // 半开窗口不能反向。
  ceph_assert(range_begin <= range_end);
  // 空窗口不占用输出配额。
  if (range_begin == range_end) {
    return range_end;
  }

  // Offsets interleave across bins (bins are bucketed by size, not offset),
  // so collect all extents in the window first, then sort by offset.
  // 暂存各桶的完整端点，排序后再统一裁剪。
  std::vector<std::pair<uint64_t, uint64_t>> tmp;

  // 主锁阻止收集过程中区间迁桶导致漏读或重复。
  std::lock_guard l(lock);
  // 每个长度桶都可能有落在窗口内的区间。
  for (unsigned bin = 0; bin < free.size(); ++bin) {
    // 区间下界包含跨过左界的前驱，无需再手动回退。
    auto it = free[bin].lower_bound(range_begin);
    // 本桶起点达到窗口右界时即可结束本桶扫描。
    while (it != free[bin].end() && it.get_start() < range_end) {
      tmp.emplace_back(it.get_start(), it.get_end());
      ++it;
    }
  }

  // 按起点全局排序，避免分页时先输出小桶中的高地址段。
  std::sort(tmp.begin(), tmp.end());

  // 条目上限为零时输出全部，否则取配额与命中数的较小值。
  const bool unbounded = (max_count == 0);
  size_t emit = unbounded ? tmp.size() : std::min(max_count, tmp.size());

  // 只对本页要输出的段计算窗口交集。
  for (size_t i = 0; i < emit; ++i) {
    // 起点不早于左界，终点不晚于右界。
    uint64_t lo = std::max(tmp[i].first, range_begin);
    out->emplace_back(lo, std::min(tmp[i].second, range_end) - lo);
  }

  // 尚有未输出记录时返回下一条的起点。
  if (emit < tmp.size()) {
    return tmp[emit].first;
  }
  // 本窗口已穷尽，续扫位置移到窗口末端。
  return range_end;
}

// 初始化时把已知空闲段放入合适的桶。
void StupidAllocator::init_add_free(uint64_t offset, uint64_t length)
{
  // 空段不参与分桶或计账。
  if (!length)
    return;
  // 同一临界区内恢复区间和总字节数。
  std::lock_guard l(lock);
  ldout(cct, 10) << __func__ << " 0x" << std::hex << offset << "~" << length
		 << std::dec << dendl;
  // 插入可能合并并迁桶，余额只计本次新增量。
  _insert_free(offset, length);
  num_free += length;
}

// 从各桶中严格扣除整个初始化范围。
void StupidAllocator::init_rm_free(uint64_t offset, uint64_t length)
{
  // 空范围不需要建立待扣集合。
  if (!length)
    return;
  // 持锁直到所有交集删除并重新安置残段。
  std::lock_guard l(lock);
  ldout(cct, 10) << __func__ << " 0x" << std::hex << offset << "~" << length
	   	 << std::dec << dendl;
  // 待扣集合可分裂成多段，逐桶消去已找到的部分。
  interval_set_t rm;
  rm.insert(offset, length);
  // 找齐全部字节即可提前结束，无需再访问更大桶。
  for (unsigned i = 0; i < free.size() && !rm.empty(); ++i) {
    interval_set_t overlap;
    // 先复制交集，再修改原桶，避免遍历失效。
    overlap.intersection_of(rm, free[i]);
    // 只有存在交集才需要切分桶内区间。
    if (!overlap.empty()) {
      ldout(cct, 20) << __func__ << " bin " << i << " rm 0x" << std::hex << overlap
		     << std::dec << dendl;
      auto it = overlap.begin();
      auto it_end = overlap.end();
      // 按交集逐段删除，过程中可能产生左右两个残段。
      while (it != it_end) {
        auto o = it.get_start();
        auto l = it.get_len();

        // A leftover piece too small for bin i is moved only after erase()
        // returns: erase() still holds the original run in free[i], and
        // _insert_free() can merge the piece and promote it back into free[i].
        // 暂存桶号变化的残段，待删除回调结束再重插。
        std::vector<std::pair<uint64_t, uint64_t>> demote;
        // 删除回调决定原集合是否继续保管每一侧残余。
        free[i].erase(o, l,
          [&](uint64_t off, uint64_t len) {
            // 返回假表示残段仍属于当前桶，由集合原地保留。
            if (_choose_bin(len) == i) {
              return false;
            }
            // 记录后返回真，让集合移交残段，避免重复保存。
            demote.emplace_back(off, len);
            return true;
          });
        // 退出删除回调后才允许重新操作各桶。
        for (auto& [off, len] : demote) {
          ldout(cct, 30) << __func__ << " demoting1 0x" << std::hex << off << "~" << len
                         << std::dec << " from bin " << i << dendl;
          // 重新按长度安置残段，并尝试与新桶中的邻段合并。
          _insert_free(off, len);
        }
        ++it;
      }

      // 本桶已处理的交集从待扣集合移除。
      rm.subtract(overlap);
    }
  }
  // 严格初始化要求无缺口，不能把未找到的字节当作已扣除。
  ceph_assert(rm.empty());
  // 全部核实后统一扣减原请求量并检查下溢。
  num_free -= length;
  ceph_assert(num_free >= 0);
}

// 领取当前空闲部分，允许指定窗口中存在已占用区间。
int64_t StupidAllocator::claim_range(uint64_t offset, uint64_t length, PExtentVector *extents)
{
  // 零长度不改变向量或空闲余额。
  if (length == 0) {
    return 0;
  }

  // 非空窗口须按设备块对齐且不越界。
  check_claim_range_args(offset, length);

  // bluestore_pextent_t::length is 32 bit, so a longer run has to be reported
  // as several extents. Round down and align - the cap itself is not a
  // multiple of block_size.
  // 按物理段长度字段上限求可输出的最大整块长度。
  constexpr auto cap =
    std::numeric_limits<decltype(bluestore_pextent_t::length)>::max();
  const uint64_t max_extent_len = p2align(uint64_t(cap), (uint64_t)block_size);

  // 主锁覆盖跨桶查找、切分及最终扣账。
  std::lock_guard l(lock);
  uint64_t sum = 0;
  ldout(cct, 10) << __func__ << " 0x" << std::hex << offset << "~" << length
	   	 << std::dec << dendl;
  // 用待查集合跟踪尚未从任何桶领取的范围。
  interval_set_t rm;
  rm.insert(offset, length);
  // 逐桶查找，窗口全部领完时提前结束。
  for (unsigned i = 0; i < free.size() && !rm.empty(); ++i) {
    interval_set_t overlap;
    // 只处理本桶和剩余窗口的交集。
    overlap.intersection_of(rm, free[i]);
    // 无交集时跳过本桶，不将缺口视作错误。
    if (!overlap.empty()) {
      ldout(cct, 20) << __func__ << " bin " << i << " rm 0x" << std::hex << overlap
		     << std::dec << dendl;
      auto it = overlap.begin();
      auto it_end = overlap.end();
      // 按桶内地址顺序处理每个交集，跨桶输出不保证有序。
      while (it != it_end) {
        auto o = it.get_start();
        auto l = it.get_len();

        // A leftover piece too small for bin i is moved only after erase()
        // returns: erase() still holds the original run in free[i], and
        // _insert_free() can merge the piece and promote it back into free[i].
        // 删除过程中先收集不能继续留在本桶的残段。
        std::vector<std::pair<uint64_t, uint64_t>> demote;
        // 从原集合扣除交集，并逐一判断两侧残段的归属。
        free[i].erase(o, l,
          [&](uint64_t off, uint64_t len) {
            // 桶号未变就由原集合保留该段。
            if (_choose_bin(len) == i) {
              return false;
            }
            // 返回真将残段从原集合取出，等待重新分桶。
            demote.emplace_back(off, len);
            return true;
          });
        // 原桶删除完成后再逐段重插，避免干扰切分。
        for (auto& [off, len] : demote) {
          ldout(cct, 30) << __func__ << " demoting1 0x" << std::hex << off << "~" << len
                         << std::dec << " from bin " << i << dendl;
          // 残余仍为空闲，迁移不能计入本次领取量。
          _insert_free(off, len);
        }

        // Add the allocated extent to the PExtentVector
        // 在拆分输出之前按完整交集累计实际领取字节。
        sum += l;
        // 单段过长时按最大整块长度分批输出并推进地址。
        while (l > max_extent_len) {
          extents->emplace_back(o, max_extent_len);
          o += max_extent_len;
          l -= max_extent_len;
        }
        // 追加剩余可表示的最后一段。
        extents->emplace_back(o, l);

        ++it;
      }

      // 当前桶已领取的字节不再交给后续桶查找。
      rm.subtract(overlap);
    }
  }
  // 只核对命中总量，待查集合里可以留下已占用的洞。
  ceph_assert(uint64_t(num_free) >= sum);
  // 按实际交集扣账并返回，完全未命中时返回零。
  num_free -= sum;
  return sum;
}

// 关闭入口不清空区间，容器资源随对象析构释放。
void StupidAllocator::shutdown()
{
  ldout(cct, 1) << __func__ << dendl;
}

