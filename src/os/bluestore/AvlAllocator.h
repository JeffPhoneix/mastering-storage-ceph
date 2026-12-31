// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <mutex>
#include <boost/intrusive/avl_set.hpp>

#include "Allocator.h"
#include "AllocatorBase.h"
#include "os/bluestore/bluestore_types.h"
#include "include/mempool.h"

// 同一空闲段通过两个独立挂钩同时进入地址树和长度树。
struct range_seg_t {
  MEMPOOL_CLASS_HELPERS();  ///< memory monitoring
  // 首字节的设备偏移，按地址查找相邻区间时使用。
  uint64_t start;   ///< starting offset of this segment
  // 尾后字节偏移，等于下一段起点时可以合并。
  uint64_t end;	    ///< ending offset (non-inclusive)

  // 构造参数给出两个端点，调用者先把长度换成右端。
  range_seg_t(uint64_t start, uint64_t end)
    : start{start},
      end{end}
  {}
  // Tree is sorted by offset, greater offsets at the end of the tree.
  // 用完全位于左侧定义先后，使相交的查询区间能命中已有节点。
  struct before_t {
    // 允许轻量查找键与树节点直接比较。
    template<typename KeyLeft, typename KeyRight>
    bool operator()(const KeyLeft& lhs, const KeyRight& rhs) const {
      // 右端不计入本段，首尾相接的两段仍有明确先后。
      return lhs.end <= rhs.start;
    }
  };
  // 地址索引只使用此挂钩，改长度时可以保留地址位置。
  boost::intrusive::avl_set_member_hook<> offset_hook;

  // Tree is sorted by size, larger sizes at the end of the tree.
  // 先比较段长，长度相同时按起点决定取用顺序。
  struct shorter_t {
    // 查找可用起点为零的虚拟段作为最小候选键。
    template<typename KeyType>
    bool operator()(const range_seg_t& lhs, const KeyType& rhs) const {
      auto lhs_size = lhs.end - lhs.start;
      auto rhs_size = rhs.end - rhs.start;
      // 短段排在前面，便于从下界找到能容纳请求的最小段。
      if (lhs_size < rhs_size) {
	return true;
      } else if (lhs_size > rhs_size) {
	return false;
      } else {
	// 同长度下低地址优先，避免不同区间仅因等长而无法区分。
	return lhs.start < rhs.start;
      }
    }
  };
  // 两端之差也是记入空闲总量的字节数。
  inline uint64_t length() const {
    return end - start;
  }
  // 修改任一端点前必须先从长度索引摘掉此挂钩。
  boost::intrusive::avl_set_member_hook<> size_hook;
};

// 用地址树合并相邻空闲段，用长度树切换到最佳适配查找。
class AvlAllocator : public AllocatorBase, public AllocatorPerf {
  // 两个索引共享节点，仅由地址树的清理路径销毁对象。
  struct dispose_rs {
    // 调用时节点必须已从两个侵入式索引脱离。
    void operator()(range_seg_t* p)
    {
      delete p;
    }
  };

protected:
  /*
  * ctor intended for the usage from descendant class(es) which
  * provides handling for spilled over entries
  * (when entry count >= max_entries)
  */
  // 混合实现传入节点内存预算，并负责接收树容纳不下的区间。
  AvlAllocator(CephContext* cct, int64_t device_size, int64_t block_size,
    uint64_t max_mem,
    std::string_view name);

public:
  // 独立模式允许节点数随空闲段数增长。
  AvlAllocator(CephContext* cct, int64_t device_size, int64_t block_size,
	       std::string_view name);
  // 析构时清除两棵树中尚存的节点。
  ~AvlAllocator();
  // 返回工厂能够识别的独立算法名。
  const char* get_type() const override
  {
    return "avl";
  }
  // 在同一把锁下分多段满足请求，返回实际字节数或无空间错误。
  int64_t allocate(
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector *extents) override;
  // 整批归还期间禁止其他分配线程看到中间的合并状态。
  void release(const release_set_t& release_set) override;
  // 读取树中空闲字节，混合实现另计备用位图。
  uint64_t get_free() override;
  // 用空闲段数相对基础块数衡量分散程度。
  double get_fragmentation() override;

  void dump() override;
  // 持锁按物理地址递增顺序访问所有树节点。
  void foreach(
    std::function<void(uint64_t offset, uint64_t length)> notify) override;
  // 仅锁定一批，输出窗口内的交集并返回下一次扫描位置。
  uint64_t get_free_extents(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    free_extent_vector_t* out) override;
  // 导入一个已确认可用的非重叠区间。
  void init_add_free(uint64_t offset, uint64_t length) override;
  // 扣除必须完整落在单个树节点中的范围。
  void init_rm_free(uint64_t offset, uint64_t length) override;
  // 拆除索引后实例不再用于分配。
  void shutdown() override;
  // 原子取走窗口内尚未占用的各段，允许中间穿过忙区。
  int64_t claim_range(uint64_t offset, uint64_t length,
                       PExtentVector *extents) override;

private:
  // 借用上下文读取搜索策略，混合实现也用它创建备用分配器。
  CephContext* cct;
  // 同时保护两棵树、空闲字节数和续搜游标，内部方法由外层持锁调用。
  std::mutex lock;

  // pick a range by search from cursor forward
  // 按地址从游标附近找首个足够长的段，可能因预算用尽提前退出。
  uint64_t _pick_block_after(
    uint64_t *cursor,
    uint64_t size,
    uint64_t align);
  // pick a range with exactly the same size or larger
  // 按长度下界选择候选段，失败返回全一的无符号哨兵。
  uint64_t _pick_block_fits(
    uint64_t size,
    uint64_t align);
  // 一次只取一个连续段，成功时通过两个指针交付起点和实际长度。
  int _allocate(
    uint64_t size,
    uint64_t unit,
    int64_t  hint,
    uint64_t *offset,
    uint64_t *length);

  // 地址树以不重叠为前提，允许按查询范围定位相交节点。
  using range_tree_t = 
    boost::intrusive::avl_set<
      range_seg_t,
      boost::intrusive::compare<range_seg_t::before_t>,
      boost::intrusive::member_hook<
	range_seg_t,
	boost::intrusive::avl_set_member_hook<>,
	&range_seg_t::offset_hook>>;
  // 主索引负责节点寿命，拆分与合并在此确定邻居。
  range_tree_t range_tree;    ///< main range tree
  /*
   * The range_size_tree should always contain the
   * same number of segments as the range_tree.
   * The only difference is that the range_size_tree
   * is ordered by segment sizes.
   */
  // 长度索引复用同一批节点，常数时间取得数量用于判断预算。
  using range_size_tree_t =
    boost::intrusive::avl_multiset<
      range_seg_t,
      boost::intrusive::compare<range_seg_t::shorter_t>,
      boost::intrusive::member_hook<
	range_seg_t,
	boost::intrusive::avl_set_member_hook<>,
	&range_seg_t::size_hook>,
      boost::intrusive::constant_time_size<true>>;
  // 首尾节点分别给出最短和最长空闲段。
  range_size_tree_t range_size_tree;

  // 只在长度索引增删时调整总字节数，避免双树重复记账。
  uint64_t num_free = 0;     ///< total bytes in freelist

  /*
   * This value defines the number of elements in the ms_lbas array.
   * The value of 64 was chosen as it covers all power of 2 buckets
   * up to UINT64_MAX.
   * This is the equivalent of highest-bit of UINT64_MAX.
   */
  // 每种最低有效位位置对应一个续搜槽。
  static constexpr unsigned MAX_LBAS = 64;
  // 没有显式提示时按请求长度的二次幂因子复用字节游标。
  uint64_t lbas[MAX_LBAS] = {0};

  /*
   * Minimum size which forces the dynamic allocator to change
   * it's allocation strategy.  Once the allocator cannot satisfy
   * an allocation of this size then it switches to using more
   * aggressive strategy (i.e search by size rather than offset).
   */
  // 最大空闲段小于此字节阈值时改按长度挑选。
  uint64_t range_size_alloc_threshold = 0;
  /*
   * The minimum free space, in percent, which must be available
   * in allocator to continue allocations in a first-fit fashion.
   * Once the allocator's free space drops below this level we dynamically
   * switch to using best-fit allocations.
   */
  // 树内空闲字节占设备容量的整数百分比低于此值时禁用顺序搜索。
  int range_size_alloc_free_pct = 0;
  /*
   * Maximum number of segments to check in the first-fit mode, without this
   * limit, fragmented device can see lots of iterations and _block_picker()
   * becomes the performance limiting factor on high-performance storage.
   */
  // 限制顺序搜索未命中的次数，零表示不按次数中止。
  const uint32_t max_search_count;
  /*
   * Maximum distance to search forward from the last offset, without this
   * limit, fragmented device can see lots of iterations and _block_picker()
   * becomes the performance limiting factor on high-performance storage.
   */
  // 限制顺序搜索的地址跨度，零表示不按距离中止。
  const uint32_t max_search_bytes;
  /*
  * Max amount of range entries allowed. 0 - unlimited
  */
  // 预算折算成可索引的段数，零值跳过淘汰判断。
  uint64_t range_count_cap = 0;

  // 按旧长度撤账并摘除长度挂钩，让调用者能安全修改端点。
  void _range_size_tree_rm(range_seg_t& r) {
    // 被移除的段必须已经计入可用字节。
    ceph_assert(num_free >= r.length());
    num_free -= r.length();
    range_size_tree.erase(r);

  }
  // 为地址树中已有的节点恢复长度索引，拆分后可能触发溢出。
  void _range_size_tree_try_insert(range_seg_t& r) {
    // 不传插入位置表示复用现有节点，获准后在这里补记长度。
    if (_try_insert_range(r.start, r.end)) {
      range_size_tree.insert(r);
      num_free += r.length();
    } else {
      // 空闲段已转交备用结构，地址树不能再保留同一份记录。
      range_tree.erase_and_dispose(r, dispose_rs{});
    }
  }
  // 决定新区间留在主树还是转交备用位图，可选位置用于新建节点。
  bool _try_insert_range(uint64_t start,
                         uint64_t end,
                        range_tree_t::iterator* insert_pos = nullptr) {
    // 未设上限或仍有余位时无需比较最短段。
    bool res = !range_count_cap || range_size_tree.size() < range_count_cap;
    bool remove_lowest = false;
    if (!res) {
      // 树满时只为严格更长的区间腾位，等长时保留原节点。
      if (end - start > _lowest_size_available()) {
        remove_lowest = true;
        res = true;
      }
    }
    // 未获准入树的区间仍为空闲，由派生实现接管。
    if (!res) {
      _spillover_range(start, end);
    } else {
      // NB:  we should do insertion before the following removal
      // to avoid potential iterator disposal insertion might depend on.
      // 新节点先用有效的后继定位，再淘汰可能正是该后继的旧节点。
      if (insert_pos) {
        auto new_rs = new range_seg_t{ start, end };
        range_tree.insert_before(*insert_pos, *new_rs);
        // 两个索引建立后只增加一次空闲字节数。
        range_size_tree.insert(*new_rs);
        num_free += new_rs->length();
      }
      // 此时新段比原最短段长，树首仍是应移出的旧段。
      if (remove_lowest) {
        auto r = range_size_tree.begin();
        // 先扣除主树账目，再交给备用结构，最后销毁地址节点。
        _range_size_tree_rm(*r);
        _spillover_range(r->start, r->end);
        range_tree.erase_and_dispose(*r, dispose_rs{});
      }
    }
    // 返回值仅说明新区间是否留在主树，溢出并不丢失空间。
    return res;
  }
  // 独立模式没有备用存储，触发溢出说明预算与实现不匹配。
  virtual void _spillover_range(uint64_t start, uint64_t end) {
    // this should be overriden when range count cap is present,
    // i.e. (range_count_cap > 0)
    ceph_assert(false);
  }
  // to be overriden by Hybrid wrapper
  // 独立树没有额外空闲来源，混合实现可另报位图字节数。
  virtual uint64_t _get_spilled_over() const {
    return 0;
  }
  // 为派生实现预留从溢出区分配的入口，独立树不支持该调用。
  virtual uint64_t _spillover_allocate(uint64_t want,
                                      uint64_t unit,
                                      uint64_t max_alloc_size,
                                      int64_t  hint,
                                      PExtentVector* extents) {
    // this should be overriden when range count cap is present,
    // i.e. (range_count_cap > 0)
    ceph_assert(false);
    return 0;
  }

protected:
  // called when extent to be released/marked free
  // 归还和初始化共用插入入口，派生实现可先检查位图中的邻段。
  virtual void _add_to_tree(uint64_t start, uint64_t size);

  // 为备用分配器提供相同的配置上下文。
  CephContext* get_context() { return cct; }

  // 混合实现先持主树锁再调用位图，使跨两种索引的操作串行化。
  std::mutex& get_lock() {
    return lock;
  }

  // 以一整段为零点，以每个空闲块独立成段为满值。
  double _get_fragmentation() const {
    auto free_blocks = p2align(num_free, (uint64_t)block_size) / block_size;
    // 不超过一个完整块时没有可分散的空间。
    if (free_blocks <= 1) {
      return .0;
    }
    // 分子分母同时扣去首段，比较额外段数与最多可拆出的段数。
    return (static_cast<double>(range_tree.size() - 1) / (free_blocks - 1));
  }
  void _dump() const;
  // 供已有主树锁的路径同步遍历，避免重复加锁。
  void _foreach(std::function<void(uint64_t offset, uint64_t length)>) const;

  // 混合分配器据最短段决定是否先尝试位图，空树返回最大值。
  uint64_t _lowest_size_available() {
    auto rs = range_size_tree.begin();
    return rs != range_size_tree.end() ?
      rs->length() :
      std::numeric_limits<uint64_t>::max();
  }

  // 持锁循环取段并追加结果，允许部分满足请求。
  int64_t _allocate(
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector *extents);

  // 归还已整理的区间集合，逐段尝试合并。
  void _release(const release_set_t& release_set);
  // 直接接收物理段向量，混合路径可用它退回试分配结果。
  void _release(const PExtentVector&  release_set);
  // 调用者持锁拆除索引，不在这里重建计数。
  void _shutdown();

  // 从已定位的节点扣除半开区间，原迭代器可能失效。
  void _process_range_removal(uint64_t start, uint64_t end, range_tree_t::iterator& rs);
  // 严格删除要求请求完整包含在一个空闲段中。
  void _remove_from_tree(uint64_t start, uint64_t size);
  // 逐段区分树内命中与缺口，交给调用者决定如何处理缺口。
  void _try_remove_from_tree(uint64_t start, uint64_t size,
    std::function<void(uint64_t offset, uint64_t length, bool found)> cb);
  // 已持锁时仅汇总确实从树中取走的范围。
  int64_t _claim_range(uint64_t offset, uint64_t length,
                        PExtentVector *extents);

  // 混合实现持主锁读取此值后还需加上备用位图的余量。
  uint64_t _get_free() const {
    return num_free;
  }
};
