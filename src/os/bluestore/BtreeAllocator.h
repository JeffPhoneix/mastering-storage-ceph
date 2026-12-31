// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <mutex>
#include "include/cpp-btree/btree_map.h"
#include "include/cpp-btree/btree_set.h"
#include "Allocator.h"
#include "AllocatorBase.h"
#include "os/bluestore/bluestore_types.h"
#include "include/mempool.h"

// 对同一批空闲段分别按地址和长度建树，按空间压力切换选段方式。
class BtreeAllocator : public AllocatorBase, public AllocatorPerf {
  // 地址树中的一段以设备字节偏移表示。
  struct range_seg_t {
    // 起点是地址树的唯一键。
    uint64_t start;   ///< starting offset of this segment
    // 排他终点可与下一段起点直接比较。
    uint64_t end;     ///< ending offset (non-inclusive)

    // 构造时传入两端，第二个值不是长度。
    range_seg_t(uint64_t start, uint64_t end)
      : start{start},
        end{end}
    {}
    // 由端点差得到长度索引需要的字节数。
    inline uint64_t length() const {
      return end - start;
    }
  };

  // 长度树键由段长和起点组成，等长段可以同时存在。
  struct range_value_t {
    // 主排序键表示连续可用的字节数。
    uint64_t size;
    // 次排序键也用于回查地址树。
    uint64_t start;
    // 由地址端点构造查找键，传零起点时可查指定长度的下界。
    range_value_t(uint64_t start, uint64_t end)
      : size{end - start},
        start{start}
    {}
    // 删除旧段时从保留的原边界恢复长度键。
    range_value_t(const range_seg_t& rs)
      : size{rs.length()},
        start{rs.start}
    {}
  };
  // do the radix sort
  // 长度树使用三路比较确定键的相对位置。
  struct compare_range_value_t {
    // 比较结果的符号决定在树中向哪一侧查找。
    int operator()(const range_value_t& lhs,
                   const range_value_t& rhs) const noexcept {
      // 较短段排在前面，便于选取能容纳请求的最小段。
      if (lhs.size < rhs.size) {
        return -1;
      } else if (lhs.size > rhs.size) {
        return 1;
      }
      // 等长时让较低地址在前，只有起点也相同才是同一个键。
      if (lhs.start < rhs.start) {
        return -1;
      } else if (lhs.start > rhs.start) {
        return 1;
      } else {
        return 0;
      }
    }
  };
protected:
  /*
  * ctor intended for the usage from descendant class(es) which
  * provides handling for spilled over entries
  * (when entry count >= max_entries)
  */
  // 受保护入口把字节预算换算为段数，当前插入路径未使用此限制。
  BtreeAllocator(CephContext* cct, int64_t device_size, int64_t block_size,
    uint64_t max_mem,
    std::string_view name);

public:
  // 工厂使用公开构造入口，初始空闲范围由调用方补入。
  BtreeAllocator(CephContext* cct, int64_t device_size, int64_t block_size,
                 std::string_view name);
  // 析构时清理两棵树。
  ~BtreeAllocator();
  // 返回工厂选择此实现时使用的名称。
  const char* get_type() const override
  {
    return "btree";
  }
  // 可分多次取得物理段，返回实际追加的字节数或空间不足。
  int64_t allocate(
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector *extents) override;
  // 一次归还一组已可复用的区间。
  void release(const interval_set<uint64_t>& release_set) override;

  // 只领取给定窗口内的空闲交集，允许返回零。
  int64_t claim_range(uint64_t offset, uint64_t length,
                      PExtentVector *extents) override;

  // 读取双索引共同表示的空闲字节总数。
  uint64_t get_free() override;
  // 以空闲段数相对空闲块数估算碎片率。
  double get_fragmentation() override;

  void dump() override;
  // 按地址顺序同步回调每个空闲段。
  void foreach(
    std::function<void(uint64_t offset, uint64_t length)> notify) override;
  // 输出查询窗口内的空闲段，返回下一未读位置。
  uint64_t get_free_extents(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    free_extent_vector_t* out) override;
  // 初始化时登记已知空闲范围。
  void init_add_free(uint64_t offset, uint64_t length) override;
  // 严格扣除一段已知完全空闲的范围。
  void init_rm_free(uint64_t offset, uint64_t length) override;
  // 停用时清空索引，不能据此重置分配器重新使用。
  void shutdown() override;

private:
  // pick a range by search from cursor forward
  // 从游标起按地址循环找首个足额段，命中时推进游标。
  uint64_t _pick_block_after(
    uint64_t *cursor,
    uint64_t size,
    uint64_t align);
  // pick a range with exactly the same size or larger
  // 从长度下界起选最小足额段，不更新地址游标。
  uint64_t _pick_block_fits(
    uint64_t size,
    uint64_t align);
  // 领取单个连续段，状态码与实际起点、长度分开返回。
  int _allocate(
    uint64_t size,
    uint64_t unit,
    int64_t  hint,
    uint64_t *offset,
    uint64_t *length);

  // 两套树的节点统一计入分配器内存池。
  template<class T>
  using pool_allocator = mempool::bluestore_alloc::pool_allocator<T>;
  // 键是段首偏移，值是排他终点。
  using range_tree_t =
    btree::btree_map<
      uint64_t /* start */,
      uint64_t /* end */,
      std::less<uint64_t>,
      pool_allocator<std::pair<uint64_t, uint64_t>>>;
  // 地址索引用于定位邻段、切分与顺序扫描。
  range_tree_t range_tree;    ///< main range tree
  /*
   * The range_size_tree should always contain the
   * same number of segments as the range_tree.
   * The only difference is that the range_size_tree
   * is ordered by segment sizes.
   */
  // 有序集合以段长为主键，支持直接取得最大连续空间。
  using range_size_tree_t =
    btree::btree_set<
      range_value_t /* size, start */,
      compare_range_value_t,
      pool_allocator<range_value_t>>;
  // 每个地址条目在长度树都有一个对应键。
  range_size_tree_t range_size_tree;

  // 只按实际归还或取走的字节增减，合并邻段不重复计数。
  uint64_t num_free = 0;     ///< total bytes in freelist

  /*
   * This value defines the number of elements in the ms_lbas array.
   * The value of 64 was chosen as it covers all power of 2 buckets
   * up to UINT64_MAX.
   * This is the equivalent of highest-bit of UINT64_MAX.
   */
  // 六十四个位置覆盖非零长度的全部最高有效位下标。
  static constexpr unsigned MAX_LBAS = 64;
  // 每个长度级别独立保存下次按地址搜索的起点，初值为零。
  uint64_t lbas[MAX_LBAS] = {0};

  /*
   * Minimum size which forces the dynamic allocator to change
   * it's allocation strategy.  Once the allocator cannot satisfy
   * an allocation of this size then it switches to using more
   * aggressive strategy (i.e search by size rather than offset).
   */
  // 最大空闲段短于此字节阈值时优先按长度找段。
  uint64_t range_size_alloc_threshold = 0;
  /*
   * The minimum free space, in percent, which must be available
   * in allocator to continue allocations in a first-fit fashion.
   * Once the allocator's free space drops below this level we dynamically
   * switch to using best-fit allocations.
   */
  // 整数空闲百分比低于此值也会切换到长度树。
  int range_size_alloc_free_pct = 0;

  /*
  * Max amount of range entries allowed. 0 - unlimited
  */
  // 构造时记录的段数预算，公开入口传零。
  int64_t range_count_cap = 0;

private:
  // 借用上下文读取策略配置并记录日志。
  CephContext* cct;
  // 同步保护双索引、空闲总量及跨请求保留的查找游标。
  std::mutex lock;

  // 持锁计算相对单段状态多出的碎片比例。
  double _get_fragmentation() const {
    // 把空闲字节向下折算成设备整块。
    auto free_blocks = p2align(num_free, (uint64_t)block_size) / block_size;
    // 零块或一块无法再拆成多个整块区间。
    if (free_blocks <= 1) {
      return .0;
    }
    return (static_cast<double>(range_tree.size() - 1) / (free_blocks - 1));
  }
  void _dump() const;

  // 取最短段字节数，空树用无符号最大值表示无候选。
  uint64_t _lowest_size_available() const {
    // 长度树首项就是最短段。
    auto rs = range_size_tree.begin();
    return rs != range_size_tree.end() ?
      rs->size :
      std::numeric_limits<uint64_t>::max();
  }

  // 持锁分轮追加物理段，遇到失败保留先前进展。
  int64_t _allocate(
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector *extents);

  // 从区间集合逐项归还并合并邻段。
  void _release(const interval_set<uint64_t>& release_set);
  // 直接接收以偏移、长度表示的物理段列表。
  void _release(const PExtentVector&  release_set);
  // 持锁撤销两套空闲索引。
  void _shutdown();

  // called when extent to be released/marked free
  // 插入前检查两侧是否相邻，再同步修改两棵树。
  void _add_to_tree(uint64_t start, uint64_t size);
  // 从已定位段裁掉半开范围，保留未被领取的两侧。
  void _process_range_removal(uint64_t start, uint64_t end, range_tree_t::iterator rs);
  // 按起点和长度严格删除，要求一个节点覆盖整个范围。
  void _remove_from_tree(uint64_t start, uint64_t size);
  // 持锁收集指定窗口内已扣除的物理段。
  int64_t _claim_range(uint64_t offset, uint64_t length,
    PExtentVector *extents);

  // 内部读取余额时由外层负责同步。
  uint64_t _get_free() const {
    return num_free;
  }

protected:
  // 按顺序报告已扣除段和缺口，回调末参区分两者。
  void _try_remove_from_tree(uint64_t start, uint64_t size,
    std::function<void(uint64_t offset, uint64_t length, bool found)> cb);
};
