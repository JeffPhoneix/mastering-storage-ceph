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
#include "common/ceph_mutex.h"

/*
 * class Btree2Allocator
 *
 *
 */
// 主树对空闲段同时建立地址和长度索引，混合实现还能迁出小段。
class Btree2Allocator : public AllocatorBase, public AllocatorPerf {
  enum {
    // 十四个桶覆盖全部段长，超长段落在末桶。
    RANGE_SIZE_BUCKET_COUNT = 14,
  };
  // 插入、删除和查找共用按幂次增长的桶边界。
  const LenPartitionedSetTraitsPow2 myTraits;

public:
  // Making public to share with mempools
  // 用设备字节偏移表示半开区间。
  struct range_seg_t {
    // 将段对象的内存归入分配器内存池。
    MEMPOOL_CLASS_HELPERS();  ///< memory monitoring
    // 起点也用作地址树的键。
    uint64_t start;           ///< starting offset of this segment
    // 终点指向段外首字节。
    uint64_t end;	      ///< ending offset (non-inclusive)

    // Tree is sorted by offset, greater offsets at the end of the tree.
    // 两段首尾相接也判为左段在前。
    struct before_t {
      template<typename KeyLeft, typename KeyRight>
      bool operator()(const KeyLeft& lhs, const KeyRight& rhs) const {
        return lhs.end <= rhs.start;
      }
    };

    // Tree is sorted by size, larger chunks are at the end of the tree.
    // 桶内按长度排序，同长度再按地址区分。
    struct shorter_t {
      template<typename KeyType1, typename KeyType2>
      // 返回负一、零或一供树做三路比较。
      int compare(const KeyType1& lhs, const KeyType2& rhs) const {
        int64_t delta =
          int64_t(lhs.end) - int64_t(lhs.start) - int64_t(rhs.end) + int64_t(rhs.start);
        // 长度相等时比较起点，避免把不同空闲段当成同一键。
        if (delta == 0) {
          delta = (int64_t)lhs.start - (int64_t)rhs.start;
        }
        return delta ? delta / std::abs(delta) : 0;
      }
      template<typename KeyType>
      // 查找键沿用段之间的比较规则。
      int operator()(const range_seg_t& lhs, const KeyType& rhs) const {
        return compare(lhs, rhs);
      }
    };

    // 参数均为端点，默认空段可暂存待迁出的键。
    range_seg_t(uint64_t start = 0, uint64_t end = 0)
      : start{ start }, end{ end }
    {}
    // 端点差即分桶和记账的字节数。
    inline uint64_t length() const {
      return end - start;
    }
  };

public:
  // 指定设备容量、块大小、主树预算、大段权重及缓存开关。
  Btree2Allocator(CephContext* cct, int64_t device_size, int64_t block_size,
    uint64_t max_mem,
    double _rweight_factor,
    bool with_cache,
    std::string_view name);

  //
  //ctor intended for the usage from descendant (aka hybrid) class(es)
  // which provide handling for spilled over entries
  //
  // 混合模板经此入口启用缓存，派生类可再调整初始权重。
  Btree2Allocator(CephContext* cct, int64_t device_size, int64_t block_size,
    uint64_t max_mem,
    std::string_view name) :
    Btree2Allocator(cct, device_size, block_size, max_mem, 1.0, true, name) {
  }

  // 析构时释放缓存和双索引资源。
  ~Btree2Allocator() override {
    shutdown();
  }

  // 返回基础实现标识，混合派生类另有类型名。
  const char* get_type() const override
  {
    return "btree_v2";
  }
  // 初始化时直接把已知空闲范围交给树合并。
  void init_add_free(uint64_t offset, uint64_t length) override;
  // 从已登记的单个空闲段扣除指定范围。
  void init_rm_free(uint64_t offset, uint64_t length) override;

  // 追加物理段并返回实际字节数，允许少于请求量。
  int64_t allocate(
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector* extents) override;

  // 归还已可复用的区间，小批量先试缓存。
  void release(const release_set_t& release_set) override;

  // 只领取窗口内仍空闲的部分，允许跨过已占用的洞。
  int64_t claim_range(uint64_t offset, uint64_t length,
                       PExtentVector *extents) override;

  // 原子读取树与缓存合计字节，混合层另加位图余额。
  uint64_t get_free() override {
    return num_free;
  }
  // 在主锁下读取地址树段数，避免与切分交错。
  double get_fragmentation() override {
    std::lock_guard l(lock);
    return _get_fragmentation();
  }
  size_t get_cache_hit_count() const {
    return cache ? cache->get_hit_count() : 0;
  }

  void dump() override {
    std::lock_guard l(lock);
    _dump();
  }
  // 持主锁同步回调，调用方不能重入需要该锁的操作。
  void foreach(
      std::function<void(uint64_t offset, uint64_t length)> notify) override {
    std::lock_guard l(lock);
    _foreach(notify);
  }
  // 按地址输出窗口内空闲段并返回续扫位置。
  uint64_t get_free_extents(
    uint64_t range_begin,
    uint64_t range_end,
    size_t max_count,
    free_extent_vector_t* out) override;
  // 串行清理主树，调用方需先停止绕过主锁的缓存访问。
  void shutdown() override {
    std::lock_guard l(lock);
    _shutdown();
  }

private:
  // 借用运行上下文供日志和后备分配器使用。
  CephContext* cct = nullptr;
  // 本对象拥有缓存，空指针表示释放直接进树。
  AllocatorBase::OpportunisticExtentCache* cache = nullptr;
  // 保护双索引和权重，缓存快路径另用内部同步。
  std::mutex lock;

  // 两类树节点统一计入分配器内存池。
  template<class T>
  using pool_allocator = mempool::bluestore_alloc::pool_allocator<T>;
  // 从起始字节映射到排他终点，供查找邻段和裁剪。
  using range_tree_t =
    btree::btree_map<
      uint64_t, // start
      uint64_t, // end
      std::less<uint64_t>,
      pool_allocator<std::pair<uint64_t, uint64_t>>>;
  // 通过迭代器传递删除后的后继或插入提示。
  using range_tree_iterator = range_tree_t::iterator;
  // 每个留在主树的段在这里恰有一个起点。
  range_tree_t range_tree;    ///< main range tree

  //
  // The range_size_tree should always contain the
  // same number of segments as the range_tree.
  // The only difference is that the range_size_tree
  // is ordered by segment sizes.
  //
  // 桶内有序集合支持按长度求下界和从两端取段。
  using range_size_tree_t =
    btree::btree_set<
      range_seg_t,
      range_seg_t::shorter_t,
      pool_allocator<range_seg_t>>;
  // 下标由段长决定，合并或切分后需重新选桶。
  std::vector<range_size_tree_t> range_size_set;

  // 缓存命中也增减余额，故不能仅靠主锁保护。
  std::atomic<uint64_t> num_free = 0;     ///< total bytes in freelist

  //
  // Max amount of range entries allowed. 0 - unlimited
  //
  // 按段对象估算的条目预算，零关闭数量限制。
  uint64_t range_count_cap = 0;

  // 以1 MiB为界，等于阈值的段归小段侧。
  const uint64_t weight_center = 1ull << 20; // 1M
  // 主树小段字节之和，不计缓存和位图。
  uint64_t lsum = 0;
  // 主树中超过阈值的字节之和。
  uint64_t rsum = 0;
  // 大段侧的倍率只影响选取顺序。
  double rweight_factor = 0;
  // 小段侧还计入已转到位图的空闲量。
  uint64_t left_weight() const {
    return lsum + _get_spilled_over();
  }
  // 大段总量乘倍率后按整数参与比较。
  uint64_t right_weight() const {
    return rsum * rweight_factor;
  }
protected:
  // 小批释放借用固定容量的栈上数组。
  static const uint64_t pextent_array_size = 64;
  // 数组只保存输入条目地址，需在释放返回前用完。
  typedef std::array <const release_set_t::value_type*, pextent_array_size> PExtentArray;

  // 混合层用配置值替换默认倍率。
  void set_weight_factor(double _rweight_factor) {
    rweight_factor = _rweight_factor;
  }

  // 后备位图沿用主树上下文。
  CephContext* get_context() {
    return cct;
  }
  // 混合层复用主锁串行化跨层转移。
  std::mutex& get_lock() {
    return lock;
  }
  // 返回最短段所在桶，通过参数交出段位置。
  range_size_tree_t* _get_lowest(range_size_tree_t::iterator* rs_p) {
    // 从小到大扫描，首个非空桶的首项即全树最短段。
    for (auto& t : range_size_set) {
      if (t.begin() != t.end()) {
        *rs_p = t.begin();
        return &t;
      }
    }
    // 空树没有可迁出的候选。
    return nullptr;
  }
  // 供混合层比较请求量与主树最短段。
  uint64_t _lowest_size_available() {
    range_size_tree_t::iterator rs_p;
    // 找到有效桶才能读取输出迭代器。
    if (_get_lowest(&rs_p) != nullptr) {
      return rs_p->length();
    }
    // 空树返回最大值，使普通请求优先尝试有余额的位图。
    return std::numeric_limits<uint64_t>::max();
  }
  // 供持锁的混合层读取主分配器余额。
  uint64_t _get_free() const {
    return num_free;
  }
  // 用额外段数占最多可增加段数的比例估算碎片率。
  double _get_fragmentation() const {
    // 空闲块数含缓存，段数只取地址树，空树时需留意下方无符号减一。
    auto free_blocks = p2align(num_free.load(), (uint64_t)block_size) / block_size;
    // 不足两块时直接返回零，避开零分母。
    if (free_blocks <= 1) {
      return .0;
    }
    return (static_cast<double>(range_tree.size() - 1) / (free_blocks - 1));
  }

  // 调用方持主锁清理缓存及索引。
  void _shutdown();

  void _dump(bool full = true) const;
  // 先遍历树再遍历缓存，不保证全局地址顺序。
  void _foreach(std::function<void(uint64_t offset, uint64_t length)>);

  // 持主锁按单段上限分轮分配。
  int64_t _allocate(
    uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector* extents);

  // 将整个区间集合归还主树。
  void _release(const release_set_t& release_set);
  // 回滚时直接接收已分配的物理段。
  void _release(const PExtentVector& release_set);
  // 仅归还小批量中缓存拒收的条目。
  void _release(size_t count, const release_set_entry_t** to_release);

  /*
   * overridables for HybridAllocator
   */
   // called when extent to be released/marked free
  // 混合层可先收回位图邻段再合并。
  virtual void _add_to_tree(uint64_t start, uint64_t size);
  // 基类没有后备存储，迁出必须由派生层接管。
  virtual void _spillover_range(uint64_t start, uint64_t end) {
    // this should be overriden when range count cap is present,
    // i.e. (range_count_cap > 0)
    ceph_assert(false);
  }
  // to be overriden by Hybrid wrapper
  // 独立主树没有额外位图余额。
  virtual uint64_t _get_spilled_over() const {
    return 0;
  }
  // 向小段方向搜索越界后由混合层尝试位图。
  virtual uint64_t _spillover_allocate(uint64_t want,
    uint64_t unit,
    uint64_t max_alloc_size,
    int64_t  hint,
    PExtentVector* extents) {
    // this should be overriden when range count cap is present,
    // i.e. (range_count_cap > 0)
    // 基类未实现后备分配，调用会触发断言。
    ceph_assert(false);
    return 0;
  }

  /*
   * Used exclusively from HybridAllocator
   */
  // 分别回调命中段和缺口，标志表示是否已从树中扣除。
  void _try_remove_from_tree(uint64_t start, uint64_t size,
    std::function<void(uint64_t offset, uint64_t length, bool found)> cb);
  // 持锁领取范围内的空闲交集并返回实际字节数。
  int64_t _claim_range(uint64_t offset, uint64_t length,
                        PExtentVector *extents);
  // 供混合层判断是否逐段尝试缓存。
  bool has_cache() const {
    return !!cache;
  }
  // 缓存接收成功才增加余额，失败段仍须入树。
  bool try_put_cache(uint64_t start, uint64_t len) {
    bool ret = cache && cache->try_put(start, len);
    if (ret) {
      num_free += len;
    }
    return ret;
  }
  // 按长度取整段，只有命中才扣减余额。
  bool try_get_from_cache(uint64_t* res_offset, uint64_t want) {
    bool ret = cache && cache->try_get(res_offset, want);
    if (ret) {
      num_free -= want;
    }
    return ret;
  }

private:
  // 从请求桶出发选择空闲段，搜索中可转向后备层。
  int64_t __allocate(size_t bucket0,
    uint64_t size,
    uint64_t unit,
    PExtentVector* extents);

  // 方向决定取桶首、桶尾或按请求长度查找。
  inline range_size_tree_t::iterator _pick_block(int distance,
    range_size_tree_t* tree, uint64_t size);

  // 按起点和长度严格删除，要求单段完整覆盖。
  inline void _remove_from_tree(uint64_t start, uint64_t size);
  // 已知地址节点时补查长度桶，后两参数为半开端点。
  inline range_tree_iterator _remove_from_tree(range_tree_iterator rt_p,
    uint64_t start, uint64_t end);
  // 双索引均已定位时直接删除并重插残余。
  inline range_tree_iterator _remove_from_tree(range_size_tree_t* rs_tree,
    range_size_tree_t::iterator rs,
    range_tree_iterator rt_p,
    uint64_t start, uint64_t end);

  // 为已有地址条目补建长度索引或迁出该段。
  inline void _try_insert_range(const range_seg_t& rs);
  // 判断是否留树，传入位置指针时还负责写入双索引。
  inline bool __try_insert_range(const range_seg_t& rs,
    range_tree_iterator* insert_pos);

  // 入桶时增加余额及相应侧的权重。
  inline void _range_size_tree_add(const range_seg_t& r);
  // 用完整段键查找待删除的桶项。
  inline void _range_size_tree_rm(const range_seg_t& rs);
  // 已定位桶项时直接扣账和删除。
  inline void _range_size_tree_rm(range_size_tree_t* rs_tree,
    range_size_tree_t::iterator rs);
};
