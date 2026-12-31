// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include "extent_allocator.h"
#include "include/ceph_assert.h"
#include "include/buffer_fwd.h"
#include "crimson/osd/exceptions.h"

#include "crimson/os/seastore/transaction.h"
#include <string.h>
#include "include/buffer.h"

#include <boost/intrusive/avl_set.hpp>
#include <optional>
#include <vector>

namespace crimson::os::seastore {

// 两棵树共用一个空闲区间节点，各用独立挂钩维护顺序。
struct extent_range_t {
  // 设备上的首字节偏移。
  rbm_abs_addr start;
  // 尾后偏移可直接与右邻起点比较。
  rbm_abs_addr end;

  // 构造时传入两端地址，第二项是排他上界。
  extent_range_t(rbm_abs_addr start, rbm_abs_addr end) :
    start(start), end(end)
  {}

  // 地址索引仅对互不重叠的空闲段建立顺序。
  struct before_t {
    // 相接的区间有序，相交的查询键与节点互不在对方之前。
    template<typename KeyLeft, typename KeyRight>
    bool operator()(const KeyLeft& lhs, const KeyRight& rhs) const {
      return lhs.end <= rhs.start;
    }
  };
  // 在地址树中定位相邻空洞。
  boost::intrusive::avl_set_member_hook<> offset_hook;

  // 长度索引让足够大的最短空洞排在查找下界处。
  struct shorter_t {
    // 查询键只需提供两端偏移即可参与比较。
    template<typename KeyType>
    bool operator()(const extent_range_t& lhs, const KeyType& rhs) const {
      auto lhs_size = lhs.length(); 
      auto rhs_size = rhs.end - rhs.start;
      // 优先按字节长度升序排列。
      if (lhs_size < rhs_size) {
	return true;
      } else if (lhs_size > rhs_size) {
	return false;
      } else {
	// 起点打破等长时的平局，避免不同空洞被当作同一键。
	return lhs.start < rhs.start;
      }
    }
  };

  // 半开区间两端之差就是可分配字节数。
  size_t length() const {
    return end - start;
  }
  // 同一节点还要按长度排序，不能复用地址树挂钩。
  boost::intrusive::avl_set_member_hook<> size_hook;
};

/*
 * This is the simplest version of avlallocator from bluestore's avlallocator
 */
// 分片内同步更新两棵空闲树，选址和扣账之间没有异步等待。
class AvlAllocator : public ExtentAllocator {
public:
  // 详细模式额外记录已取出但未确认的地址。
  AvlAllocator(bool detailed) :
    detailed(detailed) {}
  // 只接受一次可满足的连续分配。
  std::optional<interval_set<rbm_abs_addr>> alloc_extent(
    size_t size) final;
  // 从提示位置开始尝试，必要时拆成多段。
  std::optional<interval_set<rbm_abs_addr>> alloc_extents(
    size_t size, rbm_abs_addr hint) final;

  // 将归还区间与相接的空洞合并。
  void free_extent(rbm_abs_addr addr, size_t size) final;
  // 从空闲树扣除恢复扫描发现的占用。
  void mark_extent_used(rbm_abs_addr addr, size_t size) final;
  // 用一段完整空闲区初始化空树。
  void init(rbm_abs_addr addr, size_t size, size_t b_size);

  // 侵入式容器仅负责摘链，由此回收节点内存。
  struct dispose_rs {
    // 释放前同一节点的两个挂钩都应已摘除。
    void operator()(extent_range_t* p)
    {
      delete p;
    }
  };

  // 析构也清理未显式关闭的空闲树。
  ~AvlAllocator() {
    close();
  }

  // 清空两套索引并使管理范围归零。
  void close() {
    // 这里只检查未启用跟踪时集合为空，详细模式下没有清空预留集合。
    if (!detailed) {
      assert(reserved_extent_tracker.size() == 0);
    }
    // 先解除长度挂钩，再由地址树逐个销毁共享节点。
    extent_size_tree.clear();
    extent_tree.clear_and_dispose(dispose_rs{});
    // 清零容量和边界，后续使用需重新初始化。
    total_size = 0;
    block_size = 0;
    available_size = 0;
    base_addr = 0;
  }

  // 返回已扣除预留区间的空闲字节总量。
  uint64_t get_available_size() const final {
    return available_size;
  }

  // 多段请求每轮最多选取这么多字节。
  uint64_t get_max_alloc_size() const final {
    return max_alloc_size;
  }

  // 仅完全落入同一空闲段才算空闲。
  bool is_free_extent(rbm_abs_addr start, size_t size);

  // 提交时仅撤去预留标记，空间仍在空闲树之外。
  void complete_allocation(rbm_abs_addr start, size_t size) final {
    // 详细模式要求整个确认范围都已预留。
    if (detailed) {
      assert(reserved_extent_tracker.contains(start, size));
      reserved_extent_tracker.erase(start, size);
    }
  }

  // 查询整段是否仍在等待确认。
  bool is_reserved_extent(rbm_abs_addr start, size_t size) {
    if (detailed) {
      return reserved_extent_tracker.contains(start, size);
    } 
    // 关闭跟踪时无法单独识别预留状态。
    return false;
  }

  // 先辨认预留，再检查空闲，剩余情况按已分配返回。
  rbm_extent_state_t get_extent_state(rbm_abs_addr addr, size_t size) final {
    if (is_reserved_extent(addr, size)) {
      return rbm_extent_state_t::RESERVED;
    // 只有空闲段覆盖整个查询范围才返回空闲。
    } else if (is_free_extent(addr, size)) {
      return rbm_extent_state_t::FREE;
    }
    return rbm_extent_state_t::ALLOCATED;
  }

  // 管理区尾后地址兼作连续查找失败的哨兵。
  rbm_abs_addr get_end() const {
    return base_addr + total_size;
  }

private:
  // 插入归还范围并处理左右相邻区间。
  void _add_to_tree(rbm_abs_addr start, size_t size);

  // 原区间离开长度索引时先扣除整段容量。
  void _extent_size_tree_rm(extent_range_t& r) {
    // 防止无符号空闲计数下溢。
    ceph_assert(available_size >= r.length());
    available_size -= r.length();
    extent_size_tree.erase(r);
  }

  // 插入拆分或合并后的新节点时按新长度记账。
  void _extent_size_tree_try_insert(extent_range_t& r) {
    extent_size_tree.insert(r);
    available_size += r.length();
  }

  // 从单个空闲段中切除指定范围。
  void _remove_from_tree(rbm_abs_addr start, rbm_abs_addr size);
  // 要求完整命中，返回设备偏移或尾后哨兵。
  rbm_abs_addr find_block(size_t size);
  // 起点既传入提示又接收实际地址，返回值是本轮取得的长度。
  extent_len_t find_block(size_t size, rbm_abs_addr &start);

  // 地址树用区间先后关系查找覆盖范围及前后邻居。
  using extent_tree_t = 
    boost::intrusive::avl_set<
      extent_range_t,
      boost::intrusive::compare<extent_range_t::before_t>,
      boost::intrusive::member_hook<
	extent_range_t,
	boost::intrusive::avl_set_member_hook<>,
	&extent_range_t::offset_hook>>;
  // 销毁共享节点的职责留给地址树。
  extent_tree_t extent_tree;    

  // 长度树以长度和起点共同区分节点。
  using extent_size_tree_t = 
    boost::intrusive::avl_set<
      extent_range_t,
      boost::intrusive::compare<extent_range_t::shorter_t>,
      boost::intrusive::member_hook<
	extent_range_t,
	boost::intrusive::avl_set_member_hook<>,
	&extent_range_t::size_hook>>;
  // 反向首项给出最大连续空洞。
  extent_size_tree_t extent_size_tree;

  // 请求长度与分割边界的对齐字节数。
  uint64_t block_size = 0;
  // 随长度树节点增减维护的空闲字节和。
  uint64_t available_size = 0;
  // 初始化时划给本分配器的数据区字节数。
  uint64_t total_size = 0;
  // 数据区首字节，也是等长查找键的最小起点。
  uint64_t base_addr = 0;
  // 单轮上限为 4 MiB，相邻结果仍可能合并成更长区间。
  uint64_t max_alloc_size = 4 << 20;
  // 由管理器传入，控制预留状态是否单独可见。
  bool detailed;
  // 按绝对偏移保存尚未确认或撤销的预留范围。
  interval_set<rbm_abs_addr> reserved_extent_tracker; 
};

}
