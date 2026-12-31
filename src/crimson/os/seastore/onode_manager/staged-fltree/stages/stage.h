// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cassert>
#include <compare>
#include <optional>
#include <ostream>
#include <sstream>
#include <type_traits>

#include "common/likely.h"

#include "sub_items_stage.h"
#include "item_iterator_stage.h"

namespace crimson::os::seastore::onode {

// 本段查找同时返回下界槽号和是否相等，后者决定能否沿当前前缀下降。
struct search_result_bs_t {
  // 未命中时可等于搜索区间的右端点。
  index_t index;
  // 只描述本段相等与否，完整键仍可能在后续段分出大小。
  MatchKindBS match;
};
// 在左闭右开的槽号区间内查找首个不小于搜索键的键段。
template <typename FGetKey>
search_result_bs_t binary_search(
    const key_hobj_t& key,
    index_t begin, index_t end, FGetKey&& f_get_key) {
  assert(begin <= end);
  // 每次排除一半候选，空区间直接给出插入位置。
  while (begin < end) {
    auto total = begin + end;
    auto mid = total >> 1;
    // do not copy if return value is reference
    // 通过容器回调读取中点，保留该布局返回引用或值的方式。
    decltype(f_get_key(mid)) target = f_get_key(mid);
    auto match = key <=> target;
    // 搜索键较小时中点仍可能是下界，收缩右端到该槽。
    if (match == std::strong_ordering::less) {
      end = mid;
    } else if (match == std::strong_ordering::greater) {
      // 中点严格偏小，连同左侧各槽一起排除。
      begin = mid + 1;
    } else {
      // 同一容器内键段有序且唯一，相等即可停止。
      return {mid, MatchKindBS::EQ};
    }
  }
  // 两端重合时保留下界，即使没有相等项也可据此插入。
  return {begin , MatchKindBS::NE};
}

// 在单调增长的累计字节数中找不超过目标的最靠右边界。
template <typename PivotType, typename FGet>
search_result_bs_t binary_search_r(
    index_t rend, index_t rbegin, FGet&& f_get, const PivotType& key) {
  assert(rend <= rbegin);
  while (rend < rbegin) {
    // 中点向上取整，左右相邻时仍能试探右端并缩小范围。
    auto total = rend + rbegin + 1;
    auto mid = total >> 1;
    // do not copy if return value is reference
    // 回调按候选槽号计算保留在左侧的字节数。
    decltype(f_get(mid)) target = f_get(mid);
    int match = target - key;
    // 尚未达到目标时保留中点，继续试探更靠右的边界。
    if (match < 0) {
      rend = mid;
    } else if (match > 0) {
      // 已超出目标，中点及其右侧都不能作为预算内的边界。
      rbegin = mid - 1;
    } else {
      // 恰好达到目标，无需再向邻项试探。
      return {mid, MatchKindBS::EQ};
    }
  }
  // 未精确命中时返回预算内的边界，后续还可比较相邻切法。
  return {rbegin, MatchKindBS::NE};
}

// 根据首次不同的字段判断搜索键是否满足该布局隐含的公共前缀。
inline bool matchable(field_type_t type, match_stat_t mstat) {
  assert(mstat >= MSTAT_MIN && mstat <= MSTAT_MAX);
  /*
   * compressed prefix by field type:
   * N0: NONE
   * N1: pool/shard
   * N2: pool/shard crush
   * N3: pool/shard crush ns/oid
   *
   * if key matches the node's compressed prefix, return true
   * else, return false
   */
#ifndef NDEBUG
  if (mstat == MSTAT_END) {
    assert(type == field_type_t::N0);
  }
#endif
  // 布局编号越大，省略的前缀越长，允许出现差异的范围越小。
  return mstat + to_unsigned(type) < 4;
}

// 核对下界与搜索键的首个差异段，尾后没有可比的索引键。
inline void assert_mstat(
    const key_hobj_t& key,
    const key_view_t& index,
    match_stat_t mstat) {
  assert(mstat >= MSTAT_MIN && mstat <= MSTAT_LT2);
  // key < index ...
  // 先验证指定段确实严格偏大，相等状态留给下一轮检查。
  switch (mstat) {
   case MSTAT_EQ:
    break;
   case MSTAT_LT0:
    assert(key < index.snap_gen_packed());
    break;
   case MSTAT_LT1:
    assert(key < index.ns_oid_view());
    break;
   case MSTAT_LT2:
    // 左段可能省略分片和池，此时只能直接核对哈希。
    if (index.has_shard_pool()) {
      assert((key < shard_pool_crush_t{
               index.shard_pool_packed(), index.crush_packed()}));
    } else {
      assert(key < index.crush_packed());
    }
    break;
   default:
    ceph_abort_msg("impossible path");
  }
  // key == index ...
  // 利用分支贯穿依次验证差异段之前仍可见的各段相等。
  switch (mstat) {
   case MSTAT_EQ:
    assert(key == index.snap_gen_packed());
   case MSTAT_LT0:
    // 遇到布局省略的前缀就停止，避免取不存在的字段。
    if (!index.has_ns_oid())
      break;
    // 字符串上界哨兵也能代表该层边界，不能一律要求字面相等。
    assert(index.ns_oid_view().type() == ns_oid_view_t::Type::MAX ||
           key == index.ns_oid_view());
   case MSTAT_LT1:
    if (!index.has_crush())
      break;
    assert(key == index.crush_packed());
    // 仅在节点实际存有分片和池时继续比较。
    if (!index.has_shard_pool())
      break;
    assert(key == index.shard_pool_packed());
   default:
    break;
  }
}

#define NXT_STAGE_T staged<next_param_t>

// 向外层报告子容器应整组移除、整组保留还是按字节缩短。
enum class TrimType { BEFORE, AFTER, AT };

/**
 * staged
 *
 * Implements recursive logic that modifies or reads the node layout
 * (N0/N1/N2/N3 * LEAF/INTERNAL) with the multi-stage design. The specific
 * stage implementation is flexible. So the implementations for different
 * stages can be assembled independently, as long as they follow the
 * definitions of container interfaces.
 *
 * Multi-stage is designed to index different portions of onode keys
 * stage-by-stage. There are at most 3 stages for a node:
 * - STAGE_LEFT:   index shard-pool-crush for N0, or index crush for N1 node;
 * - STAGE_STRING: index ns-oid for N0/N1/N2 nodes;
 * - STAGE_RIGHT:  index snap-gen for N0/N1/N2/N3 nodes;
 *
 * The intention is to consolidate the high-level indexing implementations at
 * the level of stage, so we don't need to write them repeatedly for every
 * stage and for every node type.
 */
// 把节点内的各段容器串成同一套递归读写接口，每次下降仍在同一节点内。
template <typename Params>
struct staged {
  static_assert(Params::STAGE >= STAGE_BOTTOM);
  static_assert(Params::STAGE <= STAGE_TOP);
  // 本段的物理布局负责解释槽号和搬移字节。
  using container_t = typename Params::container_t;
  // 读取键段时沿用容器规定的视图或引用类型。
  using key_get_type = typename container_t::key_get_type;
  // 下一段沿用节点种类，切换到该前缀下的容器。
  using next_param_t = typename Params::next_param_t;
  // 位置只包含当前段及其后缀。
  using position_t = staged_position_t<Params::STAGE>;
  // 下界结果按本层路径深度和节点值类型组合。
  using result_t = staged_result_t<Params::NODE_TYPE, Params::STAGE>;
  // 写入时接收子地址或叶值配置。
  using value_input_t = value_input_type_t<Params::NODE_TYPE>;
  // 读取时返回节点内紧凑地址或值头的指针。
  using value_t = value_type_t<Params::NODE_TYPE>;
  // 按容器能力选择下标访问或顺序遍历。
  static constexpr auto CONTAINER_TYPE = container_t::CONTAINER_TYPE;
  // 最内层直接持有值，递归操作在此收束。
  static constexpr bool IS_BOTTOM = (Params::STAGE == STAGE_BOTTOM);
  // 节点种类决定槽内值的解释方式。
  static constexpr auto NODE_TYPE = Params::NODE_TYPE;
  // 本层编号同时用于标记首个不同的键段。
  static constexpr auto STAGE = Params::STAGE;

  // 将假想插入后的分界换回原容器槽号，并判断新键属于哪一侧。
  template <bool is_exclusive>
  static void _left_or_right(index_t& split_index, index_t insert_index,
                             std::optional<bool>& is_insert_left) {
    assert(!is_insert_left.has_value());
    assert(is_valid_index(split_index));
    // 本层新增独立槽时，分界与插入点重合意味着新槽在右侧。
    if constexpr (is_exclusive) {
      if (split_index <= insert_index) {
        // ...[s_index-1] |!| (i_index) [s_index]...
        // offset i_position to right
        is_insert_left = false;
      } else {
        // ...[s_index-1] (i_index)) |?[s_index]| ...
        // ...(i_index)...[s_index-1] |?[s_index]| ...
        is_insert_left = true;
        // 左侧已计入虚拟新槽，读取原容器前须扣掉这一槽。
        --split_index;
      }
    } else {
      // 新键只扩充已有前缀时，本层槽数不变。
      if (split_index < insert_index) {
        // ...[s_index-1] |?[s_index]| ...[(i_index)[s_index_k]...
        is_insert_left = false;
      } else if (split_index > insert_index) {
        // ...[(i_index)s_index-1] |?[s_index]| ...
        // ...[(i_index)s_index_k]...[s_index-1] |?[s_index]| ...
        is_insert_left = true;
      } else {
        // 分界穿过插入所在组，留给下一段决定左右归属。
        // ...[s_index-1] |?[(i_index)s_index]| ...
        // i_to_left = std::nullopt;
      }
    }
  }

  // 两种访问方式向上提供相同的查找、切分和写入接口。
  template <ContainerType CTYPE, typename Enable = void> class _iterator_t;
  // 可随机访问的容器用槽号定位，允许停在键数所指的尾后位置。
  template <ContainerType CTYPE>
  class _iterator_t<CTYPE, std::enable_if_t<CTYPE == ContainerType::INDEXABLE>> {
   /*
    * indexable container type system:
    *   CONTAINER_TYPE = ContainerType::INDEXABLE
    *   keys() const -> index_t
    *   operator[](index_t) const -> key_get_type
    *   size_before(index_t) const -> extent_len_t
    *   size_overhead_at(index_t) const -> node_offset_t
    *   (IS_BOTTOM) get_p_value(index_t) const -> const value_t*
    *   (!IS_BOTTOM) size_to_nxt_at(index_t) const -> node_offset_t
    *   (!IS_BOTTOM) get_nxt_container(index_t) const
    *   encode(p_node_start, encoded)
    *   decode(p_node_start, node_size, delta) -> container_t
    * static:
    *   header_size() -> node_offset_t
    *   estimate_insert(key, value) -> node_offset_t
    *   (IS_BOTTOM) insert_at(mut, src, key, value,
    *                         index, size, p_left_bound) -> const value_t*
    *   (!IS_BOTTOM) insert_prefix_at(mut, src, key,
    *                         index, size, p_left_bound) -> memory_range_t
    *   (!IS_BOTTOM) update_size_at(mut, src, index, size)
    *   trim_until(mut, container, index) -> trim_size
    *   (!IS_BOTTOM) trim_at(mut, container, index, trimmed) -> trim_size
    *   erase_at(mut, container, index, p_left_bound) -> erase_size
    *
    * Appender::append(const container_t& src, from, items)
    */
   public:
    // 返回自身引用以便移动后继续读取。
    using me_t = _iterator_t<CTYPE>;

    // 空节点由布局入口单独处理，这里必须能访问首槽。
    _iterator_t(const container_t& container) : container{container} {
      assert(container.keys());
    }

    // 返回当前槽号或尾后时的总槽数。
    index_t index() const {
      return _index;
    }
    // 只有实际槽才有可比较的键段。
    key_get_type get_key() const {
      assert(!is_end());
      return container[_index];
    }
    // 切入当前组时先计入本层前缀占用的字节。
    node_offset_t size_to_nxt() const {
      assert(!is_end());
      return container.size_to_nxt_at(_index);
    }
    // 从当前槽取得下一段的容器视图。
    template <typename T = typename NXT_STAGE_T::container_t>
    std::enable_if_t<!IS_BOTTOM, T> get_nxt_container() const {
      assert(!is_end());
      return container.get_nxt_container(_index);
    }
    // 最内层直接借用槽中的值，不复制载荷。
    template <typename T = value_t>
    std::enable_if_t<IS_BOTTOM, const T*> get_p_value() const {
      assert(!is_end());
      return container.get_p_value(_index);
    }
    // 最后一项仍可读取，继续一步才是尾后。
    bool is_last() const {
      return _index + 1 == container.keys();
    }
    // 用槽数表示此容器的实际尾后坐标。
    bool is_end() const { return _index == container.keys(); }
    // 相邻累计字节数之差就是当前整项占用，包含其后缀。
    node_offset_t size() const {
      assert(!is_end());
      // 零项时只有容器头，每增加一项都应使累计大小严格增长。
      assert(header_size() == container.size_before(0));
      assert(container.size_before(_index + 1) > container.size_before(_index));
      return container.size_before(_index + 1) -
             container.size_before(_index);
    }
    // 单列当前项的布局开销，便于和键值字节区分。
    node_offset_t size_overhead() const {
      assert(!is_end());
      return container.size_overhead_at(_index);
    }

    // 普通递增只移动到有效槽，跨过末项须显式设置尾后。
    me_t& operator++() {
      assert(!is_end());
      assert(!is_last());
      ++_index;
      return *this;
    }
    // 读取槽位要求目标严格小于键数。
    void seek_at(index_t index) {
      assert(index < container.keys());
      seek_till_end(index);
    }
    // 从初始位置定位，插入或复制边界可恰好等于键数。
    void seek_till_end(index_t index) {
      assert(!is_end());
      assert(this->index() == 0);
      assert(index <= container.keys());
      _index = index;
    }
    // 从首槽直接跳到最大的键段。
    void seek_last() {
      assert(!is_end());
      assert(index() == 0);
      _index = container.keys() - 1;
    }
    // 只允许从末槽进入不可解引用的尾后状态。
    void set_end() {
      assert(!is_end());
      assert(is_last());
      ++_index;
    }
    // Note: possible to return an end iterator
    // 查找本段下界，已知末项更大时可以省去对它的比较。
    MatchKindBS seek(const key_hobj_t& key, bool exclude_last) {
      assert(!is_end());
      assert(index() == 0);
      index_t end_index = container.keys();
      // 缩短搜索区间后，区间终点仍对应原容器中可用的末项。
      if (exclude_last) {
        assert(end_index);
        --end_index;
        assert(key < container[end_index]);
      }
      // 在候选范围内按需取键，避免先展开整组。
      auto ret = binary_search(key, _index, end_index,
          [this] (index_t index) { return container[index]; });
      // 即使不相等也保存下界，供后续下降或插入。
      _index = ret.index;
      return ret.match;
    }

    // 最内层用预估字节数和节点搬移边界直接插入键值。
    template <IsFullKey Key, typename T = value_t>
    std::enable_if_t<IS_BOTTOM, const T*> insert(
        NodeExtentMutable& mut,
        const Key& key,
        const value_input_t& value,
        node_offset_t insert_size,
        const char* p_left_bound) {
      return container_t::insert_at(
          mut, container, key, value, _index, insert_size, p_left_bound);
    }

    // 新建前缀时一次留足后缀空间，把待填区间交给下一段。
    template <IsFullKey Key, typename T = memory_range_t>
    std::enable_if_t<!IS_BOTTOM, T> insert_prefix(
        NodeExtentMutable& mut, const Key& key,
        node_offset_t size, const char* p_left_bound) {
      return container_t::insert_prefix_at(
          mut, container, key, _index, size, p_left_bound);
    }

    // 内层增删后用带符号的字节差修正本层布局。
    template <typename T = void>
    std::enable_if_t<!IS_BOTTOM, T>
    update_size(NodeExtentMutable& mut, int insert_size) {
      assert(!is_end());
      container_t::update_size_at(mut, container, _index, insert_size);
    }

    // Note: possible to return an end iterator when is_exclusive is true
    // 在包含待插入键的假想布局中按左侧字节预算二分。
    template <bool is_exclusive>
    size_t seek_split_inserted(
        size_t start_size, size_t extra_size, size_t target_size,
        index_t& insert_index, size_t insert_size,
        std::optional<bool>& is_insert_left) {
      assert(!is_end());
      assert(index() == 0);
      // replace insert_index placeholder
      // 复用前缀时末项指向现有组，新增独立槽时尾后指向键数。
      if constexpr (!is_exclusive) {
        if (insert_index == INDEX_LAST) {
          insert_index = container.keys() - 1;
        }
      } else {
        if (insert_index == INDEX_END) {
          insert_index = container.keys();
        }
      }
      assert(insert_index <= container.keys());

      // 只有左侧确实保留本层内容时才分摊上层尚未计入的开销。
      auto start_size_1 = start_size + extra_size;
      auto f_get_used_size = [this, start_size, start_size_1,
                              insert_index, insert_size] (index_t index) {
        size_t current_size;
        // 分界在首项前时整组移走，左侧仍只有进入本层前的字节。
        if (unlikely(index == 0)) {
          current_size = start_size;
        } else {
          current_size = start_size_1;
          // 分界越过插入点才把新增空间计入左侧。
          if (index > insert_index) {
            current_size += insert_size;
            // 独立新槽没有对应的旧槽，查询原布局前先还原下标。
            if constexpr (is_exclusive) {
              --index;
            }
          }
          // already includes header size
          // 用原容器的前缀累计大小补上已有项及容器头。
          current_size += container.size_before(index);
        }
        return current_size;
      };
      index_t s_end;
      // 新增独立槽可多试一个边界，组内扩充则保留末组供下钻。
      if constexpr (is_exclusive) {
        s_end = container.keys();
      } else {
        s_end = container.keys() - 1;
      }
      // 先求不超目标的虚拟边界，再取回该边界的累计字节数。
      _index = binary_search_r(0, s_end, f_get_used_size, target_size).index;
      size_t current_size = f_get_used_size(_index);
      assert(current_size <= target_size);

      // 记录插入归属并将迭代器换回原布局坐标。
      _left_or_right<is_exclusive>(_index, insert_index, is_insert_left);
      return current_size;
    }

    // 当前组不含新键时，直接按原有各项的累计大小定位。
    size_t seek_split(size_t start_size, size_t extra_size, size_t target_size) {
      assert(!is_end());
      assert(index() == 0);
      auto start_size_1 = start_size + extra_size;
      auto f_get_used_size = [this, start_size, start_size_1] (index_t index) {
        size_t current_size;
        // 整组尚未纳入左侧时，不收取本组头部和外层前缀开销。
        if (unlikely(index == 0)) {
          current_size = start_size;
        } else {
          // already includes header size
          current_size = start_size_1 + container.size_before(index);
        }
        return current_size;
      };
      // 至少留一项供递归判断是否值得越过目标。
      _index = binary_search_r(
          0, container.keys() - 1, f_get_used_size, target_size).index;
      size_t current_size = f_get_used_size(_index);
      assert(current_size <= target_size);
      return current_size;
    }

    // Note: possible to return an end iterater if to_index == INDEX_END
    // 复制当前位置到指定边界之前的完整项，并回写实际停止槽号。
    template <KeyT KT>
    void copy_out_until(
        typename container_t::template Appender<KT>& appender, index_t& to_index) {
      auto num_keys = container.keys();
      index_t items;
      // 尾后作为终点时连同末项一起复制。
      if (to_index == INDEX_END) {
        items = num_keys - _index;
        appender.append(container, _index, items);
        _index = num_keys;
        to_index = _index;
      } else if (to_index == INDEX_LAST) {
        // 末项作为终点时留出最后一组，后续还要进入其内部。
        assert(!is_end());
        items = num_keys - 1 - _index;
        appender.append(container, _index, items);
        _index = num_keys - 1;
        to_index = _index;
      } else {
        // 普通边界按半开区间计算项数，允许零项复制。
        assert(_index <= to_index);
        assert(to_index <= num_keys);
        items = to_index - _index;
        appender.append(container, _index, items);
        _index = to_index;
      }
    }

    // 从当前槽开始裁掉后缀，返回实际缩减的字节数。
    node_offset_t trim_until(NodeExtentMutable& mut) {
      return container_t::trim_until(mut, container, _index);
    }

    // 内层已裁去部分字节，本层还要修正当前项并去掉后续项。
    template <typename T = node_offset_t>
    std::enable_if_t<!IS_BOTTOM, T>
    trim_at(NodeExtentMutable& mut, node_offset_t trimmed) {
      return container_t::trim_at(mut, container, _index, trimmed);
    }

    // 删除实际槽并按节点左边界搬移数据，返回释放的节点内字节数。
    node_offset_t erase(NodeExtentMutable& mut, const char* p_left_bound) {
      assert(!is_end());
      return container_t::erase_at(mut, container, _index, p_left_bound);
    }

    // 合并边界位于本层时，从现有末项之后续写。
    template <KeyT KT>
    typename container_t::template Appender<KT>
    get_appender(NodeExtentMutable* p_mut) {
      assert(_index + 1 == container.keys());
      return typename container_t::template Appender<KT>(p_mut, container);
    }

    // 合并共享末项的前缀时，先打开末项以续写其子容器。
    template <KeyT KT>
    typename container_t::template Appender<KT>
    get_appender_opened(NodeExtentMutable* p_mut) {
      if constexpr (!IS_BOTTOM) {
        assert(_index + 1 == container.keys());
        return typename container_t::template Appender<KT>(p_mut, container, true);
      } else {
        ceph_abort_msg("impossible path");
      }
    }

    // 增量中先记录容器定位信息，再保存容器内槽号。
    void encode(const char* p_node_start, ceph::bufferlist& encoded) const {
      container.encode(p_node_start, encoded);
      ceph::encode(_index, encoded);
    }

    // 以重放节点的起址和大小恢复视图及原来的停止位置。
    static me_t decode(const char* p_node_start,
                       extent_len_t node_size,
                       ceph::bufferlist::const_iterator& delta) {
      auto container = container_t::decode(
          p_node_start, node_size, delta);
      auto ret = me_t(container);
      index_t index;
      ceph::decode(index, delta);
      // 分裂点可位于尾后，因此恢复时不能只接受有效槽。
      ret.seek_till_end(index);
      return ret;
    }

    // 返回空容器头部所占字节，供新建分组时计费。
    static node_offset_t header_size() {
      return container_t::header_size();
    }

    // 只估算本段新增项，递归层负责叠加子容器开销。
    template <IsFullKey Key>
    static node_offset_t estimate_insert(
        const Key& key, const value_input_t& value) {
      return container_t::estimate_insert(key, value);
    }

   private:
    // 按值保存指向节点内存的容器视图。
    container_t container;
    // 从零号槽起步，最大可移动到键数。
    index_t _index = 0;
  };

  // 顺序容器由自身记录当前项，额外用一个标志区分末项和尾后。
  template <ContainerType CTYPE>
  class _iterator_t<CTYPE, std::enable_if_t<CTYPE == ContainerType::ITERATIVE>> {
    /*
     * iterative container type system (!IS_BOTTOM):
     *   CONTAINER_TYPE = ContainerType::ITERATIVE
     *   index() const -> index_t
     *   get_key() const -> key_get_type
     *   size() const -> node_offset_t
     *   size_to_nxt() const -> node_offset_t
     *   size_overhead() const -> node_offset_t
     *   get_nxt_container() const
     *   has_next() const -> bool
     *   encode(p_node_start, encoded)
     *   decode(p_node_start, node_length, delta) -> container_t
     *   operator++()
     * static:
     *   header_size() -> node_offset_t
     *   estimate_insert(key, value) -> node_offset_t
     *   insert_prefix(mut, src, key, is_end, size, p_left_bound) -> memory_range_t
     *   update_size(mut, src, size)
     *   trim_until(mut, container) -> trim_size
     *   trim_at(mut, container, trimmed) -> trim_size
     *   erase(mut, container, p_left_bound) -> erase_size
     */
    // currently the iterative iterator is only implemented with STAGE_STRING
    // for in-node space efficiency
    // 顺序扫描仅适用于嵌套的变长字符串段。
    static_assert(STAGE == STAGE_STRING);
   public:
    // 递增后返回当前顺序迭代器。
    using me_t = _iterator_t<CTYPE>;

    // 复制容器的遍历状态，后续移动不改变传入的游标。
    _iterator_t(const container_t& container) : container{container} {}

    // 尾后仍借用末项的物理位置，对外槽号需再加一。
    index_t index() const {
      if (is_end()) {
        return container.index() + 1;
      } else {
        return container.index();
      }
    }
    // 读取当前命名空间和对象名供比较。
    key_get_type get_key() const {
      assert(!is_end());
      return container.get_key();
    }
    // 返回进入版本子容器前需计入的本项字节数。
    node_offset_t size_to_nxt() const {
      assert(!is_end());
      return container.size_to_nxt();
    }
    // 从当前字符串项解析其版本组。
    const typename NXT_STAGE_T::container_t get_nxt_container() const {
      assert(!is_end());
      return container.get_nxt_container();
    }
    // 物理游标没有后继时仍指向有效末项。
    bool is_last() const {
      assert(!is_end());
      return !container.has_next();
    }
    // 用独立标志识别逻辑尾后，避免越过实际存储取键。
    bool is_end() const {
#ifndef NDEBUG
      if (_is_end) {
        assert(!container.has_next());
      }
#endif
      return _is_end;
    }
    // 返回当前变长项及内部版本组的总字节数。
    node_offset_t size() const {
      assert(!is_end());
      return container.size();
    }
    // 由当前项布局给出额外元数据所占字节。
    node_offset_t size_overhead() const {
      assert(!is_end());
      return container.size_overhead();
    }

    // 每次按当前项边界移动，不能用固定步长跳过字符串。
    me_t& operator++() {
      assert(!is_end());
      assert(!is_last());
      ++container;
      return *this;
    }
    // 从首项逐个消耗目标槽号，要求每一步都能到达真实项。
    void seek_at(index_t index) {
      assert(!is_end());
      assert(this->index() == 0);
      while (index > 0) {
        assert(container.has_next());
        ++container;
        --index;
      }
    }
    // 定位复制或插入边界时允许比末项多走一步。
    void seek_till_end(index_t index) {
      assert(!is_end());
      assert(this->index() == 0);
      while (index > 0) {
        // 没有物理后继时只剩一次合法移动，即切换为逻辑尾后。
        if (!container.has_next()) {
          assert(index == 1);
          set_end();
          break;
        }
        ++container;
        --index;
      }
    }
    // 沿变长项逐个前进直到最后一个可读前缀。
    void seek_last() {
      assert(!is_end());
      assert(index() == 0);
      while (container.has_next()) {
        ++container;
      }
    }
    // 保留末项供追加定位，仅改变对外的结束状态。
    void set_end() {
      assert(!is_end());
      assert(is_last());
      _is_end = true;
    }
    // Note: possible to return an end iterator
    // 按字符串顺序查找首个不小于目标的前缀。
    MatchKindBS seek(const key_hobj_t& key, bool exclude_last) {
      assert(!is_end());
      assert(index() == 0);
      do {
        // 已知末项严格较大时直接以它作为不相等的候选。
        if (exclude_last && is_last()) {
          assert(key < get_key());
          return MatchKindBS::NE;
        }
        auto match = key <=> get_key();
        // 遇到更大的前缀即可停止，后面的项不会更接近目标。
        if (match == std::strong_ordering::less) {
          return MatchKindBS::NE;
        } else if (match == std::strong_ordering::equal) {
          // 同名时由版本段继续区分完整键。
          return MatchKindBS::EQ;
        } else {
          // 当前前缀偏小，只有存在下一项才移动物理游标。
          if (container.has_next()) {
            ++container;
          } else {
            // end
            break;
          }
        }
      } while (true);
      // 全部小于目标时才报告尾后，排除末项的路径不会到这里。
      assert(!exclude_last);
      set_end();
      return MatchKindBS::NE;
    }

    // 将尾后标志传给容器，区分插到末项前和追加到末项后。
    template <IsFullKey Key>
    memory_range_t insert_prefix(
        NodeExtentMutable& mut, const Key& key,
        node_offset_t size, const char* p_left_bound) {
      return container_t::insert_prefix(
          mut, container, key, is_end(), size, p_left_bound);
    }

    // 版本组变化后按增减字节数更新变长项的尺寸。
    void update_size(NodeExtentMutable& mut, int insert_size) {
      assert(!is_end());
      container_t::update_size(mut, container, insert_size);
    }

    // Note: possible to return an end iterator when is_exclusive is true
    // insert_index can still be INDEX_LAST or INDEX_END
    // 顺序试算插入后能留在左边的完整字符串项，物理游标始终只走旧项。
    template <bool is_exclusive>
    size_t seek_split_inserted(
        size_t start_size, size_t extra_size, size_t target_size,
        index_t& insert_index, size_t insert_size,
        std::optional<bool>& is_insert_left) {
      assert(!is_end());
      assert(index() == 0);
      // 当前大小只含已接纳的字节，虚拟槽号还可能计入新项。
      size_t current_size = start_size;
      index_t split_index = 0;
      // 首次接纳本组内容时一并计入头部。
      extra_size += header_size();
      do {
        // 若新键加入已有组，末组要留给内层继续确定分界。
        if constexpr (!is_exclusive) {
          if (is_last()) {
            assert(split_index == index());
            // 扫到末项后才知道末项哨兵对应的实际槽号。
            if (insert_index == INDEX_LAST) {
              insert_index = index();
            }
            assert(insert_index <= index());
            break;
          }
        }

        // 用临时大小试算下一步，超出目标时保留原边界。
        size_t nxt_size = current_size;
        // 第一项才承担前缀和头部开销。
        if (split_index == 0) {
          nxt_size += extra_size;
        }
        // 到达插入槽时额外计入新键的字节数。
        if (split_index == insert_index) {
          nxt_size += insert_size;
          // 新前缀本身就是可独立接纳的一项，先判定能否容纳它。
          if constexpr (is_exclusive) {
            if (nxt_size > target_size) {
              break;
            }
            // 接纳虚拟项只推进逻辑计数，旧游标尚未移动。
            current_size = nxt_size;
            ++split_index;
          }
        }
        // 再试当前旧项，组内插入的增量随该项一起接受或放弃。
        nxt_size += size();
        if (nxt_size > target_size) {
          break;
        }
        current_size = nxt_size;

        if constexpr (is_exclusive) {
          // 旧项全被接纳时，右侧还应有待追加的新槽。
          if (is_last()) {
            assert(split_index == index());
            set_end();
            split_index = index();
            // 将尾后插入位置落实为旧容器的实际键数。
            if (insert_index == INDEX_END) {
              insert_index = index();
            }
            assert(insert_index == index());
            break;
          } else {
            // 同步推进旧项游标和包含新项的虚拟分界。
            ++(*this);
            ++split_index;
          }
        } else {
          // 仅扩充组内内容时两个坐标始终一致。
          ++(*this);
          ++split_index;
        }
      } while (true);
      assert(current_size <= target_size);

      // 撤销虚拟槽对下标的影响，核对分界确实落在当前物理位置。
      _left_or_right<is_exclusive>(split_index, insert_index, is_insert_left);
      assert(split_index == index());
      return current_size;
    }

    // 不含插入的组按实际项长累计到目标附近。
    size_t seek_split(size_t start_size, size_t extra_size, size_t target_size) {
      assert(!is_end());
      assert(index() == 0);
      size_t current_size = start_size;
      do {
        // 留下最后一项交给更内层决定切分位置。
        if (is_last()) {
          break;
        }

        size_t nxt_size = current_size;
        // 仅当首项进入左侧时才计入外层传下的额外字节。
        if (index() == 0) {
          nxt_size += extra_size;
        }
        nxt_size += size();
        // 整项超出目标就停在该项，保留上轮已接受的大小。
        if (nxt_size > target_size) {
          break;
        }
        // 接纳本项后才推进游标。
        current_size = nxt_size;
        ++(*this);
      } while (true);
      assert(current_size <= target_size);
      return current_size;
    }

    // Note: possible to return an end iterater if to_index == INDEX_END
    // 将半开区间交给顺序追加器，按实际移动结果修正终点。
    template <KeyT KT>
    void copy_out_until(
        typename container_t::template Appender<KT>& appender, index_t& to_index) {
      // 源已耗尽时只能复制空区间，尾后哨兵仍需转成真实槽号。
      if (is_end()) {
        assert(!container.has_next());
        if (to_index == INDEX_END) {
          to_index = index();
        }
        assert(to_index == index());
        return;
      }
      index_t items;
      // 总项数未知，交给实际遍历的追加器解析末项或尾后。
      if (to_index == INDEX_END || to_index == INDEX_LAST) {
        items = to_index;
      } else {
        assert(is_valid_index(to_index));
        assert(index() <= to_index);
        // 明确终点时只需复制两槽号之差对应的项数。
        items = to_index - index();
      }
      // 追加器会移动底层容器，耗尽时还要同步逻辑尾后标志。
      if (appender.append(container, items)) {
        set_end();
      }
      // 回写实际停止槽号，供调用者换算目标节点中的位置。
      to_index = index();
    }

    // 裁剪从当前项开始，停在尾后意味着无需移走字节。
    node_offset_t trim_until(NodeExtentMutable& mut) {
      if (is_end()) {
        return 0;
      }
      return container_t::trim_until(mut, container);
    }

    // 版本组部分保留时把其缩减量合入本层裁剪结果。
    node_offset_t trim_at(NodeExtentMutable& mut, node_offset_t trimmed) {
      assert(!is_end());
      return container_t::trim_at(mut, container, trimmed);
    }

    // 删除整个变长前缀项，搬移范围受节点左边界限制。
    node_offset_t erase(NodeExtentMutable& mut, const char* p_left_bound) {
      assert(!is_end());
      return container_t::erase(mut, container, p_left_bound);
    }

    // 在已完成的字符串项之后追加新组。
    template <KeyT KT>
    typename container_t::template Appender<KT>
    get_appender(NodeExtentMutable* p_mut) {
      return typename container_t::template Appender<KT>(p_mut, container, false);
    }

    // 保持最后一个字符串项打开，以便合并同名前缀下的版本。
    template <KeyT KT>
    typename container_t::template Appender<KT>
    get_appender_opened(NodeExtentMutable* p_mut) {
      if constexpr (!IS_BOTTOM) {
        return typename container_t::template Appender<KT>(p_mut, container, true);
      } else {
        ceph_abort_msg("impossible path");
      }
    }

    // 顺序游标另存一字节的尾后标志，单看末项地址无法恢复它。
    void encode(const char* p_node_start, ceph::bufferlist& encoded) const {
      container.encode(p_node_start, encoded);
      uint8_t is_end = _is_end;
      ceph::encode(is_end, encoded);
    }

    // 先恢复节点内物理游标，再按编码时的标志重建逻辑位置。
    static me_t decode(const char* p_node_start,
                       extent_len_t node_size,
                       ceph::bufferlist::const_iterator& delta) {
      auto container = container_t::decode(
          p_node_start, node_size, delta);
      auto ret = me_t(container);
      uint8_t is_end;
      ceph::decode(is_end, delta);
      // 仅尾后状态需要额外转换，普通末项应保持可读。
      if (is_end) {
        ret.set_end();
      }
      return ret;
    }

    // 取本层容器头的字节数供分裂估算使用。
    static node_offset_t header_size() {
      return container_t::header_size();
    }

    // 估算新字符串分组在本层的变长开销。
    template <IsFullKey Key>
    static node_offset_t estimate_insert(const Key& key,
                                         const value_input_t& value) {
      return container_t::estimate_insert(key, value);
    }

   private:
    // 容器本身持有顺序扫描到的物理位置。
    container_t container;
    // 初始指向可读项，越过末项时才置位。
    bool _is_end = false;
  };

  /*
   * iterator_t encapsulates both indexable and iterative implementations
   * from a *non-empty* container.
   * cstr(const container_t&)
   * access:
   *   index() -> index_t
   *   get_key() -> key_get_type (const reference or value type)
   *   is_last() -> bool
   *   is_end() -> bool
   *   size() -> node_offset_t
   *   size_overhead() -> node_offset_t
   *   (IS_BOTTOM) get_p_value() -> const value_t*
   *   (!IS_BOTTOM) get_nxt_container() -> container_range_t
   *   (!IS_BOTTOM) size_to_nxt() -> node_offset_t
   * seek:
   *   operator++() -> iterator_t&
   *   seek_at(index)
   *   seek_till_end(index)
   *   seek_last()
   *   set_end()
   *   seek(key, exclude_last) -> MatchKindBS
   * insert:
   *   (IS_BOTTOM) insert(mut, key, value, size, p_left_bound) -> p_value
   *   (!IS_BOTTOM) insert_prefix(mut, key, size, p_left_bound) -> memory_range_t
   *   (!IS_BOTTOM) update_size(mut, size)
   * split:
   *   seek_split_inserted<bool is_exclusive>(
   *       start_size, extra_size, target_size, insert_index, insert_size,
   *       std::optional<bool>& is_insert_left)
   *           -> insert to left/right/unknown (!exclusive)
   *           -> insert to left/right         (exclusive, can be end)
   *     -> split_size
   *   seek_split(start_size, extra_size, target_size) -> split_size
   *   copy_out_until(appender, to_index) (can be end)
   *   trim_until(mut) -> trim_size
   *   (!IS_BOTTOM) trim_at(mut, trimmed) -> trim_size
   * erase:
   *   erase(mut, p_left_bound) -> erase_size
   * merge:
   *   get_appender(p_mut) -> Appender
   *   (!IS_BOTTOM)get_appender_opened(p_mut) -> Appender
   * denc:
   *   encode(p_node_start, encoded)
   *   decode(p_node_start, node_size, delta) -> iterator_t
   * static:
   *   header_size() -> node_offset_t
   *   estimate_insert(key, value) -> node_offset_t
   */
  // 后续递归代码通过同一接口操作两种容器。
  using iterator_t = _iterator_t<CONTAINER_TYPE>;
  /* TODO: detailed comments
   * - trim_until(mut) -> trim_size
   *   * keep 0 to i - 1, and remove the rest, return the size trimmed.
   *   * if this is the end iterator, do nothing and return 0.
   *   * if this is the start iterator, normally needs to go to the higher
   *     stage to trim the entire container.
   * - trim_at(mut, trimmed) -> trim_size
   *   * trim happens inside the current iterator, causing the size reduced by
   *     <trimmed>, return the total size trimmed.
   */

  /*
   * Lookup internals (hide?)
   */

  // 判断非空容器是否恰好只有一个完整键。
  static bool is_keys_one(
      const container_t& container) {      // IN
    auto iter = iterator_t(container);
    // 末项槽号为零只证明本层唯一，仍需排除同一前缀下的多个后缀。
    iter.seek_last();
    if (iter.index() == 0) {
      // 最内层只有一个版本时才能确认整条路径唯一。
      if constexpr (IS_BOTTOM) {
        // ok, there is only 1 key
        return true;
      } else {
        // 沿唯一前缀继续检查其子容器。
        auto nxt_container = iter.get_nxt_container();
        return NXT_STAGE_T::is_keys_one(nxt_container);
      }
    } else {
      // more than 1 keys
      // 本层已有多个前缀，无需再数内部版本。
      return false;
    }
  }

  // 当前前缀已严格大于搜索段，选择组内最小后缀作为下界。
  template <bool GET_KEY>
  static result_t smallest_result(
      const iterator_t& iter, key_view_t* p_index_key) {
    static_assert(!IS_BOTTOM);
    assert(!iter.is_end());
    auto nxt_container = iter.get_nxt_container();
    // 各后续段都从零号槽开始。
    auto pos_smallest = NXT_STAGE_T::position_t::begin();
    const value_t* p_value;
    // 总要取回值，是否拼装索引键由调用者选择。
    NXT_STAGE_T::template get_slot<GET_KEY, true>(
        nxt_container, pos_smallest, p_index_key, &p_value);
    if constexpr (GET_KEY) {
      assert(p_index_key);
      // 内层已填好后缀，回到本层补上当前前缀。
      p_index_key->set(iter.get_key());
    } else {
      assert(!p_index_key);
    }
    // 首个差异就在本层，后缀即使相等也不能改变比较结论。
    return result_t{{iter.index(), pos_smallest}, p_value, STAGE};
  }

  // 对相等前缀查找后缀下界，组内耗尽时尝试下一个前缀。
  template <bool GET_KEY>
  static result_t nxt_lower_bound(
      const key_hobj_t& key, iterator_t& iter,
      MatchHistory& history, key_view_t* index_key) {
    static_assert(!IS_BOTTOM);
    assert(!iter.is_end());
    auto nxt_container = iter.get_nxt_container();
    // 共享比较历史，保留后缀越过本组的证据供插入评估使用。
    auto nxt_result = NXT_STAGE_T::template lower_bound<GET_KEY>(
        nxt_container, key, history, index_key);
    if (nxt_result.is_end()) {
      // 当前已是最后一组时，把耗尽状态继续传给外层。
      if (iter.is_last()) {
        return result_t::end();
      } else {
        // 下一组前缀严格更大，直接选其中最小的完整键。
        return smallest_result<GET_KEY>(++iter, index_key);
      }
    } else {
      // 在本组找到候选时按需拼回前缀。
      if constexpr (GET_KEY) {
        index_key->set(iter.get_key());
      }
      // 沿用内层的差异段和指向实际值的地址。
      return result_t::from_nxt(iter.index(), nxt_result);
    }
  }

  // 沿每层末项取得最大完整键，可分别选择输出位置、键和值。
  template <bool GET_POS, bool GET_KEY, bool GET_VAL>
  static void get_largest_slot(
      const container_t& container,        // IN
      position_t* p_position,              // OUT
      key_view_t* p_index_key,             // OUT
      const value_t** pp_value) {          // OUT
    auto iter = iterator_t(container);
    // 字典序最大的完整键必定属于本层最后一组。
    iter.seek_last();
    // 只在要求键视图时保存当前段，未请求的输出指针应为空。
    if constexpr (GET_KEY) {
      assert(p_index_key);
      p_index_key->set(iter.get_key());
    } else {
      assert(!p_index_key);
    }
    // 路径按层填写，供跨组回退时重建前驱位置。
    if constexpr (GET_POS) {
      assert(p_position);
      p_position->index = iter.index();
    } else {
      assert(!p_position);
    }
    // 只有版本段才能提供最终值地址。
    if constexpr (IS_BOTTOM) {
      if constexpr (GET_VAL) {
        assert(pp_value);
        *pp_value = iter.get_p_value();
      } else {
        assert(!pp_value);
      }
    } else {
      auto nxt_container = iter.get_nxt_container();
      // 需要位置时传入其后缀，否则避免对空指针取成员。
      if constexpr (GET_POS) {
        NXT_STAGE_T::template get_largest_slot<true, GET_KEY, GET_VAL>(
            nxt_container, &p_position->nxt, p_index_key, pp_value);
      } else {
        NXT_STAGE_T::template get_largest_slot<false, GET_KEY, GET_VAL>(
            nxt_container, nullptr, p_index_key, pp_value);
      }
    }
  }

  // 按已知有效路径直接读取槽位，无需重复比较搜索键。
  template <bool GET_KEY, bool GET_VAL>
  static void get_slot(
      const container_t& container,        // IN
      const position_t& pos,               // IN
      key_view_t* p_index_key,             // OUT
      const value_t** pp_value) {          // OUT
    auto iter = iterator_t(container);
    // 各层槽号相对所属容器，尾后不能用来读值。
    iter.seek_at(pos.index);

    // 按需把实际存储的键段拼入同一视图。
    if constexpr (GET_KEY) {
      assert(p_index_key);
      p_index_key->set(iter.get_key());
    } else {
      assert(!p_index_key);
    }

    if constexpr (!IS_BOTTOM) {
      // 沿当前前缀进入子容器，剩余路径只在此组内有效。
      auto nxt_container = iter.get_nxt_container();
      NXT_STAGE_T::template get_slot<GET_KEY, GET_VAL>(
          nxt_container, pos.nxt, p_index_key, pp_value);
    } else {
      // 请求值时才在最内层解引用槽位。
      if constexpr (GET_VAL) {
        assert(pp_value);
        *pp_value = iter.get_p_value();
      } else {
        assert(!pp_value);
      }
    }
  }

  // 在非空节点内求下界，复用上层索引查找留下的比较历史。
  template <bool GET_KEY = false>
  static result_t lower_bound(
      const container_t& container,
      const key_hobj_t& key,
      MatchHistory& history,
      key_view_t* index_key = nullptr) {
    bool exclude_last = false;
    // 尚无本段结论时走完整查找，有历史时先判断能否缩小范围。
    if (history.get<STAGE>().has_value()) {
      // 本段相等时，后缀的比较方向决定应查看首组还是末组。
      if (*history.get<STAGE>() == MatchKindCMP::EQ) {
        // lookup is short-circuited
        if constexpr (!IS_BOTTOM) {
          assert(history.get<STAGE - 1>().has_value());
          // 后缀越过前一边界时，当前前缀若仍出现就只能在首组。
          if (history.is_GT<STAGE - 1>()) {
            auto iter = iterator_t(container);
            bool test_key_equal;
            // 字符串段仍以实际键比较，不能假设已有跨节点去重标记。
            if constexpr (STAGE == STAGE_STRING) {
              // TODO(cross-node string dedup)
              // test_key_equal = (iter.get_key().type() == ns_oid_view_t::Type::MIN);
              auto cmp = key <=> iter.get_key();
              assert(cmp != std::strong_ordering::greater);
              test_key_equal = (cmp == 0);
            } else {
              // 前一边界限定了本段下限，首组不应小于搜索段。
              auto cmp = key <=> iter.get_key();
              // From history, key[stage] == parent[stage][index - 1]
              // which should be the smallest possible value for all
              // index[stage][*]
              assert(cmp != std::strong_ordering::greater);
              test_key_equal = (cmp == 0);
            }
            // 首组仍共享前缀时继续查后缀，否则首组最小键已是下界。
            if (test_key_equal) {
              return nxt_lower_bound<GET_KEY>(key, iter, history, index_key);
            } else {
              // key[stage] < index[stage][left-most]
              return smallest_result<GET_KEY>(iter, index_key);
            }
          }
        }
        // IS_BOTTOM || !history.is_GT<STAGE - 1>()
        // 未越过对应上界时，相等前缀应落在当前容器末组。
        auto iter = iterator_t(container);
        iter.seek_last();
        if constexpr (STAGE == STAGE_STRING) {
          // TODO(cross-node string dedup)
          // assert(iter.get_key().type() == ns_oid_view_t::Type::MAX);
          assert(key == iter.get_key());
        } else {
          assert(key == iter.get_key());
        }
        // 按需保留末组键段，供外层取得完整索引。
        if constexpr (GET_KEY) {
          index_key->set(iter.get_key());
        }
        // 相等一直延伸到版本段，直接返回末槽和值。
        if constexpr (IS_BOTTOM) {
          auto value_ptr = iter.get_p_value();
          return result_t{{iter.index()}, value_ptr, MSTAT_EQ};
        } else {
          auto nxt_container = iter.get_nxt_container();
          // 上界保证该组内存在下界，递归结果不应为尾后。
          auto nxt_result = NXT_STAGE_T::template lower_bound<GET_KEY>(
              nxt_container, key, history, index_key);
          // !history.is_GT<STAGE - 1>() means
          // key[stage+1 ...] <= index[stage+1 ...][*]
          assert(!nxt_result.is_end());
          return result_t::from_nxt(iter.index(), nxt_result);
        }
      } else if (*history.get<STAGE>() == MatchKindCMP::LT) {
        // 已知搜索段严格小于末段，仍可让末项充当未命中的下界。
        exclude_last = true;
      }
    }
    auto iter = iterator_t(container);
    // 在剩余范围查找，并让游标停在候选或尾后。
    auto bs_match = iter.seek(key, exclude_last);
    if (iter.is_end()) {
      assert(!exclude_last);
      assert(bs_match == MatchKindBS::NE);
      // 整组都偏小时记录大于，外层会决定是否跨组。
      history.set<STAGE>(MatchKindCMP::GT);
      return result_t::end();
    }
    // 找到下界后只可能相等或搜索段更小，记录方向供下一次下降使用。
    history.set<STAGE>(bs_match == MatchKindBS::EQ ?
                       MatchKindCMP::EQ : MatchKindCMP::LT);
    if constexpr (IS_BOTTOM) {
      if constexpr (GET_KEY) {
        index_key->set(iter.get_key());
      }
      // 版本段直接返回值，并区分精确命中和更大的版本。
      auto value_ptr = iter.get_p_value();
      return result_t{{iter.index()}, value_ptr,
                      (bs_match == MatchKindBS::EQ ? MSTAT_EQ : MSTAT_LT0)};
    } else {
      // 仅同前缀需要继续比较，较大的前缀取最小后缀即可。
      if (bs_match == MatchKindBS::EQ) {
        return nxt_lower_bound<GET_KEY>(key, iter, history, index_key);
      } else {
        return smallest_result<GET_KEY>(iter, index_key);
      }
    }
  }

  // 估算从本层新建整条后缀所需的节点内字节数。
  template <IsFullKey Key>
  static node_offset_t insert_size(const Key& key,
                                   const value_input_t& value) {
    // 最内层的估算已包含最终值空间。
    if constexpr (IS_BOTTOM) {
      return iterator_t::estimate_insert(key, value);
    } else {
      // 逐层加上新前缀、下一级容器头和该容器首项。
      return iterator_t::estimate_insert(key, value) +
             NXT_STAGE_T::iterator_t::header_size() +
             NXT_STAGE_T::insert_size(key, value);
    }
  }

  // 仅从首个需要新增的段开始计费，已有公共前缀无需重建。
  template <IsFullKey Key>
  static node_offset_t insert_size_at(match_stage_t stage,
                                      const Key& key,
                                      const value_input_t& value) {
    // 找到插入层后才开始累计其余各段的空间。
    if (stage == STAGE) {
      return insert_size(key, value);
    } else {
      assert(stage < STAGE);
      // 跳过复用层，继续定位实际新增项。
      return NXT_STAGE_T::insert_size_at(stage, key, value);
    }
  }

  // 内部节点在给定边界附近检查相邻前缀，确定新子地址应插入哪一层。
  template <typename T = std::tuple<match_stage_t, node_offset_t>>
  static std::enable_if_t<NODE_TYPE == node_type_t::INTERNAL, T> evaluate_insert(
      const container_t& container, const key_view_t& key,
      const value_input_t& value, position_t& position, bool evaluate_last) {
    auto iter = iterator_t(container);
    auto& index = position.index;
    // 追加或退回前一组时，从该组末项检查能否继续共享前缀。
    if (evaluate_last || index == INDEX_END) {
      iter.seek_last();
      // 将特殊位置改写为实际末槽，供后续比较和下降使用。
      index = iter.index();
      // evaluate the previous index
    } else {
      assert(is_valid_index(index));
      // evaluate the current index
      iter.seek_at(index);
      // 先看原下界是否与新索引共享本段。
      auto match = key <=> iter.get_key();
      if (match == 0) {
        // 版本也相同意味着重复索引，调用者给出的插入计划无效。
        if constexpr (IS_BOTTOM) {
          ceph_abort_msg("insert conflict at current index!");
        } else {
          // insert into the current index
          // 共享当前前缀时沿原路径继续比较内层键段。
          auto nxt_container = iter.get_nxt_container();
          return NXT_STAGE_T::evaluate_insert(
              nxt_container, key, value, position.nxt, false);
        }
      } else {
        assert(match == std::strong_ordering::less);
        // 新段小于首项时没有前驱可复用，只能在本层新建。
        if (index == 0) {
          // already the first index, so insert at the current index
          return {STAGE, insert_size(key, value)};
        }
        // 前驱可能共享更长的前缀，顺序容器需从头重新定位。
        --index;
        iter = iterator_t(container);
        iter.seek_at(index);
        // proceed to evaluate the previous index
      }
    }

    // XXX(multi-type): when key is from a different type of node
    // 此时检查的是原下界的前驱或容器末项。
    auto match = key <=> iter.get_key();
    if (match == std::strong_ordering::greater) {
      // key doesn't match both indexes, so insert at the current index
      // 新段大于前驱，插在其后并为整个新组留出空间。
      ++index;
      return {STAGE, insert_size(key, value)};
    } else {
      assert(match == std::strong_ordering::equal);
      // 前驱也不能与新索引完整重合。
      if constexpr (IS_BOTTOM) {
        // ceph_abort?
        ceph_abort_msg("insert conflict at the previous index!");
      } else {
        // insert into the previous index
        // 前驱前缀相等时从其子容器末尾继续检查，原下界的后缀已不适用。
        auto nxt_container = iter.get_nxt_container();
        return NXT_STAGE_T::evaluate_insert(
            nxt_container, key, value, position.nxt, true);
      }
    }
  }

  // 把跨组得到的下界退回原前缀的尾后，返回是否仍需向外借位。
  template <typename T = bool>
  static std::enable_if_t<NODE_TYPE == node_type_t::LEAF, T>
  compensate_insert_position_at(match_stage_t stage, position_t& position) {
    auto& index = position.index;
    // 插入段在下一组的零号槽，退回前一组时应指向尾后。
    if (stage == STAGE) {
      assert(index == 0);
      // insert at the end of the current stage
      index = INDEX_END;
      return true;
    } else {
      if constexpr (IS_BOTTOM) {
        ceph_abort_msg("impossible path");
      } else {
        assert(stage < STAGE);
        // 先调整内层位置，再判断本层是否也要回退。
        bool compensate = NXT_STAGE_T::
          compensate_insert_position_at(stage, position.nxt);
        if (compensate) {
          assert(is_valid_index(index));
          // 本层已是首槽时改取前一外层组的末项，并继续借位。
          if (index == 0) {
            // insert into the *last* index of the current stage
            index = INDEX_LAST;
            return true;
          } else {
            // 当前层有前驱即可结束借位，外层槽号保持不变。
            --index;
            return false;
          }
        } else {
          return false;
        }
      }
    }
  }

  // 把整条路径的尾后展开成沿末组下降并在指定层追加的计划。
  static void patch_insert_end(position_t& insert_pos, match_stage_t insert_stage) {
    assert(insert_stage <= STAGE);
    // 只有真正新增槽的那层才使用尾后标记。
    if (insert_stage == STAGE) {
      insert_pos.index = INDEX_END;
    } else if constexpr (!IS_BOTTOM) {
      // 上层必须保留可进入的最后一个前缀。
      insert_pos.index = INDEX_LAST;
      NXT_STAGE_T::patch_insert_end(insert_pos.nxt, insert_stage);
    }
  }

  // 叶节点复用查找历史推导插入层、修正槽号并估算增量字节。
  template <typename T = std::tuple<match_stage_t, node_offset_t>>
  static std::enable_if_t<NODE_TYPE == node_type_t::LEAF, T> evaluate_insert(
      const key_hobj_t& key, const value_config_t& value,
      const MatchHistory& history, match_stat_t mstat, position_t& position) {
    match_stage_t insert_stage = STAGE_TOP;
    // 略过相等前缀，若所有段均相等则应由调用者处理已存在的键。
    while (*history.get_by_stage(insert_stage) == MatchKindCMP::EQ) {
      assert(insert_stage != STAGE_BOTTOM && "insert conflict!");
      --insert_stage;
    }

    // 搜索曾越过一组末尾，返回的下界可能已落入另一组。
    if (history.is_GT()) {
      // 整个节点耗尽时无需借位，稍后直接展开尾后路径。
      if (position.is_end()) {
        // no need to compensate insert position
        assert(insert_stage <= STAGE && "impossible insert stage");
      } else if (position == position_t::begin()) {
        // I must be short-circuited by staged::smallest_result()
        // in staged::lower_bound(), so we need to rely on mstat instead
        // 首槽没有本地前驱，改用实际下界的差异段决定插入层。
        assert(mstat >= MSTAT_LT0 && mstat <= MSTAT_LT3);
        // 版本差异只新增版本，名称差异新建对象组，其余差异落在左段。
        if (mstat == MSTAT_LT0) {
          insert_stage = STAGE_RIGHT;
        } else if (mstat == MSTAT_LT1) {
          insert_stage = STAGE_STRING;
        } else {
          insert_stage = STAGE_LEFT;
        }
        // XXX(multi-type): need to upgrade node type before inserting an
        // incompatible index at front.
        // 当前布局必须能表示有差异的段，不能写入已省略的前缀。
        assert(insert_stage <= STAGE && "incompatible insert");
      } else {
        assert(insert_stage <= STAGE && "impossible insert stage");
        // 中间位置跨组时退回原组末尾，借位必须在本节点内结束。
        [[maybe_unused]] bool ret = compensate_insert_position_at(insert_stage, position);
        assert(!ret);
      }
    }

    // 先修正尾后路径，再按最终层级计算空间。
    if (position.is_end()) {
      patch_insert_end(position, insert_stage);
    }

    // 返回的字节数供上层选择直接插入或分裂。
    node_offset_t insert_size = insert_size_at(insert_stage, key, value);

    return {insert_stage, insert_size};
  }

  // 在上层预留的字节区间内构造只有一个新键的后缀。
  template <KeyT KT>
  static const value_t* insert_new(
      NodeExtentMutable& mut, const memory_range_t& range,
      const full_key_t<KT>& key, const value_input_t& value) {
    // 追加器从区间末端反向填充，最终位置应恰好回到起址。
    char* p_insert = const_cast<char*>(range.p_end);
    const value_t* p_value = nullptr;
    StagedAppender<KT> appender;
    // 以空容器起步，逐段追加并由最内层回填值地址。
    appender.init_empty(&mut, p_insert);
    appender.append(key, value, p_value);
    // 收齐嵌套容器的边界，检查实际消耗与预留空间一致。
    [[maybe_unused]] const char* p_insert_front = appender.wrap();
    assert(p_insert_front == range.p_start);
    return p_value;
  }

  // 沿已有前缀找到实际插入层，回溯时逐层更新占用字节。
  template <KeyT KT, bool SPLIT>
  static const value_t* proceed_insert_recursively(
      NodeExtentMutable& mut, const container_t& container,
      const full_key_t<KT>& key, const value_input_t& value,
      position_t& position, match_stage_t& stage,
      node_offset_t& _insert_size, const char* p_left_bound) {
    // proceed insert from right to left
    assert(stage <= STAGE);
    auto iter = iterator_t(container);
    auto& index = position.index;

    bool do_insert = false;
    // 到达计划新增槽的层级，此处允许插到全部已有项之后。
    if (stage == STAGE) {
      if (index == INDEX_END) {
        // 先定位末项再进入尾后，顺序容器也能得到准确的新槽号。
        iter.seek_last();
        iter.set_end();
        index = iter.index();
      } else {
        assert(is_valid_index(index));
        // 数字形式的插入槽也可能恰好等于键数。
        iter.seek_till_end(index);
      }
      do_insert = true;
    } else { // stage < STAGE
      // 仍需下降时，末项哨兵必须解析为可读取的前缀。
      if (index == INDEX_LAST) {
        iter.seek_last();
        index = iter.index();
      } else {
        assert(is_valid_index(index));
        iter.seek_till_end(index);
      }
      // 分裂裁剪可能已把原计划复用的前缀移到右节点。
      if constexpr (SPLIT) {
        if (iter.is_end()) {
          // insert at the higher stage due to split
          // 左侧不再有该组时，在本层重建前缀并向外回写实际大小和层级。
          do_insert = true;
          _insert_size = insert_size(key, value);
          stage = STAGE;
        }
      } else {
        // 普通插入没有先行裁剪，计划复用的前缀必须存在。
        assert(!iter.is_end());
      }
    }

    if (do_insert) {
      // 新建组的第一条路径在各后续层都占零号槽。
      if constexpr (!IS_BOTTOM) {
        position.nxt = position_t::nxt_t::begin();
      }
      assert(_insert_size == insert_size(key, value));
      // 版本层直接插入值，返回可供上层跟踪的节点内地址。
      if constexpr (IS_BOTTOM) {
        return iter.insert(
            mut, key, value, _insert_size, p_left_bound);
      } else {
        // 先腾出整组空间并写入前缀，再在该范围内构造唯一后缀。
        auto range = iter.insert_prefix(
            mut, key, _insert_size, p_left_bound);
        return NXT_STAGE_T::template insert_new<KT>(mut, range, key, value);
      }
    } else {
      if constexpr (!IS_BOTTOM) {
        // 共享前缀时进入旧容器，递归调用可能调整最终插入层和字节数。
        auto nxt_container = iter.get_nxt_container();
        auto p_value = NXT_STAGE_T::template proceed_insert_recursively<KT, SPLIT>(
            mut, nxt_container, key, value,
            position.nxt, stage, _insert_size, p_left_bound);
        // 内层写完后再按最终增量修正本层，避免提前改变寻址依据。
        iter.update_size(mut, _insert_size);
        return p_value;
      } else {
        ceph_abort_msg("impossible path");
      }
    }
  }

  // 在调用方提供的可写节点中执行插入，返回节点内值地址。
  template <KeyT KT, bool SPLIT>
  static const value_t* proceed_insert(
      NodeExtentMutable& mut, const container_t& container,
      const full_key_t<KT>& key, const value_input_t& value,
      position_t& position, match_stage_t& stage, node_offset_t& _insert_size) {
    // 各层搬移共用节点原来的数据左边界。
    auto p_left_bound = container.p_left_bound();
    // 空节点无法构造普通迭代器，直接建立第一项。
    if (unlikely(!container.keys())) {
      // 空节点的尾后插入落实为零号槽，原计划应已包含完整前缀。
      if (position.is_end()) {
        position = position_t::begin();
        assert(stage == STAGE);
        assert(_insert_size == insert_size(key, value));
      } else if (position == position_t::begin()) {
        // when insert into a trimmed and empty left node
        // 裁剪后只剩起点时，原先可共享的前缀也须重新计费。
        stage = STAGE;
        _insert_size = insert_size(key, value);
      } else {
        ceph_abort_msg("impossible path");
      }
      // 只存版本的节点直接在零号槽建立键值。
      if constexpr (IS_BOTTOM) {
        return container_t::insert_at(
            mut, container, key, value, 0, _insert_size, p_left_bound);
      } else {
        // 多层节点先分配首组，再从返回的空白区间构造后缀。
        auto range = container_t::insert_prefix_at(
            mut, container, key, 0, _insert_size, p_left_bound);
        return NXT_STAGE_T::template insert_new<KT>(mut, range, key, value);
      }
    } else {
      // 非空节点可沿现有路径处理普通插入或分裂后的插入。
      return proceed_insert_recursively<KT, SPLIT>(
          mut, container, key, value,
          position, stage, _insert_size, p_left_bound);
    }
  }

  static std::ostream& dump(const container_t& container,
                            std::ostream& os,
                            const std::string& prefix,
                            size_t& size,
                            const char* p_start) {
    auto iter = iterator_t(container);
    assert(!iter.is_end());
    std::string prefix_blank(prefix.size(), ' ');
    const std::string* p_prefix = &prefix;
    size += iterator_t::header_size();
    do {
      std::ostringstream sos;
      sos << *p_prefix << iter.get_key() << ": ";
      std::string i_prefix = sos.str();
      if constexpr (!IS_BOTTOM) {
        auto nxt_container = iter.get_nxt_container();
        size += iter.size_to_nxt();
        NXT_STAGE_T::dump(nxt_container, os, i_prefix, size, p_start);
      } else {
        auto value_ptr = iter.get_p_value();
        int offset = reinterpret_cast<const char*>(value_ptr) - p_start;
        size += iter.size();
        os << "\n" << i_prefix;
        if constexpr (NODE_TYPE == node_type_t::LEAF) {
          os << *value_ptr;
        } else {
          os << laddr_t(value_ptr->value);
        }
        os << " " << size << "B"
           << "  @" << offset << "B";
      }
      if (iter.is_last()) {
        break;
      } else {
        ++iter;
        p_prefix = &prefix_blank;
      }
    } while (true);
    return os;
  }

  static void validate(const container_t& container) {
    auto iter = iterator_t(container);
    assert(!iter.is_end());
    auto key = iter.get_key();
    do {
      if constexpr (!IS_BOTTOM) {
        auto nxt_container = iter.get_nxt_container();
        NXT_STAGE_T::validate(nxt_container);
      }
      if (iter.is_last()) {
        break;
      } else {
        ++iter;
        assert(key < iter.get_key());
        key = iter.get_key();
      }
    } while (true);
  }

  static void get_stats(const container_t& container, node_stats_t& stats,
                        key_view_t& index_key) {
    auto iter = iterator_t(container);
    assert(!iter.is_end());
    stats.size_overhead += iterator_t::header_size();
    do {
      index_key.replace(iter.get_key());
      stats.size_overhead += iter.size_overhead();
      if constexpr (!IS_BOTTOM) {
        auto nxt_container = iter.get_nxt_container();
        NXT_STAGE_T::get_stats(nxt_container, stats, index_key);
      } else {
        ++stats.num_kvs;
        size_t kv_logical_size = index_key.size_logical();
        size_t value_size;
        if constexpr (NODE_TYPE == node_type_t::LEAF) {
          value_size = iter.get_p_value()->allocation_size();
        } else {
          value_size = sizeof(value_t);
        }
        stats.size_value += value_size;
        kv_logical_size += value_size;
        stats.size_logical += kv_logical_size;
      }
      if (iter.is_last()) {
        break;
      } else {
        ++iter;
      }
    } while (true);
  }

  // 原地定位后继，返回真表示本组耗尽，仍须向外层寻找。
  template <bool GET_KEY, bool GET_VAL>
  static bool get_next_slot(
      const container_t& container,         // IN
      position_t& pos,                      // IN&OUT
      key_view_t* p_index_key,              // OUT
      const value_t** pp_value) {           // OUT
    auto iter = iterator_t(container);
    assert(!iter.is_end());
    // 从调用者给出的有效槽开始，不能从尾后继续前进。
    iter.seek_at(pos.index);
    bool find_next;
    if constexpr (!IS_BOTTOM) {
      // 优先在同一前缀下找后继，只有后缀耗尽才跨组。
      auto nxt_container = iter.get_nxt_container();
      find_next = NXT_STAGE_T::template get_next_slot<GET_KEY, GET_VAL>(
          nxt_container, pos.nxt, p_index_key, pp_value);
    } else {
      // 版本层没有更深路径，直接尝试下一个槽。
      find_next = true;
    }

    if (find_next) {
      // 当前也是末项时向外传递耗尽状态。
      if (iter.is_last()) {
        return true;
      } else {
        // 跨组后从下一组的最小后缀开始。
        pos.index = iter.index() + 1;
        if constexpr (!IS_BOTTOM) {
          pos.nxt = NXT_STAGE_T::position_t::begin();
        }
        // 按新路径一次取回所需键值，返回假表示已找到。
        get_slot<GET_KEY, GET_VAL>(
            container, pos, p_index_key, pp_value);
        return false;
      }
    } else { // !find_next && !IS_BOTTOM
      // 内层已定位后继时，本层只需补齐未变化的前缀。
      if constexpr (GET_KEY) {
        assert(p_index_key);
        p_index_key->set(iter.get_key());
      } else {
        assert(!p_index_key);
      }
      return false;
    }
  }

  // 从有效且非起点的位置回退一个完整键。
  template <bool GET_KEY, bool GET_VAL>
  static void get_prev_slot(
      const container_t& container,         // IN
      position_t& pos,                      // IN&OUT
      key_view_t* p_index_key,              // OUT
      const value_t** pp_value) {           // OUT
    assert(pos != position_t::begin());
    assert(!pos.is_end());
    auto& index = pos.index;
    auto iter = iterator_t(container);
    if constexpr (!IS_BOTTOM) {
      auto& nxt_pos = pos.nxt;
      // 当前组内已经没有前驱，改取上一组的最大键。
      if (nxt_pos == NXT_STAGE_T::position_t::begin()) {
        assert(index);
        --index;
        // 先定位前一前缀，再沿它的各层末槽重建后缀。
        iter.seek_at(index);
        auto nxt_container = iter.get_nxt_container();
        NXT_STAGE_T::template get_largest_slot<true, GET_KEY, GET_VAL>(
            nxt_container, &nxt_pos, p_index_key, pp_value);
      } else {
        // 组内仍有前驱时保留外层槽号，仅回退后缀。
        iter.seek_at(index);
        auto nxt_container = iter.get_nxt_container();
        NXT_STAGE_T::template get_prev_slot<GET_KEY, GET_VAL>(
            nxt_container, nxt_pos, p_index_key, pp_value);
      }
    } else {
      // 到版本段直接减一，按需返回对应的值。
      assert(index);
      --index;
      iter.seek_at(index);
      if constexpr (GET_VAL) {
        assert(pp_value);
        *pp_value = iter.get_p_value();
      } else {
        assert(!pp_value);
      }
    }
    // 回溯时将最终选中的各段填入键视图。
    if constexpr (GET_KEY) {
      p_index_key->set(iter.get_key());
    } else {
      assert(!p_index_key);
    }
  }

  // 最内层不需要保存子游标或子追加器。
  struct _BaseEmpty {};
  // 非底层额外保存当前前缀下的遍历状态。
  class _BaseWithNxtIterator {
   protected:
    // 子游标可尚未初始化，也可停在组内分界处。
    typename NXT_STAGE_T::StagedIterator _nxt;
  };
  // 用一串按需建立的游标表示分裂、复制和裁剪的精确边界。
  class StagedIterator
      : std::conditional_t<IS_BOTTOM, _BaseEmpty, _BaseWithNxtIterator> {
   public:
    // 默认尚未绑定容器，首次使用须由上层提供视图。
    StagedIterator() = default;
    // 已绑定和已耗尽可以同时成立。
    bool valid() const { return iter.has_value(); }
    // 读取当前段的实际槽号，供比较和路径换算。
    index_t index() const {
      return iter->index();
    }
    // 判断本层是否已经越过最后一个可读槽。
    bool is_end() const { return iter->is_end(); }
    // 判断边界是否深入当前项内部，决定能否按整项复制。
    bool in_progress() const {
      assert(valid());
      assert(!is_end());
      if constexpr (!IS_BOTTOM) {
        if (this->_nxt.valid()) {
          // 子槽号为零时更深层仍可能有偏移，需继续检查。
          if (this->_nxt.index() == 0) {
            return this->_nxt.in_progress();
          } else {
            // 子游标已经越过首槽，整项复制会重复带上前段内容。
            return true;
          }
        } else {
          // 未进入子容器意味着可以从整项起点开始。
          return false;
        }
      } else {
        // 版本项不可继续拆开。
        return false;
      }
    }
    // 部分复制时用当前键段在目标侧重建前缀。
    key_get_type get_key() const { return iter->get_key(); }

    // 暴露本层游标供定位和裁剪原地推进。
    iterator_t& get() { return *iter; }
    // 只能给尚未绑定的位置设置容器，避免遗留旧后缀。
    void set(const container_t& container) {
      assert(!valid());
      iter = iterator_t(container);
    }
    // 将有效末槽显式转换为尾后边界。
    void set_end() { iter->set_end(); }
    // 首次下降时建立子游标，再次访问保留已有进度。
    typename NXT_STAGE_T::StagedIterator& nxt() {
      if constexpr (!IS_BOTTOM) {
        if (!this->_nxt.valid()) {
          // 子容器取自当前前缀，只有在该前缀未移动时才可复用。
          auto nxt_container = iter->get_nxt_container();
          this->_nxt.set(nxt_container);
        }
        return this->_nxt;
      } else {
        ceph_abort_msg("impossible path");
      }
    }
    // 直接取得子游标，保留未进入该层的状态供裁剪判断。
    typename NXT_STAGE_T::StagedIterator& get_nxt() {
      if constexpr (!IS_BOTTOM) {
        return this->_nxt;
      } else {
        ceph_abort_msg("impossible path");
      }
    }
    // 走到下一个前缀或尾后，同时丢弃旧组的全部后缀位置。
    StagedIterator& operator++() {
      // 末槽没有可读后继，用显式尾后代替普通递增。
      if (iter->is_last()) {
        iter->set_end();
      } else {
        ++(*iter);
      }
      if constexpr (!IS_BOTTOM) {
        // 旧前缀中的子游标对新组已失效。
        this->_nxt.reset();
      }
      return *this;
    }
    // 递归解除已绑定的各层视图，让下次下降从新组开始。
    void reset() {
      if (valid()) {
        iter.reset();
        if constexpr (!IS_BOTTOM) {
          this->_nxt.reset();
        }
      }
    }

    template<typename OutputIt>
    auto do_format_to(OutputIt out, bool is_top) const {
      if (valid()) {
        if (iter->is_end()) {
          return fmt::format_to(out, "END");
        } else {
          out = fmt::format_to(out, "{}", index());
        }
      } else {
        if (is_top) {
          return fmt::format_to(out, "invalid StagedIterator!");
        } else {
          out = fmt::format_to(out, "0!");
        }
      }
      if constexpr (!IS_BOTTOM) {
        out = fmt::format_to(out, ", ");
        return this->_nxt.do_format_to(out, false);
      } else {
        return out;
      }
    }

    // 提取实际槽号路径，未展开的层统一按首槽计算。
    position_t get_pos() const {
      if (valid()) {
        if constexpr (IS_BOTTOM) {
          return position_t{index()};
        } else {
          // 将当前槽与更深层的局部路径组合。
          return position_t{index(), this->_nxt.get_pos()};
        }
      } else {
        // 未进入的后缀没有已跳过的项。
        return position_t::begin();
      }
    }
    // 分裂增量逐层记录游标是否存在，区分未下降和已定位到首项。
    void encode(const char* p_node_start, ceph::bufferlist& encoded) const {
      uint8_t present = static_cast<bool>(iter);
      ceph::encode(present, encoded);
      // 仅已绑定的层才有容器和位置需要编码。
      if (iter.has_value()) {
        iter->encode(p_node_start, encoded);
        if constexpr (!IS_BOTTOM) {
          // 非底层继续写入子游标，包括尚未展开的标志。
          this->_nxt.encode(p_node_start, encoded);
        }
      }
    }
    // 重放时基于当前节点地址重建分裂路径。
    static StagedIterator decode(const char* p_node_start,
                                 extent_len_t node_size,
                                 ceph::bufferlist::const_iterator& delta) {
      StagedIterator ret;
      uint8_t present;
      ceph::decode(present, delta);
      // 缺席标志终止这条路径，不能继续读取下一条操作的字节。
      if (present) {
        // 按具体容器布局恢复本段游标。
        ret.iter = iterator_t::decode(
            p_node_start, node_size, delta);
        if constexpr (!IS_BOTTOM) {
          // 按写入时的层次顺序恢复已展开的后缀。
          ret._nxt = NXT_STAGE_T::StagedIterator::decode(
              p_node_start, node_size, delta);
        }
      }
      return ret;
    }
   private:
    // 空值表示从未进入或已重置，与已绑定的尾后不同。
    std::optional<iterator_t> iter;
  };

  // 在不含新键的组内细化分界，返回真表示还需由外层跨到下一项。
  static bool recursively_locate_split(
      size_t& current_size, size_t extra_size,
      size_t target_size, StagedIterator& split_at) {
    assert(current_size <= target_size);
    iterator_t& split_iter = split_at.get();
    // 先接纳预算内的完整项，游标停在仍待判断的第一项。
    current_size = split_iter.seek_split(current_size, extra_size, target_size);
    assert(current_size <= target_size);
    assert(!split_iter.is_end());
    // 尚未接纳任何项时，把容器头继续留给首个被接纳的后缀。
    if (split_iter.index() == 0) {
      extra_size += iterator_t::header_size();
    } else {
      // 已有整项计入左侧，之前传入的开销不可重复计算。
      extra_size = 0;
    }
    bool locate_nxt;
    if constexpr (!IS_BOTTOM) {
      // 进入分界所在组，把该前缀自身的字节作为待计开销。
      locate_nxt = NXT_STAGE_T::recursively_locate_split(
          current_size, extra_size + split_iter.size_to_nxt(),
          target_size, split_at.nxt());
    } else { // IS_BOTTOM
      // located upper_bound, fair split strategy
      // 版本项不可再分，连同未计开销一起比较两种切法。
      size_t nxt_size = split_iter.size() + extra_size;
      assert(current_size + nxt_size > target_size);
      // 目标超过该项中点才把整项留在左边，因此最终大小可以超过目标。
      if (current_size + nxt_size/2 < target_size) {
        // include next
        current_size += nxt_size;
        locate_nxt = true;
      } else {
        // exclude next
        locate_nxt = false;
      }
    }
    if (locate_nxt) {
      // 接纳末项后本层没有下一槽，交给外层进位。
      if (split_iter.is_last()) {
        return true;
      } else {
        // 还有后继时直接推进分界，清掉旧的子游标。
        ++split_at;
        return false;
      }
    } else {
      return false;
    }
  }

  // 在假想已插入的布局中定位分界，同时保留原节点可用的切分游标。
  static bool recursively_locate_split_inserted(
      size_t& current_size, size_t extra_size, size_t target_size,
      position_t& insert_pos, match_stage_t insert_stage, size_t insert_size,
      std::optional<bool>& is_insert_left, StagedIterator& split_at) {
    assert(current_size <= target_size);
    // 进入该递归时新键归属尚未确定，不能重复计算增量。
    assert(!is_insert_left.has_value());
    iterator_t& split_iter = split_at.get();
    auto& insert_index = insert_pos.index;
    // 新槽恰在本层，先把它作为独立项参与预算比较。
    if (insert_stage == STAGE) {
      current_size = split_iter.template seek_split_inserted<true>(
          current_size, extra_size, target_size,
          insert_index, insert_size, is_insert_left);
      assert(is_insert_left.has_value());
      assert(current_size <= target_size);
      // 原游标停在零号槽时，先判断虚拟新项是否已承担组头开销。
      if (split_iter.index() == 0) {
        if (insert_index == 0) {
          // 首插项仍在右侧，左侧若接纳它还需要支付头部字节。
          if (*is_insert_left == false) {
            extra_size += iterator_t::header_size();
          } else {
            // 虚拟首项已计入左侧，不能再为旧首项加一次头部。
            extra_size = 0;
          }
        } else {
          // 插入点在后面，当前旧首项仍需承担组头。
          extra_size += iterator_t::header_size();
        }
      } else {
        extra_size = 0;
      }
      // 待插入项恰是第一项超预算的内容，单独比较纳入前后的距离。
      if (*is_insert_left == false && split_iter.index() == insert_index) {
        // split_iter can be end
        // found the lower-bound of target_size
        // ...[s_index-1] |!| (i_index) [s_index]...

        // located upper-bound, fair split strategy
        // look at the next slot (the insert item)
        // 新项大小已经包含新建的后缀，仅需加上未计的外层开销。
        size_t nxt_size = insert_size + extra_size;
        assert(current_size + nxt_size > target_size);
        if (current_size + nxt_size/2 < target_size) {
          // include next
          // 纳入新项时改写归属和左侧大小，原容器游标无需跨过虚拟项。
          *is_insert_left = true;
          current_size += nxt_size;
          // 若旧项也已全部耗尽，还需要向外层进位。
          if (split_iter.is_end()) {
            // ...[s_index-1] (i_index) |!|
            return true;
          } else {
            return false;
          }
        } else {
          // exclude next
          return false;
        }
      } else {
        // Already considered insert effect in the current stage.
        // Look into the next stage to identify the target_size lower-bound w/o
        // insert effect.
        // 分界处是旧项时，按该项内部的实际键值继续细分。
        assert(!split_iter.is_end());
        bool locate_nxt;
        if constexpr (!IS_BOTTOM) {
          // 插入归属已定，当前旧组内无需再次计入新键。
          locate_nxt = NXT_STAGE_T::recursively_locate_split(
              current_size, extra_size + split_iter.size_to_nxt(),
              target_size, split_at.nxt());
        } else { // IS_BOTTOM
          // located upper-bound, fair split strategy
          // look at the next slot
          // 底层旧项同样按中点决定是否允许左侧超出目标。
          size_t nxt_size = split_iter.size() + extra_size;
          assert(current_size + nxt_size > target_size);
          if (current_size + nxt_size/2 < target_size) {
            // include next
            current_size += nxt_size;
            locate_nxt = true;
          } else {
            // exclude next
            locate_nxt = false;
          }
        }
        // 接纳整个旧项后要检查它后面是否仍有待插入的虚拟槽。
        if (locate_nxt) {
          if (split_iter.is_last()) {
            auto end_index = split_iter.index() + 1;
            // 末项之后的追加位置现在可以还原成准确槽号。
            if (insert_index == INDEX_END) {
              insert_index = end_index;
            }
            assert(insert_index <= end_index);
            // 右侧只剩追加的新项时，把原游标停在尾后即可。
            if (insert_index == end_index) {
              assert(*is_insert_left == false);
              split_iter.set_end();
              // ...[s_index-1] |!| (i_index)
              return false;
            } else {
              // 新键也已在左侧，当前容器完整保留，向上请求进位。
              assert(*is_insert_left == true);
              return true;
            }
          } else {
            // 当前还有旧项可作为右侧起点，直接移动分界。
            ++split_at;
            return false;
          }
        } else {
          return false;
        }
      }
    } else {
      if constexpr (!IS_BOTTOM) {
        // 新键复用本层槽，只给其所在组增加字节而不增加槽数。
        assert(insert_stage < STAGE);
        current_size = split_iter.template seek_split_inserted<false>(
            current_size, extra_size, target_size,
            insert_index, insert_size, is_insert_left);
        assert(!split_iter.is_end());
        assert(current_size <= target_size);
        // 分界落在第一组时，本层容器头还未计入左侧。
        if (split_iter.index() == 0) {
          extra_size += iterator_t::header_size();
        } else {
          extra_size = 0;
        }
        bool locate_nxt;
        // 归属未定说明分界穿过插入组，须带着插入计划继续下降。
        if (!is_insert_left.has_value()) {
          // Considered insert effect in the current stage, and insert happens
          // in the lower stage.
          // Look into the next stage to identify the target_size lower-bound w/
          // insert effect.
          assert(split_iter.index() == insert_index);
          // 将组内插入坐标与分界子游标一起传入，内层负责决定左右。
          locate_nxt = NXT_STAGE_T::recursively_locate_split_inserted(
              current_size, extra_size + split_iter.size_to_nxt(), target_size,
              insert_pos.nxt, insert_stage, insert_size,
              is_insert_left, split_at.nxt());
          assert(is_insert_left.has_value());
#ifndef NDEBUG
          if (locate_nxt) {
            assert(*is_insert_left == true);
          }
#endif
        } else {
          // is_insert_left.has_value() == true
          // Insert will *not* happen in the lower stage.
          // Need to look into the next stage to identify the target_size
          // lower-bound w/ insert effect
          // 分界和插入点分别属于不同前缀，当前组只需按原大小细分。
          assert(split_iter.index() != insert_index);
          locate_nxt = NXT_STAGE_T::recursively_locate_split(
              current_size, extra_size + split_iter.size_to_nxt(),
              target_size, split_at.nxt());
#ifndef NDEBUG
          if (split_iter.index() < insert_index) {
            assert(*is_insert_left == false);
          } else {
            assert(*is_insert_left == true);
          }
#endif
        }
        // 内层整组留在左侧时，推进本层或继续向外层传递进位。
        if (locate_nxt) {
          if (split_iter.is_last()) {
            return true;
          } else {
            ++split_at;
            return false;
          }
        } else {
          return false;
        }
      } else {
        // 已到版本段却仍要求向内插入，说明层级计划不合法。
        ceph_abort_msg("impossible path");
        return false;;
      }
    }
  }

  /*
   * container appender type system
   *   container_t::Appender(NodeExtentMutable& mut, char* p_append)
   *   append(const container_t& src, index_t from, index_t items)
   *   wrap() -> char*
   * IF !IS_BOTTOM:
   *   open_nxt(const key_get_type&)
   *   open_nxt(const full_key_t&)
   *       -> std::tuple<NodeExtentMutable&, char*>
   *   wrap_nxt(char* p_append)
   * ELSE
   *   append(const full_key_t& key, const value_input_t& value)
   */
  // 仅非底层追加器需要为尚未完成的后缀保存写入状态。
  template <KeyT KT>
  struct _BaseWithNxtAppender {
    // 子追加器继承同一种键来源，沿当前前缀继续写入。
    typename NXT_STAGE_T::template StagedAppender<KT> _nxt;
  };
  // 管理嵌套写入的打开与收尾顺序，逐层把子容器边界交还父层。
  template <KeyT KT>
  class StagedAppender
      : std::conditional_t<IS_BOTTOM, _BaseEmpty, _BaseWithNxtAppender<KT>> {
   public:
    // 默认未绑定目标，调用方可选择从空区间或既有末项开始。
    StagedAppender() = default;
    // 析构时应已显式完成所有层的收尾，不能遗留半个分组。
    ~StagedAppender() {
      assert(!require_wrap_nxt);
      assert(!valid());
    }
    // 绑定物理追加器后才允许写入，收尾后恢复为空。
    bool valid() const { return appender.has_value(); }
    // 返回本层下一次写入所在的槽号。
    index_t index() const {
      assert(valid());
      return _index;
    }
    // 尚有子容器未收尾时不能直接追加整项。
    bool in_progress() const { return require_wrap_nxt; }
    // TODO: pass by reference
    // 绑定新目标区间，从零号槽开始构造。
    void init_empty(NodeExtentMutable* p_mut, char* p_start) {
      assert(!valid());
      appender = typename container_t::template Appender<KT>(p_mut, p_start);
      _index = 0;
    }
    // 合并时沿左节点末项下降，在首个不同的键段后续写。
    void init_tail(NodeExtentMutable* p_mut,
                   const container_t& container,
                   match_stage_t stage) {
      assert(!valid());
      auto iter = iterator_t(container);
      // 只有末组可能和右节点的首组共享前缀。
      iter.seek_last();
      // 到合并层后保留已有全部项，写入位置设在末项之后。
      if (stage == STAGE) {
        appender = iter.template get_appender<KT>(p_mut);
        _index = iter.index() + 1;
        if constexpr (!IS_BOTTOM) {
          assert(!this->_nxt.valid());
        }
      } else {
        assert(stage < STAGE);
        if constexpr (!IS_BOTTOM) {
          // 仍共享前缀时重开末项，子容器完成前不增加本层槽号。
          appender = iter.template get_appender_opened<KT>(p_mut);
          _index = iter.index();
          require_wrap_nxt = true;
          // 将目标视图移到该末项内部，继续寻找实际续写层。
          auto nxt_container = iter.get_nxt_container();
          this->_nxt.init_tail(p_mut, nxt_container, stage);
        } else {
          ceph_abort_msg("impossible path");
        }
      }
    }
    // possible to make src_iter end if to_index == INDEX_END
    // 批量复制完整项，源游标与目标槽号按实际复制数量同步推进。
    void append_until(StagedIterator& src_iter, index_t& to_index) {
      assert(!require_wrap_nxt);
      auto s_index = src_iter.index();
      // 底层复制还负责把终点哨兵解析成源容器的实际槽号。
      src_iter.get().template copy_out_until<KT>(*appender, to_index);
      assert(src_iter.index() == to_index);
      assert(to_index >= s_index);
      auto increment = (to_index - s_index);
      // 只在确实跨过源项时增加目标槽号并废弃旧子游标。
      if (increment) {
        _index += increment;
        if constexpr (!IS_BOTTOM) {
          src_iter.get_nxt().reset();
        }
      }
    }
    // 追加完整键值，逐层创建前缀并交回最终值地址。
    void append(const full_key_t<KT>& key,
                const value_input_t& value, const value_t*& p_value) {
      assert(!require_wrap_nxt);
      if constexpr (!IS_BOTTOM) {
        // 打开子容器写完后缀后立即收尾，下一项才可复用本层追加器。
        auto& nxt = open_nxt(key);
        nxt.append(key, value, p_value);
        wrap_nxt();
      } else {
        // 版本层直接构造值，写完一个完整槽再递增。
        appender->append(key, value, p_value);
        ++_index;
      }
    }
    // 完成当前容器并返回写入边界，供外层计算实际占用。
    char* wrap() {
      assert(valid());
      assert(_index > 0);
      if constexpr (!IS_BOTTOM) {
        // 若仍有打开的子组，须由内向外依次封闭。
        if (require_wrap_nxt) {
          wrap_nxt();
        }
      }
      // 保存物理边界后解除绑定，防止再次完成同一容器。
      auto ret = appender->wrap();
      appender.reset();
      return ret;
    }
    // 部分复制已有项时用源键段创建目标前缀。
    typename NXT_STAGE_T::template StagedAppender<KT>&
    open_nxt(key_get_type paritial_key) {
      assert(!require_wrap_nxt);
      if constexpr (!IS_BOTTOM) {
        // 标记尚未收尾，再用父层提供的写入区域初始化空子组。
        require_wrap_nxt = true;
        auto [p_mut, p_append] = appender->open_nxt(paritial_key);
        this->_nxt.init_empty(p_mut, p_append);
        return this->_nxt;
      } else {
        ceph_abort_msg("impossible path");
      }
    }
    // 插入新键时让容器从完整键中提取本层字段。
    typename NXT_STAGE_T::template StagedAppender<KT>&
    open_nxt(const full_key_t<KT>& key) {
      assert(!require_wrap_nxt);
      if constexpr (!IS_BOTTOM) {
        require_wrap_nxt = true;
        // 父层先确定子容器可写位置，后缀从该处开始构造。
        auto [p_mut, p_append] = appender->open_nxt(key);
        this->_nxt.init_empty(p_mut, p_append);
        return this->_nxt;
      } else {
        ceph_abort_msg("impossible path");
      }
    }
    // 仅可续写已经打开的子容器，不能跳过前缀初始化。
    typename NXT_STAGE_T::template StagedAppender<KT>& get_nxt() {
      if constexpr (!IS_BOTTOM) {
        assert(require_wrap_nxt);
        return this->_nxt;
      } else {
        ceph_abort_msg("impossible path");
      }
    }
    // 将子容器的最终边界交回父层，完成当前前缀项。
    void wrap_nxt() {
      if constexpr (!IS_BOTTOM) {
        assert(require_wrap_nxt);
        require_wrap_nxt = false;
        // 先取得子层实际写入位置，父层才能补齐长度或偏移。
        auto p_append = this->_nxt.wrap();
        appender->wrap_nxt(p_append);
        // 整个子组收尾后才算完成一个本层槽。
        ++_index;
      } else {
        ceph_abort_msg("impossible path");
      }
    }
   private:
    // 持有当前层的物理写入状态，未初始化或已收尾时为空。
    std::optional<typename container_t::template Appender<KT>> appender;
    // 当前目标槽号，打开的组尚未计入已完成项数。
    index_t _index;
    // 为真表示子层仍在写入，父层尚未收到最终边界。
    bool require_wrap_nxt = false;
  };

  // 先补完不能整体复制的首组，再批量复制剩余完整项。
  template <KeyT KT>
  static void _append_range(
      StagedIterator& src_iter, StagedAppender<KT>& appender, index_t& to_index) {
    // 已耗尽的源只能对应尾后终点，此时仅需解析实际槽号。
    if (src_iter.is_end()) {
      // append done
      assert(to_index == INDEX_END);
      to_index = src_iter.index();
    } else if constexpr (!IS_BOTTOM) {
      // 目标已有打开的前缀时，将源组的剩余后缀接到同一组内。
      if (appender.in_progress()) {
        // appender has appended something at the current item,
        // cannot append the current item as-a-whole
        index_t to_index_nxt = INDEX_END;
        // 递归复制到子组末尾，随后源和目标各完成一个前缀。
        NXT_STAGE_T::template _append_range<KT>(
            src_iter.nxt(), appender.get_nxt(), to_index_nxt);
        ++src_iter;
        appender.wrap_nxt();
      } else if (src_iter.in_progress()) {
        // src_iter is not at the beginning of the current item,
        // cannot append the current item as-a-whole
        // 源从组内开始时，目标需重建前缀并跳过分界之前的后缀。
        index_t to_index_nxt = INDEX_END;
        // 沿已定位的源子游标复制，不能从组首重复读取。
        NXT_STAGE_T::template _append_range<KT>(
            src_iter.get_nxt(), appender.open_nxt(src_iter.get_key()), to_index_nxt);
        ++src_iter;
        appender.wrap_nxt();
      } else {
        // we can safely append the current item as-a-whole
      }
    }
    // 首组已对齐，余下部分可直接按整项追加。
    appender.append_until(src_iter, to_index);
  }

  // 在已到达的边界处决定是停在项前还是进入其内部继续复制。
  template <KeyT KT>
  static void _append_into(StagedIterator& src_iter, StagedAppender<KT>& appender,
                           position_t& position, match_stage_t stage) {
    assert(position.index == src_iter.index());
    // reaches the last item
    // 已到指定层时不复制边界项，未用的后缀位置归零。
    if (stage == STAGE) {
      // done, end recursion
      if constexpr (!IS_BOTTOM) {
        position.nxt = position_t::nxt_t::begin();
      }
    } else {
      assert(stage < STAGE);
      // proceed append in the next stage
      // 边界在组内时打开同一前缀，只复制目标位置之前的后缀。
      NXT_STAGE_T::template append_until<KT>(
          src_iter.nxt(), appender.open_nxt(src_iter.get_key()),
          position.nxt, stage);
    }
  }

  // 复制到指定插入位置之前，并把源位置换算为相对复制起点的坐标。
  template <KeyT KT>
  static void append_until(StagedIterator& src_iter, StagedAppender<KT>& appender,
                           position_t& position, match_stage_t stage) {
    index_t from_index = src_iter.index();
    index_t& to_index = position.index;
    assert(from_index <= to_index);
    // 版本项没有更细边界，直接按槽号复制。
    if constexpr (IS_BOTTOM) {
      assert(stage == STAGE);
      appender.append_until(src_iter, to_index);
    } else {
      assert(stage <= STAGE);
      // 起点和终点在同一组时跳过整项复制，直接处理后缀。
      if (src_iter.index() == to_index) {
        _append_into<KT>(src_iter, appender, position, stage);
      } else {
        // 尾后表示本层复制完毕，末项则表示还须进入最后一组。
        if (to_index == INDEX_END) {
          assert(stage == STAGE);
        } else if (to_index == INDEX_LAST) {
          assert(stage < STAGE);
        }
        // 先复制跨过的组，随后处理边界组内部的路径。
        _append_range<KT>(src_iter, appender, to_index);
        _append_into<KT>(src_iter, appender, position, stage);
      }
    }
    // 扣除源起点，使插入位置适用于新右节点。
    to_index -= from_index;
  }

  // 在已复制的前缀之后插入新键，返回源在本层是否已耗尽。
  template <KeyT KT>
  static bool append_insert(
      const full_key_t<KT>& key, const value_input_t& value,
      StagedIterator& src_iter, StagedAppender<KT>& appender,
      bool is_front_insert, match_stage_t& stage, const value_t*& p_value) {
    assert(src_iter.valid());
    // 到达插入层时写入完整新项，不消耗后面的源项。
    if (stage == STAGE) {
      appender.append(key, value, p_value);
      // 新项写完后仍以源游标判断是否需要继续复制。
      if (src_iter.is_end()) {
        return true;
      } else {
        return false;
      }
    } else {
      assert(stage < STAGE);
      if constexpr (!IS_BOTTOM) {
        // 复用之前打开的子容器，在指定内层写入。
        auto nxt_is_end = NXT_STAGE_T::template append_insert<KT>(
            key, value, src_iter.get_nxt(), appender.get_nxt(),
            is_front_insert, stage, p_value);
        // 组内没有剩余源项时才关闭目标子组并推进源前缀。
        if (nxt_is_end) {
          appender.wrap_nxt();
          ++src_iter;
          // 若新键位于新节点开头，将已完整写出的前缀层级回传给跟踪方。
          if (is_front_insert) {
            stage = STAGE;
          }
          // 当前前缀也已用尽时继续通知外层收尾。
          if (src_iter.is_end()) {
            return true;
          }
        }
        return false;
      } else {
        ceph_abort_msg("impossible path");
      }
    }
  }

  /* TrimType:
   *   BEFORE: remove the entire container, normally means the according higher
   *           stage iterator needs to be trimmed as-a-whole.
   *   AFTER: retain the entire container, normally means the trim should be
   *          start from the next iterator at the higher stage.
   *   AT: trim happens in the current container, and the according higher
   *       stage iterator needs to be adjusted by the trimmed size.
   */
  // 从内层向外裁剪分界后的内容，报告整组去留或实际缩减字节。
  static std::tuple<TrimType, node_offset_t>
  recursively_trim(NodeExtentMutable& mut, StagedIterator& trim_at) {
    // 未进入本层表示边界在整组之前，交给父层一并移除。
    if (!trim_at.valid()) {
      return {TrimType::BEFORE, 0u};
    }
    // 尾后表示本组全部保留，父层应从下一组开始裁剪。
    if (trim_at.is_end()) {
      return {TrimType::AFTER, 0u};
    }

    auto& iter = trim_at.get();
    if constexpr (!IS_BOTTOM) {
      // 读取原有子游标，避免把未进入的组误建为已定位的组。
      auto [type, trimmed] = NXT_STAGE_T::recursively_trim(
          mut, trim_at.get_nxt());
      node_offset_t trim_size;
      // 子组完整保留时，若它也是末组则本层同样全部保留。
      if (type == TrimType::AFTER) {
        if (iter.is_last()) {
          return {TrimType::AFTER, 0u};
        }
        // 否则推进到下一项，从该项起移走所有剩余内容。
        ++trim_at;
        trim_size = iter.trim_until(mut);
      } else if (type == TrimType::BEFORE) {
        // 首个子组就要整组移除时，由外层直接裁掉本容器。
        if (iter.index() == 0) {
          return {TrimType::BEFORE, 0u};
        }
        // 前面仍有保留项，从当前组开始截断。
        trim_size = iter.trim_until(mut);
      } else {
        // 子组仅部分保留，修正其长度并裁掉后续各组。
        trim_size = iter.trim_at(mut, trimmed);
      }
      // 把本层总缩减量交给外层继续修正布局。
      return {TrimType::AT, trim_size};
    } else {
      // 版本段从零号槽切开意味着该组没有任何保留项。
      if (iter.index() == 0) {
        return {TrimType::BEFORE, 0u};
      } else {
        // 只删除分界及其后的版本，返回缩减字节数。
        auto trimmed = iter.trim_until(mut);
        return {TrimType::AT, trimmed};
      }
    }
  }

  // 对左节点执行最终裁剪，最外层没有父组可代为删除。
  static void trim(NodeExtentMutable& mut, StagedIterator& trim_at) {
    auto [type, trimmed] = recursively_trim(mut, trim_at);
    // 整个容器都应移除时由节点自身完成清空。
    if (type == TrimType::BEFORE) {
      assert(trim_at.valid());
      auto& iter = trim_at.get();
      iter.trim_until(mut);
    }
  }

  // 递归删除一个键，返回实际删除层、缩减字节和后继是否已定位。
  static std::optional<std::tuple<match_stage_t, node_offset_t, bool>>
  proceed_erase_recursively(
      NodeExtentMutable& mut,
      const container_t& container,     // IN
      const char* p_left_bound,         // IN
      position_t& pos) {                // IN&OUT
    auto iter = iterator_t(container);
    auto& index = pos.index;
    assert(is_valid_index(index));
    // 修改前先记录是否末项，搬移后不能再按旧布局判断后继。
    iter.seek_at(index);
    bool is_last = iter.is_last();

    if constexpr (!IS_BOTTOM) {
      auto nxt_container = iter.get_nxt_container();
      // 优先尝试只删后缀，避免删除仍由其他键共享的前缀。
      auto ret = NXT_STAGE_T::proceed_erase_recursively(
          mut, nxt_container, p_left_bound, pos.nxt);
      // 内层已实际删除时，本层只调整尺寸并补找后继。
      if (ret.has_value()) {
        // erased at lower level
        auto [r_stage, r_erase_size, r_done] = *ret;
        assert(r_erase_size != 0);
        // 用负字节增量收缩当前前缀下的空间。
        iter.update_size(mut, -r_erase_size);
        // 后继已在内层找到时，外层槽号无需移动。
        if (r_done) {
          // done, the next_pos is calculated
          return ret;
        } else {
          // 本层也是末组，继续向上寻找下一前缀。
          if (is_last) {
            // need to find the next pos at upper stage
            return ret;
          } else {
            // done, calculate the next pos
            // 当前组仍存在，后继是下一组的第一个完整键。
            ++index;
            pos.nxt = NXT_STAGE_T::position_t::begin();
            return {{r_stage, r_erase_size, true}};
          }
        }
      }
      // not erased at lower level
    }

    // not erased yet
    // 唯一项删除后容器会空，暂不搬移，交由父层连同前缀一起删。
    if (index == 0 && is_last) {
      // need to erase from the upper stage
      return std::nullopt;
    } else {
      // 本层还有其他项可保留，在此一次移除目标项及其全部后缀。
      auto erase_size = iter.erase(mut, p_left_bound);
      assert(erase_size != 0);
      // 删除末项后原槽没有后继，返回假要求外层继续找。
      if (is_last) {
        // need to find the next pos at upper stage
        return {{STAGE, erase_size, false}};
      } else {
        // done, calculate the next pos (should be correct already)
        // 非末项删除后下一项补到原槽，其后缀从零号槽开始。
        if constexpr (!IS_BOTTOM) {
          assert(pos.nxt == NXT_STAGE_T::position_t::begin());
        }
        return {{STAGE, erase_size, true}};
      }
    }
  }

  // 删除节点内指定键，把位置改写为后继或节点尾后，返回槽号变化的层级。
  static match_stage_t erase(
      NodeExtentMutable& mut,
      const container_t& node_stage,    // IN
      position_t& erase_pos) {          // IN&OUT
    // 从节点取得统一搬移边界，逐层定位可以实际执行删除的容器。
    auto p_left_bound = node_stage.p_left_bound();
    auto ret = proceed_erase_recursively(
        mut, node_stage, p_left_bound, erase_pos);
    // 有结果说明内层已完成搬移，无需重复删除。
    if (ret.has_value()) {
      auto [r_stage, r_erase_size, r_done] = *ret;
      std::ignore = r_erase_size;
      // 已找到后继时直接使用递归写回的路径。
      if (r_done) {
        assert(!erase_pos.is_end());
        return r_stage;
      } else {
        // erased the last kv
        // 所有外层都没有后继，统一返回整条路径尾后。
        erase_pos = position_t::end();
        return r_stage;
      }
    } else {
      // 每层都只有一个槽时，由节点直接删除最后一条完整路径。
      assert(node_stage.keys() == 1);
      node_stage.erase_at(mut, node_stage, 0, p_left_bound);
      // 空节点没有后继，变化发生在节点首段。
      erase_pos = position_t::end();
      return STAGE;
    }
  }

  // 比较左节点最大键和右节点最小键，计算合并层及可扣除的重复字节。
  static std::tuple<match_stage_t, node_offset_t> evaluate_merge(
      const key_view_t& left_pivot_index,
      const container_t& right_container) {
    auto r_iter = iterator_t(right_container);
    // 只需沿右侧首项下降，其余项不会与左侧共享更长边界。
    r_iter.seek_at(0);
    // 合并后本层共用一个容器头，先扣除右侧头部。
    node_offset_t compensate = r_iter.header_size();
    auto cmp = left_pivot_index <=> r_iter.get_key();
    // 边界前缀相同时右侧首项可接入左侧末组。
    if (cmp == std::strong_ordering::equal) {
      if constexpr (!IS_BOTTOM) {
        // the index is equal, compensate and look at the lower stage
        // 继续扣除重复前缀的字节，再比较更深一段。
        compensate += r_iter.size_to_nxt();
        auto r_nxt_container = r_iter.get_nxt_container();
        auto [ret_stage, ret_compensate] = NXT_STAGE_T::evaluate_merge(
            left_pivot_index, r_nxt_container);
        // 汇总各层节省量，实际续写层取决于首个不等的段。
        compensate += ret_compensate;
        return {ret_stage, compensate};
      } else {
        // 两侧连版本都相等意味着完整键重复，违反相邻节点的顺序约束。
        ceph_abort_msg("impossible path: left_pivot_key == right_first_key");
      }
    } else if (cmp == std::strong_ordering::less) {
      // ok, do merge here
      // 左段严格较小时从本层拼接，右侧各项本身都要保留。
      return {STAGE, compensate};
    } else {
      // 左侧边界大于右侧首项意味着节点次序异常。
      ceph_abort_msg("impossible path: left_pivot_key < right_first_key");
    }
  }
};

/**
 * Configurations for struct staged
 *
 * staged_params_* assembles different container_t implementations (defined by
 * stated::_iterator_t) by STAGE, and constructs the final multi-stage
 * implementations for different node layouts defined by
 * node_extent_t<FieldType, NODE_TYPE>.
 *
 * The specialized implementations for different layouts are accessible through
 * the helper type node_to_stage_t<node_extent_t<FieldType, NODE_TYPE>>.
 *
 * Specifically, the settings of 8 layouts are:
 *
 * The layout (N0, LEAF/INTERNAL) has 3 stages:
 * - STAGE_LEFT:   node_extent_t<node_fields_0_t, LEAF/INTERNAL>
 * - STAGE_STRING: item_iterator_t<LEAF/INTERNAL>
 * - STAGE_RIGHT:  sub_items_t<LEAF/INTERNAL>
 *
 * The layout (N1, LEAF/INTERNAL) has 3 stages:
 * - STAGE_LEFT:   node_extent_t<node_fields_1_t, LEAF/INTERNAL>
 * - STAGE_STRING: item_iterator_t<LEAF/INTERNAL>
 * - STAGE_RIGHT:  sub_items_t<LEAF/INTERNAL>
 *
 * The layout (N2, LEAF/INTERNAL) has 2 stages:
 * - STAGE_STRING: node_extent_t<node_fields_2_t, LEAF/INTERNAL>
 * - STAGE_RIGHT:  sub_items_t<LEAF/INTERNAL>
 *
 * The layout (N3, LEAF) has 1 stage:
 * - STAGE_RIGHT:  node_extent_t<leaf_fields_3_t, LEAF>
 *
 * The layout (N3, INTERNAL) has 1 stage:
 * - STAGE_RIGHT:  node_extent_t<internal_fields_3_t, INTERNAL>
 */

// 嵌套版本组使用子项容器，值类型随内部节点或叶节点变化。
template <node_type_t _NODE_TYPE>
struct staged_params_subitems {
  using container_t = sub_items_t<_NODE_TYPE>;
  static constexpr auto NODE_TYPE = _NODE_TYPE;
  // 到版本段停止下降，后续类型只供模板引用。
  static constexpr auto STAGE = STAGE_RIGHT;

  // dummy type in order to make our type system work
  // any better solution to get rid of this?
  using next_param_t = staged_params_subitems<NODE_TYPE>;
};

// 嵌套字符串组按变长项顺序访问，每个对象再关联版本组。
template <node_type_t _NODE_TYPE>
struct staged_params_item_iterator {
  using container_t = item_iterator_t<_NODE_TYPE>;
  static constexpr auto NODE_TYPE = _NODE_TYPE;
  static constexpr auto STAGE = STAGE_STRING;

  // 下一层保持节点种类，以便正确解释版本槽内的值。
  using next_param_t = staged_params_subitems<NODE_TYPE>;
};

// 前两种布局由节点自身索引左段，再进入变长字符串组。
template <typename NodeType>
struct staged_params_node_01 {
  using container_t = NodeType;
  static constexpr auto NODE_TYPE = NodeType::NODE_TYPE;
  static constexpr auto STAGE = STAGE_LEFT;

  // 左段下的字符串通过顺序迭代器定位。
  using next_param_t = staged_params_item_iterator<NODE_TYPE>;
};

// 省略整个左段时，直接用节点槽索引命名空间和对象名。
template <typename NodeType>
struct staged_params_node_2 {
  using container_t = NodeType;
  static constexpr auto NODE_TYPE = NodeType::NODE_TYPE;
  static constexpr auto STAGE = STAGE_STRING;

  // 字符串已由节点承担，后续只需索引版本。
  using next_param_t = staged_params_subitems<NODE_TYPE>;
};

// 只保留版本段的节点直接存放地址或叶值，无需嵌套容器。
template <typename NodeType>
struct staged_params_node_3 {
  using container_t = NodeType;
  static constexpr auto NODE_TYPE = NodeType::NODE_TYPE;
  static constexpr auto STAGE = STAGE_RIGHT;

  // dummy type in order to make our type system work
  // any better solution to get rid of this?
  // 自引用仅用于满足模板类型要求，不产生实际递归。
  using next_param_t = staged_params_node_3<NodeType>;
};

// 按节点字段布局在编译期选择首层容器及后续阶段。
template <typename NodeType, typename Enable = void> struct _node_to_stage_t;
// 两种左段布局共用递归结构，具体节点决定是否存储分片和池。
template <typename NodeType>
struct _node_to_stage_t<NodeType,
    std::enable_if_t<NodeType::FIELD_TYPE == field_type_t::N0 ||
                     NodeType::FIELD_TYPE == field_type_t::N1>> {
  using type = staged<staged_params_node_01<NodeType>>;
};
// 已压缩左段的布局从字符串段开始查找。
template <typename NodeType>
struct _node_to_stage_t<NodeType,
    std::enable_if_t<NodeType::FIELD_TYPE == field_type_t::N2>> {
  using type = staged<staged_params_node_2<NodeType>>;
};
// 对象名前缀也已压缩的布局只比较版本。
template <typename NodeType>
struct _node_to_stage_t<NodeType,
    std::enable_if_t<NodeType::FIELD_TYPE == field_type_t::N3>> {
  using type = staged<staged_params_node_3<NodeType>>;
};
// 节点布局层通过此别名取得匹配的分段读写实现。
template <typename NodeType>
using node_to_stage_t = typename _node_to_stage_t<NodeType>::type;

}

template<typename T>
concept HasDoFormatTo = requires(T x, std::back_insert_iterator<fmt::memory_buffer> out) {
  { x.do_format_to(out, true) } -> std::same_as<decltype(out)>;
};
namespace fmt {
// placed in the fmt namespace due to an ADL bug in g++ < 12
// (https://gcc.gnu.org/bugzilla/show_bug.cgi?id=92944).
template <HasDoFormatTo T> struct formatter<T> : formatter<std::string_view> {
  template <typename FormatContext>
  auto format(const T& staged_iterator, FormatContext& ctx) const {
    return staged_iterator.do_format_to(ctx.out(), true);
  }
};
}
