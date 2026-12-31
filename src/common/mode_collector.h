// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 smarttab
#pragma once
/**
 * \file  A (small) container for fast mode lookups
 *   ('mode' here is the statistical mode of a set of values, i.e. the
 *   value that appears most frequently in the set).
 */

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cassert>
#include <cstddef>
#include <functional>
#include <memory_resource>
#include <ranges>
#include <unordered_map>

/**
 * ModeCollector is designed to collect a set of values (e.g. - the data digest
 * reported by each replica), associating each value with an object ID (in our
 * example - the replica ID), and efficiently finding the mode (the value that
 * appears most frequently) of the collected values.
 *
 * The template parameters are:
 * - ObjIdT: The type of the object ID (e.g., replica ID).
 * - K: The type of the value being collected.
 * - HshT: The hash function for K, to be used with the unordered_map.
 *   Note: if HshT is std::identity, then K must fit in size_t.
 * - MAX_ELEM is used to calculate the estimated memory footprint of the
 *   unordered_map.
 *
 * ModeCollector uses a monotonic buffer resource to manage memory
 * efficiently, avoiding frequent allocations and deallocations.
 * My tests (see link for details and caveats) show that using the PMR
 * allocator speeds up the mode-finding process by 20% to 40%.
 */

// 让不同键类型的收集器共享同一套判定结果。
struct ModeFinder {

  /// a 'non-templated' version of mode_status_t, to simplify usage.
  // 区分最高频并列、唯一领先和严格过半三种情况。
  enum class mode_status_t {
    no_mode_value,     ///< No clear victory for any value
    mode_value,        ///< we have a winner, but it appears in less than half
                       ///< of the samples
    authorative_value  ///< more than half of the samples are of the same value
  };
};

// note the use of std::identity: it's a pretty fast hash function,
// but we are restricted to size_t sized keys (per stdlib implementation
// of the unrdered map).

// 每次上报按值计票，散列结果要能放入平台的尺寸类型。
template <
    typename ObjIdT,  ///< how to identify the object that reported a value
    typename K,       ///< the type of the value being collected
    typename HshT = std::identity,  ///< the hash function for K
    int MAX_ELEM = 12>
  requires(
      std::invocable<HshT, K> &&
      sizeof(std::invoke_result_t<HshT, K>) <= sizeof(size_t))
class ModeCollector : public ModeFinder {
  // 每个不同的值只保留一个计数和一个代表来源。
  struct node_type_t {
    // 首次遇到该值时从零开始累加。
    size_t m_count{0};
    // 后一次上报同一值会覆盖前一次的来源标识。
    ObjIdT m_id;  ///< Stores the object ID associated with this value
  };

  // estimated (upper limit) memory footprint of the unordered_map
  // vvvvvvvvvvvvvvvvvvvvvvvvvvvv
  // Bucket array: typically 2x num_elements for good load factor
  // 按预计元素数的两倍估算桶指针占用的字节数。
  static const size_t BUCKET_ARRAY_SIZE = (MAX_ELEM * 2) * sizeof(void*);
  // Node storage: each elem needs hash + next-ptr
  // 估算每个节点额外保存的链接和散列开销。
  static constexpr size_t NODE_OVERHEAD = sizeof(void*) + sizeof(size_t);
  // 将键、计票数据和节点开销一并纳入预留空间。
  static constexpr size_t NODE_STORAGE =
      MAX_ELEM * (sizeof(K) + sizeof(node_type_t) + NODE_OVERHEAD);
  // PMR allocator overhead (alignment, bookkeeping)
  // 为分配时的对齐和管理信息预留额外字节。
  static constexpr size_t PMR_OVERHEAD_PER_ALLOC = 16;  // typical
  // bucket array + nodes
  // 分别计入桶和节点两部分的估算开销。
  static constexpr size_t TOTAL_OVERHEAD = PMR_OVERHEAD_PER_ALLOC * 2;
  // 总字节数只决定初始缓冲区大小，不限制实际插入数量。
  static constexpr size_t ESTIMATED_MEMORY_FOOTPRINT =
      BUCKET_ARRAY_SIZE + NODE_STORAGE + TOTAL_OVERHEAD;
  // ^^^^^^^^^^^^^^^^^^^^^^^^^^^^

  // 缓冲区内嵌于收集器，声明顺序使它晚于内存资源销毁。
  std::array<std::byte, ESTIMATED_MEMORY_FOOTPRINT> m_buffer;
  // 空间不足时可向上游申请，资源销毁时统一归还上游分配。
  std::pmr::monotonic_buffer_resource m_mbr{m_buffer.data(), m_buffer.size()};

  /// Map to store the occurrence count of each value
  // 频次表使用上述资源，析构顺序保证先销毁表内元素。
  std::pmr::unordered_map<
      K,
      node_type_t,
      HshT,
      std::equal_to<K> >
      m_frequency_map;

  /// Actual count of elements added
  // 分母按上报次数累计，同一来源重复插入也计票。
  size_t m_actual_count{0};

 public:
  // 调用方可通过具体收集器引用共享状态类型。
  using mode_status_t = ModeFinder::mode_status_t;

  // 即使并列也返回一个候选，使用其余字段前先检查状态。
  struct results_t {
    /// do we have a mode value?
    // 状态决定候选能否视为唯一胜者。
    mode_status_t tag;
    /// the mode value (if any)
    // 频率最高的候选值。
    K key;
    /// an object ID, "arbitrary" selected from the set of objects that
    /// reported the mode value
    // 最近一次上报该候选值的对象标识。
    ObjIdT id;
    /// the number of times the mode value was reported
    // 候选值出现的次数，包含重复上报。
    size_t count;
    // 默认比较依次考虑状态、候选、来源和票数。
    auto operator<=>(const results_t& rhs) const = default;
  };

  // 构造时将频次表的分配请求指向本对象的内存资源。
  explicit ModeCollector() : m_frequency_map(&m_mbr)
  {
    // 按预估不同值数量预留桶，减少重新散列。
    m_frequency_map.reserve(MAX_ELEM);
  }

  /// Add a value to the collector
  // 每次调用贡献一票，接口不向调用方传播异常。
  void insert(const ObjIdT& obj, const K& value) noexcept
  {
    // 以值为键定位计数节点，首次出现时创建。
    auto& node = m_frequency_map[value];
    node.m_count++;
    // Store the object ID associated with this value
    // (note: it's OK to overwrite the ID here)
    // 只保留最近的来源，无需保存全部上报者。
    node.m_id = obj;
    // 总票数与对应节点计数同步增长。
    m_actual_count++;
  }


  /**
   * Find the mode of the collected values
   *
   * Note: we are losing ~4% performance due to find_mode() not being noexcept.
   */
  // 从非空样本中选出票数最高的值，并检查是否并列。
  results_t find_mode()
  {
    // 空表没有可解引用的最大元素，调用前至少插入一次。
    assert(!m_frequency_map.empty());

    // 按计数投影比较，多个最高值中先取一个候选。
    auto max_elem = std::ranges::max_element(
        m_frequency_map, {},
        [](const auto& pair) { return pair.second.m_count; });

    // Check for clear victory
    // 严格过半必然唯一，可以省去第二次查找。
    if (max_elem->second.m_count > m_actual_count / 2) {
      return {
          mode_status_t::authorative_value, max_elem->first,
          max_elem->second.m_id, max_elem->second.m_count};
    }

    // Check for possible ties
    // 保存原票数，供恢复节点和判断平票使用。
    const auto max_elem_cnt = max_elem->second.m_count;

    // 暂时屏蔽首选项，查询期间不能并发访问这张表。
    max_elem->second.m_count = 0;  // Reset the count of the max element
    // 在余下的票数中找出最强竞争者。
    const auto second_best_elem = std::ranges::max_element(
        m_frequency_map, {},
        [](const auto& pair) { return pair.second.m_count; });
    // 在比较和返回前恢复原始计数，后续查询仍能看到完整样本。
    max_elem->second.m_count = max_elem_cnt;  // Restore the count

    // 另一项同票时没有唯一众数，返回的键仅代表其中一项。
    if (second_best_elem->second.m_count == max_elem_cnt) {
      return {
          mode_status_t::no_mode_value, max_elem->first, max_elem->second.m_id,
          max_elem_cnt};
    }

    // 唯一领先但未严格过半，包括恰好占一半且没有平票的情形。
    return {
        mode_status_t::mode_value, max_elem->first, max_elem->second.m_id,
        max_elem_cnt};
  }
};
