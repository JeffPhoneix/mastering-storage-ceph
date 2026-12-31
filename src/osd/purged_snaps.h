// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

/**
 * \file
 * \brief Store-independent helpers for the OSD's purged_snaps records.
 *
 * The OSD records the purged snaps of all pools as omap rows of the
 * 'purged_snaps' meta object, one row per contiguous interval:
 *   key:   "PSN__<pool>_<end - 1, as %016x>"
 *   value: encode(int64_t pool), encode(snapid_t begin), encode(snapid_t end)
 * (the interval is half-open: [begin, end)).
 *
 * The snap-mapper's mapping keys start with "SNA_<pool>_<snap, as %016X>_".
 *
 * Note that the pool is formatted in decimal. Thus keys of different pools
 * do not sort numerically (e.g. pool 20 sorts before pool 3). Keys of a
 * single pool do.
 *
 * Used by both the Classic and the Crimson OSD.
 */

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <iterator>
#include <map>
#include <optional>
#include <set>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <fmt/format.h>

#include "include/buffer.h"
#include "include/ceph_assert.h"
#include "include/encoding.h"
#include "include/object.h"
#include "include/rados.h"
#include "osd/osd_types.h"

namespace ceph::osd::purged_snaps {

// 标识已清理区间行，拼接池编号时还会再加一个下划线。
inline constexpr std::string_view row_prefix{"PSN_"};
// 标识按快照枚举克隆的反向行，供巡检筛选键空间。
inline constexpr std::string_view mapping_prefix{"SNA_"};

/// a half-open interval [begin, end) of purged snaps of one pool
// 按池记录连续的已清理快照编号，边界均以快照编号为单位。
struct interval_t {
  // 只有同一池内的区间才可合并。
  int64_t pool{0};
  // 起点本身属于已清理范围。
  snapid_t begin;
  // 终点是首个不包含的编号，磁盘键使用它的前一个编号。
  snapid_t end;

  // 默认按池、起点、终点依次比较，供排序和完整行查重共用。
  auto operator<=>(const interval_t&) const = default;

  // 调用方先限定池，这里仅按左闭右开边界判定命中。
  [[nodiscard]] constexpr bool contains(snapid_t snap) const noexcept
  {
    return begin <= snap && snap < end;
  }
};

/// the purged snaps reported by the OSDMap (or by the monitor), per epoch
// 外层按 OSDMap 版本分组，内层将池编号映射到该版本报告的区间集合。
using by_epoch_t =
  std::map<epoch_t, mempool::osdmap::map<int64_t, snap_interval_set_t>>;

// --- purged_snaps rows

/// the key of the row of 'pool' whose interval ends at 'last' (inclusive)
// 使用包含在区间内的末项定位行，让下界查找能命中恰好结束于目标的区间。
[[nodiscard]] inline std::string make_key(int64_t pool, snapid_t last)
{
  // 头对象和快照目录的保留编号不能充当已清理快照。
  ceph_assert(last != CEPH_NOSNAP && last != CEPH_SNAPDIR);
  // 同池末项采用定宽小写十六进制，使字典序与编号顺序一致。
  return fmt::format(
    "{}_{}_{:016x}", row_prefix, pool, static_cast<uint64_t>(last));
}

// 将非空半开区间的排他终点换算成键中包含的末项。
[[nodiscard]] inline std::string make_key(const interval_t& iv)
{
  return make_key(iv.pool, iv.end - 1);
}

/// the common prefix of the keys of all rows of 'pool'
// 使用池号后的分隔符避免把池 2 的扫描范围扩大到池 20。
[[nodiscard]] inline std::string make_pool_prefix(int64_t pool)
{
  return fmt::format("{}_{}_", row_prefix, pool);
}

// 值按池、起点和排他终点编码，读取时无需从末项反推区间长度。
[[nodiscard]] inline ceph::buffer::list encode_value(const interval_t& iv)
{
  ceph::buffer::list bl;
  ceph::encode(iv.pool, bl);
  ceph::encode(iv.begin, bl);
  ceph::encode(iv.end, bl);
  return bl;
}

/**
 * decode one purged_snaps row
 *
 * \returns std::nullopt if the key is not a purged_snaps key, if the value
 * cannot be decoded, if the interval is empty or out of range, or if the
 * key does not match the decoded interval.
 */
// 只有值可解码且能重建原键的合法区间才可纳入巡检索引。
[[nodiscard]] inline std::optional<interval_t> decode_row(
  std::string_view key,
  std::string_view value)
{
  // 先排除其他类型的元数据，避免按区间布局解码。
  if (!key.starts_with(row_prefix)) {
    return std::nullopt;
  }
  interval_t iv;
  try {
    ceph::buffer::list bl;
    // 将借用的字节视图复制进解码缓冲区。
    bl.append(value);
    auto p = bl.cbegin();
    // 与写入顺序一致，最后一个字段保留排他终点。
    ceph::decode(iv.pool, p);
    ceph::decode(iv.begin, p);
    ceph::decode(iv.end, p);
  // 缓冲区不足等解码异常转为空结果，避免使用只读出部分字段的区间。
  } catch (const ceph::buffer::error&) {
    return std::nullopt;
  }
  // 先排除空区间和越界末项，再重建键核对池及末项是否一致。
  if (iv.begin >= iv.end || iv.end > CEPH_MAXSNAP + 1 || key != make_key(iv)) {
    return std::nullopt;
  }
  return iv;
}

// --- snap-mapper mapping keys

// 反向键的公共部分足以判断快照是否已清理，克隆归属另行核对。
struct mapping_key_t {
  // 从十进制池号恢复查询已清理区间所需的池。
  int64_t pool{0};
  // 记录键中定宽十六进制字段表示的快照编号。
  snapid_t snap;

  // 比较时先区分池，再区分同池的快照。
  auto operator<=>(const mapping_key_t&) const = default;
};

/// the prefix shared by all mapping keys of 'snap' in 'pool'
// 构造同池同快照所有分片共用的反向键前缀。
[[nodiscard]] inline std::string make_mapping_prefix(
  int64_t pool,
  snapid_t snap)
{
  // note: the snap is formatted as a 64-bit hex number, and not
  // according to the text representation of snapid_t
  // 禁止用头对象或快照目录的占位编号发起快照枚举。
  ceph_assert(snap != CEPH_NOSNAP && snap != CEPH_SNAPDIR);
  // 反向键沿用大写十六进制快照编号和末尾分隔符。
  return fmt::format(
    "{}{}_{:016X}_", mapping_prefix, pool, static_cast<uint64_t>(snap));
}

/// extract the pool and the snap from a mapping key
// 只解析池号和快照字段，成功不能证明还存在合法的对象后缀。
[[nodiscard]] inline std::optional<mapping_key_t> parse_mapping_key(
  std::string_view key)
{
  // 非反向索引行没有这一组定位字段。
  if (!key.starts_with(mapping_prefix)) {
    return std::nullopt;
  }
  // 去掉类型标记后，剩余视图从十进制池号开始。
  key.remove_prefix(mapping_prefix.size());
  const auto* const key_end = key.data() + key.size();

  mapping_key_t parsed;
  // 池号长度可变，使用转换停止的位置确定分隔符。
  const auto [pool_end, pool_ec] =
    std::from_chars(key.data(), key_end, parsed.pool);
  // 排除数值解析失败、缺少分隔符和池号后混入其他字符的键。
  if (pool_ec != std::errc{} || pool_end == key_end || *pool_end != '_') {
    return std::nullopt;
  }

  constexpr std::size_t snap_digits = 16;
  const std::string_view snap_part{pool_end + 1, key_end};
  // 先保证能访问第十七个字符，再检查它是否分隔快照和对象。
  if (snap_part.size() <= snap_digits || snap_part[snap_digits] != '_') {
    return std::nullopt;
  }
  uint64_t snap{0};
  const auto* const digits_end = snap_part.data() + snap_digits;
  // 限制十六进制解析的终点，避免消费后续分片或对象文本。
  const auto [snap_end, snap_ec] =
    std::from_chars(snap_part.data(), digits_end, snap, 16);
  // 即使读出了数值，也要拒绝未用满十六位的部分解析。
  if (snap_ec != std::errc{} || snap_end != digits_end) {
    return std::nullopt;
  }
  parsed.snap = snap;
  return parsed;
}

/**
 * the part of a mapping key that follows the pool and the snap, i.e. the
 * (optional) shard and the object. That is the part matched against a
 * PG's hash prefixes (see SnapMapper::get_object_prefixes()).
 * Empty if the key is not a well-formed mapping key.
 */
// 返回原键中可与 PG 前缀比较的视图，调用者需保持原字符串有效。
[[nodiscard]] inline std::string_view mapping_key_object(std::string_view key)
{
  // 公共部分不合法时不给分裂迁移逻辑提供可匹配的后缀。
  if (!parse_mapping_key(key)) {
    return {};
  }
  // skip "<pool>_" and the fixed-width "<snap>_"
  constexpr std::size_t snap_part_len = 16 + 1;
  // 以池号末尾为基准跳过快照段，保留可选的分片标识。
  const auto pool_end = key.find('_', mapping_prefix.size());
  key.remove_prefix(pool_end + 1 + snap_part_len);
  return key;
}

// --- interval manipulation

/**
 * sort the intervals by (pool, begin), and merge the overlapping and the
 * adjacent intervals of each pool. Empty intervals are dropped.
 *
 * Within a pool, the resulting intervals are disjoint and non-adjacent,
 * and thus sorted by 'end' as well.
 */
// 将不同来源的区间整理为每个池内互不相接的有序范围。
[[nodiscard]] inline std::vector<interval_t> normalize(
  std::vector<interval_t> rows)
{
  // 移除空区间和颠倒的边界，避免为无效范围生成末项键。
  std::erase_if(rows, [](const interval_t& iv) { return iv.begin >= iv.end; });
  // 按数值排列池和起点，消除十进制池号在磁盘上按文本排序的影响。
  std::ranges::sort(rows);

  std::vector<interval_t> merged;
  merged.reserve(rows.size());
  // 起点单调递增，每个区间只需与上一个合并结果比较。
  for (const auto& iv : rows) {
    // 同池且起点等于前一排他终点时，两段之间也没有空隙。
    if (!merged.empty() && merged.back().pool == iv.pool &&
        iv.begin <= merged.back().end) {
      // 遇到完全被包含的区间时保留原来更远的终点。
      merged.back().end = std::max(merged.back().end, iv.end);
    } else {
      // 跨池或中间有未清理编号时另开一段。
      merged.push_back(iv);
    }
  }
  return merged;
}

/// all the intervals of all the epochs, as reported. Not normalized.
// 展开各版本报告供后续统一合并，结果不再保留版本号。
[[nodiscard]] inline std::vector<interval_t> flatten(const by_epoch_t& purged)
{
  std::vector<interval_t> rows;
  // 同一池可能在多个版本重复出现，先保留所有报告。
  for (const auto& [epoch, by_pool] : purged) {
    // 每段都需携带池号，避免相同的快照编号跨池合并。
    for (const auto& [pool, snaps] : by_pool) {
      // 区间集合的第二项是编号个数，相加后才得到排他终点。
      for (const auto& [start, len] : snaps) {
        rows.push_back({pool, start, start + len});
      }
    }
  }
  return rows;
}

/// the omap changes that bring the rows on disk to their merged form
// 描述一次归并所需的 omap 差异，具体提交由存储调用者负责。
struct row_update_t {
  // 仅删除归并后没有对应末项的旧键。
  std::set<std::string> rm_keys;
  // 将新键和需原键覆盖的行映射到完整编码值。
  std::map<std::string, ceph::buffer::list> set_rows;

  // 两类改动都为空时可以省去本次区间写入。
  [[nodiscard]] bool empty() const noexcept
  {
    return rm_keys.empty() && set_rows.empty();
  }
};

/**
 * compute the omap changes required to merge 'added' into the 'existing'
 * rows (the rows read from disk - possibly overlapping or adjacent).
 *
 * The rows after the update are the normalized union of both inputs: no
 * two rows of a pool overlap or touch. Rows that are already in their final
 * form are not rewritten, and no key is both removed and set.
 */
// 对比磁盘已有行和合并后的全集，生成互不冲突的删除与覆盖操作。
[[nodiscard]] inline row_update_t merge_rows(
  std::span<const interval_t> existing,
  std::span<const interval_t> added)
{
  // 先汇集已有行和整批新增行，使同批不同版本的相邻区间也能合并。
  std::vector<interval_t> all{existing.begin(), existing.end()};
  std::ranges::copy(added, std::back_inserter(all));
  // 一次归并确定最终应保留的全部区间。
  const auto merged = normalize(std::move(all));

  std::vector<interval_t> sorted_existing{existing.begin(), existing.end()};
  // 另排旧行以便按完整区间查重，保留未归并的原始边界。
  std::ranges::sort(sorted_existing);

  row_update_t upd;
  // 从最终结果出发检查每条记录是否需要写回。
  for (const auto& iv : merged) {
    // 终点未变但起点提前时键相同，仍需覆盖旧值。
    if (!std::ranges::binary_search(sorted_existing, iv)) {
      // 用最终末项生成键，并将新边界一起写入值。
      upd.set_rows.emplace(make_key(iv), encode_value(iv));
    }
  }

  // a row's key is derived from its (pool, end). 'merged' is sorted by
  // (pool, begin) and is disjoint within a pool - so it is sorted by
  // (pool, end) as well.
  // 删除判断只比较决定键的池和终点，忽略可能被覆盖的起点。
  const auto pool_and_end = [](const interval_t& iv) {
    return std::pair{iv.pool, static_cast<uint64_t>(iv.end)};
  };
  // 逐个检查旧键是否仍由某个最终区间占用。
  for (const auto& iv : existing) {
    // 新结果中查不到相同末项才删除，避免删掉正要原键更新的行。
    if (!std::ranges::binary_search(
          merged, pool_and_end(iv), {}, pool_and_end)) {
      upd.rm_keys.insert(make_key(iv));
    }
  }
  return upd;
}

/**
 * a lookup table of purged snaps, built from rows in any order, that may
 * overlap or touch each other.
 */
// 为巡检保存按池分组的区间快照，后续查询无需逐对象重读元数据。
class index_t {
 public:
  // 尚未载入区间时，任意池的查询都无匹配。
  index_t() = default;
  // 构造时消除重叠，确保查询只需检查起点上界的前一项。
  explicit index_t(std::vector<interval_t> rows)
      : intervals{normalize(std::move(rows))}
  {}

  /// the purged interval containing 'snap' of 'pool', if any
  // 在指定池内查找包含目标编号的唯一区间。
  [[nodiscard]] std::optional<interval_t> find(
    int64_t pool,
    snapid_t snap) const
  {
    // 先缩小到同池切片，防止前驱落到其他池。
    const auto rows = pool_view(pool);
    // the only candidate is the last interval that starts at or before 'snap'
    // 找到起点严格大于目标的第一段，保留起点恰好相等的候选。
    const auto after = std::ranges::upper_bound(
      rows, static_cast<uint64_t>(snap), {},
      [](const interval_t& iv) { return static_cast<uint64_t>(iv.begin); });
    // 池内无记录或目标早于第一段时没有可回退的前驱。
    if (after == rows.begin()) {
      return std::nullopt;
    }
    // 前驱也可能已结束，仍需排除落在两段间隙或排他终点的编号。
    if (const auto& candidate = *std::prev(after); candidate.contains(snap)) {
      return candidate;
    }
    return std::nullopt;
  }

  /// the (sorted, disjoint) intervals of one pool
  // 借用索引中同池连续区间，视图不能比底层存储活得更久。
  [[nodiscard]] std::span<const interval_t> pool_view(int64_t pool) const
  {
    // 按池号投影做二分查找，同时确定切片首尾。
    const auto [first, last] =
      std::ranges::equal_range(intervals, pool, {}, &interval_t::pool);
    return {first, last};
  }

  // 返回归并后的区间数，一个区间可能覆盖多个快照。
  [[nodiscard]] std::size_t size() const noexcept { return intervals.size(); }
  // 没有任何已清理范围时可跳过残留映射检查。
  [[nodiscard]] bool empty() const noexcept { return intervals.empty(); }

 private:
  /// sorted by (pool, begin); disjoint and non-adjacent within a pool
  // 由索引持有归并后的记录，供各池的只读视图共享。
  std::vector<interval_t> intervals;
};

}  // namespace ceph::osd::purged_snaps
