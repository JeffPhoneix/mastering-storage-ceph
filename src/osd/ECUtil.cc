// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#include "ECUtil.h"

#include <sstream>

#include <errno.h>
#include "common/ceph_context.h"
#include "global/global_context.h"
#include "include/encoding.h"

using namespace std;
using ceph::bufferlist;
using ceph::ErasureCodeInterfaceRef;
using ceph::Formatter;

template <typename T>
using shard_id_map = shard_id_map<T>;

// 将对象请求扩到整条带后，换算成每个分片共用的起点与长度。
std::pair<uint64_t, uint64_t>
ECUtil::stripe_info_t::chunk_aligned_ro_range_to_shard_ro_range(
    uint64_t _off, uint64_t _len) const {
  // 起点回退造成的前缀也要计入覆盖范围。
  auto [off, len] = ro_offset_len_to_stripe_ro_offset_len(_off, _len);
  // 以条带数换算单片块数，返回值仍以字节计。
  return std::make_pair(
    chunk_aligned_ro_offset_to_chunk_offset(off),
    chunk_aligned_ro_length_to_shard_length(len));
}

/*
ASCII Art describing the various variables in the following function:
                    start    end
                      |       |
                      |       |
                      |       |
           - - - - - -v- -+---+-----------+ - - - - - -
                 start_adj|   |           |      ^
to_read.offset - ->-------+   |           | chunk_size
                  |           |           |      v
           +------+ - - - - - + - - - - - + - - - - - -
           |                  |           |
           |                  v           |
           |              - - - - +-------+
           |               end_adj|
           |              +-------+
           |              |       |
           +--------------+       |
                          |       |
                          | shard |

Given an offset and size, this adds to a vector of extents describing the
minimal IO ranges on each shard.  If passed, this method will also populate
a superset of all extents required.
 */
// 一次遍历可同时生成数据片区间、单片位置并集或各片实际内容。
void ECUtil::stripe_info_t::ro_range_to_shards(
    uint64_t ro_offset,
    uint64_t ro_size,
    shard_extent_set_t *shard_extent_set,
    extent_set *extent_superset,
    buffer::list *bl,
    shard_extent_map_t *shard_extent_map) const {
  // Some of the maths below assumes size not zero.
  // 空请求不改动任何输出，避免下文用排他终点减一时下溢。
  if (ro_size == 0) {
    return;
  }

  // 仅在 k 个数据块间轮转，校验范围由外层根据并集生成。
  uint64_t k = get_k();

  // Aim is to minimise non-^2 divs (chunk_size is assumed to be a power of 2).
  // These should be the only non ^2 divs.
  // 首尾条带编号均包含在内，终点恰好对齐时不算下一条带。
  uint64_t begin_div = ro_offset / stripe_width;
  uint64_t end_div = (ro_offset + ro_size + stripe_width - 1) / stripe_width -
      1;
  // 将两个条带编号换成各自在单片中的块起点。
  uint64_t start = begin_div * chunk_size;
  uint64_t end = end_div * chunk_size;

  // 从首条带内部偏移确定第一个原始数据块。
  uint64_t start_shard = (ro_offset - begin_div * stripe_width) / chunk_size;
  // 以向上取整的终点减去向下取整的起点，计入首尾残块。
  uint64_t chunk_count = (ro_offset + ro_size + chunk_size - 1) / chunk_size -
      ro_offset / chunk_size;;

  // The end_shard needs a modulus to calculate the actual shard, however
  // it is convenient to store it like this for the loop.
  // 每片至多访问一次，跨多条带的数据可在单片上连成一段。
  auto end_shard = start_shard + std::min(chunk_count, k);

  // The last shard is the raw shard index which contains the last chunk.
  // Is it possible to calculate this without th e +%?
  // 最后一个实际覆盖的块按 k 回绕，决定尾条带内各片的终点。
  uint64_t last_shard = (start_shard + chunk_count - 1) % k;

  // 记录下一片首次出现在输入链中的相对字节位置。
  uint64_t buffer_shard_start_offset = 0;

  // 按对象首次触及各片的顺序遍历，循环上界可以越过 k。
  for (auto i = start_shard; i < end_shard; i++) {
    // 最多绕一圈，减一次 k 就能恢复原始块号。
    raw_shard_id_t raw_shard(i >= k ? i - k : i);

    // Adjust the start and end blocks if needed.
    // 两端先以整块起点为基准，再按该片在首尾条带中的位置修正。
    uint64_t start_adj = 0;
    uint64_t end_adj = 0;

    // 排在起始块之前的片要到下一条带才首次出现。
    if (raw_shard < start_shard) {
      // Shards before the start, must start on the next chunk.
      start_adj = chunk_size;
    // 起始片跳过请求之前的块内前缀，其余后续片从块首开始。
    } else if (int(raw_shard) == int(start_shard)) {
      // The start shard itself needs to be moved a partial-chunk forward.
      start_adj = ro_offset % chunk_size;
    }

    // The end is similar to the start, but the end must be rounded up.
    // 排在末块之前的片取满末条带的一块，之后的片止于该条带起点。
    if (raw_shard < last_shard) {
      end_adj = chunk_size;
    // 末片按最后一个有效字节加一求排他终点，整块时保留完整块长。
    } else if (int(raw_shard) == int(last_shard)) {
      end_adj = (ro_offset + ro_size - 1) % chunk_size + 1;
    }

    // 完成编码顺序下的运算后才映射为实际分片号。
    shard_id_t shard = get_shard(raw_shard);

    // 两个修正后的单片边界之差就是该片总字节数。
    uint64_t off = start + start_adj;
    uint64_t len = end + end_adj - start - start_adj;
    // 请求逐片范围时并入旧集合，保留同片此前的请求。
    if (shard_extent_set) {
      (*shard_extent_set)[shard].union_insert(off, len);
    }

    // 跨片并集忽略片号，可用来确定校验片要覆盖的位置。
    if (extent_superset) {
      extent_superset->union_insert(off, len);
    }

    // 只有要求输出实际内容时才拆分输入链。
    if (shard_extent_map) {
      // 内容输出必须配套提供按对象顺序排列的输入缓冲。
      ceph_assert(bl);
      buffer::list shard_bl;

      // 本片用独立游标跨条带取数，不影响下一片的首块起点。
      uint64_t bl_offset = buffer_shard_start_offset;

      // Start with any partial chunks.
      // 首条带内已有该片时，先截取首块剩余部分并限制在输入长度内。
      if (chunk_size != start_adj) {
        shard_bl.substr_of(*bl, bl_offset,
                           min(static_cast<uint64_t>(bl->length()) - bl_offset,
                               chunk_size - start_adj));
        // 下一片紧接当前首块，本片下一次出现则要再跳过其余数据块。
        buffer_shard_start_offset += chunk_size - start_adj;
        bl_offset += chunk_size - start_adj + (k - 1) * chunk_size;
      } else {
        // 回绕后的片直接从循环取首块，仅为下一片预留一个块的跨度。
        buffer_shard_start_offset += chunk_size;
      }
      // 沿输入链按整条带步长抽取同一片，最后一次可能只剩部分块。
      while (bl_offset < bl->length()) {
        buffer::list tmp;
        // 以剩余字节为上限截取，避免越过输入链末尾。
        tmp.substr_of(*bl, bl_offset,
                      min(chunk_size, bl->length() - bl_offset));
        // 拼接后该片相邻条带的数据在单片坐标中连续。
        shard_bl.append(tmp);
        bl_offset += k * chunk_size;
      }
      // 传入整个对象请求的已知边界，避免每片都重新反推逻辑范围。
      shard_extent_map->insert_in_shard(shard, off, shard_bl, ro_offset,
                                          ro_offset + ro_size);
    }
  }
}

// 对末条带只用到首块的情形，限制各片需要读或补零的最远位置。
void ECUtil::stripe_info_t::trim_shard_extent_set_for_ro_offset(
    uint64_t ro_offset,
    shard_extent_set_t &shard_extent_set) const {
  /* If the offset is within the first shard, then the remaining shards are
   * not written and we don't need to generated zeros for either */
  // 用对象排他终点定位原始块号，整条带边界也落在零号块。
  int ro_offset_shard = (ro_offset / chunk_size) % k;
  // 只有终点位于首块时才统一裁短，后续块已有数据时保留原范围。
  if (ro_offset_shard == 0) {
    // 将对象终点投影到首数据片，得到该片实际到达的位置。
    uint64_t shard_offset = ro_offset_to_shard_offset(
      ro_offset, raw_shard_id_t(0));
    // 同一个对齐上界应用到集合中的每一片。
    for (auto &&iter = shard_extent_set.begin(); iter != shard_extent_set.end()
         ;) {
      // 保留最后一个对齐单元，之后的字节既无需读也无需补零。
      iter->second.erase_after(align_next(shard_offset));
      // 删除已无范围的片时直接取后继，其他片正常推进。
      if (iter->second.empty()) iter = shard_extent_set.erase(iter);
      else ++iter;
    }
  }
}

// 构造覆盖整条带的数据和校验读取范围，再限制最后一条带的有效跨度。
void ECUtil::stripe_info_t::ro_size_to_stripe_aligned_read_mask(
    uint64_t ro_size,
    shard_extent_set_t &shard_extent_set) const {
  // 先把对象长度上取整到条带边界，让所有片按同样长度参与。
  ro_range_to_shard_extent_set_with_parity(
    0, ro_offset_to_next_stripe_ro_offset(ro_size), shard_extent_set);
  // 裁剪要用原始对象长度，不能用已经扩大的条带终点。
  trim_shard_extent_set_for_ro_offset(ro_size, shard_extent_set);
}

// 生成按实际对象长度向上对齐的数据片与校验片读取掩码。
void ECUtil::stripe_info_t::ro_size_to_read_mask(
    uint64_t ro_size,
    shard_extent_set_t &shard_extent_set) const {
  // 仅扩到对齐单元边界，校验范围由数据片的单片位置并集确定。
  ro_range_to_shard_extent_set_with_parity(0, align_next(ro_size),
                                           shard_extent_set);
}

// 标记尾条带内无需向存储读取、可直接补零的数据位置。
void ECUtil::stripe_info_t::ro_size_to_zero_mask(
    uint64_t ro_size,
    shard_extent_set_t &shard_extent_set) const {
  // There should never be any zero padding on the parity.
  // 从对齐后的对象末尾开始，补到条带末尾且不生成校验片零段。
  ro_range_to_shard_extent_set(align_next(ro_size),
                               ro_offset_to_next_stripe_ro_offset(ro_size) -
                               align_next(ro_size),
                               shard_extent_set);
  // 若尾部仅占首块，去掉其他片上超过首片有效跨度的零段。
  trim_shard_extent_set_for_ro_offset(ro_size, shard_extent_set);
}

namespace ECUtil {
// 恢复解码后按对象位置删除多余的数据片尾部。
void shard_extent_map_t::erase_after_ro_offset(uint64_t ro_offset) {
  /* Ignore the null case */
  // 截断点不早于缓存终点时没有尾部要删。
  if (ro_offset >= ro_end) {
    return;
  }

  shard_extent_set_t ro_to_erase(sinfo->get_k_plus_m());
  // 将对象尾部投影到数据片，不按相同偏移截断所有片。
  sinfo->ro_range_to_shard_extent_set(ro_offset, ro_end - ro_offset,
                                      ro_to_erase);
  // 每个命中片只需处理该连续尾部对应的单片范围。
  for (auto &&[shard, eset] : ro_to_erase) {
    // 未持有的片无需创建空表。
    if (extent_maps.contains(shard)) {
      auto &emap = extent_maps.at(shard);
      // 第二个实参按长度解释，此处传入区间终点，删除范围可越过现有片尾。
      emap.erase(eset.range_start(), eset.range_end());
      // 删除后无内容的片不能再作为可用输入。
      if (emap.empty()) {
        extent_maps.erase(shard);
      }
    }
  }

  // 删除可能改变首尾边界，重新扫描剩余分片。
  compute_ro_range();
}

// 在对象坐标下裁切已有分片内容，结果沿用当前布局。
shard_extent_map_t shard_extent_map_t::intersect_ro_range(
    uint64_t ro_offset,
    uint64_t ro_length) const {
  // Optimise (common) use case where the overlap is everything
  // 请求覆盖整个对象外边界时直接返回原表副本。
  if (ro_offset <= ro_start &&
    ro_offset + ro_length >= ro_end) {
    return *this;
  }

  // Optimise (common) use cases where the overlap is nothing
  // 半开范围仅在端点相接也没有交集。
  if (ro_offset >= ro_end ||
    ro_offset + ro_length <= ro_start) {
    return shard_extent_map_t(sinfo);
  }

  shard_extent_set_t ro_to_intersect(sinfo->get_k_plus_m());
  // 部分相交时按对象顺序生成每个数据片自己的掩码。
  sinfo->ro_range_to_shard_extent_set(ro_offset, ro_length, ro_to_intersect);

  // 再用单片坐标求实际交集，保留内部空洞。
  return intersect(ro_to_intersect);
}

// 可选掩码缺省时按空范围求交。
shard_extent_map_t shard_extent_map_t::intersect(
    optional<shard_extent_set_t> const &other) const {
  // 返回保留布局的空表，避免解引用缺省值。
  if (!other) {
    return shard_extent_map_t(sinfo);
  }

  // 有掩码时沿用逐片裁切规则。
  return intersect(*other);
}

// 仅复制双方共同覆盖的缓冲区间，并在遍历中建立新边界。
shard_extent_map_t shard_extent_map_t::intersect(
    shard_extent_set_t const &other) const {
  // 新表起点沿用无效值，终点从零开始取最大值。
  shard_extent_map_t out(sinfo);
  out.ro_end = 0;
  out.end_offset = 0;

  // 只遍历掩码提到的分片，其他片不进入结果。
  for (auto &&[shard, this_eset] : other) {
    // 缺少原始内容的片没有交集。
    if (extent_maps.contains(shard)) {
      extent_map tmp;
      extent_set eset;
      // 先取已有范围，再与本片要求的区间相交。
      extent_maps.at(shard).to_interval_set(eset);
      eset.intersection_of(this_eset);

      // 逐段从原链截取交集，保留原单片偏移。
      for (auto [offset, len] : eset) {
        bufferlist bl;
        // 交集确保本次截取在原片覆盖范围内。
        get_buffer(shard, offset, len, bl);
        tmp.insert(offset, len, bl);
      }
      // 无交集的分片不占结果表项。
      if (!tmp.empty()) {
        uint64_t range_start = tmp.get_start_off();
        uint64_t range_end = tmp.get_end_off();

        // 单片首尾由所有保留片共同决定。
        out.start_offset = min(out.start_offset, range_start);
        out.end_offset = max(out.end_offset, range_end);

        // 先反查原始块号，再判断能否贡献对象范围。
        raw_shard_id_t raw_shard = sinfo->get_raw_shard(shard);
        // 只有数据片的首尾可以映射回对象坐标。
        if (raw_shard < sinfo->get_k()) {
          out.ro_start = std::min(out.ro_start,
                                  calc_ro_offset(raw_shard, range_start));
          out.ro_end = std::max(out.ro_end, calc_ro_end(raw_shard, range_end));
        }

        // 将裁好的片表移入结果，避免再次拆分缓冲。
        out.extent_maps.emplace(shard, std::move(tmp));
      }
    }
  }

  // 没有数据片贡献对象起点时恢复无效终点标记。
  if (out.ro_start == invalid_offset) {
    out.ro_end = out.end_offset = invalid_offset;
  }

  return out;
}

// 合入另一张分片表，直接使用双方缓存的外边界。
void shard_extent_map_t::insert(shard_extent_map_t const &other) {
  // 根据片号分别处理整片新增和已有片上的区间插入。
  for (auto &&[shard, emap] : other.extent_maps) {
    // 新片可直接放入完整区间表。
    if (!extent_maps.contains(shard)) {
      extent_maps.emplace(shard, emap);
    } else {
      // 已有片按区间插入规则合并内容。
      extent_maps[shard].insert(emap);
    }
  }

  // 首次写入或更早的对象数据需要更新逻辑起点。
  if (ro_start == invalid_offset || other.ro_start < ro_start) {
    ro_start = other.ro_start;
  }
  // 对象终点取两者较远处，尚未初始化时直接接收。
  if (ro_end == invalid_offset || other.ro_end > ro_end) {
    ro_end = other.ro_end;
  }
  // 单片最小起点独立于对象起点维护。
  if (start_offset == invalid_offset || other.start_offset < start_offset) {
    start_offset = other.start_offset;
  }
  // 同时扩展各片共用的单片排他终点。
  if (end_offset == invalid_offset || other.end_offset > end_offset) {
    end_offset = other.end_offset;
  }
}

// 统计实际持有的分片字节总量，包含校验数据。
uint64_t shard_extent_map_t::size() {
  uint64_t size = 0;
  // 在每片内累加各段长度，跳过段间空洞。
  for (auto &i : extent_maps) {
    for (auto &j : i.second) {
      size += j.get_len();
    }
  }

  return size;
}

// 清空内容和范围，让下次插入重新建立边界。
void shard_extent_map_t::clear() {
  // 同时废弃对象和单片两套缓存。
  ro_start = ro_end = start_offset = end_offset = invalid_offset;
  extent_maps.clear();
}

// 逐段重建来源缓冲并插入当前表，不清空原表也不刷新边界。
void shard_extent_map_t::deep_copy(shard_extent_map_t const &other) {
  // 保留来源的分片号以及每段在片内的位置。
  for (auto &&[shard, emap] : other.extent_maps) {
    for (auto iter : emap) {
      uint64_t off = iter.get_off();
      uint64_t len = iter.get_len();
      bufferlist bl = iter.get_val();
      // 重建缓冲链后直接写入底层区间表。
      bl.rebuild();
      extent_maps[shard].insert(off, len, bl);
    }
  }
}

/* Insert a buffer for a particular shard.
 * NOTE: DO NOT CALL sinfo->get_min_want_shards()
 */
// 插入单片缓冲，并从原始数据块号推算对象范围。
void shard_extent_map_t::insert_in_shard(shard_id_t shard, uint64_t off,
                                         const buffer::list &bl) {
  // 空链不创建分片条目，也不改变边界。
  if (bl.length() == 0) {
    return;
  }

  // 先保存内容，校验片同样需要进入缓冲表。
  extent_maps[shard].insert(off, bl.length(), bl);
  // 反查布局后才可用 k 区分数据片和校验片。
  raw_shard_id_t raw_shard = sinfo->get_raw_shard(shard);

  // 校验片不对应对象字节，此重载在保存后跳过两套边界更新。
  if (raw_shard >= sinfo->get_k()) {
    return;
  }

  // 用首字节和末字节分别换算，处理跨块时对象坐标的跳跃。
  uint64_t new_start = calc_ro_offset(sinfo->get_raw_shard(shard), off);
  uint64_t new_end =
      calc_ro_end(sinfo->get_raw_shard(shard), off + bl.length());
  // 首次得到对象范围时同时初始化单片起止位置。
  if (empty()) {
    ro_start = new_start;
    ro_end = new_end;
    start_offset = off;
    end_offset = off + bl.length();
  } else {
    // 后续插入仅向外扩展缓存，内部有空洞也不缩短范围。
    ro_start = min(ro_start, new_start);
    ro_end = max(ro_end, new_end);
    start_offset = min(start_offset, off);
    end_offset = max(end_offset, off + bl.length());
  }
}

/* Insert a buffer for a particular shard.
 * If the client knows the new start and end, use this interface to improve
 * performance.
 */
// 已知对象范围时直接使用调用者给出的逻辑边界。
void shard_extent_map_t::insert_in_shard(shard_id_t shard, uint64_t off,
                                         const buffer::list &bl,
                                         uint64_t new_start, uint64_t new_end) {
  // 零长度输入不能建立有效范围。
  if (bl.length() == 0) {
    return;
  }

  // 内容仍按实际片号和单片偏移存放。
  extent_maps[shard].insert(off, bl.length(), bl);
  // 首片建立对象范围，单片跨度由当前链长确定。
  if (empty()) {
    ro_start = new_start;
    ro_end = new_end;
    start_offset = off;
    end_offset = off + bl.length();
  } else {
    // 合并对象外边界和单片外边界，两者的单位相同但坐标不同。
    ro_start = min(ro_start, new_start);
    ro_end = max(ro_end, new_end);
    start_offset = min(start_offset, off);
    end_offset = max(end_offset, off + bl.length());
  }
}

/* Insert a region of zeros in rados object address space..
 */
// 把一段逻辑零数据按正常对象布局拆到各数据片。
void shard_extent_map_t::insert_ro_zero_buffer(uint64_t ro_offset,
                                               uint64_t ro_length) {
  buffer::list zero_buffer;
  // 按目标字节数创建零链。
  zero_buffer.append_zero(ro_length);
  // 复用对象范围拆分规则，处理跨块和跨条带的零段。
  sinfo->ro_range_to_shard_extent_map(ro_offset, ro_length, zero_buffer, *this);
}

/* Append zeros to the extent maps, such that all bytes from the current end
 * of the rados object range to the specified offset are zero.  Note that the
 * byte at ro_offset does NOT get populated, so that this works as an
 * addition to length.
 */
// 仅从已有对象终点向后补零，目标位置本身不写入。
void shard_extent_map_t::append_zeros_to_ro_offset(uint64_t ro_offset) {
  // 尚无有效对象范围时从零开始。
  uint64_t _ro_end = ro_end == invalid_offset ? 0 : ro_end;
  // 目标落在现有范围内时不截断，也不填内部空洞。
  if (ro_offset <= _ro_end) {
    return;
  }
  uint64_t append_offset = _ro_end;
  uint64_t append_length = ro_offset - _ro_end;
  // 只分发旧终点到新终点之间的差量。
  insert_ro_zero_buffer(append_offset, append_length);
}

/* This method rearranges buffers from a rados object extent map into a shard
 * extent map.  Note that it is a simple transformation, it does NOT perform
 * any encoding of parity shards.
 */
// 把对象区间表逐段分发到数据片，保留稀疏布局。
void shard_extent_map_t::insert_ro_extent_map(const extent_map &host_extent_map) {
  // 各段按自己的对象偏移拆分，段间空洞不会被写零。
  for (auto &&range = host_extent_map.begin();
       range != host_extent_map.end();
       ++range) {
    buffer::list bl = range.get_val();
    // 将该段内容与起点、长度一起送入条带布局换算。
    sinfo->ro_range_to_shard_extent_map(
      range.get_off(),
      range.get_len(),
      bl,
      *this);
  }
}

// 汇总所有片触及的单片位置，供分配校验输出等操作使用。
extent_set shard_extent_map_t::get_extent_superset() const {
  extent_set eset;

  // 各片向同一个集合添加范围，重叠位置只需覆盖一次。
  for (auto &&[shard, emap] : extent_maps) {
    emap.to_interval_set(eset);
  }

  return eset;
}

// 为常规编码补齐校验输出缓冲，尚不计算校验内容。
void shard_extent_map_t::insert_parity_buffers() {
  // 先固定待编码范围，避免遍历时把新分配的缓冲算入计划。
  extent_set encode_set = get_extent_superset();

  /* Invent buffers for the parity coding, if they were not provided.
   * e.g. appends will not provide parity buffers.
   * We should EITHER have no buffers, or have the right buffers.
   */
  // 枚举原始校验块，再映射到实际输出片。
  for (raw_shard_id_t raw_shard(sinfo->get_k()); raw_shard < sinfo->
       get_k_plus_m(); ++raw_shard) {
    shard_id_t shard = sinfo->get_shard(raw_shard);

    // 每个校验片都要覆盖同一组单片位置。
    for (auto &&[offset, length] : encode_set) {
      /* No need to recreate buffers we already have */
      // 已有该片时检查是否完整覆盖当前区间。
      if (extent_maps.contains(shard)) {
        extent_map emap = extent_maps.at(shard);
        // 覆盖完整即可复用，否则为整个区间重新分配。
        if (emap.contains(offset, length))
          continue;
      }
      bufferlist bl;
      // 分配地址对齐的可写空间，内容由后续编码产生。
      bl.push_back(buffer::create_aligned(length, EC_ALIGN_SIZE));
      extent_maps[shard].insert(offset, length, bl);
    }
  }
}

// 将当前表借给切片迭代器，按目标集合划分输入输出。
slice_iterator shard_extent_map_t::begin_slice_iterator(
    const shard_id_set &out,
    DoutPrefixProvider *dpp,
    const shard_id_set *dedup_zeros) {
  return slice_iterator(extent_maps, out, dpp, dedup_zeros);
}

/* Encode parity chunks, using the encode_chunks interface into the
 * erasure coding. This generates all parity using full stripe writes.
 */
// 按切片重算校验，遇到未对齐视图时重整缓冲再从头编码。
int shard_extent_map_t::encode(const ErasureCodeInterfaceRef &ec_impl,
    DoutPrefixProvider *dpp,
    shard_id_set *dedup_zeros) {
  // 把布局中的全部校验片指定为输出。
  shard_id_set out_set = sinfo->get_parity_shards();
  bool rebuild_req = false;

  // 每轮只处理同一单片位置、同一长度的连续内存。
  for (auto iter = begin_slice_iterator(out_set, dpp, dedup_zeros); !iter.is_end(); ++iter) {
    // 任一视图首尾未对齐就停止本轮遍历，退出后再改区间表。
    if (!iter.is_page_aligned()) {
      rebuild_req = true;
      break;
    }

    // 输入和输出视图引用当前切片对应的实际存储。
    shard_id_map<bufferptr> &in = iter.get_in_bufferptrs();
    shard_id_map<bufferptr> &out = iter.get_out_bufferptrs();

    // 插件原地填入校验片，非零结果直接返回，不回滚此前的切片。
    if (int ret = ec_impl->encode_chunks(in, out)) {
      return ret;
    }
  }

  // 仅对齐问题触发重做，插件错误不走这里。
  if (rebuild_req) {
    // 补齐范围并重建内存后重新创建游标，从首个切片开始。
    pad_and_rebuild_to_ec_align();
    return encode(ec_impl, dpp, dedup_zeros);
  }

  // 所有切片都已处理或没有输出工作时返回成功。
  return 0;
}

/* Encode parity chunks, using the parity delta write interfaces on plugins
 * that support them.
 */
// 逐个变更的数据片计算新旧差量，累加到已有的校验内容上。
int shard_extent_map_t::encode_parity_delta(
    const ErasureCodeInterfaceRef &ec_impl,
    shard_extent_map_t &old_sem,
    DoutPrefixProvider *dpp) {
  // 以实际校验片号识别临时表中可被修改的目标。
  shard_id_set out_set = sinfo->get_parity_shards();

  // 新旧两张表都可能被补齐和重整，切片前统一对齐。
  pad_and_rebuild_to_ec_align();
  old_sem.pad_and_rebuild_to_ec_align();

  // 每轮只处理一个数据片对校验的贡献。
  for (auto data_shard : sinfo->get_data_shards()) {
    shard_extent_map_t s(sinfo);
    // 新表没有该片时跳过，不为它计算差量。
    if (!contains_shard(data_shard)) {
      continue;
    }
    // 临时输入槽零和一分别承载同一数据片的旧值和新值。
    s.extent_maps[shard_id_t(0)] = old_sem.extent_maps[data_shard];
    s.extent_maps[shard_id_t(1)] = extent_maps[data_shard];
    // 将已有校验缓冲带入本轮，底层内容由各轮共同更新。
    for (shard_id_t parity_shard : sinfo->get_parity_shards()) {
      // 没有提供校验内容的片不会在此处分配。
      if (extent_maps.contains(parity_shard)) {
        s.extent_maps[parity_shard] = extent_maps[parity_shard];
      }
    }

    // 临时表直接填充了底层区间，重新建立边界。
    s.compute_ro_range();

    // 同时切分新旧值和校验缓冲，按相同偏移更新。
    for (auto iter = s.begin_slice_iterator(out_set, dpp); !iter.is_end(); ++iter) {
      // 前面的重整应已确保切片两端对齐。
      ceph_assert(iter.is_page_aligned());
      shard_id_map<bufferptr> &data_shards = iter.get_in_bufferptrs();
      shard_id_map<bufferptr> &parity_shards = iter.get_out_bufferptrs();

      // 差量缓冲必须覆盖非空且由完整对齐单元组成的切片。
      unsigned int size = iter.get_length();
      ceph_assert(size % EC_ALIGN_SIZE == 0);
      ceph_assert(size > 0);
      // 单独分配差量空间，保留旧值和新值作为输入。
      bufferptr delta = buffer::create_aligned(size, EC_ALIGN_SIZE);

      // 仅在这个位置同时有新旧数据时才能算出变化量。
      if (data_shards[shard_id_t(0)].length() != 0 && data_shards[shard_id_t(1)]
        .length() != 0) {
        // 先由插件根据两份数据生成差量。
        ec_impl->encode_delta(data_shards[shard_id_t(0)],
                              data_shards[shard_id_t(1)], &delta);
        // 应用差量前把临时槽号换回实际数据片号，供插件选择编码系数。
        shard_id_map<bufferptr> in(sinfo->get_k_plus_m());
        in.emplace(data_shard, delta);
        // 就地累加本片贡献，后续数据片沿用更新后的校验值。
        ec_impl->apply_delta(in, parity_shards);
      }
    }
  }

  // 汇总对齐后实际覆盖的范围，本路径没有单独检查插件返回码。
  compute_ro_range();
  return 0;
}

// 按每片各自的掩码为指定目标分配输出空间。
void shard_extent_map_t::pad_on_shards(const shard_extent_set_t &pad_to,
                                       const shard_id_set &shards) {
  // 只遍历本轮需要产生结果的片。
  for (auto &shard : shards) {
    // 未列入掩码的目标不在这里补缓冲。
    if (!pad_to.contains(shard)) {
      continue;
    }
    // 使用当前片自己的范围，避免把别片的需求一起扩大。
    pad_on_shard(pad_to.at(shard), shard);
  }
}

// 为单个目标片分配对齐的待填缓冲区。
void shard_extent_map_t::pad_on_shard(const extent_set &pad_to,
                                       const shard_id_t shard) {

  // 空范围无需创建分片。
  if (pad_to.size() == 0) {
    return;
  }

  // 各段独立向外扩至对齐边界。
  for (auto &[off, length] : pad_to) {
    bufferlist bl;
    // 起点下取整、排他终点上取整，完整覆盖目标字节。
    uint64_t start = align_prev(off);
    uint64_t end = align_next(off + length);

    // 只分配可写空间，不能将其作为已知零数据读取。
    bl.push_back(buffer::create_aligned(end - start, EC_ALIGN_SIZE));
    // 将输出放在对齐后的单片位置供切片器取用。
    insert_in_shard(shard, start, bl);
  }
}

// 给多个目标片分配相同范围的输出缓冲。
void shard_extent_map_t::pad_on_shards(const extent_set &pad_to,
                                       const shard_id_set &shards) {

  // 公共范围为空时整批跳过。
  if (pad_to.size() == 0) {
    return;
  }
  // 逐片复用相同的对齐和分配规则。
  for (auto &shard : shards) {
    pad_on_shard(pad_to, shard);
  }
}

/* Trim to the specified extent set. Note that this will panic if the shard
 * extent set does not contain the extents described in trim_to.
 */
// 在已经具备全部请求数据的前提下，就地裁掉多读或临时生成的内容。
void shard_extent_map_t::trim(const shard_extent_set_t &trim_to) {

  // Erase any shards missing from trim_to
  // 先遍历现有片，去掉仅为重建提供输入的整片。
  for ( auto iter = extent_maps.begin(); iter != extent_maps.end();) {
    auto && [shard, emap] = *iter;
    // 不在目标中的片直接删除并接续后继。
    if (!trim_to.contains(shard)) {
      iter = extent_maps.erase(iter);
    } else {
      ++iter;
    }
  }
  // 再核对每个目标的区间，防止把缺失数据当成裁切成功。
  for (auto &&[shard, want_eset] : trim_to) {
    extent_set tmp;
    // 目标片必须存在，缺片会触发断言。
    ceph_assert(extent_maps.contains(shard));
    extent_map &emap = extent_maps.at(shard);
    // 将缓冲表转为范围集合，验证包含全部要求的字节。
    emap.to_interval_set(tmp);
    ceph_assert(tmp.contains(want_eset));

    // Now trim to what was requested.
    // 已知包含关系后，总长度不同才说明存在多余部分。
    if (tmp.size() != want_eset.size()) {
      // 从现有范围中减去目标，差集正是要删除的字节。
      tmp.subtract(trim_to.at(shard));
      // 逐段按单片偏移和长度删除，不改动保留部分。
      for (auto [off, len] : tmp) {
        emap.erase(off, len);
      }
    }
  }

  // 裁剪结束后统一刷新两套边界。
  compute_ro_range();
}

// 根据缺片角色先恢复数据，再按需生成校验，最后保留请求范围。
int shard_extent_map_t::decode(const ErasureCodeInterfaceRef &ec_impl,
                               const shard_extent_set_t &want,
                               uint64_t object_size,
                               DoutPrefixProvider *dpp,
                               bool dedup_zeros) {
  // 分别收集请求和实有的分片号，此阶段只比较键。
  shard_id_set want_set;
  shard_id_set have_set;
  want.populate_shard_id_set(want_set);
  extent_maps.populate_bitset_set(have_set);

  // 从目标中扣除已经存在的片，得到本轮要生成的片。
  shard_id_set need_set = shard_id_set::difference(want_set, have_set);

  /* Optimise the no-op */
  // 目标片号都已出现就直接成功，不再检查逐字节覆盖或裁剪。
  if (need_set.empty()) {
    return 0;
  }

  // 缺失数据片交给解码器，缺失校验片由编码器重新生成。
  shard_id_set decode_set = shard_id_set::intersection(need_set, sinfo->get_data_shards());
  shard_id_set encode_set = shard_id_set::intersection(need_set, sinfo->get_parity_shards());

  // 只有需要校验输出时才额外寻找重算校验所依赖的数据片。
  if (!encode_set.empty()) {
    shard_extent_set_t read_mask(sinfo->get_k_plus_m());
    // 用对象长度计算实际可读的片，排除末条带中根本没有数据的片。
    sinfo->ro_size_to_read_mask(object_size, read_mask);

    /* The function has been asked to "decode" parity. To achieve this, we
     * need all the data shards to be present... So first see if there are
     * any missing...
     */
    // 找出尚未返回的数据片，再限制到读掩码包含的片号。
    shard_id_set decode_for_parity_shards = shard_id_set::difference(sinfo->get_data_shards(), have_set);
    decode_for_parity_shards = shard_id_set::intersection(decode_for_parity_shards, read_mask.get_shard_id_set());

    // 数据源不齐时，即使调用者只要校验片也得先补数据。
    if (!decode_for_parity_shards.empty()) {
      /* So there are missing data shards which need decoding before we encode,
       * We need to add these to the decode set and insert buffers for the
       * decode to happen.
       */
      // 将这些中间结果加入解码目标和总缺片集合。
      decode_set.insert(decode_for_parity_shards);
      need_set.insert(decode_for_parity_shards);
      extent_set decode_for_parity;

      // 汇总所有待恢复校验片所需的单片范围。
      for (auto shard : encode_set) {
        decode_for_parity.insert(want.at(shard));
      }

      // 逐个为额外缺失的数据片准备解码空间。
      for (auto shard : decode_for_parity_shards) {
        extent_set parity_pad;
        // 此处算出了与可读范围的交集，但下一行实际分配使用完整校验需求。
        parity_pad.intersection_of(decode_for_parity, read_mask.at(shard));
        // 按校验所需并集分配，额外区间留待成功后裁掉。
        pad_on_shard(decode_for_parity, shard);
      }
    }
  }

  int r = 0;
  // 有缺失数据片时先完成解码，才能让校验编码读取其内容。
  if (!decode_set.empty()) {
    // 再为原请求明确列出的数据片按各自范围分配输出。
    pad_on_shards(want, decode_set);
    // 插件接收原始请求集合，切片输出还包括为校验临时补的数据片。
    r = _decode(ec_impl, want_set, decode_set, dpp);
  }
  // 数据解码成功且确有校验需求才进入编码。
  if (!r && !encode_set.empty()) {
    // 以当前覆盖并集为全部校验片分配输出，供重新编码。
    pad_on_shards(get_extent_superset(), sinfo->get_parity_shards());
    // 需要复用零页时传入非空集合指针开启切片收尾。
    r = encode(ec_impl, dpp, dedup_zeros?&need_set:nullptr);
  }

  // If we failed to decode, then bail out, or the trimming below might fail.
  // 任一阶段失败都直接返回，未填满的表不满足裁剪断言。
  if (r) {
    return r;
  }

  /* Some of the above can invent buffers. There are some edge cases whereby
   * they can invent buffers outside the want extent_set which are actually
   * invalid.  So here, we trim off those buffers.
   */
  // 只保留最初请求的区间，去掉临时数据片和对齐扩展。
  trim(want);

  return 0;
}

// 将缺失片的输出缓冲交给插件逐切片重建。
int shard_extent_map_t::_decode(const ErasureCodeInterfaceRef &ec_impl,
                                const shard_id_set &want_set,
                                const shard_id_set &need_set,
                                DoutPrefixProvider *dpp) {
  bool rebuild_req = false;

  // 用实际待填的片号选出输出，其余在场片作为解码输入。
  for (auto iter = begin_slice_iterator(need_set, dpp); !iter.is_end(); ++iter) {
    // 对齐不满足时先结束遍历，避免修改仍由游标引用的区间表。
    if (!iter.is_page_aligned()) {
      rebuild_req = true;
      break;
    }

    // 本轮输入和输出覆盖相同的单片位置。
    shard_id_map<bufferptr> &in = iter.get_in_bufferptrs();
    shard_id_map<bufferptr> &out = iter.get_out_bufferptrs();

    // 无目标视图时无需调用解码插件。
    if (out.empty()) {
      continue;
    }

    // 保留原请求集合供插件判断需求，失败立即把错误交回上层。
    if (int ret = ec_impl->decode_chunks(want_set, in, out)) {
      return ret;
    }
  }

  // 对齐失败才重整全部缓冲，之前处理过的切片也会重新遍历。
  if (rebuild_req) {
    pad_and_rebuild_to_ec_align();
    // 以原目标集合重新解码，不向其他分片发起网络读取。
    return _decode(ec_impl, want_set, need_set, dpp);
  }

  // 数据重建完成后按现有区间重新计算边界。
  compute_ro_range();

  return 0;
}

// 先合并同页内分散的数据，再对齐每段的字节范围与内存地址。
void shard_extent_map_t::pad_and_rebuild_to_ec_align() {
  // 记录是否有区间外边界变化，单纯内存重排无需刷新范围。
  bool resized = false;
  // 各片独立处理，不能用另一片的内容填补本片空洞。
  for (auto &&[shard, emap] : extent_maps) {
    // Inserting while iterating is not supported in extent maps, make the
    // iterated-over emap const to help defend against mistakes.
    // 遍历时只读原表，新增区间延后统一插入。
    const extent_map &cemap = emap;

    /* Each extent is padded with zeros to whole pages below, so two extents
     * that share a page would each be padded over the other. Fill the gap
     * between them with zeros first, so that they merge into one extent.
     */
    // 暂存相邻区间向外对齐后会重叠的页内空洞。
    extent_set gaps;
    std::optional<uint64_t> prev_end;
    // 按偏移顺序扫描，用前一段排他终点判断是否共享一页。
    for (auto i = cemap.begin(); i != cemap.end(); ++i) {
      // 同页两段若各自补零会覆盖对方，先只记录中间缺失的字节。
      if (prev_end && align_prev(i.get_off()) < align_next(*prev_end)) {
        gaps.insert(*prev_end, i.get_off() - *prev_end);
      }
      // 保留本段原始终点供下一段比较。
      prev_end = i.get_off() + i.get_len();
    }
    // 第一遍遍历结束后再写零，使同页相邻段合并。
    for (auto &&[off, len] : gaps) {
      bufferlist bl;
      bl.append_zero(len);
      // 仅覆盖空洞，已有字节保持原样。
      emap.insert(off, len, bl);
    }

    // 单独暂存需要替换的范围，避免在第二遍扫描中使游标失效。
    extent_map aligned;
    // 以合并后的区间为单位检查首尾和内存布局。
    for (auto i = cemap.begin(); i != cemap.end(); ++i) {
      bool resized_i = false;
      bufferlist bl = i.get_val();
      uint64_t start = i.get_off();
      uint64_t end = start + i.get_len();

      // 起点未对齐时向链首补零，同时回退单片起点。
      if ((start & ~EC_ALIGN_MASK) != 0) {
        bl.prepend_zero(start - (start & EC_ALIGN_MASK));
        start = start & EC_ALIGN_MASK;
        resized_i = true;
      }
      // 排他终点未对齐时追加零字节至下一边界。
      if ((end & ~EC_ALIGN_MASK) != 0) {
        bl.append_zero((end & EC_ALIGN_MASK) + EC_ALIGN_SIZE - end);
        end = (end & EC_ALIGN_MASK) + EC_ALIGN_SIZE;
        resized_i = true;
      }

      // Perhaps we can get away without page aligning here and only SIMD
      // align. However, typical workloads are actually page aligned already,
      // so this should not cause problems on any sensible workload.
      // 即使范围已对齐，底层缓冲地址和分段也可能需要重整。
      if (bl.rebuild_aligned_size_and_memory(bl.length(), EC_ALIGN_SIZE) ||
        resized_i) {
        // We are not permitted to modify the emap while iterating.
        // 内存或范围发生变化才把替换链记入临时表。
        aligned.insert(start, end - start, bl);
      }
      // 任一段扩展都需要在最后刷新边界。
      if (resized_i) resized = true;
    }
    // 完成本片扫描后将全部替换内容写回。
    emap.insert(aligned);
  }

  // 只有逻辑范围发生扩展才重算对象和单片边界。
  if (resized) {
    compute_ro_range();
  }
}

// 用同一个单片字节窗口截取各片内容，保留原片号和偏移。
shard_extent_map_t shard_extent_map_t::slice_map(
    uint64_t offset, uint64_t length) const {
  // Range entirely contains offset - this will be common for small IO.
  // 窗口完全包含缓存范围时直接返回整表副本。
  if (offset <= start_offset && offset + length >= end_offset) return *this;

  shard_extent_map_t slice(sinfo);

  // Null cases just generate an empty map.
  // 窗口从已有范围末尾或更后面开始，交集为空。
  if (offset >= end_offset) {
    return slice;
  }
  // 窗口在已有起点之前结束时同样没有交集。
  if (offset + length <= start_offset) {
    return slice;
  }

  // 先将终点设为零，遍历中取实际命中范围的最大值。
  slice.end_offset = slice.ro_end = 0;

  // 逐片使用同一偏移和长度求交，不做对象范围拆分。
  for (auto &&[shard, emap] : extent_maps) {
    extent_map iemap = emap.intersect(offset, length);

    // 只将有交集的片加入结果。
    if (!iemap.empty()) {
      raw_shard_id_t raw_shard = sinfo->get_raw_shard(shard);
      // 所有片的交集都参与单片边界计算。
      slice.start_offset = min(slice.start_offset, iemap.get_start_off());
      slice.end_offset = max(slice.end_offset, iemap.get_end_off());
      // 数据片还需按原始块号反算对象中的首尾位置。
      if (raw_shard < sinfo->get_k()) {
        slice.ro_start = min(slice.ro_start,
                             calc_ro_offset(raw_shard, iemap.get_start_off()));
        slice.ro_end = max(slice.ro_end,
                           calc_ro_end(raw_shard, iemap.get_end_off()));
      }
      // 保存裁好的区间表，仍使用映射后的片号。
      slice.extent_maps.emplace(shard, iemap);
    }
  }

  // 所有片都未命中时恢复空表的终点哨兵。
  if (slice.end_offset == 0) {
    slice.end_offset = slice.ro_end = invalid_offset;
  }

  return slice;
}

// 从一个已登记分片提取完整覆盖的范围，接到调用者已有的链尾。
void shard_extent_map_t::get_buffer(shard_id_t shard, uint64_t offset,
                                    uint64_t length,
                                    buffer::list &append_to) const {
  // 片号必须存在，再查可能覆盖请求的区间。
  const extent_map &emap = extent_maps.at(shard);
  auto &&range = emap.get_lower_range(offset, length);

  // 找不到完整范围时不追加部分数据，也不自动补零。
  if (range == emap.end() || !emap.contains(offset, length)) {
    return;
  }

  // 已知完整覆盖且长度相等，可直接复用整段链。
  if (range.get_len() == length) {
    buffer::list bl = range.get_val();
    // This should be asserted on extent map insertion.
    // 区间记录长度必须与实际缓冲长度一致。
    ceph_assert(bl.length() == length);
    append_to.append(bl);
  } else {
    buffer::list bl;
    // 部分命中时将单片偏移换为链内相对位置再截取。
    bl.substr_of(range.get_val(), offset - range.get_off(), length);
    append_to.append(bl);
  }
}

// 仅追加指定片最早一段的内容，不跨过空洞继续读取。
void shard_extent_map_t::get_shard_first_buffer(shard_id_t shard,
                                                buffer::list &append_to) const {
  // 表中没有该片时保持输出不变。
  if (!extent_maps.contains(shard)) {
    return;
  }
  const extent_map &emap = extent_maps.at(shard);
  auto range = emap.begin();
  // 片表没有区间时也不追加内容。
  if (range == emap.end()) {
    return;
  }

  // 直接沿用首段完整缓冲链。
  append_to.append(range.get_val());
}

// 查询与首段缓冲对应的单片字节位置。
uint64_t shard_extent_map_t::get_shard_first_offset(shard_id_t shard) const {
  // 缺片返回无效位置，以区别于合法的偏移零。
  if (!extent_maps.contains(shard)) {
    return invalid_offset;
  }
  const extent_map &emap = extent_maps.at(shard);
  auto range = emap.begin();
  // 已登记但无首段也没有可返回的起点。
  if (range == emap.end()) {
    return invalid_offset;
  }

  return range.get_off();
}

// 按给定的逐片范围填补零字节，保留已有数据。
void shard_extent_map_t::zero_pad(shard_extent_set_t const &pad_to) {
  // 每片使用自己的掩码，避免跨片扩大填充范围。
  for (auto &&[shard, eset] : pad_to) {
    // 按连续段分别求缺口，段间空洞保持不变。
    for (auto &&[off, len] : eset) {
      zero_pad(shard, off, len);
    }
  }
}

// 只对目标范围与当前覆盖范围的差集写零。
void shard_extent_map_t::zero_pad(shard_id_t shard, uint64_t offset,
                                  uint64_t length) {
  // 允许首次补零时为缺片建立区间表。
  const extent_map &emap = extent_maps[shard];
  // 已完整覆盖就保留原内容，不创建零缓冲。
  if (emap.contains(offset, length)) {
    return;
  }

  // 先把整个请求列为待补范围。
  extent_set required;
  required.union_insert(offset, length);
  extent_set not_required;
  // 汇总该片已有区间并从请求中扣除。
  emap.to_interval_set(not_required);
  required.subtract(not_required);

  // 每个剩余缺口独立生成等长零链。
  for (auto [z_off, z_len] : required) {
    bufferlist zeros;
    zeros.append_zero(z_len);
    // 通过单片插入接口同步维护数据片边界。
    insert_in_shard(shard, z_off, zeros);
  }
}

// 按写计划从另一张分片表补入缺少的旧内容。
void shard_extent_map_t::pad_with_other(shard_extent_set_t const &pad_to,
                                        shard_extent_map_t const &other) {
  // 仅遍历计划列出的片及其目标区间。
  for (auto &&[shard, eset] : pad_to) {
    for (auto &&[off, len] : eset) {
      // 逐段查找尚未由本次写入覆盖的字节。
      pad_with_other(shard, off, len, other);
    }
  }
}

// 以另一张表中相同分片、相同位置的内容填补缺口。
void shard_extent_map_t::pad_with_other(shard_id_t shard, uint64_t offset,
                                        uint64_t length,
                                        shard_extent_map_t const &other) {
  const extent_map &emap = extent_maps[shard];
  // 当前数据已覆盖时优先保留，无需读取来源。
  if (emap.contains(offset, length)) return;

  // 以请求范围为起点，扣除本片已具备的内容。
  extent_set required;
  required.union_insert(offset, length);
  extent_set not_required;
  // 将现有数据转为位置集合，只留下待补范围。
  emap.to_interval_set(not_required);
  required.subtract(not_required);

  // 逐个缺口取旧值，要求来源片能提供对应范围。
  for (auto [z_off, z_len] : required) {
    bufferlist bl;
    // 按原单片偏移取数，来源覆盖不足时不会自动改成零。
    other.get_buffer(shard, z_off, z_len, bl);
    // 重建取出的链后再插入，供后续在目标表上改写。
    bl.rebuild();
    insert_in_shard(shard, z_off, bl);
  }
}

// 从当前缓冲表导出逐片字节范围，不携带实际内容。
ECUtil::shard_extent_set_t shard_extent_map_t::get_extent_set() {
  shard_extent_set_t shard_eset(sinfo->get_k_plus_m());
  // 将每片所有区间写入同一片号对应的集合。
  for (auto &&[shard, emap] : extent_maps) {
    emap.to_interval_set(shard_eset[shard]);
  }

  return shard_eset;
}

// 删除整片，例如读回报错后撤销该片已有数据。
void shard_extent_map_t::erase_shard(shard_id_t shard) {
  // 只有实际移除了条目才需重新计算剩余范围。
  if (extent_maps.erase(shard)) {
    compute_ro_range();
  }
}

// 将解码后的数据片按对象顺序拼回请求，去掉首尾多读部分。
bufferlist shard_extent_map_t::get_ro_buffer(
    uint64_t ro_offset,
    uint64_t ro_length) const {
  bufferlist bl;
  // 块大小决定单次取数跨度，条带宽度决定同片下一块的位置。
  uint64_t chunk_size = sinfo->get_chunk_size();
  uint64_t stripe_size = sinfo->get_stripe_width();
  int data_chunk_count = sinfo->get_k();

  pair read_pair(ro_offset, ro_length);
  // 先找出要遍历的完整块范围，实际取数仍受原请求限制。
  auto chunk_aligned_read = sinfo->ro_range_to_chunk_ro_range(read_pair);

  // 由对象起点定位第一个原始数据块。
  raw_shard_id_t raw_shard((ro_offset / chunk_size) % data_chunk_count);

  // 逐个对象块前进，原始片号同步递增。
  for (uint64_t chunk_offset = chunk_aligned_read.first;
       chunk_offset < chunk_aligned_read.first + chunk_aligned_read.second;
       chunk_offset += chunk_size, ++raw_shard) {
    // 经过最后一个数据块就回到首数据片，跳过全部校验片。
    if ((int(raw_shard) == data_chunk_count)) {
      raw_shard = 0;
    }

    // 首块可能只需后缀，从请求起点和块首中取较晚者。
    uint64_t sub_chunk_offset = std::max(chunk_offset, ro_offset);
    // 用条带号确定单片块起点，再加本次要取的块内偏移。
    uint64_t sub_chunk_shard_offset = (chunk_offset / stripe_size) * chunk_size
        + sub_chunk_offset - chunk_offset;
    // 以原请求终点和块尾中较早者为界，避免返回额外字节。
    uint64_t sub_chunk_len = std::min(ro_offset + ro_length,
                                      chunk_offset + chunk_size) -
        sub_chunk_offset;

    // 按布局查实际片号，依次把各块所需部分追加到同一链。
    get_buffer(sinfo->get_shard(raw_shard), sub_chunk_shard_offset,
               sub_chunk_len, bl);
  }
  return bl;
}

// 以缓存的对象外边界作为完整拼接请求。
bufferlist shard_extent_map_t::get_ro_buffer() const {
  return get_ro_buffer(ro_start, ro_end - ro_start);
}

bool get_int_from_bufferlist(bufferlist bl, int offset, uint32_t *value) {
  *value = 0;

  if (bl.length() < offset + sizeof(uint32_t)) {
    return false;
  }

  auto bl_iter = bl.begin();
  bl_iter += offset;
  unsigned b = 0;
  for (; b < sizeof(uint32_t); ++b, ++bl_iter) {
    ceph_assert(bl_iter != bl.end());
    *value |= (((unsigned int)bl_iter.get_current_ptr().c_str()[0]) << b);
  }
  return true;
}

std::string shard_extent_map_t::debug_string(uint64_t interval, uint64_t offset) const {
  std::stringstream str;
  str << "shard_extent_map_t: " << *this << " bufs: [";

  bool s_comma = false;
  for (auto &&[shard, emap] : get_extent_maps()) {
    if (s_comma) {
      str << ", ";
    }
    s_comma = true;
    str << shard << ": [";

    bool comma = false;
    for (auto &&extent : emap) {
      bufferlist bl = extent.get_val();
      uint32_t seed;
      int i = 0;
      while (get_int_from_bufferlist(bl, i + offset, &seed)) {
        if (comma) {
          str << ", ";
        }
        str << (i + extent.get_off()) << ":" << seed;
        comma = true;
        i += interval;
      }
    }
    str << "]";
  }
  str << "]";
  return str.str();
}

// 在每片删除同一单片范围，并清理失去全部内容的片。
void shard_extent_map_t::erase_stripe(uint64_t offset, uint64_t length) {
  // 遍历现有分片，删除时保留可继续访问的后继。
  for (auto iter = extent_maps.begin(); iter != extent_maps.end();) {
    auto &&[shard, emap] = *iter;
    // 这里直接使用单片偏移和字节长度。
    emap.erase(offset, length);
    // 删除最后一段后不再保留该片条目。
    if (emap.empty()) {
      iter = extent_maps.erase(iter);
    } else {
      ++iter;
    }
  }
  // 全部片处理完再刷新缓存范围。
  compute_ro_range();
}

// 仅根据键判断片是否存在。
bool shard_extent_map_t::contains(shard_id_t shard) const {
  return extent_maps.contains(shard);
}

// 可选的覆盖要求缺省时视为无需数据。
bool shard_extent_map_t::contains(optional<shard_extent_set_t> const &other) const {
  // 没有请求范围就直接满足，区别于求交时返回空表。
  if (!other) {
    return true;
  }

  // 有明确掩码时还须检查每片的区间。
  return contains(*other);
}

// 判断所有指定片是否完整覆盖各自的目标范围。
bool shard_extent_map_t::contains(shard_extent_set_t const &other) const {
  // 逐片验证，任一缺口都足以否定整体覆盖。
  for (auto &&[shard, other_eset] : other) {
    // 缺少要求的片时无需再查区间。
    if (!extent_maps.contains(shard)) {
      return false;
    }

    extent_set eset;
    // 抽取本片已有范围，避免仅根据外边界判断稀疏内容。
    extent_maps.at(shard).to_interval_set(eset);

    // 同一片内部缺少任何要求的字节也返回失败。
    if (!eset.contains(other_eset)) {
      return false;
    }
  }

  return true;
}

// 就地扣除另一组分片范围，并删除已无剩余字节的片。
void shard_extent_set_t::subtract(const shard_extent_set_t &other) {
  // 只遍历要扣除的片，其他片原样保留。
  for (auto &&[shard, eset] : other) {
    // 原表没有该片时无需创建条目。
    if (!contains(shard)) {
      continue;
    }

    // 仅从同一片中减去相应区间。
    at(shard).subtract(eset);
    // 空集不再占用分片键，以免被当成可用片。
    if (at(shard).empty()) {
      erase(shard);
    }
  }
}

// 求逐片交集，保留双方都具有的字节位置。
void shard_extent_set_t::intersection_of(const shard_extent_set_t &other) {
  // 按容量枚举编号，删除条目不会打乱后续扫描。
  for (shard_id_t s; s < map.max_size(); ++s) {
    // 任一方缺片，该片都没有共同范围。
    if (!map.contains(s) || !other.contains(s)) {
      erase(s);
    } else {
      // 双方都有该片时再按区间求交。
      at(s).intersection_of(other.at(s));
      // 片号相同但没有重叠字节时也移除该片。
      if (at(s).empty()) {
        erase(s);
      }
    }
  }
}

// 将另一组范围逐片并入，原有的非重叠区间仍然保留。
void shard_extent_set_t::insert(const shard_extent_set_t &other) {
  // 对方独有的片通过下标访问创建，已有片合并重叠范围。
  for (auto &&[shard, eset] : other) {
    map[shard].union_of(other.at(shard));
  }
}
}


namespace ECUtil {

std::ostream &operator<<(std::ostream &out, const shard_extent_map_t &rhs) {
  // sinfo not thought to be needed for debug, as it is constant.
  return out << "shard_extent_map: ({" << rhs.ro_start << "~"
      << rhs.ro_end << "}, maps=" << rhs.extent_maps << ")";
}

std::ostream &operator<<(std::ostream &out, const log_entry_t &rhs) {
  switch (rhs.event) {
  case READ_REQUEST: out << "READ_REQUEST";
    break;
  case READ_DONE: out << "READ_DONE";
    break;
  case INJECT_EIO: out << "INJECT_EIO";
    break;
  case CANCELLED: out << "CANCELLED";
    break;
  case ERROR: out << "ERROR";
    break;
  case REQUEST_MISSING: out << "REQUEST_MISSING";
    break;
  case COMPLETE_ERROR: out << "COMPLETE_ERROR";
    break;
  case ERROR_CLEAR: out << "ERROR_CLEAR";
    break;
  case COMPLETE: out << "COMPLETE";
    break;
  default:
    ceph_assert(false);
  }
  return out << "[" << rhs.shard << "]->" << rhs.io << "\n";
}

// Upgraded pools can still have keys, so there are a few functions that still
// require these keys.
// 保留兼容实现使用的校验属性键，供识别既有对象属性。
const string HINFO_KEY = "hinfo_key";

// 按完整键名判断是否属于内部校验信息。
bool is_hinfo_key_string(const string &key) {
  return key == HINFO_KEY;
}

// 返回固定属性键的引用。
const string &get_hinfo_key() {
  return HINFO_KEY;
}
}
