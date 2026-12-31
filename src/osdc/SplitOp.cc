/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2025 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include <algorithm>
#include <tuple>

#include "osdc/SplitOp.h"
#include "osdc/Objecter.h"
#include "crush/crush.h"   // CRUSH_ITEM_NONE
#include "crush/CrushWrapper.h"
#include "osd/osd_types.h"

using namespace std::literals;

#define dout_subsys ceph_subsys_objecter
#define DBG_LVL 20

namespace {
// 负返回值转换为 OSD 类别的正错误号，非负值表示无错误。
inline boost::system::error_code osdcode(int r) {
  return (r < 0) ? boost::system::error_code(-r, osd_category()) : boost::system::error_code();
}
}

// 副本读至少够分给两个目标才值得建立拆分计划。
constexpr static uint64_t kReplicaMinShardReads = 2;

#undef dout_prefix
#define dout_prefix *_dout << " ECSplitOp::"

/**
 * @brief Initialize reference_sub_read to primary shard.
 *
 * Performs reverse lookup to find which acting index corresponds to the
 * primary shard. Must be called after _calc_target() populates the acting set.
 */
// 从已计算的实际 PG 取主分片，供透传指令和旧版校验使用。
void ECSplitOp::init_reference_sub_read() {
  auto &target = orig_op->target;
  // 此处需要包含区域偏移的绝对分片位置。
  shard_id_t primary_abs_shard = target.actual_pgid.shard;

  // 按 acting 的下标匹配主分片，不能拿 OSD 编号直接比较。
  for (size_t i = 0; i < target.acting.size(); i++) {
    // 找到对应位置后同时保存目标身份和查表键。
    if (shard_id_t(i) == primary_abs_shard) {
      // 将该位置的 OSD 编号与主分片号配对。
      reference_sub_read = pg_shard_t(target.acting[i], primary_abs_shard);
      // 子读表由 acting 下标索引。
      reference_sub_read_key = i;
      ldout(cct, DBG_LVL) << __func__ << " set reference_sub_read=" << reference_sub_read
                          << " for primary_abs_shard=" << (int)primary_abs_shard << dendl;
      return;
    }
  }

  ldout(cct, DBG_LVL) << __func__ << " WARNING: Could not find primary shard "
                << (int)primary_abs_shard << " in acting set" << dendl;
  // 找不到主分片时放弃整套方案，原请求仍可正常提交。
  abort = true;
}

/**
 * @brief Assemble sparse read results from EC shards into logical object view.
 *
 * Iterates through the EC stripe using ECStripeView, collecting extent maps
 * and data buffers from each shard. The resulting buffer is built up in order,
 * only extending (never inserting into the middle), which maintains buffer
 * efficiency and allows for zero-copy operations where possible.
 *
 * @param ops_index Index of the operation in the operation list
 * @return Pair containing the extent set and assembled buffer list
 */
// 沿原对象条带顺序合并稀疏区间和紧凑数据。
std::pair<SplitOp::extent_set, bufferlist> ECSplitOp::assemble_buffer_sparse_read(int ops_index) const {
  bufferlist bl_out;
  // 输出区间保留逻辑位置，数据缓冲区不为空洞占位。
  extent_set extents_out;

  // 以原操作下标区分同一父请求内的多次读。
  auto &orig_osd_op = orig_op->ops[ops_index].op;
  // 使用路由后的池布局解释分片返回的数据。
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(orig_op->target.target_oloc.pool);
  ceph_assert(pi);
  // 按请求的对象偏移和长度重走条带。
  ECStripeView stripe_view(orig_osd_op.extent.offset, orig_osd_op.extent.length, pi);
  ldout(cct, DBG_LVL) << __func__ << " START -->" << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " extent="
    << orig_osd_op.extent.offset << "~" << orig_osd_op.extent.length << dendl;

  // 每个原始数据分片分别记录已取走的有效字节数。
  std::vector<uint64_t> buffer_offset(stripe_view.data_chunk_count);
  // 区间游标跨条带保留，避免重复消费前一条带的区间。
  mini_flat_map<int, extents_map::const_iterator> map_iterators(stripe_view.data_chunk_count);

  // 按对象位置交替访问不同分片，与应答先后无关。
  for (auto &&chunk_info : stripe_view) {
    // 先按池布局把原始块号映射成相对分片号。
    shard_id_t shard = pi->get_shard(chunk_info.raw_shard);
    // 组装只能使用初始化时已成功映射的分片。
    ceph_assert(shard != shard_id_t::NO_SHARD);
    // 取出提交时选定的实际区域和分片位置。
    int shard_index = (int)data_shards.at(shard);
    ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " chunk: " << chunk_info
        << " shard: " << shard << dendl;
    // 从对应目标取回本条稀疏读的区间表与紧凑数据。
    auto &details = sub_reads.at(shard_index).details.at(ops_index);

    // 首次访问该原始分片才从区间表头开始。
    if (!map_iterators.contains((int)chunk_info.raw_shard)) {
      map_iterators.emplace((int)chunk_info.raw_shard, details.e->begin());
    }

    // 持有游标引用，使本轮推进在下次访问时仍然有效。
    extents_map::const_iterator &extent_iter = map_iterators.at((int)chunk_info.raw_shard);

    // 统计本轮需要从源缓冲区取出的有效字节。
    uint64_t bl_len = 0;
    // 只消费起点小于当前逻辑偏移加整块宽度的后续区间。
    while (extent_iter != details.e->end() && extent_iter->first < chunk_info.ro_offset + stripe_view.chunk_size) {
      auto [off, len] = *extent_iter;
      ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " extent=" << off << "~" <<  len << dendl;
      // 返回区间已有对象坐标，直接并入输出集合。
      extents_out.insert(off, len);
      // 空洞不计入紧凑缓冲区的复制长度。
      bl_len += len;
      // 每个区间只消费一次。
      ++extent_iter;
    }

    // We try to keep the buffers together where possible.
    // 整块无数据时不移动该分片的数据游标。
    if (bl_len != 0) {
      bufferlist bl;
      // 从该分片上次停下的位置截取有效数据。
      bl.substr_of(details.bl, buffer_offset[(int)chunk_info.raw_shard], bl_len);
      // 按逻辑块次序追加到父操作结果。
      bl_out.append(bl);
      // 只推进当前原始分片的源位置。
      buffer_offset[(int)chunk_info.raw_shard] += bl_len;
    }
  }

  ldout(cct, DBG_LVL) << __func__ << " END -->" << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " extent="
    << orig_osd_op.extent.offset << "~" << orig_osd_op.extent.length << dendl;

  // 返回区间集合及与之配套的紧凑数据。
  return std::pair(extents_out, bl_out);
}

/**
 * @brief Assemble dense read results from EC shards into contiguous buffer.
 *
 * Iterates through the EC stripe, extracting data from each shard in order.
 * The output buffer is built sequentially by appending data, never inserting
 * into the middle, which maintains buffer efficiency.
 *
 * @param bl_out Output buffer to append assembled data
 * @param ops_index Index of the operation in the operation list
 */
// 普通 EC 读按块交错拼接各分片的连续响应。
void ECSplitOp::assemble_buffer_read(bufferlist &bl_out, int ops_index) const {
  auto &orig_osd_op = orig_op->ops[ops_index].op;
  // 取实际目标池，避免迁移时套用源池的条带宽度。
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(orig_op->target.target_oloc.pool);
  ceph_assert(pi);
  // 用原操作范围限制首块和末块的读取长度。
  ECStripeView stripe_view(orig_osd_op.extent.offset, orig_osd_op.extent.length, pi);

  // 分片响应各自从零开始消费，不能共用一个对象游标。
  std::vector<uint64_t> buffer_offset(stripe_view.data_chunk_count);
  ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " extent="
    << orig_osd_op.extent.offset << "~" << orig_osd_op.extent.length << dendl;

  // 每轮取出逻辑对象中紧接着的一块。
  for (auto &&chunk_info : stripe_view) {
    ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " tid=" << orig_op->tid << " chunk info " << chunk_info << dendl;
    // 按池指定的块映射定位相对数据分片。
    shard_id_t shard = pi->get_shard(chunk_info.raw_shard);
    ceph_assert(shard != shard_id_t::NO_SHARD);
    // 复用发出请求时选择的绝对分片，不能重新随机选区。
    int shard_index = (int)data_shards.at(shard);
    // 只取本条原始指令对应的响应。
    auto &details = sub_reads.at(shard_index).details.at(ops_index);
    uint64_t src_len = details.bl.length();
    // 原始块号索引该分片已取走的字节数。
    uint64_t buf_off = buffer_offset[(int)chunk_info.raw_shard];
    // 当前分片已无剩余数据时终止整次拼接，保留已读前缀。
    if (src_len <= buf_off) {
      // Early termination: we've exhausted the available buffer data.
      // This is a normal completion scenario, not an error condition.
      break;
    }
    // 末块受请求边界和实际返回长度双重限制。
    uint64_t len = std::min(chunk_info.length, src_len - buf_off);
    bufferlist bl;
    // 截取本块实际可读的部分。
    bl.substr_of(details.bl, buf_off, len);
    // 按对象顺序拼接，短读不在此处补零。
    bl_out.append(bl);
    // 下一条带从该分片尚未消费的位置继续。
    buffer_offset[(int)chunk_info.raw_shard] += len;
  }
}

/**
 * @brief Initialize read sub-operations for erasure-coded pool.
 *
 * Determines which EC shards need to be read based on stripe geometry and
 * creates sub-operations for each required shard. Sets the abort flag if
 * any required OSD is unavailable.
 *
 * Primary shard is required when reading from multiple chunks, when version
 * information is requested, or when non-read operations are present.
 *
 * @param op Operation descriptor containing offset and length
 * @param sparse Whether this is a sparse read operation
 * @param ops_index Index of the operation in the operation list
 * @param single_op True if the whole op will be sent as a single op
 */
// 将一段逻辑对象读分配给覆盖到的各个数据分片。
void ECSplitOp::init_read(OSDOp &op, bool sparse, int ops_index, bool single_op) {
  auto &target = orig_op->target;
  // 从实际路由池读取条带参数。
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);

  // 本次分配中首次选择的本地区域可供后续分片复用。
  std::optional<int> local_zone;

  // 保留原对象字节范围，直接读由目标分片解释。
  uint64_t offset = op.op.extent.offset;
  uint64_t length = op.op.extent.length;
  // 只在数据块之间轮转，校验块不计入条带数据宽度。
  uint64_t data_chunk_count = pi->get_ec_data_shard_count();
  // 条带字节宽度除以数据块数得到单块长度。
  uint32_t chunk_size = pi->get_stripe_width() / data_chunk_count;
  // 首字节所在块决定分片遍历起点。
  uint64_t start_chunk = offset / chunk_size;
  // This calculation is wrong for length = 0, but such IOs should not have
  // reached here! Zero-length reads are rejected earlier in the validate()
  // function (see lines 551-556), which returns {false, false} for any
  // operation with length == 0, preventing it from being split and processed.
  // 零长度代表读整个对象，已在资格检查时排除。
  ceph_assert(op.op.extent.length != 0);
  // No overflow: length >= 1 (asserted above), so offset + length - 1 <= offset + length.
  // Since offset and length are uint64_t, their sum cannot exceed UINT64_MAX in practice
  // due to object size limits and memory constraints. Even if offset + length == UINT64_MAX + 1
  // (impossible in uint64_t), subtracting 1 brings it back to UINT64_MAX (valid).
  // 以最后一个有效字节定位末块，整块对齐时不会多算一块。
  uint64_t end_chunk = (offset + op.op.extent.length - 1) / chunk_size;

  // 跨越多个条带也只需为每种数据分片登记一次本操作。
  uint64_t count = std::min<uint64_t>(data_chunk_count, end_chunk - start_chunk + 1);
  // The primary is required for non-read operations, and by the legacy
  // version check (FromPrimaryShard) for a read of more than one chunk or of
  // the object's version. Otherwise init_version_sub_read() chooses a shard
  // that has the version.
  bool has_non_read_ops = false;
  // 扫描整组操作，判断是否还有需由参考目标执行的指令。
  for (const auto &op : orig_op->ops) {
    // 普通读与稀疏读以外的已准入指令只透传一次。
    if (op.op.op != CEPH_OSD_OP_READ && op.op.op != CEPH_OSD_OP_SPARSE_READ) {
      has_non_read_ops = true;
      break;
    }
  }

  // 透传指令需要主分片，旧协议多分片校验也需要主分片的版本表。
  bool primary_required = has_non_read_ops ||
                          (strategy == InternalVersionStrategy::FromPrimaryShard &&
                           (orig_op->objver || !single_op));

  // 取条带内相对位置，从请求首块开始轮转。
  int first_shard = start_chunk % data_chunk_count;
  // Check all shards are online.
  // 遍历此次涉及的不同数据分片，最多绕回一次。
  for (unsigned i = first_shard; i < first_shard + count; i++) {
    // 越过条带末端后从零号数据块继续。
    int rel_shard = (i >= data_chunk_count ? i - data_chunk_count : i);
    raw_shard_id_t raw_shard(rel_shard);
    // 把原始数据块号换成池布局指定的分片。
    shard_id_t shard(pi->get_shard(raw_shard));
    // 布局未提供映射时不能留下部分可执行的计划。
    if (shard == shard_id_t::NO_SHARD) {
      ldout(cct, DBG_LVL) << __func__ << " ABORT: no shard mapping for "
                          << "raw_shard=" << (int)raw_shard << dendl;
      abort = true;
      return;
    }
    // 同一父请求内多次读取相同分片时复用首次选择。
    if (!data_shards.contains(shard)) {
      // 按本地化偏好选择具体区域中的绝对位置。
      shard_id_t abs_shard = choose_read_shard(objecter, cct, target, localize,
                                               shard, local_zone);
      // 没有合适的目标就回退整笔读，不能跳过该块。
      if (abs_shard == shard_id_t::NO_SHARD) {
        ldout(cct, DBG_LVL) << __func__ << " ABORT: no available OSD for "
                            << "shard=" << shard << dendl;
        abort = true;
        return;
      }
      // 保存选择结果，回包组装时也沿用该映射。
      data_shards.emplace(shard, abs_shard);
    }
    // 以实际目标位置查找或建立子读。
    shard_id_t abs_shard = data_shards.at(shard);
    // 一个目标只需要一个复合请求。
    if (!sub_reads.contains((int)abs_shard)) {
      // 为原指令及附加版本操作预留空间。
      sub_reads.emplace((int)abs_shard, orig_op->ops.size() + 1, abs_shard);
    }
    auto &sr = sub_reads.at((int)abs_shard);

    // 用父操作下标登记独立的接收位置。
    auto &d = sr.details[ops_index];
    // 稀疏读需要同时接收区间映射和压紧后的数据。
    if (sparse) {
      // 先构造映射再将其地址交给异步操作。
      d.e.emplace();
      // 各目标均收到原对象范围，由直接读语义筛出本分片部分。
      sr.rd.sparse_read(offset, length, &(*d.e), &d.bl, &d.rval);
    } else {
      // 普通读只需要数据缓冲区和错误码。
      sr.rd.read(offset, length, &d.ec, &d.bl);
    }
  }

  // 若数据未覆盖必需的主分片，额外建立参考子读。
  if (primary_required && !sub_reads.contains(reference_sub_read_key)) {
    // 先留出目标，后续再附加版本查询或透传指令。
    sub_reads.emplace(reference_sub_read_key, orig_op->ops.size() + 1,
                      reference_sub_read.shard);
  }
}

/**
 * @brief Choose the sub-read whose reply gives the object's version.
 *
 * A partial write can skip the data shards that cannot become primary, whose
 * object info then holds an older version. So the version comes from the
 * first of: a sub-read of the read to a shard that can become primary, a new
 * sub-read to such a shard in the zone that the data is read from, and the
 * primary.
 */
// 确定哪个子请求负责写回用户可见的对象版本。
void ECSplitOp::init_version_sub_read() {
  // 默认由参考主分片提供版本。
  version_sub_read_key = reference_sub_read_key;
  // 无输出需求、使用旧协议或主分片已参与时无需改选。
  if (!orig_op->objver ||
      strategy != InternalVersionStrategy::FromParticipatingShards ||
      sub_reads.contains(reference_sub_read_key)) {
    return;
  }
  auto &target = orig_op->target;
  // 用实际池的非主分片配置筛选版本来源。
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);

  // 优先复用现有子读，避免额外发送请求。
  for (auto &&[index, sub_read] : sub_reads) {
    // 排除池标记为非主的分片，此判断不要求等于当前 PG 主分片。
    if (!pi->is_nonprimary_shard(shard_id_t(index))) {
      // 第一个合格目标独占对象版本输出。
      version_sub_read_key = index;
      return;
    }
  }
  std::optional<int> local_zone;
  // 现有参与者都不合适时，逐一检查区内相对分片。
  for (shard_id_t shard; shard < pi->get_zone_size(); ++shard) {
    // 跳过不能承担版本返回的分片。
    if (pi->is_nonprimary_shard(shard)) {
      continue;
    }
    // 按同一选区规则寻找该相对分片的可用位置。
    shard_id_t abs_shard = choose_read_shard(objecter, cct, target, localize,
                                             shard, local_zone);
    // 找到目标后为它增加仅需附加查询的子读。
    if (abs_shard != shard_id_t::NO_SHARD) {
      version_sub_read_key = (int)abs_shard;
      // 将版本来源登记到待发送集合。
      sub_reads.emplace(version_sub_read_key, orig_op->ops.size() + 1,
                        abs_shard);
      return;
    }
  }
  // 其他候选都不可用时补入原参考主分片。
  sub_reads.emplace(reference_sub_read_key, orig_op->ops.size() + 1,
                    reference_sub_read.shard);
}

// 在按区域连续排列的 acting 集合中估算距客户端最近的区域。
int SplitOp::local_zone_for_acting_set(
    const std::vector<int>& acting,
    int num_zones,
    int zone_size,
    CrushWrapper* crush,
    CephContext* cct,
    const std::multimap<std::string, std::string>& crush_location)
{
  // 每区必须至少占一个位置才能按区间遍历。
  ceph_assert(zone_size > 0);
  // 缺少多区布局或拓扑信息时沿用零区。
  if (num_zones < 2 || !crush || crush_location.empty()) {
    return 0;
  }
  // acting 长度不足以覆盖全部分区时不按固定跨度索引。
  if ((int)acting.size() < num_zones * zone_size) {
    return 0;
  }

  // 找不到有效距离时保留零区作为默认值。
  int best_zone = 0;
  int best_score = INT_MAX;

  // 每区仅取一个代表参与距离比较。
  for (int zone = 0; zone < num_zones; ++zone) {
    int representative_osd = CRUSH_ITEM_NONE;
    // 将搜索范围限定在本区的连续下标内。
    for (int shard = zone * zone_size; shard < (zone + 1) * zone_size; ++shard) {
      // 采用第一个非空位置，后续位置不再参与本区评分。
      if (acting[shard] != CRUSH_ITEM_NONE) {
        representative_osd = acting[shard];
        break;
      }
    }
    // 全为空位的区域无法提供距离样本。
    if (representative_osd == CRUSH_ITEM_NONE) {
      continue;  // no valid OSD in this zone
    }
    // 用代表 OSD 与客户端位置之间的共同祖先距离评分。
    int locality = crush->get_common_ancestor_distance(cct, representative_osd, crush_location);
    // 忽略未知距离，分数相同时保留先遇到的区域。
    if (locality >= 0 && locality < best_score) {
      best_score = locality;
      best_zone = zone;
    }
  }
  // 返回区域编号，具体分片仍需单独检查。
  return best_zone;
}

// 把区内相对分片映射到有对应 OSD 的绝对位置。
shard_id_t ECSplitOp::choose_read_shard(
    Objecter &objecter,
    CephContext *cct,
    const Objecter::op_target_t &target,
    bool localize,
    shard_id_t shard,
    std::optional<int> &local_zone)
{
  // 以实际目标池决定区域布局。
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);
  // CRUSH may have found fewer zones than the pool has
  // 这里仅核对位置范围和 OSD 是否存在。
  auto readable = [&](int zone) {
    // 用池布局把区域号和分片号合成 acting 下标。
    const unsigned pos = (int)pi->get_abs_shard(shard, zone);
    // 先检查数组边界，再查询该位置对应的 OSD。
    return pos < target.acting.size() &&
      objecter.osdmap->exists(target.acting[pos]);
  };

  // 本地化读限定在选出的区域。
  if (localize) {
    // 首次选择后缓存区域号，零区同样是有效结果。
    if (!local_zone) {
      // 根据 acting 分组和客户端的 CRUSH 位置取最近区域。
      local_zone = local_zone_for_acting_set(
          target.acting, pi->get_num_zones(), pi->get_zone_size(),
          objecter.osdmap->crush.get(), cct, objecter.crush_location);
    }
    // 本地区域缺少该分片时返回无映射，不跨区另选。
    return readable(*local_zone) ? pi->get_abs_shard(shard, *local_zone)
                                 : shard_id_t::NO_SHARD;
  }

  std::vector<int> zones;
  // 无本地化约束时逐区收集此分片的候选位置。
  for (int zone = 0; std::cmp_less(zone, pi->get_num_zones()); ++zone) {
    // 只保留在 acting 中有对应 OSD 的区域。
    if (readable(zone)) {
      zones.push_back(zone);
    }
  }
  // 候选为空时由调用方放弃直接读方案。
  if (zones.empty()) {
    return shard_id_t::NO_SHARD;
  }
  // 多个区域可选时随机分散负载，单个候选直接使用。
  int zone = zones.size() > 1 ? zones[rand() % zones.size()] : zones.front();
  // 返回包含区域偏移的绝对分片号。
  return pi->get_abs_shard(shard, zone);
}

#undef dout_prefix
#define dout_prefix *_dout << " ReplicaSplitOp::"

/**
 * @brief Initialize reference_sub_read to a random valid OSD.
 *
 * Collects the valid acting indices, only those of the local zone for a
 * localized read of a stretch pool, and picks one at random. Must be
 * called after _calc_target() populates the acting set.
 */
// 为副本读建立可用位置列表并确定随机分配起点。
void ReplicaSplitOp::init_reference_sub_read() {
  auto &target = orig_op->target;
  // 查询路由池以判断是否采用伸展池的区域限制。
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);

  // When LOCALIZE_READS is set on a stretch replica pool, restrict sub-reads
  // to replicas in the client's local zone only.  If fewer than two are
  // available the split is aborted and the op goes to the nearest replica.
  //
  // For BALANCE_READS (localize=false) we use all available replicas.
  // 只有多区伸展池的本地化读才按拓扑筛选副本。
  if (localize && pi->is_stretch_pool() && pi->get_num_zones() > 1) {
    // A replicated acting set is not ordered by zone: the local zone is that
    // of the replica nearest the client.
    // 借助当前映射的 CRUSH 层级识别区域和距离。
    CrushWrapper *crush = objecter.osdmap->crush.get();
    // 按区域桶编号收集 acting 下标，保留各区内部顺序。
    std::map<int, std::vector<int>> zone_indices;
    // 尚无有效距离时不预选任何区域。
    int local_zone = CRUSH_ITEM_NONE;
    int best_distance = INT_MAX;
    // 逐个评估 acting 成员，距离最小的成员决定整个候选区域。
    for (int i = 0; i < (int)target.acting.size(); i++) {
      const int osd = target.acting[i];
      // 不把已不存在的 OSD 加入候选集合。
      if (!objecter.osdmap->exists(osd)) {
        continue;
      }
      // the real bucket, which a client's crush_location names
      // 按池配置的 peering_crush_bucket_barrier 层级查找区域桶。
      const int zone = crush->get_parent_of_type(
        osd, pi->peering_crush_bucket_barrier, -1);
      // 保存位置而非 OSD 编号，后续按位置排列切片。
      zone_indices[zone].push_back(i);
      // 按客户端拓扑位置计算当前副本的距离。
      const int distance = crush->get_common_ancestor_distance(
        cct, osd, objecter.crush_location);
      // 仅用有效且严格更近的成员替换所选区域。
      if (distance >= 0 && distance < best_distance) {
        best_distance = distance;
        local_zone = zone;
      }
    }
    // 有可定位的区域时只取该区成员，否则候选仍为空。
    if (local_zone != CRUSH_ITEM_NONE) {
      valid_indices = std::move(zone_indices[local_zone]);
    }
  } else {
    // 普通副本读按 acting 原顺序收集所有存在的成员。
    for (int i = 0; i < (int)target.acting.size(); i++) {
      // 跳过空位及映射中已移除的 OSD。
      if (objecter.osdmap->exists(target.acting[i])) {
        valid_indices.push_back(i);
      }
    }
  }

  // 不足两个目标时无法并行，交还原请求。
  if (valid_indices.size() < 2) {
    abort = true;
    ldout(cct, DBG_LVL) << __func__ << " ABORT: Not enough valid OSDs" << dendl;
    return;
  }

  // 在候选向量中随机选起点，避免总从同一副本开始。
  reference_valid_index = rand() % valid_indices.size();
  // 将候选序号换成实际 acting 下标供子读表使用。
  reference_sub_read_key = valid_indices[reference_valid_index];
  // 副本池用 OSD 编号标识目标，没有 EC 分片号。
  reference_sub_read = pg_shard_t(target.acting[reference_sub_read_key],
                                  shard_id_t::NO_SHARD);
}

/**
 * @brief Assemble sparse read results from replicas.
 *
 * Collects extent maps and buffers from each sub-operation. Results are
 * assembled in order by appending, maintaining buffer efficiency.
 *
 * @param ops_index Index of the operation in the operation list
 * @return Pair containing the combined extent set and buffer list
 */
// 按分配切片时的下标顺序恢复稀疏读结果。
std::pair<SplitOp::extent_set, bufferlist> ReplicaSplitOp::assemble_buffer_sparse_read(int ops_index) const {
  extent_set extents_out;
  bufferlist bl_out;

  // 遍历父请求全部目标，每条指令可能只用其中一部分。
  for (auto && [acting_index, sr] : sub_reads) {
    // Ops with fewer chunks than sub-reads do not use every sub-read.
    // 未承担本条指令的副本没有可消费的结果。
    if (!sr.details.contains(ops_index)) {
      continue;
    }
    // 将本切片内的有效范围按对象坐标并入集合。
    for (auto [off, len] : *sr.details.at(ops_index).e) {
      extents_out.insert(off, len);
    }
    // 每个切片的紧凑数据只追加一次。
    bl_out.append(sr.details.at(ops_index).bl);
  }

  // 同时交还范围和数据供统一编码。
  return std::pair(extents_out, bl_out);
}

/**
 * @brief Assemble dense read results from replicas.
 *
 * Appends buffers from each sub-operation in order.
 *
 * @param bl_out Output buffer to append assembled data
 * @param ops_index Index of the operation in the operation list
 */
// 普通副本读沿切片分配顺序拼接实际返回的数据。
void ReplicaSplitOp::assemble_buffer_read(bufferlist &bl_out, int ops_index) const {
  // 子读表的键序与分配前排序的 acting 下标一致。
  for (auto && [acting_index, sr] : sub_reads) {
    // 其他读指令才用到的目标在这里跳过。
    if (!sr.details.contains(ops_index)) {
      continue;
    }
    // 直接追加本切片数据，无需像 EC 那样交替取块。
    bl_out.append(sr.details.at(ops_index).bl);
  }
}

/**
 * @brief Initialize read sub-operations for replicated pool.
 *
 * Divides the operation into chunks and distributes them across available
 * replicas for parallel execution. Chunk size is calculated based on the
 * minimum shard read size configuration and number of available OSDs.
 * Chunks are aligned to page boundaries for efficiency.
 *
 * If the operation is too small to benefit from splitting across all replicas,
 * fewer OSDs are used with a random starting offset for load balancing.
 *
 * @param op Operation descriptor containing offset and length
 * @param sparse Whether this is a sparse read operation
 * @param ops_index Index of the operation in the operation list
 * @param single_op True if the whole op will be sent as a single op
 */
// 将一条读指令按连续字节范围分配给选定副本。
void ReplicaSplitOp::init_read(OSDOp &op, bool sparse, int ops_index, bool single_op) {
  // init_reference_sub_read() aborts on < 2 valid OSDs; checked by create().
  // 参考目标初始化阶段已经排除了候选不足的情况。
  ceph_assert(valid_indices.size() >= 2);

  // 从 Objecter 取得每个切片的最小目标字节数。
  uint64_t replica_min_shard_read_size
    = objecter.get_min_split_replica_read_size();

  // 游标从原对象偏移起步，剩余长度随分配递减。
  uint64_t offset = op.op.extent.offset;
  uint64_t length = op.op.extent.length;
  // 用长度可容纳的切片数和候选数中较小者，零配置避免除零。
  uint64_t slice_count = replica_min_shard_read_size == 0 ? 1 :
                          std::min(length / replica_min_shard_read_size,
                                   static_cast<uint64_t>(valid_indices.size()));
  // A multi-op request may carry a read shorter than the minimum split
  // size; serve it whole from the reference OSD.
  // 同一复合请求中较短的读也至少需要一个目标。
  slice_count = std::max<uint64_t>(slice_count, 1);
  // Round up, otherwise chunk_count can exceed slice_count and reuse a
  // sub-read.
  // 平均长度向上取整再按四千零九十六字节对齐，避免重复使用目标。
  uint64_t chunk_size = p2roundup(div_round_up(length, slice_count),
                                  REPLICA_MIN_SPLIT_SIZE);
  // 对齐可能减少实际所需的副本数。
  uint64_t chunk_count = div_round_up(length, chunk_size);

  // Window starts at reference_sub_read for load balancing; chunks are
  // assigned in ascending acting-index order to match assemble_buffer_read().
  std::vector<int> chosen_indices;
  // 从随机参考位置开始环形选取足够的不同副本。
  for (uint64_t i = 0; i < chunk_count; i++) {
    // 在候选向量内取模，跳过已被筛除的位置。
    chosen_indices.push_back(
      valid_indices[(reference_valid_index + i) % valid_indices.size()]);
  }
  // 按实际下标排序后才分配连续范围，使回包可按键序拼接。
  std::sort(chosen_indices.begin(), chosen_indices.end());

  // 从低到高给每个选中目标分配一段相邻字节。
  for (int acting_index : chosen_indices) {
    // 多条读指令共用同一目标时追加到已有子读。
    if (!sub_reads.contains(acting_index)) {
      // 以 acting 位置保存副本，供发送时查出 OSD 编号。
      sub_reads.emplace(acting_index, orig_op->ops.size() + 1, shard_id_t(acting_index));
    }
    auto &sr = sub_reads.at(acting_index);
    // 结果槽由父指令下标确定，与本目标内的指令顺序无关。
    auto bl = &sr.details[ops_index].bl;
    auto rval = &sr.details[ops_index].rval;
    // 最后一个切片只取剩余字节，不能读过请求右端。
    uint64_t len = std::min(length, chunk_size);
    // 稀疏读还要返回该切片内的有效范围。
    if (sparse) {
      // 先构造区间表，使异步写回地址有效。
      sr.details[ops_index].e.emplace();
      // 以对象内绝对偏移提交本切片的稀疏读。
      sr.rd.sparse_read(offset, len, &(*sr.details[ops_index].e), bl, rval);
    } else {
      // 普通切片将数据和错误分别写回对应槽位。
      sr.rd.read(offset, len, &sr.details[ops_index].ec, bl);
    }
    // 下一副本从本切片右端继续。
    offset += len;
    // 按本次实际分配长度扣减余量。
    length -= len;
  }
  // 每条原始读指令都必须恰好分配完整。
  ceph_assert(length == 0);
}

#undef dout_prefix
#define dout_prefix *_dout << " SplitOp::"

/**
 * @brief Assemble the final return code from all sub-operations.
 *
 * Returns the first non-EAGAIN error encountered, or EAGAIN if any
 * sub-operation returned EAGAIN or if version mismatch is detected.
 * Otherwise returns the reference sub-operation's return code.
 *
 * @return Combined return code for the operation
 */
// 先汇总请求级错误，再判断返回数据能否作为同一版本交付。
int SplitOp::assemble_rc() const {
  // 参考目标未参与时保留默认成功值。
  int rc = 0;
  // 暂存重试需求，让其他目标的非重试错误有机会优先返回。
  bool eagain = false;

  // Sub-reads which use a single op should re-use original op.
  // 单目标方案已在提交前转回原请求。
  ceph_assert(sub_reads.size() > 1);

  // Pick the first bad RC, otherwise return 0.
  // 按目标键序检查所有子读的最终状态。
  for (auto & [index, sub_read] : sub_reads) {
    // 暂时失败只记标志，继续检查其他结果。
    if (sub_read.rc == -EAGAIN) {
      eagain = true;
    // 遇到其他负值立即返回，优先于已记录的重试。
    } else if (sub_read.rc < 0) {
      return sub_read.rc;
    }

    // The non-reference indices only get reads, which only ever have zero RCs.
    // 成功码取自参考目标，不累加各分片的返回值。
    if (index == reference_sub_read_key) {
      rc = sub_read.rc;
    }
  }

  // 已需重试时跳过解码，版本不一致也要求重新读取整个对象请求。
  if (eagain || version_mismatch()) {
    return -EAGAIN;
  }
  // 全部通过才使用参考结果。
  return rc;
}

/**
 * @brief Check for version mismatches across EC shards.
 *
 * Implements torn read detection by comparing internal versions returned
 * by each shard. The reference shard maintains a map of all shard versions,
 * allowing detection of inconsistencies across the EC stripe.
 *
 * @return true if versions mismatch, false if consistent
 */
// 按发送阶段选定的协议验证多个响应是否可以拼接。
bool SplitOp::version_mismatch() const {
  // 版本判断至少要有一个参与者。
  ceph_assert(!sub_reads.empty());

  // 区分新版响应结构和旧版版本表，不能混用解码格式。
  switch(strategy) {
    case InternalVersionStrategy::FromParticipatingShards:
      // 新协议交给池类型对应的参与者校验逻辑。
      return version_mismatch_v2();
    case InternalVersionStrategy::FromPrimaryShard:
      // 旧协议下 EC 使用主分片，副本池比较完整对象版本。
      return legacy_version_mismatch();
    default:
      // 未协商协议就进入完成路径属于内部状态错误。
      ceph_abort_msg("Unknown internal version strategy used");
  }
}

// 旧版 EC 校验逐个核对主分片记录与各分片自报版本。
bool ECSplitOp::legacy_version_mismatch() const {
  // First we need to decode the version list from the reference.
  // 旧协议依赖主分片身份、对应子读及其版本查询结果。
  ceph_assert(!reference_sub_read.is_undefined());
  ceph_assert(sub_reads.contains(reference_sub_read_key));
  ceph_assert(sub_reads.at(reference_sub_read_key).internal_version.has_value());

  std::map<shard_id_t, eversion_t> ref_vers;
  // 先解码主分片记录的分片版本表。
  decode(ref_vers, sub_reads.at(reference_sub_read_key).internal_version->bl);

  // 每个非参考目标只需核对自己负责的分片。
  for (auto & [shard_index, sub_read] : sub_reads) {
    // 参考分片不再与自身比较。
    if (shard_index == reference_sub_read_key) {
      continue;
    }

    // 每个参与者都应已附加版本查询。
    ceph_assert(sub_read.internal_version.has_value());
    std::map<shard_id_t, eversion_t> shard_vers;
    // 解出该目标随数据一起返回的版本记录。
    decode(shard_vers, sub_read.internal_version->bl);

    // 以实际读取的绝对分片号在两份表中查同一个键。
    shard_id_t shard = sub_read.abs_shard;
    // 主分片缺少对应记录就无法确认数据一致。
    if (!ref_vers.contains(shard)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
         << "Reference shard version missing, failing split op." << dendl;
      return true;
    }
    // 参与者没有自报版本时也必须放弃拼接。
    if (!shard_vers.contains(shard)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
         << "Shard version missing, failing split op." << dendl;
      return true;
    }
    // 两者对同一分片记录不同，要求重新读父请求。
    if (ref_vers.at(shard) != shard_vers.at(shard)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
               << "Primary version (" << ref_vers.at(shard) << ") != "
               << "shard version (" << shard_vers.at(shard) <<") "
               << "for shard " << shard << dendl;
      return true;
    }
  }
  // 全部参与分片均与主分片记录吻合。
  return false;
}

// 新版 EC 从参与者中选自身版本最新者作为比较依据。
bool ECSplitOp::version_mismatch_v2() const {
  // Our reference shard needs to be the newest shard
  // 外层键是报告者，内层键是它记录的分片。
  std::map<shard_id_t, std::map<shard_id_t, eversion_t>> shard_to_shard_vers_map;
  // 选出参考者之前用负一表示无有效位置。
  int ref_shard_index = -1;
  // 空值允许第一个自报版本直接成为候选。
  std::optional<eversion_t> latest_version;
  // 第一遍解码各表并选取参考者。
  for (auto & [shard_index, sub_read] : sub_reads) {
    ceph_assert(sub_read.internal_version.has_value());

    shard_id_t shard_id(shard_index);
    internal_versions_v2_response_t response;
    // 解码新版结构后单独保存其中的分片版本表。
    decode(response, sub_read.internal_version->bl);
    std::map<shard_id_t, eversion_t>& shard_versions
      = shard_to_shard_vers_map[shard_id];
    // 移交版本表供第二遍按报告者查找。
    shard_versions = std::move(response.shard_versions);

    // 缺少自身记录的响应既不能参选也无法校验。
    if(!shard_versions.contains(shard_id)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
         << "Shard version missing, failing split op." << dendl;
      return true;
    }

    // 只比较各报告者的自身版本，相等时保留先遇到者。
    if (!latest_version || latest_version < shard_versions.at(shard_id)) {
      latest_version = shard_versions.at(shard_id);
      // 记录最新报告者的实际位置，可能与 PG 主分片不同。
      ref_shard_index = shard_index;
    }
  }

  // 非空集合通过首轮检查后应已有参考版本。
  ceph_assert(latest_version);

  // 固定参考表，后续对所有参与者使用同一依据。
  const std::map<shard_id_t, eversion_t>& reference_shard_versions
    = shard_to_shard_vers_map.at(shard_id_t(ref_shard_index));

  // 第二遍检查参考者对其他分片的记录。
  for (auto & [shard_index, sub_read] : sub_reads) {
    // Reference shard can't be different to itself.
    // 参考者自身已在第一遍验证过键存在。
    if (shard_index == ref_shard_index) {
      continue;
    }

    shard_id_t shard_id(shard_index);
    // 取当前目标的自报表，避免再次解码。
    const std::map<shard_id_t, eversion_t>& shard_versions =
      shard_to_shard_vers_map.at(shard_id);

    // 参考表中缺少参与者时不能判定读结果一致。
    if (!reference_shard_versions.contains(shard_id)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
         << "Reference shard version missing, failing split op." << dendl;
      return true;
    }
    // 比较同一分片的两份记录，无需所有数据分片拥有相同版本号。
    if (reference_shard_versions.at(shard_id) != shard_versions.at(shard_id)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
               << "Primary version (" << reference_shard_versions.at(shard_id)
               << ") != " << "shard version (" << shard_versions.at(shard_id)
               << ") " << "for shard " << shard_id << dendl;
      return true;
    }
  }
  // 全部交叉检查通过，允许拼接。
  return false;
}

/**
 * @brief Check for version mismatches across replicas.
 *
 * For replicated pools, checks that all replicas returned the same version.
 * No single replica maintains a reference version list, so the first replica's
 * version becomes the reference for comparison.
 *
 * @return true if versions mismatch, false if consistent
 */
// 旧版副本响应使用统一的无分片键记录完整对象版本。
bool ReplicaSplitOp::legacy_version_mismatch() const {
  // 首个有效副本建立比较基准。
  std::optional<eversion_t> ref_version;

  // 每个参与读的副本都要给出相同的版本。
  for (const auto& [acting_index, sub_read] : sub_reads) {
    ceph_assert(sub_read.internal_version.has_value());

    std::map<shard_id_t, eversion_t> shard_vers;
    // 解出旧版直接编码的版本映射。
    decode(shard_vers, sub_read.internal_version->bl);

    // 无分片键缺失时无法验证这个副本。
    if (!shard_vers.contains(shard_id_t::NO_SHARD)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
        << "Replica version missing for acting index, failing split op." << dendl;
      return true;
    }

    // 尚无基准时采用当前副本记录。
    if (!ref_version) {
      ref_version = shard_vers.at(shard_id_t::NO_SHARD);
    // 后续副本只要有一个不同就要求整笔重读。
    } else if (*ref_version != shard_vers.at(shard_id_t::NO_SHARD)) {
      return true;
    }
  }

  // 所有副本均有记录且彼此一致。
  return false;
}

/**
 * @brief Check for version mismatches across replicas.
 *
 * For replicated pools, checks that all replicas returned the same version.
 * No single replica maintains a reference version list, so the first replica's
 * version becomes the reference for comparison.
 *
 * @return true if versions mismatch, false if consistent
 */
// 新版副本校验从响应结构中提取相同的对象版本键。
bool ReplicaSplitOp::version_mismatch_v2() const {
  // 可选值区分尚未选取基准和版本值本身为零。
  std::optional<eversion_t> reference_version;

  // 逐个检查实际参与本次拆分的副本。
  for (const auto& [acting_index, sub_read] : sub_reads) {
    ceph_assert(sub_read.internal_version.has_value());

    internal_versions_v2_response_t response;
    // 按新版格式解出响应，再读取其中的版本表。
    decode(response, sub_read.internal_version->bl);
    std::map<shard_id_t, eversion_t> shard_versions = response.shard_versions;

    // 副本没有 EC 编号，仍须提供无分片键。
    if (!shard_versions.contains(shard_id_t::NO_SHARD)) {
      ldout(cct, DBG_LVL) << __func__ << ": "
        << "Replica version missing for acting index, failing split op." << dendl;
      return true;
    }

    // 用首个参与者建立完整对象版本基准。
    if (!reference_version) {
      reference_version = shard_versions.at(shard_id_t::NO_SHARD);
    // 任一副本版本偏离基准就不交付本轮数据。
    } else if (*reference_version != shard_versions.at(shard_id_t::NO_SHARD)) {
      return true;
    }
  }

  // 所有参与者都报告相同对象版本。
  return false;
}

/**
 * @brief Complete the split operation by assembling and returning results.
 *
 * Assembles results from all sub-operations and invokes the original operation's
 * completion handlers. For successful operations, results are assembled based on
 * operation type (SPARSE_READ, READ, or other). For failures or version mismatches,
 * triggers retry through the normal operation path.
 *
 * The buffer handling maintains compatibility with librados expectations, including
 * special handling for pre-allocated buffers used by RadosStriper.
 *
 * @note Only called for successfully sent operations where abort=false
 */
// 最后一个共享引用释放时汇合子读，完成或重提由 Objecter 接管。
void SplitOp::complete() {
  // STAGE 6: complete() only runs for successfully sent operations.
  // If abort was set during creation, the split op was discarded and
  // complete() is never called. This check handles the edge case where
  // abort might be set after creation but before sending (though this
  // should not happen in the current implementation).
  // 构造中放弃的方案未接管父请求，析构时不得再次通知。
  if (abort) {
    return;
  }
  ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " entry this=" << this << dendl;
  // 单独保存父操作结果处理器的错误。
  boost::system::error_code handler_error;

  // 先检查各目标返回码和版本，再触碰用户输出。
  int rc = assemble_rc();
  // 仅在整体可交付时组装各条原始操作。
  if (rc >= 0) {

    // In a "normal" completion, out_ops is generated in the MOSDOpReply reply
    // which we do not have here. Here we are going to mimic this behaviour
    // so as to reproduce as much as possible of the IO completion.
    // 复制原指令顺序构造模拟应答，原请求仍保留完成处理器。
    std::vector out_ops(orig_op->ops.begin(), orig_op->ops.end());

    // 仅在调用者要求合并缓冲区时收集额外的读结果。
    std::optional<bufferlist> read_bl;
    // 区分未提供输出和提供了空缓冲区。
    if (orig_op->outbl) {
      read_bl = bufferlist();
    }

    // Copy is necessary: process_op_reply_handlers() reads out_ops while
    // modifying orig_op state. Overhead is acceptable for typical 1-3 ops.
    // 依照父请求中的下标重建结果，忽略子请求额外的版本指令。
    for (unsigned ops_index=0; ops_index < out_ops.size(); ++ops_index) {
      auto &out_osd_op = out_ops[ops_index];
      // 普通读、稀疏读和透传操作分别恢复不同的返回格式。
      switch (out_osd_op.op.op) {
        case CEPH_OSD_OP_SPARSE_READ: {
          // 调用池专属逻辑重建有效区间和紧凑数据。
          auto [extents, bl] = assemble_buffer_sparse_read(ops_index);
          // 先编码区间表，保持稀疏读的应答格式。
          encode(std::move(extents).detach(), out_osd_op.outdata);
          // 随后把有效数据编码进同一操作输出。
          encode_destructively(bl, out_osd_op.outdata);
          // 合并输出也保留稀疏读的编码结构。
          if (read_bl) {
            read_bl->append(out_osd_op.outdata);
          }
          break;
        }
        case CEPH_OSD_OP_READ: {
          // 普通读按池布局直接拼入该操作的原始输出。
          assemble_buffer_read(out_osd_op.outdata, ops_index);
          // 需要整体缓冲区时再按原操作次序追加。
          if (read_bl) {
            read_bl->append(out_osd_op.outdata);
          }
          break;
        }
        default: {
          // 非数据读只在参考目标执行，取回其唯一结果。
          out_osd_op.outdata = std::move(sub_reads.at(reference_sub_read_key).details[ops_index].bl);
          // 将透传指令的状态一并交给父请求处理器。
          out_osd_op.rval = sub_reads.at(reference_sub_read_key).details[ops_index].rval;
          break;
        }
      }
    }

    // Copied from Objecter::handle_osd_op_reply() to match correct API behaviour.
    // This is policed in the librados test harness.
    // 有整体输出时先填充调用者缓冲区，再运行逐操作处理器。
    if (orig_op->outbl) {
      ceph_assert(read_bl);
      // Note: Objecter will check for a single buffer here - this will always
      //       be true. Here, there will frequently be multiple buffers due
      //       to the splitting and the original buffer still needs to be
      //       honoured.
      // 长度恰好匹配时尝试沿用原先提供的底层存储。
      if (orig_op->outbl->length() == read_bl->length()) {
        // this is here to keep previous users to *relied* on getting data
        // read into existing buffers happy.  Notably,
        // libradosstriper::RadosStriperImpl::aio_read().
        ldout(cct,10) << __func__ << " copying resulting " << read_bl->length()
                      << " into existing ceph::buffer of length " << orig_op->outbl->length()
                      << dendl;
        // The following seems a little convoluted, but the assumption is that
        // there is a good reason why Sage Weil wrote it this way in Objecter.
        bufferlist t;
        // 暂时接管原缓冲区，避免重设输出时丢失存储。
        t = std::move(*orig_op->outbl);
        // 直接覆盖原始字节前使缓存的校验值失效。
        t.invalidate_crc();  // we're overwriting the raw buffers via c_str()
        // 将组装结果复制到等长的目标空间。
        read_bl->begin().copy(read_bl->length(), t.c_str());
        // 让父输出重新引用写好的范围。
        orig_op->outbl->substr_of(t, 0, read_bl->length());
      } else {
        // librados insists that if it provided a buffer and the client is
        // going to be returning a buffer, that this buffer must be
        // contiguous.
        // 既有非空空间长度不合适时先将结果整理为连续存储。
        if (orig_op->outbl->length() != 0) {
          // 重新组织返回缓冲区以供后续引用。
          read_bl->rebuild();
        }
        // 用实际返回长度替换目标范围，避免保留多余尾部。
        orig_op->outbl->substr_of(*read_bl, 0, read_bl->length());
      }
      // 清除已消费的输出指针，防止后续完成阶段重复填充。
      orig_op->outbl = 0;
    }

    // 沿用普通应答的逐指令回填和解码逻辑，保留处理器错误。
    handler_error = objecter.process_op_reply_handlers(orig_op, out_ops);
    ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " success this=" << this << " rc=" << rc << dendl;
  } else {
    ldout(cct, DBG_LVL) << __func__ << " object_id=" << orig_op->target.base_oid << " retry this=" << this << " rc=" << rc << dendl;
  }
  // 异步交还父请求，仅 -EAGAIN 触发重提，其他状态进入完成通知。
  objecter.op_post_split_op_complete(orig_op, handler_error, rc);
}

/**
 * @brief Add version tracking to sub-operations for torn read protection.
 *
 * Adds internal version queries to all sub-operations to enable detection of
 * version mismatches. If sub-operations read different versions of the object
 * (torn read), the operation will be retried.
 */
// 从整个 acting 集合选择所有参与者都能识别的版本查询。
SplitOp::InternalVersionStrategy SplitOp::internal_version_strategy(
  const OSDMap& osdmap, const std::vector<int>& acting)
{
  // 检查范围包含本次未承担数据读取的成员。
  for (int osd : acting) {
    // 忽略空位，任一实际成员缺少新版能力就降级。
    if (osd != CRUSH_ITEM_NONE &&
        !HAVE_FEATURE(osdmap.get_xinfo(osd).features, INTERNAL_VERSIONS_V2)) {
      // 旧版 EC 计划必须为主分片保留查询位置。
      return InternalVersionStrategy::FromPrimaryShard;
    }
  }
  // 没有发现旧成员时允许仅从参与者获取新版版本表。
  return InternalVersionStrategy::FromParticipatingShards;
}

// 在每个复合读中追加内部版本操作，供汇合时检查跨版本读取。
void SplitOp::protect_torn_reads() {
  // If multiple reads are emitted from objecter, then it is essential that
  // each read reads the same version. It is not possible to efficiently
  // guarantee this, so instead read the version along with the data and if they
  // are different, then repeat the read to the primary. Such version mismatches
  // should be rare enough that this is not a significant performance impact.

  // 包括仅承担透传或版本职责的子请求。
  for (auto&& [index, sr] : sub_reads) {
    auto &internal_version = sr.internal_version;
    // 先构造持久的应答槽位，再把地址传给查询操作。
    internal_version = std::make_optional<InternalVersion>();
    // 所有目标统一使用协商出的协议。
    switch(strategy) {
      case InternalVersionStrategy::FromParticipatingShards:
        // 新版响应携带参与者用于交叉比较的分片记录。
        sr.rd.get_internal_versions_v2(&internal_version->ec, &internal_version->bl);
        break;
      case InternalVersionStrategy::FromPrimaryShard:
        // 旧版直接返回版本映射，EC 依赖主分片表。
        sr.rd.get_internal_versions(&internal_version->ec, &internal_version->bl);
        break;
      default:
        // 计划未选定版本策略时禁止继续发送。
        ceph_abort_msg("Unknown internal version strategy used");
    }
  }
}

// 将一条父指令登记到相关目标并保留原始下标。
void SplitOp::init(OSDOp &op, int ops_index, bool single_op) {
  switch (op.op.op) {
  case CEPH_OSD_OP_SPARSE_READ: {
    // 稀疏模式还需建立区间映射接收区。
    init_read(op, true, ops_index, single_op);
    break;
  }
  case CEPH_OSD_OP_READ: {
    // 普通模式仅分配数据和状态接收区。
    init_read(op, false, ops_index, single_op);
    break;
  }
  default: {
    // 透传操作可能先于数据读出现，必要时先建立参考目标。
    if (!sub_reads.contains(reference_sub_read_key)) {
      // 子读按参考位置索引，容量包含附加版本查询。
      sub_reads.emplace(reference_sub_read_key, orig_op->ops.size() + 1,
                        shard_id_t(reference_sub_read_key));
    }
    // 给原指令的输出和返回值保留稳定地址。
    Details &d = sub_reads.at(reference_sub_read_key).details[ops_index];
    // 仅向参考目标复制一次透传指令，避免每个数据分片重复执行。
    orig_op->pass_thru_op(sub_reads.at(reference_sub_read_key).rd, ops_index, &d.bl, &d.rval);
    break;
  }
  }
}

#undef dout_prefix
#define dout_prefix *_dout << " SplitOp::"

namespace {
/**
 * Work out which shard serves a read.
 *
 * @param pi The pool the read is against
 * @param offset Object offset of the read
 * @param len Length of the read
 * @return the raw shard holding the whole read, or nullopt if no single shard
 *         does. A read that crosses a chunk boundary involves more than one
 *         shard, so it has no containing shard and returns nullopt. So does any
 *         read against a pool that is not erasure coded.
 */
// 快速判断整个逻辑区间能否由单个 EC 数据块提供。
std::optional<raw_shard_id_t> containing_shard(const pg_pool_t *pi, uint64_t offset, uint64_t len) {
  // 副本池没有按 EC 数据块定位的直接读路径。
  if (!pi->is_erasure()) {
    return std::nullopt;
  }

  // 先以条带宽度估算单块长度上界。
  uint64_t stripe_width = pi->get_stripe_width();

  // Optimization: Use stripe_width / 2 as a threshold to quickly reject requests
  // that cannot fit in a single chunk. Since k (data chunks) is at least 2,
  // chunk_size = stripe_width / k <= stripe_width / 2. This early check avoids
  // the more expensive division operation (stripe_width / data_chunk_count) below.
  // 数据块至少两个时，超过半条带的区间必然跨块。
  if (len > stripe_width / 2) {
    return std::nullopt;
  }
  // 精确计算本池每个数据块的字节数。
  uint64_t data_chunk_count = pi->get_ec_data_shard_count();
  uint32_t chunk_size = pi->get_stripe_width() / data_chunk_count;

  // Chunk_size should never be zero, so this is paranoia.
  // 长度超过整块或块宽无效时不能执行单块读。
  if (len > chunk_size || chunk_size == 0) {
    return std::nullopt;
  }

  uint64_t offset_to_end_of_chunk;

  // Chunk size is normally, but not always a power of 2.
  // 块长为二的幂时用低位取出块内偏移。
  if (std::has_single_bit(chunk_size)) {
    // 从整块长度扣掉前缀，得到到块尾的可读字节数。
    offset_to_end_of_chunk = chunk_size - (offset & (chunk_size - 1));
  } else {
    // 其他块长用取模计算相同余量。
    offset_to_end_of_chunk = chunk_size - (offset % chunk_size);
  }

  // 即便长度不足一块，非对齐起点也可能让请求跨块。
  if (len > offset_to_end_of_chunk) {
    return std::nullopt;
  }

  // 返回条带中的原始数据块号，实际位置仍需按池布局转换。
  return raw_shard_id_t(offset / chunk_size % data_chunk_count);
}

/**
 * Validate operation types and check read size constraints.
 *
 * Processes all operations in the op list, checking for:
 * - Supported operation types (READ, SPARSE_READ, and various metadata ops)
 * - Valid read sizes (non-zero length, meets minimum size requirements)
 * - Single chunk constraints for erasure coded pools
 *
 * @param op The operation to validate
 * @param pi Pool information
 * @param is_erasure Whether the pool is erasure coded
 * @param replica_min_read_size Minimum read size for replica pools
 * @param cct CephContext for logging
 * @param[out] has_primary_ops Set to true if primary-only ops are found
 * @param[out] single_direct_op Set to true if op can be sent directly to single OSD
 * @return true if a suitable read operation was found, false otherwise
 */
// 检查复合操作中是否有可拆的读，同时判断能否让单个目标完成全部指令。
bool validate_operations(Objecter::Op *op, const pg_pool_t *pi, bool is_erasure,
                        uint64_t replica_min_read_size, CephContext *cct,
                        bool &has_primary_ops, bool &single_direct_op) {
  // 至少一条数据读达到条件才允许进入后续规划。
  bool suitable_read_found = false;

  // 保存首个单块读的原始分片号，供其余读取对照。
  std::optional<raw_shard_id_t> target_shard;

  // 任一指令不受支持都要让整个父请求走常规路径。
  for (auto &o : op->ops) {
    switch (o.op.op) {
      case CEPH_OSD_OP_READ:
      case CEPH_OSD_OP_SPARSE_READ: {
        // 普通读与稀疏读共用字节范围检查。
        uint64_t length = o.op.extent.length;
        // 零表示读取整个对象，缺少对象大小就不能预先规划切片。
        if (length == 0) {
          // length of zero actually means "the whole object". This code cannot
          // know the size of the object efficiently, so reject the op.
          ldout(cct, DBG_LVL) << __func__ << " REJECT: Zero length read" << dendl;
          return false;
        }
        // EC 接受显式非空范围，副本读需达到总长度门槛。
        if ((is_erasure && length > 0) ||
            (!is_erasure && length >= replica_min_read_size)) {
          suitable_read_found = true;
        }
        // 一旦发现跨块或跨分片读取，后续指令不再尝试恢复单目标资格。
        if (single_direct_op) {
          // 计算当前范围是否完整落在一个数据块内。
          std::optional<raw_shard_id_t> read_shard
            = containing_shard(pi, o.op.extent.offset, length);
          // 第一次成功定位后固定候选分片。
          if (!target_shard && read_shard) {
            target_shard = read_shard;
          }
          // 后续每条读都必须落在同一原始分片才可复用父请求。
          single_direct_op = read_shard.has_value() && read_shard == target_shard;
        }
        break;
      }
      case CEPH_OSD_OP_GETXATTRS:
      case CEPH_OSD_OP_CHECKSUM:
      case CEPH_OSD_OP_GETXATTR:
      case CEPH_OSD_OP_STAT:
      case CEPH_OSD_OP_CMPXATTR:
      case CEPH_OSD_OP_CALL: {
        // 这些操作允许随读透传，但会限制单目标直读的选择。
        has_primary_ops = true;
        break; // Do not block validate.
      }
      default: {
        ldout(cct, DBG_LVL) << __func__ << " REJECT: unsupported op" << dendl;
        // 未列入支持范围的操作不能只拆其中的读。
        return false;
      }
    }
  }

  // 带主目标职责时还要收紧单目标候选条件。
  if (single_direct_op && has_primary_ops) {
    // 此处仅按原始零号分片初筛，选区后还会核对实际主分片。
    single_direct_op = target_shard == raw_shard_id_t(0);
  }

  // 单有透传操作不构成可拆分的数据读。
  return suitable_read_found;
}

/**
 * Validate if an operation is eligible for split operation optimization.
 *
 * This function performs a multi-stage validation to determine if an operation
 * can be split across multiple OSDs for improved read performance:
 * 1. Validates operation flags (BALANCE_READS required, no WRITE flag)
 * 2. For replicated pools, rejects if min_split_replica_read_size is 0 (splitting disabled)
 * 3. Validates operation types and read size constraints
 *
 * @param op The operation to validate
 * @param objecter Objecter instance for configuration access
 * @param pi Pool information
 * @param cct CephContext for logging
 * @return A tuple of bools: {suitable_read_found, single_direct_op, has_primary_ops}
 *         - suitable_read_found: true if operation contains valid read(s)
 *         - single_direct_op: true if operation can be sent to single OSD
 *         - has_primary_ops: true if operation holds ops only the primary may run
 */
// 同时返回拆分资格、单目标可能性和主目标约束。
std::tuple<bool, bool, bool> validate(Objecter::Op *op, Objecter &objecter,
                                      const pg_pool_t *pi, CephContext *cct) {
  // 池类型决定按块检查还是按副本读门槛检查。
  bool is_erasure = pi->is_erasure();

  // Validate flags
  // 先排除没有分布读取意图或与池能力冲突的请求。
  if (!SplitOp::validate_flags(pi, op->target.flags, cct)) {
    return {false, false, false};
  }

  // Initialize state for operation validation
  // 请求对象版本输出也会约束单目标直读。
  bool has_primary_ops = nullptr != op->objver;
  // 只有 EC 路径尝试按单个数据块直接定位。
  bool single_direct_op = is_erasure;

  // 取得每个副本切片的最小目标长度，单位为字节。
  uint64_t replica_min_shard_read_size = objecter.get_min_split_replica_read_size();

  // 零配置只关闭副本拆分，不影响 EC。
  if (!is_erasure && replica_min_shard_read_size == 0) {
    ldout(cct, DBG_LVL) << __func__ << " REJECT: splitting disabled (min_split_replica_read_size=0)" << dendl;
    return {false, false, false};
  }

  // 至少要有一条读能容纳两个最小切片。
  uint64_t replica_min_read_size = replica_min_shard_read_size * kReplicaMinShardReads;

  // Validate operations and read sizes
  // 逐条检查指令，同时收紧单目标条件并收集透传需求。
  bool suitable_read_found = validate_operations(op, pi, is_erasure,
                                                 replica_min_read_size, cct,
                                                 has_primary_ops, single_direct_op);

  // 调用方可分别决定拒绝、复用原请求或创建子读。
  return {suitable_read_found, single_direct_op, has_primary_ops};
}

void debug_op_summary(const std::string &str, Objecter::Op *op, CephContext *cct) {
  auto &target = op->target;
  ldout(cct, DBG_LVL) << str
    << " object_id=" << target.base_oid
    << " tid=" << op->tid
    << " pool=" << target.base_oloc.pool
    << " pgid=" << target.actual_pgid
    << " osd=" << target.osd
    << " force_osd=" << ((target.flags & CEPH_OSD_FLAG_FORCE_OSD) != 0)
    << " balance_reads=" << ((target.flags & CEPH_OSD_FLAG_BALANCE_READS) != 0)
    << " localize_reads=" << ((target.flags & CEPH_OSD_FLAG_LOCALIZE_READS) != 0)
    << " ops.size()=" << op->ops.size()
    << " needs_version=" << (op->objver?"true":"false");

  for (auto && o : op->ops) {
    *_dout << " op_code=" << ceph_osd_op_name(o.op.op);
    switch (o.op.op) {
      case CEPH_OSD_OP_READ:
      case CEPH_OSD_OP_SPARSE_READ: {
        *_dout << "(" << o.op.extent.offset << "~" << o.op.extent.length << ")";
        break;
      }
      default:
      break;
    }
  }
  *_dout << dendl;
}
}

#ifdef UNIT_TESTS_BUILT
bool test_validate_operations(Objecter::Op *op, const pg_pool_t *pi,
                              bool is_erasure, uint64_t replica_min_read_size,
                              CephContext *cct, bool &has_primary_ops,
                              bool &single_direct_op) {
  return validate_operations(op, pi, is_erasure, replica_min_read_size, cct,
                             has_primary_ops, single_direct_op);
}
#endif

/**
 * @brief Prepare a single-chunk operation for direct execution.
 *
 * When an operation can be satisfied by reading from a single OSD (e.g.,
 * single chunk in EC pool), configures the operation for direct execution
 * without splitting. Sets EC_DIRECT_READ and FORCE_OSD flags and updates
 * the target OSD and shard ID.
 *
 * This optimization avoids split operation overhead when data can be
 * retrieved from a single shard.
 *
 * An operation that holds ops only the primary may run is left to go to the
 * primary unless the read's shard is the primary's.
 *
 * @param op Operation to prepare
 * @param objecter Objecter instance
 * @param cct CephContext for logging
 * @param has_primary_ops Operation holds ops only the primary may run
 */
// 单分片读复用父请求，仅在满足实际主分片约束时固定目标。
void SplitOp::prepare_single_op(Objecter::Op *op, Objecter &objecter,
                                CephContext *cct, bool has_primary_ops) {
  auto &target = op->target;
  // 先填充实际 PG 和 acting 集合，再按路由后的池布局选块。
  objecter._calc_target(&op->target, op->snapid, true);
  // 迁移后的目标池可能与初始池不同。
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.target_oloc.pool);
  ceph_assert(pi);

  // 用数据分片数计算一个 EC 块所占的字节。
  uint64_t data_chunk_count = pi->get_ec_data_shard_count();
  uint32_t chunk_size = pi->get_stripe_width() / data_chunk_count;

  // Find the first read to work out where the IO goes.
  // 跳过透传操作，首个数据读提供选取目标的位置。
  for (auto o : op->ops) {
    // 普通和稀疏数据读使用相同的分片映射。
    if (o.op.op == CEPH_OSD_OP_SPARSE_READ ||
        o.op.op == CEPH_OSD_OP_READ) {
      // 按首字节所在块号计算条带内位置。
      raw_shard_id_t raw_shard((o.op.extent.offset) / chunk_size % data_chunk_count);
      // 应用池定义的分片顺序。
      shard_id_t shard = pi->get_shard(raw_shard);
      // 只有布局能映射该块时才进一步选区。
      if (shard != shard_id_t::NO_SHARD) {
        std::optional<int> local_zone;
        // 将本地化偏好和实际成员可用性一起纳入选择。
        shard = ECSplitOp::choose_read_shard(
            objecter, cct, target,
            (target.flags & CEPH_OSD_FLAG_LOCALIZE_READS) != 0, shard,
            local_zone);
      }
      // 需要主目标时必须命中实际主分片，否则保留常规路由。
      if (shard != shard_id_t::NO_SHARD &&
          (!has_primary_ops || shard == target.actual_pgid.shard)) {
        // 标明由指定的 EC 分片直接处理原范围。
        op->target.flags |= CEPH_OSD_FLAG_EC_DIRECT_READ;
        // 固定选出的 OSD，供下层识别预先计算的路由。
        op->target.flags |= CEPH_OSD_FLAG_FORCE_OSD;
        // 用绝对位置取 OSD 编号并同步更新 PG 的分片字段。
        target.osd = target.acting[(int)shard];
        target.actual_pgid.reset_shard(shard);
        // 记录本次是否读了主 OSD 以外的成员。
        target.used_replica = (target.acting_primary != target.osd);
      }
      // 首个数据读已决定目标，不再让后续指令改写它。
      break;
    }
  }
  debug_op_summary("reuse_op:", op, cct);
}

/**
 * Create and initialize a split operation for parallel reads.
 *
 * This function implements the abort flag pattern to efficiently handle
 * validation and creation failures:
 *
 * STAGE 1: Cheap validation tests (lines 643-666)
 * - Check pool exists
 * - Check split reads are enabled
 * - Validate operation types and parameters
 * - Return false immediately if validation fails (no split op created)
 *
 * STAGE 2: Create split op object (lines 668-674)
 * - Allocate ECSplitOp or ReplicaSplitOp based on pool type
 * - Constructor may detect issues and set abort flag
 *
 * STAGE 3: Check abort after construction (lines 676-679)
 * - If abort is set during construction, discard split op and return false
 * - This catches issues that can only be detected during object creation
 *
 * STAGE 4: Initialize sub-operations (lines 681-690)
 * - Call init() for each operation in the request
 * - init_read() may set abort if OSDs are missing or state is invalid
 * - Break early if abort is detected to avoid unnecessary work
 *
 * STAGE 5: Final abort check (lines 692-695)
 * - If abort was set during initialization, discard split op and return false
 * - Allows fallback to normal (non-split) operation path
 *
 * STAGE 6: Send operations (lines 697-747)
 * - Only reached if abort=false, meaning split op is valid
 * - complete() will only run for these successfully sent operations
 *
 * @return true if split op was created and sent, false to use normal operation
 */
// 在 Objecter 提交阶段决定是否接管原请求，尚未接管时返回假。
bool SplitOp::create(Objecter::Op *op, Objecter &objecter,
  shunique_lock<ceph::shared_mutex>& sul, CephContext *cct) {

  auto &target = op->target;
  // 先在调用者持有的 Objecter 映射锁下检查初始池。
  const pg_pool_t *pi = objecter.osdmap->get_pg_pool(target.base_oloc.pool);

  // STAGE 1: Cheap validation tests run first before creating split op
  // 池不存在时由常规提交路径处理映射更新或报错。
  if (!pi) {
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: No Pool" << dendl;
    return false;
  }

  debug_op_summary("orig_op:", op, cct);

  // Reject if the pool has the EIO flag set, so that the op reaches
  // _op_submit() and is failed there.  Splitting would send sub-ops that
  // _op_submit() fails and frees immediately, and a single-op direct read
  // would skip _op_submit()'s _calc_target(), and with it the EIO check.
  // 池已标记输入输出错误时保留常规提交的失败收尾。
  if (pi->has_flag(pg_pool_t::FLAG_EIO)) {
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: pool EIO" << dendl;
    return false;
  }

  // Reject if the operation is a snapshot operation
  // 只优化当前版本且未携带写快照上下文的请求。
  if (op->snapid != CEPH_NOSNAP || !op->snapc.empty()) {
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: snapshot operation" << dendl;
    return false;
  }

  // A pool migration routes the op to either pool of the migration, which
  // may differ in layout: plan the read for the pool it is routed to.
  // 迁移中的原池与实际服务池可能有不同条带布局。
  if (pi->is_migrating()) {
    // 复制目标结构供路由计算，避免提前改写父请求。
    auto routed = target;
    // 试算时清除负载均衡标志，先确定实际服务池。
    routed.flags &= ~CEPH_OSD_FLAG_BALANCE_READS;
    // 调用与普通请求相同的映射逻辑确定迁移路由。
    objecter._calc_target(&routed, op->snapid);
    // 后续能力和布局检查改用路由池。
    pi = objecter.osdmap->get_pg_pool(routed.target_oloc.pool);
    // 无法解析实际池或没有目标时不建立子请求。
    if (!pi || routed.osd < 0) {
      ldout(cct, DBG_LVL) << __func__ << " REJECT: no OSD in the routed pool"
                          << dendl;
      return false;
    }
  }

  // Reject if direct reads not supported by profile.
  // 池必须显式启用客户端拆分读。
  if (!pi->has_flag(pg_pool_t::FLAG_CLIENT_SPLIT_READS)) {
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: split reads off" << dendl;
    return false;
  }

  // Reject if pool does not support non-primary reads.
  // 池不允许非主读时不能将数据分给其他成员。
  if (!pi->allows_nonprimary_reads()) {
    ldout(cct, DBG_LVL) << __func__ <<" REJECT: non-primary reads not supported for split ops" << dendl;
    return false;
  }

  // 合并检查标志、读范围、指令种类和单分片限制。
  auto [validated, single_op, has_primary_ops] = validate(op, objecter, pi, cct);

  // 不符合条件时原请求继续由 Objecter 提交。
  if (!validated) {
    return false;
  }

  // 已能定位单目标时无需分配共享汇合状态。
  if (single_op) {
    ldout(cct, DBG_LVL) << __func__ <<" reusing original op " << dendl;
    // 尝试就地设置直接读目标，调用者仍负责发送。
    prepare_single_op(op, objecter, cct, has_primary_ops);
    // 返回假也可能已选好直读分片，只表示没有另发子请求。
    return false;
  }

  // STAGE 2: Create split op object (may set abort during construction)
  // 创建者在整个提交循环中保留共享引用，防止回调提前触发析构。
  std::shared_ptr<SplitOp> split_read;

  // 纠删码池按数据分片规划，副本池按连续字节范围规划。
  if (pi->is_erasure()) {
    // 将池大小和本地化标志交给 EC 分片选择逻辑。
    split_read = std::make_shared<ECSplitOp>(op, objecter, cct, pi->size, (target.flags & CEPH_OSD_FLAG_LOCALIZE_READS) != 0);
  } else {
    // 副本方案稍后按可用成员数限制切片数量。
    split_read = std::make_shared<ReplicaSplitOp>(op, objecter, cct, pi->size,
      (target.flags & CEPH_OSD_FLAG_LOCALIZE_READS) != 0);
  }

  // STAGE 3: Check if abort was set during construction
  // 构造阶段已放弃时不再计算目标，析构也会跳过完成。
  if (split_read->abort) {
    ldout(cct, DBG_LVL) << __func__ <<" ABORTED 1" << dendl;
    return false;
  }

  // Populate the target, to extract the acting set from it. _calc_target()
  // short-circuits once pgid is set.
  // 保存原目标，后续建表失败时还原请求标志和路由。
  const auto saved_target = target;
  // 清除父请求的均衡读标志，避免先随机选出副本。
  target.flags &= ~CEPH_OSD_FLAG_BALANCE_READS;
  // 获取用于选择参考目标的实际 PG 和成员列表。
  objecter._calc_target(&op->target, op->snapid, true);

  // Initialize reference_sub_read now that acting set is populated
  // EC 定位主分片，副本池筛选成员并选择参考位置。
  split_read->init_reference_sub_read();

  // 未设置参考键时不能继续登记透传与版本查询。
  if (split_read->reference_sub_read_key == -1) {
    split_read->abort = true;
  }

  // 参考选择失败时还没有发出任何子读。
  if (split_read->abort) {
    ldout(cct, DBG_LVL) << __func__ <<" ABORTED after init_reference_sub_read" << dendl;
    // 恢复进入规划前的目标，允许常规路径重新计算。
    target = saved_target;
    return false;
  }

  // 在分配数据读前选协议，旧协议可能额外需要主分片。
  split_read->strategy =
    internal_version_strategy(*objecter.osdmap, target.acting);

  // STAGE 4: Initialize sub-operations (may set abort if problems detected)
  // 按父指令原顺序构造各目标的复合操作。
  for (unsigned i = 0; i < op->ops.size(); ++i) {
    // 传入原指令下标，回包时用它查找对应结果。
    split_read->init(op->ops[i], i, single_op);
    // 任一条指令无法映射就停止，不发送不完整的方案。
    if (split_read->abort) {
      break;
    }
  }

  // 数据目标确定后才能判断是否还缺少版本来源。
  if (!split_read->abort) {
    // 为调用者要求的对象版本指定唯一返回者。
    split_read->init_version_sub_read();
  }

  // STAGE 5: Final abort check - discard split op if problems were detected
  // 子读规划失败时废弃整组未发送操作。
  if (split_read->abort) {
    ldout(cct, DBG_LVL) << __func__ <<" ABORTED 2" << dendl;
    // 恢复原目标，避免把中间计算结果带入常规提交。
    target = saved_target;
    return false;
  }

  // Ideally, the validate should detect any single-op read. However, if that
  // fails, then this will catch the cases (albeit less efficiently).
  // 最终只有一个目标时不值得建立多请求汇合。
  if (split_read->sub_reads.size() <= 1) {
    ldout(cct, DBG_LVL) << __func__ <<" reusing original op - inefficient" << dendl;
    // 先撤回为拆分做的路由改变。
    target = saved_target;
    // 重新尝试在父请求上设置单分片直读。
    prepare_single_op(op, objecter, cct, has_primary_ops);
    // 临时方案即将析构，必须阻止它完成仍要提交的父请求。
    split_read->abort = true; // Required for destructor.
    return false;
  }

  // 在专用会话锁内登记父请求、超时和在途计数，供取消与完成查找。
  objecter.add_op_to_splitop_session(op);

  // 参与者集合已固定，现在为每个目标附加版本检查。
  split_read->protect_torn_reads();


  // 父请求保存所有子事务编号，取消时 Objecter 按此列表逐个撤销。
  op->split_op_tids = std::make_unique<std::vector<ceph_tid_t>>(split_read->sub_reads.size());
  auto &tids = *op->split_op_tids;

  // 事务编号向量按提交顺序紧密排列，无需按稀疏的 acting 下标分配。
  int i=0;

  // We are committed to doing a split read. Any re-attempts should not be either
  // split or balanced.
  // 每个绝对目标只提交一次，内部可包含多条父指令。
  for (auto && [index, sub_read] : split_read->sub_reads) {
    // 每个回调持有共享引用，写入结果后释放自己的引用。
    auto fin = new Finisher(split_read, sub_read); // Self-destructs when called.

    // 默认不让子请求写父请求的对象版本。
    version_t *objver = nullptr;
    // 只把用户版本地址交给预选目标，避免并行覆盖。
    if (index == split_read->version_sub_read_key) {
      objver = split_read->orig_op->objver;
    }

    // 用父对象标识和该目标的复合读构造独立请求，结果由各指令接收。
    auto sub_op = objecter.prepare_read_op(
      target.base_oid, target.base_oloc, split_read->sub_reads.at(index).rd, op->snapid,
      nullptr, split_read->flags, -1, fin, objver);

    auto &st = sub_op->target;
    // 继承已解析的路由，再覆盖与本目标有关的字段。
    st = target; // Target can start off in same state as parent.
    // 固定规划选中的 OSD，保持切片与应答槽位对应。
    st.flags |= CEPH_OSD_FLAG_FORCE_OSD;
    // 让子请求上报临时失败，由父请求统一重提。
    st.flags |= CEPH_OSD_FLAG_FAIL_ON_EAGAIN;
    // EC 需要指定数据分片，副本池沿用均衡读标志。
    if (pi->is_erasure()) {
      // 标记请求只由目标 EC 分片处理。
      st.flags |= CEPH_OSD_FLAG_EC_DIRECT_READ;
      // 在实际 PG 中写入包含区域偏移的分片号。
      st.actual_pgid.reset_shard(shard_id_t(sub_read.abs_shard));
    } else {
      // 副本子请求允许发送到已选定的非主成员。
      st.flags |= CEPH_OSD_FLAG_BALANCE_READS;
    }
    // 以绝对位置从 acting 取实际 OSD 编号。
    st.osd = st.acting[(int)sub_read.abs_shard];

    // 记录是否使用了非主成员，供 Objecter 统计和后续路由使用。
    st.used_replica = (st.acting_primary != st.osd);

    // 沿用调用者的锁直接提交并写回子事务号，跳过再次拆分。
    objecter._op_submit(sub_op, sul, &tids[i++]);

    debug_op_summary("sent_op", sub_op, cct);
  }

  // 成功接管的父请求必须有子读负责触发完成。
  ceph_assert(split_read->sub_reads.size() > 0);

  ldout(cct, DBG_LVL) << __func__ << " object_id=" << target.base_oid
    << " assigned parent tid=" << op->tid << dendl;

  // 返回真后调用者仅取父事务号，不再重复发送父请求。
  return true;
}

// 标志检查只决定能否尝试拆分，具体范围仍需另行验证。
bool SplitOp::validate_flags(const pg_pool_t *pi, int flags, CephContext *cct) {
  // Only a multi-zone pool splits a localized read; other localized reads go
  // to the nearest replica, chosen by _calc_target().
  // 单独请求就近读时只有多区布局允许拆分。
  bool localize = (flags & CEPH_OSD_FLAG_LOCALIZE_READS) &&
                  pi->get_num_zones() > 1;
  // 既未要求均衡读又不符合多区就近读条件时保留常规选路。
  if (!(flags & CEPH_OSD_FLAG_BALANCE_READS) && !localize) {
    ldout(cct, DBG_LVL) << __func__ << " REJECT: Neither BALANCE_READS nor "
                        << "multi-zone LOCALIZE_READS set" << dendl;
    return false;
  }

  // We really should not have a WRITE flagged as balanced read, but out of
  // paranoia ignore it.
  // 即使同时标记了均衡读也不得拆分写请求。
  if (flags & CEPH_OSD_FLAG_WRITE) {
    ldout(cct, DBG_LVL) << __func__ << " REJECT: Flagged as write!" << dendl;
    return false;
  }

  // Crimson 的 EC 池不支持这里所需的直接分片读。
  if (pi->is_erasure() && pi->has_flag(pg_pool_t::FLAG_CRIMSON)) {
    ldout(cct, DBG_LVL) << __func__ <<" ABORT: Crimson doesn't support"
                                      " EC direct reads" << dendl;
    return false;
  }

  // 标志满足要求后交由操作级检查继续筛选。
  return true;
}


#undef dout_prefix
#define dout_prefix *_dout << messenger->get_myname() << ".objecter "
