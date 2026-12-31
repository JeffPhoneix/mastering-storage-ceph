// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab
#include <algorithm>
#include <set>
#include <ranges>

#include "include/utime.h"
#include "common/Clock.h"
#include "common/ceph_time.h"
#include "osd/osd_types_fmt.h"

#include "crimson/common/log.h"
#include "crimson/osd/scrub/scrub_validator.h"
#include "osd/ECUtil.h"
#include "osd/ECUtilL.h"

SET_SUBSYS(osd);

namespace crimson::osd::scrub {

// 完整对象标识含快照号，同一对象的头和克隆各占一项。
using object_set_t = std::set<hobject_t>;
// 合并所有分片的对象名，才能发现仅存在于副本上的对象。
object_set_t get_object_set(const scrub_map_set_t &in)
{
  object_set_t ret;
  // 每份表都贡献键，不能只从主分片枚举。
  for (const auto& [from, map] : in) {
    // 只复制对象标识，由有序集合合并重复项，扫描内容仍留在各自表中。
    std::transform(map.objects.begin(), map.objects.end(),
                   std::inserter(ret, ret.end()),
                   [](const auto& i) { return i.first; });
  }
  return ret;
}

// 区分快照属性不存在和已有字节无法解码两种故障。
enum class snapset_status_t {
  // 初始状态也用于无需检查快照属性的克隆。
  OK,
  // 头对象可访问但没有快照属性。
  MISSING,
  // 属性存在，解码时遇到损坏或截断的内容。
  CORRUPTED
};

// 保存单个 PG 分片对当前对象的观测，供选源和逐副本对照共用。
struct shard_evaluation_t {
  // 错误报告据此还原来源 OSD 和分片号。
  pg_shard_t source;
  // 汇集本地错误位、扫描属性以及随后比较发现的分片错误。
  shard_info_wrapper shard_info;

  // 缺失或解码失败时不提供可供选源的对象信息。
  std::optional<object_info_t> object_info;
  // 仅头对象尝试解码快照集合。
  std::optional<SnapSet> snapset;
  // 可选值为空时还要靠状态区分未检查、缺失和损坏。
  snapset_status_t snapset_status{snapset_status_t::OK};
  // 保留原始属性，构造快照报告时可复用其编码。
  ceph::buffer::list snapset_bl;  // Raw snapset buffer for error reporting
  // 预留纠删码分片的哈希元数据。
  std::optional<ECLegacy::ECUtilL::HashInfo> hinfo;

  // 本分片扫描所得的对象映射键数，未取到时为零。
  size_t omap_keys{0};
  // 映射值的总字节数，与对象数据长度分开统计。
  size_t omap_bytes{0};

  // 排序只看分片错误，跨分片的对象错误另行合并。
  bool has_errors() const {
    return shard_info.has_errors();
  }

  // 主副本身份来自扫描表的来源，与是否最终选中无关。
  bool is_primary() const {
    return shard_info.primary;
  }

  // 升序排列使无错分片靠后，同等条件下主分片靠后，供兜底选择。
  std::weak_ordering operator<=>(const shard_evaluation_t &rhs) const {
    return std::make_tuple(!has_errors(), is_primary()) <=>
      std::make_tuple(!rhs.has_errors(), rhs.is_primary());
  }
};
// 将一份扫描记录转换成可比较的分片结果，空指针表示表里没有该对象。
shard_evaluation_t evaluate_object_shard(
  const chunk_validation_policy_t &policy,
  const hobject_t &oid,
  pg_shard_t from,
  const ScrubMap::object *maybe_obj)
{
  shard_evaluation_t ret;
  // 即使对象缺失也要保留来源，才能把故障归到正确的副本。
  ret.source = from;
  // 在所有早退之前标记主分片，缺失的主副本也可识别。
  if (from == policy.primary) {
    ret.shard_info.primary = true;
  }

  // 已收齐扫描表，查无该键就只报对象缺失。
  if (!maybe_obj) {
    ret.shard_info.set_missing();
    // 没有属性可读，不能再派生对象信息缺失等错误。
    return ret;
  }

  // impossible since chunky scrub was introduced
  // 分块扫描通过缺键表达不存在，不接受负记录。
  ceph_assert(!maybe_obj->negative);

  auto &obj = *maybe_obj;
  /* We are ignoring ScrubMap::object::large_omap_object*, object_omap_* is all the
   * info we need */
  // 保存实测键数和字节数，稍后统一按策略判断是否超限。
  ret.omap_keys = obj.object_omap_keys;
  ret.omap_bytes = obj.object_omap_bytes;

  // 先复制扫描属性和摘要，再按访问失败情况撤销无效摘要。
  ret.shard_info.set_object(obj);

  // 将扫描阶段发现的纠删码哈希异常保留到分片报告。
  if (obj.ec_hash_mismatch) {
    ret.shard_info.set_ec_hash_mismatch();
  }

  // 分片长度校验失败有独立错误位。
  if (obj.ec_size_mismatch) {
    ret.shard_info.set_ec_size_mismatch();
  }

  // 数据读取失败仍可检查已取得的属性。
  if (obj.read_error) {
    ret.shard_info.set_read_error();
    // A read error means data/omap were not actually read; clear any digest
    // fields that set_object() may have copied from the ScrubMap so they are
    // not emitted in the JSON output (matches classic OSD behaviour where
    // digest_present stays false when the read fails).
    // 同时撤销两种摘要的有效标志，避免把未读出的值当成实测值。
    ret.shard_info.data_digest_present = false;
    ret.shard_info.omap_digest_present = false;
  }

  // 无法取得对象状态时无法判断哪些属性确实缺失。
  if (obj.stat_error) {
    ret.shard_info.set_stat_error();
    // Classic OSD stops processing a shard once stat_error is set.
    // Return early to avoid spuriously setting info_missing on top of it.
    // Also clear any digest fields copied by set_object() — a stat_error
    // means the object was not accessible so the digests are meaningless
    // and must not appear in the JSON output.
    // 清除摘要标志后立即结束本分片检查。
    ret.shard_info.data_digest_present = false;
    ret.shard_info.omap_digest_present = false;
    return ret;
  }

  {
    // 从本分片属性中取得对象信息，后续以其中的版本和长度选源、验长。
    auto xiter = obj.attrs.find(OI_ATTR);
    // 找不到属性时记录缺失，与编码损坏分开上报。
    if (xiter == obj.attrs.end()) {
      ret.shard_info.set_info_missing();
    } else {
      // 先在结果中构造解码目标，成功后直接供选源使用。
      ret.object_info = object_info_t{};
      try {
        auto bliter = xiter->second.cbegin();
        // 按属性的原始编码恢复对象信息。
        ::decode(*(ret.object_info), bliter);
      } catch (...) {
        // 解码异常只淘汰本份对象信息，不能留下部分解码的版本参与比较。
        ret.shard_info.set_info_corrupted();
        ret.object_info = std::nullopt;
      }
    }
  }

  // 保存盘上字节数，即使没有可读的对象信息也可用于报告。
  ret.shard_info.size = obj.size;
  // 先对照本分片自己的逻辑长度，跨副本长度差异留到选源后检查。
  if (ret.object_info &&
      obj.size != policy.logical_to_ondisk_size(ret.object_info->size)) {
    // OBJ_SIZE_INFO_MISMATCH: this shard's physical size doesn't match its own OI size.
    // SIZE_MISMATCH_INFO is only set during cross-shard comparison (when the
    // candidate's physical size differs from the auth's physical size).
    ret.shard_info.set_obj_size_info_mismatch();
  }

  // 克隆的快照关系由头对象描述，不能要求每个克隆都带此属性。
  if (oid.is_head()) {
    auto xiter = obj.attrs.find(SS_ATTR);
    // 缺属性时同时保留快照分类和影响选源的分片错误位。
    if (xiter == obj.attrs.end()) {
      ret.snapset = std::nullopt;
      ret.snapset_status = snapset_status_t::MISSING;
      // Propagate snapset errors into shard_info so evaluate_object() can
      // detect them via has_errors() and include this object in object_errors.
      ret.shard_info.set_snapset_missing();
    } else {
      ret.snapset = SnapSet{};
      // 解码前留存编码，避免异常时丢失输入。
      ret.snapset_bl = xiter->second;  // Store raw buffer for error reporting
      try {
        auto bliter = xiter->second.cbegin();
        // 成功解码才有可用于比对克隆清单的快照集合。
        ::decode(*(ret.snapset), bliter);
        ret.snapset_status = snapset_status_t::OK;
      // 格式非法时撤销部分结果，保留损坏标志。
      } catch (const ceph::buffer::malformed_input&) {
        ret.snapset = std::nullopt;
        ret.snapset_status = snapset_status_t::CORRUPTED;
        ret.shard_info.set_snapset_corrupted();
      // 缓冲区读取失败同样按损坏处理，不能降级成属性不存在。
      } catch (const ceph::buffer::error&) {
        ret.snapset = std::nullopt;
        ret.snapset_status = snapset_status_t::CORRUPTED;
        ret.shard_info.set_snapset_corrupted();
      }
    }
  }

  // 当前策略关闭纠删码分支，以下只描述启用时的属性检查。
  if (policy.is_ec()) {
    auto xiter = obj.attrs.find(ECLegacy::ECUtilL::get_hinfo_key());
    // 缺少哈希信息时不能用默认值代替。
    if (xiter == obj.attrs.end()) {
      ret.shard_info.set_hinfo_missing();
    } else {
      ret.hinfo = ECLegacy::ECUtilL::HashInfo{};
      try {
	auto bliter = xiter->second.cbegin();
	// 从该分片的扩展属性恢复哈希信息。
	decode(*(ret.hinfo), bliter);
      } catch (...) {
	// 解码失败时标错并移除不可用的哈希信息。
	ret.shard_info.set_hinfo_corrupted();
	ret.hinfo = std::nullopt;
      }
    }
  }

  return ret;
}

// 返回对象级差异，同时把能定位到候选分片的问题写入候选报告。
librados::obj_err_t compare_candidate_to_authoritative(
  const chunk_validation_policy_t &policy,
  const hobject_t &oid,
  const shard_evaluation_t &auth,
  shard_evaluation_t &cand)
{
  LOG_PREFIX(compare_candidate_to_authoritative);
  using namespace librados;
  obj_err_t ret;

  // If candidate is missing, has a stat error, or has a read error, most
  // cross-shard comparisons are meaningless because the shard-level error bit(s)
  // already capture the problem. A missing shard itself is counted via the
  // shard-error path, so do not also synthesize an object-level SIZE_MISMATCH
  // here; classic scrub_backend.cc counts the missing shard but not an extra
  // object-level size mismatch for that case.
  // 缺失已在分片层记录，不能拿默认长度和权威副本比较。
  if (cand.shard_info.has_shard_missing()) {
    return ret;
  }
  // 状态或读取失败时跳过整轮对照，包括属性与摘要。
  if (cand.shard_info.has_stat_error() ||
      cand.shard_info.has_read_error()) {
    return ret;
  }

  const auto &auth_si = auth.shard_info;
  auto &cand_si = cand.shard_info;

  // 这里直接比较两份扫描记录的数据摘要字段，不检查有效标志。
  if (auth_si.data_digest != cand_si.data_digest) {
    ret.errors |= obj_err_t::DATA_DIGEST_MISMATCH;
  }

  // 映射摘要不同单独置位，可与数据摘要错误并存。
  if (auth_si.omap_digest != cand_si.omap_digest) {
    ret.errors |= obj_err_t::OMAP_DIGEST_MISMATCH;
  }

  // data_digest_mismatch_info / omap_digest_mismatch_info: the candidate's
  // freshly-computed digest differs from the authoritative OI's recorded digest.
  // This matches classic scrub_backend.cc compare_obj_details() lines 1529-1549:
  //   if (auth_oi.is_data_digest() && candidate.digest_present &&
  //       auth_oi.data_digest != candidate.digest)
  //     shard_result.set_data_digest_mismatch_info();
  // Note: we use auth OI (not the candidate's own OI) as the reference, so a
  // candidate whose own OI is stale but whose data is correct is not flagged.
  // 实测值和已存值的比较以权威对象信息为基准。
  if (auth.object_info) {
    // 只有候选测得数据摘要且权威记录也有摘要，才判定候选与记录不符。
    if (cand_si.data_digest_present &&
        auth.object_info->is_data_digest() &&
        auth.object_info->data_digest != cand_si.data_digest) {
      cand_si.set_data_digest_mismatch_info();
    }
    // 映射摘要独立检查两端是否可用。
    if (cand_si.omap_digest_present &&
        auth.object_info->is_omap_digest() &&
        auth.object_info->omap_digest != cand_si.omap_digest) {
      cand_si.set_omap_digest_mismatch_info();
    }
  }

  // Only compare OI attrs when the candidate has a valid, readable info.
  // If the candidate is missing or corrupted, there is nothing to compare and
  // reporting OBJECT_INFO_INCONSISTENCY would be spurious (the shard-level
  // error bits already capture the problem).  This matches classic
  // scrub_backend.cc which guards its OI comparison at line 1564:
  //   if (!shard_result.has_info_missing() && !shard_result.has_info_corrupted())
  // 候选对象信息已缺失或损坏时，保留原分片错误即可。
  if (!cand_si.has_info_missing() && !cand_si.has_info_corrupted()) {
    auto aiter = auth_si.attrs.find(OI_ATTR);
    // 权威副本必须能提供选源时已解码的对象属性。
    ceph_assert(aiter != auth_si.attrs.end());

    auto citer = cand_si.attrs.find(OI_ATTR);
    // 比较整段对象信息编码，即使版本相同也能发现其他字段不同。
    if (citer == cand_si.attrs.end() ||
        !aiter->second.contents_equal(citer->second)) {
      object_info_t auth_oi(aiter->second);
      object_info_t cand_oi(citer->second);
      DEBUG("inconsistent oi, auth: {}, cand: {}", auth_oi, cand_oi);
      ret.errors |= obj_err_t::OBJECT_INFO_INCONSISTENCY;
    }
  }

  // 仅头对象需要跨副本比较快照集合。
  if (oid.is_head()) {
    // Compare snapsets between shards for SNAPSET_INCONSISTENCY in object_errors
    // This is separate from snapshot validation which adds errors to snapset_errors
    bool auth_bad = (auth.snapset_status != snapset_status_t::OK);
    bool cand_bad = (cand.snapset_status != snapset_status_t::OK);

    // 两端状态都正常才检查编码差异，损坏和缺失已有分片错误位。
    if (!auth_bad && !cand_bad) {
      // Both successfully decoded - compare raw SS_ATTR contents
      auto aiter = auth_si.attrs.find(SS_ATTR);
      auto citer = cand_si.attrs.find(SS_ATTR);

      // 两端都有属性时按原始字节比较，避免只看克隆列表漏掉元数据差异。
      if (aiter != auth_si.attrs.end() && citer != cand_si.attrs.end()) {
        if (!aiter->second.contents_equal(citer->second)) {
          ret.errors |= obj_err_t::SNAPSET_INCONSISTENCY;
        }
      // 状态均正常却只有一端带属性时仍记录快照不一致。
      } else if ((aiter != auth_si.attrs.end()) != (citer != cand_si.attrs.end())) {
        // One has SS_ATTR, one doesn't (shouldn't happen if both decoded OK)
        ret.errors |= obj_err_t::SNAPSET_INCONSISTENCY;
      }
    }
    // If either side has missing/corrupted, the shard-level error is already
    // in cand.shard_info.errors and will surface via union_shards — no need
    // to set an additional object-level SNAPSET_INCONSISTENCY.
  }

  // 纠删码策略下还需核对哈希属性，当前副本池跳过。
  if (policy.is_ec()) {
    auto aiter = auth_si.attrs.find(ECLegacy::ECUtilL::get_hinfo_key());
    ceph_assert(aiter != auth_si.attrs.end());

    auto citer = cand_si.attrs.find(ECLegacy::ECUtilL::get_hinfo_key());
    // 候选缺失哈希属性或编码不同都归入对象级差异。
    if (citer == cand_si.attrs.end() ||
	!aiter->second.contents_equal(citer->second)) {
      ret.errors |= obj_err_t::HINFO_INCONSISTENCY;
    }
  }

  // 两份实测长度不等时，既标记整个对象，也标记候选分片。
  if (auth_si.size != cand_si.size) {
    ret.errors |= obj_err_t::SIZE_MISMATCH;
    // SIZE_MISMATCH_INFO: candidate's physical size differs from auth's physical size.
    cand_si.set_size_mismatch_info();
  }

  // "omap_header" is a seastore-specific xattr used internally to store the
  // omap header (seastore_types.h: OMAP_HEADER_XATTR_KEY).  Exclude it from
  // user-attr comparisons to avoid spurious ATTR_VALUE_MISMATCH when the omap
  // header differs between shards in a shallow scrub.
  // 排除有专门检查路径的内部属性，尤其是存储后端自行保存的映射头。
  auto is_sys_attr = [&policy](const auto &str) {
    return str == OI_ATTR || str == SS_ATTR ||
      str == "omap_header" ||
      (policy.is_ec() && str == ECLegacy::ECUtilL::get_hinfo_key());
  };
  // 从权威侧逐键查候选，分别识别缺名与同名异值。
  for (auto aiter = auth_si.attrs.begin(); aiter != auth_si.attrs.end(); ++aiter) {
    // 两个方向都要应用同一套内部属性过滤条件。
    if (is_sys_attr(aiter->first)) continue;

    auto citer = cand_si.attrs.find(aiter->first);
    // 缺键只报名称不同，空值属性仍属于存在的键。
    if (citer == cand_si.attrs.end()) {
      ret.errors |= obj_err_t::ATTR_NAME_MISMATCH;
    // 两边都有该键才比较完整内容。
    } else if (!aiter->second.contents_equal(citer->second)) {
      ret.errors |= obj_err_t::ATTR_VALUE_MISMATCH;
    }
  }
  // 反向查找候选独有的用户属性，发现一个就足以置位。
  if (std::any_of(
	cand_si.attrs.begin(), cand_si.attrs.end(),
	[&is_sys_attr, &auth_si](auto &p) {
	  return !is_sys_attr(p.first) &&
	    auth_si.attrs.find(p.first) == auth_si.attrs.end();
	})) {
    ret.errors |= obj_err_t::ATTR_NAME_MISMATCH;
  }

  // 调用方合并对象错误，候选上的分片错误已就地保存。
  return ret;
}

// 汇总同一对象的所有分片，供后续快照检查、统计和摘要补写复用。
struct object_evaluation_t {
  // 只有满足上报条件才构造对象错误，空值不代表每个分片都无错。
  std::optional<inconsistent_obj_wrapper> inconsistency;
  // 优先保留选中副本的对象信息，头对象还可单独找回可读副本。
  std::optional<object_info_t> object_info;
  // 供头对象核对克隆关系及计算克隆独占用量。
  std::optional<SnapSet> snapset;
  // 缺少可用集合时保留属性故障类别。
  snapset_status_t snapset_status{snapset_status_t::OK};
  // 与取用的快照集合配套保存其编码。
  ceph::buffer::list snapset_bl;  // Raw snapset buffer for error reporting
  // 记录选中或兜底分片的实测字节数，后续补取对象信息不会改写它。
  uint64_t size{0};  // Actual size from scrub map

  // 单个对象只取一份键数，不能按副本数累加。
  size_t omap_keys{0};
  // 同一份扫描中的映射值总字节数。
  size_t omap_bytes{0};

  // Digests from the authoritative shard's scan — used by validate_chunk
  // to populate chunk_result_t::missing_digest when they differ from oi.
  // 有效位决定能否使用数据摘要，不能用数值零判断。
  bool auth_data_digest_present{false};
  // 权威分片实测的数据摘要，区别于属性中保存的旧值。
  uint32_t auth_data_digest{0};
  // 独立记录映射摘要是否测得。
  bool auth_omap_digest_present{false};
  // 仅在有效位为真时用于补写或修复。
  uint32_t auth_omap_digest{0};

  // fix_digest path: set when in repair mode, all replicas agree on
  // the actual data digest, but the OI's recorded data_digest differs.
  // The OI is fixed in-place via missing_digest (no object push needed),
  // and the object is not counted as inconsistent.
  // Matches classic ScrubBackend::m_current_obj.fix_digest.
  // 只表示允许修正权威数据摘要，其他分片仍可能产生对象报告。
  bool fix_digest{false};
};
// 先逐份检查，再选比较基准，最后决定哪些分片错误需提升为对象报告。
object_evaluation_t evaluate_object(
  const chunk_validation_policy_t &policy,
  const hobject_t &hoid,
  const scrub_map_set_t &maps)
{
  // 只统计对象信息中已经标明有效的两种摘要，最多两项。
  auto digest_count = [](const object_info_t& oi) {
    return (oi.is_data_digest() ? 1 : 0) + (oi.is_omap_digest() ? 1 : 0);
  };

  // 至少要有一张表，排序后才有可供兜底的末项。
  ceph_assert(maps.size() > 0);
  // 每份扫描表对应一项，包括缺少当前对象的分片。
  using evaluation_vec_t = std::vector<shard_evaluation_t>;
  evaluation_vec_t shards;
  // 遍历同一范围的全部 PG 成员，保留各自的观察结果。
  std::transform(
    maps.begin(), maps.end(),
    std::inserter(shards, shards.end()),
    [&hoid, &policy](const auto &item) -> evaluation_vec_t::value_type {
      const auto &[shard, scrub_map] = item;
      // 用含快照号的键查找，头对象不能替代某个缺失的克隆。
      auto miter = scrub_map.objects.find(hoid);
      // 缺键仍传给单分片检查，使缺副本也进入后续报告。
      auto maybe_shard = miter == scrub_map.objects.end() ?
	nullptr : &(miter->second);
      // 在跨副本比较前先确定本地属性能否解码、长度是否自洽。
      return evaluate_object_shard(policy, hoid, shard, maybe_shard);
    });

  // 按错误状态和主副本身份排序，版本优先级由下一轮单独判断。
  std::sort(shards.begin(), shards.end());

  // 无合格候选时仍需一份记录提供实测长度等信息。
  auto &fallback_auth = shards.back();

  // Digest mismatches are checked after selecting the authoritative copy.
  // They must not make an otherwise valid shard ineligible as the source for
  // repair; classic scrub force-fixes the recorded digest in repair mode.
  // 屏蔽两类摘要与记录不符的错误，避免先排除可能只需改写摘要的副本。
  const auto has_auth_blocking_errors = [](const auto& shard_info) {
    constexpr uint64_t digest_errors =
      librados::err_t::DATA_DIGEST_MISMATCH_INFO |
      librados::err_t::OMAP_DIGEST_MISMATCH_INFO;
    // 掩码之外任一错误都会阻止该分片成为比较基准。
    return (shard_info.errors & ~digest_errors) != 0;
  };

  // Match classic scrub_backend::select_auth_object(): choose authoritative
  // shard among error-free candidates by highest object_info version, then by
  // digest richness as a tie-breaker.
  // 指针指向已排好序的容器元素，选源期间不再增删或重排。
  shard_evaluation_t* preferred_auth = nullptr;
  // 每轮保留目前最合适的一份，遍历顺序不能压过版本判断。
  for (auto& cand : shards) {
    // 有阻断错误或没有可读版本的候选均不能参选。
    if (has_auth_blocking_errors(cand.shard_info) ||
      !cand.object_info.has_value()) {
      continue;
    }
    // 首份合格记录建立比较基准。
    if (!preferred_auth) {
      preferred_auth = &cand;
      continue;
    }
    // 版本更新时无需再满足摘要数量或主副本条件。
    const bool newer_version =
      cand.object_info->version > preferred_auth->object_info->version;
    // 版本相同时优先选已有摘要较多的对象信息。
    const bool richer_digest =
      cand.object_info->version == preferred_auth->object_info->version &&
      digest_count(*cand.object_info) > digest_count(*preferred_auth->object_info);
    // 版本和摘要数均相同才优先使用主分片。
    const bool prefer_primary_on_full_tie =
      cand.object_info->version == preferred_auth->object_info->version &&
      digest_count(*cand.object_info) == digest_count(*preferred_auth->object_info) &&
      cand.is_primary() && !preferred_auth->is_primary();

    // 任一优先条件成立就替换当前最优项。
    if (newer_version || richer_digest || prefer_primary_on_full_tie) {
      preferred_auth = &cand;
    }
  }

  // 取兜底记录不意味着它已通过选源检查。
  auto& auth_eval = preferred_auth ? *preferred_auth : fallback_auth;

  object_evaluation_t ret;
  // 用本次对象标识归集所有比较错误。
  inconsistent_obj_wrapper iow{hoid};

  // Get actual size from authoritative shard
  // 即使跳过比较也给快照检查留下一份盘上长度。
  ret.size = auth_eval.shard_info.size;

  // Match classic behavior: only an error-free shard is eligible as
  // authoritative source. If no such shard exists, comparisons are skipped.
  // 含阻断错误的兜底项不能作为跨副本比较的依据。
  bool use_auth = !has_auth_blocking_errors(auth_eval.shard_info);
  // For head objects, if auth_eval doesn't have a snapset but another shard does,
  // we must still re-evaluate to pick the correct authority.
  // 此条件已要求允许比较，分支只重置同一布尔值，不会改选分片。
  if (hoid.is_head() && use_auth && !auth_eval.snapset.has_value() &&
      std::any_of(shards.begin(), shards.end(),
                  [](const auto &e) { return e.snapset.has_value(); })) {
    use_auth = true; // we will re-select actual_auth below
  }
  // 只有基准可用时才执行后续的逐副本比较。
  if (use_auth) {
    // Use the selected authoritative shard. Classic scrub does not switch to a
    // different shard just because the auth copy lacks snapset/object_info.
    // 比较始终使用上面选中的记录，缺少快照集合时另行补取。
    shard_evaluation_t *actual_auth = &auth_eval;

    // 同一来源的对象信息和映射计数用于整块统计。
    ret.object_info = actual_auth->object_info;
    ret.omap_keys = actual_auth->omap_keys;
    ret.omap_bytes = actual_auth->omap_bytes;
    // 快照值、状态和编码一起传递，避免混用不同分片的证据。
    ret.snapset = actual_auth->snapset;
    ret.snapset_status = actual_auth->snapset_status;
    ret.snapset_bl = actual_auth->snapset_bl;
    // 以对象信息里的逻辑字节数检查上限，等于上限仍允许。
    if (actual_auth->object_info &&
        actual_auth->object_info->size > policy.max_object_size) {
      iow.set_size_too_large();
    }
    // Classic selects auth only from error-free candidates.
    // 在追加摘要错误前标记本次实际采用的对象信息来源。
    if (!has_auth_blocking_errors(actual_auth->shard_info)) {
      actual_auth->shard_info.selected_oi = true;
    }

    // Record auth shard's computed digests so validate_chunk can decide
    // whether to write them back to the object_info_t (missing_digest).
    // 仅有实测值时才向上层提供数据摘要。
    if (actual_auth->shard_info.data_digest_present) {
      ret.auth_data_digest_present = true;
      ret.auth_data_digest = actual_auth->shard_info.data_digest;
    }
    // 映射摘要可在数据摘要缺失时独立提供。
    if (actual_auth->shard_info.omap_digest_present) {
      ret.auth_omap_digest_present = true;
      ret.auth_omap_digest = actual_auth->shard_info.omap_digest;
    }

    // Check the auth shard itself against its own OI-recorded digest.
    // Classic match_in_shards() calls compare_obj_details() for every shard
    // including the auth shard (compare_obj_details line 1529-1537), so the
    // auth shard can also receive data_digest_mismatch_info when its recorded
    // digest differs from its own freshly-computed data (e.g. ROBJ17 where
    // all replicas have identical corrupted data so the primary is selected
    // as auth but its OI digest is stale).
    // 权威分片不会作为候选与自己比较，因此在这里核对自己的已存摘要。
    if (actual_auth->object_info) {
      auto &auth_si = actual_auth->shard_info;
      // 实测和记录都存在却不同，错误归到权威分片本身。
      if (auth_si.data_digest_present &&
          actual_auth->object_info->is_data_digest() &&
          actual_auth->object_info->data_digest != auth_si.data_digest) {
        auth_si.set_data_digest_mismatch_info();
      }
      // 映射摘要也要同时具备实测值和记录值才判错。
      if (auth_si.omap_digest_present &&
          actual_auth->object_info->is_omap_digest() &&
          actual_auth->object_info->omap_digest != auth_si.omap_digest) {
        auth_si.set_omap_digest_mismatch_info();
      }
    }

    // Compare all other shards against the authoritative one.
    // Track digest_match: true iff all shards agree on the actual data digest
    // (no DATA_DIGEST_MISMATCH in any cross-shard comparison).
    // Matches classic auth_selection_t::digest_match (scrub_backend.cc).
    // 初值表示尚未发现数据摘要冲突，跳过比较的分片不会改变它。
    bool digest_match = true;
    // 逐份合并差异，保留候选各自新增的分片错误。
    std::for_each(
      shards.begin(), shards.end(),
      [&policy, &hoid, actual_auth, &iow, &digest_match](auto &cand_eval) {
        // 排除已做自身核对的权威分片。
        if (&cand_eval != actual_auth) {
          // 将候选实测值与选定基准比较，同时更新候选错误位。
          auto err = compare_candidate_to_authoritative(
            policy, hoid, *actual_auth, cand_eval);
          // 多个候选可贡献不同错误位，后一次不能覆盖前一次。
          iow.merge(err);
          // 仅跨副本数据摘要冲突会否决此标志，映射摘要差异不影响它。
          if (err.errors & librados::obj_err_t::DATA_DIGEST_MISMATCH) {
            digest_match = false;
          }
        }
      });

    // Classic fix_digest path (scrub_backend.cc lines 1318-1331):
    // In repair mode, for a replicated pool with >1 shard, when all shards
    // agree on the actual data (digest_match=true) but the OI's recorded
    // data_digest differs (DATA_DIGEST_MISMATCH_INFO on auth shard only,
    // no other errors), fix the OI digest in-place via missing_digest rather
    // than doing a full object push.  Clear the error from the auth shard so
    // it is not counted as an inconsistency.
    // 修复需多份表、未发现数据摘要分歧，且权威分片仅有数据摘要记录错误并有实测值。
    if (policy.is_repair &&
        shards.size() > 1 &&
        digest_match &&
        actual_auth->shard_info.only_data_digest_mismatch_info() &&
        actual_auth->shard_info.data_digest_present) {
      // 把补写意图留给块校验阶段，此处尚未修改对象。
      ret.fix_digest = true;
      // 只清权威分片这一位，候选上的错误仍参与上报判断。
      actual_auth->shard_info.clear_data_digest_mismatch_info();
    }
  // 单份表无从对照，仍可利用可读元数据检查快照。
  } else if (maps.size() == 1) {
    // Comparison is intentionally skipped when auth has blocking shallow errors.
    // For single-copy pools, preserve auth shard metadata so snapshot validation
    // can still report SNAPSET_MISSING/SNAPSET_CORRUPTED and related clone errors.
    // For replicated pools, keep legacy behavior and let fallback select a
    // usable shard, avoiding extra object-error counting for replica-local
    // snapset corruption in multi-shard scenarios.
    // 保留该份统计和快照故障状态，但不标记为已选权威副本。
    ret.object_info = auth_eval.object_info;
    ret.omap_keys = auth_eval.omap_keys;
    ret.omap_bytes = auth_eval.omap_bytes;
    ret.snapset = auth_eval.snapset;
    ret.snapset_status = auth_eval.snapset_status;
    ret.snapset_bl = auth_eval.snapset_bl;
  }

  // Fallback for head objects: if object_info is still missing, try to get it from any shard
  // 头对象缺少对象信息时单独补取，不能据此恢复跨副本比较。
  if (hoid.is_head() && !ret.object_info.has_value()) {
    // 从排序靠后的分片开始找第一份可读记录。
    for (auto it = shards.rbegin(); it != shards.rend(); ++it) {
      // 只要求对象存在且信息能解码，不再按版本重新选源。
      if (!it->shard_info.has_shard_missing() && it->object_info.has_value()) {
        ret.object_info = it->object_info;
        break;
      }
    }
  }

  // Fallback for head objects: if snapset is still missing, try to get it from any shard
  // 快照集合独立补取，来源可能与对象信息不同。
  if (hoid.is_head() && !ret.snapset.has_value()) {
    for (auto it = shards.rbegin(); it != shards.rend(); ++it) {
      // 找到可解码的集合就一并替换编码和状态。
      if (!it->shard_info.has_shard_missing() && it->snapset.has_value()) {
        ret.snapset = it->snapset;
        ret.snapset_bl = it->snapset_bl;
        ret.snapset_status = it->snapset_status;
        break;
      }
    }
  }

  // In single-copy pools (maps.size() == 1), single-shard errors should be
  // reported as snapset errors, not object errors, matching classic OSD behavior.
  // For replicated pools, snapset-only shard state should still surface as an
  // object inconsistency entry so list-inconsistent-obj reports it.
  // 这里按输入表数区分单份和多份，缺对象的表也算一份。
  bool is_single_copy = (maps.size() == 1);
  // 对象级错误包括超长和已合并的跨副本差异。
  bool has_comparison_errors = (iow.errors != 0);
  // 只认显式选源标志，补取到的元数据不能充当选源成功。
  bool has_selected_auth = std::any_of(
    shards.begin(), shards.end(),
    [](const auto &cand) { return cand.shard_info.selected_oi; });
  // 单独识别快照属性缺失或损坏，以决定是否还需要对象报告。
  bool has_snapset_shard_errors = std::any_of(
    shards.begin(), shards.end(),
    [](const auto &cand) {
      const auto shard_errors = cand.shard_info.errors;
      const auto snapset_mask =
        static_cast<uint64_t>(librados::err_t::SNAPSET_MISSING) |
        static_cast<uint64_t>(librados::err_t::SNAPSET_CORRUPTED);
      return (shard_errors & snapset_mask) != 0;
    });
  // 检查是否存在快照属性两类故障以外的分片错误。
  bool has_reportable_shard_errors = std::any_of(
    shards.begin(), shards.end(),
    [](const auto &cand) {
      const auto shard_errors = cand.shard_info.errors;
      const auto snapset_mask =
        static_cast<uint64_t>(librados::err_t::SNAPSET_MISSING) |
        static_cast<uint64_t>(librados::err_t::SNAPSET_CORRUPTED);
      return (shard_errors & ~snapset_mask) != 0;
    });
  // 多份表只有快照属性故障且未选出基准时，也保留对象级报告。
  bool should_promote_snapset_only_error =
    !is_single_copy && has_snapset_shard_errors && !has_selected_auth &&
    !has_reportable_shard_errors;

  // In replicated (non-single-copy) pools, when a REPLICA shard (not the primary)
  // has SNAPSET_MISSING or SNAPSET_CORRUPTED, that shard-level error must appear
  // in object_errors so the per-shard error count matches classic OSD behavior
  // (shard_map[srd].errors != 0 → shallow_errors++, scrub_backend.cc:1334-1341).
  // Primary-shard snapset errors are already counted via snapset_errors (they go
  // to ret.snapset_errors in the snapshot-validation path, not replica_snapset_errors),
  // so we must not double-count them here.
  // 即使选源成功，非主分片上的快照属性异常也需进入分片详情。
  bool has_replica_snapset_shard_errors = !is_single_copy && std::any_of(
    shards.begin(), shards.end(),
    [](const auto &cand) {
      // 主分片的快照故障不触发这条副本专用规则。
      if (cand.is_primary()) return false;
      const auto shard_errors = cand.shard_info.errors;
      const auto snapset_mask =
        static_cast<uint64_t>(librados::err_t::SNAPSET_MISSING) |
        static_cast<uint64_t>(librados::err_t::SNAPSET_CORRUPTED);
      return (shard_errors & snapset_mask) != 0;
    });

  // 任一上报条件满足就收录全体分片，单份表的普通分片错误不会单独触发。
  if (has_comparison_errors ||
      should_promote_snapset_only_error ||
      (has_reportable_shard_errors && !is_single_copy) ||
      has_replica_snapset_shard_errors) {
    // 保留正常分片，便于从报告看出比较基准和缺失位置。
    for (auto &eval : shards) {
      // 用来源 OSD 和分片号构造对外的分片键。
      iow.shards.emplace(
 librados::osd_shard_t{eval.source.osd, static_cast<int8_t>(eval.source.shard)},
 eval.shard_info);
      // 按位合并分片故障，与对象自身的比较错误分开保存。
      iow.union_shards.errors |= eval.shard_info.errors;
    }
    // Use actual_auth's object_info if available, otherwise fall back to auth_eval
    // 优先用结果中可读的版本号，包括头对象补取的记录。
    if (ret.object_info) {
      iow.version = ret.object_info->version.version;
    // 未保留对象信息时再尝试从兜底项取得版本。
    } else if (auth_eval.object_info) {
      iow.version = auth_eval.object_info->version.version;
    }
    // 完成详情归集后才让上层看到对象不一致。
    ret.inconsistency = iow;
  }
  return ret;
}

// 这种配对只容纳已有对象信息的克隆，下面的检查还需表示缺失信息的情况。
using clone_meta_list_t = std::list<std::pair<hobject_t, object_info_t>>;

// 在克隆元数据不可用时仍保留对象身份和盘上长度。
struct clone_info_t {
  // 完整标识用于把错误归到具体快照版本。
  hobject_t hoid;
  // 空值表示没有可解码的对象信息。
  std::optional<object_info_t> oi;
  // 实测字节数可独立于对象信息存在，零长度仍是有效观测。
  std::optional<uint64_t> size;
  // 仅判断对象信息是否可用，不推断克隆是否存在。
  bool has_info() const { return oi.has_value(); }
};

// 收集同一头对象下实际发现的克隆，供快照清单双向核对。
using all_clones_list_t = std::list<clone_info_t>;

// 将头对象问题与各克隆问题分开，便于上层按来源过滤。
struct snapset_evaluation_result_t {
  // 即使错误位为零，也可能作为有错克隆的头记录返回。
  std::optional<inconsistent_snapset_wrapper> head_error;
  // 同一克隆的多种长度问题汇成一条记录。
  std::vector<inconsistent_snapset_wrapper> clone_errors;
  // Classic-compatible log messages generated while the SnapSet is in scope.
  // ERR messages first, then INF messages (N missing clone(s) summary).
  // Stored as (level, message) pairs where level is 'E' or 'I'.
  // 保存带级别的消息，由调用方决定是否转交主路径。
  std::vector<std::pair<char, std::string>> log_messages;
};

// 对照头对象的快照清单和实际克隆，区分属性故障、成员差异与长度异常。
snapset_evaluation_result_t evaluate_snapset(
  DoutPrefixProvider &dpp,
  const spg_t &pgid,
  const std::string &mode_desc,
  const hobject_t &hoid,
  const std::optional<SnapSet> &maybe_snapset,
  snapset_status_t snapset_status,
  const ceph::buffer::list &snapset_bl,
  const all_clones_list_t &clones,
  const std::optional<object_info_t> &head_oi,
  uint64_t head_actual_size)
{
  LOG_PREFIX(evaluate_snapset);
  snapset_evaluation_result_t result;
  // 头记录汇总缺失、多余克隆及快照集合自身的问题。
  inconsistent_snapset_wrapper ret{hoid};

  // Store snapset buffer for JSON output only when we have a real head snapset
  // payload to report. Missing/corrupted snapsets and headless clone groups
  // should not synthesize a dump payload.
  // 只为成功解码且有原始字节的集合附带编码。
  if (maybe_snapset && snapset_bl.length() > 0) {
    ret.ss_bl = snapset_bl;
  }

  // 有对象信息、可用集合或明确属性故障都算有头对象的证据。
  const bool head_exists = head_oi.has_value() || maybe_snapset.has_value() ||
                           snapset_status != snapset_status_t::OK;
  // 原始载荷非空时，即便未解码也不能直接断定头对象缺失。
  const bool has_snapset_payload = snapset_bl.length() > 0;

  // Handle snapset missing or corrupted
  // 明确缺少属性时，整个克隆列表都失去了归属依据。
  if (snapset_status == snapset_status_t::MISSING) {
    ret.set_snapset_missing();
    // 逆序登记实际克隆，同时为每个克隆创建独立报告。
    for (auto clone = clones.rbegin(); clone != clones.rend(); ++clone) {
      // 将无法由清单解释的快照号挂到头记录上。
      ret.set_clone(clone->hoid.snap);
      inconsistent_snapset_wrapper clone_error{clone->hoid};
      // 克隆自身也缺对象信息时保留第二种故障。
      if (!clone->has_info()) {
        clone_error.set_info_missing();
      }
      // 标记无可用头关系，后续统计会排除主路径中的此类克隆。
      clone_error.set_headless();
      result.clone_errors.push_back(clone_error);
      // Classic: "clone ignored due to missing snapset"
      result.log_messages.emplace_back('E',
        fmt::format("{} {} {} : clone ignored due to missing snapset",
                    mode_desc, pgid, clone->hoid));
    }
    // 没有清单可供进一步比较，带上头记录提前返回。
    result.head_error = ret;
    return result;
  // 属性损坏只报头错误，不像缺属性那样逐个标记克隆。
  } else if (snapset_status == snapset_status_t::CORRUPTED) {
    ret.set_snapset_corrupted();
    result.head_error = ret;
    return result;
  }

  // If there is no decoded snapset, distinguish between:
  // - no head metadata at all: standalone headless clone/object
  // - head exists but snapset missing/corrupt: handled above
  // - snapset metadata exists without object_info: still evaluate against it
  // 未取得集合且没有明确属性故障时，单独判断是否缺头。
  if (!maybe_snapset) {
    // 头对象证据和属性载荷同时缺失才标记无头。
    if (!head_exists && !has_snapset_payload) {
      ret.set_headless();
    }
    // Even if head has no snapset, we still need to output a head record
    // (possibly with errors like size_mismatch if head_oi exists).
    // 保留可能无错误位的头记录，是否输出由上层决定。
    result.head_error = ret;
    return result;
  }

  // 在副本上调整重叠区间，后续检查使用这份副本，原集合仍供统计使用。
  auto snapset = *maybe_snapset;

  // Check head size mismatch vs OI-recorded size.
  // Classic: "on disk size (X) does not match object info size (Y) adjusted for ondisk to (Z)"
  // 头对象有可读信息时核对声明长度与实测字节数。
  if (head_oi && head_actual_size != head_oi->size) {
    ret.set_size_mismatch();
    result.log_messages.emplace_back('E',
      fmt::format("{} {} {} : on disk size ({}) does not match object info size ({}) "
                  "adjusted for ondisk to ({})",
                  mode_desc, pgid, hoid,
                  head_actual_size, head_oi->size, head_oi->size));
  }

  // When snapset exists but clones list is empty while clones exist,
  // these clones should be reported as headless and head should have extra_clones.
  // 清单为空却发现克隆时，全体实测克隆都没有对应条目。
  if (snapset.clones.empty() && !clones.empty()) {
    // 为头记录和各克隆分别登记这批额外版本。
    for (const auto& clone : clones) {
      // Record extra clone in head error
      ret.set_clone(clone.hoid.snap);
      // Generate independent clone_error for headless clone
      inconsistent_snapset_wrapper clone_error{clone.hoid};
      // 缺对象信息与无头关系可以同时成立。
      if (!clone.has_info()) {
        clone_error.set_info_missing();
      }
      clone_error.set_headless();
      result.clone_errors.push_back(clone_error);
    }
    // 无匹配克隆可继续验长，直接交回已收集的错误。
    result.head_error = ret;
    return result;
  }

  // Normalize dump payload for head snapset reporting to match the standalone
  // oracle: malformed overlap metadata that fully covers the clone/head payload
  // should be rendered as an empty overlap in the dumped snapset.
  // 只有实际清空了区间才重新编码报告中的快照集合。
  bool normalized_dump = false;
  // 逐个查看清单内克隆的共享区间。
  for (auto clone : snapset.clones) {
    auto overlap_it = snapset.clone_overlap.find(clone);
    // 缺少重叠记录时不在此补造空集合，留待匹配阶段判错。
    if (overlap_it == snapset.clone_overlap.end()) {
      continue;
    }

    bool clear_overlap_for_dump = false;
    // 克隆长度和头对象实测长度都是下面判断覆盖范围的参照。
    auto size_it = snapset.clone_size.find(clone);
    // 单区间还要求起点为零，长度按字节计算。
    if (overlap_it->second.num_intervals() == 1) {
      const auto& interval = *overlap_it->second.begin();
      const auto interval_start = interval.first;
      const auto interval_len = interval.second;
      // 从零起且长度加一达到克隆长度或非零头长度时，清空该项。
      if (interval_start == 0 &&
          ((size_it != snapset.clone_size.end() &&
            interval_len + 1 >= size_it->second) ||
           (head_actual_size > 0 &&
            interval_len + 1 >= head_actual_size))) {
        clear_overlap_for_dump = true;
      }
    // 其余区间集合按总覆盖字节数与克隆长度比较。
    } else if (size_it != snapset.clone_size.end() &&
               overlap_it->second.size() + 1 >= size_it->second) {
      clear_overlap_for_dump = true;
    // 还可用非零头长度触发同一清空条件。
    } else if (head_actual_size > 0 &&
               overlap_it->second.size() + 1 >= head_actual_size) {
      clear_overlap_for_dump = true;
    }

    // 清空后保留快照号对应的表项，后面仍能查到空区间集合。
    if (clear_overlap_for_dump) {
      overlap_it->second.clear();
      normalized_dump = true;
    }
  }
  // 仅替换报告的编码，不会写回原扫描表。
  if (normalized_dump) {
    ret.ss_bl.clear();
    // 将调整后的本地集合重新序列化。
    snapset.encode(ret.ss_bl);
  }

  // Check for snapset_error: seq == 0 but has clones
  // Classic: "scrub {pgid} {hoid} : snaps.seq not set"
  // 清单非空却没有快照序号，记录集合错误后仍继续核对成员。
  if (!snapset.clones.empty() && snapset.seq == 0) {
    ret.set_snapset_error();
    result.log_messages.emplace_back('E',
      fmt::format("{} {} {} : snaps.seq not set",
                  mode_desc, pgid, hoid));
  }

  // 复制后按快照号升序整理，不改变调用方传入的链表。
  std::vector<clone_info_t> actual_clones(clones.begin(), clones.end());
  std::sort(actual_clones.begin(), actual_clones.end(),
            [](const clone_info_t& a, const clone_info_t& b) {
              return a.hoid.snap < b.hoid.snap;
            });
  // 保留排序后的实测编号序列，另用集合做成员查询。
  std::vector<snapid_t> actual_clone_snaps;
  actual_clone_snaps.reserve(actual_clones.size());
  for (const auto& clone : actual_clones) {
    actual_clone_snaps.push_back(clone.hoid.snap);
  }
  // 相同快照号在计算差集时只算一次。
  std::set<snapid_t> actual_set;
  for (const auto& c : actual_clones)
    actual_set.insert(c.hoid.snap);

  // 分别保存应有未见和实有未列的版本。
  std::vector<snapid_t> missing_snaps, extra_snaps;
  // 从头对象清单出发，找扫描中缺少的克隆。
  for (auto snap : snapset.clones) {
    if (actual_set.find(snap) == actual_set.end())
      missing_snaps.push_back(snap);
  }
  // 反向检查实际存在但未被头对象声明的克隆。
  for (auto snap : actual_set) {
    if (std::find(snapset.clones.begin(), snapset.clones.end(), snap) == snapset.clones.end())
      extra_snaps.push_back(snap);
  }
  // Generate clone errors for extra clones
  // 多余克隆既要单独报告，稍后也要汇入头记录。
  for (auto snap : extra_snaps) {
    auto it = std::find_if(actual_clones.begin(), actual_clones.end(),
                           [snap](const clone_info_t& c) { return c.hoid.snap == snap; });
    // 编号来自实测集合，必能找回对应对象。
    ceph_assert(it != actual_clones.end());
    inconsistent_snapset_wrapper clone_error{it->hoid};
    // 缺少可读信息时同时标明元数据问题。
    if (!it->has_info()) clone_error.set_info_missing();
    // 未登记的克隆按无头关系处理。
    clone_error.set_headless();
    result.clone_errors.push_back(clone_error);
  }

  // Generate size_mismatch errors for matched clones (intersection of sets)
  // 只有两边都出现的快照号才可进一步核对长度和共享区间。
  std::vector<snapid_t> matched_snaps;
  for (auto snap : snapset.clones) {
    if (actual_set.find(snap) != actual_set.end())
      matched_snaps.push_back(snap);
  }
  // 按清单顺序逐个核验匹配项，每轮独立归并错误。
  for (auto snap : matched_snaps) {
    auto it = std::find_if(actual_clones.begin(), actual_clones.end(),
                           [snap](const clone_info_t& c) { return c.hoid.snap == snap; });
    // 交集中的快照号必须对应一条实测记录。
    ceph_assert(it != actual_clones.end());
    bool clone_error = false;
    auto size_it = snapset.clone_size.find(snap);
    // 缺少声明长度时无法继续检查区间总量。
    if (size_it == snapset.clone_size.end()) {
      // 此处仅对有可读对象信息的克隆报告长度表缺项。
      if (it->has_info()) {
        clone_error = true;
        // Classic: "is missing in clone_size"
        result.log_messages.emplace_back('E',
          fmt::format("{} {} {} : is missing in clone_size",
                      mode_desc, pgid, it->hoid));
      }
    } else {
      // Prefer observed clone size from scrub map. This catches data-size
      // corruption even when object_info still carries the old logical size.
      bool size_mismatch = false;
      // 有盘上长度时分别核对克隆自己的信息和头对象的声明。
      if (it->size.has_value()) {
        // Classic: "on disk size (X) does not match object info size (Y)..."
        // emitted when the on-disk size differs from the OI-recorded size.
        // 自身信息存在才可判断盘上长度与它是否一致。
        if (it->oi && *it->size != it->oi->size) {
          size_mismatch = true;
          result.log_messages.emplace_back('E',
            fmt::format("{} {} {} : on disk size ({}) does not match object info size ({}) "
                        "adjusted for ondisk to ({})",
                        mode_desc, pgid, it->hoid,
                        *it->size, it->oi->size, it->oi->size));
        }
        // 即使克隆信息缺失，仍能用实测长度核对头对象记录。
        if (size_it->second != *it->size) {
          size_mismatch = true;
          // Classic: "size X != clone_size Y" (using oi->size as classic does)
          // 消息优先展示对象信息中的长度，判错用的仍是实测值。
          uint64_t oi_size = it->oi ? it->oi->size : *it->size;
          result.log_messages.emplace_back('E',
            fmt::format("{} {} {} : size {} != clone_size {}",
                        mode_desc, pgid, it->hoid,
                        oi_size, size_it->second));
        }
      // 没有实测长度时，信息缺失或声明长度与对象信息不同都算异常。
      } else if (!it->has_info() || size_it->second != it->oi->size) {
        size_mismatch = true;
        // 只有拿到对象信息才有两个具体长度可供展示。
        if (it->has_info()) {
          // Classic: "size X != clone_size Y"
          result.log_messages.emplace_back('E',
            fmt::format("{} {} {} : size {} != clone_size {}",
                        mode_desc, pgid, it->hoid,
                        it->oi->size, size_it->second));
        }
      }
      // 两次长度比较任一失败都标记当前克隆。
      if (size_mismatch) clone_error = true;

      // Check overlap consistency
      // 用前面调整过的集合检查共享区间。
      auto overlap_it = snapset.clone_overlap.find(snap);
      if (overlap_it != snapset.clone_overlap.end()) {
        // 从声明字节数逐段扣减，检查总量而非区间终点。
        uint64_t remaining = size_it->second;
        for (auto it2 = overlap_it->second.begin(); it2 != overlap_it->second.end(); ++it2) {
          // 先比较剩余量再做无符号减法，超额立即报错并停止本轮扣减。
          if (remaining < it2.get_len()) {
            clone_error = true;
            result.log_messages.emplace_back('E',
              fmt::format("{} {} {} : bad interval_set in clone_overlap",
                          mode_desc, pgid, it->hoid));
            break;
          }
          // 下一段只能使用扣除当前区间后剩下的字节数。
          remaining -= it2.get_len();
        }
      } else {
        // 缺重叠表项时也只为有对象信息的克隆报错。
        if (it->has_info()) {
          clone_error = true;
          // Classic: "is missing in clone_overlap"
          result.log_messages.emplace_back('E',
            fmt::format("{} {} {} : is missing in clone_overlap",
                        mode_desc, pgid, it->hoid));
        }
      }
    }
    // 一个克隆无论触发几项检查，最终只追加一条长度不符记录。
    if (clone_error) {
      inconsistent_snapset_wrapper clone_error_wrapper{it->hoid};
      clone_error_wrapper.set_size_mismatch();
      result.clone_errors.push_back(clone_error_wrapper);
    }
  }
  // Apply missing and extra clones in descending order to match expected output
  // 将缺失编号降序排列，使头记录按快照号从大到小列出。
  std::sort(missing_snaps.begin(), missing_snaps.end(), std::greater<snapid_t>());
  // Classic: one "expected clone {clone} N missing" ERR per missing clone
  // (N increments from 1 as each missing clone is found, matching classic's
  //  m_missing counter in ScrubBackend::process_clones_to()), then an INF
  // "N missing clone(s)" summary — both emitted from the head hoid.
  {
    int missing_count = 0;
    // 缺失项只有声明，没有实测对象，直接汇入头记录。
    for (auto snap : missing_snaps) {
      ret.set_clone_missing(snap);
      ++missing_count;
      // 从头对象复制其余标识，只替换快照号来描述缺失版本。
      hobject_t clone_hoid = hoid;
      clone_hoid.snap = snap;
      result.log_messages.emplace_back('E',
        fmt::format("{} {} {} : expected clone {} {} missing",
                    mode_desc, pgid, hoid, clone_hoid, missing_count));
    }
    // 只有真正缺少克隆才追加缺失数汇总。
    if (missing_count > 0) {
      result.log_messages.emplace_back('I',
        fmt::format("{} {} {} : {} missing clone(s)",
                    mode_desc, pgid, hoid, missing_count));
    }
  }
  // 多余编号也按降序附到头记录，与前面的克隆明细配套。
  std::sort(extra_snaps.begin(), extra_snaps.end(), std::greater<snapid_t>());
  for (auto snap : extra_snaps) ret.set_clone(snap);

  INFODPP(
    "hoid={}, snapset seq={}, expected_clones={}, actual_clone_snaps={}, missing_snaps={}, extra_snaps={}",
    dpp,
    hoid,
    snapset.seq,
    snapset.clones,
    actual_clone_snaps,
    missing_snaps,
    extra_snaps);
  // 将头记录交给上层结合可输出的克隆明细决定是否保留。
  result.head_error = ret;
  return result;
}

// 每个纳入统计的对象只累加一次，克隆用量依赖头对象的共享区间。
void add_object_to_stats(
  const chunk_validation_policy_t &policy,
  const hobject_t &oid,
  const object_evaluation_t &eval,
  const std::optional<SnapSet> &head_snapset,
  object_stat_sum_t *out)
{
  // 调用方必须提供本块的累加目标。
  ceph_assert(out);
  // 先按对象身份计数，即使没有可读的对象信息也保留这一项。
  out->num_objects++;

  // 命中集归档按命名空间识别，无需解码属性。
  if (oid.nspace == policy.hitset_namespace) {
    out->num_objects_hit_set_archive++;
  }
  // 快照版本同时计入总对象数和克隆数。
  if (oid.is_snap()) {
    out->num_object_clones++;
  }

  // 缺对象信息时停止累计字节数、属性标志及映射统计。
  if (!eval.object_info) {
    return;
  }
  auto &oi = *eval.object_info;

  // 克隆与较新版本共享的字节不能重复计费。
  if (oid.is_snap()) {
    // A clone's size comes from the head's snapset, not from its own oi.
    // 长度和重叠记录都存在才调用要求这两项齐全的计算函数。
    if (head_snapset &&
        head_snapset->clone_size.count(oid.snap) &&
        head_snapset->clone_overlap.count(oid.snap)) {
      // 从声明长度扣除共享区间总量，函数还要求共享量不超过长度。
      out->num_bytes += head_snapset->get_clone_bytes(oid.snap);
    }
  } else {
    // 非克隆按对象信息中的完整逻辑长度计入。
    out->num_bytes += oi.size;
  }
  // 归档字节数独立按对象信息累计，不扣除克隆重叠。
  if (oid.nspace == policy.hitset_namespace) {
    out->num_bytes_hit_set_archive += oi.size;
  }

  // 各状态独立计数，同一对象可同时落入多类。
  if (oi.is_dirty()) {
    out->num_objects_dirty++;
  }
  // 删除占位也有自己的统计项。
  if (oi.is_whiteout()) {
    out->num_whiteouts++;
  }
  // 带映射的对象数取决于属性标志，与扫描所得键数分开。
  if (oi.is_omap()) {
    out->num_objects_omap++;
  }
  // 缓存固定标志决定是否计入固定对象数。
  if (oi.is_cache_pinned()) {
    out->num_objects_pinned++;
  }
  // 带清单的对象为清单统计贡献一项。
  if (oi.has_manifest()) {
    out->num_objects_manifest++;
  }

  // 键数量与值字节数只取本对象选定的那份扫描结果。
  out->num_omap_keys += eval.omap_keys;
  out->num_omap_bytes += eval.omap_bytes;

  // 任一指标严格超限就计一次，两项同时超限也只计一次。
  if (eval.omap_keys > policy.omap_key_limit ||
      eval.omap_bytes > policy.omap_bytes_limit) {
    out->num_large_omap_objects++;
  }
}

// 扫描状态机收齐各表并排除抢占后同步调用，返回时尚未启动摘要写事务。
chunk_result_t validate_chunk(
  DoutPrefixProvider &dpp,
  const chunk_validation_policy_t &policy,
  const scrub_map_set_t &in)
{
  LOG_PREFIX(validate_chunk);
  chunk_result_t ret;

  // 先求对象并集，使只在一个分片出现的版本也能接受检查。
  const std::set<hobject_t> object_set = get_object_set(in);

  // Evaluate every object (object_errors + stats) and cache the results.
  // We also need the per-head snapset/object_info for snapshot validation below.
  // 缓存每个完整对象标识的评估结果，后续按头对象分组时无需重新选源。
  std::map<hobject_t, object_evaluation_t> evals;
  // 第一遍按对象而非按分片计算，每个快照版本只评估一次。
  for (const auto &oid: object_set) {
    // 汇总所有来源的本地故障，并与选定基准比较。
    object_evaluation_t eval = evaluate_object(policy, oid, in);
    // 仅将满足上报条件的对象和对应完整标识一并保存。
    if (eval.inconsistency) {
      ret.object_errors.push_back(*eval.inconsistency);
      ret.object_hoids[oid] = oid;
    }

    // Check whether we need to write back computed digests to oi.
    // Matches classic OSD ScrubBackend::should_fix_digest logic:
    //   - digest_fixing_t::if_aged: OI is missing the digest → always record
    //     (regardless of repair flag); classic writes it back after an age
    //     threshold, but crimson records it unconditionally here.
    //   - digest_fixing_t::force: OI has a digest but it disagrees with the
    //     freshly-computed value → only record during a repair scrub.
    //     During a detection deep-scrub this case is deliberately skipped so
    //     that we do not normalise a corrupted copy into the OI (e.g. when the
    //     primary's omap is corrupted and selected as auth, writing D_bad to
    //     the OI would prevent a subsequent repair from detecting the mismatch).
    //
    // Classic OSD only calls should_fix_digest() when the object has NO
    // inconsistencies (it is in the "else if (cur_inconsistent.empty() &&
    // cur_missing.empty())" branch of inconsistents()).  We must do the same:
    // skip the digest update for objects that are inconsistent so that a
    // corrupted auth digest is never persisted back to the OI during a
    // detection scrub, which would make the corruption undetectable on the
    // next scrub (the auth copy and OI would agree on the bad digest while
    // all other replicas would appear mismatched).
    // 常规补写要求对象信息可读且没有对象报告，缺失摘要还要过年龄检查。
    if (eval.object_info && !eval.inconsistency) {
      digest_update_t du;
      // 两种摘要共享同一对象标识，至多排入一项常规更新。
      du.oid = oid;
      // 只有至少一个字段实际赋值才需要移交。
      bool needs_update = false;
      // 默认允许补缺，只有正阈值才会检查最近修改时间。
      bool is_aged = true;
      if (policy.deep_scrub_update_digest_min_age > 0) {
        // 优先使用策略时间，未提供时才读取当前时钟。
        utime_t now = policy.chunk_started.is_zero() ? ceph_clock_now() : policy.chunk_started;
        // 修改时间不晚于参照点且间隔不超过阈值时暂缓补缺，未来时间不命中此条件。
        if (now >= eval.object_info->local_mtime &&
            now - eval.object_info->local_mtime <= policy.deep_scrub_update_digest_min_age) {
          is_aged = false;
        }
      }

      // 权威分片没有实测摘要时不能从默认数值推导更新。
      if (eval.auth_data_digest_present) {
        // 普通巡检只为超过年龄门槛的对象补上缺失数据摘要。
        if (!eval.object_info->is_data_digest() && is_aged) {
          // OI has no digest yet — fill it in (if_aged case).
          du.data_digest = eval.auth_data_digest;
          needs_update = true;
        // 修复分支直接比较数值，不再检查年龄或原摘要有效位。
        } else if (eval.object_info->data_digest != eval.auth_data_digest &&
                   policy.is_repair) {
          // OI digest differs from actual — only force-update during repair.
          du.data_digest = eval.auth_data_digest;
          needs_update = true;
        }
      }
      // 映射摘要独立决定是否写入同一更新项。
      if (eval.auth_omap_digest_present) {
        // 缺失映射摘要沿用相同的年龄判断。
        if (!eval.object_info->is_omap_digest() && is_aged) {
          // OI has no digest yet — fill it in (if_aged case).
          du.omap_digest = eval.auth_omap_digest;
          needs_update = true;
        // 修复模式下数值不同即可覆盖，检测模式保留旧值。
        } else if (eval.object_info->omap_digest != eval.auth_omap_digest &&
                   policy.is_repair) {
          // OI digest differs from actual — only force-update during repair.
          du.omap_digest = eval.auth_omap_digest;
          needs_update = true;
        }
      }
      // 任一字段需要更新才交给调用方，实际调度还要求主分片深度巡检。
      if (needs_update) {
        ret.missing_digest.push_back(std::move(du));
      }
    // 常规路径未进入时，显式修复标志允许带对象报告的结果另行安排更新。
    } else if (eval.fix_digest && eval.auth_data_digest_present) {
      // fix_digest: all replicas agree on actual data but the OI
      // data_digest is stale.  Fix the OI in-place via missing_digest even
      // though the object would otherwise be considered inconsistent.
      // Matches classic inconsistents() lines 1119-1130 (missing_digest push
      // before the cur_inconsistent check).
      digest_update_t du;
      du.oid = oid;
      // 直接采用权威分片测得的数据摘要。
      du.data_digest = eval.auth_data_digest;
      // 若还测得映射摘要就一并携带，不再单独比较旧值。
      if (eval.auth_omap_digest_present) {
        du.omap_digest = eval.auth_omap_digest;
      }
      // 与普通补写共用待办列表，待本块快照映射检查结束后才提交。
      ret.missing_digest.push_back(std::move(du));
      // Matches classic errstream line "repairing object info data_digest"
      // (scrub_backend.cc line 1328-1330), logged via clog.error().
      // 同时记录修复意图，这条消息不代表后端写入成功。
      ret.repair_messages.push_back(
        fmt::format("{} soid {} : repairing object info data_digest",
                    policy.pgid, oid));
    }

    // 提取完报告和待办后再移入缓存，供后续多轮查询。
    evals.emplace(oid, std::move(eval));
  }

  // Snapshot validation: for every head object and every shard, call
  // evaluate_snapset() with that shard's own SnapSet against the clone objects
  // present on that shard.  This catches SnapSet corruptions on any shard
  // (primary or replica).  Results from all shards are merged, deduplicating
  // identical errors so that a consistent corruption is only reported once.

  // 第二遍由头对象驱动快照校验，所有分片都缺头的克隆稍后单独处理。
  for (const auto &oid : object_set) {
    // 克隆随所属头对象参与比较，不单独发起一轮检查。
    if (!oid.is_head()) {
      continue;
    }

    // Primary-shard errors go into snapset_errors (stored + counted).
    // Replica-shard errors go into replica_snapset_errors (logged only).
    // Deduplication sets prevent the same (name, snap) pair being reported
    // twice when iterating multiple shards.
    // Keyed on the full object identity, not the bare name: namespace plays no
    // part in placement, so two same-named objects in different namespaces can
    // share a chunk and the second one's errors would be dropped as duplicates.
    // 头键按名称、命名空间和定位键区分对象。
    using head_key_t = std::tuple<std::string, std::string, std::string>;
    // 克隆键还需快照号，避免不同版本的错误互相覆盖。
    using clone_key_t = std::tuple<std::string, std::string, std::string, uint64_t>;
    // 主路径分别记录已输出的头和克隆。
    std::set<head_key_t> emitted_primary_head;
    std::set<clone_key_t> emitted_primary_clone;
    // 所有非主分片共用另一组去重集合，不会挤掉主路径记录。
    std::set<head_key_t> emitted_replica_head;
    std::set<clone_key_t> emitted_replica_clone;
    // 从内部对象标识取得头对象去重键。
    auto head_key = [](const hobject_t &h) {
      return head_key_t{h.oid.name, h.nspace, h.get_key()};
    };
    // 从错误包装中的对外标识取得克隆去重键。
    auto clone_key = [](const librados::object_id_t &o) {
      return clone_key_t{o.name, o.nspace, o.locator, uint64_t{o.snap}};
    };

    // 对同一头对象逐份检查，每轮重新收集该来源可见的克隆。
    for (const auto &[shard, scrub_map] : in) {
      // 这里按策略中的主分片分流，可能与选中的权威来源不同。
      const bool is_primary = (shard == policy.primary);

      // Obtain SnapSet, OI, and size for the head object on this shard.
      // For the primary shard we reuse the already-computed eval (which applied
      // authoritative-shard selection) to guarantee identical results to the
      // pre-replica-fix code path.  For replica shards we decode directly from
      // the raw scrub map because the replica may carry a different SnapSet.
      // 本轮快照值、解码状态和原始编码必须配套传入。
      std::optional<SnapSet> shard_snapset;
      snapset_status_t shard_snapset_status = snapset_status_t::OK;
      ceph::buffer::list shard_snapset_bl;
      // 保留头对象信息和实测字节数，供后续长度核对。
      std::optional<object_info_t> shard_head_oi;
      uint64_t shard_head_size = 0;

      // 查回第一遍选源结果，也可从其中查到副本的分片错误。
      const auto &head_eval = evals.at(oid);
      // 主路径复用跨分片评估结果，取到的属性可能来自非主副本。
      if (is_primary) {
        // Use the cached eval for the primary — same data the old code used.
        shard_snapset        = head_eval.snapset;
        shard_snapset_status = head_eval.snapset_status;
        shard_snapset_bl     = head_eval.snapset_bl;
        shard_head_oi        = head_eval.object_info;
        shard_head_size      = head_eval.size;
      } else {
        // Replica shard: decode directly from this shard's scrub map.
        // 非主路径只看这张表中的头对象。
        auto head_it = scrub_map.objects.find(oid);
        // 该副本缺头时没有本地集合可核对，跳过这一份表。
        if (head_it == scrub_map.objects.end()) {
          continue;  // Head missing on this replica shard — skip.
        }
        const auto &head_obj = head_it->second;
        // 保留本地实测长度，不借用权威分片的数据。
        shard_head_size = head_obj.size;

        auto oi_it = head_obj.attrs.find(OI_ATTR);
        // 本地对象信息存在时才尝试恢复声明长度。
        if (oi_it != head_obj.attrs.end()) {
          try {
            auto blp = oi_it->second.cbegin();
            shard_head_oi = object_info_t{};
            // 解码本副本的属性，用于核对本副本的头对象。
            decode(*shard_head_oi, blp);
          } catch (...) {
            // 解码失败后丢弃部分对象信息，分片故障已在首轮检查。
            shard_head_oi = std::nullopt;
          }
        }

        // 没有对应分片报告时不额外推定访问失败。
        const librados::shard_info_t *shard_info = nullptr;
        // 仅已生成对象报告时才有可查的分片明细。
        if (head_eval.inconsistency) {
          // 同时匹配 OSD 和分片号，定位本次扫描的来源。
          const auto shard_eval_it = std::find_if(
            head_eval.inconsistency->shards.begin(),
            head_eval.inconsistency->shards.end(),
            [&shard](const auto &p) {
              return p.first.osd == shard.osd &&
                p.first.shard == static_cast<int8_t>(shard.shard.id);
            });
          // 借用缓存内的报告，只在本轮判断是否跳过解码。
          if (shard_eval_it != head_eval.inconsistency->shards.end()) {
            shard_info = &shard_eval_it->second;
          }
        }
        // 访问失败、对象信息不可用或自身长度矛盾时，抑制该副本的快照属性解码。
        const bool skip_replica_snapset_eval =
          shard_info &&
          (shard_info->has_stat_error() ||
           shard_info->has_read_error() ||
           shard_info->has_info_missing() ||
           shard_info->has_info_corrupted() ||
           shard_info->has_obj_size_info_mismatch());

        auto ss_it = head_obj.attrs.find(SS_ATTR);
        // 此开关只控制取快照属性，后面仍会收集克隆并调用快照校验。
        if (!skip_replica_snapset_eval) {
          // 实际查过属性才把缺键标为缺失。
          if (ss_it == head_obj.attrs.end()) {
            shard_snapset_status = snapset_status_t::MISSING;
          } else {
            // 保留输入字节，解码失败时仍可判断是否收到载荷。
            shard_snapset_bl = ss_it->second;
            try {
              auto blp = ss_it->second.cbegin();
              shard_snapset = SnapSet{};
              // 按副本自身的清单检查本地克隆，避免被权威副本掩盖。
              decode(*shard_snapset, blp);
              shard_snapset_status = snapset_status_t::OK;
            } catch (...) {
              // 解码异常时明确标记损坏，避免误报为缺失。
              shard_snapset = std::nullopt;
              shard_snapset_status = snapset_status_t::CORRUPTED;
            }
          }
        }
      }

      // Collect clones for this head.
      // For the primary: include all clones from object_set (mirrors old code),
      // using the cached eval OI. Track which clones are present on the
      // primary's own scrub map so we can suppress errors for replica-only ones.
      // For replicas: only include clones present on the replica's scrub map.
      // 每轮重新建表，避免上一个副本的克隆混入本轮。
      all_clones_list_t shard_clones;
      // 主路径另存本地实际出现的克隆，供输出时过滤。
      std::set<hobject_t> primary_local_clones;  // clones in primary's scrub map
      // 从全块并集中筛出属于当前头对象的快照版本。
      for (const auto &coid : object_set) {
        // 仅名称相同还不够，必须还原出同一完整头标识。
        if (!coid.is_snap() || coid.get_head() != oid.get_head()) {
          continue;
        }
        // 主路径以并集判断清单中哪些克隆在所有副本上都缺失。
        if (is_primary) {
          // Include all clones (with eval OI) — same as old code.
          // 复用该克隆首轮选出的对象信息和长度。
          const auto &clone_eval = evals.at(coid);
          shard_clones.push_back(
            clone_info_t{coid, clone_eval.object_info, clone_eval.size});
          // Track whether this clone is locally present on the primary.
          // 仅主分片表中确实存在的克隆才进入本地集合。
          if (scrub_map.objects.count(coid)) {
            primary_local_clones.insert(coid);
          }
        } else {
          // Replica: only include clones present on this shard.
          // 非主路径按当前表查找，不能从其他副本补入缺失克隆。
          auto clone_it = scrub_map.objects.find(coid);
          // 本地未见的版本不进实测列表，以便后面发现清单缺项。
          if (clone_it == scrub_map.objects.end()) {
            continue;
          }
          clone_info_t ci;
          ci.hoid = coid;
          auto oi_it = clone_it->second.attrs.find(OI_ATTR);
          // 可读时取克隆本地声明的长度。
          if (oi_it != clone_it->second.attrs.end()) {
            try {
              auto blp = oi_it->second.cbegin();
              ci.oi = object_info_t{};
              // 解码的是该克隆的属性，不能沿用头对象信息。
              decode(*ci.oi, blp);
            } catch (...) {
              // 属性损坏仍保留实测克隆，防止混淆元数据缺失与对象缺失。
              ci.oi = std::nullopt;
            }
          }
          // 盘上长度独立保存，即使解码失败也可核对清单长度。
          ci.size = clone_it->second.size;
          shard_clones.push_back(std::move(ci));
        }
      }

      // 用本轮的头属性和克隆列表同时检查成员、长度和共享区间。
      auto result = evaluate_snapset(
        dpp,
        policy.pgid,
        policy.mode_desc,
        oid,
        shard_snapset,
        shard_snapset_status,
        shard_snapset_bl,
        shard_clones,
        shard_head_oi,
        shard_head_size);
      // Accumulate classic-format log messages only from the primary shard
      // (replica shard messages would be duplicates and are not expected by tests)
      // 仅移交主路径消息，避免多份相同的快照检查消息重复输出。
      if (is_primary) {
        for (auto &msg : result.log_messages) {
          ret.snapset_log_messages.emplace_back(std::move(msg));
        }
      }

      // Route errors: primary shard → snapset_errors (stored + counted);
      //               replica shards → replica_snapset_errors (logged only).
      // 依据当前表的角色选择独立的去重集合和报告列表。
      auto &head_seen = is_primary ? emitted_primary_head : emitted_replica_head;
      auto &clone_seen = is_primary ? emitted_primary_clone : emitted_replica_clone;
      auto &dest_head = is_primary ? ret.snapset_errors : ret.replica_snapset_errors;
      auto &dest_clone = is_primary ? ret.snapset_errors : ret.replica_snapset_errors;

      // Collect clone errors, suppressing replica-only ones for the primary path.
      // 暂存本轮结果中的指针，先过滤再决定是否需要连带输出头记录。
      std::vector<inconsistent_snapset_wrapper*> emittable_clones;
      for (auto &ce : result.clone_errors) {
        // 没有实际错误的克隆不触发头记录输出。
        if (!ce.errors) continue;
        // 主路径的输入包含副本独有克隆，输出前要检查本地是否存在。
        if (is_primary) {
          // Suppress errors for clones absent from the primary's scrub map.
          // Those are replica-only objects; their cross-shard difference is
          // already captured in object_errors.
          // 此处按名称、快照号和命名空间回查，未比较定位键。
          auto hoid_it = std::find_if(
            object_set.begin(), object_set.end(),
            [&ce](const hobject_t &h) {
              return h.oid.name == ce.object.name &&
                     h.snap == snapid_t{ce.object.snap} &&
                     h.nspace == ce.object.nspace;
            });
          // 找到对应标识但主表没有它时，不作为主路径的克隆错误输出。
          if (hoid_it != object_set.end() &&
              !primary_local_clones.count(*hoid_it)) {
            continue;  // Clone only on replica; skip for primary path.
          }
        }
        // 这些指针只用到本轮结果移出为止。
        emittable_clones.push_back(&ce);
      }

      // For the primary path, strip extra-clone references from the head entry
      // that correspond to replica-only clones (not in primary_local_clones).
      // If all extra clones were replica-only, clear EXTRA_CLONES from errors.
      // 主路径还要从头报告的多余列表中同步去掉仅在副本出现的版本。
      if (is_primary && result.head_error &&
          (result.head_error->errors &
           librados::inconsistent_snapset_t::EXTRA_CLONES)) {
        auto &extra = result.head_error->clones;
        // 就地移除满足过滤条件的快照号，保留其他错误明细。
        extra.erase(
          std::remove_if(extra.begin(), extra.end(),
            [&](uint64_t s) {
              // 以当前头的名称、命名空间和待查快照号定位克隆。
              auto it = std::find_if(
                object_set.begin(), object_set.end(),
                [&](const hobject_t &h) {
                  return h.oid.name == oid.oid.name &&
                         h.snap == snapid_t{s} &&
                         h.nspace == oid.nspace;
                });
              // 仅在找到对象且本地主表缺少它时删除该编号。
              return it != object_set.end() &&
                     !primary_local_clones.count(*it);
            }),
          extra.end());
        // 全部被过滤后只清多余克隆位，不影响头对象的其他故障。
        if (extra.empty()) {
          result.head_error->errors &=
            ~static_cast<uint64_t>(
              librados::inconsistent_snapset_t::EXTRA_CLONES);
        }
      }

      // Emit the head entry when it has its own errors OR when there are clone
      // errors for this head (matching classic OSD: head is pushed when
      // head_error.errors || soid_error_count > 0).  The head entry carries
      // the snapset payload so the caller can display partial/corrupt snapset
      // metadata alongside the clone errors (e.g. obj9/obj10/obj14 in the snaps
      // test where the head has "errors":[] but clone sizes or overlaps are off).
      // 头自身有错误或仍有克隆明细待输出时才保留头记录。
      if (result.head_error &&
          (result.head_error->errors || !emittable_clones.empty())) {
        // 同一路径同一头只取首次符合条件的报告，后续不会合并错误位。
        if (head_seen.find(head_key(oid)) == head_seen.end()) {
          dest_head.push_back(std::move(*result.head_error));
          DEBUGDPP(
            "debug snapset dest_head oid={} size={} entries={}",
            dpp,
            oid,
            dest_head.size(),
            dest_head);
          // 记下已输出的头和完整对象标识。
          head_seen.insert(head_key(oid));
          // Record the real hobject so pg_scrubber can log the object with
          // its hash; the wrapper only carries name/nspace/locator/snap.
          ret.object_hoids[oid] = oid;
        }
      }
      // 逐个移交通过过滤的克隆报告。
      for (auto *ce : emittable_clones) {
        auto key = clone_key(ce->object);
        // 多个副本命中同一克隆键时只保存首条。
        if (clone_seen.find(key) == clone_seen.end()) {
          clone_seen.insert(key);
          // 登记完整标识时还要核对定位键，区分同名同快照的对象。
          auto ce_hoid = std::find_if(
            object_set.begin(), object_set.end(),
            [ce](const hobject_t &h) {
              return h.oid.name == ce->object.name &&
                     h.snap == snapid_t{ce->object.snap} &&
                     h.nspace == ce->object.nspace &&
                     h.get_key() == ce->object.locator;
            });
          // 只有找到匹配的原始标识才建立索引。
          if (ce_hoid != object_set.end()) {
            ret.object_hoids[*ce_hoid] = *ce_hoid;
          }
          // 即便没有找回完整标识，仍保留克隆错误明细。
          dest_clone.push_back(std::move(*ce));
        }
      }
    }
  }

  // Detect orphan clones: snap objects whose head is absent from object_set.
  // These are headless clones that were missed by the head-based loop above.
  // Emit errors only for the primary shard (same as old !has_head branch).
  // 另扫一遍克隆，找出无法由任何头对象发起校验的版本。
  for (const auto &oid : object_set) {
    // 这里只处理快照版本。
    if (!oid.is_snap()) {
      continue;
    }
    // 从克隆标识推导所属头，再查所有分片的并集。
    hobject_t head = oid.get_head();
    // 任一表有头就已走过前面的分组检查。
    if (object_set.count(head)) {
      continue;  // Head exists; handled by the head-based loop above.
    }
    // Orphan clone: its head is not in any shard's scrub map.
    inconsistent_snapset_wrapper clone_error{oid};
    const auto &eval = evals.at(oid);
    // 没有可用对象信息时将该问题与无头标志一并报告。
    if (!eval.object_info) {
      clone_error.set_info_missing();
    }
    // 所有分片都无头的克隆直接进入主路径报告。
    clone_error.set_headless();
    ret.object_hoids[oid] = oid;
    ret.snapset_errors.push_back(clone_error);
  }

  // Accumulate stats last: classic scrub skips an unexpected (headless) clone
  // entirely rather than counting it against the pg's object stats.
  // 先根据主路径的无头标志构建统计排除集合。
  std::set<hobject_t> headless_clones;
  for (const auto &se : ret.snapset_errors) {
    // 普通长度或快照属性错误不会单独导致克隆被排除。
    if (!se.headless()) {
      continue;
    }
    // 按名称、命名空间和快照号回查所有匹配项，此处不区分定位键。
    for (const auto &oid : object_set) {
      if (oid.is_snap() &&
          oid.oid.name == se.object.name &&
          oid.nspace == se.object.nspace &&
          oid.snap == snapid_t{se.object.snap}) {
        headless_clones.insert(oid);
      }
    }
  }

  // 统计遍历以并集为准，不随副本数放大。
  for (const auto &oid : object_set) {
    // 无头克隆仍有错误报告，但不贡献对象数、用量或大映射告警。
    if (headless_clones.count(oid)) {
      continue;
    }
    std::optional<SnapSet> head_snapset;
    // 只为克隆查找计算共享字节所需的头集合。
    if (oid.is_snap()) {
      auto head_it = evals.find(oid.get_head());
      // 找不到头集合时不凭克隆自身长度估算独占用量。
      if (head_it != evals.end()) {
        head_snapset = head_it->second.snapset;
      }
    }
    const auto &eval = evals.at(oid);
    // 使用首轮缓存和头集合，将本对象贡献计入块统计。
    add_object_to_stats(policy, oid, eval, head_snapset, &ret.stats);

    // Collect large-omap warnings for cluster-log emission in emit_chunk_result(),
    // matching classic ScrubBackend::collect_omap_stats() behavior.
    // 告警与大对象计数使用相同的严格超限条件，这里独立保存实测值。
    if (eval.omap_keys > policy.omap_key_limit ||
        eval.omap_bytes > policy.omap_bytes_limit) {
      ret.large_omap_warnings.push_back(
        {oid,
         static_cast<uint64_t>(eval.omap_keys),
         static_cast<uint64_t>(eval.omap_bytes)});
    }
  }

  // Count errors matching classic OSD's scrub_backend.cc:
  //   (a) Per-shard: +1 for each shard whose shard_info has shallow/deep errors.
  //       Classic: shard_map[srd].errors != 0 → shallow_errors++ or deep_errors++
  //       (scrub_backend.cc:1334-1341, 1372)
  //   (b) Per-object: +1 if the object-level error flags (iow.errors) have
  //       shallow/deep errors (e.g. SIZE_MISMATCH, SNAPSET_INCONSISTENCY).
  //       Classic: object_error.has_shallow_errors() → shallow_errors++
  //       (scrub_backend.cc:1041-1045)
  // These two are additive — an object with a shard-level SIZE_MISMATCH_INFO
  // AND object-level SIZE_MISMATCH counts as 2 errors (one per category).
  // Classic counts any shard with nonzero errors that isn't deep as shallow,
  // while crimson counts it as shallow only if has_shallow_errors() is true.
  // Those should agree for the flags that are actually set.(TBD)
  // 对象报告和分片详情分层记账，不能直接用报告条数代替错误数。
  for (const auto &i: ret.object_errors) {
    // Deep errors take precedence over shallow ones (classic checks
    // has_deep_errors() first), so an entry with both counts as deep.
    // 每个分片最多贡献一次，深层错误优先于浅层错误。
    for (const auto &[shard_id, shard_info] : i.shards) {
      // 命中深层错误后不再按浅层位重复计数。
      if (shard_info.has_deep_errors()) {
        ++ret.stats.num_deep_scrub_errors;
      // 只有显式浅层错误才增加浅层计数。
      } else if (shard_info.has_shallow_errors()) {
        ++ret.stats.num_shallow_scrub_errors;
      }
    }
    // 对象自己的比较错误再独立计一次，同样深层优先。
    if (i.has_deep_errors()) {
      ++ret.stats.num_deep_scrub_errors;
    } else if (i.has_shallow_errors()) {
      ++ret.stats.num_shallow_scrub_errors;
    }
  }
  // Count primary-path snapset entries:
  //   Clone/headless entries (snap != CEPH_NOSNAP): always count when they
  //   carry errors.
  //   Head entries (snap == CEPH_NOSNAP): count when they have any errors.
  //   For content-level errors (e.g. EXTRA_CLONES, CLONE_MISSING) the per-shard
  //   object_errors loop does not fire (these are snapset-path only), so they
  //   must always be counted here.
  //   For attr-level errors (SNAPSET_MISSING or SNAPSET_CORRUPTED) on the primary
  //   shard: in a multi-copy pool the primary shard appears in object_errors and
  //   the per-shard loop already counted it (+1 per shard), so skip here to avoid
  //   double-counting.  In a single-copy pool the object is NOT in object_errors,
  //   so the attr-level error must be counted here — matching classic OSD's
  //   _scan_snaps() which increments shallow_errors at the point of decode failure
  //   regardless of pool type.
  {
  // Objects are keyed by (name, namespace, locator): the namespace does not
  // affect placement, so two objects sharing a name in different namespaces
  // hash alike and land in the same chunk.  Keying on the name alone made the
  // second one look already-counted and silently dropped its error.
  // 按名称、命名空间和定位键关联两种报告中的头对象。
  auto obj_key = [](const librados::object_id_t &o) {
    return std::tuple<std::string, std::string, std::string>{
      o.name, o.nspace, o.locator};
  };

    // Build the set of head objects already counted via the shard loop.
    // 建立已进入对象错误列表的头索引，避免重复统计属性错误。
    std::set<std::tuple<std::string, std::string, std::string>> in_object_errors;
    for (const auto &i : ret.object_errors) {
      // 克隆报告不能替所属头对象抵扣错误。
      if (i.object.snap == CEPH_NOSNAP) {
        in_object_errors.insert(obj_key(i.object));
      }
    }
    // 仅缺失和损坏两种快照属性位适用下面的去重规则。
    constexpr uint64_t snapset_attr_only_mask =
      static_cast<uint64_t>(librados::inconsistent_snapset_t::SNAPSET_MISSING) |
      static_cast<uint64_t>(librados::inconsistent_snapset_t::SNAPSET_CORRUPTED);
    // 检查主路径的每条快照报告。
    for (const auto &se : ret.snapset_errors) {
      // 仅为展示克隆上下文而附带的无错头不计数。
      if (!se.errors) continue;
      // 克隆自身的错误独立计一次浅层错误。
      if (se.object.snap != CEPH_NOSNAP) {
        // Clone or headless clone: always count.
        ++ret.stats.num_shallow_scrub_errors;
      // 头对象只要还含其他快照故障，就独立计一次。
      } else if (se.errors & ~snapset_attr_only_mask) {
        // Head has content errors (e.g. EXTRA_CLONES) not counted via shard loop.
        ++ret.stats.num_shallow_scrub_errors;
      } else {
        // Head has only attr errors (SNAPSET_MISSING/CORRUPTED).
        // Count only if NOT already in object_errors (i.e. not in a multi-copy
        // pool where the per-shard loop fired).
        // 只含属性错误时，先前未进入对象报告的头才需补计。
        if (in_object_errors.find(obj_key(se.object)) == in_object_errors.end()) {
          ++ret.stats.num_shallow_scrub_errors;
        }
      }
    }
  }
  // Count replica-shard snapset errors (SNAPSET_MISSING or SNAPSET_CORRUPTED)
  // only when the primary shard is ALSO unable to provide a clean snapset
  // (i.e. no shard has selected_oi=true for that head object).
  //
  // When the primary CAN decode its snapset (selected_oi exists), the replica's
  // snapset attr error is already counted via the per-shard loop above
  // (has_replica_snapset_shard_errors promotes the object into object_errors and
  // the shard's SNAPSET_MISSING/CORRUPTED is incremented there).  Adding it here
  // again would double-count (obj2, obj15 in the snaps-replica test).
  //
  // When NO shard has selected_oi=true (ROBJ16 in the repair test: both OSD0 and
  // OSD1 have snapset attr errors), the replica's shard error is still counted by
  // the per-shard loop, but the no-auth loop above adds one extra count for the
  // "failed to pick suitable object info" error.  In that case classic scrub also
  // increments shallow_errors once from _scan_snaps for the unreadable snapset;
  // we replicate that by counting the replica_snapset_errors entry here when the
  // corresponding head has no selected_oi shard.
  //
  // Note: inconsistent_snapset_t uses its own enum (SNAPSET_MISSING=1<<0,
  // SNAPSET_CORRUPTED=1<<1), distinct from err_t::SNAPSET_MISSING (1<<16).
  {
    // Build a set of head names whose object_errors entry has a selected_oi shard.
    // For those objects the replica shard error is already counted; skip them.
    // 按同一头对象键追踪是否已经选出权威对象信息。
    auto obj_key = [](const librados::object_id_t &o) {
      return std::tuple<std::string, std::string, std::string>{
        o.name, o.nspace, o.locator};
    };
    std::set<std::tuple<std::string, std::string, std::string>>
      heads_with_selected_oi;
    // 只从对象报告中收集明确选源成功的头。
    for (const auto &i : ret.object_errors) {
      if (i.object.snap != CEPH_NOSNAP) continue;
      // 任意分片被选中即可，不要求它是主分片。
      const bool has_sel = std::any_of(
        i.shards.begin(), i.shards.end(),
        [](const auto &p) { return p.second.selected_oi; });
      if (has_sel) {
        heads_with_selected_oi.insert(obj_key(i.object));
      }
    }
    // 快照报告与分片报告的错误位定义不同，必须使用快照枚举。
    constexpr uint64_t snapset_attr_errors =
      static_cast<uint64_t>(librados::inconsistent_snapset_t::SNAPSET_MISSING) |
      static_cast<uint64_t>(librados::inconsistent_snapset_t::SNAPSET_CORRUPTED);
    // 副本快照报告只在以下条件同时满足时补计浅层错误。
    for (const auto &se : ret.replica_snapset_errors) {
      // 忽略不含属性缺失或损坏的副本报告。
      if (!(se.errors & snapset_attr_errors)) continue;
      // 已有选中来源时沿用分片计数，避免重复累加。
      if (heads_with_selected_oi.count(obj_key(se.object))) continue;
      ++ret.stats.num_shallow_scrub_errors;
    }
  }
  // 另行核算头对象无法选出权威信息的错误。
  for (const auto &i : ret.object_errors) {
    // 检查实际选源标记，补取过头属性不等于有合格来源。
    const bool any_selected = std::any_of(
      i.shards.begin(), i.shards.end(),
      [](const auto &p) { return p.second.selected_oi; });
    // 只有未选源的头且所有分片都没有读错误时才追加一次浅层错误。
    if (!any_selected && i.object.snap == CEPH_NOSNAP &&
        !std::any_of(
          i.shards.begin(), i.shards.end(),
          [](const auto &p) {
            return p.second.has_read_error();
          })) {
      ++ret.stats.num_shallow_scrub_errors;
    }
  }
  // 完成各层去重和补计后再合成块错误总数。
  ret.stats.num_scrub_errors = ret.stats.num_shallow_scrub_errors +
    ret.stats.num_deep_scrub_errors;

  // Sort snapset_errors to match the classic OSD's omap-key order:
  // (snap ascending, then name ascending).  The classic ScrubStore writes
  // all snapset entries with the same fixed hash (0x77777777), so the omap
  // key reduces to (snap_hex, name) in lexicographic order — equivalent to
  // numeric snap ascending then name ascending.  Maintaining this order
  // ensures that rados list-inconsistent-snapset output matches expectations.
  // 主路径快照报告在块内按快照号、名称升序排列，整轮另有排序。
  std::sort(ret.snapset_errors.begin(), ret.snapset_errors.end(),
    [](const inconsistent_snapset_wrapper &a,
       const inconsistent_snapset_wrapper &b) {
      // 快照号不同先比较版本，编号相同再比较名称。
      if (a.object.snap != b.object.snap) {
        return a.object.snap < b.object.snap;
      }
      return a.object.name < b.object.name;
    });

  // 将所有结果按值交回，调用方累加统计后再移交待写摘要。
  return ret;
}

// 这个辅助函数就地更新传入的统计和历史，生产收尾另在巡检器中调用字段遍历器。
scrub_stats_update_t update_stats_from_scrub(
  bool deep,
  const object_stat_sum_t &scrubbed,
  eversion_t last_update,
  utime_t now,
  pg_history_t &history,
  pg_stat_t &pg_stats)
{
  scrub_stats_update_t ret;

  // Handle invalid stats, in case of split/merge. Only the scrub_checked_stats
  // are replaced: the other members (e.g. num_rd/num_wr) are not tracked by
  // scrub, and the deep-only scrub_maintained_stats are handled below.
  // 整体统计已失效时先重建可核对字段，不能拿失效值计算差异。
  if (pg_stats.stats_invalid) {
    // 只覆盖巡检能重新计算的成员，保留其他在线统计。
    foreach_scrub_checked_stat(
      [&pg_stats, &scrubbed](
	const auto &name, auto statptr, const auto &invalid_predicate) {
	// 按成员指针从整轮结果复制同一字段。
	pg_stats.stats.sum.*statptr = scrubbed.*statptr;
      });
    // as in PGScrubber::emit_scrub_result(): the adopted values are valid
    // 重建后清除这些分类的失效标志，使后续核对可用新值。
    pg_stats.dirty_stats_invalid = false;
    pg_stats.omap_stats_invalid = false;
    pg_stats.hitset_stats_invalid = false;
    pg_stats.hitset_bytes_stats_invalid = false;
    pg_stats.pin_stats_invalid = false;
    pg_stats.manifest_stats_invalid = false;
    // 所有相关字段都已替换，再恢复总体有效状态。
    pg_stats.stats_invalid = false;
    // 返回标志区分实际重建与普通核对。
    ret.repaired_invalid_stats = true;
  }

  auto &sum = pg_stats.stats.sum;
  // 对巡检负责维护的字段按深浅模式选择覆盖范围。
  foreach_scrub_maintained_stat(
    [deep, &sum, &scrubbed](
      const auto &name, auto statptr, bool skip_for_shallow) {
      // 深度巡检全部覆盖，浅巡检保留只在深度扫描中测得的旧值。
      if (deep || !skip_for_shallow) {
	sum.*statptr = scrubbed.*statptr;
      }
    });

  // 再把可核对字段与在线值比较，逐项记录差异。
  foreach_scrub_checked_stat(
    [&ret, &pg_stats, &sum, &scrubbed](
      const auto &name, auto statptr, const auto &invalid_predicate) {
      // 跳过单独标为无效的字段，避免用不可靠的基准报错。
      if (!invalid_predicate(pg_stats) &&
	  (scrubbed.*statptr != sum.*statptr)) {
	// 保存字段名和两端数值，不在此处覆盖有效的在线值。
	ret.stat_mismatches.push_back(fmt::format(
	  "stat mismatch for {}: scrubbed value: {}, stored pg value: {}",
	  name, scrubbed.*statptr, sum.*statptr));
	// 每个不符字段贡献一次浅层错误。
	++sum.num_shallow_scrub_errors;
      }
    });

  // must follow the stat mismatch accounting above
  // 重新合计以包含统计差异，浅巡检时还会带上旧深层错误。
  sum.num_scrub_errors =
    sum.num_shallow_scrub_errors + sum.num_deep_scrub_errors;

  // 无论是否发现错误，都记录本轮对应的 PG 更新版本和时间。
  history.last_scrub = last_update;
  history.last_scrub_stamp = now;
  // 只有深度巡检才推进最近深检的版本与时间。
  if (deep) {
    history.last_deep_scrub = last_update;
    history.last_deep_scrub_stamp = now;
  }
  // as in classic, a clean shallow scrub does not imply the absence of
  // (previously found) deep errors
  // 本轮浅层无错且所做的深检也无错才更新时间，浅巡检忽略保留的深层错误。
  if (sum.num_shallow_scrub_errors == 0 &&
      (!deep || sum.num_deep_scrub_errors == 0)) {
    history.last_clean_scrub_stamp = now;
  }

  // 统计与历史已原地更新，返回值只描述重建及核对结果。
  return ret;
}

}
