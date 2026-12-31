// -*- m_mode_desc:C++; tab-width:8; c-basic-offset:2; indent-tabs-m_mode_desc:t
// -*- vim: ts=2 sw=2 sts=2 expandtab

#include "./scrub_backend.h"

#include <algorithm>
#include <sstream>

#include <fmt/ranges.h>

#include "common/debug.h"

#include "include/utime_fmt.h"
#include "messages/MOSDRepScrubMap.h"
#include "osd/ECUtil.h"
#include "osd/ECUtilL.h"
#include "osd/OSD.h"
#include "osd/PG.h"
#include "osd/PrimaryLogPG.h"
#include "osd/osd_types_fmt.h"

#include "pg_scrubber.h"

using std::set;
using std::stringstream;
using std::vector;
using namespace Scrub;
using namespace std::chrono;
using namespace std::chrono_literals;
using namespace std::literals;

#define dout_context (m_scrubber.get_pg_cct())
#define dout_subsys ceph_subsys_osd
#undef dout_prefix

#define dout_prefix ScrubBackend::logger_prefix(_dout, this)

std::ostream& ScrubBackend::logger_prefix(std::ostream* out,
                                          const ScrubBackend* t)
{
  return t->m_scrubber.gen_prefix(*out) << " b.e.: ";
}


// ////////////////////  scrub_chunk_t  ///////////////////////////////////// //

// 本块按分片号预留 EC 摘要槽，普通复制池传零。
scrub_chunk_t::scrub_chunk_t(pg_shard_t i_am, uint32_t ec_digest_sz)
    : m_ec_digest_map{ec_digest_sz}
{
  // 先建本地空表供扫描分批填充，表存在并不表示扫描已结束。
  received_maps[i_am] = ScrubMap{};
}

// ////////////////////////////////////////////////////////////////////////// //

// for a Primary
// 主端保存本轮参与比较的分片及池策略，后续各块复用这些条件。
ScrubBackend::ScrubBackend(ScrubBeListener& scrubber,
                           PgScrubBeListener& pg,
                           pg_shard_t i_am,
                           bool repair,
                           scrub_level_t shallow_or_deep,
                           const std::set<pg_shard_t>& acting)
    : m_scrubber{scrubber}
    , m_pg{pg}
    , m_pg_whoami{i_am}
    , m_repair{repair}
    , m_depth{shallow_or_deep}
    , m_pg_id{scrubber.get_pgid()}
    // 从 PG 取得池布局，决定克隆缺失是否允许。
    , m_pool{m_pg.get_pgpool()}
    , m_incomplete_clones_allowed{m_pool.info.allow_incomplete_clones()}
    , m_conf{m_scrubber.get_pg_cct()->_conf}
    , clog{m_scrubber.get_logger()}
{
  m_formatted_id = m_pg_id.calc_name_sring();

  // 预留整个 acting 集的容量，复制时排除已单独建表的本地分片。
  m_acting_but_me.reserve(acting.size());
  std::copy_if(acting.begin(),
               acting.end(),
               std::back_inserter(m_acting_but_me),
               [i_am](const pg_shard_t& shard) { return shard != i_am; });

  // 区分复制池、普通 EC 和允许优化布局的 EC，三者校验依据不同。
  m_is_replicated = m_pool.info.is_replicated();
  m_is_optimized_ec = m_pool.info.allows_ecoptimizations();

  // EC-related:
  // 只有插件能对 CRC 编解码的深度 EC 巡检才分配跨分片校验表。
  if (!m_is_replicated && m_pg.get_ec_supports_crc_encode_decode()
      && m_depth == scrub_level_t::deep) {
    // 数据和校验分片都要参与，所以槽数取 k 加 m。
    m_ec_digest_map_size = m_pg.get_ec_sinfo().get_k_plus_m();
  }

  m_mode_desc =
    (m_repair ? "repair"sv
              : (m_depth == scrub_level_t::deep ? "deep-scrub"sv : "scrub"sv));

  // If the pool is a migration target then tolerate incomplete clones as
  // scrubbing and migration can happen at the same time and scrubbing may
  // detect clones that haven't been migrated yet
  // 迁移目标可能尚未收到完整克隆链，暂时允许缺少克隆。
  if (m_pool.info.is_migration_target()) {
    m_incomplete_clones_allowed = true;
  }
}

// for a Replica
// 副本只核对本地快照映射，无需主端的参与者列表和跨分片摘要表。
ScrubBackend::ScrubBackend(ScrubBeListener& scrubber,
                           PgScrubBeListener& pg,
                           pg_shard_t i_am,
                           bool repair,
                           scrub_level_t shallow_or_deep)
    : m_scrubber{scrubber}
    , m_pg{pg}
    , m_pg_whoami{i_am}
    , m_repair{repair}
    , m_depth{shallow_or_deep}
    , m_pg_id{scrubber.get_pgid()}
    , m_pool{m_pg.get_pgpool()}
    , m_conf{m_scrubber.get_pg_cct()->_conf}
    , clog{m_scrubber.get_logger()}
{
  m_formatted_id = m_pg_id.calc_name_sring();
  // 记录本地池的布局能力，供副本按相同格式解释对象。
  m_is_replicated = m_pool.info.is_replicated();
  m_is_optimized_ec = m_pool.info.allows_ecoptimizations();
  m_mode_desc =
    (m_repair ? "repair"sv
              : (m_depth == scrub_level_t::deep ? "deep-scrub"sv : "scrub"sv));
}

std::string ScrubBackend::extract_crcs_from_map(
    const shard_id_map<bufferlist>& map) {
  std::string crc_map_string;
  for (const auto& [srd, bl] : map) {
    crc_map_string +=
        fmt::format("[{}: 0x{}]", srd, extract_crc_from_bufferlist(bl));
  }
  return crc_map_string;
}

std::string ScrubBackend::extract_crc_from_bufferlist(
    const bufferlist& crc_buffer)
{
  // assuming the CRC is uint32_b, and that we have 8 bits per byte.
  // also assuming little-endian storage of the digest in the bufferlist
  return fmt::format(
      "{:02x}{:02x}{:02x}{:02x}", crc_buffer[3], crc_buffer[2], crc_buffer[1],
      crc_buffer[0]);
}

// 把逻辑字节数换算成当前分片的预期落盘字节数，兼容旧 EC 布局。
uint64_t ScrubBackend::logical_to_ondisk_size(uint64_t logical_size,
                                 shard_id_t shard_id,
                                 bool hinfo_present,
                                 uint64_t expected_size) const
{
  // 先按当前布局计算，后续用扫描到的实际长度判别旧格式。
  uint64_t ondisk_size = m_pg.logical_to_ondisk_size(logical_size, shard_id, false);

  // 没有哈希信息或当前布局已吻合时，无需再试旧布局。
  if (!hinfo_present || ondisk_size == expected_size) {
    return ondisk_size;
  }

  // This object does not match the expected size, but hinfo is present. In this
  // case there are valid reasons for the shard to be *either* size when using
  // optimised EC. The following function checks the expected size from legacy
  // EC.
  // 带哈希信息且长度不符的对象可能沿用旧布局。
  uint64_t legacy_ondisk_size = m_pg.logical_to_ondisk_size(logical_size, shard_id, true);
  // 只有实测长度恰好符合旧格式才接受旧值。
  if (expected_size == legacy_ondisk_size) {
    return legacy_ondisk_size;
  }

  // If this return is reached, then the size is corrupt and what we return
  // here is relevant to the error message only.  Return the non-legacy value
  // as it might be more useful in debug.
  // 两种都不匹配时仍返回当前布局的预期值，让调用者报告偏差。
  return ondisk_size;
}

// 主端确定本轮最终修复策略后同步开关，保留原巡检深度。
void ScrubBackend::update_repair_status(bool should_repair)
{
  dout(15) << __func__
           << ": repair state set to :" << (should_repair ? "true" : "false")
           << dendl;
  m_repair = should_repair;
  m_mode_desc =
    (m_repair ? "repair"sv
              : (m_depth == scrub_level_t::deep ? "deep-scrub"sv : "scrub"sv));
}

// 开始新区间时销毁上一块的比较状态，整轮累计的修复来源仍由后端持有。
void ScrubBackend::new_chunk()
{
  dout(15) << __func__ << dendl;
  // 按本地分片和本轮摘要槽数重建空块。
  this_chunk.emplace(m_pg_whoami, m_ec_digest_map_size);
}

// 返回可写的本地表，调用者在本块扫描期间逐批追加对象。
ScrubMap& ScrubBackend::get_primary_scrubmap()
{
  return this_chunk->received_maps[m_pg_whoami];
}

// 对所有已收表取对象名并集，让仅在副本存在的对象也接受检查。
void ScrubBackend::merge_to_authoritative_set()
{
  dout(15) << __func__ << dendl;
  // 只有主端汇总，且本块不能沿用上一次的对象集合。
  ceph_assert(m_scrubber.is_primary());
  ceph_assert(this_chunk->all_chunk_objects.empty() &&
              "the scrubber-backend should be empty");

  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 15>()) {
    for (const auto& rpl : m_acting_but_me) {
      dout(15) << fmt::format("{}: replica {} has {} items",
                              __func__,
                              rpl,
                              this_chunk->received_maps[rpl].objects.size())
               << dendl;
    }
  }

  // Construct the authoritative set of objects
  // 逐表提取对象标识，由有序集合消除各分片重复上报的名字。
  for (const auto& map : this_chunk->received_maps) {
    std::transform(map.second.objects.begin(),
                   map.second.objects.end(),
                   std::inserter(this_chunk->all_chunk_objects,
                                 this_chunk->all_chunk_objects.end()),
                   [](const auto& i) { return i.first; });
  }
}

// 比较阶段按本地身份取表，避免把排序最前的分片当作主端。
const ScrubMap& ScrubBackend::my_map()
{
  return this_chunk->received_maps[m_pg_whoami];
}

// 将副本消息解入本块，是否收齐由调用者随后按来源登记。
void ScrubBackend::decode_received_map(pg_shard_t from,
                                       const MOSDRepScrubMap& msg)
{
  // 从消息数据区起点读取编码的巡检表。
  auto p = const_cast<bufferlist&>(msg.get_data()).cbegin();
  // 按发送分片归档，并用本池编号解码对象标识。
  this_chunk->received_maps[from].decode(p, m_pool.id);

  dout(15) << __func__ << ": decoded map from : " << from
           << ": versions: " << this_chunk->received_maps[from].valid_through
           << " / " << msg.get_map_epoch() << dendl;
}


// 副本从本地扫描表推导快照索引修正项，交给调用者应用后再回报主端。
std::vector<snap_mapper_fix_t> ScrubBackend::replica_clean_meta(
  ScrubMap& repl_map,
  bool max_reached,
  const hobject_t& start,
  SnapMapReaderI& snaps_getter)
{
  dout(15) << __func__ << ": REPL META # " << m_cleaned_meta_map.objects.size()
           << " objects" << dendl;
  // 副本入口要求对象缓存为空，不沿用旧区间的对象。
  ceph_assert(!m_cleaned_meta_map.objects.size());
  // 清理起点以后的记录，再复制本地表，保留原表用于回传。
  m_cleaned_meta_map.clear_from(start);  // RRR how can this be required?
  m_cleaned_meta_map.insert(repl_map);
  // 非末块先分离可能跨界的尾部对象族。
  auto for_meta_scrub = clean_meta_map(m_cleaned_meta_map, max_reached);
  // 调用者将修正项组成事务，入队成功后等到应用回调才发送副本表。
  return scan_snaps(for_meta_scrub, snaps_getter);
}


// /////////////////////////////////////////////////////////////////////////////
//
//  comparing the maps
//
// /////////////////////////////////////////////////////////////////////////////

// 主端在本地扫描及副本表就绪后比较本块，分别交回错误记录和索引修正项。
objs_fix_list_t ScrubBackend::scrub_compare_maps(
  bool max_reached,
  SnapMapReaderI& snaps_getter)
{
  dout(10) << __func__ << " has maps, analyzing" << dendl;
  // 跨分片裁决只能由主端执行。
  ceph_assert(m_scrubber.is_primary());

  // construct authoritative scrub map for type-specific scrubbing

  // 先以本地对象为底稿，后续再用可信分片替换有问题的条目。
  m_cleaned_meta_map.insert(my_map());
  // 收集各端见过的全部对象，涵盖主端缺失的情况。
  merge_to_authoritative_set();

  // 比较并保存修复来源，快照检查要读取替换后的元数据。
  update_authoritative();
  // 暂留可能还缺头对象的尾组，末块则全部取出。
  auto for_meta_scrub = clean_meta_map(m_cleaned_meta_map, max_reached);

  // ok, do the pg-type specific scrubbing

  // (Validates consistency of the object info and snap sets)
  // 核对克隆链并累计对象统计，同时把摘要更新交给巡检器。
  scrub_snapshot_metadata(for_meta_scrub, m_pg_whoami);

  // 移出本块错误明细，再按同一批元数据检查本地快照索引。
  return objs_fix_list_t{std::move(this_chunk->m_inconsistent_objs),
                         scan_snaps(for_meta_scrub, snaps_getter)};
}


// 每个对象只从选定的一份扫描结果累加 OMAP 统计。
void ScrubBackend::collect_omap_stats(
    const hobject_t& ho,
    const ScrubMap::object& obj_in_smap)
{
  // 字节数和键数跨块累计，避免按副本数重复计算。
  m_omap_stats.omap_bytes += obj_in_smap.object_omap_bytes;
  m_omap_stats.omap_keys += obj_in_smap.object_omap_keys;

  // 大对象按个数累计，即使同一块已发过告警也要计数。
  if (obj_in_smap.large_omap_object_found) {
    m_omap_stats.large_omap_objects++;
    // 每块只为首个大 OMAP 发出警告。
    if (!this_chunk->m_large_omap_warning_issued) {
      this_chunk->m_large_omap_warning_issued = true;
      std::string erm = fmt::format(
	  "Large omap object found. Object: {} PG: {} Key count: {} Size "
	  "(bytes): {}\n",
	  ho, m_pg_id, obj_in_smap.large_omap_object_key_count,
	  obj_in_smap.large_omap_object_value_size);

      clog.do_log(CLOG_WARN, erm);
      dout(5) << __func__ << ": " << erm << dendl;
    }
  }
}


/*
 * update_authoritative() updates:
 *
 *  - m_auth_peers: adds the selected authoritative version for each damaged
 *    object.
 *
 *  - m_cleaned_meta_map: replaces [obj] entry with:
 *     the relevant object in the scrub-map of that selected peer
 */
// 为后续快照检查整理元数据，并保存跨块修复所需的可信记录。
void ScrubBackend::update_authoritative()
{
  dout(10) << __func__ << dendl;

  // 没有其他参与分片时无法交叉比较，仍须统计本地 OMAP。
  if (m_acting_but_me.empty()) {
    // nothing to fix. Just count OMAP stats
    // (temporary code - to be removed once scrub_compare_maps()
    //  is modified to process object-by-object)
    // 此时并集中的每个对象都应能从本地表找到。
    for (const auto& ho : this_chunk->all_chunk_objects) {
      const auto it = my_map().objects.find(ho);
      // all objects in the authoritative set should be there, in the
      // map of the sole OSD
      ceph_assert(it != my_map().objects.end());
      // 单份表直接提供统计，完成后跳过选源。
      collect_omap_stats(ho, it->second);
    }
    return;
  }

  // 多分片逐对象裁决，生成需要保留来源的对象列表。
  compare_smaps();  // note: might cluster-log errors

  // for each object in this chunk's authoritative map:
  // update the session-wide m_auth_peers with the selected auth peer
  // 逐对象取可信列表尾项，不能把本块的迭代器保存到下一块。
  for (const auto& [obj, peers] : this_chunk->authoritative) {
    // 复制扫描记录和来源身份，供整轮结束时提取恢复版本。
    m_auth_peer.emplace(
	obj, std::make_pair(
		 this_chunk->received_maps[peers.back()].objects.at(obj),
		 peers.back()));

    // 先移除可能损坏的本地记录，再插入可信记录，也能补上本地缺项。
    m_cleaned_meta_map.objects.erase(obj);
    m_cleaned_meta_map.objects.insert(
	*(this_chunk->received_maps[peers.back()].objects.find(obj)));
  }
}


// 整轮收尾时把缺失和不一致的分片登记给 PG，返回登记的分片次数。
int ScrubBackend::scrub_process_inconsistent()
{
  dout(20) << fmt::format(
		  "{}: {} (m_repair:{}) good peers tbl #: {}", __func__,
		  m_mode_desc, m_repair, m_auth_peer.size())
	   << dendl;

  // 调用者须已找到至少一个可供恢复的对象。
  ceph_assert(!m_auth_peer.empty());
  // authoritative only store objects which are missing or inconsistent.

  // some tests expect an error message that does not contain the __func__ and
  // PG:
  auto err_msg = fmt::format(
      "{} {} {} missing, {} inconsistent objects", m_formatted_id, m_mode_desc,
      m_missing.size(), m_inconsistent.size());

  dout(4) << err_msg << dendl;
  clog.error() << err_msg;

  // 只有最终仍允许修复时才能改变 PG 的缺失状态。
  ceph_assert(m_repair);
  int fixed_cnt{0};

  // 按保存了可信来源的对象逐个处理，同一对象可能同时有两类坏分片。
  for (const auto& [hobj, auth_peer] : m_auth_peer) {

    auto missing_entry = m_missing.find(hobj);

    // 对完全缺少对象的分片，按可信版本登记待恢复项。
    if (missing_entry != m_missing.end()) {
      repair_object(
          hobj, auth_peer.second, auth_peer.first,
          missing_entry->second);
      // 按目标分片计数，此时尚未收到数据恢复完成通知。
      fixed_cnt += missing_entry->second.size();
    }

    // 已有对象但内容异常的分片也通过缺失机制重建。
    if (m_inconsistent.contains(hobj)) {
      repair_object(
          hobj, auth_peer.second, auth_peer.first,
	  m_inconsistent[hobj]);
      // 第二类目标独立计入本轮修复数。
      fixed_cnt += m_inconsistent[hobj].size();
    }
  }
  return fixed_cnt;
}


// 用可信对象的版本指定恢复目标，实际恢复由 PG 驱动。
void ScrubBackend::repair_object(
    const hobject_t& soid,
    pg_shard_t ok_peer,
    const ScrubMap::object& ok_object_smap,
    const set<pg_shard_t>& bad_peers)
{
  dout(10)
      << fmt::format(
	     "repair_object {} bad_peers osd.{{{}}}, peer used as auth: {}",
	     soid, bad_peers, ok_peer)
      << dendl;

  object_info_t oi;
  try {
    bufferlist bv;
    // 从保留的扫描记录取对象信息，缺属性时空缓冲也会进入解码。
    if (ok_object_smap.attrs.count(OI_ATTR)) {
      bv = ok_object_smap.attrs.find(OI_ATTR)->second;
    }
    auto bliter = bv.cbegin();
    // 恢复要求的是对象版本，不能拿巡检表的覆盖版本代替。
    decode(oi, bliter);
  // 可信记录无法解码就没有安全的目标版本，此路径直接中止。
  } catch (...) {
    dout(0) << __func__
	    << ": Need version of replica, bad object_info_t: " << soid
	    << dendl;
    ceph_abort();
  }

  // 主端自身也可能需要从其他分片恢复。
  if (bad_peers.contains(m_pg_whoami)) {
    // We should only be scrubbing if the PG is clean.
    // 标记主端缺失前要求当前没有等待不可读对象的请求。
    ceph_assert(!m_pg.is_waiting_for_unreadable_object());
    dout(10) << fmt::format("{}: note: primary marked as missing", __func__)
             << dendl;
  }

  // 把整组坏分片及目标版本交给 PG，PG 在本地分别更新主端日志缺失集或对端缺失表，并重算恢复来源。
  m_pg.force_object_missing(ScrubberPasskey{}, bad_peers, soid, oi.version);
}


// /////////////////////////////////////////////////////////////////////////////
//
// components formerly of PGBackend::be_compare_scrubmaps()
//
// /////////////////////////////////////////////////////////////////////////////

// 选源时分别处理缺失、校验失败、无错但不能选和可用四种结果。
using usable_t = shard_as_auth_t::usable_t;


// 同版本候选按对象信息中已记录的数据和 OMAP 摘要项数打破平局。
static inline int dcount(const object_info_t& oi)
{
  return (oi.is_data_digest() ? 1 : 0) + (oi.is_omap_digest() ? 1 : 0);
}

// 逐分片筛选可信对象信息，并保留落选分片的检查结果。
auth_selection_t ScrubBackend::select_auth_object(const hobject_t& ho,
                                                  stringstream& errstream)
{
  // Create a list of shards (with the Primary first, so that it will be
  // auth-copy, all other things being equal)

  /// \todo: consider sorting the candidate shards by the conditions for
  /// selecting best auth source below. Then - stopping on the first one
  /// that is auth eligible.
  /// This creates an issue with 'digest_match' that should be handled.
  std::list<pg_shard_t> shards;

  // 先收集所有远端分片，避免重复加入本地分片。
  for (const auto& [srd, smap] : this_chunk->received_maps) {
    if (srd != m_pg_whoami) {
      shards.push_back(srd);
    }
  }
  // 本地排首位，版本与摘要项数都相同时保留先遇到的候选。
  shards.push_front(m_pg_whoami);

  auth_selection_t ret_auth;
  // 以尾迭代器表示尚无来源，只有成功选中后才能解引用。
  ret_auth.auth = this_chunk->received_maps.end();
  eversion_t auth_version;

  // 即使已有候选也要检查其余分片，才能发现摘要分歧。
  for (auto& l : shards) {

    // 单片检查同时填充错误位和本次可用的实测摘要。
    auto shard_ret = possible_auth_shard(ho, l, ret_auth.shard_map);

    // digest_match will only be true if computed digests are the same
    // 已有非零版本且两侧都有实测摘要才比较，落选分片也可能提供证据。
    if (auth_version != eversion_t() &&
        ret_auth.auth->second.objects.at(ho).digest_present &&
        shard_ret.digest.has_value() &&
        ret_auth.auth->second.objects.at(ho).digest != *shard_ret.digest) {

      // 一旦发现分歧就保留该事实，后续换源也不清除。
      ret_auth.digest_match = false;
      dout(10) << fmt::format(
                    "{}: digest_match = false, {} data_digest 0x{:x} != "
                    "data_digest 0x{:x}",
                    __func__,
                    ho,
                    ret_auth.auth->second.objects.at(ho).digest,
                    *shard_ret.digest)
               << dendl;
    }

    dout(20)
      << fmt::format("{}: {} shard {} got:{:D}", __func__, ho, l, shard_ret)
      << dendl;

    // 校验失败的分片要保留具体原因，不能参与版本竞争。
    if (shard_ret.possible_auth == shard_as_auth_t::usable_t::not_usable) {

      // Don't use this particular shard due to previous errors
      // XXX: For now we can't pick one shard for repair and another's object
      // info or snapset

      ceph_assert(shard_ret.error_text.length());
      errstream << m_pg_id.pgid << " shard " << l << " soid " << ho << " : "
                << shard_ret.error_text << "\n";

    // 表里没有该对象，缺失归类留给后续逐片比较。
    } else if (shard_ret.possible_auth ==
               shard_as_auth_t::usable_t::not_found) {

      // do not emit the returned error message to the log
      dout(15) << fmt::format("{}: {} not found on shard {}", __func__, ho, l)
               << dendl;
    // 无错但不具备选源资格的分片不参与排序。
    } else if (shard_ret.possible_auth == shard_as_auth_t::usable_t::not_usable_no_err) {
      dout(20) << fmt::format("{}: skipping not_usable_no_err {} {} {}",
                        __func__,
                        l,
                        shard_ret.oi.version,
                        shard_ret.oi.soid)
               << dendl;
    } else {

      dout(30) << fmt::format("{}: consider using {} srv: {} oi soid: {}",
                              __func__,
                              l,
                              shard_ret.oi.version,
                              shard_ret.oi.soid)
               << dendl;

      // consider using this shard as authoritative. Is it more recent?

      // 优先选择版本较新的记录，同版本仅在摘要项更多时换源。
      if (auth_version == eversion_t() || shard_ret.oi.version > auth_version ||
          (shard_ret.oi.version == auth_version &&
           dcount(shard_ret.oi) > dcount(ret_auth.auth_oi))) {

        dout(20) << fmt::format("{}: using {} moved auth oi {:p} <-> {:p}",
                                __func__,
                                l,
                                (void*)&ret_auth.auth_oi,
                                (void*)&shard_ret.oi)
                 << dendl;

        // 同步保存来源表、分片身份和解码后的对象信息，供后续比较共用。
        ret_auth.auth = shard_ret.auth_iter;
        ret_auth.auth_shard = ret_auth.auth->first;
        ret_auth.auth_oi = shard_ret.oi;
        auth_version = shard_ret.oi.version;
        ret_auth.is_auth_available = true;
      }
    }
  }

  dout(10) << fmt::format("{}: selecting osd {} for obj {} with oi {}",
                          __func__,
                          ret_auth.auth_shard,
                          ho,
                          ret_auth.auth_oi)
           << dendl;

  return ret_auth;
}

// 用成员函数指针把具体错误位交给通用检查函数设置。
using set_sinfo_err_t = void (shard_info_wrapper::*)();

inline static const char* sep(bool& prev_err)
{
  if (prev_err) {
    return ", ";
  } else {
    prev_err = true;
    return "";
  }
}

// retval: should we continue with the tests
// 记录命中的分片错误，返回值决定调用者是否还可继续检查。
static inline bool dup_error_cond(bool& prev_err,
                                  bool continue_on_err,
                                  bool pred,
                                  shard_info_wrapper& si,
                                  set_sinfo_err_t sete,
                                  std::string_view msg,
                                  stringstream& errstream)
{
  // 条件命中才写错误位并追加原因。
  if (pred) {
    (si.*sete)();
    errstream << sep(prev_err) << msg;
    // 可继续的错误允许收集更多证据，致命错误让调用者提前返回。
    return continue_on_err;
  }
  return true;
}

/**
 * calls a shard_info_wrapper function, but only if the error predicate is
 * true.
 * Returns a copy of the error status.
 */
// 将判断结果写入分片错误位，同时原样返回条件供外层归类。
static inline bool test_error_cond(bool error_pred,
                                   shard_info_wrapper& si,
                                   set_sinfo_err_t sete)
{
  if (error_pred) {
    (si.*sete)();
  }
  return error_pred;
}

// 检查单个分片能否提供可信对象信息，同时保留分片错误供后续汇总。
shard_as_auth_t ScrubBackend::possible_auth_shard(const hobject_t& obj,
                                                  const pg_shard_t& srd,
                                                  shard_info_map_t& shard_map)
{
  //  'maps' (originally called with this_chunk->maps): this_chunk->maps
  //  'auth_oi' (called with 'auth_oi', which wasn't initialized at call site)
  //     - create and return
  //  'shard_map' - the one created in select_auth_object()
  //     - used to access the 'shard_info'

  // 分片来自本块已收表的键，按该键定位扫描结果。
  const auto j = this_chunk->received_maps.find(srd);
  const auto& j_shard = j->first;
  const auto& j_smap = j->second;
  auto i = j_smap.objects.find(obj);
  // 未找到对象时只返回缺失状态，后续比较统一记账。
  if (i == j_smap.objects.end()) {
    return shard_as_auth_t{};
  }
  const auto& smap_obj = i->second;

  // 只有找到对象才在候选阶段创建该分片的检查记录。
  auto& shard_info = shard_map[j_shard];
  // 按 PG 本地身份标注主端，与最终选中哪份对象信息无关。
  if (j_shard == m_pg_whoami) {
    shard_info.primary = true;
  }

  stringstream errstream;  // for this shard

  bool err{false};
  // 读取错误排除候选资格，但仍可继续检查已有元数据。
  dup_error_cond(err,
                 true,
                 smap_obj.read_error,
                 shard_info,
                 &shard_info_wrapper::set_read_error,
                 "candidate had a read error"sv,
                 errstream);
  // 单独保留扫描阶段发现的 EC 哈希不符。
  dup_error_cond(err,
                 true,
                 smap_obj.ec_hash_mismatch,
                 shard_info,
                 &shard_info_wrapper::set_ec_hash_mismatch,
                 "candidate had an ec hash mismatch"sv,
                 errstream);
  // EC 长度异常与哈希异常可同时出现。
  dup_error_cond(err,
                 true,
                 smap_obj.ec_size_mismatch,
                 shard_info,
                 &shard_info_wrapper::set_ec_size_mismatch,
                 "candidate had an ec size mismatch"sv,
                 errstream);

  // 无法取得对象状态时不能再依赖大小或属性，立即结束该候选。
  if (!dup_error_cond(err,
                      false,
                      smap_obj.stat_error,
                      shard_info,
                      &shard_info_wrapper::set_stat_error,
                      "candidate had a stat error"sv,
                      errstream)) {
    // With stat_error no further checking
    // We don't need to also see a missing_object_info_attr
    return shard_as_auth_t{errstream.str()};
  }

  // We won't pick an auth copy if the snapset is missing or won't decode.
  // 此路径只应接收头对象或克隆。
  ceph_assert(!obj.is_snapdir());

  // 头对象所在分片未被池标为非主分片时才要求快照集，与当前 PG 主端身份分开判断。
  if (obj.is_head() && !m_pg.get_is_nonprimary_shard(j_shard)) {
    auto k = smap_obj.attrs.find(SS_ATTR);
    // 缺少快照集时记录缺项并跳过解码，仍继续检查其他属性。
    if (dup_error_cond(err,
                       false,
                       (k == smap_obj.attrs.end()),
                       shard_info,
                       &shard_info_wrapper::set_snapset_missing,
                       "candidate had a missing snapset key"sv,
                       errstream)) {
      const bufferlist& ss_bl = k->second;
      SnapSet snapset;
      try {
        auto bliter = ss_bl.cbegin();
        // 试解码以区分属性存在与内容可读。
        decode(snapset, bliter);
      } catch (...) {
        // invalid snapset, probably corrupt
        // 快照集损坏会使该候选落选，但不阻止收集对象信息错误。
        dup_error_cond(err,
                       false,
                       true,
                       shard_info,
                       &shard_info_wrapper::set_snapset_corrupted,
                       "candidate had a corrupt snapset"sv,
                       errstream);
      }
    } else {
      // debug@dev only
      dout(30) << fmt::format(
                    "{} missing snap addr: {:p} shard_info: {:p} er: {:x}",
                    __func__,
                    (void*)&smap_obj,
                    (void*)&shard_info,
                    shard_info.errors)
               << dendl;
    }
  }

  // 只有后端要求哈希信息时才把缺少该属性视为错误。
  if (m_pg.get_is_hinfo_required()) {
    auto k = smap_obj.attrs.find(ECLegacy::ECUtilL::get_hinfo_key());
    // 缺项时不能解引用查找结果。
    if (dup_error_cond(err,
                       false,
                       (k == smap_obj.attrs.end()),
                       shard_info,
                       &shard_info_wrapper::set_hinfo_missing,
                       "candidate had a missing hinfo key"sv,
                       errstream)) {
      const bufferlist& hk_bl = k->second;
      ECLegacy::ECUtilL::HashInfo hi;
      try {
        auto bliter = hk_bl.cbegin();
        // 用旧 EC 哈希信息格式验证属性内容。
        decode(hi, bliter);
      } catch (...) {
        // 解码失败与缺项分开标记，供错误报告区分。
        dup_error_cond(err,
                       false,
                       true,
                       shard_info,
                       &shard_info_wrapper::set_hinfo_corrupted,
                       "candidate had a corrupt hinfo"sv,
                       errstream);
      }
    }
  }

  object_info_t oi;

  {
    // 每个候选都必须能提供对象身份、逻辑大小和版本。
    auto k = smap_obj.attrs.find(OI_ATTR);
    // 缺少对象信息就无法参加版本比较，直接返回已有原因。
    if (!dup_error_cond(err,
                        false,
                        (k == smap_obj.attrs.end()),
                        shard_info,
                        &shard_info_wrapper::set_info_missing,
                        "candidate had a missing info key"sv,
                        errstream)) {
      // no object info on object, probably corrupt
      return shard_as_auth_t{errstream.str()};
    }

    try {
      auto bliter = k->second.cbegin();
      // 从属性恢复用于选源的对象信息。
      decode(oi, bliter);
    } catch (...) {
      // invalid object info, probably corrupt
      // 编码损坏时停止使用这份对象信息。
      if (!dup_error_cond(err,
                          false,
                          true,
                          shard_info,
                          &shard_info_wrapper::set_info_corrupted,
                          "candidate had a corrupt info"sv,
                          errstream)) {
        return shard_as_auth_t{errstream.str()};
      }
    }

    // 属性内的对象名必须与扫描键相同，防止借用其他对象的版本。
    if (!dup_error_cond(err,
                        false,
                        (oi.soid != obj),
                        shard_info,
                        &shard_info_wrapper::set_info_corrupted,
                        "candidate info oid mismatch"sv,
                        errstream)) {
      return shard_as_auth_t{errstream.str()};
    }
  }

  // 按当前分片换算逻辑长度，并用哈希属性和实测字节数尝试兼容旧布局。
  uint64_t ondisk_size = logical_to_ondisk_size(oi.size, srd.shard,
    smap_obj.attrs.contains(ECUtil::get_hinfo_key()),
    smap_obj.size);
  // 长度矛盾会排除候选，但仍能保留其数据摘要用于交叉检查。
  if (test_error_cond(smap_obj.size != ondisk_size, shard_info,
                      &shard_info_wrapper::set_obj_size_info_mismatch)) {

    errstream << sep(err) << "candidate size " << smap_obj.size << " info size "
              << ondisk_size << " mismatch";
  }

  std::optional<uint32_t> digest;
  // 用是否存在区分没有摘要与摘要值恰好为零。
  if (smap_obj.digest_present) {
    digest = smap_obj.digest;
  }

  // 任何已记录的分片错误都会阻止选源，已取得的摘要仍可返回。
  if (shard_info.errors) {
    ceph_assert(err);
    return shard_as_auth_t{errstream.str(), digest};
  }

  ceph_assert(!err);
  // note that the error text is made available to the caller, even
  // for a successful shard selection.
  // Non-primary shards cannot be used as authoritative, but this is not
  // considered a failure.
  // 无错的非主 EC 分片仍参与比对，但不能提供权威对象信息。
  return shard_as_auth_t{oi, j, errstream.str(), digest,
                         m_pg.get_is_nonprimary_shard(j_shard)};
}

// re-implementation of PGBackend::be_compare_scrubmaps()
// 遍历本块对象并集，每个名字只裁决一次。
void ScrubBackend::compare_smaps()
{
  dout(10) << __func__
           << ": authoritative-set #: " << this_chunk->all_chunk_objects.size()
           << dendl;

  std::for_each(this_chunk->all_chunk_objects.begin(),
                this_chunk->all_chunk_objects.end(),
                [this](const auto& ho) {
                  // 比较会直接累计错误和修复项，返回的可选文本只用于报告。
                  if (auto maybe_clust_err = compare_obj_in_maps(ho);
                      maybe_clust_err) {
                    clog.error() << *maybe_clust_err;
                  }
                });
}

// 用各区首份可用的相对分片摘要检查 EC 数据与首个校验分片是否相符。
void ScrubBackend::setup_ec_digest_map(auth_selection_t& auth_selection,
                                       const hobject_t& ho) {
  // 复制池不使用条带编码关系。
  ceph_assert(!m_is_replicated);

  // 摘要表按对象复用，先清掉上一个对象的内容。
  this_chunk->m_ec_digest_map.clear();

  // 有有效候选版本且深巡检插件支持 CRC 编解码时才尝试重编码。
  if (auth_selection.auth_oi.version != eversion_t() &&
      !m_is_replicated && m_pg.get_ec_supports_crc_encode_decode() &&
      m_depth == scrub_level_t::deep) {
    shard_id_set available_shards;

    // find_corrupt_zone_copies() compares the copies of a relative shard in
    // different zones; keep the first one.
    // 逐区遍历，同一相对位置可能有多个物理副本。
    for (const auto& digests : collect_ec_zone_digests(ho, auth_selection)) {
      for (const auto& [rel_shard, bl] : digests) {
        // 只保留首份摘要，同时记录可用于解码的位置。
        if (!this_chunk->m_ec_digest_map.contains(rel_shard)) {
          available_shards.insert(rel_shard);
          this_chunk->m_ec_digest_map[rel_shard] = bl;
        }
      }
    }

    // 没有摘要时不推断数据是否损坏。
    if (available_shards.size() != 0) {
      // 先询问插件现有分片能否解码。
      if (m_pg.ec_can_decode(available_shards)) {
        // 可解码仍可能缺少校验所需的位置，此时清表并放弃这次比较。
        if (!m_pg.get_ec_sinfo().can_check_crcs(available_shards)) {
          dout(10) << fmt::format(
                          "{}: {} - cannot check parity CRC, only received "
                          "shards ({})",
                          __func__, ho, available_shards)
                   << dendl;
          this_chunk->m_ec_digest_map.clear();
          return;
        }

        // Create a crc for a zero buffer the size of the auth shard
        // Which is the size which CRCs for all shards resemble after padding
        bufferlist crc_bl;
        // 以对应分片长度的全零数据计算 CRC，作为异或校正值。
        uint32_t zero_data_crc = ceph_crc32c_zeros(
            -1, logical_to_ondisk_size(auth_selection.auth_oi.size,
                                       auth_selection.auth_shard.shard));

        // 按数据分片顺序逐字节校正四字节摘要。
        for (const auto& shard_id : m_pg.get_ec_sinfo().get_data_shards()) {
          for (std::size_t i = 0; i < sizeof(zero_data_crc); i++) {
            this_chunk->m_ec_digest_map.at(shard_id).c_str()[i] =
                this_chunk->m_ec_digest_map.at(shard_id)[i] ^
                retrieve_byte(zero_data_crc, i);
          }
          // 拼接校正后的摘要作为编码输入。
          crc_bl.append(this_chunk->m_ec_digest_map.at(shard_id));
        }

        // 由 PG 按当前 acting 集的 EC 规则生成预期校验摘要。
        shard_id_map<bufferlist> encoded_crcs =
            m_pg.ec_encode_acting_set(crc_bl);
        size_t digest_length = sizeof(zero_data_crc);

        // 对编号为 k 的首个校验分片做同样的异或校正。
        for (std::size_t i = 0; i < digest_length; i++) {
          this_chunk->m_ec_digest_map.at(shard_id_t(m_pg.get_ec_sinfo().get_k()))
              .c_str()[i] = this_chunk->m_ec_digest_map.at(shard_id_t(
                                m_pg.get_ec_sinfo().get_k()))[i] ^
                            retrieve_byte(zero_data_crc, i);
        }

        // 这里只比较首个校验分片的四个字节，不能据此定位坏片。
        if (!std::equal(
                encoded_crcs[shard_id_t(m_pg.get_ec_sinfo().get_k())].begin(),
                std::next(encoded_crcs[shard_id_t(m_pg.get_ec_sinfo().get_k())]
                              .begin(),
                          digest_length),
                this_chunk
                    ->m_ec_digest_map[shard_id_t(m_pg.get_ec_sinfo().get_k())]
                    .begin())) {
          // 记录摘要存在分歧，后续还要按区检查条带。
          auth_selection.digest_match = false;

          dout(10)
              << fmt::format(
                     "{}: {} - Cannot re-encode shards. {} != {}."
                     " CRC Encoding Result: {}. Actual CRCs: {}",
                     __func__, ho,
                     extract_crc_from_bufferlist(
                         encoded_crcs[shard_id_t(m_pg.get_ec_sinfo().get_k())]),
                     extract_crc_from_bufferlist(
                         this_chunk->m_ec_digest_map.at(shard_id_t(
                             m_pg.get_ec_sinfo().get_k()))),
                     extract_crcs_from_map(encoded_crcs),
                     extract_crcs_from_map(this_chunk->m_ec_digest_map))
              << dendl;
        }
      // 分片不足以解码时跳过重编码，不把证据不足判为不一致。
      } else {
        dout(10) << fmt::format(
                        "{}: Cannot decode missing shards in pg {} "
                        "when only shards {} were received. Ignoring.",
                        __func__, m_pg_whoami, available_shards)
                 << dendl;
      }
    }
  }
}

// 对一个对象完成选源、逐片比较和错误归档，返回需要上报的文字。
std::optional<std::string> ScrubBackend::compare_obj_in_maps(
  const hobject_t& ho)
{
  // clear per-object data:
  // 缺失集合、异常集合和摘要修正标志仅属于当前对象。
  m_current_obj = object_scrub_data_t{};

  stringstream candidates_errors;
  // 先校验各候选自身，再按版本和摘要项数选出比较基准。
  auto auth_res = select_auth_object(ho, candidates_errors);
  if (candidates_errors.str().size()) {
    // a collection of shard-specific errors detected while
    // finding the best shard to serve as authoritative
    clog.error() << candidates_errors.str();
  }

  // EC 对象另按编码关系检查摘要，函数内部过滤不适用的巡检。
  if (!m_is_replicated) {
    setup_ec_digest_map(auth_res, ho);
  }

  inconsistent_obj_wrapper object_error{ho};
  // 找不到可信对象信息时无法按版本修复，保留错误后提前返回。
  if (!auth_res.is_auth_available) {
    // no auth selected
    // 以零表示没有可报告的可信用户版本。
    object_error.set_version(0);
    // 汇集缺失及候选错误，并更新各分片对应的浅检和深检计数。
    object_error.set_auth_missing(ho,
                                  this_chunk->received_maps,
                                  auth_res.shard_map,
                                  this_chunk->m_error_counts.shallow_errors,
                                  this_chunk->m_error_counts.deep_errors,
                                  m_pg_whoami);

    // 对象级错误另计一次，深检错误优先。
    if (object_error.has_deep_errors()) {
      this_chunk->m_error_counts.deep_errors++;
    } else if (object_error.has_shallow_errors()) {
      this_chunk->m_error_counts.shallow_errors++;
    }

    // 先保存结构化明细，再返回选源失败的原因。
    this_chunk->m_inconsistent_objs.push_back(std::move(object_error));
    return fmt::format("{} soid {} : failed to pick suitable object info\n",
                       m_scrubber.get_pgid().pgid,
                       ho);
  }

  stringstream errstream;
  auto& auth = auth_res.auth;

  // an auth source was selected
  // 成功后才可从选中表按对象名取得扫描记录。
  const ScrubMap::object& auth_object = auth->second.objects.at(ho);

  // collect some OMAP statistics based on the selected version of the object
  // 只按选中的一份记录累计 OMAP，避免多副本重复计数。
  collect_omap_stats(ho, auth_object);

  // 错误报告使用用户版本，恢复时另取内部版本。
  object_error.set_version(auth_res.auth_oi.user_version);
  ceph_assert(!m_current_obj.fix_digest);

  // 逐片划分可信来源和仅有对象级差异的分片。
  auto [auths, objerrs] =
    match_in_shards(ho, auth_res, object_error, errstream);

  // 如果比较后没有完全一致的来源，再判断能否从对象级差异中选取。
  auto opt_ers =
    for_empty_auth_list(std::move(auths),
                        std::move(objerrs),
                        auth,
                        ho,
                        errstream);

  // 有可用来源时才整理恢复目标或安排摘要更新。
  if (opt_ers.has_value()) {

    // At this point auth_list is populated, so we add the object error
    // shards as inconsistent.
    inconsistents(ho,
                  auth_object,
                  auth_res.auth_oi,
                  std::move(*opt_ers),
                  errstream);
  // 连备用来源也没有时只报告，不能登记恢复任务。
  } else {

    // both the auth & errs containers are empty
    errstream << m_pg_id << " soid " << ho << " : empty auth list\n";
  }

  // 这里补计对象级错误，逐片错误已在比较时累计。
  if (object_error.has_deep_errors()) {
    this_chunk->m_error_counts.deep_errors++;
  } else if (object_error.has_shallow_errors()) {
    this_chunk->m_error_counts.shallow_errors++;
  }

  // 对象本身或任一分片有错误都要保留明细。
  if (object_error.errors || object_error.union_shards.errors) {
    this_chunk->m_inconsistent_objs.push_back(std::move(object_error));
  }

  // 没有额外说明时省去上层的集群日志。
  if (errstream.str().empty()) {
    return std::nullopt;
  } else {
    return errstream.str();
  }
}


// 当完全可信的列表为空时，尝试保留一个只有对象级差异的来源。
std::optional<ScrubBackend::auth_and_obj_errs_t>
ScrubBackend::for_empty_auth_list(std::list<pg_shard_t>&& auths,
                                  std::set<pg_shard_t>&& obj_errors,
                                  shard_to_scrubmap_t::const_iterator auth,
                                  const hobject_t& ho,
                                  stringstream& errstream)
{
  // 已有可信分片就原样交回两组结果。
  if (auths.empty()) {
    // 两组都为空时不能把有分片错误的对象强行当作来源。
    if (obj_errors.empty()) {
      errstream << m_pg_id << " soid " << ho
                << " : failed to pick suitable auth object\n";
      return std::nullopt;
    }
    // Object errors exist and nothing in auth_list
    // Prefer the auth shard, otherwise take first from list.
    pg_shard_t shard;
    // 优先保留最初选中的对象信息来源，否则取集合首项。
    if (obj_errors.count(auth->first)) {
      shard = auth->first;
    } else {
      shard = *(obj_errors.begin());
    }

    // 从异常集合移除刚选出的来源，避免把它也列为恢复目标。
    auths.push_back(shard);
    obj_errors.erase(shard);
  }

  return ScrubBackend::auth_and_obj_errs_t{std::move(auths),
                                           std::move(obj_errors)};
}


/// \todo replace the errstream with a member of this_chunk. Better be a
///  fmt::buffer. Then - we can use it directly in should_fix_digest()
// 把当前对象的异常分片归入整轮记录，并决定是否另行更新摘要。
void ScrubBackend::inconsistents(const hobject_t& ho,
                                 const ScrubMap::object& auth_object,
                                 object_info_t& auth_oi,
                                 auth_and_obj_errs_t&& auth_n_errs,
                                 stringstream& errstream)
{
  // 合并未被选作来源的对象级差异和已确认的分片错误。
  m_current_obj.cur_inconsistent.insert(auth_n_errs.object_errors.begin(),
                                        auth_n_errs.object_errors.end());

  dout(15) << fmt::format(
                "{}: object errors #: {}  auth list #: {}  cur_missing #: {}  "
                "cur_incon #: {}",
                __func__,
                auth_n_errs.object_errors.size(),
                auth_n_errs.auth_list.size(),
                m_current_obj.cur_missing.size(),
                m_current_obj.cur_inconsistent.size())
           << dendl;


  // 只有实际缺失时才建立跨块缺失条目。
  if (!m_current_obj.cur_missing.empty()) {
    m_missing[ho] = m_current_obj.cur_missing;
  }
  // 已存在但内容异常的分片单独保存，收尾时也会登记为缺失。
  if (!m_current_obj.cur_inconsistent.empty()) {
    m_inconsistent[ho] = m_current_obj.cur_inconsistent;
  }

  // 逐片比较已判定可修正记录摘要时，优先使用实测值。
  if (m_current_obj.fix_digest) {

    // 此分支要求有实测数据摘要。
    ceph_assert(auth_object.digest_present);
    std::optional<uint32_t> data_digest{auth_object.digest};

    std::optional<uint32_t> omap_digest;
    // 同时携带可用的 OMAP 摘要，空值会让提交方清除对应字段。
    if (auth_object.omap_digest_present) {
      omap_digest = auth_object.omap_digest;
    }
    // 先排入本块列表，待快照元数据检查后统一提交。
    this_chunk->missing_digest.push_back(
      make_pair(ho, make_pair(data_digest, omap_digest)));
  }

  // 任一类目标非空都要保留来源，供整轮修复使用。
  if (!m_current_obj.cur_inconsistent.empty() ||
      !m_current_obj.cur_missing.empty()) {
    this_chunk->authoritative[ho] = std::move(auth_n_errs.auth_list);

  // 无异常目标且尚未排入摘要修正的复制对象才走常规补录。
  } else if (!m_current_obj.fix_digest && m_is_replicated) {

    // 比较实测值与对象信息，区分缺项和已有值冲突。
    auto is_to_fix =
      should_fix_digest(ho, auth_object, auth_oi, m_repair, errstream);

    switch (is_to_fix) {

      // 无需改写时不创建更新项。
      case digest_fixing_t::no:
        break;

      case digest_fixing_t::if_aged: {
        // 以本块开始时刻减去本地修改时间计算对象年龄。
        utime_t age = this_chunk->started - auth_oi.local_mtime;

        // \todo find out 'age_limit' only once
        // 配置给出补写摘要前要求的最小年龄，单位为秒。
        const auto age_limit = m_conf->osd_deep_scrub_update_digest_min_age;

        // 年龄恰好等于门限也跳过，只有严格超过才继续。
        if (age <= age_limit) {
          dout(20) << __func__ << ": missing digest but age (" << age
                   << ") < conf (" << age_limit << ") on " << ho << dendl;
          break;
        }
      }

        // 年龄达标后复用强制更新的组装逻辑。
        [[fallthrough]];

      case digest_fixing_t::force:

        std::optional<uint32_t> data_digest;
        // 有数据摘要就传入实测值，缺项保留为空。
        if (auth_object.digest_present) {
          data_digest = auth_object.digest;
          dout(20) << __func__ << ": will update data digest on " << ho
                   << dendl;
        }

        std::optional<uint32_t> omap_digest;
        // OMAP 摘要独立判断，不能从数据摘要存在推断其有效。
        if (auth_object.omap_digest_present) {
          omap_digest = auth_object.omap_digest;
          dout(20) << __func__ << ": will update omap digest on " << ho
                   << dendl;
        }
        // 将两种摘要作为同一个对象信息更新提交给后续阶段。
        this_chunk->missing_digest.push_back(
          make_pair(ho, make_pair(data_digest, omap_digest)));
        break;
    }
  }
}

/// \todo consider changing to use format() and to return the strings
// 决定复制对象的摘要应保持、等待年龄达标还是立即更新。
ScrubBackend::digest_fixing_t ScrubBackend::should_fix_digest(
  const hobject_t& ho,
  const ScrubMap::object& auth_object,
  const object_info_t& auth_oi,
  bool repair_flag,
  stringstream& errstream)
{
  digest_fixing_t update{digest_fixing_t::no};

  // 扫描取得数据摘要而对象信息缺项时允许按年龄补写。
  if (auth_object.digest_present && !auth_oi.is_data_digest()) {
    dout(15) << __func__ << " missing data digest on " << ho << dendl;
    update = digest_fixing_t::if_aged;
  }

  // OMAP 缺项也可独立触发按年龄补写。
  if (auth_object.omap_digest_present && !auth_oi.is_omap_digest()) {
    dout(15) << __func__ << " missing omap digest on " << ho << dendl;
    update = digest_fixing_t::if_aged;
  }

  // recorded digest != actual digest?
  // 两侧都有数据摘要才能判断记录值与实测值冲突。
  if (auth_oi.is_data_digest() && auth_object.digest_present &&
      auth_oi.data_digest != auth_object.digest) {
    errstream << m_pg_id << " recorded data digest 0x" << std::hex
              << auth_oi.data_digest << " != on disk 0x" << auth_object.digest
              << std::dec << " on " << auth_oi.soid << "\n";
    // 只有修复模式才因冲突跳过年龄门限。
    if (repair_flag)
      update = digest_fixing_t::force;
  }

  // 同样检查 OMAP 记录值，保留前面已决定的更新策略。
  if (auth_oi.is_omap_digest() && auth_object.omap_digest_present &&
      auth_oi.omap_digest != auth_object.omap_digest) {
    errstream << m_pg_id << " recorded omap digest 0x" << std::hex
              << auth_oi.omap_digest << " != on disk 0x"
              << auth_object.omap_digest << std::dec << " on " << auth_oi.soid
              << "\n";
    // 修复模式下任一种冲突都足以强制更新。
    if (repair_flag)
      update = digest_fixing_t::force;
  }

  return update;
}

// 以选定对象信息为基准逐片比较，分开返回可用来源和对象级差异。
ScrubBackend::auth_and_obj_errs_t ScrubBackend::match_in_shards(
  const hobject_t& ho,
  auth_selection_t& auth_sel,
  inconsistent_obj_wrapper& obj_result,
  stringstream& errstream)
{
  std::list<pg_shard_t> auth_list;     // out "param" to
  std::set<pg_shard_t> object_errors;  // be returned
  std::vector<shard_id_map<bufferlist>> zone_digests;
  std::map<shard_id_t, shard_id_t> corrupt_copies;
  // the copies of a shard in different zones are compared whatever the
  // plugin; checking a zone's stripe needs it to encode and decode CRCs
  // EC 插件支持 CRC 编解码时还能检查单区条带。
  const bool crc_decode =
    !m_is_replicated && m_pg.get_ec_supports_crc_encode_decode();
  // 多区深巡检即使不能解码，也能比较同一位置的多份摘要。
  if (!m_is_replicated && m_depth == scrub_level_t::deep &&
      (crc_decode || m_pool.info.get_num_zones() > 1)) {
    // 先按区整理摘要，再标出存在冲突的物理副本。
    zone_digests = collect_ec_zone_digests(ho, auth_sel);
    corrupt_copies =
      find_corrupt_zone_copies(ho, auth_sel, zone_digests, crc_decode);
  }

  // 每张表都要检查，选中对象信息的分片也可能有摘要错误。
  for (const auto& [srd, smap] : this_chunk->received_maps) {

    // 标出本次采用的对象信息，便于区分来源与 PG 主端。
    if (srd == auth_sel.auth_shard) {
      auth_sel.shard_map[auth_sel.auth_shard].selected_oi = true;
    }

    // 对象存在时才可读取大小、属性和实测摘要。
    if (smap.objects.count(ho)) {

      // the scrub-map has our object
      // 把扫描信息并入选源阶段已建立的分片记录。
      auth_sel.shard_map[srd].set_object(smap.objects.at(ho));

      // Compare
      stringstream ss;
      const auto& auth_object = auth_sel.auth->second.objects.at(ho);
      // 比较返回是否发现差异，同时可能直接设置分片错误位。
      const bool discrep_found = compare_obj_details(auth_sel.auth_shard,
                                                     auth_object,
                                                     auth_sel.auth_oi,
                                                     smap.objects.at(ho),
                                                     auth_sel.shard_map[srd],
                                                     obj_result,
                                                     ss,
                                                     ho.has_snapset(),
                                                     srd);

      // 跨区已定位的坏副本同时产生对象摘要差异和分片哈希错误。
      if (auto c = corrupt_copies.find(srd.shard); c != corrupt_copies.end()) {
        obj_result.set_data_digest_mismatch();
        auth_sel.shard_map[srd].set_ec_hash_mismatch();
        errstream << fmt::format(
            "{} shard {} soid {} : data digest differs from shard {}\n",
            m_pg_id, srd, ho, c->second);
      }

      dout(20) << fmt::format(
		    "{}: {}{} <{}:{}> shards: {} {} {}", __func__,
		    (m_repair ? "repair " : ""),
		    (m_is_replicated ? "replicated " : ""), srd,
		    (srd == auth_sel.auth_shard ? "auth" : "-"),
		    auth_sel.shard_map.size(),
		    (auth_sel.digest_match ? " digest_match " : " "),
		    (auth_sel.shard_map[srd].only_data_digest_mismatch_info()
		       ? "'info mismatch info'"
		       : ""))
	       << dendl;
      if (discrep_found) {
	dout(10) << fmt::format(
		      "{}: <{}> auth:{} ({}/{}) vs {} ({}/{}) {}", __func__, ho,
		      auth_sel.auth_shard, auth_object.omap_digest_present,
		      auth_object.omap_digest, srd,
		      smap.objects.at(ho).omap_digest_present ? true : false,
		      smap.objects.at(ho).omap_digest, ss.str())
		 << dendl;
      }

      // If all replicas match, but they don't match object_info we can
      // repair it by using missing_digest mechanism
      // 复制池修复时，若有多个分片记录且实测摘要未见分歧，可单独纠正来源的唯一数据摘要记录错误。
      if (m_repair && m_is_replicated && (srd == auth_sel.auth_shard) &&
          auth_sel.shard_map.size() > 1 && auth_sel.digest_match &&
          auth_sel.shard_map[srd].only_data_digest_mismatch_info() &&
          auth_object.digest_present) {
        // Set in missing_digests
        // 标记稍后改写对象信息，要求来源自身已有实测摘要。
        m_current_obj.fix_digest = true;
        // Clear the error
        // 去掉已转为摘要修正的错误位，避免仅因此把来源列为坏片。
        auth_sel.shard_map[srd].clear_data_digest_mismatch_info();
        errstream << m_pg_id << " soid " << ho
                  << " : repairing object info data_digest"
                  << "\n";
      }

      // Some errors might have already been set in select_auth_object()
      // 仍有分片错误时优先登记为不一致，不能作为备用来源。
      if (auth_sel.shard_map[srd].errors != 0) {

        m_current_obj.cur_inconsistent.insert(srd);
        // 每个异常分片只计一次，深检错误优先于浅检错误。
        if (auth_sel.shard_map[srd].has_deep_errors()) {
          this_chunk->m_error_counts.deep_errors++;
        } else {
          this_chunk->m_error_counts.shallow_errors++;
        }

        if (discrep_found) {
          // Only true if compare_obj_details() found errors and put something
          // in ss
          errstream << m_pg_id << " shard " << srd << " soid " << ho << " : "
                    << ss.str() << "\n";
        }

      // 只有对象级差异时暂存，等检查完所有分片再决定是否保留一个来源。
      } else if (discrep_found) {

        // Track possible shards to use as authoritative, if needed

        // There are errors, without identifying the shard
        object_errors.insert(srd);
        errstream << m_pg_id << " soid " << ho << " : " << ss.str() << "\n";

      // 完全相符且具备主分片资格的记录才进入可信列表。
      } else if (!m_pg.get_is_nonprimary_shard(srd)) {

        // XXX: The auth shard might get here that we don't know
        // that it has the "correct" data.
        auth_list.push_back(srd);
      }

    } else {

      // 表中无此对象时登记缺失，并保留该分片是否为主端。
      m_current_obj.cur_missing.insert(srd);
      auth_sel.shard_map[srd].set_missing();
      auth_sel.shard_map[srd].primary = (srd == m_pg_whoami);

      // Can't have any other errors if there is no information available
      // 缺失本身计为浅检错误，即使本轮是深巡检。
      this_chunk->m_error_counts.shallow_errors++;
      errstream << m_pg_id << " shard " << srd << " " << ho << " : missing\n";
    }
    // 将该片最终状态并入对象报告，包括缺失项。
    obj_result.add_shard(srd, auth_sel.shard_map[srd]);

    dout(20) << __func__ << ": (debug) soid " << ho << " : " << errstream.str()
             << dendl;
  }

  // 有 CRC 编解码能力时再逐区检查条带，补充对象级错误。
  for (int zone = 0; crc_decode && std::cmp_less(zone, zone_digests.size());
       ++zone) {
    check_ec_stripe_digests(ho, auth_sel, zone, zone_digests[zone],
                            obj_result, errstream);
  }

  dout(15) << fmt::format("{}: auth_list: {} #: {}; obj-errs#: {}",
                          __func__,
                          auth_list,
                          auth_list.size(),
                          object_errors.size())
           << dendl;
  // 两组结果交给调用者处理空来源和恢复目标。
  return {auth_list, object_errors};
}

// 将各物理分片的摘要按区和区内相对位置整理成编码输入。
std::vector<shard_id_map<bufferlist>> ScrubBackend::collect_ec_zone_digests(
    const hobject_t& ho,
    const auth_selection_t& auth_sel)
{
  // 取条带布局确定区数、每区槽数和编码块大小。
  const ECUtil::stripe_info_t sinfo = m_pg.get_ec_sinfo();
  std::vector<shard_id_map<bufferlist>> zone_digests(
      sinfo.get_num_zones(), shard_id_map<bufferlist>{sinfo.get_k_plus_m()});

  // 以选中来源的落盘字节数为各片补齐长度。
  uint64_t auth_length =
      this_chunk->received_maps[auth_sel.auth_shard].objects.at(ho).size;

  // 逐表取该对象，缺失的分片不给对应位置添加摘要。
  for (const auto& [srd, smap] : this_chunk->received_maps) {
    if (!smap.objects.contains(ho)) {
      continue;
    }
    // 这里直接读取扫描表的摘要字段，未另查摘要存在标志。
    uint32_t digest = smap.objects.at(ho).digest;

    uint64_t shard_length = smap.objects.at(ho).size;

    // 要求来源长度不小于当前片，才能按差值补零。
    ceph_assert(auth_length >= shard_length);
    int padding = auth_length - shard_length;
    // 较短分片只延伸零字节对应的 CRC，无需读取补齐后的数据。
    if (padding != 0) {
      digest = ceph_crc32c_zeros(digest, padding);
    }

    constexpr std::size_t length = sizeof(digest);
    char crc_bytes[length];
    // 按低字节在前的顺序拆出四字节 CRC。
    for (std::size_t i = 0; i < length; i++) {
      crc_bytes[i] = retrieve_byte(digest, i);
    }
    // 为编码器分配页对齐的分块缓冲，只在起始处写入摘要。
    ceph::bufferptr b =
        ceph::buffer::create_page_aligned(sinfo.get_chunk_size());
    b.copy_in(0, length, crc_bytes);

    // 将物理编号拆成区内位置和区号，便于比较不同区的同一位置。
    auto [rel_shard, zone] = sinfo.get_rel_shard_and_zone(srd.shard);
    zone_digests.at(zone)[rel_shard].append(b);
  }
  return zone_digests;
}

// 跨区比较同一位置的 CRC，返回可疑物理分片及其对照分片。
std::map<shard_id_t, shard_id_t> ScrubBackend::find_corrupt_zone_copies(
    const hobject_t& ho,
    const auth_selection_t& auth_sel,
    std::vector<shard_id_map<bufferlist>>& zone_digests,
    bool crc_decode)
{
  std::map<shard_id_t, shard_id_t> corrupt;
  // 单区没有可供横向比较的副本。
  if (zone_digests.size() < 2) {
    return corrupt;
  }

  // ec_stripe_mismatches() unseeds the CRCs in place, so no two maps may
  // share a buffer.
  // 深拷贝底层字节，防止试解码时的原地异或修改原表。
  auto copy_of = [](const bufferlist& bl) {
    ceph::bufferptr b = ceph::buffer::create_page_aligned(bl.length());
    bl.begin().copy(bl.length(), b.c_str());
    bufferlist copy;
    copy.append(std::move(b));
    return copy;
  };

  std::vector<bool> consistent;
  // 先独立评估每个区的条带一致性，供各位置选取参照。
  for (const auto& digests : zone_digests) {
    // 不支持解码时各区都不获一致性优先权。
    if (!crc_decode) {
      consistent.push_back(false);
      continue;
    }
    shard_id_map<bufferlist> copy{digests.max_size()};
    // 每个位置都复制到独立缓冲后再试解码。
    for (const auto& [shard, bl] : digests) {
      copy[shard] = copy_of(bl);
    }
    // 只有得到明确结果且无不匹配项才给该区一致性优先权。
    auto mismatches = ec_stripe_mismatches(ho, auth_sel, copy);
    consistent.push_back(mismatches && mismatches->empty());
  }

  // 只比缓冲开头的四字节 CRC，忽略编码块剩余空间。
  auto same_crc = [](const bufferlist& a, const bufferlist& b) {
    return std::equal(a.begin(), std::next(a.begin(), sizeof(uint32_t)),
                      b.begin());
  };

  const ECUtil::stripe_info_t sinfo = m_pg.get_ec_sinfo();
  // 每个区内位置单独选参照，不能用其他位置的多数代替。
  for (shard_id_t rel_shard : sinfo.get_all_shards()) {
    // Prefer a copy from a zone whose stripe decodes consistently, then the
    // CRC held by the most zones.
    // 统计当前各区中持有相同摘要的份数。
    auto rank = [&](int zone) {
      int holders = 0;
      for (const auto& digests : zone_digests) {
        // 缺少该位置的区不参与计票。
        if (digests.contains(rel_shard) &&
            same_crc(digests.at(rel_shard), zone_digests[zone].at(rel_shard))) {
          ++holders;
        }
      }
      // 先比较条带是否一致，再比较相同摘要的份数。
      return std::pair<bool, int>(consistent[zone], holders);
    };
    std::optional<int> ref;
    // 只在排名严格更高时换参照，平局暂留先遇到的区。
    for (int zone = 0; std::cmp_less(zone, zone_digests.size()); ++zone) {
      if (zone_digests[zone].contains(rel_shard) &&
          (!ref || rank(zone) > rank(*ref))) {
        ref = zone;
      }
    }
    // 所有区都缺少该位置时无法比较。
    if (!ref) {
      continue;
    }
    const bufferlist& ref_bl = zone_digests[*ref].at(rel_shard);
    // 逐一对照其余持有该位置的区。
    for (int zone = 0; std::cmp_less(zone, zone_digests.size()); ++zone) {
      if (zone == *ref || !zone_digests[zone].contains(rel_shard)) {
        continue;
      }
      bufferlist& bl = zone_digests[zone].at(rel_shard);
      // 只有摘要不同才记录冲突并调整后续校验输入。
      if (!same_crc(bl, ref_bl)) {
        // a copy that ranks as well as the reference leaves nothing to say
        // which is good, so both are reported and repair rebuilds both
        // 同排名无法判明哪份可信，参照分片也要列为可疑。
        if (rank(zone) == rank(*ref)) {
          corrupt.emplace(sinfo.get_abs_shard(rel_shard, *ref),
                          sinfo.get_abs_shard(rel_shard, zone));
        }
        // 用物理分片号记录冲突，供逐片比较设置错误位。
        corrupt.emplace(sinfo.get_abs_shard(rel_shard, zone),
                        sinfo.get_abs_shard(rel_shard, *ref));
        // 仅替换内存中的校验输入，后续区的排名也会读到更新值。
        bl = copy_of(ref_bl);
      }
    }
  }
  return corrupt;
}

// 依次抽走一个数据分片并试解码，返回重建摘要与原值不符的位置。
std::optional<std::set<shard_id_t>> ScrubBackend::ec_stripe_mismatches(
    const hobject_t& ho,
    const auth_selection_t& auth_sel,
    shard_id_map<bufferlist>& digests)
{
  set<shard_id_t> incorrectly_decoded_shards;

  shard_id_set shards;
  // 从实际存在的摘要槽构造可用分片集合。
  digests.populate_bitset_set(shards);

  // 当前组合不足以校验时返回无结果，与已检查且无差异分开。
  if (!m_pg.get_ec_sinfo().can_check_crcs(shards)) {
    dout(10) << fmt::format(
                    "{}: {} - Cannot check CRCs from available shards ({})",
                    __func__, ho, shards)
             << dendl;
    return std::nullopt;
  // 至少一个缓冲非空才进行原地校正和试解码。
  } else if (std::any_of(
                 digests.begin(), digests.end(),
                 [](const std::pair<const shard_id_t, ceph::bufferlist&>&
                        digest) { return digest.second.length() > 0; })) {
    // Unseed all buffers in chunks
    // 对各片按来源分片长度计算全零 CRC，并消去初始值的影响。
    for (auto& [srd, bl] : digests) {
      uint32_t zero_data_crc = ceph_crc32c_zeros(
          -1, logical_to_ondisk_size(auth_sel.auth_oi.size,
                                     auth_sel.auth_shard.shard));

      // 只改写摘要占用的四个字节。
      for (uint32_t i = 0; i < sizeof(zero_data_crc); i++) {
        bl.c_str()[i] ^= retrieve_byte(zero_data_crc, i);
      }
    }

    // For each digest, we will remove it from our map and then redecode it
    // using the erasure coding plugin for this pool.
    // When we find it does not decode back correctly, we know we have found
    // a data consistency issue that should be reported.
    // 每轮只移除一个数据片，校验片始终留作解码输入。
    for (auto& [srd, bl] : digests) {
      if (m_pg.get_ec_sinfo().get_data_shards().contains(srd)) {
        // 先保留原缓冲，再从可用集合去掉该片，避免用自身重建自身。
        bufferlist removed_shard = std::move(bl);
        digests.erase(srd);

        // 按条带分块字节数调用 PG 的 EC 解码器。
        shard_id_map<bufferlist> decoded_map = m_pg.ec_decode_acting_set(
            digests, m_pg.get_ec_sinfo().get_chunk_size());

        // 对照重建结果的前四字节，记录无法复现的位置。
        if (!std::equal(removed_shard.begin(),
                        std::next(removed_shard.begin(), sizeof(int32_t)),
                        decoded_map[srd].begin())) {
          incorrectly_decoded_shards.insert(srd);

          dout(10) << fmt::format(
                          "{}: {}, shard {} - Decoding failed. Expected {}. "
                          "Got {}. All crcs after decoding: {}",
                          __func__, ho, srd,
                          extract_crc_from_bufferlist(removed_shard),
                          extract_crc_from_bufferlist(decoded_map[srd]),
                          extract_crcs_from_map(digests))
                   << dendl;
        }

        // 放回本轮移除的分片，下一轮仍从同一组输入开始。
        digests.insert(srd, std::move(removed_shard));
      }
    }
  }
  return incorrectly_decoded_shards;
}

// 将单区条带复查结果计入对象错误，按可定位程度报告分片号。
void ScrubBackend::check_ec_stripe_digests(const hobject_t& ho,
                                           const auth_selection_t& auth_sel,
                                           int zone,
                                           shard_id_map<bufferlist>& digests,
                                           inconsistent_obj_wrapper& obj_result,
                                           stringstream& errstream)
{
  // 此处无法校验与没有差异都不新增错误。
  const set<shard_id_t> incorrectly_decoded_shards =
      ec_stripe_mismatches(ho, auth_sel, digests).value_or(set<shard_id_t>{});

  const size_t num_incorrectly_decoded_shards =
      incorrectly_decoded_shards.size();
  // 每个数据位置最多贡献一次不匹配。
  ceph_assert(num_incorrectly_decoded_shards <= m_pg.get_ec_sinfo().get_k());
  // 仅一个位置不符时按区号换算为物理分片并计一次深检错误。
  if (num_incorrectly_decoded_shards == 1) {
    obj_result.set_data_digest_mismatch();
    this_chunk->m_error_counts.deep_errors++;
    errstream << fmt::format("{} {}: data digest inconsistent on shard {}\n",
                             m_pg_id, ho,
                             m_pg.get_ec_sinfo().get_abs_shard(
                                 *incorrectly_decoded_shards.begin(), zone));
    dout(10) << fmt::format(
                    "{}: {} - data digests are inconsistent on shard {}: {}",
                    __func__, ho, *incorrectly_decoded_shards.begin(),
                    extract_crcs_from_map(digests))
             << dendl;
  // 多个但不足全部数据位置不符时，逐位置计数和报告。
  } else if (num_incorrectly_decoded_shards > 0 &&
             num_incorrectly_decoded_shards < m_pg.get_ec_sinfo().get_k()) {
    for (shard_id_t incorrectly_decoded_shard : incorrectly_decoded_shards) {
      obj_result.set_data_digest_mismatch();
      this_chunk->m_error_counts.deep_errors++;
      errstream << fmt::format(
          "{} {}: data digest inconsistent on shard {}\n", m_pg_id, ho,
          m_pg.get_ec_sinfo().get_abs_shard(incorrectly_decoded_shard, zone));
    }
    dout(10) << fmt::format(
                    "{}: {} - data digests are inconsistent on shards {}: {}",
                    __func__, ho, incorrectly_decoded_shards,
                    extract_crcs_from_map(digests))
             << dendl;
  // 全部位置都不符且未命中单片分支时，只报一次整体摘要异常。
  } else if (num_incorrectly_decoded_shards == m_pg.get_ec_sinfo().get_k()) {
    obj_result.set_data_digest_mismatch();
    this_chunk->m_error_counts.deep_errors++;
    errstream << fmt::format("{} {}: data digests are inconsistent\n",
                             m_pg_id, ho);
    dout(10) << fmt::format("{}: {} - data digests are inconsistent: {}",
                            __func__, ho, extract_crcs_from_map(digests))
             << dendl;
  }
}

// == PGBackend::be_compare_scrub_objects()
// 逐项比较候选与基准，把对象间差异和可归属单片的错误分别写回。
bool ScrubBackend::compare_obj_details(pg_shard_t auth_shard,
                                       const ScrubMap::object& auth,
                                       const object_info_t& auth_oi,
                                       const ScrubMap::object& candidate,
                                       shard_info_wrapper& shard_result,
                                       inconsistent_obj_wrapper& obj_result,
                                       stringstream& errstream,
                                       bool has_snapset,
                                       const pg_shard_t &shard)
{
  fmt::memory_buffer out;
  bool error{false};

  // ------------------------------------------------------------------------

  // 复制池两份实测数据摘要都存在时才按值比较。
  if (m_is_replicated && auth.digest_present && candidate.digest_present &&
      auth.digest != candidate.digest) {
    fmt::format_to(std::back_inserter(out),
                   "data_digest {:#x} != data_digest {:#x} from shard {}",
                   candidate.digest,
                   auth.digest,
                   auth_shard);
    error = true;
    // 实测值冲突先记在对象上，单凭两份结果无法断定哪片有误。
    obj_result.set_data_digest_mismatch();
  }

  // OMAP 实测摘要独立比较，缺少某一侧时不据此判错。
  if (m_is_replicated && auth.omap_digest_present &&
      candidate.omap_digest_present &&
      auth.omap_digest != candidate.omap_digest) {
    fmt::format_to(std::back_inserter(out),
                   "{}omap_digest {:#x} != omap_digest {:#x} from shard {}",
                   sep(error),
                   candidate.omap_digest,
                   auth.omap_digest,
                   auth_shard);
    obj_result.set_omap_digest_mismatch();
  }

  // for replicated:
  // 复制池还要将每份实测值与选中对象信息里保存的摘要核对。
  if (m_is_replicated) {
    // 数据摘要和记录值相悖时给当前分片设置专门的错误位。
    if (auth_oi.is_data_digest() && candidate.digest_present &&
        auth_oi.data_digest != candidate.digest) {
      fmt::format_to(std::back_inserter(out),
                     "{}data_digest {:#x} != data_digest {:#x} from auth oi {}",
                     sep(error),
                     candidate.digest,
                     auth_oi.data_digest,
                     auth_oi);
      shard_result.set_data_digest_mismatch_info();
    }

    // for replicated:
    // OMAP 的记录值冲突与数据摘要冲突分别标记。
    if (auth_oi.is_omap_digest() && candidate.omap_digest_present &&
        auth_oi.omap_digest != candidate.omap_digest) {
      fmt::format_to(std::back_inserter(out),
                     "{}omap_digest {:#x} != omap_digest {:#x} from auth oi {}",
                     sep(error),
                     candidate.omap_digest,
                     auth_oi.omap_digest,
                     auth_oi);
      shard_result.set_omap_digest_mismatch_info();
    }
  }

  // ------------------------------------------------------------------------

  // 状态读取失败时保留已有差异，停止依赖长度和属性的检查。
  if (candidate.stat_error) {
    if (error) {
      errstream << fmt::to_string(out);
    }
    return error;
  }

  // ------------------------------------------------------------------------

  // 选源阶段已确认对象信息未缺失且可解码，才可继续比对。
  if (!shard_result.has_info_missing() && !shard_result.has_info_corrupted()) {

    auto can_attr = candidate.attrs.find(OI_ATTR);
    ceph_assert(can_attr != candidate.attrs.end());
    const bufferlist& can_bl = can_attr->second;

    // 优化 EC 的分片版本按区内相对编号索引。
    shard_id_t rel_shard = m_is_optimized_ec
                               ? m_pg.get_ec_sinfo().get_rel_shard(shard.shard)
                               : shard.shard;

    // 预期版本与权威版本相同时，要求完整对象信息编码相同。
    if (auth_oi.get_version_for_shard(rel_shard) == auth_oi.version) {
      // The expected version of the shard and the authoritative shard are the
      // same, so we can do a simple memcmp of the OI attr.
      auto auth_attr = auth.attrs.find(OI_ATTR);
      ceph_assert(auth_attr != auth.attrs.end());
      const bufferlist& auth_bl = auth_attr->second;

      // 字节不同就标记对象信息不一致。
      if (!can_bl.contents_equal(auth_bl)) {
        object_info_t oi(can_bl);
        fmt::format_to(std::back_inserter(out),
                       "{}object info inconsistent auth_oi={} candidate_oi={}",
                       sep(error), auth_oi, oi);
        obj_result.set_object_info_inconsistency();
      }
    } else try {
      // This means that this shard is expected to have an old copy of the IO
      // so the buffer comparison above will not work. The authoritative shard
      // contains the correct version number, so we check that matches.  We
      // also check the size, as that is the only other piece of data that the
      // nonprimary OIs require.
      // 允许分片版本落后时只核对该位置应有的版本和逻辑长度。
      object_info_t oi(can_bl);
      if (oi.version != auth_oi.get_version_for_shard(rel_shard) ||
            oi.size != auth_oi.size) {
        fmt::format_to(std::back_inserter(out),
                       "{}object info version incorrect auth_oi={} candidate_oi={}",
                       sep(error), auth_oi, oi);
        obj_result.set_object_info_inconsistency();
      }
    // 此处分片信息解码失败也归为对象信息不一致。
    } catch (ceph::buffer::error& e) {
        // Can the above actually fail?  Out of paranoia, mark as inconsistent.
        fmt::format_to(std::back_inserter(out),
                "{}object info corrupt auth_oi={}",
                sep(error), auth_oi);
        obj_result.set_object_info_inconsistency();
    }
  }

  // 对象应有快照集且该分片未被标为非主分片时才核对属性。
  if (has_snapset && !m_pg.get_is_nonprimary_shard(shard)) {
    // 已标明缺失或损坏的快照集不能再按有效内容比较。
    if (!shard_result.has_snapset_missing() &&
        !shard_result.has_snapset_corrupted()) {

      auto can_attr = candidate.attrs.find(SS_ATTR);
      ceph_assert(can_attr != candidate.attrs.end());
      const bufferlist& can_bl = can_attr->second;

      auto auth_attr = auth.attrs.find(SS_ATTR);
      ceph_assert(auth_attr != auth.attrs.end());
      const bufferlist& auth_bl = auth_attr->second;

      // 对可读快照集逐字节比对，差异记在对象上。
      if (!can_bl.contents_equal(auth_bl)) {
        fmt::format_to(std::back_inserter(out),
		       "{}snapset inconsistent ",
		       sep(error));
        obj_result.set_snapset_inconsistency();
      }
    }
  }

  // ------------------------------------------------------------------------

  // Only EC can have hinfo
  // There the below if statement will only be entered true for EC objects
  // 后端要求哈希信息时，跳过被标为非主分片的候选，其余分片比较哈希属性。
  if (m_pg.get_is_hinfo_required() && !m_pg.get_is_nonprimary_shard(shard)) {
    // 选源时已发现缺失或损坏就跳过内容比较。
    if (!shard_result.has_hinfo_missing() &&
        !shard_result.has_hinfo_corrupted()) {

      auto can_hi = candidate.attrs.find(ECLegacy::ECUtilL::get_hinfo_key());
      ceph_assert(can_hi != candidate.attrs.end());
      const bufferlist& can_bl = can_hi->second;

      auto auth_hi = auth.attrs.find(ECLegacy::ECUtilL::get_hinfo_key());
      ceph_assert(auth_hi != auth.attrs.end());
      const bufferlist& auth_bl = auth_hi->second;

      // 哈希属性的完整编码应与基准相同。
      if (!can_bl.contents_equal(auth_bl)) {
        fmt::format_to(std::back_inserter(out),
		       "{}hinfo inconsistent ",
		       sep(error));
        obj_result.set_hinfo_inconsistency();
      }
    }
  }

  // ------------------------------------------------------------------------

  // sizes:
  // 按候选分片自己的布局换算权威逻辑长度，兼顾旧格式。
  uint64_t oi_size = logical_to_ondisk_size(auth_oi.size, shard.shard,
  candidate.attrs.contains(ECUtil::get_hinfo_key()),
  candidate.size);
  // 候选实测长度偏离该预期时标记分片错误。
  if (oi_size != candidate.size) {
    fmt::format_to(std::back_inserter(out),
                   "{}size {} != size {} from auth oi {}",
                   sep(error),
                   candidate.size,
                   oi_size,
                   auth_oi);
    shard_result.set_size_mismatch_info();
  }

  // In optimized EC, the different shards are of different sizes, so this test
  // does not work.  All sizes should have been checked above.
  // 优化 EC 允许分片长度不同，其他布局还要直接比较两片长度。
  if (!m_pg.get_is_ec_optimized() && auth.size != candidate.size) {
    fmt::format_to(std::back_inserter(out),
                   "{}size {} != size {} from shard {}",
                   sep(error),
                   candidate.size,
                   auth.size,
                   auth_shard);
    obj_result.set_size_mismatch();
  }

  // If the replica is too large and we didn't already count it for this object

  // 以字节为单位检查大小上限，同一对象只记录一次超限。
  if (candidate.size > m_conf->osd_max_object_size &&
      !obj_result.has_size_too_large()) {

    fmt::format_to(std::back_inserter(out),
                   "{}size {} > {} is too large",
                   sep(error),
                   candidate.size,
                   m_conf->osd_max_object_size);
    obj_result.set_size_too_large();
  }

  // ------------------------------------------------------------------------

  // comparing the attributes:
  // Other than OI, Only potential primaries have the attribues.

  // 非主 EC 分片不参与这里的用户扩展属性比较。
  if (!m_pg.get_is_nonprimary_shard(shard)) {
    // 从基准向候选查找，发现缺少的键或内容差异。
    for (const auto& [k, v] : auth.attrs) {
      // 排除已专门处理的对象信息以及非下划线前缀的键。
      if (k == OI_ATTR || k[0] != '_') {
        // We check system keys separately
        continue;
      }

      auto cand = candidate.attrs.find(k);
      // 基准存在但候选缺少的键属于名称差异。
      if (cand == candidate.attrs.end()) {
        fmt::format_to(std::back_inserter(out),
                       "{}attr name mismatch '{}'",
                       sep(error),
                       k);
        obj_result.set_attr_name_mismatch();
      // 同名键的值按完整缓冲内容比较。
      } else if (!cand->second.contents_equal(v)) {
        fmt::format_to(std::back_inserter(out),
                       "{}attr value mismatch '{}'",
                       sep(error),
                       k);
        obj_result.set_attr_value_mismatch();
      }
    }

    // 再反向查找只在候选出现的额外键。
    for (const auto& [k, v] : candidate.attrs) {
      // 反向检查沿用相同过滤条件，避免把内部属性当作额外键。
      if (k == OI_ATTR || k[0] != '_') {
        // We check system keys separately
        continue;
      }

      auto in_auth = auth.attrs.find(k);
      // 候选独有的键同样记为名称差异。
      if (in_auth == auth.attrs.end()) {
        fmt::format_to(std::back_inserter(out),
		       "{}attr name mismatch '{}'",
		       sep(error),
		       k);
        obj_result.set_attr_name_mismatch();
      }
    }
  }

  // 仅在发现差异时把本片说明交给调用者。
  if (error) {
    errstream << fmt::to_string(out);
  }
  return error;
}

// 只有当前头的快照集有效且还有未核对的克隆时才能读取游标。
static inline bool doing_clones(
  const std::optional<SnapSet>& snapset,
  const vector<snapid_t>::reverse_iterator& curclone)
{
  return snapset && curclone != snapset->clones.rend();
}

// /////////////////////////////////////////////////////////////////////////////
//
// final checking & fixing - scrub_snapshot_metadata()
//
// /////////////////////////////////////////////////////////////////////////////

/*
 * Validate consistency of the object info and snap sets.
 *
 * We are sort of comparing 2 lists. The main loop is on objmap.objects. But
 * the comparison of the objects is against multiple snapset.clones. There are
 * multiple clone lists and in between lists we expect head.
 *
 * Example
 *
 * objects              expected
 * =======              =======
 * obj1 snap 1          head, unexpected obj1 snap 1
 * obj2 head            head, match
 *              [SnapSet clones 6 4 2 1]
 * obj2 snap 7          obj2 snap 6, unexpected obj2 snap 7
 * obj2 snap 6          obj2 snap 6, match
 * obj2 snap 4          obj2 snap 4, match
 * obj3 head            obj2 snap 2 (expected), obj2 snap 1 (expected), match
 *              [Snapset clones 3 1]
 * obj3 snap 3          obj3 snap 3 match
 * obj3 snap 1          obj3 snap 1 match
 * obj4 head            head, match
 *              [Snapset clones 4]
 * EOL                  obj4 snap 4, (expected)
 */
// 主端逆序核对头对象和克隆链，累计统计并移交本块摘要更新。
void ScrubBackend::scrub_snapshot_metadata(ScrubMap& map, const pg_shard_t &srd)
{
  dout(10) << __func__ << " num stat obj "
	   << m_pg.get_pg_info(ScrubberPasskey{}).stats.stats.sum.num_objects
	   << dendl;

  // 空目标表示检查当前头下所有剩余克隆。
  std::optional<snapid_t> all_clones;  // Unspecified snapid_t or std::nullopt

  // traverse in reverse order.
  // 头对象、已解码快照集和期望克隆游标在同一组内跨轮保留。
  std::optional<hobject_t> head;
  std::optional<SnapSet> snapset;  // If initialized so will head (above)
  vector<snapid_t>::reverse_iterator
    curclone;  // Defined only if snapset initialized
  // 分别累计本组缺失数、当前对象错误和需要附带头记录的克隆错误。
  int missing = 0;
  inconsistent_snapset_wrapper soid_error, head_error;
  int soid_error_count = 0;

  // 逆序使头对象先于同名克隆出现，随后按快照号从大到小匹配。
  for (auto p = map.objects.rbegin(); p != map.objects.rend(); ++p) {

    const hobject_t& soid = p->first;
    ceph_assert(!soid.is_snapdir());
    // 每个实际对象重建错误记录和统计增量。
    soid_error = inconsistent_snapset_wrapper{soid};
    object_stat_sum_t stat;

    stat.num_objects++;

    // 命中集归档按配置的命名空间另计数量。
    if (soid.nspace == m_conf->osd_hit_set_namespace)
      stat.num_objects_hit_set_archive++;

    // 快照克隆同时计入对象总数和克隆数。
    if (soid.is_snap()) {
      // it's a clone
      stat.num_object_clones++;
    }

    // basic checks.
    std::optional<object_info_t> oi;
    // 缺少对象信息时记浅检错误，仍继续核对快照关系。
    if (!p->second.attrs.count(OI_ATTR)) {
      oi = std::nullopt;
      clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                    << " : no '" << OI_ATTR << "' attr";
      this_chunk->m_error_counts.shallow_errors++;
      soid_error.set_info_missing();
    } else {
      try {
        // 从扫描属性解出逻辑长度和统计标志。
        oi = object_info_t(std::as_const(p->second.attrs[OI_ATTR]));
      // 解码失败后不再使用该信息，同时标记损坏和不可用。
      } catch (ceph::buffer::error& e) {
        oi = std::nullopt;
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : can't decode '" << OI_ATTR << "' attr "
                      << e.what();
        this_chunk->m_error_counts.shallow_errors++;
        soid_error.set_info_corrupted();
        soid_error.set_info_missing();  // Not available too
      }
    }

    // 只有可读的对象信息才能参与长度校验和标志统计。
    if (oi) {
      bool has_hinfo = p->second.attrs.contains(
        ECLegacy::ECUtilL::get_hinfo_key());
      // 按分片布局换算后与实测字节数核对，兼容带哈希信息的旧对象。
      if (logical_to_ondisk_size(oi->size, srd.shard, has_hinfo, p->second.size)
          != p->second.size) {
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : on disk size (" << p->second.size
                      << ") does not match object info size (" << oi->size
                      << ") adjusted for ondisk to ("
                      << logical_to_ondisk_size(oi->size, srd.shard,
                                                has_hinfo, p->second.size)
                      << ")";
        soid_error.set_size_mismatch();
        this_chunk->m_error_counts.shallow_errors++;
      }

      dout(20) << m_mode_desc << "  " << soid << " " << *oi << dendl;

      // A clone num_bytes will be added later when we have snapset
      // 头对象直接计逻辑字节，克隆稍后扣除共享区间再计。
      if (!soid.is_snap()) {
        stat.num_bytes += oi->size;
      }
      // 命中集归档大小按对象信息的逻辑字节单独累加。
      if (soid.nspace == m_conf->osd_hit_set_namespace)
        stat.num_bytes_hit_set_archive += oi->size;

      // 脏对象、白化标记、OMAP、缓存固定和清单标记可以同时计数。
      if (oi->is_dirty())
        ++stat.num_objects_dirty;
      if (oi->is_whiteout())
        ++stat.num_whiteouts;
      if (oi->is_omap())
        ++stat.num_objects_omap;
      if (oi->is_cache_pinned())
        ++stat.num_objects_pinned;
      if (oi->has_manifest())
        ++stat.num_objects_manifest;
    }

    // Check for any problems while processing clones
    // 若上一头对象仍有待核对的克隆，先找出扫描顺序中跳过的项。
    if (doing_clones(snapset, curclone)) {
      std::optional<snapid_t> target;
      // Expecting an object with snap for current head
      // 遇到新头或已换对象族，上一组剩余克隆都已错过。
      if (soid.has_snapset() || soid.get_head() != head->get_head()) {

        dout(10) << __func__ << " " << m_mode_desc << " " << m_pg_id
                 << " new object " << soid << " while processing " << *head
                 << dendl;

        target = all_clones;
      } else {
        // 仍在同组就只推进到当前实测快照号，保留相等项供匹配。
        ceph_assert(soid.is_snap());
        target = soid.snap;
      }

      // Log any clones we were expecting to be there up to target
      // This will set missing, but will be a no-op if snap.soid == *curclone.
      // 让辅助函数推进共享游标，并累计本组跳过的克隆数。
      missing +=
        process_clones_to(head, snapset, target, &curclone, head_error);
    }

    bool expected;
    // Check doing_clones() again in case we ran process_clones_to()
    // 仍有期望项时，当前对象必须正好命中游标才能继续。
    if (doing_clones(snapset, curclone)) {
      // A head would have processed all clones above
      // or all greater than *curclone.
      ceph_assert(soid.is_snap() && *curclone <= soid.snap);

      // After processing above clone snap should match the expected curclone
      // 实际快照号更大说明遇到了快照集未列出的克隆。
      expected = (*curclone == soid.snap);
    } else {
      // If we aren't doing clones any longer, then expecting head
      // 无待匹配克隆时只接受携带快照集的对象。
      expected = soid.has_snapset();
    }
    // 非预期克隆单独留证，跳过本轮统计汇入和正常游标推进。
    if (!expected) {
      // If we couldn't read the head's snapset, just ignore clones
      // 区分已见头但快照集不可用与其他意外克隆。
      if (head && !snapset) {
	clog.error() << m_mode_desc << " " << m_pg_id
		     << " " << soid
		     << " : clone ignored due to missing snapset";
      } else {
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : is an unexpected clone";
      }
      this_chunk->m_error_counts.shallow_errors++;
      // 将无法匹配的克隆记为无有效头的浅检异常。
      soid_error.set_headless();
      this_chunk->m_inconsistent_objs.push_back(std::move(soid_error));
      ++soid_error_count;
      // 只有属于当前头的异常克隆才附到该头的报告中。
      if (head && soid.get_head() == head->get_head())
        head_error.set_clone(soid.snap);
      continue;
    }

    // new snapset?
    // 新头开始前先结清上一组，避免把错误串到下一组。
    if (soid.has_snapset()) {

      if (missing) {
        log_missing(missing, head, __func__);
      }

      // Save previous head error information
      // 即便头自身正常，有克隆错误也保留头记录供关联。
      if (head && (head_error.errors || soid_error_count)) {
        this_chunk->m_inconsistent_objs.push_back(std::move(head_error));
      }

      // Set this as a new head object
      // 切换当前头并清零组内计数，继承本轮对象信息检查结果。
      head = soid;
      missing = 0;
      head_error = soid_error;
      soid_error_count = 0;

      dout(20) << __func__ << " " << m_mode_desc << " new head " << head
               << dendl;

      // 头缺少快照集时清除旧状态，不能继续使用上一组游标。
      if (p->second.attrs.count(SS_ATTR) == 0) {
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : no '" << SS_ATTR << "' attr";
        this_chunk->m_error_counts.shallow_errors++;
        snapset = std::nullopt;
        head_error.set_snapset_missing();
      } else {
        auto blp = p->second.attrs[SS_ATTR].cbegin();
        try {
          // 先构造可选值再解码，成功后保留原始属性作为错误证据。
          snapset = SnapSet();  // Initialize optional<> before decoding into it
          decode(*snapset, blp);
          head_error.ss_bl.append(p->second.attrs[SS_ATTR]);
        // 解码失败使本组快照集失效，后续克隆不能据此匹配。
        } catch (ceph::buffer::error& e) {
          snapset = std::nullopt;
          clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                        << " : can't decode '" << SS_ATTR << "' attr "
                        << e.what();
          this_chunk->m_error_counts.shallow_errors++;
          head_error.set_snapset_corrupted();
        }
      }

      // 只有有效快照集才能初始化逆序游标。
      if (snapset) {
        // what will be next?
        curclone = snapset->clones.rbegin();

        // 存在克隆时快照序列号必须非零。
        if (!snapset->clones.empty()) {
          dout(20) << "  snapset " << *snapset << dendl;
          if (snapset->seq == 0) {
            clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                          << " : snaps.seq not set";
            this_chunk->m_error_counts.shallow_errors++;
            head_error.set_snapset_error();
          }
        }
      }
    } else {
      // 进入克隆分支前已确认头、快照集和当前期望编号都吻合。
      ceph_assert(soid.is_snap());
      ceph_assert(head);
      ceph_assert(snapset);
      ceph_assert(soid.snap == *curclone);

      dout(20) << __func__ << " " << m_mode_desc << " matched clone " << soid
               << dendl;

      // 缺少克隆长度就无法核算共享字节，按大小异常记录。
      if (snapset->clone_size.count(soid.snap) == 0) {
        clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                      << " : is missing in clone_size";
        this_chunk->m_error_counts.shallow_errors++;
        soid_error.set_size_mismatch();
      } else {
        // 有对象信息时还须核对两处记载的逻辑长度。
        if (oi && oi->size != snapset->clone_size[soid.snap]) {
          clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                        << " : size " << oi->size << " != clone_size "
                        << snapset->clone_size[*curclone];
          this_chunk->m_error_counts.shallow_errors++;
          soid_error.set_size_mismatch();
        }

        // 缺少重叠区间表时不能假定克隆独占全部字节。
        if (snapset->clone_overlap.count(soid.snap) == 0) {
          clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                        << " : is missing in clone_overlap";
          this_chunk->m_error_counts.shallow_errors++;
          soid_error.set_size_mismatch();
        } else {
          // This checking is based on get_clone_bytes().  The first 2 asserts
          // can't happen because we know we have a clone_size and
          // a clone_overlap.  Now we check that the interval_set won't
          // cause the last assert.
          // 以克隆逻辑长度为扣减上限，先验证共享区间总长度。
          uint64_t size = snapset->clone_size.find(soid.snap)->second;
          const interval_set<uint64_t>& overlap =
            snapset->clone_overlap.find(soid.snap)->second;
          bool bad_interval_set = false;
          // 逐段扣减共享字节数，防止无符号减法下溢。
          for (interval_set<uint64_t>::const_iterator i = overlap.begin();
               i != overlap.end();
               ++i) {
            // 某段超过剩余长度就停止扣减，不能再用该表计算用量。
            if (size < i.get_len()) {
              bad_interval_set = true;
              break;
            }
            size -= i.get_len();
          }

          // 非法重叠表计浅检错误，跳过克隆字节统计。
          if (bad_interval_set) {
            clog.error() << m_mode_desc << " " << m_pg_id << " " << soid
                          << " : bad interval_set in clone_overlap";
            this_chunk->m_error_counts.shallow_errors++;
            soid_error.set_size_mismatch();
          } else {
            // 只累计去除共享部分后由该克隆独占的字节。
            stat.num_bytes += snapset->get_clone_bytes(soid.snap);
          }
        }
      }

      // what's next?
      // 当前克隆已匹配，即便大小异常也要推进到下一个期望项。
      ++curclone;
      // 保存克隆明细并提示收尾时一并保留头记录。
      if (soid_error.errors) {
        this_chunk->m_inconsistent_objs.push_back(std::move(soid_error));
        ++soid_error_count;
      }
    }
    // 将本轮未提前跳过的对象统计合入巡检器累计值。
    m_scrubber.add_to_stats(stat);
  }

  // 遍历结束不会再遇到新头，需显式核完最后一组剩余项。
  if (doing_clones(snapset, curclone)) {
    dout(10) << __func__ << " " << m_mode_desc << " " << m_pg_id
             << " No more objects while processing " << *head << dendl;

    // 空目标让游标一直推进到克隆列表末尾。
    missing +=
      process_clones_to(head, snapset, all_clones, &curclone, head_error);
  }

  // There could be missing found by the test above or even
  // before dropping out of the loop for the last head.

  if (missing) {
    log_missing(missing, head, __func__);
  }
  // 最后一组与换头时一样，头或克隆有错就保存头记录。
  if (head && (head_error.errors || soid_error_count)) {
    this_chunk->m_inconsistent_objs.push_back(std::move(head_error));
  }

  // fix data/omap digests
  // 提交后状态机仍须检查待完成数，无法取得上下文或对象名不符的项也会从待完成数扣除。
  m_scrubber.submit_digest_fixes(this_chunk->missing_digest);

  dout(10) << __func__ << " (" << m_mode_desc << ") finish" << dendl;
}

// 沿降序快照号跳过未出现的期望克隆，返回跳过数并更新调用者游标。
int ScrubBackend::process_clones_to(
  const std::optional<hobject_t>& head,
  const std::optional<SnapSet>& snapset,
  std::optional<snapid_t> target,
  vector<snapid_t>::reverse_iterator* curclone,
  inconsistent_snapset_wrapper& e)
{
  // 调用方必须持有当前头和已解码的快照集。
  ceph_assert(head);
  ceph_assert(snapset);
  int missing_count = 0;

  // NOTE: clones are in descending order, thus **curclone > target test here
  hobject_t next_clone(*head);
  // 有目标时保留等于或小于目标的下一项，无目标时耗尽余项。
  while (doing_clones(snapset, *curclone) &&
         (!target || **curclone > *target)) {

    // 即使池允许缺少克隆也累计跳过数。
    ++missing_count;
    // it is okay to be missing one or more clones in a cache tier.
    // skip higher-numbered clones in the list.
    // 仅在要求完整克隆链时把缺失编号写入头错误并计浅检错误。
    if (!m_incomplete_clones_allowed) {
      next_clone.snap = **curclone;
      clog.error() << m_mode_desc << " " << m_pg_id << " " << *head
                    << " : expected clone " << next_clone << " " << m_missing
                    << " missing";
      this_chunk->m_error_counts.shallow_errors++;
      e.set_clone_missing(next_clone.snap);
    }
    // Clones are descending
    // 无论是否报错都消费该期望项，防止下轮重复计数。
    ++(*curclone);
  }
  return missing_count;
}

void ScrubBackend::log_missing(int missing,
                               const std::optional<hobject_t>& head,
                               const char* logged_func_name)
{
  ceph_assert(head);
  if (m_incomplete_clones_allowed) {
    dout(20) << logged_func_name << " " << m_mode_desc << " " << m_pg_id << " "
             << *head << " skipped " << missing << " clone(s) in cache tier"
             << dendl;
  } else {
    clog.info() << m_mode_desc << " " << m_pg_id << " " << *head << " : "
                 << missing << " missing clone(s)";
  }
}


// ////////////////////////////////////////////////////////////////////////////////

// 主端和副本都从本地可用的头对象推导克隆应有的快照索引。
std::vector<snap_mapper_fix_t> ScrubBackend::scan_snaps(
  ScrubMap& smap,
  SnapMapReaderI& snaps_getter)
{
  std::vector<snap_mapper_fix_t> out_orders;
  hobject_t head;
  SnapSet snapset;

  // Test qa/standalone/scrub/osd-scrub-snaps.sh greps for the strings
  // in this function
  dout(15) << "_scan_snaps starts" << dendl;

  // 本地属于非主 EC 分片时跳过索引核对，返回空列表。
  if (!m_pg.get_is_nonprimary_shard(m_pg_whoami)) {
    // 逆序先读头，再用其快照集核对后续同组克隆。
    for (auto i = smap.objects.rbegin(); i != smap.objects.rend(); ++i) {

      const hobject_t& hoid = i->first;
      ScrubMap::object& o = i->second;

      dout(20) << __func__ << " " << hoid << dendl;

      ceph_assert(!hoid.is_snapdir());

      // 遇到头对象时只更新参照，不为头本身生成索引修正。
      if (hoid.is_head()) {
        // parse the SnapSet
        // 缺少快照集就跳过该头，不能凭空推导克隆关系。
        if (o.attrs.find(SS_ATTR) == o.attrs.end()) {
          // no snaps for this head
          continue;
        }
        auto p = o.attrs[SS_ATTR].cbegin();
        try {
          // 成功解码后才将当前对象登记为可用的头。
          decode(snapset, p);
        // 解码失败时不切换头标识，后续通过同名检查排除不匹配的克隆。
        } catch (...) {
          dout(20) << fmt::format("{}: failed to decode the snapset ({})",
                                  __func__,
                                  hoid)
                   << dendl;
          continue;
        }
        head = hoid.get_head();
        continue;
      }

      /// \todo document why guaranteed to have initialized 'head' at this point

      // 只检查真实快照号，排除保留的特殊标识。
      if (hoid.snap < CEPH_MAXSNAP) {

        // 当前克隆必须属于最近成功读取的头，防止套用其他对象的快照集。
        if (hoid.get_head() != head) {
          derr << __func__ << " no head for " << hoid << " (have " << head << ")"
               << dendl;
          continue;
        }

        // the 'hoid' is a clone hoid at this point. The 'snapset' below was taken
        // from the corresponding head hoid.
        // 按克隆号读取预期集合并核对本地 SnapMapper。
        auto maybe_fix_order = scan_object_snaps(hoid, snapset, snaps_getter);
        // 只收集有修正指令的项，实际写事务由调用者组织。
        if (maybe_fix_order) {
          out_orders.push_back(std::move(*maybe_fix_order));
        }
      }
    }
  }

  dout(15) << __func__ << " " << out_orders.size() << " fix orders" << dendl;
  return out_orders;
}

// 比较单个克隆的快照集合，按索引缺失、内部矛盾或内容过期选择修正方式。
std::optional<snap_mapper_fix_t> ScrubBackend::scan_object_snaps(
  const hobject_t& hoid,
  const SnapSet& snapset,
  SnapMapReaderI& snaps_getter)
{
  using result_t = Scrub::SnapMapReaderI::result_t;
  dout(15) << fmt::format("{}: obj:{} snapset:{}", __func__, hoid, snapset)
	   << dendl;

  // 从头的克隆映射取出该克隆所覆盖的快照号。
  auto p = snapset.clone_snaps.find(hoid.snap);
  // 没有预期记录就无法决定正确内容，跳过而不删除索引。
  if (p == snapset.clone_snaps.end()) {
    derr << __func__ << " no clone_snaps for " << hoid << " in " << snapset
         << dendl;
    return std::nullopt;
  }
  // 转成集合后忽略快照号的存储顺序和重复项。
  set<snapid_t> obj_snaps{p->second.begin(), p->second.end()};

  // clang-format off

  // validate both that the mapper contains the correct snaps for the object
  // and that it is internally consistent.
  // possible outcomes:
  //
  // Error scenarios:
  // - SnapMapper index of object snaps does not match that stored in head
  //   object snapset attribute:
  //    we should delete the snapmapper entry and re-add it.
  // - no mapping found for the object's snaps:
  //    we should add the missing mapper entries.
  // - the snapmapper set for this object is internally inconsistent (e.g.
  //    the OBJ_ entries do not match the SNA_ entries). We remove
  //    whatever entries are there, and redo the DB content for this object.
  //
  // And
  // There is the "happy path": cur_snaps == obj_snaps. Nothing to do there.

  // clang-format on

  // 同时读取本地映射并检查索引内部是否一致。
  auto cur_snaps = snaps_getter.get_snaps_check_consistency(hoid);
  // 读取失败时须按错误种类区分可重建项与后端故障。
  if (!cur_snaps) {
    switch (auto e = cur_snaps.error(); e.code) {
      // 后端访问错误不能当成索引缺失，此处直接中止。
      case result_t::code_t::backend_error:
	derr << __func__ << ": get_snaps returned "
	     << cpp_strerror(e.backend_error) << " for " << hoid << dendl;
	ceph_abort();
      // 没有旧映射时只需添加预期集合。
      case result_t::code_t::not_found:
	dout(10) << __func__ << ": no snaps for " << hoid << ". Adding."
		 << dendl;
	return snap_mapper_fix_t{snap_mapper_op_t::add, hoid, obj_snaps, {}};
      // 索引内部矛盾时要求重建，调用方可容忍移除旧项失败。
      case result_t::code_t::inconsistent:
	dout(10) << __func__ << ": inconsistent snapmapper data for " << hoid
		 << ". Recreating." << dendl;
	return snap_mapper_fix_t{
	  snap_mapper_op_t::overwrite, hoid, obj_snaps, {}};
      // 其余未分类错误也交给覆盖路径。
      default:
	dout(10) << __func__ << ": error (" << cpp_strerror(e.backend_error)
		 << ") fetching snapmapper data for " << hoid << ". Recreating."
		 << dendl;
	return snap_mapper_fix_t{
	  snap_mapper_op_t::overwrite, hoid, obj_snaps, {}};
    }
    __builtin_unreachable();
  }

  // 两边集合相同就不产生写操作。
  if (*cur_snaps == obj_snaps) {
    dout(20) << fmt::format(
		  "{}: {}: snapset match SnapMapper's ({})", __func__, hoid,
		  obj_snaps)
	     << dendl;
    return std::nullopt;
  }

  // add this object to the list of snapsets that needs fixing. Note
  // that we also collect the existing (bogus) list, for logging purposes
  dout(20) << fmt::format(
		"{}: obj {}: was: {} updating to: {}", __func__, hoid,
		*cur_snaps, obj_snaps)
	   << dendl;
  // 已有映射可读但集合不同，交回新旧集合供调用者先删后加。
  return snap_mapper_fix_t{
    snap_mapper_op_t::update, hoid, obj_snaps, *cur_snaps};
}

/*
 * Building a map of objects suitable for snapshot validation.
 *
 * We are moving all "full" clone sets, i.e. the head and (preceding it, as
 * snapshots precede the head entry) the clone entries, into 'for_meta_scrub'.
 * That collection, not containing partial items, will be scrubbed by
 * scrub_snapshot_metadata().
 *
 * What's left in m_cleaned_meta_map is the leftover partial items that need to
 * be completed before they can be processed.
 */
// 切出本次可检查的对象，非末块保留可能跨界的最后一组克隆。
ScrubMap ScrubBackend::clean_meta_map(ScrubMap& cleaned, bool max_reached)
{
  ScrubMap for_meta_scrub;

  // 已到全范围末尾或缓存为空时整体交换，末组即使无头也应交出检查。
  if (max_reached || cleaned.objects.empty()) {
    cleaned.swap(for_meta_scrub);
  } else {
    auto iter = cleaned.objects.end();
    // 非空时从最大对象键判断尾组是否已有头。
    --iter;  // not empty, see 'if' clause
    auto begin = cleaned.objects.begin();
    // 尾项携带快照集说明该组已闭合，取到容器末尾。
    if (iter->first.has_snapset()) {
      ++iter;
    } else {
      // 尾项是克隆时向前寻找同一头对象对应的首项。
      while (iter != begin) {
        auto next = iter--;
        // 跨到上一组后退回尾组起点，整表同组时分界就在表首。
        if (next->first.get_head() != iter->first.get_head()) {
          ++iter;
          break;
        }
      }
    }
    // 只交出分界前的半开区间，留下尾组等待后续扫描。
    for_meta_scrub.objects.insert(begin, iter);
    cleaned.objects.erase(begin, iter);
  }

  return for_meta_scrub;
}
