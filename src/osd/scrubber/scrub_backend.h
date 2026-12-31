// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

// clang-format off
/*
      +------------------------+
      |                        |
      |   PgScrubber           |
      |                        |-----------------------------+
      |                        |                             |
      +------------------------+                             | ownes & uses
      |   PrimaryLogScrub      |                             |
      +------------------------+                             |
                                                             |
                                                             |
                                                             v
                                  +-------------------------------------------+
                                  |ScrubBackend                               |
        +----------------+        |============                               |
        |  this_chunk    |        |                                           |
        | (scrub_chunk_t)|<-------| + decode_received_map()                   |
        +----------------+        | + scrub_compare_maps()                    |
                                  | + scan_snaps()                            |
                                  | .....                                     |
                                  |                                           |
                                  |                                           |
                                  +--------------------/-------------\--------+
                                         --/          /               \
                                      --/             |               |
                                   --/               /                 \
                                 -/            uses  |            uses |
                        uses  --/                   /                   \
                           --/                     /                    |
                        --/                        |                     \
                       v                           v                     v
                  PgBackend             PG/PrimaryLogPG          OSD Services


*/
// clang-format on

#include <fmt/core.h>
#include <fmt/format.h>

#include <iosfwd>
#include <string_view>

#include "common/LogClient.h"
#include "osd/OSDMap.h"
#include "osd/osd_types_fmt.h"
#include "osd/scrubber_common.h"
#include "osd/SnapMapReaderI.h"

// 本地扫描和副本回报共用同一种对象巡检表。
struct ScrubMap;

// PG 提供对象布局和恢复状态。
class PG;
// 巡检器持有后端并负责推进状态机。
class PgScrubber;
// 池信息决定分片布局和克隆完整性要求。
struct PGPool;
// 通过 PG 监听接口查询布局并登记恢复目标。
using Scrub::PgScrubBeListener;

// 依次表示数据和 OMAP 的目标摘要，提交时空值表示清除相应字段。
using data_omap_digests_t =
  std::pair<std::optional<uint32_t>, std::optional<uint32_t>>;

/// a list of fixes to be performed on objects' digests
// 本块按对象收集的摘要改写请求，提交后由巡检器跟踪完成数。
using digests_fixes_t = std::vector<std::pair<hobject_t, data_omap_digests_t>>;

// 每个物理分片保留一份错误位和扫描证据。
using shard_info_map_t = std::map<pg_shard_t, shard_info_wrapper>;
// 按 PG 分片身份索引本块的本地表和远端表。
using shard_to_scrubmap_t = std::map<pg_shard_t, ScrubMap>;

// 复制可信扫描记录及其来源，避免跨块持有失效迭代器。
using auth_peer_t = std::pair<ScrubMap::object, pg_shard_t>;

// 普通对象差异和快照集异常使用不同的报告结构。
using wrapped_err_t =
  std::variant<inconsistent_obj_wrapper, inconsistent_snapset_wrapper>;
// 同一批次可同时保存两类巡检错误。
using inconsistent_objs_t = std::vector<wrapped_err_t>;

/// omap-specific stats
// 整轮巡检按对象累计 OMAP 用量，每个对象只取一份扫描结果。
struct omap_stat_t {
  // 扫描标记为大 OMAP 的对象个数。
  int large_omap_objects{0};
  // 各对象上报的 OMAP 字节数之和。
  int64_t omap_bytes{0};
  // 各对象的 OMAP 键数之和。
  int64_t omap_keys{0};
};

// 本块按错误类别计数，一个对象可能贡献多处分片错误。
struct error_counters_t {
  // 不依赖深度数据校验即可发现的错误次数。
  int shallow_errors{0};
  // 包含数据或摘要检查发现的深检错误次数。
  int deep_errors{0};
};

// the PgScrubber services used by the backend
// 后端借用巡检器提供的环境，并把统计和异步更新交回巡检器。
struct ScrubBeListener {
  virtual std::ostream& gen_prefix(std::ostream& out) const = 0;
  // 获取所属 PG 使用的配置上下文。
  virtual CephContext* get_pg_cct() const = 0;
  // 借用集群日志接收器报告巡检差异。
  virtual LoggerSinkSet& get_logger() const = 0;
  // 跨分片汇总前确认本地是 PG 主端。
  virtual bool is_primary() const = 0;
  // 获取包含分片身份的 PG 标识。
  virtual spg_t get_pgid() const = 0;
  // 借用巡检器当前持有的 OSD 映射引用。
  virtual const OSDMapRef& get_osdmap() const = 0;
  // 将一个对象的统计增量并入本轮结果。
  virtual void add_to_stats(const object_stat_sum_t& stat) = 0;
  // 提交本块摘要改写，返回时可能仍有操作等待成功回调。
  virtual void submit_digest_fixes(const digests_fixes_t& fixes) = 0;
  // 允许经监听接口析构具体巡检器。
  virtual ~ScrubBeListener() = default;
};

// As the main scrub-backend entry point - scrub_compare_maps() - must
// be able to return both a list of snap fixes and a list of inconsistent
// objects:
// 主端比较结果分成要持久化的错误和要在本地执行的索引修正。
struct objs_fix_list_t {
  // 对象及快照集的结构化错误明细。
  inconsistent_objs_t inconsistent_objs;
  // 由调用者组成 SnapMapper 事务的修正指令。
  std::vector<Scrub::snap_mapper_fix_t> snap_fix_list;
};

/**
 * A structure used internally by select_auth_object()
 *
 * Conveys the usability of a specific shard as an auth source.
 */
// 单个分片的选源检查结果，落选时仍可能携带可比较的摘要。
struct shard_as_auth_t {
  // note: 'not_found' differs from 'not_usable' in that 'not_found'
  // does not carry an error message to be cluster-logged.
  // 区分校验失败、对象缺失、可选和无错但不具备来源资格。
  enum class usable_t : uint8_t { not_usable, not_found, usable, not_usable_no_err };

  // the ctor used when the shard should not be considered as auth
  // 无可用摘要的校验失败只交回错误原因。
  explicit shard_as_auth_t(std::string err_msg)
      : possible_auth{usable_t::not_usable}
      , error_text{err_msg}
      , oi{}
      , auth_iter{}
      , digest{std::nullopt}
  {}

  // the object cannot be found on the shard
  // 默认构造表示扫描表里没有这个对象。
  explicit shard_as_auth_t()
      : possible_auth{usable_t::not_found}
      , error_text{}
      , oi{}
      , auth_iter{}
      , digest{std::nullopt}
  {}

  // 已读出摘要但其他校验失败时仍保留摘要供交叉比较。
  shard_as_auth_t(std::string err_msg, std::optional<uint32_t> data_digest)
      : possible_auth{usable_t::not_usable}
      , error_text{err_msg}
      , oi{}
      , auth_iter{}
      , digest{data_digest}
  {}

  // possible auth candidate
  // 自检通过后保留对象信息，非主 EC 分片仍不得参与选源。
  shard_as_auth_t(const object_info_t& anoi,
                  shard_to_scrubmap_t::iterator it,
                  std::string err_msg,
                  std::optional<uint32_t> data_digest,
                  bool nonprimary_ec)
      : possible_auth{nonprimary_ec?usable_t::not_usable_no_err:usable_t::usable}
      , error_text{err_msg}
      , oi{anoi}
      , auth_iter{it}
      , digest{data_digest}
  {}


  // 调用者据此决定是否比较版本或单独报告失败。
  usable_t possible_auth;
  // 自检失败时汇集本片具体原因。
  std::string error_text;
  // 自检通过的对象信息，提供内部版本和逻辑大小。
  object_info_t oi;
  // 指向本块来源表，不能跨越下一次建块。
  shard_to_scrubmap_t::iterator auth_iter;
  // 实测数据摘要，空值表示未取得可比较的数值。
  std::optional<uint32_t> digest;
};

namespace fmt {
// the format specifier {D} is used to request debug output
template <>
struct formatter<shard_as_auth_t> {
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    auto it = ctx.begin();
    if (it != ctx.end()) {
      debug_log = (*it++) == 'D';
    }
    return it;
  }
  template <typename FormatContext>
  auto format(shard_as_auth_t const& as_auth, FormatContext& ctx) const
  {
    if (debug_log) {
      // note: 'if' chain, as hard to consistently (on all compilers) avoid some
      // warnings for a switch plus multiple return paths
      if (as_auth.possible_auth == shard_as_auth_t::usable_t::not_usable) {
        return fmt::format_to(ctx.out(),
                              "{{shard-not-usable:{}}}",
                              as_auth.error_text);
      }
      if (as_auth.possible_auth == shard_as_auth_t::usable_t::not_found) {
        return fmt::format_to(ctx.out(), "{{shard-not-found}}");
      }
      if (as_auth.possible_auth == shard_as_auth_t::usable_t::not_usable_no_err) {
        return fmt::format_to(ctx.out(),
                              "{{shard-not-usable-no-err:{}}}",
                              as_auth.error_text);
      }
      return fmt::format_to(ctx.out(),
                            "{{shard-usable: soid:{} {{txt:{}}} }}",
                            as_auth.oi.soid,
                            as_auth.error_text);

    } else {
      return fmt::format_to(
        ctx.out(),
        "usable:{} soid:{} {{txt:{}}}",
        (as_auth.possible_auth == shard_as_auth_t::usable_t::usable) ? "yes"
                                                                     : "no",
        as_auth.oi.soid,
        as_auth.error_text);
    }
  }

  bool debug_log{false};
};
} // namespace fmt

// 一个对象的选源结论和所有候选留下的分片证据。
struct auth_selection_t {
  // 成功时指向选中分片的表，失败时为表集合的尾迭代器。
  shard_to_scrubmap_t::const_iterator auth;  ///< an iter into one of this_chunk->maps
  // 选中来源的物理身份，未必等于 PG 主端。
  pg_shard_t auth_shard;               // set to auth->first
  // 保存选中对象信息，后续按其版本和大小比对。
  object_info_t auth_oi;
  // 逐片检查结果会继续补入缺失标记和比较错误。
  shard_info_map_t shard_map;
  // 为真才可解引用来源迭代器。
  bool is_auth_available{false};  ///< managed to select an auth' source?
  // 初值只表示尚未发现分歧，缺少实测摘要也可能保持为真。
  bool digest_match{true};        ///< do all (existing) digests match?
};

namespace fmt {

// note: some scrub tests are sensitive to the specific format of
// auth_selection_t listing in the logs
template <>
struct formatter<auth_selection_t> {
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    return ctx.begin();
  }

  template <typename FormatContext>
  auto format(auth_selection_t const& aus, FormatContext& ctx) const
  {
    return fmt::format_to(ctx.out(),
                          " {{AU-S: {}->{:x} OI({:x}:{}) {} dm:{}}} ",
                          aus.auth->first,
                          (uint64_t)(&aus.auth->second),
                          (uint64_t)(&aus.auth_oi),
                          aus.auth_oi,
                          aus.shard_map.size(),
                          aus.digest_match);
  }
};
} // namespace fmt


/**
 * the back-end data that is per-object
 */
// 逐对象重置的临时结果，比较结束后按需并入跨块记录。
struct object_scrub_data_t {
  // 对象未出现在这些分片的扫描表里。
  std::set<pg_shard_t> cur_missing;
  // 对象存在但不能作为可信副本的分片集合。
  std::set<pg_shard_t> cur_inconsistent;
  // 置位后用实测数据摘要改写对象信息，避免重复排入常规补写。
  bool fix_digest{false};
};



/**
 * the back-end data that is per-chunk
 *
 * Created by the Scrubber after all replicas' maps have arrived.
 */
// 本块从建本地空表到比较结束共用的状态，收齐进度由巡检器另记。
struct scrub_chunk_t {

  // 本地身份决定预建的表项，摘要容量按分片槽数传入。
  explicit scrub_chunk_t(pg_shard_t i_am, uint32_t ec_digest_sz);

  /// the working set of scrub maps: the received maps, plus
  /// Primary's own map.
  // 本地与副本表按来源分开保存，表项数不能代替就绪通知。
  std::map<pg_shard_t, ScrubMap> received_maps;

  /// a collection of all objs mentioned in the maps
  // 所有表的对象名并集，包含只在副本发现的对象。
  std::set<hobject_t> all_chunk_objects;

  // 建块时刻，用于计算是否达到摘要补写年龄。
  utime_t started{ceph_clock_now()};

  // 本块待提交的摘要补写和纠正请求。
  digests_fixes_t missing_digest;

  /// Map from object with errors to good peers
  // 仅为有异常目标的对象保留可用来源列表，尾项用于跨块留存。
  std::map<hobject_t, std::list<pg_shard_t>> authoritative;

  // 本块结束时移交给巡检器保存的两类错误。
  inconsistent_objs_t m_inconsistent_objs;

  /// shallow/deep error counters
  // 比较和快照核对共同累加，换块后重新计数。
  error_counters_t m_error_counts;

  // EC-related:
  // 当前对象按区内相对分片号存放的 EC 校验输入。
  shard_id_map<bufferlist> m_ec_digest_map;

  /// only one 'large OMAP' warning per chunk
  // 每块首个大 OMAP 触发告警，后续对象仍计数。
  bool m_large_omap_warning_issued{false};
};


/**
 * ScrubBackend wraps the data and operations required for the back-end part of
 * the scrubbing (i.e. for comparing the maps and fixing objects).
 *
 * Created anew upon each initiation of a scrub session.
 */
// 主端按块比较并跨块保留修复依据，副本复用本地快照索引检查。
class ScrubBackend {
 public:
  // Primary constructor
  // 主端传入完整 acting 集以区分单分片统计和多分片比较。
  ScrubBackend(ScrubBeListener& scrubber,
               PgScrubBeListener& pg,
               pg_shard_t i_am,
               bool repair,
               scrub_level_t shallow_or_deep,
               const std::set<pg_shard_t>& acting);

  // Replica constructor: no primary map
  // 副本无需收集其他分片的巡检表。
  ScrubBackend(ScrubBeListener& scrubber,
               PgScrubBeListener& pg,
               pg_shard_t i_am,
               bool repair,
               scrub_level_t shallow_or_deep);

  // 巡检器可在换块前读取本块的错误计数。
  friend class PgScrubber;
  friend class TestScrubBackend;

  /**
   * reset the per-chunk data structure (scrub_chunk_t).
   * Create an empty scrub-map for this shard, and place it
   * in the appropriate entry in 'received_maps'.
   *
   * @returns a pointer to the newly created ScrubMap.
   */
  // 重建本块状态，调用者随后通过访问器取得本地表。
  void new_chunk();

  // 返回本块可写表引用，只在本块生命周期内有效。
  ScrubMap& get_primary_scrubmap();

  /**
   * sets Backend's m_repair flag (setting m_mode_desc to a corresponding
   * string)
   */
  // 同步修复策略，不改变本轮已选择的巡检深度。
  void update_repair_status(bool should_repair);

  // 副本用本地扫描结果生成索引修正清单，末块由范围终点判定。
  std::vector<Scrub::snap_mapper_fix_t> replica_clean_meta(
    ScrubMap& smap,
    bool max_reached,
    const hobject_t& start,
    Scrub::SnapMapReaderI& snaps_getter);

  /**
   * decode the arriving MOSDRepScrubMap message, placing the replica's
   * scrub-map into received_maps[from].
   *
   * @param from replica
   */
  // 只解码指定来源的回报，接收登记及抢占检查由外层完成。
  void decode_received_map(pg_shard_t from, const MOSDRepScrubMap& msg);

  // 主端收齐且未被抢占时调用，返回错误明细和待执行的快照索引修正。
  objs_fix_list_t scrub_compare_maps(bool max_reached,
				     Scrub::SnapMapReaderI& snaps_getter);

  // 按可信版本登记缺失，返回目标分片次数，恢复完成需另行确认。
  int scrub_process_inconsistent();

  // 读取跨块累计的 OMAP 统计，引用由后端持有。
  const omap_stat_t& this_scrub_omapstats() const { return m_omap_stats; }

  /**
   * the number of objects that have an authoritative peer selected for
   * them (which equates with the number of damaged objects in this chunk)
   */
  // 返回本轮已留存可信来源的问题对象数，用于自动修复门限判断。
  int authoritative_peers_count() const { return m_auth_peer.size(); }

  std::ostream& logger_prefix(std::ostream* _dout, const ScrubBackend* t);

 private:
  // set/constructed at the ctor():
  // 借用所属巡检器，负责移交统计和摘要更新。
  ScrubBeListener& m_scrubber;
  // 借用 PG 接口获取布局并更新缺失记录。
  Scrub::PgScrubBeListener& m_pg;
  // 本地物理分片身份，用作本地表键。
  const pg_shard_t m_pg_whoami;
  // 当前是否允许修复，收尾时可由巡检器调整。
  bool m_repair;
  // 本轮固定的浅检或深检级别。
  const scrub_level_t m_depth;
  // 所属 PG 及分片标识。
  const spg_t m_pg_id;
  // 主端保存排除本地后的参与分片，空集走单份表路径。
  std::vector<pg_shard_t> m_acting_but_me;  // primary only
  // 复制池才直接比较不同副本的实测数据摘要。
  bool m_is_replicated{true};
  // 允许 EC 优化时按相对分片号查询预期版本。
  bool m_is_optimized_ec{false};
  // 当前修复或巡检模式对应的静态描述。
  std::string_view m_mode_desc;
  // 缓存所属 PG 的可读名称。
  std::string m_formatted_id;
  // 借用 PG 所属池的布局和快照策略。
  const PGPool& m_pool;
  // 允许不完整克隆时仍统计跳过数，但不逐个记缺失错误。
  bool m_incomplete_clones_allowed{false};

  /// collecting some scrub-session-wide omap stats
  // 整轮 OMAP 统计不会随建块清零。
  omap_stat_t m_omap_stats;

  /// Mapping: object with errors -> the selected good peer
  // 每个问题对象保留一份可信扫描记录和来源，用于收尾登记恢复。
  std::map<hobject_t, auth_peer_t> m_auth_peer;

  // EC related:
  /// size of the EC digest map, calculated based on the EC configuration
  // 支持 CRC 编解码的深度 EC 巡检取每区分片数，其余为零。
  uint32_t m_ec_digest_map_size{0};

  // shorthands:
  // 从 PG 上下文借用配置，读取年龄、大小和命名空间等限制。
  ConfigProxy& m_conf;
  // 巡检异常与大 OMAP 告警共用的集群日志接口。
  LoggerSinkSet& clog;

  // 逐片比较后分离确定可用的来源和暂未归责的差异。
  struct auth_and_obj_errs_t {
    // 完全匹配的来源，空列表时可能补入备用项。
    std::list<pg_shard_t> auth_list;
    // 仅有对象级差异的分片，有机会在无其他来源时被保留。
    std::set<pg_shard_t> object_errors;
  };

  // 建块前为空，重新构造时旧表及其迭代器一起失效。
  std::optional<scrub_chunk_t> this_chunk;

  /// the data collected/processed re the specific object being scrubbed
  // 每次开始比较新对象前清空的分类状态。
  object_scrub_data_t m_current_obj;

  /// Maps from objects with errors to missing peers
  // 跨块保存对象到缺失分片集合的映射。
  HobjToShardSetMapping m_missing;  // used by scrub_process_inconsistent()

  /// Maps from objects with errors to inconsistent peers
  // 跨块保存对象到内容异常分片集合的映射。
  HobjToShardSetMapping m_inconsistent;  // used by scrub_process_inconsistent()

  /// Cleaned std::map pending snap metadata scrub
  // 以本地表为底稿替换异常记录，并暂存可能跨块的尾组。
  ScrubMap m_cleaned_meta_map{};

  /// a reference to the primary map
  // 只读访问主端本块的本地扫描结果。
  const ScrubMap& my_map();

  /// shallow/deep error counters
  // 取本块计数快照供巡检器汇总。
  error_counters_t get_error_counts() const { return this_chunk->m_error_counts; }

  /**
   *  merge_to_authoritative_set() updates
   *   - this_chunk->maps[from] with the replicas' scrub-maps;
   *   - this_chunk->all_chunk_objects as a union of all the maps' objects;
   */
  // 从已收表构造对象名并集，要求本块集合尚为空。
  void merge_to_authoritative_set();

  // note: used by both Primary & replicas
  // 取出可检查的前缀，未到范围末尾时可能留下无头尾组。
  static ScrubMap clean_meta_map(ScrubMap& cleaned, bool max_reached);

  // 按对象并集执行比较，归集本块错误和修复依据。
  void compare_smaps();

  /// might return error messages to be cluster-logged
  // 比较单个对象，结构化结果写入后端，另返回可选的错误说明。
  std::optional<std::string> compare_obj_in_maps(const hobject_t& ho);

  /**
   * add the OMAP stats for the handled object to the m_omap_stats info.
   * Also warn if the object has large omap keys or values.
   */
  // 用一份选定记录累计键数、字节数和大对象数。
  void collect_omap_stats(
      const hobject_t& ho,
      const ScrubMap::object& auth_object);

  // 无完全匹配来源时尝试从仅有对象级差异的分片中保留一份。
  std::optional<auth_and_obj_errs_t> for_empty_auth_list(
    std::list<pg_shard_t>&& auths,
    std::set<pg_shard_t>&& obj_errors,
    shard_to_scrubmap_t::const_iterator auth,
    const hobject_t& ho,
    std::stringstream& errstream);

  // 逐片核对并分类，同时补充对象报告和分片错误计数。
  auth_and_obj_errs_t match_in_shards(const hobject_t& ho,
                                      auth_selection_t& auth_sel,
                                      inconsistent_obj_wrapper& obj_result,
                                      std::stringstream& errstream);

  /// Deep-scrub CRC of each EC shard, one map per zone, keyed by relative
  /// shard.
  // 按区和相对分片号排列补齐到统一长度的 CRC。
  std::vector<shard_id_map<bufferlist>> collect_ec_zone_digests(
      const hobject_t& ho,
      const auth_selection_t& auth_sel);

  /// Copies of a relative shard whose CRC differs from the copy in the first
  /// zone whose stripe decodes consistently, mapped to that copy's absolute
  /// shard. zone_digests gets that copy's CRC in their place. Without
  /// crc_decode no stripe is checked, so the CRC that most zones hold wins.
  // 跨区比较同位置副本，返回可疑片与对照片的物理编号映射。
  std::map<shard_id_t, shard_id_t> find_corrupt_zone_copies(
      const hobject_t& ho,
      const auth_selection_t& auth_sel,
      std::vector<shard_id_map<bufferlist>>& zone_digests,
      bool crc_decode);

  /// Data shards whose CRC does not decode from the rest of one zone's
  /// stripe, or nullopt if it cannot be decoded. Unseeds the digests.
  // 原地校正摘要并试解码，空可选值表示分片组合无法校验。
  std::optional<std::set<shard_id_t>> ec_stripe_mismatches(
      const hobject_t& ho,
      const auth_selection_t& auth_sel,
      shard_id_map<bufferlist>& digests);

  /// Coding CRC check of one zone's stripe; digests are keyed by relative
  /// shard.
  // 将区内试解码差异转换为对象错误和深检计数。
  void check_ec_stripe_digests(const hobject_t& ho,
                               const auth_selection_t& auth_sel,
                               int zone,
                               shard_id_map<bufferlist>& digests,
                               inconsistent_obj_wrapper& obj_result,
                               std::stringstream& errstream);

  // returns: true if a discrepancy was found
  // 返回是否发现比较差异，分片错误和对象错误分别写入输出记录。
  bool compare_obj_details(pg_shard_t auth_shard,
                           const ScrubMap::object& auth,
                           const object_info_t& auth_oi,
                           const ScrubMap::object& candidate,
                           shard_info_wrapper& shard_result,
                           inconsistent_obj_wrapper& obj_result,
                           std::stringstream& errorstream,
                           bool has_snapset,
                           const pg_shard_t &shard);

  // 将坏分片按可信记录中的对象版本交给 PG 的缺失跟踪机制。
  void repair_object(
      const hobject_t& soid,
      pg_shard_t ok_shard,
      const ScrubMap::object& ok_object_smap,
      const std::set<pg_shard_t>& bad_peers);

  /**
   * An auxiliary used by select_auth_object() to test a specific shard
   * as a possible auth candidate.
   * @param ho        the hobject for which we are looking for an auth source
   * @param srd       the candidate shard
   * @param shard_map [out] a collection of shard_info-s per shard.
   * possible_auth_shard() might set error flags in the relevant (this shard's)
   * entry.
   */
  // 检查候选自身的属性、身份和长度，并保留可用的摘要证据。
  shard_as_auth_t possible_auth_shard(const hobject_t& ho,
                                      const pg_shard_t& srd,
                                      shard_info_map_t& shard_map);

  // 在符合条件的候选间按版本和已有摘要数量选源。
  auth_selection_t select_auth_object(const hobject_t& ho,
                                      std::stringstream& errstream);

  // 汇合各区的相对分片摘要，重编码检查首个校验分片。
  void setup_ec_digest_map(auth_selection_t& auth_selection,
                           const hobject_t& ho);

  // 摘要策略依次为不更新、超过年龄门限才更新和直接更新。
  enum class digest_fixing_t { no, if_aged, force };

  /*
   *  an aux used by inconsistents() to determine whether to fix the digest
   */
  // 根据实测摘要、记录值和修复开关选择更新策略。
  [[nodiscard]] digest_fixing_t should_fix_digest(
    const hobject_t& ho,
    const ScrubMap::object& auth_object,
    const object_info_t& auth_oi,
    bool repair_flag,
    std::stringstream& errstream);

  // 汇总本对象的缺失与不一致分片，并按需排入摘要修正。
  void inconsistents(const hobject_t& ho,
                     const ScrubMap::object& auth_object,
                     object_info_t& auth_oi,  // consider moving to object
                     auth_and_obj_errs_t&& auth_n_errs,
                     std::stringstream& errstream);

  // 推进期望克隆游标到目标编号或列表末尾，返回跳过数。
  int process_clones_to(const std::optional<hobject_t>& head,
                        const std::optional<SnapSet>& snapset,
                        std::optional<snapid_t> target,
                        std::vector<snapid_t>::reverse_iterator* curclone,
                        inconsistent_snapset_wrapper& e);

  /**
   * Validate consistency of the object info and snap sets.
   */
  // 核对完整对象组的快照关系，汇入统计并提交本块摘要列表。
  void scrub_snapshot_metadata(ScrubMap& map, const pg_shard_t &srd);

  /**
   *  Updates the "global" (i.e. - not 'per-chunk') databases:
   *   - in m_authoritative: a list of good peers for each "problem" object in
   *     the current chunk;
   *   - in m_cleaned_meta_map: a "cleaned" version of the object (the one from
   *     the selected shard).
   */
  // 选出供整轮恢复使用的记录，并替换快照检查底稿中的相应对象。
  void update_authoritative();

  void log_missing(int missing,
                   const std::optional<hobject_t>& head,
                   const char* logged_func_name);

  /**
   * returns a list of snaps "fix orders"
   */
  // 从可解码的头对象推导同组克隆的索引修正清单。
  std::vector<Scrub::snap_mapper_fix_t> scan_snaps(
    ScrubMap& smap,
    Scrub::SnapMapReaderI& snaps_getter);

  /**
   * an aux used by scan_snaps(), possibly returning a fix-order
   * for a specific hobject.
   */
  // 对单个克隆决定添加、覆盖、更新或不生成指令。
  std::optional<Scrub::snap_mapper_fix_t> scan_object_snaps(
    const hobject_t& hoid,
    const SnapSet& snapset,
    Scrub::SnapMapReaderI& snaps_getter);

  // accessing the PG backend for this translation service
  // 将逻辑字节数换算成分片字节数，有哈希信息时可按实测长度识别旧布局。
  uint64_t logical_to_ondisk_size(uint64_t logical_size,
                                 shard_id_t shard_id,
                                 bool object_is_legacy_ec = false,
                                 uint64_t expected_size = 0) const;
  std::string extract_crcs_from_map(const shard_id_map<bufferlist>& map);
  std::string extract_crc_from_bufferlist(const bufferlist& crc_buffer);
  // 从最低有效字节起按零基下标提取 CRC 的一个字节。
  char retrieve_byte(uint32_t value, uint32_t index) {
    return value >> (8 * index) & 0xFF;
  }
};

namespace fmt {

template <>
struct formatter<data_omap_digests_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const data_omap_digests_t& dg, FormatContext& ctx) const
  {
    // can't use value_or() due to different output types
    if (std::get<0>(dg).has_value()) {
      fmt::format_to(ctx.out(), "[{:#x}/", std::get<0>(dg).value());
    } else {
      fmt::format_to(ctx.out(), "[---/");
    }
    if (std::get<1>(dg).has_value()) {
      return fmt::format_to(ctx.out(), "{:#x}]", std::get<1>(dg).value());
    } else {
      return fmt::format_to(ctx.out(), "---]");
    }
  }
};

template <>
struct formatter<std::pair<hobject_t, data_omap_digests_t>> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const std::pair<hobject_t, data_omap_digests_t>& x,
	      FormatContext& ctx) const
  {
    return fmt::format_to(ctx.out(),
			  "{{ {} - {} }}",
			  std::get<0>(x),
			  std::get<1>(x));
  }
};
} // namespace fmt
