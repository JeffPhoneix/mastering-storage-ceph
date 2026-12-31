// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once
/**
 * \file fmtlib formatters for some osd_types.h classes
 */

#include "common/hobject.h"
#include "include/types_fmt.h"
// formatter<osd_reqid_t> below formats req_id.name (entity_name_t), so its
// formatter must be visible here, otherwise it gets instantiated before
// msg_fmt.h is pulled in by a later include (explicit-specialization-after-
// instantiation under compile-time {fmt} checking).
#include "msg/msg_fmt.h"
#include "osd/osd_types.h"
#include <fmt/chrono.h>
#include <fmt/ranges.h>
#include <fmt/std.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

namespace fmt {
// PG 日志条目和对象元数据共用请求标识的文本形式，主 PG 查重仍使用原始请求标识。
template <>
struct formatter<osd_reqid_t> {
  // 返回起点表示不消费格式选项，由 fmt 检查占位符是否结束。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 把请求发起者、实例代次和事务号写入调用方的输出序列。
  template <typename FormatContext>
  auto format(const osd_reqid_t& req_id, FormatContext& ctx) const
  {
    // 实体名自带类型和编号，文本把代次放在事务号前，二进制编码的后两项顺序相反。
    return fmt::format_to(ctx.out(), "{}.{}:{}", req_id.name, req_id.inc,
			  req_id.tid);
  }
};

// 历史区间的参与者用 OSD 和分片号定位，同一 OSD 上的不同分片可据此区分。
template <>
struct formatter<pg_shard_t> {
  // 分片的显示形式由值决定，不接受额外格式选项。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 先判断参与者是否已定义，再决定是否附加分片号。
  template <typename FormatContext>
  auto format(const pg_shard_t& shrd, FormatContext& ctx) const
  {
    // 默认构造时 OSD 为 -1，且分片号也为空，须优先输出问号。
    if (shrd.is_undefined()) {
      return fmt::format_to(ctx.out(), "?");
    }
    // 无分片号时只输出 OSD，get_osd() 会将空缺位置 NO_OSD 写成 NONE。
    if (shrd.shard == shard_id_t::NO_SHARD) {
      return fmt::format_to(ctx.out(), "{}", shrd.get_osd());
    }
    // 分片零也是有效编号，括号内按十进制输出。
    return fmt::format_to(ctx.out(), "{}({:d})", shrd.get_osd(), shrd.shard);
  }
};

// 对象内部版本与 PG 日志位置共用这对数值，客户端可见的 user_version 单独记录。
template <>
struct formatter<eversion_t> {
  // 版本使用固定写法，不解析宽度或进制选项。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 用单引号分隔 OSDMap 的 epoch 和 PG 更新序号，零版本也保留两项。
  template <typename FormatContext>
  auto format(const eversion_t& ev, FormatContext& ctx) const
  {
    return fmt::format_to(ctx.out(), "{}'{}", ev.epoch, ev.version);
  }
};

// 分块清单的每个映射值描述目标对象中被引用的一段数据。
template <>
struct formatter<chunk_info_t> {
  // 分块条目固定输出范围、对象和状态，不消费格式选项。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 长度和目标对象内的偏移均以字节计，源对象内的起点由外层映射的键给出。
  template <typename FormatContext>
  auto format(const chunk_info_t& ci, FormatContext& ctx) const
  {
    // 将标志位展开为名称，便于识别分块缺失或已持有引用等状态。
    return fmt::format_to(ctx.out(), "(len: {} oid: {} offset: {} flags: {})",
			  ci.length, ci.oid, ci.offset,
			  ci.get_flag_string(ci.flags));
  }
};

// 对象清单按类型解释目标信息，避免同时展示两种布局的字段。
template <>
struct formatter<object_manifest_t> {
  // 清单类型来自对象元数据，无需调用者指定。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 先写类型名，空清单和未知类型都只保留这一项。
  template <typename FormatContext>
  auto format(const object_manifest_t& om, FormatContext& ctx) const
  {
    fmt::format_to(ctx.out(), "manifest({}", om.get_type_name());
    // 整个对象重定向时只有一个目标对象。
    if (om.is_redirect()) {
      fmt::format_to(ctx.out(), " {}", om.redirect_target);
    // 分块布局按源偏移列出各段，每个映射值交给分块格式化器。
    } else if (om.is_chunked()) {
      fmt::format_to(ctx.out(), " {}", om.chunk_map);
    }
    return fmt::format_to(ctx.out(), ")");
  }
};

// 对象状态摘要把内部版本、最近请求和用户版本放在一起，便于对照 PG 日志。
template <>
struct formatter<object_info_t> {
  // 可选字段由元数据标志控制，不从格式串选择。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 读取调用方提供的对象状态，输出本身不表示该版本已经提交。
  template <typename FormatContext>
  auto format(const object_info_t& oi, FormatContext& ctx) const
  {
    // 无标志时省去名称，s 后是对象字节数，uv 后是用户版本。
    fmt::format_to(ctx.out(), "{}({} {} {} s {} uv {}", oi.soid, oi.version,
		   oi.last_reqid, (oi.flags ? oi.get_flag_string() : ""), oi.size,
		   oi.user_version);
    // 数据 CRC32C 的有效性由标志决定，校验值为零也可以有效。
    if (oi.is_data_digest()) {
      fmt::format_to(ctx.out(), " dd {:x}", oi.data_digest);
    }
    // OMAP 有独立的有效标志，即使没有数据摘要也可输出其十六进制校验值。
    if (oi.is_omap_digest()) {
      fmt::format_to(ctx.out(), " od {:x}", oi.omap_digest);
    }

    // 依次列出预期对象大小、预期单次写入大小（均为字节）和分配提示标志。
    fmt::format_to(ctx.out(), " alloc_hint [{} {} {}]", oi.expected_object_size,
		   oi.expected_write_size, oi.alloc_hint_flags);

    // 仅在对象声明持有清单时展开重定向或分块信息。
    if (oi.has_manifest()) {
      fmt::format_to(ctx.out(), " {}", oi.manifest);
    }
    // 未单列分片版本时，按分片查询会回退到对象版本，无需重复列出。
    if (!oi.shard_versions.empty()) {
      fmt::format_to(ctx.out(), " shard_versions={}", oi.shard_versions);
    }
    return fmt::format_to(ctx.out(), ")");
  }
};

// PG 标识由池编号和池内的放置种子组成。
template <>
struct formatter<pg_t> {
  // 两个字段的进制固定，不读取外部进制选项。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 点号前的池编号用十进制，点号后的种子用小写十六进制。
  template <typename FormatContext>
  auto format(const pg_t& pg, FormatContext& ctx) const
  {
    return fmt::format_to(ctx.out(), "{}.{:x}", pg.pool(), pg.m_seed);
  }
};


// 分片 PG 标识沿用普通 PG 的前缀，后缀标明分片而非承载它的 OSD。
template <>
struct formatter<spg_t> {
  // 是否带后缀由分片号决定，不消费格式选项。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 两条路径都复用 pg_t 的池编号和种子写法。
  template <typename FormatContext>
  auto format(const spg_t& spg, FormatContext& ctx) const
  {
    // 仅哨兵值省略后缀，编号零仍写成 s0。
    if (shard_id_t::NO_SHARD == spg.shard) {
      return fmt::format_to(ctx.out(), "{}", spg.pgid);
    } else {
      return fmt::format_to(ctx.out(), "{}s{}", spg.pgid, spg.shard.id);
    }
  }
};

// PG 历史汇总跨副本获知的进度，可与本地记录的启动进度对照。
template <>
struct formatter<pg_history_t> {
  // 历史摘要的缩写和排列固定，不解析自定义选项。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 将创建、启动、清洁和映射变化的时间点按 OSDMap 的 epoch 列出。
  template <typename FormatContext>
  auto format(const pg_history_t& pgh, FormatContext& ctx) const
  {
    // ec 依次表示 PG 和池的创建 epoch，lis/c 给出最近启动和清洁所在区间的起点。
    // les/c/f 列出启动、清洁和标满的 epoch，sis 给出当前映射区间的起点。
    fmt::format_to(ctx.out(),
		   "ec={}/{} lis/c={}/{} les/c/f={}/{}/{} sis={}",
		   pgh.epoch_created,
		   pgh.epoch_pool_created,
		   pgh.last_interval_started,
		   pgh.last_interval_clean,
		   pgh.last_epoch_started,
		   pgh.last_epoch_clean,
		   pgh.last_epoch_marked_full,
		   pgh.same_interval_since);

    // 上一区间仍可能可读的时长上界相对编码时刻计算，零值省略，保留已有输出。
    if (pgh.prior_readable_until_ub != ceph::timespan::zero()) {
      return fmt::format_to(ctx.out(),
			    " pruub={}",
			    pgh.prior_readable_until_ub);
    } else {
      return ctx.out();
    }
  }
};

// PG 摘要分别表达创建记录、更新进度和回填边界，三者各有独立判据。
template <>
struct formatter<pg_info_t> {
  // 进度字段随 PG 状态增减，不接受格式选项。
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  // 将本地分片的日志范围和启动记录与 PG 历史并列输出。
  template <typename FormatContext>
  auto format(const pg_info_t& pgi, FormatContext& ctx) const
  {
    // 创建 epoch 为零时标记 DNE，仍继续检查更新序号。
    fmt::format_to(ctx.out(), "{}({}", pgi.pgid, (pgi.dne() ? " DNE" : ""));
    // empty 依据 last_update.version 为零判定，不能从当前对象数推断。
    if (pgi.is_empty()) {
      fmt::format_to(ctx.out(), " empty");
    } else {
      fmt::format_to(ctx.out(), " v {}", pgi.last_update);
      // 只有完整进度与最新更新不同时才额外列出 lc。
      if (pgi.last_complete != pgi.last_update) {
	fmt::format_to(ctx.out(), " lc {}", pgi.last_complete);
      }
      // 日志区间左开右闭，排除裁剪边界并包含最新更新。
      fmt::format_to(ctx.out(), " ({},{}]", pgi.log_tail, pgi.last_update);
    }
    // 回填游标尚未到达最大对象哨兵时，即使标为 empty 也要显示边界。
    if (pgi.is_incomplete()) {
      fmt::format_to(ctx.out(), " lb {}", pgi.last_backfill);
    }
    // local-lis/les 只反映本 OSD 上最近启动区间的起点和启动 epoch。
    fmt::format_to(ctx.out(),
		   " local-lis/les={}/{}",
		   pgi.last_interval_started,
		   pgi.last_epoch_started);
    // n 取自 PG 统计的对象数，随后追加跨副本的历史摘要。
    return fmt::format_to(ctx.out(),
			  " n={} {})",
			  pgi.stats.stats.sum.num_objects,
			  pgi.history);
  }
};

// snaps and snap-sets

template <>
struct formatter<SnapSet> {
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    auto it = ctx.begin();
    if (it != ctx.end() && *it == 'D') {
      verbose = true;
      ++it;
    }
    return it;
  }

  template <typename FormatContext>
  auto format(const SnapSet& snps, FormatContext& ctx) const
  {
    if (verbose) {
      // similar to SnapSet::dump()
      fmt::format_to(ctx.out(),
		     "snaps{{{}: clns ({}): ",
		     snps.seq,
		     snps.clones.size());
      for (auto cln : snps.clones) {

	fmt::format_to(ctx.out(), "[{}: sz:", cln);

	auto cs = snps.clone_size.find(cln);
	if (cs != snps.clone_size.end()) {
	  fmt::format_to(ctx.out(), "{} ", cs->second);
	} else {
	  fmt::format_to(ctx.out(), "??");
	}

	auto co = snps.clone_overlap.find(cln);
	if (co != snps.clone_overlap.end()) {
	  fmt::format_to(ctx.out(), "olp:{} ", co->second);
	} else {
	  fmt::format_to(ctx.out(), "olp:?? ");
	}

	auto cln_snps = snps.clone_snaps.find(cln);
	if (cln_snps != snps.clone_snaps.end()) {
	  fmt::format_to(ctx.out(), "cl-snps:{} ]", cln_snps->second);
	} else {
	  fmt::format_to(ctx.out(), "cl-snps:?? ]");
	}
      }

      return fmt::format_to(ctx.out(), "}}");

    } else {
      return fmt::format_to(ctx.out(),
			    "{}={}",
			    snps.seq,
			    snps.clone_snaps);
    }
  }

  bool verbose{false};
};

template <>
struct formatter<ScrubMap::object> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  ///\todo: consider passing the 'D" flag to control snapset dump
  template <typename FormatContext>
  auto format(const ScrubMap::object& so, FormatContext& ctx) const
  {
    fmt::format_to(ctx.out(),
		   "so{{ sz:{} dd:{} od:{} ",
		   so.size,
		   so.digest,
		   so.digest_present);

    // note the special handling of (1) OI_ATTR and (2) non-printables
    for (auto [k, v] : so.attrs) {
      std::string bkstr = v.to_str();
      if (k == std::string{OI_ATTR}) {
	/// \todo consider parsing the OI args here. Maybe add a specific format
	/// specifier
	fmt::format_to(ctx.out(), "{{{}:<<OI_ATTR>>({})}} ", k, bkstr.length());
      } else if (k == std::string{SS_ATTR}) {
	SnapSet sns{v};
	fmt::format_to(ctx.out(), "{{{}:{:D}}} ", k, sns);
      } else {
	fmt::format_to(ctx.out(), "{{{}:{}({})}} ", k, bkstr, bkstr.length());
      }
    }

    return fmt::format_to(ctx.out(), "}}");
  }
};

template <>
struct formatter<ScrubMap> {
  template <typename ParseContext>
  constexpr auto parse(ParseContext& ctx)
  {
    auto it = ctx.begin();
    if (it != ctx.end() && *it == 'D') {
      debug_log = true;	 // list the objects
      ++it;
    }
    return it;
  }

  template <typename FormatContext>
  auto format(const ScrubMap& smap, FormatContext& ctx) const
  {
    fmt::format_to(ctx.out(),
		   "smap{{ valid:{} incr-since:{} #:{}",
		   smap.valid_through,
		   smap.incr_since,
		   smap.objects.size());
    if (debug_log) {
      fmt::format_to(ctx.out(), " objects:");
      for (const auto& [ho, so] : smap.objects) {
	fmt::format_to(ctx.out(), "\n\th.o<{}>:<{}> ", ho, so);
      }
      fmt::format_to(ctx.out(), "\n");
    }
    return fmt::format_to(ctx.out(), "}}");
  }

  bool debug_log{false};
};

template <>
struct formatter<object_stat_sum_t> {
  constexpr auto parse(format_parse_context& ctx) { return ctx.begin(); }

  template <typename FormatContext>
  auto format(const object_stat_sum_t &stats, FormatContext& ctx) const
  {
#define FORMAT(FIELD) fmt::format_to(ctx.out(), #FIELD"={}, ", stats.FIELD);
    fmt::format_to(ctx.out(), "object_stat_sum_t(");
    FORMAT(num_bytes);
    FORMAT(num_objects);
    FORMAT(num_object_clones);
    FORMAT(num_object_copies);
    FORMAT(num_objects_missing_on_primary);
    FORMAT(num_objects_missing);
    FORMAT(num_objects_degraded);
    FORMAT(num_objects_misplaced);
    FORMAT(num_objects_unfound);
    FORMAT(num_rd);
    FORMAT(num_rd_kb);
    FORMAT(num_wr);
    FORMAT(num_wr_kb);
    FORMAT(num_large_omap_objects);
    FORMAT(num_objects_manifest);
    FORMAT(num_omap_bytes);
    FORMAT(num_omap_keys);
    FORMAT(num_shallow_scrub_errors);
    FORMAT(num_deep_scrub_errors);
    FORMAT(num_scrub_errors);
    FORMAT(num_objects_recovered);
    FORMAT(num_bytes_recovered);
    FORMAT(num_keys_recovered);
    FORMAT(num_objects_dirty);
    FORMAT(num_whiteouts);
    FORMAT(num_objects_omap);
    FORMAT(num_objects_hit_set_archive);
    FORMAT(num_bytes_hit_set_archive);
    FORMAT(num_flush);
    FORMAT(num_flush_kb);
    FORMAT(num_evict);
    FORMAT(num_evict_kb);
    FORMAT(num_promote);
    FORMAT(num_flush_mode_high);
    FORMAT(num_flush_mode_low);
    FORMAT(num_evict_mode_some);
    FORMAT(num_evict_mode_full);
    FORMAT(num_objects_pinned);
    FORMAT(num_legacy_snapsets);
    return fmt::format_to(
      ctx.out(), "num_objects_repaired={})",
      stats.num_objects_repaired);
#undef FORMAT
  }
};
} // namespace fmt

inline std::ostream &operator<<(std::ostream &lhs, const object_stat_sum_t &sum) {
  return lhs << fmt::format("{}", sum);
}

#if FMT_VERSION >= 90000
template <bool TrackChanges> struct fmt::formatter<pg_missing_set<TrackChanges>> : fmt::ostream_formatter {};
template <> struct fmt::formatter<pool_opts_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<store_statfs_t> : fmt::ostream_formatter {};
#endif
