// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "./PrimaryLogScrub.h"

#include <sstream>

#include "common/debug.h"
#include "common/scrub_types.h"
#include "osd/PeeringState.h"
#include "osd/PrimaryLogPG.h"
#include "osd/osd_types_fmt.h"

#include "scrub_machine.h"

#define dout_context (m_osds->cct)
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout, this)

template <class T>
static ostream& _prefix(std::ostream* _dout, T* t)
{
  return t->gen_prefix(*_dout);
}

using namespace Scrub;

namespace {

/**
 * Copy into 'stats' only the members of object_stat_sum_t that a scrub
 * recomputes (the ones ScrubBackend adds to m_scrub_cstat), leaving all
 * other members untouched, and mark the adopted values as valid again.
 *
 * Assigning the whole scrubbed collection would reset to zero:
 * - cumulative counters that scrub does not track (num_rd, num_wr,
 *   num_*_recovered, ...). The pool and cluster sums built from them
 *   would go backwards, breaking the client I/O and recovery rates shown
 *   by 'ceph -s' and the rate() of the exported pool counters.
 *   Note that m_scrub_cstat does hold some I/O counts: via
 *   stats_of_handled_objects() it accumulates the full delta_stats of
 *   writes to already-scrubbed objects. These are partial values and must
 *   not be used - the PG stats already account for those writes;
 * - the scrub error and omap members, which are only maintained by
 *   emit_scrub_result() (and only recomputed by a deep scrub). A shallow
 *   scrub would otherwise drop the deep scrub errors found earlier,
 *   clearing PG_STATE_INCONSISTENT while the damage is still there.
 *
 * Keep in sync with crimson::osd::scrub::foreach_scrub_checked_stat().
 */
// 只采纳扫描能重算的字段，保留历史读写、恢复计数和另行维护的巡检错误。
void adopt_scrub_checked_stats(
    pg_stat_t& stats,
    const object_stat_sum_t& scrubbed)
{
  // 直接更新 PG 的汇总项，避免把巡检期间零散收集的写入次数当作累计值。
  auto& sum = stats.stats.sum;
  // 对象数与字节数按后端核算结果写回，克隆数和白化标记数各自保留。
  sum.num_objects = scrubbed.num_objects;
  sum.num_bytes = scrubbed.num_bytes;
  sum.num_object_clones = scrubbed.num_object_clones;
  sum.num_whiteouts = scrubbed.num_whiteouts;
  // 这里统计带有相应属性的对象数，含 OMAP 的对象数与 OMAP 键数分开维护。
  sum.num_objects_dirty = scrubbed.num_objects_dirty;
  sum.num_objects_omap = scrubbed.num_objects_omap;
  sum.num_objects_pinned = scrubbed.num_objects_pinned;
  // 命中集归档同时核算对象个数和字节数，两者各有有效性标志。
  sum.num_objects_hit_set_archive = scrubbed.num_objects_hit_set_archive;
  sum.num_bytes_hit_set_archive = scrubbed.num_bytes_hit_set_archive;
  sum.num_objects_manifest = scrubbed.num_objects_manifest;

  // 已替换的分项可重新参与核对，整份统计的有效性由调用方决定。
  stats.dirty_stats_invalid = false;
  stats.omap_stats_invalid = false;
  stats.hitset_stats_invalid = false;
  stats.hitset_bytes_stats_invalid = false;
  stats.pin_stats_invalid = false;
  stats.manifest_stats_invalid = false;
}

}  // namespace

// 调用方已校验 PG 区间，这里只填充该页记录，保留结果中的区间号。
bool PrimaryLogScrub::get_store_errors(const scrub_ls_arg_t& arg,
				       scrub_ls_result_t& res_inout) const
{
  // 尚未建库或清理时已移交所有权，调用方将查询失败映射为 -ENOENT。
  if (!m_store) {
    return false;
  }

  // 快照集只查浅巡检库，起点排除上一页末项，条数受请求上限约束。
  if (arg.get_snapsets) {
    res_inout.vals = m_store->get_snap_errors(m_pg->get_pgid().pool(),
					      arg.start_after,
					      arg.max_return);
  } else {
    // 对象错误按当前池的键范围归并深浅两库。
    res_inout.vals = m_store->get_object_errors(m_pg->get_pgid().pool(),
						arg.start_after,
						arg.max_return);
  }
  // 有库即返回真，调用方即使拿到空页也会编码结果。
  return true;
}

/// \todo combine the multiple transactions into a single one
// 将本块待修正的摘要分别做成 PG 修改操作，由状态机等待这一批结束。
void PrimaryLogScrub::submit_digest_fixes(const digests_fixes_t& fixes)
{
  // note: the following line was modified from '+=' to '=', as we should not
  // encounter previous-chunk digest updates after starting a new chunk
  // 按本块对象数重新计数，空批或全跳过时由等待态的首次检查推动进度。
  num_digest_updates_pending = fixes.size();
  dout(10) << __func__
	   << ": num_digest_updates_pending: " << num_digest_updates_pending
	   << dendl;

  // 每个对象独立提交，两种摘要共用该对象的一次版本变更。
  for (auto& [obj, dgs] : fixes) {

    // 只查找已有对象，禁止为缺失对象按新建路径准备上下文。
    ObjectContextRef obc = m_pl_pg->get_object_context(obj, false);
    // 无上下文就不会有复制回调，必须当场扣掉这一项再继续。
    if (!obc) {
      m_osds->clog->error() << m_pg_id << " " << m_mode_desc
			    << " cannot get object context for object " << obj;
      num_digest_updates_pending--;
      continue;
    }
    dout(15) << fmt::format(
		  "{}: {}, pg[{}] {}/{}", __func__, num_digest_updates_pending,
		  m_pg_id, obj, dgs)
	     << dendl;
    // 对象信息里记录的标识与扫描目标不符时，不能沿用它写回摘要。
    if (obc->obs.oi.soid != obj) {
      m_osds->clog->error()
	<< m_pg_id << " " << m_mode_desc << " " << obj
	<< " : object has a valid oi attr with a mismatched name, "
	<< " obc->obs.oi.soid: " << obc->obs.oi.soid;
      // 该项同样没有发出操作，剩余对象仍可独立处理。
      num_digest_updates_pending--;
      continue;
    }

    // 基于当前对象状态构造待写副本，先在上下文中准备元数据。
    PrimaryLogPG::OpContextUPtr ctx = m_pl_pg->simple_opc_create(obc);
    // 为这次修改分配 PG 日志版本，同时保留对象原有的修改时间。
    ctx->at_version = m_pl_pg->get_next_version();
    ctx->mtime = utime_t();  // do not update mtime
    // 第一项有值时写数据摘要，缺值表示撤销旧摘要，不能当作保持不变。
    if (dgs.first) {
      ctx->new_obs.oi.set_data_digest(*dgs.first);
    } else {
      ctx->new_obs.oi.clear_data_digest();
    }
    // 第二项独立决定 OMAP 摘要的有效性，数值为零仍可表示有效摘要。
    if (dgs.second) {
      ctx->new_obs.oi.set_omap_digest(*dgs.second);
    } else {
      ctx->new_obs.oi.clear_omap_digest();
    }
    // 按 MODIFY 收尾对象元数据和日志，随后才能交给复制流程。
    m_pl_pg->finish_ctx(ctx.get(), pg_log_entry_t::MODIFY);


    // 提交前挂好成功回调，PG 按复制队列顺序处理已全部提交的操作。
    ctx->register_on_success([this]() {
      // 取消复制会清除成功回调，巡检重置另行清零；正常路径仅从一减到零时唤醒。
      if ((num_digest_updates_pending >= 1) &&
	  (--num_digest_updates_pending == 0)) {
	// 将摘要完成事件排回 OSD，由 PG 是否阻塞其他操作决定排队优先级。
	m_osds->queue_scrub_digest_update(m_pl_pg,
					  m_pl_pg->is_scrub_blocking_ops());
      }
    });

    // 移交上下文并发起复制，函数返回时不能据此认定副本已经提交。
    m_pl_pg->simple_opc_submit(std::move(ctx));
  }
}

//  a forwarder used by the scrubber backend

// 后端逐对象交来核算值，先累积到本轮巡检的独立统计中。
void PrimaryLogScrub::add_to_stats(const object_stat_sum_t& stat)
{
  dout(20) << fmt::format(
		"{} objs+{} clns+{} -> scrub_objs={} scrub_clns={}",
		__func__, stat.num_objects, stat.num_object_clones,
		m_scrub_cstat.sum.num_objects + stat.num_objects,
		m_scrub_cstat.sum.num_object_clones + stat.num_object_clones)
	   << dendl;
  // 保留前面各块的贡献，等整轮扫描结束再与 PG 核对。
  m_scrub_cstat.add(stat);
}


// 先恢复失效统计，再区分单纯记账偏差和伴随对象错误的偏差。
void PrimaryLogScrub::_scrub_finish()
{
  // 引用 PG 当前信息，使下方比较能看到前一步刚采纳的统计。
  auto& info = m_pg->get_pg_info(ScrubberPasskey{});  ///< a temporary alias

  dout(10) << __func__ << " info stats: "
	   << (info.stats.stats_invalid ? "invalid" : "valid")
	   << " m_is_repair: " << m_is_repair << dendl;

  // 整体统计已失效时先重建基准，避免拿已知不可靠的旧值报错。
  if (info.stats.stats_invalid) {
    // 通过恢复状态更新统计，让它跟踪整体有效性变化。
    m_pl_pg->recovery_state.update_stats([=, this](auto& history, auto& stats) {
      // 只恢复扫描覆盖的字段，再解除整份统计的失效标记。
      adopt_scrub_checked_stats(stats, m_scrub_cstat.sum);
      stats.stats_invalid = false;
      // 返回假表示不要求 update_stats 在此立即发布，修改已经生效。
      return false;
    });

    // 启用缓存分层代理时，用恢复后的统计重新选择代理工作模式。
    if (m_pl_pg->agent_state) {
      m_pl_pg->agent_choose_mode();
    }
  }

  dout(10) << m_mode_desc << " got " << m_scrub_cstat.sum.num_objects << "/"
	   << info.stats.stats.sum.num_objects << " objects, "
	   << m_scrub_cstat.sum.num_object_clones << "/"
	   << info.stats.stats.sum.num_object_clones << " clones, "
	   << m_scrub_cstat.sum.num_objects_dirty << "/"
	   << info.stats.stats.sum.num_objects_dirty << " dirty, "
	   << m_scrub_cstat.sum.num_objects_omap << "/"
	   << info.stats.stats.sum.num_objects_omap << " omap, "
	   << m_scrub_cstat.sum.num_objects_pinned << "/"
	   << info.stats.stats.sum.num_objects_pinned << " pinned, "
	   << m_scrub_cstat.sum.num_objects_hit_set_archive << "/"
	   << info.stats.stats.sum.num_objects_hit_set_archive
	   << " hit_set_archive, " << m_scrub_cstat.sum.num_bytes << "/"
	   << info.stats.stats.sum.num_bytes << " bytes, "
	   << m_scrub_cstat.sum.num_objects_manifest << "/"
	   << info.stats.stats.sum.num_objects_manifest << " manifest objects, "
	   << m_scrub_cstat.sum.num_bytes_hit_set_archive << "/"
	   << info.stats.stats.sum.num_bytes_hit_set_archive
	   << " hit_set_archive bytes." << dendl;

  // 对象、克隆、白化标记和字节数直接核对，其余分项只在各自有效时参与。
  if (m_scrub_cstat.sum.num_objects != info.stats.stats.sum.num_objects ||
      m_scrub_cstat.sum.num_object_clones !=
	info.stats.stats.sum.num_object_clones ||
      (m_scrub_cstat.sum.num_objects_dirty !=
	 info.stats.stats.sum.num_objects_dirty &&
       !info.stats.dirty_stats_invalid) ||
      (m_scrub_cstat.sum.num_objects_omap !=
	 info.stats.stats.sum.num_objects_omap &&
       !info.stats.omap_stats_invalid) ||
      (m_scrub_cstat.sum.num_objects_pinned !=
	 info.stats.stats.sum.num_objects_pinned &&
       !info.stats.pin_stats_invalid) ||
      (m_scrub_cstat.sum.num_objects_hit_set_archive !=
	 info.stats.stats.sum.num_objects_hit_set_archive &&
       !info.stats.hitset_stats_invalid) ||
      (m_scrub_cstat.sum.num_bytes_hit_set_archive !=
	 info.stats.stats.sum.num_bytes_hit_set_archive &&
       !info.stats.hitset_bytes_stats_invalid) ||
      (m_scrub_cstat.sum.num_objects_manifest !=
	 info.stats.stats.sum.num_objects_manifest &&
       !info.stats.manifest_stats_invalid) ||
      m_scrub_cstat.sum.num_whiteouts != info.stats.stats.sum.num_whiteouts ||
      m_scrub_cstat.sum.num_bytes != info.stats.stats.sum.num_bytes) {

    // 已有浅层或深层错误时，统计差异也可能来自对象损坏。
    if (m_shallow_errors || m_deep_errors) {
      // Object-level errors were already found: this stat mismatch may
      // reflect real data damage. Report it as an error.
      m_osds->clog->error()
	  << info.pgid << " " << m_mode_desc
			  << " : stat mismatch, got "
			  << m_scrub_cstat.sum.num_objects << "/"
			  << info.stats.stats.sum.num_objects << " objects, "
			  << m_scrub_cstat.sum.num_object_clones << "/"
			  << info.stats.stats.sum.num_object_clones
			  << " clones, " << m_scrub_cstat.sum.num_objects_dirty
			  << "/" << info.stats.stats.sum.num_objects_dirty
			  << " dirty, " << m_scrub_cstat.sum.num_objects_omap
			  << "/" << info.stats.stats.sum.num_objects_omap
			  << " omap, " << m_scrub_cstat.sum.num_objects_pinned
			  << "/" << info.stats.stats.sum.num_objects_pinned
			  << " pinned, "
			  << m_scrub_cstat.sum.num_objects_hit_set_archive
			  << "/"
			  << info.stats.stats.sum.num_objects_hit_set_archive
			  << " hit_set_archive, "
			  << m_scrub_cstat.sum.num_whiteouts << "/"
			  << info.stats.stats.sum.num_whiteouts
			  << " whiteouts, " << m_scrub_cstat.sum.num_bytes
			  << "/" << info.stats.stats.sum.num_bytes << " bytes, "
			  << m_scrub_cstat.sum.num_objects_manifest << "/"
			  << info.stats.stats.sum.num_objects_manifest
			  << " manifest objects, "
			  << m_scrub_cstat.sum.num_bytes_hit_set_archive << "/"
			  << info.stats.stats.sum.num_bytes_hit_set_archive
			  << " hit_set_archive bytes.";
    // 即使多个字段不同，这次对账也只追加一次浅层错误。
    ++m_shallow_errors;

    // 伴随对象错误时只有修复模式才采纳扫描值，并计作一次修复。
    if (m_is_repair) {
      ++m_fixed_count;
	// 修复记账仍须保留累计计数和未由扫描重算的错误字段。
	m_pl_pg->recovery_state.update_stats(
	    [this](auto& history, auto& stats) {
	      adopt_scrub_checked_stats(stats, m_scrub_cstat.sum);
	      return false;
	    });
	// 显式向本地 OSD 发布统计，再把更新后的 PG 信息共享给对端。
	m_pl_pg->publish_stats_to_osd();
	m_pl_pg->recovery_state.share_pg_info();
      }
    } else {
      // No object-level inconsistencies: this is a bookkeeping error in
      // the PG stats. Fix it silently.
      dout(1) << fmt::format(
		  "{} {} : fixing stat mismatch (no object errors),"
		  " got {}/{} objects, {}/{} clones, {}/{} bytes",
		  info.pgid, m_mode_desc,
		  m_scrub_cstat.sum.num_objects,
		  info.stats.stats.sum.num_objects,
		  m_scrub_cstat.sum.num_object_clones,
		  info.stats.stats.sum.num_object_clones,
		  m_scrub_cstat.sum.num_bytes,
		  info.stats.stats.sum.num_bytes)
	      << dendl;
      // 没有对象级错误时直接纠正记账偏差，无需开启修复模式也不增加错误数。
      m_pl_pg->recovery_state.update_stats(
	  [this](auto& history, auto& stats) {
	adopt_scrub_checked_stats(stats, m_scrub_cstat.sum);
	return false;
      });
      // 回调未请求自动发布，故在更新完成后主动发布并共享 PG 信息。
      m_pl_pg->publish_stats_to_osd();
      m_pl_pg->recovery_state.share_pg_info();
    }
  }
  // Clear object context cache to get repair information
  // 修复模式即便没有统计差异也清理缓存，后续访问需重新取得对象状态。
  if (m_is_repair)
    m_pl_pg->object_contexts.clear();
}

// 通用巡检逻辑与具体对象操作共用同一个主 PG。
PrimaryLogScrub::PrimaryLogScrub(PrimaryLogPG* pg) : PgScrubber{pg}, m_pl_pg{pg}
{}

// 会话清理时重置派生类负责的汇总值，下一轮从空集合开始。
void PrimaryLogScrub::_scrub_clear_state()
{
  m_scrub_cstat = object_stat_collection_t();
}

// PG 写路径传来对象统计变化，按当前扫描位置决定是否补入巡检结果。
void PrimaryLogScrub::stats_of_handled_objects(
  const object_stat_sum_t& delta_stats,
  const hobject_t& soid)
{
  // We scrub objects in hobject_t order, so objects before m_start have already
  // been scrubbed and their stats have already been added to the scrubber.
  // Objects after that point haven't been included in the scrubber's stats
  // accounting yet, so they will be included when the scrubber gets to that
  // object.
  // 仅活动巡检的主端维护这份对账数据，副本不重复累计。
  if (is_primary() && is_scrub_active()) {
    // 起点本身仍属待扫区间，只有严格排在起点之前的对象已经计入。
    if (soid < m_start) {

      dout(20) << fmt::format(
		    "{} {} < [{},{}) d.objs={} d.clns={} -> scrub_objs={}",
		    __func__, soid, m_start, m_end,
		    delta_stats.num_objects, delta_stats.num_object_clones,
		    m_scrub_cstat.sum.num_objects + delta_stats.num_objects)
	       << dendl;
      // 补入扫描后发生的增删和大小变化，抵消扫描与最终对账之间的时间差。
      m_scrub_cstat.add(delta_stats);

    // 尚未扫描的对象会按后续读到的状态计数，提前补记会算两遍。
    } else {

      dout(25)
	<< fmt::format("{} {} >= [{},{})", __func__, soid, m_start, m_end)
	<< dendl;
    }
  }
}
