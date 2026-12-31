// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MissingLoc.h"

#define dout_context cct
#undef dout_prefix
#define dout_prefix (gen_prefix(*_dout))
#define dout_subsys ceph_subsys_osd

using std::set;

// 判断当前 acting 成员能否提供所需版本，集合外的来源不参与本次读判定。
bool MissingLoc::readable_with_acting(
  const hobject_t &hoid,
  const set<pg_shard_t> &acting,
  eversion_t* v) const {
  // 命中待恢复项时先按需写回目标版本，未命中则本表没有阻止读取的理由。
  if (!needs_recovery(hoid, v))
    return true;
  // 待执行的删除不能用旧副本满足读取，即使仍知道旧数据的位置。
  if (is_deleted(hoid))
    return false;
  // 需要对象数据时必须有位置记录，缺少记录就不能放行。
  auto missing_loc_entry = missing_loc.find(hoid);
  if (missing_loc_entry == missing_loc.end())
    return false;
  const set<pg_shard_t> &locs = missing_loc_entry->second;
  ldout(cct, 10) << __func__ << ": locs:" << locs << dendl;
  // 只把已知位置与调用者所给 acting 集合的交集交给后端。
  set<pg_shard_t> have_acting;
  for (auto i = locs.begin(); i != locs.end(); ++i) {
    // 按完整分片身份匹配，不能把同一 OSD 上的其他分片算进来。
    if (acting.count(*i))
      have_acting.insert(*i);
  }
  // 复制池的读谓词要求本分片在场，仅有远端副本时可以恢复却不能在本地读。
  return (*is_readable)(have_acting);
}

// 激活时若恢复集合中恰有一个分片未被判为完整，其余完整分片可供所有非删除项使用。
void MissingLoc::add_batch_sources_info(
  const set<pg_shard_t> &sources,
  HBHandle *handle)
{
  ldout(cct, 10) << __func__ << ": adding sources in batch "
		     << sources.size() << dendl;
  // 按扫描的缺失项数累计心跳间隔，删除项也占用扫描时间。
  unsigned loop = 0;
  // 同一批来源只需在首次用于对象时登记一次。
  bool sources_updated = false;
  // 遍历合并后的恢复需求，调用方已筛好完整分片，这里不再逐对象核对版本。
  for (auto i = needs_recovery_map.begin();
      i != needs_recovery_map.end();
      ++i) {
    // 有线程池句柄时，每扫描到配置的条目数就刷新一次超时期限。
    if (handle && ++loop >= cct->_conf->osd_loop_before_reset_tphandle) {
      handle->reset_tp_timeout();
      loop = 0;
    }
    // 删除只需传播删除操作，不为它登记数据来源。
    if (i->second.is_delete())
      continue;

    auto p = missing_loc.find(i->first);
    // 首次记录位置时还没有旧统计需要撤销。
    if (p == missing_loc.end()) {
      p = missing_loc.emplace(i->first, set<pg_shard_t>()).first;
    } else {
      // 先按原集合扣账，否则新增来源后就找不到原来的计数分组。
      _dec_count(p->second);
    }
    // 集合合并会去重，重复登记同一分片不会增加位置数。
    missing_loc[i->first].insert(sources.begin(), sources.end());
    // 按合并后的分片分布重新计入这个对象。
    _inc_count(p->second);

    // 若全是删除项，本次调用就不会向下线检查名单添加来源。
    if (!sources_updated) {
      missing_loc_sources.insert(sources.begin(), sources.end());
      sources_updated = true;
    }
  }
}

// 根据一个分片报告的进度和缺失表，逐对象筛选它能提供的数据。
bool MissingLoc::add_source_info(
  pg_shard_t fromosd,
  const pg_info_t &oinfo,
  const pg_missing_t &omissing,
  HBHandle *handle)
{
  // 只要有一项通过筛选就返回真，即使该位置以前已经登记过。
  bool found_missing = false;
  unsigned loop = 0;
  // 同一分片可能满足多个对象，下线检查只需登记一次。
  bool sources_updated = false;
  // found items?

  auto start = ceph::coarse_mono_clock::now();
  bool suppress_logging = false;
  // 扫描全部待恢复项，已有其他来源的对象也可以补充候选位置。
  for (auto p = needs_recovery_map.begin();
       p != needs_recovery_map.end();
       ++p) {
    const hobject_t &soid(p->first);
    // 每个对象有自己的目标版本，不能用一个统一的日志进度门槛。
    eversion_t need = p->second.need;
    // 按条目数定期检查耗时，只有调用者提供句柄时才刷新线程池超时。
    if (++loop >= cct->_conf->osd_loop_before_reset_tphandle) {
      if (handle) {
	handle->reset_tp_timeout();
      }
      auto now = ceph::coarse_mono_clock::now();
      if (std::chrono::duration<double>(now - start).count() > 0.5) {
	// Suppress logging if this function has be running more than
	// 0.5 seconds
	suppress_logging = true;
      }
      loop = 0;
    }
    // 删除项无需取回数据，跳过它并继续检查其余对象。
    if (p->second.is_delete()) {
      if (!suppress_logging) {
        ldout(cct, 10) << __func__ << " " << soid
                       << " delete, ignoring source" << dendl;
      }
      continue;
    }
    // 对端日志尚未推进到目标版本，即使缺失表为空也不能据此认定它有数据。
    if (oinfo.last_update < need) {
      if (!suppress_logging) {
        ldout(cct, 10) << "search_for_missing " << soid << " " << need
                       << " also missing on osd." << fromosd
                       << " (last_update " << oinfo.last_update
                       << " < needed " << need << ")" << dendl;
      }
      continue;
    }
    // 这里严格要求对象排在回填界标之前，等于界标也会跳过，与 rebuild 的条件有别。
    if (p->first >= oinfo.last_backfill) {
      // FIXME: this is _probably_ true, although it could conceivably
      // be in the undefined region!  Hmm!
      if (!suppress_logging) {
        ldout(cct, 10) << "search_for_missing " << soid << " " << need
                       << " also missing on osd." << fromosd
                       << " (past last_backfill " << oinfo.last_backfill
                       << ")" << dendl;
      }
      continue;
    }
    // 日志进度和回填范围都满足时，仍要排除对端明确报告缺失的对象。
    if (omissing.is_missing(soid)) {
      if (!suppress_logging) {
        ldout(cct, 10) << "search_for_missing " << soid << " " << need
                       << " also missing on osd." << fromosd << dendl;
      }
      continue;
    }

    if (!suppress_logging) {
      ldout(cct, 10) << "search_for_missing " << soid << " " << need
                     << " is on osd." << fromosd << dendl;
    }

    {
      auto p = missing_loc.find(soid);
      // 首次找到来源时才为该对象创建位置集合。
      if (p == missing_loc.end()) {
	p = missing_loc.emplace(soid, set<pg_shard_t>()).first;
      } else {
	// 已有位置必须先撤销旧分布的统计，再更改集合。
	_dec_count(p->second);
      }
      // 以分片为单位去重，按插入后的实际集合恢复统计。
      p->second.insert(fromosd);
      _inc_count(p->second);
    }

    // 只有确实通过筛选的来源才加入按地图检查的分片集合。
    if (!sources_updated) {
      missing_loc_sources.insert(fromosd);
      sources_updated = true;
    }
    // 命中后继续扫描，给同一来源能提供的其他对象也补上位置。
    found_missing = true;
  }

  ldout(cct, 20) << "needs_recovery_map missing " << needs_recovery_map
                 << dendl;
  // search_for_missing 另行比较未找到的对象数，单次命中不保证已凑齐恢复所需的分片。
  return found_missing;
}

// 按传入地图剔除已下线的登记来源，仍需恢复的目标版本留待后续寻找。
void MissingLoc::check_recovery_sources(const OSDMapRef& osdmap)
{
  // 先汇总失效分片，再统一扫描对象，避免每个下线来源都触发一次全表遍历。
  set<pg_shard_t> now_down;
  for (auto p = missing_loc_sources.begin();
       p != missing_loc_sources.end();
       ) {
    // 这里检查的是 OSD 是否在线，即便不在 PG 的 up 集合里也可能保留。
    if (osdmap->is_up(p->osd)) {
      ++p;
      continue;
    }
    ldout(cct, 10) << __func__ << " source osd." << *p << " now down" << dendl;
    // 保存完整分片身份用于逐对象过滤，并从下次检查的来源集合中移除。
    now_down.insert(*p);
    missing_loc_sources.erase(p++);
  }

  // 没有登记来源下线时无需扫描对象位置表。
  if (now_down.empty()) {
    ldout(cct, 10) << __func__ << " no source osds (" << missing_loc_sources << ") went down" << dendl;
  } else {
    ldout(cct, 10) << __func__ << " sources osds " << now_down << " now down, remaining sources are "
		       << missing_loc_sources << dendl;

    // filter missing_loc
    auto p = missing_loc.begin();
    // 逐对象删去本轮失效的所有来源，未命中的位置保持原样。
    while (p != missing_loc.end()) {
      auto q = p->second.begin();
      bool changed = false;
      while (q != p->second.end()) {
	if (now_down.count(*q)) {
	  // 同一对象可同时失去多个来源，只在第一次删除前撤销原分布。
	  if (!changed) {
	    changed = true;
	    _dec_count(p->second);
	  }
	  // 先让迭代器指向下一位置，再擦除当前元素。
	  p->second.erase(q++);
	} else {
	  ++q;
	}
      }
      // 空集合不再保留位置条目，缺失需求仍可供后续来源匹配。
      if (p->second.empty()) {
	missing_loc.erase(p++);
      } else {
	// 所有下线位置都删完后，仅为发生变化且非空的集合重新计数。
	if (changed) {
	  _inc_count(p->second);
	}
	++p;
      }
    }
  }
}

// 清理 stray 时按指定分片撤销来源，即使所在 OSD 仍在线也要移除。
void MissingLoc::remove_stray_recovery_sources(pg_shard_t stray)
{
  ldout(cct, 10) << __func__ << " remove osd " << stray << " from missing_loc" << dendl;
  // filter missing_loc
  auto p = missing_loc.begin();
  // 逐对象检查位置，不能仅从来源汇总集合删除，否则读和恢复判断仍会使用它。
  while (p != missing_loc.end()) {
    auto q = p->second.begin();
    bool changed = false;
    while (q != p->second.end()) {
      // 匹配 OSD 和分片号，只删除被清理的那个位置。
      if (*q == stray) {
        if (!changed) {
          changed = true;
          // 在擦除前用完整的旧集合定位该对象原先所在的统计分组。
          _dec_count(p->second);
        }
        p->second.erase(q++);
      } else {
        ++q;
      }
    }
    // 没有剩余位置时只移除位置记录，保留对象的恢复需求。
    if (p->second.empty()) {
      missing_loc.erase(p++);
    } else {
      // 仍有其他来源时，按移除后的分布重新登记受影响的对象。
      if (changed) {
        _inc_count(p->second);
      }
      ++p;
    }
  }
  // filter missing_loc_sources
  // 同步清理下线检查使用的来源集合，其余分片继续接受地图检查。
  for (auto p = missing_loc_sources.begin(); p != missing_loc_sources.end();) {
    if (*p != stray) {
      ++p;
      continue;
    }
    ldout(cct, 10) << __func__ << " remove osd" << stray << " from missing_loc_sources" << dendl;
    missing_loc_sources.erase(p++);
  }
}
