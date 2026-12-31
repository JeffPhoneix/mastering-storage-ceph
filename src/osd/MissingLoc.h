// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <set>

#include "OSDMap.h"
#include "common/HBHandle.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "osd_types.h"

// 由 PeeringState 汇总各分片的恢复需求和已知位置，供读路径、恢复调度和降级统计查询。
class MissingLoc {
 public:

  // 借用所属 PG 的映射信息，让位置统计随当前布局解释分片身份。
  class MappingInfo {
  public:
    // 返回映射选出的目标分片集合，可能与实际服务请求的 acting 集合不同。
    virtual const std::set<pg_shard_t> &get_upset() const = 0;
    // 纠删码池需要按分片号分别统计可用位置。
    virtual bool is_ec_pg() const = 0;
    // 返回池配置的目标规模，纠删码池用它枚举全部分片号。
    virtual int get_pg_size() const = 0;
    // 允许映射提供者通过接口析构，MissingLoc 自身只借用提供者。
    virtual ~MappingInfo() {}
  };

  // a loc_count indicates how many locations we know in each of
  // these distinct sets
  // 记录一个对象在同一分片号下的两类位置数，二者都从零开始。
  struct loc_count_t {
    // 属于当前 up 集合的位置数，用来计算目标位置还缺多少份。
    int up = 0;        //< up
    // 位于 up 集合外的位置数，可用于区分错放和实际缺失。
    int other = 0;    //< other

    // 先按目标内数量再按目标外数量排序，使分布相同的对象共用统计项。
    friend bool operator<(const loc_count_t& l,
			  const loc_count_t& r) {
      return (l.up < r.up ||
	      (l.up == r.up &&
	       (l.other < r.other)));
    }
    friend std::ostream& operator<<(std::ostream& out, const loc_count_t& l) {
      ceph_assert(l.up >= 0);
      ceph_assert(l.other >= 0);
      return out << "(" << l.up << "+" << l.other << ")";
    }
  };


  // 外层按分片号索引，内层把位置数量组合映射到具有该分布的对象数。
  using missing_by_count_t = std::map<shard_id_t, std::map<loc_count_t,int>>;
 private:
  // 把同一分片号的已知位置换算成统计键，空集合对应两项均为零。
  loc_count_t _get_count(const std::set<pg_shard_t> &shards) {
    loc_count_t r;
    // 每个位置只计一次，按 PG 映射归类而非按 OSD 的在线状态归类。
    for (auto s : shards) {
      // 目标集合按完整分片身份匹配，落在其他位置的副本单独累计。
      if (mapping_info->get_upset().count(s)) {
	r.up++;
      } else {
	r.other++;
      }
    }
    return r;
  }

  // 按对象保存合并后的缺失项，目标版本和删除标志在尚无来源时也要保留。
  std::map<hobject_t, pg_missing_item> needs_recovery_map;
  // 按对象记录已知位置，条目可能为空，能否恢复还由后端判定。
  std::map<hobject_t, std::set<pg_shard_t> > missing_loc;
  // 汇总逐源和批量扫描登记的分片，供地图变化时筛查，单独增删位置不会同步更新它。
  std::set<pg_shard_t> missing_loc_sources;

  // for every entry in missing_loc, we count how many of each type of shard we have,
  // and maintain totals here.  The sum of the values for this std::map will always equal
  // missing_loc.size().
  // 恢复期间按分布汇总降级和错放数量，纠删码对象在每个分片号下各贡献一次。
  missing_by_count_t missing_by_count;

  // 把一个对象的位置拆成逐分片的集合，供增加和撤销统计使用同一套分组规则。
  void pgs_by_shard_id(
    const std::set<pg_shard_t>& s,
    std::map<shard_id_t, std::set<pg_shard_t> >& pgsbs) {
    // 纠删码的不同分片不能互相当作同一份数据的副本。
    if (mapping_info->is_ec_pg()) {
      int num_shards = mapping_info->get_pg_size();
      // For completely missing shards initialize with empty std::set<pg_shard_t>
      // 先为每个目标分片建立空组，让没有任何来源的分片也计入零位置分布。
      for (int i = 0 ; i < num_shards ; ++i) {
	shard_id_t shard(i);
	pgsbs[shard];
      }
      // 相同编号的分片即使位于不同 OSD，也归到同一组。
      for (auto pgs: s)
	pgsbs[pgs.shard].insert(pgs);
    } else {
      // 复制池的副本相互等价，统一使用无分片编号的分组。
      pgsbs[shard_id_t::NO_SHARD] = s;
    }
  }

  // 将一个对象按当前的位置分布计入各分片的对象数。
  void _inc_count(const std::set<pg_shard_t>& s) {
    std::map< shard_id_t, std::set<pg_shard_t> > pgsbs;
    // 分组时也纳入完全缺失的纠删码分片。
    pgs_by_shard_id(s, pgsbs);
    // 每组增加一个对象，组内位置数只决定分组键。
    for (auto shard: pgsbs)
      ++missing_by_count[shard.first][_get_count(shard.second)];
  }
  // 位置变更前用旧集合撤销统计，期间必须沿用计入时的映射口径。
  void _dec_count(const std::set<pg_shard_t>& s) {
    std::map< shard_id_t, std::set<pg_shard_t> > pgsbs;
    // 重现增加统计时的所有分片组，包括零位置组。
    pgs_by_shard_id(s, pgsbs);
    for (auto shard: pgsbs) {
      // 用旧位置分布定位计数，找不到说明增减没有配对。
      auto p = missing_by_count[shard.first].find(_get_count(shard.second));
      ceph_assert(p != missing_by_count[shard.first].end());
      // 最后一个对象离开该分布后删除内层条目。
      if (--p->second == 0) {
	missing_by_count[shard.first].erase(p);
      }
    }
  }

  // 保存所属 PG 及分片标识，便于定位合并时目标版本冲突的 PG。
  spg_t pgid;
  // 借用 PeeringState 提供的当前布局，分组和计数时直接查询。
  MappingInfo *mapping_info;
  // 借用调用方的日志前缀提供者，沿用所属 PG 的上下文。
  DoutPrefixProvider *dpp;
  // 借用 Ceph 上下文，扫描时从配置读取刷新线程池超时的条目间隔。
  CephContext *cct;
  // 查询不到对象位置时返回这个成员的引用，避免为了查询创建条目。
  std::set<pg_shard_t> empty_set;
 public:
  // 持有后端提供的读谓词，检查 acting 内的已知位置是否足以读。
  boost::scoped_ptr<IsPGReadablePredicate> is_readable;
  // 持有后端提供的恢复谓词，检查已知位置能否提供重建所需的数据。
  boost::scoped_ptr<IsPGRecoverablePredicate> is_recoverable;
  // 构造时保存 PG 身份和借用的上下文，后端判定规则由调用方另行安装。
  explicit MissingLoc(
    spg_t pgid,
    MappingInfo *mapping_info,
    DoutPrefixProvider *dpp,
    CephContext *cct)
    : pgid(pgid), mapping_info(mapping_info), dpp(dpp), cct(cct) { }
  // 接管两个谓词的所有权，调用依赖它们的查询前须完成安装。
  void set_backend_predicates(
    IsPGReadablePredicate *_is_readable,
    IsPGRecoverablePredicate *_is_recoverable) {
    // 替换读规则时释放先前持有的读谓词。
    is_readable.reset(_is_readable);
    // 恢复规则独立替换，允许可恢复和可读采用不同条件。
    is_recoverable.reset(_is_recoverable);
  }
  // 供 PeeringState 复用后端的恢复规则，返回的引用只在该谓词存续期间有效。
  const IsPGRecoverablePredicate &get_recoverable_predicate() const {
    return *is_recoverable;
  }
  std::ostream& gen_prefix(std::ostream& out) const {
    return dpp->gen_prefix(out);
  }
  // 查询任一参与分片是否仍需恢复该对象，可选取回所需版本。
  bool needs_recovery(
    const hobject_t &hoid,
    eversion_t *v = 0) const {
    std::map<hobject_t, pg_missing_item>::const_iterator i =
      needs_recovery_map.find(hoid);
    // 未登记时不改写输出，调用者不能把未命中解释为对象一定存在。
    if (i == needs_recovery_map.end())
      return false;
    // 只有请求版本的调用者才接收目标版本，删除项也有目标版本。
    if (v)
      *v = i->second.need;
    return true;
  }
  // 只判断待恢复操作是否为删除，无法据此查出已完成的历史删除。
  bool is_deleted(const hobject_t &hoid) const {
    auto i = needs_recovery_map.find(hoid);
    // 没有恢复需求时也就没有待传播的删除。
    if (i == needs_recovery_map.end())
      return false;
    return i->second.is_delete();
  }
  // 判断需要取回的数据是否仍缺足够来源，供调度器决定是否暂缓恢复。
  bool is_unfound(const hobject_t &hoid) const {
    auto it = needs_recovery_map.find(hoid);
    // 未列入恢复需求的对象不参与未找到对象的判定。
    if (it == needs_recovery_map.end()) {
      return false;
    }
    // 删除靠执行删除操作收敛，无需找到存有旧数据的分片。
    if (it->second.is_delete()) {
      return false;
    }
    auto mit = missing_loc.find(hoid);
    // 没有位置条目时直接判为未找到，有条目时还需满足后端的恢复条件。
    return mit == missing_loc.end() || !(*is_recoverable)(mit->second);
  }
  // 按调用方提供的 acting 范围判断可读性，命中恢复需求时可同时取回版本。
  bool readable_with_acting(
    const hobject_t &hoid,
    const std::set<pg_shard_t> &acting,
    eversion_t* v = 0) const;
  // 统计当前无法恢复的数据对象数，按对象计数而非按缺失分片计数。
  uint64_t num_unfound() const {
    uint64_t ret = 0;
    // 从需求表开始扫描，才能覆盖从未找到任何位置的对象。
    for (std::map<hobject_t, pg_missing_item>::const_iterator i =
	   needs_recovery_map.begin();
	 i != needs_recovery_map.end();
	 ++i) {
      // 待删除项即使没有来源也不计入未找到总数。
      if (i->second.is_delete())
	continue;
      auto mi = missing_loc.find(i->first);
      // 没有记录或现有分片不足时，该对象只累计一次。
      if (mi == missing_loc.end() || !(*is_recoverable)(mi->second))
	++ret;
    }
    return ret;
  }

  // 只需判断是否还要寻找来源时，遇到首个未找到的数据对象即可结束。
  bool have_unfound() const {
    for (std::map<hobject_t, pg_missing_item>::const_iterator i =
	   needs_recovery_map.begin();
	 i != needs_recovery_map.end();
	 ++i) {
      // 与精确计数采用相同的删除排除规则。
      if (i->second.is_delete())
	continue;
      auto mi = missing_loc.find(i->first);
      // 即使位置集合非空，纠删码分片也可能不足以重建。
      if (mi == missing_loc.end() || !(*is_recoverable)(mi->second))
	return true;
    }
    // 所有数据项都可恢复时返回假，此时仍可能有待执行的恢复。
    return false;
  }
  // 清空主分片状态时丢弃本轮推导结果，下次激活再按新的缺失集合建立位置。
  void clear() {
    // 移除旧的目标版本及其对应位置，避免跨轮次复用。
    needs_recovery_map.clear();
    missing_loc.clear();
    // 同时清除下线检查名单和依赖旧映射的分布统计。
    missing_loc_sources.clear();
    missing_by_count.clear();
  }

  // 本地或对端补齐对象后登记位置，其他分片的恢复需求仍可能存在。
  void add_location(const hobject_t &hoid, pg_shard_t location) {
    auto p = missing_loc.find(hoid);
    // 首次登记时先创建空集合，不扣减尚未建立的统计。
    if (p == missing_loc.end()) {
      p = missing_loc.emplace(hoid, std::set<pg_shard_t>()).first;
    } else {
      // 已有记录先按原集合扣账，重复添加同一位置也能保持计数不变。
      _dec_count(p->second);
    }
    // 按完整分片身份去重后，将对象计入新的分布。
    p->second.insert(location);
    _inc_count(p->second);
  }
  // 撤销单个位置，保留恢复需求及其他可用来源。
  void remove_location(const hobject_t &hoid, pg_shard_t location) {
    auto p = missing_loc.find(hoid);
    // 没有位置记录时无需更新统计。
    if (p != missing_loc.end()) {
      // 先扣除旧分布再擦除位置，未命中的非空集合会按原样计回。
      _dec_count(p->second);
      p->second.erase(location);
      // 移除最后一个位置时一并删除对象的位置条目。
      if (p->second.empty()) {
	missing_loc.erase(p);
      } else {
	// 剩余位置仍能参与恢复判断，按新分布计回。
	_inc_count(p->second);
      }
    }
  }

  // 目标版本变化时可单独丢弃全部旧位置，保留新登记的缺失项。
  void clear_location(const hobject_t &hoid) {
    auto p = missing_loc.find(hoid);
    if (p != missing_loc.end()) {
      // 删除集合前先撤销它在各分片号下的统计。
      _dec_count(p->second);
      missing_loc.erase(p);
    }
  }

  // 激活时合并各参与分片的缺失表，同一对象应已对齐到相同的目标版本。
  void add_active_missing(const pg_missing_t &missing) {
    // 逐项并入本分片或一个对端的需求，尚不推断哪些分片拥有对象。
    for (std::map<hobject_t, pg_missing_item>::const_iterator i =
	   missing.get_items().begin();
	 i != missing.get_items().end();
	 ++i) {
      std::map<hobject_t, pg_missing_item>::const_iterator j =
	needs_recovery_map.find(i->first);
      // 首次出现时保留整条缺失记录，后续同版本报告不覆盖其中的旧版本信息。
      if (j == needs_recovery_map.end()) {
	needs_recovery_map.insert(*i);
      } else {
	// 目标版本冲突违反日志对齐的前提，记录双方信息后触发断言。
	if (i->second.need != j->second.need) {
	  lgeneric_dout(cct, 0) << this << " " << pgid << " unexpected need for "
				<< i->first << " have " << j->second
				<< " tried to add " << i->second << dendl;
	  ceph_assert(0 == "unexpected need for missing item");
	}
      }
    }
  }

  // 按新事件覆盖目标版本、已有版本和删除标志，旧位置由调用方另行清理。
  void add_missing(const hobject_t &hoid, eversion_t need, eversion_t have, bool is_delete=false) {
    needs_recovery_map[hoid] = pg_missing_item(need, have, is_delete);
  }
  // 只修订已有缺失项的目标版本，保留 have 版本、删除标志和位置。
  void revise_need(const hobject_t &hoid, eversion_t need) {
    auto it = needs_recovery_map.find(hoid);
    // 调用方必须先登记缺失项，不能仅凭新目标版本构造完整记录。
    ceph_assert(it != needs_recovery_map.end());
    it->second.need = need;
  }

  // 按单个来源的进度和缺失表筛选对象，返回真表示至少一项通过，不要求位置首次出现。
  /// Adds info about a possible recovery source
  bool add_source_info(
    pg_shard_t source,           ///< [in] source
    const pg_info_t &oinfo,      ///< [in] info
    const pg_missing_t &omissing, ///< [in] (optional) missing
    HBHandle *handle             ///< [in] ThreadPool handle
    ); ///< @return whether a new object location was discovered

  // 调用方已确认这些来源适用于全部非删除项，批量路径不再核验各自进度。
  /// Adds recovery sources in batch
  void add_batch_sources_info(
    const std::set<pg_shard_t> &sources,  ///< [in] a std::set of resources which can be used for all objects
    HBHandle *handle  ///< [in] ThreadPool handle
    );

  // 用传入地图剔除登记来源中已下线的分片，不负责取消后端在途请求。
  /// Uses osdmap to update structures for now down sources
  void check_recovery_sources(const OSDMapRef& osdmap);

  // 清理游离分片时同步撤销其对象位置和来源登记。
  /// Remove stray from recovery sources
  void remove_stray_recovery_sources(pg_shard_t stray);

  // 全局恢复完成或准备重建单个对象的记录时，移除其需求和位置。
  /// Call when hoid is no longer missing in acting std::set
  void recovered(const hobject_t &hoid) {
    // 无论是否找到过来源都要删除需求，删除操作也走此路径。
    needs_recovery_map.erase(hoid);
    auto p = missing_loc.find(hoid);
    // 仅在存在位置条目时扣除分布并擦除集合，其他对象仍可使用这些来源。
    if (p != missing_loc.end()) {
      _dec_count(p->second);
      missing_loc.erase(p);
    }
  }

  // 根据当前缺失表重建单个对象，先确定谁需要恢复，再独立寻找谁能提供数据。
  /// Call to update structures for hoid after a change
  void rebuild(
    const hobject_t &hoid,
    pg_shard_t self,
    const std::set<pg_shard_t> &to_recover,
    const pg_info_t &info,
    const pg_missing_t &missing,
    const std::map<pg_shard_t, pg_missing_t> &pmissing,
    const std::map<pg_shard_t, pg_info_t> &pinfo) {
    // 先撤销旧需求、位置及统计，避免沿用上一版本的候选来源。
    recovered(hoid);
    std::optional<pg_missing_item> item;
    // 优先采用本地缺失项，只有本地不缺时才向恢复目标查找需求。
    auto miter = missing.get_items().find(hoid);
    if (miter != missing.get_items().end()) {
      item = miter->second;
    } else {
      // 只在需要恢复的分片范围内找需求，本地已查过可跳过。
      for (auto &&i: to_recover) {
	if (i == self)
	  continue;
	auto pmiter = pmissing.find(i);
	// 每个非本地恢复目标都应有对应的缺失表，即使表为空。
	ceph_assert(pmiter != pmissing.end());
	miter = pmiter->second.get_items().find(hoid);
	// 找到第一条就能确定目标版本，不需要合并各分片不同的旧版本。
	if (miter != pmiter->second.get_items().end()) {
	  item = miter->second;
	  break;
	}
      }
    }
    // 本地和目标都不缺时，开头的清理已完成全部工作。
    if (!item)
      return; // recovered!

    // 先恢复需求记录，即便后面没有任何可用来源也要保留它。
    needs_recovery_map[hoid] = *item;
    // 删除项只保留操作需求，不为旧数据重建位置。
    if (item->is_delete())
      return;
    // 非删除项先建立空的位置集合，随后按本地和对端信息填充。
    auto mliter =
      missing_loc.emplace(hoid, std::set<pg_shard_t>()).first;
    // 本地作为候选的前提是回填已结束且日志已覆盖所需版本。
    ceph_assert(info.last_backfill.is_max());
    ceph_assert(info.last_update >= item->need);
    // 满足进度前提后，本地缺失表没有该对象才可登记自身。
    if (!missing.is_missing(hoid))
      mliter->second.insert(self);
    // 寻找来源时遍历所有已知对端，范围可以超出前面查需求的恢复目标。
    for (auto &&i: pmissing) {
      if (i.first == self)
	continue;
      // 每份对端缺失表都要配合同一分片的日志进度和回填界标使用。
      auto pinfoiter = pinfo.find(i.first);
      ceph_assert(pinfoiter != pinfo.end());
      // 日志须覆盖目标版本，对象可等于回填界标，且对端未报告缺失才可入选。
      if (item->need <= pinfoiter->second.last_update &&
	  hoid <= pinfoiter->second.last_backfill &&
	  !i.second.is_missing(hoid))
	mliter->second.insert(i.first);
    }
    // 即便没有候选位置，重建出的空集合也会计入零位置分布。
    _inc_count(mliter->second);
  }

  // 返回借用的位置集合，查无记录与已有空记录在此接口上表现相同。
  const std::set<pg_shard_t> &get_locations(const hobject_t &hoid) const {
    auto it = missing_loc.find(hoid);
    return it == missing_loc.end() ? empty_set : it->second;
  }
  // 提供按对象查看位置的只读视图，不能据此枚举全部恢复需求。
  const std::map<hobject_t, std::set<pg_shard_t>> &get_missing_locs() const {
    return missing_loc;
  }
  // 返回包含删除项及尚无来源对象的待恢复表，供恢复调度遍历。
  const std::map<hobject_t, pg_missing_item> &get_needs_recovery() const {
    return needs_recovery_map;
  }

  // 提供按分片号和位置分布汇总的对象数，供 PeeringState 计算降级与错放。
  const missing_by_count_t &get_missing_by_count() const {
    return missing_by_count;
  }
};
