// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */
 
/*
 * Placement Group Map. Placement Groups are logical sets of objects
 * that are replicated by the same set of devices. pgid=(r,hash(o)&m)
 * where & is a bit-wise AND and m=2^k-1
 */

#ifndef CEPH_PGMAP_H
#define CEPH_PGMAP_H

#include "include/buffer.h"
#include "include/ceph_fs.h" // for ceph_statfs
#include "common/cmdparse.h" // for cmdmap_t
#include "common/Formatter.h"
#include "osd/osd_types.h"
#include "include/mempool.h"
#include "mon/mon_types.h"

#include <cstdint>
#include <iosfwd>
#include <map>
#include <optional>
#include <set>
#include <sstream>
#include <string>

struct health_check_map_t;
namespace ceph { class Formatter; }
class TextTable;

// mgr 从完整 PGMap 提取这些汇总，监视器无需持有逐个 PG 的报告就能回答统计查询。
class PGMapDigest {
public:
  MEMPOOL_CLASS_HELPERS();

  // 空摘要尚无报告，计数从零开始。
  PGMapDigest() noexcept;
  // 允许通过摘要基类销毁持有明细的 PGMap。
  virtual ~PGMapDigest() noexcept;

  // 以非负 OSD 编号直接索引最近纳入汇总的统计序号，撤销统计时归零。
  mempool::pgmap::vector<uint64_t> osd_last_seq;

  // 按 CRUSH 规则缓存原始可用字节，负值表示估算未得到有效容量。
  mutable std::map<int, int64_t> avail_space_by_rule;

  // aggregate state, populated by PGMap child
  // 分别计入 PG 明细和 OSD 明细的条数，包含状态未知的 PG 和统计清零的 OSD。
  int64_t num_pg = 0, num_osd = 0;
  // 只要含有 ACTIVE 位就计入，允许同时带有其他状态位。
  int64_t num_pg_active = 0;
  // 状态字整体为零的 PG 单独计数，便于区分未知和已知不活跃。
  int64_t num_pg_unknown = 0;
  // 以池号汇合 PG 对象统计和各 OSD 为该池上报的空间统计。
  mempool::pgmap::unordered_map<int32_t,pool_stat_t> pg_pool_sum;
  // 记录各池已有多少条 PG 明细，供映射变化时与当前 pg_num 对齐。
  mempool::pgmap::map<int64_t,int64_t> num_pg_by_pool;
  // 跨池累计 PG 统计，作为全局对象计数和下一轮差值的基线。
  pool_stat_t pg_sum;
  // 汇合 OSD 容量及能力计数，供全局 statfs 和逐池统计能力判断使用。
  osd_stat_t osd_sum;
  // 按当前 CRUSH 设备类名称归并有分类的 OSD，生成摘要时重算。
  mempool::pgmap::map<std::string,osd_stat_t> osd_sum_by_class;
  // 键为整组状态位，单个状态位的总数可能分散在多个组合中。
  mempool::pgmap::unordered_map<uint64_t,int32_t> num_pg_by_state;
  // 扫描到的池即使没有不可用 PG 也保留空列表，监视器据此区分池缺失。
  mempool::pgmap::map<uint64_t,std::vector<pg_t>> pool_pg_unavailable_map;
  // 同一 OSD 在当前服务集合与目标集合中的职责需要分别计数。
  struct pg_count {
    // 统计 acting 集合包含该 OSD 的 PG 个数。
    int32_t acting = 0;
    // 只计入已选入 up 集合但尚未进入 acting 集合的 PG。
    int32_t up_not_acting = 0;
    // 按 up_primary 计数，迁移期间它可以不同于 acting_primary。
    int32_t primary = 0;
    // 三个计数按固定顺序嵌入摘要中的逐 OSD 记录。
    void encode(ceph::buffer::list& bl) const {
      using ceph::encode;
      encode(acting, bl);
      encode(up_not_acting, bl);
      encode(primary, bl);
    }
    // 与写入顺序逐项对应，读取后迭代器指向下一项。
    void decode(ceph::buffer::list::const_iterator& p) {
      using ceph::decode;
      decode(acting, p);
      decode(up_not_acting, p);
      decode(primary, p);
    }
    void dump(ceph::Formatter *f) const {
      f->dump_int("acting", acting);
      f->dump_int("up_not_acting", up_not_acting);
      f->dump_int("primary", primary);
    }
    static std::list<pg_count> generate_test_instances() {
      std::list<pg_count> o;
      o.emplace_back();
      o.emplace_back();
      o.back().acting = 1;
      o.back().up_not_acting = 2;
      o.back().primary = 3;
      return o;
    }
  };
  // 以 OSD 编号查各角色的计数，角色减到零后仍可能保留表项。
  mempool::pgmap::unordered_map<int32_t,pg_count> num_pg_by_osd;

  // 按池求已有 PG 报告的快照清除交集，任一 PG 状态未知就省略该池。
  mempool::pgmap::map<int64_t,interval_set<snapid_t>> purged_snaps;

  // 所有计入汇总的 OSD 都提供逐池统计时才采用该口径，空集合也满足等式。
  bool use_per_pool_stats() const {
    return osd_sum.num_osds == osd_sum.num_per_pool_osds;
  }
  // 单独检查逐池 OMAP 覆盖率，普通逐池统计齐全不足以推出这一点。
  bool use_per_pool_omap_stats() const {
    return osd_sum.num_osds == osd_sum.num_per_pool_omap_osds;
  }

  // recent deltas, and summation
  /**
   * keep track of last deltas for each pool, calculated using
   * @p pg_pool_sum as baseline.
   */
  // 每个池按采样顺序保留统计差和对应时长，淘汰旧样本时同时扣除两者。
  mempool::pgmap::unordered_map<int64_t, mempool::pgmap::list<std::pair<pool_stat_t, utime_t> > > per_pool_sum_deltas;
  /**
   * keep track of per-pool timestamp deltas, according to last update on
   * each pool.
   */
  // 每个池当前窗口的累计时长，用作速率分母。
  mempool::pgmap::unordered_map<int64_t, utime_t> per_pool_sum_deltas_stamps;
  /**
   * keep track of sum deltas, per-pool, taking into account any previous
   * deltas existing in @p per_pool_sum_deltas.  The utime_t as second member
   * of the pair is the timestamp referring to the last update (i.e., the first
   * member of the pair) for a given pool.
   */
  // 每个池保存窗口累计统计差和最近一次采样的绝对时间。
  mempool::pgmap::unordered_map<int64_t, std::pair<pool_stat_t,utime_t> > per_pool_sum_delta;

  // 全集群窗口内的统计差总和，供计算整体速率。
  pool_stat_t pg_sum_delta;
  // 与全局差值覆盖同一批样本的累计时长。
  utime_t stamp_delta;

  // 向四个输出指针分别写入错位、降级、已知不活跃和未知的比例。
  void get_recovery_stats(
    double *misplaced_ratio,
    double *degraded_ratio,
    double *inactive_ratio,
    double *unknown_pgs_ratio) const;

  void print_summary(ceph::Formatter *f, std::ostream *out) const;
  void print_oneline_summary(ceph::Formatter *f, std::ostream *out) const;

  void recovery_summary(ceph::Formatter *f, std::list<std::string> *psl,
                        const pool_stat_t& pool_sum) const;
  void overall_recovery_summary(ceph::Formatter *f, std::list<std::string> *psl) const;
  void pool_recovery_summary(ceph::Formatter *f, std::list<std::string> *psl,
                             uint64_t poolid) const;
  void recovery_rate_summary(ceph::Formatter *f, std::ostream *out,
                             const pool_stat_t& delta_sum,
                             utime_t delta_stamp) const;
  void overall_recovery_rate_summary(ceph::Formatter *f, std::ostream *out) const;
  void pool_recovery_rate_summary(ceph::Formatter *f, std::ostream *out,
                                  uint64_t poolid) const;

  void migration_rate_summary(ceph::Formatter *f, std::ostream *out,
                              const pool_stat_t& delta_sum,
                              utime_t delta_stamp) const;
  void overall_migration_rate_summary(ceph::Formatter *f, std::ostream *out) const;
  void pool_migration_rate_summary(ceph::Formatter *f, std::ostream *out,
                                   uint64_t poolid) const;
  /**
   * Obtain a formatted/plain output for client I/O, source from stats for a
   * given @p delta_sum pool over a given @p delta_stamp period of time.
   */
  void client_io_rate_summary(ceph::Formatter *f, std::ostream *out,
                              const pool_stat_t& delta_sum,
                              utime_t delta_stamp) const;
  /**
   * Obtain a formatted/plain output for the overall client I/O, which is
   * calculated resorting to @p pg_sum_delta and @p stamp_delta.
   */
  void overall_client_io_rate_summary(ceph::Formatter *f, std::ostream *out) const;
  /**
   * Obtain a formatted/plain output for client I/O over a given pool
   * with id @p pool_id.  We will then obtain pool-specific data
   * from @p per_pool_sum_delta.
   */
  void pool_client_io_rate_summary(ceph::Formatter *f, std::ostream *out,
                                   uint64_t poolid) const;
  /**
   * Obtain a formatted/plain output for cache tier IO, source from stats for a
   * given @p delta_sum pool over a given @p delta_stamp period of time.
   */
  void cache_io_rate_summary(ceph::Formatter *f, std::ostream *out,
                             const pool_stat_t& delta_sum,
                             utime_t delta_stamp) const;
  /**
   * Obtain a formatted/plain output for the overall cache tier IO, which is
   * calculated resorting to @p pg_sum_delta and @p stamp_delta.
   */
  void overall_cache_io_rate_summary(ceph::Formatter *f, std::ostream *out) const;
  /**
   * Obtain a formatted/plain output for cache tier IO over a given pool
   * with id @p pool_id.  We will then obtain pool-specific data
   * from @p per_pool_sum_delta.
   */
  void pool_cache_io_rate_summary(ceph::Formatter *f, std::ostream *out,
                                  uint64_t poolid) const;

  /**
   * Return the number of additional bytes that can be stored in this
   * pool before the first OSD fills up, accounting for PG overhead.
   */
  // 调用方须保证池仍在 OSDMap 中，结果按该池的冗余开销折算为逻辑字节。
  int64_t get_pool_free_space(const OSDMap &osd_map, int64_t poolid) const;


  /**
   * Dump pool usage and io ops/bytes, used by "ceph df" command
   */
  virtual void dump_pool_stats_full(const OSDMap &osd_map, std::stringstream *ss,
				    ceph::Formatter *f, bool verbose) const;
  void dump_cluster_stats(std::stringstream *ss, ceph::Formatter *f, bool verbose) const;
  static void dump_object_stat_sum(TextTable &tbl, ceph::Formatter *f,
				   const pool_stat_t &pool_stat,
				   uint64_t avail,
				   float raw_used_rate,
				   bool verbose,
				   bool per_pool,
				   bool per_pool_omap,
				   const pg_pool_t *pool);

  // 只返回实际参与服务的 PG 数，尚无记录时按零处理。
  size_t get_num_pg_by_osd(int osd) const {
    auto p = num_pg_by_osd.find(osd);
    if (p == num_pg_by_osd.end())
      return 0;
    else
      return p->second.acting;
  }
  // 查询目标主 OSD 的 PG 数，缺失与已有零计数的结果相同。
  int get_num_primary_pg_by_osd(int osd) const {
    auto p = num_pg_by_osd.find(osd);
    if (p == num_pg_by_osd.end())
      return 0;
    else
      return p->second.primary;
  }

  // 命中指定池的统计时返回池容量，否则按集群原始容量回答。
  ceph_statfs get_statfs(OSDMap &osdmap,
                         std::optional<int64_t> data_pool) const;

  // 仅读取摘要已经携带的规则估值，缺项时不推算可用空间。
  int64_t get_rule_avail(int ruleno) const {
    auto i = avail_space_by_rule.find(ruleno);
    if (i != avail_space_by_rule.end())
      return avail_space_by_rule[ruleno];
    else
      return 0;
  }

  // kill me post-mimic or -nautilus
  // 至少见到一个 PG、没有未知状态且旧格式计数为零，才确认转换完成。
  bool definitely_converted_snapsets() const {
    // false negative is okay; false positive is not!
    return
      num_pg &&
      num_pg_unknown == 0 &&
      pg_sum.stats.sum.num_legacy_snapsets == 0;
  }

  // 调用方传入非负编号，尚未扩展到该下标时返回零。
  uint64_t get_last_osd_stat_seq(int osd) {
    if (osd < (int)osd_last_seq.size())
      return osd_last_seq[osd];
    return 0;
  }

  // mgr 上报时传全特性，监视器重编码待提交摘要时传仲裁组的连接特性。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 从当前游标读取摘要并越过其编码边界，后续字段由外层消息继续读取。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<PGMapDigest> generate_test_instances();
};
WRITE_CLASS_ENCODER(PGMapDigest::pg_count);
WRITE_CLASS_ENCODER_FEATURES(PGMapDigest);

// mgr 保存逐项统计和反向索引，读写同一实例由外层 ClusterState 锁串行化。
class PGMap : public PGMapDigest {
public:
  MEMPOOL_CLASS_HELPERS();

  // the map
  // 本地每应用一批增量就前进一版，与监视器提交版本各自计数。
  version_t version;
  // 增量只在携带非零版本时更新此标记，不能据此判断 Objecter 已装入哪版 OSDMap。
  epoch_t last_osdmap_epoch;   // last osdmap epoch i applied to the pgmap
  // 记录最近一次显式传入的 PG 扫描所对应的 OSDMap 版本。
  epoch_t last_pg_scan;  // osdmap epoch
  // 每个 OSD 保留一份统计，替换时先从全局汇总扣除旧值。
  mempool::pgmap::unordered_map<int32_t,osd_stat_t> osd_stat;
  // 每个 PG 的最新已应用状态，用来核对报告版本并重建派生索引。
  mempool::pgmap::unordered_map<pg_t,pg_stat_t> pg_stat;

  // 同一池分布在多个 OSD 上，按二元键独立替换每份存储统计。
  typedef mempool::pgmap::map<
    std::pair<int64_t, int>,  // <pool, osd>
    store_statfs_t>
      per_osd_pool_statfs_t;

  // 保留各份原值，以便设备退出时只撤销它对各池的贡献。
  per_osd_pool_statfs_t pool_statfs;

  // 暂存本轮收到的报告及 OSDMap 校正项，应用后由调用方换成空批次。
  class Incremental {
  public:
    MEMPOOL_CLASS_HELPERS();
    // 应用前必须设为当前 PGMap 版本加一。
    version_t version;
    // ClusterState 同时核对已应用和待应用的报告，版本对相等时仍可覆盖本批记录。
    mempool::pgmap::map<pg_t,pg_stat_t> pg_stat_updates;
    // 零表示本批不修改已记录的 OSDMap 版本。
    epoch_t osdmap_epoch;
    // 非零时推进或设置扫描标记，独立于统计版本。
    epoch_t pg_scan;  // osdmap epoch
    // 待删 PG 在更新之后移除，保证同批删除最终生效。
    mempool::pgmap::set<pg_t> pg_remove;
    // 调用方应用前填入采样时间，供全局与逐池窗口计算间隔。
    utime_t stamp;
    // 每对池和 OSD 对应一份替换值，尚无池汇总时应用阶段跳过。
    per_osd_pool_statfs_t pool_statfs_updates;

  private:
    // 按 OSD 编号暂存新统计或清零后的替换值。
    mempool::pgmap::map<int32_t,osd_stat_t> osd_stat_updates;
    // 记录需要连同各池空间贡献一起删除的 OSD。
    mempool::pgmap::set<int32_t> osd_stat_rm;
  public:

    // 只借出本批替换表，调用方须在增量重置前完成遍历。
    const mempool::pgmap::map<int32_t, osd_stat_t> &get_osd_stat_updates() const {
      return osd_stat_updates;
    }
    // 删除集合与替换表分开读取，应用时删除排在替换之后。
    const mempool::pgmap::set<int32_t> &get_osd_stat_rm() const {
      return osd_stat_rm;
    }
    // 按编号覆盖本批已有报告，允许接收方移入消息中的统计。
    template<typename OsdStat>
    void update_stat(int32_t osd, OsdStat&& stat) {
      osd_stat_updates[osd] = std::forward<OsdStat>(stat);
    }
    // 映射校正时清零容量和序号，接收 out 设备的新报告时则通过 update_stat 保留报告序号。
    void stat_osd_out(int32_t osd) {
      osd_stat_updates[osd] = osd_stat_t();
    }
    // 清除失效的操作排队时长分布，保留其余统计。
    void stat_osd_down_up(int32_t osd, const PGMap& pg_map) {
      // 0 the op_queue_age_hist for this osd
      auto p = osd_stat_updates.find(osd);
      // 已有新报告时直接清它的直方图，避免用旧值覆盖同批更新。
      if (p != osd_stat_updates.end()) {
	p->second.op_queue_age_hist.clear();
	return;
      }
      // 本批没有报告才回查已应用的设备明细。
      auto q = pg_map.osd_stat.find(osd);
      // 两处都没有记录时无需为清空直方图创建一条空统计。
      if (q != pg_map.osd_stat.end()) {
	// 复制后只改待应用的副本，旧值仍要用于撤销汇总。
	osd_stat_t& t = osd_stat_updates[osd] = q->second;
	t.op_queue_age_hist.clear();
      }
    }
    // 删除设备时同时取消已暂存的替换值。
    void rm_stat(int32_t osd) {
      osd_stat_rm.insert(osd);
      osd_stat_updates.erase(osd);
    }
    void dump(ceph::Formatter *f) const;
    static std::list<Incremental> generate_test_instances();

    // 空批次尚未分配版本，也不携带映射或扫描进度。
    Incremental() : version(0), osdmap_epoch(0), pg_scan(0) {}

    // 时间和批次版本本身不算内容，返回空也不阻止调用方应用该批。
    bool empty() const {
      return pg_stat_updates.empty() &&
        osd_stat_updates.empty() &&
        osd_stat_rm.empty() &&
        pg_remove.empty() &&
        pool_statfs_updates.empty() &&
        osdmap_epoch == 0 &&
        pg_scan == 0;
    }
  };


  // aggregate stats (soft state), generated by calc_stats()
  // OSD 到 PG 的反向索引覆盖 acting 与 up 的并集。
  mempool::pgmap::unordered_map<int,std::set<pg_t> > pg_by_osd;
  // 以阻塞方 OSD 为键，累计有多少个 PG 在等待它。
  mempool::pgmap::unordered_map<int,int> blocked_by_sum;
  // 全局窗口按时间顺序保存差值和间隔，最旧样本位于队首。
  mempool::pgmap::list<std::pair<pool_stat_t, utime_t> > pg_sum_deltas;
  // 先按池号再按完整状态字统计 PG 个数。
  mempool::pgmap::unordered_map<int64_t,mempool::pgmap::unordered_map<uint64_t,int32_t>> num_pg_by_pool_state;

  // 最近一次应用增量的时间，零值使下一批跳过全局差值计算。
  utime_t stamp;

  // 仅对旧快照中已有基线的池更新窗口。
  void update_pool_deltas(
    CephContext *cct,
    const utime_t ts,
    const mempool::pgmap::unordered_map<int32_t, pool_stat_t>& pg_pool_sum_old);
  // 清空全局速率窗口，逐池窗口和最近采样时间仍保留。
  void clear_delta();

  // 最后一个 PG 删除后再统一释放该池的明细和速率历史。
  void deleted_pool(int64_t pool) {
    // 按复合键中的池号筛选，其他池在相同设备上的统计仍有效。
    for (auto i = pool_statfs.begin();  i != pool_statfs.end();) {
      if (i->first.first == pool) {
	// 擦除返回下一项，不能再递增一次而漏掉相邻设备。
	i = pool_statfs.erase(i);
      } else {
        ++i;
      }
    }

    // 一并撤销池汇总、状态分布和已经归零的 PG 计数。
    pg_pool_sum.erase(pool);
    num_pg_by_pool_state.erase(pool);
    num_pg_by_pool.erase(pool);
    // 同时移除样本、累计时长和采样基线，避免遗留窗口。
    per_pool_sum_deltas.erase(pool);
    per_pool_sum_deltas_stamps.erase(pool);
    per_pool_sum_delta.erase(pool);
  }

 private:
  // 用前后两次池统计更新差值队列、累计值和采样时刻。
  void update_delta(
    CephContext *cct,
    const utime_t ts,
    const pool_stat_t& old_pool_sum,
    utime_t *last_ts,
    const pool_stat_t& current_pool_sum,
    pool_stat_t *result_pool_delta,
    utime_t *result_ts_delta,
    mempool::pgmap::list<std::pair<pool_stat_t,utime_t> > *delta_avg_list);

  // 取出指定池的三份窗口状态并交给同一次更新维护。
  void update_one_pool_delta(CephContext *cct,
                             const utime_t ts,
                             const int64_t pool,
                             const pool_stat_t& old_pool_sum);
  std::vector<std::pair<int32_t, osd_stat_t>> get_sorted_osd_stats() const;

 public:

  // 收集带创建标志且父分裂位数为零的 PG。
  mempool::pgmap::set<pg_t> creating_pgs;
  // 有实际主 OSD 时再按其编号和映射版本分组索引创建中的 PG。
  mempool::pgmap::map<int,std::map<epoch_t,std::set<pg_t> > > creating_pgs_by_osd_epoch;

  // Bits that use to be enum StuckPG
  static const int STUCK_INACTIVE = (1<<0);
  static const int STUCK_UNCLEAN = (1<<1);
  static const int STUCK_UNDERSIZED = (1<<2);
  static const int STUCK_DEGRADED = (1<<3);
  static const int STUCK_STALE = (1<<4);
  static const int STUCK_PEERING = (1<<5);

  // 新实例的统计版本和两项映射进度都从零开始。
  PGMap() noexcept;
  // 明细和派生容器随完整映射一起释放。
  ~PGMap() noexcept;

  // 返回本地统计批次号，供构造连续增量。
  version_t get_version() const {
    return version;
  }
  // 直接设置基线版本，此调用不会应用任何统计变化。
  void set_version(version_t v) {
    version = v;
  }
  // 查询最近记录的 OSDMap 版本。
  epoch_t get_last_osdmap_epoch() const {
    return last_osdmap_epoch;
  }
  // 单独登记映射进度，不改动 PG 明细。
  void set_last_osdmap_epoch(epoch_t e) {
    last_osdmap_epoch = e;
  }
  // 查询上次扫描对应的映射版本。
  epoch_t get_last_pg_scan() const {
    return last_pg_scan;
  }
  // 单独设置扫描标记，不触发扫描。
  void set_last_pg_scan(epoch_t e) {
    last_pg_scan = e;
  }
  // 返回最近一批统计的采样时刻。
  utime_t get_stamp() const {
    return stamp;
  }
  // 直接更换全局差值计算的时间基线。
  void set_stamp(utime_t s) {
    stamp = s;
  }

  // 按值返回池汇总，查不到时用空统计且不新建池条目。
  pool_stat_t get_pg_pool_sum_stat(int64_t pool) const {
    auto p = pg_pool_sum.find(pool);
    if (p != pg_pool_sum.end())
      return p->second;
    return pool_stat_t();
  }

  // 空集合约定选择全部设备，指定集合则只累计能找到的明细。
  osd_stat_t get_osd_sum(const std::set<int>& osds) const {
    if (osds.empty()) // all
      return osd_sum;
    osd_stat_t sum;
    // 逐个查找请求的设备，缺少报告的编号不贡献容量。
    for (auto i : osds) {
      auto os = get_osd_stat(i);
      if (os)
        sum.add(*os);
    }
    return sum;
  }

  // 返回内部明细的借用指针，缺失时返回空指针。
  const osd_stat_t *get_osd_stat(int osd) const {
    auto i = osd_stat.find(osd);
    if (i == osd_stat.end()) {
      return nullptr;
    }
    return &i->second;
  }


  // 调用方须串行应用紧邻的下一版，返回时本地汇总已随明细更新。
  void apply_incremental(CephContext *cct, const Incremental& inc);
  // 从明细重算计数与汇总，调用前应确保阻塞计数和创建索引为空。
  void calc_stats();
  // 根据持续异常时间和未找到的对象更新逐池不可用清单。
  void get_unavailable_pg_in_pool_map(const OSDMap& osdmap);
  // 加入一份 PG 贡献，若复用原设备索引则传入真值。
  void stat_pg_add(const pg_t &pgid, const pg_stat_t &s,
		   bool sameosds=false);
  // 撤销一份 PG 贡献并返回该池计数是否归零，设备索引可按约定保留。
  bool stat_pg_sub(const pg_t &pgid, const pg_stat_t &s,
		   bool sameosds=false);
  // 逐池求所有已知 PG 的清除区间交集，遇到未知 PG 则排除该池。
  void calc_purged_snaps();
  // 依当前设备分类重算各类汇总，未分类设备只参与全局统计。
  void calc_osd_sum_by_class(const OSDMap& osdmap);
  // 纳入一份设备统计并记住其报告序号。
  void stat_osd_add(int osd, const osd_stat_t &s);
  // 撤销设备统计并清除对应序号槽位。
  void stat_osd_sub(int osd, const osd_stat_t &s);
  
  // 完整格式保存明细和进度，不能用摘要解码器读取。
  void encode(ceph::buffer::list &bl, uint64_t features=-1) const;
  // 读回完整格式并据此重建派生统计。
  void decode(ceph::buffer::list::const_iterator &bl);

  // 刷新派生统计并将摘要追加到调用方的缓冲区，不保留 OSDMap 引用。
  /// encode subset of our data to a PGMapDigest
  void encode_digest(const OSDMap& osdmap,
		     ceph::buffer::list& bl, uint64_t features);

  // 按规则权重估算最先到达满阈值时可写的原始字节，负值表示无法估算。
  int64_t get_rule_avail(const OSDMap& osdmap, int ruleno) const;
  // 清空输出表后仅为有统计的有效池计算规则容量，共享规则只算一次。
  void get_rules_avail(const OSDMap& osdmap,
		       std::map<int,int64_t> *avail_map) const;
  void dump(ceph::Formatter *f, bool with_net = false) const;
  void dump_basic(ceph::Formatter *f) const;
  void dump_pg_stats(ceph::Formatter *f, bool brief) const;
  void dump_pg_progress(ceph::Formatter *f) const;
  void dump_pool_stats(ceph::Formatter *f) const;
  void dump_osd_stats(ceph::Formatter *f, bool with_net = false) const;
  void dump_osd_ping_times(ceph::Formatter *f) const;
  void dump_delta(ceph::Formatter *f) const;
  void dump_filtered_pg_stats(ceph::Formatter *f, std::set<pg_t>& pgs) const;
  void dump_pool_stats_full(const OSDMap &osd_map, std::stringstream *ss,
			    ceph::Formatter *f, bool verbose) const override {
    get_rules_avail(osd_map, &avail_space_by_rule);
    PGMapDigest::dump_pool_stats_full(osd_map, ss, f, verbose);
  }

  /*
  * Dump client io rate, recovery io rate, cache io rate and recovery information.
  * this function is used by "ceph osd pool stats" command
  */
  void dump_pool_stats_and_io_rate(int64_t poolid, const OSDMap &osd_map, ceph::Formatter *f,
				   std::stringstream *ss) const;

  static void dump_pg_stats_plain(
    std::ostream& ss,
    const mempool::pgmap::unordered_map<pg_t, pg_stat_t>& pg_stats,
    bool brief);
  void get_stuck_stats(
    int types, const utime_t cutoff,
    mempool::pgmap::unordered_map<pg_t, pg_stat_t>& stuck_pgs) const;
  void dump_stuck(ceph::Formatter *f, int types, utime_t cutoff) const;
  void dump_stuck_plain(std::ostream& ss, int types, utime_t cutoff) const;
  int dump_stuck_pg_stats(std::stringstream &ds,
			  ceph::Formatter *f,
			  int threshold,
			  std::vector<std::string>& args) const;
  void dump(std::ostream& ss) const;
  void dump_basic(std::ostream& ss) const;
  void dump_pg_stats(std::ostream& ss, bool brief) const;
  void dump_pg_sum_stats(std::ostream& ss, bool header) const;
  void dump_pool_stats(std::ostream& ss, bool header) const;
  void dump_osd_stats(std::ostream& ss) const;
  void dump_osd_sum_stats(std::ostream& ss) const;
  void dump_filtered_pg_stats(std::ostream& ss, std::set<pg_t>& pgs) const;

  void dump_osd_perf_stats(ceph::Formatter *f) const;
  void print_osd_perf_stats(std::ostream *ss) const;

  void dump_osd_blocked_by_stats(ceph::Formatter *f) const;
  void print_osd_blocked_by_stats(std::ostream *ss) const;

  void get_filtered_pg_stats(uint64_t state, int64_t poolid, int64_t osdid,
                             bool primary, std::set<pg_t>& pgs) const;

  // 提取设备的 CRUSH 上级位置，供慢心跳检查定位两端。
  std::set<std::string> osd_parentage(const OSDMap& osdmap, int id) const;
  // 将当前统计触发的健康项加入报告已有的检查集合。
  void get_health_checks(
    CephContext *cct,
    const OSDMap& osdmap,
    health_check_map_t *checks) const;
  void print_summary(ceph::Formatter *f, std::ostream *out) const;

  static std::list<PGMap> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(PGMap)

inline std::ostream& operator<<(std::ostream& out, const PGMapDigest& m) {
  m.print_oneline_summary(NULL, &out);
  return out;
}

int process_pg_map_command(
  const std::string& prefix,
  const cmdmap_t& cmdmap,
  const PGMap& pg_map,
  const OSDMap& osdmap,
  ceph::Formatter *f,
  std::stringstream *ss,
  ceph::buffer::list *odata);

// 将新 OSDMap 对统计的影响记入同一批增量，实际替换由 PGMap 完成。
class PGMapUpdater
{
public:
  // 按设备存活和池的当前 PG 数校正已存明细与尚未应用的报告。
  static void check_osd_map(
    CephContext *cct,
    const OSDMap &osdmap,
    const PGMap& pg_map,
    PGMap::Incremental *pending_inc);

  // 全扫或按候选设备查找失联主副本，并复核本批是否已切换主 OSD。
  // mark pg's state stale if its acting primary osd is down
  static void check_down_pgs(
      const OSDMap &osd_map,
      const PGMap &pg_map,
      bool check_all,
      const std::set<int>& need_check_down_pg_osds,
      PGMap::Incremental *pending_inc);
};

// 根据统计提出权重建议，提交 OSDMap 变更由命令调用方负责。
namespace reweight {
/* Assign a lower weight to overloaded OSDs.
 *
 * The osds that will get a lower weight are those with with a utilization
 * percentage 'oload' percent greater than the average utilization.
 */
  // 返回建议条数或负错误码，可按 PG 副本密度或原始容量利用率计算。
  int by_utilization(const OSDMap &osd_map,
		     const PGMap &pg_map,
		     int oload,
		     double max_changef,
		     int max_osds,
		     bool by_pg, const std::set<int64_t> *pools,
		     bool no_increasing,
		     mempool::osdmap::map<int32_t, uint32_t>* new_weights,
		     std::stringstream *ss,
		     std::string *out_str,
		     ceph::Formatter *f);
}

#endif
