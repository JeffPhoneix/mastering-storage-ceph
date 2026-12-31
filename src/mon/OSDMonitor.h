// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

/* Object Store Device (OSD) Monitor
 */

#ifndef CEPH_OSDMONITOR_H
#define CEPH_OSDMONITOR_H

#include <functional>
#include <map>
#include <set>
#include <utility>
#include <sstream>

#include "include/types.h"
#include "include/encoding.h"
#include "include/expected.hpp"
#include "common/simple_cache.hpp"
#include "common/PriorityCache.h"

#include "crush/crush.h"
#include "osd/OSDMap.h"
#include "osd/OSDMapMapping.h"

#include "CreatingPGs.h"
#include "PaxosService.h"

#include "erasure-code/ErasureCodeInterface.h"
#include "mon/MonOpRequest.h"
#include "mon/PoolCreateParams.h"
#include <boost/functional/hash.hpp>

// 监视器持有会话并负责转发请求、投递应答。
class Monitor;
class PGMap;
// 发图时从会话取得连接特性及已发送版本。
struct MonSession;
// 同一映射消息可以按版本携带完整图和增量。
class MOSDMap;
// 订阅项保存下一请求版本和发送后是否移除的策略。
struct Subscription;

// 池选项校验失败时，调用方从同一结果取错误码和可返回给请求方的原因。
/// a common failure return type
struct ErrorNMessage {
  // 采用负 errno 表示拒绝原因。
  int error; ///\todo use std::error_code with positive err-vals
  // 保存失败时具体违反的池配置约束。
  std::string message;
  // 默认构造将错误码置零。
  ErrorNMessage() : error(0) {}
  // 成对保存错误码和说明，供命令应答使用。
  ErrorNMessage(int e, const std::string &m) : error(e), message(m) {}
};

// 一个报告者对一个目标只保留最近一次上报的内容。
/// information about a particular peer's failure reports for one osd
struct failure_reporter_t {
  // 监视器用消息接收时刻减去上报的失联秒数，估算故障起点。
  utime_t failed_since;     ///< when they think it failed
  // 持有原请求，目标下线后可按报告者所知的版本补发映射。
  MonOpRequestRef op;       ///< failure op request

  // 默认构造时还没有待通知的请求。
  failure_reporter_t() {}
  // 将估算时间与对应请求绑定，覆盖时两者一起替换。
  failure_reporter_t(utime_t s, MonOpRequestRef op)
    : failed_since(s), op(op) {}
  // 记录销毁时由引用成员释放本记录持有的请求。
  ~failure_reporter_t() { }
};

// 外层按故障目标分组，这里只汇总指向同一目标的报告。
/// information about all failure reports for one osd
struct failure_info_t {
  // 键为报告者的 OSD 编号，判断票数时还要按 CRUSH 子树去重。
  std::map<int, failure_reporter_t> reporters;  ///< reporter -> failed_since etc
  // 缓存较晚的失联起点，零值让下次读取重新扫描。
  utime_t max_failed_since;                ///< most recent failed_since

  // 初始报告集为空，尚无可用的失联起点。
  failure_info_t() {}

  // 用较晚的起点计算共同失联时长，避免仅凭最早一份报告跨过宽限期。
  utime_t get_failed_since() {
    // 初次查询或撤销后才扫描，已有非零缓存时直接复用。
    if (max_failed_since == utime_t() && !reporters.empty()) {
      // the old max must have canceled; recalculate.
      // 遍历仍在报告该目标的所有 OSD。
      for (auto p = reporters.begin(); p != reporters.end(); ++p)
	// 只比较比当前缓存更晚的起点，较早的报告不会拉长共同失联时间。
	if (p->second.failed_since > max_failed_since)
	  // 保留扫描至今最晚的起点。
	  max_failed_since = p->second.failed_since;
    }
    // 空集合且缓存已清零时返回零时间。
    return max_failed_since;
  }

  // set the message for the latest report.
  // 同一报告者再次上报只替换记录，不增加报告者数量。
  void add_report(int who, utime_t failed_since, MonOpRequestRef op) {
    // 用插入结果区分新增报告者和原键覆盖。
    [[maybe_unused]] auto [it, new_reporter] =
      reporters.insert_or_assign(who, failure_reporter_t{failed_since, op});
    // 覆盖已有键不会刷新非零缓存，即使这次给出了不同的起点。
    if (new_reporter) {
      // 仅在缓存已建立且新报告起点更晚时递增维护，零值留待全量扫描。
      if (max_failed_since != utime_t() && max_failed_since < failed_since) {
	// 下次校验宽限期时从这个更晚的时刻算起。
	max_failed_since = failed_since;
      }
    }
  }

  // 将尚未取走的请求追加到调用者的列表，供补图、重新分发或关闭时释放。
  void take_report_messages(std::list<MonOpRequestRef>& ls) {
    // 逐个检查报告者，保留表中的时间信息。
    for (auto p = reporters.begin(); p != reporters.end(); ++p) {
      // 已交出的请求不再追加。
      if (p->second.op) {
	// 先让列表持有引用，避免清空原记录后请求提前释放。
	ls.push_back(p->second.op);
        // 仅清空记录中的请求，报告者仍参与统计。
        p->second.op.reset();
      }
    }
  }

  // 撤销指定来源的报告，不影响同一目标的其他来源。
  void cancel_report(int who) {
    // 删除记录也会释放其中尚未取走的请求引用。
    reporters.erase(who);
    // 无条件使缓存失效，下次查询再从剩余报告重算。
    max_failed_since = utime_t();
  }
};


// 汇总信标中的 PG 清洁版本，限制监视器可裁剪的映射历史。
class LastEpochClean {
  // 每个池独立跟踪已上报的 PG 范围和版本下界。
  struct Lec {
    // 以池内 PG 序号为下标，零表示尚未收到有效版本。
    std::vector<epoch_t> epoch_by_pg;
    // 从首个缺口继续推进，达到当前 pg_num 才算全池覆盖。
    ps_t next_missing = 0;
    // 以最大值初始化，收到有效报告后再维护池内下界。
    epoch_t floor = std::numeric_limits<epoch_t>::max();
    // 忽略已删除的 PG 和未推进的版本，旧下界被推进时重新求最小值。
    void report(unsigned pg_num, ps_t pg, epoch_t last_epoch_clean);
  };
  // 以池编号隔离同一序号在不同池中的报告。
  std::map<uint64_t, Lec> report_by_pool;
public:
  // 由 PG 标识拆出池编号和序号，按当前池规模接收报告。
  void report(unsigned pg_num, const pg_t& pg, epoch_t last_epoch_clean);
  // 删池时丢弃整池记录，释放其 PG 版本数组。
  void remove_pool(uint64_t pool);
  // 逐池对照最新映射，缺池或有报告缺口时返回零阻止常规裁剪。
  /**
   * get_lower_bound_by_pool
   *
   * Returns epoch e such that e <= pg.last_epoch_clean for all pgs in cluster.
   * May return 0 if any pool does not have comprehensive values for all pgs.
  */
  epoch_t get_lower_bound_by_pool(const OSDMap& latest) const;

  void dump(Formatter *f) const;
};


// 记录稀疏保留的完整映射，供读取已精简的历史版本时重放增量。
struct osdmap_manifest_t {
  // all the maps we have pinned -- i.e., won't be removed unless
  // they are inside a trim interval.
  // 有序保存完整图版本，历史裁剪仍可淘汰范围外的固定点。
  std::set<version_t> pinned;

  // 新清单尚未选定重建起点。
  osdmap_manifest_t() {}

  // 取已固定区间的上界，供后续精简接续。
  version_t get_last_pinned() const
  {
    // 从版本最大的固定点开始查找。
    auto it = pinned.crbegin();
    // 清单为空时用零表示无上界。
    if (it == pinned.crend()) {
      return 0;
    }
    // 返回最新固定版本。
    return *it;
  }

  // 取最早仍可作为重建基准的固定版本。
  version_t get_first_pinned() const
  {
    // 有序集合首项对应最小版本。
    auto it = pinned.cbegin();
    // 空清单没有可用基准。
    if (it == pinned.cend()) {
      return 0;
    }
    // 返回最早固定版本。
    return *it;
  }

  // 判断精简完整图时是否要保留指定版本。
  bool is_pinned(version_t v) const
  {
    return pinned.find(v) != pinned.end();
  }

  // 同一版本重复固定只保留一项。
  void pin(version_t v)
  {
    pinned.insert(v);
  }

  // 在清单覆盖范围内找不晚于目标的最近固定点，范围外返回零。
  version_t get_lower_closest_pinned(version_t v) const {
    // 先找首个不小于目标的版本，精确命中时可直接使用。
    auto p = pinned.lower_bound(v);
    // 空清单或目标晚于末项时不回退到末项。
    if (p == pinned.cend()) {
      return 0;
    // 找到的版本偏新，必须向前找可正向重放的基准。
    } else if (*p > v) {
      // 首项也比目标新时不存在前驱。
      if (p == pinned.cbegin()) {
        return 0;
      }
      // 退到目标之前最近的完整图。
      --p;
    }
    // 返回命中的版本或其前驱。
    return *p;
  }

  // 将固定版本集合写入带格式版本的清单。
  void encode(ceph::buffer::list& bl) const
  {
    ENCODE_START(1, 1, bl);
    // 只保存版本号，完整图本身按版本另存。
    encode(pinned, bl);
    ENCODE_FINISH(bl);
  }

  // 从当前游标读取清单并推进到该记录末尾。
  void decode(ceph::buffer::list::const_iterator& bl)
  {
    DECODE_START(1, bl);
    // 还原有序集合供版本边界查找。
    decode(pinned, bl);
    DECODE_FINISH(bl);
  }

  // 整块读取时从缓冲区头部开始解码。
  void decode(ceph::buffer::list& bl) {
    auto p = bl.cbegin();
    // 复用游标入口的格式检查。
    decode(p);
  }

  void dump(ceph::Formatter *f) {
    f->dump_unsigned("first_pinned", get_first_pinned());
    f->dump_unsigned("last_pinned", get_last_pinned());
    f->open_array_section("pinned_maps");
    for (auto& i : pinned) {
      f->dump_unsigned("epoch", i);
    }
    f->close_section();
 }
};
// 为清单注册通用编解码入口，供存储事务读写固定点。
WRITE_CLASS_ENCODER(osdmap_manifest_t);

// 作为 Paxos 服务归并 OSDMap 变更，并在本地应用已提交版本后检查订阅。
class OSDMonitor : public PaxosService,
                   public md_config_obs_t {
  // 借用监视器上下文以读取配置并注册变更观察者。
  CephContext *cct;

public:
  // 当前已应用的集群映射，供请求校验和订阅发送读取。
  OSDMap osdmap;

  // config observer
  // 关注内存目标、自动调节开关和 RocksDB 缓存大小。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 按变更项切换缓存管理方式或重算分配额度。
  void handle_conf_change(const ConfigProxy& conf,
    const std::set<std::string> &changed) override;
  // [leader]
  // 领导者把同一候选版本的变更合入此增量，编码前仍可累积。
  OSDMap::Incremental pending_inc;
  // 按 OSD 编号暂存要随提案写入的编码元数据。
  std::map<int, ceph::buffer::list> pending_metadata;
  // 记录同一事务中须删除元数据的 OSD 编号。
  std::set<int>             pending_metadata_rm;
  // 每个被报告的目标独立累计证据，未达下线条件可留到下一轮检查。
  std::map<int, failure_info_t> failure_info;
  // 记录下线后等待自动移出的计时起点，供周期检查计算经过时间。
  std::map<int,utime_t>    down_pending_out;  // osd down -> out
  // 防止同一服务实例每次成为活跃领导者都重复转换池优先级。
  bool priority_convert = false;
  // 通过优先级缓存接口让 RocksDB 与两类映射共享预算。
  std::shared_ptr<PriorityCache::PriCache> rocksdb_binned_kv_cache = nullptr;
  // 管理器存在时可按内存使用情况重新分配缓存。
  std::shared_ptr<PriorityCache::Manager> pcm = nullptr;
  // 配置变更重设预算或撤掉管理器时，与周期调节串行执行。
  ceph::mutex balancer_lock = ceph::make_mutex("OSDMonitor::balancer_lock");

  // 按编号收集启动上报的权重，条目数达到 max_osd 时统一调整。
  std::map<int,double> osd_weight;

  // 同一版本按连接特性分别缓存，避免把一种编码发给不兼容的对端。
  using osdmap_key_t = std::pair<version_t, uint64_t>;
  // 两种缓存都按最近使用顺序淘汰已编码的缓冲区。
  using osdmap_cache_t = SimpleLRU<osdmap_key_t,
                                   ceph::buffer::list,
                                   std::less<osdmap_key_t>,
                                   boost::hash<osdmap_key_t>>;
  // 增量缓存用于按版本连续补图。
  osdmap_cache_t inc_osd_cache;
  // 完整图缓存也可缩短从固定点开始的重放距离。
  osdmap_cache_t full_osd_cache;

  // 区分已加载清单与尚未建立稀疏历史的情况。
  bool has_osdmap_manifest;
  // 保存本地已知的完整图固定点，供精简和重建共用。
  osdmap_manifest_t osdmap_manifest;

  // 周期复查可下线的目标，清除长期未撤销且未触发下线的报告。
  bool check_failures(utime_t now);
  // 下线已在途时返回真，否则须满足报告子树数和宽限期，再以 CEPH_OSD_UP 掩码翻转在线位。
  bool check_failure(utime_t now, int target_osd, failure_info_t& fi);
  // 从心跳宽限期出发，按配置计入目标和报告者的迟滞情况。
  utime_t get_grace_time(utime_t now, int target_osd, failure_info_t& fi) const;
  // 失联时长达到心跳宽限期与过期时间之和时可丢弃报告。
  bool is_failure_stale(utime_t now, failure_info_t& fi) const;
  // 立即故障路径跳过报告聚合，首次安排下线时还记录死亡版本。
  void force_failure(int target_osd, int by);

  // 用增量中是否已有 CRUSH 编码判断本轮是否改过拓扑。
  bool _have_pending_crush();
  // 返回当前映射持有的 CRUSH 引用，不含待提交修改。
  CrushWrapper &_get_stable_crush();
  // 优先解码待提交拓扑，否则复制当前拓扑，供调用方独立修改。
  CrushWrapper _get_pending_crush();

  // 建池时区分显式开关与沿用默认快速读取策略。
  enum FastReadType {
    // 显式关闭快速读。
    FAST_READ_OFF,
    // 显式开启快速读。
    FAST_READ_ON,
    // 由建池逻辑决定默认值。
    FAST_READ_DEFAULT
  };

  // 把待核验的 PG 列表分批并行检查，只在合入修正时串行写增量。
  struct CleanUpmapJob : public ParallelPGMapper::Job {
    // 各批次共用监视器上下文进行映射检查。
    CephContext *cct;
    // 借用已试应用本轮增量的映射，按变更后的布局检查覆盖规则。
    const OSDMap& osdmap;
    // 所有批次将撤销和替换结果写回同一提案。
    OSDMap::Incremental& pending_inc;
    // lock to protect pending_inc form changing
    // when checking is done
    // 同一任务的工作线程共享此锁，避免同时修改增量容器。
    ceph::mutex pending_inc_lock =
      ceph::make_mutex("CleanUpmapJob::pending_inc_lock");

    // 基类和检查逻辑引用同一张图，调用方须让图和增量存活到任务结束。
    CleanUpmapJob(CephContext *cct, const OSDMap& om, OSDMap::Incremental& pi)
      : ParallelPGMapper::Job(&om),
        cct(cct),
        osdmap(om),
        pending_inc(pi) {}

    // 每批独立收集失效的指定映射和可保留的替换项。
    void process(const std::vector<pg_t>& to_check) override {
      // 记录需要撤销覆盖映射的 PG。
      std::vector<pg_t> to_cancel;
      // 单独记录只需撤销主 OSD 指定的 PG。
      std::vector<pg_t> to_cancel_upmap_primary_only;
      // 汇总本批修正涉及的池编号。
      std::set<uint64_t> affected_pools;
      // 按 PG 保存修订后的源、目标 OSD 对。
      std::map<pg_t, mempool::osdmap::vector<std::pair<int,int>>> to_remap;
      // 在锁外依据候选布局检查本批 PG，输出只写线程局部容器。
      osdmap.check_pg_upmaps(cct, to_check, &to_cancel, &to_cancel_upmap_primary_only,
		             &affected_pools, &to_remap);
      // don't bother taking lock if nothing changes
      // 三类变更均为空时无需竞争写锁。
      if (!to_cancel.empty() || !to_remap.empty() || !to_cancel_upmap_primary_only.empty()) {
        // 从此处到分支末尾独占本任务的增量合并操作。
        std::lock_guard l(pending_inc_lock);
        // 将撤销和替换一并写入待提交图，避免各批次并发改写共享容器。
        osdmap.clean_pg_upmaps(cct, &pending_inc, to_cancel, to_cancel_upmap_primary_only,
			       affected_pools, to_remap);
      }
    }

    // 清理任务按显式 PG 列表派发，按池分段的入口不做工作。
    void process(int64_t poolid, unsigned ps_begin, unsigned ps_end) override {}
    // 每批已自行合并结果，任务完成时无需再次归并。
    void complete() override {}
  }; // public as this will need to be accessible from TestTestOSDMap.cc

  // svc
public:
  // 构造首个版本的完整 OSDMap，作为后续增量的起点。
  void create_initial() override;
  // 同步服务数据时把映射、创建中的 PG、OSD 元数据及快照记录一并纳入。
  void get_store_prefixes(std::set<std::string>& s) const override;

private:
  // 从已提交历史恢复本地图，追到新版本后再检查订阅和故障报告。
  void update_from_paxos(bool *need_bootstrap) override;
  // 以当前版本加一初始化增量，填入集群标识并清空元数据暂存区。
  void create_pending() override;  // prepare a new pending
  // 试应用增量计算完整图校验值，将两种编码和提交版本写入待提议事务。
  void encode_pending(MonitorDBStore::TransactionRef t) override;
  // 激活时领导者检查一次优先级转换，跟随者重新分发积压报告，随后启动映射计算。
  void on_active() override;
  // 重启服务时重置本地信标计时，避免沿用旧领导期的超时依据。
  void on_restart() override;
  // 停止后台映射任务并释放仍被故障表持有的请求。
  void on_shutdown() override;

  /* osdmap full map prune */
  // 读取固定点清单，供后续精简和按需恢复完整图使用。
  void load_osdmap_manifest();
  // 判断保留窗口之前的历史是否足够再精简一段。
  bool should_prune() const;
  // 裁剪跨过旧固定点时，在同一事务内更新清单边界。
  void _prune_update_trimmed(
      MonitorDBStore::TransactionRef tx,
      version_t first);
  // 首次从最早保留版本开始，续做时沿用清单的最后一个固定点。
  void prune_init(osdmap_manifest_t& manifest);
  // 核对保留数量、精简间隔和单轮处理上限是否兼容。
  bool _prune_sanitize_options() const;
  // 读取本地完整图精简开关。
  bool is_prune_enabled() const;
  // 检查监视器集群要求的特性中是否已有完整图精简支持。
  bool is_prune_supported() const;
  // 按间隔保留完整图并在事务中删除中间完整图，有实际改动才返回真。
  bool do_prune(MonitorDBStore::TransactionRef tx);

  // Priority cache control
  // 两个映射缓存初始各按此条目数限制容量。
  uint32_t mon_osd_cache_size = 0;  ///< Number of cached OSDMaps
  // RocksDB 的配置字节数用于计算键值缓存占比。
  uint64_t rocksdb_cache_size = 0;  ///< Cache for kv Db
  // 键值缓存占监视器目标内存的比例，达到一时拒绝本次配比。
  double cache_kv_ratio = 0;        ///< Cache ratio dedicated to kv
  // 增量图分得扣除键值缓存后的一半比例。
  double cache_inc_ratio = 0;       ///< Cache ratio dedicated to inc
  // 完整图与增量图平分剩余比例。
  double cache_full_ratio = 0;      ///< Cache ratio dedicated to full
  // 估算可用缓存字节数时预留的基础内存。
  uint64_t mon_memory_base = 0;     ///< Mon base memory for cache autotuning
  // 估算目标内存中因碎片无法利用的比例。
  double mon_memory_fragmentation = 0; ///< Expected memory fragmentation
  // 自动调节使用的监视器目标内存字节数。
  uint64_t mon_memory_target = 0;   ///< Mon target memory for cache autotuning
  // 初始化两类映射缓存字节限额时使用的最小预算。
  uint64_t mon_memory_min = 0;      ///< Min memory to cache osdmaps
  // 标记是否启用自动调节，注册管理器失败时关闭。
  bool mon_memory_autotune = false; ///< Cache auto tune setting
  // 向优先级管理器注册键值和映射缓存，失败返回负错误码。
  int register_cache_with_pcm();
  // 自动调节开启时校验初始预算，目标或下限为零则拒绝。
  int _set_cache_sizes();
  // 设置三类缓存份额，键值占比不合法时恢复旧比例。
  int _set_cache_ratios();
  // 将管理器已分配的字节额度应用到两个映射缓存。
  void _set_new_cache_sizes();
  // 配置切换时注册管理器或在锁内解除对它的引用。
  void _set_cache_autotuning();
  // 重算动态预算，比例校验失败时还原目标内存和键值缓存大小。
  int _update_mon_cache_settings();

  // 允许缓存适配器读取服务内部的预算和使用量。
  friend struct OSDMemCache;
  // 增量图适配器向管理器报告对应缓存的占用。
  friend struct IncCache;
  // 完整图适配器独立参与额度分配。
  friend struct FullCache;

  // 完整图已由本服务在增量事务和回放路径管理，通用编码钩子留空。
  /**
   * we haven't delegated full version stashing to paxosservice for some time
   * now, making this function useless in current context.
   */
  void encode_full(MonitorDBStore::TransactionRef t) override { }
  // 禁用基类定期保存完整图的路径，避免打乱本服务维护的版本边界。
  /**
   * do not let paxosservice periodically stash full osdmaps, or we will break our
   * locally-managed full maps.  (update_from_paxos loads the latest and writes them
   * out going forward from there, but if we just synced that may mean we skip some.)
   */
  bool should_stash_full() override {
    // 始终跳过 PaxosService 的额外完整图编码。
    return false;
  }

  // 把裁剪后首个保留版本的完整图写入同一事务，确保同步后能接续增量。
  /**
   * hook into trim to include the oldest full map in the trim transaction
   *
   * This ensures that anyone post-sync will have enough to rebuild their
   * full osdmaps.
   */
  void encode_trim_extra(MonitorDBStore::TransactionRef tx, version_t first) override;

  // 按最新映射调整消息连接所要求的特性。
  void update_msgr_features();
  // 在候选图上检查新 CRUSH 布局的特性要求，失败时输出不兼容原因。
  /**
   * check if the cluster supports the features required by the
   * given crush map. Outputs the daemons which don't support it
   * to the stringstream.
   *
   * @returns true if the map is passable, false otherwise
   */
  bool validate_crush_against_features(const CrushWrapper *newcrush,
				       std::ostream &ss);
  // 遍历时先推进迭代器，再检查可能移除当前一次性订阅的发送条件。
  void check_osdmap_subs();
  // 向随机在线 OSD 分享最近的映射，不推进会话进度，以便它仍能请求更早的版本。
  void share_map_with_random_osd();

  // 并行预填时串行插入 new_pg_temp，同一 PG 已有的待提交修改优先。
  ceph::mutex prime_pg_temp_lock =
    ceph::make_mutex("OSDMonitor::prime_pg_temp_lock");
  // 基于候选图分段检查 PG 是否需要暂时保留原有服务集合。
  struct PrimeTempJob : public ParallelPGMapper::Job {
    // 回到所属监视器读取旧映射并合入临时结果。
    OSDMonitor *osdmon;
    // 基类借用本轮候选图，工作线程据此计算下一版本的布局。
    PrimeTempJob(const OSDMap& om, OSDMonitor *m)
      : ParallelPGMapper::Job(&om), osdmon(m) {}
    // 每个任务只负责一个池内左闭右开的 PG 序号区间。
    void process(int64_t pool, unsigned ps_begin, unsigned ps_end) override {
      // 逐个处理分配的序号，末端留给下一批。
      for (unsigned ps = ps_begin; ps < ps_end; ++ps) {
	// 池编号与序号共同确定 PG，避免跨池混用。
	pg_t pgid(ps, pool);
	// 对照旧 acting 集合和候选布局，按需预填或清除临时映射。
	osdmon->prime_pg_temp(*osdmap, pgid);
      }
    }
    // 预填任务按池分段，此处不消费显式列表。
    void process(const std::vector<pg_t>& pgs) override {}
    // 结果已逐个写入增量，结束时无需二次合并。
    void complete() override {}
  };
  // 按布局变化选择全量或局部预填，超过时间预算可中止，已插入的结果仍留在增量中。
  void maybe_prime_pg_temp();
  // 跳过正在创建、原集合为空或不满足最低副本要求等不宜预填的 PG。
  void prime_pg_temp(const OSDMap& next, pg_t pgid);

  // 借用监视器的 CPU 线程池分批计算 PG 布局。
  ParallelPGMapper mapper;                        ///< for background pg work
  // 保存按版本计算的 PG 与 OSD 对应关系，供预填和创建派发查询。
  OSDMapMapping mapping;                          ///< pg <-> osd mappings
  // 独占后台任务对象，以便换图或关闭时中止旧计算。
  std::unique_ptr<ParallelPGMapper::Job> mapping_job;  ///< background mapping job
  // 先中止上一轮，有池时启动新计算并注册创建索引更新回调。
  void start_mapping();

  void update_logger();

  // 保留接收服务消息的查询接口，实际预处理分派见 preprocess_query。
  void handle_query(PaxosServiceMessage *m);
  // 返回真表示本阶段已接管请求，返回假才继续检查领导权与可写性。
  bool preprocess_query(MonOpRequestRef op) override;  // true if processed.
  // 由可写的领导者按消息类型准备修改，返回真才进入提案调度。
  bool prepare_update(MonOpRequestRef op) override;
  // 完整替换或权重收齐时可立即提议，其余沿用基类的合并延迟策略。
  bool should_propose(double &delay) override;

  // 无法形成法定人数或仍有 PG 在创建时返回零，否则还要保留最少历史版本。
  version_t get_trim_to() const override;

  // 检查禁止下线标志及计入待处理变更后的在线比例。
  bool can_mark_down(int o);
  // 尊重该 OSD 生效的禁止上线标志。
  bool can_mark_up(int o);
  // 检查禁止移出标志及计入待处理变更后的在列比例。
  bool can_mark_out(int o);
  // 禁止加入时不把该 OSD 重新纳入数据放置。
  bool can_mark_in(int o);

  // ...
  // 按接收端特性封装当前版本完整图。
  MOSDMap *build_latest_full(uint64_t features);
  // 遍历闭区间内的版本，缺增量时用同版本完整图补位。
  MOSDMap *build_incremental(epoch_t first, epoch_t last, uint64_t features);
  // 对无法按当前规则加入的旧版 OSD 限制发图，避免其持久化误解的映射。
  // An OSD that cannot join would judge these maps by the rules of its
  // release, and keep them on disk while its boot is refused
  bool withhold_maps_from_downlevel_osd(const MonSession *session,
                                        uint64_t features) const;
  // 以原请求为应答目标发送最新完整图。
  void send_full(MonOpRequestRef op);
  // 请求经代理转来时通知代理补图，否则由本机按会话发送。
  void send_incremental(MonOpRequestRef op, epoch_t first);

  // 按名称查找池快照并在池副本上登记删除。
  bool remove_pool_snap(std::string_view snapname,
                        pg_pool_t &pp, int64_t pool);

public:
  // 法定人数成员或在线 OSD 缺特性时返回 -ENOTSUP，仅待提交信息不满足时返回 -EAGAIN。
  /**
   * Make sure the existing (up) OSDs support the given features
   * @return 0 on success, or an error code if any OSDs re missing features.
   * @param ss Filled in with ane explanation of failure, if any
   */
  int check_cluster_features(uint64_t features, std::stringstream &ss);
  // 汇总缺少所需特性的连接，供提高兼容性要求前判断影响。
  /**
   * The connected clients, MDSs and mgrs that lack any of the given
   * features, counted by their features and, for this mon's own sessions,
   * named; "" if none does
   */
  std::string clients_lacking_features(uint64_t features) const;
  // 跳过会话已发送的版本，早于裁剪边界时先补基准完整图，再按消息上限分批。
  // @param req an optional op request, if the osdmaps are replies to it. so
  //            @c Monitor::send_reply() can mark_event with it.
  // 一次性增量传输或直接应答最多发一批增量，直接应答补完基准图即可返回。
  void send_incremental(epoch_t first, MonSession *session, bool onetime,
			MonOpRequestRef req = MonOpRequestRef());
  // 缩小 PG 数量时检查其他在迁源 PG 是否会汇入同一目标。
  static bool target_pg_migrating(const std::set<pg_t> &migrating_pgs, const pg_t &source_pg,
                                  int source_pgnum, int target_pgnum);
  // 按较小的 PG 总数乘比例向上取整，至少迁一个且不超过该总数。
  static uint64_t calculate_migrating_pg_count(int source_pgnum, int target_pgnum,
                                               double migration_ratio);

private:
  void print_utilization(std::ostream &out, ceph::Formatter *f, bool tree) const;

  // 缺会话、无执行权限或集群标识不符时返回真，调用方应停止处理。
  bool check_source(MonOpRequestRef op, uuid_d fsid);
 
  // 按保留范围截取请求，完整图优先消耗条数和字节预算，余量再用于增量。
  bool preprocess_get_osdmap(MonOpRequestRef op);

  // 校验主动下线请求的实例身份，已满足条件时可直接确认。
  bool preprocess_mark_me_down(MonOpRequestRef op);

  // 允许下线确认回调访问服务，以便完成应答或重新分发。
  friend class C_AckMarkedDown;
  // 过滤来源、目标实例或状态不符的报告，避免旧地址的故障影响新实例。
  bool preprocess_failure(MonOpRequestRef op);
  // 普通报告按目标聚合，立即故障直接安排下线，撤销只移除对应来源。
  bool prepare_failure(MonOpRequestRef op);
  // 暂存主动下线变更，要求确认时把应答挂到提案完成回调。
  bool prepare_mark_me_down(MonOpRequestRef op);
  // 应用新图后取出已不在线目标的报告，按原请求版本向报告者补图。
  void process_failures();
  // 抽走所有目标的请求并清空故障表，由激活或关闭路径决定重派还是释放。
  void take_all_failures(std::list<MonOpRequestRef>& ls);

  // 核验主动报告死亡的 OSD 是否仍需更新死亡版本。
  bool preprocess_mark_me_dead(MonOpRequestRef op);
  // 将已下线实例报告的死亡版本写入扩展信息，提交成功后无需另发应答。
  bool prepare_mark_me_dead(MonOpRequestRef op);

  // 过滤无效实例及没有容量状态变化的上报。
  bool preprocess_full(MonOpRequestRef op);
  // 将容量告警位变化合入增量，提案完成后向上报者回图。
  bool prepare_full(MonOpRequestRef op);

  // 在写入前检查启动实例、版本兼容性及是否允许上线。
  bool preprocess_boot(MonOpRequestRef op);
  // 若旧实例仍需下线则分轮处理，能上线时暂存地址、状态和元数据。
  bool prepare_boot(MonOpRequestRef op);
  // 按需记录启动事件，从启动者已持有版本的下一版开始补图。
  void _booted(MonOpRequestRef op, bool logit);

  // 同时参考当前和待提交的 up_thru，只允许向更大版本推进。
  void update_up_thru(int from, epoch_t up_thru);
  // 已满足请求的存活版本时可直接补图，省去重复提案。
  bool preprocess_alive(MonOpRequestRef op);
  // 用发送者持有的映射版本推进 up_thru，并登记提交后回图的回调。
  bool prepare_alive(MonOpRequestRef op);
  // 回调沿用原请求及其版本起点调用 send_latest。
  void _reply_map(MonOpRequestRef op, epoch_t e);

  // 核对临时映射报告来源和当前布局，过滤不再适用的更新。
  bool preprocess_pgtemp(MonOpRequestRef op);
  // 合入 PG 的临时服务集合并在提案完成后按上报版本回图。
  bool prepare_pgtemp(MonOpRequestRef op);

  // 检查创建完成消息的会话和执行权限。
  bool preprocess_pg_created(MonOpRequestRef op);
  // 复核在线实例及地址后，暂存已创建的 PG 供编码阶段移出创建队列。
  bool prepare_pg_created(MonOpRequestRef op);

  // 只接受与当前池末尾 PG 及待缩减目标相符的合并报告。
  bool preprocess_pg_ready_to_merge(MonOpRequestRef op);
  // 复查并发修改，就绪且允许时减少 PG 数，否则可撤回缩减请求。
  bool prepare_pg_ready_to_merge(MonOpRequestRef op);

  // 拒绝无权操作或池已不存在的停止合并请求。
  bool preprocess_pg_stop_merge(MonOpRequestRef op);
  // 对 Crimson 池取消在途缩减，并纠正仍要求继续缩小的目标值。
  bool prepare_pg_stop_merge(MonOpRequestRef op);

  // 核实源 PG 仍在迁移集合中且报告的目标池一致。
  bool preprocess_pg_migrated_pool(MonOpRequestRef op);
  // 从在迁集合移除已完成项，按并发额度补充下一批或结束整池迁移。
  bool prepare_pg_migrated_pool(MonOpRequestRef op);

  // 检查池是否允许删除，遇到仍被占用或受保护的池时返回错误。
  int _check_remove_pool(int64_t pool_id, const pg_pool_t &pool, std::ostream *ss);
  // 检查缓存层关系及 CephFS 占用，返回假且错误码为零表示关系已存在。
  bool _check_become_tier(
      int64_t tier_pool_id, const pg_pool_t *tier_pool,
      int64_t base_pool_id, const pg_pool_t *base_pool,
      int *err, std::ostream *ss) const;
  // 检查移除缓存层是否会中断 CephFS 的纠删码写入或丢下回写缓存。
  bool _check_remove_tier(
      int64_t base_pool_id, const pg_pool_t *base_pool, const pg_pool_t *tier_pool,
      int *err, std::ostream *ss) const;

  // 判断排除指定池后是否还会留下其他跨站点池。
  bool is_last_stretch_pool(int64_t pool);
  // a pool other than skip_pool that matches pred once the pending changes
  // are committed
  // 以合入增量后的池集合查找满足条件的其他池，跳过即将删除的项。
  std::optional<int64_t> other_pool(
    int64_t skip_pool,
    const std::function<bool(const pg_pool_t&)>& pred) const;
  // whether stretch mode is enabled, or enabled by the pending changes
  // 判断当前或本轮准备启用的 OSDMap 跨站点模式。
  bool stretch_mode_enabled_or_pending() const;
  // also true while only the MonMap is in stretch mode, as enable_stretch_mode
  // leaves a cluster with no pools until a pool has two zones
  // 同时考虑仅 MonMap 已启用、尚无双区池的阶段。
  bool cluster_stretch_mode_or_pending() const;
  // legacy individual stretch pools ('osd pool stretch set' while stretch
  // mode is off) and stretch mode cannot be combined
  // 阻止旧式单池跨站点配置与集群级模式混用。
  int check_no_legacy_individual_stretch_pools(int64_t skip_pool,
                                               std::ostream *ss) const;
  // 真删除时清理池的临时映射及覆盖规则，no_fake 禁止以改名模拟删除。
  int _prepare_remove_pool(int64_t pool, std::ostream *ss, bool no_fake);
  // 收集指向目标池的迁移源池，先逐一校验，再安排整条链的删除。
  int _prepare_remove_pool_chain(int64_t target_pool, std::ostream *ss,
				 bool no_fake);
  // 将池编号对应的新名称写入本轮映射变更。
  int _prepare_rename_pool(int64_t pool, std::string newname);

  // 权限不足时直接回复 -EPERM 并返回真，调用方应停止继续准备池操作。
  bool enforce_pool_op_caps(MonOpRequestRef op);
  // 在读阶段处理无权、重复或可直接应答的池请求。
  bool preprocess_pool_op (MonOpRequestRef op);
  // 同名池已存在时用当前版本直接返回建池成功。
  bool preprocess_pool_op_create (MonOpRequestRef op);
  // 建删池分别分派，迁移链上的快照操作转到维护快照序号的根源池。
  bool prepare_pool_op (MonOpRequestRef op);
  // 依赖未提交时等待重试，其他失败先清理本请求创建的资源，再挂接结果回调。
  bool prepare_pool_op_create (MonOpRequestRef op);
  // 准备删除迁移链及目标池，遇到 -EAGAIN 等提案后重试，其他结果交给池操作回调。
  bool prepare_pool_op_delete(MonOpRequestRef op);
  // 在候选 CRUSH 副本上改桶名，成功后才替换增量中的编码。
  int crush_rename_bucket(const std::string& srcname,
			  const std::string& dstname,
			  std::ostream *ss);
  // 识别已弃用的纠删码插件别名，提示对应的通用插件名。
  void check_legacy_ec_plugin(const std::string& plugin, 
			      const std::string& profile) const;
public:
  // 通过插件规范化纠删码参数，失败时向调用者说明不合法的配置。
  int normalize_profile(const std::string& profilename,
			ceph::ErasureCodeProfile &profile,
			bool force,
			std::ostream *ss);
private:
  // 为副本池准备命名规则，区分当前已存在和本轮正在创建的情况。
  int crush_rule_create_replica(const std::string &name,
                                const std::string &root,
                                int64_t num_zones,
                                int num_replica_per_zone,
                                const std::string &zone_failure_domain,
                                const std::string &osd_failure_domain,
                                const std::string &device_class,
                                bool force,
                                int *rule,
                                std::ostream *ss);
  // 在传入的拓扑副本中按区数、区内副本数和故障域添加副本规则。
  int add_replica_rule(CrushWrapper &crush,
                       const std::string &name,
                       const std::string &root,
                       int64_t num_zones,
                       int num_replica_per_zone,
                       const std::string &zone_failure_domain,
                       const std::string &osd_failure_domain,
                       const std::string &device_class,
                       bool force,
                       std::ostream *ss);
  // 依照纠删码配置和设备类别在候选拓扑中构造分片放置规则。
  int add_erasure_rule(CrushWrapper &crush,
                       const std::string &name,
                       int64_t num_zones,
                       const std::string &root,
                       const std::string &zone_failure_domain,
                       const std::string &osd_failure_domain,
                       const std::optional<std::string> &device_class,
                       const std::string &profile,
                       std::ostream *ss);
  // 迁移前检查名字冲突，将源池独占的规则和配置移名，为目标布局腾出名称。
  int prepare_pool_migration_names(int64_t source,
                                   const std::string &suffix,
                                   const std::string &target,
                                   const PoolCreateParams &params,
                                   const std::string &erasure_code_profile,
                                   const std::string &zone_failure_domain,
                                   const std::string &root,
                                   const std::string &osd_failure_domain,
                                   const std::string &device_class,
                                   bool copy_rule,
                                   int *crush_rule,
                                   std::ostream *ss);
  // 暂存迁移所需的纠删码配置改名，保留源池使用的配置内容。
  int prepare_pool_migration_profile_rename(
    int64_t source, const std::string &suffix,
    const std::map<std::string,std::string> &target_profile,
    std::ostream *ss);
  // 按迁移参数复制已有规则或为目标池生成相应类型的规则。
  int add_target_rule(CrushWrapper &crush,
                      const std::string &name,
                      int copy_from,
                      const PoolCreateParams &params,
                      const std::string &erasure_code_profile,
                      const std::string &zone_failure_domain,
                      const std::string &root,
                      const std::string &osd_failure_domain,
                      const std::string &device_class,
                      std::ostream *ss);
  // 生成池独享的纠删码配置，结合布局参数确定放置选项。
  int pool_own_profile(const std::string &pool,
                       const PoolCreateParams &params,
                       const std::string &root,
                       const std::string &osd_failure_domain,
                       const std::string &device_class,
                       std::map<std::string,std::string> *profile,
                       std::ostream *ss);
  // 对照已有池的类型、副本或纠删码参数和放置规则判断请求布局是否已满足。
  bool pool_has_layout(const pg_pool_t &p,
                       const std::string &pool,
                       const PoolCreateParams &params,
                       const cmdmap_t &args,
                       bool enable_ec_optimizations,
                       const std::string &zone_failure_domain,
                       const std::string &root,
                       const std::string &osd_failure_domain,
                       const std::string &device_class,
                       int64_t repl_size,
                       int replica);
  // 准备纠删码规则并返回编号，配置尚未就绪时须等后续提案。
  int crush_rule_create_erasure(const std::string &name,
                                int64_t num_zones,
                                const std::string &root,
                                const std::string &zone_failure_domain,
                                const std::string &osd_failure_domain,
                                const std::optional<std::string> &device_class,
                                const std::string &profile,
                                int *rule,
                                std::ostream *ss);
  // 规则正在创建或删除时返回 -EAGAIN，两张图都找不到才报不存在。
  int get_crush_rule(const std::string &rule_name,
		     int *crush_rule,
		     std::ostream *ss);
  // 从命名配置实例化纠删码插件，供后续查询分片及条带参数。
  int get_erasure_code(const std::string &erasure_code_profile,
		       ceph::ErasureCodeInterfaceRef *erasure_code,
		       std::ostream *ss) const;
  // 结合池类型和显式放置条件选用或创建规则，依赖未提交时要求重试。
  int prepare_pool_crush_rule(const unsigned pool_type,
                              const std::string &pool_name,
                              const std::string &erasure_code_profile,
                              const std::string &rule_name,
                              int64_t num_zones,
                              const std::string &root,
                              int num_replica_per_zone,
                              const std::string &zone_failure_domain,
                              const std::string &osd_failure_domain,
                              const std::optional<std::string> &device_class,
                              bool placement_given,
                              int *crush_rule,
                              std::ostream *ss);
  // 在指定池集合中查找引用该配置的纠删码池。
  bool erasure_code_profile_in_use(
    const mempool::osdmap::map<int64_t, pg_pool_t> &pools,
    const std::string &profile,
    std::ostream *ss);
  // 保留默认配置及合入增量后仍有其他池使用的配置。
  bool should_remove_ec_profile(const int64_t pool,
                                const std::string &profile,
                                std::ostream *ss);
  // 将命令中的配置参数解析到键值表，向调用方解释格式错误。
  int parse_erasure_code_profile(const std::vector<std::string> &erasure_code_profile,
				 std::map<std::string,std::string> *erasure_code_profile_map,
				 std::ostream *ss);
  // 排除当前池后再检查旧规则是否仍被引用，避免误删共享规则。
  void maybe_remove_unused_crush_rule(int64_t skip_pool, int old_rule_id);
  // 将本次新建的规则名记到原请求，供跨提案失败清理使用。
  void note_created_crush_rule(const std::string& name);
  // 记录本次请求创建的纠删码配置名，避免清理无关配置。
  void note_created_ec_profile(const std::string& name);
  // 失败时按请求记录检查并撤回无人使用的资源，返回是否产生清理变更。
  bool remove_what_failed_op_created(MonOpRequestRef op);
  // the command or pool operation being prepared
  // 让深层建池辅助函数能把新建资源登记到正在准备的请求上。
  MonOpRequestRef preparing_op;
  // 判断命名配置是否已列入待删除集合，防止新池引用即将消失的配置。
  bool erasure_code_profile_removal_pending(const std::string& name) const;
  // 按副本布局或插件分片数推导池大小和最低可用数量。
  int prepare_pool_size(const unsigned pool_type,
                        const std::string &erasure_code_profile,
                        uint8_t repl_size,
                        int &replica,
                        int64_t &num_zones,
                        unsigned *size, unsigned *min_size,
                        std::ostream *ss);
  // 根据池类型、纠删码分片和优化开关计算条带宽度，单位为字节。
  int prepare_pool_stripe_width(const unsigned pool_type,
                                const std::string &erasure_code_profile,
                                bool ec_optimized,
                                unsigned *stripe_width,
                                std::ostream *ss);
  // 统计给定 CRUSH 规则覆盖且处于 in 状态的 OSD 数量。
  uint32_t get_osd_num_by_crush(int crush_rule);
  // 估算规则下每个 OSD 承担的 PG 数，拒绝超出限制的变更。
  int check_pg_num(int64_t pool, int pg_num, int size, int crush_rule, std::ostream* ss);
  // 汇总容量目标、PG 数、放置和迁移约束，校验通过后将新池加入候选图。
  int prepare_new_pool(std::string& name,
                       int crush_rule,
                       const std::string &crush_rule_name,
                       unsigned pg_num, unsigned pgp_num,
                       unsigned pg_num_min,
                       unsigned pg_num_max,
                       uint64_t repl_size,
                       const uint64_t target_size_bytes,
                       const float target_size_ratio,
                       int64_t min_size,
                       const std::string &erasure_code_profile,
                       const std::string &root,
                       int64_t num_zones,
                       int replica,
                       int num_replica_per_zone,
                       const std::string &zone_failure_domain,
                       const std::string &osd_failure_domain,
                       const std::string &device_class,
                       bool placement_given,
                       const unsigned pool_type,
                       const uint64_t expected_num_objects,
                       FastReadType fast_read,
                       std::string pg_autoscale_mode,
                       bool bulk,
                       bool crimson,
                       bool force_create,
                       const std::optional<int64_t> source_pool_id,
                       bool enable_ec_optimizations,
                       std::ostream *ss,
                       const std::string& rule_defaults = {},
                       bool inherit_params = false);
  // 从池操作消息提取建池参数，补齐默认值后转交通用建池路径。
  int prepare_new_pool(MonOpRequestRef op);

  // 在待提交池副本上合入标志，保留本轮其他修改。
  void set_pool_flags(int64_t pool_id, uint64_t flags);
  // 只清除指定池标志，供解除配额限制等路径使用。
  void clear_pool_flags(int64_t pool_id, uint64_t flags);
  // 按管理器统计检查字节和对象数配额，返回是否需要提交状态变化。
  bool update_pools_status();

  // 池不存在即视为已删除，否则检查删除队列、清除区间及迁移链上的记录。
  bool _is_removed_snap(int64_t pool_id, snapid_t snapid);
  // 待删池直接视为已删除，还要检查本池和迁移目标池本轮新增的删除记录。
  bool _is_pending_removed_snap(int64_t pool_id, snapid_t snapid);

  // 按映射版本生成清除记录的键，供按版本范围读取。
  std::string make_purged_snap_epoch_key(epoch_t epoch);
  // 以池编号和快照编号定位池内清除区间。
  std::string make_purged_snap_key(int64_t pool, snapid_t snap);
  // 键取区间最后一个快照号，值保存左闭右开边界和清除版本。
  std::string make_purged_snap_key_value(int64_t pool, snapid_t snap, snapid_t num,
				    epoch_t epoch, ceph::buffer::list *v);

  // 管理器摘要可读且本轮未处理时，限量移出已完成清除的快照。
  bool try_prune_purged_snaps();
  // 查找覆盖指定快照的清除区间，命中时输出起点和不含在内的终点。
  int lookup_purged_snap(int64_t pool, snapid_t snap,
			 snapid_t *begin, snapid_t *end);

  // 将新清除区间与相邻记录合并，把索引修改写进同一事务。
  void insert_purged_snap_update(
    int64_t pool,
    snapid_t start, snapid_t end,
    epoch_t epoch,
    MonitorDBStore::TransactionRef t);

  // 在候选标志中置位，并等提交后向命令发起者确认。
  bool prepare_set_flag(MonOpRequestRef op, int flag);
  // 在候选标志中清位，避免提交前提前确认解除限制。
  bool prepare_unset_flag(MonOpRequestRef op, int flag);

  // 以原请求标识、业务结果、版本及可选数据构造池操作应答。
  void _pool_op_reply(MonOpRequestRef op,
                      int ret, epoch_t epoch, ceph::buffer::list *blp=NULL);

  // 启动变更等待提案结束，回调持有原请求以便补图或重试。
  struct C_Booted : public C_MonOp {
    // 借用负责接收本次启动的监视器服务。
    OSDMonitor *cmon;
    // 控制成功后是否记录启动事件，不影响补图。
    bool logit;
    // 基类保留启动请求，默认在成功时记录启动。
    C_Booted(OSDMonitor *cm, MonOpRequestRef op_, bool l=true) :
      C_MonOp(op_), cmon(cm), logit(l) {}
    // 按提案完成状态决定本次启动是否可以通知发送者。
    void _finish(int r) override {
      // 非负结果才可沿成功路径发送新图。
      if (r >= 0)
	// 从启动消息中读取对端已知版本，补发后续映射。
	cmon->_booted(op, logit);
      // 等待已取消时直接结束，不再重派。
      else if (r == -ECANCELED)
        return;
      // 暂时无法完成时保留原消息语义重新处理。
      else if (r == -EAGAIN)
        // 回到服务入口复查当前领导权及实例状态。
        cmon->dispatch(op);
      else
	// 其余结果违反回调约定，终止进程以暴露异常。
	ceph_abort_msg("bad C_Booted return value");
    }
  };

  // 保存请求方的版本起点，待提案完成后再选择应答映射。
  struct C_ReplyMap : public C_MonOp {
    // 借用原服务进行补图或重新分发。
    OSDMonitor *osdmon;
    // 回图起点来自原消息，可能早于本次提交的版本。
    epoch_t e;
    // 同时保存请求和起点，避免结束时用最新版本替代对端进度。
    C_ReplyMap(OSDMonitor *o, MonOpRequestRef op_, epoch_t ee)
      : C_MonOp(op_), osdmon(o), e(ee) {}
    // 将等待结果转换为补图、取消或重试。
    void _finish(int r) override {
      // 仅在等待成功后按原起点应答。
      if (r >= 0)
	// 由服务根据起点选择完整图或增量。
	osdmon->_reply_map(op, e);
      // 取消后不再发送原请求的映射。
      else if (r == -ECANCELED)
        return;
      // 可重试时不能假定原修改已生效。
      else if (r == -EAGAIN)
	// 重新分发以决定还需提案还是可直接补图。
	osdmon->dispatch(op);
      else
	// 未约定的错误不能当作可重试结果。
	ceph_abort_msg("bad C_ReplyMap return value");
    }    
  };
  // 将池操作的业务结果与异步提案的完成状态分别保存。
  struct C_PoolOp : public C_MonOp {
    // 由原服务构造应答或重新处理池操作。
    OSDMonitor *osdmon;
    // 业务返回码在准备阶段确定，不能用回调状态替代。
    int replyCode;
    // 记录应答携带的池操作版本。
    int epoch;
    // 保存可选返回数据，跨过调用方缓冲区的生命周期。
    ceph::buffer::list reply_data;
    // 原请求交由基类持有，另存业务码和版本供成功分支使用。
    C_PoolOp(OSDMonitor * osd, MonOpRequestRef op_, int rc, int e, ceph::buffer::list *rd=NULL) :
      C_MonOp(op_), osdmon(osd), replyCode(rc), epoch(e) {
      // 没有附加数据时保持空缓冲区。
      if (rd)
	// 复制缓冲区列表，回调无需再访问传入的指针。
	reply_data = *rd;
    }
    // 先判断等待是否成功，再决定能否使用暂存的业务结果。
    void _finish(int r) override {
      // 非负结果允许发送先前准备好的应答。
      if (r >= 0)
	// 连同原业务码和版本返回附加数据。
	osdmon->_pool_op_reply(op, replyCode, epoch, &reply_data);
      // 取消时丢弃本次暂存的应答。
      else if (r == -ECANCELED)
        return;
      // 暂时失败时原业务结果可能已经过时。
      else if (r == -EAGAIN)
	// 重新进入分派流程，按新图复核池操作。
	osdmon->dispatch(op);
      else
	// 不认识的完成状态触发中止，避免误报池操作成功。
	ceph_abort_msg("bad C_PoolOp return value");
    }
  };

  // 将单个快照编号并入对应池本轮新增的删除记录。
  void insert_new_removed_snap(int64_t pool, snapid_t s);
  // 过滤不再需要重复提交的快照删除请求。
  bool preprocess_remove_snaps(MonOpRequestRef op);
  // 把尚未登记的快照删除合入池变更及增量。
  bool prepare_remove_snaps(MonOpRequestRef op);

  // 按请求的版本区间读取已清除快照记录并直接回复。
  bool preprocess_get_purged_snaps(MonOpRequestRef op);

  // 按 OSD 编号加载持久化元数据，供判断存储后端能力。
  int load_metadata(int osd, std::map<std::string, std::string>& m,
		    std::ostream *err);
  void count_metadata(const std::string& field, ceph::Formatter *f);

  // 对端编码特性不同时重编码增量，连同内嵌的完整图和拓扑一起适配。
  void reencode_incremental_map(ceph::buffer::list& bl, uint64_t features);
  // 将完整图解码后按目标特性重新编码。
  void reencode_full_map(ceph::buffer::list& bl, uint64_t features);
public:
  void count_metadata(const std::string& field, std::map<std::string,int> *out);
  void get_versions(std::map<std::string, std::list<std::string>> &versions);
protected:
  // 从指定 OSD 的元数据中读取对象存储后端类型。
  int get_osd_objectstore_type(int osd, std::string *type);
  // 校验池当前使用的后端是否全部为 BlueStore，供选择受支持的池特性。
  bool is_pool_currently_all_bluestore(int64_t pool_id, const pg_pool_t &pool,
				       std::ostream *err);

  // when we last received PG stats from each osd and the osd's osd_beacon_report_interval
  // 每个 OSD 保存最近信标接收时刻和报告间隔秒数，未收到信标时可先从零间隔计时。
  std::map<int, std::pair<utime_t, int>> last_osd_report;
  // 记录在线 OSD 发信标时所持版本，限制历史裁剪不能越过其进度。
  /**
    * osd_epochs
    *
    * Records the MOSDBeacon::version (the osd epoch at which the OSD sent the
    * beacon) of the most recent beacon recevied from each currently up OSD.
    * Used in OSDMonitor::get_min_last_epoch_clean().
    * Down osds are trimmed upon commit of each map
    *  (OSDMonitor::update_from_paxos).
    *
    * TODO: use last_osd_report to store the osd report epochs, once we don't
    * need to upgrade from pre-luminous releases.
    */
  std::map<int,epoch_t> osd_epochs;
  // 单独跟踪各池 PG 的清洁进度，与 OSD 持图版本共同约束裁剪。
  LastEpochClean last_epoch_clean;
  // 信标无需应答，权限通过后即使内容未变也须交给领导者刷新计时。
  bool preprocess_beacon(MonOpRequestRef op);
  // 有效实例刷新本地计时与清洁进度，清除记录的巡检时间前进时才需提交。
  bool prepare_beacon(MonOpRequestRef op);
  // 将各池清洁版本下界与已记录的在线 OSD 版本取最小值。
  epoch_t get_min_last_epoch_clean() const;

  // 后台映射成功后由回调重建创建索引，再检查创建订阅。
  friend class C_UpdateCreatingPGs;
  // 按负责创建的主 OSD 和派发版本分组保存带分片号的 PG。
  std::map<int, std::map<epoch_t, std::set<spg_t>>> creating_pgs_by_osd_epoch;
  // 暂存已获创建确认的 PG，编码下一版创建状态时消费。
  std::vector<pg_t> pending_created_pgs;
  // the epoch when the pg mapping was calculated
  // 标记派发索引依据的映射版本，零表示尚未形成可用索引。
  epoch_t creating_pgs_epoch = 0;
  // 保存创建队列、创建中的 PG 和扫描进度，供换图后继续派发。
  creating_pgs_t creating_pgs;
  // 更新创建索引和按订阅读取索引共用此锁，避免读到换了一半的分组和版本。
  mutable std::mutex creating_pgs_lock;

  // 从创建状态副本出发，合入新图涉及的池变化及已确认的 PG。
  creating_pgs_t update_pending_pgs(const OSDMap::Incremental& inc,
				    const OSDMap& nextmap);
  // 跳过已创建、无有效规则、未变化或待删除的池，返回新排队的池数。
  unsigned scan_for_creating_pgs(
    const mempool::osdmap::map<int64_t,pg_pool_t>& pools,
    const mempool::osdmap::set<int64_t>& removed_pools,
    utime_t modified,
    const CrushWrapper& crush,
    creating_pgs_t* creating_pgs) const;
  // 声明父 PG 查询接口，创建消息的实际目标由映射索引确定。
  std::pair<int32_t, pg_t> get_parent_pg(pg_t pgid) const;
  // 用最新主 OSD 和分片重建索引，目标变化时更新派发版本。
  void update_creating_pgs();
  // 遍历 PG 创建订阅，把可用的新派发结果交给对应 OSD。
  void check_pg_creates_subs();
  // 索引版本不高于上次扫描版本或无消息时保留游标，发出后返回最后派发版本加一。
  epoch_t send_pg_creates(int osd, Connection *con, epoch_t next) const;

  // 复用空洞时通过指针返回编号且函数返回 -1，否则返回可扩展的新编号。
  int32_t _allocate_osd_id(int32_t* existing_id);

  // 以迟滞半衰期的四十八倍计算历史失效阈值，单位为秒。
  int get_grace_interval_threshold();
  // 距上次故障的秒数严格大于阈值才判定超期。
  bool grace_interval_threshold_exceeded(int last_failed);
  // 在候选扩展信息中重置迟滞概率和间隔，并记录本轮修改时刻。
  void set_default_laggy_params(int target_osd);

  // 从命令的 pgid 字段解析标识，格式错误返回 -EINVAL，当前图中不存在则返回 -ENOENT。
  int parse_pgid(const cmdmap_t& cmdmap, std::stringstream &ss,
		 pg_t &pgid, std::optional<std::string> pgidstr = std::nullopt);
public:
  // 绑定监视器和 Paxos，初始化映射缓存、并行计算器及配置观察者。
  OSDMonitor(CephContext *cct, Monitor &mn, Paxos &p, const std::string& service_name);

  // 周期调节缓存，领导者还要检查故障、自动移出和池状态并按需提议。
  void tick() override;  // check state, take actions

  // 可由当前图直接处理的命令在预处理阶段结束。
  bool preprocess_command(MonOpRequestRef op);
  // 解析写命令并检查会话，失败时不进入增量准备。
  bool prepare_command(MonOpRequestRef op);
  // 按命令前缀校验并暂存变更，区分直接返回、等依赖重试和提交后应答。
  bool prepare_command_impl(MonOpRequestRef op, const cmdmap_t& cmdmap);

  // UUID 已匹配时用正 EEXIST 表示可复用，编号冲突或本轮尚待确定时返回负错误码。
  int validate_osd_create(
      const int32_t id,
      const uuid_d& uuid,
      const bool check_osd_exists,
      int32_t* existing_id,
      std::stringstream& ss);
  // 检查指定编号和 UUID，拒绝通过普通创建路径复用已销毁的 OSD。
  int prepare_command_osd_create(
      const int32_t id,
      const uuid_d& uuid,
      int32_t* existing_id,
      std::stringstream& ss);
  // 为新实例分配或复用编号，将身份和设备类别等变更写入候选状态。
  void do_osd_create(const int32_t id, const uuid_d& uuid,
		     const std::string& device_class,
		     int32_t* new_id);
  // 协调 CRUSH 移除、实例销毁和编号删除，依赖服务暂不可写时等重试。
  int prepare_command_osd_purge(MonOpRequestRef op, int32_t id, std::stringstream& ss);
  // 联动认证及配置键清理，保留已销毁标志并由外层统一提议。
  int prepare_command_osd_destroy(MonOpRequestRef op, int32_t id, std::stringstream& ss);

  // 规则刚创建或仍在等待时转成 -EAGAIN，已存在的规则可直接沿用。
  int handle_crush_rule_creation_result(int err, const std::string& rule_name);

  // 只修改调用方的拓扑副本，可限定祖先范围或仅解除链接。
  int _prepare_command_osd_crush_remove(
      CrushWrapper &newcrush,
      int32_t id,
      int32_t ancestor,
      bool has_ancestor,
      bool unlink_only);
  // 用法定人数共同支持的特性重新编码已改好的 CRUSH 副本。
  void do_osd_crush_remove(CrushWrapper& newcrush);
  // 先尝试移除，成功后才把拓扑写入增量，失败原样返回错误。
  int prepare_command_osd_crush_remove(
      CrushWrapper &newcrush,
      int32_t id,
      int32_t ancestor,
      bool has_ancestor,
      bool unlink_only);
  // 在线实例返回 -EBUSY，离线实例安排清除状态、UUID 和元数据。
  int prepare_command_osd_remove(int32_t id);
  // 结合新实例参数和凭据协调编号创建及其他监视器服务的修改。
  int prepare_command_osd_new(
      MonOpRequestRef op,
      const cmdmap_t& cmdmap,
      const std::map<std::string,std::string>& secrets,
      std::stringstream &ss,
      ceph::Formatter *f);

  // 核验版本、插件能力及分片对齐等约束，已开启的纠删码优化不能再关闭。
  tl::expected<void, ErrorNMessage>
   enable_pool_ec_optimizations(pg_pool_t &pool, bool enable,
                                bool yes_i_really_mean_it);
  // 按版本及池类型启用客户端拆分读，纠删码池还要检查插件并补齐分片映射。
  void maybe_enable_pool_split_ops(pg_pool_t& p,
                                   ceph_release_t require_osd_release);
  // 校验池选项和值，再按属性选择对应的布局或状态更新路径。
  int prepare_command_pool_set(const cmdmap_t& cmdmap,
                               std::stringstream& ss);
  // 改变区数时同步调整放置规则、池大小和依赖原布局的映射。
  int prepare_command_pool_set_num_zones(const cmdmap_t& cmdmap,
                                         int64_t pool,
                                         const std::string& poolstr,
                                         int64_t n,
                                         const std::string& val,
                                         const std::string& interr,
                                         pg_pool_t& p,
                                         std::stringstream& ss);
  // 仅为已启用优化的纠删码池按新区数重算不可担任主分片的位置。
  // Recompute the shards of a FastEC pool that cannot become a primary, for
  // its num_zones.
  int update_nonprimary_shards(pg_pool_t& p, std::ostream *ss);
  // 汇集改变区数所需的放置条件，显式命令参数优先于原规则。
  // The placement of the rule that ceph osd pool set <pool> num_zones
  // generates for pool p: the command line's, else that of p's rule, with
  // dflt_zone_failure_domain as the zone type of a rule in one zone. Fails
  // if the rule's placement cannot be read and the command line does not
  // give it all.
  struct NumZonesPlacement {
    // 从此 CRUSH 根开始选择放置位置。
    std::string root;
    // 指定区对应的桶类型，用于分隔不同站点。
    std::string zone_failure_domain;
    // 指定区内选择 OSD 时需分散的故障域。
    std::string osd_failure_domain;
    // 空字符串表示不按设备类别筛选。
    std::string device_class;  // empty: none
  };
  // 用旧规则补全命令缺省项，无法还原且参数不全时拒绝生成新规则。
  static int num_zones_placement(const cmdmap_t& cmdmap,
                                 const CrushWrapper& crush,
                                 const pg_pool_t& p,
                                 const std::string& dflt_zone_failure_domain,
                                 NumZonesPlacement *placement,
                                 std::ostream *ss);
  // 按每区副本数准备跨区副本规则，供调整副本数和启用跨站点模式共用。
  // The rule <pool>-replica-<replica> of a replicated pool p over zones, as
  // its rule places it with replica copies in each zone. ceph osd pool set
  // <pool> replica generates it, and so does enable_stretch_mode, without a
  // rule of its own, for a pool that already has two zones.
  int prepare_replica_crush_rule(const std::string& poolstr,
                                 const pg_pool_t& p, int64_t replica,
                                 int *crush_rule, std::ostream *ss);
  // 按目标区数和解析出的放置条件选择或生成新规则。
  int prepare_num_zones_crush_rule(const cmdmap_t& cmdmap,
                                   const std::string& poolstr,
                                   int64_t n,
                                   const pg_pool_t& p,
                                   int *crush_rule,
                                   std::ostream *ss);
  // 校验每区副本数并同步更新池大小及规则，强制选项由调用方传入。
  int prepare_command_pool_set_replica(int64_t pool,
                                       const std::string& poolstr,
                                       int64_t n,
                                       const std::string& val,
                                       const std::string& interr,
                                       pg_pool_t& p,
                                       std::stringstream& ss,
                                       bool force);

  // 在写阶段将应用启用、禁用或元数据修改合入池副本。
  int prepare_command_pool_application(const std::string &prefix,
                                       const cmdmap_t& cmdmap,
                                       std::stringstream& ss);
  // 预检查应用操作并输出是否确需修改，供只读阶段决定能否结束请求。
  int preprocess_command_pool_application(const std::string &prefix,
                                          const cmdmap_t& cmdmap,
                                          std::stringstream& ss,
                                          bool *modified);
  // 为单池设置跨站点对等约束，校验副本总数及最低可用数量。
  int prepare_command_pool_stretch_set(const cmdmap_t& cmdmap,
                               std::stringstream& ss);
  // 解除单池跨站点设置前确认目标布局对该池类型有效。
  int prepare_command_pool_stretch_unset(const cmdmap_t& cmdmap,
                                std::stringstream& ss);
  // 预检查与写阶段共用参数校验，只有准备阶段才实际写入变更。
  int _command_pool_application(const std::string &prefix,
				const cmdmap_t& cmdmap,
				std::stringstream& ss,
				bool *modified,
				bool preparing);

  // 新领导者先等待超时窗口，再以配置超时与两倍信标间隔的较大值判定失联。
  bool handle_osd_timeouts(const utime_t &now,
			   std::map<int, std::pair<utime_t, int>> &last_osd_report);

  // 起点为零时发最新完整图，非零时请求从指定版本开始补图。
  void send_latest(MonOpRequestRef op, epoch_t start=0);
  // 直接进入增量发送路径，零起点也交由会话进度和裁剪边界处理。
  void send_latest_now_nodelete(MonOpRequestRef op, epoch_t start=0) {
    // 先在原请求上标记发送阶段，后续仍使用同一个请求上下文。
    op->mark_osdmon_event(__func__);
    // 保留原请求作为应答上下文，必要时交由代理监视器发送。
    send_incremental(op, start);
  }

  // 未指定接收端特性时按法定人数的连接特性读取增量。
  int get_version(version_t ver, ceph::buffer::list& bl) override;
  // 以版本和影响编码的特性位查增量缓存，未命中则读库并按需转码。
  int get_version(version_t ver, uint64_t feature, ceph::buffer::list& bl);

  // 完整图缓存未命中时读库，仅在记录不存在时尝试从固定点重建。
  int get_version_full(version_t ver, uint64_t feature, ceph::buffer::list& bl);
  // 用监视器法定人数的特性取得本地所需的完整图。
  int get_version_full(version_t ver, ceph::buffer::list& bl) override;
  // 调用方须确保该版增量存在且非空，读取后解码为可应用的增量对象。
  int get_inc(version_t ver, OSDMap::Incremental& inc);
  // 没有适用固定点时返回 -ENOENT，否则可从更近的缓存完整图开始逐版重放。
  int get_full_from_pinned_map(version_t ver, ceph::buffer::list& bl);

  // 将一组地址及绝对到期时间登记到同一增量，返回预期生效版本。
  epoch_t blocklist(const entity_addrvec_t& av, utime_t until);
  // 根据集群最低 OSD 版本规范化单个地址的协议类型，再暂存封禁。
  epoch_t blocklist(entity_addr_t a, utime_t until);

  void dump_info(ceph::Formatter *f);
  int dump_osd_metadata(int osd, ceph::Formatter *f, std::ostream *err);
  void print_nodes(ceph::Formatter *f);

  // 游标超过当前版本时等待，否则零取最新完整图，正数补增量，再移除一次性订阅或推进到当前版本加一。
  void check_osdmap_sub(Subscription *sub);
  // 仅向在线 OSD 派发 PG 创建消息，按实际发送结果更新订阅游标。
  void check_pg_creates_sub(Subscription *sub);

  // 在候选池上登记应用及可选键值，供建池和应用命令共用。
  void do_application_enable(int64_t pool_id, const std::string &app_name,
			     const std::string &app_key="",
			     const std::string &app_value="",
			     bool force=false);
  // 在本轮池副本上设置指定选项，避免直接修改当前图。
  void do_set_pool_opt(int64_t pool_id, pool_opts_t::key_t opt,
		       pool_opts_t::value_t);

  // 待删除优先判为不存在，其次检查本轮新池和当前图。
  bool have_pg_pool(int64_t pool);
  // 只读访问优先取候选池，否则要求当前池存在。
  const pg_pool_t &get_pg_pool(int64_t pool) const;
  // 可写访问会复制或新建候选池并撤销待删除标记，不能用来探测存在性。
  pg_pool_t &get_pg_pool(int64_t pool);

  // 以已提交标志为判断依据，将缺少的标志加入本轮候选值。
  void add_flag(int flag) {
    // 当前图已置位时跳过，即使同一轮曾准备清除此位。
    if (!(osdmap.flags & flag)) {
      // 负值表示本轮尚未准备完整的标志集合。
      if (pending_inc.new_flags < 0)
	// 首次修改从当前图复制全部标志，保留无关位。
	pending_inc.new_flags = osdmap.flags;
      // 在已有候选值上置位，保留本轮其他改动。
      pending_inc.new_flags |= flag;
    }
  }

  // 只对当前图已设置的标志安排清除。
  void remove_flag(int flag) {
    // 当前图未置位时不会抵消本轮刚新增的标志。
    if(osdmap.flags & flag) {
      // 已有候选标志时复用它，避免覆盖本轮其他变化。
      if (pending_inc.new_flags < 0)
	// 初次清位前先取得当前图的完整标志集合。
	pending_inc.new_flags = osdmap.flags;
      // 仅清除掩码选中的位。
      pending_inc.new_flags &= ~flag;
    }
  }
  // 已有恢复优先级超界时按正负范围分别缩放到允许区间。
  void convert_pool_priorities(void);
  // 预检候选池并收集可切换的池副本，供后续提交阶段使用。
  /**
   * Find the pools which are requested to be put into stretch mode,
   * validate that they are allowed to be in stretch mode (eg, are replicated)
   * and place copies of them in the pools set.
   * This does not make any changes to the pools or state; it's just
   * a safety-check-and-collect function.
   */
  void try_enable_stretch_mode_pools(std::stringstream& ss, bool *okay,
				     int *errcode,
				     std::set<pg_pool_t*>* pools,
				     const std::string& new_crush_rule);

  // 基于给定池集合和拓扑验证跨站点规则，不依赖监视器的写入状态。
  /**
   * Static helper for validating pools for stretch mode.
   * Extracted for testability - can be called from unit tests.
   * @param crush: CrushWrapper to validate rule against
   * @param pool_names: Map of pool IDs to names (for error messages)
   * @param pools: Map of pool IDs to pool objects to validate
   * @param ss: stringstream for error messages
   * @param okay: Set to true if validation passes
   * @param errcode: Set to error code if validation fails
   * @param new_crush_rule: Name of the CRUSH rule to validate
   */
  static void validate_stretch_mode_pools(
      const CrushWrapper& crush,
      const mempool::osdmap::map<int64_t, std::string>& pool_names,
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      std::stringstream& ss,
      bool *okay,
      int *errcode,
      const std::string& new_crush_rule);
  // 与 MonMap 的启用流程配合，先验证分区和规则，提交阶段才写入候选状态。
  /**
   * Check validity of inputs and OSD/CRUSH state to
   * engage stretch mode. Designed to be used with
   * MonmapMonitor::try_enable_stretch_mode() where we call both twice,
   * first with commit=false to validate.
   * @param ss: a stringstream to write errors into
   * @param okay: Filled to true if okay, false if validation fails
   * @param errcode: filled with -errno if there's a problem
   * @param commit: true if we should commit the change, false if just testing
   * @param dividing_bucket: the bucket type (eg 'dc') that divides the cluster
   * @param bucket_count: The number of buckets required in peering.
   *  Currently must be 2.
   * @param pools: The pg_pool_ts which are being set to stretch mode (obtained
   *   from try_enable_stretch_mode_pools()).
   * @param new_crush_rule: The crush rule to set the pools to.
   */
  void try_enable_stretch_mode(std::stringstream& ss, bool *okay,
			       int *errcode, bool commit,
			       const std::string& dividing_bucket,
			       uint32_t bucket_count,
			       const std::set<pg_pool_t*>& pools,
			       const std::string& new_crush_rule,
                               CrushWrapper& crush,
                               bool legacy);

  // 从规则选取的根展开到指定分隔层，收集实际覆盖的站点。
  static void extract_sites_from_crush_rule(CrushWrapper& crush, std::set<int> &rule_sites, const std::set<int> &rule_roots, int dividing_id);

  // 检查新池规则选出的站点和故障域能否与已有跨站点布局共存。
  /**
   * Validate that a CRUSH rule is compatible with stretch mode.
   * Checks that the rule's take roots map to the expected 2 sites.
   * @param crush_rule The CRUSH rule ID to validate
   * @param zone_failure_domain Failure domain that the pools stretch across
   * @param ss Output stream for error messages
   * @return 0 on success, negative error code on failure
   */
  static int validate_stretch_mode_new_pool(CrushWrapper& crush, int crush_rule, int stretch_bucket_count, int stretch_mode_bucket,
    const mempool::osdmap::map<int64_t, pg_pool_t>& pools, const std::string& zone_failure_domain, std::ostream *ss);
  // 池大小变化时清除临时映射，扩容时撤销整组指定映射，缩容时截短过长的列表。
  // The pg_temp, primary_temp and pg_upmap of a pool whose size changes
  // from old_size to new_size, in the pending update inc
  static void clear_pool_mappings_of_size(const OSDMap& osdmap,
                                          OSDMap::Incremental& inc,
                                          int64_t pool, unsigned old_size,
                                          unsigned new_size);
  // 对照本轮变更后留下的其他池验证加入条件，排除待加入的池本身。
  // validate_stretch_mode_new_pool() for a pool joining stretch mode, which
  // may be entered in the pending update, against the pools it leaves; the
  // joining pool, if it exists, is not compared with itself
  int validate_joining_pool(CrushWrapper& crush, int crush_rule,
                            const std::string& zone_failure_domain,
                            int64_t pool, std::ostream *ss) const;
  // 检查监视器能否按相同区域划分并选用合适的仲裁监视器。
  // Whether the Monitors can divide the cluster by zone for a pool that puts
  // it in stretch mode: with the tiebreaker they would choose, or with theirs
  // while only the MonMap is in stretch mode, as enable_stretch_mode leaves a
  // cluster with no pools
  int validate_monitor_stretch(const std::string& zone,
                               const CrushWrapper& crush, std::ostream *ss);

  // 定义按池配置区数的升级门槛，跨过该版本的提案负责设置映射标志。
  // The release that ships per-pool num_zones. The update that raises
  // require_osd_release to it sets the OSDMap flag stretch_zones; until
  // then the monitors keep the behavior of earlier releases.
  static constexpr ceph_release_t NUM_ZONES_RELEASE = ceph_release_t::vampire;
  // 对外判断按池分区功能是否可用时只看已应用的映射。
  bool num_zones_supported() const {
    // 以 stretch_zones 标志为准，不提前采用待提交的最低版本。
    return osdmap.stretch_zones();
  }
  // the pending update commits the upgrade
  // 识别本轮首次跨过版本门槛的情形，供编码阶段执行一次性转换。
  bool num_zones_commit_pending() const {
    // 要求功能尚未生效，且旧版本低于门槛而候选版本已达到门槛。
    return !num_zones_supported() &&
           osdmap.require_osd_release < NUM_ZONES_RELEASE &&
           pending_inc.new_require_osd_release >= NUM_ZONES_RELEASE;
  }
  // 按给定版本和分区语义检查 OSD 特性，返回空串表示允许加入。
  // Why an OSD with these features cannot join a cluster at release, with
  // the upgrade to pools over zones committed if stretch_zones: it would
  // judge the osdmaps by the rules of an earlier release. Empty if it can.
  static std::string why_osd_cannot_join(uint64_t features,
                                         ceph_release_t release,
                                         bool stretch_zones);
  // 默认按当前图检查，指定 pending 时也考虑本轮升级后的准入要求。
  // the same at the committed osdmap, or with the pending update applied
  std::string why_osd_cannot_join(uint64_t features,
                                  bool pending = false) const;
  // 为无法按新规则加入的在线实例安排下线。
  void mark_down_osds_that_cannot_join(ceph_release_t release,
                                       bool stretch_zones);
  // 构造建池校验所需的集群视图，返回值借用传入的 CRUSH 对象。
  // What check_pool_params() needs from this cluster, with crush as its
  // CRUSH map. crush must outlive the result.
  PoolCreateCluster pool_create_cluster(CrushWrapper& crush);
  // 对照候选拓扑确认原规则名称和编号是否仍匹配。
  bool crush_rule_removal_pending(const std::string& rule_name, int rule_id);

  // 检查规则是否按目标区数均分给定大小的池，布局不符返回 -EINVAL。
  // -EINVAL unless rule places a pool over zones in num_zones buckets of the
  // zone type, with its share of size in each.
  int check_rule_places_pool(int rule, unsigned pool_type, int64_t num_zones,
                             const std::string& zone_failure_domain,
                             unsigned size, std::ostream *ss);
  // 按池类型和跨区放置条件筛选规则，非零区内数量还要求逐区匹配。
  // Whether a rule can serve a new pool: a rule of the pool's type that, for
  // more than one zone, divides the cluster as the pool's zones would.
  // A zone_size other than 0 is the number of items each zone must get.
  static bool crush_rule_suits_pool(
      CrushWrapper& crush,
      int64_t rule,
      int pool_type,
      int64_t num_zones,
      const std::string& zone_failure_domain,
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      unsigned zone_size = 0);

  // 求规则在每个区放置的条目数，各区不等时返回 -1。
  // The number of items a rule places in each bucket of zone_type for a
  // pool of the given size, or -1 if the zones do not all get the same.
  static int rule_items_per_zone(
      const CrushWrapper& crush,
      int rule,
      int zone_type,
      unsigned size);

  // 说明为何当前命令必须等按池分区的升级提交后再执行。
  // The reason why a command waits for the upgrade to be committed.
  static std::string num_zones_upgrade_hint();

  // 生成后续建池使用的区数、区内副本数和可选区故障域默认值。
  // The pool creation defaults that the stretch mode commands write: the
  // zone count and replicas per zone, and the zone failure domain unless it
  // is empty.
  static std::map<std::string, std::string> stretch_pool_defaults(
      int num_zones, int replica, const std::string& zone_failure_domain);

  // 升级时从旧集群级模式推导建池默认值，未启用时不生成。
  // The pool creation defaults that global stretch mode of an earlier
  // release becomes when the upgrade is committed; none without stretch mode.
  static std::map<std::string, std::string> stretch_mode_defaults_at_commit(
      bool stretch_mode_enabled,
      const CrushWrapper& crush,
      int stretch_mode_bucket,
      uint64_t stretch_pool_size);

  // 在服务可写时更新默认纠删码配置并直接发起提案。
  // Set the default EC profile, the template of generated profiles, and
  // propose it.
  void propose_default_profile(
      const std::map<std::string, std::string>& profile);

  // 通过插件取得数据分片数和校验分片数，供校验池大小。
  // The data and coding chunk counts of profile's plugin.
  int profile_chunk_counts(const std::map<std::string, std::string>& profile,
                           unsigned *k, unsigned *m, std::ostream *ss) const;

  // 优先使用基础名，冲突时选择首个空闲或配置内容相同的编号名称。
  // The name for a pool's own copy of a profile with these contents: base,
  // else the first base-<n>, that lookup finds free or holding the same
  // contents.
  static std::string profile_copy_name(
      const std::string& base,
      const std::map<std::string, std::string>& contents,
      const std::function<const std::map<std::string, std::string>*(
        const std::string&)>& lookup);

  // 升级时把引用默认配置的纠删码池改为使用各自的配置副本。
  // At the upgrade commit: every EC pool that refers to the default profile
  // gets a verbatim copy of its own, in the pending OSDMap.
  void copy_default_profile_to_pools();

  // 区分启用和关闭集群级跨站点模式时各池需要的布局变化。
  // What ceph mon enable_stretch_mode or disable_stretch_mode does to a pool.
  enum class StretchModeChange {
    // 把单区池改为双区放置。
    STRETCH,    // num_zones 1 to 2
    // 保留双区布局，仅调整每区副本数。
    REPLICA,    // stays at num_zones 2 with a new replica count
    // 将跨区池恢复为单区放置。
    UNSTRETCH,  // num_zones 2 to 1
  };
  // 启用时双区副本池每区使用两个副本。
  static constexpr int STRETCH_MODE_REPLICA = 2;
  // 回到单区时使用三个本地副本。
  static constexpr int LOCAL_REPLICA = 3;

  // 按池编号生成变更计划，已符合目标布局的池不重复调整。
  static std::map<int64_t, StretchModeChange> plan_stretch_mode_changes(
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools, bool enable);

  // 先用拓扑和池信息验证启用条件，避免生成无法使用的跨区布局。
  // The checks of ceph mon enable_stretch_mode that need no cluster state
  // other than the CRUSH map and the pools.
  static int validate_enable_stretch_mode(
      CrushWrapper& crush,
      const mempool::osdmap::map<int64_t, std::string>& pool_names,
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      const std::string& new_crush_rule,
      const std::string& dividing_bucket,
      std::ostream *ss);

  // 关闭前核验恢复状态以及回到单区所需的规则。
  // The checks of ceph mon disable_stretch_mode that need no cluster state
  // other than the CRUSH map, the pools and whether stretch mode recovers.
  static int validate_disable_stretch_mode(
      const CrushWrapper& crush,
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      const std::string& crush_rule,
      bool recovering,
      std::ostream *ss);

  // 旧式单池命令的最小副本数按全池计，必须介于一和池大小之间。
  // ceph osd pool stretch set takes min_size as a total over all copies, as
  // earlier releases do, from 1 to size; 0 or a negative error.
  static int stretch_set_min_size(int64_t min_size, int64_t size,
                                  std::ostream *ss);

  // 多区纠删码池不支持此解除操作，单区池还要核对总分片数及可用下限。
  // Whether ceph osd pool stretch unset may clear the stretch values of an
  // EC pool with k data chunks and k_plus_m chunks, giving it size and
  // min_size.
  static int check_stretch_unset_ec(const std::string& pool_name,
                                    int num_zones, int k, int k_plus_m,
                                    int64_t size, int64_t min_size,
                                    std::ostream *ss);

  // 升级后逐池启用跨区布局并调整建池默认值，新建规则须先提交再重试。
  // ceph mon enable_stretch_mode and disable_stretch_mode once the upgrade
  // is committed: change every pool as ceph osd pool set num_zones does and
  // set the pool creation defaults. -EAGAIN when CRUSH rules were created
  // and the command must be retried once they are committed.
  int enable_stretch_mode(std::ostream& ss,
                          const std::string& tiebreaker_mon,
                          const std::string& dividing_bucket,
                          const std::string& new_crush_rule);
  // 将多区池改回单区并调整默认值，依赖的规则未提交时等待重试。
  int disable_stretch_mode(std::ostream& ss, const std::string& crush_rule);

  // 旧路径关闭集群级跨站点模式时恢复池参数并清除映射中的模式状态。
  /**
  *
  * Set all stretch mode values of all pools back to pre-stretch mode values.
  * Set all stretch mode values of OSDMap back to pre-stretch mode values.
  * If crush_rule is not empty, set the crush rule to that value, else use
  * the default replicated crush rule.
  * @param ss: a stringstream to write errors into
  * @param errcode: filled with -errno if there's a problem
  * @param crush_rule: the crush rule that will used after disabling stretch mode
  */
  void try_disable_stretch_mode(std::stringstream& ss,
          bool *okay,
          int *errcode,
          const std::string& crush_rule);
  // 仅当失联监视器所在的 CRUSH 子树内 OSD 也全部下线时，才将该区计入故障集合。
  /**
   * Check the input dead_buckets mapping (buckets->dead monitors) to see
   * if the OSDs are also down. If so, fill in really_down_buckets and
   * really_down_mons and return true; else return false.
   */
  bool check_for_dead_crush_zones(const std::map<std::string,std::set<std::string>>& dead_buckets,
				  std::set<int> *really_down_buckets,
				  std::set<std::string> *really_down_mons);
  // 只剩一个存活区时将其设为对等协商必需成员，随降级状态一起提议。
  /**
   * Set degraded mode in the OSDMap, adding the given dead buckets to the dead set
   * and using the live_zones (should presently be size 1)
   */
  void trigger_degraded_stretch_mode(const std::set<int>& dead_buckets,
				     const std::set<std::string>& live_zones);
  // 进入降级状态时清零恢复计时，防止沿用上次恢复窗口。
  /**
   * This is just to maintain stretch_recovery_triggered; below
   */
  void set_degraded_stretch_mode();
  // 保留降级信息并提议进入恢复期，通知受影响的池重新发送操作。
  /**
   * Set recovery stretch mode in the OSDMap, resetting pool size back to normal
   */
  void trigger_recovery_stretch_mode();
  // 首次观察到恢复状态时记录本地时间，重复通知不延后起点。
  /**
   * This is just to maintain stretch_recovery_triggered; below
   */
  void set_recovery_stretch_mode();
  // 进入健康状态后清零恢复计时，停止按摘要尝试退出恢复。
  /**
   * This is just to maintain stretch_recovery_triggered; below
   */
  void set_healthy_stretch_mode();
  // 收到新 PG 摘要时仅在恢复计时已启动的情况下检查是否可以退出。
  /**
   * Tells the OSD there's a new pg digest, in case it's interested.
   * (It's interested when in recovering stretch mode.)
   */
  void notify_new_pg_digest();
  // 领导者须先确认模式和服务可读性，强制退出可跳过等待时长及 PG 状态检查。
  /**
   * Check if we can exit recovery stretch mode and go back to normal.
   * @param force If true, we will force the exit through once it is legal,
   * without regard to the reported PG status.
   */
  void try_end_recovery_stretch_mode(bool force);
  // 提议清除降级和恢复状态，恢复正常的对等协商约束。
  /**
   * Sets the osdmap and pg_pool_t values back to healthy stretch mode status.
   */
  void trigger_healthy_stretch_mode();
  // 同时覆盖候选池和未改动的现有池，排除待删除项，并按本轮版本要求操作重发。
  /**
   * Update each pool that is stretched once inc is applied, including
   * pools that inc creates or changes, for a stretch mode transition:
   * force an op resend and, if bucket_count is non-zero, set the peering
   * bucket count and mandatory member. A pool of one zone, whose min_size
   * counts all its copies as in earlier releases, also has min_size halved
   * when a zone is lost and set to mon_stretch_pool_min_size once healthy,
   * as earlier releases did.
   */
  static void apply_stretch_transition_to_pools(
      const mempool::osdmap::map<int64_t, pg_pool_t>& pools,
      OSDMap::Incremental& inc,
      uint32_t bucket_count = 0,
      int mandatory_member = CRUSH_ITEM_NONE);
  // 升级时将满足均分条件的旧池转成双区布局，按区换算最低副本数并保留降级约束。
  /**
   * In the update that commits the upgrade, with tmp the OSDMap once inc
   * is applied: give each pool of global stretch mode that has its copies
   * evenly in its two zones two zones and min_size per zone, and force an
   * op resend on every stretch pool, as the peering rules change.
   */
  static void convert_stretch_pools_at_commit(
      const OSDMap& tmp,
      OSDMap::Incremental& inc,
      unsigned stretch_pool_min_size);
  // 只有全局模式下满足双区分隔条件且规则均分副本的旧单区副本池才转换。
  // Whether convert_stretch_pools_at_commit() gives pool p two zones
  static bool converts_at_commit(const OSDMap& osdmap, const pg_pool_t& p);
  // 识别升级时无法转换或升级后仍保留单区语义的全局跨站点池。
  // Whether p is a pool of global stretch mode that keeps one zone at the
  // commit, or kept it
  static bool keeps_one_zone(const OSDMap& osdmap, const pg_pool_t& p);
  // 若关闭后会遗留仍受跨站点约束的单区池，则拒绝关闭。
  // Refuse disable_stretch_mode while a pool kept one zone at the commit,
  // as the disable would leave it stretched
  static int check_disable_leaves_no_stretch_pool(const OSDMap& osdmap,
                                                  std::ostream *ss);
  /**
   * Warn about the pools of global stretch mode that keep one zone at the
   * commit: before it, while they can still be changed, and after it, until
   * they are given two zones.
   */
  static void check_unconverted_stretch_pools(const OSDMap& osdmap,
                                              health_check_map_t* checks);
  // 按跨站点副本池使用频率推选规则，无法选出时返回负错误码。
  /**
   * Obtain the crush rule being used for stretch pools.
   * Note that right now this is heuristic and simply selects the
   * most-used rule on replicated stretch pools.
   * @return the crush rule ID, or a negative errno
   */
  int get_replicated_stretch_crush_rule();
private:
  // 记录本地进入恢复期的时刻，零表示当前没有运行中的恢复计时。
  utime_t stretch_recovery_triggered; // what time we committed a switch to recovery mode
};

#endif
