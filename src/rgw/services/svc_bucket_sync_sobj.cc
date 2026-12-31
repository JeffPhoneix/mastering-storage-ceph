#include "svc_bucket_sync_sobj.h"
#include "svc_zone.h"
#include "svc_sys_obj_cache.h"
#include "svc_bucket_sobj.h"

#include "rgw_bucket_sync.h"
#include "rgw_zone.h"
#include "rgw_sync_policy.h"

#include "include/container_ios.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 同一个桶的入向提示与出向提示使用不同的系统对象前缀。
static string bucket_sync_sources_oid_prefix = "bucket.sync-source-hints";
// 目标索引用于从源桶反查可能接收变化的桶。
static string bucket_sync_targets_oid_prefix = "bucket.sync-target-hints";

// 以声明策略的桶实例为信息来源，维护两端可查询的关系索引。
class RGWSI_Bucket_Sync_SObj_HintIndexManager {
  // 从区域服务取得的网关上下文随管理器保留。
  CephContext *cct;

  // 这里的依赖均由服务框架持有。
  struct {
    // 提供保存提示对象的日志池。
    RGWSI_Zone *zone;
    // 负责按对象版本读写提示内容。
    RGWSI_SysObj *sysobj;
  } svc;

public:
  // 构造时绑定对象寻址与持久化所需的服务。
  RGWSI_Bucket_Sync_SObj_HintIndexManager(RGWSI_Zone *_zone_svc,
                                          RGWSI_SysObj *_sysobj_svc) {
    // 两个方向的索引共用同一区域和对象服务。
    svc.zone = _zone_svc;
    svc.sysobj = _sysobj_svc;

    // 复用区域所属上下文。
    cct = svc.zone->ctx();
  }

  // 按桶名定位列举候选来源的对象。
  rgw_raw_obj get_sources_obj(const rgw_bucket& bucket) const;
  // 按桶名定位列举候选去向的对象。
  rgw_raw_obj get_dests_obj(const rgw_bucket& bucket) const;

  // 接受当前关系集合和撤销列表，分别更新本桶与对端。
  template <typename C1, typename C2>
  int update_hints(const DoutPrefixProvider *dpp, 
                   const RGWBucketInfo& bucket_info,
                   C1& added_dests,
                   C2& removed_dests,
                   C1& added_sources,
                   C2& removed_sources,
                   optional_yield y);
};

// 此时尚未装配桶服务，缓存留到启动阶段建立。
RGWSI_Bucket_Sync_SObj::RGWSI_Bucket_Sync_SObj(CephContext *cct) : RGWSI_Bucket_Sync(cct) {
}
// 依靠成员的独占指针回收缓存与索引管理器。
RGWSI_Bucket_Sync_SObj::~RGWSI_Bucket_Sync_SObj() {
}

// 连接策略解析、实例读取和提示持久化所需的服务。
void RGWSI_Bucket_Sync_SObj::init(RGWSI_Zone *_zone_svc,
                                  RGWSI_SysObj *_sysobj_svc,
                                  RGWSI_SysObj_Cache *_cache_svc,
                                  RGWSI_Bucket_SObj *bucket_sobj_svc)
{
  // 保存借用的服务指针，递归查询时仍使用同一组依赖。
  svc.zone = _zone_svc;
  svc.sysobj = _sysobj_svc;
  svc.cache = _cache_svc;
  svc.bucket_sobj = bucket_sobj_svc;

  // 由当前服务独占管理器，后者只需区域和系统对象访问能力。
  hint_index_mgr.reset(new RGWSI_Bucket_Sync_SObj_HintIndexManager(svc.zone, svc.sysobj));
}

// 在底层缓存可用后创建派生的策略缓存。
int RGWSI_Bucket_Sync_SObj::do_start(optional_yield, const DoutPrefixProvider *dpp)
{
  // 缓存项保存共享处理器，供后续同键查询复用。
  sync_policy_cache.reset(new RGWChainedCacheImpl<bucket_sync_policy_cache_entry>);
  // 注册失效关联，使实例缓存变化能淘汰旧策略。
  sync_policy_cache->init(svc.cache);

  return 0;
}

// 先把提示桶解析为具体实例，再展开所有可能的区域端点。
void RGWSI_Bucket_Sync_SObj::get_hint_entities(const std::set<rgw_zone_id>& zones,
                                               const std::set<rgw_bucket>& buckets,
                                               std::set<rgw_sync_bucket_entity> *hint_entities,
                                               optional_yield y, const DoutPrefixProvider *dpp)
{
  vector<rgw_bucket> hint_buckets;

  // 按候选桶数预留空间，区域组合不会触发重复读桶。
  hint_buckets.reserve(buckets.size());

  // 每个候选只读取一次，多个区域共享解析结果。
  for (auto& b : buckets) {
    RGWBucketInfo hint_bucket_info;
    // 用实际桶信息补齐提示中可能缺失的实例号。
    int ret = svc.bucket_sobj->read_bucket_info(b, &hint_bucket_info,
                                                nullptr, nullptr, boost::none,
                                                y, dpp);
    // 提示可能已经过期，单个桶不可读不阻断其他候选。
    if (ret < 0) {
      ldpp_dout(dpp, 20) << "could not init bucket info for hint bucket=" << b << " ... skipping" << dendl;
      continue;
    }

    // 仅保留后续构造端点需要的桶标识。
    hint_buckets.emplace_back(std::move(hint_bucket_info.bucket));
  }

  // 遍历策略允许的区域，任一集合为空都不会产生端点。
  for (auto& zone : zones) {
    // 将每个可读实例与当前区域组合。
    for (auto& b : hint_buckets) {
      // 集合自动合并从两个方向重复发现的实体。
      hint_entities->insert(rgw_sync_bucket_entity(zone, b));
    }
  }
}

// 由对端规则验证候选关系，转换为当前桶视角的同步管道。
int RGWSI_Bucket_Sync_SObj::resolve_policy_hints(rgw_sync_bucket_entity& self_entity,
                                                 RGWBucketSyncPolicyHandlerRef& handler,
                                                 RGWBucketSyncPolicyHandlerRef& zone_policy_handler,
                                                 std::map<optional_zone_bucket, RGWBucketSyncPolicyHandlerRef>& temp_map,
                                                 optional_yield y,
                                                 const DoutPrefixProvider *dpp)
{
  // 分开收集允许流入和流出的区域，避免把方向混用。
  set<rgw_zone_id> source_zones;
  set<rgw_zone_id> target_zones;

  // 宽松模式也纳入允许但尚未启用的区域，留给桶策略进一步筛选。
  zone_policy_handler->reflect(dpp, nullptr, nullptr,
                               nullptr, nullptr,
                               &source_zones,
                               &target_zones,
                               false); /* relaxed: also get all zones that we allow to sync to/from */

  std::set<rgw_sync_bucket_entity> hint_entities;

  // 将候选来源限制在允许流入的区域。
  get_hint_entities(source_zones, handler->get_source_hints(), &hint_entities, y, dpp);
  // 再合并允许流出区域中的目标桶。
  get_hint_entities(target_zones, handler->get_target_hints(), &hint_entities, y, dpp);

  // 两个结果集合均按当前桶的收发方向组织。
  std::set<rgw_sync_bucket_pipe> resolved_sources;
  std::set<rgw_sync_bucket_pipe> resolved_dests;

  // 对每个去重后的候选查询一次对端视角。
  for (auto& hint_entity : hint_entities) {
    // 不完整的端点无法确定要查的策略，直接略过。
    if (!hint_entity.zone ||
	!hint_entity.bucket) {
      continue; /* shouldn't really happen */
    }

    auto& zid = *hint_entity.zone;
    auto& hint_bucket = *hint_entity.bucket;

    RGWBucketSyncPolicyHandlerRef hint_bucket_handler;

    // 优先检查本次递归已构造的处理器，避免双向引用无限递归。
    auto iter = temp_map.find(optional_zone_bucket(zid, hint_bucket));
    // 即使对端尚未写入全局缓存，也可复用临时表中的引用。
    if (iter != temp_map.end()) {
      hint_bucket_handler = iter->second;
    } else {
      // 未访问过的对端沿用同一张临时表继续解析。
      int r = do_get_policy_handler(zid, hint_bucket, temp_map, &hint_bucket_handler, y, dpp);
      // 某个候选解析失败只减少可用管道，不使整个查询失败。
      if (r < 0) {
        ldpp_dout(dpp, 20) << "could not get bucket sync policy handler for hint bucket=" << hint_bucket << " ... skipping" << dendl;
        continue;
      }
    }

    // 对方的来源是本方的目标，按本端实体筛选后交换输出方向。
    hint_bucket_handler->get_pipes(&resolved_dests,
                                   &resolved_sources,
                                   self_entity); /* flipping resolved dests and sources as these are
                                                    relative to the remote entity */
  }

  // 将已验证的管道集合移交本桶处理器，结束候选展开。
  handler->set_resolved_hints(std::move(resolved_sources), std::move(resolved_dests));

  return 0;
}

// 先确定实际实例和区域视角，再查缓存或由父策略派生子策略。
int RGWSI_Bucket_Sync_SObj::do_get_policy_handler(std::optional<rgw_zone_id> zone,
                                                  std::optional<rgw_bucket> _bucket,
                                                  std::map<optional_zone_bucket, RGWBucketSyncPolicyHandlerRef>& temp_map,
                                                  RGWBucketSyncPolicyHandlerRef *handler,
                                                  optional_yield y,
                                                  const DoutPrefixProvider *dpp)
{
  // 未指定桶时直接交付区域查询结果，这条路径不另行检查空指针。
  if (!_bucket) {
    *handler = svc.zone->get_sync_policy_handler(zone);
    return 0;
  }

  // 使用局部副本补齐实例号，不改动调用方的桶标识。
  auto bucket = *_bucket;

  // 只有桶名时先查入口，防止重建后复用旧实例策略。
  if (bucket.bucket_id.empty()) {
    RGWBucketEntryPoint ep_info;
    // 按入口元数据键查当前实例，此次读取不收集缓存依赖。
    int ret = svc.bucket_sobj->read_bucket_entrypoint_info(RGWSI_Bucket::get_entrypoint_meta_key(bucket),
                                                           &ep_info,
                                                           nullptr, /* objv_tracker */
                                                           nullptr, /* mtime */
                                                           nullptr, /* attrs */
                                                           y,
                                                           dpp,
                                                           nullptr, /* cache_info */
                                                           boost::none /* refresh_version */);
    // 入口不可读时无法继续构造实例键。
    if (ret < 0) {
      // 桶不存在也会返回错误，只省去额外的错误日志。
      if (ret != -ENOENT) {
        ldout(cct, 0) << "ERROR: svc.bucket->read_bucket_info(bucket=" << bucket << ") returned r=" << ret << dendl;
      }
      return ret;
    }

    // 后续缓存与策略查询统一使用入口指向的实例。
    bucket = ep_info.bucket;
  }

  string zone_key;
  string bucket_key;

  // 本地区域与省略区域共用缓存键，远端视角单独隔离。
  if (zone && *zone != svc.zone->zone_id()) {
    zone_key = zone->id;
  }

  // 实例键包含实例身份，避免同名新旧桶混用。
  bucket_key = RGWSI_Bucket::get_bi_meta_key(bucket);

  // 区域段和实例段共同确定策略缓存项。
  string cache_key("bi/" + zone_key + "/" + bucket_key);

  // 命中时复制共享引用，无需再次读取属性或递归展开。
  if (auto e = sync_policy_cache->find(cache_key)) {
    *handler = e->handler;
    return 0;
  }

  bucket_sync_policy_cache_entry e;
  // 记录底层实例缓存项的信息，稍后据此建立失效关联。
  rgw_cache_entry_info cache_info;

  RGWBucketInfo bucket_info;
  map<string, bufferlist> attrs;

  // 同时读取桶信息、属性及对应缓存信息，作为派生策略的输入。
  int r = svc.bucket_sobj->read_bucket_instance_info(bucket_key,
                                                     &bucket_info,
                                                     nullptr,
                                                     &attrs,
                                                     y,
                                                     dpp,
                                                     &cache_info);
  // 实例已被删除或读取失败时不生成策略。
  if (r < 0) {
    // 对缺失实例静默传回错误，其他故障另记日志。
    if (r != -ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: svc.bucket->read_bucket_instance_info(key=" << bucket_key << ") returned r=" << r << dendl;
    }
    return r;
  }

  // 以请求的区域视角取得父级约束。
  auto zone_policy_handler = svc.zone->get_sync_policy_handler(zone);
  // 桶策略必须依托父策略，找不到时返回不存在。
  if (!zone_policy_handler) {
    ldpp_dout(dpp, 20) << "ERROR: could not find policy handler for zone=" << zone << dendl;
    return -ENOENT;
  }

  // 子处理器接管属性，由缓存项的共享指针管理寿命。
  e.handler.reset(zone_policy_handler->alloc_child(bucket_info, std::move(attrs)));

  // 初始化桶规则并读取潜在关联提示。
  r = e.handler->init(dpp, y);
  // 初始化失败的处理器不能进入临时表或共享缓存。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "ERROR: failed to init bucket sync policy handler: r=" << r << dendl;
    return r;
  }

  // 先登记自身以截断同键递归，临时表保留原始区域参数，省略区域与显式本地不共用键。
  temp_map.emplace(optional_zone_bucket{zone, bucket}, e.handler);

  // 为管道匹配补齐默认的本地区域号。
  rgw_sync_bucket_entity self_entity(zone.value_or(svc.zone->zone_id()), bucket);

  // 把当前实体与递归表一起传下去，校验对端声明的关系。
  r = resolve_policy_hints(self_entity,
                           e.handler,
                           zone_policy_handler,
                           temp_map, y, dpp);
  // 若整体解析失败则放弃发布该缓存项。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "ERROR: failed to resolve policy hints: bucket_key=" << bucket_key << ", r=" << r << dendl;
    return r;
  }

  // 只关联此次实例读取的缓存信息，期间数据变化可能导致插入失败。
  if (!sync_policy_cache->put(dpp, svc.cache, cache_key, &e, {&cache_info})) {
    ldpp_dout(dpp, 20) << "couldn't put bucket_sync_policy cache entry, might have raced with data changes" << dendl;
  }

  // 缓存插入失败仍可把本次构造的共享引用交给调用者。
  *handler = e.handler;

  return 0;
}

// 为每个顶层策略查询建立独立的递归作用域。
int RGWSI_Bucket_Sync_SObj::get_policy_handler(std::optional<rgw_zone_id> zone,
                                               std::optional<rgw_bucket> _bucket,
                                               RGWBucketSyncPolicyHandlerRef *handler,
                                               optional_yield y,
                                               const DoutPrefixProvider *dpp)
{
  // 临时表只在此次遍历期间保留已初始化的处理器。
  std::map<optional_zone_bucket, RGWBucketSyncPolicyHandlerRef> temp_map;
  // 将可选区域和桶交给统一解析入口。
  return do_get_policy_handler(zone, _bucket, temp_map, handler, y, dpp);
}

// 用有序集合的双指针遍历同时收集增加和撤销的桶。
static bool diff_sets(std::set<rgw_bucket>& orig_set,
                      std::set<rgw_bucket>& new_set,
                      vector<rgw_bucket> *added,
                      vector<rgw_bucket> *removed)
{
  auto oiter = orig_set.begin();
  auto niter = new_set.begin();

  // 两边都有元素时每轮至少推进一个迭代器。
  while (oiter != orig_set.end() &&
         niter != new_set.end()) {
    // 相同的桶仍然存在，不计入任一差集。
    if (*oiter == *niter) {
      ++oiter;
      ++niter;
      continue;
    // 旧集合中更小的桶已不可能在后面的新集合中出现。
    } else if (*oiter < *niter) {
      removed->push_back(*oiter);
      ++oiter;
    } else {
      // 新集合中较小的桶是新增关系。
      added->push_back(*niter);
      ++niter;
    }
  }
  // 新集合耗尽后，旧集合余项全部需要撤销。
  for (; oiter != orig_set.end(); ++oiter) {
    removed->push_back(*oiter);
  }
  // 旧集合耗尽后，新集合余项全部需要加入。
  for (; niter != new_set.end(); ++niter) {
    added->push_back(*niter);
  }

  // 任一输出非空都表示发现变化，调用方会据此决定是否写索引。
  return !(removed->empty() && added->empty());
}


// 封装单个方向的提示对象，区分关系声明版本与整个索引对象的版本。
class RGWSI_BS_SObj_HintIndexObj
{
  // 桶同步服务可直接读取私有快照并提取候选实体。
  friend class RGWSI_Bucket_Sync_SObj;

  // 保存系统对象服务所属的上下文。
  CephContext *cct;
  // 访问依赖由外层服务提供。
  struct {
    // 只借用底层系统对象服务。
    RGWSI_SysObj *sysobj;
  } svc;

  // 原始地址由日志池和不带实例号的对象名组成。
  rgw_raw_obj obj;
  // 绑定该地址的操作句柄用于读取、写回和删除。
  RGWSysObj sysobj;

  // 跟踪整个提示对象的版本，用于发现并发写入。
  RGWObjVersionTracker ot;

  // 只有成功解码后才标记本地快照可复用。
  bool has_data{false};

public:
  // 一个候选桶可能由多个桶实例的策略同时声明。
  struct bi_entry {
    // 保存该关系指向的候选桶。
    rgw_bucket bucket;
    // 键是提供策略的桶实例，值是该实例的元数据版本。
    map<rgw_bucket /* info_source */, obj_version> sources;

    // 将候选桶及所有声明者版本一并持久化。
    void encode(bufferlist& bl) const {
      ENCODE_START(1, 1, bl);
      encode(bucket, bl);
      encode(sources, bl);
      ENCODE_FINISH(bl);
    }

    // 按写入顺序恢复桶和声明来源表。
    void decode(bufferlist::const_iterator& bl) {
      DECODE_START(1, bl);
      decode(bucket, bl);
      decode(sources, bl);
      DECODE_FINISH(bl);
    }

    // 按声明者版本判断本次重放能否刷新关系。
    bool add(const rgw_bucket& info_source,
             const obj_version& info_source_ver) {
      // 首次出现的声明者会先取得默认版本槽位。
      auto& ver = sources[info_source];

      // 完全相同的版本无需重复更新。
      if (ver == info_source_ver) { /* already updated */
        return false;
      }

      // 只有标签相同才按版本号拒绝较旧声明。
      if (info_source_ver.tag == ver.tag &&
          info_source_ver.ver < ver.ver) {
        return false;
      }

      // 标签变化时也接受传入版本，不跨标签比较序号。
      ver = info_source_ver;

      return true;
    }

    // 撤销指定声明者的贡献，保留其他策略给出的同一关系。
    bool remove(const rgw_bucket& info_source,
                const obj_version& info_source_ver) {
      auto iter = sources.find(info_source);
      // 声明已不存在时重复撤销没有变化。
      if (iter == sources.end()) {
        return false;
      }

      auto& ver = iter->second;

      // 同一标签下的旧删除不能抹掉较新的声明。
      if (info_source_ver.tag == ver.tag &&
          info_source_ver.ver < ver.ver) {
        return false;
      }

      // 相同版本也可被撤销，此处不保留删除墓碑。
      sources.erase(info_source);
      return true;
    }

    // 最后一个声明者退出后候选项才能移除。
    bool empty() const {
      return sources.empty();
    }
  };

  // 汇集同一实例在当前方向上的全部候选关系。
  struct single_instance_info {
    // 按候选桶去重，每项另存声明者集合。
    map<rgw_bucket, bi_entry> entries;

    // 以版本化格式编码此实例的所有候选项。
    void encode(bufferlist& bl) const {
      ENCODE_START(1, 1, bl);
      encode(entries, bl);
      ENCODE_FINISH(bl);
    }

    // 恢复候选桶到声明信息的映射。
    void decode(bufferlist::const_iterator& bl) {
      DECODE_START(1, bl);
      decode(entries, bl);
      DECODE_FINISH(bl);
    }

    // 新增候选或更新已有候选的一份声明。
    bool add_entry(const rgw_bucket& info_source,
                   const obj_version& info_source_ver,
                   const rgw_bucket& bucket) {
      // 按候选桶取槽位，多方声明共享同一项。
      auto& entry = entries[bucket];

      // 重复或过旧的版本不再改写候选桶字段。
      if (!entry.add(info_source, info_source_ver)) {
        return false;
      }

      // 接受声明后补齐条目内的桶标识。
      entry.bucket = bucket;

      return true;
    }

    // 仅当所有声明都被撤销时才删除候选桶。
    bool remove_entry(const rgw_bucket& info_source,
                      const obj_version& info_source_ver,
                      const rgw_bucket& bucket) {
      auto iter = entries.find(bucket);
      // 找不到候选桶时不创建空条目。
      if (iter == entries.end()) {
        return false;
      }

      // 来源缺失或撤销版本过旧时原关系继续有效。
      if (!iter->second.remove(info_source, info_source_ver)) {
        return false;
      }

      // 尚有其他声明者就保留候选项。
      if (iter->second.empty()) {
        entries.erase(iter);
      }

      return true;
    }

    // 清空该实例的所有候选及其来源。
    void clear() {
      entries.clear();
    }

    // 供上层判断是否还需保留此实例。
    bool empty() const {
      return entries.empty();
    }

    // 对外只暴露候选桶集合，隐藏内部版本信息。
    void get_entities(std::set<rgw_bucket> *result) const {
      // 逐项插入调用者集合，与已有提示去重合并。
      for (auto& iter : entries) {
        result->insert(iter.first);
      }
    }
  };

  // 同名桶的多个实例共享一个对象，内容按实例键隔离。
  struct info_map {
    // 无实例号的桶键可与具体实例键并存。
    map<rgw_bucket, single_instance_info> instances;

    // 每次写回整个实例表，需用对象版本防止丢失其他实例的更新。
    void encode(bufferlist& bl) const {
      ENCODE_START(1, 1, bl);
      encode(instances, bl);
      ENCODE_FINISH(bl);
    }

    // 从系统对象恢复各实例的关系快照。
    void decode(bufferlist::const_iterator& bl) {
      DECODE_START(1, bl);
      decode(instances, bl);
      DECODE_FINISH(bl);
    }

    // 没有任何实例时可删除整个提示对象。
    bool empty() const {
      return instances.empty();
    }

    // 丢弃所有实例的旧快照，准备重新读取。
    void clear() {
      instances.clear();
    }

    // 精确匹配传入桶键，通用桶名由上层另查。
    void get_entities(const rgw_bucket& bucket,
                      std::set<rgw_bucket> *result) const {
      auto iter = instances.find(bucket);
      // 没有对应实例时保留调用者已收集的结果。
      if (iter == instances.end()) {
        return;
      }
      // 合并这一实例可见的候选桶。
      iter->second.get_entities(result);
    }
  } info;

  // 复制对象地址并取得绑定该地址的系统对象句柄。
  RGWSI_BS_SObj_HintIndexObj(RGWSI_SysObj *_sysobj_svc,
                             const rgw_raw_obj& _obj) : cct(_sysobj_svc->ctx()),
                                                        obj(_obj),
                                                        sysobj(_sysobj_svc->get_obj(obj))
  {
    // 保留服务引用，句柄所属服务由外部管理。
    svc.sysobj = _sysobj_svc;
  }

  // 将一份策略的增删集合合并到指定实体并尝试写回。
  template <typename C1, typename C2>
  int update(const DoutPrefixProvider *dpp, 
             const rgw_bucket& entity,
             const RGWBucketInfo& info_source,
             C1 *add,
             C2 *remove,
             optional_yield y);

private:
  // 对单个实例先撤销旧声明再加入当前声明。
  template <typename C1, typename C2>
  void update_entries(const rgw_bucket& info_source,
                      const obj_version& info_source_ver,
                      C1 *add,
                      C2 *remove,
                      single_instance_info *instance);

  // 加载内容和用于条件写入的对象版本。
  int read(const DoutPrefixProvider *dpp, optional_yield y);
  // 根据实例表是否为空选择写回或移除对象。
  int flush(const DoutPrefixProvider *dpp, optional_yield y);

  // 版本冲突时同时丢弃可复用标志和本地修改。
  void invalidate() {
    has_data = false;
    info.clear();
  }

  // 将指定实例的候选关系追加到外部集合。
  void get_entities(const rgw_bucket& bucket,
                    std::set<rgw_bucket> *result) const {
    info.get_entities(bucket, result);
  }
};
WRITE_CLASS_ENCODER(RGWSI_BS_SObj_HintIndexObj::bi_entry)
WRITE_CLASS_ENCODER(RGWSI_BS_SObj_HintIndexObj::single_instance_info)
WRITE_CLASS_ENCODER(RGWSI_BS_SObj_HintIndexObj::info_map)

// 用版本检查保护一次整对象读改写，冲突后重读并重放同一份变化。
template <typename C1, typename C2>
int RGWSI_BS_SObj_HintIndexObj::update(const DoutPrefixProvider *dpp, 
                                       const rgw_bucket& entity,
                                       const RGWBucketInfo& info_source,
                                       C1 *add,
                                       C2 *remove,
                                       optional_yield y)
{
  int r = 0;

  // 重放依据来自声明桶的读版本，与下方提示对象的写入条件不同。
  auto& info_source_ver = info_source.objv_tracker.read_version;

#define MAX_RETRIES 25

  // 最多尝试二十五轮，包含首次写入。
  for (int i = 0; i < MAX_RETRIES; ++i) {
    // 首次访问和发生冲突后都必须重新读取快照。
    if (!has_data) {
      // 同步获取实例表与对应的对象版本。
      r = read(dpp, y);
      // 读失败时不能以空表覆盖其他声明。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: cannot update hint index: failed to read: r=" << r << dendl;
        return r;
      }
    }

    // 被更新的实体可能是本桶，也可能是反向索引中的对端桶。
    auto& instance = info.instances[entity];

    // 对同一份来源版本应用撤销和刷新。
    update_entries(info_source.bucket,
                   info_source_ver,
                   add, remove,
                   &instance);

    // 最后一条关系消失后移除实例槽位。
    if (instance.empty()) {
      info.instances.erase(entity);
    }

    // 把合并后的整张表按读取版本写回或删除。
    r = flush(dpp, y);
    // 本对象写入完成即可结束本次重试。
    if (r >= 0) {
      return 0;
    }

    // 仅版本冲突进入下一轮，其余错误立即向上返回。
    if (r != -ECANCELED) {
      ldpp_dout(dpp, 0) << "ERROR: failed to flush hint index: obj=" << obj << " r=" << r << dendl;
      return r;
    }

    // 清空旧快照，下一轮在并发写入者的结果上重新合并。
    invalidate();
  }
  ldpp_dout(dpp, 0) << "ERROR: failed to flush hint index: too many retries (obj=" << obj << "), likely a bug" << dendl;

  // 连续冲突耗尽尝试次数时统一报告输入输出错误。
  return -EIO;
}

// 在内存中应用一份声明者的变化，新增和撤销集合均可省略。
template <typename C1, typename C2>
void RGWSI_BS_SObj_HintIndexObj::update_entries(const rgw_bucket& info_source,
                                                const obj_version& info_source_ver,
                                                C1 *add,
                                                C2 *remove,
                                                single_instance_info *instance)
{
  // 反向增补时可不传撤销集合。
  if (remove) {
    // 逐桶撤销当前声明者，不影响其他来源。
    for (auto& bucket : *remove) {
      instance->remove_entry(info_source, info_source_ver, bucket);
    }
  }

  // 纯删除请求不再补充候选项。
  if (add) {
    // 对传入的每个现有候选刷新声明版本。
    for (auto& bucket : *add) {
      instance->add_entry(info_source, info_source_ver, bucket);
    }
  }
}

// 读取索引时容忍对象尚不存在或内容无法解码。
int RGWSI_BS_SObj_HintIndexObj::read(const DoutPrefixProvider *dpp, optional_yield y) {
  // 每次用新的跟踪器取得当前版本，避免沿用冲突前的条件。
  RGWObjVersionTracker _ot;
  bufferlist bl;
  // 同一次读取同时取得对象内容和版本。
  int r = sysobj.rop()
    .set_objv_tracker(&_ot) /* forcing read of current version */
    .read(dpp, &bl, y);
  // 只有对象不存在可以按空索引处理，其他读取错误直接返回。
  if (r < 0 && r != -ENOENT) {
    ldpp_dout(dpp, 0) << "ERROR: failed reading data (obj=" << obj << "), r=" << r << dendl;
    return r;
  }

  // 保存本轮版本供后续写回使用。
  ot = _ot;

  // 仅对实际读到的对象尝试解码。
  if (r >= 0) {
    auto iter = bl.cbegin();
    try {
      // 还原同名桶下所有实例的数据。
      decode(info, iter);
      // 后续操作可复用成功解码的本地副本。
      has_data = true;
    // 损坏的提示按空表继续，后续更新可能重新写出索引。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): failed to decode entries, ignoring" << dendl;
      info.clear();
    }
  } else {
    // 对象缺失时清空旧内容，查询会得到空集合。
    info.clear();
  }

  return 0;
}

// 将本地快照持久化，单次操作的范围仅限这个提示对象。
int RGWSI_BS_SObj_HintIndexObj::flush(const DoutPrefixProvider *dpp, optional_yield y) {
  int r;

  // 只要仍有实例就保留对象。
  if (!info.empty()) {
    bufferlist bl;
    // 编码全部实例，保留本次没有涉及的关系。
    encode(info, bl);

    // 读版本非零才会校验旧版本，缺失后首次写入没有独占创建条件。
    r = sysobj.wop()
      .set_objv_tracker(&ot) /* forcing read of current version */
      .write(dpp, bl, y);

  } else { /* remove */
    // 空表改为删除对象，仍传入本轮跟踪器以检查已有的读版本。
    r = sysobj.wop()
      .set_objv_tracker(&ot)
      .remove(dpp, y);
  }

  // 保留底层错误码以便上层识别可重试冲突。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 来源提示按桶名共用对象，实例号留在对象内部区分。
rgw_raw_obj RGWSI_Bucket_Sync_SObj_HintIndexManager::get_sources_obj(const rgw_bucket& bucket) const
{
  rgw_bucket b = bucket;
  // 只清除局部副本的实例号，保留租户和桶名。
  b.bucket_id.clear();
  // 在区域日志池中使用来源专属前缀。
  return rgw_raw_obj(svc.zone->get_zone_params().log_pool,
                     bucket_sync_sources_oid_prefix + "." + b.get_key());
}

// 构造目标提示对象，与来源方向分开写入。
rgw_raw_obj RGWSI_Bucket_Sync_SObj_HintIndexManager::get_dests_obj(const rgw_bucket& bucket) const
{
  rgw_bucket b = bucket;
  // 不同实例共用目标对象，但实例表仍有独立键。
  b.bucket_id.clear();
  // 用目标前缀定位同一日志池中的另一份索引。
  return rgw_raw_obj(svc.zone->get_zone_params().log_pool,
                     bucket_sync_targets_oid_prefix + "." + b.get_key());
}

// 先更新本桶再逐一修改对端，跨对象失败不会回滚前面的写入。
template <typename C1, typename C2>
int RGWSI_Bucket_Sync_SObj_HintIndexManager::update_hints(const DoutPrefixProvider *dpp, 
                                                          const RGWBucketInfo& bucket_info,
                                                          C1& added_dests,
                                                          C2& removed_dests,
                                                          C1& added_sources,
                                                          C2& removed_sources,
                                                          optional_yield y)
{
  // 反向索引把声明策略的本桶作为唯一待增删的候选。
  C1 self_entity = { bucket_info.bucket };

  // 目标方向既无现有项也无撤销项时无需访问目标索引。
  if (!added_dests.empty() ||
      !removed_dests.empty()) {
    /* update our dests */
    // 打开本桶的目标列表。
    RGWSI_BS_SObj_HintIndexObj index(svc.sysobj,
                                     get_dests_obj(bucket_info.bucket));
    // 用本桶的版本刷新当前目标并撤销旧目标。
    int r = index.update(dpp, bucket_info.bucket,
                         bucket_info,
                         &added_dests,
                         &removed_dests,
                         y);
    // 本桶更新失败时不再写对端。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to update targets index for bucket=" << bucket_info.bucket << " r=" << r << dendl;
      return r;
    }

    /* update dest buckets */
    // 对每个传入目标补齐反向的来源提示。
    for (auto& dest_bucket : added_dests) {
      // 此时改写目标桶的来源对象。
      RGWSI_BS_SObj_HintIndexObj dep_index(svc.sysobj,
                                           get_sources_obj(dest_bucket));
      // 以本桶作为声明者和候选来源，不传撤销列表。
      int r = dep_index.update(dpp, dest_bucket,
                               bucket_info,
                               &self_entity,
                               static_cast<C2 *>(nullptr),
                               y);
      // 任一反向写失败都会提前结束，前面成功的写入仍保留。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to update targets index for bucket=" << dest_bucket << " r=" << r << dendl;
        return r;
      }
    }
    /* update removed dest buckets */
    // 遍历不再由本桶声明的目标。
    for (auto& dest_bucket : removed_dests) {
      // 找到旧目标的来源提示对象。
      RGWSI_BS_SObj_HintIndexObj dep_index(svc.sysobj,
                                           get_sources_obj(dest_bucket));
      // 仅撤销本桶作为来源的声明。
      int r = dep_index.update(dpp, dest_bucket,
                               bucket_info,
                               static_cast<C1 *>(nullptr),
                               &self_entity,
                               y);
      // 反向撤销失败时可能仍有多余候选。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to update targets index for bucket=" << dest_bucket << " r=" << r << dendl;
        return r;
      }
    }
  }

  // 来源方向独立判断是否需要更新。
  if (!added_sources.empty() ||
      !removed_sources.empty()) {
    // 定位本桶的来源列表。
    RGWSI_BS_SObj_HintIndexObj index(svc.sysobj,
                                     get_sources_obj(bucket_info.bucket));
    /* update our sources */
    // 使用同一份桶元数据版本合并来源的增删。
    int r = index.update(dpp, bucket_info.bucket,
                         bucket_info,
                         &added_sources,
                         &removed_sources,
                         y);
    // 此时目标方向的更新可能已经完成。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to update targets index for bucket=" << bucket_info.bucket << " r=" << r << dendl;
      return r;
    }

    /* update added sources buckets */
    // 逐个刷新源桶到本桶的反向关联。
    for (auto& source_bucket : added_sources) {
      // 从源桶视角，本桶属于目标列表。
      RGWSI_BS_SObj_HintIndexObj dep_index(svc.sysobj,
                                           get_dests_obj(source_bucket));
      // 仅加入本桶，不删除源桶已有的其他目标。
      int r = dep_index.update(dpp, source_bucket,
                               bucket_info,
                               &self_entity,
                               static_cast<C2 *>(nullptr),
                               y);
      // 出错后剩余源桶尚未更新。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to update targets index for bucket=" << source_bucket << " r=" << r << dendl;
        return r;
      }
    }
    /* update removed dest buckets */
    // 这里迭代的是已移除的来源，需要清理其目标列表。
    for (auto& source_bucket : removed_sources) {
      // 定位旧源桶的目标索引。
      RGWSI_BS_SObj_HintIndexObj dep_index(svc.sysobj,
                                           get_dests_obj(source_bucket));
      // 从旧源桶的候选目标中撤销本桶的声明。
      int r = dep_index.update(dpp, source_bucket,
                               bucket_info,
                               static_cast<C1 *>(nullptr),
                               &self_entity,
                               y);
      // 清理失败直接交给上层决定如何处理。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to update targets index for bucket=" << source_bucket << " r=" << r << dendl;
        return r;
      }
    }
  }

  return 0;
}

// 非向量桶实例删除成功或已不存在时都尝试撤销提示，桶服务只记录清理错误。
int RGWSI_Bucket_Sync_SObj::handle_bi_removal(const DoutPrefixProvider *dpp, 
                                              const RGWBucketInfo& bucket_info,
                                              optional_yield y)
{
  std::set<rgw_bucket> sources_set;
  std::set<rgw_bucket> dests_set;

  // 没有桶级策略时没有可从该实例提取的撤销项。
  if (bucket_info.sync_policy) {
    // 收集潜在关联桶，尚不要求存在实际运行中的同步管道。
    bucket_info.sync_policy->get_potential_related_buckets(bucket_info.bucket,
                                                           &sources_set,
                                                           &dests_set);
  }

  std::vector<rgw_bucket> removed_sources;
  removed_sources.reserve(sources_set.size());
  // 将全部旧来源列入撤销列表。
  for (auto& e : sources_set) {
    removed_sources.push_back(e);
  }

  std::vector<rgw_bucket> removed_dests;
  removed_dests.reserve(dests_set.size());
  // 将全部旧目标列入撤销列表。
  for (auto& e : dests_set) {
    removed_dests.push_back(e);
  }

  // 删除实例不会增加任何关系。
  std::vector<rgw_bucket> added_sources;
  std::vector<rgw_bucket> added_dests;

  // 交给双向更新逻辑，按声明版本移除本实例的贡献。
  return hint_index_mgr->update_hints(dpp, bucket_info,
                                      added_dests,
                                      removed_dests,
                                      added_sources,
                                      removed_sources,
                                      y);
}

// 非向量桶实例写入且 complete_entry 成功后才更新提示，提示失败会向上报错，已写实例仍保留。
int RGWSI_Bucket_Sync_SObj::handle_bi_update(const DoutPrefixProvider *dpp, 
                                             RGWBucketInfo& bucket_info,
                                             RGWBucketInfo *orig_bucket_info,
                                             optional_yield y)
{
  std::set<rgw_bucket> orig_sources;
  std::set<rgw_bucket> orig_dests;

  // 新建或旧策略为空时，原来的两个方向均视为空集。
  if (orig_bucket_info &&
      orig_bucket_info->sync_policy) {
    // 从旧策略中提取变化前可能关联的桶。
    orig_bucket_info->sync_policy->get_potential_related_buckets(bucket_info.bucket,
                                                                &orig_sources,
                                                                &orig_dests);
  }

  std::set<rgw_bucket> sources;
  std::set<rgw_bucket> dests;
  // 清除策略时保留空的新集合，以便计算撤销项。
  if (bucket_info.sync_policy) {
    // 按当前实例收集新策略覆盖的候选来源与目标。
    bucket_info.sync_policy->get_potential_related_buckets(bucket_info.bucket,
                                                           &sources,
                                                           &dests);
  }

  std::vector<rgw_bucket> removed_sources;
  std::vector<rgw_bucket> added_sources;
  // 先计算来源变化，产生待撤销的旧源桶列表。
  bool found = diff_sets(orig_sources, sources, &added_sources, &removed_sources);
  ldpp_dout(dpp, 20) << __func__ << "(): bucket=" << bucket_info.bucket << ": orig_sources=" << orig_sources << " new_sources=" << sources << dendl;
  ldpp_dout(dpp, 20) << __func__ << "(): bucket=" << bucket_info.bucket << ":  potential sources added=" << added_sources << " removed=" << removed_sources << dendl;
  
  std::vector<rgw_bucket> removed_dests;
  std::vector<rgw_bucket> added_dests;
  // 来源有变化时短路跳过目标差集，若同时撤销目标，旧目标及其反向提示可能残留。
  found = found || diff_sets(orig_dests, dests, &added_dests, &removed_dests);

  ldpp_dout(dpp, 20) << __func__ << "(): bucket=" << bucket_info.bucket << ": orig_dests=" << orig_dests << " new_dests=" << dests << dendl;
  ldpp_dout(dpp, 20) << __func__ << "(): bucket=" << bucket_info.bucket << ":  potential dests added=" << added_dests << " removed=" << removed_dests << dendl;

  // 两个方向都没有发现增删时不刷新索引版本。
  if (!found) {
    return 0;
  }

  // 传入全部当前关系来刷新版本，撤销则只依赖已算出的删除列表。
  return hint_index_mgr->update_hints(dpp, bucket_info,
                                      dests, /* set all dests, not just the ones that were added */
                                      removed_dests,
                                      sources, /* set all sources, not just that the ones that were added */
                                      removed_sources,
                                      y);
}

// 按需合并实例专属提示和同名桶的通用提示。
int RGWSI_Bucket_Sync_SObj::get_bucket_sync_hints(const DoutPrefixProvider *dpp,
                                                  const rgw_bucket& bucket,
                                                  std::set<rgw_bucket> *sources,
                                                  std::set<rgw_bucket> *dests,
                                                  optional_yield y)
{
  // 两个方向都未请求时免去系统对象读取。
  if (!sources && !dests) {
    return 0;
  }

  // 只在请求来源时访问来源对象。
  if (sources) {
    RGWSI_BS_SObj_HintIndexObj index(svc.sysobj,
                                     hint_index_mgr->get_sources_obj(bucket));
    // 一次读取即可查询具体实例和无实例号两种键。
    int r = index.read(dpp, y);
    // 来源读取失败时不继续查询目标。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to update sources index for bucket=" << bucket << " r=" << r << dendl;
      return r;
    }

    // 先收集与输入桶键完全匹配的候选来源。
    index.get_entities(bucket, sources);

    // 指定实例时还要包含未限定实例的声明。
    if (!bucket.bucket_id.empty()) {
      rgw_bucket b = bucket;
      b.bucket_id.clear();
      // 向同一集合追加通用来源，自动去重。
      index.get_entities(b, sources);
    }
  }

  // 仅查询目标的调用者可跳过前面的来源读取。
  if (dests) {
    RGWSI_BS_SObj_HintIndexObj index(svc.sysobj,
                                     hint_index_mgr->get_dests_obj(bucket));
    // 加载独立的目标提示对象。
    int r = index.read(dpp, y);
    // 目标读取失败时先前已收集的来源不会清空。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to read targets index for bucket=" << bucket << " r=" << r << dendl;
      return r;
    }

    // 先按原始桶键收集目标。
    index.get_entities(bucket, dests);

    // 只有指定实例才需要第二次匹配。
    if (!bucket.bucket_id.empty()) {
      rgw_bucket b = bucket;
      b.bucket_id.clear();
      // 在已读快照中合并同名桶的通用目标。
      index.get_entities(b, dests);
    }
  }

  return 0;
}
