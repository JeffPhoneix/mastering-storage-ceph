
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_common.h"
#include "rgw_sync_policy.h"
#include "rgw_zone.h"

class RGWSI_Zone;
class RGWSI_SyncModules;
class RGWSI_Bucket_Sync;

struct rgw_sync_group_pipe_map;
struct rgw_sync_bucket_pipes;
struct rgw_sync_policy_info;

// 一个策略组在指定站点上的视图，分别索引拉入和拉出关系。
struct rgw_sync_group_pipe_map {
  // 所有方向判断都以该站点为参照。
  rgw_zone_id zone;
  // 根级不指定桶，子级只展开涉及此桶的管道。
  std::optional<rgw_bucket> bucket;

  // 未知状态不会贡献许可，禁止状态仍需保留到合并时。
  rgw_sync_policy_group::Status status{rgw_sync_policy_group::Status::UNKNOWN};

  // 对端站点和桶构成键，同一键可对应多条过滤规则。
  using zb_pipe_map_t = std::multimap<rgw_sync_bucket_entity, rgw_sync_bucket_pipe>;

  // 本站作为接收方时按远端源查找。
  zb_pipe_map_t sources; /* all the pipes where zone is pulling from */
  // 本站作为提供方时按远端目标查找。
  zb_pipe_map_t dests; /* all the pipes that pull from zone */

  // 借用管理器的跨组站点集合，供子级构造默认拓扑。
  std::set<rgw_zone_id> *pall_zones{nullptr};
  // 指向初始化期间的临时拓扑，初始化结束后不能再解引用。
  rgw_sync_data_flow_group *default_flow{nullptr}; /* flow to use if policy doesn't define it,
                                                      used in the case of bucket sync policy, not at the
                                                      zonegroup level */

  void dump(ceph::Formatter *f) const;

  // 先检查站点对，再由方向回调提供对端键并检查桶对。
  template <typename CB1, typename CB2>
  void try_add_to_pipe_map(const rgw_zone_id& source_zone,
                           const rgw_zone_id& dest_zone,
                           const std::vector<rgw_sync_bucket_pipes>& pipes,
                           zb_pipe_map_t *pipe_map,
                           CB1 filter_cb,
                           CB2 call_filter_cb);
          
  // 将本站拉取的管道归到来源索引。
  template <typename CB>
  void try_add_source(const rgw_zone_id& source_zone,
                      const rgw_zone_id& dest_zone,
                      const std::vector<rgw_sync_bucket_pipes>& pipes,
                      CB filter_cb);
          
  // 将其他站点拉取的管道归到目标索引。
  template <typename CB>
  void try_add_dest(const rgw_zone_id& source_zone,
                  const rgw_zone_id& dest_zone,
                  const std::vector<rgw_sync_bucket_pipes>& pipes,
                  CB filter_cb);
          
  // 返回精确键或回退通配键的半开区间。
  std::pair<zb_pipe_map_t::const_iterator, zb_pipe_map_t::const_iterator> find_pipes(const zb_pipe_map_t& m,
                                                                                const rgw_zone_id& zone,
                                                                                std::optional<rgw_bucket> b) const;

  // 结合组拓扑、当前桶和父级许可建立双向索引。
  template <typename CB>
  void init(const DoutPrefixProvider *dpp, CephContext *cct,
            const rgw_zone_id& _zone,
            std::optional<rgw_bucket> _bucket,
            const rgw_sync_policy_group& group,
            rgw_sync_data_flow_group *_default_flow,
            std::set<rgw_zone_id> *_pall_zones,
            CB filter_cb);

  /*
   * find all relevant pipes in our zone that match {dest_bucket} <- {source_zone, source_bucket}
   */
  // 入站查询按来源定位后再核对本地目标。
  std::vector<rgw_sync_bucket_pipe> find_source_pipes(const rgw_zone_id& source_zone,
                                                 std::optional<rgw_bucket> source_bucket,
                                                 std::optional<rgw_bucket> dest_bucket) const;

  /*
   * find all relevant pipes in other zones that pull from a specific
   * source bucket in out zone {source_bucket} -> {dest_zone, dest_bucket}
   */
  // 出站查询按目标定位后再核对本地来源。
  std::vector<rgw_sync_bucket_pipe> find_dest_pipes(std::optional<rgw_bucket> source_bucket,
                                               const rgw_zone_id& dest_zone,
                                               std::optional<rgw_bucket> dest_bucket) const;

  /*
   * find all relevant pipes from {source_zone, source_bucket} -> {dest_zone, dest_bucket}
   */
  // 两端均不属于本站时返回空集合。
  std::vector<rgw_sync_bucket_pipe> find_pipes(const rgw_zone_id& source_zone,
                                          std::optional<rgw_bucket> source_bucket,
                                          const rgw_zone_id& dest_zone,
                                          std::optional<rgw_bucket> dest_bucket) const;
};

// 把旧站点配置转换成策略组供统一解析。
class RGWSyncPolicyCompat {
public:
  // 没有跨站拉取关系时不覆盖输出策略。
  static void convert_old_sync_config(RGWSI_Zone *zone_svc,
                                      RGWSI_SyncModules *sync_modules_svc,
                                      rgw_sync_policy_info *ppolicy);
};

// 管理站点组或桶一级的拓扑，并把继承结果投影到指定桶。
class RGWBucketSyncFlowManager {
  friend class RGWBucketSyncPolicyHandler;
public:
  // 以有向端点对归并规则，管道编号不参与排序。
  struct endpoints_pair {
    // 提供对象的站点和桶。
    rgw_sync_bucket_entity source;
    // 接收对象的站点和桶。
    rgw_sync_bucket_entity dest;

    // 允许先构造空端点再填充同步上下文。
    endpoints_pair() {}
    // 从管道复制两端，独立于原管道的存储寿命。
    endpoints_pair(const rgw_sync_bucket_pipe& pipe) {
      source = pipe.source;
      dest = pipe.dest;
    }

    // 按源优先、目标次之建立严格排序。
    bool operator<(const endpoints_pair& e) const {
      if (source < e.source) {
        return true;
      }
      // 反向比较排除源较大的情形。
      if (e.source < source) {
        return false;
      }
      // 只有来源等价时目标才决定顺序。
      return (dest < e.dest);
    }
  };

  /*
   * pipe_rules: deal with a set of pipes that have common endpoints_pair
   */
  // 汇集同一端点对的过滤条件和复制参数。
  class pipe_rules {
    // 链表拥有规则副本，追加时已有索引指针保持有效。
    std::list<rgw_sync_bucket_pipe> pipes;

  public:
    // 前缀按字典序排列，允许同一前缀出现多次。
    using prefix_map_t = std::multimap<std::string, rgw_sync_bucket_pipe *>;

    // 每个标签键值串只保留一条规则指针。
    std::map<std::string, rgw_sync_bucket_pipe *> tag_refs;
    // 前缀扫描和对象匹配都借用链表节点。
    prefix_map_t prefix_refs;

    // 存入规则并更新前缀和标签索引。
    void insert(const rgw_sync_bucket_pipe& pipe);

    // 即使成功也须检查补读标志，失败且要求补读表示候选参数冲突。
    bool find_basic_info_without_tags(const rgw_obj_key& key,
                                      std::optional<rgw_user> *user,
                                      std::optional<rgw_user> *acl_translation,
                                      std::optional<std::string> *storage_class,
                                      rgw_sync_pipe_params::Mode *mode,
                                      bool *need_more_info) const;
    // 用已知对象标签筛选，命中后才写出完整参数。
    bool find_obj_params(const rgw_obj_key& key, 
                         const RGWObjTags::tag_map_t& tags,
                         rgw_sync_pipe_params *params) const;

    // 声明用于收集可扫描前缀的接口。
    void scan_prefixes(std::vector<std::string> *prefixes) const;

    // 从字典序最小的前缀开始列举。
    prefix_map_t::const_iterator prefix_begin() const {
      return prefix_refs.begin();
    }
    // 返回当前覆盖项或下一候选，供列表游标跳转。
    prefix_map_t::const_iterator prefix_search(const std::string& s) const;
    // 用尾后位置表示已无可扫描前缀。
    prefix_map_t::const_iterator prefix_end() const {
      return prefix_refs.end();
    }
  };

  // 处理器副本可在原集合释放后继续持有规则。
  using pipe_rules_ref = std::shared_ptr<pipe_rules>;

  /*
   * pipe_handler: extends endpoints_rule to point at the corresponding rules handler
   */
  // 把可排序的端点与实际对象匹配入口绑定。
  struct pipe_handler : public endpoints_pair {
    // 空引用表示尚未关联任何规则。
    pipe_rules_ref rules;

    // 允许同步任务先创建未绑定的处理器。
    pipe_handler() {}
    // 复制端点并共享规则，后续追加对同组处理器可见。
    pipe_handler(pipe_rules_ref& _rules,
                 const rgw_sync_bucket_pipe& _pipe) : endpoints_pair(_pipe),
                                                      rules(_rules) {}
    // 两端都须具备站点和桶，才算具体关系。
    bool specific() const {
      return source.specific() && dest.specific();
    }
    
    // 转发无需标签的初筛，空处理器不会填写输出参数。
    bool find_basic_info_without_tags(const rgw_obj_key& key,
                                      std::optional<rgw_user> *user,
                                      std::optional<rgw_user> *acl_translation,
                                      std::optional<std::string> *storage_class,
                                      rgw_sync_pipe_params::Mode *mode,
                                      bool *need_more_info) const {
      // 缺少规则时连补读标志也不会改写。
      if (!rules) {
        return false;
      }
      return rules->find_basic_info_without_tags(key, user, acl_translation, storage_class, mode, need_more_info);
    }

    // 已取得标签后通过同一组规则选择参数。
    bool find_obj_params(const rgw_obj_key& key,
                         const RGWObjTags::tag_map_t& tags,
                         rgw_sync_pipe_params *params) const {
      // 未绑定规则时不能给出复制配置。
      if (!rules) {
        return false;
      }
      return rules->find_obj_params(key, tags, params);
    }
  };

  // 同时维护原始管道、禁止记录及按端点归并的执行入口。
  struct pipe_set {
    // 每对端点只分配一份共享规则。
    std::map<endpoints_pair, pipe_rules_ref> rules;
    // 同一配置编号展开出的多条管道均需保留。
    std::multimap<std::string, rgw_sync_bucket_pipe> pipe_map;
    // 记录先遇到的禁止关系，防止随后插入重新开放。
    std::multimap<std::string, rgw_sync_bucket_pipe> disabled_pipe_map;

    // 迭代以端点为粒度，不按过滤条件重复调度。
    std::set<pipe_handler> handlers;

    // 遍历者通过处理器访问共享规则。
    using iterator = std::set<pipe_handler>::iterator;

    // 清除本集合的各个索引，外部处理器仍可持有规则。
    void clear() {
      rules.clear();
      pipe_map.clear();
      disabled_pipe_map.clear();
      handlers.clear();
    }

    // 通过禁止检查后才更新原始配置和执行入口。
    void insert(const rgw_sync_bucket_pipe& pipe);
    // 同时撤掉许可与禁止记录。
    void remove_all();
    // 按两端匹配撤销已有关系并阻止后续加入。
    void disable(const rgw_sync_bucket_pipe& pipe);

    // 首个可执行端点对。
    iterator begin() const {
      return handlers.begin();
    }

    // 用尾后迭代器结束端点扫描。
    iterator end() const {
      return handlers.end();
    }

    void dump(ceph::Formatter *f) const;
  };

private:

  // 借用站点服务的运行上下文初始化各组。
  CephContext *cct;

  // 决定本站在有向拓扑中的角色。
  rgw_zone_id zone_id;
  // 为空时管理整个站点组的配置。
  std::optional<rgw_bucket> bucket;

  // 根级为空，桶级借用父管理器进行许可检查和继承。
  const RGWBucketSyncFlowManager *parent{nullptr};

  // 按组编号隔离各自的状态与管道。
  std::map<std::string, rgw_sync_group_pipe_map> flow_groups;

  // 汇集拓扑涉及的站点，未必都有启用管道。
  std::set<rgw_zone_id> all_zones;

  // 检查父级是否允许该路径，任一匹配的禁止组均可否决。
  bool allowed_data_flow(const rgw_zone_id& source_zone,
                         std::optional<rgw_bucket> source_bucket,
                         const rgw_zone_id& dest_zone,
                         std::optional<rgw_bucket> dest_bucket,
                         bool check_activated) const;

  /*
   * find all the matching flows om a flow map for a specific bucket
   */
  // 声明按管道更新拓扑索引的接口。
  void update_flow_maps(const rgw_sync_bucket_pipes& pipe);

  // 展开本层策略，桶级还须核对父级限制。
  void init(const DoutPrefixProvider *dpp, const rgw_sync_policy_info& sync_policy);

public:

  // 绑定观察范围，具体组由初始化阶段填入。
  RGWBucketSyncFlowManager(CephContext *_cct,
                           const rgw_zone_id& _zone_id,
                           std::optional<rgw_bucket> _bucket,
                           const RGWBucketSyncFlowManager *_parent);

  // 先合并父级再应用本级，真值要求只纳入启用项并执行禁止项。
  void reflect(const DoutPrefixProvider *dpp, std::optional<rgw_bucket> effective_bucket,
               pipe_set *flow_by_source,
               pipe_set *flow_by_dest,  
               bool only_enabled) const;

};

static inline std::ostream& operator<<(std::ostream& os, const RGWBucketSyncFlowManager::endpoints_pair& e) {
  os << e.dest << " -> " << e.source;
  return os;
}

// 为站点或具体桶提供直接策略、关联提示与导入导出判定。
class RGWBucketSyncPolicyHandler {
  // 根级缺少新策略时设置，子级沿用该来源标志。
  bool legacy_config{false};
  // 子处理器借用根处理器，不能延长父级寿命。
  const RGWBucketSyncPolicyHandler *parent{nullptr};
  // 提供站点配置和模块导出能力。
  RGWSI_Zone *zone_svc;
  // 负责按桶读取跨桶关联提示。
  RGWSI_Bucket_Sync *bucket_sync_svc;
  // 根处理器选定的观察站点，子管理器从父级取值。
  rgw_zone_id zone_id;
  // 仅完整桶构造路径保存元数据，日志标志查询依赖它。
  std::optional<RGWBucketInfo> bucket_info;
  // 与桶信息一起移入的属性快照。
  std::optional<std::map<std::string, bufferlist> > bucket_attrs;
  // 轻量子处理器也会持有桶标识。
  std::optional<rgw_bucket> bucket;
  // 独占本层拓扑，父级拓扑由父处理器拥有。
  std::unique_ptr<RGWBucketSyncFlowManager> flow_mgr;
  // 本层声明或兼容转换得到的策略，尚未合并父级。
  rgw_sync_policy_info sync_policy;

  // 合并后由本站拉取的直接规则。
  RGWBucketSyncFlowManager::pipe_set source_pipes;
  // 合并后以本站为源的直接规则。
  RGWBucketSyncFlowManager::pipe_set target_pipes;

  // 以来源站点分组的入站执行入口。
  std::map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set> sources; /* source pipes by source zone id */
  // 以目标站点分组的出站执行入口。
  std::map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set> targets; /* target pipes by target zone id */

  // 直接来源去重后的站点清单。
  std::set<rgw_zone_id> source_zones;
  // 直接目标去重后的站点清单。
  std::set<rgw_zone_id> target_zones;

  // 需要从对端策略确认的潜在源桶。
  std::set<rgw_bucket> source_hints;
  // 需要从对端策略确认的潜在目标桶。
  std::set<rgw_bucket> target_hints;
  // 从对端出站规则反查到的本地入站关系。
  std::set<rgw_sync_bucket_pipe> resolved_sources;
  // 从对端入站规则反查到的本地出站关系。
  std::set<rgw_sync_bucket_pipe> resolved_dests;


  // 有接收方即可判定本站处于源端。
  bool bucket_is_sync_source() const {
    return !targets.empty() || !resolved_dests.empty();
  }

  // 有提供方即可判定本站处于目标端。
  bool bucket_is_sync_target() const {
    return !sources.empty() || !resolved_sources.empty();
  }

  // 保存完整桶快照并接管属性。
  RGWBucketSyncPolicyHandler(const RGWBucketSyncPolicyHandler *_parent,
                             const RGWBucketInfo& _bucket_info,
                             std::map<std::string, bufferlist>&& _bucket_attrs);

  // 只为指定桶解析策略，不加载桶属性。
  RGWBucketSyncPolicyHandler(const RGWBucketSyncPolicyHandler *_parent,
                             const rgw_bucket& _bucket,
                             std::optional<rgw_sync_policy_info> _sync_policy);
public:
  // 可指定其他站点的视角，默认使用本站。
  RGWBucketSyncPolicyHandler(RGWSI_Zone *_zone_svc,
                             RGWSI_SyncModules *sync_modules_svc,
			     RGWSI_Bucket_Sync *bucket_sync_svc,
                             std::optional<rgw_zone_id> effective_zone = std::nullopt);

  // 调用者接管子对象并维持父级有效。
  RGWBucketSyncPolicyHandler *alloc_child(const RGWBucketInfo& bucket_info,
                                          std::map<std::string, bufferlist>&& bucket_attrs) const;
  // 仅持有桶标识时走轻量构造路径。
  RGWBucketSyncPolicyHandler *alloc_child(const rgw_bucket& bucket,
                                          std::optional<rgw_sync_policy_info> sync_policy) const;

  // 读取提示失败会返回负错误码，成功后直接规则可查。
  int init(const DoutPrefixProvider *dpp, optional_yield y);

  // 按非空输出指针分别返回管道、分组和站点清单。
  void reflect(const DoutPrefixProvider *dpp, RGWBucketSyncFlowManager::pipe_set *psource_pipes,
               RGWBucketSyncFlowManager::pipe_set *ptarget_pipes,
               std::map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set> *psources,
               std::map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set> *ptargets,
               std::set<rgw_zone_id> *psource_zones,
               std::set<rgw_zone_id> *ptarget_zones,
               bool only_enabled) const;

  // 接管服务已按本地视角翻转方向的反查结果。
  void set_resolved_hints(std::set<rgw_sync_bucket_pipe>&& _resolved_sources,
                          std::set<rgw_sync_bucket_pipe>&& _resolved_dests) {
    resolved_sources = std::move(_resolved_sources);
    resolved_dests = std::move(_resolved_dests);
  }

  // 借阅反查来源，不含直接配置。
  const std::set<rgw_sync_bucket_pipe>& get_resolved_source_hints() {
    return resolved_sources;
  }

  // 借阅反查目标，不含直接配置。
  const std::set<rgw_sync_bucket_pipe>& get_resolved_dest_hints() {
    return resolved_dests;
  }

  // 只列直接入站规则涉及的站点。
  const std::set<rgw_zone_id>& get_source_zones() const {
    return source_zones;
  }

  // 只列直接出站规则涉及的站点。
  const std::set<rgw_zone_id>& get_target_zones() const {
    return target_zones;
  }

  // 按来源站点借阅直接管道集合。
  const  std::map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set>& get_sources() {
    return sources;
  }

  // 按值汇集直接来源和反查来源。
  std::multimap<rgw_zone_id, rgw_sync_bucket_pipe> get_all_sources() const;
  // 按值汇集直接目标和反查目标。
  std::multimap<rgw_zone_id, rgw_sync_bucket_pipe> get_all_dests() const;
  // 仅汇集指定接收站点的两类目标。
  std::multimap<rgw_zone_id, rgw_sync_bucket_pipe> get_all_dests_in_zone(const rgw_zone_id& zone_id) const;

  // 按目标站点借阅直接管道集合。
  const std::map<rgw_zone_id, RGWBucketSyncFlowManager::pipe_set>& get_targets() {
    return targets;
  }

  // 调用者需检查构造时是否提供了元数据。
  const std::optional<RGWBucketInfo>& get_bucket_info() const {
    return bucket_info;
  }

  // 返回可选属性快照，避免复制所有属性值。
  const std::optional<std::map<std::string, bufferlist> >& get_bucket_attrs() const {
    return bucket_attrs;
  }

  // 输出指针借用内部集合，寿命受处理器限制。
  void get_pipes(RGWBucketSyncFlowManager::pipe_set **_sources, RGWBucketSyncFlowManager::pipe_set **_targets) { /* return raw pipes (with zone name) */
    *_sources = &source_pipes;
    *_targets = &target_pipes;
  }
  // 按可选对端过滤后向两个集合追加直接关系。
  void get_pipes(std::set<rgw_sync_bucket_pipe> *sources, std::set<rgw_sync_bucket_pipe> *targets,
                 std::optional<rgw_sync_bucket_entity> filter_peer);

  // 供服务枚举待反查的源桶。
  const std::set<rgw_bucket>& get_source_hints() const {
    return source_hints;
  }

  // 供服务枚举待反查的目标桶。
  const std::set<rgw_bucket>& get_target_hints() const {
    return target_hints;
  }

  // 对象须通过桶级判断并命中直接目标的前缀和标签。
  bool bucket_exports_object(const std::string& obj_name, const RGWObjTags& tags) const;
  // 日志标志回退路径要求具备完整桶信息。
  bool bucket_exports_data() const;
  // 直接或反查的来源均可赋予导入角色。
  bool bucket_imports_data() const;

  // 返回本层策略，合并结果需从管道接口获取。
  const rgw_sync_policy_info& get_sync_policy() const {
    return sync_policy;
  }

  // 标识是否经过旧配置兼容路径。
  bool is_legacy_config() const {
    return legacy_config;
  }
};

// 一项同步工作从源分片读出并写往目标桶。
struct rgw_bucket_sync_pair_info {
  // 共享本次端点对的对象过滤规则。
  RGWBucketSyncFlowManager::pipe_handler handler; /* responsible for sync filters */
  // 源桶与分片编号共同定位读取范围。
  rgw_bucket_shard source_bs;
  // 目标桶可以与源桶异名。
  rgw_bucket dest_bucket;
};

inline std::ostream& operator<<(std::ostream& out, const rgw_bucket_sync_pair_info& p) {
  if (p.source_bs.bucket == p.dest_bucket) {
    return out << p.source_bs;
  }
  return out << p.source_bs << "->" << p.dest_bucket;
}

// 同步期间把端点和两端元数据快照保存在一起。
struct rgw_bucket_sync_pipe {
  // 当前分片任务的方向和过滤入口。
  rgw_bucket_sync_pair_info info;
  // 源桶元数据用于解释读取侧配置。
  RGWBucketInfo source_bucket_info;
  // 源端属性与源桶信息配套保存。
  std::map<std::string, bufferlist> source_bucket_attrs;
  // 目标桶元数据描述写入侧配置。
  RGWBucketInfo dest_bucket_info;
  // 目标端属性独立于源端属性。
  std::map<std::string, bufferlist> dest_bucket_attrs;

  // 返回共享指针本身的引用，调用方可替换当前处理器的绑定。
  RGWBucketSyncFlowManager::pipe_rules_ref& get_rules() {
    return info.handler.rules;
  }
};

inline std::ostream& operator<<(std::ostream& out, const rgw_bucket_sync_pipe& p) {
  return out << p.info;
}
