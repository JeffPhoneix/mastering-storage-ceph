// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <ostream>
#include "rgw_zone_types.h"
#include "rgw_common.h"
#include "rgw_sal_fwd.h"
#include "rgw_sync_policy.h"


// 本地站点参数把共享的放置规则映射到实际池，并保存系统凭据。
struct RGWZoneParams {
  // 用于关联站点组成员，改名后仍按此标识查找。
  std::string id;
  // 新建时作为默认池名前缀。
  std::string name;
  // 桶元数据使用的根位置。
  rgw_pool domain_root;
  // 网关间控制通知使用的池。
  rgw_pool control_pool;
  // 回收队列所在位置，供 RADOS 初始化回收上下文。
  rgw_pool gc_pool;
  // 生命周期任务使用独立的池或命名空间。
  rgw_pool lc_pool;
  // 元数据日志及分片同步进度对象使用的日志池。
  rgw_pool log_pool;
  // 单独保留意图日志的存储位置。
  rgw_pool intent_log_pool;
  // 用量统计日志与同步日志分别寻址。
  rgw_pool usage_log_pool;
  // 按访问密钥查找用户的索引。
  rgw_pool user_keys_pool;
  // 按邮件地址查找用户的索引。
  rgw_pool user_email_pool;
  // 供 Swift 用户名反查使用。
  rgw_pool user_swift_pool;
  // 按用户标识读取用户记录。
  rgw_pool user_uid_pool;
  // 保存角色元数据。
  rgw_pool roles_pool;
  // 存放桶索引重分片任务。
  rgw_pool reshard_pool;
  // 保存一次性口令相关信息。
  rgw_pool otp_pool;
  // 身份提供方元数据的存储位置。
  rgw_pool oidc_pool;
  // 持久通知队列与主题定义分开存放。
  rgw_pool notif_pool;
  // 保存通知主题元数据。
  rgw_pool topics_pool;
  // 账户记录的存储位置。
  rgw_pool account_pool;
  // 用户组记录与站点组配置各自寻址。
  rgw_pool group_pool;
  // 去重功能使用的站点池。
  rgw_pool dedup_pool;
  // 桶访问日志使用的存储位置。
  rgw_pool bucket_logging_pool;
  // 向量相关元数据使用的池。
  rgw_pool vector_pool;

  // 供站点间请求认证，导出本地参数时会包含密钥。
  RGWAccessKey system_key;

  // 键为组内放置目标名，值给出本站点索引池和各存储类的数据池。
  std::map<std::string, RGWZonePlacementInfo> placement_pools;

  // 未预选域时可凭此标识反查所属域。
  std::string realm_id;

  // 保留分层模块的结构化配置。
  JSONFormattable tier_config;

  // 对象恢复任务使用的池。
  rgw_pool restore_pool;

  // 留给配置存储读取或解码填充。
  RGWZoneParams() {}
  // 仅指定名称时可在创建阶段补齐标识。
  explicit RGWZoneParams(const std::string& _name) : name(_name){}
  // 以已有站点身份初始化，暂不指定域。
  RGWZoneParams(const rgw_zone_id& _id, const std::string& _name) : id(_id.id), name(_name) {}
  // 同时记录所属域，供写入域内默认站点时使用。
  RGWZoneParams(const rgw_zone_id& _id, const std::string& _name, const std::string& _realm_id)
    : id(_id.id), name(_name), realm_id(_realm_id) {}

  // 返回配置内的名称引用。
  const std::string& get_name() const { return name; }
  // 提供与组成员表匹配的标识。
  const std::string& get_id() const { return id; }

  // 只改内存名称，已有池名保持原值。
  void set_name(const std::string& _name) { name = _name;}
  // 直接指定身份，不联动组内索引。
  void set_id(const std::string& _id) { id = _id;}
  // 清空后创建路径可重新分配标识。
  void clear_id() { id.clear(); }

  // 返回站点配置对象所在的根池。
  rgw_pool get_pool(CephContext *cct) const;

  // 依次按目标和存储类选压缩算法，缺省返回 none。
  const std::string& get_compression_type(const rgw_placement_rule& placement_rule) const;
  
  // 按历史字段顺序写入第十九版，不能按成员声明顺序重排。
  void encode(bufferlist& bl) const {
    ENCODE_START(19, 1, bl);
    // 旧格式开头依次保存根池、控制池、回收池和日志位置。
    encode(domain_root, bl);
    encode(control_pool, bl);
    encode(gc_pool, bl);
    encode(log_pool, bl);
    encode(intent_log_pool, bl);
    encode(usage_log_pool, bl);
    // 四个用户索引按固定次序占位。
    encode(user_keys_pool, bl);
    encode(user_email_pool, bl);
    encode(user_swift_pool, bl);
    encode(user_uid_pool, bl);
    {
      // these used to be wrapped by RGWSystemMetaObj::encode(),
      // so the extra ENCODE_START/ENCODE_FINISH are preserved
      ENCODE_START(1, 1, bl);
      encode(id, bl);
      encode(name, bl);
      ENCODE_FINISH(bl);
    }
    // 身份记录之后写入系统凭据和本站点的放置映射。
    encode(system_key, bl);
    encode(placement_pools, bl);
    // 已弃用的元数据堆仍占一个池字段，避免后续字段错位。
    rgw_pool unused_metadata_heap;
    encode(unused_metadata_heap, bl);
    // 域标识后才追加生命周期池。
    encode(realm_id, bl);
    encode(lc_pool, bl);
    // 旧字符串映射写空值，完整配置写在后面的结构化字段。
    std::map<std::string, std::string, ltstr_nocase> old_tier_config;
    encode(old_tier_config, bl);
    // 保持角色、重分片和口令池在结构化配置之前。
    encode(roles_pool, bl);
    encode(reshard_pool, bl);
    encode(otp_pool, bl);
    encode(tier_config, bl);
    // 依次追加身份提供方、通知队列及各类元数据池。
    encode(oidc_pool, bl);
    encode(notif_pool, bl);
    encode(topics_pool, bl);
    encode(account_pool, bl);
    encode(group_pool, bl);
    // 第十六至十九版各在尾部增加一个池。
    encode(restore_pool, bl);
    encode(dedup_pool, bl);
    encode(bucket_logging_pool, bl);
    encode(vector_pool, bl);
    ENCODE_FINISH(bl);
  }

  // 依据写入版本消费字段，缺少的新池按旧名称约定推导。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(19, bl);
    // 先取公共池和用户索引，后续兼容分支还会引用日志池名。
    decode(domain_root, bl);
    decode(control_pool, bl);
    decode(gc_pool, bl);
    decode(log_pool, bl);
    decode(intent_log_pool, bl);
    decode(usage_log_pool, bl);
    decode(user_keys_pool, bl);
    decode(user_email_pool, bl);
    decode(user_swift_pool, bl);
    decode(user_uid_pool, bl);
    // 第六版起身份带独立封装，名称和标识可以不同。
    if (struct_v >= 6) {
      {
        // these used to be wrapped by RGWSystemMetaObj::decode(),
        // so the extra DECODE_START/DECODE_FINISH are preserved
        DECODE_START(1, bl);
        decode(id, bl);
        decode(name, bl);
        DECODE_FINISH(bl);
      }
    // 第二至五版只保存名称，第一版连名称也没有。
    } else if (struct_v >= 2) {
      decode(name, bl);
      // 让旧成员仍能按原名在标识表中找到。
      id = name;
    }
    // 第三版起才有站点间认证凭据。
    if (struct_v >= 3)
      decode(system_key, bl);
    // 第四版引入按放置目标索引的池表。
    if (struct_v >= 4)
      decode(placement_pools, bl);
    // 第五版起必须读过已废弃的占位池。
    if (struct_v >= 5) {
      rgw_pool unused_metadata_heap;
      decode(unused_metadata_heap, bl);
    }
    // 新身份格式同时记录所属域。
    if (struct_v >= 6) {
      decode(realm_id, bl);
    }
    // 第七版起允许生命周期任务使用独立位置。
    if (struct_v >= 7) {
      decode(lc_pool, bl);
    } else {
      // 旧记录沿用日志池的物理池名，切换到生命周期命名空间。
      lc_pool = log_pool.name + ":lc";
    }
    std::map<std::string, std::string, ltstr_nocase> old_tier_config;
    // 第八版起先取旧映射，供没有结构化配置的版本迁移。
    if (struct_v >= 8) {
      decode(old_tier_config, bl);
    }
    // 未记录角色池时按站点名拼出元数据池及角色命名空间。
    if (struct_v >= 9) {
      decode(roles_pool, bl);
    } else {
      roles_pool = name + ".rgw.meta:roles";
    }
    // 旧重分片任务沿用日志池中的专用命名空间。
    if (struct_v >= 10) {
      decode(reshard_pool, bl);
    } else {
      reshard_pool = log_pool.name + ":reshard";
    }
    // 第十一版起可覆盖按站点名派生的口令池。
    if (struct_v >= 11) {
      ::decode(otp_pool, bl);
    } else {
      otp_pool = name + ".rgw.otp";
    }
    // 有结构化配置时以它为准，忽略前面读出的旧映射。
    if (struct_v >= 12) {
      ::decode(tier_config, bl);
    } else {
      // 旧版本逐键迁移字符串值，保留已有配置项的名称。
      for (auto& kv : old_tier_config) {
        tier_config.set(kv.first, kv.second);
      }
    }
    // 第十三版之前从站点名推导身份提供方的位置。
    if (struct_v >= 13) {
      ::decode(oidc_pool, bl);
    } else {
      oidc_pool = name + ".rgw.meta:oidc";
    }
    // 旧通知队列默认放在日志池的通知命名空间。
    if (struct_v >= 14) {
      decode(notif_pool, bl);
    } else {
      notif_pool = log_pool.name + ":notif";
    }
    // 第十五版同时加入主题、账户和用户组三个位置。
    if (struct_v >= 15) {
      decode(topics_pool, bl);
      decode(account_pool, bl);
      decode(group_pool, bl);
    } else {
      // 旧记录让三类对象共用元数据池，以命名空间隔离。
      topics_pool = name + ".rgw.meta:topics";
      account_pool = name + ".rgw.meta:accounts";
      group_pool = name + ".rgw.meta:groups";
    }
    // 未记录恢复池时复用日志池名。
    if (struct_v >= 16) {
      decode(restore_pool, bl);
    } else {
      restore_pool = log_pool.name + ":restore";
    }
    // 去重池从第十七版开始单独保存。
    if (struct_v >= 17) {
      decode(dedup_pool, bl);
    } else {
      dedup_pool = name + ".rgw.dedup";
    }
    // 旧桶日志按日志池名补齐专用命名空间。
    if (struct_v >= 18) {
      decode(bucket_logging_pool, bl);
    } else {
      bucket_logging_pool = log_pool.name + ":logging";
    }
    // 第十九版之前向量元数据使用站点默认位置。
    if (struct_v >= 19) {
      decode(vector_pool, bl);
    } else {
      vector_pool = name + ".rgw.meta:vector";
    }
    DECODE_FINISH(bl);
  }
  // 导出包含系统凭据的本地配置。
  void dump(Formatter *f) const;
  // 从配置字段读取实际池名，缺省池名由创建流程另行处理。
  void decode_json(JSONObj *obj);
  static std::list<RGWZoneParams> generate_test_instances();

  // 按目标名复制放置配置，调用者持有自己的副本。
  bool get_placement(const std::string& placement_id, RGWZonePlacementInfo *placement) const {
    auto iter = placement_pools.find(placement_id);
    // 目标不存在时保持输出参数原值。
    if (iter == placement_pools.end()) {
      return false;
    }
    // 命中才要求输出指针有效。
    *placement = iter->second;
    return true;
  }

  /*
   * return data pool of the head object
   */
  // 为头对象选择池，显式桶布局优先于站点放置表。
  bool get_head_data_pool(const rgw_placement_rule& placement_rule, const rgw_obj& obj, rgw_pool* pool) const {
    const rgw_data_placement_target& explicit_placement = obj.bucket.explicit_placement;
    // 以显式数据池非空作为整套显式布局生效的条件。
    if (!explicit_placement.data_pool.empty()) {
      // 普通对象直接走桶指定的数据池。
      if (!obj.in_extra_data) {
        *pool = explicit_placement.data_pool;
      } else {
        // 附加数据按桶的额外池规则选址。
        *pool = explicit_placement.get_data_extra_pool();
      }
      return true;
    }
    // 没有显式布局时必须提供放置规则。
    if (placement_rule.empty()) {
      return false;
    }
    // 先定位目标，随后才区分存储类。
    auto iter = placement_pools.find(placement_rule.name);
    // 本站点没有目标时无法给出池。
    if (iter == placement_pools.end()) {
      return false;
    }
    // 普通数据按类选池，未找到该类时可回退到标准类。
    if (!obj.in_extra_data) {
      *pool = iter->second.get_data_pool(placement_rule.storage_class);
    } else {
      // 额外池未配置时取标准类数据池。
      *pool = iter->second.get_data_extra_pool();
    }
    // 成功表示完成选择，所选池仍可能为空。
    return true;
  }

  // 校验目标及存储类是否存在，区别于允许回退的选池操作。
  bool valid_placement(const rgw_placement_rule& rule) const {
    auto iter = placement_pools.find(rule.name);
    // 缺少目标时不再查询存储类。
    if (iter == placement_pools.end()) {
      return false;
    }
    // 空类名直接通过，显式类名才要求在目标的类表中存在。
    return iter->second.storage_class_exists(rule.storage_class);
  }
};
WRITE_CLASS_ENCODER(RGWZoneParams)

// 站点组保存跨站点共享的成员、路由、放置目标和同步策略。
struct RGWZoneGroup {
  // 周期映射按此标识保存组快照。
  std::string id;
  // 本地配置存储按名称建立反查索引。
  std::string name;
  // 供客户端区域名匹配和周期内的二级索引使用。
  std::string api_name;
  // 组级地址优先于组内主站点的地址。
  std::list<std::string> endpoints;
  // 标记本组是否为域的主组。
  bool is_master = false;

  // 指向本组的主站点，只有主组的主站点才是元数据主站。
  rgw_zone_id master_zone;
  // 按站点标识持有成员的公开配置。
  std::map<rgw_zone_id, RGWZone> zones;

  // 组定义可用目标，各站点自行指定对应物理池。
  std::map<std::string, RGWZoneGroupPlacementTarget> placement_targets;
  // 没有另选目标时使用的放置规则。
  rgw_placement_rule default_placement;

  // 普通请求使用的域名列表。
  std::list<std::string> hostnames;
  // 网站访问使用独立的域名列表。
  std::list<std::string> hostnames_s3website;
  // TODO: Maybe convert hostnames to a map<std::string,std::list<std::string>> for
  // endpoint_type->hostnames
/*
20:05 < _robbat21irssi> maybe I do something like: if (hostname_map.empty()) { populate all map keys from hostnames; };
20:05 < _robbat21irssi> but that's a later compatability migration planning bit
20:06 < yehudasa> more like if (!hostnames.empty()) {
20:06 < yehudasa> for (std::list<std::string>::iterator iter = hostnames.begin(); iter != hostnames.end(); ++iter) {
20:06 < yehudasa> hostname_map["s3"].append(iter->second);
20:07 < yehudasa> hostname_map["s3website"].append(iter->second);
20:07 < yehudasa> s/append/push_back/g
20:08 < _robbat21irssi> inner loop over APIs
20:08 < yehudasa> yeah, probably
20:08 < _robbat21irssi> s3, s3website, swift, swith_auth, swift_website
*/
  // 按接口划分的域名表未写入下方二进制格式。
  std::map<std::string, std::list<std::string> > api_hostname_map;
  // 接口地址表也不在该格式的持久化字段中。
  std::map<std::string, std::list<std::string> > api_endpoints_map;

  // 汇总周期时用此字段排除其他域的组。
  std::string realm_id;

  // 定义组级同步关系及规则。
  rgw_sync_policy_info sync_policy;
  // 组实际启用的能力，约束成员能够移除的支持项。
  rgw::zone_features::set enabled_features;
  // 借用进程上下文，不随站点组编码。
  CephContext *cct{nullptr};

  // 默认构造的组没有主组身份。
  RGWZoneGroup(): is_master(false){}
  // 用已有标识和名称初始化组。
  RGWZoneGroup(const std::string &_id, const std::string &_name):id(_id), name(_name) {}
  // 只给名称时由创建流程分配标识。
  explicit RGWZoneGroup(const std::string &_name):name(_name) {}
  // 建组时指定域、主组角色和对外地址。
  RGWZoneGroup(const std::string &_name, bool _is_master, const std::string& _realm_id,
               const std::list<std::string>& _endpoints)
    : name(_name), endpoints(_endpoints), is_master(_is_master), realm_id(_realm_id) {}

  // 提供配置名称供按名查找。
  const std::string& get_name() const { return name; }
  // 提供周期主索引使用的组标识。
  const std::string& get_id() const { return id; }

  // 改动内存名称后仍需维护存储中的名称索引。
  void set_name(const std::string& _name) { name = _name;}
  // 设置组身份，已生成的周期映射需另行更新。
  void set_id(const std::string& _id) { id = _id;}
  // 清除身份后可在创建时生成新标识。
  void clear_id() { id.clear(); }

  // 只检查组在域中的角色。
  bool is_master_zonegroup() const { return is_master;}

  // 按第六版格式保存组快照，包含成员各自声明的能力。
  void encode(bufferlist& bl) const {
    ENCODE_START(6, 1, bl);
    // 先保存组路由和主从关系。
    encode(name, bl);
    encode(api_name, bl);
    encode(is_master, bl);
    encode(endpoints, bl);
    encode(master_zone, bl);
    // 成员表之后是可选目标和默认规则。
    encode(zones, bl);
    encode(placement_targets, bl);
    encode(default_placement, bl);
    // 两类域名分别占用历史字段。
    encode(hostnames, bl);
    encode(hostnames_s3website, bl);
    {
      // these used to be wrapped by RGWSystemMetaObj::encode(),
      // so the extra ENCODE_START/ENCODE_FINISH are preserved
      ENCODE_START(1, 1, bl);
      encode(id, bl);
      encode(name, bl);
      ENCODE_FINISH(bl);
    }
    // 身份封装之后追加域、同步策略和已启用能力。
    encode(realm_id, bl);
    encode(sync_policy, bl);
    encode(enabled_features, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本恢复组快照，旧记录不自动套用新建组的能力清单。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(6, bl);
    // 先读取所有版本共有的路由、成员和放置规则。
    decode(name, bl);
    decode(api_name, bl);
    decode(is_master, bl);
    decode(endpoints, bl);
    decode(master_zone, bl);
    decode(zones, bl);
    decode(placement_targets, bl);
    decode(default_placement, bl);
    // 第二版开始记录普通域名。
    if (struct_v >= 2) {
      decode(hostnames, bl);
    }
    // 第三版才单列网站域名。
    if (struct_v >= 3) {
      decode(hostnames_s3website, bl);
    }
    // 第四版起从嵌套记录恢复独立标识和名称。
    if (struct_v >= 4) {
    {
      // these used to be wrapped by RGWSystemMetaObj::decode(),
      // so the extra DECODE_START/DECODE_FINISH are preserved
      DECODE_START(1, bl);
      decode(id, bl);
      decode(name, bl);
      DECODE_FINISH(bl);
    }
      // 域标识紧随嵌套身份记录。
      decode(realm_id, bl);
    } else {
      // 早期格式以组名充当标识。
      id = name;
    }
    // 第五版开始携带组级同步策略。
    if (struct_v >= 5) {
      decode(sync_policy, bl);
    }
    // 只有第六版及以后才从记录读取能力开关。
    if (struct_v >= 6) {
      decode(enabled_features, bl);
    }
    DECODE_FINISH(bl);
  }

  // 主组还可匹配旧配置中留空的组标识。
  int equals(const std::string& other_zonegroup) const;
  // 查询组配置所在的根池。
  rgw_pool get_pool(CephContext *cct) const;

  // 导出周期交换所需的组配置。
  void dump(Formatter *f) const;
  // 按成员标识和目标名称重建两张索引。
  void decode_json(JSONObj *obj);
  static std::list<RGWZoneGroup> generate_test_instances();

  // 仅查询组内已启用项，不查询程序的全量支持清单。
  bool supports(std::string_view feature) const {
    return enabled_features.contains(feature);
  }
};
WRITE_CLASS_ENCODER(RGWZoneGroup)

// 周期内的拓扑快照，同时维护组标识、接口名和站点短标识索引。
struct RGWPeriodMap
{
  // 标识这份拓扑所属的周期。
  std::string id;
  // 以组标识为键持有完整组配置。
  std::map<std::string, RGWZoneGroup> zonegroups;
  // 按接口名另存组副本，二进制解码后重建。
  std::map<std::string, RGWZoneGroup> zonegroups_by_api;
  // 从站点完整标识映射到非零的三十二位短标识。
  std::map<std::string, uint32_t> short_zone_ids;

  // 记录主组标识，更新时用于拒绝第二个主组。
  std::string master_zonegroup;

  // 只写主表、主组标识和短标识表。
  void encode(bufferlist& bl) const;
  // 恢复主表后重新生成接口名索引。
  void decode(bufferlist::const_iterator& bl);

  // 合并一组并检查主组唯一性及短标识碰撞，失败可能已改变主表。
  int update(const RGWZoneGroup& zonegroup, CephContext *cct);

  // 以组数组和短标识映射交换拓扑。
  void dump(Formatter *f) const;
  // 兼容旧区域字段，不执行二进制解码的索引重建。
  void decode_json(JSONObj *obj);

  // 清除组及主组选择，短标识表由更新周期时另行清空。
  void reset() {
    zonegroups.clear();
    zonegroups_by_api.clear();
    master_zonegroup.clear();
  }

  // 返回零表示查不到该站点。
  uint32_t get_zone_short_id(const std::string& zone_id) const;

  // 命中后同时复制所属组和成员配置。
  bool find_zone_by_id(const rgw_zone_id& zone_id,
                       RGWZoneGroup *zonegroup,
                       RGWZone *zone) const;
  // 按名称遍历，调用者传入的是站点名。
  bool find_zone_by_name(const std::string& zone_id,
                       RGWZoneGroup *zonegroup,
                       RGWZone *zone) const;
};
WRITE_CLASS_ENCODER(RGWPeriodMap)

// 随周期传播的配额和限流配置，可独立写回域配置对象。
struct RGWPeriodConfig
{
  // 分别保存桶和用户的配额。
  RGWQuota quota;
  // 对用户维度生效的限流参数。
  RGWRateLimitInfo user_ratelimit;
  // 对桶维度生效的限流参数。
  RGWRateLimitInfo bucket_ratelimit;
  // rate limit unauthenticated user
  // 未认证请求使用独立额度。
  RGWRateLimitInfo anon_ratelimit;
  // 账户维度的限流从第三版开始保存。
  RGWRateLimitInfo account_ratelimit;

  // 写入时保持桶在用户之前，顺序与成员声明不同。
  void encode(bufferlist& bl) const {
    ENCODE_START(3, 1, bl);
    // 旧版读取器仍可读取开头两类配额。
    encode(quota.bucket_quota, bl);
    encode(quota.user_quota, bl);
    // 后续按桶、用户、匿名请求和账户依次写入限流参数。
    encode(bucket_ratelimit, bl);
    encode(user_ratelimit, bl);
    encode(anon_ratelimit, bl);
    encode(account_ratelimit, bl);
    ENCODE_FINISH(bl);
  }

  // 依据版本区分只有配额和包含限流的记录。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(3, bl);
    decode(quota.bucket_quota, bl);
    decode(quota.user_quota, bl);
    // 第二版一次引入前三种限流维度。
    if (struct_v >= 2) {
      decode(bucket_ratelimit, bl);
      decode(user_ratelimit, bl);
      decode(anon_ratelimit, bl);
    }
    // 旧记录没有账户限流字段可读。
    if (struct_v >= 3) {
      decode(account_ratelimit, bl);
    }
    DECODE_FINISH(bl);
  }

  // 用独立键名导出各类配额和限流。
  void dump(Formatter *f) const;
  // 导入域内共享的限制参数。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(RGWPeriodConfig)

class RGWRealm;
class RGWPeriod;
namespace rgw {class SiteConfig;}

// 域记录指向当前周期，版本号用于拒绝过期切换。
class RGWRealm
{
public:
  // 用于关联周期和域内默认配置的持久标识。
  std::string id;
  // 供名称索引定位域对象。
  std::string name;

  // 指向当前周期标识，具体修订号另查最新记录。
  std::string current_period;
  // 每次切换到新周期才递增的域代次。
  epoch_t epoch{0}; //< realm epoch, incremented for each new period

public:
  // 初始代次为零，尚未绑定周期。
  RGWRealm() {}
  // 可只指定标识，名称留待后续读取。
  RGWRealm(const std::string& _id, const std::string& _name = "") : id(_id), name(_name) {}

  // 提供域的当前名称。
  const std::string& get_name() const { return name; }
  // 返回配置对象关联使用的域标识。
  const std::string& get_id() const { return id; }

  // 仅修改名称字段，持久化改名还要更新名称索引。
  void set_name(const std::string& _name) { name = _name;}
  // 设置域身份，不自动迁移已有周期。
  void set_id(const std::string& _id) { id = _id;}
  // 创建新域时可清空标识交由创建流程生成。
  void clear_id() { id.clear(); }

  // 将域身份与当前周期指针一起保存。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    {
      // these used to be wrapped by RGWSystemMetaObj::encode(),
      // so the extra ENCODE_START/ENCODE_FINISH are preserved
      ENCODE_START(1, 1, bl);
      encode(id, bl);
      encode(name, bl);
      ENCODE_FINISH(bl);
    }
    // 周期标识和域代次必须一起恢复，才能校验后续切换。
    encode(current_period, bl);
    encode(epoch, bl);
    ENCODE_FINISH(bl);
  }

  // 先读旧身份封装，再恢复域指向的周期。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    {
      // these used to be wrapped by RGWSystemMetaObj::decode(),
      // so the extra DECODE_START/DECODE_FINISH are preserved
      DECODE_START(1, bl);
      decode(id, bl);
      decode(name, bl);
      DECODE_FINISH(bl);
    }
    // 这里读取域代次，不读取周期内部修订号。
    decode(current_period, bl);
    decode(epoch, bl);
    DECODE_FINISH(bl);
  }

  // TODO: use ConfigStore for watch/notify,
  // After refactoring RGWRealmWatcher and RGWRealmReloader, get_pool and get_info_oid_prefix will be removed.
  // 返回域监听和通知所用的配置池。
  rgw_pool get_pool(CephContext *cct) const;
  // 提供拼接域信息对象名所需的前缀。
  const std::string& get_info_oid_prefix(bool old_format = false) const;

  // 导出域身份和当前周期指向。
  void dump(Formatter *f) const;
  // 读取域记录，周期内容仍需单独加载。
  void decode_json(JSONObj *obj);
  static std::list<RGWRealm> generate_test_instances();

  // 返回当前周期标识的借用引用。
  const std::string& get_current_period() const {
    return current_period;
  }
  // 同时清除指向与代次，恢复未绑定状态。
  void clear_current_period_and_epoch() {
    current_period.clear();
    epoch = 0;
  }
  // 查询当前域代次。
  epoch_t get_epoch() const { return epoch; }

  // 构造监听域变更的控制对象名。
  std::string get_control_oid() const;

  // 读取当前周期后查站点，返回码报告读取错误，是否命中另由输出标记表示。
  int find_zone(const DoutPrefixProvider *dpp,
                const rgw_zone_id& zid,
                RGWPeriod *pperiod,
                RGWZoneGroup *pzonegroup,
                bool *pfound,
                rgw::sal::ConfigStore* cfgstore,
                optional_yield y) const;
};
WRITE_CLASS_ENCODER(RGWRealm)

// 每个周期独立保存最新修订号，按标识读取时据此定位版本。
struct RGWPeriodLatestEpochInfo {
  // 零为初值，新周期从一开始写入。
  epoch_t epoch = 0;

  // 将最新修订号写入独立的版本记录。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(epoch, bl);
    ENCODE_FINISH(bl);
  }

  // 从记录恢复修订号，周期内容需另读。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(epoch, bl);
    DECODE_FINISH(bl);
  }

  // 以最新修订号字段导出版本记录。
  void dump(Formatter *f) const;
  // 导入同一周期的最新修订号。
  void decode_json(JSONObj *obj);
  static std::list<RGWPeriodLatestEpochInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWPeriodLatestEpochInfo)


// 周期承载跨站点分发的配置和换主时的元数据同步边界。
/*
 * The RGWPeriod object contains the entire configuration of a
 * RGWRealm, including its RGWZoneGroups and RGWZones. Consistency of
 * this configuration is maintained across all zones by passing around
 * the RGWPeriod object in its JSON representation.
 *
 * If a new configuration changes which zone is the metadata master
 * zone (i.e., master zone of the master zonegroup), then a new
 * RGWPeriod::id (a uuid) is generated, its RGWPeriod::realm_epoch is
 * incremented, and the RGWRealm object is updated to reflect that new
 * current_period id and epoch. If the configuration changes BUT which
 * zone is the metadata master does NOT change, then only the
 * RGWPeriod::epoch is incremented (and the RGWPeriod::id remains the
 * same).
 *
 * When a new RGWPeriod is created with a new RGWPeriod::id (uuid), it
 * is linked back to its predecessor RGWPeriod through the
 * RGWPeriod::predecessor_uuid field, thus creating a "linked
 * list"-like structure of RGWPeriods back to the cluster's creation.
 */
class RGWPeriod
{
public:
  // 已提交周期使用唯一标识，暂存期使用域派生的名称。
  std::string id; //< a uuid
  // 同一周期内部的配置修订号。
  epoch_t epoch{0};
  // 指向前一周期，暂存时记录所依据的当前周期。
  std::string predecessor_uuid;
  // 下标为元数据日志分片号，供同步端限制前一周期的回放范围。
  std::vector<std::string> sync_status;
  // 保存这次修订中的组和站点布局。
  RGWPeriodMap period_map;
  // 与布局一起发布的配额和限流快照。
  RGWPeriodConfig period_config;
  // 域内承担元数据主控职责的组标识。
  std::string master_zonegroup;
  // 提交请求必须送达拟议配置指定的主站点。
  rgw_zone_id master_zone;

  // 将周期关联到所属域。
  std::string realm_id;
  // 新周期从第一代起计，普通修订沿用原代次。
  epoch_t realm_epoch{1}; //< realm epoch when period was made current

  // 换主时采集分片游标，允许强制跳过落后检查时可能留下空游标。
  // gather the metadata sync status for each shard; only for use on master zone
  int update_sync_status(const DoutPrefixProvider *dpp, 
                         rgw::sal::Driver* driver,
                         const RGWPeriod &current_period,
                         std::ostream& error_stream, bool force_if_stale);

public:
  // 创建空快照，待组装或从存储读取。
  RGWPeriod() {}

  // 指定周期身份，可同时指定内部修订号。
  explicit RGWPeriod(const std::string& period_id, epoch_t _epoch = 0)
    : id(period_id), epoch(_epoch) {}

  // 返回周期标识，区分不同主站任期。
  const std::string& get_id() const { return id; }
  // 获取同一周期内的修订号。
  epoch_t get_epoch() const { return epoch; }
  // 获取周期在域历史中的代次。
  epoch_t get_realm_epoch() const { return realm_epoch; }
  // 供沿历史链查找前一周期。
  const std::string& get_predecessor() const { return predecessor_uuid; }
  // 提供元数据主站点标识。
  const rgw_zone_id& get_master_zone() const { return master_zone; }
  // 返回主站点所属组的标识。
  const std::string& get_master_zonegroup() const { return master_zonegroup; }
  // 获取查找域记录所需的标识。
  const std::string& get_realm() const { return realm_id; }
  // 借用拓扑，生命周期受本周期对象限制。
  const RGWPeriodMap& get_map() const { return period_map; }
  // 允许组装周期时修改配额及限流。
  RGWPeriodConfig& get_config() { return period_config; }
  // 读取共享配置时保留只读约束。
  const RGWPeriodConfig& get_config() const { return period_config; }
  // 供同步协程按分片读取上一周期的回放上界。
  const std::vector<std::string>& get_sync_status() const { return sync_status; }
  // 定位周期记录所在的根池。
  rgw_pool get_pool(CephContext *cct) const;
  // 提供周期信息对象名前缀。
  const std::string& get_info_oid_prefix() const;

  // 将用户配额复制进待发布快照。
  void set_user_quota(RGWQuotaInfo& user_quota) {
    period_config.quota.user_quota = user_quota;
  }

  // 桶配额独立于用户配额更新。
  void set_bucket_quota(RGWQuotaInfo& bucket_quota) {
    period_config.quota.bucket_quota = bucket_quota;
  }

  // 保持周期与内嵌拓扑使用同一标识。
  void set_id(const std::string& _id) {
    this->id = _id;
    period_map.id = _id;
  }
  // 只修改周期内的版本号。
  void set_epoch(epoch_t epoch) { this->epoch = epoch; }
  // 设置跨周期比较使用的域代次。
  void set_realm_epoch(epoch_t epoch) { realm_epoch = epoch; }

  // 指定历史链的前驱周期。
  void set_predecessor(const std::string& predecessor)
  {
    predecessor_uuid = predecessor;
  }

  // 绑定所属域，不改域的当前周期指针。
  void set_realm_id(const std::string& _realm_id) {
    realm_id = _realm_id;
  }

  // 按组标识提取配置副本，空标识改查键名 default，未找到返回负错误码。
  int get_zonegroup(RGWZoneGroup& zonegroup,
		    const std::string& zonegroup_id) const;

  // 空拓扑也满足至多一个组的条件。
  bool is_single_zonegroup() const
  {
      return (period_map.zonegroups.size() <= 1);
  }

  /*
    returns true if there are several zone groups with a least one zone
   */
  // 判断是否至少有两个包含成员的组。
  bool is_multi_zonegroups_with_zones() const
  {
    int count = 0;
    // 遍历组快照，忽略空组。
    for (const auto& zg:  period_map.zonegroups) {
      if (zg.second.zones.size() > 0) {
	// 比较递增前的计数，第二个非空组即足以确定结果。
	if (count++ > 0) {
	  return true;
	}
      }
    }
    return false;
  }

  // 查到成员后将所属组复制给调用者。
  bool find_zone(const DoutPrefixProvider *dpp,
                const rgw_zone_id& zid,
                RGWZoneGroup *pzonegroup,
                optional_yield y) const;

  // 将版本链、游标、拓扑和域配置作为一份快照编码。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    // 同时保存周期内修订号与跨周期代次。
    encode(id, bl);
    encode(epoch, bl);
    encode(realm_epoch, bl);
    // 前驱标识后紧跟换主时采集的各分片边界。
    encode(predecessor_uuid, bl);
    encode(sync_status, bl);
    // 先写完整拓扑，再写显式主站和主组标识。
    encode(period_map, bl);
    encode(master_zone, bl);
    encode(master_zonegroup, bl);
    // 共享配置和域归属位于快照末尾。
    encode(period_config, bl);
    encode(realm_id, bl);
    // 为已删除的域名字段保留空字符串位置。
    std::string realm_name; // removed
    encode(realm_name, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入顺序恢复周期，读取本身不发布配置。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先恢复身份和两个层级的版本号。
    decode(id, bl);
    decode(epoch, bl);
    decode(realm_epoch, bl);
    // 沿前驱关系解释同步上界所对应的日志周期。
    decode(predecessor_uuid, bl);
    decode(sync_status, bl);
    // 还原拓扑后独立读取主站点与主组字段。
    decode(period_map, bl);
    decode(master_zone, bl);
    decode(master_zonegroup, bl);
    // 恢复域级限制和归属标识。
    decode(period_config, bl);
    decode(realm_id, bl);
    // 消费废弃的域名字段，避免影响后续解码。
    std::string realm_name; // removed
    decode(realm_name, bl);
    DECODE_FINISH(bl);
  }
  // 导出站点之间传递的周期快照。
  void dump(Formatter *f) const;
  // 从收到的配置重建快照，提交前仍须检查版本。
  void decode_json(JSONObj *obj);
  static std::list<RGWPeriod> generate_test_instances();

  // 同一域的待提交修改共用固定暂存标识。
  static std::string get_staging_id(const std::string& realm_id) {
    return realm_id + ":staging";
  }
};
WRITE_CLASS_ENCODER(RGWPeriod)

namespace rgw {

// 按标识、名称、默认值的优先级选一种读取方式，可同时取得写入器。
/// Look up a realm by its id. If no id is given, look it up by name.
/// If no name is given, fall back to the cluster's default realm.
int read_realm(const DoutPrefixProvider* dpp, optional_yield y,
               sal::ConfigStore* cfgstore,
               std::string_view realm_id,
               std::string_view realm_name,
               RGWRealm& info,
               std::unique_ptr<sal::RealmWriter>* writer = nullptr);

// 创建域并关联已有或新建的初始周期，多个写入步骤可能部分成功。
/// Create a realm and its initial period. If the info.id is empty, a
/// random uuid will be generated.
int create_realm(const DoutPrefixProvider* dpp, optional_yield y,
                 sal::ConfigStore* cfgstore, bool exclusive,
                 RGWRealm& info,
                 std::unique_ptr<sal::RealmWriter>* writer = nullptr);

// 排他写只允许填补尚未设置的集群默认域。
/// Set the given realm as the cluster's default realm.
int set_default_realm(const DoutPrefixProvider* dpp, optional_yield y,
                      sal::ConfigStore* cfgstore, const RGWRealm& info,
                      bool exclusive = false);

// 校验域代次并写回当前周期，随后尝试同步本地配置副本。
/// Update the current_period of an existing realm.
int realm_set_current_period(const DoutPrefixProvider* dpp, optional_yield y,
                             sal::ConfigStore* cfgstore,
                             sal::RealmWriter& writer, RGWRealm& realm,
                             const RGWPeriod& period);

// 按周期逐项覆盖本地记录，失败时不回滚已写的组。
/// Overwrite the local zonegroup and period config objects with the new
/// configuration contained in the given period.
int reflect_period(const DoutPrefixProvider* dpp, optional_yield y,
                   sal::ConfigStore* cfgstore, const RGWPeriod& info);

// 生成域内固定的暂存周期名。
/// Return the staging period id for the given realm.
std::string get_staging_period_id(std::string_view realm_id);

// 将传入快照原地改为草稿，保留基线供提交校验。
/// Convert the given period into a separate staging period, where
/// radosgw-admin can make changes to it without effecting the running
/// configuration.
void fork_period(const DoutPrefixProvider* dpp, RGWPeriod& info);

// 分页读取各组，只将所属域匹配的配置合入草稿。
/// Read all zonegroups in the period's realm and add them to the period.
int update_period(const DoutPrefixProvider* dpp, optional_yield y,
                  sal::ConfigStore* cfgstore, RGWPeriod& info);

// 在拟议主站提交，换主创建新周期，原主续任只增加修订号。
/// Validates the given 'staging' period and tries to commit it as the
/// realm's new current period.
int commit_period(const DoutPrefixProvider* dpp, optional_yield y,
                  sal::ConfigStore* cfgstore, sal::Driver* driver,
                  RGWRealm& realm, sal::RealmWriter& realm_writer,
                  const RGWPeriod& current_period,
                  RGWPeriod& info, std::ostream& error_stream,
                  bool force_if_stale, const rgw::SiteConfig& site);


// 未给组标识或名称时，先确定默认域再选组。
/// Look up a zonegroup by its id. If no id is given, look it up by name.
/// If no name is given, fall back to the cluster's default zonegroup.
int read_zonegroup(const DoutPrefixProvider* dpp, optional_yield y,
                   sal::ConfigStore* cfgstore,
                   std::string_view zonegroup_id,
                   std::string_view zonegroup_name,
                   RGWZoneGroup& info,
                   std::unique_ptr<sal::ZoneGroupWriter>* writer = nullptr);

// 补齐组标识和默认放置目标后写入配置存储。
/// Initialize and create the given zonegroup. If the given info.id is empty,
/// a random uuid will be generated. May fail with -EEXIST.
int create_zonegroup(const DoutPrefixProvider* dpp, optional_yield y,
                     sal::ConfigStore* cfgstore, bool exclusive,
                     RGWZoneGroup& info);

// 设置域内默认组，不改变主组角色。
/// Set the given zonegroup as its realm's default zonegroup.
int set_default_zonegroup(const DoutPrefixProvider* dpp, optional_yield y,
                          sal::ConfigStore* cfgstore, const RGWZoneGroup& info,
                          bool exclusive = false);

// 按组地址、主站地址的顺序选首项，均不可用时返回空串。
/// Return an endpoint from the zonegroup or its master zone.
std::string get_zonegroup_endpoint(const RGWZoneGroup& info);

// 返回借用指针，调用者须保持本地组或周期存活。
/// Return the zonegroup with the given id, which may be the local zonegroup or
/// any other zonegroup of the given period. Returns null if the id matches
/// neither.
const RGWZoneGroup* find_zonegroup_by_id(const RGWZoneGroup& local_zonegroup,
                                         const std::optional<RGWPeriod>& period,
                                         const std::string& zonegroup_id);

// 原地合并成员设置，未提供的可选项保留原值，持久化由调用者负责。
/// Add a zone to the zonegroup, or update an existing zone entry.
int add_zone_to_group(const DoutPrefixProvider* dpp,
                      RGWZoneGroup& zonegroup,
                      const RGWZoneParams& zone_params,
                      const bool *pis_master, const bool *pread_only,
                      const std::list<std::string>& endpoints,
                      const std::string *ptier_type,
                      const bool *psync_from_all,
                      const std::list<std::string>& sync_from,
                      const std::list<std::string>& sync_from_rm,
                      const std::string *predirect_zone,
                      std::optional<int> bucket_index_max_shards,
                      const rgw::zone_features::set& enable_features,
                      const rgw::zone_features::set& disable_features);

// 移除内存成员并更新日志标志，有剩余成员时才可补选主站。
/// Remove a zone by id from its zonegroup, promoting a new master zone if
/// necessary.
int remove_zone_from_group(const DoutPrefixProvider* dpp,
                           RGWZoneGroup& info,
                           const rgw_zone_id& zone_id);


// 读取站点本地参数，按需向调用者移交写入器。
/// Look up a zone by its id. If no id is given, look it up by name. If no name
/// is given, fall back to the realm's default zone.
int read_zone(const DoutPrefixProvider* dpp, optional_yield y,
              sal::ConfigStore* cfgstore,
              std::string_view zone_id,
              std::string_view zone_name,
              RGWZoneParams& info,
              std::unique_ptr<sal::ZoneWriter>* writer = nullptr);

// 补齐默认布局并避开其他站点已登记的池名，当前实现未回填写入器。
/// Initialize and create a new zone. If the given info.id is empty, a random
/// uuid will be generated. Pool names are initialized with the zone name as a
/// prefix. If any pool names conflict with existing zones, a random suffix is
/// added.
int create_zone(const DoutPrefixProvider* dpp, optional_yield y,
                sal::ConfigStore* cfgstore, bool exclusive,
                RGWZoneParams& info,
                std::unique_ptr<sal::ZoneWriter>* writer = nullptr);

// 只在内存中确定池名，传入集合给出已占用位置。
/// Initialize the zone's pool names using the zone name as a prefix. If a pool
/// name conflicts with an existing zone's pool, add a unique suffix.
int init_zone_pool_names(const DoutPrefixProvider *dpp, optional_yield y,
                         const std::set<rgw_pool>& pools, RGWZoneParams& info);

// 写入域内默认站点标识，排他模式避免覆盖并发选择。
/// Set the given zone as its realm's default zone.
int set_default_zone(const DoutPrefixProvider* dpp, optional_yield y,
                      sal::ConfigStore* cfgstore, const RGWZoneParams& info,
                      bool exclusive = false);

// 尝试清理组引用后删除站点配置，单组写入失败可能遗留引用。
/// Delete an existing zone and remove it from any zonegroups that contain it.
int delete_zone(const DoutPrefixProvider* dpp, optional_yield y,
                sal::ConfigStore* cfgstore, const RGWZoneParams& info,
                sal::ZoneWriter& writer);

// 目标和存储类均存在才借出本站点的放置配置。
/// Return the zone placement corresponding to the given rule, or nullptr.
auto find_zone_placement(const DoutPrefixProvider* dpp,
                         const RGWZoneParams& info,
                         const rgw_placement_rule& rule)
    -> const RGWZonePlacementInfo*;


// 站点快照拥有配置对象，成员指针仅在加载成功后可用。
/// Global state about the site configuration. Initialized once during
/// startup and may be reinitialized by RGWRealmReloader, but is otherwise
/// immutable at runtime.
class SiteConfig {
 public:
  // 借用本地存储布局及认证信息。
  /// Return the local zone params.
  const RGWZoneParams& get_zone_params() const { return zone_params; }
  // 未选择域时允许为空。
  /// Return the current realm configuration, if a realm is present.
  const std::optional<RGWRealm>& get_realm() const { return realm; }
  // 返回周期容器，是否采用其中的组还取决于加载结果。
  /// Return the current period configuration, if a period is present.
  const std::optional<RGWPeriod>& get_period() const { return period; }
  // 获取已选组，调用前必须成功加载。
  /// Return the zonegroup configuration.
  const RGWZoneGroup& get_zonegroup() const { return *zonegroup; }
  // 获取组中的公开成员记录。
  /// Return the public zone configuration.
  const RGWZone& get_zone() const { return *zone; }
  // 只有主组的主站点同时匹配才有元数据主站身份。
  /// Return true if the local zone can write metadata.
  bool is_meta_master() const {
    return zonegroup->is_master && zonegroup->master_zone == zone->id;
  }

  // 重载会使旧引用失效，调用方需协调读者，强制本地模式跳过周期选组。
  /// Load or reload the multisite configuration from storage. This is not
  /// thread-safe, so requires careful coordination with the RGWRealmReloader.
  int load(const DoutPrefixProvider* dpp, optional_yield y,
           sal::ConfigStore* cfgstore, bool force_local_zonegroup = false);

  /// Create a fake site config to be used by tests and similar, just
  /// to have a site config.
  ///
  /// \warning Do not use this anywhere but unittests where we need to
  /// bring up parts of RGW that require a SiteConfig exist, but need
  /// to run without a cluster.
  static std::unique_ptr<SiteConfig> make_fake();

  // 销毁快照时由各成员释放持有的配置。
  virtual ~SiteConfig() = default;

 private:
  // 在域的当前周期中按本地站点标识查找所属组。
  int load_period_zonegroup(const DoutPrefixProvider* dpp, optional_yield y,
                            sal::ConfigStore* cfgstore, const RGWRealm& realm,
                            const rgw_zone_id& zone_id);
  // 从独立组记录加载并核对本站点的成员资格。
  int load_local_zonegroup(const DoutPrefixProvider* dpp, optional_yield y,
                           sal::ConfigStore* cfgstore,
                           const rgw_zone_id& zone_id);

  // 本对象直接持有站点私有参数。
  RGWZoneParams zone_params;
  // 无域运行时不要求存在域记录。
  std::optional<RGWRealm> realm;
  // 使用周期拓扑时由此容器持有组和站点。
  std::optional<RGWPeriod> period;
  // 本地选组时由此容器持有组快照。
  std::optional<RGWZoneGroup> local_zonegroup;
  // 借用周期中的组或本地组，重载前先置空。
  const RGWZoneGroup* zonegroup = nullptr;
  // 指向所选组成员表中的元素，不单独释放。
  const RGWZone* zone = nullptr;
};


// 有周期时检查其中所有组的启用集合，否则只查本地组。
/// Test whether all zonegroups in the realm support the given zone feature.
bool all_zonegroups_support(const SiteConfig& site, std::string_view feature);

// 为新配置对象生成可持久化的随机标识。
std::string gen_random_uuid();

} // namespace rgw
