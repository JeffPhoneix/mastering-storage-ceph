// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "driver/rados/rgw_service.h"
#include <memory>


class RGWSI_SysObj;
class RGWSI_SyncModules;
class RGWSI_Bucket_Sync;

class RGWRealm;
class RGWZoneGroup;
class RGWZone;
class RGWZoneParams;
class RGWPeriod;
class RGWZonePlacementInfo;

class RGWBucketSyncPolicyHandler;

class RGWRESTConn;

struct rgw_sync_policy_info;
class RGWSI_Zone_ASocketHook;

// 将站点配置转换为同步策略、远端连接和本地放置规则的查询入口。
class RGWSI_Zone : public RGWServiceInstance
{
  // 由服务集合统一装配依赖并控制启动和关闭顺序。
  friend struct RGWServices_Def;

  // 借用系统对象服务，枚举配置时由它访问对应的池。
  RGWSI_SysObj *sysobj_svc{nullptr};
  // 保存驱动传入的集群句柄，此处不接管连接寿命。
  librados::Rados* rados{nullptr};
  // 借用模块服务，分别查询本站和远端类型的能力。
  RGWSI_SyncModules *sync_modules_svc{nullptr};
  // 创建各站点的策略处理器时传入桶同步服务。
  RGWSI_Bucket_Sync *bucket_sync_svc{nullptr};

  // 服务持有的域配置副本，未配置域时保留默认对象。
  RGWRealm *realm{nullptr};
  // 本站所属组的工作副本，其成员为同步源列表提供稳定地址。
  RGWZoneGroup *zonegroup{nullptr};
  // 本站公开属性决定模块类型、只读限制和数据日志开关。
  RGWZone *zone_public_config{nullptr}; /* external zone params, e.g., entrypoints, log flags, etc. */  
  // 本地参数提供系统密钥、模块私有配置以及放置池映射。
  RGWZoneParams *zone_params{nullptr}; /* internal zone params, e.g., rados pools */
  // 持有当前周期副本，无周期时仍可装入独立的周期配置。
  RGWPeriod *current_period{nullptr};
  // 从本地参数缓存的完整站点标识，用于索引策略和排除自身。
  rgw_zone_id cur_zone_id;
  // 周期映射提供的三十二位短标识，未登记时为零。
  uint32_t zone_short_id{0};
  // 缓存模块的写入能力，尚未叠加站点只读开关。
  bool writeable_zone{false};
  // 缓存模块能否作为数据导出方，供日志开关判断。
  bool exports_data{false};

  // 单独持有本站处理器的共享引用，供未指定站点的调用复用。
  std::shared_ptr<RGWBucketSyncPolicyHandler> sync_policy_handler;
  // 按组内站点标识保存各自视角下的策略处理器，包含本站。
  std::map<rgw_zone_id, std::shared_ptr<RGWBucketSyncPolicyHandler> > sync_policy_handlers;

  // 独立持有主站连接，未选出主组时可能为空。
  RGWRESTConn *rest_master_conn{nullptr};
  // 按站点标识拥有组内远端连接，关闭时逐个释放。
  std::map<rgw_zone_id, RGWRESTConn *> zone_conn_map;
  // 借用组配置中的站点地址，驱动按此列表为各来源创建同步线程。
  std::vector<const RGWZone*> data_sync_source_zones;
  // 按目标站点借用连接表中的指针，通知和日志裁剪共用这组对端。
  std::map<rgw_zone_id, RGWRESTConn *> zone_data_notify_to_map;
  // 按组标识拥有各组主站的连接，与单独的主站连接分别释放。
  std::map<std::string, RGWRESTConn *> zonegroup_conn_map;

  // 将组内名称解析为标识，包含没有端点的站点。
  std::map<std::string, rgw_zone_id> zone_id_by_name;
  // 保存按标识查询的站点副本，与同步源列表所指对象分开。
  std::map<rgw_zone_id, RGWZone> zone_by_id;

  // 为策略配置保留的独占指针，当前启动路径直接使用策略处理器。
  std::unique_ptr<rgw_sync_policy_info> sync_policy;
  // 借用配置存储接口，读取周期历史或写回修复后的主站设置。
  rgw::sal::ConfigStore *cfgstore{nullptr};
  // 借用已加载的站点配置，启动时复制所需内容。
  const rgw::SiteConfig* site{nullptr};
  std::unique_ptr<RGWSI_Zone_ASocketHook> asocket_hook;

  // 接入外部服务并分配本服务管理的配置对象。
  void init(RGWSI_SysObj *_sysobj_svc,
	    librados::Rados* rados_,
	    RGWSI_SyncModules *_sync_modules_svc,
	    RGWSI_Bucket_Sync *_bucket_sync_svc);
  // 从站点配置建立策略与连接，依赖启动失败时向上传递错误。
  int do_start(optional_yield y, const DoutPrefixProvider *dpp) override;
  // 释放自有连接，借用这些指针的消费者须先停止使用。
  void shutdown() override;

  // 按周期中的各组主站建立跨组连接。
  int init_zg_from_period(const DoutPrefixProvider *dpp, optional_yield y);
  // 缺少周期时仅按本地组的主组身份决定是否创建主站连接。
  int init_zg_from_local(const DoutPrefixProvider *dpp, optional_yield y);

public:
  // 接收由外部管理的配置存储和站点快照。
  RGWSI_Zone(CephContext *cct, rgw::sal::ConfigStore* cfgstore, const rgw::SiteConfig* _site);
  // 释放初始化时分配的配置副本。
  ~RGWSI_Zone();

  // 返回本站内部参数的只读引用。
  const RGWZoneParams& get_zone_params() const;
  // 无周期时也返回有效对象，可用其标识判断是否配置了周期。
  const RGWPeriod& get_current_period() const;
  // 返回启动时保存的域配置。
  const RGWRealm& get_realm() const;
  // 直接借用本站所属组，避免复制整组站点信息。
  const RGWZoneGroup& get_zonegroup() const { return *zonegroup; };
  // 按标识复制组配置，无周期且请求外组时输出可能保持原值。
  int get_zonegroup(const std::string& id, RGWZoneGroup& zonegroup) const;
  // 返回本站公开信息，供模块选择及访问控制查询。
  const RGWZone& get_zone() const;

  // 省略标识时取本站策略，找不到其他站点时返回空共享指针。
  std::shared_ptr<RGWBucketSyncPolicyHandler> get_sync_policy_handler(std::optional<rgw_zone_id> zone = std::nullopt) const;

  // 从本地参数取得站点名。
  const std::string& zone_name() const;
  // 借用启动时缓存的本站完整标识。
  const rgw_zone_id& zone_id() const {
    return cur_zone_id;
  }
  // 查询周期内的站点短标识，零表示未找到映射时的返回值。
  uint32_t get_zone_short_id() const;

  // 借用当前周期标识，空串表示无当前周期。
  const std::string& get_current_period_id() const;

  // 同时检查模块写能力和本站只读限制。
  bool zone_is_writeable();
  // 按指定目标的来源设置与源模块能力判断同步方向。
  bool zone_syncs_from(const RGWZone& target_zone, const RGWZone& source_zone) const;
  // 以本站为目标时还要求来源已进入启动时筛出的列表。
  bool zone_syncs_from(const RGWZone& source_zone) const;
  // 尝试选择重定向端点，只有成功时才覆盖输出地址。
  bool get_redirect_zone_endpoint_url(std::string *url);
  // 仅查询模块本身是否允许写入。
  bool sync_module_supports_writes() const { return writeable_zone; }
  // 仅查询模块是否具备向其他站点导出数据的能力。
  bool sync_module_exports_data() const { return exports_data; }

  // 借用主站连接，调用者需要处理空指针。
  RGWRESTConn *get_master_conn() {
    return rest_master_conn;
  }

  // 返回组标识到各组主站连接的映射，连接归本站服务管理。
  std::map<std::string, RGWRESTConn *>& get_zonegroup_conn_map() {
    return zonegroup_conn_map;
  }

  // 访问组内远端连接，表中也可能包含没有同步关系的站点。
  std::map<rgw_zone_id, RGWRESTConn *>& get_zone_conn_map() {
    return zone_conn_map;
  }

  // 供驱动遍历可拉取数据的来源，元素依赖组配置的寿命。
  std::vector<const RGWZone*>& get_data_sync_source_zones() {
    return data_sync_source_zones;
  }

  // 供通知器和裁剪协程遍历可能从本站取数据的目标。
  std::map<rgw_zone_id, RGWRESTConn *>& get_zone_data_notify_to_map() {
    return zone_data_notify_to_map;
  }

  // 在站点副本索引中查找，未登记时返回空指针。
  RGWZone* find_zone(const rgw_zone_id& id);

  // 按标识借用远端连接，本站没有对应的自连接。
  RGWRESTConn *get_zone_conn(const rgw_zone_id& zone_id);
  // 先查名称再查连接，任一步缺失都返回空指针。
  RGWRESTConn *get_zone_conn_by_name(const std::string& name);
  // 名称命中才写入输出标识，不要求该站点有连接。
  bool find_zone_id_by_name(const std::string& name, rgw_zone_id *id);

  // 检查本站存在放置池，再为新桶选择并验证规则。
  int select_bucket_placement(const DoutPrefixProvider *dpp, const RGWUserInfo& user_info, const std::string& zonegroup_id,
                              const rgw_placement_rule& rule,
                              rgw_placement_rule *pselected_rule, RGWZonePlacementInfo *rule_info, optional_yield y);
  // 按请求、用户、组的优先级选规则，校验标签和本地配置。
  int select_new_bucket_location(const DoutPrefixProvider *dpp, const RGWUserInfo& user_info, const std::string& zonegroup_id,
                                 const rgw_placement_rule& rule,
                                 rgw_placement_rule *pselected_rule_name, RGWZonePlacementInfo *rule_info,
				 optional_yield y);
  // 校验已选规则及存储类别，可选输出本地池配置。
  int select_bucket_location_by_rule(const DoutPrefixProvider *dpp, const rgw_placement_rule& location_rule, RGWZonePlacementInfo *rule_info, optional_yield y);

  // 只有主组中的主站负责元数据主站职责。
  bool is_meta_master() const;

  // 检查主站标识、主站连接和周期标识是否齐备。
  bool need_to_sync() const;
  // 开启数据日志还要求本站模块能够导出数据。
  bool need_to_log_data() const { return (zone_public_config->log_data && sync_module_exports_data()); };
  // 仅在元数据主站且存在跨站桶元数据同步需求时记日志。
  bool need_to_log_metadata() const;
  // 判断当前拓扑是否要求组显式支持重新分片。
  bool can_reshard() const;
  // 根据周期内的站点分布判断桶元数据能否跨站同步。
  bool is_syncing_bucket_meta() const;

  // 从组配置池的名称索引枚举站点组。
  int list_zonegroups(const DoutPrefixProvider *dpp, std::list<std::string>& zonegroups);
  // 通过旧版区域信息前缀枚举区域。
  int list_regions(const DoutPrefixProvider *dpp, std::list<std::string>& regions);
  // 从站点参数池枚举站点名称。
  int list_zones(const DoutPrefixProvider *dpp, std::list<std::string>& zones);
  // 从域配置池枚举域名称。
  int list_realms(const DoutPrefixProvider *dpp, std::list<std::string>& realms);
  // 扫描周期信息对象并合并同一周期的多个版本。
  int list_periods(const DoutPrefixProvider *dpp, std::list<std::string>& periods);
  // 从指定周期沿前驱链追加历史，读取失败时保留已追加部分。
  int list_periods(const DoutPrefixProvider *dpp, const std::string& current_period, std::list<std::string>& periods, optional_yield y);
};
