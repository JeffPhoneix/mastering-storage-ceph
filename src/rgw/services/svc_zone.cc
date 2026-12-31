// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "svc_zone.h"
#include "common/admin_socket.h"
#include "svc_sys_obj.h"
#include "svc_sync_modules.h"

#include "driver/rados/rgw_tools.h"
#include "rgw_zone.h"
#include "rgw_rest_conn.h"
#include "rgw_bucket_sync.h"
#include "rgw_sal.h"
#include "rgw_sal_config.h"

#include "common/errno.h"
#include "include/random.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace rgw_zone_defaults;


// Admin socket hook for zone connection information
class RGWSI_Zone_ASocketHook : public AdminSocketHook {
  RGWSI_Zone *svc;

  static constexpr std::string_view admin_commands[][2] = {
    {
      "zone connections",
      "zone connections: list zone connections with endpoints and IP health status"
    }
  };

public:
  RGWSI_Zone_ASocketHook(RGWSI_Zone *_svc) : svc(_svc) {}

  int start();
  void shutdown();

  int call(std::string_view command, const cmdmap_t& cmdmap,
           const bufferlist&,
           Formatter *f,
           std::ostream& ss,
           bufferlist& out) override;
};

int RGWSI_Zone_ASocketHook::start()
{
  auto admin_socket = svc->ctx()->get_admin_socket();
  for (auto cmd : admin_commands) {
    int r = admin_socket->register_command(cmd[0], this, cmd[1]);
    if (r < 0) {
      ldout(svc->ctx(), 0) << "ERROR: fail to register admin socket command (r="
        << r << ")" << dendl;
      return r;
    }
  }
  return 0;
}

void RGWSI_Zone_ASocketHook::shutdown()
{
  auto admin_socket = svc->ctx()->get_admin_socket();
  admin_socket->unregister_commands(this);
}

static void dump_resolved_ip(Formatter *f, const ResolvedIP& ip,
                             double timeout_secs) {
  f->open_object_section("ip");
  f->dump_string("connect_to", ip.connect_to);
  auto last_fail = ip.last_failure.load();
  if (ceph::real_clock::is_zero(last_fail)) {
    f->dump_string("status", "up");
    f->dump_string("last_failure", "");
  } else {
    // Check if failure has expired based on timeout
    auto now = ceph::real_clock::now();
    auto diff = ceph::to_seconds<double>(now - last_fail);
    if (diff >= timeout_secs) {
      f->dump_string("status", "retry-ready");  // Timeout expired, eligible for retry but unknown if actually up
    } else {
      f->dump_string("status", "down");
    }
    f->dump_string("last_failure", ceph::to_iso_8601(last_fail));
  }
  f->close_section();
}

static void dump_resolved_endpoint(Formatter *f, const ResolvedEndpoint& ep,
                                   double timeout_secs) {
  f->open_object_section("endpoint");
  f->dump_string("url", ep.url);
  f->dump_string("scheme", ep.scheme);
  f->dump_string("host", ep.host);
  f->dump_int("port", ep.port);
  f->dump_string("last_failure_time",
                 ceph::real_clock::is_zero(ep.last_failure_time.load())
                   ? "" : ceph::to_iso_8601(ep.last_failure_time.load()));

  f->open_array_section("resolved_ips");
  for (const auto& ip : ep.resolved_ips) {
    dump_resolved_ip(f, ip, timeout_secs);
  }
  f->close_section();

  f->close_section();
}

static void dump_rest_conn(Formatter *f, const std::string& name,
                           RGWRESTConn* conn) {
  if (!conn) return;

  f->open_object_section(name);
  f->dump_string("remote_id", conn->get_remote_id());
  f->dump_unsigned("endpoint_count", conn->get_endpoint_count());

  double timeout_secs = conn->get_ctx()->_conf->rgw_rest_conn_ip_fail_timeout_secs;

  const auto& endpoints = conn->get_resolved_endpoints();
  f->open_array_section("endpoints");
  for (const auto& ep : endpoints) {
    dump_resolved_endpoint(f, ep, timeout_secs);
  }
  f->close_section();

  f->close_section();
}

int RGWSI_Zone_ASocketHook::call(
  std::string_view command, const cmdmap_t& cmdmap,
  const bufferlist&,
  Formatter *f,
  std::ostream& ss,
  bufferlist& out)
{
  if (command == "zone connections"sv) {
    f->open_object_section("zone_connections");

    f->dump_string("current_time", ceph::to_iso_8601(ceph::real_clock::now()));
    f->dump_string("current_zone_id", svc->zone_id().id);
    f->dump_string("current_zone_name", svc->zone_name());

    auto* master_conn = svc->get_master_conn();
    if (master_conn) {
      dump_rest_conn(f, "master_conn", master_conn);
    }

    // Zone connections map
    auto& zone_conn_map = svc->get_zone_conn_map();
    f->open_object_section("zone_conn_map");
    for (auto& [zone_id, conn] : zone_conn_map) {
      dump_rest_conn(f, zone_id.id, conn);
    }
    f->close_section();

    // Only show zonegroup_conn_map if it has connections beyond the master
    auto& zonegroup_conn_map = svc->get_zonegroup_conn_map();
    bool zg_differs_from_master = false;
    if (!master_conn) {
      zg_differs_from_master = !zonegroup_conn_map.empty();
    } else if (zonegroup_conn_map.size() > 1) {
      zg_differs_from_master = true;
    } else if (zonegroup_conn_map.size() == 1) {
      auto& [zg_name, conn] = *zonegroup_conn_map.begin();
      zg_differs_from_master = (conn->get_remote_id() != master_conn->get_remote_id());
    }
    if (zg_differs_from_master) {
      f->open_object_section("zonegroup_conn_map");
      for (auto& [zg_name, conn] : zonegroup_conn_map) {
        dump_rest_conn(f, zg_name, conn);
      }
      f->close_section();
    }

    // Only show zone_data_notify_to_map if it differs from zone_conn_map
    auto& notify_map = svc->get_zone_data_notify_to_map();
    bool notify_differs = false;
    if (notify_map.size() != zone_conn_map.size()) {
      notify_differs = true;
    } else {
      for (auto& [zone_id, conn] : notify_map) {
        auto it = zone_conn_map.find(zone_id);
        if (it == zone_conn_map.end() || it->second != conn) {
          notify_differs = true;
          break;
        }
      }
    }
    if (notify_differs) {
      f->open_object_section("zone_data_notify_to_map");
      for (auto& [zone_id, conn] : notify_map) {
        dump_rest_conn(f, zone_id.id, conn);
      }
      f->close_section();
    }

    f->close_section();
    return 0;
  }

  return -ENOSYS;
}

// 先借用配置存储和站点快照，待服务依赖接齐后再装入配置。
RGWSI_Zone::RGWSI_Zone(CephContext *cct, rgw::sal::ConfigStore* _cfgstore, const rgw::SiteConfig* _site)
        : RGWServiceInstance(cct), cfgstore(_cfgstore), site(_site)
{
}

// 将外部服务与本站自行管理的配置副本分开初始化。
void RGWSI_Zone::init(RGWSI_SysObj *_sysobj_svc,
                      librados::Rados* rados_,
                      RGWSI_SyncModules * _sync_modules_svc,
		      RGWSI_Bucket_Sync *_bucket_sync_svc)
{
  // 系统对象服务负责配置池访问，集群句柄仍由驱动管理。
  sysobj_svc = _sysobj_svc;
  rados = rados_;
  // 策略处理器需要同时访问模块注册表和桶同步服务。
  sync_modules_svc = _sync_modules_svc;
  bucket_sync_svc = _bucket_sync_svc;

  // 域和周期即使缺省也有可查询的默认对象。
  realm = new RGWRealm();
  zonegroup = new RGWZoneGroup();
  // 分开保存对外发布的站点属性与仅供本站使用的池和凭据。
  zone_public_config = new RGWZone();
  zone_params = new RGWZoneParams();
  current_period = new RGWPeriod();
}

// 回收初始化阶段分配的五个配置对象，连接由关闭路径处理。
RGWSI_Zone::~RGWSI_Zone()
{
  delete realm;
  delete zonegroup;
  delete zone_public_config;
  delete zone_params;
  delete current_period;
}

// 按观察同步关系的站点选择策略处理器。
std::shared_ptr<RGWBucketSyncPolicyHandler> RGWSI_Zone::get_sync_policy_handler(std::optional<rgw_zone_id> zone) const {
  // 未指定站点或显式指定本站，都复用本站的共享引用。
  if (!zone || *zone == zone_id()) {
    return sync_policy_handler;
  }
  // 查找远端时不向映射插入空条目。
  auto iter = sync_policy_handlers.find(*zone);
  // 未知站点返回空引用，不能借用本站视角代替它。
  if (iter == sync_policy_handlers.end()) {
    return std::shared_ptr<RGWBucketSyncPolicyHandler>();
  }
  // 复制共享指针，让调用方持有同一处理器。
  return iter->second;
}

// 检查任意两站之间的来源许可和导出能力，不查询本站连接表。
bool RGWSI_Zone::zone_syncs_from(const RGWZone& target_zone, const RGWZone& source_zone) const
{
  // 目标须接收所有来源或明确列出源名称，随后才检查源类型能否导出。
  return target_zone.syncs_from(source_zone.name) &&
         sync_modules_svc->get_manager()->supports_data_export(source_zone.tier_type);
}

// 判断本站能否从指定来源同步时，额外检查已建立的来源列表。
bool RGWSI_Zone::zone_syncs_from(const RGWZone& source_zone) const
{
  // 取本站公开配置作为接收方，后面按源名称核对许可。
  auto target_zone = get_zone();
  bool found = false;

  // 列表由启动时的策略、端点和模块能力共同筛出。
  for (auto s : data_sync_source_zones) {
    // 按站点标识匹配，找到一项即可停止扫描。
    if (s->id == source_zone.id) {
      found = true;
      break;
    }
  }
  // 列表命中后仍须满足本站来源设置及传入源类型的导出能力。
  return found && target_zone.syncs_from(source_zone.name) &&
         sync_modules_svc->get_manager()->supports_data_export(source_zone.tier_type);
}

// 先确定本站配置和策略，再把远端连接分给拉取与通知路径。
int RGWSI_Zone::do_start(optional_yield y, const DoutPrefixProvider *dpp)
{
  // 先启动系统对象服务，后续访问配置池依赖它。
  int ret = sysobj_svc->start(y, dpp);
  // 依赖启动失败时尚未装入本站快照。
  if (ret < 0) {
    return ret;
  }

  // 检查启动次序，防止依赖尚未就绪就继续初始化。
  assert(sysobj_svc->is_started()); /* if not then there's ordering issue */

  // 站点快照可不含域，此时保留初始化时的默认对象。
  if (site->get_realm().has_value()) {
    *realm = site->get_realm().value();
  }
  // 有周期才复制其拓扑，缺省时稍后从本地组建立连接。
  if (site->get_period().has_value()) {
    *current_period = site->get_period().value();
  }
  // 先装入本站所属组，周期中若有同标识的组会再覆盖它。
  *zonegroup = site->get_zonegroup();
  // 公开属性提供模块类型，私有参数提供实例配置和系统密钥。
  *zone_public_config = site->get_zone();
  *zone_params = site->get_zone_params();

  // 在索引策略和过滤自连接前统一本站标识的来源。
  cur_zone_id = rgw_zone_id(zone_params->get_id());

  ldpp_dout(dpp, 4) << "Realm:     " << std::left << setw(20) << realm->get_name() << " (" << realm->get_id() << ")" << dendl;
  ldpp_dout(dpp, 4) << "ZoneGroup: " << std::left << setw(20) << zonegroup->get_name() << " (" << zonegroup->get_id() << ")" << dendl;
  ldpp_dout(dpp, 4) << "Zone:      " << std::left << setw(20) << zone_params->get_name() << " (" << zone_params->get_id() << ")" << dendl;

  // 快照含周期就按周期拓扑初始化，出错时不会改走本地分支。
  if (site->get_period().has_value()) {
    ldpp_dout(dpp, 4) << "using period configuration: " << current_period->get_id() << ":" << current_period->get_epoch() << dendl;
    // 为周期中各组解析主站，并单独记录主组连接。
    ret = init_zg_from_period(dpp, y);
    // 主站配置无效或修复失败时保留原错误码。
    if (ret < 0) {
      return ret;
    }
  } else {
    ldout(cct, 10) << "cannot find current period zonegroup using local zonegroup configuration" << dendl;
    // 无周期时只根据本地组配置尝试建立主站连接。
    ret = init_zg_from_local(dpp, y);
    // 本地组初始化失败就停止，避免继续装入不完整配置。
    if (ret < 0) {
      return ret;
    }
    // read period_config into current_period
    // 将独立读取的配置写进默认周期对象，周期标识仍可为空。
    auto& period_config = current_period->get_config();
    // 按组所属域读取配置，沿用调用方的让出上下文。
    ret = cfgstore->read_period_config(dpp, y, zonegroup->realm_id, period_config);
    // 允许配置尚不存在，其他读取错误会终止启动。
    if (ret < 0 && ret != -ENOENT) {
      ldout(cct, 0) << "ERROR: failed to read period config: "
          << cpp_strerror(ret) << dendl;
      return ret;
    }
  }

  // 从周期映射转换完整标识，找不到对应项时短标识为零。
  zone_short_id = current_period->get_map().get_zone_short_id(zone_params->get_id());

  // 为组内每个站点分别计算策略，使同一组规则可从不同站点查看。
  for (auto ziter : zonegroup->zones) {
    // 传入当前遍历到的站点标识，确定策略的本地视角。
    auto zone_handler = std::make_shared<RGWBucketSyncPolicyHandler>(this, sync_modules_svc, bucket_sync_svc, ziter.second.id);
    // 先让处理器初始化同步流，再将其放入可查询的映射。
    ret = zone_handler->init(dpp, y);
    // 任一站点初始化失败就停止，避免用残缺策略推导来源和目标。
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "ERROR: could not initialize zone policy handler for zone=" << ziter.second.name << dendl;
      return ret;
      }
    // 映射保存共享引用，使处理器在本轮循环后继续有效。
    sync_policy_handlers[ziter.second.id] = zone_handler;
  }

  // 下方会直接解引用本站处理器，前提是组内已登记本站标识。
  sync_policy_handler = sync_policy_handlers[zone_id()]; /* we made sure earlier that zonegroup->zones has our zone */

  // 分别收集向本站供数和从本站取数的站点，同一站点可兼具两种角色。
  set<rgw_zone_id> source_zones;
  set<rgw_zone_id> target_zones;

  // 只取两个站点集合，末参为假会纳入策略允许但尚未启用的关系。
  sync_policy_handler->reflect(dpp, nullptr, nullptr,
                               nullptr, nullptr,
                               &source_zones,
                               &target_zones,
                               false); /* relaxed: also get all zones that we allow to sync to/from */

  // 注册表在装配时已建立，此处按刚装入的本站参数创建运行实例。
  // 外层服务集合随后还会调用启动入口，基类只在初始状态执行一次启动实现。
  ret = sync_modules_svc->start(y, dpp);
  // 实例创建失败时不再建立组内远端连接。
  if (ret < 0) {
    // 基类出错后未在此路径恢复初始状态，不能靠再次调用同一实例的启动入口重试。
    return ret;
  }

  // 经管理器查询模块声明的能力，后续还要按远端类型判断导出能力。
  auto sync_modules = sync_modules_svc->get_manager();
  RGWSyncModuleRef sm;
  // 按本站公开类型取得模块共享引用，查表结束后无需继续持有表锁。
  if (!sync_modules->get_module(zone_public_config->tier_type, &sm)) {
    ldpp_dout(dpp, -1) << "ERROR: tier type not found: " << zone_public_config->tier_type << dendl;
    // 此处查不到模块按配置无效返回，区别于创建实例阶段透传的错误。
    return -EINVAL;
  }

  // 分别缓存写入和导出能力，站点只读限制由写入查询另行检查。
  writeable_zone = sm->supports_writes();
  exports_data = sm->supports_data_export();

  /* first build all zones index */
  // 建立完整索引时包含本站和没有端点的站点。
  for (auto ziter : zonegroup->zones) {
    const rgw_zone_id& id = ziter.first;
    RGWZone& z = ziter.second;
    // 名称先解析为标识，再由标识找到独立保存的站点副本。
    zone_id_by_name[z.name] = id;
    zone_by_id[id] = z;
  }

  // 这里只告警，无法补救此前选取本站策略时缺失的成员。
  if (zone_by_id.find(zone_id()) == zone_by_id.end()) {
    ldpp_dout(dpp, 0) << "WARNING: could not find zone config in zonegroup for local zone (" << zone_id() << "), will use defaults" << dendl;
  }

  // 再次遍历组内原始成员，确保保存的来源地址不指向循环临时副本。
  for (const auto& ziter : zonegroup->zones) {
    const rgw_zone_id& id = ziter.first;
    const RGWZone& z = ziter.second;
    // 本站不需要通过远端连接向自己拉取或发送通知。
    if (id == zone_id()) {
      continue;
    }
    // 没有端点的站点仍可查到配置，但不会进入任一同步方向的列表。
    if (z.endpoints.empty()) {
      ldpp_dout(dpp, 0) << "WARNING: can't generate connection for zone " << z.id << " id " << z.name << ": no endpoints defined" << dendl;
      continue;
    }
    ldpp_dout(dpp, 20) << "generating connection object for zone " << z.name << " id " << z.id << dendl;
    // 用远端地址和本站系统密钥构造连接，尚未据此发起同步请求。
    RGWRESTConn *conn = new RGWRESTConn(cct, z.id, z.endpoints, zone_params->system_key, zonegroup->get_id(), zonegroup->api_name);
    // 连接统一由此表持有，即使双方没有同步关系也保留它。
    zone_conn_map[id] = conn;

    // 两个方向独立判断，双向同步时可同时命中。
    bool zone_is_source = source_zones.find(z.id) != source_zones.end();
    bool zone_is_target = target_zones.find(z.id) != target_zones.end();

    // 只有至少一个方向被策略允许，才需要登记同步用途。
    if (zone_is_source || zone_is_target) {
      // 作为来源还须支持导出，未知模块类型也会被过滤掉。
      if (zone_is_source && sync_modules->supports_data_export(z.tier_type)) {
        // 借用组成员地址，供驱动在允许启动同步线程时按源创建处理线程。
        data_sync_source_zones.push_back(&z);
      }
      // 通知目标无需具备向本站反向导出的能力。
      if (zone_is_target) {
        // 复用同一连接，数据日志裁剪协程也按此表向对端查询分片进度。
        // 裁剪时若有对端查询失败就放弃本轮，全部成功才按分片比较稳定游标。
        zone_data_notify_to_map[id] = conn;
      }
    } else {
      ldpp_dout(dpp, 20) << "NOTICE: not syncing to/from zone " << z.name << " id " << z.id << dendl;
    }
  }

  ldpp_dout(dpp, 20) << "started zone id=" << zone_params->get_id() << " (name=" << zone_params->get_name() << 
        ") with tier type = " << zone_public_config->tier_type << dendl;


  // Initialize admin socket hook
  asocket_hook = std::make_unique<RGWSI_Zone_ASocketHook>(this);
  asocket_hook->start();
  // 返回成功表示站点初始化结束，尚未等待任何数据日志重放。
  return 0;
}

// 关闭时释放拥有的连接，调用方需先停用借出的连接指针。
void RGWSI_Zone::shutdown()
{
  // Shutdown admin socket hook
  if (asocket_hook) {
    asocket_hook->shutdown();
  }

  // 主站连接单独分配，即使端点与组连接相同也要独立释放。
  delete rest_master_conn;

  // 通知表只借用这些连接，不能再遍历通知表重复释放。
  for (auto& item : zone_conn_map) {
    auto conn = item.second;
    delete conn;
  }

  // 各组主站连接由组映射独立拥有，逐个回收。
  for (auto& item : zonegroup_conn_map) {
    auto conn = item.second;
    delete conn;
  }
}

// 沿用旧区域信息对象的命名规则列出区域。
int RGWSI_Zone::list_regions(const DoutPrefixProvider *dpp, list<string>& regions)
{
  RGWZoneGroup zonegroup;
  // 通过站点组配置确定存放旧区域信息的系统池。
  RGWSI_SysObj::Pool syspool = sysobj_svc->get_pool(zonegroup.get_pool(cct));

  // 只收集去掉旧区域前缀的名字，直接传回枚举结果。
  return syspool.list_prefixed_objs(dpp, region_info_oid_prefix, &regions);
}

// 从名称索引列出站点组，无需逐个解码组配置。
int RGWSI_Zone::list_zonegroups(const DoutPrefixProvider *dpp, list<string>& zonegroups)
{
  RGWZoneGroup zonegroup;
  // 依据站点组类型定位系统对象池。
  RGWSI_SysObj::Pool syspool = sysobj_svc->get_pool(zonegroup.get_pool(cct));

  // 底层按前缀分页并剥去前缀，失败时向上传递错误。
  return syspool.list_prefixed_objs(dpp, zonegroup_names_oid_prefix, &zonegroups);
}

// 枚举已登记的站点名，范围不限于本站所属组。
int RGWSI_Zone::list_zones(const DoutPrefixProvider *dpp, list<string>& zones)
{
  RGWZoneParams zoneparams;
  // 由站点参数类型选择名称索引所在池。
  RGWSI_SysObj::Pool syspool = sysobj_svc->get_pool(zoneparams.get_pool(cct));

  // 按名称前缀筛选，避免把配置详情对象也当作站点名。
  return syspool.list_prefixed_objs(dpp, zone_names_oid_prefix, &zones);
}

// 从域名称索引枚举配置存储中的域。
int RGWSI_Zone::list_realms(const DoutPrefixProvider *dpp, list<string>& realms)
{
  RGWRealm realm;
  // 通过域配置确定系统对象池。
  RGWSI_SysObj::Pool syspool = sysobj_svc->get_pool(realm.get_pool(cct));

  // 将匹配前缀之后的名称交给调用方的列表。
  return syspool.list_prefixed_objs(dpp, realm_names_oid_prefix, &realms);
}

// 从所有周期信息对象中归并出不重复的周期标识。
int RGWSI_Zone::list_periods(const DoutPrefixProvider *dpp, list<string>& periods)
{
  RGWPeriod period;
  // 先暂存原始后缀，枚举成功后才改动输出列表。
  list<string> raw_periods;
  // 由周期对象给出池和信息前缀，避免混入其他类型的系统对象。
  RGWSI_SysObj::Pool syspool = sysobj_svc->get_pool(period.get_pool(cct));
  int ret = syspool.list_prefixed_objs(dpp, period.get_info_oid_prefix(), &raw_periods);
  // 枚举中途出错时丢弃局部收集的名字。
  if (ret < 0) {
    return ret;
  }
  // 同一周期可能有多个版本对象，每个名字只保留周期部分。
  for (const auto& oid : raw_periods) {
    size_t pos = oid.find(".");
    // 遇到点号就截掉后续版本信息。
    if (pos != std::string::npos) {
      periods.push_back(oid.substr(0, pos));
    } else {
      // 没有版本分隔符时完整保留去前缀后的名字。
      periods.push_back(oid);
    }
  }
  // 排序使相同标识相邻，随后对整个输出列表去重。
  periods.sort(); // unique() only detects duplicates if they're adjacent
  periods.unique();
  return 0;
}


// 从给定周期向过去回溯，按访问顺序保留前驱链。
int RGWSI_Zone::list_periods(const DoutPrefixProvider *dpp, const string& current_period, list<string>& periods, optional_yield y)
{
  int ret = 0;
  // 用局部标识跟踪下一次读取，空起点直接返回成功。
  string period_id = current_period;
  // 以前驱为空作为链尾，依赖存储中的前驱关系无环。
  while(!period_id.empty()) {
    RGWPeriod period(period_id);
    // 不指定具体版本，交由配置存储选择该周期的版本。
    ret = cfgstore->read_period(dpp, y, period_id, std::nullopt, period);
    // 读取失败立即返回，输出里仍有前面成功读取的周期。
    if (ret < 0) {
      return ret;
    }
    // 先追加已读周期，再用它记录的前驱推进遍历。
    periods.push_back(period.get_id());
    period_id = period.get_predecessor();
  }

  return ret;
}

// 以组标识为唯一键接管新连接，替换时由本函数回收旧对象。
/**
 * Add new connection to connections map
 * @param zonegroup_conn_map map which new connection will be added to
 * @param zonegroup zonegroup which new connection will connect to
 * @param new_connection pointer to new connection instance
 */
static void add_new_connection_to_map(map<string, RGWRESTConn *> &zonegroup_conn_map,
				      const RGWZoneGroup &zonegroup, RGWRESTConn *new_connection)
{
  // Delete if connection is already exists
  // 使用稳定的组标识查重，同名与否不参与判断。
  map<string, RGWRESTConn *>::iterator iterZoneGroup = zonegroup_conn_map.find(zonegroup.get_id());
  // 若已登记连接，先释放旧指针所指对象再覆盖表项。
  if (iterZoneGroup != zonegroup_conn_map.end()) {
    delete iterZoneGroup->second;
  }

  // Add new connection to connections map
  // 新指针此后由组连接表持有，关闭服务时统一释放。
  zonegroup_conn_map[zonegroup.get_id()] = new_connection;
}

// 以当前周期为准解析各组主站，并尝试修复能唯一推断的缺失设置。
int RGWSI_Zone::init_zg_from_period(const DoutPrefixProvider *dpp, optional_yield y)
{
  ldout(cct, 20) << "period zonegroup name " << zonegroup->get_name() << dendl;

  // 先按本地配置给出的组标识定位周期中的对应条目。
  map<string, RGWZoneGroup>::const_iterator iter =
    current_period->get_map().zonegroups.find(zonegroup->get_id());

  // 命中才覆盖本地组副本，未命中仍继续遍历周期内各组。
  if (iter != current_period->get_map().zonegroups.end()) {
    ldpp_dout(dpp, 20) << "using current period zonegroup " << zonegroup->get_name() << dendl;
    *zonegroup = iter->second;
  }
  // 遍历所有组，为跨组请求准备通往各组主站的连接。
  for (iter = current_period->get_map().zonegroups.begin();
       iter != current_period->get_map().zonegroups.end(); ++iter){
    const RGWZoneGroup& zg = iter->second;
    // use endpoints from the zonegroup's master zone
    // 主站字段存放站点标识，必须在该组成员表中解析。
    auto master = zg.zones.find(zg.master_zone);
    // 查不到主站时先区分空组、可修复的单站组和无效配置。
    if (master == zg.zones.end()) {
      // Check for empty zonegroup which can happen if zone was deleted before removal
      // 删除站点后残留的空组没有可连接的成员，跳到下一组。
      if (zg.zones.size() == 0)
        continue;
      // fix missing master zone for a single zone zonegroup
      // 只有主站字段为空且成员唯一时才能推断，显式指定错误标识仍会失败。
      if (zg.master_zone.empty() && zg.zones.size() == 1) {
        // 选中唯一成员，后面也从这个迭代器读取端点。
	master = zg.zones.begin();
	ldpp_dout(dpp, 0) << "zonegroup " << zg.get_name() << " missing master_zone, setting zone " <<
	  master->second.name << " id:" << master->second.id << " as master" << dendl;
        // 修复本站所属组时直接更新服务持有的组副本。
	if (zonegroup->get_id() == zg.get_id()) {
          // 先改内存中的主站标识，写回失败时这里没有回滚。
	  zonegroup->master_zone = master->second.id;
          // 允许覆盖已有组配置，不请求后续写入句柄。
	  int ret = cfgstore->create_zonegroup(dpp, y, false, *zonegroup, nullptr);
          // 持久化失败则停止构造后续组连接。
	  if (ret < 0) {
	    ldpp_dout(dpp, 0) << "error updating zonegroup : " << cpp_strerror(-ret) << dendl;
	    return ret;
	  }
	} else {
          // 外组分支按遍历到的组标识和名称另建待写对象。
	  RGWZoneGroup fixed_zg(zg.get_id(),zg.get_name());
    // 下方读取使用本站所属组的标识和名称，输出也指向本站组副本。
    std::string_view zonegroup_id = zonegroup->get_id();
    std::string_view zonegroup_name = zonegroup->get_name();
    // 注意本次读取没有填充后面传给写接口的外组对象。
    int ret = rgw::read_zonegroup(dpp, y, cfgstore, zonegroup_id, zonegroup_name, *zonegroup);
          // 读取失败时不再尝试写入外组配置。
	  if (ret < 0) {
	    ldpp_dout(dpp, 0) << "error initializing zonegroup : " << cpp_strerror(-ret) << dendl;
	    return ret;
	  }
          // 将唯一成员的标识填入单独构造的外组对象。
	  fixed_zg.master_zone = master->second.id;
    // 写入的是外组对象，和刚才读取的本站组副本不同。
    ret = cfgstore->create_zonegroup(dpp, y, false, fixed_zg, nullptr);
          // 写回失败会中断整个周期的连接初始化。
	  if (ret < 0) {
	    ldpp_dout(dpp, 0) << "error initializing zonegroup : " << cpp_strerror(-ret) << dendl;
	    return ret;
	  }
	}
      } else {
	ldpp_dout(dpp, 0) << "zonegroup " << zg.get_name() << " missing zone for master_zone=" <<
	  zg.master_zone << dendl;
        // 非空组无法确定合法主站时按参数无效返回。
	return -EINVAL;
      }
    }
    // 连接使用所选主站的端点列表，此处未像组内远端那样跳过空列表。
    const auto& endpoints = master->second.endpoints;
    // 以目标组标识登记连接，认证使用本站系统密钥。
    add_new_connection_to_map(zonegroup_conn_map, zg, new RGWRESTConn(cct, zg.get_id(), endpoints, zone_params->system_key, zonegroup->get_id(), zg.api_name));
    // 只有周期明确指定主组且当前组匹配时才创建独立主站连接。
    if (!current_period->get_master_zonegroup().empty() &&
        zg.get_id() == current_period->get_master_zonegroup()) {
      // 单独分配供主站请求使用，不能与组连接表共用待释放的指针。
      rest_master_conn = new RGWRESTConn(cct, zg.get_id(), endpoints, zone_params->system_key, zonegroup->get_id(), zg.api_name);
    }
  }

  return 0;
}

// 缺少周期拓扑时，只能从本站所属组推断主站连接。
int RGWSI_Zone::init_zg_from_local(const DoutPrefixProvider *dpp, optional_yield y)
{
  ldpp_dout(dpp, 20) << "zonegroup " << zonegroup->get_name() << dendl;
  // 非主组直接完成本地初始化，不建立跨组连接。
  if (zonegroup->is_master_zonegroup()) {
    // use endpoints from the zonegroup's master zone
    // 按配置的主站标识查找可提供端点的组成员。
    auto master = zonegroup->zones.find(zonegroup->master_zone);
    // 缺失时仅尝试可唯一确定的单站修复。
    if (master == zonegroup->zones.end()) {
      // fix missing master zone for a single zone zonegroup
      // 主站字段为空且恰有一个成员时才允许补写。
      if (zonegroup->master_zone.empty() && zonegroup->zones.size() == 1) {
        // 用唯一成员作为本次连接的端点来源。
	master = zonegroup->zones.begin();
	ldpp_dout(dpp, 0) << "zonegroup " << zonegroup->get_name() << " missing master_zone, setting zone " <<
	  master->second.name << " id:" << master->second.id << " as master" << dendl;
        // 先更新服务中的组副本，再以允许覆盖的方式写回配置存储。
	zonegroup->master_zone = master->second.id;
	int ret = cfgstore->create_zonegroup(dpp, y, false, *zonegroup, nullptr);
        // 写回失败时不创建主站连接，返回存储层错误。
	if (ret < 0) {
	  ldpp_dout(dpp, 0) << "error initializing zonegroup : " << cpp_strerror(-ret) << dendl;
	  return ret;
	}
      } else {
	ldpp_dout(dpp, 0) << "zonegroup " << zonegroup->get_name() << " missing zone for "
          "master_zone=" << zonegroup->master_zone << dendl;
        // 本地主组即使为空也会在无法选出主站时返回错误。
	return -EINVAL;
      }
    }
    // 从最终选中的主站取得端点，连接对象单独归服务持有。
    const auto& endpoints = master->second.endpoints;
    // 使用本站系统密钥和组的接口名称构造主站连接。
    rest_master_conn = new RGWRESTConn(cct, zonegroup->get_id(), endpoints, zone_params->system_key, zonegroup->get_id(), zonegroup->api_name);
  }

  return 0;
}

// 返回本地参数副本，供放置池查找和模块配置读取。
const RGWZoneParams& RGWSI_Zone::get_zone_params() const
{
  return *zone_params;
}

// 公开属性取自站点快照，和按标识建立的组成员索引分开保存。
const RGWZone& RGWSI_Zone::get_zone() const
{
  return *zone_public_config;
}

// 优先复制本站所属组，其他组依赖当前周期查询。
int RGWSI_Zone::get_zonegroup(const string& id, RGWZoneGroup& zg) const
{
  int ret = 0;
  // 本地组即使没有周期也可返回，包含启动时对主站字段的修复。
  if (id == zonegroup->get_id()) {
    zg = *zonegroup;
  // 仅在周期标识非空时才委托周期查找其他组。
  } else if (!current_period->get_id().empty()) {
    ret = current_period->get_zonegroup(zg, id);
  }
  // 无周期且标识不匹配时仍返回初始零值，输出对象未被赋值。
  return ret;
}

// 借用服务持有的域对象，缺省时返回初始化分配的默认对象。
const RGWRealm& RGWSI_Zone::get_realm() const
{
  return *realm;
}

// 提供周期拓扑和配置的只读视图，避免复制各组映射。
const RGWPeriod& RGWSI_Zone::get_current_period() const
{
  return *current_period;
}

// 返回周期对象内的标识，调用方据此区分无周期配置。
const string& RGWSI_Zone::get_current_period_id() const
{
  return current_period->get_id();
}

// 判断本站实际写入许可，同时考虑模块能力和公开只读设置。
bool RGWSI_Zone::zone_is_writeable()
{
  return writeable_zone && !get_zone().is_read_only();
}

// 复用启动阶段查出的短标识，避免每次访问周期映射。
uint32_t RGWSI_Zone::get_zone_short_id() const
{
  return zone_short_id;
}

// 从本站内部参数取名称，不依赖组成员索引是否齐全。
const string& RGWSI_Zone::zone_name() const
{
  return get_zone_params().get_name();
}

// 按完整标识查找组成员配置，命中时借出索引内副本的地址。
RGWZone* RGWSI_Zone::find_zone(const rgw_zone_id& id)
{
  auto iter = zone_by_id.find(id);
  // 未知标识不创建默认站点。
  if (iter == zone_by_id.end()) {
    return nullptr;
  }
  return &(iter->second);
}

// 查找启动时为组内远端保存的连接。
RGWRESTConn *RGWSI_Zone::get_zone_conn(const rgw_zone_id& zone_id) {
  auto citer = zone_conn_map.find(zone_id.id);
  // 本站或无端点站点即使有配置也会在这里返回空指针。
  if (citer == zone_conn_map.end()) {
    return NULL;
  }

  return citer->second;
}

// 按站点名称查连接需要先经过完整的名称索引。
RGWRESTConn *RGWSI_Zone::get_zone_conn_by_name(const string& name) {
  auto i = zone_id_by_name.find(name);
  // 未登记的名字无法转换为连接表使用的标识。
  if (i == zone_id_by_name.end()) {
    return NULL;
  }

  // 名称存在仍可能没有对应的远端连接。
  return get_zone_conn(i->second);
}

// 仅解析名称，不检查站点是否具备同步或连接条件。
bool RGWSI_Zone::find_zone_id_by_name(const string& name, rgw_zone_id *id) {
  auto i = zone_id_by_name.find(name);
  // 失败时保留调用方输出参数的原值。
  if (i == zone_id_by_name.end()) {
    return false;
  }
  // 命中时调用方必须提供可写的标识地址。
  *id = i->second; 
  return true;
}

// 供驱动判断是否应关闭同步线程，条件齐备时仍由驱动决定是否启动。
bool RGWSI_Zone::need_to_sync() const
{
  // 本组主站、主站连接和当前周期缺一不可，连接存在也不代表端点可达。
  return !(zonegroup->master_zone.empty() ||
	   !rest_master_conn ||
	   current_period->get_id().empty());
}

// 元数据主站须同时满足组级和站点级的主站条件。
bool RGWSI_Zone::is_meta_master() const
{
  // 非主组内的主站也不能承担全局元数据主站职责。
  if (!zonegroup->is_master_zonegroup()) {
    return false;
  }

  // 在主组内用公开站点标识核对被指定的主站。
  return (zonegroup->master_zone == zone_public_config->id);
}

// 仅元数据主站在桶元数据可能跨站传播时需要记录变更。
bool RGWSI_Zone::need_to_log_metadata() const
{
  return is_meta_master() && is_syncing_bucket_meta();
}

// 根据部署拓扑决定重新分片是否必须经过组特性检查。
bool RGWSI_Zone::can_reshard() const
{
  // 无当前周期时不要求站点组启用重新分片特性。
  if (current_period->get_id().empty()) {
    return true; // no realm
  }
  // 仅一个组且本组只有一个成员时也无需跨站协调。
  if (zonegroup->zones.size() == 1 && current_period->is_single_zonegroup()) {
    return true; // single zone/zonegroup
  }
  // 'resharding' feature enabled in zonegroup
  // 其他拓扑必须由组配置明确支持重新分片。
  return zonegroup->supports(rgw::zone_features::resharding);
}

// 判断拓扑是否提供其他站点接收桶元数据，不检查单个桶的数据策略。
/**
  * Check to see if the bucket metadata could be synced
  * Returns false is the bucket is not synced
  */
bool RGWSI_Zone::is_syncing_bucket_meta() const
{
  /* no current period  */
  // 即使本地组列出多个成员，没有周期也不启用此判断。
  if (current_period->get_id().empty()) {
    return false;
  }

  // 本组有多个成员或周期内至少两个组各有成员即可，空组不计入后者。
  return zonegroup->zones.size() > 1 || current_period->is_multi_zonegroups_with_zones();
}


// 为新桶选定目标和存储类别，再核对本站能否实际承载。
int RGWSI_Zone::select_new_bucket_location(const DoutPrefixProvider *dpp, const RGWUserInfo& user_info, const string& zonegroup_id,
					   const rgw_placement_rule& request_rule,
					   rgw_placement_rule *pselected_rule_name, RGWZonePlacementInfo *rule_info,
					   optional_yield y)
{
  /* first check that zonegroup exists within current period. */
  RGWZoneGroup zonegroup;
  // 使用请求指定的组查放置目标，物理池仍取自本站参数。
  int ret = get_zonegroup(zonegroup_id, zonegroup);
  // 组查询返回负值时直接退出，不尝试用户或组的默认目标。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "could not find zonegroup " << zonegroup_id << " in current period" << dendl;
    return ret;
  }

  // 保留最终命中的规则来源，供请求未指定存储类别时继承。
  const rgw_placement_rule *used_rule;

  /* find placement rule. Hierarchy: request rule > user default rule > zonegroup default rule */
  std::map<std::string, RGWZoneGroupPlacementTarget>::const_iterator titer;

  // 请求给出目标名时以它为准，查不到也不降级到默认目标。
  if (!request_rule.name.empty()) {
    used_rule = &request_rule;
    // 在指定组的公开目标中查找，尚未验证本站是否配置对应池。
    titer = zonegroup.placement_targets.find(request_rule.name);
    // 请求的目标不存在时向上返回位置约束错误。
    if (titer == zonegroup.placement_targets.end()) {
      ldpp_dout(dpp, 0) << "could not find requested placement id " << request_rule 
                    << " within zonegroup " << dendl;
      return -ERR_INVALID_LOCATION_CONSTRAINT;
    }
  // 请求没有目标名时，优先采用用户配置的默认规则。
  } else if (!user_info.default_placement.name.empty()) {
    used_rule = &user_info.default_placement;
    // 用户默认目标同样必须在所选组中登记。
    titer = zonegroup.placement_targets.find(user_info.default_placement.name);
    // 用户指定的默认目标失效时直接报错，不再尝试组默认值。
    if (titer == zonegroup.placement_targets.end()) {
      ldpp_dout(dpp, 0) << "could not find user default placement id " << user_info.default_placement
                    << " within zonegroup " << dendl;
      return -ERR_INVALID_LOCATION_CONSTRAINT;
    }
  } else {
    // 两级均未给出目标名时，组默认名缺失有专门的配置错误码。
    if (zonegroup.default_placement.name.empty()) { // zonegroup default rule as fallback, it should not be empty.
      ldpp_dout(dpp, 0) << "misconfiguration, zonegroup default placement id should not be empty." << dendl;
      return -ERR_ZONEGROUP_DEFAULT_PLACEMENT_MISCONFIGURATION;
    } else {
      // 采用组默认规则时也保留它携带的存储类别。
      used_rule = &zonegroup.default_placement;
      // 默认名非空仍需确认目标表中确实存在该名称。
      titer = zonegroup.placement_targets.find(zonegroup.default_placement.name);
      // 有名称却无目标条目时按位置约束无效返回。
      if (titer == zonegroup.placement_targets.end()) {
        ldpp_dout(dpp, 0) << "could not find zonegroup default placement id " << zonegroup.default_placement
                      << " within zonegroup " << dendl;
        return -ERR_INVALID_LOCATION_CONSTRAINT;
      }
    }
  }

  /* now check tag for the rule, whether user is permitted to use rule */
  // 三条选择路径都在此处对命中的目标执行相同的授权检查。
  const auto& target_rule = titer->second;
  // 目标未限制标签时直接允许，否则用户至少要有一个匹配标签。
  if (!target_rule.user_permitted(user_info.placement_tags)) {
    ldpp_dout(dpp, 0) << "user not permitted to use placement rule " << titer->first  << dendl;
    // 标签不匹配属于权限错误，不能通过改选其他目标绕过。
    return -EPERM;
  }

  // 即使目标名来自默认规则，请求仍可单独指定存储类别。
  const string *storage_class = &request_rule.storage_class;

  // 请求未指定类别时才继承刚才选中的规则值。
  if (storage_class->empty()) {
    storage_class = &used_rule->storage_class;
  }

  // 用目标表中的名称与最终类别组成待验证规则。
  rgw_placement_rule rule(titer->first, *storage_class);

  // 可选输出在本地池校验前写入，调用方仍需检查最终返回码。
  if (pselected_rule_name) {
    *pselected_rule_name = rule;
  }

  // 交给本站校验实际池映射，只有通过才会填写放置详情。
  return select_bucket_location_by_rule(dpp, rule, rule_info, y);
}

// 按已选规则验证本地放置配置，允许只做检查而不取回详情。
int RGWSI_Zone::select_bucket_location_by_rule(const DoutPrefixProvider *dpp, const rgw_placement_rule& location_rule, RGWZonePlacementInfo *rule_info, optional_yield y)
{
  // 缺少目标名就没有查池映射的键，直接返回参数错误。
  if (location_rule.name.empty()) {
    return -EINVAL;
  }

  /*
   * make sure that zone has this rule configured. We're
   * checking it for the local zone, because that's where this bucket object is going to
   * reside.
   */
  // 在本站私有参数中把组级目标名映射到具体池配置。
  auto piter = zone_params->placement_pools.find(location_rule.name);
  // 组中存在目标也可能在本站缺少对应池，此时不能放置桶。
  if (piter == zone_params->placement_pools.end()) {
    /* couldn't find, means we cannot really place data for this bucket in this zone */
    ldpp_dout(dpp, 0) << "ERROR: This zone does not contain placement rule "
                  << location_rule << " present in the zonegroup!" << dendl;
    return -EINVAL;
  }

  // 先取得规范化的存储类别再查本地配置。
  auto storage_class = location_rule.get_storage_class();
  // 目标存在但类别未配置时同样返回参数错误。
  if (!piter->second.storage_class_exists(storage_class)) {
    ldpp_dout(dpp, 5) << "requested storage class does not exist: " << storage_class << dendl;
    return -EINVAL;
  }


  // 验证均通过后才可把该目标的完整配置交给调用方。
  RGWZonePlacementInfo& placement_info = piter->second;

  // 空指针表示只验证规则，非空时复制配置而非借出内部地址。
  if (rule_info) {
    *rule_info = placement_info;
  }

  return 0;
}

// 作为桶放置入口，先排除缺少本地池映射的旧配置。
int RGWSI_Zone::select_bucket_placement(const DoutPrefixProvider *dpp, const RGWUserInfo& user_info, const string& zonegroup_id,
                                        const rgw_placement_rule& placement_rule,
                                        rgw_placement_rule *pselected_rule, RGWZonePlacementInfo *rule_info,
					optional_yield y)
{
  // 映射为空时不尝试从旧式放置配置推断目标。
  if (zone_params->placement_pools.empty()) {
    return -EINVAL; // legacy placement no longer supported
  }

  // 将请求规则和两个可选输出交给新桶选择路径，保留它的错误码。
  return select_new_bucket_location(dpp, user_info, zonegroup_id, placement_rule,
                                    pselected_rule, rule_info, y);
}

// 尝试从公开配置指定的重定向站点选择一个端点。
bool RGWSI_Zone::get_redirect_zone_endpoint_url(string *url)
{
  // 未设置重定向目标时保留调用方传入的地址。
  if (zone_public_config->redirect_zone.empty()) {
    return false;
  }

  // 重定向配置按站点标识引用启动时建立的组内远端连接。
  auto iter = zone_conn_map.find(zone_public_config->redirect_zone);
  // 目标无连接时无法选择地址，即使该站点已在组内登记。
  if (iter == zone_conn_map.end()) {
    ldout(cct, 0) << "ERROR: cannot find entry for redirect zone: " << zone_public_config->redirect_zone << dendl;
    return false;
  }

  RGWRESTConn *conn = iter->second;

  // 用临时端点承接选择结果，避免失败时改写原地址。
  RGWEndpoint ep{*url};
  // 由连接按端点及地址的失败记录选择候选项。
  int ret = conn->get_endpoint(ep);
  // 选取失败时对外只返回假，具体错误留在日志中。
  if (ret < 0) {
    ldout(cct, 0) << "ERROR: redirect zone, conn->get_endpoint() returned ret=" << ret << dendl;
    return false;
  }
  // 只有选择成功才写回地址，此处尚未发送重定向请求。
  *url = ep.get_url();

  return true;
}

