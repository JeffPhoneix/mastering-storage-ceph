// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <optional>
#include <boost/algorithm/string.hpp>

#include "common/errno.h"

#include "rgw_zone.h"
#include "rgw_sal.h"
#include "rgw_sal_config.h"
#include "driver/rados/rgw_sync.h"

#include "services/svc_zone.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

// 每个新周期的首个修订号为一，零不能作为已提交版本写入。
#define FIRST_EPOCH 1

struct RGWAccessKey;

// 集中保留默认池名、旧区域命名和配置对象的寻址约定。
namespace rgw_zone_defaults {

// 桶索引和额外数据分别使用不同的默认后缀。
static std::string default_bucket_index_pool_suffix = "rgw.buckets.index";
static std::string default_storage_extra_pool_suffix = "rgw.buckets.non-ec";
// 站点信息对象与名称索引使用不同前缀。
static std::string zone_info_oid_prefix = "zone_info.";

std::string zone_names_oid_prefix = "zone_names.";
// 旧区域和新站点组的对象名分开保留。
std::string region_info_oid_prefix = "region_info.";
std::string zone_group_info_oid_prefix = "zonegroup_info.";
std::string default_region_info_oid = "default.region";
std::string default_zone_group_info_oid = "default.zonegroup";
std::string region_map_oid = "region_map";
// 无域且未指定站点时按这两个固定名称引导启动。
std::string default_zonegroup_name = "default";
std::string default_zone_name = "default";
std::string zonegroup_names_oid_prefix = "zonegroups_names.";
// 三类配置各自允许覆盖根池，缺省时共用同一池名。
std::string RGW_DEFAULT_ZONE_ROOT_POOL = "rgw.root";
std::string RGW_DEFAULT_ZONEGROUP_ROOT_POOL = "rgw.root";
std::string RGW_DEFAULT_PERIOD_ROOT_POOL = "rgw.root";
// 普通对象数据池由站点名前缀和该后缀组成。
std::string default_storage_pool_suffix = "rgw.buckets.data";

}

using namespace std;
using namespace rgw_zone_defaults;

// 将访问凭据作为完整子对象导出，调用者需保护输出内容。
void encode_json_plain(const char *name, const RGWAccessKey& val, Formatter *f)
{
  f->open_object_section(name);
  // 使用明文格式保留重新导入所需的密钥字段。
  val.dump_plain(f);
  f->close_section();
}

// 将组内成员数组的一项还原为按站点标识寻址的记录。
static void decode_zones(map<rgw_zone_id, RGWZone>& zones, JSONObj *o)
{
  RGWZone z;
  // 先完成旧格式标识回填，再取键。
  z.decode_json(o);
  // 重复标识由数组中后读到的成员覆盖。
  zones[z.id] = z;
}

// 将放置目标数组还原为按规则名查找的映射。
static void decode_placement_targets(map<string, RGWZoneGroupPlacementTarget>& targets, JSONObj *o)
{
  RGWZoneGroupPlacementTarget t;
  // 解码时会为缺少存储类的目标补上标准类。
  t.decode_json(o);
  // 同名目标保留最后一次解码的值。
  targets[t.name] = t;
}

list<RGWZone> RGWZone::generate_test_instances()
{
  list<RGWZone> o;
  o.emplace_back();
  o.emplace_back();
  return o;
}

// 随站点组导出成员的公开配置，物理池和系统凭据留在本地参数中。
void RGWZone::dump(Formatter *f) const
{
  // 标识用于重建成员表，名称还参与同步来源匹配。
  encode_json("id", id, f);
  encode_json("name", name, f);
  // 其他站点据此取得可连接地址。
  encode_json("endpoints", endpoints, f);
  // 日志开关描述成员配置，不携带任何日志分片进度。
  encode_json("log_data", log_data, f);
  // 桶索引分片上限与元数据日志分片数分别配置。
  encode_json("bucket_index_max_shards", bucket_index_max_shards, f);
  // 读写限制与分层模块类型分别传递。
  encode_json("read_only", read_only, f);
  encode_json("tier_type", tier_type, f);
  // 即使允许全部来源，也保留显式来源集合以供切换。
  encode_json("sync_from_all", sync_from_all, f);
  encode_json("sync_from", sync_from, f);
  // 重定向目标独立于允许同步的来源。
  encode_json("redirect_zone", redirect_zone, f);
  // 这里只声明成员具备的能力，组级开关另行编码。
  encode_json("supported_features", supported_features, f);
}

// 读取共享成员配置，兼容仅以名称标识站点的旧输入。
void RGWZone::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("name", name, obj);
  // 空标识也按旧格式处理，保证回调可用名称作键。
  if (id.empty()) {
    id = name;
  }
  // 地址和日志配置直接取自成员记录。
  JSONDecoder::decode_json("endpoints", endpoints, obj);
  JSONDecoder::decode_json("log_data", log_data, obj);
  // 恢复索引分片限制和站点写入限制。
  JSONDecoder::decode_json("bucket_index_max_shards", bucket_index_max_shards, obj);
  JSONDecoder::decode_json("read_only", read_only, obj);
  // 来源模块是否允许导出数据由站点服务另行检查。
  JSONDecoder::decode_json("tier_type", tier_type, obj);
  // 缺少此开关时允许所有来源，显式传入假值才按名称筛选。
  JSONDecoder::decode_json("sync_from_all", sync_from_all, true, obj);
  // 集合元素是源站点名，不能直接用成员表的标识查找。
  JSONDecoder::decode_json("sync_from", sync_from, obj);
  // 分别恢复请求重定向和站点支持清单。
  JSONDecoder::decode_json("redirect_zone", redirect_zone, obj);
  JSONDecoder::decode_json("supported_features", supported_features, obj);
}

// 选取存放站点组配置对象的根池。
rgw_pool RGWZoneGroup::get_pool(CephContext *cct_) const
{
  // 未指定专用根池时使用内建名称。
  if (cct_->_conf->rgw_zonegroup_root_pool.empty()) {
    return rgw_pool(RGW_DEFAULT_ZONEGROUP_ROOT_POOL);
  }

  return rgw_pool(cct_->_conf->rgw_zonegroup_root_pool);
}

// 从周期中的组记录恢复成员索引、默认放置规则和同步策略。
void RGWZoneGroup::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("name", name, obj);
  // 没有独立标识的旧区域使用名称作为组标识。
  if (id.empty()) {
    derr << "old format " << dendl;
    JSONDecoder::decode_json("name", name, obj);
    id = name;
  }
  // 接口区域名称与配置对象名称可以不同。
  JSONDecoder::decode_json("api_name", api_name, obj);
  // 主组标志和组内主站点是两级选择。
  JSONDecoder::decode_json("is_master", is_master, obj);
  // 组级连接地址与普通、网站访问域名分别读取。
  JSONDecoder::decode_json("endpoints", endpoints, obj);
  JSONDecoder::decode_json("hostnames", hostnames, obj);
  JSONDecoder::decode_json("hostnames_s3website", hostnames_s3website, obj);
  // 此处只读主站标识，组装周期时才核对成员资格。
  JSONDecoder::decode_json("master_zone", master_zone, obj);
  // 数组中每项通过回调按站点标识入表。
  JSONDecoder::decode_json("zones", zones, decode_zones, obj);
  // 放置目标按名称入表，实际池由各站点参数决定。
  JSONDecoder::decode_json("placement_targets", placement_targets, decode_placement_targets, obj);
  string pr;
  // 先取规则字符串，再拆出目标名和存储类。
  JSONDecoder::decode_json("default_placement", pr, obj);
  default_placement.from_str(pr);
  // 周期汇总时按域标识筛选组。
  JSONDecoder::decode_json("realm_id", realm_id, obj);
  // 组级同步策略独立于各成员保留的来源名单。
  JSONDecoder::decode_json("sync_policy", sync_policy, obj);
  // 只读取已启用项，不自动并入程序支持的全部能力。
  JSONDecoder::decode_json("enabled_features", enabled_features, obj);
}

// 读取本地配置中的池和凭据，不在解码阶段创建池或启动后台任务。
void RGWZoneParams::decode_json(JSONObj *obj)
{
  // 保留传入的站点身份，缺失标识可在创建时生成。
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("name", name, obj);
  // 桶元数据根位置、控制通知和去重各自寻址。
  JSONDecoder::decode_json("domain_root", domain_root, obj);
  JSONDecoder::decode_json("control_pool", control_pool, obj);
  JSONDecoder::decode_json("dedup_pool", dedup_pool, obj);
  // 回收队列与生命周期任务分别绑定独立的存储上下文。
  JSONDecoder::decode_json("gc_pool", gc_pool, obj);
  JSONDecoder::decode_json("lc_pool", lc_pool, obj);
  // 同步状态使用日志池，意图日志另有位置。
  JSONDecoder::decode_json("log_pool", log_pool, obj);
  JSONDecoder::decode_json("intent_log_pool", intent_log_pool, obj);
  // 角色元数据、重分片任务和用量日志分别取址。
  JSONDecoder::decode_json("roles_pool", roles_pool, obj);
  JSONDecoder::decode_json("reshard_pool", reshard_pool, obj);
  JSONDecoder::decode_json("usage_log_pool", usage_log_pool, obj);
  // 用户查找按访问密钥、邮箱、Swift 名称和用户标识分开建索引。
  JSONDecoder::decode_json("user_keys_pool", user_keys_pool, obj);
  JSONDecoder::decode_json("user_email_pool", user_email_pool, obj);
  JSONDecoder::decode_json("user_swift_pool", user_swift_pool, obj);
  JSONDecoder::decode_json("user_uid_pool", user_uid_pool, obj);
  // 单独读取一次性口令的位置。
  JSONDecoder::decode_json("otp_pool", otp_pool, obj);
  // 通知队列与主题定义可以使用不同的池。
  JSONDecoder::decode_json("notif_pool", notif_pool, obj);
  JSONDecoder::decode_json("topics_pool", topics_pool, obj);
  // 账户和用户组分别保存，在此不解析成员关系。
  JSONDecoder::decode_json("account_pool", account_pool, obj);
  JSONDecoder::decode_json("group_pool", group_pool, obj);
  // 桶日志位置独立于多站点同步日志。
  JSONDecoder::decode_json("bucket_logging_pool", bucket_logging_pool, obj);
  // 站点间认证使用本地系统凭据。
  JSONDecoder::decode_json("system_key", system_key, obj);
  // 目标名映射到本站点的索引池、数据池和存储类。
  JSONDecoder::decode_json("placement_pools", placement_pools, obj);
  // 保留模块配置并记录本站点所属的域。
  JSONDecoder::decode_json("tier_config", tier_config, obj);
  JSONDecoder::decode_json("realm_id", realm_id, obj);
  // 恢复任务和向量元数据分别取址。
  JSONDecoder::decode_json("restore_pool", restore_pool, obj);
  JSONDecoder::decode_json("vector_pool", vector_pool, obj);
}

// 导出本地站点配置，字段集合与二进制格式有差异，例如此处没有身份提供方池。
void RGWZoneParams::dump(Formatter *f) const
{
  encode_json("id", id, f);
  encode_json("name", name, f);
  // 根位置和控制池随站点身份一起导出。
  encode_json("domain_root", domain_root, f);
  encode_json("control_pool", control_pool, f);
  encode_json("dedup_pool", dedup_pool, f);
  // 分开输出回收、生命周期和同步日志位置，保留各自的命名空间。
  encode_json("gc_pool", gc_pool, f);
  encode_json("lc_pool", lc_pool, f);
  encode_json("log_pool", log_pool, f);
  // 意图日志、用量日志和重分片记录各有独立键名。
  encode_json("intent_log_pool", intent_log_pool, f);
  encode_json("usage_log_pool", usage_log_pool, f);
  encode_json("roles_pool", roles_pool, f);
  encode_json("reshard_pool", reshard_pool, f);
  // 按查找方式列出用户索引位置。
  encode_json("user_keys_pool", user_keys_pool, f);
  encode_json("user_email_pool", user_email_pool, f);
  encode_json("user_swift_pool", user_swift_pool, f);
  encode_json("user_uid_pool", user_uid_pool, f);
  encode_json("otp_pool", otp_pool, f);
  // 分开记录通知队列、主题和账户相关元数据的位置。
  encode_json("notif_pool", notif_pool, f);
  encode_json("topics_pool", topics_pool, f);
  encode_json("account_pool", account_pool, f);
  encode_json("group_pool", group_pool, f);
  encode_json("bucket_logging_pool", bucket_logging_pool, f);
  // 系统凭据经明文路径输出，不能把结果当作公开成员配置。
  encode_json_plain("system_key", system_key, f);
  // 同时保留放置映射、模块参数和域归属。
  encode_json("placement_pools", placement_pools, f);
  encode_json("tier_config", tier_config, f);
  encode_json("realm_id", realm_id, f);
  // 补充恢复任务及向量元数据的位置。
  encode_json("restore_pool", restore_pool, f);
  encode_json("vector_pool", vector_pool, f);
}

// 站点配置根池由进程配置决定，与站点内的桶元数据池分开。
rgw_pool RGWZoneParams::get_pool(CephContext *cct) const
{
  // 空配置回退到默认根池。
  if (cct->_conf->rgw_zone_root_pool.empty()) {
    return rgw_pool(RGW_DEFAULT_ZONE_ROOT_POOL);
  }

  return rgw_pool(cct->_conf->rgw_zone_root_pool);
}

// 以已有站点的池集合为参照，为单个候选位置避重。
rgw_pool fix_zone_pool_dup(const set<rgw_pool>& pools,
                           const string& default_prefix,
                           const string& default_suffix,
                           const rgw_pool& suggested_pool)
{
  // 先转成包含命名空间的字符串，再拆分前后缀。
  string suggested_name = suggested_pool.to_str();

  string prefix = default_prefix;
  string suffix = default_suffix;

  // 显式指定的位置优先，只有发生冲突才改写它。
  if (!suggested_pool.empty()) {
    // 在第一个点处分开，没找到点时整个字符串都作前缀。
    prefix = suggested_name.substr(0, suggested_name.find("."));
    suffix = suggested_name.substr(prefix.length());
  }

  // 先尝试原名，避免无冲突时引入随机后缀。
  rgw_pool pool(prefix + suffix);
 
  // 每次碰撞都重新生成中间部分，保留原后缀并再次查重。
  while (pools.count(pool)) {
    pool = prefix + "_" + std::to_string(std::rand()) + suffix;
  }
  // 这里只返回候选值，不向占用集合登记或预留池。
  return pool;
}

// 汇集一个站点已登记的位置，供其他站点初始化池名时避让。
void add_zone_pools(const RGWZoneParams& info,
                    std::set<rgw_pool>& pools)
{
  // 该清单未加入生命周期池和恢复池，避重范围以实际插入项为准。
  pools.insert(info.domain_root);
  pools.insert(info.control_pool);
  pools.insert(info.dedup_pool);
  pools.insert(info.gc_pool);
  // 同时收集通用日志位置与各类专用日志位置。
  pools.insert(info.log_pool);
  pools.insert(info.bucket_logging_pool);
  pools.insert(info.intent_log_pool);
  pools.insert(info.usage_log_pool);
  // 用户索引即使共用物理池也可使用不同命名空间。
  pools.insert(info.user_keys_pool);
  pools.insert(info.user_email_pool);
  pools.insert(info.user_swift_pool);
  pools.insert(info.user_uid_pool);
  // 还需避开身份、通知和账户等服务已使用的位置。
  pools.insert(info.otp_pool);
  pools.insert(info.roles_pool);
  pools.insert(info.reshard_pool);
  pools.insert(info.oidc_pool);
  pools.insert(info.notif_pool);
  pools.insert(info.topics_pool);
  pools.insert(info.account_pool);
  pools.insert(info.group_pool);
  pools.insert(info.vector_pool);

  // 遍历所有放置目标，索引池和额外池按目标登记。
  for (const auto& [pname, placement] : info.placement_pools) {
    pools.insert(placement.index_pool);
    // 各存储类可能有自己的数据池。
    for (const auto& [sname, sc] : placement.storage_classes.get_all()) {
      // 只收集显式存在的可选值，避免解引用未设置的池。
      if (sc.data_pool) {
        pools.insert(sc.data_pool.get());
      }
    }
    pools.insert(placement.data_extra_pool);
  }
}

// 用当前字段名保存默认组引用。
void RGWDefaultZoneGroupInfo::dump(Formatter *f) const {
  encode_json("default_zonegroup", default_zonegroup, f);
}

// 读取默认组引用时兼容区域时代的字段名。
void RGWDefaultZoneGroupInfo::decode_json(JSONObj *obj) {

  JSONDecoder::decode_json("default_zonegroup", default_zonegroup, obj);
  /* backward compatability with region */
  // 新字段为空时才尝试旧名称。
  if (default_zonegroup.empty()) {
    JSONDecoder::decode_json("default_region", default_zonegroup, obj);
  }
}

// 兼容没有组标识的旧记录，主组可以匹配空值。
int RGWZoneGroup::equals(const string& other_zonegroup) const
{
  if (is_master && other_zonegroup.empty())
    return true;

  // 其余情况只比较标识，不按组名或接口名匹配。
  return (id  == other_zonegroup);
}

// 将默认配置对象的引用保存为标识。
void RGWDefaultSystemMetaObjInfo::dump(Formatter *f) const {
  encode_json("default_id", default_id, f);
}

// 按默认标识字段恢复引用，实际对象需另行读取。
void RGWDefaultSystemMetaObjInfo::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("default_id", default_id, obj);
}

// 返回放置规则对应的算法引用，未配置时使用长期有效的常量。
const string& RGWZoneParams::get_compression_type(const rgw_placement_rule& placement_rule) const
{
  static const std::string NONE{"none"};
  // 先定位目标，避免在错误的类表中查询。
  auto p = placement_pools.find(placement_rule.name);
  // 目标缺失时按不压缩处理。
  if (p == placement_pools.end()) {
    return NONE;
  }
  // 以规则规范化后的存储类获取算法。
  const auto& type = p->second.get_compression_type(placement_rule.get_storage_class());
  // 已找到目标但算法为空也统一返回 none。
  return !type.empty() ? type : NONE;
}

// run an MD5 hash on the zone_id and return the first 32 bits
// 从站点完整标识生成紧凑数值，用于周期内区分站点。
static uint32_t gen_short_zone_id(const std::string zone_id)
{
  unsigned char md5[CEPH_CRYPTO_MD5_DIGESTSIZE];
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  // 摘要输入只包含标识字节，不包括结尾空字符。
  hash.Update((const unsigned char *)zone_id.c_str(), zone_id.size());
  hash.Final(md5);

  uint32_t short_id;
  // 按本机字节序复制摘要开头四字节。
  memcpy((char *)&short_id, md5, sizeof(short_id));
  // 保留零表示未找到，映射到一后仍需由调用方查重。
  return std::max(short_id, 1u);
}

// 将单个组并入周期，同时更新派生索引和短标识表。
int RGWPeriodMap::update(const RGWZoneGroup& zonegroup, CephContext *cct)
{
  // 同一主组可再次更新，另一个组同时声明为主则在修改前拒绝。
  if (zonegroup.is_master_zonegroup() && (!master_zonegroup.empty() && zonegroup.get_id() != master_zonegroup)) {
    ldout(cct,0) << "Error updating periodmap, multiple master zonegroups configured "<< dendl;
    ldout(cct,0) << "master zonegroup: " << master_zonegroup << " and  " << zonegroup.get_id() <<dendl;
    return -EINVAL;
  }
  // 查出旧副本，以便改名后删除原接口索引。
  map<string, RGWZoneGroup>::iterator iter = zonegroups.find(zonegroup.get_id());
  if (iter != zonegroups.end()) {
    RGWZoneGroup& old_zonegroup = iter->second;
    // 只有非空接口名才由这条更新路径建索引。
    if (!old_zonegroup.api_name.empty()) {
      zonegroups_by_api.erase(old_zonegroup.api_name);
    }
  }
  // 替换整个组快照，后续短标识冲突不会撤销这次替换。
  zonegroups[zonegroup.get_id()] = zonegroup;

  // 非空接口名映射到新副本，同名键会被覆盖。
  if (!zonegroup.api_name.empty()) {
    zonegroups_by_api[zonegroup.api_name] = zonegroup;
  }

  // 主组写入自己的标识。
  if (zonegroup.is_master_zonegroup()) {
    master_zonegroup = zonegroup.get_id();
  // 原主组被降级时清空选择，普通组更新不影响其他主组。
  } else if (master_zonegroup == zonegroup.get_id()) {
    master_zonegroup = "";
  }

  // 对新快照中的每个站点补齐短标识。
  for (auto& i : zonegroup.zones) {
    auto& zone = i.second;
    // 已登记的完整标识沿用之前的值。
    if (short_zone_ids.find(zone.id) != short_zone_ids.end()) {
      continue;
    }
    // calculate the zone's short id
    // 先生成候选值，再检查整个周期的值域。
    uint32_t short_id = gen_short_zone_id(zone.id);

    // search for an existing zone with the same short id
    for (auto& s : short_zone_ids) {
      // 不同站点短标识相同时报冲突，不会自动重选。
      if (s.second == short_id) {
        ldout(cct, 0) << "New zone '" << zone.name << "' (" << zone.id
                      << ") generates the same short_zone_id " << short_id
                      << " as existing zone id " << s.first << dendl;
        // 之前登记的成员及组索引仍在内存中，调用方应停止使用这次结果。
        return -EEXIST;
      }
    }

    // 确认唯一后才使新值参与后续成员的查重。
    short_zone_ids[zone.id] = short_id;
  }

  return 0;
}

// 查询周期中已分配的短标识，不就地生成。
uint32_t RGWPeriodMap::get_zone_short_id(const string& zone_id) const
{
  auto i = short_zone_ids.find(zone_id);
  // 缺失返回保留值零。
  if (i == short_zone_ids.end()) {
    return 0;
  }
  return i->second;
}

// 遍历各组的成员名，命中第一项即复制组和站点。
bool RGWPeriodMap::find_zone_by_name(const string& zone_name,
                                     RGWZoneGroup *zonegroup,
                                     RGWZone *zone) const
{
  // 外层按组标识顺序访问快照。
  for (auto& iter : zonegroups) {
    auto& zg = iter.second;
    // 成员表按标识索引，名称匹配需逐个检查。
    for (auto& ziter : zg.zones) {
      auto& z = ziter.second;

      // 命中才改写两个输出对象。
      if (z.name == zone_name) {
        *zonegroup = zg;
        *zone = z;
        return true;
      }
    }
  }

  // 全部未命中时保持输出原值。
  return false;
}

namespace rgw {
/// Generate a random uuid for realm/period/zonegroup/zone ids
// 为配置记录生成独立于可变名称的字符串标识。
std::string gen_random_uuid()
{
  uuid_d uuid;
  uuid.generate_random();
  return uuid.to_string();
}

// 分页汇总其他站点使用的池，供创建或更新本站点时避重。
int get_zones_pool_set(const DoutPrefixProvider *dpp,
                       optional_yield y,
                       rgw::sal::ConfigStore* cfgstore,
                       std::string_view my_zone_id,
                       std::set<rgw_pool>& pools)
{
  // 每页最多容纳一百二十八个名称，下一页复用这块空间。
  std::array<std::string, 128> zone_names;
  rgw::sal::ListResult<std::string> listing;
  do {
    // 将上一页返回的续查位置交回配置存储，首轮从空位置开始。
    int r = cfgstore->list_zone_names(dpp, y, listing.next,
                                      zone_names, listing);
    // 列表失败时不能将部分集合视作完整的避重依据。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to list zones with " << cpp_strerror(r) << dendl;
      return r;
    }

    // 只处理本页实际返回的名称。
    for (const auto& name : listing.entries) {
      RGWZoneParams info;
      // 逐个读取完整参数，只读扫描无需申请写入器。
      r = cfgstore->read_zone_by_name(dpp, y, name, info, nullptr);
      // 列名后若有站点已无法读取，立即终止本轮收集。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "failed to load zone " << name
            << " with " << cpp_strerror(r) << dendl;
        return r;
      }
      // 排除同一标识的旧配置，允许本站点继续使用原池。
      if (info.get_id() != my_zone_id) {
        // 将该站点的服务池和放置池合并到跨页集合。
        add_zone_pools(info, pools);
      }
    }
  // 空续查标记才表示遍历结束。
  } while (!listing.next.empty());

  return 0;
}

}

// 从周期配置中按作用范围读取配额和限流。
void RGWPeriodConfig::decode_json(JSONObj *obj)
{
  // 桶和用户配额分别生效。
  JSONDecoder::decode_json("bucket_quota", quota.bucket_quota, obj);
  JSONDecoder::decode_json("user_quota", quota.user_quota, obj);
  // 用户和桶限流使用不同的配置项。
  JSONDecoder::decode_json("user_ratelimit", user_ratelimit, obj);
  JSONDecoder::decode_json("bucket_ratelimit", bucket_ratelimit, obj);
  // 匿名请求与账户也各自保留限流参数。
  JSONDecoder::decode_json("anonymous_ratelimit", anon_ratelimit, obj);
  JSONDecoder::decode_json("account_ratelimit", account_ratelimit, obj);
}

// 将域内共享限制编码给接收周期的站点。
void RGWPeriodConfig::dump(Formatter *f) const
{
  // 配额按桶和用户分开传递。
  encode_json("bucket_quota", quota.bucket_quota, f);
  encode_json("user_quota", quota.user_quota, f);
  // 四种限流参数按名称区分，不依赖二进制字段顺序。
  encode_json("user_ratelimit", user_ratelimit, f);
  encode_json("bucket_ratelimit", bucket_ratelimit, f);
  encode_json("anonymous_ratelimit", anon_ratelimit, f);
  encode_json("account_ratelimit", account_ratelimit, f);
}

// 导出组快照，供周期交换时重建成员和放置目标。
void RGWZoneGroup::dump(Formatter *f) const
{
  // 同时保留持久标识、配置名和接口名。
  encode_json("id", id , f);
  encode_json("name", name , f);
  encode_json("api_name", api_name, f);
  // 组的主从角色与后面的组内主站分别编码。
  encode_json("is_master", is_master, f);
  // 连接端点与两类请求域名使用各自的字段。
  encode_json("endpoints", endpoints, f);
  encode_json("hostnames", hostnames, f);
  encode_json("hostnames_s3website", hostnames_s3website, f);
  // 主站引用必须能在成员数组中找到对应标识。
  encode_json("master_zone", master_zone, f);
  // 只导出映射值，解码端从成员和目标自身取键。
  encode_json_map("zones", zones, f); /* more friendly representation */
  encode_json_map("placement_targets", placement_targets, f); /* more friendly representation */
  // 默认规则按字符串交换，接收方再拆出存储类。
  encode_json("default_placement", default_placement, f);
  encode_json("realm_id", realm_id, f);
  // 同步策略与组级能力开关随快照传播。
  encode_json("sync_policy", sync_policy, f);
  encode_json("enabled_features", enabled_features, f);
}

// 解析组允许使用的放置目标及其存储类。
void RGWZoneGroupPlacementTarget::decode_json(JSONObj *obj)
{
  // 名称用作目标索引，标签用于约束目标选择。
  JSONDecoder::decode_json("name", name, obj);
  JSONDecoder::decode_json("tags", tags, obj);
  JSONDecoder::decode_json("storage_classes", storage_classes, obj);
  // 未列出任何类时仍允许标准存储类。
  if (storage_classes.empty()) {
    storage_classes.insert(RGW_STORAGE_CLASS_STANDARD);
  }
  // 分层目标另存远端配置，不由标准类占位项代替。
  JSONDecoder::decode_json("tier_targets", tier_targets, obj);
}

// 输出站点对某个放置目标的实际存储布局。
void RGWZonePlacementInfo::dump(Formatter *f) const
{
  // 索引和额外数据单独选池，普通数据池按存储类输出。
  encode_json("index_pool", index_pool, f);
  encode_json("storage_classes", storage_classes, f);
  encode_json("data_extra_pool", data_extra_pool, f);
  // 索引类型使用数字表示，头对象内联开关单独保留。
  encode_json("index_type", (uint32_t)index_type, f);
  encode_json("inline_data", inline_data, f);

  /* no real need for backward compatibility of compression_type and data_pool in here,
   * rather not clutter the output */
}

list<RGWZonePlacementInfo> RGWZonePlacementInfo::generate_test_instances()
{
  list<RGWZonePlacementInfo> o;
  o.emplace_back();
  o.emplace_back();
  o.back().index_pool = rgw_pool("rgw.buckets.index");
  
  o.back().data_extra_pool = rgw_pool("rgw.buckets.non-ec");
  o.back().index_type = rgw::BucketIndexType::Normal;
  o.back().inline_data = false;
  return o;
}

// 合并新式按类配置和旧式顶层数据池、压缩字段。
void RGWZonePlacementInfo::decode_json(JSONObj *obj)
{
  // 先加载现代布局，为旧字段的局部覆盖提供基础。
  JSONDecoder::decode_json("index_pool", index_pool, obj);
  JSONDecoder::decode_json("storage_classes", storage_classes, obj);
  JSONDecoder::decode_json("data_extra_pool", data_extra_pool, obj);
  uint32_t it;
  // 先接收无符号数，再转成桶索引类型。
  JSONDecoder::decode_json("index_type", it, obj);
  // 缺少开关时沿用允许内联的行为，显式关闭仍有效。
  if(!JSONDecoder::decode_json("inline_data", inline_data, obj)) {
    inline_data = true;
  }
  index_type = (rgw::BucketIndexType)it;

  /* backward compatibility, these are now defined in storage_classes */
  string standard_compression_type;
  string *pcompression = nullptr;
  // 仅字段存在时才传入覆盖值，空字符串与缺失可区分。
  if (JSONDecoder::decode_json("compression", standard_compression_type, obj)) {
    pcompression = &standard_compression_type;
  }
  rgw_pool standard_data_pool;
  rgw_pool *ppool = nullptr;
  // 旧数据池和压缩算法可以各自单独出现。
  if (JSONDecoder::decode_json("data_pool", standard_data_pool, obj)) {
    ppool = &standard_data_pool;
  }
  // 至少提供一项才更新标准类，其余类不受影响。
  if (ppool || pcompression) {
    // 被调方只复制非空指针所指的字段，未传入的保留原配置。
    storage_classes.set_storage_class(RGW_STORAGE_CLASS_STANDARD, ppool, pcompression);
  }
}

// 导出目标的访问标签和可用存储类。
void RGWZoneGroupPlacementTarget::dump(Formatter *f) const
{
  encode_json("name", name, f);
  encode_json("tags", tags, f);
  encode_json("storage_classes", storage_classes, f);
  // 没有分层目标时省略对应字段。
  if (!tier_targets.empty()) {
    encode_json("tier_targets", tier_targets, f);
  }
}

// 读取生命周期转储后的本地保留策略与远端恢复配置。
void RGWZoneGroupPlacementTier::decode_json(JSONObj *obj)
{
  // 类型决定后续要读取哪些专用子对象。
  JSONDecoder::decode_json("tier_type", tier_type, obj);
  JSONDecoder::decode_json("storage_class", storage_class, obj);
  // 分开记录头对象和当前版本的保留开关，此处未做依赖校验。
  JSONDecoder::decode_json("retain_head_object", retain_head_object, obj);
  JSONDecoder::decode_json("retain_current_version", retain_current_version, obj);
  // 普通云端和归档层都需要通用的 S3 连接参数。
  if (is_tier_type_s3()) {
    JSONDecoder::decode_json("s3", t.s3, obj);
  }
  // 按需读回开关、恢复保留天数和落地存储类分别配置。
  JSONDecoder::decode_json("allow_read_through", allow_read_through, obj);
  JSONDecoder::decode_json("read_through_restore_days", read_through_restore_days, obj);
  JSONDecoder::decode_json("restore_storage_class", restore_storage_class, obj);
  // 归档层在通用参数之外还需恢复等级及天数。
  if (is_tier_type_s3_glacier()) {
    JSONDecoder::decode_json("s3-glacier", s3_glacier, obj);
  }
}

// 将各存储类的名称直接用作对象字段名。
void RGWZoneStorageClasses::dump(Formatter *f) const
{
  // 每个类独立输出可选的数据池和压缩算法。
  for (auto& i : m) {
    encode_json(i.first.c_str(), i.second, f);
  }
}

list<RGWZoneStorageClasses> RGWZoneStorageClasses::generate_test_instances()
{
  list<RGWZoneStorageClasses> o;
  o.emplace_back();
  return o;
}

// 从动态字段名重建存储类表并刷新标准类指针。
void RGWZoneStorageClasses::decode_json(JSONObj *obj)
{
  JSONFormattable f;
  // 先枚举对象中的键，避免预设可用类名。
  decode_json_obj(f, obj);

  // 按枚举出的名称回到原始节点读取具体配置。
  for (auto& field : f.object()) {
    JSONObj *field_obj = obj->find_obj(field.first);
    // 刚枚举出的字段必须能在同一输入中找到。
    assert(field_obj);

    // 每个字段解码到对应类的映射值。
    decode_json_obj(m[field.first], field_obj);
  }
  // 即使输入没有标准类也会补建条目，指针借用表内元素。
  standard_class = &m[RGW_STORAGE_CLASS_STANDARD];
}

// 将归档恢复期限和取回等级转换成交换格式。
void RGWZoneGroupTierS3Glacier::dump(Formatter *f) const
{
  // 天数控制归档对象恢复后的可用期限。
  encode_json("glacier_restore_days", glacier_restore_days, f);
  string s;
  // 加急和不指定等级各有专用字符串，其余按标准等级输出。
  if (glacier_restore_tier_type == Expedited) {
    s = "Expedited";
  } else if (glacier_restore_tier_type == NoTier) {
    s = "NoTier";
  } else {
    s = "Standard";
  }
  encode_json("glacier_restore_tier_type", s, f);
}

// 按约定的大小写解析归档取回设置。
void RGWZoneGroupTierS3Glacier::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("glacier_restore_days", glacier_restore_days, obj);
  string s;
  JSONDecoder::decode_json("glacier_restore_tier_type", s, obj);
  // 只有精确匹配的加急名称才选加急取回。
  if (s == "Expedited") {
    glacier_restore_tier_type = Expedited;
  // 保留不指定等级的独立含义。
  } else if (s == "NoTier") {
    glacier_restore_tier_type = NoTier;
  } else {
    // 未知或缺失的等级回退到标准档。
    glacier_restore_tier_type = Standard;
  }
}

// 序列化存储类对应的云端转储和读回策略。
void RGWZoneGroupPlacementTier::dump(Formatter *f) const
{
  encode_json("tier_type", tier_type, f);
  encode_json("storage_class", storage_class, f);
  // 同时保留两个开关，供生命周期路径判断是否删除本地对象。
  encode_json("retain_head_object", retain_head_object, f);
  encode_json("retain_current_version", retain_current_version, f);
  // 两种 S3 分层都携带连接及目标配置。
  if (is_tier_type_s3()) {
    encode_json("s3", t.s3, f);
  }
  // 将按需读回策略与恢复落地位置一并传递。
  encode_json("allow_read_through", allow_read_through, f);
  encode_json("read_through_restore_days", read_through_restore_days, f);
  encode_json("restore_storage_class", restore_storage_class, f);

  // 仅归档层额外输出取回设置。
  if (is_tier_type_s3_glacier()) {
    encode_json("s3-glacier", s3_glacier, f);
  }
}

// 解析云端连接、目标桶布局和分段传输参数。
void RGWZoneGroupPlacementTierS3::decode_json(JSONObj *obj)
{
  // 端点、访问凭据和区域共同用于建立远端连接。
  JSONDecoder::decode_json("endpoint", endpoint, obj);
  JSONDecoder::decode_json("access_key", key.id, obj);
  JSONDecoder::decode_json("secret", key.key, obj);
  JSONDecoder::decode_json("region", region, obj);
  string s;
  JSONDecoder::decode_json("host_style", s, obj);
  // 只有明确指定虚拟主机方式才把桶名放进主机名。
  if (s != "virtual") {
    host_style = PathStyle;
  } else {
    host_style = VirtualStyle;
  }
  // 目标区域约束与远端存储类分别用于建桶和对象写入。
  JSONDecoder::decode_json("location_constraint", location_constraint, obj);
  JSONDecoder::decode_json("target_storage_class", target_storage_class, obj);
  // 共享目标路径与按源桶命名的模板由开关选择。
  JSONDecoder::decode_json("target_path", target_path, obj);
  JSONDecoder::decode_json("target_by_bucket", target_by_bucket, obj);
  JSONDecoder::decode_json("target_by_bucket_prefix", target_by_bucket_prefix, obj);
  // 保留源授权主体到目标主体的映射。
  JSONDecoder::decode_json("acl_mappings", acl_mappings, obj);
  // 分段阈值和最小分段大小均以字节计。
  JSONDecoder::decode_json("multipart_sync_threshold", multipart_sync_threshold, obj);
  JSONDecoder::decode_json("multipart_min_part_size", multipart_min_part_size, obj);
}

// 转储和恢复共用目标桶命名规则，必须对同一来源展开相同模板。
std::string RGWZoneGroupPlacementTierS3::make_target_bucket_name(
    const std::string& zonegroup_name,
    const std::string& storage_class,
    const std::string& bucket_name,
    const std::string& tenant,
    const std::string& owner) const
{
  // 逐次就地替换一个占位符的所有出现位置。
  auto substitute = [](std::string& target, const std::string& placeholder,
                       const std::string& value) {
    size_t pos = 0;
    // 从上次替换末尾继续找，允许同一变量出现多次。
    while ((pos = target.find(placeholder, pos)) != std::string::npos) {
      target.replace(pos, placeholder.size(), value);
      // 跳过刚插入的值，避免本轮重复展开值内的同名占位符。
      pos += value.size();
    }
  };

  // 两种模式独立判断是否配置了自定义模板。
  const bool has_custom_target = !target_path.empty();
  const bool has_custom_bucket_prefix = !target_by_bucket_prefix.empty();

  std::string templ;

  // 按源桶划分时只采用专用前缀或含桶名的默认模板。
  if (target_by_bucket) {
    // 非空前缀也可以是包含占位符的完整模板。
    if (has_custom_bucket_prefix) {
      templ = target_by_bucket_prefix;
    } else {
      templ = "rgwx-${zonegroup}-${storage_class}-${bucket}";
    }
  } else {
    // 共享模式优先使用指定路径，默认按组和存储类共用目标。
    if (has_custom_target) {
      templ = target_path;
    } else {
      templ = "rgwx-${zonegroup}-${storage_class}-cloud-bucket";
    }
  }

  // 只有按桶模式才展开桶、租户和所有者变量。
  if (target_by_bucket) {
    // 替换前记录模板是否已指定桶名位置。
    const bool has_bucket_token = templ.find("${bucket}") != std::string::npos;
    substitute(templ, "${bucket}", bucket_name);
    // 纯前缀也必须附上源桶名，避免不同源桶落到同名目标。
    if (!has_bucket_token) {
      // 已有分隔符时不再补连字符，空前缀也不补。
      if (!templ.empty() && templ.back() != '-' && templ.back() != '/') {
        templ.push_back('-');
      }
      templ.append(bucket_name);
    }
    // 所有者由调用方从源桶的账户或用户身份取得。
    substitute(templ, "${tenant}", tenant);
    substitute(templ, "${owner}", owner);
  }

  // 两种模式都展开组名和存储类。
  substitute(templ, "${zonegroup}", zonegroup_name);
  substitute(templ, "${storage_class}", storage_class);

  // 最后统一转小写，这一步不校验桶名是否合法。
  boost::algorithm::to_lower(templ);

  return templ;
}

// 只导出该类已设置的属性，保留未设置与显式空值的区别。
void RGWZoneStorageClass::dump(Formatter *f) const
{
  // 可选数据池有值时才解引用。
  if (data_pool) {
    encode_json("data_pool", data_pool.get(), f);
  }
  // 压缩设置不依赖是否显式指定了池。
  if (compression_type) {
    encode_json("compression_type", compression_type.get(), f);
  }
}

list<RGWZoneStorageClass> RGWZoneStorageClass::generate_test_instances()
{
  list<RGWZoneStorageClass> o;
  o.emplace_back();
  o.emplace_back();
  o.back().data_pool = rgw_pool("pool1");
  o.back().compression_type = "zlib";
  return o;
}

// 按类读取可选的数据池与压缩算法。
void RGWZoneStorageClass::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("data_pool", data_pool, obj);
  JSONDecoder::decode_json("compression_type", compression_type, obj);
}

// 将远端访问控制映射中的主体类别转换为内部枚举。
void RGWTierACLMapping::decode_json(JSONObj *obj)
{
  string s;
  JSONDecoder::decode_json("type", s, obj);
  // 邮件地址和组标识使用不同的授权主体类型。
  if (s == "email") {
    type = ACL_TYPE_EMAIL_USER;
  } else if (s == "uri") {
    type = ACL_TYPE_GROUP;
  } else {
    // 其他输入按规范用户标识处理。
    type = ACL_TYPE_CANON_USER;
  }

  // 分开保存用于匹配的源标识和改写后的目标标识。
  JSONDecoder::decode_json("source_id", source_id, obj);
  JSONDecoder::decode_json("dest_id", dest_id, obj);
}

// 导出远端连接和上传策略，结果中包含访问密钥。
void RGWZoneGroupPlacementTierS3::dump(Formatter *f) const
{
  encode_json("endpoint", endpoint, f);
  // 访问标识和密钥内容均直接写入输出。
  encode_json("access_key", key.id, f);
  encode_json("secret", key.key, f);
  encode_json("region", region, f);
  // 将内部寻址方式转换为接收端识别的字符串。
  string s = (host_style == PathStyle ? "path" : "virtual");
  encode_json("host_style", s, f);
  // 远端建桶约束与写入存储类分开传递。
  encode_json("location_constraint", location_constraint, f);
  encode_json("target_storage_class", target_storage_class, f);
  // 同时保留两套模板，切换模式时仍可使用原参数。
  encode_json("target_path", target_path, f);
  encode_json("target_by_bucket", target_by_bucket, f);
  encode_json("target_by_bucket_prefix", target_by_bucket_prefix, f);
  // 传递授权映射及以字节计的分段配置。
  encode_json("acl_mappings", acl_mappings, f);
  encode_json("multipart_sync_threshold", multipart_sync_threshold, f);
  encode_json("multipart_min_part_size", multipart_min_part_size, f);
}

// 将内部授权主体转换为目标配置识别的类型名。
void RGWTierACLMapping::dump(Formatter *f) const
{
  string s;
  // 邮箱按地址表示，组用资源标识表示，其他类型统一用用户标识。
  switch (type) {
    case ACL_TYPE_EMAIL_USER:
      s = "email";
      break;
    case ACL_TYPE_GROUP:
      s = "uri";
      break;
    default:
      s = "id";
      break;
  }
  // 类型与源、目标标识共同构成一条映射。
  encode_json("type", s, f);
  encode_json("source_id", source_id, f);
  encode_json("dest_id", dest_id, f);
}

// 周期拓扑只传组数组和短标识表，接口名索引不随之输出。
void RGWPeriodMap::dump(Formatter *f) const
{
  encode_json("id", id, f);
  encode_json_map("zonegroups", zonegroups, f);
  encode_json("short_zone_ids", short_zone_ids, f);
}

// 从组数组的一项构建按组标识寻址的快照。
static void decode_zonegroups(map<string, RGWZoneGroup>& zonegroups, JSONObj *o)
{
  RGWZoneGroup zg;
  // 先解析组内成员及旧格式标识，再写入主表。
  zg.decode_json(o);
  // 重复组标识取后读到的配置。
  zonegroups[zg.get_id()] = zg;
}

// 读取周期拓扑时兼容旧区域字段，不在此重建接口名索引。
void RGWPeriodMap::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj);
  // 对每个数组元素调用组解码回调。
  JSONDecoder::decode_json("zonegroups", zonegroups, decode_zonegroups, obj);
  /* backward compatability with region */
  // 新组表为空才尝试旧区域映射。
  if (zonegroups.empty()) {
    JSONDecoder::decode_json("regions", zonegroups, obj);
  }
  /* backward compatability with region */
  // 尚无主组标识时尝试旧主区域字段。
  if (master_zonegroup.empty()) {
    JSONDecoder::decode_json("master_region", master_zonegroup, obj);
  }
  // 使用发送方给出的短标识，不在接收端重新计算。
  JSONDecoder::decode_json("short_zone_ids", short_zone_ids, obj);
}

// 二进制解码后从主表还原运行时索引。
void RGWPeriodMap::decode(bufferlist::const_iterator& bl) {
  DECODE_START(2, bl);
  decode(id, bl);
  // 主表和主组标识在第一版中已经存在。
  decode(zonegroups, bl);
  decode(master_zonegroup, bl);
  // 第二版开始携带站点短标识。
  if (struct_v >= 2) {
    decode(short_zone_ids, bl);
  }
  DECODE_FINISH(bl);

  // 丢弃旧索引，防止残留已移除的接口名。
  zonegroups_by_api.clear();
  // 遍历刚读入的组，为每个接口名建立副本。
  for (map<string, RGWZoneGroup>::iterator iter = zonegroups.begin();
       iter != zonegroups.end(); ++iter) {
    RGWZoneGroup& zonegroup = iter->second;
    // 这里也索引空名称，重复名称以遍历到的最后一组为准。
    zonegroups_by_api[zonegroup.api_name] = zonegroup;
    // 成员中的主组标记可覆盖先前解码的主组标识。
    if (zonegroup.is_master_zonegroup()) {
      master_zonegroup = zonegroup.get_id();
    }
  }
}

// 写入可恢复拓扑的主数据，省略可从组表派生的接口索引。
void RGWPeriodMap::encode(bufferlist& bl) const
{
  ENCODE_START(2, 1, bl);
  encode(id, bl);
  encode(zonegroups, bl);
  // 主组标识后追加第二版引入的短标识映射。
  encode(master_zonegroup, bl);
  encode(short_zone_ids, bl);
  ENCODE_FINISH(bl);
}

// 按站点标识在各组成员表中查找，命中后交付两个副本。
bool RGWPeriodMap::find_zone_by_id(const rgw_zone_id& zone_id,
                                   RGWZoneGroup *zonegroup,
                                   RGWZone *zone) const
{
  // 周期没有按站点直接定位组的索引，需依次查组。
  for (auto& iter : zonegroups) {
    auto& zg = iter.second;

    // 组内按标识直接查表，无需遍历成员名称。
    auto ziter = zg.zones.find(zone_id);
    // 首次命中即停止，失败路径不会改写输出。
    if (ziter != zg.zones.end()) {
      *zonegroup = zg;
      *zone = ziter->second;
      return true;
    }
  }

  return false;
}

namespace rgw {

// 在内存中补齐各类池名，逐项避开调用者提供的已用位置。
int init_zone_pool_names(const DoutPrefixProvider *dpp, optional_yield y,
                         const std::set<rgw_pool>& pools, RGWZoneParams& info)
{
  // 根位置、控制池和去重池都以站点名作为默认前缀。
  info.domain_root = fix_zone_pool_dup(pools, info.name, ".rgw.meta:root", info.domain_root);
  info.control_pool = fix_zone_pool_dup(pools, info.name, ".rgw.control", info.control_pool);
  info.dedup_pool = fix_zone_pool_dup(pools, info.name, ".rgw.dedup", info.dedup_pool);
  // 回收、生命周期和恢复任务默认共用日志池，靠命名空间区分。
  info.gc_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log:gc", info.gc_pool);
  info.lc_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log:lc", info.lc_pool);
  info.restore_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log:restore", info.restore_pool);
  // 通用日志位置与意图、用量日志分别查重。
  info.log_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log", info.log_pool);
  info.intent_log_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log:intent", info.intent_log_pool);
  info.usage_log_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log:usage", info.usage_log_pool);
  // 不同用户索引默认复用元数据池的不同命名空间。
  info.user_keys_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:users.keys", info.user_keys_pool);
  info.user_email_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:users.email", info.user_email_pool);
  info.user_swift_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:users.swift", info.user_swift_pool);
  info.user_uid_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:users.uid", info.user_uid_pool);
  // 角色和身份提供方使用元数据池，重分片任务归入日志池。
  info.roles_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:roles", info.roles_pool);
  info.reshard_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log:reshard", info.reshard_pool);
  info.otp_pool = fix_zone_pool_dup(pools, info.name, ".rgw.otp", info.otp_pool);
  info.oidc_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:oidc", info.oidc_pool);
  // 通知队列和桶日志与主题定义分开寻址。
  info.notif_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log:notif", info.notif_pool);
  info.bucket_logging_pool = fix_zone_pool_dup(pools, info.name, ".rgw.log:logging", info.bucket_logging_pool);
  info.topics_pool =
      fix_zone_pool_dup(pools, info.name, ".rgw.meta:topics", info.topics_pool);
  // 账户、用户组和向量记录按元数据类型隔离。
  info.account_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:accounts", info.account_pool);
  info.group_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:groups", info.group_pool);
  info.vector_pool = fix_zone_pool_dup(pools, info.name, ".rgw.meta:vector", info.vector_pool);

  // 对每个放置目标分别确定索引和额外数据位置。
  for (auto& [pname, placement] : info.placement_pools) {
    placement.index_pool = fix_zone_pool_dup(pools, info.name, "." + default_bucket_index_pool_suffix, placement.index_pool);
    placement.data_extra_pool= fix_zone_pool_dup(pools, info.name, "." + default_storage_extra_pool_suffix, placement.data_extra_pool);
    // 遍历该目标的存储类，保留没有独立池的类。
    for (auto& [sname, sc] : placement.storage_classes.get_all()) {
      // 可选值存在但池名为空时仍需生成默认数据池名。
      if (sc.data_pool) {
        sc.data_pool = fix_zone_pool_dup(pools, info.name, "." + default_storage_pool_suffix, *sc.data_pool);
      }
    }
  }

  return 0;
}

// 选出一个可供访问组的地址，不探测端点连通性。
std::string get_zonegroup_endpoint(const RGWZoneGroup& info)
{
  // 组自身配置了端点就直接采用首项。
  if (!info.endpoints.empty()) {
    return info.endpoints.front();
  }
  // use zonegroup's master zone endpoints
  // 仅在组地址缺失时查组内主站点。
  auto z = info.zones.find(info.master_zone);
  // 主站引用必须有效且至少配置了一个地址。
  if (z != info.zones.end() && !z->second.endpoints.empty()) {
    return z->second.endpoints.front();
  }
  // 无候选时以空串报告。
  return "";
}

// 先检查本地组，再从可选周期中借用其他组的配置。
const RGWZoneGroup* find_zonegroup_by_id(const RGWZoneGroup& local_zonegroup,
                                         const std::optional<RGWPeriod>& period,
                                         const std::string& zonegroup_id)
{
  // 本地主组可兼容请求中留空的组标识。
  if (local_zonegroup.equals(zonegroup_id)) {
    return &local_zonegroup;
  }
  // 无周期时无法继续解析其他组。
  if (!period) {
    return nullptr;
  }
  const auto& zonegroups = period->period_map.zonegroups;
  // 周期查找只按精确标识匹配。
  auto z = zonegroups.find(zonegroup_id);
  if (z == zonegroups.end()) {
    return nullptr;
  }
  // 指针指向周期持有的值，不能跨快照重载使用。
  return &z->second;
}

// 合并站点的公开属性并重算全组日志标志，函数本身不写配置存储。
int add_zone_to_group(const DoutPrefixProvider* dpp, RGWZoneGroup& zonegroup,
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
                      const rgw::zone_features::set& disable_features)
{
  // 成员键和显示名称均取自站点本地参数。
  const std::string& zone_id = zone_params.id;
  const std::string& zone_name = zone_params.name;

  // 无标识无法建立组内成员索引。
  if (zone_id.empty()) {
    ldpp_dout(dpp, -1) << __func__ << " requires a zone id" << dendl;
    return -EINVAL;
  }
  // 空名称不能用于按名匹配同步来源。
  if (zone_name.empty()) {
    ldpp_dout(dpp, -1) << __func__ << " requires a zone name" << dendl;
    return -EINVAL;
  }

  // check for duplicate zone name on insert
  // 仅新增标识走重名检查，已有成员更新跳过这轮扫描。
  if (!zonegroup.zones.count(zone_id)) {
    // 逐个比较其他成员名称，命中即在修改前拒绝插入。
    for (const auto& [id, zone] : zonegroup.zones) {
      if (zone.name == zone_name) {
        ldpp_dout(dpp, 0) << "ERROR: found existing zone name " << zone_name
            << " (" << id << ") in zonegroup " << zonegroup.name << dendl;
        return -EEXIST;
      }
    }
  }

  rgw_zone_id& master_zone = zonegroup.master_zone;
  // 非空指针表示显式指定主站角色，假值也必须处理。
  if (pis_master) {
    if (*pis_master) {
      // 已有不同主站时记录替换信息，仍允许改选。
      if (!master_zone.empty() && master_zone != zone_id) {
        ldpp_dout(dpp, 0) << "NOTICE: overriding master zone: "
            << master_zone << dendl;
      }
      // 仅改变组内主站，不提升该组为域的主组。
      master_zone = zone_id;
    // 显式降级只清除本站点自己的主站身份。
    } else if (master_zone == zone_id) {
      master_zone.clear();
    }
  // 未指定角色时，只有空组且没有主站标识才自动提升首个成员。
  } else if (master_zone.empty() && zonegroup.zones.empty()) {
    ldpp_dout(dpp, 0) << "NOTICE: promoted " << zone_name
        << " as new master_zone of zonegroup " << zonegroup.name << dendl;
    master_zone = zone_id;
  }

  // make sure the zone's placement targets are named in the zonegroup
  // 逐项登记本站点提供的放置目标名称。
  for (const auto& [name, placement] : zone_params.placement_pools) {
    auto target = RGWZoneGroupPlacementTarget{.name = name};
    // 已有目标保留原来的标签、存储类和分层配置。
    zonegroup.placement_targets.emplace(name, std::move(target));
  }

  // 新标识创建成员，已有标识就地更新，后续错误不会撤销这些修改。
  RGWZone& zone = zonegroup.zones[zone_params.id];
  zone.id = zone_params.id;
  zone.name = zone_params.name;
  // 空列表表示保留原端点，不能借此清空地址。
  if (!endpoints.empty()) {
    zone.endpoints = endpoints;
  }
  // 指针为空时不改只读状态。
  if (pread_only) {
    zone.read_only = *pread_only;
  }
  // 按需更新决定同步模块的分层类型。
  if (ptier_type) {
    zone.tier_type = *ptier_type;
  }
  // 接收全部来源与维护显式名单可以独立操作。
  if (psync_from_all) {
    zone.sync_from_all = *psync_from_all;
  }
  // 提供空字符串可显式清除重定向目标。
  if (predirect_zone) {
    zone.redirect_zone = *predirect_zone;
  }
  // 检查可选值是否存在，显式传零也会写入。
  if (bucket_index_max_shards) {
    zone.bucket_index_max_shards = *bucket_index_max_shards;
  }

  // add/remove sync_from
  // 先合并新增来源，集合自动去除重复名称。
  for (auto add : sync_from) {
    zone.sync_from.insert(add);
  }

  // 后执行删除，同名来源同时增删时以删除为准。
  for (const auto& rm : sync_from_rm) {
    auto i = zone.sync_from.find(rm);
    // 删除未登记的来源只警告，继续处理其他名称。
    if (i == zone.sync_from.end()) {
      ldpp_dout(dpp, 1) << "WARNING: zone \"" << rm
          << "\" was not in sync_from" << dendl;
      continue;
    }
    zone.sync_from.erase(i);
  }

  // add/remove supported features
  // 利用输入集合已有的排序和唯一性合并成员支持项。
  zone.supported_features.insert(boost::container::ordered_unique_range,
                                 enable_features.begin(),

                                 enable_features.end());

  // 逐项处理要撤销的能力，前面的修改已经生效于内存。
  for (const auto& feature : disable_features) {
    // 组仍依赖这项能力时拒绝撤销，需先调整组级开关。
    if (zonegroup.enabled_features.contains(feature)) {
      ldpp_dout(dpp, -1) << "ERROR: Cannot disable zone feature \"" << feature
          << "\" until it's been disabled in zonegroup " << zonegroup.name << dendl;
      return -EINVAL;
    }
    // 组未启用时再检查成员是否实际声明过该能力。
    auto i = zone.supported_features.find(feature);
    // 重复撤销只警告，不中断其余项。
    if (i == zone.supported_features.end()) {
      ldpp_dout(dpp, 1) << "WARNING: zone feature \"" << feature
          << "\" was not enabled in zone " << zone.name << dendl;
      continue;
    }
    // 删除成员声明，不改组级启用集合。
    zone.supported_features.erase(i);
  }

  // 多成员组打开数据日志标志，站点服务还要求同步模块支持数据导出。
  const bool log_data = zonegroup.zones.size() > 1;
  // 同时更新旧成员，确保加入第二个站点时首个站点也打开标志。
  for (auto& [id, zone] : zonegroup.zones) {
    zone.log_data = log_data;
  }

  return 0;
}

// 按调用者提供的最具体身份读取域，可一并取得对应写入器。
int read_realm(const DoutPrefixProvider* dpp, optional_yield y,
               sal::ConfigStore* cfgstore,
               std::string_view realm_id,
               std::string_view realm_name,
               RGWRealm& info,
               std::unique_ptr<sal::RealmWriter>* writer)
{
  // 指定标识后直接返回查找结果，失败不降级到名称。
  if (!realm_id.empty()) {
    return cfgstore->read_realm_by_id(dpp, y, realm_id, info, writer);
  }
  // 只有未给标识才按名称解析。
  if (!realm_name.empty()) {
    return cfgstore->read_realm_by_name(dpp, y, realm_name, info, writer);
  }
  // 两者皆空时使用集群默认域。
  return cfgstore->read_default_realm(dpp, y, info, writer);
}

// 建立域及初始周期，或将已有周期绑定到导入的域记录。
int create_realm(const DoutPrefixProvider* dpp, optional_yield y,
                 sal::ConfigStore* cfgstore, bool exclusive,
                 RGWRealm& info,
                 std::unique_ptr<sal::RealmWriter>* writer_out)
{
  // 名称索引要求域名非空。
  if (info.name.empty()) {
    ldpp_dout(dpp, -1) << __func__ << " requires a realm name" << dendl;
    return -EINVAL;
  }
  // 保留调用方指定的身份，缺失时才随机生成。
  if (info.id.empty()) {
    info.id = gen_random_uuid();
  }

  // if the realm already has a current_period, just make sure it exists
  std::optional<RGWPeriod> period;
  // 导入的域若已指向周期，先验证该周期可读。
  if (!info.current_period.empty()) {
    period.emplace();
    // 省略修订号以读取该周期的最新版本。
    int r = cfgstore->read_period(dpp, y, info.current_period,
                                  std::nullopt, *period);
    // 此时尚未写域，周期不可读就直接返回。
    if (r < 0) {
      ldpp_dout(dpp, -1) << __func__ << " failed to read realm's current_period="
          << info.current_period << " with " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // create the realm
  // 写入器由本函数暂持，用于随后设置当前周期。
  std::unique_ptr<sal::RealmWriter> writer;
  int r = 0;

  // read the existing realm to detect renames
  RGWRealm existing_realm;
  std::unique_ptr<sal::RealmWriter> existing_writer;
  // 只有允许覆盖且成功读取同标识异名记录时才走改名路径。
  if (!exclusive &&
      cfgstore->read_realm_by_id(dpp, y, info.id, existing_realm,
                                 &existing_writer) == 0 &&
      existing_realm.name != info.name) {
    // if the name changed, call rename() instead of create so that the old
    // name is unlinked
    // 在副本上准备旧名，保留调用者传入的新名称。
    RGWRealm new_realm = info;
    std::string new_name = std::move(new_realm.name);
    new_realm.name = existing_realm.name; // rename() expects current name in info
    // 通过原记录的写入器更新名称索引，避免旧名继续指向该域。
    r = existing_writer->rename(dpp, y, new_realm, new_name);
    // 改名失败时不能继续设置当前周期。
    if (r < 0) {
      ldpp_dout(dpp, -1) << __func__ << " failed to rename realm from "
          << existing_realm.name << " to " << new_name
          << ": " << cpp_strerror(r) << dendl;
      return r;
    }
    // 接管改名所用的写入器，后续写回同一域。
    writer = std::move(existing_writer);
  } else {
    // 同名或未读到原记录时交由创建接口按排他要求裁决。
    r = cfgstore->create_realm(dpp, y, exclusive, info, &writer);
    // 创建失败则没有可继续写回的域记录。
    if (r < 0) {
      return r;
    }
  }

  // 只有未指定现有周期时才初始化新周期。
  if (!period) {
    // initialize and exclusive-create the initial period
    period.emplace();
    // 周期及其拓扑须使用同一个新标识。
    period->id = gen_random_uuid();
    period->period_map.id = period->id;
    // 从第一版开始，将周期关联到刚写入的域。
    period->epoch = FIRST_EPOCH;
    period->realm_id = info.id;

    // 排他创建初始快照，避免覆盖同一版本对象。
    r = cfgstore->create_period(dpp, y, true, *period);
    // 此时域已写入，创建周期失败不会撤销域记录。
    if (r < 0) {
      ldpp_dout(dpp, -1) << __func__ << " failed to create the initial period id="
          << period->id << " for realm " << info.name
          << " with " << cpp_strerror(r) << dendl;
      return r;
    }

    // 快照写入后另行推进按标识查找时使用的最新修订号。
    r = cfgstore->update_latest_epoch(dpp, y, period->id, period->epoch);
    // 已有相同或更新版本时直接成功返回，跳过域指针更新和写入器移交。
    if (r == -EEXIST) {
      // already have this epoch (or a more recent one)
      ldpp_dout(dpp, -1) << "already have epoch >= " << period->get_epoch()
          << " for period " << period->get_id() << dendl;
      return 0;
    }
    // 其他错误原样返回，已创建的快照仍可能存在。
    if (r < 0) {
      ldpp_dout(dpp, -1) << "Error updating latest epoch for period " << period->get_id() <<
      ": " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // update the realm's current_period
  // 将验证过或新建的周期登记到域记录。
  r = realm_set_current_period(dpp, y, cfgstore, *writer, info, *period);
  // 写域失败时不向调用者移交写入器。
  if (r < 0) {
    return r;
  }

  // 仅在请求输出时转移独占所有权。
  if (writer_out) {
    *writer_out = std::move(writer);
  }
  return 0;
}

// 以域标识设置集群默认值，排他参数由调用者决定。
int set_default_realm(const DoutPrefixProvider* dpp, optional_yield y,
                      sal::ConfigStore* cfgstore, const RGWRealm& info,
                      bool exclusive)
{
  return cfgstore->write_default_realm_id(dpp, y, exclusive, info.id);
}

// 按域代次校验周期切换，写入域后再向本地配置复制快照。
int realm_set_current_period(const DoutPrefixProvider* dpp, optional_yield y,
                             sal::ConfigStore* cfgstore,
                             sal::RealmWriter& writer, RGWRealm& realm,
                             const RGWPeriod& period)
{
  // update realm epoch to match the period's
  // 拒绝旧代次，防止迟到的配置把域指回历史周期。
  if (realm.epoch > period.realm_epoch) {
    ldpp_dout(dpp, -1) << __func__ << " with old realm epoch "
        << period.realm_epoch << ", current epoch=" << realm.epoch << dendl;
    return -EINVAL;
  }
  // 同一代次只允许重用同一周期标识，不能形成两个不同指向。
  if (realm.epoch == period.realm_epoch && realm.current_period != period.id) {
    ldpp_dout(dpp, -1) << __func__ << " with same realm epoch "
        << period.realm_epoch << ", but different period id "
        << period.id << " != " << realm.current_period << dendl;
    return -EINVAL;
  }

  // 先修改传入对象，写入失败时内存值不会自动复原。
  realm.epoch = period.realm_epoch;
  realm.current_period = period.id;

  // update the realm object
  // 使用读取域时取得的写入器提交新的代次和周期标识。
  int r = writer.write(dpp, y, realm);
  // 域写入失败则不再覆盖本地组配置。
  if (r < 0) {
    ldpp_dout(dpp, -1) << __func__ << " failed to overwrite realm "
        << realm.name << " with " << cpp_strerror(r) << dendl;
    return r;
  }

  // reflect the zonegroup and period config
  // 此路径忽略本地副本更新错误，返回成功只说明域写入成功。
  (void) reflect_period(dpp, y, cfgstore, period);
  return 0;
}

// 将周期快照逐项写回本地配置，已写入的记录不会随后续失败回滚。
int reflect_period(const DoutPrefixProvider* dpp, optional_yield y,
                   sal::ConfigStore* cfgstore, const RGWPeriod& info)
{
  // overwrite the local period config and zonegroup objects
  // 允许覆盖既有的域级配置和同名组。
  constexpr bool exclusive = false;

  // 先更新所属域的配额及限流，再更新各组。
  int r = cfgstore->write_period_config(dpp, y, exclusive, info.realm_id,
                                        info.period_config);
  // 共享配置失败时尚未开始写组。
  if (r < 0) {
    ldpp_dout(dpp, -1) << __func__ << " failed to store period config for realm id="
        << info.realm_id << " with " << cpp_strerror(r) << dendl;
    return r;
  }

  // 只遍历快照中的组，不删除本地多出的组。
  for (auto& [zonegroup_id, zonegroup] : info.period_map.zonegroups) {
    // read the existing zonegroup to detect renames
    RGWZoneGroup existing_zg;
    std::unique_ptr<sal::ZoneGroupWriter> writer;
    // 读取旧名称和对应写入器，用来区分改名与普通覆盖。
    r = cfgstore->read_zonegroup_by_id(dpp, y, zonegroup_id, existing_zg, &writer);
    // 同一标识改名需要同时处理旧名称索引。
    if (r == 0 && existing_zg.name != zonegroup.name) {
      // if the name changed, call rename() instead of create
      RGWZoneGroup new_zg = zonegroup; // copy because zonegroup is const
      // 在可变副本上保留旧名称，把新名称单独传给改名接口。
      std::string new_name = std::move(new_zg.name);
      new_zg.name = std::move(existing_zg.name); // rename() expects current name in info
      // 通过读取时取得的写入器变更组名。
      r = writer->rename(dpp, y, new_zg, new_name);
      // 中途失败保留已写配置及前面各组的结果。
      if (r < 0) {
        ldpp_dout(dpp, -1) << __func__ << " failed to rename zonegroup from "
            << existing_zg.name << " to " << new_name
            << ": " << cpp_strerror(r) << dendl;
        return r;
      }
    } else {
      // 未检测到改名时直接覆盖，读取旧记录失败也会走此路径。
      r = cfgstore->create_zonegroup(dpp, y, exclusive, zonegroup, nullptr);
      // 写组失败后停止复制剩余组。
      if (r < 0) {
        ldpp_dout(dpp, -1) << __func__ << " failed to store zonegroup id="
            << zonegroup_id << " with " << cpp_strerror(r) << dendl;
        return r;
      }
    }
    // 仅主组尝试填补默认组位置。
    if (zonegroup.is_master) {
      // set master as default if no default exists
      constexpr bool exclusive = true;
      // 排他写避免替换已有默认值，写入失败不改变本函数返回值。
      r = set_default_zonegroup(dpp, y, cfgstore, zonegroup, exclusive);
      if (r == 0) {
        ldpp_dout(dpp, 1) << "Set the period's master zonegroup "
            << zonegroup.name << " as the default" << dendl;
      }
    }
  }
  return 0;
}

// 以域标识派生稳定的草稿名，便于分次编辑同一份草稿。
std::string get_staging_period_id(std::string_view realm_id)
{
  return string_cat_reserve(realm_id, ":staging");
}

// 将当前快照原地转成草稿，暂不写入配置存储。
void fork_period(const DoutPrefixProvider* dpp, RGWPeriod& info)
{
  ldpp_dout(dpp, 20) << __func__ << " realm id=" << info.realm_id
      << " period id=" << info.id << dendl;

  // 保留原标识作为提交时核对的前驱。
  info.predecessor_uuid = std::move(info.id);
  // 将外层标识改为暂存名，内嵌拓扑标识暂时保留。
  info.id = get_staging_period_id(info.realm_id);
  // 移除组及其派生索引，稍后重新汇总。
  info.period_map.reset();
  // 预留下一域代次，若主站未变，提交时会恢复原代次。
  info.realm_epoch++;
}

// 对草稿重新汇总本域各组，核对组内主站并装入共享配置。
int update_period(const DoutPrefixProvider* dpp, optional_yield y,
                  sal::ConfigStore* cfgstore, RGWPeriod& info)
{
  // clear zone short ids of removed zones. period_map.update() will add the
  // remaining zones back
  // 清空旧短标识，避免离组站点继续占用数值。
  info.period_map.short_zone_ids.clear();

  // list all zonegroups in the realm
  rgw::sal::ListResult<std::string> listing;
  std::array<std::string, 1000> zonegroup_names; // list in pages of 1000
  do {
    // 以返回的续查位置逐页读取组名，随后才按域过滤。
    int ret = cfgstore->list_zonegroup_names(dpp, y, listing.next,
                                             zonegroup_names, listing);
    // 列举失败终止汇总，此分支把负错误码取反后返回正值。
    if (ret < 0) {
      std::cerr << "failed to list zonegroups: " << cpp_strerror(-ret) << std::endl;
      return -ret;
    }
    // 仅遍历当前页有效的名称。
    for (const auto& name : listing.entries) {
      RGWZoneGroup zg;
      // 单组只读加载，不申请写入器。
      ret = cfgstore->read_zonegroup_by_name(dpp, y, name, zg, nullptr);
      // 单组读取失败仅告警跳过，草稿可能不含该组。
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "WARNING: failed to read zonegroup "
            << name << ": " << cpp_strerror(-ret) << dendl;
        continue;
      }

      // 排除其他域的组，避免将无关主站纳入候选。
      if (zg.realm_id != info.realm_id) {
        ldpp_dout(dpp, 20) << "skipping zonegroup " << zg.get_name()
            << " with realm id " << zg.realm_id
            << ", not on our realm " << info.realm_id << dendl;
        continue;
      }

      // 每个纳入的组都要有主站，即使该组不是主组。
      if (zg.master_zone.empty()) {
        ldpp_dout(dpp, 0) << "ERROR: zonegroup " << zg.get_name() << " should have a master zone " << dendl;
        return -EINVAL;
      }

      // 还要核实引用指向组内实际存在的成员。
      if (zg.zones.find(zg.master_zone) == zg.zones.end()) {
        ldpp_dout(dpp, 0) << "ERROR: zonegroup " << zg.get_name()
                     << " has a non existent master zone "<< dendl;
        return -EINVAL;
      }

      // 由主组及其主站确定拟议周期的元数据主站。
      if (zg.is_master_zonegroup()) {
        info.master_zonegroup = zg.get_id();
        info.master_zone = zg.master_zone;
      }

      // 合并组快照，同时核对主组唯一性和站点短标识碰撞。
      ret = info.period_map.update(zg, dpp->get_cct());
      // 合并失败直接终止，不能把已部分更新的草稿视作完整周期。
      if (ret < 0) {
        return ret;
      }
    } // foreach name in listing.entries
  // 续查位置为空表示已经读完最后一页。
  } while (!listing.next.empty());

  // read the realm's current period config
  // 拓扑完成后再取同一域的配额和限流配置。
  int ret = cfgstore->read_period_config(dpp, y, info.realm_id,
                                         info.period_config);
  // 尚未保存独立配置可以继续，其他读取错误要上报。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 0) << "ERROR: failed to read period config: "
        << cpp_strerror(ret) << dendl;
    return ret;
  }

  return 0;
}

// 核对草稿基线，在拟议主站选择新建周期或追加同周期修订。
int commit_period(const DoutPrefixProvider* dpp, optional_yield y,
                  sal::ConfigStore* cfgstore, sal::Driver* driver,
                  RGWRealm& realm, sal::RealmWriter& realm_writer,
                  const RGWPeriod& current_period,
                  RGWPeriod& info, std::ostream& error_stream,
                  bool force_if_stale, const rgw::SiteConfig& site)
{
  ldpp_dout(dpp, 20) << __func__ << " realm " << realm.id
      << " period " << current_period.id << dendl;

  // gateway must be in the master zone to commit
  // 换主时校验的是新主站，旧主站没有代为提交的权限。
  if (info.master_zone != site.get_zone_params().id) {
    error_stream << "Cannot commit period on zone "
        << site.get_zone_params().id << ", it must be sent to "
        "the period's master zone " << info.master_zone << '.' << std::endl;
    return -EINVAL;
  }
  // period predecessor must match current period
  // 前驱不再是当前周期时，需拉取最新快照后重做修改。
  if (info.predecessor_uuid != current_period.id) {
    error_stream << "Period predecessor " << info.predecessor_uuid
        << " does not match current period " << current_period.id
        << ". Use 'period pull' to get the latest period from the master, "
        "reapply your changes, and try again." << std::endl;
    return -EINVAL;
  }
  // realm epoch must be 1 greater than current period
  // 草稿必须恰好预增一代，即使最终只追加修订也要先过此检查。
  if (info.realm_epoch != current_period.realm_epoch + 1) {
    error_stream << "Period's realm epoch " << info.realm_epoch
        << " does not come directly after current realm epoch "
        << current_period.realm_epoch << ". Use 'realm pull' to get the "
        "latest realm and period from the master zone, reapply your changes, "
        "and try again." << std::endl;
    return -EINVAL;
  }
  // did the master zone change?
  // 主站改变会切断旧日志周期，需要记录回放终点。
  if (info.master_zone != current_period.master_zone) {
    // store the current metadata sync status in the period
    // 采集各分片上界，域代次落后但获准换主时会留空，其他站点据此跳过对应分片。
    int r = info.update_sync_status(dpp, driver, current_period,
                                    error_stream, force_if_stale);
    // 状态读取或落后检查失败时还没有创建新周期。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to update metadata sync status: "
          << cpp_strerror(-r) << dendl;
      return r;
    }
    // create an object with a new period id
    // 换主后为周期和拓扑分配相同的新标识，保留草稿的域代次。
    info.period_map.id = info.id = gen_random_uuid();
    // 新标识下的修订号重新从一开始。
    info.epoch = FIRST_EPOCH;

    constexpr bool exclusive = true;
    // 排他写入包含分片边界的完整新快照。
    r = cfgstore->create_period(dpp, y, exclusive, info);
    // 版本对象创建错误直接上报，尚未发布最新修订号。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to create new period: " << cpp_strerror(-r) << dendl;
      return r;
    }
    // 单独推进最新修订号，RADOS 后端通过对象版本检查重试并发写入。
    r = cfgstore->update_latest_epoch(dpp, y, info.id, info.epoch);
    // 已存在相同或更高修订号时直接返回成功，本次不再切换域指针。
    if (r == -EEXIST) {
      // already have this epoch (or a more recent one)
      ldpp_dout(dpp, 0) << "already have epoch >= " << info.get_epoch()
          << " for period " << info.get_id() << dendl;
      return 0;
    }
    // 其他错误可能留下已创建但尚未成为当前周期的快照。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "Error updating latest epoch for period " << info.get_id() <<
      ": " << cpp_strerror(r) << dendl;
      return r;
    }

    // set as current period
    // 最新修订可查后才切换域指向，随后尽力更新本地配置。
    r = realm_set_current_period(dpp, y, cfgstore, realm_writer, realm, info);
    // 切换失败不删除新周期，重试前需核实域当前指向。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to update realm's current period: "
          << cpp_strerror(-r) << dendl;
      return r;
    }
    ldpp_dout(dpp, 4) << "Promoted to master zone and committed new period "
        << info.id << dendl;
    // 此处完成配置提交，通知其他网关由外层请求路径负责。
    return 0;
  }
  // period must be based on current epoch
  // 原主续任时还必须匹配周期内部版本，防止覆盖并发修订。
  if (info.epoch != current_period.epoch) {
    error_stream << "Period epoch " << info.epoch << " does not match "
        "predecessor epoch " << current_period.epoch << ". Use "
        "'period pull' to get the latest epoch from the master zone, "
        "reapply your changes, and try again." << std::endl;
    return -EINVAL;
  }
  // set period as next epoch
  // 恢复当前周期身份，仅递增内部修订号。
  info.id = current_period.id;
  info.epoch = current_period.epoch + 1;
  // 沿用原来的历史前驱和域代次，避免产生指向自己的历史链。
  info.predecessor_uuid = current_period.predecessor_uuid;
  info.realm_epoch = current_period.realm_epoch;
  // write the period
  constexpr bool exclusive = true;
  // 排他创建下一修订，同版本并发创建可能返回已存在。
  int r = cfgstore->create_period(dpp, y, exclusive, info);
  // 创建冲突直接向上传递，与更新最新记录时的冲突处理不同。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to store period: " << cpp_strerror(r) << dendl;
    return r;
  }
  // 快照写入成功后再推进按周期标识读取时使用的最新修订号。
  r = cfgstore->update_latest_epoch(dpp, y, info.id, info.epoch);
  // 最新记录已经追平或领先时不再重复覆盖本地配置。
  if (r == -EEXIST) {
    // already have this epoch (or a more recent one)
    ldpp_dout(dpp, 0) << "already have epoch >= " << info.get_epoch()
        << " for period " << info.get_id() << dendl;
    return 0;
  }
  // 更新失败时版本对象可能已经存在，两个写入没有共同回滚步骤。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "Error updating latest epoch for period " << info.get_id() <<
    ": " << cpp_strerror(r) << dendl;
    return r;
  }

  // 同周期修订无需改域指针，直接把快照复制到本地配置。
  r = reflect_period(dpp, y, cfgstore, info);
  // 此路径向调用者报告复制失败，但最新修订号已经推进。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to update local objects: " << cpp_strerror(r) << dendl;
    return r;
  }
  ldpp_dout(dpp, 4) << "Committed new epoch " << info.epoch
      << " for period " << info.id << dendl;
  return 0;
}


// 按组标识、组名或默认域选择本地组配置。
int read_zonegroup(const DoutPrefixProvider* dpp, optional_yield y,
                   sal::ConfigStore* cfgstore,
                   std::string_view zonegroup_id,
                   std::string_view zonegroup_name,
                   RGWZoneGroup& info,
                   std::unique_ptr<sal::ZoneGroupWriter>* writer)
{
  // 标识优先，命中与否都不再尝试其他查找方式。
  if (!zonegroup_id.empty()) {
    return cfgstore->read_zonegroup_by_id(dpp, y, zonegroup_id, info, writer);
  }
  // 仅提供名称时通过名称索引读取。
  if (!zonegroup_name.empty()) {
    return cfgstore->read_zonegroup_by_name(dpp, y, zonegroup_name, info, writer);
  }

  std::string realm_id;
  // 未指定组时先确定默认域。
  int r = cfgstore->read_default_realm_id(dpp, y, realm_id);
  // 没有默认域时退回固定组名，不在这里自动建组。
  if (r == -ENOENT) {
    return cfgstore->read_zonegroup_by_name(dpp, y, default_zonegroup_name,
                                            info, writer);
  }
  // 其他错误不能当作无域处理。
  if (r < 0) {
    return r;
  }
  // 域存在时使用该域自己的默认组引用。
  return cfgstore->read_default_zonegroup(dpp, y, realm_id, info, writer);
}

// 补齐站点组身份和默认放置目标后持久化。
int create_zonegroup(const DoutPrefixProvider* dpp, optional_yield y,
                     sal::ConfigStore* cfgstore, bool exclusive,
                     RGWZoneGroup& info)
{
  // 无名称无法建立配置名称索引。
  if (info.name.empty()) {
    ldpp_dout(dpp, -1) << __func__ << " requires a zonegroup name" << dendl;
    return -EINVAL;
  }
  // 仅为尚无身份的组生成标识。
  if (info.id.empty()) {
    info.id = gen_random_uuid();
  }

  // insert the default placement target if it doesn't exist
  constexpr std::string_view default_placement_name = "default-placement";

  // 准备一个以约定名称标识的组级目标。
  RGWZoneGroupPlacementTarget placement_target;
  placement_target.name = default_placement_name;

  // 已有同名目标时保留原标签和存储类。
  info.placement_targets.emplace(default_placement_name, placement_target);
  // 仅在未指定默认目标时选择刚确保存在的目标。
  if (info.default_placement.name.empty()) {
    info.default_placement.name = default_placement_name;
  }

  // 按调用者指定的排他语义写组，不索取写入器。
  int r = cfgstore->create_zonegroup(dpp, y, exclusive, info, nullptr);
  // 建组失败时不能再把它设为默认组。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to create zonegroup with "
        << cpp_strerror(r) << dendl;
    return r;
  }

  // try to set as default. may race with another create, so pass exclusive=true
  // so we don't override an existing default
  // 尝试抢占空缺的默认组位置，避免并发创建互相覆盖。
  r = set_default_zonegroup(dpp, y, cfgstore, info, true);
  // 已有默认组是正常结果，其余错误也只告警，组本身已写入。
  if (r < 0 && r != -EEXIST) {
    ldpp_dout(dpp, 0) << "WARNING: failed to set zonegroup as default: "
        << cpp_strerror(r) << dendl;
  }

  return 0;
}

// 无域启动时组装包含默认站点的初始主组。
static int create_default_zonegroup(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    sal::ConfigStore* cfgstore,
                                    bool exclusive,
                                    const RGWZoneParams& default_zone,
                                    RGWZoneGroup& info)
{
  // 配置名和接口名共用默认名称，并赋予主组角色。
  info.name = default_zonegroup_name;
  info.api_name = default_zonegroup_name;
  info.is_master = true;

  // enable all supported features
  // 实际取默认启用子集，未包含程序支持的压缩加密项。
  info.enabled_features.insert(rgw::zone_features::enabled.begin(),
                               rgw::zone_features::enabled.end());

  // add the zone to the zonegroup
  // 显式将传入的默认站点指定为组内主站。
  bool is_master = true;
  std::list<std::string> empty_list;
  rgw::zone_features::set disable_features; // empty
  // 空列表不改端点和同步来源，成员声明采用组的默认能力。
  int r = add_zone_to_group(dpp, info, default_zone, &is_master, nullptr,
                            empty_list, nullptr, nullptr, empty_list,
                            empty_list, nullptr, std::nullopt,
                            info.enabled_features, disable_features);
  // 内存成员构造失败时不写组。
  if (r < 0) {
    return r;
  }

  // write the zone
  // 将组及成员快照一起持久化，站点参数已由上层准备。
  return create_zonegroup(dpp, y, cfgstore, exclusive, info);
}

// 将组标识写入所属域的默认组引用。
int set_default_zonegroup(const DoutPrefixProvider* dpp, optional_yield y,
                          sal::ConfigStore* cfgstore, const RGWZoneGroup& info,
                          bool exclusive)
{
  return cfgstore->write_default_zonegroup_id(
      dpp, y, exclusive, info.realm_id, info.id);
}

// 从组快照移除成员，重新选择主站并更新余下成员的日志标志。
int remove_zone_from_group(const DoutPrefixProvider* dpp,
                           RGWZoneGroup& zonegroup,
                           const rgw_zone_id& zone_id)
{
  // 按持久标识定位成员，名称变化不影响删除。
  auto z = zonegroup.zones.find(zone_id);
  // 不属于该组时返回未找到，调用方可跳过写回。
  if (z == zonegroup.zones.end()) {
    return -ENOENT;
  }
  // 先擦除目标，避免随后补选时再次选中它。
  zonegroup.zones.erase(z);

  // 只有被移除的成员原本是主站时才需要改选。
  if (zonegroup.master_zone == zone_id) {
    // choose a new master zone
    // 取按标识排序后的首个剩余成员，不比较同步进度。
    auto m = zonegroup.zones.begin();
    // 有其他成员时直接替换组内主站引用。
    if (m != zonegroup.zones.end()) {
      zonegroup.master_zone = m->first;
      ldpp_dout(dpp, 0) << "NOTICE: promoted " << m->second.name
         << " as new master_zone of zonegroup " << zonegroup.name << dendl;
    } else {
      // 最后一个成员被删时这里只记日志，主站标识并未清空。
      ldpp_dout(dpp, 0) << "NOTICE: removed master_zone of zonegroup "
          << zonegroup.name << dendl;
    }
  }

  // 从两个站点减到一个时关闭剩余站点的数据日志标志。
  const bool log_data = zonegroup.zones.size() > 1;
  // 将同一判断应用到所有幸存成员。
  for (auto& [id, zone] : zonegroup.zones) {
    zone.log_data = log_data;
  }

  return 0;
}

// try to remove the given zone id from every zonegroup in the cluster
// 分页清理集群中各组的成员引用，单组失败不阻断其他组。
static int remove_zone_from_groups(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   sal::ConfigStore* cfgstore,
                                   const rgw_zone_id& zone_id)
{
  // 每轮复用可容纳一百二十八个组名的缓冲区。
  std::array<std::string, 128> zonegroup_names;
  sal::ListResult<std::string> listing;
  do {
    // 续查标记属于本次配置枚举，与日志重放游标无关。
    int r = cfgstore->list_zonegroup_names(dpp, y, listing.next,
                                           zonegroup_names, listing);
    // 无法枚举后续组时上报错误，先前写回的组保持不变。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to list zonegroups with "
          << cpp_strerror(r) << dendl;
      return r;
    }

    // 每组单独取得写入器，生命周期限于本轮迭代。
    for (const auto& name : listing.entries) {
      RGWZoneGroup zonegroup;
      std::unique_ptr<sal::ZoneGroupWriter> writer;
      // 按名称读取快照和与之对应的写入器。
      r = cfgstore->read_zonegroup_by_name(dpp, y, name, zonegroup, &writer);
      // 读取单组失败时跳过，可能残留对该站点的引用。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "WARNING: failed to load zonegroup " << name
            << " with " << cpp_strerror(r) << dendl;
        continue;
      }

      // 先对本轮副本执行移除和主站补选。
      r = remove_zone_from_group(dpp, zonegroup, zone_id);
      // 不含该成员的组无需写回。
      if (r < 0) {
        continue;
      }

      // write the updated zonegroup
      // 只有写入成功才完成这个组的持久化更新。
      r = writer->write(dpp, y, zonegroup);
      // 写回失败也继续扫描，最终成功不保证每组都已清理。
      if (r < 0) {
        ldpp_dout(dpp, 0) << "WARNING: failed to write zonegroup " << name
            << " with " << cpp_strerror(r) << dendl;
        continue;
      }
      ldpp_dout(dpp, 0) << "Removed zone from zonegroup " << name << dendl;
    }
  // 处理完本页后按非空续查位置继续。
  } while (!listing.next.empty());

  return 0;
}


// 读取单站点私有参数，未指定身份时使用默认域的选择。
int read_zone(const DoutPrefixProvider* dpp, optional_yield y,
              sal::ConfigStore* cfgstore,
              std::string_view zone_id,
              std::string_view zone_name,
              RGWZoneParams& info,
              std::unique_ptr<sal::ZoneWriter>* writer)
{
  // 给出标识时不依赖可变名称。
  if (!zone_id.empty()) {
    return cfgstore->read_zone_by_id(dpp, y, zone_id, info, writer);
  }
  // 给出名称时直接返回对应记录或查找错误。
  if (!zone_name.empty()) {
    return cfgstore->read_zone_by_name(dpp, y, zone_name, info, writer);
  }

  std::string realm_id;
  // 两者都没给时先取默认域标识。
  int r = cfgstore->read_default_realm_id(dpp, y, realm_id);
  // 无默认域才按固定名称读取站点。
  if (r == -ENOENT) {
    return cfgstore->read_zone_by_name(dpp, y, default_zone_name, info, writer);
  }
  // 不以固定名称掩盖配置存储的其他错误。
  if (r < 0) {
    return r;
  }
  // 按域内默认站点引用读取并按需返回写入器。
  return cfgstore->read_default_zone(dpp, y, realm_id, info, writer);
}

// 创建站点前需要枚举其他站点已使用的位置。
extern int get_zones_pool_set(const DoutPrefixProvider *dpp, optional_yield y,
                              rgw::sal::ConfigStore* cfgstore,
                              std::string_view my_zone_id,
                              std::set<rgw_pool>& pools);

// 创建本地站点配置，补齐存储布局后尝试设为域内默认站点。
int create_zone(const DoutPrefixProvider* dpp, optional_yield y,
                sal::ConfigStore* cfgstore, bool exclusive,
                RGWZoneParams& info, std::unique_ptr<sal::ZoneWriter>* writer)
{
  // 站点名同时参与名称索引和缺省池名生成，不能留空。
  if (info.name.empty()) {
    ldpp_dout(dpp, -1) << __func__ << " requires a zone name" << dendl;
    return -EINVAL;
  }
  // 调用方已有标识时保持原身份。
  if (info.id.empty()) {
    info.id = gen_random_uuid();
  }

  // add default placement with empty pool name
  RGWZonePlacementInfo placement;
  rgw_pool pool;
  // 为标准类显式放入空池值，后续初始化才会为它生成池名。
  placement.storage_classes.set_storage_class(
      RGW_STORAGE_CLASS_STANDARD, &pool, nullptr);
  // don't overwrite if it already exists
  // 已有默认放置配置时不替换调用者提供的布局。
  info.placement_pools.emplace("default-placement", std::move(placement));

  // build a set of all pool names used by other zones
  std::set<rgw_pool> pools;
  // 根据其他站点当时的配置收集池名，此扫描不预留候选池。
  int r = get_zones_pool_set(dpp, y, cfgstore, info.id, pools);
  // 枚举不完整时放弃本次创建。
  if (r < 0) {
    return r;
  }

  // initialize pool names with the zone name prefix
  // 就地填充默认池并避开已收集到的冲突位置。
  r = init_zone_pool_names(dpp, y, pools, info);
  // 初始化失败时尚未向存储写入站点。
  if (r < 0) {
    return r;
  }

  // 这里传入空输出指针，函数形参中的写入器没有被回填。
  r = cfgstore->create_zone(dpp, y, exclusive, info, nullptr);
  // 写站点失败则不尝试更新默认引用。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to create zone with "
        << cpp_strerror(r) << dendl;
    return r;
  }

  // try to set as default. may race with another create, so pass exclusive=true
  // so we don't override an existing default
  // 默认引用始终排他写，不受站点本身的覆盖选项影响。
  r = set_default_zone(dpp, y, cfgstore, info, true);
  // 其他站点已抢先成为默认值时保持原选择，其余失败也仅告警。
  if (r < 0 && r != -EEXIST) {
    ldpp_dout(dpp, 0) << "WARNING: failed to set zone as default: "
        << cpp_strerror(r) << dendl;
  }

  return 0;

}

// 以域标识限定默认站点引用的作用范围。
int set_default_zone(const DoutPrefixProvider* dpp, optional_yield y,
                     sal::ConfigStore* cfgstore, const RGWZoneParams& info,
                     bool exclusive)
{
  return cfgstore->write_default_zone_id(
      dpp, y, exclusive, info.realm_id, info.id);
}

// 先尽力解除组引用，再由原记录的写入器删除站点配置。
int delete_zone(const DoutPrefixProvider* dpp, optional_yield y,
                sal::ConfigStore* cfgstore, const RGWZoneParams& info,
                sal::ZoneWriter& writer)
{
  // remove this zone from any zonegroups that contain it
  // 扫描所有组，单组读写问题已在内部记录并跳过。
  int r = remove_zone_from_groups(dpp, y, cfgstore, info.id);
  // 枚举失败阻止最后的删除，但已更新的组不会复原。
  if (r < 0) {
    return r;
  }

  // 将删除结果直接交给调用者，此处不回收站点数据池。
  return writer.remove(dpp, y);
}

// 按规则借出本站点的放置配置，目标和类必须同时存在。
auto find_zone_placement(const DoutPrefixProvider* dpp,
                         const RGWZoneParams& info,
                         const rgw_placement_rule& rule)
    -> const RGWZonePlacementInfo*
{
  // 先按组公开的目标名称查本站点映射。
  auto i = info.placement_pools.find(rule.name);
  // 缺少目标时没有可用布局。
  if (i == info.placement_pools.end()) {
    ldpp_dout(dpp, 0) << "ERROR: This zone does not contain placement rule "
        << rule.name << dendl;
    return nullptr;
  }

  // 将未指定的存储类规范化后再检查。
  const std::string& storage_class = rule.get_storage_class();
  // 缺少所选类时拒绝该规则，不自动改选其他类。
  if (!i->second.storage_class_exists(storage_class)) {
    ldpp_dout(dpp, 5) << "ERROR: The zone placement for rule " << rule.name
        << " does not contain storage class " << storage_class << dendl;
    return nullptr;
  }

  // 返回值依赖站点参数内的映射元素存活。
  return &i->second;
}

// 判断一项能力能否在当前站点视图覆盖的所有组中使用。
bool all_zonegroups_support(const SiteConfig& site, std::string_view feature)
{
  const auto& period = site.get_period();
  // 没有周期快照时只检查本地组的实际开关。
  if (!period) {
    // if we're not in a realm, just check the local zonegroup
    return site.get_zonegroup().supports(feature);
  }
  // 周期存在时以其中的组集合为准。
  const auto& zgs = period->period_map.zonegroups;
  // 任一组未启用就返回假，空集合按全称判断返回真。
  return std::all_of(zgs.begin(), zgs.end(), [feature] (const auto& pair) {
      return pair.second.supports(feature);
    });
}

// 在没有指定站点的引导路径中读取或排他创建固定名称的站点。
static int read_or_create_default_zone(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       sal::ConfigStore* cfgstore,
                                       RGWZoneParams& info)
{
  // 先使用已有记录，避免重建站点身份和池名。
  int r = cfgstore->read_zone_by_name(dpp, y, default_zone_name, info, nullptr);
  // 只有确实缺失时才创建，其他读取错误原样返回。
  if (r == -ENOENT) {
    info.name = default_zone_name;
    constexpr bool exclusive = true;
    // 排他创建使并发启动的网关不能相互覆盖。
    r = create_zone(dpp, y, cfgstore, exclusive, info, nullptr);
    // 若其他网关抢先创建，重新读回获胜者实际使用的标识和布局。
    if (r == -EEXIST) {
      r = cfgstore->read_zone_by_name(dpp, y, default_zone_name, info, nullptr);
    }
    // 创建或重读失败均不能继续使用本地候选参数。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to create default zone: "
          << cpp_strerror(r) << dendl;
      return r;
    }
  }
  return r;
}

// 为无域站点加载固定名称的组，必要时以本站点为主站建组。
static int read_or_create_default_zonegroup(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            sal::ConfigStore* cfgstore,
                                            const RGWZoneParams& zone_params,
                                            RGWZoneGroup& info)
{
  // 优先读取已有组，成员资格留到加载阶段检查。
  int r = cfgstore->read_zonegroup_by_name(dpp, y, default_zonegroup_name,
                                           info, nullptr);
  // 仅在组不存在时启用引导创建。
  if (r == -ENOENT) {
    constexpr bool exclusive = true;
    // 使用已经确定的站点身份建立首个成员。
    r = create_default_zonegroup(dpp, y, cfgstore, exclusive,
                                 zone_params, info);
    // 并发创建冲突时丢弃本地选择，以存储中的组为准。
    if (r == -EEXIST) {
      r = cfgstore->read_zonegroup_by_name(dpp, y, default_zonegroup_name,
                                           info, nullptr);
    }
    // 重读失败与创建失败一样阻止继续加载。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to create default zonegroup: "
          << cpp_strerror(r) << dendl;
      return r;
    }
  }
  return r;
}

// 在调用方协调的重载窗口内重建本地参数和公开拓扑。
int SiteConfig::load(const DoutPrefixProvider* dpp, optional_yield y,
                     sal::ConfigStore* cfgstore, bool force_local_zonegroup)
{
  // clear existing configuration
  // 先断开指向旧组和成员的借用指针，再释放拥有它们的容器。
  zone = nullptr;
  zonegroup = nullptr;
  // 清除两种可能的组来源及旧站点参数，失败时不恢复原快照。
  local_zonegroup = std::nullopt;
  period = std::nullopt;
  zone_params = RGWZoneParams{};

  int r = 0;

  // try to load a realm
  // 重新构造域记录，避免沿用上次加载的指向。
  realm.emplace();
  std::string realm_name = dpp->get_cct()->_conf->rgw_realm;
  // 显式指定域名时必须读取该域，不能静默回退。
  if (!realm_name.empty()) {
    r = cfgstore->read_realm_by_name(dpp, y, realm_name, *realm, nullptr);
  } else {
    // 未指定时允许使用集群默认域。
    r = cfgstore->read_default_realm(dpp, y, *realm, nullptr);
    // 只有默认域缺失才转为无域运行。
    if (r == -ENOENT) { // no realm
      r = 0;
      realm = std::nullopt;
    }
  }
  // 其余查找失败都会终止本次加载。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to load realm: " << cpp_strerror(r) << dendl;
    return r;
  }

  // try to load the local zone params
  std::string zone_name = dpp->get_cct()->_conf->rgw_zone;
  // 显式站点名优先于域内默认引用。
  if (!zone_name.empty()) {
    r = cfgstore->read_zone_by_name(dpp, y, zone_name, zone_params, nullptr);
  // 已选域时优先解析该域的默认站点。
  } else if (realm) {
    // load the realm's default zone
    r = cfgstore->read_default_zone(dpp, y, realm->id, zone_params, nullptr);
    // 只有默认站点缺失才考虑放弃隐式选中的域。
    if (r == -ENOENT) {
      // 域名未显式配置时允许切回全局默认站点。
      if (realm_name.empty()) {
        // rgw_realm was not specified, and we found a default realm that
        // doesn't have a default zone. ignore the realm and try to load the
        // global default zone
        // 先撤销默认域选择，避免后续误用它的周期。
        realm = std::nullopt;
        // 全局默认站点也不存在时会尝试排他创建。
        r = read_or_create_default_zone(dpp, y, cfgstore, zone_params);
      } else {
        // 显式域缺少默认站点时保留未找到错误交给下方返回。
        ldpp_dout(dpp, 0) << "No rgw_zone configured, and the selected realm \""
            << realm->name << "\" does not have a default zone." << dendl;
      }
    }
  } else {
    // load or create the "default" zone
    // 无域且未指定站点时使用固定名称引导。
    r = read_or_create_default_zone(dpp, y, cfgstore, zone_params);
  }
  // 本地参数未就绪就不能用站点标识查组。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to load zone: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 之前未选中域时，站点自身仍可指明所属域。
  if (!realm && !zone_params.realm_id.empty()) {
    realm.emplace();
    // 按标识反查，避免因域改名而失去关联。
    r = cfgstore->read_realm_by_id(dpp, y, zone_params.realm_id,
                                   *realm, nullptr);
    // 已声明的域无法读取时不再按无域站点启动。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to load realm: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 有域且未强制使用本地组时，优先采用当前周期内的拓扑。
  if (realm && !force_local_zonegroup) {
    // try to load the realm's period
    // 以站点标识查所属组，不要求组名与本地设置相同。
    r = load_period_zonegroup(dpp, y, cfgstore, *realm, zone_params.id);
    // 成功或其他错误都直接返回，只有未找到才进入本地回退。
    if (r != -ENOENT) {
      return r;
    }
    ldpp_dout(dpp, 10) << "cannot find current period zonegroup, "
        "using local zonegroup configuration" << dendl;
  }

  // fall back to a local zonegroup
  // 走本地路径也必须确认组中确实包含本站点。
  return load_local_zonegroup(dpp, y, cfgstore, zone_params.id);
}

std::unique_ptr<SiteConfig> SiteConfig::make_fake() {
  auto fake = std::make_unique<SiteConfig>();
  fake->local_zonegroup.emplace();
  fake->local_zonegroup->zones.emplace(""s, RGWZone{});
  fake->zonegroup = &*fake->local_zonegroup;
  fake->zone = &fake->zonegroup->zones.begin()->second;
  return fake;
}

// 从域的当前周期中借用包含本站点的组和成员。
int SiteConfig::load_period_zonegroup(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      sal::ConfigStore* cfgstore,
                                      const RGWRealm& realm,
                                      const rgw_zone_id& zone_id)
{
  // load the realm's current period
  // 先构造周期容器，供配置存储直接填充。
  period.emplace();
  // 省略版本号，读取当前周期最新修订。
  int r = cfgstore->read_period(dpp, y, realm.current_period,
                                std::nullopt, *period);
  // 读取失败直接返回，此分支未重置刚构造的周期容器。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to load current period: "
        << cpp_strerror(r) << dendl;
    return r;
  }

  // find our zone and zonegroup in the period
  // 逐组按本地标识检索，首个匹配组即成为运行时视图。
  for (const auto& zg : period->period_map.zonegroups) {
    auto z = zg.second.zones.find(zone_id);
    // 找到成员后才同时设置两处借用指针。
    if (z != zg.second.zones.end()) {
      // 两个指针都依赖本对象持有的周期继续存活。
      zone = &z->second;
      zonegroup = &zg.second;
      return 0;
    }
  }

  ldpp_dout(dpp, 0) << "ERROR: current period " << period->id
      << " does not contain zone id " << zone_id << dendl;

  // 已读到周期但不含本站点时释放该快照，让上层改查本地组。
  period = std::nullopt;
  return -ENOENT;
}

// 从独立组记录建立本地视图，校验失败则释放候选组。
int SiteConfig::load_local_zonegroup(const DoutPrefixProvider* dpp,
                                     optional_yield y,
                                     sal::ConfigStore* cfgstore,
                                     const rgw_zone_id& zone_id)
{
  int r = 0;

  // load the zonegroup
  // 由本地可选对象持有组，使成功返回后的成员引用仍有效。
  local_zonegroup.emplace();
  std::string zonegroup_name = dpp->get_cct()->_conf->rgw_zonegroup;
  // 显式组名优先，找不到时不尝试其他组。
  if (!zonegroup_name.empty()) {
    r = cfgstore->read_zonegroup_by_name(dpp, y, zonegroup_name,
                                         *local_zonegroup, nullptr);
  // 未指定组名时按已选域的默认组引用加载。
  } else if (realm) {
    r = cfgstore->read_default_zonegroup(dpp, y, realm->id,
                                         *local_zonegroup, nullptr);
  } else {
    // 未选域时允许按固定名称引导创建组。
    r = read_or_create_default_zonegroup(dpp, y, cfgstore, zone_params,
                                         *local_zonegroup);
  }

  // 加载失败保留后端错误，统一在下方清理候选组。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to load zonegroup: "
        << cpp_strerror(r) << dendl;
  } else {
    // find our zone in the zonegroup
    // 名称或默认引用只定位组，还需核对站点标识。
    auto z = local_zonegroup->zones.find(zone_id);
    // 仅在成员存在时发布组及成员地址。
    if (z != local_zonegroup->zones.end()) {
      zone = &z->second;
      zonegroup = &*local_zonegroup;
      return 0;
    }
    ldpp_dout(dpp, 0) << "ERROR: zonegroup " << local_zonegroup->id
        << " does not contain zone id " << zone_id << dendl;
    // 组存在却缺少成员时也向上层报告未找到。
    r = -ENOENT;
  }

  // 释放未采用的本地组，不能让调用方继续借用它。
  local_zonegroup = std::nullopt;
  return r;
}

} // namespace rgw

// 将可选配置值按十进制读取，键缺失时保持输出不变。
static inline int conf_to_uint64(const JSONFormattable& config, const string& key, uint64_t *pval)
{
  string sval;
  // 找到字符串后才尝试转换。
  if (config.find(key, &sval)) {
    string err;
    // 先按有符号整数解析再转为无符号数，此处未另行排除负值。
    uint64_t val = strict_strtoll(sval.c_str(), 10, &err);
    // 转换失败不写输出，由各参数调用点决定是否采用默认值。
    if (!err.empty()) {
      return -EINVAL;
    }
    // 只有解析未报错才覆盖调用方原值。
    *pval = val;
  }
  return 0;
}

// 原地合并分层参数，先处理头对象保留与版本保留的依赖。
int RGWZoneGroupPlacementTier::update_params(const JSONFormattable& config)
{
  // 若后续没有转换或专用更新覆盖此值，函数会返回初始负值。
  int r = -1;

  // 只修改输入中明确出现的选项。
  if (config.exists("retain_head_object")) {
    string s = config["retain_head_object"];
    // 只有小写真值字符串会启用头对象保留。
    if (s == "true") {
      retain_head_object = true;
    } else {
      // 不保留头对象时一并取消当前版本保留。
      retain_head_object = false;
      retain_current_version = false;
    }
  }
  // 后处理当前版本开关，使它看到本次更新后的头对象设置。
  if (config.exists("retain_current_version")) {
    string s = config["retain_current_version"];
    // 仅请求保留当前版本时需要检查依赖。
    if (s == "true") {
      // 缺少头对象时拒绝保留当前版本，前面已改的字段不回滚。
      if (!retain_head_object) {
        return -EINVAL;
      }
      retain_current_version = true;
    } else {
      // 单独关闭当前版本保留不影响其他版本的头对象。
      retain_current_version = false;
    }
  }
  // 按需读回开关独立于恢复后的保留期限。
  if (config.exists("allow_read_through")) {
    string s = config["allow_read_through"];
    // 其他字符串均按关闭读回处理。
    if (s == "true") {
      allow_read_through = true;
    } else {
      allow_read_through = false;
    }
  }
  // 只有指定天数时才覆盖现有期限。
  if (config.exists("read_through_restore_days")) {
    // 以天为单位解析读回后的恢复期限。
    r = conf_to_uint64(config, "read_through_restore_days", &read_through_restore_days);
    // 失败时改用默认天数，返回码还可能被后续专用更新覆盖。
    if (r < 0) {
      read_through_restore_days = DEFAULT_READ_THROUGH_RESTORE_DAYS;
    }
  }

  // 两种云端类型都需要更新 S3 连接和上传设置。
  if (is_tier_type_s3()) {
    // 这里用专用更新结果覆盖此前的转换结果。
    r = t.s3.update_params(config);
  }

  // 本地恢复使用的存储类可与远端目标类不同。
  if (config.exists("restore_storage_class")) {
    restore_storage_class = config["restore_storage_class"];
  }

  // 归档层在通用配置之后再更新取回参数。
  if (is_tier_type_s3_glacier()) {
    r = s3_glacier.update_params(config);
  }
  // 返回最后一次赋给状态变量的结果，不汇总各项错误。
  return r;
}

// 按输入中出现的键恢复默认设置，不使用这些键的具体值。
int RGWZoneGroupPlacementTier::clear_params(const JSONFormattable& config)
{
  // 清除头对象保留时必须同步清除依赖它的当前版本设置。
  if (config.exists("retain_head_object")) {
    retain_head_object = false;
    retain_current_version = false;
  }
  // 只清除当前版本选项不会取消其他头对象的保留。
  if (config.exists("retain_current_version")) {
    retain_current_version = false;
  }
  // 删除读回开关后恢复为关闭。
  if (config.exists("allow_read_through")) {
    allow_read_through = false;
  }
  // 清除期限时恢复默认天数。
  if (config.exists("read_through_restore_days")) {
    read_through_restore_days = DEFAULT_READ_THROUGH_RESTORE_DAYS;
  }

  // 归档层也要先清理通用远端连接选项。
  if (is_tier_type_s3()) {
    t.s3.clear_params(config);
  }

  // 清除恢复目标后重新选用标准类。
  if (config.exists("restore_storage_class")) {
    restore_storage_class = RGW_STORAGE_CLASS_STANDARD;
  }

  // 归档专用的期限和等级由独立配置重置。
  if (is_tier_type_s3_glacier()) {
    s3_glacier.clear_params(config);
  }

  return 0;
}

// 按键合并远端目标、凭据和传输参数，未给出的选项继续沿用。
int RGWZoneGroupPlacementTierS3::update_params(const JSONFormattable& config)
{
  int r = -1;

  // 连接端点可独立于凭据更新。
  if (config.exists("endpoint")) {
    endpoint = config["endpoint"];
  }
  // 共享目标模板在按桶模式关闭时使用。
  if (config.exists("target_path")) {
    target_path = config["target_path"];
  }
  // 仅明确的真值字符串会开启按源桶分配目标。
  if (config.exists("target_by_bucket")) {
    string s = config["target_by_bucket"];
    target_by_bucket = (s == "true");
  }
  // 单独保存按桶模式的命名模板。
  if (config.exists("target_by_bucket_prefix")) {
    target_by_bucket_prefix = config["target_by_bucket_prefix"];
  }
  // 只在按桶模式生效时检查其前缀。
  if (target_by_bucket) {
    // 前缀含斜杠只会告警，仍保留原输入。
    if (!target_by_bucket_prefix.empty() &&
        target_by_bucket_prefix.find('/') != std::string::npos) {
      ldout(g_ceph_context, 1) << "cloud tier target_by_bucket_prefix contains '/', which may be invalid for bucket names" << dendl;
    }
  }
  // 连接区域与创建目标桶的位置约束分别设置。
  if (config.exists("region")) {
    region = config["region"];
  }
  // 寻址方式未提供时保留旧选择。
  if (config.exists("host_style")) {
    string s;
    s = config["host_style"];
    // 除明确指定虚拟主机外均按路径方式访问。
    if (s != "virtual") {
      host_style = PathStyle;
    } else {
      host_style = VirtualStyle;
    }
  }
  // 建桶位置约束独立于客户端连接区域。
  if (config.exists("location_constraint")) {
    location_constraint = config["location_constraint"];
  }
  // 远端对象写入时采用此类，读回目标另行配置。
  if (config.exists("target_storage_class")) {
    target_storage_class = config["target_storage_class"];
  }
  // 访问标识和密钥允许分别覆盖。
  if (config.exists("access_key")) {
    key.id = config["access_key"];
  }
  // 未提供密钥时保留原值。
  if (config.exists("secret")) {
    key.key = config["secret"];
  }
  // 分段传输阈值以对象字节数衡量。
  if (config.exists("multipart_sync_threshold")) {
    // 读取阈值，传输路径还会按允许的最小分段大小抬高下限。
    r = conf_to_uint64(config, "multipart_sync_threshold", &multipart_sync_threshold);
    // 无效阈值回退到默认分段大小，不中止更新。
    if (r < 0) {
      multipart_sync_threshold = DEFAULT_MULTIPART_SYNC_PART_SIZE;
    }
  }

  // 单段最小字节数与触发分段的对象大小分别配置。
  if (config.exists("multipart_min_part_size")) {
    r = conf_to_uint64(config, "multipart_min_part_size", &multipart_min_part_size);
    // 解析失败同样回退到默认字节数。
    if (r < 0) {
      multipart_min_part_size = DEFAULT_MULTIPART_SYNC_PART_SIZE;
    }
  }

  // 向现有授权映射中合并条目，不清除未提及的主体。
  if (config.exists("acls")) {
    const JSONFormattable& cc = config["acls"];
    // 数组输入按给定顺序处理每个授权主体。
    if (cc.is_array()) {
      for (auto& c : cc.array()) {
        RGWTierACLMapping m;
        // 从单项提取类型以及源、目标标识。
        m.init(c);
        // 跳过缺少源标识的映射，同源重复项以后者为准。
        if (!m.source_id.empty()) {
          acl_mappings[m.source_id] = m;
        }
      }
    } else {
      RGWTierACLMapping m;
      // 单个对象也按同样规则解析，无需外包数组。
      m.init(cc);
      // 只有能按源主体查找的映射才入表。
      if (!m.source_id.empty()) {
        acl_mappings[m.source_id] = m;
      }
    }
  }
  // 分段参数回退或跳过空主体不会作为失败返回。
  return 0;
}

// 按键撤销远端配置，授权映射则只移除指定的源主体。
int RGWZoneGroupPlacementTierS3::clear_params(const JSONFormattable& config)
{
  // 清空连接地址不连带删除凭据。
  if (config.exists("endpoint")) {
    endpoint.clear();
  }
  // 清除共享模板后命名函数可重新使用默认目标。
  if (config.exists("target_path")) {
    target_path.clear();
  }
  // 关闭按桶模式仍可保留专用前缀供以后启用。
  if (config.exists("target_by_bucket")) {
    target_by_bucket = false;
  }
  // 清除前缀后按桶模式会回退到内置模板。
  if (config.exists("target_by_bucket_prefix")) {
    target_by_bucket_prefix.clear();
  }
  // 取消显式的远端连接区域。
  if (config.exists("region")) {
    region.clear();
  }
  // 撤销寻址设置后回到路径方式。
  if (config.exists("host_style")) {
    /* default */
    host_style = PathStyle;
  }
  // 撤销远端写入类，不更改本地恢复类。
  if (config.exists("target_storage_class")) {
    target_storage_class.clear();
  }
  // 单独清除建桶位置约束。
  if (config.exists("location_constraint")) {
    location_constraint.clear();
  }
  // 按指定键分别删除访问标识和密钥。
  if (config.exists("access_key")) {
    key.id.clear();
  }
  // 只清密钥时访问标识仍会保留。
  if (config.exists("secret")) {
    key.key.clear();
  }
  // 分段阈值重置到默认字节数。
  if (config.exists("multipart_sync_threshold")) {
    multipart_sync_threshold = DEFAULT_MULTIPART_SYNC_PART_SIZE;
  }
  // 最小分段大小单独恢复默认值。
  if (config.exists("multipart_min_part_size")) {
    multipart_min_part_size = DEFAULT_MULTIPART_SYNC_PART_SIZE;
  }
  // 清理映射需要从参数取出具体源标识。
  if (config.exists("acls")) {
    const JSONFormattable& cc = config["acls"];
    // 数组形式逐项删除，不影响其他主体。
    if (cc.is_array()) {
      for (auto& c : cc.array()) {
        RGWTierACLMapping m;
        // 按与新增时相同的方式解析源标识。
        m.init(c);
        // 删除不存在的键也可继续处理余下项。
        acl_mappings.erase(m.source_id);
      }
    } else {
      RGWTierACLMapping m;
      // 单项形式只取这一个主体的映射键。
      m.init(cc);
      // 无需目标标识与原记录一致即可删除。
      acl_mappings.erase(m.source_id);
    }
  }
  return 0;
}

// 更新归档对象恢复后的有效天数及远端取回等级。
int RGWZoneGroupTierS3Glacier::update_params(const JSONFormattable& config)
{
  int r = -1;

  // 未提供期限时保持原设置。
  if (config.exists("glacier_restore_days")) {
    // 以天为单位解析归档恢复期限。
    r = conf_to_uint64(config, "glacier_restore_days", &glacier_restore_days);
    // 无效输入回退到默认天数，函数最终仍返回成功。
    if (r < 0) {
      glacier_restore_days = DEFAULT_GLACIER_RESTORE_DAYS;
    }
  }
  // 未提供取回等级时不改变原等级。
  if (config.exists("glacier_restore_tier_type")) {
    string s;
    s = config["glacier_restore_tier_type"];
    // 精确匹配加急取回选项。
    if (s == "Expedited") {
      glacier_restore_tier_type = Expedited;
    // 显式不指定等级与标准等级分开表示。
    } else if (s == "NoTier") {
      glacier_restore_tier_type = NoTier;
    } else {
      // 其他输入统一回退为标准取回。
      glacier_restore_tier_type = Standard;
    }
  }
  return 0;
}

// 撤销指定的归档恢复选项，未提及的参数不受影响。
int RGWZoneGroupTierS3Glacier::clear_params(const JSONFormattable& config)
{
  // 恢复默认有效天数。
  if (config.exists("glacier_restore_days")) {
    glacier_restore_days = DEFAULT_GLACIER_RESTORE_DAYS;
  }
  // 清除等级后使用标准取回。
  if (config.exists("glacier_restore_tier_type")) {
    /* default */
    glacier_restore_tier_type = Standard;
  }
  return 0;
}

std::list<rgw_meta_sync_info> rgw_meta_sync_info::generate_test_instances()
{
  std::list<rgw_meta_sync_info> o;
  rgw_meta_sync_info info;
  info.state = rgw_meta_sync_info::StateBuildingFullSyncMaps;
  info.period = "periodid";
  info.realm_epoch = 5;
  o.push_back(std::move(info));
  o.emplace_back();
  return o;
}

std::list<rgw_meta_sync_marker> rgw_meta_sync_marker::generate_test_instances()
{
  std::list<rgw_meta_sync_marker> o;
  rgw_meta_sync_marker marker;
  marker.state = rgw_meta_sync_marker::IncrementalSync;
  marker.marker = "01234";
  marker.realm_epoch = 5;
  o.push_back(std::move(marker));
  o.emplace_back();
  return o;
}

std::list<rgw_meta_sync_status> rgw_meta_sync_status::generate_test_instances()
{
  std::list<rgw_meta_sync_status> o;
  o.emplace_back();
  return o;
}

std::list<RGWZoneParams> RGWZoneParams::generate_test_instances()
{
  std::list<RGWZoneParams> o;
  o.emplace_back();
  o.emplace_back();
  return o;
}

std::list<RGWPeriodLatestEpochInfo> RGWPeriodLatestEpochInfo::generate_test_instances()
{
  std::list<RGWPeriodLatestEpochInfo> o;
  o.emplace_back();
  o.emplace_back();
  return o;
}

std::list<RGWZoneGroup> RGWZoneGroup::generate_test_instances()
{
  std::list<RGWZoneGroup> o;
  o.emplace_back();
  o.emplace_back();
  return o;
}

// 以约定键名导出周期最新修订号。
void RGWPeriodLatestEpochInfo::dump(Formatter *f) const {
  encode_json("latest_epoch", epoch, f);
}

// 读取最新修订号，仍需结合周期标识定位完整快照。
void RGWPeriodLatestEpochInfo::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("latest_epoch", epoch, obj);
}

// 名称索引只保存目标对象标识。
void RGWNameToId::dump(Formatter *f) const {
  encode_json("obj_id", obj_id, f);
}

// 从索引记录提取标识，供下一次按标识读取配置。
void RGWNameToId::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("obj_id", obj_id, obj);
}

std::list<RGWNameToId> RGWNameToId::generate_test_instances() {
  std::list<RGWNameToId> o;
  RGWNameToId n;
  n.obj_id = "id";
  o.push_back(std::move(n));
  o.emplace_back();
  return o;
}

