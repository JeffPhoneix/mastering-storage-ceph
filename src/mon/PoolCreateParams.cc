// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "mon/PoolCreateParams.h"

#include <limits>
#include <tuple>
#include <vector>
#include <sstream>

#include "common/config.h"
#include "common/config_proxy.h"
#include "common/config_values.h"
#include "common/strtol.h"
#include "crush/CrushWrapper.h"
#include "include/str_map.h"
#include "mon/ConfigMap.h"
#include "osd/osd_types.h"

using std::string;
using ceph::common::cmd_getval;

namespace {

// 规则名或纠删码配置与显式放置条件冲突时，共用这组参数提示。
const char *CRUSH_PARAMS = "crush parameters (crush_root, zone_failure_domain, "
                           "osd_failure_domain, crush_device_class)";

// 从字符串形式的纠删码配置读取整数，将缺失或解析失败统一表示为空值。
std::optional<int64_t> map_value(const std::map<string, string>& profile,
                                 const string& key)
{
  // 只查询已有键，避免为缺少的分片参数填入零。
  auto i = profile.find(key);
  if (i == profile.end()) {
    return std::nullopt;
  }
  string err;
  // 按十进制严格解析，保留负数供调用方区分范围错误。
  const long long value = strict_strtoll(i->second, 10, &err);
  // 转换报错时丢弃数值，避免把失败结果当成有效分片数。
  if (!err.empty()) {
    return std::nullopt;
  }
  return value;
}

} // anonymous namespace

// 判断命令是否直接决定放置条件，继承的默认值不构成冲突。
bool PoolCreateParams::crush_params_given() const
{
  // 取消设备类别也会登记 class，因此同样算显式放置选择。
  return is_given("root") || is_given("zone_failure_domain") ||
         is_given("osd_failure_domain") || is_given("class");
}

// 从当前参数持有的配置中取数据分片数。
std::optional<int64_t> PoolCreateParams::k() const
{
  return map_value(profile, "k");
}

// 从同一份配置中取校验分片数。
std::optional<int64_t> PoolCreateParams::m() const
{
  return map_value(profile, "m");
}

// 为参数错误生成来源后缀，帮助定位需要修改的默认值。
string PoolCreateParams::from_default(const string& param) const
{
  // 显式输入由本次命令决定，无需提示修改配置项。
  if (is_given(param)) {
    return "";
  }
  // 分片数和条带单元保存在纠删码配置里，未命名时标为 default。
  if (param == "k" || param == "m" || param == "stripe_unit") {
    return " (erasure code profile '" +
      (erasure_code_profile.empty() ? string("default") : erasure_code_profile) +
      "')";
  }
  // 其余参数查独立配置项映射，未知参数不附加来源。
  auto i = pool_default_options().find(param);
  return i == pool_default_options().end() ? "" : " (" + i->second + ")";
}

// 读取监视器当前生效的建池默认值，保留空的显式参数集合。
PoolCreateParams load_pool_defaults(const ConfigProxy& conf)
{
  PoolCreateParams p;
  // 只有 erasure 选择纠删码，其他值走复制池分支。
  p.pool_type = conf.get_val<string>("osd_pool_default_type") == "erasure"
    ? pg_pool_t::TYPE_ERASURE : pg_pool_t::TYPE_REPLICATED;
  // 区域数与每区副本数分别读取，配置中的 size 对应新参数 replica。
  p.num_zones = conf.get_val<int64_t>("osd_pool_default_num_zones");
  p.replica = conf.get_val<uint64_t>("osd_pool_default_size");
  // 保留配置的最小可用副本数，零值留给后续按池大小推导。
  p.min_size = conf.get_val<uint64_t>("osd_pool_default_min_size");
  std::ostringstream err;
  // 先解析本地生效的默认模板，此处不转发解析错误，后续还可能整份替换。
  get_json_str_map(conf.get_val<string>("osd_pool_default_erasure_code_profile"),
                   err, &p.profile);
  // 默认规则按编号保存，命令中的规则名另存。
  p.default_rule = conf.get_val<int64_t>("osd_pool_default_crush_rule");
  // 区域间隔离和区域内 OSD 隔离可使用不同的桶类型。
  p.zone_failure_domain =
    conf.get_val<string>("osd_pool_default_zone_failure_domain");
  p.osd_failure_domain =
    conf.get_val<string>("osd_pool_default_osd_failure_domain");
  // 根限定放置范围，设备类别进一步筛选可选设备。
  p.root = conf.get_val<string>("osd_pool_default_root");
  p.device_class = conf.get_val<string>("osd_pool_default_class");
  // 分别保留 PG 数与放置用的 PGP 数，此处不展开零值。
  p.pg_num = conf.get_val<uint64_t>("osd_pool_default_pg_num");
  p.pgp_num = conf.get_val<uint64_t>("osd_pool_default_pgp_num");
  // 先保存默认伸缩策略，后续校验还要考虑是否显式指定。
  p.pg_autoscale_mode =
    conf.get_val<string>("osd_pool_default_pg_autoscale_mode");
  // 读取容量用途标志及 Crimson 默认开关，命令路径再决定如何采用。
  p.bulk = conf.get_val<bool>("osd_pool_default_flag_bulk");
  p.crimson = conf.get_val<bool>("osd_pool_default_crimson");
  return p;
}

// 按调用方在 OSDMap 中的查找结果选择本次使用的纠删码配置。
int use_profile(PoolCreateParams& p, const string& name,
                const std::map<string, string>* profile, std::ostream* ss)
{
  // 非空名称表示指定已有配置，找不到时不能悄悄使用默认模板。
  if (!name.empty()) {
    if (!profile) {
      *ss << "erasure code profile '" << name << "' does not exist";
      return -ENOENT;
    }
    // 找到后同时记录名称与来源，供互斥校验识别。
    p.erasure_code_profile = name;
    p.given.insert("erasure_code_profile");
  }
  // 空名称也可传入 OSDMap 的默认模板，未传内容则保留配置项中的模板。
  if (profile) {
    // 复制整份内容，后续修改分片数不会改动调用方的映射。
    p.profile = *profile;
  }
  return 0;
}

// 在读取命令参数之前把旧名称统一为后续校验使用的键。
int rename_old_pool_params(cmdmap_t& cmdmap, std::ostream* ss)
{
  // 逐组处理规则名与伸缩模式，第二组报错不会撤销第一组的改名。
  for (auto [name, old_name] : {std::pair{"crush_rule", "rule"},
                                std::pair{"pg_autoscale_mode",
                                          "autoscale_mode"}}) {
    auto old = cmdmap.find(old_name);
    // 没有旧键时保留原有的新键或缺省状态。
    if (old == cmdmap.end()) {
      continue;
    }
    // 同组两个名称即使值相同也拒绝，避免隐式决定优先级。
    if (cmdmap.contains(name)) {
      *ss << "cannot specify both --" << name << " and --" << old_name;
      return -EINVAL;
    }
    // 复制原参数值后删除旧键，后续只按新名称登记来源。
    cmdmap[name] = old->second;
    cmdmap.erase(old);
  }
  return 0;
}

// 依次把命令值覆盖到候选参数中，同时保留哪些值由本次命令决定。
void apply_command_line(PoolCreateParams& p, const cmdmap_t& cmdmap)
{
  string str;
  int64_t n = 0;
  bool b = false;
  // 即使值未变也记录命令给出的参数，供互斥检查和默认项写入使用。
  auto give = [&p](const char *param) { p.given.insert(param); };
  // 空类型沿用原值，非空类型按建池使用的枚举保存。
  if (cmd_getval(cmdmap, "pool_type", str) && !str.empty()) {
    p.pool_type = str == "erasure" ? pg_pool_t::TYPE_ERASURE
                                   : pg_pool_t::TYPE_REPLICATED;
    give("pool_type");
  }
  // 区域数即使为零也保留，交给升级限制和范围校验判断。
  if (cmd_getval(cmdmap, "num_zones", n)) {
    p.num_zones = n;
    give("num_zones");
  }
  // 保留特殊规则名 none，后续允许它和生成规则的参数共存。
  if (cmd_getval(cmdmap, "crush_rule", str) && !str.empty()) {
    p.crush_rule = str;
    give("crush_rule");
  }
  // 用同一套非空判断把各放置参数写入对应字段。
  for (auto [param, value] :
         {std::pair{"root", &p.root},
          std::pair{"zone_failure_domain", &p.zone_failure_domain},
          std::pair{"osd_failure_domain", &p.osd_failure_domain},
          std::pair{"class", &p.device_class}}) {
    // 空字符串不覆盖继承值，清空设备类别有单独的开关。
    if (cmd_getval(cmdmap, param, str) && !str.empty()) {
      *value = str;
      give(param);
    }
  }
  // 仅在明确要求取消类别时覆盖先前读到的类别。
  if (bool nc = false; cmd_getval(cmdmap, "no_class", nc) && nc) {
    // --no-class forces no device class, and counts as an explicit class
    // choice, overriding any inherited default or profile class.
    // 先记住是否同时指定了类别，避免清空后丢失冲突证据。
    if (p.is_given("class")) {
      p.no_class_conflict = true;
    }
    // 清空继承值并登记 class，使模板更新也能写入空类别。
    p.no_class = true;
    p.device_class = "";
    give("class");
  }
  // 每区副本数只有正值才覆盖默认值。
  if (cmd_getval(cmdmap, "replica", n) && n > 0) {
    p.replica = n;
    give("replica");
  }
  // 旧式总副本数单独保留，以便识别与 replica 的冲突。
  if (cmd_getval(cmdmap, "size", n) && n > 0) {
    p.size = n;
    give("size");
  }
  // 显式零表示恢复默认门槛，也要登记为本次修改。
  if (cmd_getval(cmdmap, "min_size", n)) {
    p.min_size = n;
    give("min_size");
  }
  // 分别接受正的数据分片数和校验分片数，成对要求由命令类型决定。
  for (const char *key : {"k", "m"}) {
    if (cmd_getval(cmdmap, key, n) && n > 0) {
      // 直接改写候选模板中的字符串值，让插件校验看到覆盖后的配置。
      p.profile[key] = std::to_string(n);
      give(key);
    }
  }
  // 非正 PG 数不替换已经加载的默认数量。
  if (cmd_getval(cmdmap, "pg_num", n) && n > 0) {
    p.pg_num = n;
    give("pg_num");
  }
  // PGP 数允许显式给零，保留该来源以区别于省略参数。
  if (cmd_getval(cmdmap, "pgp_num", n)) {
    p.pgp_num = n;
    give("pgp_num");
  }
  // 非空策略才参与后续显式伸缩模式检查。
  if (cmd_getval(cmdmap, "pg_autoscale_mode", str) && !str.empty()) {
    p.pg_autoscale_mode = str;
    give("pg_autoscale_mode");
  }
  // 布尔参数按是否存在登记，显式 false 也可写回默认项。
  if (cmd_getval(cmdmap, "bulk", b)) {
    p.bulk = b;
    give("bulk");
  }
  // 先保留命令中的布尔值，建池调用方随后还会合并强制启用的默认值。
  if (cmd_getval(cmdmap, "crimson", b)) {
    p.crimson = b;
    give("crimson");
  }
  // 风险确认仅作用于当前操作，不加入要持久化的参数集合。
  cmd_getval(cmdmap, "yes_i_really_mean_it", p.yes_i_really_mean_it);
}

// 无参数迁移时从源池重建候选布局，让目标池复用建池校验。
PoolCreateParams pool_create_params_of(const PoolCreateParams& defaults,
                                       const pg_pool_t& p,
                                       const CrushWrapper& crush,
                                       const std::map<string, string>& profile)
{
  // 从默认值开始，只将要继承的源池属性标成显式输入。
  PoolCreateParams c = defaults;
  c.pool_type = p.get_type();
  c.num_zones = p.get_num_zones();
  // 不将源池的 min_size 列入集合，目标池按自身大小确定门槛。
  c.given = {"pool_type", "num_zones", "pg_num", "pgp_num",
             "pg_autoscale_mode", "bulk", "crimson"};
  // 纠删码池沿用配置内容，以便目标池另建自己的配置。
  if (p.is_erasure()) {
    // the profile's contents, for a profile of the copy's own
    c.profile = profile;
    // 标记分片参数已给出，避免后续把它当作未改动的默认模板。
    c.given.insert({"k", "m"});
  // 多区复制池继承每区副本数，避免再次按区域数拆分。
  } else if (p.get_num_zones() > 1) {
    c.replica = p.get_replica();
    c.given.insert("replica");
  } else {
    // 单区复制池沿用旧式总副本数即可表达原布局。
    c.size = p.get_size();
    c.given.insert("size");
  }
  // not given: the copy of the rule places the pool
  // 多区时从源池的 peering 隔离边界反查区域类型，查不到则保留默认值。
  if (p.get_num_zones() > 1) {
    if (const char *zone = crush.get_type_name(p.peering_crush_bucket_barrier)) {
      // 不标为显式放置参数，迁移路径会另行复制源规则。
      c.zone_failure_domain = zone;
    }
  }
  // 目标池的 PG 和 PGP 数都取源池当前 PG 数，忽略源池单独的 PGP 数。
  c.pg_num = p.get_pg_num();
  c.pgp_num = p.get_pg_num();
  // 把源池的伸缩模式枚举转回命令参数所用的名称。
  c.pg_autoscale_mode =
    pg_pool_t::get_pg_autoscale_mode_name(p.pg_autoscale_mode);
  // 同步继承源池的容量用途和 Crimson 标志。
  c.bulk = p.is_bulk();
  c.crimson = p.is_crimson();
  return c;
}

// 在检查数值范围前，按命令用途拒绝相互矛盾的显式选择。
int check_command_line(const PoolCreateParams& p, PoolCommand command,
                       std::ostream* ss)
{
  // 创建具体池和修改默认模板对成对参数及单区参数的要求不同。
  const bool create = command == PoolCommand::CREATE;
  const bool erasure = p.pool_type == pg_pool_t::TYPE_ERASURE;
  const bool replicated = p.pool_type == pg_pool_t::TYPE_REPLICATED;
  // 按登记来源判断，建池时显式写 default 也可由调用方补记。
  const bool profile_given = p.is_given("erasure_code_profile");

  // 同时指定和清空类别时，不能仅凭最终空串判定命令合法。
  if (p.no_class_conflict) {
    *ss << "cannot specify both --class and --no-class";
    return -EINVAL;
  }

  // a profile defines k, m and the CRUSH parameters
  // 显式选择配置后不能再单独改写其中任一分片数。
  if (profile_given && p.ec_params_given()) {
    *ss << "cannot specify both erasure_code_profile and k/m parameters";
    return -EINVAL;
  }
  // 创建纠删码池时必须同时给出或同时省略两项，修改模板允许只改一项。
  if (create && erasure && p.is_given("k") != p.is_given("m")) {
    *ss << "erasure_code_profile requires both k and m";
    return -EINVAL;
  }
  // 指定实际规则后不能再指定生成条件，none 不指定实际规则。
  if (p.is_given("crush_rule") && p.crush_rule != "none" &&
      p.crush_params_given()) {
    *ss << "cannot specify both crush rule and " << CRUSH_PARAMS;
    return -EINVAL;
  }
  // 显式配置也提供放置条件，不能再从命令混入另一组。
  if (profile_given && p.crush_params_given()) {
    *ss << "cannot specify both erasure_code_profile and " << CRUSH_PARAMS;
    return -EINVAL;
  }
  // 复制池不用纠删码分片数，类型来自默认值时一并提示来源。
  if (replicated && p.ec_params_given()) {
    *ss << "cannot specify k/m parameters for replicated pools"
        << p.from_default("pool_type");
    return -EINVAL;
  }
  // 纠删码池由分片布局决定宽度，不接受每区复制份数。
  if (erasure && p.is_given("replica")) {
    *ss << "replica is only applicable to replicated pools"
        << p.from_default("pool_type");
    return -EINVAL;
  }
  // 单区复制池没有跨区选择步骤，模板仍可预设区域故障域。
  if (create && replicated && p.num_zones == 1 &&
      p.is_given("zone_failure_domain")) {
    *ss << "zone_failure_domain requires num_zones > 1 for a replicated pool"
        << p.from_default("num_zones");
    return -EINVAL;
  }
  // 默认项统一以每区副本数表达，拒绝旧式总数。
  if (!create && p.is_given("size")) {
    *ss << "the pool defaults take 'replica', not 'size'";
    return -EINVAL;
  }
  // 同时给出两种副本数时直接报错，不尝试推算哪一种优先。
  if (p.is_given("size") && p.is_given("replica")) {
    *ss << "cannot specify both 'size' and 'replica' parameters; use 'replica' "
           "and 'num_zones' for new pools";
    return -EINVAL;
  }
  return 0;
}

// 兼容只给旧式总副本数、区域数由集群默认值提供的复制池请求。
void size_over_default_zones_as_replica(PoolCreateParams& p)
{
  // 仅在没有显式区域数和每区副本数、总数合法且能均分时转换。
  if (p.pool_type == pg_pool_t::TYPE_REPLICATED && p.is_given("size") &&
      !p.is_given("num_zones") && !p.is_given("replica") &&
      p.num_zones > 1 && p.size > 0 && p.size <= MAX_POOL_REPLICA_COPIES &&
      p.size % p.num_zones == 0) {
    // 例如默认两区且 size 为六时，每区保留三份。
    p.replica = p.size / p.num_zones;
    // 同步迁移来源标记并清除旧值，后续校验只看到 replica。
    p.given.insert("replica");
    p.given.erase("size");
    p.size = 0;
  }
}

// 求跨区校验和规则构造共同使用的区域故障域。
string effective_zone_failure_domain(const PoolCreateParams& p)
{
  // an erasure coded pool takes it from its profile, named or the default
  // 命令未覆盖时，纠删码池优先查询当前模板的区域类型。
  if (!p.is_given("zone_failure_domain") &&
      p.pool_type == pg_pool_t::TYPE_ERASURE) {
    const auto i = p.profile.find("crush-zone-failure-domain");
    // 只判断键是否存在，存在但为空也直接返回该值。
    if (i != p.profile.end()) {
      return i->second;
    }
  }
  // 复制池、显式指定或模板缺键时使用候选字段。
  return p.zone_failure_domain;
}

// 汇总跨区规则依赖的默认值，作为后续规则错误的来源提示。
string rule_from_defaults(const PoolCreateParams& p)
{
  // a pool of one zone gets the default rule or a rule of earlier releases
  // 单区沿用原有规则选择路径，不附加跨区默认项列表。
  if (p.num_zones < 2) {
    return "";
  }
  const bool erasure = p.pool_type == pg_pool_t::TYPE_ERASURE;
  // 仅纠删码池的非空配置名表示使用命名配置。
  const bool named_profile = erasure && !p.erasure_code_profile.empty();
  // 这里按命令是否指定实际规则筛选提示项，none 也按未指定处理。
  const bool generated = !p.is_given("crush_rule") || p.crush_rule == "none";
  // 跨区布局都依赖区域数，之后再滤掉显式给出的项。
  std::vector<string> params = {"num_zones"};
  // 旧式 size 已决定副本数时无需提示默认 replica。
  if (!erasure && !p.is_given("size")) {
    params.push_back("replica");
  }
  // an erasure coded pool takes the placement its profile has from there
  // 模板已有区域键时不把它归因于独立的区域默认项。
  if (!erasure || !p.profile.contains("crush-zone-failure-domain")) {
    params.push_back("zone_failure_domain");
  }
  // 生成复制池规则还会用到区内故障域与根，非空类别才限制设备。
  if (generated && !erasure) {
    params.insert(params.end(), {"osd_failure_domain", "root"});
    if (!p.device_class.empty()) {
      params.push_back("class");
    }
  }
  std::vector<string> options;
  // 按候选顺序只收集命令未覆盖的配置项名。
  for (const auto& param : params) {
    if (!p.is_given(param)) {
      options.push_back(pool_default_options().at(param));
    }
  }
  // 既未指定配置名也未给出分片数的纠删码自动规则还提示默认模板来源。
  if (erasure && generated && !named_profile && !p.ec_params_given()) {
    options.push_back("erasure code profile 'default'");
  }
  // 没有可追溯的默认项时省略整个括号后缀。
  if (options.empty()) {
    return "";
  }
  string out = " (";
  for (const auto& option : options) {
    out += (out.size() > 2 ? ", " : "") + option;
  }
  return out + ")";
}

// 在多区功能可用前把隐式布局限制为兼容的单区布局。
bool create_in_one_zone(PoolCreateParams& p)
{
  // 显式要求非单区时保留原值返回失败，调用方据此报告升级限制。
  if (p.is_given("num_zones") && p.num_zones != 1) {
    return false;
  }
  // 只改生效区域数，不把兼容选择登记为命令输入。
  p.num_zones = 1;
  return true;
}

// 按合并后的布局和集群约束同步校验，遇到首个错误就停止。
int check_pool_params(const PoolCreateParams& p,
                      const PoolCreateCluster& cluster, std::ostream* ss)
{
  const bool erasure = p.pool_type == pg_pool_t::TYPE_ERASURE;
  // 先确定实际区域类型，后面的 CRUSH 检查和拉伸校验使用同一值。
  const string zone_failure_domain = effective_zone_failure_domain(p);

  // 区域数至少为一且不能超过集群支持上限，继承值越界时提示配置名。
  if (p.num_zones < 1 || p.num_zones > cluster.max_num_zones) {
    *ss << "num_zones must be from 1 to " << cluster.max_num_zones
        << p.from_default("num_zones");
    return -EINVAL;
  }
  // 复制池按副本数检查，纠删码池改用插件和分片参数检查。
  if (!erasure) {
    // 旧式 size 先受副本数上限约束，再判断能否用于当前布局。
    if (p.is_given("size") &&
        check_pool_replica_copies(p.size, "pool size", ss) < 0) {
      return -EINVAL;
    }
    // 兼容转换后仍带 size 的多区请求不能直接创建。
    if (p.is_given("size") && p.num_zones > 1) {
      *ss << "cannot specify 'size' with num_zones > 1";
      // 仅隐式区域数允许按整倍数换算，显式多区必须使用 replica。
      if (!p.is_given("num_zones")) {
        *ss << " unless it is a multiple of num_zones " << p.num_zones
            << " (osd_pool_default_num_zones)";
      }
      *ss << "; use 'replica' parameter instead";
      return -EINVAL;
    }
    // 没有旧式总数时检查每区副本数，包括继承的配置值。
    if (!p.is_given("size") &&
        check_pool_replica_copies(p.replica, "replica", ss) < 0) {
      *ss << p.from_default("replica");
      return -EINVAL;
    }
    // 仅限制显式非零门槛，上界是每区副本数而非跨区总和。
    if (p.is_given("min_size") && p.min_size &&
        (p.min_size < 1 || p.min_size > p.copies_per_zone())) {
      *ss << "pool min_size must be between 1 and replica, which is set to "
          << p.copies_per_zone();
      return -EINVAL;
    }
  } else {
    // 在副本上规范化纠删码配置，避免插件补值改变调用方的候选模板。
    std::map<string, string> profile = p.profile;
    // 有回调时先让插件检查并补齐参数，失败直接保留其错误码。
    if (cluster.normalize_profile) {
      if (int r = cluster.normalize_profile(profile, ss); r < 0) {
        return r;
      }
    }
    // 仅在规范化后的配置带条带单元时检查对齐。
    if (auto i = profile.find("stripe_unit"); i != profile.end()) {
      string err;
      // 允许 IEC 容量后缀，换算为字节后判断是否对齐。
      const int64_t stripe_unit = strict_iecstrtoll(i->second, &err);
      // 只有成功解析的值进入取模判断，此分支不处理解析失败。
      if (err.empty() && stripe_unit % 4096 != 0) {
        // 跨区纠删码使用 FastEC，即使明确确认也不能绕过 4096 字节对齐。
        if (p.num_zones > 1) {
          *ss << "stripe_unit should be a multiple of 4096 bytes, not "
              << i->second << p.from_default("stripe_unit")
              << ": a pool over zones is a FastEC pool, which needs one";
          return -EINVAL;
        }
        // 单区允许确认后使用未对齐值，否则报告性能风险。
        if (!p.yes_i_really_mean_it) {
          *ss << "stripe_unit should be a multiple of 4096 bytes for best "
              << "performance, not " << i->second
              << p.from_default("stripe_unit")
              << "; only ceph osd pool create --yes-i-really-mean-it "
              << "accepts it";
          return -EINVAL;
        }
      }
    }
    // the LRC plugin checks its own k, m and l, and adds local parity chunks
    // LRC 的局部校验分片使通用的 k 加 m 计数不再适用。
    const bool lrc = profile.contains("plugin") && profile.at("plugin") == "lrc";
    // 从插件处理后的副本读取分片数，避免漏掉插件补出的参数。
    const auto k = map_value(profile, "k");
    const auto m = map_value(profile, "m");
    // 非 LRC 配置才进入通用分片数和最小可用分片数检查。
    if (!lrc) {
      // 缺键和无法解析都会得到空值，数值为零则进入下方范围检查。
      if (!k || !m) {
        *ss << "the erasure code profile has no k or m" << p.from_default("k");
        return -EINVAL;
      }
      // 至少需要两个数据分片。
      if (*k < 2) {
        *ss << "k=" << *k << " must be >= 2" << p.from_default("k");
        return -EINVAL;
      }
      // 至少需要一个校验分片。
      if (*m < 1) {
        *ss << "m=" << *m << " must be >= 1" << p.from_default("m");
        return -EINVAL;
      }
      // 单区分片总数还要满足分片编号底层类型的上限。
      const int max_k_plus_m =
        std::numeric_limits<decltype(shard_id_t::id)>::max();
      if (*k + *m > max_k_plus_m) {
        *ss << "(k+m)=" << (*k + *m) << " must be <= " << max_k_plus_m
            << p.from_default("k");
        return -EINVAL;
      }
      // 将每区分片数乘以区域数，检查整个 PG 的 OSD 总数。
      if (p.num_zones * (*k + *m) > MAX_POOL_SIZE) {
        *ss << "a PG can have at most " << MAX_POOL_SIZE << " OSDs, but "
            << p.num_zones << " zones of k+m=" << (*k + *m) << " need "
            << p.num_zones * (*k + *m) << p.from_default("k");
        return -EINVAL;
      }
      // 显式非零门槛不能少于解码所需的数据分片，也不能超过单区分片总数。
      if (p.is_given("min_size") && p.min_size &&
          (p.min_size < *k || p.min_size > *k + *m)) {
        *ss << "pool min_size must be between " << *k << " and " << (*k + *m)
            << " (k + m)";
        return -EINVAL;
      }
    }
  }
  // 所有池都要求 PG 数为正且不超过单池上限，越界返回 -ERANGE。
  if (p.pg_num < 1 || static_cast<uint64_t>(p.pg_num) > cluster.max_pool_pg_num) {
    *ss << "'pg_num' must be greater than 0 and less than or equal to "
        << cluster.max_pool_pg_num
        << " (you may adjust 'mon max pool pg num' for higher values)"
        << p.from_default("pg_num");
    return -ERANGE;
  }
  // 此处只拒绝超过 PG 数的 PGP 数，零保留给创建阶段展开。
  if (p.pgp_num > p.pg_num) {
    *ss << "'pgp_num' must be greater than 0 and lower or equal than 'pg_num'"
        << ", which in this case is " << p.pg_num << p.from_default("pgp_num");
    return -ERANGE;
  }
  // Crimson 池还要满足静态 PG 数量和集群准入条件。
  if (p.crimson) {
    // crimson-osd needs static pg_num and pgp_num
    const char *suffix = " (--crimson specified or osd_pool_default_crimson set)";
    // 未显式指定时按关闭伸缩校验，不直接采用继承的模式。
    const string autoscale_mode =
      p.is_given("pg_autoscale_mode") ? p.pg_autoscale_mode : "off";
    // 显式指定任何非 off 模式都会违反静态 PG 要求。
    if (autoscale_mode != "off") {
      *ss << "crimson-osd does not support changing pg_num or pgp_num, "
          << "pg_autoscale_mode must be set to 'off'" << suffix;
      return -EINVAL;
    }
    // 即使已关闭伸缩，也必须由 OSDMap 允许 Crimson。
    if (!cluster.allow_crimson) {
      *ss << "set-allow-crimson must be set to create a pool with the "
          << "crimson flag" << suffix;
      return -EINVAL;
    }
  }
  // 传入 CRUSH 视图时才核对桶类型、根和设备类别是否存在。
  if (cluster.crush) {
    const CrushWrapper& crush = *cluster.crush;
    // the given CRUSH parameters, and those a generated stretch rule of a
    // replicated pool takes from the defaults
    // 多区复制池未指定实际规则时，默认放置条件也参与检查。
    const bool generated_replicated_rule = !erasure && p.num_zones > 1 &&
      (!p.is_given("crush_rule") || p.crush_rule == "none");
    // 显式条件始终检查，其余条件仅在上述规则生成路径中纳入。
    auto used = [&](const char *param) {
      return p.is_given(param) || generated_replicated_rule;
    };
    // 逐项检查跨区和区内两种故障域，两者可能来自不同来源。
    for (auto [param, type] :
           {std::pair{"zone_failure_domain", zone_failure_domain},
            std::pair{"osd_failure_domain", p.osd_failure_domain}}) {
      // 跨区池即使指定了现成规则也需要有效的区域桶类型。
      const bool zone_of_stretch_pool =
        string(param) == "zone_failure_domain" && p.num_zones > 1;
      // 只查询当前布局用到的类型，无法解析时返回参数错误。
      if ((used(param) || zone_of_stretch_pool) &&
          !crush.get_validated_type_id(type)) {
        *ss << "'" << type << "' is not a CRUSH bucket type"
            << p.from_default(param);
        return -EINVAL;
      }
    }
    // 需要根时检查名称是否存在，找不到返回 -ENOENT。
    if (used("root") && !crush.name_exists(p.root)) {
      *ss << "CRUSH root '" << p.root << "' does not exist"
          << p.from_default("root");
      return -ENOENT;
    }
    // 空类别表示不限制设备，只有非空且用到的类别才需存在。
    if (used("class") && !p.device_class.empty() &&
        !crush.class_exists(p.device_class)) {
      *ss << "device class '" << p.device_class << "' does not exist"
          << p.from_default("class");
      return -ENOENT;
    }
  }
  // 多区且提供了回调时，再检查监视器布局与集群拉伸条件。
  if (p.num_zones > 1 && cluster.validate_stretch) {
    // 将实际区域类型和区域数交给调用方校验，失败时保留原错误码。
    if (int r = cluster.validate_stretch(zone_failure_domain, p.num_zones, ss);
        r < 0) {
      // 优先提示继承的区域数，显式给出区域数时再尝试定位区域类型来源。
      if (!p.is_given("num_zones")) {
        *ss << p.from_default("num_zones");
      // 仅在实际类型与候选字段一致时附加该字段的默认来源。
      } else if (zone_failure_domain == p.zone_failure_domain) {
        *ss << p.from_default("zone_failure_domain");
      }
      return r;
    }
  }
  // 参数通过后，建池调用方还需准备规则和 OSDMap 增量。
  return 0;
}

// 把修改后的默认值当作未来建池输入，逐种检查受影响的池类型。
int check_pool_defaults(const PoolCreateParams& p,
                        const PoolCreateCluster& cluster, std::ostream* ss)
{
  // 从当前默认类型开始，用集合避免重复校验同一种池。
  std::set<int> types = {p.pool_type};
  // 显式分片参数或配置选择要求同时验证纠删码布局。
  if (p.ec_params_given() || p.is_given("erasure_code_profile")) {
    types.insert(pg_pool_t::TYPE_ERASURE);
  }
  // 显式修改每区副本数时也要验证复制池。
  if (p.is_given("replica")) {
    types.insert(pg_pool_t::TYPE_REPLICATED);
  }
  // 每种类型使用独立副本，避免本轮对来源标记的调整影响下一轮。
  for (int type : types) {
    PoolCreateParams pool = p;
    pool.pool_type = type;
    // EC pools do not use osd_pool_default_min_size
    // 纠删码池不继承复制池的最小副本门槛，去掉标记即可跳过显式检查。
    if (type == pg_pool_t::TYPE_ERASURE) {
      pool.given.erase("min_size");
    }
    // 任一类型失败就终止，调用方此时尚未写入待提交的全局选项。
    if (int r = check_pool_params(pool, cluster, ss); r < 0) {
      return r;
    }
  }
  return 0;
}

// 统一默认项写入、覆盖检测和错误提示所用的配置名。
const std::map<string, string>& pool_default_options()
{
  // 映射只收录独立配置项，分片参数由默认纠删码模板保存。
  static const std::map<string, string> options = {
    {"pool_type", "osd_pool_default_type"},
    {"num_zones", "osd_pool_default_num_zones"},
    {"crush_rule", "osd_pool_default_crush_rule"},
    {"zone_failure_domain", "osd_pool_default_zone_failure_domain"},
    {"osd_failure_domain", "osd_pool_default_osd_failure_domain"},
    {"root", "osd_pool_default_root"},
    {"class", "osd_pool_default_class"},
    // 新参数 replica 仍写入历史配置项 osd_pool_default_size。
    {"replica", "osd_pool_default_size"},
    {"min_size", "osd_pool_default_min_size"},
    {"pg_num", "osd_pool_default_pg_num"},
    {"pgp_num", "osd_pool_default_pgp_num"},
    {"pg_autoscale_mode", "osd_pool_default_pg_autoscale_mode"},
    {"bulk", "osd_pool_default_flag_bulk"},
    {"crimson", "osd_pool_default_crimson"},
  };
  return options;
}

// 提取可独立保存的池配置项名称，供两种覆盖检查共用。
std::set<string> pool_default_option_names()
{
  std::set<string> names;
  // 只收集映射的值，配置数据库和本地配置都按完整选项名查询。
  for (const auto& [param, option] : pool_default_options()) {
    names.insert(option);
  }
  return names;
}

// 将纠删码配置按映射键序输出为配置项可用的文本。
string profile_to_string(const std::map<string, string>& profile)
{
  std::ostringstream out;
  // 每项直接写成键值对，仅在后续项前加空格。
  for (const auto& [key, value] : profile) {
    if (out.tellp() > 0)
      out << " ";
    out << key << "=" << value;
  }
  return out.str();
}

// 对调用方已识别的单副本请求执行两道独立的风险检查。
int check_size_one(bool allowed, bool force, std::ostream* ss)
{
  // 集群未开放单副本时直接拒绝，命令确认无法绕过。
  if (!allowed) {
    *ss << "configuring pool size as 1 is disabled by default.";
    return -EPERM;
  }
  // 集群允许后仍要求本次显式确认，否则返回 -EPERM 并提示丢失风险。
  if (!force) {
    *ss << "WARNING: setting pool size 1 could lead to data loss "
           "without recovery. If you are *ABSOLUTELY CERTAIN* that is what "
           "you want, pass the flag --yes-i-really-mean-it.";
    return -EPERM;
  }
  return 0;
}

// 在调整已有池的大小前检查池自身的变更限制。
int check_size_change(const pg_pool_t& p, std::ostream* ss)
{
  // 设置了禁止调整大小的标志时要求先解除，函数本身不会修改标志。
  if (p.has_flag(pg_pool_t::FLAG_NOSIZECHANGE)) {
    *ss << "pool size change is disabled; you must unset nosizechange flag "
           "for the pool first";
    return -EPERM;
  }
  return 0;
}

// 对旧式总副本数和每区副本数使用同一合法区间。
int check_pool_replica_copies(int64_t n, std::string_view what,
                              std::ostream* ss)
{
  // 两端均可取，越界时用调用方传入的名称指出是哪种数量。
  if (n < 1 || n > MAX_POOL_REPLICA_COPIES) {
    *ss << what << " must be between 1 and " << MAX_POOL_REPLICA_COPIES;
    return -EINVAL;
  }
  return 0;
}

namespace {
// ErasureCode::init() prefers the new key if present
// 按纠删码插件的读取优先级选取要补写的区内故障域键。
const char *osd_failure_domain_key(const std::map<string, string>& profile)
{
  // 新键只要存在就优先，即使值为空也不改写旧键。
  return profile.contains("crush-osd-failure-domain")
    ? "crush-osd-failure-domain" : "crush-failure-domain";
}
}

// 为默认纠删码模板补齐缺少的放置条件，保留已有选择。
void fill_default_profile(std::map<string, string>* profile,
                          const PoolCreateParams& d)
{
  // 根和故障域缺键或值为空时才从当前默认参数补入。
  auto fill = [profile](const string& key, const string& value) {
    if (auto i = profile->find(key); i == profile->end() || i->second.empty()) {
      (*profile)[key] = value;
    }
  };
  // 分别补齐放置根和跨区故障域。
  fill("crush-root", d.root);
  fill("crush-zone-failure-domain", d.zone_failure_domain);
  // 区内故障域写到插件实际读取的兼容键上。
  fill(osd_failure_domain_key(*profile), d.osd_failure_domain);
  // an empty class is no class
  // 设备类别仅在缺键时补入，已有空串表示明确取消限制。
  profile->try_emplace("crush-device-class", d.device_class);
}

// 构造本次默认值修改需要提交到 OSDMap 的模板副本。
std::optional<std::map<string, string>> default_profile_after_set(
    const PoolCreateParams& p)
{
  // 命令行已把分片数写入候选配置，此处按是否指定判断是否需要提交。
  std::map<string, string> profile = p.profile;
  bool changed = p.ec_params_given();
  // the default profile is the template of erasure coded pools, so it
  // follows the placement defaults while the default type is erasure
  // 仅在默认类型为纠删码时，把放置参数也写入模板。
  if (p.pool_type == pg_pool_t::TYPE_ERASURE) {
    // 逐项关联命令名、插件键和候选值，区内故障域沿用已有键格式。
    for (auto [param, key, value] :
           {std::tuple{"root", "crush-root", &p.root},
            std::tuple{"zone_failure_domain", "crush-zone-failure-domain",
                       &p.zone_failure_domain},
            std::tuple{"osd_failure_domain", osd_failure_domain_key(profile),
                       &p.osd_failure_domain},
            std::tuple{"class", "crush-device-class", &p.device_class}}) {
      // 只覆盖显式选择，取消类别也算一次写入。
      if (p.is_given(param)) {
        profile[key] = *value;  // --no-class gives an empty class
        changed = true;
      }
    }
  }
  // 没有涉及模板的输入就返回空值，调用方无需发起模板提案。
  if (!changed) {
    return std::nullopt;
  }
  // 提交前补齐其余放置条件，避免模板缺少默认布局信息。
  fill_default_profile(&profile, p);
  return profile;
}

// 从显式参数中分离出 ConfigMonitor 要写入全局配置的部分。
std::map<string, string> pool_default_values(const PoolCreateParams& p)
{
  // 这四个放置条件的保存位置由修改后的默认池类型决定。
  static const std::set<string> placement = {
    "root", "zone_failure_domain", "osd_failure_domain", "class"};
  const bool erasure = p.pool_type == pg_pool_t::TYPE_ERASURE;
  std::map<string, string> values;
  // 只遍历本次登记的参数，避免把继承值一并固化。
  for (const auto& param : p.given) {
    // 分片数以及纠删码默认类型的放置条件由模板更新路径保存。
    if (param != "k" && param != "m" &&
        !(erasure && placement.contains(param))) {
      // 其余参数须有独立配置项，按配置接受的文本格式生成候选值。
      values[pool_default_options().at(param)] = pool_default_value(p, param);
    }
  }
  return values;
}

// 将候选字段转换成配置文本，供默认值读写路径共用。
string pool_default_value(const PoolCreateParams& p, const string& param)
{
  // 池类型用配置可识别的名称表示。
  if (param == "pool_type") {
    return string(pg_pool_t::get_type_name(p.pool_type));
  // 区域数按十进制保存。
  } else if (param == "num_zones") {
    return std::to_string(p.num_zones);
  // 调用方已经解析规则名，清除默认规则时保存编号 -1。
  } else if (param == "crush_rule") {
    return std::to_string(p.default_rule);
  // 区域和区内故障域均保留桶类型名。
  } else if (param == "zone_failure_domain") {
    return p.zone_failure_domain;
  } else if (param == "osd_failure_domain") {
    return p.osd_failure_domain;
  // 根和类别保留名称，空类别也必须原样传递。
  } else if (param == "root") {
    return p.root;
  } else if (param == "class") {
    return p.device_class;
  // 历史 size 配置保存每区副本数，不能乘以区域数。
  } else if (param == "replica") {
    return std::to_string(p.copies_per_zone());
  // 保留零值以表达使用默认门槛。
  } else if (param == "min_size") {
    return std::to_string(p.min_size);
  // 分片数从模板解析，缺失或格式错误时返回空串。
  } else if (param == "k" || param == "m") {
    const auto v = param == "k" ? p.k() : p.m();
    return v ? std::to_string(*v) : string();
  // 分别输出 PG 与 PGP 数，保留 PGP 的零值约定。
  } else if (param == "pg_num") {
    return std::to_string(p.pg_num);
  } else if (param == "pgp_num") {
    return std::to_string(p.pgp_num);
  // 伸缩策略直接使用名称，两个开关则转为布尔文本。
  } else if (param == "pg_autoscale_mode") {
    return p.pg_autoscale_mode;
  } else if (param == "bulk") {
    return p.bulk ? "true" : "false";
  } else if (param == "crimson") {
    return p.crimson ? "true" : "false";
  }
  // 未识别的参数没有可返回的配置文本。
  return "";
}

// 找出可能覆盖监视器全局建池默认值的数据库设置。
std::map<string, string> db_pool_default_overrides(const ConfigMap& config_map)
{
  // 只关心可写入全局配置的独立池选项。
  const auto names = pool_default_option_names();
  std::map<string, string> overrides;
  // 扫描一个配置段，按调用方要求决定是否仅记录带掩码的条目。
  auto scan = [&](const string& section, const Section& s, bool masked_only) {
    // 同名选项可能有多个掩码，逐条查看其适用范围。
    for (const auto& [name, option] : s.options) {
      // 跳过无关项和已经找到来源的选项，每个名称只报一处。
      if (!names.contains(name) || overrides.contains(name))
        continue;
      // 有掩码时保留完整限定范围，便于定位覆盖来源。
      if (!option.mask.empty()) {
        overrides[name] = section + "/" + option.mask.to_str();
      // 监视器类型段和实例段即使没有掩码，也会覆盖全局设置。
      } else if (!masked_only) {
        overrides[name] = section;
      }
    }
  };
  // 先检查所有监视器共用的配置段。
  if (auto i = config_map.by_type.find("mon"); i != config_map.by_type.end()) {
    scan("mon", i->second, false);
  }
  // 再查各监视器实例，忽略其他守护进程的专属配置。
  for (const auto& [id, section] : config_map.by_id) {
    if (id.rfind("mon.", 0) == 0)
      scan(id, section, false);
  }
  // 全局无掩码值正是本次写入目标，只将带掩码的全局项视为覆盖。
  scan("global", config_map.global, true);
  return overrides;
}

// 检查当前监视器是否有优先于配置数据库的本地池选项。
std::set<string> local_pool_default_overrides(const ConfigValues& values)
{
  std::set<string> overrides;
  // 逐个独立配置项查找更高优先级的设置。
  for (const auto& name : pool_default_option_names()) {
    // 从配置文件层向上扫描，排除默认层和监视器配置数据库层。
    for (int level = CONF_FILE; level <= CONF_FINAL; ++level) {
      // 只要该层有值就算覆盖，无需比较它是否等于拟写入的值。
      if (values.get_value(name, level).second) {
        overrides.insert(name);
        // 只需返回名称，命中后停止检查该选项的其余层级。
        break;
      }
    }
  }
  return overrides;
}
