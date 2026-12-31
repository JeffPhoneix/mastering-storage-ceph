// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <ostream>
#include <set>
#include <string>
#include <string_view>

#include "common/cmdparse.h"
#include "common/config_fwd.h"

class ConfigValues;
class CrushWrapper;
struct ConfigMap;
struct pg_pool_t;

// The parameters of a new pool, as ceph osd pool create and ceph osd pool
// default set build them:
//  1. load_pool_defaults(): the osd_pool_default_* options;
//  2. use_profile(): the erasure code profile, a named one or the default;
//  3. apply_command_line(): the parameters given on the command line;
//  4. check_pool_params(): the checks of the values that result.
// 保存一次建池或修改默认值时合并出的候选参数，校验通过后由监视器准备变更。
struct PoolCreateParams {
  // 加载默认值后按复制池或纠删码池解释后续字段。
  int pool_type = 0;  // pg_pool_t::TYPE_*
  // 一个 PG 跨越的区域数，单区时无需跨区放置。
  int64_t num_zones = 1;
  // 复制池每区的副本数，读取配置时对应 osd_pool_default_size。
  int64_t replica = 3;  // copies in each zone of a replicated pool
  // 旧命令传入的副本总数，能否均分到默认区域由兼容逻辑判断。
  int64_t size = 0;     // the legacy --size: the copies of a single-zone pool
  // 显式非零值按单区副本数或分片数校验，零表示采用默认门槛。
  int64_t min_size = 0; // 0: the default for the size
  // 保存指定的纠删码配置名，使用默认模板时可为空。
  std::string erasure_code_profile;           // a named profile, else empty
  // 持有配置内容的副本，命令行可在其上改写数据和校验分片数。
  std::map<std::string, std::string> profile; // the erasure code profile
  // 命令中的规则名，特殊值 none 允许另给放置参数。
  std::string crush_rule;    // a named rule, else empty for a generated one
  // 配置中的规则编号，负值表示没有指定可优先采用的规则。
  int64_t default_rule = -1; // osd_pool_default_crush_rule
  // 生成规则时从这个 CRUSH 根开始选择设备。
  std::string root;
  // 跨区放置使用的桶类型，纠删码模板还可提供自己的值。
  std::string zone_failure_domain;
  // 每区内隔离副本或分片所用的 CRUSH 故障域类型。
  std::string osd_failure_domain;
  // 限定候选设备类别，空串解除类别限制。
  std::string device_class;
  // --no-class: the pool takes no device class, overriding any inherited
  // default or profile class. Forces device_class empty and marks "class"
  // given so it counts as an explicit placement choice.
  // 区分主动取消设备类别和未提供类别，避免再次继承模板。
  bool no_class = false;
  // both --class and --no-class were given, which is contradictory
  // 清空类别后仍保留互斥信息，供命令校验报告冲突。
  bool no_class_conflict = false;
  // 候选池的 PG 数量，合并后须在监视器允许的范围内。
  int64_t pg_num = 0;
  // 用于放置的 PG 数，建池时零会先查默认 pgp_num，仍为零才沿用 pg_num。
  int64_t pgp_num = 0;  // 0: pg_num
  // PG 自动伸缩策略，Crimson 校验会区分显式值与继承值。
  std::string pg_autoscale_mode;
  // 标记面向大容量数据的池，迁移复制布局时沿用源池标志。
  bool bulk = false;
  // 请求 Crimson 池，建池路径还会合并集群默认开关。
  bool crimson = false;
  // allows a single-zone pool a stripe_unit that is not a multiple of 4096
  // 本次操作的风险确认，不作为可持久化的池默认项。
  bool yes_i_really_mean_it = false;
  // 记录按显式输入处理的参数名，兼容转换和迁移也会改写此集合。
  std::set<std::string> given;  // the parameters given on the command line

  // 按来源判断是否指定，即使值等于默认值也算显式输入。
  bool is_given(const std::string& param) const {
    return given.contains(param);
  }
  // 判断是否指定了规则的放置条件，包含主动清空设备类别。
  bool crush_params_given() const;
  // 任一分片数被显式指定就算改动了纠删码参数。
  bool ec_params_given() const {
    return is_given("k") || is_given("m");
  }
  // 读取数据分片数，缺键或无法按十进制解析时返回空值。
  std::optional<int64_t> k() const;
  // 读取校验分片数，解析得到的零值留给后续范围检查。
  std::optional<int64_t> m() const;
  // The copies that a replicated pool keeps in each zone.
  // 旧式 size 仍在显式参数中时优先使用它。
  int64_t copies_per_zone() const {
    return is_given("size") ? size : replica;
  }
  // For an error about param: the option that gave its value, unless the
  // command line did.
  // 为继承值的错误说明附上配置项或纠删码配置名。
  std::string from_default(const std::string& param) const;
};

// 1. The defaults, as the osd_pool_default_* options hold them.
// 从当前生效的配置构造候选值，尚未叠加 OSDMap 中的模板。
PoolCreateParams load_pool_defaults(const ConfigProxy& conf);

// 2. Use the erasure code profile name, or the default profile when name is
// empty. profile is the named profile, or the default profile to use instead
// of osd_pool_default_erasure_code_profile; nullptr if there is none. Fails
// if a named profile does not exist.
// 传入配置内容时整份复制，指定名称却缺少内容时返回 -ENOENT。
int use_profile(PoolCreateParams& p, const std::string& name,
                const std::map<std::string, std::string>* profile,
                std::ostream* ss);

// crush_rule and pg_autoscale_mode may also be given as rule and
// autoscale_mode, the names that ceph osd pool create has always taken: give
// them their new names in cmdmap. Fails if both names of one are given.
// 原地统一两组旧参数名，同组新旧名并存时返回 -EINVAL。
int rename_old_pool_params(cmdmap_t& cmdmap, std::ostream* ss);

// 3. The parameters given on the command line, over the defaults and the
// profile. --k and --m change the profile.
// 将命令中有效的覆盖值和对应来源一起记录，组合合法性另行检查。
void apply_command_line(PoolCreateParams& p, const cmdmap_t& cmdmap);

// The parameters of a copy of pool p, as ceph osd pool migrate with no
// parameters makes it, given as if on the command line over defaults: p's
// type, zones, copies and PG settings, and for its own erasure code profile
// the contents of p's, profile. The copy's min_size is the default for its
// size, and it gets its own copy of p's rule.
// 无参数迁移时重建源池布局，规则复制由迁移调用方负责。
PoolCreateParams pool_create_params_of(
  const PoolCreateParams& defaults, const pg_pool_t& p,
  const CrushWrapper& crush,
  const std::map<std::string, std::string>& profile);

// Which parameters a command line may give together. ceph osd pool create
// describes one pool; ceph osd pool default set describes the one template
// every later pool is created from.
// 区分创建具体池与修改后续建池模板，两者允许的参数组合不同。
enum class PoolCommand { CREATE, DEFAULT_SET };
// 检查显式参数是否互斥，遇到首个冲突向输出流写明原因。
int check_command_line(const PoolCreateParams& p, PoolCommand command,
                       std::ostream* ss);

// A legacy size of a replicated pool over the default zones, as Rook passes
// in stretch mode, gives the pool size / num_zones replicas when it is a
// multiple of num_zones.
// 仅把能均分到隐式多区布局的旧式副本总数换算为每区副本数。
void size_over_default_zones_as_replica(PoolCreateParams& p);

// The most OSDs a PG can have: each shard id must fit in a shard_id_t.
// 按零起始的分片编号限制整个 PG 最多占用的 OSD 数。
constexpr int64_t MAX_POOL_SIZE = 128;

// The most copies of a replicated pool: its size, or its replica in each
// zone of a pool over zones.
// 旧式总副本数和新式每区副本数分别受此上限约束。
constexpr int64_t MAX_POOL_REPLICA_COPIES = 10;

// Before the upgrade is committed a pool is created in one zone, as earlier
// releases create it, whatever osd_pool_default_num_zones says. Fails, and
// changes nothing, if the command line gives another num_zones.
// 升级完成前将继承的区域数收为一，拒绝显式指定的非单区布局。
bool create_in_one_zone(PoolCreateParams& p);

// What check_pool_params() needs from the cluster.
// 调用方提供本次同步校验所需的集群约束和可选回调。
struct PoolCreateCluster {
  // 借用调用方的 CRUSH 视图，校验结束前须保持有效，空指针跳过名称检查。
  const CrushWrapper *crush = nullptr;
  // 单个池可配置的 PG 数上限，生产路径从 mon_max_pool_pg_num 读取。
  uint64_t max_pool_pg_num = 65536;
  // More than two zones are not supported; unit tests may raise this.
  // 限制区域数量，当前生产校验最多允许两区。
  int64_t max_num_zones = 2;
  // 由 OSDMap 的集群开关决定能否创建 Crimson 池。
  bool allow_crimson = false;
  // Normalize an erasure code profile with its plugin, or fail with the
  // reason. Not set: the profile is used as it is.
  // 在临时副本上调用插件规范化配置，负返回值直接交还调用方。
  std::function<int(std::map<std::string, std::string>&, std::ostream*)>
    normalize_profile;
  // Whether pools can be stretched across num_zones buckets of the zone
  // failure domain, or the reason why not. Not set: they can.
  // 以生效的区域桶类型和区域数检查拉伸布局，回调可借用同一 CRUSH 视图。
  std::function<int(const std::string&, int64_t, std::ostream*)>
    validate_stretch;
};

// 4. The checks of the parameters that result, as a pool of p.pool_type
// would be created with them. Returns 0, or a negative errno with the reason
// in *ss.
// 检查合并结果能否用于该池类型，成功仅表示通过本阶段校验。
int check_pool_params(const PoolCreateParams& p,
                      const PoolCreateCluster& cluster, std::ostream* ss);

// The checks of pool creation defaults p, as ceph osd pool default set makes
// them: those of a pool of the default type, and of each pool type whose own
// parameters p gives.
// 对默认类型及显式参数涉及的池类型分别校验候选模板。
int check_pool_defaults(const PoolCreateParams& p,
                        const PoolCreateCluster& cluster, std::ostream* ss);

// The zone failure domain that a pool uses: the given one, a named erasure
// code profile's, else the default.
// 显式区域故障域优先，其次查纠删码配置，最后取参数中的默认值。
std::string effective_zone_failure_domain(const PoolCreateParams& p);

// For an error of building or checking the CRUSH rule of a pool over zones:
// the options that gave the values it was built or checked with, as
// " (<option>, ...)", or "" when the command line gave them all.
// 汇总跨区规则依赖的默认项，供规则创建或匹配失败时定位来源。
std::string rule_from_defaults(const PoolCreateParams& p);

// The option that ceph osd pool default set writes for each parameter. k and
// m are not options: they are kept in the default erasure code profile.
// 返回命令参数名到独立配置项名的只读映射。
const std::map<std::string, std::string>& pool_default_options();

// The options that ceph osd pool default set writes.
// 提取独立配置项名，用于筛查覆盖全局默认值的设置。
std::set<std::string> pool_default_option_names();

// An erasure code profile in the form osd_pool_default_erasure_code_profile
// holds it.
// 将配置按键顺序拼成以空格分隔的键值对。
std::string profile_to_string(const std::map<std::string, std::string>& profile);

// Whether a pool size of one may be configured: mon_allow_pool_size_one
// (allowed) must be set and the command must pass --yes-i-really-mean-it
// (force).
// 单副本风险检查要求集群允许且本次调用明确确认。
int check_size_one(bool allowed, bool force, std::ostream* ss);

// Whether the size of pool p may change: not with its nosizechange flag set.
// 修改已有池的副本数前检查禁止变更大小的标志。
int check_size_change(const pg_pool_t& p, std::ostream* ss);

// Whether n copies (the size or the replica named by what) are from 1 to
// MAX_POOL_REPLICA_COPIES.
// 检查副本数量范围，错误中沿用调用方指定的参数称谓。
int check_pool_replica_copies(int64_t n, std::string_view what,
                              std::ostream* ss);

// The value of param in p, in the form its option (pool_default_options())
// holds it, the rule as its id. k and m are values of the default profile,
// not options.
// 将单个候选值转为配置文本，规则使用已解析的编号。
std::string pool_default_value(const PoolCreateParams& p,
                               const std::string& param);

// The options that ceph osd pool default set writes, with their values: the
// given parameters except k and m, and except the placement for an erasure
// default type, which go to the default profile.
// 只生成本次显式修改且由配置数据库保存的选项。
std::map<std::string, std::string> pool_default_values(
    const PoolCreateParams& p);

// The default profile is the template of erasure coded pools, so it always
// has their placement: add the CRUSH keys it lacks from the defaults d.
// 补齐默认纠删码模板的放置键，保留显式为空的设备类别。
void fill_default_profile(std::map<std::string, std::string>* profile,
                          const PoolCreateParams& d);

// The default profile that ceph osd pool default set leaves, or std::nullopt
// if it leaves it unchanged: --k and --m, and for an erasure default type
// --root, --zone_failure_domain, --osd_failure_domain, --class and
// --no-class.
// 生成待交给 OSDMonitor 的默认模板，无需写模板时返回空值。
std::optional<std::map<std::string, std::string>> default_profile_after_set(
    const PoolCreateParams& p);

// The pool default options that the configuration database sets for
// monitors other than by an unmasked global value, with the section that
// sets them ("mon", "mon.a", or a masked "global/host:x").
// 每个受覆盖的配置项只返回扫描时最先遇到的配置段。
std::map<std::string, std::string> db_pool_default_overrides(
  const ConfigMap& config_map);

// The pool default options that this daemon's configuration file, environment
// or command line sets, which the configuration database cannot override.
// 找出本守护进程中优先级高于配置数据库的池默认项。
std::set<std::string> local_pool_default_overrides(const ConfigValues& values);
