// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <cstdint>
#include <map>
#include <array>
#include <string>
#include <iostream>

#include "common/debug.h"

#include "include/types.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "common/Cond.h"
#include "common/iso_8601.h"
#include "common/Thread.h"
#include "rgw_common.h"
#include "cls/rgw/cls_rgw_types.h"
#include "rgw_tag.h"
#include "rgw_sal.h"

#include <atomic>
#include <tuple>

// 分片哈希先对该素数取模，实际分片数也受它限制。
#define HASH_PRIME 7877
// 规则标识按字符串字节数限制长度。
#define MAX_ID_LEN 255
// 各调度对象以此前缀和十进制分片号命名。
static std::string lc_oid_prefix = "lc";
// 配置变更和后台领桶共用锁名，是否互斥取决于驱动的序列化器。
static std::string lc_index_lock_name = "lc_process";

// 桶任务状态值可直接作为名称表下标。
extern const char* LC_STATUS[];

// Forward declaration
// 每次桶扫描共享一份批量计数，由外层等待协程后结算。
struct LCBatchCounters;

// 这些状态随桶键写入生命周期分片，供后续扫描决定能否领取。
typedef enum {
  // 新登记的桶尚未被领取。
  lc_uninitial = 0,
  // 领取后释放分片锁，其他处理器据此识别在途任务。
  lc_processing,
  // 桶级错误允许后续遍历重新尝试。
  lc_failed,
  // 桶处理返回非负值即可记为完成，预算耗尽时可能还有未扫描的对象。
  lc_complete,
} LC_BUCKET_STATUS;

// 同一格式承载当前版本、历史版本和未完成上传的过期条件。
class LCExpiration
{
protected:
  // 空串表示未指定相对天数。
  std::string days;
  //At present only current object has expiration date
  // 固定截止日期保留原始文本，展开规则时再解析。
  std::string date;
  // 历史版本过期时应保留的较新历史版本数。
  std::string newer_noncurrent;
public:
  // 缺省构造保留未设置任何期限的状态。
  LCExpiration() {}
  // 接收原始期限，互斥性留到规则校验时检查。
  LCExpiration(const std::string& _days, const std::string& _date) : days(_days), date(_date) {}

  // 按版本四的字段顺序保存相对期限、绝对期限和保留数。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 2, bl);
    encode(days, bl);
    encode(date, bl);
    encode(newer_noncurrent, bl);
    ENCODE_FINISH(bl);
  }
  // 兼容只有天数的旧过期配置。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(4, 2, 2, bl);
    decode(days, bl);
    // 版本三才开始存储固定日期。
    if (struct_v >= 3) {
      decode(date, bl);
      // 版本四新增历史版本保留数。
      if (struct_v >= 4) {
	decode(newer_noncurrent, bl);
      }
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  //  static list<ACLOwner> generate_test_instances();
  // 保留天数字符串以区分未填写和显式给零。
  void set_days(const std::string& _days) { days = _days; }
  // 序列化到外部格式时可取回未经转换的天数。
  std::string get_days_str() const {
    return days;
  }
  // 数值转换不校验整串，空串也会得到零。
  int get_days() const {return atoi(days.c_str()); }
  // 用字段存在性决定是否采用相对期限。
  bool has_days() const {
    return !days.empty();
  }
  // 记录历史版本保留数的原始输入。
  void set_newer(const std::string& _newer) { newer_noncurrent = _newer; }
  // 缺省保留数转换为零，首个历史版本即可参与过期判断。
  int get_newer() const {return atoi(newer_noncurrent.c_str()); }
  // 区分缺省保留数和显式设置的值。
  bool has_newer() const {
    return !newer_noncurrent.empty();
  }
  // 保存固定截止日期供后续解析。
  void set_date(const std::string& _date) { date = _date; }
  // 返回日期文本供计算过期时间。
  std::string get_date() const {
    return date;
  }
  // 这里只判断是否填写，不验证日期格式。
  bool has_date() const {
    return !date.empty();
  }
  // 单独指定保留数不能构成过期动作。
  bool empty() const {
    return days.empty() && date.empty();
  }
  // 校验过期时间的表达方式，允许未配置此动作。
  bool valid() const {
    // 同一动作不能既按天数又按固定日期过期。
    if (!days.empty() && !date.empty()) {
      return false;
    // 指定过期天数时必须严格大于零。
    } else if (!days.empty() && get_days() <= 0) {
      return false;
    }
    //We've checked date in xml parsing
    return true;
  }
};
WRITE_CLASS_ENCODER(LCExpiration)

// 一条迁移条件把生效时间与目标存储类绑定。
class LCTransition
{
protected:
  // 迁移允许零天，空串另表示未提供。
  std::string days;
  // 当前版本可按固定日期触发迁移。
  std::string date;
  // 原始类名也用作规则内迁移表的键。
  std::string storage_class;

public:
  // 取相对天数时空串与零都会转换成零。
  int get_days() const {
    return atoi(days.c_str());
  }

  // 返回尚未解析的迁移日期。
  std::string get_date() const {
    return date;
  }

  // 以原始目标名检查同一版本类别内的重复迁移。
  std::string get_storage_class() const {
    return storage_class;
  }

  // 判断有无相对期限时保留零天这一合法值。
  bool has_days() const {
    return !days.empty();
  }

  // 固定日期是否存在取决于文本是否非空。
  bool has_date() const {
    return !date.empty();
  }

  // 只有目标类而没有期限时视为时间条件为空。
  bool empty() const {
    return days.empty() && date.empty();
  }

  // 这里只校验时间组合，不检查目标放置是否存在。
  bool valid() const {
    // 禁止一次迁移同时指定两种计时方式。
    if (!days.empty() && !date.empty()) {
      return false;
    // 与过期不同，迁移只拒绝负天数。
    } else if (!days.empty() && get_days() < 0) {
      return false;
    }
    //We've checked date in xml parsing
    return true;
  }

  // 迁移时间和目标类按固定顺序一起编码。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(days, bl);
    encode(date, bl);
    encode(storage_class, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本一恢复迁移条件的三个文本字段。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(days, bl);
    decode(date, bl);
    decode(storage_class, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const {  
    f->dump_string("days", days);
    f->dump_string("date", date);
    f->dump_string("storage_class", storage_class);
  }
};
WRITE_CLASS_ENCODER(LCTransition)

// 枚举表示位序，实际掩码由过滤器换算。
enum class LCFlagType : uint16_t
{
  // 零值不占用任何过滤位。
  none = 0,
  // 标记仅在归档区执行的规则。
  ArchiveZone,
  // 标识过滤器形式的配置。
  Filter,
};

// 将过滤标志的位序与外部名称绑定。
class LCFlag {
public:
  // 位序从一开始，零保留给空掩码。
  LCFlagType bit;
  // 名称借用静态字符串。
  const char* name;

  // 构造可用于常量表的名称映射。
  constexpr LCFlag(LCFlagType ord, const char* name) : bit(ord), name(name)
    {}
};

// 保存限定规则作用范围的前缀、大小、标签和区域条件。
class LCFilter
{
 public:

  // 将非零序号映射到从最低位开始的单个位。
  static constexpr uint32_t make_flag(LCFlagType type) {
    switch (type) {
    // 空标志必须在减一移位之前单独返回。
    case LCFlagType::none:
      return 0;
      break;
    default:
      return 1 << (uint32_t(type) - 1);
    }
   }

   // 按枚举顺序提供过滤标志的名称。
   static constexpr std::array<LCFlag, 3> filter_flags = {
     LCFlag(LCFlagType::none, "none"),
     LCFlag(LCFlagType::ArchiveZone, "ArchiveZone"),
     LCFlag(LCFlagType::Filter, "Filter"),
   };

protected:
  // 非空时优先于规则顶层的旧式前缀。
  std::string prefix;
  // 对象逻辑大小的排他下界，单位为字节。
  std::string size_gt;
  // 对象逻辑大小的排他上界，单位为字节。
  std::string size_lt;
  // 普通对象必须包含这里的全部键值对。
  RGWObjTags obj_tags;
  // 多个过滤标志共用一个持久化掩码。
  uint32_t flags;

public:

  // 缺省不限定归档区，兼容尚无标志字段的编码。
  LCFilter() : flags(make_flag(LCFlagType::none))
  {}

  ~LCFilter()
  {}

  // 规则展开时借用过滤器内的前缀。
  const std::string& get_prefix() const {
    return prefix;
  }

  // 返回规则要求的标签集合供匹配。
  const RGWObjTags& get_tags() const {
    return obj_tags;
  }

  // 展开后的规则复制完整掩码供区域筛选。
  const uint32_t get_flags() const {
    return flags;
  }

  // 追加一位时保留此前已设置的条件。
  void set_flag(LCFlagType flag) {
    flags |= make_flag(flag);
  }

  // 大小约束单独存在也构成有效过滤条件。
  bool empty() const {
    return !(has_prefix() || has_tags() || has_flags() ||
	     has_size_rule());
  }

  // Determine if we need AND tag when creating xml
  // 多条件判断逐个计算标签，上下界合并计作一项。
  bool has_multi_condition() const {
    if (obj_tags.count() + int(has_prefix()) + int(has_flags()) + int(has_size_rule()) > 1) {
	return true;
    }
    return false;
  }

  // 空前缀会使展开逻辑回退到顶层前缀。
  bool has_prefix() const {
    return !prefix.empty();
  }

  // 无标签条件时可省去标签属性读取。
  bool has_tags() const {
    return !obj_tags.empty();
  }

  // 显式下界零也应参加比较。
  bool has_size_gt() const {
    return !(size_gt.empty());
  }

  // 显式上界零与未设上界不同。
  bool has_size_lt() const {
    return !(size_lt.empty());
  }

  // 任一边界存在就需要检查对象大小。
  bool has_size_rule() const {
    return (has_size_gt() || has_size_lt());
  }

  // 解析字节下界，转换抛异常时沿用初值零。
  uint64_t get_size_gt() const {
    uint64_t sz{0};
    try {
      sz = uint64_t(std::stoull(size_gt));
    } catch (...) {}
    return sz;
  }

  // 解析字节上界，转换失败得到的零仍是排他上界。
  uint64_t get_size_lt() const {
    uint64_t sz{0};
    try {
      sz = uint64_t(std::stoull(size_lt));
    } catch (...) {}
    return sz;
  }

  // 任意已设置的位都计作标志条件。
  bool has_flags() const {
    return !(flags == uint32_t(LCFlagType::none));
  }

  // 先换算位序再判断指定标志是否存在。
  bool have_flag(LCFlagType flag) const {
    return flags & make_flag(flag);
  }

  // 将新增的大小条件接在旧版标志字段之后。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 1, bl);
    encode(prefix, bl);
    encode(obj_tags, bl);
    encode(flags, bl);
    encode(size_gt, bl);
    encode(size_lt, bl);
    ENCODE_FINISH(bl);
  }
  // 只消费写入版本实际包含的过滤条件。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(4, bl);
    decode(prefix, bl);
    // 版本二开始支持对象标签。
    if (struct_v >= 2) {
      decode(obj_tags, bl);
      // 版本三开始记录过滤标志。
      if (struct_v >= 3) {
	decode(flags, bl);
	// 版本四成对追加大小上下界。
	if (struct_v >= 4) {
	  decode(size_gt, bl);
	  decode(size_lt, bl);
	}
      }
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(LCFilter)

// 保留单条策略的原始配置，供校验、持久化和响应头推算。
class LCRule
{
protected:
  // 桶内按此标识检查规则重名。
  std::string id;
  // 顶层前缀兼容没有过滤器前缀的旧规则。
  std::string prefix;
  // 只有精确匹配启用文本才参与执行。
  std::string status;
  // 当前版本可按天数或日期过期。
  LCExpiration expiration;
  // 历史版本按被替代后的天数和保留数筛选。
  LCExpiration noncur_expiration;
  // 未完成上传按元数据时间计算中止期限。
  LCExpiration mp_expiration;
  // 限定这条规则匹配的对象范围。
  LCFilter filter;
  // 当前版本按目标存储类各保留一条迁移条件。
  std::map<std::string, LCTransition> transitions;
  // 历史版本单独按目标类去重。
  std::map<std::string, LCTransition> noncur_transitions;
  // 开启后允许单独清理没有后继同名版本的删除标记。
  bool dm_expiration = false;

public:

  LCRule(){};
  virtual ~LCRule() {}

  // 查重和响应头都沿用原始规则标识。
  const std::string& get_id() const {
      return id;
  }

  // 保留外部配置中的状态拼写。
  const std::string& get_status() const {
      return status;
  }

  // 未设置状态的规则也不会启用。
  bool is_enabled() const {
    return status == "Enabled";
  }

  // 将布尔开关转成持久化使用的状态文本。
  void set_enabled(bool flag) {
    status = (flag ? "Enabled" : "Disabled");
  }

  // 提供旧式前缀作为过滤器前缀的后备。
  const std::string& get_prefix() const {
      return prefix;
  }

  // 供调用者同时检查标签、大小和区域条件。
  const LCFilter& get_filter() const {
    return filter;
  }

  // 当前对象的响应头只使用这一组过期条件。
  const LCExpiration& get_expiration() const {
    return expiration;
  }

  // 取出历史版本期限及保留数。
  const LCExpiration& get_noncur_expiration() const {
    return noncur_expiration;
  }

  // 上传扫描只使用这组条件中的天数。
  const LCExpiration& get_mp_expiration() const {
    return mp_expiration;
  }

  // 判断是否需要独立的删除标记动作。
  bool get_dm_expiration() const {
    return dm_expiration;
  }

  // 展开当前版本的所有候选迁移。
  const std::map<std::string, LCTransition>& get_transitions() const {
    return transitions;
  }

  // 提供只对历史版本生效的目标集合。
  const std::map<std::string, LCTransition>& get_noncur_transitions() const {
    return noncur_transitions;
  }

  // 复制标识供加入规则表时建立索引。
  void set_id(const std::string& _id) {
    id = _id;
  }

  // 设置旧式前缀，不覆盖过滤器。
  void set_prefix(const std::string& _prefix) {
    prefix = _prefix;
  }

  // 保存待校验配置里的原始状态。
  void set_status(const std::string& _status) {
    status = _status;
  }

  // 替换当前版本的完整期限。
  void set_expiration(const LCExpiration& _expiration) {
    expiration = _expiration;
  }

  // 同时替换历史版本期限和保留数。
  void set_noncur_expiration(const LCExpiration& _noncur_expiration) {
    noncur_expiration = _noncur_expiration;
  }

  // 单独配置未完成上传的中止期限。
  void set_mp_expiration(const LCExpiration& _mp_expiration) {
    mp_expiration = _mp_expiration;
  }

  // 控制无需指定天数的删除标记清理。
  void set_dm_expiration(bool _dm_expiration) {
    dm_expiration = _dm_expiration;
  }

  // 同一目标类重复插入返回假并保留原条件。
  bool add_transition(const LCTransition& _transition) {
    auto ret = transitions.emplace(_transition.get_storage_class(), _transition);
    return ret.second;
  }

  // 历史版本的目标冲突不影响当前版本表。
  bool add_noncur_transition(const LCTransition& _noncur_transition) {
    auto ret = noncur_transitions.emplace(_noncur_transition.get_storage_class(), _noncur_transition);
    return ret.second;
  }

  // 校验单条规则，跨规则重名由配置容器检查。
  bool valid() const;
  
  // 保留旧版字段顺序并在末尾写入两类迁移表。
  void encode(bufferlist& bl) const {
     ENCODE_START(6, 1, bl);
     encode(id, bl);
     encode(prefix, bl);
     encode(status, bl);
     encode(expiration, bl);
     encode(noncur_expiration, bl);
     encode(mp_expiration, bl);
     encode(dm_expiration, bl);
     encode(filter, bl);
     encode(transitions, bl);
     encode(noncur_transitions, bl);
     ENCODE_FINISH(bl);
   }
   // 按写入版本逐步恢复可选动作。
   void decode(bufferlist::const_iterator& bl) {
     DECODE_START_LEGACY_COMPAT_LEN(6, 1, 1, bl);
     decode(id, bl);
     decode(prefix, bl);
     decode(status, bl);
     decode(expiration, bl);
     // 版本二引入历史版本过期。
     if (struct_v >=2) {
       decode(noncur_expiration, bl);
     }
     // 版本三增加未完成上传清理。
     if (struct_v >= 3) {
       decode(mp_expiration, bl);
     }
     // 版本四区分独立清理删除标记的开关。
     if (struct_v >= 4) {
        decode(dm_expiration, bl);
     }
     // 版本五才包含复合过滤器。
     if (struct_v >= 5) {
       decode(filter, bl);
     }
     // 版本六同时存储当前和历史版本迁移表。
     if (struct_v >= 6) {
       decode(transitions, bl);
       decode(noncur_transitions, bl);
     }
     DECODE_FINISH(bl);
   }
  void dump(Formatter *f) const;

  // 为简单的前缀过期策略填入标识、天数并启用。
  void init_simple_days_rule(std::string_view _id, std::string_view _prefix, int num_days);
};
WRITE_CLASS_ENCODER(LCRule)

// 展开迁移时间后供扫描时直接比较。
struct transition_action
{
  // 负值提示改用绝对日期，零是有效迁移天数。
  int days;
  // 仅在没有可用相对天数时检查此时间点。
  std::optional<ceph::real_time> date;
  // 规范化后的类名用于识别已完成的迁移。
  std::string storage_class;
  // 默认保留按日期判断的哨兵值。
  transition_action() : days(-1) {}
  void dump(Formatter *f) const {
    if (!date) {
      f->dump_int("days", days);
    } else {
      utime_t ut(*date);
      f->dump_stream("date") << ut;
    }
  }
};

/* XXX why not LCRule? */
// 每条原始规则生成一个按前缀索引的执行参数集。
struct lc_op
{
  // 保留来源标识以定位动作失败的规则。
  std::string id;
  // 禁用配置仍可进入前缀表，执行前再过滤。
  bool status{false};
  // 决定是否构建独立的标记清理动作。
  bool dm_expiration{false};
  // 正数表示当前版本相对过期天数。
  int expiration{0};
  // 正数表示成为历史版本后的等待天数。
  int noncur_expiration{0};
  // 同名历史版本序号须严格超过此数才允许过期。
  uint64_t newer_noncurrent{0};
  // 仅正天数会进入上传清理分组。
  int mp_expiration{0};
  // 可选字节下界，等于下界也不匹配。
  boost::optional<uint64_t> size_gt;
  // 可选字节上界，等于上界也不匹配。
  boost::optional<uint64_t> size_lt;
  // 当前版本缺少正天数时使用此截止时间。
  std::optional<ceph::real_time> expiration_date;
  // 未设置时无需为该规则读取标签。
  boost::optional<RGWObjTags> obj_tags;
  // 按原始类名组织当前版本的迁移候选。
  std::map<std::string, transition_action> transitions;
  // 同一目标的历史版本迁移另行计算起点。
  std::map<std::string, transition_action> noncur_transitions;
  // 展开时从过滤器复制，供归档区判断。
  uint32_t rule_flags;

  /* ctors are nice */
  // 禁止构造没有来源参数的执行项。
  lc_op() = delete;

  // 先固定规则标识，再由配置展开逻辑填充其余条件。
  lc_op(const std::string id) : id(id)
    {}

  void dump(Formatter *f) const;
};

// 桶属性保存原始规则表，扫描使用由它派生的前缀表。
class RGWLifecycleConfiguration
{
protected:
  // 借用调用方传入的网关上下文。
  CephContext *cct;
  // 同一前缀可关联多条独立执行规则。
  std::multimap<std::string, lc_op> prefix_map;
  // 按标识保存原始配置，未校验的输入可能重名。
  std::multimap<std::string, LCRule> rule_map;
  // 只派生执行项，不重复插入原始规则。
  bool _add_rule(const LCRule& rule);
public:
  // 绑定当前网关上下文以承载桶配置。
  explicit RGWLifecycleConfiguration(CephContext *_cct) : cct(_cct) {}
  // 允许先创建空配置再绑定上下文。
  RGWLifecycleConfiguration() : cct(NULL) {}

  // 为已构造的配置补充上下文。
  void set_ctx(CephContext *ctx) {
    cct = ctx;
  }

  virtual ~RGWLifecycleConfiguration() {}

//  int get_perm(std::string& id, int perm_mask);
//  int get_group_perm(ACLGroupTypeEnum group, int perm_mask);
  // 只持久化原始规则，避免两份索引各自演化。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(rule_map, bl);
    ENCODE_FINISH(bl);
  }
  // 解码时重建执行索引，这里没有清空已有前缀表。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, bl);
    decode(rule_map, bl);
    std::multimap<std::string, LCRule>::iterator iter;
    // 对每条已存规则直接展开，不重走请求校验。
    for (iter = rule_map.begin(); iter != rule_map.end(); ++iter) {
      LCRule& rule = iter->second;
      // 这里忽略展开结果，当前实现插入前缀表后总返回真。
      _add_rule(rule);
    }
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<RGWLifecycleConfiguration> generate_test_instances();

  // 解析阶段只收集原始规则。
  void add_rule(const LCRule& rule);

  // 校验通过后同时建立标识和前缀索引。
  int check_and_add_rule(const LCRule& rule);

  // 当前配置级检查允许重复前缀。
  bool valid();

  // 返回原始表的可变引用，直接改动不会同步前缀表。
  std::multimap<std::string, LCRule>& get_rule_map() { return rule_map; }
  // 桶扫描按此前缀表分组复用一次列举。
  std::multimap<std::string, lc_op>& get_prefix_map() { return prefix_map; }
/*
  void create_default(std::string id, std::string name) {
    ACLGrant grant;
    grant.set_canon(id, name, RGW_PERM_FULL_CONTROL);
    add_grant(&grant);
  }
*/
};
WRITE_CLASS_ENCODER(RGWLifecycleConfiguration)

namespace ceph::async { class spawn_throttle; }

/**
 * Interface for a bucket listing backend.
 */
// 为版本一致性检查提供桶级分页数据源。
struct ILCBucketLister {
  virtual ~ILCBucketLister() = default;

  // 桶名视图借用后端持有的名称。
  virtual std::string_view get_bucket_name () const noexcept = 0;

  // 决定列举是否包含历史版本。
  virtual bool bucket_versioned() const noexcept = 0;

  // 后端根据索引布局决定能否省去全局排序。
  virtual bool allow_unordered() const noexcept = 0;

  // 按传入前缀和游标取一页，负值表示读取失败。
  virtual int list(rgw::sal::Bucket::ListParams& params,
                   int max_entries,
                   rgw::sal::Bucket::ListResults& results,
                   optional_yield y) = 0;
};

/**
 * @brief Presents a sanitized view of the bucket index for the LC to operate on.
 *
 * Lists objects in a bucket for the LC to process.
 * Relies on a bucket lister backend as the source of objects data.
 * Accumulates per-object data such as the number of current/non-current
 * instances per-object (which a specific LC rule might act upon).
 * It also detects and skips any objects (all versions) which are inconsistent
 * with a valid object state to protect from a potential data loss such as:
 * - multiple-non-current versions newer than the current;
 * - no current version;
 * - multiple current versions.
 */
// 在返回目录项前检查同名版本顺序并维护跨页状态。
class LCObjsLister {

  // 迭代器只在当前页的目录项数组内有效。
  using obj_iter_type = std::vector<rgw_bucket_dir_entry>::iterator;

  // 借用外层前缀循环创建的列举后端。
  ILCBucketLister* backend;
  // 将异常版本链定位到本轮扫描。
  const DoutPrefixProvider *dpp;

  // 跨页保留版本开关、前缀和续列键。
  rgw::sal::Bucket::ListParams list_params;
  // 持有当前页及后端返回的截断标志。
  rgw::sal::Bucket::ListResults list_results;
  // 保留本次列举所用的前缀。
  std::string prefix;
  // 指向下一个可交给规则的目录项。
  obj_iter_type obj_iter;
  // 换页前复制上一版本，用它的修改时间确定被替代时刻。
  rgw_bucket_dir_entry pre_obj;
  // 每遇到新键的当前版本归零，跨页延续同名历史版本的序号。
  uint64_t num_noncurrent{0};
  // 翻页节流使用毫秒，零表示不休眠。
  int64_t delay_ms;
  // 首次成功取页后页号从零开始。
  int64_t page_index{-1};
  // 换页中断时提示调用方放弃尚未完整读取的版本组。
  bool stopped_mid_obj{false};
  // 记录本次推进中发现多个当前版本的键名。
  std::string skipped_key_name;
  // 分开统计首项异常和重复当前版本两种跳过原因。
  uint64_t skipped_not_current{0}, skipped_multiple_currents{0};

  // 每页请求的最大目录项数，也用于估算页内位置。
  const uint64_t list_count;

 public:

  // 从后端和配置固定本次遍历的列举方式。
  LCObjsLister(ILCBucketLister *backend,
               CephContext *cct,
               const DoutPrefixProvider *_dpp = nullptr);

  // 在后端仍有效时汇总跳过的异常对象。
  ~LCObjsLister();

  // 在取第一页前同时设置请求前缀和本地记录。
  void set_prefix(const std::string &p) {
    prefix = p;
    list_params.prefix = prefix;
  }

  // 取首页并定位到首项为当前版本的键。
  int init(optional_yield y);

  // 用上一页末项续列，失败时清空可遍历结果。
  int fetch(optional_yield y);

  // 按配置暂停当前线程以控制列举速率。
  void delay();

  // 复制当前目录项而不推进，结束时返回假。
  bool get_obj(rgw_bucket_dir_entry *obj) const;

  // 返回已越过的目录项供历史版本计时。
  rgw_bucket_dir_entry get_prev_obj() const noexcept { return pre_obj; }

  // 推进一项并在必要时翻页，返回假时需检查中断标志。
  bool next(optional_yield y);

  // 截断页尾保守地返回自身键名以阻止删除标记。
  boost::optional<std::string> next_key_name() const;

  // 当前版本为零，首个历史版本为一。
  uint64_t get_num_noncurrent() const noexcept { return num_noncurrent; }

  // the object whose remaining versions the last next() skipped; the
  // versions of it that were already returned must not be processed either
  // 调用方应在下次推进清空记录前丢弃对应缓存组。
  const std::string& skipped_key() const noexcept { return skipped_key_name; }

  // true if the listing stopped at a failed or empty page while the
  // current object may have more versions on the next page
  // 区分正常耗尽和无法确认同名版本是否读完。
  bool stopped_mid_object() const noexcept { return stopped_mid_obj; }

  // 页号乘请求上限只给出位置估计，不能作为续列键。
  uint64_t get_entry_pos() const noexcept {
    return (page_index * list_count) + (obj_iter - list_results.objs.begin());
  }

private:

  // assuming obj_iter points to the first instance of an object 'foo' will do either of:
  // - return the same iter if the first instance is current;
  // - if the first one is non-current skips to the next object key which has its first instance as current
  // 跳过以历史版本开头的整组键。
  obj_iter_type skip_to_key_with_first_current(obj_iter_type from, optional_yield y);

  // looks at the object key pointed to by the @from iterator and skips to the first instance of the next object
  // 跨页寻找第一个名字不同的目录项。
  obj_iter_type skip_to_the_next_key(obj_iter_type from, optional_yield y);

  // 累加指定异常类别并限制高优先级告警数量。
  void log_skipped(const rgw_obj_key& key, uint64_t& count, const char* reason);

}; /* LCObjsLister */

// 管理生命周期分片、桶配置和周期扫描线程。
class RGWLC : public DoutPrefixProvider {
  // 网关上下文须覆盖所有工作线程的运行期。
  CephContext *cct;
  // 借用存储驱动加载桶和获取区域信息。
  rgw::sal::Driver* driver;
  // 持有读写调度分片的存储抽象。
  std::unique_ptr<rgw::sal::Lifecycle> sal_lc;
  // 恢复接口在本类的初始化路径中未赋值。
  std::unique_ptr<rgw::sal::Restore> sal_restore;
  // 实际调度分片数受哈希上限约束。
  int max_objs{0};
  // 按分片号索引对象名，在线程停止后统一释放。
  std::string *obj_names{nullptr};
  // 线程间共享退出请求，唤醒等待者还需条件变量。
  std::atomic<bool> down_flag = { false };
  // 配置写入和单桶收尾使用此随机锁标识。
  std::string cookie;

public:

  // 一个工作线程按自己的时间窗口遍历全部调度分片。
  class LCWorker : public Thread
  {
    // 借用管理器提供的日志上下文。
    const DoutPrefixProvider *dpp;
    // 从运行配置读取时间窗口和调度间隔。
    CephContext *cct;
    // 回指拥有线程并提供退出标志的管理器。
    RGWLC *lc;
    // 线程序号用于命名和构造领取锁的标识。
    int ix;
    // 只协调本线程的休眠与唤醒，不保护分片数据。
    std::mutex lock;
    // 停机时用来提前结束定时等待。
    std::condition_variable cond;
    /* save the target bucket names created as part of object transition
     * to cloud. This list is maintained for the duration of each RGWLC::process()
     * post which it is discarded. */
    // 本轮已创建的云端目标桶由同一工作线程复用。
    std::set<std::string> cloud_targets;
    // 后台线程在进入扫描窗口时写入轮次起点（纪元秒），构造函数未设初值。
    time_t lc_start_time;

   public:
    using lock_guard = std::lock_guard<std::mutex>;
    using unique_lock = std::unique_lock<std::mutex>;

    // 绑定管理器和线程编号，启动由管理器另行负责。
    LCWorker(const DoutPrefixProvider* dpp, CephContext *_cct, RGWLC *_lc,
	     int ix);
    // 返回拥有当前线程的管理器。
    RGWLC* get_lc() { return lc; }

    // 领取分片时使用带线程序号的名称作为锁标识。
    std::string thr_name() {
      return std::string{"lc_thrd: "} + std::to_string(ix);
    }

    // 到达窗口后执行扫描并安排下次唤醒。
    void *entry() override;
    // 只通知等待者，退出标志由管理器设置。
    void stop();
    // 按本地时间判断是否可以启动一轮。
    bool should_work(utime_t& now);
    // 返回距下一启动时刻的秒数。
    int schedule_next_start_time(utime_t& start, utime_t& now);
    // 云迁移通过引用复用当前轮次的目标集合。
    std::set<std::string>& get_cloud_targets() { return cloud_targets; }
    // 管理器先等待线程退出再销毁实例。
    virtual ~LCWorker() override;

    friend class RGWRados;
    friend class RGWLC;
  }; /* LCWorker */

  friend class RGWRados;

  // 持有所有已启动的扫描线程直至逐个回收。
  std::vector<std::unique_ptr<RGWLC::LCWorker>> workers;

  // 构造时尚未绑定驱动，也没有分配分片名数组。
  RGWLC() : cct(nullptr), driver(nullptr) {}
  // 停止线程后才清理分片资源。
  virtual ~RGWLC() override;

  // 建立存储接口和分片名称，启动线程另有入口。
  void initialize(CephContext *_cct, rgw::sal::Driver* _driver);
  // 释放初始化分配的名称数组，调用后不可继续遍历。
  void finalize();

  // 传入桶时只领取指定任务，空指针则打乱分片顺序遍历。
  int process(LCWorker* worker,
	      const std::unique_ptr<rgw::sal::Bucket>& optional_bucket,
	      bool once);
  // 把当前桶之后的键写入分片头，空键表示到尾。
  int advance_head(const std::string& lc_shard,
		   rgw::sal::LCHead& head,
		   const rgw::sal::LCEntry& entry,
		   time_t start_date);
  // 本地游标为空就返回一，即使轮转时间写回失败。
  int check_if_shard_done(const std::string& lc_shard,
 			 rgw::sal::LCHead& head,
       int worker_ix);
  // 跳过不可领取的条目时合并推进与到尾判断。
  int update_head(const std::string& lc_shard,
			 rgw::sal::LCHead& head,
			 rgw::sal::LCEntry& entry,
			 time_t start_date, int worker_ix);
  // 领取时推进分片头，解锁后扫描桶，返回零也可能只是取锁重试耗尽。
  int process(int index, int max_lock_secs, LCWorker* worker, bool once);
  // 指定桶按完整键领取，不刷新开始时间，也不推进共享游标。
  int process_bucket(int index, int max_lock_secs, LCWorker* worker,
		     const std::string& bucket_entry_marker, bool once);
  // 依据自动清理开关和轮次时间判断是否允许接管。
  bool expired_session(time_t started, time_t lc_start_time);
  // 给即将开始的桶扫描计算绝对截止秒数。
  time_t thread_stop_at();
  int list_lc_progress(std::string& marker, uint32_t max_entries,
		       std::vector<rgw::sal::LCEntry>&,
		       int& index);
  // 协程入口负责校验桶实例、分组列举并等待动作收尾。
  int bucket_lc_process(std::string& shard_id, LCWorker* worker, time_t stop_at,
			bool once, boost::asio::yield_context yield);
  // 同步入口在当前线程驱动桶协程至完成。
  int bucket_lc_process(std::string& shard_id, LCWorker* worker, time_t stop_at,
			bool once);
  // 单桶路径重新取锁，按桶处理结果删除或更新条目。
  int bucket_lc_post(int index, int max_lock_sec,
		     rgw::sal::LCEntry& entry, int& result, LCWorker* worker);
  // 读取管理器发布的停止请求。
  bool going_down();
  // 按配置创建独立扫描线程。
  void start_processor();
  // 通知并等待线程退出后释放所有工作实例。
  void stop_processor();
  // 配置为空表示桶属性已写好，只需登记调度项。
  int set_bucket_config(const DoutPrefixProvider* dpp, optional_yield y,
                        rgw::sal::Bucket* bucket,
                        const rgw::sal::Attrs& bucket_attrs,
                        RGWLifecycleConfiguration *config);
  // remove a bucket from the lc list, and optionally update the bucket
  // instance metadata to remove RGW_ATTR_LC
  // 可选择同时移除桶属性，分片条目仍需单独删除。
  int remove_bucket_config(const DoutPrefixProvider* dpp, optional_yield y,
                           rgw::sal::Bucket* bucket, bool update_attrs);

  // 向调用方提供管理器借用的配置上下文。
  CephContext *get_cct() const override { return cct; }
  // 返回管理器持有的调度接口，调用方不接管所有权。
  rgw::sal::Lifecycle* get_lc() const { return sal_lc.get(); }
  // 恢复接口可能为空，访问时不转移所有权。
  rgw::sal::Restore* get_restore() const { return sal_restore.get(); }
  unsigned get_subsys() const;
  std::ostream& gen_prefix(std::ostream& out) const;

  private:

  // 复用桶级协程并发额度，按前缀扫描未完成上传。
  int handle_multipart_expiration(rgw::sal::Bucket* target,
				  const std::multimap<std::string, lc_op>& prefix_map,
				  ceph::async::spawn_throttle& workpool,
				  boost::asio::yield_context yield,
				  LCWorker* worker, LCBatchCounters* batch_counters,
				  time_t stop_at, bool once);
};

namespace rgw::lc {

// 桶仍带策略但缺失调度项时尝试重新登记。
int fix_lc_shard_entry(const DoutPrefixProvider *dpp,
                       rgw::sal::Driver* driver,
		       rgw::sal::Lifecycle* sal_lc,
		       rgw::sal::Bucket* bucket);

// returns the marker to resume a listing after the given @entry
// an empty instance resumes before all versions of the name,
// so a null version is named "null" instead
// 生成保留空版本定位语义的对象续列键。
rgw_obj_key list_resume_marker(const rgw_bucket_dir_entry& entry, bool list_versions);

// 推算当前版本过期响应头，无匹配时返回空串。
std::string s3_expiration_header(
  DoutPrefixProvider* dpp,
  const rgw_obj_key& obj_key,
  const RGWObjTags& obj_tagset,
  const ceph::real_time& mtime,
  const std::map<std::string, buffer::list>& bucket_attrs);

// 仅在找到上传中止期限时写回日期和规则标识。
bool s3_multipart_abort_header(
  DoutPrefixProvider* dpp,
  const rgw_obj_key& obj_key,
  const ceph::real_time& mtime,
  const std::map<std::string, buffer::list>& bucket_attrs,
  ceph::real_time& abort_date,
  std::string& rule_id);

} // namespace rgw::lc
