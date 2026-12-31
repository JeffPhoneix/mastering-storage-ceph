// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <list>
#include <map>
#include <memory>
#include <optional>
#include <ostream>
#include <string>

#include "include/types.h" // for version_t
#include "include/utime.h"
#include "common/options.h"
#include "common/entity_name.h"

class CrushWrapper;

// the precedence is thus:
//
//  global
//   crush location (coarse to fine, ordered by type id)
//  daemon type (e.g., osd)
//   device class (osd only)
//   crush location (coarse to fine, ordered by type id)
//  daemon name (e.g., mds.foo)
//
// Note that this means that if we have
//
//  config/host:foo/a = 1
//  config/osd/rack:foo/a = 2
//
// then we get a = 2.  The osd-level config wins, even though rack
// is less precise than host, because the crush limiters are only
// resolved within a section (global, per-daemon, per-instance).

// 同一条配置可同时限制 CRUSH 位置和设备类，实体须满足所有已指定的条件。
struct OptionMask {
  // 类型用作位置表的键，值是该层要求命中的节点名，例如 host 与 foo。
  std::string location_type, location_value; ///< matches crush_location
  // 空串放行所有设备类，非空时与调用方查出的类名逐字比较。
  std::string device_class;                  ///< matches device class

  // 位置的两部分和设备类都为空，才把此项视作不带限制。
  bool empty() const {
    return location_type.size() == 0
      && location_value.size() == 0
      && device_class.size() == 0;
  }

  // 为配置存储键生成固定顺序的掩码片段，调用方另行拼接配置段和选项名。
  std::string to_str() const {
    std::string r;
    // 有位置类型才写入这一对字段，位置始终排在设备类之前。
    if (location_type.size()) {
      r += location_type + ":" + location_value;
    }
    if (device_class.size()) {
      // 只有两种条件并存时才需要分隔符，单独的设备类直接以 class 开头。
      if (r.size()) {
	r += "/";
      }
      r += "class:" + device_class;
    }
    return r;
  }
  void dump(ceph::Formatter *f) const;
};

// 保存配置段内的一条候选值，直到按实体筛选时才与同名项比较。
struct MaskedOption {
  // 存放预校验后的文本，即使预校验报错也可能保留，尚未转换为目标类型。
  std::string raw_value;               ///< raw, unparsed, unvalidated value
  // 借用选项定义读取标志和规范名，定义的寿命须覆盖候选值的使用期。
  const Option *opt;              ///< the option
  // 匹配和精度比较都使用这条候选值自己的限制。
  OptionMask mask;
  // 仅在构造时显式接管定义才持有它，常规加载的未知定义由 ConfigMap 集中持有。
  std::unique_ptr<const Option> unknown_opt; ///< if fabricated for an unknown option
  // 保留加载时的键名，管理器模块的实例路径可能已从 opt 的规范名中去掉。
  std::string localized_name;     ///< localized name for the option

  // 默认只借用 o，传入 fab 才把删除该定义的责任交给本对象。
  MaskedOption(const Option *o, bool fab=false) : opt(o) {
    if (fab) {
      unknown_opt.reset(o);
    }
  }
  // 插入配置段时移动整条候选值，定义对象本身的地址保持不变。
  MaskedOption(MaskedOption&& o) {
    raw_value = std::move(o.raw_value);
    opt = o.opt;
    mask = std::move(o.mask);
    // 若 opt 指向自有定义，随同指针转移唯一所有权，避免源对象析构时释放它。
    unknown_opt = std::move(o.unknown_opt);
    localized_name = std::move(o.localized_name);
  }
  // 已构造的候选值不能通过复制或移动赋值替换。
  const MaskedOption& operator=(const MaskedOption& o) = delete;
  const MaskedOption& operator=(MaskedOption&& o) = delete;

  // 用当前 CRUSH 类型表给已匹配的候选值排序，调用方须提供有效的映射。
  /// return a precision metric (smaller is more precise)
  int get_precision(const CrushWrapper *crush);

  friend std::ostream& operator<<(std::ostream& out, const MaskedOption& o);

  void dump(ceph::Formatter *f) const;
};

// 一个配置段对应全局、实体类型或某个实体名及其下级名称。
struct Section {
  // 按加载时的选项名聚合同名候选，保留不同掩码及等价键的插入顺序。
  std::multimap<std::string,MaskedOption> options;

  // 清空后，先前记录的来源指针不能再用于访问本段的候选值。
  void clear() {
    options.clear();
  }
  void dump(ceph::Formatter *f) const;
  std::string get_minimal_conf() const;
};

// 将存储键分段索引，供监视器和管理器按实体计算配置，版本推进由外层服务负责。
struct ConfigMap {
  // 记录最终选值的出处，供调用方区分继承的配置与本段指定的配置。
  struct ValueSource {
    // 保存实际命中段的名字，可能只是所查实体名的一个前缀。
    std::string section;
    // 空指针表示尚无来源，非空时借用段内条目，不能跨清空或重载使用。
    const MaskedOption *option = nullptr;
    // 默认构造时不指向任何候选值。
    ValueSource() {}
    // 复制段名并引用命中项，无须复制选项定义或掩码。
    ValueSource(const std::string& s, const MaskedOption *o)
      : section(s), option(o) {}
  };

  // 每个实体都先扫描全局段，其中的掩码仍须匹配。
  Section global;
  // 以 osd 等实体类型名为键，供同类型实例共享。
  std::map<std::string,Section, std::less<>> by_type;
  // 以带点的实体名为键，查询时从短到长尝试各级前缀。
  std::map<std::string,Section, std::less<>> by_id;
  // 为查不到定义的选项持有临时字符串定义，段内条目只借用其地址。
  std::list<std::unique_ptr<Option>> stray_options;

  // 精确查找已有段，缺失时返回空指针，不创建新段或向上继承。
  Section *find_section(const std::string& name) {
    // 全局段独立存在，即使尚无配置也可返回。
    if (name == "global") {
      return &global;
    }
    // 先查类型段，再用同一个完整名字查实例段。
    auto i = by_type.find(name);
    if (i != by_type.end()) {
      return &i->second;
    }
    i = by_id.find(name);
    if (i != by_id.end()) {
      return &i->second;
    }
    return nullptr;
  }
  // 重载前先销毁各段的候选值，最后释放它们借用的临时定义。
  void clear() {
    global.clear();
    by_type.clear();
    by_id.clear();
    stray_options.clear();
  }
  void dump(ceph::Formatter *f) const;

  // 返回实体命中的文本值，传入 src 时同步覆盖命中键的来源，不清空其他键。
  std::map<std::string,std::string,std::less<>> generate_entity_map(
    const EntityName& name,
    const std::map<std::string,std::string>& crush_location,
    const CrushWrapper *crush,
    const std::string& device_class,
    std::unordered_map<std::string,ValueSource> *src = nullptr);

  // 拆分已去掉存储前缀的键，无斜杠时保留调用方传入的 who。
  void parse_key(
    const std::string& key,
    std::string *name,
    std::string *who);
  // 将目标串逐段写入输出参数，遇到未知实体类型返回假，已写入的字段不会回滚。
  static bool parse_mask(
    const std::string& in,
    std::string *section,
    OptionMask *mask);

  // 通过回调查找定义并加载单条配置，成功返回零，目标非法或禁止监视器更新时返回 -EINVAL。
  int add_option(
    CephContext *cct,
    const std::string& name,
    const std::string& who,
    const std::string& value,
    std::function<const Option *(const std::string&)> get_opt);
};


// 保存一次配置变更的历史，回退时从新到旧逐版恢复各键的旧值。
struct ConfigChangeSet {
  // 对应配置历史键中的版本号，与 OSDMap 的纪元分开计数。
  version_t version;
  // 编码待提交的历史记录时取得的时钟时间。
  utime_t stamp;
  // 记录这批变更的说明，例如回退目标版本，允许为空。
  std::string name;

  // key -> (old value, new value)
  // 键包含配置目标，旧值缺失表示新增，新值缺失表示删除，空字符串仍是有效值。
  std::map<std::string,std::pair<std::optional<std::string>,std::optional<std::string>>> diff;

  void dump(ceph::Formatter *f) const;
  void print(std::ostream& out) const;
};
