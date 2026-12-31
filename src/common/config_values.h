// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <utility>

#include "common/entity_name.h"
#include "common/options.h"
#include "log/SubsystemMap.h"
#include "msg/msg_types.h"

// @c ConfigValues keeps track of mappings from the config names to their values,
// debug logging settings, and some other "unnamed" settings, like entity name of
// the daemon.
// 保存单个配置上下文的分层值和供旧调用者直接访问的成员。
class ConfigValues {
  // 外层借用稳定键名，内层按来源编号升序保存各自的类型化值。
  using values_t = std::map<std::string_view, std::map<int32_t,Option::value_t>>;
  // 删除最后一层后仍可保留空的外层条目。
  values_t values;
  // for populating md_config_impl::legacy_values in ctor
  // 允许配置实现取得受保护的旧成员地址以建立映射。
  friend struct md_config_t;

public:
  // 实体全名决定文件节优先级，也为变量展开提供类型和编号。
  EntityName name;
  /// cluster name
  // 集群名用于展开路径，普通批量通知会等它非空。
  std::string cluster;
  // 子系统编号关联日志输出和内存收集两个级别。
  ceph::logging::SubsystemMap subsys;
  // 启动参数可关闭从监视器加载配置，默认允许加载。
  bool no_mon_config = false;
  // Set of configuration options that have changed since the last
  // apply_changes
  // 同一键在一次收集前多次刷新只保留一份名称。
  using changed_set_t = std::set<std::string>;
  // 代理收集完订阅关系后清空，实际回调稍后才执行。
  changed_set_t changed;

// 同一份旧选项清单生成普通公开字段和限制直接访问的受保护字段。
// This macro block defines C members of the md_config_t struct
// corresponding to the definitions in legacy_config_opts.h.
// These C members are consumed by code that was written before
// the new options.cc infrastructure: all newer code should
// be consume options via explicit get() rather than C members.
#define OPTION_OPT_INT(name) int64_t name;
#define OPTION_OPT_LONGLONG(name) int64_t name;
#define OPTION_OPT_STR(name) std::string name;
#define OPTION_OPT_DOUBLE(name) double name;
#define OPTION_OPT_FLOAT(name) double name;
#define OPTION_OPT_BOOL(name) bool name;
#define OPTION_OPT_ADDR(name) entity_addr_t name;
#define OPTION_OPT_ADDRVEC(name) entity_addrvec_t name;
#define OPTION_OPT_U32(name) uint64_t name;
#define OPTION_OPT_U64(name) uint64_t name;
#define OPTION_OPT_UUID(name) uuid_d name;
#define OPTION_OPT_SIZE(name) uint64_t name;
#define OPTION(name, ty)       \
  public:                      \
    OPTION_##ty(name)          
#define SAFE_OPTION(name, ty)       \
  protected:                        \
    OPTION_##ty(name)               
#include "common/options/legacy_config_opts.h"
#undef OPTION_OPT_INT
#undef OPTION_OPT_LONGLONG
#undef OPTION_OPT_STR
#undef OPTION_OPT_DOUBLE
#undef OPTION_OPT_FLOAT
#undef OPTION_OPT_BOOL
#undef OPTION_OPT_ADDR
#undef OPTION_OPT_ADDRVEC
#undef OPTION_OPT_U32
#undef OPTION_OPT_U64
#undef OPTION_OPT_UUID
#undef OPTION_OPT_SIZE
#undef OPTION
#undef SAFE_OPTION

public:
  // 区分同层重复写、被高层遮盖和需要刷新当前值三种结果。
  enum set_value_result_t {
    // 同层已有相同值，编码缓存也可复用。
    SET_NO_CHANGE,
    // 分层记录已改动，但还有更高来源决定当前值。
    SET_NO_EFFECT,
    // 最高层记录发生变化，即使新旧层的值相等也可能返回此项。
    SET_HAVE_EFFECT,
  };
  /**
   * @return true if changed, false otherwise
   */
  // 键名视图必须持续有效，写入时仅移动值对象。
  set_value_result_t set_value(std::string_view key,
                               Option::value_t&& value,
                               int level);
  // 只删除指定来源，缺键或缺层都返回负的 ENOENT。
  int rm_val(const std::string_view key, int level);
  // 按子系统编号设置输出和收集级别，单个数字同时用于两者。
  void set_logging(int which, const char* val);
  /**
   * @param level the level of the setting, -1 for the one with the 
   *              highest-priority
   */
  // 负数选择最高层，指定非负层时只精确匹配，第二项表示命中。
  std::pair<Option::value_t, bool> get_value(const std::string_view name,
                                             int level) const;
  // 以只读引用遍历每个键的整张来源表，包括已清空的表。
  template<typename Func> void for_each(Func&& func) const {
    for (const auto& [name,configs] : values) {
      // 回调期间外层节点仍需有效，监视器更新可据此删除内层记录。
      func(name, configs);
    }
  }
  // 仅判断外层键是否存在，不能据此推断仍有有效来源。
  bool contains(const std::string_view key) const;
};
