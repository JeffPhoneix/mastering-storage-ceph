// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef MGR_MAP_H_
#define MGR_MAP_H_

#include <map>
#include <set>
#include <string>
#include <vector>

#include "msg/msg_types.h"
#include "include/encoding.h"
#include "include/types.h" // for epoch_t
#include "include/utime.h"
#include "common/ceph_releases.h"
#include "common/version.h"
#include "common/options.h"
#include "common/Clock.h"

namespace ceph { class Formatter; }

// 监视器按版本发布管理器快照，订阅者据此判断主备角色、连接目标和模块策略。
class MgrMap
{
public:
  // 随模块通告传递配置项定义，监视器据此重建可供配置服务查询的 Option。
  struct ModuleOption {
    // 模块内的短名，监视器拼接 mgr/模块名/选项名后注册。
    std::string name;
    // 决定默认值和上下界的解析方式，未指定时按字符串处理。
    uint8_t type = Option::TYPE_STR;         // Option::type_t TYPE_*
    // 标记配置项的使用层级，默认归入高级选项。
    uint8_t level = Option::LEVEL_ADVANCED;  // Option::level_t LEVEL_*
    // 保存模块声明的选项标志位，监视器注册时另加 FLAG_MGR。
    uint32_t flags = 0; // Option::flag_t FLAG_*
    // 默认值以文本传输，监视器只安装非空且解析成功的值。
    std::string default_value;
    // 上下界沿用选项类型的文本格式，两端都有效时才设置范围。
    std::string min, max;
    // 记录枚举允许值，交给配置系统校验取值。
    std::set<std::string> enum_allowed;
    // 分别提供选项的简短说明和详细说明。
    std::string desc, long_desc;
    // 保留模块声明的配置分类标签。
    std::set<std::string> tags;
    // 关联项优先按同模块短名解析，其余按原生选项名引用。
    std::set<std::string> see_also;

    // 向缓冲区追加一份带独立版本和长度的选项定义。
    void encode(ceph::buffer::list& bl) const;
    // 从当前位置恢复定义并将迭代器推进到记录末尾。
    void decode(ceph::buffer::list::const_iterator& p);
    void dump(ceph::Formatter *f) const;
    static std::list<ModuleOption> generate_test_instances();
  };

  // 描述单个管理器上报的模块能力，启用策略另存于映射中。
  class ModuleInfo
  {
    public:
    // 按此名称匹配启用请求和主备各自的模块清单。
    std::string name;
    // 表示模块自检能否运行，只有名字的旧记录沿用默认真值。
    bool can_run = true;
    // 自检未通过时供监视器向启用请求方说明原因。
    std::string error_string;
    // 按选项短名索引定义，供监视器构造模块配置项。
    std::map<std::string,ModuleOption> module_options;

    // 写出模块自检结果和配置定义，供信标与映射共用。
    void encode(ceph::buffer::list &bl) const;
    // 读取模块记录，兼容没有配置定义的旧格式。
    void decode(ceph::buffer::list::const_iterator &bl);

    // 监视器比较信标中的模块列表时，忽略错误文本和选项定义的变化。
    bool operator==(const ModuleInfo &rhs) const
    {
      // 同名模块的可运行性发生变化时也要更新清单。
      return (name == rhs.name) && (can_run == rhs.can_run);
    }

    void dump(ceph::Formatter *f) const ;
    static std::list<ModuleInfo> generate_test_instances();
  };

  // 每个候补实例独立报告能力，晋升时监视器将它的清单转给主实例。
  class StandbyInfo
  {
  public:
    // 监视器分配的全局实例号，也是候补表的键。
    uint64_t gid = 0;
    // 守护进程名可在重启后复用，不能单凭它认定是同一实例。
    std::string name;
    // 保留该候补自身的模块清单，供启用前逐台检查。
    std::vector<ModuleInfo> available_modules;
    // 候补通告的管理器特性位，晋升时一并复制到主实例记录。
    uint64_t mgr_features = 0;

    // 从一次通告复制身份、模块清单和特性，记录不依赖消息的寿命。
    StandbyInfo(uint64_t gid_, const std::string &name_,
                const std::vector<ModuleInfo>& am,
		uint64_t feat)
      : gid(gid_), name(name_), available_modules(am),
	mgr_features(feat)
    {}

    // 为解码预留空记录，旧格式未携带的特性初值为零。
    StandbyInfo() {}

    // 同时写出旧读端需要的模块名集合和新读端使用的完整清单。
    void encode(ceph::buffer::list& bl) const;
    // 按候补记录自身的版本恢复身份和可用的能力信息。
    void decode(ceph::buffer::list::const_iterator& p);
    void dump(ceph::Formatter *f) const;
    static std::list<StandbyInfo> generate_test_instances();

    // 只判断这台候补是否报告过该模块名，不检查自检结果。
    bool have_module(const std::string &module_name) const;
  };

  // MgrMap 的版本号，监视器从已提交快照复制出待提案副本后递增。
  epoch_t epoch = 0;
  // 上次移除主实例时封禁地址所需的 OSDMap 版本，新主启动时等待它生效。
  epoch_t last_failure_osd_epoch = 0;


  // 置位时监视器禁止从信标指定新主或晋升候补。
  static const uint64_t FLAG_DOWN = (1<<0);
  // 映射级控制位，初值为零时没有设置停用标志。
  uint64_t flags = 0;

  /// global_id of the ceph-mgr instance selected as a leader
  // 零表示尚无主实例，非零时仍需另查服务是否就绪。
  uint64_t active_gid = 0;
  /// server address reported by the leader once it is active
  // 主实例上报的服务地址向量，候补刚晋升时会清空。
  entity_addrvec_t active_addrs;
  /// whether the nominated leader is active (i.e. has initialized its server)
  // 主实例完成初始化后通过信标报告就绪，客户端据此决定是否连接。
  bool available = false;
  /// the name (foo in mgr.<foo>) of the active daemon
  // 记录 mgr. 后的名称，同名重启由全局实例号区分。
  std::string active_name;
  /// when the active mgr became active, or we lost the active mgr
  // 记录选主或失去主实例时的时钟时间，旧格式缺失时置零。
  utime_t active_change;
  /// features
  // 主实例声明的管理器能力位，与编码时协商的连接特性分开保存。
  uint64_t active_mgr_features = 0;

  // 按名称保留主实例使用的多组 RADOS 客户端地址，失去主实例时逐组封禁。
  std::multimap<std::string, entity_addrvec_t> clients; // for blocklist

  // 按全局实例号维护候补，晋升后从此表移除。
  std::map<uint64_t, StandbyInfo> standbys;

  // Modules which are enabled
  // 显式启用的模块名，常驻模块另按发行版选取。
  std::set<std::string> modules;

  // Modules which should always be enabled. A manager daemon will enable
  // modules from the union of this set and the `modules` set above, latest
  // active version.
  // 以 Ceph 发行版编号为键，读取方按自身版本选择常驻集合。
  std::map<uint32_t, std::set<std::string>> always_on_modules;

  // Modules which are always-on but have been force-disabled by user.
  // 记录用户强制停用的常驻模块，模块注册表启动时另行检查。
  std::set<std::string> force_disabled_modules;

  // Modules which are reported to exist
  // 主实例上报的模块清单，包含自检失败的条目。
  std::vector<ModuleInfo> available_modules;

  // Map of module name to URI, indicating services exposed by
  // running modules on the active mgr daemon.
  // 按模块名查找主实例通告的服务 URI，和管理器自身的连接地址分开。
  std::map<std::string, std::string> services;

  // 默认快照从零版本、无主且未就绪的状态开始。
  MgrMap() noexcept;
  // 快照自行管理所含容器，销毁时一并释放。
  ~MgrMap() noexcept;

  // 构造定向发给误认为自己仍是主实例的守护进程的空映射。
  static MgrMap create_null_mgrmap();

  // 订阅检查用此版本判断是否已达到请求的起始版本。
  epoch_t get_epoch() const { return epoch; }
  // 返回新主等待封禁生效所需的 OSDMap 版本。
  epoch_t get_last_failure_osd_epoch() const { return last_failure_osd_epoch; }
  // 借用当前快照的主实例地址，调用方仍需检查就绪状态。
  const entity_addrvec_t& get_active_addrs() const { return active_addrs; }
  // 守护进程将此值与自己的全局实例号比较以判断角色。
  uint64_t get_active_gid() const { return active_gid; }
  // 返回映射中已记录的就绪状态，不主动探测连接。
  bool get_available() const { return available; }
  // 借用当前主实例名称，无主时通常为空。
  const std::string &get_active_name() const { return active_name; }
  // 返回最近一次主角色变动的时间点，零值表示没有时间记录。
  const utime_t& get_active_change() const { return active_change; }
  // 只统计候补表中的实例，不含已选出的主实例。
  int get_num_standby() const { return standbys.size(); }

  // 要求主清单和每台候补的清单都有该模块名。
  bool all_support_module(const std::string& module);

  // 仅查询主清单中是否有同名记录。
  bool have_module(const std::string &module_name) const;
  // 返回主清单中的借用指针，未找到时返回空指针。
  const ModuleInfo *get_module_info(const std::string &module_name) const;

  // 调用者须提供可写的错误字符串，主清单缺项时抛出逻辑异常。
  bool can_run_module(const std::string &module_name, std::string *error) const;

  // 只查显式启用集合，不能据此排除常驻模块。
  bool module_enabled(const std::string& module_name) const
  {
    return modules.find(module_name) != modules.end();
  }

  // 主清单或任一候补报告过模块名即满足条件。
  bool any_supports_module(const std::string& module) const {
    // 主清单命中即可结束，无需再查候补。
    if (have_module(module)) {
      return true;
    }
    // 主清单未命中时逐台检查候补自身的清单。
    for (auto& p : standbys) {
      // 首个同名条目足以确认至少有一台报告过该模块。
      if (p.second.have_module(module)) {
        return true;
      }
    }
    // 所有清单均未命中，也包括没有候补且主清单缺项的情形。
    return false;
  }

  // 直接比较守护进程名，不要求实例号或就绪状态匹配。
  bool have_name(const std::string& name) const {
    // 无主时主名称可为空，空字符串也可能在这里命中。
    if (active_name == name) {
      return true;
    }
    // 主名称不同再按候补记录中的名称逐一比较。
    for (auto& p : standbys) {
      // 即使表以实例号为键，名称查询命中任一候补即可返回。
      if (p.second.name == name) {
	return true;
      }
    }
    // 主名称和全部候补名称都不匹配。
    return false;
  }

  // 收集非空主名称及所有候补名称，按名称去重。
  std::set<std::string> get_all_names() const;
  // 按本地发行版选取常驻集合，未扣除强制停用项。
  std::set<std::string> get_always_on_modules() const;

  // 按仲裁组或消息连接的特性选择整张快照的传输格式。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 原地按结构版本解码，输入异常时不保证恢复到调用前的状态。
  void decode(ceph::buffer::list::const_iterator& p);

  void dump(ceph::Formatter *f) const;

  static std::list<MgrMap> generate_test_instances();
  void print_summary(ceph::Formatter *f, std::ostream *ss) const;

  friend std::ostream& operator<<(std::ostream& out, const MgrMap& m);
  friend std::ostream& operator<<(std::ostream& out, const std::vector<ModuleInfo>& mi);
};

WRITE_CLASS_ENCODER_FEATURES(MgrMap)
WRITE_CLASS_ENCODER(MgrMap::StandbyInfo)
WRITE_CLASS_ENCODER(MgrMap::ModuleInfo);
WRITE_CLASS_ENCODER(MgrMap::ModuleOption);

#endif

