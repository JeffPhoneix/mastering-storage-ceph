// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 * OSDCaps: Hold the capabilities associated with a single authenticated
 * user key. These are specified by text strings of the form
 * "allow r" (which allows reading anything on the OSD)
 *  "allow rwx pool foo" (which allows full access to listed pools)
 * "allow *" (which allows full access to EVERYTHING)
 *
 * The full grammar is documented in the parser in OSDCap.cc.
 *
 * The OSD assumes that anyone with * caps is an admin and has full
 * message permissions. This means that only the monitor and the OSDs
 * should get *
 */

#ifndef CEPH_OSDCAP_H
#define CEPH_OSDCAP_H

#include <ostream>
using std::ostream;

#include <list>
#include <vector>
#include <boost/optional.hpp>
#include <boost/fusion/include/adapt_struct.hpp>

#include "include/types.h"
#include "osd/osd_op_util.h"


// 普通读需求由读位满足，对象类读取另有权限位。
static const __u8 OSD_CAP_R     = (1 << 1);      // read
// 普通写需求不能用类写权限代替。
static const __u8 OSD_CAP_W     = (1 << 2);      // write
// 允许列表内的读类方法需要此位。
static const __u8 OSD_CAP_CLS_R = (1 << 3);      // class read
// 允许列表内的写类方法需要此位。
static const __u8 OSD_CAP_CLS_W = (1 << 4);      // class write
// 执行权限同时包含类读和类写，不包含普通读写。
static const __u8 OSD_CAP_X     = (OSD_CAP_CLS_R | OSD_CAP_CLS_W); // execute
// 星号使用完整字节，显式列出读写执行也达不到此值。
static const __u8 OSD_CAP_ANY   = 0xff;          // *

// 封装授权位，使语法解析可按数值组合权限。
struct osd_rwxa_t {
  // 零值表示没有普通权限位，仍可能另有具名类方法授权。
  __u8 val;

  // 默认从空掩码开始，也接受解析器给出的权限组合。
  // cppcheck-suppress noExplicitConstructor
  osd_rwxa_t(__u8 v = 0) : val(v) {}
  // 赋值替换整组权限位，不合并旧值。
  osd_rwxa_t& operator=(__u8 v) {
    val = v;
    return *this;
  }
  // 允许匹配逻辑直接按位检查所需权限。
  operator __u8() const {
    return val;
  }
};

ostream& operator<<(ostream& out, const osd_rwxa_t& p);

// 一项授权指定权限位，或点名允许的对象类和方法。
struct OSDCapSpec {
  // 普通读写和通用类权限共用此掩码。
  osd_rwxa_t allow;
  // 非空时可直接按类名匹配调用。
  std::string class_name;
  // 省略方法名时该类的所有方法都可按名称匹配。
  std::string method_name;

  // 缺省规则不授予任何权限位。
  OSDCapSpec() : allow(0) {}
  // 从语法解析或预设规则取得权限掩码。
  explicit OSDCapSpec(osd_rwxa_t v) : allow(v) {}
  // 具名授权不附带普通读写权限。
  OSDCapSpec(std::string class_name, std::string method_name)
    : allow(0), class_name(std::move(class_name)),
      method_name(std::move(method_name)) {}

  // 这里只检查权限是否为星号，资源和来源范围由外层处理。
  bool allow_all() const {
    return allow == OSD_CAP_ANY;
  }
};

ostream& operator<<(ostream& out, const OSDCapSpec& s);

// 保存池和命名空间两层限制，显式空命名空间具有独立含义。
struct OSDCapPoolNamespace {
  // 空池名表示不限定池。
  std::string pool_name;
  // 未指定可跨命名空间，指定空串时只匹配默认命名空间。
  boost::optional<std::string> nspace = boost::none;

  // 缺省构造使两层范围均不受限。
  OSDCapPoolNamespace() {
  }
  // 保留命名空间是否出现，避免把默认命名空间扩大到所有空间。
  OSDCapPoolNamespace(const std::string& pool_name,
                      const boost::optional<std::string>& nspace = boost::none)
    : pool_name(pool_name), nspace(nspace) {
  }

  // 先核对池名，再按精确名称或末尾星号前缀匹配命名空间。
  bool is_match(const std::string& pn, const std::string& ns) const;
  // 只有未指定池也未指定命名空间才算无范围限制。
  bool is_match_all() const;
};

ostream& operator<<(ostream& out, const OSDCapPoolNamespace& pns);

// 以池的应用元数据约束授权，允许键和值分别使用通配符。
struct OSDCapPoolTag {
  // 外层按应用名索引，内层保存该应用的元数据键值对。
  typedef std::map<std::string, std::map<std::string, std::string> > app_map_t;
  // 空应用名表示该项不要求池带有特定应用。
  std::string application;
  // 键为星号时可在该应用所有键中寻找指定值。
  std::string key;
  // 值为星号时不限制匹配键对应的内容。
  std::string value;

  // 默认标签不筛选池。
  OSDCapPoolTag () {}
  // 固定应用及键值条件，供匹配和预设规则展开使用。
  OSDCapPoolTag(const std::string& application, const std::string& key,
		const std::string& value) :
    application(application), key(key), value(value) {}

  // 在请求所属池的应用表内查找符合条件的条目。
  bool is_match(const app_map_t& app_map) const;
  // 即使键值都通配，指定应用仍会限制池的范围。
  bool is_match_all() const;
};
// adapt for parsing with boost::spirit::qi in OSDCapParser
BOOST_FUSION_ADAPT_STRUCT(OSDCapPoolTag,
			  (std::string, application)
			  (std::string, key)
			  (std::string, value))

ostream& operator<<(ostream& out, const OSDCapPoolTag& pt);

// 同一规则的池、命名空间、应用标签和前缀限制必须同时满足。
struct OSDCapMatch {
  // 授权检查直接使用池中按应用组织的元数据。
  typedef std::map<std::string, std::map<std::string, std::string> > app_map_t;
  // 保存目标池名称与可选命名空间。
  OSDCapPoolNamespace pool_namespace;
  // 保存独立于池名的应用筛选条件。
  OSDCapPoolTag pool_tag;
  // PG 优先传入定位键，定位键为空才对对象名检查前缀。
  std::string object_prefix;

  // 默认范围允许任意池、命名空间及对象。
  OSDCapMatch() {}
  // 只依赖应用标签筛选池。
  explicit OSDCapMatch(const OSDCapPoolTag& pt) : pool_tag(pt) {}
  // 仅保留传入的池与命名空间限制。
  explicit OSDCapMatch(const OSDCapPoolNamespace& pns) : pool_namespace(pns) {}
  // 在既有范围中进一步限定对象前缀。
  OSDCapMatch(const OSDCapPoolNamespace& pns, const std::string& pre)
    : pool_namespace(pns), object_prefix(pre) {}
  // 未给命名空间时，前缀对该池的所有命名空间生效。
  OSDCapMatch(const std::string& pl, const std::string& pre)
    : pool_namespace(pl), object_prefix(pre) {}
  // 显式传入空命名空间可把前缀限制在默认空间。
  OSDCapMatch(const std::string& pl, const std::string& ns,
              const std::string& pre)
    : pool_namespace(pl, ns), object_prefix(pre) {}
  // 首个参数仅区分构造形式，实际条件由应用、键和值组成。
  OSDCapMatch(const std::string& dummy, const std::string& app,
	      const std::string& key, const std::string& val)
    : pool_tag(app, key, val) {}
  // 指定命名空间和应用标签，池名保持不限。
  OSDCapMatch(const std::string& ns, const OSDCapPoolTag& pt)
    : pool_namespace("", ns), pool_tag(pt) {}
  // 展开预设授权时可以同时限制池范围和应用标签。
  OSDCapMatch(const OSDCapPoolNamespace& pns, const OSDCapPoolTag& pt)
    : pool_namespace(pns), pool_tag(pt) {}

  /**
   * check if given request parameters match our constraints
   *
   * @param pool_name pool name
   * @param nspace_name namespace name
   * @param object object name
   * @return true if we match, false otherwise
   */
  // 调用方提供池元数据与用于前缀判断的键，任一约束失败即不匹配。
  bool is_match(const std::string& pool_name, const std::string& nspace_name,
                const app_map_t& app_map,
		const std::string& object) const;
  // 判断是否完全没有资源限制，不涉及权限位和网段。
  bool is_match_all() const;
};

ostream& operator<<(ostream& out, const OSDCapMatch& m);


// 预设授权保留名称和作用范围，构造授权项时再展开。
struct OSDCapProfile {
  // 名称决定生成哪些具体授权，空名表示未使用预设。
  std::string name;
  // 传给具体规则的池范围，部分预设另有独立的元数据规则。
  OSDCapPoolNamespace pool_namespace;

  // 默认空名让普通授权走直接匹配路径。
  OSDCapProfile() {
  }
  // 将预设名称和解析得到的可选范围一同保存。
  OSDCapProfile(const std::string& name,
                const std::string& pool_name,
                const boost::optional<std::string>& nspace = boost::none)
    : name(name), pool_namespace(pool_name, nspace) {
  }

  // 非空仅表示选择预设分支，未知名称也可能没有任何展开项。
  inline bool is_valid() const {
    return !name.empty();
  }
};

ostream& operator<<(ostream& out, const OSDCapProfile& m);

// 一条授权先检查来源网络，再判断直接规则或展开后的子规则。
struct OSDCapGrant {
  // 直接授权适用的资源范围。
  OSDCapMatch match;
  // 范围匹配后用于核对请求的权限内容。
  OSDCapSpec spec;
  // 非空名称让检查转向预先展开的规则列表。
  OSDCapProfile profile;
  // 保留原始网段文本，空串跳过来源限制。
  std::string network;
  // 网络解析成功后用此地址和前缀长度检查对端。
  entity_addr_t network_parsed;
  // 网络前缀长度以位为单位，是否启用限制由网段文本决定。
  unsigned network_prefix = 0;
  // 非空网段解析失败时整条规则不能授权。
  bool network_valid = true;

  // explicit grants that a profile grant expands to; populated as
  // needed by expand_profile() and cached here.
  // 缓存该预设产生的具体授权，检查请求时复用。
  std::list<OSDCapGrant> profile_grants;

  // 缺省条目没有预设名称或普通权限位。
  OSDCapGrant() {}
  // 组合资源条件和权限，网段可省略。
  OSDCapGrant(const OSDCapMatch& m, const OSDCapSpec& s,
	      boost::optional<std::string> n = {})
    : match(m), spec(s) {
    // 只有提供网段才需要解析地址及前缀。
    if (n) {
      set_network(*n);
    }
  }
  // 预设的网络限制保存在外层，先于所有子规则检查。
  explicit OSDCapGrant(const OSDCapProfile& profile,
		       boost::optional<std::string> n = {})
    : profile(profile) {
    // 若指定来源范围，先缓存解析结果供每次请求检查。
    if (n) {
      set_network(*n);
    }
    // 构造时生成子规则，未知名称会留下空列表。
    expand_profile();
  }

  // 同步保存原文、解析地址、前缀长度和解析结果。
  void set_network(const std::string& n);

  // 检查资源与权限是否全放开，此接口不核对来源地址。
  bool allow_all() const;
  // 普通读写须由本条直接规则同时满足，类调用结果可沿用此前命中的下标。
  bool is_capable(const std::string& pool_name, const std::string& ns,
		  const OSDCapPoolTag::app_map_t& application_metadata,
                  const std::string& object, bool op_may_read, bool op_may_write,
                  const std::vector<OpInfo::ClassInfo>& classes,
		  const entity_addr_t& addr,
                  std::vector<bool>* class_allowed) const;

  // 按预设名追加具体规则，调用本身不会清空已有列表。
  void expand_profile();
  // 为监视器合并应用标签授权生成文本，仅覆盖权限位和标签。
  std::string to_string();
};

ostream& operator<<(ostream& out, const OSDCapGrant& g);


// 认证会话持有整组授权，PG 按每个请求的实际访问需求检查。
struct OSDCap {
  // 按解析顺序检查各条授权，首次成功即可停止。
  std::vector<OSDCapGrant> grants;

  // 初始列表为空，逐项授权检查不会命中。
  OSDCap() {}
  // 接管解析器生成的完整授权列表。
  explicit OSDCap(std::vector<OSDCapGrant> g) : grants(std::move(g)) {}

  // 任一规则对资源和权限均无限制即为真，不验证对端网络。
  bool allow_all() const;
  // 以一条无范围限制的星号授权替换现有规则。
  void set_allow_all();
  // 整串解析失败会清空授权，错误输出流可省略。
  bool parse(const std::string& str, ostream *err=NULL);
  // 监视器每次传入一条标签授权，返回是否需要更新。
  bool merge(OSDCap newcap);
  // 将各条标签授权按顺序拼接，供合并后写回。
  std::string to_string();

  /**
   * check if we are capable of something
   *
   * This method actually checks a description of a particular operation against
   * what the capability has specified.  Currently that is just rwx with matches
   * against pool, and object name prefix.
   *
   * @param pool_name name of the pool we are accessing
   * @param ns name of the namespace we are accessing
   * @param object name of the object we are accessing
   * @param op_may_read whether the operation may need to read
   * @param op_may_write whether the operation may need to write
   * @param classes (class-name, rd, wr, allowed-flag) tuples
   * @return true if the operation is allowed, false otherwise
   */
  // 每个请求独立累计类方法命中结果，来源地址由会话提供。
  bool is_capable(const std::string& pool_name, const std::string& ns,
		  const OSDCapPoolTag::app_map_t& application_metadata,
		  const std::string& object, bool op_may_read, bool op_may_write,
		  const std::vector<OpInfo::ClassInfo>& classes,
		  const entity_addr_t& addr) const;
};

inline std::ostream& operator<<(std::ostream& out, const OSDCap& cap) 
{
  return out << "osdcap" << cap.grants;
}

#endif
