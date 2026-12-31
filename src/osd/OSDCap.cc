// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2009-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <boost/config/warning_disable.hpp>
#include <boost/spirit/include/qi.hpp>
#include <boost/phoenix/operator.hpp>
#include <boost/phoenix.hpp>
#include <boost/algorithm/string/predicate.hpp>

#include "OSDCap.h"
#include "common/config.h"
#include "common/debug.h"
#include "include/ipaddr.h"

#define dout_subsys ceph_subsys_osd

#undef dout_prefix
#define dout_prefix *_dout << "OSDCap "

using std::ostream;
using std::string;
using std::vector;

ostream& operator<<(ostream& out, const osd_rwxa_t& p)
{
  if (p == OSD_CAP_ANY)
    return out << "*";

  if (p & OSD_CAP_R)
    out << "r";
  if (p & OSD_CAP_W)
    out << "w";
  if ((p & OSD_CAP_X) == OSD_CAP_X) {
    out << "x";
  } else {
    if (p & OSD_CAP_CLS_R)
      out << " class-read";
    if (p & OSD_CAP_CLS_W)
      out << " class-write";
  }
  return out;
}

ostream& operator<<(ostream& out, const OSDCapSpec& s)
{
  if (s.allow)
    return out << s.allow;
  if (s.class_name.length()) {
    out << "class '" << s.class_name << "'";
    if (!s.method_name.empty()) {
      out << " '" << s.method_name << "'";
    }
  }
  return out;
}

ostream& operator<<(ostream& out, const OSDCapPoolNamespace& pns)
{
  if (!pns.pool_name.empty()) {
    out << "pool " << pns.pool_name << " ";
  }
  if (pns.nspace) {
    out << "namespace ";
    if (pns.nspace->empty()) {
      out << "\"\"";
    } else {
      out << *pns.nspace;
    }
    out << " ";
  }
  return out;
}

ostream& operator<<(ostream &out, const OSDCapPoolTag &pt)
{
  out << "app " << pt.application << " key " << pt.key << " val " << pt.value
      << " ";
  return out;
}

ostream& operator<<(ostream& out, const OSDCapMatch& m)
{
  if (!m.pool_namespace.pool_name.empty() || m.pool_namespace.nspace) {
    out << m.pool_namespace;
  }

  if (!m.pool_tag.application.empty()) {
    out << m.pool_tag;
  }

  if (m.object_prefix.length()) {
    out << "object_prefix " << m.object_prefix << " ";
  }
  return out;
}

ostream& operator<<(ostream& out, const OSDCapProfile& m)
{
  out << "profile " << m.name;
  out << m.pool_namespace;
  return out;
}

// 池名和命名空间是同一条规则的两道限制，先排除不相关的池。
bool OSDCapPoolNamespace::is_match(const std::string& pn,
                                   const std::string& ns) const
{
  // 空池名允许继续检查任意池的命名空间。
  if (!pool_name.empty()) {
    // 指定池名时要求完整相等，后面的通配符只作用于命名空间。
    if (pool_name != pn) {
      return false;
    }
  }
  // 未指定命名空间时跳过此层，显式空串仍进入比较。
  if (nspace) {
    // 末尾星号只保留它之前的前缀，单独一个星号对应空前缀。
    if (!nspace->empty() && nspace->back() == '*' &&
	boost::starts_with(ns, nspace->substr(0, nspace->length() - 1))) {
      return true;
    }

    // 其余情况按完整字符串比较，空串仅匹配默认命名空间。
    if (*nspace != ns) {
      return false;
    }
  }
  return true;
}

// 判断规则是否根本没有声明池或命名空间约束。
bool OSDCapPoolNamespace::is_match_all() const
{
  // 指定池名就不能覆盖任意池。
  if (!pool_name.empty())
    return false;
  // 即使给出能匹配所有名称的星号，此处也视为已声明条件。
  if (nspace)
    return false;
  return true;
}

// 在指定应用的元数据内匹配键值，通配符不能跨应用查找。
bool OSDCapPoolTag::is_match(const app_map_t& app_map) const
{
  // 无应用限制时无需读取池的标签表。
  if (application.empty()) {
    return true;
  }
  // 先按应用名锁定本次允许检查的键值集合。
  auto kv_map = app_map.find(application);
  // 应用缺失时，键和值均通配也不能通过。
  if (kv_map == app_map.end()) {
    return false;
  }
  // 双通配只要求应用存在，允许其元数据集合为空。
  if (!key.compare("*") && !value.compare("*")) {
    return true;
  }
  // 只通配键时，任意一个键对应指定值即可。
  if (!key.compare("*")) {
    // 遍历该应用的条目，命中首个相等的值即结束。
    for (auto it : kv_map->second) {
      if (it.second == value) {
	return true;
      }
    }
    // 所有键都不含目标值，当前标签条件失败。
    return false;
  }
  // 指定键时直接查表，不能用其他键下的相同值代替。
  auto kv_val = kv_map->second.find(key);
  // 缺键时即使值允许通配也不匹配。
  if (kv_val == kv_map->second.end()) {
    return false;
  }
  // 已确认键存在，此时值通配即可放行。
  if (!value.compare("*")) {
    return true;
  }
  // 两者均指定时要求该键的值完全一致。
  return kv_val->second == value;
}

// 应用名本身就是约束，不能只看键值是否通配。
bool OSDCapPoolTag::is_match_all() const {
  return application.empty();
}

// 按范围逐层筛选，只有全部满足才进入权限位检查。
bool OSDCapMatch::is_match(const string& pn, const string& ns,
			   const OSDCapPoolTag::app_map_t& app_map,
			   const string& object) const
{
  // 池或命名空间不符就无需再查应用元数据。
  if (!pool_namespace.is_match(pn, ns)) {
    return false;
  // 同时指定标签时还必须满足池的应用条件。
  } else if (!pool_tag.is_match(app_map)) {
    return false;
  }

  // 非空前缀作用于调用方选定的定位键或对象名。
  if (object_prefix.length()) {
    // 只接受从首字节开始的匹配，中间出现或完全找不到都失败。
    if (object.find(object_prefix) != 0)
      return false;
  }
  return true;
}

// 检查所有资源维度是否均未设限，供星号授权判断使用。
bool OSDCapMatch::is_match_all() const
{
// 池名或命名空间任一受限就排除全范围授权。
if (!pool_namespace.is_match_all()) {
    return false;
  // 指定应用会排除没有该应用的池。
  } else if (!pool_tag.is_match_all()) {
    return false;
  }

  // 指定前缀会排除同池内的其他对象。
  if (object_prefix.length()) {
    return false;
  }
  return true;
}

ostream& operator<<(ostream& out, const OSDCapGrant& g)
{
  out << "grant(";
  if (g.profile.is_valid()) {
    out << g.profile << " [";
    for (auto it = g.profile_grants.cbegin();
         it != g.profile_grants.cend(); ++it) {
      if (it != g.profile_grants.cbegin()) {
        out << ",";
      }
      out << *it;
    }
    out << "]";
  } else {
    out << g.match << g.spec;
  }
  if (g.network.size()) {
    out << " network " << g.network;
  }
  out << ")";
  return out;
}

// 解析一次网段，保留失败状态供每次授权检查拒绝该规则。
void OSDCapGrant::set_network(const string& n)
{
  // 原始文本用于区分省略网段和提供了无效网段。
  network = n;
  // 缓存地址和以位计的前缀长度，只有解析成功才能使用。
  network_valid = ::parse_network(n.c_str(), &network_parsed, &network_prefix);
}

// 判断是否存在覆盖所有资源的星号权限，这里没有请求地址可供检查。
bool OSDCapGrant::allow_all() const
{
  // 预设本身没有直接权限，递归检查展开后的各项。
  if (profile.is_valid()) {
    // 任一子项全放开即可，空列表返回假。
    return std::any_of(profile_grants.cbegin(), profile_grants.cend(),
                       [](const OSDCapGrant& grant) {
        return grant.allow_all();
      });
  }

  // 限定池的星号权限和无限定的普通读写权限都不满足。
  return (match.is_match_all() && spec.allow_all());
}

// 对一条授权核对来源、资源和操作需求，类调用命中结果可跨规则保留。
bool OSDCapGrant::is_capable(
  const string& pool_name,
  const string& ns,
  const OSDCapPoolTag::app_map_t& application_metadata,
  const string& object,
  bool op_may_read,
  bool op_may_write,
  const std::vector<OpInfo::ClassInfo>& classes,
  const entity_addr_t& addr,
  std::vector<bool>* class_allowed) const
{
  // 每次检查从零开始，普通读写位不会从上一条授权继承。
  osd_rwxa_t allow = 0;

  // 非空网段必须解析有效且包含会话的对端地址，否则跳过整个授权项。
  if (network.size() &&
      (!network_valid ||
       !network_contains(network_parsed,
			 network_prefix,
			 addr))) {
    return false;
  }

  // 预设的外层网段已通过，接下来按具体子规则逐条尝试。
  if (profile.is_valid()) {
    // 子规则共用同一份类调用结果，首个完整通过的子规则终止查找。
    return std::any_of(profile_grants.cbegin(), profile_grants.cend(),
                       [&](const OSDCapGrant& grant) {
			   return grant.is_capable(pool_name, ns,
						   application_metadata,
						   object, op_may_read,
						   op_may_write, classes, addr,
						   class_allowed);
		       });
  } else {
    // 直接规则先匹配池、命名空间、应用元数据及对象前缀。
    if (match.is_match(pool_name, ns, application_metadata, object)) {
      // 仅将当前规则的权限位用于本次普通读写检查。
      allow = allow | spec.allow;
      // 请求同时需要读写时，缺任一位即失败，也不会贡献类方法命中。
      if ((op_may_read && !(allow & OSD_CAP_R)) ||
          (op_may_write && !(allow & OSD_CAP_W))) {
        return false;
      }
      // 只有包含对象类调用的复合请求才需要逐项检查。
      if (!classes.empty()) {
        // check 'allow *'
        // 星号权限已覆盖所有类方法，无须再查询类允许列表。
        if (spec.allow_all()) {
          return true;
        }

        // compare this grant to each class in the operation
        // 每个下标对应一次方法调用，同一类的不同方法分别判断。
        for (size_t i = 0; i < classes.size(); ++i) {
          // check 'allow class foo [method_name]'
          // 具名授权先匹配类，方法名留空时接受该类的任意方法。
          if (!spec.class_name.empty() &&
              classes[i].class_name == spec.class_name &&
              (spec.method_name.empty() ||
               classes[i].method_name == spec.method_name)) {
            // 直接点名的调用已经获准，不再要求通用类权限。
            (*class_allowed)[i] = true;
            continue;
          }
          // check 'allow x | class-{rw}': must be on allow list
          // 通用类权限只覆盖允许列表内的类，跳过时保留此前规则的结果。
          if (!classes[i].allowed) {
            continue;
          }
          // 方法声明的类读写需求必须在本条规则内同时满足。
          if ((classes[i].read && !(allow & OSD_CAP_CLS_R)) ||
              (classes[i].write && !(allow & OSD_CAP_CLS_W))) {
            continue;
          }
          // 当前调用满足通用权限，记入跨规则共用的结果。
          (*class_allowed)[i] = true;
        }
        // 尚有调用未获授权就让外层继续尝试，已经置真的位置不会回滚。
        if (!std::all_of(class_allowed->cbegin(), class_allowed->cend(),
              [](bool v) { return v; })) {
          return false;
        }
      }
      // 资源和全部操作要求均已通过，外层无需再查其他授权。
      return true;
    }
  }
  // 资源不匹配时不改变此前累计的类调用结果。
  return false;
}

// 将已知预设展开成具体规则，未识别的名称不会获得默认权限。
void OSDCapGrant::expand_profile()
{
  // 只读预设在指定池范围内只授予普通读取。
  if (profile.name == "read-only") {
    // grants READ-ONLY caps to the OSD
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace),
                                OSDCapSpec(osd_rwxa_t(OSD_CAP_R)));
    return;
  }
  // 读写预设不额外授予对象类执行位。
  if (profile.name == "read-write") {
    // grants READ-WRITE caps to the OSD
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace),
                                OSDCapSpec(osd_rwxa_t(OSD_CAP_R | OSD_CAP_W)));
  }

  // RBD 的辅助元数据和常规数据使用不同的授权范围。
  if (profile.name == "rbd") {
    // RBD read-write grant
    // 空池名且省略命名空间，使信息对象前缀的读取不受预设池范围约束。
    profile_grants.emplace_back(OSDCapMatch(string(), "rbd_info"),
                                OSDCapSpec(osd_rwxa_t(OSD_CAP_R)));
    // 子镜像索引前缀仅获得通用类读位。
    profile_grants.emplace_back(OSDCapMatch(string(), "rbd_children"),
                                OSDCapSpec(osd_rwxa_t(OSD_CAP_CLS_R)));
    // 镜像复制元数据前缀也只获得通用类读位。
    profile_grants.emplace_back(OSDCapMatch(string(), "rbd_mirroring"),
                                OSDCapSpec(osd_rwxa_t(OSD_CAP_CLS_R)));
    // 在指定池的默认命名空间额外允许列举信息对象的元数据。
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace.pool_name,
                                            "", "rbd_info"),
                                OSDCapSpec("rbd", "metadata_list"));
    // 常规读写与类执行权限才按预设的池和命名空间一起限制。
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace),
                                OSDCapSpec(osd_rwxa_t(OSD_CAP_R |
                                                      OSD_CAP_W |
                                                      OSD_CAP_X)));
  }
  // 只读 RBD 仍包含针对特定头对象方法的具名例外。
  if (profile.name == "rbd-read-only") {
    // RBD read-only grant
    // 信息对象的元数据列举固定使用默认命名空间。
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace.pool_name,
                                            "", "rbd_info"),
                                OSDCapSpec("rbd", "metadata_list"));
    // 预设范围内的通用权限仅含普通读和类读。
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace),
                                OSDCapSpec(osd_rwxa_t(OSD_CAP_R |
                                                      OSD_CAP_CLS_R)));
    // 仅对头对象前缀额外开放挂接子镜像的方法。
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace,
                                            "rbd_header."),
                                OSDCapSpec("rbd", "child_attach"));
    // 解除子镜像挂接也单独点名，不扩大为通用类写权限。
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace,
                                            "rbd_header."),
                                OSDCapSpec("rbd", "child_detach"));
  }
  // 网关预设要求池范围与网关应用标签同时匹配。
  if (profile.name == "rgw") {
    // rwx on pools tagged with the rgw application, like 'allow rwx tag rgw *=*'
    // 键值双通配使规则只要求存在该应用，不要求特定元数据。
    profile_grants.emplace_back(OSDCapMatch(profile.pool_namespace,
                                            OSDCapPoolTag("rgw", "*", "*")),
                                OSDCapSpec(osd_rwxa_t(OSD_CAP_R |
                                                      OSD_CAP_W |
                                                      OSD_CAP_X)));
  }
}

// 在整组规则中寻找单独就能覆盖所有资源的星号授权。
bool OSDCap::allow_all() const
{
  // 按规则检查，多个局部授权不会在这里拼成全权。
  for (auto &grant : grants) {
    if (grant.allow_all()) {
      return true;
    }
  }
  // 列表为空或所有规则都受限时返回假。
  return false;
}

// 认证结果明确授予全部权限时重建会话授权。
void OSDCap::set_allow_all()
{
  // 先移除旧范围和网段，避免残留无关规则。
  grants.clear();
  // 空匹配条件配合完整星号掩码，构成一条全范围授权。
  grants.push_back(OSDCapGrant(OSDCapMatch(), OSDCapSpec(OSD_CAP_ANY)));
}

// PG 对一次请求检查整组会话授权，结果只在本次调用内共享。
bool OSDCap::is_capable(const string& pool_name, const string& ns,
			const OSDCapPoolTag::app_map_t& application_metadata,
			const string& object,
                        bool op_may_read, bool op_may_write,
			const std::vector<OpInfo::ClassInfo>& classes,
			const entity_addr_t& addr) const
{
  // 按方法调用次数分配命中位，初始没有任何一次获准。
  std::vector<bool> class_allowed(classes.size(), false);
  // 按顺序尝试规则，保留前面已满足的类调用位置。
  for (auto &grant : grants) {
    // 将本次普通读写需求、对端地址和同一份类调用结果一起传入。
    if (grant.is_capable(pool_name, ns, application_metadata,
			 object, op_may_read, op_may_write, classes, addr,
			 &class_allowed)) {
      // 任一规则确认全部需求后立即放行。
      return true;
    }
  }
  // 没有规则使检查完整通过，PG 对客户端操作回复权限错误。
  return false;
}


// grammar
namespace qi = boost::spirit::qi;
namespace ascii = boost::spirit::ascii;
namespace phoenix = boost::phoenix;

// 语法以整组授权为结果，逐层把文本属性构造成匹配条件和授权项。
template <typename Iterator>
struct OSDCapParser : qi::grammar<Iterator, OSDCap()>
{
  // 从授权列表开始解析，内部各规则显式处理分隔空白。
  OSDCapParser() : OSDCapParser::base_type(osdcap)
  {
    using qi::char_;
    using qi::int_;
    using qi::lexeme;
    using qi::alnum;
    using qi::_val;
    using qi::_1;
    using qi::_2;
    using qi::_3;
    using qi::eps;
    using qi::lit;

    // 普通引号字符串至少含一个字符，起止引号必须同类。
    quoted_string %=
      lexeme['"' >> +(char_ - '"') >> '"'] | 
      lexeme['\'' >> +(char_ - '\'') >> '\''];
    // 命名空间使用允许空内容的版本，以表达默认命名空间。
    equoted_string %=
      lexeme['"' >> *(char_ - '"') >> '"'] |
      lexeme['\'' >> *(char_ - '\'') >> '\''];
    // 无引号名称只接受此处列出的字符，星号另由专门规则处理。
    unquoted_word %= +char_("a-zA-Z0-9_./-");
    // 池名、类名等普通字段不能用空引号代替。
    str %= quoted_string | unquoted_word;
    // 命名空间既允许空引号也接受普通单词。
    estr %= equoted_string | unquoted_word;
    // 这里只筛选网段候选字符，地址和前缀还需单独解析。
    network_str %= +char_("/.:a-fA-F0-9][");

    // 要求字段之间至少出现一个空白字符。
    spaces = +ascii::space;

    // 将星号和单词形式统一成同一通配值。
    wildcard = (lit('*') | lit("all")) [_val = "*"];

    // 省略池条件时产生空池名，显式池名可用等号或空白引入。
    pool_name %= -(spaces >> lit("pool") >> (lit('=') | spaces) >> str);
    // 保留可选的尾部星号供命名空间按前缀匹配。
    nspace %= (spaces >> lit("namespace")
	       >> (lit('=') | spaces)
	       >> estr >> -char_('*'));

    // match := [pool[=]<poolname>] [namespace[=]<namespace>] [object_prefix <prefix>]
    // 前缀条件可以省略，出现时必须提供非空名称。
    object_prefix %= -(spaces >> lit("object_prefix") >> spaces >> str);
    // 应用名后接键值条件，两侧可各自使用通配符。
    pooltag %= (spaces >> lit("tag")
		>> spaces >> str // application
		>> spaces >> (wildcard | str) // key
		>> -spaces >> lit('=') >> -spaces >> (wildcard | str)); // value

    // 先尝试标签形式，再解析可省略池名和前缀的范围形式。
    match = (
      pooltag                                 [_val = phoenix::construct<OSDCapMatch>(_1)] |
      // 标签可与命名空间并用，构造时保留两项约束。
      (nspace >> pooltag)                     [_val = phoenix::construct<OSDCapMatch>(_1, _2)] |
      // 单独处理显式命名空间，避免把空串当成未指定。
      (pool_name >> nspace >> object_prefix)  [_val = phoenix::construct<OSDCapMatch>(_1, _2, _3)] |
      // 池和前缀均省略时构造无资源限制的匹配条件。
      (pool_name >> object_prefix)            [_val = phoenix::construct<OSDCapMatch>(_1, _2)]
    );

    // rwxa := * | [r][w][x] [class-read] [class-write]
    // 星号直接赋完整掩码，普通组合则先清零再按出现的权限置位。
    rwxa =
      (spaces >> wildcard[_val = OSD_CAP_ANY]) |
      ( eps[_val = 0] >>
	(
	 spaces >>
	 // 按语法顺序组合普通读写和类执行权限。
	 ( lit('r')[_val |= OSD_CAP_R] ||
	   lit('w')[_val |= OSD_CAP_W] ||
	   lit('x')[_val |= OSD_CAP_X] )) ||
	// 还可分别要求类读和类写，不必授予全部执行权限。
	( (spaces >> lit("class-read")[_val |= OSD_CAP_CLS_R]) ||
	  (spaces >> lit("class-write")[_val |= OSD_CAP_CLS_W]) ));

    // capspec := * | rwx | class <name> [<method name>]
    // 具名类授权至少要给出类名。
    class_name %= (spaces >> lit("class") >> spaces >> str);
    // 方法名省略时生成空串，匹配该类所有方法。
    method_name %= -(spaces >> str);
    // 权限位和具名类方法分别构造不同形式的授权内容。
    capspec = (
      (rwxa)                      [_val = phoenix::construct<OSDCapSpec>(_1)] |
      (class_name >> method_name) [_val = phoenix::construct<OSDCapSpec>(_1, _2)]);

    // profile := profile <name> [pool[=]<pool>] [namespace[=]<namespace>]
    // 预设名称在此只做词法解析，具体权限在构造授权时展开。
    profile_name %= (lit("profile") >> (lit('=') | spaces) >> str);
    // 按命名空间是否出现选择构造方式，保留显式默认空间。
    profile = (
      (profile_name >> pool_name >> nspace) [_val = phoenix::construct<OSDCapProfile>(_1, _2, _3)] |
      (profile_name >> pool_name)           [_val = phoenix::construct<OSDCapProfile>(_1, _2)]);

    // grant := allow match capspec
    // 每项允许首尾横向空白，网段条件始终跟在主体之后。
    grant = (*ascii::blank >>
	     // 权限在前时交换解析属性的次序，按范围、权限、网段构造。
	     ((lit("allow") >> capspec >> match >>
	       -(spaces >> lit("network") >> spaces >> network_str))
	       [_val = phoenix::construct<OSDCapGrant>(_2, _1, _3)] |
	      // 范围在前的写法可直接按解析顺序传递。
	      (lit("allow") >> match >> capspec >>
	       -(spaces >> lit("network") >> spaces >> network_str))
	       [_val = phoenix::construct<OSDCapGrant>(_1, _2, _3)] |
              // 预设可单独成项，网段限制作用于整个预设。
              (profile >> -(spaces >> lit("network") >> spaces >> network_str))
	       [_val = phoenix::construct<OSDCapGrant>(_1, _2)]
             ) >> *ascii::blank);
    // osdcap := grant [grant ...]
    // 至少解析一条授权，分号和逗号都可分隔多条。
    grants %= (grant % (lit(';') | lit(',')));
    // 将按原顺序生成的列表交给会话授权对象。
    osdcap = grants  [_val = phoenix::construct<OSDCap>(_1)];
  }
  // 只消费分隔空白，不把它放入名称属性。
  qi::rule<Iterator> spaces;
  // 以无符号数累计本条授权的权限位。
  qi::rule<Iterator, unsigned()> rwxa;
  // 两种引号规则分别对应禁止空串和允许空串的字段。
  qi::rule<Iterator, string()> quoted_string, equoted_string;
  // 保存不含引号的连续名称字符。
  qi::rule<Iterator, string()> unquoted_word;
  // 分开处理普通名称、可空名称和网段文本。
  qi::rule<Iterator, string()> str, estr, network_str;
  // 为权限与标签提供统一的通配表示。
  qi::rule<Iterator, string()> wildcard;
  // 具名授权必需的对象类名。
  qi::rule<Iterator, string()> class_name;
  // 可选方法名进一步缩小类授权范围。
  qi::rule<Iterator, string()> method_name;
  // 将权限掩码或具名方法归并为同一授权规格。
  qi::rule<Iterator, OSDCapSpec()> capspec;
  // 可省略的池限制由空名表达。
  qi::rule<Iterator, string()> pool_name;
  // 命名空间规则由外层决定是否调用，以区分缺省与空值。
  qi::rule<Iterator, string()> nspace;
  // 可选前缀用于限定定位键或对象名。
  qi::rule<Iterator, string()> object_prefix;
  // 标签规则按应用、键、值三项生成条件。
  qi::rule<Iterator, OSDCapPoolTag()> pooltag;
  // 把不同范围写法归并为同一种资源匹配对象。
  qi::rule<Iterator, OSDCapMatch()> match;
  // 预设名决定随后展开的规则集合。
  qi::rule<Iterator, string()> profile_name;
  // 把预设名称与作用范围绑定。
  qi::rule<Iterator, OSDCapProfile()> profile;
  // 单条授权含可选来源网络及直接规则或预设。
  qi::rule<Iterator, OSDCapGrant()> grant;
  // 保持输入顺序，供后续逐条核对。
  qi::rule<Iterator, std::vector<OSDCapGrant>()> grants;
  // 根规则产出可供认证会话使用的完整授权对象。
  qi::rule<Iterator, OSDCap()> osdcap;
};

// 快速认证要求整串授权解析成功，不能沿用局部解析结果。
bool OSDCap::parse(const string& str, ostream *err)
{
  // 为当前输入构造从授权列表开始的语法。
  OSDCapParser<string::const_iterator> g;
  string::const_iterator iter = str.begin();
  string::const_iterator end = str.end();

  // 直接写入当前对象，迭代器停在未消费文本的开头。
  bool r = qi::phrase_parse(iter, end, g, ascii::space, *this);
  // 即使前几条有效，只要尾部仍有未解析内容就判失败。
  if (r && iter == end)
    return true;

  // Make sure no grants are kept after parsing failed!
  // 同时丢弃部分结果和原有授权，避免错误输入留下可用权限。
  grants.clear();

  // 调用方提供错误流时附上停止位置和原文。
  if (err)
    *err << "osd capability parse failed, stopped at '" << std::string(iter, end)
	 << "' of '" << str << "'";

  return false; 
}

// 监视器按应用标签合并一条新授权，返回值表示是否改变已有内容。
bool OSDCap::merge(OSDCap newcap)
{
  // 调用方必须将待合并授权限定为一条。
  ceph_assert(newcap.grants.size() == 1);
  auto ng = newcap.grants[0];

  // 遍历现有授权，遇到首个相同标签就结束处理。
  for (auto& g : grants) {
    /* TODO: check case where cap is "allow rw tag cephfs *". */

    // 只按应用名、键和值识别相同标签，不比较池或来源网络。
    if (g.match.pool_tag.application == ng.match.pool_tag.application and
	g.match.pool_tag.key == ng.match.pool_tag.key and
	g.match.pool_tag.value == ng.match.pool_tag.value) {
      // 权限位未变时返回假，监视器可以保留原始授权文本。
      if (g.spec.allow == ng.spec.allow) {
	// no update required, maintaining idempotency.
	return false;
      } else if (g.spec.allow != ng.spec.allow) {
	// cap for given application is present, let's update it.
	// 用新掩码整体替换旧权限，因此也可以收窄权限。
	g.spec.allow = ng.spec.allow;
	return true;
      }
    }
  }

  // cap for given application is absent, let's add a new cap for it.
  // 没有相同标签时仅从新规则复制标签三元组和权限位。
  grants.push_back(OSDCapGrant(
    OSDCapMatch(OSDCapPoolTag(ng.match.pool_tag.application,
      ng.match.pool_tag.key, ng.match.pool_tag.value)),
    OSDCapSpec(ng.spec.allow)));
  return true;
}

// 生成监视器合并标签授权所用的文本，不保留任意规则的全部字段。
string OSDCapGrant::to_string() {
  string str = "allow ";

  // 按读、写的固定顺序输出普通权限。
  if (spec.allow & OSD_CAP_R)
    str += "r";
  if (spec.allow & OSD_CAP_W)
    str += "w";

  // 两个类权限位齐全才合写为执行权限，单个位保留方向。
  if ((spec.allow & OSD_CAP_X) == OSD_CAP_X)
    str += "x";
  else {
    if (spec.allow & OSD_CAP_CLS_R)
      str += " class-read";
    else if (spec.allow & OSD_CAP_CLS_W)
      str += " class-write";
  }

  // 标签三项全空时省略条件，否则按应用名和键值对写回。
  if (not (match.pool_tag.application.empty() and match.pool_tag.key.empty()
	   and match.pool_tag.value.empty()))
    str += " tag " + match.pool_tag.application + " " + \
	   match.pool_tag.key + "=" + match.pool_tag.value;

  return str;
}

// 监视器合并发生变化后，用此结果更新整组授权字符串。
string OSDCap::to_string()
{
  string str;

  // 依次写出每条规则，仅在相邻两项之间加分隔符。
  for (size_t i = 0; i < grants.size(); ++i) {
    str += grants[i].to_string();
    if (i < grants.size() - 1)
      str += ", ";
  }

  return str;
}
