// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <boost/config/warning_disable.hpp>
#include <boost/spirit/include/qi_uint.hpp>
#include <boost/spirit/include/qi.hpp>
#include <boost/fusion/include/std_pair.hpp>
#include <boost/phoenix.hpp>
#include <boost/fusion/adapted/struct/adapt_struct.hpp>
#include <boost/fusion/include/adapt_struct.hpp>
#include <boost/algorithm/string/predicate.hpp>

#include "MonCap.h"
#include "include/stringify.h"
#include "include/ipaddr.h"
#include "common/debug.h"
#include "common/Formatter.h"

#include <algorithm>
#include <regex>

#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_mon

#undef dout_prefix
#define dout_prefix *_dout << "MonCap "

using std::list;
using std::map;
using std::ostream;
using std::pair;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::Formatter;

// 输出名称时仅字母、数字、连字符和下划线可直接保留在裸词中。
static inline bool is_not_alnum_space(char c)
{
  return !(isalpha(c) || isdigit(c) || (c == '-') || (c == '_'));
}

// 给含空格等特殊字符的服务名、命令名或参数补上双引号。
static std::string maybe_quote_string(const std::string& str)
{
  // 全部字符均可直接输出时保留原串。
  if (find_if(str.begin(), str.end(), is_not_alnum_space) == str.end())
    return str;
  // 这里只包裹两端，不转义内容中的引号。
  return string("\"") + str + string("\"");
}

#define dout_subsys ceph_subsys_mon

// 把掩码输出为通配符或依次排列的操作字母。
ostream& operator<<(ostream& out, const mon_rwxa_t& p)
{ 
  // 先认出通配值，避免按普通位拆成 rwx 后丢失其特殊含义。
  if (p == MON_CAP_ANY)
    return out << "*";

  // 各项独立输出，组合掩码可以同时保留多个字母。
  if (p & MON_CAP_R)
    out << "r";
  if (p & MON_CAP_W)
    out << "w";
  if (p & MON_CAP_X)
    out << "x";
  return out;
}

ostream& operator<<(ostream& out, const StringConstraint& c)
{
  switch (c.match_type) {
  case StringConstraint::MATCH_TYPE_EQUAL:
    return out << "value " << c.value;
  case StringConstraint::MATCH_TYPE_PREFIX:
    return out << "prefix " << c.value;
  case StringConstraint::MATCH_TYPE_REGEX:
    return out << "regex " << c.value;
  default:
    break;
  }
  return out;
}

// 按条目中的作用范围输出规则，此路径没有输出文件系统名称。
ostream& operator<<(ostream& out, const MonCapGrant& m)
{
  out << "allow";
  // 服务名可能需要引号才能保持为一个词。
  if (m.service.length()) {
    out << " service " << maybe_quote_string(m.service);
  }
  // 多词命令名作为一个整体输出，参数条件另列。
  if (m.command.length()) {
    out << " command " << maybe_quote_string(m.command);
    // 没有约束时省略整个 with 子句。
    if (!m.command_args.empty()) {
      out << " with";
      // 按映射键顺序输出每个必需参数及其比较方式。
      for (auto p = m.command_args.begin();
	   p != m.command_args.end();
	   ++p) {
        switch (p->second.match_type) {
        // 等值条件用等号连接，键和值分别决定是否加引号。
        case StringConstraint::MATCH_TYPE_EQUAL:
	  out << " " << maybe_quote_string(p->first) << "="
              << maybe_quote_string(p->second.value);
          break;
        // 前缀比较保留专用关键字，区别于完整值相等。
        case StringConstraint::MATCH_TYPE_PREFIX:
	  out << " " << maybe_quote_string(p->first) << " prefix "
              << maybe_quote_string(p->second.value);
          break;
        // 正则表达式中的特殊字符随模式一起放入引号。
        case StringConstraint::MATCH_TYPE_REGEX:
	  out << " " << maybe_quote_string(p->first) << " regex "
              << maybe_quote_string(p->second.value);
          break;
        default:
          break;
        }
      }
    }
  }
  // 保留角色名，避免输出依赖当前主体的展开结果。
  if (m.profile.length()) {
    out << " profile " << maybe_quote_string(m.profile);
  }
  // 命令和角色通常没有直接掩码，此时跳过操作字母。
  if (m.allow != 0)
    out << " " << m.allow;
  // 网段限制附在条目末尾，沿用原始地址文本。
  if (m.network.size())
    out << " network " << m.network;
  return out;
}


// <magic>
//  fusion lets us easily populate structs via the qi parser.

// 解析器按下面的字段顺序填入条目，缺省的中间字段需用占位属性补齐。
typedef map<string,StringConstraint> kvmap;

BOOST_FUSION_ADAPT_STRUCT(MonCapGrant,
			  (std::string, service)
			  (std::string, profile)
			  (std::string, command)
			  (kvmap, command_args)
			  (mon_rwxa_t, allow)
			  (std::string, network)
                          (std::string, fs_name))

BOOST_FUSION_ADAPT_STRUCT(StringConstraint,
                          (StringConstraint::MatchType, match_type)
			  (std::string, value))

// </magic>

// 把网段文本转为地址和前缀位数，失败只记录在当前条目上。
void MonCapGrant::parse_network()
{
  // 未指定网段也会调用解析器，外层检查仅在文本非空时使用结果。
  network_valid = ::parse_network(network.c_str(), &network_parsed,
				  &network_prefix);
}

// 把角色展开为可逐条匹配的授权，部分角色还会追加主体专属规则。
void MonCapGrant::expand_profile(const EntityName& name) const
{
  // only generate this list once
  // 非空缓存直接复用，包含主体名的规则以首次展开传入的身份为准。
  if (!profile_grants.empty())
    return;

  // 只读角色给出通用读位，不补充认证操作需要的执行位。
  if (profile == "read-only") {
    // grants READ-ONLY caps monitor-wide
    // 'auth' requires MON_CAP_X even for RO, which we do not grant here.
    // 构造不指定服务的读授权后即可结束展开。
    profile_grants.push_back(mon_rwxa_t(MON_CAP_R));
    return;
  }

  // 读写角色同样不提供执行位，仍受通用授权的服务限制。
  if (profile == "read-write") {
    // grants READ-WRITE caps monitor-wide
    // 'auth' requires MON_CAP_X for all operations, which we do not grant.
    // 将读写两位放在同一条规则中。
    profile_grants.push_back(mon_rwxa_t(MON_CAP_R | MON_CAP_W));
    return;
  }

  // 监视器角色在 mon 与 log 服务内各自拥有三种操作位。
  if (profile == "mon") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_ALL));
    profile_grants.push_back(MonCapGrant("log", MON_CAP_ALL));
  }
  // OSD 角色分别声明服务访问和参数受限的配置命令。
  if (profile == "osd") {
    // 对 osd 服务授予全部操作位，对 mon 服务只给读位。
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_ALL));
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    // PG 服务可读写，日志服务只给写位。
    profile_grants.push_back(MonCapGrant("pg", MON_CAP_R | MON_CAP_W));
    profile_grants.push_back(MonCapGrant("log", MON_CAP_W));
    // 用完整参数匹配限定可设置的机械盘和固态盘容量配置名。
    StringConstraint constraint(StringConstraint::MATCH_TYPE_REGEX,
                                string("osd_mclock_max_capacity_iops_(hdd|ssd)"));
    // 约束绑定到本条命令的 name 参数，后续重设局部变量不改变它。
    profile_grants.push_back(MonCapGrant("config set", "name", constraint));
    // 删除配置使用另一组模式，覆盖回填、恢复并发和调度器配置。
    constraint = StringConstraint(StringConstraint::MATCH_TYPE_REGEX,
                                  string("^(osd_max_backfills|") +
                                  string("osd_recovery_max_active(.*)|") +
                                  string("osd_mclock_scheduler_(.*))"));
    // 删除命令单独匹配，设置命令的模式不参与此次判断。
    profile_grants.push_back(MonCapGrant("config rm", "name", constraint));
  }
  // MDS 角色可以操作 mds 服务，读取监视器和 OSD 信息。
  if (profile == "mds") {
    profile_grants.push_back(MonCapGrant("mds", MON_CAP_ALL));
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));
    // This command grant is checked explicitly in MRemoveSnaps handling
    // 通过具体命令补充删除快照权限，不扩大 osd 服务的写权限。
    profile_grants.push_back(MonCapGrant("osd pool rmsnap"));
    // 同时登记现用命令名和旧名，匹配时逐字比较。
    profile_grants.push_back(MonCapGrant("osd blocklist"));
    profile_grants.push_back(MonCapGrant("osd blacklist")); // for compat
    // 日志上报使用服务写位。
    profile_grants.push_back(MonCapGrant("log", MON_CAP_W));
  }
  // 管理器角色按服务列出权限，只有部分服务包含执行位。
  if (profile == "mgr") {
    // 管理器自身服务可读、写和执行。
    profile_grants.push_back(MonCapGrant("mgr", MON_CAP_ALL));
    // 日志与监视器服务各自提供读写位。
    profile_grants.push_back(MonCapGrant("log", MON_CAP_R | MON_CAP_W));
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R | MON_CAP_W));
    // 同时覆盖 mds 与 fs 两种文件系统相关服务名。
    profile_grants.push_back(MonCapGrant("mds", MON_CAP_R | MON_CAP_W));
    profile_grants.push_back(MonCapGrant("fs", MON_CAP_R | MON_CAP_W));
    // 对 osd 服务只列出读写位。
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R | MON_CAP_W));
    // 认证服务额外需要执行位，配置键和配置服务则分别授予读写。
    profile_grants.push_back(MonCapGrant("auth", MON_CAP_R | MON_CAP_W | MON_CAP_X));
    profile_grants.push_back(MonCapGrant("config-key", MON_CAP_R | MON_CAP_W));
    profile_grants.push_back(MonCapGrant("config", MON_CAP_R | MON_CAP_W));
    // cephadm orchestrator provisions new daemon keys and updates caps
    // 为密钥创建、授权更新和移除分别登记命令名。
    profile_grants.push_back(MonCapGrant("auth get-or-create"));
    profile_grants.push_back(MonCapGrant("auth caps"));
    profile_grants.push_back(MonCapGrant("auth rm"));
    // tell commands (this is a bit of a kludge)
    // 仅传入一个字符串会构造命令条目，命中后走命令授权分支。
    profile_grants.push_back(MonCapGrant("smart"));
    // allow the Telemetry module to gather heap and mempool metrics
    profile_grants.push_back(MonCapGrant("heap"));
    profile_grants.push_back(MonCapGrant("dump_mempools"));
    // alow getpoolstats for mgr modules
    // 获取池统计信息只需读取 PG 服务。
    profile_grants.push_back(MonCapGrant("pg", MON_CAP_R));
  }
  // 网关角色把映射读取与建池、调参等具体命令分开授权。
  if (profile == "rgw") {
    // maps
    // 读取监视器和 OSD 映射所需的服务权限。
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));
    // cluster log warnings, sent as the 'log' command
    // 这里匹配名为 log 的命令，不授予整个日志服务写位。
    profile_grants.push_back(MonCapGrant("log"));
    // statfs and pool stats
    // 统计请求通过 PG 服务的读检查。
    profile_grants.push_back(MonCapGrant("pg", MON_CAP_R));
    // pool creation on first write; this command grant is checked
    // explicitly in enforce_pool_op_caps, since MPoolOp carries no
    // command name
    // 允许建池操作显式按命令名查询这条授权。
    profile_grants.push_back(MonCapGrant("osd pool create"));
    // pool tuning on creation
    // 后续 app 约束只附到刚加入的应用启用命令。
    profile_grants.push_back(MonCapGrant("osd pool application enable"));
    // 要求应用名完整等于 rgw。
    profile_grants.back().command_args["app"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "rgw");
    // 调整池参数时，限制的是变量名而非待写入的值。
    StringConstraint constraint(StringConstraint::MATCH_TYPE_REGEX,
        string("pg_autoscale_bias|recovery_priority|bulk"));
    // 把允许的三个名字绑定到 var 参数。
    profile_grants.push_back(MonCapGrant("osd pool set", "var", constraint));
    // ssl certs under the rgw config-key prefix
    // 读取配置键只匹配以网关目录开头的键名。
    constraint = StringConstraint(StringConstraint::MATCH_TYPE_PREFIX,
                                  string("rgw/"));
    profile_grants.push_back(MonCapGrant("config-key get", "key", constraint));
  }
  // 这四种守护进程在各自服务权限之外共用一组私有键命令。
  if (profile == "osd" || profile == "mds" || profile == "mon" ||
      profile == "mgr") {
    // 将主体完整名称夹在路径分隔符之间，按目录边界匹配前缀。
    StringConstraint constraint(StringConstraint::MATCH_TYPE_PREFIX,
                                string("daemon-private/") + stringify(name) +
                                string("/"));
    std::string prefix = string("daemon-private/") + stringify(name) + string("/");
    // 读、写、存在性检查和删除都使用同一个 key 前缀条件。
    profile_grants.push_back(MonCapGrant("config-key get", "key", constraint));
    profile_grants.push_back(MonCapGrant("config-key put", "key", constraint));
    profile_grants.push_back(MonCapGrant("config-key set", "key", constraint));
    profile_grants.push_back(MonCapGrant("config-key exists", "key", constraint));
    profile_grants.push_back(MonCapGrant("config-key delete", "key", constraint));
  }
  // 引导 OSD 时可读取映射，并按命令创建或清除新 OSD。
  if (profile == "bootstrap-osd") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));  // read monmap
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));  // read osdmap
    // 获取监视器映射也以独立命令列出。
    profile_grants.push_back(MonCapGrant("mon getmap"));
    // 登记与撤销新 OSD 分别对应两个命令名。
    profile_grants.push_back(MonCapGrant("osd new"));
    profile_grants.push_back(MonCapGrant("osd purge-new"));
  }
  // 引导 MDS 时先给出映射读取能力，再约束创建身份的请求。
  if (profile == "bootstrap-mds") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));  // read monmap
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));  // read osdmap
    profile_grants.push_back(MonCapGrant("mon getmap"));
    // 之后的条件都加入同一条命令，调用方须同时提供这些参数。
    profile_grants.push_back(MonCapGrant("auth get-or-create"));  // FIXME: this can expose other mds keys
    // 身份名必须以 MDS 类型前缀开头。
    profile_grants.back().command_args["entity"] = StringConstraint(
      StringConstraint::MATCH_TYPE_PREFIX, "mds.");
    // Monitor 会把成对的 caps 参数拆成按子系统命名的字符串。
    profile_grants.back().command_args["caps_mon"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "allow profile mds");
    // OSD 授权须与指定读写执行文本完全一致。
    profile_grants.back().command_args["caps_osd"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "allow rwx");
    // MDS 自身的授权字符串也要独立匹配。
    profile_grants.back().command_args["caps_mds"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "allow");
  }
  // 引导管理器同样读取映射，但创建身份时使用管理器专属条件。
  if (profile == "bootstrap-mgr") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));  // read monmap
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));  // read osdmap
    profile_grants.push_back(MonCapGrant("mon getmap"));
    // 只对获取或创建身份的命令追加参数限制。
    profile_grants.push_back(MonCapGrant("auth get-or-create"));  // FIXME: this can expose other mgr keys
    // 实体名称按前缀匹配，监视器授权按完整文本匹配。
    profile_grants.back().command_args["entity"] = StringConstraint(
      StringConstraint::MATCH_TYPE_PREFIX, "mgr.");
    profile_grants.back().command_args["caps_mon"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "allow profile mgr");
  }
  // 引导网关时将身份范围和两个子系统的角色绑定在一起。
  if (profile == "bootstrap-rgw") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));  // read monmap
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));  // read osdmap
    profile_grants.push_back(MonCapGrant("mon getmap"));
    // 身份创建权限由下列命令条目提供，映射读权限不包含此操作。
    profile_grants.push_back(MonCapGrant("auth get-or-create"));  // FIXME: this can expose other mds keys
    // 目标必须属于网关客户端命名空间。
    profile_grants.back().command_args["entity"] = StringConstraint(
      StringConstraint::MATCH_TYPE_PREFIX, "client.rgw.");
    // 监视器与 OSD 的授权文本均要求使用网关角色。
    profile_grants.back().command_args["caps_mon"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "profile rgw");
    profile_grants.back().command_args["caps_osd"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "profile rgw");
  }
  // 两种块设备引导角色共用客户端名称和 OSD 授权条件。
  if (profile == "bootstrap-rbd" || profile == "bootstrap-rbd-mirror") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));  // read monmap
    // 只给身份创建命令附加后面的参数要求。
    profile_grants.push_back(MonCapGrant("auth get-or-create"));  // FIXME: this can expose other rbd keys
    // 此处要求客户端前缀，具体用途由后续授权参数区分。
    profile_grants.back().command_args["entity"] = StringConstraint(
      StringConstraint::MATCH_TYPE_PREFIX, "client.");
    // 根据引导角色选择普通客户端或镜像客户端的监视器授权文本。
    profile_grants.back().command_args["caps_mon"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL,
      (profile == "bootstrap-rbd-mirror" ? "profile rbd-mirror" :
                                           "profile rbd"));
    // 整串匹配一个或多个以 rbd 开头的角色说明，允许附带池限定。
    profile_grants.back().command_args["caps_osd"] = StringConstraint(
      StringConstraint::MATCH_TYPE_REGEX,
      "^([ ,]*profile(=|[ ]+)['\"]?rbd[^ ,'\"]*['\"]?([ ]+pool(=|[ ]+)['\"]?[^,'\"]+['\"]?)?)+$");
  }
  // 文件系统客户端读取映射和统计信息，额外包含 mds 服务读位。
  if (profile == "fs-client") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("mds", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("pg", MON_CAP_R));
  }
  // 普通对象客户端只列出 mon、osd 和 pg 三项读权限。
  if (profile == "simple-rados-client") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("pg", MON_CAP_R));
  }
  // 此角色在三项读取权限之外允许按条件加入屏蔽列表。
  if (profile == "simple-rados-client-with-blocklist") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("pg", MON_CAP_R));
    // 限制只附到本条屏蔽命令。
    profile_grants.push_back(MonCapGrant("osd blocklist"));
    // 要求操作为添加，并要求地址带斜杠和数字后缀。
    profile_grants.back().command_args["blocklistop"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "add");
    profile_grants.back().command_args["addr"] = StringConstraint(
      StringConstraint::MATCH_TYPE_REGEX, "^[^/]+/[0-9]+$");

  }
  // 按名称前缀赋予块设备角色共同权限，镜像角色随后还会追加规则。
  if (boost::starts_with(profile, "rbd")) {
    // 先加入读取映射和池统计所需的服务权限。
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("pg", MON_CAP_R));

    // exclusive lock dead-client blocklisting (IP+nonce required)
    // 处理独占锁遗留客户端时只允许添加带数字实例标识的地址。
    profile_grants.push_back(MonCapGrant("osd blocklist"));
    profile_grants.back().command_args["blocklistop"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "add");
    // 模式只检查斜杠两侧的字符串形状，不解析地址。
    profile_grants.back().command_args["addr"] = StringConstraint(
      StringConstraint::MATCH_TYPE_REGEX, "^[^/]+/[0-9]+$");

    // for compat,
    // 兼容旧命令时连操作参数名也使用旧拼写。
    profile_grants.push_back(MonCapGrant("osd blacklist"));
    profile_grants.back().command_args["blacklistop"] = StringConstraint(
      StringConstraint::MATCH_TYPE_EQUAL, "add");
    // 旧命令沿用相同的地址形式约束。
    profile_grants.back().command_args["addr"] = StringConstraint(
      StringConstraint::MATCH_TYPE_REGEX, "^[^/]+/[0-9]+$");

  }
  // 镜像守护进程可按前缀读取镜像目录下的配置键。
  if (profile == "rbd-mirror") {
    StringConstraint constraint(StringConstraint::MATCH_TYPE_PREFIX,
                                "rbd/mirror/");
    // 该条只允许读取，键名取自请求的 key 参数。
    profile_grants.push_back(MonCapGrant("config-key get", "key", constraint));
  // 镜像对端的读取与写入使用不同路径范围。
  } else if (profile == "rbd-mirror-peer") {
    // 整串匹配要求镜像目录后只有一段非空键名。
    StringConstraint constraint(StringConstraint::MATCH_TYPE_REGEX,
                                "rbd/mirror/[^/]+");
    profile_grants.push_back(MonCapGrant("config-key get", "key", constraint));

    // 写入则要求键名以对端子目录开头。
    constraint = StringConstraint(StringConstraint::MATCH_TYPE_PREFIX,
                                  "rbd/mirror/peer/");
    // 写规则单独绑定到 set 命令。
    profile_grants.push_back(MonCapGrant("config-key set", "key", constraint));
  }
  // 崩溃上报角色在这里得到监视器服务读权限。
  else if (profile == "crash") {
    // TODO: we could limit this to getting the monmap and mgrmap...
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
  }
  // 文件系统镜像角色读取映射、统计信息及对端配置。
  if (profile == "cephfs-mirror") {
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("mds", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("osd", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("pg", MON_CAP_R));
    // 配置键按文件系统镜像对端目录过滤。
    StringConstraint constraint(StringConstraint::MATCH_TYPE_PREFIX,
                                "cephfs/mirror/peer/");
    // 这里只补充读取命令。
    profile_grants.push_back(MonCapGrant("config-key get", "key", constraint));

  }
  // 角色管理将全部操作位限定在认证服务，监视器服务只读。
  if (profile == "role-definer") {
    // grants ALL caps to the auth subsystem, read-only on the
    // monitor subsystem and nothing else.
    profile_grants.push_back(MonCapGrant("mon", MON_CAP_R));
    profile_grants.push_back(MonCapGrant("auth", MON_CAP_ALL));
  }
}

// 计算一条规则对当前请求的贡献，零表示本条没有提供权限。
mon_rwxa_t MonCapGrant::get_allowed(CephContext *cct,
				    EntityName name,
				    const std::string& s, const std::string& c,
				    const map<string,string>& c_args) const
{
  // 角色本身不直接给出位值，先取得对应的具体授权。
  if (profile.length()) {
    // 以认证主体确定私有配置键路径。
    expand_profile(name);
    // 从零开始合并，空展开列表自然返回零。
    mon_rwxa_t a;
    // 每个子条目都使用同一服务、命令和参数集合重新判断。
    for (auto p = profile_grants.begin();
	 p != profile_grants.end(); ++p)
      // 保留先前命中的位，允许多条子规则共同满足请求。
      a = a | p->get_allowed(cct, name, s, c, c_args);
    return a;
  }
  // 服务规则只核对服务名，不再比较命令参数。
  if (service.length()) {
    // 名称不符只使本条失配，外层仍可尝试其他授权。
    if (service != s)
      return 0;
    // 服务命中后直接贡献声明的位。
    return allow;
  }
  // 命令规则要求完整命令名相等。
  if (command.length()) {
    // 这里的命令标识即 Monitor 传入的 prefix 字段。
    if (command != c)
      return 0;
    // 遍历规则要求的参数，未列入规则的额外参数不影响本条。
    for (map<string,StringConstraint>::const_iterator p = command_args.begin(); p != command_args.end(); ++p) {
      // 以约束中的参数名查找请求传入的字符串值。
      map<string,string>::const_iterator q = c_args.find(p->first);
      // argument must be present if a constraint exists
      // 缺失任一必需参数就放弃整条命令授权。
      if (q == c_args.end())
	return 0;
      switch (p->second.match_type) {
      case StringConstraint::MATCH_TYPE_EQUAL:
	// 等值条件逐字比较整个参数。
	if (p->second.value != q->second)
	  return 0;
        break;
      case StringConstraint::MATCH_TYPE_PREFIX:
	// 只有出现在位置零才符合前缀条件。
	if (q->second.find(p->second.value) != 0)
	  return 0;
        break;
      case StringConstraint::MATCH_TYPE_REGEX:
        try {
	  // 在实际检查时按扩展正则语法编译约束。
	  std::regex pattern(
            p->second.value, std::regex::extended);
          // 要求模式覆盖完整值，局部命中仍然失配。
          if (!std::regex_match(q->second, pattern))
	    return 0;
        // 模式错误也使本条返回零，不中断后续条目的检查。
        } catch(const std::regex_error&) {
	  return 0;
	}
        break;
      // 未指定比较方式时只保留之前的参数存在性要求。
      default:
        break;
      }
    }
    // 命令及全部约束通过后，为这次请求提供读写执行三个位。
    return MON_CAP_ALL;
  }
  // we don't allow config-key service to be accessed with blanket caps other
  // than '*' (i.e., 'any'), and that should have been checked by the caller
  // via 'is_allow_all()'.
  // 普通通用授权不覆盖配置键服务，显式服务与命令规则已在上面处理。
  if (s == "config-key") {
    return 0;
  }
  // 其余服务取通用位值，文件系统名由独立接口核对。
  return allow;
}

// 依次输出当前条目，条目之间用逗号分隔。
ostream& operator<<(ostream&out, const MonCap& m)
{
  for (vector<MonCapGrant>::const_iterator p = m.grants.begin(); p != m.grants.end(); ++p) {
    if (p != m.grants.begin())
      out << ", ";
    out << *p;
  }
  return out;
}

// 这里只查询条目形态，调用时没有传入对端地址。
bool MonCap::is_allow_all() const
{
  // 任一条目带有不限定作用对象的通配值即可返回真。
  for (vector<MonCapGrant>::const_iterator p = grants.begin(); p != grants.end(); ++p)
    if (p->is_allow_all())
      return true;
  return false;
}

// 将现有权限整体替换为通配授权，同时更新编码所用文本。
void MonCap::set_allow_all()
{
  // 先清除原规则以及其中缓存的角色展开结果。
  grants.clear();
  // 构造通配值而非普通三位组合。
  grants.push_back(MonCapGrant(MON_CAP_ANY));
  text = "allow *";
}

// 对单次操作先筛选网段，再合并各条授权提供的位。
bool MonCap::is_capable(
  CephContext *cct,
  EntityName name,
  const string& service,
  const string& command, const map<string,string>& command_args,
  bool op_may_read, bool op_may_write, bool op_may_exec,
  const entity_addr_t& addr) const
{
  if (cct)
    ldout(cct, 20) << "is_capable service=" << service << " command=" << command
		   << (op_may_read ? " read":"")
		   << (op_may_write ? " write":"")
		   << (op_may_exec ? " exec":"")
		   << " addr " << addr
		   << " on cap " << *this
		   << dendl;

  // 每次请求重新累计权限，不能沿用上一次命中的结果。
  mon_rwxa_t allow = 0;
  // 依序尝试所有条目，已经满足全部要求时提前返回。
  for (vector<MonCapGrant>::const_iterator p = grants.begin();
       p != grants.end(); ++p) {
    if (cct)
      ldout(cct, 20) << " allow so far " << allow << ", doing grant " << *p
		     << dendl;

    // 指定了网段才检查解析状态和对端地址，通配条目也须经过这一步。
    if (p->network.size() &&
	(!p->network_valid ||
	 // 使用解析出的前缀位数判断对端是否属于该网段。
	 !network_contains(p->network_parsed,
			   p->network_prefix,
			   addr))) {
      // 跳过本条但保留此前已获得的权限。
      continue;
    }

    // 通过地址筛选的通配授权直接满足本次操作。
    if (p->is_allow_all()) {
      if (cct)
	ldout(cct, 20) << " allow all" << dendl;
      return true;
    }

    // check enumerated caps
    // 不同规则可以分别贡献读、写或执行位。
    allow = allow | p->get_allowed(cct, name, service, command, command_args);
    // 只检查调用方要求的位，所有要求须同时满足。
    if ((!op_may_read || (allow & MON_CAP_R)) &&
	(!op_may_write || (allow & MON_CAP_W)) &&
	(!op_may_exec || (allow & MON_CAP_X))) {
      if (cct)
	ldout(cct, 20) << " match" << dendl;
      return true;
    }
  }
  // 没有条目通过并满足全部要求，交由调用方决定如何拒绝。
  return false;
}

// 转发等编码路径仅传递版本封装的授权文本。
void MonCap::encode(bufferlist& bl) const
{
  ENCODE_START(4, 4, bl);   // legacy MonCaps was 3, 3
  // 直接编码保存的原文，不序列化已展开的角色和地址缓存。
  encode(text, bl);
  ENCODE_FINISH(bl);
}

// 从版本封装中取出授权文本并在接收端重建规则。
void MonCap::decode(bufferlist::const_iterator& bl)
{
  std::string s;
  DECODE_START(4, bl);
  decode(s, bl);
  DECODE_FINISH(bl);
  // 此接口不返回解析状态，文本解析失败时条目集合会被清空。
  parse(s, NULL);
}

void MonCap::dump(Formatter *f) const
{
  f->dump_string("text", text);
}

list<MonCap> MonCap::generate_test_instances()
{
  list<MonCap> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().parse("allow *");
  ls.emplace_back();
  ls.back().parse("allow rwx");
  ls.emplace_back();
  ls.back().parse("allow service foo x");
  ls.emplace_back();
  ls.back().parse("allow command bar x");
  ls.emplace_back();
  ls.back().parse("allow service foo r, allow command bar x");
  ls.emplace_back();
  ls.back().parse("allow command bar with k1=v1 x");
  ls.emplace_back();
  ls.back().parse("allow command bar with k1=v1 k2=v2 x");
  return ls;
}

// grammar
namespace qi = boost::spirit::qi;
namespace ascii = boost::spirit::ascii;
namespace phoenix = boost::phoenix;


// 用显式空白规则逐层解析授权文本，顶层结果是包含条目向量的对象。
template <typename Iterator>
struct MonCapParser : qi::grammar<Iterator, MonCap()>
{
  // 从最小词法单元开始组装各类授权，共用同一个入口规则。
  MonCapParser() : MonCapParser::base_type(moncap)
  {
    using qi::char_;
    using qi::int_;
    using qi::ulong_long;
    using qi::lexeme;
    using qi::alnum;
    using qi::_val;
    using qi::_1;
    using qi::_2;
    using qi::_3;
    using qi::eps;
    using qi::lit;

    // 单引号或双引号内至少有一个字符，遇到同种引号即结束。
    quoted_string %=
      lexeme['"' >> +(char_ - '"') >> '"'] | 
      lexeme['\'' >> +(char_ - '\'') >> '\''];
    // 裸词允许点和斜杠，含空格的命令名需要引号。
    unquoted_word %= +char_("a-zA-Z0-9_./-");
    // 服务、角色、命令和参数可使用引号串或裸词。
    str %= quoted_string | unquoted_word;
    // 此处只筛选网段字符，地址与前缀稍后另行解析。
    network_str %= +char_("/.:a-fA-F0-9][");
    // 文件系统名使用独立字符集，不接受斜杠。
    fs_name_str %= +char_("a-zA-Z0-9_.-");

    // 需要分隔时至少消费一个空格、换行或制表符。
    spaces = +(lit(' ') | lit('\n') | lit('\t'));

    // command := command[=]cmd [k1=v1 k2=v2 ...]
    // 等号条件把比较类型与目标值一起交给约束对象。
    str_match = '=' >> qi::attr(StringConstraint::MATCH_TYPE_EQUAL) >> str;
    // 前缀和正则关键字两侧均要求空白。
    str_prefix = spaces >> lit("prefix") >> spaces >>
                 qi::attr(StringConstraint::MATCH_TYPE_PREFIX) >> str;
    str_regex = spaces >> lit("regex") >> spaces >>
                 qi::attr(StringConstraint::MATCH_TYPE_REGEX) >> str;
    // 参数名后必须跟随三种比较形式之一。
    kv_pair = str >> (str_match | str_prefix | str_regex);
    // 一旦写出参数列表就至少需要一对，后续各对用空白分开。
    kv_map %= kv_pair >> *(spaces >> kv_pair);
    // 命令条目先占位服务与角色，再读取命令名、可选约束和网段。
    command_match = -spaces >> lit("allow") >> spaces >> lit("command") >> (lit('=') | spaces)
			    >> qi::attr(string()) >> qi::attr(string())
			    >> str
			    // 省略 with 时不要求任何命令参数。
			    >> -(spaces >> lit("with") >> spaces >> kv_map)
			    // 命令授权命中时才给出权限，此处直接位值为零。
			    >> qi::attr(0)
			    >> -(spaces >> lit("network") >> spaces >> network_str);

    // service foo rwxa
    // 服务条目明确要求操作掩码，可再附加网段限制。
    service_match %= -spaces >> lit("allow") >> spaces >> lit("service") >> (lit('=') | spaces)
			     >> str >> qi::attr(string()) >> qi::attr(string())
			     >> qi::attr(map<string,StringConstraint>())
                             >> spaces >> rwxa
			     >> -(spaces >> lit("network") >> spaces >> network_str);

    // profile foo
    // 角色允许省略开头的 allow，角色名到检查时才展开。
    profile_match %= -spaces >> -(lit("allow") >> spaces)
                             >> lit("profile") >> (lit('=') | spaces)
			     >> qi::attr(string())
			     >> str
			     >> qi::attr(string())
			     >> qi::attr(map<string,StringConstraint>())
			     >> qi::attr(0)
			     >> -(spaces >> lit("network") >> spaces >> network_str);

    // rwxa
    // 通用操作位后可依次指定网段和文件系统名称。
    rwxa_match %= -spaces >> lit("allow") >> spaces
			  >> qi::attr(string()) >> qi::attr(string()) >> qi::attr(string())
			  >> qi::attr(map<string,StringConstraint>())
			  >> rwxa
			  >> -(spaces >> lit("network") >> spaces >> network_str)
			  >> -(spaces >> lit("fsname") >> (lit('=') | spaces) >> fs_name_str);

    // rwxa := * | [r][w][x]
    // 星号与 all 都保留通配语义。
    rwxa =
      (lit("*")[_val = MON_CAP_ANY]) |
      (lit("all")[_val = MON_CAP_ANY]) |
      // 普通权限从零开始，按语法顺序累加出现的操作字母。
      ( eps[_val = 0] >>
	( lit('r')[_val |= MON_CAP_R] ||
	  lit('w')[_val |= MON_CAP_W] ||
	  lit('x')[_val |= MON_CAP_X]
	  )
	);

    // grant := allow ...
    // 一条授权选择一种形式，条目前后的空白可省略。
    grant = -spaces >> (rwxa_match | profile_match | service_match | command_match) >> -spaces;

    // moncap := grant [grant ...]
    // 分号或逗号分隔多条授权，保持输入顺序。
    grants %= (grant % (*lit(' ') >> (lit(';') | lit(',')) >> *lit(' ')));
    // 此时仅构造条目集合，是否消费完整输入由外层判定。
    moncap = grants  [_val = phoenix::construct<MonCap>(_1)]; 

  }
  // 空白分隔不向条目贡献字段。
  qi::rule<Iterator> spaces;
  // 权限表达式产生可合并的无符号掩码。
  qi::rule<Iterator, unsigned()> rwxa;
  // 引号串去掉两端定界符后传给上层。
  qi::rule<Iterator, string()> quoted_string;
  // 裸词直接保留匹配到的字符。
  qi::rule<Iterator, string()> unquoted_word;
  // 普通名称与网段分别使用各自的词法规则。
  qi::rule<Iterator, string()> str, network_str;
  // 文件系统名称作为通用授权的可选尾字段。
  qi::rule<Iterator, string()> fs_name_str;

  // 三种比较表达式统一生成同一种参数约束。
  qi::rule<Iterator, StringConstraint()> str_match, str_prefix, str_regex;
  // 单项参数把名称与约束配对。
  qi::rule<Iterator, pair<string, StringConstraint>()> kv_pair;
  // 命令参数按名称组织，供请求匹配时逐项查找。
  qi::rule<Iterator, map<string, StringConstraint>()> kv_map;

  // 通用条目携带直接权限位和可选的名称范围。
  qi::rule<Iterator, MonCapGrant()> rwxa_match;
  // 命令条目携带命令名和条件映射。
  qi::rule<Iterator, MonCapGrant()> command_match;
  // 服务条目把操作掩码绑定到服务名。
  qi::rule<Iterator, MonCapGrant()> service_match;
  // 角色条目保留名称供延迟展开。
  qi::rule<Iterator, MonCapGrant()> profile_match;
  // 各类规则在此统一为单条授权。
  qi::rule<Iterator, MonCapGrant()> grant;
  // 组合规则产生有序的条目向量。
  qi::rule<Iterator, std::vector<MonCapGrant>()> grants;
  // 顶层入口将向量包装成 MonCap。
  qi::rule<Iterator, MonCap()> moncap;
};

// 完整解析授权文本，失败后不保留任何可供检查的条目。
bool MonCap::parse(const string& str, ostream *err)
{
  // 用迭代器记录消费位置，以区分完整输入和只匹配到的前缀。
  auto iter = str.begin();
  auto end = str.end();

  // 每次解析构造文法并把结果写入当前对象。
  MonCapParser<string::const_iterator> exp;
  bool r = qi::parse(iter, end, exp, *this);
  // 即使文法已匹配，仍须拒绝含未消费尾串的输入。
  if (r && iter == end) {
    // 保存原文供后续编码，保留输入的拼写和分隔形式。
    text = str;
    // 逐条预解析网段，地址无效不改变本次语法解析的成功结果。
    for (auto& g : grants) {
      g.parse_network();
    }
    return true;
  }

  // Make sure no grants are kept after parsing failed!
  // 清掉可能已写入的前缀条目，不能凭部分解析结果授权。
  grants.clear();

  // 调用方没有提供错误流时只返回失败状态。
  if (err) {
    // 尚有剩余输入时报告停止位置，否则指出在末尾失败。
    if (iter != end)
      *err << "mon capability parse failed, stopped at '"
	   << std::string(iter, end)
	   << "' of '" << str << "'";
    else
      *err << "mon capability parse failed, stopped at end of '" << str << "'";
  }

  return false; 
}

// 为文件系统授权合并单个新条目，返回是否需要更新文本。
bool MonCap::merge(MonCap newcap)
{
  // 调用方必须先把本次变更限制为一条规则。
  ceph_assert(newcap.grants.size() == 1);
  auto& ng = newcap.grants[0];

  // 按文件系统名寻找首个可替换的条目。
  for (auto& g : grants) {
    /* TODO: check case where cap is "allow rw *". */

    // 这里只比较名称，空名称也会与空名称相等。
    if (g.fs_name == ng.fs_name) {
      // 已有掩码相同就保留原文，调用方无需生成新授权。
      if (g.allow == ng.allow) {
	// no update required; maintain idempotency.
	return false;
      } else {
	// cap for given fs name is present, let's update it.
	// 整体替换掩码而非累加，其他字段保持原样。
	g.allow = ng.allow;
	return true;
      }
    }
  }

  // cap for given fs name is absent, let's add a new cap for it.
  // 未找到同名项时仅用新掩码和文件系统名构造条目。
  grants.push_back(MonCapGrant(ng.allow, ng.fs_name));
  return true;
}

// 为文件系统授权合并生成简化表示，不用于还原任意类型的规则。
string MonCapGrant::to_string()
{
  string str = "allow ";

  // 互斥分支只输出首个命中位，组合掩码包含读位时只会写出 r。
  if (allow & MON_CAP_R) {
      str+= "r";
  } else if (allow & MON_CAP_W) {
      str+= "w";
  } else if (allow & MON_CAP_X) {
      str+= "x";
  // 通配值也含读位，因此会先命中上面的读分支。
  } else if (allow == MON_CAP_ANY) {
      str+= "*";
  }

  // 名称非空才把文件系统限定附到权限之后。
  if (not fs_name.empty()) {
    str += " fsname=" + fs_name;
  }

  return str;
}

// 合并发生变化时，认证监视器使用此结果更新授权字符串。
string MonCap::to_string()
{
  string str;

  // 按条目顺序重新生成，不读取或改写原始 text。
  for (size_t i = 0; i < grants.size(); ++i) {
    str += grants[i].to_string();
    // 只在相邻条目之间插入分隔符，避免尾部留下未消费的逗号。
    if (i < grants.size () - 1) {
      str += ", ";
    }
  }

  return str;
}
