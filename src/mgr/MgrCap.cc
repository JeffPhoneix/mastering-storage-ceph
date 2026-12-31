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

#include <boost/algorithm/string/predicate.hpp>
#include <boost/config/warning_disable.hpp>
#include <boost/fusion/adapted/struct/adapt_struct.hpp>
#include <boost/fusion/include/adapt_struct.hpp>
#include <boost/fusion/include/std_pair.hpp>
#include <boost/phoenix.hpp>
#include <boost/spirit/include/qi.hpp>
#include <boost/spirit/include/qi_uint.hpp>

#include "MgrCap.h"
#include "include/stringify.h"
#include "include/ipaddr.h"
#include "common/debug.h"
#include "common/Formatter.h"

#include <algorithm>
#include <regex>

#include "include/ceph_assert.h"

static inline bool is_not_alnum_space(char c) {
  return !(isalpha(c) || isdigit(c) || (c == '-') || (c == '_'));
}

static std::string maybe_quote_string(const std::string& str) {
  if (find_if(str.begin(), str.end(), is_not_alnum_space) == str.end())
    return str;
  return std::string("\"") + str + std::string("\"");
}

#define dout_subsys ceph_subsys_mgr

std::ostream& operator<<(std::ostream& out, const mgr_rwxa_t& p) {
  if (p == MGR_CAP_ANY)
    return out << "*";

  if (p & MGR_CAP_R)
    out << "r";
  if (p & MGR_CAP_W)
    out << "w";
  if (p & MGR_CAP_X)
    out << "x";
  return out;
}

std::ostream& operator<<(std::ostream& out, const MgrCapGrantConstraint& c) {
  switch (c.match_type) {
  case MgrCapGrantConstraint::MATCH_TYPE_EQUAL:
    out << "=";
    break;
  case MgrCapGrantConstraint::MATCH_TYPE_PREFIX:
    out << " prefix ";
    break;
  case MgrCapGrantConstraint::MATCH_TYPE_REGEX:
    out << " regex ";
    break;
  default:
    break;
  }
  out << maybe_quote_string(c.value);
  return out;
}

std::ostream& operator<<(std::ostream& out, const MgrCapGrant& m) {
  if (!m.profile.empty()) {
    out << "profile " << maybe_quote_string(m.profile);
  } else {
    out << "allow";
    if (!m.service.empty()) {
      out << " service " << maybe_quote_string(m.service);
    } else if (!m.module.empty()) {
      out << " module " << maybe_quote_string(m.module);
    } else if (!m.command.empty()) {
      out << " command " << maybe_quote_string(m.command);
    }
  }

  if (!m.arguments.empty()) {
    out << (!m.profile.empty() ? "" : " with");
    for (auto& [key, constraint] : m.arguments) {
      out << " " << maybe_quote_string(key) << constraint;
    }
  }

  if (m.allow != 0) {
    out << " " << m.allow;
  }

  if (m.network.size()) {
    out << " network " << m.network;
  }
  return out;
}

// <magic>
//  fusion lets us easily populate structs via the qi parser.

// 用参数名关联一条匹配约束，解析结果直接填入授权对象。
typedef std::map<std::string, MgrCapGrantConstraint> kvmap;

// 解析规则按下列字段顺序提供属性，未使用的目标也需占位。
BOOST_FUSION_ADAPT_STRUCT(MgrCapGrant,
                          (std::string, service)
                          (std::string, module)
                          (std::string, profile)
                          (std::string, command)
                          (kvmap, arguments)
                          (mgr_rwxa_t, allow)
                          (std::string, network))

// 将语法中的比较方式和匹配值分别映射到约束成员。
BOOST_FUSION_ADAPT_STRUCT(MgrCapGrantConstraint,
                          (MgrCapGrantConstraint::MatchType, match_type)
                          (std::string, value))

// </magic>

// 缓存网络地址、前缀长度和转换结果，留到请求检查时使用。
void MgrCapGrant::parse_network() {
  network_valid = ::parse_network(network.c_str(), &network_parsed,
                                  &network_prefix);
}

// 将命名权限组合转换成可复用的具体授权。
void MgrCapGrant::expand_profile(std::ostream *err) const {
  // only generate this list once
  // 非空展开结果可以复用，不贡献权限的组合仍会再次进入判断。
  if (!profile_grants.empty()) {
    return;
  }

  // 只读组合不限定目标，只提供读取位。
  if (profile == "read-only") {
    // grants READ-ONLY caps MGR-wide
    profile_grants.push_back({{}, {}, {}, {}, {}, mgr_rwxa_t{MGR_CAP_R}});
    return;
  }

  // 读写组合不含独立的执行权限。
  if (profile == "read-write") {
    // grants READ-WRITE caps MGR-wide
    profile_grants.push_back({{}, {}, {}, {}, {},
                              mgr_rwxa_t{MGR_CAP_R | MGR_CAP_W}});
    return;
  }

  // 崩溃上报只授权指定命令，匹配后由命令分支赋予权限。
  if (profile == "crash") {
    profile_grants.push_back({{}, {}, {}, "crash post", {}, {}});
    return;
  }

  // 接受这三种已知名称，但不因此获得管理器操作权限。
  if (profile == "osd" || profile == "mds" || profile == "rgw") {
    // these are documented profiles (so we need to accept them as valid), but
    // they grant nothing here
    return;
  }

  // 两种块设备组合共享参数规则，区别在于是否允许写入。
  if (profile == "rbd" || profile == "rbd-read-only") {
    Arguments filtered_arguments;
    // 按键检查全部限制，任一未知键都使本次展开提前结束。
    for (auto& [key, constraint] : arguments) {
      // 只将存储池和命名空间限制传给块设备支持模块。
      if (key == "pool" || key == "namespace") {
        filtered_arguments[key] = std::move(constraint);
      } else {
        // 解析阶段可收集错误，未提供输出流时也不会生成授权。
        if (err != nullptr) {
          *err << "profile '" << profile << "' does not recognize key '" << key
               << "'";
        }
        return;
      }
    }

    // 从只读开始，普通块设备组合才增加写权限。
    mgr_rwxa_t perms = mgr_rwxa_t{MGR_CAP_R};
    if (profile == "rbd") {
      perms = mgr_rwxa_t{MGR_CAP_R | MGR_CAP_W};
    }

    // allow all 'rbd_support' commands (restricted by optional
    // pool/namespace constraints)
    // 权限和筛选后的参数只绑定到指定模块。
    profile_grants.push_back({{}, "rbd_support", {}, {},
                              std::move(filtered_arguments), perms});
    return;
  }

  // 未知组合没有展开结果，解析调用方据错误文本判为失败。
  if (err != nullptr) {
    *err << "unrecognized profile '" << profile << "'";
  }
}

// 按授权列出的键逐项验证请求，所有限制共同生效。
bool MgrCapGrant::validate_arguments(
      const std::map<std::string, std::string>& args) const {
  // 遍历约束而非请求，未受限制的额外参数不会导致拒绝。
  for (auto& [key, constraint] : arguments) {
    auto q = args.find(key);

    // argument must be present if a constraint exists
    // 即使约束值允许空串，也必须实际提供该参数。
    if (q == args.end()) {
      return false;
    }

    switch (constraint.match_type) {
    case MgrCapGrantConstraint::MATCH_TYPE_EQUAL:
      // 等值条件要求整个字符串相同。
      if (constraint.value != q->second)
        return false;
      break;
    case MgrCapGrantConstraint::MATCH_TYPE_PREFIX:
      // 子串只在起始位置匹配才符合前缀约束。
      if (q->second.find(constraint.value) != 0)
        return false;
      break;
    case MgrCapGrantConstraint::MATCH_TYPE_REGEX:
      try {
        // 按扩展正则语法编译当前约束。
        std::regex pattern(constraint.value, std::regex::extended);
        // 要求整串匹配，不能只命中其中一段。
        if (!std::regex_match(q->second, pattern)) {
          return false;
        }
      // 模式非法或正则运行出错时该项不授权。
      } catch(const std::regex_error&) {
        return false;
      }
      break;
    // 未识别的匹配类型按校验失败处理。
    default:
      return false;
    }
  }

  // 空约束表或全部通过时才允许本条继续匹配。
  return true;
}

// 在网络条件已由外层检查后，计算单条授权对请求贡献的位。
mgr_rwxa_t MgrCapGrant::get_allowed(
    CephContext *cct, EntityName name, const std::string& s,
    const std::string& m, const std::string& c,
    const std::map<std::string, std::string>& args) const {
  // 命名组合优先走展开路径，空结果保持零权限。
  if (!profile.empty()) {
    expand_profile(nullptr);
    mgr_rwxa_t a;
    // 递归检查每条显式授权，并合并能匹配的位。
    for (auto& grant : profile_grants) {
      a = a | grant.get_allowed(cct, name, s, m, c, args);
    }
    return a;
  }

  // 服务授权只比较服务名，未命中时不退回通用授权。
  if (!service.empty()) {
    if (service != s) {
      return mgr_rwxa_t{};
    }
    return allow;
  }

  // 模块授权先要求模块名完全相同。
  if (!module.empty()) {
    if (module != m) {
      return mgr_rwxa_t{};
    }

    // don't test module arguments when validating a specific command
    // 服务端按非空命令前缀检查时跳过模块参数，模块调用 is_authorized 时才传空前缀核对资源。
    if (c.empty() && !validate_arguments(args)) {
      return mgr_rwxa_t{};
    }
    return allow;
  }

  // 单命令授权同时限制命令名称和参数。
  if (!command.empty()) {
    // 请求传入的命令前缀必须与授权名称完整相等。
    if (command != c) {
      return mgr_rwxa_t{};
    }
    // 任一受限参数不符时整条命令授权无效。
    if (!validate_arguments(args)) {
      return mgr_rwxa_t{};
    }
    // 命中指定命令即满足该命令所需各位，范围仍限本次匹配。
    return mgr_rwxa_t{MGR_CAP_ANY};
  }

  // 无目标限定的普通授权直接贡献声明的权限位。
  return allow;
}

std::ostream& operator<<(std::ostream&out, const MgrCap& m) {
  bool first = true;
  for (auto& grant : m.grants) {
    if (!first) {
      out << ", ";
    }
    first = false;

    out << grant;
  }
  return out;
}

// 识别列表中的全权形式，不带请求地址，不能代替网络校验。
bool MgrCap::is_allow_all() const {
  // 任一条目的掩码和目标满足条件即可返回真。
  for (auto& grant : grants) {
    if (grant.is_allow_all()) {
      return true;
    }
  }
  return false;
}

// 用单条全权规则整体替换原有授权。
void MgrCap::set_allow_all() {
  grants.clear();
  // 所有目标留空，使其能匹配任意服务或命令。
  grants.push_back({{}, {}, {}, {}, {}, mgr_rwxa_t{MGR_CAP_ANY}});
  // 同步保存原文，确保编码后还能重建同样的规则。
  text = "allow *";
}

// 以会话来源和操作所需权限为条件，逐条累积有效授权。
bool MgrCap::is_capable(
    CephContext *cct,
    EntityName name,
    const std::string& service,
    const std::string& module,
    const std::string& command,
    const std::map<std::string, std::string>& command_args,
    bool op_may_read, bool op_may_write, bool op_may_exec,
    const entity_addr_t& addr) const {
  if (cct) {
    ldout(cct, 20) << "is_capable service=" << service << " "
                   << "module=" << module << " "
                   << "command=" << command
                   << (op_may_read ? " read":"")
                   << (op_may_write ? " write":"")
                   << (op_may_exec ? " exec":"")
                   << " addr " << addr
                   << " on cap " << *this
                   << dendl;
  }

  // 权限从零开始，每次只增加匹配条目提供的位。
  mgr_rwxa_t allow;
  // 依次检查授权，满足全部需要后即可提前结束。
  for (auto& grant : grants) {
    if (cct)
      ldout(cct, 20) << " allow so far " << allow << ", doing grant " << grant
                     << dendl;

    // 指定网络时要求解析成功且包含对端地址，否则跳过本条。
    if (grant.network.size() &&
        (!grant.network_valid ||
         !network_contains(grant.network_parsed,
                           grant.network_prefix,
                           addr))) {
      continue;
    }

    // 通配授权也必须先通过上面的来源网络过滤。
    if (grant.is_allow_all()) {
      if (cct) {
        ldout(cct, 20) << " allow all" << dendl;
      }
      return true;
    }

    // check enumerated caps
    // 分别匹配的条目可共同满足一次操作的读写执行要求。
    allow = allow | grant.get_allowed(cct, name, service, module, command,
                                      command_args);
    // 仅检查调用方标记为必需的位，三项均未要求时此条件也成立。
    if ((!op_may_read || (allow & MGR_CAP_R)) &&
        (!op_may_write || (allow & MGR_CAP_W)) &&
        (!op_may_exec || (allow & MGR_CAP_X))) {
      if (cct) {
        ldout(cct, 20) << " match" << dendl;
      }
      return true;
    }
  }
  // 遍历结束仍未通过或根本没有可检查条目时拒绝。
  return false;
}

// 编码保留权限原文，展开结果和网络缓存不随消息传输。
void MgrCap::encode(ceph::buffer::list& bl) const {
  // remain backwards compatible w/ MgrCap
  ENCODE_START(4, 4, bl);
  encode(text, bl);
  ENCODE_FINISH(bl);
}

// 解码取得文本后重新构建授权列表。
void MgrCap::decode(ceph::buffer::list::const_iterator& bl) {
  // remain backwards compatible w/ MgrCap
  std::string s;
  DECODE_START(4, bl);
  decode(s, bl);
  DECODE_FINISH(bl);
  // 此处忽略解析返回值，区别于会话建立时显式检查解析结果。
  parse(s, NULL);
}

void MgrCap::dump(ceph::Formatter *f) const {
  f->dump_string("text", text);
}

std::list<MgrCap> MgrCap::generate_test_instances() {
  std::list<MgrCap> ls;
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
  ls.emplace_back();
  ls.back().parse("allow module bar with k1=v1 k2=v2 x");
  ls.emplace_back();
  ls.back().parse("profile rbd pool=rbd");
  return ls;
}

// grammar
namespace qi = boost::spirit::qi;
namespace ascii = boost::spirit::ascii;
namespace phoenix = boost::phoenix;

// 定义从授权文本到条目列表的语法，入口要求至少一条授权。
template <typename Iterator>
struct MgrCapParser : qi::grammar<Iterator, MgrCap()> {
  // 从整组授权规则开始解析，各子规则按目标填充固定字段。
  MgrCapParser() : MgrCapParser::base_type(mgrcap) {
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

    // 两种引号均可包住带空格的非空名称，内容不能含对应结束引号。
    quoted_string %=
      lexeme['"' >> +(char_ - '"') >> '"'] |
      lexeme['\'' >> +(char_ - '\'') >> '\''];
    // 无引号单词仅允许列出的字符，含空格的命令需加引号。
    unquoted_word %= +char_("a-zA-Z0-9_./-");
    str %= quoted_string | unquoted_word;
    // 网络规则先限定字符范围，地址有效性另由网络解析器判定。
    network_str %= +char_("/.:a-fA-F0-9][");

    // 显式识别空格、换行和制表符，规则自行决定是否必需。
    spaces = +(lit(' ') | lit('\n') | lit('\t'));

    // key <=|prefix|regex> value[ ...]
    // 等号两侧允许省略空白，生成等值约束。
    str_match = -spaces >> lit('=') >> -spaces >>
                qi::attr(MgrCapGrantConstraint::MATCH_TYPE_EQUAL) >> str;
    // 前缀运算符两侧要求有空白以区分键和值。
    str_prefix = spaces >> lit("prefix") >> spaces >>
                 qi::attr(MgrCapGrantConstraint::MATCH_TYPE_PREFIX) >> str;
    // 正则条件先保存模式文本，请求匹配时才验证模式。
    str_regex = spaces >> lit("regex") >> spaces >>
                 qi::attr(MgrCapGrantConstraint::MATCH_TYPE_REGEX) >> str;
    // 每个键后必须跟一种比较规则及其取值。
    kv_pair = str >> (str_match | str_prefix | str_regex);
    // 至少解析一对约束，后续各对以空白分隔。
    kv_map %= kv_pair >> *(spaces >> kv_pair);

    // command := command[=]cmd [k1=v1 k2=v2 ...]
    // 命令规则留空服务、模块和组合名，语法不接受额外的权限位，匹配时直接授予全部位。
    command_match = -spaces >> lit("allow") >> spaces >> lit("command") >> (lit('=') | spaces)
                            >> qi::attr(std::string())
                            >> qi::attr(std::string())
                            >> qi::attr(std::string())
                            >> str
                            >> -(spaces >> lit("with") >> spaces >> kv_map)
                            >> qi::attr(0)
                            >> -(spaces >> lit("network") >> spaces >> network_str);

    // service foo rwxa
    // 服务规则只接收服务名、权限位和可选网络。
    service_match %= -spaces >> lit("allow") >> spaces >> lit("service") >> (lit('=') | spaces)
                             >> str
                             >> qi::attr(std::string())
                             >> qi::attr(std::string())
                             >> qi::attr(std::string())
                             >> qi::attr(std::map<std::string, MgrCapGrantConstraint>())
                             >> spaces >> rwxa
                             >> -(spaces >> lit("network") >> spaces >> network_str);

    // module foo rwxa
    // 模块的可选参数限制位于模块名和必需权限位之间。
    module_match %= -spaces >> lit("allow") >> spaces >> lit("module") >> (lit('=') | spaces)
                            >> qi::attr(std::string())
                            >> str
                            >> qi::attr(std::string())
                            >> qi::attr(std::string())
                            >> -(spaces >> lit("with") >> spaces >> kv_map)
                            >> spaces >> rwxa
                            >> -(spaces >> lit("network") >> spaces >> network_str);

    // profile foo
    // 命名组合可省略开头的允许关键字，参数直接跟在名称后。
    profile_match %= -spaces >> -(lit("allow") >> spaces)
                             >> lit("profile") >> (lit('=') | spaces)
                             >> qi::attr(std::string())
                             >> qi::attr(std::string())
                             >> str
                             >> qi::attr(std::string())
                             >> -(spaces >> kv_map)
                             >> qi::attr(0)
                             >> -(spaces >> lit("network") >> spaces >> network_str);

    // rwxa
    // 普通授权不指定目标，仍可附带来源网络。
    rwxa_match %= -spaces >> lit("allow") >> spaces
                          >> qi::attr(std::string())
                          >> qi::attr(std::string())
                          >> qi::attr(std::string())
                          >> qi::attr(std::string())
                          >> qi::attr(std::map<std::string,MgrCapGrantConstraint>())
                          >> rwxa
                          >> -(spaces >> lit("network") >> spaces >> network_str);

    // rwxa := * | [r][w][x]
    // 两种全权写法映射到同一掩码，其余按出现的权限字母置位。
    rwxa =
      (lit("*")[_val = MGR_CAP_ANY]) |
      (lit("all")[_val = MGR_CAP_ANY]) |
      ( eps[_val = 0] >>
        ( lit('r')[_val |= MGR_CAP_R] ||
          lit('w')[_val |= MGR_CAP_W] ||
          lit('x')[_val |= MGR_CAP_X]
          )
        );

    // grant := allow ...
    // 从五种授权形式中匹配一项，并允许首尾空白。
    grant = -spaces >> (rwxa_match | profile_match | service_match |
                        module_match | command_match) >> -spaces;

    // mgrcap := grant [grant ...]
    // 用逗号或分号分隔多项，保留各条独立的网络条件。
    grants %= (grant % (*lit(' ') >> (lit(';') | lit(',')) >> *lit(' ')));
    // 先以条目列表构造对象，完整输入校验由外层负责。
    mgrcap = grants  [_val = phoenix::construct<MgrCap>(_1)];
  }

  // 分隔规则不向授权对象写入属性。
  qi::rule<Iterator> spaces;
  // 权限规则产生可合并的无符号掩码。
  qi::rule<Iterator, unsigned()> rwxa;
  // 含空格的名称去掉引号后传递。
  qi::rule<Iterator, std::string()> quoted_string;
  // 简单名称由受限字符集直接组成。
  qi::rule<Iterator, std::string()> unquoted_word;
  // 普通字段与网络字段使用不同的字符规则。
  qi::rule<Iterator, std::string()> str, network_str;

  // 三种运算符都生成同一种约束对象。
  qi::rule<Iterator, MgrCapGrantConstraint()> str_match, str_prefix, str_regex;
  // 将参数名与其约束配对。
  qi::rule<Iterator, std::pair<std::string, MgrCapGrantConstraint>()> kv_pair;
  // 同一条目上的全部参数限制以名称索引。
  qi::rule<Iterator, std::map<std::string, MgrCapGrantConstraint>()> kv_map;

  // 无目标的授权只需权限和可选网络。
  qi::rule<Iterator, MgrCapGrant()> rwxa_match;
  // 命令条目保存完整命令名和可选约束。
  qi::rule<Iterator, MgrCapGrant()> command_match;
  // 服务条目以服务名限定权限。
  qi::rule<Iterator, MgrCapGrant()> service_match;
  // 模块条目可携带资源范围限制。
  qi::rule<Iterator, MgrCapGrant()> module_match;
  // 命名组合留待解析结束后展开。
  qi::rule<Iterator, MgrCapGrant()> profile_match;
  // 单项规则统一各种目标的结果类型。
  qi::rule<Iterator, MgrCapGrant()> grant;
  // 列表规则保留各条授权的独立边界。
  qi::rule<Iterator, std::vector<MgrCapGrant>()> grants;
  // 根规则生成可供会话使用的权限对象。
  qi::rule<Iterator, MgrCap()> mgrcap;
};

// 先匹配整段授权语法，再验证命名组合并预解析网络。
bool MgrCap::parse(const std::string& str, std::ostream *err) {
  auto iter = str.begin();
  auto end = str.end();

  MgrCapParser<std::string::const_iterator> exp;
  // 解析直接写入当前对象，调用方必须检查最终返回值。
  bool r = qi::parse(iter, end, exp, *this);
  // 仅匹配合法前缀仍会失败，要求输入全部消费。
  if (r && iter == end) {
    // 先保存匹配原文，后续权限组合检查仍可能失败。
    text = str;

    std::stringstream profile_err;
    // 逐项准备派生数据，网络解析失败仅标记对应条目。
    for (auto& g : grants) {
      g.parse_network();

      // 命名组合在此提前展开，以便建立会话时发现未知参数。
      if (!g.profile.empty()) {
        g.expand_profile(&profile_err);
      }
    }

    // 展开错误直接返回失败，不经过下方语法失败的清表路径。
    if (!profile_err.str().empty()) {
      // 错误流可省略，是否提供说明不改变失败结果。
      if (err != nullptr) {
        *err << "mgr capability parse failed during profile evaluation: "
             << profile_err.str();
      }
      return false;
    }
    return true;
  }

  // Make sure no grants are kept after parsing failed!
  // 语法失败或尾部未消费时丢弃所有已匹配条目。
  grants.clear();

  if (err) {
    // 尚有输入时指出未消费后缀，否则报告在末尾停止。
    if (iter != end)
      *err << "mgr capability parse failed, stopped at '"
           << std::string(iter, end) << "' of '" << str << "'";
    else
      *err << "mgr capability parse failed, stopped at end of '" << str << "'";
  }

  return false;
}
