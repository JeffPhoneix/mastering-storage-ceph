// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "MDSAuthCaps.h"

#include <boost/spirit/include/qi.hpp>
#include <boost/phoenix/operator.hpp>
#include <boost/phoenix.hpp>

#include "common/debug.h"
#include "mdstypes.h"
#include "include/ipaddr.h"

#define dout_subsys ceph_subsys_mds

#undef dout_prefix
#define dout_prefix *_dout << "MDSAuthCap "

// Define static const members for MDSCapSpec
const unsigned MDSCapSpec::ALL;
const unsigned MDSCapSpec::READ;
const unsigned MDSCapSpec::WRITE;
const unsigned MDSCapSpec::SET_VXATTR;
const unsigned MDSCapSpec::SNAPSHOT;
const unsigned MDSCapSpec::FULL;
const unsigned MDSCapSpec::Q;
const unsigned MDSCapSpec::Q_PRIME;
const unsigned MDSCapSpec::RW;
const unsigned MDSCapSpec::RWF;
const unsigned MDSCapSpec::RWP;
const unsigned MDSCapSpec::RWS;
const unsigned MDSCapSpec::RWFP;
const unsigned MDSCapSpec::RWFS;
const unsigned MDSCapSpec::RWPS;
const unsigned MDSCapSpec::RWFPS;

using std::ostream;
using std::string;
using std::vector;
using std::string_view;
namespace qi = boost::spirit::qi;
namespace ascii = boost::spirit::ascii;
namespace phoenix = boost::phoenix;

// 将授权文本解析成有序的规则列表，每条规则独立参与鉴权。
template <typename Iterator>
struct MDSCapParser : qi::grammar<Iterator, MDSAuthCaps()>
{
  // 从整组授权开始解析，子规则负责把各字段绑定到构造参数。
  MDSCapParser() : MDSCapParser::base_type(mdscaps)
  {
    using qi::attr;
    using qi::bool_;
    using qi::char_;
    using qi::int_;
    using qi::uint_;
    using qi::lexeme;
    using qi::alnum;
    using qi::_val;
    using qi::_1;
    using qi::_2;
    using qi::_3;
    using qi::_4;
    using qi::_5;
    using qi::eps;
    using qi::lit;

    // 字段分隔至少需要一个空格、换行或制表符。
    spaces = +(lit(' ') | lit('\n') | lit('\t'));

    // 引号内允许空格，遇到同类引号即结束路径。
    quoted_path %=
      lexeme[lit("\"") >> *(char_ - '"') >> '"'] | 
      lexeme[lit("'") >> *(char_ - '\'') >> '\''];
    // 无引号时限制字符集，避免把下一字段或规则分隔符吞进路径。
    unquoted_path %= +char_("a-zA-Z0-9_./-");
    // 这里只筛选地址字符，网段和前缀是否合法留给地址解析器。
    network_str %= +char_("/.:a-fA-F0-9][");
    // 文件系统名的文本规则不接受星号，省略该字段可匹配任意文件系统。
    fs_name_str %= +char_("a-zA-Z0-9_.-");

    // 可选字段连同前导空白一起匹配，缺失路径保留空串。
    path %= -(spaces >> lit("path") >> lit('=') >> (quoted_path | unquoted_path));
    // 未提供用户时无符号属性取零，构造匹配条件时转为任意用户。
    uid %= -(spaces >> lit("uid") >> lit('=') >> uint_);
    // 组号间的逗号后必须还有数字，否则可由外层规则作为授权分隔符消费。
    uintlist %= (uint_ % lit(','));
    // 整个组列表可以省略，写出字段时至少需要一个组号。
    gidlist %= -(spaces >> lit("gids") >> lit('=') >> uintlist);
    // 文件系统范围在组合规则中排在路径之前。
    fs_name %= -(spaces >> lit("fsname") >> lit('=') >> fs_name_str);
    // 只有出现关键字才把限制标志置真。
    root_squash %= -(spaces >> lit("root_squash") >> attr(true));
    // 各条件虽可省略，但出现时必须遵守这里的先后次序。
    match = (fs_name >> path >> root_squash >> uid >> gidlist)[_val = phoenix::construct<MDSCapMatch>(_1, _2, _3, _4, _5)];

    // capspec = * | r[w][f][p][q][Q][s]
#if 0
    capspec = spaces >> (
        lit("*")[_val = MDSCapSpec(MDSCapSpec::ALL)]
        |
        lit("all")[_val = MDSCapSpec(MDSCapSpec::ALL)]
        |
        (lit("rwfps"))[_val = MDSCapSpec(MDSCapSpec::RWFPS)]
        |
        (lit("rwps"))[_val = MDSCapSpec(MDSCapSpec::RWPS)]
        |
        (lit("rwfp"))[_val = MDSCapSpec(MDSCapSpec::RWFP)]
        |
        (lit("rwfs"))[_val = MDSCapSpec(MDSCapSpec::RWFS)]
        |
        (lit("rwp"))[_val = MDSCapSpec(MDSCapSpec::RWP)]
        |
        (lit("rws"))[_val = MDSCapSpec(MDSCapSpec::RWS)]
        |
        (lit("rwf"))[_val = MDSCapSpec(MDSCapSpec::RWF)]
        |
        (lit("rw"))[_val = MDSCapSpec(MDSCapSpec::RW)]
        |
        (lit("r"))[_val = MDSCapSpec(MDSCapSpec::READ)]
        );
#endif
    // 每次解析一条权限串都从通配符或读权限重新初始化局部掩码。
    capspec = spaces >> (
        lit("*")[qi::_a = MDSCapSpec::ALL]
        |
        lit("all")[qi::_a = MDSCapSpec::ALL]
        |
        (
         // 普通权限必须以读开头，后续每个字母至多消费一次。
         lit('r')[qi::_a = MDSCapSpec::READ] >>
         (-lit('w')[qi::_a |= MDSCapSpec::WRITE] >>
          -lit('f')[qi::_a |= MDSCapSpec::FULL] >>
          -lit('p')[qi::_a |= MDSCapSpec::SET_VXATTR] >>
          // 同时给出两种隔离权限时，实际语法要求大写在前。
          -lit('Q')[qi::_a |= MDSCapSpec::Q_PRIME] >>
          -lit('q')[qi::_a |= MDSCapSpec::Q] >>
          -lit('s')[qi::_a |= MDSCapSpec::SNAPSHOT]
         )
        )
      // 将本条累积的位交给权限对象构造，通配符在构造时展开。
      )[_val = qi::_a];

    // 网段位于所有匹配条件之后，缺省时构造不限定来源的规则。
    grant = lit("allow") >> (capspec >> match >>
			     -(spaces >> lit("network") >> spaces >> network_str))
      [_val = phoenix::construct<MDSCapGrant>(_1, _2, _3)];
    // 分号和逗号都能分隔授权，分隔符两旁这里仅消费普通空格。
    grants %= (grant % (*lit(' ') >> (lit(';') | lit(',')) >> *lit(' ')));
    // 把整个列表一次交给授权对象，调用方还要检查输入是否耗尽。
    mdscaps = grants  [_val = phoenix::construct<MDSAuthCaps>(_1)]; 
  }
  // 空白规则只消费字符，不向构造函数传值。
  qi::rule<Iterator> spaces;
  // 路径和网段先保留文本，后续分别做路径处理和地址解析。
  qi::rule<Iterator, string()> quoted_path, unquoted_path, network_str;
  // 条件中的文件系统和路径均以字符串传递。
  qi::rule<Iterator, string()> fs_name_str, fs_name, path;
  // 布尔属性记录是否对零用户或零主组限制写入。
  qi::rule<Iterator, bool()> root_squash;
  // 局部掩码只在本次权限规则求值期间有效。
  qi::rule<Iterator, MDSCapSpec(), qi::locals<unsigned>> capspec;
  // 用户号按无符号数读入，再由匹配对象容纳负值哨兵。
  qi::rule<Iterator, uint32_t()> uid;
  // 保存逗号分隔的原始组号序列。
  qi::rule<Iterator, vector<uint32_t>() > uintlist;
  // 可选组条件把整组编号交给匹配对象。
  qi::rule<Iterator, vector<uint32_t>() > gidlist;
  // 匹配条件与操作权限分别解析。
  qi::rule<Iterator, MDSCapMatch()> match;
  // 单条授权还可带独立的来源网段。
  qi::rule<Iterator, MDSCapGrant()> grant;
  // 保留规则顺序供逐条鉴权和合并使用。
  qi::rule<Iterator, vector<MDSCapGrant>()> grants;
  // 起始规则直接产出可供会话保存的授权集合。
  qi::rule<Iterator, MDSAuthCaps()> mdscaps;
};

// 将授权路径转换为会话检查使用的相对形式，仅移除开头的斜杠。
void MDSCapMatch::normalize_path()
{
  // drop any leading /
  // 全部由斜杠组成的根路径会变为空串，内部重复分隔符和点分量保持原样。
  while (path.length() && path[0] == '/') {
    path = path.substr(1);
  }

  // drop dup //
  // drop .
  // drop ..
}

// 判断单条授权的文件系统、身份和路径条件，操作位由外层另查。
bool MDSCapMatch::match(string_view fs_name,
                        string_view target_path,
			const int caller_uid,
			const int caller_gid,
			const vector<uint64_t> *caller_gid_list) const
{
  // 先排除同名路径位于其他文件系统的情形。
  if (!match_fs(fs_name)) {
    return false;
  }

  // 只有指定用户时才检查组列表，单列组号无法在这里限制任意用户。
  if (uid != MDS_AUTH_UID_ANY) {
    // 指定用户必须本人命中，组成员身份不能替代用户号。
    if (uid != caller_uid)
      return false;
    // 未限定组时无需调用方提供补充组。
    if (!gids.empty()) {
      bool gid_matched = false;
      // 主组命中即可，不要求所有补充组都获准。
      if (std::find(gids.begin(), gids.end(), caller_gid) != gids.end())
	gid_matched = true;
      // 主组未命中且请求提供补充组时再逐个查找。
      else if (caller_gid_list) {
	for (auto i = caller_gid_list->begin(); i != caller_gid_list->end(); ++i) {
	  // 任一交集即可结束身份筛选，稍后还要收窄可用于模式检查的组。
	  if (std::find(gids.begin(), gids.end(), *i) != gids.end()) {
	    gid_matched = true;
	    break;
	  }
	}
      }
      // 两种来源均未命中时放弃这条授权。
      if (!gid_matched)
	return false;
    }
  }

  // 身份通过后仍须位于授权目录或其子树内。
  if (!match_path(target_path)) {
    return false;
  }

  return true;
}

// 按完整路径分量比较，目标由调用方预先去掉开头的斜杠。
bool MDSCapMatch::match_path(string_view target_path) const
{
  // 只裁剪副本，保留原授权文本供后续合并比较。
  string _path = path;
  // drop any tailing /
  // 反复缩短前缀，忽略授权末尾任意多个斜杠。
  while (_path.length() && _path[_path.length() - 1] == '/') {
    _path = path.substr(0, _path.length() - 1);
  }

  // 空前缀覆盖根及所有子路径。
  if (_path.length()) {
    // 目标必须从授权前缀开始，在路径中间出现同名目录不足以命中。
    if (target_path.find(_path) != 0)
      return false;
    /* In case target_path.find(_path) == 0 && target_path.length() == _path.length():
     *  path=/foo  _path=/foo target_path=/foo     --> match
     *  path=/foo/ _path=/foo target_path=/foo     --> match
     *
     * In case target_path.find(_path) == 0 && target_path.length() > _path.length():
     *  path=/foo/ _path=/foo target_path=/foo/    --> match
     *  path=/foo  _path=/foo target_path=/foo/    --> match
     *  path=/foo/ _path=/foo target_path=/foo/d   --> match
     *  path=/foo  _path=/foo target_path=/food    --> mismatch
     *
     * All the other cases                         --> mismatch
     */
    // 前缀后还有字符时必须紧接分隔符，避免把同名前缀的兄弟目录放行。
    if (target_path.length() > _path.length() &&
	target_path[_path.length()] != '/')
      return false;
  }

  return true;
}

// 缓存地址、前缀位数与解析结果，非空网段无效时鉴权会跳过该条。
void MDSCapGrant::parse_network()
{
  network_valid = ::parse_network(network.c_str(), &network_parsed,
				  &network_prefix);
}

/**
 * Is the client *potentially* able to access this path?  Actual
 * permission will depend on uids/modes in the full is_capable.
 */
// 挂载根预检查只判断是否存在覆盖该路径的规则。
bool MDSAuthCaps::path_capable(string_view inode_path) const
{
  // 任意一条覆盖即可继续建立会话，具体操作仍要单独授权。
  for (const auto &i : grants) {
    if (i.match.match_path(inode_path)) {
      return true;
    }
  }

  return false;
}

/**
 * For a given filesystem path, query whether this capability carries`
 * authorization to read or write.
 *
 * This is true if any of the 'grant' clauses in the capability match the
 * requested path + op.
 */
// 用完整路径与请求身份逐条鉴权，裁短的路径仅用于日志。
bool MDSAuthCaps::is_capable(string_view fs_name,
                             string_view inode_path,
			     uid_t inode_uid, gid_t inode_gid,
			     unsigned inode_mode,
			     uid_t caller_uid, gid_t caller_gid,
			     const vector<uint64_t> *caller_gid_list,
			     unsigned mask,
			     uid_t new_uid, gid_t new_gid,
			     const entity_addr_t& addr,
			     string_view trimmed_inode_path,
                             bool check_quarantine_access) const
{
  ldout(g_ceph_context, 10) << __func__ << " fs_name " << fs_name
		 << " inode(path /" << trimmed_inode_path
		 << " owner " << inode_uid << ":" << inode_gid
		 << " mode 0" << std::oct << inode_mode << std::dec
		 << ") by caller " << caller_uid << ":" << caller_gid
// << "[" << caller_gid_list << "]";
		 << " mask " << mask
		 << " new " << new_uid << ":" << new_gid
		 << " cap: " << *this << dendl;

  // 每轮从一条完整授权重新判断，不能拼接多条规则的权限位。
  for (const auto& grant : grants) {
    // 指定网段后，解析失败和来源地址不在范围内都会淘汰本条。
    if (grant.network.size() &&
	(!grant.network_valid ||
	 !network_contains(grant.network_parsed,
			   grant.network_prefix,
			   addr))) {
      continue;
    }

    // 目录搜索等执行请求也要求读授权，同时申请读写时两位都要满足。
    if (grant.match.match(fs_name, inode_path, caller_uid, caller_gid, caller_gid_list) &&
	grant.spec.allows(mask & (MAY_READ|MAY_EXECUTE), mask & MAY_WRITE)) {
      // a grant without q/Q cannot reach a quarantined inode; try the
      // remaining grants since one of them may carry quarantine access.
      // 调用方要求隔离访问时，普通通配授权也必须让位给带隔离位的规则。
      if (check_quarantine_access &&
          !grant.spec.allow_qtine_access() &&
          !grant.spec.allow_qtine_prime_access()) {
        continue;
      }
      // 限制只针对含写位且用户或主组为零的请求，仍可尝试其他授权。
      if (grant.match.root_squash && ((caller_uid == 0) || (caller_gid == 0)) &&
          (mask & MAY_WRITE)) {
	    continue;
      }
      // we have a match; narrow down GIDs to those specifically allowed here
      // 每条授权重新构造有效组，避免沿用上一条放行的组号。
      vector<uint64_t> gids;
      // 主组也必须明确列在授权中才参与后面的属组判断。
      if (std::find(grant.match.gids.begin(), grant.match.gids.end(), caller_gid) !=
	  grant.match.gids.end()) {
	gids.push_back(caller_gid);
      }
      // 补充组指针可为空，求交依赖两个输入均已排序。
      if (caller_gid_list) {
	std::set_intersection(grant.match.gids.begin(), grant.match.gids.end(),
			      caller_gid_list->begin(), caller_gid_list->end(),
			      std::back_inserter(gids));
	// 合并主组和补充组后重新排序，保留可能重复的组号。
	std::sort(gids.begin(), gids.end());
      }
      
      // Spec is non-allowing if caller asked for set pool but spec forbids it
      // 布局、配额等虚拟属性的修改还需专门权限。
      if (mask & MAY_SET_VXATTR) {
        if (!grant.spec.allow_set_vxattr()) {
          continue;
        }
      }

      // 创建或删除快照时，普通写权限不能替代快照位。
      if (mask & MAY_SNAPSHOT) {
        if (!grant.spec.allow_snapshot()) {
          continue;
        }
      }

      // 请求绕过满盘限制时核验对应授权位。
      if (mask & MAY_FULL) {
        if (!grant.spec.allow_full()) {
          continue;
        }
      }

      // check unix permissions?
      // 任意用户规则通过前置检查即可返回，后面的属主变更和模式位检查只对指定用户执行。
      if (grant.match.uid == MDSCapMatch::MDS_AUTH_UID_ANY) {
        return true;
      }

      // chown/chgrp
      // 指定用户只能把本人拥有的对象继续设为本人所有。
      if (mask & MAY_CHOWN) {
	if (new_uid != caller_uid ||   // you can't chown to someone else
	    inode_uid != caller_uid) { // you can't chown from someone else
	  continue;
	}
      }
      // 改组要求调用者拥有对象，且新组属于本条授权筛出的有效组。
      if (mask & MAY_CHGRP) {
	// you can only chgrp *to* one of your groups... if you own the file.
	if (inode_uid != caller_uid ||
	    std::find(gids.begin(), gids.end(), new_gid) ==
	    gids.end()) {
	  continue;
	}
      }

      // 属主只检查属主位，缺少权限时不会退回较宽的属组或其他人权限。
      if (inode_uid == caller_uid) {
        // 只核验请求指定的读、写、执行位，所需各位必须同时满足。
        if ((!(mask & MAY_READ) || (inode_mode & S_IRUSR)) &&
	    (!(mask & MAY_WRITE) || (inode_mode & S_IWUSR)) &&
	    (!(mask & MAY_EXECUTE) || (inode_mode & S_IXUSR))) {
          return true;
        }
      // 非属主仅在有效组覆盖对象属组时使用组权限。
      } else if (std::find(gids.begin(), gids.end(),
			   inode_gid) != gids.end()) {
        if ((!(mask & MAY_READ) || (inode_mode & S_IRGRP)) &&
	    (!(mask & MAY_WRITE) || (inode_mode & S_IWGRP)) &&
	    (!(mask & MAY_EXECUTE) || (inode_mode & S_IXGRP))) {
          return true;
        }
      } else {
        // 两种身份均不匹配时使用其他人权限。
        if ((!(mask & MAY_READ) || (inode_mode & S_IROTH)) &&
	    (!(mask & MAY_WRITE) || (inode_mode & S_IWOTH)) &&
	    (!(mask & MAY_EXECUTE) || (inode_mode & S_IXOTH))) {
          return true;
        }
      }
    }
  }

  // 所有规则都未通过，会话层据此返回访问拒绝错误。
  return false;
}

// 用一条无匹配限制的通配授权替换旧集合，仍不隐含隔离权限。
void MDSAuthCaps::set_allow_all()
{
    grants.clear();
    grants.push_back(MDSCapGrant(MDSCapSpec(MDSCapSpec::ALL), MDSCapMatch(),
				 {}));
}

// 仅接受完整解析的授权串，失败后对象不保留任何授权。
bool MDSAuthCaps::parse(string_view str, ostream *err)
{
  // Special case for legacy caps
  // 旧式单独的 allow 等价于读写、虚拟属性和快照权限，不含满盘豁免。
  if (str == "allow") {
    grants.clear();
    grants.push_back(MDSCapGrant(MDSCapSpec(MDSCapSpec::RWPS), MDSCapMatch(),
				 {}));
    return true;
  }

  // 保存未消费区间，既用于判定尾随内容也用于定位错误。
  auto iter = str.begin();
  auto end = str.end();
  MDSCapParser<decltype(iter)> g;

  // 解析器可能只接受合法前缀，因此还必须检查迭代器已到末尾。
  bool r = qi::phrase_parse(iter, end, g, ascii::space, *this);
  if (r && iter == end) {
    // 对每条规则准备组交集所需的顺序并刷新网段解析结果。
    for (auto& grant : grants) {
      std::sort(grant.match.gids.begin(), grant.match.gids.end());
      // 网段无效只记入规则，语法解析仍可成功。
      grant.parse_network();
    }
    return true;
  } else {
    // Make sure no grants are kept after parsing failed!
    // 连同已解析的前缀一起清空，避免错误输入留下部分权限。
    grants.clear();

    // 调用方可以不接收错误文本，布尔失败结果保持一致。
    if (err) {
      // 根据剩余文本是否还含授权关键字选择提示，不能据此精确定位语法原因。
      if (string(iter, end).find("allow") != string::npos) {
       *err << "Permission flags in MDS capability string must be '*' or "
	    << "'all' or must start with 'r'";
      } else {
       *err << "mds capability parse failed, stopped at '"
            << string(iter, end) << "' of '" << str << "'";
      }
    }
    return false; 
  }
}

/* Check if the "cap grant" is already present in this cap object. If it is,
 * return false. If not, add it and return true.
 *
 * ng = new grant, new mds cap grant.
 */
// 按文件系统名和路径查找首个对应项，返回值供监视器决定是否走更新流程。
bool MDSAuthCaps::merge_one_cap_grant(MDSCapGrant ng)
{
  // check if "ng" is already present in this cap object.
  for (auto& g : grants) {
    // 此处按保存的路径逐字比较，不使用子树匹配，也不以用户和网段为键。
    if (g.match.fs_name == ng.match.fs_name && g.match.path == ng.match.path) {
      // 仅权限位和根用户限制也一致时直接报告无需更新。
      if (g.spec.get_caps() == ng.spec.get_caps() &&
	  g.match.root_squash == ng.match.root_squash) {
	// Since all components of MDS caps (fsname, path, perm/spec and
	// root_squash) matched, it means cap same as "ng" is present in MDS
	// cap grant list. No need to look further in MDS cap grant list.
	// No update is required. Maintain idempotency.
	return false;
       }

      // fsname and path match but perm/spec is different. update the cap
      // with new perm/spec.
      // 新掩码整体替换旧值，不对两组权限求并集。
      if (g.spec.get_caps() != ng.spec.get_caps()) {
	g.spec.set_caps(ng.spec.get_caps());
      }

      // fsname and path match but value of root_squash is different. update
      // its value.
      if (g.match.root_squash != ng.match.root_squash) {
	// "fs authorize" command is not allowed to deduct caps. so, we can add
	// but not remove root_squash from MDS auth caps.
	// 已启用的根用户限制不会因新规则省略它而关闭。
	if (g.match.root_squash == false) {
	  g.match.root_squash = ng.match.root_squash;
	}
      }

      // Since fsname and path matched and either perm/spec or root_squash
      // or both has been updated, cap from "ng" has been incorporated
      // into this cap grant list. Time to return.
      // 即使唯一差异是试图关闭已有的限制，这里仍返回真。
      return true;
    }
  }

  // Since a cap grant like "ng" is absent in this cap object's grant list,
  // add "ng" to the cap grant list.
  // 新增时只重建权限、文件系统、路径和根用户限制，未复制用户、组和网段。
  grants.push_back(MDSCapGrant(
    MDSCapSpec(ng.spec.get_caps()),
    MDSCapMatch(ng.match.fs_name, ng.match.path, ng.match.root_squash),
    {}));

  return true;
}

/* User can pass one or MDS caps that it wishes to add to entity's keyring.
 * Merge all of these caps one by one. Return value indicates whether or not
 * AuthMonitor must update the entity's keyring.
 *
 * If all caps do not merge (that is, underlying helper method returns false
 * after attempting merge), no update is required. Return false so that
 * AuthMonitor doesn't run the update procedure for caps.
 *
 * If even one cap is merged (that is, underlying method returns true even
 * once), an update to the entity's keyring is required. Return true so that
 * AuthMonitor runs the update procedure.
 */
// 将整批规则合入当前集合，汇总是否有任一项报告需要更新。
bool MDSAuthCaps::merge(MDSAuthCaps newcaps)
{
  bool were_caps_merged = false;

  // 按输入顺序处理，同一路径的后续规则会看到前一次合并结果。
  for (auto& ng : newcaps.grants) {
      // 使用按位或赋值，已有成功项时仍会执行后续合并。
      were_caps_merged |= merge_one_cap_grant(ng);
  }

  return were_caps_merged;
}

// 为监视器写回授权文本按语法顺序拼出非空条件。
string MDSCapMatch::to_string()
{
  string str = "";

  if (!fs_name.empty())   { str += " fsname=" + fs_name; }
  if (!path.empty())   { str += " path=" + path; }
  if (root_squash)   { str += " root_squash"; }
  if (uid != MDS_AUTH_UID_ANY) { str += " uid=" + std::to_string(uid); }
  // 组号共用一个字段，仅在相邻数字间插入逗号。
  if (!gids.empty()) {
    str += " gids=";
    for (size_t i = 0; i < gids.size(); ++i) {
      str += std::to_string(gids[i]);
      if (i < gids.size() - 1) {
	str += ",";
      }
    }
  }

  return str;
}

// 按解析器接受的顺序输出权限字母，通配掩码单独输出星号。
string MDSCapSpec::to_string()
{
  string str = "";

  if (allow_all()) {
    str += "*";
  } else {
    if (allow_read()) { str +="r"; }
    if (allow_write()) { str +="w"; }
    if (allow_full()) { str +="f"; }
    if (allow_set_vxattr()) { str +="p"; }
    if (allow_qtine_prime_access()) { str +="Q"; }
    if (allow_qtine_access()) { str +="q"; }
    if (allow_snapshot()) { str +="s"; }
  }

  return str;
}

// 合并写回使用权限与匹配条件，这条文本路径没有附加来源网段。
string MDSCapGrant::to_string()
{
  return "allow " + spec.to_string() + match.to_string();
}

// 将授权列表还原成逗号分隔的规则串。
string MDSAuthCaps::to_string()
{
  string str = "";

  // 保持当前次序，最后一条之后不再加入分隔符。
  for (size_t i = 0; i < grants.size(); ++i) {
    str += grants[i].to_string();
    if (i < grants.size() - 1)
      str += ", ";
  }

  return str;
}

// 会话据此决定是否需要沿父目录项构造完整路径。
bool MDSAuthCaps::path_restricted() const
{
  // 只要一条规则限定路径就需要构造，即使另有不限路径的规则。
  for (const auto& grant : grants) {
    if (!grant.match.path.empty()) {
      return true;
    }
  }

  return false;
}

// 判断是否存在任意用户、空路径且带通配位的授权。
bool MDSAuthCaps::allow_all() const
{
  for (const auto& grant : grants) {
    // 此快捷判断不核对文件系统、来源地址或隔离权限。
    if (grant.match.is_match_all() && grant.spec.allow_all()) {
      return true;
    }
  }

  return false;
}


ostream &operator<<(ostream &out, const MDSCapMatch &match)
{
  if (!match.fs_name.empty()) {
    out << " fsname=" << match.fs_name;
  }
  if (match.path.length()) {
    out << " path=\"/" << match.path << "\"";
  }
  if (match.root_squash) {
    out << " root_squash";
  }
  if (match.uid != MDSCapMatch::MDS_AUTH_UID_ANY) {
    out << " uid=" << match.uid;
    if (!match.gids.empty()) {
      out << " gids=";
      bool first = true;
      for (const auto& gid : match.gids) {
	if (!first)
	  out << ',';
	out << gid;
        first = false;
      }
    }
  }

  return out;
}


ostream &operator<<(ostream &out, const MDSCapSpec &spec)
{
  if (spec.allow_all()) {
    out << "*";
  } else {
    if (spec.allow_read()) {
      out << "r";
    }
    if (spec.allow_write()) {
      out << "w";
    }
    if (spec.allow_full()) {
      out << "f";
    }
    if (spec.allow_set_vxattr()) {
      out << "p";
    }
    if (spec.allow_qtine_prime_access()) {
      out << "Q";
    }
    if (spec.allow_qtine_access()) {
      out << "q";
    }
    if (spec.allow_snapshot()) {
      out << "s";
    }
  }

  return out;
}


ostream &operator<<(ostream &out, const MDSCapGrant &grant)
{
  out << "allow ";
  out << grant.spec;
  out << grant.match;
  if (grant.network.size()) {
    out << " network " << grant.network;
  }
  return out;
}


ostream &operator<<(ostream &out, const MDSAuthCaps &cap)
{
  out << "MDSAuthCaps[";
  for (size_t i = 0; i < cap.grants.size(); ++i) {
    out << cap.grants[i];
    if (i < cap.grants.size() - 1) {
      out << ", ";
    }
  }
  out << "]";

  return out;
}

ostream &operator<<(ostream &out, const MDSCapAuth &auth)
{
  out << "MDSCapAuth(" << auth.match << "readable="
      << auth.readable << ", writeable=" << auth.writeable << ")";
  return out;
}
