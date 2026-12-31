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
#ifndef MDS_AUTH_CAPS_H
#define MDS_AUTH_CAPS_H

#include <cstdint>
#include <iosfwd>
#include <string>
#include <string_view>
#include <vector>

#include "include/encoding.h"
#include "msg/msg_types.h" // for struct entity_addr_t
#include "common/filepath.h"

#include <boost/optional.hpp>

// unix-style capabilities
// 请求掩码描述本次要做的操作，位值与下方授权串的权限位分别定义。
enum {
  // 读取对象时核验读权限。
  MAY_READ	= (1 << 0),
  // 写位还会触发根用户写入限制。
  MAY_WRITE 	= (1 << 1),
  // 执行或搜索目录在授权层要求可读，在模式层检查执行位。
  MAY_EXECUTE	= (1 << 2),
  // 改属主时额外核对新旧用户号。
  MAY_CHOWN	= (1 << 4),
  // 改属组时检查新组是否在允许范围。
  MAY_CHGRP	= (1 << 5),
  // 修改受保护的虚拟属性需要额外授权。
  MAY_SET_VXATTR = (1 << 6),
  // 申请快照操作权限。
  MAY_SNAPSHOT	= (1 << 7),
  // 请求在满盘限制下获得豁免。
  MAY_FULL	= (1 << 8),
};

// what we can do
// 一条授权能提供的操作集合，与该条的适用条件分开保存。
struct MDSCapSpec {
  // 通配标志保留在掩码中，便于区分显式组合和通配授权。
  static const unsigned ALL		= (1 << 0);
  // 读位同时支撑执行请求的授权检查。
  static const unsigned READ		= (1 << 1);
  // 写位决定能否满足请求中的写要求。
  static const unsigned WRITE		= (1 << 2);
  // if the capability permits setting vxattrs (layout, quota, etc)
  // 对应权限字母 p，控制布局、配额等修改。
  static const unsigned SET_VXATTR	= (1 << 3);
  // if the capability permits mksnap/rmsnap
  // 对应权限字母 s，控制快照创建和删除。
  static const unsigned SNAPSHOT	= (1 << 4);
  // if the capability permits to bypass osd full check
  // 对应权限字母 f，允许通过满盘权限检查。
  static const unsigned FULL	        = (1 << 5);
  // if the capability permits access to a specific quarantined dir
  // 小写隔离位用于特定隔离目录。
  static const unsigned Q               = (1 << 6);
  // if the capability permits access to all quarantined dirs
  // 大写隔离位表示更广的隔离访问权限，路径条件仍独立判断。
  static const unsigned Q_PRIME         = (1 << 7);

  // 基础读写组合不含任何扩展操作。
  static const unsigned RW		= (READ|WRITE);
  // 读写附带满盘豁免。
  static const unsigned RWF		= (READ|WRITE|FULL);
  // 读写附带虚拟属性修改。
  static const unsigned RWP		= (READ|WRITE|SET_VXATTR);
  // 读写附带快照操作。
  static const unsigned RWS		= (READ|WRITE|SNAPSHOT);
  // 读写同时允许满盘豁免和虚拟属性修改。
  static const unsigned RWFP		= (READ|WRITE|FULL|SET_VXATTR);
  // 读写同时允许满盘豁免和快照操作。
  static const unsigned RWFS		= (READ|WRITE|FULL|SNAPSHOT);
  // 旧式授权使用此组合，包含属性和快照权限。
  static const unsigned RWPS		= (READ|WRITE|SET_VXATTR|SNAPSHOT);
  // 通配构造展开到这组普通操作，隔离位需另行指定。
  static const unsigned RWFPS		= (READ|WRITE|FULL|SET_VXATTR|SNAPSHOT);

  // 默认掩码为空，尚未授予任何操作。
  MDSCapSpec() = default;
  // 从解析结果构造权限并补齐通配符隐含的位。
  MDSCapSpec(unsigned _caps) : caps(_caps) {
    if (caps & ALL)
      caps |= RWFPS;
    // Q and Q_PRIME are never implied by ALL — quarantine access
    // must be granted explicitly to limit who can access compromised data.
  }

  // 检查通配标志，显式列全普通操作也不等于设置该标志。
  bool allow_all() const {
    return (caps & ALL);
  }
  // 供读请求和会话权限摘要查询。
  bool allow_read() const {
    return (caps & READ);
  }
  // 供写请求和会话权限摘要查询。
  bool allow_write() const {
    return (caps & WRITE);
  }

  // 两个参数表示本次是否要求读、写，两项都未要求时也可通过。
  bool allows(bool r, bool w) const {
    // 通配直接满足这两项基本权限。
    if (allow_all())
      return true;
    // 请求读但本条缺读位时拒绝该组合。
    if (r && !allow_read())
      return false;
    // 写要求独立检查，具有读位不能补足写位。
    if (w && !allow_write())
      return false;
    return true;
  }

  // 检查快照专用位。
  bool allow_snapshot() const {
    return (caps & SNAPSHOT);
  }
  // 检查受保护的虚拟属性修改位。
  bool allow_set_vxattr() const {
    return (caps & SET_VXATTR);
  }
  // 检查满盘豁免位。
  bool allow_full() const {
    return (caps & FULL);
  }
  // check access for specific dir
  // 查询是否显式授予小写隔离权限。
  bool allow_qtine_access() const {
    return (caps & Q);
  }
  // check access for all dirs (superset access to all quarantined dirs)
  // 查询是否显式授予大写隔离权限。
  bool allow_qtine_prime_access() const {
    return (caps & Q_PRIME);
  }

  // 合并时比较完整位集，包含通配标志。
  unsigned get_caps() {
    return caps;
  }

  // 直接替换已构造好的掩码，不重新展开通配位。
  void set_caps(unsigned int _caps) {
    caps = _caps;
  }

  // 生成监视器合并授权时使用的权限串。
  std::string to_string();

private:
  // 零表示尚无权限，构造后可同时含通配和展开后的普通位。
  unsigned caps = 0;
};

// conditions before we are allowed to do it
// 一条授权对文件系统、目录、调用者及根用户写入的限制。
struct MDSCapMatch {
  // 用负值区分不限定身份和普通用户号。
  static const int64_t MDS_AUTH_UID_ANY = -1;

  // 默认条件覆盖任意用户和路径。
  MDSCapMatch() {}

  // 解析器按字段顺序传入条件，路径按会话约定转成相对形式。
  MDSCapMatch(const std::string& fsname_, const std::string& path_,
	      bool root_squash_, int64_t uid_=MDS_AUTH_UID_ANY,
	      const std::vector<gid_t>& gids_={}) {
    fs_name = fsname_;
    path = path_;
    root_squash = root_squash_;
    // 显式零和缺省用户都转为任意用户，不能据此仅匹配根用户。
    uid = (uid_ == 0) ? -1 : uid_;
    gids = gids_;

    // 在保存规则时移除开头的斜杠，减少每次鉴权的转换。
    normalize_path();
  }
  // 复制已保存的条件，保留组列表及路径形式。
  MDSCapMatch(const MDSCapMatch& m) = default;
  // 赋值同步替换全部限制条件。
  MDSCapMatch& operator=(const MDSCapMatch& m) = default;

  // 仅去掉前导斜杠，不解析点分量。
  void normalize_path();

  // 快捷判断只考察用户和路径，不能代替完整匹配。
  bool is_match_all() const
  {
    return uid == MDS_AUTH_UID_ANY && path == "";
  }

  // check whether this grant matches against a given file and caller uid:gid
  // 主组和可选补充组用于匹配指定用户的组限制。
  bool match(std::string_view fs_name,
             std::string_view target_path,
	     const int caller_uid,
	     const int caller_gid,
	     const std::vector<uint64_t> *caller_gid_list) const;

  /**
   * Check whether this path *might* be accessible (actual permission
   * depends on the stronger check in match()).
   *
   * @param target_path filesystem path without leading '/'
   */
  // 目标路径不带前导斜杠，授权目录自身及其后代均可命中。
  bool match_path(std::string_view target_path) const;
  // 按授权语法输出匹配条件。
  std::string to_string();

  // 空名称或星号覆盖任意文件系统，其余名称精确匹配。
  bool match_fs(std::string_view target_fs) const {
    return fs_name == target_fs || fs_name.empty() || fs_name == "*";
  }

  // 按版本一依次编码身份、路径、文件系统和根用户限制。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(uid, bl);
    encode(gids, bl);
    encode(path, bl);
    encode(fs_name, bl);
    encode(root_squash, bl);
    ENCODE_FINISH(bl);
  }

  // 按相同顺序恢复已保存的条件，不再次执行构造时的路径转换。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(1, p);
    decode(uid, p);
    decode(gids, p);
    decode(path, p);
    decode(fs_name, p);
    decode(root_squash, p);
    DECODE_FINISH(p);
  }

  // Require UID to be equal to this, if !=MDS_AUTH_UID_ANY
  // 任意用户会跳过指定用户专用的模式位检查。
  int64_t uid = MDS_AUTH_UID_ANY;
  // 文本解析完成后排序，用于与调用方补充组求交。
  std::vector<gid_t> gids;  // Use these GIDs
  // 保存相对目录前缀，空串表示不限制目录。
  std::string path;  // Require path to be child of this (may be "" or "/" for any)
  // 空串表示未限定文件系统。
  std::string fs_name;
  // 启用后，用户号或主组号为零的写请求不能使用本条授权。
  bool root_squash=false;
};
WRITE_CLASS_ENCODER(MDSCapMatch)

// 会话应答携带的授权摘要，仅含匹配条件和读写标志。
struct MDSCapAuth {
  // 默认构造供解码填充，读取前需写入两个布尔值。
  MDSCapAuth() {}
  // 从单条授权提取客户端可见的读写范围。
  MDSCapAuth(MDSCapMatch m, bool r, bool w) :
    match(m), readable(r), writeable(w) {}

  // 拷贝摘要时连同适用条件一起保留。
  MDSCapAuth(const MDSCapAuth& m) = default;
  // 替换摘要的条件及两个权限标志。
  MDSCapAuth& operator=(const MDSCapAuth& m) = default;

  // 先编码适用范围，再按读、写顺序编码权限。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(match, bl);
    encode(readable, bl);
    encode(writeable, bl);
    ENCODE_FINISH(bl);
  }

  // 接收端按发送顺序重建这条摘要。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(1, p);
    decode(match, p);
    decode(readable, p);
    decode(writeable, p);
    DECODE_FINISH(p);
  }

  // 客户端据此识别路径、身份和根用户限制。
  MDSCapMatch match;
  // 本条是否包含读位。
  bool readable;
  // 本条是否包含写位。
  bool writeable;
};
WRITE_CLASS_ENCODER(MDSCapAuth)

// 一条独立的授权由操作、匹配范围以及可选来源网段组成。
struct MDSCapGrant {
  // 仅提供网段文本时才在构造阶段解析地址。
  MDSCapGrant(const MDSCapSpec &spec_, const MDSCapMatch &match_,
	      boost::optional<std::string> n)
    : spec(spec_), match(match_) {
    if (n) {
      // 保留原文以区分未指定和指定了无效网段。
      network = *n;
      parse_network();
    }
  }
  // 空规则默认不授予读写权限。
  MDSCapGrant() {}

  // 由网段文本刷新地址、前缀和有效性。
  void parse_network();
  // 输出合并时使用的授权文本。
  std::string to_string();

  // 本条可满足的操作位。
  MDSCapSpec spec;
  // 本条生效所需的路径和身份条件。
  MDSCapMatch match;

  // 空串跳过来源地址检查。
  std::string network;

  // 已解析的网络地址，供地址包含判断复用。
  entity_addr_t network_parsed;
  // 网络前缀长度以位计。
  unsigned network_prefix = 0;
  // 非空网段解析失败时整条授权失效。
  bool network_valid = true;
};

// 会话持有的授权集合，逐条决定元数据操作能否通过。
class MDSAuthCaps
{
public:
  // 新对象尚无可命中的授权。
  MDSAuthCaps() = default;

  // this ctor is used by spirit/phoenix
  // 解析器将整组结果复制进对象。
  explicit MDSAuthCaps(const std::vector<MDSCapGrant>& grants_) : grants(grants_) {}

  // 撤去所有规则，后续检查找不到可用授权。
  void clear() {
    grants.clear();
  }

  // 用默认条件的通配规则替换现有授权。
  void set_allow_all();
  // 解析失败清空规则，可选输出流接收错误说明。
  bool parse(std::string_view str, std::ostream *err);
  // 按文件系统和路径合入一条监视器授权。
  bool merge_one_cap_grant(MDSCapGrant ng);
  // 每条都尝试合入，返回是否需要走更新流程。
  bool merge(MDSAuthCaps newcaps);

  // 供调用方快速判断是否含通配权限且不限用户和路径。
  bool allow_all() const;
  // whether any grant is limited to a path, i.e. is_capable() looks at it
  // 任一规则限定路径时，会话需要构造对象路径。
  bool path_restricted() const;
  // 结合对象属性、请求身份、操作掩码、来源和隔离要求进行完整检查。
  bool is_capable(std::string_view fs_name,
                  std::string_view inode_path,
		  uid_t inode_uid, gid_t inode_gid, unsigned inode_mode,
		  uid_t uid, gid_t gid, const std::vector<uint64_t> *caller_gid_list,
		  unsigned mask, uid_t new_uid, gid_t new_gid,
		  const entity_addr_t& addr, std::string_view trimmed_inode_path,
                  bool check_quarantine_access) const;
  // 仅预筛挂载根能否落在某条授权内。
  bool path_capable(std::string_view inode_path) const;

  // 文件系统级预检按任一读写位命中返回，不核对具体对象。
  bool fs_name_capable(std::string_view fs_name, unsigned mask) const {
    // 通配快捷路径先于逐条文件系统检查。
    if (allow_all()) {
      return true;
    }

    // 遍历所有授权，只有文件系统适用的条目才参与读写判断。
    for (const MDSCapGrant &g : grants) {
      if (g.match.match_fs(fs_name)) {
	// 请求包含读且该条可读时立即通过。
	if (mask & MAY_READ && g.spec.allow_read()) {
	  return true;
	}

	// 即使读未命中，写位命中也可通过这项预检。
	if (mask & MAY_WRITE && g.spec.allow_write()) {
	  return true;
	}
      }
    }

    return false;
  }

  // 向已有应答列表追加每条授权的读写摘要。
  void get_cap_auths(std::vector<MDSCapAuth> *cap_auths)
  {
    for (const auto& grant : grants) {
      // 复制匹配条件和两个布尔值，来源网段和扩展位不在摘要中。
      cap_auths->emplace_back(MDSCapAuth(grant.match,
                                grant.spec.allow_read(),
                                grant.spec.allow_write()));
    }
  }

  // 会话建立时据此检查客户端能否支持根用户限制。
  bool root_squash_in_caps(std::string_view fs_name) const {
    for (const MDSCapGrant& g : grants) {
      // 只要当前文件系统有一条启用限制就返回真，不再筛选目录。
      if (g.match.match_fs(fs_name)) {
        if (g.match.root_squash) {
          return true;
        }
      }
    }
    return false;
  }

  // 发放能力前按文件系统和路径预查是否存在隔离授权。
  bool quarantine_access_in_caps(std::string_view fs_name, std::string_view path) const {
    for (const MDSCapGrant& g : grants) {
      // 排除只适用于其他文件系统的授权。
      if (g.match.match_fs(fs_name)) {
        // Check if this grant has quarantine access
        // 两种隔离位均缺失时继续寻找其他规则。
        if (!(g.spec.allow_qtine_access() || g.spec.allow_qtine_prime_access())) {
          continue;
        }
        
        // Check if the path matches this grant
        // Handle empty or root path specially
        // 根目录没有可回溯的父分量，直接用空相对路径检查。
        if (path.empty() || path == "/") {
          if (g.match.match_path("")) {
            return true;
          }
          continue;
        }
        
        // 将传入路径拆成可逐级弹出的目录项。
        filepath fp(path);
        // 优先检查当前路径，命中后不再向上查找。
        bool path_matched = g.match.match_path(fp.get_path()); // Check current path
        
        // If not matched, try parent paths
        // 每轮去掉最后一个目录项，直到命中或根路径也已检查。
        while (!path_matched && fp.depth()) {
          fp.pop_dentry();
          path_matched = g.match.match_path(fp.get_path());
        }
        
        // 任一候选路径命中即可结束此次预查。
        if (path_matched) {
          return true;
        }
      }
    }
    return false;
  }

  friend std::ostream &operator<<(std::ostream &out, const MDSAuthCaps &cap);
  // 返回可供监视器写回的整组授权文本。
  std::string to_string();
private:
  // 保留输入顺序，鉴权逐条尝试，合并按首个同键项更新。
  std::vector<MDSCapGrant> grants;
};

std::ostream &operator<<(std::ostream &out, const MDSCapMatch &match);
std::ostream &operator<<(std::ostream &out, const MDSCapAuth &auth);
std::ostream &operator<<(std::ostream &out, const MDSCapSpec &spec);
std::ostream &operator<<(std::ostream &out, const MDSCapGrant &grant);
std::ostream &operator<<(std::ostream &out, const MDSAuthCaps &cap);

#endif // MDS_AUTH_CAPS_H
