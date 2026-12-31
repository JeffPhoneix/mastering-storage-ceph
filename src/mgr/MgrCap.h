// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MGRCAP_H
#define CEPH_MGRCAP_H

#include <iosfwd>
#include <map>
#include <string>

#include "include/common_fwd.h"
#include "include/types.h"
#include "common/entity_name.h"
#include "msg/msg_types.h" // for struct entity_addr_t

// 命令声明需要读取时检查此位。
static const __u8 MGR_CAP_R     = (1 << 1);      // read
// 写权限可与其他匹配条目的权限合并。
static const __u8 MGR_CAP_W     = (1 << 2);      // write
// 执行权限单独检查，读写组合不自动包含执行。
static const __u8 MGR_CAP_X     = (1 << 3);      // execute
// 通配掩码覆盖全部权限位，可与显式的读写执行组合区分。
static const __u8 MGR_CAP_ANY   = 0xff;          // *

// 将解析得到的权限位封装为可用于授权累加的值。
struct mgr_rwxa_t {
  // 初始没有任何权限，不匹配的条目也返回零。
  __u8 val = 0U;

  // 默认构造用于从空权限开始汇总。
  mgr_rwxa_t() {}
  // 从明确的权限掩码构造单项授权。
  explicit mgr_rwxa_t(__u8 v) : val(v) {}

  // 将按位合并的结果写回当前掩码。
  mgr_rwxa_t& operator=(__u8 v) {
    val = v;
    return *this;
  }
  // 转回字节，供按位检查各项操作要求。
  operator __u8() const {
    return val;
  }
};

std::ostream& operator<<(std::ostream& out, const mgr_rwxa_t& p);

// 约束请求中某个具名参数的值，参数缺失也会匹配失败。
struct MgrCapGrantConstraint {
  // 语法解析时记录运算符，校验时据此选择比较方式。
  enum MatchType {
    // 未指定匹配方式时，校验按不匹配处理。
    MATCH_TYPE_NONE,
    // 要求参数完整等于指定字符串。
    MATCH_TYPE_EQUAL,
    // 要求参数从首字符开始包含指定前缀。
    MATCH_TYPE_PREFIX,
    // 扩展正则表达式必须匹配完整参数值。
    MATCH_TYPE_REGEX
  };

  // 默认类型不能作为放宽参数限制的通配符。
  MatchType match_type = MATCH_TYPE_NONE;
  // 保存比较文本或正则模式，正则在校验时编译。
  std::string value;

  // 先构造空约束，供解析器填入匹配类型和值。
  MgrCapGrantConstraint() {}
  // 直接构造时同时指定比较规则和比较文本。
  MgrCapGrantConstraint(MatchType match_type, std::string value)
    : match_type(match_type), value(value) {
  }
};

std::ostream& operator<<(std::ostream& out, const MgrCapGrantConstraint& c);

// 一条授权按目标、参数和来源网络限定其可贡献的权限。
struct MgrCapGrant {
  /*
   * A grant can come in one of four forms:
   *
   *  - a blanket allow ('allow rw', 'allow *')
   *    - this will match against any service and the read/write/exec flags
   *      in the mgr code.  semantics of what X means are somewhat ad hoc.
   *
   *  - a service allow ('allow service mds rw')
   *    - this will match against a specific service and the r/w/x flags.
   *
   *  - a module allow ('allow module rbd_support rw, allow module rbd_support with pool=rbd rw')
   *    - this will match against a specific python add-on module and the r/w/x
   *      flags.
   *
   *  - a profile ('profile read-only, profile rbd pool=rbd')
   *    - this will match against specific MGR-enforced semantics of what
   *      this type of user should need to do.  examples include 'read-write',
   *      'read-only', 'crash'.
   *
   *  - a command ('allow command foo', 'allow command bar with arg1=val1 arg2 prefix val2')
   *      this includes the command name (the prefix string)
   *
   *  The command, module, and profile caps can also accept an optional
   *  key/value map. If not provided, all command arguments and module
   *  meta-arguments are allowed. If a key/value pair is specified, that
   *  argument must be present and must match the provided constraint.
   */
  // 键是受限参数名，所有已列约束都要满足。
  typedef std::map<std::string, MgrCapGrantConstraint> Arguments;

  // 按服务名称匹配的目标，空串不进入服务分支。
  std::string service;
  // 限定具体模块，模块自查时还可验证资源参数。
  std::string module;
  // 命名权限组合，解析后可展开成显式授权。
  std::string profile;
  // 与命令前缀字段整串比较，不做字符串前缀搜索。
  std::string command;
  // 命令、模块或权限组合携带的参数限制。
  Arguments arguments;

  // restrict by network
  // 来源网络的原始文本，空串表示不按地址过滤。
  std::string network;

  // these are filled in by parse_network(), called by MgrCap::parse()
  // 缓存解析出的网络地址，用于与会话对端匹配。
  entity_addr_t network_parsed;
  // 网络前缀的位数，与地址共同定义匹配范围。
  unsigned network_prefix = 0;
  // 指定了网络但解析失败时，整条授权被跳过。
  bool network_valid = true;

  // 预解析来源限制，实际请求到来后再检查对端地址。
  void parse_network();

  // 直接授权的权限位，命令和权限组合另行计算。
  mgr_rwxa_t allow;

  // explicit grants that a profile grant expands to; populated as
  // needed by expand_profile() (via is_match()) and cached here.
  // 缓存展开出的授权，允许只读查询复用非空结果。
  mutable std::list<MgrCapGrant> profile_grants;

  // 按内置名称展开，调用方可接收未知名称或非法参数的说明。
  void expand_profile(std::ostream *err=nullptr) const;

  // 空授权不贡献权限，解析器随后按规则填入各字段。
  MgrCapGrant() : allow(0) {}
  // 接管各目标和参数表，供权限组合生成显式授权。
  MgrCapGrant(std::string&& service,
              std::string&& module,
              std::string&& profile,
              std::string&& command,
              Arguments&& arguments,
              mgr_rwxa_t allow)
    : service(std::move(service)), module(std::move(module)),
      profile(std::move(profile)), command(std::move(command)),
      arguments(std::move(arguments)), allow(allow) {
  }

  // 逐项验证受限键，额外提供的参数不影响匹配。
  bool validate_arguments(
      const std::map<std::string, std::string>& arguments) const;

  /**
   * check if given request parameters match our constraints
   *
   * @param cct context
   * @param name entity name
   * @param service service (if any)
   * @param module module (if any)
   * @param command command (if any)
   * @param arguments profile/module/command args (if any)
   * @return bits we allow
   */
  // 计算本条目标和参数允许的权限，来源网络由外层预先检查。
  mgr_rwxa_t get_allowed(
      CephContext *cct,
      EntityName name,
      const std::string& service,
      const std::string& module,
      const std::string& command,
      const std::map<std::string, std::string>& arguments) const;

  // 只判断通配掩码及目标字段，此处没有检查网络限制。
  bool is_allow_all() const {
    return (allow == MGR_CAP_ANY &&
            service.empty() &&
            module.empty() &&
            profile.empty() &&
            command.empty());
  }
};

std::ostream& operator<<(std::ostream& out, const MgrCapGrant& g);

// 会话同时保存原始权限文本和供逐次请求检查的授权列表。
struct MgrCap {
  // 编码使用的原文，由完整语法匹配或显式全权设置填入。
  std::string text;
  // 各条目按位合并，单条不匹配不会否决其他条目。
  std::vector<MgrCapGrant> grants;

  // 初始列表为空，尚无可贡献权限的条目。
  MgrCap() {}
  // 解析器先用列表构造对象，原文在完整匹配后另存。
  explicit MgrCap(const std::vector<MgrCapGrant> &g) : grants(g) {}

  // 取回记录的原文，不重新拼接展开后的授权。
  std::string get_str() const {
    return text;
  }

  // 只检查有无全权条目，服务端的管理套接字命令分支直接使用此结果，不传对端地址。
  bool is_allow_all() const;
  // 清除已有规则并同步写入全权条目及原文。
  void set_allow_all();
  // 返回值涵盖语法和权限组合校验，网络合法性在匹配时生效。
  bool parse(const std::string& str, std::ostream *err=NULL);

  /**
   * check if we are capable of something
   *
   * This method actually checks a description of a particular operation against
   * what the capability has specified.
   *
   * @param service service name
   * @param module module name
   * @param command command id
   * @param arguments
   * @param op_may_read whether the operation may need to read
   * @param op_may_write whether the operation may need to write
   * @param op_may_exec whether the operation may exec
   * @return true if the operation is allowed, false otherwise
   */
  // 对给定会话地址合并可用授权，检查命令声明的所有必需位。
  bool is_capable(CephContext *cct,
		  EntityName name,
		  const std::string& service,
		  const std::string& module,
		  const std::string& command,
		  const std::map<std::string, std::string>& arguments,
		  bool op_may_read, bool op_may_write, bool op_may_exec,
		  const entity_addr_t& addr) const;

  // 以带版本的文本形式保存权限，省去派生缓存。
  void encode(ceph::buffer::list& bl) const;
  // 从文本重新解析规则，调用接口本身不返回解析状态。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<MgrCap> generate_test_instances();
};
WRITE_CLASS_ENCODER(MgrCap)

std::ostream& operator<<(std::ostream& out, const MgrCap& cap);

#endif // CEPH_MGRCAP_H
