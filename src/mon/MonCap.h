// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MONCAP_H
#define CEPH_MONCAP_H

#include <map>
#include <ostream>
#include <string>
#include <vector>

#include "include/common_fwd.h"
#include "include/types.h"
#include "common/entity_name.h"
#include "msg/msg_types.h" // for entity_addr_t

// 服务和命令检查将读、写、执行拆成可独立累加的位。
static const __u8 MON_CAP_R     = (1 << 1);      // read
// 写权限不自动包含读权限。
static const __u8 MON_CAP_W     = (1 << 2);      // write
// 需要执行权的操作必须单独匹配此位。
static const __u8 MON_CAP_X     = (1 << 3);      // execute
// 三项操作位的并集用于命令命中等场景。
static const __u8 MON_CAP_ALL   = MON_CAP_R | MON_CAP_W | MON_CAP_X;
// 通配授权另有独立取值，单纯合齐三个位并不会得到它。
static const __u8 MON_CAP_ANY   = 0xff;          // *

// 为语法解析和按位运算封装单字节授权值。
struct mon_rwxa_t {
  // 同时容纳普通权限组合与通配值。
  __u8 val;

  // 默认从零权限开始，也可从已有掩码构造。
  // cppcheck-suppress noExplicitConstructor
  mon_rwxa_t(__u8 v = 0) : val(v) {}
  // 用新掩码整体替换旧值，合并操作由调用处显式完成。
  mon_rwxa_t& operator=(__u8 v) {
    val = v;
    return *this;
  }
  // 取出原始位值，供检查和累加使用。
  operator __u8() const {
    return val;
  }
};

// 将通配值或各个已置位的操作输出为授权文本片段。
std::ostream& operator<<(std::ostream& out, const mon_rwxa_t& p);

// 一个约束描述命令中某个必需参数的值应如何匹配。
struct StringConstraint {
  // 解析器和内置角色共用这些比较方式。
  enum MatchType {
    // 未指定比较方式时，匹配循环仍会先检查参数存在。
    MATCH_TYPE_NONE,
    // 要求整个值与给定文本相等。
    MATCH_TYPE_EQUAL,
    // 要求给定文本从参数首字符开始出现。
    MATCH_TYPE_PREFIX,
    // 用扩展正则表达式匹配整个参数值。
    MATCH_TYPE_REGEX
  };

  // 默认不附加值比较，解析具体条件时再填入类型。
  MatchType match_type = MATCH_TYPE_NONE;
  // 保存用于比较的原文或待编译的正则表达式。
  std::string value;

  // 允许解析器先构造空约束再按字段填充。
  StringConstraint() {}
  // 内置角色可以直接绑定比较方式和目标值。
  StringConstraint(MatchType match_type, std::string value)
    : match_type(match_type), value(value) {
  }
};

std::ostream& operator<<(std::ostream& out, const StringConstraint& c);

// 单条规则先按作用范围匹配，再为本次操作贡献权限。
struct MonCapGrant {
  /*
   * A grant can come in one of five forms:
   *
   *  - a blanket allow ('allow rw', 'allow *')
   *    - this will match against any service and the read/write/exec flags
   *      in the mon code.  semantics of what X means are somewhat ad hoc.
   *
   *  - a service allow ('allow service mds rw')
   *    - this will match against a specific service and the r/w/x flags.
   *
   *  - a profile ('allow profile osd')
   *    - this will match against specific monitor-enforced semantics of what
   *      this type of user should need to do.  examples include 'osd', 'mds',
   *      'bootstrap-osd'.
   *
   *  - a command ('allow command foo', 'allow command bar with arg1=val1 arg2 prefix val2')
   *      this includes the command name (the prefix string), and a set
   *      of key/value pairs that constrain use of that command.  if no pairs
   *      are specified, any arguments are allowed; if a pair is specified, that
   *      argument must be present and equal or match a prefix.
   *
   *  - an fs name ('allow fsname foo')
   *    - this will restrict access to MDSMaps in the FSMap to the provided
   *      fs name.
   */
  // 非空时只匹配同名监视器服务。
  std::string service;
  // 角色名在检查时展开为一组具体授权。
  std::string profile;
  // 与请求的完整命令标识比较，多词命令仍是一个字符串。
  std::string command;
  // 以参数名索引约束，同一条命令规则中的条件必须全部成立。
  std::map<std::string, StringConstraint> command_args;
  // 用于筛选文件系统和单独检查目标名称，常规服务检查没有名称入参。
  std::string fs_name;

  // restrict by network
  // 保留原始网段文本，空串使常规检查跳过地址限制。
  std::string network;

  // these are filled in by parse_network(), called by MonCap::parse()
  // 缓存解析出的网络地址，供按前缀比较。
  entity_addr_t network_parsed;
  // 前缀长度按位计，只有指定网段且解析成功时才参与匹配。
  unsigned network_prefix = 0;
  // 记录地址解析结果，不能单凭权限文本语法正确推断网段有效。
  bool network_valid = true;

  // 从当前网段字符串更新地址、前缀和有效标志。
  void parse_network();

  // 普通条目直接提供权限位，命令与角色条目在匹配时另行计算。
  mon_rwxa_t allow;

  // explicit grants that a profile grant expands to; populated as
  // needed by expand_profile() (via is_match()) and cached here.
  // 非空展开结果会跨检查复用，其中可能含首次传入的主体名。
  mutable std::list<MonCapGrant> profile_grants;

  // 按角色追加服务和命令授权，未知角色保持空列表。
  void expand_profile(const EntityName& name) const;

  // 默认条目没有任何操作位。
  MonCapGrant() : allow(0) {}
  // 仅给掩码时构造不限定服务的条目。
  // cppcheck-suppress noExplicitConstructor
  MonCapGrant(mon_rwxa_t a) : allow(a) {}
  // 把操作位限定在指定服务内。
  MonCapGrant(std::string s, mon_rwxa_t a) : service(std::move(s)), allow(a) {}
  // 只给命令名时不要求特定参数值。
  // cppcheck-suppress noExplicitConstructor
  MonCapGrant(std::string c) : command(std::move(c)) {}
  // 为命令建立第一项必需参数约束。
  MonCapGrant(std::string c, std::string a, StringConstraint co) : command(std::move(c)) {
    command_args[a] = co;
  }
  // 合并文件系统授权时只携带掩码和名称。
  MonCapGrant(mon_rwxa_t a, std::string fsname) : fs_name(fsname), allow(a) {}

  // 返回本条对请求贡献的位，网段和通配规则由外层检查。
  /**
   * check if given request parameters match our constraints
   *
   * @param cct context
   * @param name entity name
   * @param service service (if any)
   * @param command command (if any)
   * @param command_args command args (if any)
   * @return bits we allow
   */
  mon_rwxa_t get_allowed(CephContext *cct,
			 EntityName name,
			 const std::string& service,
			 const std::string& command,
			 const std::map<std::string, std::string>& command_args) const;

  // 判断是否为无服务、角色、命令或文件系统限定的通配条目，此处不比较地址。
  bool is_allow_all() const {
    return
      allow == MON_CAP_ANY &&
      service.length() == 0 &&
      profile.length() == 0 &&
      command.length() == 0 &&
      fs_name.empty();
  }

  // 生成文件系统授权合并所用的简化文本。
  std::string to_string();
};

// 按服务、命令、角色和网段等字段输出单条规则。
std::ostream& operator<<(std::ostream& out, const MonCapGrant& g);

// 一组可叠加的监视器授权，同时保存编码用文本和检查用条目。
struct MonCap {
  // 编码直接使用此文本，修改条目不会自动重写它。
  std::string text;
  // 按解析顺序保存规则，每次请求独立累加匹配结果。
  std::vector<MonCapGrant> grants;

  // 空集合无法通过逐条授权检查。
  MonCap() {}
  // 解析器先用条目构造对象，整串消费成功后才记录输入文本。
  explicit MonCap(const std::vector<MonCapGrant> &g) : grants(g) {}

  // 读取保存的文本，不从当前条目反向生成。
  std::string get_str() const {
    return text;
  }
  // 合并文件系统授权后，调用方可从更新过的条目重新拼接文本。
  std::string to_string();

  // 检查是否存在通配条目，不接受对端地址作为条件。
  bool is_allow_all() const;
  // 丢弃原有规则并同步设置通配文本。
  void set_allow_all();
  // 要求语法覆盖完整输入，失败时清空条目并可选写出错误位置。
  bool parse(const std::string& str, std::ostream *err=NULL);
  // 只接受一条新授权，返回值表示按文件系统名合并后是否有变化。
  bool merge(MonCap newcap);

  // 按对端地址筛选规则，累计权限须覆盖调用方标出的所有操作。
  /**
   * check if we are capable of something
   *
   * This method actually checks a description of a particular operation against
   * what the capability has specified.
   *
   * @param service service name
   * @param command command id
   * @param command_args
   * @param op_may_read whether the operation may need to read
   * @param op_may_write whether the operation may need to write
   * @param op_may_exec whether the operation may exec
   * @return true if the operation is allowed, false otherwise
   */
  bool is_capable(CephContext *cct,
		  EntityName name,
		  const std::string& service,
		  const std::string& command,
		  const std::map<std::string, std::string>& command_args,
		  bool op_may_read, bool op_may_write, bool op_may_exec,
		  const entity_addr_t& addr) const;

  // 编码保存授权文本，角色展开缓存不随消息传输。
  void encode(ceph::buffer::list& bl) const;
  // 解码后重走解析路径，恢复授权条目与网段信息。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<MonCap> generate_test_instances();

  // 为 FSMap 提供名称过滤条件，空向量表示不按名称过滤。
  std::vector<std::string> allowed_fs_names() const {
    std::vector<std::string> ret;
    // 只有每一条都带名称时，才能给出限定列表。
    for (auto& g : grants) {
      // 保留原有顺序，同名条目不会在此去重。
      if (not g.fs_name.empty()) {
	ret.push_back(g.fs_name);
      } else {
	// 任一条没有名称限制就放弃此前收集的列表。
	return {};
      }
    }
    return ret;
  }

  // 按文件系统名和掩码交集判断，不接收服务命令或对端地址。
  bool fs_name_capable(const EntityName& ename, std::string_view fs_name,
		       __u8 mask) {
    // 逐条寻找单独满足条件的授权。
    for (auto& g : grants) {
      // 通配条目无需再比较文件系统名。
      if (g.is_allow_all()) {
	return true;
      }

      // 直接条目只检查名称和位交集，空名称可匹配任意目标。
      if ((g.fs_name.empty() || g.fs_name == fs_name) && (mask & g.allow)) {
	  return true;
      }

      // 再按认证主体展开角色，检查其中的文件系统相关服务。
      g.expand_profile(ename);
      // 只考察展开后属于 fs 或 mds 的条目。
      for (auto& pg : g.profile_grants) {
	// 名称范围相符后，掩码有任意一位重合即可命中。
	if ((pg.service == "fs" || pg.service == "mds") &&
	    (pg.fs_name.empty() || pg.fs_name == fs_name) &&
	    (pg.allow & mask)) {
	  return true;
	}
      }
    }

    // 所有直接条目和展开条目均未命中。
    return false;
  }

};
// 让通用编解码接口转调用上述成员函数。
WRITE_CLASS_ENCODER(MonCap)

// 逐条输出授权，和编码直接使用的原文可能不同。
std::ostream& operator<<(std::ostream& out, const MonCap& cap);

#endif
