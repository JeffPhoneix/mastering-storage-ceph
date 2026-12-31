// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_COMMON_CMDPARSE_H
#define CEPH_COMMON_CMDPARSE_H

#include <vector>
#include <exception>
#include <map>
#include <string>
#include <optional>
#include <iosfwd>
#include <boost/variant.hpp>
#include "include/common_fwd.h"

namespace ceph { class Formatter; }

// 命令值保留四种标量类型，数组只支持字符串、整数或浮点数。
typedef boost::variant<std::string,
		       bool,
		       int64_t,
		       double,
		       std::vector<std::string>,
		       std::vector<int64_t>,
		       std::vector<double>>  cmd_vartype;
// 表内持有键和值，透明比较器允许直接用字符串视图查找。
typedef std::map<std::string, cmd_vartype, std::less<>> cmdmap_t;

namespace ceph::common {
// 提取注册和匹配命令用的固定词组，返回值拥有自己的存储。
std::string cmddesc_get_prefix(const std::string_view &cmddesc);
// 把布尔选项改写为旧端可识别的单选签名。
std::string cmddesc_get_prenautilus_compat(const std::string &cmddesc);
// 按对端特性把签名逐项写入调用方已打开的数组。
void dump_cmd_to_json(ceph::Formatter *f, uint64_t features,
                      const std::string& cmd);
// 在同一命令对象内配对签名和帮助文本。
void dump_cmd_and_help_to_json(ceph::Formatter *f,
			       uint64_t features,
			       const std::string& secname,
			       const std::string& cmd,
			       const std::string& helptext);
// 为命令发现响应补齐模块、权限和标志位。
void dump_cmddesc_to_json(ceph::Formatter *jf,
		          uint64_t features,
		          const std::string& secname,
		          const std::string& cmdsig,
		          const std::string& helptext,
		          const std::string& module,
		          const std::string& perm,
		          uint64_t flags);
// 逐字段写入已有参数表，返回假时从输出流取原因，已写字段不会回滚。
bool cmdmap_from_json(const std::vector<std::string>& cmd, cmdmap_t *mapp,
		      std::ostream& ss);
// 将参数按实际类型写入当前格式化层级，调用方负责外层对象。
void cmdmap_dump(const cmdmap_t &cmdmap, ceph::Formatter *f);
void handle_bad_get(CephContext *cct, const std::string& k, const char *name);

// 将单个变体值转成流式文本供命令参数映射使用。
std::string cmd_vartype_stringify(const cmd_vartype& v);

// 字段类型不符时携带键名向上层报告取值失败。
struct bad_cmd_get : public std::exception {
  // 异常自身保存消息，使其不依赖原参数表的寿命。
  std::string desc;
  // 只复制出错字段名，避免把整条命令带入异常。
  bad_cmd_get(std::string_view f, const cmdmap_t& cmdmap) {
    desc += "bad or missing field '";
    desc += f;
    desc += "'";
  }
  // 返回的字符指针随异常对象一起失效。
  const char *what() const throw() override {
    return desc.c_str();
  }
};

// 缺键返回假，命中时接受布尔值或与键名匹配的旧式开关。
bool cmd_getval(const cmdmap_t& cmdmap,
		std::string_view k, bool& val);

// 兼容读取还允许其他字符串表示关闭，返回值表示是否取到字段。
bool cmd_getval_compat_cephbool(
  const cmdmap_t& cmdmap,
  const std::string& k, bool& val);

// 按变体中的确切类型取值，缺键时保留调用方的原值。
template <typename T>
bool cmd_getval(const cmdmap_t& cmdmap,
		std::string_view k, T& val)
{
  // 用视图查询已有条目，避免为缺失参数插入占位值。
  auto found = cmdmap.find(k);
  // 只有缺键走正常的未找到分支。
  if (found == cmdmap.end()) {
    return false;
  }
  try {
    // 将值复制给调用方，后续修改不影响参数表。
    val = boost::get<T>(found->second);
    return true;
  // 将底层类型错误转换成带字段名的异常。
  } catch (boost::bad_get&) {
    throw bad_cmd_get(k, cmdmap);
  }
}

// 用空可选值表达缺键，类型错误仍向调用方传播。
template <typename T>
std::optional<T> cmd_getval(const cmdmap_t& cmdmap,
			    std::string_view k)
{
  T ret;
  // 复用输出参数重载，布尔类型也能识别旧式开关。
  if (const bool found = cmd_getval(cmdmap, k, ret); found) {
    // 成功后移交局部结果，避免再次复制向量。
    return std::make_optional(std::move(ret));
  } else {
    return std::nullopt;
  }
}

// with default

// 仅在键不存在时将备用值转换为目标类型。
template <typename T, typename V>
T cmd_getval_or(const cmdmap_t& cmdmap, std::string_view k,
		const V& defval)
{
  auto found = cmdmap.find(k);
  // 缺键才启用默认值，显式传入的零值仍有效。
  if (found == cmdmap.cend()) {
    return T(defval);
  }
  try {
    // 直接访问变体，布尔目标也不会尝试解析字符串。
    return boost::get<T>(found->second);
  // 键存在但类型不符时拒绝静默采用默认值。
  } catch (boost::bad_get&) {
    throw bad_cmd_get(k, cmdmap);
  }
}

/**
 * with default, to be used when the parameter type (which matches the type of the
 * 'default' object) is not one of the limited set of parameters type.
 * Added to support "safe types" - typed wrappers "around" simple types (e.g.
 * shard_id_t which is a structure holding one int8_t), without requiring the
 * user to specify the default in the 'internal type'.
 *
 * Throws if the key is found, but the type is not the expected one.
 */
// 先按命令存储类型读取，再构造业务包装类型。
template <typename CMD_TYPE, typename T>
T cmd_getval_cast_or(const cmdmap_t& cmdmap, std::string_view k, T defval)
{
  auto found = cmdmap.find(k);
  // 缺键时默认对象已经是业务类型。
  if (found == cmdmap.cend()) {
    return defval;
  }
  try {
    // 包装对象的构造发生在提取底层值之后。
    return T(boost::get<CMD_TYPE>(found->second));
  // 类型不匹配时保留出错键的上下文。
  } catch (boost::bad_get&) {
    throw bad_cmd_get(k, cmdmap);
  }
}

// 允许参数表中的类型与最终接收变量的类型不同。
template <typename T, typename V>
void cmd_getval_or(const cmdmap_t& cmdmap, std::string_view k,
                   V& val, const V& defval)
{
  auto found = cmdmap.find(k);
  // 缺键时也先经由命令类型转换再赋给输出变量。
  if (found == cmdmap.end()) {
    val = T(defval);
  } else {
    try {
      // 取值成功后才覆盖调用方的变量。
      val = boost::get<T>(cmdmap.find(k)->second);
    // 将提取失败上报给调用者决定如何响应。
    } catch (boost::bad_get&) {
      throw bad_cmd_get(k, cmdmap);
    }
  }
}


// 拷贝视图所指的键并新增或替换对应的命令值。
template <typename T>
void
cmd_putval(CephContext *cct, cmdmap_t& cmdmap, std::string_view k, const T& val)
{
  cmdmap.insert_or_assign(std::string{k}, val);
}

// 按签名检查已声明参数，额外键不会在此被逐一排查。
bool validate_cmd(const std::string& desc,
		  const cmdmap_t& cmdmap,
		  std::ostream& os);
// 接受裸编号和带 osd. 的编号，失败时需要可写的错误流。
extern int parse_osd_id(const char *s, std::ostream *pss);
// 解析非负十进制整数，允许省略错误流并用负返回值判错。
extern long parse_pos_long(const char *s, std::ostream *pss = NULL);

}
#endif
