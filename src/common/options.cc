// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "acconfig.h"
#include "options.h"
#include "common/Formatter.h"
#include "common/options/build_options.h"
#include "common/strtol.h" // for strict_si_cast()
#include "include/container_ios.h"

// Helpers for validators
#include "include/stringify.h"
#include "include/common_fwd.h"
#include <boost/algorithm/string.hpp>
#include <boost/lexical_cast.hpp>
#include <regex>

// Definitions for enums
#include "common/perf_counters.h"

// rbd feature and io operation validation
#include "librbd/Features.h"
#include "librbd/io/IoOperations.h"

using std::ostream;
using std::ostringstream;

using ceph::Formatter;
using ceph::parse_timespan;

namespace {
// 把不同类型的配置值写成文本，供规范化回写和校验错误共用。
class printer {
  // 只借用调用方的流，访问结束后仍由调用方取出结果。
  ostream& out;
public:
  // 一次访问的所有重载都写到同一个目标流。
  explicit printer(ostream& os)
    : out(os) {}
  // 整数、字符串、地址和 UUID 沿用各自的流输出规则。
  template<typename T>
  void operator()(const T& v) const {
    out << v;
  }
  // 未设置的值不写字符，因此单看文本无法与空字符串区分。
  void operator()(std::monostate) const {
    return;
  }
  // 固定输出小写布尔词，避免流的格式标志决定配置写成数字还是文字。
  void operator()(bool v) const {
    out << (v ? "true" : "false");
  }
  // 按流当前精度写定点数，随后切回默认浮点格式，原先的科学计数设置不会恢复。
  void operator()(double v) const {
    out << std::fixed << v << std::defaultfloat;
  }
  // 容量已换算为字节，回写时去掉输入中的单位后缀。
  void operator()(const Option::size_t& v) const {
    out << v.value;
  }
  // 秒数直接写计数，重新解析时由选项类型确定单位。
  void operator()(const std::chrono::seconds v) const {
    out << v.count();
  }
  // 毫秒保留原计数，换成整秒会丢失不足一秒的部分。
  void operator()(const std::chrono::milliseconds v) const {
    out << v.count();
  }
};
}

// 让 stringify 和错误消息都按实际持有的类型输出配置值。
ostream& operator<<(ostream& os, const Option::value_t& v) {
  printer p{os};
  // 同步访问当前分支，无需复制字符串或地址列表。
  std::visit(p, v);
  return os;
}

// 把选项的默认值或边界写入指定字段，基础类型保留结构化类型信息。
void Option::dump_value(const char *field_name,
    const Option::value_t &v, Formatter *f) const
{
  // 先识别未设置的边界或守护进程默认值，避免按声明类型提取空分支。
  if (v == value_t{}) {
    // This should be nil but Formatter doesn't allow it.
    f->dump_string(field_name, "");
    return;
  }
  // 这里按选项声明取值，构造默认值和边界时必须选中对应的变体分支。
  switch (type) {
  case TYPE_INT:
    f->dump_int(field_name, std::get<int64_t>(v)); break;
  case TYPE_UINT:
    f->dump_unsigned(field_name, std::get<uint64_t>(v)); break;
  case TYPE_STR:
    f->dump_string(field_name, std::get<std::string>(v)); break;
  case TYPE_FLOAT:
    f->dump_float(field_name, std::get<double>(v)); break;
  case TYPE_BOOL:
    f->dump_bool(field_name, std::get<bool>(v)); break;
  default:
    // 地址、容量和时长等通过同一套流输出规则写入字段。
    f->dump_stream(field_name) << v; break;
  }
}

// 在类型转换前给选项专用回调一次检查和改写文本的机会。
int Option::pre_validate(std::string *new_value, std::string *err) const
{
  if (validator) {
    // 直接传回回调的状态，非零时调用方应停止转换。
    return validator(new_value, err);
  } else {
    // 未注册回调时保留原文，继续走通用解析。
    return 0;
  }
}

// 校验已转换的候选值，在首个不满足的约束处返回具体原因。
int Option::validate(const Option::value_t &new_value, std::string *err) const
{
  // Generic validation: min
  // 空分支表示没有下限，显式设置的零下限仍要检查。
  if (min != value_t{}) {
    // 候选值与边界须持有同一类型，否则变体会按分支下标比较。
    if (new_value < min) {
      std::ostringstream oss;
      oss << "Value '" << new_value << "' is below minimum " << min;
      // 把越界值和允许的下限交给调用方，拒绝本次设置。
      *err = oss.str();
      return -EINVAL;
    }
  }

  // Generic validation: max
  // 上限单独生效，即使未给下限也会检查。
  if (max != value_t{}) {
    // 等于上限仍合法，超过时直接报错，不截断为上限。
    if (new_value > max) {
      std::ostringstream oss;
      oss << "Value '" << new_value << "' exceeds maximum " << max;
      *err = oss.str();
      return -EINVAL;
    }
  }

  // Generic validation: enum
  // 只有带非空候选表的字符串选项才限制取值集合。
  if (!enum_allowed.empty() && type == Option::TYPE_STR) {
    // 逐项精确匹配预校验后的字符串，大小写也必须一致。
    auto found = std::find(enum_allowed.begin(), enum_allowed.end(),
                           std::get<std::string>(new_value));
    // 全部未命中时列出允许值，便于调用方修正后重试。
    if (found == enum_allowed.end()) {
      std::ostringstream oss;
      oss << "'" << new_value << "' is not one of the permitted "
                 "values: " << joinify(enum_allowed.begin(),
                                       enum_allowed.end(),
                                       std::string(", "));
      *err = oss.str();
      return -EINVAL;
    }
  }

  return 0;
}

// 把配置文本解析为候选值，全部校验通过后才按需回写规范文本。
int Option::parse_value(
  const std::string& raw_val,
  value_t *out,
  std::string *error_message,
  std::string *normalized_value) const
{
  // 复制输入供回调改写，允许 Monitor 用同一字符串传入原文并接收规范值。
  std::string val = raw_val;

  // 先处理选项特有的写法，再交给下方对应类型的解析器。
  int r = pre_validate(&val, error_message);
  // 回调拒绝时原样返回其状态，尚未写入候选值。
  if (r != 0) {
    return r;
  }

  // 有符号整数按十进制倍率解释后缀，例如 1K 表示 1000。
  if (type == Option::TYPE_INT) {
    int64_t f = strict_si_cast<int64_t>(val, error_message);
    // 零也可能是合法结果，须看错误串判断转换是否失败。
    if (!error_message->empty()) {
      return -EINVAL;
    }
    *out = f;
  } else if (type == Option::TYPE_UINT) {
    // 无符号分支还会拒绝负数，避免负值转换成极大的正数。
    uint64_t f = strict_si_cast<uint64_t>(val, error_message);
    // 发现非法后缀或超出范围时不把转换结果交给后续校验。
    if (!error_message->empty()) {
      return -EINVAL;
    }
    *out = f;
  } else if (type == Option::TYPE_STR) {
    // 字符串保留回调改写后的内容，允许值集合稍后统一检查。
    *out = val;
  } else if (type == Option::TYPE_FLOAT) {
    // 要求浮点文本完整可解析，尾随的非法字符也会产生错误。
    double f = strict_strtod(val.c_str(), error_message);
    // 错误串非空时不把解析器的返回值当成有效浮点数。
    if (!error_message->empty()) {
      return -EINVAL;
    } else {
      *out = f;
    }
  } else if (type == Option::TYPE_BOOL) {
    // 布尔词忽略大小写，其他输入按十进制整数解析，非零为真。
    bool b = strict_strtob(val.c_str(), error_message);
    // 合法的 false 和转换失败都可能返回假，靠错误串区分。
    if (!error_message->empty()) {
      return -EINVAL;
    } else {
      *out = b;
    }
  } else if (type == Option::TYPE_ADDR) {
    entity_addr_t addr;
    // 先在局部对象中解析单个地址，失败只返回错误码。
    if (!addr.parse(val)){
      return -EINVAL;
    }
    *out = addr;
  } else if (type == Option::TYPE_ADDRVEC) {
    entity_addrvec_t addr;
    // 地址列表由专用解析器整体读取，失败时不交出局部解析结果。
    if (!addr.parse(val.c_str())){
      return -EINVAL;
    }
    *out = addr;
  } else if (type == Option::TYPE_UUID) {
    uuid_d uuid;
    // UUID 文本不合法时直接拒绝，此处分支不另填错误消息。
    if (!uuid.parse(val.c_str())) {
      return -EINVAL;
    }
    *out = uuid;
  } else if (type == Option::TYPE_SIZE) {
    // 容量采用二进制倍率，例如 1K 和 1Ki 都换算为 1024 字节。
    Option::size_t sz{strict_iecstrtoll(val, error_message)};
    // 负容量、非法单位或溢出都会阻止写入容量分支。
    if (!error_message->empty()) {
      return -EINVAL;
    }
    *out = sz;
  } else if (type == Option::TYPE_SECS) {
    try {
      // 按时间单位折算到整秒，例如 1m 会得到 60 秒。
      *out = parse_timespan(val);
    // 将时间解析器报告的无效参数转为配置接口的错误串和负错误码。
    } catch (const std::invalid_argument& e) {
      *error_message = e.what();
      return -EINVAL;
    }
  } else if (type == Option::TYPE_MILLISECS) {
    try {
      // 只取十进制数字前缀作为毫秒数，未检查末尾位置，例如 2s 会得到 2 毫秒。
      *out = std::chrono::milliseconds(std::stoull(val));
    // 无法读取数字或超出无符号转换范围时，把异常原因交回调用方。
    } catch (const std::logic_error& e) {
      *error_message = e.what();
      return -EINVAL;
    }
  } else {
    // 未知类型表示选项定义与解析器不一致，无法靠修改输入修复。
    ceph_abort();
  }

  // 先写候选值再检查边界和枚举，失败后 out 仍可能含有被拒绝的值。
  r = validate(*out, error_message);
  // 约束失败时保留错误原因，跳过规范文本回写。
  if (r != 0) {
    return r;
  }

  // 本地配置只需类型值，Monitor 还可请求用于存储和比较的文本。
  if (normalized_value) {
    // 从通过检查的值重新生成文本，消除单位和布尔写法的差异。
    *normalized_value = to_str(*out);
  }
  return 0;
}

void Option::dump(Formatter *f) const
{
  f->dump_string("name", name);

  f->dump_string("type", type_to_str(type));

  f->dump_string("level", level_to_str(level));

  f->dump_string("desc", desc);
  f->dump_string("long_desc", long_desc);

  dump_value("default", value, f);
  dump_value("daemon_default", daemon_value, f);

  f->open_array_section("tags");
  for (const auto t : tags) {
    f->dump_string("tag", t);
  }
  f->close_section();

  f->open_array_section("services");
  for (const auto s : services) {
    f->dump_string("service", s);
  }
  f->close_section();

  f->open_array_section("see_also");
  for (const auto sa : see_also) {
    f->dump_string("see_also", sa);
  }
  f->close_section();

  if (type == TYPE_STR) {
    f->open_array_section("enum_values");
    for (const auto &ea : enum_allowed) {
      f->dump_string("enum_value", ea);
    }
    f->close_section();
  }

  dump_value("min", min, f);
  dump_value("max", max, f);

  f->dump_bool("can_update_at_runtime", can_update_at_runtime());

  f->open_array_section("flags");
  if (has_flag(FLAG_RUNTIME)) {
    f->dump_string("option", "runtime");
  }
  if (has_flag(FLAG_NO_MON_UPDATE)) {
    f->dump_string("option", "no_mon_update");
  }
  if (has_flag(FLAG_STARTUP)) {
    f->dump_string("option", "startup");
  }
  if (has_flag(FLAG_CLUSTER_CREATE)) {
    f->dump_string("option", "cluster_create");
  }
  if (has_flag(FLAG_CREATE)) {
    f->dump_string("option", "create");
  }
  f->close_section();
}

// 通过 value_t 的流运算符生成独立字符串，调用者无需保留原值。
std::string Option::to_str(const Option::value_t& v)
{
  return stringify(v);
}

void Option::print(ostream *out) const
{
  *out << name << " - " << desc << "\n";
  *out << "  (" << type_to_str(type) << ", " << level_to_str(level) << ")\n";
  if (daemon_value != value_t{}) {
    *out << "  Default (non-daemon): " << stringify(value) << "\n";
    *out << "  Default (daemon): " << stringify(daemon_value) << "\n";
  } else {
    *out << "  Default: " << stringify(value) << "\n";
  }
  if (!enum_allowed.empty()) {
    *out << "  Possible values: ";
    for (auto& i : enum_allowed) {
      *out << " " << stringify(i);
    }
    *out << "\n";
  }
  if (min != value_t{}) {
    *out << "  Minimum: " << stringify(min) << "\n"
	 << "  Maximum: " << stringify(max) << "\n";
  }
  *out << "  Can update at runtime: "
       << (can_update_at_runtime() ? "true" : "false") << "\n";
  if (!services.empty()) {
    *out << "  Services: " << services << "\n";
  }
  if (!tags.empty()) {
    *out << "  Tags: " << tags << "\n";
  }
  if (!see_also.empty()) {
    *out << "  See also: " << see_also << "\n";
  }

  if (*long_desc != '\0') {
    *out << "\n" << long_desc << "\n";
  }
}

// 集中构造只读选项定义，md_config_t 初始化时按名称建立索引。
const std::vector<Option> ceph_options = build_options();
