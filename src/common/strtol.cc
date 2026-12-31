// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "strtol.h"

#include <algorithm>
#include <climits>
#include <limits>
#include <cmath>
#include <sstream>
#include <strings.h>
#include <string_view>

#include <boost/algorithm/string/predicate.hpp>

using std::ostringstream;
using namespace std::literals::string_view_literals;

// 为布尔配置接受文字或十进制数，调用方还要检查错误字符串。
bool strict_strtob(std::string_view str, std::string *err)
{
  // 两个文字分支忽略大小写并直接返回，不修改原错误内容。
  if (boost::iequals(str, "false"sv)) {
    return false;
  } else if (boost::iequals(str, "true"sv)) {
    return true;
  } else {
    // 其余输入按整数解析，转换失败时零值与合法的假值需靠错误信息区分。
    int b = strict_strtol(str, 10, err);
    // 负数也属于非零真值。
    return (bool)!!b;
  }
}

// 按给定进制读取长整数，要求转换终点与视图尾端重合。
long long strict_strtoll(std::string_view str, int base, std::string *err)
{
  char *endptr;
  // 清除先前调用遗留的错误，避免把合法边界值误报为溢出。
  errno = 0; /* To distinguish success/failure after call (see man page) */
  // 库函数只接收首地址，视图末尾本身不会限制底层扫描。
  long long ret = strtoll(str.data(), &endptr, base);
  // 拒绝未读到数字、残留字符或越过视图边界的转换。
  if (endptr == str.data() || endptr != str.data() + str.size()) {
    *err = (std::string{"Expected option value to be integer, got '"} +
	    std::string{str} + "'");
    return 0;
  }
  // 即使消费了整个数字，范围错误仍使结果无效。
  if (errno) {
    *err = (std::string{"The option value '"} + std::string{str} +
	    "' seems to be invalid");
    return 0;
  }
  // 成功时清除错误，允许调用方辨认合法的零。
  *err = "";
  return ret;
}

// 以无符号范围解析整段输入，沿用库函数对前导负号的处理。
unsigned long long strict_strtoull(std::string_view str, int base, std::string *err)
{
  char *endptr;
  // 为本次转换单独检查系统错误。
  errno = 0; /* To distinguish success/failure after call (see man page) */
  auto ret = strtoull(str.data(), &endptr, base);
  // 必须实际读入数字且终点正好落在视图末尾。
  if (endptr == str.data() || endptr != str.data() + str.size()) {
    *err = (std::string{"Expected option value to be integer, got '"} +
        std::string{str} + "'");
    return 0;
  }
  // 完整数字仍可能超过无符号长整数的范围。
  if (errno) {
    *err = (std::string{"The option value '"} + std::string{str} +
        "' seems to be invalid");
    return 0;
  }
  // 清除既有错误后再返回数值。
  *err = "";
  return ret;
}

// 将长整数结果收窄为配置接口所需的整数。
int strict_strtol(std::string_view str, int base, std::string *err)
{
  // 先统一处理进制、尾部字符及长整数溢出。
  long long ret = strict_strtoll(str, base, err);
  // 已有错误时保留具体原因，避免用返回的零继续判定成功。
  if (!err->empty())
    return 0;
  // 强制转换之前检查上下界，防止截断后得到另一有效值。
  if ((ret < INT_MIN) || (ret > INT_MAX)) {
    ostringstream errStr;
    errStr << "The option value '" << str << "' seems to be invalid";
    *err = errStr.str();
    return 0;
  }
  return static_cast<int>(ret);
}

// 对以空字符结束的输入复用视图版本的范围检查。
int strict_strtol(const char *str, int base, std::string *err)
{
  return strict_strtol(std::string_view(str), base, err);
}

// 解析双精度数，底层以空字符确定文本结束位置。
double strict_strtod(std::string_view str, std::string *err)
{
  char *endptr;
  errno = 0; /* To distinguish success/failure after call (see man page) */
  // 取得数值和首个未转换字符的位置。
  double ret = strtod(str.data(), &endptr);
  // 上溢与下溢均按失败报告。
  if (errno == ERANGE) {
    ostringstream oss;
    oss << "strict_strtod: floating point overflow or underflow parsing '"
	<< str << "'";
    *err = oss.str();
    return 0.0;
  }
  // 用未消费的后缀与输入视图比较，识别完整文本中没有转换的情况。
  if (endptr == str) {
    ostringstream oss;
    oss << "strict_strtod: expected double, got: '" << str << "'";
    *err = oss.str();
    return 0;
  }
  // 只接受停在空字符处的结果，此处没有按视图长度比较终点。
  if (*endptr != '\0') {
    ostringstream oss;
    oss << "strict_strtod: garbage at end of string. got: '" << str << "'";
    *err = oss.str();
    return 0;
  }
  // 清空错误以区别转换成功的零和错误占位值。
  *err = "";
  return ret;
}

// 直接按单精度解析，使范围判断服从目标类型。
float strict_strtof(std::string_view str, std::string *err)
{
  char *endptr;
  errno = 0; /* To distinguish success/failure after call (see man page) */
  // 保留库函数给出的未消费后缀。
  float ret = strtof(str.data(), &endptr);
  // 单精度结果超出表示范围时优先报告范围错误。
  if (errno == ERANGE) {
    ostringstream oss;
    oss << "strict_strtof: floating point overflow or underflow parsing '"
	<< str << "'";
    *err = oss.str();
    return 0.0;
  }
  // 对以空字符结尾的完整文本，后缀仍等于原文表示没有读入数字。
  if (endptr == str) {
    ostringstream oss;
    oss << "strict_strtof: expected float, got: '" << str << "'";
    *err = oss.str();
    return 0;
  }
  // 即使只剩尾随空格也按多余字符拒绝。
  if (*endptr != '\0') {
    ostringstream oss;
    oss << "strict_strtof: garbage at end of string. got: '" << str << "'";
    *err = oss.str();
    return 0;
  }
  // 返回有效结果前撤销旧错误。
  *err = "";
  return ret;
}

// 将容量文本拆成十进制整数和二进制单位，按目标类型检查缩放范围。
template<typename T>
T strict_iec_cast(std::string_view str, std::string *err)
{
  // 空输入没有可换算的数值。
  if (str.empty()) {
    *err = "strict_iecstrtoll: value not specified";
    return 0;
  }
  // get a view of the unit and of the value
  std::string_view unit;
  // 默认整串都是数字部分，出现单位后再缩短视图。
  std::string_view n = str;
  // 正负号暂留给整数解析器检查位置。
  size_t u = str.find_first_not_of("0123456789-+");
  // 移位数初始为零，无单位时保留原值。
  int m = 0;
  // deal with unit prefix if there is one
  // 第一个非数字且非符号的字符开始单位部分。
  if (u != std::string_view::npos) {
    n = str.substr(0, u);
    unit = str.substr(u, str.length() - u);
    // handling cases when prefixes entered as KB, MB, ...
    // and KiB, MiB, ....
    // 多字符单位去掉最后的大写字节标记，单独的 B 保留给后续判断。
    if (unit.length() > 1 && unit.back() == 'B') {
      unit = unit.substr(0, unit.length() - 1);
    }
    // we accept both old si prefixes as well as the proper iec prefixes
    // i.e. K, M, ... and Ki, Mi, ...
    // 去掉尾标后只容纳一个前缀和可选的小写 i。
    if (unit.length() > 2) {
      *err = "strict_iecstrtoll: illegal prefix (length > 2)";
      return 0;
    }
    // 双字符形式必须以小写 i 结束。
    if ((unit.back() == 'i') || (unit.length() == 1)) {
      if (unit.back() == 'i') {
        // 字节本身没有对应的二进制倍数前缀。
        if (unit.front() == 'B') {
          *err = "strict_iecstrtoll: illegal prefix \"Bi\"";
          return 0;
        }
      }
      // 从 K 到 E 每升一级增加十位，因而 K 和 Ki 都按一千零二十四换算。
      switch(unit.front()) {
        case 'K':
          m = 10;
          break;
        case 'M':
          m = 20;
          break;
        case 'G':
          m = 30;
          break;
        case 'T':
          m = 40;
          break;
        case 'P':
          m = 50;
          break;
        case 'E':
          m = 60;
          break;
        // 单独的字节单位沿用零移位。
        case 'B':
          break;
        // 未识别的首字符不能作为容量单位。
        default:
          *err = ("strict_iecstrtoll: unit prefix not recognized '" + std::string{unit} + "' ");
          return 0;
      }
    }
    else {
      // 拒绝第二个字符不符合约定的双字符单位。
      *err = ("strict_iecstrtoll: illegal prefix '" + std::string{unit} + "' ");
      return 0;
    }   
  }

  // 数值部分先按有符号长整数解析，失败时错误信息随零值保留。
  long long ll = strict_strtoll(n, 10, err);
  // 在提升到无符号类型前拒绝负值，避免绕回大正数。
  if (ll < 0 && !std::numeric_limits<T>::is_signed) {
    *err = "strict_iecstrtoll: value should not be negative";
    return 0;
  }
  // 移位数必须小于目标位宽，不能靠移位后的结果判断溢出。
  if (static_cast<unsigned>(m) >= sizeof(T) * CHAR_BIT) {
    *err = ("strict_iecstrtoll: the IEC prefix is too large for the designated "
        "type");
    return 0;
  }
  // 选取共同类型，使目标边界和原数可在相同宽度下比较。
  using promoted_t = typename std::common_type<decltype(ll), T>::type;
  // 将最小值反向缩放，提前排除换算后过小的负数。
  if (static_cast<promoted_t>(ll) <
      static_cast<promoted_t>(std::numeric_limits<T>::min()) >> m) {
    *err = "strict_iecstrtoll: value seems to be too small";
    return 0;
  }
  // 用最大值右移后的上界限制倍率放大前的数值。
  if (static_cast<promoted_t>(ll) >
      static_cast<promoted_t>(std::numeric_limits<T>::max()) >> m) {
    *err = "strict_iecstrtoll: value seems to be too large";
    return 0;
  }
  // 范围检查通过后按二的幂换算。
  return (ll << m);
}

// 为配置等调用点提供这些具体整数类型的链接实例。
template int strict_iec_cast<int>(std::string_view str, std::string *err);
template long strict_iec_cast<long>(std::string_view str, std::string *err);
template long long strict_iec_cast<long long>(std::string_view str, std::string *err);
template uint64_t strict_iec_cast<uint64_t>(std::string_view str, std::string *err);
template uint32_t strict_iec_cast<uint32_t>(std::string_view str, std::string *err);

// 容量配置统一走无符号六十四位的二进制换算。
uint64_t strict_iecstrtoll(std::string_view str, std::string *err)
{
  return strict_iec_cast<uint64_t>(str, err);
}

// 按十进制倍率解析整数配置，用乘法前的范围检查防止溢出。
template<typename T>
T strict_si_cast(std::string_view str, std::string *err)
{
  // 缺少数值时直接设置错误，不能取末字符。
  if (str.empty()) {
    *err = "strict_sistrtoll: value not specified";
    return 0;
  }
  // 默认不裁剪输入，指数为零时倍率为一。
  std::string_view n = str;
  int m = 0;
  // deal with unit prefix is there is one
  // 出现非数字且非符号字符时，仅检查最后一个字符作为后缀。
  if (str.find_first_not_of("0123456789+-") != std::string_view::npos) {
    const char &u = str.back();
    // 从 K 到 E 分别对应十的三次方到十八次方。
    if (u == 'K')
      m = 3;
    else if (u == 'M')
      m = 6;
    else if (u == 'G')
      m = 9;
    else if (u == 'T')
      m = 12;
    else if (u == 'P')
      m = 15;
    else if (u == 'E')
      m = 18;
    // 未识别的尾字符直接报错，B 则继续进入数字解析。
    else if (u != 'B') {
      *err = "strict_si_cast: unit prefix not recognized";
      return 0;
    }

    // 只有非零指数才裁掉末字符，故单独后缀 B 仍会使整数解析失败。
    if (m >= 3)
      n = str.substr(0, str.length() -1);
  }

  // 余下文字必须完整转换，额外单位字符不能混在数字部分。
  long long ll = strict_strtoll(n, 10, err);
  // 无符号目标在类型提升前排除负数。
  if (ll < 0 && !std::numeric_limits<T>::is_signed) {
    *err = "strict_sistrtoll: value should not be negative";
    return 0;
  }
  // 用共同整数类型保存待放大的值和倍率。
  using promoted_t = typename std::common_type<decltype(ll), T>::type;
  auto v = static_cast<promoted_t>(ll);
  // 将十进制指数转换为整数乘数。
  auto coefficient = static_cast<promoted_t>(powl(10, m));
  // 用目标上下界除以倍率，若原值会被截到边界则拒绝本次转换。
  if (v != std::clamp(v,
		      (static_cast<promoted_t>(std::numeric_limits<T>::min()) /
		       coefficient),
		      (static_cast<promoted_t>(std::numeric_limits<T>::max()) /
		       coefficient))) {
    *err = "strict_sistrtoll: value out of range";
    return 0;
  }
  // 只有缩放后仍可表示才执行乘法。
  return v * coefficient;
}

// 为有符号与无符号配置类型实例化十进制换算。
template int strict_si_cast<int>(std::string_view str, std::string *err);
template long strict_si_cast<long>(std::string_view str, std::string *err);
template long long strict_si_cast<long long>(std::string_view str, std::string *err);
template uint64_t strict_si_cast<uint64_t>(std::string_view str, std::string *err);
template uint32_t strict_si_cast<uint32_t>(std::string_view str, std::string *err);
