// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#include "common/ceph_argparse.h"

#include <stdarg.h>

#include "auth/Auth.h"
#include "common/config.h"
#include "common/strtol.h" // for strict_strtof()
#include "common/version.h"
#include "include/str_list.h"

#include <sstream>

/*
 * Ceph argument parsing library
 *
 * We probably should eventually replace this with something standard like popt.
 * Until we do that, though, this file is the place for argv parsing
 * stuff to live.
 */

#undef dout
#undef pdout
#undef derr
#undef generic_dout
#undef dendl

// 利用目标类型选择严格转换函数，把错误单独传给调用方。
struct strict_str_convert {
  // 借用待转换字符串，只在其存储有效时执行转换。
  const char *str;
  // 指向调用方用于接收转换错误的字符串。
  std::string *err;
  // 构造时仅保存两个地址，赋给目标类型时才开始解析。
  strict_str_convert(const char *str,  std::string *err)
    : str(str), err(err) {}

  // 浮点目标使用单精度解析。
  inline operator float() const
  {
    return strict_strtof(str, err);
  }
  // 普通整数按十进制读取，不按前导零切换进制。
  inline operator int() const
  {
    return strict_strtol(str, 10, err);
  }
  // 长整数使用更宽的十进制转换路径。
  inline operator long long() const
  {
    return  strict_strtoll(str, 10, err);
  }
};

// 通过流提取以空白分隔的参数，不解释命令行引号。
void string_to_vec(std::vector<std::string>& args, std::string argstr)
{
  std::istringstream iss(argstr);
  // 逐个提取单词，已有参数保持在结果前端。
  while(iss) {
    std::string sub;
    iss >> sub;
    // 最后一次没有提取到内容时停止，避免追加空项。
    if (sub == "") break;
    args.push_back(sub);
  }
}

// 以首次独立出现的双横线为界，分离选项与后续参数。
std::pair<std::vector<const char*>, std::vector<const char*>>
split_dashdash(const std::vector<const char*>& args) {
  // 只有整个参数恰好等于分隔符才终止搜索。
  auto dashdash = std::find_if(args.begin(), args.end(),
			       [](const char* arg) {
				 return strcmp(arg, "--") == 0;
			       });
  // 未找到分隔符时所有项都落在选项侧。
  std::vector<const char*> options{args.begin(), dashdash};
  // 存在分隔符时越过它，合并两组参数时再统一补回。
  if (dashdash != args.end()) {
    ++dashdash;
  }
  // 后半段原样保留，包括之后再次出现的双横线。
  std::vector<const char*> arguments{dashdash, args.end()};
  return {std::move(options), std::move(arguments)};
}

// 这把进程内互斥锁串行化缓存初始化、取指针和清空操作。
static std::mutex g_str_vec_lock;
// 全局字符串为返回的字符指针提供存储，缓存不按环境变量名分组。
static std::vector<std::string> g_str_vec;

// 调用方必须先结束缓存指针的使用，锁无法保护已经返回的指针。
void clear_g_str_vec()
{
  // 与取指针共用同一把锁，避免在遍历缓存时销毁字符串。
  g_str_vec_lock.lock();
  // 清空后此前借出的地址不再可用，下一次调用可重新读取环境。
  g_str_vec.clear();
  // 完成清空后允许其他线程重新填充。
  g_str_vec_lock.unlock();
}

// 将环境选项放到命令行选项之前，并分别合并两边的位置参数。
void env_to_vec(std::vector<const char*>& args, const char *name)
{
  // 空名称指针表示读取默认环境变量。
  if (!name)
    name = "CEPH_ARGS";

  /*
   * We can only populate str_vec once. Other threads could hold pointers into
   * it, so clearing it out and replacing it is not currently safe.
   */
  // 持锁覆盖空检查与首次填充，避免两个线程同时改动字符串存储。
  g_str_vec_lock.lock();
  // 已有非空缓存时直接复用，即使本次传入了另一个变量名。
  if (g_str_vec.empty()) {
    // 仅在缓存为空时读取进程环境。
    char *p = getenv(name);
    // 变量不存在时先解锁再返回，调用方参数保持原样。
    if (!p) {
      g_str_vec_lock.unlock();
      return;
    }
    // 按空格拆分并把各项保存到进程级字符串向量。
    get_str_vec(p, " ", g_str_vec);
  }

  std::vector<const char*> env;
  // 仍在锁内逐个借用字符地址，局部向量只复制指针。
  for (const auto& s : g_str_vec) {
    env.push_back(s.c_str());
  }
  // 解锁后只整理指针，缓存字符串必须继续存活。
  g_str_vec_lock.unlock();
  // 单独切分环境参数，防止其中的分隔符截断原命令行的选项。
  auto [env_options, env_arguments] = split_dashdash(env);

  // 先保存原命令行两段，再重建调用方的向量。
  auto [options, arguments] = split_dashdash(args);
  args.clear();
  // 两组选项各自保序，命令行选项排在环境选项之后。
  args.insert(args.end(), env_options.begin(), env_options.end());
  args.insert(args.end(), options.begin(), options.end());
  // 两侧都没有尾随参数时不保留孤立的分隔符。
  if (arguments.empty() && env_arguments.empty()) {
    return;
  }
  // 只补一个分隔符，后接环境参数和原命令行参数。
  args.push_back("--");
  args.insert(args.end(), env_arguments.begin(), env_arguments.end());
  args.insert(args.end(), arguments.begin(), arguments.end());
}

// 略过程序名，按参数个数复制指针而不复制字符内容。
std::vector<const char*> argv_to_vec(int argc, const char* const * argv)
{
  // 输入至少应有程序名这一项。
  assert(argc > 0);
  return {argv + 1, argv + argc};
}

// 把程序名放回首位，返回按计数访问的参数数组。
void vec_to_argv(const char *argv0, std::vector<const char*>& args,
                 int *argc, const char ***argv)
{
  // 分配量只包括程序名和实际参数，没有额外的空指针哨兵。
  *argv = (const char**)malloc(sizeof(char*) * (args.size() + 1));
  // 分配失败时抛出异常，不继续写入数组。
  if (!*argv)
    throw std::bad_alloc();
  // 首项由单独传入的程序名占据。
  *argc = 1;
  (*argv)[0] = argv0;

  // 原参数按顺序借用，调用方只需用 free 释放新数组。
  for (unsigned i=0; i<args.size(); i++)
    (*argv)[(*argc)++] = args[i];
}

// 初步区分负数和后续选项，数值是否合法还需严格转换。
void ceph_arg_value_type(const char * nextargstr, bool *bool_option, bool *bool_numeric)
{
  bool is_numeric = true;
  bool is_float = false;
  bool is_option;

  // 空指针直接返回，两个输出保留调用方原值。
  if (nextargstr == NULL) {
    return;
  }

  // 少于两个字符时先排除双横线前缀。
  if (strlen(nextargstr) < 2) {
    is_option = false;
  } else {
    // 先识别长选项，再由下面的扫描补判短选项。
    is_option = (nextargstr[0] == '-') && (nextargstr[1] == '-');
  }

  // 扫描每个字符，数字之外只容许开头的负号和一个小数点。
  for (unsigned int i = 0; i < strlen(nextargstr); i++) {
    if (!(nextargstr[i] >= '0' && nextargstr[i] <= '9')) {
      // May be negative numeral value
      // 负号后至少还要有一个字符，单独的横线不按负数处理。
      if ((i == 0) && (strlen(nextargstr) >= 2))  {
	if (nextargstr[0] == '-')
	  continue;
      }
      // 记录首个小数点，第二个会落入非法字符分支。
      if ( (nextargstr[i] == '.') && (is_float == false) ) {
        is_float = true;
        continue;
      }
        
      // 出现其他字符后即可停止数值预判。
      is_numeric = false;
      break;
    }
  }

  // -<option>
  // 以横线开头又不像数值的文本视作另一个选项。
  if (nextargstr[0] == '-' && is_numeric == false) {
    is_option = true;
  }

  // 分别交回两个判断，供数值重载区分缺值和格式错误。
  *bool_option = is_option;
  *bool_numeric = is_numeric;

  return;
}


// 将监视器地址文本拆成地址组，解析错误时不回滚已追加的组。
bool parse_ip_port_vec(const char *s, std::vector<entity_addrvec_t>& vec, int type)
{
  // first split by [ ;], which are not valid for an addrvec
  std::list<std::string> items;
  // 先按空格和分号分段，保留组内可能用到的逗号。
  get_str_list(s, " ;", items);

  // 每段都从首字符重新解析。
  for (auto& i : items) {
    const char *s = i.c_str();
    // 一段内可以连续出现多个地址或地址组。
    while (*s) {
      const char *end;

      // try parsing as an addr
      entity_addr_t a;
      // 单地址解析优先，调用方指定的默认地址类型只传入这条路径。
      if (a.parse(s, &end, type)) {
	// 用单个地址构造一组并从解析器返回的位置继续。
	vec.push_back(entity_addrvec_t(a));
	s = end;
	// 跳过地址之间的逗号，避免下一轮把它当作地址开头。
	if (*s == ',') {
	  ++s;
	}
	continue;
      }

      // ok, try parsing as an addrvec
      entity_addrvec_t av;
      // 单地址失败后再尝试完整地址组，两种形式都不成立才报错。
      if (!av.parse(s, &end)) {
	return false;
      }
      // 保留同组内多个地址的关联，继续解析剩余文本。
      vec.push_back(av);
      s = end;
      // 地址组后的逗号也只作分隔符。
      if (*s == ',') {
	++s;
      }
    }
  }
  // 空输入也可能成功，监视器映射另行判断结果是否为空。
  return true;
}

// The defaults for CephInitParameters
// 配置尚未加载时先按模块类型建立默认实体。
CephInitParameters::CephInitParameters(uint32_t module_type_)
  : module_type(module_type_)
{
  // 默认标识为 admin，后续可被标识或完整名称选项覆盖。
  name.set(module_type, "admin");
}

// 统一选项名中横线和下划线的写法，值部分保留原文。
static void dashes_to_underscores(const char *input, char *output)
{
  char c = 0;
  char *o = output;
  const char *i = input;
  // first two characters are copied as-is
  // 头两个字符原样复制，遇到终止符立即结束以兼容短字符串。
  *o = *i++;
  if (*o++ == '\0')
    return;
  *o = *i++;
  if (*o++ == '\0')
    return;
  // 从第三个字符起仅改写等号之前的名称。
  for (; ((c = *i)); ++i) {
    // 等号及其后的所有字符整体复制，路径中的横线不会被替换。
    if (c == '=') {
      strcpy(o, i);
      return;
    }
    // 名称内的横线归一化为下划线，其他字符照抄。
    if (c == '-')
      *o++ = '_';
    else
      *o++ = c;
  }
  // 没有等号时由本函数补齐字符串终止符。
  *o++ = '\0';
}

// 供最终解析阶段消费分隔符，停止扫描由调用方执行。
/** Once we see a standalone double dash, '--', we should remove it and stop
 * looking for any other options and flags. */
bool ceph_argparse_double_dash(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i)
{
  // 仅匹配独立的双横线，普通长选项不受影响。
  if (strcmp(*i, "--") == 0) {
    // 删除后把游标交回第一个尾随参数或末端。
    i = args.erase(i);
    return true;
  }
  return false;
}

// 在无值选项的别名表中查找当前参数。
bool ceph_argparse_flag(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, ...)
{
  const char *first = *i;
  char tmp[strlen(first)+1];
  // 用临时副本规范化输入，未匹配时原参数不变。
  dashes_to_underscores(first, tmp);
  first = tmp;
  va_list ap;

  va_start(ap, i);
  // 逐个取出调用方传入的候选名称。
  while (1) {
    const char *a = va_arg(ap, char*);
    // 空指针表示别名耗尽，结束可变参数访问并保留游标。
    if (a == NULL) {
      va_end(ap);
      return false;
    }
    char a2[strlen(a)+1];
    // 候选名与输入应用相同的横线转换。
    dashes_to_underscores(a, a2);
    // 要求整串相同，不能把带值形式当成无值开关。
    if (strcmp(a2, first) == 0) {
      // 删除匹配项并关闭可变参数访问，游标已指向下一项。
      i = args.erase(i);
      va_end(ap);
      return true;
    }
  }
}

// 布尔值只接受两组精确拼写，不忽略大小写。
static bool check_bool_str(const char *val, int *ret)
{
  // 肯定词和数字一都写回开启状态。
  if ((strcmp(val, "true") == 0) || (strcmp(val, "1") == 0)) {
    *ret = 1;
    return true;
  // 否定词和数字零都写回关闭状态。
  } else if ((strcmp(val, "false") == 0) || (strcmp(val, "0") == 0)) {
    *ret = 0;
    return true;
  }
  // 未识别时不改结果，由外层决定是报错还是保留下一项。
  return false;
}

// 布尔开关区分等号显式值、独立值和省略值三种形式。
static bool va_ceph_argparse_binary_flag(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, int *ret,
	std::ostream *oss, va_list ap)
{
  const char *first = *i;
  char tmp[strlen(first)+1];
  // 先规范化选项名，保留等号后的原始值。
  dashes_to_underscores(first, tmp);
  first = tmp;

  // does this argument match any of the possibilities?
  // 依次尝试别名，只有名称后接等号或终止符才算匹配。
  while (1) {
    const char *a = va_arg(ap, char*);
    // 未匹配任何别名时不消费参数。
    if (a == NULL)
      return false;
    int strlen_a = strlen(a);
    char a2[strlen_a+1];
    // 候选名称也要归一化，才能兼容两种分隔写法。
    dashes_to_underscores(a, a2);
    if (strncmp(a2, first, strlen(a2)) == 0) {
      // 等号明确指定了值，即使无效也消费整个选项。
      if (first[strlen_a] == '=') {
	i = args.erase(i);
	// 从本地副本取值，删除向量项后仍能读取。
	const char *val = first + strlen_a + 1;
        // 能识别的值已写回，直接报告匹配。
        if (check_bool_str(val, ret)) {
	  return true;
	}
	// 提供了错误流时才附加错误详情。
	if (oss) {
	  (*oss) << "Parse error parsing binary flag  " << a
	         << ". Expected true or false, but got '" << val << "'\n";
	}
	// 非法显式值以负错误码交回，返回真仍表示该选项已处理。
	*ret = -EINVAL;
	return true;
      }
      // 裸名称先试探下一项是否可作布尔值。
      else if (first[strlen_a] == '\0') {
        auto next = i+1;
        // 末端、空指针或横线开头的下一项都不作为独立布尔值。
        if (next != args.end() &&
            *next &&
            (*next)[0] != '-') {
          // 只有识别出合法布尔值才连续删除名称和值。
          if (check_bool_str(*next, ret)) {
            i = args.erase(i);
            i = args.erase(i);
            return true;
          }
        }
        // 其余情况仅消费名称并默认开启，把下一项留给后续解析。
        i = args.erase(i);
        *ret =  1;
	return true;
      }
    }
  }
}

// 由公开入口管理别名列表的寿命，将匹配结果和布尔值分别交回。
bool ceph_argparse_binary_flag(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, int *ret,
	std::ostream *oss, ...)
{
  bool r;
  va_list ap;
  va_start(ap, oss);
  // 内部函数负责移动游标，返回后统一结束可变参数访问。
  r = va_ceph_argparse_binary_flag(args, i, ret, oss, ap);
  va_end(ap);
  return r;
}

// 带值选项内部用零、正数和负数区分未匹配、已取值和缺值。
static int va_ceph_argparse_witharg(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, std::string *ret,
	std::ostream &oss, va_list ap)
{
  const char *first = *i;
  char tmp[strlen(first)+1];
  // 仅在副本上转换名称，原始参数供其他解析器使用。
  dashes_to_underscores(first, tmp);
  first = tmp;

  // does this argument match any of the possibilities?
  // 逐个试探别名，前缀相同但名称更长时继续寻找。
  while (1) {
    const char *a = va_arg(ap, char*);
    // 列表结束且没有命中时保持输入不变。
    if (a == NULL)
      return 0;
    int strlen_a = strlen(a);
    char a2[strlen_a+1];
    // 对候选名采用和输入相同的规范化规则。
    dashes_to_underscores(a, a2);
    if (strncmp(a2, first, strlen(a2)) == 0) {
      // 等号形式只占一项，等号后为空也会写回空串。
      if (first[strlen_a] == '=') {
	*ret = first + strlen_a + 1;
	i = args.erase(i);
	return 1;
      }
      // 完整匹配裸名称时必须从后一项取值。
      else if (first[strlen_a] == '\0') {
	// find second part (or not)
	// 名称已经位于末尾时记录缺值并消费该名称。
	if (i+1 == args.end()) {
	  oss << "Option " << *i << " requires an argument." << std::endl;
	  i = args.erase(i);
	  // 负返回值让不同公开重载选择各自的错误策略。
	  return -EINVAL;
	}
	// 删除名称后游标直接指向值，即使它形似另一选项也会被取走。
	i = args.erase(i);
	// 先复制字符串再删除值项，避免继续使用失效的向量位置。
	*ret = *i;
	i = args.erase(i);
	return 1;
      }
    }
  }
}

// 数值重载先消费文本再转换，失败也不会把参数放回原向量。
template<class T>
bool ceph_argparse_witharg(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, T *ret,
	std::ostream &oss, ...)
{
  int r;
  va_list ap;
  bool is_option = false;
  bool is_numeric = true;
  std::string str;
  va_start(ap, oss);
  // 取值和匹配沿用字符串路径，随后关闭别名列表。
  r = va_ceph_argparse_witharg(args, i, &str, oss, ap);
  va_end(ap);
  // 只有完全没有匹配才允许调用方尝试其他解析器。
  if (r == 0) {
    return false;
  // 缺值已写入错误流，此处分支不改目标变量。
  } else if (r < 0) {
    return true;
  }

  // 判断已取出的文本是否像另一个选项或数值。
  ceph_arg_value_type(str.c_str(), &is_option, &is_numeric);
  // 初筛失败会写入失败常量，调用方还需检查错误流。
  if ((is_option == true) || (is_numeric == false)) {
    *ret = EXIT_FAILURE;
    // 疑似下一选项时报告缺值，普通非数值则报告格式错误。
    if (is_option == true) {
      oss << "Missing option value";
    } else {
      oss << "The option value '" << str << "' is invalid";
    }
    return true;
  }

  std::string err;
  // 由目标类型选择严格转换，继续检查范围和完整格式。
  T myret = strict_str_convert(str.c_str(), &err);
  // 转换结果先写回，不能仅凭返回真认定数值有效。
  *ret = myret;
  // 严格转换的错误信息追加到调用方提供的流。
  if (!err.empty()) {
    oss << err;
  }
  return true;
}

// 为普通整数参数提供可链接的转换实现。
template bool ceph_argparse_witharg<int>(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, int *ret,
	std::ostream &oss, ...);

// 宽整数参数使用长整数转换路径。
template bool ceph_argparse_witharg<long long>(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, long long *ret,
	std::ostream &oss, ...);

// 单精度参数使用浮点转换路径。
template bool ceph_argparse_witharg<float>(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, float *ret,
	std::ostream &oss, ...);

// 显式提供错误流时由调用方决定缺值后的处理方式。
bool ceph_argparse_witharg(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, std::string *ret,
	std::ostream &oss, ...)
{
  int r;
  va_list ap;
  va_start(ap, oss);
  // 取值错误也经过统一的可变参数收尾。
  r = va_ceph_argparse_witharg(args, i, ret, oss, ap);
  va_end(ap);
  // 缺值与成功均表示匹配过该选项。
  return r != 0;
}

// 未指定错误流时将缺值视为无法继续初始化的错误。
bool ceph_argparse_witharg(std::vector<const char*> &args,
	std::vector<const char*>::iterator &i, std::string *ret, ...)
{
  int r;
  va_list ap;
  va_start(ap, ret);
  // 解析器直接向标准错误流报告缺少的值。
  r = va_ceph_argparse_witharg(args, i, ret, std::cerr, ap);
  va_end(ap);
  // 结束可变参数访问后立即退出，不进行正常栈展开。
  if (r < 0)
    _exit(1);
  return r != 0;
}

// 在读取配置前取出集群、配置来源及实体身份。
CephInitParameters ceph_argparse_early_args
	  (std::vector<const char*>& args, uint32_t module_type,
	   std::string *cluster, std::string *conf_file_list)
{
  // 从模块默认身份开始，后出现的同类选项可覆盖先前选择。
  CephInitParameters iparams(module_type);
  std::string val;

  auto orig_args = args;

  // 匹配时由删除操作更新游标，只有未识别项需要手动前进。
  for (std::vector<const char*>::iterator i = args.begin(); i != args.end(); ) {
    // 保留分隔符，后续配置解析仍需知道选项边界。
    if (strcmp(*i, "--") == 0) {
      /* Normally we would use ceph_argparse_double_dash. However, in this
       * function we *don't* want to remove the double dash, because later
       * argument parses will still need to see it. */
      break;
    }
    else if (ceph_argparse_flag(args, i, "--version", "-v", (char*)NULL)) {
      std::cout << pretty_version_to_str() << std::endl;
      _exit(0);
    }
    // 保存配置文件列表，交由全局初始化阶段读取。
    else if (ceph_argparse_witharg(args, i, &val, "--conf", "-c", (char*)NULL)) {
      *conf_file_list = val;
    }
    // 仅记录禁用配置文件的请求，具体读取策略由初始化阶段决定。
    else if (ceph_argparse_flag(args, i, "--no-config-file", (char*)NULL)) {
      iparams.no_config_file = true;
    }
    // 集群名称独立交回，用于后续配置选择。
    else if (ceph_argparse_witharg(args, i, &val, "--cluster", (char*)NULL)) {
      *cluster = val;
    }
    // 客户端保留短选项 -i 给后续解析，其他模块用它设置实体标识。
    else if ((module_type != CEPH_ENTITY_TYPE_CLIENT) &&
	     (ceph_argparse_witharg(args, i, &val, "-i", (char*)NULL))) {
      iparams.name.set_id(val);
    }
    // 长选项只替换标识部分，保留当前实体类型。
    else if (ceph_argparse_witharg(args, i, &val, "--id", "--user", (char*)NULL)) {
      iparams.name.set_id(val);
    }
    // 完整名称可同时指定类型与标识。
    else if (ceph_argparse_witharg(args, i, &val, "--name", "-n", (char*)NULL)) {
      // 无法解析为有效实体时终止初始化，避免沿用错误身份。
      if (!iparams.name.from_str(val)) {
	std::cerr << "error parsing '" << val << "': expected string of the form TYPE.ID, "
		  << "valid types are: " << EntityName::get_valid_types_as_str()
		  << std::endl;
	_exit(1);
      }
    }
    else if (ceph_argparse_flag(args, i, "--show_args", (char*)NULL)) {
      std::cout << "args: ";
      for (std::vector<const char *>::iterator ci = orig_args.begin(); ci != orig_args.end(); ++ci) {
	if (ci != orig_args.begin())
	  std::cout << " ";
	std::cout << *ci;
      }
      std::cout << std::endl;
    }
    else {
      // ignore
      // 让未消费项留在向量中供配置或应用层再次解析。
      ++i;
    }
  }
  // 交回最终初始化参数，集群名和配置文件列表已通过输出指针写回。
  return iparams;
}

static void generic_usage(bool is_server)
{
  std::cout <<
    "  --conf/-c FILE    read configuration from the given configuration file" << std::endl <<
    (is_server ?
    "  --id/-i ID        set ID portion of my name" :
    "  --id ID           set ID portion of my name") << std::endl <<
    "  --name/-n TYPE.ID set name" << std::endl <<
    "  --cluster NAME    set cluster name (default: ceph)" << std::endl <<
    "  --setuser USER    set uid to user or uid (and gid to user's gid)" << std::endl <<
    "  --setgroup GROUP  set gid to group or gid" << std::endl <<
    "  --version         show version and quit" << std::endl
    << std::endl;

  if (is_server) {
    std::cout <<
      "  -d                run in foreground, log to stderr" << std::endl <<
      "  -f                run in foreground, log to usual location" << std::endl <<
      std::endl <<
      "  --debug_ms N      set message debug level (e.g. 1)" << std::endl;
  }

  std::cout.flush();
}

bool ceph_argparse_need_usage(const std::vector<const char*>& args)
{
  if (args.empty()) {
    return true;
  }
  for (auto a : args) {
    if (strcmp(a, "-h") == 0 ||
	strcmp(a, "--help") == 0) {
      return true;
    }
  }
  return false;
}

void generic_server_usage()
{
  generic_usage(true);
}

void generic_client_usage()
{
  generic_usage(false);
}
