// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public
 * License version 2, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/common_fwd.h"
#include "common/BackTrace.h"
#include "common/cmdparse.h"
#include "common/Formatter.h"
#include "common/debug.h"
#include "common/strtol.h"
#include "include/ceph_assert.h"	// boost clobbers this
#include "include/container_ios.h"

#include "json_spirit/json_spirit.h"
#include "common/ceph_json.h"

#include <ostream>
#include <sstream>

using std::is_same_v;
using std::ostringstream;
using std::string;
using std::stringstream;
using std::string_view;
using std::vector;

using namespace std::literals;

/**
 * Given a cmddesc like "foo baz name=bar,type=CephString",
 * return the prefix "foo baz".
 */
namespace ceph::common {
// 从注册签名提取固定命令词，供调用方按前缀定位处理函数。
std::string cmddesc_get_prefix(const std::string_view &cmddesc)
{
  // 按视图长度复制输入，流读取不依赖原缓冲区末尾有空字符。
  string tmp(cmddesc); // FIXME: stringstream ctor can't take string_view :(
  stringstream ss(tmp);
  std::string word;
  std::ostringstream result;
  bool first = true;
  // 按单个空格切词，连续空格可能产生空词。
  while (std::getline(ss, word, ' ')) {
    // 首个含逗号或等号的词标志参数区开始，后续内容不再参与匹配。
    if (word.find_first_of(",=") != string::npos) {
      break;
    }

    // 只在已输出过词时补分隔符，保留多词前缀。
    if (!first) {
      result << " ";
    }
    result << word;
    first = false;
  }

  // 返回独立字符串，局部流销毁后仍可作索引键。
  return result.str();
}

// 键和值都借用签名片段，必须在原字符串改写或销毁前消费。
using arg_desc_t = std::map<std::string_view, std::string_view>;

// Snarf up all the key=val,key=val pairs, put 'em in a dict.
// 把单个参数词拆成属性表，供兼容改写和校验共用。
arg_desc_t cmddesc_get_args(const string_view cmddesc)
{
  arg_desc_t arg_desc;
  // 每次回调只解析逗号之间的一项属性。
  for_each_substr(cmddesc, ",", [&](auto kv) {
      // key=value; key by itself implies value is bool true
      // name="name" means arg dict will be titled 'name'
      // 只用首个等号划界，值中后续等号仍是内容。
      auto equal = kv.find('=');
      // 无等号时跳过本项，裸词不会生成布尔属性。
      if (equal == kv.npos) {
	// it should be the command
	return;
      }
      auto key = kv.substr(0, equal);
      auto val = kv.substr(equal + 1);
      // 同名属性以后出现的值为准。
      arg_desc[key] = val;
    });
  return arg_desc;
}

// 将整条签名转换为旧版监视器和客户端理解的文本。
std::string cmddesc_get_prenautilus_compat(const std::string &cmddesc)
{
  std::vector<std::string> out;
  stringstream ss(cmddesc);
  std::string word;
  // 记录是否实际替换过布尔参数，以便无变化时保留原串。
  bool changed = false;
  // 逐词保留命令和参数的相对顺序。
  while (std::getline(ss, word, ' ')) {
    // if no , or =, must be a plain word to put out
    // 固定命令词无需拆解，直接进入结果序列。
    if (word.find_first_of(",=") == string::npos) {
      out.push_back(word);
      continue;
    }
    // 属性视图借用本轮的词，必须在下一次读取前完成重组。
    auto desckv = cmddesc_get_args(word);
    auto j = desckv.find("type");
    // 仅对显式声明的布尔类型生成旧式选项。
    if (j != desckv.end() && j->second == "CephBool") {
      // Instruct legacy clients or mons to send --foo-bar string in place
      // of a 'true'/'false' value
      std::ostringstream oss;
      // 在参数名前加双横线，得到旧端要回传的开关。
      oss << "--" << desckv["name"];
      std::string val = oss.str();
      // 参数名中的下划线在选项值里改为连字符。
      std::replace(val.begin(), val.end(), '_', '-');
      // 保留原字段名，用唯一允许的字符串替代布尔类型。
      desckv["type"] = "CephChoices";
      desckv["strings"] = val;
      std::ostringstream fss;
      // 按映射键序重新串联属性，局部选项字符串此时仍存活。
      for (auto k = desckv.begin(); k != desckv.end(); ++k) {
	// 仅在相邻属性间插入逗号。
	if (k != desckv.begin()) {
	  fss << ",";
	}
	fss << k->first << "=" << k->second;
      }
      // 将重写后的词复制到结果中，解除对局部视图的依赖。
      out.push_back(fss.str());
      changed = true;
    } else {
      // 非布尔参数直接保留原属性顺序。
      out.push_back(word);
    }
  }
  // 没有发生替换时避免重拼改变空格。
  if (!changed) {
    return cmddesc;
  }
  std::string o;
  // 将固定词和改写后的参数按原次序合成完整签名。
  for (auto i = out.begin(); i != out.end(); ++i) {
    if (i != out.begin()) {
      o += " ";
    }
    o += *i;
  }
  return o;
}

/**
 * Read a command description list out of cmd, and dump it to f.
 * A signature description is a set of space-separated words;
 * see MonCommands.h for more info.
 */

// 将签名编码为字面词和参数对象组成的数组内容。
void
dump_cmd_to_json(Formatter *f, uint64_t features, const string& cmd)
{
  // put whole command signature in an already-opened container
  // elements are: "name", meaning "the typeless name that means a literal"
  // an object {} with key:value pairs representing an argument

  stringstream ss(cmd);
  std::string word;
  // 分隔符前默认允许位置传参。
  bool positional = true;

  // 逐词编码使客户端看到的参数顺序与注册签名一致。
  while (std::getline(ss, word, ' ')) {
    // 双横线只切换后续参数的模式，本身不作为数组元素。
    if (word == "--") {
      positional = false;
      continue;
    }

    // if no , or =, must be a plain word to put out
    // 普通词作为字符串写入，与结构化的参数描述区分。
    if (word.find_first_of(",=") == string::npos) {
      f->dump_string("arg", word);
      continue;
    }

    // accumulate descriptor keywords in desckv
    // 临时属性表只在本轮输出期间使用。
    auto desckv = cmddesc_get_args(word);
    // name the individual desc object based on the name key
    // 用参数名开启对象，结束后继续向外层签名数组追加。
    f->open_object_section(desckv["name"]);

    // Compatibility for pre-nautilus clients that don't know about CephBool
    // 兼容选项的存储要一直保留到属性输出完毕。
    std::string val;
    // 按连接协商出的特性决定是否降级布尔描述。
    if (!HAVE_FEATURE(features, SERVER_NAUTILUS)) {
      auto i = desckv.find("type");
      // 旧端只需为布尔参数改写类型和允许值。
      if (i != desckv.end() && i->second == "CephBool") {
        // Instruct legacy clients to send --foo-bar string in place
        // of a 'true'/'false' value
        std::ostringstream oss;
        oss << "--" << desckv["name"];
        val = oss.str();
        // 生成与布尔读取函数约定一致的长选项拼写。
        std::replace(val.begin(), val.end(), '_', '-');

        // 将允许值的视图指向本轮仍有效的字符串。
        desckv["type"] = "CephChoices";
        desckv["strings"] = val;
      }
    }

    // dump all the keys including name into the array
    // 分隔符后的参数统一标为不能按位置传入。
    if (!positional) {
      desckv["positional"] = "false";
    }
    // 逐个属性决定输出字符串还是原生布尔值。
    for (auto [key, value] : desckv) {
      if (key == "positional") {
	// 不支持 Quincy 特性的对端完全省略位置属性。
	if (!HAVE_FEATURE(features, SERVER_QUINCY)) {
	  continue;
	}
        // 签名提供者应使用小写布尔字面量。
        assert(value == "true" || value == "false");
	f->dump_bool(key, value == "true");
      // 新端以布尔值接收必填标记，旧端仍经字符串分支输出。
      } else if (key == "req" && HAVE_FEATURE(features, SERVER_QUINCY)) {
        assert(value == "true" || value == "false");
	f->dump_bool(key, value == "true");
      } else {
	// 其余属性按原文本写出，包括范围和候选项。
	f->dump_string(key, value);
      }
    }
    // 关闭当前参数对象，外层数组由调用方收尾。
    f->close_section(); // attribute object for individual desc
  }
}

// 为单条命令生成只含签名和帮助的描述对象。
void
dump_cmd_and_help_to_json(Formatter *jf,
			  uint64_t features,
			  const string& secname,
			  const string& cmdsig,
			  const string& helptext)
{
      jf->open_object_section(secname);
      // 先打开数组再交给签名编码器，避免参数与帮助处于同一层。
      jf->open_array_section("sig");
      dump_cmd_to_json(jf, features, cmdsig);
      jf->close_section(); // sig array
      // 在数组外写入整条命令的说明。
      jf->dump_string("help", helptext);
      jf->close_section(); // cmd
}

// 为命令发现请求写入完整注册信息。
void
dump_cmddesc_to_json(Formatter *jf,
		     uint64_t features,
		     const string& secname,
		     const string& cmdsig,
		     const string& helptext,
		     const string& module,
		     const string& perm,
		     uint64_t flags)
{
      // 使用调用方分配的节名区分同一响应中的各条命令。
      jf->open_object_section(secname);
      jf->open_array_section("sig");
      // 对同一条签名按请求连接的特性选择表示形式。
      dump_cmd_to_json(jf, features, cmdsig);
      jf->close_section(); // sig array
      jf->dump_string("help", helptext);
      // 将归属模块、权限字符串和标志随签名一起发布。
      jf->dump_string("module", module);
      jf->dump_string("perm", perm);
      jf->dump_int("flags", flags);
      jf->close_section(); // cmd
}

// 将已解析参数按变体的实际类型写回格式化器。
void cmdmap_dump(const cmdmap_t &cmdmap, Formatter *f)
{
  // 访问器直接借用输出对象，调用方必须提供有效指针。
  ceph_assert(f != nullptr);

  // 由变体分派选择对应的标量或数组写法。
  class dump_visitor : public boost::static_visitor<void>
  {
    // 各字段共享调用方正在使用的输出上下文。
    Formatter *f;
    // 借用当前映射项的键，只在同步访问期间读取。
    std::string const &key;
    public:
    // 每次访问绑定一项键名，无需复制整个参数表。
    dump_visitor(Formatter *f_, std::string const &key_)
      : f(f_), key(key_)
    {
    }

    // 保留字符串内容，即使看起来像数字也不转换。
    void operator()(const std::string &operand) const
    {
      f->dump_string(key, operand);
    }

    // 使用布尔输出接口区分真假与同名字符串。
    void operator()(const bool &operand) const
    {
      f->dump_bool(key, operand);
    }

    // 保留有符号整数的数值语义。
    void operator()(const int64_t &operand) const
    {
      f->dump_int(key, operand);
    }

    // 浮点字段交给格式化器决定文本精度。
    void operator()(const double &operand) const
    {
      f->dump_float(key, operand);
    }

    // 以字段名开启数组并按输入顺序写出各字符串。
    void operator()(const std::vector<std::string> &operand) const
    {
      f->open_array_section(key);
      for (const auto& i : operand) {
        f->dump_string("item", i);
      }
      f->close_section();
    }

    // 整数向量的每个元素都按整数写出。
    void operator()(const std::vector<int64_t> &operand) const
    {
      f->open_array_section(key);
      for (const auto i : operand) {
        f->dump_int("item", i);
      }
      f->close_section();
    }

    // 浮点向量独立成组，结束后恢复外层字段位置。
    void operator()(const std::vector<double> &operand) const
    {
      f->open_array_section(key);
      for (const auto i : operand) {
        f->dump_float("item", i);
      }
      f->close_section();
    }
  };

  //f->open_object_section("cmdmap");
  // 逐键访问，外层对象边界由调用方控制。
  for (const auto &i : cmdmap) {
    // 在当前键仍有效时同步完成对应值的输出。
    boost::apply_visitor(dump_visitor(f, i.first), i.second);
  }
  //f->close_section();
}


/** Parse JSON in vector cmd into a map from field to map of values
 * (use mValue/mObject)
 * 'cmd' should not disappear over lifetime of map
 * 'mapp' points to the caller's map
 * 'ss' captures any errors during JSON parsing; if function returns
 * false, ss is valid */

// 把请求中的 JSON 片段合并并逐项转为命令参数。
bool
cmdmap_from_json(const vector<string>& cmd, cmdmap_t *mapp, std::ostream& ss)
{
  json_spirit::mValue v;

  string fullcmd;

  // First, join all cmd strings
  // 片段之间不补空格，允许一个词跨越多个输入字符串。
  for (auto& c : cmd)
    fullcmd += c;

  try {
    // 语法读取失败时把合并后的输入带入错误消息。
    if (!json_spirit::read(fullcmd, v))
      throw std::runtime_error("unparseable JSON: |" + fullcmd + '|');

    // 只有顶层对象能提供按名称查找的命令参数。
    if (v.type() != json_spirit::obj_type)
      throw std::runtime_error("not JSON object " + fullcmd);

    // allocate new mObject (map) to return
    // make sure all contents are simple types (not arrays or objects)
    json_spirit::mObject o = v.get_obj();
    // 按对象迭代顺序直接更新目标表，后续报错不会撤销前面的字段。
    for (auto it = o.begin(); it != o.end(); ++it) {

      // ok, marshal it into our string->cmd_vartype map, or throw an
      // exception if it's not a simple datatype.  This is kind of
      // annoying, since json_spirit has a boost::variant inside it
      // already, but it's not public.  Oh well.

      // 根据 JSON 实际类型选择变体分支，此处尚未匹配命令签名。
      switch (it->second.type()) {

      // 嵌套对象和未支持的值类型都通过异常结束转换。
      case json_spirit::obj_type:
      default:
	throw std::runtime_error("JSON array/object not allowed " + fullcmd);
        break;

      // 数组由首元素决定目标向量类型。
      case json_spirit::array_type:
	{
	  // array is a vector of values.  Unpack it to a vector
	  // of strings, doubles, or int64_t, the only types we handle.
	  const vector<json_spirit::mValue>& spvals = it->second.get_array();
	  // 空数组没有可推断的元素类型，统一存为空字符串向量。
	  if (spvals.empty()) {
	    // if an empty array is acceptable, the caller should always check for
	    // vector<string> if the expected value of "vector<int64_t>" in the
	    // cmdmap is missing.
	    (*mapp)[it->first] = vector<string>();
	  // 首项是字符串时逐项检查，拒绝混入其他类型。
	  } else if (spvals.front().type() == json_spirit::str_type) {
	    vector<string> outv;
	    for (const auto& sv : spvals) {
	      if (sv.type() != json_spirit::str_type) {
		throw std::runtime_error("Can't handle arrays of multiple types");
	      }
	      // 复制元素内容，结果向量不借用解析树。
	      outv.push_back(sv.get_str());
	    }
	    // 完整转换后才替换该字段的旧值。
	    (*mapp)[it->first] = std::move(outv);
	  // 整数数组使用有符号六十四位元素。
	  } else if (spvals.front().type() == json_spirit::int_type) {
	    vector<int64_t> outv;
	    for (const auto& sv : spvals) {
	      // 此处重复检查首项，后续非整数会在逐项调用 get_int64 时抛出运行时错误。
	      if (spvals.front().type() != json_spirit::int_type) {
		throw std::runtime_error("Can't handle arrays of multiple types");
	      }
	      // 对本轮元素取值，完成前仅修改局部向量。
	      outv.push_back(sv.get_int64());
	    }
	    // 将已构造的整数向量移入参数表。
	    (*mapp)[it->first] = std::move(outv);
	  // 首项为实数时按双精度收集数组。
	  } else if (spvals.front().type() == json_spirit::real_type) {
	    vector<double> outv;
	    for (const auto& sv : spvals) {
	      // 判断仍针对首项，后续整数可由 get_real 转成双精度值。
	      if (spvals.front().type() != json_spirit::real_type) {
		throw std::runtime_error("Can't handle arrays of multiple types");
	      }
	      outv.push_back(sv.get_real());
	    }
	    // 移交完整浮点向量，避免逐项复制到目标表。
	    (*mapp)[it->first] = std::move(outv);
	  } else {
	    // 布尔数组和嵌套数组没有对应的命令变体分支。
	    throw std::runtime_error("Can't handle arrays of types other than "
				     "int, string, or double");
	  }
	}
	break;
      // 字符串字段复制到表内，解析树随后可以销毁。
      case json_spirit::str_type:
	(*mapp)[it->first] = it->second.get_str();
	break;

      // 布尔假值也作为已提供的字段保存。
      case json_spirit::bool_type:
	(*mapp)[it->first] = it->second.get_bool();
	break;

      // 整数直接提取为命令读取方使用的类型。
      case json_spirit::int_type:
	(*mapp)[it->first] = it->second.get_int64();
	break;

      // 实数保留浮点分支，不按整数截断。
      case json_spirit::real_type:
	(*mapp)[it->first] = it->second.get_real();
	break;
      }
    }
    // 全部字段转换完成后调用方才可按成功路径分派。
    return true;
  // 只把运行时错误写入调用方给出的流并返回失败。
  } catch (const std::runtime_error &e) {
    ss << e.what();
    return false;
  }
}

// 统一用流运算符生成参数的文本表示。
class stringify_visitor : public boost::static_visitor<string>
{
  public:
    // 标量和向量分别使用其已有的流输出规则。
    template <typename T>
    string operator()(T &operand) const
      {
	ostringstream oss;
	oss << operand;
	return oss.str();
      }
};

// 将实际变体分派给文本访问器供上层构造参数映射。
string 
cmd_vartype_stringify(const cmd_vartype &v)
{
  return boost::apply_visitor(stringify_visitor(), v);
}


void
handle_bad_get(CephContext *cct, const string& k, const char *tname)
{
  ostringstream errstr;
  int status;
  const char *typestr = abi::__cxa_demangle(tname, 0, 0, &status);
  if (status != 0) 
    typestr = tname;
  errstr << "bad boost::get: key " << k << " is not type " << typestr;
  lderr(cct) << errstr.str() << dendl;

  ostringstream oss;
  oss << ClibBackTrace(1);
  lderr(cct) << oss.str() << dendl;

  if (status == 0)
    free((char *)typestr);
}

// 解析允许为零的十进制值，以负数区分错误。
long parse_pos_long(const char *s, std::ostream *pss)
{
  // 首字符带任一正负号时直接拒绝，按需写入原因。
  if (*s == '-' || *s == '+') {
    if (pss)
      *pss << "expected numerical value, got: " << s;
    return -EINVAL;
  }

  string err;
  // 固定基数为十，借助错误串区分合法零和转换失败。
  long r = strict_strtol(s, 10, &err);
  // 转换失败时保留底层解释并用负值通知调用方。
  if ((r == 0) && !err.empty()) {
    if (pss)
      *pss << err;
    return -1;
  }
  // 即使通过首字符检查，也不接受解析出的负值。
  if (r < 0) {
    if (pss)
      *pss << "unable to parse positive integer '" << s << "'";
    return -1;
  }
  return r;
}

// 将两种 OSD 编号写法收敛到同一范围检查。
int parse_osd_id(const char *s, std::ostream *pss)
{
  // osd.NNN?
  // 仅去掉开头的固定前缀，余串仍须通过数字校验。
  if (strncmp(s, "osd.", 4) == 0) {
    s += 4;
  }

  // NNN?
  ostringstream ss;
  // 暂存转换消息，失败时连同原负返回值向上传递。
  long id = parse_pos_long(s, &ss);
  if (id < 0) {
    *pss << ss.str();
    return id;
  }
  // 超过 65535 的编号单独报告越界。
  if (id > 0xffff) {
    *pss << "osd id " << id << " is too large";
    return -ERANGE;
  }
  return id;
}

namespace {
// 遍历非空片段，在谓词首次成立时停止。
template <typename Func>
bool find_first_in(std::string_view s, const char *delims, Func&& f)
{
  // 跳过开头全部分隔字符，纯分隔符输入不会调用谓词。
  auto pos = s.find_first_not_of(delims);
  while (pos != s.npos) {
    // 只移动视图起点，避免为每个片段分配字符串。
    s.remove_prefix(pos);
    auto end = s.find_first_of(delims);
    // 找不到后续分隔符时将剩余全文交给谓词。
    if (f(s.substr(0, end))) {
      return true;
    }
    // 从本轮末尾继续跳过连续分隔符。
    pos = s.find_first_not_of(delims, end);
  }
  // 遍历结束仍未命中，调用方可据此判定没有违规项。
  return false;
}

// 根据目标数值类型选择范围端点的文本转换函数。
template<typename T>
T str_to_num(const std::string& s)
{
  // 整数按实际宽度匹配标准库接口，转换异常在此处不拦截。
  if constexpr (is_same_v<T, int>) {
    return std::stoi(s);
  } else if constexpr (is_same_v<T, long>) {
    return std::stol(s);
  } else if constexpr (is_same_v<T, long long>) {
    return std::stoll(s);
  // 浮点端点保留小数部分。
  } else if constexpr (is_same_v<T, double>) {
    return std::stod(s);
  }
}

// 用签名声明的闭区间检查单个数值。
template<typename T>
bool arg_in_range(T value, const arg_desc_t& desc, std::ostream& os) {
  auto range = desc.find("range");
  // 未指定范围时无需额外限制。
  if (range == desc.end()) {
    return true;
  }
  // 按竖线拆分端点，要求签名至少提供下界。
  auto min_max = get_str_list(string(range->second), "|");
  auto min = str_to_num<T>(min_max.front());
  // 只有下界时以上述类型的最大可表示值为上界。
  auto max = std::numeric_limits<T>::max();
  // 给出多个片段时取最后一项作上界。
  if (min_max.size() > 1) {
    max = str_to_num<T>(min_max.back());
  }
  // 只拒绝越过端点的值，同时记录实际值和范围。
  if (value < min || value > max) {
    os << "'" << value << "' out of range: " << min_max;
    return false;
  }
  return true;
}

// 为地址和枚举字符串执行额外的格式检查。
bool validate_str_arg(std::string_view value,
		      std::string_view type,
		      const arg_desc_t& desc,
		      std::ostream& os)
{
  // 地址交给实体地址解析器，失败时提供期望格式。
  if (type == "CephIPAddr") {
    entity_addr_t addr;
    if (addr.parse(value)) {
      return true;
    } else {
      os << "failed to parse addr '" << value << "', should be ip:[port]";
      return false;
    }
  // 枚举值必须与某个候选词完整相等。
  } else if (type == "CephChoices") {
    auto choices = desc.find("strings");
    // 选项列表是注册签名的必备属性，缺失会触发断言。
    ceph_assert(choices != end(desc));
    auto strings = choices->second;
    // 按竖线遍历候选项，首个匹配即可结束。
    if (find_first_in(strings, "|", [=](auto choice) {
	  return (value == choice);
	})) {
      return true;
    } else {
      // 所有候选均不匹配时报告允许值列表。
      os << "'" << value << "' not belong to '" << strings << "'";
      return false;
    }
  } else {
    // CephString or other types like CephPgid
    // 其他字符串类型在这一层不继续解析其业务语义。
    return true;
  }
}

// 通过布尔专用读取路径区分缺键、显式假值与非法类型。
bool validate_bool(const cmdmap_t& cmdmap,
		  const arg_desc_t& desc,
		  const std::string_view name,
		  const std::string_view type,
		  std::ostream& os)
{
  bool v;
  try {
    // 读取返回假表示未提供字段，和字段值为假含义不同。
    if (!cmd_getval(cmdmap, name, v)) {
      // 只有显式标为非必填的布尔参数才允许缺省。
      if (auto req = desc.find("req");
	  req != end(desc) && req->second == "false") {
	return true;
      } else {
	// 未声明可选时记录缺失的参数名。
	os << "missing required parameter: '" << name << "'";
	return false;
      }
    }
    return true;
  // 键存在但无法解释成布尔值时，本次签名匹配失败。
  } catch (const bad_cmd_get& e) {
    return false;
  }
}

// 用同一套元素规则校验标量或重复参数。
template<bool is_vector,
	 typename T,
	 typename Value = std::conditional_t<is_vector,
					     vector<T>,
					     T>>
bool validate_arg(const cmdmap_t& cmdmap,
		  const arg_desc_t& desc,
		  const std::string_view name,
		  const std::string_view type,
		  std::ostream& os)
{
  Value v;
  try {
    // 按目标类型取值后再检查每个元素的业务约束。
    if (!cmd_getval(cmdmap, name, v)) {
      // 重复参数缺键也按空列表接受，不再检查必填标志。
      if constexpr (is_vector) {
	  // an empty list is acceptable.
	  return true;
	} else {
	// 标量缺键只在签名明确允许省略时通过。
	if (auto req = desc.find("req");
	    req != end(desc) && req->second == "false") {
	  return true;
	} else {
	  os << "missing required parameter: '" << name << "'";
	  return false;
	}
      }
    }
  // 类型不匹配直接返回失败，空数组若存成其他向量类型也会走这里。
  } catch (const bad_cmd_get& e) {
    return false;
  }
  // 对标量和向量元素共用同一套校验逻辑。
  auto validate = [&](const T& value) {
    // 字符串按签名类型选择地址或候选值检查。
    if constexpr (is_same_v<std::string, T>) {
      return validate_str_arg(value, type, desc, os);
    } else if constexpr (is_same_v<int64_t, T> ||
			 is_same_v<double, T>) {
      // 整数与实数按各自类型解释范围端点。
      return arg_in_range(value, desc, os);
    }
  };
  if constexpr(is_vector) {
    // 查到首个不合格元素即停止，空向量也能通过。
    return find_if_not(begin(v), end(v), validate) == end(v);
  } else {
    // 单值只需执行一次元素检查。
    return validate(v);
  }
}
} // anonymous namespace

// 按签名逐词查找首个失败的参数，全部通过才接受此命令。
bool validate_cmd(const std::string& desc,
		  const cmdmap_t& cmdmap,
		  std::ostream& os)
{
  // 内层谓词以真表示失败，外层取反得到整条签名的校验结果。
  return !find_first_in(desc, " ", [&](auto desc) {
    auto arg_desc = cmddesc_get_args(desc);
    // 固定词没有属性，继续检查后面的参数。
    if (arg_desc.empty()) {
      return false;
    }
    // 非空属性表必须同时声明参数名和类型。
    ceph_assert(arg_desc.count("name"));
    ceph_assert(arg_desc.count("type"));
    auto name = arg_desc["name"];
    auto type = arg_desc["type"];
    // 只要出现次数属性就按向量取值，此处不核对具体次数。
    if (arg_desc.count("n")) {
      // 重复整数要求对应的整数向量。
      if (type == "CephInt") {
	return !validate_arg<true, int64_t>(cmdmap, arg_desc,
					    name, type, os);
      } else if (type == "CephFloat") {
	// 重复浮点数按双精度向量校验范围。
	return !validate_arg<true, double>(cmdmap, arg_desc,
					    name, type, os);
      } else {
	// 其余重复类型统一按字符串向量检查。
	return !validate_arg<true, string>(cmdmap, arg_desc,
					   name, type, os);
      }
    } else {
      // 单个整数直接按六十四位有符号值检查。
      if (type == "CephInt") {
	return !validate_arg<false, int64_t>(cmdmap, arg_desc,
					    name, type, os);
      } else if (type == "CephFloat") {
	// 浮点标量要求变体中存放双精度值。
	return !validate_arg<false, double>(cmdmap, arg_desc,
					    name, type, os);
      } else if (type == "CephBool") {
	// 只有标量布尔分支启用旧式开关兼容读取。
	return !validate_bool(cmdmap, arg_desc,
			      name, type, os);
      } else {
	// 其余标量先要求字符串，再执行相应的类型校验。
	return !validate_arg<false, string>(cmdmap, arg_desc,
					    name, type, os);
      }
    }
  });
}

// 读取原生布尔值或旧客户端回传的同名长选项。
bool cmd_getval(const cmdmap_t& cmdmap,
		std::string_view k, bool& val)
{
  /*
   * Specialized getval for booleans.  CephBool didn't exist before Nautilus,
   * so earlier clients are sent a CephChoices argdesc instead, and will
   * send us a "--foo-bar" value string for boolean arguments.
   */
  auto found = cmdmap.find(k);
  // 键不存在时不覆盖调用方预设值。
  if (found == cmdmap.end()) {
    return false;
  }
  try {
    // 取到原生假值同样返回读取成功。
    val = boost::get<bool>(found->second);
    return true;
  // 原生类型不匹配才尝试旧式字符串表示。
  } catch (boost::bad_get&) {
    try {
      std::string expected{"--"};
      expected += k;
      // 按签名降级时的规则恢复预期选项拼写。
      std::replace(expected.begin(), expected.end(), '_', '-');

      std::string v_str = boost::get<std::string>(found->second);
      // 只有与键名对应的完整选项才表示开启。
      if (v_str == expected) {
	val = true;
	return true;
      } else {
	// 其他字符串在严格读取路径中属于错误。
	throw bad_cmd_get(k, cmdmap);
      }
    // 既非布尔也非字符串时转换为命令字段异常。
    } catch (boost::bad_get&) {
      throw bad_cmd_get(k, cmdmap);
    }
  }
}

// 为兼容调用方放宽对不匹配字符串的处理。
bool cmd_getval_compat_cephbool(
  const cmdmap_t& cmdmap,
  const std::string& k, bool& val)
{
  try {
    // 优先沿用严格读取，缺键直接返回假。
    return cmd_getval(cmdmap, k, val);
  // 只有发生类型或选项错误才重新按字符串读取。
  } catch (bad_cmd_get& e) {
    // try as legacy/compat CephChoices
    std::string t;
    // 再读取仍要求字符串类型，其他类型的异常会继续上抛。
    if (!cmd_getval(cmdmap, k, t)) {
      return false;
    }
    std::string expected = "--"s + k;
    std::replace(expected.begin(), expected.end(), '_', '-');
    // 字符串不匹配时将输出置假，返回真仍表示字段存在。
    val = (t == expected);
    return true;
  }
}

}
