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
// #define BOOST_SPIRIT_DEBUG

#include <algorithm>
#include <cctype>
#include <experimental/iterator>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <map>
#include <sstream>

#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/trim_all.hpp>
#include <boost/spirit/include/qi.hpp>
#include <boost/phoenix.hpp>
#include <boost/spirit/include/support_line_pos_iterator.hpp>

#include "include/buffer.h"
#include "common/errno.h"
#include "common/utf8.h"
#include "common/ConfUtils.h"

namespace fs = std::filesystem;

using std::ostringstream;
using std::string;

// 文件入口允许的最大长度为 1 GiB，直接传入内存视图的路径不经过此检查。
#define MAX_CONFIG_FILE_SZ 0x40000000

// 将语法产生的键和值复制到可独立保存的配置行。
conf_line_t::conf_line_t(const std::string& key, const std::string& val)
  // 先统一空白写法，使等价键在段内占用同一位置。
  : key{ConfFile::normalize_key_name(key)},
    // 即使值来自引号规则，构造配置行时仍会裁掉首尾空白。
    val{boost::algorithm::trim_copy_if(
          val,
	  // 将字节转为无符号值后再传给字符分类函数。
	  [](unsigned char c) {
	    return std::isspace(c);
	  })}
{}

// 集合用双向比较确定等价性，因此查找样本的值可以留空。
bool conf_line_t::operator<(const conf_line_t &rhs) const
{
  // We only compare keys.
  // If you have more than one line with the same key in a given section, the
  // last one wins.
  return key < rhs.key;
}

std::ostream &operator<<(std::ostream& oss, const conf_line_t &l)
{
  oss << "conf_line_t(key = '" << l.key << "', val='" << l.val << "')";
  return oss;
}

// 按源文件中的先后顺序把一个段内的赋值折叠为唯一键。
conf_section_t::conf_section_t(const std::string& heading,
			       const std::vector<conf_line_t>& lines)
  : heading{heading}
{
  // 逐行插入，保留当前位置以便替换先前同名项。
  for (auto& line : lines) {
    auto [where, inserted] = insert(line);
    // 集合元素不能原地改写，重复时先删旧行再插入整条新行。
    if (!inserted) {
      erase(where);
      insert(line);
    }
  }
}

///////////////////////// ConfFile //////////////////////////

// 合并同名段时仅覆盖重复键，保留之前段落中的其他选项。
ConfFile::ConfFile(const std::vector<conf_section_t>& sections)
{
  // 按解析顺序处理各段，后出现的段有机会覆盖前段。
  for (auto& section : sections) {
    // 首次出现时复制整个段，重复时取得已有段的迭代器。
    auto [old_sec, sec_inserted] = emplace(section.heading, section);
    if (!sec_inserted) {
      // merge lines in section into old_sec
      // 逐键合入后段，新增键直接留在旧段中。
      for (auto& line : section) {
	auto [old_line, line_inserted] = old_sec->second.emplace(line);
	// and replace the existing ones if any
	// 同键冲突时替换旧节点，使跨段覆盖与段内覆盖一致。
	if (!line_inserted) {
	  old_sec->second.erase(old_line);
	  old_sec->second.insert(line);
	}
      }
    }
  }
}

/* We load the whole file into memory and then parse it.  Although this is not
 * the optimal approach, it does mean that most of this code can be shared with
 * the bufferlist loading function. Since bufferlists are always in-memory, the
 * load_from_buffer interface works well for them.
 * In general, configuration files should be a few kilobytes at maximum, so
 * loading the whole configuration into memory shouldn't be a problem.
 */
// 从文件路径加载配置，大小检查和语法解析分别报告错误。
int ConfFile::parse_file(const std::string &fname,
			 std::ostream *warnings)
{
  // 即使获取文件大小失败也不会恢复上次的解析结果。
  clear();
  try {
    // 仅拒绝超过上限的文件，大小恰好等于上限仍继续读取。
    if (auto file_size = fs::file_size(fname); file_size > MAX_CONFIG_FILE_SZ) {
      *warnings << __func__ << ": config file '" << fname
		<< "' is " << file_size << " bytes, "
		<< "but the maximum is " << MAX_CONFIG_FILE_SZ;
      return -EINVAL;
    }
  // 获取大小异常时再查询文件类型，区分特殊文件和路径错误。
  } catch (const fs::filesystem_error& e) {
    std::error_code ec;
    auto is_other = fs::is_other(fname, ec);
    // 类型查询成功且属于其他文件时按空配置成功返回。
    if (!ec && is_other) {
      // /dev/null?
      return 0;
    } else {
      *warnings << __func__ << ": " << e.what();
      // 其余情况返回最初获取大小时的错误码，保留失败原因。
      return -e.code().value();
    }
  }
  // 大小检查之后才打开文件，此处没有单独判断流的打开状态。
  std::ifstream ifs{fname};
  // 迭代到流结束并持有整份文本，解析期间视图指向该字符串。
  std::string buffer{std::istreambuf_iterator<char>(ifs),
			               std::istreambuf_iterator<char>()};
  // 只按解析结果判定成功，空输入也能匹配零个段。
  if (parse_buffer(buffer, warnings)) {
    return 0;
  } else {
    // 文本编码或语法不合要求时统一返回参数错误。
    return -EINVAL;
  }
}

namespace {

namespace qi = boost::spirit::qi;
namespace phoenix = boost::phoenix;

// 将带行号的输入迭代器和跳过规则组合成直接产生段映射的语法。
template<typename Iterator, typename Skipper>
struct IniGrammer : qi::grammar<Iterator, ConfFile(), Skipper>
{
  // 把期望匹配失败的位置转换为调用方能定位的行列信息。
  struct error_handler_t {
    // 借用解析入口提供的输出流，寿命只需覆盖本次解析。
    std::ostream& os;
    template<typename Iter>
    auto operator()(Iter first, Iter last, Iter where,
		    const boost::spirit::info& what) const {
      // 从出错位置回溯本行起点，列号相对于该位置计算。
      auto line_start = boost::spirit::get_line_start(first, where);
      os << "parse error: expected '" << what
	 << "' in line " << boost::spirit::get_line(where)
	 << " at position " << boost::spirit::get_column(line_start, where) << "\n";
      // 终止此次匹配，交由上层将失败转换成错误码。
      return qi::fail;
    }
  };
  // 用整份配置作为起始规则，并把错误处理器绑定到本次输出流。
  IniGrammer(Iterator begin, std::ostream& err)
    : IniGrammer::base_type{conf_file},
      report_error{error_handler_t{err}}
  {
    using qi::_1;
    using qi::_2;
    using qi::_val;
    using qi::char_;
    using qi::eoi;
    using qi::eol;
    using qi::blank;
    using qi::lexeme;
    using qi::lit;
    using qi::raw;

    // 水平空白可以为空，换行由行尾规则单独消费。
    blanks = *blank;
    // 两种注释起始符都会截断未转义的普通文本。
    comment_start = lit('#') | lit(';');
    // 反斜杠紧跟换行时可由跳过规则跨越物理行。
    continue_marker = lit('\\') >> eol;

    // 优先把反斜杠后的非换行字符作为字面字符，否则排除注释起点和换行。
    text_char %=
      (lit('\\') >> (char_ - eol)) |
      (char_ - (comment_start | eol));

    // 按空白分隔键的各部分，取原始匹配区间交给键名规范化步骤。
    key %= raw[+(text_char - char_("=[ ")) % +blank];
    // 引号内禁用自动跳过，匹配开引号后必须找到对应的闭引号。
    quoted_value %=
      lexeme[lit('"') >> *(text_char - '"') > '"'] |
      lexeme[lit('\'') >> *(text_char - '\'') > '\''];
    // 无引号值允许零个字符，因此等号后可以直接结束本行。
    unquoted_value %= *text_char;
    // 注释只消费到换行之前，给后续规则保留行界。
    comment = *blank >> comment_start > *(char_ - eol);
    // 行尾必须实际匹配换行，文件结束本身不能代替换行。
    empty_line = -(blanks|comment) >> eol;
    // 优先尝试成对引号，再按普通文本收集值。
    value %= quoted_value | unquoted_value;
    // 识别等号后要求值和至少一个行尾，匹配成功才构造配置行。
    key_val =
      (blanks >> key >> blanks >> '=' > blanks > value > +empty_line)
      [_val = phoenix::construct<conf_line_t>(_1, _2)];

    // 段名至少包含一个字符，闭括号之后也要匹配行尾。
    heading %= lit('[') > +(text_char - ']') > ']' > +empty_line;
    // 下一个段头不属于当前段，先把已收集的行交给段构造函数。
    section =
      (heading >> *(key_val - heading) >> *eol)
      [_val = phoenix::construct<conf_section_t>(_1, _2)];
    // 无段头分支只接收一条赋值，另一个分支可接收零个或多个命名段。
    conf_file =
      (key_val [_val = phoenix::construct<ConfFile>(_1)]
       |
       (*eol >> (*section)[_val = phoenix::construct<ConfFile>(_1)])
      // 要求跳过规则处理后到达输入末尾，不能只凭前缀匹配判定成功。
      ) > eoi;

    // 为期望匹配错误提供可读的规则名。
    empty_line.name("empty_line");
    key.name("key");
    quoted_value.name("quoted value");
    unquoted_value.name("unquoted value");
    key_val.name("key=val");
    heading.name("section name");
    section.name("section");

    // 在最外层接收失败位置和期望项，统一写入错误流。
    qi::on_error<qi::fail>(
      conf_file,
      report_error(qi::_1, qi::_2, qi::_3, qi::_4));

    BOOST_SPIRIT_DEBUG_NODE(heading);
    BOOST_SPIRIT_DEBUG_NODE(section);
    BOOST_SPIRIT_DEBUG_NODE(key);
    BOOST_SPIRIT_DEBUG_NODE(quoted_value);
    BOOST_SPIRIT_DEBUG_NODE(unquoted_value);
    BOOST_SPIRIT_DEBUG_NODE(key_val);
    BOOST_SPIRIT_DEBUG_NODE(conf_file);
  }

  // 水平留白和行尾均不产生配置属性。
  qi::rule<Iterator> blanks;
  // 消费逻辑行末尾，连续匹配还可跨过空行。
  qi::rule<Iterator> empty_line;
  // 注释标记和续行标记供文本规则与跳过规则复用。
  qi::rule<Iterator> comment_start;
  // 在允许跳过的位置识别反斜杠和随后的换行。
  qi::rule<Iterator> continue_marker;
  // 单个文本单元产生一个字符，作为键和值的匹配基础。
  qi::rule<Iterator, char()> text_char;
  // 键规则保留源区间，值规则收集匹配产生的字符。
  qi::rule<Iterator, std::string(), Skipper> key;
  // 引号只界定范围，不进入最终字符串。
  qi::rule<Iterator, std::string(), Skipper> quoted_value;
  // 普通值按文本字符累积，允许结果为空。
  qi::rule<Iterator, std::string(), Skipper> unquoted_value;
  // 注释只影响输入位置，不进入结果字符串。
  qi::rule<Iterator> comment;
  // 两种值写法汇合后具有相同的字符串属性。
  qi::rule<Iterator, std::string(), Skipper> value;
  // 逐层把键值、标题和行列表组合成段，最终输出整份配置。
  qi::rule<Iterator, conf_line_t(), Skipper> key_val;
  // 标题属性只包含方括号内的名称。
  qi::rule<Iterator, std::string(), Skipper> heading;
  // 一个标题及其后续赋值形成独立的段对象。
  qi::rule<Iterator, conf_section_t(), Skipper> section;
  // 顶层规则负责把段列表或单条赋值转换为配置映射。
  qi::rule<Iterator, ConfFile(), Skipper> conf_file;
  // 语义动作持有错误处理器，处理器内部仍引用调用方的流。
  boost::phoenix::function<error_handler_t> report_error;
};
}

// 配置文件和密钥环共用此同步解析入口，先验编码再匹配语法。
bool ConfFile::parse_buffer(std::string_view buf, std::ostream* err)
{
  // 出错时直接写入流，允许省略输出的包装层须先提供替代流。
  assert(err);
// Windows 路径复制文本并补换行，其他平台沿用原视图及其实际结尾。
#ifdef _WIN32
  // We'll need to ensure that there's a new line at the end of the buffer,
  // otherwise the config parsing will fail.
  std::string _buf = std::string(buf) + "\n";
#else
  std::string_view _buf = buf;
#endif
  // 按字节检查编码，正返回值是从一开始计数的出错字节位置。
  if (int err_pos = check_utf8(_buf.data(), _buf.size()); err_pos > 0) {
    // 统计截至错误位置的换行数转换为行号，编码失败不进入语法分析。
    *err << "parse error: invalid UTF-8 found at line "
	 << std::count(_buf.begin(), std::next(_buf.begin(), err_pos), '\n') + 1;
    return false;
  }
  // 用带位置的迭代器跟踪物理行，供语法错误回报使用。
  using iter_t = boost::spirit::line_pos_iterator<decltype(_buf.begin())>;
  iter_t first{_buf.begin()};
  using skipper_t = qi::rule<iter_t>;
  // 每次解析独立绑定错误流，规则只在当前调用内使用。
  IniGrammer<iter_t, skipper_t> grammar{first, *err};
  // 只在允许跳过的匹配点略过续行和注释，普通换行仍参与语法。
  skipper_t skipper = grammar.continue_marker | grammar.comment;
  // 语义动作直接写入当前对象，末尾校验失败时不能假定旧内容已回滚。
  return qi::phrase_parse(first, iter_t{_buf.end()},
			  grammar, skipper, *this);
}

// 把分段缓冲区适配到同一个文本解析器，返回零或负的 EINVAL。
int ConfFile::parse_bufferlist(ceph::bufferlist *bl,
			       std::ostream *warnings)
{
  // 先丢弃旧段，避免编码检查失败时还暴露上一次的数据。
  clear();
  ostringstream oss;
  // 密钥环等调用方可不接收错误详情，此时用局部流承接输出。
  if (!warnings) {
    warnings = &oss;
  }
  // 取得连续数据时可能合并分片，按实际字节数借用到解析返回为止。
  return parse_buffer({bl->c_str(), bl->length()}, warnings) ? 0 : -EINVAL;
}

// 只在给定段内检索，是否退回类型段或全局段由上层决定。
int ConfFile::read(std::string_view section_name,
		   std::string_view key,
		   std::string &val) const
{
  // 查询键与输入键使用相同的空白折叠规则。
  string k(normalize_key_name(key));

  // 段名按原文比较，查找失败不会创建新段。
  if (auto s = base_type::find(section_name); s != end()) {
    // 构造仅含目标键的样本，集合比较时忽略值。
    conf_line_t exemplar{k, {}};
    if (auto line = s->second.find(exemplar); line != s->second.end()) {
      // 命中后复制文本给调用方，空字符串也算成功。
      val = line->val;
      return 0;
    }
  }
  // 两级查找任一级未命中都保留原输出，允许调用方继续查下一段。
  return -ENOENT;
}

/* Normalize a key name.
 *
 * Normalized key names have no leading or trailing whitespace, and all
 * whitespace is stored as underscores.  The main reason for selecting this
 * normal form is so that in common/config.cc, we can use a macro to stringify
 * the field names of md_config_t and get a key in normal form.
 */
// 生成独立的规范键，避免改写调用方提供的视图。
std::string ConfFile::normalize_key_name(std::string_view key)
{
  std::string k{key};
  // 去除首尾空白，把内部每段连续空白压成一个下划线。
  boost::algorithm::trim_fill_if(k, "_", isspace);
  return k;
}

// 扫描历史段名并集中提示，配置仍按原段名供查询。
void ConfFile::check_old_style_section_names(const std::vector<std::string>& prefixes,
					     std::ostream& os)
{
  // Warn about section names that look like old-style section names
  std::vector<std::string> old_style_section_names;
  // 每个段名依次与调用方提供的实体类型前缀比较。
  for (auto& [name, section] : *this) {
    for (auto& prefix : prefixes) {
      // 固定检查第四个字符，适用于调用方传入的三字符前缀，类型段本身不告警。
      if (name.find(prefix) == 0 && name.size() > 3 && name[3] != '.') {
	old_style_section_names.push_back(name);
      }
    }
  }
  // 只有收集到旧式名称才输出提示，不据此改变解析返回值。
  if (!old_style_section_names.empty()) {
    os << "ERROR! old-style section name(s) found: ";
    std::copy(std::begin(old_style_section_names),
              std::end(old_style_section_names),
              std::experimental::make_ostream_joiner(os, ", "));
    os << ". Please use the new style section names that include a period.";
  }
}

std::ostream &operator<<(std::ostream &oss, const ConfFile &cf)
{
  for (auto& [name, section] : cf) {
    oss << "[" << name << "]\n";
    for (auto& [key, val] : section) {
      if (!key.empty()) {
	oss << "\t" << key << " = \"" << val << "\"\n";
      }
    }
  }
  return oss;
}
