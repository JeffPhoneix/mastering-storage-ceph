// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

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

#include <boost/format.hpp>

#include "common/escape.h"
#include "common/XMLFormatter.h"
#include "rgw/rgw_common.h"
#include "rgw/rgw_formats.h"
#include "rgw/rgw_rest.h"

#define LARGE_SIZE 8192

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 保存请求选择的纯文本模式，批量操作可要求显示键值。
RGWFormatter_Plain::RGWFormatter_Plain(const bool ukv)
  : use_kv(ukv)
{
}

// 回收仍由格式器持有的内存，析构不会代替刷新。
RGWFormatter_Plain::~RGWFormatter_Plain()
{
  free(buf);
}

// 将累计的纯文本作为一个片段写到目标流。
void RGWFormatter_Plain::flush(ostream& os)
{
  // 尚未分配内容时无需触碰输出流。
  if (!buf)
    return;

  // 有已用字节时按零结尾文本写入并刷新目标流。
  if (len) {
    os << buf;
    os.flush();
  }

  // 只清空当前片段，继续写入时仍沿用节栈和分隔状态。
  reset_buf();
}

// 释放响应存储并清零长度和容量，下一次写入重新分配。
void RGWFormatter_Plain::reset_buf()
{
  free(buf);
  buf = NULL;
  len = 0;
  max_len = 0;
}

// 重置待写内容和层次选择，此处未清除已有输出标志。
void RGWFormatter_Plain::reset()
{
  // 丢弃尚未刷出的片段。
  reset_buf();
  // 清空嵌套层次，让下次写值重新选定基准深度。
  stack.clear();
  min_stack_level = 0;
}

// 为数组建立独立的元素计数，必要时先在父对象写出数组名。
void RGWFormatter_Plain::open_array_section(std::string_view name)
{
  struct plain_stack_entry new_entry;
  // 数组自身从零开始计数，决定后续字符串元素是否加逗号。
  new_entry.is_array = true;
  new_entry.size = 0;

  // 键值模式已有基准深度且存在父节时才考虑输出名称。
  if (use_kv && min_stack_level > 0 && !stack.empty()) {
    struct plain_stack_entry& entry = stack.back();

    // 父对象用空值占位显示键名，父数组无需显示元素名。
    if (!entry.is_array)
      dump_format(name, "");
  }

  // 在父节完成名称处理后再切换到数组上下文。
  stack.push_back(new_entry);
}

// 用空格拼接数组名与命名空间，复用数组开节规则。
void RGWFormatter_Plain::open_array_section_in_ns(std::string_view name, const char *ns)
{
  ostringstream oss;
  oss << name << " " << ns;
  open_array_section(oss.str().c_str());
}

// 为对象建立字段计数，支持按节选取第一个值。
void RGWFormatter_Plain::open_object_section(std::string_view name)
{
  struct plain_stack_entry new_entry;
  // 对象字段在键值模式下可以带名称。
  new_entry.is_array = false;
  new_entry.size = 0;

  // 已经写过字段的键值输出先在父层写入空值标记。
  if (use_kv && min_stack_level > 0)
    dump_format(name, "");

  // 压栈后新对象的首字段独立计数。
  stack.push_back(new_entry);
}

// 将命名空间并入对象名后沿用普通对象规则。
void RGWFormatter_Plain::open_object_section_in_ns(std::string_view name,
						   const char *ns)
{
  ostringstream oss;
  oss << name << " " << ns;
  open_object_section(oss.str().c_str());
}

// 弹出最内层记录，恢复父节原有的字段计数。
void RGWFormatter_Plain::close_section()
{
  stack.pop_back();
}

// 空值走与数值相同的筛选和换行路径。
void RGWFormatter_Plain::dump_null(std::string_view name)
{
  dump_value_int(name, "null"); /* I feel a little bad about this. */
}

// 按无符号宽度格式化，避免大计数被解释为负值。
void RGWFormatter_Plain::dump_unsigned(std::string_view name, uint64_t u)
{
  dump_value_int(name, "%" PRIu64, u);
}

// 使用有符号十进制保留负号。
void RGWFormatter_Plain::dump_int(std::string_view name, int64_t u)
{
  dump_value_int(name, "%" PRId64, u);
}

// 浮点值走定点格式和数值分隔规则。
void RGWFormatter_Plain::dump_float(std::string_view name, double d)
{
  dump_value_int(name, "%f", d);
}

// 将视图长度作为精度传给字符串格式化路径。
void RGWFormatter_Plain::dump_string(std::string_view name, std::string_view s)
{
  dump_format(name, "%.*s", s.size(), s.data());
}

// 纯文本格式器没有可返回的字段流，调用此接口直接中止。
std::ostream& RGWFormatter_Plain::dump_stream(std::string_view name)
{
  // TODO: implement this!
  ceph_abort();
}

// 按当前节挑选待输出字段，忽略命名空间及加引号要求。
void RGWFormatter_Plain::dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap)
{
  // 单个字段的格式化暂存区为 8192 字节，含字符串终止符。
  char buf[LARGE_SIZE];

  // 调用方需先开节，栈尾保存本节已尝试写入的值数。
  struct plain_stack_entry& entry = stack.back();

  // 第一次写值固定基准深度，后面开关节不会重新计算。
  if (!min_stack_level)
    min_stack_level = stack.size();

  // 普通模式仅显示基准深度每节的首值，键值模式保留全部值。
  bool should_print = ((stack.size() == min_stack_level && !entry.size) || use_kv);

  // 即使该值被过滤，也要计入当前节的写入次数。
  entry.size++;

  // 跳过的字段不产生分隔符或缓冲内容。
  if (!should_print)
    return;

  // 单字段先写入定长暂存区，超长内容在此截断。
  vsnprintf(buf, LARGE_SIZE, fmt, ap);

  const char *eol;
  // 首次输出省略前导分隔符，刷新后的后续字段仍按已有输出处理。
  if (wrote_something) {
    // 键值模式的数组从第二个元素起用逗号和空格分隔。
    if (use_kv && entry.is_array && entry.size > 1)
      eol = ", ";
    else
      eol = "\n";
  } else
    eol = "";
  // 先记录已有字段，再尝试向累计缓冲区追加。
  wrote_something = true;

  // 仅键值模式下的对象字段写出名称和冒号。
  if (use_kv && !entry.is_array) {
    write_data("%s%.*s: %s", eol, static_cast<int>(name.size()), name.data(), buf);
  } else {
    // 普通字段和数组元素只保留分隔符与值。
    write_data("%s%s", eol, buf);
  }
}

// 将内部占用量换算为正文长度，空缓冲区返回零。
int RGWFormatter_Plain::get_len() const
{
  // don't include null termination in length
  return (len ? len - 1 : 0);
}

// 原始文本绕过节筛选和分隔符生成，直接拼入正文。
void RGWFormatter_Plain::write_raw_data(const char *data)
{
  write_data("%s", data);
}

// 先格式化单次追加内容，再合并到跨字段累积的响应缓冲区。
void RGWFormatter_Plain::write_data(const char *fmt, ...)
{
  // 短文本先尝试在栈上用 128 字节完成格式化。
  static constexpr auto LARGE_ENOUGH_LEN = 128;
  int n, size = LARGE_ENOUGH_LEN;
  char s[LARGE_ENOUGH_LEN + 8];
  char *p, *np;
  bool p_on_stack;
  va_list ap;
  int pos;

  // 初始指针指向栈内存，后续扩容时不能直接重分配它。
  p = s;
  p_on_stack = true;

  // 每轮扩大暂存区后重新读取变长参数，直到内容和终止符都放得下。
  while (1) {
    // 每次格式化都会消费参数列表，重试前需重新初始化。
    va_start(ap, fmt);
    n = vsnprintf(p, size, fmt, ap);
    va_end(ap);

    // 返回长度不含终止符，必须严格小于容量才算完整。
    if (n > -1 && n < size)
      goto done;
    /* Else try again with more space. */
    // 已知所需长度时多留一个终止字节，否则按原容量翻倍。
    if (n > -1)    /* glibc 2.1 */
      size = n+1; /* precisely what is needed */
    else           /* glibc 2.0 */
      size *= 2;  /* twice the old size */
    // 首次扩容从栈切换到堆，后续仅调整堆块大小。
    if (p_on_stack)
      np = (char *)malloc(size + 8);
    else
      np = (char *)realloc(p, size + 8);
    // 分配失败时放弃本次追加，仍需释放原有的堆暂存区。
    if (!np)
      goto done_free;
    // 只在分配成功后替换暂存指针并记录释放责任。
    p = np;
    p_on_stack = false;
  }
done:
#define LARGE_ENOUGH_BUF 4096
  // 首次写入按至少 4096 字节分配累计缓冲区。
  if (!buf) {
    max_len = std::max(LARGE_ENOUGH_BUF, size);
    buf = (char *)malloc(max_len);
    // 分配失败时没有可写目标，跳到统一清理出口。
    if (!buf) {
      cerr << "ERROR: RGWFormatter_Plain::write_data: failed allocating " << max_len << " bytes" << std::endl;
      goto done_free;
    }
  }

  // 以暂存容量估算追加空间，不足时额外预留一段后续写入空间。
  if (len + size > max_len) {
    // 先更新容量记录，再尝试调整实际分配。
    max_len = len + size + LARGE_ENOUGH_BUF;
    void *_realloc = NULL;
    // 重分配失败保留原指针并放弃追加，此处没有回退容量记录。
    if ((_realloc = realloc(buf, max_len)) == NULL) {
      cerr << "ERROR: RGWFormatter_Plain::write_data: failed allocating " << max_len << " bytes" << std::endl;
      goto done_free;
    } else {
      // 成功后改用可能已经迁移的缓冲区。
      buf = (char *)_realloc;
    }
  }

  // 后续片段从上一段的终止符处接写。
  pos = len;
  // 空缓冲区从零开始，已有内容时覆盖原末尾零。
  if (len)
    pos--; // squash null termination
  // 连同新终止符一起复制，并按实际文本长度更新占用量。
  strcpy(buf + pos, p);
  len = pos + strlen(p) + 1;
done_free:
  // 正常完成和分配失败共用出口，只释放转到堆上的暂存区。
  if (!p_on_stack)
    free(p);
}

// 数值和空值沿用节筛选规则，数组内也按换行分隔。
void RGWFormatter_Plain::dump_value_int(std::string_view name, const char *fmt, ...)
{
  char buf[LARGE_SIZE];
  va_list ap;

  // 数值若是首个字段，也由它确定普通模式的输出深度。
  if (!min_stack_level)
    min_stack_level = stack.size();

  // 读取当前节的字段计数，调用方须有未关闭的节。
  struct plain_stack_entry& entry = stack.back();
  // 键值模式放行所有值，普通模式只保留基准层每节首值。
  bool should_print = ((stack.size() == min_stack_level && !entry.size) || use_kv);

  // 计数先推进，避免跳过的字段仍被当成首值。
  entry.size++;

  // 被筛掉的值不进入格式化或追加步骤。
  if (!should_print)
    return;

  // 先将数字或空值写成受暂存区大小限制的文本。
  va_start(ap, fmt);
  vsnprintf(buf, LARGE_SIZE, fmt, ap);
  va_end(ap);

  const char *eol;
  // 此路径在已有字段后统一换行，包括数组内的连续数值。
  if (wrote_something) {
    eol = "\n";
  } else
    eol = "";
  // 后续字符串和数值共用同一输出标志。
  wrote_something = true;

  // 只有对象的键值输出需要附带字段名。
  if (use_kv && !entry.is_array) {
    write_data("%s%.*s: %s", eol, static_cast<int>(name.size()), name.data(), buf);
  } else {
    // 数组元素和普通模式仅拼接前导分隔符及值。
    write_data("%s%s", eol, buf);
  }

}


/* An utility class that serves as a mean to access the protected static
 * methods of XMLFormatter. */
class HTMLHelper : public XMLFormatter {
public:
  static std::string escape(const std::string& unescaped_str) {
    int len = escape_xml_attr_len(unescaped_str.c_str());
    std::string escaped(len, 0);
    escape_xml_attr(unescaped_str.c_str(), escaped.data());
    return escaped;
  }
};

void RGWSwiftWebsiteListingFormatter::generate_header(
  const std::string& dir_path,
  const std::string& css_path)
{
  ss << R"(<!DOCTYPE HTML PUBLIC "-//W3C//DTD HTML 4.01 )"
     << R"(Transitional//EN" "http://www.w3.org/TR/html4/loose.dtd">)";

  ss << "<html><head><title>Listing of " << xml_stream_escaper(dir_path)
     << "</title>";

  if (! css_path.empty()) {
    ss << boost::format(R"(<link rel="stylesheet" type="text/css" href="%s" />)")
                                % url_encode(css_path);
  } else {
    ss << R"(<style type="text/css">)"
       << R"(h1 {font-size: 1em; font-weight: bold;})"
       << R"(th {text-align: left; padding: 0px 1em 0px 1em;})"
       << R"(td {padding: 0px 1em 0px 1em;})"
       << R"(a {text-decoration: none;})"
       << R"(</style>)";
  }

  ss << "</head><body>";

  ss << R"(<h1 id="title">Listing of )" << xml_stream_escaper(dir_path) << "</h1>"
     << R"(<table id="listing">)"
     << R"(<tr id="heading">)"
     << R"(<th class="colname">Name</th>)"
     << R"(<th class="colsize">Size</th>)"
     << R"(<th class="coldate">Date</th>)"
     << R"(</tr>)";

  if (! prefix.empty()) {
    ss << R"(<tr id="parent" class="item">)"
       << R"(<td class="colname"><a href="../">../</a></td>)"
       << R"(<td class="colsize">&nbsp;</td>)"
       << R"(<td class="coldate">&nbsp;</td>)"
       << R"(</tr>)";
  }
}

void RGWSwiftWebsiteListingFormatter::generate_footer()
{
  ss << R"(</table></body></html>)";
}

std::string RGWSwiftWebsiteListingFormatter::format_name(
  const std::string& item_name) const
{
  return item_name.substr(prefix.length());
}

void RGWSwiftWebsiteListingFormatter::dump_object(const rgw_bucket_dir_entry& objent)
{
  const auto name = format_name(objent.key.name);
  ss << boost::format(R"(<tr class="item %s">)")
                                % "default"
     << boost::format(R"(<td class="colname"><a href="%s">%s</a></td>)")
                                % url_encode(name)
                                % HTMLHelper::escape(name)
     << boost::format(R"(<td class="colsize">%lld</td>)") % objent.meta.size
     << boost::format(R"(<td class="coldate">%s</td>)")
                                % dump_time_to_str(objent.meta.mtime)
     << R"(</tr>)";
}

void RGWSwiftWebsiteListingFormatter::dump_subdir(const std::string& name)
{
  const auto fname = format_name(name);
  ss << R"(<tr class="item subdir">)"
     << boost::format(R"(<td class="colname"><a href="%s">%s</a></td>)")
                                % url_encode(fname)
                                % HTMLHelper::escape(fname)
     << R"(<td class="colsize">&nbsp;</td>)"
     << R"(<td class="coldate">&nbsp;</td>)"
     << R"(</tr>)";
}
