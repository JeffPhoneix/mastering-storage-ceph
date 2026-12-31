// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <ostream>
#include <cxxabi.h>
#include <string.h>

#include "BackTrace.h"
#include "common/version.h"
#include "common/Formatter.h"

namespace ceph {

// 将原生栈快照写成带版本的多行文本。
void ClibBackTrace::print(std::ostream& out) const
{
  // 版本在帧循环之前输出，零帧快照仍有版本信息。
  out << " " << pretty_version_to_str() << std::endl;
  // 从调用方指定的位置开始，跳过数达到采集深度时不访问符号表。
  for (size_t i = skip; i < size; i++) {
    // 可见帧重新从一编号，每一帧单独尝试还原函数名。
    out << " " << (i-skip+1) << ": " << demangle(strings[i]) << std::endl;
  }
}

// 崩溃记录复用先前打印的栈快照，写数组时不再采集当前调用栈。
void ClibBackTrace::dump(Formatter *f) const
{
  // 即使没有可见帧也保留空数组。
  f->open_array_section("backtrace");
  // 与文本输出使用相同的跳过位置，数组下标本身表示顺序。
  for (size_t i = skip; i < size; i++) {
    //      out << " " << (i-skip+1) << ": " << strings[i] << std::endl;
    // 将还原后的单帧交给格式化器，不附加文本编号。
    f->dump_string("frame", demangle(strings[i]));
  }
  // 结束本层数组，使后续崩溃字段回到外层对象。
  f->close_section();
}

// 从符号行截取函数名，按边界是否完整和解码结果选择返回形式。
std::string ClibBackTrace::demangle(const char* name)
{
  // find the parentheses and address offset surrounding the mangled name
  // FreeBSD 从左尖括号后取名，其他平台从左圆括号后取名。
#ifdef __FreeBSD__
  static constexpr char OPEN = '<';
#else
  static constexpr char OPEN = '(';
#endif
  const char* begin = nullptr;
  const char* end = nullptr;
  // 扫到字符串末尾，两个位置分别保留最后一次匹配。
  for (const char *j = name; *j; ++j) {
    if (*j == OPEN) {
      // 名称起点越过分隔符本身。
      begin = j + 1;
    } else if (*j == '+') {
      // 加号标记偏移量起点，同时作为名称的排他终点。
      end = j;
    }
  }
  // 只有两个边界齐全且名称非空时才构造子串。
  if (begin && end && begin < end) {
    std::string mangled(begin, end);
    int status;
    // only demangle a C++ mangled name
    // 仅对带有对应前缀的符号调用运行库解码器。
    if (mangled.compare(0, 2, "_Z") == 0) {
      // let __cxa_demangle do the malloc
      // 传空输出缓冲让运行库分配，返回内存由这里负责释放。
      char* demangled = abi::__cxa_demangle(mangled.c_str(), nullptr, nullptr, &status);
      // 状态为零才使用解码结果。
      if (!status) {
        // 从起始分隔符重组文本，原行中更早的模块路径不会保留。
        std::string full_name{OPEN};
        full_name += demangled;
        // 从加号起补回偏移及其后的地址信息。
        full_name += end;
        // buf could be reallocated, so free(demangled) instead
        // 名称已复制进返回字符串，可以归还运行库分配的缓冲。
        free(demangled);
        return full_name;
      }
      // demangle failed, just pretend it's a C function with no args
    }
    // C function
    // 普通函数和解码失败都只返回截取名加空括号。
    return mangled + "()";
  } else {
    // didn't find the mangled name, just print the whole line
    // 找不到边界或名称为空时保留整行，例如只有偏移的 (+0x20)。
    return name;
  }
}

// 将解释器提供的帧按原序写入与原生栈同名的数组。
void PyBackTrace::dump(Formatter *f) const
{
  f->open_array_section("backtrace");
  // 每个列表元素作为一帧，不解析其中的括号或地址。
  for (auto& i : strings) {
    f->dump_string("frame", i);
  }
  f->close_section();
}

// 解释器文本已经成形，直接按行交给调用者。
void PyBackTrace::print(std::ostream& out) const
{
  // 按保存顺序输出，不额外跳帧或编号。
  for (auto& i : strings) {
    out << i << std::endl;
  }
}

}
