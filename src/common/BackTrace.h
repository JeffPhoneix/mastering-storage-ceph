// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_BACKTRACE_H
#define CEPH_BACKTRACE_H

#include "acconfig.h"
#include <iosfwd>
#ifdef HAVE_EXECINFO_H
#include <execinfo.h>
#endif
#include <stdlib.h>

#include <list>
#include <string>

namespace ceph {

class Formatter;

// 崩溃记录接收统一的栈快照接口，具体帧来源由实现决定。
struct BackTrace {
  // 经基类销毁时也要释放具体实现持有的帧数据。
  virtual ~BackTrace() {}
  // 向调用者提供的流输出可读栈，流仍由调用者管理。
  virtual void print(std::ostream& out) const = 0;
  // 在现有格式化上下文中写入帧数组。
  virtual void dump(Formatter *f) const = 0;
};

// 让断言路径直接把任意栈实现插入输出流。
inline std::ostream& operator<<(std::ostream& out, const BackTrace& bt) {
  // 按快照实际类型选择原生或解释器帧的输出方式。
  bt.print(out);
  return out;
}


// 在构造线程采集原生栈，输出时再逐帧还原函数名。
struct ClibBackTrace : public BackTrace {
  // 采集上限包含稍后会跳过的内部帧。
  const static int max = 32;

  // 从零开始的首个输出位置，不改变实际采集深度。
  int skip;
  // 内嵌地址数组随快照存活，无需逐帧分配。
  void *array[max]{};
  // 实际采集的帧数，两个输出入口都以它为上界。
  size_t size;
  // 持有符号化返回的整块内存，输出循环假定有帧时该指针可用。
  char **strings;

  // 支持栈采集时先取地址再生成符号表，缺少接口时构造零帧快照。
  explicit ClibBackTrace(int s) {
#ifdef HAVE_EXECINFO_H
    skip = s;
    size = backtrace(array, max);
    strings = backtrace_symbols(array, size);
#else
    skip = 0;
    size = 0;
    strings = nullptr;
#endif
  }
  // 符号表整体释放一次，空快照也可以直接交给释放函数。
  ~ClibBackTrace() {
    free(strings);
  }

  // 此处只声明复制接口，不能据此推断符号表可以浅拷贝。
  ClibBackTrace(const ClibBackTrace& other);
  // 赋值也有独立声明，调用方不能直接共享待释放的指针。
  const ClibBackTrace& operator=(const ClibBackTrace& other);

  // 文本形式带版本和从一开始的可见帧编号。
  void print(std::ostream& out) const override;
  // 结构化形式仅写入跳过内部帧后的帧文本。
  void dump(Formatter *f) const override;

  // 输入为整行符号文本，解析不出边界时返回原文。
  static std::string demangle(const char* name);
};


// 管理器可将解释器已生成的帧行交给同一崩溃记录接口。
struct PyBackTrace : public BackTrace {
  // 独立保存帧文本及其原有顺序。
  std::list<std::string> strings;

  // 复制列表，调用方随后可释放自己的字符串。
  explicit PyBackTrace(std::list<std::string>& s) : strings(s) {}

  // 沿用原生栈的数组字段，便于同一消费者读取。
  void dump(Formatter *f) const override;
  // 逐行输出解释器文本，不再尝试原生符号解析。
  void print(std::ostream& out) const override;
};


}

#endif
