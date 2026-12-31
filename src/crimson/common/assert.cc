#include <cstdarg>
#include <iostream>

#include <seastar/util/backtrace.hh>
#include <seastar/core/reactor.hh>

#include "include/ceph_assert.h"

#include "crimson/common/log.h"

SET_SUBSYS(osd);

namespace ceph {
  // 把宏记录的断言位置和表达式交给普通失败入口。
  [[gnu::cold]] void __ceph_assert_fail(const ceph::assert_data &ctx)
  {
    __ceph_assert_fail(ctx.assertion, ctx.file, ctx.line, ctx.function);
  }

  // 断言失败会中止整个进程，调用方无法用分片上的异常回调恢复。
  [[gnu::cold]] void __ceph_assert_fail(const char* assertion,
                                        const char* file, int line,
                                        const char* func)
  {
    GENERIC_ERROR("{}:{} : In function '{}', ceph_assert({})\n",
                  file, line, func, assertion);
    abort();
  }
  // 带格式的断言把调用方上下文附在失败表达式之后。
  [[gnu::cold]] void __ceph_assertf_fail(const char *assertion,
                                         const char *file, int line,
                                         const char *func, const char* msg,
                                         ...)
  {
    char buf[8096];
    va_list args;
    // 从消息模板之后取变参，输出受栈缓冲区字节数限制，超长部分会截断。
    va_start(args, msg);
    std::vsnprintf(buf, sizeof(buf), msg, args);
    va_end(args);

    GENERIC_ERROR("{}:{} : In function '{}', ceph_assert({})\n {}\n",
                 file, line, func, assertion, buf);
    // 即使消息被截断也要终止，不能继续依赖已失效的断言。
    abort();
  }

  // 显式中止直接使用调用方的原因字符串。
  [[gnu::cold]] void __ceph_abort(const char* file, int line,
                                  const char* func, const std::string& msg)
  {
    GENERIC_ERROR("{}:{} : In function '{}', abort({})\n", file, line, func, msg);
    abort();
  }

  // 格式化中止入口接收调用位置和变参，供不可恢复的路径使用。
  [[gnu::cold]] void __ceph_abortf(const char* file, int line,
                                   const char* func, const char* fmt,
                                   ...)
  {
    char buf[8096];
    va_list args;
    // 按模板展开变参并为末尾空字符预留空间。
    va_start(args, fmt);
    std::vsnprintf(buf, sizeof(buf), fmt, args);
    va_end(args);

    GENERIC_ERROR("{}:{} : In function '{}', abort()\n {}\n",
                  file, line, func, buf);
    // 异常终止前显式刷新标准输出。
    std::cout << std::flush;
    abort();
  }
}
