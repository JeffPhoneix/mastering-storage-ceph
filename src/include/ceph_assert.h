#ifndef CEPH_ASSERT_H
#define CEPH_ASSERT_H

#include <cstdlib>
#include <string>

#ifndef __STRING
# define __STRING(x) #x
#endif

#if defined(__linux__)
#include <features.h>

#elif defined(__FreeBSD__)
#include <sys/cdefs.h>
#elif defined(__sun) || defined(_AIX)
#include "include/compat.h"
#include <assert.h>
#endif

#ifdef __CEPH__
# include "acconfig.h"
#endif

#include "include/common_fwd.h"

namespace ceph {

struct BackTrace;

/*
 * Select a function-name variable based on compiler tests, and any compiler
 * specific overrides.
 */
#if defined(HAVE_PRETTY_FUNC)
# define __CEPH_ASSERT_FUNCTION __PRETTY_FUNCTION__
#elif defined(HAVE_FUNC)
# define __CEPH_ASSERT_FUNCTION __func__
#else
# define __CEPH_ASSERT_FUNCTION ((__const char *) 0)
#endif

// 注册进程共用的上下文指针以读取断言抑制配置，调用者须维持其有效期。
extern void register_assert_context(CephContext *cct);

// 每处断言保存固定的源码信息，失败时再交给公共入口。
struct assert_data {
  // 保留表达式文本，不在失败路径上重新求值。
  const char *assertion;
  // 文件名与下方行号共同匹配配置中的抑制项。
  const char *file;
  // 记录宏展开处的行号。
  const int line;
  // 在进入匿名函数前取调用函数名，编译器不支持时可为空。
  const char *function;
};

// 条件为假时通常终止进程，命中按文件和行号指定的抑制项时可以返回。
extern void __ceph_assert_fail(const char *assertion, const char *file, int line, const char *function);
// 将静态记录中的四项转交给同一失败处理函数。
extern void __ceph_assert_fail(const assert_data &ctx);
// 用记录地址区分断言位置，把失败调用移出常走的成功路径。
template <const assert_data* AssertCtxV>
[[gnu::noinline, gnu::cold]] static void __ceph_assert_fail()  {
  __ceph_assert_fail(*AssertCtxV);
}

// 失败时才格式化附加参数，并按断言位置检查是否终止。
extern void __ceph_assertf_fail(const char *assertion, const char *file, int line, const char *function, const char* msg, ...);
// 警告接口允许调用者继续执行。
extern void __ceph_assert_warn(const char *assertion, const char *file, int line, const char *function);

// 主动中止不会沿普通断言的抑制路径返回。
[[noreturn]] void __ceph_abort(const char *file, int line, const char *func,
                               const std::string& msg);

// 格式化中止信息后结束进程，调用者无法在下一句清理资源。
[[noreturn]] void __ceph_abortf(const char *file, int line, const char *func,
                                const char* msg, ...);

#define _CEPH_ASSERT_VOID_CAST static_cast<void>

// 只判断一次表达式，成功时跳过警告调用。
#define assert_warn(expr)							\
  ((expr)								\
   ? _CEPH_ASSERT_VOID_CAST (0)					\
   : ::ceph::__ceph_assert_warn (__STRING(expr), __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION))

}

using namespace ceph;


/*
 * ceph_abort aborts the program with a nice backtrace.
 *
 * Currently, it's the same as assert(0), but we may one day make assert a
 * debug-only thing, like it is in many projects.
 */
// 这里固定使用内置消息，宏参数不会求值。
#define ceph_abort(msg, ...)                                            \
  ::ceph::__ceph_abort( __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION, "abort() called")

// 需要传递调用方提供的完整消息时使用此入口。
#define ceph_abort_msg(msg)                                             \
  ::ceph::__ceph_abort( __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION, msg) 

// 将格式串及实参一起转交给不可返回的中止函数。
#define ceph_abort_msgf(...)                                             \
  ::ceph::__ceph_abortf( __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION, __VA_ARGS__)

// 启用地址检查器的分支直接传位置，另一分支只把一次求值的布尔结果传入匿名函数。
#ifdef __SANITIZE_ADDRESS__
#define ceph_assert(expr)                           \
  do {                                              \
    ((expr))                                        \
    ? _CEPH_ASSERT_VOID_CAST (0)                    \
      : ::ceph::__ceph_assert_fail(__STRING(expr), __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION); \
  } while (false)
#else
#define ceph_assert(expr)							\
  do { \
    static const auto func_name = __CEPH_ASSERT_FUNCTION; \
    [] (const bool eval) { \
    static const ceph::assert_data assert_data_ctx = \
    {__STRING(expr), __FILE__, __LINE__, func_name}; \
    ((eval) \
    ? _CEPH_ASSERT_VOID_CAST (0) \
    : ::ceph::__ceph_assert_fail<&assert_data_ctx>()); }((bool)(expr)); } while(false)
#endif

// this variant will *never* get compiled out to NDEBUG in the future.
// (ceph_assert currently doesn't either, but in the future it might.)
// 始终保留条件求值，失败仍走同一个断言处理入口。
#ifdef __SANITIZE_ADDRESS__
#define ceph_assert_always(expr)                    \
  do {                                              \
    ((expr))                                        \
    ? _CEPH_ASSERT_VOID_CAST (0)                    \
      : ::ceph::__ceph_assert_fail(__STRING(expr), __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION); \
  } while(false)
#else
#define ceph_assert_always(expr)							\
  do { \
    static const auto func_name = __CEPH_ASSERT_FUNCTION; \
    [] (const bool eval) { \
    static const ceph::assert_data assert_data_ctx = \
    {__STRING(expr), __FILE__, __LINE__, func_name}; \
    ((eval) \
    ? _CEPH_ASSERT_VOID_CAST (0) \
    : ::ceph::__ceph_assert_fail<&assert_data_ctx>()); }((bool)(expr)); } while(false)
#endif

// Named by analogy with printf.  Along with an expression, takes a format
// string and parameters which are printed if the assertion fails.
// 格式参数只在条件为假时求值，不能依赖其副作用完成正常流程。
#define assertf(expr, ...)                  \
  ((expr)								\
   ? _CEPH_ASSERT_VOID_CAST (0)					\
   : ::ceph::__ceph_assertf_fail (__STRING(expr), __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION, __VA_ARGS__))
// 带前缀的入口也把原条件文本和展开位置传给失败处理函数。
#define ceph_assertf(expr, ...)                  \
  ((expr)								\
   ? _CEPH_ASSERT_VOID_CAST (0)					\
   : ::ceph::__ceph_assertf_fail (__STRING(expr), __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION, __VA_ARGS__))

// this variant will *never* get compiled out to NDEBUG in the future.
// (ceph_assertf currently doesn't either, but in the future it might.)
// 始终检查条件，成功时同样跳过可变参数。
#define ceph_assertf_always(expr, ...)                  \
  ((expr)								\
   ? _CEPH_ASSERT_VOID_CAST (0)					\
   : ::ceph::__ceph_assertf_fail (__STRING(expr), __FILE__, __LINE__, __CEPH_ASSERT_FUNCTION, __VA_ARGS__))

// 失败时抛出给定值，使经过该分支的表达式无法用于常量求值。
#define consteval_assert(expr, msg)	\
  do {					\
    if (!(expr)) {			\
      throw (msg);			\
    }					\
  } while(false)
#endif
