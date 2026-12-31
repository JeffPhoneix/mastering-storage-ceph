// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2008-2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/ceph_assert.h"

#include <sstream>

#include "include/container_ios.h"
#include "include/compat.h"
#include "include/str_list.h"
#include "common/BackTrace.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "log/Log.h"

#include <stdarg.h>

using std::ostringstream;

namespace ceph {
  // 可选的进程级借用指针，未注册时仍可执行紧急输出。
  static CephContext *g_assert_context = NULL;

  /* If you register an assert context, ceph_assert() will try to lock the dout
   * stream of that context before starting an assert. This is nice because the
   * output looks better. Your assert will not be interleaved with other dout
   * statements.
   *
   * However, this is strictly optional and library code currently does not
   * register an assert context. The extra complexity of supporting this
   * wouldn't really be worth it.
   */
  // 在全局初始化时接入日志和断言抑制配置。
  void register_assert_context(CephContext *cct)
  {
    // 要求只注册一次，避免后续失败记录改用另一个上下文。
    ceph_assert(!g_assert_context);
    // 这里只保存指针，注册方负责维持其寿命。
    g_assert_context = cct;
    // 启动时读取抑制位置用于告警，实际失败时会重新查询。
    const auto supressions = get_str_list(
      g_assert_context->_conf.get_val<std::string>("ceph_assert_supresssions"));
    // 非空列表意味着部分失败可能继续执行，需要提前提示。
    if (!supressions.empty()) {
      lderr(g_assert_context) << "WARNING: supressions for ceph_assert present: "
			      << supressions << dendl;
    }
  }

  // 普通断言失败先留下现场，再决定是否中止进程。
  [[gnu::cold]] void __ceph_assert_fail(const char *assertion,
					const char *file, int line,
					const char *func)
  {
    // 把宏传入的表达式和源位置保存在崩溃记录可读取的全局字段中。
    g_assert_condition = assertion;
    g_assert_file = file;
    g_assert_line = line;
    g_assert_func = func;
    // 记录触发失败的线程标识和名称，便于关联其他线程的日志。
    g_assert_thread = (unsigned long long)pthread_self();
    ceph_pthread_getname(g_assert_thread_name, sizeof(g_assert_thread_name));

    ostringstream tss;
    // 在生成栈文本之前记录本次失败的墙钟时间。
    tss << ceph_clock_now();

    // 在固定大小的全局缓冲中组合消息，过长内容受容量限制。
    snprintf(g_assert_msg, sizeof(g_assert_msg),
	     "%s: In function '%s' thread %llx time %s\n"
	     "%s: %d: FAILED ceph_assert(%s)\n",
	     file, func, (unsigned long long)pthread_self(), tss.str().c_str(),
	     file, line, assertion);
    // 先走无需注册上下文的紧急输出，随后才分配栈文本。
    dout_emergency(g_assert_msg);

    // TODO: get rid of this memory allocation.
    ostringstream oss;
    // 采集当前线程的栈并跳过第一帧，临时快照在插入流后释放。
    oss << ClibBackTrace(1);
    // 栈文本已由流持有，可再次用于常规日志。
    dout_emergency(oss.str());

    // 默认中止，只有注册上下文并命中抑制位置才可能返回。
    bool should_abort = true;
    // 有上下文时再把消息和栈交给该进程的日志系统。
    if (g_assert_context) {
      lderr(g_assert_context) << g_assert_msg << std::endl;
      *_dout << oss.str() << dendl;

      // dump recent only if the abort signal handler won't do it for us
      // 未启用致命信号处理器时由本路径自行输出近期日志。
      if (!g_assert_context->_conf->fatal_signal_handlers) {
	g_assert_context->_log->dump_recent();
      }

      // bypass the abort?
      // 失败时重新读取配置，使用当前的抑制列表。
      const auto supressions = get_str_list(
	g_assert_context->_conf.get_val<std::string>("ceph_assert_supresssions"));
      // 逐项匹配完整文件名和行号，全部不匹配才保留中止决定。
      should_abort = std::none_of(
	std::begin(supressions), std::end(supressions),
	[file, line](const auto& supression) {
	  return supression == fmt::format("{}:{}", file, line);
        });
    }
    // 未获抑制的失败在这里终止进程。
    if (should_abort) {
      abort();
    } else {
      // 抑制仅跳过中止，之前的错误记录已经输出。
      dout_emergency("WARNING: ceph_assert() does NOT abort() due "
		     "to ceph_assert_supresssions");
    }
  }

  // 将断言宏保存的静态位置数据转交给普通失败路径。
  [[gnu::cold]] void __ceph_assert_fail(const assert_data &ctx)
  {
    __ceph_assert_fail(ctx.assertion, ctx.file, ctx.line, ctx.function);
  }

  // 在调用方提供的定长缓冲中分段追加失败信息。
  class BufAppender {
  public:
    // 初始剩余容量按字节计，包含结尾空字符所需的空间。
    BufAppender(char* buf, int size) : bufptr(buf), remaining(size) {}

    // 从可变参数入口建立参数列表并在转发后结束使用。
    void printf(const char * format, ...) {
      va_list args;
      va_start(args, format);
      // 与已有参数列表的调用方共用同一套截断判断。
      this->vprintf(format, args);
      va_end(args);
    }

    // 按格式化函数返回的所需长度维护下一次写入位置。
    void vprintf(const char * format, va_list args) {
      // 返回长度不含终止符，截断时可能超过实际写入量。
      int n = vsnprintf(bufptr, remaining, format, args);
      // 格式化报错时保留原来的游标和剩余容量。
      if (n >= 0) {
	// 只有严格小于剩余容量才连终止符也能完整放下。
	if (n < remaining) {
	  remaining -= n;
	  // 下一段从本段末尾空字符处续写。
	  bufptr += n;
	} else {
	  // 已截断时将容量耗尽，避免按所需长度把指针推进缓冲之外。
	  remaining = 0;
	}
      }
    }

  private:
    // 指向下一段可覆盖的起始字节，不拥有缓冲。
    char* bufptr;
    // 剩余可写字节数，零表示后续追加不会写入。
    int remaining;
  };


  // 带格式参数的断言在公共位置记录之后附加调用者提供的详情。
  [[gnu::cold]] void __ceph_assertf_fail(const char *assertion,
					 const char *file, int line,
					 const char *func, const char* msg,
					 ...)
  {
    ostringstream tss;
    // 取失败时间，后续与源位置一起写入消息头。
    tss << ceph_clock_now();

    // 同步填写崩溃记录使用的全局条件和位置。
    g_assert_condition = assertion;
    g_assert_file = file;
    g_assert_line = line;
    g_assert_func = func;
    // 保存当前线程的编号与名称。
    g_assert_thread = (unsigned long long)pthread_self();
    ceph_pthread_getname(g_assert_thread_name, sizeof(g_assert_thread_name));

    // 消息头和详情共用一个有界缓冲，后段只能使用剩余空间。
    BufAppender ba(g_assert_msg, sizeof(g_assert_msg));
    // 在展开详情前采集栈，若抑制中止并返回则由独占指针释放。
    auto bt = std::make_unique<ClibBackTrace>(1);
    ba.printf("%s: In function '%s' thread %llx time %s\n"
	     "%s: %d: FAILED ceph_assert(%s)\n",
	     file, func, (unsigned long long)pthread_self(), tss.str().c_str(),
	     file, line, assertion);
    ba.printf("Assertion details: ");
    va_list args;
    // 从最后一个固定参数之后提取详情参数。
    va_start(args, msg);
    // 用调用者给出的格式串追加详情，随后结束参数列表。
    ba.vprintf(msg, args);
    va_end(args);
    ba.printf("\n");
    // 先紧急输出缓冲中实际保留的内容，过长的详情可能已被截断。
    dout_emergency(g_assert_msg);

    // TODO: get rid of this memory allocation.
    ostringstream oss;
    // 将已保存的快照转成可重复输出的栈文本。
    oss << *bt;
    dout_emergency(oss.str());

    // 未注册上下文时没有抑制来源，默认执行中止。
    bool should_abort = true;
    // 注册后才把详情与栈同时交给常规日志。
    if (g_assert_context) {
      lderr(g_assert_context) << g_assert_msg << std::endl;
      *_dout << oss.str() << dendl;

      // dump recent only if the abort signal handler won't do it for us
      // 由本路径补上没有信号处理器负责的近期日志。
      if (!g_assert_context->_conf->fatal_signal_handlers) {
	g_assert_context->_log->dump_recent();
      }

      // bypass the abort?
      // 重新读取当前抑制位置，详情文本不参与匹配。
      const auto supressions = get_str_list(
	g_assert_context->_conf.get_val<std::string>("ceph_assert_supresssions"));
      // 任一文件和行号精确匹配就取消中止。
      should_abort = std::none_of(
	std::begin(supressions), std::end(supressions),
	[file, line](const auto& supression) {
	  return supression == fmt::format("{}:{}", file, line);
        });
    }
    // 未命中时终止进程，命中时只追加警告并返回。
    if (should_abort) {
      abort();
    } else {
      dout_emergency("WARNING: ceph_assertf() does NOT abort() due to"
		     "to ceph_assert_supresssions");
    }
  }

  // 显式中止始终终止进程，不经过断言位置抑制判断。
  [[gnu::cold]] void __ceph_abort(const char *file, int line,
				  const char *func, const std::string& msg)
  {
    ostringstream tss;
    tss << ceph_clock_now();

    // 以固定条件区分主动中止和表达式失败。
    g_assert_condition = "abort";
    g_assert_file = file;
    g_assert_line = line;
    g_assert_func = func;
    // 记录主动调用中止的线程，供崩溃报告关联。
    g_assert_thread = (unsigned long long)pthread_self();
    ceph_pthread_getname(g_assert_thread_name, sizeof(g_assert_thread_name));

    // 保存调用栈后再将调用方消息按字符串写入定长缓冲。
    auto bt = std::make_unique<ClibBackTrace>(1);
    snprintf(g_assert_msg, sizeof(g_assert_msg),
             "%s: In function '%s' thread %llx time %s\n"
	     "%s: %d: ceph_abort_msg(\"%s\")\n", file, func,
	     (unsigned long long)pthread_self(),
	     tss.str().c_str(), file, line,
	     msg.c_str());
    // 即使没有进程上下文也先报告中止原因。
    dout_emergency(g_assert_msg);

    // TODO: get rid of this memory allocation.
    ostringstream oss;
    // 将栈快照展开成文本，供紧急输出和常规日志共用。
    oss << *bt;
    dout_emergency(oss.str());

    // 上下文可用时额外写入日志并判断近期日志由谁输出。
    if (g_assert_context) {
      lderr(g_assert_context) << g_assert_msg << std::endl;
      *_dout << oss.str() << dendl;

      // dump recent only if the abort signal handler won't do it for us
      // 仅在未安装相应信号处理路径时主动输出近期记录。
      if (!g_assert_context->_conf->fatal_signal_handlers) {
	g_assert_context->_log->dump_recent();
      }
    }

    // 无论是否有日志上下文都不会返回调用者。
    abort();
  }

  // 格式化中止入口允许调用方传入可变参数，但仍无条件终止。
  [[gnu::cold]] void __ceph_abortf(const char *file, int line,
				   const char *func, const char* msg,
				   ...)
  {
    ostringstream tss;
    tss << ceph_clock_now();

    // 将中止位置写入与普通断言共用的崩溃记录字段。
    g_assert_condition = "abort";
    g_assert_file = file;
    g_assert_line = line;
    g_assert_func = func;
    // 取当前线程身份，避免把调用线程与日志线程混淆。
    g_assert_thread = (unsigned long long)pthread_self();
    ceph_pthread_getname(g_assert_thread_name, sizeof(g_assert_thread_name));

    // 用同一剩余容量约束消息头和格式化详情。
    BufAppender ba(g_assert_msg, sizeof(g_assert_msg));
    // 在处理调用方的可变参数前保存当前栈。
    auto bt = std::make_unique<ClibBackTrace>(1);
    ba.printf("%s: In function '%s' thread %llx time %s\n"
	      "%s: %d: abort()\n",
	      file, func, (unsigned long long)pthread_self(), tss.str().c_str(),
	      file, line);
    ba.printf("Abort details: ");
    va_list args;
    // 从消息格式串之后取得实参，追加完成后释放参数列表。
    va_start(args, msg);
    ba.vprintf(msg, args);
    va_end(args);
    ba.printf("\n");
    // 先报告原因，栈文本随后独立输出。
    dout_emergency(g_assert_msg);

    // TODO: get rid of this memory allocation.
    ostringstream oss;
    // 复用之前采集的栈，避免重新采样改变调用位置。
    oss << *bt;
    dout_emergency(oss.str());

    // 已注册时补写进程日志，未注册也会继续走到中止。
    if (g_assert_context) {
      lderr(g_assert_context) << g_assert_msg << std::endl;
      *_dout << oss.str() << dendl;

      // dump recent only if the abort signal handler won't do it for us
      // 未启用致命信号处理器时在中止前主动输出近期日志。
      if (!g_assert_context->_conf->fatal_signal_handlers) {
	g_assert_context->_log->dump_recent();
      }
    }

    // 这条路径没有读取断言抑制配置。
    abort();
  }

  // 警告型断言只报告调用位置，输出后允许调用者继续。
  [[gnu::cold]] void __ceph_assert_warn(const char *assertion,
					const char *file,
					int line, const char *func)
  {
    // 使用本次调用的局部缓冲，不改写全局断言消息。
    char buf[8096];
    snprintf(buf, sizeof(buf),
	     "WARNING: ceph_assert(%s) at: %s: %d: %s()\n",
	     assertion, file, line, func);
    // 直接走紧急输出，不依赖可选的日志上下文。
    dout_emergency(buf);
  }
}
