// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Intel Corporation.
 * All rights reserved.
 *
 * Author: Anjaneya Chagam <anjaneya.chagam@intel.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef _EventTrace_h_
#define _EventTrace_h_

#include "msg/Message.h"

// 启用事件跟踪才会展开调用位置和实参，关闭时对应宏连实参也不求值。
#if defined(WITH_EVENTTRACE)

#define OID_EVENT_TRACE(oid, event) \
  EventTrace::trace_oid_event(oid, event, "", __FILE__, __func__, __LINE__)
#define OID_EVENT_TRACE_WITH_MSG(msg, event, incl_oid) \
  EventTrace::trace_oid_event(msg, event, __FILE__, __func__, __LINE__, incl_oid)
#define OID_ELAPSED(oid, elapsed, event) \
  EventTrace::trace_oid_elapsed(oid, event, "", elapsed, __FILE__, __func__, __LINE__)
#define OID_ELAPSED_WITH_MSG(m, elapsed, event, incl_oid) \
  EventTrace::trace_oid_elapsed(m, event, elapsed, __FILE__, __func__, __LINE__, incl_oid)
#define FUNCTRACE(cct) EventTrace _t1(cct, __FILE__, __func__, __LINE__)
#define OID_ELAPSED_FUNC_EVENT(event) _t1.log_event_latency(event)

#else

#define OID_EVENT_TRACE(oid, event)
#define OID_EVENT_TRACE_WITH_MSG(msg, event, incl_oid)
#define OID_ELAPSED(oid, elapsed, event)
#define OID_ELAPSED_WITH_MSG(m, elapsed, event, incl_oid)
#define FUNCTRACE(cct)
#define OID_ELAPSED_FUNC_EVENT(event)

#endif

// 函数进出日志的调试门槛与跟踪点库的加载开关分开。
#define LOG_LEVEL 30

// 作用域对象记录函数进出，静态入口也可单独标记对象请求阶段。
class EventTrace {
private:
  // 借用调用者上下文，空指针使构造和析构跳过进出事件。
  CephContext *ctx;
  // 复制调用点文件名，在作用域结束时仍可使用。
  std::string file;
  // 保存入口函数名，用于配对退出事件。
  std::string func;
  // 保存入口行号，退出事件只携带文件和函数。
  int line;
  // 最近一次分段的墙钟采样点，首次取自构造阶段。
  utime_t last_ts;

  // 普通静态标记只记录已经请求初始化，不能充当线程间同步。
  static bool tpinit;

  // 上下文可用时请求注册跟踪点提供者。
  static void init_tp(CephContext *_ctx);
  // 仅从支持的请求或回复提取上下文，可选择跳过对象名读取。
  static void set_message_attrs(const Message *m, std::string& oid, std::string& context, bool incl_oid);

public:

  // 进入作用域时保存位置并建立首段计时起点。
  EventTrace(CephContext *_ctx, const char *_file, const char *_func, int line);
  // 正常离开作用域或提前返回时发出退出标记。
  ~EventTrace();
  // 记录从上次采样到当前的微秒差并更新起点。
  void log_event_latency(const char *tag);

  // 直接使用调用者提供的对象名、事件和上下文字串。
  static void trace_oid_event(const char *oid, const char *event, const char *context,
    const char *file, const char *func, int line);
  // 在本次调用内借用消息，按需读取对象名。
  static void trace_oid_event(const Message *m, const char *event, const char *file,
    const char *func, int line, bool incl_oid);

  // 将传入耗时原样交给跟踪点，接口本身不换算单位。
  static void trace_oid_elapsed(const char *oid, const char *event, const char *context,
    double elapsed, const char *file, const char *func, int line);
  // 为已有耗时补充消息来源、事务和序列信息。
  static void trace_oid_elapsed(const Message *m, const char *event, double elapsed,
    const char *file, const char *func, int line, bool incl_oid);
  
};
#endif
