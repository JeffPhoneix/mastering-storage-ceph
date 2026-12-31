// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) Intel Corporation.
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

#include "common/EventTrace.h"
#include "common/TracepointProvider.h"
#include "messages/MOSDOpReply.h"

#include <sstream>

// 未编入跟踪后端时探针调用展开为空，函数进出日志仍有独立路径。
#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/eventtrace.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

// 将事件探针动态库绑定到对应配置键。
TracepointProvider::Traits event_tracepoint_traits("libeventtrace_tp.so", "event_tracing");
// 标记在首次请求初始化后置位，不代表动态库已加载。
bool EventTrace::tpinit = false;

// 推迟到有上下文的事件到来时才注册提供者。
void EventTrace::init_tp(CephContext *_ctx)
{
  // 缺少上下文时保留未初始化状态，后续调用仍可尝试。
  if (unlikely(!_ctx))
    return;

  // 这里的普通布尔检查不提供并发互斥，单例查找另有上下文锁。
  if (unlikely(!tpinit)) {
    // 仅编入 LTTng 时才在本次传入的上下文中查找或创建配置观察者。
    TracepointProvider::initialize<event_tracepoint_traits>(_ctx);
    // 标记由所有上下文共用，即使初始化为空操作，后续调用也会跳过它。
    tpinit = true;
  }
}

// 将借用消息的关联字段复制到调用方提供的两个字符串。
void EventTrace::set_message_attrs(const Message *m, string& oid, string& context, bool incl_oid)
{
  // arg1 = oid, arg2 = message type, arg3 = source!source_addr!tid!sequence
  // 空消息或其他消息类型不改输出，两个包装入口传入的初值均为空。
  if (m && (m->get_type() == CEPH_MSG_OSD_OP || m->get_type() == CEPH_MSG_OSD_OPREPLY)) {
    // MOSDOp::get_oid 要求完成最终解码，协议接收路径传 false 时只读公共字段。
    if (incl_oid) {
      // 请求和回复各自按消息类型转换后读取对象名。
      if (m->get_type() == CEPH_MSG_OSD_OP)
        oid = ((MOSDOp *)m)->get_oid().name;
      else
        oid = ((MOSDOpReply *)m)->get_oid().name;
    }

    ostringstream buf;
    // 按固定顺序拼接来源、地址、事务号、消息序号和类型。
    buf << m->get_source() << "!" << m->get_source_addr() << "!"
        << m->get_tid() << "!" << m->get_seq() << "!" << m->get_type();
    // 将流内容复制出来，局部流销毁后仍可传给探针。
    context = buf.str();
  }
}

// 保存函数位置，在有上下文时启动本次作用域的计时。
EventTrace::EventTrace(CephContext *_ctx, const char *_file, const char *_func, int _line) :
  ctx(_ctx),
  file(_file),
  func(_func),
  line(_line)
{
  // 空上下文跳过起点采样和入口记录。
  if (unlikely(!ctx)) 
    return;
  // 首段计时包含随后初始化探针和记录入口的开销。
  last_ts = ceph_clock_now();
  // 使用本次函数跟踪传入的上下文请求初始化。
  init_tp(ctx);

  lsubdout(ctx, eventtrace, LOG_LEVEL) << "ENTRY (" <<  func << ") " << file << ":" << line << dendl;
  // 入口探针保留行号，便于区分同一函数内的不同调用位置。
  tracepoint(eventtrace, func_enter, file.c_str(), func.c_str(), line);
}

// 离开作用域时用保留的函数信息配对退出事件。
EventTrace::~EventTrace()
{
  // 没有记录入口的空上下文也跳过退出。
  if (unlikely(!ctx)) 
    return;
  lsubdout(ctx, eventtrace, LOG_LEVEL) << "EXIT (" << func << ") " << file << dendl;
  // 退出只标记作用域结束，异步请求可能仍在执行。
  tracepoint(eventtrace, func_exit, file.c_str(), func.c_str());
}

// 计算相邻采样点间的耗时，连续调用得到各自的分段值。
void EventTrace::log_event_latency(const char *event)
{
  // 此处不检查 ctx，首段计时依赖构造时已采样。
  utime_t now = ceph_clock_now();
  // 墙钟回拨时，无符号纳秒差会回绕。
  // 纳秒差先做整数除法再转为浮点微秒，不足一微秒的余数被舍去。
  double usecs = (now.to_nsec()-last_ts.to_nsec())/1000;
  // 此宏在计时函数内展开，记录的是这里的位置，事件名由调用方提供。
  OID_ELAPSED("", usecs, event);
  // 下一段从本次采样时刻开始，包含本次上报的开销。
  last_ts = now;
}

// 记录不带耗时的对象事件，静态入口依赖全局上下文。
void EventTrace::trace_oid_event(const char *oid, const char *event, const char *context,
  const char *file, const char *func, int line)
{
  // 全局上下文尚不可用时直接丢弃本次事件。
  if (unlikely(!g_ceph_context))
    return;
  // 即使没有创建作用域对象，首个静态事件也能触发初始化。
  init_tp(g_ceph_context);
  // 保留外层宏传入的源位置以定位业务调用点。
  tracepoint(eventtrace, oid_event, oid, event, context, file, func, line);
}

// 将消息形式的事件转交给字符串入口，不延长消息寿命。
void EventTrace::trace_oid_event(const Message *m, const char *event, const char *file,
  const char *func, int line, bool incl_oid)
{
  string oid, context;
  // 先复制关联信息，未匹配的消息类型留下空字段。
  set_message_attrs(m, oid, context, incl_oid);
  // 两个局部字符串在本次同步调用返回前有效。
  trace_oid_event(oid.c_str(), event, context.c_str(), file, func, line);
}

// 记录调用者已经算好的耗时，不修改任何作用域计时起点。
void EventTrace::trace_oid_elapsed(const char *oid, const char *event, const char *context,
  double elapsed, const char *file, const char *func, int line)
{
  // 没有全局上下文时不注册提供者也不发耗时事件。
  if (unlikely(!g_ceph_context))
    return;
  // 耗时入口可独立于普通事件首次使用。
  init_tp(g_ceph_context);
  // 协议接收路径传入的微秒数可带小数，这里不再截断或换算。
  tracepoint(eventtrace, oid_elapsed, oid, event, context, elapsed, file, func, line);
}

// 给消息关联字段附上已有的分段耗时。
void EventTrace::trace_oid_elapsed(const Message *m, const char *event, double elapsed,
  const char *file, const char *func, int line, bool incl_oid)
{
  string oid, context;
  // 对象名开关不影响受支持消息的公共上下文提取。
  set_message_attrs(m, oid, context, incl_oid);
  // 字符串指针只借给当前调用，无需保存消息引用。
  trace_oid_elapsed(oid.c_str(), event, context.c_str(), elapsed, file, func, line);
}
