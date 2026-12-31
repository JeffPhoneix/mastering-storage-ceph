// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd_tracer.h"

namespace tracing {
namespace osd {

// 这里提供唯一实例，OSD 初始化时传入进程上下文和服务名，分发时再按消息上下文续接或新建追踪。
tracing::Tracer tracer;

} // namespace osd
} // namespace tracing
