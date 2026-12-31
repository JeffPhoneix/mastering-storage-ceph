// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/tracer.h"

namespace tracing {
namespace osd {

// 快速分发与入队共用此追踪器，入队时以请求保存的父 span 关联两个阶段。
extern tracing::Tracer tracer;

} // namespace osd
} // namespace tracing
