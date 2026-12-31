// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once
#include "common/async/yield_context.h"

class DoutPrefixProvider;

// this struct holds information which is created at the frontend
// and should trickle down through all function calls to the backend
// 操作向存储层传递调用上下文时无需交出整个请求状态。
struct req_context {
  // 借用调用方的日志前缀提供者，缺省为空。
  const DoutPrefixProvider* dpp{nullptr};
  // 协程路径允许等待时让出执行权，同步调用可传 null_yield。
  optional_yield y;
  // 调用方传入当前追踪跨度的借用指针，无父跨度时显式传空。
  const jspan* span;
};

