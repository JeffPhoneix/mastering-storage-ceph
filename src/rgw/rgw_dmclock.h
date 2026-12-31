// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 * Copyright (C) 2019 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include "dmclock/src/dmclock_server.h"

namespace rgw::dmclock {
// 调度类别由操作对象在认证前给出，同一类别下的不同用户共享调度参数。
// TODO: implement read vs write
enum class client_id {
                      // 管理接口单列，避免和普通对象操作共用一组权重。
                      admin, //< /admin apis
                      // 这里指认证服务操作，普通请求验证签名时不会因此切换队列。
                      auth, //< swift auth, sts
                      // 对象数据读写共用此类。
                      data, //< PutObj, GetObj
                      // RGWOp 未覆盖类别选择时默认归入元数据。
                      metadata, //< bucket operations, object metadata
                      // 此值标记类别总数，仅在计数器数组中另作全局槽位。
                      count
};

// TODO move these to dmclock/types or so in submodule
// 调度成本由操作提供，RGWOp 默认取一，与传输字节分开计量。
using crimson::dmclock::Cost;
// 每类参数按保留速率、相对权重和上限的顺序构造。
using crimson::dmclock::ClientInfo;

// 配置解析结果交给前端决定实例化哪种调度器。
enum class scheduler_t {
                        // 未匹配配置时返回此值，Beast 会退回简单并发限制。
                        none,
                        // 按在途请求数判断是否放行。
                        throttler,
                        // 按操作类别排队并受全局并发数约束。
                        dmclock
};

// 上下文和前端构造时分别读取调度类型。
inline scheduler_t get_scheduler_t(CephContext* const cct)
{
  // 按字符串精确匹配，选择结果不包含各类速率配置。
  const auto scheduler_type = cct->_conf.get_val<std::string>("rgw_scheduler_type");
  // 仅此分支需要预建分类参数和队列计数器。
  if (scheduler_type == "dmclock")
    return scheduler_t::dmclock;
  // 简单限流器自行维护在途数。
  else if (scheduler_type == "throttler")
    return scheduler_t::throttler;
  else
    // 其他字符串由调用方决定如何兜底。
    return scheduler_t::none;
}

} // namespace rgw::dmclock
