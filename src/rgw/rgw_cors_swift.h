// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <map>
#include <string>
#include <vector>
#include <include/types.h>
#include <include/str_list.h>

#include "rgw_cors.h"

// 将 Swift 容器元数据中的跨域设置转换为网关通用规则。
class RGWCORSConfiguration_SWIFT : public RGWCORSConfiguration
{
  public:
    // 调用方在发现允许来源头后新建配置，初始没有规则。
    RGWCORSConfiguration_SWIFT() {}
    // 调用方复制配置后即可销毁这个临时对象。
    ~RGWCORSConfiguration_SWIFT() {}
    // 用允许来源和可选的请求头、暴露头、预检缓存秒数组装一条规则。
    int create_update(const char *allow_origins, const char *allow_headers, 
                  const char *expose_headers, const char *max_age) {
      // 在校验完成前把候选规则留在局部，失败时不改已有列表。
      std::optional<RGWCORSRule> optional_rule;
      // 星号作用于允许的方法，来源和提供的允许头仍要分别通过校验。
      if (RGWCORSRule::create_rule(allow_origins, allow_headers, expose_headers, "*", optional_rule, max_age) < 0) {
        // 无有效来源或存在非法名称时让 Swift 调用方放弃本次配置。
        return -EINVAL;
      }
      // 创建成功才取值并插到规则列表头部，由调用方接手配置。
      stack_rule(optional_rule.value());
      return 0;
    }
};
