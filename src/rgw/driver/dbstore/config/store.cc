// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <stdexcept>

#include <fmt/format.h>

#include "store.h"
#ifdef SQLITE_ENABLED
#include "sqlite.h"
#endif

namespace rgw::dbstore {

// 驱动管理器把站点配置库的 URI 交给这里选择数据库实现。
auto create_config_store(const DoutPrefixProvider* dpp, const std::string& uri)
  -> std::unique_ptr<sal::ConfigStore>
{
  // 仅在启用 SQLite 且地址以 file: 开头时，将完整 URI 交给连接工厂。
#ifdef SQLITE_ENABLED
  if (uri.starts_with("file:")) {
    return config::create_sqlite_store(dpp, uri);
  }
#endif
  // 未编入对应后端也会走到这里，上层捕获异常后返回空指针。
  throw std::runtime_error(fmt::format("unrecognized URI {}", uri));
}

} // namespace rgw::dbstore
