/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 Mirantis, Inc.
 *
 * Author: Alyona Kiseleva <akiselyova@mirantis.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */


// -----------------------------------------------------------------------------
#include "acconfig.h"
#include "ceph_ver.h"
#include "common/ceph_context.h"
#include "CompressionPluginSnappy.h"

// -----------------------------------------------------------------------------

// 加载器在初始化前比对 Ceph 构建版本，版本不一致时以 -EXDEV 拒绝加载。
const char *__ceph_plugin_version()
{
  return CEPH_GIT_NICE_VER;
}

// -----------------------------------------------------------------------------

// 动态加载入口只注册工厂，压缩器留到首次调用 factory 时创建。
int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  // 加载器已持有当前上下文的注册表锁，add 要求调用方持锁。
  auto instance = cct->get_plugin_registry();

  // 加载器会按同一类型和名称回查插件，键已存在时原样返回 -EEXIST。
  return instance->add(type, name, new CompressionPluginSnappy(cct));
}
