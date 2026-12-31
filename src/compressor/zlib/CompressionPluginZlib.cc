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
#include "CompressionPluginZlib.h"

// -----------------------------------------------------------------------------

// 加载器在调用初始化入口前，用此版本串与宿主的 Ceph 版本逐字比较。
const char *__ceph_plugin_version()
{
  return CEPH_GIT_NICE_VER;
}

// -----------------------------------------------------------------------------

// 动态加载时只注册工厂，具体压缩器等首次请求时再创建。
int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  // 取回发起加载的上下文所持的注册表，加载路径此时已持有注册表锁。
  auto instance = cct->get_plugin_registry();

  // 按插件类型和名称登记实例，同一键已存在时将 -EEXIST 传回加载器。
  return instance->add(type, name, new CompressionPluginZlib(cct));
}
