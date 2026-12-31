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

#include "acconfig.h"
#include "ceph_ver.h"
#include "common/ceph_context.h"
#include "CompressionPluginZstd.h"

// -----------------------------------------------------------------------------

// 加载器在初始化前比对 Ceph 构建版本，版本不符就关闭动态库。
const char *__ceph_plugin_version()
{
  return CEPH_GIT_NICE_VER;
}

// -----------------------------------------------------------------------------

// 以加载器传入的类型和名称注册工厂，供 Compressor::create 按同一对键查找。
int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  // 加载路径已持有当前上下文的注册表锁，add 要求调用方持锁。
  auto instance = cct->get_plugin_registry();

  // 注册成功后由表保存插件，键已存在时原样返回 -EEXIST，保留原条目。
  return instance->add(type, name, new CompressionPluginZstd(cct));
}
