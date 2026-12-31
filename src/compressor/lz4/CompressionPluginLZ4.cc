/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 XSKY Inc.
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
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
#include "CompressionPluginLZ4.h"

// -----------------------------------------------------------------------------

// 加载器在调用初始化入口前，用此版本串与当前 Ceph 的构建版本做精确比较。
const char *__ceph_plugin_version()
{
  return CEPH_GIT_NICE_VER;
}

// -----------------------------------------------------------------------------

// 动态加载时先注册工厂，等调用方请求压缩器时才创建算法实例。
int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  // 加载器已持有这个上下文的注册表锁，add 要求调用方持锁。
  auto instance = cct->get_plugin_registry();

  // 按加载请求中的类型和名称登记，键已存在时向加载器返回 -EEXIST。
  return instance->add(type, name, new CompressionPluginLZ4(cct));
}
