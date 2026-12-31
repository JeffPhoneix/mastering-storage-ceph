/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Mirantis, Inc.
 *
 * Author: Adam Kupczyk <akupczykd@mirantis.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */


// -----------------------------------------------------------------------------
#include "crypto/isa-l/isal_crypto_plugin.h"

#include "ceph_ver.h"
// -----------------------------------------------------------------------------

// 加载器在调用初始化入口前，用此版本串核对插件与宿主的构建版本。
const char *__ceph_plugin_version()
{
  return CEPH_GIT_NICE_VER;
}

// 加载器持有注册表锁调用此入口，按查找时的类型和名称登记工厂。
int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  // 从传入的 Ceph 上下文取回正在加载该插件的注册表。
  auto instance = cct->get_plugin_registry();

  // 登记成功后由注册表持有插件，重名时原样返回 -EEXIST，加载器据此关闭动态库。
  return instance->add(type, name, new ISALCryptoPlugin(cct));
}
