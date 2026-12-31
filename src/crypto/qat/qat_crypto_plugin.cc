/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Intel Corporation
 *
 * Author: Qiaowei Ren <qiaowei.ren@intel.com>
 * Author: Ganesh Mahalingam <ganesh.mahalingam@intel.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */


#include "crypto/qat/qat_crypto_plugin.h"

#include "ceph_ver.h"

// 所有插件对象共用这把工厂锁，各自持有自己的加速器引用。
std::mutex QccCryptoPlugin::qat_init;

// 加载器用该构建版本与自身版本比对，通过后才调用注册入口。
const char *__ceph_plugin_version()
{
  return CEPH_GIT_NICE_VER;
}

// 动态加载时注册工厂，设备初始化留到首次请求加速器时执行。
int __ceph_plugin_init(CephContext *cct,
    const std::string& type,
    const std::string& name)
{
  // 从加载方传入的上下文取得本次注册的目标表。
  PluginRegistry *instance = cct->get_plugin_registry();

  // 加载方已持有注册表锁，按类型和名称登记，重名时透传 -EEXIST。
  return instance->add(type, name, new QccCryptoPlugin(cct));
}
