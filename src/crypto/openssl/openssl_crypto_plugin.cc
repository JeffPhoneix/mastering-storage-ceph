/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Intel Corporation
 *
 * Author: Qiaowei Ren <qiaowei.ren@intel.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */


#include "crypto/openssl/openssl_crypto_plugin.h"

#include "ceph_ver.h"

// 加载器在初始化前比对构建版本，字符串不一致时关闭动态库并返回 -EXDEV。
const char *__ceph_plugin_version()
{
  return CEPH_GIT_NICE_VER;
}

// 加载器持有注册表锁调用此入口，使同一类型和名称的查找与注册串行执行。
int __ceph_plugin_init(CephContext *cct,
                       const std::string& type,
                       const std::string& name)
{
  // 使用发起加载的上下文，确保加载器随后能在同一张表里查到插件。
  auto instance = cct->get_plugin_registry();

  // 注册工厂并透传结果，同一类型下重名时返回 -EEXIST，加载器据此中止加载。
  return instance->add(type, name, new OpenSSLCryptoPlugin(cct));
}
