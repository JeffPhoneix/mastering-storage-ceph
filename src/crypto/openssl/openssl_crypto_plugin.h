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

#ifndef ISAL_CRYPTO_PLUGIN_H
#define ISAL_CRYPTO_PLUGIN_H

#include "crypto/crypto_plugin.h"
#include "crypto/openssl/openssl_crypto_accel.h"


// 注册表按类型和名称找到这个工厂，RGW 再通过工厂取得加解密接口。
class OpenSSLCryptoPlugin : public CryptoPlugin {

  // 此成员遮蔽基类的同名字段，工厂在本插件实例内持有加速器的共享引用。
  CryptoAccelRef cryptoaccel;
public:
  // 沿用加载插件的 Ceph 上下文，注册阶段尚不创建加速器。
  explicit OpenSSLCryptoPlugin(CephContext* cct) : CryptoPlugin(cct)
  {}
  // 同步后端不按块大小或请求上限预分配资源，也不向 ss 写入诊断信息。
  int factory(CryptoAccelRef *cs,
              std::ostream *ss,
              const size_t chunk_size,
              const size_t max_requests) override {
    // RGW 在注册表查找返回后才调用工厂，注册表锁未覆盖这里的首次检查和赋值。
    if (cryptoaccel == nullptr)
      // 缓存无请求状态的实现，后续调用可复用它并分别创建 EVP 上下文。
      cryptoaccel = CryptoAccelRef(new OpenSSLCryptoAccel);

    // 复制共享引用到调用方提供的槽位，调用方释放引用后插件仍可保有实例。
    *cs = cryptoaccel;
    // 工厂以零表示已交付接口，具体变换另以布尔值报告结果。
    return 0;
  }
};
#endif
