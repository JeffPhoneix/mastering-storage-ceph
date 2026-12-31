/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Mirantis, Inc.
 *
 * Author: Adam Kupczyk <akupczyk@mirantis.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#ifndef CRYPTO_PLUGIN_H
#define CRYPTO_PLUGIN_H

// -----------------------------------------------------------------------------
#include "common/PluginRegistry.h"
#include "ostream"

#include "crypto/crypto_accel.h"
#include <boost/asio/io_context.hpp>
// -----------------------------------------------------------------------------

// RGW 按配置名从 crypto 类别加载插件，再通过工厂取得对象数据加解密接口。
class CryptoPlugin : public ceph::Plugin {

public:
  // ISA-L 和 QAT 在此缓存实例，QAT 用自己的初始化锁保护首次创建和引用复制。
  CryptoAccelRef cryptoaccel;
  // 把注册插件时使用的 Ceph 上下文交给基类保存，具体加速器留到工厂调用时创建。
  explicit CryptoPlugin(CephContext* cct) : Plugin(cct)
  {}
  // 插件销毁时释放缓存所持的引用，调用方持有的副本仍参与引用计数。
  ~CryptoPlugin()
  {}
  // 工厂通过 cs 交回实例，RGW 在返回非零时读取 ss 记录错误，即使返回零也要检查实例是否为空。
  virtual int factory(CryptoAccelRef *cs,
                      std::ostream *ss,
                      const size_t chunk_size,
                      const size_t max_requests) = 0;
};
#endif
