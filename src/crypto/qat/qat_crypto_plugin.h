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

#ifndef QAT_CRYPTO_PLUGIN_H
#define QAT_CRYPTO_PLUGIN_H

#include "crypto/crypto_plugin.h"
#include "crypto/qat/qat_crypto_accel.h"


// 为通过注册表取得此插件的调用方缓存一个共享加速器。
class QccCryptoPlugin : public CryptoPlugin {
  // 串行化工厂的检查、构造和引用复制，设备请求在锁外执行。
  static std::mutex qat_init;

public:

  // 将加载插件的 Ceph 上下文交给基类保存。
  explicit QccCryptoPlugin(CephContext* cct) : CryptoPlugin(cct)
  {}
  // 基类销毁时释放缓存引用，外部引用仍可延长加速器寿命。
  ~QccCryptoPlugin()
  {}
  // 通过非空输出指针交付共享引用，此实现不向错误流写入设备状态。
  virtual int factory(CryptoAccelRef *cs, std::ostream *ss, const size_t chunk_size, const size_t max_requests)
  {
    // 持锁直到输出引用赋值完成，防止并发首次调用重复构造。
    std::lock_guard<std::mutex> l(qat_init);
    // 仅首次创建时采纳分块大小和请求预算，后续调用沿用原配置。
    if (cryptoaccel == nullptr)
      cryptoaccel = CryptoAccelRef(new QccCryptoAccel(chunk_size, max_requests));

    // 调用方和插件各持一份引用，单次请求结束无需销毁设备。
    *cs = cryptoaccel;
    // 零表示工厂交付了对象，设备是否可用还要由批处理入口检查。
    return 0;
  }
};
#endif
