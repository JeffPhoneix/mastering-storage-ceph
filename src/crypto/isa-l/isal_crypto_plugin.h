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

#ifndef ISAL_CRYPTO_PLUGIN_H
#define ISAL_CRYPTO_PLUGIN_H
// -----------------------------------------------------------------------------
#include "crypto/crypto_plugin.h"
#include "crypto/isa-l/isal_crypto_accel.h"
#include "arch/intel.h"
#include "arch/probe.h"
// -----------------------------------------------------------------------------


// 注册表保存此工厂，RGW 需要加速时才向它索取实现。
class ISALCryptoPlugin : public CryptoPlugin {

public:

  // 把所属上下文交给插件基类，构造阶段尚未探测处理器。
  explicit ISALCryptoPlugin(CephContext* cct) : CryptoPlugin(cct)
  {}
  // 基类成员析构时释放插件持有的加速器引用，调用方可另持引用。
  ~ISALCryptoPlugin()
  {}
  // 通过 cs 返回共享实例，同步实现不使用诊断流、分块大小或并发请求上限。
  virtual int factory(CryptoAccelRef *cs,
                      std::ostream *ss,
                      const size_t chunk_size,
                      const size_t max_requests)
  {
    // 已有实例就直接复用，注册表的查找锁在调用工厂前已释放。
    if (cryptoaccel == nullptr)
    {
      // 先探测本机指令集，再读取架构层记录的能力标志。
      ceph_arch_probe();
      // 只有 AES-NI 和 SSE4.1 同时可用才启用该实现。
      if (ceph_arch_intel_aesni && ceph_arch_intel_sse41) {
        // 把新实例保存在基类的共享引用中，供后续工厂调用复用。
        cryptoaccel = CryptoAccelRef(new ISALCryptoAccel);
      }
    }
    // 能力不足时也会覆盖调用方的输出，此时 RGW 取得空引用并走软件路径。
    *cs = cryptoaccel;
    // 零表示工厂调用结束，是否有加速器仍须检查返回的引用。
    return 0;
  }
};
#endif
