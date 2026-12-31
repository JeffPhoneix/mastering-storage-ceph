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

#ifndef CEPH_COMPRESSION_PLUGIN_ZLIB_H
#define CEPH_COMPRESSION_PLUGIN_ZLIB_H

// -----------------------------------------------------------------------------
#include "arch/probe.h"
#include "arch/intel.h"
#include "arch/arm.h"
#include "arch/riscv.h"
#include "common/ceph_context.h"
#include "compressor/CompressionPlugin.h"
#include "ZlibCompressor.h"

// -----------------------------------------------------------------------------

// 在同一插件实例上复用压缩器，按本次探测的 ISA-L 选择决定是否更换。
class CompressionPluginZlib : public ceph::CompressionPlugin {
public:
  // 记录缓存实例构造时传入的选择，不能据此断定本次构建包含 ISA-L。
  bool has_isal = false;

  // 由基类保存上下文，供工厂在每次请求时读取开关。
  explicit CompressionPluginZlib(CephContext *cct) : CompressionPlugin(cct)
  {}

  // Compressor::create 在注册表查找返回后调用此方法，通过 cs 接收共享引用，未使用消息流 ss。
  int factory(CompressorRef *cs,
                      std::ostream *ss) override
  {
    // 开关关闭或架构不匹配时保持禁用，只有配置允许时才探测指令集。
    // x86 同时要求 PCLMUL 和 SSE4.1，AArch64 同时要求 PMULL 和 NEON，RISC-V 检查 RVV。
    bool isal = false;
#if defined(__i386__) || defined(__x86_64__)
    // other arches or lack of support result in isal = false
    if (cct->_conf->compressor_zlib_isal) {
      ceph_arch_probe();
      isal = (ceph_arch_intel_pclmul && ceph_arch_intel_sse41);
    }
#elif defined(__aarch64__)
    if (cct->_conf->compressor_zlib_isal) {
      ceph_arch_probe();
      isal = (ceph_arch_aarch64_pmull && ceph_arch_neon);
    }
#elif defined(HAVE_RISCV_RVV)
    if (cct->_conf->compressor_zlib_isal) {
      ceph_arch_probe();
      isal = ceph_arch_riscv_rvv;
    }
#endif
    // 首次请求或 ISA-L 选择改变时重建，单独改变其他加速开关不会触发这里的更新。
    if (compressor == 0 || has_isal != isal) {
      // 替换插件持有的引用，已有调用者仍可用原来的共享实例。
      compressor = std::make_shared<ZlibCompressor>(cct, isal);
      // 下次请求用新实例的选择作比较。
      has_isal = isal;
    }
    // 命中缓存和新建实例都将同一份共享所有权交给调用者。
    *cs = compressor;
    return 0;
  }
};

#endif
