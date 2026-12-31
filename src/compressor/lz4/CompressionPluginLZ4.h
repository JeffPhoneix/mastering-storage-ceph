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

#ifndef CEPH_COMPRESSION_PLUGIN_LZ4_H
#define CEPH_COMPRESSION_PLUGIN_LZ4_H

// -----------------------------------------------------------------------------
#include "ceph_ver.h"
#include "compressor/CompressionPlugin.h"
#include "LZ4Compressor.h"
// -----------------------------------------------------------------------------

// 通过基类的 compressor 成员缓存本插件创建的 LZ4 实例。
class CompressionPluginLZ4 : public ceph::CompressionPlugin {

public:

  // 由插件基类保存上下文，供首次构造压缩器时读取配置。
  explicit CompressionPluginLZ4(CephContext* cct) : CompressionPlugin(cct)
  {}

  // 通过 cs 交回共享引用，正常返回零且无需向 ss 写入诊断信息。
  int factory(CompressorRef *cs, std::ostream *ss) override {
    // 注册表查找返回时已释放锁，此处的首次检查和赋值没有额外加锁。
    if (compressor == 0) {
      // 缓存为空时才按插件所属上下文选择压缩后端。
      LZ4Compressor *interface = new LZ4Compressor(cct);
      // 让共享指针接管实例，插件保留一份引用供后续请求复用。
      compressor = CompressorRef(interface);
    }
    // 调用方释放自己的引用时，插件仍可持有该实例。
    *cs = compressor;
    return 0;
  }
};

#endif
