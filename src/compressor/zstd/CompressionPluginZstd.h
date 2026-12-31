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

#ifndef CEPH_COMPRESSION_PLUGIN_ZSTD_H
#define CEPH_COMPRESSION_PLUGIN_ZSTD_H

// -----------------------------------------------------------------------------
#include "ceph_ver.h"
#include "compressor/CompressionPlugin.h"
#include "ZstdCompressor.h"
// -----------------------------------------------------------------------------

// 插件缓存可共享的压缩器接口，每次编解码使用的流状态由接口在调用内创建。
class CompressionPluginZstd : public ceph::CompressionPlugin {

public:

  // 由插件基类保留上下文，等首次请求压缩器时再传给实现。
  explicit CompressionPluginZstd(CephContext* cct) : CompressionPlugin(cct)
  {}

  // 通过调用方提供的 cs 交回共享引用，正常返回零且不向 ss 写入消息。
  int factory(CompressorRef *cs,
                      std::ostream *ss) override
  {
    // get_with_load 返回时已释放注册表锁，此处的首次检查和赋值没有内部锁保护。
    if (compressor == 0) {
      // 只有缓存为空时才构造接口，具体压缩级别留到每次压缩时读取。
      ZstdCompressor *interface = new ZstdCompressor(cct);
      // 基类成员持有共享引用，调用方释放自己的引用后插件仍可复用此实例。
      compressor = CompressorRef(interface);
    }
    // 复制引用而保留插件中的缓存。
    *cs = compressor;
    return 0;
  }
};

#endif
