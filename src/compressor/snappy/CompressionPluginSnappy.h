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

#ifndef CEPH_COMPRESSION_PLUGIN_SNAPPY_H
#define CEPH_COMPRESSION_PLUGIN_SNAPPY_H

// -----------------------------------------------------------------------------
#include "compressor/CompressionPlugin.h"
#include "SnappyCompressor.h"
// -----------------------------------------------------------------------------

// 每个已注册的 Snappy 插件通过基类的 compressor 保存共享实例。
class CompressionPluginSnappy : public ceph::CompressionPlugin {

public:

  // 将加载插件的上下文交给基类，供工厂稍后取用。
  explicit CompressionPluginSnappy(CephContext* cct) : CompressionPlugin(cct)
  {}

  // Compressor::create 提供有效的输出地址，本实现无需向 ss 写入诊断信息。
  int factory(CompressorRef *cs,
                      std::ostream *ss) override
  {
    // get_with_load 返回后注册表锁已释放，这里的首次检查与创建没有额外加锁。
    if (compressor == 0) {
      // 仅在缓存为空时构造实例，各次编解码的游标和缓冲区由调用各自持有。
      SnappyCompressor *interface = new SnappyCompressor(cct);
      // 由共享指针接管新实例，后续请求可复用同一个控制块。
      compressor = CompressorRef(interface);
    }
    // 复制引用后调用方可独立持有压缩器，返回零表示工厂已交付实例。
    *cs = compressor;
    return 0;
  }
};

#endif
