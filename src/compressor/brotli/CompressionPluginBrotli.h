/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 BI SHUN KE <aionshun@livemail.tw>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

// CompressionPluginBrotli 把上下文交给插件基类，注册时还没有创建压缩器。
// factory 首次发现基类的 compressor 为空时才构造 BrotliCompressor，并用共享指针接管它。
// 注册表的查找锁在调用工厂前已经释放，这里的判空和赋值没有另行加锁。
// 命中缓存时也把共享引用复制到调用方提供的 cs，正常返回零且不向 ss 写入消息。
#ifndef CEPH_COMPRESSION_PLUGIN_BROTLI_H
#define CEPH_COMPRESSION_PLUGIN_BROTLI_H

#include "ceph_ver.h"
#include "compressor/CompressionPlugin.h"
#include "BrotliCompressor.h"

class CompressionPluginBrotli : public CompressionPlugin {
public:
  explicit CompressionPluginBrotli(CephContext *cct) : CompressionPlugin(cct)
  {}
  
  virtual int factory(CompressorRef *cs, std::ostream *ss)
  {
    if (compressor == nullptr) {
      BrotliCompressor *interface = new BrotliCompressor();
      compressor = CompressorRef(interface);
    }
    *cs = compressor;
    return 0;
  }
};

#endif
