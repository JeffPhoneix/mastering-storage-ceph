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

// BrotliCompressor 的构造函数把算法编号和名称交给基类，流状态只在单次调用中保存。
// compress 将各段编码成同一条流并追加到输出，保留调用方传入的附加消息。
// 整表解压从首字节开始，迭代器重载则从当前位置最多取 compressed_len 字节。
// 两种解压入口都直接追加明文，失败时调用方需自行丢弃本次已经追加的部分。
#ifndef CEPH_BROTLICOMPRESSOR_H
#define CEPH_BROTLICOMPRESSOR_H


#include "include/buffer.h"
#include "compressor/Compressor.h"

class BrotliCompressor : public Compressor 
{
  public:
  BrotliCompressor() : Compressor(COMP_ALG_BROTLI, "brotli") {}
  
  int compress(const bufferlist &in, bufferlist &out, boost::optional<int32_t> &compressor_message) override;
  int decompress(const bufferlist &in, bufferlist &out, boost::optional<int32_t> compressor_message) override;
  int decompress(bufferlist::const_iterator &p, size_t compressed_len, bufferlist &out, boost::optional<int32_t> compressor_message) override;
};

#endif //CEPH_BROTLICOMPRESSOR_H

