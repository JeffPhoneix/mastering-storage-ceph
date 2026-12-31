// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "include/encoding.h"

namespace ceph { class Formatter; }

// 每个独立压缩块记录原文到压缩流的映射，供范围读取定位整块。
struct compression_block {
  // 块在原文中的起始字节偏移，用于查找覆盖请求的块。
  uint64_t old_ofs;
  // 块在压缩流中的起始字节偏移，尚未计入后续加密开销。
  uint64_t new_ofs;
  // 压缩后的字节数，与新偏移相加得到块尾的下一位置。
  uint64_t len;

  // 第一版固定按原偏移、新偏移、压缩长度编码。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(old_ofs, bl);
    encode(new_ofs, bl);
    encode(len, bl);
    ENCODE_FINISH(bl);
  }

  // 按相同顺序还原映射，范围投影还依赖外层块表有序。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(old_ofs, bl);
     decode(new_ofs, bl);
     decode(len, bl);
     DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(compression_block)

// 对象压缩属性记录解码所需的算法、原长及分块布局。
struct RGWCompressionInfo {
  // 写入实际插件的算法名，读取端据此加载解压器。
  std::string compression_type;
  // 压缩前的逻辑字节数，供恢复对象大小和计算整段读范围。
  uint64_t orig_size;
  // 插件可选的解码参数，缺省与数值零分开编码。
  std::optional<int32_t> compressor_message;
  // 按数据流顺序排列，范围查询根据原始偏移定位首尾块。
  std::vector<compression_block> blocks;

  // 默认不启用压缩，空块表尚不能作为可读取的压缩属性。
  RGWCompressionInfo() : compression_type("none"), orig_size(0) {}
  // 复制时同时保留插件参数和整张块表，副本可以独立使用。
  RGWCompressionInfo(const RGWCompressionInfo& cs_info) : compression_type(cs_info.compression_type),
                                                          orig_size(cs_info.orig_size),
							  compressor_message(cs_info.compressor_message),
                                                          blocks(cs_info.blocks) {}

  // 第二版在原长与块表之间增加可选的插件参数。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(compression_type, bl);
    encode(orig_size, bl);
    encode(compressor_message, bl);
    encode(blocks, bl);
    ENCODE_FINISH(bl);
  }

  // 先还原算法和原长，再按结构版本识别块表前的字段。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(2, bl);
     decode(compression_type, bl);
     decode(orig_size, bl);
     // 第一版没有插件参数，必须直接从当前位置读块表。
     if (struct_v >= 2) {
       decode(compressor_message, bl);
     }
     decode(blocks, bl);
     DECODE_FINISH(bl);
  } 
  void dump(Formatter *f) const;
  static std::list<RGWCompressionInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWCompressionInfo)

