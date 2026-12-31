// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_LZ4COMPRESSOR_H
#define CEPH_LZ4COMPRESSOR_H

#include <optional>
#include <lz4.h>

#include "compressor/Compressor.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "common/config.h"

// 加速器只在条件编译的静态成员声明中使用，完整定义留给实现文件。
class QatAccel;

// 以同一算法标识提供整表和指定字节范围两种解压入口。
class LZ4Compressor : public Compressor {
  // 启用 QATzip 编译支持时，qat_enabled 记录本实例的选择，静态 qat_accel 由各实例共享。
#ifdef HAVE_QATZIP
  bool qat_enabled;
  static QatAccel qat_accel;
#endif

 public:
  // 构造时决定是否尝试加速，后续请求沿用该选择。
  explicit LZ4Compressor(CephContext* cct);

  // 将压缩结果追加到 dst，软件路径不改写 compressor_message，失败时可能已追加部分头部。
  int compress(const ceph::buffer::list &src,
               ceph::buffer::list &dst,
               std::optional<int32_t> &compressor_message) override;

  // 把整个 src 视作一份压缩记录，成功时将原文追加到 dst。
  int decompress(const ceph::buffer::list &src,
                 ceph::buffer::list &dst,
                 std::optional<int32_t> compressor_message) override;

  // 从 p 起读取含 LZ4 分段表的 compressed_len 字节，解压失败也不会回退游标。
  int decompress(ceph::buffer::list::const_iterator &p,
		 size_t compressed_len,
		 ceph::buffer::list &dst,
		 std::optional<int32_t> compressor_message) override;
};

#endif
