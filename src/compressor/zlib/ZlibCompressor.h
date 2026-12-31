// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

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

#ifndef CEPH_COMPRESSION_ZLIB_H
#define CEPH_COMPRESSION_ZLIB_H

#include "common/config.h"
#include "compressor/Compressor.h"

// 两种可选加速器分别管理自己的会话，具体类型由相应构建选项引入。
class QatAccel;
class UadkAccel;

// 多个后端共用 zlib 算法编号，解压时再按随数据保存的窗口参数选择兼容实现。
class ZlibCompressor : public Compressor {
  // 工厂根据配置和处理器能力给出的压缩选择，只有编入 ISA-L 时才参与分派。
  bool isal_enabled;
  // 借用创建插件的上下文，软件压缩每次从中读取级别和窗口参数。
  CephContext *const cct;
  // qat_enabled 和 uadk_enabled 各自记录本实例构造时是否启用并成功初始化对应后端。
  // qat_accel 和 uadk_accel 是类级静态对象，同一后端的会话资源由各实例共享。
#ifdef HAVE_QATZIP
  bool qat_enabled;
  static QatAccel qat_accel;
#endif
#ifdef HAVE_UADK
  bool uadk_enabled;
  static UadkAccel uadk_accel;
#endif

 public:
  // 固定本实例的加速选择，后续请求仍可因数据格式不同而走软件解压。
  ZlibCompressor(CephContext *cct, bool isal);

  // 向 out 追加压缩结果，调用者应传入空的可选消息并在成功时连同结果保存。
  int compress(const ceph::buffer::list &in, ceph::buffer::list &out, std::optional<int32_t> &compressor_message) override;
  // 整个输入都是压缩载荷时使用此入口，由内部迭代器从首字节开始读取。
  int decompress(const ceph::buffer::list &in, ceph::buffer::list &out, std::optional<int32_t> compressor_message) override;
  // 从 p 所在的载荷起点解压，字节数包含变体标记，失败时调用者不能假定游标和输出已回滚。
  int decompress(ceph::buffer::list::const_iterator &p, size_t compressed_len, ceph::buffer::list &out, std::optional<int32_t> compressor_message) override;
private:
  // 标准 zlib 路径把配置的窗口参数传给解压端，载荷首字节置零。
  int zlib_compress(const ceph::buffer::list &in, ceph::buffer::list &out, std::optional<int32_t> &compressor_message);
  // 可选的 ISA-L 路径写入标记 1，后接可由软件按原始 DEFLATE 格式解码的数据。
#ifdef HAVE_ISAL
  int isal_compress(const ceph::buffer::list &in, ceph::buffer::list &out, std::optional<int32_t> &compressor_message);
#endif
 };


#endif
