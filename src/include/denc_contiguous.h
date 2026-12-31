// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_INCLUDE_DENC_CONTIGUOUS_H
#define CEPH_INCLUDE_DENC_CONTIGUOUS_H

#include <cstddef>
#include <type_traits>

#include "include/buffer.h"
#include "include/denc.h"

namespace ceph {

/* A C struct the wire format carries as its raw bytes, the way
 * WRITE_RAW_ENCODER() encodes it, wrapped so that denc can place it in a
 * contiguous append alongside its neighbours. */
// 仅包装协议已规定按对象表示发送的结构，例如旧版文件布局。
template<typename T>
struct raw_bytes_t {
  // 借用原对象，两遍遍历结束前都必须有效。
  const T& v;
};

// 为本次编码选取原样复制路径，不生成结构副本。
template<typename T>
raw_bytes_t<T> raw_bytes(const T& v)
{
  // 可平凡复制只保证能复制对象表示，字段字节序和填充仍须符合协议。
  static_assert(std::is_trivially_copyable_v<T>);
  return raw_bytes_t<T>{v};
}

} // namespace ceph

// 为原始结构提供估长和写出入口，此特化没有解码方法。
template<typename T>
struct denc_traits<ceph::raw_bytes_t<T>> {
  // 允许通用分派选择这个包装类型。
  static constexpr bool supported = true;
  // 写出的字节不随对端特性位变化。
  static constexpr bool featured = false;
  // 同一类型的对象表示大小固定。
  static constexpr bool bounded = true;
  // 标记无需连续输入，此标志不提供反向解析实现。
  static constexpr bool need_contiguous = false;
  // 将结构本身的字节数计入总量，不附加长度前缀。
  static void bound_encode(const ceph::raw_bytes_t<T>&, size_t& p) {
    p += sizeof(T);
  }
  // 将原对象的完整表示复制到当前写入位置。
  static void encode(const ceph::raw_bytes_t<T>& o,
                     ceph::buffer::list::contiguous_appender& p) {
    p.append(reinterpret_cast<const char*>(&o.v), sizeof(T));
  }
};

namespace ceph {

/* Append several values back to back, bounds-checking the buffer once rather
 * than once per value.  Each is encoded exactly as encode() would encode it
 * on its own.  This is encode(std::tuple{...}) without the tuple, which would
 * copy every string, map and vector it holds.
 *
 * Meant for hot paths such as CInode::encode_inodestat(), where a bufferlist
 * append of a few bytes costs about as much as encoding the field did. */
// 按实参顺序连续编码一组字段，接收端仍须按相同顺序逐项读取。
template<typename... Ts>
void encode_contiguous(ceph::buffer::list& bl, const Ts&... vs)
{
  // 从零累计本组所需空间，与目标链之前已有的长度无关。
  size_t len = 0;
  // 第一遍只估算上界，两遍之间不能让字段增长到超过预留量。
  (denc(vs, len), ...);
  // 共用一次尾部预留，写入器析构时才结算最后一段实际写入量。
  auto app = bl.get_contiguous_appender(len);
  // 第二遍按同一顺序写出，参数包本身不产生元素个数或分隔符。
  (denc(vs, app), ...);
}

} // namespace ceph

#endif
