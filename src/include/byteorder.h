// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include <boost/endian/conversion.hpp>

#include "int_types.h"

// 无条件反转字节次序，调用方自行判断是否需要交换。
template<typename T>
inline T swab(T val) {
  return boost::endian::endian_reverse(val);
}

// 紧凑包装固定宽度整数，使对象内的字节可直接按小端格式传输。
template<typename T>
struct ceph_le {
private:
  // 保存小端表示，参与主机上的数值运算前需转换。
  T v;
public:
  // 默认构造不主动赋值，读取前须写入有效表示。
  ceph_le() = default;
  // 显式构造接收主机序数值，避免把已转换的字节再次换序。
  explicit ceph_le(T nv)
    : v{boost::endian::native_to_little(nv)}
  {}
  // 赋值与构造采用相同转换，便于编码结束时回填长度。
  ceph_le<T>& operator=(T nv) {
    v = boost::endian::native_to_little(nv);
    return *this;
  }
  // 读取时恢复主机序，解码端可直接用结果做长度运算。
  constexpr operator T() const { return boost::endian::little_to_native(v); }
  // 两个同类型对象都已按小端保存，相等比较无需换序。
  friend inline bool operator==(ceph_le a, ceph_le b) {
    return a.v == b.v;
  }
} __attribute__ ((packed));

// 无符号八字节字段可直接承载协议中的大范围计数。
using ceph_le64 = ceph_le<__u64>;
// 四字节无符号表示也用于编码容器长度。
using ceph_le32 = ceph_le<__u32>;
// 两字节字段按自身宽度转换，避免扩大线上占用。
using ceph_le16 = ceph_le<__u16>;

// 有符号八字节字段保留原值的符号位。
using ceph_les64 = ceph_le<__s64>;
// 有符号四字节字段读回时仍按有符号类型解释。
using ceph_les32 = ceph_le<__s32>;
// 有符号两字节表示与同宽无符号字段分开声明。
using ceph_les16 = ceph_le<__s16>;

// 通过赋值转换主机序的有符号八字节初值。
inline ceph_les64 init_les64(__s64 x) {
  ceph_les64 v;
  v = x;
  return v;
}
// 返回可直接嵌入紧凑结构的四字节小端值。
inline ceph_les32 init_les32(__s32 x) {
  ceph_les32 v;
  v = x;
  return v;
}
// 将两字节有符号初值写入包装对象后按值返回。
inline ceph_les16 init_les16(__s16 x) {
  ceph_les16 v;
  v = x;
  return v;
}
