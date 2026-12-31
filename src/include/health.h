// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <ostream>
#include <string>

#include "include/encoding.h"

// health_status_t
// HealthMonitor 从健康值开始，对未静默的检查取较小值，枚举编号也用于线上编码。
enum health_status_t {
  // 错误的数值最小，一旦选中就不会被警告覆盖。
  HEALTH_ERR = 0,
  // 有警告且没有更严重的检查结果时保留此级别。
  HEALTH_WARN = 1,
  // 没有参与汇总的异常时保持健康。
  HEALTH_OK = 2,
};

// 向已有缓冲链追加一个字节，避免依赖编译器选择的枚举宽度。
inline void encode(health_status_t hs, ceph::buffer::list& bl) {
  using ceph::encode;
  // 先缩窄再调用整数重载，和下方直接编码路径保持一致。
  uint8_t v = hs;
  encode(v, bl);
}
// 从当前迭代位置读取严重级别，后续字段沿用推进后的游标。
inline void decode(health_status_t& hs, ceph::buffer::list::const_iterator& p) {
  using ceph::decode;
  uint8_t v;
  // 先读入临时值，读取失败时尚未改写调用方的状态。
  decode(v, p);
  // 直接转为枚举，这里没有对未知编号做范围检查。
  hs = health_status_t(v);
}
// health_check_t 通过此特化把严重级别嵌入检查记录。
template<>
struct denc_traits<health_status_t> {
  // 允许通用分派选择直接编码。
  static constexpr bool supported = true;
  // 各特性组合共用同一字节布局。
  static constexpr bool featured = false;
  // 编码长度有固定上界。
  static constexpr bool bounded = true;
  // 分段输入也有对应读法，无需先合并整条链。
  static constexpr bool need_contiguous = false;
  // 通用 denc 传入枚举时会经 ptr(unsigned) 构造临时缓冲区，枚举值决定临时长度。
  // 这里只给线上字段预留一字节，不读取临时缓冲区。
  static void bound_encode(const ceph::buffer::ptr& v, size_t& p, uint64_t f=0) {
    p++;
  }
  // 连续写入器沿用普通编码的无符号字节表示。
  static void encode(const health_status_t& v,
		     ceph::buffer::list::contiguous_appender& p,
		     uint64_t f=0) {
    ::denc((uint8_t)v, p);
  }
  // 从单块内存解出一个字节后才更新枚举。
  static void decode(health_status_t& v, ceph::buffer::ptr::const_iterator& p,
		     uint64_t f=0) {
    uint8_t tmp;
    ::denc(tmp, p);
    v = health_status_t(tmp);
  }
  // 跨缓冲链读取时也只消费当前字段，后面的摘要由外层继续解码。
  static void decode(health_status_t& v, ceph::buffer::list::const_iterator& p,
		     uint64_t f=0) {
    uint8_t tmp;
    ::denc(tmp, p);
    v = health_status_t(tmp);
  }
};

inline std::ostream& operator<<(std::ostream &oss, const health_status_t status) {
  switch (status) {
    case HEALTH_ERR:
      oss << "HEALTH_ERR";
      break;
    case HEALTH_WARN:
      oss << "HEALTH_WARN";
      break;
    case HEALTH_OK:
      oss << "HEALTH_OK";
      break;
  }
  return oss;
}

inline const char *short_health_string(const health_status_t status) {
  switch (status) {
  case HEALTH_ERR:
    return "ERR";
  case HEALTH_WARN:
    return "WRN";
  case HEALTH_OK:
    return "OK";
  default:
    return "???";
  }
}
