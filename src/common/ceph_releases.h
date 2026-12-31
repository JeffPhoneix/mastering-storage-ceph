// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>
#include <iosfwd>
#include <string_view>

#include "common/ceph_strings.h"

// the C++ version of CEPH_RELEASE_* defined by include/rados.h
// 发行版以单字节编号与协议常量对应，后续枚举按发布顺序递增。
enum class ceph_release_t : std::uint8_t {
  // 零表示尚未确定版本，名称解析失败也返回此值。
  unknown = 0,
  argonaut,
  bobtail,
  cuttlefish,
  dumpling,
  emperor,
  firefly,
  giant,
  hammer,
  infernalis,
  jewel,
  kraken,
  luminous,
  mimic,
  nautilus,
  octopus,
  pacific,
  quincy,
  reef,
  squid,
  tentacle,
  umbrella,
  vampire,
  // 上界哨兵用于反向枚举，不代表可选的发行版。
  max,
};

// 输出协议编号对应的发行版名。
std::ostream& operator<<(std::ostream& os, const ceph_release_t r);

// 逻辑取反同时识别未知版本和历史负值编码。
inline bool operator!(ceph_release_t& r) {
  return (r < ceph_release_t::unknown ||
          r == ceph_release_t::unknown);
}

// 原地回退一个编号，调用方负责避免越过下界。
inline ceph_release_t& operator--(ceph_release_t& r) {
  r = static_cast<ceph_release_t>(static_cast<uint8_t>(r) - 1);
  return r;
}

// 原地前进一个编号，枚举上界由调用方检查。
inline ceph_release_t& operator++(ceph_release_t& r) {
  r = static_cast<ceph_release_t>(static_cast<uint8_t>(r) + 1);
  return r;
}

// 比较时先按有符号字节识别历史无效值。
inline bool operator<(ceph_release_t lhs, ceph_release_t rhs) {
  // we used to use -1 for invalid release
  // 左侧为负编码便直接成立，即使右侧也是同一无效值。
  if (static_cast<int8_t>(lhs) < 0) {
    return true;
  // 有效编号不会小于右侧的负编码。
  } else if (static_cast<int8_t>(rhs) < 0) {
    return false;
  }
  // 两侧都在正常范围时按发布先后比较。
  return static_cast<uint8_t>(lhs) < static_cast<uint8_t>(rhs);
}

// 大于比较也把负编码置于正常版本之前。
inline bool operator>(ceph_release_t lhs, ceph_release_t rhs) {
  // we used to use -1 for invalid release
  // 无效左值不会被判定为更新版本。
  if (static_cast<int8_t>(lhs) < 0) {
    return false;
  // 正常版本比无效右值新。
  } else if (static_cast<int8_t>(rhs) < 0) {
    return true;
  }
  // 其余情况直接比较无符号编号。
  return static_cast<uint8_t>(lhs) > static_cast<uint8_t>(rhs);
}

// 最低版本检查沿用小于运算的兼容规则。
inline bool operator>=(ceph_release_t lhs, ceph_release_t rhs) {
  return !(lhs < rhs);
}

// 检查记录版本到当前构建的升级跨度，拒绝时将来源字段和中间版本写入错误流。
bool can_upgrade_from(ceph_release_t from_release,
		      std::string_view from_release_name,
		      std::ostream& err);

// 按完整发行版名查找编号，不能匹配时返回未知值。
ceph_release_t ceph_release_from_name(std::string_view sv);
// 获取当前二进制构建时指定的发行版。
ceph_release_t ceph_release();
// 返回服务端准入所需的特性掩码，未映射版本返回零。
/// The SERVER_* feature of release r, which every OSD and Monitor of r or a
/// later release has; 0 before kraken.
std::uint64_t ceph_release_server_feature(ceph_release_t r);

// 返回指向静态版本名的视图，无需调用方释放。
inline std::string_view to_string(ceph_release_t r) {
  return ceph_release_name(static_cast<int>(r));
}
// 按调用方需要的整数宽度取出协议编号。
template<typename IntType> IntType to_integer(ceph_release_t r) {
  return static_cast<IntType>(r);
}
