// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/* N.B., this header defines fundamental serialized types.  Do not
 * include files which can only be compiled in radosgw or OSD
 * contexts (e.g., rgw_sal.h, rgw_common.h) */

#pragma once

#include <string>
#include <boost/container/flat_set.hpp>

// 站点声明自身能力，站点组另存实际启用的子集。
namespace rgw::zone_features {

// zone feature names
// 标识多站点环境下的桶索引重分片能力。
inline constexpr std::string_view resharding = "resharding";
// 标识同时使用压缩和加密的能力。
inline constexpr std::string_view compress_encrypted = "compress-encrypted";
// 标识新版通知机制，迁移前还要检查各组是否启用。
inline constexpr std::string_view notification_v2 = "notification_v2";

// static list of features supported by this release
// 用于判断当前程序能否识别配置中的能力名。
inline constexpr std::initializer_list<std::string_view> supported = {
    resharding,
    compress_encrypted,
    notification_v2,
};

// 在编译期清单中逐项精确匹配，名称区分大小写。
inline constexpr bool supports(std::string_view feature) {
  for (auto i : supported) {
    // 匹配任一项即可确认本版本支持。
    if (feature.compare(i) == 0) {
      return true;
    }
  }
  // 未知名称不能由当前版本确认支持。
  return false;
}

// static list of features enabled by default on new zonegroups
// 新建默认组只选这两项，压缩加密仍需显式启用。
inline constexpr std::initializer_list<std::string_view> enabled = {
    resharding,
    notification_v2,
};


// enable string_view overloads for find() contains() etc
// 让集合中的字符串与查询传入的字符串视图共用字典序。
struct feature_less : std::less<std::string_view> {
  // 声明透明比较，查询时无需为视图构造临时字符串。
  using is_transparent = std::true_type;
};

// 集合持有名称副本，按比较器排序并去重。
using set = boost::container::flat_set<std::string, feature_less>;

} // namespace rgw::zone_features
