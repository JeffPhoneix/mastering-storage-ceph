// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cephfs_features.h"
#include "mdstypes.h"
#include "common/Formatter.h"
#include "common/StackStringStream.h"

#include <fmt/format.h>

#include <array>

// 数组下标就是会话特性位号，前五个占位项保留旧版本的编号。
static const std::array feature_names
{
  "reserved",
  "reserved",
  "reserved",
  "reserved",
  "reserved",
  "jewel",
  "kraken",
  "luminous",
  "mimic",
  "reply_encoding",
  "reclaim_client",
  "lazy_caps_wanted",
  "multi_reconnect",
  "deleg_ino",
  "metric_collect",
  "alternate_name",
  "notify_session_state",
  "op_getvxattr",
  "32bits_retry_fwd",
  "new_snaprealm_info",
  "has_owner_uidgid",
  "client_mds_auth_caps",
  "charmap",
  "blockdiff",
  "quarantine"
};
// 最大位号也占一项，新增位时必须同步扩展名称表。
static_assert(feature_names.size() == CEPHFS_FEATURE_MAX + 1);

// 返回静态表中的名称视图，调用方应先把位号限制在最大已知值以内。
std::string_view cephfs_feature_name(size_t id)
{
  // 此处仅拦截大于表长的编号，等于表长时仍会越界访问。
  if (id > feature_names.size())
    return "unknown";
  return feature_names[id];
}

// 监视器先按名称解析挂载要求，负值交给命令层尝试十进制位号。
int cephfs_feature_from_name(std::string_view name)
{
  // 多个保留位共用占位名，不能把它解析为第一个匹配的位号。
  if (name == "reserved") {
    return -1;
  }
  // 按位号顺序逐项精确匹配，版本别名只有表中登记的名称可用。
  for (size_t i = 0; i < feature_names.size(); ++i) {
    if (name == feature_names[i])
      return i;
  }
  // 未命中时保留失败标记，不能用有效的零号位代替。
  return -1;
}

std::string cephfs_stringify_features(const feature_bitset_t& features)
{
  CachedStackStringStream css;
  bool first = true;
  *css << "{";
  for (size_t i = 0; i < feature_names.size(); ++i) {
    if (!features.test(i))
      continue;
    if (!first)
      *css << ",";
    *css << i << "=" << cephfs_feature_name(i);
    first = false;
  }
  *css << "}";
  return css->str();
}

void cephfs_dump_features(ceph::Formatter *f, const feature_bitset_t& features)
{
  for (size_t i = 0; i < feature_names.size(); ++i) {
    if (!features.test(i))
      continue;
    f->dump_string(fmt::format("feature_{}", i),
		   cephfs_feature_name(i));
  }
}
