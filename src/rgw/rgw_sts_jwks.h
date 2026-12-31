// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#pragma once

#include <optional>
#include <span>
#include <string>
#include <vector>
#include "common/ceph_json.h"

namespace rgw::auth::sts::detail {

// Returned keys are owned by the parsed JWKS and must not outlive it.
// Keep the all-key fallback when the token has no kid or no key matches.
// 为后续验签挑选候选项，返回指针借用调用者持有的密钥集。
inline std::vector<const ceph_json::value*> select_jwks_keys(
    std::span<const ceph_json::value> keys, const std::optional<std::string>& token_kid)
{
  // 完整列表保留输入顺序，用于无法缩小范围的情形。
  std::vector<const ceph_json::value*> all_keys;
  // 单独收集标识相同且用途允许签名的候选。
  std::vector<const ceph_json::value*> matching_keys;
  // 每个条目先进入回退列表，再判断能否优先尝试。
  for (const auto& key : keys) {
    all_keys.push_back(&key);
    // 令牌未指定标识时无需逐项匹配。
    if (!token_kid) {
      continue;
    }
    // 读取当前条目的可选标识。
    const auto kid = ceph_json::field<std::string>(key, "kid");
    // 无标识或标识不同的条目只保留在完整列表。
    if (!kid || *kid != *token_kid) {
      continue;
    }
    // 显式声明非签名用途的条目不能进入优先列表。
    if (const auto use = ceph_json::field<std::string>(key, "use");
        use && *use != "sig") {
      continue;
    }
    // 保留所有同标识候选，交给调用方逐个验证。
    matching_keys.push_back(&key);
  }
  // 有合适匹配时只返回这些候选。
  if (!matching_keys.empty()) {
    return matching_keys;
  }
  // 无匹配时返回全部条目，调用方还会检查用途和实际签名。
  return all_keys;
}

} // namespace rgw::auth::sts::detail
