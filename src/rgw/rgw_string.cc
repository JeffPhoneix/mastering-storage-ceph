// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_string.h"
#include <fnmatch.h>

// 按调用方给出的大小写规则匹配完整字符串，供资源名和策略条件复用。
bool match_wildcards(const std::string& pattern, const std::string& input,
                     uint32_t flags)
{
  // 只提取 RGW 定义的忽略大小写位，其他位不直接传给系统接口。
  bool case_insensive = flags & MATCH_CASE_INSENSITIVE;
  uint32_t  flag = 0;

  // 例如 ARN 区域匹配启用折叠，资源部分默认保留大小写。
  if (case_insensive) {
    flag = FNM_CASEFOLD;
  }

  // 仅零返回值代表匹配，未启用路径分隔限制，星号也能跨过斜杠。
  if (fnmatch(pattern.data(), input.data(), flag) == 0) {
    return true;
  } else {
    // 不匹配与其他非零结果统一返回假。
    return false;
  }
}
