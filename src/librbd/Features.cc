// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/algorithm/string.hpp>
#include <boost/lexical_cast/try_lexical_convert.hpp>

#include "librbd/Features.h"
#include "include/rbd/features.h"

#include <map>
#include <vector>

// 双向转换共用名称到位值的映射，遍历顺序按名称排序。
static const std::map<std::string, uint64_t> RBD_FEATURE_MAP = {
  {RBD_FEATURE_NAME_LAYERING, RBD_FEATURE_LAYERING},
  {RBD_FEATURE_NAME_STRIPINGV2, RBD_FEATURE_STRIPINGV2},
  {RBD_FEATURE_NAME_EXCLUSIVE_LOCK, RBD_FEATURE_EXCLUSIVE_LOCK},
  {RBD_FEATURE_NAME_OBJECT_MAP, RBD_FEATURE_OBJECT_MAP},
  {RBD_FEATURE_NAME_FAST_DIFF, RBD_FEATURE_FAST_DIFF},
  {RBD_FEATURE_NAME_DEEP_FLATTEN, RBD_FEATURE_DEEP_FLATTEN},
  {RBD_FEATURE_NAME_JOURNALING, RBD_FEATURE_JOURNALING},
  {RBD_FEATURE_NAME_DATA_POOL, RBD_FEATURE_DATA_POOL},
  {RBD_FEATURE_NAME_OPERATIONS, RBD_FEATURE_OPERATIONS},
  {RBD_FEATURE_NAME_MIGRATING, RBD_FEATURE_MIGRATING},
  {RBD_FEATURE_NAME_NON_PRIMARY, RBD_FEATURE_NON_PRIMARY},
  {RBD_FEATURE_NAME_DIRTY_CACHE, RBD_FEATURE_DIRTY_CACHE},
};
// 已知掩码越过当前最高位时提醒维护者检查名称表。
static_assert((RBD_FEATURE_DIRTY_CACHE << 1) > RBD_FEATURES_ALL,
	      "new RBD feature added");


namespace librbd {

// 枚举置位的已知名称，剩余位仅用于报告。
std::string rbd_features_to_string(uint64_t features,
				   std::ostream *err)
{
  std::string r;
  // 依次检查每个已登记特性，输出顺序不依赖输入位的位置。
  for (auto& i : RBD_FEATURE_MAP) {
    // 只有命中的位才贡献名称。
    if (features & i.second) {
      // 已输出过名称时才补分隔符。
      if (!r.empty()) {
      r += ",";
      }
      r += i.first;
      // 从局部掩码扣除已解释的位。
      features &= ~i.second;
    }
  }
  // 有剩余位且提供了错误流时才报告，仍返回已知部分。
  if (err && features) {
    *err << "ignoring unknown feature mask 0x"
	 << std::hex << features << std::dec;
  }
  return r;
}

// 先尝试解析整个数值，失败后按名称逐项累加。
uint64_t rbd_features_from_string(const std::string& orig_value,
				  std::ostream *err)
{
  uint64_t features = 0;
  std::string value = orig_value;
  // 在副本上去除首尾空白，保留调用方原文。
  boost::trim(value);

  // empty string means default features
  // 全空白与空串同样选择默认集合，显式数字零则保留零。
  if (!value.size()) {
    return RBD_FEATURES_DEFAULT;
  }

  // Try to parse as numeric value first
  // 只有整体转换成功才走数值掩码的两轮过滤。
  if (boost::conversion::try_lexical_convert(value, features)) {
    // drop unrecognized bits
    // 先分离当前版本无法解释的位。
    uint64_t unsupported_features = (features & ~RBD_FEATURES_ALL);
    // 未知位不影响其余已知特性。
    if (unsupported_features != 0ull) {
      features &= RBD_FEATURES_ALL;
      // 即便调用方不收警告，过滤也已生效。
      if (err) {
	*err << "ignoring unknown feature mask 0x"
             << std::hex << unsupported_features << std::dec;
      }
    }

    // 再排除由内部状态维护的两类特性位。
    uint64_t ignore_features_mask = (
      RBD_FEATURES_INTERNAL | RBD_FEATURES_MUTABLE_INTERNAL);
    uint64_t ignored_features = (features & ignore_features_mask);
    // 仅剔除实际命中的内部位，保留其余选择。
    if (ignored_features != 0ULL) {
      features &= ~ignore_features_mask;
      // 警告流单独列出被忽略的内部掩码。
      if (err) {
	*err << "ignoring feature mask 0x" << std::hex << ignored_features;
      }
    }
  } else {
    // feature name list?
    // 记录是否已有未知项，以便分隔多条警告。
    bool errors = false;
    std::vector<std::string> feature_names;
    // 按逗号分项，空项也会进入名称查找。
    boost::split(feature_names, value, boost::is_any_of(","));
    // 每项独立去空白后按名称表精确匹配。
    for (auto feature_name: feature_names) {
      boost::trim(feature_name);
      auto feature_it = RBD_FEATURE_MAP.find(feature_name);
      // 名称分支直接采用表内值，不经过数值分支的内部位过滤。
      if (feature_it != RBD_FEATURE_MAP.end()) {
	// 此处用加法，重复名称可能向高位进位，不能按去重理解。
	features += feature_it->second;
      // 未知名称仅在提供错误流时报告，后续项仍继续解析。
      } else if (err) {
	// 从第二条警告起插入分隔符。
	if (errors) {
	  *err << ", ";
	} else {
	  // 标记首条警告已经开始。
	  errors = true;
	}
	*err << "ignoring unknown feature " << feature_name;
      }
    }
  }
  // 将累积结果交给调用方，由调用方决定是否接受带警告的输入。
  return features;
}

} // namespace librbd
