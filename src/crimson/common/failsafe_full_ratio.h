// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/common/config_proxy.h"

namespace crimson::common {

/**
 * osd_failsafe_full_ratio, as a fraction of the store's capacity.
 *
 * As in classic (OSDService::get_failsafe_full_ratio()), a value above 1 is
 * taken as a percentage: 97 means 0.97. The option has no maximum, so such a
 * value is accepted.
 *
 * Both the store's local full limit and the full state the OSD reports to
 * the monitor are derived from it, so that they agree.
 */
// 存储清理器与 OSD 上报路径共用同一容量比例换算。
inline double get_failsafe_full_ratio()
{
  // 从当前分片的配置快照取原值，尚未与集群满阈值比较。
  double ratio = local_conf()->osd_failsafe_full_ratio;
  // 恰好为一表示全部容量，只有超过一才按百分数换算。
  if (ratio > 1.0) {
    ratio /= 100.0;
  }
  // 这里只换算一次，不把大于百分之百的结果截到一。
  return ratio;
}

} // namespace crimson::common
