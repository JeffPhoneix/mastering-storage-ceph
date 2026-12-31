// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_TIME_ROLLING_MEAN_H
#define RBD_MIRROR_IMAGE_REPLAYER_TIME_ROLLING_MEAN_H

#include "include/utime.h"
#include <boost/accumulators/accumulators.hpp>
#include <boost/accumulators/statistics/stats.hpp>
#include <boost/accumulators/statistics/rolling_mean.hpp>

namespace rbd {
namespace mirror {
namespace image_replayer {

// 每个实例按秒汇总一种增量，调用方负责串行访问，统计值不代表已提交的复制进度。
class TimeRollingMean {
public:

  // 日志回放分别传入字节数和条目数，快照复制传入读取字节数，传零也能推进窗口。
  void operator()(uint32_t value);

  // 仅读取已结算各秒的平均值，查询方可先传零结算到上一秒。
  double get_average() const;

private:
  // 每个样本为一秒内的无符号总量，同一秒的多次调用只占一个样本。
  typedef boost::accumulators::accumulator_set<
    uint64_t, boost::accumulators::stats<
      boost::accumulators::tag::rolling_mean>> RollingMean;

  // 零值表示尚未开始计时，初始化后用秒字段标识当前累计区间。
  utime_t m_last_time;
  // 用 64 位累计当前秒的多笔增量，跨秒后才交给均值计算器。
  uint64_t m_sum = 0;

  // 最多保留最近 30 个已结算的秒样本，包含跨秒时补入的空闲秒。
  RollingMean m_rolling_mean{
    boost::accumulators::tag::rolling_window::window_size = 30};

};

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

#endif // RBD_MIRROR_IMAGE_REPLAYER_TIME_ROLLING_MEAN_H
