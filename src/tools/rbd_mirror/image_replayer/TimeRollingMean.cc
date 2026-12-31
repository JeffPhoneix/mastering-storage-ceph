// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_replayer/TimeRollingMean.h"
#include "common/Clock.h"

namespace rbd {
namespace mirror {
namespace image_replayer {

// 由新输入触发结算，先补齐过去的整秒，再累计本次增量。
void TimeRollingMean::operator()(uint32_t value) {
  // 一次调用只取一次时间，补零期间沿用同一秒边界。
  auto time = ceph_clock_now();
  // 首次输入只确定起始秒，之前的空闲时间不计入窗口。
  if (m_last_time.is_zero()) {
    m_last_time = time;
  // 只在秒数前进时结算，同秒输入或时钟回退都会继续累加。
  } else if (m_last_time.sec() < time.sec()) {
    // 从尚未结算的那一秒开始，当前秒留给本次输入。
    auto sec = m_last_time.sec();
    // 每跨过一秒就提交一个样本，长时间无输入也逐秒推进。
    while (sec++ < time.sec()) {
      // 第一轮送入旧秒总量，后续各轮为空闲秒送入零。
      m_rolling_mean(m_sum);
      m_sum = 0;
    }

    // 下次跨秒从本次所在秒开始结算，避免重复填补空档。
    m_last_time = time;
  }

  // 本次增量留在未结算的总量中，不影响刚刚送入窗口的样本。
  m_sum += value;
}

// 读取窗口不会取时或补零，尚未结算的当前秒也不参与均值。
double TimeRollingMean::get_average() const {
  return boost::accumulators::rolling_mean(m_rolling_mean);
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd
