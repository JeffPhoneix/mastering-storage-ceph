// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 UnitedStack <haomai@unitedstack.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
/* Copyright (c) 2011-2014 Stanford University
 *
 * Permission to use, copy, modify, and distribute this software for any
 * purpose with or without fee is hereby granted, provided that the above
 * copyright notice and this permission notice appear in all copies.
 *
 * THE SOFTWARE IS PROVIDED "AS IS" AND THE AUTHOR(S) DISCLAIM ALL WARRANTIES
 * WITH REGARD TO THIS SOFTWARE INCLUDING ALL IMPLIED WARRANTIES OF
 * MERCHANTABILITY AND FITNESS. IN NO EVENT SHALL AUTHORS BE LIABLE FOR
 * ANY SPECIAL, DIRECT, INDIRECT, OR CONSEQUENTIAL DAMAGES OR ANY DAMAGES
 * WHATSOEVER RESULTING FROM LOSS OF USE, DATA OR PROFITS, WHETHER IN AN
 * ACTION OF CONTRACT, NEGLIGENCE OR OTHER TORTIOUS ACTION, ARISING OUT OF
 * OR IN CONNECTION WITH THE USE OR PERFORMANCE OF THIS SOFTWARE.
 */

#include "debug.h"
#include "Cycles.h"

// 本机换算共用这一频率，初始化过程中也会写入中间样本。
double Cycles::cycles_per_sec = 0;

/**
 * Perform once-only overall initialization for the Cycles class, such
 * as calibrating the clock frequency.  This method must be called
 * before using the Cycles module.
 *
 * It is not initialized by default because the timing loops cause
 * general process startup times to balloon
 * (http://tracker.ceph.com/issues/15225).
 */
// 通过多轮计数差和墙上时间差校准频率，调用方需串行初始化。
void Cycles::init()
{
  // 已有非零结果时复用，避免再次忙等采样。
  if (cycles_per_sec != 0)
    return;

  // Skip initialization if rtdsc is not implemented
  // 读数为零时跳过校准，本机频率仍为零。
  if (rdtsc() == 0)
    return;

  // Compute the frequency of the fine-grained CPU timer: to do this,
  // take parallel time readings using both rdtsc and gettimeofday.
  // After 10ms have elapsed, take the ratio between these readings.

  struct timeval start_time, stop_time;
  uint64_t micros;
  double old_cycles;

  // There is one tricky aspect, which is that we could get interrupted
  // between calling gettimeofday and reading the cycle counter, in which
  // case we won't have corresponding readings.  To handle this (unlikely)
  // case, compute the overall result repeatedly, and wait until we get
  // two successive calculations that are within 0.1% of each other.
  // 首轮没有前一次有效估值，需要继续取样比较。
  old_cycles = 0;
  // 每轮重新选择一对起点，直到相邻估值足够接近。
  while (1) {
    // 起始时间读取失败时无法建立基准，直接中止进程。
    if (gettimeofday(&start_time, NULL) != 0) {
      ceph_abort_msg("couldn't read clock");
    }
    // 紧接着读取硬件起点，缩小两种时钟的采样间隔。
    uint64_t start_cycles = rdtsc();
    // 固定起点，反复获取终点直到采样跨度超过十毫秒。
    while (1) {
      // 终点时钟读取失败同样中止，不能沿用旧时间。
      if (gettimeofday(&stop_time, NULL) != 0) {
        ceph_abort_msg("couldn't read clock");
      }
      // 取对应的硬件终点，再把跨秒的时间差统一为微秒。
      uint64_t stop_cycles = rdtsc();
      micros = (stop_time.tv_usec - start_time.tv_usec) +
          (stop_time.tv_sec - start_time.tv_sec)*1000000;
      // 只有严格超过一万微秒才使用这次计数差。
      if (micros > 10000) {
        // 先取本轮刻度增量，再按每秒一百万微秒折算频率。
        cycles_per_sec = static_cast<double>(stop_cycles - start_cycles);
        cycles_per_sec = 1000000.0*cycles_per_sec/ static_cast<double>(micros);
        break;
      }
    }
    // 容差取本轮估值的千分之一。
    double delta = cycles_per_sec/1000.0;
    // 前一次估值严格落入容差区间才保留本轮结果退出。
    if ((old_cycles > (cycles_per_sec - delta)) &&
        (old_cycles < (cycles_per_sec + delta))) {
      return;
    }
    // 本轮不满足收敛条件，留作下一轮比较基准。
    old_cycles = cycles_per_sec;
  }
}

/**
 * Return the number of CPU cycles per second.
 */
// 向调用者返回当前频率，包括未校准时的零值。
double Cycles::per_second()
{
  return get_cycles_per_sec();
}

/**
 * Given an elapsed time measured in cycles, return a floating-point number
 * giving the corresponding time in seconds.
 * \param cycles
 *      Difference between the results of two calls to rdtsc.
 * \param cycles_per_sec
 *      Optional parameter to specify the frequency of the counter that #cycles
 *      was taken from. Useful when converting a remote machine's tick counter
 *      to seconds. The default value of 0 will use the local processor's
 *      computed counter frequency.
 * \return
 *      The time in seconds corresponding to cycles.
 */
// 把两次读数之差除以对应计数器的频率得到秒数。
double Cycles::to_seconds(uint64_t cycles, double cycles_per_sec)
{
  // 未显式提供频率时要求本机已经校准，否则分母为零。
  if (cycles_per_sec == 0)
    cycles_per_sec = get_cycles_per_sec();
  return static_cast<double>(cycles)/cycles_per_sec;
}

/**
 * Given a time in seconds, return the number of cycles that it
 * corresponds to.
 * \param seconds
 *      Time in seconds.
 * \param cycles_per_sec
 *      Optional parameter to specify the frequency of the counter that #cycles
 *      was taken from. Useful when converting a remote machine's tick counter
 *      to seconds. The default value of 0 will use the local processor's
 *      computed counter frequency.
 * \return
 *      The approximate number of cycles corresponding to #seconds.
 */
// 将非负秒数按频率换算到最接近的整数刻度。
uint64_t Cycles::from_seconds(double seconds, double cycles_per_sec)
{
  // 零参数选择本机计数器的频率。
  if (cycles_per_sec == 0)
    cycles_per_sec = get_cycles_per_sec();
  return (uint64_t) (seconds*cycles_per_sec + 0.5);
}

/**
 * Given an elapsed time measured in cycles, return an integer
 * giving the corresponding time in microseconds. Note: to_seconds()
 * is faster than this method.
 * \param cycles
 *      Difference between the results of two calls to rdtsc.
 * \param cycles_per_sec
 *      Optional parameter to specify the frequency of the counter that #cycles
 *      was taken from. Useful when converting a remote machine's tick counter
 *      to seconds. The default value of 0 will use the local processor's
 *      computed counter frequency.
 * \return
 *      The time in microseconds corresponding to cycles (rounded).
 */
// 供 RDMA 轮询比较空闲微秒数，整数除法会舍去不足一微秒的余数。
uint64_t Cycles::to_microseconds(uint64_t cycles, double cycles_per_sec)
{
  // 沿用纳秒换算的舍入规则，再按一千纳秒折成一微秒。
  return to_nanoseconds(cycles, cycles_per_sec) / 1000;
}

/**
 * Given an elapsed time measured in cycles, return an integer
 * giving the corresponding time in nanoseconds. Note: to_seconds()
 * is faster than this method.
 * \param cycles
 *      Difference between the results of two calls to rdtsc.
 * \param cycles_per_sec
 *      Optional parameter to specify the frequency of the counter that #cycles
 *      was taken from. Useful when converting a remote machine's tick counter
 *      to seconds. The default value of 0 will use the local processor's
 *      computed counter frequency.
 * \return
 *      The time in nanoseconds corresponding to cycles (rounded).
 */
// 把计数差按每秒十亿纳秒折算并取整。
uint64_t Cycles::to_nanoseconds(uint64_t cycles, double cycles_per_sec)
{
  // 显式频率优先，否则使用已校准的本机值作为除数。
  if (cycles_per_sec == 0)
    cycles_per_sec = get_cycles_per_sec();
  return (uint64_t) (1e09*static_cast<double>(cycles)/cycles_per_sec + 0.5);
}

/**
 * Given a number of nanoseconds, return an approximate number of
 * cycles for an equivalent time length.
 * \param ns
 *      Number of nanoseconds.
 * \param cycles_per_sec
 *      Optional parameter to specify the frequency of the counter that #cycles
 *      was taken from. Useful when converting a remote machine's tick counter
 *      to seconds. The default value of 0 will use the local processor's
 *      computed counter frequency.
 * \return
 *      The approximate number of cycles for the same time length.
 */
// 将纳秒时长换成整数刻度，供计算忙等终点。
uint64_t
Cycles::from_nanoseconds(uint64_t ns, double cycles_per_sec)
{
  // 未传入频率时按本机每秒刻度数换算。
  if (cycles_per_sec == 0)
    cycles_per_sec = get_cycles_per_sec();
  return (uint64_t) (static_cast<double>(ns)*cycles_per_sec/1e09 + 0.5);
}

/**
 * Busy wait for a given number of microseconds.
 * Callers should use this method in most reasonable cases as opposed to
 * usleep for accurate measurements. Calling usleep may put the the processor
 * in a low power mode/sleep state which reduces the clock frequency.
 * So, each time the process/thread wakes up from usleep, it takes some time
 * to ramp up to maximum frequency. Thus meausrements often incur higher
 * latencies.
 * \param us
 *      Number of microseconds.
 */
// 以硬件计数达到目标值作为忙等结束条件。
void
Cycles::sleep(uint64_t us)
{
  // 把微秒乘一千转为纳秒，换算后加到当前读数上。
  uint64_t stop = Cycles::rdtsc() + Cycles::from_nanoseconds(1000*us);
  // 持续轮询直到达到终点，期间没有主动让出线程。
  while (Cycles::rdtsc() < stop);
}
