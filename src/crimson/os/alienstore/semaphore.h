// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <semaphore.h>
#include <ctime>
#include <cerrno>
#include <exception>
#include <chrono>

namespace crimson {

// an implementation of std::counting_semaphore<> in C++17 using the POSIX
// semaphore.
//
// LeastMaxValue is ignored, as we don't have different backends optimized
// for different LeastMaxValues
// 工作线程靠许可数等待可取任务，模板参数不限制实际可累计的许可数。
template<unsigned LeastMaxValue = 64>
class counting_semaphore {
  // 相对等待使用系统时钟，以匹配 sem_timedwait 的绝对时间基准。
  using clock_t = std::chrono::system_clock;
public:
  // 初值表示无需等待即可取得的许可数，空队列从零开始。
  explicit counting_semaphore(unsigned count) noexcept {
    // 第二个参数为零，信号量只在线程所属进程内共享。
    sem_init(&sem, 0, count);
  }

  // 禁止复制底层信号量，避免多个包装对象分别销毁同一等待状态。
  counting_semaphore(const counting_semaphore&) = delete;
  counting_semaphore& operator=(const counting_semaphore&) = delete;

  // 销毁前须让等待线程退出，线程池在析构体中先逐个等待线程结束。
  ~counting_semaphore() {
    sem_destroy(&sem);
  }

  // 阻塞到取得一个许可，调用方不能在反应器上用它等待任务。
  void acquire() noexcept {
    for (;;) {
      // 许可不足时挂起当前线程，成功才扣减计数。
      int err = sem_wait(&sem);
      if (err != 0) {
        // 信号中断没有取得许可，继续等待同一个请求。
        if (errno == EINTR) {
          continue;
        } else {
          // 其他错误无法通过这个无返回值接口报告，直接终止进程。
          std::terminate();
        }
      } else {
        // 一次成功就结束，避免额外消耗下一个任务的许可。
        break;
      }
    }
  }

  // 默认发布一个许可，队列停止时也用它唤醒空闲线程。
  void release(unsigned update = 1) {
    // 每轮只增加一次计数，传零时不唤醒任何线程。
    for (; update != 0; --update) {
      int err = sem_post(&sem);
      // 发布失败会使计数与任务数失配，不能当作正常入队继续。
      if (err != 0) {
        std::terminate();
      }
    }
  }

  // 截止时刻须与系统实时时钟同源，这里没有转换不同时钟的纪元。
  template<typename Clock, typename Duration>
  bool try_acquire_until(const std::chrono::time_point<Clock, Duration>& abs_time) noexcept {
    // 先取自纪元起的整秒，再把不足一秒的余量换成纳秒。
    auto s = std::chrono::time_point_cast<std::chrono::seconds>(abs_time);
    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(abs_time - s);
    // 按 POSIX 要求把秒和秒内纳秒分别写入绝对截止时间。
    struct timespec ts = {
      static_cast<std::time_t>(s.time_since_epoch().count()),
      static_cast<long>(ns.count())
    };
    for (;;) {
      // 每次重试沿用原截止时间，避免信号反复延长空队列等待。
      if (int err = sem_timedwait(&sem, &ts); err) {
        // 只有被信号打断才重试。
        if (errno == EINTR) {
          continue;
        } else if (errno == ETIMEDOUT || errno == EINVAL) {
          // 超时或时间参数无效都视为未取得许可，调用方不能据此弹出任务。
          return false;
        } else {
          // 未约定的等待错误直接终止，避免把信号量故障当作队列空闲。
          std::terminate();
        }
      } else {
        break;
      }
    }
    // 只有成功扣减许可才能进入队列的取任务分支。
    return true;
  }

  // 以当前系统时间为起点，把本轮相对等待时长换成绝对期限。
  template<typename Rep, typename Period>
  bool try_acquire_for(const std::chrono::duration<Rep, Period>& rel_time) {
    return try_acquire_until(clock_t::now() + rel_time);
  }

private:
  // 每个工作队列独占一个计数器，任务指针另存在无锁队列中。
  sem_t sem;
};

}
