// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include "common/ceph_mutex.h"
#include "common/ceph_time.h"

#ifdef CEPH_DEBUG_MUTEX
#include <thread> // for std::this_thread::get_id()
#endif

#include <atomic>
#include <cstdint>
#include <string>

namespace ceph {
// 按取得内部锁后领取的票号依次放行。
/// a FIFO mutex
class fair_mutex {
public:
  /// cumulative wait/hold accounting; only advances while tracking is enabled
  struct stats {
    uint64_t acquisitions = 0;
    /// total time spent blocked in lock(), in nanoseconds
    uint64_t wait_ns = 0;
    /// total time the mutex was held, in nanoseconds
    uint64_t held_ns = 0;
  };

  // 名称交给保护票号的内部互斥锁。
  fair_mutex(const std::string& name)
    : mutex{ceph::make_mutex(name)}
  {}
  // 销毁前调用者须确保不再有等待者或持票者。
  ~fair_mutex() = default;
  // 复制会分离票号与等待队列，因此禁止复制及赋值。
  fair_mutex(const fair_mutex&) = delete;
  fair_mutex& operator=(const fair_mutex&) = delete;

  // 领取唯一票号，轮到该票后才把逻辑锁交给调用者。
  void lock()
  {
    const bool track = track_stats.load(std::memory_order_relaxed);
    const auto start = track ? mono_clock::now() : mono_clock::zero();
    // 内部锁只串行分票和交接，不贯穿外层业务临界区。
    std::unique_lock lock(mutex);
    // 在同一临界区发票并推进下次可用号码。
    const unsigned my_id = next_id++;
    // 等待时释放内部锁，广播或虚假唤醒后都要核对本票。
    cond.wait(lock, [&] {
      return my_id == unblock_id;
    });
    // 只有当前获准的票才能登记持有者。
    _set_locked_by();
    _account_acquired(track, start);
  }

  // 先取得内部锁检查排队状态，不等待外层票号轮转。
  bool try_lock()
  {
    const bool track = track_stats.load(std::memory_order_relaxed);
    std::lock_guard lock(mutex);
    // 有持票者或待交接的票就失败，不能越过队首。
    if (is_locked()) {
      return false;
    }
    // 两个号码相等才直接占用当前票，失败路径不消耗号码。
    ++next_id;
    _set_locked_by();
    /* an uncontended acquisition, so there is no wait to account for */
    _account_acquired(track, mono_clock::zero());
    return true;
  }

  // 在内部锁下把通行资格交给下一张票。
  void unlock()
  {
    std::lock_guard lock(mutex);
    if (!mono_clock::is_zero(locked_at)) {
      held_ns.fetch_add((mono_clock::now() - locked_at).count(),
                        std::memory_order_relaxed);
      locked_at = mono_clock::zero();
    }
    // 推进放行号后撤销旧持有者的调试记录。
    ++unblock_id;
    _reset_locked_by();
    // 唤醒任意一个可能选错票号，因此广播后按票号筛选。
    cond.notify_all();
  }

  // 两个号码不等表示仍有未归还的票，调用本身不取得内部锁。
  bool is_locked() const
  {
    return next_id != unblock_id;
  }

  /**
   * Enable or disable wait/hold time accounting.
   *
   * Disabled by default: when disabled lock() does not read the clock at
   * all, so the only cost is a relaxed load of a bool. Enabling it costs
   * three clock reads and three relaxed increments per acquisition, which is
   * why it is opt-in -- see mds_enable_phase_tracker, the one caller that
   * turns it on.
   */
  void set_track_stats(bool b) {
    track_stats.store(b, std::memory_order_relaxed);
  }
  bool get_track_stats() const {
    return track_stats.load(std::memory_order_relaxed);
  }

  /// a snapshot of the counters; safe to call without holding the mutex
  stats get_stats() const {
    stats s;
    s.acquisitions = acquisitions.load(std::memory_order_relaxed);
    s.wait_ns = wait_ns.load(std::memory_order_relaxed);
    s.held_ns = held_ns.load(std::memory_order_relaxed);
    return s;
  }

// 调试构建按线程身份核对持有者，普通构建省略登记和清除。
#ifdef CEPH_DEBUG_MUTEX
  bool is_locked_by_me() const {
    return is_locked() && locked_by == std::this_thread::get_id();
  }
private:
  void _set_locked_by() {
    locked_by = std::this_thread::get_id();
  }
  void _reset_locked_by() {
    locked_by = {};
  }
#else
  void _set_locked_by() {}
  void _reset_locked_by() {}
#endif

private:
  /* called with `mutex` held, right after the mutex was acquired. `start` is
   * when the caller began waiting, or zero if it never did. */
  void _account_acquired(bool track, const mono_time& start) {
    if (!track) {
      return;
    }
    const auto now = mono_clock::now();
    if (!mono_clock::is_zero(start)) {
      wait_ns.fetch_add((now - start).count(), std::memory_order_relaxed);
    }
    acquisitions.fetch_add(1, std::memory_order_relaxed);
    locked_at = now;
  }

  // 下一次成功领票使用的号码，由内部锁保护。
  unsigned next_id = 0;
  // 当前允许进入的票号，仅在归还时推进。
  unsigned unblock_id = 0;
  // 所有未轮到的票共用此等待队列。
  ceph::condition_variable cond;
  // 串行分票、检查放行条件和解锁交接。
  ceph::mutex mutex;
  std::atomic<bool> track_stats = false;
  /* `locked_at` is only ever read or written with `mutex` held; it is left at
   * zero when tracking is off, which is also how unlock() knows whether the
   * current acquisition was accounted for. */
  mono_time locked_at = mono_clock::zero();
  std::atomic<uint64_t> acquisitions = 0;
  std::atomic<uint64_t> wait_ns = 0;
  std::atomic<uint64_t> held_ns = 0;
#ifdef CEPH_DEBUG_MUTEX
  std::thread::id locked_by = {};
#endif
};
} // namespace ceph
