// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <mutex>
#include <condition_variable>

#include <boost/intrusive/set.hpp>

#include "common/ceph_time.h"

namespace ceph::common {

/**
 * intrusive_timer
 *
 * SafeTimer (common/Timer.h) isn't well suited to usage in high
 * usage pathways for a few reasons:
 * - Usage generally requires allocation of a fresh context for each
 *   scheduled operation.  One could override Context::complete to avoid
 *   destroying the instance, but actually reusing the instance is tricky
 *   as SafeTimer doesn't guarrantee cancelation if safe_callbacks is false.
 * - SafeTimer only guarrantees cancelation if safe_timer is true, which
 *   it generally won't be if the user needs to call into SafeTimer while
 *   holding locks taken by callbacks.
 *
 * This implementation allows the user to repeatedly schedule and cancel
 * an object inheriting from the callback_t interface below while
 * guarranteeing cancelation provided that the user holds the lock
 * associated with a particular callback while calling into intrusive_timer.
 */
// 回调自带树节点，靠业务锁与代次判定摘链后的旧任务能否执行。
class intrusive_timer {
  // 使用粗粒度墙钟，到期判断可能受系统校时影响。
  using clock_t = ceph::coarse_real_clock;

public:
  /**
   * callback_t
   *
   * Objects inheriting from callback_t can be scheduled
   * via intrusive_timer.
   */
  // 回调对象由业务方提供，排队和等待业务锁期间靠引用保持存活。
  class callback_t : public boost::intrusive::set_base_hook<> {
    // 只有定时器能直接改动排期与代次。
    friend class intrusive_timer;
    // 作为树排序键，挂树期间不能修改。
    clock_t::time_point schedule_point;
    // 偶数表示未排期，奇数表示当前代仍待执行，取消后再排会换代。
    unsigned incarnation = 0;

  public:
    /**
     * add_ref, dec_ref
     *
     * callback_t must remain live and all methods must remain
     * safe to call as long as calls to add_ref() outnumber calls
     * to dec_ref().
     */
    // 每次排队增加一次保活引用，复制后端借此持有所属 PG。
    virtual void add_ref() = 0;
    // 摘链者负责归还这一代的引用，释放后对象可能失效。
    virtual void dec_ref() = 0;

    /**
     * lock, unlock
     *
     * For any specific callback_t, must lock/unlock a lock held while
     * accessing intrusive_timer public methods for that callback_t
     * instance.
     */
    // 取与业务方排期及取消时相同的锁。
    virtual void lock() = 0;
    // 执行或跳过回调后先解业务锁，再归还线程持有的引用。
    virtual void unlock() = 0;

    /// Invokes callback, will be called with lock held
    // 仅在拿到业务锁且代次仍匹配时调用。
    virtual void invoke() = 0;

    /**
     * is_scheduled
     *
     * Return true iff callback is scheduled to be invoked.
     * May only be validly invoked while lock associated with
     * callback_t instance is held.
     */
    // 摘链到获取业务锁之间仍可能为真，不能用挂链状态替代。
    bool is_scheduled() const { return incarnation % 2 == 1; }
    // 销毁前业务方须保证定时器已不再引用此节点。
    virtual ~callback_t() = default;

    /// Order callback_t by schedule_point
    // 同一到期点按对象地址区分，允许多个回调同时排期。
    auto operator<=>(const callback_t &rhs) const {
      return std::make_pair(schedule_point, this) <=>
	std::make_pair(rhs.schedule_point, &rhs);
    }
  };

private:
  /// protects events, stopping
  // 保护事件树和停止标志，工作线程不能持它等待业务锁。
  std::mutex lock;

  /// stopping, cv used to signal that t should halt
  // 新排期或停止时打断线程当前等待。
  std::condition_variable cv;
  // 设置后线程在下一次循环入口退出。
  bool stopping = false;

  /// queued events ordered by callback_t::schedule_point
  // 树只链接业务对象，删除节点不会自动归还引用。
  boost::intrusive::set<callback_t> events;

  /// thread responsible for calling scheduled callbacks
  // 单线程依次摘取到期节点并调用业务代码。
  std::thread t;

  /// peek front of queue, null if empty
  // 持定时器锁查看最早事件，空树没有等待期限。
  callback_t *peek() {
    return events.empty() ? nullptr : &*(events.begin());
  }

  /// entry point for t
  // 先在定时器锁内摘链，再切换到业务锁验证代次。
  void _run() {
    // 此锁只覆盖查树、摘链和等待条件。
    std::unique_lock l(lock);
    while (true) {
      // 停止优先于继续取事件，此分支不会清理剩余节点。
      if (stopping) {
	return;
      }
    
      // 每次醒来重新确定最早节点。
      auto next = peek();
      // 空树只能等待新排期或停止通知。
      if (!next) {
	// 等待期间释放定时器锁，唤醒后重新判断。
	cv.wait(l);
	continue;
      }

      // 未到期时等到当前期限或被更早排期打断。
      if (next->schedule_point > clock_t::now()) {
	cv.wait_until(l, next->schedule_point);
	// 醒来不能沿用原节点，期间可能发生取消。
	continue;
      }

      // we release the reference below
      // 摘链但保留本代引用，允许取消方看到未挂链的奇数代。
      events.erase(*next);

      /* cancel() and schedule_after() both hold both intrusive_timer::lock
       * and the callback_t lock (precondition of both) while mutating
       * next->incarnation, so this read is safe.  We're relying on the
       * fact that only this method in this thread will access
       * next->incarnation under only one of the two. */
      // 记住摘链时的代次，用来识别随后发生的取消和重新排期。
      auto incarnation = next->incarnation;
      // 排期方先持业务锁再取定时器锁，这里必须先释放后者以免互等。
      l.unlock();
      {
	/* Note that intrusive_timer::cancel may observe that
	 * callback_t::is_scheduled() returns true while
	 * callback_t::is_linked() is false since we drop
	 * intrusive_timer::lock between removing next from the
	 * queue and incrementing callback_t::incarnation here
	 * under the callback_t lock.  In that case, cancel()
	 * increments incarnation logically canceling the callback
	 * but leaves the reference for us to drop.
	 */
	// 获取回调自己的锁，与取消方串行判定本代归属。
	std::unique_lock m(*next);
	// 代次已变时旧线程不能调用回调，也不能改写新排期。
	if (next->incarnation == incarnation) {
	  /* As above, cancel() and schedule_after() hold both locks so this
	   * mutation and read are safe. */
	  // 先转成偶数，业务代码才可为同一对象再次排期。
	  ++next->incarnation;
	  // 持业务锁执行，复制后端在这里发送提交进度更新。
	  next->invoke();
	}
	/* else, next was canceled between l.unlock() and next->lock().
	 * Note that if incarnation does not match, we do nothing to next
	 * other than drop our reference -- it might well have been
	 * rescheduled already! */
      }
      // 无论是否执行都只归还摘下的这一代引用。
      next->dec_ref();
      // 重新取得树锁再检查停止和下一项。
      l.lock();
    }
  }

public:
  // 构造即启动线程，销毁前须由外部调用停止接口。
  intrusive_timer() : t([this] { _run(); }) {}

  /**
   * schedule_after
   *
   * Schedule cb to run after the specified period.
   * The lock associated with cb must be held.
   * cb must not already be scheduled.
   *
   * @param cb [in] callback to schedule
   * @param after [in] period after which to schedule cb
   */
  // 持业务锁提交相对延迟，一个回调同一时刻只能有一个有效排期。
  template <typename T>
  void schedule_after(callback_t &cb, T after) {
    // 已排期对象必须先取消或等本代开始执行。
    ceph_assert(!cb.is_scheduled());
    // 按业务锁在先、树锁在后的顺序修改排期。
    std::unique_lock l(lock);
    // 同一侵入式钩子不能重复挂树。
    ceph_assert(!cb.is_linked());

    // 从偶数进入新的奇数代，使旧线程的快照失效。
    ++cb.incarnation;
    // 将调用方时长加到当前粗粒度墙钟上。
    cb.schedule_point = clock_t::now() + after;

    // 发布节点前先取得保活引用。
    cb.add_ref();
    // 按到期点和对象地址加入事件树。
    events.insert(cb);

    // 新节点可能提前最早期限，唤醒唯一工作线程重查。
    cv.notify_one();
  }

  /**
   * cancel
   *
   * Cancel already scheduled cb.
   * The lock associated with cb must be held.
   *
   * @param cb [in] callback to cancel
   */
  // 调用者持业务锁取消有效排期，引用由实际摘链的一方归还。
  void cancel(callback_t &cb) {
    // 未排期时重复取消会破坏奇偶约定。
    ceph_assert(cb.is_scheduled());
    // 同时持两把锁，阻止工作线程在换代时摘链。
    std::unique_lock l(lock);
    // 即使节点已经摘下，也要换代阻止旧回调执行。
    ++cb.incarnation;

    // 仍挂链才由取消方移除，否则引用已交给工作线程。
    if (cb.is_linked()) {
      events.erase(cb);
      // 本代不再被线程接收，立即归还排期引用。
      cb.dec_ref();
    }
  }

  /// Stop intrusive_timer
  // 停止并等待线程退出，仍挂树的节点需要业务方另行取消。
  void stop() {
    {
      // 在树锁内发布停止状态，避免与进入等待交错而漏唤醒。
      std::unique_lock l(lock);
      stopping = true;
      // 无论是否有排期都要唤醒线程。
      cv.notify_one();
    }
    // 释放树锁后再等待，不可持有在途回调所需的业务锁。
    t.join();
  }
};

}
