// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "Cond.h"
#include "Timer.h"


#define dout_subsys ceph_subsys_timer
#undef dout_prefix
#define dout_prefix *_dout << "timer(" << this << ")."

using std::pair;

using ceph::operator <<;

// 将通用线程入口接到指定锁类型的定时器。
template <class Mutex>
class CommonSafeTimerThread : public Thread {
  // 只借用父对象，关闭方负责等线程返回。
  CommonSafeTimer<Mutex> *parent;
public:
  // 启动前绑定唯一的调度循环。
  explicit CommonSafeTimerThread(CommonSafeTimer<Mutex> *s) : parent(s) {}
  // 线程整个生存期只运行一次父对象的事件循环。
  void *entry() override {
    parent->timer_thread();
    return NULL;
  }
};

// 保存外部锁引用和回调策略，线程留待显式启动。
template <class Mutex>
CommonSafeTimer<Mutex>::CommonSafeTimer(CephContext *cct_, Mutex &l, bool safe_callbacks)
  : cct(cct_), lock(l),
    safe_callbacks(safe_callbacks),
    // 未启动时没有需要等待的线程。
    thread(NULL),
    // 初始允许登记事件，关闭后不会在初始化时重置。
    stopping(false)
{
}

// 析构只核验线程已回收，不能替代关闭流程。
template <class Mutex>
CommonSafeTimer<Mutex>::~CommonSafeTimer()
{
  ceph_assert(thread == NULL);
}

// 为当前定时器创建并启动专用线程。
template <class Mutex>
void CommonSafeTimer<Mutex>::init()
{
  ldout(cct,10) << "init" << dendl;
  // 线程借用当前实例，须在销毁实例前等待它退出。
  thread = new CommonSafeTimerThread<Mutex>(this);
  // 从此刻起工作线程会竞争调用方的锁。
  thread->create("safe_timer");
}

// 持锁发起关闭，等待可能正在锁外执行的回调返回。
template <class Mutex>
void CommonSafeTimer<Mutex>::shutdown()
{
  ldout(cct,10) << "shutdown" << dendl;
  // 没有线程对象时直接结束，不遍历事件表。
  if (thread) {
    // 清表和设置停止标志必须与取队首互斥。
    ceph_assert(ceph_mutex_is_locked(lock));
    // 销毁所有尚未被线程领取的回调。
    cancel_all_events();
    // 拒绝等待退出期间新提交的事件。
    stopping = true;
    // 使空表等待和定时等待都能观察到停止标志。
    cond.notify_all();
    // 让出外部锁，否则被唤醒的线程无法重新持锁退出。
    lock.unlock();
    // 等待锁外回调及调度循环都结束。
    thread->join();
    // 恢复调用者进入时的持锁状态再释放线程对象。
    lock.lock();
    delete thread;
    // 清空指针使后续关闭不会重复等待。
    thread = NULL;
  }
}

// 在同一把业务锁下检查队首、移交回调并决定等待期限。
template <class Mutex>
void CommonSafeTimer<Mutex>::timer_thread()
{
  // 条件等待会暂时释放此锁，返回后重新持有。
  std::unique_lock l{lock};
  ldout(cct,10) << "timer_thread starting" << dendl;
  // 每次醒来先判断是否需要退出。
  while (!stopping) {
    // 这一批事件共用当前时间快照。
    auto now = clock_t::now();

    // 每处理完一个回调都重新取首项，回调可能改动队列。
    while (!schedule.empty()) {
      // 最早一项未到期即可停止扫描，Windows 分支允许一毫秒提前量。
      auto p = schedule.begin();

      // is the future now?
      #if defined(_WIN32)
      if (p->first - now > std::chrono::milliseconds(1)) {
        // std::condition_variable::wait_for uses SleepConditionVariableSRW
        // on Windows, which has millisecond precision. Deltas <1ms will
        // lead to busy loops, which should be avoided. This situation is
        // quite common since "wait_for" often returns ~1ms earlier than
        // requested.
        break;
      }
      #else // !_WIN32
      if (p->first > now) {
        break;
      }
      #endif

      ldout(cct, 20) << "timer_thread going to execute and remove the top of a schedule sized " << schedule.size() << dendl;
      // 暂存指针，随后从两个索引移交给执行路径。
      Context *callback = p->second;
      // 先使按地址取消无法再命中该事件。
      events.erase(callback);
      // 删除时间表节点，回调本身仍待完成。
      schedule.erase(p);
      ldout(cct,10) << "timer_thread executing " << callback << dendl;
      
      // 非安全模式允许回调获取其他锁，取消方可能在此期间进入。
      if (!safe_callbacks) {
	// 调用业务代码前先释放事件锁。
	l.unlock();
	// 以成功状态完成，默认实现调用结束后自行销毁。
	callback->complete(0);
	// 回调期间可能新增或取消事件，重获锁后再读时间表。
	l.lock();
      } else {
	// 默认路径一直持锁，取消方无法插入摘表与完成之间。
	callback->complete(0);
      }
    }

    // recheck stopping if we dropped the lock
    // 锁外执行期间若已收到关闭通知，不能再进入等待。
    if (!safe_callbacks && stopping)
      break;

    // 空表没有期限，只需等新增事件或关闭。
    if (schedule.empty()) {
      ldout(cct, 20) << "timer_thread going to sleep with an empty schedule" << dendl;
      // 睡眠时交出业务锁，醒来重查停止标志和队首。
      cond.wait(l);
    } else {
      ldout(cct, 20) << "timer_thread going to sleep with a schedule size " << schedule.size() << dendl;
      // 拷贝期限，等待期间原队首可能被取消。
      auto when = schedule.begin()->first;
      // 到期或被新队首唤醒后重新采样时钟。
      cond.wait_until(l, when);
    }
    ldout(cct,20) << "timer_thread awake" << dendl;
  }
  ldout(cct,10) << "timer_thread exiting" << dendl;
}

// 浮点秒入口转为纳秒时长后沿用相对调度。
template <class Mutex>
Context* CommonSafeTimer<Mutex>::add_event_after(double seconds, Context *callback)
{
  return add_event_after(ceph::make_timespan(seconds), callback);
}

// 持锁取单调时钟，确定本次延迟的绝对终点。
template <class Mutex>
Context* CommonSafeTimer<Mutex>::add_event_after(ceph::timespan duration, Context *callback)
{
  ceph_assert(ceph_mutex_is_locked(lock));

  // 从登记时刻起算，后续按时间表统一排序。
  auto when = clock_t::now() + duration;
  // 由绝对期限入口接管回调及关闭时的清理。
  return add_event_at(when, callback);
}

// 在同一临界区登记时间和地址两种索引。
template <class Mutex>
Context* CommonSafeTimer<Mutex>::add_event_at(CommonSafeTimer<Mutex>::clock_t::time_point when, Context *callback)
{
  // 外部锁阻止工作线程看到尚未建好反向索引的节点。
  ceph_assert(ceph_mutex_is_locked(lock));
  ldout(cct,10) << __func__ << " " << when << " -> " << callback << dendl;
  // 关闭开始后不再向已经停止消费的队列追加。
  if (stopping) {
    ldout(cct,5) << __func__ << " already shutdown, event not added" << dendl;
    // 拒绝时直接销毁传入对象，不调用完成函数。
    delete callback;
    return nullptr;
  }
  scheduled_map_t::value_type s_val(when, callback);
  // 时间表允许相同期限，保留新节点位置供取消使用。
  scheduled_map_t::iterator i = schedule.insert(s_val);

  // 将回调地址关联到这一个时间节点。
  event_lookup_map_t::value_type e_val(callback, i);
  pair < event_lookup_map_t::iterator, bool > rval(events.insert(e_val));

  /* If you hit this, you tried to insert the same Context* twice. */
  // 重复使用仍在排队的地址会触发断言。
  ceph_assert(rval.second);

  /* If the event we have just inserted comes before everything else, we need to
   * adjust our timeout. */
  // 只有新首项才需要打断原等待期限。
  if (i == schedule.begin())
    cond.notify_all();
  // 返回的地址只用作尚在排队时的取消凭据。
  return callback;
}

// 将墙钟目标映射到本次采样对应的单调时间轴。
template <class Mutex>
Context* CommonSafeTimer<Mutex>::add_event_at(ceph::real_clock::time_point when, Context *callback)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  // convert from real_clock to mono_clock
  // 依次读取两种时钟，不能直接相减各自的纪元值。
  auto mono_now = ceph::mono_clock::now();
  auto real_now = ceph::real_clock::now();
  // 保留有符号时间差，已过期目标也能进入到期处理。
  const auto delta = when - real_now;
  // 转为目标时钟精度时向上取整。
  const auto mono_atime = (mono_now +
			   std::chrono::ceil<clock_t::duration>(delta));
  // 后续只保留单调期限。
  return add_event_at(mono_atime, callback);
}

// 取消与取队首通过外部锁竞争同一份回调的处置权。
template <class Mutex>
bool CommonSafeTimer<Mutex>::cancel_event(Context *callback)
{
  ceph_assert(ceph_mutex_is_locked(lock));
  
  // 按指针查找，不解引用可能已经完成的对象。
  auto p = events.find(callback);
  // 未找到也可能是已摘表且正在锁外执行。
  if (p == events.end()) {
    ldout(cct,10) << "cancel_event " << callback << " not found" << dendl;
    return false;
  }

  ldout(cct,10) << "cancel_event " << p->second->first << " -> " << callback << dendl;
  // 命中则直接删除回调，不向业务层发送成功通知。
  delete p->first;

  // 先利用保存的位置删除时间节点，再移除反向索引。
  schedule.erase(p->second);
  events.erase(p);
  return true;
}

// 仅清理尚在反向索引中的事件。
template <class Mutex>
void CommonSafeTimer<Mutex>::cancel_all_events()
{
  ldout(cct,10) << "cancel_all_events" << dendl;
  // 整个批量清理过程排斥并发取出。
  ceph_assert(ceph_mutex_is_locked(lock));

  // 每轮取一个仍归定时器所有的回调。
  while (!events.empty()) {
    auto p = events.begin();
    ldout(cct,10) << " cancelled " << p->second->first << " -> " << p->first << dendl;
    // 销毁对象并同时清掉两张表的对应记录。
    delete p->first;
    schedule.erase(p->second);
    events.erase(p);
  }
}

template <class Mutex>
void CommonSafeTimer<Mutex>::dump(const char *caller) const
{
  if (!caller)
    caller = "";
  ldout(cct,10) << "dump " << caller << dendl;

  for (scheduled_map_t::const_iterator s = schedule.begin();
       s != schedule.end();
       ++s)
    ldout(cct,10) << " " << s->first << "->" << s->second << dendl;
}

// 为两种外部锁分别生成同一套定时器实现。
template class CommonSafeTimer<ceph::mutex>;
template class CommonSafeTimer<ceph::fair_mutex>;
