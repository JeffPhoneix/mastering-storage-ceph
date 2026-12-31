// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#include "rgw_restore_waiter.h"
#include <algorithm>
#include <errno.h>

namespace rgw::restore {

// 池中取出的对象尚未重新入表，可以用宽松顺序清除旧结果。
void RestoreWaiter::reset() {
  completed.store(false, std::memory_order_relaxed);
  failed.store(false, std::memory_order_relaxed);
  result.store(0, std::memory_order_relaxed);
  // 下一次登记将按新的桶和对象重建键。
  cached_key.clear();
}

// 只等待调用方分配的这一段毫秒预算，未收到通知时由上层轮询对象属性。
bool RestoreWaiter::wait_for(std::chrono::milliseconds timeout, optional_yield y) {
  // 完成可能早于等待，先获取已发布的结果。
  if (completed.load(std::memory_order_acquire)) {
    return true;
  }

  // 有协程上下文时让出执行权，避免阻塞前端线程。
  if (y) {
    auto& yield = y.get_yield_context();
    // 局部强引用使定时器存活到异步等待返回。
    auto timer = std::make_shared<Timer>(yield.get_executor());

    {
      // 与完成方互斥访问弱引用，锁外才进入异步等待。
      std::lock_guard lock(timer_mtx);
      active_timer = timer;
    }

    // 若完成发生在挂起前，取消可能未命中，本轮到期后仍会复查完成位。
    timer->expires_after(timeout);

    boost::system::error_code ec;
    // 将取消和到期结果写入错误码，恢复协程后统一判断。
    timer->async_wait(yield[ec]);

    {
      // 在同一把锁下撤销本轮定时器的发布。
      std::lock_guard lock(timer_mtx);
      active_timer.reset();
    }

    // timer cancellation is used to wake async waiters on completion/shutdown
    // 其他定时器错误按未收到通知返回，交给上层继续检查。
    if (ec && ec != boost::asio::error::operation_aborted) {
      return false;
    }

    // 取消本身不代表恢复成功，正常到期也可能与完成并发。
    return completed.load(std::memory_order_acquire);
  }

  // 阻塞等待期间条件变量释放互斥锁，返回前重新持锁。
  std::unique_lock lock(mtx);
  // 谓词过滤虚假唤醒，超时也会最后检查一次完成位。
  return cv.wait_for(lock, timeout,
                     [this] { return completed.load(std::memory_order_acquire); });
}

// 向同一个请求的两种等待路径发布终态。
void RestoreWaiter::complete(bool success, int result_code) {
  // 先写失败位和结果码，读者获取完成位后才能使用它们。
  failed.store(!success, std::memory_order_release);
  result.store(result_code, std::memory_order_release);
  // 完成位置位也涵盖停机取消。
  completed.store(true, std::memory_order_release);

  // 通知方未持有等待互斥锁，阻塞方仍需依靠谓词和有限超时。
  cv.notify_all();

  std::shared_ptr<Timer> timer;
  {
    // 只在锁内取得强引用，避免协程清除弱引用时发生并发访问。
    std::lock_guard lock(timer_mtx);
    timer = active_timer.lock();
  }
  // 未进入异步等待或定时器已销毁时无需取消。
  if (timer) {
    // 取消用于提前恢复协程，实际业务结果保存在等待项中。
    timer->cancel();
  }
}

// RestoreWaiterPool implementation
// 借出时为新旧等待项安装相同的最后引用回收策略。
std::shared_ptr<RestoreWaiter> RestoreWaiterPool::acquire(std::weak_ptr<RestoreWaiterRegistry> owner) {
  // 在池锁内完成淘汰和摘取，避免两次借出同一项。
  std::unique_lock lock(pool_mtx);

  // Periodic eviction of old waiters
  // 淘汰由借用触发，长期没有请求时不会主动扫描。
  evict_old_waiters();

  // 优先复用最近放回的对象。
  if (!free_list.empty()) {
    auto waiter = std::move(free_list.back());
    free_list.pop_back();
    // 摘出后已独占该项，重置无需继续占用池锁。
    lock.unlock();

    // Reset state
    // 清除旧完成位，避免新请求直接读到上次结果。
    waiter->reset();

    // 将独占所有权转给共享控制块，所有持有者释放后才执行删除器。
    return std::shared_ptr<RestoreWaiter>(waiter.release(),
      [owner](RestoreWaiter* w) {
        // 宿主仍在时先保活注册表，再访问其中的池。
        if (auto reg = owner.lock()) {
          reg->release_waiter(w);
        } else {
          // 宿主已销毁，不能再通过池回收。
          delete w;
        }
      });
  }

  // 空池时在锁外分配，允许其他请求同时归还。
  lock.unlock();
  auto waiter = std::make_unique<RestoreWaiter>();
  return std::shared_ptr<RestoreWaiter>(waiter.release(),
    [owner](RestoreWaiter* w) {
      // 新分配的等待项也只在宿主存活时回池。
      if (auto reg = owner.lock()) {
        reg->release_waiter(w);
      } else {
        delete w;
      }
    });
}

// 最后一个共享引用释放后才允许把裸指针重新纳入空闲列表。
void RestoreWaiterPool::release(RestoreWaiter* waiter) {
  // 在同一临界区内检查容量并接管对象。
  std::lock_guard lock(pool_mtx);
  // 只缓存容量以内的闲置项。
  if (free_list.size() < MAX_POOL_SIZE) {
    // 淘汰年龄从归还时开始计算。
    waiter->last_used = ceph::coarse_real_clock::now();
    free_list.emplace_back(waiter);
  } else {
    // 已满时释放本次归还的对象。
    delete waiter;
  }
}

// 在借用方持有池锁期间清除超龄项。
void RestoreWaiterPool::evict_old_waiters() {
  // Assumes pool_mtx is already held
  // 空池无需读取时钟。
  if (free_list.empty()) {
    return;
  }

  const auto now = ceph::coarse_real_clock::now();
  // 用同一个时间界限比较本轮所有空闲项。
  const auto eviction_threshold = now - EVICTION_TIME;

  free_list.erase(
    std::remove_if(free_list.begin(), free_list.end(),
      [eviction_threshold](const std::unique_ptr<RestoreWaiter>& w) {
        // 恰好达到界限的项仍保留，只有更早归还的项才移除。
        return w->last_used < eviction_threshold;
      }),
    free_list.end()
  );
}

// RestoreWaiterRegistry implementation
// 按桶键和对象名定位等待组，有版本时再追加实例标识。
std::string RestoreWaiterRegistry::make_key(const rgw_bucket& bucket, const rgw_obj_key& obj_key) {
  std::string key;
  key.reserve(bucket.name.size() + obj_key.name.size() + obj_key.instance.size() + 10);
  // 桶部分沿用桶自身的键格式。
  key = bucket.get_key();
  key += ':';
  key += obj_key.name;
  // 无实例时不追加版本分隔符。
  if (!obj_key.instance.empty()) {
    key += ':';
    key += obj_key.instance;
  }
  return key;
}

// 删除器通过仍然存活的注册表访问其内嵌池。
void RestoreWaiterRegistry::release_waiter(RestoreWaiter* waiter) {
  waiter_pool.release(waiter);
}

// 先在表外准备等待项，取得表锁后再决定能否登记。
std::shared_ptr<RestoreWaiter> RestoreWaiterRegistry::register_waiter(const rgw_bucket& bucket,
                                                                        const rgw_obj_key& obj_key) {
  // 关闭已开始时省去分配和构造键的开销。
  if (shutting_down.load(std::memory_order_acquire)) {
    return nullptr;
  }

  // 登记期间保活自身，池的删除器只保存弱引用。
  auto self = shared_from_this();
  // 池锁在进入注册表临界区前已释放。
  auto waiter = waiter_pool.acquire(self);
  // 注销时即使对象状态变化也沿用原键。
  waiter->cached_key = make_key(bucket, obj_key);

  // 与停机清表和完成摘取串行，避免清表后遗漏新请求。
  std::unique_lock lock(registry_mtx);
  // 借用期间可能开始关闭，拒绝入表并由局部引用析构回收。
  if (shutting_down.load(std::memory_order_relaxed)) {
    return nullptr;
  }
  // 同键追加，保留先前登记的其他读者。
  auto& vec = waiters[waiter->cached_key];
  vec.push_back(waiter);

  // 请求和表各持一份引用，任一方先退出都不会提前复用。
  return waiter;
}

// 请求退出只撤销自身登记，不取消后台恢复。
void RestoreWaiterRegistry::unregister_waiter(std::shared_ptr<RestoreWaiter> waiter) {
  // 独占表锁，避免与完成方同时改动同一组。
  std::unique_lock lock(registry_mtx);

  auto it = waiters.find(waiter->cached_key);
  // 完成或停机已移走整组时直接结束。
  if (it != waiters.end()) {
    auto& vec = it->second;
    // 即使键被后来请求重新使用，也只按等待项身份删除。
    vec.erase(std::remove(vec.begin(), vec.end(), waiter), vec.end());
    // 最后一个请求退出时一并释放空组。
    if (vec.empty()) {
      waiters.erase(it);
    }
  }
}

// 按工作线程提供的桶和版本向当前这批读者广播同一结果。
void RestoreWaiterRegistry::notify_completion(const rgw_bucket& bucket,
                                               const rgw_obj_key& obj_key,
                                               bool success,
                                               int result) {
  std::string key = make_key(bucket, obj_key);
  std::vector<std::shared_ptr<RestoreWaiter>> to_notify;

  {
    // 独占摘取整组，使并发注销和停机不能再从表中领取这一批。
    std::unique_lock lock(registry_mtx);
    auto it = waiters.find(key);
    // 无本地读者时不保存历史通知。
    if (it != waiters.end()) {
      // 移走强引用后即使请求超时也能安全执行本次唤醒。
      to_notify = std::move(it->second);
      waiters.erase(it);
    }
  }

  // Notify outside the lock - lock-free atomic updates
  // 表锁已释放，新登记的同键请求不会收到上一批结果。
  for (auto& waiter : to_notify) {
    waiter->complete(success, result);
  }
}

// 关闭登记入口后取消仍由表持有的等待项。
void RestoreWaiterRegistry::shutdown() {
  // 先发布停机标记，配合登记路径在锁内的第二次检查。
  shutting_down.store(true, std::memory_order_release);
  std::vector<std::shared_ptr<RestoreWaiter>> to_notify;

  {
    // 取表锁等待已进入临界区的登记结束。
    std::unique_lock lock(registry_mtx);
    // 汇集所有键下的强引用，清表后仍可逐个唤醒。
    for (auto& [_, vec] : waiters) {
      to_notify.insert(to_notify.end(), vec.begin(), vec.end());
    }
    waiters.clear();
  }

  // 锁外发布取消，已经由完成方摘走的组不在此列。
  for (auto& waiter : to_notify) {
    waiter->complete(false, -ECANCELED);
  }
}

} // namespace rgw::restore
