#include "condition_variable_debug.h"
#include "common/mutex_debug.h"

namespace ceph {

// 初始未关联等待锁，首次等待才记录地址。
condition_variable_debug::condition_variable_debug()
  : waiter_mutex{nullptr}
{
  // 使用默认属性，与头文件换算的实时时钟期限配套。
  int r = pthread_cond_init(&cond, nullptr);
  // 初始化失败直接抛出原生错误码，不交付不可用对象。
  if (r) {
    throw std::system_error(r, std::generic_category());
  }
}

// 归还原生条件变量，关联的互斥锁仍由外部管理。
condition_variable_debug::~condition_variable_debug()
{
  pthread_cond_destroy(&cond);
}

// 让原生等待负责原子地放锁和休眠，外围维护调试计数。
void condition_variable_debug::wait(std::unique_lock<mutex_debug>& lock)
{
  // make sure this cond is used with one mutex only
  // 首次可绑定任意匹配类型的锁，以后必须沿用同一地址。
  ceph_assert(waiter_mutex == nullptr ||
         waiter_mutex == lock.mutex());
  waiter_mutex = lock.mutex();
  // 确认已加锁，再由解锁前钩子核对当前线程身份。
  ceph_assert(waiter_mutex->is_locked());
  // 原生等待绕过调试锁接口，先撤销持有者和计数。
  waiter_mutex->_pre_unlock();
  // 把释放和重取交给原生条件变量，避免检查到休眠之间漏掉通知。
  if (int r = pthread_cond_wait(&cond, waiter_mutex->native_handle());
      r != 0) {
    // 此错误路径直接抛出，未执行下方的持有状态恢复。
    throw std::system_error(r, std::generic_category());
  }
  // 正常重获原生锁后重新登记当前线程。
  waiter_mutex->_post_lock();
}

// 通知一个等待者，通知本身不改变业务谓词。
void condition_variable_debug::notify_one()
{
  // make sure signaler is holding the waiter's lock.
  // 尚未等待过时无绑定锁，否则检查锁定状态而非调用线程身份。
  ceph_assert(waiter_mutex == nullptr ||
         waiter_mutex->is_locked());
  // 单次通知失败以系统异常传递给调用方。
  if (int r = pthread_cond_signal(&cond); r != 0) {
    throw std::system_error(r, std::generic_category());
  }
}

// 广播给全部等待者，宽松参数只改变检查和错误处理。
void condition_variable_debug::notify_all(bool sloppy)
{
  // 默认沿用单次通知的关联锁检查。
  if (!sloppy) {
    // make sure signaler is holding the waiter's lock.
    ceph_assert(waiter_mutex == NULL ||
                waiter_mutex->is_locked());
  }
  // 两种模式都会执行广播，只有严格模式传播错误。
  if (int r = pthread_cond_broadcast(&cond); r != 0 && !sloppy) {
    throw std::system_error(r, std::generic_category());
  }
}

// 用绝对实时时刻限制原生等待，并把超时作为正常状态返回。
std::cv_status condition_variable_debug::_wait_until(mutex_debug* mutex,
                                                     timespec* ts)
{
  // make sure this cond is used with one mutex only
  // 限时和不限时等待共享同一个锁绑定。
  ceph_assert(waiter_mutex == nullptr ||
         waiter_mutex == mutex);
  waiter_mutex = mutex;
  ceph_assert(waiter_mutex->is_locked());

  // 在进入会临时放锁的原生调用前撤销调试持有状态。
  waiter_mutex->_pre_unlock();
  int r = pthread_cond_timedwait(&cond, waiter_mutex->native_handle(), ts);
  // 先恢复调试计数再分派返回码，超时也走这一步。
  waiter_mutex->_post_lock();
  switch (r) {
  // 正常醒来仍须由调用者复查业务条件。
  case 0:
    return std::cv_status::no_timeout;
  // 期限已到单独返回，供谓词版本执行最后检查。
  case ETIMEDOUT:
    return std::cv_status::timeout;
  // 其他原生错误不能当作普通超时重试。
  default:
    throw std::system_error(r, std::generic_category());
  }
}

} // namespace ceph
