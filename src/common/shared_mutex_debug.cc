#include "shared_mutex_debug.h"

#include <system_error>

#include "acconfig.h"
#include "common/valgrind.h"

namespace ceph {

// 将本地计数和依赖跟踪分别交给派生类与基类管理。
shared_mutex_debug::shared_mutex_debug(std::string group,
                                       bool track_lock,
                                       bool enable_lock_dep,
                                       bool prioritize_write)
  : mutex_debugging_base{std::move(group),
                         enable_lock_dep,
                         false /* backtrace */},
    track(track_lock)
{
// 支持扩展属性且要求写优先时采用非递归读策略，初始化后销毁临时属性。
#ifdef HAVE_PTHREAD_RWLOCKATTR_SETKIND_NP
  if (prioritize_write) {
    pthread_rwlockattr_t attr;
    pthread_rwlockattr_init(&attr);
    // PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP
    //   Setting the lock kind to this avoids writer starvation as long as
    //   long as any read locking is not done in a recursive fashion.
    pthread_rwlockattr_setkind_np(&attr,
                                  PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
    pthread_rwlock_init(&rwlock, &attr);
    pthread_rwlockattr_destroy(&attr);
  } else
#endif
  // Next block is in {} to possibly connect to the above if when code is used.
  {
    // 未指定写优先或平台缺少扩展时使用默认属性。
    pthread_rwlock_init(&rwlock, NULL);
  }
  ANNOTATE_BENIGN_RACE_SIZED(&id, sizeof(id), "shared_mutex_debug lockdep id");
  ANNOTATE_BENIGN_RACE_SIZED(&nlock, sizeof(nlock), "shared_mutex_debug nwlock");
  ANNOTATE_BENIGN_RACE_SIZED(&nrlock, sizeof(nrlock), "shared_mutex_debug nrlock");
}

// 释放原生读写锁，基类随后检查独占层数并注销依赖。
shared_mutex_debug::~shared_mutex_debug()
{
  pthread_rwlock_destroy(&rwlock);
}

// exclusive
// 先检查锁序，再等待独占访问。
void shared_mutex_debug::lock()
{
  // 可能阻塞前检查当前线程已有锁到本组的依赖。
  if (_enable_lockdep()) {
    _will_lock();
  }
  // 原生写锁失败直接抛出，不登记成功持有。
  if (int r = pthread_rwlock_wrlock(&rwlock); r != 0) {
    throw std::system_error(r, std::generic_category());
  }
  // 取得写锁后才把锁组加入当前线程的持有集合。
  if (_enable_lockdep()) {
    _locked();
  }
  // 依本地跟踪开关登记写者身份。
  _post_lock();
}

// 尝试独占访问，不预先添加阻塞等待边。
bool shared_mutex_debug::try_lock()
{
  int r = pthread_rwlock_trywrlock(&rwlock);
  switch (r) {
  // 成功时与阻塞路径一样登记依赖和写者。
  case 0:
    if (_enable_lockdep()) {
      _locked();
    }
    _post_lock();
    return true;
  // 发生读写竞争时返回失败，保持本地记录不变。
  case EBUSY:
    return false;
  // 其他原生错误由调用方通过异常获知。
  default:
    throw std::system_error(r, std::generic_category());
  }
}

// 在原生写锁仍有效时撤销身份和依赖记录。
void shared_mutex_debug::unlock()
{
  _pre_unlock();
  if (_enable_lockdep()) {
    _will_unlock();
  }
  // 原生释放失败会抛出异常，前面的记账没有回滚。
  if (int r = pthread_rwlock_unlock(&rwlock); r != 0) {
    throw std::system_error(r, std::generic_category());
  }
}

// shared locking
// 检查锁序后阻塞取得共享访问权。
void shared_mutex_debug::lock_shared()
{
  if (_enable_lockdep()) {
    _will_lock();
  }
  // 原生取读锁失败时不会增加读者数。
  if (int r = pthread_rwlock_rdlock(&rwlock); r != 0) {
    throw std::system_error(r, std::generic_category());
  }
  // 依赖表按组登记，本地读者计数另行维护。
  if (_enable_lockdep()) {
    _locked();
  }
  _post_lock_shared();
}

// 此入口实际调用阻塞式读锁，写者持锁时可能等待。
bool shared_mutex_debug::try_lock_shared()
{
  // 开启依赖跟踪时这里先走解锁钩子，会移除本线程已有的同组记录。
  if (_enable_lockdep()) {
    _will_unlock();
  }
  // 按原生读锁的返回码分派，未调用非阻塞读锁接口。
  switch (int r = pthread_rwlock_rdlock(&rwlock); r) {
  case 0:
    // 成功后重新登记持锁组并增加共享计数。
    if (_enable_lockdep()) {
      _locked();
    }
    _post_lock_shared();
    return true;
  // 只有原生接口明确报告忙才返回假。
  case EBUSY:
    return false;
  // 其他错误以系统异常传播。
  default:
    throw std::system_error(r, std::generic_category());
  }
}

// 在交还原生读锁前扣减读者数并移除本线程的组记录。
void shared_mutex_debug::unlock_shared()
{
  _pre_unlock_shared();
  if (_enable_lockdep()) {
    _will_unlock();
  }
  // 释放失败直接抛出，此处不补回已扣的读者数。
  if (int r = pthread_rwlock_unlock(&rwlock); r != 0) {
    throw std::system_error(r, std::generic_category());
  }
}

// exclusive locking
// 开启跟踪时要求独占锁由唯一写者本人释放。
void shared_mutex_debug::_pre_unlock()
{
  if (track) {
    ceph_assert(nlock > 0);
    --nlock;
    // 核对线程并确认没有残留的写锁层数，再清空身份。
    ceph_assert(locked_by == std::this_thread::get_id());
    ceph_assert(nlock == 0);
    locked_by = std::thread::id();
  }
}

// 只在跟踪开启时记录唯一写者。
void shared_mutex_debug::_post_lock()
{
  if (track) {
    // 原生独占成功后不应再有前一名写者的记录。
    ceph_assert(nlock == 0);
    locked_by = std::this_thread::get_id();
    ++nlock;
  }
}

// shared locking
// 只验证全局读者总量，无法据此校验具体读者身份。
void shared_mutex_debug::_pre_unlock_shared()
{
  if (track) {
    // 减少无符号计数前排除零值。
    ceph_assert(nrlock > 0);
    nrlock--;
  }
}

// 共享进入可以并发，开启跟踪时用原子计数累计读者。
void shared_mutex_debug::_post_lock_shared()
{
  if (track) {
    ++nrlock;
  }
}

} // namespace ceph
