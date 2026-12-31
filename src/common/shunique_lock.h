// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_COMMON_SHUNIQUE_LOCK_H
#define CEPH_COMMON_SHUNIQUE_LOCK_H

#include <mutex>
#include <shared_mutex>
#include <system_error>

namespace ceph {
// This is a 'lock' class in the style of shared_lock and
// unique_lock. Like shared_mutex it implements both Lockable and
// SharedLockable.

// My rationale is thus: one of the advantages of unique_lock is that
// I can pass a thread of execution's control of a lock around as a
// parameter. So that methods further down the call stack can unlock
// it, do something, relock it, and have the lock state be known by
// the caller afterward, explicitly. The shared_lock class offers a
// similar advantage to shared_lock, but each class is one or the
// other. In Objecter we have calls that in most cases need /a/ lock
// on the shared mutex, and whether it's shared or exclusive doesn't
// matter. In some circumstances they may drop the shared lock and
// reacquire an exclusive one. This could be handled by passing both a
// shared and unique lock down the call stack. This is vexacious and
// shameful.

// Wanting to avoid heaping shame and vexation upon myself, I threw
// this class together.

// This class makes no attempt to support atomic upgrade or
// downgrade. I don't want either. Matt has convinced me that if you
// think you want them you've usually made a mistake somewhere. It is
// exactly and only a reification of the state held on a shared mutex.

// 用独占标签选择允许修改受保护数据的构造和取锁重载。
/// Acquire unique ownership of the mutex.
struct acquire_unique_t { };

// 用共享标签选择可与其他读者并存的取锁路径。
/// Acquire shared ownership of the mutex.
struct acquire_shared_t { };

// 调用点传入这两个常量即可指明模式，实际持锁结果由守卫记录。
constexpr acquire_unique_t acquire_unique { };
constexpr acquire_shared_t acquire_shared { };

// Objecter 按引用传递同一个守卫，内层换锁后，外层仍能按最终模式释放 rwlock。
template<typename Mutex>
class shunique_lock {
public:
  // 底层互斥量由调用方持有，所用的定时接口也须由该类型提供。
  typedef Mutex mutex_type;
  // 与只管理独占锁的标准守卫交接时保留同一把互斥量。
  typedef std::unique_lock<Mutex> unique_lock_type;
  // 共享持锁责任只能直接交给对应的共享守卫。
  typedef std::shared_lock<Mutex> shared_lock_type;

  // 空守卫可以接收移动赋值，尚无可供取锁的互斥量。
  shunique_lock() noexcept : m(nullptr), o(ownership::none) { }

  // We do not provide a default locking/try_locking constructor that
  // takes only the mutex, since it is not clear whether to take it
  // shared or unique. We explicitly require the use of lock_deferred
  // to prevent Nasty Surprises.

  // 先绑定互斥量，允许调用方稍后根据操作类型选择读锁或写锁。
  shunique_lock(mutex_type& m, std::defer_lock_t) noexcept
    : m(&m), o(ownership::none) { }

  // 等到取得独占权才完成构造，后续可修改受保护的状态。
  shunique_lock(mutex_type& m, acquire_unique_t)
    : m(&m), o(ownership::none) {
    lock();
  }

  // Objecter 提交请求时先共享持有 rwlock，允许并发查找已有会话。
  shunique_lock(mutex_type& m, acquire_shared_t)
    : m(&m), o(ownership::none) {
    lock_shared();
  }

  // 按标签立即尝试一次，构造完成后调用方须用布尔转换确认是否持锁。
  template<typename AcquireType>
  shunique_lock(mutex_type& m, AcquireType at, std::try_to_lock_t)
    : m(&m), o(ownership::none) {
    try_lock(at);
  }

  // 当前线程须已独占持锁，直接接管解锁责任，避免再次阻塞在同一把锁上。
  shunique_lock(mutex_type& m, acquire_unique_t, std::adopt_lock_t)
    : m(&m), o(ownership::unique) {
    // You'd better actually have a lock, or I will find you and I
    // will hunt you down.
  }

  // 当前线程须已持有共享锁，标签决定析构时归还一个读者的份额。
  shunique_lock(mutex_type& m, acquire_shared_t, std::adopt_lock_t)
    : m(&m), o(ownership::shared) {
  }

  // 按指定时钟的绝对截止点尝试取锁，超时后守卫仍关联原互斥量。
  template<typename AcquireType, typename Clock, typename Duration>
  shunique_lock(mutex_type& m, AcquireType at,
		const std::chrono::time_point<Clock, Duration>& t)
    : m(&m), o(ownership::none) {
    try_lock_until(at, t);
  }

  // 相对等待时长的单位由 Period 给出，构造后仍需检查是否取锁成功。
  template<typename AcquireType, typename Rep, typename Period>
  shunique_lock(mutex_type& m, AcquireType at,
		const std::chrono::duration<Rep, Period>& dur)
    : m(&m), o(ownership::none) {
    try_lock_for(at, dur);
  }

  // 作用域退出时只归还当前仍由本守卫持有的锁，模式可能已被下层调用改变。
  ~shunique_lock() {
    switch (o) {
    case ownership::none:
      // 延迟取锁、尝试失败、显式解锁或移交后都无需访问互斥量。
      return;
    case ownership::unique:
      // 结束独占访问，让其他读者或写者有机会取得锁。
      m->unlock();
      break;
    case ownership::shared:
      // 只退出本次共享访问，其他读者仍可继续持锁。
      m->unlock_shared();
      break;
    }
  }

  // 禁止复制构造和复制赋值，避免两个守卫为同一次取锁各解锁一次。
  shunique_lock(shunique_lock const&) = delete;
  shunique_lock& operator=(shunique_lock const&) = delete;

  // 用空状态换出源守卫的关联和模式，源对象析构时便不会解锁。
  shunique_lock(shunique_lock&& l) noexcept : shunique_lock() {
    swap(l);
  }

  // Objecter 重发常驻请求时把独占守卫移入这里，交接期间持续持锁。
  shunique_lock(unique_lock_type&& l) noexcept {
    // 先读取持锁标志，延迟取锁的源守卫也可能带有非空指针。
    if (l.owns_lock())
      o = ownership::unique;
    else
      o = ownership::none;
    // 解除源守卫的关联，底层互斥量保持原状态。
    m = l.release();
  }

  // 接收标准共享守卫时，只有实际持锁才承担退出共享访问的责任。
  shunique_lock(shared_lock_type&& l) noexcept {
    if (l.owns_lock())
      o = ownership::shared;
    else
      o = ownership::none;
    // 在读取持锁标志后再脱离源守卫，避免丢失共享模式。
    m = l.release();
  }

  // 临时守卫换走目标的旧状态，在本句结束时按旧模式解锁。
  shunique_lock& operator=(shunique_lock&& l) noexcept {
    shunique_lock(std::move(l)).swap(*this);
    return *this;
  }

  // 接收标准独占守卫的状态，原先持有的锁由交换后的临时对象归还。
  shunique_lock& operator=(unique_lock_type&& l) noexcept {
    shunique_lock(std::move(l)).swap(*this);
    return *this;
  }

  // 接收标准共享守卫，即使源未持锁也会替换并清理目标的旧状态。
  shunique_lock& operator=(shared_lock_type&& l) noexcept {
    shunique_lock(std::move(l)).swap(*this);
    return *this;
  }

  // 请求独占访问，原先持共享锁的调用方须先解锁，并在重取后复查数据。
  void lock() {
    lockable();
    // 底层等待正常返回后才记为独占，抛出异常时仍未持锁。
    m->lock();
    o = ownership::unique;
  }

  // 以读者身份等待，供 Objecter 在限流等待结束后恢复原来的共享访问。
  void lock_shared() {
    lockable();
    // 取得读锁后才承担与之配对的共享解锁责任。
    m->lock_shared();
    o = ownership::shared;
  }

  // 让按标签取锁的调用方沿用无参接口的独占语义。
  void lock(ceph::acquire_unique_t) {
    lock();
  }

  // 共享标签将等待交给读锁接口，避免无参调用取得独占权。
  void lock(ceph::acquire_shared_t) {
    lock_shared();
  }

  // 立即尝试独占，守卫本身不可用时由前置检查抛错。
  bool try_lock() {
    lockable();
    // 只有底层确认成功，调用方才能据此进入写临界区。
    if (m->try_lock()) {
      o = ownership::unique;
      return true;
    }
    // 未取得锁时保留关联，允许稍后重试。
    return false;
  }

  // 立即尝试加入读者，失败时无需配对解锁。
  bool try_lock_shared() {
    lockable();
    // 成功后布尔转换为真，独占查询 owns_lock() 仍为假。
    if (m->try_lock_shared()) {
      o = ownership::shared;
      return true;
    }
    return false;
  }

  // 将独占尝试的结果直接返回给按标签选择模式的调用方。
  bool try_lock(ceph::acquire_unique_t) {
    return try_lock();
  }

  // 共享尝试的结果取自读锁接口，不能用独占查询代替。
  bool try_lock(ceph::acquire_shared_t) {
    return try_lock_shared();
  }

  // 以 dur 为本次独占等待的相对时长，原样传递计数和时间单位。
  template<typename Rep, typename Period>
  bool try_lock_for(const std::chrono::duration<Rep, Period>& dur) {
    lockable();
    // 超时未取得独占权就返回假，原关联仍可用于下一次尝试。
    if (m->try_lock_for(dur)) {
      o = ownership::unique;
      return true;
    }
    return false;
  }

  // 在给定相对时长内尝试取得共享锁，等待由底层互斥量执行。
  template<typename Rep, typename Period>
  bool try_lock_shared_for(const std::chrono::duration<Rep, Period>& dur) {
    lockable();
    // 只有成功加入读者才记录共享模式，超时不会增加解锁责任。
    if (m->try_lock_shared_for(dur)) {
      o = ownership::shared;
      return true;
    }
    return false;
  }

  // 独占标签沿用调用方给出的相对时长。
  template<typename Rep, typename Period>
  bool try_lock_for(ceph::acquire_unique_t,
		    const std::chrono::duration<Rep, Period>& dur) {
    return try_lock_for(dur);
  }

  // 共享标签把同一等待时长交给读锁路径。
  template<typename Rep, typename Period>
  bool try_lock_for(ceph::acquire_shared_t,
		    const std::chrono::duration<Rep, Period>& dur) {
    return try_lock_shared_for(dur);
  }

  // 按绝对截止点等待独占权，多次传入同一时刻不会重新计算等待预算。
  template<typename Clock, typename Duration>
  bool try_lock_until(const std::chrono::time_point<Clock, Duration>& time) {
    lockable();
    // 以底层返回值判定是否持锁，未取得时保留未持锁状态。
    if (m->try_lock_until(time)) {
      o = ownership::unique;
      return true;
    }
    return false;
  }

  // 按 Clock 的绝对时刻等待共享访问，Duration 表示时间点的精度。
  template<typename Clock, typename Duration>
  bool try_lock_shared_until(const std::chrono::time_point<Clock,
			     Duration>& time) {
    lockable();
    // 先确认底层已取得读锁，再登记后续应使用共享解锁。
    if (m->try_lock_shared_until(time)) {
      o = ownership::shared;
      return true;
    }
    // 截止时仍未取得读锁可直接重试，此时显式解锁会抛错。
    return false;
  }

  // 独占分支直接转交截止点，保留调用方选定的时钟。
  template<typename Clock, typename Duration>
  bool try_lock_until(ceph::acquire_unique_t,
		      const std::chrono::time_point<Clock, Duration>& time) {
    return try_lock_until(time);
  }

  // 共享分支沿用原截止点，返回是否已经取得读锁。
  template<typename Clock, typename Duration>
  bool try_lock_until(ceph::acquire_shared_t,
		      const std::chrono::time_point<Clock, Duration>& time) {
    return try_lock_shared_until(time);
  }

  // Only have a single unlock method. Otherwise we'd be building an
  // Acme lock class suitable only for ravenous coyotes desparate to
  // devour a road runner. It would be bad. It would be disgusting. It
  // would be infelicitous as heck. It would leave our developers in a
  // state of seeming safety unaware of the yawning chasm of failure
  // that had opened beneath their feet that would soon transition
  // into a sickening realization of the error they made and a brief
  // moment of blinking self pity before their program hurled itself
  // into undefined behaviour and plummeted up the stack with core
  // dumps trailing behind it.

  // 释放当前模式的锁并保留关联，Objecter 可在等待限流额度时让出 rwlock。
  void unlock() {
    switch (o) {
    case ownership::none:
      // 显式解锁要求实际持锁，重复调用会抛出此错误，即使仍有关联也一样。
      throw std::system_error((int)std::errc::resource_deadlock_would_occur,
			      std::generic_category());
      break;

    case ownership::unique:
      // 独占期间的修改完成后，解除对其他读写者的排斥。
      m->unlock();
      break;

    case ownership::shared:
      // 会话缺失时让出读锁，其他线程可能先建好会话，独占重取后须再查表。
      m->unlock_shared();
      break;
    }
    // 底层解锁返回后清除模式，避免析构再次归还同一次持锁。
    o = ownership::none;
  }

  // Setters

  // 关联指针与模式成对交换，双方随后各自负责接手的锁，期间无需解锁。
  void swap(shunique_lock& u) noexcept {
    std::swap(m, u.m);
    std::swap(o, u.o);
  }

  // 只交出指针，若当前持锁，调用方须事先记住模式并负责匹配的解锁。
  mutex_type* release() noexcept {
    o = ownership::none;
    mutex_type* tm = m;
    // 清空关联后本守卫不能再直接取锁，原本未关联时返回空指针。
    m = nullptr;
    return tm;
  }

  // Ideally I'd rather make a move constructor for std::unique_lock
  // that took a shunique_lock, but obviously I can't.
  // 将独占责任交还标准守卫，供 Objecter 重发结束后继续使用原来的独占锁。
  unique_lock_type release_to_unique() {
    if (o == ownership::unique) {
      // 由新守卫接管已持有的锁，交接中没有其他线程可插入的解锁间隙。
      o = ownership::none;
      unique_lock_type tu(*m, std::adopt_lock);
      m = nullptr;
      return tu;
    } else if (o == ownership::none) {
      // 仅转移关联，调用前须确保 m 非空，默认空守卫也会先进入此分支。
      unique_lock_type tu(*m, std::defer_lock);
      m = nullptr;
      return tu;
    } else if (m == nullptr) {
      // 前面已排除未持锁状态，正常的共享持锁状态必有关联。
      return unique_lock_type();
    }
    // 持有共享锁时拒绝交成独占锁，原守卫仍负责共享解锁。
    throw std::system_error((int)std::errc::operation_not_permitted,
			    std::generic_category());
  }

  // 把共享持锁责任或未持锁的关联移给标准共享守卫。
  shared_lock_type release_to_shared() {
    if (o == ownership::shared) {
      // 接管已有的读锁，避免同一线程再申请一次共享访问。
      o = ownership::none;
      shared_lock_type ts(*m, std::adopt_lock);
      m = nullptr;
      return ts;
    } else if (o == ownership::none) {
      // 延迟取锁仍需有效的互斥量引用，后面的判空无法保护此处的解引用。
      shared_lock_type ts(*m, std::defer_lock);
      m = nullptr;
      return ts;
    } else if (m == nullptr) {
      // 此处仅剩独占模式，正常持锁时指针不会为空。
      return shared_lock_type();
    }
    // 独占权不能直接降为共享权，抛错后仍由本守卫持有独占锁。
    throw std::system_error((int)std::errc::operation_not_permitted,
			    std::generic_category());
    return shared_lock_type();
  }

  // Getters

  // Note that this returns true if the lock UNIQUE, it will return
  // false for shared
  // Objecter 查不到会话时用此判断能否写入会话表，共享持锁也会返回假。
  bool owns_lock() const noexcept {
    return o == ownership::unique;
  }

  // 仅报告共享模式，调用方可据此判断修改前是否需要放锁重取。
  bool owns_lock_shared() const noexcept {
    return o == ownership::shared;
  }

  // If you want to make sure you have a lock of some sort on the
  // mutex, just treat as a bool.
  // 只需读取会话表时两种持锁方式都满足前提，单有关联则不够。
  explicit operator bool() const noexcept {
    return o != ownership::none;
  }

  // 供调用方核对守卫关联的是否为目标互斥量，显式解锁后仍返回原指针。
  mutex_type* mutex() const noexcept {
    return m;
  }

private:
  // 每次取锁前先验证本守卫的状态，无法据此检测同一线程的其他守卫。
  void lockable() const {
    // 默认构造或转出关联后没有取锁对象，即使尝试式接口也会抛错。
    if (m == nullptr)
      throw std::system_error((int)std::errc::operation_not_permitted,
			      std::generic_category());
    // 已有任一持锁模式都拒绝再次取锁，避免在原锁上等待自己退出。
    if (o != ownership::none)
      throw std::system_error((int)std::errc::resource_deadlock_would_occur,
			      std::generic_category());
  }

  // 借用的互斥量须在守卫使用期间存活，指针非空仅代表已关联。
  mutex_type*	m;
  // 三种互斥状态分别表示无需解锁、需要独占解锁和需要共享解锁。
  enum struct ownership : uint8_t {
    none, unique, shared
      };
  // 记录本守卫当前的解锁责任，供取锁检查、查询和析构共同使用。
  ownership o;
};
} // namespace ceph

namespace std {
  // 此重载按值接收两个守卫，只交换形参，传入的持锁责任随形参析构而释放。
  template<typename Mutex>
  void swap(ceph::shunique_lock<Mutex> sh1,
	    ceph::shunique_lock<Mutex> sha) {
    sh1.swap(sha);
  }
} // namespace std

#endif // CEPH_COMMON_SHUNIQUE_LOCK_H
