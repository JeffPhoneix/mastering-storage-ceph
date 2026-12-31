// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/circular_buffer.hh>

#include "crimson/common/log.h"

// 三个基类只提供选定模式的接口，必须通过所属 tri_mutex 的视图使用。
class read_lock {
public:
  // 返回的 future 成功完成时才取得一份读权限。
  seastar::future<> lock();
  // 归还通过这个视图取得的一份读权限。
  void unlock();
};

// 写视图允许同一对象上的多个写操作重叠。
class write_lock {
public:
  // 等待读者和独占者退出，并遵守已有等待次序。
  seastar::future<> lock();
  // 只归还本次写权限，其他写者仍可继续。
  void unlock();
};

// 独占视图用于不能与任何其他持有者重叠的操作。
class excl_lock {
public:
  // 成功后调用者是唯一持有者。
  seastar::future<> lock();
  // 结束独占并允许队首选择下一批模式。
  void unlock();
};

// 每个 ObjectContext 自带一把锁，由所属分片串行更新计数和队列，跨异步等待保留权限。
/// shared/exclusive mutual exclusion
///
/// Unlike reader/write lock, tri_mutex does not enforce the exclusive access
/// of write operations, on the contrary, multiple write operations are allowed
/// to hold the same tri_mutex at the same time. Here, what we mean is that we
/// can pipeline reads, and we can pipeline writes, but we cannot allow a read
/// while writes are in progress or a write while reads are in progress.
///
/// tri_mutex is based on seastar::shared_mutex, but instead of two kinds of
/// waiters, tri_mutex keeps track of three kinds of lock users:
/// - readers
/// - writers
/// - exclusive users
class tri_mutex : private read_lock,
                          write_lock,
                          excl_lock
{
public:
  // 新锁没有持有者，也没有排队请求。
  tri_mutex() = default;
#ifdef NDEBUG
  tri_mutex(const std::string &obj_str) : name() {}
#else
  tri_mutex(const std::string &obj_str) : name(obj_str) {
  }
#endif
  // 销毁前调用方必须归还所有已授予的权限。
  ~tri_mutex();

  // 返回借用的读视图，取视图本身不申请锁。
  read_lock& for_read() {
    return *this;
  }
  // 写视图与读视图共用同一队列。
  write_lock& for_write() {
    return *this;
  }
  // 独占视图也指向当前实例，不能比锁活得更久。
  excl_lock& for_excl() {
    return *this;
  }

  // for shared readers
  // 读申请遇到冲突或已有等待者时排队，队列中断会使 future 失败。
  seastar::future<> lock_for_read();
  // 仅尝试立即加入读者，失败时不排队。
  bool try_lock_for_read() noexcept;
  // 最后一个读者负责把锁交给队首。
  void unlock_for_read();
  // 独占者原地转成读者，此后按读模式释放。
  void demote_to_read();
  // 只统计已授予且未归还的读权限，包括回调尚未运行的份额。
  unsigned get_readers() const {
    return readers;
  }

  // for shared writers
  // 写者可共享写模式，但不能越过队中更早的申请。
  seastar::future<> lock_for_write();
  // 返回假时既未取得写权限，也未留下等待项。
  bool try_lock_for_write() noexcept;
  // 只有最后一份写权限归还后才能切换模式。
  void unlock_for_write();
  // 独占者保留一份写权限，可同时放行队首连续的写申请。
  void demote_to_write();
  // 写者数按已授予的份额计，不包含排队中的写申请。
  unsigned get_writers() const {
    return writers;
  }

  // for exclusive users
  // 首次加载对象元数据时可用独占模式隔离尚未填好的对象状态。
  seastar::future<> lock_for_excl();
  // 只有三种模式都无人持有时才立即授予独占权限。
  bool try_lock_for_excl() noexcept;
  // 完全放弃独占权限，后续若还需访问须重新申请。
  void unlock_for_excl();
  // 只查询当前是否独占，排队中的独占申请不置位。
  bool is_excl_acquired() const {
    return exclusively_used;
  }

  // 对象上下文据此判断是否仍有持有者，结果不区分访问模式。
  bool is_acquired() const;

  // PG 的 acting 集合变化时只中断仍在队中的申请，已获锁者由各自的管理器释放。
  /// pass the provided exception to any waiting waiters
  template<typename Exception>
  void abort(Exception ex) {
    // 按队列顺序逐个结束等待，不给后续新申请留下永久中断标记。
    while (!waiters.empty()) {
      auto& waiter = waiters.front();
      // 让对应 future 携带异常，跳过登记持锁模式的成功回调。
      waiter.pr.set_exception(std::make_exception_ptr(ex));
      // 已失败的申请必须出队，避免解锁时再次兑现同一个承诺。
      waiters.pop_front();
    }
  }

  std::string_view get_name() const{
    return name;
  }

private:
  // 每次授予读权限加一，归零才允许写入或独占。
  unsigned readers = 0;
  // 同批写者各占一份，任一份未释放都会挡住读者。
  unsigned writers = 0;
  // 独占期间两个共享计数都必须为零。
  bool exclusively_used = false;
  // 等待项记录申请模式，唤醒时还需要表示本批尚未选定模式。
  enum class type_t : uint8_t {
    // 连续的读申请可一起获得读权限。
    read,
    // 连续的写申请可一起获得写权限。
    write,
    // 即使下一项也要求独占，本批也只授予一项。
    exclusive,
    // 完全解锁后由队首决定模式，等待项本身不会申请此值。
    none,
  };
  // 降级时传入保留的模式，完全解锁时传入 none。
  void wake(type_t);
  // 每个排队申请独立保存完成通知和要取得的模式。
  struct waiter_t {
    // 把通知权移交给队列，申请者只取走关联的 future。
    waiter_t(seastar::promise<>&& pr, type_t type)
      : pr(std::move(pr)), type(type)
    {}
    // 正常授锁与异常中断共用这个一次性完成信号。
    seastar::promise<> pr;
    // 队首模式决定能否并入当前批次。
    type_t type;
  };
  // 三种申请按到达顺序共用队列，遇到不兼容的队首就停止放行。
  seastar::circular_buffer<waiter_t> waiters;
  const std::string name;
  // 允许各视图从私有基类转回持有实际状态的锁。
  friend class read_lock;
  friend class write_lock;
  friend class excl_lock;
  friend std::ostream& operator<<(std::ostream &lhs, const tri_mutex &rhs);
};

inline std::ostream& operator<<(std::ostream& os, const tri_mutex& tm)
{
  os << fmt::format("tri_mutex {} writers {} readers {}"
                    " exclusively_used {} waiters: {} address {}",
                    tm.get_name(), tm.get_writers(), tm.get_readers(),
                    tm.exclusively_used, tm.waiters.size(), fmt::ptr(&tm));
  return os;
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<tri_mutex> : fmt::ostream_formatter {};
#endif
