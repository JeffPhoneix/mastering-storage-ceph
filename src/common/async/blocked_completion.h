// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat
 * Author: Adam C. Emerson <aemerson@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#ifndef CEPH_COMMON_ASYNC_BLOCKED_COMPLETION_H
#define CEPH_COMMON_ASYNC_BLOCKED_COMPLETION_H

/// \file common/async/blocked_completion.h
///
/// \brief A blocking `completion token`
///
/// This completion token will actually hard-block your thread. Do not
/// do so within an `io_context` thread.

#include <condition_variable>
#include <mutex>
#include <optional>

#include <boost/asio/async_result.hpp>
#include <boost/asio/disposition.hpp>

#include <boost/system/error_code.hpp>

#include "common/async/redirect_error.h"

namespace ceph::async {
/// A \ref `completion token` type that blocks the current thread
/// until the operation completes.
///
/// \warning Keep deadlocks in mind. Do not use in threads that expect
/// to be asynchronous.
// 将异步完成转换成当前线程的阻塞等待，须有其他执行路径能推进操作。
class use_blocked_t {
public:
  // 令牌本身无状态，每次发起单独分配等待状态。
  use_blocked_t() = default;

  /// Redirect the \ref `disposition` of the operation to a
  /// variable. (A `disposition` is a concept generalizing error codes
  /// and exceptions.)
  // 通过下标指定外部错误变量，避免阻塞端按状态抛出异常。
  template<boost::asio::disposition Disposition>
  auto operator [](Disposition& d) const {
    // 先由重定向层写回状态，阻塞层只等待剩余结果。
    return redirect_error(use_blocked_t{}, d);
  }
};

/// The archetypical instance of `use_blocked_t`
// 共享无状态令牌，不在多次调用间共享完成标志。
inline constexpr use_blocked_t use_blocked;

namespace detail {
// Obnoxiously repetitive, but it cuts down on the amount of
// copying/moving/splicing/concatenating of tuples I need to do.
// 多个普通结果共用一个元组，处理器借用发起线程的栈上状态。
template<typename ...Ts>
struct blocked_handler
{
  // 把结果槽和同步对象绑定到同一次等待。
  blocked_handler(std::optional<std::tuple<Ts...>>* vals, std::mutex* m,
		  std::condition_variable* cv, bool* done)
    : vals(vals), m(m), cv(cv), done(done) {
  }

  // 完成端一次性发布全部结果并唤醒调用者。
  template<typename ...Args>
  void operator ()(Args&& ...args) noexcept {
    // 完成参数个数必须匹配元组元素数。
    static_assert(sizeof...(Ts) == sizeof...(Args));
    // 与等待端检查完成条件使用同一互斥量。
    std::scoped_lock l(*m);
    // 按回调参数顺序填入结果，允许移动各个元素。
    *vals = std::tuple<Ts...>(std::forward<Args>(args)...);
    // 结果就绪后才设置完成标志。
    *done = true;
    // 持锁通知唯一等待者，解锁后它才能取值并销毁栈上同步对象。
    cv->notify_one();
  }

  //private:
  // 元组在收到回调之前保持空置。
  std::optional<std::tuple<Ts...>>* vals;
  // 保护元组和完成标志的一致性。
  std::mutex* m = nullptr;
  // 唤醒本次发起所阻塞的线程。
  std::condition_variable* cv = nullptr;
  // 记录回调是否到达，避免提前通知丢失。
  bool* done = nullptr;
};

// 有状态前缀时分开保存错误和多项业务结果。
template<boost::asio::disposition D, typename ...Ts>
struct blocked_handler<D, Ts...>
{
  // 绑定状态接收位置及本次等待的共享数据。
  blocked_handler(D* dispo, std::optional<std::tuple<Ts...>>* vals,
		  std::mutex* m, std::condition_variable* cv, bool* done)
    : dispo(dispo), vals(vals), m(m), cv(cv), done(done) {
  }

  // 首参承载完成状态，后续参数才装入返回元组。
  template<typename Arg0, typename... Args>
  void operator ()(Arg0&& arg0, Args&& ...args) noexcept {
    // 验证扣除状态后的结果数量。
    static_assert(sizeof...(Ts) == sizeof...(Args));
    // 在同一临界区发布状态、结果和完成标志。
    std::scoped_lock l(*m);
    // 移入状态供发起线程决定是否抛错。
    *dispo = std::move(arg0);
    // 即使状态表示失败也先保存回调给出的其余实参。
    *vals = std::tuple<Ts...>(std::forward<Args>(args)...);
    // 状态与元组均已写入后标记可读。
    *done = true;
    // 通知阻塞方重新检查谓词。
    cv->notify_one();
  }

  //private:
  // 指向发起栈上单独存放的错误或异常。
  D* dispo;
  // 结果元组排除首个状态参数。
  std::optional<std::tuple<Ts...>>* vals;
  // 保护状态、元组及完成标志。
  std::mutex* m = nullptr;
  // 只有发起本次操作的线程需要被唤醒。
  std::condition_variable* cv = nullptr;
  // 区分回调已完成和仅有默认状态的情形。
  bool* done = nullptr;
};

// 单个普通结果直接写入值槽，调用者无需解包元组。
template<typename T>
struct blocked_handler<T>
{
  // 借用单值存储和等待端同步对象。
  blocked_handler(std::optional<T>* val, std::mutex* m,
		  std::condition_variable* cv, bool* done)
    : val(val), m(m), cv(cv), done(done) {}

  // 将唯一实参转交阻塞线程。
  template<typename Arg>
  void operator ()(Arg&& arg) noexcept {
    // 与等待端互斥访问尚未构造的结果。
    std::scoped_lock l(*m);
    // 保持实参值类别填充可选值。
    *val = std::forward<Arg>(arg);
    // 值已就绪才允许等待方通过谓词。
    *done = true;
    // 通知后仍持锁到本次写入结束。
    cv->notify_one();
  }

  //private:
  // 允许结果类型无需在发起时默认构造。
  std::optional<T>* val;
  // 保护单值和完成标记。
  std::mutex* m = nullptr;
  // 供阻塞线程等待一次通知。
  std::condition_variable* cv = nullptr;
  // 提前完成时等待端可直接读到真值。
  bool* done = nullptr;
};

// 单值附带错误时保留两个独立槽，返回类型仍为单值。
template<boost::asio::disposition D, typename T>
struct blocked_handler<D, T>
{
  // 将错误、结果和等待状态关联到本次发起。
  blocked_handler(D* dispo, std::optional<T>* val, std::mutex* m,
		  std::condition_variable* cv, bool* done)
    : dispo(dispo), val(val), m(m), cv(cv), done(done) {}

  // 一次回调同时接收状态和业务值。
  template<typename Arg0, typename Arg>
  void operator ()(Arg0&& arg0, Arg&& arg) noexcept {
    // 防止等待方看到只写入一半的结果。
    std::scoped_lock l(*m);
    // 先保存等待方要检查的状态。
    *dispo = std::move(arg0);
    // 将单个业务值移入结果槽。
    *val = std::move(arg);
    // 两项写入结束后允许等待方继续。
    *done = true;
    // 唤醒调用者，由调用者解释状态。
    cv->notify_one();
  }

  //private:
  // 首参的落点，独立于返回值。
  D* dispo;
  // 单值结果的延迟构造位置。
  std::optional<T>* val;
  // 保护状态、结果和完成谓词。
  std::mutex* m = nullptr;
  // 通知当前阻塞的发起线程。
  std::condition_variable* cv = nullptr;
  // 指示两个槽的写入已经结束。
  bool* done = nullptr;
};

// 无参数完成只需发布完成标志。
template<>
struct blocked_handler<void>
{
  // 仅借用同步对象，不为结果分配存储。
  blocked_handler(std::mutex* m, std::condition_variable* cv, bool* done)
    : m(m), cv(cv), done(done) {}

  // 接收不带任何实参的完成通知。
  void operator ()() noexcept {
    // 与等待线程同步完成标志的读写。
    std::scoped_lock l(*m);
    // 记录已经完成，使先回调后等待也能返回。
    *done = true;
    // 唤醒唯一等待线程。
    cv->notify_one();
  }

  // 保护完成条件的检查和修改。
  std::mutex* m = nullptr;
  // 等待方用此条件变量释放锁并休眠。
  std::condition_variable* cv = nullptr;
  // 只记录通知是否到达，不携带错误。
  bool* done = nullptr;
};

// 只有状态参数时发起线程最终返回空值或抛错。
template<boost::asio::disposition D>
struct blocked_handler<D>
{
  // 绑定状态位置与等待所需的同步对象。
  blocked_handler(D* dispo, std::mutex* m,
		  std::condition_variable* cv, bool* done)
    : dispo(dispo), m(m), cv(cv), done(done) {}

  // 接收错误码或异常指针作为唯一完成参数。
  template<typename Arg0>
  void operator ()(Arg0&& arg0) noexcept {
    // 锁住状态与谓词，避免阻塞端提前读取。
    std::scoped_lock l(*m);
    // 将完成状态移交到发起线程的栈上。
    *dispo = std::move(arg0);
    // 状态有效后才发布完成标志。
    *done = true;
    // 通知等待者检查刚写入的状态。
    cv->notify_one();
  }

  //private:
  // 存放决定是否抛错的唯一参数。
  D* dispo;
  // 串行化状态和完成标志的发布与读取。
  std::mutex* m = nullptr;
  // 负责唤醒等待本次状态的线程。
  std::condition_variable* cv = nullptr;
  // 使成功状态也能与尚未完成区分。
  bool* done = nullptr;
};

// 将多个普通完成参数转换为阻塞调用的元组返回值。
template<typename... Ts>
class blocked_result
{
public:
  // 选择将全部实参写入元组的回调。
  using completion_handler_type = blocked_handler<Ts...>;
  // 元素顺序与完成签名一致。
  using return_type = std::tuple<Ts...>;

  // 在当前栈帧保留等待所需对象直到唯一回调发布结果。
  template<typename Initiation, typename... Args>
  static return_type initiate(Initiation&& init,
			      use_blocked_t,
			      Args&& ...args) {
    // 结果类型同时决定回调要填充的存储。
    using ttype = std::tuple<Ts...>;
    // 等真正完成时才构造元组内容。
    std::optional<ttype> vals;
    // 此锁只协调本次调用和它的回调。
    std::mutex m;
    // 用条件变量等待，不在当前线程驱动事件循环。
    std::condition_variable cv;
    // 初始未完成，允许发起函数在返回前就调用处理器。
    bool done = false;
    // 单值和空值由更具体的特化处理。
    static_assert(std::tuple_size_v<ttype> > 1);

    // 未持锁发起操作，避免同步回调尝试重取本线程已持有的锁。
    std::move(init)(completion_handler_type(&vals, &m, &cv, &done),
		    std::forward<Args>(args)...);

    // 发起返回后再与完成端同步。
    std::unique_lock l(m);
    // 等待会临时放锁，重获锁时复查标志以应对虚假唤醒。
    cv.wait(l, [&done]() { return done; });
    // 此时元组已填好，可在栈帧退出前移出。
    return std::move(*vals);
  }

  // 禁止复制或移动适配对象，等待状态只属于一次发起。
  blocked_result(const blocked_result&) = delete;
  blocked_result& operator =(const blocked_result&) = delete;
  blocked_result(blocked_result&&) = delete;
  blocked_result& operator =(blocked_result&&) = delete;
};

// 多结果带状态时阻塞端先解释状态再返回元组。
template<boost::asio::disposition D, typename... Ts>
class blocked_result<D, Ts...>
{
public:
  // 使用能拆分首参的处理器。
  using completion_handler_type = blocked_handler<D, Ts...>;
  // 返回类型中不包含错误通道。
  using return_type = std::tuple<Ts...>;

  // 保持状态槽和结果元组存活到回调结束。
  template<typename Initiation, typename... Args>
  static return_type initiate(Initiation&& init,
			      use_blocked_t,
			      Args&& ...args) {
    // 用其余参数确定元组布局。
    using ttype = std::tuple<Ts...>;
    // 结果槽在回调到达前没有值。
    std::optional<ttype> vals;
    // 单独保存可能需要抛出的状态。
    D dispo;
    // 同一把锁保护状态、结果和完成条件。
    std::mutex m;
    // 为本次阻塞调用提供唤醒点。
    std::condition_variable cv;
    // 不能用错误值代替是否完成的判断。
    bool done = false;
    // 除状态外应当还有多个普通结果。
    static_assert(std::tuple_size_v<ttype> > 1);

    // 将栈上状态地址交给回调，发起期间不占用互斥量。
    std::move(init)(completion_handler_type(&dispo, &vals, &m, &cv, &done),
		    std::forward<Args>(args)...);

    // 取得回调发布结果所用的锁。
    std::unique_lock l(m);
    // 只有完成标志成立才读取状态和元组。
    cv.wait(l, [&done]() { return done; });
    // 对照该状态类型的无错值判定是否可以返回。
    if (dispo != boost::asio::no_error) {
      // 在等待线程按状态类型抛错，栈展开时释放锁和暂存结果。
      boost::asio::disposition_traits<D>::throw_exception(dispo);
    }
    // 成功才移出不含状态的业务结果。
    return std::move(*vals);
  }

  // 保持本次阻塞适配的身份唯一。
  blocked_result(const blocked_result&) = delete;
  blocked_result& operator =(const blocked_result&) = delete;
  blocked_result(blocked_result&&) = delete;
  blocked_result& operator =(blocked_result&&) = delete;
};

// 单个普通参数直接成为阻塞返回值。
template<typename T>
class blocked_result<T>
{
public:
  // 使用只填写单值的处理器。
  using completion_handler_type = blocked_handler<T>;
  // 调用者取得原始值类型。
  using return_type = T;

  // 在回调与发起线程之间交接一个结果。
  template<typename Initiation, typename... Args>
  static return_type initiate(Initiation&& init,
			      use_blocked_t,
			      Args&& ...args) {
    // 等回调写入时再构造值。
    std::optional<T> val;
    // 用本次调用独有的锁保护返回槽。
    std::mutex m;
    // 阻塞线程在此等待回调通知。
    std::condition_variable cv;
    // 将尚未完成与已返回默认值区分开。
    bool done = false;

    // 发起时把值槽地址交给处理器，允许回调同步到达。
    std::move(init)(completion_handler_type(&val, &m, &cv, &done),
		    std::forward<Args>(args)...);

    // 取锁后才能判断是否仍需休眠。
    std::unique_lock l(m);
    // 检查谓词以兼容提前完成和虚假唤醒。
    cv.wait(l, [&done]() { return done; });
    // 在本地结果槽销毁前移交值。
    return std::move(*val);
  }

  // 单值适配不提供复制或移动入口。
  blocked_result(const blocked_result&) = delete;
  blocked_result& operator =(const blocked_result&) = delete;
  blocked_result(blocked_result&&) = delete;
  blocked_result& operator =(blocked_result&&) = delete;
};

// 带状态的单值操作在等待线程选择抛错或返回业务值。
template<boost::asio::disposition D, typename T>
class blocked_result<D, T>
{
public:
  // 选择分别接收状态和值的处理器。
  using completion_handler_type = blocked_handler<D, T>;
  // 首个状态不计入返回类型。
  using return_type = T;

  // 发起并等待两个槽均完成写入。
  template<typename Initiation, typename... Args>
  static return_type initiate(Initiation&& init,
			      use_blocked_t,
			      Args&& ...args) {
    // 保存错误码或异常指针。
    D dispo;
    // 单个结果独立存放，失败时可随栈帧销毁。
    std::optional<T> val;
    // 保护状态与结果的一致可见性。
    std::mutex m;
    // 等待唯一处理器的通知。
    std::condition_variable cv;
    // 发起前清除本次等待的完成条件。
    bool done = false;

    // 在加锁前将两个存储位置交给完成端。
    std::move(init)(completion_handler_type(&dispo, &val, &m, &cv, &done),
		    std::forward<Args>(args)...);

    // 持锁读取回调发布的标记。
    std::unique_lock l(m);
    // 未完成时放锁等待，返回时已重新持锁。
    cv.wait(l, [&done]() { return done; });
    // 仅成功状态允许取出业务值。
    if (dispo != boost::asio::no_error) {
      // 由状态特征在调用线程抛出对应异常。
      boost::asio::disposition_traits<D>::throw_exception(dispo);
    }
    // 成功后把单值移给调用者。
    return std::move(*val);
  }

  // 禁止复制或移动这类阻塞结果适配。
  blocked_result(const blocked_result&) = delete;
  blocked_result& operator =(const blocked_result&) = delete;
  blocked_result(blocked_result&&) = delete;
  blocked_result& operator =(blocked_result&&) = delete;
};

// 无参数等待以回调到达作为唯一返回条件。
template<>
class blocked_result<void>
{
public:
  // 选择只发布完成标志的处理器。
  using completion_handler_type = blocked_handler<void>;
  // 完成后无需返回业务数据。
  using return_type = void;

  // 阻塞到无参数处理器被调用。
  template<typename Initiation, typename... Args>
  static return_type initiate(Initiation&& init,
			      use_blocked_t,
			      Args&& ...args) {
    // 用互斥量同步回调与等待者。
    std::mutex m;
    // 让调用线程休眠到完成通知到达。
    std::condition_variable cv;
    // 先设置未完成状态以接收可能内联的回调。
    bool done = false;

    // 不持锁启动，传给处理器的地址在等待期间保持有效。
    std::move(init)(completion_handler_type(&m, &cv, &done),
		    std::forward<Args>(args)...);

    // 发起后取得保护标志的锁。
    std::unique_lock l(m);
    // 谓词已成立时无需再次等待通知。
    cv.wait(l, [&done]() { return done; });
    // 正常结束时不携带结果。
    return;
  }

  // 无结果适配同样禁止复制移动。
  blocked_result(const blocked_result&) = delete;
  blocked_result& operator =(const blocked_result&) = delete;
  blocked_result(blocked_result&&) = delete;
  blocked_result& operator =(blocked_result&&) = delete;
};


// 只有状态时等待方只需决定正常返回还是抛错。
template<boost::asio::disposition D>
class blocked_result<D>
{
public:
  // 处理器只写入完成状态和标记。
  using completion_handler_type = blocked_handler<D>;
  // 状态由等待方消化，不作为普通返回值。
  using return_type = void;

  // 阻塞等待单个状态并在发起线程解释它。
  template<typename Initiation, typename... Args>
  static return_type initiate(Initiation&& init,
			      use_blocked_t,
			      Args&& ...args) {
    // 等回调提供可供判定的状态。
    D dispo;
    // 保护状态写入和完成条件。
    std::mutex m;
    // 为发起方提供休眠与恢复位置。
    std::condition_variable cv;
    // 回调到来之前不能根据状态推断成功。
    bool done = false;

    // 不持锁调用发起器，允许同步写回状态。
    std::move(init)(completion_handler_type(&dispo, &m, &cv, &done),
		    std::forward<Args>(args)...);

    // 取得与回调共用的互斥量。
    std::unique_lock l(m);
    // 等待条件成立后再读取状态。
    cv.wait(l, [&done]() { return done; });
    // 非无错值需要转换为异常。
    if (dispo != boost::asio::no_error) {
      // 在发起线程传播原操作失败。
      boost::asio::disposition_traits<D>::throw_exception(dispo);
    }
    // 成功时直接结束，无其他结果可取。
    return;
  }

  // 禁止在适配器之间复制或转移这次等待。
  blocked_result(const blocked_result&) = delete;
  blocked_result& operator =(const blocked_result&) = delete;
  blocked_result(blocked_result&&) = delete;
  blocked_result& operator =(blocked_result&&) = delete;
};

} // namespace detail
} // namespace ceph::async


namespace boost::asio {
// 将零参数完成签名映射到只等通知的实现。
template<typename R>
class async_result<ceph::async::use_blocked_t, R()>
  : public ceph::async::detail::blocked_result<void>
{
};

// 唯一参数是状态时选择可抛错的空返回实现。
template<typename R, disposition D>
class async_result<ceph::async::use_blocked_t, R(D)>
  : public ceph::async::detail::blocked_result<D>
{
};

// 唯一普通参数直接作为返回值。
template<typename R, typename Arg>
class async_result<ceph::async::use_blocked_t, R(Arg)>
  : public ceph::async::detail::blocked_result<Arg>
{
};

// 状态加单值签名只返回后一个参数。
template<typename R, disposition D, typename Arg>
class async_result<ceph::async::use_blocked_t, R(D, Arg)>
  : public ceph::async::detail::blocked_result<D, Arg>
{
};

// 多项普通参数由元组路径统一接收。
template<typename R, typename... Args>
class async_result<ceph::async::use_blocked_t, R(Args...)>
  : public ceph::async::detail::blocked_result<Args...>
{
};

// 首参是状态时先拆出它，再由剩余参数决定返回形式。
template<typename R, disposition D, typename... Args>
class async_result<ceph::async::use_blocked_t, R(D, Args...)>
  : public ceph::async::detail::blocked_result<D, Args...>
{
};
}

#endif // !CEPH_COMMON_ASYNC_BLOCKED_COMPLETION_H
