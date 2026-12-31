// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <condition_variable>
#include <mutex>
#include <optional>
#include <shared_mutex> // for std::shared_lock

#include <boost/asio/append.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <boost/intrusive_ptr.hpp>
#include <boost/intrusive/list.hpp>

#include "include/ceph_assert.h"

#include "common/async/completion.h"

namespace ceph::async::detail {

// 同步栈节点和异步完成对象共用请求接口，挂钩使两者可在同一队列排队。
struct LockRequest : public boost::intrusive::list_base_hook<> {
  // 允许通过请求基类析构派生对象。
  virtual ~LockRequest() {}
  // 按授权成功或取消的错误码通知具体等待者。
  virtual void complete(boost::system::error_code ec) = 0;
  // 批量通知中途抛错时，按节点各自的存储方式清理。
  virtual void destroy() = 0;
};

// 将锁状态和等待队列独立于外层对象保存，使已授予的锁句柄可继续解锁。
class SharedMutexImpl : public boost::intrusive_ref_counter<SharedMutexImpl> {
 public:
  // 最后一个引用释放时检查所有授权和排队请求是否已清空。
  ~SharedMutexImpl();

  // 异步申请独占权，完成时交付错误码和独占锁句柄。
  template <typename Mutex, typename CompletionToken>
  auto async_lock(Mutex& mtx, CompletionToken&& token);
  // 阻塞申请写锁，取消错误通过异常交给调用者。
  void lock();
  // 阻塞申请写锁，用输出参数区分获得授权与取消。
  void lock(boost::system::error_code& ec);
  // 仅在当前空闲时取得独占权，失败不排队。
  bool try_lock();
  // 归还写锁并优先交给下一位写者。
  void unlock();
  // 异步申请共享权，成功时交付已占一个读者名额的句柄。
  template <typename Mutex, typename CompletionToken>
  auto async_lock_shared(Mutex& mtx, CompletionToken&& token);
  // 以抛异常方式报告阻塞读锁申请的失败。
  void lock_shared();
  // 等到授予共享权或收到取消错误码。
  void lock_shared(boost::system::error_code& ec);
  // 不越过排队写者，无法立即取得共享权时返回假。
  bool try_lock_shared();
  // 归还一份共享权，必要时把授权交给队首请求。
  void unlock_shared();
  // 取消仍在两个队列内的请求，已授予的锁由持有者归还。
  void cancel();

 private:
  // 同一种侵入式链表用于排队和暂存已摘下的通知批次。
  using RequestList = boost::intrusive::list<LockRequest>;

  // 读者因独占、写者等待或读者已满而在此排队。
  RequestList shared_queue; //< requests waiting on a shared lock
  // 写者从队尾加入，队首在下一次独占交接时优先获准。
  RequestList exclusive_queue; //< requests waiting on an exclusive lock

  /// lock state encodes the number of shared lockers, or 'max' for exclusive
  // 用十六位状态同时表示读者数和独占哨兵。
  using LockState = uint16_t;
  // 零表示无读者也无写者，可以授予独占权。
  static constexpr LockState Unlocked = 0;
  // 最大值专门表示一位写者独占，不能作读者计数。
  static constexpr LockState Exclusive = std::numeric_limits<LockState>::max();
  // 读者最多占用独占哨兵之前的数值。
  static constexpr LockState MaxShared = Exclusive - 1;
  // 初始空闲，已授权但回调尚未执行的请求也计入状态。
  LockState state = Unlocked; //< current lock state

  // 内部互斥量串行化授权判断、计数与排队，业务读写期间不持续占用它。
  std::mutex mutex; //< protects lock state and wait queues

  // 对已从共享队列或独占队列摘下的一批请求交付同一结果。
  void complete(RequestList&& requests, boost::system::error_code ec);
};

// sync requests live on the stack and wait on a condition variable
// 阻塞调用在栈上保留请求，正常收到结果后才退出作用域。
class SyncRequest : public LockRequest {
  // 每个同步请求只唤醒自己的等待线程。
  std::condition_variable cond;
  // 未赋值代表仍在等待，已赋值的零错误码代表授权成功。
  std::optional<boost::system::error_code> ec;
 public:
  // 让出内部互斥量等待结果，返回之前重新取得该锁。
  boost::system::error_code wait(std::unique_lock<std::mutex>& lock) {
    // return the error code once its been set
    // 判断是否已有结果，不能用错误码非零作为完成条件。
    cond.wait(lock, [this] { return ec; });
    // 由上层决定直接返回错误码还是转成异常。
    return *ec;
  }
  // 将本次授权或取消的结果写入节点并通知等待线程。
  void complete(boost::system::error_code ec) override {
    // 单个交接持锁写入，批量通知在锁外写入，后者与等待谓词读取之间缺少同一把锁的保护。
    this->ec = ec;
    // 每个节点仅有一个阻塞调用需要通知。
    cond.notify_one();
  }
  // 异常清理不释放调用方的栈内存，也不补发完成通知。
  void destroy() override {
    // nothing, SyncRequests live on the stack
  }
};

// async requests use async::Completion to invoke a handler on its executor
// 根据读写模式把异步请求嵌入对应的完成对象。
template <typename Mutex, template <typename> typename Lock>
class AsyncRequest : public LockRequest {
  // 借用外层互斥量以构造句柄，排队时尚未持有业务锁。
  Mutex& mutex; //< mutex argument for lock guard
 public:
  // 保存发起请求的对象引用，待授权结果确定后再构造锁。
  explicit AsyncRequest(Mutex& mutex) : mutex(mutex) {}

  // 处理器同时接收错误码与可移动的锁句柄。
  using Signature = void(boost::system::error_code, Lock<Mutex>);
  // 把请求作为完成对象的基类，使队列可直接链接完成对象。
  using LockCompletion = Completion<Signature, AsBase<AsyncRequest>>;

  // 将排队请求转换为提交到关联执行器的完成操作。
  void complete(boost::system::error_code ec) override {
    // 从链表节点还原拥有处理器和执行器工作凭据的完成对象。
    auto r = static_cast<LockCompletion*>(this);
    // pass ownership of ourselves to post(). on error, pass an empty lock
    // 交出对象所有权，投递前由完成框架移走处理器并释放请求存储。
    post(std::unique_ptr<LockCompletion>{r}, ec,
         // 出错时只绑定实现，成功时接管已记账的授权，不能再次取锁。
         ec ? Lock{mutex, std::defer_lock} : Lock{mutex, std::adopt_lock});
  }
  // 批量通知抛错时销毁未投递的异步对象，不调用业务处理器。
  void destroy() override {
    // 按实际完成对象类型释放存储及其持有的处理器。
    delete static_cast<LockCompletion*>(this);
  }
};

// 实现销毁前应已归还全部权限并清空两类等待队列。
inline SharedMutexImpl::~SharedMutexImpl()
{
  // 有未归还的读写授权时不能安全销毁底层状态。
  ceph_assert(state == Unlocked);
  // 检查没有遗留仍链接到实现的读请求。
  ceph_assert(shared_queue.empty());
  // 检查没有仍在等待独占权的写请求。
  ceph_assert(exclusive_queue.empty());
}

// 在同一临界区决定异步写请求立即获得授权还是进入队尾。
template <typename Mutex, typename CompletionToken>
auto SharedMutexImpl::async_lock(Mutex& mtx, CompletionToken&& token)
{
  // 独占请求使用能归还写权限的锁句柄。
  using Request = AsyncRequest<Mutex, std::unique_lock>;
  // 完成令牌按错误码和独占句柄的签名适配。
  using Signature = typename Request::Signature;
  // 由令牌决定返回形式，实际启动时才执行授权判断。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler, Mutex& mtx) {
        // 取外层执行器用于直接投递或作为排队处理器的默认执行器。
        auto ex1 = mtx.get_executor();

        // 与解锁共用内部锁，避免判断忙碌后尚未排队就错过交接。
        std::lock_guard lock{mutex};

        // 默认构造的零错误码用于立即授权。
        boost::system::error_code ec;
        // 只有没有读者且没有写者时才可直接独占。
        if (state == Unlocked) {
          // 先占据独占状态，使回调运行前的其他申请也看到写锁已授予。
          state = Exclusive;

          // post a successful completion
          // 将已接管独占权的句柄随成功码一起投递，当前调用栈不执行处理器。
          boost::asio::post(ex1, boost::asio::append(std::move(handler),
                  ec, std::unique_lock{mtx, std::adopt_lock}));
        } else {
          // create a request and add it to the exclusive list
          // 忙碌时需要把处理器保存到能跨越本次调用的请求对象中。
          using LockCompletion = typename Request::LockCompletion;
          // 由完成框架分配对象并持有处理器，等待后续授权或取消。
          auto request = LockCompletion::create(ex1, std::move(handler), mtx);
          // 交出局部所有权并按到达顺序排入写队列，出队路径负责收尾。
          exclusive_queue.push_back(*request.release());
        }
      }, token, mtx);
}

// 将写锁申请的错误码转换为调用方可捕获的异常。
inline void SharedMutexImpl::lock()
{
  boost::system::error_code ec;
  // 复用同步写锁的授权和排队逻辑。
  lock(ec);
  // 被取消时抛出原始错误，调用者没有取得写权限。
  if (ec) {
    throw boost::system::system_error(ec);
  }
}

// 同步写者要么立即独占，要么阻塞到队首获准或被取消。
inline void SharedMutexImpl::lock(boost::system::error_code& ec)
{
  // 等待期间需要释放并重取内部锁，因此使用可解锁的守卫。
  std::unique_lock lock{mutex};

  // 空闲时直接授予独占权，无需创建等待节点。
  if (state == Unlocked) {
    state = Exclusive;
    // 成功时覆盖调用方可能传入的旧错误。
    ec.clear();
  } else {
    // 忙碌时由阻塞调用的栈保存请求和条件变量。
    SyncRequest request;
    // 先持锁入队，解锁路径才能在等待期间找到该写者。
    exclusive_queue.push_back(request);
    // 等待返回的是交接结果，成功时已完成授权，无需重新竞争。
    ec = request.wait(lock);
  }
}

// 非阻塞写申请只在本次检查时尝试占有。
inline bool SharedMutexImpl::try_lock()
{
  // 将空闲检查和改成独占放在同一临界区，避免多个写者同时成功。
  std::lock_guard lock{mutex};

  // 没有任何持有者时才能将零替换为独占哨兵。
  if (state == Unlocked) {
    state = Exclusive;
    return true;
  }
  // 竞争失败不登记等待请求。
  return false;
}

// 写者退出时优先转交独占权，无写者排队时再成批放行读者。
inline void SharedMutexImpl::unlock()
{
  // 暂存本轮已授权的节点，离开内部临界区后再通知。
  RequestList granted;
  {
    // 在内部锁下同时确定新状态和对应的出队集合。
    std::lock_guard lock{mutex};
    // 只有独占持有者可以走这条归还路径。
    ceph_assert(state == Exclusive);

    // 存在等待写者时保持独占状态，避免交接间隙读者插入。
    if (!exclusive_queue.empty()) {
      // grant next exclusive lock
      // 选取等待最早的写请求。
      auto& request = exclusive_queue.front();
      // 先摘除其原链接，再交给本轮通知列表。
      exclusive_queue.pop_front();
      granted.push_back(request);
    } else {
      // grant shared locks, if any
      // 先把队列长度转入十六位状态，队列为空时恢复空闲。
      state = shared_queue.size();
      // 此处比较的是转换后的状态，超出十六位表示范围的原长度可能已截断。
      if (state > MaxShared) {
        // 保留独占哨兵，只为本轮允许的读者数记账。
        state = MaxShared;
        // 定位本批末尾之后的第一个读请求。
        auto end = std::next(shared_queue.begin(), MaxShared);
        // 仅移出本批前缀，其余读者等待后续名额。
        granted.splice(granted.end(), shared_queue,
                       shared_queue.begin(), end, MaxShared);
      } else {
        // 此分支一次移出全部等待读者。
        granted.splice(granted.end(), shared_queue);
      }
    }
  }
  // 内部锁已释放，向本轮获准者交付成功码。
  complete(std::move(granted), boost::system::error_code{});
}

// 异步读申请同时受写者优先规则和共享计数上限约束。
template <typename Mutex, typename CompletionToken>
auto SharedMutexImpl::async_lock_shared(Mutex& mtx, CompletionToken&& token)
{
  // 选用共享锁句柄，让回调结束时可以归还一个名额。
  using Request = AsyncRequest<Mutex, std::shared_lock>;
  // 将完成令牌适配为接收错误码和共享句柄的处理器。
  using Signature = typename Request::Signature;
  // 在异步操作实际发起时检查状态并选择投递或排队。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler, Mutex& mtx) {
        // 取得互斥量执行器供立即完成和排队路径使用。
        auto ex1 = mtx.get_executor();

        // 同时保护写队列检查与读者计数，避免新读者越过已排队的写者。
        std::lock_guard lock{mutex};

        // 直接放行时传递零错误码。
        boost::system::error_code ec;
        // 写队列须为空，状态比较同时排除独占和读者已满两种情形。
        if (exclusive_queue.empty() && state < MaxShared) {
          // 先记入读者数，即使回调尚未运行也会阻止写者进入。
          state++;

          // 把已记账的共享权限交给回调，接管构造不会重复增加计数。
          boost::asio::post(ex1, boost::asio::append(std::move(handler),
                  ec, std::shared_lock{mtx, std::adopt_lock}));
        } else {
          // 暂时不能放行时用完成对象保留异步请求。
          using LockCompletion = typename Request::LockCompletion;
          // 将处理器移动到排队期间仍存活的对象中。
          auto request = LockCompletion::create(ex1, std::move(handler), mtx);
          // 把节点交给读队列，后续出队时负责投递或销毁。
          shared_queue.push_back(*request.release());
        }
      }, token, mtx);
}

// 阻塞申请一份共享权，并将取消错误转为异常。
inline void SharedMutexImpl::lock_shared()
{
  boost::system::error_code ec;
  // 复用带错误码的同步读申请。
  lock_shared(ec);
  // 出错时没有读者名额可归还，向上抛出对应异常。
  if (ec) {
    throw boost::system::system_error(ec);
  }
}

// 同步读者与异步读者遵循相同的准入条件。
inline void SharedMutexImpl::lock_shared(boost::system::error_code& ec)
{
  // 持锁完成判断和入队，条件等待期间暂时交出内部锁。
  std::unique_lock lock{mutex};

  // 不允许新读者越过等待写者，也不能递增到独占哨兵。
  if (exclusive_queue.empty() && state < MaxShared) {
    // 在内部锁下增加一个读者并清除旧错误。
    state++;
    ec.clear();
  } else {
    // 无法立即读取时由当前线程提供栈上节点。
    SyncRequest request;
    // 与异步读者一起排队，等待写者释放或读者名额腾出。
    shared_queue.push_back(request);
    // 重取内部锁后返回授权结果，取消时不占读者名额。
    ec = request.wait(lock);
  }
}

// 非阻塞读申请只在可以立即授权时增加计数。
inline bool SharedMutexImpl::try_lock_shared()
{
  // 与写者排队及其他读者占位共用内部互斥量。
  std::lock_guard lock{mutex};

  // 只有没有等待写者且读者尚未满额才能成功。
  if (exclusive_queue.empty() && state < MaxShared) {
    state++;
    return true;
  }
  // 未获得名额时直接返回，不在读队列留下请求。
  return false;
}

// 归还读者名额时在内部锁内完成单个请求的交接或递减计数。
inline void SharedMutexImpl::unlock_shared()
{
  // 防止其他读者同时把自己判作最后一位持有者。
  std::lock_guard lock{mutex};
  // 归还前必须至少有一位读者且状态不能是独占。
  ceph_assert(state != Unlocked && state <= MaxShared);

  // 只有最后一个读者退出才可将权限直接转给等待写者。
  if (state == 1 && !exclusive_queue.empty()) {
    // grant next exclusive lock
    // 在通知写者前切换到独占，阻止新的读申请。
    state = Exclusive;
    // 选择最早排队的写者，摘链后才可交付通知。
    auto& request = exclusive_queue.front();
    exclusive_queue.pop_front();
    // 此处仍持内部锁，同步等待者须等锁释放后才能返回。
    request.complete(boost::system::error_code{});
  // 满额时若没有写者等待，可把释放的名额直接转给队首读者。
  } else if (state == MaxShared && !shared_queue.empty() &&
             exclusive_queue.empty()) {
    // grant next shared lock
    // 读者一出一进，状态保持满额。
    auto& request = shared_queue.front();
    // 先从等待队列摘除，避免后续取消选中已获准的请求。
    shared_queue.pop_front();
    // 在锁内通知这一位读者成功接管名额。
    request.complete(boost::system::error_code{});
  } else {
    // 没有直接接替者时才减少读者数，减到零即空闲。
    state--;
  }
}

// 仅中止本轮摘下的等待请求，不撤销已经交付或已记账的授权。
inline void SharedMutexImpl::cancel()
{
  // 本地链表隔离此次取消与随后到达的请求。
  RequestList canceled;
  {
    // 在同一临界区取走两条队列，避免与解锁路径重复选中请求。
    std::lock_guard lock{mutex};
    // 先收集等待共享权的节点。
    canceled.splice(canceled.end(), shared_queue);
    // 再追加等待独占权的节点，当前持锁状态不变。
    canceled.splice(canceled.end(), exclusive_queue);
  }
  // 解开内部锁后统一报告操作中止，异步句柄不会接管权限。
  complete(std::move(canceled), boost::asio::error::operation_aborted);
}

// 对独占解锁或取消摘下的列表逐个通知，调用处已释放内部锁。
inline void SharedMutexImpl::complete(RequestList&& requests,
                                      boost::system::error_code ec)
{
  // 每轮消费队首，直到本批完成或投递抛出异常。
  while (!requests.empty()) {
    auto& request = requests.front();
    // 通知可能销毁请求对象，必须先断开侵入式链接。
    requests.pop_front();
    try {
      // 同步请求写入结果并唤醒线程，异步请求向执行器投递处理器。
      request.complete(ec);
    } catch (...) {
      // clean up any remaining completions and rethrow
      // 逐个摘除未通知的节点并按类型销毁，不回滚此前的授权。
      requests.clear_and_dispose([] (LockRequest *r) { r->destroy(); });
      // 继续向上抛出原异常，剩余请求不会再收到本批通知。
      throw;
    }
  }
}

} // namespace ceph::async::detail
