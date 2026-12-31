// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <map>
#include <string>
#include <vector>

#include <boost/asio/any_completion_handler.hpp>
#include <boost/asio/any_io_executor.hpp>
#include <boost/asio/associated_cancellation_slot.hpp>
#include <boost/asio/associator.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/cancellation_signal.hpp>
#include <boost/asio/deferred.hpp>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/co_composed.hpp>
#include <boost/intrusive/list.hpp>
#include <boost/system/error_code.hpp>

#include "librados/librados_asio.h"
#include "common/dout.h"

/// Concurrent io algorithms for data sharded across rados objects.
// 为分散在多个物理对象上的索引或日志提供有并发上限的批量操作。
// 队列和等待者由回调与协程共同修改，调用方需串行调度它们，桶索引的阻塞调用用串行执行器实现这一点。
namespace rgwrados::shard_io {

using boost::system::error_code;

/// Classify the result of a single shard operation.
// 单片回调决定本次结束、重新排队还是报告错误。
enum class Result { Success, Retry, Error };

namespace detail {

struct RevertibleWriteHandler;
struct RevertHandler;
struct WriteHandler;
struct ReadHandler;

} // namespace detail

/// Interface for async_writes() that can initiate write operations and
/// their inverse. The latter is used to restore the original state on
/// error or cancellation.
///
/// \see RadosRevertibleWriter
// 可补偿写要求调用方同时定义正向操作和撤销操作。
class RevertibleWriter : public DoutPrefixPipe {
 public:
  // 用统一执行器类型连接组合协程与分片回调。
  using executor_type = boost::asio::any_io_executor;
  // 将调用方提供的执行器暴露给异步框架。
  executor_type get_executor() const { return ex; }

  // 保存日志来源和执行器，具体分片由调度循环提供。
  RevertibleWriter(const DoutPrefixProvider& dpp, executor_type ex)
    : DoutPrefixPipe(dpp), ex(std::move(ex)) {}

  // 允许通过接口释放具体的可补偿写入器。
  virtual ~RevertibleWriter() {}

  /// Initiate an async write operation for the given shard object.
  // 启动一片写入，移交的处理器负责将该片移出在途队列。
  virtual void write(int shard, const std::string& object,
                     detail::RevertibleWriteHandler&& handler) = 0;

  /// Classify the result of a completed shard write operation.
  // 默认按错误码分类，具体写入器可将特定结果视为成功或重试。
  virtual Result on_complete(int shard, error_code ec) {
    return ec ? Result::Error : Result::Success;
  }

  /// Initiate an async operation to revert the side effects of write().
  /// Revert operations do not call on_complete() on completion.
  // 对判为成功的分片发起补偿，完成时不再经过正向分类。
  virtual void revert(int shard, const std::string& object,
                      detail::RevertHandler&& handler) = 0;

  void add_prefix(std::ostream& out) const override {
    out << "shard writer: ";
  }

 private:
  // 分片回调共用此执行器，队列操作本身没有额外加锁。
  executor_type ex;
};

/// Interface for async_writes() that can initiate write operations.
///
/// \see RadosWriter
// 普通批量写在单片出错后继续尝试其他分片，不提供补偿。
class Writer : public DoutPrefixPipe {
 public:
  // 以类型擦除的执行器适配不同调用上下文。
  using executor_type = boost::asio::any_io_executor;
  // 让写回调使用写入器绑定的执行器。
  executor_type get_executor() const { return ex; }

  // 创建时固定批量写的执行环境。
  Writer(const DoutPrefixProvider& dpp, executor_type ex)
    : DoutPrefixPipe(dpp), ex(std::move(ex)) {}

  // 通过基类指针释放派生写入器。
  virtual ~Writer() {}

  /// Initiate an async write operation for the given shard object.
  // 每次尝试都交出一个新的完成处理器，包括重试。
  virtual void write(int shard, const std::string& object,
                     detail::WriteHandler&& handler) = 0;

  /// Classify the result of a completed shard write operation. Returning
  /// Retry will trigger another write() and its corresponding on_complete().
  // 默认将非零错误视为失败，派生类可要求重新发起该片。
  virtual Result on_complete(int shard, error_code ec) {
    return ec ? Result::Error : Result::Success;
  }

  void add_prefix(std::ostream& out) const override {
    out << "shard writer: ";
  }

 private:
  // 保存普通写协程和回调共用的调度入口。
  executor_type ex;
};

/// Interface for async_reads() that can initiate read operations.
///
/// \see RadosReader
// 分片读取遇到首个确定错误会停止发新请求并取消其他在途读。
class Reader : public DoutPrefixPipe {
 public:
  // 读取接口接受调用方选择的执行器。
  using executor_type = boost::asio::any_io_executor;
  // 返回后续读操作与回调使用的执行器。
  executor_type get_executor() const { return ex; }

  // 将本批读取的执行环境和日志来源一起保存。
  Reader(const DoutPrefixProvider& dpp, executor_type ex)
    : DoutPrefixPipe(dpp), ex(std::move(ex)) {}

  // 允许通过读取接口销毁派生实现。
  virtual ~Reader() {}

  /// Initiate an async read operation for the given shard object.
  // 发起一片读取，具体实现负责安排结果的存放位置。
  virtual void read(int shard, const std::string& object,
                    detail::ReadHandler&& handler) = 0;

  /// Classify the result of a completed shard read operation. Returning
  /// Retry will trigger another read() and its corresponding on_complete().
  // 派生类可依据结果推进游标并要求重读同一片。
  virtual Result on_complete(int shard, error_code ec) {
    return ec ? Result::Error : Result::Success;
  }

  void add_prefix(std::ostream& out) const override {
    out << "shard reader: ";
  }

 private:
  // 保存分片读取使用的执行器，队列状态由组合操作维护。
  executor_type ex;
};

namespace detail {

// 每个分片只有一个链表挂钩，同一时刻只能处于一个队列。
struct Shard : boost::intrusive::list_base_hook<> {
  // 取消信号只发给当前分片绑定的异步操作。
  boost::asio::cancellation_signal signal;
  // 借用输入映射的迭代器，操作期间对应节点必须保持有效。
  std::map<int, std::string>::const_iterator iter;
  // 以映射键作为业务分片号，允许编号不连续。
  int id() const { return iter->first; }
  // 直接借用该分片的物理对象名。
  const std::string& object() const { return iter->second; }
};
// 侵入式队列仅重排节点，节点存储归协程内的数组所有。
using ShardList = boost::intrusive::list<Shard>;

// 按输入映射的顺序建立稳定的分片节点。
inline auto make_shards(const std::map<int, std::string>& objects)
  -> std::vector<Shard>
{
  // allocate the shards and assign an 'objects' iterator to each
  // 一次分配全部节点，避免排队后扩容使回调引用失效。
  auto shards = std::vector<Shard>(objects.size());
  auto s = shards.begin();
  // 同步推进映射和数组迭代器，为每个节点保留原始键值位置。
  for (auto o = objects.begin(); o != objects.end(); ++o, ++s) {
    s->iter = o;
  }
  return shards;
}

// handler that wakes the caller of async_wait()
// 保存一次等待的恢复入口，唤醒时移交所有权。
using WaitHandler = boost::asio::any_completion_handler<void()>;

// cancellation handler that forwards signals to all outstanding requests
// 挂起期间接收上游取消，并转发给每个仍在执行的分片。
struct WaitCancellation {
  // 待发送队列在可补偿写失败后改作撤销队列。
  ShardList& sending;
  // 只向已发出且尚未完成的操作转发取消。
  ShardList& outstanding;
  // 只有可补偿写传入成功列表，普通读写传空指针。
  ShardList* completed;
  // 与外层协程共享首个错误，取消不能覆盖既有失败。
  error_code& failure;
  // 终止式取消会阻止继续发送，包括尚未提交的补偿。
  bool& terminal;

  // 借用本轮等待所在协程的队列和状态，不复制在途请求。
  WaitCancellation(ShardList& sending, ShardList& outstanding,
                   ShardList* completed, error_code& failure, bool& terminal)
    : sending(sending), outstanding(outstanding), completed(completed),
      failure(failure), terminal(terminal) {}

  // 取消回调可能同步触发分片完成，遍历必须允许节点被移除。
  void operator()(boost::asio::cancellation_type type) {
    // 空取消信号不改变调度状态。
    if (type != boost::asio::cancellation_type::none) {
      // 即使已有失败，终止式取消仍可阻止后续补偿。
      if (!!(type & boost::asio::cancellation_type::terminal)) {
        terminal = true;
      }
      // 只在尚无失败时把取消记为整批结果。
      if (!failure) {
        failure = make_error_code(boost::asio::error::operation_aborted);
        // 可补偿写将已成功节点替换到发送队列，放弃未发的正向写。
        if (completed) {
          // for RevertibleWriter, schedule completed shards for reverts
          sending = std::move(*completed);
        }
      }

      // 从当前在途链表开始逐片转发取消。
      auto i = outstanding.begin();
      // the final completion may wake the calling coroutine and cause it
      // to return, so we can't safely access 'outstanding' from its stack
      // afterwards. use a local variable 'done' for the loop condition
      // 最后一次发信号可能销毁协程状态，先在局部保存终止条件。
      bool done = (i == outstanding.end());
      while (!done) {
        // emit() may dispatch the completion that removes i from outstanding
        // 取当前节点时先前移，回调可能立即摘除当前节点。
        auto& shard = *i++;
        done = (i == outstanding.end());
        // 发出信号后只用预先算好的局部条件决定是否继续。
        shard.signal.emit(type);
      }
    }
  }
};

// suspend the calling coroutine and capture a WaitHandler to resume it
// 将协程暂停到有新任务可发或全部在途操作结束。
template <typename CompletionToken>
auto async_wait(WaitHandler& wakeup, ShardList& sending, ShardList& outstanding,
                ShardList* completed, error_code& failure, bool& terminal,
                CompletionToken&& token)
{
  // 用无参完成签名保存恢复动作，错误由外部共享状态传递。
  return boost::asio::async_initiate<CompletionToken, void()>(
      [&, completed] (auto handler) {
        // 将恢复处理器移入协程持有的等待位置。
        wakeup = std::move(handler);
        // 从实际等待者获取上游取消槽。
        auto slot = boost::asio::get_associated_cancellation_slot(wakeup);
        // 只有连接了取消源才安装本轮转发器。
        if (slot.is_connected()) {
          slot.template emplace<WaitCancellation>(
              sending, outstanding, completed, failure, terminal);
        }
      }, token);
}

// 分片完成后判断是否有必要恢复发送循环。
inline void maybe_complete(WaitHandler& wakeup, ShardList& sending,
                           ShardList& outstanding, bool terminal)
{
  // 这里只判断是否值得唤醒，读循环恢复后还会检查首错，决定能否继续派发。
  const bool ready_to_send = !sending.empty() && !terminal;
  // 在途清零时必须唤醒，让协程有机会返回。
  const bool done_waiting = outstanding.empty();
  // 只有已经挂起的协程才需要调度恢复。
  if (wakeup && (ready_to_send || done_waiting)) {
    auto slot = boost::asio::get_associated_cancellation_slot(wakeup);
    // 先移除借用协程状态的取消处理器，避免恢复后仍被调用。
    slot.clear(); // remove async_wait()'s cancellation handler
    // 移交唯一的唤醒处理器，执行器可能立即恢复协程。
    boost::asio::dispatch(std::move(wakeup));
  }
}

// 可补偿写的正向回调按结果决定重试、保留或撤销。
struct RevertibleWriteHandler {
  // 借用业务实现分类本次完成结果。
  RevertibleWriter& writer;
  // 首次失败前保存待写节点，之后保存待撤销节点。
  ShardList& sending;
  // 回调进入时须从此队列释放一个并发名额。
  ShardList& outstanding;
  // 正常阶段保留所有判为成功的分片以备补偿。
  ShardList& completed;
  // 若协程因并发上限或收尾挂起，由此恢复。
  WaitHandler& waiter;
  // 首个失败同时决定后续发送的是正向写还是撤销。
  error_code& failure;
  // 终止状态禁止为迟到的成功结果安排新补偿。
  bool& terminal;
  // 引用这次回调唯一对应的分片节点。
  Shard& shard;

  // 声明关联执行器类型，供异步框架查询。
  using executor_type = boost::asio::any_io_executor;
  // 沿用写入器执行器处理共享队列。
  executor_type get_executor() const { return writer.get_executor(); }

  // 向异步框架声明该处理器支持分片级取消。
  using cancellation_slot_type = boost::asio::cancellation_slot;
  // 当前写只接收本节点信号转发的取消。
  cancellation_slot_type get_cancellation_slot() const noexcept {
    return shard.signal.slot();
  }

  // 完成时只依据错误分类，不使用返回的对象版本。
  void operator()(error_code ec, version_t = {}) {
    // 先解除在途链接，节点才可以加入其他队列。
    outstanding.erase(outstanding.iterator_to(shard));

    // 索引初始化把重名也归为成功，下面的补偿列表只看分类，无法区分既有分片和新建分片。
    const auto result = writer.on_complete(shard.id(), ec);
    switch (result) {
      case Result::Retry:
        ldpp_dout(&writer, 20) << "write on '" << shard.object()
            << "' needs retry: " << ec.message() << dendl;
        // 已经进入补偿阶段就不再重试正向写。
        if (!failure) {
          // reschedule the shard for sending
          sending.push_back(shard);
        }
        break;
      case Result::Success:
        // 批量写尚未失败时暂存成功节点，暂不执行撤销。
        if (!failure) {
          // track as 'completed' in case reverts are necessary
          completed.push_back(shard);
        // 失败后才成功的分片也需撤销，终止式取消除外。
        } else if (!terminal) {
          // add directly to 'sending' for revert
          sending.push_back(shard);
        }
        break;
      case Result::Error:
        ldpp_dout(&writer, 4) << "write on '" << shard.object()
            << "' failed: " << ec.message() << dendl;
        // 首个失败确定最终错误，后来的失败不能重建撤销队列。
        if (!failure) {
          failure = ec;
          // schedule completed shards for reverts
          // 丢弃未发出的正向任务，改为逐个撤销已成功的分片。
          sending = std::move(completed);
        }
        break;
    }

    // 全部队列更新完毕后才能恢复可能立即返回的协程。
    maybe_complete(waiter, sending, outstanding, terminal);
  }
}; // struct RevertibleWriteHandler

// 补偿只尝试一次，失败不会替换引发补偿的原始错误。
struct RevertHandler {
  // 借用原写入器提供执行器及分片上下文。
  RevertibleWriter& writer;
  // 待撤销节点仍可继续占用空出的并发名额。
  ShardList& sending;
  // 在途列表可能同时含正向写和补偿写。
  ShardList& outstanding;
  // 用原协程的等待入口通知补偿进度。
  WaitHandler& waiter;
  // 终止后仅等待在途请求结束。
  bool& terminal;
  // 此次补偿针对的节点在完成后不再排队。
  Shard& shard;

  // 补偿操作也按关联执行器派发。
  using executor_type = boost::asio::any_io_executor;
  // 使用原写入器指定的执行环境。
  executor_type get_executor() const { return writer.get_executor(); }

  // 声明补偿请求关联的取消槽类型。
  using cancellation_slot_type = boost::asio::cancellation_slot;
  // 补偿复用对应分片的取消信号。
  cancellation_slot_type get_cancellation_slot() const noexcept {
    return shard.signal.slot();
  }

  // 撤销完成后释放并发名额，不调用正向完成分类。
  void operator()(error_code ec, version_t = {}) {
    outstanding.erase(outstanding.iterator_to(shard));

    // 补偿失败仅记录，整批返回值仍反映首次失败。
    if (ec) {
      ldpp_dout(&writer, 4) << "revert on '" << shard.object()
          << "' failed: " << ec.message() << dendl;
    }

    // 允许继续发送其他撤销操作或完成收尾。
    maybe_complete(waiter, sending, outstanding, terminal);
  }
}; // struct RevertHandler

} // namespace detail

/// Try to apply concurrent write operations to the shard objects. Upon error
/// or partial/total cancellation, revert any operations that succeeded.
// 并发执行可补偿写，非空输入要求并发上限大于零。
template <boost::asio::completion_token_for<void(error_code)> CompletionToken>
auto async_writes(RevertibleWriter& writer,
                  const std::map<int, std::string>& objects,
                  size_t max_concurrent,
                  CompletionToken&& token)
{
  // 把各片回调和撤销阶段组合成一次错误码通知。
  return boost::asio::async_initiate<CompletionToken, void(error_code)>(
      boost::asio::co_composed<void(error_code)>(
          [] (auto state, RevertibleWriter& writer,
              const std::map<int, std::string>& objects,
              size_t max_concurrent) -> void
          {
            // 初始允许各级取消，后续补偿阶段会收窄可接受的取消类型。
            state.reset_cancellation_state(
                boost::asio::enable_total_cancellation());

            // initialize the shards array and schedule each for sending
            // 节点数组先于队列构造，保证链表析构前节点始终存活。
            auto shards = detail::make_shards(objects);
            // 开始时所有分片等待正向写，还没有在途或成功节点。
            detail::ShardList sending{shards.begin(), shards.end()};
            detail::ShardList outstanding;
            detail::ShardList completed;
            // 等待者、首次失败和终止标记跨多轮挂起共享。
            detail::WaitHandler waiter;
            error_code failure;
            bool terminal = false;

            // 每轮先填满并发窗口，再决定是否需要等待回调。
            for (;;) {
              // 非终止失败仍可发送，此时队列已经切换成补偿任务。
              while (!sending.empty() && !terminal) {
                // 正向写和撤销共用同一在途上限。
                if (outstanding.size() >= max_concurrent) {
                  // wait for the next completion before sending another
                  // 挂起时传入成功列表，让取消回调能立即安排撤销。
                  co_await detail::async_wait(
                      waiter, sending, outstanding, &completed,
                      failure, terminal, boost::asio::deferred);

                  // 若等待期间收到取消，后续补偿只允许被终止式取消打断。
                  if (!!state.cancelled()) {
                    // once partial/total cancellation is requested, only
                    // terminal cancellation can stop the reverts
                    state.reset_cancellation_state(
                        boost::asio::enable_terminal_cancellation());
                  }
                  // 恢复时队列可能已经换成补偿任务，必须重查循环条件。
                  continue; // recheck loop conditions
                }

                // prepare and send the next shard object operation
                // 从队首取出节点，发起异步操作前先登记为在途。
                detail::Shard& shard = sending.front();
                sending.pop_front();
                outstanding.push_back(shard);

                // 已有失败说明队首是需要撤销的成功分片。
                if (failure) {
                  // 撤销使用专门回调，避免把补偿结果再次登记为正向成功。
                  writer.revert(shard.id(), shard.object(),
                                detail::RevertHandler{
                                    writer, sending, outstanding,
                                    waiter, terminal, shard});
                } else {
                  // 正常写的回调可修改成功列表并切换到补偿阶段。
                  writer.write(shard.id(), shard.object(),
                               detail::RevertibleWriteHandler{
                                   writer, sending, outstanding, completed,
                                   waiter, failure, terminal, shard});
                }
              } // while (!sending.empty() && !terminal)

              // 没有可发任务且在途清零后才可销毁回调引用的状态。
              if (outstanding.empty()) {
                // nothing left to send or receive, we're done
                co_return failure;
              }

              // wait for outstanding completions
              // 队列暂空仍需等待，迟到的成功或重试可能生成新任务。
              co_await detail::async_wait(
                  waiter, sending, outstanding, &completed,
                  failure, terminal, boost::asio::deferred);

              // 在收尾等待期间取消也要切换到仅接受终止式取消。
              if (!!state.cancelled()) {
                state.reset_cancellation_state(
                    boost::asio::enable_terminal_cancellation());
              }
            } // for (;;)
            // unreachable
          }, writer),
      token, std::ref(writer), objects, max_concurrent);
} // async_writes(RevertibleWriter)

namespace detail {

// 普通写回调只记录首错，允许其他分片继续写或重试。
struct WriteHandler {
  // 借用实际写入器判断是否需要重试。
  Writer& writer;
  // 保存还未尝试和重新排队的节点。
  ShardList& sending;
  // 已提交节点留在此处直到回调开始。
  ShardList& outstanding;
  // 协程挂起后通过此入口恢复。
  WaitHandler& waiter;
  // 已记录的错误不阻止普通写继续分发。
  error_code& failure;
  // 终止式取消才会阻止继续取出待写节点。
  bool& terminal;
  // 回调借用数组中的当前分片。
  Shard& shard;

  // 通过关联类型向异步框架提供执行器。
  using executor_type = boost::asio::any_io_executor;
  // 回调在写入器指定的执行环境中调度。
  executor_type get_executor() const { return writer.get_executor(); }

  // 声明当前写请求关联的取消槽类型。
  using cancellation_slot_type = boost::asio::cancellation_slot;
  // 将取消限定在本次写入的分片。
  cancellation_slot_type get_cancellation_slot() const noexcept {
    return shard.signal.slot();
  }

  // 根据业务结果重排队列，不消费对象版本。
  void operator()(error_code ec, version_t = {}) {
    // 完成先释放一个在途名额。
    outstanding.erase(outstanding.iterator_to(shard));

    // 写入器可按业务错误码选择重试或接受结果。
    const auto result = writer.on_complete(shard.id(), ec);
    switch (result) {
      case Result::Retry:
        ldpp_dout(&writer, 20) << "write on '" << shard.object()
            << "' needs retry: " << ec.message() << dendl;
        // reschedule the shard for sending
        // 重试由业务分类决定，例如清理重分片日志时一次成功后还要继续，直到收到 ENODATA。
        // 即使其他片已有错误也排到队尾，终止后调度循环不会再发。
        sending.push_back(shard);
        break;
      // 成功节点无需保留，普通写没有撤销阶段。
      case Result::Success:
        break;
      case Result::Error:
        ldpp_dout(&writer, 4) << "write on '" << shard.object()
            << "' failed: " << ec.message() << dendl;
        // 仅首个失败写入共享结果，后续错误不覆盖它。
        if (!failure) {
          failure = ec;
        }
        break;
    }

    // 有待写节点或最后一片结束时唤醒等待者。
    maybe_complete(waiter, sending, outstanding, terminal);
  }
}; // struct WriteHandler

} // namespace detail

/// Make an effort to apply a write operation to all shard objects. On error,
/// finish the operations and retries on other shards before returning.
// 尽量完成所有分片的写入及重试，最后统一报告首错。
template <boost::asio::completion_token_for<void(error_code)> CompletionToken>
auto async_writes(Writer& writer,
                  const std::map<int, std::string>& objects,
                  size_t max_concurrent,
                  CompletionToken&& token)
{
  // 用一个完成令牌接收整批写结果。
  return boost::asio::async_initiate<CompletionToken, void(error_code)>(
      boost::asio::co_composed<void(error_code)>(
          [] (auto state, Writer& writer,
              const std::map<int, std::string>& objects,
              size_t max_concurrent) -> void
          {
            // 普通写只接受终止式取消，部分成功不会回滚。
            state.reset_cancellation_state(
                boost::asio::enable_terminal_cancellation());

            // initialize the shards array and schedule each for sending
            // 为全批建立节点，发送和在途队列共享这批存储。
            auto shards = detail::make_shards(objects);
            detail::ShardList sending{shards.begin(), shards.end()};
            detail::ShardList outstanding;
            // 首错与终止标记分开保存，普通错误不关闭发送窗口。
            detail::WaitHandler waiter;
            error_code failure;
            bool terminal = false;

            // 每次恢复都重新检查队列，回调可能追加了重试节点。
            for (;;) {
              // 待发非空且没有终止信号就继续，首错不参与判断。
              while (!sending.empty() && !terminal) {
                // 非空任务要求正并发上限，否则首片发出前就会等待。
                if (outstanding.size() >= max_concurrent) {
                  // wait for the next completion before sending another
                  // 窗口满时暂停，空成功列表指针表示无需安排补偿。
                  co_await detail::async_wait(
                      waiter, sending, outstanding, nullptr,
                      failure, terminal, boost::asio::deferred);
                  continue; // recheck loop conditions
                }

                // prepare and send the next shard object operation
                // 先将节点从待发移至在途，再把引用交给写回调。
                detail::Shard& shard = sending.front();
                sending.pop_front();
                outstanding.push_back(shard);

                // 每次尝试使用新的处理器，重试也走相同入口。
                writer.write(shard.id(), shard.object(),
                    detail::WriteHandler{writer, sending, outstanding,
                                         waiter, failure, terminal, shard});
              } // while (!sending.empty() && !terminal)

              // 所有已发请求都返回后才可报告首错或成功。
              if (outstanding.empty()) {
                // nothing left to send or receive, we're done
                co_return failure;
              }

              // await the next completion (it may schedule a retry)
              // 即使暂时没有待发请求，仍可能由回调生成重试。
              co_await detail::async_wait(
                  waiter, sending, outstanding, nullptr,
                  failure, terminal, boost::asio::deferred);
            } // for (;;)
            // unreachable
          }, writer),
      token, std::ref(writer), objects, max_concurrent);
} // async_writes(Writer)

namespace detail {

// 读回调在首错时取消其余分片，并保留自身节点直到遍历结束。
struct ReadHandler {
  // 借用读取器解释分片结果及是否需要推进游标。
  Reader& reader;
  // 需重读的节点移到待发队尾。
  ShardList& sending;
  // 在途节点也用于枚举需要取消的读请求。
  ShardList& outstanding;
  // 保存可能正在等待并发名额的协程恢复入口。
  WaitHandler& waiter;
  // 首个错误阻止读取循环再派发新请求。
  error_code& failure;
  // 区分上游终止信号与分片自身读取失败。
  bool& terminal;
  // 当前分片节点用于取消遍历时跳过自身。
  Shard& shard;

  // 声明读取回调关联的执行器类型。
  using executor_type = boost::asio::any_io_executor;
  // 按读取器提供的执行器调度回调。
  executor_type get_executor() const { return reader.get_executor(); }

  // 异步读通过关联槽接收分片取消。
  using cancellation_slot_type = boost::asio::cancellation_slot;
  // 绑定本片信号，允许独立取消其他在途读。
  cancellation_slot_type get_cancellation_slot() const noexcept {
    return shard.signal.slot();
  }

  // 调度只消费错误状态，具体读取结果可由子操作写入业务缓冲。
  void operator()(error_code ec, version_t = {}, bufferlist = {}) {
    // 先定位自身，错误分支要在取消其他分片期间保留此节点。
    auto self = outstanding.iterator_to(shard);

    // 列表读取等实现可把推进游标的特定错误归为重试。
    const auto result = reader.on_complete(shard.id(), ec);
    switch (result) {
      case Result::Retry:
        // reschedule the shard for sending
        // 列桶重读时沿用该片返回的游标，若别片已报错，即使入队也不会再发。
        outstanding.erase(self);
        sending.push_back(shard);
        ldpp_dout(&reader, 20) << "read on '" << shard.object()
            << "' needs retry: " << ec.message() << dendl;
        break;
      case Result::Success:
        // 读取成功后释放名额，无需再保留该节点。
        outstanding.erase(self);
        break;
      case Result::Error:
        ldpp_dout(&reader, 4) << "read on '" << shard.object()
            << "' failed: " << ec.message() << dendl;
        // 只由首个错误发起取消，避免嵌套回调重复遍历。
        if (!failure) {
          failure = ec;

          // cancel other outstanding requests
          // 遍历仍未完成的读取，已完成节点不在此列表。
          auto i = outstanding.begin();
          while (i != outstanding.end()) {
            // 自身正在处理完成事件，不向自己发取消。
            if (i == self) {
              ++i;
              continue;
            }
            // emit() may recurse and remove i
            // 先推进迭代器，因为发信号可能同步移除目标节点。
            auto& s = *i++;
            // 请求其他分片终止，仍须等待它们各自的完成回调。
            s.signal.emit(boost::asio::cancellation_type::terminal);
          }
        }

        // remove this shard after any cancellations, which could otherwise
        // cause async_reads() to return while we're still accessing its memory
        // 最后才移除自身，防止递归回调提前清空在途列表并销毁协程。
        outstanding.erase(self);
        break;
    }

    // 完成所有共享状态访问后再尝试唤醒。
    maybe_complete(waiter, sending, outstanding, terminal);
  }
}; // struct ReadHandler

} // namespace detail

/// Issue concurrent read operations to all shard objects, aborting on error.
// 限制同时读取的分片数，首错后停止派发并等待已发请求退出。
template <boost::asio::completion_token_for<void(error_code)> CompletionToken>
auto async_reads(Reader& reader,
                 const std::map<int, std::string>& objects,
                 size_t max_concurrent,
                 CompletionToken&& token)
{
  // 所有分片共用一个最终错误码通知。
  return boost::asio::async_initiate<CompletionToken, void(error_code)>(
      boost::asio::co_composed<void(error_code)>(
          [] (auto state, Reader& reader,
              const std::map<int, std::string>& objects,
              size_t max_concurrent) -> void
          {
            // 外部终止请求会转发给正在读取的分片。
            state.reset_cancellation_state(
                boost::asio::enable_terminal_cancellation());

            // initialize the shards array and schedule each for sending
            // 将输入映射转成节点，开始时全部位于待发队列。
            auto shards = detail::make_shards(objects);
            detail::ShardList sending{shards.begin(), shards.end()};
            detail::ShardList outstanding;
            // 回调和协程共享等待入口、首次失败和终止状态。
            detail::WaitHandler waiter;
            error_code failure;
            bool terminal = false;

            // 从等待恢复后重新判断是否还能继续读。
            for (;;) {
              // 任何已记录的失败都会阻止发送，包括已排队的重试。
              while (!sending.empty() && !failure) {
                // 并发名额耗尽时要等回调释放，非空输入需要正上限。
                if (outstanding.size() >= max_concurrent) {
                  // wait for the next completion before sending another
                  // 读取没有补偿列表，取消只影响未完成的请求。
                  co_await detail::async_wait(
                      waiter, sending, outstanding, nullptr,
                      failure, terminal, boost::asio::deferred);
                  continue; // recheck loop conditions
                }

                // prepare and send the next shard object operation
                // 从待发移入在途，再让读取器接管本次回调。
                detail::Shard& shard = sending.front();
                sending.pop_front();
                outstanding.push_back(shard);

                // 重试同样交给读取器重新构造操作，以便使用最新游标。
                reader.read(shard.id(), shard.object(),
                    detail::ReadHandler{reader, sending, outstanding,
                                        waiter, failure, terminal, shard});
              } // while (!sending.empty() && !failure)

              // 无可派发的读且在途已清空时才能返回，唤醒者此后不能再访问协程内的节点。
              if (outstanding.empty()) {
                // nothing left to send or receive, we're done
                co_return failure;
              }

              // await the next completion (it may schedule a retry)
              // 等待当前批次收尾，回调可能要求继续读取某片。
              co_await detail::async_wait(
                  waiter, sending, outstanding, nullptr,
                  failure, terminal, boost::asio::deferred);
            } // for (;;)
            // unreachable
          }, reader),
      token, std::ref(reader), objects, max_concurrent);
} // async_reads(Reader)


/// Interface for async_writes() that can prepare rados write operations
/// and their inverse.
// 将可补偿写适配到同一池内的多个物理对象。
class RadosRevertibleWriter : public RevertibleWriter {
 public:
  // 借用池上下文并保存组合操作使用的执行器。
  RadosRevertibleWriter(const DoutPrefixProvider& dpp, executor_type ex,
                        librados::IoCtx& ioctx)
    : RevertibleWriter(dpp, std::move(ex)), ioctx(ioctx)
  {}

  /// Prepare a rados write operation for the given shard.
  // 派生类按分片号填充正向操作，例如独占创建索引分片。
  virtual void prepare_write(int shard, librados::ObjectWriteOperation& op) = 0;

  /// Prepare a rados operation to revert the side effects of prepare_write().
  /// Revert operations do not call on_complete() on completion.
  // 为判为成功的分片构造反向操作，例如删除索引分片。
  virtual void prepare_revert(int shard, librados::ObjectWriteOperation& op) = 0;

 private:
  // implement write() and revert() in terms of prepare_write(),
  // prepare_revert() and librados::async_operate()
  // 每次正向尝试都使用新的复合写。
  void write(int shard, const std::string& object,
            detail::RevertibleWriteHandler&& handler) final {
    librados::ObjectWriteOperation op;
    // 由具体业务填入该片需要执行的对象类操作。
    prepare_write(shard, op);

    constexpr int flags = 0;
    constexpr jspan_context* trace = nullptr;
    // 将操作与正向处理器移交异步接口，结果由回调归类。
    librados::async_operate(get_executor(), ioctx, object, std::move(op),
                            flags, trace, std::move(handler));
  }

  // 对原对象发起补偿，不再执行正向操作。
  void revert(int shard, const std::string& object,
              detail::RevertHandler&& handler) final {
    librados::ObjectWriteOperation op;
    // 依据相同分片号构造撤销内容。
    prepare_revert(shard, op);

    constexpr int flags = 0;
    constexpr jspan_context* trace = nullptr;
    // 移交专用补偿回调，失败时保留原始错误。
    librados::async_operate(get_executor(), ioctx, object, std::move(op),
                            flags, trace, std::move(handler));
  }

  // 正向和撤销共用池上下文，调用方须保持它有效。
  librados::IoCtx& ioctx;
};

/// Interface for async_writes() that can prepare rados write operations.
// 为无需撤销的分片修改提供异步提交适配。
class RadosWriter : public Writer {
 public:
  // 将执行器交给基类并借用目标池。
  RadosWriter(const DoutPrefixProvider& dpp, executor_type ex,
              librados::IoCtx& ioctx)
    : Writer(dpp, std::move(ex)), ioctx(ioctx)
  {}

  /// Prepare a rados write operation for the given shard.
  // 每次发送前按分片号构造写内容，重试会再次调用。
  virtual void prepare_write(int shard, librados::ObjectWriteOperation& op) = 0;

 private:
  // implement write() in terms of prepare_write() and librados::async_operate()
  // 使用调度器选出的对象名提交本片写操作。
  void write(int shard, const std::string& object,
            detail::WriteHandler&& handler) final {
    librados::ObjectWriteOperation op;
    // 每次尝试重新准备，避免复用已移交的操作对象。
    prepare_write(shard, op);

    constexpr int flags = 0;
    constexpr jspan_context* trace = nullptr;
    // 操作和回调一起移交，发送循环可继续填充窗口。
    librados::async_operate(get_executor(), ioctx, object, std::move(op),
                            flags, trace, std::move(handler));
  }

  // 引用在全批分片写结束前必须有效。
  librados::IoCtx& ioctx;
};

/// Interface for async_reads() that can prepare rados read operations.
// 将分片读取适配为针对各物理对象的异步复合读。
class RadosReader : public Reader {
 public:
  // 记录读取所用的执行器和借用的池上下文。
  RadosReader(const DoutPrefixProvider& dpp, executor_type ex,
              librados::IoCtx& ioctx)
    : Reader(dpp, std::move(ex)), ioctx(ioctx)
  {}

  /// Prepare a rados read operation for the given shard.
  // 派生类负责填充读操作并安排分片结果的存放位置。
  virtual void prepare_read(int shard, librados::ObjectReadOperation& op) = 0;

 private:
  // implement read() in terms of prepare_read() and librados::async_operate()
  // 为每次读取尝试独立构造请求。
  void read(int shard, const std::string& object,
            detail::ReadHandler&& handler) final {
    librados::ObjectReadOperation op;
    // 按分片号准备读取条件，列表重试可在这里更新起点。
    prepare_read(shard, op);

    constexpr int flags = 0;
    constexpr jspan_context* trace = nullptr;
    // 提交后由读回调决定完成、重读或取消其他分片。
    librados::async_operate(get_executor(), ioctx, object, std::move(op),
                            flags, trace, std::move(handler));
  }

  // 全批读请求共享调用方提供的池上下文。
  librados::IoCtx& ioctx;
};

} // namespace rgwrados::shard_io
