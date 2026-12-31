// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef LIBRADOS_ASIO_H
#define LIBRADOS_ASIO_H

#include <boost/asio/associated_cancellation_slot.hpp>
#include <boost/asio/associator.hpp>
#include <boost/asio/cancellation_type.hpp>
#include <boost/asio/execution/executor.hpp>

#include "include/rados/librados.hpp"
#include "common/async/completion.h"
#include "librados/AioCompletionImpl.h"

/// Defines asynchronous librados operations that satisfy all of the
/// "Requirements on asynchronous operations" imposed by the C++ Networking TS
/// in section 13.2.7. Many of the type and variable names below are taken
/// directly from those requirements.
///
/// The current draft of the Networking TS (as of 2017-11-27) is available here:
/// http://www.open-std.org/jtc1/sc22/wg21/docs/papers/2017/n4711.pdf
///
/// The boost::asio documentation duplicates these requirements here:
/// http://www.boost.org/doc/libs/1_66_0/doc/html/boost_asio/reference/asynchronous_operations.html

namespace librados {

namespace detail {

// 将负返回值转成正的错误编号后，按平台选择能解释 errno 的错误类别。
#ifndef _WIN32
constexpr auto err_category = boost::system::system_category;
#else
// librados uses "errno.h" error codes. On Windows,
// boost::system::system_category refers to errors from winerror.h.
// That being considered, we'll use boost::system::generic_category.
constexpr auto err_category = boost::system::generic_category;
#endif

/// unique_ptr with custom deleter for AioCompletion
// 让独占指针遵循 librados 完成句柄的释放约定。
struct AioCompletionDeleter {
  // 通过公开接口归还包装对象持有的引用，底层回调可另持引用。
  void operator()(AioCompletion *c) { c->release(); }
};
// 在发起端、底层完成回调和用户处理器之间转交同一份句柄所有权。
using unique_aio_completion_ptr =
    std::unique_ptr<AioCompletion, AioCompletionDeleter>;

/// Invokes the given completion handler. When the type of Result is not void,
/// storage is provided for it and that result is passed as an additional
/// argument to the handler.
// 带返回数据的操作把结果保存在完成状态内，直到交付给用户。
template <typename Result>
struct Invoker {
  // 对外依次交付错误、对象版本和结果数据。
  using Signature = void(boost::system::error_code, version_t, Result);
  // 内部额外传递完成句柄，使取消槽清理前句柄仍然有效。
  using InnerSignature = void(unique_aio_completion_ptr, boost::system::error_code, version_t, Result);
  // 为读数据或通知回复提供跨越发起函数返回的存储。
  Result result;
  // 将结果与句柄一并移出，避免调度后再访问已释放的完成状态。
  template <typename Completion>
  void dispatch(Completion&& completion, unique_aio_completion_ptr aio_completion,
                boost::system::error_code ec, version_t ver) {
    // 交给处理器关联的执行器，允许执行器在满足条件时直接调用。
    ceph::async::dispatch(std::move(completion),
                          std::move(aio_completion),
                          ec, ver, std::move(result));
  }
};
// specialization for Result=void
// 无数据结果的操作只向用户传递错误和对象版本。
template <>
struct Invoker<void> {
  // 写入或监听的返回参数中没有结果缓冲区。
  using Signature = void(boost::system::error_code, version_t);
  // 即使不返回数据，内部仍要保留句柄以便解除取消关联。
  using InnerSignature = void(unique_aio_completion_ptr, boost::system::error_code, version_t);
  // 把句柄随完成状态移交给最终的处理器包装层。
  template <typename Completion>
  void dispatch(Completion&& completion, unique_aio_completion_ptr aio_completion,
                boost::system::error_code ec, version_t ver) {
    // 通过关联执行器交付状态和版本，无需构造空数据对象。
    ceph::async::dispatch(std::move(completion),
                          std::move(aio_completion),
                          ec, ver);
  }
};

// handler wrapper that clears the handler's associated cancellation slot
// before invoking it
// 在进入用户代码之前解除取消关联并释放本层拥有的句柄。
template <typename Handler>
struct AsyncHandler {
  // 保存令牌生成的处理器，保留其执行器和取消槽等关联属性。
  Handler handler;

  // 接管处理器，允许调用方传入只能移动的对象。
  AsyncHandler(Handler&& h) : handler(std::move(h)) {}

  // 内部首参数用于资源清理，其余参数按公开签名转交。
  template <typename ...Args>
  void operator()(unique_aio_completion_ptr aio_completion, Args&& ...args) {
    // the cancellation handler refers to the AioCompletion, so needs to be
    // cleared before the AioCompletion is destroyed
    // 从原处理器取回发起时安装取消回调的槽。
    auto slot = boost::asio::get_associated_cancellation_slot(handler);
    // 先清除借用句柄指针的取消回调，避免句柄释放后仍能访问它。
    slot.clear();
    // 释放本层句柄后用户代码即可重新使用该取消槽。
    aio_completion.reset();
    // 最后移动调用用户处理器，内部句柄不会出现在用户参数中。
    std::move(handler)(std::forward<Args>(args)...);
  }
};

} // namespace detail
} // namespace librados

namespace boost::asio {
// forward associations from wrapped handler
// 将包装层的关联属性查询转发给原处理器，保持调用方的调度选择。
template <template<typename, typename> class Associator,
          typename Handler, typename DefaultCandidate>
struct associator<Associator, ::librados::detail::AsyncHandler<Handler>, DefaultCandidate>
    : Associator<Handler, DefaultCandidate>
{
  // 无候选值时直接使用原处理器的关联属性。
  static auto get(const ::librados::detail::AsyncHandler<Handler>& h) noexcept {
    return Associator<Handler, DefaultCandidate>::get(h.handler);
  }

  // 有默认候选值时也原样传入，保留未显式绑定属性时的回退规则。
  static auto get(const ::librados::detail::AsyncHandler<Handler>& h,
                  const DefaultCandidate& c) noexcept {
    return Associator<Handler, DefaultCandidate>::get(h.handler, c);
  }
};
} // namespace boost::asio

namespace librados {
namespace detail {

// 每次发起独立保存结果、底层完成句柄和取消关联。
template <typename Result>
struct AsyncOp : Invoker<Result> {
  // 发起期间拥有句柄，完成时将它移交给内部处理器。
  unique_aio_completion_ptr aio_completion;
  // 连接取消信号时保存对应槽，最终清理由包装处理器执行。
  boost::asio::cancellation_slot slot;

  // 公开签名决定完成令牌向调用方提供的结果类型。
  using Signature = typename Invoker<Result>::Signature;
  // 内部签名包含清理时需要的独占句柄。
  using InnerSignature = typename Invoker<Result>::InnerSignature;
  // 将操作状态嵌入完成对象，供底层回调通过参数指针找回。
  using Completion = ceph::async::Completion<InnerSignature, AsyncOp<Result>>;

  // 从 librados 完成回调取出最终结果，再交给 Asio 处理器。
  static void aio_dispatch(completion_t cb, void *arg) {
    // reclaim ownership of the completion
    // 回调参数是创建时登记的裸指针，此处重新承担销毁责任。
    auto p = std::unique_ptr<Completion>{static_cast<Completion*>(arg)};
    // move result out of Completion memory being freed
    // 调度可能释放原存储，先移出结果和句柄。
    auto op = std::move(p->user_data);
    // access AioCompletionImpl directly to avoid locking
    // 底层已发布完成状态，通过仍持有的句柄直接读取实现中的字段。
    const librados::AioCompletionImpl* pc = op.aio_completion->pc;
    // 这里读取的是操作结果，区别于发起函数的提交返回值。
    const int ret = pc->rval;
    // 取回对象版本，不能用请求事务编号替代。
    const version_t ver = pc->objver;
    boost::system::error_code ec;
    // 负值才表示错误，读操作返回的非负字节数也属于成功。
    if (ret < 0) {
      // 将负错误取反，按当前平台的错误类别解释。
      ec.assign(-ret, librados::detail::err_category());
    }
    // 按有无结果数据选择分派方式，句柄一直保留到清理取消槽。
    op.dispatch(std::move(p), std::move(op.aio_completion), ec, ver);
  }

  // 取消信号只尝试撤销底层操作，最终结果仍走完成回调。
  struct op_cancellation {
    // 借用操作状态拥有的句柄，尚未绑定时为空。
    AioCompletion* completion = nullptr;
    // 只有读操作允许比终止式取消更强的无副作用保证。
    bool is_read = false;

    // 根据取消类型和操作副作用决定是否调用底层取消接口。
    void operator()(boost::asio::cancellation_type type) {
      // 槽可能已安装而句柄尚未绑定，此时没有可撤销的操作。
      if (completion == nullptr) {
        return; // no AioCompletion attached
      // 空取消信号不触发底层请求。
      } else if (type == boost::asio::cancellation_type::none) {
        return; // no cancellation requested
      // 对读操作接受任意非空取消类型。
      } else if (is_read) {
        // read operations produce no side effects, so can satisfy the
        // requirements of 'total' cancellation. the weaker requirements
        // of 'partial' and 'terminal' are also satisfied
        // 尝试按事务编号取消，不在信号处理器中直接交付结果。
        completion->cancel();
      // 有副作用的操作要求类型恰好等于终止式取消，组合值不会命中。
      } else if (type == boost::asio::cancellation_type::terminal) {
        // write operations only support 'terminal' cancellation because we
        // can't guarantee that no osd has succeeded (or will succeed) in
        // applying the write
        // 发起取消无法保证已经到达 OSD 的写入被撤回。
        completion->cancel();
      }
    }
  };

  // 在提交前把执行器、用户处理器和底层回调绑定为同一次操作。
  template <typename Executor1, typename CompletionHandler>
  static auto create(const Executor1& ex1, bool is_read,
                     CompletionHandler&& handler) {
    op_cancellation* cancel_handler = nullptr;
    // 移动处理器之前先查询它关联的取消槽。
    auto slot = boost::asio::get_associated_cancellation_slot(handler);
    // 只有外部接入取消信号时才安装处理器。
    if (slot.is_connected()) {
      // 在槽内构造取消对象，稍后再填入借用的句柄指针。
      cancel_handler = &slot.template emplace<op_cancellation>();
    }

    // 用传入执行器作为默认选择，实际处理器仍可绑定自己的执行器。
    auto p = Completion::create(ex1, AsyncHandler{std::move(handler)});
    // 登记完成对象地址供回调找回，此刻所有权仍在发起端。
    p->user_data.aio_completion.reset(
        Rados::aio_create_completion(p.get(), aio_dispatch));
    // 没有连接取消信号时无需保留槽或填写借用指针。
    if (cancel_handler) {
      // 取消路径只借用句柄，不增加独立的释放责任。
      cancel_handler->completion = p->user_data.aio_completion.get();
      // 按发起接口选定取消策略，不能仅凭是否有返回数据判断。
      cancel_handler->is_read = is_read;
      // 将已连接的槽随操作状态保存。
      p->user_data.slot = std::move(slot);
    }
    // 把完成对象交还发起端，由提交结果决定后续所有权。
    return p;
  }
};

} // namespace detail


/// Calls IoCtx::aio_read() and arranges for the AioCompletion to call a
/// given handler with signature (error_code, version_t, bufferlist).
///
/// The given IoCtx reference is not required to remain valid, but some IoCtx
/// instance must preserve its underlying implementation until completion.
// 异步读取指定字节区间，完成时交付对象版本和读到的数据。
template <boost::asio::execution::executor IoExecutor, typename CompletionToken>
auto async_read(IoExecutor ex, IoCtx& io, const std::string& oid,
                size_t len, uint64_t off, CompletionToken&& token)
{
  // 读缓冲区随完成对象存活，避免使用发起函数的局部存储。
  using Op = detail::AsyncOp<bufferlist>;
  using Signature = typename Op::Signature;
  // 由完成令牌决定启动方式和返回类型，实际提交发生在发起函数内。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, IoExecutor ex, const IoCtx& i,
          const std::string& oid, size_t len, uint64_t off) {
        // 读操作无需撤销写入副作用，使用读取消策略。
        constexpr bool is_read = true;
        // 在调用 IoCtx 前注册回调，确保结果有持久的接收位置。
        auto p = Op::create(ex, is_read, std::move(handler));
        auto& op = p->user_data;

        // 发起函数以常量引用接收上下文，提交时恢复原接口要求的可变引用。
        IoCtx& io = const_cast<IoCtx&>(i);
        // 按字节偏移和长度读取，数据写入操作状态内的结果缓冲区。
        int ret = io.aio_read(oid, op.aio_completion.get(), &op.result, len, off);
        // 长度超过整型上限等错误会在提交前返回，不能再等底层回调。
        if (ret < 0) {
          auto ec = boost::system::error_code{-ret, librados::detail::err_category()};
          // 将错误、零版本和空数据异步投递，避免在发起栈上直接调用用户。
          ceph::async::post(std::move(p), std::move(op.aio_completion),
                            ec, 0, bufferlist{});
        } else {
          // 提交已接手完成通知，由回调找回状态并移出读结果。
          p.release(); // release ownership until completion
        }
      }, token, ex, io, oid, len, off);
}

/// Calls IoCtx::aio_write() and arranges for the AioCompletion to call a
/// given handler with signature (error_code, version_t).
///
/// The given IoCtx reference is not required to remain valid, but some IoCtx
/// instance must preserve its underlying implementation until completion.
// 将 C++ 异步写适配到完成令牌，与 C 写入口在 IoCtxImpl 汇合。
template <boost::asio::execution::executor IoExecutor, typename CompletionToken>
auto async_write(IoExecutor ex, IoCtx& io, const std::string& oid,
                 const bufferlist &bl, size_t len, uint64_t off,
                 CompletionToken&& token)
{
  // 写入不返回数据缓冲区，用户接收错误和对象版本。
  using Op = detail::AsyncOp<void>;
  using Signature = typename Op::Signature;
  // 将执行器、对象名、数据和字节区间交给令牌的发起过程。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, IoExecutor ex, const IoCtx& i, const std::string& oid,
          const bufferlist &bl, size_t len, uint64_t off) {
        // 写入可能已产生副作用，只接受终止式取消。
        constexpr bool is_read = false;
        // 先绑定底层完成回调，再把句柄借给写请求。
        auto p = Op::create(ex, is_read, std::move(handler));
        auto& op = p->user_data;

        // 取回可提交请求的上下文，底层实现需活到操作完成。
        IoCtx& io = const_cast<IoCtx&>(i);
        // 最终状态由 IoCtxImpl 写入完成对象后，经客户端串行队列转入回调。
        // 按字节偏移和长度提交，底层先登记在途写序号再交给 Objecter。
        int ret = io.aio_write(oid, op.aio_completion.get(), bl, len, off);
        // 写快照或长度超限会在登记前失败，底层不会再替本次调用通知。
        if (ret < 0) {
          auto ec = boost::system::error_code{-ret, librados::detail::err_category()};
          // 将提交错误和零版本排入关联执行器，仍由包装层负责清理句柄。
          ceph::async::post(std::move(p), std::move(op.aio_completion), ec, 0);
        } else {
          // 零只表明提交路径已接手，Objecter 遇到允许重试的临时错误会重投而不完成。
          p.release(); // release ownership until completion
        }
      }, token, ex, io, oid, bl, len, off);
}

/// Calls IoCtx::aio_operate() and arranges for the AioCompletion to call a
/// given handler with signature (error_code, version_t, bufferlist).
///
/// The given IoCtx reference is not required to remain valid, but some IoCtx
/// instance must preserve its underlying implementation until completion.
// 将复合读提交为一次异步操作，并返回汇总缓冲区。
template <boost::asio::execution::executor IoExecutor, typename CompletionToken>
auto async_operate(IoExecutor ex, IoCtx& io, const std::string& oid,
                   ObjectReadOperation read_op, int flags,
                   const jspan_context* trace_ctx, CompletionToken&& token)
{
  // 结果缓冲区独立于发起时移动进来的读操作描述。
  using Op = detail::AsyncOp<bufferlist>;
  using Signature = typename Op::Signature;
  // 将读操作和标志传给发起函数，此重载未转交跟踪上下文。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, IoExecutor ex, const IoCtx& i, const std::string& oid,
          ObjectReadOperation read_op, int flags) {
        // 按只读策略接收取消请求。
        constexpr bool is_read = true;
        // 绑定完成回调并为汇总数据保留存储。
        auto p = Op::create(ex, is_read, std::move(handler));
        auto& op = p->user_data;

        // 用原上下文调用复合读接口。
        auto& io = const_cast<IoCtx&>(i);
        // 传入子操作集合及标志，汇总输出写入完成对象。
        int ret = io.aio_operate(oid, op.aio_completion.get(), &read_op,
                                 flags, &op.result);
        // 只有发起接口直接返回负值，适配层才代为产生失败通知。
        if (ret < 0) {
          auto ec = boost::system::error_code{-ret, librados::detail::err_category()};
          // 按读签名投递错误，零版本和空缓冲区只用于此提交失败路径。
          ceph::async::post(std::move(p), std::move(op.aio_completion),
                            ec, 0, bufferlist{});
        } else {
          // 让底层完成通知接管状态，避免提前释放汇总输出。
          p.release(); // release ownership until completion
        }
      }, token, ex, io, oid, std::move(read_op), flags);
}

/// Calls IoCtx::aio_operate() and arranges for the AioCompletion to call a
/// given handler with signature (error_code, version_t).
///
/// The given IoCtx reference is not required to remain valid, but some IoCtx
/// instance must preserve its underlying implementation until completion.
// 将复合写连同标志和跟踪上下文交给同一次异步提交。
template <boost::asio::execution::executor IoExecutor, typename CompletionToken>
auto async_operate(IoExecutor ex, IoCtx& io, const std::string& oid,
                   ObjectWriteOperation write_op, int flags,
                   const jspan_context* trace_ctx, CompletionToken &&token)
{
  // 复合写只报告整体状态和对象版本。
  using Op = detail::AsyncOp<void>;
  using Signature = typename Op::Signature;
  // 令牌发起时接收移动后的写操作描述及跟踪指针。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, IoExecutor ex, const IoCtx& i, const std::string& oid,
          ObjectWriteOperation write_op, int flags,
          const jspan_context* trace_ctx) {
        // 即使只有部分子操作修改对象，也按写入策略限制取消。
        constexpr bool is_read = false;
        // 为这次复合操作建立一个整体完成回调。
        auto p = Op::create(ex, is_read, std::move(handler));
        auto& op = p->user_data;

        // 复用提交入口传入的池上下文。
        auto& io = const_cast<IoCtx&>(i);
        // 转交写操作及跟踪信息，底层按一次在途写登记。
        int ret = io.aio_operate(oid, op.aio_completion.get(), &write_op, flags, trace_ctx);
        // 选中快照等同步拒绝发生在底层建立完成回调之前。
        if (ret < 0) {
          auto ec = boost::system::error_code{-ret, librados::detail::err_category()};
          // 把提交错误排队交付，版本置零且不等待对象回复。
          ceph::async::post(std::move(p), std::move(op.aio_completion), ec, 0);
        } else {
          // 已提交时由完成回调取回整体状态和对象版本。
          p.release(); // release ownership until completion
        }
      }, token, ex, io, oid, std::move(write_op), flags, trace_ctx);
}

/// Calls IoCtx::aio_watch2() and arranges for the AioCompletion to call a
/// given handler with signature (error_code, version_t).
///
/// The given IoCtx reference is not required to remain valid, but some IoCtx
/// instance must preserve its underlying implementation until completion.
// 异步登记监听，登记完成与之后收到对象通知是两种事件。
template <boost::asio::execution::executor IoExecutor, typename CompletionToken>
auto async_watch(IoExecutor ex, IoCtx& io, const std::string& oid,
                 uint64_t* handle, librados::WatchCtx2* ctx,
                 uint32_t timeout_ms, CompletionToken &&token)
{
  // 监听句柄通过输出指针交付，完成签名不另带数据。
  using Op = detail::AsyncOp<void>;
  using Signature = typename Op::Signature;
  // 将句柄地址和监听上下文指针传给发起过程，指向的存储由调用方维护。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, IoExecutor ex, const IoCtx& i, const std::string& oid,
          uint64_t* handle, librados::WatchCtx2* ctx, uint32_t timeout_ms) {
        // 登记会改变监听关系，沿用有副作用操作的取消限制。
        constexpr bool is_read = false;
        // 为登记结果绑定一次性完成处理器。
        auto p = Op::create(ex, is_read, std::move(handler));
        auto& op = p->user_data;

        // 通过原池上下文登记长期监听。
        IoCtx& io = const_cast<IoCtx&>(i);
        // 参数名虽含毫秒，监听超时原值传到 OSD 按秒使用，零采用服务端默认值。
        int ret = io.aio_watch2(oid, op.aio_completion.get(),
                                handle, ctx, timeout_ms);
        // 若发起接口直接报错，则由适配层负责通知。
        if (ret < 0) {
          auto ec = boost::system::error_code{-ret, librados::detail::err_category()};
          // 投递登记错误和零版本，清理由统一包装层执行。
          ceph::async::post(std::move(p), std::move(op.aio_completion), ec, 0);
        } else {
          // 底层已分配监听句柄，登记是否成功仍要查看完成结果。
          p.release(); // release ownership until completion
        }
      }, token, ex, io, oid, handle, ctx, timeout_ms);
}

/// Calls IoCtx::aio_unwatch() and arranges for the AioCompletion to call a
/// given handler with signature (error_code, version_t).
///
/// The given IoCtx reference is not required to remain valid, but some IoCtx
/// instance must preserve its underlying implementation until completion.
// 按监听句柄发起注销，先前已排队的通知另由监听刷新接口等待。
template <boost::asio::execution::executor IoExecutor, typename CompletionToken>
auto async_unwatch(IoExecutor ex, IoCtx& io, uint64_t handle,
                   CompletionToken &&token)
{
  // 注销结果只包含错误和版本，无需返回监听数据。
  using Op = detail::AsyncOp<void>;
  using Signature = typename Op::Signature;
  // 以句柄标识已有监听，发起时无需再次提供对象名。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, IoExecutor ex, const IoCtx& i, uint64_t handle) {
        // 注销改变监听状态，不能按无副作用读操作取消。
        constexpr bool is_read = false;
        // 为本次注销单独创建完成句柄，区别于传入的监听编号。
        auto p = Op::create(ex, is_read, std::move(handler));
        auto& op = p->user_data;

        // 通过原上下文访问登记监听的 Objecter。
        IoCtx& io = const_cast<IoCtx&>(i);
        // 底层按监听编号查找长期请求，找不到也可异步报告错误。
        int ret = io.aio_unwatch(handle, op.aio_completion.get());
        // 这里只接管直接返回的负值，无效句柄不会走这个分支。
        if (ret < 0) {
          auto ec = boost::system::error_code{-ret, librados::detail::err_category()};
          // 没有底层回调时由适配层排入错误通知。
          ceph::async::post(std::move(p), std::move(op.aio_completion), ec, 0);
        } else {
          // 无效句柄也会返回零，随后由完成对象报告未连接错误。
          p.release(); // release ownership until completion
        }
      }, token, ex, io, handle);
}

/// Calls IoCtx::aio_notify() and arranges for the AioCompletion to call a
/// given handler with signature (error_code, version_t, bufferlist).
///
/// The given IoCtx reference is not required to remain valid, but some IoCtx
/// instance must preserve its underlying implementation until completion.
// 向对象监听者发送通知，完成时交付汇总回复。
template <boost::asio::execution::executor IoExecutor, typename CompletionToken>
auto async_notify(IoExecutor ex, IoCtx& io, const std::string& oid,
                  bufferlist& bl, uint64_t timeout_ms, CompletionToken &&token)
{
  // 为回复分配独立结果存储，不复用通知输入。
  using Op = detail::AsyncOp<bufferlist>;
  using Signature = typename Op::Signature;
  // 由令牌安排发送，输入数据和超时随对象名传入。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [] (auto handler, IoExecutor ex, const IoCtx& i, const std::string& oid,
          const bufferlist& b, uint64_t timeout_ms) {
        // 通知可能已经送达监听者，即使有回复数据也采用写取消策略。
        constexpr bool is_read = false;
        // 绑定通知完成处理器，结果存储持续到汇总结束。
        auto p = Op::create(ex, is_read, std::move(handler));
        auto& op = p->user_data;

        // 恢复原上下文和输入缓冲区的可变引用以匹配通知接口。
        IoCtx& io = const_cast<IoCtx&>(i);
        bufferlist& bl = const_cast<bufferlist&>(b);
        // 底层将非零毫秒数整除一千换成秒，零沿用上下文默认超时。
        int ret = io.aio_notify(oid, op.aio_completion.get(),
                                bl, timeout_ms, &op.result);
        // 仅同步拒绝时在此构造错误，后续通知超时由完成路径报告。
        if (ret < 0) {
          auto ec = boost::system::error_code{-ret, librados::detail::err_category()};
          // 未提交时异步返回零版本和空回复。
          ceph::async::post(std::move(p), std::move(op.aio_completion),
                            ec, 0, bufferlist{});
        } else {
          // 底层等发送确认和通知结束都到达才完成，二者先到的负错误会保留。
          p.release(); // release ownership until completion
        }
      }, token, ex, io, oid, bl, timeout_ms);
}

} // namespace librados

#endif // LIBRADOS_ASIO_H
