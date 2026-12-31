// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * See file COPYING for license information.
 *
 */

#pragma once

/// \file neorados/cls/fifo.h
///
/// \brief NeoRADOS interface to FIFO class
///
/// The `fifo` object class stores a queue structured log across
/// multiple OSDs. Each FIFO comprises a head object with metadata
/// such as the current head and tail objects, as well as a set of
/// data objects, containing a bunch of entries. New entries may be
/// pushed at the head and trimmed at the tail. Entries may be
/// retrieved for processing with the `list` operation. Each entry
/// comes with a marker that may be used to trim up to (inclusively)
/// that object once processing is complete. The head object is the
/// notional 'name' of the FIFO, provided at creation or opening time.

#include "fifo/detail/fifo.h"

#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <utility>

#include <fmt/format.h>

#include <boost/asio/async_result.hpp>
#include <boost/asio/consign.hpp>
#include <boost/asio/co_composed.hpp>

#include <boost/system/error_code.hpp>
#include <boost/system/system_error.hpp>

#include "include/buffer.h"
#include "include/neorados/RADOS.hpp"

#include "common/dout.h"
#include "common/dout_fmt.h"

#include "cls/fifo/cls_fifo_types.h"

namespace neorados::cls::fifo {
/// This is the FIFO client class. It handles the logic of keeping
/// state synchronized with that on the server, journal processing,
/// and multipart push.
// 用独占的队列句柄对外提供操作，跨请求共享的元数据和日志恢复由实现层管理。
class FIFO {
  friend class FIFOtest;

public:
  // 沿用 RADOS 的执行器类型，供组合操作关联异步工作。
  using executor_type = neorados::RADOS::executor_type;

private:
  // 缓存实现层的执行器，便于每次发起操作时随令牌一起保存。
  executor_type executor;

public:
  // 返回执行器副本，调用方无需访问队列内部状态。
  auto get_executor() const {
    return executor;
  }

  /// The default maximum size of every part object (that is, every
  /// object holding entries)
  // 默认每个数据分片上限为 4 MiB，分批写入还要计入布局开销。
  static constexpr std::uint64_t default_max_part_size = 4 * 1024 * 1024;

  /// The default maximum entry size
  // 默认单条载荷上限为 32 KiB，超过配置值的批次会在写入前被拒绝。
  static constexpr std::uint64_t default_max_entry_size = 32 * 1024;

private:

  // 在途操作也持有实现引用，释放外层句柄不会立即销毁它们使用的队列状态。
  std::shared_ptr<detail::FIFOImpl> impl;

  // 先取执行器再移入实现指针，只为已成功打开的队列构造句柄。
  FIFO(std::shared_ptr<detail::FIFOImpl>&& impl)
    : executor(impl->get_executor()), impl(std::move(impl)) {}

  /// Make sure each operation has a reference to the implementation
  ///
  /// I don't think we need a work-guard since `co_composed` let us
  /// pass executors to keep alive
  ///
  /// \param token The token to annotate
  // 给完成处理器附带实现引用和执行器，覆盖多次底层请求之间的间隔。
  template<typename CompletionToken>
  auto consign(CompletionToken&& token) {
    return boost::asio::consign(
      std::forward<CompletionToken>(token),
      // Even though RADOS holds the executor across operations, we
      // still need it live between operations.
      // 按值保存两者，避免异步操作继续依赖外层 FIFO 对象。
      std::make_pair(impl, get_executor()));
  }

public:

  /// \brief Open an existing FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param rados RADOS handle
  /// \param obj Head object for FIFO
  /// \param ioc Locator
  /// \param token Boost.Asio CompletionToken
  /// \param objv Operation will fail if FIFO is not at this version
  /// \param probe If true, the caller is probing the existence of the
  ///              FIFO. Don't print errors if we can't find it.
  ///
  /// \return A `unique_ptr` to the open FIFO in a way appropriate to
  /// the completion token.
  // 按元数据对象打开队列，等待遗留日志处理结束后才交出句柄。
  template<boost::asio::completion_token_for<
	     void(boost::system::error_code, std::unique_ptr<FIFO>)>
	   CompletionToken>
  static auto open(const DoutPrefixProvider* dpp,
		   neorados::RADOS rados,
		   neorados::Object obj,
		   neorados::IOContext ioc,
		   CompletionToken&& token,
		   std::optional<rados::cls::fifo::objv> objv = std::nullopt,
		   bool probe = false) {
    namespace asio = boost::asio;
    namespace sys = boost::system;
    // 将完成结果约定为错误码和独占句柄，探测调用也走相同的返回路径。
    return asio::async_initiate<CompletionToken,
				void(sys::error_code, std::unique_ptr<FIFO>)>
      (asio::co_composed<void(sys::error_code, std::unique_ptr<FIFO>)>
       ([](auto state, const DoutPrefixProvider* dpp, neorados::RADOS rados,
	   neorados::Object obj, neorados::IOContext ioc,
	   std::optional<rados::cls::fifo::objv> objv, bool probe) -> void {
	 try {
	   // 让协程在等待点以异常报告取消，沿用系统错误的收尾路径。
	   state.throw_if_cancelled(true);
	   // 只接收终止型取消，不能据此推断已发出的操作被撤销。
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());
	   auto e = rados.get_executor();
	   // 把连接、元数据对象名和定位信息一起交给新实现。
	   auto impl = std::make_shared<detail::FIFOImpl>(std::move(rados),
							  std::move(obj),
							  std::move(ioc));

	   // 按可选版本读元数据，探测模式只抑制预期缺失的日志，仍返回错误码。
	   co_await impl->do_open(dpp, objv, probe,
				  // 等待打开期间额外持有实现，供读取元数据和处理遗留日志使用。
				  boost::asio::consign(asio::deferred, impl));
	   // 打开步骤全都成功后才把实现转入对外句柄。
	   co_return {sys::error_code{},
	              std::unique_ptr<FIFO>{new FIFO(std::move(impl))}};
	 } catch (const sys::system_error &e) {
           // 失败时返回空指针，探测方可据错误码区分对象不存在和没有队列数据。
           co_return {e.code(), std::unique_ptr<FIFO>{}};
         }
       }, rados.get_executor()),
       token, dpp, std::move(rados), std::move(obj), std::move(ioc),
       std::move(objv), probe);
  }

  /// \brief Create and open a FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param rados RADOS handle
  /// \param obj Head object for FIFO
  /// \param ioc Locator
  /// \param token Boost.Asio CompletionToken
  /// \param objv Operation will fail if FIFO exists and is not at this version
  /// \param oid_prefix Prefix for all objects
  /// \param exclusive Fail if the FIFO already exists
  /// \param max_part_size Maximum allowed size of parts
  /// \param max_entry_size Maximum allowed size of entries
  ///
  /// \return A `unique_ptr` to the open FIFO in a way appropriate to
  /// the completion token.
  // 创建元数据后还要打开队列，完成时才可使用返回的句柄。
  template<boost::asio::completion_token_for<
	     void(boost::system::error_code, std::unique_ptr<FIFO>)>
	   CompletionToken>
  static auto create(const DoutPrefixProvider* dpp,
		     neorados::RADOS rados,
		     neorados::Object obj,
		     neorados::IOContext ioc,
		     CompletionToken&& token,
		     std::optional<rados::cls::fifo::objv> objv = std::nullopt,
		     std::optional<std::string> oid_prefix = std::nullopt,
		     bool exclusive = false,
		     std::uint64_t max_part_size = default_max_part_size,
		     std::uint64_t max_entry_size = default_max_entry_size) {
    namespace asio = boost::asio;
    namespace sys = boost::system;
    // 把创建和打开合成一次完成，调用方无需在两次请求间保存中间状态。
    return asio::async_initiate<CompletionToken,
				void(sys::error_code, std::unique_ptr<FIFO>)>
      (asio::co_composed<void(sys::error_code,
                                            std::unique_ptr<FIFO>)>
       ([](auto state, const DoutPrefixProvider* dpp, neorados::RADOS rados,
	   neorados::Object obj, neorados::IOContext ioc,
	   std::optional<rados::cls::fifo::objv> objv,
	   std::optional<std::string> oid_prefix, bool exclusive,
	   std::uint64_t max_part_size, std::uint64_t max_entry_size) -> void {
	 try {
	   // 在等待点检查取消，并让终止型取消走下方异常分支。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   // 在协程中持有实现，后续创建和重新读取共用同一对象定位。
	   auto impl = std::make_shared<detail::FIFOImpl>(std::move(rados),
							  std::move(obj),
							  std::move(ioc));

	   // 交给实现层按前缀和字节上限创建，独占模式拒绝已有队列，随后按版本打开。
	   co_await impl->do_create(dpp, objv, std::move(oid_prefix), exclusive,
				    max_part_size, max_entry_size,
				    asio::deferred);
	   // 只有读回元数据并处理完遗留日志，才向调用方移交队列。
	   co_return {sys::error_code{},
	              std::unique_ptr<FIFO>{new FIFO(std::move(impl))}};

	 // 打开阶段也可能失败，返回空句柄不能证明先前创建的元数据已回滚。
	 } catch (const sys::system_error& e) {
	   ldpp_dout_fmt(dpp, -1, "FIFO::create:{}: create failed: {}",
			 __LINE__, e.what());
	   co_return {e.code(), std::unique_ptr<FIFO>{}};
	 }
       }, rados.get_executor()),
       token, dpp, std::move(rados), std::move(obj), std::move(ioc),
       std::move(objv), std::move(oid_prefix), exclusive, max_part_size,
       max_entry_size);
  }

  /// \brief Push entries to the FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param entries Vector of entries
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  // 接管整批条目，按数据分片容量分批追加，最终只报告错误码。
  template<boost::asio::completion_token_for<
    void(boost::system::error_code)> CompletionToken>
  auto push(const DoutPrefixProvider* dpp,
	    std::deque<buffer::list> entries,
	    CompletionToken&& token) {
    // 实现层跳过空批并预检单条大小，部分写入后仅对剩余条目继续推进。
    // 每轮在锁内读取头分片号和容量参数，释放锁后才等待写入，以便其他操作更新元数据。
    // 分片已满时准备新头，分片被并发裁掉时重读元数据，连续冲突耗尽重试会返回 ECANCELED。
    return impl->push(dpp, std::move(entries),
		      // 令牌持有实现直到批量操作结束，最终报错时此前写入的条目仍可能存在。
		      consign(std::forward<CompletionToken>(token)));
  }

  /// \brief Push entries to the FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param entries Entries to push
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  // 从可写视图移走各条载荷，调用后原容器中的元素已被移动。
  template<boost::asio::completion_token_for<
	     void(boost::system::error_code)> CompletionToken>
  auto push(const DoutPrefixProvider* dpp,
	    std::span<ceph::buffer::list> entries,
	    CompletionToken&& token) {
    namespace buffer = ceph::buffer;
    // 在异步启动前按原顺序转入自有队列，后续不再借用输入视图。
    std::deque<buffer::list> deque{std::make_move_iterator(entries.begin()),
				   std::make_move_iterator(entries.end())};
    // 复用批量入口的大小检查和分片切换逻辑。
    return push(dpp, std::move(deque), std::forward<CompletionToken>(token));
  }

  /// \brief Push an entry to the FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param entry Entry to push
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  // 单条追加也使用批量写入的完成约定。
  template<boost::asio::completion_token_for<
	     void(boost::system::error_code)> CompletionToken>
  auto push(const DoutPrefixProvider* dpp,
	    ceph::buffer::list entry,
	    CompletionToken&& token) {
    namespace buffer = ceph::buffer;
    std::deque<buffer::list> entries;
    // 让队列接管这条记录，避免异步步骤借用局部对象。
    entries.push_back(std::move(entry));
    // 把完成令牌交给批量入口统一绑定实现的生命周期。
    return push(dpp, std::move(entries), std::forward<CompletionToken>(token));
  }

  /// \brief List entries in the FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param markstr Marker to resume listing
  /// \param entries Space for entries
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return (span<entry>, marker) where the span is long enough to hold
  ///         returned entries, and marker is non-null if the listing was
  ///         incomplete, in a way appropriate to the completion token.
  // 从标记处续读，成功时返回已填充的视图和可能为空的续读标记。
  template<boost::asio::completion_token_for<
    void(boost::system::error_code, std::span<entry>,
	 std::string)> CompletionToken>
  auto list(const DoutPrefixProvider* dpp,
	    std::string markstr, std::span<entry> entries,
	    CompletionToken&& token) {
    // 标记按值传入，输出存储仍由调用方保持有效，返回视图也指向该存储。
    return impl->list(dpp, std::move(markstr), entries,
		      // 跨分片读取时保留实现，有后续且本页非空时才取末条标记。
		      consign(std::forward<CompletionToken>(token)));
  }

  /// \brief Trim entries from the FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param marker Marker to which to trim
  /// \param exclusive If true, exclude the marked element from trim,
  ///                  if false, trim it.
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  // 从队尾裁剪到指定标记，exclusive 为真时保留标记所指的条目。
  template<boost::asio::completion_token_for<
    void(boost::system::error_code)> CompletionToken>
  auto trim(const DoutPrefixProvider* dpp,
	    std::string marker, bool exclusive,
	    CompletionToken&& token) {
    // 实现层解析分片号和偏移，格式错误返回 EINVAL，越过队头时可能裁剪后才报 ENODATA。
    return impl->trim(dpp, std::move(marker), exclusive,
		      consign(std::forward<CompletionToken>(token)));
  }

  /// \brief Get information on the last entry
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return {marker, time} for the latest entry in a way appropriate
  /// to the completion token.
  // 查询最新分片的末条位置和最大时间，尚无头分片时返回空标记和零时间。
  template<boost::asio::completion_token_for<
    void(boost::system::error_code, std::string,
	 ceph::real_time)> CompletionToken>
  auto last_entry_info(const DoutPrefixProvider* dpp,
		       CompletionToken&& token) {
    // 实现层刷新元数据后在锁内取头分片号，释放锁后才等待读取分片头。
    return impl->last_entry_info(dpp,
				 consign(std::forward<CompletionToken>(token)));
  }

  // 单次分片列举上限为 512 条，队列层可以跨分片继续读取。
  static constexpr auto max_list_entries =
    rados::cls::fifo::op::MAX_LIST_ENTRIES;

  /// Return a marker comparing less than any other marker.
  // 此处两个分量都取最大值，实际生成的字符串与下方 max_marker 相同。
  static auto min_marker() {
    using detail::FIFOImpl;
    return FIFOImpl::marker{
      std::numeric_limits<decltype(FIFOImpl::marker::num)>::max(),
      std::numeric_limits<decltype(FIFOImpl::marker::ofs)>::max()}
      .to_string();
  }

  /// Return a marker comparing greater than any other marker.
  // 以分片号和分片内偏移的类型上限构造边界标记。
  static auto max_marker() {
    using detail::FIFOImpl;
    return FIFOImpl::marker{
      std::numeric_limits<decltype(FIFOImpl::marker::num)>::max(),
      std::numeric_limits<decltype(FIFOImpl::marker::ofs)>::max()}
      // 使用与普通条目相同的序列化格式，供标记接口传递。
      .to_string();
  }

  /// \brief Retrieve FIFO metadata
  ///
  /// \param rados RADOS handle
  /// \param obj Head object for FIFO
  /// \param ioc Locator
  /// \param token Boost.Asio CompletionToken
  /// \param objv Operation will fail if FIFO is not at this version
  ///
  /// \return The metadata info, part header size, and entry overhead
  /// in a way appropriate to the completion token.
  // 无需先打开队列即可按可选版本读取元数据、分片头字节数和每条额外字节数。
  template<boost::asio::completion_token_for<
    void(boost::system::error_code, rados::cls::fifo::info,
	 uint32_t, uint32_t)> CompletionToken>
  static auto get_meta(neorados::RADOS& rados, Object obj, IOContext ioc,
		       std::optional<rados::cls::fifo::objv> objv,
		       CompletionToken&& token) {

    // 静态查询借用调用方的 RADOS，直接转发结果，不执行打开时的日志恢复。
    return detail::FIFOImpl::get_meta(rados, std::move(obj), std::move(ioc),
				      std::move(objv),
				      std::forward<CompletionToken>(token));
  }
};
} // namespace neorados::cls::fifo {
