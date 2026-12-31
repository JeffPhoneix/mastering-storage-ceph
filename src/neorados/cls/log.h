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

/// \file neodrados/cls/log.h
///
/// \brief NeoRADOS interface to OMAP based log class
///
/// The `log` object class stores a time-indexed series of entries in
/// the OMAP of a given object.

#include <span>
#include <string>
#include <tuple>
#include <vector>

#include <boost/asio/awaitable.hpp>
#include <boost/asio/detached.hpp>
#include <boost/asio/redirect_error.hpp>
#include <boost/asio/use_awaitable.hpp>

#include <boost/asio/experimental/co_composed.hpp>

#include <boost/system/error_code.hpp>
#include <boost/system/errc.hpp>

#include "include/buffer.h"

#include "include/neorados/RADOS.hpp"

#include "common/ceph_time.h"

#include "cls/log/cls_log_ops.h"
#include "cls/log/cls_log_types.h"

#include "common.h"

namespace neorados::cls::log {
// 直接使用对象类的条目类型，保留服务端返回的日志键和原始载荷。
using ::cls::log::entry;
// 日志头记录最大标记和最大时间，可单独读取。
using ::cls::log::header;
// 从对象类命名空间取得与服务端注册一致的方法标识。
using namespace ::cls::log;
// 与服务端单页最多返回 1000 条的限制一致。
static constexpr auto max_list_entries = 1000u;

/// \brief Push entries to the log
///
/// Append a call to a write operation that adds a set of entries to the log
///
/// \param entries Entries to push
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 把多条记录封装为一次追加，交给调用方组合进写请求。
[[nodiscard]] inline auto add(std::vector<entry> entries)
{
  buffer::list in;
  ::cls::log::ops::add_op call;
  // 按输入顺序接管整批条目，保留请求默认的单调索引时间策略。
  call.entries = std::move(entries);
  // 在返回前编码整批数据，局部请求结构无需活到提交时。
  encode(call, in);
  // 闭包持有编码结果，直到调用方把它应用到 WriteOp。
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 这里只登记追加方法，真正的写由调用方执行整个操作时提交。
    op.exec(method::add, in);
  }};
}

/// \brief Push an entry to the log
///
/// Append a call to a write operation that adds an entry to the log
///
/// \param entry Entry to push
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 已有完整条目时沿用批量协议，保留可能已指定的条目标识。
[[nodiscard]] inline auto add(entry e)
{
  bufferlist in;
  ::cls::log::ops::add_op call;
  // 单条也放进条目序列，服务端会直接使用非空标识作为索引。
  call.entries.push_back(std::move(e));
  // 将条目和追加选项一起编码，供稍后组装请求。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 向外层写操作附加一次调用，成功与否由该写操作报告。
    op.exec(method::add, in);
  }};
}

/// \brief Push an entry to the log
///
/// Append a call to a write operation that adds an entry to the log
///
/// \param timestamp Timestamp of the log entry
/// \param section Annotation string included in the entry
/// \param name Log entry name
/// \param bl Data held in the log entry
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 从时间、分区、名称和载荷构造单条追加请求。
[[nodiscard]] inline auto add(ceph::real_time timestamp, std::string section,
			      std::string name, buffer::list&& bl)
{
  bufferlist in;
  ::cls::log::ops::add_op call;
  // 接管字符串和数据，未指定的索引由服务端生成。
  call.entries.emplace_back(timestamp, std::move(section),
			    std::move(name), std::move(bl));
  // 编码后闭包独立保存请求字节，不再借用传入的载荷对象。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 把这条记录交给日志类的追加方法，执行时由服务端更新日志头。
    op.exec(method::add, in);
  }};
}

/// \brief List log entries
///
/// Append a call to a read operation that lists log entries
///
/// \param from Start of range
/// \param to End of range
/// \param in_marker Point to resume truncated listing
/// \param entries Span giving location to store entries
/// \param result Span giving entries actually stored
/// \param marker Place to store marker to resume truncated listing
/// \param truncated Place to store truncation status (true means
///                  there's more to list)
///
/// \return The ClsReadOp to be passed to WriteOp::exec
// 登记分页查询，调用方提供的存储和非空输出指针须保持有效直到读完成。
[[nodiscard]] inline auto list(ceph::real_time from, ceph::real_time to,
			       std::string in_marker,
			       std::span<entry> entries, std::span<entry>* result,
			       std::string* const out_marker)
{
  using boost::system::error_code;
  bufferlist in;
  ::cls::log::ops::list_op call;
  // 无标记时以起始时间生成索引前缀。
  call.from_time = from;
  // 仅当起始时间非零且结束时间不早于起始时间，服务端才按结束前缀截断。
  call.to_time = to;
  // 非空标记优先于起始前缀，从上次返回的键之后继续。
  call.marker = std::move(in_marker);
  // 按视图容量请求条数，零会触发服务端默认上限，接收条目时须提供足够空间。
  call.max_entries = entries.size();

  // 把时间边界、续读位置和页容量一起编码。
  encode(call, in);
  // 闭包只复制视图和输出地址，底层数组仍归调用方。
  return ClsReadOp{[entries, result, out_marker,
		    in = std::move(in)](ReadOp& op) {
    // 登记回包处理器，让 Objecter 在整笔读完成前填好本页结果。
    op.exec(method::list, in,
	    [entries, result, out_marker](error_code ec, const buffer::list& bl) {
	      ::cls::log::ops::list_ret ret;
	      // 遇到本项或前序子操作的错误就保留原输出，不尝试解码。
	      if (!ec) {
		auto iter = bl.cbegin();
		// 先解出整页，解码异常由 Objecter 汇入操作错误。
		decode(ret, iter);
		// 只有请求返回结果视图时才向数组移入条目。
		if (result) {
		  // 把可见范围缩到实际返回条数，避免读到数组尾部旧值。
		  *result = entries.first(ret.entries.size());
		  // 按索引顺序移入调用方存储，回复结构销毁后条目仍可用。
		  std::move(ret.entries.begin(), ret.entries.end(),
			    entries.begin());
		}
		// 续读标记可独立索取，即使没有接收条目也会更新。
		if (out_marker) {
		  // 仅截断时保留服务端标记，最后一页清空先前的续读位置。
		  *out_marker = (ret.truncated ?
				 std::move(ret.marker) :
				 std::string{});
		}
	      }
	    });
  }};
}

#if 0 // Until we are at last free of GCC11
/// \brief List log entries
///
/// Execute an asynchronous operation that lists log entries
///
/// \param r RADOS handle
/// \param o Object associated with log
/// \param ioc Object locator context
/// \param from Start of range
/// \param to End of range
/// \param in_marker Point to resume truncated listing
///
/// \return (entries, marker) in a way appropriate to the
/// completion token. See Boost.Asio documentation.
template<boost::asio::completion_token_for<
	   void(boost::system::error_code, std::span<entry>,
                std::string)> CompletionToken>
auto list(RADOS& r, Object o, IOContext ioc, ceph::real_time from,
	  ceph::real_time to, std::string in_marker,
	  std::span<entry> entries, CompletionToken&& token)
{
  using namespace std::literals;
  ::cls::log::ops::list_op req;
  req.from_time = from;
  req.to_time = to;
  req.marker = in_marker;
  req.max_entries = entries.size();
  return exec<::cls::log::ops::list_ret>(
    r, std::move(o), std::move(ioc),
    "log"s, "list"s, req,
    [entries](const ::cls::log::ops::list_ret& ret) {
      auto res = entries.first(ret.entries.size());
      std::move(ret.entries.begin(), ret.entries.end(),
		res.begin());
      std::string marker;
      if (ret.truncated) {
	marker = std::move(ret.marker);
      }
      return std::make_tuple(res, std::move(marker));
    }, std::forward<CompletionToken>(token));
}
#endif

/// \brief Get log header
///
/// Append a call to a read operation that returns the log header
///
/// \param header Place to store the log header
///
/// \return The ClsReadOp to be passed to WriteOp::exec
// 构造只读日志头的子操作，省去列举条目。
[[nodiscard]] inline auto info(header* const header)
{
  using boost::system::error_code;
  buffer::list in;
  ::cls::log::ops::info_op call;

  // 即使没有筛选参数，也按日志类协议编码头查询结构。
  encode(call, in);

  // 延迟组装时保留请求字节，头指针仍由调用方管理。
  return ClsReadOp{[header, in = std::move(in)](ReadOp& op) {
    // 将解码函数附在这一项上，使日志头在读完成前就绪。
    op.exec(method::info, in,
	    [header](error_code ec,
		     const buffer::list& bl) {
	      ::cls::log::ops::info_ret ret;
	      // 方法失败时不覆盖调用方原有的头信息。
	      if (!ec) {
		auto iter = bl.cbegin();
		// 按头查询的回复格式解码，异常交给上层回包处理逻辑。
		decode(ret, iter);
		// 允许忽略输出，提供地址时才移交解出的日志头。
		if (header)
		*header = std::move(ret.header);
	      }
	    });
  }};
}

#if 0
/// \brief Get log header
///
/// Execute an asynchronous operation that returns the log header
///
/// \param r RADOS handle
/// \param o Object associated with log
/// \param ioc Object locator context
///
/// \return The log header in a way appropriate to the completion
/// token. See Boost.Asio documentation.
template<typename CompletionToken>
auto info(RADOS& r, Object o, IOContext ioc, CompletionToken&& token)
{
  using namespace std::literals;
  return exec<::cls::log::ops::info_ret>(
    r, std::move(o), std::move(ioc),
    "log"s, "info"s, ::cls::log::ops::info_op{},
    [](const ::cls::log::ops::info_ret& ret) {
      return ret.header;
    }, std::forward<CompletionToken>(token));
}
#endif

// Since trim uses the string markers and ignores the time if the
// string markers are present, there's no benefit to having a function
// that takes both.

/// \brief Trim entries from the log
///
/// Append a call to a write operation that trims a range of entries
/// from the log.
///
/// \param from_time Start of range, based on the timestamp supplied to add
/// \param to_time End of range, based on the timestamp supplied to add
///
/// \warning This operation may succeed even if not all entries have been trimmed.
/// to ensure completion, call repeatedly until the operation returns
/// boost::system::errc::no_message_available
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 按时间构造单轮裁剪，单轮成功后仍可再次检查范围。
[[nodiscard]] inline auto trim(ceph::real_time from_time,
			       ceph::real_time to_time)
{
  bufferlist in;
  ::cls::log::ops::trim_op call;
  // 保持标记为空，让服务端从起始时间生成查找前缀。
  call.from_time = from_time;
  // 服务端将结束时间加 1000 微秒后生成删除区间的排他上界。
  call.to_time = to_time;
  // 固定本轮的时间范围，返回的闭包可稍后加入写操作。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 只登记一轮删除，是否继续由执行写操作的一方判断。
    op.exec(method::trim, in);
  }};
}

/// \brief Beginning marker for trim
///
/// A before-the-beginning marker for log entries, comparing less than
/// any possible entry.
// 空起点让服务端使用默认起始时间前缀。
inline constexpr std::string_view begin_marker{""};

/// \brief End marker for trim
///
/// An after-the-end marker for log entries, comparing greater than
/// any possible entry.
// 用排在常规日志键之后的哨兵表示一直裁剪到末尾。
inline constexpr std::string_view end_marker{"9"};

/// \brief Trim entries from the log
///
/// Append a call to a write operation that trims a range of entries
/// from the log.
///
/// \param from_marker Start of range, based on markers from list
/// \param to_marker End of range, based on markers from list
///
/// \note Use \ref begin_marker to trim everything up to a given point.
/// Use \ref end_marker to trim everything after a given point. Use them
/// both together to trim all entries.
///
/// \warning This operation may succeed even if not all entries have been trimmed.
/// to ensure completion, call repeatedly until the operation returns
/// boost::system::errc::no_message_available
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 按标记构造一轮裁剪，适合删除已处理的一段日志。
[[nodiscard]] inline auto trim(std::string_view from_marker,
			       std::string_view to_marker)
{
  bufferlist in;
  ::cls::log::ops::trim_op call;
  // 复制起始视图，服务端从非空起始键之后寻找首个待删键。
  call.from_marker = std::string{from_marker};
  // 非空结束键由服务端追加零字节构造上界，使该键也被删除。
  call.to_marker = std::string{to_marker};
  // 现在复制并编码边界，返回的单轮操作无需保存原字符串视图。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 把范围删除追加到写请求，空范围可通过 ENODATA 报告。
    op.exec(method::trim, in);
  }};
}


#if 0 // Until we're freed from GCC11
// Asio's co_compse generates spurious warnings when compiled with
// -O0. the 'mismatched' `operator new` calls directly into the
// matching `operator new`, returning its result.
#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wmismatched-new-delete"


/// \brief Trim entries from the log
///
/// Execute an asynchronous operation that trims a range of entries
/// from the log.
///
/// \param op Write operation to modify
/// \param from_marker Start of range, based on markers from list
/// \param to_marker End of range, based on markers from list
///
/// \note Use \ref begin_marker to trim everything up to a given point.
/// Use \ref end_marker to trim everything after a given point. Use them
/// both together to trim all entries.
///
/// \return As appropriate to the completion token. See Boost.Asio
/// documentation.
template<typename CompletionToken>
auto trim(RADOS& r, Object oid, IOContext ioc, std::string_view from_marker,
	  std::string_view to_marker, CompletionToken&& token)
{
  namespace asio = boost::asio;
  using boost::system::error_code;
  using boost::system::system_error;
  using ceph::real_time;
  using boost::system::errc::no_message_available;

  return asio::async_initiate<CompletionToken,
			      void(error_code)>
    (asio::experimental::co_composed<void(error_code)>
     ([](auto state, RADOS& r, Object oid, IOContext ioc,
	 std::string_view from_marker, std::string_view to_marker) -> void {
       try {
	 for (;;) {
	   co_await r.execute(oid, ioc,
			      WriteOp{}.exec(trim(from_marker, to_marker)),
			      asio::deferred);
	 }
       } catch (const system_error& e) {
	 if (e.code() != no_message_available) {
	   co_return e.code();
	 }
       }
       co_return error_code{};
     }, r.get_executor()),
     token, std::ref(r), std::move(oid), std::move(ioc),
     from_marker, to_marker);
}

/// \brief Trim entries from the log
///
/// Execute an asynchronous operation that trims a range of entries
/// from the log.
///
/// \param op Write operation to modify
/// \param from_time Start of range, based on the timestamp supplied to add
/// \param to_time End of range, based on the timestamp supplied to add
///
/// \return As appropriate to the completion token. See Boost.Asio
/// documentation.
template<typename CompletionToken>
auto trim(RADOS& r, Object oid, IOContext ioc, ceph::real_time from_time,
	  ceph::real_time to_time, CompletionToken&& token)
{
  namespace asio = boost::asio;
  using boost::system::error_code;
  using boost::system::system_error;
  using ceph::real_time;
  using boost::system::errc::no_message_available;

  return asio::async_initiate<CompletionToken,
			      void(error_code)>
    (asio::experimental::co_composed<void(error_code)>
     ([](auto state, RADOS& r, Object oid, IOContext ioc,
	 real_time from_time, real_time to_time) -> void {
       try {
	 for (;;) {
	   co_await r.execute(oid, ioc, WriteOp{}.exec(trim(from_time, to_time)),
			      asio::deferred);
	 }
       } catch (const system_error& e) {
	 if (e.code() != no_message_available) {
	   co_return e.code();
	 }
       }
       co_return error_code{};
     }, r.get_executor()),
     token, std::ref(r), std::move(oid), std::move(ioc), from_time, to_time);
}
#pragma GCC diagnostic pop
#endif


/// \brief Trim entries from the log
///
/// Execute an asynchronous operation that trims a range of entries
/// from the log.
///
/// \param op Write operation to modify
/// \param from_marker Start of range, based on markers from list
/// \param to_marker End of range, based on markers from list
///
/// \note Use \ref begin_marker to trim everything up to a given point.
/// Use \ref end_marker to trim everything after a given point. Use them
/// both together to trim all entries.
///
/// \return As appropriate to the completion token. See Boost.Asio
/// documentation.
// 反复执行同一标记区间的裁剪，直到服务端报告范围已空。
template <typename E>
boost::asio::awaitable<void, E>
trim(RADOS& r, Object oid, IOContext ioc,
     std::string_view from_marker, std::string_view to_marker,
     boost::asio::use_awaitable_t<E> ua = boost::asio::use_awaitable)
{
  using boost::system::error_code;
  using boost::system::system_error;
  using ceph::real_time;
  using boost::system::errc::no_message_available;

  // 每轮重新读取两个视图，底层字符串须跨越所有等待点保持有效。
  for (;;) try {
      // 等待本轮写完成再发下一轮，成功一次仍要重新检查范围。
      co_await r.execute(oid, ioc,
			 WriteOp{}.exec(trim(from_marker, to_marker)),
			 ua);
    } catch (const system_error& e) {
      // 仅把 ENODATA 视为正常终点，其他错误原样抛给等待者。
      if (e.code() != no_message_available) {
	throw;
      }
      // 确认没有待删键后结束整个协程。
      co_return;
    }
}

/// \brief Trim entries from the log
///
/// Execute an asynchronous operation that trims a range of entries
/// from the log.
///
/// \param op Write operation to modify
/// \param from_time Start of range, based on the timestamp supplied to add
/// \param to_time End of range, based on the timestamp supplied to add
///
/// \return As appropriate to the completion token. See Boost.Asio
/// documentation.
// 按固定时间边界重复裁剪，将多次写入合为一次可等待操作。
template<typename E>
boost::asio::awaitable<void, E>
trim(RADOS& r, Object oid, IOContext ioc,
     ceph::real_time from_time, ceph::real_time to_time,
     boost::asio::use_awaitable_t<E> ua = boost::asio::use_awaitable)
{
  using boost::system::error_code;
  using boost::system::system_error;
  using ceph::real_time;
  using boost::system::errc::no_message_available;

  // 每轮沿用原时间范围，让服务端重新定位剩余的首个键。
  for (;;) try {
      // 每次构造新的写操作，等待完成后再决定是否继续。
      co_await r.execute(oid, ioc, WriteOp{}.exec(trim(from_time, to_time)),
			 ua);
    } catch (const system_error& e) {
      // 除范围已空外的错误都要上抛，先前成功的轮次不会在这里撤销。
      if (e.code() != no_message_available) {
	throw;
      }
      // 收到 ENODATA 后向上层报告裁剪完成。
      co_return;
    }
}

/// \brief List log entries
///
/// Execute an asynchronous operation that lists log entries
///
/// \param r RADOS handle
/// \param o Object associated with log
/// \param ioc Object locator context
/// \param from Start of range
/// \param to End of range
/// \param in_marker Point to resume truncated listing
///
/// \return (entries, marker) in a way appropriate to the
/// completion token. See Boost.Asio documentation.
// 异步列举一页，返回借用原数组的有效视图和独立的续读字符串。
template<typename E>
boost::asio::awaitable<std::tuple<std::span<entry>,
				  std::string>,
		       E>
list(RADOS& r, Object o, IOContext ioc, ceph::real_time from,
     ceph::real_time to, std::string in_marker,
     std::span<entry> entries,
     boost::asio::use_awaitable_t<E> ua = boost::asio::use_awaitable)
{
  using namespace std::literals;
  ReadOp op;
  // 将两项输出保存在协程帧中，供回包处理器在挂起期间写入。
  std::span<entry> out;
  std::string out_marker;
  // 把单页查询的输出绑定到局部变量，条目写入调用方的数组。
  op.exec(list(from, to, in_marker, entries, &out, &out_marker));
  // 等待整笔读取完成，失败时异常会阻止返回未填好的结果。
  co_await r.execute(std::move(o), std::move(ioc), std::move(op), nullptr, ua);
  // 转交实际填充的区间，调用方可用非空标记请求下一页。
  co_return std::make_tuple(out, std::move(out_marker));
}

/// \brief Get log header
///
/// Execute an asynchronous operation that returns the log header
///
/// \param r RADOS handle
/// \param o Object associated with log
/// \param ioc Object locator context
///
/// \return The log header in a way appropriate to the completion
/// token. See Boost.Asio documentation.
// 等待日志头查询并按值返回，调用者无需管理回调输出指针。
template<typename E>
boost::asio::awaitable<header, E>
info(RADOS& r, Object o, IOContext ioc,
     boost::asio::use_awaitable_t<E> ua = boost::asio::use_awaitable)
{
  using namespace std::literals;
  ReadOp op;
  // 协程帧保存头对象，挂起时提供给处理器的地址仍然有效。
  header h;
  // 只登记头查询和回填地址，不请求汇总输出。
  op.exec(info(&h));
  // 成功恢复时头信息已由子操作填入，读取错误由等待表达式传播。
  co_await r.execute(std::move(o), std::move(ioc), std::move(op), nullptr, ua);
  // 按值交回日志头，避免返回指向协程局部变量的引用。
  co_return h;
}

} // namespace neorados::cls::log
