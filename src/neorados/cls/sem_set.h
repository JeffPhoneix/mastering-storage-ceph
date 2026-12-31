// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2024 IBM
 *
 * See file COPYING for license information.
 *
 */

#pragma once

/// \file neodrados/cls/sem_set.h
///
/// \brief NeoRADOS interface to semaphore set class
///
/// The `sem_set` object class stores a set of strings with associated
/// semaphores in OMAP.

#include <cstdint>
#include <initializer_list>
#include <string>

#include <boost/system/error_code.hpp>
#include <boost/system/system_error.hpp>

#include "include/buffer.h"

#include "include/neorados/RADOS.hpp"

#include "cls/sem_set/ops.h"

namespace neorados::cls::sem_set {
using namespace std::literals;

/// \brief The maximum number of keys per op
///
// 一次增减最多接受 1000 个不同的键，超过限制由服务端返回 E2BIG。
using ::cls::sem_set::max_keys;

/// \brief Increment semaphore
///
/// Append a call to a write operation that increments the semaphore
/// on a key.
///
/// \param key Key to increment
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 构造单键加一操作，键不存在时服务端从零开始计数。
[[nodiscard]] inline auto increment(std::string key)
{
  namespace ss = ::cls::sem_set;
  buffer::list in;
  // 把键转入请求的集合，单键与批量共用相同的编码。
  ss::increment call{std::move(key)};
  // 立即编码，后续组装写请求时不再访问原字符串。
  encode(call, in);
  // 由闭包持有输入字节，调用方决定将它加入哪笔写。
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 登记服务端读改写，计数变化需等外层写操作执行。
    op.exec(ss::method::increment, in);
  }};
}

/// \brief Increment semaphores
///
/// Append a call to a write operation that increments the semaphores
/// on a set of keys.
///
/// \param keys Keys to increment
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 用初始化列表指定一组要各加一次的键。
[[nodiscard]] inline auto increment(std::initializer_list<std::string> keys)
{
  namespace ss = ::cls::sem_set;
  namespace buffer = ::ceph::buffer;
  buffer::list in;
  // 请求内部用集合保存键，列表中重复出现的键只计一次。
  ss::increment call{keys};
  // 在临时列表失效前完成编码。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 整组作为一次类方法调用加入写操作，超限时这里不会自动拆批。
    op.exec(ss::method::increment, in);
  }};
}

/// \brief Increment semaphores
///
/// Append a call to a write operation that increments the semaphores
/// on a set of keys.
///
/// \param keys Keys to increment
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 接管已去重的键集合，为每个键登记一次递增。
[[nodiscard]] inline auto increment(boost::container::flat_set<std::string> keys)
{
  namespace ss = ::cls::sem_set;
  namespace buffer = ::ceph::buffer;
  buffer::list in;
  // 将集合移入请求，避免逐个重新构造键。
  ss::increment call{std::move(keys)};
  // 序列化这批键，返回的闭包无需再持有集合。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 把整批递增交给同一对象上的写操作执行。
    op.exec(ss::method::increment, in);
  }};
}

/// \brief Increment semaphores
///
/// Append a call to a write operation that increments the semaphores
/// on a set of keys.
///
/// \param keys Keys to increment
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 从可转换为字符串的输入区间构造递增请求。
template<std::input_iterator I>
[[nodiscard]] inline auto increment(I begin, I end)
  requires std::is_convertible_v<typename std::iterator_traits<I>::value_type,
				 std::string>
{
  namespace ss = ::cls::sem_set;
  namespace buffer = ::ceph::buffer;
  buffer::list in;
  // 读取左闭右开区间并去重，重复键不会产生多次增量。
  ss::increment call{begin, end};
  // 先编码再返回，异步阶段无需保持迭代器有效。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 追加一次集合递增，调用方按不同键的数量控制批次。
    op.exec(ss::method::increment, in);
  }};
}

/// \brief Decrement semaphore
///
/// Append a call to a write operation that decrements the semaphore
/// on a key.
///
/// \param key Key to decrement
/// \param grace Don't decrement anything decremented more recently.
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 构造带宽限期的单键递减，默认零纳秒表示无需额外等待。
[[nodiscard]] inline auto
decrement(std::string key, ceph::timespan grace = 0ns)
{
  namespace ss = ::cls::sem_set;
  namespace buffer = ::ceph::buffer;
  buffer::list in;
  // 传递时间间隔，服务端按该键上次递减时间判断是否跳过。
  ss::decrement call{std::move(key), grace};
  // 将键与宽限期一起编码，客户端无需读取服务器时钟。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 执行时缺键会报错，通过时间检查后计数不大于一的键会被删除。
    op.exec(ss::method::decrement, in);
  }};
}

/// \brief Decrement semaphores
///
/// Append a call to a write operation that decrements the semaphores
/// on a set of keys.
///
/// \param keys Keys to decrement
/// \param grace Don't decrement anything decremented more recently.
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 为列表中的不同键设置同一递减宽限期。
[[nodiscard]] inline auto
decrement(std::initializer_list<std::string> keys, ceph::timespan grace = 0ns)
{
  namespace ss = ::cls::sem_set;
  namespace buffer = ::ceph::buffer;
  // 先按键去重，避免同一请求对一个计数器重复扣减。
  buffer::list in;
  // 编码整个集合，宽限期由服务端逐键判断。
  ss::decrement call{keys, grace};
  encode(call, in);
  // 登记一次批量递减，处于宽限期内的键可被跳过而不报错。
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    op.exec(ss::method::decrement, in);
  }};
}

/// \brief Decrement semaphores
///
/// Append a call to a write operation that decrements the semaphores
/// on a set of keys.
///
/// \param keys Keys to decrement
/// \param grace Don't decrement anything decremented more recently.
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 将已整理好的键集合交给服务端按各自的上次递减时间处理。
[[nodiscard]] inline auto
decrement(boost::container::flat_set<std::string> keys, ceph::timespan grace = 0ns)
{
  namespace ss = ::cls::sem_set;
  namespace buffer = ::ceph::buffer;
  buffer::list in;
  // 接管集合并保留共同的时间间隔，不在客户端预先筛除键。
  ss::decrement call{std::move(keys), grace};
  // 把本批键和间隔保存在编码结果中，供返回的闭包使用。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 只追加一个子操作，成功也可能有键因时钟回退而未递减。
    op.exec(ss::method::decrement, in);
  }};
}

/// \brief decrement semaphores
///
/// Append a call to a write operation that decrements the semaphores
/// on a set of keys.
///
/// \param keys Keys to decrement
/// \param grace Don't decrement anything decremented more recently.
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 通过输入区间选择待递减的键，调用方可按批次划分范围。
template <std::input_iterator I>
[[nodiscard]] inline auto
decrement(I begin, I end, ceph::timespan grace = 0ns)
  requires std::is_convertible_v<typename I::value_type, std::string>
{
  namespace ss = ::cls::sem_set;
  namespace buffer = ::ceph::buffer;
  buffer::list in;
  // 取区间内的不同键，宽限期对这一批中的所有键生效。
  ss::decrement call{begin, end, grace};
  // 同步编码后即可释放输入区间，提交时只使用编码结果。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 把递减附在外层写操作上，不在此处等待服务端结果。
    op.exec(ss::method::decrement, in);
  }};
}

/// \brief Reset semaphore
///
/// Append a call to a write operation that reset the semaphore
/// on a key to a given value.
///
/// \param key Key to reset
/// \param val Value to set it to
///
/// \note This function exists to be called by radosgw-admin when the
/// administrator wants to reset a semaphore. It should not be called
/// in normal RGW operation and can lead to unreplicated objects.
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 管理员修正计数时直接指定绝对值，传零也会写入该值。
[[nodiscard]] inline auto reset(std::string key, std::uint64_t val)
{
  namespace ss = ::cls::sem_set;
  buffer::list in;
  // 把键和无符号计数配成一项，无需先读取旧值。
  ss::reset call{std::move(key), val};
  // 将目标值编码到请求中，延后提交也不受调用方变量变化影响。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 执行时由服务端写入新的计数记录，替换原有的递减时间状态。
    op.exec(ss::method::reset, in);
  }};
}

/// \brief List keys and semaphores
///
/// Append a call to a read operation that lists keys and semaphores
///
/// \note This *appends* to the `entries`, it does not *clear* it.
///
/// \param count Number of entries to fetch
/// \param cursor Where to start
/// \param entries Unordered list to which entries are appended
/// \param new_cursor Where to start for the next iteration, empty if completed
///
/// \return The ClsReadOp to be passed to WriteOp::exec
// 按游标读取一页计数，可合并到已有映射并独立取回下一页游标。
[[nodiscard]] inline auto list(
  std::uint64_t count, std::string cursor,
  boost::container::flat_map<std::string, std::uint64_t>* const entries,
  std::string* const new_cursor)
{
  namespace ss = ::cls::sem_set;
  namespace sys = ::boost::system;
  namespace buffer = ::ceph::buffer;
  buffer::list in;
  ::cls::sem_set::list_op call;
  // 按键数限制本次读取，零条时服务端不进入扫描循环。
  call.count = count;
  // 传入上页游标，空字符串用于从头列举。
  call.cursor = std::move(cursor);

  // 先编码当前位置，调用方可以复用原游标变量接收下一位置。
  encode(call, in);
  // 闭包借用两个输出地址，非空指针须有效到整笔读完成。
  return ClsReadOp{[entries, new_cursor,
		    in = std::move(in)](ReadOp& op) {
    // 把页解码登记为子操作处理器，回包时先填结果再完成外层读。
    op.exec(ss::method::list, in,
	    [entries, new_cursor](sys::error_code ec, const buffer::list& bl) {
	      ss::list_ret ret;
	      // 方法出错时保留原映射和游标，错误由外层读操作报告。
	      if (!ec) {
		auto iter = bl.cbegin();
		try {
		  // 将本页键值和续读位置一起解出，解码成功前不合并数据。
		  decode(ret, iter);
		} catch (const sys::system_error& e) {
		  // 仅在回复长度为零且解码读到末尾时按空页兼容处理。
		  if (e.code() == buffer::errc::end_of_buffer &&
		      bl.length() == 0) {
		    // It looks like if the object doesn't exist the
		    // CLS function isn't called and we don't get
		    // -ENOENT even though we get it for the op, we
		    // just get an empty buffer. This is crap.
		    // 空页没有新的续读位置，清空调用方提供的游标。
		    if (new_cursor) {
		      new_cursor->clear();
		    }
		    // 保留此前已累计的条目，这里只结束子操作处理器。
		    return;
		  } else {
		    // 非空残缺回复或其他解码错误交给 Objecter 报告。
		    throw;
		  }
		}
		// 允许只查询游标，此时无需合并键值。
		if (entries) {
		  // 按原有数量与本页条数之和预留容量。
		  entries->reserve(entries->size() + ret.kvs.size());
		  // 合并新键，已存在的同名键保留原值。
		  entries->merge(std::move(ret.kvs));
		}
		// 请求游标时接收服务端返回的位置，正常扫到末尾时为空。
		if (new_cursor) {
		  *new_cursor = std::move(ret.cursor);
		}
	      }
	    });
  }};
}

/// \brief List keys and semaphores
///
/// Append a call to a read operation that lists keys and semaphores
///
/// \param count Number of entries to fetch
/// \param cursor Where to start
/// \param out Output iterator
/// \param new_cursor Where to start for the next iteration, empty if completed
///
/// \return The ClsReadOp to be passed to WriteOp::exec
// 将一页键值写入输出迭代器，目标容器由调用方保持有效。
template<std::output_iterator<std::pair<std::string, std::uint64_t>> I>
[[nodiscard]] inline auto list(std::uint64_t count,
			       std::string cursor, I output,
			       std::string* const new_cursor)
{
  namespace ss = ::cls::sem_set;
  using boost::system::error_code;
  namespace buffer = ::ceph::buffer;
  buffer::list in;
  ::cls::sem_set::list_op call;
  // 条数限制传给服务端，调用方要为输出迭代器准备足够空间。
  call.count = count;
  // 从上次扫描位置续读，输入游标会在提交前被编码。
  call.cursor = std::move(cursor);

  // 将页大小和起点固化为只读请求。
  encode(call, in);
  // 按值保留迭代器和游标地址，闭包不拥有其指向的存储。
  return ClsReadOp{[output, new_cursor,
		    in = std::move(in)](ReadOp& op) {
    // 读回复到达时执行输出，构造操作时不会推进迭代器。
    op.exec(ss::method::list, in,
	    [output, new_cursor](error_code ec, const buffer::list& bl) {
	      ss::list_ret ret;
	      // 仅在子操作成功时消费回复，避免向目标写入无效值。
	      if (!ec) {
		auto iter = bl.cbegin();
		// 该重载直接解码，空缓冲区导致的异常也会传给回包处理层。
		decode(ret, iter);
		// 依次输出本页全部键值，重复键如何处理取决于输出目标。
		std::move(ret.kvs.begin(), ret.kvs.end(), output);
		// 输出完成后再交回可选游标，供调用方继续扫描。
		if (new_cursor) {
		  *new_cursor = std::move(ret.cursor);
		}
	      }
	    });
  }};
}
} // namespace neorados::cls::sem_set
