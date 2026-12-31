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

/// \file neorados/cls/version.h
///
/// \brief NeoRADOS interface to object versioning class
///
/// The `version` object class stores a version in the extended
/// attributes of an object to help coordinate multiple writers. This
/// version comprises a byte string and an integer. The integers are
/// comparable and can be compared with the operators in
/// `VersionCond`. The byte strings are incomparable. Two versions
/// with different strings will always conflict.

#include <utility>

#include <boost/asio/async_result.hpp>
#include <boost/asio/use_awaitable.hpp>
#include <boost/system/error_code.hpp>

#include "include/neorados/RADOS.hpp"

#include "cls/version/cls_version_ops.h"
#include "cls/version/cls_version_types.h"

#include "neorados/cls/common.h"

namespace neorados::cls::version {
/// \brief Set the object version
///
/// Append a call to a write operation to set the object's version.
///
/// \param ver Version to set
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 构造覆盖版本属性的写操作，显式指定版本号和标签。
[[nodiscard]] inline auto set(const obj_version& ver)
{
  buffer::list in;
  cls_version_set_op call;
  // 复制调用方给定的版本，后续修改原对象不会改变本次请求。
  call.objv = ver;
  // 把完整版本编码到请求中，闭包无需保存对原参数的引用。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 登记设置方法，执行时由对象类写入版本属性。
    op.exec(::cls::version::method::set, in);
  }};
}

/// \brief Unconditional increment version
///
/// Append a call to a write operation to increment the integral
/// portion of a version.
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 构造不带比较条件的递增操作，可与同一对象的数据写入组合。
[[nodiscard]] inline auto inc()
{
  buffer::list in;
  // 保持条件列表为空，让服务端直接使用读到的当前版本。
  cls_version_inc_op call;
  // 即使没有条件也要编码完整请求结构。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 服务端在版本缺失时先初始化，再递增并写回版本。
    op.exec(::cls::version::method::inc, in);
  }};
}

/// \brief Conditionally increment version
///
/// Append a call to a write operation to increment the object's
/// version if condition is met. If the condition is not met, the
/// operation fails with `std::errc::resource_unavailable_try_again`.
///
/// \param ver Version to compare stored object version against
/// \param cond Comparison operator
///
/// \return The ClsWriteOp to be passed to WriteOp::exec
// 将版本比较和递增放在一次类方法调用中，条件不满足时返回 ECANCELED。
[[nodiscard]] inline auto inc(const obj_version& objv, const VersionCond cond)
{
  buffer::list in;
  cls_version_inc_op call;
  // 填入协议中的版本字段，实际递增的基数由服务端读取。
  call.objv = objv;

  obj_version_cond c;
  // 比较方式决定使用版本号、标签还是完整版本。
  c.cond = cond;
  // 把传入版本作为比较目标，当前对象版本位于比较运算左侧。
  c.ver = objv;

  // 服务端遍历条件列表检查，这里只加入一个约束。
  call.conds.push_back(c);

  // 将版本及其比较条件一并保存到待执行的请求。
  encode(call, in);
  return ClsWriteOp{[in = std::move(in)](WriteOp& op) {
    // 选择带条件的入口，比较通过后才递增当前版本。
    op.exec(::cls::version::method::inc_conds, in);
  }};
}

/// \brief Assert condition on stored version
///
/// Append a call to an operation that verifies the stored version has
/// the specified relationship to the supplied version. If the
/// condition is not met, the operation fails with
/// `std::errc::operation_canceled`.
///
/// \param ver Version to compare stored object version against
/// \param cond Comparison operator
///
/// \return The ClsOp to be passed to {Read,Write}Op::exec
// 为读写操作附加版本前置检查，调用方应把它放在受约束的子操作之前。
[[nodiscard]] inline auto check(const obj_version& ver, const VersionCond cond)
{
  buffer::list in;
  cls_version_check_op call;
  // 按检查协议保存版本快照，后续不再引用调用方对象。
  call.objv = ver;

  obj_version_cond c;
  // 例如 GE 只检查当前版本号是否大于等于目标值，不比较标签。
  c.cond = cond;
  // 把比较目标写入服务端实际遍历的条件项。
  c.ver = ver;

  // 即使只有一个条件也要放入列表，空列表会直接通过检查。
  call.conds.push_back(c);

  // 将条件和版本一起编码，供后续组装复合操作。
  encode(call, in);
  // 返回通用子操作，使同一检查能用于读取前或覆盖写入前。
  return ClsOp{[in = std::move(in)](Op& op) {
    // 检查本身不递增版本，条件失败由服务端以 ECANCELED 中止。
    op.exec(::cls::version::method::check_conds, in);
  }};
}

/// \brief Read the stored object version
///
/// Append a call to a read operation that reads the stored version.
///
/// \param objv Location to store the version
///
/// \return The ClsReadOp to be passed to ReadOp::exec
// 登记版本读取，非空输出指针在回包处理完成前必须保持有效。
[[nodiscard]] inline auto read(obj_version* const objv)
{
  using boost::system::error_code;
  // 闭包只保留输出地址，等待调用方把它应用到读操作。
  return ClsReadOp{[objv](ReadOp& op) {
    namespace sys = boost::system;
    // 读取当前对象的版本属性不需要额外输入。
    bufferlist inbl;
    // 绑定单项回包处理器，由 Objecter 在通知整笔读完成前调用。
    op.exec(::cls::version::method::read, std::move(inbl),
	    [objv](error_code ec,
		   const buffer::list& bl) {
	      cls_version_read_ret ret;
	      // 本项或更早的子操作失败时不改写输出。
	      if (!ec) {
		auto iter = bl.cbegin();
		try {
		  // 按版本回复结构解码，成功后才能取出版本号和标签。
		  decode(ret, iter);
		} catch (const sys::system_error& e) {
		  // This works by accident in the paleorados version,
		  // since they just don't report decode errors.
		  // 这里仅按异常码兼容缓冲区耗尽，未要求回复长度为零。
		  if (e.code() == buffer::errc::end_of_buffer) {
		    // 有接收地址时先清空旧版本，该分支随后仍会执行下方赋值。
		    if (objv) {
		      objv->clear();
		    }
		  } else {
		    // 其他解码异常继续抛出，由 Objecter 计入操作错误。
		    throw;
		  }
		}
		// 只要提供了指针就移入当前回复字段，包括前面捕获缓冲区耗尽的情况。
		if (objv)
		  *objv = std::move(ret.objv);
	      }
	    });
  }};
}

#if 0 // Disabled until we're off GCC11
/// \brief Read the stored object version
///
/// Execute an asynchronous operation that reads the stored version.
///
/// \param r RADOS handle
/// \param o Object to query
/// \param ioc IOContext determining the object location
/// \param token Boost.Asio CompletionToken
///
/// \return The object version in a way appropriate to the completion
/// token. See Boost.Asio documentation.
template<boost::asio::completion_token_for<
	   void(boost::system::error_code, obj_version)> CompletionToken>
inline auto read(RADOS& r, Object o, IOContext ioc,
		 CompletionToken&& token)
{
  using namespace std::literals;
  return exec<cls_version_read_ret>(
    r, std::move(o), std::move(ioc),
    ::cls::version::method::read, nullptr,
    [](cls_version_read_ret&& ret) {
      return std::move(ret.objv);
    }, std::forward<CompletionToken>(token));
}
#endif

/// \brief Read the stored object version
///
/// Execute an asynchronous operation that reads the stored version.
///
/// \param r RADOS handle
/// \param o Object to query
/// \param ioc IOContext determining the object location
///
/// \return The object version in a way appropriate to the completion
/// token. See Boost.Asio documentation.
// 以协程方式读取版本，等待结束后按值交给调用方。
template<typename E>
inline boost::asio::awaitable<obj_version, E>
read(RADOS& r, Object o, IOContext ioc,
     // Hack to avoid changing most current uses
     boost::asio::use_awaitable_t<E> = boost::asio::use_awaitable)
{
  ReadOp op;
  // 在协程帧里保存版本，使回包处理器跨等待点仍能使用其地址。
  obj_version objv;
  // 把输出绑定到版本子操作，整笔读取无需额外汇总缓冲区。
  op.exec(read(&objv));
  // 提交读操作并等待完成，失败时由等待表达式抛出异常。
  co_await r.execute(std::move(o), std::move(ioc), std::move(op),
		     nullptr, boost::asio::use_awaitable);
  // 正常恢复后返回处理器写入的版本，局部存储可随协程结束而释放。
  co_return objv;
}
} // namespace neorados::cls::version
