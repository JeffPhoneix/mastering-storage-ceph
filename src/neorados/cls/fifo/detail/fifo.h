// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <cerrno>
#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>

#include <boost/asio/as_tuple.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/co_composed.hpp>
#include <boost/asio/deferred.hpp>

#include "include/neorados/RADOS.hpp"

#include "common/async/service.h"

#include "common/dout.h"
#include "common/dout_fmt.h"
#include "common/strtol.h"

#include "cls/fifo/cls_fifo_types.h"
#include "cls/fifo/cls_fifo_ops.h"

#include "neorados/cls/common.h"
#include "neorados/cls/fifo/entry.h"

#pragma once

/// \file neorados/cls/fifo/detail/fifo.h
///
/// \brief NeoRADOS implementation of FIFO class

namespace neorados::cls::fifo {
class FIFOtest;
namespace detail {

namespace asio = boost::asio;
namespace sys = boost::system;

namespace async = ceph::async;
namespace buffer = ceph::buffer;
namespace fifo = ::rados::cls::fifo;

using neorados::RADOS;
using neorados::Object;
using neorados::IOContext;
using neorados::ReadOp;
using neorados::WriteOp;


// FIFO 句柄共享这份队列状态，执行上下文通过侵入式链表通知实例停机。
class FIFOImpl : public std::enable_shared_from_this<FIFOImpl>,
		 public async::service_list_base_hook {
  friend FIFOtest;
  // 服务需要访问私有的停机入口，链表成员本身不延长实例寿命。
  friend async::service<FIFOImpl>;

  // 日志循环用小于判断，追加和裁剪用小于等于判断，实际尝试次数有别。
  /// Maximum number of retries if we run into a conflict. Limited to
  /// keep us from locking up if we never hit the end condition.
  static constexpr auto MAX_RACE_RETRIES = 10;

  // 保留客户端句柄，分片操作和元数据操作共用它的执行器。
  /// RADOS handle
  RADOS rados;
  // 这里保存队列元数据对象名，写入数据的头分片另由编号定位。
  /// Head object
  const Object obj;
  // 元数据与分片沿用同一池和命名空间，仅切换对象名。
  /// Locator
  const IOContext ioc;
  // 打开时从服务端取得分片头字节数，本类组批时没有扣除这一项。
  /// Total size of the part header.
  std::uint32_t part_header_size;
  // 每条记录在载荷之外占用的字节数，用于估算一批记录的空间。
  /// The additional space required to store an entry, above the size
  /// of the entry itself.
  std::uint32_t part_entry_overhead;

  // 引用客户端执行上下文中的服务，供构造和析构登记实例。
  async::service<FIFOImpl>& svc;
  // 构造时分配取消用的子系统编号，本文件的 execute 调用仍用默认编号零。
  std::uint64_t subsystem = 0;

  // 执行上下文关闭时按实例编号请求取消，覆盖范围取决于请求提交时的编号。
  void service_shutdown() {
    // In case the last owner of a reference is an op we're about to
    // cancel. (This can happen if the `RADOS` object
    // 取消可能释放在途操作持有的最后一个引用，先让实例存活到本函数返回。
    auto service_ref = shared_from_this();
    // 将取消请求交给客户端，此处没有等待每个操作完成。
    rados.cancel_subsystem(subsystem);
  }

  // 缓存队列实例版本、分片范围和待重放日志，其他客户端可独立更新远端副本。
  /// Local copy of FIFO data
  fifo::info info;

  // 这把锁协调本地快照与回写，跨客户端冲突由元数据对象上的版本校验发现。
  /// Mutex protecting local data;
  std::mutex m;

public:

  // 构造阶段只绑定对象和服务，布局参数由后续打开操作填入。
  /// Constructor
  ///
  /// \param rados RADOS handle
  /// \param obj Head object
  /// \param ioc Locator
  /// \param part_header_size Total size of the part header.
  /// \param part_entry_overhead The additional space required to
  ///                            store an entry, above the size of the
  ///                            entry itself.
  FIFOImpl(RADOS rados, Object obj, IOContext ioc)
    : rados(rados), obj(std::move(obj)), ioc(std::move(ioc)),
      // 从客户端执行器所属的上下文获取共享服务，使关闭通知与客户端使用同一上下文。
      svc(boost::asio::use_service<ceph::async::service<FIFOImpl>>(
	    boost::asio::query(rados.get_executor(),
			       boost::asio::execution::context))),
      // 向客户端申请独立的子系统编号，供停机时指定取消范围。
      subsystem(rados.new_subsystem()) {
    // 登记后上下文关闭时才能找到这个实例。
    svc.add(*this);
  }

  // 实例销毁时解除登记，避免服务继续引用失效的链表节点。
  ~FIFOImpl() {
    svc.remove(*this);
  }

  // 列举与裁剪共享同一种位置标记，跨分片后偏移重新计数。
  /// A marker is a part number and byte offset used to indicate an
  /// entry.
  struct marker {
    // 分片编号参与拼接对象名，零表示第一个分片。
    std::int64_t num = 0;
    // 记录在分片内的字节位置，零用于从当前可读起点列举。
    std::uint64_t ofs = 0;

    // 默认的两个零仅作初值，解析空串时还要代入队尾编号。
    /// Default constructor
    marker() = default;

    // 用列举回包或分片头中的记录起始偏移构造标记。
    /// Construct from part and offset
    ///
    /// \param num Part number
    /// \param ofs Offset within the part
    marker(std::int64_t num, std::uint64_t ofs) : num(num), ofs(ofs) {}

    // 把位置编码成调用方可保存并传回的续读标记。
    /// Return a string representation of the marker
    std::string to_string() {
      // 两个十进制字段各补足二十位，以冒号分隔，非负位置可按字典序比较。
      return fmt::format("{:0>20}:{:0>20}", num, ofs);
    }
  };


  /// \name Primitives
  ///
  /// Low-level coroutininized operations in the FIFO objclass.
  ///@{

  // 两种 get_meta 都向元数据对象发送可选版本约束，未指定时读取当前版本。
  // 常规路径由公共 exec 编码并等待读完成，检查子操作结果后解码，转换函数拆出队列信息和两项字节数。
  // 兼容路径显式组装 ReadOp，等待 execute 后才解码，捕获系统错误时返回错误码、空信息和两个零。
#if !defined(BROKEN_CO_COMPOSED)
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
  template<asio::completion_token_for<
    void(sys::error_code, fifo::info, uint32_t, uint32_t)> CompletionToken>
  static auto get_meta(RADOS& rados, Object obj, IOContext ioc,
		       std::optional<fifo::objv> objv,
		       CompletionToken&& token) {
    ReadOp op;
    fifo::op::get_meta gm;
    gm.version = objv;
    return exec<fifo::op::get_meta_reply>(
      rados, std::move(obj), std::move(ioc),
      fifo::method::get_meta, std::move(gm),
      [](fifo::op::get_meta_reply&& ret) {
	return std::make_tuple(std::move(ret.info),
			       ret.part_header_size,
			       ret.part_entry_overhead);
      }, std::forward<CompletionToken>(token));
  }
#else // BROKEN_CO_COMPOSED
  /// \brief Retrieve FIFO metadata
  ///
  /// \param rados RADOS handle
  /// \param obj Head object for FIFO
  /// \param ioc Locator
  /// \param objv Operation will fail if FIFO is not at this version
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return The metadata info, part header size, and entry overhead
  /// in a way appropriate to the completion token.
  template<asio::completion_token_for<
    void(sys::error_code, fifo::info, uint32_t, uint32_t)> CompletionToken>
  static auto get_meta(RADOS& rados, Object obj, IOContext ioc,
		       std::optional<fifo::objv> objv,
		       CompletionToken&& token) {
    return asio::async_initiate<
      CompletionToken, void(sys::error_code, fifo::info,
			    uint32_t, uint32_t)>
      (asio::co_composed<
	void(sys::error_code, fifo::info, uint32_t, uint32_t)>
       ([](auto state, RADOS& r, Object obj, IOContext ioc,
	   std::optional<fifo::objv> objv) -> void {
	 try {
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());
	   buffer::list in;
	   fifo::op::get_meta gm;
	   gm.version = objv;
	   encode(gm, in);
	   ReadOp op;
	   buffer::list out;
	   op.exec(fifo::method::get_meta, in, &out);
	   co_await r.execute(std::move(obj), std::move(ioc), std::move(op), nullptr,
			      asio::deferred);
	   fifo::op::get_meta_reply ret;
	   decode(ret, out);
	   co_return std::make_tuple(sys::error_code{}, std::move(ret.info),
				     ret.part_header_size,
				     ret.part_entry_overhead);
	 } catch (const sys::system_error& e) {
	   co_return std::make_tuple(e.code(), fifo::info{}, uint32_t{},
				     uint32_t{});
	 }
       }, rados.get_executor()),
       token, std::ref(rados), std::move(obj), std::move(ioc), std::move(objv));
  }
#endif // BROKEN_CO_COMPOSED

  // 两种 get_part_info 都先持锁用缓存前缀和编号拼出分片名，解锁后才发起读取。
  // 常规路径交给公共 exec 提取分片头，兼容路径自行编码、等待读取并解码，系统错误时附带默认头。
#if !defined(BROKEN_CO_COMPOSED)
  /// \brief Retrieve part info
  ///
  /// \param part_num Number of part to query
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return The part info in a way appropriate to the completion token.
  template<asio::completion_token_for<
	     void(sys::error_code, fifo::part_header)> CompletionToken>
  auto get_part_info(std::int64_t part_num,
		     CompletionToken&& token) {
    std::unique_lock l(m);
    Object part_oid = info.part_oid(part_num);;
    l.unlock();

    return exec<fifo::op::get_part_info_reply>(
      rados, std::move(std::move(part_oid)), ioc,
      fifo::method::get_part_info,
      fifo::op::get_part_info{},
      [](fifo::op::get_part_info_reply&& ret) {
	return std::move(ret.header);
      }, std::forward<CompletionToken>(token));
  }
#else // BROKEN_CO_COMPOSED
  /// \brief Retrieve part info
  ///
  /// \param part_num Number of part to query
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return The part info in a way appropriate to the completion token.
  template<asio::completion_token_for<
	     void(sys::error_code, fifo::part_header)>
	   CompletionToken>
  auto get_part_info(std::int64_t part_num,
		     CompletionToken&& token) {
    std::unique_lock l(m);
    Object part_oid = info.part_oid(part_num);;
    l.unlock();
    return asio::async_initiate<
      CompletionToken, void(sys::error_code, fifo::part_header)>
      (asio::co_composed<
	void(sys::error_code, fifo::part_header)>
       ([](auto state, Object part_oid, FIFOImpl* f) -> void {
	 try {
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());
	   buffer::list in;
	   fifo::op::get_part_info gpi;
	   encode(gpi, in);
	   ReadOp op;
	   buffer::list out;
	   op.exec(fifo::method::get_part_info, in, &out);
	   co_await f->rados.execute(std::move(part_oid), f->ioc, std::move(op),
				     nullptr, asio::deferred);

	   fifo::op::get_part_info_reply ret;
	   decode(ret, out);
	   co_return std::make_tuple(sys::error_code{}, std::move(ret.header));
	 } catch (const sys::system_error& e) {
	   co_return std::make_tuple(e.code(), fifo::part_header{});
	 }
       }, rados.get_executor()),
       token, std::move(part_oid), this);
  }
#endif // BROKEN_CO_COMPOSED

private:

  // 将创建对象与初始化分片头放进同一次写操作，供日志重放调用。
  /// \brief Create a new part object
  ///
  /// \param part_num Part number
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto create_part(std::int64_t part_num, CompletionToken&& token) {
    WriteOp op;
    // 允许已有对象，服务端会核对非空分片的布局参数是否相同。
    op.create(false); /* We don't need exclusivity, part_init ensures we're
			 creating from the same journal entry. */
    // 取同一份元数据中的布局和命名前缀，避免刷新插入两次读取之间。
    std::unique_lock l(m);
    fifo::op::init_part ip;
    // 分片头需要队列约定的容量、单条上限和满片阈值。
    ip.params = info.params;
    buffer::list in;
    // 把初始化参数编码成对象类方法的输入。
    encode(ip, in);
    // 将初始化排在创建之后，此时尚未提交写请求。
    op.exec(fifo::method::init_part, std::move(in));
    // 由队列前缀和日志指定的编号定位目标分片。
    auto oid = info.part_oid(part_num);
    // 对象名已独立保存，释放缓存锁再把完成通知交给调用方的令牌。
    l.unlock();
    return rados.execute(oid, ioc, std::move(op),
			 std::forward<CompletionToken>(token));
  }

  // 重放删除记录时直接移除整个分片，队尾更新由日志收尾阶段完成。
  /// \brief Remove a part object
  ///
  /// \param part_num Part number
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto remove_part(std::int64_t part_num, CompletionToken&& token) {
    WriteOp op;
    // 这里只构造删除操作，分片已不存在的情况由重放者判断。
    op.remove();
    // 持锁读取可能随元数据刷新而替换的对象名前缀。
    std::unique_lock l(m);
    auto oid = info.part_oid(part_num);
    // 提交前释放本地锁，让其他协程可以刷新队列状态。
    l.unlock();
    return rados.execute(oid, ioc, std::move(op),
			 std::forward<CompletionToken>(token));
  }

  // 将版本和变更集发给元数据对象，本重载只报告远端写结果。
  /// \brief Update objclass FIFO metadata
  ///
  /// \param objv Current metadata version (objclass will error on mismatch)
  /// \param update Changes to make to metadata
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto update_meta(const fifo::objv& objv, const fifo::update& update,
		   CompletionToken&& token) {
    WriteOp op;
    fifo::op::update_meta um;

    // 要求服务端按生成变更集时的版本校验，防止覆盖其他客户端的修改。
    um.version = objv;
    // 可选的尾、头编号分别表示最早保留的分片和当前追加目标。
    um.tail_part_num = update.tail_part_num();
    um.head_part_num = update.head_part_num();
    // 将可写编号的下界和上界与头尾变更放在同一请求中。
    um.min_push_part_num = update.min_push_part_num();
    um.max_push_part_num = update.max_push_part_num();
    // 日志新增项声明待办动作，删除项确认已重放的动作。
    um.journal_entries_add = std::move(update).journal_entries_add();
    um.journal_entries_rm = std::move(update).journal_entries_rm();

    buffer::list in;
    // 编码整组变更，让对象类在一次版本校验下应用它们。
    encode(um, in);
    op.exec(fifo::method::update_meta, std::move(in));
    // 由令牌接收写完成结果，本地缓存尚未随请求更新。
    return rados.execute(obj, ioc, std::move(op),
			 std::forward<CompletionToken>(token));
  }

  // 创建队列元数据，首个数据分片留到需要追加时准备。
  /// \brief Create FIFO head object
  ///
  /// \param rados RADOS handle
  /// \param obj Head object for the FIFO
  /// \param ioc Locator
  /// \param objv Version (error if FIFO exists and this doesn't match)
  /// \param oid_prefix Prefix for all object names
  /// \param exclusive If true, error if object already exists
  /// \param max_part_size Max size of part objects
  /// \param max_entry_size Max size of entries
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  static auto create_meta(RADOS& rados, Object obj, IOContext ioc,
			  std::optional<fifo::objv> objv,
			  std::optional<std::string> oid_prefix,
			  bool exclusive,
			  std::uint64_t max_part_size,
			  std::uint64_t max_entry_size,
			  CompletionToken&& token) {
    WriteOp op;
    fifo::op::create_meta cm;

    // 以元数据对象名标识队列，未指定初始版本时由服务端生成实例号。
    cm.id = obj;
    cm.version = objv;
    // 可选前缀用于派生数据分片名，缺省时由对象类生成。
    cm.oid_prefix = oid_prefix;
    // 分片容量和单条载荷上限均按字节传递，服务端据此计算满片阈值。
    cm.max_part_size = max_part_size;
    cm.max_entry_size = max_entry_size;
    // 独占创建遇到现有队列返回 EEXIST，非独占时仍需核对队列标识等约束。
    cm.exclusive = exclusive;

    buffer::list in;
    // 编码创建参数并将对象类调用加入写操作。
    encode(cm, in);
    op.exec(fifo::method::create_meta, in);
    // 移交对象、定位信息和写操作，创建完成后还需打开才能使用缓存。
    return rados.execute(std::move(obj), std::move(ioc), std::move(op),
			 std::forward<CompletionToken>(token));
  }

  // 对当前头分片尝试追加一批记录，完成值给出实际接收的前缀条数。
  /// \brief Push some entries to a given part
  ///
  /// \param dpp Prefix for debug prints
  /// \param entries Entries to push
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Possibly errors in a way appropriate to the completion
  /// token.
  template<asio::completion_token_for<
	     void(sys::error_code, int)> CompletionToken>
  auto push_entries(const DoutPrefixProvider* dpp,
		    std::deque<buffer::list> entries,
		    CompletionToken&& token) {
    // 由完成令牌决定何时启动组合操作，协程持有这批缓冲区并借用实例指针。
    return asio::async_initiate<CompletionToken, void(sys::error_code, int)>
      (asio::co_composed<void(sys::error_code, int)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   std::deque<buffer::list> entries, FIFOImpl* f) -> void {
	 try {
	   // 启用终止取消并让等待点以异常报告取消，统一从系统错误出口返回。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   // 同一锁内读出头编号并构造对象名，避免拼接时混入另一版元数据。
	   std::unique_lock l(f->m);
	   auto head_part_num = f->info.head_part_num;
	   auto oid = f->info.part_oid(head_part_num);
	   // 等待期间允许其他写者切换头分片，本次仍访问已经选定的对象。
	   l.unlock();

	   WriteOp op;
	   // 要求目标存在，避免并发裁剪后在原位置重新创建空对象。
	   op.assert_exists();

	   fifo::op::push_part pp;

	   // 将批次交给请求，外层仍保留自己的批次用于部分成功后的续写。
	   pp.data_bufs = std::move(entries);
	   pp.total_len = 0;

           // 逐条累计纯载荷字节数，服务端另外计算记录头开销。
           for (const auto &bl : pp.data_bufs)
             pp.total_len += bl.length();

           buffer::list in;
           // 编码记录序列及总长度，供服务端校验后按顺序追加。
           encode(pp, in);
           int pushes;
           // 注册子操作回调，Objecter 处理回包时把对象类返回的条数写入协程局部变量。
           op.exec(fifo::method::push_part, in,
                   [&pushes](sys::error_code, int r, const buffer::list &) {
                     pushes = r;
                   });
           // 请求返回各子操作的结果，保留成功时的正数条数。
           op.returnvec();
           // 等待整个写操作完成，提交给 Objecter 时还没有可用的条数。
           co_await f->rados.execute(std::move(oid), f->ioc, std::move(op),
                                     asio::deferred);
           // 写成功才读取回调保存的值，分片中途写满时它可能小于批次大小。
           co_return {sys::error_code{}, pushes};
	 } catch (const sys::system_error& e) {
	   ldpp_dout_fmt(dpp, 10, "push_entries failed: {}", e.what());
	   // 失败时用零占位，外层按错误码决定是否保留整批重试。
	   co_return {e.code(), 0};
	 }
       }, rados.get_executor()),
       token, dpp, std::move(entries), this);
  }

  // 将单个分片的记录解码到调用方提供的空间，并分别报告片内剩余和分片已满。
  /// \brief List entries from a given part
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param part_num Part number to list
  /// \param ofs Offset from which to list
  /// \param result Span giving space for results
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return A subspan containing results, a bool indicating whether there
  ///         are more entries within the part, and a bool indicating whether
  ///         the part is full all in a way appropriate to the completion
  ///         token.
  template<asio::completion_token_for<
	     void(sys::error_code, std::span<entry>, bool, bool)>
	   CompletionToken>
  auto list_part(const DoutPrefixProvider* dpp,
		 std::int64_t part_num, std::uint64_t ofs,
		 std::span<entry> result,
		 CompletionToken&& token) {
    // 组合操作只复制视图，调用方须让底层条目数组存活到完成。
    return asio::async_initiate<
      CompletionToken, void(sys::error_code, std::span<entry>, bool, bool)>
      (asio::co_composed<
       void(sys::error_code, std::span<entry>, bool, bool)>
       ([](auto state, const DoutPrefixProvider* dpp, std::int64_t part_num,
	   std::uint64_t ofs,std::span<entry> result,
	   FIFOImpl* f) -> void {
	 try {
	   // 允许终止取消通过等待点进入本次列举的错误出口。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   // 锁内按指定编号取分片名，读请求等待期间不占用缓存锁。
	   std::unique_lock l(f->m);
	   auto oid = f->info.part_oid(part_num);
	   l.unlock();

	   ReadOp op;
	   fifo::op::list_part lp;

	   // 服务端从有效标记的下一条开始，偏移早于可读范围时从首条可读记录开始。
	   lp.ofs = ofs;
	   // 用剩余槽位限制请求条数，服务端单次最多返回 512 条。
	   lp.max_entries = result.size();

	   buffer::list in;
	   // 编码起点和条数，回包缓冲区由协程保存到读取完成。
	   encode(lp, in);
	   buffer::list bl;
	   // 只登记对象类读取及其输出位置，等待执行完成后才能遍历回包。
	   op.exec(fifo::method::list_part, in, &bl, nullptr);
	   co_await f->rados.execute(oid, f->ioc, std::move(op), nullptr,
				     asio::deferred);
	   bool more, full_part;
	   {
	     buffer::list::const_iterator bi = bl.begin();
	     // 按版本化回包的字段顺序直接解码到目标视图。
	     DECODE_START(1, bi);
	     std::string tag;
	     // 先消费协议中的标签字段，使迭代器对准条目数量。
	     decode(tag, bi);
	     uint32_t len;
	     decode(len, bi);
	     // 回包条数超过可写空间时抛出缓冲区异常，避免越界写入。
	     if (len > result.size()) {
	       throw buffer::end_of_buffer{};
	     }
	     // 只返回实际填充的前缀，后面的槽位仍可接收其他分片。
	     result = result.first(len);
	     // 按回包顺序逐条取出数据、分片内偏移和修改时间。
	     for (auto i = 0u; i < len; ++i) {
	       fifo::part_list_entry entry;
	       decode(entry, bi);
	       // 移交载荷并把分片编号补入标记，供跨分片续读和裁剪使用。
	       result[i] = {.data = std::move(entry.data),
			    .marker = marker{part_num, entry.ofs}.to_string(),
			    .mtime = entry.mtime};
	     }
	     // 片内还有记录与分片已满是两个独立判断，前者决定能否跳到下一片。
	     decode(more, bi);
	     decode(full_part, bi);
	     DECODE_FINISH(bi);
	   }
	   // 将已填视图和两个标志一起交回跨片列举循环。
	   co_return {sys::error_code{}, std::move(result), more, full_part};
	 } catch (const sys::system_error &e) {
	   if (e.code() != sys::errc::no_such_file_or_directory) {
	     ldpp_dout_fmt(dpp, 10, "list_part failed: {}", e.what());
	   }
	   // 系统错误时不返回有效条目，外层会单独判断分片不存在的情况。
	   co_return {e.code(), std::span<entry>{}, false, false};
	 }
       }, rados.get_executor()),
       token, dpp, part_num, ofs, std::move(result), this);
  }

  // 对单个分片设置裁剪边界，队列元数据的尾编号由外层另行推进。
  /// \brief Trim entries on a given part
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param part_num Part to trim
  /// \param ofs Offset to which to trim
  /// \param exclusive If true, exclude end of range from trim
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Possibly errors in a way appropriate to the completion
  /// token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto trim_part(const DoutPrefixProvider* dpp,
		 std::int64_t part_num,
		 std::uint64_t ofs,
		 bool exclusive,
		 CompletionToken&& token) {
    // 把编号、字节偏移和边界是否排除复制到异步操作中。
    return asio::async_initiate<CompletionToken, void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   int64_t part_num, uint64_t ofs, bool exclusive, FIFOImpl* f) -> void {
	 try {
	   // 等待裁剪写入时接受终止取消，捕获的系统错误随完成令牌返回。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   // 锁内解析分片名，随后释放锁再构造并等待远端写入。
	   std::unique_lock l(f->m);
	   auto oid = f->info.part_oid(part_num);
	   l.unlock();

	   WriteOp op;
	   fifo::op::trim_part tp;

	   // 偏移指向记录起点时，排除边界会保留该条，否则连该条一起裁掉。
	   tp.ofs = ofs;
	   tp.exclusive = exclusive;

	   buffer::list in;
	   // 把裁剪范围编码给对象类，由服务端决定推进可读起点还是移除满片。
	   encode(tp, in);
	   op.exec(fifo::method::trim_part, in);
           // 等到该分片写操作完成才报告成功，此时队尾元数据可能尚未更新。
           co_await f->rados.execute(std::move(oid), f->ioc, std::move(op),
                                     asio::deferred);
	   co_return sys::error_code{};
	 } catch (const sys::system_error& e) {
	   ldpp_dout_fmt(dpp, 10, "trim_part failed: ",
			 e.what());
	   // 将分片错误原样交给上层判断是否中断跨片裁剪。
	   co_return e.code();
	 }
       }, rados.get_executor()),
       token, dpp, part_num, ofs, exclusive, this);
  }
  ///@}

  /// \name Logics
  ///
  /// Internal logic used to implement the public interface
  ///
  ///@{

  // 在调用者持锁期间解析位置，空串依赖本地缓存中的队尾。
  /// \brief Convert a string to a marker
  ///
  /// This is not a free function since an empty string always refers
  /// to the tail part.
  ///
  /// \param s String representation of the marker
  /// \param l Ownership of mutex
  ///
  /// \returns The marker or nullopt if the string representation is invalid
  std::optional<marker> to_marker(std::string_view s,
				  std::unique_lock<std::mutex>& l) {
    // 调用者须已持锁，避免解析默认位置和随后检查范围时看到不同队尾。
    assert(l.owns_lock());
    marker m;
    // 空标记从最早保留分片的可读起点开始。
    if (s.empty()) {
      m.num = info.tail_part_num;
      m.ofs = 0;
      return m;
    }

    // 按第一个冒号拆分编号和偏移，缺少分隔符就没有有效位置。
    auto pos = s.find(':');
    if (pos == s.npos) {
      return std::nullopt;
    }

    auto num = s.substr(0, pos);
    auto ofs = s.substr(pos + 1);

    // 按有符号十进制解析分片编号，解析失败由上层转成参数错误。
    auto n = ceph::parse<decltype(m.num)>(num);
    if (!n) {
      return std::nullopt;
    }
    m.num = *n;
    // 偏移必须能装入无符号字节计数，任一字段失败都不返回部分标记。
    auto o = ceph::parse<decltype(m.ofs)>(ofs);
    if (!o) {
      return std::nullopt;
    }
    m.ofs = *o;
    // 两个数值可解析只说明格式可用，分片范围由具体操作判断。
    return m;
  }

  // 无版本约束地重读元数据，供冲突恢复和查询最新头编号使用。
  /// \brief Force re-read of metadata
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Possibly errors in a way appropriate to the completion
  /// token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto read_meta(const DoutPrefixProvider* dpp,
		 CompletionToken&& token) {
    return asio::async_initiate<CompletionToken, void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
     ([](auto state, const DoutPrefixProvider* dpp,
	 FIFOImpl* f) -> void {
       try {
	 // 刷新在等待期间接受终止取消，失败时保留原缓存。
	 state.throw_if_cancelled(true);
	 state.reset_cancellation_state(asio::enable_terminal_cancellation());

	 ldpp_dout_fmt(dpp, 20, "read_meta: entering");
	 // 不携带旧版本，才能读到导致上次条件写失败的新状态。
	 auto [info, part_header_size, part_entry_overhead] = co_await get_meta(
             f->rados, f->obj, f->ioc, std::nullopt, asio::deferred);
         // 回包到达后再加锁，期间其他协程可能已安装更新的版本。
         std::unique_lock l(f->m);
	 // 仅接受相同实例且序号不小于缓存的回包，防止迟到读取覆盖新状态。
	 if (info.version.same_or_later(f->info.version)) {
	   // 将队列信息和两项布局字节数作为同一份快照替换。
	   f->info = std::move(info);
	   f->part_header_size = part_header_size;
	   f->part_entry_overhead = part_entry_overhead;
	 }
       } catch (const sys::system_error& e) {
	 ldpp_dout_fmt(dpp, 5, "read_meta failed: {}", e.what());
	 // 将读取或解码失败交还触发刷新的操作，阻止其按旧状态继续。
	 co_return e.code();
       }
       // 丢弃不匹配的回包也返回成功，调用者应重新查看缓存。
       co_return sys::error_code{};
     }, rados.get_executor()),
       token, dpp, this);
  }

  // 在远端写成功后按原版本尝试把相同变更应用到本地。
  /// \brief Update local metadata
  ///
  /// \param dpp Debugging prefix provider
  /// \param objv Current metadata version (objclass will error on mismatch)
  /// \param update Changes to make to metadata
  /// \param token Boost.Asio CompletionToken
  ///
  /// \exception boost::system::system_error equivalent to
  /// boost::system::errc::operation_canceled on version mismatch.
  void apply_update(const DoutPrefixProvider *dpp,
		    fifo::info* info,
		    const fifo::objv& objv,
		    const fifo::update& update) {
    ldpp_dout_fmt(dpp, 20, "apply_update: entering");
    // 将核对版本和修改缓存放在一次持锁区间内，阻止刷新在两步之间插入。
    std::unique_lock l(m);
    // 若等待写应答期间缓存已经变化，就不能在新版本上重复套用旧变更。
    if (objv != info->version) {
      ldpp_dout_fmt(dpp, 10, "apply_update, {}: version mismatch, canceling",
		    __LINE__);
      // 用取消错误通知上层重读，此时远端写可能已经生效。
      throw sys::system_error(ECANCELED, sys::generic_category());
    }

    // 与对象类共用更新规则，只有内容实际改变才递增版本序号。
    info->apply_update(update);
  }

  // 先执行带版本的远端写，再同步缓存，完成值中的布尔量表示调用者是否需要重新判断。
  /// \brief Update metadata locally and in the objclass
  ///
  /// \param dpp Debug prefix provider
  /// \param update The update to apply
  /// \param objv Current object version
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return True if the operation was canceled. false otherwise in a
  /// way appropriate to the completion token.
  template<asio::completion_token_for<void(sys::error_code, bool)> CompletionToken>
  auto update_meta(const DoutPrefixProvider* dpp,
		   fifo::update update, fifo::objv version,
		   CompletionToken&& token) {
    // 协程按值保存变更集与基准版本，等待远端完成后还要用于本地核对。
    return asio::async_initiate<CompletionToken, void(sys::error_code, bool)>
      (asio::co_composed<void(sys::error_code, bool)>
     ([](auto state, const DoutPrefixProvider* dpp,
	 fifo::update update, fifo::objv version,
	 FIFOImpl* f) -> void {
       try {
	 // 允许组合操作被终止，下面另行检查远端写返回的错误码。
	 state.throw_if_cancelled(true);
	 state.reset_cancellation_state(asio::enable_terminal_cancellation());

	 ldpp_dout_fmt(dpp, 20, "update_meta: entering");
	 // 用元组保留写错误，便于把版本冲突与其他失败分开。
	 auto [ec] = co_await f->update_meta(version, update,
					     asio::as_tuple(asio::deferred));
	 bool canceled;
	 // 除取消外的错误直接结束本次更新，不能据此修改缓存。
	 if (ec && ec != sys::errc::operation_canceled) {
	   throw sys::system_error(ec);
	 }
	 // 收到取消时跳过本地套用，走统一的重读路径。
	 canceled = (ec == sys::errc::operation_canceled);
	 if (!canceled) {
	   try {
	     // 远端成功后仍要检查本地版本，因为同一实例可能有多个请求在途。
	     f->apply_update(dpp, &f->info, version, update);
	   } catch (const sys::system_error& e) {
	     // 本地版本不符与远端拒写都要求刷新，二者对应的远端副作用可能不同。
	     if (e.code() == sys::errc::operation_canceled) {
	       canceled = true;
	     } else {
	       // 其他异常不能视为可恢复的版本冲突。
	       throw;
	     }
	   }
	 }
	 // 等刷新完成后才通知上层重新检查目标是否已由其他写者实现。
	 if (canceled) {
	   co_await f->read_meta(dpp, asio::deferred);
	 }
	 if (canceled) {
           ldpp_dout_fmt(dpp, 20, "update_meta, {} canceled", __LINE__);
	 }
	 // 错误码为空且布尔值为真表示已走过刷新路径，不能直接认定本次变更成功。
	 co_return {sys::error_code{}, canceled};
       } catch (const sys::system_error& e) {
	 ldpp_dout_fmt(dpp, 10, "update_meta failed with error: {}", e.what());
	 // 写入或重读失败由错误码表示，此时布尔值不指示重试。
	 co_return {e.code(), false};
       }
     }, rados.get_executor()),
       token, dpp, std::move(update), std::move(version), this);
  }

  // 先执行日志中的分片动作，再以条件写发布边界并删除处理过的日志项。
  /// \brief Process the journal
  ///
  /// \param dpp Debug prefix provider
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto process_journal(const DoutPrefixProvider* dpp,
		       CompletionToken&& token) {
    return asio::async_initiate<CompletionToken, void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
     ([](auto state, const DoutPrefixProvider* dpp, FIFOImpl* f) -> void {
       try {
	 // 重放允许终止取消，已经完成的分片操作不会随协程退出而回滚。
	 state.throw_if_cancelled(true);
	 state.reset_cancellation_state(asio::enable_terminal_cancellation());

	 ldpp_dout_fmt(dpp, 20, "process_journal: entering", __LINE__);
	 // 暂存本轮已经处理的记录，待分片动作完成后一起申请移除。
	 std::vector<fifo::journal_entry> processed;

	 // 在同一把锁下复制日志和边界，给后续异步重放提供一致起点。
	 std::unique_lock l(f->m);
	 auto tmpjournal = f->info.journal;
	 auto new_tail = f->info.tail_part_num;
	 auto new_head = f->info.head_part_num;
	 auto new_max = f->info.max_push_part_num;
	 // 遍历副本期间不占缓存锁，允许其他操作更新原日志。
	 l.unlock();

	 // 依次重放快照中的动作，中途失败会跳过本轮元数据收尾。
	 for (auto& entry : tmpjournal) {
	   ldpp_dout_fmt(dpp, 20, "process_journal, {} processing entry: entry=",
			 __LINE__, entry);
	   switch (entry.op) {
	     using enum fifo::journal_entry::Op;
	   // 创建记录要求先初始化目标分片，再扩大可写范围。
	   case create:
	     ldpp_dout_fmt(dpp, 10, "process_journal, {}: Creating part {}",
			   __LINE__, entry.part_num);
	     co_await f->create_part(entry.part_num, asio::deferred);
	     // 仅向更大编号扩大本轮候选上界，重复创建不使上界后退。
	     if (entry.part_num > new_max) {
	       new_max = entry.part_num;
	     }
	     break;
	   // 切头记录只改变待发布的编号，本身不创建数据对象。
	   case set_head:
	     ldpp_dout_fmt(dpp, 10, "process_journal, {}: Setting head to {}",
			   __LINE__, entry.part_num);
	     // 多个切头动作取本轮最大的目标编号。
	     if (entry.part_num > new_head) {
	       new_head = entry.part_num;
	     }
	     break;
	   // 删除记录先移除分片对象，再考虑推进可读范围。
	   case remove:
	     try {
	       ldpp_dout_fmt(dpp, 10, "process_journal, {}: Removing part {}",
			     __LINE__, entry.part_num);
	       co_await f->remove_part(entry.part_num, asio::deferred);
	       // 成功删除当前尾或更后面的分片时，从被删编号的下一片开始保留。
	       if (entry.part_num >= new_tail) {
		 new_tail = entry.part_num + 1;
	       }
	     } catch (const sys::system_error& e) {
	       // 已不存在也视为处理过，但此异常分支没有推进候选队尾。
	       if (e.code() != sys::errc::no_such_file_or_directory) {
		 throw;
	       }
	     }
	     break;
	   // 无法解释的动作以参数错误中止，避免把未知记录当成已完成的动作移除。
	   default:
	     ldpp_dout_fmt(dpp, 1, "process_journal, {}: "
			   "unknown journaled op: entry={}",
			   __LINE__, entry);
	     throw sys::system_error{EINVAL, sys::generic_category()};
	   }

	   // 只有走完相应分支的记录才进入待移除列表。
	   processed.push_back(std::move(entry));
	 }

	 // Postprocess
	 // 先要求执行一次收尾，之后只在条件更新冲突时继续。
	 bool canceled = true;

	 // 最多尝试十次元数据收尾，重试不重复上面的分片操作。
	 for (auto i = 0; canceled && i < MAX_RACE_RETRIES; ++i) {
	   ldpp_dout_fmt(dpp, 20, "process_journal, {}: postprocessing: i={}",
			 __LINE__, i);

	   // 每轮重新选择要提交的边界，未赋值的可选字段不请求修改。
	   std::optional<std::int64_t> tail_part_num;
	   std::optional<std::int64_t> head_part_num;
	   std::optional<std::int64_t> max_part_num;

           // 从当前缓存取条件写版本，重放期间缓存可能已有变化。
           std::unique_lock l(f->m);
           auto objv = f->info.version;
           // 右侧是本轮刚构造的空可选值，比较恒成立，未与缓存中的队尾比较。
           if (new_tail > tail_part_num)
             tail_part_num = new_tail;
           // 只有候选头超过当前缓存才请求切头。
           if (new_head > f->info.head_part_num)
             head_part_num = new_head;
           // 其他协程已经扩大的可写上界无需再次提交。
           if (new_max > f->info.max_push_part_num)
	     max_part_num = new_max;
           // 释放缓存锁后再构造更新，远端按刚读取的版本判定冲突。
           l.unlock();

           // 此处检查待删记录、队尾和上界，按上面的赋值方式队尾总有值。
           if (processed.empty() && !tail_part_num && !max_part_num) {
             ldpp_dout_fmt(dpp, 20, "process_journal, {}: "
			   "nothing to update any more: i={}",
			   __LINE__, i);
             canceled = false;
             break;
	   }
	   // 将边界变化和日志清除合并，避免分两次写入元数据对象。
	   auto u = fifo::update().tail_part_num(tail_part_num)
	     .head_part_num(head_part_num).max_push_part_num(max_part_num)
	     .journal_entries_rm(processed);
	   ldpp_dout_fmt(dpp, 10, "process_journal, {}: "
			 "Calling update_meta: update=",
			 __LINE__, u);

	   // 等待条件写及本地同步，返回真时缓存已经过重读。
	   canceled = co_await f->update_meta(dpp, u, objv, asio::deferred);
	   // 冲突后筛掉其他写者已经清除的记录，避免重复申请删除。
	   if (canceled) {
	     std::vector<fifo::journal_entry> new_processed;
	     // 在锁内核对刷新后的日志，保持整轮成员判断一致。
	     std::unique_lock l(f->m);
	     ldpp_dout_fmt(dpp, 20, "process_journal, {}: "
			   "update canceled, retrying: i=",
			   __LINE__, i);
	     // 只遍历这次实际处理过的记录，不把并发新增的动作标成已完成。
	     for (auto& e : processed) {
	       // 仍在缓存日志中的记录留给下一次收尾。
	       if (f->info.journal.contains(e)) {
		 new_processed.push_back(e);
	       }
	     }
	     // 下轮沿用筛选结果和原候选边界，重新获取版本。
	     processed = std::move(new_processed);
	   }
	 }
	 // 十轮后仍然冲突就返回取消错误，未清除的日志可由后续打开操作重放。
	 if (canceled) {
	   ldpp_dout_fmt(dpp, 5, "process_journal, {}: "
			 "canceled too many times, giving up",
			 __LINE__);
	   throw sys::system_error(ECANCELED, sys::generic_category());
	 }
       } catch (const sys::system_error& e) {
	 ldpp_dout_fmt(dpp, 3, "process_journal: failed: {}", e.what());
	 // 将分片操作或收尾失败传回打开、建片或切头的调用者。
	 co_return e.code();
       }
       co_return sys::error_code{};
     }, rados.get_executor()),
       token, dpp, this);
  }

  // 先登记建片意图，按需一并登记切头，再驱动日志重放。
  /// \brief Create a new part
  ///
  /// And possibly set it as head
  ///
  /// \param dpp Debug prefix provider
  /// \param new_part_num New part to create
  /// \param is_head True if part is to be new head
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto prepare_new_part(const DoutPrefixProvider* dpp,
			std::int64_t new_part_num, bool is_head,
			CompletionToken&& token) {
    return asio::async_initiate<CompletionToken, void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   std::int64_t new_part_num, bool is_head, FIFOImpl* f) -> void {
	 try {
	   // 在日志写入或重放期间允许终止取消，已写入的意图可供后续打开时检查。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());


	   ldpp_dout_fmt(dpp, 20, "prepare_new_part: entering");
	   // 在同一版本下检查已有日志并准备缺少的操作。
	   std::unique_lock l(f->m);
	   using enum fifo::journal_entry::Op;
	   // 新分片至少需要创建记录，是否切头另由调用方指定。
	   std::vector<fifo::journal_entry> jentries{{create, new_part_num}};
	   // 创建记录已存在且满足切头要求时，直接接续未完成的重放。
	   if (f->info.journal.contains({create, new_part_num}) &&
	       (!is_head || f->info.journal.contains({set_head, new_part_num}))) {
	     // 重放会再次取得缓存锁，进入前先释放当前锁。
	     l.unlock();
	     ldpp_dout_fmt(dpp, 5, "prepare_new_part, {} new part journaled, but not processed",
			   __LINE__);
	     // 等待分片动作和日志收尾完成后才从这条捷径返回。
	     co_await f->process_journal(dpp, asio::deferred);
	     co_return sys::error_code{};
	   }
	   // 保存检查日志时的版本，供解锁后的条件写使用。
	   auto version = f->info.version;

	   // 需要立即作为写入目标时，把切头动作与创建动作一起登记。
	   if (is_head) {
	     ldpp_dout_fmt(dpp, 20, "prepare_new_part, {}: needs new head",
			   __LINE__);
	     jentries.push_back({set_head, new_part_num});
	   }
	   // 记录和基准版本均已复制，远端操作期间无需持锁。
	   l.unlock();

	   bool canceled = true;
	   // 每次冲突后先核实目标进度，只有仍需登记时才消耗下一次尝试。
	   for (auto i = 0; canceled && i < MAX_RACE_RETRIES; ++i) {
	     canceled = false;
	     ldpp_dout_fmt(dpp, 20, "prepare_new_part, {}: updating metadata: i={}",
			   __LINE__, i);
	     // 这一步只增加日志项，实际建片由重放负责。
	     auto u = fifo::update{}.journal_entries_add(jentries);
	     // 等待日志条件写，版本冲突时由更新操作先刷新缓存。
	     canceled = co_await f->update_meta(dpp, u, version,
						asio::deferred);
	     if (canceled) {
	       // 持锁读取刷新后的版本、待办记录和已发布的分片边界。
	       std::unique_lock l(f->m);
	       version = f->info.version;
	       // 冲突后发现创建或切头任一记录就可以转向重放。
	       auto found = (f->info.journal.contains({create, new_part_num}) ||
			     f->info.journal.contains({set_head, new_part_num}));
	       // 可写上界和头编号都达到目标时直接成功，不再重复登记。
	       if ((f->info.max_push_part_num >= new_part_num &&
		    f->info.head_part_num >= new_part_num)) {
		 ldpp_dout_fmt(dpp, 20, "prepare_new_part, {}: "
			       "raced, but journaled and processed: i={}",
			       __LINE__, i);
		 co_return sys::error_code{};
	       }
	       // 有相关日志尚未收尾时退出登记循环，交由下方重放。
	       if (found) {
		 ldpp_dout_fmt(dpp, 20,
			       "prepare_new_part, {}: "
			       "raced, journaled but not processed: i={}",
			       __LINE__, i);
		 canceled = false;
	       }
	       l.unlock();
	     }
	   }
	   // 多次冲突且没有发现可接续的进度，向调用者报告取消。
	   if (canceled) {
	     ldpp_dout_fmt(dpp, 5, "prepare_new_part, {}: "
			   "canceled too many times, giving up",
			   __LINE__);
	     throw sys::system_error{ECANCELED, sys::generic_category()};
	   }
	   // 自己登记成功或发现别人留下的记录后，都要等重放结束。
	   co_await f->process_journal(dpp, asio::deferred);
	   co_return sys::error_code{};
	 } catch (const sys::system_error& e) {
	   ldpp_dout_fmt(dpp, 5, "prepare_new_part failed: {}", e.what());
	   // 登记和重放失败均向切头操作传递原错误码。
	   co_return e.code();
	 }
       }, rados.get_executor()),
       token, dpp, new_part_num, is_head, this);
  }

  // 确保目标分片已准备好，再通过日志推进写入头编号。
  /// \brief Set a new part as head
  ///
  /// In practice we create a new part and set it as head in one go.
  ///
  /// \param dpp Debug prefix provider
  /// \param new_head_part_num New head part number
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto prepare_new_head(const DoutPrefixProvider* dpp,
			std::int64_t new_head_part_num,
			CompletionToken&& token) {
    return asio::async_initiate<CompletionToken, void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   std::int64_t new_head_part_num, FIFOImpl* f) -> void {
	 try {
	   // 请求终止时通过等待点退出，已完成的建片步骤独立保留。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   ldpp_dout_fmt(dpp, 20, "prepare_new_head: entering");
	   // 把可写上界与基准版本一起读出，再解锁等待可能需要的建片操作。
	   std::unique_lock l(f->m);
	   auto max_push_part_num = f->info.max_push_part_num;
	   auto version = f->info.version;
	   l.unlock();

	   // 目标超过已准备范围时，要求建片流程同时登记切头。
	   if (max_push_part_num < new_head_part_num) {
	     ldpp_dout_fmt(dpp, 20, "prepare_new_head, {}: need new part",
			   __LINE__);
	     co_await f->prepare_new_part(dpp, new_head_part_num, true,
					  asio::deferred);
	     // 建片等待期间元数据可能改变，重新持锁检查可写上界。
	     std::unique_lock l(f->m);
	     // 若准备后仍未覆盖目标，返回输入输出错误，不能继续选它写入。
	     if (f->info.max_push_part_num < new_head_part_num) {
	       ldpp_dout_fmt(dpp, 1, "prepare_new_head, {}: inconsistency, "
			     "push part less than head part.",
			     __LINE__);
	       throw sys::system_error(EIO, sys::generic_category());
	     }
	     l.unlock();
	   }

	   // 即使刚完成建片也进入切头登记，最初保存的版本可能已过期。
	   using enum fifo::journal_entry::Op;
	   fifo::journal_entry jentry;
	   // 这次日志只请求改变头编号，不再请求初始化对象。
	   jentry.op = set_head;
	   jentry.part_num = new_head_part_num;

	   bool canceled = true;
	   // 限次尝试登记切头动作，冲突时依据重读结果决定是否重试。
	   for (auto i = 0; canceled && i < MAX_RACE_RETRIES; ++i) {
	     canceled = false;
	     ldpp_dout_fmt(dpp, 20, "prepare_new_head, {}: "
			   "updating metadata: i={}", __LINE__, i);
	     // 将目标编号封装为一条待重放记录。
	     auto u = fifo::update{}.journal_entries_add({{jentry}});
	     // 使用保存的版本提交，布尔结果指示是否走过冲突刷新。
	     canceled = co_await f->update_meta(dpp, u, version,
						asio::deferred);
	     if (canceled) {
	       // 在锁内同时核实目标日志、重试版本和最新头编号。
	       std::unique_lock l(f->m);
	       // 创建和切头任一动作存在，都可接续当前日志。
	       auto found =
		   (f->info.journal.contains({create, new_head_part_num}) ||
		    f->info.journal.contains({set_head, new_head_part_num}));
	       // 若还需重试，用刷新后的版本替换旧基准。
	       version = f->info.version;
	       // 当前头已到达或越过目标就直接成功，避免把头切回旧分片。
	       if ((f->info.head_part_num >= new_head_part_num)) {
		 ldpp_dout_fmt(dpp, 20, "prepare_new_head, {}: raced, "
			       "but journaled and processed: i={}",
			       __LINE__, i);
		 co_return sys::error_code{};
	       }
	       // 有待办记录时停止重复登记，解锁后转入重放。
	       if (found) {
		 ldpp_dout_fmt(dpp, 20,
			       "prepare_new_head, {}: raced, "
			       "journaled but not processed: i={}",
			       __LINE__, i);
		 canceled = false;
	       }
	       l.unlock();
	     }
	   }
	   // 十次登记仍冲突且没有可接续的动作时返回取消错误。
	   if (canceled) {
	     ldpp_dout_fmt(dpp, 5, "prepare_new_head, {}: "
			   "canceled too many times, giving up",
			   __LINE__);
	     throw sys::system_error(ECANCELED, sys::generic_category());
	   }
	   // 等日志收尾发布头编号，追加循环随后会重新选取写入对象。
	   co_await f->process_journal(dpp, asio::deferred);
	   co_return sys::error_code{};
	 } catch (const sys::system_error& e) {
	   ldpp_dout_fmt(dpp, 3, "prepare_new_head failed: {}", e.what());
	   // 将建片、登记或重放失败交回追加循环。
	   co_return e.code();
	 }
       }, rados.get_executor()),
       token, dpp, new_head_part_num, this);
  }

  ///@}

public:

  // 打开时先读取队列布局，再重放上次未完成的分片操作。
  /// \brief Open an existing FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param objv Operation will fail if FIFO is not at this version
  /// \param probe If true, the caller is probing the existence of the
  ///              FIFO. Don't print errors if we can't find it.
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return A `unique_ptr` to the open FIFO in a way appropriate to
  /// the completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto do_open(const DoutPrefixProvider* dpp,
	       std::optional<fifo::objv> objv,
	       bool probe, CompletionToken&& token) {
    // 外层打开协程持有新实例，本操作完成前尚未向调用者发布句柄。
    return asio::async_initiate<CompletionToken,
				void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   std::optional<fifo::objv> objv, bool probe,
	   FIFOImpl* f) -> void {
	 try {
	   // 元数据读取和后续重放均可在等待点响应终止取消。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());
	   ldpp_dout_fmt(dpp, 20, "do_open: entering");
	   // 按可选版本读取元数据，成功后一次填入队列状态和两项布局大小。
	   std::tie(f->info, f->part_header_size, f->part_entry_overhead)
	     = co_await get_meta(f->rados, f->obj, f->ioc, objv,
				 asio::deferred);
	   // 探测只影响首次读取的错误日志，读到元数据后恢复正常报错。
	   probe = 0;

	   // If there are journal entries, process them, in case
	   // someone crashed mid-transaction.
	   // 存在遗留动作时先完成重放，防止向调用者暴露尚未收尾的打开结果。
	   if (!f->info.journal.empty()) {
	     ldpp_dout_fmt(dpp, 20, "do_open, {}: processing leftover journal",
			   __LINE__);
	     co_await f->process_journal(dpp, asio::deferred);
	   }
	   // 元数据已装入且所需重放成功，外层才可以交付句柄。
	   co_return sys::error_code{};
	 } catch (const sys::system_error& e) {
	   // 探测时仅对对象不存在或无消息省略日志，错误码仍原样返回。
	   if (!probe ||
	       (probe && !(e.code() == sys::errc::no_such_file_or_directory ||
			   e.code() == sys::errc::no_message_available))) {
	     ldpp_dout_fmt(dpp, 5, "do_open failed: {}:", e.what());
	   }
	   co_return e.code();
	 }
       }, rados.get_executor()),
       token, dpp, std::move(objv), probe, this);
  }

  // 创建元数据后按同一版本正常打开，两个阶段都成功才完成创建请求。
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto do_create(const DoutPrefixProvider* dpp,
		 std::optional<fifo::objv> objv,
		 std::optional<std::string> oid_prefix,
		 bool exclusive,
		 std::uint64_t max_part_size,
		 std::uint64_t max_entry_size,
		 CompletionToken&& token) {
    // 组合操作按值保存创建选项，供元数据写入及随后打开使用。
    return asio::async_initiate<CompletionToken,
				void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   std::optional<fifo::objv> objv,
	   std::optional<std::string> oid_prefix,
	   bool exclusive,
	   std::uint64_t max_part_size,
	   std::uint64_t max_entry_size,
	   FIFOImpl* f) -> void {
	 try {
	   // 允许在两个阶段的等待点取消，已创建的元数据不会被自动删除。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());
	   ldpp_dout_fmt(dpp, 20, "do_create: entering");
	   // 先等待创建写完成，独占冲突等错误会直接跳到失败出口。
	   co_await create_meta(f->rados, f->obj, f->ioc, objv, oid_prefix,
				exclusive, max_part_size, max_entry_size,
				asio::deferred);
	   // 关闭探测模式重新读取实际布局，并处理可能已有的日志。
	   co_await f->do_open(dpp, objv, false, asio::deferred);

	   co_return sys::error_code{};
	 } catch (const sys::system_error& e) {
	   ldpp_dout_fmt(dpp, 5, "do_create failed: {}", e.what());
	   // 打开失败同样报告创建请求失败，此时远端对象可能已经存在。
	   co_return e.code();
       }
       }, rados.get_executor()),
       token, dpp, std::move(objv), oid_prefix, exclusive, max_part_size,
       max_entry_size, this);
  }

public:

  // 把整批输入按顺序分次追加，只有待分批和待确认的记录都耗尽才正常完成。
  /// \brief Push entries to the FIFO
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param entries Vector of entries
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return Nothing, but may error in a way appropriate to the
  /// completion token.
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto push(const DoutPrefixProvider* dpp,
	    std::deque<buffer::list> entries,
	    CompletionToken&& token) {
    // 输入队列移入协程，公开接口用 consign 将实例和执行器保留到整次追加完成。
    return asio::async_initiate<CompletionToken,
				void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   std::deque<buffer::list> remaining, FIFOImpl* f) -> void {
	 try {
	   // 终止取消会中断后续等待，已成功写入的前缀不随之撤销。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   // 锁内同时读取单条限制、是否需要切头和当前编号，随后解锁做本地校验。
	   std::unique_lock l(f->m);
	   auto max_entry_size = f->info.params.max_entry_size;
	   // 当前头编号小于可写下界时需要准备下一片，包括尚无头分片的情况。
	   auto need_new_head = f->info.need_new_head();
	   auto head_part_num = f->info.head_part_num;
	   l.unlock();
	   ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
			      << " entering" << dendl;
	   // 空输入直接成功，连首次建片也无需执行。
	   if (remaining.empty()) {
	     ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " empty push, returning success" << dendl;
	     co_return sys::error_code{};
	   }

	   // Validate sizes
	   // 先检查全部载荷，再开始任何分片写入，避免超大记录导致只写入前缀。
	   for (const auto& bl : remaining) {
	     // 单条载荷按字节比较，恰好等于上限仍可通过。
	     if (bl.length() > max_entry_size) {
	       ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " entry bigger than max_entry_size"
				  << dendl;
	       // 任意一条超限就以 E2BIG拒绝整批。
	       co_return sys::error_code{E2BIG, sys::generic_category()};
	     }
	   }

	   // 快照显示需要切头时，先等下一编号准备完成再组批。
	   if (need_new_head) {
	     ldpp_dout(dpp, 10) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " need new head: "
				<< head_part_num + 1 << dendl;
	     co_await f->prepare_new_head(dpp, head_part_num + 1, asio::deferred);
	   }

	   // 保存已从输入取出但尚未确认写入的连续前缀。
	   std::deque<buffer::list> batch;

	   // 批次字节数包含已选记录各自的额外开销。
	   uint64_t batch_len = 0;
	   auto retries = 0;
	   bool canceled = true;
	   // 两个队列任一非空都需继续，连续重试计数超过上限才停止。
	   while ((!remaining.empty() || !batch.empty()) &&
		  (retries <= MAX_RACE_RETRIES)) {
	     ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " preparing push: remaining=" << remaining.size()
				<< " batch=" << batch.size() << " retries=" << retries
				<< dendl;
	     // 每轮重新持锁取头编号和容量参数，前一轮可能刚切换了分片。
	     std::unique_lock l(f->m);
	     head_part_num = f->info.head_part_num;
	     auto max_part_size = f->info.params.max_part_size;
	     auto overhead = f->part_entry_overhead;
	     // 组批和等待写入均不持锁，实际目标由单批操作再次读取。
	     l.unlock();

	     // 只判断下一条载荷加已有批次估算值是否越界，不预扣下一条的开销。
	     while (!remaining.empty() &&
		    (remaining.front().length() + batch_len <= max_part_size)) {
	       /* We can send entries with data_len up to max_entry_size,
		  however, we want to also account the overhead when
		  dealing with multiple entries. Previous check doesn't
		  account for overhead on purpose. */
	       // 选中后才计入该条开销，服务端仍会校验含全部开销的总长度。
	       batch_len += remaining.front().length() + overhead;
	       // 按原顺序转移记录，未确认的旧批次始终排在新取出的记录之前。
	       batch.push_back(std::move(remaining.front()));
	       remaining.pop_front();
	     }
	     ldpp_dout(dpp, 20)
	       << __PRETTY_FUNCTION__ << ":" << __LINE__
	       << " prepared push: remaining=" << remaining.size()
	       << " batch=" << batch.size() << " retries=" << retries
	       << " batch_len=" << batch_len << dendl;

	     // 按值传入批次保留本地副本，等待取回错误码和实际追加条数。
	     auto [ec, n] =
	       co_await f->push_entries(dpp, batch,
					asio::as_tuple(asio::deferred));
	     // 分片已满时保留整批并累计重试次数，切头后再发。
	     if (ec == sys::errc::result_out_of_range) {
	       canceled = true;
	       ++retries;
	       ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " need new head " << head_part_num + 1
				  << dendl;
	       // 按本轮记录的头编号准备下一片，等待完成后重新读取缓存。
	       co_await f->prepare_new_head(dpp, head_part_num + 1,
					    asio::deferred);
	       continue;
	     // 目标可能已被并发裁剪，不能只凭对象缺失推算下一片编号。
	     } else if (ec == sys::errc::no_such_file_or_directory) {
	       ldpp_dout(dpp, 20)
		 << __PRETTY_FUNCTION__ << ":" << __LINE__
		 << " racing client trimmed part, rereading metadata "
		 << dendl;
	       canceled = true;
	       ++retries;
	       // 重读元数据后保留原批次重新选头，本次没有扣除任何记录。
	       co_await f->read_meta(dpp, asio::deferred);
	       continue;
	     // 其他写错误终止整次追加，之前成功的批次不会回滚。
	     } else if (ec) {
	       ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " push_entries failed: " << ec.message()
				  << dendl;
	       throw sys::system_error(ec);
	     }
	     // 本地断言只检查非负，服务端在一条也未写入时会返回 EFAULT。
	     assert(n >= 0);
	     // Made forward progress!
	     // 成功路径清零连续重试计数，并重新计算尚未确认的字节数。
	     canceled = false;
	     retries = 0;
	     batch_len = 0;
	     // 全批已确认就释放本轮记录，下轮继续从输入队列取数。
	     if (n == ssize(batch)) {
	       batch.clear();
	     } else  {
	       // 部分成功只移除已确认的前缀，剩余记录留在批首继续尝试。
	       batch.erase(batch.begin(), batch.begin() + n);
	       // 重新累计剩余载荷和逐条开销，决定下轮还能追加多少输入。
	       for (const auto& b : batch) {
		 batch_len +=  b.length() + overhead;
	       }
	     }
	   }
	   // 因连续满片或对象缺失超过限制而退出时，以取消错误结束。
	   if (canceled) {
	     ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " canceled too many times, giving up."
				<< dendl;
	     co_return sys::error_code{ECANCELED, sys::generic_category()};
	   }
	   // 所有批次都已确认，向调用方报告整次追加成功。
	   co_return sys::error_code{};
	 } catch (const sys::system_error& e) {
	   ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			      << " push failed: " << e.what() << dendl;
	   // 把准备分片、刷新或写入的系统错误传给外层令牌。
	   co_return e.code();
	 }
       }, rados.get_executor()),
       token, dpp, std::move(entries), this);
  }

  // 从标记之后跨片列举，返回已填充的数组视图和可能的续读标记。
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
  template<asio::completion_token_for<
	     void(sys::error_code, std::span<entry>,
                  std::string)> CompletionToken>
  auto list(const DoutPrefixProvider* dpp,
	    std::string markstr, std::span<entry> entries,
	    CompletionToken&& token) {
    // 标记字符串随操作保存，条目视图仍借用调用方的存储。
    return asio::async_initiate<CompletionToken,
				void(sys::error_code, std::span<entry>,
                                     std::string)>
      (asio::co_composed<void(sys::error_code,
			      std::span<entry>,
			      std::string)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   std::string markstr, std::span<entry> entries,
	   FIFOImpl* f) -> void {
	 try {
	   // 在分片读取或元数据刷新等待期间响应终止取消。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
			      << " entering" << dendl;
	   // 在锁内选择默认起点，空串从当前队尾分片的零偏移开始。
	   std::unique_lock l(f->m);
	   std::int64_t part_num = f->info.tail_part_num;
	   std::uint64_t ofs = 0;
	   // 只有显式传入标记时才覆盖默认起点。
	   if (!markstr.empty()) {
	     auto marker = f->to_marker(markstr, l);
	     // 解析失败以参数错误结束，不回退到队尾重新读取。
	     if (!marker) {
	       ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " invalid marker string: " << markstr
				  << dendl;
	       throw sys::system_error{EINVAL, sys::generic_category()};
	     }
	     // 采用调用方的位置，是否落在已裁剪分片留给缺片分支判断。
	     part_num = marker->num;
	     ofs = marker->ofs;
	   }
	   // 后续读取会自行取锁定位对象，先释放起点选择所用的锁。
	   l.unlock();

	   bool more = false;

	   // 保留原始视图，另用剩余视图追踪可写槽位，以便并发裁剪时重启。
	   auto entries_left = entries;

	   // 仍有空位时继续读取，零容量请求不会访问任何分片。
	   while (entries_left.size() > 0) {
	     // 每次探查前清除上轮标志，缺片结束时不沿用上一片的续读提示。
	     more = false;
	     ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " entries_left.size()="
				<< entries_left.size() << dendl;
	     // 读取结果直接写进剩余视图，分别取回本片是否还有记录和是否已满。
	     auto [ec, res, part_more, part_full] =
	       co_await f->list_part(dpp, part_num, ofs, entries_left,
				     asio::as_tuple(asio::deferred));
	     // 缺片可能是并发裁剪，也可能尚未写到该片，先刷新队尾再区分。
	     if (ec == sys::errc::no_such_file_or_directory) {
	       ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " missing part, rereading metadata"
				  << dendl;
	       co_await f->read_meta(dpp, asio::deferred);
	       // 刷新返回后持锁核对最新尾编号，避免读取正在替换的缓存。
	       std::unique_lock l(f->m);
	       // 所请求的分片已经落在保留范围之前时，从新队尾重新列举。
	       if (part_num < f->info.tail_part_num) {
		 /* raced with trim? restart */
		 ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				    << " raced with trim, restarting" << dendl;
		 // 恢复全部输出容量以覆盖先前结果，切到新尾并从零偏移开始。
		 entries_left = entries;
		 part_num = f->info.tail_part_num;
		 l.unlock();
		 ofs = 0;
		 continue;
	       }
	       // 队尾未越过缺失分片时按已到数据末端处理，保留此前读到的条目。
	       l.unlock();
	       ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " assuming part was not written yet, "
				  << "so end of data" << dendl;
	       break;
	     // 其他读取错误直接返回失败，不把已有前缀当作成功页面。
	     } else if (ec) {
	       ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " list_entries failed: " << ec.message()
				  << dendl;
	       throw sys::system_error(ec);
	     }
	     // 满片可能还有后继分片，片内未读完也需要提供续读机会。
	     more = part_full || part_more;
	     // 从剩余视图中扣掉本次实际填充的槽位。
	     entries_left = entries_left.last(entries_left.size() - res.size());

	     // 未满片被视为当前写入端，本次停止跨片，片内仍有记录时可凭标记续读。
	     if (!part_full) {
	       ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " head part is not full, so we can assume "
				  << "we're done" << dendl;
	       break;
	     }
	     // 满片已读尽才切到下一编号并重置偏移，片内还有记录时此处不推进偏移。
	     if (!part_more) {
	       ++part_num;
	       ofs = 0;
	     }
	   }
	   std::string marker;
	   // 若未用完数组，只把填充过的前缀交还调用者。
	   if (entries_left.size() > 0) {
	     entries = entries.first(entries.size() - entries_left.size());
	   }
	   // 仅在可能还有数据且确有最后一条时，才用该条位置生成续读标记。
	   if (more && !entries.empty()) {
	     marker = entries.back().marker;
	   }
	   // 成功结果借用原数组，空标记表示本轮没有提供续读位置。
	   co_return {sys::error_code{}, std::move(entries), std::move(marker)};
	 } catch (const sys::system_error& e) {
	   ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			      << " list failed: " << e.what() << dendl;
	   // 错误时返回空视图和空标记，之前写入数组的内容不会被擦除。
	   co_return {e.code(), std::span<entry>{}, std::string{}};
	 }
       }, rados.get_executor()),
       token, dpp, std::move(markstr), std::move(entries), this);
  }

  // 按标记逐片裁剪，再尝试将元数据中的队尾推进到目标分片。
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
  template<asio::completion_token_for<void(sys::error_code)> CompletionToken>
  auto trim(const DoutPrefixProvider* dpp,
	    std::string marker, bool exclusive,
	    CompletionToken&& token) {
    // 组合操作保存标记和边界选项，各次分片写入分别完成。
    return asio::async_initiate<CompletionToken,
				void(sys::error_code)>
      (asio::co_composed<void(sys::error_code)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   std::string markstr, bool exclusive, FIFOImpl* f) -> void {
	 try {
	   // 等待期间允许终止取消，之前已裁剪的分片不会恢复。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
			      << " entering" << dendl;
	   // 记录请求是否越过实际头分片，供完成裁剪后选择返回码。
	   bool overshoot = false;
	   // 在同一锁内解析空标记并核对头尾范围。
	   std::unique_lock l(f->m);
	   auto marker = f->to_marker(markstr, l);
	   // 标记格式无效时在发起任何裁剪前返回参数错误。
	   if (!marker) {
	     ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " invalid marker string: " << markstr
				<< dendl;
	     throw sys::system_error{EINVAL, sys::generic_category()};
	   }
	   // 取出目标编号和字节偏移，另存头编号及用作整片终点的容量。
	   auto part_num = marker->num;
	   auto ofs = marker->ofs;
	   auto hn = f->info.head_part_num;
	   const auto max_part_size = f->info.params.max_part_size;
	   // 目标超过缓存中的头时，先解锁重读，排除其他客户端已经切头的情况。
	   if (part_num > hn) {
	     l.unlock();
	     co_await f->read_meta(dpp, asio::deferred);
	     // 重读后重新取得锁，以最新头编号判断目标是否仍越界。
	     l.lock();
	     hn = f->info.head_part_num;
	     // 仍然越界就把目标收缩到头分片末端，同时记住原请求无法完全满足。
	     if (part_num > hn) {
	       overshoot = true;
	       part_num = hn;
	       ofs = max_part_size;
	     }
	   }
	   // 目标早于现存队尾时直接返回无数据，尚未执行分片裁剪。
	   if (part_num < f->info.tail_part_num) {
	     throw sys::system_error(ENODATA, sys::generic_category());
	   }
	   // 从锁内取得最早保留编号，解锁后按编号依次操作。
	   auto pn = f->info.tail_part_num;
	   l.unlock();

	   // 目标之前的分片都按整片范围裁剪，不采用目标记录的排除选项。
	   while (pn < part_num) {
	     ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " pn=" << pn << dendl;
	     // 传入分片容量和包含边界的选项，用元组接收错误以便显式判断。
	     auto [ec] = co_await f->trim_part(dpp, pn, max_part_size, false,
					       asio::as_tuple(asio::deferred));
	     // 这里仅在分片不存在时抛错，其他返回的错误码不会阻止编号递增。
	     if (ec && ec == sys::errc::no_such_file_or_directory) {
	       ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " trim_part failed: " << ec.message()
				  << dendl;
	       throw sys::system_error(ec);
	     }
	     // 继续访问下一片，直到抵达标记指定或越界调整后的目标。
	     ++pn;
	   }

	   // 目标分片使用最终偏移和调用者的排除选项，排除时保留边界记录。
	   auto [ec] = co_await f->trim_part(dpp, pn, ofs, exclusive,
					     asio::as_tuple(asio::deferred));
	   // 目标分片同样只显式抛出不存在错误，其他返回码仍会进入元数据阶段。
	   if (ec && ec == sys::errc::no_such_file_or_directory) {
	     ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " trim_part failed: " << ec.message()
				<< dendl;
	     throw sys::system_error(ec);
	   }

	   // 等待期间队尾可能已被推进，重新持锁取得尾编号和对应版本。
	   l.lock();
	   auto tail_part_num = f->info.tail_part_num;
	   auto objv = f->info.version;
	   l.unlock();
	   // 仅当本地队尾仍在目标之前时才需要写元数据。
	   bool canceled = tail_part_num < part_num;
	   int retries = 0;
	   // 每轮要求队尾仍落后且上轮未成功，重试计数等于上限时仍可进入。
	   while ((tail_part_num < part_num) &&
		  canceled &&
		  (retries <= MAX_RACE_RETRIES)) {
             // 用条件写把队尾设为目标分片，保留该片中边界之后的数据。
             canceled = co_await f->update_meta(dpp, fifo::update{}
                                                .tail_part_num(part_num),
						objv, asio::deferred);
	     // 发生冲突时更新操作已经重读元数据，下面只需重新取缓存快照。
	     if (canceled) {
	       ldpp_dout(dpp, 20) << __PRETTY_FUNCTION__ << ":" << __LINE__
				  << " canceled: retries=" << retries
				  << dendl;
	       // 在同一锁内更新下一轮比较所需的队尾和版本，不重复分片裁剪。
	       l.lock();
	       tail_part_num = f->info.tail_part_num;
	       objv = f->info.version;
	       l.unlock();
	       ++retries;
	     }
	   }
	   // 冲突标志仍为真就返回输入输出错误，包括刷新后队尾已追上而退出的情况。
	   if (canceled) {
	     ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
				<< " canceled too many times, giving up"
				<< dendl;
	     throw sys::system_error(EIO, sys::generic_category());
	   }
	   // 原目标越过头分片时即便已执行裁剪仍返回无数据，否则正常完成。
	   co_return (overshoot ?
		      sys::error_code{ENODATA, sys::generic_category()} :
		      sys::error_code{});
	 } catch (const sys::system_error& e) {
	   if (ceph::from_error_code(e.code()) != -ENODATA) {
	     ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
	                        << " trim failed: " << e.what() << dendl;
	   }
	   // 将解析、分片或元数据阶段抛出的错误传回调用者。
	   co_return e.code();
	 }
       }, rados.get_executor()),
       token, dpp, std::move(marker), exclusive, this);
  }

  // 先刷新头编号，再查询该分片头保存的最后记录偏移和最大时间。
  /// \brief Get information on the last entry
  ///
  /// \param dpp Prefix provider for debug logging
  /// \param token Boost.Asio CompletionToken
  ///
  /// \return {marker, time} for the latest entry in a way appropriate
  /// to the completion token.
  template<asio::completion_token_for<
	     void(sys::error_code, std::string, ceph::real_time)>
	   CompletionToken>
  auto last_entry_info(const DoutPrefixProvider* dpp,
		       CompletionToken&& token) {
    // 组合操作把位置字符串和时间作为一对结果交给完成令牌。
    return asio::async_initiate<
      CompletionToken, void(sys::error_code, std::string, ceph::real_time)>
      (asio::co_composed<void(sys::error_code, std::string, ceph::real_time)>
       ([](auto state, const DoutPrefixProvider* dpp,
	   FIFOImpl* f) -> void {
	 try {
	   // 两次读取之间也可能收到终止取消，失败时不提供有效位置。
	   state.throw_if_cancelled(true);
	   state.reset_cancellation_state(asio::enable_terminal_cancellation());

	   // 先刷新元数据，避免直接沿用打开队列时的旧头编号。
	   co_await f->read_meta(dpp, asio::deferred);
	   // 持锁复制选中的编号后解锁，两次远端读取并非同一原子快照。
	   std::unique_lock l(f->m);
	   auto head_part_num = f->info.head_part_num;
	   l.unlock();

	   // 负编号表示尚无头分片，以空标记和零时间成功返回。
	   if (head_part_num < 0) {
	     co_return {sys::error_code{}, std::string{},
	                ceph::real_clock::zero()};
	   } else {
	     // 已有头分片时读取其头部，无需列举或下载记录载荷。
	     auto header =
	       co_await f->get_part_info(head_part_num, asio::deferred);
	     // 用所查分片编号和最后记录的起始偏移组成标记，时间取头部最大值。
	     co_return {sys::error_code{},
	                marker{head_part_num, header.last_ofs}.to_string(),
	                header.max_time};
	   }
	 } catch (const sys::system_error& e) {
	   ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ":" << __LINE__
			      << " read failed: " << e.what() << dendl;
	   // 读取失败时错误码区分失败与尚无头分片，两项结果仅作占位。
	   co_return {e.code(), std::string{}, ceph::real_time{}};
	 }
       }, rados.get_executor()),
       token, dpp, this);
  }

  // 对外沿用客户端执行器类型，使 FIFO 句柄可取得相同的执行上下文。
  using executor_type = RADOS::executor_type;
  // 直接返回所持客户端的执行器，供外层组合操作关联。
  executor_type get_executor() {
    return rados.get_executor();
  }
};
} // namespace detail
} // namespace neorados::clas::fifo
