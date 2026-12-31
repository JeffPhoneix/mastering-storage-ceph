// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OBJECTER_H
#define CEPH_OBJECTER_H

#include <atomic>
#include <deque>
#include <list>
#include <map>
#include <mutex>
#include <memory>
#include <string>
#include <string_view>
#include <tuple>
#include <type_traits>
#include <variant>

#include <boost/container/small_vector.hpp>
#include <boost/asio/bind_executor.hpp>
#include <boost/asio/any_completion_handler.hpp>
#include <boost/asio/append.hpp>
#include <boost/asio/async_result.hpp>
#include <boost/asio/consign.hpp>
#include <boost/asio/defer.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/io_context_strand.hpp>
#include <boost/asio/post.hpp>

#include "include/buffer.h"
#include "include/ceph_assert.h"
#include "include/ceph_fs.h"
#include "include/common_fwd.h"
#include "include/Context.h"
#include "include/expected.hpp"
#include "include/types.h"
#include "include/rados/rados_types.hpp"
#include "include/function2.hpp"
#include "include/neorados/RADOS_Decodable.hpp"

#include "common/admin_socket.h"
#include "common/ceph_time.h"
#include "common/ceph_mutex.h"
#include "common/ceph_timer.h"
#include "common/config_obs.h"
#include "common/shunique_lock.h"
#include "common/snap_types.h" // for class SnapContext
#include "common/zipkin_trace.h"
#include "common/tracer.h"
#include "common/Throttle.h"
#include "crush/crush.h" // for CRUSH_ITEM_NONE

#include "mon/MonClient.h"

#include "messages/MOSDOp.h"
#include "msg/Dispatcher.h"

#include "osd/OSDMap.h"
#include "osd/error_code.h"
#include "osdc/crimson_core_route/session_routes.h"

class Messenger;
class MonClient;
class Message;

class MPoolOpReply;

class MGetPoolStatsReply;
class MStatfsReply;
class MCommandReply;
class MWatchNotify;
struct ObjectOperation;
template<typename T>
struct EnumerationContext;
template<typename t>
struct CB_EnumerateReply;

// 常见的两个子操作可直接放在容器内，超过此数仍能扩容。
inline constexpr std::size_t osdc_opvec_len = 2;
// 请求构造器和在途请求共用同一种有序子操作容器。
using osdc_opvec = boost::container::small_vector<OSDOp, osdc_opvec_len>;

// -----------------------------------------

// 把同一请求的子操作与各自的结果接收位置一起组装，提交时再交给 Op。
struct ObjectOperation {
  // 顺序决定 OSD 执行和客户端拆解回复的下标。
  osdc_opvec ops;
  // 构造器记录请求级标志，迁移预留等操作会在此标记 PG 寻址。
  int flags = 0;
  // 零表示未指定优先级，发包时可沿用默认值。
  int priority = 0;

  // 只借用输出缓冲，调用方或本项回调须让它存活到回复写入时。
  boost::container::small_vector<ceph::buffer::list*, osdc_opvec_len> out_bl;
  // 拆包时向本项回调传入截至该项的首个 OSD 错误、本项原始返回值和负载。
  boost::container::small_vector<
    fu2::unique_function<void(boost::system::error_code, int,
			      const ceph::buffer::list& bl) &&>,
    osdc_opvec_len> out_handler;
  // 非空时先写入转换为本机错误编号的整数结果，解码器仍可改写。
  boost::container::small_vector<int*, osdc_opvec_len> out_rval;
  // 与整数结果并列保存本项的结构化错误输出地址。
  boost::container::small_vector<boost::system::error_code*,
				 osdc_opvec_len> out_ec;

  // 空请求尚无可绑定回调的尾项。
  ObjectOperation() = default;
  // 回调可能独占 Context，整个操作只能移动。
  ObjectOperation(const ObjectOperation&) = delete;
  ObjectOperation& operator =(const ObjectOperation&) = delete;
  // 移动时指令和输出槽一起转移，原对象仍可清空后复用。
  ObjectOperation(ObjectOperation&&) = default;
  ObjectOperation& operator =(ObjectOperation&&) = default;
  // 销毁未提交的构造器会释放其回调捕获的资源。
  ~ObjectOperation() = default;

  // 返回子操作数，供调用方判断是否已组装内容。
  size_t size() const {
    return ops.size();
  }

  // 复用构造器时同时丢弃指令、请求策略和旧输出绑定。
  void clear() {
    ops.clear();
    flags = 0;
    priority = 0;
    // 清除借用的地址，不清空调用方的缓冲。
    out_bl.clear();
    // 只销毁仍在槽内的回调及其捕获对象，不触发完成，也不影响已移交给 Op 的回调。
    out_handler.clear();
    out_rval.clear();
    out_ec.clear();
  }

  // 仅覆盖最后一条子操作的标志，不影响整条请求。
  void set_last_op_flags(int flags) {
    // 必须先追加指令，才能取尾项。
    ceph_assert(!ops.empty());
    ops.rbegin()->op.flags = flags;
  }


  // 非空处理器绑定到 add_op 建立的尾槽，调用前必须已有子操作。
  void set_handler(fu2::unique_function<void(boost::system::error_code, int,
					     const ceph::buffer::list&) &&> f) {
    // 空处理器保留先前注册的解码逻辑。
    if (f) {
      // 同一项已有处理器时，把两者移入同一个槽，避免后注册者覆盖前者。
      if (out_handler.back()) {
	// This happens seldom enough that we may as well keep folding
	// functions together when we get another one rather than
	// using a container.
	out_handler.back() =
	  [f = std::move(f),
	   g = std::move(std::move(out_handler.back()))]
	  (boost::system::error_code ec, int r,
	   const ceph::buffer::list& bl) mutable {
	    // 按注册顺序传递同一组参数，旧处理器抛出异常会跳过本项后续处理器。
	    std::move(g)(ec, r, bl);
	    std::move(f)(ec, r, bl);
	  };
      } else {
	// 首次注册直接转移所有权。
	out_handler.back() = std::move(f);
      }
    }
    // 回调追加不能改变子操作与槽位的一一对应关系。
    ceph_assert(ops.size() == out_handler.size());
  }

  // 将传统 Context 的所有权交给尾项回调。
  void set_handler(Context *c) {
    // 允许调用方只取数据而不要求单独通知。
    if (c)
      set_handler([c = std::unique_ptr<Context>(c)](boost::system::error_code,
						    int r,
						    const ceph::buffer::list&) mutable {
		    // 交给 complete 接管生命周期，传本项原始整数结果，忽略前面子项的错误。
		    c.release()->complete(r);
		  });

  }

  // 透传只复制指令，不像 add_op 那样创建各项输出槽。
  OSDOp& pass_thru_op(OSDOp& op) {
    ops.emplace_back(op);
    return ops.back();
  }

  // 追加操作码并为同一下标补齐四类可选输出。
  OSDOp& add_op(int op) {
    ops.emplace_back();
    ops.back().op.op = op;
    // 默认不收原始数据，后续构造方法按需填入地址。
    out_bl.push_back(nullptr);
    ceph_assert(ops.size() == out_bl.size());
    // 即使没有解码器也保留空位，避免后续回调错配。
    out_handler.emplace_back();
    ceph_assert(ops.size() == out_handler.size());
    // 整数返回值与结构化错误可以分别选择接收。
    out_rval.push_back(nullptr);
    ceph_assert(ops.size() == out_rval.size());
    out_ec.push_back(nullptr);
    ceph_assert(ops.size() == out_ec.size());
    // 返回新项供调用者填写该操作专用的协议字段。
    return ops.back();
  }
  // 按字节记录对象范围，输入链的内容移交给子操作。
  void add_data(int op, uint64_t off, uint64_t len, ceph::buffer::list& bl) {
    OSDOp& osd_op = add_op(op);
    osd_op.op.extent.offset = off;
    osd_op.op.extent.length = len;
    // 转移后原链不再持有这批输入。
    osd_op.indata.claim_append(bl);
  }
  // 重复写需要分别传目标覆盖长度和单份模式长度。
  void add_writesame(int op, uint64_t off, uint64_t write_len,
		     ceph::buffer::list& bl) {
    OSDOp& osd_op = add_op(op);
    osd_op.op.writesame.offset = off;
    osd_op.op.writesame.length = write_len;
    // 必须在移走模式数据前读取其字节数。
    osd_op.op.writesame.data_length = bl.length();
    osd_op.indata.claim_append(bl);
  }
  // 把属性名和属性值按协议顺序拼入输入链。
  void add_xattr(int op, const char *name, const ceph::buffer::list& data) {
    OSDOp& osd_op = add_op(op);
    // 空指针对应零长名称，非空名称不发送末尾的零字符。
    osd_op.op.xattr.name_len = (name ? strlen(name) : 0);
    osd_op.op.xattr.value_len = data.length();
    // 只有提供名称时才读取名称字节。
    if (name)
      osd_op.indata.append(name, osd_op.op.xattr.name_len);
    osd_op.indata.append(data);
  }
  // 属性比较同时指定比较关系和解释值的方式。
  void add_xattr_cmp(int op, const char *name, uint8_t cmp_op,
		     uint8_t cmp_mode, const ceph::buffer::list& data) {
    OSDOp& osd_op = add_op(op);
    osd_op.op.xattr.name_len = (name ? strlen(name) : 0);
    osd_op.op.xattr.value_len = data.length();
    // 比较模式决定 OSD 怎样解释随后附带的值。
    osd_op.op.xattr.cmp_op = cmp_op;
    osd_op.op.xattr.cmp_mode = cmp_mode;
    if (name)
      osd_op.indata.append(name, osd_op.op.xattr.name_len);
    osd_op.indata.append(data);
  }
  // 视图自带字节数，名称无需以零字符结束。
  void add_xattr(int op, std::string_view name, const ceph::buffer::list& data) {
    OSDOp& osd_op = add_op(op);
    osd_op.op.xattr.name_len = name.size();
    osd_op.op.xattr.value_len = data.length();
    osd_op.indata.append(name.data(), osd_op.op.xattr.name_len);
    osd_op.indata.append(data);
  }
  // 使用显式长度编码比较属性名和值。
  void add_xattr_cmp(int op, std::string_view name, uint8_t cmp_op,
		     uint8_t cmp_mode, const ceph::buffer::list& data) {
    OSDOp& osd_op = add_op(op);
    osd_op.op.xattr.name_len = name.size();
    osd_op.op.xattr.value_len = data.length();
    osd_op.op.xattr.cmp_op = cmp_op;
    osd_op.op.xattr.cmp_mode = cmp_mode;
    // 空视图无需解引用其数据地址。
    if (!name.empty())
      osd_op.indata.append(name.data(), osd_op.op.xattr.name_len);
    osd_op.indata.append(data);
  }
  // 构造类方法调用，并为结果缓冲、返回码和完成通知绑定同一下标。
  void add_call(int op, std::string_view cname, std::string_view method,
		const ceph::buffer::list &indata,
		ceph::buffer::list *outbl, Context *ctx, int *prval) {
    OSDOp& osd_op = add_op(op);

    unsigned p = ops.size() - 1;
    // 回复层先填输出槽，再运行 Context。
    set_handler(ctx);
    out_bl[p] = outbl;
    out_rval[p] = prval;

    // 三段长度用于从连续字节中分出类名、方法名和参数。
    osd_op.op.cls.class_len = cname.size();
    osd_op.op.cls.method_len = method.size();
    osd_op.op.cls.indata_len = indata.length();
    osd_op.indata.append(cname.data(), osd_op.op.cls.class_len);
    osd_op.indata.append(method.data(), osd_op.op.cls.method_len);
    osd_op.indata.append(indata);
  }
  // 此重载只向调用方转交错误和方法输出。
  void add_call(int op, std::string_view cname, std::string_view method,
		const ceph::buffer::list &indata,
		fu2::unique_function<void(boost::system::error_code,
					  const ceph::buffer::list&) &&> f) {
    OSDOp& osd_op = add_op(op);

    // 适配统一的三参数回调，丢弃整数结果。
    set_handler([f = std::move(f)](boost::system::error_code ec,
				   int,
				   const ceph::buffer::list& bl) mutable {
		  std::move(f)(ec, bl);
		});

    // 方法参数紧随两个名称，不附加字符串终止符。
    osd_op.op.cls.class_len = cname.size();
    osd_op.op.cls.method_len = method.size();
    osd_op.op.cls.indata_len = indata.length();
    osd_op.indata.append(cname.data(), osd_op.op.cls.class_len);
    osd_op.indata.append(method.data(), osd_op.op.cls.method_len);
    osd_op.indata.append(indata);
  }
  // 需要区分非负方法返回值时保留整数结果。
  void add_call(int op, std::string_view cname, std::string_view method,
		const ceph::buffer::list &indata,
		fu2::unique_function<void(boost::system::error_code, int,
					  const ceph::buffer::list&) &&> f) {
    OSDOp& osd_op = add_op(op);

    // 捕获移动回调，收到对应子回复时消费一次。
    set_handler([f = std::move(f)](boost::system::error_code ec,
				   int r,
				   const ceph::buffer::list& bl) mutable {
		  std::move(f)(ec, r, bl);
		});

    // 头部记录各段字节数，输入链保持相同次序。
    osd_op.op.cls.class_len = cname.size();
    osd_op.op.cls.method_len = method.size();
    osd_op.op.cls.indata_len = indata.length();
    osd_op.indata.append(cname.data(), osd_op.op.cls.class_len);
    osd_op.indata.append(method.data(), osd_op.op.cls.method_len);
    osd_op.indata.append(indata);
  }
  // 从给定枚举游标继续请求一批 PG 条目。
  void add_pgls(int op, uint64_t count, collection_list_handle_t cookie,
		epoch_t start_epoch) {
    using ceph::encode;
    OSDOp& osd_op = add_op(op);
    // 数量上限与起始映射版本随请求头传递。
    osd_op.op.pgls.count = count;
    osd_op.op.pgls.start_epoch = start_epoch;
    // 游标单独编码进负载，供下一次分页定位。
    encode(cookie, osd_op.indata);
  }
  // 带过滤器的枚举还需要指定 PG 过滤方法。
  void add_pgls_filter(int op, uint64_t count, const ceph::buffer::list& filter,
		       collection_list_handle_t cookie, epoch_t start_epoch) {
    using ceph::encode;
    OSDOp& osd_op = add_op(op);
    osd_op.op.pgls.count = count;
    osd_op.op.pgls.start_epoch = start_epoch;
    std::string cname = "pg";
    std::string mname = "filter";
    // 过滤方法、过滤参数和续读游标的顺序由协议约定。
    encode(cname, osd_op.indata);
    encode(mname, osd_op.indata);
    osd_op.indata.append(filter);
    encode(cookie, osd_op.indata);
  }
  // 把预期对象大小和单次写入字节数作为分配提示发给 OSD。
  void add_alloc_hint(int op, uint64_t expected_object_size,
                      uint64_t expected_write_size,
		      uint32_t flags) {
    OSDOp& osd_op = add_op(op);
    osd_op.op.alloc_hint.expected_object_size = expected_object_size;
    osd_op.op.alloc_hint.expected_write_size = expected_write_size;
    osd_op.op.alloc_hint.flags = flags;
  }
  // 为从指定对象开始的迁移批次申请容量。
  void add_pg_pool_migration_reserve(int op, const hobject_t& start_obj,
                                     int64_t num_bytes, int64_t num_objects,
                                     epoch_t epoch) {
    using ceph::encode;
    OSDOp& osd_op = add_op(op);
    // 起点和映射版本放入负载，字节数与对象数分别放入头部。
    encode(start_obj, osd_op.indata);
    encode(epoch, osd_op.indata);
    osd_op.op.pool_migration_reserve.num_bytes = num_bytes;
    osd_op.op.pool_migration_reserve.num_objects = num_objects;
  }
  // 释放迁移预留只需操作码，无需重复发送容量。
  void add_pg_pool_migration_release(int op) {
    using ceph::encode;
    add_op(op);
  }

  // ------

  // pg
  // 按过滤器是否为空选择普通或过滤枚举协议。
  void pg_ls(uint64_t count, ceph::buffer::list& filter,
	     collection_list_handle_t cookie, epoch_t start_epoch) {
    // 无过滤条件时省去类方法和过滤参数。
    if (filter.length() == 0)
      add_pgls(CEPH_OSD_OP_PGLS, count, cookie, start_epoch);
    else
      add_pgls_filter(CEPH_OSD_OP_PGLS_FILTER, count, filter, cookie,
		      start_epoch);
  }

  // 使用带命名空间的 PG 枚举操作码。
  void pg_nls(uint64_t count, const ceph::buffer::list& filter,
	      collection_list_handle_t cookie, epoch_t start_epoch) {
    // 仅非空过滤器需要附加过滤方法信息。
    if (filter.length() == 0)
      add_pgls(CEPH_OSD_OP_PGNLS, count, cookie, start_epoch);
    else
      add_pgls_filter(CEPH_OSD_OP_PGNLS_FILTER, count, filter, cookie,
		      start_epoch);
  }

  // 将容量申请标记为针对整个 PG 的操作。
  void pg_pool_migration_reserve(const hobject_t& start_obj,
                                 int64_t num_bytes,
                                 int64_t num_objects,
                                 epoch_t epoch) {
    add_pg_pool_migration_reserve(CEPH_OSD_OP_PG_POOL_MIGRATION_RESERVE,
                                  start_obj, num_bytes, num_objects,
                                  epoch);
    // 路由层据此区分 PG 请求和普通对象请求。
    flags |= CEPH_OSD_FLAG_PGOP;
  }

  // 释放预留时沿用 PG 级寻址。
  void pg_pool_migration_release() {
    add_pg_pool_migration_release(CEPH_OSD_OP_PG_POOL_MIGRATION_RELEASE);
    flags |= CEPH_OSD_FLAG_PGOP;
  }

  void scrub_ls(const librados::object_id_t& start_after,
		uint64_t max_to_get,
		std::vector<librados::inconsistent_obj_t> *objects,
		uint32_t *interval,
		int *rval);
  void scrub_ls(const librados::object_id_t& start_after,
		uint64_t max_to_get,
		std::vector<librados::inconsistent_snapset_t> *objects,
		uint32_t *interval,
		int *rval);

  // 独占创建要求目标此前不存在。
  void create(bool excl) {
    OSDOp& o = add_op(CEPH_OSD_OP_CREATE);
    o.op.flags = (excl ? CEPH_OSD_OP_FLAG_EXCL : 0);
  }

  // 从同一份属性回复中提取大小及调用方所需精度的修改时间。
  struct CB_ObjectOperation_stat {
    // 实际解码读取调用参数中的回复链。
    ceph::buffer::list bl;
    // 对象逻辑大小以字节返回。
    uint64_t *psize;
    // 原生时钟输出可保留亚秒精度。
    ceph::real_time *pmtime;
    // 秒级接口只接收转换后的时间。
    time_t *ptime;
    // POSIX 接口分开接收秒与纳秒。
    struct timespec *pts;
    // 解码失败可覆盖已写入的整数结果。
    int *prval;
    // 结构化错误槽保留具体的缓冲区错误。
    boost::system::error_code* pec;
    // 保存可选输出地址，调用方需保证其在解码时有效。
    CB_ObjectOperation_stat(uint64_t *ps, ceph::real_time *pm, time_t *pt, struct timespec *_pts,
			    int *prval, boost::system::error_code* pec)
      : psize(ps), pmtime(pm), ptime(pt), pts(_pts), prval(prval), pec(pec) {}
    // 仅在 OSD 返回非负结果时解析属性。
    void operator()(boost::system::error_code ec, int r, const ceph::buffer::list& bl) {
      using ceph::decode;
      if (r >= 0) {
	auto p = bl.cbegin();
	try {
	  uint64_t size;
	  ceph::real_time mtime;
	  // 两项均解码成功后再写回，避免只更新大小。
	  decode(size, p);
	  decode(mtime, p);
	  // 各输出地址独立可选。
	  if (psize)
	    *psize = size;
	  if (pmtime)
	    *pmtime = mtime;
	  // 需要秒级时间时才做转换。
	  if (ptime)
	    *ptime = ceph::real_clock::to_time_t(mtime);
	  // timespec 接口保留纳秒部分。
	  if (pts)
	    *pts = ceph::real_clock::to_timespec(mtime);
	} catch (const ceph::buffer::error& e) {
	  // 这里自行捕获解码异常，只改子项输出，不会向整体完成路径抛出异常。
	  if (prval)
	    *prval = -EIO;
	  // 结构化接口可区分具体解码失败原因。
	  if (pec)
	    *pec = e.code();
	}
      }
    }
  };
  // 查询大小和原生修改时间，接收整数状态。
  void stat(uint64_t *psize, ceph::real_time *pmtime, int *prval) {
    add_op(CEPH_OSD_OP_STAT);
    // 解码器与回复分发共用结果地址，便于报告本地解码失败。
    set_handler(CB_ObjectOperation_stat(psize, pmtime, nullptr, nullptr, prval,
					nullptr));
    out_rval.back() = prval;
  }
  // 通过错误码槽接收属性查询结果。
  void stat(uint64_t *psize, ceph::real_time *pmtime,
	    boost::system::error_code* ec) {
    add_op(CEPH_OSD_OP_STAT);
    set_handler(CB_ObjectOperation_stat(psize, pmtime, nullptr, nullptr,
					nullptr, ec));
    out_ec.back() = ec;
  }
  // 将修改时间转换成秒后交给旧接口。
  void stat(uint64_t *psize, time_t *ptime, int *prval) {
    add_op(CEPH_OSD_OP_STAT);
    set_handler(CB_ObjectOperation_stat(psize, nullptr, ptime, nullptr, prval,
					nullptr));
    out_rval.back() = prval;
  }
  // 以秒和纳秒返回对象修改时间。
  void stat(uint64_t *psize, struct timespec *pts, int *prval) {
    add_op(CEPH_OSD_OP_STAT);
    set_handler(CB_ObjectOperation_stat(psize, nullptr, nullptr, pts, prval, nullptr));
    out_rval.back() = prval;
  }
  // 不要求单项状态时仅绑定原生属性输出。
  void stat(uint64_t *psize, ceph::real_time *pmtime, std::nullptr_t) {
    add_op(CEPH_OSD_OP_STAT);
    set_handler(CB_ObjectOperation_stat(psize, pmtime, nullptr, nullptr, nullptr,
					nullptr));
  }
  // 仅接收大小和秒级时间，不保存单项返回码。
  void stat(uint64_t *psize, time_t *ptime, std::nullptr_t) {
    add_op(CEPH_OSD_OP_STAT);
    set_handler(CB_ObjectOperation_stat(psize, nullptr, ptime, nullptr, nullptr,
					nullptr));
  }
  // 只保留大小与高精度 POSIX 时间输出。
  void stat(uint64_t *psize, struct timespec *pts, std::nullptr_t) {
    add_op(CEPH_OSD_OP_STAT);
    set_handler(CB_ObjectOperation_stat(psize, nullptr, nullptr, pts, nullptr,
					nullptr));
  }
  // 只查询大小时仍按完整属性格式解码。
  void stat(uint64_t *psize, std::nullptr_t, std::nullptr_t) {
    add_op(CEPH_OSD_OP_STAT);
    set_handler(CB_ObjectOperation_stat(psize, nullptr, nullptr, nullptr,
					nullptr, nullptr));
  }

  // object cmpext
  // 把范围比较的特殊负返回值还原为首个不匹配字节的位置。
  struct CB_ObjectOperation_cmpext {
    // 传统接口保留带位置编码的原始整数。
    int* prval = nullptr;
    // 新接口分开报告错误类型与位置。
    boost::system::error_code* ec = nullptr;
    // 位置相对于比较区间起点，以字节计。
    uint64_t* mismatch_offset = nullptr;
    // 整数接口只保留比较结果地址。
    explicit CB_ObjectOperation_cmpext(int *prval)
      : prval(prval) {}
    // 结构化接口将不匹配位置与普通错误分开接收。
    CB_ObjectOperation_cmpext(boost::system::error_code* ec,
			      uint64_t* mismatch_offset)
      : ec(ec), mismatch_offset(mismatch_offset) {}

    // 根据返回值区间区分内容不同和普通操作失败。
    void operator()(boost::system::error_code ec, int r,
		    const ceph::buffer::list&) {
      if (prval)
        *prval = r;

      // 边界值本身表示第一个字节就不匹配。
      if (r <= -MAX_ERRNO) {
	if (this->ec) {
	  *this->ec = make_error_code(osd_errc::cmpext_mismatch);
	}
	if (mismatch_offset) {
	  // 去掉错误编号保留区的偏移，得到从零起算的位置。
	  *mismatch_offset = -MAX_ERRNO - r;
	}
	// 抛给子回复分发层，使整条请求也能收到比较失败。
	throw boost::system::system_error(osd_errc::cmpext_mismatch);
      // 普通负值沿用传入错误，不解释为字节位置。
      } else if (r < 0) {
	if (this->ec) {
	  *this->ec = ec;
	}
	if (mismatch_offset) {
	  // 无有效位置时向无符号槽写入全一哨兵。
	  *mismatch_offset = -1;
	}
      } else {
	// 比较成功清除旧错误，也清除上一次的不匹配位置。
	if (this->ec) {
	  this->ec->clear();
	}
	if (mismatch_offset) {
	  *mismatch_offset = -1;
	}
      }
    }
  };

  // 将比较数据移入请求，保留原始比较返回值。
  void cmpext(uint64_t off, ceph::buffer::list& cmp_bl, int *prval) {
    add_data(CEPH_OSD_OP_CMPEXT, off, cmp_bl.length(), cmp_bl);
    set_handler(CB_ObjectOperation_cmpext(prval));
    out_rval.back() = prval;
  }

  // 使用独立输出槽报告比较错误和相对偏移。
  void cmpext(uint64_t off, ceph::buffer::list&& cmp_bl, boost::system::error_code* ec,
	      uint64_t* mismatch_offset) {
    add_data(CEPH_OSD_OP_CMPEXT, off, cmp_bl.length(), cmp_bl);
    set_handler(CB_ObjectOperation_cmpext(ec, mismatch_offset));
    out_ec.back() = ec;
  }

  // Used by C API
  // 先复制调用方提供的指定字节数，再移交比较负载。
  void cmpext(uint64_t off, uint64_t cmp_len, const char *cmp_buf, int *prval) {
    ceph::buffer::list cmp_bl;
    cmp_bl.append(cmp_buf, cmp_len);
    add_data(CEPH_OSD_OP_CMPEXT, off, cmp_len, cmp_bl);
    set_handler(CB_ObjectOperation_cmpext(prval));
    out_rval.back() = prval;
  }

  // 普通读只发送字节范围，数据由回复填入调用方缓冲。
  void read(uint64_t off, uint64_t len, ceph::buffer::list *pbl, int *prval,
	    Context* ctx) {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_READ, off, len, bl);
    // 用新建子操作的下标关联数据、状态和可选通知。
    unsigned p = ops.size() - 1;
    out_bl[p] = pbl;
    out_rval[p] = prval;
    set_handler(ctx);
  }

  // 通过错误码和数据槽接收读结果，无需额外解码器。
  void read(uint64_t off, uint64_t len, boost::system::error_code* ec,
	    ceph::buffer::list* pbl) {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_READ, off, len, bl);
    out_ec.back() = ec;
    out_bl.back() = pbl;
  }

  // 稀疏读把有效区间表和连续数据分开交给调用者。
  template<typename Ex>
  struct CB_ObjectOperation_sparse_read {
    // 数据链按区间顺序存放有效字节。
    ceph::buffer::list* data_bl;
    // 区间元素记录对象内偏移和长度。
    Ex* extents;
    // 传统接口通过该地址报告解码失败。
    int* prval;
    // 结构化接口接收缓冲区解析错误。
    boost::system::error_code* pec;
    // 借用两份结果容器，成功解码时二者都要可写。
    CB_ObjectOperation_sparse_read(ceph::buffer::list* data_bl,
				   Ex* extents,
				   int* prval,
				   boost::system::error_code* pec)
      : data_bl(data_bl), extents(extents), prval(prval), pec(pec) {}
    // 在同一游标上依次读取区间和内容。
    void operator()(boost::system::error_code ec, int r, const ceph::buffer::list& bl) {
      auto iter = bl.cbegin();
      // 失败回复不尝试拆包。
      if (r >= 0) {
        // NOTE: it's possible the sub-op has not been executed but the result
        // code remains zeroed. Avoid the costly exception handling on a
        // potential IO path.
        // 有负载才可解码，第二步失败时区间表可能已经写入。
        if (bl.length() > 0) {
	  try {
	    decode(*extents, iter);
	    decode(*data_bl, iter);
	  } catch (const ceph::buffer::error& e) {
	    // 整数接口将损坏的编码归为输入输出错误。
	    if (prval)
              *prval = -EIO;
	    if (pec)
	      *pec = e.code();
	  }
        // 空负载分支还要求 prval 非空，仅提供 pec 时不会进入。
        } else if (prval) {
          *prval = -EIO;
	  if (pec)
	    *pec = buffer::errc::end_of_buffer;
	}
      }
    }
  };
  // 使用映射表接收有效区间，并携带截断信息。
  void sparse_read(uint64_t off, uint64_t len, std::map<uint64_t, uint64_t>* m,
		   ceph::buffer::list* data_bl, int* prval,
		   uint64_t truncate_size = 0, uint32_t truncate_seq = 0) {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_SPARSE_READ, off, len, bl);
    OSDOp& o = *ops.rbegin();
    // 截断大小以字节计，序列号区分不同轮次的截断。
    o.op.extent.truncate_size = truncate_size;
    o.op.extent.truncate_seq = truncate_seq;
    set_handler(CB_ObjectOperation_sparse_read(data_bl, m, prval, nullptr));
    out_rval.back() = prval;
  }
  // 用有序区间对和独立错误码接收稀疏读结果。
  void sparse_read(uint64_t off, uint64_t len,
		   boost::system::error_code* ec,
		   std::vector<std::pair<uint64_t, uint64_t>>* m,
		   ceph::buffer::list* data_bl) {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_SPARSE_READ, off, len, bl);
    set_handler(CB_ObjectOperation_sparse_read(data_bl, m, nullptr, ec));
    out_ec.back() = ec;
  }
  // 把写入数据长度和截断状态一并交给 OSD。
  void write(uint64_t off, ceph::buffer::list& bl,
	     uint64_t truncate_size,
	     uint32_t truncate_seq) {
    // 取长度后转移输入，写入起点是对象内字节偏移。
    add_data(CEPH_OSD_OP_WRITE, off, bl.length(), bl);
    OSDOp& o = *ops.rbegin();
    o.op.extent.truncate_size = truncate_size;
    o.op.extent.truncate_seq = truncate_seq;
  }
  // 未提供截断上下文时将两个字段置零。
  void write(uint64_t off, ceph::buffer::list& bl) {
    write(off, bl, 0, 0);
  }
  // 临时数据链也走相同的区间写路径。
  void write(uint64_t off, ceph::buffer::list&& bl) {
    write(off, bl, 0, 0);
  }
  // 从零开始替换整个对象内容，长度取自输入链。
  void write_full(ceph::buffer::list& bl) {
    add_data(CEPH_OSD_OP_WRITEFULL, 0, bl.length(), bl);
  }
  // 临时缓冲直接交给整对象覆盖操作。
  void write_full(ceph::buffer::list&& bl) {
    add_data(CEPH_OSD_OP_WRITEFULL, 0, bl.length(), bl);
  }
  // 按指定模式重复写到目标字节数。
  void writesame(uint64_t off, uint64_t write_len, ceph::buffer::list& bl) {
    add_writesame(CEPH_OSD_OP_WRITESAME, off, write_len, bl);
  }
  // 允许用临时链提供单份重复模式。
  void writesame(uint64_t off, uint64_t write_len, ceph::buffer::list&& bl) {
    add_writesame(CEPH_OSD_OP_WRITESAME, off, write_len, bl);
  }
  // 追加位置由 OSD 根据对象末尾决定。
  void append(ceph::buffer::list& bl) {
    add_data(CEPH_OSD_OP_APPEND, 0, bl.length(), bl);
  }
  // 移交临时数据链作为追加内容。
  void append(ceph::buffer::list&& bl) {
    add_data(CEPH_OSD_OP_APPEND, 0, bl.length(), bl);
  }
  // 清零只需声明区间，不发送等长零数据。
  void zero(uint64_t off, uint64_t len) {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_ZERO, off, len, bl);
  }
  // 截断后的对象大小放在偏移字段中。
  void truncate(uint64_t off) {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_TRUNCATE, off, 0, bl);
  }
  // 删除针对整个对象，无需数据范围。
  void remove() {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_DELETE, 0, 0, bl);
  }
  // 查询区间布局，结果保留为编码负载。
  void mapext(uint64_t off, uint64_t len) {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_MAPEXT, off, len, bl);
  }
  // 只构造稀疏读指令，留给上层拆解整体回复。
  void sparse_read(uint64_t off, uint64_t len) {
    ceph::buffer::list bl;
    add_data(CEPH_OSD_OP_SPARSE_READ, off, len, bl);
  }

  // 按字节区间及分块大小请求校验值。
  void checksum(uint8_t type, const ceph::buffer::list &init_value_bl,
		uint64_t off, uint64_t len, size_t chunk_size,
		ceph::buffer::list *pbl, int *prval, Context *ctx) {
    OSDOp& osd_op = add_op(CEPH_OSD_OP_CHECKSUM);
    osd_op.op.checksum.offset = off;
    osd_op.op.checksum.length = len;
    osd_op.op.checksum.type = type;
    osd_op.op.checksum.chunk_size = chunk_size;
    // 算法初始值放在输入链中，与范围字段分开传送。
    osd_op.indata.append(init_value_bl);

    // 对应下标接收编码结果和整数状态。
    unsigned p = ops.size() - 1;
    out_bl[p] = pbl;
    out_rval[p] = prval;
    set_handler(ctx);
  }

  // 将校验结果交给一次性回调解析。
  void checksum(uint8_t type, ceph::buffer::list&& init_value,
		uint64_t off, uint64_t len, size_t chunk_size,
		fu2::unique_function<void(boost::system::error_code, int,
					  const ceph::buffer::list&) &&> f,
		boost::system::error_code* ec) {
    OSDOp& osd_op = add_op(CEPH_OSD_OP_CHECKSUM);
    osd_op.op.checksum.offset = off;
    osd_op.op.checksum.length = len;
    osd_op.op.checksum.type = type;
    osd_op.op.checksum.chunk_size = chunk_size;
    // 移交初始值后通过错误码槽和回调接收结果。
    osd_op.indata.append(std::move(init_value));

    unsigned p = ops.size() - 1;
    out_ec[p] = ec;
    set_handler(std::move(f));
  }

  // object attrs
  // 读取指定属性的原始值与整数状态。
  void getxattr(const char *name, ceph::buffer::list *pbl, int *prval) {
    ceph::buffer::list bl;
    add_xattr(CEPH_OSD_OP_GETXATTR, name, bl);
    unsigned p = ops.size() - 1;
    out_bl[p] = pbl;
    out_rval[p] = prval;
  }
  // 用显式长度的属性名查询并绑定结构化错误槽。
  void getxattr(std::string_view name, boost::system::error_code* ec,
		buffer::list *pbl) {
    ceph::buffer::list bl;
    add_xattr(CEPH_OSD_OP_GETXATTR, name, bl);
    out_bl.back() = pbl;
    out_ec.back() = ec;
  }

  // 键值解码器兼容带续页标志和仅有集合的两种回复。
  template<typename Vals>
  struct CB_ObjectOperation_decodevals {
    // 请求条数上限用于旧格式的续页推断。
    uint64_t max_entries;
    // 可选的键值集合由调用方持有。
    Vals* pattrs;
    // 只取续页标志时暂存被跳过的集合。
    Vals ignore;
    // 非空时回填是否可能还有后续条目。
    bool* ptruncated;
    // 整数槽接收本地解码错误。
    int* prval;
    // 错误码槽保留具体异常类别。
    boost::system::error_code* pec;
    // 保存本页上限，供旧版回复缺少截断位时使用。
    CB_ObjectOperation_decodevals(uint64_t m, Vals* pa,
				  bool *pt, int *pr,
				  boost::system::error_code* pec)
      : max_entries(m), pattrs(pa), ptruncated(pt), prval(pr), pec(pec) {
      // 构造时清除上一次查询留下的续页状态。
      if (ptruncated) {
	*ptruncated = false;
      }
    }
    // 操作成功后才按键值集合格式读取。
    void operator()(boost::system::error_code ec, int r, const ceph::buffer::list& bl) {
      if (r >= 0) {
	auto p = bl.cbegin();
	try {
	  // 请求结果集合时直接解码到目标容器。
	  if (pattrs)
	    decode(*pattrs, p);
	  // 只有关心续页时才读取集合之后的字段。
	  if (ptruncated) {
	    // 没有目标容器也必须越过集合才能读到标志。
	    if (!pattrs) {
	      decode(ignore, p);
	      pattrs = &ignore;
	    }
	    // 优先使用服务端明确给出的续页标志。
	    if (!p.end()) {
	      decode(*ptruncated, p);
	    } else {
	      // The OSD did not provide this.  Since old OSDs do not
	      // enfoce omap result limits either, we can infer it from
	      // the size of the result
	      // 旧回复恰好填满一页时保守地允许再查一页。
	      *ptruncated = (pattrs->size() == max_entries);
	    }
	  }
	} catch (const ceph::buffer::error& e) {
	  // 字节流不完整时分别更新可用的错误输出。
	  if (prval)
	    *prval = -EIO;
	  if (pec)
	    *pec = e.code();
	}
      }
    }
  };
  // 只列键时按键集合格式推进解码游标。
  template<typename Keys>
  struct CB_ObjectOperation_decodekeys {
    // 以键的个数判断旧版本是否可能截断。
    uint64_t max_entries;
    // 可选接收容器不含属性值。
    Keys* pattrs;
    // 未请求键集合时用临时集合读取条数。
    Keys ignore;
    // 分页调用方通过此地址判断是否继续。
    bool *ptruncated;
    // 整数状态允许解码器补报错误。
    int *prval;
    // 结构化输出可保留原始缓冲区错误。
    boost::system::error_code* pec;
    // 接收键集合和续页状态的地址均允许为空。
    CB_ObjectOperation_decodekeys(uint64_t m, Keys* pa, bool *pt,
				  int *pr, boost::system::error_code* pec)
      : max_entries(m), pattrs(pa), ptruncated(pt), prval(pr), pec(pec) {
      // 请求发出前先将续页结果置为假。
      if (ptruncated) {
	*ptruncated = false;
      }
    }
    // 负返回值已经由分发层记录，无需解析键列表。
    void operator()(boost::system::error_code ec, int r, const ceph::buffer::list& bl) {
      if (r >= 0) {
	using ceph::decode;
	auto p = bl.cbegin();
	try {
	  // 直接填充调用方提供的键集合。
	  if (pattrs)
	    decode(*pattrs, p);
	  // 无需续页信息时可以忽略尾部字节。
	  if (ptruncated) {
	    // 只问是否截断也要解码前面的键集合。
	    if (!pattrs) {
	      decode(ignore, p);
	      pattrs = &ignore;
	    }
	    // 剩余字节提供显式的截断标志。
	    if (!p.end()) {
	      decode(*ptruncated, p);
	    } else {
	      // the OSD did not provide this.  since old OSDs do not
	      // enforce omap result limits either, we can infer it from
	      // the size of the result
	      // 缺少标志时用本页键数与请求上限比较。
	      *ptruncated = (pattrs->size() == max_entries);
	    }
	  }
	} catch (const ceph::buffer::error& e) {
	  // 解码异常按接口分别返回输入输出错误或具体错误码。
	  if (prval)
	    *prval = -EIO;
	  if (pec)
	    *pec = e.code();
	}
      }
    }
  };
  // 将协议中的观察者条目转换为传统接口的定长地址结构。
  struct CB_ObjectOperation_decodewatchers {
    // 非空时逐项追加到调用方链表。
    std::list<obj_watch_t>* pwatchers;
    // 解码失败可修改整数结果。
    int* prval;
    // 独立错误槽保留解析错误。
    boost::system::error_code* pec;
    // 把传统列表与两种错误输出绑定到同一回复。
    CB_ObjectOperation_decodewatchers(std::list<obj_watch_t>* pw, int* pr,
				      boost::system::error_code* pec)
      : pwatchers(pw), prval(pr), pec(pec) {}
    // 仅成功回复包含可用的观察者列表。
    void operator()(boost::system::error_code ec, int r,
		    const ceph::buffer::list& bl) {
      if (r >= 0) {
	auto p = bl.cbegin();
	try {
	  obj_list_watch_response_t resp;
	  decode(resp, p);
	  // 未请求列表时无需转换条目。
	  if (pwatchers) {
	    // 每个观察者保留客户端编号、注册标识和秒级超时。
	    for (const auto& watch_item : resp.entries) {
	      obj_watch_t ow;
	      std::string sa = watch_item.addr.get_legacy_str();
	      // 预留最后一个字节，地址被截短时也有结束符。
	      strncpy(ow.addr, sa.c_str(), sizeof(ow.addr) - 1);
	      ow.addr[sizeof(ow.addr) - 1] = '\0';
	      ow.watcher_id = watch_item.name.num();
	      ow.cookie = watch_item.cookie;
	      ow.timeout_seconds = watch_item.timeout_seconds;
	      pwatchers->push_back(std::move(ow));
	    }
	  }
	} catch (const ceph::buffer::error& e) {
	  // 损坏的列表不能作为正常空列表返回。
	  if (prval)
	    *prval = -EIO;
	  if (pec)
	    *pec = e.code();
	}
      }
    }
  };

  // 为 neorados 转换观察者信息，地址使用动态字符串。
  struct CB_ObjectOperation_decodewatchersneo {
    // 新接口按回复顺序向向量追加条目。
    std::vector<neorados::ObjWatcher>* pwatchers;
    // 可选整数槽用于报告解析失败。
    int* prval;
    // 新接口可直接返回缓冲区错误码。
    boost::system::error_code* pec;
    // 新接口的列表在异步转换完成前必须保持有效。
    CB_ObjectOperation_decodewatchersneo(std::vector<neorados::ObjWatcher>* pw,
					 int* pr,
					 boost::system::error_code* pec)
      : pwatchers(pw), prval(pr), pec(pec) {}
    // 成功后先解码完整响应再转换观察者。
    void operator()(boost::system::error_code ec, int r,
		    const ceph::buffer::list& bl) {
      if (r >= 0) {
	auto p = bl.cbegin();
	try {
	  obj_list_watch_response_t resp;
	  decode(resp, p);
	  // 仅在提供接收向量时遍历条目。
	  if (pwatchers) {
	    for (const auto& watch_item : resp.entries) {
	      neorados::ObjWatcher ow;
	      // 使用兼容地址表示，注册超时仍以秒计。
	      ow.addr = watch_item.addr.get_legacy_str();
	      ow.watcher_id = watch_item.name.num();
	      ow.cookie = watch_item.cookie;
	      ow.timeout_seconds = watch_item.timeout_seconds;
	      pwatchers->push_back(std::move(ow));
	    }
	  }
	} catch (const ceph::buffer::error& e) {
	  // 协议解析失败时覆盖可用的状态槽。
	  if (prval)
	    *prval = -EIO;
	  if (pec)
	    *pec = e.code();
	}
      }
    }
  };


  // 同一份快照响应可转换为两种客户端克隆列表。
  struct CB_ObjectOperation_decodesnaps {
    // 传统接口接收克隆信息和快照序列号。
    librados::snap_set_t *psnaps;
    // 新接口使用自身的快照容器。
    neorados::SnapSet *neosnaps;
    // 解析失败时向整数接口报告输入输出错误。
    int *prval;
    // 需要具体解析原因时保留错误码地址。
    boost::system::error_code* pec;
    // 按调用接口选用对应的克隆容器和状态槽。
    CB_ObjectOperation_decodesnaps(librados::snap_set_t* ps,
				   neorados::SnapSet* ns, int* pr,
				   boost::system::error_code* pec)
      : psnaps(ps), neosnaps(ns), prval(pr), pec(pec) {}
    // 跳过失败响应，避免用空数据覆盖原快照集。
    void operator()(boost::system::error_code ec, int r, const ceph::buffer::list& bl) {
      if (r >= 0) {
	using ceph::decode;
	auto p = bl.cbegin();
	try {
	  obj_list_snap_response_t resp;
	  decode(resp, p);
	  // 传统输出先清空旧克隆，再从回复复制每个版本。
	  if (psnaps) {
	    psnaps->clones.clear();
	    for (auto ci = resp.clones.begin();
		 ci != resp.clones.end();
		 ++ci) {
	      librados::clone_info_t clone;

	      clone.cloneid = ci->cloneid;
	      // 提前按快照数分配空间，保留克隆对应的快照顺序。
	      clone.snaps.reserve(ci->snaps.size());
	      clone.snaps.insert(clone.snaps.end(), ci->snaps.begin(),
				 ci->snaps.end());
	      // 重叠区间和对象大小与同一克隆编号配套。
	      clone.overlap = ci->overlap;
	      clone.size = ci->size;

	      psnaps->clones.push_back(clone);
	    }
	    psnaps->seq = resp.seq;
	  }

	  // 传统输出完成复制后，新接口可移动回复中的元素。
	  if (neosnaps) {
	    neosnaps->clones.clear();
	    // 逐个重建新接口类型并保留重叠区间。
	    for (auto&& c : resp.clones) {
	      neorados::CloneInfo clone;

	      clone.cloneid = std::move(c.cloneid);
	      clone.snaps.reserve(c.snaps.size());
	      std::move(c.snaps.begin(), c.snaps.end(),
			std::back_inserter(clone.snaps));
	      clone.overlap = c.overlap;
	      clone.size = c.size;
	      neosnaps->clones.push_back(std::move(clone));
	    }
	    // 快照集的序列号独立于各克隆编号。
	    neosnaps->seq = resp.seq;
	  }
	} catch (const ceph::buffer::error& e) {
	  // 响应无法解码时只写错误状态。
	  if (prval)
	    *prval = -EIO;
	  if (pec)
	    *pec = e.code();
	}
      }
    }
  };
  // 获取全量扩展属性，无需分页标志。
  void getxattrs(std::map<std::string,ceph::buffer::list> *pattrs, int *prval) {
    add_op(CEPH_OSD_OP_GETXATTRS);
    // 无输出需求时省去解码器。
    if (pattrs || prval) {
      set_handler(CB_ObjectOperation_decodevals(0, pattrs, nullptr, prval,
						nullptr));
      out_rval.back() = prval;
    }
  }
  // 将属性集合直接解到扁平映射中。
  void getxattrs(boost::system::error_code* ec,
		 boost::container::flat_map<std::string, ceph::buffer::list> *pattrs) {
    add_op(CEPH_OSD_OP_GETXATTRS);
    set_handler(CB_ObjectOperation_decodevals(0, pattrs, nullptr, nullptr, ec));
    out_ec.back() = ec;
  }
  // 用以零结尾的名称设置二进制属性。
  void setxattr(const char *name, const ceph::buffer::list& bl) {
    add_xattr(CEPH_OSD_OP_SETXATTR, name, bl);
  }
  // 视图长度决定写入的名称字节数。
  void setxattr(std::string_view name, const ceph::buffer::list& bl) {
    add_xattr(CEPH_OSD_OP_SETXATTR, name, bl);
  }
  // 字符串值先转成协议输入链。
  void setxattr(const char *name, const std::string& s) {
    ceph::buffer::list bl;
    bl.append(s);
    add_xattr(CEPH_OSD_OP_SETXATTR, name, bl);
  }
  // 让 OSD 按给定关系和模式比较属性值。
  void cmpxattr(const char *name, uint8_t cmp_op, uint8_t cmp_mode,
		const ceph::buffer::list& bl) {
    add_xattr_cmp(CEPH_OSD_OP_CMPXATTR, name, cmp_op, cmp_mode, bl);
  }
  // 视图形式允许显式指定比较名称的范围。
  void cmpxattr(std::string_view name, uint8_t cmp_op, uint8_t cmp_mode,
		const ceph::buffer::list& bl) {
    add_xattr_cmp(CEPH_OSD_OP_CMPXATTR, name, cmp_op, cmp_mode, bl);
  }
  // 删除属性只需发送名称。
  void rmxattr(const char *name) {
    ceph::buffer::list bl;
    add_xattr(CEPH_OSD_OP_RMXATTR, name, bl);
  }
  // 使用视图删除属性，值段为空。
  void rmxattr(std::string_view name) {
    ceph::buffer::list bl;
    add_xattr(CEPH_OSD_OP_RMXATTR, name, bl);
  }
  // 组装整组属性重置请求。
  void setxattrs(std::map<std::string, ceph::buffer::list>& attrs) {
    using ceph::encode;
    ceph::buffer::list bl;
    encode(attrs, bl);
    // 此处第三个实参取编码长度，与下方传入缓冲链的路径不同。
    add_xattr(CEPH_OSD_OP_RESETXATTRS, 0, bl.length());
  }
  // 用前缀限定要重置的属性范围。
  void resetxattrs(const char *prefix, std::map<std::string, ceph::buffer::list>& attrs) {
    using ceph::encode;
    ceph::buffer::list bl;
    // 将整组键值编码为一个属性操作的值段。
    encode(attrs, bl);
    add_xattr(CEPH_OSD_OP_RESETXATTRS, prefix, bl);
  }

  // trivialmap
  // 旧式映射更新指令由输入链携带。
  void tmap_update(ceph::buffer::list& bl) {
    add_data(CEPH_OSD_OP_TMAPUP, 0, 0, bl);
  }

  // objectmap
  // 从指定键之后分页读取键集合。
  void omap_get_keys(const std::string &start_after,
		     uint64_t max_to_get,
		     std::set<std::string> *out_set,
		     bool *ptruncated,
		     int *prval) {
    using ceph::encode;
    OSDOp &op = add_op(CEPH_OSD_OP_OMAPGETKEYS);
    ceph::buffer::list bl;
    // 起始键和条数上限按顺序组成负载。
    encode(start_after, bl);
    encode(max_to_get, bl);
    op.op.extent.offset = 0;
    // 长度描述编码后的参数字节数。
    op.op.extent.length = bl.length();
    op.indata.claim_append(bl);
    // 需要状态、分页信息或键时才安装解码器。
    if (prval || ptruncated || out_set) {
      set_handler(CB_ObjectOperation_decodekeys(max_to_get, out_set, ptruncated, prval,
						nullptr));
      out_rval.back() = prval;
    }
  }
  // 将分页键列表写入扁平集合。
  void omap_get_keys(std::optional<std::string_view> start_after,
		     uint64_t max_to_get,
		     boost::system::error_code* ec,
		     boost::container::flat_set<std::string> *out_set,
		     bool *ptruncated) {
    OSDOp& op = add_op(CEPH_OSD_OP_OMAPGETKEYS);
    ceph::buffer::list bl;
    // 缺省起始键在协议中编码为空串。
    encode(start_after ? *start_after : std::string_view{}, bl);
    encode(max_to_get, bl);
    op.op.extent.offset = 0;
    op.op.extent.length = bl.length();
    op.indata.claim_append(bl);
    // 解码时保留条数上限以兼容没有截断标志的回复。
    set_handler(
      CB_ObjectOperation_decodekeys(max_to_get, out_set, ptruncated, nullptr,
				    ec));
    out_ec.back() = ec;
  }

  // 读取起始键之后符合前缀的一页键值。
  void omap_get_vals(const std::string &start_after,
		     const std::string &filter_prefix,
		     uint64_t max_to_get,
		     std::map<std::string, ceph::buffer::list> *out_set,
		     bool *ptruncated,
		     int *prval) {
    using ceph::encode;
    OSDOp &op = add_op(CEPH_OSD_OP_OMAPGETVALS);
    ceph::buffer::list bl;
    // 协议要求上限位于起始键与过滤前缀之间。
    encode(start_after, bl);
    encode(max_to_get, bl);
    encode(filter_prefix, bl);
    op.op.extent.offset = 0;
    op.op.extent.length = bl.length();
    op.indata.claim_append(bl);
    // 有结果接收者才需解析集合或分页标志。
    if (prval || out_set || ptruncated) {
      set_handler(CB_ObjectOperation_decodevals(max_to_get, out_set, ptruncated,
						prval, nullptr));
      out_rval.back() = prval;
    }
  }

  // 视图接口分别接收可选的起点和过滤条件。
  void omap_get_vals(std::optional<std::string_view> start_after,
		     std::optional<std::string_view> filter_prefix,
		     uint64_t max_to_get,
		     boost::system::error_code* ec,
		     boost::container::flat_map<std::string, ceph::buffer::list> *out_set,
		     bool *ptruncated) {
    OSDOp &op = add_op(CEPH_OSD_OP_OMAPGETVALS);
    ceph::buffer::list bl;
    encode(start_after ? *start_after : std::string_view{}, bl);
    encode(max_to_get, bl);
    // 此处判断的是过滤前缀，实际解引用的却是起始键。
    encode(filter_prefix ? *start_after : std::string_view{}, bl);
    op.op.extent.offset = 0;
    op.op.extent.length = bl.length();
    op.indata.claim_append(bl);
    // 解码器通过错误码槽报告异常。
    set_handler(CB_ObjectOperation_decodevals(max_to_get, out_set, ptruncated,
					      nullptr, ec));
    out_ec.back() = ec;
  }

  // 按指定键集合取值，无需分页游标。
  void omap_get_vals_by_keys(const std::set<std::string> &to_get,
			     std::map<std::string, ceph::buffer::list> *out_set,
			     int *prval) {
    OSDOp &op = add_op(CEPH_OSD_OP_OMAPGETVALSBYKEYS);
    ceph::buffer::list bl;
    // 整个键集合编码为单条子操作的输入。
    encode(to_get, bl);
    op.op.extent.offset = 0;
    op.op.extent.length = bl.length();
    op.indata.claim_append(bl);
    // 只有接收集合或状态时才绑定结果处理器。
    if (prval || out_set) {
      set_handler(CB_ObjectOperation_decodevals(0, out_set, nullptr, prval,
						nullptr));
      out_rval.back() = prval;
    }
  }

  // 使用扁平容器提交键集合并接收键值。
  void omap_get_vals_by_keys(
    const boost::container::flat_set<std::string>& to_get,
    boost::system::error_code* ec,
    boost::container::flat_map<std::string, ceph::buffer::list> *out_set) {
    OSDOp &op = add_op(CEPH_OSD_OP_OMAPGETVALSBYKEYS);
    ceph::buffer::list bl;
    encode(to_get, bl);
    op.op.extent.offset = 0;
    op.op.extent.length = bl.length();
    op.indata.claim_append(bl);
    // 按键查询不读取截断标志。
    set_handler(CB_ObjectOperation_decodevals(0, out_set, nullptr, nullptr,
					      ec));
    out_ec.back() = ec;
  }

  // 将多个键对应的值和比较关系合为一组断言。
  void omap_cmp(const std::map<std::string, std::pair<ceph::buffer::list,int> > &assertions,
		int *prval) {
    using ceph::encode;
    OSDOp &op = add_op(CEPH_OSD_OP_OMAP_CMP);
    ceph::buffer::list bl;
    // 序列化后的字节数决定比较负载长度。
    encode(assertions, bl);
    op.op.extent.offset = 0;
    op.op.extent.length = bl.length();
    op.indata.claim_append(bl);
    // 调用方可以单独取得断言返回值。
    if (prval) {
      unsigned p = ops.size() - 1;
      out_rval[p] = prval;
    }
  }

  // 接管已编码的断言，避免再次包装集合。
  void omap_cmp(ceph::buffer::list&& assertions,
		int *prval) {
    using ceph::encode;
    OSDOp &op = add_op(CEPH_OSD_OP_OMAP_CMP);
    op.op.extent.offset = 0;
    op.op.extent.length = assertions.length();
    op.indata.claim_append(assertions);
    // 仅在需要时记录本项比较状态的地址。
    if (prval) {
      unsigned p = ops.size() - 1;
      out_rval[p] = prval;
    }
  }
  // 复制读取回调负责拆解当前批次并推进外部游标。
  struct C_ObjectOperation_copyget : public Context {
    // 回复分发先把本项负载写入这里，再调用 finish。
    ceph::buffer::list bl;
    // 成功时写回下一批的起点，调用方必须提供有效游标。
    object_copy_cursor_t *cursor;
    // 源对象总字节数可大于本批数据长度。
    uint64_t *out_size;
    // 修改时间将转换为客户端时钟表示。
    ceph::real_time *out_mtime;
    // 属性集合与对象内容分别接收。
    std::map<std::string,ceph::buffer::list,std::less<>> *out_attrs;
    // 数据和映射头追加到目标链，映射数据则直接赋值。
    ceph::buffer::list *out_data, *out_omap_header, *out_omap_data;
    // 返回该对象版本关联的快照编号。
    std::vector<snapid_t> *out_snaps;
    // 另行保留快照序列。
    snapid_t *out_snap_seq;
    // 复制标志供调用方解释附带信息。
    uint32_t *out_flags;
    // 对象数据摘要与映射摘要独立返回。
    uint32_t *out_data_digest;
    // 此槽只接收映射内容的摘要。
    uint32_t *out_omap_digest;
    // 历史请求标识及版本可用于识别重复请求。
    mempool::osd_pglog::vector<std::pair<osd_reqid_t, version_t> > *out_reqids;
    // 保留历史请求对应的返回码信息。
    mempool::osd_pglog::map<uint32_t, int> *out_reqid_return_codes;
    // 截断序列用于区分不同截断操作。
    uint64_t *out_truncate_seq;
    // 截断大小按字节记录。
    uint64_t *out_truncate_size;
    // 观察者按注册标识和实体名索引。
    std::map<std::pair<uint64_t, entity_name_t>, watch_info_t> *out_watchers;
    // 本地解码失败时改写子操作状态。
    int *prval;
    // 只保存输出地址，目标必须活到异步回复处理完毕。
    C_ObjectOperation_copyget(object_copy_cursor_t *c,
			      uint64_t *s,
			      ceph::real_time *m,
			      std::map<std::string,ceph::buffer::list,std::less<>> *a,
			      ceph::buffer::list *d, ceph::buffer::list *oh,
			      ceph::buffer::list *o,
			      std::vector<snapid_t> *osnaps,
			      snapid_t *osnap_seq,
			      uint32_t *flags,
			      uint32_t *dd,
			      uint32_t *od,
			      mempool::osd_pglog::vector<std::pair<osd_reqid_t, version_t> > *oreqids,
			      mempool::osd_pglog::map<uint32_t, int> *oreqid_return_codes,
			      uint64_t *otseq,
			      uint64_t *otsize,
                              std::map<std::pair<uint64_t, entity_name_t>, watch_info_t> *owatchers,
			      int *r)
      : cursor(c),
	out_size(s), out_mtime(m),
	out_attrs(a), out_data(d), out_omap_header(oh),
	out_omap_data(o), out_snaps(osnaps), out_snap_seq(osnap_seq),
	out_flags(flags), out_data_digest(dd), out_omap_digest(od),
	out_reqids(oreqids),
	out_reqid_return_codes(oreqid_return_codes),
	out_truncate_seq(otseq),
	out_truncate_size(otsize),
        out_watchers(owatchers),
	prval(r) {}
    // 将一次复制读取的负载分发到所请求的输出。
    void finish(int r) override {
      using ceph::decode;
      // reqids are copied on ENOENT
      // 对象不存在仍可能携带历史请求信息，其他负值直接结束。
      if (r < 0 && r != -ENOENT)
	return;
      try {
	auto p = bl.cbegin();
	object_copy_data_t copy_reply;
	decode(copy_reply, p);
	// 缺失对象只取请求历史，不推进复制游标。
	if (r == -ENOENT) {
	  if (out_reqids)
	    *out_reqids = copy_reply.reqids;
	  return;
	}
	// 成功时按需写回对象大小、修改时间和属性。
	if (out_size)
	  *out_size = copy_reply.size;
	if (out_mtime)
	  *out_mtime = ceph::real_clock::from_ceph_timespec(copy_reply.mtime);
	if (out_attrs)
	  *out_attrs = copy_reply.attrs;
	// 追加本批数据，保留之前批次的内容。
	if (out_data)
	  out_data->claim_append(copy_reply.data);
	// 映射头移入接收链，映射数据另行交付。
	if (out_omap_header)
	  out_omap_header->claim_append(copy_reply.omap_header);
	if (out_omap_data)
	  *out_omap_data = copy_reply.omap_data;
	// 复制快照信息时分别保留编号列表和序列。
	if (out_snaps)
	  *out_snaps = copy_reply.snaps;
	if (out_snap_seq)
	  *out_snap_seq = copy_reply.snap_seq;
	// 标志和两个摘要均允许单独接收。
	if (out_flags)
	  *out_flags = copy_reply.flags;
	if (out_data_digest)
	  *out_data_digest = copy_reply.data_digest;
	if (out_omap_digest)
	  *out_omap_digest = copy_reply.omap_digest;
	// 复制请求历史时也可取出对应返回码。
	if (out_reqids)
	  *out_reqids = copy_reply.reqids;
	if (out_reqid_return_codes)
	  *out_reqid_return_codes = copy_reply.reqid_return_codes;
	// 截断轮次与大小分别按需恢复。
	if (out_truncate_seq)
	  *out_truncate_seq = copy_reply.truncate_seq;
	if (out_truncate_size)
	  *out_truncate_size = copy_reply.truncate_size;
        // 需要保留观察者时才复制注册信息。
        if (out_watchers)
          *out_watchers = copy_reply.watchers;
	// 完整解码后才允许下一批使用新游标。
	*cursor = copy_reply.cursor;
      } catch (const ceph::buffer::error& e) {
	// 无法解析时报告输入输出错误，游标保持原值。
	if (prval)
	  *prval = -EIO;
      }
    }
  };

  // 从当前游标请求一批复制数据。
  void copy_get(object_copy_cursor_t *cursor,
		uint64_t max,
		uint64_t *out_size,
		ceph::real_time *out_mtime,
		std::map<std::string,ceph::buffer::list,std::less<>> *out_attrs,
		ceph::buffer::list *out_data,
		ceph::buffer::list *out_omap_header,
		ceph::buffer::list *out_omap_data,
		std::vector<snapid_t> *out_snaps,
		snapid_t *out_snap_seq,
		uint32_t *out_flags,
		uint32_t *out_data_digest,
		uint32_t *out_omap_digest,
		mempool::osd_pglog::vector<std::pair<osd_reqid_t, version_t> > *out_reqids,
		mempool::osd_pglog::map<uint32_t, int> *out_reqid_return_codes,
		uint64_t *truncate_seq,
		uint64_t *truncate_size,
                std::map<std::pair<uint64_t, entity_name_t>, watch_info_t> *out_watchers,
		int *prval) {
    using ceph::encode;
    OSDOp& osd_op = add_op(CEPH_OSD_OP_COPY_GET);
    // 请求头和输入负载都携带本批上限。
    osd_op.op.copy_get.max = max;
    encode(*cursor, osd_op.indata);
    encode(max, osd_op.indata);
    unsigned p = ops.size() - 1;
    out_rval[p] = prval;
    // 回调保存跨越网络等待期的结果地址。
    C_ObjectOperation_copyget *h =
      new C_ObjectOperation_copyget(cursor, out_size, out_mtime,
				    out_attrs, out_data, out_omap_header,
				    out_omap_data, out_snaps, out_snap_seq,
				    out_flags, out_data_digest,
				    out_omap_digest, out_reqids,
				    out_reqid_return_codes, truncate_seq,
				    truncate_size, out_watchers,
                                    prval);
    // 将输出指向回调自有缓冲，再移交回调所有权。
    out_bl[p] = &h->bl;
    set_handler(h);
  }

  // 请求清除对象的脏标记。
  void undirty() {
    add_op(CEPH_OSD_OP_UNDIRTY);
  }

  // 从缓存状态响应中提取脏标记。
  struct C_ObjectOperation_isdirty : public Context {
    // 本项原始回复由回调持有。
    ceph::buffer::list bl;
    // 仅成功解码时写入布尔结果。
    bool *pisdirty;
    // 解析失败可覆盖整数状态。
    int *prval;
    // 保留结果位置，不在收到回复前修改脏状态。
    C_ObjectOperation_isdirty(bool *p, int *r)
      : pisdirty(p), prval(r) {}
    // 失败时保留原有布尔值。
    void finish(int r) override {
      using ceph::decode;
      if (r < 0)
	return;
      try {
	auto p = bl.cbegin();
	bool isdirty;
	decode(isdirty, p);
	// 允许调用方只关心操作是否成功。
	if (pisdirty)
	  *pisdirty = isdirty;
      } catch (const ceph::buffer::error& e) {
	// 非法布尔编码通过整数槽报告。
	if (prval)
	  *prval = -EIO;
      }
    }
  };

  // 将查询结果先交给回调缓冲，再转换成布尔值。
  void is_dirty(bool *pisdirty, int *prval) {
    add_op(CEPH_OSD_OP_ISDIRTY);
    unsigned p = ops.size() - 1;
    out_rval[p] = prval;
    C_ObjectOperation_isdirty *h =
      new C_ObjectOperation_isdirty(pisdirty, prval);
    // 回调拥有该缓冲，完成前不能释放。
    out_bl[p] = &h->bl;
    set_handler(h);
  }

  // 将命中集合的时间区间转换到调用方所需精度。
  struct C_ObjectOperation_hit_set_ls : public Context {
    // 暂存编码后的区间列表。
    ceph::buffer::list bl;
    // 旧接口以秒为单位接收起止时间。
    std::list< std::pair<time_t, time_t> > *ptls;
    // 原生接口保留亚秒边界。
    std::list< std::pair<ceph::real_time, ceph::real_time> > *putls;
    // 保存查询或解码的最终状态。
    int *prval;
    // 两种区间列表可单独请求，返回码另行保存。
    C_ObjectOperation_hit_set_ls(std::list< std::pair<time_t, time_t> > *t,
				 std::list< std::pair<ceph::real_time,
						      ceph::real_time> > *ut,
				 int *r)
      : ptls(t), putls(ut), prval(r) {}
    // 负返回值由分发层写入，直接跳过时间转换。
    void finish(int r) override {
      using ceph::decode;
      if (r < 0)
	return;
      try {
	auto p = bl.cbegin();
	std::list< std::pair<ceph::real_time, ceph::real_time> > ls;
	decode(ls, p);
	// 秒级结果需逐个转换，先清空旧区间。
	if (ptls) {
	  ptls->clear();
	  // 逐个转换时间范围，起点向上取整到整秒。
	  for (auto p = ls.begin(); p != ls.end(); ++p)
	    // round initial timestamp up to the next full second to
	    // keep this a valid interval.
	    ptls->push_back(
	      std::make_pair(ceph::real_clock::to_time_t(
			  ceph::ceil(p->first,
				     // Sadly, no time literals until C++14.
				     std::chrono::seconds(1))),
			ceph::real_clock::to_time_t(p->second)));
	}
	// 原生输出直接交换整个列表。
	if (putls)
	  putls->swap(ls);
      } catch (const ceph::buffer::error& e) {
	// 解码异常替换本次查询结果。
	r = -EIO;
      }
      if (prval)
	*prval = r;
    }
  };

  /**
   * std::list available HitSets.
   *
   * We will get back a std::list of time intervals.  Note that the most
   * recent range may have an empty end timestamp if it is still
   * accumulating.
   *
   * @param pls [out] std::list of time intervals
   * @param prval [out] return value
   */
  // 绑定秒级区间列表与整数输出。
  void hit_set_ls(std::list< std::pair<time_t, time_t> > *pls, int *prval) {
    add_op(CEPH_OSD_OP_PG_HITSET_LS);
    unsigned p = ops.size() - 1;
    out_rval[p] = prval;
    C_ObjectOperation_hit_set_ls *h =
      new C_ObjectOperation_hit_set_ls(pls, NULL, prval);
    out_bl[p] = &h->bl;
    set_handler(h);
  }
  // 使用原始时钟精度接收命中集合的时间范围。
  void hit_set_ls(std::list<std::pair<ceph::real_time, ceph::real_time> > *pls,
		  int *prval) {
    add_op(CEPH_OSD_OP_PG_HITSET_LS);
    unsigned p = ops.size() - 1;
    out_rval[p] = prval;
    C_ObjectOperation_hit_set_ls *h =
      new C_ObjectOperation_hit_set_ls(NULL, pls, prval);
    out_bl[p] = &h->bl;
    set_handler(h);
  }

  /**
   * get HitSet
   *
   * Return an encoded HitSet that includes the provided time
   * interval.
   *
   * @param stamp [in] timestamp
   * @param pbl [out] target buffer for encoded HitSet
   * @param prval [out] return value
   */
  // 查询覆盖给定时刻的命中集合，保留编码结果。
  void hit_set_get(ceph::real_time stamp, ceph::buffer::list *pbl, int *prval) {
    OSDOp& op = add_op(CEPH_OSD_OP_PG_HITSET_GET);
    op.op.hit_set_get.stamp = ceph::real_clock::to_ceph_timespec(stamp);
    unsigned p = ops.size() - 1;
    out_rval[p] = prval;
    out_bl[p] = pbl;
  }

  // 获取映射头的原始数据和整数状态。
  void omap_get_header(ceph::buffer::list *bl, int *prval) {
    add_op(CEPH_OSD_OP_OMAPGETHEADER);
    unsigned p = ops.size() - 1;
    out_bl[p] = bl;
    out_rval[p] = prval;
  }

  // 由独立错误码槽报告映射头读取结果。
  void omap_get_header(boost::system::error_code* ec, ceph::buffer::list *bl) {
    add_op(CEPH_OSD_OP_OMAPGETHEADER);
    out_bl.back() = bl;
    out_ec.back() = ec;
  }

  // 将多个键值编码为一次映射更新。
  void omap_set(const std::map<std::string, ceph::buffer::list> &map) {
    ceph::buffer::list bl;
    encode(map, bl);
    add_data(CEPH_OSD_OP_OMAPSETVALS, 0, bl.length(), bl);
  }

  // 扁平映射复用相同的键值写入协议。
  void omap_set(const boost::container::flat_map<std::string, ceph::buffer::list>& map) {
    ceph::buffer::list bl;
    encode(map, bl);
    add_data(CEPH_OSD_OP_OMAPSETVALS, 0, bl.length(), bl);
  }

  // 把输入链的全部字节移交为新映射头。
  void omap_set_header(ceph::buffer::list& bl) {
    add_data(CEPH_OSD_OP_OMAPSETHEADER, 0, bl.length(), bl);
  }

  // 直接消费临时链中的映射头。
  void omap_set_header(ceph::buffer::list&& bl) {
    add_data(CEPH_OSD_OP_OMAPSETHEADER, 0, bl.length(), bl);
  }

  // 清空映射无需逐个传递键名。
  void omap_clear() {
    add_op(CEPH_OSD_OP_OMAPCLEAR);
  }

  // 将待删除键编码成一个集合。
  void omap_rm_keys(const std::set<std::string> &to_remove) {
    using ceph::encode;
    ceph::buffer::list bl;
    encode(to_remove, bl);
    add_data(CEPH_OSD_OP_OMAPRMKEYS, 0, bl.length(), bl);
  }
  // 直接编码扁平集合中的待删键。
  void omap_rm_keys(const boost::container::flat_set<std::string>& to_remove) {
    ceph::buffer::list bl;
    encode(to_remove, bl);
    add_data(CEPH_OSD_OP_OMAPRMKEYS, 0, bl.length(), bl);
  }

  // 按起止键顺序编码删除范围。
  void omap_rm_range(std::string_view key_begin, std::string_view key_end) {
    ceph::buffer::list bl;
    using ceph::encode;
    encode(key_begin, bl);
    encode(key_end, bl);
    add_data(CEPH_OSD_OP_OMAPRMKEYRANGE, 0, bl.length(), bl);
  }

  // object classes
  // 只调用类方法，不单独接收本项结果。
  void call(const char *cname, const char *method, ceph::buffer::list &indata) {
    add_call(CEPH_OSD_OP_CALL, cname, method, indata, NULL, NULL, NULL);
  }

  // 同时绑定输出链、完成通知与整数返回值。
  void call(const char *cname, const char *method, ceph::buffer::list &indata,
	    ceph::buffer::list *outdata, Context *ctx, int *prval) {
    add_call(CEPH_OSD_OP_CALL, cname, method, indata, outdata, ctx, prval);
  }

  // 仅关心方法调用错误时省去输出链。
  void call(std::string_view cname, std::string_view method,
	    const ceph::buffer::list& indata, boost::system::error_code* ec) {
    add_call(CEPH_OSD_OP_CALL, cname, method, indata, NULL, NULL, NULL);
    out_ec.back() = ec;
  }

  // 方法数据与错误分别写入对应尾槽。
  void call(std::string_view cname, std::string_view method, const ceph::buffer::list& indata,
	    boost::system::error_code* ec, ceph::buffer::list *outdata) {
    add_call(CEPH_OSD_OP_CALL, cname, method, indata, outdata, nullptr, nullptr);
    out_ec.back() = ec;
  }
  // 回调在收到方法回复时消费错误和输出数据。
  void call(std::string_view cname, std::string_view method,
	    const ceph::buffer::list& indata,
	    fu2::unique_function<void (boost::system::error_code,
				       const ceph::buffer::list&) &&> f) {
    add_call(CEPH_OSD_OP_CALL, cname, method, indata, std::move(f));
  }
  // 需要方法整数返回值时使用三参数回调。
  void call(std::string_view cname, std::string_view method,
	    const ceph::buffer::list& indata,
	    fu2::unique_function<void (boost::system::error_code, int,
				       const ceph::buffer::list&) &&> f) {
    add_call(CEPH_OSD_OP_CALL, cname, method, indata, std::move(f));
  }

  // watch/notify
  // 用注册标识关联观察操作及其超时设置。
  void watch(uint64_t cookie, __u8 op, uint32_t timeout = 0) {
    OSDOp& osd_op = add_op(CEPH_OSD_OP_WATCH);
    osd_op.op.watch.cookie = cookie;
    osd_op.op.watch.op = op;
    osd_op.op.watch.timeout = timeout;
  }

  // 通知负载依次携带协议版本、超时和用户数据。
  void notify(uint64_t cookie, uint32_t prot_ver, uint32_t timeout,
              ceph::buffer::list &bl, ceph::buffer::list *inbl) {
    using ceph::encode;
    OSDOp& osd_op = add_op(CEPH_OSD_OP_NOTIFY);
    osd_op.op.notify.cookie = cookie;
    // 在调用方提供的输入链上追加编码，再交给通知指令。
    encode(prot_ver, *inbl);
    encode(timeout, *inbl);
    encode(bl, *inbl);
    osd_op.indata.append(*inbl);
  }

  // 应答同时携带通知编号和观察者标识，区分同一通知的不同响应。
  void notify_ack(uint64_t notify_id, uint64_t cookie,
		  ceph::buffer::list& reply_bl) {
    using ceph::encode;
    OSDOp& osd_op = add_op(CEPH_OSD_OP_NOTIFY_ACK);
    ceph::buffer::list bl;
    encode(notify_id, bl);
    encode(cookie, bl);
    encode(reply_bl, bl);
    osd_op.indata.append(bl);
  }

  // 查询观察者并按传统结构返回。
  void list_watchers(std::list<obj_watch_t> *out,
		     int *prval) {
    add_op(CEPH_OSD_OP_LIST_WATCHERS);
    // 没有输出时省去地址转换和列表解码。
    if (prval || out) {
      set_handler(CB_ObjectOperation_decodewatchers(out, prval, nullptr));
      out_rval.back() = prval;
    }
  }
  // 绑定新接口使用的观察者向量和错误码。
  void list_watchers(std::vector<neorados::ObjWatcher>* out,
		     boost::system::error_code* ec) {
    add_op(CEPH_OSD_OP_LIST_WATCHERS);
    set_handler(CB_ObjectOperation_decodewatchersneo(out, nullptr, ec));
    out_ec.back() = ec;
  }

  // 请求快照克隆列表并使用传统类型接收。
  void list_snaps(librados::snap_set_t *out, int *prval,
		  boost::system::error_code* ec = nullptr) {
    add_op(CEPH_OSD_OP_LIST_SNAPS);
    // 任一输出非空就为本项安装快照解码器。
    if (prval || out || ec) {
      set_handler(CB_ObjectOperation_decodesnaps(out, nullptr, prval, ec));
      out_rval.back() = prval;
      out_ec.back() = ec;
    }
  }

  // 将克隆结果交给新接口的快照集。
  void list_snaps(neorados::SnapSet *out, int *prval,
		  boost::system::error_code* ec = nullptr) {
    add_op(CEPH_OSD_OP_LIST_SNAPS);
    // 按需同时保留整数和结构化状态。
    if (prval || out || ec) {
      set_handler(CB_ObjectOperation_decodesnaps(nullptr, out, prval, ec));
      out_rval.back() = prval;
      out_ec.back() = ec;
    }
  }

  // 在复合请求中加入对象版本前置条件。
  void assert_version(uint64_t ver) {
    OSDOp& osd_op = add_op(CEPH_OSD_OP_ASSERT_VER);
    osd_op.op.assert_ver.ver = ver;
  }

  // 取回内部版本信息的原始编码。
  void get_internal_versions(boost::system::error_code* ec,
                             buffer::list *pbl) {
  	add_op(CEPH_OSD_OP_GET_INTERNAL_VERSIONS);
  	out_bl.back() = pbl;
  	out_ec.back() = ec;
  }

  // 用第二版操作码请求内部版本信息。
  void get_internal_versions_v2(boost::system::error_code* ec,
                                buffer::list *pbl) {
  	add_op(CEPH_OSD_OP_GET_INTERNAL_VERSIONS_V2);
  	out_bl.back() = pbl;
  	out_ec.back() = ec;
  }

  // 先组装属性负载，再填入比较关系和解释模式。
  void cmpxattr(const char *name, const ceph::buffer::list& val,
		int op, int mode) {
    add_xattr(CEPH_OSD_OP_CMPXATTR, name, val);
    OSDOp& o = *ops.rbegin();
    o.op.xattr.cmp_op = op;
    o.op.xattr.cmp_mode = mode;
  }

  // 指定用于恢复对象内容的快照编号。
  void rollback(uint64_t snapid) {
    OSDOp& osd_op = add_op(CEPH_OSD_OP_ROLLBACK);
    osd_op.op.snap.snapid = snapid;
  }

  // 让目标端依据源定位信息、快照和版本执行复制。
  void copy_from(object_t src, snapid_t snapid, object_locator_t src_oloc,
		 version_t src_version, unsigned flags,
		 unsigned src_fadvise_flags) {
    using ceph::encode;
    OSDOp& osd_op = add_op(CEPH_OSD_OP_COPY_FROM);
    osd_op.op.copy_from.snapid = snapid;
    osd_op.op.copy_from.src_version = src_version;
    // 同时填充旧的窄标志字段与完整标志字段。
    osd_op.op.copy_from.flags = flags; // 8-bits
    osd_op.op.copy_from.flags2 = flags; // 32-bits
    osd_op.op.copy_from.src_fadvise_flags = src_fadvise_flags;
    // 源对象及定位信息编码在负载中，区别于请求自身的目标。
    encode(src, osd_op.indata);
    encode(src_oloc, osd_op.indata);
  }
  // 第二版复制还传递截断轮次和大小。
  void copy_from2(object_t src, snapid_t snapid, object_locator_t src_oloc,
		 version_t src_version, unsigned flags,
		 uint32_t truncate_seq, uint64_t truncate_size,
		 unsigned src_fadvise_flags) {
    using ceph::encode;
    OSDOp& osd_op = add_op(CEPH_OSD_OP_COPY_FROM2);
    osd_op.op.copy_from.snapid = snapid;
    osd_op.op.copy_from.src_version = src_version;
    osd_op.op.copy_from.flags = flags; // 8-bits
    osd_op.op.copy_from.flags2 = flags; // 32-bits
    osd_op.op.copy_from.src_fadvise_flags = src_fadvise_flags;
    encode(src, osd_op.indata);
    encode(src_oloc, osd_op.indata);
    // 源定位信息之后追加截断序列与字节数。
    encode(truncate_seq, osd_op.indata);
    encode(truncate_size, osd_op.indata);
  }

  /**
   * writeback content to backing tier
   *
   * If object is marked dirty in the cache tier, write back content
   * to backing tier. If the object is clean this is a no-op.
   *
   * If writeback races with an update, the update will block.
   *
   * use with IGNORE_CACHE to avoid triggering promote.
   */
  // 请求将缓存层脏内容写回，更新冲突时允许阻塞。
  void cache_flush() {
    add_op(CEPH_OSD_OP_CACHE_FLUSH);
  }

  /**
   * writeback content to backing tier
   *
   * If object is marked dirty in the cache tier, write back content
   * to backing tier. If the object is clean this is a no-op.
   *
   * If writeback races with an update, return EAGAIN.  Requires that
   * the SKIPRWLOCKS flag be set.
   *
   * use with IGNORE_CACHE to avoid triggering promote.
   */
  // 尝试非阻塞写回，调用方还需设置跳过读写锁的标志。
  void cache_try_flush() {
    add_op(CEPH_OSD_OP_CACHE_TRY_FLUSH);
  }

  /**
   * evict object from cache tier
   *
   * If object is marked clean, remove the object from the cache tier.
   * Otherwise, return EBUSY.
   *
   * use with IGNORE_CACHE to avoid triggering promote.
   */
  // 请求驱逐干净的缓存对象，脏对象会返回忙。
  void cache_evict() {
    add_op(CEPH_OSD_OP_CACHE_EVICT);
  }

  /*
   * Extensible tier
   */
  // 用目标对象、定位信息和版本描述重定向关系。
  void set_redirect(object_t tgt, snapid_t snapid, object_locator_t tgt_oloc, 
		    version_t tgt_version, int flag) {
    using ceph::encode;
    OSDOp& osd_op = add_op(CEPH_OSD_OP_SET_REDIRECT);
    // 复用复制操作的快照和版本字段。
    osd_op.op.copy_from.snapid = snapid;
    osd_op.op.copy_from.src_version = tgt_version;
    encode(tgt, osd_op.indata);
    encode(tgt_oloc, osd_op.indata);
    // 标志仅作用于本次重定向设置。
    set_last_op_flags(flag);
  }

  // 将本对象的一段字节范围映射到目标对象的指定偏移。
  void set_chunk(uint64_t src_offset, uint64_t src_length, object_locator_t tgt_oloc,
		 object_t tgt_oid, uint64_t tgt_offset, int flag) {
    using ceph::encode;
    OSDOp& osd_op = add_op(CEPH_OSD_OP_SET_CHUNK);
    encode(src_offset, osd_op.indata);
    encode(src_length, osd_op.indata);
    // 先写目标定位信息，再写对象名和目标字节偏移。
    encode(tgt_oloc, osd_op.indata);
    encode(tgt_oid, osd_op.indata);
    encode(tgt_offset, osd_op.indata);
    // 分块选项仅影响刚加入的映射指令。
    set_last_op_flags(flag);
  }

  // 请求把分层对象内容提升到当前层。
  void tier_promote() {
    add_op(CEPH_OSD_OP_TIER_PROMOTE);
  }

  // 移除对象上的清单关系。
  void unset_manifest() {
    add_op(CEPH_OSD_OP_UNSET_MANIFEST);
  }

  // 请求写回分层对象内容。
  void tier_flush() {
    add_op(CEPH_OSD_OP_TIER_FLUSH);
  }

  // 请求从当前层驱逐对象。
  void tier_evict() {
    add_op(CEPH_OSD_OP_TIER_EVICT);
  }

  // 向底层提供预期对象大小与写入粒度。
  void set_alloc_hint(uint64_t expected_object_size,
                      uint64_t expected_write_size,
		      uint32_t flags) {
    add_alloc_hint(CEPH_OSD_OP_SETALLOCHINT, expected_object_size,
		   expected_write_size, flags);

    // CEPH_OSD_OP_SETALLOCHINT op is advisory and therefore deemed
    // not worth a feature bit.  Set FAILOK per-op flag to make
    // sure older osds don't trip over an unsupported opcode.
    // 提示不受支持时允许复合请求继续。
    set_last_op_flags(CEPH_OSD_OP_FLAG_FAILOK);
  }

  // 复制子操作，并将各个结果定向回原容器。
  template<typename V>
  void dup(V& sops) {
    ops.clear();
    std::copy(sops.begin(), sops.end(),
	      std::back_inserter(ops));
    // 重新对齐槽数，调整大小不会清除仍在范围内的旧回调。
    out_bl.resize(sops.size());
    out_handler.resize(sops.size());
    out_rval.resize(sops.size());
    out_ec.resize(sops.size());
    // 逐项借用源元素的输出地址，完成前源容器不能使它们失效。
    for (uint32_t i = 0; i < sops.size(); i++) {
      out_bl[i] = &sops[i].outdata;
      out_rval[i] = &sops[i].rval;
      out_ec[i] = nullptr;
    }
  }

  /**
   * Pin/unpin an object in cache tier
   */
  // 请求将对象固定在缓存层。
  void cache_pin() {
    add_op(CEPH_OSD_OP_CACHE_PIN);
  }

  // 解除固定，允许后续驱逐。
  void cache_unpin() {
    add_op(CEPH_OSD_OP_CACHE_UNPIN);
  }
};

inline std::ostream& operator <<(std::ostream& m, const ObjectOperation& oo) {
  auto i = oo.ops.cbegin();
  m << '[';
  while (i != oo.ops.cend()) {
    if (i != oo.ops.cbegin())
      m << ' ';
    m << *i;
    ++i;
  }
  m << ']';
  return m;
}


// ----------------

// 维护客户端映射和会话，把对象请求从组装、寻址跟踪到重试或完成。
class Objecter : public md_config_obs_t, public Dispatcher {
  // 拆分读需要访问父请求的登记和完成路径。
  friend class SplitOp;
  // 纠删码拆分与副本拆分分别构造自己的子读请求。
  friend class ECSplitOp;
  friend class ReplicaSplitOp;

  // 消息使用与 Op 一致的子操作容器，重发时可重新复制指令。
  using MOSDOp = _mosdop::MOSDOp<osdc_opvec>;
public:
  // 整体异步完成接口只传错误码。
  using OpSignature = void(boost::system::error_code);
  // 类型擦除后仍可取得处理器关联的执行器。
  using OpCompletion = boost::asio::any_completion_handler<OpSignature>;

  // config observer bits
  // 声明需要动态跟踪的客户端配置项。
  std::vector<std::string> get_tracked_keys() const noexcept override;
  // 按变化项更新运行期间使用的策略。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set <std::string> &changed) override;

public:
  // 通过消息系统为目标 OSD 建立连接。
  Messenger *messenger;
  // 向监视器订阅映射并核实最新版本。
  MonClient *monc;
  // 异步处理器没有自带执行器时使用此上下文。
  boost::asio::io_context& service;
  // The guaranteed sequenced, one-at-a-time execution and apparently
  // people sometimes depend on this.
  // 观察通知和错误回调在同一串行执行器上排队。
  boost::asio::strand<boost::asio::io_context::executor_type>
      finish_strand{service.get_executor()};
  ZTracer::Endpoint trace_endpoint{"0.0.0.0", 0, "Objecter"};
private:
  // 本地映射由全局读写锁保护，初始版本为零。
  std::unique_ptr<OSDMap> osdmap{std::make_unique<OSDMap>()};
public:
  using Dispatcher::cct;
  // 本地化读按客户端与副本的共同祖先距离选址。
  std::multimap<std::string,std::string> crush_location;

  // 关闭后到达的回复在查找请求前即可退出。
  std::atomic<bool> initialized{false};

private:
  // 请求需要新事务号时从递增序列分配，普通换图重发保留已有编号。
  std::atomic<uint64_t> last_tid{0};
  // 独立分配子系统编号，供批量取消时筛选。
  std::atomic<uint64_t> last_subsystem{0};
  // 在途槽从登记计到最终释放，拆分父请求也可占槽。
  std::atomic<unsigned> inflight_ops{0};
  // 构造 OSD 消息时附上客户端实例代次。
  std::atomic<int> client_inc{-1};
  // 长期注册有独立编号，可跨越多次普通请求。
  uint64_t max_linger_id{0};
  // 单独跟踪带完成处理器的请求。
  std::atomic<unsigned> num_in_flight{0};
  // 准备请求时叠加的全局策略位。
  std::atomic<int> global_op_flags{0}; // flags which are applied to each IO op
  // 开启后配额不足会放锁等待，关闭时直接记账。
  bool keep_balanced_budget = false;
  // 同时影响客户端满状态判断和发送时的强制标志。
  bool honor_pool_full = true;
  // True only on client objecters to route ops to the source pool. Remains false
  // in the OSD objecter so ops can be sent directly to the target pool.
  // 客户端可沿迁移关系先找源池，OSD 内部请求则可直接访问目标池。
  bool honor_pool_migration = false;

  // 仅在准备读请求时附加的策略位。
  std::atomic<int> extra_read_flags{0};

  // If this is true, accumulate a set of blocklisted entities
  // to be drained by consume_blocklist_events.
  // 开启后从映射变化中收集被封禁地址。
  bool blocklist_events_enabled = false;
  // 集合在消费前合并重复地址。
  std::set<entity_addr_t> blocklist_events;
  // 用同一版本的一组放置结果服务多个对象请求。
  struct pg_mapping_t {
    // 必须与查询的映射版本完全一致才可复用。
    epoch_t epoch = 0;
    // 记录映射给出的候选成员顺序。
    std::vector<int> up;
    // 候选主节点尚未确定时为负一。
    int up_primary = -1;
    // 实际服务成员可能受临时映射影响。
    std::vector<int> acting;
    // 普通请求默认发往实际主节点。
    int acting_primary = -1;

    // 扩容时为尚未计算的 PG 创建空槽。
    pg_mapping_t() {}
    // 将两组成员和各自主节点绑定到同一个版本。
    pg_mapping_t(epoch_t epoch, const std::vector<int>& up, int up_primary,
                 const std::vector<int>& acting, int acting_primary)
               : epoch(epoch), up(up), up_primary(up_primary),
                 acting(acting), acting_primary(acting_primary) {}
  };
  // 共享读映射的多个线程仍可能同时填缓存，因此缓存另设读写锁。
  ceph::shared_mutex pg_mapping_lock =
    ceph::make_shared_mutex("Objecter::pg_mapping_lock");
  // pool -> pg mapping
  // 先按池编号定位数组，再按实际 PG 的种子取槽。
  std::map<int64_t, std::vector<pg_mapping_t>> pg_mappings;

  // convenient accessors
  // 命中才写回四个输出，未命中由调用者通过 OSDMap 计算。
  bool lookup_pg_mapping(const pg_t& pg, epoch_t epoch, std::vector<int> *up,
                         int *up_primary, std::vector<int> *acting,
                         int *acting_primary) {
    // 共享持锁直至复制完全部成员，避免与扩缩容交错。
    std::shared_lock l{pg_mapping_lock};
    auto it = pg_mappings.find(pg.pool());
    // 尚未为该池准备缓存时回退到映射计算。
    if (it == pg_mappings.end())
      return false;
    auto& mapping_array = it->second;
    // PG 数量变化后旧数组可能覆盖不到目标槽。
    if (pg.ps() >= mapping_array.size())
      return false;
    // 旧版本即使数组大小相同也不能直接采用。
    if (mapping_array[pg.ps()].epoch != epoch) // stale
      return false;
    // 验证通过后成组复制成员与主节点。
    auto& pg_mapping = mapping_array[pg.ps()];
    *up = pg_mapping.up;
    *up_primary = pg_mapping.up_primary;
    *acting = pg_mapping.acting;
    *acting_primary = pg_mapping.acting_primary;
    return true;
  }
  // 用新算出的放置结果替换一个已分配的槽。
  void update_pg_mapping(const pg_t& pg, pg_mapping_t&& pg_mapping) {
    // 独占缓存锁，避免读者取到不同版本的两组成员。
    std::lock_guard l{pg_mapping_lock};
    auto& mapping_array = pg_mappings[pg.pool()];
    // 数组尺寸由映射更新路径提前维护。
    ceph_assert(pg.ps() < mapping_array.size());
    mapping_array[pg.ps()] = std::move(pg_mapping);
  }
  // 随新池表调整各池的缓存容量并移除已删除的池。
  void prune_pg_mapping(const mempool::osdmap::map<int64_t,pg_pool_t>& pools) {
    // 调整数组和删除键期间禁止并发查找。
    std::lock_guard l{pg_mapping_lock};
    // 逐池以当前 PG 数为准创建或调整数组。
    for (auto& pool : pools) {
      auto& mapping_array = pg_mappings[pool.first];
      size_t pg_num = pool.second.get_pg_num();
      // 仅数量变化才调整空间，旧槽仍受版本校验。
      if (mapping_array.size() != pg_num) {
        // catch both pg_num increasing & decreasing
        mapping_array.resize(pg_num);
      }
    }
    // 再遍历缓存，找出新池表中已经没有的键。
    for (auto it = pg_mappings.begin(); it != pg_mappings.end(); ) {
      if (!pools.count(it->first)) {
        // pool is gone
        // 先推进迭代器再删除旧池，下一轮无需再次递增。
        pg_mappings.erase(it++);
        continue;
      }
      it++;
    }
  }
  // Cache of pool migration watermarks for each placement group. Cleared on
  // each epoch and updated by the OSD providing the current watermark when
  // redirecting a request to the target pool. Use rwlock for thread safety
  // when accessing.
  // 迁移中的 PG 只把边界之前的对象路由到目标池，乱序重定向在全局写锁下只能推进边界。
  // 换图时仅清理池已消失或已不在迁移中的 PG，仍在迁移的 PG 可沿用边界。
  std::map<pg_t, hobject_t> pool_migration_watermarks;
public:
  // 由外部触发映射订阅检查。
  void maybe_request_map();

  // 开始记录后续映射中的封禁事件。
  void enable_blocklist_events();

  // 返回当前 Objecter 内新分配的子系统编号。
  uint64_t unique_subsystem_id() {
    return ++last_subsystem;
  }

private:

  // 在已有全局锁的路径中检查是否需要请求后续映射。
  void _maybe_request_map();

  // 池操作携带已从监视器回复看到的映射版本。
  version_t last_seen_osdmap_version = 0;
  // 容量和池统计查询共享已知的 PG 统计版本。
  version_t last_seen_pgmap_version = 0;

  // 读锁稳定映射及会话表，更新映射和新建会话需要独占锁。
  mutable ceph::shared_mutex rwlock =
	   ceph::make_shared_mutex("Objecter::rwlock");
  // 超时与周期检查使用单调时钟，避免墙钟调整改变期限。
  ceph::timer<ceph::coarse_mono_clock> timer;
  /// the hosts to which no core connection is opened for now, a previous
  /// one having failed to connect (objecter_use_osd_core_hints)
  // 对核心连接失败的主机暂时限制重复连接。
  osdc::core_route::HostBlocks core_host_blocks;

  PerfCounters* logger = nullptr;

  // 保存周期检查事件编号，关闭时可撤销。
  uint64_t tick_event = 0;

  // 安排下一轮在途检查。
  void start_tick();
  // 检查慢请求、连接保活以及观察注册的心跳。
  void tick();
  // 更新供本地化读取比较的客户端位置。
  void update_crush_location();

  class RequestStateHook;
  class SessionStrandHook;

  RequestStateHook *m_request_state_hook = nullptr;
  std::string m_admin_socket_name;
  SessionStrandHook *m_session_strand_hook = nullptr;

public:
  void dump_session_strands(ceph::Formatter *f);

public:
  /*** track pending operations ***/
  // read

  // 每个目标 OSD 的连接及在途索引归属于同一会话。
  struct OSDSession;

  // 同时保留请求起点和上轮路由结果，便于换图后判断是否重发。
  struct op_target_t {
    // 读写类型、选副本策略及强制目标共同约束选址。
    int flags = 0;

    // 最近一次计算使用的映射版本，即使未发包也可能更新。
    epoch_t epoch = 0;  ///< latest epoch we calculated the mapping

    // 保留基础对象名，重算时从这里恢复候选目标。
    object_t base_oid;
    // 基础池、命名空间和定位键用于重新查池。
    object_locator_t base_oloc;
    // 当前目标对象名用于构造线上对象标识。
    object_t target_oid;
    // 应用分层或迁移策略后实际访问的定位信息。
    object_locator_t target_oloc;

    ///< true if we are directed at base_pgid, not base_oid
    // 直接指定 PG 时使用预先给出的编号。
    bool precalc_pgid = false;

    ///< true if we have ever mapped to a valid pool
    // 置位后可用当前版本确认池被删除，迁移链缺少关联池时会清除此位以重新核实。
    bool pool_ever_existed = false;

    ///< explcit pg target, if any
    // 预计算寻址保存的起始 PG。
    pg_t base_pgid;

    // 原始 PG 保留哈希种子，不能直接当作实际分片。
    pg_t pgid; ///< last (raw) pg we mapped to
    // 经 PG 数折算并考虑纠删码分片后的发送目标。
    spg_t actual_pgid; ///< last (actual) spg_t we mapped to
    // 旧 PG 数用于识别分裂和合并。
    unsigned pg_num = 0; ///< last pg_num we mapped to
    // 与旧数量一起还原变化前的 PG 种子。
    unsigned pg_num_mask = 0; ///< last pg_num_mask we mapped to
    // 待生效的 PG 数参与区间变化判断。
    unsigned pg_num_pending = 0; ///< last pg_num we mapped to
    // 保留上次候选成员以比较新旧放置区间。
    std::vector<int> up; ///< set of up osds for last pg we mapped to
    // 实际成员顺序变化对曾从副本读取的请求尤其重要。
    std::vector<int> acting; ///< set of acting osds for last pg we mapped to
    // 候选主节点参与新区间判定。
    int up_primary = -1; ///< last up_primary we mapped to
    // 实际主节点变化可能要求原事务换会话重发。
    int acting_primary = -1;  ///< last acting_primary we mapped to
    // 上次放置时池要求的成员数。
    int size = -1; ///< the size of the pool when were were last mapped
    // 上次允许提供服务的最小成员数。
    int min_size = -1; ///< the min size of the pool when were were last mapped
    // 对象排序规则发生变化也可能划出新区间。
    bool sort_bitwise = false; ///< whether the hobject_t sort order is bitwise
    // 删除在恢复阶段执行与否参与区间比较。
    bool recovery_deletes = false; ///< whether the deletes are performed during recovery instead of peering
    // 保存纠删码优化开关供下次映射对照。
    bool allows_ecoptimizations = false; ///< whether EC plugin optimizations are enabled.
    // 池迁移涉及的 PG 集合也会影响区间判定。
    std::set<pg_t> migrating_pgs; ///< PGs migrating for pool migration
    // 保存上轮对等协商使用的 CRUSH 桶数量。
    uint32_t peering_crush_bucket_count = 0;
    // 桶目标值与新池配置对照。
    uint32_t peering_crush_bucket_target = 0;
    // 桶屏障变化参与判断原区间是否结束。
    uint32_t peering_crush_bucket_barrier = 0;
    // 未指定强制成员时使用 CRUSH 的空项哨兵。
    int32_t peering_crush_mandatory_member = CRUSH_ITEM_NONE;

    // 若此前选择了非主副本，下次连实际成员列表也要比较。
    bool used_replica = false;
    // 目标计算时即可标记暂停，登记后暂不发送，解除暂停会触发重发判断。
    bool paused = false;

    // 最终选定的 OSD，负一会落入无目标会话。
    int osd = -1;      ///< the final target osd, or -1

    // 基础池和最终目标池都可能要求强制重发，记录已处理的版本以免重复触发。
    epoch_t last_force_resend = 0;

    // 对象请求先保存基础定位信息，提交时才查映射。
    op_target_t(const object_t& oid, const object_locator_t& oloc, int flags)
      : flags(flags),
	base_oid(oid),
	base_oloc(oloc)
      {}

    // PG 请求直接使用给定池号和种子，跳过按对象名取哈希。
    explicit op_target_t(pg_t pgid)
      : base_oloc(pgid.pool(), pgid.ps()),
	precalc_pgid(true),
	base_pgid(pgid)
      {}

    // 允许命令等稍后补齐路由条件。
    op_target_t() = default;

    // 构造退避区间匹配与发包所需的对象头标识。
    hobject_t get_hobj() {
      // 优先使用显式哈希，未指定时取原始 PG 种子，快照字段固定为对象头。
      return hobject_t(target_oid,
		       target_oloc.key,
		       CEPH_NOSNAP,
		       target_oloc.hash >= 0 ? target_oloc.hash : pgid.ps(),
		       target_oloc.pool,
		       target_oloc.nspace);
    }

    // 比较迁移边界时可指定用于补足哈希的 PG。
    hobject_t get_hobj(pg_t pg_id) {
      // 仅缺少显式哈希时才依赖实参中的种子。
      return hobject_t(target_oid,
		       target_oloc.key,
		       CEPH_NOSNAP,
		       target_oloc.hash >= 0 ? target_oloc.hash : pg_id.ps(),
		       target_oloc.pool,
		       target_oloc.nspace);
    }

    // 判断当前目标是否落入 OSD 指定的退避范围。
    bool contained_by(const hobject_t& begin, const hobject_t& end) {
      hobject_t h = get_hobj();
      int r = cmp(h, begin);
      // 起点相等直接命中，因此两端相等仍能表示单个对象。
      return r == 0 || (r > 0 && h < end);
    }

    // 判断满状态是否应拦住这条请求。
    bool respects_full() const {
      return
	// 写或要求读写有序的请求受限，尝试写和强制写标志可豁免。
	(flags & (CEPH_OSD_FLAG_WRITE | CEPH_OSD_FLAG_RWORDERED)) &&
	!(flags & (CEPH_OSD_FLAG_FULL_TRY | CEPH_OSD_FLAG_FULL_FORCE));
    }

    void dump(ceph::Formatter *f) const;
  };

  // 把传统完成对象包装成绑定服务执行器的异步处理器。
  boost::asio::any_completion_handler<void(boost::system::error_code)>
  OpContextVert(Context* c) {
    // 没有通知对象时返回空处理器。
    if (c) {
      // 跟踪待完成工作，避免异步等待期间执行上下文提前退出。
      auto e = boost::asio::prefer(
	service.get_executor(),
	boost::asio::execution::outstanding_work.tracked);

      return boost::asio::bind_executor(
	std::move(e),
	[c = std::unique_ptr<Context>(c)]
	(boost::system::error_code e) mutable {
	  // 交还所有权后由 Context 自行完成。
	  c.release()->complete(e);
	});
    }
    else
      return nullptr;
  }

  // 同时适配可选的结果指针与完成通知。
  template<typename T>
  boost::asio::any_completion_handler<void(boost::system::error_code, T)>
  OpContextVert(Context* c, T* p) {

    // 只需要写回结果也要创建处理器。
    if (c || p) {
      auto e = boost::asio::prefer(
	service.get_executor(),
	boost::asio::execution::outstanding_work.tracked);
      return
	boost::asio::bind_executor(
	  e,
	  [c = std::unique_ptr<Context>(c), p]
	  (boost::system::error_code e, T r) mutable {
	      // 先移动结果，再通知调用方读取。
	      if (p)
		*p = std::move(r);
	      // 有通知对象时将错误码转换为整数状态。
	      if (c)
		c.release()->complete(ceph::from_error_code(e));
	  });
    } else {
      return nullptr;
    }
  }

  // 将结果写入借用的引用，调用方需保持目标存活。
  template<typename T>
  boost::asio::any_completion_handler<void(boost::system::error_code, T)>
  OpContextVert(Context* c, T& p) {
    // 此重载要求存在通知对象，否则连结果也不会写回。
    if (c) {
      auto e = boost::asio::prefer(
	service.get_executor(),
	boost::asio::execution::outstanding_work.tracked);
      return boost::asio::bind_executor(
	e,
	[c = std::unique_ptr<Context>(c), &p]
	(boost::system::error_code e, T r) mutable {
	  // 在完成通知前更新引用所指的对象。
	  p = std::move(r);
	  if (c)
	    c.release()->complete(ceph::from_error_code(e));
	});
    } else {
      return nullptr;
    }
  }

  // 一次逻辑请求可跨多次发包，重发沿用子操作和未消费的完成通知。
  struct Op : public RefCountedObject {
    // 加入会话索引时建立关联，迁移前先从原会话摘除。
    OSDSession *session = nullptr;
    // 发包时记录当时的会话代次。
    int incarnation = 0;

    // 重算映射直接更新这份目标快照。
    op_target_t target;

    // 接收缓冲专用引用，实际发送连接由路由路径选取。
    ConnectionRef con = nullptr;  // for rx buffer only
    // 构造每一轮请求消息时携带的特性集合。
    uint64_t features = CEPH_FEATURES_SUPPORTED_DEFAULT; // explicitly specified op features

    // 发包复制子操作，原指令仍可用于重发。
    osdc_opvec ops;

    // 读快照默认指向对象头。
    snapid_t snapid = CEPH_NOSNAP;
    // 写请求携带快照序列和仍需保留的快照列表。
    SnapContext snapc;
    // 重发沿用请求指定的修改时间。
    ceph::real_time mtime;

    // 整体回复负载的可选接收地址，填充后会清空。
    ceph::buffer::list *outbl = nullptr;
    // 子操作原始输出按请求顺序与回复配对。
    boost::container::small_vector<ceph::buffer::list*, osdc_opvec_len> out_bl;
    // 仅对能配对的子回复写槽并调用回调，重试分支在拆包前就已返回。
    boost::container::small_vector<
      fu2::unique_function<void(boost::system::error_code, int,
				const ceph::buffer::list& bl) &&>,
      osdc_opvec_len> out_handler;
    // 保存各项整数结果的外部地址。
    boost::container::small_vector<int*, osdc_opvec_len> out_rval;
    // 每项独立写入错误码，回调参数还可能带有更早子项的错误。
    boost::container::small_vector<boost::system::error_code*,
				   osdc_opvec_len> out_ec;

    // 非零时覆盖配置中的客户端消息优先级。
    int priority = 0;
    // 异步完成签名只返回整体错误。
    using OpSig = void(boost::system::error_code);
    // 类型擦除处理器仍允许关联取消槽。
    using OpComp = boost::asio::any_completion_handler<OpSig>;
    // Due to an irregularity of cmpxattr, we actualy need the 'int'
    // value for onfinish for legacy librados users. As such just
    // preserve the Context* in this one case. That way we can have
    // our callers just pass in a unique_ptr<OpComp> and not deal with
    // our signature in Objecter being different than the exposed
    // signature in RADOS.
    //
    // Add a function for the linger case, where we want better
    // semantics than Context, but still need to be under the completion_lock.
    // 正常回复先移出整体回调，再摘除请求，避免后续重复完成。
    std::variant<OpComp, fu2::unique_function<OpSig>,
		 Context*> onfinish;
    // 非零时可通过事件编号撤销超时。
    uint64_t ontimeout = 0;
    // The tid 'ontimeout' was armed for.  A resubmitted op may be given a new
    // tid, which leaves the pending event naming a tid that op_cancel() can no
    // longer look up; _maybe_arm_op_timeout() compares against this to detect
    // that and re-point the event at the current tid.
    // 重新分配事务号后必须让定时事件指向新编号。
    ceph_tid_t timeout_tid = 0;
    // Deadline captured when the op enters op_submit(); the timer event is
    // only registered once tid has been assigned, under the session lock.
    // The deadline is per op, not per attempt: it is an absolute point in
    // time, so re-pointing the event at a new tid does not restart the clock.
    // 取得预算后才计算绝对截止时刻，换号重提不会重新获得完整超时时长。
    std::optional<ceph::coarse_mono_time> timeout_deadline;

    // 在会话锁内取号以保持发送顺序，普通换图重发沿用原号。
    // 非迁移重定向或允许就地重试的 -EAGAIN 回复会先清零，重新提交时再取号。
    ceph_tid_t tid = 0;
    // 拆分父请求通过子事务号跟踪派生读。
    std::unique_ptr<std::vector<ceph_tid_t>> split_op_tids;
    // 每次组包写入旧值再递增，换事务号也不清零，退避或等待切换连接时尚未组包。
    int attempts = 0;

    // 回复中的用户可见对象版本写到这里。
    version_t *objver;
    // 可选返回 OSD 回复携带的映射版本。
    epoch_t *reply_epoch = nullptr;

    // 每轮组包刷新单调时钟时间，用于识别慢请求。
    ceph::coarse_mono_time stamp;

    // 本地映射达到该非零版本后才可据缺池结果结束等待。
    epoch_t map_dne_bound = 0;

    // 负一表示没有可由本项归还的字节预算。
    int budget = -1;

    /// true once the op has been counted in inflight_ops and op_active (by
    /// _send_op_account() or add_op_to_splitop_session()); an op retired
    /// before that point must not be un-counted
    // 已占在途槽的请求才需在未发送收尾时扣回计数。
    bool inflight_accounted = false;

    /// true if we should resend this message on failure
    // 禁止普通重发时由长期注册路径决定是否重新构造请求。
    bool should_resend = true;

    /// its route to the OSD core owning its PG (objecter_use_osd_core_hints)
    // 跟踪本项在核心连接上已发出或暂缓的状态。
    osdc::core_route::op_route_t core_route;
    /// the linger op (its linger_id) this op registers - a watch, its
    /// reconnect, or a notify - 0 if none. Where it is routed is recorded
    /// in that LingerOp's registered_core
    // 非零时把发送所用核心记回相应长期注册。
    uint64_t registers_linger = 0;

    /// true if the throttle budget is get/put on a series of OPs,
    /// instead of per OP basis, when this flag is set, the budget is
    /// acquired before sending the very first OP of the series and
    /// released upon receiving the last OP reply.
    // 跨请求共用预算时单个请求完成不能自行退还。
    bool ctx_budgeted = false;

    // 可选接收消息头中的数据偏移。
    int *data_offset;

    // 非默认请求标识会显式写入消息。
    osd_reqid_t reqid; // explicitly setting reqid
    ZTracer::Trace trace;
    // 标记请求所属的调用子系统。
    std::uint64_t subsystem = 0;
    const jspan_context* otel_trace = nullptr;

    // 检查当前变体内是否实际持有可调用对象。
    static bool has_completion(decltype(onfinish)& f) {
      return std::visit([](auto&& arg) { return bool(arg);}, f);
    }
    // 同一判断用于登记计数和决定是否通知。
    bool has_completion() {
      return has_completion(onfinish);
    }

    // 按处理器类型交付整数结果或结构化错误。
    static void complete(decltype(onfinish)&& f, boost::system::error_code ec,
			 int r, boost::asio::io_context::executor_type e) {
      std::visit([ec, r, e](auto&& arg) {
		   // 传统接口需要保留错误码无法表达的整数结果。
		   if constexpr (std::is_same_v<std::decay_t<decltype(arg)>,
				 Context*>) {
		     arg->complete(r);
		   // 长期注册内部回调在当前完成路径直接调用。
		   } else if constexpr (std::is_same_v<std::decay_t<decltype(arg)>,
			      fu2::unique_function<OpSig>>) {
		     std::move(arg)(ec);
                   } else {
		     // 优先使用处理器关联的执行器，缺省回退到服务执行器。
		     auto ex = boost::asio::get_associated_executor(arg, e);
		     // dispatch 可能当场执行，也可能排队等待执行器调度。
		     boost::asio::dispatch(ex,
					   boost::asio::append(std::move(arg), ec));
		   }
		 }, std::move(f));
    }
    // 以当前请求持有的完成对象执行分发。
    void complete(boost::system::error_code ec, int r,
		  boost::asio::io_context::executor_type e) {
      complete(std::move(onfinish), ec, r, e);
    }

    // 接管子操作和异步处理器，按指令数初始化空输出槽。
    Op(const object_t& o, const object_locator_t& ol,  osdc_opvec&& _ops,
       int f, OpComp fin, version_t *ov, int *offset = nullptr,
       ZTracer::Trace *parent_trace = nullptr, uint64_t subsystem = 0) :
      target(o, ol, f),
      ops(std::move(_ops)),
      out_bl(ops.size(), nullptr),
      out_handler(ops.size()),
      out_rval(ops.size(), nullptr),
      out_ec(ops.size(), nullptr),
      onfinish(std::move(fin)),
      objver(ov),
      data_offset(offset), subsystem(subsystem) {
      // 定位键等于对象名时省略冗余键，仍按对象名定位。
      if (target.base_oloc.key == o)
	target.base_oloc.key.clear();
      if (parent_trace && parent_trace->valid()) {
        trace.init("op", nullptr, parent_trace);
        trace.event("start");
      }
    }

    // 传统入口保留 Context 指针以便传回完整整数结果。
    Op(const object_t& o, const object_locator_t& ol, osdc_opvec&& _ops,
       int f, Context* fin, version_t *ov, int *offset = nullptr,
       ZTracer::Trace *parent_trace = nullptr, const jspan_context *otel_trace = nullptr,
       uint64_t subsystem = 0) :
      target(o, ol, f),
      ops(std::move(_ops)),
      out_bl(ops.size(), nullptr),
      out_handler(ops.size()),
      out_rval(ops.size(), nullptr),
      out_ec(ops.size(), nullptr),
      onfinish(fin),
      objver(ov),
      data_offset(offset),
      subsystem(subsystem),
      otel_trace(otel_trace) {
      // 与异步入口采用相同的定位键规范化。
      if (target.base_oloc.key == o)
	target.base_oloc.key.clear();
      if (parent_trace && parent_trace->valid()) {
        trace.init("op", nullptr, parent_trace);
        trace.event("start");
      }
    }

    // 用事务号为重发等需要顺序的操作排序。
    bool operator<(const Op& other) const {
      return tid < other.tid;
    }

    // 将一项指令透传到另一构造器，并重新指定接收地址。
    void pass_thru_op(::ObjectOperation &other, unsigned index, bufferlist *bl, int *rval) {
      // 必须从已有指令中选取合法下标。
      ceph_assert(index < ops.size());

      // 目标容器的尾下标可能不同于源下标。
      other.pass_thru_op(ops[index]);
      unsigned p = other.ops.size() - 1;
      // 源输出槽必须与原指令数量一致。
      ceph_assert(out_bl.size() == ops.size());
      ceph_assert(out_rval.size() == ops.size());
      ceph_assert(out_ec.size() == ops.size());
      ceph_assert(out_handler.size() == ops.size());

      // 透传指令本身不建输出槽，此处补齐到新尾项。
      other.out_bl.resize(p + 1);
      other.out_rval.resize(p + 1);
      other.out_ec.resize(p + 1);
      other.out_handler.resize(p + 1);

      // 子读只收数据和整数结果，拆分读汇总成功后才由父请求运行原回调。
      other.out_bl[p] = bl;
      other.out_rval[p] = rval;
      // We don't copy the out handler here - it must be run by the copied-from op.
    }

  private:
    // 最后一个引用释放时结束请求跟踪。
    ~Op() override {
      trace.event("finish");
    }
  };

  // 查询最新映射的回调只保留事务号，返回时重新查待核表。
  struct CB_Op_Map_Latest {
    // 回到发起查询的客户端实例。
    Objecter *objecter;
    // 请求已取消时原编号可能已不在表中。
    ceph_tid_t tid;
    // 保存编号而非借用 Op 指针，等待期间原请求可能被取消。
    CB_Op_Map_Latest(Objecter *o, ceph_tid_t t) : objecter(o), tid(t) {}
    // 取得最新版本后重查缺池判断所需的版本界限。
    void operator()(boost::system::error_code err, version_t latest, version_t);
  };

  // 命令独立核实目标缺失是否源于映射滞后。
  struct CB_Command_Map_Latest {
    // 由所属客户端访问命令待核表。
    Objecter *objecter;
    // 使用命令事务号跨越查询等待期。
    uint64_t tid;
    // 按命令事务号关联这次异步查询。
    CB_Command_Map_Latest(Objecter *o, ceph_tid_t t) :  objecter(o), tid(t) {}
    // 版本返回后再判断是否结束命令。
    void operator()(boost::system::error_code err, version_t latest, version_t);
  };

  // 传统属性查询用整体回复缓冲完成解码。
  struct C_Stat : public Context {
    // 接收大小和修改时间的编码。
    ceph::buffer::list bl;
    // 非空时接收对象字节数。
    uint64_t *psize;
    // 非空时接收客户端时钟表示的修改时间。
    ceph::real_time *pmtime;
    // 原始完成对象在解码后接收状态。
    Context *fin;
    // 把调用方提供的两个可选输出与最后的通知绑定。
    C_Stat(uint64_t *ps, ceph::real_time *pm, Context *c) :
      psize(ps), pmtime(pm), fin(c) {}
    // 失败时跳过解码并传递原结果。
    void finish(int r) override {
      using ceph::decode;
      if (r >= 0) {
	auto p = bl.cbegin();
	uint64_t s;
	ceph::real_time m;
	// 两个字段顺序固定，即便只请求其中一个也要依次读取。
	decode(s, p);
	decode(m, p);
	if (psize)
	  *psize = s;
	if (pmtime)
	  *pmtime = m;
      }
      // 在写回可选输出后通知上层。
      fin->complete(r);
    }
  };

  // 将整体属性回复解码到外部映射。
  struct C_GetAttrs : public Context {
    // 暂存编码属性列表。
    ceph::buffer::list bl;
    // 调用方保持集合存活直至完成。
    std::map<std::string,ceph::buffer::list>& attrset;
    // 解码后继续通知原请求。
    Context *fin;
    // 保留调用方的集合引用，解码后再转发完成状态。
    C_GetAttrs(std::map<std::string, ceph::buffer::list>& set, Context *c) : attrset(set),
							   fin(c) {}
    // 仅成功响应会更新属性集合。
    void finish(int r) override {
      using ceph::decode;
      if (r >= 0) {
	auto p = bl.cbegin();
	decode(attrset, p);
      }
      // 负结果直接传给调用方。
      fin->complete(r);
    }
  };


  // Pools and statistics
  // 跨页保存对象枚举进度，迁移中还需协调两个池的读取。
  struct NListContext {
    // 续读时交还给服务端的对象游标。
    collection_list_handle_t pos;

    // these are for !sortbitwise compat only
    // 记录当前枚举到的 PG。
    int current_pg = 0;
    // 初始 PG 数用于识别遍历期间的布局变化。
    int starting_pg_num = 0;
    // 保存游标对应的排序规则。
    bool sort_bitwise = false;

    // 整个池遍历结束后才对外置位。
    bool at_end_of_pool = false; ///< publicly visible end flag

    // 枚举所属的池编号。
    int64_t pool_id = -1;
    // 枚举请求使用的池快照序列。
    int pool_snap_seq = 0;
    // 当前批次请求的条目上限。
    uint64_t max_entries = 0;
    // 约束枚举的命名空间。
    std::string nspace;

    // 每次 PG 回复先落在原始缓冲中。
    ceph::buffer::list bl;   // raw data read to here

    // Pool Migration specific attributes
    // 暂存迁移目标池返回的条目。
    std::list<librados::ListObjectImpl> tgt_list;
    // 源池条目单独保存以便合并。
    std::list<librados::ListObjectImpl> src_list;
    // 暂存多轮读取间的中间结果。
    std::list<librados::ListObjectImpl> intermediate_list;

    // 迁移前读取的源池。
    uint64_t src_pool_id = -1;
    // 迁移后接收对象的目标池。
    uint64_t tgt_pool_id = -1;

    // 源池的进度与目标池游标分别维护。
    collection_list_handle_t src_pos;

    // 迁移期间按目标、源、再次目标的次序读取。
    enum stage {TGT_READ, SRC_READ, TGT_SECOND_READ};
    // 首轮从目标池开始。
    stage current_stage = TGT_READ;
    // 标识本轮三次读取是否已结束。
    bool end_of_triple_read = false;
    // End of Pool Migration attributes

    // 对外返回合并后的对象条目。
    std::list<librados::ListObjectImpl> list;

    // 非空时选择带过滤器的枚举操作码。
    ceph::buffer::list filter;

    // The budget associated with this context, once it is set (>= 0),
    // the budget is not get/released on OP basis, instead the budget
    // is acquired before sending the first OP and released upon receiving
    // the last op reply.
    // 首次取预算后跨多次请求持有，负一表示尚未领取。
    int ctx_budget = -1;

    // 只报告池级结束，当前页为空并不单独决定终止。
    bool at_end() const {
      return at_end_of_pool;
    }

    // 取游标携带的哈希位置供调用方定位。
    uint32_t get_pg_hash_position() const {
      return pos.get_hash();
    }
  };

  // 单页读取完成后由枚举状态决定是否续读。
  struct C_NList : public Context {
    // 引用跨页共享的进度和结果。
    NListContext *list_context;
    // 保存整个枚举调用的完成通知。
    Context *final_finish;
    // 下一页仍由同一客户端提交。
    Objecter *objecter;
    // 对应本次读取返回的映射版本。
    epoch_t epoch;
    // 初始化时尚未知回复版本，提交 PG 读时再绑定版本输出。
    C_NList(NListContext *lc, Context * finish, Objecter *ob) :
      list_context(lc), final_finish(finish), objecter(ob), epoch(0) {}
    // 区分可以继续解析的页面与直接失败的请求。
    void finish(int r) override {
      if (r >= 0) {
	// 将最终通知传给续读路径，当前页成功不代表枚举已结束。
	objecter->_nlist_reply(list_context, r, final_finish, epoch);
      } else {
	// 失败直接通知调用方，不再发下一页。
	final_finish->complete(r);
      }
    }
  };

  // 监视器池统计查询按事务号跟踪。
  struct PoolStatOp {
    // 用于匹配统计回复和超时取消。
    ceph_tid_t tid;
    // 查询按池名称组成请求列表。
    std::vector<std::string> pools;
    // 结果包含按池名索引的统计集合及是否按池统计的标志。
    using OpSig = void(boost::system::error_code,
		       boost::container::flat_map<std::string, pool_stat_t>,
		       bool);
    // 异步处理器接管统计集合。
    using OpComp = boost::asio::any_completion_handler<OpSig>;
    // 正常回复和取消共用最终通知。
    OpComp onfinish;
    // 用事件编号撤销已完成请求的超时。
    std::uint64_t ontimeout;
    // 记录最近一次向监视器提交的时刻。
    ceph::coarse_mono_time last_submit;
  };

  // 文件系统容量查询独立于对象会话跟踪。
  struct StatfsOp {
    // 匹配容量回复的事务号。
    ceph_tid_t tid;
    // 指定数据池时按该池限定查询。
    std::optional<int64_t> data_pool;
    // 容量结构与错误状态一起交付。
    using OpSig = void(boost::system::error_code,
		       const struct ceph_statfs);
    // 保存类型擦除后的容量回调类型。
    using OpComp = boost::asio::any_completion_handler<OpSig>;

    // 最终由回复或取消路径取走。
    OpComp onfinish;
    // 持有该次查询的定时事件编号。
    uint64_t ontimeout;

    // 重发后更新提交时间。
    ceph::coarse_mono_time last_submit;
  };

  // 池及池快照操作保留足够参数以便监视器重连后重发。
  struct PoolOp {
    // 初次提交分配事务号。
    ceph_tid_t tid = 0;
    // 按编号操作时指定目标池。
    int64_t pool = 0;
    // 按操作类型携带池名或快照名。
    std::string name;
    // 返回状态和监视器附带的编码结果。
    using OpSig = void(boost::system::error_code, ceph::buffer::list);
    using OpComp = boost::asio::any_completion_handler<OpSig>;
    // 完成通知可能需等本地映射追上回复版本。
    OpComp onfinish;
    // 零表示尚无超时事件。
    uint64_t ontimeout = 0;
    // 决定监视器执行哪种池变更。
    int pool_op = 0;
    // 创建池时指定放置规则。
    int16_t crush_rule = 0;
    // 按编号操作快照时使用。
    snapid_t snapid = 0;
    // 保存最近提交的单调时钟时间。
    ceph::coarse_mono_time last_submit;

    // 新建池操作尚未分配事务号或注册超时。
    PoolOp() {}
  };

  // -- osd commands --
  // 命令可绑定固定 OSD，也可随目标 PG 主节点迁移。
  struct CommandOp : public RefCountedObject {
    // 当前会话负责按事务号接收回复。
    OSDSession *session = nullptr;
    // 命令提交后用于取消和回复匹配。
    ceph_tid_t tid = 0;
    // 保留命令参数以支持再次发送。
    std::vector<std::string> cmd;
    // 二进制输入随命令一起重发。
    ceph::buffer::list inbl;

    // target_osd == -1 means target_pg is valid
    // 负一表示没有直接指定 OSD。
    const int target_osd = -1;
    // PG 模式保留原始目标用于重新选主。
    const pg_t target_pg;

    // 可变路由结果与固定命令参数分开保存。
    op_target_t target;

    // 达到此版本才可确认目标缺失。
    epoch_t map_dne_bound = 0;
    // 等待最新映射期间暂存候选错误。
    int map_check_error = 0; // error to return if std::map check fails
    // 与候选错误配套的文字说明。
    const char *map_check_error_str = nullptr;

    // 命令同时返回状态、文本和二进制负载。
    using OpSig = void(boost::system::error_code, std::string,
		       ceph::buffer::list);
    using OpComp = boost::asio::any_completion_handler<OpSig>;
    // 持有唯一的最终完成处理器。
    OpComp onfinish;

    // 命令完成后可据此撤销超时。
    uint64_t ontimeout = 0;
    // 最新发送时刻用于判断命令是否滞留。
    ceph::coarse_mono_time last_submit;

    // 固定目标命令直接保存 OSD 编号。
    CommandOp(
      int target_osd,
      std::vector<std::string>&& cmd,
      ceph::buffer::list&& inbl,
      decltype(onfinish)&& onfinish)
      : cmd(std::move(cmd)),
	inbl(std::move(inbl)),
	target_osd(target_osd),
	onfinish(std::move(onfinish)) {}

    // PG 命令同时初始化预计算的路由目标。
    CommandOp(
      pg_t pgid,
      std::vector<std::string>&& cmd,
      ceph::buffer::list&& inbl,
      decltype(onfinish)&& onfinish)
      : cmd(std::move(cmd)),
	inbl(std::move(inbl)),
	target_pg(pgid),
	target(pgid),
	onfinish(std::move(onfinish)) {}
  };

  // 登记命令并可将事务号交给调用方。
  void submit_command(CommandOp *c, ceph_tid_t *ptid);
  // 区分固定 OSD 缺失、下线和 PG 所在池不可用。
  int _calc_command_target(CommandOp *c,
			   ceph::shunique_lock<ceph::shared_mutex> &sul);
  // 依据计算结果将命令关联到会话。
  void _assign_command_session(CommandOp *c,
			       ceph::shunique_lock<ceph::shared_mutex> &sul);
  // 使用已选会话发送保留的命令参数。
  void _send_command(CommandOp *c);
  // 在指定会话中按事务号取消命令。
  int command_op_cancel(OSDSession *s, ceph_tid_t tid,
			boost::system::error_code ec);
  // 回收命令登记并交付状态、文字及负载。
  void _finish_command(CommandOp *c, boost::system::error_code ec,
		       std::string&& rs, ceph::buffer::list&& bl);
  // 将命令回复与会话内的待完成命令对应。
  void handle_command_reply(cref_t<MCommandReply> m);

  // -- lingering ops --

  // 长期注册跨越多次普通 Op，注册成功后仍需接收通知或维持心跳。
  struct LingerOp : public RefCountedObject {
    // 注册所属的客户端负责重连和取消。
    Objecter *objecter;
    // 稳定编号用于跨会话索引长期操作。
    uint64_t linger_id{0};
    // 映射变化时用保留的目标状态重新定位。
    op_target_t target{object_t(), object_locator_t(), 0};
    // 默认为对象头，读注册可指定快照。
    snapid_t snap{CEPH_NOSNAP};
    // 保留再次提交写注册需要的快照上下文。
    SnapContext snapc;
    // 重新构造请求时沿用修改时间。
    ceph::real_time mtime;

    // 保存可用于再次发起注册的指令。
    osdc_opvec ops;
    // 保留异步通知关联的输入负载。
    ceph::buffer::list inbl;
    // 可选接收注册请求返回的对象版本。
    version_t *pobjver{nullptr};

    // 区分需要心跳的观察注册与一次通知。
    bool is_watch{false};
    // 有效性以最近获确认心跳的发送时刻为准。
    ceph::coarse_mono_time watch_valid_thru; ///< send time for last acked ping
    // 记录心跳或重连错误供观察状态查询。
    boost::system::error_code last_error;  ///< error from last failed ping|reconnect, if any
    // 保护注册代次、有效期与待执行通知，避免迟到心跳覆盖新状态。
    ceph::shared_mutex watch_lock;

    // queue of pending async operations, with the timestamp of
    // when they were queued.
    // 按排队次序记录尚未完成的异步回调时间。
    std::list<ceph::coarse_mono_time> watch_pending_async;

    // 重连推进代次，使旧心跳无法更新新注册。
    uint32_t register_gen{0};
    // 区分首次注册和后续恢复。
    bool registered{false};
    // 取消后异步路径需识别已经失效的注册。
    bool canceled{false};
    // 注册提交与通知完成均可携带回复链。
    using OpSig = void(boost::system::error_code, ceph::buffer::list);
    using OpComp = boost::asio::any_completion_handler<OpSig>;
    // 首次注册请求完成时交付。
    OpComp on_reg_commit;
    // 等通知结束事件到来再交付汇总结果。
    OpComp on_notify_finish;
    // 将完成事件与具体通知关联。
    uint64_t notify_id{0};

    // 观察回调接收通知编号、注册标识、发起者和数据。
    fu2::unique_function<void(boost::system::error_code,
			      uint64_t notify_id,
			      uint64_t cookie,
			      uint64_t notifier_id,
			      ceph::buffer::list&& bl)> handle;
    // I am sorely tempted to replace function2 with cxx_function, as
    // cxx_function has the `target` method from `std::function` and I
    // keep having to do annoying circumlocutions like this one to be
    // able to access function object data with function2.
    // 保存调用接口需要随注册长期存在的附加对象。
    ceph::unique_any user_data;
    // 映射迁移时随会话索引一起更新。
    OSDSession *session{nullptr};

    // 同一注册的多次请求共用限流预算。
    int ctx_budget{-1};
    // 保存当前注册请求编号，便于重发前撤销旧请求。
    ceph_tid_t register_tid{0};
    // 单独记录尚在等待的心跳事务。
    ceph_tid_t ping_tid{0};
    /// the core connection its last registration op was sent on (nullopt:
    /// the session's main connection, or none sent; see
    /// objecter_use_osd_core_hints). The OSD ties a watch (and a notify) to
    /// that connection, and drops it when the connection goes away: it is
    /// then registered again. Protected by its session's lock
    /// (LingerOp::session->lock)
    // 在会话锁下记录注册所依赖的核心连接，连接丢失时据此重新注册。
    std::optional<uint32_t> registered_core;
    // 缺池判断使用长期操作自己的版本界限。
    epoch_t map_dne_bound{0};

    // 调用方独占观察锁时记录新回调进入队列的时刻。
    void _queued_async() {
      // watch_lock ust be locked unique
      watch_pending_async.push_back(ceph::coarse_mono_clock::now());
    }
    // 回调结束后移除最早的待完成记录。
    void finished_async() {
      // 与通知入队及状态查询互斥，避免读到已消费的队首。
      std::unique_lock l(watch_lock);
      // 每次完成必须有对应的入队记录。
      ceph_assert(!watch_pending_async.empty());
      watch_pending_async.pop_front();
    }

    // 为指定客户端创建具有稳定编号的注册对象。
    LingerOp(Objecter *o, uint64_t linger_id);
    // 注册地址用作标识，禁止复制出另一个同身份对象。
    const LingerOp& operator=(const LingerOp& r) = delete;
    LingerOp(const LingerOp& o) = delete;

    // 地址作为线上注册标识，生命周期仍由引用计数和登记表管理。
    uint64_t get_cookie() {
      return reinterpret_cast<uint64_t>(this);
    }
  };

  // 首次提交回调持有长期操作直至普通请求结束。
  struct CB_Linger_Commit {
    // 由原客户端推进注册状态。
    Objecter *objecter;
    // 强引用保证回调触发时注册对象仍存在。
    boost::intrusive_ptr<LingerOp> info;
    // 通知操作需要从注册响应中取回附加数据。
    ceph::buffer::list outbl;  // used for notify only
    // 从裸指针取得强引用，覆盖等待注册回复的时段。
    CB_Linger_Commit(Objecter *o, LingerOp *l) : objecter(o), info(l) {}
    ~CB_Linger_Commit() = default;

    // 转交状态和通知负载，由注册路径决定后续等待。
    void operator()(boost::system::error_code ec) {
      objecter->_linger_commit(info.get(), ec, outbl);
    }
  };

  // 重连回调单独报告重新注册结果。
  struct CB_Linger_Reconnect {
    // 重连状态交还给所属客户端。
    Objecter *objecter;
    // 即使外部取消也保留回调所需的对象引用。
    boost::intrusive_ptr<LingerOp> info;
    // 持有原注册，避免重连完成前其对象被销毁。
    CB_Linger_Reconnect(Objecter *o, LingerOp *l) : objecter(o), info(l) {}
    ~CB_Linger_Reconnect() = default;

    // 更新重连状态后主动放下回调引用。
    void operator()(boost::system::error_code ec) {
      objecter->_linger_reconnect(info.get(), ec);
      info.reset();
    }
  };

  // 心跳回调携带发出时的时刻和注册代次。
  struct CB_Linger_Ping {
    // 由客户端检查心跳是否仍对当前注册有效。
    Objecter *objecter;
    // 回调等待期间保持注册对象存活。
    boost::intrusive_ptr<LingerOp> info;
    // 成功时用发送时刻更新有效期。
    ceph::coarse_mono_time sent;
    // 捕获旧代次以识别跨重连的迟到回复。
    uint32_t register_gen;
    // 在构造回调时固定发送时刻和代次，避免回复时误用新值。
    CB_Linger_Ping(Objecter *o, LingerOp *l, ceph::coarse_mono_time s)
      : objecter(o), info(l), sent(s), register_gen(info->register_gen) {}
    // 先让注册路径核对代次，再释放引用。
    void operator()(boost::system::error_code ec) {
      objecter->_linger_ping(info.get(), ec, sent, register_gen);
      info.reset();
    }
  };

  // 长期操作按注册编号核实最新映射。
  struct CB_Linger_Map_Latest {
    // 查询返回时访问原客户端的待核表。
    Objecter *objecter;
    // 以稳定编号查找，避免直接借用可能注销的对象。
    uint64_t linger_id;
    // 只保存查询所需编号，回调时再验证注册是否仍然有效。
    CB_Linger_Map_Latest(Objecter *o, uint64_t id) : objecter(o), linger_id(id) {}
    // 结合最新版本决定是否继续等待目标池。
    void operator()(boost::system::error_code err, version_t latest, version_t);
  };

  // -- osd sessions --
  // 记录 OSD 暂停接收的单对象或对象范围。
  struct OSDBackoff {
    // 退避只作用于指定的实际 PG 分片。
    spg_t pgid;
    // 解除退避时按服务端编号反查范围。
    uint64_t id;
    // 通常为左闭右开区间，两端相等表示仅匹配起点。
    hobject_t begin, end;
  };

  // 将同一 OSD 的主连接、核心连接和三类在途请求归在一起。
  struct OSDSession : public RefCountedObject {
    // pending ops
    // 回复只查所属会话的事务表，换图摘除后同一请求可用原号重新登记。
    std::map<ceph_tid_t,Op*> ops;
    // 按稳定注册号查找需随连接恢复的长期操作。
    std::map<uint64_t, LingerOp*> linger_ops;
    // 命令拥有独立的事务索引。
    std::map<ceph_tid_t,CommandOp*> command_ops;

    // backoffs
    // 发包前按分片和区间起点查找可能覆盖目标的退避。
    std::map<spg_t,std::map<hobject_t,OSDBackoff>> backoffs;
    // 以编号反查上表中的记录，解除时需要同步清理两份索引。
    std::map<uint64_t,OSDBackoff*> backoffs_by_id;

    // 非负值对应真实 OSD，负一暂存无目标请求，负二登记拆分读的父请求。
    int osd;
    // NB locking two sessions at the same time is only safe because
    // it is only done in _recalc_linger_op_target with s and
    // linger_op->session, and it holds rwlock for write.  We disable
    // lockdep (using std::sharedMutex) because lockdep doesn't know
    // that.
    // 在全局锁之后取得，串行化会话换连、请求摘挂和回复匹配。
    std::shared_mutex lock;
    // 可选地让同一会话的快速消息按投递顺序处理。
    boost::asio::strand<boost::asio::io_context::executor_type> strand;

    // 单独保护排队记录及投递次序，避免并发入队与实际执行次序不符。
    std::mutex strand_track_lock;
    // 持有尚未处理完的消息引用。
    std::deque<MessageRef> queued_messages;

    // 在同一临界区记录消息并投递任务。
    template <typename Callable>
    void track_enqueue(const MessageRef& m, Callable&& f) {
      // 多个消息线程必须按同一顺序记账和投递。
      std::lock_guard l(strand_track_lock);
      queued_messages.push_back(m);
      // 异步任务稍后在会话的串行执行器上处理。
      boost::asio::post(strand, std::forward<Callable>(f));
    }

    // 消息处理结束后移除其排队记录。
    void track_dequeue(const MessageRef& m) {
      // 与入队共用互斥锁，取队首和删除不可分开。
      std::lock_guard l(strand_track_lock);
      ceph_assert(!queued_messages.empty());
      auto const& _m = queued_messages.front();
      // 只有正在结束的消息恰为队首时才能弹出。
      ceph_assert(_m == m);
      queued_messages.pop_front();
    }

    // 重开主连接后递增，供发送请求记录会话代次。
    int incarnation;
    // 默认发送连接也负责接收退避控制消息。
    ConnectionRef con;

    /// routing ops to the cores of a Crimson OSD
    /// (objecter_use_osd_core_hints); protected by this session's lock
    /// (OSDSession::lock)
    // 会话锁同时保护每个 PG 的核心选择、在途记录和切换等待。
    osdc::core_route::SessionRoutes core_routes;
    /// the last keepalive tick() sent on con, while the session had core
    /// connections (see Objecter::main_keepalive_interval)
    // 有核心连接时仍需定期维持主连接。
    ceph::coarse_mono_time last_main_keepalive{};

    // 每个会话的完成锁数量由配置决定。
    int num_locks;
    // 同一会话内按基础对象名散列，串行化完成分发，但不保证异步回调已执行完。
    std::unique_ptr<std::mutex[]> completion_locks;

    // 建立会话的串行执行器和完成锁数组，连接随后绑定。
    OSDSession(CephContext *cct, int o, boost::asio::io_context::executor_type ex) :
      osd(o), strand(ex), incarnation(0), con(NULL),
      num_locks(cct->_conf->objecter_completion_locks_per_session),
      completion_locks(new std::mutex[num_locks]) {}

    // 引用耗尽时销毁会话资源。
    ~OSDSession() override;

    // 无目标会话只能暂存请求，不能向 OSD 发包。
    bool is_homeless() { return (osd == -1); }

    /// whether c is one of our connections ('con' or a core connection);
    /// OSDSession::lock is locked
    // 旧连接即使带有会话引用，也要核对是否仍是主连接或已登记的核心连接。
    bool owns_con(const ConnectionRef& c) const {
      return c == con || core_routes.core_of(c).has_value();
    }

    // 按对象名返回尚未加锁的完成锁，空对象名不分配锁。
    std::unique_lock<std::mutex> get_lock(object_t& oid);
  };
  // 全局锁保护从 OSD 编号到现有会话的查找和替换。
  std::map<int,OSDSession*> osd_sessions;

  // Runs in _op_submit() with the rwlock dropped when
  // objecter_debug_inject_relock_delay is set.  A test can replace it to land
  // a map there.
  fu2::unique_function<void()> relock_delay = [] { sleep(1); };

  // 在全局读锁下查询当前是否遵守集群满标志。
  bool osdmap_full_flag() const;
  // 同时考虑全局满状态和指定池的满状态。
  bool osdmap_pool_full(const int64_t pool_id) const;


 private:

  /**
   * Test pg_pool_t::FLAG_FULL on a pool
   *
   * @return true if the pool exists and has the flag set, or
   *         the global full flag is set, else false
   */
  // 已持锁时按池号查找，池不存在不算该池已满。
  bool _osdmap_pool_full(const int64_t pool_id) const;
  // 有池描述时直接结合满标志和客户端策略判断。
  bool _osdmap_pool_full(const pg_pool_t &p) const {
    return p.has_flag(pg_pool_t::FLAG_FULL) && honor_pool_full;
  }
  // 合并连续映射中的满状态，保留中途曾满的池。
  void update_pool_full_map(std::map<int64_t, bool>& pool_full_map);

  // 通过注册编号统一管理跨会话的长期操作。
  std::map<uint64_t, LingerOp*> linger_ops;
  // we use this just to confirm a cookie is valid before dereferencing the ptr
  // 用地址集合校验收到的注册标识是否仍然有效。
  std::unordered_set<LingerOp*> linger_ops_set;

  // 监视器池统计请求按事务号等待回复。
  std::map<ceph_tid_t,PoolStatOp*> poolstat_ops;
  // 容量请求另表登记，连接恢复后可以重投。
  std::map<ceph_tid_t,StatfsOp*> statfs_ops;
  // 保存尚未结束的池变更请求。
  std::map<ceph_tid_t,PoolOp*> pool_ops;
  // 跟踪因缺少目标而暂挂的请求数量。
  std::atomic<unsigned> num_homeless_ops{0};

  // 无可用 OSD 时保留请求，等待新映射重新分配。
  OSDSession* homeless_session;
  // 拆分读的父事务单独登记，子请求各自寻址。
  OSDSession* splitop_session;

  // ops waiting for an osdmap with a new pool or confirmation that
  // the pool does not exist (may be expanded to other uses later)
  // 注册编号对应正在等待最新映射核实的长期操作。
  std::map<uint64_t, LingerOp*> check_latest_map_lingers;
  // 普通请求重映射或取消后移除待核项，迟到查询据此失效。
  std::map<ceph_tid_t, Op*> check_latest_map_ops;
  // 命令核实表独立保存可能失效的命令目标。
  std::map<ceph_tid_t, CommandOp*> check_latest_map_commands;

  // 按所需版本聚合等待者，同时保留达到版本后要交付的状态。
  std::map<epoch_t,
	   std::vector<std::pair<OpCompletion,
				 boost::system::error_code>>> waiting_for_map;

  // 监视器请求使用独立的超时时长。
  ceph::timespan mon_timeout;
  // 超时时长大于零才为对象请求设置单调时钟截止期限。
  ceph::timespan osd_timeout;

  // 副本读拆分使用的最小字节数。
  uint64_t min_split_replica_read_size;

  // last time osdmap was requested
  // 最近请求映射的时刻供后续检查使用。
  ceph::coarse_mono_time last_osdmap_request_time;

  // 组包时保留兼容旧 OSD 的 ONDISK 标志，回复路径按单次应答收尾。
  MOSDOp *_prepare_osd_op(Op *op);
  // 先撤销旧路由记账，再检查退避和核心切换，只有取得连接才组包发送。
  void _send_op(Op *op);
  // Count the op as in-flight: both the Objecter's own counter and the
  // op_active gauge, plus the per-op marker that tells _finish_unsent_op()
  // the slot was taken.  Undone by _finish_op() / _finish_unsent_op().
  // 为普通请求或拆分父请求占用一个在途槽。
  void _take_inflight_slot(Op *op);
  // 仅首次占槽，重提已记账的请求不会再占一个槽。
  void _send_op_account(Op *op);
  // 长期注册自行重建时结束不应单独重发的普通请求。
  void _cancel_linger_op(Op *op);
  // 归还独立预算、摘除会话索引并释放请求引用，r 为 -ETIMEDOUT 时无需撤销超时事件。
  void _finish_op(Op *op, int r);
  // Retire an op that _op_submit() rejects before assigning it to a session
  // (pool EIO).  Releases what _finish_op() would have: the throttle budget,
  // any timeout event (a resubmitted op may still have one armed for its
  // previous tid), the in-flight count if one was taken on an earlier pass,
  // and the Objecter's reference.  The completion must already have been run.
  // 还未挂入会话就失败时只退还已经取得的资源。
  void _finish_unsent_op(Op *op);
  // 先写本项数据和状态，再调用处理器，捕获标准异常后继续拆包，返回最后一次处理器异常对应的错误。
  boost::system::error_code process_op_reply_handlers(Op *op, const std::vector<OSDOp>& out_ops);
  // 先移出通知并选定完成锁，再释放请求，按需取得完成锁后放开会话锁并分发结果。
  // 有处理器错误时优先交付该错误，只有 rc 为零才把传统 Context 收到的整数改为 -EIO。
  void complete_op_reply(Op *op, boost::system::error_code handler_error, OSDSession *s, std::unique_lock<std::shared_mutex> &sl, int rc);
  // 默认检查主节点变化，曾选副本或要求全面检查时也比较实际成员列表。
  static bool is_pg_changed(
    int oldprimary,
    const std::vector<int>& oldacting,
    int newprimary,
    const std::vector<int>& newacting,
    bool any_change=false);
  // 路由计算结果决定继续等待、重新发送或核实错误。
  enum recalc_op_target_result {
    // 路由本身无需动作，跳过映射等外部条件仍可能触发重发。
    RECALC_OP_TARGET_NO_ACTION = 0,
    // 主节点变化、解除暂停或强制重发可触发此结果，实际发送还要检查目标和暂停状态。
    RECALC_OP_TARGET_NEED_RESEND,
    // 缺池需核实映射版本，指定 OSD 且设置 FAIL_ON_EAGAIN 的子读在放置变化时也借此走重试路径。
    RECALC_OP_TARGET_POOL_DNE,
    // 固定目标命令找不到指定 OSD。
    RECALC_OP_TARGET_OSD_DNE,
    // 指定 OSD 仍存在但已下线。
    RECALC_OP_TARGET_OSD_DOWN,
    // 池显式标记输入输出错误，普通提交直接失败收尾。
    RECALC_OP_TARGET_POOL_EIO,
  };
  // 已持锁时读取全局满标志和遵守策略。
  bool _osdmap_full_flag() const;
  // 检查是否仍有池因满状态需要等待后续映射。
  bool _osdmap_has_pool_full() const;
  // 重发前从写快照上下文中剪除新近删除的快照。
  void _prune_snapc(
    const mempool::osdmap::map<int64_t, snap_interval_set_t>& new_removed_snaps,
    Op *op);

  // 读写暂停、适用的满状态或映射落后于屏障都可阻止发送。
  bool target_should_be_paused(op_target_t *op);
  // 将原始哈希折算为实际 PG，再选服务节点，映射版本递增本身不足以判定需要重发。
  int _calc_target(op_target_t *t, snapid_t snap, bool any_change = false);
  // 重算目标后按选定的 OSD 取会话，返回值反映会话获取结果。
  int _map_session(op_target_t *op, snapid_t snap, OSDSession **s,
		   ceph::shunique_lock<ceph::shared_mutex>& lc);

  // 在会话锁下建立双向关联，使回复或取消可按非零事务号查到请求。
  void _session_op_assign(OSDSession *s, Op *op);
  // 退出旧路由并删除事务索引，换会话重发仍可沿用请求本身。
  void _session_op_remove(OSDSession *s, Op *op);
  // 扫描迁移范围时通过迭代器摘除当前项并更新遍历位置。
  void _session_op_remove(OSDSession *s, std::map<ceph_tid_t,Op*>::iterator& it);
  // 将长期注册加入目标会话的恢复集合。
  void _session_linger_op_assign(OSDSession *to, LingerOp *op);
  // 离开会话时移除注册关联，区别于全局注销。
  void _session_linger_op_remove(OSDSession *from, LingerOp *op);
  // 在目标会话中建立命令事务索引。
  void _session_command_op_assign(OSDSession *to, CommandOp *op);
  // 命令完成或改投前删除原会话关联。
  void _session_command_op_remove(OSDSession *from, CommandOp *op);

  // 接口通过两个布尔值区分调用方是否已持源和目标会话锁。
  int _assign_op_target_session(Op *op, ceph::shunique_lock<ceph::shared_mutex>& lc,
				bool src_session_locked,
				bool dst_session_locked);
  // 重算长期目标，必要时在全局独占锁保护下转移会话归属。
  int _recalc_linger_op_target(LingerOp *op,
			       ceph::shunique_lock<ceph::shared_mutex>& lc);

  // 为长期注册定位会话并启动首次请求。
  void _linger_submit(LingerOp *info,
		      ceph::shunique_lock<ceph::shared_mutex>& sul);
  // 依据注册状态构造首次请求或重连请求，共用长期预算。
  void _send_linger(LingerOp *info,
		    ceph::shunique_lock<ceph::shared_mutex>& sul);
  // 交付注册结果，通知操作还需读取注册回复中的通知编号。
  void _linger_commit(LingerOp *info, boost::system::error_code ec,
		      ceph::buffer::list& outbl);
  // 将重连失败反映到观察状态及错误通知。
  void _linger_reconnect(LingerOp *info, boost::system::error_code ec);
  // 为当前注册代次发送保活请求。
  void _send_linger_ping(LingerOp *info);
  // 只接受仍属当前代次的心跳，防止旧回复延长新注册有效期。
  void _linger_ping(LingerOp *info, boost::system::error_code ec,
		    ceph::coarse_mono_time sent, uint32_t register_gen);
  // 将底层错误转换为观察接口使用的状态。
  boost::system::error_code _normalize_watch_error(boost::system::error_code ec);

  friend class CB_Objecter_GetVersion;
  friend class CB_DoWatchError;
public:

  // 在观察回调队列之后插入完成通知。
  template<typename CT>
  auto linger_callback_flush(CT&& ct) {
    // 工作守卫随异步处理器存活到等待结束。
    auto consigned = boost::asio::consign(
      std::forward<CT>(ct), boost::asio::make_work_guard(
	service.get_executor()));
    return boost::asio::async_initiate<decltype(consigned), void()>(
      [this](auto handler) {
	// 通过同一串行执行器等待此前的通知处理完毕。
	boost::asio::defer(finish_strand, std::move(handler));
      }, consigned);
  }

private:
  // 确认缺池后结构化错误为 pool_dne，整数结果通常为 -ENOENT，指定 FORCE_OSD 时为 -EAGAIN。
  void _check_op_pool_dne(Op *op, std::unique_lock<std::shared_mutex> *sl);
  // 池返回输入输出错误时终止在途请求并清理登记。
  void _check_op_pool_eio(Op *op, std::unique_lock<std::shared_mutex> *sl);
  // 向监视器查询最新映射版本并保留待核请求。
  void _send_op_map_check(Op *op);
  // 移除查询关联，使迟到的版本回复不能再操作原请求。
  void _op_cancel_map_check(Op *op);
  // 确认长期目标缺失时通过输出参数告知外层注销。
  void _check_linger_pool_dne(LingerOp *op, bool *need_unregister);
  // 终止因池错误无法恢复的长期注册。
  void _check_linger_pool_eio(LingerOp *op);
  // 按长期编号登记缺池核实请求。
  void _send_linger_map_check(LingerOp *op);
  // 重新定位后撤销旧的注册版本查询关联。
  void _linger_cancel_map_check(LingerOp *op);
  // 检查命令目标缺失是否已能作为最终错误返回。
  void _check_command_map_dne(CommandOp *op);
  // 为命令单独查询监视器映射版本。
  void _send_command_map_check(CommandOp *op);
  // 命令不再等待核实时清理其待核索引。
  void _command_cancel_map_check(CommandOp *op);

  // 换连后清空旧退避，按事务号重发未暂停请求并收集需重建的注册。
  void _kick_requests(OSDSession *session, std::map<uint64_t, LingerOp *>& lresend);
  // 在普通请求恢复后另行重发长期注册并释放收集时取得的引用。
  void _linger_ops_resend(std::map<uint64_t, LingerOp *>& lresend,
			  std::unique_lock<ceph::shared_mutex>& ul);

  // 负目标使用暂存会话，持读锁遇到新会话则返回 -EAGAIN，交由上层换锁重查。
  int _get_session(int osd, OSDSession **session,
		   ceph::shunique_lock<ceph::shared_mutex>& sul);
  // 归还普通会话的临时引用，暂存会话不走这套计数。
  void put_session(OSDSession *s);
  // 为跨越当前访问范围的会话使用保留引用。
  void get_session(OSDSession *s);
  // 独占全局和会话锁时断开旧连接，按最新地址重连并推进代次。
  void _reopen_session(OSDSession *session);
  // 从活动会话表移除失效会话，待重映射请求转入暂存会话。
  void close_session(OSDSession *session);
  /// mark down and forget all of s's core connections, all of its
  /// connections having reset; s->lock is locked
  // 在会话锁下关闭并清理全部核心连接。
  void _close_core_cons(OSDSession *s);
  /// drop the core connection con of s, for 'why' (see
  /// SessionRoutes::drop_core_con()): mark it down and forget it, and
  /// resend the ops sent on it via the main connection, and those whose
  /// hold ended. The lingers to re-register are added to lresend. Returns
  /// false if con is not (or no longer) one to drop.
  /// rwlock is locked unique, s->lock is locked
  // 丢弃仍有效的指定核心连接，恢复受影响请求并收集需重新注册的操作。
  bool _drop_core_con(OSDSession *s,
                      const ConnectionRef& con,
                      osdc::core_route::drop_why_t why,
                      std::map<uint64_t, LingerOp *>& lresend);
  /// choose the connection to send op on, and account for op as in flight
  /// on it; or hold op, if its PG holds its new ops to switch connections
  /// (see core_route::pg_route_t::holding). Returns the connection, or
  /// null if op is held. rwlock is locked, op->session->lock is locked
  // 持全局锁和会话锁选择连接，切换期间返回空连接并保留请求。
  ConnectionRef _op_route_or_hold(Op *op);
  /// op is not sent (any more): stop accounting for it as in flight or
  /// held; op->session->lock is locked
  // 从当前核心路由移除在途或等待记录，供重新选路。
  void _op_retire(Op *op);
  /// op is being canceled: if it was sent, keep its PG's route busy until
  /// the OSD answers it (see SessionRoutes::retire_canceled_op()). Call
  /// before _finish_op(); op->session->lock is locked
  // 取消已发请求时先保留待答记录，避免过早切换 PG 的连接。
  void _op_retire_canceled(Op *op);
  /// a reply for a tid no longer in s->ops arrived: if it answers a
  /// canceled op, that op is no longer awaited. s->lock is locked
  // 会话索引中已无此事务时仍可清除取消待答记录，不再触发用户完成。
  void _op_answered_late(OSDSession *s, ceph_tid_t tid);
  /// count and log the canceled ops of s no longer awaited
  void _note_forgotten(OSDSession *s,
                       const osdc::core_route::forgotten_t& forgotten);
  /// a hold of s ended: count it, and send its held ops in tid order.
  /// rwlock is locked, s->lock is locked
  // 等待结束后按事务号重发未暂停项，等待超时时仍使用原连接。
  void _send_held_ops(OSDSession *s, const osdc::core_route::hold_end_t& ended);
  /// end the holds that drained (SessionRoutes::release_drained_holds()).
  /// rwlock is locked, s->lock is locked
  // 已持会话锁时释放旧请求已排空的等待队列。
  void _release_drained_holds(OSDSession *s);
  /// as _release_drained_holds(), taking the locks only if needed; no
  /// lock is held, and the caller holds a reference to s
  // 回复处理释放原锁后凭会话引用重新检查可恢复的队列。
  void release_drained_holds(OSDSession *s);
  /// the timer event ending a hold that did not drain in time
  // 定时器按等待轮次解除超时的切换，区分同一分片的后续等待。
  void core_switch_hold_expired(int osd, spg_t pgid, uint64_t hold_seq);
  /// con (of an OSD) connected: if it is a core connection, its core may
  /// now be routed to. No lock is held
  // 连接建立后核对所属核心，允许路由使用该连接。
  void handle_core_con_connect(Connection *con);
  /// objecter_use_osd_core_hints is off: close the core connections of s
  /// that nothing uses any more (forgetting the hints to their cores). One
  /// with a notify registered on it is kept for now. An otherwise unused
  /// one on which watches were registered is kept, and its core added to
  /// 'rewatch': they are to be registered
  /// again (_reregister_off_cores()), after which it is closed.
  /// rwlock is locked, s->lock is locked
  // 停用核心路由后回收空闲连接，仍有注册依赖时先保留。
  void _close_unused_core_cons(
    OSDSession *s,
    const std::vector<std::pair<osdc::core_route::core_id_t, ConnectionRef>>& unused,
    std::vector<std::pair<int, uint32_t>>& rewatch);
  /// register again the watches registered on the core connections
  /// (osd, core) of 'rewatch', on their PGs' current routes
  // 将旧核心连接上的观察注册迁到当前路由。
  void _reregister_off_cores(
    const std::vector<std::pair<int, uint32_t>>& rewatch,
    std::unique_lock<ceph::shared_mutex>& wl);
  /// add to lresend the linger ops of s (only the watches, if
  /// 'watches_only') registered on the core connection of 'core' (which
  /// goes away, or is no longer used). s->lock is locked
  // 按注册实际使用的核心筛选，可限定为观察操作。
  void _lingers_registered_on(OSDSession *s, uint32_t core,
                              std::map<uint64_t, LingerOp *>& lresend,
                              bool watches_only = false);
  /// give up on the core connections (osd, connection, why) found by
  /// tick(): carrying laggy ops but not answering a keepalive in time, or
  /// not connected in time (their hosts then blocked: see
  /// core_host_blocks). Their ops are resent
  // 放弃建连或保活超时的核心连接并恢复其请求。
  void _give_up_core_cons(
    const std::vector<std::tuple<int, ConnectionRef,
                                 osdc::core_route::drop_why_t>>& cons,
    std::unique_lock<ceph::shared_mutex>& wl);
  /// note the core hinted for pgid in an op reply from s, and connect to
  /// that core if not yet connected. s->lock is locked
  // 记录回复为该分片提供的核心提示，必要时启动建连。
  void _session_apply_core_hint(OSDSession *s,
                                const spg_t& pgid,
                                const osd_core_hint_t& hint);

  // 解析一页枚举结果，依进度继续查询或交付最终通知。
  void _nlist_reply(NListContext *list_context, int r, Context *final_finish,
		   epoch_t reply_epoch);

  // 合并迁移中从两个池读取的对象条目。
  void combine_result_lists(NListContext *list_context);

  // 监视器重连后重新提交尚未结束的池和统计请求。
  void resend_mon_ops();

  /**
   * handle a budget for in-flight ops
   * budget is taken whenever an op goes into the ops std::map
   * and returned whenever an op is removed from the std::map
   * If throttle_op needs to throttle it will unlock client_lock.
   */
  // 按写入负载、读区间或属性长度估算整条请求的字节预算。
  int calc_op_budget(const boost::container::small_vector_base<OSDOp>& ops);
  // 额度不足时释放全局锁等待，并恢复进入时的读写锁模式。
  void _throttle_op(Op *op, ceph::shunique_lock<ceph::shared_mutex>& sul,
		    int op_size = 0);
  // 为请求同时取得字节和数量两类额度。
  int _take_op_budget(Op *op, ceph::shunique_lock<ceph::shared_mutex>& sul) {
    // 等待路径可能释放再取得锁，必须传入当前持有的全局锁。
    ceph_assert(sul && sul.mutex() == &rwlock);
    // 先累计所有子操作的预算，再按整条请求占一个名额。
    int op_budget = calc_op_budget(op->ops);
    // 开启平衡限流才会因额度不足等待。
    if (keep_balanced_budget) {
      _throttle_op(op, sul, op_budget);
    } else { // update take_linger_budget to match this!
      // 非阻塞记账仍须同时扣取两类额度。
      op_throttle_bytes.take(op_budget);
      op_throttle_ops.take(1);
    }
    // 保存实际扣取量，完成时无需重新估算。
    op->budget = op_budget;
    return op_budget;
  }
  // 长期注册另有预算获取入口。
  int take_linger_budget(LingerOp *info);
  // 对称归还一次请求占用的两类额度。
  void put_op_budget_bytes(int op_budget) {
    // 负数代表尚未取得或已经归还，不能重复退还。
    ceph_assert(op_budget >= 0);
    op_throttle_bytes.put(op_budget);
    // 即使字节预算为零，仍需释放一个请求名额。
    op_throttle_ops.put(1);
  }
  // 枚举结束时统一释放跨页预算。
  void put_nlist_context_budget(NListContext *list_context);
  // 限制在途请求估算的总字节量。
  Throttle op_throttle_bytes{cct, "objecter_bytes",
			     static_cast<int64_t>(
			       cct->_conf->objecter_inflight_op_bytes)};
  // 另按请求条数限制并发量。
  Throttle op_throttle_ops{cct, "objecter_ops",
			   static_cast<int64_t>(
			     cct->_conf->objecter_inflight_ops)};
 public:
  /// @param admin_socket_name Optional name for the admin socket command.
  ///        If empty (default), registers as "objecter_requests".
  ///        If non-empty, registers as "objecter_requests.<name>".
  // 绑定消息系统、监视器客户端及异步执行上下文。
  Objecter(CephContext *cct, Messenger *m, MonClient *mc,
	   boost::asio::io_context& service,
	   std::string_view admin_socket_name = {});
  // 销毁客户端侧的请求管理对象。
  ~Objecter() override;

  // 注册配置观察者并更新本地放置位置，初始化完成后才允许提交。
  void init();
  // 可从已有映射启动，否则等待后续映射。
  void start(const OSDMap *o = nullptr);
  // 停止周期工作并关闭会话，阻止迟到回复继续处理。
  void shutdown();

  // These two templates replace osdmap_(get)|(put)_read. Simply wrap
  // whatever functionality you want to use the OSDMap in a lambda like:
  //
  // with_osdmap([](const OSDMap& o) { o.do_stuff(); });
  //
  // or
  //
  // auto t = with_osdmap([&](const OSDMap& o) { return o.lookup_stuff(x); });
  //
  // Do not call into something that will try to lock the OSDMap from
  // here or you will have great woe and misery.

  // 在稳定的映射视图下同步调用读取逻辑。
  template<typename Callback, typename...Args>
  decltype(auto) with_osdmap(Callback&& cb, Args&&... args) const {
    // 回调在共享锁内执行，不能重入需要再次取得同一把锁的路径。
    std::shared_lock l(rwlock);
    return std::forward<Callback>(cb)(*osdmap, std::forward<Args>(args)...);
  }


  /**
   * Tell the objecter to throttle outgoing ops according to its
   * budget (in _conf). If you do this, ops can block, in
   * which case it will unlock client_lock and sleep until
   * incoming messages reduce the used budget low enough for
   * the ops to continue going; then it will lock client_lock again.
   */
  // 允许额度不足的提交等待在途操作释放预算。
  void set_balanced_budget() { keep_balanced_budget = true; }
  // 恢复直接记账的提交方式。
  void unset_balanced_budget() { keep_balanced_budget = false; }

  // 让适用的写请求遵守池及集群满标志。
  void set_honor_pool_full() { honor_pool_full = true; }
  // 跳过客户端满状态限制，组包时附带强制标志。
  void unset_honor_pool_full() { honor_pool_full = false; }

  // 允许寻址使用池迁移信息。
  void set_honor_pool_migration() { honor_pool_migration = true; }
  // 关闭客户端对池迁移策略的遵循。
  void unset_honor_pool_migration() { honor_pool_migration = false; }

  // 扫描时摘下需重发的事务，即使路由未变，跳过中间映射或受满状态影响也可能需要重发。
  void _scan_requests(
    OSDSession *s,
    bool skipped_map,
    bool cluster_full,
    std::map<int64_t, bool> *pool_full_map,
    std::map<ceph_tid_t, Op*>& need_resend,
    std::list<LingerOp*>& need_resend_linger,
    std::map<ceph_tid_t, CommandOp*>& need_resend_command,
    ceph::shunique_lock<ceph::shared_mutex>& sul);

  // 根据池、定位键和命名空间求对象哈希位置。
  int64_t get_object_hash_position(int64_t pool, const std::string& key,
				   const std::string& ns);
  // 返回按池的 PG 布局折算后的位置。
  int64_t get_object_pg_hash_position(int64_t pool, const std::string& key,
				      const std::string& ns);

  // messages
 public:
  // 普通消息分发入口接收映射、退避和监视器回复等消息。
  Dispatcher::dispatch_result_t ms_dispatch2(const MessageRef &m) override;

  // 声明支持快速分发，具体消息类型仍需逐条过滤。
  bool ms_can_fast_dispatch_any() const override {
    return true;
  }
  // 只有对象回复和观察通知可走快速路径。
  bool ms_can_fast_dispatch(const Message *m) const override {
    switch (m->get_type()) {
    case CEPH_MSG_OSD_OPREPLY:
    case CEPH_MSG_WATCH_NOTIFY:
      return true;
    // 其他类型留给普通分发器。
    default:
      return false;
    }
  }
  // 根据配置直接处理或投递到所属会话的串行执行器。
  void ms_fast_dispatch2(const MessageRef& m) override;

  // 正常回复与迟到回复都可能排空旧核心路由，处理后需视情况释放等待队列。
  void handle_osd_op_reply(cref_t<MOSDOpReply> m);
  // 先核对连接归属和事务号，正常路径仅在回复尝试号非负时校验它是否等于 attempts 减一。
  // 迁移重定向在全局写锁下按事务号重提受影响的请求，强制指定 OSD 的直读则转入 -EAGAIN 分支。
  void _handle_osd_op_reply(cref_t<MOSDOpReply> m);
  // 阻塞时登记范围并确认，解除时重试落在该范围内的请求。
  void handle_osd_backoff(cref_t<MOSDBackoff> m);
  // 根据注册标识把通知交给对应长期操作。
  void handle_watch_notify(cref_t<MWatchNotify> m);
  // 换图后按事务号顺序处理待重发请求，沿用原号的普通请求仍需目标可用且未暂停。
  void handle_osd_map(class MOSDMap *m);
  // 同步等待本地映射达到所需版本。
  void wait_for_osd_map(epoch_t e=0);

  // 异步等待首份非零版本映射。
  template<typename CompletionToken>
  auto wait_for_osd_map(CompletionToken&& token) {
    // 在通知完成前保持服务执行器有待处理工作。
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	service.get_executor()));
    return boost::asio::async_initiate<decltype(consigned), void()>(
      [this](auto handler) {
	// 独占锁覆盖检查与登记，防止映射在两步之间到达而漏唤醒。
	std::unique_lock l(rwlock);
	// 已有映射时先解锁，再异步投递成功通知。
	if (osdmap->get_epoch()) {
	  l.unlock();
	  boost::asio::post(service.get_executor(), std::move(handler));
	} else {
	  // 等待期间保留调用方关联的执行器。
	  auto e = boost::asio::get_associated_executor(
	    handler, service.get_executor());
	  // 零号队列用于等待首份可用映射。
	  waiting_for_map[0].emplace_back(
	    boost::asio::bind_executor(
	      e, [c = std::move(handler)]
	      (boost::system::error_code) mutable {
		// 将带错误参数的内部通知适配为无参数完成。
		boost::asio::dispatch(std::move(c));
	      }),
	    boost::system::error_code{});
	  l.unlock();
	}
      }, consigned);
  }


  /**
   * Get std::list of entities blocklisted since this was last called,
   * and reset the std::list.
   *
   * Uses a std::set because typical use case is to compare some
   * other std::list of clients to see which overlap with the blocklisted
   * addrs.
   *
   */
  // 取出并清空上次消费以来积累的封禁地址。
  void consume_blocklist_events(std::set<entity_addr_t> *events);

  // 在本地池快照信息中按名称找编号。
  int pool_snap_by_name(int64_t poolid,
			const char *snap_name,
			snapid_t *snap) const;
  // 按池和快照编号读取快照元数据。
  int pool_snap_get_info(int64_t poolid, snapid_t snap,
			 pool_snap_info_t *info) const;
  // 列出指定池当前记录的快照编号。
  int pool_snap_list(int64_t poolid, std::vector<uint64_t> *snaps);
private:

  // 从增量映射提取新增封禁地址。
  void emit_blocklist_events(const OSDMap::Incremental &inc);
  // 收到完整映射时通过前后差异识别封禁事件。
  void emit_blocklist_events(const OSDMap &old_osd_map,
                             const OSDMap &new_osd_map);

  // low-level
  // 同版本的 EC 直读可复用预选目标，换独占锁期间若映射更新则重算并放弃旧会话引用。
  // 暂停或无目标仍要登记事务并绑定超时，放开会话锁后回复线程就可能释放 Op。
  void _op_submit(Op *op, ceph::shunique_lock<ceph::shared_mutex>& lc,
		  ceph_tid_t *ptid);
  // 允许重试的 -EAGAIN 会使回复路径清除直读策略并换号重提，此处重绑超时而不延长截止时间。
  void _maybe_arm_op_timeout(Op *op);
  // 为拆分读的父请求保留可查找和取消的事务号。
  void add_op_to_splitop_session(Op *op);
  // 领取预算并确定超时，含修改或缓存操作时先清除副本策略，再判断是否拆分。
  void _op_submit_with_budget(Op *op,
			      ceph::shunique_lock<ceph::shared_mutex>& lc,
			      ceph_tid_t *ptid,
			      int *ctx_budget = NULL);
  // public interface
public:
  // 投递前增持父请求引用，汇总为 -EAGAIN 时撤下父事务并沿用原号重提，跳过再次拆分。
  void op_post_split_op_complete(Op* op, boost::system::error_code ec, int rc);
  // 提交后由 Objecter 管理请求，初次算出池 EIO 时可在回填事务号前就通知失败并释放请求。
  void op_submit(Op *op, ceph_tid_t *ptid = NULL, int *ctx_budget = NULL);
  // 按在途计数、长期注册以及两类统计请求判断是否仍有活动。
  bool is_active() {
    // 共享锁稳定各登记表，避免与添加或取消交错。
    std::shared_lock l(rwlock);
    return !((!inflight_ops) && linger_ops.empty() &&
	     poolstat_ops.empty() && statfs_ops.empty());
  }

  /**
   * Output in-flight requests
   */
  void _dump_active(OSDSession *s);
  void _dump_active();
  void dump_active();
  void dump_requests(ceph::Formatter *fmt);
  void _dump_ops(const OSDSession *s, ceph::Formatter *fmt);
  void dump_ops(ceph::Formatter *fmt);
  void _dump_linger_ops(const OSDSession *s, ceph::Formatter *fmt);
  void dump_linger_ops(ceph::Formatter *fmt);
  void _dump_command_ops(const OSDSession *s, ceph::Formatter *fmt);
  void dump_command_ops(ceph::Formatter *fmt);
  void dump_pool_ops(ceph::Formatter *fmt) const;
  void dump_pool_stat_ops(ceph::Formatter *fmt) const;
  void dump_statfs_ops(ceph::Formatter *fmt) const;

  // 读取将随请求消息发送的客户端代次。
  int get_client_incarnation() const { return client_inc; }
  // 后续组包采用更新后的客户端代次。
  void set_client_incarnation(int inc) { client_inc = inc; }

  // 预查当前映射是否已到目标版本，放锁后等待路径仍需复核。
  bool have_map(epoch_t epoch);

  // 将监视器的版本查询转换为本地映射追赶等待。
  struct CB_Objecter_GetVersion {
    // 原客户端负责重新查询或登记等待者。
    Objecter *objecter;
    // 同一个完成处理器随重试转移。
    OpCompletion fin;

    // 把最终通知移入查询回调，避免等待最新版本时提前完成。
    CB_Objecter_GetVersion(Objecter *o, OpCompletion c)
      : objecter(o), fin(std::move(c)) {}
    // 区分临时不可用、最终错误和可用版本区间。
    void operator()(boost::system::error_code ec, version_t newest,
		    version_t oldest) {
      // 暂时不可用时移交整个回调，保留原完成处理器。
      if (ec == boost::system::errc::resource_unavailable_try_again) {
	// try again as instructed
	objecter->_wait_for_latest_osdmap(std::move(*this));
      // 其他查询错误异步交付，不再等待映射。
      } else if (ec) {
	boost::asio::post(objecter->service.get_executor(),
			  boost::asio::append(std::move(fin), ec));
      } else {
	// 独占锁保护版本复查与等待登记。
	auto l = std::unique_lock(objecter->rwlock);
	// 同时转交锁和通知，由下一层决定解锁时机。
	objecter->_get_latest_version(oldest, newest, std::move(fin),
				      std::move(l));
      }
    }
  };

  // 请求版本已满足时直接投递，否则先查询监视器最新版本。
  template<typename CompletionToken>
  auto wait_for_map(epoch_t epoch, CompletionToken&& token) {
    // 让工作守卫覆盖查询和后续映射等待。
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	service.get_executor()));
    return boost::asio::async_initiate<decltype(consigned), OpSignature>(
      [epoch, this](auto handler) {
	// 此处只作快速判断，落后时以版本查询结果继续。
	if (osdmap->get_epoch() >= epoch) {
          boost::asio::post(service.get_executor(),
                            boost::asio::append(
			      std::move(handler),
			      boost::system::error_code{}));
	} else {
	  // 将完成权交给版本回调，查询返回后再比较本地进度。
	  monc->get_version(
	    "osdmap",
	    CB_Objecter_GetVersion(this, std::move(handler)));
	}
      }, consigned);
  }
  // 按目标版本保存等待者和待返回状态，并请求新映射。
  void _wait_for_new_map(OpCompletion, epoch_t epoch,
			 boost::system::error_code = {});

private:
  // 临时失败时使用原回调重新查询版本。
  void _wait_for_latest_osdmap(CB_Objecter_GetVersion&& c) {
    monc->get_version("osdmap", std::move(c));
  }

public:

  // 先问监视器当前最新版本，再等待客户端追上。
  template<typename CompletionToken>
  auto wait_for_latest_osdmap(CompletionToken&& token) {
    // 将执行器工作守卫绑定到整个异步操作。
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	service.get_executor()));
    boost::asio::async_initiate<decltype(consigned), OpSignature>(
      [this](auto handler) {
	// 查询返回后由版本回调负责重试或登记等待。
	monc->get_version("osdmap",
			  CB_Objecter_GetVersion(
			    this,
			    std::move(handler)));
      }, consigned);
  }

  // 将类型擦除的完成对象包装成可转移的回调。
  auto wait_for_latest_osdmap(boost::asio::any_completion_handler<OpSignature> c) {
    wait_for_latest_osdmap([c = std::move(c)](boost::system::error_code e) mutable {
      // 把最终状态交给原处理器关联的执行器。
      boost::asio::dispatch(boost::asio::append(std::move(c), e));
    });
  }

  // 已知版本范围时省去监视器查询。
  template<typename CompletionToken>
  auto get_latest_version(epoch_t oldest, epoch_t newest,
			  CompletionToken&& token) {
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	service.get_executor()));
    return boost::asio::async_initiate<decltype(consigned), OpSignature>(
      [oldest, newest, this](auto handler) {
	// 独占全局锁后将版本检查和可能的排队交给同一实现。
	std::unique_lock wl(rwlock);
	_get_latest_version(oldest, newest,
			    std::move(handler), std::move(wl));
      }, consigned);
  }

  // 已追上最新版本则解锁后通知，否则按最新版本登记等待。
  void _get_latest_version(epoch_t oldest, epoch_t neweset,
			   OpCompletion fin,
			   std::unique_lock<ceph::shared_mutex>&& ul);

  /** Get the current set of global op flags */
  // 读取后续请求将叠加的全局标志。
  int get_global_op_flags() const { return global_op_flags; }
  /** Add a flag to the global op flags, not really atomic operation */
  // 原子置位时保留其他已设置的策略。
  void add_global_op_flags(int flag) {
    global_op_flags.fetch_or(flag);
  }
  /** Clear the passed flags from the global op flag set */
  // 只清除掩码命中的全局标志。
  void clear_global_op_flag(int flags) {
    global_op_flags.fetch_and(~flags);
  }

  // 取得副本读拆分的字节门槛。
  uint64_t get_min_split_replica_read_size() {
    return min_split_replica_read_size;
  }

  /// cancel an in-progress request with the given return code
private:
  // 会话内查不到事务返回 -ENOENT，拆分父请求则放锁后逐个取消子事务，由子读汇总触发父请求收尾。
  int op_cancel(OSDSession *s, ceph_tid_t tid, int r,
		boost::system::error_code ec);
  // 依次查活动、无目标和拆分会话，改取会话写锁后若事务已移走就从头查找。
  int _op_cancel(ceph_tid_t tid, int r);

  // 合并调用方、全局及读专用策略。
  int get_read_flags(int flags) {
    // 附加读标志的原子读取只取位值，不依赖其他状态同步。
    int ret = flags | global_op_flags |
              extra_read_flags.load(std::memory_order_relaxed) |
              CEPH_OSD_FLAG_READ;

    // If the op is rwordered or a PG op, strip out the balanced and localized
    // flags since those ops must be handled by the primary OSD.
    // 调用方要求读写有序或执行 PG 操作时禁用两种副本选择策略。
    if (flags & (CEPH_OSD_FLAG_RWORDERED | CEPH_OSD_FLAG_PGOP)) {
      ret &= ~(CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS);
    }
    return ret;
  }

public:
  // 取消普通请求时在会话锁内先分发完成再摘表，已发出的请求仍可能收到迟到回复。
  int op_cancel(ceph_tid_t tid, int r);
  // 按子系统编号批量取消所属请求。
  void subsystem_cancel(uint64_t subsystem, boost::system::error_code e);
  // 取消一组事务，适用于跟踪多个派生请求的调用方。
  int op_cancel(const std::vector<ceph_tid_t>& tidls, int r);

  /**
   * Any write op which is in progress at the start of this call shall no
   * longer be in progress when this call ends.  Operations started after the
   * start of this call may still be in progress when this call ends.
   *
   * @return the latest possible epoch in which a cancelled op could have
   *         existed, or -1 if nothing was cancelled.
   */
  // 可限定目标池，返回取消时的映射版本，无匹配时返回负一哨兵。
  epoch_t op_cancel_writes(int r, int64_t pool=-1);

  // commands
  // 构造按 OSD 编号寻址的命令并提交。
  void osd_command_(int osd, std::vector<std::string>&& cmd,
		   ceph::buffer::list&& inbl, ceph_tid_t *ptid,
		   decltype(CommandOp::onfinish)&& onfinish) {
    // 负编号用于其他寻址模式，这里必须指定有效目标。
    ceph_assert(osd >= 0);
    // 移交参数、输入链和唯一完成通知。
    auto c = new CommandOp(
      osd,
      std::move(cmd),
      std::move(inbl),
      std::move(onfinish));
    // 进入命令登记路径并可回填事务号。
    submit_command(c, ptid);
  }
  // 将完成令牌适配为固定 OSD 命令回调。
  template<typename CompletionToken>
  auto osd_command(int osd, std::vector<std::string>&& cmd,
		   ceph::buffer::list&& inbl, ceph_tid_t *ptid,
		   CompletionToken&& token) {
    // 异步生命周期覆盖命令提交与回复等待。
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	service.get_executor()));
    // 按值持有输入，延迟启动时仍可安全移交参数。
    return boost::asio::async_initiate<decltype(consigned), CommandOp::OpSig>(
      [osd, cmd = std::move(cmd), inbl = std::move(inbl), ptid, this]
      (auto handler) mutable {
	osd_command_(osd, std::move(cmd), std::move(inbl), ptid,
		     std::move(handler));
      }, consigned);
  }

  // 按 PG 寻址的命令在提交时再决定目标 OSD。
  void pg_command_(pg_t pgid, std::vector<std::string>&& cmd,
		   ceph::buffer::list&& inbl, ceph_tid_t *ptid,
		   decltype(CommandOp::onfinish)&& onfinish) {
    // 保留 PG 编号，换图时可重新选取主节点。
    auto *c = new CommandOp(
      pgid,
      std::move(cmd),
      std::move(inbl),
      std::move(onfinish));
    // 使用与固定目标命令共用的登记路径。
    submit_command(c, ptid);
  }

  // 将异步令牌绑定到随 PG 迁移的命令。
  template<typename CompletionToken>
  auto pg_command(pg_t pgid, std::vector<std::string>&& cmd,
		  ceph::buffer::list&& inbl, ceph_tid_t *ptid,
		  CompletionToken&& token) {
    // 让执行器在等待命令回复期间保持工作状态。
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(service.get_executor()));
    return async_initiate<decltype(consigned), CommandOp::OpSig> (
      [pgid, cmd = std::move(cmd), inbl = std::move(inbl), ptid, this]
      (auto handler) mutable {
	// 启动时一次性移交捕获的参数和回调。
	pg_command_(pgid, std::move(cmd), std::move(inbl), ptid,
		    std::move(handler));
      }, consigned);
  }

  // mid-level helpers
  // 从复合操作构造写请求，暂不分配事务号。
  Op *prepare_mutate_op(
    const object_t& oid, const object_locator_t& oloc,
    ObjectOperation& op, const SnapContext& snapc,
    ceph::real_time mtime, int flags,
    Context *oncommit, version_t *objver = NULL,
    osd_reqid_t reqid = osd_reqid_t(),
    ZTracer::Trace *parent_trace = nullptr,
    const jspan_context *otel_trace = nullptr) {
    // 接管指令并合入全局写策略，整体结果由传统完成对象接收。
    Op *o = new Op(oid, oloc, std::move(op.ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver,
		   nullptr, nullptr, otel_trace);
    // 保留消息优先级、修改时间和写快照上下文，重发仍需使用。
    o->priority = op.priority;
    o->mtime = mtime;
    o->snapc = snapc;
    // 四个结果向量与指令一同转移，保证逐项解码仍能找到原接收者。
    o->out_rval.swap(op.out_rval);
    o->out_bl.swap(op.out_bl);
    o->out_handler.swap(op.out_handler);
    o->out_ec.swap(op.out_ec);
    // 有显式请求标识时，后续组包将透传给 OSD。
    o->reqid = reqid;
    // 输出绑定转移完毕后才重置构造器。
    op.clear();
    return o;
  }
  // 提交复合写并返回可用于跟踪的事务号。
  ceph_tid_t mutate(
    const object_t& oid, const object_locator_t& oloc,
    ObjectOperation& op, const SnapContext& snapc,
    ceph::real_time mtime, int flags,
    Context *oncommit, version_t *objver = NULL,
    osd_reqid_t reqid = osd_reqid_t()) {
    // 准备阶段保存提交回调和对象版本输出。
    Op *o = prepare_mutate_op(oid, oloc, op, snapc, mtime, flags,
			      oncommit, objver, reqid);
    ceph_tid_t tid;
    // 由完成回调报告写入结果，提交期间就可能收到本地错误。
    op_submit(o, &tid);
    return tid;
  }

  // 用异步完成处理器提交带子系统标记的复合写。
  void mutate(const object_t& oid, const object_locator_t& oloc,
	      ObjectOperation&& op, const SnapContext& snapc,
	      ceph::real_time mtime, int flags,
	      Op::OpComp oncommit,
	      version_t *objver = NULL, osd_reqid_t reqid = osd_reqid_t(),
	      ZTracer::Trace *parent_trace = nullptr, uint32_t subsystem = 0) {
    // 将写策略、调用者所属子系统和完成处理器一起保存。
    Op *o = new Op(oid, oloc, std::move(op.ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, std::move(oncommit), objver,
		   nullptr, parent_trace, subsystem);
    // 修改时间和快照上下文随请求保留到重发阶段。
    o->priority = op.priority;
    o->mtime = mtime;
    o->snapc = snapc;
    // 转移子操作结果绑定，不能随临时构造器销毁。
    o->out_bl.swap(op.out_bl);
    o->out_handler.swap(op.out_handler);
    o->out_rval.swap(op.out_rval);
    o->out_ec.swap(op.out_ec);
    // 显式请求标识与客户端本地事务号分别保存。
    o->reqid = reqid;
    op.clear();
    // 不要求返回事务号，最终结果通过异步处理器交付。
    op_submit(o);
  }

  // 准备指定快照上的复合读，整体数据和逐项输出可分别绑定。
  Op *prepare_read_op(
    const object_t& oid, const object_locator_t& oloc,
    ObjectOperation& op,
    snapid_t snapid, ceph::buffer::list *pbl,
    int flags, int flags_mask,
    Context *onack, version_t *objver = NULL,
    int *data_offset = NULL,
    uint64_t features = 0,
    ZTracer::Trace *parent_trace = nullptr) {
    // 在合并默认读策略后应用掩码，使调用方可以禁用副本策略。
    Op *o = new Op(oid, oloc, std::move(op.ops), get_read_flags(flags) & flags_mask, onack, objver,
		   data_offset, parent_trace);
    o->priority = op.priority;
    // 快照决定读取哪个对象版本，整体回复优先使用显式缓冲。
    o->snapid = snapid;
    o->outbl = pbl;
    // 检查的是移出指令后的构造器，不能仅凭原请求有一项就断定会复用缓冲。
    if (!o->outbl && op.size() == 1 && op.out_bl[0] && op.out_bl[0]->length())
	o->outbl = op.out_bl[0];
    // 将各项接收地址和解码器转入在途请求。
    o->out_bl.swap(op.out_bl);
    o->out_handler.swap(op.out_handler);
    o->out_rval.swap(op.out_rval);
    o->out_ec.swap(op.out_ec);
    // 清空构造器不影响已转移的回调。
    op.clear();
    return o;
  }
  // 提交传统复合读，返回事务号供后续跟踪。
  ceph_tid_t read(
    const object_t& oid, const object_locator_t& oloc,
    ObjectOperation& op,
    snapid_t snapid, ceph::buffer::list *pbl, int flags,
    Context *onack, version_t *objver = NULL,
    int *data_offset = NULL,
    uint64_t features = 0,
    int mask = ~0) {
    // 按掩码准备请求并保存消息数据偏移的输出位置。
    Op *o = prepare_read_op(oid, oloc, op, snapid, pbl, flags, mask, onack, objver,
			    data_offset);
    // 非零特性集合才覆盖请求的默认值。
    if (features)
      o->features = features;
    ceph_tid_t tid;
    // 提交后即使目标暂停也可取得已登记的事务号。
    op_submit(o, &tid);
    return tid;
  }

  // 要求普通读避开均衡和本地化副本选择。
  ceph_tid_t read_primary(
    const object_t& oid, const object_locator_t& oloc,
    ObjectOperation& op,
    snapid_t snapid, ceph::buffer::list *pbl, int flags,
    Context *onack, version_t *objver = NULL,
    int *data_offset = NULL,
    uint64_t features = 0) {
    // 在合并全局策略后再屏蔽两位，防止默认设置重新启用它们。
    int mask = ~(CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS);
    return read(oid, oloc, op, snapid, pbl, flags, onack, objver,
                data_offset, features, mask);
  }

  // 以可移动处理器接收复合读完成通知。
  void read(const object_t& oid, const object_locator_t& oloc,
	    ObjectOperation&& op, snapid_t snapid, ceph::buffer::list *pbl,
	    int flags, Op::OpComp onack,
	    version_t *objver = nullptr, int *data_offset = nullptr,
	    uint64_t features = 0, ZTracer::Trace *parent_trace = nullptr,
	    uint64_t subsystem = 0,
	    int mask = ~0) {
    // 先合并读策略再应用掩码，同时保留子系统归属。
    Op *o = new Op(oid, oloc, std::move(op.ops), get_read_flags(flags) & mask,
		   std::move(onack), objver,
		   data_offset, parent_trace, subsystem);
    // 保留指定优先级、读快照和整体接收链。
    o->priority = op.priority;
    o->snapid = snapid;
    o->outbl = pbl;
    // XXX
    // 仅在未指定整体缓冲且移出后的构造器仍满足单项条件时复用子缓冲。
    if (!o->outbl && op.size() == 1 && op.out_bl[0] && op.out_bl[0]->length()) {
      o->outbl = op.out_bl[0];
    }
    // 将各项结果与回调一起转移，后续重试继续使用这些槽。
    o->out_bl.swap(op.out_bl);
    o->out_handler.swap(op.out_handler);
    o->out_rval.swap(op.out_rval);
    o->out_ec.swap(op.out_ec);
    // 零值保留默认协议特性。
    if (features)
      o->features = features;
    op.clear();
    // 异步提交后由完成处理器接收结果。
    op_submit(o);
  }
  // 异步主节点读同样屏蔽默认副本选择。
  void read_primary(const object_t& oid, const object_locator_t& oloc,
	    ObjectOperation&& op, snapid_t snapid, ceph::buffer::list *pbl,
	    int flags, Op::OpComp onack,
	    version_t *objver = nullptr, int *data_offset = nullptr,
	    uint64_t features = 0, ZTracer::Trace *parent_trace = nullptr,
	    uint64_t subsystem = 0) {
    // 保留调用方的其他策略位和子系统信息。
    int mask = ~(CEPH_OSD_FLAG_BALANCE_READS | CEPH_OSD_FLAG_LOCALIZE_READS);
    read(oid, oloc, std::move(op), snapid, pbl, flags, std::move(onack),
         objver, data_offset, features, parent_trace, subsystem, mask);
  }

  // 按给定哈希和池构造 PG 读，无需构造实际对象名。
  Op *prepare_pg_read_op(
    uint32_t hash, object_locator_t oloc,
    ObjectOperation& op, ceph::buffer::list *pbl, int flags,
    Context *onack, epoch_t *reply_epoch,
    int *ctx_budget) {
    // PG 级读取绕过分层覆盖，并由读标志逻辑排除副本策略。
    flags |= CEPH_OSD_FLAG_PGOP | CEPH_OSD_FLAG_IGNORE_OVERLAY;
    Op *o = new Op(object_t(), oloc,
		   std::move(op.ops),
		   get_read_flags(flags),
		   onack, NULL);
    // 明确指定基础 PG，避免以空对象名重新计算。
    o->target.precalc_pgid = true;
    o->target.base_pgid = pg_t(hash, oloc.pool);
    o->priority = op.priority;
    // 读取对象头视图，整体负载写入外部缓冲。
    o->snapid = CEPH_NOSNAP;
    o->outbl = pbl;
    // 保留 PG 子操作对应的输出和处理器。
    o->out_bl.swap(op.out_bl);
    o->out_handler.swap(op.out_handler);
    o->out_rval.swap(op.out_rval);
    o->out_ec.swap(op.out_ec);
    // 返回 OSD 所用的映射版本，供枚举等调用方跟踪。
    o->reply_epoch = reply_epoch;
    // 提供上下文预算时，每页结束不能单独退还。
    if (ctx_budget) {
      // budget is tracked by listing context
      o->ctx_budgeted = true;
    }
    op.clear();
    return o;
  }
  // 提交 PG 读并将同一个预算地址传给记账路径。
  ceph_tid_t pg_read(
    uint32_t hash, object_locator_t oloc,
    ObjectOperation& op, ceph::buffer::list *pbl, int flags,
    Context *onack, epoch_t *reply_epoch,
    int *ctx_budget) {
    // 先建立预计算 PG 和回复版本输出的关联。
    Op *o = prepare_pg_read_op(hash, oloc, op, pbl, flags,
			       onack, reply_epoch, ctx_budget);
    ceph_tid_t tid;
    // 首次提交可把实际扣取量写回共享预算。
    op_submit(o, &tid, ctx_budget);
    return tid;
  }

  // 给异步 PG 读绑定完成处理器并返回事务号。
  ceph_tid_t pg_read(
    uint32_t hash, object_locator_t oloc,
    ObjectOperation& op, ceph::buffer::list *pbl, int flags,
    Op::OpComp onack, epoch_t *reply_epoch, int *ctx_budget) {
    ceph_tid_t tid;
    // 禁止覆盖层改写调用方指定的 PG 所在池。
    flags |= CEPH_OSD_FLAG_PGOP | CEPH_OSD_FLAG_IGNORE_OVERLAY;
    Op *o = new Op(object_t(), oloc,
		   std::move(op.ops),
		   get_read_flags(flags),
		   std::move(onack), nullptr);
    // 用显式哈希与池编号替代对象名寻址。
    o->target.precalc_pgid = true;
    o->target.base_pgid = pg_t(hash, oloc.pool);
    o->priority = op.priority;
    o->snapid = CEPH_NOSNAP;
    // 同时保留原始整包和各子项的接收位置。
    o->outbl = pbl;
    o->out_bl.swap(op.out_bl);
    o->out_handler.swap(op.out_handler);
    o->out_rval.swap(op.out_rval);
    o->out_ec.swap(op.out_ec);
    // 需要时回填回复版本。
    o->reply_epoch = reply_epoch;
    // 预算指针非空表示由外层管理整组请求额度。
    if (ctx_budget) {
      // budget is tracked by listing context
      o->ctx_budgeted = true;
    }
    // 提交时传入同一预算，避免后续页面重复领取。
    op_submit(o, &tid, ctx_budget);
    op.clear();
    return tid;
  }

  // caller owns a ref
  // 创建长期操作并以强引用交给调用者，后续再选观察或通知。
  auto linger_register(const object_t& oid, const object_locator_t& oloc,
		       int flags)
      -> boost::intrusive_ptr<LingerOp>;
  // 保存观察注册所需的写上下文与首次提交回调。
  ceph_tid_t linger_watch(LingerOp *info,
			  ObjectOperation& op,
			  const SnapContext& snapc, ceph::real_time mtime,
			  ceph::buffer::list& inbl,
			  decltype(info->on_reg_commit)&& oncommit,
			  version_t *objver);
  // 传统观察接口仅接收注册状态。
  ceph_tid_t linger_watch(LingerOp *info,
			  ObjectOperation& op,
			  const SnapContext& snapc, ceph::real_time mtime,
			  ceph::buffer::list& inbl,
			  Context* onfinish,
			  version_t *objver) {
    // 适配器忽略注册返回链，仍保留完成通知。
    return linger_watch(info, op, snapc, mtime, inbl,
			OpContextVert<ceph::buffer::list>(onfinish, nullptr), objver);
  }
  // 发起通知并保留用于关联后续通知事件的注册对象。
  ceph_tid_t linger_notify(LingerOp *info,
			   ObjectOperation& op,
			   snapid_t snap, ceph::buffer::list& inbl,
			   decltype(LingerOp::on_reg_commit)&& onfinish,
			   version_t *objver);
  // 传统通知接口可同时接收回复数据和完成状态。
  ceph_tid_t linger_notify(LingerOp *info,
			   ObjectOperation& op,
			   snapid_t snap, ceph::buffer::list& inbl,
			   ceph::buffer::list *poutbl,
			   Context* onack,
			   version_t *objver) {
    // 由适配器先写回可选负载，再完成原 Context。
    return linger_notify(info, op, snap, inbl,
			 OpContextVert(onack, poutbl),
			 objver);
  }
  // 先报告已记录的错误，否则从最近获确认的心跳发送时刻和最早待处理通知中取较早者计算间隔。
  tl::expected<ceph::timespan,
	       boost::system::error_code> linger_check(LingerOp *info);
  // 持全局独占锁取消注册并释放登记引用。
  void linger_cancel(LingerOp *info);  // releases a reference
  // 已持锁时先摘除会话关联，再删除全局编号和地址索引。
  void _linger_cancel(LingerOp *info);

  // return the LingerOp associated with the given cookie.
  // may return nullptr if the cookie is no longer valid
  // 共享锁下查找有效注册，成功后以强引用延长其生命周期。
  boost::intrusive_ptr<LingerOp> linger_by_cookie(uint64_t cookie);
 private:
  // internal version that expects the caller to hold rwlock
  // 调用方已持全局锁，必须先验证地址仍在集合中才能取引用。
  boost::intrusive_ptr<LingerOp> _linger_by_cookie(uint64_t cookie);
 public:

  // 持有注册和消息引用执行已排队的观察通知。
  void _do_watch_notify(boost::intrusive_ptr<LingerOp> info,
                        cref_t<MWatchNotify> m);

  /**
   * set up initial ops in the op std::vector, and allocate a final op slot.
   *
   * The caller is responsible for filling in the final ops_count ops.
   *
   * @param ops op std::vector
   * @param ops_count number of final ops the caller will fill in
   * @param extra_ops pointer to [array of] initial op[s]
   * @return index of final op (for caller to fill in)
   */
  // 将前置指令排在主操作之前，返回第一个待填槽位。
  int init_ops(boost::container::small_vector_base<OSDOp>& ops, int ops_count,
	       ObjectOperation *extra_ops) {
    int i;
    int extra = 0;

    // 未提供前置操作时主操作从下标零开始。
    if (extra_ops)
      extra = extra_ops->ops.size();

    // 一次为前置指令和调用方要填的尾项分配空间。
    ops.resize(ops_count + extra);

    // 逐项复制协议指令，这条路径不转移前置操作的输出回调。
    for (i=0; i<extra; i++) {
      ops[i] = extra_ops->ops[i];
    }

    // 返回的是下一个可填下标，预留多项时仍指向首项。
    return i;
  }


  // high-level helpers
  // 构造元数据读，整体回复交给属性解码器。
  Op *prepare_stat_op(
    const object_t& oid, const object_locator_t& oloc,
    snapid_t snap, uint64_t *psize, ceph::real_time *pmtime,
    int flags, Context *onfinish, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 前置指令之后只需一个属性查询槽。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_STAT;
    // 解码器借用大小和时间输出，并持有原完成通知。
    C_Stat *fin = new C_Stat(psize, pmtime, onfinish);
    Op *o = new Op(oid, oloc, std::move(ops),
		   get_read_flags(flags), fin, objver);
    // 指定读快照，将整包数据交给解码器自有缓冲。
    o->snapid = snap;
    o->outbl = &fin->bl;
    return o;
  }
  // 提交大小和修改时间查询。
  ceph_tid_t stat(
    const object_t& oid, const object_locator_t& oloc,
    snapid_t snap, uint64_t *psize, ceph::real_time *pmtime,
    int flags, Context *onfinish, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL) {
    // 先准备转交原通知的解码器，再将请求移入提交路径。
    Op *o = prepare_stat_op(oid, oloc, snap, psize, pmtime, flags,
			    onfinish, objver, extra_ops);
    ceph_tid_t tid;
    // 查询结果异步写回，返回值用于定位请求。
    op_submit(o, &tid);
    return tid;
  }

  // 以字节范围构造普通读，支持在前面附加指令。
  Op *prepare_read_op(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t off, uint64_t len, snapid_t snap, ceph::buffer::list *pbl,
    int flags, Context *onfinish, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0,
    ZTracer::Trace *parent_trace = nullptr) {
    osdc_opvec ops;
    // 预留尾项给实际数据读。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_READ;
    // 长度和起点均相对当前对象，不附带截断轮次。
    ops[i].op.extent.offset = off;
    ops[i].op.extent.length = len;
    ops[i].op.extent.truncate_size = 0;
    ops[i].op.extent.truncate_seq = 0;
    // 单项标志与用于路由的整包读标志分开保存。
    ops[i].op.flags = op_flags;
    Op *o = new Op(oid, oloc, std::move(ops), get_read_flags(flags), onfinish, objver,
		   nullptr, parent_trace);
    // 将选定快照与整包接收缓冲绑定。
    o->snapid = snap;
    o->outbl = pbl;
    return o;
  }
  // 按偏移和长度发起一次对象读。
  ceph_tid_t read(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t off, uint64_t len, snapid_t snap, ceph::buffer::list *pbl,
    int flags, Context *onfinish, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0) {
    // 保留前置指令顺序以及读子项自己的标志。
    Op *o = prepare_read_op(oid, oloc, off, len, snap, pbl, flags,
			    onfinish, objver, extra_ops, op_flags);
    ceph_tid_t tid;
    // 返回事务号，字节数据等待回复写入。
    op_submit(o, &tid);
    return tid;
  }

  // 构造指定快照上的范围比较请求。
  Op *prepare_cmpext_op(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t off, ceph::buffer::list &cmp_bl,
    snapid_t snap, int flags, Context *onfinish, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0) {
    osdc_opvec ops;
    // 在前置指令之后执行比较。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_CMPEXT;
    // 比较长度取自输入链，起点为对象内字节偏移。
    ops[i].op.extent.offset = off;
    ops[i].op.extent.length = cmp_bl.length();
    ops[i].op.extent.truncate_size = 0;
    ops[i].op.extent.truncate_seq = 0;
    // 以赋值保留比较输入，调用者的链不会被取空。
    ops[i].indata = cmp_bl;
    ops[i].op.flags = op_flags;
    // 比较按读策略路由，整体结果通过 Context 交付。
    Op *o = new Op(oid, oloc, std::move(ops), get_read_flags(flags), onfinish, objver);
    o->snapid = snap;
    return o;
  }

  // 提交范围比较并允许跟踪事务。
  ceph_tid_t cmpext(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t off, ceph::buffer::list &cmp_bl,
    snapid_t snap, int flags, Context *onfinish, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0) {
    // 将期望内容和快照绑定到同一请求。
    Op *o = prepare_cmpext_op(oid, oloc, off, cmp_bl, snap,
			      flags, onfinish, objver, extra_ops, op_flags);
    ceph_tid_t tid;
    // 不在此处解释不匹配位置，比较结果经回调返回。
    op_submit(o, &tid);
    return tid;
  }

  // 在范围读中附带调用方已知的截断状态。
  ceph_tid_t read_trunc(const object_t& oid, const object_locator_t& oloc,
			uint64_t off, uint64_t len, snapid_t snap,
			ceph::buffer::list *pbl, int flags, uint64_t trunc_size,
			__u32 trunc_seq, Context *onfinish,
			version_t *objver = NULL,
			ObjectOperation *extra_ops = NULL, int op_flags = 0) {
    osdc_opvec ops;
    // 尾项读取指定的对象内字节区间。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_READ;
    ops[i].op.extent.offset = off;
    ops[i].op.extent.length = len;
    // 截断大小与序号成对传递，区分新旧文件长度。
    ops[i].op.extent.truncate_size = trunc_size;
    ops[i].op.extent.truncate_seq = trunc_seq;
    ops[i].op.flags = op_flags;
    // 请求级读策略与单项标志分别作用于路由和读指令。
    Op *o = new Op(oid, oloc, std::move(ops), get_read_flags(flags), onfinish, objver);
    o->snapid = snap;
    o->outbl = pbl;
    ceph_tid_t tid;
    // 回包写入指定缓冲，提交只返回跟踪编号。
    op_submit(o, &tid);
    return tid;
  }
  // 请求指定字节范围的有效区间布局。
  ceph_tid_t mapext(const object_t& oid, const object_locator_t& oloc,
		    uint64_t off, uint64_t len, snapid_t snap, ceph::buffer::list *pbl,
		    int flags, Context *onfinish, version_t *objver = NULL,
		    ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 在前置指令后加入区间映射查询。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_MAPEXT;
    ops[i].op.extent.offset = off;
    ops[i].op.extent.length = len;
    // 此接口不附加截断状态。
    ops[i].op.extent.truncate_size = 0;
    ops[i].op.extent.truncate_seq = 0;
    // 按指定快照读取，编码区间直接交给整包缓冲。
    Op *o = new Op(oid, oloc, std::move(ops), get_read_flags(flags), onfinish, objver);
    o->snapid = snap;
    o->outbl = pbl;
    ceph_tid_t tid;
    // 交由统一读路径定位目标并等待回复。
    op_submit(o, &tid);
    return tid;
  }
  // 读取指定快照上的单一扩展属性。
  ceph_tid_t getxattr(const object_t& oid, const object_locator_t& oloc,
	     const char *name, snapid_t snap, ceph::buffer::list *pbl, int flags,
	     Context *onfinish,
	     version_t *objver = NULL, ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 属性查询占用最后一个操作槽。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_GETXATTR;
    // 查询只携带名称字节，不携带属性值。
    ops[i].op.xattr.name_len = (name ? strlen(name) : 0);
    ops[i].op.xattr.value_len = 0;
    // 空名称指针无需追加数据。
    if (name)
      ops[i].indata.append(name, ops[i].op.xattr.name_len);
    // 按读策略寻址，并用整体缓冲接收值。
    Op *o = new Op(oid, oloc, std::move(ops), get_read_flags(flags), onfinish, objver);
    o->snapid = snap;
    o->outbl = pbl;
    ceph_tid_t tid;
    // 属性实际值要到请求完成后才可读取。
    op_submit(o, &tid);
    return tid;
  }

  // 读取全部扩展属性并解码到调用方的映射。
  ceph_tid_t getxattrs(const object_t& oid, const object_locator_t& oloc,
		       snapid_t snap, std::map<std::string,ceph::buffer::list>& attrset,
		       int flags, Context *onfinish, version_t *objver = NULL,
		       ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 前置操作完成后执行全量属性读取。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_GETXATTRS;
    // 保存外部集合引用，由中间完成对象负责解析。
    C_GetAttrs *fin = new C_GetAttrs(attrset, onfinish);
    Op *o = new Op(oid, oloc, std::move(ops), get_read_flags(flags), fin, objver);
    o->snapid = snap;
    // 回复写入中间对象的缓冲，避免向调用方暴露编码格式。
    o->outbl = &fin->bl;
    ceph_tid_t tid;
    // 提交后由解码回调继续通知原调用者。
    op_submit(o, &tid);
    return tid;
  }

  // 以从零起读且长度为零的约定请求整个对象。
  ceph_tid_t read_full(const object_t& oid, const object_locator_t& oloc,
		       snapid_t snap, ceph::buffer::list *pbl, int flags,
		       Context *onfinish, version_t *objver = NULL,
		       ObjectOperation *extra_ops = NULL) {
    return read(oid, oloc, 0, 0, snap, pbl, flags | global_op_flags |
		CEPH_OSD_FLAG_READ, onfinish, objver, extra_ops);
  }


  // writes
  // 接管已组装的修改指令并统一补充写上下文。
  ceph_tid_t _modify(const object_t& oid, const object_locator_t& oloc,
		     osdc_opvec& ops,
		     ceph::real_time mtime,
		     const SnapContext& snapc, int flags,
		     Context *oncommit,
		     version_t *objver = NULL) {
    // 设置整包写标志，最终结果交给提交回调。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    // 保留写入时间和快照上下文，后续组包使用。
    o->mtime = mtime;
    o->snapc = snapc;
    ceph_tid_t tid;
    // 返回本地事务号，不能据此判断写入已完成。
    op_submit(o, &tid);
    return tid;
  }
  // 为给定对象内范围准备一次写入。
  Op *prepare_write_op(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t off, uint64_t len, const SnapContext& snapc,
    const ceph::buffer::list &bl, ceph::real_time mtime, int flags,
    Context *oncommit, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0,
    ZTracer::Trace *parent_trace = nullptr) {
    osdc_opvec ops;
    // 在可选前置指令之后添加数据写。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_WRITE;
    // 使用调用方指定的字节数，此处不从缓冲重新推导。
    ops[i].op.extent.offset = off;
    ops[i].op.extent.length = len;
    ops[i].op.extent.truncate_size = 0;
    ops[i].op.extent.truncate_seq = 0;
    // 保存负载和单项写标志，不移空外部输入链。
    ops[i].indata = bl;
    ops[i].op.flags = op_flags;
    // aio_write 在这里绑定整条请求的 C_aio_Complete，普通范围写无需注册子项解码器。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, std::move(oncommit), objver,
                   nullptr, parent_trace);
    // 时间和快照上下文在进入异步路径前固定。
    o->mtime = mtime;
    o->snapc = snapc;
    return o;
  }
  // 提交准备好的范围写并返回事务号。
  ceph_tid_t write(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t off, uint64_t len, const SnapContext& snapc,
    const ceph::buffer::list &bl, ceph::real_time mtime, int flags,
    Context *oncommit, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0) {
    // 将范围、负载及快照上下文传入同一写请求。
    Op *o = prepare_write_op(oid, oloc, off, len, snapc, bl, mtime, flags,
			     oncommit, objver, extra_ops, op_flags);
    ceph_tid_t tid;
    // 此后由请求持有提交回调。
    op_submit(o, &tid);
    return tid;
  }
  // 准备追加写，实际末尾位置由服务端决定。
  Op *prepare_append_op(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t len, const SnapContext& snapc,
    const ceph::buffer::list &bl, ceph::real_time mtime, int flags,
    Context *oncommit,
    version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 在前置操作之后保留追加指令的位置。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_APPEND;
    // 偏移字段置零，追加字节数仍由调用方指定。
    ops[i].op.extent.offset = 0;
    ops[i].op.extent.length = len;
    ops[i].op.extent.truncate_size = 0;
    ops[i].op.extent.truncate_seq = 0;
    // 保留待追加的输入链以便重发。
    ops[i].indata = bl;
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    // 按写请求记录修改时间和快照上下文。
    o->mtime = mtime;
    o->snapc = snapc;
    return o;
  }
  // 将追加请求交给统一的写调度路径。
  ceph_tid_t append(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t len, const SnapContext& snapc,
    const ceph::buffer::list &bl, ceph::real_time mtime, int flags,
    Context *oncommit,
    version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL) {
    // 先构造追加指令，保留原始输入链。
    Op *o = prepare_append_op(oid, oloc, len, snapc, bl, mtime, flags,
			      oncommit, objver, extra_ops);
    ceph_tid_t tid;
    // 返回可追踪的事务号，追加结果稍后交付。
    op_submit(o, &tid);
    return tid;
  }
  // 在范围写中同时携带截断轮次和边界。
  ceph_tid_t write_trunc(const object_t& oid, const object_locator_t& oloc,
			 uint64_t off, uint64_t len, const SnapContext& snapc,
			 const ceph::buffer::list &bl, ceph::real_time mtime, int flags,
			 uint64_t trunc_size, __u32 trunc_seq,
			 Context *oncommit,
			 version_t *objver = NULL,
			 ObjectOperation *extra_ops = NULL, int op_flags = 0) {
    osdc_opvec ops;
    // 由前置指令数量决定实际写操作的下标。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_WRITE;
    ops[i].op.extent.offset = off;
    ops[i].op.extent.length = len;
    // 对象截断大小与本次写入长度分别传递。
    ops[i].op.extent.truncate_size = trunc_size;
    ops[i].op.extent.truncate_seq = trunc_seq;
    // 附上本段内容及子操作策略。
    ops[i].indata = bl;
    ops[i].op.flags = op_flags;
    // 在整包写请求中保留快照上下文和提交回调。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    ceph_tid_t tid;
    // 提交给对象路由层，后续可按事务号跟踪。
    op_submit(o, &tid);
    return tid;
  }
  // 准备完整覆盖对象的写请求。
  Op *prepare_write_full_op(
    const object_t& oid, const object_locator_t& oloc,
    const SnapContext& snapc, const ceph::buffer::list &bl,
    ceph::real_time mtime, int flags,
    Context *oncommit, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0) {
    osdc_opvec ops;
    // 前置条件后使用整对象写操作码。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_WRITEFULL;
    // 从零开始，以输入字节数作为覆盖后的长度。
    ops[i].op.extent.offset = 0;
    ops[i].op.extent.length = bl.length();
    ops[i].indata = bl;
    ops[i].op.flags = op_flags;
    // 接管操作序列并保留整体写入状态输出。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    return o;
  }
  // 发起完整覆盖并返回本次事务号。
  ceph_tid_t write_full(
    const object_t& oid, const object_locator_t& oloc,
    const SnapContext& snapc, const ceph::buffer::list &bl,
    ceph::real_time mtime, int flags,
    Context *oncommit, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0) {
    // 组装完整负载和前置条件后再交给提交层。
    Op *o = prepare_write_full_op(oid, oloc, snapc, bl, mtime, flags,
				  oncommit, objver, extra_ops, op_flags);
    ceph_tid_t tid;
    // 写入是否成功由提交回调报告。
    op_submit(o, &tid);
    return tid;
  }
  // 准备从指定偏移开始的重复模式写。
  Op *prepare_writesame_op(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t write_len, uint64_t off,
    const SnapContext& snapc, const ceph::buffer::list &bl,
    ceph::real_time mtime, int flags,
    Context *oncommit, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0) {

    osdc_opvec ops;
    // 前置指令后只需一个模式写槽。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_WRITESAME;
    ops[i].op.writesame.offset = off;
    // 覆盖的总字节数和传输的单份模式长度分别编码。
    ops[i].op.writesame.length = write_len;
    ops[i].op.writesame.data_length = bl.length();
    // 仅保留一份模式负载，重复展开由服务端处理。
    ops[i].indata = bl;
    ops[i].op.flags = op_flags;
    // 用写策略提交时还需要原修改时间和快照序列。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    return o;
  }
  // 发起模式写，接口中总长度位于偏移之前。
  ceph_tid_t writesame(
    const object_t& oid, const object_locator_t& oloc,
    uint64_t write_len, uint64_t off,
    const SnapContext& snapc, const ceph::buffer::list &bl,
    ceph::real_time mtime, int flags,
    Context *oncommit, version_t *objver = NULL,
    ObjectOperation *extra_ops = NULL, int op_flags = 0) {

    // 保持总长度和对象内偏移的参数顺序。
    Op *o = prepare_writesame_op(oid, oloc, write_len, off, snapc, bl,
				 mtime, flags, oncommit, objver,
				 extra_ops, op_flags);

    ceph_tid_t tid;
    // 返回模式写的事务号，完成状态另行通知。
    op_submit(o, &tid);
    return tid;
  }
  // 将对象截断到指定字节数并传递截断轮次。
  ceph_tid_t trunc(const object_t& oid, const object_locator_t& oloc,
		   const SnapContext& snapc, ceph::real_time mtime, int flags,
		   uint64_t trunc_size, __u32 trunc_seq,
		   Context *oncommit, version_t *objver = NULL,
		   ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 在前置检查之后执行截断。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_TRUNCATE;
    // 目标大小同时填入截断操作的位置和截断状态字段。
    ops[i].op.extent.offset = trunc_size;
    ops[i].op.extent.truncate_size = trunc_size;
    ops[i].op.extent.truncate_seq = trunc_seq;
    // 修改对象大小需要写策略和快照上下文。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    ceph_tid_t tid;
    // 截断按普通写请求登记并等待回复。
    op_submit(o, &tid);
    return tid;
  }
  // 发起对象内指定范围的清零写。
  ceph_tid_t zero(const object_t& oid, const object_locator_t& oloc,
		  uint64_t off, uint64_t len, const SnapContext& snapc,
		  ceph::real_time mtime, int flags, Context *oncommit,
	     version_t *objver = NULL, ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 仅保留清零指令，无需构造等长的数据链。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_ZERO;
    // 将对象内起点和清零字节数写入范围字段。
    ops[i].op.extent.offset = off;
    ops[i].op.extent.length = len;
    // 清零也会修改对象，需附带修改时间和写快照上下文。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    ceph_tid_t tid;
    // 提交后由回调接收清零状态。
    op_submit(o, &tid);
    return tid;
  }
  // 从指定快照回滚对象，回滚本身是写操作。
  ceph_tid_t rollback_object(const object_t& oid, const object_locator_t& oloc,
			     const SnapContext& snapc, snapid_t snapid,
			     ceph::real_time mtime, Context *oncommit,
			     version_t *objver = NULL,
			     ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 将回滚置于可选前置条件之后。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_ROLLBACK;
    // 恢复来源由快照编号指定，当前写入仍携带自己的快照上下文。
    ops[i].op.snap.snapid = snapid;
    // 此入口直接使用写标志构造请求，未在这里叠加全局标志。
    Op *o = new Op(oid, oloc, std::move(ops), CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    ceph_tid_t tid;
    // 通过提交路径等待对象回滚结果。
    op_submit(o, &tid);
    return tid;
  }
  // 提交对象创建并分开指定创建条件和请求策略。
  ceph_tid_t create(const object_t& oid, const object_locator_t& oloc,
		    const SnapContext& snapc, ceph::real_time mtime, int global_flags,
		    int create_flags, Context *oncommit,
		    version_t *objver = NULL,
		    ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 在预留尾项中填写创建操作码。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_CREATE;
    // 例如独占创建只约束本子项。
    ops[i].op.flags = create_flags;
    // 整包写标志结合调用方和全局策略。
    Op *o = new Op(oid, oloc, std::move(ops), global_flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    ceph_tid_t tid;
    // 创建冲突等结果通过提交回调上报。
    op_submit(o, &tid);
    return tid;
  }
  // 组装带可选前置条件的对象删除请求。
  Op *prepare_remove_op(
    const object_t& oid, const object_locator_t& oloc,
    const SnapContext& snapc, ceph::real_time mtime, int flags,
    Context *oncommit,
    version_t *objver = NULL, ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 删除整个对象，无需指定字节区间。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_DELETE;
    // 删除仍需写标志、修改时间和快照上下文。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    return o;
  }
  // 提交对象删除并返回跟踪编号。
  ceph_tid_t remove(
    const object_t& oid, const object_locator_t& oloc,
    const SnapContext& snapc, ceph::real_time mtime, int flags,
    Context *oncommit,
    version_t *objver = NULL, ObjectOperation *extra_ops = NULL) {
    // 将条件和删除封装在同一条请求中。
    Op *o = prepare_remove_op(oid, oloc, snapc, mtime, flags,
			      oncommit, objver, extra_ops);
    ceph_tid_t tid;
    // 调用者需通过完成通知判断删除结果。
    op_submit(o, &tid);
    return tid;
  }

  // 设置对象扩展属性并按写请求提交。
  ceph_tid_t setxattr(const object_t& oid, const object_locator_t& oloc,
	      const char *name, const SnapContext& snapc, const ceph::buffer::list &bl,
	      ceph::real_time mtime, int flags,
	      Context *oncommit,
	      version_t *objver = NULL, ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 前置操作之后追加属性设置指令。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_SETXATTR;
    // 名称与值的字节数分别写入协议头。
    ops[i].op.xattr.name_len = (name ? strlen(name) : 0);
    ops[i].op.xattr.value_len = bl.length();
    // 名称存在时先追加不含结束符的名称。
    if (name)
      ops[i].indata.append(name, ops[i].op.xattr.name_len);
    // 属性值紧随名称，允许包含零字节。
    ops[i].indata.append(bl);
    // 属性修改也绑定写快照上下文及对象版本输出。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit,
		   objver);
    o->mtime = mtime;
    o->snapc = snapc;
    ceph_tid_t tid;
    // 由统一提交路径选择会话并登记请求。
    op_submit(o, &tid);
    return tid;
  }
  // 删除指定扩展属性，保留对象本身。
  ceph_tid_t removexattr(const object_t& oid, const object_locator_t& oloc,
	      const char *name, const SnapContext& snapc,
	      ceph::real_time mtime, int flags,
	      Context *oncommit,
	      version_t *objver = NULL, ObjectOperation *extra_ops = NULL) {
    osdc_opvec ops;
    // 属性删除排在所有前置操作之后。
    int i = init_ops(ops, 1, extra_ops);
    ops[i].op.op = CEPH_OSD_OP_RMXATTR;
    // 仅名称有负载，属性值长度固定为零。
    ops[i].op.xattr.name_len = (name ? strlen(name) : 0);
    ops[i].op.xattr.value_len = 0;
    // 有名称时按头部声明的字节数写入。
    if (name)
      ops[i].indata.append(name, ops[i].op.xattr.name_len);
    // 按修改请求保存提交回调与快照信息。
    Op *o = new Op(oid, oloc, std::move(ops), flags | global_op_flags |
		   CEPH_OSD_FLAG_WRITE, oncommit, objver);
    o->mtime = mtime;
    o->snapc = snapc;
    ceph_tid_t tid;
    // 返回事务号供定位尚未完成的删除。
    op_submit(o, &tid);
    return tid;
  }

  // 根据枚举上下文发起下一轮对象列表读取。
  void list_nobjects(NListContext *p, Context *onfinish);
  // 从哈希位置调整枚举进度。
  uint32_t list_nobjects_seek(NListContext *p, uint32_t pos);
  // 从完整对象游标恢复枚举。
  uint32_t list_nobjects_seek(NListContext *list_context, const hobject_t& c);
  // 导出当前枚举位置供稍后续读。
  void list_nobjects_get_cursor(NListContext *list_context, hobject_t *c);

  // 返回对象遍历的起始边界。
  hobject_t enumerate_objects_begin();
  // 返回表示遍历结束的上界。
  hobject_t enumerate_objects_end();

  // 枚举上下文跨请求保存类型化结果和进度。
  template<typename T>
  friend struct EnumerationContext;
  // 单页回复适配器负责交还枚举上下文所有权。
  template<typename T>
  friend struct CB_EnumerateReply;
  // 在给定边界内枚举，完成时返回条目向量和下次起点。
  template<typename T>
  void enumerate_objects(
    int64_t pool_id,
    std::string_view ns,
    hobject_t start,
    hobject_t end,
    const uint32_t max,
    const ceph::buffer::list& filter_bl,
    fu2::unique_function<void(boost::system::error_code,
			      std::vector<T>,
			      hobject_t) &&> on_finish);
  // 将独占上下文交给从当前起点发出的请求。
  template<typename T>
  void _issue_enumerate(hobject_t start,
			std::unique_ptr<EnumerationContext<T>>);
  // 消费本页负载和上下文，决定续读还是交付结果。
  template<typename T>
  void _enumerate_reply(
    ceph::buffer::list&& bl,
    boost::system::error_code ec,
    std::unique_ptr<EnumerationContext<T>>&& ectx);

  // -------------------------
  // pool ops
private:
  // 为监视器池操作分配编号并建立超时跟踪。
  void pool_op_submit(PoolOp *op);
  // 使用已有事务号发出或重发池请求。
  void _pool_op_submit(PoolOp *op);
  // 摘除池操作并取消尚未触发的超时事件，最后销毁请求。
  void _finish_pool_op(PoolOp *op, int r);
  // 名称解析为编号后共用同一删除路径。
  void _do_delete_pool(int64_t pool,
		       decltype(PoolOp::onfinish)&& onfinish);

public:
  // 按名称向监视器申请创建池快照。
  void create_pool_snap(int64_t pool, std::string_view snapName,
			decltype(PoolOp::onfinish)&& onfinish);
  // 传统创建接口只接收完成状态，忽略回复链。
  void create_pool_snap(int64_t pool, std::string_view snapName,
			Context* c) {
    create_pool_snap(pool, snapName,
		     OpContextVert<ceph::buffer::list>(c, nullptr));
  }
  // 分配自管理快照并将新编号作为结果交付。
  void allocate_selfmanaged_snap(int64_t pool,
				 boost::asio::any_completion_handler<
				 void(boost::system::error_code,
				      snapid_t)> onfinish);
  // 适配器先写回快照编号，再发出传统完成通知。
  void allocate_selfmanaged_snap(int64_t pool, snapid_t* psnapid,
				 Context* c) {
    allocate_selfmanaged_snap(pool,
			      OpContextVert(c, psnapid));
  }
  // 按名称请求删除池快照。
  void delete_pool_snap(int64_t pool, std::string_view snapName,
			decltype(PoolOp::onfinish)&& onfinish);
  // 将删除结果转回只接收状态的 Context。
  void delete_pool_snap(int64_t pool, std::string_view snapName,
			Context* c) {
    delete_pool_snap(pool, snapName,
		     OpContextVert<ceph::buffer::list>(c, nullptr));
  }

  // 通过快照编号删除自管理快照。
  void delete_selfmanaged_snap(int64_t pool, snapid_t snap,
			       decltype(PoolOp::onfinish)&& onfinish);
  // 传统接口无需接收删除操作的回复负载。
  void delete_selfmanaged_snap(int64_t pool, snapid_t snap,
			       Context* c) {
    delete_selfmanaged_snap(pool, snap,
			    OpContextVert<ceph::buffer::list>(c, nullptr));
  }


  // 按名称创建池，可指定 CRUSH 放置规则。
  void create_pool(std::string_view name,
		   decltype(PoolOp::onfinish)&& onfinish,
		   int crush_rule=-1);
  // 保留规则参数，只转换完成处理器。
  void create_pool(std::string_view name, Context *onfinish,
		  int crush_rule=-1) {
    create_pool(name,
		OpContextVert<ceph::buffer::list>(onfinish, nullptr),
		crush_rule);
  }
  // 直接按池编号发起删除。
  void delete_pool(int64_t pool,
		   decltype(PoolOp::onfinish)&& onfinish);
  // 以传统通知接收按编号删除的结果。
  void delete_pool(int64_t pool,
		   Context* onfinish) {
    delete_pool(pool, OpContextVert<ceph::buffer::list>(onfinish, nullptr));
  }

  // 先从名称定位池，再按编号删除。
  void delete_pool(std::string_view name,
		   decltype(PoolOp::onfinish)&& onfinish);

  // 按名删除也允许忽略回复数据只接收状态。
  void delete_pool(std::string_view name,
		   Context* onfinish) {
    delete_pool(name, OpContextVert<ceph::buffer::list>(onfinish, nullptr));
  }

  // 监视器回复可能先于本地映射到达，必要时推迟通知直到追上对应版本。
  void handle_pool_op_reply(MPoolOpReply *m);
  // 按事务号取消仍在登记的池操作。
  int pool_op_cancel(ceph_tid_t tid, int r);

  // --------------------------
  // pool stats
private:
  // 向监视器发送池名列表并携带已见的统计版本。
  void _poolstat_submit(PoolStatOp *op);
public:
  // 匹配事务后转交池统计集合及是否按池统计的标志。
  void handle_get_pool_stats_reply(MGetPoolStatsReply *m);
  // 建立池统计事务和超时记录。
  void get_pool_stats_(const std::vector<std::string>& pools,
		       decltype(PoolStatOp::onfinish)&& onfinish);
  // 将异步令牌适配为池统计查询。
  template<typename CompletionToken>
  auto get_pool_stats(std::vector<std::string> pools,
		      CompletionToken&& token) {
    // 工作守卫保证等待统计回复时服务仍有未完成任务。
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	service.get_executor()));
    // 捕获池名列表，异步启动时才交给查询实现。
    return boost::asio::async_initiate<decltype(consigned), PoolStatOp::OpSig>(
      [pools = std::move(pools), this](auto handler) {
	get_pool_stats_(pools, std::move(handler));
      }, consigned);
  }
  // 取消指定统计事务并报告错误。
  int pool_stat_op_cancel(ceph_tid_t tid, int r);
  // 删除统计索引和请求，超时触发的收尾无需再撤销自身。
  void _finish_pool_stat_op(PoolStatOp *op, int r);

  // ---------------------------
  // df stats
private:
  // 按可选数据池范围向监视器提交容量请求。
  void _fs_stats_submit(StatfsOp *op);
public:
  // 用事务号关联容量回复并更新已见统计版本。
  void handle_fs_stats_reply(MStatfsReply *m);
  // 建立容量查询的独立超时及完成状态。
  void get_fs_stats_(std::optional<int64_t> poolid,
		     decltype(StatfsOp::onfinish)&& onfinish);
  // 以异步令牌接收容量结构和状态。
  template<typename CompletionToken>
  auto get_fs_stats(std::optional<int64_t> poolid,
		    CompletionToken&& token) {
    // 保持服务执行器活跃直至容量查询完成。
    auto consigned = boost::asio::consign(
      std::forward<CompletionToken>(token), boost::asio::make_work_guard(
	service.get_executor()));
    return boost::asio::async_initiate<decltype(consigned), StatfsOp::OpSig>(
      [poolid, this](auto handler) {
	// 启动后由容量查询路径接管处理器。
	get_fs_stats_(poolid, std::move(handler));
      }, consigned);
  }
  // 传统接口借用结果引用，要求调用方保持其有效。
  void get_fs_stats(struct ceph_statfs& result, std::optional<int64_t> poolid,
		    Context *onfinish) {
    // 将容量结构写入外部目标后再通知完成。
    get_fs_stats_(poolid, OpContextVert(onfinish, result));
  }
  // 按事务号结束仍在等待的容量查询。
  int statfs_op_cancel(ceph_tid_t tid, int r);
  // 清除容量请求索引，撤销仍有效的定时事件并释放请求。
  void _finish_statfs_op(StatfsOp *op, int r);

  // ---------------------------
  // some scatter/gather hackery

  // 按每段对应的缓冲区位置重组读取结果，并以组装后的字节数完成。
  void _sg_read_finish(std::vector<ObjectExtent>& extents,
		       std::vector<ceph::buffer::list>& resultbl,
		       ceph::buffer::list *bl, Context *onfinish);

  // 汇聚回调持有多对象读所需的布局和结果缓冲。
  struct C_SGRead : public Context {
    // 由原客户端执行最终重组。
    Objecter *objecter;
    // 对象区间描述每段数据在逻辑缓冲中的位置。
    std::vector<ObjectExtent> extents;
    // 每个对象范围有独立接收链，下标与范围一一对应。
    std::vector<ceph::buffer::list> resultbl;
    // 外部目标在所有子读结束后才写入。
    ceph::buffer::list *bl;
    // 原始完成通知由最终重组路径触发。
    Context *onfinish;
    // 接管两组向量，让已提交子读的接收地址继续有效。
    C_SGRead(Objecter *ob,
	     std::vector<ObjectExtent>& e, std::vector<ceph::buffer::list>& r, ceph::buffer::list *b,
	     Context *c) :
      objecter(ob), bl(b), onfinish(c) {
      // 交换底层存储，避免逐项搬迁正在被异步写入的缓冲。
      extents.swap(e);
      resultbl.swap(r);
    }
    // 此处未转交汇聚状态 r，后续依据重组出的数据长度完成。
    void finish(int r) override {
      objecter->_sg_read_finish(extents, resultbl, bl, onfinish);
    }
  };

  // 按对象范围分别读取，使用各段自身的截断大小。
  void sg_read_trunc(std::vector<ObjectExtent>& extents, snapid_t snap,
		     ceph::buffer::list *bl, int flags, uint64_t trunc_size,
		     __u32 trunc_seq, Context *onfinish, int op_flags = 0) {
    // 只有一段时直接写入最终缓冲，省去重组。
    if (extents.size() == 1) {
      // 截断大小来自该段，截断序列由整次调用提供。
      read_trunc(extents[0].oid, extents[0].oloc, extents[0].offset,
		 extents[0].length, snap, bl, flags, extents[0].truncate_size,
		 trunc_seq, onfinish, 0, 0, op_flags);
    } else {
      // 多段共享一个完成汇聚器，每段单独保存数据。
      C_GatherBuilder gather(cct);
      std::vector<ceph::buffer::list> resultbl(extents.size());
      int i=0;
      // 按范围顺序分配结果槽，回复顺序无需与发出顺序一致。
      for (auto p = extents.begin(); p != extents.end(); ++p) {
	// 每个子读都取得独立通知，避免提前组装。
	read_trunc(p->oid, p->oloc, p->offset, p->length, snap, &resultbl[i++],
		   flags, p->truncate_size, trunc_seq, gather.new_sub(),
		   0, 0, op_flags);
      }
      // 将布局和缓冲交给汇聚回调，之后原向量已被交换。
      gather.set_finisher(new C_SGRead(this, extents, resultbl, bl, onfinish));
      // 所有子通知和最终回调都已就位，此时才允许汇聚完成。
      gather.activate();
    }
  }

  // 普通分散读沿用分段路径，传入零截断序列。
  void sg_read(std::vector<ObjectExtent>& extents, snapid_t snap, ceph::buffer::list *bl,
	       int flags, Context *onfinish, int op_flags = 0) {
    // 每段仍取自己的截断大小，这里只把共享截断序列置零。
    sg_read_trunc(extents, snap, bl, flags, 0, 0, onfinish, op_flags);
  }

  // 依据缓冲区间把逻辑写入拆成各对象的独立写请求。
  void sg_write_trunc(std::vector<ObjectExtent>& extents, const SnapContext& snapc,
		      const ceph::buffer::list& bl, ceph::real_time mtime, int flags,
		      uint64_t trunc_size, __u32 trunc_seq,
		      Context *oncommit, int op_flags = 0) {
    // 单段直接复用整个输入链及原提交回调。
    if (extents.size() == 1) {
      // 对象自身的截断边界与所有子写共享的序列配套。
      write_trunc(extents[0].oid, extents[0].oloc, extents[0].offset,
		  extents[0].length, snapc, bl, mtime, flags,
		  extents[0].truncate_size, trunc_seq, oncommit,
		  0, 0, op_flags);
    } else {
      // 多段写通过汇聚器统一通知提交结果。
      C_GatherBuilder gcom(cct, oncommit);
      auto it = bl.cbegin();
      // 逐个对象范围组装其专属数据链。
      for (auto p = extents.begin(); p != extents.end(); ++p) {
	ceph::buffer::list cur;
	// 同一对象可能对应逻辑缓冲中多个不连续片段。
	for (auto bit = p->buffer_extents.begin();
	     bit != p->buffer_extents.end();
	     ++bit) {
	  // 游标尚未落在目标片段起点时才重新定位。
	  if (it.get_off() != bit->first) {
	    it.seek(bit->first);
	  }
	  // 按该片段的字节数追加数据并推进输入游标。
	  it.copy(bit->second, cur);
	}
	// 所有片段拼接后必须刚好覆盖对象写入长度。
	ceph_assert(cur.length() == p->length);
	// 按对象内偏移和截断边界提交，仅需整体通知时才创建子回调。
	write_trunc(p->oid, p->oloc, p->offset, p->length,
	      snapc, cur, mtime, flags, p->truncate_size, trunc_seq,
	      oncommit ? gcom.new_sub():0,
	      0, 0, op_flags);
      }
      // 所有子写提交后才开放最终通知。
      gcom.activate();
    }
  }

  // 复用分段写入逻辑，截断序列默认为零。
  void sg_write(std::vector<ObjectExtent>& extents, const SnapContext& snapc,
		const ceph::buffer::list& bl, ceph::real_time mtime, int flags,
		Context *oncommit, int op_flags = 0) {
    // 各对象的截断边界由布局提供，普通写不指定新的截断轮次。
    sg_write_trunc(extents, snapc, bl, mtime, flags, 0, 0, oncommit,
		   op_flags);
  }

  // 监视器重连时恢复请求，核心连接建立时更新可用路由。
  void ms_handle_connect(Connection *con) override;
  // 区分主连接和核心连接重置，分别恢复受影响的在途请求。
  bool ms_handle_reset(Connection *con) override;
  // 远端重置沿用本地重置处理路径。
  void ms_handle_remote_reset(Connection *con) override;
  // 连接拒绝回调返回假，此处不直接重发。
  bool ms_handle_refused(Connection *con) override;

  // 用当前消息地址向监视器申请加入或移出封禁列表。
  void blocklist_self(bool set);

private:
  // 映射低于此版本时目标应暂停发送。
  epoch_t epoch_barrier = 0;
  bool retry_writes_after_first_reply =
    cct->_conf->objecter_retry_writes_after_first_reply;
  /// the configuration of routing ops to OSD cores
  /// (objecter_use_osd_core_hints and the options it uses), as last set:
  /// read by the routing events (see OSDSession::core_routes). Written
  /// with rwlock locked unique (handle_conf_change()), read with rwlock
  /// locked
  // 全局锁保护核心路由配置快照，配置变化时独占更新。
  osdc::core_route::config_t core_cfg = read_core_cfg(cct->_conf);
  // 从客户端选项汇总核心路由所需参数。
  static osdc::core_route::config_t read_core_cfg(const ConfigProxy& conf);
  /// how often tick() sends a keepalive on a session's main connection while
  /// the session has core connections: well within ms_connection_idle_timeout
  /// (zero: never). With rwlock locked
  // 有核心连接时主连接仍需保活，零间隔表示不发送。
  ceph::timespan main_keepalive_interval =
    read_main_keepalive_interval(cct->_conf);
  // 根据连接空闲期限计算主连接保活周期。
  static ceph::timespan read_main_keepalive_interval(const ConfigProxy& conf);
  /// objecter_use_osd_core_hints was set at some point: the sessions may
  /// have routing state (OSDSession::core_routes) even when it is off, as
  /// their PGs drain back to their main connections. Never cleared; until
  /// set, ops take the plain path. Readable without rwlock
  // 一旦启用过就保留标记，关闭策略后仍需处理尚未排空的旧路由。
  std::atomic<bool> core_hints_used{core_cfg.enabled};

  // 决定快速回复和观察通知是否先经会话串行队列。
  bool dispatch_to_session_strand = false;

public:
  // 只允许提高映射屏障，提高后请求更新映射。
  void set_epoch_barrier(epoch_t epoch);

  PerfCounters *get_logger() {
    return logger;
  }
};

#endif
