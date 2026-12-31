// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <type_traits>
#include "include/rados/librados.hpp"
#include "librados/librados_asio.h"

#include "rgw_aio.h"
#include "rgw_d3n_cacherequest.h"
#include "rgw_cache_driver.h"

namespace rgw {

namespace {

// 原生完成接口用注册时的参数找回结果节点。
void cb(librados::completion_t, void* arg);

// 无协程时将跨回调所需的状态放进结果节点的预留区。
struct state {
  // 借用发起操作的限流器，排空前不能销毁它。
  Aio* aio;
  // 保留操作所用的池上下文，直至完成或同步提交失败。
  librados::IoCtx ctx;
  // 完成句柄由回调和提交失败路径二选一释放。
  librados::AioCompletion* c;

  // 注册结果地址作为回调参数，避免额外分配关联表。
  state(Aio* aio, librados::IoCtx ctx, AioResult& r)
    : aio(aio), ctx(std::move(ctx)),
    // coverity[ctor_dtor_leak:SUPPRESS]
      c(librados::Rados::aio_create_completion(&r, &cb)) {}
};

// 原生回调把最终操作结果写回，再交还节点。
void cb(librados::completion_t, void* arg) {
  // 编译时检查预留空间能容纳整个状态。
  static_assert(sizeof(AioResult::user_data) >= sizeof(state));
  // 取回提交时注册的结果地址，节点此时仍挂在在途队列中。
  auto& r = *(static_cast<AioResult*>(arg));
  // 按构造时的布局访问附带状态。
  auto s = reinterpret_cast<state*>(&r.user_data);
  // 从完成句柄读取操作结果，提交返回值只描述是否受理。
  r.result = s->c->get_return_value();
  // 取值后释放本次创建的句柄引用。
  s->c->release();
  // 在销毁状态前另存归还目标。
  Aio* aio = s->aio;
  // manually destroy the state that was constructed with placement new
  // 显式结束原地对象的生命周期，释放持有的池上下文。
  s->~state();
  // 归还后等待线程可以接管并删除节点，回调不再访问它。
  aio->put(r);
}

// 无协程时生成使用原生完成句柄的延迟提交函数。
template <typename Op>
Aio::OpFunc aio_abstract(librados::IoCtx ctx, Op&& op, jspan_context* trace_ctx = nullptr) {
  // 闭包持有上下文和操作，允许窗口腾出额度后再提交。
  return [ctx = std::move(ctx), op = std::forward<Op>(op), trace_ctx] (Aio* aio, AioResult& r) mutable {
      // 编译期区分需要输出缓冲区的读操作和携带跟踪信息的写操作。
      constexpr bool read = std::is_same_v<std::decay_t<Op>, librados::ObjectReadOperation>;
      // use placement new to construct the rados state inside of user_data
      // 在提交前备好回调所需状态，结果节点地址在整个操作期间固定。
      auto s = new (&r.user_data) state(aio, ctx, r);
      // 读结果直接写入节点，原生读分支未传递跟踪上下文。
      if constexpr (read) {
        (void)trace_ctx; // suppress unused trace_ctx warning. until we will support the read op trace
        r.result = ctx.aio_operate(r.obj.oid, s->c, &op, &r.data);
      } else {
        // 写入使用默认操作标志，并转交可选跟踪上下文。
        r.result = ctx.aio_operate(r.obj.oid, s->c, &op, 0, trace_ctx);
      }
      // 负值表示同步拒绝提交，后续不会有完成回调代为收尾。
      if (r.result < 0) {
        // cb() won't be called, so release everything here
        // 释放未能交给异步路径的完成句柄。
        s->c->release();
        // 让提交错误也进入完成队列并退还窗口额度。
        aio->put(r);
        // 此时仍在提交函数内，外层 get 尚未向调用者移交结果链表。
        s->~state();
      }
    };
}

// 协程路径让执行器持有回调对象，无需使用节点的原地存储。
struct Handler {
  // 回调借用限流器以归还本次额度。
  Aio* throttle = nullptr;
  // 持有池上下文直到处理器释放。
  librados::IoCtx ctx;
  // 引用在途节点，读写回调都直接填充这份结果。
  AioResult& r;
  // write callback
  // 写完成只记录错误码，不使用返回的对象版本。
  void operator()(boost::system::error_code ec, version_t) const {
    // 将执行器的错误值转换成上层约定的负错误码。
    r.result = -ec.value();
    // 写结果就绪后才允许限流器唤醒等待方。
    throttle->put(r);
  }
  // read callback
  // 读完成同时带回状态和数据，版本号不参与分段排序。
  void operator()(boost::system::error_code ec, version_t, bufferlist bl) const {
    // 保留读取失败状态，消费者据此决定是否交付数据。
    r.result = -ec.value();
    // 转移缓冲区所有权，避免处理器退出后丢失读结果。
    r.data = std::move(bl);
    // 数据与状态均写好后将节点移入完成队列。
    throttle->put(r);
  }
};

// 将异步完成绑定到发起协程的执行器，与无锁限流器串行访问队列。
template <typename Op>
Aio::OpFunc aio_abstract(librados::IoCtx ctx, Op&& op,
                         boost::asio::yield_context yield,
                         jspan_context* trace_ctx) {
  // 闭包保留稍后提交所需的操作和协程上下文。
  return [ctx = std::move(ctx), op = std::forward<Op>(op), yield, trace_ctx] (Aio* aio, AioResult& r) mutable {
      // arrange for the completion Handler to run on the yield_context's strand
      // executor so it can safely call back into Aio without locking
      // 取出等待方使用的执行器，避免由任意完成线程直接修改队列。
      auto ex = yield.get_executor();

      // 提交时移交操作，绑定的处理器按读写签名接收结果。
      librados::async_operate(ex, ctx, r.obj.oid, std::move(op), 0, trace_ctx,
                              bind_executor(ex, Handler{aio, ctx, r}));
    };
}


// 将缓存文件中的字节区间包装成与对象读相同的提交接口。
Aio::OpFunc d3n_cache_aio_abstract(const DoutPrefixProvider *dpp, optional_yield y, off_t read_ofs, off_t read_len, std::string& cache_location) {
  // 按值保存目录和读范围，日志前缀提供者仍由外部持有。
  return [dpp, y, read_ofs, read_len, cache_location] (Aio* aio, AioResult& r) mutable {
    // d3n data cache requires yield context (rgw_beast_enable_async=true)
    // 缓存文件读依赖协程执行器，缺少上下文会触发断言。
    ceph_assert(y);
    // 局部请求对象负责发起读取，完成处理器另行引用结果节点。
    auto c = std::make_unique<D3nL1CacheRequest>();
    lsubdout(g_ceph_context, rgw_datacache, 20) << "D3nDataCache: d3n_cache_aio_abstract(): libaio Read From Cache, oid=" << r.obj.oid << dendl;
    // 下层用对象名派生缓存文件路径并把完成处理器绑定到该协程的执行器。
    c->file_aio_read_abstract(dpp, y.get_yield_context(), cache_location, read_ofs, read_len, aio, r);
  };
}


// 在创建提交函数时选择完成机制，两个分支都异步发起底层操作。
template <typename Op>
Aio::OpFunc aio_abstract(librados::IoCtx ctx, Op&& op, optional_yield y, jspan_context *trace_ctx = nullptr) {
  // 仅接受可转移给闭包的对象操作，防止延迟提交时引用调用栈上的操作。
  static_assert(std::is_base_of_v<librados::ObjectOperation, std::decay_t<Op>>);
  static_assert(!std::is_lvalue_reference_v<Op>);
  static_assert(!std::is_const_v<Op>);
  // 有协程时让完成回到同一执行器。
  if (y) {
    return aio_abstract(std::move(ctx), std::forward<Op>(op),
                        y.get_yield_context(), trace_ctx);
  }
  // 缺少协程时由原生回调进入带锁的归还路径。
  return aio_abstract(std::move(ctx), std::forward<Op>(op), trace_ctx);
}

} // anonymous namespace

// 读接口转移操作所有权，输出位置等到取得结果节点后再确定。
Aio::OpFunc Aio::librados_op(librados::IoCtx ctx,
                             librados::ObjectReadOperation&& op,
                             optional_yield y) {
  return aio_abstract(std::move(ctx), std::move(op), y);
}
// 写接口把跟踪上下文一起交给所选的提交实现。
Aio::OpFunc Aio::librados_op(librados::IoCtx ctx,
                             librados::ObjectWriteOperation&& op,
                             optional_yield y, jspan_context *trace_ctx) {
  return aio_abstract(std::move(ctx), std::move(op), y, trace_ctx);
}

// 缓存命中时沿用相同的结果队列，偏移和长度均以字节计。
Aio::OpFunc Aio::d3n_cache_op(const DoutPrefixProvider *dpp, optional_yield y,
                              off_t read_ofs, off_t read_len, std::string& cache_location) {
  return d3n_cache_aio_abstract(dpp, y, read_ofs, read_len, cache_location);
}

} // namespace rgw
