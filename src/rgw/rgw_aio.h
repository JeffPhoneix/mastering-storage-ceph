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

#pragma once

#include <bit>
#include <cstdint>
#include <memory>

#include <boost/intrusive/list.hpp>
#include "include/rados/librados_fwd.hpp"
#include "common/async/yield_context.h"

#include "rgw_common.h"

#include "include/function2.hpp"

struct D3nGetObjData;

namespace rgw::cache {
  class CacheDriver;
}

namespace rgw {

// 提交和完成共用同一结果对象，调用方可据其标识关联乱序返回的操作。
struct AioResult {
  // 保存实际访问的底层对象，提交时从中取得对象名。
  rgw_raw_obj obj;
  // 标识由调用方解释，例如分段读取用逻辑字节偏移恢复顺序。
  uint64_t id = 0; // id allows caller to associate a result with its request
  // 读回调在交还节点之前填入数据。
  bufferlist data; // result buffer for reads
  // 初值为零，须等节点进入完成队列后才能据此判断操作结果。
  int result = 0;
  // 为原地构造的回调状态预留按二次幂对齐的空间。
  static constexpr size_t user_data_alignment = std::bit_ceil(3 * sizeof(void*));
  // 该存储随节点存活，内部对象的构造和析构由提交路径负责。
  struct alignas(user_data_alignment) {
      // 字节数组本身不管理完成句柄的引用。
      unsigned char data[user_data_alignment];
  } user_data;

  // 先建空节点，再由限流器填写对象和请求标识。
  AioResult() = default;
  // 回调保存节点地址，禁止复制出第二份状态或移动原节点。
  AioResult(const AioResult&) = delete;
  AioResult& operator =(const AioResult&) = delete;
  AioResult(AioResult&&) = delete;
  AioResult& operator =(AioResult&&) = delete;
};
// 在结果上附加入侵式链表钩子，迁移队列时保持回调地址不变。
struct AioResultEntry : AioResult, boost::intrusive::list_base_hook<> {
  // 通过基类指针释放时也要销毁具体限流器分配的节点。
  virtual ~AioResultEntry() {}
};
// a list of polymorphic entries that frees them on destruction
// 将链表中仍挂接的节点交给容器管理。
template <typename T, typename ...Args>
struct OwningList : boost::intrusive::list<T, Args...> {
  // 新队列尚未接管任何结果。
  OwningList() = default;
  // 析构时逐个摘链并删除，已移交到其他队列的节点不受影响。
  ~OwningList() { this->clear_and_dispose(std::default_delete<T>{}); }
  // 移动链表即可整批转交节点，无需搬运读缓冲区。
  OwningList(OwningList&&) = default;
  OwningList& operator=(OwningList&&) = default;
  // 禁止两个队列通过复制共同拥有同一组节点。
  OwningList(const OwningList&) = delete;
  OwningList& operator=(const OwningList&) = delete;
};
// 消费者持有返回链表期间可以访问其中的结果。
using AioResultList = OwningList<AioResultEntry>;

// returns the first error code or 0 if all succeeded
// 按当前链表顺序报告首个失败，保留节点供调用方继续检查。
inline int check_for_errors(const AioResultList& results) {
  // 只扫描本次取回的结果，在途请求尚未计入。
  for (auto& e : results) {
    // 非负值都视为成功，负值直接保留底层错误码。
    if (e.result < 0) {
      return e.result;
    }
  }
  // 空批次也返回零，不能据此推断请求已排空。
  return 0;
}

// interface to submit async librados operations and wait on their completions.
// each call returns a list of results from prior completions
// 统一分离操作提交、回调归还和批量取回结果三个阶段。
class Aio {
 public:
  // 提交函数只消费一次，接收限流器和地址稳定的结果槽。
  using OpFunc = fu2::unique_function<void(Aio*, AioResult&) &&>;

  // 通过接口释放具体实现前，调用者应先排空操作。
  virtual ~Aio() {}

  // 按成本申请窗口并发起操作，返回的批次可能只含更早提交的结果。
  virtual AioResultList get(rgw_raw_obj obj,
			    OpFunc&& f,
			    uint64_t cost, uint64_t id) = 0;
  // 提交失败路径或完成回调必须恰好归还一次原节点。
  virtual void put(AioResult& r) = 0;

  // poll for any ready completions without waiting
  // 立即取走当前已完成批次，允许为空。
  virtual AioResultList poll() = 0;

  // return any ready completions. if there are none, wait for the next
  // 有在途操作且无结果时才等到首个完成。
  virtual AioResultList wait() = 0;

  // wait for all outstanding completions and return their results
  // 等待所有在途节点归还并接管剩余结果。
  virtual AioResultList drain() = 0;

  // 封装读操作，完成数据保存在对应结果节点中。
  static OpFunc librados_op(librados::IoCtx ctx,
                            librados::ObjectReadOperation&& op,
                            optional_yield y);
  // 写操作可携带跟踪上下文，调用方负责保证所传指针在使用时有效。
  static OpFunc librados_op(librados::IoCtx ctx,
                            librados::ObjectWriteOperation&& op,
                            optional_yield y, jspan_context *trace_ctx = nullptr);
  // 按缓存目录和字节范围构造读操作，执行时必须有协程上下文。
  static OpFunc d3n_cache_op(const DoutPrefixProvider *dpp, optional_yield y,
                             off_t read_ofs, off_t read_len, std::string& location);
};

} // namespace rgw
