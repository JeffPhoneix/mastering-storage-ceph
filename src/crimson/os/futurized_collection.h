// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <boost/intrusive_ptr.hpp>
#include <boost/smart_ptr/intrusive_ref_counter.hpp>
#include <seastar/core/future.hh>

#include "osd/osd_types.h"

namespace crimson::os {
class FuturizedStore;

// 各后端的集合句柄共用线程安全的引用计数，跨核传递引用仍须按分片路由访问集合。
class FuturizedCollection
  : public boost::intrusive_ref_counter<FuturizedCollection,
                                        boost::thread_safe_counter>
{
public:
  // 复制集合标识，异步操作持有句柄即可脱离调用方的临时标识。
  FuturizedCollection(const coll_t& cid)
    : cid{cid} {}
  // 最后一个基类引用释放时也要析构后端派生的集合对象。
  virtual ~FuturizedCollection() {}
  // 默认句柄没有待排空的工作，等待集合上先前事务提交应调用分片的 flush。
  virtual seastar::future<> flush() {
    return seastar::make_ready_future<>();
  }
  // 基类直接返回真，未查询后端提交队列或日志进度。
  virtual seastar::future<bool> flush_commit() {
    return seastar::make_ready_future<bool>(true);
  }
  // 返回句柄内部的标识引用，异步保留该引用时须让句柄继续存活。
  const coll_t& get_cid() const {
    return cid;
  }
private:
  // 集合身份在句柄存续期间固定，所属核和核内索引另由 BackendStore 指定。
  const coll_t cid;
};

// Provide intrusive_ptr ADL functions in the global namespace.
// boost::intrusive_ref_counter defines them in boost::sp_adl_block,
// which is not reachable by ADL when FuturizedCollection is in crimson::os.
// 在集合所属的 crimson::os 命名空间提供查找入口，转交基类增加同一份计数。
inline void intrusive_ptr_add_ref(const FuturizedCollection* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_add_ref(
    static_cast<const boost::intrusive_ref_counter<
      FuturizedCollection, boost::thread_safe_counter>*>(p));
}
// 与增引用使用同一计数基类，由 Boost 在减到零时删除集合句柄。
inline void intrusive_ptr_release(const FuturizedCollection* p) noexcept {
  boost::sp_adl_block::intrusive_ptr_release(
    static_cast<const boost::intrusive_ref_counter<
      FuturizedCollection, boost::thread_safe_counter>*>(p));
}

// 复制引用延长句柄寿命，移动引用可把持有权交给异步任务。
using CollectionRef = boost::intrusive_ptr<FuturizedCollection>;
} // namespace crimson::os
