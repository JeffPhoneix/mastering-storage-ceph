// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/perf_counters.h"
#include "include/common_fwd.h"
#include <seastar/core/sharded.hh>

using crimson::common::PerfCountersCollectionImpl;
namespace crimson::common {
// 每个分片维护独立的计数器集合，避免在不同 reactor 间共享注册表的修改。
class PerfCountersCollection: public seastar::sharded<PerfCountersCollection>
{
  // 分片容器负责统一启动和停止各本地实例。
  using ShardedPerfCountersCollection = seastar::sharded<PerfCountersCollection>;

private:
  // 当前分片独占具体注册表，借出的原始指针不能延长其寿命。
  std::unique_ptr<PerfCountersCollectionImpl> perf_collection;
  // 静态容器提供所有分片共同使用的服务入口。
  static ShardedPerfCountersCollection sharded_perf_coll;
  // 本地访问函数只取调用方所在分片的实例。
  friend PerfCountersCollection& local_perf_coll();
  // 服务管理函数可直接取得静态容器。
  friend ShardedPerfCountersCollection& sharded_perf_coll();

public:
  // 构造时分配本分片的注册表。
  PerfCountersCollection();
  // 销毁时清理仍登记的计数器及其路径索引。
  ~PerfCountersCollection();
  // 借出实现指针供注册和移除计数器。
  PerfCountersCollectionImpl* get_perf_collection();
  void dump_formatted(ceph::Formatter *f, bool schema,
                      select_labeled_t dump_labeled,
                      const std::string &logger = "",
                      const std::string &counter = "");
};

// 启停服务时使用容器入口，访问具体计数器时再选择本地实例。
inline PerfCountersCollection::ShardedPerfCountersCollection& sharded_perf_coll(){
  return PerfCountersCollection::sharded_perf_coll;
}

// 依赖分片服务已启动且尚未停止。
inline PerfCountersCollection& local_perf_coll() {
  return PerfCountersCollection::sharded_perf_coll.local();
}

// 独占引用释放时根据是否关联上下文决定是否先注销。
class PerfCountersDeleter {
  // 借用注册时的上下文，非空时须存活到注销完成。
  CephContext* cct;

public:
  // 默认删除器不访问注册表，适用于无需注销的对象。
  PerfCountersDeleter() noexcept : cct(nullptr) {}
  // 保存用于定位原注册表的上下文。
  PerfCountersDeleter(CephContext* cct) noexcept : cct(cct) {}
  // 注销后再销毁对象，避免索引继续指向已释放的计数器。
  void operator()(PerfCounters* p) noexcept;
};
}
// 用独占所有权把计数器析构和注销绑定在同一次释放中。
using PerfCountersRef = std::unique_ptr<crimson::common::PerfCounters, crimson::common::PerfCountersDeleter>;

