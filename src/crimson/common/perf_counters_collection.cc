// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ceph_context.h"
#include "perf_counters_collection.h"

namespace crimson::common {
// 各分片实例在构造时分别创建计数器注册表。
PerfCountersCollection::PerfCountersCollection()
{
  perf_collection = std::make_unique<PerfCountersCollectionImpl>();
}
// 注册表销毁前处理仍留在其中的计数器。
PerfCountersCollection::~PerfCountersCollection()
{
  // clear 会删除仍登记的对象并清空名称和路径索引。
  perf_collection->clear();
}

// 返回借用指针，集合本身继续持有实现对象。
PerfCountersCollectionImpl* PerfCountersCollection:: get_perf_collection()
{
  return perf_collection.get();
}

void PerfCountersCollection::dump_formatted(ceph::Formatter *f, bool schema,
                                            select_labeled_t dump_labeled,
                                            const std::string &logger,
                                            const std::string &counter)
{
  perf_collection->dump_formatted(f, schema, dump_labeled, logger, counter);
}

// OSD 启动时通过此容器创建各分片实例，停止时再统一销毁。
PerfCountersCollection::ShardedPerfCountersCollection PerfCountersCollection::sharded_perf_coll;

// 释放独占计数器引用时，先处理注册表对对象的引用。
void PerfCountersDeleter::operator()(PerfCounters* p) noexcept
{
  // 仅绑定上下文的删除器负责注销，默认删除器跳过此步。
  if (cct) {
    // 移除时还要读取计数器名称及数据项来删除路径，所以必须先于析构。
    cct->get_perfcounters_collection()->remove(p);
  }
  // 两种删除方式最终都由这里释放对象。
  delete p;
}

}

