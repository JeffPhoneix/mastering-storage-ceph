#pragma once

#include "common/perf_counters.h"
#include "common/ceph_mutex.h"
#include "include/common_fwd.h"

namespace ceph::common {
// 为普通守护进程的计数器注册表提供互斥访问。
class PerfCountersCollection
{
  // 借用所属进程上下文，集合本身不负责释放它。
  CephContext *m_cct;

  /** Protects perf_impl->m_loggers */
  // 保护组集合和路径索引，也覆盖只读回调对裸指针的使用期。
  mutable ceph::mutex m_lock;
  // 实现层维护两套索引，依赖外层串行化结构变更。
  PerfCountersCollectionImpl perf_impl;
public:
  // 为每个上下文的集合建立独立互斥锁。
  PerfCountersCollection(CephContext *cct);
  // 清理仍在集合内的组，外部所有者应提前注销。
  ~PerfCountersCollection();
  // 注册完整计数器组并建立各项路径。
  void add(PerfCounters *l);
  // 解除注册但不释放对象，调用者负责后续销毁。
  void remove(PerfCounters *l);
  // 删除所有仍注册的对象并清空索引。
  void clear();
  // 按组名重置，特殊名 all 作用于全部组。
  bool reset(const std::string &name);

  // 按标签输出模式选择分组方式，schema 决定输出定义还是数值。
  void dump_formatted(ceph::Formatter *f, bool schema,
                      select_labeled_t dump_labeled,
                      const std::string &logger = "",
                      const std::string &counter = "");
  // 只选择无标签模式下的直方图项。
  void dump_formatted_histograms(ceph::Formatter *f, bool schema,
                                 const std::string &logger = "",
                                 const std::string &counter = "");

  // 持锁同步借出路径表，回调不可重入同一集合或留存裸指针。
  void with_counters(std::function<void(const PerfCountersCollectionImpl::CounterMap &)>) const;

  friend class PerfCountersCollectionTest;
};

// 让独占指针在释放计数器前按需注销。
class PerfCountersDeleter {
  // 非空表示销毁时要访问该上下文的注册表。
  CephContext* cct;

public:
  // 默认删除器只负责释放未注册对象。
  PerfCountersDeleter() noexcept : cct(nullptr) {}
  // 绑定已注册对象所属的上下文。
  PerfCountersDeleter(CephContext* cct) noexcept : cct(cct) {}
  // 先移除路径再销毁对象，避免悬空引用。
  void operator()(PerfCounters* p) noexcept;
};
}
// 把计数器唯一所有权与注销策略一起转交。
using PerfCountersRef = std::unique_ptr<ceph::common::PerfCounters, ceph::common::PerfCountersDeleter>;
