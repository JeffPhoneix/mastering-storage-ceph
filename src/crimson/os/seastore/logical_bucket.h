// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab expandtab

#pragma once

#include "crimson/common/smp_helpers.h"
#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore {
class BackgroundListener;
class ExtentCallbackInterface;

// 后台按对象逻辑地址前缀选择降层区域，桶只索引访问热度。
struct LogicalBucket {
  // 允许持有接口的后台组件销毁具体缓存。
  virtual ~LogicalBucket() = default;
  // 访问对象时将已归一化的前缀移到最近使用端。
  virtual void move_to_top(laddr_t laddr) = 0;
  // 查询前缀是否在索引中，不改变访问顺序。
  virtual bool is_cached(laddr_t laddr) = 0;
  // 丢弃桶和顺序索引，不对实际数据发起迁移。
  virtual void clear() = 0;
  // 借用后台监听器，在索引超出预算时通知调度方。
  virtual void set_background_callback(BackgroundListener *listener) = 0;
  // 借用区操作接口执行区域扫描和事务提交。
  virtual void set_extent_callback(ExtentCallbackInterface *cb) = 0;
  // 判断是否有桶可选，供快速驱逐路径使用。
  virtual bool could_demote() const = 0;
  // 判断索引的估计内存是否超过预算。
  virtual bool should_demote() const = 0;
  // 按分片内的存储实例编号注册观测项。
  virtual void mount(store_index_t store_index) = 0;
  // 异步完成一轮降层，单轮允许只扫完部分区域。
  virtual seastar::future<> demote() = 0;
};
// 后台组件独占桶缓存的生命周期。
using LogicalBucketRef = std::unique_ptr<LogicalBucket>;
// 两个字节参数分别限制索引内存和单轮处理的数据量。
LogicalBucketRef create_logical_bucket(
  std::size_t memory_capacity,
  std::size_t demote_size_per_cycle);
}
