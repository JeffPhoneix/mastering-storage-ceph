// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/os/seastore/cached_extent.h"
#include "crimson/os/seastore/transaction.h"

namespace crimson::os::seastore {
class BackgroundListener;
class ExtentCallbackInterface;
class ExtentPlacementManager;

// 缓存通过此接口持有干净区间，并把符合条件的淘汰项交给后台迁移。
struct ExtentPinboard {
  // 经接口释放时由具体策略清理持有的队列引用。
  virtual ~ExtentPinboard() = default;
  virtual void register_metrics(store_index_t store_index) = 0;
  // 在读入前登记访问，来源可空，起点和长度按区间内字节计。
  virtual void move_to_top(
    CachedExtent &extent,
    const Transaction::src_t *p_src,
    extent_len_t load_start,
    extent_len_t load_length) = 0;
  // 从当前驻留或候选队列移除，已交给迁移事务的实例由事务路径持有。
  virtual void remove(CachedExtent &extent) = 0;
  virtual void get_stats(
    cache_stats_t &stats,
    bool report_detail,
    double seconds) const = 0;
  // 只计常驻队列已加载的字节，排除访问历史和迁移候选。
  virtual std::size_t get_current_size_bytes() const = 0;
  // 返回常驻队列的区间数，刚触碰的区间可能还没有数据缓冲。
  virtual std::size_t get_current_num_extents() const = 0;
  // 局部读分配缓冲后按新增字节补记容量，必要时触发淘汰。
  virtual void increase_cached_size(
    CachedExtent &extent,
    extent_len_t increased_length,
    const Transaction::src_t *p_src) = 0;
  // 关闭缓存时清空策略队列并释放引用。
  virtual void clear() = 0;
  // 借用后台监听器，在候选达到条件时请求唤醒。
  virtual void set_background_callback(BackgroundListener *listener) = 0;
  // 借用事务回调，安装后才可为冷设备区间安排迁移。
  virtual void set_extent_callback(ExtentCallbackInterface *cb) = 0;
  // 提供本批迁移申请主层空间所需的字节数。
  virtual std::size_t get_promotion_size() const = 0;
  // 判断是否值得尝试预留空间，实际能否运行仍由后台决定。
  virtual bool should_promote() const = 0;
  // 返回本批后台迁移的异步结果，调用方据此结束空间预留。
  virtual seastar::future<> promote() = 0;
};
// 缓存独占策略对象，后台通过另行登记的接口访问。
using ExtentPinboardRef = std::unique_ptr<ExtentPinboard>;
// 按配置选择驻留算法，容量以字节计，放置管理器须在策略使用期间有效。
ExtentPinboardRef create_extent_pinboard(
  std::size_t capacity, ExtentPlacementManager *epm);

} // namespace crimson::os::seastore
