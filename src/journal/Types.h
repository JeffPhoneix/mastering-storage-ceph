// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_TYPES_H
#define CEPH_JOURNAL_TYPES_H

namespace journal {

// 播放器通过此接口接收缓存管理器重新分配的预算。
struct CacheRebalanceHandler {
  // 允许通过接口释放具体的预算通知实现。
  virtual ~CacheRebalanceHandler() {
  }

  // 新值是整个播放器的总字节数，由播放器再按分条宽度分摊。
  virtual void handle_cache_rebalanced(uint64_t new_cache_bytes) = 0;
};

// 对接外部缓存管理器，按名称登记和撤销日志回放缓存。
struct CacheManagerHandler {
  // 为不同的外部缓存管理实现提供虚析构入口。
  virtual ~CacheManagerHandler() {
  }

  // 注册所需总字节数上下界和预算变化时的通知接收者。
  virtual void register_cache(const std::string &cache_name,
                              uint64_t min_size, uint64_t max_size,
                              CacheRebalanceHandler* handler) = 0;
  // 播放器退出时以注册所用的同一名称撤销缓存。
  virtual void unregister_cache(const std::string &cache_name) = 0;
};

} // namespace journal

#endif // # CEPH_JOURNAL_TYPES_H
