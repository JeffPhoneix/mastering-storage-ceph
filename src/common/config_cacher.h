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

#ifndef CEPH_CONFIG_CACHER_H
#define CEPH_CONFIG_CACHER_H

#include "common/config_obs.h"
#include "common/config.h"

/**
 * A simple class to cache a single configuration value.
 *
 * The md_config_cacher_t object registers itself to receive
 * notifications of changes to the specified single configuration
 * option.  When the option changes, the new value is stored
 * in an atomic variable.  The value can be accessed using
 * the dereference operator.
 */
// 将一个配置项的有效值复制到原子变量，供请求路径频繁读取。
template <typename ValueT>
class md_config_cacher_t : public md_config_obs_t {
  // 借用代理直至注销完成，代理必须比缓存活得更久。
  ConfigProxy& conf;
  // 保存键名副本，注册和回调过滤使用同一拼写。
  const std::string option_name;
  // 只发布单项快照，多项缓存之间没有共同的版本边界。
  std::atomic<ValueT> value_cache;

  // 管理器按这个唯一的键建立订阅记录。
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return std::vector<std::string>{option_name};
  }

  // 通知只携带键名，回调执行时配置可能已经再次变化。
  void handle_conf_change(const ConfigProxy& conf,
                          const std::set<std::string>& changed) override {
    // 全量通知和增量通知均检查本缓存对应的键。
    if (changed.contains(option_name)) {
      // 代理已释放收集阶段的锁，可重新加锁取值并原子发布。
      value_cache.store(conf.get_val<ValueT>(option_name));
    }
  }

public:
  // 在构造期间完成订阅和首次取值，调用者需协调并发通知。
  md_config_cacher_t(ConfigProxy& conf,
                     const char* const option_name)
    : conf(conf)
    , option_name{option_name} {
    // 先把对象加入索引，后续收集变更时即可找到它。
    conf.add_observer(this);
    // 注册不会回放旧变更，首个读者需要当前有效值作为起点。
    std::atomic_init(&value_cache,
                     conf.get_val<ValueT>(option_name));
  }

  // 缓存成员销毁前先阻止新通知并等待已收集的引用释放。
  ~md_config_cacher_t() {
    // 在自身回调中注销会等待当前批次释放它持有的引用。
    conf.remove_observer(this);
  }

  // 例如 OSD 在处理一组操作前读取一次摘要开关，无需再查配置表。
  ValueT operator*() const {
    // 读到最近一次可见的原子写入，尚未交付的变更可能仍在代理中。
    return value_cache.load();
  }
};

#endif // CEPH_CONFIG_CACHER_H

