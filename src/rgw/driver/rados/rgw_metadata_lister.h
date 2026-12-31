// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <algorithm>
#include <iterator>
#include <list>
#include <string>
#include <vector>
#include "services/svc_sys_obj.h"

class DoutPrefixProvider;

// 将一次池扫描封装成可跨页使用的元数据键枚举器。
class RGWMetadataLister {
  // 按值保留池实例，供下面的枚举操作持续引用。
  RGWSI_SysObj::Pool pool;
  // 操作对象保留过滤条件和池游标，续列使用扫描位置而非转换后的键。
  RGWSI_SysObj::Pool::Op listing;

  // 默认把所有对象名移交给结果，派生类可以筛选并改写本页键。
  virtual void filter_transform(std::vector<std::string>& oids,
                                std::list<std::string>& keys) {
    // use all oids as keys
    std::move(oids.begin(), oids.end(), std::back_inserter(keys));
  }

 public:
  // 让操作引用成员中的池副本，避免构造参数离开作用域后引用失效。
  explicit RGWMetadataLister(RGWSI_SysObj::Pool pool)
    : pool(pool), listing(this->pool) {}
  // 允许处理器经基类指针释放带自定义筛选逻辑的枚举器。
  virtual ~RGWMetadataLister() {}

  // 用调用方提供的扫描位置和对象名前缀建立池枚举上下文。
  int init(const DoutPrefixProvider* dpp,
           const std::string& marker,
           const std::string& prefix)
  {
    // 将池初始化错误原样交给处理器，失败时不能继续取页。
    return listing.init(dpp, marker, prefix);
  }

  // 取一页原始对象名再转换成条目键，截断状态以池扫描为准。
  int get_next(const DoutPrefixProvider* dpp, int max,
               std::list<std::string>& keys, bool* truncated)
  {
    // 每次取页都替换上次结果，即使本轮读取失败也不会重用旧键。
    keys.clear();
    std::vector<std::string> oids;
    // 每页使用新的向量，底层以容器中已有的对象数判断是否达到上限。
    int r = listing.get_next(dpp, max, &oids, truncated);
    // 游标到达池末尾时把缺项转换为空页成功。
    if (r == -ENOENT) {
      // 只有调用方需要截断状态时才显式标明没有下一页。
      if (truncated) {
        *truncated = false;
      }
      return 0;
    }
    // 其余错误直接上报，不把不完整的一页交给类型处理器。
    if (r < 0) {
      return r;
    }
    // 过滤可以移除整页对象，即使没有输出键也可能仍需续列。
    filter_transform(oids, keys);
    return 0;
  }

#ifdef WITH_RADOSGW_RADOS
  std::string get_marker()
  {
    std::string marker;
    listing.get_marker(&marker);
    return marker;
  }
#endif
};
