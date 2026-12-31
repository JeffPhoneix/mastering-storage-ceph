// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Copyright (C) 2014 Cloudius Systems, Ltd.
 */

#ifndef CEPH_ARRAY_MAP_HH_
#define CEPH_ARRAY_MAP_HH_

#include <array>

// unordered_map implemented as a simple array

// 用稠密整数键直接定位固定槽，例如 IPv4 用协议号选择上层处理器。
template <typename Value, size_t Max>
class array_map {
  // 未显式登记的指针槽值初始化为空。
  std::array<Value, Max> _a {};
 public:
  // 初始化列表的键须小于 Max，构造路径不做边界检查。
  array_map(std::initializer_list<std::pair<size_t, Value>> i) {
    // 按给定顺序填表，重复键以后一次为准。
    for (auto kv : i) {
      _a[kv.first] = kv.second;
    }
  }
  // 已知键合法时可直接替换槽中对象。
  Value& operator[](size_t key) { return _a[key]; }
  // 只读查询同样依赖调用者保证下标有效。
  const Value& operator[](size_t key) const { return _a[key]; }

  // 对未经范围约束的键提供带检查的访问。
  Value& at(size_t key) {
    // 上界本身已越界，异常同时给出键值和容量。
    if (key >= Max) {
      throw std::out_of_range(std::to_string(key) + " >= " + std::to_string(Max));
    }
    return _a[key];
  }
};

#endif /* ARRAY_MAP_HH_ */
