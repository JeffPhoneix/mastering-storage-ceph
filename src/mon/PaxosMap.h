// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2025 (C) IBM, Inc.
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 *
 */

#pragma once

#include "include/ceph_assert.h"

#include "common/CanHasPrint.h"

#include <chrono>
#include <ostream>

// 具备无返回值的版本递增操作时，待提交对象自行推进版本。
template<typename T>
concept HasEpoch = requires(T t) {
  { t.inc_epoch() } -> std::same_as<void>;
};

// 检查类型是否声明临时性策略，声明存在与返回真是两项判断。
template<typename T>
concept HasEphemeral = requires {
  { T::is_ephemeral() } -> std::same_as<bool>;
};


// 分开保存服务已解码的状态和主节点待编码的修改，提交后由服务刷新当前状态。
template<typename Mon, typename Service, typename T>
class PaxosMap {
  // 即使临时性策略返回假，也不能同时提供版本递增接口。
  static_assert(!(HasEpoch<T> && HasEphemeral<T>), "A type cannot satisfy both HasEpoch and HasEphemeral concepts.");

public:
  // 只借用监视器和服务，二者须在此对象访问期间保持有效。
  PaxosMap(Mon const& m, Service const& s) : mon(m), service(s) {}
  // 允许通过基类析构，两个状态对象随成员一起释放。
  virtual ~PaxosMap() = default;

  // 编码提案时主节点可只读访问待提交内容，无需再次申请写权限。
  const T& get_pending_map() const { ceph_assert(mon.is_leader()); return pending_map; }
  // 读取当前状态不检查主从身份，也不会暴露正在准备的修改。
  const T& get_map() const { return map; }

  void print(std::ostream& os) const {
    os << "PaxosMap@" << typeid(T).name()
       << "(current=" << map
       << " pending=" << pending_map
       << ")";
  }

protected:
  // 修改待提交对象必须同时满足主节点身份和服务自身的可写条件。
  T& get_pending_map_writeable() { ceph_assert(mon.is_leader()); ceph_assert(service.is_writeable()); return pending_map; }

  // 按类型策略准备下一份状态，由调用者填充后续修改。
  T& create_pending() {
    // 服务先创建待提交状态再置位 have_pending，此时只能检查主节点身份。
    ceph_assert(mon.is_leader());
    // 有版本接口时直接操作已有待提交对象，不先复制当前状态。
    if constexpr (HasEpoch<T>) {
      // 版本推进的具体规则由对象自己的实现决定。
      pending_map.inc_epoch();
    // 声明临时性策略的类型不会再走最后的复制分支。
    } else if constexpr (HasEphemeral<T>) {
      // 策略为真时从空白对象重建，为假时保留原有待提交内容。
      if constexpr (T::is_ephemeral()) {
        // PaxosService 在这里清空临时健康检查，编码时再与当前状态比较。
        pending_map = T();
      }
    } else {
      // 两种接口都没有时复制当前状态，供调用者在副本上增量修改。
      pending_map = map;
    }
    // 返回成员引用，后续修改会直接反映到待提交对象。
    return pending_map;
  }

  // 从服务读取的编码内容恢复当前状态，并使旧待提交内容失效。
  void decode(ceph::buffer::list::const_iterator& blp) {
    using ceph::decode;
    // 从调用方给定的位置解码当前对象，迭代器随之推进。
    decode(map, blp);
    // 旧待提交对象被重置，先前取得的成员引用也会看到重置后的内容。
    pending_map = T(); /* nuke it to catch invalid access */
  }

  // 服务没有可加载的状态时，同时重置当前对象和待提交对象。
  void clear() {
    map = T();
    pending_map = T(); /* nuke it to catch invalid access */
  }


private:
  // 授予指定服务访问权限，使其能调用受保护的准备与解码接口。
  friend Service;

  /* Keep these PRIVATE to prevent unprotected manipulation. */
  // 通过所属监视器核对当前是否为主节点。
  Mon const& mon;
  // 由具体服务判断当前能否修改待提交状态。
  Service const& service;
  // 保存服务最近解码的当前内容，供读取和差异比较。
  T map; /* the current epoch */
  // 独立存放准备编码的修改，写入这里不会自动更新当前对象。
  T pending_map; /* the next epoch */
};
