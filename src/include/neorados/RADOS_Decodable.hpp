// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat <contact@redhat.com>
 * Author: Adam C. Emerson
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef NEORADOS_RADOS_DECODABLE_HPP
#define NEORADOS_RADOS_DECODABLE_HPP

#include <cstdint>
#include <cstdlib>
#include <string>
#include <iostream>
#include <tuple>
#include <utility>
#include <vector>

#include <fmt/core.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

namespace neorados {
// 对象枚举只返回池内的定位信息，重新访问时还需保留枚举所用的池号。
struct Entry {
  // 跨命名空间枚举时，用这一项区分同名对象。
  std::string nspace;
  // 实际对象名用于构造 Object。
  std::string oid;
  // 定位键参与放置计算，不能拼进对象名。
  std::string locator;

  // 默认按命名空间、对象名和定位键依次比较。
  friend auto operator <=>(const Entry&, const Entry&) = default;
};

inline std::ostream& operator <<(std::ostream& out, const Entry& entry) {
  if (!entry.nspace.empty())
    out << entry.nspace << '/';
  out << entry.oid;
  if (!entry.locator.empty())
    out << '@' << entry.locator;
  return out;
}

// 一条克隆记录描述哪些快照共用该版本以及它与后一版本共享的范围。
struct CloneInfo {
  // 标识克隆版本，与引用该版本的快照列表分开保存。
  uint64_t cloneid = 0;
  // 快照号按升序排列，不能直接当作写快照上下文的降序列表。
  std::vector<uint64_t> snaps; // ascending
  // 每对数值为共享区间的字节偏移和长度，参照相邻的更新版本。
  std::vector<std::pair<uint64_t, uint64_t>> overlap;// with next newest
  // 记录此版本的逻辑字节数，共享区间也计入长度。
  uint64_t size = 0;
  // 先构造空记录，再由 Objecter 按回包逐字段填充。
  CloneInfo() = default;
};

// list_snaps 的解码器先清空旧列表，再按回包顺序重建对象的快照视图。
struct SnapSet {
  // 相邻记录的顺序决定前一项的共享区间与谁比较。
  std::vector<CloneInfo> clones; // ascending
  // 序号反映对象见过的最新快照，不能用当前克隆个数推算。
  std::uint64_t seq = 0;   // newest snapid seen by the object
  // 默认空结果只有在读取成功后才可解释为实际快照状态。
  SnapSet() = default;
};

// list_watchers 解码时把每个观察者追加到调用方提供的向量。
struct ObjWatcher {
  // 从观察者地址转成兼容旧格式的字符串。
  /// Address of the Watcher
  std::string addr;
  // 取实体名称中的数字编号，同一客户端可以注册多次。
  /// Watcher ID
  std::int64_t watcher_id;
  // 配合观察者编号区分同一客户端的不同注册。
  /// Cookie
  std::uint64_t cookie;
  // 注册超时以秒计，与单次通知等待确认的期限分开。
  /// Timeout in Seconds
  std::uint32_t timeout_seconds;
};
}

namespace std {
// 散列覆盖与默认相等比较一致的三个字段。
template<>
struct hash<::neorados::Entry> {
  std::size_t operator ()(::neorados::Entry e) const {
    hash<std::string> h;
    // 分别移位后异或，使不同字段位置对散列值有不同贡献。
    return (h(e.nspace) << 2) ^ (h(e.oid) << 1) ^ h(e.locator);
  }
};
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<neorados::Entry> : fmt::ostream_formatter {};
#endif

#endif // RADOS_DECODABLE_HPP
