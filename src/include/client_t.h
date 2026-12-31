// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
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
#ifndef CEPH_CLIENT_T_H
#define CEPH_CLIENT_T_H

#include <cstdint>
#include <list>
#include <iosfwd>

#include "buffer.h"
#include "encoding.h"

namespace ceph {
  class Formatter;
}

// --------------------------------------
// identify individual mount clients by 64bit value

// MDS 用这个类型区分挂载客户端，文件锁状态以它为键累计各自的持锁数。
struct client_t {
  // 保留有符号的 64 位编号，负值也按原位模式传输。
  int64_t v;

  // 默认构造得到负二，不能把默认值当作编号为零的客户端。
  // cppcheck-suppress noExplicitConstructor
  client_t(int64_t _v = -2) : v(_v) {}

  // 将编号作为一个小端八字节整数追加，不另写类型头。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    encode(v, bl);
  }
  // 从当前位置读回同宽整数，后续字段沿用前移后的迭代器。
  void decode(ceph::buffer::list::const_iterator& bl) {
    using ceph::decode;
    decode(v, bl);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<client_t> generate_test_instances();
};
// 让持锁计数表的键沿用 client_t 自身的编码。
WRITE_CLASS_ENCODER(client_t)

// 相等与否只看编号，不比较挂载地址或会话对象。
static inline bool operator==(const client_t& l, const client_t& r) { return l.v == r.v; }
static inline bool operator!=(const client_t& l, const client_t& r) { return l.v != r.v; }
// 有序映射按有符号编号排列，负值排在非负客户端之前。
static inline bool operator<(const client_t& l, const client_t& r) { return l.v < r.v; }
static inline bool operator<=(const client_t& l, const client_t& r) { return l.v <= r.v; }
static inline bool operator>(const client_t& l, const client_t& r) { return l.v > r.v; }
static inline bool operator>=(const client_t& l, const client_t& r) { return l.v >= r.v; }

// 与整数阈值直接比较，避免将负编号转成很大的无符号数。
static inline bool operator>=(const client_t& l, int64_t o) { return l.v >= o; }
static inline bool operator<(const client_t& l, int64_t o) { return l.v < o; }

std::ostream& operator<<(std::ostream& out, const client_t& c);

#endif
