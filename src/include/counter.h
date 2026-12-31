// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_COUNTER_H
#define CEPH_COUNTER_H

#include <atomic>

// MDS 的目录、目录项、索引节点和能力对象按模板实参分别记账。
template <typename T>
class Counter {
public:
  // 普通构造同时增加当前数和累计构造数，两次原子更新之间可插入读取。
  Counter() {
    _count()++;
    _increments()++;
  }
  // 副本有独立的析构时点，因此也要新增一份计数。
  Counter(const Counter &rhs) {
    _count()++;
    _increments()++;
  }
  // 移动构造不增加计数，但源和目标析构都会扣减，使用移动时不能据此推算存活量。
  Counter(Counter &&rhs) {}
  // 每次析构只扣当前数，保留累计构造历史。
  ~Counter() {
    _count()--;
  }
  // 读取该类型的当前计数，MDS 用它核对索引节点表的规模。
  static uint64_t count() {
    return _count();
  }
  // 累计值只包括普通构造和复制构造。
  static uint64_t increments() {
    return _increments();
  }
  // 两个原子量分别读取，并发构造时差值可能回绕，不能当作一致快照。
  static uint64_t decrements() {
    return increments()-count();
  }

private:
  // 同一类型的实例共用这一个原子量，初值为零。
  static std::atomic<uint64_t> &_count() {
    static std::atomic<uint64_t> c;
    return c;
  }
  // 累计数独立存放，读取它不会锁住当前数。
  static std::atomic<uint64_t> &_increments() {
    static std::atomic<uint64_t> i;
    return i;
  }
};

#endif
