
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

// 模板参数 id 使指向相同类型的包装器也能在编译期区分。
template <typename T, int id>
struct ptr_wrapper
{
  // 只保存地址，所指对象的生命周期由外部管理。
  T *_p;

  // 从现有指针构造时不复制目标对象。
  ptr_wrapper(T *v) : _p(v) {}
  // 默认空值可在稍后绑定目标。
  ptr_wrapper() : _p(nullptr) {}

  // 替换借用地址并返回新指针，不释放旧目标。
  T *operator=(T *p) {
    _p = p;
    return p;
  }

  // 调用者须先确保地址非空且对象仍然存活。
  T& operator*() {
    return *_p;
  }

  // 让成员访问直接作用于原对象。
  T* operator->() {
    return _p;
  }

  // 取出可为空的原始地址，不转移所有权。
  T *get() {
    return _p;
  }
};


