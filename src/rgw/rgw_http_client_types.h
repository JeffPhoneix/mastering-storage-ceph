
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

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

#include <atomic>

// 把提供者编号和通知通道组合成一次 I/O 等待的匹配条件。
struct rgw_io_id {
  // 默认构造的事件编号为零，提供者自身另有初值。
  int64_t id{0};
  // 各通道用位表示，零表示没有设置通道位。
  int channels{0};

  // 空构造沿用两个字段的零初值。
  rgw_io_id() {}
  // 保留调用方给出的编号和通道组合。
  rgw_io_id(int64_t _id, int _channels) : id(_id), channels(_channels) {}

  // 同号且任一方通道非零即成立，例如读位和写位不同也会匹配。
  bool intersects(const rgw_io_id& rhs) {
    return (id == rhs.id && ((channels | rhs.channels) != 0));
  }

  // 先按提供者编号排序，同号时用通道值区分有序容器中的键。
  bool operator<(const rgw_io_id& rhs) const {
    if (id < rhs.id) {
      return true;
    }
    return (id == rhs.id &&
            channels < rhs.channels);
  }
};

// 在共用同一分配器的调用之间发放递增编号。
class RGWIOIDProvider
{
  // 原子计数从零开始，前置递增使首次领取得到一。
  std::atomic<int64_t> max = {0};

public:
  // 新分配器拥有独立的编号序列。
  RGWIOIDProvider() {}
  // 一次原子递增同时确定本次返回值。
  int64_t get_next() {
    return ++max;
  }
};

// 为异步客户端提供编号和随完成事件回传的上下文接口。
class RGWIOProvider
{
  // 初值为负一，当前分配实现只在编号为零时取新号。
  int64_t id{-1};

public:
  // 默认构造保留上述初值。
  RGWIOProvider() {}
  // 允许通过提供者接口释放派生客户端。
  virtual ~RGWIOProvider() = default;

  // 实现仅检查已有编号，通道类型在查询事件时才参与组合。
  void assign_io(RGWIOIDProvider& io_id_provider, int io_type = -1);
  // 从同一提供者派生不同通道的事件键。
  rgw_io_id get_io_id(int io_type) {
    return rgw_io_id{id, io_type};
  }

  // 由实现保存调用方的上下文指针，供提交时取用。
  virtual void set_io_user_info(void *_user_info) = 0;
  // 完成管理器通过请求提交时取得的指针关联原等待者。
  virtual void *get_io_user_info() = 0;
};

