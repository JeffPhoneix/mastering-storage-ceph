// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "include/buffer.h"
#include "rgw_sal.h"

namespace rgw::putobj {

// for composing data processors into a pipeline
// 将 SAL 数据处理器串成单向管线，派生类可先调整数据和偏移，再调用基类转发。
class Pipe : public rgw::sal::DataProcessor {
  // 下游由组装管线的一方持有，转发期间必须保持有效。
  rgw::sal::DataProcessor *next;
 public:
  // 构造时接好下一站，后续数据和刷新信号都走同一条路径。
  explicit Pipe(rgw::sal::DataProcessor *next) : next(next) {}

  // 销毁本级不会释放下游，也不会代调用者刷新管线。
  virtual ~Pipe() override {}

  // passes the data on to the next processor
  // 保留调用者给出的字节偏移，空输入请求刷新缓冲，但不等待异步写完成。
  int process(bufferlist&& data, uint64_t offset) override {
    // 交出整段输入并透传下游结果，让上游能在出错时停止送入数据。
    return next->process(std::move(data), offset);
  }
};

// pipe that writes to the next processor in discrete chunks
// 把连续输入拼成定长块，允许一个块跨越多次调用，也允许一次输入产出多个块。
class ChunkProcessor : public Pipe {
  // 每块的字节数，开始接收正文前必须为正，否则切块循环无法消耗数据。
  uint64_t chunk_size;
  // 暂存紧邻下一次输入之前的尾部字节，正常切块后其长度小于一个整块。
  bufferlist chunk; // leftover bytes from the last call to process()
 public:
  // RADOS 写路径按目标池设置块长，切换条带时可用新块长重新构造本级。
  ChunkProcessor(rgw::sal::DataProcessor *next, uint64_t chunk_size)
    : Pipe(next), chunk_size(chunk_size)
  {}
  // 析构会丢弃尚未送出的尾块，正常结束前须显式传入空缓冲。
  virtual ~ChunkProcessor() override {}

  // 按输入流的连续字节偏移接收数据，刷新时先发不足一块的余量，再通知下游。
  int process(bufferlist&& data, uint64_t offset) override;
};


// interface to generate the next stripe description
// 将条带布局和写入目标的选择交给具体存储实现，切分数据的一方只需知道边界。
class StripeGenerator {
 public:
  // 允许通过接口销毁具体生成器，条带处理器只借用它。
  virtual ~StripeGenerator() {}

  // 以当前流的字节偏移为新条带起点，成功时填回正的容量字节数，失败返回负值。
  virtual int next(uint64_t offset, uint64_t *stripe_size) = 0;
};

// pipe that respects stripe boundaries and restarts each stripe at offset 0
// 将顺序输入切在条带边界上，下游看到的偏移从每个条带的起点重新计算。
class StripeProcessor : public Pipe {
  // RADOS 路径借用外层清单处理器，换条带时由它同步更新写入目标和分块器。
  StripeGenerator *gen;
  // 当前条带在输入流中的字节区间为左闭右开，末端也是下一条带的起点。
  std::pair<uint64_t, uint64_t> bounds; // bounds of current stripe
 public:
  // 首条带从零开始，原子写禁用头对象内联数据时容量可为零，首批正文会触发换带。
  StripeProcessor(rgw::sal::DataProcessor *next, StripeGenerator *gen,
                  uint64_t first_stripe_size)
    : Pipe(next), gen(gen), bounds(0, first_stripe_size)
  {}
  // 结束时由上游发出刷新信号，析构不再调用生成器或下游。
  virtual ~StripeProcessor() override {}

  // 按流内偏移送入连续数据，仅在有正文需要越过当前末端时申请下一条带。
  int process(bufferlist&& data, uint64_t data_offset) override;
};

} // namespace rgw::putobj
