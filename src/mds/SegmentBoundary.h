// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MDS_SEGMENTBOUNDARY_H
#define CEPH_MDS_SEGMENTBOUNDARY_H

#include "LogSegment.h"

// 事件通过继承此接口声明切段，提交和重放都据此识别边界。
class SegmentBoundary {
public:
  // 边界与段表使用同一宽度的序号。
  using seq_t = LogSegment::seq_t;

  // 派生事件可经边界接口执行完整析构。
  virtual ~SegmentBoundary() {}
  // 默认保留零序号，等待提交时分配或解码时恢复。
  SegmentBoundary() = default;
  // 已知段号时可直接带入边界对象。
  SegmentBoundary(seq_t seq) : seq(seq) {}

  // 默认只开启普通段，能作为重放起点的子类须明确返回真。
  virtual bool is_major_segment_boundary() const {
    return false;
  }

  // 重放读取该值，零表示需要用记录起始偏移代替。
  seq_t get_seq() const {
    return seq;
  }
  // 在线建段时填入事件序号，是否写入载荷取决于具体边界的编码器。
  void set_seq(seq_t _seq) {
    seq = _seq;
  }
protected:
  // 零保留给尚未赋号或没有显式段号的边界。
  seq_t seq = 0;
};

#endif
