// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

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

#ifndef CEPH_MDS_ENOOP_H
#define CEPH_MDS_ENOOP_H

#include "../LogEvent.h"

// 以定长填充占用日志空间，重放不产生元数据变更。
class ENoOp : public LogEvent {
  // 仅计算填充字节数，不含长度字段和版本头。
  uint32_t pad_size;

public:
  // 零长度记录仍有事件封装和长度字段。
  ENoOp() : LogEvent(EVENT_NOOP), pad_size(0) { }
  // 按调用方指定的字节数保留填充区。
  explicit ENoOp(uint32_t size_) : LogEvent(EVENT_NOOP), pad_size(size_){ }

  // 先写长度，再逐字节填入 0xff。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 剩余字节数必须恰好等于声明长度，否则抛出越界异常。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override {}

  // 解码已跳过填充区，重放不再移动日志游标。
  void replay(MDSRank *mds) override;
};
WRITE_CLASS_ENCODER_FEATURES(ENoOp)

#endif
