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

#ifndef CEPH_MDS_ESEGMENT_H
#define CEPH_MDS_ESEGMENT_H

#include <string_view>

#include "../LogEvent.h"
#include "../SegmentBoundary.h"

// 普通段边界只划分记账范围，沿用基类的非主段判定。
class ESegment : public LogEvent, public SegmentBoundary {
public:
  // 由 MDLog 起段时再给缺省构造的记录指定序号。
  ESegment() : LogEvent(EVENT_SEGMENT) {}
  // 已知序号时直接交给边界基类保存。
  ESegment(LogSegment::seq_t _seq) : LogEvent(EVENT_SEGMENT), SegmentBoundary(_seq) {}

  void print(std::ostream& out) const override {
    out << "ESegment(" << seq << ")";
  }

  // 普通边界只需持久化段序号。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 恢复序号供重放循环在分派事件前切换日志段。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  // 此时段已建立，无需重建子树或修改会话。
  void replay(MDSRank *mds) override;
  static std::list<ESegment> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(ESegment)

#endif
