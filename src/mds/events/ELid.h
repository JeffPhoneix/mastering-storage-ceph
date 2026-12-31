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

#ifndef CEPH_MDS_ELID_H
#define CEPH_MDS_ELID_H

#include <string_view>

#include "../LogEvent.h"
#include "../SegmentBoundary.h"

// 创建新日志时可先用这个主段边界起段，此时目录层次尚未建好。
class ELid : public LogEvent, public SegmentBoundary {
public:
  // 启动路径使用无参构造，事件类型为独立的封口标记。
  ELid() : LogEvent(EVENT_LID) {}
  // 带序号的重载实际写入普通分段类型，按类型解码时会构造 ESegment。
  ELid(LogSegment::seq_t _seq) : LogEvent(EVENT_SEGMENT), SegmentBoundary(_seq) {}

  // MDLog 按此返回值登记主段，使后续事件具备重放起点。
  bool is_major_segment_boundary() const override {
    return true;
  }

  void print(std::ostream& out) const override {
    out << "ELid(" << seq << ")";
  }

  // 载荷只保存段序号，不附带子树图。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 取回序号供重放循环建立日志段。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  // 分段已由 MDLog 完成，此处无需更新目录缓存。
  void replay(MDSRank *mds) override;
  static std::list<ELid> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(ELid)

#endif
