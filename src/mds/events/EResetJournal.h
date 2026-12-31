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


#ifndef CEPH_MDS_ERESETJOURNAL_H
#define CEPH_MDS_ERESETJOURNAL_H

#include "../LogEvent.h"
#include "../SegmentBoundary.h"

// generic log event
// 用重置事件重新建立重放起点，并恢复本节点负责的基础目录。
class EResetJournal : public LogEvent, public SegmentBoundary {
 public:
  // 重置标记无需附带旧的子树图。
  EResetJournal() : LogEvent(EVENT_RESETJOURNAL) { }
  // 不持有额外的缓存对象或回调。
  ~EResetJournal() override {}

  // 允许重放从重置处开始接收后续日志事件。
  bool is_major_segment_boundary() const override {
    return true;
  }

  // 重置载荷仅记录时间戳，不写入段序号。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 读回时间戳，段序号缺省时由重放循环使用事件位置。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<EResetJournal> generate_test_instances();
  void print(std::ostream& out) const override {
    out << "EResetJournal";
  }

  // 清空会话、重置编号表并重算权威位，仅根节点接管文件系统根目录。
  void replay(MDSRank *mds) override;
};
WRITE_CLASS_ENCODER_FEATURES(EResetJournal)

#endif
