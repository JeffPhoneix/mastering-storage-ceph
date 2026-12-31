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

#ifndef CEPH_MDS_EPURGE_H
#define CEPH_MDS_EPURGE_H

#include "common/config.h"
#include "include/types.h"

#include "../LogEvent.h"

// 清理完成后记录可归还的 inode 号，并关联最初登记清理任务的段。
class EPurged : public LogEvent {
public:
  // 解码前尚未指定来源段。
  EPurged() : LogEvent(EVENT_PURGED) { }
  // 复制本批区间、原段序号及归还后的分配表版本。
  EPurged(const interval_set<inodeno_t>& _inos, LogSegment::seq_t _seq, version_t iv)
    : LogEvent(EVENT_PURGED), inos(_inos), seq(_seq), inotablev(iv) {
  }
  // 把跨段关联和分配表变更放入同一条完成记录。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 取回待扣除区间和版本，供重放分别核对。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  void print(std::ostream& out) const override {
    out << "Eurged " << inos.size() << " inos, inotable v" << inotablev;
  }

  // 仅有归还区间且版本非零时才更新当前段的分配表依赖。
  void update_segment() override;
  // 原段仍在时扣除待清理区间，分配表落后时才重放归还并核对版本。
  void replay(MDSRank *mds) override;

protected:
  // 表示已完成清理的编号区间，不再需要逐个发起清理。
  interval_set<inodeno_t> inos;
  // 指向保存待清理集合的旧段，可能与本事件所在段不同。
  LogSegment::seq_t seq;
  // 归还这批编号后应达到的 InoTable 版本。
  version_t inotablev{0};
};
WRITE_CLASS_ENCODER_FEATURES(EPurged)

#endif // CEPH_MDS_EPURGE_H
