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

#ifndef CEPH_MDS_ECOMMITTED_H
#define CEPH_MDS_ECOMMITTED_H

#include "../LogEvent.h"
#include "EMetaBlob.h"

// 主协调方用这条记录结束跨 MDS 请求在原日志段上的提交等待。
class ECommitted : public LogEvent {
public:
  // 沿用原更新的请求标识，以便从缓存索引找到当时的日志段。
  metareqid_t reqid;

  // 解码器先按事件类型构造对象，再从日志读回请求标识。
  ECommitted() : LogEvent(EVENT_COMMITTED) { }
  // 正常运行时，非恢复中的主协调方收到最后一个参与方确认后记录此请求。
  explicit ECommitted(metareqid_t r) :
    LogEvent(EVENT_COMMITTED), reqid(r) { }

  void print(std::ostream& out) const override {
    out << "ECommitted " << reqid;
  }

  // 将时间戳和请求标识写入日志，无需重复原更新的元数据。
  void encode(bufferlist &bl, uint64_t features) const override;
  // 从版本化记录恢复需要核销的请求。
  void decode(bufferlist::const_iterator &bl) override;
  void dump(Formatter *f) const override;
  static std::list<ECommitted> generate_test_instances();

  // 提交时不解除原段依赖，安全回调才移除记录并唤醒等待者。
  void update_segment() override {}
  // 重放时先从原段再从缓存删除待提交项，找不到原更新则跳过。
  void replay(MDSRank *mds) override;
};
WRITE_CLASS_ENCODER_FEATURES(ECommitted)

#endif
