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

#ifndef CEPH_MDS_ETABLECLIENT_H
#define CEPH_MDS_ETABLECLIENT_H

#include "common/config.h"
#include "include/types.h"

#include "../mds_table_types.h"
#include "../LogEvent.h"

// 表客户端把收到的事务确认写入日志，恢复时据此解除原段的提交等待。
struct ETableClient : public LogEvent {
  // 指定由哪个表客户端接收重放的确认。
  __u16 table;
  // 有对应客户端时，重放仅接受确认操作码。
  __s16 op;
  // 与元数据块中登记的表事务号配对。
  version_t tid;

  // 零值仅供读取载荷前占位。
  ETableClient() : LogEvent(EVENT_TABLECLIENT), table(0), op(0), tid(0) { }
  // 收到未决事务的确认时保存表号、操作码和事务号。
  ETableClient(int t, int o, version_t ti) :
    LogEvent(EVENT_TABLECLIENT),
    table(t), op(o), tid(ti) { }

  // 编码确认键，无需再次保存表变更内容。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 读回定位原事务所需的三项信息。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<ETableClient> generate_test_instances();

  void print(std::ostream& out) const override {
    out << "ETableClient " << get_mdstable_name(table) << " " << get_mdstableserver_opname(op);
    if (tid) out << " tid " << tid;
  }  

  //void update_segment();
  // 没有对应客户端时跳过，否则从客户端和原段移除仍在等待的事务。
  void replay(MDSRank *mds) override;  
};
WRITE_CLASS_ENCODER_FEATURES(ETableClient)

#endif
