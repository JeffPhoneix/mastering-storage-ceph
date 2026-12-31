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

#ifndef CEPH_MDS_ETABLESERVER_H
#define CEPH_MDS_ETABLESERVER_H

#include "common/config.h"
#include "include/types.h"

#include "../mds_table_types.h"
#include "../LogEvent.h"

// 表服务端按版本顺序记录事务阶段和自身发起的更新。
struct ETableServer : public LogEvent {
  // 选择目标表服务端，也是段内表版本的索引。
  __u16 table;
  // 区分准备、提交、回滚及服务端更新，未知值按损坏处理。
  __s16 op;
  // 准备请求在发起方的编号，后续提交和回滚用事务号关联。
  uint64_t reqid;
  // 发起准备的 MDS，后续阶段可使用无来源标记。
  mds_rank_t bymds;
  // 准备或服务端更新所需的表专用变更载荷。
  bufferlist mutation;
  // 提交或回滚时用它定位先前准备的事务。
  version_t tid;
  // 本次操作完成后的表版本，与跨阶段不变的事务号分开。
  version_t version;

  // 解码前将来源置为无效编号，避免误指向零号节点。
  ETableServer() : LogEvent(EVENT_TABLESERVER), table(0), op(0),
		   reqid(0), bymds(MDS_RANK_NONE), tid(0), version(0) { }
  // 先确定阶段和目标版本，需要变更载荷的调用者再填入内容。
  ETableServer(int t, int o, uint64_t ri, mds_rank_t m, version_t ti, version_t v) :
    LogEvent(EVENT_TABLESERVER),
    table(t), op(o), reqid(ri), bymds(m), tid(ti), version(v) { }

  // 编码请求来源、事务键、表版本和操作所需的数据。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 恢复阶段参数，具体变更由对应表服务端解释。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<ETableServer> generate_test_instances();

  void print(std::ostream& out) const override {
    out << "ETableServer " << get_mdstable_name(table) 
	<< " " << get_mdstableserver_opname(op);
    if (reqid) out << " reqid " << reqid;
    if (bymds >= 0) out << " mds." << bymds;
    if (tid) out << " tid " << tid;
    if (version) out << " version " << version;
    if (mutation.length()) out << " mutation=" << mutation.length() << " bytes";
  }  

  // 按表记录本段要求保存到的版本。
  void update_segment() override;
  // 无服务端或版本已覆盖时跳过，否则要求恰好衔接上一版本再执行。
  void replay(MDSRank *mds) override;  
};
WRITE_CLASS_ENCODER_FEATURES(ETableServer)

#endif
