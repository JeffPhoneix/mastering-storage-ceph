// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MOSDFASTDISPATCHOP_H
#define CEPH_MOSDFASTDISPATCHOP_H

#include "include/types.h" // for epoch_t
#include "msg/Message.h"
#include "osd/osd_types.h" // for spg_t

// 普通快速请求先由 OSD 提取分片和两个映射版本，再交给调度器或会话等待队列。
class MOSDFastDispatchOp : public Message {
public:
  // 把具体操作码及线格式版本交给消息层，映射版本另由派生类提供。
  MOSDFastDispatchOp(int t, int version, int compat_version)
    : Message{t, version, compat_version}
  {}
  // 发送方的 OSDMap 版本随首次入队项传递，PG 还据此剔除旧区间的副本消息。
  virtual epoch_t get_map_epoch() const = 0;
  // 未单列下限时要求追到发送版本，覆盖此方法的消息须满足下限不高于发送版本。
  virtual epoch_t get_min_epoch() const {
    // PG 若落后就按来源暂存请求，同源队首达标后整组逆序插到队首，出队时逐条复查。
    return get_map_epoch();
  }
  // 返回消息指定的 PG 和分片号，旧连接可能需在会话锁内按映射修正分片后再入队。
  virtual spg_t get_spg() const = 0;
};

#endif
