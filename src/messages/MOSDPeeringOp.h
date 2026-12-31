// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"
#include "osd/osd_types.h"

// 单个 PG 的对等状态事件由具体消息构造，调度队列接管事件引用。
class PGPeeringEvent;

// OSD 在普通请求建档前识别此类消息，验证 OSD 来源后直接投递 PGPeeringItem。
class MOSDPeeringOp : public Message {
public:
  // 把具体对等消息的类型和线格式版本传给消息层。
  MOSDPeeringOp(int t, int version, int compat_version)
    : Message{t, version, compat_version} {}

  void print(std::ostream& out) const override final {
    out << get_type_name() << "("
	<< get_spg() << " ";
    inner_print(out);
    out << " e" << get_map_epoch() << "/" << get_min_epoch() << ")";
  }

  // 指定事件所属 PG 分片，作为调度和等待队列的定位依据。
  virtual spg_t get_spg() const = 0;
  // 给出发送方映射版本，具体事件还会携带自身的发送版本供排队。
  virtual epoch_t get_map_epoch() const = 0;
  // 由派生类说明事件所依赖的起始版本，例如 PG 日志回复关联的查询版本。
  virtual epoch_t get_min_epoch() const = 0;
  // 返回新建事件供 PGPeeringEventRef 接管，分派器随后释放收到的消息引用。
  virtual PGPeeringEvent *get_event() = 0;
  virtual void inner_print(std::ostream& out) const = 0;

// Crimson 单独维护连接，操作开始时须把协商特性保存在消息中供后续使用。
#ifdef WITH_CRIMSON
  // In crimson, conn is independently maintained outside Message.
  // Instead of get features from the connection later, set features at
  // the start of the operation.
  void set_features(uint64_t _features) {
    features = _features;
  }

protected:
  uint64_t features;
#endif
};
