// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "messages/MOSDPeeringOp.h"
#include "osd/PGPeeringEvent.h"

// 主分片在 Peering 期间通过单分片通知收集候选副本的状态及历史。
class MOSDPGNotify2 final : public MOSDPeeringOp {
private:
  // 单分片通知从第 1 版开始单独编码路由目标。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

public:
  // 接收方的 PG 分片，由通知中的基础 PG 和目标分片号组成。
  spg_t spgid;
  // 发送方摘要、过去区间以及两个纪元都随通知传递。
  pg_notify_t notify;

  // 向 OSD 返回事件应排入的目标分片。
  spg_t get_spg() const override {
    return spgid;
  }
  // 通知实际发出时的映射可能已经晚于查询。
  epoch_t get_map_epoch() const override {
    return notify.epoch_sent;
  }
  // 保留原查询纪元，供接收端识别上一次 Peering 发起的查询。
  epoch_t get_min_epoch() const override {
    return notify.query_epoch;
  }

  // 构造需要 PG 的事件，并附上本地缺失时可用的创建资料。
  PGPeeringEvent *get_event() override {
    return new PGPeeringEvent(
      // 两个纪元分别参与过期判断，不能只检查较新的发送纪元。
      notify.epoch_sent,
      notify.query_epoch,
      MNotifyRec(
	spgid,
	// 来源 OSD 取自消息，来源分片取自通知。
	pg_shard_t(get_source().num(), notify.from),
	// 除通知内容外还传递连接特性，Crimson 取保存值，经典 OSD 从连接读取。
	notify,
#ifdef WITH_CRIMSON
	features
#else
	get_connection()->get_features()
#endif
      ),
      // 事件要求有 PG，创建资料的所有权交给事件。
      true,
      new PGCreateInfo(
	spgid,
	// 单条通知用发送纪元构造创建资料，旧批量通知路径用查询纪元。
	notify.epoch_sent,
	notify.info.history,
	notify.past_intervals,
	// 标记历史来自对端 OSD，区别于监视器下发的创建指令。
	false));
  }

  // 接收时建立单条通知对象，随后由解码填充。
  MOSDPGNotify2() : MOSDPeeringOp{MSG_OSD_PG_NOTIFY2,
				  HEAD_VERSION, COMPAT_VERSION} {
    // 将单分片通知设为高优先级。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }
  // 发送时分别保存接收目标与通报方的完整状态。
  MOSDPGNotify2(
    spg_t s,
    pg_notify_t n)
    : MOSDPeeringOp{MSG_OSD_PG_NOTIFY2, HEAD_VERSION, COMPAT_VERSION},
      spgid(s),
      notify(n) {
    // 主动构造的通知同样按高优先级发送。
    set_priority(CEPH_MSG_PRIO_HIGH);
  }

private:
  // 事件复制通知及历史后不再依赖消息自身。
  ~MOSDPGNotify2() final {}

public:
  std::string_view get_type_name() const override {
    return "pg_notify2";
  }
  void inner_print(std::ostream& out) const override {
    out << spgid << " " << notify;
  }

  // 将路由目标置于通知前，通知内部保留自身的分片方向。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(spgid, payload);
    encode(notify, payload);
  }
  // 按相同顺序取回目标以及构造事件所需的全部通知字段。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(spgid, p);
    decode(notify, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
