// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "PaxosServiceMessage.h"

// OSD 周期性报告存活和清理进度，监视器核对在线实例及地址后才采纳。
class MOSDBeacon : public PaxosServiceMessage {
private:
  // 第三版新增发送方使用的信标周期。
  static constexpr int HEAD_VERSION = 3;
  // 保留读取第一版基础进度字段的能力。
  static constexpr int COMPAT_VERSION = 1;
public:
  // 列出本机作为主副本并参与本次统计的 PG，监视器跳过池已不存在的项。
  std::vector<pg_t> pgs;
  // 从本机映射版本开始对这些 PG 的最后干净版本取最小值，作为共同下界。
  epoch_t min_last_epoch_clean = 0;
  // 记录上次已清除快照校验的时间戳，比映射中更新时才触发扩展信息提案。
  utime_t last_purged_snaps_scrub;
  // 上报周期以秒计，超时门限取监视器配置值与两倍周期中的较大者。
  int osd_beacon_report_interval = 0;

  // 接收端用零版本构造空信标，等公共头给出发送方映射版本。
  MOSDBeacon()
    : PaxosServiceMessage{MSG_OSD_BEACON, 0,
			  HEAD_VERSION, COMPAT_VERSION}
  {}
  // OSD 持有 min_last_epoch_clean_lock 时复制下界并填充配套 PG 列表，解锁后发送。
  MOSDBeacon(epoch_t e, epoch_t min_lec, utime_t ls, int interval)
    // 公共版本 e 表示发送时所见映射，监视器按 OSD 记录该进度。
    : PaxosServiceMessage{MSG_OSD_BEACON, e,
			  HEAD_VERSION, COMPAT_VERSION},
      // 把干净版本下界、快照校验时间和发送间隔分别保存。
      min_last_epoch_clean(min_lec),
      last_purged_snaps_scrub(ls),
      osd_beacon_report_interval(interval)
  {}
  // 按版本演进顺序写入基础进度和两项扩展信息。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先传发送端映射版本，再传共享同一下界的 PG 集合。
    paxos_encode();
    encode(pgs, payload);
    // 一个下界适用于整个列表，无需逐 PG 传送版本。
    encode(min_last_epoch_clean, payload);
    // 尾部依次追加校验时间戳和以秒计的上报间隔。
    encode(last_purged_snaps_scrub, payload);
    encode(osd_beacon_report_interval, payload);
  }
  // 按头版本读取可选尾部，允许旧 OSD 继续报告基础进度。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    // 恢复发送者的映射版本及对应的 PG 列表和下界。
    paxos_decode(p);
    decode(pgs, p);
    decode(min_last_epoch_clean, p);
    // 第一版未传快照校验时间，保留默认时间值。
    if (header.version >= 2) {
      decode(last_purged_snaps_scrub, p);
    }
    // 仅第三版起能直接使用发送方的配置周期。
    if (header.version >= 3) {
      decode(osd_beacon_report_interval, p);
    } else {
      // 旧端未提供周期时清零，超时计算由监视器配置决定。
      osd_beacon_report_interval = 0;
    }
  }
  // 标识 OSD 发给监视器的周期信标。
  std::string_view get_type_name() const override { return "osd_beacon"; }
  // 将 PG 进度、校验时间和上报间隔与发送端映射版本一起展示。
  void print(std::ostream &out) const {
    out << get_type_name()
        << "(pgs " << pgs
        << " lec " << min_last_epoch_clean
        << " last_purged_snaps_scrub " << last_purged_snaps_scrub
        << " osd_beacon_report_interval " << osd_beacon_report_interval
        << " v" << version << ")";
  }
private:
  // 允许消息工厂构造由引用计数托管的信标。
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
