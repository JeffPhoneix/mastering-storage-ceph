// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef MOSDRECOVERYDELETEREPLY_H
#define MOSDRECOVERYDELETEREPLY_H

#include "MOSDFastDispatchOp.h"

// 经典 OSD 等整批删除回调汇合后回复，汇合结果为 -EAGAIN 时放弃本次回复。
class MOSDPGRecoveryDeleteReply : public MOSDFastDispatchOp {
public:
  // 回包使用第二版格式并声明第一版兼容级别。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  // 执行删除的副本分片，主分片据此更新该副本的缺失记录。
  pg_shard_t from;
  // 回包指向请求发起者的 PG 分片。
  spg_t pgid;
  // 沿用请求的地图版本，使迟到的确认仍受原请求所在区间约束。
  epoch_t map_epoch = 0;
  // 保留原请求的最低地图要求。
  epoch_t min_epoch = 0;
  // 逐项回送对象和恢复版本，主分片还要核对本地和其余副本是否仍缺该对象。
  std::list<std::pair<hobject_t, eversion_t> > objects;

  // 供接收端用请求时的 epoch 判断确认是否过期。
  epoch_t get_map_epoch() const override {
    return map_epoch;
  }
  // 分派回包时沿用请求的地图下限。
  epoch_t get_min_epoch() const override {
    return min_epoch;
  }
  // 把确认交给跟踪这次恢复的主分片。
  spg_t get_spg() const override {
    return pgid;
  }

  // 后端先创建空回包并复制请求信息，再将发送动作交给完成回调。
  MOSDPGRecoveryDeleteReply()
    : MOSDFastDispatchOp{MSG_OSD_PG_RECOVERY_DELETE_REPLY, HEAD_VERSION, COMPAT_VERSION}
  {}

  // 回包将 PG 号和分片号分开存放，不能按删除请求的布局读入。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 先恢复基础 PG 号及原请求的两个版本。
    decode(pgid.pgid, p);
    decode(map_epoch, p);
    decode(min_epoch, p);
    // 主分片逐项核销缺失，只有本地及所有参与恢复的对端都不再缺该对象才调用 on_global_recover。
    decode(objects, p);
    // 列表后才是目标分片号和执行删除的副本身份。
    decode(pgid.shard, p);
    decode(from, p);
  }

  // 编码整批确认，协议中没有逐对象的错误码。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 以主分片所属的 PG 号开头，随后回显原请求的地图范围。
    encode(pgid.pgid, payload);
    encode(map_epoch, payload);
    encode(min_epoch, payload);
    // 保留每项版本，供 on_peer_recover 更新对应分片的恢复进度。
    encode(objects, payload);
    // 尾部依次标识接收确认的分片与发出确认的副本。
    encode(pgid.shard, payload);
    encode(from, payload);
  }

  void print(std::ostream& out) const override {
    out << "MOSDPGRecoveryDeleteReply(" << pgid
        << " e" << map_epoch << "," << min_epoch << " " << objects << ")";
  }

  std::string_view get_type_name() const override { return "recovery_delete_reply"; }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};

#endif
