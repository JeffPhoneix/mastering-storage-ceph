// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "PaxosServiceMessage.h"
#include "include/types.h"

// OSD 在预启动阶段向监视器补取已清理快照的历史记录。
class MMonGetPurgedSnaps final : public PaxosServiceMessage {
public:
  // 起点是已覆盖的图版本，监视器从严格大于它的键开始，最多取到终点。
  epoch_t start, last;

  // 发送时使用在途请求的版本边界，默认零值供解码构造使用。
  MMonGetPurgedSnaps(epoch_t s=0, epoch_t l=0)
    : PaxosServiceMessage{MSG_MON_GET_PURGED_SNAPS, 0},
      start(s),
      last(l) {}
private:
  // 请求对象释放后，OSD 仍保留在途区间以核对应答。
  ~MMonGetPurgedSnaps() final {}

public:
  // 标识快照清理记录查询，便于与返回数据的消息区分。
  std::string_view get_type_name() const override {
    return "mon_get_purged_snaps";
  }
  // 显示两个原始端点，实际扫描不包含起点。
  void print(std::ostream& out) const override {
    out << "mon_get_purged_snaps([" << start << "," << last << "])";
  }

  // 查询只传图版本边界，无需列出池或快照编号。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 在服务头之后依次写入已覆盖版本和目标版本。
    paxos_encode();
    encode(start, payload);
    encode(last, payload);
  }
  // 恢复监视器查找清理记录所需的上下界。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 读取公共字段后才能用起点构造存储键。
    paxos_decode(p);
    decode(start, p);
    decode(last, p);
  }

private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
