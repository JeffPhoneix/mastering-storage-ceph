// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"
#include "osd/osd_types.h"

/*
 * PGCreate2 - instruct an OSD to create some pgs
 */

// 监视器按接收 OSD 汇集待创建的 PG，接收端逐个核对历史并排入创建事件。
class MOSDPGCreate2 final : public Message {
public:
  // 第 2 版追加历史表，仍能读取只含创建清单的第 1 版。
  static constexpr int HEAD_VERSION = 2;
  static constexpr int COMPAT_VERSION = 1;

  // 本批创建事件使用的映射纪元，单个 PG 的初始创建纪元可更早。
  epoch_t epoch = 0;
  // 按目标分片保存创建纪元和监视器记录的创建时间戳。
  std::map<spg_t,std::pair<epoch_t,utime_t>> pgs;
  // 用同一个分片键关联历史与过去的映射区间，经典 OSD 会跳过缺少此项的 PG。
  std::map<spg_t,std::pair<pg_history_t,PastIntervals>> pg_extra;

  // 接收端在解析版本前先构造两张空表。
  MOSDPGCreate2()
    : Message{MSG_OSD_PG_CREATE2, HEAD_VERSION, COMPAT_VERSION} {}
  // 监视器以 creating_pgs_epoch 标记本批，再逐项填入创建资料。
  MOSDPGCreate2(epoch_t e)
    : Message{MSG_OSD_PG_CREATE2, HEAD_VERSION, COMPAT_VERSION},
      epoch(e) { }
private:
  // 事件取得所需历史后，接收端即可释放原消息引用。
  ~MOSDPGCreate2() final {}

public:
  std::string_view get_type_name() const override {
    return "pg_create2";
  }
  void print(std::ostream& out) const override {
    out << "pg_create2(e" << epoch << " " << pgs << ")";
  }

  // 保留旧版的纪元和清单前缀，再附加 Peering 所需的历史。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(epoch, payload);
    encode(pgs, payload);
    // 仅有创建历史的条目才由监视器加入这张表。
    encode(pg_extra, payload);
  }
  // 按消息版本决定是否还有第二张表可读。
  void decode_payload() override {
    auto p = payload.cbegin();
    using ceph::decode;
    // 先读整批纪元，接收端还会用它检查历史区间的上界。
    decode(epoch, p);
    decode(pgs, p);
    // 旧版到清单为止，能解码并不意味着已有足够历史来创建 PG。
    if (header.version >= 2) {
      decode(pg_extra, p);
    }
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
