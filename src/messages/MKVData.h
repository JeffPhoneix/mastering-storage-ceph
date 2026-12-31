// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"

// KVMonitor 按订阅前缀推送键值快照或合并后的增量，管理器据此推进订阅版本。
class MKVData : public Message {
public:
  // 第 1 版同时支持全量和增量，两者由载荷中的标志区分。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 表示本次更新覆盖到的服务版本，即使没有匹配键也能推进订阅。
  version_t version;
  // 订阅名去掉 kv: 后的匹配前缀，表内仍保存完整键名。
  std::string prefix;
  // 只有订阅起点非零且晚于最早保留版本时才发送增量，否则回退到全量。
  bool incremental = false;

  // use transparent comparator so we can lookup in it by std::string_view keys
  // 同一键只保留最后一次变化，缺少可选值表示删除，有值的空缓冲区仍表示写入。
  std::map<std::string,std::optional<bufferlist>,std::less<>> data;

  // 默认构造全量更新，发送端根据可回读的历史范围决定是否改为增量。
  MKVData() : Message{MSG_KV_DATA, HEAD_VERSION, COMPAT_VERSION} { }

  std::string_view get_type_name() const override {
    return "kv_data";
  }
  void print(std::ostream& o) const override {
    o << "kv_data(v" << version
      << " prefix " << prefix << ", "
      << (incremental ? "incremental, " : "full, ")
      << data.size() << " keys" << ")";
  }

  // 先恢复订阅范围和进度，再解析这次覆盖的键值。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 管理器用版本和前缀更新对应订阅，即使下方数据表为空。
    decode(version, p);
    decode(prefix, p);
    // 标志决定非空更新如何应用，增量中没有出现的键保留原值。
    decode(incremental, p);
    decode(data, p);
  }

  // 把订阅元数据和键值变更按统一格式交给订阅者。
  void encode_payload(uint64_t) override {
    using ceph::encode;
    // 写入截止版本和前缀，标明这批数据对应哪个订阅。
    encode(version, payload);
    encode(prefix, payload);
    // 在键值表前写更新方式，表中每个可选值独立表达写入或删除。
    encode(incremental, payload);
    encode(data, payload);
  }
};
