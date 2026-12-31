// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>

#include "rgw_datalog.h"

namespace bc = boost::container;

namespace ceph { class Formatter; }
class JSONObj;

class RGWCoroutine;
class RGWHTTPManager;
class RGWRESTConn;

struct rgw_data_notify_entry;

// json encoder and decoder for notify v1 API
// 对端拒绝 notify2 方法时，发送方用此视图生成旧版请求。
struct rgw_data_notify_v1_encoder {
  // 借用按数据日志分片分组的通知，编码期间由发送方保有集合。
  const bc::flat_map<int, bc::flat_set<rgw_data_notify_entry>>& shards;
};
// 保留分片编号，桶分片条目降为不带代号的字符串。
void encode_json(const char *name, const rgw_data_notify_v1_encoder& e,
                 ceph::Formatter *f);
// 旧版接收端通过此适配器构造同步线程所需的通知表。
struct rgw_data_notify_v1_decoder {
  // 直接写入调用者的表，已解出的分片无需再复制。
  bc::flat_map<int, bc::flat_set<rgw_data_notify_entry>>& shards;
};
// 将同一分片的旧键恢复为第零代通知并去重。
void decode_json_obj(rgw_data_notify_v1_decoder& d, JSONObj *obj);
