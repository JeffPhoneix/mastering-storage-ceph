// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/net/Connection.h"
#include "crimson/osd/osd_operation.h"
#include "crimson/common/type_helpers.h"
#include "messages/MOSDRepOpReply.h"

namespace ceph {
  class Formatter;
}

namespace crimson::osd {

class ShardServices;

class OSD;
class PG;

// 主副本在 PG 所属核接收复制确认，直接查找在途事务。
class ReplicatedRequestReply final
  : public OperationT<ReplicatedRequestReply>,
    public RemoteOperation
{
public:
  // 单独统计确认消息与复制请求的跨核分派。
  static constexpr OperationTypeCode type =
    OperationTypeCode::replicated_request_reply;
  // 保存回包连接和等待补全解码的确认消息。
  ReplicatedRequestReply(crimson::net::ConnectionRef&&, Ref<MOSDRepOpReply>&&);

  void print(std::ostream &) const final;
  void dump_detail(ceph::Formatter* f) const final;

  // 从应答取目标 PG 分片，快速入口据此查现有核映射。
  spg_t get_pgid() const {
    return req->get_spg();
  }

  // 把确认交给 PG 后即可结束本次分派，聚合等待由后端持有。
  seastar::future<> with_pg(
    ShardServices &shard_services, Ref<PG> pg);

  // 向跨核移交代码提供源核阶段的完成接口。
  PipelineHandle &get_handle() { return handle; }
private:
  // 供分派器移交使用，回包本身不进入副本写管线。
  PipelineHandle handle;
  // 持有事务编号、来源分片和对端落盘进度所在的消息。
  Ref<MOSDRepOpReply> req;
};

}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::osd::ReplicatedRequestReply> : fmt::ostream_formatter {};
#endif
