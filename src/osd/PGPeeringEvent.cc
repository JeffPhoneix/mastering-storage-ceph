// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd/PGPeeringEvent.h"
#include "include/mempool.h"
#include "messages/MOSDPGLog.h"

// 将事件类经专用分配接口申请的内存计入 OSD 的 pg_peering_evt 类别。
MEMPOOL_DEFINE_OBJECT_FACTORY(PGPeeringEvent, pg_peering_evt, osd);

// 从消息裸指针取得一份引用，让接收路径交出消息后排队的事件仍能访问日志和缺失集合。
MLogRec::MLogRec(pg_shard_t from, MOSDPGLog *msg)
  : from(from), msg(msg) {}

void MLogRec::print(std::ostream *out) const
{
  *out << "MLogRec from " << from << " ";
  msg->inner_print(*out);
}
