// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_MPGSTATS_H
#define CEPH_MPGSTATS_H

#include <map>

#include "common/Formatter.h"
#include "osd/osd_types.h"
#include "messages/PaxosServiceMessage.h"

// OSD 经管理器会话上报统计，管理器按当前 OSDMap 检查来源并合并有效数据。
class MPGStats final : public PaxosServiceMessage {
  // 第二版在原有统计后追加按池统计。
  static constexpr int HEAD_VERSION = 2;
  // 第一版仍可提供 OSD 和 PG 两级数据。
  static constexpr int COMPAT_VERSION = 1;

public:
  // 记录上报 OSD 所属的集群标识。
  uuid_d fsid;
  // 按 PG 标识收集本机主副本的统计，每项有自己的报告时期和序号。
  std::map<pg_t, pg_stat_t> pg_stat;
  // 该 OSD 的容量与性能快照，管理器对仍在映射中但已标为 out 的 OSD 只保留序号并清空统计值。
  osd_stat_t osd_stat;
  // 以池编号为键保存本机存储统计，管理器再结合来源 OSD 编号区分贡献。
  std::map<int64_t, store_statfs_t> pool_stat;
  // 采集时本机所见的映射时期，管理器过滤旧 PG 报告时另看各项的报告时期。
  epoch_t epoch = 0;

  // 解码用空报告，不通过服务公共版本传递映射进度。
  MPGStats() : PaxosServiceMessage{MSG_PGSTATS, 0, HEAD_VERSION, COMPAT_VERSION} {}
  // 采集方在持有映射读锁时填入集群和时期，随后补齐各级统计。
  MPGStats(const uuid_d& f, epoch_t e)
    : PaxosServiceMessage{MSG_PGSTATS, 0, HEAD_VERSION, COMPAT_VERSION},
      // 将采集上下文保存在正文，公共服务版本保持为零。
      fsid(f),
      epoch(e)
  {}

private:
  // 最后一个消息引用释放时回收尚未移交的统计容器。
  ~MPGStats() final {}

public:
  // 区分统计上报与独立的统计确认消息。
  std::string_view get_type_name() const override { return "pg_stats"; }
  // 摘要中的序号来自 OSD 统计，末尾版本来自服务头。
  void print(std::ostream& out) const override {
    out << "pg_stats(" << pg_stat.size() << " pgs seq " << osd_stat.seq << " v " << version << ")";
  }
  void dump_stats(ceph::Formatter *f) const {
    f->open_object_section("stats");
    {
      f->open_array_section("pg_stat");
      for(const auto& [_pg, _stat] : pg_stat) {
        f->open_object_section("pg_stat");
        _pg.dump(f);
        _stat.dump(f);
        f->close_section();
      }
      f->close_section();

      f->dump_object("osd_stat", osd_stat);

      f->open_array_section("pool_stat");
      for(const auto& [_id, _stat] : pool_stat) {
        f->open_object_section("pool");
        f->dump_int("poolid", _id);
        _stat.dump(f);
        f->close_section();
      }
      f->close_section();
    }
    f->close_section();
  }

  // 保留旧统计布局，在末尾追加可按连接特性编码的池数据。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先写服务公共字段和报告所属集群。
    paxos_encode();
    encode(fsid, payload);
    // OSD 统计按连接能力编码，随后写以 PG 标识为键的明细。
    encode(osd_stat, payload, features);
    encode(pg_stat, payload);
    // 正文单列采集时期，旧时间字段仍以默认时间占位。
    encode(epoch, payload);
    encode(utime_t{}, payload);
    // 将新增池表放在尾部，使旧布局的字段偏移保持不变。
    encode(pool_stat, payload, features);
  }
  // 恢复各层统计，并在交给管理器前补齐旧发送端缺省的计数。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 读过服务公共头与集群标识后才能取得 OSD 汇总。
    paxos_decode(p);
    decode(fsid, p);
    decode(osd_stat, p);
    // 旧发送端未设置贡献者数量时按单个 OSD 计，避免汇总时漏计。
    if (osd_stat.num_osds == 0) {
      // for the benefit of legacy OSDs who don't set this field
      osd_stat.num_osds = 1;
    }
    // 先读逐 PG 报告，再读本批次共有的映射时期。
    decode(pg_stat, p);
    decode(epoch, p);
    // 消费不再使用的时间字段，使游标对准可选池表。
    utime_t dummy;
    decode(dummy, p);
    // 第一版到时间字段即结束，只有第二版及以后才读取按池统计。
    if (header.version >= 2)
      decode(pool_stat, p);
  }
};

#endif
