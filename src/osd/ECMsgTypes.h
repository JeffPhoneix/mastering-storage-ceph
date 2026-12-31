// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef ECBMSGTYPES_H
#define ECBMSGTYPES_H

#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "osd_types.h"
#include "include/buffer.h"
#include "os/ObjectStore.h"
#include "boost/tuple/tuple.hpp"

// 主分片为每个目的分片封装一份写事务及同步 PG 状态所需的日志。
struct ECSubWrite {
  // 指明发起写入的 OSD 和分片，供接收端回送确认。
  pg_shard_t from;
  // 同一次写的各分片回执用此编号归入同一在途操作。
  ceph_tid_t tid;
  // 保留原请求身份，区别于后端为这次分发分配的编号。
  osd_reqid_t reqid;
  // 接收端按目标对象查询本地缺失记录。
  hobject_t soid;
  // 非主分片用发送方提供的 PG 统计更新本地视图。
  pg_stat_t stats;
  // 只携带目的分片应执行的存储操作，允许为空。
  ObjectStore::Transaction t;
  // 非零写版本在事务排队后用于报告已应用，单纯推动前滚时为零。
  eversion_t at_version;
  // 指示接收端可以裁剪到的日志位置。
  eversion_t trim_to;
  // 为日志前滚提供已提交边界，可与裁剪点不同。
  eversion_t pg_committed_to;
  // 同一事务可能涉及多个对象，接收端还需据此更新缺失状态。
  std::vector<pg_log_entry_t> log_entries;
  // 把新临时对象纳入后端跟踪，便于后续清理。
  std::set<hobject_t> temp_added;
  // 退出跟踪的临时对象在不收数据事务时也需要清理。
  std::set<hobject_t> temp_removed;
  // 仅在命中集历史变化时附带新状态。
  std::optional<pg_hit_set_history_t> updated_hit_set_history;
  // 有值时接收端同步迁移进度所到达的对象。
  std::optional<hobject_t> migration_watermark;
  // 为真时按回填或异步恢复路径记日志，不能假定已应用数据事务。
  bool backfill_or_async_recovery = false;
  // 预留待解码的请求，编号由报文填入。
  ECSubWrite() : tid(0) {}
  // 将分片专属事务与本次分发共用的日志和版本信息装入消息。
  ECSubWrite(
    pg_shard_t from,
    ceph_tid_t tid,
    osd_reqid_t reqid,
    hobject_t soid,
    const pg_stat_t &stats,
    const ObjectStore::Transaction &t,
    eversion_t at_version,
    eversion_t trim_to,
    eversion_t pg_committed_to,
    std::vector<pg_log_entry_t> log_entries,
    std::optional<pg_hit_set_history_t> updated_hit_set_history,
    const std::set<hobject_t> &temp_added,
    const std::set<hobject_t> &temp_removed,
    std::optional<hobject_t> migration_watermark,
    bool backfill_or_async_recovery)
    : from(from), tid(tid), reqid(reqid),
      soid(soid), stats(stats), t(t),
      at_version(at_version),
      trim_to(trim_to), pg_committed_to(pg_committed_to),
      log_entries(log_entries),
      temp_added(temp_added),
      temp_removed(temp_removed),
      updated_hit_set_history(updated_hit_set_history),
      migration_watermark(migration_watermark),
      backfill_or_async_recovery(backfill_or_async_recovery)
    {}
  // 将写请求交给消息对象，大容器通过交换转移。
  void claim(ECSubWrite &other) {
    // 复制来源和请求身份，使接收方能将回执关联到原操作。
    from = other.from;
    tid = other.tid;
    reqid = other.reqid;
    soid = other.soid;
    stats = other.stats;
    // 交换后原请求持有本对象原来的事务。
    t.swap(other.t);
    // 版本边界必须与刚接手的事务相匹配。
    at_version = other.at_version;
    trim_to = other.trim_to;
    pg_committed_to = other.pg_committed_to;
    // 连同日志转移临时对象的增删集合。
    log_entries.swap(other.log_entries);
    temp_added.swap(other.temp_added);
    temp_removed.swap(other.temp_removed);
    // 保留可选状态及恢复标志，避免用事务大小推断写入模式。
    updated_hit_set_history = other.updated_hit_set_history;
    migration_watermark = other.migration_watermark;
    backfill_or_async_recovery = other.backfill_or_async_recovery;
  }
  // 用默认特性将整个请求写入单个缓冲区。
  void encode(ceph::buffer::list &bl) const;
  // 单缓冲区编码也可指定对端特性。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 支持分离时把事务数据写入第二个缓冲区。
  void encode(ceph::buffer::list &p_bl,
	      ceph::buffer::list &d_bll,
	      uint64_t features=0) const;
  // 以同一个游标消费连续存放的请求。
  void decode(ceph::buffer::list::const_iterator &bl);
  // 按报文版本决定是否从独立数据段读取事务内容。
  void decode(ceph::buffer::list::const_iterator &p_bl,
	      ceph::buffer::list::const_iterator &d_bl);
  void dump(ceph::Formatter *f) const;
  static std::list<ECSubWrite> generate_test_instances();
private:
  // no outside copying -- slow
  ECSubWrite(ECSubWrite& other);
  const ECSubWrite& operator=(const ECSubWrite& other);
};

WRITE_CLASS_ENCODER_OPTIONAL_FEATURES(ECSubWrite)

// 分片回执向主端报告该次写的执行阶段。
struct ECSubWriteReply {
  // 标识应更新持久化进度的分片。
  pg_shard_t from;
  // 主端据此查找等待提交的写操作。
  ceph_tid_t tid;
  // 携带注册提交回调时取得的完整版本，供主端更新对端落盘进度。
  eversion_t last_complete;
  // 优化后端仅在此标志为真时扣减待提交数。
  bool committed;
  // 表示已应用，提交回调可同时置位两个标志。
  bool applied;
  // 未填充的回执不确认任何执行阶段。
  ECSubWriteReply() : tid(0), committed(false), applied(false) {}
  // 将进度与两种确认标志一起传回主端。
  void encode(ceph::buffer::list &bl) const;
  // 恢复分片身份和阶段供写流水线记账。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<ECSubWriteReply> generate_test_instances();
};
WRITE_CLASS_ENCODER(ECSubWriteReply)

// 将一批对象在同一分片上的读取需求合成一次子请求。
struct ECSubRead {
  // 指明结果应返回的请求分片。
  pg_shard_t from;
  // 关联同一轮读取发往不同分片的请求。
  ceph_tid_t tid;
  // 每段依次给出分片内字节偏移、字节长度和读访问提示。
  std::map<hobject_t, std::list<boost::tuple<uint64_t, uint64_t, uint32_t> >> to_read;
  // 单独列出需要扩展属性的对象，允许只取元数据。
  std::set<hobject_t> attrs_to_read;
  // 每对整数表示起始子块编号和连续子块数。
  std::map<hobject_t, std::vector<std::pair<int, int>>> subchunks;
  // 恢复时可单独请求对象的 OMAP 头。
  std::set<hobject_t> omap_headers_to_read;
  // 每个对象给出要跳过的上次末键及本批键值的字节预算。
  std::map<hobject_t, std::pair<std::string, uint64_t>> omap_read_from;
  /**
    * Calculate the cost of the SubOp read operation for mClock scheduler.
    *
    * @param *cct: *CephContext
    * @param pair<int, int>&: subchunk_count and subchunk_size
    * @return uint64_t - Cost of EC SubOpRead (size in Bytes)
    */
  // 按调度器及子块布局估算本次分片读的字节成本。
  uint64_t cost(CephContext *cct, std::pair<int, int>& subchunk_info);
  // 根据对端是否接受访问提示选择读区间格式。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 将不同版本的读请求还原为后端使用的区间和子块列表。
  void decode(ceph::buffer::list::const_iterator &bl);
  void dump(ceph::Formatter *f) const;
  static std::list<ECSubRead> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(ECSubRead)

// 一次子读可同时返回部分对象的数据和其他对象的错误。
struct ECSubReadReply {
  // 标明数据来自哪个分片，供主端统计可解码的输入。
  pg_shard_t from;
  // 沿用子读请求的编号，定位等待这些数据的读取操作。
  ceph_tid_t tid;
  // 按对象保留每段的分片字节偏移和实际读回的内容。
  std::map<hobject_t, std::list<std::pair<uint64_t, ceph::buffer::list> >> buffers_read;
  // 属性名映射到原始值，与对象数据分开返回。
  std::map<hobject_t, std::map<std::string, ceph::buffer::list, std::less<>>> attrs_read;
  // 按对象记录此分片的错误，主端还需判断其他分片是否足够。
  std::map<hobject_t, int> errors;
  // 只为已取得头部的对象携带 OMAP 头。
  std::map<hobject_t, ceph::buffer::list> omap_headers_read;
  // 按键排序保留本批结果，末键可用于下一批续读。
  std::map<hobject_t, std::map<std::string, ceph::buffer::list>> omap_entries_read;
  // 为真表示该对象无需继续请求 OMAP 键值。
  std::map<hobject_t, bool> omaps_complete;
  // 以默认版本连续保存整个回复。
  void encode(ceph::buffer::list &bl) const;
  // 支持分离时只将区间内容送入数据段。
  void encode(ceph::buffer::list &p_bl,
	      ceph::buffer::list &d_pl,
	      uint64_t features=0) const;
  // 从连续缓冲区恢复读结果。
  void decode(ceph::buffer::list::const_iterator &bl);
  // 按元数据段声明的顺序和长度消费独立数据段。
  void decode(ceph::buffer::list::const_iterator &p_bl,
	      ceph::buffer::list::const_iterator &d_pl);
  void dump(ceph::Formatter *f) const;
  static std::list<ECSubReadReply> generate_test_instances();
};
WRITE_CLASS_ENCODER(ECSubReadReply)

std::ostream &operator<<(
  std::ostream &lhs, const ECSubWrite &rhs);
std::ostream &operator<<(
  std::ostream &lhs, const ECSubWriteReply &rhs);
std::ostream &operator<<(
  std::ostream &lhs, const ECSubRead &rhs);
std::ostream &operator<<(
  std::ostream &lhs, const ECSubReadReply &rhs);

template <> struct fmt::formatter<ECSubWrite> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ECSubWriteReply> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ECSubRead> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ECSubReadReply> : fmt::ostream_formatter {};

#endif
