// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>

#include "common/ceph_time.h"

// 保存元数据同步全局阶段以及当前消费的日志周期。
struct rgw_meta_sync_info {
  // 全局阶段决定是否还需建立全量索引，分片另有各自的阶段。
  enum SyncState {
    // 尚未完成同步初始化。
    StateInit = 0,
    // 正在为各分片收集需要全量复制的条目。
    StateBuildingFullSyncMaps = 1,
    // 已可调度各分片，分片自身仍可能处于全量阶段。
    StateSync = 2,
  };

  // 按固定宽度保存全局阶段的数值。
  uint16_t state;
  // 元数据日志分片总数，用于规划分片任务和交接游标。
  uint32_t num_shards;
  // 当前日志所属周期的标识，用于校验历史中同代的记录。
  std::string period; //< period id of current metadata log
  // 领域代次定位跨周期历史，区别于同一周期内的修订号。
  epoch_t realm_epoch = 0; //< realm epoch of period

  // 把阶段与日志身份编码到同一份全局状态中。
  void encode(bufferlist& bl) const {
    // 第二版保留第一版的阶段和分片数字段顺序。
    ENCODE_START(2, 1, bl);
    encode(state, bl);
    encode(num_shards, bl);
    // 新增的周期标识和领域代次配对保存。
    encode(period, bl);
    encode(realm_epoch, bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复两版共有字段，再按版本读取日志身份。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(state, bl);
    decode(num_shards, bl);
    // 第一版不覆盖周期字段，新对象保持空标识和零代次。
    if (struct_v >= 2) {
      decode(period, bl);
      decode(realm_epoch, bl);
    }
    DECODE_FINISH(bl);
  }

  // 从服务返回的结构化数据恢复全局同步信息。
  void decode_json(JSONObj *obj);
  void dump(Formatter *f) const;
  static std::list<rgw_meta_sync_info> generate_test_instances();

  // 新状态从初始化阶段开始，分片数尚未确定。
  rgw_meta_sync_info() : state((int)StateInit), num_shards(0) {}
};
WRITE_CLASS_ENCODER(rgw_meta_sync_info)

// 一个元数据日志分片的恢复位置，游标含义随阶段切换。
struct rgw_meta_sync_marker {
  // 每个分片独立完成从全量索引到增量日志的交接。
  enum SyncState {
    // 先遍历预建的全量条目索引。
    FullSync = 0,
    // 随后按元数据日志位置继续消费。
    IncrementalSync = 1,
  };
  // 持久化的阶段决定如何解释当前位置。
  uint16_t state;
  // 全量时为索引位置，增量时为该分片的日志标记。
  std::string marker;
  // 初始化时保存的日志起点，完成全量后移入当前游标。
  std::string next_step_marker;
  // 构建全量索引时统计的本分片条目总数。
  uint64_t total_entries;
  // 全量扫描已记录的条目位置，恢复计数时使用。
  uint64_t pos;
  // 跟随进度更新的实时时间戳，不作为条目序号。
  real_time timestamp;
  // 标识游标所属领域代次，切换周期时需核对后才能复用。
  epoch_t realm_epoch{0}; //< realm_epoch of period marker

  // 新分片从全量阶段和零计数开始。
  rgw_meta_sync_marker() : state(FullSync), total_entries(0), pos(0) {}

  // 连同预留的增量起点保存当前阶段，供重启后继续交接。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(state, bl);
    // 两个游标用途不同，必须按相同次序解码。
    encode(marker, bl);
    encode(next_step_marker, bl);
    encode(total_entries, bl);
    encode(pos, bl);
    encode(timestamp, bl);
    // 第二版在原有时间戳后追加领域代次。
    encode(realm_epoch, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复分片阶段、两个游标和进度计数。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(state, bl);
    decode(marker, bl);
    decode(next_step_marker, bl);
    decode(total_entries, bl);
    decode(pos, bl);
    decode(timestamp, bl);
    // 旧格式不含代次，解码到新对象时保持零值。
    if (struct_v >= 2) {
      decode(realm_epoch, bl);
    }
    DECODE_FINISH(bl);
  }

  // 从结构化同步响应读取单个分片的进度。
  void decode_json(JSONObj *obj);
  void dump(Formatter *f) const;
  static std::list<rgw_meta_sync_marker> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_meta_sync_marker)

// 聚合全局状态与分片快照，供周期交接等操作读取。
struct rgw_meta_sync_status {
  // 全局日志身份为验证分片游标提供基准。
  rgw_meta_sync_info sync_info;
  // 键为分片编号，遍历顺序按编号递增。
  std::map<uint32_t, rgw_meta_sync_marker> sync_markers;

  // 默认构造尚未收集任何分片记录。
  rgw_meta_sync_status() {}

  // 外层编码先记录全局信息，再记录带分片编号的游标表。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(sync_info, bl);
    // 每个分片值仍按自己的结构版本编码。
    encode(sync_markers, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入顺序恢复全局信息和各分片进度。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(sync_info, bl);
     decode(sync_markers, bl);
     DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const;
  // 从结构化数据重建包含分片映射的快照。
  void decode_json(JSONObj *obj);
  static std::list<rgw_meta_sync_status> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_meta_sync_status)
