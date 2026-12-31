// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/ceph_time.h" // for ceph::coarse_real_time
#include "common/Formatter.h"
#include "include/encoding.h"
#include "include/types.h"
#include "include/rados/cls_traits.hpp"
#include "cls_2pc_queue_const.h"

#include <unordered_map>

// 一笔预留在提交、撤销或过期前占用当前队列的可分配空间。
struct cls_2pc_reservation
{
  // 编号只在目标队列对象内查找，客户端还需保留分片信息。
  using id_t = uint32_t;
  // 零表示未持有预留，分配器回绕时跳过它。
  inline static const id_t NO_ID{0};
  // 载荷预算以字节计，每条记录的固定开销另算。
  uint64_t size = 0;                 // how much size to reserve (bytes)
  // 对象类记录申请时的墙钟时间，清理时与调用方给出的截止时间比较。
  ceph::coarse_real_time timestamp;  // when the reservation was done (used for cleaning stale reservations)
  // 申请条数既决定预留开销，也决定提交时增加多少条统计。
  uint32_t entries = 0;              // how many entries are reserved

  // 新申请将预算和创建时刻一起保存，后续撤销无需客户端重报大小。
  cls_2pc_reservation(uint64_t _size, ceph::coarse_real_time _timestamp, uint32_t _entries) :
      size(_size), timestamp(_timestamp), entries(_entries) {}

  // 解码旧记录时沿用未提供字段的初值。
  cls_2pc_reservation() = default;

  // 第二版在载荷大小和时间之后追加条数，保留第一版前缀。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(size, bl);
    encode(timestamp, bl);
    encode(entries, bl);
    ENCODE_FINISH(bl);
  }

  // 预留记录的版本独立于外层队头的版本。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(size, bl);
    decode(timestamp, bl);
    // 第一版没有条数，新建对象解码后该项仍为零。
    if (struct_v >= 2) {
      decode(entries, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("size", size);
    f->dump_stream("timestamp") << timestamp;
  }

  static std::list<cls_2pc_reservation> generate_test_instances() {
    std::list<cls_2pc_reservation> ls;
    ls.emplace_back();
    ls.back().size = 0;
    ls.emplace_back();
    ls.back().size = 123;
    ls.back().timestamp = ceph::coarse_real_clock::zero();
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_2pc_reservation)

// 队头与扩展属性各存一张按编号索引的表，遍历顺序不代表申请先后。
using cls_2pc_reservations = std::unordered_map<cls_2pc_reservation::id_t, cls_2pc_reservation>;

// 通用队头的附加缓冲区保存两阶段入队所需的计数和索引。
struct cls_2pc_urgent_data
{
  // 两张表中尚未兑现的载荷预算与逐条开销合计，单位为字节。
  uint64_t reserved_size{0};
  // pending reservations size in bytes
  // For version >= 4: this counter is accurate and can be used directly
  // For version < 4: ignore this value and compute from reservations (fixes
  // historical drift)
  // 下一笔申请从上次写回的编号继续递增。
  cls_2pc_reservation::id_t last_id{cls_2pc_reservation::NO_ID};
  // last allocated id
  // 这里只保存能放进队头的待提交记录。
  cls_2pc_reservations reservations;  // reservation list (keyed by id)
  // 曾经溢出就需要检查扩展属性，即使其中的记录已全部删除。
  bool has_xattrs{false};
  // 提交时增加、移除时扣减，表示当前留在队列中的记账条数。
  uint32_t committed_entries{0}; // how many entries have been committed so far
  // Transient field (not persisted) - stores the version from which this was
  // decoded
  // 仅在内存中保留来源版本，供写路径判断是否需要重算。
  uint8_t decoded_struct_v{4};

  // 写回统一标记为第四版，旧数据必须在此之前完成预留总量校正。
  void encode(ceph::buffer::list& bl) const {
    // v3/v4 add no fields; v4 forces reserved_size recalculation on v3 queues
    ENCODE_START(4, 1, bl);
    encode(reserved_size, bl);
    encode(last_id, bl);
    // 这里只编码内联表，溢出表由对象的扩展属性单独承载。
    encode(reservations, bl);
    encode(has_xattrs, bl);
    encode(committed_entries, bl);
    ENCODE_FINISH(bl);
  }

  // 读取旧队头时保留原始计数，是否修复由写路径决定。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(4, bl);
    decode(reserved_size, bl);
    decode(last_id, bl);
    decode(reservations, bl);
    decode(has_xattrs, bl);
    // 第一版没有已提交条数，解码时不会扫描数据区补算。
    if (struct_v >= 2) {
      decode(committed_entries, bl);
    }
    // 记录实际读到的版本，避免把旧队列误判为新建队列。
    decoded_struct_v = struct_v;
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("reserved_size", reserved_size);
    f->dump_unsigned("last_id", last_id);
    f->open_array_section("reservations");
    for (const auto& [id, res] : reservations) {
      f->open_object_section("reservation");
      f->dump_unsigned("id", id);
      res.dump(f);
      f->close_section();
    }
    f->close_section();
    f->dump_bool("has_xattrs", has_xattrs);
  }

  static std::list<cls_2pc_urgent_data> generate_test_instances() {
    std::list<cls_2pc_urgent_data> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().reserved_size = 123;
    ls.back().last_id = 456;
    ls.back().reservations.emplace(789, cls_2pc_reservation(1, ceph::coarse_real_clock::zero(), 2));
    ls.back().has_xattrs = true;
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_2pc_urgent_data)

namespace cls::tpc_queue {
// 客户端构造调用与服务端注册方法共用这个类标识。
struct ClassId {
  // 此名称随对象类调用发送，供 OSD 定位已加载的类。
  static constexpr auto name = "2pc_queue";
};
namespace method {
// 初始化需要读取旧头并写入新头。
constexpr auto init = ClsMethod<RdWrTag, ClassId>(TPC_QUEUE_INIT);
// 容量查询只读取布局信息。
constexpr auto get_capacity = ClsMethod<RdTag, ClassId>(TPC_QUEUE_GET_CAPACITY);
// 统计查询只读队头，不触发版本修复。
constexpr auto get_topic_stats = ClsMethod<RdTag, ClassId>(TPC_QUEUE_GET_TOPIC_STATS);
// 预留要在检查容量后更新编号和占用。
constexpr auto reserve = ClsMethod<RdWrTag, ClassId>(TPC_QUEUE_RESERVE);
// 提交要读取预留并写入数据区。
constexpr auto commit = ClsMethod<RdWrTag, ClassId>(TPC_QUEUE_COMMIT);
// 撤销要查找编号并归还预算。
constexpr auto abort = ClsMethod<RdWrTag, ClassId>(TPC_QUEUE_ABORT);
// 预留枚举只读取两处索引。
constexpr auto list_reservations = ClsMethod<RdTag, ClassId>(TPC_QUEUE_LIST_RESERVATIONS);
// 条目枚举只读数据，即使附加在写操作中也不推进队首。
constexpr auto list_entries = ClsMethod<RdTag, ClassId>(TPC_QUEUE_LIST_ENTRIES);
// 删除需要读取边界并更新队首。
constexpr auto remove_entries = ClsMethod<RdWrTag, ClassId>(TPC_QUEUE_REMOVE_ENTRIES);
// 清理需要扫描创建时间并回写存活记录。
constexpr auto expire_reservations = ClsMethod<RdWrTag, ClassId>(TPC_QUEUE_EXPIRE_RESERVATIONS);
}
}

