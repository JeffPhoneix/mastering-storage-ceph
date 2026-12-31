// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/ceph_json.h"
#include "include/types.h"
#include "cls_2pc_queue_types.h"

// 申请请求将载荷和条数分开传递，固定开销由服务端计算。
struct cls_2pc_queue_reserve_op {
  // 本批全部载荷的字节预算，零值会被拒绝。
  uint64_t size;
  // 预计入队条数，发送前必须填入非零值。
  uint32_t entries{0};

  // 第一版按载荷字节数、条数的顺序编码。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(size, bl);
    encode(entries, bl);
    ENCODE_FINISH(bl);
  }

  // 解码只恢复两个数值，非零约束由预留方法检查。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(size, bl);
    decode(entries, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("size", size);
    f->dump_unsigned("entries", entries);
  }

  static std::list<cls_2pc_queue_reserve_op> generate_test_instances() {
    std::list<cls_2pc_queue_reserve_op> ls;
    ls.emplace_back();
    ls.back().size = 0;
    ls.emplace_back();
    ls.back().size = 123;
    ls.back().entries = 456;
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_2pc_queue_reserve_op)

// 写操作的结果缓冲区单独携带新分配的预留编号。
struct cls_2pc_queue_reserve_ret {
  // 后续提交或撤销要在同一队列上引用此编号。
  cls_2pc_reservation::id_t id; // allocated reservation id

  // 回包只编码编号，不回传整张预留表。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端从子操作输出恢复编号，操作状态另行传递。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("id", id);
  }

  static std::list<cls_2pc_queue_reserve_ret> generate_test_instances() {
    std::list<cls_2pc_queue_reserve_ret> ls;
    ls.emplace_back();
    ls.back().id = 123;
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_2pc_queue_reserve_ret)

// 提交请求用一次预留关联一批有序载荷。
struct cls_2pc_queue_commit_op {
  // 服务端据此查出原预算和应释放的开销。
  cls_2pc_reservation::id_t id; // reservation to commit
  // 每个缓冲区对应一条记录，顺序即入队顺序。
  std::vector<ceph::buffer::list> bl_data_vec; // the data to enqueue

  // 在编号后编码向量以保留各条载荷的边界。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(bl_data_vec, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复整批载荷后才能累计实际字节数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(bl_data_vec, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("id", id);
    encode_json("bl_data_vec", bl_data_vec, f);
  }

  static std::list<cls_2pc_queue_commit_op> generate_test_instances() {
    std::list<cls_2pc_queue_commit_op> ls;
    ls.emplace_back();
    ls.back().id = 123;
    ls.back().bl_data_vec.push_back(ceph::buffer::list());
    ls.back().bl_data_vec.back().append("foo");
    ls.back().bl_data_vec.push_back(ceph::buffer::list());
    ls.back().bl_data_vec.back().append("bar");
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_2pc_queue_commit_op)

// 撤销只需指出要释放的那笔预留。
struct cls_2pc_queue_abort_op {
  // 释放量由该编号对应的服务端记录决定。
  cls_2pc_reservation::id_t id; // reservation to abort

  // 编码撤销目标，无需附带待入队数据。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复编号后由撤销方法区分记录缺失和读取失败。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("id", id);
  }
  static std::list<cls_2pc_queue_abort_op> generate_test_instances() {
    std::list<cls_2pc_queue_abort_op> ls;
    ls.emplace_back();
    ls.back().id = 1;
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_2pc_queue_abort_op)

// 清理请求用一个时间界限筛选两张表中的记录。
struct cls_2pc_queue_expire_op {
  // any reservation older than this time should expire
  // 绝对截止时刻与创建时间相等时保留该记录。
  ceph::coarse_real_time stale_time;

  // 传递调用方算好的截止时间，避免各次扫描重新计算。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(stale_time, bl);
    ENCODE_FINISH(bl);
  }

  // 还原与预留时间戳可直接比较的墙钟时刻。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(stale_time, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_stream("stale_time") << stale_time;
  }
  static std::list<cls_2pc_queue_expire_op> generate_test_instances() {
    std::list<cls_2pc_queue_expire_op> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().stale_time = ceph::coarse_real_time::min();
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_2pc_queue_expire_op)

// 枚举结果屏蔽了预留在队头与扩展属性之间的分布。
struct cls_2pc_queue_reservations_ret {
  // 调用方可按编号取得申请时间、载荷预算和条数。
  cls_2pc_reservations reservations; // reservation list (keyed by id)

  // 将合并后的映射作为一份结果发送。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(reservations, bl);
    ENCODE_FINISH(bl);
  }

  // 按预留记录自身的版本解码映射中的值。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(reservations, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->open_array_section("reservations");
    for (const auto& i : reservations) {
      f->open_object_section("reservation");
      f->dump_unsigned("id", i.first);
      i.second.dump(f);
      f->close_section();
    }
    f->close_section();
  }

  static std::list<cls_2pc_queue_reservations_ret> generate_test_instances() {
    std::list<cls_2pc_queue_reservations_ret> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().reservations[1] = cls_2pc_reservation();
    ls.back().reservations[2] = cls_2pc_reservation();
    return ls;
  }
};
WRITE_CLASS_ENCODER(cls_2pc_queue_reservations_ret)

// 删除协议沿用通用队列的游标前缀，第二版补充条数。
struct cls_2pc_queue_remove_op {
  // 从当前队首删除到此位置，保留该位置开始的数据。
  std::string end_marker;
  // 零要求服务端扫描计数，非零值直接用于扣减统计。
  uint32_t entries_to_remove = 0;

  // 新建请求默认走兼容旧客户端的计数路径。
  cls_2pc_queue_remove_op() {}

  // 兼容版本仍为一，新增计数排在游标之后。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(end_marker, bl);
    encode(entries_to_remove, bl);
    ENCODE_FINISH(bl);
  }

  // 先读新旧两种请求共有的删除边界。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(end_marker, bl);
    // 第一版不携带计数，新建请求保留零值以触发补算。
    if (struct_v > 1) {
      decode(entries_to_remove, bl);
    }
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(cls_2pc_queue_remove_op)
