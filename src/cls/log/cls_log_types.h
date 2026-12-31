// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_LOG_TYPES_H
#define CEPH_CLS_LOG_TYPES_H

#include <string>

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/types.h"

#include "common/ceph_json.h"
#include "common/Formatter.h"

#include "common/ceph_time.h"

class JSONObj;
class JSONDecoder;

namespace cls::log {
// 同一条目格式用于追加请求、OMAP 值和列举应答。
struct entry {
  // 非空时直接作为键，空时由对象类生成并写入持久化值。
  std::string id;
  // 事件所属的业务分类，随值保存，不用于筛选日志键。
  std::string section;
  // 分类下的业务名称，例如元数据日志中的键名。
  std::string name;
  // 事件原始时间，迟到事件的自动索引时间可能比它晚。
  ceph::real_time timestamp;
  // 上层编码的二进制载荷，由日志类原样存取。
  ceph::buffer::list data;

  // 默认构造留空 ID，便于逐字段填充或从旧版记录解码。
  entry() = default;

  // 接管传入的业务字段和载荷，留给服务端分配索引键。
  entry(ceph::real_time timestamp, std::string section,
	std::string name, ceph::buffer::list&& data)
    : section(std::move(section)), name(std::move(name)),
      timestamp(timestamp), data(std::move(data)) {}

  // 以第二版写入条目，保留第一版可读的字段布局。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    // 分类和名称在前，随后保存事件时间及业务载荷。
    encode(section, bl);
    encode(name, bl);
    encode(timestamp, bl);
    encode(data, bl);
    // 把第二版新增的键放在末尾，旧版读取方可跳过。
    encode(id, bl);
    ENCODE_FINISH(bl);
  }

  // 从请求或存储值恢复条目，按结构版本区分是否携带键。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    // 两个版本都按相同顺序恢复事件字段。
    decode(section, bl);
    decode(name, bl);
    decode(timestamp, bl);
    decode(data, bl);
    // 第一版不含 ID，新建条目解码后仍为空，列举也不会从键补齐。
    if (struct_v >= 2)
      decode(id, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const {
    encode_json("section", section, f);
    encode_json("name", name, f);
    encode_json("timestamp", timestamp, f);
    encode_json("data", data, f);
    encode_json("id", id, f);
  }

  // 从具名的 JSON 字段还原条目，区别于按位置读取的二进制格式。
  void decode_json(JSONObj* obj) {
    // 分类与名称共同标识上层事件来源。
    JSONDecoder::decode_json("section", section, obj);
    JSONDecoder::decode_json("name", name, obj);
    // 分别恢复事件时间和载荷，不根据 ID 推导时间。
    JSONDecoder::decode_json("timestamp", timestamp, obj);
    JSONDecoder::decode_json("data", data, obj);
    // 保留输入中的显式键，以便写入时沿用。
    JSONDecoder::decode_json("id", id, obj);
  }

  static std::list<cls::log::entry> generate_test_instances() {
    std::list<cls::log::entry> l;
    l.emplace_back();
    l.emplace_back();
    l.back().id = "test_id";
    l.back().section = "test_section";
    l.back().name = "test_name";
    l.back().timestamp = ceph::real_time{};
    ceph::buffer::list bl;
    ceph::encode(std::string("Test"), bl, 0);
    l.back().data = bl;
    return l;
  }
};
WRITE_CLASS_ENCODER(entry)

// 日志对象的 OMAP 头记录历史上界，范围裁剪不会重算它们。
struct header {
  // 按完整键的字典序取最大值，不能据此断定该键仍存在。
  std::string max_marker;
  // 追加时见过的最大事件时间，用于限制后续自动键的时间回退。
  ceph::real_time max_time;

  // 写入独立的头格式，追加和查询共用这一字段顺序。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先存最大键再存最大时间，两者可以来自不同记录。
    encode(max_marker, bl);
    encode(max_time, bl);
    ENCODE_FINISH(bl);
  }

  // 从持久化头或查询应答内层恢复两个上界。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 依次写入成员，后一个字段解码失败时前一个可能已经更新。
    decode(max_marker, bl);
    decode(max_time, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const {
    f->dump_string("max_marker", max_marker);
    f->dump_stream("max_time") << max_time;
  }
  static std::list<header> generate_test_instances() {
    std::list<header> o;
    o.emplace_back();
    o.emplace_back();
    o.back().max_marker = "test_marker";
    o.back().max_time = ceph::real_clock::zero();
    return o;
  }
  // 默认比较按成员声明顺序先比较标记，再比较时间。
  friend auto operator <=>(const header&, const header&) = default;
};
WRITE_CLASS_ENCODER(header)
} // namespace cls::log

#endif
