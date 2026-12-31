// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_TIMEINDEX_OPS_H
#define CEPH_CLS_TIMEINDEX_OPS_H

#include "common/ceph_json.h"
#include "cls_timeindex_types.h"
#include "include/rados/cls_traits.hpp"

// 一次新增请求携带同一对象上的一批有序记录。
struct cls_timeindex_add_op {
  // 顺序决定同名条目的替换次序，空列表不会产生写入。
  std::list<cls_timeindex_entry> entries;

  // 默认从空批次开始，客户端可逐项追加或整体赋值。
  cls_timeindex_add_op() {}

  // 按第一版请求格式封装整个列表。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 列表编码保留记录边界及先后顺序。
    encode(entries, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端在修改 OMAP 之前恢复完整批次。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 逐条使用共享的条目编码，损坏的请求由方法入口捕获。
    decode(entries, bl);
    DECODE_FINISH(bl);
  }
};
// 让客户端和服务端通过通用编解码接口传递新增请求。
WRITE_CLASS_ENCODER(cls_timeindex_add_op)

// 单页查询同时携带时间范围与续读位置。
struct cls_timeindex_list_op {
  // 无游标时生成扫描起点，也用于判断是否启用结束时间。
  utime_t from_time;
  // 非空时从该完整主键之后读取，优先于时间起点。
  std::string marker; /* if not empty, overrides from_time */
  // 不早于起始时间时排除该微秒及之后的键，否则不设时间上界。
  utime_t to_time; /* not inclusive */
  // 限制本次扫描的候选键数，过滤坏键后返回条数可能更少。
  int max_entries; /* upperbound to returned num of entries
                      might return less than that and still be truncated */

  // 默认请求零项，调用方需指定正数才能正常推进分页。
  cls_timeindex_list_op() : max_entries(0) {}

  // 按第一版协议把游标放在两个时间字段之间。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 起始时间与游标同时传输，服务端决定从哪里起读。
    encode(from_time, bl);
    encode(marker, bl);
    // 结束时间和数量分别约束时间范围和单页大小。
    encode(to_time, bl);
    encode(max_entries, bl);
    ENCODE_FINISH(bl);
  }

  // 按发送顺序还原查询参数，保留游标覆盖前的起始时间。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先恢复起点的两种表示，再读取上界和条数。
    decode(from_time, bl);
    decode(marker, bl);
    decode(to_time, bl);
    decode(max_entries, bl);
    DECODE_FINISH(bl);
  }

   void dump(ceph::Formatter *f) const {
    f->open_object_section("from_time");
    from_time.dump(f);
    f->close_section();
    f->dump_string("marker", marker);
    f->open_object_section("to_time");
    to_time.dump(f);
    f->close_section();
    f->dump_int("max_entries", max_entries);
  }

  static std::list<cls_timeindex_list_op> generate_test_instances() {
    std::list<cls_timeindex_list_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().from_time = utime_t(1, 2);
    o.back().marker = "marker";
    o.back().to_time = utime_t(3, 4);
    o.back().max_entries = 5;
    return o;
  }
};
// 为类方法输入提供查询请求的通用编解码入口。
WRITE_CLASS_ENCODER(cls_timeindex_list_op)

// 一页应答将有效条目与实际扫描进度分开传递。
struct cls_timeindex_list_ret {
  // 仅包含范围内能解析主键的条目，按键序排列。
  std::list<cls_timeindex_entry> entries;
  // 最后扫描的范围内主键，跳过坏键也会推进该位置。
  std::string marker;
  // 底层扫描受限时可能为真，已遇时间上界时强制为假。
  bool truncated;

  // 默认没有后续页，扫描时由 OMAP 回填实际截断状态。
  cls_timeindex_list_ret() : truncated(false) {}

  // 将本页数据和续读条件封装在同一版本化应答中。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 条目之后单独编码扫描位置，避免客户端从最后一条记录推算。
    encode(entries, bl);
    encode(marker, bl);
    encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端完成回调按相同次序解出整页。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 即使有效条目为空，也要继续读取游标和截断标志。
    decode(entries, bl);
    decode(marker, bl);
    decode(truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    encode_json("entries", entries, f);
    f->dump_string("marker", marker);
    f->dump_bool("truncated", truncated);
  }

  static std::list<cls_timeindex_list_ret> generate_test_instances() {
    std::list<cls_timeindex_list_ret> o;
    o.emplace_back();
    o.emplace_back();
    o.back().entries.push_back(cls_timeindex_entry());
    o.back().entries.back().key_ts = utime_t(1, 2);
    o.back().entries.back().key_ext = "key_ext";
    o.back().entries.back().value.append("value");
    o.back().marker = "marker";
    o.back().truncated = true;
    return o;
  }
};
// 供服务端输出编码与客户端回调解码共用。
WRITE_CLASS_ENCODER(cls_timeindex_list_ret)


/*
 * operation will return 0 when successfully removed but not done. Will return
 * -ENODATA when done, so caller needs to repeat sending request until that.
 */
// 每次清理使用同一套端点，是否继续由方法返回码表示。
struct cls_timeindex_trim_op {
  // 起始游标为空时从该时间前缀之后扫描。
  utime_t from_time;
  // 结束游标为空时包含该微秒内的所有主键。
  utime_t to_time; /* inclusive */
  // 非空时跳过这个起始键，从下一键开始清理。
  std::string from_marker;
  // 非空时按此串长度比较上界，具有相同前缀的键也在范围内。
  std::string to_marker;

  // 两个游标默认均为空，因而两端都按时间定位。
  cls_timeindex_trim_op() {}

  // 清理请求先传两个时间，再传两个游标，与列举请求的顺序不同。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 两个时间即使被游标覆盖也占据固定字段位置。
    encode(from_time, bl);
    encode(to_time, bl);
    // 分别编码两端的原始键，允许只覆盖一个端点。
    encode(from_marker, bl);
    encode(to_marker, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端先恢复全部边界字段，再分别选择起点和终点。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 读取时间对后再读取游标对，空串保留按时间定位的含义。
    decode(from_time, bl);
    decode(to_time, bl);
    decode(from_marker, bl);
    decode(to_marker, bl);
    DECODE_FINISH(bl);
  }
};
// 让构造清理操作和执行清理的方法共享同一请求格式。
WRITE_CLASS_ENCODER(cls_timeindex_trim_op)

namespace cls::timeindex {
// 将三个方法绑定到同一个对象类标识。
struct ClassId {
  // 客户端调用与服务端注册必须使用相同的类名。
  static constexpr auto name = "timeindex";
};
namespace method {
// 新增会读取旧指向并写入映射和载荷，声明为读写方法。
constexpr auto add = ClsMethod<RdWrTag, ClassId>("add");
// 列举只扫描时间分区，可追加到只读操作。
constexpr auto list = ClsMethod<RdTag, ClassId>("list");
// 清理先读候选键及反向映射再删除，需要读写权限。
constexpr auto trim = ClsMethod<RdWrTag, ClassId>("trim");
}
}

#endif /* CEPH_CLS_TIMEINDEX_OPS_H */
