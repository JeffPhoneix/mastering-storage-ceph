// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_LOG_OPS_H
#define CEPH_CLS_LOG_OPS_H

#include <string>
#include <vector>

#include "common/ceph_json.h"
#include "common/ceph_time.h"

#include "cls_log_types.h"
#include "include/rados/cls_traits.hpp"

namespace cls::log::ops {
// 一次追加请求携带整批事件，批内共享同一索引时间策略。
struct add_op {
  // 服务端按向量顺序处理，前一条推进的时间上界会影响后一条。
  std::vector<entry> entries;
  // 默认把迟到事件的自动键时间抬到历史最大时间，事件原始时间仍保留。
  bool monotonic_inc = true;

  // 默认构造也用于接收没有策略字段的旧版请求。
  add_op() = default;

  // 写出兼容第一版的请求，新增策略放在条目序列之后。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    // 先编码整批记录，保留原有字段顺序。
    encode(entries, bl);
    // 将策略作为批级字段写一次。
    encode(monotonic_inc, bl);
    ENCODE_FINISH(bl);
  }

  // 读取追加参数时按发送端的结构版本决定是否读取策略。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    // 两个版本都从条目序列开始。
    decode(entries, bl);
    // 第一版缺少此字段，新建请求会保留默认开启的策略。
    if (struct_v >= 2) {
      decode(monotonic_inc, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const {
    encode_json("entries", entries, f);
    encode_json("monotonic_inc", monotonic_inc, f);
  }

  static std::list<add_op> generate_test_instances() {
    using namespace std::literals;
    std::list<add_op> l;
    l.emplace_back();
    l.emplace_back();
    l.back().entries.emplace_back();
    l.back().entries.emplace_back();
    l.back().entries.back().section = "section";
    l.back().entries.back().name = "name";
    l.back().entries.back().timestamp = ceph::real_time{1s + 2ns};
    l.back().entries.back().data.append("data");
    l.back().entries.back().id = "id";
    return l;
  }
};
WRITE_CLASS_ENCODER(add_op)

// 描述在单个日志对象上按键顺序读取一页的条件。
struct list_op {
  // 无标记时提供起点，零时间还会关闭终点检查。
  ceph::real_time from_time;
  // 非空时从此键之后继续，起始时间仍参与终点有效性判断。
  std::string marker; /* if not empty, overrides from_time */
  // 起始时间非零且终点不早于起点时，排除终点所在微秒及之后的键。
  ceph::real_time to_time; /* not inclusive */
  // 限制候选键数，零值采用对象类上限，实际条目数还受解码结果影响。
  int max_entries = 0; /* upperbound to returned num of entries
			  might return less than that and still be truncated */

  // 默认构造得到空标记，首次读取可按时间定位。
  list_op() = default;

  // 按第一版约定将续读标记放在两个时间之间。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先编码起始时间和可覆盖起点的标记。
    encode(from_time, bl);
    encode(marker, bl);
    // 随后写入排他终点和本页条数限制。
    encode(to_time, bl);
    encode(max_entries, bl);
    ENCODE_FINISH(bl);
  }

  // 按请求字段顺序恢复扫描条件，不在解码时调整页大小。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 两个起点字段都要读取，由服务端决定使用哪一个定位。
    decode(from_time, bl);
    decode(marker, bl);
    // 结束时间与条数分别约束扫描范围和单页大小。
    decode(to_time, bl);
    decode(max_entries, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const {
    f->dump_stream("from_time") << from_time;
    f->dump_string("marker", marker);
    f->dump_stream("to_time") << to_time;
    f->dump_int("max_entries", max_entries);
  }
  static std::list<list_op> generate_test_instances() {
    using namespace std::literals;
    std::list<list_op> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().from_time = ceph::real_time{1s + 2ns};
    ls.back().marker = "marker";
    ls.back().to_time = ceph::real_time{3s + 4ns};
    ls.back().max_entries = 5;
    return ls;
  }
};
WRITE_CLASS_ENCODER(list_op)

// 列举应答将成功解码的条目和实际扫描进度分开表达。
struct list_ret {
  // 按键序返回，损坏的值不占结果向量的位置。
  std::vector<entry> entries;
  // 最后检查的键可能对应坏值或越界记录，无候选键时为空。
  std::string marker;
  // 为真时可携带返回标记续读，不能仅凭向量长度判断。
  bool truncated;

  // 默认没有后续页，扫描时由 OMAP 结果更新。
  list_ret() : truncated(false) {}

  // 将一页条目和对应的续读状态封装在同一份应答中。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先写可用条目，再独立记录扫描位置与截断状态。
    encode(entries, bl);
    encode(marker, bl);
    encode(truncated, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端先恢复完整应答，再向调用方移交结果。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 即使向量为空也要继续读取后面的分页字段。
    decode(entries, bl);
    // 标记给出接续位置，截断标志决定是否需要接续。
    decode(marker, bl);
    decode(truncated, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const {
    encode_json("entries", entries, f);
    f->dump_string("marker", marker);
    f->dump_bool("truncated", truncated);
  }
  static std::list<list_ret> generate_test_instances() {
    using namespace std::literals;
    std::list<list_ret> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().entries.emplace_back();
    ls.back().entries.emplace_back();
    ls.back().entries.back().section = "section";
    ls.back().entries.back().name = "name";
    ls.back().entries.back().timestamp = ceph::real_time{1s + 2ns};
    ls.back().entries.back().data.append("data");
    ls.back().entries.back().id = "id";
    ls.back().marker = "marker";
    ls.back().truncated = true;
    return ls;
  }
};
WRITE_CLASS_ENCODER(list_ret)

/*
 * operation will return 0 when successfully removed but not done. Will return
 * -ENODATA when done, so caller needs to repeat sending request until that.
 */
// 描述一轮裁剪，两个端点可独立选择时间或完整键。
struct trim_op {
  // 无起始标记时，含该时间前缀的完整键也属于候选范围。
  ceph::real_time from_time;
  // 无结束标记时，服务端将此时间加一毫秒后取前缀作为排他上界。
  ceph::real_time to_time; /* inclusive */
  // 非空时从该键之后寻找首个待删键。
  std::string from_marker;
  // 非空时通过在键尾追加零字节将该键纳入删除范围。
  std::string to_marker;

  // 新建请求的两端标记均为空，兼容只指定时间的调用。
  trim_op() = default;

  // 第二版在第一版时间范围后追加两个键边界。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    // 即使改用键定位，也保留旧版的两个时间字段。
    encode(from_time, bl);
    encode(to_time, bl);
    // 起止标记依次编码，空串表示该端仍按时间定位。
    encode(from_marker, bl);
    encode(to_marker, bl);
    ENCODE_FINISH(bl);
  }

  // 先解出共有的时间字段，再按版本读取可选标记。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(from_time, bl);
    decode(to_time, bl);
    // 第一版没有标记，新建接收对象会使用时间范围。
    if (struct_v >= 2) {
    decode(from_marker, bl);
    decode(to_marker, bl);
    }
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const {
    f->dump_stream("from_time") << from_time;
    f->dump_stream("to_time") << to_time;
    f->dump_string("from_marker", from_marker);
    f->dump_string("to_marker", to_marker);
  }
  static std::list<trim_op> generate_test_instances() {
    using namespace std::literals;
    std::list<trim_op> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().from_time = ceph::real_time{1s + 2ns};
    ls.back().to_time = ceph::real_time(3s + 4ns);
    ls.back().from_marker = "from_marker";
    ls.back().to_marker = "to_marker";
    return ls;
  }
};
WRITE_CLASS_ENCODER(trim_op)

// 查询目标由外层对象操作指定，类方法无需额外筛选参数。
struct info_op {
  // 默认构造即可发起头查询。
  info_op() = default;

  // 即使没有载荷也要写出合法的版本和长度信息。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // currently empty request
    ENCODE_FINISH(bl);
  }

  // 服务端仍按版本化结构校验输入，不能直接传入空缓冲区。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // currently empty request
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter* f) const {
  }

  static std::list<info_op> generate_test_instances() {
    std::list<info_op> ls;
    ls.emplace_back();
    return ls;
  }
};
WRITE_CLASS_ENCODER(info_op)

// 查询应答用独立的版本封装持久化头。
struct info_ret {
  // 两个历史上界来自同一份对象头，不另行扫描现存条目。
  cls::log::header header;

  // 将头作为嵌套结构放进第一版应答。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 内层沿用 OMAP 头自己的编码格式。
    encode(this->header, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端先校验应答版本，再恢复其中的头信息。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 按头自身的字段顺序读取最大标记和最大时间。
    decode(this->header, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(info_ret)
} // namespace cls::log::ops

namespace cls::log {
// 客户端构造调用与服务端注册方法共用同一个类标识。
struct ClassId {
  // 此名称用于 OSD 查找已加载的对象类。
  static constexpr auto name = "log";
};
namespace method {
// 追加需要先读历史上界再写入条目和头。
constexpr auto add = ClsMethod<RdWrTag, ClassId>("add");
// 列举只读 OMAP，结果由方法输出缓冲区传回。
constexpr auto list = ClsMethod<RdTag, ClassId>("list");
// 裁剪需要读取首键并写入范围删除操作。
constexpr auto trim = ClsMethod<RdWrTag, ClassId>("trim");
// 读取历史上界只需读权限。
constexpr auto info = ClsMethod<RdTag, ClassId>("info");
}
}

#endif
