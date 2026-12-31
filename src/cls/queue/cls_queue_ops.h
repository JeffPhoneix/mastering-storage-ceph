// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_QUEUE_OPS_H
#define CEPH_CLS_QUEUE_OPS_H

#include "common/ceph_json.h"
#include "include/rados/cls_traits.hpp"
#include "cls_queue_const.h"
#include "cls_queue_types.h"

// 建队请求分别描述记录区容量和随队头保存的应用数据。
struct cls_queue_init_op {
  // 调用方申请的数据区字节数，尚未计入队头。
  uint64_t queue_size{0};
  // 在基础队头之外再预留的字节数，普通队列为零。
  uint64_t max_urgent_data_size{0};
  // 初始化时写入队头的应用私有内容，可为空。
  ceph::buffer::list bl_urgent_data;

  // 默认请求不分配额外空间，由发起方填入所需容量。
  cls_queue_init_op() {}

  // 按容量、额外预留量、实际内容的顺序编码初始化请求。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(queue_size, bl);
    encode(max_urgent_data_size, bl);
    encode(bl_urgent_data, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端按相同顺序还原布局参数，留给建队逻辑计算偏移。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(queue_size, bl);
    decode(max_urgent_data_size, bl);
    decode(bl_urgent_data, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("queue_size", queue_size);
    f->dump_unsigned("max_urgent_data_size", max_urgent_data_size);
    f->dump_unsigned("urgent_data_len", bl_urgent_data.length());
  }

  static std::list<cls_queue_init_op> generate_test_instances() {
    std::list<cls_queue_init_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().queue_size = 1024;
    o.back().max_urgent_data_size = 1024;
    o.back().bl_urgent_data.append(std::string_view("data"));
    return o;
  }
};
// 为类调用的初始化请求提供自由函数编解码入口。
WRITE_CLASS_ENCODER(cls_queue_init_op)

// 一次入队调用携带一批负载，记录位置由服务端分配。
struct cls_queue_enqueue_op {
  // 每个缓冲区对应一条记录，顺序就是追加顺序。
  std::vector<ceph::buffer::list> bl_data_vec;

  // 初始批次为空，上层可直接移入待提交的向量。
  cls_queue_enqueue_op() {}

  // 按向量格式传输整批，环形区的十字节前缀在服务端另加。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bl_data_vec, bl);
    ENCODE_FINISH(bl);
  }

  // 恢复各条负载的边界，供服务端按条计算空间。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bl_data_vec, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("data_vec_len", bl_data_vec.size());
  }

  static std::list<cls_queue_enqueue_op> generate_test_instances() {
    std::list<cls_queue_enqueue_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().bl_data_vec.push_back(ceph::buffer::list());
    o.back().bl_data_vec.back().append(std::string_view("data"));
    return o;
  }
};
// 将批量入队参数接入类调用的缓冲区编解码。
WRITE_CLASS_ENCODER(cls_queue_enqueue_op)

// 按条数分页和按排他终点查询共用同一请求格式。
struct cls_queue_list_op {
  // 限制返回记录数，服务端在计入一条后才比较是否相等。
  uint64_t max{0};
  // 包含起点记录，空串表示使用执行时的队首。
  std::string start_marker;
  // 非空时与记录标记逐字比较，命中后不返回该条。
  std::string end_marker;

  // 默认起止标记均为空，客户端重载各自设置条数限制。
  cls_queue_list_op() {}

  // 第二版在原有条数与起点之后追加终点，保留第一版兼容级别。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(2, 1, bl);
    encode(max, bl);
    encode(start_marker, bl);
    encode(end_marker, bl);
    ENCODE_FINISH(bl);
  }

  // 先读取两个版本共有的分页字段。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(max, bl);
    decode(start_marker, bl);
    // 第一版没有终点字段，新建请求对象会保留默认空串。
    if (struct_v > 1) {
      decode(end_marker, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("max", max);
    f->dump_string("start_marker", start_marker);
  }

  static std::list<cls_queue_list_op> generate_test_instances() {
    std::list<cls_queue_list_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().max = 123;
    o.back().start_marker = "foo";
    return o;
  }
};
// 两种客户端重载都通过此编码入口发送查询。
WRITE_CLASS_ENCODER(cls_queue_list_op)

// 一页结果同时返回记录和下一次扫描所需的位置。
struct cls_queue_list_ret {
  // 表示扫描是否在队尾之前停止，命中指定终点也可能为真。
  bool is_truncated;
  // 第一条未返回记录的位置，读尽时为队尾。
  std::string next_marker;
  // 按扫描顺序排列的完整记录，每条保留自己的起点。
  std::vector<cls_queue_entry> entries;

  // 构造时未初始化截断标志，成功返回前须由扫描或解码赋值。
  cls_queue_list_ret() {}

  // 先编码分页状态，再编码记录向量。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(is_truncated, bl);
    encode(next_marker, bl);
    encode(entries, bl);
    ENCODE_FINISH(bl);
  }

  // 客户端完整恢复分页状态和记录后再更新调用方输出。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(is_truncated, bl);
    decode(next_marker, bl);
    decode(entries, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_bool("is_truncated", is_truncated);
    f->dump_string("next_marker", next_marker);
    encode_json("entries", entries, f);
  }

  static std::list<cls_queue_list_ret> generate_test_instances() {
    std::list<cls_queue_list_ret> o;
    o.emplace_back();
    o.back().is_truncated = true;
    o.back().next_marker = "foo";
    o.back().entries.push_back(cls_queue_entry());
    o.back().entries.push_back(cls_queue_entry());
    o.back().entries.back().marker = "id";
    o.back().entries.back().data.append(std::string_view("data"));
    return o;
  }
};
// 使服务端输出和客户端解码共用同一页格式。
WRITE_CLASS_ENCODER(cls_queue_list_ret)

// 前缀删除请求仅指定保留区起点。
struct cls_queue_remove_op {
  // 通常取列举返回的 next_marker，指向不应清除的位置。
  std::string end_marker;

  // 默认字符串为空，调用方应填写有效终点。
  cls_queue_remove_op() {}

  // 传输文本标记，避免把客户端观察到的旧队首作为删除起点。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(end_marker, bl);
    ENCODE_FINISH(bl);
  }

  // 这里只恢复字符串，代次和偏移在执行删除时解析。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(end_marker, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("end_marker", end_marker);
  }
  static std::list<cls_queue_remove_op> generate_test_instances() {
    std::list<cls_queue_remove_op> o;
    o.emplace_back();
    o.emplace_back();
    o.back().end_marker = "foo";
    return o;
  }
};
// 为前缀删除请求提供与客户端一致的编码入口。
WRITE_CLASS_ENCODER(cls_queue_remove_op)

// 容量查询单独返回数据区大小，无需返回整份队头。
struct cls_queue_get_capacity_ret {
  // 扣除队头后的总字节数，包含可用于记录前缀的空间。
  uint64_t queue_capacity;

  // 容量未设初值，读头成功后才可编码。
  cls_queue_get_capacity_ret() {}

  // 用版本化结构承载容量，方法状态码另行返回。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(queue_capacity, bl);
    ENCODE_FINISH(bl);
  }

  // 从同步查询的输出缓冲区恢复容量字节数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(queue_capacity, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("queue_capacity", queue_capacity);
  }
  static std::list<cls_queue_get_capacity_ret> generate_test_instances() {
    std::list<cls_queue_get_capacity_ret> o;
    o.emplace_back();
    o.back().queue_capacity = 123;
    return o;
  }
};
// 普通队列与复用该结果的对象类使用相同的容量格式。
WRITE_CLASS_ENCODER(cls_queue_get_capacity_ret)

// 两阶段队列的主题统计返回结构，普通 queue 类未注册统计方法。
struct cls_queue_get_stats_ret {
  // 由两阶段队列按数据区容量减去估算空闲量得到的占用字节数。
  uint64_t queue_size;
  // 取自应用队头中的已提交记录数，不含尚未提交的预留。
  uint32_t queue_entries;

  // 两个计数均需由统计方法或解码过程填入。
  cls_queue_get_stats_ret() {}

  // 先写占用字节数，再写已提交条数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(queue_size, bl);
    encode(queue_entries, bl);
    ENCODE_FINISH(bl);
  }

  // 按各自的整数宽度恢复字节统计和记录计数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(queue_size, bl);
    decode(queue_entries, bl);
    DECODE_FINISH(bl);
  }
};
// 向两阶段队列的统计调用提供共享编解码入口。
WRITE_CLASS_ENCODER(cls_queue_get_stats_ret)


namespace cls::queue {
// 用同一个类型把客户端调用和服务端注册绑定到 queue 类。
struct ClassId {
  // 线上类名取自共享常量。
  static constexpr auto name = QUEUE_CLASS;
};
namespace method {
// 初始化先读头判重，再写入初始队头。
constexpr auto init = ClsMethod<RdWrTag, ClassId>(QUEUE_INIT);
// 容量查询只需对象读权限。
constexpr auto get_capacity = ClsMethod<RdTag, ClassId>(QUEUE_GET_CAPACITY);
// 入队读取空闲区边界并写入记录和队头。
constexpr auto enqueue = ClsMethod<RdWrTag, ClassId>(QUEUE_ENQUEUE);
// 列举不会消费记录，注册为只读调用。
constexpr auto list_entries = ClsMethod<RdTag, ClassId>(QUEUE_LIST_ENTRIES);
// 删除既要读取队首又要清零并回写，需声明读写访问。
constexpr auto remove_entries = ClsMethod<RdWrTag, ClassId>(QUEUE_REMOVE_ENTRIES);
}
}

#endif /* CEPH_CLS_QUEUE_OPS_H */
