// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 * Copyright (C) 2019 SUSE LLC
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/types.h"

#include "cls/fifo/cls_fifo_types.h"
#include "include/rados/cls_traits.hpp"

namespace rados::cls::fifo {
namespace op {
// 在目标元数据对象上创建队列，数据分片随后单独初始化。
struct create_meta
{
  // 队列标识必须非空，重复创建时始终核对。
  std::string id;
  // 新建时可指定初始版本，重用已有队列时指定它就要求完全匹配。
  std::optional<objv> version;
  // 这组字段保留在请求中，服务端操作的对象由调用上下文确定。
  struct {
    // 池名随请求传输，创建方法不据此切换池。
    std::string name;
    // 命名空间同样只参与编解码。
    std::string ns;
  } pool;
  // 缺省时由服务端生成，显式空串仍算提供了前缀。
  std::optional<std::string> oid_prefix;

  // 单个分片的容量预算，按字节计且必须非零。
  std::uint64_t max_part_size{0};
  // 单条载荷的字节上限，创建时不得超过分片预算。
  std::uint64_t max_entry_size{0};

  // 为真时只要对象已存在就拒绝创建，即使参数相同。
  bool exclusive{false};

  // 按第一版布局把标识、可选版本和命名信息放在容量参数之前。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(version, bl);
    encode(pool.name, bl);
    encode(pool.ns, bl);
    encode(oid_prefix, bl);
    // 两项大小后紧跟独占标志，接收端据此选择重复创建策略。
    encode(max_part_size, bl);
    encode(max_entry_size, bl);
    encode(exclusive, bl);
    ENCODE_FINISH(bl);
  }
  // 还原可选字段的存在性，避免把未指定的条件当成空值比较。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(version, bl);
    // 即使不使用池信息，也要依次读过两个字符串才能取得前缀。
    decode(pool.name, bl);
    decode(pool.ns, bl);
    decode(oid_prefix, bl);
    decode(max_part_size, bl);
    decode(max_entry_size, bl);
    decode(exclusive, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_string("id", id);
    f->dump_object("version", version.value_or(objv()));
    f->dump_string("pool_name", pool.name);
    f->dump_string("pool_ns", pool.ns);
    f->dump_string("oid_prefix", oid_prefix.value_or(""));
    f->dump_unsigned("max_part_size", max_part_size);
    f->dump_unsigned("max_entry_size", max_entry_size);
    f->dump_bool("exclusive", exclusive);
  }
  static std::list<create_meta> generate_test_instances() {
    std::list<create_meta> o;
    o.emplace_back();
    o.emplace_back();
    o.back().id = "id";
    objv v1;
    v1.instance = "inst1";
    v1.ver = 1;
    o.back().version = v1;
    o.back().pool.name = "pool";
    o.back().pool.ns = "ns";
    o.back().oid_prefix = "prefix";
    o.back().max_part_size = 1024;
    o.back().max_entry_size = 1024;
    o.back().exclusive = true;
    return o;
  }
};
WRITE_CLASS_ENCODER(create_meta)

// 读取目标队列的元数据，可附带版本条件。
struct get_meta
{
  // 缺省时读取当前状态，指定时版本不符会返回取消错误。
  std::optional<objv> version;

  // 无条件查询也编码可选值的存在标志。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(version, bl);
    ENCODE_FINISH(bl);
  }
  // 解出版本条件交给服务端与对象内的版本比较。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(version, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_object("version", version.value_or(objv()));
  }
  static std::list<get_meta> generate_test_instances() {
    std::list<get_meta> o;
    o.emplace_back();
    o.emplace_back();
    objv v1;
    v1.instance = "inst1";
    v1.ver = 1;
    o.back().version = v1;
    return o;
  }
};
WRITE_CLASS_ENCODER(get_meta)

// 打开或刷新队列时同时取得元数据与服务端布局开销。
struct get_meta_reply
{
  // 包含分片范围和待恢复日志的队列快照。
  fifo::info info;
  // 分片开头预留的字节数，可能大于实际编码的头长。
  std::uint32_t part_header_size{0};
  /* per entry extra data that is stored */
  // 每条载荷之外的前导结构与时间头合计字节数。
  std::uint32_t part_entry_overhead{0};

  // 将布局信息附在快照之后，客户端可据此估算批量写入大小。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(info, bl);
    encode(part_header_size, bl);
    encode(part_entry_overhead, bl);
    ENCODE_FINISH(bl);
  }
  // 依次恢复快照、每片固定开销和每条额外开销。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(info, bl);
    decode(part_header_size, bl);
    decode(part_entry_overhead, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_object("info", info);
    f->dump_unsigned("part_header_size", part_header_size);
    f->dump_unsigned("part_entry_overhead", part_entry_overhead);
  }
  static std::list<get_meta_reply> generate_test_instances() {
    std::list<get_meta_reply> o;
    o.emplace_back();
    o.emplace_back();
    o.back().info = fifo::info();
    o.back().part_header_size = 1024;
    o.back().part_entry_overhead = 1024;
    return o;
  }
};
WRITE_CLASS_ENCODER(get_meta_reply)

// 在指定版本上一次提交分片编号变更和日志增删。
struct update_meta
{
  // 必须携带非空实例标识，服务端也核对版本序号。
  objv version;

  // 最早保留的分片号，未指定则保持原值。
  std::optional<std::uint64_t> tail_part_num;
  // 后续追加所用的头分片号，零是有效编号。
  std::optional<std::uint64_t> head_part_num;
  // 可用于追加的分片编号下界。
  std::optional<std::uint64_t> min_push_part_num;
  // 已准备好的最大分片号，供客户端判断是否还需建片。
  std::optional<std::uint64_t> max_push_part_num;
  // 先把待执行的跨对象操作加入元数据日志。
  std::vector<journal_entry> journal_entries_add;
  // 再按操作和分片号移除日志项，同项同时增删时最终移除。
  std::vector<journal_entry> journal_entries_rm;

  // 先写前置版本，再逐个编码可选编号，最后分开传送两组日志。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(version, bl);
    encode(tail_part_num, bl);
    encode(head_part_num, bl);
    encode(min_push_part_num, bl);
    encode(max_push_part_num, bl);
    encode(journal_entries_add, bl);
    encode(journal_entries_rm, bl);
    ENCODE_FINISH(bl);
  }
  // 保留每个编号是否出现，供服务端只覆盖指定字段。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(version, bl);
    decode(tail_part_num, bl);
    decode(head_part_num, bl);
    decode(min_push_part_num, bl);
    decode(max_push_part_num, bl);
    // 请求中的日志是两个向量，与持久化日志的键值对布局不同。
    decode(journal_entries_add, bl);
    decode(journal_entries_rm, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(update_meta)

// 在调用指定的分片对象上建立空头，重复调用会核对容量参数。
struct init_part
{
  // 从队列元数据复制三项参数，分片据此独立判断是否已满。
  data_params params;

  // 先写空字符串占据旧标签位置，再写分片参数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    std::string tag;
    encode(tag, bl);
    encode(params, bl);
    ENCODE_FINISH(bl);
  }
  // 读过旧标签后只保留参数，标签不参与重建检查。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    std::string tag;
    decode(tag, bl);
    decode(params, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(init_part)

// 向一个分片顺序追加一批条目，方法返回实际接收的前缀条数。
struct push_part
{
  // 每个缓冲链对应一条载荷，队列顺序就是分片内的写入顺序。
  std::deque<ceph::buffer::list> data_bufs;
  // 只累计载荷字节，服务端另算每条附加开销并复核总长。
  std::uint64_t total_len{0};

  // 保留字符串标签位置，接着编码有序载荷和声明总长。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    std::string tag;
    encode(tag, bl);
    encode(data_bufs, bl);
    encode(total_len, bl);
    ENCODE_FINISH(bl);
  }
  // 先恢复各条边界再读总长，供追加前重新求和。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    std::string tag;
    decode(tag, bl);
    decode(data_bufs, bl);
    decode(total_len, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(push_part)

// 从分片最早可见条目开始裁剪到指定边界。
struct trim_part
{
  // 片内字节偏移，位于有效区间时应指向条目前导结构。
  std::uint64_t ofs{0};
  // 为真时保留目标条目，为假时连同目标一起裁掉。
  bool exclusive = false;

  // 旧标签按未提供的可选字符串编码，随后写入边界及其包含规则。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    std::optional<std::string> tag;
    encode(tag, bl);
    encode(ofs, bl);
    encode(exclusive, bl);
    ENCODE_FINISH(bl);
  }
  // 消费可选标签后恢复偏移与排除目标的标志。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    std::optional<std::string> tag;
    decode(tag, bl);
    decode(ofs, bl);
    decode(exclusive, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(trim_part)

// 在单个分片内按条目起始偏移续读。
struct list_part
{
  // 零从首条可见记录开始，有效条目标记则从其下一条开始。
  std::uint64_t ofs{0};
  // 请求的条数上限，服务端还会按单次上限截取。
  int max_entries{100};

  // 将未设置的旧标签、续读位置和条数一起发给分片。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    std::optional<std::string> tag;
    encode(tag, bl);
    encode(ofs, bl);
    encode(max_entries, bl);
    ENCODE_FINISH(bl);
  }
  // 读过可选标签，分别还原字节位置与条数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    std::optional<std::string> tag;
    decode(tag, bl);
    decode(ofs, bl);
    decode(max_entries, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(list_part)
// 单次对象类调用最多返回的条数，与分片头预留字节数无关。
inline constexpr int MAX_LIST_ENTRIES = 512;

// 返回本页条目，分别描述片内剩余数据和分片能否继续追加。
struct list_part_reply
{
  // 按读取顺序排列，客户端用分片号和每条偏移组成标记。
  std::vector<part_list_entry> entries;
  // 为真表示读游标尚未到达本片的追加位置。
  bool more{false};
  // 即使本页已经读完，分片也可能已满，需要客户端转到下一片。
  bool full_part{false}; /* whether part is full or still can be written to.
                            A non full part is by definition head part */

  // 客户端按此顺序直接解析，回复的旧标签是普通字符串。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    std::string tag;
    encode(tag, bl);
    encode(entries, bl);
    // 条目向量后先写是否还有数据，再写是否已满。
    encode(more, bl);
    encode(full_part, bl);
    ENCODE_FINISH(bl);
  }
  // 分开恢复两个状态，读尽当前分片不代表整条队列读尽。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    std::string tag;
    decode(tag, bl);
    decode(entries, bl);
    decode(more, bl);
    decode(full_part, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(list_part_reply)

// 目标分片由对象名选定，请求没有额外业务字段。
struct get_part_info
{
  // 空请求仍发送版本及长度封装。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    ENCODE_FINISH(bl);
  }
  // 服务端先解析封装，缺少封装的空缓冲区会解码失败。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(get_part_info)

// 只取分片头即可获知最近追加的位置和时间。
struct get_part_info_reply
{
  // 返回完整头部快照，不附带条目载荷。
  part_header header;

  // 在回复版本封装内嵌入分片头自身的编码。
  void encode(ceph::buffer::list &bl) const {
    ENCODE_START(1, 1, bl);
    encode(header, bl);
    ENCODE_FINISH(bl);
  }
  // 解开回复后按分片头的版本恢复各项边界。
  void decode(ceph::buffer::list::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(header, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(get_part_info_reply)

// 客户端发起类调用与服务端注册共用这些线上名称。
inline constexpr auto CLASS = "fifo";
// 创建队列元数据对象。
inline constexpr auto CREATE_META = "create_meta";
// 获取元数据和布局开销。
inline constexpr auto GET_META = "get_meta";
// 带版本条件修改队列状态。
inline constexpr auto UPDATE_META = "update_meta";
// 初始化数据分片。
inline constexpr auto INIT_PART = "init_part";
// 批量追加并返回条数。
inline constexpr auto PUSH_PART = "push_part";
// 推进可见起点或移除已满分片。
inline constexpr auto TRIM_PART = "trim_part";
// 线上方法名是 part_list，与实现函数的单词顺序相反。
inline constexpr auto LIST_PART = "part_list";
// 查询单个分片的头部。
inline constexpr auto GET_PART_INFO = "get_part_info";
} // namespace op

// 用同一类型把客户端方法描述与服务端注册器绑定到 FIFO 类。
struct ClassId {
  // 类名决定 OSD 为这组方法打开哪个对象类。
  static constexpr auto name = op::CLASS;
};
namespace method {
// 创建前要检查现有对象，因此同时声明读写能力。
constexpr auto create_meta = ClsMethod<RdWrTag, ClassId>(op::CREATE_META);
// 元数据查询只读，结果放入输出缓冲区。
constexpr auto get_meta = ClsMethod<RdTag, ClassId>(op::GET_META);
// 更新先读版本，发生变更时才重写元数据。
constexpr auto update_meta = ClsMethod<RdWrTag, ClassId>(op::UPDATE_META);
// 初始化要能读取已有分片并写入新头。
constexpr auto init_part = ClsMethod<RdWrTag, ClassId>(op::INIT_PART);
// 追加先读分片头，再写条目和新边界。
constexpr auto push_part = ClsMethod<RdWrTag, ClassId>(op::PUSH_PART);
// 裁剪读取边界后可能改写分片头或删除对象。
constexpr auto trim_part = ClsMethod<RdWrTag, ClassId>(op::TRIM_PART);
// 列举只读分片头和条目，不持久化读游标。
constexpr auto list_part = ClsMethod<RdTag, ClassId>(op::LIST_PART);
// 查询分片状态只需读取头部。
constexpr auto get_part_info = ClsMethod<RdTag, ClassId>(op::GET_PART_INFO);
} // namespace method
} // namespace rados::cls::fifo
