// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <boost/algorithm/string.hpp>
#include "rgw_bucket_layout.h"
#include "include/utime.h"

namespace rgw {

// BucketIndexType
// 将索引枚举转成稳定名称，未识别的数值统一显示为 Unknown。
std::string_view to_string(const BucketIndexType& t)
{
  switch (t) {
  case BucketIndexType::Normal: return "Normal";
  case BucketIndexType::Indexless: return "Indexless";
  default: return "Unknown";
  }
}
// 按不区分大小写的名称解析桶是否维护索引。
bool parse(std::string_view str, BucketIndexType& t)
{
  // 普通类型需要继续解释分片参数。
  if (boost::iequals(str, "Normal")) {
    t = BucketIndexType::Normal;
    return true;
  }
  // 只有明确匹配无索引名称才切换到无索引类型。
  if (boost::iequals(str, "Indexless")) {
    t = BucketIndexType::Indexless;
    return true;
  }
  // 未知输入不改写目标，调用方可根据返回值拒绝它。
  return false;
}
// 把索引类型以规范拼写写入 JSON。
void encode_json_impl(const char *name, const BucketIndexType& t, ceph::Formatter *f)
{
  encode_json(name, to_string(t), f);
}
// 解码先取文本，再尝试更新索引类型。
void decode_json_obj(BucketIndexType& t, JSONObj *obj)
{
  std::string str;
  decode_json_obj(str, obj);
  // 这里忽略匹配结果，因此未知字符串会保留传入枚举值。
  parse(str, t);
}

// BucketHashType
// 为取模算法提供跨端一致的文本表示。
std::string_view to_string(const BucketHashType& t)
{
  switch (t) {
  case BucketHashType::Mod: return "Mod";
  default: return "Unknown";
  }
}
// 当前仅识别取模算法，未知名称不设置替代算法。
bool parse(std::string_view str, BucketHashType& t)
{
  if (boost::iequals(str, "Mod")) {
    t = BucketHashType::Mod;
    return true;
  }
  return false;
}
// 在布局字段中保存算法名而非其数值。
void encode_json_impl(const char *name, const BucketHashType& t, ceph::Formatter *f)
{
  encode_json(name, to_string(t), f);
}
// 算法字符串未匹配时沿用原枚举，解析失败不会向外返回。
void decode_json_obj(BucketHashType& t, JSONObj *obj)
{
  std::string str;
  decode_json_obj(str, obj);
  parse(str, t);
}

// bucket_index_normal_layout
// 保留第一版的分片数和算法前缀，将最小片数追加到末尾。
void encode(const bucket_index_normal_layout& l, bufferlist& bl, uint64_t f)
{
  ENCODE_START(2, 1, bl);
  encode(l.num_shards, bl);
  encode(l.hash_type, bl);
  encode(l.min_num_shards, bl);
  ENCODE_FINISH(bl);
}
// 先读实际路由参数，旧版记录不含缩减下限。
void decode(bucket_index_normal_layout& l, bufferlist::const_iterator& bl)
{
  DECODE_START(2, bl);
  decode(l.num_shards, bl);
  decode(l.hash_type, bl);
  // 只有第二版及以后才覆盖下限，新构造对象读取第一版时仍为一。
  if (struct_v >= 2) {
    decode(l.min_num_shards, bl);
  }
  DECODE_FINISH(bl);
}
// 同时输出当前片数和最低片数，让两种约束可以分别传输。
void encode_json_impl(const char *name, const bucket_index_normal_layout& l, ceph::Formatter *f)
{
  f->open_object_section(name);
  encode_json("num_shards", l.num_shards, f);
  encode_json("hash_type", l.hash_type, f);
  encode_json("min_num_shards", l.min_num_shards, f);
  f->close_section();
}
// 从普通索引的 JSON 对象恢复路由和缩减限制。
void decode_json_obj(bucket_index_normal_layout& l, JSONObj *obj)
{
  JSONDecoder::decode_json("num_shards", l.num_shards, obj);
  JSONDecoder::decode_json("hash_type", l.hash_type, obj);

  // if not set in json, set to default value of 1
  // 这里的第四个实参对应必填标志，传一会使缺少该字段的输入抛出解码错误。
  JSONDecoder::decode_json("min_num_shards", l.min_num_shards, obj, 1);
}

// bucket_index_layout
// 二进制记录以索引类型决定后面是否有分片布局。
void encode(const bucket_index_layout& l, bufferlist& bl, uint64_t f)
{
  ENCODE_START(1, 1, bl);
  encode(l.type, bl);
  switch (l.type) {
  // 普通索引需要保存完整路由信息。
  case BucketIndexType::Normal:
    encode(l.normal, bl);
    break;
  // 无索引类型没有附加负载。
  case BucketIndexType::Indexless:
    break;
  }
  ENCODE_FINISH(bl);
}
// 读取类型后再消费对应的分片字段，保持后续字段对齐。
void decode(bucket_index_layout& l, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(l.type, bl);
  switch (l.type) {
  case BucketIndexType::Normal:
    // 只有普通索引会更新内嵌的分片参数。
    decode(l.normal, bl);
    break;
  // 无索引分支保留成员原值，使用前仍要检查类型。
  case BucketIndexType::Indexless:
    break;
  }
  DECODE_FINISH(bl);
}
// JSON 格式固定输出两个成员，无索引时也包含普通布局。
void encode_json_impl(const char *name, const bucket_index_layout& l, ceph::Formatter *f)
{
  f->open_object_section(name);
  encode_json("type", l.type, f);
  encode_json("normal", l.normal, f);
  f->close_section();
}
// 按字段名读取类型和普通布局，不按类型省略解码。
void decode_json_obj(bucket_index_layout& l, JSONObj *obj)
{
  JSONDecoder::decode_json("type", l.type, obj);
  JSONDecoder::decode_json("normal", l.normal, obj);
}

// bucket_index_layout_generation
// 把代号放在布局之前，区分重新分片前后的索引对象。
void encode(const bucket_index_layout_generation& l, bufferlist& bl, uint64_t f)
{
  ENCODE_START(1, 1, bl);
  encode(l.gen, bl);
  encode(l.layout, bl);
  ENCODE_FINISH(bl);
}
// 读回代号及其配套布局，不能只凭片数识别一代。
void decode(bucket_index_layout_generation& l, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(l.gen, bl);
  decode(l.layout, bl);
  DECODE_FINISH(bl);
}
// 把索引类型和分片细节留在布局子对象中。
void encode_json_impl(const char *name, const bucket_index_layout_generation& l, ceph::Formatter *f)
{
  f->open_object_section(name);
  encode_json("gen", l.gen, f);
  encode_json("layout", l.layout, f);
  f->close_section();
}
// 从同一 JSON 项恢复代号和寻址参数。
void decode_json_obj(bucket_index_layout_generation& l, JSONObj *obj)
{
  JSONDecoder::decode_json("gen", l.gen, obj);
  JSONDecoder::decode_json("layout", l.layout, obj);
}

// BucketLogType
// 日志后端与删除标记共用一组名称，未知数值输出占位名。
std::string_view to_string(const BucketLogType& t)
{
  switch (t) {
  case BucketLogType::InIndex: return "InIndex";
  case BucketLogType::FIFO: return "FIFO";
  case BucketLogType::Deleted: return "Deleted";
  default: return "Unknown";
  }
}
// 把日志类型文本还原为选择存储后端的枚举。
bool parse(std::string_view str, BucketLogType& t)
{
  // 同址类型要求后续布局能定位索引代。
  if (boost::iequals(str, "InIndex")) {
    t = BucketLogType::InIndex;
    return true;
  }
  // 独立队列按自己的分片参数访问。
  if (boost::iequals(str, "FIFO")) {
    t = BucketLogType::FIFO;
    return true;
  }
  // 删除标记也是可识别的日志历史状态。
  if (boost::iequals(str, "Deleted")) {
    t = BucketLogType::Deleted;
    return true;
  }
  // 其他字符串不改变现有日志类型。
  return false;
}
// 按规范名称导出日志后端。
void encode_json_impl(const char *name, const BucketLogType& t, ceph::Formatter *f)
{
  encode_json(name, to_string(t), f);
}
// 从 JSON 读取日志类型，未知名称保留原值。
void decode_json_obj(BucketLogType& t, JSONObj *obj)
{
  std::string str;
  decode_json_obj(str, obj);
  parse(str, t);
}

// bucket_index_log_layout
// 同址日志保存宿主索引的代号和普通布局。
void encode(const bucket_index_log_layout& l, bufferlist& bl, uint64_t f)
{
  ENCODE_START(1, 1, bl);
  encode(l.gen, bl);
  encode(l.layout, bl);
  ENCODE_FINISH(bl);
}
// 按存储顺序还原旧日志所依附的索引。
void decode(bucket_index_log_layout& l, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(l.gen, bl);
  decode(l.layout, bl);
  DECODE_FINISH(bl);
}
// 在同址子对象内输出索引代号，与外层日志代号分开。
void encode_json_impl(const char *name, const bucket_index_log_layout& l, ceph::Formatter *f)
{
  f->open_object_section(name);
  encode_json("gen", l.gen, f);
  encode_json("layout", l.layout, f);
  f->close_section();
}
// 从同址子对象读取当时的索引分片快照。
void decode_json_obj(bucket_index_log_layout& l, JSONObj *obj)
{
  JSONDecoder::decode_json("gen", l.gen, obj);
  JSONDecoder::decode_json("layout", l.layout, obj);
}

// bucket_fifo_log_layout
// FIFO 记录只需独立队列的数量与路由算法。
void encode(const bucket_fifo_log_layout& l, bufferlist& bl, uint64_t f)
{
  ENCODE_START(1, 1, bl);
  encode(l.num_shards, bl);
  encode(l.hash_type, bl);
  ENCODE_FINISH(bl);
}
// 读取已保存的队列参数，不根据现在的索引片数重新推算。
void decode(bucket_fifo_log_layout& l, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(l.num_shards, bl);
  decode(l.hash_type, bl);
  DECODE_FINISH(bl);
}
// 向 FIFO 子对象写出独立的片数和算法。
void encode_json_impl(const char *name, const bucket_fifo_log_layout& l, ceph::Formatter *f)
{
  f->open_object_section(name);
  encode_json("num_shards", l.num_shards, f);
  encode_json("hash_type", l.hash_type, f);
  f->close_section();
}
// 按队列自己的 JSON 字段恢复日志路由。
void decode_json_obj(bucket_fifo_log_layout& l, JSONObj *obj)
{
  JSONDecoder::decode_json("num_shards", l.num_shards, obj);
  JSONDecoder::decode_json("hash_type", l.hash_type, obj);
}

// bucket_log_layout
// 每种日志后端只写出自己使用的布局成员。
void encode(const bucket_log_layout& l, bufferlist& bl, uint64_t f)
{
  ENCODE_START(1, 1, bl);
  encode(l.type, bl);
  switch (l.type) {
  // 同址分支带上定位历史索引所需的快照。
  case BucketLogType::InIndex:
    encode(l.in_index, bl);
    break;
  // 独立日志不把内存中的同址快照写入记录。
  case BucketLogType::FIFO:
    encode(l.fifo, bl);
    break;
  // 删除标记后没有参数，外层仍会保留日志代号。
  case BucketLogType::Deleted:
    break;
  }
  ENCODE_FINISH(bl);
}

// 先读取后端标记，再解码与写入端匹配的负载。
void decode(bucket_log_layout& l, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(l.type, bl);
  switch (l.type) {
  // 同址日志需要读回宿主索引代号。
  case BucketLogType::InIndex:
    decode(l.in_index, bl);
    break;
  // FIFO 只恢复队列信息，不能依赖同址成员的内容。
  case BucketLogType::FIFO:
    decode(l.fifo, bl);
    break;
  // 已删除代不再消耗任何布局字段。
  case BucketLogType::Deleted:
    break;
  }
  DECODE_FINISH(bl);
}

// 按日志类型选择 JSON 子对象，删除状态只输出类型。
void encode_json_impl(const char *name, const bucket_log_layout& l, ceph::Formatter *f)
{
  f->open_object_section(name);
  encode_json("type", l.type, f);
  // 同址日志携带历史索引参数。
  if (l.type == BucketLogType::InIndex) {
    encode_json("in_index", l.in_index, f);
  } else if (l.type == BucketLogType::FIFO) {
    // 独立后端输出队列配置，不输出索引快照。
    encode_json("fifo", l.fifo, f);
  }
  f->close_section();
}

// 按已解析的类型选取日志配置，未选中的成员保持原状。
void decode_json_obj(bucket_log_layout& l, JSONObj *obj)
{
  JSONDecoder::decode_json("type", l.type, obj);
  // 同址日志从专用子对象取回索引位置。
  if (l.type == BucketLogType::InIndex) {
    JSONDecoder::decode_json("in_index", l.in_index, obj);
  } else if (l.type == BucketLogType::FIFO) {
    // FIFO 分支只解析独立队列子对象。
    JSONDecoder::decode_json("fifo", l.fifo, obj);
  }
}

// bucket_log_layout_generation
// 以日志代号标识历史中的一项，随后保存该代后端。
void encode(const bucket_log_layout_generation& l, bufferlist& bl, uint64_t f)
{
  ENCODE_START(1, 1, bl);
  encode(l.gen, bl);
  encode(l.layout, bl);
  ENCODE_FINISH(bl);
}
// 读出日志代号后由内层布局选择解码分支。
void decode(bucket_log_layout_generation& l, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(l.gen, bl);
  decode(l.layout, bl);
  DECODE_FINISH(bl);
}
// 外层代号供历史查找，内层对象描述如何读取日志。
void encode_json_impl(const char *name, const bucket_log_layout_generation& l, ceph::Formatter *f)
{
  f->open_object_section(name);
  encode_json("gen", l.gen, f);
  encode_json("layout", l.layout, f);
  f->close_section();
}
// 还原一项日志历史，代号直接取自输入。
void decode_json_obj(bucket_log_layout_generation& l, JSONObj *obj)
{
  JSONDecoder::decode_json("gen", l.gen, obj);
  JSONDecoder::decode_json("layout", l.layout, obj);
}

// BucketReshardState
// 将重新分片阶段映射到元数据中使用的名称。
std::string_view to_string(const BucketReshardState& s)
{
  switch (s) {
  case BucketReshardState::None: return "None";
  case BucketReshardState::InLogrecord: return "InLogrecord";
  case BucketReshardState::InProgress: return "InProgress";
  default: return "Unknown";
  }
}
// 忽略大小写识别迁移阶段，只有匹配后才改写状态。
bool parse(std::string_view str, BucketReshardState& s)
{
  // 明确的空闲状态可以清除原有迁移标记。
  if (boost::iequals(str, "None")) {
    s = BucketReshardState::None;
    return true;
  }
  // 增量记录阶段允许复制存量时继续记录变更。
  if (boost::iequals(str, "InLogrecord")) {
    s = BucketReshardState::InLogrecord;
    return true;
  }
  // 阻塞迁移阶段与记录增量阶段使用不同状态。
  if (boost::iequals(str, "InProgress")) {
    s = BucketReshardState::InProgress;
    return true;
  }
  // 未知阶段返回失败，不能据此认定迁移结束。
  return false;
}
// 用阶段名传输当前迁移状态。
void encode_json_impl(const char *name, const BucketReshardState& s, ceph::Formatter *f)
{
  encode_json(name, to_string(s), f);
}
// 解析阶段名时未检查返回值，未知名称不会清空原状态。
void decode_json_obj(BucketReshardState& s, JSONObj *obj)
{
  std::string str;
  decode_json_obj(str, obj);
  parse(str, s);
}


// BucketLayout
// 第三版桶布局在迁移信息和日志历史后追加进度复查时间。
void encode(const BucketLayout& l, bufferlist& bl, uint64_t f)
{
  ENCODE_START(3, 1, bl);
  // 先保存迁移状态及当前和目标两代，目标为空也会编码存在信息。
  encode(l.resharding, bl);
  encode(l.current_index, bl);
  encode(l.target_index, bl);
  // 历史包含尚未裁剪的日志代，不能只保留最后一项。
  encode(l.logs, bl);
  encode(l.judge_reshard_lock_time, bl);
  ENCODE_FINISH(bl);
}
// 按布局版本兼容尚未单独保存日志历史或复查时间的桶。
void decode(BucketLayout& l, bufferlist::const_iterator& bl)
{
  DECODE_START(3, bl);
  decode(l.resharding, bl);
  decode(l.current_index, bl);
  decode(l.target_index, bl);
  // 第一版没有日志数组，重用对象时先去掉旧历史。
  if (struct_v < 2) {
    l.logs.clear();
    // initialize the log layout to match the current index layout
    // 仅普通索引能承载同址日志，无索引桶保持空历史。
    if (l.current_index.layout.type == BucketIndexType::Normal) {
      // 补建第零代日志，内层仍使用当前索引本身的代号。
      l.logs.push_back(log_layout_from_index(0, l.current_index));
    }
  } else {
    // 第二版起直接采用记录中的历史，不再从当前索引反推。
    decode(l.logs, bl);
  }
  // 第三版起才有用于判断何时复查迁移锁的时间点。
  if (struct_v >= 3) {
    decode(l.judge_reshard_lock_time, bl);
  }
  DECODE_FINISH(bl);
}
// 导出桶布局时保留迁移状态、各代布局及时间。
void encode_json_impl(const char *name, const BucketLayout& l, ceph::Formatter *f)
{
  f->open_object_section(name);
  encode_json("resharding", l.resharding, f);
  encode_json("current_index", l.current_index, f);
  // 无迁移目标时省略该字段，避免构造虚假的第零代目标。
  if (l.target_index) {
    encode_json("target_index", *l.target_index, f);
  }
  f->open_array_section("logs");
  // 按原顺序输出历史项，最后一项仍对应最新日志。
  for (const auto& log : l.logs) {
    encode_json("log", log, f);
  }
  f->close_section(); // logs[]
  // 将墙钟时间转成 JSON 时间编码使用的类型。
  utime_t jt(l.judge_reshard_lock_time);
  encode_json("judge_reshard_lock_time", jt, f);
  f->close_section();
}
// 按字段读取桶布局，JSON 路径没有按二进制版本补建日志的步骤。
void decode_json_obj(BucketLayout& l, JSONObj *obj)
{
  JSONDecoder::decode_json("resharding", l.resharding, obj);
  JSONDecoder::decode_json("current_index", l.current_index, obj);
  // 未给出目标时由可选类型的解码器处理缺失值。
  JSONDecoder::decode_json("target_index", l.target_index, obj);
  // 读取外部提供的历史顺序，不自行重排日志代。
  JSONDecoder::decode_json("logs", l.logs, obj);
  utime_t ut;
  JSONDecoder::decode_json("judge_reshard_lock_time", ut, obj);
  // 把传输用时间转换回可与当前墙钟比较的时间点。
  l.judge_reshard_lock_time = ut.to_real_time();
}

} // namespace rgw
