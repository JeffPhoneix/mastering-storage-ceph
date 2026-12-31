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

/* N.B., this header defines fundamental serialized types.  Do not
 * introduce changes or include files which can only be compiled in
 * radosgw or OSD contexts (e.g., rgw_sal.h, rgw_common.h)
 */

#pragma once

#include <algorithm>
#include <cmath>
#include <optional>
#include <string>
#include "include/encoding.h"
#include "common/ceph_json.h"

namespace rgw {

// 索引类型决定对象写入是否还需要维护可供列举的名字条目。
enum class BucketIndexType : uint8_t {
  // 普通桶按对象哈希键定位分片，RADOS 写完对象头后还要异步提交名字索引更新。
  Normal, // normal hash-based sharded index layout
  // 无索引桶的 RADOS 写入跳过索引准备和完成，不能依赖列表发现对象。
  Indexless, // no bucket index, so listing is unsupported
};

// 返回元数据 JSON 使用的索引类型名称。
std::string_view to_string(const BucketIndexType& t);
// 忽略大小写匹配已知类型，失败时保留原值。
bool parse(std::string_view str, BucketIndexType& t);
// 索引类型在 JSON 中使用名称而非枚举序号。
void encode_json_impl(const char *name, const BucketIndexType& t, ceph::Formatter *f);
// 读取类型字符串，未知名称不触发显式解析异常。
void decode_json_obj(BucketIndexType& t, JSONObj *obj);

inline std::ostream& operator<<(std::ostream& out, const BucketIndexType& t)
{
  return out << to_string(t);
}

// 分片算法随布局持久化，读取旧代时按该代参数解释。
enum class BucketHashType : uint8_t {
  // 当前定义的算法以哈希值取模选择分片。
  Mod, // rjenkins hash of object name, modulo num_shards
};

// 提供哈希算法的规范名称。
std::string_view to_string(const BucketHashType& t);
// 只接受大小写不同的 Mod 拼写。
bool parse(std::string_view str, BucketHashType& t);
// 把分片算法写成可跨端读取的字符串。
void encode_json_impl(const char *name, const BucketHashType& t, ceph::Formatter *f);
// 从布局字段恢复算法，无法匹配时不改写枚举。
void decode_json_obj(BucketHashType& t, JSONObj *obj);

// 普通索引同时保存当前路由参数和重新分片时的数量下限。
struct bucket_index_normal_layout {
  // 记录原始分片数，旧桶的零值在计算有效数量时按一片处理。
  uint32_t num_shards = 1;

  // the fewest number of shards this bucket layout allows
  // 下限用于约束缩减，不改变当前对象落在哪个分片。
  uint32_t min_num_shards = 1;

  // 默认按取模方式选择桶索引分片。
  BucketHashType hash_type = BucketHashType::Mod;

  friend std::ostream& operator<<(std::ostream& out,
				  const bucket_index_normal_layout& l) {
    out << "num_shards=" << l.num_shards << ", min_num_shards=" <<
      l.min_num_shards << ", hash_type=" << to_string(l.hash_type);
    return out;
  }
};

// 只比较决定分片映射的数量和算法，下限不同仍可相等。
inline bool operator==(const bucket_index_normal_layout& l,
                       const bucket_index_normal_layout& r) {
  return l.num_shards == r.num_shards
      && l.hash_type == r.hash_type;
}
// 沿用路由参数的比较规则，单改下限不会判为不同。
inline bool operator!=(const bucket_index_normal_layout& l,
                       const bucket_index_normal_layout& r) {
  return !(l == r);
}

// 写入当前分片参数和版本二新增的数量下限。
void encode(const bucket_index_normal_layout& l, bufferlist& bl, uint64_t f=0);
// 兼容没有下限字段的第一版二进制记录。
void decode(bucket_index_normal_layout& l, bufferlist::const_iterator& bl);
// 导出原始分片数，保留旧桶零值的含义。
void encode_json_impl(const char *name, const bucket_index_normal_layout& l, ceph::Formatter *f);
// 从 JSON 提取分片数、算法及缩减下限。
void decode_json_obj(bucket_index_normal_layout& l, JSONObj *obj);

// 用类型标明附带的普通索引参数是否参与寻址。
struct bucket_index_layout {
  // 未指定类型时按普通索引初始化。
  BucketIndexType type = BucketIndexType::Normal;

  // TODO: variant of layout types?
  // 无索引布局也有此成员，但二进制格式不会写入它。
  bucket_index_normal_layout normal;

  friend std::ostream& operator<<(std::ostream& out, const bucket_index_layout& l) {
    out << "type=" << to_string(l.type) << ", normal=" << l.normal;
    return out;
  }
};

// 比较时还会检查普通布局成员，即使类型同为无索引。
inline bool operator==(const bucket_index_layout& l,
                       const bucket_index_layout& r) {
  return l.type == r.type && l.normal == r.normal;
}
// 任一类型或参与比较的路由参数变化都会判为不同。
inline bool operator!=(const bucket_index_layout& l,
                       const bucket_index_layout& r) {
  return !(l == r);
}

// 保存类型并按类型选择是否附带分片参数。
void encode(const bucket_index_layout& l, bufferlist& bl, uint64_t f=0);
// 先读类型，避免把无索引记录的后续字节当作分片参数。
void decode(bucket_index_layout& l, bufferlist::const_iterator& bl);
// JSON 同时包含类型和普通布局成员。
void encode_json_impl(const char *name, const bucket_index_layout& l, ceph::Formatter *f);
// 读取两个成员后仍需按类型判断能否使用普通索引。
void decode_json_obj(bucket_index_layout& l, JSONObj *obj);

// 同一桶在重新分片前后可同时拥有参数相近的不同代索引。
struct bucket_index_layout_generation {
  // 代号为零兼容不带代号的旧分片对象名。
  uint64_t gen = 0;
  // 这一代使用自己的索引类型和分片参数。
  bucket_index_layout layout;

  friend std::ostream& operator<<(std::ostream& out, const bucket_index_layout_generation& g) {
    out << "gen=" << g.gen;
    return out;
  }
};

// 即使分片数量相同，代号不同也指向不同代索引。
inline bool operator==(const bucket_index_layout_generation& l,
                       const bucket_index_layout_generation& r) {
  return l.gen == r.gen && l.layout == r.layout;
}
// 代号和内层布局任一不匹配就判为不同。
inline bool operator!=(const bucket_index_layout_generation& l,
                       const bucket_index_layout_generation& r) {
  return !(l == r);
}

// 将索引代号与其寻址参数打包。
void encode(const bucket_index_layout_generation& l, bufferlist& bl, uint64_t f=0);
// 恢复代号及对应布局，供当前代或目标代复用。
void decode(bucket_index_layout_generation& l, bufferlist::const_iterator& bl);
// 在 JSON 中分开表示索引代号和布局。
void encode_json_impl(const char *name, const bucket_index_layout_generation& l, ceph::Formatter *f);
// 读取指定代的布局，不在此切换当前索引。
void decode_json_obj(bucket_index_layout_generation& l, JSONObj *obj);


// 桶索引日志记录名字变更，日志存储方式可随代次变化。
enum class BucketLogType : uint8_t {
  // colocated with bucket index, so the log layout matches the index layout
  // 日志与索引同处一组分片，需要保留对应索引代。
  InIndex,  // 0
  // log generation has been removed.
  // 该代日志已删除，不再有可遍历的日志分片。
  Deleted,  // 1
  // independent FIFO objects
  // 独立队列有自己的分片数，可以少于索引分片数。
  FIFO,     // 2
};

// 返回日志后端或已删除状态的规范名称。
std::string_view to_string(const BucketLogType& t);
// 按名称识别日志类型，无法识别时返回假。
bool parse(std::string_view str, BucketLogType& t);
// 写出决定后续日志字段的类型名。
void encode_json_impl(const char *name, const BucketLogType& t, ceph::Formatter *f);
// 读取日志类型以选择匹配的布局成员。
void decode_json_obj(BucketLogType& t, JSONObj *obj);

inline std::ostream& operator<<(std::ostream& out, const BucketLogType &log_type)
{
  switch (log_type) {
    case BucketLogType::InIndex:
      return out << "InIndex";
    case BucketLogType::FIFO:
      return out << "FIFO";
    case BucketLogType::Deleted:
      return out << "Deleted";
    default:
      return out << "Unknown";
  }
}

// 同址日志必须能反查当时承载它的索引。
struct bucket_index_log_layout {
  // 记录关联的索引代号，外层日志代号由调用方另行分配。
  uint64_t gen = 0;
  // 保存该代的普通分片布局，以便换代后仍能读取旧日志。
  bucket_index_normal_layout layout;
  // 把同址日志转换为可交给索引服务的普通索引描述。
  operator bucket_index_layout_generation() const {
    bucket_index_layout_generation bilg;
    bilg.gen = gen;
    // 同址日志依赖实际索引分片，转换结果使用普通类型。
    bilg.layout.type = BucketIndexType::Normal;
    bilg.layout.normal = layout;
    return bilg;
  }
};

// 把宿主索引代号与分片布局一并写入。
void encode(const bucket_index_log_layout& l, bufferlist& bl, uint64_t f=0);
// 从同址日志记录恢复宿主索引参数。
void decode(bucket_index_log_layout& l, bufferlist::const_iterator& bl);
// 在日志子对象中导出所引用的索引代。
void encode_json_impl(const char *name, const bucket_index_log_layout& l, ceph::Formatter *f);
// 从子对象读取索引代及其普通布局。
void decode_json_obj(bucket_index_log_layout& l, JSONObj *obj);

// layout for FIFO-backed bilog
// 独立 FIFO 日志按自己的参数分片。
struct bucket_fifo_log_layout {
  // 未根据索引规模计算时默认使用七个队列分片。
  uint32_t num_shards = 7;
  // 日志队列的路由算法独立存放。
  BucketHashType hash_type = BucketHashType::Mod;
};

// 队列数量和算法都相同才视为同一分片布局。
inline bool operator==(const bucket_fifo_log_layout& l,
                       const bucket_fifo_log_layout& r) {
  return l.num_shards == r.num_shards && l.hash_type == r.hash_type;
}
// 沿用 FIFO 路由参数的相等判断。
inline bool operator!=(const bucket_fifo_log_layout& l,
                       const bucket_fifo_log_layout& r) {
  return !(l == r);
}

// 独立日志只保存队列分片数和算法。
void encode(const bucket_fifo_log_layout& l, bufferlist& bl, uint64_t f=0);
// 读取 FIFO 路由参数，无需旧索引代号。
void decode(bucket_fifo_log_layout& l, bufferlist::const_iterator& bl);
// 导出独立队列布局供日志元数据传输。
void encode_json_impl(const char *name, const bucket_fifo_log_layout& l, ceph::Formatter *f);
// 从 FIFO 子对象恢复队列参数。
void decode_json_obj(bucket_fifo_log_layout& l, JSONObj *obj);

// 日志类型决定持久化哪一份内嵌布局。
struct bucket_log_layout {
  // 默认沿用与索引同址的日志方式。
  BucketLogType type = BucketLogType::InIndex;

  // 同址时用于查找宿主索引，独立队列编码不会保存此成员。
  bucket_index_log_layout in_index;
  // 仅 FIFO 类型按这组参数访问队列。
  bucket_fifo_log_layout  fifo;

  friend std::ostream& operator<<(std::ostream& out, const bucket_log_layout& l) {
    out << "type=" << to_string(l.type);
    if (l.type == BucketLogType::InIndex) {
      out << ", in_index.gen=" << l.in_index.gen
          << ", in_index.num_shards=" << l.in_index.layout.num_shards;
    } else if (l.type == BucketLogType::FIFO) {
      out << ", fifo.num_shards=" << l.fifo.num_shards;
    }
    return out;
  }
};

// 按类型写入日志负载，已删除代只保留类型。
void encode(const bucket_log_layout& l, bufferlist& bl, uint64_t f=0);
// 按记录类型还原有效成员，不清理未选中的成员。
void decode(bucket_log_layout& l, bufferlist::const_iterator& bl);
// 只输出当前后端对应的 JSON 子对象。
void encode_json_impl(const char *name, const bucket_log_layout& l, ceph::Formatter *f);
// 根据类型读取所需子对象，已删除代无需附加参数。
void decode_json_obj(bucket_log_layout& l, JSONObj *obj);

// 日志历史中的一项把日志代号与当时的后端绑定。
struct bucket_log_layout_generation {
  // 日志消费者按此代号查找历史位置。
  uint64_t gen = 0;
  // 该代的后端决定从索引分片还是独立队列读取。
  bucket_log_layout layout;

  friend std::ostream& operator<<(std::ostream& out, const bucket_log_layout_generation& g) {
    out << "gen=" << g.gen << ", layout=[ " << g.layout << " ]";
    return out;
  }
};

// 为每个日志布局附上独立的日志代号。
void encode(const bucket_log_layout_generation& l, bufferlist& bl, uint64_t f=0);
// 恢复历史项时保留记录中的代号。
void decode(bucket_log_layout_generation& l, bufferlist::const_iterator& bl);
// 将单代日志导出为代号和后端布局。
void encode_json_impl(const char *name, const bucket_log_layout_generation& l, ceph::Formatter *f);
// 解析历史数组中的一代日志。
void decode_json_obj(bucket_log_layout_generation& l, JSONObj *obj);

// return a log layout that shares its layout with the index
// 用调用方的日志代号包装索引快照，两个代号无需相等。
inline bucket_log_layout_generation log_layout_from_index(
    uint64_t gen, const bucket_index_layout_generation& index)
{
  return {gen, {BucketLogType::InIndex, {index.gen, index.layout.normal}}};
}

// compute an appropriate number of bilog shards for a given index shard count
// upon reshard. uses logarithmic formula to keep the bilog shard count much lower,
// growing slowly every time index shards double, bilog gets 2 more shards.
// typically ranges from 7 to 21 across the default index max shards 11 to 1999 shards.
// 按索引规模估算独立日志分片数，参数和结果均以分片为单位。
inline uint32_t bilog_shards_for_index(uint32_t index_shards,
                                       uint32_t min_shards = 7,
                                       uint32_t max_shards = 0)
{
  // 零片直接取下限，避免对零取对数，也跳过后面的上限裁剪。
  if (index_shards == 0) {
    return min_shards;
  }
  // 先将以二为底的对数翻倍，再截去小数部分。
  auto v = static_cast<uint32_t>(std::log2(index_shards) * 2.0);
  // 小规模索引也要满足日志分片下限。
  v = std::max(v, min_shards);
  // 上限为零表示不限制，正上限最后生效。
  if (max_shards > 0) {
    v = std::min(v, max_shards);
  }
  return v;
}

// return a log layout backed by independent FIFO objects
// 为新日志代构造独立队列布局，分片规模由对应索引推算。
inline bucket_log_layout_generation fifo_log_layout_from_index(
    uint64_t gen, const bucket_index_layout_generation& index)
{
  bucket_log_layout_generation log;
  log.gen = gen;
  log.layout.type = BucketLogType::FIFO;
  // 内存中同时填入索引快照，FIFO 的序列化只保留队列参数。
  log.layout.in_index = {index.gen, index.layout.normal};
  // 按原始索引分片数计算，旧桶零值会走下限分支。
  log.layout.fifo.num_shards = bilog_shards_for_index(index.layout.normal.num_shards);
  return log;
}

// 按值捕获目标日志代号，供历史容器查找使用。
inline auto matches_gen(uint64_t gen)
{
  return [gen] (const bucket_log_layout_generation& l) { return l.gen == gen; };
}

// 直接从同址成员重建索引，不能指望从持久化的 FIFO 布局还原宿主。
inline bucket_index_layout_generation log_to_index_layout(const bucket_log_layout_generation& log_layout)
{
  bucket_index_layout_generation index;
  // 使用内层索引代号，避免把日志代号误作索引对象名的一部分。
  index.gen = log_layout.layout.in_index.gen;
  index.layout.normal = log_layout.layout.in_index.layout;
  return index;
}

// 桶实例记录重新分片的阶段，实际写入还受分片端检查约束。
enum class BucketReshardState : uint8_t {
  // 当前没有进行中的布局迁移。
  None,
  // 此阶段阻止并发索引修改，异步完成遇到重分片忙时由完成管理器排队重试。
  InProgress,
  // 复制期间记录增量，供后续阶段追平变更。
  InLogrecord,
};
// 返回迁移阶段的规范名称。
std::string_view to_string(const BucketReshardState& s);
// 将已知阶段名映射到状态，失败不覆盖原值。
bool parse(std::string_view str, BucketReshardState& s);
// 按名称传输迁移阶段。
void encode_json_impl(const char *name, const BucketReshardState& s, ceph::Formatter *f);
// 从 JSON 恢复阶段，操作本身由重新分片流程执行。
void decode_json_obj(BucketReshardState& s, JSONObj *obj);

// describes the layout of bucket index objects
// 桶实例同时保存当前索引、可选目标及尚需访问的日志代。
struct BucketLayout {
  // 初始状态没有迁移任务。
  BucketReshardState resharding = BucketReshardState::None;

  // current bucket index layout
  // 正常对象寻址按当前代计算索引对象名，不能提前使用目标代。
  bucket_index_layout_generation current_index;

  // target index layout of a resharding operation
  // 迁移期间暂存新布局，提交切换时移入当前代并清空此项。
  std::optional<bucket_index_layout_generation> target_index;

  // history of untrimmed bucket log layout generations, with the current
  // generation at the back()
  // 按历史顺序保留各代，访问末尾的当前日志前需检查容器非空。
  std::vector<bucket_log_layout_generation> logs;

  // via this time to judge if the bucket is resharding, when the reshard status
  // of bucket changed or the reshard status is read, this time will be updated
  // 墙钟时间用于判断何时复查迁移进度，本字段本身不持有锁。
  ceph::real_time judge_reshard_lock_time;

  friend std::ostream& operator<<(std::ostream& out, const BucketLayout& l) {
    std::stringstream ss;
    if (l.target_index) {
      ss << *l.target_index;
    } else {
      ss << "none";
    }
    out << "resharding=" << to_string(l.resharding) <<
      ", current_index=[" << l.current_index << "], target_index=[" <<
      ss.str() << "], logs.size()=" << l.logs.size() <<
      ", judge_reshard_lock_time=" << l.judge_reshard_lock_time;

    return out;
  }
};

// 将迁移阶段与两代索引、日志历史和复查时间写入桶布局。
void encode(const BucketLayout& l, bufferlist& bl, uint64_t f=0);
// 读取旧记录时按版本补足缺失的日志布局。
void decode(BucketLayout& l, bufferlist::const_iterator& bl);
// 导出桶布局时仅在目标存在时输出目标代。
void encode_json_impl(const char *name, const BucketLayout& l, ceph::Formatter *f);
// 读取布局及时间字段，不执行二进制旧版本的日志推导。
void decode_json_obj(BucketLayout& l, JSONObj *obj);


// 计算遍历所需的有效片数，不改写用于兼容旧对象名的原始值。
inline uint32_t num_shards(const bucket_index_normal_layout& index) {
  // old buckets used num_shards=0 to mean 1
  return index.num_shards > 0 ? index.num_shards : 1;
}
// 只有普通索引能查询片数，无索引调用方必须先分流。
inline uint32_t num_shards(const bucket_index_layout& index) {
  ceph_assert(index.type == BucketIndexType::Normal);
  return num_shards(index.normal);
}
// 从指定索引代取片数，代号不参与数量计算。
inline uint32_t num_shards(const bucket_index_layout_generation& index) {
  return num_shards(index.layout);
}

// FIFO 的零片配置在遍历时也按一片解释。
inline uint32_t num_shards(const bucket_fifo_log_layout& fifo) {
  return fifo.num_shards > 0 ? fifo.num_shards : 1;
}
// 按日志实际存储方式选择分片计数来源。
inline uint32_t num_shards(const bucket_log_layout& log) {
  switch (log.type) {
  // 同址日志沿用这代日志记录的索引参数。
  case BucketLogType::InIndex:
    return num_shards(log.in_index.layout);
  // 独立日志直接使用队列片数。
  case BucketLogType::FIFO:
    return num_shards(log.fifo);
  // 已删除或未知类型没有可枚举的日志分片。
  default:
    return 0;
  }
}
// 按指定的历史代计算，避免误用最新一代的分片数。
inline uint32_t num_shards(const bucket_log_layout_generation& log) {
  return num_shards(log.layout);
}

// 仅查询当前索引的有效片数，要求当前类型为普通索引。
inline uint32_t current_num_shards(const BucketLayout& layout) {
  return num_shards(layout.current_index);
}
// 直接读取当前普通布局的下限，不对零值做归一化。
inline uint32_t current_min_layout_shards(const BucketLayout& layout) {
  return layout.current_index.layout.normal.min_num_shards;
}
// 识别无需更新名字索引的布局。
inline bool is_layout_indexless(const bucket_index_layout_generation& layout) {
  return layout.layout.type == BucketIndexType::Indexless;
}
// 只有普通索引具备可重新分片的布局，此处不检查迁移阶段。
inline bool is_layout_reshardable(const bucket_index_layout_generation& layout) {
  return layout.layout.type == BucketIndexType::Normal;
}
// 根据当前代判断桶是否支持重新分片。
inline bool is_layout_reshardable(const BucketLayout& layout) {
  return is_layout_reshardable(layout.current_index);
}
// 返回当前索引类型的名称，不展示迁移目标。
inline std::string_view current_layout_desc(const BucketLayout& layout) {
  return rgw::to_string(layout.current_index.layout.type);
}

} // namespace rgw
