// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <algorithm>
#include <cstdint>
#include <map>
#include <optional>
#include <ostream>
#include <string>
#include <vector>

#include <boost/container/flat_set.hpp>

#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif
#include "include/buffer.h"
#include "include/container_ios.h"
#include "include/encoding.h"
#include "include/types.h"

#include "common/ceph_time.h"
#include "common/Formatter.h"

class JSONObj;

namespace rados::cls::fifo {
// 队列元数据用实例标识和序号共同判定更新依据是否过期。
struct objv {
  // 区分同名对象的不同创建实例，避免重建后旧版本误匹配。
  std::string instance;
  // 同一实例内的更新序号，默认新建路径从一开始。
  std::uint64_t ver{0};

  // 把实例字符串和序号成对写入版本封装。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(instance, bl);
    encode(ver, bl);
    ENCODE_FINISH(bl);
  }
  // 先恢复实例再读序号，比较时两者缺一不可。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(instance, bl);
    decode(ver, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const {
    f->dump_string("instance", instance);
    f->dump_unsigned("ver", ver);
  }
  static std::list<objv> generate_test_instances() {
    std::list<objv> o;
    o.emplace_back();
    o.emplace_back();
    o.back().instance = "instance";
    o.back().ver = 1;
    return o;
  }
  void decode_json(JSONObj* obj);

  // 服务端只接受实例和序号都相同的条件更新。
  bool operator ==(const objv& rhs) const {
    return (instance == rhs.instance &&
	    ver == rhs.ver);
  }
  // 客户端回填缓存前，任一分量变化都表示原快照已失效。
  bool operator !=(const objv& rhs) const {
    return (instance != rhs.instance ||
	    ver != rhs.ver);
  }
  // 刷新缓存只接纳同一实例中不早于当前快照的版本。
  bool same_or_later(const objv& rhs) const {
    return (instance == rhs.instance &&
	    ver >= rhs.ver);
  }

  // 实例为空就无法作为更新依据，即使序号非零。
  bool empty() const {
    return instance.empty();
  }

  std::string to_str() const {
    return fmt::format("{}{{{}}}", instance, ver);
  }
};
WRITE_CLASS_ENCODER(objv)
inline std::ostream& operator <<(std::ostream& os, const objv& objv)
{
  return os << objv.to_str();
}

// 元数据与各分片共享同一组以字节计的容量参数。
struct data_params {
  // 整个分片的大小预算，追加位置从对象起点算起。
  std::uint64_t max_part_size{0};
  // 每条用户载荷的上限，由客户端在组批前逐条检查。
  std::uint64_t max_entry_size{0};
  // 可开始写入最大条目的最后偏移，超过该值才判满。
  std::uint64_t full_size_threshold{0};

  // 持久化两项上限及已扣除最大条目开销的阈值。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(max_part_size, bl);
    encode(max_entry_size, bl);
    encode(full_size_threshold, bl);
    ENCODE_FINISH(bl);
  }
  // 直接读取创建时算出的阈值，读取分片时不重新推导。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(max_part_size, bl);
    decode(max_entry_size, bl);
    decode(full_size_threshold, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const {
    f->dump_unsigned("max_part_size", max_part_size);
    f->dump_unsigned("max_entry_size", max_entry_size);
    f->dump_unsigned("full_size_threshold", full_size_threshold);
  }
  static std::list<data_params> generate_test_instances() {
    std::list<data_params> o;
    o.emplace_back();
    o.emplace_back();
    o.back().max_part_size = 1;
    o.back().max_entry_size = 2;
    o.back().full_size_threshold = 3;
    return o;
  }
  void decode_json(JSONObj* obj);

  // 重复初始化要求两项大小和阈值全部一致。
  auto operator <=>(const data_params&) const = default;
};
WRITE_CLASS_ENCODER(data_params)
inline std::ostream& operator <<(std::ostream& m, const data_params& d) {
  return m << "max_part_size: " << d.max_part_size << ", "
	   << "max_entry_size: " << d.max_entry_size << ", "
	   << "full_size_threshold: " << d.full_size_threshold;
}

// 客户端在元数据中登记跨对象步骤，打开队列时可继续处理。
struct journal_entry {
  // 枚举值既写入协议，也决定日志集合中的操作顺序。
  enum class Op {
    // 默认占位状态不能作为有效日志项编码。
    unknown  = -1,
    // 先初始化指定编号的分片。
    create   = 1,
    // 将已准备的分片选作追加头。
    set_head = 2,
    // 清理指定分片对象。
    remove   = 3,
  } op{Op::unknown};

  // 操作针对的分片号，负值表示尚未指定。
  std::int64_t part_num{-1};

  // 只有已知操作和非负分片号的组合才可供恢复使用。
  bool valid() const {
    using enum Op;
    switch (op) {
    // 三种操作对目标编号采用同一检查。
    case create: [[fallthrough]];
    case set_head: [[fallthrough]];
    case remove:
      return part_num >= 0;

    // 未识别的操作不能交给客户端重放。
    default:
      return false;
    }
  }

  // 解码时先构造占位项，再从缓冲区填入操作和编号。
  journal_entry() = default;
  // 新建日志项用操作和目标分片共同标识一个步骤。
  journal_entry(Op op, std::int64_t part_num)
    : op(op), part_num(part_num) {}

  // 保持原有整数操作码、分片号和标签的编码顺序。
  void encode(ceph::buffer::list& bl) const {
    // 编码前断言操作和编号有效，避免写出占位项。
    ceph_assert(valid());
    ENCODE_START(1, 1, bl);
    encode((int)op, bl);
    encode(part_num, bl);
    // 旧格式仍占一个字符串位置，当前写入空标签。
    std::string part_tag;
    encode(part_tag, bl);
    ENCODE_FINISH(bl);
  }
  // 这里只还原字段，元数据解码器在插入集合前另行检查有效性。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    int i;
    // 先按线上整数宽度读取，再转回枚举。
    decode(i, bl);
    op = static_cast<Op>(i);
    decode(part_num, bl);
    // 消费历史标签以便游标落到下一项。
    std::string part_tag;
    decode(part_tag, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const {
    f->dump_int("op", (int)op);
    f->dump_int("part_num", part_num);
  }

  // 默认先按操作再按编号排序，只有两项都相同才会去重。
  auto operator <=>(const journal_entry&) const = default;
};
WRITE_CLASS_ENCODER(journal_entry)
inline std::ostream& operator <<(std::ostream& m, const journal_entry::Op& o) {
  switch (o) {
  case journal_entry::Op::unknown:
    return m << "Op::unknown";
  case journal_entry::Op::create:
    return m << "Op::create";
  case journal_entry::Op::set_head:
    return m << "Op::set_head";
  case journal_entry::Op::remove:
    return m << "Op::remove";
  }
  return m << "Bad value: " << static_cast<int>(o);
}
inline std::ostream& operator <<(std::ostream& m, const journal_entry& j) {
  return m << "op: " << j.op << ", "
	   << "part_num: " << j.part_num;
}

// This is actually a useful builder, since otherwise we end up with
// four uint64_ts in a row and only care about a subset at a time.
// 组装一次元数据增量，客户端缓存与服务端对象共用应用规则。
class update {
  // 可选的新队尾，限定最早保留的分片。
  std::optional<std::int64_t> tail_part_num_;
  // 可选的新队头，指向后续追加目标。
  std::optional<std::int64_t> head_part_num_;
  // 本次指定的可写分片编号下界。
  std::optional<std::int64_t> min_push_part_num_;
  // 本次指定的已准备分片编号上界。
  std::optional<std::int64_t> max_push_part_num_;
  // 待登记的日志项，应用时由目标集合去重。
  std::vector<fifo::journal_entry> journal_entries_add_;
  // 待移除的日志项，在新增项之后处理。
  std::vector<fifo::journal_entry> journal_entries_rm_;

public:

  // 设置队尾并返回当前构造器，便于连同日志一起提交。
  update&& tail_part_num(std::optional<std::int64_t> num) noexcept {
    tail_part_num_ = num;
    return std::move(*this);
  }
  // 保留未指定状态，避免误把队尾重置为零。
  auto tail_part_num() const noexcept {
    return tail_part_num_;
  }

  // 指定新的追加分片，实际切换要等更新被应用。
  update&& head_part_num(std::optional<std::int64_t> num) noexcept {
    head_part_num_ = num;
    return std::move(*this);
  }
  // 读取候选队头，空值表示这次不切换。
  auto head_part_num() const noexcept {
    return head_part_num_;
  }

  // 记录新的可写下界，空值撤销本次对下界的指定。
  update&& min_push_part_num(std::optional<std::int64_t> num)
    noexcept {
    min_push_part_num_ = num;
    return std::move(*this);
  }
  // 供编码和应用阶段判断是否覆盖可写下界。
  auto min_push_part_num() const noexcept {
    return min_push_part_num_;
  }

  // 登记已准备的最高编号，可与设定队头合并提交。
  update&& max_push_part_num(std::optional<std::int64_t> num) noexcept {
    max_push_part_num_ = num;
    return std::move(*this);
  }
  // 读取本次上界变更，未指定时沿用对象中的上界。
  auto max_push_part_num() const noexcept {
    return max_push_part_num_;
  }

  // 逐项收集需要客户端后续执行的步骤。
  update&& journal_entry_add(fifo::journal_entry entry) {
    journal_entries_add_.push_back(std::move(entry));
    return std::move(*this);
  }
  // 整批替换待登记项，供服务端接收解码后的向量。
  update&& journal_entries_add(
    std::optional<std::vector<fifo::journal_entry>>&& entries) {
    // 有值时接管向量的存储，覆盖此前逐项收集的内容。
    if (entries) {
      journal_entries_add_ = std::move(*entries);
    } else {
      // 缺省时清空构造器的新增列表，不影响已持久化的日志。
      journal_entries_add_.clear();
    }
    return std::move(*this);
  }
  // 持有更新对象时可借用新增列表进行比较或编码。
  const auto& journal_entries_add() const & noexcept {
    return journal_entries_add_;
  }
  // 消费临时更新对象时允许移走整组新增项。
  auto&& journal_entries_add() && noexcept {
    return std::move(journal_entries_add_);
  }

  // 记录一个已处理步骤，应用更新时才从日志集合删除。
  update&& journal_entry_rm(fifo::journal_entry entry) {
    journal_entries_rm_.push_back(std::move(entry));
    return std::move(*this);
  }
  // 用请求中的整批移除项替换此前的删除计划。
  update&& journal_entries_rm(
    std::optional<std::vector<fifo::journal_entry>>&& entries) {
    // 有值时移入删除列表，原向量不再持有这些项。
    if (entries) {
      journal_entries_rm_ = std::move(*entries);
    } else {
      // 未提供列表就撤销本次计划的所有删除。
      journal_entries_rm_.clear();
    }
    return std::move(*this);
  }
  // 应用更新时只遍历移除列表，保留构造器中的数据。
  const auto& journal_entries_rm() const & noexcept {
    return journal_entries_rm_;
  }
  // 从即将销毁的更新对象转移删除列表。
  auto&& journal_entries_rm() && noexcept {
    return std::move(journal_entries_rm_);
  }
  friend std::ostream& operator <<(std::ostream& m, const update& u);
};
inline std::ostream& operator <<(std::ostream& m, const update& u) {
  bool prev = false;
  if (u.tail_part_num_) {
    m << "tail_part_num: " << *u.tail_part_num_;
    prev = true;
  }
  if (u.head_part_num_) {
    if (prev)
      m << ", ";
    m << "head_part_num: " << *u.head_part_num_;
    prev = true;
  }
  if (u.min_push_part_num_) {
    if (prev)
      m << ", ";
    m << "min_push_part_num: " << *u.min_push_part_num_;
    prev = true;
  }
  if (u.max_push_part_num_) {
    if (prev)
      m << ", ";
    m << "max_push_part_num: " << *u.max_push_part_num_;
    prev = true;
  }
  if (!u.journal_entries_add_.empty()) {
    if (prev)
      m << ", ";
    m << "journal_entries_add: {" << u.journal_entries_add_ << "}";
    prev = true;
  }
  if (!u.journal_entries_rm_.empty()) {
    if (prev)
      m << ", ";
    m << "journal_entries_rm: {" << u.journal_entries_rm_ << "}";
    prev = true;
  }
  if (!prev)
    m << "(none)";
  return m;
}

// 元数据对象保存队列身份、读写分片范围和未完成的跨对象步骤。
struct info {
  // 非独占创建时首先核对的逻辑队列标识。
  std::string id;
  // 保护这份元数据快照，单片追加只更新分片头。
  objv version;
  // 与分片号拼成数据对象名，重开队列必须沿用此值。
  std::string oid_prefix;
  // 初始化分片时复制这组容量限制。
  data_params params;

  // 从零号分片开始列举，裁剪后由客户端更新最早保留编号。
  std::int64_t tail_part_num{0};
  // 当前追加目标，负一表示尚未选出首个队头。
  std::int64_t head_part_num{-1};
  // 头分片低于此编号时，追加前必须重新选头。
  std::int64_t min_push_part_num{0};
  // 已准备的最大编号，初值负一使初始可写区间为空。
  std::int64_t max_push_part_num{-1};

  // 按操作和分片号排序去重，客户端遍历此集合恢复未完成步骤。
  boost::container::flat_set<journal_entry> journal;
  // 保证按集合顺序处理时先建片再切换队头。
  static_assert(journal_entry::Op::create < journal_entry::Op::set_head);

  // So we can get rid of the multimap without breaking compatibility
  // 内存用集合，持久化仍按旧多重映射的键值对布局写出。
  void encode_journal(bufferlist& bl) const {
    using ceph::encode;
    // 旧格式用三十二位无符号数记录项数，收窄前先检查范围。
    assert(journal.size() <= std::numeric_limits<uint32_t>::max());
    uint32_t n = static_cast<uint32_t>(journal.size());
    encode(n, bl);
    // 每项先写旧映射的分片号键，再写含同一编号的完整值。
    for (const auto& entry : journal) {
      encode(entry.part_num, bl);
      encode(entry, bl);
    }
  }

  // 从旧键值对重建有序集合，实际目标以值内的分片号为准。
  void decode_journal( bufferlist::const_iterator& p) {
    using enum journal_entry::Op;
    using ceph::decode;
    uint32_t n;
    // 按编码项数消费输入，重复项也必须完整读过。
    decode(n, p);
    // 清除旧快照中的日志，避免把已完成的步骤带入新快照。
    journal.clear();
    // 每轮读取一个键和一个值，直到声明的项数耗尽。
    while (n--) {
      decltype(journal_entry::part_num) dummy;
      // 丢弃冗余键，不用它覆盖值内的编号。
      decode(dummy, p);
      journal_entry e;
      // 先完整解码日志值，再检查其能否重放。
      decode(e, p);
      // 未知操作或负编号使整个元数据解码失败。
      if (!e.valid()) {
	throw ceph::buffer::malformed_input();
      } else {
	// 相同操作和编号只保留一份。
	journal.insert(std::move(e));
      }
    }
  }
  // 初始头号为负一，首次追加会触发准备队头。
  bool need_new_head() const {
    return (head_part_num < min_push_part_num);
  }

  // 已准备上界低于可写下界时，区间内还没有可用分片。
  bool need_new_part() const {
    return (max_push_part_num < min_push_part_num);
  }

  // 写入完整队列快照，供元数据对象与查询回复复用。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(version, bl);
    encode(oid_prefix, bl);
    encode(params, bl);
    // 四个编号依次描述保留起点、追加目标和可写范围。
    encode(tail_part_num, bl);
    encode(head_part_num, bl);
    encode(min_push_part_num, bl);
    encode(max_push_part_num, bl);
    // 保留旧标签表和头标签的位置，避免后面的日志错位。
    std::string head_tag;
    std::map<int64_t, std::string> tags;
    encode(tags, bl);
    encode(head_tag, bl);
    // 日志需按兼容布局单独编码，不能直接序列化集合。
    encode_journal(bl);
    ENCODE_FINISH(bl);
  }
  // 从同一版本封装中恢复队列身份、分片范围和恢复日志。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(version, bl);
    decode(oid_prefix, bl);
    decode(params, bl);
    decode(tail_part_num, bl);
    decode(head_part_num, bl);
    decode(min_push_part_num, bl);
    decode(max_push_part_num, bl);
    // 先消费不再使用的标签表和头标签，再读取日志。
    std::string head_tag;
    std::map<int64_t, std::string> tags;
    decode(tags, bl);
    decode(head_tag, bl);
    // 日志项校验失败会向读取元数据的调用方抛出解码异常。
    decode_journal(bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter* f) const {
    f->dump_string("id", id);
    f->dump_object("version", version);
    f->dump_string("oid_prefix", oid_prefix);
    f->dump_object("params", params);
    f->dump_int("tail_part_num", tail_part_num);
    f->dump_int("head_part_num", head_part_num);
    f->dump_int("min_push_part_num", min_push_part_num);
    f->dump_int("max_push_part_num", max_push_part_num);
    f->open_array_section("journal");
    for (const auto& entry : journal) {
      f->open_object_section("entry");
      f->dump_object("entry", entry);
      f->close_section();
    }
    f->close_section();
  }
  static std::list<info> generate_test_instances() {
    std::list<info> o;
    o.emplace_back();
    o.emplace_back();
    o.back().id = "myid";
    o.back().version = objv();
    o.back().oid_prefix = "myprefix";
    o.back().params = data_params();
    o.back().tail_part_num = 123;
    o.back().head_part_num = 456;
    o.back().min_push_part_num = 789;
    o.back().max_push_part_num = 101112;
    o.back().journal.insert(journal_entry(journal_entry::Op::create, 1));
    o.back().journal.insert(journal_entry(journal_entry::Op::create, 2));
    o.back().journal.insert(journal_entry(journal_entry::Op::create, 3));
    return o;
  }
  void decode_json(JSONObj* obj);

  // 客户端以持久化前缀和十进制分片号定位独立的数据对象。
  std::string part_oid(std::int64_t part_num) const {
    return fmt::format("{}.{}", oid_prefix, part_num);
  }

  // 将一批变更应用到当前快照，返回是否发生过修改，版本匹配由调用者检查。
  bool apply_update(const update& update) {
    bool changed = false;
    // 未提供队尾或仍指向同一分片时不记作修改。
    if (update.tail_part_num() && (tail_part_num != *update.tail_part_num())) {
      tail_part_num = *update.tail_part_num();
      changed = true;
    }

    // 只在明确指定不同下界时替换，不在这里推算下一片。
    if (update.min_push_part_num() &&
	(min_push_part_num !=  *update.min_push_part_num())) {
      min_push_part_num = *update.min_push_part_num();
      changed = true;
    }

    // 已准备上界独立更新，允许先备好分片再切换队头。
    if (update.max_push_part_num() &&
	(max_push_part_num != *update.max_push_part_num())) {
      max_push_part_num = *update.max_push_part_num();
      changed = true;
    }

    // 先登记新步骤，重复插入不会单独推动版本。
    for (const auto& entry : update.journal_entries_add()) {
      auto [iter, inserted] = journal.insert(entry);
      // 只有集合真正新增元素才记录这次变化。
      if (inserted) {
	changed = true;
      }
    }

    // 后执行删除，同一项先新增再删除仍会留下发生过修改的标志。
    for (const auto& entry : update.journal_entries_rm()) {
      auto count = journal.erase(entry);
      // 找不到待删项时不因这次删除递增版本。
      if (count > 0) {
	changed = true;
      }
    }

    // 最后应用显式队头变更，登记切头日志本身不会改写头号。
    if (update.head_part_num() && (head_part_num != *update.head_part_num())) {
      head_part_num = *update.head_part_num();
      changed = true;
    }
    // 一批内无论改了多少字段或日志项，序号最多前进一步。
    if (changed) {
      ++version.ver;
    }
    // 服务端据此决定是否需要整对象回写。
    return changed;
  }
};
WRITE_CLASS_ENCODER(info)
inline std::ostream& operator <<(std::ostream& m, const info& i) {
  return m << "id: " << i.id << ", "
	   << "version: " << i.version << ", "
	   << "oid_prefix: " << i.oid_prefix << ", "
	   << "params: {" << i.params << "}, "
	   << "tail_part_num: " << i.tail_part_num << ", "
	   << "head_part_num: " << i.head_part_num << ", "
	   << "min_push_part_num: " << i.min_push_part_num << ", "
	   << "max_push_part_num: " << i.max_push_part_num << ", "
	   << "journal: {" << i.journal;
}

// 列举回复中的一条记录，客户端另配分片号构造跨片标记。
struct part_list_entry {
  // 只包含用户载荷，不含片内两段条目头。
  ceph::buffer::list data;
  // 前导结构在分片对象中的起始字节偏移，用于续读和裁剪。
  std::uint64_t ofs = 0;
  // 服务端追加这一批时记录的时间。
  ceph::real_time mtime;

  // 解码回复时先为待填充的记录构造空对象。
  part_list_entry() {}
  // 组装回复时接管载荷，同时保留读游标推进前的偏移。
  part_list_entry(ceph::buffer::list&& data,
		  uint64_t ofs,
		  ceph::real_time mtime)
    : data(std::move(data)), ofs(ofs), mtime(mtime) {}


  // 按载荷、起点和时间的顺序编码单条结果。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(data, bl);
    encode(ofs, bl);
    encode(mtime, bl);
    ENCODE_FINISH(bl);
  }
  // 恢复原始起点，客户端可直接用它生成下一次查询的标记。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(data, bl);
    decode(ofs, bl);
    decode(mtime, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(part_list_entry)
inline std::ostream& operator <<(std::ostream& m,
				 const part_list_entry& p) {
  using ceph::operator <<;
  return m << "data: " << p.data << ", "
	   << "ofs: " << p.ofs << ", "
	   << "mtime: " << p.mtime;
}

// 每个数据对象独立保存追加边界与裁剪边界，读取无需访问元数据对象。
struct part_header {
  // 建片时复制的容量参数，决定本片何时停止接收条目。
  data_params params;

  // 初始化时生成并复制到每条前导结构，读取时用于检查定位。
  std::uint64_t magic{0};

  // 首条可见记录的字节偏移，等于追加位置时已无可见数据。
  std::uint64_t min_ofs{0};
  // 最近写入条目的起始偏移，初始为零，裁剪不会重置它。
  std::uint64_t last_ofs{0};
  // 下一次追加的字节位置，也是读取区间不包含的右端点。
  std::uint64_t next_ofs{0};
  // 首条可见记录的序号，裁空但保留对象时等于下一序号。
  std::uint64_t min_index{0};
  // 下一条待分配的序号，首条使用零，写入后再递增。
  std::uint64_t max_index{0};
  // 初始为建片时间，随后由最近一批的服务端时间覆盖。
  ceph::real_time max_time;

  // 编码到分片起始预留区，写入方还会检查编码后的字节数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 空标签保留旧格式的位置，实际条目校验使用随机标识。
    std::string tag;
    encode(tag, bl);
    encode(params, bl);
    encode(magic, bl);
    // 先写三个字节位置，再写序号区间和最近追加时间。
    encode(min_ofs, bl);
    encode(last_ofs, bl);
    encode(next_ofs, bl);
    encode(min_index, bl);
    encode(max_index, bl);
    encode(max_time, bl);
    ENCODE_FINISH(bl);
  }
  // 读取头部快照供追加、裁剪、列举和状态查询共用。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    std::string tag;
    // 读过旧标签后才能按原布局取得容量和随机标识。
    decode(tag, bl);
    decode(params, bl);
    decode(magic, bl);
    // 恢复字节边界与序号边界，读取时按字节定位。
    decode(min_ofs, bl);
    decode(last_ofs, bl);
    decode(next_ofs, bl);
    decode(min_index, bl);
    decode(max_index, bl);
    decode(max_time, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(part_header)
inline std::ostream& operator <<(std::ostream& m, const part_header& p) {
  using ceph::operator <<;
  return m << "params: {" << p.params << "}, "
	   << "magic: " << p.magic << ", "
	   << "min_ofs: " << p.min_ofs << ", "
	   << "last_ofs: " << p.last_ofs << ", "
	   << "next_ofs: " << p.next_ofs << ", "
	   << "min_index: " << p.min_index << ", "
	   << "max_index: " << p.max_index << ", "
	   << "max_time: " << p.max_time;
}
} // namespace rados::cls::fifo

#if FMT_VERSION >= 90000
template<>
struct fmt::formatter<rados::cls::fifo::info> : fmt::ostream_formatter {};
template<>
struct fmt::formatter<rados::cls::fifo::part_header> : fmt::ostream_formatter {};
template<>
struct fmt::formatter<rados::cls::fifo::journal_entry> : fmt::ostream_formatter {};
template<>
struct fmt::formatter<rados::cls::fifo::update> : fmt::ostream_formatter {};
#endif
