// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <ostream>
#include <utility>

#include <fmt/format.h>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "osd_types.h"

#include "common/Formatter.h"

/**
 * BackfillInterval
 *
 * Represents the objects in a range [begin, end)
 *
 * Possible states:
 * 1) begin == end == hobject_t() indicates the the interval is unpopulated
 * 2) Else, objects contains all objects in [begin, end)
 *
 * ReplicaBackfillInterval, PoolMigrationInterval
 *
 * Stores a map of hobject_t and eversion to track the version number of
 * the objects being backfilled in an interval for one specific shard
 *
 * PrimaryBackfillInterval
 *
 * Stores a multimap of hobject and pair<shard_id_t, eversion>.
 *
 * Only shards that are backfill targets will be tracked. For replicated and
 * non-optimized EC pools there is one entry per hobject_t and shard_id_t will
 * be NO_SHARD.
 *
 * For optimized EC pools partial writes mean it is possible that different
 * shards have different eversions, hence there may be multiple entries per
 * hobject_t. To conserve memory it is permitted to have an entry for NO_SHARD
 * and additional entries for the same hobject for specific shards. In this
 * case shards that are not specifically listed are expected to be at the
 * eversion for the NO_SHARD entry.
 *
 * Example: EC pool with 4+2 profile
 *
 *   test:head, <NO_SHARD, 1'23>
 *   test:head, <1,        1'20>
 *
 * Shards 0 and 2-5 are expected to be at version 1'23, shard 1 has skipped
 * recent updates and is expected to be at version 1'20
 */

// 按对象键顺序保存一段扫描结果，主端和各目标端各自推进游标，供回填时逐个对象比对。
template <typename T>
class BackfillInterval {
public:
  // info about a backfill interval on a peer
  // 主端用此版本衔接扫描与日志回放，早于日志尾就要重扫。
  // PG 另将扫描请求和回复的纪元与最近一次对等重置的纪元比较，过滤旧消息。
  eversion_t version; /// version at which the scan occurred
  // 扫描前指定起点，裁剪后指向首个待比对对象，耗尽时与右界重合。
  hobject_t begin;
  // 本段不包含右界，下一段可从这里续扫，最大键表示已覆盖到命名空间末尾。
  hobject_t end;
  // 键为对象标识，值由派生类决定，同一对象在主端可能占用多条分片版本记录。
  T objects;

  // 允许通过区间基类销毁具体类型及其持有的版本表。
  virtual ~BackfillInterval() = default;
  // 默认构造留出尚未填充的区间，调用方再指定扫描起点。
  BackfillInterval() = default;
  // 复制时连同版本和两端边界保留这一段的扫描进度。
  BackfillInterval(const BackfillInterval&) = default;
  // 扫描结果移交给回填事件时可直接转移版本表。
  BackfillInterval(BackfillInterval&&) = default;
  // 用另一段的完整状态覆盖当前区间，避免沿用旧边界。
  BackfillInterval& operator=(const BackfillInterval&) = default;
  // 派生类用默认构造的临时区间赋值时，旧表和游标一起被替换。
  BackfillInterval& operator=(BackfillInterval&&) = default;

  // 丢弃整段扫描状态，取消回填时主端据此撤销旧进度。
  /// clear content
  virtual void clear() = 0;

  // 重扫时只清旧条目，保留调用方已选定的起点和版本，右界由新的列举结果填写。
  /// clear objects std::list only
  void clear_objects() {
    objects.clear();
  }

  // 从指定位置重新开始，可用于恢复各目标的回填进度或切换到下一段。
  /// reinstantiate with a new start+end position and sort order
  void reset(hobject_t start) {
    // 先让派生类清掉旧版本，避免新范围误用上一段的日志回放起点。
    clear();
    // 尚未扫描时两端重合，不能据此跳过起点之后的对象。
    begin = end = start;
  }

  // 空表只表示本段没有待比对项，右界尚未到最大键时仍可能需要续扫。
  /// true if there are no objects in this interval
  bool empty() const {
    return objects.empty();
  }

  // 即便右界已到最大键，仍须消费完表内对象才能结束这一端的扫描。
  /// true if interval extends to the end of the range
  bool extends_to_end() const {
    return end.is_max();
  }

  // 判断给定键是否恰好落在本段右界，普通续扫位置也能命中。
  /// true if e is the interval end object
  bool is_end(hobject_t e) const {
    return (e == end);
  }

  // 跳过已处理到的对象及其之前的所有键，目标端可取自身进度和主端已启动位置中的较大值。
  /// removes items <= soid and adjusts begin to the first object
  void trim_to(const hobject_t &soid) {
    // 即使没有键要删除，也要把扫描起点对齐到实际首项或右界。
    trim();
    // 有序表中首键一旦越过进度线，余下的键便都应保留。
    while (!objects.empty() &&
           objects.begin()->first <= soid) {
      // 每轮移走一个完整对象，连同主端为它记录的全部分片版本。
      pop_front();
    }
  }

  // 扫描或日志回放可能改变首项，只校准左界，保留下一段的起点。
  /// Adjusts begin to the first object
  void trim() {
    // 跳过扫描起点与首个实际对象之间的空隙。
    if (!objects.empty()) {
      begin = objects.begin()->first;
    } else {
      // 耗尽后停在右界，下一次列举从这里继续。
      begin = end;
    }
  }

  // 调用前必须有待处理项，各实现按对象推进一次，传输完成由调用方另外跟踪。
  /// drop first entry, and adjust @begin accordingly
  virtual void pop_front() = 0;

  /// dump
  virtual void dump(ceph::Formatter *f) const = 0;
};

// 主端按目标的绝对分片号查找期望版本，未单列的分片共用同一对象的 NO_SHARD 版本。
class PrimaryBackfillInterval: public BackfillInterval<std::multimap<hobject_t,
					std::pair<shard_id_t, eversion_t>>> {
public:

  // 同时撤销扫描版本、边界和分片记录，下一轮按新的回填目标重新填表。
  /// clear content
  void clear() override {
    *this = PrimaryBackfillInterval();
  }

  // 主端按对象推进，比对完各目标后一次移除该对象的所有版本。
  /// drop first entry, and adjust @begin accordingly
  void pop_front() override {
    // 空段没有可供解引用的首键，应由调用方决定续扫还是结束。
    ceph_assert(!objects.empty());
    // Use erase(key) to erase all entries for key
    // 若只删首个迭代器，剩余分片会让下一轮再次选中同一对象。
    objects.erase(objects.begin()->first);
    // 将游标移到下一个不同的对象，或本段右界。
    trim();
  }

  /// dump
  void dump(ceph::Formatter *f) const override {
    f->dump_stream("begin") << begin;
    f->dump_stream("end") << end;
    f->open_array_section("objects");
    for (const auto& [hoid, shard_version] : objects) {
      const auto& [shard, version] = shard_version;
      f->open_object_section("object");
      f->dump_stream("object") << hoid;
      f->dump_stream("shard") << shard;
      f->dump_stream("version") << version;
      f->close_section();
    }
    f->close_section();
  }
};

// 每个回填目标单独返回一份扫描摘要，同一对象在该目标上只有一个实际版本。
class ReplicaBackfillInterval: public BackfillInterval<std::map<hobject_t,
								eversion_t>> {
public:
  // 清除上次摘要及其覆盖范围，重置时再从该目标自己的回填位置起步。
  /// clear content
  void clear() override {
    *this = ReplicaBackfillInterval();
  }

  // 消费当前目标已经比对过的对象，其他目标的游标独立推进。
  /// drop first entry, and adjust @begin accordingly
  void pop_front() {
    // 空摘要可能还需请求下一段，此时不能删除首项。
    ceph_assert(!objects.empty());
    // 单个目标的对象键唯一，删除这一项就移除了该对象的版本。
    objects.erase(objects.begin());
    // 主端下一轮用更新后的左界选出各目标中最靠前的键。
    trim();
  }

  /// dump
  void dump(ceph::Formatter *f) const override {
    f->dump_stream("begin") << begin;
    f->dump_stream("end") << end;
    f->open_array_section("objects");
    for (const auto& [hoid, version] : objects) {
      f->open_object_section("object");
      f->dump_stream("object") << hoid;
      f->dump_stream("version") << version;
      f->close_section();
    }
    f->close_section();
  }
};

template<typename T> std::ostream& operator<<(std::ostream& out,
					      const BackfillInterval<T>& bi)
{
  out << "BackfillInfo(" << bi.begin << "-" << bi.end << " ";
  if (!bi.objects.empty()) {
    out << bi.objects.size() << " objects " << bi.objects;
  }
  out << ")";
  return out;
}

// 池迁移初始化时还会补入右界之前缺失对象的所需版本，剔除待删除项后再确定迁移水位。
class PoolMigrationInterval: public BackfillInterval<std::map<hobject_t,
						              eversion_t>> {
public:
  // 重新建立迁移区间时清掉旧候选表、扫描版本和范围。
  /// clear content
  void clear() override {
    *this = PoolMigrationInterval();
  }

  // 此接口只推进内存中的候选区间，迁移水位由 PG 单独更新。
  /// drop first entry, and adjust @begin accordingly
  void pop_front() override {
    // 只有存在候选对象时才能取出首项。
    ceph_assert(!objects.empty());
    // 同一对象只占一个键，移除首项即可保留其后的迁移候选。
    objects.erase(objects.begin());
    // 最后一项移除后左界停在本段的续扫位置。
    trim();
  }

  /// dump
  void dump(ceph::Formatter *f) const override {
    f->dump_stream("begin") << begin;
    f->dump_stream("end") << end;
    f->open_array_section("objects");
    for (const auto& [hoid, version] : objects) {
      f->open_object_section("object");
      f->dump_stream("object") << hoid;
      f->dump_stream("version") << version;
      f->close_section();
    }
    f->close_section();
  }
};

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<PrimaryBackfillInterval> : fmt::ostream_formatter {};
template <> struct fmt::formatter<ReplicaBackfillInterval> : fmt::ostream_formatter {};
template <> struct fmt::formatter<PoolMigrationInterval> : fmt::ostream_formatter {};
#endif
