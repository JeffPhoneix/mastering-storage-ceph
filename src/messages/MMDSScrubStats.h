// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_MMDSSCRUBSTATS_H
#define CEPH_MMDSSCRUBSTATS_H

#include "messages/MMDSOp.h"

// 零号 rank 按轮次汇总巡检进度，其他 rank 回报活跃标签和已结束任务的统计。
class MMDSScrubStats : public MMDSOp {
  // 第二版在进度字段后追加内联数据迁出失败详情、路径和计数。
  static constexpr int HEAD_VERSION = 2;
  // 第一版只含进度前缀，接收端仍可参与轮次核对。
  static constexpr int COMPAT_VERSION = 1;

public:
  std::string_view get_type_name() const override { return "mds_scrub_stats"; }
  void print(std::ostream& o) const override {
    o << "mds_scrub_stats(e" << epoch;
    if (update_scrubbing)
      o << " [" << scrubbing_tags << "]";
    if (aborting)
      o << " aborting";
    o << ")";
  }

  // 零号 rank 只把当前轮次且来源下标有效的应答记入统计表。
  unsigned get_epoch() const { return epoch; }
  // 借用本轮仍活跃的标签，供零号 rank 合并各方结果。
  const auto& get_scrubbing_tags() const { return scrubbing_tags; }
  // 报告对端是否仍在清空巡检队列，供协调方判断中止进度。
  bool is_aborting() const { return aborting; }
  // 本地无待办且最近没有转交对象时，接收方才用此判断决定是否移除任务。
  bool is_finished(const std::string& tag) const {
    // 只有明确更新了活跃集合，标签缺席才表示完成，单发轮次时空集合无此含义。
    return update_scrubbing && !scrubbing_tags.count(tag);
  }
  // 按标签和错误码查出迁出内联数据失败的 inode，供汇总到损坏记录。
  const std::unordered_map<std::string, std::unordered_map<int, std::vector<_inodeno_t>>>& get_uninline_failed_meta_info() const {
    return uninline_failed_meta_info;
  }
  // 由 inode 号补齐失败记录的路径。
  const std::unordered_map<_inodeno_t, std::string>& get_paths() const {
    return paths;
  }
  // 按标签读取四项迁出计数，接收方按固定下标拆分。
  const std::unordered_map<std::string, std::vector<uint64_t>>& get_counters() const {
    return counters;
  }

  // 先写第一版可读的进度前缀，再追加第二版统计。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 轮次和标签一起发送，随后明确这份集合能否用于判定完成。
    encode(epoch, payload);
    encode(scrubbing_tags, payload);
    encode(update_scrubbing, payload);
    // 中止状态独立于活跃集合，即使没有标签也占一个字段。
    encode(aborting, payload);
    // 失败详情、路径和计数各自带条目数，允许其中任一部分为空。
    encode_uninline_failed_info();
  }
  // 先恢复共同字段，再根据外层消息版本解释剩余负载。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 保持轮次、标签、更新标志和中止标志的读取顺序。
    decode(epoch, p);
    decode(scrubbing_tags, p);
    decode(update_scrubbing, p);
    decode(aborting, p);
    // 第一版到中止标志即结束，不能继续读统计条目数。
    if (header.version >= 2) {
      decode_uninline_failed_info(p);
    }
  }

  // 按三个独立的计数区段编码内联数据迁出结果。
  void encode_uninline_failed_info() {
    using ceph::encode;
    // 首个数量是有失败信息映射的标签数，并非失败 inode 总数。
    int count = (int)uninline_failed_meta_info.size();
    encode(count, payload);
    // 每个标签先写自己的错误码分组数。
    for (const auto& [tag, meta_info_map] : uninline_failed_meta_info) {
      encode(tag, payload);
      count = (int)meta_info_map.size();
      encode(count, payload);
      // 同一错误码下的所有 inode 作为一个向量传递。
      for (const auto& [error_code, ino_vec] : meta_info_map) {
	encode(error_code, payload);
	encode(ino_vec, payload);
      }
    }
    // 路径字典独立计数，多个错误分组可按 inode 查询同一条路径。
    count = (int)paths.size();
    encode(count, payload);
    // 每轮写一对 inode 和路径，接收方按编号重建索引。
    for (auto& [ino, path] : paths) {
      encode(ino, payload);
      encode(path, payload);
    }
    // 计数表有独立的标签数，不能借用失败信息的分组数。
    count = (int)counters.size();
    encode(count, payload);
    // 每个标签必须提供至少四项，线上直接写四个整数而不写向量长度。
    for (auto& [tag, v] : counters) {
      encode(tag, payload);
      // 固定下标依次表示开始、成功、失败和跳过的次数。
      uint64_t started = v[0];
      uint64_t passed = v[1];
      uint64_t failed = v[2];
      uint64_t skipped = v[3];

      // 四个计数各占一个无符号 64 位字段，顺序须与解码端一致。
      encode(started, payload);
      encode(passed, payload);
      encode(failed, payload);
      encode(skipped, payload);
    }
  }
  // 沿进度前缀留下的游标依次重建错误分组、路径索引和计数表。
  void decode_uninline_failed_info(ceph::bufferlist::const_iterator& p) {
    using ceph::decode;
    int tag_count = 0;
    // 外层次数仅控制失败信息区段，读完仍需处理路径和计数。
    decode(tag_count, p);
    // 每轮建立一份新的错误映射，避免混入上一标签的数据。
    while (tag_count--) {
      std::string tag;
      decode(tag, p);
      int count = 0;
      // 当前标签的错误码数量决定内层循环次数。
      decode(count, p);
      std::unordered_map<int, std::vector<_inodeno_t>> uninline_failed_info;
      // 每轮取一个错误码及其完整 inode 向量。
      while (count--) {
	int error_code;
	std::vector<_inodeno_t> ino_vec;
	decode(error_code, p);
	decode(ino_vec, p);
	// 将向量移到对应错误码下，随后再处理下一组。
	uninline_failed_info[error_code] = std::move(ino_vec);
      }
      // 整个标签的错误组读完后一次移入结果表。
      uninline_failed_meta_info[tag] = std::move(uninline_failed_info);
    }
    int count = 0;
    // 重新读取路径条目数，不能沿用上一段的循环余量。
    decode(count, p);
    // 每轮恢复一个 inode 对应的路径，供后续记录损坏时查找。
    while (count--) {
      _inodeno_t ino;
      std::string path;
      decode(ino, p);
      decode(path, p);
      paths[ino] = path;
    }
    count = 0;
    // 最后一段以包含计数的标签数开头。
    decode(count, p);
    // 每个标签读取固定四项，不能按普通向量格式再读长度。
    while (count--) {
      std::string tag;
      decode(tag, p);
      uint64_t started = 0;
      uint64_t passed = 0;
      uint64_t failed = 0;
      uint64_t skipped = 0;

      // 按发送端约定依次取出开始、成功、失败和跳过次数。
      decode(started, p);
      decode(passed, p);
      decode(failed, p);
      decode(skipped, p);
      // 重建固定下标向量，ScrubStack 按同一顺序写入各 rank 的统计。
      std::vector<uint64_t> c{started, passed, failed, skipped};
      counters[tag] = c;
    }
  }

protected:
  // 仅推进轮次时不设置更新位，即便标签集合为空也不会宣告完成。
  MMDSScrubStats(unsigned e=0) :
    MMDSOp(MSG_MDS_SCRUB_STATS, HEAD_VERSION, COMPAT_VERSION),
    epoch(e) {}
  // 接管临时标签集合并显式启用更新，可表达本轮已无活跃任务。
  MMDSScrubStats(unsigned e, std::set<std::string>&& tags, bool abrt=false) :
    MMDSOp(MSG_MDS_SCRUB_STATS, HEAD_VERSION, COMPAT_VERSION),
    epoch(e), scrubbing_tags(std::move(tags)), update_scrubbing(true), aborting(abrt) {}
  // 广播给多个 rank 时复制同一份标签集合，调用方可继续复用原集合。
  MMDSScrubStats(unsigned e, const std::set<std::string>& tags, bool abrt=false) :
    MMDSOp(MSG_MDS_SCRUB_STATS, HEAD_VERSION, COMPAT_VERSION),
    epoch(e), scrubbing_tags(tags), update_scrubbing(true), aborting(abrt) {}
  // 参与方应答时复制活跃标签，移交本轮收集的失败、路径和计数容器。
  MMDSScrubStats(unsigned e, const std::set<std::string>& tags,
    std::unordered_map<std::string, std::unordered_map<int, std::vector<_inodeno_t>>>&& ufmi,
    std::unordered_map<_inodeno_t, std::string>&& paths_,
    std::unordered_map<std::string, std::vector<uint64_t>>&& counters_,
    bool abrt = false) :
    MMDSOp(MSG_MDS_SCRUB_STATS, HEAD_VERSION, COMPAT_VERSION),
    epoch(e), scrubbing_tags(tags), update_scrubbing(true), aborting(abrt),
    uninline_failed_meta_info(std::move(ufmi)), paths(std::move(paths_)),
    counters(std::move(counters_)) {}
  // 最后一个消息引用释放后清理其持有的统计容器。
  ~MMDSScrubStats() override {}

private:
  // 巡检汇总轮次，由零号 rank 推进，独立于 MDSMap 纪元。
  uint32_t epoch;
  // 按任务标签去重，包括仍有待办或近期向外转交过对象的任务。
  std::set<std::string> scrubbing_tags;
  // 默认只同步轮次，多节点汇总需连续两轮收齐应答才据缺席判断结束。
  bool update_scrubbing = false;
  // 参与方以 clear_stack 报告是否仍在中止。
  bool aborting = false;
  // <tag, <error_code, [ino1, ino2, ...]>>
  // 按任务标签、错误码两级分组，叶值是迁出失败的 inode 列表。
  std::unordered_map<std::string, std::unordered_map<int, std::vector<_inodeno_t>>> uninline_failed_meta_info;
  // 保存失败对象的路径，键为 inode 号。
  std::unordered_map<_inodeno_t, std::string> paths;
  // 每个标签的四个计数共享发送端和汇总端约定的下标。
  std::unordered_map<std::string, std::vector<uint64_t>> counters;

  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
