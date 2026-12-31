// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */


#ifndef SCRUB_HEADER_H_
#define SCRUB_HEADER_H_

#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "include/ceph_assert.h"
#include "include/fs_types.h" // for inodeno_t

namespace ceph {
class Formatter;
};

class CInode;
class MDCache;

/**
 * Externally input parameters for a scrub, associated with the root
 * of where we are doing a recursive scrub
 */
// 同一标签在本 rank 的各个对象共享这份进度，跨 rank 只传递选项和起点等消息字段。
class ScrubHeader {
public:
  // 复制标签以脱离调用方字符串的生命周期，默认不额外扫描本地 MDS 私有目录。
  ScrubHeader(std::string_view tag_, bool is_tag_internal_, bool force_,
              bool recursive_, bool repair_, bool scrub_mdsdir_ = false)
    : tag(tag_), is_tag_internal(is_tag_internal_), force(force_),
      recursive(recursive_), repair(repair_), scrub_mdsdir(scrub_mdsdir_) {}

  // Set after construction because it won't be known until we've
  // started resolving path and locking
  // 路径解析成功后记下起点，接收转发时沿用原请求的起点。
  void set_origin(inodeno_t ino) { origin = ino; }

  // 目录分片用此开关决定是否遍历目录项并派生子任务。
  bool get_recursive() const { return recursive; }
  // 允许校验逻辑尝试修复可处理的损坏。
  bool get_repair() const { return repair; }
  // 强制模式绕过按上次递归版本跳过目录项的优化。
  bool get_force() const { return force; }
  // 指示入口在目标之前另排本 rank 的私有目录。
  bool get_scrub_mdsdir() const { return scrub_mdsdir; }
  // 读取回溯时用此标志区分是否需要把用户标签写到对象上。
  bool is_internal_tag() const { return is_tag_internal; }
  // 子任务可据此识别从 MDS 私有目录发起的扫描。
  inodeno_t get_origin() const { return origin; }
  // 返回头内字符串的引用，异步使用时需保留头或复制标签。
  const std::string& get_tag() const { return tag; }

  // 收尾时据此决定是否请求裁剪元数据日志。
  bool get_repaired() const { return repaired; }
  // 任一检查报告已修复就置位，后续通过的检查不会将其清零。
  void set_repaired() { repaired = true; }

  // 转发收到所需应答时记下本地统计轮次，轮次失步时也会重设。
  void set_epoch_last_forwarded(unsigned epoch) { epoch_last_forwarded = epoch; }
  // 统计时据此让刚移交的任务继续出现在活跃集合中。
  unsigned get_epoch_last_forwarded() const { return epoch_last_forwarded; }

  // 初始化对象或挂接异步修复回调时，各占用一份本地待办。
  void inc_num_pending() { ++num_pending; }
  // 对象收尾或修复回调完成时交还对应份额。
  void dec_num_pending() {
    // 在无符号减法前拦截重复结算。
    ceph_assert(num_pending > 0);
    --num_pending;
  }
  // 零只表示本地待办耗尽，跨 rank 完成还取决于转发轮次和同伴报告。
  unsigned get_num_pending() const { return num_pending; }

  // 对象写入失败时保留原返回码和当时路径，供稍后登记损坏。
  void record_uninline_status(_inodeno_t ino, int e, std::string_view path) {
    // 同一错误码首次出现时为它建立独立的 inode 列表。
    if (uninline_failed_info.find(e) == uninline_failed_info.end()) {
      uninline_failed_info[e] = std::vector<_inodeno_t>();
    }
    auto& v = uninline_failed_info.at(e);
    // 每次失败都追加记录，不按 inode 去重。
    v.push_back(ino);
    // 复制路径内容，同一 inode 再次失败时保留最近一次路径。
    paths[ino] = path;
  }

  // 交给统计汇总方可清空的错误分组，避免下一轮重复上报。
  std::unordered_map<int, std::vector<_inodeno_t>>& get_uninline_failed_info() {
    return uninline_failed_info;
  }

  // 返回可移出节点的路径表，供汇总方按 inode 合并。
  std::unordered_map<_inodeno_t, std::string>& get_paths() {
    return paths;
  }

  // 持锁确认存在内联数据且未命中跳过条件后才计入尝试。
  void record_uninline_started() {
    uninline_started++;
  }
  // 元数据日志提交成功的回调负责计入成功。
  void record_uninline_passed() {
    uninline_passed++;
  }
  // 对象修改返回非零状态时计入失败。
  void record_uninline_failed() {
    uninline_failed++;
  }
  // 起点为 MDS 私有目录而跳过内联数据迁出时计数。
  void record_uninline_skipped() {
    uninline_skipped++;
  }
  // 统计消息第一项取实际开始迁出的次数。
  uint64_t get_uninline_started() const {
    return uninline_started;
  }
  // 第二项取日志提交成功次数。
  uint64_t get_uninline_passed() const {
    return uninline_passed;
  }
  // 第三项取对象修改失败次数。
  uint64_t get_uninline_failed() const {
    return uninline_failed;
  }
  // 第四项取显式跳过次数，无内联数据的早退不计入。
  uint64_t get_uninline_skipped() const {
    return uninline_skipped;
  }

protected:
  // 标签既是本地任务表的键，也随转发消息关联各 rank 的进度。
  const std::string tag;
  // 空标签由 MDCache 生成内部标识，避免把临时标识写入回溯对象。
  bool is_tag_internal;
  // 只控制增量筛选，不能越过权威检查。
  const bool force;
  // 递归扫描才更新分片的上次递归检查版本。
  const bool recursive;
  // 保存发起方授权的修复选项，与实际修复结果分开。
  const bool repair;
  // 额外排入私有目录时仍与原目标共用一个头。
  const bool scrub_mdsdir;
  // 保存原始 inode 号，即使该对象已不在本地缓存也可标识起点。
  inodeno_t origin;

  // 初值表示尚无检查报告执行过修复。
  bool repaired = false;  // May be set during scrub if repairs happened
  // 零表示尚未记录转发轮次，失步校正只改非零值。
  unsigned epoch_last_forwarded = 0;
  // 本 rank 尚未结算的对象和修复回调数，一个 inode 的两条完成路径共占一份。
  unsigned num_pending = 0;
  // errno -> [ino1, ino2, ino3, ...]
  // 按写入返回码保留失败 inode 序列，汇总时外层再以标签区分任务。
  std::unordered_map<int, std::vector<_inodeno_t>> uninline_failed_info;
  // 失败路径独立按 inode 号索引，避免事后重新遍历目录。
  std::unordered_map<_inodeno_t, std::string> paths;

  // scrub counters
  // 本次任务在本 rank 开始迁出内联数据的次数。
  uint64_t uninline_started = 0;
  // 已通过日志提交回调确认的次数。
  uint64_t uninline_passed = 0;
  // 对象写入回调报告失败的次数。
  uint64_t uninline_failed = 0;
  // 因私有目录起点而跳过的次数。
  uint64_t uninline_skipped = 0;
};

// 队列对象和修复回调可各自持有同一任务头，直到各自收尾。
typedef std::shared_ptr<ScrubHeader> ScrubHeaderRef;
// 校验结果消费者可延长任务头寿命，同时限制通过此引用修改进度。
typedef std::shared_ptr<const ScrubHeader> ScrubHeaderRefConst;

#endif // SCRUB_HEADER_H_
