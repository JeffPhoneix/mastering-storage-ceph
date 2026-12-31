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


#ifndef CEPH_INOTABLE_H
#define CEPH_INOTABLE_H

#include "MDSTable.h"
#include "include/fs_types.h" // for inodeno_t
#include "include/interval_set.h"

class MDSRank;

// 每个 rank 用两份空闲区间分别跟踪已应用的变更和排队中的分配。
class InoTable : public MDSTable {
 public:
  // 在线实例按 rank 区分元数据池中的表对象。
  explicit InoTable(MDSRank *m) : MDSTable(m, "inotable", true) {}
  // 无 MDS 的实例可独立编解码，不能发起对象读写。
  InoTable() : MDSTable(NULL, "inotable", true) {}

  // 传零自动选号，指定非零号码前须确认它在预留视图中空闲。
  inodeno_t project_alloc_id(inodeno_t id=0);
  // 把单号预留计入可保存的表状态。
  void apply_alloc_id(inodeno_t id);

  // 将所需数量的号码追加到输出区间集，一批只占一个版本。
  void project_alloc_ids(interval_set<inodeno_t>& inos, int want);
  // 将同一批预分配号码从已应用的空闲集中扣除。
  void apply_alloc_ids(interval_set<inodeno_t>& inos);

  // 提前让后续请求看到将要归还的号码。
  void project_release_ids(const interval_set<inodeno_t>& inos);
  // 归还生效后才将区间纳入表快照。
  void apply_release_ids(const interval_set<inodeno_t>& inos);

  // 重放单号分配时同步两份视图，即使号码已占用也推进版本。
  void replay_alloc_id(inodeno_t ino);
  // 重放批量分配时只扣除仍空闲的交集。
  void replay_alloc_ids(interval_set<inodeno_t>& inos);
  // 重放清理或会话关闭事件时一次归还整批号码。
  void replay_release_ids(interval_set<inodeno_t>& inos);
  // 重放日志重置事件时跳过一段可能已被使用的号码。
  void replay_reset();
  // 有预留尚未应用时拒绝修复，成功后由调用者保存。
  bool repair(inodeno_t id);
  // 任一视图标为空闲就报告，供核查已存在的 inode。
  bool is_marked_free(inodeno_t id) const;
  // 创建请求按这份视图判断指定号码还能否分配。
  bool is_projected_free(inodeno_t id) const {
    return projected_free.contains(id);
  }
  // 只与已应用区间求交，调用者可省略交集输出。
  bool intersects_free(
      const interval_set<inodeno_t> &other,
      interval_set<inodeno_t> *intersection);

  // 按已设置的 rank 重建初始号段。
  void reset_state() override;
  // 表版本由基类另写，表体只保存已应用的空闲区间。
  void encode_state(bufferlist& bl) const override {
    ENCODE_START(2, 2, bl);
    encode(free, bl);
    ENCODE_FINISH(bl);
  }
  // 从表对象恢复基线，重放再补上后续分配和归还。
  void decode_state(bufferlist::const_iterator& bl) override {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    decode(free, bl);
    // 尚无在途请求，两份空闲区间从同一状态起步。
    projected_free = free;
    DECODE_FINISH(bl);
  }

  // To permit enc/decoding in isolation in dencoder
  void encode(bufferlist& bl) const {
    encode_state(bl);
  }
  void decode(bufferlist::const_iterator& bl) {
    decode_state(bl);
  }
  void dump(Formatter *f) const;
  static std::list<InoTable> generate_test_instances();

  // 从最小空闲号起跳过宽度为 i 的区间，区间内可有已占用的空洞。
  void skip_inos(inodeno_t i);

  /**
   * If the specified inode is marked as free, mark it as used.
   * For use in tools, not normal operations.
   *
   * @returns true if the inode was previously marked as free
   */
  bool force_consume(inodeno_t ino)
  {
    if (free.contains(ino)) {
      free.erase(ino);
      return true;
    } else {
      return false;
    }
  }

  /**
   * If this ino is in this rank's range, consume up to and including it.
   * For use in tools, when we know the max ino in use and want to make
   * sure we're only allocating new inodes from above it.
   *
   * @return true if the table was modified
   */
  bool force_consume_to(inodeno_t ino);

 private:
  // 可随当前 version 编码的空闲区间，尚未必已写入对象。
  interval_set<inodeno_t> free;   // unused ids
  // 在已应用状态上叠加预留和待归还区间，供下一次选号。
  interval_set<inodeno_t> projected_free;
};
WRITE_CLASS_ENCODER(InoTable)

#endif
