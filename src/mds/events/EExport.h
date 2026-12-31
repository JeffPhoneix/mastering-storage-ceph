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

#ifndef CEPH_EEXPORT_H
#define CEPH_EEXPORT_H

#include "common/config.h"
#include "include/types.h"

#include "../MDSRank.h"

#include "EMetaBlob.h"
#include "../LogEvent.h"

// 导出方收到导入确认后记录移交范围，日志安全回调再推进导出收尾。
class EExport : public LogEvent {
public:
  // 保存导出根和边界的目录上下文，使重放能按标识找回这些分片。
  EMetaBlob metablob; // exported dir
protected:
  // 导出范围从这个目录分片开始。
  dirfrag_t      base;
  // 下层子树根划定停止移交的位置，集合消除重复边界。
  std::set<dirfrag_t> bounds;
  // 记录接收方编号，重放撤销本地权威时使用的是未定义权威值。
  mds_rank_t target;
  
public:
  // 缺省目标表示尚未读到接收方信息。
  EExport() :
    LogEvent(EVENT_EXPORT), target(MDS_RANK_NONE) { }
  // 只截取根分片标识和接收方，边界由迁移器另行填入。
  EExport(MDLog *mdlog, CDir *dir, mds_rank_t t) :
    LogEvent(EVENT_EXPORT),
    base(dir->dirfrag()), target(t) { }
  
  // 迁移器逐个插入边界，同时把相应目录写入元数据块。
  std::set<dirfrag_t> &get_bounds() { return bounds; }
  
  void print(std::ostream& out) const override {
    out << "EExport " << base << " to mds." << target << " " << metablob;
  }

  // 供 MDLog 在提交锁内更新本次涉及的 inode 的最后入日志序号。
  EMetaBlob *get_metablob() override { return &metablob; }

  // 将目录上下文、根、边界和接收方封入同一条导出记录。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 按日志版本读取移交范围及可用的目标信息。
  void decode(bufferlist::const_iterator &bl) override;
  void dump(Formatter *f) const override;
  static std::list<EExport> generate_test_instances();
  // 先恢复目录并断言边界存在，再撤去范围内的权威并尝试裁剪缓存。
  void replay(MDSRank *mds) override;

};
WRITE_CLASS_ENCODER_FEATURES(EExport)

#endif
