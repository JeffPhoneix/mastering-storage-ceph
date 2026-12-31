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

#ifndef CEPH_MDS_ESUBTREEMAP_H
#define CEPH_MDS_ESUBTREEMAP_H

#include "../LogEvent.h"
#include "../SegmentBoundary.h"
#include "EMetaBlob.h"

// 以权威子树图建立主段起点，使重放能从保留下来的图恢复目录关系。
class ESubtreeMap : public LogEvent, public SegmentBoundary {
public:
  // 保存连接各子树根与边界的目录路径，供首次建图使用。
  EMetaBlob metablob;
  // 键为子树根，值列出其下不再属于该范围的边界分片。
  std::map<dirfrag_t, std::vector<dirfrag_t> > subtrees;
  // 记录仍待裁决的导入根，避免重放直接确认归属。
  std::set<dirfrag_t> ambiguous_subtrees;
  // 日志可过期位置以字节计，重放只用更大的非零值推进它。
  uint64_t expire_pos = 0;

  // 起段前由缓存填充子树关系和相应路径。
  ESubtreeMap() : LogEvent(EVENT_SUBTREEMAP) {}
  
  void print(std::ostream& out) const override {
    out << "ESubtreeMap " << subtrees.size() << " subtrees " 
	<< ", " << ambiguous_subtrees.size() << " ambiguous "
	<< metablob;
  }

  // 提交时通过此入口更新路径上各 inode 的日志序号。
  EMetaBlob *get_metablob() override { return &metablob; }

  // 一起保存分段信息、目录路径和待裁决的子树。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 从相应版本取回子树边界和可用的过期位置。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<ESubtreeMap> generate_test_instances();

  // 缓存已有子树时核对边界和未决状态，否则先恢复路径再建立权威范围。
  void replay(MDSRank *mds) override;
  // 将本段列入主段集合，为后续普通段提供重放起点。
  bool is_major_segment_boundary() const override {
    return true;
  }
};
WRITE_CLASS_ENCODER_FEATURES(ESubtreeMap)

#endif
