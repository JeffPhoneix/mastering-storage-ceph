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

#ifndef CEPH_EIMPORTSTART_H
#define CEPH_EIMPORTSTART_H

#include "common/config.h"
#include "include/types.h"

class MDLog;
class MDSRank;

#include "EMetaBlob.h"
#include "../LogEvent.h"

// 导入方先记录接收内容，最终归属由导入结束事件或恢复协商确定。
class EImportStart : public LogEvent {
protected:
  // 以导入根分片为键挂起尚未确认的迁移。
  dirfrag_t base;
  // 列出不随本次导入接管的下层子树根。
  std::vector<dirfrag_t> bounds;
  // 保存发起导出的 MDS 编号。
  mds_rank_t from;

public:
  // 重放先恢复目录和目录项，随后才能解析导入边界。
  EMetaBlob metablob;
  // 依次存放客户端实例表和可选元数据表，旧记录可能只有前者。
  bufferlist client_map;  // encoded map<__u32,entity_inst_t>
  // 批量打开会话后的目标版本，已有版本足够新时跳过会话重建。
  version_t cmapv{0};

  // 从迁移消息复制导入范围和来源，客户端信息由迁移器随后补入。
  EImportStart(MDLog *log, dirfrag_t di, const std::vector<dirfrag_t>& b, mds_rank_t f) :
    LogEvent(EVENT_IMPORTSTART),
    base(di), bounds(b), from(f) { }
  // 解码前用无效编号表示来源未知。
  EImportStart() :
    LogEvent(EVENT_IMPORTSTART), from(MDS_RANK_NONE) { }
  
  void print(std::ostream& out) const override {
    out << "EImportStart " << base << " from mds." << from << " " << metablob;
  }

  // 暴露导入的元数据块，供提交时标记已记录的 inode。
  EMetaBlob *get_metablob() override { return &metablob; }
  
  // 把目录变更和对应的会话数据写进同一条开始记录。
  void encode(bufferlist &bl, uint64_t features) const override;
  // 恢复迁移范围和会话载荷，会话表落后时才需展开载荷。
  void decode(bufferlist::const_iterator &bl) override;
  void dump(Formatter *f) const override;
  static std::list<EImportStart> generate_test_instances();
  
  // 在所属段登记会话表版本，供过期时检查保存进度。
  void update_segment() override;
  // 登记未决导入并暂时保留本地权威，防止结果确定前裁掉子树。
  void replay(MDSRank *mds) override;

};
WRITE_CLASS_ENCODER_FEATURES(EImportStart)

#endif
