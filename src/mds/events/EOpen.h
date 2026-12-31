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

#ifndef CEPH_MDS_EOPEN_H
#define CEPH_MDS_EOPEN_H

#include "../LogEvent.h"
#include "EMetaBlob.h"

// 将打开文件的标识与找回它们所需的目录上下文一起记入日志。
class EOpen : public LogEvent {
public:
  // 重放先应用目录变更，随后才能按编号查找打开的 inode。
  EMetaBlob metablob;
  // 当前版本只用 inode 号定位。
  std::vector<inodeno_t> inos;
  // 快照版本还需携带快照号，避免与当前版本混用。
  std::vector<vinodeno_t> snap_inos;

  // 解码前两个版本列表均为空。
  EOpen() : LogEvent(EVENT_OPEN) { }
  // 创建待填充的打开记录，日志段由提交路径绑定。
  explicit EOpen(MDLog *mdlog) :
    LogEvent(EVENT_OPEN) { }

  void print(std::ostream& out) const override {
    out << "EOpen " << metablob << ", " << inos.size() << " open files";
  }

  // 允许提交路径标记为恢复打开文件而记录的 inode。
  EMetaBlob *get_metablob() override { return &metablob; }

  // 仅为有父目录项的文件补入干净上下文和相应版本标识。
  void add_clean_inode(CInode *in) {
    // 基础 inode 不走父目录项路径，也不会加入下面的列表。
    if (!in->is_base()) {
      // 按投影父链补齐路径，覆盖尚未应用到缓存的目录变更。
      metablob.add_dir_context(in->get_projected_parent_dn()->get_dir());
      // 从投影链接取得 inode，作为恢复上下文写入而不标脏。
      metablob.add_primary_dentry(in->get_projected_parent_dn(), 0, false);
      // 无快照标记表示当前版本，单独的 inode 号已足够。
      if (in->last == CEPH_NOSNAP)
	inos.push_back(in->ino());
      // 历史版本须保留完整版本键。
      else
	snap_inos.push_back(in->vino());
    }
  }
  // 只追加当前版本的编号，调用者需另行保证重放能找到该文件。
  void add_ino(inodeno_t ino) {
    inos.push_back(ino);
  }

  // 将恢复上下文与两类文件标识分别编码。
  void encode(bufferlist& bl, uint64_t features) const override;
  // 兼容不包含快照文件列表的早期格式。
  void decode(bufferlist::const_iterator& bl) override;
  void dump(Formatter *f) const override;
  static std::list<EOpen> generate_test_instances();

  // 此钩子为空，提交本身不会在这里填充段的打开文件链表。
  void update_segment() override;
  // 按两类键查找并挂入所属段，找不到已记录的 inode 会触发断言。
  void replay(MDSRank *mds) override;
};
WRITE_CLASS_ENCODER_FEATURES(EOpen)

#endif
