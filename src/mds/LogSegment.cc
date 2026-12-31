// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*- 
// vim: ts=8 sw=2 smarttab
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

#include "LogSegment.h"

#include <ostream>

#include "CInode.h"
#include "CDentry.h"
#include "CDir.h"
#include "mdstypes.h" // for dirfrag_t, metareqid_t

#include "include/fs_types.h" // for inodeno_t

// 把各类段依赖绑定到缓存对象内部不同的链表节点。
LogSegment::LogSegment(uint64_t _seq, loff_t off) :
  // 空段的起止位置相同，在线路径稍后用实际写位置替换占位值。
  seq(_seq), offset(off), end(off),
  // 同一目录可分别通过脏节点和新建节点参与回写。
  dirty_dirfrags(member_offset(CDir, item_dirty)),
  new_dirfrags(member_offset(CDir, item_new)),
  // inode 与目录项各用自身的脏节点，过期时再归并到待提交目录。
  dirty_inodes(member_offset(CInode, item_dirty)),
  dirty_dentries(member_offset(CDentry, item_dirty)),
  // 打开状态和父路径写回互不替代，各自需要独立挂链。
  open_files(member_offset(CInode, item_open_file)),
  dirty_parent_inodes(member_offset(CInode, item_dirty_parent)),
  // 三类分片更新分别等待对应的分布式锁完成汇总。
  dirty_dirfrag_dir(member_offset(CInode, item_dirty_dirfrag_dir)),
  dirty_dirfrag_nest(member_offset(CInode, item_dirty_dirfrag_nest)),
  dirty_dirfrag_dirfragtree(member_offset(CInode, item_dirty_dirfrag_dirfragtree))
{}

// 此处已能看到缓存对象的完整类型，析构只执行成员清理。
LogSegment::~LogSegment() noexcept = default;

std::ostream& operator<<(std::ostream& out, const LogSegment& ls) {
  return out << "LogSegment(" << ls.seq << "/0x" << std::hex << ls.offset
             << "~" << ls.end << std::dec << " events=" << ls.num_events << ")";
}
