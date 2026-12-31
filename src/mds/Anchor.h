// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_ANCHOR_H
#define CEPH_ANCHOR_H

#include <iosfwd>
#include <set>
#include <string>

#include "include/buffer.h"
#include "include/cephfs/types.h" // for mds_rank_t
#include "include/frag.h"
#include "include/fs_types.h" // for inodeno_t
#include "include/int_types.h" // for __u8

/*
 * Anchor represents primary linkage of an inode. When adding inode to an
 * anchor table, MDS ensures that the table also contains inode's ancestor
 * inodes. MDS can get inode's path by looking up anchor table recursively.
 */
// 打开文件表为每个受跟踪的 inode 保存一跳主链接，恢复时沿父目录号逐级拼出路径。
class Anchor {
public:
  // 恢复表先构造空记录，旧版数据未提供的分片集合初始为空。
  Anchor() {}
  // 从主目录项复制名称，使记录的有效期不依赖传入的字符串视图。
  Anchor(inodeno_t i, inodeno_t di, std::string_view str, __u8 tp) :
    ino(i), dirino(di), d_name(str), d_type(tp) {}

  // 向表项值追加带版本的记录，所在对象编号由打开文件表另行管理。
  void encode(bufferlist &bl) const;
  // 从当前位置读取一条记录，成功后迭代器指向表项中紧随其后的数据。
  void decode(bufferlist::const_iterator &bl);
  void dump(Formatter *f) const;
  static std::list<Anchor> generate_test_instances();
  // 恢复后首次提交只比较持久化字段，内容相同的表项可以跳过重写。
  bool operator==(const Anchor &r) const {
    // 即使目标和父目录都未变，同目录改名或目录项类型变化也要更新记录。
    return ino == r.ino && dirino == r.dirino &&
	   d_name == r.d_name && d_type == r.d_type &&
           // 跟踪的目录分片发生变化时，恢复预取所需的范围也随之改变。
	   frags == r.frags;
  }

  // 表项键取自该 inode 号，加载时还会核对值中的编号与键是否一致。
  inodeno_t ino;	// anchored ino
  // 主链接所在的父目录号，零表示没有可继续追溯的父链接。
  inodeno_t dirino;
  // 主目录项在父目录内的名字，解除主链接时与父目录号一同清空。
  std::string d_name;
  // 预取用 DT_DIR 区分目录与其他 inode，零为尚未指定的类型。
  __u8 d_type = 0;
  // 只记录打开文件表跟踪的目录分片，预取时还要对照当前分片树查找叶子。
  std::set<frag_t> frags;

  // 表项所在的 OMAP 对象下标，负值表示尚未分配，加载时由来源对象确定。
  int omap_idx = -1;	// stored in which omap object
};
// 让表层对两种派生记录调用通用编解码接口时共用同一份持久化格式。
WRITE_CLASS_ENCODER(Anchor)

// 从表中读回的记录在预取期间为子项提供父目录的权威 MDS 线索。
class RecoveredAnchor : public Anchor {
public:
  // 加载时先占据对应 inode 的表项，再从 OMAP 值解码基类字段。
  RecoveredAnchor() {}

  // 初始没有提示，目录打开成功后可用返回的 rank 引导子项查找。
  mds_rank_t auth = MDS_RANK_NONE; // auth hint
};

// 运行中的打开文件表用引用计数保留仍被跟踪项依赖的祖先。
class OpenedAnchor : public Anchor {
public:
  // get_ref 新建记录时传入首个引用，向上遇到已有祖先时只增加其计数。
  OpenedAnchor(inodeno_t i, inodeno_t di, std::string_view str, __u8 tp, int nr) :
      Anchor(i, di, str, tp),
      nref(nr)
  {}

  // 自身、目录分片和直接子项都可持有引用，释放最后一个引用才删项并向父级递减。
  mutable int nref = 0; // how many children
};

std::ostream& operator<<(std::ostream& out, const Anchor &a);
#endif
