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


#ifndef DAMAGE_TABLE_H_
#define DAMAGE_TABLE_H_

#include <map>
#include <memory>
#include <string>
#include <string_view>

#include "include/cephfs/types.h" // for mds_rank_t
#include "include/frag.h"
#include "include/fs_types.h" // for inodeno_t
#include "include/object.h" // for snapid_t
#include "include/utime.h"

class CDir;
class CInode;

// 供按编号移除记录使用，编号与受损 inode 号分开保存。
typedef uint64_t damage_entry_id_t;

// 删除时用类型选择具体记录及其查找键。
typedef enum
{
  // 整个目录分片不可用。
  DAMAGE_ENTRY_DIRFRAG,
  // 损坏限定到分片内的名字和快照版本。
  DAMAGE_ENTRY_DENTRY,
  // 远端链接指向的 inode 无法通过回溯解析。
  DAMAGE_ENTRY_BACKTRACE,
  // 文件内联数据迁出失败单独登记。
  DAMAGE_ENTRY_UNINLINE_FILE

} damage_entry_type_t;

// 各类损坏共享报告信息，由派生类补足定位字段。
class DamageEntry
{
  public:
    // 创建记录时分配随机编号并记下报告时间。
    DamageEntry();

    // 允许最后一个基类引用释放具体损坏记录。
    virtual ~DamageEntry();

    // 返回与实际派生类匹配的类型，供删除时向下转换。
    virtual damage_entry_type_t get_type() const = 0;
    virtual void dump(Formatter *f) const = 0;

    // 按此键从总表找回分类记录。
    damage_entry_id_t id;
    // 保存首次建项的时刻，重复通知不会刷新。
    utime_t reported_at;

    // path is optional, advisory.  Used to give the admin an idea of what
    // part of his tree the damage affects.
    // 路径是报告时的副本，重命名后仍按数字键查找。
    std::string path;
};

// 分类表与编号表共同持有同一条记录。
typedef std::shared_ptr<DamageEntry> DamageEntryRef;

// 目录号和分片标识共同限定一次分片查找。
class DirFragIdent
{
  public:
    // 复制键值，使记录无需持有缓存中的目录指针。
    DirFragIdent(inodeno_t ino_, frag_t frag_)
      : ino(ino_), frag(frag_)
    {}

    // 有序表先按目录号排列，同一目录内再比较分片。
    bool operator<(const DirFragIdent &rhs) const
    {
      if (ino == rhs.ino) {
        return frag < rhs.frag;
      } else {
        return ino < rhs.ino;
      }
    }

    // 标识分片所属的目录。
    inodeno_t ino;
    // 区分同一目录拆分出的不同部分。
    frag_t frag;
};

// 在一个分片内区分同名目录项的不同快照版本。
class DentryIdent
{
  public:
    // 将借用的名字复制到索引键中。
    DentryIdent(std::string_view dname_, snapid_t snap_id_)
      : dname(dname_), snap_id(snap_id_)
    {}

    // 只有名字相同时才由快照号决定键的次序。
    bool operator<(const DentryIdent &rhs) const
    {
      if (dname == rhs.dname) {
        return snap_id < rhs.snap_id;
      } else {
        return dname < rhs.dname;
      }
    }

    // 持有完整名字，查找时无需重建路径。
    std::string dname;
    // 限定损坏所对应的版本，查询时必须精确匹配。
    snapid_t snap_id;
};

/**
 * Registry of in-RADOS metadata damage identified
 * during forward scrub or during normal fetches.
 *
 * Used to indicate damage to the administrator, and
 * to cache known-bad paths so that we don't hit them
 * repeatedly.
 *
 * Callers notifying damage must check return code; if
 * an fatal condition is indicated then they should mark the MDS
 * rank damaged.
 *
 * An artificial limit on the number of damage entries
 * is imposed to avoid this structure growing indefinitely.  If
 * a notification causes the limit to be exceeded, the fatal
 * condition will be indicated in the return code and the MDS
 * rank should be marked damaged.
 *
 * Protected by MDS::mds_lock
 */
// 调用方用 MDS 主锁串行化报告、路径查询和删除，避免看到只更新了一半的索引。
class DamageTable
{
  public:
    // 创建时绑定负责判断系统目录归属的本地 rank。
    explicit DamageTable(const mds_rank_t rank_)
      : rank(rank_)
    {
      // 未分配 rank 时无法识别本地专用目录。
      ceph_assert(rank_ != MDS_RANK_NONE);
    }

    /**
     * Return true if no damage entries exist
     */
    // 以编号表中是否还有报告判断整体是否为空。
    bool empty() const
    {
      return by_id.empty();
    }

    /**
     * Indicate that a dirfrag cannot be loaded.
     *
     * @return true if fatal
     */
    // 报告整个分片，返回真表示调用方应升级为致命损坏。
    bool notify_dirfrag(inodeno_t ino, frag_t frag, std::string_view path);

    /**
     * Indicate that a particular dentry cannot be loaded.
     *
     * @return true if fatal
     */
    // 报告单个版本的目录项，返回假也可能是重复报告。
    bool notify_dentry(
      inodeno_t ino, frag_t frag,
      snapid_t snap_id, std::string_view dname, std::string_view path);

    /**
     * Indicate that a particular Inode could not be loaded by number
     */
    // 按目标 inode 登记远端解析失败，超限时返回真。
    bool notify_remote_damaged(inodeno_t ino, std::string_view path);

    // 清除指定分片下可查到的全部目录项报告。
    void remove_dentry_damage_entry(CDir *dir);

    // 只清除整片损坏标记，保留单项报告。
    void remove_dirfrag_damage_entry(CDir *dir);

    // 回溯恢复后按目标 inode 撤销远端损坏记录。
    void remove_backtrace_damage_entry(inodeno_t ino);

    /**
     * Indicate that there was some error when attempting to unline data of
     * the file.
     *
     * @return true if fatal
     */
    // 同一文件只在首次建项时保存失败信息，超限返回真，当前巡检调用点未检查返回值。
    bool notify_uninline_failed(
      inodeno_t ino, mds_rank_t rank, int32_t failure_errno,
      std::string_view scrub_tag, std::string_view path);

    // 路径遍历用分片、名字和快照号查询单项损坏。
    bool is_dentry_damaged(
      const CDir *dir_frag,
      std::string_view dname,
      const snapid_t snap_id) const;

    // 查询整片标记，片内个别坏项不会使此查询命中。
    bool is_dirfrag_damaged(const CDir *dir_frag) const;

    // 远端链接按目标号共享查询结果。
    bool is_remote_damaged(const inodeno_t ino) const;

    void dump(Formatter *f) const;

    // 按编号撤销报告，未知编号可重复传入。
    void erase(damage_entry_id_t damage_id);

  protected:
    // I need to know my MDS rank so that I can check if
    // metadata items are part of my mydir.
    // 判断 MDS 私有目录和 stray 目录是否属于本机。
    const mds_rank_t rank;

    // 插入之前检查编号表是否已经超过配置值。
    bool oversized() const;

    // Map of all dirfrags reported damaged
    // 记录整片损坏，供遍历在查找名字前拦截。
    std::map<DirFragIdent, DamageEntryRef> dirfrags;

    // Store dentries in a map per dirfrag, so that we can
    // readily look up all the bad dentries in a particular
    // dirfrag
    // 外层定位分片，内层按名字和快照版本去重。
    std::map<DirFragIdent, std::map<DentryIdent, DamageEntryRef> > dentries;

    // Map of all inodes which could not be resolved remotely
    // (i.e. have probably/possibly missing backtraces)
    // 多条硬链接指向同一目标时共用一条回溯报告。
    std::map<inodeno_t, DamageEntryRef> remotes;

    // Map of all inodes for which Data Uninlining failed
    // 按文件号归并不同巡检轮次遇到的迁出失败。
    std::map<inodeno_t, DamageEntryRef> uninline_failures;

    // All damage, by ID.  This is a secondary index
    // to the dirfrag, dentry, remote maps.  It exists
    // to enable external tools to unambiguously operate
    // on particular entries.
    // 按报告编号定位具体记录，同时提供容量检查的计数。
    std::map<damage_entry_id_t, DamageEntryRef> by_id;
};
#endif // DAMAGE_TABLE_H_
