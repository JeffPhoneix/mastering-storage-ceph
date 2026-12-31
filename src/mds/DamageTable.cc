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

#include "DamageTable.h"

#include "common/debug.h"
#include "common/errno.h" // for cpp_strerror()
#include "include/random.h"

#include "mds/CDir.h"
#include "mds/CInode.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << rank << ".damage " << __func__ << " "

namespace {
/**
 * Record damage to a particular dirfrag, implicitly affecting
 * any dentries within it.
 */
// 整片损坏以目录和分片定位，无需枚举片内名字。
class DirFragDamage : public DamageEntry
{
  public:
  // 保存目录 inode 号供撤销时重建键。
  inodeno_t ino;
  // 指定受影响的分片范围。
  frag_t frag;

  // 固化报告时的分片身份，目录缓存可独立淘汰。
  DirFragDamage(inodeno_t ino_, frag_t frag_)
    : ino(ino_), frag(frag_)
  {}

  // 让按编号删除走整片索引。
  damage_entry_type_t get_type() const override
  {
    return DAMAGE_ENTRY_DIRFRAG;
  }

  void dump(Formatter *f) const override
  {
    f->open_object_section("dir_frag_damage");
    f->dump_string("damage_type", "dir_frag");
    f->dump_int("id", id);
    f->dump_int("ino", ino);
    f->dump_stream("frag") << frag;
    f->dump_string("path", path);
    f->close_section();
  }
};


/**
 * Record damage to a particular dname within a particular dirfrag
 */
// 单项损坏保留完整分片键和版本键，供路径查询区分影响范围。
class DentryDamage : public DamageEntry
{
  public:
  // 记录父目录号而非名字指向的目标号。
  inodeno_t ino;
  // 确定名字所在的外层分片桶。
  frag_t frag;
  // 持有报告时的名字副本。
  std::string dname;
  // 同名项只在相应快照号下命中。
  snapid_t snap_id;

  // 从通知参数复制定位信息，避免借用调用方的字符串。
  DentryDamage(
      inodeno_t ino_,
      frag_t frag_,
      std::string_view dname_,
      snapid_t snap_id_)
    : ino(ino_), frag(frag_), dname(dname_), snap_id(snap_id_)
  {}

  // 删除时选择目录项的两级索引。
  damage_entry_type_t get_type() const override
  {
    return DAMAGE_ENTRY_DENTRY;
  }

  void dump(Formatter *f) const override
  {
    f->open_object_section("dentry_damage");
    f->dump_string("damage_type", "dentry");
    f->dump_int("id", id);
    f->dump_int("ino", ino);
    f->dump_stream("frag") << frag;
    f->dump_string("dname", dname);
    f->dump_stream("snap_id") << snap_id;
    f->dump_string("path", path);
    f->close_section();
  }
};


/**
 * Record damage to our ability to look up an ino by number
 */
// 回溯损坏跟随远端目标，同一目标可由多个名字引用。
class BacktraceDamage : public DamageEntry
{
  public:
  // 保留远端链接要打开的 inode 号。
  inodeno_t ino;

  // 以目标号建立与远端查询一致的记录。
  BacktraceDamage(inodeno_t ino_)
    : ino(ino_)
  {}

  // 撤销时根据此类型进入远端表。
  damage_entry_type_t get_type() const override
  {
    return DAMAGE_ENTRY_BACKTRACE;
  }

  void dump(Formatter *f) const override
  {
    f->open_object_section("backtrace_damage");
    f->dump_string("damage_type", "backtrace");
    f->dump_int("id", id);
    f->dump_int("ino", ino);
    f->dump_string("path", path);
    f->close_section();
  }
};

/**
 * Record about Uninline failures during scrub
 */
// 保留文件迁出内联数据失败时的巡检上下文。
class UninlineDamage : public DamageEntry
{
  public:
  // 同一文件的重复报告以此号去重。
  inodeno_t ino;
  // 记录报告失败的 rank。
  mds_rank_t rank;
  // 保存构造时实际传入的错误码。
  int32_t failure_errno;
  // 保存报告所属的巡检标记。
  std::string scrub_tag;

  // 将巡检上下文复制进记录，避免依赖巡检任务寿命。
  UninlineDamage(
    inodeno_t ino_, mds_rank_t rank_, int32_t errno_, std::string_view scrub_tag_)
    : ino(ino_), rank(rank_), failure_errno(errno_), scrub_tag(scrub_tag_)
  {}

  // 使删除只作用于迁出失败表。
  damage_entry_type_t get_type() const override
  {
    return DAMAGE_ENTRY_UNINLINE_FILE;
  }

  void dump(Formatter *f) const override
  {
    f->open_object_section("uninline_damage");
    f->dump_string("damage_type", "uninline");
    f->dump_int("id", id);
    f->dump_int("ino", ino);
    f->dump_int("rank", rank);
    f->dump_string("errno", cpp_strerror(failure_errno));
    f->dump_string("scrub_tag", scrub_tag);
    f->dump_string("path", path);
    f->close_section();
  }
};
}

// 只在首次建项时生成编号和时间。
DamageEntry::DamageEntry()
{
  // 随机范围为低 32 位，此处没有检查编号冲突。
  id = ceph::util::generate_random_number<damage_entry_id_t>(0, 0xffffffff);
  // 记录发现时间，无法据此推断损坏发生时间。
  reported_at = ceph_clock_now();
}

// 两个索引释放引用后可经基类析构。
DamageEntry::~DamageEntry()
{}

// 先判定是否必须上报致命损坏，再尝试缓存单个坏目录项。
bool DamageTable::notify_dentry(
    inodeno_t ino, frag_t frag,
    snapid_t snap_id, std::string_view dname, std::string_view path)
{
  // Special cases: damage to these dirfrags is considered fatal to
  // the MDS rank that owns them.
  // 本 rank 的私有目录和 stray 目录中即使仅坏一个名字也返回真。
  if (
      (MDS_INO_IS_MDSDIR(ino) && MDS_INO_MDSDIR_OWNER(ino) == rank)
      ||
      (MDS_INO_IS_STRAY(ino) && MDS_INO_STRAY_OWNER(ino) == rank)
     ) {
    derr << "Damage to dentries in fragment " << frag << " of ino " << ino
         << " is fatal because it is a system directory for this rank" << dendl;
    return true;
  }

  // 容量检查先于去重，已超限时重复通知也会返回真。
  if (oversized()) {
    derr << "Damage to dentries in fragment " << frag << " of ino " << ino
         << " is fatal because maximum number of damage table entries "
         << " has been reached" << dendl;
    return true;
  }

  // 先找到该分片的名字表，首次报告会创建空桶。
  auto& df_dentries = dentries[DirFragIdent(ino, frag)];
  // 只有名字与快照号组成的新键才生成报告。
  if (auto [it, inserted] = df_dentries.try_emplace(DentryIdent(dname, snap_id)); inserted) {
    // 用同一组定位字段构造可按编号反查的记录。
    auto entry = std::make_shared<DentryDamage>(ino, frag, dname, snap_id);
    // 复制首次报告的路径，后续命中不会覆盖。
    entry->path = path;
    // 分类表保留一份引用，再把另一份移入编号表。
    it->second = entry;
    by_id[entry->id] = std::move(entry);
  }

  // 新增和已存在都无需调用方按致命损坏处理。
  return false;
}

// 对分片整体不可读的情况应用独立的系统目录规则。
bool DamageTable::notify_dirfrag(inodeno_t ino, frag_t frag,
                                 std::string_view path)
{
  // Special cases: damage to these dirfrags is considered fatal to
  // the MDS rank that owns them.
  // 本地 stray 分片和根目录分片损坏都直接升级。
  if ((MDS_INO_IS_STRAY(ino) && MDS_INO_STRAY_OWNER(ino) == rank)
      || (ino == CEPH_INO_ROOT)) {
    derr << "Damage to fragment " << frag << " of ino " << ino
         << " is fatal because it is a system directory for this rank" << dendl;
    return true;
  }

  // 编号表已经超限时不再尝试插入分片。
  if (oversized()) {
    derr << "Damage to fragment " << frag << " of ino " << ino
         << " is fatal because maximum number of damage table entries"
         << " has been reached" << dendl;
    return true;
  }

  // 同一目录的不同分片可独立登记，重复分片保留原报告。
  if (auto [it, inserted] = dirfrags.try_emplace(DirFragIdent(ino, frag)); inserted) {
    // 只为新分片保存路径并建立两个索引的共享引用。
    DamageEntryRef entry = std::make_shared<DirFragDamage>(ino, frag);
    entry->path = path;
    it->second = entry;
    by_id[entry->id] = std::move(entry);
  }

  // 返回假表示允许局部隔离该分片。
  return false;
}

// 远端解析失败按目标号去重，不按访问路径拆分。
bool DamageTable::notify_remote_damaged(inodeno_t ino, std::string_view path)
{
  // 超限时交给调用方决定 rank 的损坏处理。
  if (oversized()) {
    derr << "Damage to remote " << path << " of ino " << ino
         << " is fatal because maximum number of damage table entries"
         << " has been reached" << dendl;
    return true;
  }

  // 经另一条硬链接再次遇到同一目标时仍保留首次路径。
  if (auto [it, inserted] = remotes.try_emplace(ino); inserted) {
    // 记录回溯故障并把同一对象发布到两个索引。
    auto entry = std::make_shared<BacktraceDamage>(ino);
    entry->path = path;
    it->second = entry;
    by_id[entry->id] = std::move(entry);
  }

  // 已缓存的远端故障也按非致命处理。
  return false;
}

// 按片撤销目录项报告，遍历期间原桶可能已被移除。
void DamageTable::remove_dentry_damage_entry(CDir *dir)
{
  // 无报告时跳过，避免访问不存在的桶。
  if (dentries.count(
        DirFragIdent(dir->inode->ino(), dir->frag)
        ) > 0){
          // 复制内层表以保留迭代器和记录引用。
          const auto frag_dentries =
            dentries.at(DirFragIdent(dir->inode->ino(), dir->frag));
          // 对副本中每个编号分别清理总表。
          for(const auto &i : frag_dentries) {
            erase(i.second->id);
          }
        }
}

// 只撤销整片不可读的报告。
void DamageTable::remove_dirfrag_damage_entry(CDir *dir)
{
  // 先确认命中，再取编号走统一删除路径。
  if (is_dirfrag_damaged(dir)){
    erase(dirfrags.find(DirFragIdent(dir->inode->ino(), dir->frag))->second->id);
  }
}

// 回溯修复后撤销目标号的远端标记。
void DamageTable::remove_backtrace_damage_entry(inodeno_t ino)
{  
  // 未曾报告或已经撤销的目标无需再删。
  if (is_remote_damaged(ino)){
    erase(remotes.find(ino)->second->id);
  }  
}

// 以 inode 为键登记巡检发现的数据迁出错误。
bool DamageTable::notify_uninline_failed(
  inodeno_t ino,
  mds_rank_t rank,
  int32_t failure_errno,
  std::string_view scrub_tag,
  std::string_view path)
{
  // 已超过报告上限时不分配新记录。
  if (oversized()) {
    derr << "Uninline failure for " << path << " of ino " << ino
         << " is fatal because maximum number of damage table entries"
         << " has been reached" << dendl;
    return true;
  }

  // 已有记录不会被新一轮巡检覆盖。
  if (auto [it, inserted] = uninline_failures.try_emplace(ino); inserted) {
    // 此处实际传给构造器的是 errno，形参 failure_errno 未被使用。
    auto entry = std::make_shared<UninlineDamage>(ino, rank, errno, scrub_tag);
    // 保存路径后让文件索引和编号索引共享该报告。
    entry->path = path;
    it->second = entry;
    by_id[entry->id] = std::move(entry);
  }

  // 未超限时不区分首次失败和重复失败。
  return false;
}

// 通知入口在插入前调用此检查。
bool DamageTable::oversized() const
{
  // 使用严格大于，数量恰好达到上限时仍可新增一条。
  return by_id.size() > (size_t)(g_conf()->mds_damage_table_max_entries);
}

// 精确查询某一分片中的单个名字版本。
bool DamageTable::is_dentry_damaged(
        const CDir *dir_frag,
        std::string_view dname,
        const snapid_t snap_id) const
{
  // 没有内层表即可排除单项报告，查询不会创建空桶。
  if (dentries.count(
        DirFragIdent(dir_frag->inode->ino(), dir_frag->frag)
        ) == 0) {
    return false;
  }

  // 借用已存在的名字表，避免复制片内所有报告。
  const std::map<DentryIdent, DamageEntryRef> &frag_dentries =
    dentries.at(DirFragIdent(dir_frag->inode->ino(), dir_frag->frag));

  // 同名的其他快照版本不算命中。
  return frag_dentries.count(DentryIdent(dname, snap_id)) > 0;
}

// 用当前目录号和分片标识检查整片故障。
bool DamageTable::is_dirfrag_damaged(
    const CDir *dir_frag) const
{
  return dirfrags.count(
      DirFragIdent(dir_frag->inode->ino(), dir_frag->frag)) > 0;
}

// 按远端目标号检查是否已有解析失败记录。
bool DamageTable::is_remote_damaged(
    const inodeno_t ino) const
{
  return remotes.count(ino) > 0;
}

void DamageTable::dump(Formatter *f) const
{
  f->open_array_section("damage_table");
  for (const auto &i : by_id)
  {
    i.second->dump(f);
  }
  f->close_section();
}

// 先反查实际类型，再移除分类索引和指定编号。
void DamageTable::erase(damage_entry_id_t damage_id)
{
  // 以编号表为入口，找不到时不修改任何分类表。
  auto by_id_entry = by_id.find(damage_id);
  if (by_id_entry == by_id.end()) {
    return;
  }

  // 局部引用使记录在删除分类键后仍然有效。
  DamageEntryRef entry = by_id_entry->second;
  // 核对索引键与记录中的编号一致。
  ceph_assert(entry->id == damage_id);  // Sanity

  // 下方静态转换依赖每个派生类返回正确类型。
  const auto type = entry->get_type();
  if (type == DAMAGE_ENTRY_DIRFRAG) {
    auto dirfrag_entry = std::static_pointer_cast<DirFragDamage>(entry);
    // 整片记录只移除对应分片键。
    dirfrags.erase(DirFragIdent(dirfrag_entry->ino, dirfrag_entry->frag));
  } else if (type == DAMAGE_ENTRY_DENTRY) {
    auto dentry_entry = std::static_pointer_cast<DentryDamage>(entry);
    // 此处擦除整个分片桶，同片其他编号仍可能留在总表中。
    dentries.erase(DirFragIdent(dentry_entry->ino, dentry_entry->frag));
  } else if (type == DAMAGE_ENTRY_BACKTRACE) {
    auto backtrace_entry = std::static_pointer_cast<BacktraceDamage>(entry);
    // 解除所有指向此目标的远端查询标记。
    remotes.erase(backtrace_entry->ino);
  } else if (type == DAMAGE_ENTRY_UNINLINE_FILE) {
    auto uninline_entry = std::static_pointer_cast<UninlineDamage>(entry);
    // 清除该文件的迁出失败，允许下轮重新登记。
    uninline_failures.erase(uninline_entry->ino);
  } else {
    derr << "Invalid type " << type << dendl;
    // 未知类型无法安全定位分类表，直接中止。
    ceph_abort();
  }

  // 总表仅删除本次指定的编号。
  by_id.erase(by_id_entry);
}

