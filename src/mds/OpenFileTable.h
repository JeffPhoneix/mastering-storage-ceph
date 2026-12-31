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

#ifndef OPEN_FILE_TABLE_H
#define OPEN_FILE_TABLE_H

#include <cstdint>
#include <map>
#include <set>
#include <string>
#include <vector>

#include "common/config_proxy.h" // for class ConfigProxy
#include "global/global_context.h" // for g_conf()
#include "include/buffer_fwd.h"
#include "include/cephfs/types.h" // for mds_rank_t"
#include "include/frag.h"
#include "include/fs_types.h" // for inodeno_t
#include "include/object.h"
#include "include/types.h" // for version_t

namespace TOPNSPC::common { class PerfCounters; }
struct inode_backpointer_t;
class Context;
class CDir;
class CInode;
class MDSContext;
class MDSRank;
class Anchor;
class OpenedAnchor;
class RecoveredAnchor;

struct ObjectOperation;

// 按 rank 保存需恢复的打开文件及祖先路径，为重新加入集群时的预取提供线索。
class OpenFileTable
{
public:
  // 绑定负责缓存、对象读写和完成队列的 rank。
  explicit OpenFileTable(MDSRank *m);
  // 表随所属缓存销毁，异步回调借用表指针。
  ~OpenFileTable();

  // 文件开始需要跟踪时连同缺失的祖先一起登记。
  void add_inode(CInode *in);
  // 文件不再需要跟踪时递减沿途不再共享的引用。
  void remove_inode(CInode *in);
  // 目录分片首次包含带能力的 inode 时登记分片。
  void add_dirfrag(CDir *dir);
  // 分片不再包含带能力的 inode 时撤销登记。
  void remove_dirfrag(CDir *dir);
  // 已跟踪的 inode 接上主链接时补入新父路径。
  void notify_link(CInode *in);
  // 解除主链接前利用仍可访问的旧目录项释放父路径。
  void notify_unlink(CInode *in);
  // 只反映尚未打包的修改，不能判断先前写入是否完成。
  bool is_any_dirty() const { return !dirty_items.empty(); }

  // 按给定优先级异步保存到目标日志段序号，调用方须串行发起。
  void commit(MDSContext *c, uint64_t log_seq, int op_prio);
  // 日志段过期检查读取最近成功写回的段序号。
  uint64_t get_committed_log_seq() const { return committed_log_seq; }
  // 任一阶段仍在写入时都不能再发起提交。
  bool is_any_committing() const { return num_pending_commit > 0; }

  // 从零号对象开始加载，必要时恢复表内日志后通知调用者。
  void load(MDSContext *c);
  // 加载流程已结束也可能表示读失败后已清空恢复资料。
  bool is_loaded() const { return load_done; }
  // 尚未加载完时追加通知，调用者需先检查完成标记。
  void wait_for_load(MDSContext *c) {
    ceph_assert(!load_done);
    waiting_for_load.push_back(c);
  }
  // 按段序号排队，下一次覆盖该序号的成功写回才触发通知。
  void wait_for_commit(uint64_t seq, Context* c) {
    waiting_for_commit[seq].push_back(c);
  }

  // 启动一次恢复预取，返回真表示调用者仍需等待。
  bool prefetch_inodes();
  // 目录和文件阶段均已收尾才算预取结束。
  bool is_prefetched() const { return prefetch_state == DONE; }
  // 在预取尚未结束时登记继续导入能力的回调。
  void wait_for_prefetch(MDSContext *c) {
    ceph_assert(!is_prefetched());
    waiting_for_prefetch.push_back(c);
  }

  // 判断打开状态是否还需要单独写入元数据日志。
  bool should_log_open(CInode *in);

  // 按重放日志段登记已销毁号码，避免按旧锚点重新打开。
  void note_destroyed_inos(uint64_t seq, const std::vector<inodeno_t>& inos);
  // 移除严格早于给定边界的销毁记录。
  void trim_destroyed_inos(uint64_t seq);

protected:
  // 各阶段回调借用表实例进入对应的内部完成函数。
  friend class C_IO_OFT_Recover;
  friend class C_IO_OFT_Load;
  friend class C_IO_OFT_Save;
  friend class C_IO_OFT_Journal;
  friend class C_OFT_OpenInoFinish;

  // 每个对象容纳的锚点数上限取自大 OMAP 键数阈值。
  uint64_t MAX_ITEMS_PER_OBJ = g_conf().get_val<uint64_t>("osd_deep_scrub_large_omap_object_key_threshold");
  // 对象下标从零开始，扩容和加载都要遵守对象数上限。
  static const unsigned MAX_OBJECTS = 1024; // (1024 * osd_deep_scrub_large_omap_object_key_threshold) items at most

  // 新锚点尚未分配对象，在提交前移除可抵消本次新增。
  static const int DIRTY_NEW	= -1;
  // 已跟踪锚点的内容有变化，目标对象从活跃锚点取得。
  static const int DIRTY_UNDEF	= -2;

  // 整次提交从发起到最终写成功占用一个名额，最多一笔。
  unsigned num_pending_commit = 0;
  // 将表版本、对象总数和指定日志阶段编码进对象头。
  void _encode_header(bufferlist& bl, int j_state);
  // 正式键写回成功后才推进段序号并释放等待者。
  void _commit_finish(int r, uint64_t log_seq, MDSContext *fin);
  // 表内日志写完后接手按对象分组的正式操作。
  void _journal_finish(int r, uint64_t log_seq, MDSContext *fin,
		       std::map<unsigned, std::vector<ObjectOperation> >& ops);

  // 默认分片值表示只引入 inode 引用，无需记录具体分片。
  void get_ref(CInode *in, frag_t fg=-1U);
  // 撤销相应引用，只有最后一个引用消失才向父级递减。
  void put_ref(CInode *in, frag_t fg=-1U);

  // 对象名由本 rank 和十六进制对象下标组成。
  object_t get_object_name(unsigned idx) const;

  // 读表失败时放弃部分恢复结果，保留在线跟踪状态。
  void _reset_states();
  // 从给定键之后继续读，只有对象首页需要取头。
  void _read_omap_values(const std::string& key, unsigned idx, bool first);
  // 处理一页数据，决定继续翻页、跨对象或启动恢复写入。
  void _load_finish(int op_r, int header_r, int values_r,
		    unsigned idx, bool first, bool more,
                    bufferlist &header_bl,
		    std::map<std::string, bufferlist> &values);
  // 汇总恢复写结果并结束加载，失败时丢弃恢复出的表。
  void _recover_finish(int r);

  // 回收一个打开请求或批次占位，最后一个完成者切换阶段。
  void _open_ino_finish(inodeno_t ino, int r);
  // 按阶段批量定位目录或文件，跳过已销毁的号码。
  void _prefetch_inodes();
  // 根据当前分片树补读本地负责且内容不完整的目录分片。
  void _prefetch_dirfrags();

  // 从直接父目录向上构造路径提示，并带回父目录的权威 rank。
  void _get_ancestors(const Anchor& parent,
		      std::vector<inode_backpointer_t>& ancestors,
		      mds_rank_t& auth_hint);

  // 所属 rank 提供元数据池、缓存及回调执行环境。
  MDSRank *mds;

  // 每轮提交递增的表内版本，用于筛选恢复日志，与日志段序号分开。
  version_t omap_version = 0;

  // 有效对象数量，零表示尚未建立对象布局。
  uint32_t omap_num_objs = 0;
  // 按对象下标统计普通锚点键，临时日志键不占此计数。
  std::vector<unsigned> omap_num_items;

  // 按 inode 号保存当前引用计数、主链接和所需分片。
  std::map<inodeno_t, OpenedAnchor> anchor_map;

  // 负值区分新增和修改，非负值保留删除前的对象下标供删除或重用。
  std::map<inodeno_t, int> dirty_items; // ino -> dirty state

  // 已经完成正式写回的日志段序号，初始为零。
  uint64_t committed_log_seq = 0;
  // 最近启动提交的段序号，判断打开记录是否足够新时使用。
  uint64_t committing_log_seq = 0;

  // 这些阶段描述 OMAP 内的临时日志，独立于 MDLog 的事件流。
  enum {
    // 无需应用表内日志。
    JOURNAL_NONE = 0,
    // 正在写入临时键，仅见此阶段时恢复不能应用变更。
    JOURNAL_START = 1,
    // 正式更新阶段的头标记，允许恢复同版本的剩余日志。
    JOURNAL_FINISH = 2,
  };
  // 提交时用于编码对象头，加载时汇合各头的最新阶段。
  int journal_state = 0;

  // 按对象下标保存临时键及读取时保留的载荷。
  std::vector<std::map<std::string, bufferlist> > loaded_journals;
  // 从磁盘恢复的锚点供预取和首次提交比对，与在线引用分开。
  std::map<inodeno_t, RecoveredAnchor> loaded_anchor_map;
  // 等待读表和可能的恢复写入结束的回调。
  std::vector<MDSContext*> waiting_for_load;
  // 置真后可开始预取，恢复数据可能为空。
  bool load_done = false;

  // 零表示预取尚未启动，后续阶段按目录到文件推进。
  enum {
    // 先定位目录，为子项取得权威位置提示。
    DIR_INODES = 1,
    // 配置开启时在文件预取前补读目录分片。
    DIRFRAGS = 2,
    // 再定位普通文件以便后续恢复。
    FILE_INODES = 3,
    // 所有预取批次已经结束。
    DONE = 4,
  };
  // 当前阶段决定选取的锚点类型和打开时使用的池。
  unsigned prefetch_state = 0;
  // 本阶段未完成的打开数，发起循环期间额外保留一个占位。
  unsigned num_opening_inodes = 0;
  // 等待整个预取流程结束的上层通知。
  std::vector<MDSContext*> waiting_for_prefetch;

  // 按日志段归集销毁记录，便于随重放边界前移丢弃旧段。
  std::map<uint64_t, std::vector<inodeno_t> > logseg_destroyed_inos;
  // 预取时合并成按号码查询的过滤集合。
  std::set<inodeno_t> destroyed_inos_set;

  std::unique_ptr<TOPNSPC::common::PerfCounters> logger;

  // 按目标段序号保存等待写回的回调，完成时批量取出。
  std::map<uint64_t, std::vector<Context*>> waiting_for_commit;
};

#endif
