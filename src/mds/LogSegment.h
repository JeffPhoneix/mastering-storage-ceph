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

#ifndef CEPH_LOGSEGMENT_H
#define CEPH_LOGSEGMENT_H

#include "include/elist.h"
#include "include/interval_set.h"
#include "include/Context.h"
#include "include/types.h" // for version_t

#include <unordered_set>

#include <cstdint>
#include <map>
#include <iosfwd>
#include <set>
#include <vector>

struct inodeno_t;
struct dirfrag_t;
struct metareqid_t;
class CDir;
class CInode;
class CDentry;
class MDSContext;
class C_MDSInternalNoop;
// 将一次过期检查发起的多项写回和等待汇合到同一完成通知。
using MDSGather = C_GatherBase<MDSContext, C_MDSInternalNoop>;
// 按需创建子回调，调用方据此判断本轮能否直接标记过期。
using MDSGatherBuilder = C_GatherBuilderBase<MDSContext, MDSGather>;
class MDSRank;
struct MDPeerUpdate;

// 一个日志段同时记录字节范围和放弃该段前仍需兑现的元数据变更。
class LogSegment {
 public:
  // 重放优先用边界自带的序号，未编码序号的重置事件也会用起始字节偏移作段号。
  using seq_t = uint64_t;

  // 在线建段时位置待定，重放可直接传入已读边界的起点。
  LogSegment(uint64_t _seq, loff_t off=-1);
  // 最后一个共享引用释放时销毁段，过期工作由日志管理器另行驱动。
  ~LogSegment() noexcept;

  // 按指定优先级发起写回，有子项时还会要求刷写日志，汇聚后须重新检查依赖。
  void try_to_expire(MDSRank *mds, MDSGatherBuilder &gather_bld, int op_prio);
  // 从待清除区间扣除已完成部分，最后一批负责通知等待者。
  void purge_inodes_finish(interval_set<inodeno_t>& inos);
  // 有清除任务阻塞过期时，给本轮汇聚器保留一个完成入口。
  void set_purged_cb(MDSContext* c){
    // 同一段只能挂一个清除回调，覆盖它会丢失原有等待。
    ceph_assert(purged_cb == NULL);
    purged_cb = c;
  }
  // 为正在过期的段登记通知，回调时日志头可能尚未提交。
  void wait_for_expiry(MDSContext *c)
  {
    // 空指针无法接收过期通知，登记前先校验。
    ceph_assert(c != NULL);
    // 允许多个调用者共同等待同一个段。
    expiry_waiters.push_back(c);
  }

  // 段表和提交队列以此不可变标识关联同一批事件。
  const seq_t seq;
  // 起点与末尾后一字节构成半开区间，在线追加前两者可暂为无符号最大值。
  uint64_t offset, end;
  // 包含边界事件，过期和移除时按段转移这部分计数。
  uint64_t num_events = 0;

  // dirty items
  // 脏目录分片与新建分片分别挂链，过期时汇入同一个去重提交集合。
  elist<CDir*>    dirty_dirfrags, new_dirfrags;
  // 基础 inode 单独存储，普通 inode 随父目录分片提交。
  elist<CInode*>  dirty_inodes;
  // 脏目录项要求提交承载它的目录分片。
  elist<CDentry*> dirty_dentries;

  // 过期时仍带客户端快照能力的权威快照 inode 可能需要在新段重新记账。
  elist<CInode*>  open_files;
  // 父路径变化要求刷新反向路径，迁池时还可能写到旧池。
  elist<CInode*>  dirty_parent_inodes;
  // 通过文件锁推动目录分片的直接统计汇总。
  elist<CInode*>  dirty_dirfrag_dir;
  // 通过嵌套锁推动子树递归统计汇总。
  elist<CInode*>  dirty_dirfrag_nest;
  // 通过分片树锁推动目录分片结构更新。
  elist<CInode*>  dirty_dirfrag_dirfragtree;

  // 尚在截断的 inode 通过截断完成通知解除依赖。
  std::set<CInode*> truncating_inodes;
  // 以编号区间记录尚未清除完毕的 inode。
  interval_set<inodeno_t> purging_inodes;
  // 区间清空时完成一次，完成后字段不置空，不能再用它判断回调是否存活。
  MDSContext* purged_cb = nullptr;

  // 每个元数据表编号对应一组客户端仍在等确认的事务号。
  std::map<int, std::unordered_set<version_t>> pending_commit_tids;  // mdstable
  // 本秩主导但尚未收到完整提交结果的请求。
  std::set<metareqid_t> uncommitted_leaders;
  // 本秩作为协作方仍需等待决议的请求。
  std::set<metareqid_t> uncommitted_peers;
  // 等待目录分片操作提交，以原分片标识索引。
  std::set<dirfrag_t> uncommitted_fragments;

  // client request ids
  // 保留客户端编号到请求序号的映射，本段过期检查未用它判定完成。
  std::map<int, ceph_tid_t> last_client_tids;

  // potentially dirty sessions
  // 过期时按实体名筛出仍脏的会话，发起保存后清空集合。
  std::set<entity_name_t> touched_sessions;

  // table version
  // 本段依赖的 inode 分配表版本，零不会触发额外保存。
  version_t inotablev = 0;
  // 会话表已提交版本落后于此值时需要补写。
  version_t sessionmapv = 0;
  // 按表编号记录各服务端应达到的版本。
  std::map<int,version_t> tablev;

  // 段进入已过期集合后统一完成，调用时提交锁仍由日志管理器持有。
  std::vector<MDSContext*> expiry_waiters;
};

std::ostream& operator<<(std::ostream& out, const LogSegment& ls);

#endif
