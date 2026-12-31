// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 *
 * Copyright (C) 2012 CohortFS, LLC.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef BARRIER_H
#define BARRIER_H

#include "include/types.h"
#include <boost/intrusive/list.hpp>
#define BOOST_ICL_USE_STATIC_BOUNDED_INTERVALS
#include <boost/icl/interval_set.hpp>
#include "common/ceph_mutex.h"

class Client;

// 表示同一 inode 内的写入或提交区间，交集决定是否归入同一批。
typedef boost::icl::interval<uint64_t>::type barrier_interval;


/*
 * we keep count of uncommitted writes on the inode, so that
 * ll_commit_blocks can do the right thing.
 *
 * This is just a hacked copy of Ceph's sync callback.
 */

// 以下为区间屏障实现的内部状态，当前 Client 的 ll_commit_blocks 已停用该调用。
enum CBlockSync_State
{
  // 构造时尚未加入任何队列。
  CBlockSync_State_None, /* initial state */
  // 写已登记，尚未被某次提交选中。
  CBlockSync_State_Unclaimed, /* outstanding write */
  // 回调已移入对应屏障的等待列表。
  CBlockSync_State_Committing, /* commit in progress */
  // 完成回调已经摘链，不能再次完成。
  CBlockSync_State_Completed,
};

// 每个 inode 的上下文统一维护写队列和活动屏障。
class BarrierContext;

// 写完成回调自身携带区间和链表节点。
class C_Block_Sync;

// 两类写队列复用同一挂钩，迁移时必须先从原队列摘除。
typedef boost::intrusive::list< C_Block_Sync,
				boost::intrusive::constant_time_size<false>,
				boost::intrusive::member_hook<
				  C_Block_Sync,
				  boost::intrusive::list_member_hook<>,
				  &C_Block_Sync::intervals_hook >
				> BlockSyncList;

// 一次提交选中的写共享一个屏障，仅记录等待关系。
class Barrier
{
private:
  // 每次有成员完成都会通知，收到通知不代表整批已清空。
  ceph::condition_variable cond;
  // 累积被选中写的完整区间，完成单个写时不缩减。
  boost::icl::interval_set<uint64_t> span;
  // 保存本批尚未收到完成回调的写节点。
  BlockSyncList write_list;

public:
  // 将屏障挂到所属 inode 的活动提交链表。
  boost::intrusive::list_member_hook<> active_commits_hook;

  // 首次找到相交写时才构造空屏障。
  Barrier();
  // 最后一个写摘链后由完成路径销毁。
  ~Barrier();

  // 上下文负责在同一把锁下迁移写节点和管理屏障。
  friend class BarrierContext;
};

// 活动链表通过屏障内嵌节点登记同时存在的各批提交。
typedef boost::intrusive::list< Barrier,
				boost::intrusive::constant_time_size<false>,
				boost::intrusive::member_hook<
				  Barrier,
				  boost::intrusive::list_member_hook<>,
				  &Barrier::active_commits_hook >
				> BarrierList;

// 隔离不同 inode 的写入登记、批次选择和完成通知。
class BarrierContext
{
private:
  // 借用建立此上下文的客户端，不负责释放它。
  Client *cl;
  // 标明这对队列对应的 inode 号。
  uint64_t ino;
  // 串行化本上下文内的队列迁移和完成摘链，不保护客户端的上下文映射。
  ceph::mutex lock = ceph::make_mutex("BarrierContext");

  // writes not claimed by a commit
  // 尚未归入任何提交的在途写，可直接完成。
  BlockSyncList outstanding_writes;

  // commits in progress, with their claimed writes
  // 每个节点持有一批已从待选队列移出的写。
  BarrierList active_commits;

public:
  // 绑定客户端和 inode，队列初始为空。
  BarrierContext(Client *c, uint64_t ino);
  // 不检查已有提交的覆盖范围，直接登记回调。
  void write_nobarrier(C_Block_Sync &cbs);
  // 尝试等待有区间冲突的活动屏障后再登记。
  void write_barrier(C_Block_Sync &cbs);
  // 只从尚未归批的写中选取与请求区间相交者。
  void commit_barrier(barrier_interval &civ);
  // 按回调当前归属摘链，已归批时通知等待者。
  void complete(C_Block_Sync &cbs);
  // 析构函数自身不等待在途写结束。
  ~BarrierContext();
};

#endif
