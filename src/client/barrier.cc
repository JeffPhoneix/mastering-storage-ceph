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

#if defined(__FreeBSD__)
#include <sys/param.h>
#endif

#include "include/Context.h"
#include "Client.h"
#include "barrier.h"

#undef dout_prefix
#define dout_prefix *_dout << "client." << whoami << " "

#define dout_subsys ceph_subsys_client

#define cldout(cl, v)  dout_impl((cl)->cct, dout_subsys, v) \
  *_dout << "client." << cl->whoami << " "

/* C_Block_Sync */
// 保存一次写入的区间和完成去向，当前客户端构建清单未纳入此实现。
class C_Block_Sync : public Context {
private:
  // 借用客户端以便登记和完成时查找同一上下文。
  Client *cl;
  // 用 inode 号区分各文件的待提交队列。
  uint64_t ino;
  // 记录整次写的覆盖范围，部分重叠即可被选中。
  barrier_interval iv;
  // 标明内嵌节点当前属于哪个队列。
  enum CBlockSync_State state;
  // 被提交选中后指向所属屏障，未归批时为空。
  Barrier *barrier;
  // 可选的外部结果槽，调用方须维持到回调写入。
  int *rval; /* see Cond.h */

public:
  // 同一节点在待选链表与某一批的写链表之间移动。
  boost::intrusive::list_member_hook<> intervals_hook;
  // 构造即登记写入，无须另行排队。
  C_Block_Sync(Client *c, uint64_t i, barrier_interval iv, int *r);
  // 完成时先交付结果再撤销登记。
  void finish(int rval);

  // 允许屏障访问写节点的内部状态。
  friend class Barrier;
  // 由上下文在队列锁内改写归属。
  friend class BarrierContext;
};

// 在写完成之前将回调登记到对应 inode。
C_Block_Sync::C_Block_Sync(Client *c, uint64_t i, barrier_interval iv,
			   int *r=0) :
  cl(c), ino(i), iv(iv), rval(r)
{
  // 初建时尚无队列归属，也没有关联屏障。
  state = CBlockSync_State_None;
  barrier = NULL;

  cldout(cl, 1) << "C_Block_Sync for " << ino << dendl;

  // 首次遇到该 inode 时按需建立上下文，此处没有取得队列锁。
  if (!cl->barriers[ino]) {
    cl->barriers[ino] = new BarrierContext(cl, ino);
  }
  /* XXX current semantics aren't commit-ordered */
  // 默认直接登记，不等待与已有提交重叠的写。
  cl->barriers[ino]->write_nobarrier(*this);
}

// 无论写成功还是失败，都要从当前队列摘除回调。
void C_Block_Sync::finish(int r) {
  cldout(cl, 1) << "C_Block_Sync::finish() for " << ino << " "
		<< iv << " r==" << r << dendl;
  // 有结果槽才写回状态码，让随后被唤醒的等待者可读取结果。
  if (rval)
    *rval = r;
  // 按登记时的 inode 找回上下文，由它判断是否需要通知屏障。
  cl->barriers[ino]->complete(*this);
}

/* Barrier */
// 空屏障尚未收集写入区间。
Barrier::Barrier()
{ }

// 屏障销毁前由完成路径负责摘除链表节点。
Barrier::~Barrier()
{ }

/* BarrierContext */
// 记录队列所属客户端和 inode，不在构造时登记写。
BarrierContext::BarrierContext(Client *c, uint64_t ino) :
  cl(c), ino(ino)
{ };

// 不检查区间交集，允许后来的写与已归批的写重叠。
void BarrierContext::write_nobarrier(C_Block_Sync &cbs)
{
  // 让状态变更和入队对提交扫描与完成回调同时可见。
  std::lock_guard locker(lock);
  // 标为待选后挂到队尾，后续提交才有机会认领。
  cbs.state = CBlockSync_State_Unclaimed;
  outstanding_writes.push_back(cbs);
}

// 另一种登记入口会先查找覆盖本次写入的活动批次。
void BarrierContext::write_barrier(C_Block_Sync &cbs)
{
  // 等待时需要临时交出队列锁，以便写完成回调摘链并通知。
  std::unique_lock locker(lock);
  barrier_interval &iv = cbs.iv;

  { /* find blocking commit--intrusive no help here */
    BarrierList::iterator iter;
    bool done = false;
    // 逐批检查区间，发生过等待后停止向后扫描。
    for (iter = active_commits.begin();
	 !done && (iter != active_commits.end());
	 ++iter) {
      Barrier &barrier = *iter;
      // 按整批累计范围判断冲突，单个写完成不会更新 span。
      while (boost::icl::intersects(barrier.span, iv)) {
	/*  wait on this */
	// 等待会释放锁，完成路径可能删除屏障，醒来时这里没有重新查找节点。
	barrier.cond.wait(locker);
	done = true;
      }
    }
  }

  // 退出冲突扫描后才把新写加入待选队列。
  cbs.state = CBlockSync_State_Unclaimed;
  outstanding_writes.push_back(cbs);

} /* write_barrier */

// 按交集把尚未归批的写转到本次屏障，本函数不提交对象请求。
void BarrierContext::commit_barrier(barrier_interval &civ)
{
    // 选取和迁移期间排斥完成回调，进入等待后才释放锁。
    std::unique_lock locker(lock);

    /* we commit outstanding writes--if none exist, we don't care */
    // 即使存在活动批次，没有待选写时也直接返回。
    if (outstanding_writes.empty())
      return;

    boost::icl::interval_set<uint64_t> cvs;
    // 将提交范围放入区间集合，供每个写做交集判断。
    cvs.insert(civ);

    Barrier *barrier = NULL;
    BlockSyncList::iterator iter, iter2;

    iter = outstanding_writes.begin();
    // 一次扫描所有待选写，移走匹配项并保留其余写的顺序。
    while (iter != outstanding_writes.end()) {
      barrier_interval &iv = iter->iv;
      // 只要有重叠就认领整个写，不按提交边界拆分。
      if (boost::icl::intersects(cvs, iv)) {
	C_Block_Sync &a_write = *iter;
	// 所有命中项共用首次命中时分配的屏障。
	if (! barrier)
	  barrier = new Barrier();
	/* mark the callback */
	// 记录新状态和归属，使完成回调能找到正确链表。
	a_write.state = CBlockSync_State_Committing;
	a_write.barrier = barrier;
	// 先保存当前节点并推进游标，再摘链以免继续使用失效迭代器。
	iter2 = iter++;
	outstanding_writes.erase(iter2);
	// 复用同一挂钩加入本批，覆盖集合纳入整个写区间。
	barrier->write_list.push_back(a_write);
	barrier->span.insert(iv);
	/* avoid iter invalidate */
      } else {
	// 无交集的写留待后续提交选择。
	++iter;
      }
    }

    // 没有命中时不创建活动批次，也不等待。
    if (barrier) {
      // 先发布批次，再让完成回调取得锁。
      active_commits.push_back(*barrier);
      /* and wait on this */
      // 这里只等待一次且没有谓词，任一成员通知或虚假唤醒都可能让提交返回。
      barrier->cond.wait(locker);
    }

} /* commit_barrier */

// 依据写完成时的归属摘链，避免与提交扫描同时移动节点。
void BarrierContext::complete(C_Block_Sync &cbs)
{
    // 在同一临界区检查状态、摘除节点并决定是否释放屏障。
    std::lock_guard locker(lock);
    BlockSyncList::iterator iter =
      // 从内嵌挂钩直接取得迭代器，所属链表由状态决定。
      BlockSyncList::s_iterator_to(cbs);

    switch (cbs.state) {
    // 尚未归批就已完成的写不再参加后续提交。
    case CBlockSync_State_Unclaimed:
      /* cool, no waiting */
      outstanding_writes.erase(iter);
      break;
    // 已归批的写只从所属屏障移除。
    case CBlockSync_State_Committing:
    {
      Barrier *barrier = iter->barrier;
      // 摘掉已完成的写，保留其余尚未完成的回调。
      barrier->write_list.erase(iter);
      /* signal waiters */
      // 每次摘链都唤醒等待者，通知发生在判空之前。
      barrier->cond.notify_all();
	/* dispose cleared barrier */
      // 最后一项完成时才从活动链表摘除并释放屏障。
      if (barrier->write_list.empty()) {
	BarrierList::iterator iter2 =
	  BarrierList::s_iterator_to(*barrier);
	active_commits.erase(iter2);
	// 这里没有为仍在等待的线程额外保留屏障引用。
	delete barrier;
      }
    }
    break;
    default:
      // 初始或已完成状态不允许进入完成分支。
      ceph_abort();
      break;
    }

    // 摘链完成后用终态标明此回调已不再归属任何队列。
    cbs.state = CBlockSync_State_Completed;

} /* complete */

// 上下文销毁时没有主动排空队列的步骤。
BarrierContext::~BarrierContext()
{ }
