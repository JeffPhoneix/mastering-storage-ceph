// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#include "MDSContext.h"
#include "MDSRank.h"
#include "MDLog.h"

#include "common/debug.h"
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds

// 内部回调沿用调用线程已经持有的秩锁，完成后不能再访问自身。
void MDSContext::complete(int r) {
  // 由派生类定位所属秩，锁检查和心跳更新必须针对同一实例。
  MDSRank *mds = get_mds();
  ceph_assert(mds != nullptr);
  // 这里只校验锁的归属，外部线程必须先经 I/O 入口取锁。
  ceph_assert(ceph_mutex_is_locked_by_me(mds->mds_lock));
  dout(10) << "MDSContext::complete: " << typeid(*this).name() << dendl;
  // 在执行下一项工作前刷新心跳，长串回调不必等到整批结束才报进度。
  mds->heartbeat_reset();
  // 基类依次调用派生类的 finish 和删除当前对象。
  return Context::complete(r);
}

// 在已有的秩锁范围内把结果原样交给普通回调。
void MDSInternalContextWrapper::finish(int r)
{
  fin->complete(r);
}

// 进程内各秩共用在途表，只登记选择跟踪的回调。
struct MDSIOContextList {
  // 链表借用回调内嵌的节点，不负责销毁回调。
  elist<MDSIOContextBase*> list;
  // 构造、析构和慢请求扫描用同一把自旋锁保护节点链接与遍历。
  ceph::spinlock lock;
  // 通过成员偏移从链表节点还原所属回调。
  MDSIOContextList() : list(member_offset(MDSIOContextBase, list_item)) {}
  // 全局表析构时解除剩余链接，避免带着节点销毁链表。
  ~MDSIOContextList() {
    list.clear(); // avoid assertion in elist's destructor
  }
} ioctx_list;

// 从回调创建时开始计时，等待提交或等待取锁的时间也可能计入。
MDSIOContextBase::MDSIOContextBase(bool track)
{
  // 在取表锁之前采样单调时钟，并发构造时入表顺序未必严格等于时间顺序。
  created_at = ceph::coarse_mono_clock::now();
  // 关闭跟踪只跳过登记，仍走相同的完成路径。
  if (track) {
    ioctx_list.lock.lock();
    // 在锁内追加到表尾，扫描时从最早入表的节点开始。
    ioctx_list.list.push_back(&list_item);
    ioctx_list.lock.unlock();
  }
}

// 对象寿命结束时摘链，避免扫描者再通过节点访问已释放的对象。
MDSIOContextBase::~MDSIOContextBase()
{
  // 等待正在遍历的线程退出临界区后才能移除内嵌节点。
  ioctx_list.lock.lock();
  // 未登记或已摘链的节点自指，移除操作会直接返回。
  list_item.remove_myself();
  ioctx_list.lock.unlock();
}

// 为信标检查表头连续早于截止时间的回调，命中时才写两个输出参数。
bool MDSIOContextBase::check_ios_in_flight(ceph::coarse_mono_time cutoff,
					   std::string& slow_count,
					   ceph::coarse_mono_time& oldest)
{
  // 最多再看第 101 项就能区分恰好一百和超过一百。
  static const unsigned MAX_COUNT = 100;
  unsigned slow = 0;

  // 持锁读取节点及创建时间，字符串转换留到解锁后。
  ioctx_list.lock.lock();
  // 沿入表顺序扫描，遇到未超时项就不再检查后面的节点。
  for (elist<MDSIOContextBase*>::iterator p = ioctx_list.list.begin(); !p.end(); ++p) {
    MDSIOContextBase *c = *p;
    // 恰好落在截止时刻的回调也排除在慢请求之外。
    if (c->created_at >= cutoff)
      break;
    ++slow;
    // 超过展示上限即结束遍历，缩短阻塞登记和摘链的时间。
    if (slow > MAX_COUNT)
      break;
    // 取首个命中项的创建时刻供信标计算等待秒数。
    if (slow == 1)
      oldest = c->created_at;
  }
  ioctx_list.lock.unlock();

  // 没有命中时保留调用者原来的输出值。
  if (slow > 0) {
    // 超过上限仅报告下界，不能把扫描次数当作在途总量。
    if (slow > MAX_COUNT)
      slow_count = std::to_string(MAX_COUNT) + "+";
    else
      slow_count = std::to_string(slow);
    return true;
  } else {
    return false;
  }
}

// 从外部完成线程进入秩内，先串行化与消息分发共享的状态修改。
void MDSIOContextBase::complete(int r) {
  MDSRank *mds = get_mds();

  dout(10) << "MDSIOContextBase::complete: " << typeid(*this).name() << dendl;
  ceph_assert(mds != NULL);
  // Note, MDSIOContext is passed outside the MDS and, strangely, we grab the
  // lock here when MDSContext::complete would otherwise assume the lock is
  // already acquired.
  // 等待秩锁的时间在下层完成阶段的计时范围之外。
  std::lock_guard l(mds->mds_lock);
  // 后续回调可能释放当前对象，锁由栈上的守卫负责释放。
  complete_locked(r);
}

// 单次完成和日志批量完成共用持锁后的停机及错误判定。
void MDSIOContextBase::complete_locked(int r) {
  MDSRank *mds = get_mds();

  /* Journal and object IO completions are the one large consumer of mds_lock
   * that message dispatch does not account for; without this the phase totals
   * fall well short of the time the lock is held on a write-heavy rank. */
  // 用作用域计时覆盖后续分支，提前返回也会结束本次计时。
  MDSPhaseTracker::Timer phase_timer(&mds->phase_tracker, l_mdsp_io_completion);

  // 停机优先于错误恢复，此处直接返回，既不调用业务回调也不执行基类自删。
  if (mds->is_daemon_stopping()) {
    dout(4) << "MDSIOContextBase::complete: dropping for stopping "
            << typeid(*this).name() << dendl;
    return;
  }

  // It's possible that the osd op requests will be stuck and then times out
  // after "rados_osd_op_timeout", the mds won't know what we should it, just
  // respawn it.
  // 被列入阻止名单或操作超时都转交重启钩子，跳过本次业务完成。
  if (r == -EBLOCKLISTED || r == -ETIMEDOUT) {
    derr << "MDSIOContextBase: failed with " << r << ", restarting..." << dendl;
    mds->respawn();
  } else {
    // 其他负值也交给派生类判断，不能据此认定操作成功。
    MDSContext::complete(r);
  }
}

// 单条日志先通知写入结果，待持锁回调返回后再公布对应的安全位置。
void MDSLogContextBase::complete(int r) {
  // 提前保存日志对象和事件末尾偏移，完成后不能再从当前对象取值。
  MDLog *mdlog = get_mds()->mdlog;
  uint64_t safe_pos = write_pos;
  // 在本路径获取秩锁前运行钩子，避免把排队等锁算入日志完成时间。
  pre_finish(r);
  // MDSIOContext::complete() free this
  MDSIOContextBase::complete(r);
  // safe_pos must be updated after MDSIOContext::complete() call
  // 使用先前保存的偏移，日志内部在提交锁下检查位置没有倒退。
  mdlog->set_safe_pos(safe_pos);
}

// 批量调用者已核对日志安全边界并持锁，逐项以成功结果执行回调。
void MDSLogContextBase::complete_safe_locked() {
  // frees this
  complete_locked(0);
}

// 通过停机和重启判断后，才在秩锁内完成被包装的普通回调。
void MDSIOContextWrapper::finish(int r)
{
  fin->complete(r);
}

// 将第一次通知移交给完成线程，避免在通知方的调用栈上直接获取秩锁。
void C_IO_Wrapper::complete(int r)
{
  // 首次进入只排队，保留原结果和包装对象供下一次调用。
  if (async) {
    dout(20) << "C_IO_Wrapper::complete " << r << " async" << dendl;
    // 先切换状态再发布指针，完成线程取出对象时不会再次排队。
    async = false;
    get_mds()->finisher->queue(this, r);
  } else {
    dout(20) << "C_IO_Wrapper::complete " << r << " sync" << dendl;
    // 第二次进入才取秩锁，例如等待对象存储映射的请求至此才有机会重新分发。
    MDSIOContext::complete(r);
  }
}
