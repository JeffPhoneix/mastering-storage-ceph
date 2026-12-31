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

#include "RecoveryQueue.h"
#include "CInode.h"
#include "MDCache.h"
#include "MDSContext.h" // for MDSIOContextBase
#include "MDSRank.h"
#include "Locker.h"
#include "common/debug.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mds
#undef dout_prefix
#define dout_prefix *_dout << "mds." << mds->get_nodeid() << " RecoveryQueue::" << __func__ << " "

using namespace std;

// 把探测输出保存在回调自身，直到 Filer 完成所有相关对象查询。
class C_MDC_Recover : public MDSIOContextBase {
public:
  // 关闭基类的在途跟踪，完成时仍由基类获取 MDS 主锁。
  C_MDC_Recover(RecoveryQueue *rq_, CInode *i) :
    MDSIOContextBase(false), rq(rq_), in(i) {
    ceph_assert(rq != NULL);
  }
  void print(ostream& out) const override {
    out << "file_recover(" << in->ino() << ")";
  }

  // 初值零是反向探测的字节下界，完成时改为文件末尾。
  uint64_t size = 0;
  // 接收探测涉及的对象中最大的修改时间。
  utime_t mtime;
protected:
  // 在主锁下把本轮结果送回调度队列。
  void finish(int r) override {
    rq->_recovered(in, r, size, mtime);
  }

  // 用队列所属的 rank 定位完成路径所需的锁。
  MDSRank *get_mds() override {
    return rq->mds;
  }

  // 回调借用队列以归还探测名额。
  RecoveryQueue *rq;
  // 探测期间由恢复路径持有 inode 的授权引用。
  CInode *in;
};

// 初始化两条等待链，并让 Filer 使用本 rank 的对象访问器和完成线程。
RecoveryQueue::RecoveryQueue(MDSRank *mds_) :
  // 两个恢复节点是目录脏链节点的别名，取队首时靠实际成员偏移还原 inode。
  file_recover_queue(member_offset(CInode, item_dirty_dirfrag_dir)),
  file_recover_queue_front(member_offset(CInode, item_dirty_dirfrag_nest)),
  mds(mds_), filer(mds_->objecter, mds_->finisher)
{ }

/**
 * Progress the queue.  Call this after enqueuing something or on
 * completion of something.
 */
// 每次启动后重新检查在途表，跳过或合并的请求不占新名额。
void RecoveryQueue::advance()
{
  dout(10) << file_recover_queue_size << " queued, "
	   << file_recover_queue_front_size << " prioritized, "
	   << file_recovering.size() << " recovering" << dendl;

  // 并发上限按正在探测的 inode 数计算，零会暂停取队。
  while (file_recovering.size() < g_conf()->mds_max_file_recover) {
    // 只要优先链还有等待者，就先服务其队首。
    if (!file_recover_queue_front.empty()) {
      CInode *in = file_recover_queue_front.front();
      // 启动前摘链并减计数，后续请求才可再次排队。
      in->item_recover_queue_front.remove_myself();
      file_recover_queue_front_size--;
      // 启动时重新读取范围，排队以来授权可能已改变。
      _start(in);
    } else if (!file_recover_queue.empty()) {
      // 优先链为空才从普通队首取一个文件。
      CInode *in = file_recover_queue.front();
      // 摘除普通节点，保持链长与计数一致。
      in->item_recover_queue.remove_myself();
      file_recover_queue_size--;
      // 普通任务与优先任务共用同一在途表。
      _start(in);
    } else {
      // 两条链均空时即使仍有名额也结束调度。
      break;
    }
  }

  logger->set(l_mdc_num_recovering_processing, file_recovering.size());
  logger->set(l_mdc_num_recovering_enqueued, file_recover_queue_size + file_recover_queue_front_size);
  logger->set(l_mdc_num_recovering_prioritized, file_recover_queue_front_size);
}

// 对最新投影里的客户端可写范围决定是否需要探测。
void RecoveryQueue::_start(CInode *in)
{
  // 使用投影以包含尚未应用的范围调整。
  const auto& pi = in->get_projected_inode();

  // blech
  // 有范围却没有有效上界时告警，随后走跳过分支。
  if (pi->client_ranges.size() && !pi->get_max_size()) {
    mds->clog->warn() << "bad client_range " << pi->client_ranges
		      << " on ino " << pi->ino;
  }

  // 入队只检查等待链，因此同一 inode 可能已有在途探测。
  auto p = file_recovering.find(in);
  // 有客户端范围且字节上界非零才能反向查找文件末尾。
  if (pi->client_ranges.size() && pi->get_max_size()) {
    dout(10) << "starting " << pi->size << " " << pi->client_ranges
	     << " " << *in << dendl;
    // 首轮先占名额，并把重启标志初始化为假。
    if (p == file_recovering.end()) {
      file_recovering.insert(make_pair(in, false));

      // 输出缓冲随回调存活，布局由 Filer 在提交时复制。
      C_MDC_Recover *fin = new C_MDC_Recover(this, in);
      auto layout = pi->layout;
      // 对 in->last 指定的版本从授权上界向前探测，零为默认请求标志。
      filer.probe(in->ino(), &layout, in->last,
		  pi->get_max_size(), &fin->size, &fin->mtime, false,
		  0, fin);
    } else {
      // 已在探测时合并为一次重启请求，避免两轮结果并发写回。
      p->second = true;
      dout(10) << "already working on " << *in << ", set need_restart flag" << dendl;
    }
  } else {
    dout(10) << "skipping " << pi->size << " " << *in << dendl;
    // 无可探测范围且没有旧回调时才由本路径解锁。
    if (p == file_recovering.end()) {
      // 先撤销恢复标记，让文件锁重新判断可授予的权限。
      in->state_clear(CInode::STATE_RECOVERING);
      mds->locker->eval(in, CEPH_LOCK_IFILE);
      // 锁状态已重评，释放首次入队取得的授权引用。
      in->auth_unpin(this);
    }
  }
}

// 当文件锁等待恢复时提升排队顺序。
void RecoveryQueue::prioritize(CInode *in)
{
  // 已发出的探测无法通过移动等待节点加速。
  if (file_recovering.count(in)) {
    dout(10) << "already working on " << *in << dendl;
    return;
  }

  // 已提升的节点保留原位置，重复催促不重复计数。
  if (!in->item_recover_queue_front.is_on_list()) {
    dout(20) << *in << dendl;

    // 尚未提升且未在途的文件必须还在普通链。
    ceph_assert(in->item_recover_queue.is_on_list());
    // 从普通链摘除后再用另一内嵌节点挂入优先链尾。
    in->item_recover_queue.remove_myself();
    file_recover_queue_size--;

    file_recover_queue_front.push_back(&in->item_recover_queue_front);

    // 提升仅改变两条链各自的长度。
    file_recover_queue_front_size++;
    logger->set(l_mdc_num_recovering_prioritized, file_recover_queue_front_size);
    return;
  }

  dout(10) << "not queued " << *in << dendl;
}

// 单独判断等待状态，在途探测本身不算排队。
static bool _is_in_any_recover_queue(CInode *in)
{
  return in->item_recover_queue.is_on_list() ||
	 in->item_recover_queue_front.is_on_list();
}

/**
 * Given an authoritative inode which is in the cache,
 * enqueue it for recovery.
 */
// 把待恢复标记转为恢复中状态，允许探测期间追加一次等待。
void RecoveryQueue::enqueue(CInode *in)
{
  dout(15) << "RecoveryQueue::enqueue " << *in << dendl;
  // 队列使用前必须安装计数器且由权威方负责恢复。
  ceph_assert(logger);  // Caller should have done set_logger before using me
  ceph_assert(in->is_auth());

  // 消费本次恢复请求，后续重复入队可复用已有授权引用。
  in->state_clear(CInode::STATE_NEEDSRECOVER);
  // 仅首次进入恢复状态时固定 inode，阻止恢复期间迁出。
  if (!in->state_test(CInode::STATE_RECOVERING)) {
    in->state_set(CInode::STATE_RECOVERING);
    in->auth_pin(this);
    logger->inc(l_mdc_recovery_started);
  }

  // 两条等待链都未挂接时才排入普通队尾。
  if (!_is_in_any_recover_queue(in)) {
    file_recover_queue.push_back(&in->item_recover_queue);
    // 在途表独立计数，这里只增加排队数。
    file_recover_queue_size++;
    logger->set(l_mdc_num_recovering_enqueued, file_recover_queue_size + file_recover_queue_front_size);
  }
}


/**
 * Call back on completion of Filer probe on an inode.
 */
// 探测结束后先归还名额，再决定重探还是采用结果。
void RecoveryQueue::_recovered(CInode *in, int r, uint64_t size, utime_t mtime)
{
  dout(10) << "_recovered r=" << r << " size=" << size << " mtime=" << mtime
	   << " for " << *in << dendl;

  // 读取失败时不能用可能不完整的文件大小更新元数据。
  if (r != 0) {
    dout(0) << "recovery error! " << r << dendl;
    // 被列入阻止名单时请求重启，基类正常完成入口也会拦截此错误。
    if (r == -EBLOCKLISTED) {
      mds->respawn();
      return;
    } else {
      // Something wrong on the OSD side trying to recover the size
      // of this inode.  In principle we could record this as a piece
      // of per-inode damage, but it's actually more likely that
      // this indicates something wrong with the MDS (like maybe
      // it has the wrong auth caps?)
      mds->clog->error() << " OSD read error while recovering size"
          " for inode " << in->ino();
      // 其他到达此处的读错上报 rank 损坏。
      mds->damaged();
    }
  }

  // 每个完成回调必须对应未收尾的在途记录。
  auto p = file_recovering.find(in);
  ceph_assert(p != file_recovering.end());
  // 删除记录前保存重启要求，让下一轮可重新登记。
  bool restart = p->second;
  file_recovering.erase(p);

  logger->set(l_mdc_num_recovering_processing, file_recovering.size());
  logger->inc(l_mdc_recovery_completed);
  // 在分流前清除本轮恢复标记，重启分支直接调用 _start。
  in->state_clear(CInode::STATE_RECOVERING);

  // 有重启要求时舍弃旧结果，并合并期间新增的等待节点。
  if (restart) {
    // 如又排入普通链，立即重探前先扣掉该等待项。
    if (in->item_recover_queue.is_on_list()) {
      in->item_recover_queue.remove_myself();
      file_recover_queue_size--;
    }
    // 优先链也要检查，避免同一任务稍后再次启动。
    if (in->item_recover_queue_front.is_on_list()) {
      in->item_recover_queue_front.remove_myself();
      file_recover_queue_front_size--;
    }
    logger->set(l_mdc_num_recovering_enqueued, file_recover_queue_size + file_recover_queue_front_size);
    logger->set(l_mdc_num_recovering_prioritized, file_recover_queue_front_size);
    // 复用原有授权引用，按当前投影重新决定是否探测。
    _start(in);
  } else if (!_is_in_any_recover_queue(in)) {
    // 只有两条等待链都没有后续请求时才采纳本轮结果，否则由下一轮接管。
    // journal
    // 让 Locker 强制走写锁更新路径，探测长度为零时不据此缩短文件。
    mds->locker->check_inode_max_size(in, true, 0,  size, mtime);
    // 若需记日志，Locker 已另取引用，此处重评文件锁后可释放恢复引用。
    mds->locker->eval(in, CEPH_LOCK_IFILE);
    in->auth_unpin(this);
  }

  // 用释放出的容量继续调度，包括探测期间新排入的请求。
  advance();
}

