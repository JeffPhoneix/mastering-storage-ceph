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

//class C_MDC_Recover;
//
#ifndef RECOVERY_QUEUE_H
#define RECOVERY_QUEUE_H

#include "include/common_fwd.h"
#include "include/elist.h"
#include "osdc/Filer.h"

#include <cstddef>
#include <map>

class CInode;
class MDSRank;

// 在 MDS 主锁下调度文件大小恢复，待探测和在途状态分开管理。
class RecoveryQueue {
public:
  // 借用所属 rank 的对象访问和回调设施。
  explicit RecoveryQueue(MDSRank *mds_);

  // 登记权威 inode 并持有授权引用，实际启动由 advance 驱动。
  void enqueue(CInode *in);
  // 优先填充被锁请求催促的任务，直到并发名额用尽。
  void advance();
  // 将普通等待项移到优先队列，已在探测的文件保持原状。
  void prioritize(CInode *in);   ///< do this inode now/soon

  // 首次入队前由 MDCache 安装计数器。
  void set_logger(PerfCounters *p) {logger=p;}

private:
  // 允许探测回调把对象层结果送入私有收尾路径。
  friend class C_MDC_Recover;

  // 重新检查授权范围，决定发起探测、请求重启或直接收尾。
  void _start(CInode *in);  ///< start recovering this file
  // 只在无需再探测时把本轮大小和修改时间交给 Locker。
  void _recovered(CInode *in, int r, uint64_t size, utime_t mtime);

  // 普通等待链长度，以 inode 数计，不含已摘下的任务。
  size_t file_recover_queue_size = 0;
  // 优先等待链长度，提升和出队时与普通计数分别维护。
  size_t file_recover_queue_front_size = 0;

  // 通过 inode 内嵌节点串起尚未提权的恢复请求。
  elist<CInode*> file_recover_queue;   ///< the queue
  // 被文件锁等待者催促的 inode 在此按入队次序调度。
  elist<CInode*> file_recover_queue_front;  ///< elevated priority items
  // 每个在途 inode 只占一个名额，值为真表示完成后需重探。
  std::map<CInode*, bool> file_recovering; // inode -> need_restart

  // 回调经所属 rank 取得主锁并调用锁管理器。
  MDSRank *mds;
  // 由缓存拥有，队列只借用并更新恢复指标。
  PerfCounters *logger = nullptr;
  // 按文件布局反向探测对象，恢复逻辑文件末尾和修改时间。
  Filer filer;
};

#endif // RECOVERY_QUEUE_H
