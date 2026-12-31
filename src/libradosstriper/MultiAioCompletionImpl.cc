// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Sebastien Ponce <sebastien.ponce@cern.ch>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/dout.h"

#include "libradosstriper/MultiAioCompletionImpl.h"

// 汇总一个底层对象的完成结果，最后一个返回者可能直接执行整批回调。
void libradosstriper::MultiAioCompletionImpl::complete_request(ssize_t r)
{
  // 与登记线程共用这把锁，避免在增加下一项时误判整批结束。
  lock.lock();
  // 一旦任一路记下错误，后续返回只消减计数，保留最先记下的错误。
  if (rval >= 0) {
    // 已存在按无贡献处理，其余负值取代此前累计的字节数。
    if (r < 0 && r != -EEXIST)
      rval = r;
    // 只有正数贡献读长度，成功写入返回的零不改变总数。
    else if (r > 0)
      rval += r;
  }
  // 每次通知都应对应一次登记，这里只检查总数，不按对象去重。
  ceph_assert(pending_complete);
  int count = --pending_complete;
  // 登记期间短暂归零也要等提交方确认没有后续对象。
  if (!count && !building) {
    // 持锁调用整批完成函数，返回后才清掉回调指针。
    complete();
  }
  // 归还本次完成占用的引用并解锁，此后对象可能已销毁。
  put_unlock();
}

// 消减一份安全通知，和完成路径共用错误码但不重复累加读长度。
void libradosstriper::MultiAioCompletionImpl::safe_request(ssize_t r)
{
  // 在同一临界区内合并结果并判断是否轮到本次通知收尾。
  lock.lock();
  // 已有负值时保持原错误，即使本次也失败。
  if (rval >= 0) {
    // 忽略已存在和非负结果，避免同一子读的字节数算两遍。
    if (r < 0 && r != -EEXIST)
      rval = r;
  }
  // 只登记完成通知的请求不能进入这条路径。
  ceph_assert(pending_safe);
  int count = --pending_safe;
  // 若仍在登记，由结束登记的一方补发安全通知。
  if (!count && !building) {
    // 安全计数独立判断，不在这里等待解锁请求。
    safe();
  }
  // 释放安全通知单独持有的引用，同时退出临界区。
  put_unlock();
}

// 提交方只结束一次登记，空批次和提前返回的子请求都在这里检查。
void libradosstriper::MultiAioCompletionImpl::finish_adding_requests()
{
  // 和两种返回路径互斥，确保各自只有一方负责触发回调。
  std::scoped_lock l{lock};
  // 重复结束登记会破坏一次性通知约定。
  ceph_assert(building);
  // 先关闭登记，尚未返回的最后一项才可以自行通知。
  building = false;
  // 没有待完成项时当场回调，例如零长度写不会提交任何数据对象。
  if (!pending_complete)
    complete();
  // 单独检查安全计数，只有完成项的查询也会走到这里。
  if (!pending_safe)
    safe();
}
