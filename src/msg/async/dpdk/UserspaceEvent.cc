// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "UserspaceEvent.h"

#include "common/dout.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_dpdk
#undef dout_prefix
#define dout_prefix *_dout << "dpdk "

// 为监听端或连接申请事件编号，零号留空。
int UserspaceEventManager::get_eventfd()
{
  int fd;
  // 先用已关闭的中间槽，避免编号表持续增长。
  if (!unused_fds.empty()) {
    fd = unused_fds.front();
    unused_fds.pop_front();
  } else {
    // 新上界也要能直接作为数组下标。
    fd = ++max_fd;
    fds.resize(fd + 1);
  }

  std::optional<UserspaceFDImpl> &impl = fds[fd];
  // 只在空槽重建状态，清除上一任的订阅和就绪位。
  ceph_assert(!impl);
  impl.emplace();
  ldout(cct, 20) << __func__ << " fd=" << fd << dendl;
  return fd;
}

// 合并同一编号的多次通知，回调留给事件中心执行。
int UserspaceEventManager::notify(int fd, int mask)
{
  ldout(cct, 20) << __func__ << " fd=" << fd << " mask=" << mask << dendl;
  // 编号超出本驱动的表时拒绝通知。
  if ((size_t)fd >= fds.size())
    return -ENOENT;

  std::optional<UserspaceFDImpl> &impl = fds[fd];
  // 已关闭但尚未复用的槽不能再激活。
  if (!impl)
    return -ENOENT;

  ldout(cct, 20) << __func__ << " activing=" << int(impl->activating_mask)
                 << " listening=" << int(impl->listening_mask)
                 << " waiting_idx=" << int(impl->waiting_idx) << dendl;

  // 先记下全部方向，即使这次没有对应订阅。
  impl->activating_mask |= mask;
  // 已排队时由 poll 读取合并结果，避免重复交付编号。
  if (impl->waiting_idx)
    return 0;

  // 本次通知命中订阅才需要新占一个待交付位置。
  if (impl->listening_mask & mask) {
    // 检查使用旧尾标，若它已是最后一个有效下标，递增后写入的位置就超出数组。
    if (waiting_fds.size() <= max_wait_idx)
      waiting_fds.resize(waiting_fds.size()*2);
    // 先递增以避开保留槽，再写入正向和反向映射。
    impl->waiting_idx = ++max_wait_idx;
    waiting_fds[max_wait_idx] = fd;
  }

  ldout(cct, 20) << __func__ << " activing=" << int(impl->activating_mask)
                 << " listening=" << int(impl->listening_mask)
                 << " waiting_idx=" << int(impl->waiting_idx) << " done " << dendl;
  return 0;
}

// 关闭只影响用户态事件表，TCP 状态由连接另行收尾。
void UserspaceEventManager::close(int fd)
{
  ldout(cct, 20) << __func__ << " fd=" << fd << dendl;
  // 忽略范围外的关闭请求。
  if ((size_t)fd >= fds.size())
    return ;

  std::optional<UserspaceFDImpl> &impl = fds[fd];
  // 空槽无需重复加入回收表。
  if (!impl)
    return ;

  // 释放最高编号可回退上界，其余编号进入复用队列。
  if (fd == max_fd)
    --max_fd;
  else
    unused_fds.push_back(fd);

  // 有激活位但从未订阅时，反向索引仍指向保留槽。
  if (impl->activating_mask) {
    // 若正好撤销末项，下次轮询可少扫一格。
    if (waiting_fds[max_wait_idx] == fd) {
      ceph_assert(impl->waiting_idx == max_wait_idx);
      --max_wait_idx;
    }
    // 按反向索引撤销旧通知，依赖该编号仍在记录的位置。
    waiting_fds[impl->waiting_idx] = -1;
  }
  // 销毁该槽的订阅状态。
  impl.reset();
}

// 非阻塞扫描已就绪的描述符，当前实现不使用超时参数。
int UserspaceEventManager::poll(int *events, int *masks, int num_events, struct timeval *tp)
{
  int fd;
  uint32_t i = 0;
  int count = 0;
  // 输出容量必须非零，驱动每次传入 512。
  ceph_assert(num_events);
  // leave zero slot for waiting_fds
  // 扫描位置包含孔洞，实际输出数只计算有效项。
  while (i < max_wait_idx) {
    fd = waiting_fds[++i];
    // 取消订阅和关闭留下的空位不占输出名额。
    if (fd == -1)
      continue;

    // 同一下标的编号和掩码共同构成一个事件。
    events[count] = fd;
    std::optional<UserspaceFDImpl> &impl = fds[fd];
    ceph_assert(impl);
    // 交付时重新取交集，排队后订阅可能已经改变。
    masks[count] = impl->listening_mask & impl->activating_mask;
    ceph_assert(masks[count]);
    ldout(cct, 20) << __func__ << " fd=" << fd << " mask=" << masks[count] << dendl;
    // 只消费本次交付的位，未订阅方向仍可在以后触发。
    impl->activating_mask &= (~masks[count]);
    // 清掉排队标志，下一次通知才能重新入队。
    impl->waiting_idx = 0;
    // 输出数组已满时保留尚未扫描的后缀。
    if (++count >= num_events)
      break;
  }
  // 若前 513 槽均有效，交付 512 项后第 513 项移到首槽，撤销时用的 waiting_idx 仍为 513。
  if (i < max_wait_idx) {
    memmove(&waiting_fds[1], &waiting_fds[i+1], sizeof(int)*(max_wait_idx-i));
  }
  // 按扫过的槽数缩短队列，返回值则按实际事件数计算。
  max_wait_idx -= i;
  return count;
}
