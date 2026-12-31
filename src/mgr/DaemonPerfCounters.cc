// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "DaemonPerfCounters.h"
#include "PerfCounterInstance.h"
#include "MgrSession.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "messages/MMgrReport.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

// 为当前守护进程借用跨实例共享的计数器类型表。
DaemonPerfCounters::DaemonPerfCounters(PerfCounterTypes &types_)
  : types(types_)
{}

// 成员析构释放本地样本，不负责销毁引用的类型表。
DaemonPerfCounters::~DaemonPerfCounters() noexcept = default;

// DaemonServer 持有对应守护进程的锁，将本次报告并入其样本历史。
void DaemonPerfCounters::update(const MMgrReport& report)
{
  dout(20) << "loading " << report.declare_types.size() << " new types, "
	   << report.undeclare_types.size() << " old types, had "
	   << types.size() << " types, got "
           << report.packed.length() << " bytes of data" << dendl;

  // Retrieve session state
  // 保留连接私有对象的引用，使解包期间使用的会话指针有效。
  auto priv = report.get_connection()->get_priv();
  // 同名守护进程可有多个连接，解码必须使用发送该消息的会话。
  auto session = static_cast<MgrSession*>(priv.get());

  // Load any newly declared types
  // 在读取数值前合入新声明，本包已经包含这些路径的样本。
  for (const auto &t : report.declare_types) {
    // 插入共享类型表时保留已存在的定义，后续按该定义决定读取宽度。
    types.insert(std::make_pair(t.path, t));
    // 将路径加入当前连接的有序集合，以便和发送端按路径遍历的顺序一致。
    session->declared_types.insert(t.path);
  }
  // Remove any old types
  // 本包已不含撤销路径的数值，解包前必须将它们移出遍历范围。
  for (const auto &t : report.undeclare_types) {
    // 只撤销当前连接的声明，共享类型和已缓存的样本仍保留。
    session->declared_types.erase(t);
  }

  // 同一报告中的样本统一使用管理端接收处理时的时间戳。
  const auto now = ceph_clock_now();

  // Parse packed data according to declared set of types
  // 紧凑载荷中各样本不带路径，后续按声明集合顺序推进游标。
  auto p = report.packed.cbegin();
  // 读取版本和长度边界，解码失败时本函数不回滚已变更的声明。
  DECODE_START(1, p);
  // 遍历更新后的全部声明，包括前几轮已声明且仍在发送的路径。
  for (const auto &t_path : session->declared_types) {
    // 每个有效声明都应有类型定义，缺失时查找会抛出异常。
    const auto &t = types.at(t_path);
    // 实例属于守护进程，不能由连接仍有声明推断样本仍在。
    auto instances_it = instances.find(t_path);
    // Always check the instance exists, as we don't prevent yet
    // multiple sessions from daemons with the same name, and one
    // session clearing stats created by another on open.
    // 首次上报或另一连接清空历史后，按类型重建对应的环形缓冲区。
    if (instances_it == instances.end()) {
      // 普通值和长期平均值使用不同的样本结构，各保留最近二十个点。
      instances_it = instances.insert({t_path, t.type}).first;
    }
    uint64_t val = 0;
    uint64_t avgcount = 0;
    uint64_t avgcount2 = 0;

    // 先取每条记录共有的原始值，长期平均类型在这里传递累计和。
    decode(val, p);
    // 只有长期平均类型还带两个计数，读错分支会使后续路径错位。
    if (t.type & PERFCOUNTER_LONGRUNAVG) {
      // 第一个计数与累计和一起保存，供读取方计算平均值。
      decode(avgcount, p);
      // 第二个计数不进入样本，仍须消费以对齐下一条记录。
      decode(avgcount2, p);
      // 直接追加累计和与计数，不在接收时做除法。
      instances_it->second.push_avg(now, val, avgcount);
    } else {
      // 普通计数器只追加时间戳与原始值。
      instances_it->second.push(now, val);
    }
  }
  // 结束当前编码区段，已逐条写入的样本不依赖额外的提交步骤。
  DECODE_FINISH(p);
}

// 已有守护进程重新打开会话时，丢弃此前的样本历史。
void DaemonPerfCounters::clear()
{
  // 仅销毁本地实例，其他连接仍可按自己的声明重新建实例。
  instances.clear();
}
