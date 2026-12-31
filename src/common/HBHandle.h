// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

// 让任务经抽象句柄调整工作线程的心跳期限，无需直接操作心跳表。
class HBHandle {
public:
  // 任务取得进展时请求刷新期限，线程池实现会跳过过于频繁的刷新。
  virtual void reset_tp_timeout() = 0;
  // 暂时清除当前心跳期限，恢复监控时需再次设置超时。
  virtual void suspend_tp_timeout() = 0;
  // 允许通过接口销毁具体句柄，心跳登记的清理由实现方管理。
  virtual ~HBHandle() {}
};
