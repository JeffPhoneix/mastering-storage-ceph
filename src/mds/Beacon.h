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

#ifndef BEACON_STATE_H
#define BEACON_STATE_H

#include <map>
#include <mutex>
#include <string>
#include <string_view>
#include <thread>

#include "include/common_fwd.h" // for CephContext
#include "mds/MDSMap.h" // for MDSMap::DaemonState
#include "msg/Dispatcher.h"
#include "messages/MMDSBeacon.h" // for struct MDSHealth

class Connection;
class Message;
class MonClient;
class MDSRank;
class MMDSBeacon;

/**
 * One of these per MDS.  Handle beacon logic in this separate class so
 * that a busy MDS holding its own lock does not hold up sending beacon
 * messages to the mon and cause false lagginess.
 *
 * So that we can continue to operate while the MDS is holding its own lock,
 * we keep copies of the data needed to generate beacon messages.  The MDS is
 * responsible for calling Beacon::notify_* when things change.
 */
// 每个守护进程独立收发信标，发送线程只读取本对象保存的副本。
class Beacon : public Dispatcher
{
public:
  // 用单调时钟计算间隔，避免系统时间校准影响超时。
  using clock = ceph::coarse_mono_clock;
  // 发送和确认进度采用同一时钟域的时间点。
  using time = ceph::coarse_mono_time;
  // 发送后等待超时或限时等待耗尽时置位。
  bool missed_beacon_ack_dump = false;
  // 内部心跳异常导致跳过发送时置位。
  bool missed_internal_heartbeat_dump = false;

  // 借用监视器客户端，复制守护进程名。
  Beacon(CephContext *cct, MonClient *monc, std::string_view name);
  // 析构前收回发送线程。
  ~Beacon() override;

  // 记录初始地图版本并启动周期发送。
  void init(const MDSMap &mdsmap);
  // 首次请求停止的调用者负责等线程退出。
  void shutdown();

  // 消费信标消息，仅接受来自监视器的确认。
  Dispatcher::dispatch_result_t ms_dispatch2(const ref_t<Message> &m) override;
  // 建连本身不推进确认进度。
  void ms_handle_connect(Connection *c) override {}
  // 连接重置留给其他分发器。
  bool ms_handle_reset(Connection *c) override {return false;}
  // 对端重置时保留在途序号。
  void ms_handle_remote_reset(Connection *c) override {}
  // 拒绝连接不由此分发器接管。
  bool ms_handle_refused(Connection *c) override {return false;}

  // 仅推进下次上报的地图版本。
  void notify_mdsmap(const MDSMap &mdsmap);
  // 调用者须持有非空目标的主锁，返回后只保留指标副本。
  void notify_health(const MDSRank *mds);

  // 按回包序号累计清除发送记录。
  void handle_mds_beacon(const cref_t<MMDSBeacon> &m);
  // 立即尝试发送，无需等待回包。
  void send();

  // 同时更新期望状态及其依据的地图版本。
  void set_want_state(const MDSMap &mdsmap, MDSMap::DaemonState newstate);
  // 读取本机请求的状态，实际分配结果由地图给出。
  MDSMap::DaemonState get_want_state() const;

  /**
   * Send a beacon, and block until the ack is received from the mon
   * or `duration` seconds pass, whichever happens sooner.  Useful
   * for emitting a last message on shutdown.
   */
  // 以秒为限等待目标序号被确认覆盖，超时也不撤销消息。
  void send_and_wait(const double duration);

  // 根据最近获确认信标的发送时间检查通信是否滞后。
  bool is_laggy();
  // 返回上次解除滞后以来的秒数，首次解除前基准为时钟零点。
  double last_cleared_laggy() const {
    // 与回包线程互斥读取解除时间。
    std::unique_lock lock(mutex);
    return std::chrono::duration<double>(clock::now()-last_laggy).count();
  }

private:
  // 已持信标锁的调用者直接更新版本，避免重入。
  void _notify_mdsmap(const MDSMap &mdsmap);
  // 持锁发送，内部心跳异常时返回假且不分配序号。
  bool _send();

  // 串行化发送、回包和主线程对状态副本的更新。
  mutable std::mutex mutex;
  // 周期线程捕获本对象，销毁前必须退出。
  std::thread sender;
  // 回包和停机共用唤醒通道，等待者分别复查条件。
  std::condition_variable cvar;
  // 最近一次发送的起点，供周期线程扣除已过时间。
  time last_send = clock::zero();
  // 间隔以秒计，构造时由配置覆盖。
  double beacon_interval = 5.0;
  // 停机后保持为真，初始化不会重置。
  bool finished = false;
  // 外部持有的客户端提供身份和发往监视器的通道。
  MonClient*    monc;

  // Items we duplicate from the MDS to have access under our own lock
  // 保存名称副本，脱离构造参数视图的生命周期。
  std::string name;
  // 最近处理的 MDSMap 版本，零表示尚未获图。
  version_t epoch = 0;
  // 随信标声明本进程支持的兼容特性。
  CompatSet compat;
  // 从注册状态开始，由守护进程或所持 rank 的状态机更新。
  MDSMap::DaemonState want_state = MDSMap::STATE_BOOT;

  // Internal beacon state
  // 通过内部心跳检查后递增，零表示尚未发送。
  version_t last_seq = 0; // last seq sent to monitor
  // 序号映射到发送时间，首项是最早未清除的记录。
  std::map<version_t,time>  seq_stamp;    // seq # -> time sent
  // 记录获确认消息的发送时刻，迟到回包不会刷新到接收时刻。
  time last_acked_stamp = clock::zero();  // last time we sent a beacon that got acked
  // 超过宽限期后置位，由往返足够快的回包解除。
  bool laggy = false;
  // 上层以解除时刻计算恢复后的间隔。
  time last_laggy = clock::zero();

  // Health status to be copied into each beacon message
  // 主线程重建指标，下次刷新前可随多封信标发送。
  MDSHealth health;
};

#endif // BEACON_STATE_H
