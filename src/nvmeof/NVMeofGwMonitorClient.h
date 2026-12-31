// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023,2024 IBM, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */


// NVMeofGwMonitorClient 把网关快照经 MonClient 上报，再把收到的网关映射转换为组号和 ANA 请求。
// 构造函数借用 orig_argc、orig_argv 供 init 解析，默认析构函数不主动调用 shutdown。
// name 在由 pool 和 group 确定的组内定位本网关，group 允许为空。
// gateway_address 用于查询子系统和更新 ANA，monitor_address 指向接收组号的 MonitorGroup 服务。
// init_gw_ssl_opts 把 server_cert、client_key、client_cert 指向的文件内容存入 gw_ssl_opts。
// gw_creds 按路径是否全空为两种服务选择明文或 TLS 通道凭据。
// osdmap_epoch 保存已成功下发的优化路径所引用的最高非零封禁版本，gwmap_epoch 记录最近收到的消息版本。
// last_map_time 供 disconnect_panic 计算收图间隔，start_time 供 connect_panic 计算首次设置组号的等待时间。
// reset_timestamp 是容忍错误单播的计时起点，收到新图不会重置它。
// first_beacon 让首次发送保持创建态，之后 send_beacon 依赖 gw_in_map 决定能否按查询结果报告可用性。
// set_group_id 表示组服务调用已成功，早于本次映射的 ANA 更新完成。
// beacon_sequence 是下一次发送的序号，prev_beacon_subsystems 保存上次交给 MonClient 的完整快照。
// cluster_beacon_diff_included 把监视器发布的差异编码能力传给定时线程。
// poolctx 为 monc 和 objecter 提供异步执行线程，两者共用 client_messenger 收发各自的消息。
// map 按池和组再按网关名保存已处理状态，lock 串行化初始化、消息分发和关闭。
// timer 持有 beacon_lock 执行 tick，映射线程也需此锁一起修正序号和差异基线。
// schedule_next_tick 从 next_tick_time 推算下一次触发时刻，tick 在本轮发送结束后续排下一轮。
// send_config_beacon 在本模块仅有声明，定时发送实际调用 send_beacon。
// init 成功只表示启动并排好首轮事件，main 等待通信结束，shutdown 按依赖顺序停止后台组件。
// ms_dispatch2 将网关映射交给 handle_nvmeof_gw_map，其他消息允许后续分发器继续检查。
// ms_handle_reset 和 ms_handle_refused 返回假，ms_handle_remote_reset 也不在此触发重连。
// get_tracked_keys 返回空列表，handle_conf_change 不更新本地状态。
#ifndef NVMEOFGWMONITORCLIENT_H_
#define NVMEOFGWMONITORCLIENT_H_

#include "auth/Auth.h"
#include "common/async/context_pool.h"
#include "common/Finisher.h"
#include "common/Timer.h"
#include "common/LogClient.h"
#include "common/ceph_time.h"

#include "mon/MonClient.h"
#include "osdc/Objecter.h"
#include "messages/MNVMeofGwMap.h"

#include <grpcpp/grpcpp.h>
#include <grpcpp/security/credentials.h>

#include <atomic>

class NVMeofGwMonitorClient: public Dispatcher,
		   public md_config_obs_t {
private:
  std::string name;
  std::string pool;
  std::string group;
  std::string gateway_address;
  std::string monitor_address;
  std::string server_cert;
  std::string client_key;
  std::string client_cert;
  grpc::SslCredentialsOptions
              gw_ssl_opts;  // gateway grpc ssl options
  // shared with the timer thread (send_beacon/disconnect_panic); atomic so the
  // two threads need no common lock and `map` stays private to the dispatch thread
  std::atomic<epoch_t> osdmap_epoch; // last awaited osdmap_epoch
  std::atomic<epoch_t> gwmap_epoch;  // last received gw map epoch
  std::atomic<std::chrono::time_point<std::chrono::steady_clock>>
              last_map_time; // used to panic on disconnect
  std::chrono::time_point<std::chrono::steady_clock>
                reset_timestamp; // used to bypass some validations
  std::chrono::time_point<std::chrono::steady_clock>
                start_time; // used to panic on connect

  bool first_beacon = true;
  // written by the dispatch thread, read by the timer thread (connect_panic)
  std::atomic<bool> set_group_id = false;
  // published by the dispatch thread once this gateway appears in the gw map,
  // read by the timer thread (send_beacon) instead of reading `map` directly
  std::atomic<bool> gw_in_map = false;
  uint64_t beacon_sequence = 0;
  BeaconSubsystems prev_beacon_subsystems;
  // written by the dispatch thread, read by the timer thread (send_beacon);
  // tracks cluster features for beacon encoding
  std::atomic<bool> cluster_beacon_diff_included = false;
  // init gw ssl opts
  void init_gw_ssl_opts();

  // returns gateway grpc credentials
  std::shared_ptr<grpc::ChannelCredentials> gw_creds();

protected:
  ceph::async::io_context_pool poolctx;
  MonClient monc;
  std::unique_ptr<Messenger> client_messenger;
  Objecter objecter;
  std::map<NvmeGroupKey, NvmeGwMonClientStates> map;
  ceph::mutex lock = ceph::make_mutex("NVMeofGw::lock");
  // allow beacons to be sent independently of handle_nvmeof_gw_map
  ceph::mutex beacon_lock = ceph::make_mutex("NVMeofGw::beacon_lock");
  SafeTimer timer;

  // Timer state for exact frequency timing
  ceph::mono_clock::time_point next_tick_time;

  int orig_argc;
  const char **orig_argv;

  void send_config_beacon(); 
  void send_beacon();

  // Timer management for exact frequency
  void schedule_next_tick();
  void log_tick_execution_duration(const ceph::mono_clock::time_point& start_time);
 
public:
  NVMeofGwMonitorClient(int argc, const char **argv);
  ~NVMeofGwMonitorClient() override;

  // Dispatcher interface
  Dispatcher::dispatch_result_t ms_dispatch2(const ceph::ref_t<Message>& m) override;
  bool ms_handle_reset(Connection *con) override { return false; }
  void ms_handle_remote_reset(Connection *con) override {}
  bool ms_handle_refused(Connection *con) override { return false; };

  // config observer bits
  std::vector<std::string> get_tracked_keys() const noexcept override {
    return {};
  }
  void handle_conf_change(const ConfigProxy& conf,
			  const std::set<std::string> &changed) override {};

  int init();
  void shutdown();
  int main(std::vector<const char *> args);
  void tick();
  void disconnect_panic();

  void handle_nvmeof_gw_map(ceph::ref_t<MNVMeofGwMap> m);

  void connect_panic();
};

#endif

