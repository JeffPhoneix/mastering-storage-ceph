// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2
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

#include <boost/algorithm/string/replace.hpp>
#include <fmt/format.h>

#include "common/errno.h"
#include "common/signal.h"
#include "common/ceph_argparse.h"
#include "include/compat.h"

#include "include/client_t.h"
#include "include/stringify.h"
#include "include/types.h" // for client_t
#include "include/ceph_features.h"
#include "global/global_context.h"
#include "global/signal_handler.h"


#include "messages/MNVMeofGwBeacon.h"
#include "messages/MNVMeofGwMap.h"
#include "msg/Messenger.h"
#include "NVMeofGwMonitorClient.h"
#include "NVMeofGwClient.h"
#include "NVMeofGwMonitorGroupClient.h"
#include "nvmeof/NVMeofGwUtils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix *_dout << "nvmeofgw " << __PRETTY_FUNCTION__ << " "

// 先接好监视器、对象客户端和定时器的依赖，等 init 解析完网关身份再启动。
NVMeofGwMonitorClient::NVMeofGwMonitorClient(int argc, const char **argv) :
  Dispatcher(g_ceph_context),
  // 尚未收到网关映射或下发带封禁版本的优化状态，两种上报版本均从零开始。
  osdmap_epoch(0),
  gwmap_epoch(0),
  // 首张图到来前，断联检查也从构造时开始计时。
  last_map_time(std::chrono::steady_clock::now()),
  // 错误单播的宽限期独立计时，正常收图只更新 last_map_time。
  reset_timestamp(std::chrono::steady_clock::now()),
  // 固定首次连接的起点，后续收到空图不会延长设置组号的期限。
  start_time(last_map_time.load()),
  // 尚未获知集群能力时先使用完整信标。
  cluster_beacon_diff_included(false),
  poolctx(),
  // 让 MonClient 与 Objecter 共用同一异步执行环境。
  monc{g_ceph_context, poolctx},
  // 认证前先以未分配编号的客户端身份创建异步通信器。
  client_messenger(Messenger::create(g_ceph_context, "async", entity_name_t::CLIENT(-1), "client", getpid())),
  // Objecter 借用通信器和监视器客户端，独立跟踪 OSDMap。
  objecter{g_ceph_context, client_messenger.get(), &monc, poolctx},
  // 使用默认的持锁回调模式，让定时发送与序号纠偏互斥。
  timer(g_ceph_context, beacon_lock),
  // 保存入口参数供 init 再解析，参数字符串仍由外部持有。
  orig_argc(argc),
  orig_argv(argv)
{
}

// 析构只执行成员清理，显式停止后台组件的顺序在 shutdown 中定义。
NVMeofGwMonitorClient::~NVMeofGwMonitorClient() = default;

// 按原样读取 PEM 文本，打开失败时迭代器范围为空，此处不单独报错。
std::string read_file(const std::string& filename) {
    std::ifstream file(filename);
    std::string content((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    return content;
}

// 初始化时一次读入通道所需的信任根和客户端身份材料。
void NVMeofGwMonitorClient::init_gw_ssl_opts()
{
  // 三条路径都未配置时跳过文件读取，后续创建明文通道。
  if (server_cert.empty() && client_key.empty() && client_cert.empty())
    return;

  // load the certificates content
  // create SSL/TLS credentials
  // 用服务端证书文件提供验证对端所需的信任根。
  gw_ssl_opts.pem_root_certs = read_file(server_cert);
  // 私钥和证书链一起用作客户端身份，读取结果在后续建通道时复用。
  gw_ssl_opts.pem_private_key = read_file(client_key);
  gw_ssl_opts.pem_cert_chain = read_file(client_cert);
}

// 两个 gRPC 服务都按启动时指定的路径选择通道凭据。
std::shared_ptr<grpc::ChannelCredentials> NVMeofGwMonitorClient::gw_creds()
{
  // use insecure channel if no keys/certs defined
  // 只有路径全空才走明文，文件读取为空不会使已配置的 TLS 自动降级。
  if (server_cert.empty() && client_key.empty() && client_cert.empty())
    return grpc::InsecureChannelCredentials();
  else
    return grpc::SslCredentials(gw_ssl_opts);
}

// 解析网关参数并启动映射订阅和信标定时器，首张映射由消息分发路径接收。
int NVMeofGwMonitorClient::init()
{
  dout(10) << dendl;
  std::string val;
  // 从保存的原始参数构造可由解析器逐项移除的列表。
  auto args = argv_to_vec(orig_argc, orig_argv);

  // 匹配成功时解析器更新迭代器，未识别的选项由循环末尾推进。
  for (std::vector<const char*>::iterator i = args.begin(); i != args.end(); ) {
    // 双横线结束网关选项解析，后面的参数不再参与身份和凭据设置。
    if (ceph_argparse_double_dash(args, i)) {
      break;
    } else if (ceph_argparse_witharg(args, i, &val, "--gateway-name", (char*)NULL)) {
      // 网关名同时用于信标署名和组内查找。
      name = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--gateway-pool", (char*)NULL)) {
      // 池名与下面的组名组成网关映射的第一级键。
      pool = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--gateway-group", (char*)NULL)) {
      // 保留传入的组名，未指定时使用空字符串。
      group = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--gateway-address", (char*)NULL)) {
      // 查询子系统和写入 ANA 状态共用该服务地址。
      gateway_address = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--monitor-group-address", (char*)NULL)) {
      // 组号发送给独立的 MonitorGroup 服务，Ceph 监视器地址另由 MonMap 提供。
      monitor_address = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--server-cert", (char*)NULL)) {
      // 先保存信任根文件路径，等三项参数核对后再读取。
      server_cert = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--client-key", (char*)NULL)) {
      // 记录与客户端证书配对的私钥路径。
      client_key = val;
    } else if (ceph_argparse_witharg(args, i, &val, "--client-cert", (char*)NULL)) {
      // 记录向两种服务出示的客户端证书链路径。
      client_cert = val;
    } else {
      // 跳过不属于本客户端的参数，继续找后续网关选项。
      ++i;
    }
  }

  dout(10) << "gateway name: " << name <<
    " pool:" << pool <<
    " group:" << group <<
    " address: " << gateway_address << dendl;
  // 缺少网关名、池名或任一服务地址都会触发断言，组名不在必填项中。
  ceph_assert(name != "" && pool != "" && gateway_address != "" && monitor_address != "");

  // ensures that either all are empty or all are non-empty.
  // 断言只约束路径成套出现，不验证文件内容。
  ceph_assert((server_cert.empty() == client_key.empty()) && (client_key.empty() == client_cert.empty()));
  // 在线程开始创建通道前准备共享的 TLS 选项。
  init_gw_ssl_opts();

  // 启动异步信号处理后注册 SIGHUP，正常等待结束时由 main 注销。
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, sighup_handler);

  // 持锁完成启动，使 ms_dispatch2 在初始化退出后才能处理到达的网关映射。
  std::lock_guard l(lock);

  // Initialize Messenger
  // 把网关分发器放在尾部，让前面的分发器先认领各自的消息。
  client_messenger->add_dispatcher_tail(this);
  // 优先让 Objecter 接收 OSDMap 等对象客户端消息。
  client_messenger->add_dispatcher_head(&objecter);
  // 在监视器认证前启动消息收发。
  client_messenger->start();

  // 启动两个异步工作线程，供 MonClient 和 Objecter 使用。
  poolctx.start(2);

  // Initialize MonClient
  // 先取得用于建立会话的初始 MonMap，失败时还没有可用的监视器客户端。
  if (monc.build_initial_monmap() < 0) {
    // 停止已启动的通信器并等其退出，此分支统一返回负一。
    client_messenger->shutdown();
    client_messenger->wait();
    return -1;
  }

  // 登记从版本零开始的持续网关映射订阅，实际发送由 MonClient 的会话流程负责。
  monc.sub_want("NVMeofGw", 0, 0);
  // 认证时请求访问监视器和 OSD 所需的服务密钥。
  monc.set_want_keys(CEPH_ENTITY_TYPE_MON|CEPH_ENTITY_TYPE_OSD);
  // 把监视器会话接入已经启动的通信器。
  monc.set_messenger(client_messenger.get());

  // We must register our config callback before calling init(), so
  // that we see the initial configuration message
  monc.register_config_callback([](const std::string &k, const std::string &v){
      // leaving this for debugging purposes
      dout(10) << "nvmeof config_callback: " << k << " : " << v << dendl;
      return false;
    });
  monc.register_config_notify_callback([]() {
      dout(4) << "nvmeof monc config notify callback" << dendl;
    });
  dout(4) << "nvmeof Registered monc callback" << dendl;

  // 启动 MonClient 后才能通过它等待集群认证。
  int r = monc.init();
  // 初始化失败时先关闭 MonClient，再停止并等待通信器，保留原错误码。
  if (r < 0) {
    monc.shutdown();
    client_messenger->shutdown();
    client_messenger->wait();
    return r;
  }
  dout(10) << "nvmeof Registered monc callback" << dendl;

  // 等待监视器认证结果，成功后才使用分配的全局编号。
  r = monc.authenticate();
  // 认证失败沿用相同的关闭顺序，此时 Objecter 和信标定时器尚未启动。
  if (r < 0) {
    derr << "Authentication failed, did you specify an ID with a valid keyring?" << dendl;
    monc.shutdown();
    client_messenger->shutdown();
    client_messenger->wait();
    return r;
  }
  dout(10) << "monc.authentication done" << dendl;
  // 允许 MonClient 处理 MonMap 后继续向其他分发器传递该消息。
  monc.set_passthrough_monmap();

  // 取认证分配的全局编号，以 MGR 类型设置通信器的实体名。
  client_t whoami = monc.get_global_id();
  client_messenger->set_myname(entity_name_t::MGR(whoami.v));
  // 在初始化前把对象客户端的实例代号设为零。
  objecter.set_client_incarnation(0);
  // 先初始化 Objecter 的内部状态，再开启封禁事件跟踪。
  objecter.init();
  objecter.enable_blocklist_events();
  // 启动 Objecter 自身的映射请求流程，网关订阅仍由前面的 NVMeofGw 主题负责。
  objecter.start();
  // 启动定时线程，首次事件在下面持锁注册。
  timer.init();

  {
    // 按 lock 再到 beacon_lock 的顺序建立定时基准，与分发和关闭时的取锁顺序一致。
    std::lock_guard bl(beacon_lock);
    // Initialize timer state for exact frequency timing
    // 以初始化末尾为基准，首次触发时间还要加上一个周期。
    next_tick_time = ceph::mono_clock::now();
    // Start the timer after full initialization is complete
    // 把首轮发送交给定时线程，初始化返回时无需等待信标应答。
    schedule_next_tick();
  }

  dout(10) << "Complete." << dendl;
  return 0;
}

// 在指定快照中按组键和网关名查找，只有两级都命中才写入输出状态。
static bool get_gw_state(const char* desc, const std::map<NvmeGroupKey, NvmeGwMonClientStates>& m, const NvmeGroupKey& group_key, const NvmeGwId& gw_id, NvmeGwClientState& out)
{
  // 先限制到同一池和网关组，避免把其他组的同名网关当成本机。
  auto gw_group = m.find(group_key);
  // 缺少整个组时直接返回假，不向快照补入默认条目。
  if (gw_group == m.end()) {
    dout(10) << "can not find group (" << group_key.first << "," << group_key.second << ") "  << desc << " map: " << m << dendl;
    return false;
  }
  // 组存在仍需核对网关名，单播内容可能属于其他网关。
  auto gw_state = gw_group->second.find(gw_id);
  if (gw_state == gw_group->second.end()) {
    dout(10) << "can not find gw id: " << gw_id << " in " << desc << "group: " << gw_group->second  << dendl;
    return false;
  }
  // 复制命中状态供后续比较，调用方可以独立替换本地快照。
  out = gw_state->second;
  return true;
}

// 定时线程采集网关快照，按监视器公布的能力选择完整上报或差异上报。
void NVMeofGwMonitorClient::send_beacon()
{
  // 整轮持锁，避免分发线程在计算差异与更新发送基线之间重置序号。
  ceph_assert(ceph_mutex_is_locked_by_me(beacon_lock));
  // 首轮或本网关尚未进入本地映射时，都以创建态向监视器报到。
  gw_availability_t gw_availability = gw_availability_t::GW_CREATED;
  // 每轮从空快照开始，查询失败时也会用这份空列表参与比较。
  BeaconSubsystems current_subsystems;
  // 按启动参数为本轮网关查询创建通道和存根。
  NVMeofGwClient gw_client(
     grpc::CreateChannel(gateway_address, gw_creds()));
  subsystems_info gw_subsystems;
  // 同步等待网关返回，RPC 结果还决定已入图网关上报的可用性。
  bool ok = gw_client.get_subsystems(gw_subsystems);
  // 只有查询成功才使用响应内容，失败不会沿用上一轮快照。
  if (ok) {
    // 按返回顺序为每个子系统构造一条信标记录。
    for (int i = 0; i < gw_subsystems.subsystems_size(); i++) {
      const subsystem& sub = gw_subsystems.subsystems(i);
      BeaconSubsystem bsub;
      // 后续差异比较使用 NQN 匹配同一个子系统。
      bsub.nqn = sub.nqn();
      // 依次保留每个命名空间的 ANA 组号和 nonce，两者均参与变化判断。
      for (int j = 0; j < sub.namespaces_size(); j++) {
        const auto& ns = sub.namespaces(j);
        BeaconNamespace bns = {ns.anagrpid(), ns.nonce()};
        bsub.namespaces.push_back(bns);
      }
      // 逐个复制监听地址的地址族、传输地址和服务标识，列表顺序也影响比较。
      for (int k = 0; k < sub.listen_addresses_size(); k++) {
        const auto& ls = sub.listen_addresses(k);
        BeaconListener bls = { ls.adrfam(), ls.traddr(), ls.trsvcid() };
        bsub.listeners.push_back(bls);
      }
      // 完成一个子系统的两类列表后再加入本轮快照。
      current_subsystems.push_back(bsub);
    }
  }

  // Determine change descriptors by comparing with previous beacon's subsystems
  // 在副本上计算差异，完整快照还要留作下一轮基线。
  BeaconSubsystems subsystem_diff = current_subsystems;
  // 若本轮查询失败，上次存在的 NQN 会在这里生成删除描述。
  determine_subsystem_changes(prev_beacon_subsystems, subsystem_diff);

  // gw_in_map is published by the dispatch thread, so we avoid reading `map` here
  // 首次发送结束且分发线程已发布本网关存在的标记后，才按查询成败区分可用和不可用。
  if (!first_beacon && gw_in_map.load())
    gw_availability = ok ? gw_availability_t::GW_AVAILABLE : gw_availability_t::GW_UNAVAILABLE;
  dout(1) << "sending beacon as gid " << monc.get_global_id() << " availability " << (int)gw_availability <<
    " osdmap_epoch " << osdmap_epoch.load() << " gwmap_epoch " << gwmap_epoch.load() << dendl;

  // snapshot the cluster feature once so the chosen payload and the format
  // flag below stay consistent if the dispatch thread updates it mid-beacon.
  // 固定本轮能力值，防止构造消息期间发生切换而把差异列表装进旧版信标。
  const bool diff_included = cluster_beacon_diff_included.load();

  // Check if NVMEOF_BEACON_DIFF feature is supported by the cluster
  dout(10) << fmt::format("NVMEOF_BEACON_DIFF supported: {}",  diff_included ? "yes" : "no") << dendl;

  // Send beacon with appropriate version based on cluster features
  // 把网关身份、子系统、可用性和两个独立读取的版本放进同一条信标。
  auto m = ceph::make_message<MNVMeofGwBeacon>(
      name,
      pool,
      group,
      // 支持差异时只带增删改，否则即使没有变化也发送完整列表。
      diff_included ? subsystem_diff : current_subsystems,
      gw_availability,
      // 先报已下发优化路径涉及的封禁版本，再报最近收图版本，两者可能在不同阶段更新。
      osdmap_epoch.load(),
      gwmap_epoch.load(),
      // 增强版编码才写入序号，旧版发送仍会推进本地计数。
      beacon_sequence,
      // Pass affected features to the constructor
      diff_included ? 1 : 0
  );
  dout(10) << "sending beacon with diff support: " << (diff_included ? "enabled" : "disabled") << dendl;
  
  // 把消息所有权交给 MonClient，无活动连接时可先排队，此处不等待监视器确认。
  monc.send_mon_message(std::move(m));
  // 按发送尝试推进序号，并用完整快照替换基线，后续可由乱序应答纠偏。
  ++beacon_sequence;
  prev_beacon_subsystems = std::move(current_subsystems);
}

// 按距最近一次收到网关映射的时间检查断联，收到但被忽略的图也会刷新时间。
void NVMeofGwMonitorClient::disconnect_panic()
{
  // 每轮读取以秒配置的断联阈值。
  auto disconnect_panic_duration = g_conf().get_val<std::chrono::seconds>("nvmeof_mon_client_disconnect_panic").count();
  auto now = std::chrono::steady_clock::now();
  // 用单调时钟计算间隔并截为整秒，尚未收图时从构造时刻算起。
  auto elapsed_seconds = std::chrono::duration_cast<std::chrono::seconds>(now - last_map_time.load()).count();
  // 严格超过阈值才抛异常，本轮不会再发送信标或安排下次回调。
  if (elapsed_seconds > disconnect_panic_duration) {
    dout(4) << "Triggering a panic upon disconnection from the monitor, elapsed " << elapsed_seconds << ", configured disconnect panic duration " << disconnect_panic_duration << dendl;
    throw std::runtime_error("Lost connection to the monitor (beacon timeout).");
  }
}

// 检查首次设置组号是否超时，单纯收到映射还不能结束此检查。
void NVMeofGwMonitorClient::connect_panic()
{
  // Return immediately if the gateway was assigned group ID by the monitor
  // 组服务一旦返回成功，以后的周期只需继续检查收图间隔。
  if (set_group_id.load()) {
    return;
  }
  // If the gateway has not been assigned a group ID, panic after timeout
  // 从构造时刻累计整秒，初始化和组号重试耗时都计入期限。
  auto connect_panic_duration = g_conf().get_val<std::chrono::seconds>("nvmeof_mon_client_connect_panic").count();
  auto now = std::chrono::steady_clock::now();
  auto elapsed_seconds = std::chrono::duration_cast<std::chrono::seconds>(now - start_time).count();
  // 达到相同秒数仍可继续等待，超过阈值则抛异常中断本轮。
  if (elapsed_seconds > connect_panic_duration) {
    dout(4) << "Triggering a panic: did not receive initial map from monitor, elapsed " << elapsed_seconds << ", configured connect panic duration " << connect_panic_duration << " seconds." << dendl;
    throw std::runtime_error("Did not receive initial map from monitor (connect panic).");
  }
}

// 在定时器持有 beacon_lock 时执行一轮检查和发送，正常返回前续排下一轮。
void NVMeofGwMonitorClient::tick()
{
  dout(10) << dendl;
  auto start_time = ceph::mono_clock::now();
  // 先检查组号设置期限，再检查最近收图时间，任一异常都会跳过发送。
  connect_panic();
  disconnect_panic();
  // 即使查询失败也会交出一条信标，返回后即可结束首轮特殊处理。
  send_beacon();
  first_beacon = false;

  // Log tick execution duration
  log_tick_execution_duration(start_time);

  // Schedule next tick with exact frequency timing
  // 本轮发送结束才续排，避免两个定时回调同时更新发送基线。
  schedule_next_tick();
}

// 按上次计划时刻推算下一次触发时间，避免把查询耗时逐轮叠加到周期中。
void NVMeofGwMonitorClient::schedule_next_tick()
{
  // 初始化和回调都必须在同一把定时器锁下修改计划时刻并注册事件。
  ceph_assert(ceph_mutex_is_locked_by_me(beacon_lock));

  // Calculate next tick time based on configured interval
  // 每次续排重新读取秒级周期，以上一次目标时刻为起点累加。
  auto tick_period = g_conf().get_val<std::chrono::seconds>("nvmeof_mon_client_tick_period");
  next_tick_time += tick_period;

  // Get current time to check for drift
  auto now = ceph::mono_clock::now();

  // If we're behind schedule, adjust next_tick_time to prevent drift accumulation
  // 若目标已过就改为当前时刻，只安排一次立即触发，不逐次补发错过的周期。
  if (next_tick_time < now) {
    dout(1) << "Timer drift detected, adjusting next_tick_time from "
             << next_tick_time << " to " << now << dendl;
    next_tick_time = now;
  }

  // Schedule the next tick
  // 回调捕获客户端指针，关闭时必须先停定时器再拆除发送所依赖的组件。
  auto callback = new LambdaContext([this](int r) {
    tick();
  });

  auto tick_time = next_tick_time;
  // 按单调时钟的绝对时刻注册，定时器停止时会删除回调并返回空指针，此处抛异常。
  if (!timer.add_event_at(tick_time, callback)) {
    throw std::runtime_error("Failed to schedule timer event (timer shutting down)");
  }

  // Log scheduling information for frequency analysis
  auto delay_ns = (next_tick_time - now).count();
  dout(10) << "Scheduled next tick at " << next_tick_time
          << " (delay: " << delay_ns << " ns, "
          << (delay_ns / 1000000.0) << " ms)" << dendl;
}


// 按发送和收图所依赖的组件顺序停止客户端。
void NVMeofGwMonitorClient::shutdown()
{
  // 先与初始化和映射处理互斥，正在进行的组号或 ANA 重试会推迟关闭。
  std::lock_guard l(lock);

  dout(4) << "nvmeof Shutting down" << dendl;


  // stop sending beacon first, I use monc to talk with monitors
  {
    // 再等当前信标回调释放锁，停止定时器并取消未触发事件。
    std::lock_guard bl(beacon_lock);
    // SafeTimer 取消事件后会暂放 beacon_lock 等待线程退出，重新取锁后才返回。
    timer.shutdown();
  }

  // Stop asio threads, so leftover events won't call into shut down
  // monclient/objecter.
  // 等异步工作线程结束后再关闭它们可能访问的监视器和对象客户端。
  poolctx.finish();
  // stop monc
  // 停止监视器会话，此时定时线程已不会再提交信标。
  monc.shutdown();

  // objecter is used by monc
  // 结束对象客户端的映射跟踪，底层通信器仍然存在。
  objecter.shutdown();
  // client_messenger is used by all of them, so stop it in the end
  // 最后请求通信器停止，正常运行时由 main 等待其退出。
  client_messenger->shutdown();
}

// 在分发锁内比较本网关的新旧状态，完成必要的同步调用后才替换本地映射。
void NVMeofGwMonitorClient::handle_nvmeof_gw_map(ceph::ref_t<MNVMeofGwMap> nmap)
{
  auto now = std::chrono::steady_clock::now();
  // 先刷新断联计时，即使后面因错误单播或乱序提前返回也保留该时间。
  last_map_time = now; // record time of last monitor message

  // 在消息引用存活期间借用解码后的网关状态表。
  auto &new_map = nmap->get_map();
  // 立即公布收到的版本，定时线程可能在本次 ANA 调用完成前就将其上报。
  gwmap_epoch = nmap->get_gwmap_epoch();
  // 用启动参数中的池和组定位本网关所属的映射分区。
  auto group_key = std::make_pair(pool, group);
  dout(10) << "handle nvmeof gw map: " << new_map << dendl;
  // 从构造时的重置时间算起，取整秒判断是否还在误投宽限期。
  uint64_t reset_elapsed_seconds =
      std::chrono::duration_cast<std::chrono::seconds>(now - reset_timestamp).count();
  NvmeGwClientState old_gw_state;
  uint64_t ignore_wrong_map_interval_sec =
       g_conf().get_val<uint64_t>("mon_nvmeofgw_wrong_map_ignore_sec");
  // 从上一次处理完成的快照查旧状态，区分首次出现和已知网关消失。
  auto got_old_gw_state = get_gw_state("old map", map, group_key, name, old_gw_state); 
  NvmeGwClientState new_gw_state;
  // 用同一组键和名称检查本次消息，未命中时保留默认构造的状态。
  auto got_new_gw_state = get_gw_state("new map", new_map, group_key, name, new_gw_state); 

  /*It is possible that wrong second map would be sent by monitor in rear cases when several GWs doing reboot
  * and entity_address of the monitor client changes. So Monitor may send the unicast map to the wrong destination
  * since this "old" address still appears in its map. It is asynchronous process in the monitor, better to protect
  * from this scenario by silently ignoring the wrong map. This can happen just in the first several seconds after restart
  */
  // 只有宽限期内旧图有本网关而新图缺失时才忽略误投，旧快照保持不变。
  if ( (reset_elapsed_seconds < ignore_wrong_map_interval_sec) &&
        !got_new_gw_state && got_old_gw_state) {
    dout(4) << "Wrong map received, Ignore it" << dendl;
    return;
  }
  // ensure that the gateway state has not vanished
  // 越过宽限期后已知网关消失会触发断言，两张图都没有本网关则允许继续。
  ceph_assert(got_new_gw_state || !got_old_gw_state);

  bool old_cluster_beacon_diff_included = cluster_beacon_diff_included.load();
  // 从新状态发布差异能力，若两张图都未命中则默认状态的特性位为零。
  cluster_beacon_diff_included = (new_gw_state.map_features & NVMeofGwMap::FLAG_BEACONDIFF) != 0;
  if (old_cluster_beacon_diff_included != cluster_beacon_diff_included.load()) {
    dout(0) << fmt::format("Updated cluster features: NVMEOF_BEACON_DIFF {}",
                           cluster_beacon_diff_included.load() ? "enabled" : "disabled")
            << dendl;
  }

  // Check if the last_beacon_seq_number in the received map doesn't match our last sent beacon_sequence
  // beacon_sequence is incremented after sending, so we compare with (beacon_sequence - 1)
  {
    // 与定时发送共用锁，让下一序号和比较基线一起切换，离开作用域即释放。
    std::lock_guard bl(beacon_lock);
    // 以监视器返回的乱序标记为准，单凭本地与回包序号不同不会进入纠偏分支。
    if (got_new_gw_state && new_gw_state.last_beacon_seq_ooo) {
        //new_gw_state.last_beacon_seq_number != (beacon_sequence - 1)) {
      dout(4) << "Beacon sequence mismatch detected. Expected: " << (beacon_sequence - 1)
               << ", received: " << new_gw_state.last_beacon_seq_number
               << ". Truncating previous subsystems list." << dendl;
      // 从监视器记录的最后序号之后重新发送。
      beacon_sequence = new_gw_state.last_beacon_seq_number + 1;
      // 清空基线使下轮差异把当前子系统全部列为新增，随后放弃本次映射更新。
      prev_beacon_subsystems.clear();
      dout(4) << "OOO map received, Ignore it" << dendl;
      return;
    }
  }

  // 没有已应用的旧状态时，必须先完成本网关的组号设置。
  if (!got_old_gw_state) {
    // 两张图都找不到本网关时继续等待，不设置组号也不发布入图标记。
    if (!got_new_gw_state) {
      dout(10) << "Can not find new gw state" << dendl;
      return;
    }
    // 首次命中时预期还没有成功通知过组服务。
    ceph_assert(!set_group_id.load());
    // 循环期间仍持有分发锁，已释放信标锁，定时线程仍能检查连接期限。
    while (!set_group_id.load()) {
      // 每次重试重新建立到组服务的通道，沿用同一份新图。
      NVMeofGwMonitorGroupClient monitor_group_client(
          grpc::CreateChannel(monitor_address, gw_creds()));
      dout(10) << "GRPC set_group_id: " <<  new_gw_state.group_id << dendl;
      // 将组服务调用结果直接公布给定时线程，成功便停止首次连接超时检查。
      set_group_id = monitor_group_client.set_group_id( new_gw_state.group_id);
      // 失败时在分发线程内等待后重试，循环自身没有次数上限。
      if (!set_group_id.load()) {
	      dout(10) << "GRPC set_group_id failed" << dendl;
	      auto retry_timeout = g_conf().get_val<uint64_t>("mon_nvmeofgw_set_group_id_retry");
	      // 配置值直接传给 usleep，等待单位为微秒。
	      usleep(retry_timeout);
      }
    }
  }

  // 只有两次都找到本网关才检查版本顺序和可用性跳变。
  if (got_old_gw_state && got_new_gw_state) {
    dout(10) << "got_old_gw_state: " << old_gw_state << "got_new_gw_state: " << new_gw_state << dendl;
    // Make sure we do not get out of order state changes from the monitor
    // 允许同版本应答重复到达，网关状态中的版本回退则触发断言。
    ceph_assert(new_gw_state.gw_map_epoch >= old_gw_state.gw_map_epoch);

    // If the monitor previously identified this gateway as accessible but now
    // flags it as unavailable, it suggests that the gateway lost connection
    // to the monitor.
    // 若两份显式状态从可用变为不可用则抛异常，条目缺失走上面的独立检查。
    if (old_gw_state.availability == gw_availability_t::GW_AVAILABLE &&
	new_gw_state.availability == gw_availability_t::GW_UNAVAILABLE) {
      dout(4) << "Triggering a panic upon disconnection from the monitor, gw state - unavailable" << dendl;
      throw std::runtime_error("Lost connection to the monitor (gw map unavailable).");
    }
  }

  // Combined subsystems
  // 缺失组视为不可访问且封禁版本为零，为新增和移除提供统一比较基准。
  const auto initial_ana_state = std::make_pair(gw_exported_states_per_group_t::GW_EXPORTED_INACCESSIBLE_STATE, (epoch_t)0);
  // 以新图为基础补齐需要撤销的旧路径，临时条目不会写回收到的映射。
  GwSubsystems combined_subsystems = new_gw_state.subsystems;
  // 逐个检查旧 NQN，防止只遍历新图而遗漏整项删除。
  for (const auto& nqn_state_pair: old_gw_state.subsystems) {
    const auto& nqn = nqn_state_pair.first;
    auto& old_nqn_state = nqn_state_pair.second;

    // The monitor might remove active subsystems from the new distributed GwSubsystems.
    // In such cases, ensure an INACCESSIBLE state is generated for subsystems
    // that were present in the old state but are now missing.
    // 整个子系统消失时按旧组数构造不可访问状态，保留原来的组下标范围。
    if (new_gw_state.subsystems.find(nqn) == new_gw_state.subsystems.end()) {
      ana_state_t all_disabled(old_nqn_state.ana_state.size(), initial_ana_state);
      dout(4) << "set all groups to Inacccessible stat for " << nqn << dendl;
      NqnState    nqn_state(nqn, all_disabled);

      // 把待撤销的子系统并入比较集合，后面仍只发送真正改变的组。
      combined_subsystems.insert({nqn, nqn_state});
    }
  }

  // Gather all state changes
  // 把所有 NQN 的变化汇入一份请求，统一等待网关答复。
  ana_info ai;
  // 零表示本批尚无需要上报的非零封禁版本。
  epoch_t max_blocklist_epoch = 0;
  // 每个子系统单独聚合变化的 ANA 组，避免混用不同 NQN 的组号。
  for (const auto& nqn_state_pair: combined_subsystems) {
    auto& sub = nqn_state_pair.second;
    const auto& nqn = nqn_state_pair.first;
    nqn_ana_states nas;
    // 将 NQN 写入请求，并用同一名称查找旧状态作为比较基准。
    nas.set_nqn(nqn);
    const auto& old_nqn_state_pair = old_gw_state.subsystems.find(nqn);
    auto found_old_nqn_state = (old_nqn_state_pair != old_gw_state.subsystems.end());

    // old and new ana group id ranges could be different
    // 已有子系统取新旧组数的较大值，组范围缩短时仍能遍历被移除的尾部。
    auto ana_state_size = (found_old_nqn_state) ?
       std::max(old_nqn_state_pair->second.ana_state.size(), sub.ana_state.size()) :
       sub.ana_state.size();

    // 按零起始下标比较对应组，直到新旧范围都已覆盖。
    for (NvmeAnaGrpId  ana_grp_index = 0; ana_grp_index < ana_state_size; ana_grp_index++) {
      // 超出新范围的旧组按不可访问处理，以撤销原来的优化路径。
      auto new_group_state = (ana_grp_index < sub.ana_state.size()) ?
	sub.ana_state[ana_grp_index] :
	initial_ana_state;
      // 首次见到网关、NQN 或新增组时都以不可访问作为旧状态。
      auto old_group_state = (got_old_gw_state && found_old_nqn_state && ana_grp_index < old_nqn_state_pair->second.ana_state.size()) ?
        old_nqn_state_pair->second.ana_state[ana_grp_index] :
	initial_ana_state;

      // if no state change detected for this nqn, group id
      // 只比较导出状态，单独改变封禁版本不会下发 ANA，也不会计入本批最高版本。
      if (new_group_state.first == old_group_state.first) {
        continue;
      }
      ana_group_state gs;
      // 网关协议的 ANA 组号从一开始，数组首项对应第一组。
      gs.set_grp_id(ana_grp_index + 1); // offset by 1, index 0 is ANAGRP1
      const auto& new_agroup_state = new_group_state.first;
      // 状态对的第二项是该组携带的封禁 OSDMap 版本。
      const epoch_t& blocklist_epoch = new_group_state.second;

      // 只有切换到优化状态且附带非零版本的组才参与版本汇总。
      if (new_agroup_state == gw_exported_states_per_group_t::GW_EXPORTED_OPTIMIZED_STATE &&
          blocklist_epoch != 0) {
        // 跨全部子系统取最大值，整批成功后一次更新信标字段。
        if (blocklist_epoch > max_blocklist_epoch) max_blocklist_epoch = blocklist_epoch;
      }
      // 向网关只输出优化和不可访问两种状态，其他导出值都归入不可访问。
      gs.set_state(new_agroup_state == gw_exported_states_per_group_t::GW_EXPORTED_OPTIMIZED_STATE ? OPTIMIZED : INACCESSIBLE); // Set the ANA state
      // 把组变化移入当前 NQN 的请求列表。
      nas.mutable_states()->Add(std::move(gs));
      dout(10) << " grpid " << (ana_grp_index + 1) << " state: " << new_gw_state << dendl;
    }
    // 没有组变化的 NQN 不占用请求条目。
    if (nas.states_size()) ai.mutable_states()->Add(std::move(nas));
  }

  // if there is state change, notify the gateway
  // 整批为空时跳过网关调用，仍会在末尾接纳新图。
  if (ai.states_size()) {
    bool set_ana_state = false;
    // 保留同一批变化并持有分发锁直到成功，期间后续映射无法越过本次更新。
    while (!set_ana_state) {
      // 每次尝试重建网关客户端，使用查询子系统时相同的地址和凭据。
      NVMeofGwClient gw_client(
          grpc::CreateChannel(gateway_address, gw_creds()));
      // 同步检查 RPC 和网关业务结果，此时定时线程仍可独立发送信标。
      set_ana_state = gw_client.set_ana_state(ai);
      // 任一层失败都等待一毫秒再试，循环内没有次数限制或取消检查。
      if (!set_ana_state) {
	dout(10) << "GRPC set_ana_state failed" << dendl;
	usleep(1000); // TODO conf option
      }
    }
    // Update latest accepted osdmap epoch, for beacons
    // 成功后只上调信标中的封禁版本，此处没有等待 Objecter 实际收到对应 OSDMap。
    if (max_blocklist_epoch > osdmap_epoch.load()) {
      osdmap_epoch = max_blocklist_epoch;
      dout(10) << "Ready for blocklist osd map epoch: " << osdmap_epoch.load() << dendl;
    }
  }
  // 用原始新图替换下次比较基线，撤销路径时补出的临时条目到此丢弃。
  map = new_map;
  // publish, for the timer thread, whether this gateway is present in the
  // committed map; see gw_in_map and send_beacon().
  // 最后发布本网关已入图的标记，定时线程无需读取分发线程的状态表。
  gw_in_map = got_new_gw_state;
}

// 从共享通信器的消息流中认领网关映射。
Dispatcher::dispatch_result_t NVMeofGwMonitorClient::ms_dispatch2(const ref_t<Message>& m)
{
  // 持锁覆盖整次处理，防止其他分发或关闭路径在快照比较和替换之间插入。
  std::lock_guard l(lock);
  dout(10) << "got map type " << m->get_type() << dendl;

  // 按消息类型确认可转换为网关映射，订阅推送和同类型信标应答共用入口。
  if (m->get_type() == MSG_MNVMEOF_GW_MAP) {
    // 传递持有消息引用的具体类型，处理结束前解码后的表一直有效。
    handle_nvmeof_gw_map(ref_cast<MNVMeofGwMap>(m));
    // 通知通信器停止向后续分发器传递该消息。
    return Dispatcher::HANDLED();

  }
  // 其他类型允许后续分发器继续查看，同时避免被通信器判为无人处理。
  return Dispatcher::ACKNOWLEDGED();
}

// 初始化成功后由入口线程等待通信器退出，再清理异步信号处理。
int NVMeofGwMonitorClient::main(std::vector<const char *> args)
{
  // 运行期间由分发和定时线程推进收发，入口线程在此阻塞。
  client_messenger->wait();

  // Disable signal handlers
  // 先注销已注册的 SIGHUP 回调，再停止异步信号处理机制。
  unregister_async_signal_handler(SIGHUP, sighup_handler);
  shutdown_async_signal_handler();

  return 0;
}

void NVMeofGwMonitorClient::log_tick_execution_duration(const ceph::mono_clock::time_point& start_time)
{
  auto execution_time = ceph::mono_clock::now() - start_time;
  auto tick_period = g_conf().get_val<std::chrono::seconds>("nvmeof_mon_client_tick_period");
  auto max_allowed_time = tick_period * 0.1; // 10% of tick period

  dout(10) << "Tick execution took " << execution_time.count() / 1000000.0
          << "ms" << dendl;

  if (execution_time > max_allowed_time) {
    dout(1) << "WARNING: Tick execution took " << execution_time.count() / 1000000.0
            << "ms, exceeding 10% of tick period (" << max_allowed_time.count() / 1000000.0
            << "ms)" << dendl;
  }
}
