// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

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

#include <Python.h>

#include "common/ceph_json.h"

#include "osdc/Objecter.h"
#include "common/debug.h"
#include "common/errno.h"
#include "crush/CrushWrapper.h"
#include "mon/MonClient.h"
#include "include/stringify.h"
#include "include/str_map.h"
#include "global/global_context.h"
#include "global/signal_handler.h"

#ifdef WITH_LIBCEPHSQLITE
#  include <sqlite3.h>
#  include "include/libcephsqlite.h"
#endif

#include "mds/FSMap.h"
#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MFSMap.h"
#include "messages/MKVData.h"
#include "messages/MLog.h"
#include "messages/MMgrDigest.h"
#include "messages/MServiceMap.h"

#include "MgrContext.h"
#include "DaemonServer.h"
#include "JSONCommand.h"
#include "PyModule.h"
#include "Mgr.h"
#include "DaemonHealthMetric.h" // for accessing DaemonState::daemon_health_metrics

#include <sstream>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

using namespace std::literals;

using std::map;
using std::ostringstream;
using std::string;

// 本实例当选后，使用外层已有的客户端和注册表构造活动管理器。
Mgr::Mgr(MonClient *monc_, const MgrMap& mgrmap,
         PyModuleRegistry *py_module_registry_,
	 Messenger *clientm_, Objecter *objecter_,
	 LogChannelRef clog_, LogChannelRef audit_clog_) :
  monc(monc_),
  objecter(objecter_),
  client_messenger(clientm_),
  // 后台初始化与模块完成通知共用此执行队列。
  finisher(g_ceph_context, "Mgr", "mgr-fin"),
  digest_received(false),
  py_module_registry(py_module_registry_),
  // 以当选时的地图为起点，后续等待旧实例被隔离的版本取自这里。
  cluster_state(monc, nullptr, mgrmap),
  // 服务端与模块将访问相同的进程索引和集群状态。
  server(monc, finisher, daemon_state, cluster_state, *py_module_registry,
         clog_, audit_clog_),
  clog(clog_),
  audit_clog(audit_clog_),
  // 构造完成时尚未排队启动，计时起点也保持为零。
  initialized(false),
  initializing(false),
  initialization_start_time(ceph::coarse_mono_clock::zero())
{
  // 接入外层对象客户端，供集群状态读取当前 OSDMap。
  cluster_state.set_objecter(objecter);
}


// 后台任务的排空由显式关闭路径承担。
Mgr::~Mgr()
{
}

// 外层释放活动实例前先收回回调执行环境和服务端。
void Mgr::shutdown()
{
  if (initialized) {
    AdminSocket *admin_socket = g_ceph_context->get_admin_socket();
    admin_socket->unregister_commands(this);
  }

  // 先等已排队工作处理完，再停止执行线程。
  finisher.wait_for_empty();
  finisher.stop();

  // 关闭接收守护进程报告的服务端。
  server.shutdown();
}

// 从当前放置拓扑提取指定 OSD 所属主机，无法定位时返回空串。
static std::string crush_hostname_for_osd(ClusterState& cluster_state, int osd_id)
{
  std::string hostname;
  // 在地图访问回调内复制主机名，避免在外部持有拓扑引用。
  cluster_state.with_osdmap([&](const OSDMap& osdmap) {
    // 尚无拓扑时保留空结果，交由调用方采用上报值。
    if (osdmap.crush) {
      auto loc = osdmap.crush->get_full_location(osd_id);
      auto it = loc.find("host");
      // 只取主机层级，不能把机架等上层位置当成主机名。
      if (it != loc.end()) {
        hostname = it->second;
      }
    }
  });
  return hostname;
}

// 监视器单项查询结束后，校验返回对象并更新或创建进程状态。
void MetadataUpdate::finish(int r)
{
  // 先允许后续事件重查，因此标记消失并不代表元数据已写入。
  daemon_state.clear_updating(key);
  // 命令失败时保留旧资料，等后续地图触发刷新或服务端发现报告对应的进程尚未建档。
  if (r == 0) {
    // 仅接受这四类进程的成功回包，其他类型会触发中止。
    if (key.type == "mds" || key.type == "osd" ||
        key.type == "mgr" || key.type == "mon") {

      ceph_json::value json_result;

      // 无法解析时放弃本轮结果，保留原索引。
      if (!ceph_json::parse(outbl, json_result)) {
        dout(1) << "mon returned invalid JSON for " << key << dendl;
        return;
      }
      const ceph_json::value::object_t *json_object =
        ceph_json::object(json_result);
      // 单实例命令必须返回对象，批量查询的数组不能在这里合并。
      if (!json_object) {
        dout(1) << "mon returned valid JSON " << key
		<< " but not an object: '" << outbl.to_str() << "'" << dendl;
        return;
      }
      dout(4) << "mon returned valid metadata JSON for " << key << dendl;

      auto daemon_meta = *json_object;

      // Skip daemon who doesn't have hostname yet
      // 检查的是主机键存在性，空字符串仍能通过此判断。
      if (!daemon_meta.contains("hostname")) {
        dout(1) << "Skipping incomplete metadata entry for " << key << dendl;
        return;
      }

      // Apply any defaults
      // 遍历请求携带的兼容字段，监视器显式返回的值优先。
      for (const auto &i : defaults) {
        if (!daemon_meta.contains(i.first)) {
          daemon_meta[i.first] = i.second;
        }
      }

      // 复用已登记的对象，以保留报告累积的运行状态。
      if (daemon_state.exists(key)) {
        DaemonStatePtr state = daemon_state.get(key);
	// Resolve CRUSH host before taking state->lock to preserve lock ordering
	// (Objecter::rwlock must not be acquired under state->lock)
	std::string crush_host;
	// 仅 OSD 需要按数字编号查找物理主机。
	if (key.type == "osd") {
	  try {
	    crush_host = crush_hostname_for_osd(cluster_state, std::stoi(key.name));
	  // 编号转换或查询异常时仍可使用上报主机名。
	  } catch (const std::exception& e) {
	    dout(5) << "cannot derive CRUSH hostname for " << key
		    << ": " << e.what() << dendl;
	  }
	}
	std::map<string,string> m;
	{
	  // 在进程锁内准备新属性，实际索引替换要等释放此锁。
	  std::lock_guard l(state->lock);
	  std::string reported_hostname = ceph_json::decode_value<std::string>(
	    daemon_meta.at("hostname"));
	  // 名称或数字编号已由请求键确定，无需再作为普通属性保存。
	  if (key.type == "mds" || key.type == "mgr" || key.type == "mon") {
	    daemon_meta.erase("name");
	  } else if (key.type == "osd") {
	    daemon_meta.erase("id");
	  }
	  daemon_meta.erase("hostname");
	  // 将剩余属性解码为守护进程状态使用的字符串表。
	  for (const auto &[key, val] : daemon_meta) {
	    m.emplace(key, ceph_json::decode_value<std::string>(val));
	  }
	  // prefer CRUSH physical host over container/pod hostname (tracker.ceph.com/issues/73080)
	  // fall back to the reported hostname when CRUSH does not place the OSD
	  // under a host bucket, and for mds/mgr/mon which don't use CRUSH
	  // 拓扑未提供主机时沿用报告值，确保新表携带主机字段。
	  m["hostname"] = !crush_host.empty() ? crush_host : reported_hostname;
	}
	// update_metadata calls _rm then _insert using state->hostname read from
	// the map via set_metadata, so hostname must be set through m, not
	// directly on state->hostname before the call (that would corrupt by_server)
	// 外层进程锁已释放，按索引锁再到进程锁的顺序重建关联。
	daemon_state.update_metadata(state, m);
      } else {
        // 查不到对象就新建，此处没有复核请求发出后该实例是否已被地图移除。
        auto state = std::make_shared<DaemonState>(daemon_state.types);
        state->key = key;
        std::string reported_hostname = ceph_json::decode_value<std::string>(
          daemon_meta.at("hostname"));

        // 按进程类型剥离身份字段，主机名随后单独选取。
        if (key.type == "mds" || key.type == "mgr" || key.type == "mon") {
          daemon_meta.erase("name");
        } else if (key.type == "osd") {
          daemon_meta.erase("id");
        }
        daemon_meta.erase("hostname");

	std::map<string,string> m;
        // 新对象也使用字符串属性，供设备映射解析。
        for (const auto &[key, val] : daemon_meta) {
          m.emplace(key, ceph_json::decode_value<std::string>(val));
        }
	// prefer CRUSH physical host over container/pod hostname (tracker.ceph.com/issues/73080)
	// fall back to the reported hostname when CRUSH does not place the OSD
	// under a host bucket, and for mds/mgr/mon which don't use CRUSH
	std::string crush_host;
	// 首次发现的 OSD 同样尝试从当前地图解析主机。
	if (key.type == "osd") {
	  try {
	    crush_host = crush_hostname_for_osd(cluster_state,
						std::stoi(key.name));
	  // 解析异常不会丢弃其余元数据，继续使用上报主机。
	  } catch (const std::exception& e) {
	    dout(5) << "cannot derive CRUSH hostname for " << key
		    << ": " << e.what() << dendl;
	  }
	}
	m["hostname"] = !crush_host.empty() ? crush_host : reported_hostname;
	// 发布前派生设备名和路径，使反向索引一次建齐。
	state->set_metadata(m);

        // 插入时若已有同键对象，索引会先撤销旧关联。
        daemon_state.insert(state);
      }
    } else {
      // 成功回包的类型不在支持范围内，视为调用方违反约定。
      ceph_abort();
    }
  } else {
    dout(1) << "mon failed to return metadata for " << key
	    << ": " << cpp_strerror(r) << dendl;
  }
}

// 把可能等待地图的初始化交给后台线程，保留外层的完成通知。
void Mgr::background_init(Context *completion)
{
  // 在管理器锁内检查并标记启动，防止同一对象重复排队。
  std::lock_guard l(lock);
  ceph_assert(!initializing);
  ceph_assert(!initialized);
  initializing = true;
  // 从排队前开始计算耗时，包含等待初始地图的时间。
  initialization_start_time = ceph::coarse_mono_clock::now();

  // 先启动执行线程，随后交给它承担阻塞式初始化。
  finisher.start();

  // 入队后调用线程即可返回，后续订阅消息仍能进入分派路径。
  finisher.queue(new LambdaContext([this, completion](int r){
    // 建立服务、准备初始状态并发起活动模块启动。
    init();
    // 待启动集合为空就排入完成回调，否则由最后一个结束加载的任务排入，失败也会移出集合。
    py_module_registry->check_all_modules_started(
	new LambdaContext([this, completion](int){
	  {
	    // 在同一临界区结束启动阶段并切换消息处理所用的标志。
	    std::lock_guard l(lock);
	    initializing = false;
	    initialized = true;
	  }
	// 解锁后通知外层立即发信标，避免回调取外层锁时仍占用管理器锁。
	completion->complete(0);
      }));
  }));
}

// 旧版监视器不提供键值订阅时，分两步读取启动所需数据。
std::map<std::string, std::string> Mgr::load_store()
{
  // 调用者持有管理器锁，本函数在每次等待后恢复持锁状态。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  dout(10) << "listing keys" << dendl;
  JSONCommand cmd;
  // 首先列出所有键，再限制需要读取值的范围。
  cmd.run(monc, "{\"prefix\": \"config-key ls\"}");
  // 等待监视器期间允许消息分派继续更新集群视图。
  lock.unlock();
  cmd.wait();
  lock.lock();
  // 列键失败无法确定加载范围，直接触发断言。
  ceph_assert(cmd.r == 0);

  std::map<std::string, std::string> loaded;
  
  // 逐个解码键名，结果表保留完整前缀供启动阶段区分用途。
  for (const auto& key_value : ceph_json::require_array(cmd.json_result)) {
    auto key = ceph_json::decode_value<std::string>(key_value);
    
    dout(20) << "saw key '" << key << "'" << dendl;

    const std::string store_prefix = PyModule::mgr_store_prefix;
    const std::string device_prefix = "device/";

    // 只取设备和模块存储键，避免下载无关配置。
    if (key.substr(0, device_prefix.size()) == device_prefix ||
	key.substr(0, store_prefix.size()) == store_prefix) {
      dout(20) << "fetching '" << key << "'" << dendl;
      Command get_cmd;
      std::ostringstream cmd_json;
      cmd_json << "{\"prefix\": \"config-key get\", \"key\": \"" << key << "\"}";
      // 每个入选键单独提交读取命令。
      get_cmd.run(monc, cmd_json.str());
      // 再次释放管理器锁，取值期间键可能已被删除。
      lock.unlock();
      get_cmd.wait();
      lock.lock();
      // 只收录成功读取的值，单键失败不终止其余加载。
      if (get_cmd.r == 0) { // tolerate racing config-key change
	loaded[key] = get_cmd.outbl.to_str();
      }
    }
  }

  return loaded;
}

// 活动进程收到终止信号后直接退出，绕开可能阻塞的模块关闭。
static void handle_mgr_signal(int signum)
{
  derr << " *** Got signal " << sig_str(signum) << " ***" << dendl;

  // The python modules don't reliably shut down, so don't even
  // try. The mon will blocklist us (and all of our rados/cephfs
  // clients) anyway. Just exit!

  _exit(0);  // exit with 0 result code, as if we had done an orderly shutdown
}

// 在后台准备初始集群视图和服务，随后启动活动模块。
void Mgr::init()
{
  // 除显式等待窗口外，与订阅消息的处理串行执行。
  std::unique_lock l(lock);
  ceph_assert(initializing);
  ceph_assert(!initialized);

  // Enable signal handlers
  // 为两种退出信号注册一次性异步处理。
  register_async_signal_handler_oneshot(SIGINT, handle_mgr_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_mgr_signal);

  // Only pacific+ monitors support subscribe to kv updates
  bool mon_allows_kv_sub = false;
  // 以监视器地图要求的特性判断能否依赖键值订阅。
  monc->with_monmap(
    [&](const MonMap &monmap) {
      // 满足 Pacific 特性要求才选用增量订阅路径。
      if (monmap.get_required_features().contains_all(
	    ceph::features::mon::FEATURE_PACIFIC)) {
	mon_allows_kv_sub = true;
      }
    });
  // 旧版集群需先给信标传播模块选项留出时间。
  if (!mon_allows_kv_sub) {
    // mons are still pre-pacific.  wait long enough to ensure our
    // next beacon is processed so that our module options are
    // propagated.  See https://tracker.ceph.com/issues/49778
    // 等待期间释放锁，按秒休眠三个管理器心跳周期。
    lock.unlock();
    dout(10) << "waiting a bit for the pre-pacific mon to process our beacon" << dendl;
    sleep(g_conf().get_val<std::chrono::seconds>("mgr_tick_period").count() * 3);
    lock.lock();
  }

  // subscribe to all the maps
  // 从起始版本订阅日志、摘要、文件系统和服务地图。
  monc->sub_want("log-info", 0, 0);
  monc->sub_want("mgrdigest", 0, 0);
  monc->sub_want("fsmap", 0, 0);
  monc->sub_want("servicemap", 0, 0);
  // 支持键值推送时分别跟踪配置、模块存储和设备前缀。
  if (mon_allows_kv_sub) {
    monc->sub_want("kv:config/", 0, 0);
    monc->sub_want("kv:mgr/", 0, 0);
    monc->sub_want("kv:device/", 0, 0);
  }

  dout(4) << "waiting for OSDMap..." << dendl;
  // Subscribe to OSDMap update to pass on to ClusterState
  // 让对象客户端请求地图，后续通知从它读取已应用的版本。
  objecter->maybe_request_map();

  // reset the mon session.  we get these maps through subscriptions which
  // are stateful with the connection, so even if *we* don't have them a
  // previous incarnation sharing the same MonClient may have.
  // 重开共享监视器会话，避免沿用旧实例已消费的订阅进度。
  monc->reopen_session();

  // Start Objecter and wait for OSD map
  // 等待前解锁，让 OSDMap 分派能够进入管理器。
  lock.unlock();  // Drop lock because OSDMap dispatch calls into my ms_dispatch
  epoch_t e;
  // 取上次管理器失效对应的地图版本作为接管门槛。
  cluster_state.with_mgrmap([&e](const MgrMap& m) {
    e = m.last_failure_osd_epoch;
  });
  /* wait for any blocklists to be applied to previous mgr instance */
  dout(4) << "Waiting for new OSDMap (e=" << e
          << ") that may blocklist prior active." << dendl;
  // 本地版本达到门槛即可继续，门槛为零时无需等新图，也不单独检查前任的隔离条目。
  objecter->wait_for_osd_map(e);
  lock.lock();

  // Start communicating with daemons to learn statistics etc
  // 按当前全局身份和客户端地址启动服务端接收报告。
  int r = server.init(monc->get_global_id(), client_messenger->get_myaddrs());
  // 初始化失败直接以非零状态退出，本对象不在原地重试。
  if (r < 0) {
    derr << "Initialize server fail: " << cpp_strerror(r) << dendl;
    // This is typically due to a bind() failure, so let's let
    // systemd restart us.
    exit(1);
  }
  dout(4) << "Initialized server at " << server.get_myaddrs() << dendl;

  // Preload all daemon metadata (will subsequently keep this
  // up to date by watching maps, so do the initial load before
  // we subscribe to any maps)
  dout(4) << "Loading daemon metadata..." << dendl;
  // 订阅请求已发出，此处批量填充进程索引作为初始资料。
  load_all_metadata();

  // Populate PGs in ClusterState
  // 在地图联合访问范围内按当前池和 OSD 状态更新归置组。
  cluster_state.with_osdmap_and_pgmap([this](const OSDMap &osd_map,
					     const PGMap& pg_map) {
    cluster_state.notify_osdmap(osd_map);
  });

  // Wait for FSMap
  dout(4) << "waiting for FSMap..." << dendl;
  // 等待时释放管理器锁，重获锁后以地图是否存在为准。
  fs_map_cond.wait(l, [this] { return cluster_state.have_fsmap();});

  // Wait for MgrDigest...
  dout(4) << "waiting for MgrDigest..." << dendl;
  // 首份摘要可能提前到达，谓词可直接满足而无需下一次通知。
  digest_cond.wait(l, [this] { return digest_received; });

  // 仅缺少订阅能力时主动查询，其他情况使用分派期间暂存的键。
  if (!mon_allows_kv_sub) {
    dout(4) << "loading config-key data from pre-pacific mon cluster..." << dendl;
    pre_init_store = load_store();
  }

  dout(4) << "initializing device state..." << dendl;
  // Note: we only have to do this during startup because once we are
  // active the only changes to this state will originate from one of our
  // own modules.
  // 只扫描此刻已暂存的设备键，启动路径没有单独等待首批设备订阅数据。
  for (auto p = pre_init_store.lower_bound("device/");
       p != pre_init_store.end() && p->first.find("device/") == 0;
       ++p) {
    // 去掉七字节前缀，得到与进程设备表相同的标识。
    string devid = p->first.substr(7);
    dout(10) << "  updating " << devid << dendl;
    std::map<string,string> meta;
    ostringstream ss;
    // 每个设备单独解析属性表，损坏的记录不影响后续设备。
    int r = get_json_str_map(p->second, ss, &meta, false);
    if (r < 0) {
      derr << __func__ << " failed to parse " << p->second << ": " << ss.str()
	   << dendl;
    } else {
      // 持索引写锁合并设备属性，即使还没有进程上报该设备也可建档。
      daemon_state.with_device_create(
	devid, [&meta] (DeviceState& dev) {
		 // 将解析得到的字符串表移交设备并恢复时间与磨损缓存。
		 dev.set_metadata(std::move(meta));
	       });
    }
  }
  
  // assume finisher already initialized in background_init
  dout(4) << "starting python modules..." << dendl;
  // 注册表先停备用模块，再为已加载、已启用且未被强制禁用的模块发起启动。
  py_module_registry->active_start(
    daemon_state, cluster_state,
    pre_init_store, mon_allows_kv_sub,
    *monc, clog, audit_clog, *objecter,
    finisher, server);

  cluster_state.final_init();

  AdminSocket *admin_socket = g_ceph_context->get_admin_socket();
  r = admin_socket->register_command(
    "mgr_status", this,
    "Dump mgr status");
  ceph_assert(r == 0);

#ifdef WITH_LIBCEPHSQLITE
  dout(4) << "Using sqlite3 version: " << sqlite3_libversion() << dendl;
  /* See libcephsqlite.h for rationale of this code. */
  sqlite3_auto_extension((void (*)())sqlite3_cephsqlite_init);
  {
    sqlite3* db = nullptr;
    if (int rc = sqlite3_open_v2(":memory:", &db, SQLITE_OPEN_READWRITE, nullptr); rc == SQLITE_OK) {
      sqlite3_close(db);
    } else {
      derr << "could not open sqlite3: " << rc << dendl;
      ceph_abort();
    }
  }
  {
    char *ident = nullptr;
    if (int rc = cephsqlite_setcct(g_ceph_context, &ident); rc < 0) {
      derr << "could not set libcephsqlite cct: " << rc << dendl;
      ceph_abort();
    }
    entity_addrvec_t addrv;
    addrv.parse(ident);
    ident = (char*)realloc(ident, 0);
    py_module_registry->register_client("libcephsqlite", addrv, true);
  }
#endif

  dout(4) << "Complete." << dendl;
}

// 并行提交三类批量查询，再用返回数组建立初始进程索引。
void Mgr::load_all_metadata()
{
  // 等待期间会暂时释放调用方持有的管理器锁。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  JSONCommand mds_cmd;
  // 元数据服务器批量结果按名称建立索引。
  mds_cmd.run(monc, "{\"prefix\": \"mds metadata\"}");
  JSONCommand osd_cmd;
  // 存储守护进程批量结果以数字编号标识。
  osd_cmd.run(monc, "{\"prefix\": \"osd metadata\"}");
  JSONCommand mon_cmd;
  // 监视器成员资料单独请求，三条命令均已提交后才等待。
  mon_cmd.run(monc, "{\"prefix\": \"mon metadata\"}");

  // 让出锁使地图分派可继续，三个结果全部返回再恢复持锁。
  lock.unlock();
  mds_cmd.wait();
  osd_cmd.wait();
  mon_cmd.wait();
  lock.lock();

  // 批量查询要求三项均成功，失败处理严于后续单项刷新。
  ceph_assert(mds_cmd.r == 0);
  ceph_assert(mon_cmd.r == 0);
  ceph_assert(osd_cmd.r == 0);

  // 逐个读取元数据服务器对象，缺主机字段的条目留待后续刷新。
  for (const auto& metadata_val : ceph_json::require_array(mds_cmd.json_result)) {
    auto daemon_meta = ceph_json::require_object(metadata_val);
    if (!daemon_meta.contains("hostname")) {
      dout(1) << "Skipping incomplete metadata entry" << dendl;
      continue;
    }

    DaemonStatePtr dm = std::make_shared<DaemonState>(daemon_state.types);

    // 用名称构造进程键，主机字段单独用于分组。
    dm->key = DaemonKey {
      "mds", ceph_json::decode_value<std::string>(daemon_meta.at("name"))};
    dm->hostname = ceph_json::decode_value<std::string>(
      daemon_meta.at("hostname"));

    // 身份和主机已提取，其余属性直接放入进程表。
    daemon_meta.erase("name");
    daemon_meta.erase("hostname");

    for (const auto &[key, val] : daemon_meta) {
      dm->metadata.emplace(key, ceph_json::decode_value<std::string>(val));
    }

    // 注册该实例，供文件系统地图到达时比较地址。
    daemon_state.insert(dm);
  }

  // 按监视器逐项建立状态，缺主机字段只跳过当前项。
  for (const auto& metadata_val : ceph_json::require_array(mon_cmd.json_result)) {
    auto daemon_meta = ceph_json::require_object(metadata_val);
    if (!daemon_meta.contains("hostname")) {
      dout(1) << "Skipping incomplete metadata entry" << dendl;
      continue;
    }

    DaemonStatePtr dm = std::make_shared<DaemonState>(daemon_state.types);
    // 以监视器名称区分实例，记录上报主机供分组。
    dm->key = DaemonKey {
      "mon", ceph_json::decode_value<std::string>(daemon_meta.at("name"))};
    dm->hostname = ceph_json::decode_value<std::string>(
      daemon_meta.at("hostname"));

    // 从普通属性中分离标识与主机，避免重复存储。
    daemon_meta.erase("name");
    daemon_meta.erase("hostname");

    std::map<string,string> m;
    for (const auto &[key, val] : daemon_meta) {
      m.emplace(key, ceph_json::decode_value<std::string>(val));
    }
    // 解析设备关联，属性中没有主机键时保留已赋的主机。
    dm->set_metadata(m);

    // 将监视器连同其设备关系发布到索引。
    daemon_state.insert(dm);
  }

  // 逐项还原 OSD 资料，主机字段缺失时不会尝试拓扑补救。
  for (const auto& osd_metadata_val :
       ceph_json::require_array(osd_cmd.json_result)) {
    auto osd_metadata = ceph_json::require_object(osd_metadata_val);
    if (!osd_metadata.contains("hostname")) {
      dout(1) << "Skipping incomplete metadata entry" << dendl;
      continue;
    }
    DaemonStatePtr dm = std::make_shared<DaemonState>(daemon_state.types);
    // 读取数字编号，再转换为与地图刷新一致的字符串键。
    const int osd_id = ceph_json::decode_value<int>(osd_metadata.at("id"));
    dm->key = DaemonKey {"osd", stringify(osd_id)};
    dm->hostname = ceph_json::decode_value<std::string>(
      osd_metadata.at("hostname"));

    // prefer CRUSH physical host over container/pod hostname (tracker.ceph.com/issues/73080)
    // 能找到物理主机时才覆盖容器等环境上报的名称。
    std::string crush_host = crush_hostname_for_osd(cluster_state, osd_id);
    if (!crush_host.empty()) {
      dm->hostname = crush_host;
    }
    dout(4) << dm->hostname << dendl;

    // 移除原主机字段，防止设备解析时覆盖已选定的主机。
    osd_metadata.erase("id");
    osd_metadata.erase("hostname");

    map<string,string> m;
    // 将其余属性转换为设备解析所需的字符串表。
    for (const auto &[k, v] : osd_metadata) {
      m[k] = ceph_json::decode_value<std::string>(v);
    }
    // 从设备标识和可选路径重建本机映射。
    dm->set_metadata(m);

    // 将主机分组和设备反向关联一并建好。
    daemon_state.insert(dm);
  }
}

// 按对象客户端已应用的地图维护进程、健康指标及归置组状态。
void Mgr::handle_osd_map()
{
  // 由消息分派持管理器锁调用，进程字段仍需各自加锁。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  std::set<std::string> names_exist;

  /**
   * When we see a new OSD map, inspect the entity addrs to
   * see if they have changed (service restart), and if so
   * reload the metadata.
   */
  // 在同一地图访问范围内完成进程扫描和归置组更新。
  cluster_state.with_osdmap_and_pgmap([this, &names_exist](const OSDMap &osd_map,
							   const PGMap &pg_map) {
    // 编号上界可能包含空洞，只处理地图中存在的编号。
    for (int osd_id = 0; osd_id < osd_map.get_max_osd(); ++osd_id) {
      if (!osd_map.exists(osd_id)) {
        continue;
      }

      // Remember which OSDs exist so that we can cull any that don't
      // 先计入保留名单，避免在途查询导致现存实例被清理。
      names_exist.insert(stringify(osd_id));

      // Consider whether to update the daemon metadata (new/restarted daemon)
      const auto k = DaemonKey{"osd", std::to_string(osd_id)};
      // 同键正在查询时跳过本轮余下工作，包括健康指标清理。
      if (daemon_state.is_updating(k)) {
        continue;
      }
        
      DaemonStatePtr daemon = daemon_state.get(k);
        
      // 只有已缓存的进程才可能残留需清除的健康指标。
      if (daemon) {
        bool clear_metrics = false;
        // 同时处于 out 和 down，或已销毁，才清理旧指标。
        clear_metrics |= (osd_map.is_out(osd_id) && osd_map.is_down(osd_id));
        clear_metrics |= osd_map.is_destroyed(osd_id);
        if (clear_metrics) {
          // clear any health metrics for an OSD that is (out and down) or destroyed
          // 与报告写入互斥，防止同时改动健康指标容器。
          std::lock_guard l(daemon->lock);
          daemon->daemon_health_metrics.clear();
        }
      }

      bool update_meta = false;
      if (daemon) {
        // 已知实例仅在本版标记为刚上线时刷新，未逐项比较地址。
        if (osd_map.get_up_from(osd_id) == osd_map.get_epoch()) {
          dout(4) << "Mgr::handle_osd_map: osd." << osd_id
		  << " joined cluster at " << "e" << osd_map.get_epoch()
		  << dendl;
          update_meta = true;
        }
      } else {
        // 未建档的实例无需等下一次上线即可补查。
        update_meta = true;
      }
      // 只有满足刷新条件的实例才登记在途查询。
      if (update_meta) {
        auto c = new MetadataUpdate(daemon_state, cluster_state, k);
        std::ostringstream cmd;
        cmd << "{\"prefix\": \"osd metadata\", \"id\": "
            << osd_id << "}";
        // 回包写入上下文，由 MetadataUpdate 完成合并，当前扫描不等待。
        monc->start_mon_command(
            {cmd.str()},
            {}, &c->outbl, &c->outs, c);
      }
    }

    // 按当前地图更新池范围并应用归置组增量，无需等待元数据命令。
    cluster_state.notify_osdmap(osd_map);
  });

  // TODO: same culling for MonMap
  // 离开地图访问范围后移除已消失的编号，离线但仍存在的继续保留。
  daemon_state.cull("osd", names_exist);
}

// 将一批集群日志按条目顺序转交注册表。
void Mgr::handle_log(ref_t<MLog> m)
{
  // 每条日志独立通知，避免让模块自行拆解消息批次。
  for (const auto &e : m->entries) {
    py_module_registry->notify_all(e);
  }
}

// 记录服务订阅进度并让服务端基于新地图同步状态。
void Mgr::handle_service_map(ref_t<MServiceMap> m)
{
  dout(10) << "e" << m->service_map.epoch << dendl;
  // 以服务地图自身的版本确认接收进度。
  monc->sub_got("servicemap", m->service_map.epoch);
  // 先替换共享视图，再让服务端从中读取服务名单。
  cluster_state.set_service_map(m->service_map);
  server.got_service_map();
}

// 从监视器客户端当前地图取成员，逐个补查并清除离任成员。
void Mgr::handle_mon_map()
{
  dout(20) << __func__ << dendl;
  assert(ceph_mutex_is_locked_by_me(lock));
  std::set<std::string> names_exist;
  // 在地图回调中复制名称，发命令时无需继续持有地图引用。
  cluster_state.with_monmap([&] (auto &monmap) {
    for (unsigned int i = 0; i < monmap.size(); i++) {
      names_exist.insert(monmap.get_name(i));
    }
  });
  // 对所有当前成员刷新，即使索引中已有其资料。
  for (const auto& name : names_exist) {
    const auto k = DaemonKey{"mon", name};
    // 已在查询的成员仍留在名单内，只省略重复命令。
    if (daemon_state.is_updating(k)) {
      continue;
    }
    // 构造回调时登记该监视器的在途键。
    auto c = new MetadataUpdate(daemon_state, cluster_state, k);
    constexpr std::string_view cmd = R"({{"prefix": "mon metadata", "id": "{}"}})";
    // 将名称代入单项命令，返回数据由回调持有。
    monc->start_mon_command({fmt::format(cmd, name)}, {},
			    &c->outbl, &c->outs, c);
  }
  // 按新名单清除离开的监视器，无需等当前成员的回包。
  daemon_state.cull("mon", names_exist);
}

// 处理外层转交的地图、摘要和键值消息，更新视图并通知模块。
Dispatcher::dispatch_result_t Mgr::ms_dispatch2(const ref_t<Message>& m)
{
  dout(10) << *m << dendl;
  // 与初始化共享管理器锁，保证暂存数据和阶段标志一同检查。
  std::lock_guard l(lock);

  switch (m->get_type()) {
    case MSG_MGR_DIGEST:
      // 摘要由本管理器消费，并可唤醒后台启动线程。
      handle_mgr_digest(ref_cast<MMgrDigest>(m));
      return Dispatcher::HANDLED();
    case CEPH_MSG_MON_MAP:
      /* MonClient passthrough of MonMap to us */
      // 按客户端已接收的地图刷新成员，再发布地图事件。
      handle_mon_map(); /* use monc's monmap */
      py_module_registry->notify_all("mon_map", "");
      // 标记本方已接收，同时允许后续分派器继续处理这张地图。
      return Dispatcher::ACKNOWLEDGED();
    case CEPH_MSG_FS_MAP:
      // 先保存文件系统地图，随后发出的元数据事件不等待异步查询完成。
      handle_fs_map(ref_cast<MFSMap>(m));
      py_module_registry->notify_all("fs_map", "");
      py_module_registry->notify_all("mds_metadata", "");
      return Dispatcher::ACKNOWLEDGED();
    case CEPH_MSG_OSD_MAP:
      // 按新地图更新本地状态，模块收到事件时单项查询仍可能在途。
      handle_osd_map();
      py_module_registry->notify_all("osd_map", "");
      py_module_registry->notify_all("osd_metadata", "");

      // Continuous subscribe, so that we can generate notifications
      // for our MgrPyModules
      // 继续请求后续版本，维持模块所需的地图通知。
      objecter->maybe_request_map();
      return Dispatcher::ACKNOWLEDGED();
    case MSG_SERVICE_MAP:
      // 服务地图交给服务端同步，本分支没有额外的模块广播。
      handle_service_map(ref_cast<MServiceMap>(m));
      //no users: py_module_registry->notify_all("service_map", "");
      return Dispatcher::ACKNOWLEDGED();
    case MSG_LOG:
      // 将日志批次拆分后完成本条消息的处理。
      handle_log(ref_cast<MLog>(m));
      return Dispatcher::HANDLED();
    case MSG_KV_DATA:
      {
	auto msg = ref_cast<MKVData>(m);
	// 按前缀分别推进订阅版本，即使数据为空也确认接收。
	monc->sub_got("kv:"s + msg->prefix, msg->version);
	// 空批次不会触发清理，即使消息标记为全量。
	if (!msg->data.empty()) {
	  // 以可用标志决定转交模块还是继续写启动暂存表。
	  if (initialized) {
	    // 活动模块更新键值缓存，此分支不会重新解析设备寿命到进程索引。
	    py_module_registry->update_kv_data(
	      msg->prefix,
	      msg->incremental,
	      msg->data
	      );
	  } else {
	    // before we have created the ActivePyModules, we need to
	    // track the store regions we're monitoring
	    // 全量替换先删除该前缀的旧键，增量更新保留未提及项。
	    if (!msg->incremental) {
	      dout(10) << "full update on " << msg->prefix << dendl;
	      // 从前缀下界开始清理，避免影响其他订阅的键。
	      auto p = pre_init_store.lower_bound(msg->prefix);
	      while (p != pre_init_store.end() && p->first.find(msg->prefix) == 0) {
		dout(20) << " rm prior " << p->first << dendl;
		// 使用删除返回的后继位置继续，避免访问失效迭代器。
		p = pre_init_store.erase(p);
	      }
	    } else {
	      dout(10) << "incremental update on " << msg->prefix << dendl;
	    }
	    // 逐键合并本批变更，缺值表示删除，空字符串仍可作为值。
	    for (auto& i : msg->data) {
	      if (i.second) {
		dout(20) << " set " << i.first << " = " << i.second->to_str() << dendl;
		// 将缓冲内容复制到暂存表，使其独立于消息生命周期。
		pre_init_store[i.first] = i.second->to_str();
	      } else {
		dout(20) << " rm " << i.first << dendl;
		// 删除已不存在的键也无需额外处理。
		pre_init_store.erase(i.first);
	      }
	    }
	  }
	}
      }
      return Dispatcher::HANDLED();
    default:
      // 未识别消息留给其他分派器。
      return Dispatcher::UNHANDLED();
  }
}


// 用文件系统地图维护元数据服务器状态并解除启动等待。
void Mgr::handle_fs_map(ref_t<MFSMap> m)
{
  ceph_assert(ceph_mutex_is_locked_by_me(lock));

  std::set<std::string> names_exist;
  const FSMap &new_fsmap = m->get_fsmap();

  // 记录已收到的地图版本，供监视器继续推送。
  monc->sub_got("fsmap", m->epoch);

  // 唤醒时仍持管理器锁，等待者重获锁后才检查地图谓词。
  fs_map_cond.notify_all();

  // TODO: callers (e.g. from python land) are potentially going to see
  // the new fsmap before we've bothered populating all the resulting
  // daemon_state.  Maybe we should block python land while we're making
  // this kind of update?
  
  // 先让地图可见，进程资料通过后续异步命令补齐。
  cluster_state.set_fsmap(new_fsmap);

  auto mds_info = new_fsmap.get_mds_info();
  // 遍历按全局编号组织的实例信息，按名称维护进程索引。
  for (const auto &i : mds_info) {
    const auto &info = i.second;

    // 只保留仍属于当前地图的全局编号。
    if (!new_fsmap.gid_exists(i.first)){
      continue;
    }

    // Remember which MDS exists so that we can cull any that don't
    // 查询去重前先登记名称，避免清理时误删。
    names_exist.insert(info.name);

    const auto k = DaemonKey{"mds", info.name};
    // 旧查询未结束时暂不比较地址。
    if (daemon_state.is_updating(k)) {
      continue;
    }

    bool update = false;
    // 已知实例通过地址判断是否需要重新获取资料。
    if (daemon_state.exists(k)) {
      auto metadata = daemon_state.get(k);
      // 持进程锁读取属性，防止与元数据整表替换交错。
      std::lock_guard l(metadata->lock);
      // 缺少可比较的地址就补查，兼容只有身份信息的记录。
      if (metadata->metadata.empty() ||
	  metadata->metadata.count("addr") == 0) {
        update = true;
      } else {
        auto metadata_addrs = metadata->metadata.at("addr");
        const auto map_addrs = info.addrs;
        // 按同一字符串表示比较地图地址和缓存地址。
        update = metadata_addrs != stringify(map_addrs);
        if (update) {
          dout(4) << "MDS[" << info.name << "] addr change " << metadata_addrs
                  << " != " << stringify(map_addrs) << dendl;
        }
      }
    } else {
      // 首次出现的名称总要加载元数据。
      update = true;
    }

    if (update) {
      // 请求上下文保留本次查询的身份与缺省地址。
      auto c = new MetadataUpdate(daemon_state, cluster_state, k);

      // Older MDS daemons don't have addr in the metadata, so
      // fake it if the returned metadata doesn't have the field.
      // 只有回包缺少地址字段时才采用当前地图的地址。
      c->set_default("addr", stringify(info.addrs));

      std::ostringstream cmd;
      cmd << "{\"prefix\": \"mds metadata\", \"who\": \""
          << info.name << "\"}";
      // 以实例名提交单项查询，结果由回调并入索引。
      monc->start_mon_command(
          {cmd.str()},
          {}, &c->outbl, &c->outs, c);
    }
  }
  // 清除不再出现的名称，不等待其他实例的查询返回。
  daemon_state.cull("mds", names_exist);
}

// 已处于活动状态时判断新地图能否在当前进程中应用。
bool Mgr::got_mgr_map(const MgrMap& m)
{
  // 与初始化及其他地图分派串行比较模块集合。
  std::lock_guard l(lock);
  dout(10) << m << dendl;

  std::set<string> old_modules;
  // 从现有集群视图复制旧集合，避免更新后丢失比较依据。
  cluster_state.with_mgrmap([&](const MgrMap& m) {
      old_modules = m.modules;
    });
  // 通知发生在替换地图之前，不能以此断定新地图已写入。
  py_module_registry->notify_all("mgr_map", "");
  // 模块集合变化时要求外层重启，此处不安装新地图。
  if (m.modules != old_modules) {
    derr << "mgrmap module list changed to (" << m.modules << "), respawn"
	 << dendl;
    return true;
  }

  // 集合未变才在本进程更新地图，并让服务端刷新管理器实例。
  cluster_state.set_mgr_map(m);
  server.got_mgr_map();

  return false;
}

// 供外层发送信标时检查是否需要超时通告可用。
bool Mgr::exceeded_initialization_expiration()
{
  // initialization_start_time=0 when initialization hasn't started yet,
  // so know we can't have exceeded the time expiration.
  // 计时尚未开始或已由超时路径清零时不再触发。
  if (ceph::coarse_mono_clock::is_zero(initialization_start_time)) {
    return false;
  }

  // Save the amount of time elapsed
  // 使用单调时间差，包含启动期间的地图和摘要等待。
  auto time_elapsed = ceph::coarse_mono_clock::now() - initialization_start_time;
  dout(20) << "time elapsed since mgr initialization: " << time_elapsed << dendl;

  // Reset start time if the expiration time has been exceeded.
  // Signal initialization=true so the mgr forcibly sends an "active" beacon
  // 配置以毫秒表示，恰好等于期限时仍未超限。
  auto expiration = g_conf().get_val<std::chrono::milliseconds>("mgr_module_load_expiration");
  bool exceeded_expiration = time_elapsed > expiration;
  if (exceeded_expiration) {
    // 超时只改通告和分派所用的标志，后台初始化仍可继续并触发原完成回调。
    std::lock_guard l(lock);
    initialization_start_time = ceph::coarse_mono_clock::zero();
    initializing = false;
    // 即使模块仍有待启动项，外层也可据此通告可用。
    initialized = true;
  }

  return exceeded_expiration;
}

// 保存监视器摘要并以其到达为时机提示模块刷新状态。
void Mgr::handle_mgr_digest(ref_t<MMgrDigest> m)
{
  dout(10) << m->mon_status_json.length() << dendl;
  dout(10) << m->health_json.length() << dendl;
  // 先更新共享摘要，再发布监视器状态与健康事件。
  cluster_state.load_digest(m.get());
  py_module_registry->notify_all("mon_status", "");
  py_module_registry->notify_all("health", "");

  // Hack: use this as a tick/opportunity to prompt python-land that
  // the pgmap might have changed since last time we were here.
  // 这些归置组事件只提示重新读取，不证明统计已变化。
  py_module_registry->notify_all("pg_summary", "");
  py_module_registry->notify_all("pg_stats", "");
  py_module_registry->notify_all("pg_dump", "");
  dout(10) << "done." << dendl;
  // 释放本地消息引用，启动谓词只依赖已保存的摘要。
  m.reset();

  // 仅首份摘要需要设置谓词并唤醒启动线程。
  if (!digest_received) {
    digest_received = true;
    digest_cond.notify_all();
  }
}

// 为活动信标读取模块公布的服务端点。
std::map<std::string, std::string> Mgr::get_services() const
{
  // 与启动路径串行取得注册表中的服务副本。
  std::lock_guard l(lock);

  return py_module_registry->get_services();
}

int Mgr::call(
  std::string_view admin_command,
  const cmdmap_t& cmdmap,
  const bufferlist&,
  Formatter *f,
  std::ostream& errss,
  bufferlist& out)
{
  try {
    if (admin_command == "mgr_status") {
      f->open_object_section("mgr_status");
      {
	cluster_state.with_mgrmap(
	    [f](const MgrMap& mm) {
	    f->dump_unsigned("mgrmap_epoch", mm.get_epoch());
	    });
        f->dump_bool("initialized", initialized);
	f->open_array_section("pending_modules");
        for (auto& mod : py_module_registry->get_pending_modules()) {
          f->dump_string("module", mod);
        }
        f->close_section();
      f->close_section();
      }
      return 0;
    } else {
      return -ENOSYS;
    }
  } catch (const TOPNSPC::common::bad_cmd_get& e) {
    errss << e.what();
    return -EINVAL;
  }
  return 0;
}
