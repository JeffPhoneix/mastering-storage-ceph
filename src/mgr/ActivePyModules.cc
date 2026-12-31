// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 John Spray <john.spray@inktank.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

// Include this first to get python headers earlier
#include "Gil.h"

#include "ActivePyModules.h"

#include <rocksdb/version.h>

#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters_key.h"
#include "crush/CrushWrapper.h"
#include "include/stringify.h"
#include "json_spirit/json_spirit_writer.h"

#include "mon/MonMap.h"
#include "osd/OSDMap.h"
#include "osd/osd_types.h"
#include "mgr/MgrContext.h"
#include "mgr/MgrMapCache.h"
#include "mgr/mgr_perf_counters.h"
#include "messages/MMgrReport.h" // for class PerfCounterType

#include "DaemonKey.h"
#include "DaemonServer.h"
#include "PerfCounterInstance.h"
#include "mgr/MgrContext.h"
#include "PyFormatter.h"
// For ::mgr_store_prefix
#include "PyModule.h"
#include "PyModuleRegistry.h"
#include "PyUtil.h"

#include "json_spirit/json_spirit.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

using std::pair;
using std::string;
using namespace std::literals;

// 注册表结束备用模块运行后，在活动管理器上接入共享状态和命令通道。
ActivePyModules::ActivePyModules(
  PyModuleConfig &module_config_,
  std::map<std::string, std::string> store_data,
  bool mon_provides_kv_sub,
  DaemonStateIndex &ds, ClusterState &cs,
  MonClient &mc, LogChannelRef clog_,
  LogChannelRef audit_clog_, Objecter &objecter_,
  Finisher &f, DaemonServer &server,
  PyModuleRegistry &pmr, ThreadMonitor *monitor_)
: module_config(module_config_), daemon_state(ds), cluster_state(cs),
  monc(mc), clog(clog_), audit_clog(audit_clog_), objecter(objecter_),
  finisher(f),
  m_thread_monitor(monitor_),
  cmd_finisher(g_ceph_context, "cmd_finisher", "cmdfin"),
  server(server), py_module_registry(pmr)
{
  // 接管初始化阶段积累的完整键值，后续订阅在这份缓存上更新。
  store_cache = std::move(store_data);
  // we can only trust our ConfigMap if the mon cluster has provided
  // kv sub since our startup.
  // 启动时的订阅能力决定跨实体查询能否采用本地配置。
  have_local_config_map = mon_provides_kv_sub;
  // 先从初始快照建立配置规则，避免首个查询等待下一批更新。
  _refresh_config_map();
  // 启动出站命令的回执队列，模块自己的命令队列稍后逐个创建。
  cmd_finisher.start();
}

// 集合销毁时停止它使用的监控和回执线程。
ActivePyModules::~ActivePyModules()
{
  dout(10) << "ActivePyModules destructor called" << dendl;

  // Stop the thread monitor if it was started
  // 没有配置监控器时无需停止监控。
  if (m_thread_monitor) {
    m_thread_monitor->stop_monitoring();
  }

  // Stop the finisher thread
  // 停止本集合拥有的队列，管理器借出的 finisher 由外层管理。
  cmd_finisher.stop();
}

// 将一台主机的守护进程条目整理为服务列表和主机版本。
void ActivePyModules::dump_server(const std::string &hostname,
                      const DaemonStateCollection &dmc,
                      Formatter *f)
{
  f->dump_string("hostname", hostname);
  f->open_array_section("services");
  // 版本在服务之间沿用，最终保留遍历中最后读到的版本。
  std::string ceph_version;

  // 每个服务单独取标识，避免前一个服务的别名被复用。
  for (const auto &[key, state] : dmc) {
    std::string id;
    // 释放 GIL 后再等单个守护进程的锁，拷出的字符串可在解锁后使用。
    without_gil([&ceph_version, &id, state=state] {
      std::lock_guard l(state->lock);
      // TODO: pick the highest version, and make sure that
      // somewhere else (during health reporting?) we are
      // indicating to the user if we see mixed versions
      auto ver_iter = state->metadata.find("ceph_version");
      // 缺失版本时保留此前的值，因此混合版本主机不会在这里选出最高版本。
      if (ver_iter != state->metadata.end()) {
        ceph_version = state->metadata.at("ceph_version");
      }
      // 元数据中的 id 用作可选名称，服务主标识仍取索引键。
      if (state->metadata.find("id") != state->metadata.end()) {
        id = state->metadata.at("id");
      }
    });
    // 返回持有 GIL 的上下文后才写入 Python 容器。
    f->open_object_section("service");
    f->dump_string("type", key.type);
    f->dump_string("id", key.name);
    f->dump_string("ceph_version", ceph_version);
    // 只有非空的额外标识才生成 name 字段。
    if (!id.empty()) {
      f->dump_string("name", id);
    }
    f->close_section();
  }
  f->close_section();

  // 主机级版本与最后一次成功提取的服务版本一致。
  f->dump_string("ceph_version", ceph_version);
}

// 按主机名获得服务集合后，在集合锁之外构造 Python 结果。
PyObject *ActivePyModules::get_server_python(const std::string &hostname)
{
  // 等待集合锁和查询主机索引期间让出 GIL。
  const auto dmc = without_gil([&]{
    std::lock_guard l(lock);
    dout(10) << " (" << hostname << ")" << dendl;
    // 取回守护进程引用集合，具体元数据稍后逐个加锁读取。
    return daemon_state.get_by_server(hostname);
  });
  PyFormatter f;
  // 即使集合为空也输出主机和服务列表结构。
  dump_server(hostname, dmc, &f);
  return f.get();
}


// 通过主机索引副本枚举服务，避免转换期间长期占用索引锁。
PyObject *ActivePyModules::list_servers_python()
{
  dout(10) << " >" << dendl;

  // 复制主机分组时不持有 GIL，索引内部在共享锁下取副本。
  without_gil_t no_gil;
  return daemon_state.with_daemons_by_server([this, &no_gil]
      (const std::map<std::string, DaemonStateCollection> &all) {
    // 索引锁已释放，恢复 GIL 后以列表作为根容器。
    no_gil.acquire_gil();
    PyFormatter f(false, true);
    // 每台主机生成一个对象，组内服务由统一的版本提取逻辑填写。
    for (const auto &[hostname, daemon_state] : all) {
      f.open_object_section("server");
      dump_server(hostname, daemon_state, &f);
      f.close_section();
    }
    return f.get();
  });
}

// 查询单个守护进程的主机名及其上报的元数据。
PyObject *ActivePyModules::get_metadata_python(
  const std::string &svc_type,
  const std::string &svc_id)
{
  // 服务类型和实例标识共同定位守护进程，避免不同类型的同名实例混淆。
  auto metadata = daemon_state.get(DaemonKey{svc_type, svc_id});
  // 未找到实例返回 None，调用方可与空元数据区分。
  if (metadata == nullptr) {
    derr << "Requested missing service " << svc_type << "." << svc_id << dendl;
    Py_RETURN_NONE;
  }
  // 等锁时释放 GIL，返回的锁守卫覆盖主机名和全部字段的读取。
  auto l = without_gil([&] {
    return std::lock_guard(metadata->lock);
  });
  PyFormatter f;
  f.dump_string("hostname", metadata->hostname);
  // 逐项复制字符串，结果不再依赖原元数据表的寿命。
  for (const auto &[key, val] : metadata->metadata) {
    f.dump_string(key, val);
  }

  return f.get();
}

// 从指定实例读取动态服务状态，独立于静态元数据。
PyObject *ActivePyModules::get_daemon_status_python(
  const std::string &svc_type,
  const std::string &svc_id)
{
  // 按类型和标识取得状态对象引用。
  auto metadata = daemon_state.get(DaemonKey{svc_type, svc_id});
  // 找不到守护进程时直接返回 None。
  if (metadata == nullptr) {
    derr << "Requested missing service " << svc_type << "." << svc_id << dendl;
    Py_RETURN_NONE;
  }
  // 在不占用 GIL 时等待实例锁，防止遍历过程中状态表被改写。
  auto l = without_gil([&] {
    return std::lock_guard(metadata->lock);
  });
  PyFormatter f;
  // 将当前服务状态逐项复制到 Python 字典。
  for (const auto &[daemon, status] : metadata->service_status) {
    f.dump_string(daemon, status);
  }
  return f.get();
}

// 处理模块显式发起的缓存删除请求。
int ActivePyModules::ceph_cache_map_erase(std::string_view what)
{
  // 先查有效项，缺失或已失效时优先返回不存在。
  if (!api_cache.exists(what)) {
    dout(10) << " what: " << what << " not in cache" << dendl;
    return -ENOENT;
  } else if (!api_cache.is_cacheable(what)) {
    // 只有通过存在性检查后才区分不允许缓存的名称。
    dout(10) << " what: " << what << " not cacheable" << dendl;
    return -EINVAL;
  }
  dout(10) << " what: " << what << dendl;
  // 请求移除该键，返回码不再复查并发删除的结果。
  api_cache.erase(what);
  return 0;
}

// 为模块查询复用只读结果，并防止旧查询覆盖期间到达的失效通知。
PyObjectRef ActivePyModules::cacheable_get_python(std::string_view what, bool get_mutable)
{
  // 仅当无需可变副本、缓存已启用且名称允许缓存时才尝试共享。
  const bool use_cache =
    !get_mutable &&
    api_cache.is_enabled() &&
    api_cache.is_cacheable(what);
  if (use_cache) {
    // 从缓存取得持有引用的结果，命中即可省去集群状态转换。
    auto cached = api_cache.get(what);
    if (cached) {
      dout(20) << ": api cache hit for " << what << " hit/miss "
               << api_cache.get_hits() << "/" << api_cache.get_misses()
               << dendl;
      return cached;
    }
  }

  // 在可能释放 GIL 的构造阶段之前记下该键的失效代次。
  const auto generation = use_cache ? api_cache.generation(what) : 0;

  // 接管格式化器交出的新引用，让所有返回路径都使用相同的所有权规则。
  auto obj = PyObjectRef::adopt_new_reference(
    get_python(what, use_cache));
  // 仅对可缓存且非空指针的结果尝试回填。
  if (use_cache && obj) {
    // 缓存另持一份引用，构造期间代次改变则拒绝插入。
    api_cache.insert_if_generation(what, obj.clone(), generation);
  }
  // 即使回填被拒绝，本次调用仍获得刚构造的对象。
  return obj;
}

// 按模块请求的名称选择集群状态来源，并在访问 Python 容器时持有 GIL。
PyObject *ActivePyModules::get_python(std::string_view what, bool use_cache)
{
  PyFormatter py_formatter;
  PyFormatterRO py_formatter_ro;
  // 可共享结果在取出时转为只读，普通查询保留可变容器。
  PyFormatter &f = use_cache ? (PyFormatter&)py_formatter_ro :
                               py_formatter;
  if (what == "fs_map") {
    // 等待文件系统映射访问权时先让出 GIL。
    without_gil_t no_gil;
    cluster_state.with_fsmap([&](const FSMap &fsmap) {
      // 进入受保护的映射回调后再恢复 GIL 并展开文件系统状态。
      no_gil.acquire_gil();
      fsmap.dump(&f);
    });
  } else if (what == "osdmap_crush_map_text") {
    without_gil_t no_gil;
    bufferlist rdata;
    // 在当前 OSDMap 的访问窗口内按默认特性编码 CRUSH。
    cluster_state.with_osdmap([&](const OSDMap &osd_map){
      osd_map.crush->encode(rdata, CEPH_FEATURES_SUPPORTED_DEFAULT);
    });
    // 离开映射回调后将缓冲内容转成字符串，再按以零结尾的文本构造 Unicode。
    std::string crush_text = rdata.to_str();
    no_gil.acquire_gil();
    return PyUnicode_FromString(crush_text.c_str());
  } else if (what == "osd_map_pools") {
    // a list of the pools in osd_map, without the read balance scores,
    // which map every PG of each replicated pool
    // 池列表单独使用数组根，须在通用映射前缀分支之前匹配。
    PyFormatter pools_f(false, true);
    without_gil_t no_gil;
    // 获取映射后恢复 GIL，以同一版池定义生成整个列表。
    cluster_state.with_osdmap([&](const OSDMap &osd_map){
      no_gil.acquire_gil();
      // 逐池关闭读均衡评分计算，避免为此遍历副本池的所有 PG。
      for (const auto &[pid, pdata] : osd_map.get_pools()) {
        osd_map.dump_pool(nullptr, pid, pdata, &pools_f, false);
      }
    });
    return pools_f.get();
  } else if (what.substr(0, 7) == "osd_map") {
    // 以同一次映射访问支持完整映射、层级树和 CRUSH 三种具体请求。
    without_gil_t no_gil;
    cluster_state.with_osdmap([&](const OSDMap &osd_map){
      no_gil.acquire_gil();
      // 前缀相同但未命中以下名称时，格式化器保持空结果。
      if (what == "osd_map") {
        // without read balance scores, which map every PG of each
        // replicated pool; the balancer gets them from get_osdmap()
        // 普通映射忽略读均衡评分，需要进一步计算的模块可取映射副本。
        osd_map.dump(&f, nullptr, false);
      } else if (what == "osd_map_tree") {
        // 树形请求只展开设备和层级关系。
        osd_map.print_tree(&f, nullptr);
      } else if (what == "osd_map_crush") {
        // 规则请求直接展开当前映射引用的 CRUSH 内容。
        osd_map.crush->dump(&f);
      }
    });
  } else if (what == "modified_config_options") {
    without_gil_t no_gil;
    // 先取得守护进程集合，收集选项名称期间不操作 Python 对象。
    auto all_daemons = daemon_state.get_all();
    std::set<string> names;
    // 每次只锁一个实例读取其配置，跨实例用集合去重。
    for (auto& [key, daemon] : all_daemons) {
      std::lock_guard l(daemon->lock);
      for (auto& [name, valmap] : daemon->config) {
	names.insert(name);
      }
    }
    // 全部实例锁都已释放，再恢复 GIL 写出有序名称列表。
    no_gil.acquire_gil();
    f.open_array_section("options");
    for (auto& name : names) {
      f.dump_string("name", name);
    }
    f.close_section();
  } else if (what.substr(0, 6) == "config") {
    // We make a copy of the global config to avoid printing
    // to py formater (which may drop-take GIL) while holding
    // the global config lock, which might deadlock with other
    // thread that is holding the GIL and acquiring the global
    // config lock.
    // 复制全局配置，避免 Python 格式化期间反复获取全局配置锁。
    ConfigProxy config{g_conf()};
    // 选项定义与当前配置值分别由两个精确名称选择。
    if (what == "config_options") {
      config.config_options(&f);
    } else if (what == "config") {
      config.show_config(&f);
    }
  } else if (what == "mon_map") {
    without_gil_t no_gil;
    // 让出 GIL 等待监视器映射，在回调内恢复后输出。
    cluster_state.with_monmap([&](const MonMap &monmap) {
      no_gil.acquire_gil();
      monmap.dump(&f);
    });
  } else if (what == "service_map") {
    without_gil_t no_gil;
    // 从服务映射读取已登记服务，区别于按主机整理的守护进程索引。
    cluster_state.with_servicemap([&](const ServiceMap &service_map) {
      no_gil.acquire_gil();
      service_map.dump(&f);
    });
  } else if (what == "osd_metadata") {
    without_gil_t no_gil;
    // 仅选取 OSD 实例，外层结果按 OSD 标识索引。
    auto dmc = daemon_state.get_by_service("osd");
    for (const auto &[key, state] : dmc) {
      // 先锁住本实例的主机名和元数据，再短暂取回 GIL 写入结果。
      std::lock_guard l(state->lock);
      with_gil(no_gil, [&f, &name=key.name, state=state] {
        f.open_object_section(name.c_str());
        f.dump_string("hostname", state->hostname);
        // 复制当前 OSD 的全部元数据字段后再处理下一实例。
        for (const auto &[name, val] : state->metadata) {
          f.dump_string(name.c_str(), val);
        }
        f.close_section();
      });
    }
  } else if (what == "mds_metadata") {
    without_gil_t no_gil;
    // 从守护进程索引选择 MDS，元数据来源与文件系统映射分开。
    auto dmc = daemon_state.get_by_service("mds");
    for (const auto &[key, state] : dmc) {
      // 每个 MDS 单独持锁读取，写完当前对象就让出 GIL。
      std::lock_guard l(state->lock);
      with_gil(no_gil, [&f, &name=key.name, state=state] {
        f.open_object_section(name.c_str());
        f.dump_string("hostname", state->hostname);
        // 将上报字段与主机名放在同一实例对象内。
        for (const auto &[name, val] : state->metadata) {
          f.dump_string(name.c_str(), val);
        }
        f.close_section();
      });
    }
  } else if (what == "pg_summary") {
    without_gil_t no_gil;
    // 在一个 PGMap 访问窗口内计算三种分组，累计阶段无需 GIL。
    cluster_state.with_pgmap(
        [&f, &no_gil](const PGMap &pg_map) {
          std::map<std::string, std::map<std::string, uint32_t> > osds;
          std::map<std::string, std::map<std::string, uint32_t> > pools;
          std::map<std::string, uint32_t> all;
          // 每个 PG 以完整状态组合为一个桶，不将状态位分别累计。
          for (const auto &i : pg_map.pg_stat) {
            const auto pool = i.first.m_pool;
            const std::string state = pg_state_string(i.second.state);
            // Insert to per-pool map
            // 同一池的相同状态每个 PG 只计一次。
            pools[stringify(pool)][state]++;
            // 按实际承载集合逐个计入 OSD，一个 PG 可以贡献给多个 OSD。
            for (const auto &osd_id : i.second.acting) {
              osds[stringify(osd_id)][state]++;
            }
            // 全局计数只加一次，不能把各 OSD 计数直接相加。
            all[state]++;
          }
          // 完成原生计数后恢复 GIL，将三种口径分别写入结果。
          no_gil.acquire_gil();
          f.open_object_section("by_osd");
          // 每个 OSD 对应一张状态到 PG 数量的表。
          for (const auto &i : osds) {
            f.open_object_section(i.first.c_str());
            for (const auto &j : i.second) {
              f.dump_int(j.first.c_str(), j.second);
            }
            f.close_section();
          }
          f.close_section();
          f.open_object_section("by_pool");
          // 按池标识输出该池内部的状态分布。
          for (const auto &i : pools) {
            f.open_object_section(i.first.c_str());
            for (const auto &j : i.second) {
              f.dump_int(j.first.c_str(), j.second);
            }
            f.close_section();
          }
          f.close_section();
          f.open_object_section("all");
          // 全局表以状态组合直接索引 PG 数。
          for (const auto &i : all) {
            f.dump_int(i.first.c_str(), i.second);
          }
          f.close_section();
          f.open_object_section("pg_stats_sum");
          // 附加该版映射已有的 PG 汇总统计，避免重新累计容量等字段。
          pg_map.pg_sum.dump(&f);
          f.close_section();
        }
    );
  } else if (what == "pg_status") {
    without_gil_t no_gil;
    // 读取 PGMap 自带的状态摘要，无需逐个展开 PG。
    cluster_state.with_pgmap(
        [&](const PGMap &pg_map) {
	  no_gil.acquire_gil();
	  pg_map.print_summary(&f, nullptr);
        }
    );
  } else if (what == "pg_dump") {
    without_gil_t no_gil;
    // 在受保护的 PGMap 回调中生成详细转储。
    cluster_state.with_pgmap(
      [&](const PGMap &pg_map) {
	no_gil.acquire_gil();
	pg_map.dump(&f, false);
      }
    );
  } else if (what == "devices") {
    without_gil_t no_gil;
    // 枚举设备时仅在打开数组和转换当前设备时临时持有 GIL。
    daemon_state.with_devices2(
      [&] {
        with_gil(no_gil, [&] { f.open_array_section("devices"); });
      },
      [&](const DeviceState &dev) {
        with_gil(no_gil, [&] { f.dump_object("device", dev); });
      });
    // 设备遍历结束后在 Python 上下文中封闭数组。
    with_gil(no_gil, [&] {
      f.close_section();
    });
  } else if (what.size() > 7 &&
	     what.substr(0, 7) == "device ") {
    without_gil_t no_gil;
    // 去掉包含空格的七字节前缀，剩余文本作为完整设备标识。
    string devid(what.substr(7));
    // 共享锁内只转换匹配设备，未找到时不写入设备字段。
    if (!daemon_state.with_device(devid,
      [&] (const DeviceState& dev) {
        with_gil_t with_gil{no_gil};
        f.dump_object("device", dev);
      })) {
      // device not found
    }
  } else if (what == "io_rate") {
    without_gil_t no_gil;
    // 从 PGMap 的增量统计读取速率，避免把累计量当作当前速率。
    cluster_state.with_pgmap(
      [&](const PGMap &pg_map) {
        no_gil.acquire_gil();
        pg_map.dump_delta(&f);
      }
    );
  } else if (what == "df") {
    without_gil_t no_gil;
    // 容量查询同时需要 OSDMap 中的池定义和 PGMap 中的用量。
    cluster_state.with_osdmap_and_pgmap(
      [&](
	const OSDMap& osd_map,
	const PGMap &pg_map) {
        no_gil.acquire_gil();
        // 先写集群总体容量，再关联池定义输出详细池统计。
        pg_map.dump_cluster_stats(nullptr, &f, true);
        pg_map.dump_pool_stats_full(osd_map, nullptr, &f, true);
      });
  } else if (what == "pg_stats") {
    without_gil_t no_gil;
    // 在当前统计映射中逐 PG 输出采样数据。
    cluster_state.with_pgmap([&](const PGMap &pg_map) {
      no_gil.acquire_gil();
      pg_map.dump_pg_stats(&f, false);
    });
  } else if (what == "pool_stats") {
    without_gil_t no_gil;
    // 按池取聚合统计，不需要重新遍历池定义。
    cluster_state.with_pgmap([&](const PGMap &pg_map) {
      no_gil.acquire_gil();
      pg_map.dump_pool_stats(&f);
    });
  } else if (what == "pg_ready") {
    // 就绪标志由接收 OSD 上报的服务端维护。
    server.dump_pg_ready(&f);
  } else if (what == "pg_progress") {
    without_gil_t no_gil;
    // 同时提供 PG 进度和就绪标志，便于模块判断统计是否已收齐。
    cluster_state.with_pgmap([&](const PGMap &pg_map) {
      no_gil.acquire_gil();
      pg_map.dump_pg_progress(&f);
      server.dump_pg_ready(&f);
    });
  } else if (what == "osd_stats") {
    without_gil_t no_gil;
    // OSD 运行统计来自 PGMap 中收集的上报数据。
    cluster_state.with_pgmap([&](const PGMap &pg_map) {
      no_gil.acquire_gil();
      pg_map.dump_osd_stats(&f, false);
    });
  } else if (what == "osd_ping_times") {
    without_gil_t no_gil;
    // 在同一统计来源读取 OSD 间的心跳时延。
    cluster_state.with_pgmap([&](const PGMap &pg_map) {
      no_gil.acquire_gil();
      pg_map.dump_osd_ping_times(&f);
    });
  } else if (what == "osd_pool_stats") {
    without_gil_t no_gil;
    int64_t poolid = -ENOENT;
    // 以当前映射仍存在的池为范围，关联统计映射中的速率数据。
    cluster_state.with_osdmap_and_pgmap([&](const OSDMap& osdmap,
					    const PGMap& pg_map) {
      no_gil.acquire_gil();
      f.open_array_section("pool_stats");
      // 逐项使用真实池编号查询，不依赖编号连续。
      for (auto &p : osdmap.get_pools()) {
        poolid = p.first;
        pg_map.dump_pool_stats_and_io_rate(poolid, osdmap, &f, nullptr);
      }
      f.close_section();
    });
  } else if (what == "health") {
    without_gil_t no_gil;
    // 取管理器已收到的健康 JSON，作为字符串交给模块解码。
    cluster_state.with_health([&](const ceph::bufferlist &health_json) {
      no_gil.acquire_gil();
      f.dump_string("json", health_json.to_str());
    });
  } else if (what == "mon_status") {
    without_gil_t no_gil;
    // 保留监视器状态的原始 JSON，读取时不重新请求监视器。
    cluster_state.with_mon_status(
        [&](const ceph::bufferlist &mon_status_json) {
      no_gil.acquire_gil();
      f.dump_string("json", mon_status_json.to_str());
    });
  } else if (what == "mgr_map") {
    without_gil_t no_gil;
    // 在受保护的管理器映射中读取活动与备用信息。
    cluster_state.with_mgrmap([&](const MgrMap &mgr_map) {
      no_gil.acquire_gil();
      mgr_map.dump(&f);
    });
  } else if (what == "mgr_ips") {
    // 地址取自本机服务端，范围只覆盖本管理器。
    entity_addrvec_t myaddrs = server.get_myaddrs();
    f.open_array_section("ips");
    std::set<std::string> did;
    // 同一 IP 可有多个协议或端口，去掉这些差异后只输出首次出现的地址。
    for (auto& i : myaddrs.v) {
      std::string ip = i.ip_only_to_str();
      if (auto [where, inserted] = did.insert(ip); inserted) {
	f.dump_string("ip", ip);
      }
    }
    f.close_section();
  } else if (what == "have_local_config_map") {
    // 让模块知道当前管理器能否使用本地配置规则。
    f.dump_bool("have_local_config_map", have_local_config_map);
  } else if (what == "active_clean_pgs"){
    without_gil_t no_gil;
    // 在同一版 PGMap 内生成过滤后的条目和全量分母。
    cluster_state.with_pgmap(
        [&](const PGMap &pg_map) {
      no_gil.acquire_gil();
      f.open_array_section("pg_stats");
      // 遍历各 PG 的上报记录，保留池号、种子与上报时的映射版本。
      for (auto &i : pg_map.pg_stat) {
        const auto state = i.second.state;
	const auto pgid_raw = i.first;
	const auto pgid = stringify(pgid_raw.m_pool) + "." + stringify(pgid_raw.m_seed);
	const auto reported_epoch = i.second.reported_epoch;
	// 同时含活动与干净两位即可入选，其他状态位可以并存。
	if (state & PG_STATE_ACTIVE && state & PG_STATE_CLEAN) {
	  f.open_object_section("pg_stat");
	  f.dump_string("pgid", pgid);
	  f.dump_string("state", pg_state_string(state));
	  f.dump_unsigned("reported_epoch", reported_epoch);
	  f.close_section();
	}
      }
      f.close_section();
      // 总数取映射中的全部 PG，不能用已筛选数组的长度代替。
      const auto num_pg = pg_map.num_pg;
      f.dump_unsigned("total_num_pgs", num_pg);
    });
  } else {
    derr << "Python module requested unknown data '" << what << "'" << dendl;
    // 未进入任何已识别分支的查询返回 Python 的 None。
    Py_RETURN_NONE;
  }

  // 统一取出根对象的新引用，供外层持有或尝试缓存。
  return f.get();
}

// 注册表已按启用、加载和强制禁用状态筛选，这里安排单个活动实例启动。
void ActivePyModules::start_one(PyModuleRef py_module)
{
  // 在集合锁内登记待启动项，与检查全部启动完成的路径互斥。
  std::lock_guard l(lock);

  const auto name = py_module->get_name();
  // 先创建原生承载对象，Python 构造函数要等工作队列执行。
  auto active_module = std::make_shared<ActivePyModule>(py_module, clog, m_thread_monitor);

  // 先记名再排队，确保初始化检查能看见尚未执行的任务。
  pending_modules.insert(name);
  // Send all python calls down a Finisher to avoid blocking
  // C++ code, and avoid any potential lock cycles.
  // 管理器队列按值持有模块定义、实例和名称，调用线程无需等待 Python 构造。
  finisher.queue(new LambdaContext([this, active_module, name, py_module](int) {
    // Delay loading in testing scenarios
    auto delay = g_conf().get_val<std::chrono::milliseconds>("mgr_module_load_delay");
    std::string delayed_module = g_conf().get_val<std::string>("mgr_module_load_delay_name");
    if ((name == delayed_module) && (delay > std::chrono::milliseconds{0})) {
      dout(4) << "Delaying load time for module '" << name
              << "' by " << delay << "..." << dendl;
      std::this_thread::sleep_for(delay);
    }
    // 在集合锁之外调用 Python 构造函数，允许构造过程访问管理器接口。
    int r = active_module->load(this);
    // 重新持锁，把结束等待和发布成功实例放在同一临界区。
    std::lock_guard l(lock);
    // 失败也要移除待启动标记，否则初始化回调会一直等候。
    pending_modules.erase(name);
    // 构造失败只记录错误，本轮不登记实例也不在此重试。
    if (r != 0) {
      derr << "Failed to run module in active mode ('" << name << "')"
           << dendl;
    } else {
      // 成功后按注册名发布实例，同名重复插入违反启动约定。
      auto em = modules.emplace(name, active_module);
      ceph_assert(em.second); // actually inserted
      // 独立线程运行长期服务入口，创建线程并不等待 serve 返回。
      active_module->thread.create(active_module->get_thread_name());
      // 为该模块建立命令和通知等运行指标。
      py_module->perf_counter_build(g_ceph_context);
      // 启动专属队列，接收后续命令和已订阅的通知。
      active_module->finisher.start();
      // 等待队列线程启动后才能取得其原生线程编号。
      active_module->finisher.on_started().wait();
      // 这里记录的是队列线程编号，服务线程编号另行传入。
      active_module->set_native_tid(active_module->finisher.get_tid());
      // 启用监控时把两个线程与同一份模块定义关联。
      if (m_thread_monitor) {
        m_thread_monitor->register_thread(active_module->get_native_tid(), 
          active_module->thread.get_tid(),
          name, py_module);
      }
    }

    // Signal when we're finally done starting up modules
    // 最后一个任务只在初始化方已留下回调时负责唤醒它。
    if (pending_modules.empty() && recheck_modules_start) {
      // 移交给管理器队列执行，避免在集合锁内直接完成初始化。
      finisher.queue(recheck_modules_start);
      // 清空已移交的指针，防止重复安排同一完成通知。
      recheck_modules_start = nullptr;
    }
  }));
}

// 将管理器事件分发给已构造且订阅该类型的模块。
void ActivePyModules::notify_all(const std::string &notify_type,
                     const std::string &notify_id)
{
  // 遍历和取队列期间阻止启动任务改动实例表。
  std::lock_guard l(lock);
  
  // invalidate api cache for this notify type
  // 即使无人订阅也先作废同名结果，代次变化会阻止在途旧值回填。
  api_cache.invalidate(notify_type);

  dout(10) << __func__ << ": notify_all " << notify_type << dendl;
  // 仅遍历已登记实例，待启动模块不会补收这一轮事件。
  for (auto& [name, module] : modules) {
    // 用注册阶段读取的 NOTIFY_TYPES 判断是否跳过当前实例。
    if (!py_module_registry.should_notify(name, notify_type)) {
      continue;
    }
    // Send all python calls down a Finisher to avoid blocking
    // C++ code, and avoid any potential lock cycles.
    dout(15) << "queuing notify (" << notify_type << ") to " << name << dendl;
    // 使用目标模块的命令队列，使通知与该模块的命令串行执行。
    Finisher& mod_finisher = py_module_registry.get_active_module_finisher(name);
    // workaround for https://bugs.llvm.org/show_bug.cgi?id=35984
    // 按值捕获共享引用及两个字符串，原事件退出后任务仍可使用它们。
    mod_finisher.queue(new LambdaContext([module=module, notify_type, notify_id]
      (int r){
        // 执行时再由实例判断是否已关闭。
        module->notify(notify_type, notify_id);
    }));
  }
}

// 为订阅集群日志的实例分别安排结构化日志回调。
void ActivePyModules::notify_all(const LogEntry &log_entry)
{
  // 持锁取得本轮已登记的接收方及其专属队列。
  std::lock_guard l(lock);

  dout(10) << __func__ << ": notify_all (clog)" << dendl;
  for (auto& [name, module] : modules) {
    // 日志使用固定订阅名，未声明该类型就跳过。
    if (!py_module_registry.should_notify(name, "clog")) {
      continue;
    }
    // Send all python calls down a Finisher to avoid blocking
    // C++ code, and avoid any potential lock cycles.
    //
    // Note intentional use of non-reference lambda binding on
    // log_entry: we take a copy because caller's instance is
    // probably ephemeral.
    dout(15) << "queuing notify (clog) to " << name << dendl;
    // 每个接收方在自己的队列上转换日志，分发线程无需进入解释器。
    Finisher& mod_finisher = py_module_registry.get_active_module_finisher(name);
    // workaround for https://bugs.llvm.org/show_bug.cgi?id=35984
    // 复制日志并保留实例引用，避免异步读取原消息中的短命对象。
    mod_finisher.queue(new LambdaContext([module=module, log_entry](int r){
      module->notify_clog(log_entry);
    }));
  }
}

// 读取模块私有键的本地值，未命中时不向监视器补查。
bool ActivePyModules::get_store(const std::string &module_name,
    const std::string &key, std::string *val) const
{
  // 先让出 GIL 再持集合锁，避免与订阅更新并发访问缓存。
  without_gil_t no_gil;
  std::lock_guard l(lock);

  // 用管理器前缀和模块名限定范围，相同相对键可由不同模块独立使用。
  const std::string global_key = PyModule::mgr_store_prefix
    + module_name + "/" + key;

  dout(4) << __func__ << " key: " << global_key << dendl;

  auto i = store_cache.find(global_key);
  // 查到空字符串也算命中，只有键不存在才返回假。
  if (i != store_cache.end()) {
    *val = i->second;
    return true;
  } else {
    return false;
  }
}

// 将已在调用方验证的跨模块请求同步转入目标实例。
std::optional<std::vector<std::byte>> ActivePyModules::dispatch_remote(
    const std::string &other_module,
    const std::string &method,
    std::span<std::byte const> pickled_args,
    std::span<std::byte const> pickled_kwargs,
    std::string *err,
    bool *crash_dump)
{
  // 这里依赖调用前目标已登记，缺失会触发断言。
  auto mod_iter = modules.find(other_module);
  ceph_assert(mod_iter != modules.end());

  // 直接借用参数字节区间，调用方须保留原始字节对象直到返回。
  return mod_iter->second->dispatch_remote(
    method, pickled_args, pickled_kwargs, err, crash_dump);
}


// 从共享模块选项表查原始配置值，区别于模块私有键值存储。
bool ActivePyModules::get_config(const std::string &module_name,
    const std::string &key, std::string *val) const
{
  // 模块名和相对选项名组成监视器配置使用的完整名称。
  const std::string global_key = "mgr/" + module_name + "/" + key;

  dout(20) << " key: " << global_key << dendl;

  // 与选项写入共用配置锁，查找和复制字符串期间值不会被替换。
  std::lock_guard lock(module_config.lock);

  auto i = module_config.config.find(global_key);
  // 命中时才写输出，缺失由上层决定是否回退。
  if (i != module_config.config.end()) {
    *val = i->second;
    return true;
  } else {
    return false;
  }
}

// 解析带可选覆盖范围的配置，并按模块声明返回 Python 值。
PyObject *ActivePyModules::get_typed_config(
  const std::string &module_name,
  const std::string &key,
  const std::string &prefix) const
{
  // 读取配置表及注册表期间不持有 GIL。
  without_gil_t no_gil;
  std::string value;
  std::string final_key;
  bool found = false;
  // 只有指定前缀才先尝试更具体的覆盖键。
  if (prefix.size()) {
    final_key = prefix + "/" + key;
    found = get_config(module_name, final_key, &value);
  }
  // 无覆盖值时再查模块通用值，已命中的空串不会触发回退。
  if (!found) {
    final_key = key;
    found = get_config(module_name, final_key, &value);
  }
  // 找到原始值后还需获取定义它的模块才能解析类型。
  if (found) {
    PyModuleRef module = py_module_registry.get_module(module_name);
    // 恢复 GIL 后才返回 Python 对象或执行类型转换。
    no_gil.acquire_gil();
    // 注册表中没有对应定义时返回 None，不能猜测选项类型。
    if (!module) {
        derr << "Module '" << module_name << "' is not available" << dendl;
        Py_RETURN_NONE;
    }
    // removing value to hide sensitive data going into mgr logs
    // leaving this for debugging purposes
    // dout(10) << __func__ << " " << final_key << " found: " << value << dendl;
    dout(10) << __func__ << " " << final_key << " found" << dendl;
    // 转换使用原始选项名，覆盖前缀只影响取值位置。
    return module->get_typed_option_value(key, value);
  }
  if (prefix.size()) {
    dout(10) << " [" << prefix << "/]" << key << " not found "
	    << dendl;
  } else {
    dout(10) << " " << key << " not found " << dendl;
  }
  // 两级查找均未命中时把默认值选择留给 Python 层。
  Py_RETURN_NONE;
}

// 按模块相对前缀批量读取可转换为文本的键值。
PyObject *ActivePyModules::get_store_prefix(const std::string &module_name,
    const std::string &prefix) const
{
  // 让出 GIL，依次获取集合锁和配置锁后再恢复 Python 操作。
  without_gil_t no_gil;
  std::lock_guard l(lock);
  std::lock_guard lock(module_config.lock);
  no_gil.acquire_gil();

  // 区分模块根前缀和实际筛选前缀，返回键只去掉前者。
  const std::string base_prefix = PyModule::mgr_store_prefix
                                    + module_name + "/";
  const std::string global_prefix = base_prefix + prefix;
  dout(4) << __func__ << " prefix: " << global_prefix << dendl;

  PyFormatter f;
  // 从首个不小于前缀的键起扫描，一旦离开连续匹配区间就停止。
  for (auto p = store_cache.lower_bound(global_prefix);
       p != store_cache.end() && p->first.find(global_prefix) == 0; ++p) {
    // 用显式字节长度解码，值中包含零字节也不会被提前截断。
    PyObject *value = PyUnicode_FromStringAndSize(
      p->second.c_str(), p->second.size());
    // 单项无法转换为 Unicode 时跳过该键，保留其他有效结果。
    if (!value) {
      dout(1) << __func__ << " skipping key " << p->first
              << " due to PyUnicode_FromStringAndSize failure" << dendl;
      // 清掉本项异常，避免后续字典构造携带未处理的错误。
      PyErr_Clear();
      continue;
    }
    // 保留调用者提供的相对前缀，使返回键可直接再用于单键读取。
    f.dump_pyobject(p->first.substr(base_prefix.size()).c_str(), value);
  }
  return f.get();
}

// 先改模块存储缓存，再提交对应的监视器键值命令。
void ActivePyModules::set_store(const std::string &module_name,
    const std::string &key, const std::optional<std::string>& val)
{
  // 读写采用同一个完整键，删除也限于本模块命名空间。
  const std::string global_key = PyModule::mgr_store_prefix
                                   + module_name + "/" + key;

  Command set_cmd;
  {
    // 持集合锁串接本地变更和命令提交，订阅更新可在解锁后进入。
    std::lock_guard l(lock);

    // NOTE: this isn't strictly necessary since we'll also get an MKVData
    // update from the mon due to our subscription *before* our command is acked.
    // 可选值存在就写入，包括空字符串，只有缺省才删除。
    if (val) {
      store_cache[global_key] = *val;
    } else {
      store_cache.erase(global_key);
    }

    std::ostringstream cmd_json;
    JSONFormatter jf;
    jf.open_object_section("cmd");
    // 监视器端按同一条件选择设置或删除，删除命令无需携带值。
    if (val) {
      jf.dump_string("prefix", "config-key set");
      jf.dump_string("key", global_key);
      jf.dump_string("val", *val);
    } else {
      jf.dump_string("prefix", "config-key del");
      jf.dump_string("key", global_key);
    }
    jf.close_section();
    jf.flush(cmd_json);
    // 这里只发起命令，结果由命令对象接收。
    set_cmd.run(&monc, cmd_json.str());
  }
  // 释放集合锁后等待应答，允许先到达的键值订阅更新缓存。
  set_cmd.wait();

  // 失败只记日志，既不回滚先前的本地修改，也不在这里重试。
  if (set_cmd.r != 0) {
    // config-key set will fail if mgr's auth key has insufficient
    // permission to set config keys
    // FIXME: should this somehow raise an exception back into Python land?
    dout(0) << "`config-key set " << global_key << " " << val << "` failed: "
      << cpp_strerror(set_cmd.r) << dendl;
    dout(0) << "mon returned " << set_cmd.r << ": " << set_cmd.outs << dendl;
  }
}

// 经配置子系统设置或删除模块选项，保留监视器返回的错误说明。
std::pair<int, std::string> ActivePyModules::set_config(
  const std::string &module_name,
  const std::string &key,
  const std::optional<std::string>& val)
{
  // 配置写入路径在命令成功后才同步选项表，与存储缓存的提前修改不同。
  return module_config.set_config(&monc, module_name, key, val);
}

// 为管理器信标收集已发布的服务地址。
std::map<std::string, std::string> ActivePyModules::get_services() const
{
  std::map<std::string, std::string> result;
  // 与设置地址共用集合锁，确保借用视图复制完成前字符串不被改写。
  std::lock_guard l(lock);
  // 每个实例最多贡献一个以模块名索引的地址。
  for (const auto& [name, module] : modules) {
    const std::string_view svc_str = module->get_uri();
    // 省略空地址，之前公布过的服务也可借此从新快照消失。
    if (!svc_str.empty()) {
      result.emplace(name, svc_str);
    }
  }

  return result;
}

// 应用管理器转交的监视器键值订阅批次。
void ActivePyModules::update_kv_data(
  const std::string prefix,
  bool incremental,
  const std::map<std::string, std::optional<bufferlist>, std::less<>>& data)
{
  // 整批持锁，防止读取者看到清除旧范围后尚未填入新值的状态。
  std::lock_guard l(lock);
  bool do_config = false;
  // 全量更新先清空该前缀的旧键，增量更新保留未提及的键。
  if (!incremental) {
    dout(10) << "full update on " << prefix << dendl;
    // 利用有序表定位本次订阅覆盖的连续范围。
    auto p = store_cache.lower_bound(prefix);
    while (p != store_cache.end() && p->first.find(prefix) == 0) {
      dout(20) << " rm prior " << p->first << dendl;
      // 以删除操作返回的后继继续遍历，不触碰其他前缀。
      p = store_cache.erase(p);
    }
  } else {
    dout(10) << "incremental update on " << prefix << dendl;
  }
  // 消息携带完整键名，逐项覆盖或删除本地副本。
  for (auto& i : data) {
    // 有缓冲区即代表设置，空缓冲区与删除标记不同。
    if (i.second) {
      dout(20) << " set " << i.first << " = " << i.second->to_str() << dendl;
      store_cache[i.first] = i.second->to_str();
    } else {
      dout(20) << " rm " << i.first << dendl;
      store_cache.erase(i.first);
    }
    // 仅当本批数据实际含配置键时才标记需要重建规则。
    if (i.first.find("config/") == 0) {
      do_config = true;
    }
  }
  // 同一批内多个配置变更合并为一次重建。
  if (do_config) {
    _refresh_config_map();
  }
}

// 将当前键值缓存中的内建配置重新解析为实体规则。
void ActivePyModules::_refresh_config_map()
{
  dout(10) << dendl;
  // 先丢弃旧规则，让已从缓存移除的选项不再参与匹配。
  config_map.clear();
  // 从配置前缀的下界起只扫描连续的配置键。
  for (auto p = store_cache.lower_bound("config/");
       p != store_cache.end() && p->first.find("config/") == 0;
       ++p) {
    // 去掉七字节的配置命名空间，得到待解析的作用域和选项名。
    string key = p->first.substr(7);
    // 排除模块选项，本地跨实体查询只支持内建定义。
    if (key.find("mgr/") == 0) {
      // NOTE: for now, we ignore module options.  see also ceph_foreign_option_get().
      continue;
    }
    string value = p->second;
    string name;
    string who;
    // 拆出选项名和生效对象，供配置规则匹配使用。
    config_map.parse_key(key, &name, &who);

    // 将原始值加入规则表，借助全局定义查找选项的类型等信息。
    config_map.add_option(
      g_ceph_context, name, who, value,
      [&](const std::string& name) {
	return  g_conf().find_option(name);
      });
  }
}

// 把无标签路径的查找与样本提取分开，历史和最新值查询共用这条路径。
PyObject* ActivePyModules::with_unlabled_perf_counters(
    std::function<void(PerfCounterInstance& counter_instance, PerfCounterType& counter_type, PyFormatter& f)> fct,
    const std::string &svc_name,
    const std::string &svc_id,
    const std::string &path) const
{
  PyFormatter f;
  // 预先建立以完整路径命名的数组，缺少实例或计数器时仍返回空数组。
  f.open_array_section(path);
  {
    // 放开 GIL 后先取集合锁，再按守护进程键寻找样本来源。
    without_gil_t no_gil;
    std::lock_guard l(lock);
    auto metadata = daemon_state.get(DaemonKey{svc_name, svc_id});
    // 仅在守护进程仍有状态记录时访问其计数器。
    if (metadata) {
      // 实例锁保护样本与类型表，防止上报更新插入两次读取之间。
      std::lock_guard l2(metadata->lock);
      // 完整路径命中后才按相同键提取样本和类型。
      if (metadata->perf_counters.instances.count(path)) {
        auto counter_instance = metadata->perf_counters.instances.at(path);
        auto counter_type = metadata->perf_counters.types.at(path);
        // 持有实例锁期间短暂恢复 GIL，提取回调只能填充结果，不能再等其他锁。
        with_gil(no_gil, [&] {
          fct(counter_instance, counter_type, f);
        });
      } else {
        dout(4) << "Missing counter: '" << path << "' ("
		<< svc_name << "." << svc_id << ")" << dendl;
        dout(20) << "Paths are:" << dendl;
        for (const auto &i : metadata->perf_counters.instances) {
          dout(20) << i.first << dendl;
        }
      }
    } else {
      dout(4) << "No daemon state for " << svc_name << "." << svc_id << ")"
              << dendl;
    }
  }
  // 离开锁作用域并恢复 GIL 后结束数组。
  f.close_section();
  return f.get();
}

// Holds a list of label pairs for a counter, [(level, shallow), (pooltype, replicated)]
// 标签名和值均借用原字符串存储，只在当前查询或遍历期间使用。
typedef std::vector<pair<std::string_view, std::string_view>> perf_counter_label_pairs;

// 将模块提交的分组名和标签解析为守护进程实际使用的计数器路径。
PyObject* ActivePyModules::with_perf_counters(
    std::function<void(
	PerfCounterInstance &counter_instance,
	PerfCounterType &counter_type,
	PyFormatter& f)> fct,
    const std::string& svc_name,
    const std::string& svc_id,
    std::string_view counter_name,
    std::string_view sub_counter_name,
    const perf_counter_label_pairs& labels) const
{
  PyFormatter f;
  /*
    The resolved counter path, they are of the format
    <counter_name>.<sub_counter_name> If the counter name has labels, then they
    are segregated via NULL delimters.

    Eg:
      - labeled counter:
        "osd_scrub_sh_repl^@level^@shallow^@pooltype^@replicated^@.successful_scrubs_elapsed"
      - unlabeled counter: "osd.stat_bytes"
  */
  std::string resolved_path;
  // 返回数组以主名为键，内部查找另用含子项的完整路径。
  Formatter::ArraySection perf_counter_value_section(f, counter_name);

  // Construct the resolved path
  // 无标签时直接用点连接主名和子项。
  if (labels.empty()) {
    resolved_path =
	std::string(counter_name) + "." + std::string(sub_counter_name);
  } else {
    // 在副本上整理标签，避免改变调用方提供的顺序。
    perf_counter_label_pairs perf_counter_labels = labels;
    // 用计数器库的编码规则把标签嵌入主名，保留内部零字节。
    std::string counter_name_with_labels = ceph::perf_counters::detail::create(
	counter_name.data(), perf_counter_labels.data(),
	perf_counter_labels.data() + perf_counter_labels.size());
    // 编码完成后再追加子项，避免把子项误当成标签内容。
    resolved_path = std::string(counter_name_with_labels) + "." +
		    std::string(sub_counter_name);
  }

  {
    // 先让出 GIL 再按集合、守护进程的顺序加锁。
    without_gil_t no_gil;
    std::lock_guard l(lock);
    // 按类型和标识查找样本来源，缺失时保持结果数组为空。
    auto metadata = daemon_state.get(DaemonKey{svc_name, svc_id});
    if (metadata) {
      // 在同一实例锁内匹配编码路径和对应的类型说明。
      std::lock_guard l2(metadata->lock);
      // 只有标签组合和子项都匹配才提取样本。
      if (metadata->perf_counters.instances.count(resolved_path)) {
	auto counter_instance =
	    metadata->perf_counters.instances.at(resolved_path);
	auto counter_type = metadata->perf_counters.types.at(resolved_path);
	// 持锁回调只在恢复 GIL 后执行，不能在其中反向等待其他原生锁。
	with_gil(no_gil, [&] { fct(counter_instance, counter_type, f); });
      } else {
	dout(4) << fmt::format(
		       "Missing counter: '{}' ({}.{})", resolved_path, svc_name,
		       svc_id)
		<< dendl;
	dout(20) << "Paths are:" << dendl;
	for (const auto& i : metadata->perf_counters.instances) {
	  dout(20) << i.first << dendl;
	}
      }
    } else {
      dout(4) << fmt::format("No daemon state for {}.{}", svc_name, svc_id)
	      << dendl;
    }
  }
  return f.get();
}

// 提取环形缓冲区仍保留的历史点，每个样本对应一个子数组。
PyObject* ActivePyModules::get_unlabeled_counter_python(
    const std::string &svc_name,
    const std::string &svc_id,
    const std::string &path)
{
  auto extract_counters = [](
      PerfCounterInstance& counter_instance,
      PerfCounterType& counter_type,
      PyFormatter& f)
  {
    // 长期平均类型保留累计和与次数，调用方可据此自行计算区间均值。
    if (counter_type.type & PERFCOUNTER_LONGRUNAVG) {
      const auto &avg_data = counter_instance.get_data_avg();
      // 依次输出采样时间的秒值、累计和及计数，避免提前取整求均值。
      for (const auto &datapoint : avg_data) {
        f.open_array_section("datapoint");
        f.dump_float("t", datapoint.t);
        f.dump_unsigned("s", datapoint.s);
        f.dump_unsigned("c", datapoint.c);
        f.close_section();
      }
    } else {
      // 普通类型只有时间和原始值，值的单位由计数器定义决定。
      const auto &data = counter_instance.get_data();
      // 按缓冲区顺序写入，单个实例最多保留二十个点。
      for (const auto &datapoint : data) {
        f.open_array_section("datapoint");
        f.dump_float("t", datapoint.t);
        f.dump_unsigned("v", datapoint.v);
        f.close_section();
      }
    }
  };
  // 把提取函数交给统一查找路径，未命中不调用它。
  return with_unlabled_perf_counters(extract_counters, svc_name, svc_id, path);
}

// 返回无标签计数器的末尾样本，不额外嵌套历史点数组。
PyObject* ActivePyModules::get_latest_unlabeled_counter_python(
    const std::string &svc_name,
    const std::string &svc_id,
    const std::string &path)
{
  auto extract_latest_counters = [](
      PerfCounterInstance& counter_instance,
      PerfCounterType& counter_type,
      PyFormatter& f)
  {
    // 先判断类型以选择实际保存数据的环形缓冲区。
    if (counter_type.type & PERFCOUNTER_LONGRUNAVG) {
      // 取最后一个平均样本，依赖对应缓冲区已有采样。
      const auto &datapoint = counter_instance.get_latest_data_avg();
      f.dump_float("t", datapoint.t);
      f.dump_unsigned("s", datapoint.s);
      f.dump_unsigned("c", datapoint.c);
    } else {
      // 普通样本只返回时间和数值。
      const auto &datapoint = counter_instance.get_latest_data();
      f.dump_float("t", datapoint.t);
      f.dump_unsigned("v", datapoint.v);
    }
  };
  // 复用完整路径查询，结果仍以路径为键。
  return with_unlabled_perf_counters(extract_latest_counters, svc_name, svc_id, path);
}

// 对指定标签组合只返回最近一次采样。
PyObject* ActivePyModules::get_latest_counter_python(
    const std::string& svc_name,
    const std::string& svc_id,
    std::string_view counter_name,
    std::string_view sub_counter_name,
    const perf_counter_label_pairs& labels)
{
  auto extract_latest_counters = [](PerfCounterInstance& counter_instance,
				    PerfCounterType& counter_type,
				    PyFormatter& f) {
    // 长期平均样本保留求和与计数两个分量，避免提前相除。
    if (counter_type.type & PERFCOUNTER_LONGRUNAVG) {
      const auto& datapoint = counter_instance.get_latest_data_avg();
      f.dump_float("t", datapoint.t);
      f.dump_unsigned("s", datapoint.s);
      f.dump_unsigned("c", datapoint.c);
    } else {
      // 普通样本取缓冲区末项，时间按秒传给 Python。
      const auto& datapoint = counter_instance.get_latest_data();
      f.dump_float("t", datapoint.t);
      f.dump_unsigned("v", datapoint.v);
    }
  };
  // 由公共路径解析器把主名、标签和子名合并后再查找。
  return with_perf_counters(
      extract_latest_counters, svc_name, svc_id, counter_name, sub_counter_name,
      labels);
}

// 生成旧版计数器定义表，按守护进程和无标签路径组织。
PyObject* ActivePyModules::get_unlabeled_perf_schema_python(
    const std::string &svc_type,
    const std::string &svc_id)
{
  // 放开 GIL 后持集合锁选择守护进程，具体计数器另受实例锁保护。
  without_gil_t no_gil;
  std::lock_guard l(lock);

  DaemonStateCollection daemons;

  // 未指定类型就选择全部实例，即使另给了标识也不缩小范围。
  if (svc_type == "") {
    daemons = daemon_state.get_all();
  } else if (svc_id.empty()) {
    // 仅给类型时枚举该服务的所有实例。
    daemons = daemon_state.get_by_service(svc_type);
  } else {
    auto key = DaemonKey{svc_type, svc_id};
    // so that the below can be a loop in all cases
    // 类型和标识齐全时只查一个实例，找不到则保留空集合。
    auto got = daemon_state.get(key);
    if (got != nullptr) {
      daemons[key] = got;
    }
  }

  // 创建 Python 根容器时临时取回 GIL，随后让出它以等待实例锁。
  auto f = with_gil(no_gil, [&] {
    return PyFormatter();
  });
  // 没有匹配实例时保留空字典。
  if (!daemons.empty()) {
    // 每轮锁住一个实例，按其完整守护进程名建立独立分区。
    for (auto& [key, state] : daemons) {
      std::lock_guard l(state->lock);
      // 在该实例的计数器表稳定时恢复 GIL 执行转换。
      with_gil(no_gil, [&, key=ceph::to_string(key), state=state] {
        Formatter::ObjectSection daemon_section{f, key};
        // 以实际存在的样本路径为准查找对应定义。
        for (auto ctr_inst_iter : state->perf_counters.instances) {
          const auto &counter_name = ctr_inst_iter.first;

	  // Ignore labeled counters. The perf schema format below can not
	  // accomodate counters with labels. A new representation format is
	  // requried to do support this.
	  auto labels = ceph::perf_counters::key_labels(counter_name);
	  // 有任一标签就跳过该路径，防止不同维度挤入旧结构。
	  if (labels.begin() != labels.end()) {
	    continue;
	  }

	  Formatter::ObjectSection counter_section{f, counter_name};
	  // 从类型表提取说明、类型位、优先级和单位，供调用方解释原始值。
	  auto type = state->perf_counters.types[counter_name];
          f.dump_string("description", type.description);
          // 仅为有简称的定义增加简称字段。
          if (!type.nick.empty()) {
            f.dump_string("nick", type.nick);
          }
          f.dump_unsigned("type", type.type);
          f.dump_unsigned("priority", type.priority);
          f.dump_unsigned("units", type.unit);
        }
      });
    }
  } else {
    dout(4) << __func__ << ": No daemon state found for "
              << svc_type << "." << svc_id << ")" << dendl;
  }
  return f.get();
}

// 生成支持标签的分组定义，让一个主名下的多组标签共用数组。
PyObject* ActivePyModules::get_perf_schema_python(
    const std::string& svc_type,
    const std::string& svc_id)
{
  // 先释放 GIL 再获取集合锁，稍后逐实例读取类型和样本索引。
  without_gil_t no_gil;
  std::lock_guard l(lock);

  DaemonStateCollection daemons;

  // 类型为空时选择全体守护进程。
  if (svc_type == "") {
    daemons = daemon_state.get_all();
  } else if (svc_id.empty()) {
    // 类型非空但标识为空时只筛选服务类型。
    daemons = daemon_state.get_by_service(svc_type);
  } else {
    auto key = DaemonKey{svc_type, svc_id};
    // so that the below can be a loop in all cases
    // 指定单个实例时只把成功查到的记录加入遍历集合。
    auto got = daemon_state.get(key);
    if (got != nullptr) {
      daemons[key] = got;
    }
  }

  // 创建结果字典时短暂恢复 GIL，避免带着它等待下一把实例锁。
  auto f = with_gil(no_gil, [&] { return PyFormatter(); });

  // 同组中的各子项复用同一套定义输出规则。
  auto dump_sub_counter_information = [](PyFormatter *f, PerfCounterType type) {
    // Labels can also have "." in them, eg (notice, client.4620):
    // "mds_client_metrics-cephfs^@client^@client.4620^@rank^@0^@.avg_metadata_latency"
    // Hence search for the last occurence of "." to get sub counter name
    // 标签值也可能含点，只从最后一个点之后截取子项名称。
    size_t pos = type.path.rfind('.');
    std::string sub_counter_name = type.path.substr(pos + 1, type.path.length());
    Formatter::ObjectSection counter_section{*f, sub_counter_name};
    f->dump_string("description", type.description);
    // 简称可省略，数值类型、优先级和单位随定义一同输出。
    if (!type.nick.empty()) {
      f->dump_string("nick", type.nick);
    }
    f->dump_unsigned("type", type.type);
    f->dump_unsigned("priority", type.priority);
    f->dump_unsigned("units", type.unit);
  };

  // 创建一组标签及其首个子项，保留对象作用域以便后续子项追加。
  auto dump_counter_with_labels = [&dump_sub_counter_information](
  		      PyFormatter *f, auto key_labels,
  		      auto type,
  		      std::optional<Formatter::ObjectSection>& counter_object_section,
  		      std::optional<Formatter::ObjectSection>& counters_section) {
    // 在主名数组中为本组标签新建一个对象。
    counter_object_section.emplace(*f, "");  // counter should be enclosed by array

    // 把标签对展开为字典，无标签路径也会得到空字典。
    for (Formatter::ObjectSection labels_section{*f, "labels"};
      const auto &label : key_labels) {
      f->dump_string(label.first, label.second);
    }

    // 保持子项容器开放，直到分组改变或当前守护进程遍历结束。
    counters_section.emplace(*f, "counters");
    dump_sub_counter_information(f, type);
  };

  // 缺少匹配的守护进程时直接保留空结果。
  if (!daemons.empty()) {
    // 每台守护进程重新建立分组状态，避免同名计数器跨实例合并。
    for (auto &[key, state] : daemons) {
      // 持实例锁稳定路径字符串，下面的标签视图会跨迭代借用它们。
      std::lock_guard l(state->lock);
      with_gil(no_gil, [&, key = ceph::to_string(key), state = state] {
	// 保存用于比较的主名和标签，决定下一条定义写入哪一层。
	std::string key_name, prev_key_name;
	perf_counter_label_pairs prev_key_labels;
	Formatter::ObjectSection counter_section{
	    f, key.c_str()};  // Main Object Section
	// 三层可选作用域分别控制主名数组、标签组对象和子项字典的关闭。
	std::optional<Formatter::ArraySection> array_section;
	std::optional<Formatter::ObjectSection> counter_object_section;
	std::optional<Formatter::ObjectSection> counters_section;

	// 按实例表的遍历顺序组织相邻路径，逐项查找其类型定义。
	for (const auto &[counter_name_with_labels, _] :
	     state->perf_counters.instances) {
	  /*
              The path of the counter can either be:
                - labeled counter path: "osd_scrub_sh_repl^@level^@shallow^@pooltype^@replicated^@.successful_scrubs_elapsed"
                - unlabeled counter path: "osd.stat_bytes"

              For the above counters:
                - key_names are: 'osd_scrub_sh_repl' and 'osd'
                - counter names are: 'successful_scrubs_elapsed' and 'stat_bytes'

          */
	  auto type = state->perf_counters.types[counter_name_with_labels];

	  // create a vector of labels i.e [(level, shallow), (pooltype, replicated)]
	  perf_counter_label_pairs key_labels;
	  // 从内部编码路径解出标签，过滤空标签名后再参与分组。
	  auto labels =
	      ceph::perf_counters::key_labels(counter_name_with_labels);
	  std::copy_if(
	      labels.begin(), labels.end(), std::back_inserter(key_labels),
	      [](const auto &label) { return !label.first.empty(); });

	  // Extract the key names from the counter path, these key names form
	  // the main object section for their counters
	  // 无标签时去掉末尾的子项名得到分组主名。
	  if (key_labels.empty()) {
	    size_t pos = counter_name_with_labels.rfind('.');
	    key_name = counter_name_with_labels.substr(0, pos);  // key_name, osd
	  } else {
	    // key_name, osd_scrub_sh_repl
	    // 含标签时由编码工具取出第一个分隔符之前的主名。
	    key_name = std::string(ceph::perf_counters::key_name(counter_name_with_labels));
	  }

	  /*
            Construct a schema in the following format
            {
              "osd": [
                {
                  "labels": {},
                  "counters":{
                    "stat_byte": {
                      "description": "",
                      "nick": "",
                      ...
                    }
                  }
                }
              ],
              "osd_scrub_sh_repl":[
                {
                  "labels": {                         <---- 'label' section
                    "level": "shallow",
                    "pooltype": "replicated"
                  },
                  "counters":{                        <---- 'counters' section
                    "successful_scrubs_elapsed":{     <---- 'sub counter' section
                      "description": "",
                      "nick": "",
                      ...
                    }
                  }
                }                                     <---- 'counter object' close
              ]
            }
          */

	  // 切换主名时先从内向外结束上一组，再替换主名数组。
	  if (prev_key_name != key_name) {
	    counters_section.reset();
	    counter_object_section.reset();
	    // 记录新主名及其首组标签，供后续迭代比较。
	    prev_key_name = key_name;
	    prev_key_labels = key_labels;
	    array_section.emplace(f, key_name);
	    // 以当前路径创建新数组的第一组及第一个子项。
	    dump_counter_with_labels(&f, key_labels, type, counter_object_section, counters_section);
	  } else if (
	      prev_key_name == key_name && prev_key_labels == key_labels) {
	    // 主名和保存的标签都相同时，直接向当前子项字典追加定义。
	    dump_sub_counter_information(&f, type);
	  } else if (
	      prev_key_name == key_name && prev_key_labels != key_labels) {
	    // 同一主名下标签不匹配时只结束内层对象，保留数组。
	    counters_section.reset();
	    counter_object_section.reset();
	    // 此分支新开标签组但没有更新比较用的标签，下一项仍与首组比较。
	    dump_counter_with_labels(&f, key_labels, type, counter_object_section, counters_section);
	  } else {
	    dout(4)
		<< fmt::format(
		       "{} unable to create perf schema, not a valid condition",
		       __func__)
		<< dendl;
	  }
	}
      });
    }
  } else {
    dout(4) << fmt::format(
		   "{}: No daemon state found for  {}.{}", __func__, svc_type,
		   svc_id)
	    << dendl;
  }
  return f.get();
}

// 从编译期版本常量组合模块可读取的 RocksDB 版本。
PyObject* ActivePyModules::get_rocksdb_version()
{
  std::string version = std::to_string(ROCKSDB_MAJOR) + "." +
                        std::to_string(ROCKSDB_MINOR) + "." +
                        std::to_string(ROCKSDB_PATCH);

  return PyUnicode_FromString(version.c_str());
}

// 为需要复用全局 Ceph 上下文的 Python 绑定构造胶囊。
PyObject *ActivePyModules::get_context()
{
  // 等待集合锁时让出 GIL，锁守卫返回后再调用 Python 接口。
  auto l = without_gil([&] {
    return std::lock_guard(lock);
  });
  // Construct a capsule containing ceph context.
  // Not incrementing/decrementing ref count on the context because
  // it's the global one and it has process lifetime.
  // 全局上下文寿命覆盖胶囊，不注册释放底层指针的析构回调。
  auto capsule = PyCapsule_New(g_ceph_context, nullptr, nullptr);
  return capsule;
}

// 通过指定模块中的包装类，把原生对象指针交给 Python 实例。
/**
 * Helper for our wrapped types that take a capsule in their constructor.
 */
PyObject *construct_with_capsule(
    const std::string &module_name,
    const std::string &clsname,
    void *wrapped)
{
  // Look up the OSDMap type which we will construct
  // 在当前解释器按名称导入包装类所在模块。
  PyObject *module = PyImport_ImportModule(module_name.c_str());
  // 导入失败先提取 Python 异常，后续断言要求模块必须存在。
  if (!module) {
    derr << "Failed to import python module:" << dendl;
    derr << handle_pyerror(true, module_name,
			   "construct_with_capsule "s + module_name + " " + clsname) << dendl;
  }
  ceph_assert(module);

  // 以类名获取构造入口，返回的新引用在实例创建后释放。
  PyObject *wrapper_type = PyObject_GetAttrString(
      module, (const char*)clsname.c_str());
  // 找不到包装类时记录具体调用位置，随后由断言终止该路径。
  if (!wrapper_type) {
    derr << "Failed to get python type:" << dendl;
    derr << handle_pyerror(true, module_name,
			   "construct_with_capsule "s + module_name + " " + clsname) << dendl;
  }
  ceph_assert(wrapper_type);

  // Construct a capsule containing an OSDMap.
  // 胶囊本身没有析构回调，底层对象的释放依赖接收端包装类。
  auto wrapped_capsule = PyCapsule_New(wrapped, nullptr, nullptr);
  ceph_assert(wrapped_capsule);

  // Construct the python OSDMap
  // 用单参数元组传递胶囊，包装实例从中提取原生指针。
  auto pArgs = PyTuple_Pack(1, wrapped_capsule);
  auto wrapper_instance = PyObject_CallObject(wrapper_type, pArgs);
  // 构造失败时提取异常并触发断言，没有可返回的降级对象。
  if (wrapper_instance == nullptr) {
    derr << "Failed to construct python OSDMap:" << dendl;
    derr << handle_pyerror(true, module_name,
			   "construct_with_capsule "s + module_name + " " + clsname) << dendl;
  }
  ceph_assert(wrapper_instance != nullptr);
  // 清理元组和胶囊各自的引用，包装实例单独持有返回引用。
  Py_DECREF(pArgs);
  Py_DECREF(wrapped_capsule);

  // 不再需要导入模块和包装类的临时引用。
  Py_DECREF(wrapper_type);
  Py_DECREF(module);

  return wrapper_instance;
}

// 为需要计算映射变化的模块提供可独立操作的 OSDMap 副本。
PyObject *ActivePyModules::get_osdmap()
{
  // 复制映射时不占用 GIL，避免等待映射访问权时阻塞解释器。
  auto newmap = without_gil([&] {
    OSDMap *newmap = new OSDMap;
    // 在源映射的访问窗口内完成复制，避免把回调参数地址传给 Python。
    cluster_state.with_osdmap([&](const OSDMap& o) {
      newmap->deepish_copy_from(o);
    });
    return newmap;
  });
  // 恢复 GIL 后交给包装对象，后者析构时删除原生映射。
  return construct_with_capsule("mgr_module", "OSDMap", (void*)newmap);
}

// 为指定实体解析内建选项，按启动时的订阅能力选择查询来源。
PyObject *ActivePyModules::get_foreign_config(
  const std::string& who,
  const std::string& name)
{
  dout(10) << "ceph_foreign_option_get " << who << " " << name << dendl;

  // NOTE: for now this will only work with build-in options, not module options.
  // 先取得内建定义，远端文本和本地默认值都要按此类型转换。
  const Option *opt = g_conf().find_option(name);
  // 未知选项直接抛出键错误，不尝试把模块私有选项当内建配置。
  if (!opt) {
    dout(4) << "ceph_foreign_option_get " << name << " not found " << dendl;
    PyErr_Format(PyExc_KeyError, "option not found: %s", name.c_str());
    return nullptr;
  }

  // If the monitors are not yet running pacific, we cannot rely on our local
  // ConfigMap
  // 启动时无法保证配置订阅完整时，通过监视器查询目标实体。
  if (!have_local_config_map) {
    dout(20) << "mon cluster wasn't pacific when we started: falling back to 'config get'"
	     << dendl;
    // 发命令和等待应答期间让出 GIL。
    without_gil_t no_gil;
    Command cmd;
    {
      // 集合锁只覆盖命令发起阶段，等待期间允许缓存更新。
      std::lock_guard l(lock);
      cmd.run(
	&monc,
	"{\"prefix\": \"config get\","s +
	"\"who\": \""s + who + "\","s +
	"\"key\": \""s + name + "\"}");
    }
    // 等待命令结束后才读取应答缓冲区。
    cmd.wait();
    dout(10) << "ceph_foreign_option_get (mon command) " << who << " " << name << " = "
	     << cmd.outbl.to_str() << dendl;
    no_gil.acquire_gil();
    // 此路径直接按选项类型解释应答正文，没有单独判断命令返回码。
    return get_python_typed_option_value(opt->type, cmd.outbl.to_str());
  }

  // mimic the behavor of mon/ConfigMonitor's 'config get' command
  EntityName entity;
  // 先尝试完整实体名，再补一个点兼容只有实体类型的写法。
  if (!entity.from_str(who) &&
      !entity.from_str(who + ".")) {
    dout(5) << "unrecognized entity '" << who << "'" << dendl;
    // 两种形式都不能解析时向 Python 抛出键错误。
    PyErr_Format(PyExc_KeyError, "invalid entity: %s", who.c_str());
    return nullptr;
  }

  // 让出 GIL 后锁定本地配置规则，避免与订阅重建交错。
  without_gil_t no_gil;
  lock.lock();

  // FIXME: this is super inefficient, since we generate the entire daemon
  // config just to extract one value from it!

  std::map<std::string,std::string,std::less<>> config;
  // 使用当前 CRUSH 视图计算生效配置，按实体再筛选所需选项。
  cluster_state.with_osdmap([&](const OSDMap &osdmap) {
      std::map<string,string> crush_location;
      string device_class;
      // 只有 OSD 需要额外匹配设备位置和设备类别。
      if (entity.is_osd()) {
	// 获取从设备到上层桶的完整位置，供带位置限制的配置匹配。
	osdmap.crush->get_full_location(who, &crush_location);
	int id = atoi(entity.get_id().c_str());
	// 用数值 OSD 编号查设备类，没有类别时保持空字符串。
	const char *c = osdmap.crush->get_item_class(id);
	if (c) {
	  device_class = c;
	}
	dout(10) << __func__ << " crush_location " << crush_location
		 << " class " << device_class << dendl;
      }

      // 综合实体、位置、拓扑和类别生成该实体的整张有效配置表。
      config = config_map.generate_entity_map(
	entity,
	crush_location,
	osdmap.crush.get(),
	device_class);
    });

  // get a single value
  string value;
  auto p = config.find(name);
  // 优先使用规则匹配出的显式值。
  if (p != config.end()) {
    value = p->second;
  } else {
    // 没有匹配项时，非客户端实体优先采用已定义的守护进程默认值。
    if (!entity.is_client() &&
	opt->daemon_value != Option::value_t{}) {
      value = Option::to_str(opt->daemon_value);
    } else {
      // 客户端或没有专用默认值的守护进程使用通用默认值。
      value = Option::to_str(opt->value);
    }
  }

  dout(10) << "ceph_foreign_option_get (configmap) " << who << " " << name << " = "
	   << value << dendl;
  // 值已复制到本地字符串，先释放集合锁再恢复 GIL 做类型转换。
  lock.unlock();
  no_gil.acquire_gil();
  return get_python_typed_option_value(opt->type, value);
}

// 将模块提交的完整健康快照纳入管理器报告。
void ActivePyModules::set_health_checks(const std::string& module_name,
				  health_check_map_t&& checks)
{
  bool changed = false;

  // 用集合锁串行化实例查找、旧值比较和新快照替换。
  lock.lock();
  auto p = modules.find(module_name);
  // 只接受已登记实例的检查，找不到模块时不会触发上报。
  if (p != modules.end()) {
    // 移交整张检查表，由实例比较新旧内容决定是否有变化。
    changed = p->second->set_health_checks(std::move(checks));
  }
  // 在调度服务端任务之前解锁，避免与报告读取模块状态的锁顺序成环。
  lock.unlock();

  // immediately schedule a report to be sent to the monitors with the new
  // health checks that have changed. This is done asynchronusly to avoid
  // blocking python land. ActivePyModules::lock needs to be dropped to make
  // lockdep happy:
  //
  //   send_report callers: DaemonServer::lock -> PyModuleRegistery::lock
  //   active_start: PyModuleRegistry::lock -> ActivePyModules::lock
  //
  // if we don't release this->lock before calling schedule_tick a cycle is
  // formed with the addition of ActivePyModules::lock -> DaemonServer::lock.
  // This is still correct as send_report is run asynchronously under
  // DaemonServer::lock.
  // 内容相同就沿用原有周期，变化时把下一次 tick 调到零秒后。
  if (changed)
    // 这里只安排定时任务，实际发送仍受服务端 PG 就绪判断约束。
    server.schedule_tick(0);
}

// 在模块命令队列执行阶段，按注册命令的归属定位目标实例。
int ActivePyModules::handle_command(
  const ModuleCommand& module_command,
  const MgrSession& session,
  const cmdmap_t &cmdmap,
  const bufferlist &inbuf,
  std::stringstream *ds,
  std::stringstream *ss)
{
  // 集合锁保护实例表查找，不跨越 Python 命令执行。
  lock.lock();
  auto mod_iter = modules.find(module_command.module_name);
  // 找不到所属模块时写状态说明，解锁后返回不存在错误。
  if (mod_iter == modules.end()) {
    *ss << "Module '" << module_command.module_name << "' is not available";
    lock.unlock();
    return -ENOENT;
  }

  // 解锁后仍使用该迭代器，依赖已登记实例在调用期间保持有效。
  lock.unlock();
  // 把原请求会话、命令字段和输入正文交给实例，两个输出流由上层用于回复。
  return mod_iter->second->handle_command(module_command, session, cmdmap,
                                          inbuf, ds, ss);
}

// 为服务端本轮报告收集各活动模块的检查。
void ActivePyModules::get_health_checks(health_check_map_t *checks)
{
  // 与健康快照替换共用集合锁，避免合并过程中同一张表被改写。
  std::lock_guard l(lock);
  // 逐实例合入调用方已有的结果，关闭标记由实例自行检查。
  for (auto& [name, module] : modules) {
    dout(15) << "getting health checks for " << name << dendl;
    module->get_health_checks(checks);
  }
}

// 按事件标识发布或刷新进行中的任务，供下一份报告读取。
void ActivePyModules::update_progress_event(
  const std::string& evid,
  const std::string& desc,
  float progress,
  bool add_to_ceph_s)
{
  // 持锁同步更新全部字段，避免报告读到新描述和旧进度的组合。
  std::lock_guard l(lock);
  // 首次提交创建条目，后续提交复用同一事件。
  auto& pe = progress_events[evid];
  pe.message = desc;
  // 直接保存调用方给出的进度比例，这里不换算为百分数。
  pe.progress = progress;
  // 单独记录是否纳入集群状态摘要，不影响本表保留事件。
  pe.add_to_ceph_s = add_to_ceph_s;
}

// 事件完成后从在途集合移除，后续报告不再携带它。
void ActivePyModules::complete_progress_event(const std::string& evid)
{
  // 与更新和快照读取互斥，标识不存在时删除无副作用。
  std::lock_guard l(lock);
  progress_events.erase(evid);
}

// 撤销当前全部在途事件，范围覆盖共享表中的所有模块。
void ActivePyModules::clear_all_progress_events()
{
  // 持锁一次清空，避免报告复制到部分清理的结果。
  std::lock_guard l(lock);
  progress_events.clear();
}

// 为监视器报告提供独立的进度表副本。
void ActivePyModules::get_progress_events(std::map<std::string,ProgressEvent> *events)
{
  // 在锁内覆盖输出表，复制后调用方无需继续持锁。
  std::lock_guard l(lock);
  *events = progress_events;
}

// 注册表转交配置变化时，向所有已登记实例安排专用回调。
void ActivePyModules::config_notify()
{
  // 与实例发布互斥，先失效配置查询结果再安排模块重读。
  std::lock_guard l(lock);
  api_cache.invalidate("config");
  // 配置回调不经过普通事件的订阅类型过滤。
  for (auto& [name, module] : modules) {
    // Send all python calls down a Finisher to avoid blocking
    // C++ code, and avoid any potential lock cycles.
    dout(15) << "notify (config) " << name << dendl;
    // 选用各模块自己的队列，避免一个模块的配置钩子占用另一个模块的队列。
    Finisher& mod_finisher = py_module_registry.get_active_module_finisher(name);
    // workaround for https://bugs.llvm.org/show_bug.cgi?id=35984
    // 共享引用延长实例寿命，是否仍应执行由出队时的关闭检查决定。
    mod_finisher.queue(new LambdaContext([module=module](int r){
      module->config_notify();
    }));
  }
}

// 保存模块主动公布的地址，供信标下一次读取。
void ActivePyModules::set_uri(const std::string& module_name,
                        const std::string &uri)
{
  // 与服务列表复制共用集合锁，避免借用的地址视图在复制中失效。
  std::lock_guard l(lock);

  dout(4) << " module " << module_name << " set URI '" << uri << "'" << dendl;

  // 只更新已登记的实例，空地址将在汇总时被省略。
  modules.at(module_name)->set_uri(uri);
}

// 修改设备磨损字段后把设备元数据提交给监视器。
void ActivePyModules::set_device_wear_level(const std::string& devid,
					    float wear_level)
{
  // update mgr state
  std::map<string,string> meta;
  // 仅找到设备时才进入回调，未命中也会继续下面的命令路径。
  daemon_state.with_device(
    devid,
    [wear_level, &meta] (DeviceState& dev) {
      // 非负值写入磨损字段，负值使设备对象移除该字段。
      dev.set_wear_level(wear_level);
      // 在设备访问窗口内复制整张元数据，随后在窗口外编码。
      meta = dev.metadata;
    });

  // tell mon
  json_spirit::Object json_object;
  // 所有元数据字段一起提交，未找到设备时这里得到空对象。
  for (auto& i : meta) {
    json_spirit::Config::add(json_object, i.first, i.second);
  }
  bufferlist json;
  // 序列化结果作为命令输入缓冲区，命令正文只指定设备键。
  json.append(json_spirit::write(json_object));
  const string cmd =
    "{"
    "\"prefix\": \"config-key set\", "
    "\"key\": \"device/" + devid + "\""
    "}";

  Command set_cmd;
  // 把命令与数据缓冲区交给监视器客户端。
  set_cmd.run(&monc, std::move(cmd), std::move(json));
  // 等待完成但不检查返回码，失败时本地设备修改不会在这里回滚。
  set_cmd.wait();
}

// 登记 OSD 指标查询并取得本次订阅的编号。
MetricQueryID ActivePyModules::add_osd_perf_query(
    const OSDPerfMetricQuery &query,
    const std::optional<OSDPerfMetricLimit> &limit)
{
  // 服务端采集器维护查询和可选限制，返回编号不代表已有样本。
  return server.add_osd_perf_query(query, limit);
}

// 通过订阅编号移除 OSD 查询及其待取结果。
void ActivePyModules::remove_osd_perf_query(MetricQueryID query_id)
{
  // 服务端按编号查找订阅，同一查询的其他编号仍可继续使用。
  int r = server.remove_osd_perf_query(query_id);
  // 编号不存在等失败只写日志，不向 Python 返回负值。
  if (r < 0) {
    dout(0) << "remove_osd_perf_query for query_id=" << query_id << " failed: "
            << cpp_strerror(r) << dendl;
  }
}

// 取走指定 OSD 查询当前累计的结果并转换为模块接口结构。
PyObject *ActivePyModules::get_osd_perf_counters(MetricQueryID query_id)
{
  // 临时收集对象以查询编号定位独立的结果表。
  OSDPerfCollector collector(query_id);
  // 采集器在锁内移出本批计数并清空该编号的待取表。
  int r = server.get_osd_perf_counters(&collector);
  // 查询失败返回 None，与有效查询尚无新数据时的空数组区分。
  if (r < 0) {
    dout(0) << "get_osd_perf_counters for query_id=" << query_id << " failed: "
            << cpp_strerror(r) << dendl;
    Py_RETURN_NONE;
  }

  PyFormatter f;
  const std::map<OSDPerfMetricKey, PerformanceCounters> &counters = collector.counters;

  f.open_array_section("counters");
  // 每个分组键与对应的计数序列共同组成一条结果。
  for (auto &[key, instance_counters] : counters) {
    f.open_object_section("i");
    f.open_array_section("k");
    // 按查询的键维度逐层保留各子键的分量顺序。
    for (auto &sub_key : key) {
      f.open_array_section("s");
      // 同一子键中的各段依次写入数组，便于调用方按位置还原。
      for (size_t i = 0; i < sub_key.size(); i++) {
        f.dump_string(stringify(i).c_str(), sub_key[i]);
      }
      f.close_section(); // s
    }
    f.close_section(); // k
    f.open_array_section("c");
    // 每项指标保留原始二元值，具体含义由查询描述决定。
    for (auto &c : instance_counters) {
      f.open_array_section("p");
      f.dump_unsigned("0", c.first);
      f.dump_unsigned("1", c.second);
      f.close_section(); // p
    }
    f.close_section(); // c
    f.close_section(); // i
  }
  f.close_section(); // counters

  return f.get();
}

// 向 MDS 指标采集器登记查询并返回独立编号。
MetricQueryID ActivePyModules::add_mds_perf_query(
    const MDSPerfMetricQuery &query,
    const std::optional<MDSPerfMetricLimit> &limit)
{
  // 可选限制随查询转交，数据由后续 MDS 报告填充。
  return server.add_mds_perf_query(query, limit);
}

// 撤销指定编号的 MDS 指标订阅。
void ActivePyModules::remove_mds_perf_query(MetricQueryID query_id)
{
  // 采集器同时移除该订阅尚未取出的结果。
  int r = server.remove_mds_perf_query(query_id);
  // 已移除或未知编号只触发日志，不自动重试。
  if (r < 0) {
    dout(0) << "remove_mds_perf_query for query_id=" << query_id << " failed: "
            << cpp_strerror(r) << dendl;
  }
}

// 请求服务端重新通知监听方当前的 MDS 查询集合。
void ActivePyModules::reregister_mds_perf_queries()
{
  // 复用已有查询和编号，不为每项重新分配订阅。
  server.reregister_mds_perf_queries();
}

// 同时取出 MDS 查询结果、延迟的 rank 和最近报告时间。
PyObject *ActivePyModules::get_mds_perf_counters(MetricQueryID query_id)
{
  // 用调用方保存的查询编号接收本次结果。
  MDSPerfCollector collector(query_id);
  // 采集器移出该编号的计数，并在同一锁内复制延迟集合和更新时间。
  int r = server.get_mds_perf_counters(&collector);
  // 无效查询返回 None，避免把缺失的采集状态解释为零值。
  if (r < 0) {
    dout(0) << "get_mds_perf_counters for query_id=" << query_id << " failed: "
            << cpp_strerror(r) << dendl;
    Py_RETURN_NONE;
  }

  PyFormatter f;
  const std::map<MDSPerfMetricKey, PerformanceCounters> &counters = collector.counters;

  // 外层数组依次放置延迟信息、计数列表和时间信息。
  f.open_array_section("metrics");

  f.open_array_section("delayed_ranks");
  // 延迟集合整体写成一个字符串元素，未按 rank 拆成数字列表。
  f.dump_string("ranks", stringify(collector.delayed_ranks).c_str());
  f.close_section(); // delayed_ranks

  f.open_array_section("counters");
  // 逐组配对查询键和该组指标，保留原来的分组边界。
  for (auto &[key, instance_counters] : counters) {
    f.open_object_section("i");
    f.open_array_section("k");
    // 每个子键单独构成数组，内部各分量按下标排列。
    for (auto &sub_key : key) {
      f.open_array_section("s");
      for (size_t i = 0; i < sub_key.size(); i++) {
        f.dump_string(stringify(i).c_str(), sub_key[i]);
      }
      f.close_section(); // s
    }
    f.close_section(); // k
    f.open_array_section("c");
    // 指标按原顺序写成二元数组，交由查询方解释。
    for (auto &c : instance_counters) {
      f.open_array_section("p");
      f.dump_unsigned("0", c.first);
      f.dump_unsigned("1", c.second);
      f.close_section(); // p
    }
    f.close_section(); // c
    f.close_section(); // i
  }
  f.close_section(); // counters

  f.open_array_section("last_updated");
  // 更新时间是采集器收到报告时的单调时钟秒值，不能用作日历时间。
  f.dump_float("last_updated_mono", collector.last_updated_mono);
  f.close_section(); // last_updated

  f.close_section(); // metrics

  return f.get();
}

// 通过监视器客户端把模块日志发送到指定集群通道。
void ActivePyModules::cluster_log(const std::string &channel, clog_type prio,
  const std::string &message)
{
  // 在集合锁内串行完成通道取得、配置解析和消息提交。
  std::lock_guard l(lock);

  // 从当前监视器连接使用的日志客户端取得相应通道。
  auto cl = monc.get_log_client()->create_channel(channel);
  // 按进程配置应用日志策略，再按请求优先级提交消息。
  cl->parse_client_options(g_ceph_context);
  cl->do_log(prio, message);
}

// 向注册表登记模块使用的通信客户端地址。
void ActivePyModules::register_client(std::string_view name, std::string addrs, bool replace)
{
  entity_addrvec_t addrv;
  // 将文本解析为地址向量，此处未按解析结果设置失败分支。
  addrv.parse(addrs.data());

  dout(7) << "registering msgr client handle " << addrv << " (replace=" << replace << ")" << dendl;
  // 要求替换时注册表先删除同名记录，否则允许同名地址并存。
  py_module_registry.register_client(name, std::move(addrv), replace);
}

// 按模块名和地址向量撤销一项客户端登记。
void ActivePyModules::unregister_client(std::string_view name, std::string addrs)
{
  entity_addrvec_t addrv;
  // 与登记路径使用同一种地址解析形式，以便按向量比较。
  addrv.parse(addrs.data());

  dout(7) << "unregistering msgr client handle " << addrv << dendl;
  // 注册表只删除首个地址匹配项，保留其余同名记录。
  py_module_registry.unregister_client(name, addrv);
}

// 从守护进程状态中汇集原始健康指标，供模块进一步判断。
PyObject* ActivePyModules::get_daemon_health_metrics()
{
  PyFormatter f;
  // 等待主机索引和实例锁时让出 GIL，写 Python 对象时再临时恢复。
  without_gil_t no_gil;
  // 使用按主机分组的索引副本，回调执行时索引共享锁已释放。
  daemon_state.with_daemons_by_server([&no_gil, &f]
      (const std::map<std::string, DaemonStateCollection> &all) {
    // 先遍历各主机，再以守护进程完整名称组织结果。
    for (const auto &[hostname, daemon_state] : all) {
      for (const auto &[key, state] : daemon_state) {
        // 实例锁保护本次读取的指标列表，避免上报更新打断遍历。
        std::lock_guard l(state->lock);
        // 在当前实例的字段稳定后获取 GIL，转换结束即释放。
        with_gil(no_gil, [&f, key=ceph::to_string(key), state=state] {
          f.open_array_section(key.c_str());
          // 每项只导出类型名和第一个数值分量。
          for (const auto &metric : state->daemon_health_metrics) {
            f.open_object_section(metric.get_type_name());
            f.dump_int("value", metric.get_n1());
            f.dump_string("type", metric.get_type_name());
            f.close_section();
          }
          f.close_section();
        });
      }
    }
  });
  return f.get();
}

// 接收管理器初始化的完成回调，由待启动集合决定移交时机。
void ActivePyModules::check_all_modules_started(Context *modules_start_complete) {
  // 与构造任务移除待启动项共用一把锁，避免在检查与保存回调之间错过最后一次完成。
  std::lock_guard l(lock);
  // 集合为空包括未启用任何模块和构造尝试已全部结束两种情况。
  if (pending_modules.empty()) {
    // Modules are already done starting, signal completion right away
    // 即使无需等待也交给管理器队列，随后才设置初始化完成标志并触发信标。
    finisher.queue(modules_start_complete);
  } else {
    // 尚有任务时保留这一个回调，由最后退出待启动集合的任务移交。
    recheck_modules_start = modules_start_complete; // signal that we need to check again later
  }
}
