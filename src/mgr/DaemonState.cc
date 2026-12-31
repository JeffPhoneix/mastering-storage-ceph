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

#include "DaemonState.h"

#include <experimental/iterator>

#include "MgrSession.h"
#include "include/stringify.h"
#include "include/str_map.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "common/Formatter.h"
#include "common/strtol.h"
#include "messages/MMgrReport.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_mgr
#undef dout_prefix
#define dout_prefix *_dout << "mgr " << __func__ << " "

using std::list;
using std::make_pair;
using std::map;
using std::ostream;
using std::ostringstream;
using std::string;
using std::stringstream;
using std::unique_ptr;

// 将进程的样本容器接到索引共享的类型表上。
DaemonState::DaemonState(PerfCounterTypes &types_)
    : perf_counters(types_)
{
}

// 进程状态随共享引用释放，索引关联由移除路径单独维护。
DaemonState::~DaemonState() noexcept = default;

// 启动时从监视器保存的字符串表恢复设备属性缓存。
void DeviceState::set_metadata(map<string,string>&& m)
{
  // 整表替换只影响原始属性，缺失的键不会主动清零对应缓存。
  metadata = std::move(m);
  auto p = metadata.find("life_expectancy_min");
  // 下界存在才解析，时间解析返回值在此处未检查。
  if (p != metadata.end()) {
    life_expectancy.first.parse(p->second);
  }
  p = metadata.find("life_expectancy_max");
  // 上界独立读取，允许只提供预测区间的一端。
  if (p != metadata.end()) {
    life_expectancy.second.parse(p->second);
  }
  p = metadata.find("life_expectancy_stamp");
  // 时间戳表示预测录入时刻，不能用本次加载时间替代。
  if (p != metadata.end()) {
    life_expectancy_stamp.parse(p->second);
  }
  p = metadata.find("wear_level");
  // 缺少磨损键时新设备保留未知值。
  if (p != metadata.end()) {
    std::string err;
    // 严格转换字符串，通过错误信息区分合法的零值和解析失败。
    float wear = strict_strtof(p->second, &err);
    // 转换失败保留原缓存，原始字符串仍留在属性表中。
    if (err.empty()) {
      wear_level = wear;
    }
  }
}

// 将预计失效区间和本次记录时刻同步到内存及待写回的属性表。
void DeviceState::set_life_expectancy(utime_t from, utime_t to, utime_t now)
{
  // 保存绝对时刻，查询时再计算剩余时长，监视器写入失败也不会在此回滚。
  life_expectancy = make_pair(from, to);
  life_expectancy_stamp = now;
  // 有下界时写入可供下次启动解析的时间字符串。
  if (from != utime_t()) {
    metadata["life_expectancy_min"] = stringify(from);
  } else {
    // 零下界保留空值键，仍会计入设备的非空判断。
    metadata["life_expectancy_min"] = "";
  }
  // 上界独立编码，未指定时以空串表示。
  if (to != utime_t()) {
    metadata["life_expectancy_max"] = stringify(to);
  } else {
    metadata["life_expectancy_max"] = "";
  }
  // 调用方提供记录时间，零值同样保留键名。
  if (now != utime_t()) {
    metadata["life_expectancy_stamp"] = stringify(now);
  } else {
    metadata["life_expectancy_stamp"] = "";
  }
}

// 先在内存中撤销预测，调用方按剩余属性是否为空决定删除还是改写监视器中的记录。
void DeviceState::rm_life_expectancy()
{
  // 两端归零后寿命查询不再给出剩余时间。
  life_expectancy = make_pair(utime_t(), utime_t());
  life_expectancy_stamp = utime_t();
  // 逐项删除预测键，设备仍可能因磨损属性而被保留。
  metadata.erase("life_expectancy_min");
  metadata.erase("life_expectancy_max");
  metadata.erase("life_expectancy_stamp");
}

// 活动模块在回调内更新磨损并复制属性表，退出回调后才向监视器写回。
void DeviceState::set_wear_level(float wear)
{
  wear_level = wear;
  // 零磨损是有效读数，非负值原样转成字符串。
  if (wear >= 0) {
    metadata["wear_level"] = stringify(wear);
  } else {
    // 未知读数删除对应键，不把负数作为有效磨损保存。
    metadata.erase("wear_level");
  }
}

// 依据查询时刻把失效时间区间折算为剩余时间。
string DeviceState::get_life_expectancy_str(utime_t now) const
{
  // 只有上界时也不推算寿命。
  if (life_expectancy.first == utime_t()) {
    return string();
  }
  // 达到最早预计失效时间就返回当前，即使上界尚未到达。
  if (now >= life_expectancy.first) {
    return "now";
  }
  // 此处已知下界晚于当前时刻，无符号相减不会下溢。
  utime_t min = life_expectancy.first - now;
  // utime_t is unsigned: don't compute max when it would underflow
  // 上界缺失或不晚于下界时只报告大于下界的时长。
  if (life_expectancy.second == utime_t() ||
      life_expectancy.second <= life_expectancy.first) {
    return string(">") + timespan_str(make_timespan(min));
  }
  // 有效上界晚于下界，因此也晚于查询时刻。
  utime_t max = life_expectancy.second - now;
  string a = timespan_str(make_timespan(min));
  string b = timespan_str(make_timespan(max));
  // 比较格式化后的精度，两个不同时间也可能只显示一个值。
  if (a == b) {
    return a;
  }
  return a + " to " + b;
}

void DeviceState::dump(Formatter *f) const
{
  f->dump_string("devid", devid);
  f->open_array_section("location");
  for (auto& i : attachments) {
    f->open_object_section("attachment");
    f->dump_string("host", std::get<0>(i));
    f->dump_string("dev", std::get<1>(i));
    f->dump_string("path", std::get<2>(i));
    f->close_section();
  }
  f->close_section();
  f->open_array_section("daemons");
  for (auto& i : daemons) {
    f->dump_stream("daemon") << i;
  }
  f->close_section();
  if (life_expectancy.first != utime_t()) {
    f->dump_stream("life_expectancy_min") << life_expectancy.first;
    f->dump_stream("life_expectancy_max") << life_expectancy.second;
    f->dump_stream("life_expectancy_stamp")
      << life_expectancy_stamp;
  }
  if (wear_level >= 0) {
    f->dump_float("wear_level", wear_level);
  }
}

void DeviceState::print(ostream& out) const
{
  out << "device " << devid << "\n";
  for (auto& i : attachments) {
    out << "attachment " << std::get<0>(i) << " " << std::get<1>(i) << " "
	<< std::get<2>(i) << "\n";
    out << "\n";
  }
  std::copy(std::begin(daemons), std::end(daemons),
            std::experimental::make_ostream_joiner(out, ","));
  out << '\n';
  if (life_expectancy.first != utime_t()) {
    out << "life_expectancy " << life_expectancy.first << " to "
	<< life_expectancy.second
	<< " (as of " << life_expectancy_stamp << ")\n";
  }
  if (wear_level >= 0) {
    out << "wear_level " << wear_level << "\n";
  }
}

// 从本轮进程元数据重新派生设备映射，供索引建立反向关系。
void DaemonState::set_metadata(const std::map<std::string,std::string>& m)
{
  // 先清除旧设备名和路径，本轮缺项不会沿用旧挂载。
  devices.clear();
  devices_bypath.clear();
  metadata = m;
  // 没有设备标识时单独上报的路径无法建立关联。
  if (auto found = m.find("device_ids"); found != m.end()) {
    auto& device_ids = found->second;
    std::map<std::string,std::string> paths; // devname -> id or path
    // 可选路径表先按分隔符解析，随后按标识查找。
    if (auto found = m.find("device_paths"); found != m.end()) {
      get_str_map(found->second, &paths, ",; ");
    }
    // 逐对读取本机设备名与稳定标识，转换为反向查询表。
    for_each_pair(
      device_ids, ",; ",
      [&paths, this](std::string_view devname, std::string_view id) {
	// skip blank ids
	// 空标识只跳过当前一对，后续设备仍可登记。
	if (id.empty()) {
	  return;
	}
	// id -> devname
	// 重复标识由首次插入的设备名占用。
	devices.emplace(id, devname);
	// 此处实际以设备标识查路径，未命中时仍保留设备名。
	if (auto path = paths.find(std::string(id)); path != paths.end()) {
	  // id -> path
	  devices_bypath.emplace(id, path->second);
	}
      });
  }
  // 只有显式提供主机字段才覆盖它，批量加载可事先选好物理主机。
  if (auto found = m.find("hostname"); found != m.end()) {
    hostname = found->second;
  }
}

// 按需解码本会话的编译默认值，避免每次上报都展开配置。
const std::map<std::string,std::string>& DaemonState::_get_config_defaults()
{
  // 缓存尚空且有编码数据时才尝试读取。
  if (config_defaults.empty() &&
      config_defaults_bl.length()) {
    auto p = config_defaults_bl.cbegin();
    try {
      // 从缓冲区起点解码到对象成员，后续查询可复用。
      decode(config_defaults, p);
    // 捕获编码错误后仍返回当前缓存，不向调用方传播异常。
    } catch (buffer::error& e) {
    }
  }
  return config_defaults;
}

// 索引从空集合开始，由启动加载与后续上报逐步补齐。
DaemonStateIndex::DaemonStateIndex() = default;
// 默认析构释放索引持有的进程和设备引用。
DaemonStateIndex::~DaemonStateIndex() = default;

// 对外插入入口负责串行化主表与反向索引更新。
void DaemonStateIndex::insert(DaemonStatePtr dm)
{
  // 写锁覆盖同键旧记录的清理和新记录的发布。
  std::unique_lock l{lock};
  _insert(dm);
}

// 在调用方持有的写锁内登记进程及其所有设备关联。
void DaemonStateIndex::_insert(DaemonStatePtr dm)
{
  // 同键替换前先按旧对象的主机与路径清除反向关联。
  if (all.count(dm->key)) {
    _erase(dm->key);
  }

  // Daemons register before metadata arrives, so hostname may still be
  // empty; skip by_server to avoid a phantom "" bucket visible in
  // get_by_server() and with_daemons_by_server().
  // 已知主机才建立分组，待元数据补齐后可重新插入。
  if (!dm->hostname.empty()) {
    by_server[dm->hostname][dm->key] = dm;
  }
  // 即使主机未知也允许报告路径按进程键查找。
  all[dm->key] = dm;

  // 遍历设备标识到本机名称的映射，补齐设备侧的引用者。
  for (auto& i : dm->devices) {
    // 复用已加载寿命等属性的设备对象。
    auto d = _get_or_create_device(i.first);
    d->daemons.insert(dm->key);
    auto p = dm->devices_bypath.find(i.first);
    // 路径存在时把它纳入挂载三元组，供精确删除。
    if (p != dm->devices_bypath.end()) {
      d->attachments.insert(std::make_tuple(dm->hostname, i.second, p->second));
    } else {
      // 路径未知也保留主机与设备名，删除时须同样使用空串。
      d->attachments.insert(std::make_tuple(dm->hostname, i.second,
					    std::string()));
    }
  }
}

// 按插入时使用的键逆向解除设备、主机和主表关联。
void DaemonStateIndex::_erase(const DaemonKey& dmk)
{
  // 只允许在索引写锁内执行，避免其他路径读到部分清理结果。
  ceph_assert(ceph_mutex_is_wlocked(lock));

  const auto to_erase = all.find(dmk);
  // 内部接口要求键已存在，允许缺项的入口先经 _rm 检查。
  ceph_assert(to_erase != all.end());
  const auto dm = to_erase->second;

  // 逐个撤销该进程登记的设备关系。
  for (auto& i : dm->devices) {
    auto d = _get_or_create_device(i.first);
    // 设备反向集合必须包含该进程，否则两侧索引已不一致。
    ceph_assert(d->daemons.count(dmk));
    d->daemons.erase(dmk);
    auto p = dm->devices_bypath.find(i.first);
    // 挂载集合不按进程计数，多个进程共用的同一三元组也会在此移除。
    if (p != dm->devices_bypath.end()) {
      d->attachments.erase(make_tuple(dm->hostname, i.second, p->second));
    } else {
      // 无路径时复用插入时的空串占位。
      d->attachments.erase(make_tuple(dm->hostname, i.second, std::string()));
    }
    // 最后一个进程离开后仍须保留有持久属性的设备。
    if (d->empty()) {
      _erase_device(d);
    }
  }

  // Mirror _insert: a daemon with an empty hostname was never indexed in
  // by_server, so don't touch it here (operator[] would create the empty
  // bucket we are trying to keep out of the index).
  // 只清理实际建立过的主机分组。
  if (!dm->hostname.empty()) {
    auto &server_collection = by_server[dm->hostname];
    server_collection.erase(dm->key);
    // 最后一个进程移除后一起删除空主机。
    if (server_collection.empty()) {
      by_server.erase(dm->hostname);
    }
  }

  // 最后移除主表引用，已经返回的共享指针仍可持有对象。
  all.erase(to_erase);
}

// 按服务类型收集进程引用，无需依赖主机元数据。
DaemonStateCollection DaemonStateIndex::get_by_service(
  const std::string& svc) const
{
  // 共享锁稳定遍历范围，避免与同键替换交错。
  std::shared_lock l{lock};

  DaemonStateCollection result;

  // 扫描所有进程，只复制类型匹配的条目。
  for (const auto& [key, state] : all) {
    if (key.type == svc) {
      result[key] = state;
    }
  }

  return result;
}

// 返回指定主机在查找时的成员副本。
DaemonStateCollection DaemonStateIndex::get_by_server(
  const std::string &hostname) const
{
  // 复制期间阻止进程迁移改写分组。
  std::shared_lock l{lock};

  // 未命中返回空集合，查找不会创建空主机。
  if (auto found = by_server.find(hostname); found != by_server.end()) {
    return found->second;
  } else {
    return {};
  }
}

// 检查主表中是否已经登记该实例。
bool DaemonStateIndex::exists(const DaemonKey &key) const
{
  // 读锁只持续到存在性判断结束。
  std::shared_lock l{lock};

  return all.count(key) > 0;
}

// 按完整进程键获取共享引用，避免向外暴露主表迭代器。
DaemonStatePtr DaemonStateIndex::get(const DaemonKey &key)
{
  // 查找和复制引用期间禁止并发移除。
  std::shared_lock l{lock};

  auto iter = all.find(key);
  // 命中时在解锁前增加引用，未命中由调用方决定是否补查。
  if (iter != all.end()) {
    return iter->second;
  } else {
    return nullptr;
  }
}

// 从外部删除实例时将各索引的清理合并在一次写锁内。
void DaemonStateIndex::rm(const DaemonKey &key)
{
  std::unique_lock l{lock};
  // 允许服务关闭与地图清理先后针对同一实例。
  _rm(key);
}

// 已持写锁的调用方可以重复请求移除。
void DaemonStateIndex::_rm(const DaemonKey &key)
{
  // 只有存在的键才能交给要求双向关联完整的删除路径。
  if (all.count(key)) {
    _erase(key);
  }
}

// 用本轮地图中的实例名清理单一服务类型。
void DaemonStateIndex::cull(const std::string& svc_name,
			    const std::set<std::string>& names_exist)
{
  std::vector<string> victims;

  // 在同一写锁内选取并移除，防止误删期间重新登记的同名对象。
  std::unique_lock l{lock};
  // 从该类型的最小名字开始，跳过排在它之前的类型。
  auto begin = all.lower_bound({svc_name, ""});
  auto end = all.end();
  for (auto &i = begin; i != end; ++i) {
    const auto& daemon_key = i->first;
    // 同类型的键连续排列，遇到下一类型即可停止。
    if (daemon_key.type != svc_name)
      break;
    // 名单外的实例先记名，避免在扫描时使当前迭代器失效。
    if (names_exist.count(daemon_key.name) == 0) {
      victims.push_back(daemon_key.name);
    }
  }

  // 对每个候选重建完整键，同时清除主机和设备关联。
  for (auto &i : victims) {
    DaemonKey daemon_key{svc_name, i};
    dout(4) << "Removing data for " << daemon_key << dendl;
    _erase(daemon_key);
  }
}

// 按服务地图仍包含的类型清理整类已消失的服务实例。
void DaemonStateIndex::cull_services(const std::set<std::string>& types_exist)
{
  std::set<DaemonKey> victims;

  // 选取与删除共用写锁，保持候选键在移除前有效。
  std::unique_lock l{lock};
  for (auto it = all.begin(); it != all.end(); ++it) {
    const auto& daemon_key = it->first;
    // 只检查服务进程，普通守护进程由各自的地图维护。
    if (it->second->service_daemon &&
        types_exist.count(daemon_key.type) == 0) {
      victims.insert(daemon_key);
    }
  }

  // 扫描完成后统一撤销每个失效实例的关联。
  for (auto &i : victims) {
    dout(4) << "Removing data for " << i << dendl;
    _erase(i);
  }
}
