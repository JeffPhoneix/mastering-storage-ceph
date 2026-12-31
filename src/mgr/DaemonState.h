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

#ifndef DAEMON_STATE_H_
#define DAEMON_STATE_H_

#include <cstdint>
#include <map>
#include <string>
#include <memory>
#include <shared_mutex> // for std::shared_lock
#include <set>

#include "common/ceph_mutex.h"
#include "common/RefCountedObj.h"
#include "include/utime.h"

#include "msg/msg_types.h"

#include "DaemonKey.h"
#include "DaemonPerfCounters.h"

namespace ceph {
  class Formatter;
}

class DaemonHealthMetric;

// The state that we store about one daemon
// 同一守护进程的静态身份、运行配置和最近上报共用一份状态。
class DaemonState
{
  public:
  // 索引解锁后仍可持有对象，读取可变字段时需与报告写入方互斥。
  ceph::mutex lock = ceph::make_mutex("DaemonState::lock");

  // 服务类型和实例名共同标识进程，主机迁移时仍可按原键查找。
  DaemonKey key;

  // The hostname where daemon was last seen running (extracted
  // from the metadata)
  // 主机索引取此字段，OSD 可优先采用 CRUSH 中的物理主机。
  std::string hostname;

  // The metadata (hostname, version, etc) sent from the daemon
  // 保留字符串属性供模块查询，身份字段是否保留取决于加载路径。
  std::map<std::string, std::string> metadata;

  /// device ids -> devname, derived from metadata[device_ids]
  // 将设备标识反查为本机设备名，供建立挂载关系使用。
  std::map<std::string,std::string> devices;

  /// device ids -> by-path, derived from metadata[device_ids]
  // 只为能匹配到路径的设备保存路径，缺项仍可登记设备。
  std::map<std::string,std::string> devices_bypath;

  // TODO: this can be generalized to other daemons
  // OSD 和 MON 的报告会替换整组指标，OSD 同时为 out 和 down 或已销毁时可由地图更新清空。
  std::vector<DaemonHealthMetric> daemon_health_metrics;

  // Ephemeral state
  // 标记由服务发现管理的实例，按服务类型清理时据此限定范围。
  bool service_daemon = false;
  // 最近一次携带服务状态的报告到达时间。
  utime_t service_status_stamp;
  // 缓存服务自行定义的状态键值，未带状态的心跳不替换它。
  std::map<std::string, std::string> service_status;
  // 服务过期检查使用的最近心跳时间，零值表示尚未记时。
  utime_t last_service_beacon;

  // running config
  // 外层按配置名查找，内层保留各配置来源层级的值。
  std::map<std::string,std::map<int32_t,std::string>> config;

  // mon config values we failed to set
  // 记录守护进程未能应用的监视器配置，便于区分下发值和运行值。
  std::map<std::string,std::string> ignored_mon_config;

  // compiled-in config defaults (rarely used, so we leave them encoded!)
  // 建连时接收的编码默认值，延迟到实际查询时解码。
  bufferlist config_defaults_bl;
  // 新会话替换编码数据时清空这份解码缓存。
  std::map<std::string,std::string> config_defaults;

  // The perf counters received in MMgrReport messages
  // 按进程保存报告样本，计数器类型由索引共享。
  DaemonPerfCounters perf_counters;

  // 新进程沿用所属索引的计数器类型表。
  explicit DaemonState(PerfCounterTypes &types_);
  // 最后一个共享引用释放后才销毁进程状态。
  ~DaemonState() noexcept;

  // 重建本对象的设备映射，已入索引的对象需经 update_metadata 更新。
  void set_metadata(const std::map<std::string,std::string>& m);
  // 返回对象内的缓存引用，调用方需保护首次解码及后续访问。
  const std::map<std::string,std::string>& _get_config_defaults();
};

// 从索引移除只撤销查找入口，已取得的引用仍可使用。
typedef std::shared_ptr<DaemonState> DaemonStatePtr;
// 复制集合只复制键和共享引用，进程内容仍会变化。
typedef std::map<DaemonKey, DaemonStatePtr> DaemonStateCollection;


// 按设备标识汇合多个进程的挂载信息与独立保存的设备属性。
struct DeviceState : public RefCountedObject
{
  // 同一标识也用作监视器 device/ 键的后缀。
  std::string devid;
  /// (server,devname,path)
  // 按主机、设备名和路径去重，未知路径用空串占位。
  std::set<std::tuple<std::string,std::string,std::string>> attachments;
  // 反向记录引用该设备的守护进程，供移除时判断是否仍在使用。
  std::set<DaemonKey> daemons;

  // 调用方将这份字符串表序列化后写回监视器。
  std::map<std::string,std::string> metadata;  ///< persistent metadata

  // 两端是预计失效的绝对时间，零值表示该端未给出。
  std::pair<utime_t,utime_t> life_expectancy;  ///< when device failure is expected
  // 预测记录时间独立于失效区间，供判断预测的新旧。
  utime_t life_expectancy_stamp;          ///< when life expectency was recorded
  // 设备健康模块将百分数除以一百后传入，负数表示磨损未知。
  float wear_level = -1;                  ///< SSD wear level (negative if unknown)

  // 接管持久属性表并解析其中存在的预测和磨损字段。
  void set_metadata(std::map<std::string,std::string>&& m);

  // 同步修改时间缓存和字符串表，持久化由上层发起。
  void set_life_expectancy(utime_t from, utime_t to, utime_t now);
  // 删除预测的三个键，保留磨损等其他属性。
  void rm_life_expectancy();

  // 更新磨损缓存，未知时从待保存的属性中移除该键。
  void set_wear_level(float wear);

  // 相对给定时刻计算剩余寿命，缺下界时返回空串。
  std::string get_life_expectancy_str(utime_t now) const;

  /// true of we can be safely forgotten/removed from memory
  bool empty() const {
    // 仍有进程引用或持久属性时，即使暂时没有挂载点也保留记录。
    return daemons.empty() && metadata.empty();
  }

  void dump(Formatter *f) const;
  void print(std::ostream& out) const;

private:
  FRIEND_MAKE_REF(DeviceState);
  // 创建设备时只确定标识，挂载和预测可按不同顺序到达。
  DeviceState(const std::string& n) : devid(n) {}
};

/**
 * Fuse the collection of per-daemon metadata from Ceph into
 * a view that can be queried by service type, ID or also
 * by server (aka fqdn).
 */
// 统一维护进程主表、按主机分组的视图和设备反向关联。
class DaemonStateIndex
{
private:
  // 读锁稳定索引结构，写锁覆盖一次移除和重建，进程内部另有互斥锁。
  mutable ceph::shared_mutex lock =
    ceph::make_shared_mutex("DaemonStateIndex", true, true, true);

  // 主机名为空时跳过主机分组，仍可登记进程及其设备关联。
  std::map<std::string, DaemonStateCollection> by_server;
  // 按类型和实例名排序，允许按类型连续扫描。
  DaemonStateCollection all;
  // 记录已发起的元数据查询键，集合不区分同键请求次数。
  std::set<DaemonKey> updating;

  // 设备可先由持久属性创建，也可先由进程上报创建。
  std::map<std::string,ceph::ref_t<DeviceState>> devices;

  // 调用方持写锁且确认键存在后才能撤销各处关联。
  void _erase(const DaemonKey& dmk);

  // 持写锁按标识复用设备，避免后到的挂载覆盖已加载的属性。
  ceph::ref_t<DeviceState> _get_or_create_device(const std::string& dev) {
    auto em = devices.try_emplace(dev, nullptr);
    auto& d = em.first->second;
    // 只有新插入的空槽需要分配对象。
    if (em.second) {
      d = ceph::make_ref<DeviceState>(dev);
    }
    return d;
  }
  // 移除设备查找入口，其他持有者仍可保留对象。
  void _erase_device(const ceph::ref_t<DeviceState>& d) {
    devices.erase(d->devid);
  }

public:
  // 初始索引为空，后续由批量加载和单项报告填充。
  DaemonStateIndex();
  // 销毁索引时释放各集合持有的引用。
  ~DaemonStateIndex();

  // FIXME: shouldn't really be public, maybe construct DaemonState
  // objects internally to avoid this.
  // 各进程使用同一类型表解释报告中的计数器声明。
  PerfCounterTypes types;

  // 写锁内用给定对象替换同键的旧关联。
  void insert(DaemonStatePtr dm);
  // 已持写锁的复合更新直接调用，避免重复加锁。
  void _insert(DaemonStatePtr dm);
  // 仅判断查询当时是否存在，不为下一次查找保留条目。
  bool exists(const DaemonKey &key) const;
  // 返回延长对象寿命的引用，找不到时返回空指针。
  DaemonStatePtr get(const DaemonKey &key);
  // 删除指定进程，允许地图清理先一步移除它。
  void rm(const DaemonKey &key);
  // 供持写锁的内部路径执行可重复的移除。
  void _rm(const DaemonKey &key);

  // Note that these return by value rather than reference to avoid
  // callers needing to stay in lock while using result.  Callers must
  // still take the individual DaemonState::lock on each entry though.
  // 按主机复制成员集合，未知主机返回空集合。
  DaemonStateCollection get_by_server(const std::string &hostname) const;
  // 按类型筛选主表，包含尚无主机信息的实例。
  DaemonStateCollection get_by_service(const std::string &svc_name) const;
  // 此接口直接复制主表，内部未取得索引读锁。
  DaemonStateCollection get_all() const {return all;}

  // 在锁外处理主机分组，避免回调执行期间阻塞索引更新。
  template<typename Callback, typename...Args>
  auto with_daemons_by_server(Callback&& cb, Args&&... args) const ->
    decltype(cb(by_server, std::forward<Args>(args)...)) {
    const decltype(by_server) by_server_copy = [&] {
      // Don't hold the lock any longer than necessary
      // 读锁仅覆盖复制过程，副本中的进程仍与原表共享。
      std::shared_lock l{lock};
      return by_server;
    }();
    // 回调可使用分组副本直至本次调用结束。
    return std::forward<Callback>(cb)(by_server_copy, std::forward<Args>(args)...);
  }

  // 查到设备时在共享锁内调用回调，返回值只表示是否命中。
  template<typename Callback, typename...Args>
  bool with_device(const std::string& dev,
		   Callback&& cb, Args&&... args) const {
    // 共享锁阻止设备被移出索引，无法排斥另一个共享锁回调。
    std::shared_lock l{lock};
    auto p = devices.find(dev);
    // 未命中时不创建设备，也不执行回调。
    if (p == devices.end()) {
      return false;
    }
    // 磨损更新也通过此引用写设备属性，其他持共享锁的回调仍可同时访问。
    std::forward<Callback>(cb)(*p->second, std::forward<Args>(args)...);
    return true;
  }

  // 独占修改已有设备，并在回调返回后检查是否应回收。
  template<typename Callback, typename...Args>
  bool with_device_write(const std::string& dev,
			 Callback&& cb, Args&&... args) {
    // 将查找、回调和清理放在同一写锁内，避免中途新增关联。
    std::unique_lock l{lock};
    auto p = devices.find(dev);
    // 删除不存在的属性时无需为未知设备建档。
    if (p == devices.end()) {
      return false;
    }
    std::forward<Callback>(cb)(*p->second, std::forward<Args>(args)...);
    // 回调可能删掉最后一项持久属性，此时再检查进程引用。
    if (p->second->empty()) {
      _erase_device(p->second);
    }
    // 即使记录刚被回收也表示原设备存在。
    return true;
  }

  // 允许在首次上报挂载前写入设备属性。
  template<typename Callback, typename...Args>
  void with_device_create(const std::string& dev,
			  Callback&& cb, Args&&... args) {
    // 持写锁完成查找或创建，其他索引读者不会看到回调中间状态。
    std::unique_lock l{lock};
    auto d = _get_or_create_device(dev);
    // 创建路径不做空记录清理，内容由回调填充。
    std::forward<Callback>(cb)(*d, std::forward<Args>(args)...);
  }

  // 遍历期间持共享锁，回调耗时会延迟索引写入。
  template<typename Callback, typename...Args>
  void with_devices(Callback&& cb, Args&&... args) const {
    std::shared_lock l{lock};
    // 每个设备只访问一次，与挂载它的进程数量无关。
    for (auto& i : devices) {
      std::forward<Callback>(cb)(*i.second, std::forward<Args>(args)...);
    }
  }

  // 先复制设备引用再在锁外回调，适合不宜持锁的遍历。
  template<typename CallbackInitial, typename Callback, typename...Args>
  void with_devices2(CallbackInitial&& cbi,  // called first, no lock held
		     Callback&& cb,          // for each device
		     Args&&... args) const {
    const decltype(devices) devices_copy = [&] {
      // Don't hold the lock any longer than necessary
      // 读锁稳定本次成员列表，设备字段仍可能在解锁后变化。
      std::shared_lock l{lock};
      return devices;
    }();
    // 初始回调在复制后执行，即使没有设备也会调用。
    cbi();
    // 遍历副本时已移出原索引的设备仍由引用保活。
    for (auto& i : devices_copy) {
      std::forward<Callback>(cb)(*i.second, std::forward<Args>(args)...);
    }
  }

  // 将主机上各进程的设备标识并入调用方集合。
  void list_devids_by_server(const std::string& server,
			     std::set<std::string> *ls) {
    // 先取得进程引用副本，随后逐个加锁读取设备表。
    auto m = get_by_server(server);
    for (auto& i : m) {
      // 与该进程的元数据替换互斥，避免遍历中设备表被重建。
      std::lock_guard l(i.second->lock);
      for (auto& j : i.second->devices) {
	// 多个进程共享同一设备时只保留一个标识。
	ls->insert(j.first);
      }
    }
  }

  // 构造查询上下文时以写锁登记，供后续地图更新跳过在途键。
  void notify_updating(const DaemonKey &k) {
    std::unique_lock l{lock};
    updating.insert(k);
  }
  // 回调无论成功失败都撤销标记，让后续更新有机会重查。
  void clear_updating(const DaemonKey &k) {
    std::unique_lock l{lock};
    updating.erase(k);
  }
  // 读锁只保护当前查询，与随后创建请求并非同一原子操作。
  bool is_updating(const DaemonKey &k) {
    std::shared_lock l{lock};
    return updating.count(k) > 0;
  }

  // 用旧属性撤销关联后再换入新属性，保留该对象已有的运行状态。
  void update_metadata(DaemonStatePtr state,
		       const std::map<std::string,std::string>& meta) {
    // remove and re-insert in case the device metadata changed
    // 索引写锁跨越移除与重插，读者无法从索引看到中间空档。
    std::unique_lock l{lock};
    // 仍需使用旧主机名和设备路径定位原来的关联。
    _rm(state->key);
    {
      // 先持索引锁再锁进程，与通过共享引用访问字段的路径互斥。
      std::lock_guard l2{state->lock};
      state->set_metadata(meta);
    }
    // 用更新后的主机和设备映射恢复索引。
    _insert(state);
  }

  /**
   * Remove state for all daemons of this type whose names are
   * not present in `names_exist`.  Use this function when you have
   * a cluster map and want to ensure that anything absent in the map
   * is also absent in this class.
   */
  // 仅淘汰指定类型中未出现在本轮名单的实例。
  void cull(const std::string& svc_name,
	    const std::set<std::string>& names_exist);
  // 清理整个类型已消失的服务进程，保留普通集群守护进程。
  void cull_services(const std::set<std::string>& types_exist);
};

#endif

