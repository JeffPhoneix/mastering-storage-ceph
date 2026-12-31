// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef CEPH_FSMAP_H
#define CEPH_FSMAP_H

#include <boost/optional.hpp>

#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <type_traits>

#include <errno.h>

#include "include/container_ios.h"
#include "include/types.h"
#include "common/ceph_time.h"
#include "common/Clock.h"
#include "mds/MDSMap.h"

#include "include/CompatSet.h"
#include "include/ceph_features.h"
#include "include/common_fwd.h"
#include "common/Formatter.h"
#include "mds/mdstypes.h"

#if __cplusplus <= 201703L
template<class Key, class T, class Compare, class Alloc, class Pred>
typename std::map<Key, T, Compare, Alloc>::size_type
erase_if(std::map<Key, T, Compare, Alloc>& c, Pred pred) {
  auto old_size = c.size();
  for (auto i = c.begin(), last = c.end(); i != last; ) {
    if (pred(*i)) {
      i = c.erase(i);
    } else {
      ++i;
    }
  }
  return old_size - c.size();
}
#endif

class health_check_map_t;

// 镜像远端由访问身份、集群和目标文件系统共同描述。
struct ClusterInfo {
  // 允许解码前先构造空的远端记录。
  ClusterInfo() = default;
  // 复制三个视图，配置不依赖调用者字符串的存活时间。
  ClusterInfo(std::string_view client_name, std::string_view cluster_name,
              std::string_view fs_name)
    : client_name(client_name),
      cluster_name(cluster_name),
      fs_name(fs_name) {
  }

  // 连接远端时使用的客户端身份。
  std::string client_name;
  // 区分远端集群，即使文件系统名称相同。
  std::string cluster_name;
  // 指定远端集群内接收镜像的文件系统。
  std::string fs_name;

  // 按目标配置查重时三个字段都要匹配。
  bool operator==(const ClusterInfo &cluster_info) const {
    return client_name == cluster_info.client_name &&
           cluster_name == cluster_info.cluster_name &&
           fs_name == cluster_info.fs_name;
  }

  void dump(ceph::Formatter *f) const;
  void print(std::ostream& out) const;

  // 按固定顺序保存远端连接所需的三项名称。
  void encode(ceph::buffer::list &bl) const;
  // 在已有对象中恢复远端配置。
  void decode(ceph::buffer::list::const_iterator &iter);
};

inline std::ostream& operator<<(std::ostream& out, const ClusterInfo &cluster_info) {
  out << "{client_name=" << cluster_info.client_name << ", cluster_name="
      << cluster_info.cluster_name << ", fs_name=" << cluster_info.fs_name << "}";
  return out;
}

// 镜像对端以唯一标识参与集合比较，连接配置作为附属数据。
struct Peer {
  // 为反序列化预留空记录。
  Peer() = default;
  // 只给标识即可构造集合查找或删除用的键。
  Peer(std::string_view uuid)
    : uuid(uuid) {
  }
  // 添加对端时同时保存标识和完整连接目标。
  Peer(std::string_view uuid,
       const ClusterInfo &remote)
    : uuid(uuid),
      remote(remote) {
  }

  // 对端集合的唯一键，镜像监听器也据此计算增删。
  std::string uuid;
  // 此标识对应的远端访问参数。
  ClusterInfo remote;

  // 仅按标识判断是否为同一对端。
  bool operator==(const Peer &rhs) const {
    return uuid == rhs.uuid;
  }

  // 排序和相等采用相同的键，使集合差集只反映标识变化。
  bool operator<(const Peer &rhs) const {
    return uuid < rhs.uuid;
  }

  void dump(ceph::Formatter *f) const;
  void print(std::ostream& out) const;

  // 一并写出对端标识及远端配置。
  void encode(ceph::buffer::list &bl) const;
  // 先读标识再恢复其目标。
  void decode(ceph::buffer::list::const_iterator &iter);
};

// 同一标识只能占一个位置，重复插入不会覆盖原配置。
typedef std::set<Peer> Peers;
inline std::ostream& operator<<(std::ostream& out, const Peer &peer) {
  out << "{uuid=" << peer.uuid << ", remote_cluster=" << peer.remote << "}";
  return out;
}

// 文件系统级镜像配置，供监听地图的镜像服务识别启停和对端变化。
struct MirrorInfo {
  // 新建配置默认关闭且没有对端。
  MirrorInfo() = default;

  // 单独检查开关，启用后允许暂时没有对端。
  bool is_mirrored() const {
    return mirrored;
  }
  // 只打开配置开关，实际复制由镜像服务驱动。
  void enable_mirroring() {
    mirrored = true;
  }
  // 关闭时遗忘全部对端，重新开启不会自动恢复旧集合。
  void disable_mirroring() {
    peers.clear();
    mirrored = false;
  }

  // uuid variant check
  // 利用集合顺序按唯一标识查找。
  bool has_peer(std::string_view uuid) const {
    return peers.find(Peer(uuid)) != peers.end();
  }
  // client_name/cluster_name/fs_name variant check
  // 缺少标识时按远端三项名称检查是否已配置。
  bool has_peer(std::string_view client_name,
                std::string_view cluster_name,
                std::string_view fs_name) const {
    ClusterInfo cluster_info(client_name, cluster_name, fs_name);
    // 集合按标识排序，查目标只能逐个比较。
    for (auto &peer : peers) {
      // 命中任意一个完整目标即可结束扫描。
      if (peer.remote == cluster_info) {
        return true;
      }
    }
    return false;
  }
  // 判断是否已有复制目标，与开关状态分开查询。
  bool has_peers() const {
    return !peers.empty();
  }

  // 插入一个目标，重复标识保留原值。
  void peer_add(std::string_view uuid,
                std::string_view client_name,
                std::string_view cluster_name,
                std::string_view fs_name) {
    peers.emplace(Peer(uuid, ClusterInfo(client_name, cluster_name, fs_name)));
  }
  // 按标识删除，找不到时集合保持原样。
  void peer_remove(std::string_view uuid) {
    peers.erase(uuid);
  }

  // 镜像监听器用此标志判断是否管理该文件系统。
  bool mirrored = false;
  // 已配置对端的有序集合，供新旧地图求差。
  Peers peers;

  void dump(ceph::Formatter *f) const;
  static std::list<MirrorInfo> generate_test_instances();
  void print(std::ostream& out) const;

  // 保存开关和完整对端集合。
  void encode(ceph::buffer::list &bl) const;
  // 从同一份配置恢复开关与对端。
  void decode(ceph::buffer::list::const_iterator &iter);
};

inline std::ostream& operator<<(std::ostream& out, const MirrorInfo &mirror_info) {
  out << "{peers=" << mirror_info.peers << "}";
  return out;
}

WRITE_CLASS_ENCODER(ClusterInfo)
WRITE_CLASS_ENCODER(Peer)
WRITE_CLASS_ENCODER(MirrorInfo)

/**
 * The MDSMap and any additional fields describing a particular
 * filesystem (a unique fs_cluster_id_t).
 */
// 以文件系统编号关联本地元数据服务地图和远端镜像配置。
class Filesystem
{
public:
  // 新对象尚未分配编号，提交时才确定。
  Filesystem() = default;

  // 按对端特性编码内层地图，并附带镜像配置。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 兼容未携带镜像配置的旧版文件系统记录。
  void decode(ceph::buffer::list::const_iterator& p);

  void dump(ceph::Formatter *f) const;
  void print(std::ostream& out) const;

  // 判断提升备用进程时能否扩充文件系统兼容特性。
  bool is_upgradeable() const {
    // 允许回放备用时，即使没有实际跟随者也会限制升级。
    bool asr = mds_map.allows_standby_replay();
    // 成员数包含待接管的 rank，在线数只统计已有持有者的 rank。
    auto in_mds = mds_map.get_num_in_mds();
    auto up_mds = mds_map.get_num_up_mds();
    // 无成员时直接允许，否则需关闭回放备用且仅有一个成员或无人在线。
    return
              /* fs was "down" */
              (in_mds == 0)
              /* max_mds was set to 1; asr must be disabled */
           || (!asr && in_mds == 1)
              /* max_mds any value and all MDS were failed; asr must be disabled */
           || (!asr && up_mds == 0);
  }

  /**
   * Return true if a daemon is already assigned as
   * STANDBY_REPLAY for the gid `who`
   */
  // 检查给定进程所在 rank 是否已有回放跟随者。
  bool has_standby_replay(mds_gid_t who) const
  {
    return get_standby_replay(who) != MDS_GID_NONE;
  }
  // 按所属 rank 查找跟随者，未找到返回空编号。
  mds_gid_t get_standby_replay(mds_gid_t who) const;
  // 判断进程自身是否处于回放备用状态。
  bool is_standby_replay(mds_gid_t who) const
  {
    auto p = mds_map.mds_info.find(who);
    // 本文件系统查不到该进程时也返回假。
    if (p != mds_map.mds_info.end() &&
	p->second.state == MDSMap::STATE_STANDBY_REPLAY) {
      return true;
    }
    return false;
  }

  // 只读借用当前文件系统的元数据服务地图。
  const auto& get_mds_map() const
  {
    return mds_map;
  }
  // 提供可写地图，版本更新由外层变更路径负责。
  auto& get_mds_map()
  {
    return mds_map;
  }

  // 镜像监听器借用此配置比较前后两版对端。
  const auto& get_mirror_info() const
  {
    return mirror_info;
  }
  // 允许修改本文件系统的镜像开关和对端集合。
  auto& get_mirror_info()
  {
    return mirror_info;
  }

  // 读取全局文件系统表所用的键。
  auto get_fscid() const
  {
    return fscid;
  }

private:
  // 交换编号后由外层地图修正对象内的编号。
  void set_fscid(fs_cluster_id_t new_fscid) {
    fscid = new_fscid;
  }

  // 允许全局地图同时维护索引与对象内部状态。
  friend class FSMap;

  // 尚未提交的新对象以空编号表示未分配。
  fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;
  // 单个文件系统的成员、状态及存储池配置。
  MDSMap mds_map;
  // 与该文件系统一同编码的镜像目标。
  MirrorInfo mirror_info;
};
WRITE_CLASS_ENCODER_FEATURES(Filesystem)

// 监视器用全局地图协调各文件系统的 rank 分配及共享备用池。
class FSMap {
public:
  // 地图生成时间使用实时时钟，供跨进程传递。
  using real_clock = ceph::real_clock;
  // 已分配和空闲进程共用同一信息结构。
  using mds_info_t = MDSMap::mds_info_t;
  // 文件系统以集群内唯一编号索引。
  using fsmap = typename std::map<fs_cluster_id_t, Filesystem>;
  // 外部只读遍历按编号递增。
  using const_iterator = typename fsmap::const_iterator;
  // 内部可写遍历用于逐个更新文件系统。
  using iterator = typename fsmap::iterator;

  // 新写出的全局地图结构版本，独立于业务版本号。
  static const version_t STRUCT_VERSION = 8;
  // 低于此结构版本的记录被判为旧格式。
  static const version_t STRUCT_VERSION_TRIM_TO = 7;

  // 初始化新文件系统继承的默认兼容集合。
  FSMap() : default_compat(MDSMap::get_compat_set_default()) {}

  // 复制完整地图，包括历史开关和最近解码的结构版本。
  FSMap(const FSMap &rhs)
    :
      epoch(rhs.epoch),
      btime(rhs.btime),
      next_filesystem_id(rhs.next_filesystem_id),
      legacy_client_fscid(rhs.legacy_client_fscid),
      default_compat(rhs.default_compat),
      enable_multiple(rhs.enable_multiple),
      ever_enabled_multiple(rhs.ever_enabled_multiple),
      mds_roles(rhs.mds_roles),
      standby_daemons(rhs.standby_daemons),
      standby_epochs(rhs.standby_epochs),
      struct_version(rhs.struct_version)
  {
    // 按值复制各文件系统，使后续修改不影响源地图。
    filesystems.clear();
    filesystems = rhs.filesystems;
  }

  // 替换索引和文件系统内容，历史开关与结构版本沿用目标值。
  FSMap &operator=(const FSMap &rhs);

  // 从编号最小的文件系统开始只读遍历。
  const_iterator begin() const {
    return filesystems.begin();
  }
  // 返回文件系统表的尾后位置。
  const_iterator end() const {
    return filesystems.end();
  }

  // 查询创建或重置文件系统使用的兼容基线。
  const CompatSet& get_default_compat() const {return default_compat;}
  // 允许更新全局默认值，已有文件系统持有各自的副本。
  CompatSet& get_default_compat() {return default_compat;}

  // 按允许的文件系统名裁剪当前视图，保留独立的备用进程表。
  void filter(const std::vector<std::string>& allowed)
  {
    // 名单为空表示不限制可见范围。
    if (allowed.empty()) {
      return;
    }

    // 先删除未获允许的文件系统，后续名称解析只能看见剩余项。
    erase_if(filesystems, [&](const auto& f) {
      return std::find(allowed.begin(), allowed.end(), f.second.mds_map.get_fs_name()) == allowed.end();
    });

    // 再按现存名称过滤角色索引，无归属的进程解析为空名称。
    erase_if(mds_roles, [&](const auto& r) {
      return std::find(allowed.begin(), allowed.end(), fs_name_from_gid(r.first)) == allowed.end();
    });
  }

  // 更新多文件系统开关，关闭时保留曾启用的记录。
  void set_enable_multiple(const bool v)
  {
    enable_multiple = v;
    // 开启后历史位保持为真。
    if (true == v) {
      ever_enabled_multiple = true;
    }
  }

  // 查询当前开关，历史位不参与返回值。
  bool get_enable_multiple() const
  {
    return enable_multiple;
  }

  // 指定旧客户端默认文件系统，允许用空编号撤销。
  void set_legacy_client_fscid(fs_cluster_id_t fscid)
  {
    // 非空编号必须已经登记。
    ceph_assert(fscid == FS_CLUSTER_ID_NONE || filesystems.count(fscid));
    legacy_client_fscid = fscid;
  }

  // 返回当前默认编号，可能未指定。
  fs_cluster_id_t get_legacy_client_fscid() const
  {
    return legacy_client_fscid;
  }

  // 仅计算全局空闲备用，不含已分配的回放跟随者。
  size_t get_num_standby() const {
    return standby_daemons.size();
  }

  // 任一文件系统报告降级即返回真。
  bool is_any_degraded() const;

  /**
   * Get state of all daemons (for all filesystems, including all standbys)
   */
  // 返回所有进程的独立副本，键为全局进程编号。
  std::map<mds_gid_t, mds_info_t> get_mds_info() const;

  // 在共享备用池中选择兼容候选，可传入需要尽量避开的地址。
  const mds_info_t* get_available_standby(
      const Filesystem& fs,
      boost::optional<const entity_addrvec_t&> avoid_addrs = boost::none) const;

  /**
   * Resolve daemon name to GID
   */
  // 按名称查全局编号，未命中返回空编号。
  mds_gid_t find_mds_gid_by_name(std::string_view s) const;

  /**
   * Resolve daemon name to status
   */
  // 借用首个同名进程的信息，查不到返回空指针。
  const mds_info_t* find_by_name(std::string_view name) const;

  /**
   * Does a daemon exist with this GID?
   */
  // 按角色索引检查进程是否存在，可限定可见文件系统名。
  bool gid_exists(mds_gid_t gid,
		  const std::vector<std::string>& in = {}) const
  {
    try {
      // 未登记的编号会在读取角色索引时抛出异常。
      std::string_view m = fs_name_from_gid(gid);
      // 没有限定名单时也承认尚未分配的备用进程。
      return in.empty() || std::find(in.begin(), in.end(), m) != in.end();
    } catch (const std::out_of_range&) {
      // 将角色索引缺项转换为否定结果。
      return false;
    }
  }

  /**
   * Does a daemon with this GID exist, *and* have an MDS rank assigned?
   */
  // 归属文件系统即视为有 rank，回放跟随者也满足条件。
  bool gid_has_rank(mds_gid_t gid) const
  {
    return gid_exists(gid) && mds_roles.at(gid) != FS_CLUSTER_ID_NONE;
  }

  /**
   * Which filesystem owns this GID?
   */
  // 缺失和未分配均返回空编号，需区分时先检查存在性。
  fs_cluster_id_t fscid_from_gid(mds_gid_t gid) const {
    if (!gid_exists(gid)) {
      return FS_CLUSTER_ID_NONE;
    }
    return mds_roles.at(gid);
  }

  /**
   * Insert a new MDS daemon, as a standby
   */
  // 注册尚未占有 rank 的普通备用进程。
  void insert(const MDSMap::mds_info_t &new_info);

  /**
   * Assign an MDS cluster standby replay rank to a standby daemon
   */
  // 绑定到指定文件系统及 rank 跟随回放，保留原持有者。
  void assign_standby_replay(
      const mds_gid_t standby_gid,
      const fs_cluster_id_t leader_ns,
      const mds_rank_t leader_rank);

  /**
   * Assign an MDS cluster rank to a standby daemon
   */
  // 按 rank 历史选择创建、启动或回放，并切换持有者。
  void promote(
      mds_gid_t standby_gid,
      fs_cluster_id_t fscid,
      mds_rank_t assigned_rank);

  /**
   * A daemon reports that it is STATE_STOPPED: remove it,
   * and the rank it held.
   *
   * @returns a list of any additional GIDs that were removed from the map
   * as a side effect (like standby replays)
   */
  // 正常停机保留已停记录，返回随之删除的跟随者编号。
  std::vector<mds_gid_t> stop(mds_gid_t who);

  /**
   * The rank held by 'who', if any, is to be relinquished, and
   * the state for the daemon GID is to be forgotten.
   */
  // 移除进程并记录调用方提供的隔离版本，按原状态安排重试。
  void erase(mds_gid_t who, epoch_t blocklist_epoch);

  /**
   * Update to indicate that the rank held by 'who' is damaged
   */
  // 将损坏的 rank 从普通接管路径中移出。
  void damaged(mds_gid_t who, epoch_t blocklist_epoch);

  /**
   * Update to indicate that the rank `rank` is to be removed
   * from the damaged list of the filesystem `fscid`
   */
  // 仅在确实移除损坏标记时转入待接管集合并返回真。
  bool undamaged(const fs_cluster_id_t fscid, const mds_rank_t rank);

  /**
   * Initialize a Filesystem and assign a fscid.  Update legacy_client_fscid
   * to point to the new filesystem if it's the only one.
   *
   * Caller must already have validated all arguments vs. the existing
   * FSMap and OSDMap contents.
   */
  // 先构造未登记的文件系统，恢复模式预置失败的零号 rank 并禁止加入。
  Filesystem create_filesystem(
      std::string_view name, int64_t metadata_pool, int64_t data_pool,
      uint64_t features, bool recover);

  /**
   * Commit the created filesystem to the FSMap.
   *
   */
  // 分配或沿用指定编号并插入本地图，首项成为旧客户端默认选择。
  const Filesystem& commit_filesystem(fs_cluster_id_t fscid, Filesystem fs);

  /**
   * Remove the filesystem (it must exist).  Caller should already
   * have failed out any MDSs that were assigned to the filesystem.
   */
  // 调用前须移除所属进程，删除后清理其他进程指向它的加入偏好。
  void erase_filesystem(fs_cluster_id_t fscid);

  /**
   * Reset all the state information (not configuration information)
   * in a particular filesystem.  Caller must have verified that
   * the filesystem already exists.
   */
  // 保留选定配置和历史 rank，重建零号 rank 等待回放。
  void reset_filesystem(fs_cluster_id_t fscid);

  /**
   * Mutator helper for Filesystem objects: expose a non-const
   * Filesystem pointer to `fn` and update epochs appropriately.
   */
  // 回调可用返回值声明是否变更，省略返回值时按已变更处理。
  template<typename T>
  void modify_filesystem(fs_cluster_id_t fscid, T&& fn)
  {
    // 直接修改表内对象，未知编号由有界查找拒绝。
    auto& fs = filesystems.at(fscid);
    bool did_update = true;

    // 可转换为布尔值时由回调决定是否刷新版本。
    if constexpr (std::is_convertible_v<std::invoke_result_t<T, Filesystem&>, bool>) {
      did_update = fn(fs);
    } else {
      // 其他返回类型不参与判断，沿用默认的已更新标记。
      fn(fs);
    }
    
    // 返回假只跳过版本和时间更新，不会回滚回调已做的写入。
    if (did_update) {
      fs.mds_map.epoch = epoch;
      fs.mds_map.modified = ceph_clock_now();
    }
  }

  /* This is method is written for the option of "ceph fs swap" commmand
   * that intiates swap of FSCIDs.
   */
  // 交换两条记录并修正内部编号，外部角色索引不在此接口中改写。
  void swap_fscids(fs_cluster_id_t fscid1, fs_cluster_id_t fscid2);

  /**
   * Apply a mutation to the mds_info_t structure for a particular
   * daemon (identified by GID), and make appropriate updates to epochs.
   */
  // 按进程归属选择修改位置，并推进对应的版本。
  template<typename T>
  void modify_daemon(mds_gid_t who, T&& fn)
  {
    // 先从角色索引确定进程信息存放在哪张表。
    const auto& fscid = mds_roles.at(who);
    // 无归属的进程单独维护版本，不能在回调中直接提升。
    if (fscid == FS_CLUSTER_ID_NONE) {
      auto& info = standby_daemons.at(who);
      fn(info);
      // 确认回调没有绕开分配流程改变普通备用状态。
      ceph_assert(info.state == MDSMap::STATE_STANDBY);
      // 下次为该备用进程生成地图时使用本轮版本。
      standby_epochs[who] = epoch;
    } else {
      auto& fs = filesystems.at(fscid);
      // 已分配进程包括回放跟随者，修改都反映在所属地图上。
      auto& info = fs.mds_map.mds_info.at(who);
      fn(info);
      // 同步所属地图版本和修改时间，使订阅者能看到更新。
      fs.mds_map.epoch = epoch;
      fs.mds_map.modified = ceph_clock_now();
    }
  }

  /**
   * Given that gid exists in a filesystem or as a standby, return
   * a reference to its info.
   */
  // 借用已登记进程的信息，调用方须保证编号存在。
  const mds_info_t& get_info_gid(mds_gid_t gid) const
  {
    auto fscid = mds_roles.at(gid);
    // 未分配者只在全局备用表中保存信息。
    if (fscid == FS_CLUSTER_ID_NONE) {
      return standby_daemons.at(gid);
    } else {
      // 已分配者按所属文件系统和进程编号两级定位。
      return filesystems.at(fscid).mds_map.mds_info.at(gid);
    }
  }

  // 返回借用的文件系统名称视图，未知进程会在查角色时抛出异常。
  std::string_view fs_name_from_gid(mds_gid_t gid) const
  {
    auto fscid = mds_roles.at(gid);
    // 未分配或所属文件系统已被过滤时返回空视图。
    if (fscid == FS_CLUSTER_ID_NONE or !filesystem_exists(fscid)) {
      return std::string_view();
    } else {
      return filesystems.at(fscid).mds_map.get_fs_name();
    }
  }

  // 调用前确认已有文件系统归属，再查自身跟随状态。
  bool is_standby_replay(mds_gid_t who) const
  {
    return filesystems.at(mds_roles.at(who)).is_standby_replay(who);
  }

  // 在给定进程的所属地图内找同一 rank 的回放备用。
  mds_gid_t get_standby_replay(mds_gid_t who) const
  {
    return filesystems.at(mds_roles.at(who)).get_standby_replay(who);
  }

  // 未选默认文件系统时返回空指针。
  const Filesystem* get_legacy_filesystem() const
  {
    if (legacy_client_fscid == FS_CLUSTER_ID_NONE) {
      return nullptr;
    } else {
      // 有默认编号时要求对应对象仍存在。
      return &filesystems.at(legacy_client_fscid);
    }
  }

  /**
   * A daemon has informed us of its offload targets
   */
  // 登记该进程报告的导出目标，不在此处转移目录权威。
  void update_export_targets(mds_gid_t who, const std::set<mds_rank_t> &targets)
  {
    // 目标 rank 只在上报进程所属的文件系统内解释。
    auto fscid = mds_roles.at(who);
    // 通过变更接口更新版本，供后续地图分发。
    modify_filesystem(fscid, [who, &targets](auto&& fs) {
      // 用本次上报的集合整体替换旧目标，空集合会清除旧值。
      fs.mds_map.mds_info.at(who).export_targets = targets;
    });
  }

  // 返回全局地图的业务版本。
  epoch_t get_epoch() const { return epoch; }
  // 构造下一版地图时推进全局版本，各子图按实际变更跟进。
  void inc_epoch() { epoch++; }

  // 在监视器编码待提交地图前记录生成时间。
  void set_btime() {
    btime = real_clock::now();
  }
  // 读取本版地图的实时时钟时间点。
  auto get_btime() const {
    return btime;
  }

  // 查询最近解码的格式版本，新建对象初始为零。
  version_t get_struct_version() const { return struct_version; }
  // 按格式门槛判断是否属于旧记录。
  bool is_struct_old() const {
    return struct_version < STRUCT_VERSION_TRIM_TO;
  }

  // 统计当前视图内的文件系统数目。
  size_t filesystem_count() const {
    return filesystems.size();
  }
  // 检查编号能否在当前视图内解析。
  bool filesystem_exists(fs_cluster_id_t fscid) const {
    return filesystems.count(fscid) > 0;
  }
  // 已知编号时返回表内引用，缺项会抛出异常。
  const Filesystem& get_filesystem(fs_cluster_id_t fscid) const {
    return filesystems.at(fscid);
  }
  // 要求表非空，取编号最小的一项，与旧客户端默认选择无关。
  const Filesystem& get_filesystem(void) const {
    return filesystems.at(filesystems.begin()->second.fscid);
  }
  // 按名称查找，缺项时返回空指针。
  Filesystem const* get_filesystem(std::string_view name) const;
  // 按进程归属定位文件系统，普通备用没有可查的所属项。
  const Filesystem& get_filesystem(mds_gid_t gid) const {
    return filesystems.at(mds_roles.at(gid));
  }

  // 先尝试十进制编号，再按原名匹配，成功才写出对象指针。
  int parse_filesystem(std::string_view ns_str, Filesystem const** result) const;

  // 解析角色后再按文件系统名称限制可见范围。
  int parse_role(
      std::string_view role_str,
      mds_role_t *role,
      std::ostream &ss,
      const std::vector<std::string> &filter) const;

  // 无前缀时使用旧客户端默认文件系统，要求 rank 属于成员集合。
  int parse_role(
      std::string_view role_str,
      mds_role_t *role,
      std::ostream &ss) const;

  /**
   * Return true if this pool is in use by any of the filesystems
   */
  // 检查数据池和元数据池是否仍被任一文件系统引用。
  bool pool_in_use(int64_t poolid) const;

  // 同一 rank 的回放备用优先，已冻结的跟随者会阻止回退选择。
  const mds_info_t* find_replacement_for(mds_role_t role) const;

  // 合并各文件系统健康摘要，可选填充明细。
  void get_health(std::list<std::pair<health_status_t,std::string> >& summary,
		  std::list<std::pair<health_status_t,std::string> > *detail) const;

  // 汇总无候选的失败 rank 和共享备用缺口。
  void get_health_checks(health_check_map_t *checks) const;

  // 更新各地图的备用数量预期，返回是否有配置变化。
  bool check_health(void);

  // 借用全局进程到文件系统的归属索引。
  const auto& get_mds_roles() const {
    return mds_roles;
  }

  // 只读访问尚未绑定 rank 的备用进程。
  const auto& get_standby_daemons() const {
    return standby_daemons;
  }

  // 读取每个普通备用最近一次变更的版本。
  const auto& get_standby_epochs() const {
    return standby_epochs;
  }

  /**
   * Assert that the FSMap, Filesystem, MDSMap, mds_info_t relations are
   * all self-consistent.
   */
  // 核对跨表一致性，待提交地图还须遵守回放备用开关。
  void sanity(bool pending=false) const;

  // 以当前格式写出全局地图，并为嵌套结构传递对端特性。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 从迭代器所指位置恢复一版地图。
  void decode(ceph::buffer::list::const_iterator& p);
  // 从缓冲区开头读取，复用迭代器解码路径。
  void decode(ceph::buffer::list& bl) {
    auto p = bl.cbegin();
    decode(p);
  }
  // 按外部存储池存在性查询清除各地图中失效的数据池引用。
  void sanitize(const std::function<bool(int64_t pool)>& pool_exists);

  void print(std::ostream& out) const;
  void print_summary(ceph::Formatter *f, std::ostream *out) const;
  void print_daemon_summary(std::ostream& out) const;
  void print_fs_summary(std::ostream& out) const;

  void dump(ceph::Formatter *f) const;
  static std::list<FSMap> generate_test_instances();

protected:
  // 内部变更路径可从首项开始取得可写引用。
  iterator begin() {
    return filesystems.begin();
  }
  // 可写遍历的结束位置与只读视图一致。
  iterator end() {
    return filesystems.end();
  }

  // Scoring hierarchy for standby daemon anti-affinity selection
  // 先按是否命中避让主机分层，再按加入偏好比较，分数高者优先。
  enum StandbyScore {
    // 尚未选出任何合格进程。
    SCORE_NONE              = -1,

    // Tier 2: Same-host fallbacks
    // 同机且偏好其他文件系统，只在允许借用时考虑。
    SCORE_FALLBACK_OTHER_FS = 1,
    // 同机但没有指定加入目标。
    SCORE_FALLBACK_VANILLA  = 2,
    // 同机并明确偏好当前文件系统。
    SCORE_FALLBACK_MATCH    = 3,

    // Tier 1: Different-host preferred
    // 未命中避让主机，即使偏好其他目标也高于同机候选。
    SCORE_PREF_OTHER_FS     = 4,
    // 未命中避让主机且没有加入偏好。
    SCORE_PREF_VANILLA      = 5,
    // 未命中避让主机且偏好匹配，可提前结束查找。
    SCORE_PREF_MATCH        = 6
  };

  // 全局地图版本，零表示尚未推进。
  epoch_t epoch = 0;
  // 本版地图生成时间，初始为实时时钟零点。
  ceph::real_time btime = real_clock::zero();

  // 自动分配从保留的匿名编号之后开始。
  uint64_t next_filesystem_id = FS_CLUSTER_ID_ANONYMOUS + 1;
  // 未指明文件系统的旧客户端使用此编号，允许为空。
  fs_cluster_id_t legacy_client_fscid = FS_CLUSTER_ID_NONE;
  // 新建或重置时复制的兼容基线。
  CompatSet default_compat;
  // 当前是否允许多个文件系统。
  bool enable_multiple = true;
  // 曾启用多文件系统的历史标记，关闭开关时不清除。
  bool ever_enabled_multiple = true; // < the cluster had multiple FS enabled once

  // 按文件系统编号持有各自的成员地图和镜像配置。
  fsmap filesystems;

  // Remember which Filesystem an MDS daemon's info is stored in
  // (or in standby_daemons for FS_CLUSTER_ID_NONE)
  // 从进程全局编号定位所属文件系统，空编号指向共享备用池。
  std::map<mds_gid_t, fs_cluster_id_t> mds_roles;

  // For MDS daemons not yet assigned to a Filesystem
  // 按进程编号保存尚未分配的备用信息。
  std::map<mds_gid_t, mds_info_t> standby_daemons;
  // 每个普通备用独立记录最近变更的全局版本。
  std::map<mds_gid_t, epoch_t> standby_epochs;

private:
  // 记录解码输入的格式版本，与本地编码常量分开保存。
  epoch_t struct_version = 0;
};
WRITE_CLASS_ENCODER_FEATURES(FSMap)

inline std::ostream& operator<<(std::ostream& out, const FSMap& m) {
  m.print_summary(NULL, &out);
  return out;
}

#endif
