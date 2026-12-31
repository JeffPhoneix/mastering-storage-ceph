// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_CLUSTER_WATCHER_H
#define CEPH_RBD_MIRROR_CLUSTER_WATCHER_H

#include <map>
#include <memory>
#include <set>

#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include "include/rados/librados.hpp"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/service_daemon/Types.h"
#include <unordered_map>

namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> class ServiceDaemon;

/**
 * Tracks mirroring configuration for pools in a single
 * cluster.
 */
// 向 Mirror 提供本地池可接收的对端配置，供下一轮调整池级回放器。
class ClusterWatcher {
public:
  // 对端集合按站点配置的 UUID 判重。
  struct PeerSpecCompare {
    // 地址或密钥差异不改变同一 UUID 在集合中的位置。
    bool operator()(const PeerSpec& lhs, const PeerSpec& rhs) const {
      return (lhs.uuid < rhs.uuid);
    }
  };
  // 每个池只保留允许本地接收的对端。
  typedef std::set<PeerSpec, PeerSpecCompare> Peers;
  // 以本地池编号为键，空集合表示该池没有入站对端。
  typedef std::map<int64_t, Peers>  PoolPeers;

  // 与调用方共用发布锁，并借用守护进程的池登记接口。
  ClusterWatcher(RadosRef cluster, ceph::mutex &lock,
                 ServiceDaemon<librbd::ImageCtx>* service_daemon);
  // 连接由共享引用管理，外部锁和服务对象仍归调用方。
  ~ClusterWatcher() = default;
  // 禁止复制或赋值，以免两份扫描状态维护同一组池告警。
  ClusterWatcher(const ClusterWatcher&) = delete;
  ClusterWatcher& operator=(const ClusterWatcher&) = delete;

  // Caller controls frequency of calls
  // 调用方在锁外串行刷新，扫描期间仍可读取上次发布的配置。
  void refresh_pools();
  // 返回内部映射的引用，遍历期间须继续持有共享锁。
  const PoolPeers& get_pool_peers() const;
  // 在同一把锁下复制最近一次读取成功的站点名。
  std::string get_site_name() const;

private:
  // 每个池记录一个可复用的服务告警编号。
  typedef std::unordered_map<int64_t, service_daemon::CalloutId> ServicePools;

  // 保持本地集群连接，供池枚举和监视器命令共用。
  RadosRef m_cluster;
  // 与 Mirror 协调对端表和站点名的发布与读取。
  ceph::mutex &m_lock;
  // 用于登记池及更新对应的配置告警。
  ServiceDaemon<librbd::ImageCtx>* m_service_daemon;

  // 跨轮保留服务登记，扫描结束时据此撤销消失的池。
  ServicePools m_service_pools;
  // 最近发布的扫描结果，单池读取失败时可能缺项。
  PoolPeers m_pool_peers;
  // 读取失败沿用旧值，首次成功前为空。
  std::string m_site_name;

  // 枚举基础池并筛出可用于接收镜像的配置。
  void read_pool_peers(PoolPeers *pool_peers);

  // 返回读取结果，由刷新入口决定是否替换名称。
  int read_site_name(std::string* site_name);

  // 按池编号和对端 UUID 补充可选的连接参数。
  int resolve_peer_site_config_keys(
      int64_t pool_id, const std::string& pool_name, PeerSpec* peer);
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_CLUSTER_WATCHER_H
