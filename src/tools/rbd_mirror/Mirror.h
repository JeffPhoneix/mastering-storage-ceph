// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_H
#define CEPH_RBD_MIRROR_H

#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "include/rados/librados.hpp"
#include "include/utime.h"
#include "ClusterWatcher.h"
#include "PoolReplayer.h"
#include "tools/rbd_mirror/Types.h"

#include <set>
#include <map>
#include <memory>
#include <atomic>

namespace journal { class CacheManagerHandler; }

namespace librbd { struct ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct ServiceDaemon;
template <typename> struct Threads;
class CacheManagerHandler;
class MirrorAdminSocketHook;
class PoolMetaCache;

/**
 * Contains the main loop and overall state for rbd-mirror.
 *
 * Sets up mirroring, and coordinates between noticing config
 * changes and applying them.
 */
// 以本地集群配置为依据，管理各池与对端组合的重放器。
class Mirror {
public:
  // 保存进程上下文和连接参数，实际联网推迟到初始化。
  Mirror(CephContext *cct, const std::vector<const char*> &args);
  // 池重放器和共享回调持有唯一宿主，禁止复制。
  Mirror(const Mirror&) = delete;
  // 禁止赋值替换正在管理的资源集合。
  Mirror& operator=(const Mirror&) = delete;
  // 析构时撤销外部入口，池重放器随成员释放。
  ~Mirror();

  // 连接本地集群并注册服务，成功后才可运行主循环。
  int init();
  // 周期刷新池配置并调节日志缓存，退出时请求所有池停止。
  void run();
  // 终止信号设置退出标志并唤醒主循环。
  void handle_signal(int signum);

  void print_status(Formatter *f);
  // 解除手动暂停并启动现有池的重放。
  void start();
  // 手动暂停重放，保留主循环和已建的池对象。
  void stop();
  // 解除暂停并把重启请求传给各池。
  void restart();
  // 仅在运行且未暂停时向各池转发刷新。
  void flush();
  // 请求各池让出领导职责，不改变主循环的运行状态。
  void release_leader();

private:
  // 按本地池编号组织的对端配置快照。
  typedef ClusterWatcher::PoolPeers PoolPeers;
  // 用池编号和对端参数共同定位一个池重放器。
  typedef std::pair<int64_t, PeerSpec> PoolPeer;

  // 持有主锁时删除过期组合并创建或恢复所需实例。
  void update_pool_replayers(const PoolPeers &pool_peers,
                             const std::string& site_name);

  // 此处仅有声明，当前构造函数直接创建缓存管理处理器。
  void create_cache_manager();
  // 主循环实际调用缓存处理器的无参方法。
  void run_cache_manager(utime_t *next_run_interval);

  // 进程上下文提供本地连接配置和各项周期参数。
  CephContext *m_cct;
  // 保留供新建池重放器解析的启动参数指针。
  std::vector<const char*> m_args;
  // 从进程上下文借用的共享线程、定时器和队列。
  Threads<librbd::ImageCtx> *m_threads = nullptr;
  // 保护池表、手动暂停和站点名，也供集群观察者发布配置。
  ceph::mutex m_lock = ceph::make_mutex("rbd::mirror::Mirror");
  // 让退出信号可以提前结束主循环的一秒等待。
  ceph::condition_variable m_cond;
  // 本地连接供配置发现和服务注册共用。
  RadosRef m_local;
  // 为各池提供共享的守护进程服务登记对象。
  std::unique_ptr<ServiceDaemon<librbd::ImageCtx>> m_service_daemon;

  // monitor local cluster for config changes in peers
  // 维护最近一次读取的本地池对端和站点名称。
  std::unique_ptr<ClusterWatcher> m_local_cluster_watcher;
  // 汇集各日志读取器的缓存请求并分配字节预算。
  std::unique_ptr<CacheManagerHandler> m_cache_manager_handler;
  // 跨池重放器共享的池元数据缓存。
  std::unique_ptr<PoolMetaCache> m_pool_meta_cache;
  // 每个池与对端组合独占对应重放器，删除表项会释放对象。
  std::map<PoolPeer, std::unique_ptr<PoolReplayer<>>> m_pool_replayers;
  // 终止信号置位，循环可在主锁外读取。
  std::atomic<bool> m_stopping = { false };
  // 手动暂停只阻止应用配置和调节缓存，不终止主循环。
  bool m_manual_stop = false;
  MirrorAdminSocketHook *m_asok_hook;
  // 保存上一轮应用的站点名，供下轮识别非空名称变化。
  std::string m_site_name;
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_H
