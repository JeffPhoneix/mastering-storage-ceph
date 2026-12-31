// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_NAMESPACE_REPLAYER_H
#define CEPH_RBD_MIRROR_NAMESPACE_REPLAYER_H

#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "include/rados/librados.hpp"

#include "tools/rbd_mirror/ImageDeleter.h"
#include "tools/rbd_mirror/ImageMap.h"
#include "tools/rbd_mirror/InstanceReplayer.h"
#include "tools/rbd_mirror/InstanceWatcher.h"
#include "tools/rbd_mirror/MirrorStatusUpdater.h"
#include "tools/rbd_mirror/PoolWatcher.h"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/image_map/Types.h"
#include "tools/rbd_mirror/pool_watcher/Types.h"

#include <memory>
#include <string>
#include <vector>

class AdminSocketHook;

namespace journal { struct CacheManagerHandler; }

namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

struct PoolMetaCache;
template <typename> class ServiceDaemon;
template <typename> class Throttler;
template <typename> struct Threads;

/**
 * Controls mirroring for a single remote cluster.
 */
// 管理一对命名空间的实例回放，只有领导实例额外维护目录和分配表。
template <typename ImageCtxT = librbd::ImageCtx>
class NamespaceReplayer {
public:
  // 池层传入两端名称及共享资源，负责在异步关闭后删除返回对象。
  static NamespaceReplayer *create(
      const std::string &local_name,
      const std::string &remote_name,
      librados::IoCtx &local_ioctx,
      librados::IoCtx &remote_ioctx,
      const std::string &local_mirror_uuid,
      const std::string &local_mirror_peer_uuid,
      const RemotePoolMeta& remote_pool_meta,
      Threads<ImageCtxT> *threads,
      Throttler<ImageCtxT> *image_sync_throttler,
      Throttler<ImageCtxT> *image_deletion_throttler,
      ServiceDaemon<ImageCtxT> *service_daemon,
      journal::CacheManagerHandler *cache_manager_handler,
      PoolMetaCache* pool_meta_cache) {
    return new NamespaceReplayer(local_name, remote_name, local_ioctx, remote_ioctx,
                                 local_mirror_uuid, local_mirror_peer_uuid,
                                 remote_pool_meta, threads,
                                 image_sync_throttler, image_deletion_throttler,
                                 service_daemon, cache_manager_handler,
                                 pool_meta_cache);
  }

  // 复制两端池上下文以独立设置命名空间，借用池级限流器。
  NamespaceReplayer(const std::string &local_name,
                    const std::string &remote_name,
                    librados::IoCtx &local_ioctx,
                    librados::IoCtx &remote_ioctx,
                    const std::string &local_mirror_uuid,
                    const std::string& local_mirror_peer_uuid,
                    const RemotePoolMeta& remote_pool_meta,
                    Threads<ImageCtxT> *threads,
                    Throttler<ImageCtxT> *image_sync_throttler,
                    Throttler<ImageCtxT> *image_deletion_throttler,
                    ServiceDaemon<ImageCtxT> *service_daemon,
                    journal::CacheManagerHandler *cache_manager_handler,
                    PoolMetaCache* pool_meta_cache);
  // 监听器保存本对象地址，禁止复制。
  NamespaceReplayer(const NamespaceReplayer&) = delete;
  // 禁止赋值替换正在接收异步事件的对象。
  NamespaceReplayer& operator=(const NamespaceReplayer&) = delete;

  // 汇总实例回放和已创建目录观察器的封禁状态。
  bool is_blocklisted() const;

  // 建立实例接收分配的能力，回调不等待取得领导权。
  void init(Context *on_finish);
  // 先退出领导角色，再停实例，全部清理后交还回调。
  void shut_down(Context *on_finish);

  // 池取得领导权后建立本命名空间的分配和目录监听。
  void handle_acquire_leader(Context *on_finish);
  // 释放领导专属资源，保留可接收分配的实例服务。
  void handle_release_leader(Context *on_finish);
  // 将新的领导实例地址用于后续同步请求。
  void handle_update_leader(const std::string &leader_instance_id);
  // 将加入的实例交给当前分配表。
  void handle_instances_added(const std::vector<std::string> &instance_ids);
  // 通知分配表重新处理离开实例的任务。
  void handle_instances_removed(const std::vector<std::string> &instance_ids);

  void print_status(Formatter *f);
  // 手动启动本实例已接管的镜像。
  void start();
  // 暂停实例回放，保留命名空间和订阅。
  void stop();
  // 要求实例重新启动其镜像回放器。
  void restart();
  // 将刷新请求传给实例持有的各镜像。
  void flush();

  // 返回本地命名空间名，空串表示默认空间。
  std::string get_local_namespace();
  // 返回构造时绑定的远端名，供池层检测映射变化。
  std::string get_remote_namespace();

private:
  /**
   * @verbatim
   *
   * <uninitialized> <------------------------------------\
   *    | (init)                 ^ (error)                |
   *    v                        *                        |
   * INIT_LOCAL_STATUS_UPDATER * *   * * * * * * > SHUT_DOWN_LOCAL_STATUS_UPDATER
   *    |                            * (error)            ^
   *    v                            *                    |
   * INIT_REMOTE_STATUS_UPDATER  * * *   * * * * > SHUT_DOWN_REMOTE_STATUS_UPDATER
   *    |                                * (error)        ^
   *    v                                *                |
   * INIT_INSTANCE_REPLAYER  * * * * * * *   * * > SHUT_DOWN_INSTANCE_REPLAYER
   *    |                                    *            ^
   *    v                                    *            |
   * INIT_INSTANCE_WATCHER * * * * * * * * * *     SHUT_DOWN_INSTANCE_WATCHER
   *    |                       (error)                   ^
   *    |                                                 |
   *    v                                          STOP_INSTANCE_REPLAYER
   *    |                                                 ^
   *    |    (shut down)                                  |
   *    |  /----------------------------------------------/
   *    v  |
   * <follower> <---------------------------\
   *    .                                   |
   *    .                                   |
   *    v (leader acquired)                 |
   * INIT_IMAGE_MAP                         |
   *    |                                   |
   *    v                                   |
   * INIT_LOCAL_POOL_WATCHER             SHUT_DOWN_IMAGE_MAP
   *    |                                   ^
   *    v                                   |
   * INIT_REMOTE_POOL_WATCHER            SHUT_DOWN_POOL_WATCHERS
   *    |                                   ^
   *    v                                   |
   * INIT_IMAGE_DELETER                  SHUT_DOWN_IMAGE_DELETER
   *    |                                   ^
   *    v                                   .
   * <leader> <-----------\                 .
   *    .                 |                 .
   *    . (image update)  |                 .
   *    . . > NOTIFY_INSTANCE_WATCHER       .
   *    .                                   .
   *    . (leader lost / shut down)         .
   *    . . . . . . . . . . . . . . . . . . .
   *
   * @endverbatim
   */

  // 为两侧目录复用同一回调，同时约定本地来源的表示。
  struct PoolWatcherListener : public pool_watcher::Listener {
    // 借用拥有该监听器的命名空间对象。
    NamespaceReplayer *namespace_replayer;
    // 为真时把本地镜像 UUID 转成空串。
    bool local;

    // 构造后固定监听的方向，避免按镜像名判断来源。
    PoolWatcherListener(NamespaceReplayer *namespace_replayer, bool local)
      : namespace_replayer(namespace_replayer), local(local) {
    }

    // 将两组差异的所有权交给同一分配入口。
    void handle_update(const std::string &mirror_uuid,
                       ImageIds &&added_image_ids,
                       ImageIds &&removed_image_ids) override {
      // 远端保留真实 UUID，以便单独撤销该来源。
      namespace_replayer->handle_update((local ? "" : mirror_uuid),
				   std::move(added_image_ids),
                                   std::move(removed_image_ids));
    }
  };

  // 将分配策略的决定转交实例间通知通道。
  struct ImageMapListener : public image_map::Listener {
    // 回调借用命名空间，由它持有实例观察器。
    NamespaceReplayer *namespace_replayer;

    // 将分配回调绑定到创建此表的命名空间。
    ImageMapListener(NamespaceReplayer *namespace_replayer)
      : namespace_replayer(namespace_replayer) {
    }

    // 把接管请求和完成回调转给目标实例通知路径。
    void acquire_image(const std::string &global_image_id,
                       const std::string &instance_id,
                       Context* on_finish) override {
      namespace_replayer->handle_acquire_image(global_image_id, instance_id,
                                          on_finish);
    }

    // 要求原实例释放指定全局镜像。
    void release_image(const std::string &global_image_id,
                       const std::string &instance_id,
                       Context* on_finish) override {
      namespace_replayer->handle_release_image(global_image_id, instance_id,
                                          on_finish);
    }

    // 仅报告指定远端移除镜像，保留来源标识。
    void remove_image(const std::string &mirror_uuid,
                      const std::string &global_image_id,
                      const std::string &instance_id,
                      Context* on_finish) override {
      namespace_replayer->handle_remove_image(mirror_uuid, global_image_id,
                                         instance_id, on_finish);
    }
  };

  // 将两侧目录差异投影为分配表使用的全局 ID。
  void handle_update(const std::string &mirror_uuid,
                     ImageIds &&added_image_ids,
                     ImageIds &&removed_image_ids);

  // 此处仅声明连接接口，当前两端连接由池层建立。
  int init_rados(const std::string &cluster_name,
                 const std::string &client_name,
                 const std::string &mon_host,
                 const std::string &key,
                 const std::string &description, RadosRef *rados_ref,
                 bool strip_cluster_overrides);

  // 为本地命名空间创建状态写入器。
  void init_local_status_updater();
  // 本地状态就绪后才启动远端状态写入器。
  void handle_init_local_status_updater(int r);

  // 在远端以本地镜像 UUID 区分状态来源。
  void init_remote_status_updater();
  // 远端初始化失败时先撤销本地状态写入器。
  void handle_init_remote_status_updater(int r);

  // 创建本实例的逐镜像回放管理器。
  void init_instance_replayer();
  // 成功后登记唯一对等端，失败则逆序关闭状态写入器。
  void handle_init_instance_replayer(int r);

  // 挂接接收镜像分配和同步请求的实例通道。
  void init_instance_watcher();
  // 成功交付初始化回调，失败从实例回放层回滚。
  void handle_init_instance_watcher(int r);

  // 请求停止已有镜像并等待在途操作。
  void stop_instance_replayer();
  // 停止返回后继续注销实例通道。
  void handle_stop_instance_replayer(int r);

  // 异步关闭接收分配的观察器。
  void shut_down_instance_watcher();
  // 移除观察器后才能释放它引用的回放管理器。
  void handle_shut_down_instance_watcher(int r);

  // 关闭实例的镜像管理和后台任务。
  void shut_down_instance_replayer();
  // 实例退出后开始撤销状态写入器。
  void handle_shut_down_instance_replayer(int r);

  // 先关闭对等端引用的远端状态写入器。
  void shut_down_remote_status_updater();
  // 回收远端对象后继续关闭本地对象。
  void handle_shut_down_remote_status_updater(int r);

  // 关闭初始化链最早建立的本地状态写入器。
  void shut_down_local_status_updater();
  // 核对资源已清空并交付保存的初始化或关闭结果。
  void handle_shut_down_local_status_updater(int r);

  // 由本实例身份创建领导角色的镜像分配表。
  void init_image_map(Context *on_finish);
  // 分配表初始化成功才交给成员持有。
  void handle_init_image_map(int r, ImageMap<ImageCtxT> *image_map,
                             Context *on_finish);

  // 先订阅本地目录并取回初始镜像集合。
  void init_local_pool_watcher(Context *on_finish);
  // 本地目录不可用时撤销已建的领导资源。
  void handle_init_local_pool_watcher(int r, Context *on_finish);

  // 用远端池的镜像 UUID 标记另一侧目录。
  void init_remote_pool_watcher(Context *on_finish);
  // 远端目录暂缺时允许等待后台重试。
  void handle_init_remote_pool_watcher(int r, Context *on_finish);

  // 启动受池级并发限制的本地镜像删除任务。
  void init_image_deleter(Context* on_finish);
  // 删除器初始化完成后才能确认领导角色就绪。
  void handle_init_image_deleter(int r, Context* on_finish);

  // 从删除器开始逆序退出领导角色。
  void shut_down_image_deleter(Context* on_finish);
  // 释放删除器后继续撤销目录订阅。
  void handle_shut_down_image_deleter(int r, Context* on_finish);

  // 汇合已创建的两侧观察器的关闭回调。
  void shut_down_pool_watchers(Context *on_finish);
  // 目录通知排空后再关闭分配表。
  void handle_shut_down_pool_watchers(int r, Context *on_finish);

  // 停止分配策略和在途映射工作。
  void shut_down_image_map(Context *on_finish);
  // 释放分配表后交由实例清退已接管的镜像。
  void handle_shut_down_image_map(int r, Context *on_finish);

  // 向选定实例发送接管通知并传递完成回调。
  void handle_acquire_image(const std::string &global_image_id,
                            const std::string &instance_id,
                            Context* on_finish);
  // 向当前持有实例发送释放通知。
  void handle_release_image(const std::string &global_image_id,
                            const std::string &instance_id,
                            Context* on_finish);
  // 通知持有实例某个远端已不再提供此镜像。
  void handle_remove_image(const std::string &mirror_uuid,
                           const std::string &global_image_id,
                           const std::string &instance_id,
                           Context* on_finish);

  // 本地命名空间也是池层管理表的键。
  std::string m_local_namespace_name;
  // 映射目标可能与本地名称不同。
  std::string m_remote_namespace_name;
  // 独立指向本地命名空间的目录和实例对象。
  librados::IoCtx m_local_io_ctx;
  // 独立指向远端命名空间的镜像和状态对象。
  librados::IoCtx m_remote_io_ctx;
  // 本地池镜像身份，用于标记远端状态来源。
  std::string m_local_mirror_uuid;
  // 本地对等端配置中登记的 UUID。
  std::string m_local_mirror_peer_uuid;
  // 首次轮询取得的远端池身份副本。
  RemotePoolMeta m_remote_pool_meta;
  // 借用守护进程的异步执行资源。
  Threads<ImageCtxT> *m_threads;
  // 池内共享的镜像同步并发额度。
  Throttler<ImageCtxT> *m_image_sync_throttler;
  // 池内共享的镜像删除并发额度。
  Throttler<ImageCtxT> *m_image_deletion_throttler;
  // 借用服务对象以登记命名空间镜像数。
  ServiceDaemon<ImageCtxT> *m_service_daemon;
  // 传给逐镜像回放器的日志缓存管理接口。
  journal::CacheManagerHandler *m_cache_manager_handler;
  // 供克隆和快照回放按池查询身份。
  PoolMetaCache* m_pool_meta_cache;

  // 保护启停回调、组件指针的访问及目录事件转交。
  mutable ceph::mutex m_lock;

  // 初始化出错时跨清理步骤保留原错误，正常关闭默认返回零。
  int m_ret_val = 0;
  // 初始化和关闭共用一个完成槽，领导权切换另传回调。
  Context *m_on_finish = nullptr;

  // 实例回放器借用的本地状态写入器。
  std::unique_ptr<MirrorStatusUpdater<ImageCtxT>> m_local_status_updater;
  // 通过对等端传给镜像回放器的远端状态写入器。
  std::unique_ptr<MirrorStatusUpdater<ImageCtxT>> m_remote_status_updater;

  // 将本地事件来源改为空串的监听器。
  PoolWatcherListener m_local_pool_watcher_listener;
  // 领导实例先建立的本地目录订阅。
  std::unique_ptr<PoolWatcher<ImageCtxT>> m_local_pool_watcher;

  // 保留远端镜像 UUID 的监听器。
  PoolWatcherListener m_remote_pool_watcher_listener;
  // 本地目录就绪后才创建的远端订阅。
  std::unique_ptr<PoolWatcher<ImageCtxT>> m_remote_pool_watcher;

  // 每个实例都可管理分配给自己的镜像。
  std::unique_ptr<InstanceReplayer<ImageCtxT>> m_instance_replayer;
  // 仅在领导阶段负责清理本地镜像。
  std::unique_ptr<ImageDeleter<ImageCtxT>> m_image_deleter;

  // 连接分配决策和实例通知的回调对象。
  ImageMapListener m_image_map_listener;
  // 领导阶段按全局镜像 ID 维护实例归属。
  std::unique_ptr<ImageMap<ImageCtxT>> m_image_map;

  // 即使是跟随者也要接收任务和定位领导实例。
  std::unique_ptr<InstanceWatcher<ImageCtxT>> m_instance_watcher;
};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::NamespaceReplayer<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_NAMESPACE_REPLAYER_H
