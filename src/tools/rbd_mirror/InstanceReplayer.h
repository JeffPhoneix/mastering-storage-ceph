// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_INSTANCE_REPLAYER_H
#define RBD_MIRROR_INSTANCE_REPLAYER_H

#include <map>
#include <sstream>

#include "common/AsyncOpTracker.h"
#include "common/Formatter.h"
#include "common/ceph_mutex.h"
#include "tools/rbd_mirror/Types.h"

namespace journal { struct CacheManagerHandler; }

namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> class ImageReplayer;
template <typename> class InstanceWatcher;
template <typename> class MirrorStatusUpdater;
struct PoolMetaCache;
template <typename> class ServiceDaemon;
template <typename> struct Threads;

// 管理本实例在一个池命名空间内接管的逐镜像回放器。
template <typename ImageCtxT = librbd::ImageCtx>
class InstanceReplayer {
public:
  // 绑定本地池及共享服务，初始化后再登记远端。
  static InstanceReplayer* create(
      librados::IoCtx &local_io_ctx, const std::string &local_mirror_uuid,
      Threads<ImageCtxT> *threads, ServiceDaemon<ImageCtxT> *service_daemon,
      MirrorStatusUpdater<ImageCtxT>* local_status_updater,
      journal::CacheManagerHandler *cache_manager_handler,
      PoolMetaCache* pool_meta_cache) {
    return new InstanceReplayer(local_io_ctx, local_mirror_uuid, threads,
                                service_daemon, local_status_updater,
                                cache_manager_handler, pool_meta_cache);
  }
  // 调用者须先完成关闭，释放所有逐镜像对象。
  void destroy() {
    delete this;
  }

  // 借用命名空间提供的上下文和服务，复制本地站点标识。
  InstanceReplayer(librados::IoCtx &local_io_ctx,
                   const std::string &local_mirror_uuid,
                   Threads<ImageCtxT> *threads,
                   ServiceDaemon<ImageCtxT> *service_daemon,
                   MirrorStatusUpdater<ImageCtxT>* local_status_updater,
                   journal::CacheManagerHandler *cache_manager_handler,
                   PoolMetaCache* pool_meta_cache);
  // 销毁时检查定时器、在途操作和镜像表均已清空。
  ~InstanceReplayer();

  // 返回巡检是否曾从已停止的镜像发现访问被封禁。
  bool is_blocklisted() const;

  // 等待周期检查安装完成。
  int init();
  // 等待全部回放器停止并销毁。
  void shut_down();

  // 异步启动检查，无需已有镜像分配。
  void init(Context *on_finish);
  // 阻止巡检重新启动镜像，排空操作后通知调用者。
  void shut_down(Context *on_finish);

  // 登记供新建回放器使用的远端，当前接管路径要求恰有一个。
  void add_peer(const Peer<ImageCtxT>& peer);

  // 接受分配后异步应答，重复分配会重启既有回放器。
  void acquire_image(InstanceWatcher<ImageCtxT> *instance_watcher,
                     const std::string &global_image_id, Context *on_finish);
  // 从分配表移除镜像，已存在时等停止销毁后才应答。
  void release_image(const std::string &global_image_id, Context *on_finish);
  // 触发重新检查远端是否消失，删除决策留给逐镜像引导。
  void remove_peer_image(const std::string &global_image_id,
                         const std::string &peer_mirror_uuid,
                         Context *on_finish);

  // 释放当前所有分配，保留实例自身的巡检能力。
  void release_all(Context *on_finish);

  void print_status(Formatter *f);
  // 手动启动全部已分配镜像并恢复自动启动。
  void start();
  // 发出手动停止请求，内部跟踪整批完成。
  void stop();
  // 清除实例手动停止标志，逐镜像执行停止再启动。
  void restart();
  // 依次请求正在回放的镜像刷新进度。
  void flush();

  // 提供回调时，整批停止之后还要等已跟踪操作结束。
  void stop(Context *on_finish);

private:
  /**
   * @verbatim
   *
   * <uninitialized> <-------------------\
   *    | (init)                         |                    (repeat for each
   *    v                             STOP_IMAGE_REPLAYER ---\ image replayer)
   * SCHEDULE_IMAGE_STATE_CHECK_TASK     ^         ^         |
   *    |                                |         |         |
   *    v          (shut_down)           |         \---------/
   * <initialized> -----------------> WAIT_FOR_OPS
   *
   * @endverbatim
   */

  // 保存远端连接信息，新增镜像时从中取出唯一对端。
  typedef std::set<Peer<ImageCtxT>> Peers;

  // 引用本地池和命名空间，需覆盖回放器的使用期。
  librados::IoCtx &m_local_io_ctx;
  // 传给逐镜像引导过程的本地镜像站点标识。
  std::string m_local_mirror_uuid;
  // 借用计时服务及执行启停回调的工作队列。
  Threads<ImageCtxT> *m_threads;
  // 接收本命名空间内的镜像统计。
  ServiceDaemon<ImageCtxT> *m_service_daemon;
  // 供逐镜像回放器发布本地镜像状态。
  MirrorStatusUpdater<ImageCtxT>* m_local_status_updater;
  // 传给回放器的日志缓存管理接口。
  journal::CacheManagerHandler *m_cache_manager_handler;
  // 共享池元数据，供回放器引导时查询。
  PoolMetaCache* m_pool_meta_cache;

  // 保护镜像分配、对端集合、关闭回调及实例状态标志。
  mutable ceph::mutex m_lock;
  // 追踪排队的巡检和异步启停，使关闭可以等待它们。
  AsyncOpTracker m_async_op_tracker;
  // 以全局镜像标识为键，移出后由停止回调或关闭路径销毁对象。
  std::map<std::string, ImageReplayer<ImageCtxT> *> m_image_replayers;
  // 已登记的对端集合，在镜像接管前填入。
  Peers m_peers;
  // 由定时器锁保护，非空时代表下一次巡检已预约。
  Context *m_image_state_check_task = nullptr;
  // 非空表示正在关闭，同时保留最终应答。
  Context *m_on_shut_down = nullptr;
  // 手动停止期间禁止巡检自动拉起镜像。
  bool m_manual_stop = false;
  // 发现封禁后保持置位，供命名空间层查询。
  bool m_blocklisted = false;

  // 等待已登记的后台操作退出。
  void wait_for_ops();
  // 排空后持锁发起最后一批停止。
  void handle_wait_for_ops(int r);

  // 按停止、封禁、完成和手动暂停状态决定是否自动启动。
  void start_image_replayer(ImageReplayer<ImageCtxT> *image_replayer);
  // 将巡检从定时器移交给工作队列并计入在途操作。
  void queue_start_image_replayers();
  // 调用者持有实例锁，遍历期间可能删除已完成的条目。
  void start_image_replayers(const std::unique_lock<ceph::mutex>&);
  // 工作队列入口负责取锁并结束本次巡检计数。
  void start_image_replayers(int r);

  // 等到确认回放器已停止才把控制权交给释放方。
  void stop_image_replayer(ImageReplayer<ImageCtxT> *image_replayer,
                           Context *on_finish);

  // 并行停止表中剩余镜像，保留条目供统一销毁。
  void stop_image_replayers();
  // 回收全部对象后交付关闭结果。
  void handle_stop_image_replayers(int r);

  // 持定时器锁预约下一轮检查。
  void schedule_image_state_check_task();
  // 取消未来的触发，已入队任务仍由操作跟踪器等待。
  void cancel_image_state_check_task();
};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::InstanceReplayer<librbd::ImageCtx>;

#endif // RBD_MIRROR_INSTANCE_REPLAYER_H
