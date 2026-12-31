// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_POOL_REPLAYER_H
#define CEPH_RBD_MIRROR_POOL_REPLAYER_H

#include "common/Cond.h"
#include "common/ceph_mutex.h"
#include "include/rados/librados.hpp"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"

#include "tools/rbd_mirror/LeaderWatcher.h"
#include "tools/rbd_mirror/NamespaceReplayer.h"
#include "tools/rbd_mirror/Throttler.h"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/leader_watcher/Types.h"
#include "tools/rbd_mirror/service_daemon/Types.h"

#include <map>
#include <memory>
#include <string>
#include <vector>

class AdminSocketHook;

namespace journal { struct CacheManagerHandler; }

namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> class RemotePoolPoller;
namespace remote_pool_poller { struct Listener; }

struct PoolMetaCache;
template <typename> class ServiceDaemon;
template <typename> struct Threads;


/**
 * Controls mirroring for a single remote cluster.
 */
// 每个本地池和对等端组合各自管理连接、领导权及命名空间集合。
template <typename ImageCtxT = librbd::ImageCtx>
class PoolReplayer {
public:
  // 保存池编号、对等端配置和连接参数，借用守护进程的共享服务。
  PoolReplayer(Threads<ImageCtxT> *threads,
               ServiceDaemon<ImageCtxT> *service_daemon,
               journal::CacheManagerHandler *cache_manager_handler,
               PoolMetaCache* pool_meta_cache,
	       int64_t local_pool_id, const PeerSpec &peer,
	       const std::vector<const char*> &args);
  // 析构时停止线程，并撤销跨重试保留的告警。
  ~PoolReplayer();
  // 工作线程和监听器绑定本对象，禁止复制。
  PoolReplayer(const PoolReplayer&) = delete;
  // 禁止赋值覆盖仍被异步回调引用的池对象。
  PoolReplayer& operator=(const PoolReplayer&) = delete;

  // 供上层判断是否需要重建遭封禁的连接。
  bool is_blocklisted() const;
  // 从领导观察器查询当前角色，未创建时返回假。
  bool is_leader() const;
  // 线程已启动且未进入停止流程才算运行中。
  bool is_running() const;

  // 以本地站点名初始化两端连接和轮询，成功后启动池线程。
  void init(const std::string& site_name);
  // 等待命名空间退出，再撤销池级订阅、缓存与连接。
  void shut_down();

  // 周期核对镜像命名空间，退出前清空已建对象。
  void run();

  void print_status(Formatter *f);
  // 解除手动暂停并启动现有命名空间的镜像回放。
  void start();
  // 手动停止只暂停现有回放，非手动停止唤醒池线程退出。
  void stop(bool manual);
  // 向现有实例转发重启请求。
  void restart();
  // 未停止且未手动暂停时转发刷新请求。
  void flush();
  // 请求观察器让出池领导权。
  void release_leader();
  void reopen_logs();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   *  INIT
   *    |
   *    v
   * <follower> <---------------------\
   *    .                             |
   *    . (leader acquired)           |
   *    v                             |
   *  NOTIFY_NAMESPACE_WATCHERS     NOTIFY_NAMESPACE_WATCHERS
   *    |                             ^
   *    v                             .
   * <leader>                         .
   *    .                             .
   *    . (leader lost / shut down)   .
   *    . . . . . . . . . . . . . . . .
   *
   * @endverbatim
   */

  // 将首次和后续远端身份变化传回池对象。
  struct RemotePoolPollerListener;

  // 为每侧建立独立客户端，可选择撤回进程级集群专属覆盖项。
  int init_rados(const std::string &cluster_name,
                 const std::string &client_name,
                 const std::string &mon_host,
                 const std::string &key,
                 const std::string &description, RadosRef *rados_ref,
                 bool strip_cluster_overrides);

  // 按本地名和远端映射核对存量，等待本轮增删回调。
  void update_namespace_replayers();
  // 列出允许回放的本地空间及其远端目标。
  int list_mirroring_namespaces(std::map<std::string, std::string> *namespaces);

  // 让指定空间接管领导职责，失败则清退以便下轮重建。
  void namespace_replayer_acquire_leader(const std::string &name,
                                         Context *on_finish);

  // 等各空间完成接管流程后回复领导观察器。
  void handle_post_acquire_leader(Context *on_finish);
  // 在交还领导权前等待所有空间退出领导角色。
  void handle_pre_release_leader(Context *on_finish);

  // 广播新的领导实例标识以更新请求路由。
  void handle_update_leader(const std::string &leader_instance_id);

  // 当前仍是领导实例时广播加入成员。
  void handle_instances_added(const std::vector<std::string> &instance_ids);
  // 当前仍是领导实例时广播离开成员。
  void handle_instances_removed(const std::vector<std::string> &instance_ids);

  // sync version, executed in the caller thread
  // 池线程同步占用命名空间集合，跨越回调内部暂时解锁的窗口。
  template <typename L>
  void with_namespace_replayers(L &&callback) {
    // 互斥锁只保护占用标志、等待槽及持锁访问的成员。
    std::lock_guard locker{m_lock};

    // 若领导切换仍在进行，当前线程必须等它交出操作权。
    if (m_namespace_replayers_locked) {
      // 只有一个等待槽，不能让后来者覆盖已登记的回调。
      ceph_assert(m_on_namespace_replayers_unlocked == nullptr);
      C_SaferCond cond;
      // 栈上条件对象在等待返回前一直有效。
      m_on_namespace_replayers_unlocked = &cond;
      // 等待时放开互斥锁，使异步完成路径可以取锁移交。
      m_lock.unlock();
      cond.wait();
      // 被唤醒时占用权已保留给本线程，重新取锁访问集合。
      m_lock.lock();
    } else {
      // 空闲时直接占用，无需经过工作队列。
      m_namespace_replayers_locked = true;
    }

    ceph_assert(m_namespace_replayers_locked);
    // 回调即使为等待子任务短暂解锁，逻辑占用也不能释放。
    callback(); // may temporary release the lock
    ceph_assert(m_namespace_replayers_locked);

    // 没有后继操作才将集合标为空闲。
    if (m_on_namespace_replayers_unlocked == nullptr) {
      m_namespace_replayers_locked = false;
      return;
    }

    // 有等待者时保持占用，将执行权直接交给排队的回调。
    m_threads->work_queue->queue(m_on_namespace_replayers_unlocked);
    m_on_namespace_replayers_unlocked = nullptr;
  }

  // async version
  // 领导切换异步占用集合，直到所有命名空间的子回调汇合。
  template <typename L>
  void with_namespace_replayers(L &&callback, Context *on_finish) {
    // 在锁内决定立即排队还是登记唯一等待者。
    std::lock_guard locker{m_lock};

    // 将释放占用的步骤转到工作队列，防止同步完成重入池锁。
    on_finish = librbd::util::create_async_context_callback(
      m_threads->work_queue, new LambdaContext(
          [this, on_finish](int r) {
            {
              // 子任务结束后重新持锁，原子检查是否已有等待者。
              std::lock_guard locker{m_lock};
              ceph_assert(m_namespace_replayers_locked);

              // 结束本轮占用，若有后继则在解锁前为其重新占用。
              m_namespace_replayers_locked = false;

              // 后继可能是池线程的唤醒条件，也可能是异步入口。
              if (m_on_namespace_replayers_unlocked != nullptr) {
                m_namespace_replayers_locked = true;
                // 先保留占用权再排队，避免新请求抢先进入。
                m_threads->work_queue->queue(m_on_namespace_replayers_unlocked);
                m_on_namespace_replayers_unlocked = nullptr;
              }
            }
            // 锁外交还原始完成回调，允许领导观察器继续切换。
            on_finish->complete(r);
          }));

    // 捕获业务回调和包装后的完成通知，等待获得执行权。
    auto on_lock = new LambdaContext(
        [this, callback, on_finish](int) {
          // 开始业务操作前重新取得池锁，并核对已获占用权。
          std::lock_guard locker{m_lock};
          ceph_assert(m_namespace_replayers_locked);

          // 业务回调负责最终通知，函数返回时仍要保留集合操作权。
          callback(on_finish);
        });

    // 集合正忙时只登记入口，不阻塞工作线程。
    if (m_namespace_replayers_locked) {
      // 单个等待槽禁止并发挂入多个后继。
      ceph_assert(m_on_namespace_replayers_unlocked == nullptr);
      m_on_namespace_replayers_unlocked = on_lock;
      return;
    }

    // 空闲时先预留集合，再异步执行本轮领导切换。
    m_namespace_replayers_locked = true;
    m_threads->work_queue->queue(on_lock);
  }

  // 首次接收池身份，运行中发现变化则要求重建。
  void handle_remote_pool_meta_updated(const RemotePoolMeta& remote_pool_meta);

  // 借用守护进程的工作队列及定时资源。
  Threads<ImageCtxT> *m_threads;
  // 向守护进程登记池和命名空间属性。
  ServiceDaemon<ImageCtxT> *m_service_daemon;
  // 日志回放共用的缓存管理接口。
  journal::CacheManagerHandler *m_cache_manager_handler;
  // 跨池共享的镜像身份缓存，供逐镜像请求查询。
  PoolMetaCache* m_pool_meta_cache;
  // 本地集群内的池编号，构造时由上层指定。
  int64_t m_local_pool_id = -1;
  // 此池所连接的远端配置及本地登记的对等端 UUID。
  PeerSpec m_peer;
  // 重建客户端时再次解析的参数指针列表。
  std::vector<const char*> m_args;

  // 保护池线程停止状态、命名空间表和切换等待槽等共享状态。
  mutable ceph::mutex m_lock;
  // 让关闭或远端身份变化能提前结束按秒计的周期等待。
  ceph::condition_variable m_cond;
  // 供远端轮询识别本地站点的名称。
  std::string m_site_name;
  // 为真时下一次核对以空目标集合清退全部空间。
  bool m_stopping = false;
  // 手动暂停标志独立于池线程退出标志，也用于拦截刷新。
  bool m_manual_stop = false;
  // 池线程发现任一组件遭封禁后置位，下次初始化清除。
  bool m_blocklisted = false;

  // 本地客户端按池编号打开上下文。
  RadosRef m_local_rados;
  // 远端客户端独立解析集群配置并按池名连接。
  RadosRef m_remote_rados;

  // 本地池上下文，按命名空间复制后再设名称。
  librados::IoCtx m_local_io_ctx;
  // 远端同名池上下文，池编号可与本地不同。
  librados::IoCtx m_remote_io_ctx;

  // 从本地镜像目录读取的池身份。
  std::string m_local_mirror_uuid;
  // 远端集群标识，与远端池编号一起定位缓存。
  std::string m_remote_fsid;

  // 轮询取得的镜像 UUID 和对等端 UUID 副本。
  RemotePoolMeta m_remote_pool_meta;
  // 监听器的寿命覆盖轮询器的所有通知。
  std::unique_ptr<remote_pool_poller::Listener> m_remote_pool_poller_listener;
  // 周期检查远端池身份，首次结果参与初始化。
  std::unique_ptr<RemotePoolPoller<ImageCtxT>> m_remote_pool_poller;

  // 按本地名持有初始化成功的对象，摘表后由关闭回调删除。
  std::map<std::string, NamespaceReplayer<ImageCtxT> *> m_namespace_replayers;

  std::string m_asok_hook_name;
  AdminSocketHook *m_asok_hook = nullptr;

  service_daemon::CalloutId m_callout_id = service_daemon::CALLOUT_ID_NONE;

  // 池级接管汇合成功后置位，决定新空间是否补做接管。
  bool m_leader = false;
  // 集合操作的逻辑占用标志，允许持有者暂时放开互斥锁。
  bool m_namespace_replayers_locked = false;
  // 唯一的后继操作，空指针表示无人等待交接。
  Context *m_on_namespace_replayers_unlocked = nullptr;

  // 为一个池和对等端组合运行周期核对循环。
  class PoolReplayerThread : public Thread {
    // 借用负责等待该线程退出的池对象。
    PoolReplayer *m_pool_replayer;
  public:
    // 构造时绑定所属池，初始化成功后才创建线程。
    PoolReplayerThread(PoolReplayer *pool_replayer)
      : m_pool_replayer(pool_replayer) {
    }
    // 线程返回前由池循环完成命名空间清退。
    void *entry() override {
      m_pool_replayer->run();
      return 0;
    }
  } m_pool_replayer_thread;

  // 把池级选举与实例成员事件转给命名空间管理逻辑。
  class LeaderListener : public leader_watcher::Listener {
  public:
    // 监听器随池对象构造，供领导观察器借用。
    LeaderListener(PoolReplayer *pool_replayer)
      : m_pool_replayer(pool_replayer) {
    }

  protected:
    // 取得领导权后等待各命名空间建立领导组件。
    void post_acquire_handler(Context *on_finish) override {
      m_pool_replayer->handle_post_acquire_leader(on_finish);
    }

    // 交还领导权前等待各命名空间撤销分配服务。
    void pre_release_handler(Context *on_finish) override {
      m_pool_replayer->handle_pre_release_leader(on_finish);
    }

    // 转发新领导标识，供实例定位同步协调者。
    void update_leader_handler(
      const std::string &leader_instance_id) override {
      m_pool_replayer->handle_update_leader(leader_instance_id);
    }

    // 将新增成员批量转入池级角色检查。
    void handle_instances_added(const InstanceIds& instance_ids) override {
      m_pool_replayer->handle_instances_added(instance_ids);
    }

    // 将离开成员交给仍承担分配职责的实例。
    void handle_instances_removed(const InstanceIds& instance_ids) override {
      m_pool_replayer->handle_instances_removed(instance_ids);
    }

  private:
    // 借用拥有此嵌入监听器的池对象。
    PoolReplayer *m_pool_replayer;
  } m_leader_listener;

  // 在本地池协调领导权和参与实例列表。
  std::unique_ptr<LeaderWatcher<ImageCtxT>> m_leader_watcher;
  // 本池各命名空间共享的并发同步限制。
  std::unique_ptr<Throttler<ImageCtxT>> m_image_sync_throttler;
  // 镜像删除使用独立于同步任务的并发限制。
  std::unique_ptr<Throttler<ImageCtxT>> m_image_deletion_throttler;
};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::PoolReplayer<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_POOL_REPLAYER_H
