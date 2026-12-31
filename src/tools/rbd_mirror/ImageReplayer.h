// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_REPLAYER_H
#define CEPH_RBD_MIRROR_IMAGE_REPLAYER_H

#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "ProgressContext.h"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/image_replayer/Types.h"
#include <boost/optional.hpp>
#include <string>

class AdminSocketHook;

namespace journal { struct CacheManagerHandler; }
namespace librbd { class ImageCtx; }

namespace rbd {
namespace mirror {

template <typename> struct InstanceWatcher;
template <typename> struct MirrorStatusUpdater;
struct PoolMetaCache;
template <typename> struct Threads;

namespace image_replayer {

class Replayer;
template <typename> class BootstrapRequest;
template <typename> class StateBuilder;

} // namespace image_replayer

/**
 * Replays changes from a remote cluster for a single image.
 */
// 管理单个全局镜像的引导、模式选择和停机，数据复制由具体回放器执行。
template <typename ImageCtxT = librbd::ImageCtx>
class ImageReplayer {
public:
  // 实例接管镜像时创建，登记对端后才具备启动条件。
  static ImageReplayer *create(
      librados::IoCtx &local_io_ctx, const std::string &local_mirror_uuid,
      const std::string &global_image_id, Threads<ImageCtxT> *threads,
      InstanceWatcher<ImageCtxT> *instance_watcher,
      MirrorStatusUpdater<ImageCtxT>* local_status_updater,
      journal::CacheManagerHandler *cache_manager_handler,
      PoolMetaCache* pool_meta_cache) {
    return new ImageReplayer(local_io_ctx, local_mirror_uuid, global_image_id,
                             threads, instance_watcher, local_status_updater,
                             cache_manager_handler, pool_meta_cache);
  }
  // 所有启动和停止回调交还、后台资源关闭后方可销毁。
  void destroy() {
    delete this;
  }

  // 绑定本地命名空间、站点身份和本实例共用的回放服务。
  ImageReplayer(librados::IoCtx &local_io_ctx,
                const std::string &local_mirror_uuid,
                const std::string &global_image_id,
                Threads<ImageCtxT> *threads,
                InstanceWatcher<ImageCtxT> *instance_watcher,
                MirrorStatusUpdater<ImageCtxT>* local_status_updater,
                journal::CacheManagerHandler *cache_manager_handler,
                PoolMetaCache* pool_meta_cache);
  // 析构检查引导、定时任务和调用方回调均已收尾。
  virtual ~ImageReplayer();
  // 监听器和异步回调绑定当前对象，因此禁止复制和赋值。
  ImageReplayer(const ImageReplayer&) = delete;
  ImageReplayer& operator=(const ImageReplayer&) = delete;

  // 在状态锁下判断是否已完成停机，可以重新尝试启动。
  bool is_stopped() { std::lock_guard l{m_lock}; return is_stopped_(); }
  // 启动中也可视为运行，收到停止请求后立即排除。
  bool is_running() { std::lock_guard l{m_lock}; return is_running_(); }
  // 只检查是否进入回放阶段，不能据此判断数据已追平。
  bool is_replaying() { std::lock_guard l{m_lock}; return is_replaying_(); }

  // 返回锁内复制的镜像规格，名称可随本地重命名变化。
  std::string get_name() { std::lock_guard l{m_lock}; return m_image_spec; };
  // 同步替换结果码及其描述，供状态发布和封禁检查使用。
  void set_state_description(int r, const std::string &desc);

  // TODO temporary until policy handles release of image replayers
  // 实例轮询据此回收已停止且无需再启动的对象。
  inline bool is_finished() const {
    std::lock_guard locker{m_lock};
    return m_finished;
  }
  // 重复接管时可清除此标记，重新核对镜像是否存在。
  inline void set_finished(bool finished) {
    std::lock_guard locker{m_lock};
    m_finished = finished;
  }

  // 锁内检查最近结果，实例据此向上报告连接被封禁。
  inline bool is_blocklisted() const {
    std::lock_guard locker{m_lock};
    return (m_last_r == -EBLOCKLISTED);
  }

  // 将缓存的站点状态归为正常、警告或错误。
  image_replayer::HealthState get_health_state() const;

  // 按 UUID 登记远端连接，当前引导只使用集合首项。
  void add_peer(const Peer<ImageCtxT>& peer);

  // 返回本地池编号，与跨集群的镜像标识分开使用。
  inline int64_t get_local_pool_id() const {
    return m_local_io_ctx.get_id();
  }
  // 返回对象持有的全局编号引用，生命周期不超过本对象。
  inline const std::string& get_global_image_id() const {
    return m_global_image_id;
  }

  // 手动启动可解除手动停止，重启回调还需核对重启意图。
  void start(Context *on_finish, bool manual = false, bool restart = false);
  // 停止可加入已有收尾流程，普通停止可撤销等待中的重启。
  void stop(Context *on_finish, bool manual = false, bool restart = false);
  // 串联停止和手动启动，最终通知来自启动路径。
  void restart(Context *on_finish = nullptr);
  // 仅在回放中等待后端刷新回调，快照模式当前直接排队返回成功。
  void flush();

  void print_status(Formatter *f);

protected:
  /**
   * @verbatim
   *                   (error)
   * <uninitialized> <------------------------------------ FAIL
   *    |                                                   ^
   *    v                                                   *
   * <starting>                                             *
   *    |                                                   *
   *    v                                           (error) *
   * BOOTSTRAP_IMAGE  * * * * * * * * * * * * * * * * * * * *
   *    |                                                   *
   *    v                                           (error) *
   * START_REPLAY * * * * * * * * * * * * * * * * * * * * * *
   *    |
   *    v
   * REPLAYING
   *    |
   *    v
   * REPLAY_SHUT_DOWN
   *    |
   *    v
   * LOCAL_IMAGE_CLOSE
   *    |
   *    v
   * <stopped>
   *
   * @endverbatim
   */

  // 启动未进入回放时异步转入统一清理路径。
  void on_start_fail(int r, const std::string &desc);
  // 在引导和后端初始化返回时检查是否收到停止请求。
  bool on_start_interrupted();
  // 已持状态锁的调用路径复用同一中断判断。
  bool on_start_interrupted(ceph::mutex& lock);

  // 只让首次离开回放态的调用发起停机。
  void on_stop_replay(int r = 0, const std::string &desc = "");

  // 补查后端初始化完成与发布回放态之间到达的停止请求。
  bool on_replay_interrupted();

private:
  // 以站点 UUID 排序的候选连接集合。
  typedef std::set<Peer<ImageCtxT>> Peers;
  // 同一次停机可以有多个等待者，各自接收一次结果。
  typedef std::list<Context *> Contexts;

  // 内部生命周期与对外发布的站点状态分别维护。
  enum State {
    // 未知值不属于正常启停路径。
    STATE_UNKNOWN,
    // 包含引导、可能的初始同步及后端初始化。
    STATE_STARTING,
    // 后端初始化已成功，可接收回放通知并刷新进度描述。
    STATE_REPLAYING,
    // 正在排空操作和关闭资源，尚不能再次启动。
    STATE_STOPPING,
    // 初始状态也是完成清理后重新启动的入口。
    STATE_STOPPED,
  };

  // 将具体后端的异步变化通知转回单镜像状态机。
  struct ReplayerListener;

  // 允许状态发布时指定目标阶段而不提前改变内部状态。
  typedef boost::optional<State> OptionalState;
  // 空值表示未保留告警，非空时供健康汇总和重启期间沿用。
  typedef boost::optional<cls::rbd::MirrorImageStatusState>
      OptionalMirrorImageStatusState;

  // 接收引导阶段的文字进度，不保存可续传的复制位置。
  class BootstrapProgressContext : public ProgressContext {
  public:
    // 绑定所属回放器以更新该镜像的描述。
    BootstrapProgressContext(ImageReplayer<ImageCtxT> *replayer) :
      replayer(replayer) {
    }

    // 每次更新描述，仅在要求刷新时排队发布。
    void update_progress(const std::string &description,
                         bool flush = true) override;

  private:
    // 借用父对象，引导请求完成前父对象须保持存活。
    ImageReplayer<ImageCtxT> *replayer;
  };

  // 本地池及命名空间，供引导和回收站移入请求使用。
  librados::IoCtx &m_local_io_ctx;
  // 本地镜像站点标识，供后端识别复制关系。
  std::string m_local_mirror_uuid;
  // 贯穿实例分配、两端状态和清理请求的全局镜像编号。
  std::string m_global_image_id;
  // 共用工作队列和定时器，分别执行回调和触发周期更新。
  Threads<ImageCtxT> *m_threads;
  // 传给引导和后端，用于协调实例间的镜像同步。
  InstanceWatcher<ImageCtxT> *m_instance_watcher;
  // 本地站点状态的缓存及异步写入入口。
  MirrorStatusUpdater<ImageCtxT>* m_local_status_updater;
  // 将日志缓存管理接口交给引导流程。
  journal::CacheManagerHandler *m_cache_manager_handler;
  // 供引导和具体回放器查询池级镜像元数据。
  PoolMetaCache* m_pool_meta_cache;

  // 受状态锁保护的可选远端集合。
  Peers m_peers;
  // 本轮选定的远端，包含连接、池元数据和可选状态更新器。
  Peer<ImageCtxT> m_remote_image_peer;

  // 未知时先用全局编号，随后跟踪本地镜像名称。
  std::string m_local_image_name;
  // 由池、命名空间和当前镜像名称计算的规格。
  std::string m_image_spec;

  // 串行化启停决策、等待者交接及状态读取。
  mutable ceph::mutex m_lock;
  // 创建时尚未引导，只有停止态允许进入启动流程。
  State m_state = STATE_STOPPED;
  // 与最近结果对应的引导进度或停止原因。
  std::string m_state_desc;

  // 保留同步、未知或错误状态，避免普通重启立即掩盖上次错误。
  OptionalMirrorImageStatusState m_mirror_image_status_state =
    boost::make_optional(false, cls::rbd::MIRROR_IMAGE_STATUS_STATE_UNKNOWN);
  // 最近上报的结果码，停止完成回调可能收到不同的值。
  int m_last_r = 0;

  // 引导请求借用的进度接收器，与本对象同寿命。
  BootstrapProgressContext m_progress_cxt;

  // 为真时实例可在停止后移除该回放器。
  bool m_finished = false;
  // 进入删除路径后强制清除两端状态，跨异步移入回调保留。
  bool m_delete_in_progress = false;
  // 引导确认远端关系消失后置位，清理阶段再核对本地编号。
  bool m_delete_requested = false;
  // 引导或后端要求重建本地副本，停机时取走一次。
  bool m_resync_requested = false;
  // 重启回调检查此标志，防止覆盖后来发出的停止请求。
  bool m_restart_requested = false;

  // 表示本轮两端状态清理回调已返回，避免重复发起。
  bool m_status_removed = false;

  // 引导按镜像模式创建，持有两端镜像信息并负责关闭资源。
  image_replayer::StateBuilder<ImageCtxT>* m_state_builder = nullptr;
  // 当前日志或快照回放实现，关闭后先于构建器销毁。
  image_replayer::Replayer* m_replayer = nullptr;
  // 在多轮启停间复用的后端通知接收者。
  ReplayerListener* m_replayer_listener = nullptr;

  // 启动成功时取出，未成功进入回放时留给停机尾声完成。
  Context *m_on_start_finish = nullptr;
  // 首次停止和随后加入者共享一次清理过程。
  Contexts m_on_stop_contexts;
  // 从请求停止到最终收尾期间阻止继续按运行态调度。
  bool m_stop_requested = false;
  // 手动停止后拒绝自动轮询启动，直至显式启动。
  bool m_manual_stop = false;

  AdminSocketHook *m_asok_hook = nullptr;

  // 引导期间额外持有一份引用，供取消与状态查询安全借用。
  image_replayer::BootstrapRequest<ImageCtxT> *m_bootstrap_request = nullptr;

  // 跟踪周期任务和异步状态查询，关闭后端前须等待它们退出。
  AsyncOpTracker m_in_flight_op_tracker;

  // 定时器锁保护的单次事件，触发后由工作队列决定是否续排。
  Context* m_update_status_task = nullptr;

  static std::string to_string(const State state);

  // 内部调用方持锁检查是否可以发起下一轮启动。
  bool is_stopped_() const {
    return m_state == STATE_STOPPED;
  }
  // 排除已停止、正在清理和已请求停止的阶段。
  bool is_running_() const {
    return !is_stopped_() && m_state != STATE_STOPPING && !m_stop_requested;
  }
  // 后端进入回放态后才允许执行刷新。
  bool is_replaying_() const {
    return (m_state == STATE_REPLAYING);
  }

  // 持状态锁和定时器锁安装下一次状态刷新。
  void schedule_update_mirror_image_replay_status();
  // 转交工作队列后再按锁顺序检查是否继续刷新。
  void handle_update_mirror_image_replay_status(int r);
  // 停止时撤销仍登记在定时器上的事件。
  void cancel_update_mirror_image_replay_status();

  // 按生命周期过滤普通更新，强制更新可在停机时排队。
  void update_mirror_image_status(bool force, const OptionalState &state);
  // 计算站点状态并交给更新器，必要时等待后端补齐描述。
  void set_mirror_image_status_update(bool force, const OptionalState &state);

  // 排空在途更新，再按依赖顺序关闭回放器和镜像资源。
  void shut_down(int r);
  // 处理删除或重同步、状态清理及最终回调分发。
  void handle_shut_down(int r);

  // 选择远端并提交可取消的引导请求。
  void bootstrap();
  // 根据角色、关联关系及同步要求决定是否创建回放器。
  void handle_bootstrap(int r);

  // 由模式对应的构建器创建并初始化后端。
  void start_replay();
  // 初始化成功后发布回放态，失败时保留后端原因。
  void handle_start_replay(int r);

  // 消费重命名、重同步和回放中断等后端通知。
  void handle_replayer_notification();

  void register_admin_socket_hook();
  void unregister_admin_socket_hook();
  void reregister_admin_socket_hook();
  // 先处理本地状态，强制删除时才请求移除持久状态。
  void remove_image_status(bool force, Context *on_finish);
  // 远端更新器可缺省，跳过时也要完成上层清理。
  void remove_image_status_remote(bool force, Context *on_finish);

};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::ImageReplayer<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_REPLAYER_H
