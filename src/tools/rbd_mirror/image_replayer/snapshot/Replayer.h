// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_REPLAYER_H
#define RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_REPLAYER_H

#include "tools/rbd_mirror/image_replayer/Replayer.h"
#include "common/ceph_mutex.h"
#include "common/AsyncOpTracker.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/mirror/snapshot/Types.h"
#include "tools/rbd_mirror/image_replayer/TimeRollingMean.h"
#include <boost/accumulators/accumulators.hpp>
#include <boost/accumulators/statistics/stats.hpp>
#include <boost/accumulators/statistics/rolling_mean.hpp>
#include <string>
#include <type_traits>

namespace librbd {

struct ImageCtx;
namespace snapshot { template <typename I> class Replay; }

} // namespace librbd

namespace rbd {
namespace mirror {

template <typename> struct InstanceWatcher;
class PoolMetaCache;
template <typename> struct Threads;

namespace image_replayer {

struct ReplayerListener;

namespace snapshot {

template <typename> class EventPreprocessor;
template <typename> class ReplayStatusFormatter;
template <typename> class StateBuilder;

// 以镜像快照为复制边界，持续跟踪一对映像的变化。
template <typename ImageCtxT>
class Replayer : public image_replayer::Replayer {
public:
  // 由快照状态工厂创建，调用方随后通过初始化回调接管运行状态。
  static Replayer* create(
      Threads<ImageCtxT>* threads,
      InstanceWatcher<ImageCtxT>* instance_watcher,
      const std::string& local_mirror_uuid,
      const std::string& local_mirror_peer_uuid,
      PoolMetaCache* pool_meta_cache,
      StateBuilder<ImageCtxT>* state_builder,
      ReplayerListener* replayer_listener) {
    return new Replayer(threads, instance_watcher, local_mirror_uuid,
                        local_mirror_peer_uuid, pool_meta_cache, state_builder,
                        replayer_listener);
  }

  // 借用引导留下的映像和调度接口，复制两种本地标识。
  Replayer(
      Threads<ImageCtxT>* threads,
      InstanceWatcher<ImageCtxT>* instance_watcher,
      const std::string& local_mirror_uuid,
      const std::string& local_mirror_peer_uuid,
      PoolMetaCache* pool_meta_cache,
      StateBuilder<ImageCtxT>* state_builder,
      ReplayerListener* replayer_listener);
  // 销毁前要求回放结束且观察者与复制回调均已释放。
  ~Replayer();

  // 外层在清理完成后通过通用回放接口释放实例。
  void destroy() override {
    delete this;
  }

  // 两端更新观察者注册成功即报告初始化完成，首次扫描随后开始。
  void init(Context* on_finish) override;
  // 停止推进新一轮回放，注销观察者并等待受跟踪的回调。
  void shut_down(Context* on_finish) override;

  // 当前仅安排成功回调，不提供对象复制完成屏障。
  void flush(Context* on_finish) override;

  bool get_replay_status(std::string* description, Context* on_finish) override;

  // 在状态锁下判断是否仍可回放，空闲等待更新也算运行中。
  bool is_replaying() const override {
    std::unique_lock locker{m_lock};
    return (m_state == STATE_REPLAYING || m_state == STATE_IDLE);
  }

  // 与扫描路径共用状态锁，向外层报告是否应重新同步。
  bool is_resync_requested() const override {
    std::unique_lock locker{m_lock};
    return m_resync_requested;
  }

  // 锁内读取回放结束原因，零也可能表示因角色变化主动停止。
  int get_error_code() const override {
    std::unique_lock locker(m_lock);
    return m_error_code;
  }

  // 返回锁内复制的说明，避免调用者持有可变字符串引用。
  std::string get_error_description() const override {
    std::unique_lock locker(m_lock);
    return m_error_description;
  }

  // 取出包含池、命名空间和本地名称的映像标识副本。
  std::string get_image_spec() const {
    std::unique_lock locker(m_lock);
    return m_image_spec;
  }

private:
  /**
   * @verbatim
   *
   * <init>
   *    |
   *    v
   * REGISTER_LOCAL_UPDATE_WATCHER
   *    |
   *    v
   * REGISTER_REMOTE_UPDATE_WATCHER
   *    |
   *    v
   * LOAD_LOCAL_IMAGE_META <----------------------------\
   *    |                                               |
   *    v (skip if not needed)                          |
   * REFRESH_REMOTE_IMAGE                               |
   *    |                                               |
   *    v (skip if not needed)                          |
   * REFRESH_LOCAL_IMAGE                                |
   *    |                                               |
   *    | (unused non-primary snapshot)                 |
   *    |\--------------> PRUNE_NON_PRIMARY_SNAPSHOT---/|
   *    |                                               |
   *    | (interrupted sync)                            |
   *    |\--------------> GET_LOCAL_IMAGE_STATE ------\ |
   *    |                                             | |
   *    | (new snapshot)                              | |
   *    |\--------------> COPY_SNAPSHOTS              | |
   *    |                       |                     | |
   *    |                       v                     | |
   *    |                 GET_REMOTE_IMAGE_STATE      | |
   *    |                       |                     | |
   *    |                       v                     | |
   *    |                 CREATE_NON_PRIMARY_SNAPSHOT | |
   *    |                       |                     | |
   *    |                       v (skip if not needed)| |
   *    |                 UPDATE_MIRROR_IMAGE_STATE   | |
   *    |                       |                     | |
   *    |                       |/--------------------/ |
   *    |                       |                       |
   *    |                       v                       |
   *    |                 REQUEST_SYNC                  |
   *    |                       |                       |
   *    |                       v                       |
   *    |                 COPY_IMAGE                    |
   *    |                       |                       |
   *    |                       v                       |
   *    |                 APPLY_IMAGE_STATE             |
   *    |                       |                       |
   *    |                       v                       |
   *    |                 UPDATE_NON_PRIMARY_SNAPSHOT   |
   *    |                       |                       |
   *    |                       v                       |
   *    |                 NOTIFY_IMAGE_UPDATE           |
   *    |                       |                       |
   *    | (interrupted unlink)  v                       |
   *    |\--------------> UNLINK_PEER                   |
   *    |                       |                       |
   *    |                       v                       |
   *    |                 NOTIFY_LISTENER               |
   *    |                       |                       |
   *    |                       \----------------------/|
   *    |                                               |
   *    | (remote demoted)                              |
   *    \---------------> NOTIFY_LISTENER               |
   *    |                     |                         |
   *    |/--------------------/                         |
   *    |                                               |
   *    |   (update notification)                       |
   * <idle> --------------------------------------------/
   *    |
   *    v
   * <shut down>
   *    |
   *    v
   * UNREGISTER_REMOTE_UPDATE_WATCHER
   *    |
   *    v
   * UNREGISTER_LOCAL_UPDATE_WATCHER
   *    |
   *    v
   * WAIT_FOR_IN_FLIGHT_OPS
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 区别正在推进的回放与只等待通知的空闲期，关闭路径依此分流。
  enum State {
    // 两端观察者尚未全部就绪。
    STATE_INIT,
    // 正在扫描或推进一轮同步，关闭须等待回调接手。
    STATE_REPLAYING,
    // 当前没有可立即复制的目标，更新通知可重新启动扫描。
    STATE_IDLE,
    // 已停止推进，也用于向在途回调传递关闭请求。
    STATE_COMPLETE
  };

  // 两端共用的映像更新回调。
  struct C_UpdateWatchCtx;
  // 将深复制的读取量和对象进度分开转交。
  struct DeepCopyHandler;

  // 调度实例许可回调和外层状态通知的工作队列来源。
  Threads<ImageCtxT>* m_threads;
  // 按本地映像标识申请、取消和归还同步名额。
  InstanceWatcher<ImageCtxT>* m_instance_watcher;
  // 本站镜像标识，用于验证角色切换前的快照来源。
  std::string m_local_mirror_uuid;
  // 本地池中代表远端的对等端标识，用于判断降级快照是否仍被依赖。
  std::string m_local_mirror_peer_uuid;
  // 通过远端集群和池查询对端登记关系。
  PoolMetaCache* m_pool_meta_cache;
  // 借用已打开的两端映像、本地元数据及远端镜像标识。
  StateBuilder<ImageCtxT>* m_state_builder;
  // 接收状态变化的外层监听者，由工作队列异步调用。
  ReplayerListener* m_replayer_listener;

  // 串行化状态转换、通知标志和进度提交，快照表另由各自映像锁保护。
  mutable ceph::mutex m_lock;

  // 决定更新通知应记下重扫需求还是立即唤醒回放。
  State m_state = STATE_INIT;

  // 缓存本地映像标识，扫描时检查是否改名。
  std::string m_image_spec;
  // 初始化与关闭分时共用的完成回调，取出后置空。
  Context* m_on_init_shutdown = nullptr;

  // 检测到本地重同步请求且远端为主时置位。
  bool m_resync_requested = false;
  // 保存回放错误，进入显式关闭时清零。
  int m_error_code = 0;
  // 与返回码一同记录停止原因，正常角色切换也可有说明。
  std::string m_error_description;

  // 两端注册共用一个回调对象，最后注销本地观察者后释放。
  C_UpdateWatchCtx* m_update_watch_ctx = nullptr;
  // 本地注册返回的句柄，仅交给本地映像注销。
  uint64_t m_local_update_watcher_handle = 0;
  // 远端注册返回的句柄，正常关闭时先注销它。
  uint64_t m_remote_update_watcher_handle = 0;
  // 本轮扫描期间任一端有更新就置位，进入空闲前复查。
  bool m_image_updated = false;

  // 跟踪进度写入和监听者通知，关闭时等待这些回调退出。
  AsyncOpTracker m_in_flight_op_tracker;

  // 最近完成的本地增量起点，零表示从初始版本开始。
  uint64_t m_local_snap_id_start = 0;
  // 未完成或新建的本地非主快照，哨兵表示还没有目标。
  uint64_t m_local_snap_id_end = CEPH_NOSNAP;
  // 本地镜像快照信息副本，保存编号映射和可续传进度。
  cls::rbd::MirrorSnapshotNamespace m_local_mirror_snap_ns;
  // 深复制报告的对象总数，扫描时清零，首个进度回调前未知。
  uint64_t m_local_object_count = 0;

  // 远端池中代表本站的对等端标识，用于筛选快照及解除关联。
  std::string m_remote_mirror_peer_uuid;
  // 远端增量起点，零表示没有需要解除关联的旧快照。
  uint64_t m_remote_snap_id_start = 0;
  // 本轮选中的远端目标，哨兵表示尚未选定。
  uint64_t m_remote_snap_id_end = CEPH_NOSNAP;
  // 保存扫描所得远端镜像信息，用于判断降级和数据是否变化。
  cls::rbd::MirrorSnapshotNamespace m_remote_mirror_snap_ns;

  // 新任务从远端目标读取，续传从本地未完成快照恢复。
  librbd::mirror::snapshot::ImageState m_image_state;
  // 单次对象复制期间有效，复制完成回调负责删除。
  DeepCopyHandler* m_deep_copy_handler = nullptr;

  TimeRollingMean m_bytes_per_second;
  uint64_t m_last_snapshot_sync_seconds = 0;

  uint64_t m_snapshot_bytes = 0;
  uint64_t m_last_snapshot_bytes = 0;

  boost::accumulators::accumulator_set<
    uint64_t, boost::accumulators::stats<
      boost::accumulators::tag::rolling_mean>> m_bytes_per_snapshot{
    boost::accumulators::tag::rolling_window::window_size = 2};
  utime_t m_snapshot_replay_start;

  uint32_t m_pending_snapshots = 0;

  bool m_remote_image_updated = false;
  // 只限制同时在途的中间进度写入，最终写入不受此限制。
  bool m_updating_sync_point = false;
  // 同步许可获批后置位，正常结束或回放出错时据此归还。
  bool m_sync_in_progress = false;

  PerfCounters *m_perf_counters = nullptr;

  // 按远端最新镜像快照的精确状态判断能否接受重同步。
  bool is_remote_primary();

  // 开始新一轮扫描并重读本地重同步标记。
  void load_local_image_meta();
  // 允许记录缺失，读取异常时终止回放。
  void handle_load_local_image_meta(int r);

  // 在远端角色明确后检查重同步并按需刷新本地映像。
  void refresh_local_image();
  // 刷新成功后持状态锁选择本地基线。
  void handle_refresh_local_image(int r);

  // 先确保用于角色判断的远端快照表已刷新。
  void refresh_remote_image();
  // 远端刷新失败时不能继续依据旧状态推进。
  void handle_refresh_remote_image(int r);

  // 从本地历史选择基线、未完成目标或单个清理对象。
  void scan_local_mirror_snapshots(std::unique_lock<ceph::mutex>* locker);
  // 持锁匹配远端区间，发起异步工作前交还状态锁。
  void scan_remote_mirror_snapshots(std::unique_lock<ceph::mutex>* locker);

  // 在实际删除前重新核实本地候选快照。
  void prune_mirror_snapshot(uint64_t snap_id);
  // 允许并发删除，随后重新扫描剩余依赖。
  void handle_prune_mirror_snapshot(int r);

  // 新一轮先复制快照结构并获得两端编号映射。
  void copy_snapshots();
  // 快照结构就绪后读取目标映像状态。
  void handle_copy_snapshots(int r);

  // 根据远端终点读取这一版本保存的属性。
  void get_remote_image_state();
  // 读取成功后建立本地非主快照。
  void handle_get_remote_image_state(int r);

  // 中断恢复时取回本地终点已保存的属性。
  void get_local_image_state();
  // 恢复成功可直接进入同步申请阶段。
  void handle_get_local_image_state(int r);

  // 补全历史用户快照映射并保存本轮恢复所需状态。
  void create_non_primary_snapshot();
  // 本地终点有效后检查是否需要启用镜像登记。
  void handle_create_non_primary_snapshot(int r);

  // 首个非主快照建立关联后才将登记改为启用。
  void update_mirror_image_state();
  // 启用确认后才尝试复制对象。
  void handle_update_mirror_image_state(int r);

  // 有对象变化时申请同步名额，否则直接应用属性。
  void request_sync();
  // 核实尚未关闭且已获许可，再发起深复制。
  void handle_request_sync(int r);

  // 将增量区间、快照映射和可选续传位置交给深复制。
  void copy_image();
  // 释放复制回调对象，成功后进入属性应用。
  void handle_copy_image(int r);
  // 接收连续完成的对象进度和总数，尝试写入中间位置。
  void handle_copy_image_progress(uint64_t object_number,
                                  uint64_t object_count);
  void handle_copy_image_read(uint64_t bytes_read);

  // 将目标属性及用户快照状态应用到本地映像。
  void apply_image_state();
  // 成功或返回记录不存在时尝试写入最终完成标记。
  void handle_apply_image_state(int r);

  // 调用者持状态锁，参数区分中间进度与最终确认。
  void update_non_primary_snapshot(bool complete);
  // 中间写只释放提交限制，最终写成功才触发映像通知。
  void handle_update_non_primary_snapshot(bool complete, int r);

  // 通知本地映像观察者重新读取已完成的快照状态。
  void notify_image_update();
  // 通知失败仍进入远端旧依赖清理。
  void handle_notify_image_update(int r);

  // 从指定远端快照移除本站关联，零起点无需操作。
  void unlink_peer(uint64_t remote_snap_id);
  // 目标已消失也视为解除完成。
  void handle_unlink_peer(int r);

  // 通知外层并按需归还同步名额，然后检查是否继续扫描。
  void finish_sync();

  // 创建共用回调并先订阅本地更新。
  void register_local_update_watcher();
  // 本地注册失败直接结束初始化，成功再订阅远端。
  void handle_register_local_update_watcher(int r);

  // 为远端映像注册同一更新回调，单独保存句柄。
  void register_remote_update_watcher();
  // 远端注册失败撤销本地订阅，成功则先完成初始化再扫描。
  void handle_register_remote_update_watcher(int r);

  // 正常关闭按注册的逆序先撤销远端订阅。
  void unregister_remote_update_watcher();
  // 即使远端注销报错也继续清理本地订阅。
  void handle_unregister_remote_update_watcher(int r);

  // 用本地句柄注销最后一个观察者。
  void unregister_local_update_watcher();
  // 回收共用回调对象后等待其余在途操作。
  void handle_unregister_local_update_watcher(int r);

  // 将等待完成通知转回工作队列。
  void wait_for_in_flight_ops();
  // 取出挂起的关闭或初始化失败回调并交付结果。
  void handle_wait_for_in_flight_ops(int r);

  // 忙时合并更新，空闲时只启动一条新的扫描链。
  void handle_image_update_notify();

  // 无锁调用者通过此入口获取状态锁。
  void handle_replay_complete(int r, const std::string& description);
  // 持锁入口归还同步名额，并协调错误退出与挂起的关闭。
  void handle_replay_complete(std::unique_lock<ceph::mutex>* locker,
                              int r, const std::string& description);
  // 异步唤醒外层读取当前状态，通知计入关闭等待范围。
  void notify_status_updated();

  // 为尚未持锁的阶段检查关闭请求。
  bool is_replay_interrupted();
  // 返回真时已释放传入的锁并启动观察者注销。
  bool is_replay_interrupted(std::unique_lock<ceph::mutex>* lock);

  void register_perf_counters();
  void unregister_perf_counters();
};

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::snapshot::Replayer<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_SNAPSHOT_REPLAYER_H
