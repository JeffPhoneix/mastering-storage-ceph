// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_H
#define CEPHFS_MIRROR_H

#include <map>
#include <set>
#include <vector>

#include "common/ceph_mutex.h"
#include "common/WorkQueue.h"
#include "mds/FSMap.h"
#include "ClusterWatcher.h"
#include "FSMirror.h"
#include "ServiceDaemon.h"
#include "Types.h"

class Messenger;
class MonClient;
class ContextWQ;

namespace cephfs {
namespace mirror {

// this wraps up ClusterWatcher and FSMirrors to implement mirroring
// for ceph filesystems.

// 将集群配置变化排成每个文件系统独立的动作队列。
class Mirror {
public:
  // 借用监视器客户端和消息器，建立调度所需的队列与定时器。
  Mirror(CephContext *cct, const std::vector<const char*> &args,
         MonClient *monc, Messenger *msgr);
  // 停止定时器并排空工作队列后关闭线程池。
  ~Mirror();

  // 连接本地集群、注册服务并认证监视器会话，失败返回负值。
  int init(std::string &reason);
  // 发出停止请求并唤醒主循环，实际逐项关闭由主循环执行。
  void shutdown();
  // 订阅文件系统图，等待退出并收回每个文件系统的实例。
  void run();

  // 在调度锁内区分日志重开与终止信号。
  void handle_signal(int signum);

private:
  // 保存镜像模块名常量，本类的订阅仍以文件系统图为对象。
  static constexpr std::string_view MIRRORING_MODULE = "mirroring";

  // 启用动作的生命周期延续到异步初始化完成。
  struct C_EnableMirroring;
  // 显式停用动作要求同时清理持久化统计。
  struct C_DisableMirroring;
  // 单次同步执行远端增加或移除。
  struct C_PeerUpdate;
  // 重启动作跨越旧实例关闭和新实例初始化。
  struct C_RestartMirroring;

  // 将图差集回调适配到守护进程的动作队列。
  struct ClusterListener : ClusterWatcher::Listener {
    // 借用拥有该监听者的调度对象。
    Mirror *mirror;

    // 将事件接收者绑定到当前守护进程。
    ClusterListener(Mirror *mirror)
      : mirror(mirror) {
    }

    // 把文件系统身份和元数据池编号一并排入启用流程。
    void handle_mirroring_enabled(const FilesystemSpec &spec) override {
      mirror->mirroring_enabled(spec.filesystem, spec.pool_id);
    }

    // 删除和显式停用都要求停止该文件系统的镜像。
    void handle_mirroring_disabled(const Filesystem &filesystem) override {
      mirror->mirroring_disabled(filesystem);
    }

    // 新远端排在同一文件系统先前的动作之后。
    void handle_peers_added(const Filesystem &filesystem, const Peer &peer) override {
      mirror->peer_added(filesystem, peer);
    }

    // 由对应文件系统的队列安排移除远端。
    void handle_peers_removed(const Filesystem &filesystem, const Peer &peer) override {
      mirror->peer_removed(filesystem, peer);
    }
  };

  // 保存单个文件系统的配置意图、在途状态和待执行动作。
  struct MirrorAction {
    // 首次建表时保存后续重建连接需要的池编号。
    MirrorAction(uint64_t pool_id) :
      pool_id(pool_id) {
    }

    // 重启时复用的元数据池编号。
    uint64_t pool_id; // for restarting blocklisted mirror instance
    // 反映最近的配置开关，关闭请求一到即阻止故障重启。
    bool mirroring_enabled = true;
    // 异步启停尚未完成时阻止调度下一个普通动作。
    bool action_in_progress = false;
    // 标记跨越关闭和重新启用的整次重启。
    bool restarting = false;
    // 按监听事件到达顺序保存尚未执行的回调。
    std::list<Context *> action_ctxs;
    // 当前文件系统实例由动作表独占，重启时整体替换。
    std::unique_ptr<FSMirror> fs_mirror;
  };

  // 协调配置入队、定时选取动作和主循环的退出等待。
  ceph::mutex m_lock = ceph::make_mutex("cephfs::mirror::Mirror");
  // 停机请求和异步启停结束时唤醒主循环复查条件。
  ceph::condition_variable m_cond;

  // 提供集群配置及进程共享的线程池与定时器。
  CephContext *m_cct;
  // 向新文件系统连接转交启动参数指针。
  std::vector<const char *> m_args;
  // 认证后供集群监听器订阅文件系统图。
  MonClient *m_monc;
  // 承载监视器客户端和集群监听器的消息分发。
  Messenger *m_msgr;
  // 生命周期覆盖集群监听器借用它的时段。
  ClusterListener m_listener;

  // 单工作线程处理队列中的完成通知。
  ThreadPool *m_thread_pool = nullptr;
  // 从监听和初始化调用栈中移出需要重新取锁的回调。
  ContextWQ *m_work_queue = nullptr;
  // 周期检查失败、隔离和待执行动作。
  SafeTimer *m_timer = nullptr;
  // 定时器回调持有此锁，取消任务时也须取得它。
  ceph::mutex *m_timer_lock = nullptr;
  // 指向下一次检查事件，进入回调时清空。
  Context *m_timer_task = nullptr;

  // 终止信号置位后不再接纳新的配置动作。
  bool m_stopping = false;
  // 负责把监视器的完整配置图转换为增量事件。
  std::unique_ptr<ClusterWatcher> m_cluster_watcher;
  // 按文件系统编号和名称分开保存调度状态。
  std::map<Filesystem, MirrorAction> m_mirror_actions;

  // 服务登记使用的本地连接，独立于各文件系统的连接。
  RadosRef m_local;
  // 由守护进程拥有，供集群监听器和文件系统镜像借用。
  std::unique_ptr<ServiceDaemon> m_service_daemon;

  PerfCounters *m_perf_counters;

  // 关联消息器并以监视器分配的身份完成认证。
  int init_mon_client();

  // called via listener
  // 登记已启用意图并排队，调用返回不表示已经挂载。
  void mirroring_enabled(const Filesystem &filesystem, uint64_t local_pool_id);
  // 立即禁止后续故障重启，实际停用等待调度。
  void mirroring_disabled(const Filesystem &filesystem);
  // 保存新增远端的副本以供定时执行。
  void peer_added(const Filesystem &filesystem, const Peer &peer);
  // 排入带移除标志的远端更新。
  void peer_removed(const Filesystem &filesystem, const Peer &peer);

  // mirror enable callback
  // 持锁创建文件系统实例，重启模式先释放旧实例。
  void enable_mirroring(const Filesystem &filesystem, uint64_t local_pool_id,
                        Context *on_finish, bool is_restart=false);
  // 首次启用结束时释放动作占用并通知等待者。
  void handle_enable_mirroring(const Filesystem &filesystem, int r);
  // 重启成功时额外恢复之前保存的远端集合。
  void handle_enable_mirroring(const Filesystem &filesystem, const Peers &peers, int r);

  // mirror disable callback
  // 持锁启动异步关闭，默认保留同步统计。
  void disable_mirroring(const Filesystem &filesystem, Context *on_finish,
                         bool purge_persisted_sync_stats=false);
  // 普通停用完成时按停机状态和剩余动作决定是否删表。
  void handle_disable_mirroring(const Filesystem &filesystem, int r);

  // peer update callback
  // 在同一文件系统没有在途启停时加入远端。
  void add_peer(const Filesystem &filesystem, const Peer &peer);
  // 由定时调度线程执行远端停止和统计清理。
  void remove_peer(const Filesystem &filesystem, const Peer &peer);

  // 持定时器锁安排下一轮检查。
  void schedule_mirror_update_task();
  // 优先检查满足时间条件的重启，再推进普通动作。
  void update_fs_mirrors();

  void reopen_logs();

  // 在开始关闭旧实例前标记正在重启。
  void _set_restarting(const Filesystem &filesystem) {
    auto &mirror_action = m_mirror_actions.at(filesystem);
    mirror_action.restarting = true;
  }

  // 新实例初始化结果交付后撤销重启标志。
  void _unset_restarting(const Filesystem &filesystem) {
    auto &mirror_action = m_mirror_actions.at(filesystem);
    mirror_action.restarting = false;
  }

  // 检查跨阶段重启是否仍占用该文件系统。
  bool _is_restarting(const Filesystem &filesystem) {
    auto &mirror_action = m_mirror_actions.at(filesystem);
    return mirror_action.restarting;
  }
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_H
