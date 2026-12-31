// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_FS_MIRROR_H
#define CEPHFS_MIRROR_FS_MIRROR_H

#include "common/Formatter.h"
#include "common/Thread.h"
#include "mds/FSMap.h"
#include "Types.h"
#include "InstanceWatcher.h"
#include "MirrorWatcher.h"

class ContextWQ;

namespace cephfs {
namespace mirror {

class MirrorAdminSocketHook;
class PeerReplayer;
class ServiceDaemon;

// handle mirroring for a filesystem to a set of peers

// 为一个源文件系统维护本地挂载、目录分配和远端重放器。
class FSMirror {
public:
  // 绑定文件系统及其元数据池，连接留到初始化时建立。
  FSMirror(CephContext *cct, const Filesystem &filesystem, uint64_t pool_id,
           ServiceDaemon *service_daemon, std::vector<const char*> args,
           ContextWQ *work_queue);
  // 回收仍由本对象持有的两个监听器。
  ~FSMirror();

  // 连接本地集群并依次注册实例监听和公共监听。
  void init(Context *on_finish);
  // 默认保留同步统计，显式停用镜像时可要求清除。
  void shutdown(Context *on_finish, bool purge_persisted_sync_stats=false);

  // 记录目标远端并尝试用当前目录集合启动重放。
  void add_peer(const Peer &peer);
  // 停止该远端的重放并清除其持久化统计。
  void remove_peer(const Peer &peer);

  // 停机循环据此避免再次发起关闭。
  bool is_stopping() {
    std::scoped_lock locker(m_lock);
    return m_stopping;
  }

  // 区分从未成功初始化的实例与运行中失去监听的实例。
  bool is_init_failed() {
    std::scoped_lock locker(m_lock);
    return m_init_failed;
  }

  // 持有文件系统锁时再检查两个监听器的失败状态。
  bool is_failed() {
    std::scoped_lock locker(m_lock);
    return is_failed(locker);
  }

  // 读取普通失败的单调时刻，供调度器计算等待秒数。
  monotime get_failed_ts() {
    return m_failed_ts.load(std::memory_order_relaxed);
  }

  // 仅原子更新时间，其他状态仍按各自的锁读取。
  void set_failed_ts() {
    m_failed_ts.store(clock::now(), std::memory_order_relaxed);
  }

  // 任何一类监听遇到隔离都可触发实例重建。
  bool is_blocklisted() {
    std::scoped_lock locker(m_lock);
    return is_blocklisted(locker);
  }

  // 返回最近记录的客户端隔离时刻。
  monotime get_blocklisted_ts() {
    return m_blocklisted_ts.load(std::memory_order_relaxed);
  }

  // 隔离和普通失败分别计时，互不覆盖。
  void set_blocklisted_ts() {
    m_blocklisted_ts.store(clock::now(), std::memory_order_relaxed);
  }

  // 复制目标远端集合供重启恢复，包括未启动成功的远端。
  Peers get_peers() {
    std::scoped_lock locker(m_lock);
    return m_all_peers;
  }

  // 复制本地客户端地址，供公共对象探测应答。
  std::string get_instance_addr() {
    std::scoped_lock locker(m_lock);
    return m_addrs;
  }

  // admin socket helpers
  void mirror_status(Formatter *f);

  void reopen_logs();

private:
  // 调用方已经持锁，查询时无需递归获取文件系统锁。
  bool is_failed(const std::scoped_lock<ceph::mutex> &locker) const {
    // 本地连接、挂载或监听初始化失败都计入结果。
    bool failed = m_init_failed;
    // 尚未创建实例监听器时跳过查询。
    if (m_instance_watcher) {
      failed |= m_instance_watcher->is_failed();
    }
    // 即使实例监听正常，公共监听仍可能失败。
    if (m_mirror_watcher) {
      failed |= m_mirror_watcher->is_failed();
    }
    return failed;
  }

  // 在文件系统锁内汇总已有监听器报告的隔离状态。
  bool is_blocklisted(const std::scoped_lock<ceph::mutex> &locker) const {
    bool blocklisted = false;
    // 实例通知通道可能先于公共通道建成。
    if (m_instance_watcher) {
      blocklisted = m_instance_watcher->is_blocklisted();
    }
    // 合并公共通道结果，不覆盖先前已发现的隔离。
    if (m_mirror_watcher) {
      blocklisted |= m_mirror_watcher->is_blocklisted();
    }

    return blocklisted;
  }

  // 将定向通知适配到当前文件系统的目录集合。
  struct SnapListener : public InstanceWatcher::Listener {
    // 非拥有指针指回内嵌此监听者的对象。
    FSMirror *fs_mirror;

    // 构造时确定目录事件的接收者。
    SnapListener(FSMirror *fs_mirror)
      : fs_mirror(fs_mirror) {
    }

    // 将借用的目录路径交给所属镜像复制。
    void acquire_directory(std::string_view dir_path) override {
      fs_mirror->handle_acquire_directory(dir_path);
    }

    // 释放目录时原样转发是否清理统计的选择。
    void release_directory(std::string_view dir_path, bool purging) override {
      fs_mirror->handle_release_directory(dir_path, purging);
    }

  };

  // 两个监听器共用此接口记录各类错误的起始时刻。
  struct TimestampListener: public Watcher::ErrorListener {
    // 指向保存原子时间戳的所属镜像。
    FSMirror *fs_mirror;
    // 绑定错误归属的文件系统。
    TimestampListener(FSMirror *fs_mirror)
      : fs_mirror(fs_mirror) {
    }
    // 为隔离重启更新计时起点。
    void set_blocklisted_ts() {
      fs_mirror->set_blocklisted_ts();
    }
    // 为普通失败重启更新计时起点。
    void set_failed_ts() {
      fs_mirror->set_failed_ts();
    }
  };

  // 单调时钟记录隔离时间，不受系统日历调整影响。
  std::atomic<monotime> m_blocklisted_ts;
  // 初始化和重新监听失败共用这个时间戳。
  std::atomic<monotime> m_failed_ts;
  // 启动远端重放器时传入的进程上下文。
  CephContext *m_cct;
  // 源文件系统的名称和编号用于交叉验证挂载身份。
  Filesystem m_filesystem;
  // 监听对象及同步统计所在的元数据池编号。
  uint64_t m_pool_id;
  // 借用服务登记对象发布目录数和远端初始化失败。
  ServiceDaemon *m_service_daemon;
  // 保存建立本地连接时传入的参数指针。
  std::vector<const char *> m_args;
  // 由上层提供，负责异步交付监听收尾回调。
  ContextWQ *m_work_queue;

  // 协调目录分配、远端增删、监听器状态查询和启停回调交接。
  ceph::mutex m_lock = ceph::make_mutex("cephfs::mirror::fs_mirror");
  // 实例监听器收到路径变更时回调此成员。
  SnapListener m_snap_listener;
  // 两类监听器共享的错误时间接收者。
  TimestampListener m_ts_listener;
  // 保存本实例获分配的唯一路径，供后来加入的远端使用。
  std::set<std::string, std::less<>> m_directories;
  // 记录配置期望的远端，独立于重放器启动结果。
  Peers m_all_peers;
  // 仅拥有初始化成功的重放器，当前实现断言最多一个。
  std::map<Peer, std::unique_ptr<PeerReplayer>> m_peer_replayers;

  // 此文件系统专用的本地集群连接。
  RadosRef m_cluster;
  // 挂载成功后缓存的客户端地址串。
  std::string m_addrs;
  // 重放器浅拷贝此上下文提交统计写入。
  librados::IoCtx m_ioctx;
  // 接收发往本客户端的目录命令。
  InstanceWatcher *m_instance_watcher = nullptr;
  // 应答共享对象上的地址探测。
  MirrorWatcher *m_mirror_watcher = nullptr;

  // 暂存公共监听注册错误，等待实例监听回滚结束。
  int m_retval = 0;
  // 一进入关闭流程即置位，无需等待注销完成。
  bool m_stopping = false;
  // 记住延迟关闭时是否仍需按文件系统清理统计。
  bool m_purge_persisted_sync_stats_on_shutdown = false;
  // 启动失败后供上层跳过正常关闭路径。
  bool m_init_failed = false;
  // 跨两次监听注册保存的初始化通知。
  Context *m_on_init_finish = nullptr;
  // 保存延期关闭动作或正常关闭的最终回调。
  Context *m_on_shutdown_finish = nullptr;

  MirrorAdminSocketHook *m_asok_hook = nullptr;

  // 重放器借用的源文件系统挂载句柄。
  MountRef m_mount;

  PerfCounters *m_perf_counters;

  // 调用者持锁初始化尚未加入映射的重放器。
  int init_replayer(PeerReplayer *peer_replayer);
  // 让重放器停止使用共享挂载和池上下文。
  void shutdown_replayer(PeerReplayer *peer_replayer);
  // 按依赖次序释放本地挂载及集群资源。
  void cleanup();

  // 安装总完成回调并先启动目录通知通道。
  void init_instance_watcher(Context *on_finish);
  // 实例监听成功后才能进入公共监听阶段。
  void handle_init_instance_watcher(int r);

  // 用同一元数据池建立公共对象监听。
  void init_mirror_watcher();
  // 公共监听失败时回滚已建立的实例监听。
  void handle_init_mirror_watcher(int r);

  // 停止统计写入方，再按关闭选项决定是否清理。
  void shutdown_peer_replayers();

  // 退出公共探测通道。
  void shutdown_mirror_watcher();
  // 即使公共注销出错也继续注销实例监听。
  void handle_shutdown_mirror_watcher(int r);

  // 将最后一个监听器的关闭回调转交工作队列。
  void shutdown_instance_watcher();
  // 释放本地资源并区分初始化回滚和正常关闭的结果。
  void handle_shutdown_instance_watcher(int r);

  // 保存目录并通知当前已启动的远端。
  void handle_acquire_directory(std::string_view dir_path);
  // 对已分配目录转发释放及清理请求。
  void handle_release_directory(std::string_view dir_path, bool purging);

  // 按文件系统或远端前缀分批删除同步统计键。
  void remove_persisted_sync_stats_by_prefix(std::string_view prefix);
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_FS_MIRROR_H
