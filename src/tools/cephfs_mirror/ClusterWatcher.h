// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_CLUSTER_WATCHER_H
#define CEPHFS_MIRROR_CLUSTER_WATCHER_H

#include <map>

#include "common/ceph_mutex.h"
#include "common/async/context_pool.h"
#include "messages/MFSMap.h"
#include "msg/Dispatcher.h"
#include "Types.h"

class MonClient;

namespace cephfs {
namespace mirror {

class ServiceDaemon;

// watch peer changes for filesystems via FSMap updates

// 将监视器发布的文件系统图转换成镜像配置增量。
class ClusterWatcher : public Dispatcher {
public:
  // 监听者在差集计算结束后接收通知，实际启停由上层排队。
  struct Listener {
    // 允许经监听接口析构派生对象。
    virtual ~Listener() {
    }

    // 首次发现启用时连同元数据池编号交给上层。
    virtual void handle_mirroring_enabled(const FilesystemSpec &spec) = 0;
    // 文件系统消失与显式禁用共用停用通知。
    virtual void handle_mirroring_disabled(const Filesystem &filesystem) = 0;

    // 按文件系统逐个交付新增的远端。
    virtual void handle_peers_added(const Filesystem &filesystem, const Peer &peer) = 0;
    // 只通知仍启用镜像的文件系统所移除的远端。
    virtual void handle_peers_removed(const Filesystem &filesystem, const Peer &peer) = 0;
  };

  // 借用监视器客户端、服务登记对象和上层监听者。
  ClusterWatcher(CephContext *cct, MonClient *monc, ServiceDaemon *service_daemon,
                 Listener &listener);
  // 订阅由显式停机路径撤销。
  ~ClusterWatcher();

  // 消费文件系统图消息，仅采纳来自监视器的内容。
  Dispatcher::dispatch_result_t ms_dispatch2(const ref_t<Message> &m) override;

  // 建立连接本身不会触发镜像启用。
  void ms_handle_connect(Connection *c) override {
  }
  // 本地重置留给其他分发器处理。
  bool ms_handle_reset(Connection *c) override {
    return false;
  }
  // 远端重置不清空已记录的远端集合。
  void ms_handle_remote_reset(Connection *c) override {
  }
  // 拒绝连接的处置由其他分发器接手。
  bool ms_handle_refused(Connection *c) override {
    return false;
  }

  // 申请持续订阅，返回时可能还未收到第一张图。
  int init();
  // 停止接纳新图并撤销订阅。
  void shutdown();

private:
  // 串行化停机标志、差集基准更新及订阅进度确认。
  ceph::mutex m_lock = ceph::make_mutex("cephfs::mirror::cluster_watcher");
  // 由上层初始化的监视器会话负责维护订阅。
  MonClient *m_monc;
  // 在通知上层前更新服务登记中的文件系统和远端。
  ServiceDaemon *m_service_daemon;
  // 引用由 Mirror 持有的事件接收器。
  Listener &m_listener;

  // 置位后跳过迟到的图和订阅确认。
  bool m_stopping = false;
  // 按编号和名称保存上次观察到的已启用文件系统及其远端。
  std::map<Filesystem, Peers> m_filesystem_peers;

  // 锁内更新基准，锁外交付本轮变化。
  void handle_fsmap(const cref_t<MFSMap> &m);
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_CLUSTER_WATCHER_H
