// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_SERVICE_DAEMON_H
#define CEPHFS_MIRROR_SERVICE_DAEMON_H

#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include "mds/FSMap.h"
#include "Types.h"

namespace cephfs {
namespace mirror {

// 汇总本实例负责的文件系统和对端状态，供管理器读取。
class ServiceDaemon {
public:
  // 借用进程上下文并共享已连接的本地集群句柄。
  ServiceDaemon(CephContext *cct, RadosRef rados);
  // 停止定时线程，丢弃尚未送出的更新。
  ~ServiceDaemon();

  // 以本地连接实例号注册服务，失败时返回负错误码。
  int init();

  // 按文件系统编号建立状态项，重复添加保留原有内容。
  void add_filesystem(fs_cluster_id_t fscid, std::string_view fs_name);
  // 移除文件系统时一并移除其所有对端统计。
  void remove_filesystem(fs_cluster_id_t fscid);

  // 只为已登记的文件系统建立对端属性表。
  void add_peer(fs_cluster_id_t fscid, const Peer &peer);
  // 按对端 UUID 删除统计，保留同一文件系统的其他对端。
  void remove_peer(fs_cluster_id_t fscid, const Peer &peer);

  // 更新文件系统级属性，找不到所属文件系统就忽略。
  void add_or_update_fs_attribute(fs_cluster_id_t fscid, std::string_view key,
                                  AttributeValue value);
  // 只有文件系统和对端均存在时才接受该统计值。
  void add_or_update_peer_attribute(fs_cluster_id_t fscid, const Peer &peer,
                                    std::string_view key, AttributeValue value);

private:
  // 保存单个文件系统的上报内容，编号由外层映射持有。
  struct Filesystem {
    // 保存登记时的名称，供管理器关联编号。
    std::string fs_name;
    // 存放目录数、镜像启用失败标志等文件系统级属性。
    Attributes fs_attributes;
    // 按 UUID 区分对端，键中还保留上报所需的远端信息。
    std::map<Peer, Attributes> peer_attributes;

    // 复制名称以便在调用方的视图失效后继续上报。
    Filesystem(std::string_view fs_name)
      : fs_name(fs_name) {
    }
  };

  // 从认证标识中剥离的镜像服务专用前缀。
  const std::string CEPHFS_MIRROR_AUTH_ID_PREFIX = "cephfs-mirror.";

  // 从进程配置读取本守护进程的认证身份。
  CephContext *m_cct;
  // 注册和后续状态更新共用同一个本地客户端。
  RadosRef m_rados;
  // 由本对象创建和销毁，负责延迟合并多次更新。
  SafeTimer *m_timer;
  // 串行化事件的安排、持锁回调和析构取消。
  ceph::mutex m_timer_lock = ceph::make_mutex("cephfs::mirror::ServiceDaemon");

  // 保护状态表的增删、属性修改和序列化遍历。
  ceph::mutex m_lock = ceph::make_mutex("cephfs::mirror::service_daemon");
  // 空指针表示没有等待触发的上报事件。
  Context *m_timer_ctx = nullptr;
  // 以本地文件系统编号为键保存最新状态，不保留历史版本。
  std::map<fs_cluster_id_t, Filesystem> m_filesystems;

  // 已有待执行事件时沿用原定时间。
  void schedule_update_status();
  // 生成全量状态并交给本地集群的管理器客户端。
  void update_status();
};

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_SERVICE_DAEMON_H
