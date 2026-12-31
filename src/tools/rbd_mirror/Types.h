// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_TYPES_H
#define CEPH_RBD_MIRROR_TYPES_H

#include <iostream>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"

namespace rbd {
namespace mirror {

// 对等端可借用状态更新器向远端发布单镜像状态。
template <typename> struct MirrorStatusUpdater;

// Performance counters
enum {
  l_rbd_mirror_journal_first = 27000,
  l_rbd_mirror_journal_entries,
  l_rbd_mirror_journal_replay_bytes,
  l_rbd_mirror_journal_replay_latency,
  l_rbd_mirror_journal_last,
  l_rbd_mirror_snapshot_first,
  l_rbd_mirror_snapshot_snapshots,
  l_rbd_mirror_snapshot_sync_time,
  l_rbd_mirror_snapshot_sync_bytes,
  // per-image only counters below
  l_rbd_mirror_snapshot_remote_timestamp,
  l_rbd_mirror_snapshot_local_timestamp,
  l_rbd_mirror_snapshot_last_sync_time,
  l_rbd_mirror_snapshot_last_sync_bytes,
  l_rbd_mirror_snapshot_last,
};

// 共享集群客户端，使服务注册和使用连接的组件能共同持有它。
typedef std::shared_ptr<librados::Rados> RadosRef;
// 共享池访问上下文，保留访问对象所需的池和命名空间信息。
typedef std::shared_ptr<librados::IoCtx> IoCtxRef;
// 多个持有者共享同一 librbd 镜像句柄。
typedef std::shared_ptr<librbd::Image> ImageRef;

// 将跨集群使用的全局镜像标识与某一侧池内的镜像标识关联。
struct ImageId {
  // 两端镜像对应关系及有序集合查找使用的全局标识。
  std::string global_id;
  // 当前池内的镜像编号，只有全局标识时可为空。
  std::string id;

  // 仅凭全局标识就能构造集合查找键。
  explicit ImageId(const std::string &global_id) : global_id(global_id) {
  }
  // 已知池内镜像时同时保存两种身份。
  ImageId(const std::string &global_id, const std::string &id)
    : global_id(global_id), id(id) {
  }

  // 完整相等还要求池内编号相同，可以区分全局标识相同的不同记录。
  inline bool operator==(const ImageId &rhs) const {
    return (global_id == rhs.global_id && id == rhs.id);
  }
  // 有序容器只比较全局标识，池内编号不同也可能是同一个集合键。
  inline bool operator<(const ImageId &rhs) const {
    return global_id < rhs.global_id;
  }
};

std::ostream &operator<<(std::ostream &, const ImageId &image_id);

// 池监听器用此集合传递新增或移除的镜像，每个全局标识至多一项。
typedef std::set<ImageId> ImageIds;

// 本地池元数据供重放路径按本地池编号查询。
struct LocalPoolMeta {
  // 默认构造时尚未填入池标识。
  LocalPoolMeta() {}
  // 从已读取的本地池镜像 UUID 建立缓存值。
  LocalPoolMeta(const std::string& mirror_uuid)
    : mirror_uuid(mirror_uuid) {
  }

  // 标识本地池的镜像身份，与集群标识和对等端记录编号分开使用。
  std::string mirror_uuid;
};

std::ostream& operator<<(std::ostream& os,
                         const LocalPoolMeta& local_pool_meta);

// 远端池元数据按远端集群标识和池编号缓存。
struct RemotePoolMeta {
  // 轮询前两个标识均为空，后续分别从池和对等端表取得。
  RemotePoolMeta() {}
  // 把远端池身份与本端在远端的登记编号作为一组传递。
  RemotePoolMeta(const std::string& mirror_uuid,
                 const std::string& mirror_peer_uuid)
    : mirror_uuid(mirror_uuid),
      mirror_peer_uuid(mirror_peer_uuid) {
  }

  // 远端池自身的镜像 UUID，镜像引导阶段据此识别远端。
  std::string mirror_uuid;
  // 远端为本端保存的对等端 UUID，快照重放据此筛选远端快照。
  std::string mirror_peer_uuid;
};

std::ostream& operator<<(std::ostream& os,
                         const RemotePoolMeta& remote_pool_meta);

// 将本地配置中的对等端与访问远端镜像所需的运行时资源绑定。
template <typename I>
struct Peer {
  // 本地为远端分配的对等端 UUID，与远端表中反向记录的编号有别。
  std::string uuid;
  // 远端命名空间的访问句柄，允许通过常量记录调用可写接口。
  mutable librados::IoCtx io_ctx;
  // 创建对等端时复制的远端池身份，随镜像引导请求传递。
  RemotePoolMeta remote_pool_meta;
  // 借用远端状态更新器，空指针表示跳过该端的镜像状态更新。
  MirrorStatusUpdater<I>* mirror_status_updater = nullptr;

  // 在选定重放来源前允许保存空的对等端记录。
  Peer() {
  }
  // 命名空间重放器将远端访问资源和两端身份一起交给实例重放器。
  Peer(const std::string& uuid,
       librados::IoCtx& io_ctx,
       const RemotePoolMeta& remote_pool_meta,
       MirrorStatusUpdater<I>* mirror_status_updater)
    : uuid(uuid),
      io_ctx(io_ctx),
      remote_pool_meta(remote_pool_meta),
      mirror_status_updater(mirror_status_updater) {
  }

  // 对等端集合以本地登记的 UUID 去重，运行时资源不参与排序。
  inline bool operator<(const Peer &rhs) const {
    return uuid < rhs.uuid;
  }
};

template <typename I>
std::ostream& operator<<(std::ostream& os, const Peer<I>& peer) {
  return os << "uuid=" << peer.uuid << ", remote_pool_meta="
            << peer.remote_pool_meta;
}

// 描述连接远端所需的配置，供守护进程刷新时判断是否重建池重放器。
struct PeerSpec {
  // 允许先建立空配置再填入发现的对等端信息。
  PeerSpec() = default;
  // 已知连接身份时直接构造，地址与密钥仍可另行补充。
  PeerSpec(const std::string &uuid, const std::string &cluster_name,
	   const std::string &client_name)
    : uuid(uuid), cluster_name(cluster_name), client_name(client_name)
  {
  }
  // 从站点记录提取连接参数，以站点名作为远端集群名。
  PeerSpec(const librbd::mirror_peer_site_t &peer) :
    uuid(peer.uuid),
    cluster_name(peer.site_name),
    client_name(peer.client_name)
  {
  }

  // 本地池的对等端记录编号，集群监听器按它定位已有配置。
  std::string uuid;
  // 建立远端连接时使用的集群名。
  std::string cluster_name;
  // 访问远端集群所用的客户端实体名。
  std::string client_name;

  /// optional config properties
  // 可选的远端监视器地址，参与连接配置变更判断。
  std::string mon_host;
  // 可选的远端认证密钥，变更后原有连接配置不再相等。
  std::string key;

  // 即使记录编号相同，连接身份、地址或密钥变化也要求重新建连。
  bool operator==(const PeerSpec& rhs) const {
    return (uuid == rhs.uuid &&
            cluster_name == rhs.cluster_name &&
            client_name == rhs.client_name &&
            mon_host == rhs.mon_host &&
            key == rhs.key);
  }
  // 完整配置按字段依次排序，区别于监听器仅按编号查找的比较器。
  bool operator<(const PeerSpec& rhs) const {
    // 优先区分本地登记的不同对等端。
    if (uuid != rhs.uuid) {
      return uuid < rhs.uuid;
    // 编号相同再比较目标集群。
    } else if (cluster_name != rhs.cluster_name) {
      return cluster_name < rhs.cluster_name;
    // 同一集群可能使用不同的客户端身份。
    } else if (client_name != rhs.client_name) {
      return client_name < rhs.client_name;
    // 身份一致时继续区分监视器地址。
    } else if (mon_host != rhs.mon_host) {
      return mon_host < rhs.mon_host;
    // 其余字段相同时以密钥区分配置。
    } else {
      return key < rhs.key;
    }
  }
};

std::ostream& operator<<(std::ostream& os, const PeerSpec &peer);

} // namespace mirror
} // namespace rbd


#endif // CEPH_RBD_MIRROR_TYPES_H
