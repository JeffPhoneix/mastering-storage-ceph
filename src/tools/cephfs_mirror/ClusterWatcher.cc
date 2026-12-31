// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <mutex>
#include <vector>

#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/errno.h"
#include "include/container_ios.h"
#include "mon/MonClient.h"

#include "ClusterWatcher.h"
#include "ServiceDaemon.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::ClusterWatcher " << __func__

namespace cephfs {
namespace mirror {

// 将消息分发入口接到现有的订阅会话和镜像监听者。
ClusterWatcher::ClusterWatcher(CephContext *cct, MonClient *monc, ServiceDaemon *service_daemon,
                               Listener &listener)
  : Dispatcher(cct),
    m_monc(monc),
    m_service_daemon(service_daemon),
    m_listener(listener) {
}

// 此处不接管外部会话的销毁。
ClusterWatcher::~ClusterWatcher() {
}

// 按消息类型和连接对端筛选文件系统图。
Dispatcher::dispatch_result_t ClusterWatcher::ms_dispatch2(const ref_t<Message> &m) {
  // 只有文件系统图由本分发器消费。
  if (m->get_type() == CEPH_MSG_FS_MAP) {
    // 非监视器连接送来的同类消息也会被消费，但不改变配置。
    if (m->get_connection()->get_peer_type() == CEPH_ENTITY_TYPE_MON) {
      // 确认类型后再把消息交给差集计算。
      handle_fsmap(ref_cast<MFSMap>(m));
    }
    return true;
  }

  // 其他消息留给后续分发器。
  return false;
}

// 向监视器申请从版本零开始的持续订阅。
int ClusterWatcher::init() {
  dout(20) << dendl;

  // 标志为零，接收首张图后仍需后续更新。
  bool sub = m_monc->sub_want("fsmap", 0, 0);
  // 这里把订阅请求未发生变更视作初始化失败。
  if (!sub) {
    derr << ": failed subscribing to FSMap" << dendl;
    return -1;
  }

  // 请求刷新订阅，图内容稍后从消息分发路径到达。
  m_monc->renew_subs();
  dout(10) << ": subscribed to FSMap" << dendl;
  return 0;
}

// 在撤销订阅前先阻止后续消息推进订阅进度。
void ClusterWatcher::shutdown() {
  dout(20) << dendl;
  // 与计算差集和最后确认版本共用锁。
  std::scoped_lock locker(m_lock);
  m_stopping = true;
  // 从客户端的订阅集合中移除文件系统图。
  m_monc->sub_unwant("fsmap");
}

// 比较整张图与上次缓存，分批通知文件系统和远端变化。
void ClusterWatcher::handle_fsmap(const cref_t<MFSMap> &m) {
  dout(20) << dendl;

  // 取出本轮配置及稍后要确认的版本。
  auto fsmap = m->get_fsmap();

  // 暂存事件以便在释放缓存锁后调用外部监听者。
  std::vector<Filesystem> mirroring_enabled;
  std::vector<Filesystem> mirroring_disabled;
  std::map<Filesystem, Peers> peers_added;
  std::map<Filesystem, Peers> peers_removed;
  // 仅新启用的文件系统需要随事件携带元数据池。
  std::map<Filesystem, uint64_t> fs_metadata_pools;
  {
    // 在同一临界区内计算差集并替换比较基准。
    std::scoped_lock locker(m_lock);
    // 停机已撤销订阅时忽略在途消息。
    if (m_stopping) {
      return;
    }

    // deleted filesystems are considered mirroring disabled
    // 先遍历旧记录，找出无法从新图正向遍历到的删除事件。
    for (auto it = m_filesystem_peers.begin(); it != m_filesystem_peers.end();) {
      // 按文件系统编号判定是否已从集群移除。
      if (!fsmap.filesystem_exists(it->first.fscid)) {
        // 保存旧身份供停用回调使用。
        mirroring_disabled.emplace_back(it->first);
        // 删除后直接使用返回的下一位置，避免跳过相邻项。
        it = m_filesystem_peers.erase(it);
        continue;
      }
      ++it;
    }

    // 对当前图中的每个文件系统分别判断镜像开关和远端。
    for (auto& [fscid, _fs] : std::as_const(fsmap)) {
      auto& mds_map = _fs.get_mds_map();
      // 缓存键同时包含文件系统编号和名称。
      auto fs = Filesystem{fscid, std::string(mds_map.get_fs_name())};
      // 两类对象监听都使用这个元数据池。
      auto pool_id = mds_map.get_metadata_pool();
      auto& mirror_info = _fs.get_mirror_info();

      // 未启用镜像时只需处理曾经登记过的文件系统。
      if (!mirror_info.is_mirrored()) {
        auto it = m_filesystem_peers.find(fs);
        // 缓存命中才产生停用事件，重复的关闭状态不会再次排队。
        if (it != m_filesystem_peers.end()) {
          mirroring_disabled.emplace_back(fs);
          // 整体停用由上层收尾，无需为每个远端另外发送删除事件。
          m_filesystem_peers.erase(it);
        }
      } else {
        // 首次插入以空集合为基准，已存在时复用先前集合。
        auto [fspeersit, enabled] = m_filesystem_peers.emplace(fs, Peers{});
        auto &peers = fspeersit->second;

        // 插入成功表示首次观察到启用，即使尚无远端也须启动。
        if (enabled) {
          mirroring_enabled.emplace_back(fs);
          // 保存与本次启用对应的池编号。
          fs_metadata_pools.emplace(fs, pool_id);
        }

        // peers added
        Peers added;
        // 新集合减旧集合得到需要启动的远端。
        std::set_difference(mirror_info.peers.begin(), mirror_info.peers.end(),
                            peers.begin(), peers.end(), std::inserter(added, added.end()));

        // peers removed
        Peers removed;
        // 在修改旧集合前反向求差，找出需要停止的远端。
        std::set_difference(peers.begin(), peers.end(),
                            mirror_info.peers.begin(), mirror_info.peers.end(),
                            std::inserter(removed, removed.end()));

        // update set
        // 有新增时分别保存通知副本和下一轮的比较基准。
        if (!added.empty()) {
          peers_added.emplace(fs, added);
          peers.insert(added.begin(), added.end());
        }
        // 有移除时先留存待通知的远端。
        if (!removed.empty()) {
          peers_removed.emplace(fs, removed);
          // 逐项从缓存剔除，避免下一张相同的图重复停用。
          for (auto &p : removed) {
            peers.erase(p);
          }
        }
      }
    }
  }

  dout(5) << ": mirroring enabled=" << mirroring_enabled << ", mirroring_disabled="
          << mirroring_disabled << dendl;
  // 缓存锁已释放，先交付文件系统事件以建立远端动作所需的队列。
  for (auto &fs : mirroring_enabled) {
    // 先登记文件系统，供后续初始化写入服务属性。
    m_service_daemon->add_filesystem(fs.fscid, fs.fs_name);
    // 监听者只排入启用动作，实际挂载还要等待调度。
    m_listener.handle_mirroring_enabled(FilesystemSpec(fs, fs_metadata_pools.at(fs)));
  }
  // 对已删除或关闭镜像的文件系统统一撤销登记。
  for (auto &fs : mirroring_disabled) {
    m_service_daemon->remove_filesystem(fs.fscid);
    // 将停用请求交给对应文件系统的动作队列。
    m_listener.handle_mirroring_disabled(fs);
  }

  dout(5) << ": peers added=" << peers_added << ", peers removed=" << peers_removed << dendl;

  // 按文件系统归组交付新增事件，再处理移除事件。
  for (auto &[fs, peers] : peers_added) {
    for (auto &peer : peers) {
      // 先建立远端登记，再允许重放器上报属性。
      m_service_daemon->add_peer(fs.fscid, peer);
      // 每个远端单独排入新增动作。
      m_listener.handle_peers_added(fs, peer);
    }
  }
  // 遍历本轮差集中已不再配置的远端。
  for (auto &[fs, peers] : peers_removed) {
    for (auto &peer : peers) {
      // 清除该文件系统下的远端登记。
      m_service_daemon->remove_peer(fs.fscid, peer);
      // 由上层安排停止对应的重放器。
      m_listener.handle_peers_removed(fs, peer);
    }
  }

  // 外部回调期间可能已经停机，重新取锁再决定是否确认。
  std::scoped_lock locker(m_lock);
  // 撤销过订阅就不再更新其版本。
  if (!m_stopping) {
    // 只确认这张图已被处理，不等待镜像动作执行结束。
    m_monc->sub_got("fsmap", fsmap.get_epoch());
  } // else we have already done a sub_unwant()
}

} // namespace mirror
} // namespace cephfs
