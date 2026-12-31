// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ClusterWatcher.h"
#include "include/stringify.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/internal.h"
#include "librbd/api/Mirror.h"
#include "tools/rbd_mirror/ServiceDaemon.h"
#include "json_spirit/json_spirit.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::ClusterWatcher:" << this << " " \
                           << __func__ << ": "

using std::list;
using std::map;
using std::pair;
using std::set;
using std::string;
using std::unique_ptr;
using std::vector;

using librados::Rados;
using librados::IoCtx;

namespace rbd {
namespace mirror {

// 复用主循环的锁，使读取方能在一次临界区内取到两项配置。
ClusterWatcher::ClusterWatcher(RadosRef cluster, ceph::mutex &lock,
                               ServiceDaemon<librbd::ImageCtx>* service_daemon)
  : m_cluster(cluster), m_lock(lock), m_service_daemon(service_daemon)
{
}

// 引用直接指向可被下一轮替换的表，调用者负责持锁。
const ClusterWatcher::PoolPeers& ClusterWatcher::get_pool_peers() const
{
  ceph_assert(ceph_mutex_is_locked(m_lock));
  return m_pool_peers;
}

// 站点名称按值返回，复制期间与刷新互斥。
std::string ClusterWatcher::get_site_name() const {
  ceph_assert(ceph_mutex_is_locked(m_lock));
  return m_site_name;
}

// 主循环决定轮询周期，远程查询期间不占用发布锁。
void ClusterWatcher::refresh_pools()
{
  dout(20) << "enter" << dendl;

  // 每轮从空表重建，未重新发现的池不会沿用旧对端。
  PoolPeers pool_peers;
  read_pool_peers(&pool_peers);

  std::string site_name;
  // 站点名独立查询，即使池扫描提前结束也会执行。
  int r = read_site_name(&site_name);

  // 锁内一次发布本轮结果，避免读者在替换途中遍历。
  std::lock_guard l{m_lock};
  // 扫描没有返回错误码，提前退出时空表也会覆盖旧表。
  m_pool_peers = pool_peers;

  // 只有名称读取成功才覆盖缓存，失败时保留上次名称。
  if (r >= 0) {
    m_site_name = site_name;
  }

  // TODO: perhaps use a workqueue instead, once we get notifications
  // about config changes for existing pools
}

// 将服务登记与可启动回放的池分开，便于报告配置读取失败。
void ClusterWatcher::read_pool_peers(PoolPeers *pool_peers)
{
  // 等待本地取得最新的 OSD 映射再枚举池。
  int r = m_cluster->wait_for_latest_osdmap();
  // 等待失败直接结束，尚未执行本轮服务登记清理。
  if (r < 0) {
    derr << "error waiting for OSD map: " << cpp_strerror(r) << dendl;
    return;
  }

  list<pair<int64_t, string> > pools;
  // 同时取得池编号和名称，后续按编号打开池。
  r = m_cluster->pool_list2(pools);
  // 枚举失败时不能逐池判断，本轮输出保持为空。
  if (r < 0) {
    derr << "error listing pools: " << cpp_strerror(r) << dendl;
    return;
  }

  // 记录本轮需要保留服务登记的池，供末尾差集清理。
  std::set<int64_t> service_pool_ids;
  // 单池查询失败只跳过该池，继续检查其余池。
  for (auto& kv : pools) {
    int64_t pool_id = kv.first;
    auto& pool_name = kv.second;
    int64_t base_tier;
    // 查出所属基础层，避免对缓存层再启动镜像。
    r = m_cluster->pool_get_base_tier(pool_id, &base_tier);
    // 枚举后池可能已消失，无需再尝试打开。
    if (r == -ENOENT) {
      dout(10) << "pool " << pool_name << " no longer exists" << dendl;
      continue;
    } else if (r < 0) {
      // 无法确认层级时跳过该池。
      derr << "Error retrieving base tier for pool " << pool_name << dendl;
      continue;
    }
    if (pool_id != base_tier) {
      // pool is a cache; skip it
      continue;
    }

    IoCtx ioctx;
    // 用稳定的池编号建立读取镜像元数据的上下文。
    r = m_cluster->ioctx_create2(pool_id, ioctx);
    // 层级查询和打开之间也可能发生删池。
    if (r == -ENOENT) {
      dout(10) << "pool " << pool_id << " no longer exists" << dendl;
      continue;
    } else if (r < 0) {
      // 其他访问错误同样阻止继续查询该池。
      derr << "Error accessing pool " << pool_name << cpp_strerror(r) << dendl;
      continue;
    }

    cls::rbd::MirrorMode mirror_mode_internal;
    // 先查池级镜像模式，再决定是否需要读取站点。
    r = librbd::cls_client::mirror_mode_get(&ioctx, &mirror_mode_internal);
    // 只有成功读到禁用状态才在服务登记前排除该池。
    if (r == 0 && mirror_mode_internal == cls::rbd::MIRROR_MODE_DISABLED) {
      dout(10) << "mirroring is disabled for pool " << pool_name << dendl;
      continue;
    }

    // 查询出错的池也须保留登记，才能关联下方告警。
    service_pool_ids.insert(pool_id);
    // 新发现的池只登记一次，已有池沿用原告警编号。
    if (m_service_pools.find(pool_id) == m_service_pools.end()) {
      m_service_pools[pool_id] = {};
      m_service_daemon->add_pool(pool_id, pool_name);
    }

    // 权限不足单独报告，本轮不为该池发布对端。
    if (r == -EPERM) {
      dout(10) << "access denied querying pool " << pool_name << dendl;
      m_service_pools[pool_id] = m_service_daemon->add_or_update_callout(
        pool_id, m_service_pools[pool_id],
        service_daemon::CALLOUT_LEVEL_WARNING, "access denied");
      continue;
    } else if (r < 0) {
      // 其他模式查询错误复用池告警，等待下轮重读。
      derr << "could not tell whether mirroring was enabled for " << pool_name
	   << " : " << cpp_strerror(r) << dendl;
      m_service_pools[pool_id] = m_service_daemon->add_or_update_callout(
        pool_id, m_service_pools[pool_id],
        service_daemon::CALLOUT_LEVEL_WARNING, "mirroring mode query failed");
      continue;
    }

    vector<librbd::mirror_peer_site_t> configs;
    // 模式允许镜像后再列出该池配置的全部方向。
    r = librbd::api::Mirror<>::peer_site_list(ioctx, &configs);
    // 读取失败保留服务错误，但不构造空对端表项。
    if (r < 0) {
      derr << "error reading mirroring config for pool " << pool_name
	   << cpp_strerror(r) << dendl;
      m_service_pools[pool_id] = m_service_daemon->add_or_update_callout(
        pool_id, m_service_pools[pool_id],
        service_daemon::CALLOUT_LEVEL_ERROR, "mirroring peer list failed");
      continue;
    }

    std::vector<PeerSpec> peers;
    peers.reserve(configs.size());
    // 先收集所有接收候选，再逐个补充连接参数。
    for (auto& peer : configs) {
      // 排除仅向外发送的站点，接收和双向站点都可作为来源。
      if (peer.direction != RBD_MIRROR_PEER_DIRECTION_TX) {
        peers.push_back(peer);
      }
    }

    // 逐站点读取监视器保存的可选覆盖值。
    for (auto& peer : peers) {
      r = resolve_peer_site_config_keys(pool_id, pool_name, &peer);
      // 负值只中止后续参数查询，已收集的候选仍全部发布。
      if (r < 0) {
        break;
      }
    }

    // 到达这里就清除现有告警，包括本轮补充连接参数时记录的告警。
    if (m_service_pools[pool_id] != service_daemon::CALLOUT_ID_NONE) {
      m_service_daemon->remove_callout(pool_id, m_service_pools[pool_id]);
      m_service_pools[pool_id] = service_daemon::CALLOUT_ID_NONE;
    }

    // 按 UUID 重新建集合，即使全是发送方向也保留空集合。
    pool_peers->emplace(pool_id, Peers{peers.begin(), peers.end()});
  }

  // 遍历上轮及本轮登记的池，清除这次未保留的项。
  for (auto it = m_service_pools.begin(); it != m_service_pools.end(); ) {
    // 先保存下一位置，删除当前项后仍可继续遍历。
    auto current_it(it++);
    // 已删除、禁用或在登记前被跳过的池均从服务中移除。
    if (service_pool_ids.find(current_it->first) == service_pool_ids.end()) {
      m_service_daemon->remove_pool(current_it->first);
      m_service_pools.erase(current_it->first);
    }
  }
}

// 通过本地集群连接读取站点名，原样上交返回码。
int ClusterWatcher::read_site_name(std::string* site_name) {
  librbd::RBD rbd;
  int r = rbd.mirror_site_name_get(*m_cluster, site_name);
  dout(10) << "site_name=" << *site_name << ", r=" << r << dendl;
  return r;
}

// 读取单个对端的可选配置，直接写入本轮候选项。
int ClusterWatcher::resolve_peer_site_config_keys(int64_t pool_id,
                                                  const std::string& pool_name,
                                                  PeerSpec* peer) {
  dout(10) << "retrieving config-key: pool_id=" << pool_id << ", "
           << "pool_name=" << pool_name << ", "
           << "peer_uuid=" << peer->uuid << dendl;

  // 配置键同时包含池编号和站点 UUID，隔离不同池的覆盖值。
  std::string cmd =
    "{"
      "\"prefix\": \"config-key get\", "
      "\"key\": \"" RBD_MIRROR_PEER_CONFIG_KEY_PREFIX + stringify(pool_id) +
        "/" + peer->uuid + "\""
    "}";

  bufferlist out_bl;
  // 向本地监视器读取配置内容，返回缓冲区承载 JSON。
  int r = m_cluster->mon_command(std::move(cmd), {}, &out_bl, nullptr);
  // 缺键或空输出直接沿用原值，空输出判断先于其他负返回码。
  if (r == -ENOENT || out_bl.length() == 0) {
    return 0;
  } else if (r < 0) {
    // 其余命令失败记录警告并让调用者停止查询后续站点。
    derr << "error reading mirroring peer config for pool " << pool_name << ": "
         << cpp_strerror(r) << dendl;
    m_service_pools[pool_id] = m_service_daemon->add_or_update_callout(
      pool_id, m_service_pools[pool_id],
      service_daemon::CALLOUT_LEVEL_WARNING,
      "mirroring peer config-key query failed");
    return r;
  }

  bool json_valid = false;
  json_spirit::mValue json_root;
  // 先解析 JSON，再检查根对象和可选字段的类型。
  if(json_spirit::read(out_bl.to_str(), json_root)) {
    try {
      auto& json_obj = json_root.get_obj();
      // 只覆盖显式提供的监视器地址。
      if (json_obj.count("mon_host")) {
        peer->mon_host = json_obj["mon_host"].get_str();
      }
      // 密钥独立可选，字段缺失时保留原值。
      if (json_obj.count("key")) {
        peer->key = json_obj["key"].get_str();
      }
      json_valid = true;
    } catch (std::runtime_error&) {
      // 类型异常保留失败标志，前面已写入的字段不会回滚。
    }
  }

  // 解析失败记录告警，但返回成功以继续解析其他站点。
  if (!json_valid) {
    derr << "error parsing mirroring peer config for pool " << pool_name << ", "
         << "peer " << peer->uuid << dendl;
    m_service_pools[pool_id] = m_service_daemon->add_or_update_callout(
      pool_id, m_service_pools[pool_id],
      service_daemon::CALLOUT_LEVEL_WARNING,
      "mirroring peer config-key decode failed");
  }

  return 0;
}

} // namespace mirror
} // namespace rbd
