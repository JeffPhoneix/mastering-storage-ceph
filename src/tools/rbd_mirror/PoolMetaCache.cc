// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/debug.h"
#include "common/dout.h"
#include "tools/rbd_mirror/PoolMetaCache.h"
#include <shared_mutex>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::PoolMetaCache: " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {

// 为创建克隆镜像的请求查找本地父池身份。
int PoolMetaCache::get_local_pool_meta(
    int64_t pool_id,
    LocalPoolMeta* local_pool_meta) const {
  dout(15) << "pool_id=" << pool_id << dendl;

  // 共享锁覆盖查找和复制，防止池退出时擦除迭代器所指记录。
  std::shared_lock locker{m_lock};
  auto it = m_local_pool_metas.find(pool_id);
  // 池尚未登记或已撤销时保留调用方原有输出。
  if (it == m_local_pool_metas.end()) {
    return -ENOENT;
  }

  // 带出值副本，解锁后无需继续引用缓存。
  *local_pool_meta = it->second;
  return 0;
}

// 发布本地池刚读出的镜像 UUID。
void PoolMetaCache::set_local_pool_meta(
    int64_t pool_id,
    const LocalPoolMeta& local_pool_meta) {
  dout(15) << "pool_id=" << pool_id << ", "
           << "local_pool_meta=" << local_pool_meta << dendl;

  // 独占锁内按池编号插入或覆盖，读者只能复制完整记录。
  std::unique_lock locker(m_lock);
  m_local_pool_metas[pool_id] = local_pool_meta;
}

// 池停止时撤销后续查询可见的本地身份。
void PoolMetaCache::remove_local_pool_meta(int64_t pool_id) {
  dout(15) << "pool_id=" << pool_id << dendl;

  // 与并发查找互斥，键已不存在时无需另行清理。
  std::unique_lock locker(m_lock);
  m_local_pool_metas.erase(pool_id);
}

// 为快照回放提供远端池及对等端的身份副本。
int PoolMetaCache::get_remote_pool_meta(
    const std::string& fsid, int64_t pool_id,
    RemotePoolMeta* remote_pool_meta) const {
  dout(15) << "fsid=" << fsid << ", pool_id=" << pool_id << dendl;

  // 在同一读锁下匹配集群和池，直至完成复制。
  std::shared_lock locker{m_lock};
  auto it = m_remote_pool_metas.find({fsid, pool_id});
  // 未命中时不能借用其他集群的同号池。
  if (it == m_remote_pool_metas.end()) {
    return -ENOENT;
  }

  // 一次复制两个身份字段，避免跨次读取拼出不同版本。
  *remote_pool_meta = it->second;
  return 0;
}

// 将一次远端轮询得到的身份写入对应集群的池条目。
void PoolMetaCache::set_remote_pool_meta(
    const std::string& fsid, int64_t pool_id,
    const RemotePoolMeta& remote_pool_meta) {
  dout(15) << "fsid=" << fsid << ", pool_id=" << pool_id
           << ", remote_pool_meta=" << remote_pool_meta << dendl;

  // 独占更新整个结构，与读取副本和撤销操作互斥。
  std::unique_lock locker(m_lock);
  m_remote_pool_metas[{fsid, pool_id}] = remote_pool_meta;
}

// 远端轮询停止后移除这对集群和池的记录。
void PoolMetaCache::remove_remote_pool_meta(
    const std::string& fsid, int64_t pool_id) {
  dout(15) << "fsid=" << fsid << ", pool_id=" << pool_id << dendl;

  // 独占擦除复合键，不影响其他集群的同号池。
  std::unique_lock locker(m_lock);
  m_remote_pool_metas.erase({fsid, pool_id});
}

} // namespace mirror
} // namespace rbd
