// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_POOL_META_CACHE_H
#define CEPH_RBD_MIRROR_POOL_META_CACHE_H

#include "include/int_types.h"
#include "common/ceph_mutex.h"
#include "tools/rbd_mirror/Types.h"
#include <map>

namespace rbd {
namespace mirror {

// 按池保存镜像身份，供跨池克隆和快照回放查询。
class PoolMetaCache {
public:
  // 借用守护进程上下文，池身份由各池完成首次轮询后填入。
  PoolMetaCache(CephContext* cct)
    : m_cct(cct) {
  }
  // 禁止复制缓存，避免读者继续使用已经撤销的池身份。
  PoolMetaCache(const PoolMetaCache&) = delete;
  // 共享锁和两张表始终归同一缓存对象所有。
  PoolMetaCache& operator=(const PoolMetaCache&) = delete;

  // 命中时向调用者复制本地池身份，未命中返回负的 ENOENT。
  int get_local_pool_meta(int64_t pool_id,
                          LocalPoolMeta* local_pool_meta) const;
  // 按本地池编号发布或替换镜像 UUID。
  void set_local_pool_meta(int64_t pool_id,
                           const LocalPoolMeta& local_pool_meta);
  // 撤销本地条目，已取出的副本仍由读者持有。
  void remove_local_pool_meta(int64_t pool_id);

  // 查询远端时须同时提供集群 FSID 和该集群内的池编号。
  int get_remote_pool_meta(const std::string& fsid, int64_t pool_id,
                           RemotePoolMeta* remote_pool_meta) const;
  // 将远端镜像 UUID 与对等端 UUID 作为一条记录更新。
  void set_remote_pool_meta(const std::string& fsid, int64_t pool_id,
                            const RemotePoolMeta& remote_pool_meta);
  // 仅移除指定远端集群中的对应池。
  void remove_remote_pool_meta(const std::string& fsid, int64_t pool_id);

private:
  // 保存构造时传入的上下文指针，缓存不持有其所有权。
  CephContext* m_cct;

  // 两张表共用读写锁，允许并行取副本，写入与删除独占。
  mutable ceph::shared_mutex m_lock =
    ceph::make_shared_mutex("rbd::mirror::PoolMetaCache::m_lock");
  // 本地只有一个集群，池编号即可定位其镜像 UUID。
  std::map<int64_t, LocalPoolMeta> m_local_pool_metas;
  // 不同远端可复用池编号，以集群和池的组合区分。
  std::map<std::pair<std::string, int64_t>, RemotePoolMeta> m_remote_pool_metas;
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_POOL_META_CACHE_H
