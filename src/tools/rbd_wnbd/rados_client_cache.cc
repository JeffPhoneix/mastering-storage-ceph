/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Cloudbase Solutions
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "rados_client_cache.h"

#include "common/errno.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd-wnbd: "

// 仅在没有可复用连接时创建客户端，失败细节留在对应阶段的日志里。
std::shared_ptr<librados::Rados> RadosClientCache::init_client(
  std::string& entity_name, std::string& cluster_name)
{
  // 先由局部强引用托管客户端，提前返回时随作用域释放。
  auto rados = std::make_shared<librados::Rados>();

  // 用映射解析出的实体和集群初始化独立的 RADOS 配置上下文。
  int r = rados->init2(entity_name.c_str(), cluster_name.c_str(), 0);
  // 初始化失败时还不能读取集群配置。
  if (r < 0) {
    derr << "couldn't initialize rados: " << cpp_strerror(r)
         << dendl;
    return std::shared_ptr<librados::Rados>();
  }

  // 传空路径让客户端自行查找配置文件，缓存键中没有配置文件路径。
  r = rados->conf_read_file(nullptr);
  // 读取配置失败即返回空指针，跳过连接。
  if (r < 0) {
    derr << "couldn't read conf file: " << cpp_strerror(r)
         << dendl;
    return std::shared_ptr<librados::Rados>();
  }

  // 在交给映射创建池上下文之前先完成集群连接。
  r = rados->connect();
  // 连接失败不向调用方暴露半初始化的客户端。
  if (r < 0) {
    derr << "couldn't establish rados connection: "
         << cpp_strerror(r) << dendl;
    return std::shared_ptr<librados::Rados>();
  } else {
    dout(1) << "successfully initialized rados connection" << dendl;
  }

  // 调用方接过强引用，缓存只登记弱引用。
  return rados;
}

// 每次申请先回收旧条目，再决定复用还是建立连接。
std::shared_ptr<librados::Rados> RadosClientCache::get_client(
  std::string& entity_name, std::string& cluster_name)
{
  // 持锁跨过建连和插入，避免并发未命中时重复创建，也会阻塞其他键的查询。
  std::unique_lock l{cache_lock};

  // 顺便清理此次查询以外已无人持有的客户端。
  remove_expired();

  // 池、命名空间和镜像由映射单独选择，不参与连接匹配。
  std::string key = entity_name + "@" + cluster_name;
  auto cached_client_weak = cache.find(key);
  // 命中键只能证明有记录，映射可在清理之后释放最后一个强引用。
  if (cached_client_weak != cache.end()) {
    // 原子提升成功后，即使原映射退出也能把连接交给新映射。
    if (auto cached_client = cached_client_weak->second.lock()) {
      dout(1) << "reusing cached rados client: " << key << dendl;
      return cached_client;
    } else {
      dout(5) << "cleaning up expired rados ref: "
              << cached_client_weak->first << dendl;
      // 提升失败时先腾出键，否则下面的插入无法替换旧值。
      cache.erase(cached_client_weak);
    }
  }

  dout(1) << "creating new rados client: " << key << dendl;
  // 未命中和提升失败都在本次调用中重新建连。
  auto client = init_client(entity_name, cluster_name);
  // 初始化失败也会插入空弱引用，下次查询会清掉它并允许重试。
  cache.insert(std::pair{key, client});
  return client;
}

// 在查表方的锁内遍历，删除弱引用不会主动断开仍被使用的客户端。
void RadosClientCache::remove_expired()
{
  auto i = cache.begin();
  // 每轮检查一个身份与集群组合。
  while (i != cache.end()) {
    // 仅删除已经没有强引用的记录。
    if (i->second.expired()) {
      dout(5) << "removing expired rados ref: "
              << i->first << dendl;
      // 删除后直接接着检查返回的后继，避免再递增跳过一项。
      i = cache.erase(i);
      continue;
    }
    // 保留仍可复用的条目并前进。
    i++;
  }
}
