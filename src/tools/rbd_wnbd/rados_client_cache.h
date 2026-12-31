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

#pragma once

#include "common/debug.h"
#include "common/dout.h"

#include "global/global_init.h"

#include "include/rados/librados.hpp"

// In order to re-use OSD connections, we're caching one rados client
// per cluster.
// 同进程映射按客户端身份和集群共享连接，镜像数据由各自的 librbd 路径处理。
class RadosClientCache
{
private:
  // 键为实体名加 @ 加集群名，弱引用允许最后一个映射释放客户端。
  std::map<std::string, std::weak_ptr<librados::Rados>> cache;
  // 查表、清理和新建连接共用一把锁，映射释放强引用无需取锁。
  ceph::mutex cache_lock = ceph::make_mutex("RadosClientCache::MapLock");

  // Remove deleted objects from the map.
  // 调用方持锁时清掉所有已无法取得强引用的条目。
  void remove_expired();

  // 按身份初始化并连接集群，任一步失败均返回空指针。
  std::shared_ptr<librados::Rados> init_client(
    std::string& entity_name, std::string& cluster_name);

public:
  // 调用方须保留返回的强引用才能让后续映射复用该客户端。
  std::shared_ptr<librados::Rados> get_client(
    std::string& entity_name, std::string& cluster_name);
};
