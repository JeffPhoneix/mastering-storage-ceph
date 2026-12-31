// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "include/rados/librados.hpp"
#include "common/errno.h"
#include "impl.h"
#include "store.h"

namespace rgw::rados {

// 接管工厂已连接的配置客户端及其根池信息。
RadosConfigStore::RadosConfigStore(std::unique_ptr<ConfigImpl> impl)
  // 转移唯一所有权，后续派生的写入器只借用该实现。
  : impl(std::move(impl))
{
}

// 在实现类型完整的位置析构，随存储实例释放实现及客户端。
RadosConfigStore::~RadosConfigStore() = default;


// 为选择了 RADOS 配置后端的网关构造可用的配置存储。
auto create_config_store(const DoutPrefixProvider* dpp)
    -> std::unique_ptr<RadosConfigStore>
{
  // 先从当前进程配置确定各根池，连接成功前由局部指针负责释放。
  auto impl = std::make_unique<ConfigImpl>(dpp->get_cct()->_conf);

  // initialize a Rados client
  // 复用网关的 Ceph 上下文初始化配置存储自己的客户端。
  int r = impl->rados.init_with_context(dpp->get_cct());
  // 初始化失败就终止，不能继续用未就绪的客户端连接集群。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "Rados client initialization failed with "
        << cpp_strerror(-r) << dendl;
    // 工厂以空指针报告失败，具体原因留在上面的日志中。
    return nullptr;
  }
  // Use a distinct admin socket command name for the config store client,
  // so it doesn't conflict with the main RGWRados objecter_requests command.
  impl->rados.set_objecter_admin_socket_name("ConfigStore");

  // 建立集群连接，具体配置池在后续访问时才打开。
  r = impl->rados.connect();
  // 连接失败时放弃已初始化的客户端，避免交出半初始化实例。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "Rados client connection failed with "
        << cpp_strerror(-r) << dendl;
    // 局部实现随返回自动释放，网关初始化路径会检查空指针。
    return nullptr;
  }

  // 连接成功后才转交所有权，调用方可开始加载站点配置。
  return std::make_unique<RadosConfigStore>(std::move(impl));
}

} // namespace rgw::rados
