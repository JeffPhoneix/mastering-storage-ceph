// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Indian Institute of Science <office.ece@iisc.ac.in>
 *
 * Author: Myna Vajha <mynaramana@gmail.com>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#include "ceph_ver.h"
#include "ErasureCodePluginClay.h"
#include "ErasureCodeClay.h"

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

// 注册表在调用工厂前已释放查找锁，允许初始化期间再次查找标量码。
int ErasureCodePluginClay::factory(const std::string &directory,
				   ceph::ErasureCodeProfile &profile,
				   ceph::ErasureCodeInterfaceRef *erasure_code,
				   std::ostream *ss) {
  // 先由局部智能指针持有实例，使任一步失败都能释放已创建的子码。
  auto interface = std::make_unique<ErasureCodeClay>(directory);
  // 配置解析或任一子插件初始化失败时，直接向注册表返回错误码。
  if (int r = interface->init(profile, ss); r) {
    return r;
  }
  // 两个子码均可用后才将实例所有权交给调用方的接口引用。
  erasure_code->reset(interface.release());
  return 0;
};

// 动态加载器用此版本串核对插件与当前 Ceph 是否匹配。
const char *__erasure_code_version() { return CEPH_GIT_NICE_VER; }

// 动态加载阶段只注册工厂，具体配置留给后续实例化。
int __erasure_code_init(char *plugin_name, char *directory)
{
  // 加载器已持有注册表锁，查重和插入在同一临界区内完成。
  auto& instance = ceph::ErasureCodePluginRegistry::instance();
  auto plugin = std::make_unique<ErasureCodePluginClay>();
  // 按加载器传入的名称注册，重名时返回负的 EEXIST。
  int r = instance.add(plugin_name, plugin.get());
  // 仅注册成功才让注册表接管工厂，失败时局部指针自动销毁它。
  if (r == 0) {
    plugin.release();
  }
  return r;
}
