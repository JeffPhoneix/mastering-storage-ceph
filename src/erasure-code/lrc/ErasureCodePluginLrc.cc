// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

#include "ceph_ver.h"
#include "common/debug.h"
#include "ErasureCodePluginLrc.h"
#include "ErasureCodeLrc.h"

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

// 注册表在调用工厂前已释放查找锁，初始化各层时可以再次进入注册表。
int ErasureCodePluginLrc::factory(const std::string &directory,
				  ceph::ErasureCodeProfile &profile,
				  ceph::ErasureCodeInterfaceRef *erasure_code,
				  std::ostream *ss) {
    ErasureCodeLrc *interface;
    // 把加载目录留给各层查找自己的编码插件。
    interface = new ErasureCodeLrc(directory);
    // 初始化会补全配置并创建子插件，完成前不向调用者发布接口。
    int r = interface->init(profile, ss);
    // 任一阶段失败都销毁实例，已建层持有的接口引用也随之释放。
    if (r) {
      delete interface;
      return r;
    }
    // 由接口引用接管实例，注册表随后还会核对返回的配置。
    *erasure_code = ceph::ErasureCodeInterfaceRef(interface);
    return 0;
};

// 动态加载器用此版本串核对插件与宿主的构建版本。
const char *__erasure_code_version() { return CEPH_GIT_NICE_VER; }

// 加载器持有注册表锁调用此入口，注册的是工厂，具体配置留到创建实例时读取。
int __erasure_code_init(char *plugin_name, char *directory)
{
  // 使用加载器所在进程的同一张插件表。
  auto& instance = ceph::ErasureCodePluginRegistry::instance();
  // 先由局部智能指针持有工厂，以便重名失败时自动回收。
  auto plugin = std::make_unique<ErasureCodePluginLrc>();
  // 按加载器提供的名字登记，注册表在锁内检查重名并插入。
  int r = instance.add(plugin_name, plugin.get());
  // 仅登记成功才把工厂的释放责任交给注册表。
  if (r == 0) {
    plugin.release();
  }
  return r;
}
