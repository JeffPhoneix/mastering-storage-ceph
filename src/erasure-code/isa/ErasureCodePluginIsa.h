// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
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

#ifndef CEPH_ERASURE_CODE_PLUGIN_ISA_H
#define CEPH_ERASURE_CODE_PLUGIN_ISA_H

#include "erasure-code/ErasureCodePlugin.h"
#include "ErasureCodeIsaTableCache.h"

// 注册表按插件名找到此工厂，再由配置中的技术名选择矩阵。
class ErasureCodePluginIsa : public ceph::ErasureCodePlugin {
public:
  // 同一插件创建的各个编解码器借用这份缓存，实例销毁时仍可复用表。
  ErasureCodeIsaTableCache tcache;

  // 成功才交出已初始化的接口，配置会补入默认值并可能改写技术名。
  int factory(const std::string &directory,
	      ceph::ErasureCodeProfile &profile,
	      ceph::ErasureCodeInterfaceRef *erasure_code,
	      std::ostream *ss) override;
};

#endif
