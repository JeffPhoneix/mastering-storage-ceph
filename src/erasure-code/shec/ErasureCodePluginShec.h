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

#ifndef CEPH_ERASURE_CODE_PLUGIN_SHEC_H
#define CEPH_ERASURE_CODE_PLUGIN_SHEC_H

#include "ErasureCodeShecTableCache.h"
#include "erasure-code/ErasureCodePlugin.h"

// 注册表按插件名找到此工厂，同一插件可为不同池配置创建独立编解码器。
class ErasureCodePluginShec : public ceph::ErasureCodePlugin {
public:
  // 插件持有共享矩阵缓存，实例只借用它，销毁实例时仍可保留计算结果。
  ErasureCodeShecTableCache tcache;

  // 按配置选择校验分组方式，初始化成功才向调用者交付接口引用。
  int factory(const std::string &directory,
	      ceph::ErasureCodeProfile &profile,
	      ceph::ErasureCodeInterfaceRef *erasure_code,
	      std::ostream *ss) override;
};

#endif
