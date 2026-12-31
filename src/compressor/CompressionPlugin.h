// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2015 Mirantis, Inc.
 *
 * Author: Alyona Kiseleva <akiselyova@mirantis.com>
 *
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#ifndef COMPRESSION_PLUGIN_H
#define COMPRESSION_PLUGIN_H

#include <iosfwd>
#include <iostream>

#include "common/PluginRegistry.h"
#include "include/common_fwd.h"
#include "Compressor.h"

namespace ceph {

  // 注册表按算法名找到插件后，Compressor::create 通过这个接口取得编解码器。
  class CompressionPlugin :  public Plugin {
  public:
    // 插件可保留共享实例，替换缓存时已有调用者仍持有原实例。
    TOPNSPC::CompressorRef compressor;

    // 把上下文交给插件基类，具体工厂从中读取算法配置。
    explicit CompressionPlugin(CephContext *cct)
      : Plugin(cct)
    {}
    
    // 经基类销毁插件时释放它持有的共享引用。
    ~CompressionPlugin() override {}

    // 工厂通过 cs 交回实例，ss 可接收说明，非零返回值表示创建出错。
    virtual int factory(TOPNSPC::CompressorRef *cs,
			std::ostream *ss) = 0;

    // 默认名称标识插件类别，具体算法名由压缩器提供。
    virtual const char* name() {return "CompressionPlugin";}
  };

}

#endif
