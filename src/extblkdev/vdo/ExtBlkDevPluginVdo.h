// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 * Based on the file src/erasure-code/clay/ErasureCodePluginClay.h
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

#ifndef CEPH_EXT_BLK_DEV_PLUGIN_VDO_H
#define CEPH_EXT_BLK_DEV_PLUGIN_VDO_H

#include "ExtBlkDevVdo.h"

// 注册表保存一个 VDO 工厂，探测时再为各逻辑设备创建独立的统计接口。
class ExtBlkDevPluginVdo : public ceph::ExtBlkDevPlugin {
public:
  // 通过插件基类保留加载方的上下文，供后续创建设备实例使用。
  explicit ExtBlkDevPluginVdo(CephContext *cct) : ExtBlkDevPlugin(cct) {}
  // 调用方可沿用传入的能力集，VDO 不追加任何能力位。
  int get_required_cap_set(cap_t caps) override;
  // 仅在能打开对应卷的统计目录时替换输出引用，失败时允许继续尝试其他插件。
  int factory(const std::string& logdevname,
	      ceph::ExtBlkDevInterfaceRef& ext_blk_dev) override;
};

#endif
