// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 * Based on the file ceph/src/erasure-code/ErasureCodePlugin.h
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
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

#ifndef CEPH_EXT_BLK_DEV_PLUGIN_H
#define CEPH_EXT_BLK_DEV_PLUGIN_H

#include "ExtBlkDevInterface.h"

namespace ceph {

  namespace extblkdev {
    // 按配置加载设备插件，串行重复调用会沿用首次结果，包括失败码。
    int preload(CephContext *cct);
    // 按注册名顺序探测逻辑设备，首个成功的工厂把实例交给调用方。
    int detect_device(CephContext *cct,
			  const std::string &logdevname,
			  ExtBlkDevInterfaceRef& ebd_impl);
    // 清空调用方的设备引用，传入空引用也返回成功。
    int release_device(ExtBlkDevInterfaceRef& ebd_impl);
  }
}

#endif
