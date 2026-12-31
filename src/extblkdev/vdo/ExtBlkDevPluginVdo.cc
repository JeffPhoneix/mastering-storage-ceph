// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 * Based on the file src/erasure-code/clay/ErasureCodePluginClay.cc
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
#include "ExtBlkDevPluginVdo.h"
#include "common/ceph_context.h"


// This plugin does not require any capabilities to be set
// 预加载方已清空本轮能力集，直接返回成功即可让它按空集汇总。
int ExtBlkDevPluginVdo::get_required_cap_set(cap_t caps)
{
  return 0;
}


// detect_device 持注册表锁逐个调用工厂，首个返回零的插件接管该设备的统计查询。
int ExtBlkDevPluginVdo::factory(const std::string& logdevname,
				ceph::ExtBlkDevInterfaceRef& ext_blk_dev)
{
  // 卷名和目录描述符属于本次探测的设备，不能放在共用的插件对象上。
  auto vdo = new ExtBlkDevVdo(cct);
  // 从内核给出的顶层设备名开始寻找可读的 VDO 统计目录。
  int r = vdo->init(logdevname);
  // 探测失败时对象仍归工厂所有，销毁后将错误交回插件遍历方。
  if (r != 0) {
    delete vdo;
    return r;
  }
  // 成功后由 KernelDevice 的共享引用维持实例及目录描述符的生命周期。
  ext_blk_dev.reset(vdo);
  return 0;
};

// 加载器在调用初始化入口前用此字符串核对插件与当前 Ceph 的版本。
const char *__ceph_plugin_version() { return CEPH_GIT_NICE_VER; }

// 加载器已持有注册表锁，沿用它传入的类型和名称注册工厂，供加载后按原键查找。
int __ceph_plugin_init(CephContext *cct,
		       const std::string& type,
		       const std::string& name)
{
  // 此时只创建工厂，具体设备名要到探测时才由 KernelDevice 提供。
  auto plg = new ExtBlkDevPluginVdo(cct);
  // 空指针分支返回内存不足，普通 new 抛出的异常不会进入此分支。
  if(plg == 0) return -ENOMEM;
  // 配置项 vdo 对应注册键 extblkdev 和 ebd_vdo，添加成功后对象归注册表管理。
  int rc = cct->get_plugin_registry()->add(type, name, plg);
  // 同名注册会返回 -EEXIST，只释放这次未被接收的新工厂。
  if(rc != 0){
    delete plg;
  }
  // 加载器据此决定继续查找工厂还是关闭本次加载的动态库。
  return rc;
}
