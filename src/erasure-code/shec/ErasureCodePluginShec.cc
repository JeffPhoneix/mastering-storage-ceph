// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 FUJITSU LIMITED
 * Copyright (C) 2013,2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Takanori Nakao <nakao.takanori@jp.fujitsu.com>
 * Author: Takeshi Miyamae <miyamae.takeshi@jp.fujitsu.com>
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
#include "ErasureCodePluginShec.h"
#include "ErasureCodeShecTableCache.h"
#include "ErasureCodeShec.h"
#include "jerasure_init.h"

#define dout_context g_ceph_context

#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

static std::ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodePluginShec: ";
}

// 注册表已按插件名完成加载，工厂只负责本次配置，无需再从目录加载算法。
int ErasureCodePluginShec::factory(const std::string &directory,
				   ceph::ErasureCodeProfile &profile,
				   ceph::ErasureCodeInterfaceRef *erasure_code,
				   std::ostream *ss) {
    ErasureCodeShec *interface;

    // 仅在键缺失时把默认值写回配置，显式空串仍会进入非法值分支。
    if (profile.find("technique") == profile.end())
      profile["technique"] = "multiple";
    std::string t = profile.find("technique")->second;

    // 单组模式直接用全部校验行构造一组环形覆盖区间。
    if (t == "single"){
      interface = new ErasureCodeShecReedSolomonVandermonde(tcache, ErasureCodeShec::SINGLE);
    // 多组模式允许搜索两组划分，两种模式共用同一个范德蒙矩阵实现。
    } else if (t == "multiple"){
      interface = new ErasureCodeShecReedSolomonVandermonde(tcache, ErasureCodeShec::MULTIPLE);
    } else {
      // 未识别的分组方式在分配实例前结束，并把可选值写入调用方的错误流。
      *ss << "technique=" << t << " is not a valid coding technique. "
	  << "Choose one of the following: "
	  << "single, multiple ";
      return -ENOENT;
    }
    // 先解析分片参数并准备共享矩阵，再初始化基类的通用配置。
    int r = interface->init(profile, ss);
    // 任一步失败都由工厂回收尚未交付的实例，原样返回错误码。
    if (r) {
      delete interface;
      return r;
    }
    // 从这里起由接口引用管理实例寿命，缓存仍归插件所有。
    *erasure_code = ceph::ErasureCodeInterfaceRef(interface);

    dout(10) << "ErasureCodePluginShec: factory() completed" << dendl;

    return 0;
}

// 动态加载器用构建版本检查插件与当前进程是否匹配。
const char *__erasure_code_version() { return CEPH_GIT_NICE_VER; }

// 加载器传入注册名，初始化有限域运算后才允许注册表对外提供工厂。
int __erasure_code_init(char *plugin_name, char *directory = (char *)"")
{
  // 与后续按名称查找工厂的调用者使用同一个注册表。
  auto& instance = ceph::ErasureCodePluginRegistry::instance();
  // 三个数是支持的有限域字宽，单位为位。
  int w[] = { 8, 16, 32 };
  // 一次初始化全部支持的字宽，具体实例稍后才解析自己的配置。
  int r = jerasure_init(3, w);
  // 对初始化函数返回的非零值再次取反，注册表中不会留下本次插件。
  if (r) {
    return -r;
  }
  // 注册前由局部智能指针托管，重名等失败路径自动销毁插件及其缓存。
  auto plugin = std::make_unique<ErasureCodePluginShec>();
  // 注册表接收裸指针，只有添加成功才能交出所有权。
  r = instance.add(plugin_name, plugin.get());
  if (r == 0) {
    // 放弃局部所有权，避免函数返回时释放已登记的工厂。
    plugin.release();
  }
  return r;
}
