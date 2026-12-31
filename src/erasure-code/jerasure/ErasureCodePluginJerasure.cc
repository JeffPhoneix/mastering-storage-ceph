// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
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

#include "ceph_ver.h"
#include "common/debug.h"
#include "ErasureCodeJerasure.h"
#include "ErasureCodePluginJerasure.h"
#include "jerasure_init.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix(_dout)

static std::ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "ErasureCodePluginJerasure: ";
}

// 注册表按插件名找到本工厂后，用配置中的算法名创建独立编码器。
int ErasureCodePluginJerasure::factory(const std::string& directory,
				       ceph::ErasureCodeProfile &profile,
				       ceph::ErasureCodeInterfaceRef *erasure_code,
				       std::ostream *ss) {
    // 初始化成功前由工厂独占实例，插件目录在加载阶段已经使用。
    ErasureCodeJerasure *interface;
    std::string t;
    // 缺少该键时保留空串，读取时不向配置插入占位项。
    if (profile.find("technique") != profile.end())
      t = profile.find("technique")->second;
    // 未指定算法或显式给出空串时都选择范德蒙德矩阵。
    if (t == "reed_sol_van" || t == "") { // Default!
      interface = new ErasureCodeJerasureReedSolomonVandermonde();
    } else if (t == "reed_sol_r6_op") {
      // RAID6 走专用双校验编码，后续解析会限制校验片数。
      interface = new ErasureCodeJerasureReedSolomonRAID6();
    } else if (t == "cauchy_orig") {
      // 原始 Cauchy 系数要与已有条带的编码规则一致。
      interface = new ErasureCodeJerasureCauchyOrig();
    } else if (t == "cauchy_good") {
      // 改良变体使用不同的系数生成器，但共用包调度实现。
      interface = new ErasureCodeJerasureCauchyGood();
    } else if (t == "liberation") {
      // 默认 Liberation 变体要求字宽本身为大于二的素数。
      interface = new ErasureCodeJerasureLiberation();
    } else if (t == "blaum_roth") {
      // BlaumRoth 改查字宽加一后的素性，并兼容旧字宽七。
      interface = new ErasureCodeJerasureBlaumRoth();
    } else if (t == "liber8tion") {
      // 固定八位的变体有独立的参数限制。
      interface = new ErasureCodeJerasureLiber8tion();
    } else {
      // 未知的非空名称无法确定已有数据的布局，拒绝创建并列出可选项。
      *ss << "technique=" << t << " is not a valid coding technique. "
	   << " Choose one of the following: "
	   << "reed_sol_van, reed_sol_r6_op, cauchy_orig, "
	   << "cauchy_good, liberation, blaum_roth, liber8tion";
      return -ENOENT;
    }
    dout(20) << __func__ << ": " << profile << dendl;
    // 注册表已释放查找锁，具体实例在准备矩阵时另行互斥。
    int r = interface->init(profile, ss);
    // 解析或基类初始化失败时销毁实例，配置中已写入的值不会回滚。
    if (r) {
      delete interface;
      return r;
    }
    // 只有成功才把所有权交给输出引用，注册表随后还会比对配置。
    *erasure_code = ceph::ErasureCodeInterfaceRef(interface);
    return 0;
}

// 动态加载器在调用注册入口前用此版本串核对插件与宿主。
const char *__erasure_code_version() { return CEPH_GIT_NICE_VER; }

// 动态加载时先准备常用有限域，再按加载器提供的名字登记工厂。
int __erasure_code_init(char *plugin_name, char *directory)
{
  // 加载器调用本入口时持有注册表锁，覆盖名称查重和插入。
  auto& instance = ceph::ErasureCodePluginRegistry::instance();
  // 数组给出预初始化的四种域字宽，单位为位。
  int w[] = { 4, 8, 16, 32 };
  // 任一字宽初始化失败就终止注册，避免发布尚未准备好的工厂。
  int r = jerasure_init(4, w);
  if (r) {
    // 辅助函数已经取过一次相反数，此处再次取反传给加载器。
    return -r;
  }
  // 先由局部智能指针持有插件，注册失败时自动回收。
  auto plugin = std::make_unique<ErasureCodePluginJerasure>();
  // 注册表按名称查重，已有同名插件时返回重复错误并保留原项。
  r = instance.add(plugin_name, plugin.get());
  if (r == 0) {
    // 插入成功后注册表持有裸指针，解除局部所有权以免离开函数时删除。
    plugin.release();
  }
  return r;
}
