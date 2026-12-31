/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 CERN (Switzerland)
 *
 * Author: Andreas-Joachim Peters <Andreas.Joachim.Peters@cern.ch>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */


/**
 * @file   ErasureCodePluginIsa.cc
 *
 * @brief  Erasure Code Plug-in class wrapping the INTEL ISA-L library
 *
 * The factory plug-in class allows to call individual encoding techniques.
 * The INTEL ISA-L library provides two pre-defined encoding matrices
 * (cauchy, reed_sol_van = default).
 */

// -----------------------------------------------------------------------------
#include "ceph_ver.h"
#include "include/buffer.h"
#include "ErasureCodePluginIsa.h"
#include "ErasureCodeIsa.h"
// -----------------------------------------------------------------------------

// 注册表已按目录定位插件，这里只按配置构造编解码器。
int ErasureCodePluginIsa::factory(const std::string &directory,
                                  ceph::ErasureCodeProfile &profile,
                                  ceph::ErasureCodeInterfaceRef *erasure_code,
                                  std::ostream *ss)
{
  ErasureCodeIsa *interface;
    // 仅在缺少技术名时补入默认值，显式给出的空串仍会走拒绝分支。
    profile.try_emplace("technique", "reed_sol_van");
    const auto& technique = profile.at("technique");
    // 构造阶段就要判断单校验能力，此时尚未把配置解析为整数。
    std::string _m = ErasureCodeIsaDefault::DEFAULT_M;
    // 显式指定的校验片数字符串优先于默认值。
    if (auto it = profile.find("m"); it != profile.end()) {
      _m = it->second;
    }
    // 先按请求选择范德蒙矩阵，初始化时还会复核分片数组合。
    if ((technique == "reed_sol_van")) {
      interface = new ErasureCodeIsaDefault(tcache,
                                            technique,
                                            ErasureCodeIsaDefault::kVandermonde,
                                            _m);
    // 显式选择柯西矩阵时沿用同一插件缓存，表按矩阵类型隔离。
    } else if ((technique == "cauchy")) {
      interface = new ErasureCodeIsaDefault(tcache,
                                            technique,
                                            ErasureCodeIsaDefault::kCauchy,
                                            _m);
    } else {
      // 未识别的技术名写入错误流并返回找不到实现，尚未分配实例。
      *ss << "technique=" << technique << " is not a valid coding technique. "
        << " Choose one of the following: "
        << "reed_sol_van,"
        << "cauchy" << std::endl;
      return -ENOENT;
    }

    // 先解析参数并准备共享表，再完成基类的配置初始化。
    int r = interface->init(profile, ss);
    // 初始化失败时实例仍归工厂所有，删除它并原样上报错误。
    if (r) {
      delete interface;
      return r;
    }
    // 从这里起由接口智能指针管理实例，缓存仍归插件所有。
    *erasure_code = ceph::ErasureCodeInterfaceRef(interface);
    return 0;
}

// -----------------------------------------------------------------------------

// 动态加载器用此版本串与当前进程的编译版本比对。
const char *__erasure_code_version()
{
  return CEPH_GIT_NICE_VER;
}

// -----------------------------------------------------------------------------

// 动态加载入口按加载器传入的名字注册一个带独立缓存的工厂。
int __erasure_code_init(char *plugin_name, char *directory)
{
  // 使用随后按插件名查找工厂的同一注册表。
  auto& instance = ceph::ErasureCodePluginRegistry::instance();
  // 注册结果确定前由局部智能指针托管工厂。
  auto plugin = std::make_unique<ErasureCodePluginIsa>();
  // 注册表接收裸指针，只有添加成功后才接管对象。
  int r = instance.add(plugin_name, plugin.get());
  if (r == 0) {
    // 放弃局部所有权，失败路径则在离开函数时自动销毁工厂。
    plugin.release();
  }
  return r;
}

// 启用 Crimson 时另登记内建构造函数，按名称 isa 创建工厂。
#ifdef WITH_CRIMSON
[[maybe_unused]] static int _isa_builtin =
  ceph::ErasureCodePluginRegistry::register_builtin(
    "isa", []{ return new ErasureCodePluginIsa(); });
#endif
