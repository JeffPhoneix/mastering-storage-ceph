// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 *
 */

#include <random>
#include <sstream>
#include <iterator>
#include <algorithm>

#include "CompressionPlugin.h"
#include "Compressor.h"
#include "include/random.h"
#include "common/ceph_context.h"
#include "common/debug.h"
#include "common/dout.h"

namespace TOPNSPC {

// 将压缩头或配置中的算法编号反查为插件名。
const char* Compressor::get_comp_alg_name(int a) {

  // 按编号匹配表项，避免把可选算法留下的空号当作数组下标。
  auto p = std::find_if(std::cbegin(compression_algorithms), std::cend(compression_algorithms),
		   [a](const auto& kv) { return kv.second == a; });

  // 未编入的编号也会走到这里，问号只表示查表失败。
  if (std::cend(compression_algorithms) == p)
   return "???"; // It would be nice to revise this...

  // 返回静态表中的字符串，无需调用者释放。
  return p->first;
}

// 将配置名称解析为算法编号，保留显式关闭和无法识别的区别。
std::optional<Compressor::CompressionAlgorithm>
Compressor::get_comp_alg_type(std::string_view s) {

  // 按完整字符串精确匹配，不折叠大小写。
  auto p = std::find_if(std::cbegin(compression_algorithms), std::cend(compression_algorithms),
		   [&s](const auto& kv) { return kv.first == s; });
  // 未知名称返回空值，让调用者决定如何处理配置。
  if (std::cend(compression_algorithms) == p)
    return {};

  // 匹配到 none 时仍返回含有零号算法的有效值。
  return p->second;
}

// 将策略编号转换为配置使用的名称。
const char *Compressor::get_comp_mode_name(int m) {
  switch (m) {
    // 模式描述何时尝试压缩，与实际选用的算法分开映射。
    case COMP_NONE: return "none";
    case COMP_PASSIVE: return "passive";
    case COMP_AGGRESSIVE: return "aggressive";
    case COMP_FORCE: return "force";
    // 未知策略不显示成主动关闭压缩。
    default: return "???";
  }
}
// 解析 BlueStore 用来结合对象分配提示选择压缩时机的策略。
std::optional<Compressor::CompressionMode>
Compressor::get_comp_mode_type(std::string_view s) {
  // 强制模式跳过提示筛选，写入端仍要检查实际节省的空间。
  if (s == "force")
    return COMP_FORCE;
  // 积极模式只在没有不可压缩提示时尝试。
  if (s == "aggressive")
    return COMP_AGGRESSIVE;
  // 被动模式要求对象明确提示可压缩。
  if (s == "passive")
    return COMP_PASSIVE;
  // 显式关闭是有效配置。
  if (s == "none")
    return COMP_NONE;
  // 其余拼写留给配置调用方判错。
  return {};
}

// 按名称查找压缩插件并取得共享实例。
CompressorRef Compressor::create(CephContext *cct, const std::string &type)
{
  // support "random" for teuthology testing
  if (type == "random") {
    int alg = ceph::util::generate_random_number(0, COMP_ALG_LAST - 1);
    if (alg == COMP_ALG_NONE) {
      return nullptr;
    }
    return create(cct, alg);
  }

  // 先置空输出引用，工厂没有填入实例时调用方可据此识别失败。
  CompressorRef cs_impl = NULL;
  // 给插件提供独立的说明流，函数本身只记录错误码。
  std::stringstream ss;
  // 通过当前上下文的注册表复用已加载的插件。
  auto reg = cct->get_plugin_registry();
  // 注册表在锁内查找并按需加载，返回后再检查插件是否实现压缩接口。
  auto factory = dynamic_cast<ceph::CompressionPlugin*>(reg->get_with_load("compressor", type));
  // 加载失败或类型不符都无法调用工厂。
  if (factory == NULL) {
    lderr(cct) << __func__ << " cannot load compressor of type " << type << dendl;
    return NULL;
  }
  // 此时注册表锁已释放，实例是否复用由具体工厂决定。
  int err = factory->factory(&cs_impl, &ss);
  // 非零错误码只触发日志，不会清空工厂已经写入的引用。
  if (err)
    lderr(cct) << __func__ << " factory return error " << err << dendl;
  // 调用方实际收到的是输出引用，不能从中取得工厂错误码。
  return cs_impl;
}

// 将算法编号转换为名称后共用插件加载路径。
CompressorRef Compressor::create(CephContext *cct, int alg)
{
  // 先排除负数和上界以外的值，范围内仍可能缺少可选算法。
  if (alg < 0 || alg >= COMP_ALG_LAST) {
    lderr(cct) << __func__ << " invalid algorithm value:" << alg << dendl;
    return CompressorRef();
  }
  // 零号在这里也会转成名称，BlueStore 建表时自行跳过它。
  std::string type_name = get_comp_alg_name(alg);
  // 查表后仍需成功加载对应插件才能得到实例。
  return create(cct, type_name);
}

} // namespace TOPNSPC
