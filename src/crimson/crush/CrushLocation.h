// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>
#include <map>
#include <string>
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include <seastar/core/seastar.hh>

namespace crimson::crush {

// OSD 在主分片启动时用此对象收集位置，供创建或移动 CRUSH 条目时组装命令参数。
class CrushLocation {
public:
  // 构造后位置为空，调用方显式等待初始化完成再读取。
  explicit CrushLocation() {
  }

  // 仅从非空配置刷新，格式错误时保留原位置并正常完成。
  seastar::future<> update_from_conf();  ///< refresh from config
  // 按显式位置、外部钩子、默认主机位置的顺序选定一个来源。
  seastar::future<> init_on_startup();
  // 钩子执行失败通过异常通知调用方，等待期间调用方须保持本对象存活。
  seastar::future<> update_from_hook();  ///< call hook, if present

  // 返回当前位置的副本，后续刷新不会改变已取出的条目。
  std::multimap<std::string, std::string> get_location() const;

private:
  // 配置和钩子输出共用同一套解析规则，整批通过才替换位置。
  void _parse(const std::string& s);
  // 键为层级类型，值为桶名，允许同类型多条记录，启动协程在本分片内读写，无内部锁。
  std::multimap<std::string, std::string> loc;
};

// 输出可填入监视器命令 args 数组的带引号条目，方括号由调用方提供。
std::ostream& operator<<(std::ostream& os, const CrushLocation& loc);
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::crush::CrushLocation> : fmt::ostream_formatter {};
#endif
