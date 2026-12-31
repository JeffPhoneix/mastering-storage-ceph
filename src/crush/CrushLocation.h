// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CRUSH_LOCATION_H
#define CEPH_CRUSH_LOCATION_H

#include <iosfwd>
#include <map>
#include <string>

#include <fmt/core.h> // for FMT_VERSION
#if FMT_VERSION >= 90000
#include <fmt/ostream.h>
#endif

#include "common/ceph_mutex.h"
#include "include/common_fwd.h"

namespace ceph::crush {

// 保存本进程在 CRUSH 层级中的位置，供客户端比较各副本的距离。
class CrushLocation {
public:
  // 构造时立即选取位置来源，初始化错误不会通过构造函数返回。
  explicit CrushLocation(CephContext *c) : cct(c) {
    init_on_startup();
  }

  // 只刷新非空的显式配置，清空配置项会保留当前快照。
  int update_from_conf();  ///< refresh from config
  // 同步等待位置脚本退出，非零返回值表示刷新失败。
  int update_from_hook();  ///< call hook, if present
  // 依次优先采用显式位置、脚本和默认主机路径。
  int init_on_startup();

  // 返回独立副本，调用者可在下一次刷新期间继续使用旧位置。
  std::multimap<std::string,std::string> get_location() const;

private:
  // 两种输入共用解析入口，整批通过后才替换位置。
  int _parse(const std::string& s);
  // 借用所属上下文读取配置和传给脚本的进程身份。
  CephContext *cct;
  // 以层级类型为键保存节点名，同一层级可有多个候选位置。
  std::multimap<std::string,std::string> loc;
  // 互斥保护位置替换与快照复制，常量读接口也需要取锁。
  mutable ceph::mutex lock = ceph::make_mutex("CrushLocation");
};

std::ostream& operator<<(std::ostream& os, const CrushLocation& loc);
}

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<ceph::crush::CrushLocation> : fmt::ostream_formatter {};
#endif

#endif
