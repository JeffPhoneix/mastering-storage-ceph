// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <iosfwd>
#include <string>
#include <utility>

// Unique reference to a daemon within a cluster
// 管理端用服务类型和实例名共同索引守护进程，健康告警也沿用这个标识。
struct DaemonKey
{
  // 服务类型划分名字空间，避免不同服务的同名实例相互覆盖。
  std::string type; // service type, like "osd", "mon"
  // 实例名按字符串保存，可包含额外的点号。
  std::string name; // service id / name, like "1", "a"
  // 返回拆分出的键和分隔符是否存在，实例存在性由调用者另查。
  static std::pair<DaemonKey, bool> parse(const std::string& s);
};

// 有序索引先按类型再按实例名比较，两项均按字典序排列。
bool operator<(const DaemonKey& lhs, const DaemonKey& rhs);
// 将来源写成健康告警中使用的 type.name。
std::ostream& operator<<(std::ostream& os, const DaemonKey& key);

namespace ceph {
  // 生成模块按守护进程组织结果时使用的字符串键。
  std::string to_string(const DaemonKey& key);
}

