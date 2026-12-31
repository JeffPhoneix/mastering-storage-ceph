// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRADOS_C_H
#define LIBRADOS_C_H

#include "include/types.h"
#include "include/rados/librados.h"

// 隔离基础版本的池统计布局，避免与公开头文件中的新版结构重名。
namespace __librados_base {

// 旧版调用方只为以下字段分配空间，兼容入口从新版统计中逐项复制。
struct rados_pool_stat_t {
  // 分池统计取数据和 OMAP 的分配量，旧口径用 PG 汇总值估算。
  uint64_t num_bytes;
  // 将同一口径的 num_bytes 向上取整到 KiB。
  uint64_t num_kb;
  // 池统计汇总的对象数量。
  uint64_t num_objects;
  // 快照保留的对象克隆数量。
  uint64_t num_object_clones;
  // 对象副本计数，与逻辑对象数分开统计。
  uint64_t num_object_copies;
  // 主副本上缺失的对象数量。
  uint64_t num_objects_missing_on_primary;
  // 尚未找到可用于恢复的数据来源的对象数量。
  uint64_t num_objects_unfound;
  // 兼容入口将降级和位置不符两项计数相加，可能存在重叠。
  uint64_t num_objects_degraded;
  // 累计读取操作次数。
  uint64_t num_rd;
  // 累计读取数据量，单位为 KiB。
  uint64_t num_rd_kb;
  // 累计写入操作次数。
  uint64_t num_wr;
  // 累计写入数据量，单位为 KiB。
  uint64_t num_wr_kb;
};

} // namespace __librados_base

#endif // LIBRADOS_C_H
