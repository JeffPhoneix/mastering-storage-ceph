// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <tuple>
#include <seastar/core/future.hh>
#include "osd/osd_types.h"
#include "crimson/os/futurized_store.h"

/// PG related metadata
// 启动加载分两次读取元数据，先选地图，再恢复对等状态。
class PGMeta
{
  // 保存该集合所在的后端存储入口。
  crimson::os::BackendStore store;
  // 带分片号的 PG 标识同时确定集合与元数据对象。
  const spg_t pgid;
public:
  // 将后续读取固定到调用方选出的存储和 PG。
  PGMeta(crimson::os::BackendStore store, spg_t pgid);
  // 返回磁盘记录的地图纪元，供加载方查找历史地图。
  seastar::future<epoch_t> get_epoch();
  // 返回合并后的 PG 信息和独立的历史区间集合。
  seastar::future<std::tuple<pg_info_t, PastIntervals>> load();
};
