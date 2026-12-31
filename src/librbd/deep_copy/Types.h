// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_TYPES_H
#define CEPH_LIBRBD_DEEP_COPY_TYPES_H

#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include <boost/optional.hpp>

namespace librbd {
namespace deep_copy {

// 单对象请求按位组合数据来源、写入限制和差异提示。
enum {
  // 需要将继承的父镜像数据写入目标时启用。
  OBJECT_COPY_REQUEST_FLAG_FLATTEN      = 1U << 0,
  // 迁移写入附加快照序列检查，识别其他请求已推进的版本。
  OBJECT_COPY_REQUEST_FLAG_MIGRATION    = 1U << 1,
  // 快速差异确认已有干净数据时可省去源端区间查询。
  OBJECT_COPY_REQUEST_FLAG_EXISTS_CLEAN = 1U << 2,
};

// 保存一组快照编号，映射值中最新的目标版本排在首位。
typedef std::vector<librados::snap_t> SnapIds;
// 以源版本为键，值同时给出对应目标版本及更早的目标快照。
typedef std::map<librados::snap_t, SnapIds> SnapMap;

// 未设置表示从头开始，数值零表示对象零已连续完成。
typedef boost::optional<uint64_t> ObjectNumber;

} // namespace deep_copy
} // namespace librbd

#endif // CEPH_LIBRBD_DEEP_COPY_TYPES_H
