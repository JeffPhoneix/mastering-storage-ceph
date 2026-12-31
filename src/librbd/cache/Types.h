// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_TYPES_H
#define CEPH_LIBRBD_CACHE_TYPES_H

#include <list>
#include <string>

class Context;

namespace librbd {
namespace cache {

// 区分持久化缓存后端，枚举值本身不表示缓存已经启用。
enum ImageCacheType {
  // 缓存状态中的 rwl 模式映射到此值。
  IMAGE_CACHE_TYPE_RWL = 1,
  // SSD 模式用固态存储承载写日志。
  IMAGE_CACHE_TYPE_SSD,
  // 无法归入已知后端时保留独立标记。
  IMAGE_CACHE_TYPE_UNKNOWN
};

// 一组等待同一阶段结束的回调，由持有列表的一方逐个完成。
typedef std::list<Context *> Contexts;

// 镜像元数据中记录持久化缓存状态的键，供打开和清理路径共用。
const std::string PERSISTENT_CACHE_STATE = ".rbd_persistent_cache_state";

} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_TYPES_H
