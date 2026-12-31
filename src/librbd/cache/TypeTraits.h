// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_TYPE_TRAITS_H
#define CEPH_LIBRBD_CACHE_TYPE_TRAITS_H

namespace ceph {
namespace immutable_obj_cache {

class CacheClient;

} // namespace immutable_obj_cache
} // namespace ceph

namespace librbd {
namespace cache {

// 父镜像缓存按镜像上下文类型选择与本地守护进程通信的客户端。
template <typename ImageCtxT>
struct TypeTraits {
  // 默认使用不可变对象缓存的连接与查询接口。
  typedef ceph::immutable_obj_cache::CacheClient CacheClient;    
};

} // namespace librbd
} // namespace cache

#endif
