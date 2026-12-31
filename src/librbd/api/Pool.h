// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_POOL_H
#define CEPH_LIBRBD_API_POOL_H

#include "include/int_types.h"
#include "include/rados/librados_fwd.hpp"
#include "include/rbd/librbd.h"
#include <map>

namespace librbd {

struct ImageCtx;

namespace api {

// 管理块设备池初始化与按需选择的容量统计。
template <typename ImageCtxT = librbd::ImageCtx>
class Pool {
public:
  // 按统计项保存调用者提供的结果地址，取数完成前须保持有效。
  typedef std::map<rbd_pool_stat_option_t, uint64_t*> StatOptions;

  // 启用池应用并准备回收站，是否执行能力校验取决于配置。
  static int init(librados::IoCtx& io_ctx, bool force);

  // 登记统计项，重复登记保留首次传入的地址。
  static int add_stat_option(StatOptions* stat_options,
                             rbd_pool_stat_option_t option,
                             uint64_t* value);

  // 分别汇总普通镜像和回收站镜像，容量按逻辑字节计。
  static int get_stats(librados::IoCtx& io_ctx, StatOptions* stat_options);

};

} // namespace api
} // namespace librbd

// 源文件提供常规镜像的池操作实例。
extern template class librbd::api::Pool<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_API_POOL_H
