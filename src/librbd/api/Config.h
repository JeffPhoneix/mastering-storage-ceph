// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_CONFIG_H
#define CEPH_LIBRBD_API_CONFIG_H

#include "common/config_fwd.h"
#include "include/common_fwd.h"
#include "include/rbd/librbd.hpp"
#include "include/rados/librados_fwd.hpp"

namespace librbd {

class ImageCtx;

namespace api {

// 按池或镜像作用域筛选可覆盖的配置并标明取值来源。
template <typename ImageCtxT = librbd::ImageCtx>
class Config {
public:
  // 只检查池级配置名是否允许覆盖，不校验值。
  static bool is_option_name(librados::IoCtx& io_ctx, const std::string &name);
  // 向输出追加池级可用选项，池元数据优先于进程配置。
  static int list(librados::IoCtx& io_ctx,
                  std::vector<config_option_t> *options);

  // 镜像级检查还排除创建默认值等仅适用于池的选项。
  static bool is_option_name(ImageCtxT *image_ctx, const std::string &name);
  // 向输出追加镜像视图，镜像元数据具有最高优先级。
  static int list(ImageCtxT *image_ctx, std::vector<config_option_t> *options);

  // 仅把显式池覆盖写入指定配置，读取或赋值失败记录日志。
  static void apply_pool_overrides(librados::IoCtx& io_ctx,
                                   ConfigProxy* config);
};

} // namespace api
} // namespace librbd

// 常规镜像版本由实现文件统一实例化。
extern template class librbd::api::Config<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_API_CONFIG_H
