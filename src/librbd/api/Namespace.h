// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_NAMESPACE_H
#define CEPH_LIBRBD_API_NAMESPACE_H

#include "include/rados/librados_fwd.hpp"
#include "include/rbd/librbd.hpp"
#include <string>
#include <vector>

namespace librbd {

struct ImageCtx;

namespace api {

// 管理默认命名空间中登记的具名空间及其独立目录。
template <typename ImageCtxT = librbd::ImageCtx>
struct Namespace {

  // 注册非空名称并初始化回收站和镜像目录。
  static int create(librados::IoCtx& io_ctx, const std::string& name);
  // 仅移除镜像目录和回收站都为空的具名空间。
  static int remove(librados::IoCtx& io_ctx, const std::string& name);
  // 向结果追加池内已登记的名称。
  static int list(librados::IoCtx& io_ctx, std::vector<std::string>* names);
  // 通过目标目录是否就绪判定存在，查询错误单独返回。
  static int exists(librados::IoCtx& io_ctx, const std::string& name, bool *exists);

};

} // namespace api
} // namespace librbd

// 常规镜像对应的实例由实现文件提供。
extern template class librbd::api::Namespace<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_API_NAMESPACE_H
