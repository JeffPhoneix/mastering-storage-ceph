// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_API_POOL_METADATA_H
#define CEPH_LIBRBD_API_POOL_METADATA_H

#include "include/buffer_fwd.h"
#include "include/rados/librados_fwd.hpp"

#include <cstdint>
#include <map>
#include <string>

namespace librbd {

class ImageCtx;

namespace api {

// 在传入上下文对应的信息对象上管理池元数据。
template <typename ImageCtxT = librbd::ImageCtx>
class PoolMetadata {
public:
  // 读取单键，键不存在时保留底层错误码。
  static int get(librados::IoCtx& io_ctx, const std::string &key,
                 std::string *value);
  // 写配置覆盖前校验名称和值，成功后尝试通知客户端。
  static int set(librados::IoCtx& io_ctx, const std::string &key,
                 const std::string &value);
  // 先确认键存在再删除，删除配置覆盖后尝试更新时间戳。
  static int remove(librados::IoCtx& io_ctx, const std::string &key);
  // 清空输出后按键序读取起始键之后的条目，零上限表示不限总数。
  static int list(librados::IoCtx& io_ctx, const std::string &start,
                  uint64_t max, std::map<std::string, ceph::bufferlist> *pairs);
};

} // namespace api
} // namespace librbd

// 常规镜像上下文的实现由源文件实例化。
extern template class librbd::api::PoolMetadata<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_API_POOL_METADATA_H
