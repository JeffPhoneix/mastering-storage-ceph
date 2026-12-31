// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_NATIVE_FORMAT_H
#define CEPH_LIBRBD_MIGRATION_NATIVE_FORMAT_H

#include "include/int_types.h"
#include "include/rados/librados_fwd.hpp"
#include "json_spirit/json_spirit.h"
#include <string>

namespace librbd {

struct ImageCtx;

namespace migration {

// 原生来源直接构造 RBD 镜像上下文，后续读取沿用核心分派。
template <typename ImageCtxT>
class NativeFormat {
public:
  // 为旧迁移记录补出同集群来源描述，不填写导入快照。
  static std::string build_source_spec(int64_t pool_id,
                                       const std::string& pool_namespace,
                                       const std::string& image_name,
                                       const std::string& image_id);

  // 仅识别类型标签，池和快照是否合法留到创建时判断。
  static bool is_source_spec(const json_spirit::mObject& source_spec_object);

  // 成功返回尚待打开的只读镜像，跨集群时另交付客户端。
  static int create_image_ctx(librados::IoCtx& dst_io_ctx,
                              const json_spirit::mObject& source_spec_object,
                              bool import_only, uint64_t src_snap_id,
                              ImageCtxT** src_image_ctx,
                              librados::Rados** src_rados);
};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::NativeFormat<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_NATIVE_FORMAT_H
