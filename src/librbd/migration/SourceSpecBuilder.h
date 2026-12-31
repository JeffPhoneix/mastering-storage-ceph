// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_SOURCE_SPEC_BUILDER_H
#define CEPH_LIBRBD_MIGRATION_SOURCE_SPEC_BUILDER_H

#include "include/int_types.h"
#include <json_spirit/json_spirit.h>
#include <memory>
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

namespace migration {

struct FormatInterface;
struct SnapshotInterface;
struct StreamInterface;

// 按源描述分层构造格式、版本和字节流，实际打开由各层发起。
template <typename ImageCtxT>
class SourceSpecBuilder {
public:
  // 仅接受顶层为对象的 JSON，字段合法性留给具体构造阶段。
  static int parse_source_spec(const std::string& source_spec,
                               json_spirit::mObject* source_spec_object);

  // 借用源镜像上下文，使各层使用同一套客户端资源。
  SourceSpecBuilder(ImageCtxT* image_ctx) : m_image_ctx(image_ctx) {
  }

  // 成功后调用方独占格式实例，仍需调用 open 解析源数据。
  int build_format(const json_spirit::mObject& format_object,
                   std::unique_ptr<FormatInterface>* format) const;

  // 用调用方分配的序号创建版本，HEAD 使用 CEPH_NOSNAP。
  int build_snapshot(const json_spirit::mObject& source_spec_object,
                     uint64_t index,
                     std::shared_ptr<SnapshotInterface>* snapshot) const;

  // 从当前层的 stream 子对象构造可共享的字节源。
  int build_stream(const json_spirit::mObject& source_spec_object,
                   std::shared_ptr<StreamInterface>* stream) const;

private:
  // 上下文由打开源镜像的流程提供，构造器不接管其生命周期。
  ImageCtxT* m_image_ctx;
};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::SourceSpecBuilder<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_SOURCE_SPEC_BUILDER_H
