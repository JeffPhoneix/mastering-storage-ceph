// -*- mode:c++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_RAW_SNAPSHOT_H
#define CEPH_LIBRBD_MIGRATION_RAW_SNAPSHOT_H

#include "include/buffer_fwd.h"
#include "include/int_types.h"
#include "common/zipkin_trace.h"
#include "librbd/Types.h"
#include "librbd/io/Types.h"
#include "librbd/migration/SnapshotInterface.h"
#include "json_spirit/json_spirit.h"
#include <memory>

namespace librbd {

struct ImageCtx;

namespace migration {

template <typename> struct SourceSpecBuilder;
struct StreamInterface;

// 每个 RAW 版本从自己的完整流读取，不沿前驱查找缺失区间。
template <typename ImageCtxT>
class RawSnapshot : public SnapshotInterface {
public:
  // 工厂传入版本号，实例交给格式层的版本表管理。
  static RawSnapshot* create(
      ImageCtx* image_ctx, const json_spirit::mObject& json_object,
      const SourceSpecBuilder<ImageCtxT>* source_spec_builder, uint64_t index) {
    return new RawSnapshot(image_ctx, json_object, source_spec_builder, index);
  }

  // 保存本版本描述并初始化尚未取得容量的快照信息。
  RawSnapshot(ImageCtxT* image_ctx, const json_spirit::mObject& json_object,
              const SourceSpecBuilder<ImageCtxT>* source_spec_builder,
              uint64_t index);
  // 禁止复制已经绑定流的版本。
  RawSnapshot(const RawSnapshot&) = delete;
  // 禁止通过赋值改变异步请求引用的版本状态。
  RawSnapshot& operator=(const RawSnapshot&) = delete;

  // 前驱可为空，本实现直接打开自己的完整数据源。
  void open(SnapshotInterface* previous_snapshot, Context* on_finish) override;
  // 没有流时也能完成，方便整组打开失败后统一清理。
  void close(Context* on_finish) override;

  // 返回对象内的元数据，容量在打开成功时才可用。
  const SnapInfo& get_snap_info() const override {
    // 返回引用不会复制版本信息，调用方需要保留当前快照对象。
    return m_snap_info;
  }

  // 一个流请求对应整笔读的一个完成计数。
  void read(io::AioCompletion* aio_comp, io::Extents&& image_extents,
            io::ReadResult&& read_result, int op_flags, int read_flags,
            const ZTracer::Trace &parent_trace) override;

  // 将本版本范围交给流判断数据和空洞。
  void list_snap(io::Extents&& image_extents, int list_snaps_flags,
                 io::SparseExtents* sparse_extents,
                 const ZTracer::Trace &parent_trace,
                 Context* on_finish) override;

private:
  // 串联打开流、查询容量和失败关闭的临时请求。
  struct OpenRequest;

  // 借用源镜像的客户端上下文。
  ImageCtxT* m_image_ctx;
  // 本版本自己的名字和流配置，HEAD 取自顶层对象。
  json_spirit::mObject m_json_object;
  // 在打开初期同步构造流时使用的借用指针。
  const SourceSpecBuilder<ImageCtxT>* m_source_spec_builder;
  // 普通版本从一编号，特殊值 CEPH_NOSNAP 跳过命名。
  uint64_t m_index = 0;

  // 持有向格式层提供的名字和以字节计的容量。
  SnapInfo m_snap_info;

  // 跨请求保留底层流，查询容量失败并完成关闭后清空。
  std::shared_ptr<StreamInterface> m_stream;

};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::RawSnapshot<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_RAW_SNAPSHOT_H
