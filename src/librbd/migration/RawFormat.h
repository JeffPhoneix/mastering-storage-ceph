// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_RAW_FORMAT_H
#define CEPH_LIBRBD_MIGRATION_RAW_FORMAT_H

#include "include/int_types.h"
#include "librbd/Types.h"
#include "librbd/migration/FormatInterface.h"
#include "json_spirit/json_spirit.h"
#include <map>
#include <memory>

struct Context;

namespace librbd {

struct AsioEngine;
struct ImageCtx;

namespace migration {

template <typename> struct SourceSpecBuilder;
struct SnapshotInterface;

// 用一组各自带流的完整版本提供 RAW 镜像的只读迁移视图。
template <typename ImageCtxT>
class RawFormat : public FormatInterface {
public:
  // 创建尚未打开的格式实例，由源描述构造器接收所有权。
  static RawFormat* create(
      ImageCtxT* image_ctx, const json_spirit::mObject& json_object,
      const SourceSpecBuilder<ImageCtxT>* source_spec_builder) {
    return new RawFormat(image_ctx, json_object, source_spec_builder);
  }

  // 保存整份源描述，打开时再拆出 HEAD 和快照。
  RawFormat(ImageCtxT* image_ctx, const json_spirit::mObject& json_object,
            const SourceSpecBuilder<ImageCtxT>* source_spec_builder);
  // 禁止复制持有同一批流的格式对象。
  RawFormat(const RawFormat&) = delete;
  // 禁止用赋值替换正在服务请求的版本表。
  RawFormat& operator=(const RawFormat&) = delete;

  // 所有版本打开并取得大小后才报告成功。
  void open(Context* on_finish) override;
  // 为每个版本发起关闭并等待整组回调。
  void close(Context* on_finish) override;

  // 仅导出历史版本，HEAD 不占用快照目录条目。
  void get_snapshots(SnapInfos* snap_infos, Context* on_finish) override;
  // 按版本号返回对应流的字节长度。
  void get_image_size(uint64_t snap_id, uint64_t* size,
                      Context* on_finish) override;

  // 只读指定版本的流，版本不存在时直接让异步读失败。
  void read(io::AioCompletion* aio_comp, uint64_t snap_id,
            io::Extents&& image_extents, io::ReadResult&& read_result,
            int op_flags, int read_flags,
            const ZTracer::Trace &parent_trace) override;

  // 收集所有版本的分配区间后按调用者指定的快照集合归并。
  void list_snaps(io::Extents&& image_extents, io::SnapIds&& snap_ids,
                  int list_snaps_flags, io::SnapshotDelta* snapshot_delta,
                  const ZTracer::Trace &parent_trace,
                  Context* on_finish) override;

private:
  // 版本表以共享指针持有具体快照实现。
  typedef std::shared_ptr<SnapshotInterface> Snapshot;
  // 数字键决定前驱顺序，CEPH_NOSNAP 排在历史版本之后。
  typedef std::map<uint64_t, Snapshot> Snapshots;

  // 从源镜像借用客户端上下文以创建汇合回调。
  ImageCtxT* m_image_ctx;
  // 顶层描述同时包含当前流和可选历史数组。
  json_spirit::mObject m_json_object;
  // 只在发起打开的同步阶段借用构造器。
  const SourceSpecBuilder<ImageCtxT>* m_source_spec_builder;

  // 完整构造后整体移入，确保各打开请求引用的版本仍然存活。
  Snapshots m_snapshots;

  // 任一版本打开失败时等待本组清理后再通知上层。
  void handle_open(int r, Context* on_finish);

  // 将中间版本的变化归入请求的写入版本并传回汇合结果。
  void handle_list_snaps(int r, io::SnapIds&& snap_ids,
                         io::SnapshotDelta* snapshot_delta, Context* on_finish);
};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::RawFormat<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_RAW_FORMAT_H
