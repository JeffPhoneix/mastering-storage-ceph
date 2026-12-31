// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_OBJECT_CACHER_OBJECT_DISPATCH_H
#define CEPH_LIBRBD_CACHE_OBJECT_CACHER_OBJECT_DISPATCH_H

#include "librbd/io/ObjectDispatchInterface.h"
#include "common/ceph_mutex.h"
#include "osdc/ObjectCacher.h"

struct WritebackHandler;

namespace librbd {

class ImageCtx;

namespace cache {

/**
 * Facade around the OSDC object cacher to make it align with
 * the object dispatcher interface
 */
// 将按对象分派的请求接入同一镜像的对象缓存和回写队列。
template <typename ImageCtxT = ImageCtx>
class ObjectCacherObjectDispatch : public io::ObjectDispatchInterface {
public:
  // 打开镜像时按策略传入脏数据字节上限及首次刷新前的直写要求。
  static ObjectCacherObjectDispatch* create(ImageCtxT* image_ctx,
                                            size_t max_dirty,
                                            bool writethrough_until_flush) {
    return new ObjectCacherObjectDispatch(image_ctx, max_dirty,
                                          writethrough_until_flush);
  }

  // 只保存策略并建立互斥锁，实际注册在初始化阶段进行。
  ObjectCacherObjectDispatch(ImageCtxT* image_ctx, size_t max_dirty,
                             bool writethrough_until_flush);
  // 停止缓存后释放缓存实例、对象集合和回写器。
  ~ObjectCacherObjectDispatch() override;

  // 对象补读和回写会以该层号为起点跳过本缓存。
  io::ObjectDispatchLayer get_dispatch_layer() const override {
    return io::OBJECT_DISPATCH_LAYER_CACHE;
  }

  // 创建缓存并启动后台工作后才发布分派接口。
  void init();
  // 刷新并清理残留对象，再停止后台工作。
  void shut_down(Context* on_finish) override;

  // 普通读可包含同一对象的多个区间，要求返回版本时绕过缓存。
  bool read(
      uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
      int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
      uint64_t* version, int* object_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 丢弃先等待相交回写，完成时再次清除可能被预读填入的数据。
  bool discard(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      IOContext io_context, int discard_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 普通写交缓存，带版本断言或独占创建的写继续向下。
  bool write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, int write_flags,
      std::optional<uint64_t> assert_version,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 将模式按缓冲区映射展开后复用普通写。
  bool write_same(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      io::LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
      IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 比较前刷出相关范围，条件写成功后清除对应缓存。
  bool compare_and_write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
      ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
      int* object_dispatch_flags, uint64_t* journal_tid,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 先刷新本镜像的对象集合，再继续下层刷新。
  bool flush(
      io::FlushSource flush_source, const ZTracer::Trace &parent_trace,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 缓存没有快照差异信息，留给后续层。
  bool list_snaps(
      uint64_t object_no, io::Extents&& extents, io::SnapIds&& snap_ids,
      int list_snap_flags, const ZTracer::Trace &parent_trace,
      io::SnapshotDelta* snapshot_delta, int* object_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  // 尝试释放整个集合，剩余未清理字节会影响返回值。
  bool invalidate_cache(Context* on_finish) override;
  // 同步清除对象不存在的记录，继续遍历其他层。
  bool reset_existence_cache(Context* on_finish) override;

  // 此通知无需额外处理，缓存内部覆盖由回写器衔接日志。
  void extent_overwritten(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      uint64_t journal_tid, uint64_t new_journal_tid) {
  }

  // 不修改复制到子镜像的稀疏快照数据。
  int prepare_copyup(
      uint64_t object_no,
      io::SnapshotSparseBufferlist* snapshot_sparse_bufferlist) override {
    return 0;
  }

private:
  // 汇总刷新结果和剩余未释放字节的完成回调。
  struct C_InvalidateCache;

  // 借用镜像的数据池、对象命名规则和分派器。
  ImageCtxT* m_image_ctx;
  // 配置允许的脏字节上限，零表示保持直写。
  size_t m_max_dirty;
  // 为真时初始上限先置零，首个用户刷新才恢复配置值。
  bool m_writethrough_until_flush;

  // 与回写器共用，串行化集合变更、回写完成和首次刷新判断。
  ceph::mutex m_cache_lock;
  // 初始化时创建，关闭时停止，析构时释放。
  ObjectCacher *m_object_cacher = nullptr;
  // 按镜像数据池组织缓存对象，限定刷新和失效范围。
  ObjectCacher::ObjectSet *m_object_set = nullptr;

  // 负责把缺失读和脏数据写送回缓存层之后。
  WritebackHandler *m_writeback_handler = nullptr;

  // 记录是否已收到用户刷新，内部刷新不改变此标记。
  bool m_user_flushed = false;

};

} // namespace cache
} // namespace librbd

extern template class librbd::cache::ObjectCacherObjectDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_OBJECT_CACHER_OBJECT_DISPATCH_H
