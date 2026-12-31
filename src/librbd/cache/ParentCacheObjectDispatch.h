// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PARENT_CACHER_OBJECT_DISPATCH_H
#define CEPH_LIBRBD_CACHE_PARENT_CACHER_OBJECT_DISPATCH_H

#include "librbd/io/ObjectDispatchInterface.h"
#include "common/ceph_mutex.h"
#include "librbd/cache/TypeTraits.h"
#include "tools/immutable_object_cache/CacheClient.h"
#include "tools/immutable_object_cache/Types.h"

namespace librbd {

class ImageCtx;

namespace plugin { template <typename> struct Api; }

namespace cache {

// 为作为父镜像打开的上下文提供不可变对象查询和本地文件读。
template <typename ImageCtxT = ImageCtx>
class ParentCacheObjectDispatch : public io::ObjectDispatchInterface {
  // mock unit testing support
  typedef cache::TypeTraits<ImageCtxT> TypeTraits;
  typedef typename TypeTraits::CacheClient CacheClient;

public:
  // 由父缓存插件创建，初始化成功后交给对象分派器管理。
  static ParentCacheObjectDispatch* create(ImageCtxT* image_ctx,
                                           plugin::Api<ImageCtxT>& plugin_api) {
    return new ParentCacheObjectDispatch(image_ctx, plugin_api);
  }

  // 按配置的套接字地址创建客户端，连接留到初始化阶段。
  ParentCacheObjectDispatch(ImageCtxT* image_ctx,
                            plugin::Api<ImageCtxT>& plugin_api);
  // 销毁当前客户端及其会话资源。
  ~ParentCacheObjectDispatch() override;

  // 使用独立的父缓存层号，区别于普通对象写缓存。
  io::ObjectDispatchLayer get_dispatch_layer() const override {
    return io::OBJECT_DISPATCH_LAYER_PARENT_CACHE;
  }

  // 注册读路径并尝试建连，可选择接收初始化通知。
  void init(Context* on_finish = nullptr);
  // 关闭通知在镜像工作队列执行，客户端留到析构释放。
  void shut_down(Context* on_finish) {
    // 本层没有待刷脏数据，异步报告成功。
    m_image_ctx->op_work_queue->queue(on_finish, 0);
  }

  // 只接管可查询本地缓存且无需返回版本的读。
  bool read(
      uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
      int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
      uint64_t* version, int* object_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 不可变缓存不执行区间丢弃。
  bool discard(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      IOContext io_context, int discard_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) {
    return false;
  }

  // 数据写继续下发，不更新本地父对象文件。
  bool write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, int write_flags,
      std::optional<uint64_t> assert_version,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) {
    return false;
  }

  // 重复写的模式与区间原样交给后续层。
  bool write_same(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      io::LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
      IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) {
    return false;
  }

  // 比较和条件替换均由下层执行。
  bool compare_and_write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
      ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
      int* object_dispatch_flags, uint64_t* journal_tid,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) {
    return false;
  }

  // 本地只读文件无需参与写刷新。
  bool flush(
      io::FlushSource flush_source, const ZTracer::Trace &parent_trace,
      uint64_t* journal_id, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) {
    return false;
  }

  // 文件内容无法提供快照差异，继续分派。
  bool list_snaps(
      uint64_t object_no, io::Extents&& extents, io::SnapIds&& snap_ids,
      int list_snap_flags, const ZTracer::Trace &parent_trace,
      io::SnapshotDelta* snapshot_delta, int* object_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  // 本层不接管镜像缓存失效通知。
  bool invalidate_cache(Context* on_finish) {
    return false;
  }

  // 不在此维护可重置的对象存在性表。
  bool reset_existence_cache(Context* on_finish) {
    return false;
  }

  // 覆盖事件无需更新只读缓存的日志状态。
  void extent_overwritten(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      uint64_t journal_tid, uint64_t new_journal_tid) {
  }

  // 保留复制到子镜像的原始稀疏数据。
  int prepare_copyup(
      uint64_t object_no,
      io::SnapshotSparseBufferlist* snapshot_sparse_bufferlist) override {
    return 0;
  }

  // 返回借用的父镜像上下文。
  ImageCtxT* get_image_ctx() {
    return m_image_ctx;
  }

  // 返回当前客户端指针，重连可能替换该实例。
  CacheClient* get_cache_client() {
    return m_cache_client;
  }

private:

  // 同步读取文件的一段，交由调用方统一完成多段请求。
  int read_object(std::string file_path, ceph::bufferlist* read_data,
                  uint64_t offset, uint64_t length, Context *on_finish);
  // 根据应答决定本地读取、继续下发或向更上层父镜像读取。
  void handle_read_cache(ceph::immutable_obj_cache::ObjectCacheRequest* ack,
                         uint64_t object_no, io::ReadExtents* extents,
                         IOContext io_context, int read_flags,
                         const ZTracer::Trace &parent_trace,
                         io::DispatchResult* dispatch_result,
                         Context* on_dispatched);
  // 注册失败只作记录，此接口仍返回零。
  int handle_register_client(bool reg);
  // 持锁发起连接，重连时先替换旧客户端。
  void create_cache_session(Context* on_finish, bool is_reconnect);

  // 当前镜像作为子镜像的父级提供数据。
  ImageCtxT* m_image_ctx;
  // 用于在当前对象缺失时沿父链继续读取。
  plugin::Api<ImageCtxT>& m_plugin_api;

  // 串行化读路径发起查询和重连时替换客户端的操作。
  ceph::mutex m_lock;
  // 当前会话的客户端，由本层创建和销毁。
  CacheClient *m_cache_client = nullptr;
  // 从发起连接到注册回调结束期间抑制重复建连。
  bool m_connecting = false;
};

} // namespace cache
} // namespace librbd

extern template class librbd::cache::ParentCacheObjectDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_PARENT_CACHER_OBJECT_DISPATCH_H
