// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CRYPTO_CRYPTO_OBJECT_DISPATCH_H
#define CEPH_LIBRBD_CRYPTO_CRYPTO_OBJECT_DISPATCH_H

#include "librbd/crypto/CryptoInterface.h"
#include "librbd/io/Types.h"
#include "librbd/io/ObjectDispatchInterface.h"

namespace librbd {

struct ImageCtx;

namespace crypto {

// 在对象分派链的缓存层之后转换数据区内容，头部对象交给后续层。
template <typename ImageCtxT = librbd::ImageCtx>
class CryptoObjectDispatch : public io::ObjectDispatchInterface {
public:
  // 创建待注册的分派实例，调用方须保证加密接口在使用期间有效。
  static CryptoObjectDispatch* create(
          ImageCtxT* image_ctx, CryptoInterface* crypto) {
    return new CryptoObjectDispatch(image_ctx, crypto);
  }

  // 依据布局和格式头长度确定首个数据对象。
  CryptoObjectDispatch(ImageCtxT* image_ctx,
                       CryptoInterface* crypto);

  // 返回固定层号，子请求据此选择重入或跳过本层。
  // 对象缓存的回写从缓存层之后继续，因此仍会经过这里加密。
  io::ObjectDispatchLayer get_dispatch_layer() const override {
    return io::OBJECT_DISPATCH_LAYER_CRYPTO;
  }

  // 本层没有另行排队的关闭操作，直接完成通知。
  void shut_down(Context* on_finish) override;

  // 接管数据对象读，在解密并按需裁剪后交还结果和可选版本。
  bool read(
      uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
      int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
      uint64_t* version, int* object_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 将数据区丢弃转换为写入加密后的零明文。
  bool discard(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      IOContext io_context, int discard_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 整块写就地转换后继续分派，部分块写交由读改写请求完成。
  bool write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
      IOContext io_context, int op_flags, int write_flags,
      std::optional<uint64_t> assert_version,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 按缓冲区映射展开重复模式，以便每个位置单独加密。
  bool write_same(
      uint64_t object_no, uint64_t object_off, uint64_t object_len,
      io::LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
      IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override;

  // 在明文上比较，失配时可回填比较区间内的字节下标。
  bool compare_and_write(
      uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
      ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
      const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
      int* object_dispatch_flags, uint64_t* journal_tid,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override;

  // 本层不暂存待刷写数据，返回假让分派器继续查找。
  bool flush(
      io::FlushSource flush_source, const ZTracer::Trace &parent_trace,
      uint64_t* journal_tid, io::DispatchResult* dispatch_result,
      Context** on_finish, Context* on_dispatched) override {
    return false;
  }

  // 快照差异查询不在此转换数据，交给后续层。
  bool list_snaps(
      uint64_t object_no, io::Extents&& extents, io::SnapIds&& snap_ids,
      int list_snap_flags, const ZTracer::Trace &parent_trace,
      io::SnapshotDelta* snapshot_delta, int* object_dispatch_flags,
      io::DispatchResult* dispatch_result, Context** on_finish,
      Context* on_dispatched) override {
    return false;
  }

  // 缓存失效由实际保存数据的层处理。
  bool invalidate_cache(Context* on_finish) override {
    return false;
  }
  // 本层不维护对象存在性缓存，跳过重置通知。
  bool reset_existence_cache(Context* on_finish) override {
    return false;
  }

  // 覆盖通知无需在此维护日志事务间的关联。
  void extent_overwritten(
          uint64_t object_no, uint64_t object_off, uint64_t object_len,
          uint64_t journal_tid, uint64_t new_journal_tid) override {
  }

  // 将各快照的稀疏明文变化转换为可写入目标对象的整块密文。
  int prepare_copyup(
      uint64_t object_no,
      io::SnapshotSparseBufferlist* snapshot_sparse_bufferlist) override;

private:
  // 借用镜像布局、父链和对象分派器。
  ImageCtxT* m_image_ctx;
  // 接口由镜像格式持有，分派实例不负责销毁。
  CryptoInterface* m_crypto;
  // 头部占用的对象数量，也是数据对象编号的下界。
  uint64_t m_data_offset_object_no;
};

} // namespace crypto
} // namespace librbd

extern template class librbd::crypto::CryptoObjectDispatch<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CRYPTO_CRYPTO_OBJECT_DISPATCH_H
