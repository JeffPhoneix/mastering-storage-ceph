// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/ImageDispatch.h"
#include "include/neorados/RADOS.hpp"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/crypto/EncryptionFormat.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/Utils.h"
#include "librbd/migration/FormatInterface.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::ImageDispatch: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace migration {

namespace {

// 在外部格式读回密文后，按原数据区偏移逐段解密。
struct C_DecryptData : public io::ReadResult::C_ImageReadRequest {
  // 借用源镜像加密格式提供的解密器。
  crypto::CryptoInterface* crypto;

  // 以输出偏移零保存转换前的区间，供解密和结果拼装使用。
  C_DecryptData(io::AioCompletion* aio_comp, const io::Extents& image_extents,
                crypto::CryptoInterface* crypto)
      : C_ImageReadRequest(aio_comp, 0, image_extents), crypto(crypto) {}

  // 内层读取完成后只向外层提交一次结果。
  void finish(int r) override {
    // 读失败时没有完整密文，交由基类完成错误路径。
    if (r < 0) {
      C_ImageReadRequest::finish(r);
      return;
    }

    // 移出密文链，腾出原结果链依次接收明文。
    auto ciphertext_bl = std::move(bl);
    // 按请求顺序从链首切出每段，链中不包含区间之间的空隙。
    for (const auto& extent : image_extents) {
      ceph::bufferlist tmp;
      ciphertext_bl.splice(0, extent.second, &tmp);
      // 解密使用原数据区字节偏移，不能使用拼接缓冲偏移。
      int r = crypto->decrypt(&tmp, extent.first);
      // 任一段失败立即结束，不能将先前的明文作为完整读取提交。
      if (r < 0) {
        C_ImageReadRequest::finish(r);
        return;
      }
      // 将解密后的缓冲所有权追加回结果链。
      bl.claim_append(tmp);
    }

    // 基类按原区间长度汇总到外层读完成对象。
    C_ImageReadRequest::finish(0);
  }
};

// 将格式返回的原始快照差异转换回调用方的数据区坐标。
template <typename I>
struct C_MapSnapshotDelta : public io::C_AioRequest {
  // 借用调用方的差异表，完成时原位重建。
  io::SnapshotDelta* snapshot_delta;
  // 反向转换需要源镜像的加密头布局。
  I* image_ctx;

  // 保存外层完成对象和异步回填目标。
  C_MapSnapshotDelta(io::AioCompletion* aio_comp,
                     io::SnapshotDelta* snapshot_delta, I* image_ctx)
      : C_AioRequest(aio_comp), snapshot_delta(snapshot_delta),
        image_ctx(image_ctx) {}

  // 仅在枚举成功后转换偏移。
  void finish(int r) override {
    // 失败直接结算请求，不解释部分填充的差异。
    if (r < 0) {
      C_AioRequest::finish(r);
      return;
    }

    // 先移出原表，避免遍历过程中插入转换后的区间。
    auto raw_snapshot_delta = std::move(*snapshot_delta);
    // 每组沿用原快照键，只改变组内的字节坐标。
    for (const auto& [key, raw_sparse_extents] : raw_snapshot_delta) {
      auto& sparse_extents = (*snapshot_delta)[key];
      // 逐段去掉原始镜像坐标中的头部偏移。
      for (const auto& raw_sparse_extent : raw_sparse_extents) {
        auto off = io::util::raw_to_area_offset(*image_ctx,
                                                raw_sparse_extent.get_off());
        // 查询应只命中数据区，落入加密头表示坐标约定被破坏。
        ceph_assert(off.second == io::ImageArea::DATA);
        // 保留区间长度和稀疏状态，避免将零区间误作数据。
        sparse_extents.insert(off.first, raw_sparse_extent.get_len(),
                              {raw_sparse_extent.get_val().state,
                               raw_sparse_extent.get_len()});
      }
    }

    // 整张表转换完毕才通知外层。
    C_AioRequest::finish(0);
  }
};

} // anonymous namespace

// 将打开阶段选定的格式绑定到源镜像分派实例。
template <typename I>
ImageDispatch<I>::ImageDispatch(I* image_ctx,
                                std::unique_ptr<FormatInterface> format)
  : m_image_ctx(image_ctx), m_format(std::move(format)) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "ictx=" << image_ctx << dendl;
}

// 关闭回调立即成功，此处没有显式调用格式的关闭接口。
template <typename I>
void ImageDispatch<I>::shut_down(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  on_finish->complete(0);
}

// 依据格式和加密区域决定由谁读取以及如何回填。
template <typename I>
bool ImageDispatch<I>::read(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    io::ReadResult &&read_result, IOContext io_context, int op_flags,
    int read_flags, const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // let io::ImageDispatch layer (IMAGE_DISPATCH_LAYER_CORE) handle
  // native format
  // 原生格式交给后续核心层，当前层不接管完成对象。
  if (!m_format) {
    return false;
  }

  // 外部格式已接管请求，数据仍需等待异步读取。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;

  // 只有加密镜像的数据区需要解密，读取加密头时保留原始字节。
  if (m_image_ctx->encryption_format != nullptr &&
      (*image_dispatch_flags & io::IMAGE_DISPATCH_FLAG_CRYPTO_HEADER) == 0) {
    // 取得与源镜像格式匹配的解密器。
    auto crypto = m_image_ctx->encryption_format->get_crypto();

    // alignment should be performed on the destination image (see
    // C_UnalignedObjectReadRequest in CryptoObjectDispatch)
    // 逐段验证目标侧已完成对齐，本层不扩大读取范围。
    for (const auto& extent : image_extents) {
      ceph_assert(crypto->is_aligned(extent.first, extent.second));
    }

    // 先保存调用方的输出和数据区坐标，再改写下发区间。
    aio_comp->read_result = std::move(read_result);
    aio_comp->read_result.set_image_extents(image_extents);

    // 外层只等待一个解密请求，内部可拆成多次读取。
    aio_comp->set_request_count(1);
    auto ctx = new C_DecryptData(aio_comp, image_extents, crypto);
    // 另建内层完成对象，把所有密文收齐后回调解密器。
    aio_comp = io::AioCompletion::create_and_start<Context>(
        ctx, util::get_image_ctx(m_image_ctx), io::AIO_TYPE_READ);
    // 将格式读取的输出改为解密请求持有的缓冲链。
    read_result = io::ReadResult(&ctx->bl);

    // map to raw image extents _after_ DATA area extents are captured
    // 每段起点转换到含加密头的原始镜像位置，长度不变。
    for (auto& extent : image_extents) {
      extent.first = io::util::area_to_raw_offset(*m_image_ctx, extent.first,
                                                  io::ImageArea::DATA);
    }
  }

  // 使用这笔请求的读快照，移交区间、结果和读标志给格式实现。
  m_format->read(aio_comp, io_context->get_read_snap(),
                 std::move(image_extents), std::move(read_result),
                 op_flags, read_flags, parent_trace);
  return true;
}

// 源镜像始终只读，普通写不进入对象层。
template <typename I>
bool ImageDispatch<I>::write(
    io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  lderr(cct) << dendl;

  // 以只读错误结束并返回已接管。
  fail_io(-EROFS, aio_comp, dispatch_result);
  return true;
}

// 禁止通过丢弃改变迁移源的分配状态。
template <typename I>
bool ImageDispatch<I>::discard(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  lderr(cct) << dendl;

  // 拒绝整个丢弃范围，无需计算丢弃粒度。
  fail_io(-EROFS, aio_comp, dispatch_result);
  return true;
}

// 禁止向迁移源重复写入指定模式。
template <typename I>
bool ImageDispatch<I>::write_same(
    io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  lderr(cct) << dendl;

  // 不展开写入缓冲就返回只读错误。
  fail_io(-EROFS, aio_comp, dispatch_result);
  return true;
}

// 比较写在读取比较数据之前即被拦截。
template <typename I>
bool ImageDispatch<I>::compare_and_write(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  lderr(cct) << dendl;

  // 失败原因是只读限制，无需填写首个不匹配位置。
  fail_io(-EROFS, aio_comp, dispatch_result);
  return true;
}

// 只读源没有需要刷新的写子请求。
template <typename I>
bool ImageDispatch<I>::flush(
    io::AioCompletion* aio_comp, io::FlushSource flush_source,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 终止继续分派，以零个子请求触发完成。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  aio_comp->set_request_count(0);
  return true;
}

// 枚举源快照差异，必要时在往返两端转换区间坐标。
template <typename I>
bool ImageDispatch<I>::list_snaps(
    io::AioCompletion* aio_comp, io::Extents&& image_extents,
    io::SnapIds&& snap_ids, int list_snaps_flags,
    io::SnapshotDelta* snapshot_delta, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // let io::ImageDispatch layer (IMAGE_DISPATCH_LAYER_CORE) handle
  // native format
  // 原生镜像沿用核心快照差异查询。
  if (!m_format) {
    return false;
  }

  // 外部格式负责整次枚举，后续层不再重复查询。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;

  // 无论有多少快照和区间，外层只等待一个查询回调。
  aio_comp->set_request_count(1);
  Context* ctx;

  // 加密数据区需要双向转换，加密头查询直接沿用原坐标。
  if (m_image_ctx->encryption_format != nullptr &&
      (*image_dispatch_flags & io::IMAGE_DISPATCH_FLAG_CRYPTO_HEADER) == 0) {
    // map to raw image extents
    // 逐段将数据区起点换成格式层可识别的原始偏移。
    for (auto& extent : image_extents) {
      extent.first = io::util::area_to_raw_offset(*m_image_ctx, extent.first,
                                                  io::ImageArea::DATA);
    }
    // ... and back on completion
    // 结果返回时再把稀疏区间映回数据区。
    ctx = new C_MapSnapshotDelta(aio_comp, snapshot_delta, m_image_ctx);
  } else {
    // 无需转换时直接用通用回调结算这一个子请求。
    ctx = new io::C_AioRequest(aio_comp);
  }

  // 移交查询范围与快照集合，输出表由调用方保持到回调。
  m_format->list_snaps(std::move(image_extents), std::move(snap_ids),
                       list_snaps_flags, snapshot_delta, parent_trace,
                       ctx);
  return true;
}

// 统一拒绝会修改源镜像的操作。
template <typename I>
void ImageDispatch<I>::fail_io(int r, io::AioCompletion* aio_comp,
                               io::DispatchResult* dispatch_result) {
  // 先标记分派结束，再失败完成，避免回调后继续访问请求。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  aio_comp->fail(r);
}

} // namespace migration
} // namespace librbd

template class librbd::migration::ImageDispatch<librbd::ImageCtx>;
