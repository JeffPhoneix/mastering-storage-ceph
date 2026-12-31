// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "FlattenRequest.h"

#include "common/dout.h"
#include "common/errno.h"
#include "librbd/Utils.h"
#include "librbd/crypto/EncryptionFormat.h"
#include "librbd/crypto/Utils.h"
#include "librbd/crypto/luks/LoadRequest.h"
#include "librbd/crypto/luks/Magic.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ReadResult.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::crypto::luks::FlattenRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace crypto {
namespace luks {

using librbd::util::create_context_callback;

// 对象扁平化已结束，此阶段借用镜像上仍然生效的加密格式。
template <typename I>
FlattenRequest<I>::FlattenRequest(
        I* image_ctx, Context* on_finish) : m_image_ctx(image_ctx),
                                            m_on_finish(on_finish) {
  // 未加载加密格式的镜像由外层直接进入解除关联阶段。
  ceph_assert(m_image_ctx->encryption_format.get() != nullptr);
}

// 先读现有头区以保留密钥槽和其他元数据。
template <typename I>
void FlattenRequest<I>::send() {
  read_header();
}

// 按已加载格式给出的字节边界读取整个加密头区。
template <typename I>
void FlattenRequest<I>::read_header() {
  // 将整次镜像读的结果交给魔数检查，避免逐对象判断头部。
  auto ctx = create_context_callback<
        FlattenRequest<I>, &FlattenRequest<I>::handle_read_header>(this);
  // 启动读完成计数，成功时由完成对象先组装各段数据。
  auto aio_comp = io::AioCompletion::create_and_start(
          ctx, librbd::util::get_image_ctx(m_image_ctx), io::AIO_TYPE_READ);

  // 借用格式持有的加密接口，数据起点也是头区的排他末端。
  auto crypto = m_image_ctx->encryption_format->get_crypto();
  ZTracer::Trace trace;
  // 头区偏移不叠加数据起点，镜像写日志缓存和数据预读会跳过这类读。
  auto req = io::ImageDispatchSpec::create_read(
          *m_image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
          {{0, crypto->get_data_offset()}}, io::ImageArea::CRYPTO_HEADER,
          io::ReadResult{&m_bl}, m_image_ctx->get_data_io_context(), 0, 0,
          trace);
  // 由镜像分发层裁剪范围，再按条带拆成对象读并汇入 m_bl。
  req->send();
}

// 只有明确识别为克隆头时才切换魔数，其他可比较的头仍会写回。
template <typename I>
void FlattenRequest<I>::handle_read_header(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 读失败时不能用未组装的缓冲区覆盖子镜像。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "error reading from image: " << cpp_strerror(r)
                            << dendl;
    finish(r);
    return;
  }

  // 比较开头六字节，零表示不匹配，负值表示连比较所需字节都不足。
  r = Magic::is_rbd_clone(m_bl);
  // 无法判断标记时向外层报错，保留父子关联。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "unable to determine encryption header magic: "
                            << cpp_strerror(r) << dendl;
    finish(r);
    return;
  } else if (r > 0) {
    // 只有正值表示命中 RBDL，标准头不会被反向改为克隆头。
    // switch magic
    // 在内存中恢复标准标记，第二版还要同步处理副头。
    r = Magic::replace_magic(m_image_ctx->cct, m_bl);
    // 副头或版本检查失败时不提交任何头区写入。
    if (r < 0) {
      lderr(m_image_ctx->cct) << "unable to restore header magic: "
                              << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }
  }

  // 即使标记无需修改，也把读出的头区写到子镜像自身。
  write_header();
}

// 将头区缓冲区交给镜像写请求，后续回调只使用完成状态。
template <typename I>
void FlattenRequest<I>::write_header() {
  // write header to offset 0 of the image
  // 写回全部对象段后再决定能否刷新。
  auto ctx = create_context_callback<
          FlattenRequest<I>, &FlattenRequest<I>::handle_write_header>(this);
  // 为写操作单独计数，读完成状态不再参与本次汇总。
  auto aio_comp = io::AioCompletion::create_and_start(
          ctx, librbd::util::get_image_ctx(m_image_ctx), io::AIO_TYPE_WRITE);

  ZTracer::Trace trace;
  // 从头区零偏移写入实际读到的字节，头区对象跳过数据加密变换。
  auto req = io::ImageDispatchSpec::create_write(
          *m_image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
          {{0, m_bl.length()}}, io::ImageArea::CRYPTO_HEADER,
          std::move(m_bl), 0, trace);
  // 提交后由分发链持有写入内容，发送返回时写入可能仍在进行。
  req->send();
}

// 汇总写结果决定是否进入最后的刷新阶段。
template <typename I>
void FlattenRequest<I>::handle_write_header(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 任一写入失败即报告错误，此处不撤销已经完成的对象写。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "error writing header to image: "
                            << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 写回调成功后仍需刷新，外层此时还不能解除关联。
  flush();
}

// 以内部来源请求刷新，让镜像层先等待在途操作再刷新对象层。
template <typename I>
void FlattenRequest<I>::flush() {
  // 最后一次异步通知由刷新回调接收。
  auto ctx = create_context_callback<
          FlattenRequest<I>, &FlattenRequest<I>::handle_flush>(this);
  // 刷新使用独立的完成对象，避免将写完成当作刷新完成。
  auto aio_comp = io::AioCompletion::create_and_start(
    ctx, librbd::util::get_image_ctx(m_image_ctx), io::AIO_TYPE_FLUSH);
  // 从内部分发起点进入，不触发用户刷新专用的日志记录。
  auto req = io::ImageDispatchSpec::create_flush(
    *m_image_ctx, io::IMAGE_DISPATCH_LAYER_INTERNAL_START, aio_comp,
    io::FLUSH_SOURCE_INTERNAL, {});
  // 刷新结果经完成对象回传，提交点不直接结束请求。
  req->send();
}

// 保留刷新返回码，让外层区分头区已写和刷新成功。
template <typename I>
void FlattenRequest<I>::handle_flush(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 刷新出错也走统一收尾，已提交的头区写不会回滚。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "unable to flush image: " << cpp_strerror(r)
                            << dendl;
  }

  finish(r);
}

// 每条终止路径只向外层报告一次结果。
template <typename I>
void FlattenRequest<I>::finish(int r) {
  ldout(m_image_ctx->cct, 20) << "r=" << r << dendl;

  // 外层成功时继续解除关联，失败时结束整个扁平化操作。
  m_on_finish->complete(r);
  // 回调返回后释放请求及其剩余缓冲区。
  delete this;
}

} // namespace luks
} // namespace crypto
} // namespace librbd

template class librbd::crypto::luks::FlattenRequest<librbd::ImageCtx>;
