// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ImageWriteback.h"
#include "include/buffer.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ImageRequest.h"
#include "librbd/io/ReadResult.h"

#undef dout_subsys
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::ImageWriteback: " << __func__ << ": "

namespace librbd {
namespace cache {

// 回写器借用镜像上下文，所有下发请求都沿用该镜像的分派器。
template <typename I>
ImageWriteback<I>::ImageWriteback(I &image_ctx) : m_image_ctx(image_ctx) {
}

// 为日志未覆盖的镜像区间发起一次补读。
template <typename I>
void ImageWriteback<I>::aio_read(Extents &&image_extents, bufferlist *bl,
                                 int fadvise_flags, Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "image_extents=" << image_extents << ", "
                 << "on_finish=" << on_finish << dendl;

  // 取得底层分派接口所需的具体镜像上下文。
  ImageCtx *image_ctx = util::get_image_ctx(&m_image_ctx);
  // 用独立的读完成对象汇总下层结果，再通知缓存。
  auto aio_comp = io::AioCompletion::create_and_start(
      on_finish, image_ctx, io::AIO_TYPE_READ);
  ZTracer::Trace trace;
  // 从写回缓存层之后继续，按当前数据上下文把各段读入同一个输出列表。
  auto req = io::ImageDispatchSpec::create_read(
    *image_ctx, io::IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE, aio_comp,
    std::move(image_extents), io::ImageArea::DATA, io::ReadResult{bl},
    image_ctx->get_data_io_context(), fadvise_flags, 0, trace);
  // 移交给镜像分派器，后续对象拆分和结果拼装由读路径负责。
  req->send();
}

// 将缓存中的写数据按原镜像区间下发。
template <typename I>
void ImageWriteback<I>::aio_write(Extents &&image_extents,
                                  ceph::bufferlist&& bl,
                                  int fadvise_flags, Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "image_extents=" << image_extents << ", "
                 << "on_finish=" << on_finish << dendl;

  ImageCtx *image_ctx = util::get_image_ctx(&m_image_ctx);
  // 以写操作登记在途请求，最终结果交给回写调用方。
  auto aio_comp = io::AioCompletion::create_and_start(
      on_finish, image_ctx, io::AIO_TYPE_WRITE);
  ZTracer::Trace trace;
  // 同时转移数据和区间，保留访问提示并跳过已处理过的写回层。
  auto req = io::ImageDispatchSpec::create_write(
    *image_ctx, io::IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE, aio_comp,
    std::move(image_extents), io::ImageArea::DATA, std::move(bl),
    fadvise_flags, trace);
  // 提交后由下层完成回调报告写入结果。
  req->send();
}

// 将一条丢弃记录还原为数据区的单段请求。
template <typename I>
void ImageWriteback<I>::aio_discard(uint64_t offset, uint64_t length,
                                    uint32_t discard_granularity_bytes,
                                    Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "offset=" << offset << ", "
                 << "length=" << length << ", "
                << "on_finish=" << on_finish << dendl;

  ImageCtx *image_ctx = util::get_image_ctx(&m_image_ctx);
  // 单独跟踪这次丢弃，使下层错误能回到对应日志操作。
  auto aio_comp = io::AioCompletion::create_and_start(
      on_finish, image_ctx, io::AIO_TYPE_DISCARD);
  ZTracer::Trace trace;
  // 原样传递字节粒度，留给后续路径按对象边界处理。
  auto req = io::ImageDispatchSpec::create_discard(
    *image_ctx, io::IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE, aio_comp,
    {{offset, length}}, io::ImageArea::DATA, discard_granularity_bytes, trace);
  // 从缓存之后开始分派，避免再次记录同一丢弃。
  req->send();
}

// 为缓存发起的下层刷新建立独立完成路径。
template <typename I>
void ImageWriteback<I>::aio_flush(io::FlushSource flush_source,
                                  Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "on_finish=" << on_finish << dendl;

  ImageCtx *image_ctx = util::get_image_ctx(&m_image_ctx);
  // 关联刷新回调，使上层能等待本次屏障的结果。
  auto aio_comp = io::AioCompletion::create_and_start(
      on_finish, image_ctx, io::AIO_TYPE_FLUSH);

  ZTracer::Trace trace;
  // 保留来源标记，供后续层区分回写刷新和用户刷新。
  auto req = io::ImageDispatchSpec::create_flush(
    *image_ctx, io::IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE, aio_comp,
    flush_source, trace);
  // 异步送往下一镜像层，返回时刷新可能仍在进行。
  req->send();
}

// 下发重复写时保留模式数据和目标总长度的区别。
template <typename I>
void ImageWriteback<I>::aio_writesame(uint64_t offset, uint64_t length,
                                      ceph::bufferlist&& bl,
                                      int fadvise_flags, Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "offset=" << offset << ", "
                 << "length=" << length << ", "
                 << "data_len=" << bl.length() << ", "
                 << "on_finish=" << on_finish << dendl;

  ImageCtx *image_ctx = util::get_image_ctx(&m_image_ctx);
  // 按重复写类型跟踪此次回写。
  auto aio_comp = io::AioCompletion::create_and_start(
      on_finish, image_ctx, io::AIO_TYPE_WRITESAME);
  ZTracer::Trace trace;
  // 只移动模式缓冲区，目标字节数由单段区间给出。
  auto req = io::ImageDispatchSpec::create_write_same(
    *image_ctx, io::IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE, aio_comp,
    {{offset, length}}, io::ImageArea::DATA, std::move(bl),
    fadvise_flags, trace);
  // 交由写回层之后的分派路径处理模式展开。
  req->send();
}

// 将比较和替换作为同一请求交给后续镜像层。
template <typename I>
void ImageWriteback<I>::aio_compare_and_write(Extents &&image_extents,
                                              ceph::bufferlist&& cmp_bl,
                                              ceph::bufferlist&& bl,
                                              uint64_t *mismatch_offset,
                                              int fadvise_flags,
                                              Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "image_extents=" << image_extents << ", "
                 << "on_finish=" << on_finish << dendl;

  ImageCtx *image_ctx = util::get_image_ctx(&m_image_ctx);
  // 比较失败和写入失败都由这一完成对象向调用方报告。
  auto aio_comp = io::AioCompletion::create_and_start(
      on_finish, image_ctx, io::AIO_TYPE_COMPARE_AND_WRITE);
  ZTracer::Trace trace;
  // 转移两份输入并保留调用方提供的不匹配位置指针。
  auto req = io::ImageDispatchSpec::create_compare_and_write(
    *image_ctx, io::IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE, aio_comp,
    std::move(image_extents), io::ImageArea::DATA, std::move(cmp_bl),
    std::move(bl), mismatch_offset, fadvise_flags, trace);
  // 分派后输出位置仍可能被下层更新，调用方需等到回调。
  req->send();
}

} // namespace cache
} // namespace librbd

template class librbd::cache::ImageWriteback<librbd::ImageCtx>;

