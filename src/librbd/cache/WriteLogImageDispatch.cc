// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/dout.h"
#include "include/neorados/RADOS.hpp"
#include "librbd/cache/pwl/AbstractWriteLog.h"
#include "librbd/cache/pwl/ShutdownRequest.h"
#include "librbd/cache/WriteLogImageDispatch.h"
#include "librbd/ImageCtx.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/Utils.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::WriteLogImageDispatch: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace cache {

// 通过关闭请求结束日志生命周期，并把结果传回分派器。
template <typename I>
void WriteLogImageDispatch<I>::shut_down(Context* on_finish) {
  // 关闭入口要求注册时提供的日志仍然可用。
  ceph_assert(m_image_cache != nullptr);

  // 把解除关联安排在异步关闭结束之后。
  Context* ctx = new LambdaContext(
      [this, on_finish](int r) {
        // 即使关闭报错也先清空指针，防止后续继续使用。
        m_image_cache = nullptr;
	// 原样上报关闭结果，此后分派层可能被释放。
	on_finish->complete(r);
      });

  // 将日志和镜像状态清理交给同一关闭流程。
  cache::pwl::ShutdownRequest<I> *req = cache::pwl::ShutdownRequest<I>::create(
    *m_image_ctx, m_image_cache, m_plugin_api, ctx);
  // 启动关闭，等待上述回调收尾。
  req->send();
}

// 仅对当前版本的数据区读使用写日志中的最新内容。
template <typename I>
bool WriteLogImageDispatch<I>::read(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    io::ReadResult &&read_result, IOContext io_context,
    int op_flags, int read_flags,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 加密头有独立地址空间，交给下层读取。
  if (*image_dispatch_flags & io::IMAGE_DISPATCH_FLAG_CRYPTO_HEADER) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 指定快照时不能用当前写日志覆盖历史数据。
  if (io_context->get_read_snap() != CEPH_NOSNAP) {
    return false;
  }

  // 本层负责最终结果，后续镜像层无需重复读取。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 空读已经登记零个子请求，无需构造数据回调。
  if (preprocess_length(aio_comp, image_extents)) {
    return true;
  }

  // 登记一个子请求并保存输出类型和镜像区间，供完成时组装。
  m_plugin_api.update_aio_comp(aio_comp, 1, read_result, image_extents);

  // 缓存返回整批数据，起点为结果缓冲区的第零字节。
  auto *req_comp = m_plugin_api.create_image_read_request(aio_comp, 0, image_extents);

  // 将区间和访问提示交给日志，命中与补读数据汇入回调持有的列表。
  m_image_cache->read(std::move(image_extents),
                      &req_comp->bl, op_flags,
                      req_comp);
  return true;
}

// 将一批镜像数据写交给日志，由日志控制应答时机。
template <typename I>
bool WriteLogImageDispatch<I>::write(
    io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 头部写绕过数据区日志。
  if (*image_dispatch_flags & io::IMAGE_DISPATCH_FLAG_CRYPTO_HEADER) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 标记本层接管，避免原写继续向对象层重复提交。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 总长度为零时已经完成计数设置。
  if (preprocess_length(aio_comp, image_extents)) {
    return true;
  }

  // 多个区间共享一次日志写完成通知。
  m_plugin_api.update_aio_comp(aio_comp, 1);
  // 用子请求回调把日志返回值计入原镜像请求。
  io::C_AioRequest *req_comp = m_plugin_api.create_aio_request(aio_comp);
  // 转移区间与数据，缓存接收后仍可能另行回写。
  m_image_cache->write(std::move(image_extents),
                       std::move(bl), op_flags, req_comp);
  return true;
}

// 把多个镜像区间拆成日志接口支持的单段丢弃。
template <typename I>
bool WriteLogImageDispatch<I>::discard(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    uint32_t discard_granularity_bytes, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 加密头丢弃继续交给后续层。
  if (*image_dispatch_flags & io::IMAGE_DISPATCH_FLAG_CRYPTO_HEADER) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 接管整个区间列表，后续由子请求汇合。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 全部区间都为空时无需向日志发请求。
  if (preprocess_length(aio_comp, image_extents)) {
    return true;
  }

  // 先登记完整数量，避免较早返回的子请求提前结束整批操作。
  m_plugin_api.update_aio_comp(aio_comp, image_extents.size());
  // 逐段保留镜像字节偏移和长度。
  for (auto &extent : image_extents) {
    // 每段获得独立回调，向同一个完成对象报告结果。
    io::C_AioRequest *req_comp = m_plugin_api.create_aio_request(aio_comp);
    // 丢弃粒度以字节传给日志，此处不做对齐裁剪。
    m_image_cache->discard(extent.first, extent.second,
                           discard_granularity_bytes,
                           req_comp);
  }
  return true;
}

// 将重复写按目标区间交给日志。
template <typename I>
bool WriteLogImageDispatch<I>::write_same(
    io::AioCompletion* aio_comp, io::Extents &&image_extents, bufferlist &&bl,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 头部重复写不进入数据区缓存。
  if (*image_dispatch_flags & io::IMAGE_DISPATCH_FLAG_CRYPTO_HEADER) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 本层负责完成，原请求不再继续分派。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 无目标字节时无需消费模式数据。
  if (preprocess_length(aio_comp, image_extents)) {
    return true;
  }

  // 以区间数计数，模式长度不影响完成次数。
  m_plugin_api.update_aio_comp(aio_comp, image_extents.size());
  // 每轮都向日志传递同一个缓冲区的右值引用，循环内没有复制模式。
  for (auto &extent : image_extents) {
    // 为本段重复写分配一次完成通知。
    io::C_AioRequest *req_comp = m_plugin_api.create_aio_request(aio_comp);
    // 由日志按本段目标长度处理传入的模式。
    m_image_cache->writesame(extent.first, extent.second,
                             std::move(bl), op_flags,
                             req_comp);
  }
  return true;
}

// 将比较与写入作为一个整体交给缓存判断。
template <typename I>
bool WriteLogImageDispatch<I>::compare_and_write(
    io::AioCompletion* aio_comp, io::Extents &&image_extents,
    bufferlist &&cmp_bl, bufferlist &&bl, uint64_t *mismatch_offset,
    int op_flags, const ZTracer::Trace &parent_trace,
    uint64_t tid, std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  // 头部比较写由后续层处理。
  if (*image_dispatch_flags & io::IMAGE_DISPATCH_FLAG_CRYPTO_HEADER) {
    return false;
  }

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 由日志路径独占这次比较写的完成责任。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 空范围不发起比较或替换。
  if (preprocess_length(aio_comp, image_extents)) {
    return true;
  }

  // 比较和可能发生的写入合计只等待一次回调。
  m_plugin_api.update_aio_comp(aio_comp, 1);
  // 把条件不满足等结果传回原镜像请求。
  io::C_AioRequest *req_comp = m_plugin_api.create_aio_request(aio_comp);
  // 传递两份不同用途的输入，保留不匹配位置的输出地址。
  m_image_cache->compare_and_write(
    std::move(image_extents), std::move(cmp_bl), std::move(bl),
    mismatch_offset, op_flags, req_comp);
  return true;
}

// 将刷新来源交给日志，由其决定需等待的同步范围。
template <typename I>
bool WriteLogImageDispatch<I>::flush(
    io::AioCompletion* aio_comp, io::FlushSource flush_source,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "tid=" << tid << dendl;

  // 本层接管这次刷新，向下刷新由日志另行发起。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;

  // 刷新没有数据区间，仍需等待一个结果。
  m_plugin_api.update_aio_comp(aio_comp, 1);

  // 创建与原镜像刷新关联的回调。
  io::C_AioRequest *req_comp = m_plugin_api.create_aio_request(aio_comp);
  // 由日志在对应的刷新条件满足或出错时通知。
  m_image_cache->flush(flush_source, req_comp);

  return true;
}

// 日志层不生成快照差异，返回假让分派器继续查找。
template <typename I>
bool WriteLogImageDispatch<I>::list_snaps(
    io::AioCompletion* aio_comp, io::Extents&& image_extents,
    io::SnapIds&& snap_ids,
    int list_snaps_flags, io::SnapshotDelta* snapshot_delta,
    const ZTracer::Trace &parent_trace, uint64_t tid,
    std::atomic<uint32_t>* image_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  return false;
}

// 集中处理没有有效字节的请求，避免等待不会发出的回调。
template <typename I>
bool WriteLogImageDispatch<I>::preprocess_length(
    io::AioCompletion* aio_comp, io::Extents &image_extents) const {
  // 对所有区间的字节数求和，非空列表也可能总长为零。
  auto total_bytes = io::util::get_extents_length(image_extents);
  // 仅在整批长度为零时走无子请求路径。
  if (total_bytes == 0) {
    // 登记零个待完成请求，使完成对象无需等待数据操作。
    m_plugin_api.update_aio_comp(aio_comp, 0);
    return true;
  }
  // 存在有效数据时由各操作自行决定子请求数。
  return false;
}

// 把失效回调直接交给日志，返回真表示已接管。
template <typename I>
bool WriteLogImageDispatch<I>::invalidate_cache(Context* on_finish) {
  // 缓存负责在失效流程结束后通知原调用方。
  m_image_cache->invalidate(on_finish);
  return true;
}

} // namespace io
} // namespace librbd

template class librbd::cache::WriteLogImageDispatch<librbd::ImageCtx>;
