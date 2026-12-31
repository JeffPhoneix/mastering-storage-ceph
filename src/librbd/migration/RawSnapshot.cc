// -*- mode:c++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/RawSnapshot.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ReadResult.h"
#include "librbd/migration/SourceSpecBuilder.h"
#include "librbd/migration/StreamInterface.h"

namespace librbd {
namespace migration {

namespace {

// 历史快照可通过此字段指定导出名。
const std::string NAME_KEY{"name"};

} // anonymous namespace

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::RawSnapshot::OpenRequest " \
                           << this << " " << __func__ << ": "

// 用一次性请求跟踪单个流从打开到容量可用的过程。
template <typename I>
struct RawSnapshot<I>::OpenRequest {
  // 格式层持有版本对象，请求借用它写回流和元数据。
  RawSnapshot* raw_snapshot;
  // 保存格式层的子回调，直到成功或清理完毕。
  Context* on_finish;

  // 将本次打开和对应的版本表条目关联起来。
  OpenRequest(RawSnapshot* raw_snapshot, Context* on_finish)
    : raw_snapshot(raw_snapshot), on_finish(on_finish) {
  }

  // 从已构造的流开始，容量查询依赖打开成功。
  void send() {
    open_stream();
  }

  // 把流的打开结果接回当前请求。
  void open_stream() {
    auto cct = raw_snapshot->m_image_ctx->cct;
    ldout(cct, 10) << dendl;

    // 回调保留请求地址，终点由 finish 自行释放。
    auto ctx = util::create_context_callback<
      OpenRequest, &OpenRequest::handle_open_stream>(this);
    // 流可同步完成，调用后不再访问请求成员。
    raw_snapshot->m_stream->open(ctx);
  }

  // 区分未能打开和已经能查询大小的流。
  void handle_open_stream(int r) {
    auto cct = raw_snapshot->m_image_ctx->cct;
    ldout(cct, 10) << "r=" << r << dendl;

    // 打开失败直接上报，成员中的流仍可由格式层统一关闭。
    if (r < 0) {
      lderr(cct) << "failed to open stream: " << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }

    // 只有取得长度，RAW 版本才能对外提供容量。
    get_image_size();
  }

  // 将流的总字节数作为该版本的逻辑容量。
  void get_image_size() {
    auto cct = raw_snapshot->m_image_ctx->cct;
    ldout(cct, 10) << dendl;

    // 为写回容量后的成功或回收分支登记回调。
    auto ctx = util::create_context_callback<
      OpenRequest, &OpenRequest::handle_get_image_size>(this);
    // 输出直接指向版本成员，跨越异步查询仍有效。
    raw_snapshot->m_stream->get_size(&raw_snapshot->m_snap_info.size, ctx);
  }

  // 容量查询决定已打开的流能否保留供读取。
  void handle_get_image_size(int r) {
    auto cct = raw_snapshot->m_image_ctx->cct;
    ldout(cct, 10) << "r=" << r << ", "
                   << "image_size=" << raw_snapshot->m_snap_info.size << dendl;

    // 查询失败时流已经打开，先关闭再交回错误。
    if (r < 0) {
      lderr(cct) << "failed to open stream: " << cpp_strerror(r) << dendl;
      close_stream(r);
      return;
    }

    // 成功时流留在版本内，后续读复用它。
    finish(0);
  }

  // 在等待关闭时保存最初的容量查询错误。
  void close_stream(int r) {
    auto cct = raw_snapshot->m_image_ctx->cct;
    ldout(cct, 10) << dendl;

    // 忽略关闭回调自己的状态，向外传递捕获的查询错误。
    auto ctx = new LambdaContext([this, r](int) {
      handle_close_stream(r);
    });
    // 等到底层关闭完成后才撤销版本对流的持有。
    raw_snapshot->m_stream->close(ctx);
  }

  // 完成局部回收，避免格式层随后再次关闭同一个流。
  void handle_close_stream(int r) {
    auto cct = raw_snapshot->m_image_ctx->cct;
    ldout(cct, 10) << "r=" << r << dendl;

    // 清空指针使外层清理能辨认已经关闭的版本。
    raw_snapshot->m_stream.reset();

    // 将原失败交给整组打开请求。
    finish(r);
  }

  // 通知版本表后只销毁一次性请求，快照对象由外层管理。
  void finish(int r) {
    auto cct = raw_snapshot->m_image_ctx->cct;
    ldout(cct, 10) << "r=" << r << dendl;

    on_finish->complete(r);
    delete this;
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::RawSnapshot: " << this \
                           << " " << __func__ << ": "

// 初始化空的快照元数据，名字和长度分别在打开的两个阶段补齐。
template <typename I>
RawSnapshot<I>::RawSnapshot(I* image_ctx,
                            const json_spirit::mObject& json_object,
                            const SourceSpecBuilder<I>* source_spec_builder,
                            uint64_t index)
  : m_image_ctx(image_ctx), m_json_object(json_object),
    m_source_spec_builder(source_spec_builder), m_index(index),
    m_snap_info({}, {}, 0, {}, 0, 0, {}) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;
}

// 从本版本描述建立独立数据流，RAW 不依赖前驱内容。
template <typename I>
void RawSnapshot<I>::open(SnapshotInterface* previous_snapshot,
                          Context* on_finish) {
  auto cct = m_image_ctx->cct;

  // special-case for treating the HEAD revision as a snapshot
  // HEAD 不进入历史目录，因此不解析快照名。
  if (m_index != CEPH_NOSNAP) {
    auto& name_val = m_json_object[NAME_KEY];
    // 给出字符串时按原值使用，包括空字符串。
    if (name_val.type() == json_spirit::str_type) {
      m_snap_info.name = name_val.get_str();
    } else if (name_val.type() == json_spirit::null_type) {
      // 缺省或显式为空值时生成随机名字，重新打开时可能不同。
      uuid_d uuid_gen;
      uuid_gen.generate_random();

      m_snap_info.name = uuid_gen.to_string();
    } else {
      lderr(cct) << "invalid snapshot name" << dendl;
      // 拒绝其他类型，尚无底层流需要释放。
      on_finish->complete(-EINVAL);
      return;
    }
  }

  ldout(cct, 10) << "name=" << m_snap_info.name << dendl;

  // 按当前版本的 stream 描述选择后端。
  int r = m_source_spec_builder->build_stream(m_json_object, &m_stream);
  // 构造失败时直接完成格式层的子请求。
  if (r < 0) {
    lderr(cct) << "failed to build migration stream handler: "
               << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  // 把完成责任转给会自行销毁的打开请求。
  auto req = new OpenRequest(this, on_finish);
  req->send();
}

// 允许打开失败的版本参与整组关闭。
template <typename I>
void RawSnapshot<I>::close(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 流未建立或已经在容量失败路径回收，直接报告清理完成。
  if (!m_stream) {
    on_finish->complete(0);
    return;
  }

  // 正常关闭由后端通知，当前对象仍保留流指针。
  m_stream->close(on_finish);
}

// 将逻辑字节区间原样交给该版本的流。
template <typename I>
void RawSnapshot<I>::read(io::AioCompletion* aio_comp,
                          io::Extents&& image_extents,
                          io::ReadResult&& read_result, int op_flags,
                          int read_flags,
                          const ZTracer::Trace &parent_trace) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 先将结果及原始区间交给异步完成对象，供回调组装数据。
  aio_comp->read_result = std::move(read_result);
  aio_comp->read_result.set_image_extents(image_extents);

  // 即使包含多段范围，流对外也只完成一次。
  aio_comp->set_request_count(1);
  // 从结果缓冲的第零字节起按原请求顺序填入各段。
  auto ctx = new io::ReadResult::C_ImageReadRequest(aio_comp,
                                                    0, image_extents);

  // raw directly maps the image-extent IO down to a byte IO extent
  // 回调持有接收缓冲，并在读完后向异步完成对象结算。
  m_stream->read(std::move(image_extents), &ctx->bl, ctx);
}

// 查询完整版本的分配情况，跨版本的缩容由格式层处理。
template <typename I>
void RawSnapshot<I>::list_snap(io::Extents&& image_extents,
                               int list_snaps_flags,
                               io::SparseExtents* sparse_extents,
                               const ZTracer::Trace &parent_trace,
                               Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // raw directly maps the image-extent IO down to a byte IO extent
  // 物理与逻辑偏移相同，流直接向调用方的区间集追加结果。
  m_stream->list_sparse_extents(std::move(image_extents), sparse_extents,
                                on_finish);
}

} // namespace migration
} // namespace librbd

template class librbd::migration::RawSnapshot<librbd::ImageCtx>;
