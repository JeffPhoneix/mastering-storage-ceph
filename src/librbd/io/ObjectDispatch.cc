// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ObjectDispatch.h"
#include "common/dout.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/io/ObjectRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::ObjectDispatch: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

using librbd::util::data_object_name;

// 核心处理器与对象分派器共用所属镜像上下文。
template <typename I>
ObjectDispatch<I>::ObjectDispatch(I* image_ctx)
  : m_image_ctx(image_ctx) {
}

// 核心层无需排空私有缓存，通过异步通知完成关闭。
template <typename I>
void ObjectDispatch<I>::shut_down(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 投递成功结果，避免在关闭调用栈内直接回调。
  m_image_ctx->asio_engine->post(on_finish, 0);
}

// 将读区间交给对象请求，保留可选版本输出。
template <typename I>
bool ObjectDispatch<I>::read(
    uint64_t object_no, ReadExtents* extents, IOContext io_context,
    int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
    uint64_t* version, int* object_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "object_no=" << object_no << " " << *extents << dendl;

  // 先声明本层是最后一站，实际读结果仍由回调给出。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 传递快照视图和父读策略，下层将数据直接填入原区间。
  auto req = new ObjectReadRequest<I>(m_image_ctx, object_no, extents,
                                      io_context, op_flags, read_flags,
                                      parent_trace, version, on_dispatched);
  // 对象映射确认缺失或读回 -ENOENT 时转入父读判断，禁用父读就返回 -ENOENT。
  req->send();
  // 返回真停止遍历，对象请求在 finish 中先通知内嵌回调再自行销毁。
  return true;
}

// 将丢弃范围和克隆策略交给对象写流程。
template <typename I>
bool ObjectDispatch<I>::discard(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    IOContext io_context, int discard_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;

  // 无需后续层再执行丢弃，结束时间由对象请求决定。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 对象请求根据整段、尾段或中段选择删除、截断或清零。
  auto req = new ObjectDiscardRequest<I>(m_image_ctx, object_no, object_off,
                                         object_len, io_context, discard_flags,
                                         parent_trace, on_dispatched);
  // 发起丢弃，结束后通过层回调进入最终完成链。
  req->send();
  // 已接管该范围，禁止分派器重复向下发送。
  return true;
}

// 将普通对象写移交给负责对象映射和父数据复制的请求。
template <typename I>
bool ObjectDispatch<I>::write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& data,
    IOContext io_context, int op_flags, int write_flags,
    std::optional<uint64_t> assert_version,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << data.length() << dendl;

  // 预先设定终态，让快速返回的写回调也能正确收尾。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 移交数据并保留排他创建和可选版本约束。
  auto req = new ObjectWriteRequest<I>(m_image_ctx, object_no, object_off,
                                       std::move(data), io_context, op_flags,
                                       write_flags, assert_version,
                                       parent_trace, on_dispatched);
  // 启用写时复制时，存在性断言返回 -ENOENT 会在对象请求内部转入复制流程。
  req->send();
  // 写结果随后沿回调返回，此处只表示接管。
  return true;
}

// 将已满足模式对齐条件的片段交给对象重复写。
template <typename I>
bool ObjectDispatch<I>::write_same(
    uint64_t object_no, uint64_t object_off, uint64_t object_len,
    LightweightBufferExtents&& buffer_extents, ceph::bufferlist&& data,
    IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, int* object_dispatch_flags,
    uint64_t* journal_tid, DispatchResult* dispatch_result,
    Context** on_finish, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << object_len << dendl;

  // 本层给出最终写结果，回调成功时无需续发。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 以目标字节数控制重复次数，仅转移一份模式。
  auto req = new ObjectWriteSameRequest<I>(m_image_ctx, object_no,
                                           object_off, object_len,
                                           std::move(data), io_context,
                                           op_flags, parent_trace,
                                           on_dispatched);
  // 发起重复写并把完成通知交还内嵌分派回调。
  req->send();
  // 分派器停止遍历，不能再次使用已移走的模式。
  return true;
}

// 在一次对象请求中执行比较和替换。
template <typename I>
bool ObjectDispatch<I>::compare_and_write(
    uint64_t object_no, uint64_t object_off, ceph::bufferlist&& cmp_data,
    ceph::bufferlist&& write_data, IOContext io_context, int op_flags,
    const ZTracer::Trace &parent_trace, uint64_t* mismatch_offset,
    int* object_dispatch_flags, uint64_t* journal_tid,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << object_off << "~" << write_data.length() << dendl;

  // 将比较结果作为终态返回，不在对象分派链内重启。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 移入预期值和新值，下层将失配位置换算为镜像坐标。
  auto req = new ObjectCompareAndWriteRequest<I>(m_image_ctx, object_no,
                                                 object_off,
                                                 std::move(cmp_data),
                                                 std::move(write_data),
                                                 io_context, mismatch_offset,
                                                 op_flags, parent_trace,
                                                 on_dispatched);
  // 核心层将比较失配转为 -EILSEQ，直接结束本次写。
  req->send();
  // 接管成功不表示比较已经通过。
  return true;
}

// 为一个对象的全部查询范围启动快照差异计算。
template <typename I>
bool ObjectDispatch<I>::list_snaps(
    uint64_t object_no, io::Extents&& extents, SnapIds&& snap_ids,
    int list_snap_flags, const ZTracer::Trace &parent_trace,
    SnapshotDelta* snapshot_delta, int* object_dispatch_flags,
    DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << data_object_name(m_image_ctx, object_no) << " "
                 << "extents=" << extents << ", "
                 << "snap_ids=" << snap_ids << dendl;

  // 结果由此对象请求直接回填，不再交给其他层合并。
  *dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 转移区间和快照序列，保留汇总方提供的输出槽位。
  auto req = ObjectListSnapsRequest<I>::create(
    m_image_ctx, object_no, std::move(extents), std::move(snap_ids),
    list_snap_flags, parent_trace, snapshot_delta, on_dispatched);
  // 下层先校验快照数量，少于两个时异步返回参数错误。
  req->send();
  // 无论校验结果如何，均由本次请求负责回调。
  return true;
}

} // namespace io
} // namespace librbd

template class librbd::io::ObjectDispatch<librbd::ImageCtx>;
