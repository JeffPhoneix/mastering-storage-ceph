// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/WriteImageStateRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/mirror/snapshot/Utils.h"

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::WriteImageStateRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

namespace {

// 按实际编码格式测量状态头占用的字节数。
static size_t header_length() {
  bufferlist bl;
  ImageStateHeader header;

  using ceph::encode;
  // 对象数按固定宽度编码，默认值也能测出最终头部长度。
  encode(header, bl);

  // 返回包含编码封装在内的长度，供分片计算使用。
  return bl.length();
}

}
using librbd::util::create_rados_callback;

// 先编码正文以确定分片总数，再把带总数的头部放到正文之前。
template <typename I>
WriteImageStateRequest<I>::WriteImageStateRequest(I *image_ctx,
                                                  uint64_t snap_id,
                                                  const ImageState &image_state,
                                                  Context *on_finish)
  // 保留快照归属和状态副本，按配置的默认阶数计算每片可容纳的字节数。
  : m_image_ctx(image_ctx), m_snap_id(snap_id), m_image_state(image_state),
    m_on_finish(on_finish), m_object_size(
      1 << image_ctx->config.template get_val<uint64_t>("rbd_default_order")) {
  bufferlist bl;
  // 将镜像状态编码到临时缓冲区，取得正文的确切长度。
  encode(m_image_state, bl);

  // 总字节数恰为分片大小的整数倍时仍多计一个对象，最高序号分片此时长度为零。
  m_object_count = 1 + (header_length() + bl.length()) / m_object_size;
  // 把初始总数固定在头部，后续递减写入计数不会改变它。
  ImageStateHeader header(m_object_count);

  // 读端先从零号对象解析头部，获知需要顺序读取多少个对象。
  encode(header, m_bl);
  // 接入已编码的正文，后续切片统一从头部起算偏移。
  m_bl.claim_append(bl);
}

// 启动串行写入，后续分片由前一片的完成回调驱动。
template <typename I>
void WriteImageStateRequest<I>::send() {
  write_object();
}

// 按下标倒序写，使含头部的零号对象在其他分片成功后才提交。
template <typename I>
void WriteImageStateRequest<I>::write_object() {
  CephContext *cct = m_image_ctx->cct;
  // 必须还有未提交的对象，避免无符号计数递减时下溢。
  ceph_assert(m_object_count > 0);

  // 先减一得到从零开始的下标，首次写入总数减一对应的尾片。
  m_object_count--;

  // 同一快照的不同分片以对象名末尾的序号区分。
  auto oid = util::image_state_object_name(m_image_ctx, m_snap_id,
                                           m_object_count);
  ldout(cct, 15) << oid << dendl;

  // 从完整编码串起点计算当前分片的字节偏移。
  size_t off = m_object_count * m_object_size;
  // 尾片只取剩余字节，偏移恰在末尾时长度为零。
  size_t len = std::min(m_bl.length() - off, m_object_size);
  bufferlist bl;
  // 截出本次写入范围，保留完整缓冲区供低序号分片使用。
  bl.substr_of(m_bl, off, len);

  librados::ObjectWriteOperation op;
  // 整对象覆盖可截掉同名旧对象中超出新长度的尾部。
  op.write_full(bl);

  // 让完成回调接收当前对象的写入结果并决定是否继续。
  librados::AioCompletion *comp = create_rados_callback<
    WriteImageStateRequest<I>,
    &WriteImageStateRequest<I>::handle_write_object>(this);
  // 通过元数据池提交状态对象写入，断言只检查提交结果。
  int r = m_image_ctx->md_ctx.aio_operate(oid, comp, &op);
  ceph_assert(r == 0);
  // 提交方释放句柄引用，异步完成仍由回调接收。
  comp->release();
}

// 当前对象成功后才推进倒序写入，零号对象的结果决定能否报成功。
template <typename I>
void WriteImageStateRequest<I>::handle_write_object(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 首个写错误即终止，已写成功的高序号对象不会在这里回滚。
  if (r < 0) {
    lderr(cct) << "failed to write object: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 当前下标为零说明带头部的对象也已写完。
  if (m_object_count == 0) {
    finish(0);
    return;
  }

  // 还有更低序号的分片，继续提交下一次覆盖写。
  write_object();
}

// 向创建快照或保存状态的调用者交付整组写入的结果。
template <typename I>
void WriteImageStateRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 15) << "r=" << r << dendl;

  // 先完成外层回调，再随请求释放状态副本和编码缓冲区。
  m_on_finish->complete(r);
  delete this;
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::WriteImageStateRequest<librbd::ImageCtx>;
