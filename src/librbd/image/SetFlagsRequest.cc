// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/SetFlagsRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::SetFlagsRequest: "

namespace librbd {
namespace image {

using util::create_context_callback;
using util::create_rados_callback;

// 启用和禁用特性共用此请求，分别传入要置位或清零的值。
template <typename I>
SetFlagsRequest<I>::SetFlagsRequest(I *image_ctx, uint64_t flags,
				    uint64_t mask, Context *on_finish)
  : m_image_ctx(image_ctx), m_flags(flags), m_mask(mask),
    m_on_finish(on_finish) {
}

// 启动一批头对象更新，完成由汇聚回调驱动。
template <typename I>
void SetFlagsRequest<I>::send() {
  // 在发送阶段才读取镜像当前可见的快照集合。
  send_set_flags();
}

// 将每个版本的掩码更新作为独立的对象操作提交。
template <typename I>
void SetFlagsRequest<I>::send_set_flags() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 独占镜像锁直到全部提交，避免刷新在枚举与提交之间重建快照索引。
  std::unique_lock image_locker{m_image_ctx->image_lock};
  std::vector<uint64_t> snap_ids;
  // HEAD 不在快照表中，即使没有快照也要提交这一项。
  snap_ids.push_back(CEPH_NOSNAP);
  // 取快照表的数字键，避免按名称重新解析版本。
  for (auto it : m_image_ctx->snap_info) {
    snap_ids.push_back(it.first);
  }

  // 让最后完成的汇聚动作把结果传给本请求的状态回调。
  Context *ctx = create_context_callback<
    SetFlagsRequest<I>, &SetFlagsRequest<I>::handle_set_flags>(this);
  // 汇聚器记住最先收到的负错误码，仍等待其余子写完成。
  C_Gather *gather_ctx = new C_Gather(cct, ctx);

  // 每轮新建操作，所有版本共用同一个头对象但各自独立成功或失败。
  for (auto snap_id : snap_ids) {
    librados::ObjectWriteOperation op;
    // 由对象类按掩码合并该版本的旧值，无需客户端先读再写。
    cls_client::set_flags(&op, snap_id, m_flags, m_mask);

    // 提交前登记子回调，快速返回的写也计入这一批。
    librados::AioCompletion *comp =
      create_rados_callback(gather_ctx->new_sub());
    // 向元数据池发起写入，实际结果由对应的子回调接收。
    int r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, comp, &op);
    // 此处只断言提交成功，随后释放提交方的完成句柄引用。
    ceph_assert(r == 0);
    comp->release();
  }
  // 全部子项登记结束后才允许汇聚器触发最终回调。
  gather_ctx->activate();
}

// 汇总结束后原样传递结果，已成功的版本保持新值。
template <typename I>
Context *SetFlagsRequest<I>::handle_set_flags(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << ": r=" << *result << dendl;

  // 任一子写失败都会让整批报告错误。
  if (*result < 0) {
    lderr(cct) << "set_flags failed: " << cpp_strerror(*result)
	       << dendl;
  }
  // 适配器使用原结果完成调用方并销毁请求。
  return m_on_finish;
}

} // namespace image
} // namespace librbd

template class librbd::image::SetFlagsRequest<librbd::ImageCtx>;
