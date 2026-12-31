// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/CreateRequest.h"
#include "include/ceph_assert.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "osdc/Striper.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::CreateRequest: "

namespace librbd {
namespace object_map {

using util::create_context_callback;
using util::create_rados_callback;

// 绑定启用特性的上下文，此时尚未向元数据池写入。
template <typename I>
CreateRequest<I>::CreateRequest(I *image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx), m_on_finish(on_finish) {
}

// 用所有版本中最大的逻辑长度检查布局能否用对象映射表示。
template <typename I>
void CreateRequest<I>::send() {
  CephContext *cct = m_image_ctx->cct;

  // 先取 HEAD 字节数，镜像缩小后旧快照可能比它更大。
  uint64_t max_size = m_image_ctx->size;

  {
    // 独占镜像锁，使遍历快照目录和随后按 ID 取大小期间目录保持稳定。
    std::unique_lock image_locker{m_image_ctx->image_lock};
    // 即使没有快照，也要给 HEAD 发出一次调整请求。
    m_snap_ids.push_back(CEPH_NOSNAP);
    // 逐个保留快照 ID，同时把历史最大字节数纳入上限检查。
    for (auto it : m_image_ctx->snap_info) {
      max_size = std::max(max_size, it.second.size);
      m_snap_ids.push_back(it.first);
    }

    // 按条带布局折算的对象数不能超过对象类允许的条目上限。
    if (ObjectMap<>::is_compatible(m_image_ctx->layout, max_size)) {
      // 仍持有镜像锁，直接为刚收集的各版本构造写请求。
      send_object_map_resize();
      return;
    }
  }

  lderr(cct) << "image size not compatible with object map" << dendl;
  // 超限时已离开锁域，直接通知上层，未进入聚合回调的自动销毁路径。
  m_on_finish->complete(-EINVAL);
}

// 每个版本独立提交，全部返回后才向上层报告一次结果。
template <typename I>
void CreateRequest<I>::send_object_map_resize() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 将聚合完成接到本请求的终态处理函数。
  Context *ctx = create_context_callback<
    CreateRequest<I>, &CreateRequest<I>::handle_object_map_resize>(this);
  // 聚合器保留回调中最先收到的负值，后续成功不会覆盖它。
  C_Gather *gather_ctx = new C_Gather(cct, ctx);

  // 各版本写入不同的元数据对象，完成顺序可以不同于提交顺序。
  for (auto snap_id : m_snap_ids) {
    librados::ObjectWriteOperation op;
    // 最大长度只用于准入，每张表按对应版本的实际字节数定长。
    uint64_t snap_size = m_image_ctx->get_image_size(snap_id);

    // 按布局换算条目数，仅把新增条目标成不存在，已有前缀沿用原状态。
    cls_client::object_map_resize(&op, Striper::get_num_objects(
				    m_image_ctx->layout, snap_size),
				  OBJECT_NONEXISTENT);

    // 用镜像 ID 和版本 ID 区分 HEAD 与快照映射。
    std::string oid(ObjectMap<>::object_map_name(m_image_ctx->id, snap_id));
    // 提交前先登记子回调，避免快速返回的操作漏计。
    librados::AioCompletion *comp = create_rados_callback(gather_ctx->new_sub());
    // 返回值只检查异步提交，写入结果由子回调交给聚合器。
    int r = m_image_ctx->md_ctx.aio_operate(oid, comp, &op);
    ceph_assert(r == 0);
    // 释放提交方的完成句柄引用，无需等待其他版本。
    comp->release();
  }
  // 全部子回调登记完才允许触发总回调，已经收齐时可立即完成。
  gather_ctx->activate();
}

// 整批失败时不在这里删除已经写入的其他版本。
template <typename I>
Context *CreateRequest<I>::handle_object_map_resize(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << ": r=" << *result << dendl;

  if (*result < 0) {
    lderr(cct) << "object map resize failed: " << cpp_strerror(*result)
	       << dendl;
  }
  // 状态回调适配器通知上层后销毁请求，错误码保持不变。
  return m_on_finish;
}

} // namespace object_map
} // namespace librbd

template class librbd::object_map::CreateRequest<librbd::ImageCtx>;
