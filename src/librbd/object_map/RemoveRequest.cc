// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/RemoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::RemoveRequest: "

namespace librbd {
namespace object_map {

using util::create_rados_callback;

// 保存禁用特性的调用上下文，计数从零开始。
template <typename I>
RemoveRequest<I>::RemoveRequest(I *image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx), m_on_finish(on_finish) {
}

// 直接发起版本枚举，无需先加载映射内容。
template <typename I>
void RemoveRequest<I>::send() {
  send_remove_object_map();
}

// 在同一个登记阶段发出全部删除，防止回调过早结束请求。
template <typename I>
void RemoveRequest<I>::send_remove_object_map() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << dendl;

  // 持有镜像写锁直到提交完毕，期间快照目录不能被增删。
  std::unique_lock image_locker{m_image_ctx->image_lock};
  std::vector<uint64_t> snap_ids;
  // 先纳入 HEAD，再逐一追加快照映射，不删除镜像数据对象。
  snap_ids.push_back(CEPH_NOSNAP);
  for (auto it : m_image_ctx->snap_info) {
    snap_ids.push_back(it.first);
  }

  // 在镜像锁内再取请求锁，首个回调也必须等整批登记结束才能扣数。
  std::lock_guard locker{m_lock};
  // 同一实例不能叠加另一批在途删除。
  ceph_assert(m_ref_counter == 0);

  // 每个版本单独计数，先加一再让异步回调有机会运行。
  for (auto snap_id : snap_ids) {
    m_ref_counter++;
    // 只定位该版本的对象映射元数据。
    std::string oid(ObjectMap<>::object_map_name(m_image_ctx->id, snap_id));
    using klass = RemoveRequest<I>;
    // 所有删除共用同一请求，由返回非空上下文的回调结束其生命周期。
    librados::AioCompletion *comp =
      create_rados_callback<klass, &klass::handle_remove_object_map>(this);

    // 提交成功只代表已受理，对象缺失等结果在回调中判断。
    int r = m_image_ctx->md_ctx.aio_remove(oid, comp);
    ceph_assert(r == 0);
    // 交还本次提交持有的句柄引用。
    comp->release();
  }
}

// 按取得请求锁的顺序合并结果，最后一次回调负责通知上层。
template <typename I>
Context *RemoveRequest<I>::handle_remove_object_map(int *result) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << __func__ << ": r=" << *result << dendl;

  {
    // 与发送循环互斥，确保看到的是整批登记后的剩余数。
    std::lock_guard locker{m_lock};
    // 一次回调只消费一个尚未结算的删除名额。
    ceph_assert(m_ref_counter > 0);
    m_ref_counter--;

    // 对象已不存在符合删除目的，不用它覆盖已记录的其他错误。
    if (*result < 0 && *result != -ENOENT) {
      lderr(cct) << "failed to remove object map: " << cpp_strerror(*result)
		 << dendl;
      // 多个实质错误并存时，以最后记下的一个为准。
      m_error_result = *result;
    }
    // 还有删除在途，返回空指针让适配器保留本请求。
    if (m_ref_counter > 0) {
      return nullptr;
    }
  }
  // 计数归零后没有其他回调会再写错误码，优先返回已记录的失败。
  if (m_error_result < 0) {
    *result = m_error_result;
  }
  // 若未记录错误则保留末次结果，包括上层可接受的 ENOENT。
  return m_on_finish;
}

} // namespace object_map
} // namespace librbd

template class librbd::object_map::RemoveRequest<librbd::ImageCtx>;
