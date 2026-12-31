// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/StandardPolicy.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/asio/ContextWQ.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::journal::StandardPolicy: "

namespace librbd {
namespace journal {

// 独占锁获取流程持有镜像共享锁调用此策略，等待回调后才继续。
template<typename I>
void StandardPolicy<I>::allocate_tag_on_lock(Context *on_finish) {
  // 上游已成功打开日志，此路径必须能访问镜像当前的日志实例。
  ceph_assert(m_image_ctx->journal != nullptr);

  // Journal 在内部锁下比较标签属主与本地标识，取得独占锁本身不代表已升为主端。
  if (!m_image_ctx->journal->is_tag_owner()) {
    lderr(m_image_ctx->cct) << "local image not promoted" << dendl;
    // 将权限错误排入操作队列，取锁流程收到错误后转入关闭日志的分支。
    m_image_ctx->op_work_queue->queue(on_finish, -EPERM);
    return;
  }

  // 由 Journal 复核属主并从缓存的提交位置构造前驱，分配和解码结果交给原回调。
  m_image_ctx->journal->allocate_local_tag(on_finish);
}

} // namespace journal
} // namespace librbd

template class librbd::journal::StandardPolicy<librbd::ImageCtx>;
