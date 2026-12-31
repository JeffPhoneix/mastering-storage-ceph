// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MirrorStatusWatcher.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::MirrorStatusWatcher: " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {

using librbd::util::create_rados_callback;

// 与状态写入共用镜像元数据对象，使观察身份可用于检查状态来源。
template <typename I>
MirrorStatusWatcher<I>::MirrorStatusWatcher(librados::IoCtx &io_ctx,
                                            librbd::asio::ContextWQ *work_queue)
  : Watcher(io_ctx, work_queue, RBD_MIRRORING) {
}

// 析构不发起异步注销，正常关闭需在此前完成。
template <typename I>
MirrorStatusWatcher<I>::~MirrorStatusWatcher() {
}

// 先清理失效状态，成功后再让本连接出现在观察者列表中。
template <typename I>
void MirrorStatusWatcher<I>::init(Context *on_finish) {
  dout(20) << dendl;

  // 保留外层初始化回调，由清理结果决定是否移交给注册步骤。
  on_finish = new LambdaContext(
    [this, on_finish] (int r) {
      // 清理失败直接返回原错误，避免误报观察已建立。
      if (r < 0) {
        derr << "error removing down statuses: " << cpp_strerror(r) << dendl;
        on_finish->complete(r);
        return;
      }
      // 由基类注册观察并负责完成原始回调。
      register_watch(on_finish);
    });

  librados::ObjectWriteOperation op;
  // 服务端删除来源已不在观察者集合中的本地和远端状态。
  librbd::cls_client::mirror_image_status_remove_down(&op);
  // 将对象操作的完成结果送入上面的清理回调。
  librados::AioCompletion *aio_comp = create_rados_callback(on_finish);

  // 提交成功只表示请求被接受，实际清理结果异步返回。
  int r = m_ioctx.aio_operate(RBD_MIRRORING, aio_comp, &op);
  ceph_assert(r == 0);
  // 释放提交方引用，回调仍由异步请求持有。
  aio_comp->release();
}

// 注销用于表明发布者在线的观察，完成结果直接交给更新器。
template <typename I>
void MirrorStatusWatcher<I>::shut_down(Context *on_finish) {
  dout(20) << dendl;

  // 这里只撤销观察，不逐条删除已写入的状态。
  unregister_watch(on_finish);
}

// 状态观察者无需根据载荷执行镜像分配或重放。
template <typename I>
void MirrorStatusWatcher<I>::handle_notify(uint64_t notify_id, uint64_t handle,
                                           uint64_t notifier_id,
                                           bufferlist &bl) {
  dout(20) << dendl;

  // 使用原通知编号和观察句柄发送空应答，避免发送方等待超时。
  bufferlist out;
  acknowledge_notify(notify_id, handle, out);
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::MirrorStatusWatcher<librbd::ImageCtx>;
