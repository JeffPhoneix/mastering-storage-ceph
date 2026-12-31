// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_MIRROR_STATUS_WATCHER_H
#define CEPH_RBD_MIRROR_MIRROR_STATUS_WATCHER_H

#include "librbd/Watcher.h"

namespace librbd {
class ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {

// 在镜像元数据对象上维持观察，使服务端可以识别在线的状态发布者。
template <typename ImageCtxT = librbd::ImageCtx>
class MirrorStatusWatcher : protected librbd::Watcher {
public:
  // 使用状态写入所在的池连接和共享工作队列创建观察者。
  static MirrorStatusWatcher *create(librados::IoCtx &io_ctx,
                                     librbd::asio::ContextWQ *work_queue) {
    return new MirrorStatusWatcher(io_ctx, work_queue);
  }
  // 由持有者在异步操作结束后释放对象。
  void destroy() {
    delete this;
  }

  // 绑定镜像元数据对象，注册动作延迟到初始化。
  MirrorStatusWatcher(librados::IoCtx &io_ctx,
                      librbd::asio::ContextWQ *work_queue);
  // 观察注销由关闭接口负责。
  ~MirrorStatusWatcher() override;

  // 清理失联发布者的状态后注册本机观察，回调报告最终结果。
  void init(Context *on_finish);
  // 注销观察，后续状态清理由其他初始化流程触发。
  void shut_down(Context *on_finish);

protected:
  // 只应答对象通知，不在此解析镜像变化。
  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist &bl) override;
};

} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_MIRROR_STATUS_WATCHER_H
