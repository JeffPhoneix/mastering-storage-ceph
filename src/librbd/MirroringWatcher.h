// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRRORING_WATCHER_H
#define CEPH_LIBRBD_MIRRORING_WATCHER_H

#include "include/int_types.h"
#include "include/rados/librados_fwd.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Watcher.h"
#include "librbd/mirroring_watcher/Types.h"

namespace librbd {

// 基类用此工作队列调度监听任务。
namespace asio { struct ContextWQ; }
namespace watcher {
namespace util {
// 访问器按载荷类型选择处理函数，并根据返回值决定何时应答。
template <typename> struct HandlePayloadVisitor;
}
}

// 在镜像目录对象上收发复制模式和单个镜像的状态变更，消息中不携带复制进度。
template <typename ImageCtxT = librbd::ImageCtx>
class MirroringWatcher : public Watcher {
  // 允许通用访问器调用本类私有的载荷处理重载。
  friend struct watcher::util::HandlePayloadVisitor<MirroringWatcher<ImageCtxT>>;

public:
  // 构造时确定监听目标，调用方还需通过基类的 register_watch 注册监听。
  MirroringWatcher(librados::IoCtx &io_ctx, asio::ContextWQ *work_queue);

  // 同步返回模式变更通知的结果，模式本身由调用方预先写入。
  static int notify_mode_updated(librados::IoCtx &io_ctx,
                                 cls::rbd::MirrorMode mirror_mode);
  // 异步发送新模式，由 on_finish 接收 RADOS 通知的完成码。
  static void notify_mode_updated(librados::IoCtx &io_ctx,
                                  cls::rbd::MirrorMode mirror_mode,
                                  Context *on_finish);

  // 等待单个镜像的状态通知完成，返回值不反映对端数据复制进度。
  static int notify_image_updated(librados::IoCtx &io_ctx,
                                  cls::rbd::MirrorImageState mirror_image_state,
                                  const std::string &image_id,
                                  const std::string &global_image_id);
  // 一并发送本地和全局镜像标识，通知完成时回调 on_finish。
  static void notify_image_updated(librados::IoCtx &io_ctx,
                                   cls::rbd::MirrorImageState mirror_image_state,
                                   const std::string &image_id,
                                   const std::string &global_image_id,
                                   Context *on_finish);

  // 派生类可据新模式安排目录刷新，返回后即可应答。
  virtual void handle_mode_updated(cls::rbd::MirrorMode mirror_mode) = 0;
  // 两个标识引用本次消息中的字符串，派生类若要异步使用需自行保存副本。
  virtual void handle_image_updated(cls::rbd::MirrorImageState state,
                                    const std::string &image_id,
                                    const std::string &global_image_id) = 0;

private:
  // 转交模式变更并返回真，由访问器完成 on_notify_ack。
  bool handle_payload(const mirroring_watcher::ModeUpdatedPayload &payload,
                      Context *on_notify_ack);
  // 转交单个镜像的状态后即可应答，无需等待派生类的后台任务。
  bool handle_payload(const mirroring_watcher::ImageUpdatedPayload &payload,
                      Context *on_notify_ack);
  // 对可解码但操作码未知的消息只应答，跳过业务回调。
  bool handle_payload(const mirroring_watcher::UnknownPayload &payload,
                      Context *on_notify_ack);

  // 接收基类放行的通知，用通知编号和监听句柄标识本次应答。
  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist &bl) override;
};

} // namespace librbd

// 默认镜像上下文的模板实例由实现文件提供。
extern template class librbd::MirroringWatcher<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRRORING_WATCHER_H
