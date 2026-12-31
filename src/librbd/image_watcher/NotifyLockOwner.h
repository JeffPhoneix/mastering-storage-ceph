// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_WATCHER_NOTIFY_LOCK_OWNER_H
#define CEPH_LIBRBD_IMAGE_WATCHER_NOTIFY_LOCK_OWNER_H

#include "include/buffer.h"
#include "librbd/watcher/Types.h"

class Context;

namespace librbd {

struct ImageCtx;

namespace watcher { class Notifier; }

namespace image_watcher {

// 向镜像的所有观察者发出一次通知，从应答中选出独占锁持有者的回复。
class NotifyLockOwner {
public:
  // 接收已编码的消息和非空完成回调，调用方须调用一次 send，之后由请求自行销毁。
  static NotifyLockOwner *create(ImageCtx &image_ctx,
                                 watcher::Notifier &notifier,
                                 bufferlist &&bl, Context *on_finish) {
    // 在堆上保存请求，使发送函数返回后异步回调仍能访问应答缓冲区。
    return new NotifyLockOwner(image_ctx, notifier, std::move(bl), on_finish);
  }

  // 借用镜像上下文与通知器，调用方需保证二者在请求使用期间有效。
  NotifyLockOwner(ImageCtx &image_ctx, watcher::Notifier &notifier,
                  bufferlist &&bl, Context *on_finish);

  // 调用方持有本地 owner_lock 时提交，通知结果经 on_finish 异步返回。
  void send();

private:
  // 发送时检查该镜像的锁，回调时仍从这里取得日志上下文。
  ImageCtx &m_image_ctx;
  // 复用 ImageWatcher 绑定到镜像头对象的通知器。
  watcher::Notifier &m_notifier;

  // 保存从调用方移入的 NotifyMessage 编码，供底层广播。
  bufferlist m_bl;
  // 通知器按客户端标识填入应答，超时时也可能已收到部分回复。
  watcher::NotifyResponse m_notify_response;
  // 此回调只报告本次通知的结果，异步快照的最终结果由 ImageWatcher 另行接收。
  Context *m_on_finish;

  // 提交消息并把应答集合的写入位置交给通知器。
  void send_notify();
  // 综合通知状态与非空应答的数量，决定能否采用对端返回码。
  void handle_notify(int r);

  // 各条路径都先通知调用方再销毁请求，返回后不能再访问成员。
  void finish(int r);
};

} // namespace image_watcher
} // namespace librbd

#endif // CEPH_LIBRBD_IMAGE_WATCHER_NOTIFY_LOCK_OWNER_H
