// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image_watcher/NotifyLockOwner.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/WatchNotifyTypes.h"
#include "librbd/watcher/Notifier.h"
#include <map>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image_watcher::NotifyLockOwner: " \
                           << this << " " << __func__

namespace librbd {

namespace image_watcher {

using namespace watch_notify;
using util::create_context_callback;

// 移入 ImageWatcher 已编码的消息，保留发送所需的引用和本次通知的完成回调。
NotifyLockOwner::NotifyLockOwner(ImageCtx &image_ctx,
                                 watcher::Notifier &notifier,
                                 bufferlist &&bl, Context *on_finish)
  : m_image_ctx(image_ctx), m_notifier(notifier), m_bl(std::move(bl)),
    m_on_finish(on_finish) {
}

// 启动一次通知，是否重试由接收结果的调用方决定。
void NotifyLockOwner::send() {
  send_notify();
}

// 提交异步广播，通知器收集应答后将 handle_notify 排入工作队列。
void NotifyLockOwner::send_notify() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  // 调用方用本地锁保护从检查独占锁归属到提交通知的过程，等待应答期间无需持续持锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  // 通知器先把外层应答解码到请求成员，再通过绑定到当前请求的回调交回状态码。
  m_notifier.notify(m_bl, &m_notify_response, create_context_callback<
    NotifyLockOwner, &NotifyLockOwner::handle_notify>(this));
}

// 按协议把唯一携带数据的应答视为锁持有者的回复，这里不按客户端标识核验锁归属。
void NotifyLockOwner::handle_notify(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": r=" << r << dendl;

  // 其他观察者未及时确认也会导致广播超时，此时锁持有者的回复可能已经到达。
  if (r < 0 && r != -ETIMEDOUT) {
    lderr(cct) << ": lock owner notification failed: " << cpp_strerror(r)
               << dendl;
    // 其余通知错误（包括外层应答解码失败）原样上报，不能再读取应答集合。
    finish(r);
    return;
  }

  // 暂存首份非空回复，遍历结束才能确定它是否唯一。
  bufferlist response;
  bool lock_owner_responded = false;
  // 逐个检查已确认通知的客户端，未应答的客户端不参与计数。
  for (auto &it : m_notify_response.acks) {
    // 空确认只说明收到了广播，不能据此推断锁持有者已受理请求。
    if (it.second.length() > 0) {
      // 第二份非空回复会使结果来源不唯一，即使两份内容相同也拒绝采用。
      if (lock_owner_responded) {
        lderr(cct) << ": duplicate lock owners detected" << dendl;
        // 将应答冲突报告给调用方，立即退出以免继续遍历已释放的成员。
        finish(-EINVAL);
        return;
      }
      // 记下已有候选并移走载荷，继续检查其余客户端是否也返回了数据。
      lock_owner_responded = true;
      response = std::move(it.second);
    }
  }

  // 即使广播成功且所有观察者都作了空确认，调用方仍需按未等到持锁者回复处理。
  if (!lock_owner_responded) {
    ldout(cct, 1) << ": no lock owners detected" << dendl;
    // 请求对端释放锁时，若独占锁状态机仍在等锁，这个超时会触发重新尝试获取锁。
    finish(-ETIMEDOUT);
    return;
  }

  try {
    // 从唯一非空载荷的起点读取内层消息。
    auto iter = response.cbegin();

    ResponseMessage response_message;
    using ceph::decode;
    // 按对端写入确认缓冲区的 ResponseMessage 格式解码。
    decode(response_message, iter);

    // 即使广播超时也采用对端结果，但对端同意释放锁并不代表已经释放。
    r = response_message.result;
    ldout(cct, 20) << " client responded with r=" << r << dendl;
  } catch (const buffer::error &err) {
    // 已收到载荷却无法解码，按无效回复上报，避免误判为无人应答。
    r = -EINVAL;
  }
  // 将对端返回码或内层解码错误交给同一条完成路径。
  finish(r);
}

// 结束本次通知，后续交锁或远程操作的进度由 ImageWatcher 跟踪。
void NotifyLockOwner::finish(int r) {
  // 先交回结果，让调用方能在通知失败时移除仍在等待的异步请求。
  m_on_finish->complete(r);
  // 回调已交付，释放消息和应答集合，借用的镜像上下文与通知器仍归外部所有。
  delete this;
}

} // namespace image_watcher
} // namespace librbd
