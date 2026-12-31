// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/watcher/Notifier.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/watcher/Types.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::watcher::Notifier: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace watcher {

// aio_notify 按毫秒计时，每次广播给监听者留出五秒应答。
const uint64_t Notifier::NOTIFY_TIMEOUT = 5000;

// 保存本次通知的回调链，响应对象仍由调用方持有。
Notifier::C_AioNotify::C_AioNotify(Notifier *notifier, NotifyResponse *response,
                                   Context *on_finish)
  : notifier(notifier), response(response), on_finish(on_finish) {
}

// 把 RADOS 返回的应答集合解码到调用方指定的位置。
void Notifier::C_AioNotify::finish(int r) {
  // 未要求收集应答时直接保留传输状态。
  if (response != nullptr) {
    // 超时仍可能收到锁持有者的应答，其他错误则不尝试读回包。
    if (r == 0 || r == -ETIMEDOUT) {
      try {
        // 从本次通知独享的回包起点依次读取应答和超时名单。
        auto it = out_bl.cbegin();
        decode(*response, it);
      } catch (const buffer::error &err) {
        // 回包损坏时用消息错误覆盖原状态，调用方不能依赖部分解码的结果。
        r = -EBADMSG;
      }
    }
  }
  // 包括解码失败在内的所有路径都要归还一次在途计数。
  notifier->handle_notify(r, on_finish);
}

// 固定通知目标，并为每个发送器单独创建保护在途状态的锁。
Notifier::Notifier(asio::ContextWQ *work_queue, IoCtx &ioctx,
                   const std::string &oid)
  : m_work_queue(work_queue), m_ioctx(ioctx), m_oid(oid),
    m_aio_notify_lock(ceph::make_mutex(util::unique_lock_name(
      "librbd::object_watcher::Notifier::m_aio_notify_lock", this))) {
  // 沿用目标池所属客户端的上下文记录通知状态。
  m_cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
}

// 析构时检查上层是否已排空仍会回访本实例的通知。
Notifier::~Notifier() {
  // 与完成路径互斥，等它结束计数更新和回调入队。
  std::lock_guard aio_notify_locker{m_aio_notify_lock};
  // 这里不会主动取消仍持有本实例指针的请求。
  ceph_assert(m_pending_aio_notifies == 0);
}

// 给释放锁或关闭镜像的流程提供等待发送排空的入口。
void Notifier::flush(Context *on_finish) {
  // 检查计数和登记等待者必须连续，避免错过最后一次完成。
  std::lock_guard aio_notify_locker{m_aio_notify_lock};
  // 当前没有在途通知时，后续新发送不会推迟这次排空。
  if (m_pending_aio_notifies == 0) {
    // 即使无需等待也交给工作队列，避免在这里直接调用上层。
    m_work_queue->queue(on_finish, 0);
    return;
  }

  // 归零前新登记的发送也会延长等待，最后一个完成者负责唤醒全部等待者。
  m_aio_notify_flush_ctxs.push_back(on_finish);
}

// 先登记在途通知，再向目标对象提交异步广播。
void Notifier::notify(bufferlist &bl, NotifyResponse *response,
                      Context *on_finish) {
  {
    // 与并发的排空检查和其他通知的完成扣减共用一把锁。
    std::lock_guard aio_notify_locker{m_aio_notify_lock};
    // 提交前就计入，防止排空路径漏掉正在准备的发送。
    ++m_pending_aio_notifies;

    ldout(m_cct, 20) << "pending=" << m_pending_aio_notifies << dendl;
  }

  // 离开计数临界区后建立回调，回包缓冲区随该上下文存活。
  C_AioNotify *ctx = new C_AioNotify(this, response, on_finish);
  // 让 librados 完成时把本次操作的返回码交给上下文。
  librados::AioCompletion *comp = util::create_rados_callback(ctx);
  // 发送已编码的负载，异步结果写入上下文而非调用栈。
  int r = m_ioctx.aio_notify(m_oid, comp, bl, NOTIFY_TIMEOUT, &ctx->out_bl);
  // 这里只检查提交成功，应答或超时由完成回调报告。
  ceph_assert(r == 0);
  // 释放提交方的完成对象引用，在途操作仍可触发回调。
  comp->release();
}

// 结清一条通知，并在计数归零时先安排所有排空回调。
void Notifier::handle_notify(int r, Context *on_finish) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 持锁直到排队结束，避免新发送或排空检查插入归零和移交之间。
  std::lock_guard aio_notify_locker{m_aio_notify_lock};
  // 每次完成都应有一次尚未抵扣的发送登记。
  ceph_assert(m_pending_aio_notifies > 0);
  // 失败的通知也已结束，无需让排空流程继续等待。
  --m_pending_aio_notifies;

  ldout(m_cct, 20) << "pending=" << m_pending_aio_notifies << dendl;
  // 只有最后一个完成者才能取走本轮等待者。
  if (m_pending_aio_notifies == 0) {
    // 按登记顺序逐个移交等待排空的上下文。
    for (auto ctx : m_aio_notify_flush_ctxs) {
      // 排空只报告已无在途通知，单次发送失败也返回零给等待者。
      m_work_queue->queue(ctx, 0);
    }
    // 队列已接管这些回调，下一轮归零时不能重复提交。
    m_aio_notify_flush_ctxs.clear();
  }

  // 调用者可只发送通知而不接收单次完成事件。
  if (on_finish != nullptr) {
    // 本次结果在排空回调之后入队，排空完成并不保证业务回调已执行。
    m_work_queue->queue(on_finish, r);
  }
}

} // namespace watcher
} // namespace librbd
