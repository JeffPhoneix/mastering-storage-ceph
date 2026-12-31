// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/TrashWatcher.h"
#include "include/rbd_types.h"
#include "include/rados/librados.hpp"
#include "common/errno.h"
#include "librbd/Utils.h"
#include "librbd/watcher/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::TrashWatcher: " << __func__ << ": "

namespace librbd {

using namespace trash_watcher;
using namespace watcher;

using librbd::util::create_rados_callback;

namespace {

// 回收站通知等待应答的超时为五千毫秒，与条目延迟删除期限无关。
static const uint64_t NOTIFY_TIMEOUT_MS = 5000;

} // anonymous namespace

// 将监听目标固定为当前池和命名空间中的回收站目录。
template <typename I>
TrashWatcher<I>::TrashWatcher(librados::IoCtx &io_ctx,
                              asio::ContextWQ *work_queue)
  : Watcher(io_ctx, work_queue, RBD_TRASH) {
}

// 向目录监听者广播已加入的条目，目录写入由调用方完成。
template <typename I>
void TrashWatcher<I>::notify_image_added(
    librados::IoCtx &io_ctx, const std::string& image_id,
    const cls::rbd::TrashImageSpec& trash_image_spec, Context *on_finish) {
  CephContext *cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  bufferlist bl;
  // 把镜像标识和完整条目一起编码，接收者可据此判断来源和清理时间。
  encode(NotifyMessage{ImageAddedPayload{image_id, trash_image_spec}}, bl);

  // 将异步通知的最终结果交还调用方提供的上下文。
  librados::AioCompletion *comp = create_rados_callback(on_finish);
  // 直接向目录对象发送，不收集响应内容，也不计入 Watcher 实例的外发通知。
  int r = io_ctx.aio_notify(RBD_TRASH, comp, bl, NOTIFY_TIMEOUT_MS, nullptr);
  // 零只代表提交成功，释放本地完成句柄引用后仍由异步回调报结果。
  ceph_assert(r == 0);
  comp->release();
}

// 删除或恢复都可能移出回收站，此事件只说明目录关系已解除。
template <typename I>
void TrashWatcher<I>::notify_image_removed(librados::IoCtx &io_ctx,
                                           const std::string& image_id,
                                           Context *on_finish) {
  CephContext *cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  bufferlist bl;
  // 移出事件只携带镜像标识，接收者无需依赖已移除的条目。
  encode(NotifyMessage{ImageRemovedPayload{image_id}}, bl);

  // 删除和恢复路径都会等待通知结果，通知失败只记日志，保留已完成的目录变更。
  librados::AioCompletion *comp = create_rados_callback(on_finish);
  // 沿用目录通知超时，忽略每个监听者的响应载荷。
  int r = io_ctx.aio_notify(RBD_TRASH, comp, bl, NOTIFY_TIMEOUT_MS, nullptr);
  ceph_assert(r == 0);
  // 交回本地引用，不在当前线程等待应答。
  comp->release();
}

// 根据消息中的操作类型分派回收站事件，发送方身份不参与选择。
template <typename I>
void TrashWatcher<I>::handle_notify(uint64_t notify_id, uint64_t handle,
                                    uint64_t notifier_id, bufferlist &bl) {
  CephContext *cct = this->m_cct;
  ldout(cct, 15) << "notify_id=" << notify_id << ", "
                 << "handle=" << handle << dendl;


  NotifyMessage notify_message;
  try {
    // 从缓冲起点解码消息，得到带具体类型的载荷。
    auto iter = bl.cbegin();
    decode(notify_message, iter);
  } catch (const buffer::error &err) {
    lderr(cct) << "error decoding image notification: " << err.what()
               << dendl;
    // 损坏的消息不交给派生类，仍按原通知编号和监听句柄发空应答。
    Context *ctx = new C_NotifyAck(this, notify_id, handle);
    ctx->complete(0);
    return;
  }

  // 通用访问器创建应答上下文，处理函数返回真时由它完成。
  std::visit(watcher::util::HandlePayloadVisitor<TrashWatcher<I>>(
    this, notify_id, handle), notify_message.payload);
}

// 将新增条目直接交给具体监听者，不保留应答上下文。
template <typename I>
bool TrashWatcher<I>::handle_payload(const ImageAddedPayload &payload,
                                     Context *on_notify_ack) {
  CephContext *cct = this->m_cct;
  ldout(cct, 20) << dendl;
  // 把标识和条目同时传给派生类，由其决定后续是否安排删除。
  handle_image_added(payload.image_id, payload.trash_image_spec);
  // 此时可以应答，无需等待派生类安排的后台清理执行。
  return true;
}

// 移出事件只要求派生类接收标识，允许消费者忽略此事件。
template <typename I>
bool TrashWatcher<I>::handle_payload(const ImageRemovedPayload &payload,
                                     Context *on_notify_ack) {
  CephContext *cct = this->m_cct;
  ldout(cct, 20) << dendl;
  // 保留事件中的镜像标识，不按名称重新查找条目。
  handle_image_removed(payload.image_id);
  // 交由访问器立即应答，避免重复完成同一上下文。
  return true;
}

// 对无法识别的操作仅确认收到，不调用任一已知事件处理函数。
template <typename I>
bool TrashWatcher<I>::handle_payload(const UnknownPayload &payload,
                                     Context *on_notify_ack) {
  return true;
}

} // namespace librbd

template class librbd::TrashWatcher<librbd::ImageCtx>;
