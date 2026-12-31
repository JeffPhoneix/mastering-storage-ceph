// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/MirroringWatcher.h"
#include "include/rbd_types.h"
#include "include/rados/librados.hpp"
#include "common/errno.h"
#include "common/Cond.h"
#include "librbd/Utils.h"
#include "librbd/watcher/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::MirroringWatcher: "

namespace librbd {

using namespace mirroring_watcher;
using namespace watcher;

using librbd::util::create_rados_callback;

namespace {

// 两种通知的应答超时均为 5000 毫秒，此值不限制后台复制耗时。
static const uint64_t NOTIFY_TIMEOUT_MS = 5000;

} // anonymous namespace

// 将监听目标固定为当前存储池和命名空间下的镜像目录对象。
template <typename I>
MirroringWatcher<I>::MirroringWatcher(librados::IoCtx &io_ctx,
                                      asio::ContextWQ *work_queue)
  : Watcher(io_ctx, work_queue, RBD_MIRRORING) {
}

// 让设置模式的调用方可以同步取得通知结果。
template <typename I>
int MirroringWatcher<I>::notify_mode_updated(librados::IoCtx &io_ctx,
                                              cls::rbd::MirrorMode mirror_mode) {
  // 用栈上的完成条件接收异步结果，即使回调先于等待发生也能取回完成码。
  C_SaferCond ctx;
  notify_mode_updated(io_ctx, mirror_mode, &ctx);
  // 等回调交付结果再退出，避免异步路径继续引用已销毁的条件对象。
  return ctx.wait();
}

// 广播已写入的模式，通知失败时由设置模式的调用方决定如何收尾。
template <typename I>
void MirroringWatcher<I>::notify_mode_updated(librados::IoCtx &io_ctx,
                                              cls::rbd::MirrorMode mirror_mode,
                                              Context *on_finish) {
  CephContext *cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  bufferlist bl;
  // 消息封装会写入模式更新操作码，接收端据此选择解码分支。
  encode(NotifyMessage{ModeUpdatedPayload{mirror_mode}}, bl);

  // 将 RADOS 的最终返回码交给 on_finish，供同步等待者或异步调用方使用。
  librados::AioCompletion *comp = create_rados_callback(on_finish);
  // 向目录对象的监听者发送通知，末参置空表示不收集各监听者的回复内容。
  int r = io_ctx.aio_notify(RBD_MIRRORING, comp, bl, NOTIFY_TIMEOUT_MS,
                            nullptr);
  // 这里只要求提交成功，等待应答超时等错误通过完成回调报告。
  ceph_assert(r == 0);
  // 释放提交方持有的引用，在途操作仍可触发回调。
  comp->release();
}

// 将单个镜像的异步状态通知封装为同步调用。
template <typename I>
int MirroringWatcher<I>::notify_image_updated(
    librados::IoCtx &io_ctx, cls::rbd::MirrorImageState mirror_image_state,
    const std::string &image_id, const std::string &global_image_id) {
  // 将栈上的条件对象作为完成回调，两个标识随同一条通知发送。
  C_SaferCond ctx;
  notify_image_updated(io_ctx, mirror_image_state, image_id, global_image_id,
                       &ctx);
  // 取回通知完成码后才离开作用域，无需等待监听者刷新镜像列表。
  return ctx.wait();
}

// 状态写入或目录项移除后通知监听者，移除路径即使发现条目已不存在也会发送禁用状态。
template <typename I>
void MirroringWatcher<I>::notify_image_updated(
    librados::IoCtx &io_ctx, cls::rbd::MirrorImageState mirror_image_state,
    const std::string &image_id, const std::string &global_image_id,
    Context *on_finish) {

  CephContext *cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  bufferlist bl;
  // 本地标识指向发送端的镜像，全局标识供不同站点关联同一镜像。
  encode(NotifyMessage{ImageUpdatedPayload{
      mirror_image_state, image_id, global_image_id}}, bl);

  // 由完成回调把通知结果交还给发起状态变更或移除的请求。
  librados::AioCompletion *comp = create_rados_callback(on_finish);
  // 仍向目录对象广播，监听者从载荷识别目标镜像，发送端无需逐份解析回复。
  int r = io_ctx.aio_notify(RBD_MIRRORING, comp, bl, NOTIFY_TIMEOUT_MS,
                            nullptr);
  // 断言只检查提交结果，异步通知失败不会在这里撤销目录变更。
  ceph_assert(r == 0);
  // 提交方不再访问完成对象，余下的引用由异步路径管理。
  comp->release();

}

// 基类放行通知后在此解码，按解码结果选择直接应答或交给访问器分派。
template <typename I>
void MirroringWatcher<I>::handle_notify(uint64_t notify_id, uint64_t handle,
                                        uint64_t notifier_id, bufferlist &bl) {
  CephContext *cct = this->m_cct;
  ldout(cct, 15) << ": notify_id=" << notify_id << ", "
                 << "handle=" << handle << dendl;


  NotifyMessage notify_message;
  try {
    auto iter = bl.cbegin();
    // 解码器按操作码构造载荷，能读出未知操作码时可走 UnknownPayload 分支。
    decode(notify_message, iter);
  } catch (const buffer::error &err) {
    lderr(cct) << ": error decoding image notification: " << err.what()
               << dendl;
    // 解码失败不会进入访问器，须自行用本次通知编号和监听句柄创建应答。
    Context *ctx = new C_NotifyAck(this, notify_id, handle);
    // 发送空应答，让发送端无需等到超时，但它无法据此判断消息是否解码成功。
    ctx->complete(0);
    // 丢弃未完整解码的消息，避免触发业务回调或重复应答。
    return;
  }

  // 访问器为选中的载荷创建应答上下文，处理函数返回真时由访问器立即完成它。
  std::visit(watcher::util::HandlePayloadVisitor<MirroringWatcher<I>>(
      this, notify_id, handle), notify_message.payload);
}

// 模式变化可能影响整个目录，交给派生类决定刷新范围。
template <typename I>
bool MirroringWatcher<I>::handle_payload(const ModeUpdatedPayload &payload,
                                         Context *on_notify_ack) {
  CephContext *cct = this->m_cct;
  ldout(cct, 20) << ": mode updated: " << payload.mirror_mode << dendl;
  // PoolWatcher 在此请求延迟刷新镜像列表。
  handle_mode_updated(payload.mirror_mode);
  // 刷新可以在应答之后执行，本函数不保留应答上下文。
  return true;
}

// 将镜像状态和两个标识一起交给派生类，保留状态枚举的完整含义。
template <typename I>
bool MirroringWatcher<I>::handle_payload(const ImageUpdatedPayload &payload,
                                         Context *on_notify_ack) {
  CephContext *cct = this->m_cct;
  ldout(cct, 20) << ": image state updated" << dendl;
  // PoolWatcher 仅将已启用状态归入待添加集合，其余状态归入待移除集合。
  handle_image_updated(payload.mirror_image_state, payload.image_id,
                       payload.global_image_id);
  // 允许立即应答，后续集合合并和监听者回调独立进行。
  return true;
}

// 忽略当前版本无法解释的操作，避免用未知载荷更新镜像状态。
template <typename I>
bool MirroringWatcher<I>::handle_payload(const UnknownPayload &payload,
                                         Context *on_notify_ack) {
  // 仍由访问器发送空应答，发送方无需为未知操作等到超时。
  return true;
}

} // namespace librbd

// 在此生成默认镜像上下文对应的监听器实例代码。
template class librbd::MirroringWatcher<librbd::ImageCtx>;
