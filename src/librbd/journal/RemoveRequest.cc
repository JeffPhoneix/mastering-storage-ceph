// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/dout.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "journal/Settings.h"
#include "include/ceph_assert.h"
#include "librbd/Utils.h"
#include "librbd/journal/RemoveRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::Journal::RemoveRequest: "

namespace librbd {

using util::create_context_callback;

namespace journal {

// 保存待删除日志的身份和完成通知。
template<typename I>
RemoveRequest<I>::RemoveRequest(IoCtx &ioctx, const std::string &image_id,
                                const std::string &client_id,
                                ContextWQ *op_work_queue,
                                Context *on_finish)
  : m_ioctx(ioctx), m_image_id(image_id), m_image_client_id(client_id),
    m_op_work_queue(op_work_queue), m_on_finish(on_finish) {
  // 从头所在池取得共享计时服务的上下文。
  m_cct = reinterpret_cast<CephContext *>(m_ioctx.cct());
}

// 删除前先判断日志是否已不存在。
template<typename I>
void RemoveRequest<I>::send() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  // 探测允许重复清理已删除的日志。
  stat_journal();
}

// 创建独立日志实例探测头对象。
template<typename I>
void RemoveRequest<I>::stat_journal() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  // 借用共享计时器及保护其操作的锁。
  ImageCtx::get_timer_instance(m_cct, &m_timer, &m_timer_lock);
  // 使用调用方指定的镜像和客户端定位日志。
  m_journaler = new Journaler(m_op_work_queue, m_timer, m_timer_lock, m_ioctx,
                              m_image_id, m_image_client_id, {}, nullptr);

  using klass = RemoveRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_stat_journal>(this);

  // 先异步检查头，避免对不存在的日志执行初始化。
  m_journaler->exists(ctx);
}

// 把探测时头已消失视作达到删除目标。
template<typename I>
Context *RemoveRequest<I>::handle_stat_journal(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  // 其他错误无法证明头已删除，保留原码关闭。
  if ((*result < 0) && (*result != -ENOENT)) {
    lderr(m_cct) << "failed to stat journal header: " << cpp_strerror(*result) << dendl;
    shut_down_journaler(*result);
    return nullptr;
  }

  // 此处缺失直接成功，区别于稍后初始化时的缺失。
  if (*result == -ENOENT) {
    shut_down_journaler(0);
    return nullptr;
  }

  // 仅在头存在时加载日志布局。
  init_journaler();
  return nullptr;
}

// 为清理数据对象准备日志元数据。
template<typename I>
void RemoveRequest<I>::init_journaler() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  using klass = RemoveRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_init_journaler>(this);

  // 初始化完成后才能判断是否继续删除。
  m_journaler->init(ctx);
}

// 按初始化错误类型决定是否尝试清理。
template<typename I>
Context *RemoveRequest<I>::handle_init_journaler(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  // 除缺失外的错误阻止删除，避免在未知状态继续。
  if ((*result < 0) && (*result != -ENOENT)) {
    lderr(m_cct) << "failed to init journaler: " << cpp_strerror(*result) << dendl;
    shut_down_journaler(*result);
    return nullptr;
  }

  // 初始化返回 -ENOENT 仍会尝试删除，此分支未检查底层对象清理器是否已建立。
  remove_journal();
  return nullptr;
}

// 请求底层先清理数据对象再删除头。
template<typename I>
void RemoveRequest<I>::remove_journal() {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  using klass = RemoveRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_remove_journal>(this);

  // 传入强制标志，底层将其交给日志对象清理器。
  m_journaler->remove(true, ctx);
}

// 接收底层删除链最终返回的状态。
template<typename I>
Context *RemoveRequest<I>::handle_remove_journal(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  // 实际删除报错时不再像探测阶段那样豁免缺失。
  if (*result < 0) {
    lderr(m_cct) << "failed to remove journal: " << cpp_strerror(*result) << dendl;
  }

  // 删除失败也要收回临时实例。
  shut_down_journaler(*result);
  return nullptr;
}

// 暂存业务结果并等待日志实例停用。
template<typename I>
void RemoveRequest<I>::shut_down_journaler(int r) {
  ldout(m_cct, 20) << this << " " << __func__ << dendl;

  // 区分原操作结果和关闭结果。
  m_r_saved = r;

  using klass = RemoveRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_journaler_shutdown>(this);

  // 关闭回调负责最后的释放与通知。
  m_journaler->shut_down(ctx);
}

// 关闭失败只记日志，调用方收到的是关闭前的结果。
template<typename I>
Context *RemoveRequest<I>::handle_journaler_shutdown(int *result) {
  ldout(m_cct, 20) << __func__ << ": r=" << *result << dendl;

  if (*result < 0) {
    lderr(m_cct) << "failed to shut down journaler: " << cpp_strerror(*result) << dendl;
  }

  // 日志实例停止后才释放。
  delete m_journaler;

  if (m_r_saved == 0) {
    ldout(m_cct, 20) << "done." << dendl;
  }

  // 交付保存的返回码，本请求随后自行销毁。
  m_on_finish->complete(m_r_saved);
  delete this;

  return nullptr;
}

} // namespace journal
} // namespace librbd

template class librbd::journal::RemoveRequest<librbd::ImageCtx>;
