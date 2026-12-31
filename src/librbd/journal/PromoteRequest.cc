// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/PromoteRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "journal/Settings.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/journal/OpenRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::journal::PromoteRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace journal {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

// 保存提升方式，供打开日志后结合旧标签判断前驱。
template <typename I>
PromoteRequest<I>::PromoteRequest(I *image_ctx, bool force, Context *on_finish)
  : m_image_ctx(image_ctx), m_force(force), m_on_finish(on_finish),
    m_lock(ceph::make_mutex("PromoteRequest::m_lock")) {
}

// 先获得镜像客户端类别和最新所有权。
template <typename I>
void PromoteRequest<I>::send() {
  send_open();
}

// 创建仅用于本次提升的日志实例。
template <typename I>
void PromoteRequest<I>::send_open() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 使用镜像客户端身份，后续提交更新该客户端的位置。
  m_journaler = new Journaler(m_image_ctx->md_ctx, m_image_ctx->id,
                              Journal<>::IMAGE_CLIENT_ID, {}, nullptr);
  // 将打开结果转回镜像工作队列。
  Context *ctx = create_async_context_callback(
    *m_image_ctx, create_context_callback<
      PromoteRequest<I>, &PromoteRequest<I>::handle_open>(this));
  // 借出锁和成员地址，接收分阶段写回的客户端与标签。
  auto open_req = OpenRequest<I>::create(m_image_ctx, m_journaler,
                                         &m_lock, &m_client_meta,
                                         &m_tag_tid, &m_tag_data, ctx);
  // 子请求自行释放，提升请求继续持有日志。
  open_req->send();
}

// 打开失败时终止提升，避免凭默认编号建立前驱。
template <typename I>
void PromoteRequest<I>::handle_open(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 保留打开错误并跳过尚未启动的追加器。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to open journal: " << cpp_strerror(r) << dendl;
    shut_down();
    return;
  }

  // 用实际读取的旧标签决定如何连接两个时期。
  allocate_tag();
}

// 为新主选择正常降级边界或强制提升边界。
template <typename I>
void PromoteRequest<I>::allocate_tag() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  journal::TagPredecessor predecessor;
  // 只有未强制且旧标签无主时，才按有序交接连接。
  if (!m_force && m_tag_data.mirror_uuid == Journal<>::ORPHAN_MIRROR_UUID) {
    // orderly promotion -- demotion epoch will have a single entry
    // so link to our predecessor (demotion) epoch
    // 以前一无主标签的条目号 1 表示降级边界。
    predecessor = TagPredecessor{Journal<>::ORPHAN_MIRROR_UUID, true, m_tag_tid,
                                 1};
  } else {
    // forced promotion -- create an epoch no peers can link against
    // 显式强制或旧标签非无主时均用本地前驱和条目号 0，阻断正常衔接。
    predecessor = TagPredecessor{Journal<>::LOCAL_MIRROR_UUID, true, m_tag_tid,
                                 0};
  }

  TagData tag_data;
  // 两个分支都将新时期的所有者设为本地。
  tag_data.mirror_uuid = Journal<>::LOCAL_MIRROR_UUID;
  // 保留刚才选择的前驱以供对端检查连续性。
  tag_data.predecessor = predecessor;

  bufferlist tag_bl;
  // 将所有者及前驱编码为标签载荷。
  encode(tag_data, tag_bl);

  Context *ctx = create_context_callback<
    PromoteRequest<I>, &PromoteRequest<I>::handle_allocate_tag>(this);
  // 在同一镜像标签类别中异步分配新时期。
  m_journaler->allocate_tag(m_client_meta.tag_class, tag_bl, &m_tag, ctx);
}

// 仅在新标签可用后才写入提升标记。
template <typename I>
void PromoteRequest<I>::handle_allocate_tag(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 分配失败时无需停追加，直接保存错误关闭。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to allocate tag: " << cpp_strerror(r) << dendl;
    shut_down();
    return;
  }

  // 用新编号取代构造前驱时使用的旧编号。
  m_tag_tid = m_tag.tid;
  // 让角色事件落在刚分配的本地时期。
  append_event();
}

// 写入可由重放端消费的角色切换标记。
template <typename I>
void PromoteRequest<I>::append_event() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 与降级共用事件格式，角色由标签数据区分。
  EventEntry event_entry{DemotePromoteEvent{}, {}};
  bufferlist event_entry_bl;
  // 序列化标记供日志追加。
  encode(event_entry, event_entry_bl);

  // 为本次标记启动追加器。
  m_journaler->start_append(0);
  // 保存追加凭据供刷新和提交使用。
  m_future = m_journaler->append(m_tag_tid, event_entry_bl);

  auto ctx = create_context_callback<
    PromoteRequest<I>, &PromoteRequest<I>::handle_append_event>(this);
  // 请求立即刷出，等待安全写入回调。
  m_future.flush(ctx);
}

// 用写入结果决定能否更新客户端进度。
template <typename I>
void PromoteRequest<I>::handle_append_event(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 失败时新标签可能已存在，此处不撤销标签。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to append promotion journal event: "
               << cpp_strerror(r) << dendl;
    // 未能写入标记也必须停止已启动的追加器。
    stop_append();
    return;
  }

  // 确认写入后再推进位置。
  commit_event();
}

// 将提升事件记入镜像自身的提交进度。
template <typename I>
void PromoteRequest<I>::commit_event() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 以追加凭据标记完成，位置刷新另行等待。
  m_journaler->committed(m_future);

  auto ctx = create_context_callback<
    PromoteRequest<I>, &PromoteRequest<I>::handle_commit_event>(this);
  // 主动刷新提交位置，不以此推断远端已追平。
  m_journaler->flush_commit_position(ctx);
}

// 将位置保存结果纳入提升请求返回值。
template <typename I>
void PromoteRequest<I>::handle_commit_event(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 位置刷新失败不能据此断言事件未写入。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to flush promote commit position: "
               << cpp_strerror(r) << dendl;
  }

  // 刷新结束后统一停止追加。
  stop_append();
}

// 先停追加器再关闭日志实例。
template <typename I>
void PromoteRequest<I>::stop_append() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  auto ctx = create_context_callback<
    PromoteRequest<I>, &PromoteRequest<I>::handle_stop_append>(this);
  // 由停止回调继续清理，不能提交后立即删除实例。
  m_journaler->stop_append(ctx);
}

// 合并停止结果，保留更早的失败原因。
template <typename I>
void PromoteRequest<I>::handle_stop_append(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 停止本身也可能令提升报错。
  if (r < 0) {
    // 仅在写入和位置刷新均未报错时采纳停止错误。
    if (m_ret_val == 0) {
      m_ret_val = r;
    }
    lderr(cct) << "failed to stop journal append: " << cpp_strerror(r) << dendl;
  }

  // 即使停止报错仍进入关闭流程。
  shut_down();
}

// 关闭本次提升独占的日志实例。
template <typename I>
void PromoteRequest<I>::shut_down() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 安排在镜像工作队列执行最终释放。
  Context *ctx = create_async_context_callback(
    *m_image_ctx, create_context_callback<
      PromoteRequest<I>, &PromoteRequest<I>::handle_shut_down>(this));
  // 等关闭完成后再释放实例。
  m_journaler->shut_down(ctx);
}

// 结束临时日志的寿命并转交关闭状态。
template <typename I>
void PromoteRequest<I>::handle_shut_down(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 关闭出错仍继续释放和通知。
  if (r < 0) {
    lderr(cct) << "failed to shut down journal: " << cpp_strerror(r) << dendl;
  }

  // 所有追加回调已结束，可释放短期实例。
  delete m_journaler;
  // 由最终收尾决定是否采用关闭错误。
  finish(r);
}

// 优先向外层报告最早失败的阶段。
template <typename I>
void PromoteRequest<I>::finish(int r) {
  // 若已有业务错误则覆盖本次关闭结果。
  if (m_ret_val < 0) {
    r = m_ret_val;
  }

  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 完成上层通知后销毁提升请求。
  m_on_finish->complete(r);
  delete this;
}

} // namespace journal
} // namespace librbd

template class librbd::journal::PromoteRequest<librbd::ImageCtx>;
