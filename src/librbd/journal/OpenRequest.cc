// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/OpenRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::journal::OpenRequest: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace journal {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using util::C_DecodeTags;

// 绑定外层的锁和输出位置，供打开流程分阶段写回。
template <typename I>
OpenRequest<I>::OpenRequest(I *image_ctx, Journaler *journaler, ceph::mutex *lock,
                            journal::ImageClientMeta *client_meta,
                            uint64_t *tag_tid, journal::TagData *tag_data,
                            Context *on_finish)
  : m_image_ctx(image_ctx), m_journaler(journaler), m_lock(lock),
    m_client_meta(client_meta), m_tag_tid(tag_tid), m_tag_data(tag_data),
    m_on_finish(on_finish) {
}

// 先加载元数据再读取客户端缓存。
template <typename I>
void OpenRequest<I>::send() {
  send_init();
}

// 将初始化完成通知转到镜像工作队列。
template <typename I>
void OpenRequest<I>::send_init() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 等缓存装载后再进入客户端查找。
  m_journaler->init(create_async_context_callback(
    *m_image_ctx, create_context_callback<
      OpenRequest<I>, &OpenRequest<I>::handle_init>(this)));
}

// 从镜像自身的客户端记录提取标签类别。
template <typename I>
void OpenRequest<I>::handle_init(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 初始化失败时停止查询，交由持有者关闭实例。
  if (r < 0) {
    lderr(cct) << "failed to initialize journal: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // locate the master image client record
  cls::journal::Client client;
  // 用固定镜像客户端身份查找，复制对端的记录不能替代它。
  r = m_journaler->get_cached_client(Journal<ImageCtx>::IMAGE_CLIENT_ID,
                                     &client);
  // 缺失记录时无法确定标签类别。
  if (r < 0) {
    lderr(cct) << "failed to locate master image client" << dendl;
    finish(r);
    return;
  }

  librbd::journal::ClientData client_data;
  auto bl = client.data.cbegin();
  try {
    // 解开客户端记录的变体封装。
    decode(client_data, bl);
  // 将损坏的编码转成参数错误，避免异常逃出回调。
  } catch (const buffer::error &err) {
    lderr(cct) << "failed to decode client meta data: " << err.what()
               << dendl;
    finish(-EINVAL);
    return;
  }

  // 字节可解码仍须确认内部是镜像客户端类型。
  journal::ImageClientMeta *image_client_meta =
    std::get_if<journal::ImageClientMeta>(&client_data.client_meta);
  // 其他变体不能提供这里需要的镜像标签类别。
  if (image_client_meta == nullptr) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to extract client meta data" << dendl;
    finish(-EINVAL);
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << ": "
                 << "client: " << client << ", "
                 << "image meta: " << *image_client_meta << dendl;

  // 留下类别副本，下一阶段无需再读共享输出。
  m_tag_class = image_client_meta->tag_class;
  {
    // 在外层锁内发布客户端副本，标签还要等下一次回调。
    std::lock_guard locker{*m_lock};
    *m_client_meta = *image_client_meta;
  }

  // 释放输出锁再发查询，标签解码也要取同一把锁。
  send_get_tags();
}

// 让解码上下文持有异步返回的标签集合。
template <typename I>
void OpenRequest<I>::send_get_tags() {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 空集合返回 -ENOENT，否则解码器持锁写入末项编号并解码其数据。
  C_DecodeTags *tags_ctx = new C_DecodeTags(
    cct, m_lock, m_tag_tid, m_tag_data, create_async_context_callback(
      *m_image_ctx, create_context_callback<
        OpenRequest<I>, &OpenRequest<I>::handle_get_tags>(this)));
  // 只查询注册时记录的类别，避免混入其他类别的所有权。
  m_journaler->get_tags(m_tag_class, &tags_ctx->tags, tags_ctx);
}

// 接收查询与解码合并后的状态。
template <typename I>
void OpenRequest<I>::handle_get_tags(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 解码失败时编号可能已写回，不能据此认定打开成功。
  if (r < 0) {
    lderr(cct) << this << " " << __func__ << ": "
               << "failed to decode journal tags: " << cpp_strerror(r) << dendl;
  }

  // 原样返回结果，由调用方决定是否重放。
  finish(r);
}

// 结束对输出参数的借用。
template <typename I>
void OpenRequest<I>::finish(int r) {
  CephContext *cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 通知持有者后仅销毁打开请求。
  m_on_finish->complete(r);
  delete this;
}

} // namespace journal
} // namespace librbd

template class librbd::journal::OpenRequest<librbd::ImageCtx>;
