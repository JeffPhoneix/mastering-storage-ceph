// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/ResetRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Timer.h"
#include "common/WorkQueue.h"
#include "journal/Journaler.h"
#include "journal/Settings.h"
#include "include/ceph_assert.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/journal/CreateRequest.h"
#include "librbd/journal/RemoveRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::journal::ResetRequest: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace journal {

using util::create_async_context_callback;
using util::create_context_callback;

// 重置先读取原布局，只有读完并关闭旧句柄后才允许删除。
template<typename I>
void ResetRequest<I>::send() {
   init_journaler();
}

// 为读取日志头单独打开 Journaler，不在此句柄上启动回放。
template<typename I>
void ResetRequest<I>::init_journaler() {
  ldout(m_cct, 10) << dendl;

  // 用原镜像和客户端标识访问已有日志，布局由初始化结果提供。
  m_journaler = new Journaler(m_io_ctx, m_image_id, m_client_id, {}, nullptr);
  // 回调绑定当前请求，布局或错误由请求成员保存到关闭完成。
  Context *ctx = create_context_callback<
     ResetRequest<I>, &ResetRequest<I>::handle_init_journaler>(this);
  // 异步加载元数据，返回时还不能读取对象布局。
  m_journaler->init(ctx);
}

// 在旧日志仍可访问时备齐重建所需的三个布局参数。
template<typename I>
void ResetRequest<I>::handle_init_journaler(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 缺少旧日志就没有可继承的布局，保留该错误并转入关闭流程。
  if (r == -ENOENT) {
    ldout(m_cct, 5) << "journal does not exist" << dendl;
    m_ret_val = r;
  // 其余初始化错误同样阻止删除，不使用字段初值猜测布局。
  } else if (r < 0) {
    lderr(m_cct) << "failed to init journaler: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
  } else {
    int64_t pool_id;
    // 从已加载的元数据取对象大小指数、条带宽度和日志对象池编号。
    m_journaler->get_metadata(&m_order, &m_splay_width, &pool_id);

    // 编号为 -1 时沿用日志头所在池，留空池名即可。
    if (pool_id != -1) {
      librados::Rados rados(m_io_ctx);
      // 创建请求按名称打开对象池，趁删除前把编号反查成名称。
      r = rados.pool_reverse_lookup(pool_id, &m_object_pool_name);
      // 显式指定的池无法解析时禁止回退到默认池。
      if (r < 0) {
        lderr(m_cct) << "failed to lookup data pool: " << cpp_strerror(r)
                     << dendl;
        m_ret_val = r;
      }
    }
  }

  // 所有分支都先关闭临时句柄，关闭回调再决定是否继续。
  shut_down_journaler();
}

// 把销毁句柄和后续删除安排在调用方的操作队列上。
template<typename I>
void ResetRequest<I>::shut_down_journaler() {
  ldout(m_cct, 10) << dendl;

  // 包一层异步回调，避免在 Journaler 自己的回调栈上销毁它。
  Context *ctx = create_async_context_callback(
    m_op_work_queue, create_context_callback<
      ResetRequest<I>, &ResetRequest<I>::handle_journaler_shutdown>(this));
  // 等待关闭完成后才能释放初始化阶段分配的实例。
  m_journaler->shut_down(ctx);
}

// 关闭完成是删除前最后一道检查，前面的错误优先返回。
template<typename I>
void ResetRequest<I>::handle_journaler_shutdown(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 即使关闭报错也释放临时实例，后续子请求各自管理句柄。
  delete m_journaler;
  if (r < 0) {
    lderr(m_cct) << "failed to shut down journaler: " << cpp_strerror(r)
                 << dendl;
    // 只有读取布局和查池都成功时，关闭错误才是首个错误。
    if (m_ret_val == 0) {
      m_ret_val = r;
    }
  }

  // 任一步失败都在删除前完成请求，旧日志未被本请求删除。
  if (m_ret_val < 0) {
    finish(m_ret_val);
    return;
  }

  // 布局已保存且句柄已关闭，可以交给删除子请求。
  remove_journal();
}

// 删除旧日志及其历史，保留镜像本身。
template<typename I>
void ResetRequest<I>::remove_journal() {
  ldout(m_cct, 10) << dendl;

  // 将删除结果接回父请求，避免删除和创建同时操作同一日志头。
  Context *ctx = create_context_callback<
    ResetRequest<I>, &ResetRequest<I>::handle_remove_journal>(this);
  // 沿用同一池上下文、镜像和客户端，让子请求重新检查日志头。
  auto req = RemoveRequest<I>::create(m_io_ctx, m_image_id, m_client_id,
                                      m_op_work_queue, ctx);
  // 发起删除后由回调推进，不能据此认定旧日志已经消失。
  req->send();
}

// 只依据删除子请求的最终返回值决定是否重建。
template<typename I>
void ResetRequest<I>::handle_remove_journal(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 删除报错时可能已有部分副作用，原样返回且不叠加创建操作。
  if (r < 0) {
    lderr(m_cct) << "failed to remove journal: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 删除阶段若发现日志头已不存在也可返回成功，此时仍按先前保存的布局创建。
  create_journal();
}

// 沿用物理布局创建空日志，为镜像客户端建立新的标签类别。
template<typename I>
void ResetRequest<I>::create_journal() {
  ldout(m_cct, 10) << dendl;

  // 由创建子请求汇总建头、分配首个标签和注册客户端的结果。
  Context *ctx = create_context_callback<
    ResetRequest<I>, &ResetRequest<I>::handle_create_journal>(this);
  // 只指定新标签的属主，默认前驱没有有效提交位置。
  journal::TagData tag_data(m_mirror_uuid);
  // 请求新标签类别，旧日志的标签链和对端同步进度不会随布局复制。
  auto req = CreateRequest<I>::create(m_io_ctx, m_image_id, m_order,
                                      m_splay_width, m_object_pool_name,
                                      cls::journal::Tag::TAG_CLASS_NEW,
                                      tag_data, m_client_id, m_op_work_queue,
                                      ctx);
  // 启动重建，等待子请求完成必要的失败清理。
  req->send();
}

// 创建失败时子请求可尝试清理新日志，但无法恢复已删除的历史。
template<typename I>
void ResetRequest<I>::handle_create_journal(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "failed to create journal: " << cpp_strerror(r) << dendl;
  }
  // 向等待者传递创建结果，本层不自动重试。
  finish(r);
}

// 所有终止路径在此通知一次并回收请求。
template<typename I>
void ResetRequest<I>::finish(int r) {
   ldout(m_cct, 10) << "r=" << r << dendl;

   // 先唤醒 Journal::reset 的等待者，之后不再访问借用的上下文。
   m_on_finish->complete(r);
   // 请求自行销毁，调用方不能再用原指针重发。
   delete this;
}

} // namespace journal
} // namespace librbd

template class librbd::journal::ResetRequest<librbd::ImageCtx>;
