// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/DemoteRequest.h"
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
#define dout_prefix *_dout << "librbd::journal::DemoteRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace journal {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

// 为一次降级绑定外层镜像和回调，单独保护打开流程的输出。
template <typename I>
DemoteRequest<I>::DemoteRequest(I &image_ctx, Context *on_finish)
  : m_image_ctx(image_ctx), m_on_finish(on_finish),
    m_lock(ceph::make_mutex("DemoteRequest::m_lock")) {
}

// 检查退出路径是否已收回临时日志实例。
template <typename I>
DemoteRequest<I>::~DemoteRequest() {
  ceph_assert(m_journaler == nullptr);
}

// 降级先从持久化标签核实主角色。
template <typename I>
void DemoteRequest<I>::send() {
  open_journaler();
}

// 打开专用日志实例取得当前类别、标签编号和所有权。
template <typename I>
void DemoteRequest<I>::open_journaler() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  // 以镜像自身的身份访问提交位置，不能使用复制对端的身份。
  m_journaler = new Journaler(m_image_ctx.md_ctx, m_image_ctx.id,
                              Journal<>::IMAGE_CLIENT_ID, {}, nullptr);
  // 把打开结果转回镜像工作队列再判断角色。
  auto ctx = create_async_context_callback(
    m_image_ctx, create_context_callback<
      DemoteRequest<I>, &DemoteRequest<I>::handle_open_journaler>(this));
  // 交给打开请求在同一把锁保护下分阶段填入输出。
  auto req = OpenRequest<I>::create(&m_image_ctx, m_journaler, &m_lock,
                                    &m_client_meta, &m_tag_tid, &m_tag_data,
                                    ctx);
  // 打开请求自行释放，日志实例仍由降级请求持有。
  req->send();
}

// 仅当最新标签归本地所有时才允许让出主角色。
template <typename I>
void DemoteRequest<I>::handle_open_journaler(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 无法打开就保留错误，直接关闭尚未启动追加的实例。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to open journal: " << cpp_strerror(r) << dendl;
    shut_down_journaler();
    return;
  // 远端所有或已无主都不满足本地降级的前提。
  } else if (m_tag_data.mirror_uuid != Journal<>::LOCAL_MIRROR_UUID) {
    // 以参数错误拒绝再次写入无主标签。
    m_ret_val = -EINVAL;
    lderr(cct) << "image is not currently the primary" << dendl;
    shut_down_journaler();
    return;
  }

  // 校验通过后读取本地已提交的位置。
  allocate_tag();
}

// 将原主的提交边界编码到新无主标签。
template <typename I>
void DemoteRequest<I>::allocate_tag() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  cls::journal::Client client;
  // 打开阶段解出的类别不含提交游标，需另取客户端记录。
  int r = m_journaler->get_cached_client(Journal<>::IMAGE_CLIENT_ID, &client);
  // 无法取得记录与记录中尚无提交是两种情况，前者终止降级。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to retrieve client: " << cpp_strerror(r) << dendl;
    shut_down_journaler();
    return;
  }

  TagPredecessor predecessor;
  // 即使没有已提交条目，前驱身份仍为本地。
  predecessor.mirror_uuid = Journal<>::LOCAL_MIRROR_UUID;
  // 空位置列表保留默认的无效提交标志。
  if (!client.commit_position.object_positions.empty()) {
    // 取首项的一对标签号和条目号，不混用其他对象的位置。
    auto position = client.commit_position.object_positions.front();
    // 只有实际取得位置才允许对端使用下面两个编号。
    predecessor.commit_valid = true;
    predecessor.tag_tid = position.tag_tid;
    predecessor.entry_tid = position.entry_tid;
  }

  TagData tag_data;
  // 新时期暂不指定接任者，由后续提升建立本地所有权。
  tag_data.mirror_uuid = Journal<>::ORPHAN_MIRROR_UUID;
  // 把原主及其可用的提交位置一起交给新时期。
  tag_data.predecessor = std::move(predecessor);

  bufferlist tag_bl;
  // 编码所有权及前驱，供读取标签的一方判断衔接关系。
  encode(tag_data, tag_bl);

  auto ctx = create_context_callback<
    DemoteRequest<I>, &DemoteRequest<I>::handle_allocate_tag>(this);
  // 沿用镜像客户端类别，异步接收新标签及其编号。
  m_journaler->allocate_tag(m_client_meta.tag_class, tag_bl, &m_tag, ctx);
}

// 分配完成后切换追加所用的时期。
template <typename I>
void DemoteRequest<I>::handle_allocate_tag(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 分配失败时尚未启动追加器，直接关闭。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to allocate tag: " << cpp_strerror(r) << dendl;
    shut_down_journaler();
    return;
  }

  // 覆盖打开时取得的旧编号，避免把降级事件写回原主时期。
  m_tag_tid = m_tag.tid;
  // 在新时期留下可被重放端读取的条目。
  append_event();
}

// 将角色标记写入无主标签并等其安全写入。
template <typename I>
void DemoteRequest<I>::append_event() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  // 升降级共用同一事件类型，方向由标签所有者表达。
  EventEntry event_entry{DemotePromoteEvent{}, {}};
  bufferlist event_entry_bl;
  // 生成追加接口接收的事件字节串。
  encode(event_entry, event_entry_bl);

  // 以零作为在途追加上限参数启动追加器，随后显式刷出唯一的降级标记。
  m_journaler->start_append(0);
  // 保存这次追加的凭据，此时尚不能推进提交位置。
  m_future = m_journaler->append(m_tag_tid, event_entry_bl);

  auto ctx = create_context_callback<
    DemoteRequest<I>, &DemoteRequest<I>::handle_append_event>(this);
  // 主动刷出标记，由回调确认结果。
  m_future.flush(ctx);

}

// 区分标记写入失败与后续提交位置刷新失败。
template <typename I>
void DemoteRequest<I>::handle_append_event(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 写入失败不标记已提交，也不在这里撤销已分配的标签。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to append demotion journal event: " << cpp_strerror(r)
               << dendl;
    // 即使写入失败，已启动的追加器仍须停止。
    stop_append();
    return;
  }

  // 只有安全写入的标记才可计入本地进度。
  commit_event();
}

// 先标记事件完成，再要求保存镜像客户端位置。
template <typename I>
void DemoteRequest<I>::commit_event() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  // 使用同一次追加的凭据推进本客户端游标。
  m_journaler->committed(m_future);

  auto ctx = create_context_callback<
    DemoteRequest<I>, &DemoteRequest<I>::handle_commit_event>(this);
  // 等待位置刷新结果，此处不等待远端重放。
  m_journaler->flush_commit_position(ctx);
}

// 记录游标刷新结果并汇入停止追加路径。
template <typename I>
void DemoteRequest<I>::handle_commit_event(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 位置刷新失败时事件本身可能已经写入。
  if (r < 0) {
    m_ret_val = r;
    lderr(cct) << "failed to flush demotion commit position: "
               << cpp_strerror(r) << dendl;
  }

  // 无论刷新是否成功，都要先停追加再关日志。
  stop_append();
}

// 将追加器的停止结果交给独立回调。
template <typename I>
void DemoteRequest<I>::stop_append() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  auto ctx = create_context_callback<
    DemoteRequest<I>, &DemoteRequest<I>::handle_stop_append>(this);
  // 等追加器退出后才满足日志关闭前提。
  m_journaler->stop_append(ctx);
}

// 追加停止失败也继续清理日志实例。
template <typename I>
void DemoteRequest<I>::handle_stop_append(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 捕获追加器收尾阶段独有的错误。
  if (r < 0) {
    // 已有写入或刷新错误时保留原始原因。
    if (m_ret_val == 0) {
      m_ret_val = r;
    }
    lderr(cct) << "failed to stop journal append: " << cpp_strerror(r) << dendl;
  }

  // 追加阶段已结束，转入统一关闭路径。
  shut_down_journaler();
}

// 未启动追加或已停追加的路径都在这里关闭。
template <typename I>
void DemoteRequest<I>::shut_down_journaler() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  // 将最终释放工作切回镜像操作队列。
  Context *ctx = create_async_context_callback(
    m_image_ctx, create_context_callback<
      DemoteRequest<I>, &DemoteRequest<I>::handle_shut_down_journaler>(this));
  // 等内部资源停用后再删除实例。
  m_journaler->shut_down(ctx);
}

// 在关闭回调中解除请求对日志实例的持有。
template <typename I>
void DemoteRequest<I>::handle_shut_down_journaler(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 关闭报错仍需释放实例并交给最终错误选择逻辑。
  if (r < 0) {
    lderr(cct) << "failed to shut down journal: " << cpp_strerror(r) << dendl;
  }

  // 删除后清空指针以满足析构检查。
  delete m_journaler;
  m_journaler = nullptr;
  // 关闭结果仅在没有更早错误时生效。
  finish(r);
}

// 合并阶段错误并把控制权交还外层镜像降级请求。
template <typename I>
void DemoteRequest<I>::finish(int r) {
  // 以最早保存的负值覆盖关闭状态。
  if (m_ret_val < 0) {
    r = m_ret_val;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "r=" << r << dendl;

  // 上层可由此继续释放独占锁，当前请求随后自毁。
  m_on_finish->complete(r);
  delete this;
}

} // namespace journal
} // namespace librbd

template class librbd::journal::DemoteRequest<librbd::ImageCtx>;
