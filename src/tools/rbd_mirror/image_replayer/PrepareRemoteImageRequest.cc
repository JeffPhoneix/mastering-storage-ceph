// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_replayer/PrepareRemoteImageRequest.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_client.h"
#include "common/debug.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "journal/Settings.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/mirror/GetInfoRequest.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_replayer/GetMirrorImageIdRequest.h"
#include "tools/rbd_mirror/image_replayer/Utils.h"
#include "tools/rbd_mirror/image_replayer/journal/StateBuilder.h"
#include "tools/rbd_mirror/image_replayer/snapshot/StateBuilder.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::" \
                           << "PrepareRemoteImageRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 在远端查找可能失败之前，给本地已有状态补上关联判断所需的身份。
template <typename I>
void PrepareRemoteImageRequest<I>::send() {
  // 本地没有副本时，等待远端确定模式后再建构建器。
  if (*m_state_builder != nullptr) {
    (*m_state_builder)->remote_mirror_uuid = m_remote_pool_meta.mirror_uuid;
    // 快照模式用远端是否登记本端来判断关联。
    auto state_builder = dynamic_cast<snapshot::StateBuilder<I>*>(*m_state_builder);
    if (state_builder) {
      state_builder->remote_mirror_peer_uuid = m_remote_pool_meta.mirror_peer_uuid;
    }
  }

  // 即使已有本地标识也须独立反查远端池。
  get_remote_image_id();
}

// 在远端镜像关系表中定位同一全局镜像。
template <typename I>
void PrepareRemoteImageRequest<I>::get_remote_image_id() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    PrepareRemoteImageRequest<I>,
    &PrepareRemoteImageRequest<I>::handle_get_remote_image_id>(this);
  // 暂存远端标识，待模式和客户端检查通过后再发布。
  auto req = GetMirrorImageIdRequest<I>::create(m_remote_io_ctx,
                                                m_global_image_id,
                                                &m_remote_image_id, ctx);
  // 远端映射缺失时保留先前填好的站点身份，供断链判断使用。
  req->send();
}

// 找不到远端映射时由启动层结合本地关联状态处理。
template <typename I>
void PrepareRemoteImageRequest<I>::handle_get_remote_image_id(int r) {
  dout(10) << "r=" << r << ", "
           << "remote_image_id=" << m_remote_image_id << dendl;

  // 查询出错即结束，不用空标识读取镜像信息。
  if (r < 0) {
    finish(r);
    return;
  }

  // 池内标识只定位镜像，还需核实角色与模式。
  get_mirror_info();
}

// 在打开源镜像前读取远端镜像记录和主从关系。
template <typename I>
void PrepareRemoteImageRequest<I>::get_mirror_info() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    PrepareRemoteImageRequest<I>,
    &PrepareRemoteImageRequest<I>::handle_get_mirror_info>(this);
  // 将远端查询结果分别写入模式记录和角色输出。
  auto req = librbd::mirror::GetInfoRequest<I>::create(
    m_remote_io_ctx, m_threads->work_queue, m_remote_image_id,
    &m_mirror_image, &m_promotion_state, &m_primary_mirror_uuid,
    ctx);
  // 等镜像信息回调确认模式后才允许创建日志访问对象。
  req->send();
}

// 排除模式冲突和禁用状态，再决定是否需要日志客户端。
template <typename I>
void PrepareRemoteImageRequest<I>::handle_get_mirror_info(int r) {
  dout(10) << "r=" << r << dendl;

  // 远端镜像记录已消失，交由上层判断是否断链。
  if (r == -ENOENT) {
    dout(10) << "image " << m_global_image_id << " not mirrored" << dendl;
    finish(r);
    return;
  } else if (r < 0) {
    // 其他错误不在此处转换为缺失。
    derr << "failed to retrieve mirror image details for image "
         << m_global_image_id << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  auto state_builder = *m_state_builder;
  // 本地已有模式与远端不一致时报告分裂，不能复用异类构建器。
  if (state_builder != nullptr &&
      state_builder->get_mirror_image_mode() != m_mirror_image.mode) {
    derr << "local and remote mirror image using different mirroring modes "
         << "for image " << m_global_image_id << ": split-brain" << dendl;
    finish(-EEXIST);
    return;
  } else if (m_mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_DISABLING) {
    // 远端正在禁用时按源缺失返回，尚未发布远端镜像标识。
    dout(5) << "remote image mirroring is being disabled" << dendl;
    finish(-ENOENT);
    return;
  }

  // 按远端模式决定还需恢复哪些状态。
  switch (m_mirror_image.mode) {
  case cls::rbd::MIRROR_IMAGE_MODE_JOURNAL:
    // 日志回放依赖本地站点在远端的客户端记录。
    get_client();
    break;
  case cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT:
    // 快照模式直接补全对等端信息即可结束探测。
    finalize_snapshot_state_builder();
    finish(0);
    break;
  // 未知模式不能回退为日志回放。
  default:
    derr << "unsupported mirror image mode " << m_mirror_image.mode << " "
         << "for image " << m_global_image_id << dendl;
    finish(-EOPNOTSUPP);
    break;
  }
}

// 创建远端日志访问对象以查询本地站点的登记状态。
template <typename I>
void PrepareRemoteImageRequest<I>::get_client() {
  dout(10) << dendl;

  // 日志访问远端池，提交间隔取自本地服务配置。
  auto cct = static_cast<CephContext *>(m_local_io_ctx.cct());
  ::journal::Settings journal_settings;
  // 按秒配置日志提交位置的定时更新间隔。
  journal_settings.commit_interval = cct->_conf.get_val<double>(
    "rbd_mirror_journal_commit_age");

  // TODO use Journal thread pool for journal ops until converted to ASIO
  ContextWQ* context_wq;
  // 日志内部操作使用专用工作队列。
  librbd::Journal<>::get_work_queue(cct, &context_wq);

  // 本次探测只创建一个日志对象，失败清理和成功移交共用此指针。
  ceph_assert(m_remote_journaler == nullptr);
  // 配套传入共享定时器及其锁，以本地站点身份访问远端镜像日志。
  m_remote_journaler = new Journaler(context_wq, m_threads->timer,
                                     &m_threads->timer_lock, m_remote_io_ctx,
                                     m_remote_image_id, m_local_mirror_uuid,
                                     journal_settings, m_cache_manager_handler);

  // 把日志完成通知转回镜像工作队列后再修改准备状态。
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      PrepareRemoteImageRequest<I>,
      &PrepareRemoteImageRequest<I>::handle_get_client>(this));
  // 先读已有记录，避免覆盖此前保存的同步信息。
  m_remote_journaler->get_client(m_local_mirror_uuid, &m_client, ctx);
}

// 分别处理客户端缺失、读失败、载荷损坏和有效记录。
template <typename I>
void PrepareRemoteImageRequest<I>::handle_get_client(int r) {
  dout(10) << "r=" << r << dendl;

  MirrorPeerClientMeta client_meta;
  // 只有明确未注册时才可新增客户端。
  if (r == -ENOENT) {
    dout(10) << "client not registered" << dendl;
    register_client();
  } else if (r < 0) {
    // 其他读取错误不能推断远端没有登记。
    derr << "failed to retrieve client: " << cpp_strerror(r) << dendl;
    finish(r);
  } else if (!util::decode_client_meta(m_client, &client_meta)) {
    // 解码不出镜像客户端元数据时拒绝覆盖原记录。
    // require operator intervention since the data is corrupt
    finish(-EBADMSG);
  } else {
    // skip registration if it already exists
    // 沿用已有连接状态和同步信息，包括断连状态。
    finalize_journal_state_builder(m_client.state, client_meta);
    finish(0);
  }
}

// 以当前已知的本地副本身份向远端日志注册。
template <typename I>
void PrepareRemoteImageRequest<I>::register_client() {
  dout(10) << dendl;

  auto state_builder = *m_state_builder;
  // 本地尚未建镜像时先登记空标识。
  librbd::journal::MirrorPeerClientMeta client_meta{
    (state_builder == nullptr ? "" : state_builder->local_image_id)};
  // 初始载荷标记为回放态，后续创建副本时可再切换同步状态。
  client_meta.state = librbd::journal::MIRROR_PEER_STATE_REPLAYING;

  // 用日志客户端的带类型封装编码镜像元数据。
  librbd::journal::ClientData client_data{client_meta};
  bufferlist client_data_bl;
  encode(client_data, client_data_bl);

  // 注册结果也切回镜像工作队列，避免在日志队列继续启动。
  Context *ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      PrepareRemoteImageRequest<I>,
      &PrepareRemoteImageRequest<I>::handle_register_client>(this));
  // 等登记完成才允许构建器接管日志访问对象。
  m_remote_journaler->register_client(client_data_bl, ctx);
}

// 将成功注册的客户端作为已连接客户端交接。
template <typename I>
void PrepareRemoteImageRequest<I>::handle_register_client(int r) {
  dout(10) << "r=" << r << dendl;

  // 注册失败时由统一出口释放日志对象。
  if (r < 0) {
    derr << "failed to register with remote journal: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 根据注册时的规则重建载荷，无需再次读取远端。
  auto state_builder = *m_state_builder;
  librbd::journal::MirrorPeerClientMeta client_meta{
    (state_builder == nullptr ? "" : state_builder->local_image_id)};
  client_meta.state = librbd::journal::MIRROR_PEER_STATE_REPLAYING;
  // 连接状态与载荷内的回放状态是两个独立字段。
  finalize_journal_state_builder(cls::journal::CLIENT_STATE_CONNECTED,
                                 client_meta);
  finish(0);
}

// 将远端日志资源及客户端快照交给后续准备和持续回放共用。
template <typename I>
void PrepareRemoteImageRequest<I>::finalize_journal_state_builder(
    cls::journal::ClientState client_state,
    const MirrorPeerClientMeta& client_meta) {
  journal::StateBuilder<I>* state_builder = nullptr;
  // 模式已核对，复用已有构建器可保留本地角色和主站点身份。
  if (*m_state_builder != nullptr) {
    // already verified that it's a matching builder in
    // 'handle_get_mirror_info'
    state_builder = dynamic_cast<journal::StateBuilder<I>*>(*m_state_builder);
    ceph_assert(state_builder != nullptr);
  } else {
    // 无本地记录时由远端日志模式决定构建器类型。
    state_builder = journal::StateBuilder<I>::create(m_global_image_id);
    *m_state_builder = state_builder;
  }

  // 填入远端站点、池内标识和角色，供启动层检查来源。
  state_builder->remote_mirror_uuid = m_remote_pool_meta.mirror_uuid;
  state_builder->remote_image_id = m_remote_image_id;
  state_builder->remote_promotion_state = m_promotion_state;
  // 成功后由构建器持有日志对象，连接状态用于判断断连。
  state_builder->remote_journaler = m_remote_journaler;
  state_builder->remote_client_state = client_state;
  state_builder->remote_client_meta = client_meta;
}

// 为快照回放发布源镜像及对等端信息。
template <typename I>
void PrepareRemoteImageRequest<I>::finalize_snapshot_state_builder() {
  snapshot::StateBuilder<I>* state_builder = nullptr;
  // 已有本地状态时沿用同一快照构建器。
  if (*m_state_builder != nullptr) {
    state_builder = dynamic_cast<snapshot::StateBuilder<I>*>(*m_state_builder);
    ceph_assert(state_builder != nullptr);
  } else {
    // 本地缺失时建立供后续创建副本使用的快照状态。
    state_builder = snapshot::StateBuilder<I>::create(m_global_image_id);
    *m_state_builder = state_builder;
  }

  dout(10) << "remote_mirror_uuid=" << m_remote_pool_meta.mirror_uuid << ", "
           << "remote_mirror_peer_uuid="
           << m_remote_pool_meta.mirror_peer_uuid << ", "
           << "remote_image_id=" << m_remote_image_id << ", "
           << "remote_promotion_state=" << m_promotion_state << dendl;
  // 站点标识与对等端标识分别保存，后者用于快照关联检查。
  state_builder->remote_mirror_uuid = m_remote_pool_meta.mirror_uuid;
  state_builder->remote_mirror_peer_uuid = m_remote_pool_meta.mirror_peer_uuid;
  // 远端池内标识用于打开源镜像，角色用于启动前判断。
  state_builder->remote_image_id = m_remote_image_id;
  state_builder->remote_promotion_state = m_promotion_state;
}

// 根据结果决定日志对象归属，再完成一次性请求。
template <typename I>
void PrepareRemoteImageRequest<I>::finish(int r) {
  dout(10) << "r=" << r << dendl;

  // 失败时日志对象尚未移交，快照路径的空指针也可安全删除。
  if (r < 0) {
    delete m_remote_journaler;
    m_remote_journaler = nullptr;
  }

  // 先把已填好的输出或失败码交给上层，再释放请求。
  m_on_finish->complete(r);
  delete this;
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::PrepareRemoteImageRequest<librbd::ImageCtx>;
