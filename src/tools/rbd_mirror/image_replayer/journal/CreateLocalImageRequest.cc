// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CreateLocalImageRequest.h"
#include "include/rados/librados.hpp"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/journal/Types.h"
#include "tools/rbd_mirror/PoolMetaCache.h"
#include "tools/rbd_mirror/ProgressContext.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_replayer/CreateImageRequest.h"
#include "tools/rbd_mirror/image_replayer/Utils.h"
#include "tools/rbd_mirror/image_replayer/journal/StateBuilder.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::journal::" \
                           << "CreateLocalImageRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

// 首次创建与编号冲突后的重试都必须先解除旧绑定。
template <typename I>
void CreateLocalImageRequest<I>::send() {
  // 交由注销回调串起后续操作。
  unregister_client();
}

// 从远端日志移除本端客户端，使新映像不会沿用旧提交位置。
template <typename I>
void CreateLocalImageRequest<I>::unregister_client() {
  dout(10) << dendl;
  // 报告正在注销，此时旧记录仍可能存在。
  update_progress("UNREGISTER_CLIENT");

  auto ctx = create_context_callback<
    CreateLocalImageRequest<I>,
    &CreateLocalImageRequest<I>::handle_unregister_client>(this);
  // 由当前日志句柄选定客户端，等待远端返回后再清本地缓存。
  m_state_builder->remote_journaler->unregister_client(ctx);
}

// 只有注销成功或记录原本就不存在才满足重新注册的前提。
template <typename I>
void CreateLocalImageRequest<I>::handle_unregister_client(int r) {
  dout(10) << "r=" << r << dendl;
  // 其他错误无法确认旧绑定已解除，保留原状态退出。
  if (r < 0 && r != -ENOENT) {
    derr << "failed to unregister with remote journal: " << cpp_strerror(r)
         << dendl;
    // 把原错误交给引导请求并结束本请求的生命周期。
    finish(r);
    return;
  }

  // 丢弃旧编号以及与它关联的同步点和快照映射。
  m_state_builder->local_image_id = "";
  m_state_builder->remote_client_meta = {};
  // 从空绑定开始分配新编号。
  register_client();
}

// 先向远端登记目标身份，使后续引导能识别尚未同步的映像。
template <typename I>
void CreateLocalImageRequest<I>::register_client() {
  // 拒绝在旧编号仍有效时直接覆盖它。
  ceph_assert(m_state_builder->local_image_id.empty());
  // 用目标池上下文生成这次尝试专用的本地编号。
  m_state_builder->local_image_id =
    librbd::util::generate_image_id<I>(m_local_io_ctx);
  dout(10) << "local_image_id=" << m_state_builder->local_image_id << dendl;
  update_progress("REGISTER_CLIENT");

  // 注册数据携带本地编号，不能用全局映像标识替代。
  librbd::journal::MirrorPeerClientMeta client_meta{
    m_state_builder->local_image_id};
  // 远端据此区分尚待复制基础数据的客户端与正在追日志的客户端。
  client_meta.state = librbd::journal::MIRROR_PEER_STATE_SYNCING;

  // 封装为带客户端类型的日志记录再编码。
  librbd::journal::ClientData client_data{client_meta};
  bufferlist client_data_bl;
  encode(client_data, client_data_bl);

  auto ctx = create_context_callback<
    CreateLocalImageRequest<I>,
    &CreateLocalImageRequest<I>::handle_register_client>(this);
  // 等待注册结果，避免在远端拒绝绑定时创建本地映像。
  m_state_builder->remote_journaler->register_client(client_data_bl, ctx);
}

// 将已经确认的注册结果同步到引导流程共享的状态中。
template <typename I>
void CreateLocalImageRequest<I>::handle_register_client(int r) {
  dout(10) << "r=" << r << dendl;

  // 注册失败即停止，尚未发送本地创建请求。
  if (r < 0) {
    derr << "failed to register with remote journal: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 连接状态描述日志客户端是否在线，复制阶段仍为同步中。
  m_state_builder->remote_client_state = cls::journal::CLIENT_STATE_CONNECTED;
  // 用新编号重建缓存，避免带入旧映像的快照信息。
  m_state_builder->remote_client_meta = {m_state_builder->local_image_id};
  m_state_builder->remote_client_meta.state =
    librbd::journal::MIRROR_PEER_STATE_SYNCING;

  // 现在创建的目标编号必须与已登记的编号一致。
  create_local_image();
}

// 按远端当前名称和镜像关系创建本地目标。
template <typename I>
void CreateLocalImageRequest<I>::create_local_image() {
  dout(10) << "local_image_id=" << m_state_builder->local_image_id << dendl;
  update_progress("CREATE_LOCAL_IMAGE");

  // 共享锁保护名称读取，复制字符串后即可放开并发改名。
  m_remote_image_ctx->image_lock.lock_shared();
  std::string image_name = m_remote_image_ctx->name;
  m_remote_image_ctx->image_lock.unlock_shared();

  auto ctx = create_context_callback<
    CreateLocalImageRequest<I>,
    &CreateLocalImageRequest<I>::handle_create_local_image>(this);
  // 将远端站点身份、全局标识和本次本地编号分别传给日志模式创建请求。
  auto request = CreateImageRequest<I>::create(
    m_threads, m_local_io_ctx, m_global_image_id,
    m_state_builder->remote_mirror_uuid, image_name,
    m_state_builder->local_image_id, m_remote_image_ctx,
    m_pool_meta_cache, cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, ctx);
  // 子请求完成后由回调决定是否换号重试。
  request->send();
}
// 区分可换号解决的冲突与需要引导层收尾的创建错误。
template <typename I>
void CreateLocalImageRequest<I>::handle_create_local_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 创建层用此错误表示候选映像编号已被占用。
  if (r == -EBADF) {
    dout(5) << "image id " << m_state_builder->local_image_id << " "
            << "already in-use" << dendl;
    // 远端已登记冲突编号，必须先注销再生成下一个。
    unregister_client();
    return;
  } else if (r < 0) {
    // 父映像缺失时换号无效，与其他创建错误一样上送。
    if (r == -ENOENT) {
      dout(10) << "parent image does not exist" << dendl;
    } else {
      derr << "failed to create local image: " << cpp_strerror(r) << dendl;
    }
    // 此处没有回滚已成功的远端注册。
    finish(r);
    return;
  }

  // 通知引导层打开目标，基础数据此时尚待同步。
  finish(0);
}

// 仅转发阶段描述，不改变远端日志提交位置。
template <typename I>
void CreateLocalImageRequest<I>::update_progress(
    const std::string& description) {
  dout(15) << description << dendl;
  // 未提供进度观察者时照常执行请求。
  if (m_progress_ctx != nullptr) {
    m_progress_ctx->update_progress(description);
  }
}

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::journal::CreateLocalImageRequest<librbd::ImageCtx>;
