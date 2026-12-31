// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_replayer/PrepareLocalImageRequest.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_client.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/mirror/GetInfoRequest.h"
#include "tools/rbd_mirror/ImageDeleter.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_replayer/GetMirrorImageIdRequest.h"
#include "tools/rbd_mirror/image_replayer/journal/StateBuilder.h"
#include "tools/rbd_mirror/image_replayer/snapshot/StateBuilder.h"
#include <type_traits>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::" \
                           << "PrepareLocalImageRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 启动时只知道全局标识，先解析本地池中的对应项。
template <typename I>
void PrepareLocalImageRequest<I>::send() {
  dout(10) << dendl;
  get_local_image_id();
}

// 借助公共反查请求获取后续目录和角色查询的键。
template <typename I>
void PrepareLocalImageRequest<I>::get_local_image_id() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    PrepareLocalImageRequest<I>,
    &PrepareLocalImageRequest<I>::handle_get_local_image_id>(this);
  // 将结果保存在本请求中，暂不向上层发布可用副本。
  auto req = GetMirrorImageIdRequest<I>::create(m_io_ctx, m_global_image_id,
                                                &m_local_image_id, ctx);
  req->send();
}

// 依据标识查找结果决定能否继续读取目录。
template <typename I>
void PrepareLocalImageRequest<I>::handle_get_local_image_id(int r) {
  dout(10) << "r=" << r << ", "
           << "local_image_id=" << m_local_image_id << dendl;

  // 包括映射缺失在内的错误交给启动请求判定。
  if (r < 0) {
    finish(r);
    return;
  }

  // 已有池内标识，再补查供状态显示的名称。
  get_local_image_name();
}

// 从目录对象反查名称，独立于镜像关系表的存在性。
template <typename I>
void PrepareLocalImageRequest<I>::get_local_image_name() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 将本地标识作为目录反查键。
  librbd::cls_client::dir_get_name_start(&op, m_local_image_id);

  // 清空响应区，回调从起始位置解码本次结果。
  m_out_bl.clear();
  librados::AioCompletion *aio_comp = create_rados_callback<
    PrepareLocalImageRequest<I>,
    &PrepareLocalImageRequest<I>::handle_get_local_image_name>(this);
  // 提交成功只代表目录请求已受理。
  int r = m_io_ctx.aio_operate(RBD_DIRECTORY, aio_comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  // 释放提交端引用，异步回调仍可接收响应。
  aio_comp->release();
}

// 目录名称缺失时保留继续核对镜像记录的机会。
template <typename I>
void PrepareLocalImageRequest<I>::handle_get_local_image_name(int r) {
  dout(10) << "r=" << r << dendl;

  // 对象读取成功后再把名称解码到上层暂存区。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = librbd::cls_client::dir_get_name_finish(&it, m_local_image_name);
  }

  // 标识映射可能仍在，不能仅凭目录缺项认定副本不存在。
  if (r == -ENOENT) {
    // proceed we should have a mirror image record if we got this far
    dout(10) << "image does not exist for local image id " << m_local_image_id
             << dendl;
    // 清空名称，让启动请求保留全局标识作为占位。
    *m_local_image_name = "";
  } else  if (r < 0) {
    // 其他读取或解码失败均中止探测。
    derr << "failed to retrieve image name: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 即使没有名字也可按池内标识查镜像状态。
  get_mirror_info();
}

// 一次请求取回镜像记录、本地角色和主站点身份。
template <typename I>
void PrepareLocalImageRequest<I>::get_mirror_info() {
  dout(10) << dendl;

  auto ctx = create_context_callback<
    PrepareLocalImageRequest<I>,
    &PrepareLocalImageRequest<I>::handle_get_mirror_info>(this);
  // 使用尚未打开镜像时可用的池上下文与工作队列。
  auto req = librbd::mirror::GetInfoRequest<I>::create(
    m_io_ctx, m_work_queue, m_local_image_id, &m_mirror_image,
    &m_promotion_state, &m_primary_mirror_uuid, ctx);
  // 查询完成前不生成构建器，避免向远端探测传递未确认的模式。
  req->send();
}

// 对本地过渡状态先做处置，再建立模式专属状态。
template <typename I>
void PrepareLocalImageRequest<I>::handle_get_mirror_info(int r) {
  dout(10) << ": r=" << r << dendl;

  // 查询失败时没有可靠的角色信息，原样返回。
  if (r < 0) {
    derr << "failed to retrieve local mirror image info: " << cpp_strerror(r)
         << dendl;
    finish(r);
    return;
  }

  // 创建中的残留副本不直接用于回放。
  if (m_mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_CREATING) {
    dout(5) << "local image is still in creating state, issuing a removal"
            << dendl;
    // 等待移入回收站的回调后再让上层考虑补建。
    move_to_trash();
    return;
  } else if (m_mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_DISABLING) {
    // 正在禁用时返回可重启信号，避免在过渡期重新创建。
    dout(5) << "local image mirroring is in disabling state" << dendl;
    finish(-ERESTART);
    return;
  }

  // 本地已有的模式约束随后远端探测可接受的模式。
  switch (m_mirror_image.mode) {
  case cls::rbd::MIRROR_IMAGE_MODE_JOURNAL:
    // journal-based local image exists
    {
      // 日志模式单独保存主站点身份，供关联检查比较远端站点。
      auto state_builder = journal::StateBuilder<I>::create(m_global_image_id);
      state_builder->local_primary_mirror_uuid = m_primary_mirror_uuid;
      // 先填好日志特有字段再发布构建器。
      *m_state_builder = state_builder;
    }
    break;
  case cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT:
    // snapshot-based local image exists
    // 快照关联还需远端准备阶段补充对等端标识。
    *m_state_builder = snapshot::StateBuilder<I>::create(m_global_image_id);
    break;
  // 未支持的模式不能生成可用的回放状态。
  default:
    derr << "unsupported mirror image mode " << m_mirror_image.mode << " "
         << "for image " << m_global_image_id << dendl;
    finish(-EOPNOTSUPP);
    return;
  }

  dout(10) << "local_image_id=" << m_local_image_id << ", "
           << "local_promotion_state=" << m_promotion_state << ", "
           << "local_primary_mirror_uuid=" << m_primary_mirror_uuid << dendl;
  // 两种模式均需本地标识和角色，写完才通知上层。
  (*m_state_builder)->local_image_id = m_local_image_id;
  (*m_state_builder)->local_promotion_state = m_promotion_state;
  finish(0);
}

// 尝试清理未完成创建的副本。
template <typename I>
void PrepareLocalImageRequest<I>::move_to_trash() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    PrepareLocalImageRequest<I>,
    &PrepareLocalImageRequest<I>::handle_move_to_trash>(this);
  // 传入 false 表示这次移入回收站并非用户请求重同步。
  ImageDeleter<I>::trash_move(m_io_ctx, m_global_image_id,
                              false, m_work_queue, ctx);
}

// 不论移动结果如何都返回缺失，调用者不能据此断定清理成功。
template <typename I>
void PrepareLocalImageRequest<I>::handle_move_to_trash(int r) {
  dout(10) << ": r=" << r << dendl;

  // 让启动流程重新探测远端，是否补建取决于源镜像资格。
  finish(-ENOENT);
}

// 将结果交给启动请求，构建器和名称由调用方继续持有。
template <typename I>
void PrepareLocalImageRequest<I>::finish(int r) {
  dout(10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::PrepareLocalImageRequest<librbd::ImageCtx>;
