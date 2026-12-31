// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CreateLocalImageRequest.h"
#include "include/rados/librados.hpp"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "tools/rbd_mirror/ProgressContext.h"
#include "tools/rbd_mirror/image_replayer/CreateImageRequest.h"
#include "tools/rbd_mirror/image_replayer/snapshot/StateBuilder.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::snapshot::" \
                           << "CreateLocalImageRequest: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace snapshot {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 首次创建和标识冲突后的重试共用旧登记清理流程。
template <typename I>
void CreateLocalImageRequest<I>::send() {
  // 由共享状态中的本地标识决定是否需要清理。
  disable_mirror_image();
}

// 移除旧登记之前，先满足对象类对镜像状态的要求。
template <typename I>
void CreateLocalImageRequest<I>::disable_mirror_image() {
  // 没有旧标识时直接分配并登记新的本地标识。
  if (m_state_builder->local_image_id.empty()) {
    add_mirror_image();
    return;
  }

  dout(10) << dendl;
  // 上报即将切换的阶段，实际结果要等写回调。
  update_progress("DISABLE_MIRROR_IMAGE");

  // need to send 'disabling' since the cls methods will fail if we aren't
  // in that state
  // 以原全局标识保持配对，只将快照镜像登记改为禁用中。
  cls::rbd::MirrorImage mirror_image{
    cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT, m_global_image_id,
    cls::rbd::MIRROR_IMAGE_STATE_DISABLING};
  librados::ObjectWriteOperation op;
  // 按旧本地标识定位池内的镜像条目。
  librbd::cls_client::mirror_image_set(&op, m_state_builder->local_image_id,
                                       mirror_image);

  auto aio_comp = create_rados_callback<
    CreateLocalImageRequest<I>,
    &CreateLocalImageRequest<I>::handle_disable_mirror_image>(this);
  // 异步写入镜像目录，提交成功后释放调用方的完成句柄引用。
  int r = m_local_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 依据对象类的实际返回值决定能否删除旧登记。
template <typename I>
void CreateLocalImageRequest<I>::handle_disable_mirror_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 禁用失败时保留原标识并结束，不能跳过状态检查。
  if (r < 0) {
    derr << "failed to disable mirror image " << m_global_image_id << ": "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 禁用已确认，此时才发送删除操作。
  remove_mirror_image();
}

// 仅移除镜像目录中的记录，不删除同标识的映像。
template <typename I>
void CreateLocalImageRequest<I>::remove_mirror_image() {
  dout(10) << dendl;
  // 将登记清理与实际创建阶段区分开。
  update_progress("REMOVE_MIRROR_IMAGE");

  librados::ObjectWriteOperation op;
  // 删除时仍需原标识，不能提前清空共享状态。
  librbd::cls_client::mirror_image_remove(&op, m_state_builder->local_image_id);

  auto aio_comp = create_rados_callback<
    CreateLocalImageRequest<I>,
    &CreateLocalImageRequest<I>::handle_remove_mirror_image>(this);
  // 提交到本地镜像目录，删除结果由完成回调接收。
  int r = m_local_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 旧记录确认删除后才允许更换本地标识。
template <typename I>
void CreateLocalImageRequest<I>::handle_remove_mirror_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 删除失败就停止，避免同时登记另一份副本。
  if (r < 0) {
    derr << "failed to remove mirror image " << m_global_image_id << ": "
         << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 清空旧值以满足分配新标识的前置条件。
  m_state_builder->local_image_id = "";
  // 重新走登记流程，跨集群全局标识保持不变。
  add_mirror_image();
}

// 在创建实际映像前留下可识别的中间状态。
template <typename I>
void CreateLocalImageRequest<I>::add_mirror_image() {
  // 防止覆盖仍需清理的候选标识。
  ceph_assert(m_state_builder->local_image_id.empty());
  // 从本地池生成标识，立即保存在后续回调可见的状态中。
  m_state_builder->local_image_id =
    librbd::util::generate_image_id<I>(m_local_io_ctx);

  dout(10) << "local_image_id=" << m_state_builder->local_image_id << dendl;
  // 这一阶段仅登记标识，尚未创建对象数据。
  update_progress("ADD_MIRROR_IMAGE");

  // use 'creating' to track a partially constructed image. it will
  // be switched to 'enabled' once the image is fully created
  // 若下次引导仍看到 CREATING，PrepareLocalImageRequest 会尝试将残留副本移入回收站。
  cls::rbd::MirrorImage mirror_image{
    cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT, m_global_image_id,
    cls::rbd::MIRROR_IMAGE_STATE_CREATING};
  librados::ObjectWriteOperation op;
  // 将候选本地标识与原全局标识关联。
  librbd::cls_client::mirror_image_set(&op, m_state_builder->local_image_id,
                                       mirror_image);

  auto aio_comp = create_rados_callback<
    CreateLocalImageRequest<I>,
    &CreateLocalImageRequest<I>::handle_add_mirror_image>(this);
  // 提交登记写入后释放本地引用，等待回调决定是否继续。
  int r = m_local_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 把目录登记成功作为创建映像的前提。
template <typename I>
void CreateLocalImageRequest<I>::handle_add_mirror_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 登记失败直接返回，此处不按映像标识冲突重试。
  if (r < 0) {
    derr << "failed to register mirror image " << m_global_image_id << ": "
         << cpp_strerror(r) << dendl;
    this->finish(r);
    return;
  }

  // 复用刚登记的标识发起创建。
  create_local_image();
}

// 从远端读取当前名称，用已登记的标识创建本地快照副本。
template <typename I>
void CreateLocalImageRequest<I>::create_local_image() {
  dout(10) << "local_image_id=" << m_state_builder->local_image_id << dendl;
  // 进度通知只说明进入创建阶段。
  update_progress("CREATE_LOCAL_IMAGE");

  // 共享锁下复制名称，避免与远端映像名称刷新交错。
  m_remote_image_ctx->image_lock.lock_shared();
  std::string image_name = m_remote_image_ctx->name;
  // 名称已有独立副本，启动子请求前放开映像锁。
  m_remote_image_ctx->image_lock.unlock_shared();

  auto ctx = create_context_callback<
    CreateLocalImageRequest<I>,
    &CreateLocalImageRequest<I>::handle_create_local_image>(this);
  // 指定快照模式，无父映像时直接创建，有父映像时由子请求定位本地父快照并克隆。
  auto request = CreateImageRequest<I>::create(
    m_threads, m_local_io_ctx, m_global_image_id,
    m_state_builder->remote_mirror_uuid, image_name,
    m_state_builder->local_image_id, m_remote_image_ctx,
    m_pool_meta_cache, cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT, ctx);
  // 子请求完成后才可向引导方报告结果。
  request->send();
}
// 仅对下层明确报告的标识占用重新分配标识。
template <typename I>
void CreateLocalImageRequest<I>::handle_create_local_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 普通创建和克隆都用 -EBADF 表示标识占用，同名冲突 -EEXIST 不换标识重试。
  if (r == -EBADF) {
    dout(5) << "image id " << m_state_builder->local_image_id << " "
            << "already in-use" << dendl;
    // 先清理刚写入的创建中记录，再生成另一标识。
    disable_mirror_image();
    return;
  } else if (r < 0) {
    // 父映像缺失单独记录，仍把原错误传给引导方。
    if (r == -ENOENT) {
      dout(10) << "parent image does not exist" << dendl;
    } else {
      derr << "failed to create local image: " << cpp_strerror(r) << dendl;
    }
    // 其余创建失败在此结束，不在本回调撤销登记。
    finish(r);
    return;
  }

  // 引导方接着打开本地映像，首次启用登记要等回放器建好第一个非主快照。
  finish(0);
}

// 将阶段名称转发给引导方，不记录对象复制位置。
template <typename I>
void CreateLocalImageRequest<I>::update_progress(
    const std::string& description) {
  dout(15) << description << dendl;
  // 未提供进度接收方时不影响创建链。
  if (m_progress_ctx != nullptr) {
    m_progress_ctx->update_progress(description);
  }
}

} // namespace snapshot
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::snapshot::CreateLocalImageRequest<librbd::ImageCtx>;
