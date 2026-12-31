// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/RefreshParentRequest.h"
#include "include/rados/librados.hpp"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/migration/OpenSourceImageRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::RefreshParentRequest: "

namespace librbd {
namespace image {

using util::create_async_context_callback;
using util::create_context_callback;

// 复制目标元数据，异步打开期间不依赖外层的临时变量。
template <typename I>
RefreshParentRequest<I>::RefreshParentRequest(
    I &child_image_ctx, const ParentImageInfo &parent_md,
    const MigrationInfo &migration_info, Context *on_finish)
  : m_child_image_ctx(child_image_ctx), m_parent_md(parent_md),
    m_migration_info(migration_info), m_on_finish(on_finish),
    m_error_result(0) {
}

// 在同一份子镜像状态下判断需要重开还是仅关闭。
template <typename I>
bool RefreshParentRequest<I>::is_refresh_required(
    I &child_image_ctx, const ParentImageInfo &parent_md,
    const MigrationInfo &migration_info) {
  // 要求调用方持锁，避免比较过程中父指针被另一轮应用替换。
  ceph_assert(ceph_mutex_is_locked(child_image_ctx.image_lock));
  // 新增、替换和移除都需要外层安排刷新。
  return (is_open_required(child_image_ctx, parent_md, migration_info) ||
          is_close_required(child_image_ctx, parent_md, migration_info));
}

// 仅当存在旧上下文且目标已不需要父镜像时单独关闭。
template <typename I>
bool RefreshParentRequest<I>::is_close_required(
    I &child_image_ctx, const ParentImageInfo &parent_md,
    const MigrationInfo &migration_info) {
  return (child_image_ctx.parent != nullptr &&
          !does_parent_exist(child_image_ctx, parent_md, migration_info));
}

// 比较实际打开的父快照身份，重叠长度变化本身不必重开。
template <typename I>
bool RefreshParentRequest<I>::is_open_required(
    I &child_image_ctx, const ParentImageInfo &parent_md,
    const MigrationInfo &migration_info) {
  // 先确认仍需要父镜像，再检查上下文是否缺失。
  return (does_parent_exist(child_image_ctx, parent_md, migration_info) &&
          (child_image_ctx.parent == nullptr ||
           // 池号相同也必须核对命名空间、镜像编号和快照编号。
           child_image_ctx.parent->md_ctx.get_id() != parent_md.spec.pool_id ||
           child_image_ctx.parent->md_ctx.get_namespace() !=
             parent_md.spec.pool_namespace ||
           child_image_ctx.parent->id != parent_md.spec.image_id ||
           child_image_ctx.parent->snap_id != parent_md.spec.snap_id));
}

// 按父链中所处位置及迁移状态判断是否有必要打开上游。
template <typename I>
bool RefreshParentRequest<I>::does_parent_exist(
    I &child_image_ctx, const ParentImageInfo &parent_md,
    const MigrationInfo &migration_info) {
  // 当前镜像还有下游时，检查的是下游迁移信息，零重叠可在此截断父链。
  if (child_image_ctx.child != nullptr &&
      child_image_ctx.child->migration_info.empty() && parent_md.overlap == 0) {
    // intermediate, non-migrating images should only open their parent if they
    // overlap
    return false;
  }

  // 普通关联要求有效父池及正重叠，迁移信息另提供来源判据。
  return (parent_md.spec.pool_id > -1 && parent_md.overlap > 0) ||
          !migration_info.empty();
}

// 准备目标上下文，暂不改变当前可见的父指针。
template <typename I>
void RefreshParentRequest<I>::send() {
  // 需要新增或替换时异步打开，完成后由外层安排应用。
  if (is_open_required(m_child_image_ctx, m_parent_md, m_migration_info)) {
    send_open_parent();
  } else {
    // parent will be closed (if necessary) during finalize
    // 仅需移除时以空候选完成准备，旧上下文留待交换后关闭。
    send_complete(0);
  }
}

// 在外层应用镜像状态时一起发布父镜像和配套连接。
template <typename I>
void RefreshParentRequest<I>::apply() {
  // 子镜像写锁防止读者看到新镜像与旧连接的混合状态。
  ceph_assert(ceph_mutex_is_wlocked(m_child_image_ctx.image_lock));
  // 空候选也参与交换，此时子镜像解除引用，请求接管旧镜像。
  std::swap(m_child_image_ctx.parent, m_parent_image_ctx);
  // 连接与相应镜像同进同出，避免关闭仍在使用的连接。
  std::swap(m_child_image_ctx.parent_rados, m_parent_rados);
}

// 清理交换后留在本请求中的资源，或清理尚未发布的候选。
template <typename I>
void RefreshParentRequest<I>::finalize(Context *on_finish) {
  CephContext *cct = m_child_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 准备阶段已经通知过外层，改用本轮收尾回调。
  m_on_finish = on_finish;
  // 请求仍持有镜像时必须等待关闭，再清理缓存。
  if (m_parent_image_ctx != nullptr) {
    send_close_parent();
  } else {
    // 无镜像时也不应残留独立连接，此路直接成功且不重置缓存。
    ceph_assert(m_parent_rados == nullptr);
    send_complete(0);
  }
}

// 根据来源选择迁移专用打开流程或普通父快照访问。
template <typename I>
void RefreshParentRequest<I>::send_open_parent() {
  // 两条打开路径进入此处都要求父池编号有效。
  ceph_assert(m_parent_md.spec.pool_id >= 0);

  CephContext *cct = m_child_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 非空迁移信息要求按源描述解析镜像和可选集群连接。
  if (!m_migration_info.empty()) {
    // 将完成处理转交子镜像队列，禁用自动销毁以便继续应用和收尾。
    auto ctx = create_async_context_callback(
      m_child_image_ctx, create_context_callback<
        RefreshParentRequest<I>,
        &RefreshParentRequest<I>::handle_open_parent, false>(this));
    // 传入目标快照编号，镜像和连接分别写入请求暂存槽。
    auto req = migration::OpenSourceImageRequest<I>::create(
      m_child_image_ctx.md_ctx, &m_child_image_ctx, m_parent_md.spec.snap_id,
      m_migration_info, &m_parent_image_ctx, &m_parent_rados, ctx);
    // 迁移源请求接管打开过程，不能再走普通父池路径。
    req->send();
    return;
  }

  librados::IoCtx parent_io_ctx;
  // 通过子镜像已有连接定位父池及其命名空间。
  int r = util::create_ioctx(m_child_image_ctx.md_ctx, "parent image",
                             m_parent_md.spec.pool_id,
                             m_parent_md.spec.pool_namespace, &parent_io_ctx);
  // 无法建立访问上下文时直接报告准备失败。
  if (r < 0) {
    send_complete(r);
    return;
  }

  // 按编号只读打开指定父快照，不依赖可能变化的镜像名。
  m_parent_image_ctx = new I("", m_parent_md.spec.image_id,
                             m_parent_md.spec.snap_id, parent_io_ctx, true);
  // 记录下游镜像，打开时据此跳过为父镜像另建数据缓存。
  m_parent_image_ctx->child = &m_child_image_ctx;

  // set rados flags for reading the parent image
  // 均衡读优先，两个选项同时开启时不会叠加本地化标志。
  if (m_child_image_ctx.config.template get_val<bool>("rbd_balance_parent_reads")) {
    m_parent_image_ctx->set_read_flag(librados::OPERATION_BALANCE_READS);
  // 仅未选均衡读时才考虑就近读取副本。
  } else if (m_child_image_ctx.config.template get_val<bool>("rbd_localize_parent_reads")) {
    m_parent_image_ctx->set_read_flag(librados::OPERATION_LOCALIZE_READS);
  }

  // 通过子镜像队列接收打开结果，保留请求给外层继续使用。
  auto ctx = create_async_context_callback(
    m_child_image_ctx, create_context_callback<
      RefreshParentRequest<I>,
      &RefreshParentRequest<I>::handle_open_parent, false>(this));
  // 使用普通打开标志，允许按需要继续打开更上层的父镜像。
  m_parent_image_ctx->state->open(0U, ctx);
}

// 将准备结果交回刷新或快照切换流程。
template <typename I>
Context *RefreshParentRequest<I>::handle_open_parent(int *result) {
  CephContext *cct = m_child_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << " r=" << *result << dendl;

  // 保存打开错误，防止后续清理状态覆盖它。
  save_result(result);
  // 打开失败的上下文已由打开状态机清理，不再安排关闭。
  if (*result < 0) {
    lderr(cct) << "failed to open parent image: " << cpp_strerror(*result)
               << dendl;

    // image already closed by open state machine
    m_parent_image_ctx = nullptr;
  }

  // 返回阶段回调，适配器通知外层但不删除本请求。
  return m_on_finish;
}

// 在子镜像发布状态的锁区之外关闭剩余父镜像。
template <typename I>
void RefreshParentRequest<I>::send_close_parent() {
  // 只有仍持有镜像的收尾分支才可进入此处。
  ceph_assert(m_parent_image_ctx != nullptr);

  CephContext *cct = m_child_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 关闭回调切回子镜像队列，保留请求以继续重置缓存。
  auto ctx = create_async_context_callback(
    m_child_image_ctx, create_context_callback<
      RefreshParentRequest<I>,
      &RefreshParentRequest<I>::handle_close_parent, false>(this));
  // 等父镜像状态机关闭后再释放对应连接。
  m_parent_image_ctx->state->close(ctx);
}

// 父上下文失效后清理连接并继续刷新子镜像的缓存。
template <typename I>
Context *RefreshParentRequest<I>::handle_close_parent(int *result) {
  CephContext *cct = m_child_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << " r=" << *result << dendl;

  // 清除已关闭指针，防止后续误用。
  m_parent_image_ctx = nullptr;
  // 仅独立的迁移源连接需要在此释放。
  if (m_parent_rados != nullptr) {
    delete m_parent_rados;
    m_parent_rados = nullptr;
  }

  // 关闭失败只记录，仍要清理旧继承关系下的缓存判断。
  if (*result < 0) {
    lderr(cct) << "failed to close parent image: " << cpp_strerror(*result)
               << dendl;
  }

  // 将完成责任转交缓存重置回调。
  send_reset_existence_cache();
  return nullptr;
}

// 请求对象分发层清除旧父关系下记录的对象不存在信息。
template <typename I>
void RefreshParentRequest<I>::send_reset_existence_cache() {
  CephContext *cct = m_child_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 异步回到子镜像队列，外层仍负责销毁本请求。
  Context *ctx = create_async_context_callback(
    m_child_image_ctx, create_context_callback<
      RefreshParentRequest<I>,
      &RefreshParentRequest<I>::handle_reset_existence_cache, false>(this));
  // 对象缓存层可清除负缓存，无需在此重读镜像数据。
  m_child_image_ctx.io_object_dispatcher->reset_existence_cache(ctx);
}

// 决定关闭并重置缓存这条路径的最终返回值。
template <typename I>
Context *RefreshParentRequest<I>::handle_reset_existence_cache(int *result) {
  CephContext *cct = m_child_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << " r=" << *result << dendl;

  // 缓存重置失败只记日志，不作为最终错误。
  if (*result < 0) {
    lderr(cct) << "failed to reset object existence cache: "
               << cpp_strerror(*result) << dendl;
  }

  // 打开失败优先返回，否则将本次清理结果归为成功。
  if (m_error_result < 0) {
    // propagate errors from opening the image
    *result = m_error_result;
  } else {
    *result = 0;
  }
  // 返回收尾回调，由外层释放刷新请求。
  return m_on_finish;
}

// 在没有异步工作待完成时直接通知当前阶段的调用方。
template <typename I>
void RefreshParentRequest<I>::send_complete(int r) {
  CephContext *cct = m_child_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  m_on_finish->complete(r);
}

} // namespace image
} // namespace librbd

template class librbd::image::RefreshParentRequest<librbd::ImageCtx>;
