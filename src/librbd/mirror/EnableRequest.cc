// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/EnableRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/mirror/ImageStateUpdateRequest.h"
#include "librbd/mirror/snapshot/CreatePrimaryRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::EnableRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {

using util::create_context_callback;
using util::create_rados_callback;

// 保存本地映像定位信息和可选的非主全局标识，供两种启用入口共用。
template <typename I>
EnableRequest<I>::EnableRequest(librados::IoCtx &io_ctx,
                                const std::string &image_id,
                                I* image_ctx,
                                cls::rbd::MirrorImageMode mode,
                                const std::string &non_primary_global_image_id,
                                bool image_clean,
                                asio::ContextWQ *op_work_queue,
                                Context *on_finish)
  : m_io_ctx(io_ctx), m_image_id(image_id), m_image_ctx(image_ctx),
    m_mode(mode), m_non_primary_global_image_id(non_primary_global_image_id),
    m_image_clean(image_clean), m_op_work_queue(op_work_queue),
    m_on_finish(on_finish),
    m_cct(reinterpret_cast<CephContext*>(io_ctx.cct())) {
}

// 先查已有镜像登记，避免重复分配全局标识。
template <typename I>
void EnableRequest<I>::send() {
  get_mirror_image();
}

// 按本地映像编号异步读取池内登记。
template <typename I>
void EnableRequest<I>::get_mirror_image() {
  ldout(m_cct, 10) << dendl;

  librados::ObjectReadOperation op;
  // 只需读取镜像记录，此时还不能假定已有日志或镜像快照。
  cls_client::mirror_image_get_start(&op, m_image_id);

  using klass = EnableRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_get_mirror_image>(this);
  // 清空结果缓冲后提交读取，提交成功后由回调处理对象返回码。
  m_out_bl.clear();
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  comp->release();
}

// 区分重复启用、接续创建和首次建立登记。
template <typename I>
void EnableRequest<I>::handle_get_mirror_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 对象读取成功后才解码已有模式、状态和全局标识。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = cls_client::mirror_image_get_finish(&iter, &m_mirror_image);
  }

  // 已有登记必须先通过模式和状态检查。
  if (r == 0) {
    // 启用请求不负责在日志模式与快照模式间转换。
    if (m_mirror_image.mode != m_mode) {
      lderr(m_cct) << "invalid current image mirror mode" << dendl;
      finish(-EINVAL);
      return;
    // 模式一致且已启用就直接成功，不再创建主快照。
    } else if (m_mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
      ldout(m_cct, 10) << "mirroring is already enabled" << dendl;
      finish(0);
      return;
    // 仅允许全局标识一致的非主创建流程接续已有占位记录。
    } else if (
        m_mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_CREATING &&
        m_mirror_image.global_image_id == m_non_primary_global_image_id) {
      // special case where rbd-mirror injects a quasi-enabled mirror image
      // entry to record the local image id prior to creating the image
      // 已预登记的非主映像必须有跨站共享的全局标识。
      ceph_assert(!m_mirror_image.global_image_id.empty());
      ldout(m_cct, 10) << "enabling mirroring on in-progress image replication"
                       << dendl;
    // 禁用尚未完成时拒绝重新启用。
    } else if (
	m_mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_DISABLING) {
      lderr(m_cct) << "currently disabling" << dendl;
      finish(-EINVAL);
      return;
    } else {
      lderr(m_cct) << "unexpected mirror image state" << dendl;
      // 其余状态或创建标识不匹配时不覆盖原记录。
      finish(-EINVAL);
      return;
    }
  // 找不到登记时才按请求模式构造新记录。
  } else if (r == -ENOENT) {
    m_mirror_image.mode = m_mode;
    // 未指定远端标识表示本地主映像，需要生成新的全局标识。
    if (m_non_primary_global_image_id.empty()) {
      uuid_d uuid_gen;
      uuid_gen.generate_random();
      m_mirror_image.global_image_id = uuid_gen.to_string();
    } else {
      // 非主映像沿用主站分配的全局标识以关联两端。
      m_mirror_image.global_image_id = m_non_primary_global_image_id;
    }
  } else {
    lderr(m_cct) << "failed to retrieve mirror image: " << cpp_strerror(r)
                 << dendl;
    // 查询或解码错误不能当作首次启用。
    finish(r);
    return;
  }

  // 记录就绪后按模式决定是否需要核实日志所有权。
  get_tag_owner();
}

// 只对准备作为主映像启用的日志映像检查标签。
template <typename I>
void EnableRequest<I>::get_tag_owner() {
  // 快照模式通过创建主快照或设置非主特性建立角色。
  if (m_mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    open_image();
    return;
  // 日志非主映像已带全局标识，可直接更新登记。
  } else if (!m_non_primary_global_image_id.empty()) {
    image_state_update();
    return;
  }

  ldout(m_cct, 10)  << dendl;

  using klass = EnableRequest<I>;
  Context *ctx = create_context_callback<
      klass, &klass::handle_get_tag_owner>(this);
  // 异步核实本地是否拥有日志标签，结果写入请求成员。
  librbd::Journal<>::is_tag_owner(m_io_ctx, m_image_id, &m_is_primary,
                                  m_op_work_queue, ctx);
}

// 区分无法读取标签和确定本地不拥有标签。
template <typename I>
void EnableRequest<I>::handle_get_tag_owner(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 标签查询失败时保留底层错误。
  if (r < 0) {
    lderr(m_cct) << "failed to check tag ownership: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 没有远端标识却不持有标签时不能作为主映像启用。
  if (!m_is_primary) {
    lderr(m_cct) << "last journal tag not owned by local cluster" << dendl;
    finish(-EINVAL);
    return;
  }

  // 本地主角色得到确认后才请求写入启用状态。
  image_state_update();
}

// 快照模式仅在创建主快照且未借到上下文时打开映像。
template <typename I>
void EnableRequest<I>::open_image() {
  // 非主映像先限制普通客户端写入，无需创建本地主快照。
  if (!m_non_primary_global_image_id.empty()) {
    // special case for rbd-mirror creating a non-primary image
    enable_non_primary_feature();
    return;
  // 已有打开的映像可直接使用，收尾时由调用者负责关闭。
  } else if (m_image_ctx != nullptr) {
    create_primary_snapshot();
    return;
  }

  ldout(m_cct, 10) << dendl;

  // 标记本请求负责关闭即将打开的映像。
  m_close_image = true;
  // 按本地编号打开可写的映像头视图，未选定具体快照。
  m_image_ctx = I::create("", m_image_id, CEPH_NOSNAP, m_io_ctx, false);

  auto ctx = create_context_callback<
    EnableRequest<I>, &EnableRequest<I>::handle_open_image>(this);
  // 跳过父映像打开并忽略迁移标记，完成后再创建快照。
  m_image_ctx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT |
                           OPEN_FLAG_IGNORE_MIGRATING, ctx);
}

// 临时打开成功后才开始建立主快照。
template <typename I>
void EnableRequest<I>::handle_open_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 打开失败清空临时指针，直接报告错误。
  if (r < 0) {
    lderr(m_cct) << "failed to open image: " << cpp_strerror(r) << dendl;
    m_image_ctx = nullptr;
    finish(r);
    return;
  }

  // 此时请求持有已打开的映像，创建结束后还需关闭。
  create_primary_snapshot();
}

// 创建用于标记主角色的初始镜像快照。
template <typename I>
void EnableRequest<I>::create_primary_snapshot() {
  ldout(m_cct, 10) << dendl;

  // 无论借用还是临时打开，都必须有可用的映像上下文。
  ceph_assert(m_image_ctx != nullptr);
  uint64_t snap_create_flags;
  // 将映像默认快照选项转换为内部标志，转换失败视为违反前提。
  int r = util::snap_create_flags_api_to_internal(
      m_cct, util::get_default_snap_create_flags(m_image_ctx),
      &snap_create_flags);
  ceph_assert(r == 0);
  auto ctx = create_context_callback<
    EnableRequest<I>,
    &EnableRequest<I>::handle_create_primary_snapshot>(this);
  // 干净映像以零作为未变更的起点，否则用无快照哨兵表示未提供起点。
  auto req = snapshot::CreatePrimaryRequest<I>::create(
    m_image_ctx, m_mirror_image.global_image_id,
    (m_image_clean ? 0 : CEPH_NOSNAP), snap_create_flags,
    snapshot::CREATE_PRIMARY_FLAG_IGNORE_EMPTY_PEERS, &m_snap_id, ctx);
  // 允许对端集合为空，快照编号由子请求写回。
  req->send();
}

// 先保存创建错误，再决定是否需要关闭临时映像。
template <typename I>
void EnableRequest<I>::handle_create_primary_snapshot(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 创建失败也不能跳过临时映像的关闭流程。
  if (r < 0) {
    lderr(m_cct) << "failed to create initial primary snapshot: "
                 << cpp_strerror(r) << dendl;
    m_ret_val = r;
  }

  // 统一处理借用和自行打开两种上下文归属。
  close_image();
}

// 只关闭由本请求打开的映像。
template <typename I>
void EnableRequest<I>::close_image() {
  // 借用的映像保持打开，直接根据快照结果决定是否更新登记。
  if (!m_close_image) {
    // 创建失败时不能对外发布启用状态。
    if (m_ret_val < 0) {
      finish(m_ret_val);
    } else {
      image_state_update();
    }
    return;
  }

  ldout(m_cct, 10) << dendl;

  auto ctx = create_context_callback<
    EnableRequest<I>, &EnableRequest<I>::handle_close_image>(this);
  // 临时映像关闭完成后再决定最终结果。
  m_image_ctx->state->close(ctx);
}

// 合并创建和关闭结果，优先保留创建错误。
template <typename I>
void EnableRequest<I>::handle_close_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 关闭回调后不再通过临时上下文访问映像。
  m_image_ctx = nullptr;

  // 关闭失败也会阻止后续启用登记。
  if (r < 0) {
    lderr(m_cct) << "failed to close image: " << cpp_strerror(r) << dendl;
    // 仅在快照创建成功时用关闭错误作为返回值。
    if (m_ret_val == 0) {
      m_ret_val = r;
    }
  }

  // 任一阶段失败都在写入启用状态前结束。
  if (m_ret_val < 0) {
    finish(m_ret_val);
    return;
  }

  // 临时映像已关闭，使用独立保存的元数据上下文更新登记。
  image_state_update();
}


// 为快照非主映像设置限制普通客户端写入的特性位。
template <typename I>
void EnableRequest<I>::enable_non_primary_feature() {
  // 非快照模式无需这一步，直接转入状态更新。
  if (m_mirror_image.mode != cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    image_state_update();
    return;
  }

  ldout(m_cct, 10) << dendl;

  // ensure image is flagged with non-primary feature so that
  // standard RBD clients cannot write to it.
  librados::ObjectWriteOperation op;
  // 特性值和掩码都只指定非主位，保留其他特性。
  cls_client::set_features(&op, RBD_FEATURE_NON_PRIMARY,
                           RBD_FEATURE_NON_PRIMARY);

  auto aio_comp = create_rados_callback<
    EnableRequest<I>,
    &EnableRequest<I>::handle_enable_non_primary_feature>(this);
  // 向映像头提交特性变更，实际结果由写回调报告。
  int r = m_io_ctx.aio_operate(util::header_name(m_image_id), aio_comp, &op);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 非主快照路径在特性写入后结束本次启用请求。
template <typename I>
void EnableRequest<I>::handle_enable_non_primary_feature(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 写入失败时把错误交还创建方。
  if (r < 0) {
    lderr(m_cct) << "failed to enable non-primary feature: "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 此处不写启用状态，首次建立快照关联后由回放器另行更新。
  finish(0);
}

// 将已准备好的镜像记录交给状态更新请求。
template <typename I>
void EnableRequest<I>::image_state_update() {
  ldout(m_cct, 10) << dendl;

  auto ctx = create_context_callback<
    EnableRequest<I>, &EnableRequest<I>::handle_image_state_update>(this);
  // 目标为已启用，沿用前面取得或生成的全局标识和模式。
  auto req = ImageStateUpdateRequest<I>::create(
    m_io_ctx, m_image_id, cls::rbd::MIRROR_IMAGE_STATE_ENABLED,
    m_mirror_image, ctx);
  req->send();
}

// 接收状态更新结果，本层不撤销已创建的主快照。
template <typename I>
void EnableRequest<I>::handle_image_state_update(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 登记失败时保留子请求返回码。
  if (r < 0) {
    lderr(m_cct) << "failed to enable mirroring: " << cpp_strerror(r)
                 << dendl;
  }

  finish(r);
}

// 在所有自有映像操作结束后通知调用方并释放请求。
template <typename I>
void EnableRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace mirror
} // namespace librbd

template class librbd::mirror::EnableRequest<librbd::ImageCtx>;
