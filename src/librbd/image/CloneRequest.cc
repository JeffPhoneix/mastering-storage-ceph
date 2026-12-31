// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/rbd/cls_rbd_client.h"
#include "cls/rbd/cls_rbd_types.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/ceph_assert.h"
#include "librbd/ImageState.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/deep_copy/MetadataCopyRequest.h"
#include "librbd/image/AttachChildRequest.h"
#include "librbd/image/AttachParentRequest.h"
#include "librbd/image/CloneRequest.h"
#include "librbd/image/CreateRequest.h"
#include "librbd/image/RemoveRequest.h"
#include "librbd/image/Types.h"
#include "librbd/mirror/EnableRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::CloneRequest: " << this << " " \
                           << __func__ << ": "

#define MAX_KEYS 64

namespace librbd {
namespace image {

using util::create_rados_callback;
using util::create_context_callback;
using util::create_async_context_callback;

// 保存两端的池和镜像标识，先按继承父特性准备，等解析子选项后再决定。
template <typename I>
CloneRequest<I>::CloneRequest(
    ConfigProxy& config,
    IoCtx& parent_io_ctx,
    const std::string& parent_image_id,
    const std::string& parent_snap_name,
    const cls::rbd::SnapshotNamespace& parent_snap_namespace,
    uint64_t parent_snap_id,
    IoCtx &c_ioctx,
    const std::string &c_name,
    const std::string &c_id,
    ImageOptions c_options,
    cls::rbd::MirrorImageMode mirror_image_mode,
    const std::string &non_primary_global_image_id,
    const std::string &primary_mirror_uuid,
    asio::ContextWQ *op_work_queue, Context *on_finish)
  : m_config(config), m_parent_io_ctx(parent_io_ctx),
    m_parent_image_id(parent_image_id), m_parent_snap_name(parent_snap_name),
    m_parent_snap_namespace(parent_snap_namespace),
    m_parent_snap_id(parent_snap_id), m_ioctx(c_ioctx), m_name(c_name),
    m_id(c_id), m_opts(c_options), m_mirror_image_mode(mirror_image_mode),
    m_non_primary_global_image_id(non_primary_global_image_id),
    m_primary_mirror_uuid(primary_mirror_uuid),
    m_op_work_queue(op_work_queue), m_on_finish(on_finish),
    m_use_p_features(true) {

  // 子镜像的配置和日志上下文取自目标端，父子可以位于不同池。
  m_cct = reinterpret_cast<CephContext *>(m_ioctx.cct());

  bool default_format_set;
  // 区分未指定格式和显式要求旧格式，后者留给校验拒绝。
  m_opts.is_set(RBD_IMAGE_OPTION_FORMAT, &default_format_set);
  if (!default_format_set) {
    // 默认创建格式二镜像，克隆关系的版本另行选择。
    m_opts.set(RBD_IMAGE_OPTION_FORMAT, static_cast<uint64_t>(2));
  }

  ldout(m_cct, 20) << "parent_pool_id=" << parent_io_ctx.get_id() << ", "
                   << "parent_image_id=" << parent_image_id << ", "
		   << "parent_snap=" << parent_snap_name << "/"
                   << parent_snap_id << " clone to "
                   << "pool_id=" << m_ioctx.get_id() << ", "
                   << "name=" << m_name << ", "
                   << "opts=" << m_opts << dendl;
}

// 从本地参数检查启动，失败时可能在返回前就完成并销毁请求。
template <typename I>
void CloneRequest<I>::send() {
  ldout(m_cct, 20) << dendl;
  // 打开父镜像前先排除无需访问快照即可判断的错误。
  validate_options();
}

// 分别检查镜像格式、特性位和父子关系的编码版本。
template <typename I>
void CloneRequest<I>::validate_options() {
  ldout(m_cct, 20) << dendl;

  uint64_t format = 0;
  // 构造时已补齐默认值，读取失败留下的零也无法通过检查。
  m_opts.get(RBD_IMAGE_OPTION_FORMAT, &format);
  // 即使采用一代克隆协议，子镜像也必须是格式二。
  if (format != 2) {
    lderr(m_cct) << "unsupported format for clone: " << format << dendl;
    complete(-EINVAL);
    return;
  }

  // 只有显式提供整组特性时才覆盖父镜像的默认值。
  if (m_opts.get(RBD_IMAGE_OPTION_FEATURES, &m_features) == 0) {
    // 未知位无法由本客户端解释，直接返回功能不支持。
    if (m_features & ~RBD_FEATURES_ALL) {
      lderr(m_cct) << "librbd does not support requested features" << dendl;
      complete(-ENOSYS);
      return;
    }
    // 显式的零也算覆盖，随后仍要检查分层能力。
    m_use_p_features = false;
  }

  // 没有指定克隆版本才查询目标池配置。
  if (m_opts.get(RBD_IMAGE_OPTION_CLONE_FORMAT, &m_clone_format) < 0) {
    std::string default_clone_format = m_config.get_val<std::string>(
      "rbd_default_clone_format");
    // 配置指定一代时覆盖成员的二代初值。
    if (default_clone_format == "1") {
      m_clone_format = 1;
    // 自动模式根据目标集群允许的客户端版本选择协议。
    } else if (default_clone_format == "auto") {
      librados::Rados rados(m_ioctx);
      int8_t min_compat_client;
      int8_t require_min_compat_client;
      // 同时取得当前兼容下限和显式要求的兼容下限。
      int r = rados.get_min_compatible_client(&min_compat_client,
                                              &require_min_compat_client);
      // 查询失败就返回原错误，避免猜测客户端能力。
      if (r < 0) {
        complete(r);
        return;
      }
      // 两个下限都早于 Mimic 时才回退到一代。
      if (std::max(min_compat_client, require_min_compat_client) <
            CEPH_RELEASE_MIMIC) {
        m_clone_format = 1;
      }
    }
  }

  // 显式指定的协议也只能取一或二。
  if (m_clone_format < 1 || m_clone_format > 2) {
    lderr(m_cct) << "unsupported clone format: " << m_clone_format << dendl;
    complete(-EINVAL);
    return;
  }

  // 一代子索引无法表达跨命名空间的关系，池不同本身不触发此错误。
  if (m_clone_format == 1 &&
      m_parent_io_ctx.get_namespace() != m_ioctx.get_namespace()) {
    ldout(m_cct, 1) << "clone v2 required for cross-namespace clones" << dendl;
    complete(-EXDEV);
    return;
  }

  // 通过版本检查后才为源快照分配上下文。
  open_parent();
}

// 只读打开指定父快照，无需递归打开它自己的父镜像。
template <typename I>
void CloneRequest<I>::open_parent() {
  ldout(m_cct, 20) << dendl;
  // 名称非空与编号有效必须恰好满足一个条件。
  ceph_assert(m_parent_snap_name.empty() ^ (m_parent_snap_id == CEPH_NOSNAP));

  // 已知编号时无需按名称查找，也无需补快照命名空间。
  if (m_parent_snap_id != CEPH_NOSNAP) {
    m_parent_image_ctx = I::create("", m_parent_image_id, m_parent_snap_id,
                                   m_parent_io_ctx, true);
  } else {
    // 按名称打开时先传入快照名，最后的真值表示只读。
    m_parent_image_ctx = I::create("", m_parent_image_id,
                                   m_parent_snap_name.c_str(),
                                   m_parent_io_ctx,
                                   true);
    // 同名快照可属于不同类型，打开前补齐查找范围。
    m_parent_image_ctx->snap_namespace = m_parent_snap_namespace;
  }

  // 由打开回调接收解析出的实际快照编号。
  Context *ctx = create_context_callback<
    CloneRequest<I>, &CloneRequest<I>::handle_open_parent>(this);
  // 只读取本层元数据，跳过祖先链的打开。
  m_parent_image_ctx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT, ctx);
}

// 以打开结果确定是否持有需要关闭的父上下文。
template <typename I>
void CloneRequest<I>::handle_open_parent(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 打开失败时状态机已释放上下文，不能再发起关闭。
  if (r < 0) {
    m_parent_image_ctx = nullptr;

    lderr(m_cct) << "failed to open parent image: " << cpp_strerror(r) << dendl;
    complete(r);
    return;
  }

  // 将按名称和按编号两路统一为实际选中的快照编号。
  m_parent_snap_id = m_parent_image_ctx->snap_id;
  // 父引用同时记录池编号、池命名空间、镜像编号和快照编号。
  m_pspec = {m_parent_io_ctx.get_id(), m_parent_io_ctx.get_namespace(),
             m_parent_image_id, m_parent_snap_id};
  // 引用已确定，继续检查能否以此快照作为克隆源。
  validate_parent();
}

// 核实父端支持分层并取得子镜像初始容量。
template <typename I>
void CloneRequest<I>::validate_parent() {
  ldout(m_cct, 20) << dendl;

  // 未识别的操作特性会禁止变更父子关系，即使父端是只读打开。
  if (m_parent_image_ctx->operations_disabled) {
    lderr(m_cct) << "image operations disabled due to unsupported op features"
                 << dendl;
    // 从此处失败须先关闭已打开的父镜像，再上报原因。
    m_r_saved = -EROFS;
    close_parent();
    return;
  }

  // 当前可写版本不能充当固定的快照基线。
  if (m_parent_image_ctx->snap_id == CEPH_NOSNAP) {
    lderr(m_cct) << "image to be cloned must be a snapshot" << dendl;
    m_r_saved = -EINVAL;
    close_parent();
    return;
  }

  // 旧格式缺少本流程所需的父子关系支持。
  if (m_parent_image_ctx->old_format) {
    lderr(m_cct) << "parent image must be in new format" << dendl;
    m_r_saved = -EINVAL;
    close_parent();
    return;
  }

  // 在同一次共享持锁期间读取特性和快照表，防止本地刷新交错更新。
  m_parent_image_ctx->image_lock.lock_shared();
  uint64_t p_features = m_parent_image_ctx->features;
  // 取快照时的字节数，父镜像当前容量可能已经变化。
  m_size = m_parent_image_ctx->get_image_size(m_parent_image_ctx->snap_id);

  bool snap_protected;
  // 查表失败时保护标志不可用，后面先检查返回码。
  int r = m_parent_image_ctx->is_snap_protected(m_parent_image_ctx->snap_id, &snap_protected);
  // 在关闭或启动子请求前释放本地读锁，它不会阻止远端解除保护。
  m_parent_image_ctx->image_lock.unlock_shared();

  // 无论子端怎样配置，父端自身都必须支持分层。
  if ((p_features & RBD_FEATURE_LAYERING) != RBD_FEATURE_LAYERING) {
    lderr(m_cct) << "parent image must support layering" << dendl;
    m_r_saved = -ENOSYS;
    close_parent();
    return;
  }
  // 未显式提供子特性时才沿用刚读出的父特性。
  if (m_use_p_features) {
    m_features = p_features;
  }

  // 快照记录缺失时保留查表错误，二代克隆也不能继续。
  if (r < 0) {
    lderr(m_cct) << "unable to locate parent's snapshot" << dendl;
    m_r_saved = r;
    close_parent();
    return;
  }

  // 只有一代要求已保护，登记子项后还会刷新父状态复查。
  if (m_clone_format == 1 && !snap_protected) {
    lderr(m_cct) << "parent snapshot must be protected" << dendl;
    m_r_saved = -EINVAL;
    close_parent();
    return;
  }

  // 父端条件成立后再检查目标端是否可用。
  validate_child();
}

// 检查子端分层能力和旧格式名称占用情况。
template <typename I>
void CloneRequest<I>::validate_child() {
  ldout(m_cct, 15) << dendl;

  // 显式覆盖可能丢掉分层位，此时尚无子镜像需要回收。
  if ((m_features & RBD_FEATURE_LAYERING) != RBD_FEATURE_LAYERING) {
    lderr(m_cct) << "cloning image must support layering" << dendl;
    m_r_saved = -ENOSYS;
    close_parent();
    return;
  }

  using klass = CloneRequest<I>;
  // 将旧头对象的查询结果交给名称检查回调。
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_validate_child>(this);

  librados::ObjectReadOperation op;
  // 只关心旧头是否存在，无需大小和修改时间。
  op.stat(NULL, NULL, NULL);

  // 在子池按名称探测旧格式，格式二的重名由目录写入检查。
  int r = m_ioctx.aio_operate(util::old_header_name(m_name), comp, &op,
                              &m_out_bl);
  // 零只表示已提交，释放本地完成句柄后仍由回调推进。
  ceph_assert(r == 0);
  comp->release();
}

// 仅当旧头明确不存在时才开始创建。
template <typename I>
void CloneRequest<I>::handle_validate_child(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 旧头存在时查询可返回零，这里原样保存结果，没有转换成重名错误。
  if (r != -ENOENT) {
    lderr(m_cct) << "rbd image " << m_name << " already exists" << dendl;
    m_r_saved = r;
    close_parent();
    return;
  }

  // 旧名称空闲后交给创建请求登记新格式目录项。
  create_child();
}

// 补齐未指定的对象布局并推迟镜像复制功能的启用。
template <typename I>
void CloneRequest<I>::create_child() {
  ldout(m_cct, 15) << dendl;

  uint64_t order = m_parent_image_ctx->order;
  // 对象大小按二的幂表示，未指定指数才继承父值。
  if (m_opts.get(RBD_IMAGE_OPTION_ORDER, &order) != 0) {
    m_opts.set(RBD_IMAGE_OPTION_ORDER, order);
  }
  // 将选定的特性显式交给创建请求，避免改用池默认特性。
  m_opts.set(RBD_IMAGE_OPTION_FEATURES, m_features);

  uint64_t stripe_unit = m_parent_image_ctx->stripe_unit;
  // 条带单元按字节继承，独立于每组对象数的选择。
  if (m_opts.get(RBD_IMAGE_OPTION_STRIPE_UNIT, &stripe_unit) != 0) {
    m_opts.set(RBD_IMAGE_OPTION_STRIPE_UNIT, stripe_unit);
  }

  uint64_t stripe_count = m_parent_image_ctx->stripe_count;
  // 未给出条带宽度时沿用父端每组的对象数。
  if (m_opts.get(RBD_IMAGE_OPTION_STRIPE_COUNT, &stripe_count) != 0) {
    m_opts.set(RBD_IMAGE_OPTION_STRIPE_COUNT, stripe_count);
  }

  using klass = CloneRequest<I>;
  // 创建完成后再打开子镜像，失败则由创建流程处理部分写入。
  Context *ctx = create_context_callback<
    klass, &klass::handle_create_child>(this);

  // 以快照容量建空镜像，跳过自动启用复制，等父子登记和元数据复制完成。
  auto req = CreateRequest<I>::create(
    m_config, m_ioctx, m_name, m_id, m_size, m_opts,
    image::CREATE_FLAG_SKIP_MIRROR_ENABLE,
    cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, m_non_primary_global_image_id,
    m_primary_mirror_uuid, m_op_work_queue, ctx);
  // 移交创建工作，当前请求继续持有父快照上下文。
  req->send();
}

// 区分编号冲突的直接完成路径和常规关闭路径。
template <typename I>
void CloneRequest<I>::handle_create_child(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 编号占用时直接回报，此分支没有调用关闭父镜像的步骤。
  if (r == -EBADF) {
    ldout(m_cct, 5) << "image id already in-use" << dendl;
    complete(r);
    return;
  } else if (r < 0) {
    lderr(m_cct) << "error creating child: " << cpp_strerror(r) << dendl;
    // 其他创建错误只需在本层关闭父端，不重复删除子端。
    m_r_saved = r;
    close_parent();
    return;
  }
  // 成功创建后还需打开子端才能写入父引用。
  open_child();
}

// 以可写方式打开新镜像的当前版本。
template <typename I>
void CloneRequest<I>::open_child() {
  ldout(m_cct, 15) << dendl;

  // 按新名称查找镜像，不指定快照且关闭只读选项。
  m_imctx = I::create(m_name, "", nullptr, m_ioctx, false);

  using klass = CloneRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_open_child>(this);

  // 父链接尚待建立，此处跳过自动打开父端。
  uint64_t flags = OPEN_FLAG_SKIP_OPEN_PARENT;
  // 迁移中的目标允许本次内部打开绕过迁移限制。
  if ((m_features & RBD_FEATURE_MIGRATING) != 0) {
    flags |= OPEN_FLAG_IGNORE_MIGRATING;
  }

  // 等待状态机完成打开后才能使用子上下文。
  m_imctx->state->open(flags, ctx);
}

// 打开失败时子镜像已创建，仍需按名称和编号清理。
template <typename I>
void CloneRequest<I>::handle_open_child(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 状态机已销毁打开失败的上下文，跳过子端关闭。
  if (r < 0) {
    m_imctx = nullptr;

    lderr(m_cct) << "Error opening new image: " << cpp_strerror(r) << dendl;
    m_r_saved = r;
    // 直接尝试移除新建镜像并保留打开错误。
    remove_child();
    return;
  }

  // 先让子端指向父快照，再登记反向关系。
  attach_parent();
}

// 在子头中建立覆盖整个初始字节范围的父引用。
template <typename I>
void CloneRequest<I>::attach_parent() {
  ldout(m_cct, 15) << dendl;

  auto ctx = create_context_callback<
    CloneRequest<I>, &CloneRequest<I>::handle_attach_parent>(this);
  // 传入假值表示首次关联，无需替换原有父引用。
  auto req = AttachParentRequest<I>::create(
    *m_imctx, m_pspec, m_size, false, ctx);
  // 子请求遇到接口不支持且父命名空间可省略时会改用旧接口重试。
  req->send();
}

// 父引用写入结果决定能否登记子项。
template <typename I>
void CloneRequest<I>::handle_attach_parent(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 关联失败时先关子端，关闭回调根据保存的错误启动移除。
  if (r < 0) {
    lderr(m_cct) << "failed to attach parent: " << cpp_strerror(r) << dendl;
    m_r_saved = r;
    close_child();
    return;
  }

  // 反向登记需要同时使用两个仍打开的上下文。
  attach_child();
}

// 按克隆协议把新子镜像登记到父快照对应的索引中。
template <typename I>
void CloneRequest<I>::attach_child() {
  ldout(m_cct, 15) << dendl;

  auto ctx = create_context_callback<
    CloneRequest<I>, &CloneRequest<I>::handle_attach_child>(this);
  // 空旧父指针和零编号表示没有旧关系需要解除。
  auto req = AttachChildRequest<I>::create(
    m_imctx, m_parent_image_ctx, m_parent_image_ctx->snap_id, nullptr, 0,
    m_clone_format, ctx);
  // 一代请求会复查保护状态，二代请求在父快照登记子引用。
  req->send();
}

// 反向登记失败也要回收已经写入父引用的子镜像。
template <typename I>
void CloneRequest<I>::handle_attach_child(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 保存登记错误，移除时由删除流程处理已有父关系。
  if (r < 0) {
    lderr(m_cct) << "failed to attach child: " << cpp_strerror(r) << dendl;
    m_r_saved = r;
    close_child();
    return;
  }

  // 双向登记成功后才复制镜像元数据。
  copy_metadata();
}

// 复用深拷贝的元数据阶段，数据对象仍通过父关系共享。
template <typename I>
void CloneRequest<I>::copy_metadata() {
  ldout(m_cct, 15) << dendl;

  auto ctx = create_context_callback<
    CloneRequest<I>, &CloneRequest<I>::handle_copy_metadata>(this);
  // 子请求从父镜像头分页读取键值并写入子头，不能据此推断键值来自快照时刻。
  auto req = deep_copy::MetadataCopyRequest<I>::create(
    m_parent_image_ctx, m_imctx, ctx);
  // 复制结果由子请求汇总后回传。
  req->send();
}

// 元数据复制成功才进入镜像复制策略判断。
template <typename I>
void CloneRequest<I>::handle_copy_metadata(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 已写入的部分元数据随失败子镜像一起清理。
  if (r < 0) {
    lderr(m_cct) << "failed to copy metadata: " << cpp_strerror(r) << dendl;
    m_r_saved = r;
    close_child();
    return;
  }

  // 父子关系和元数据均就绪后再允许启用复制。
  get_mirror_mode();
}

// 按非主副本、显式模式、池策略的顺序决定是否启用复制。
template <typename I>
void CloneRequest<I>::get_mirror_mode() {
  ldout(m_cct, 15) << dendl;

  uint64_t mirror_image_mode;
  // 非主副本已有全局标识，直接使用构造时传入的模式。
  if (!m_non_primary_global_image_id.empty()) {
    enable_mirror();
    return;
  } else if (m_opts.get(RBD_IMAGE_OPTION_MIRROR_IMAGE_MODE,
                        &mirror_image_mode) == 0) {
    // 显式模式优先于日志特性检查，也可以指定快照复制。
    m_mirror_image_mode = static_cast<cls::rbd::MirrorImageMode>(
      mirror_image_mode);
    enable_mirror();
    return;
  } else if (!m_imctx->test_features(RBD_FEATURE_JOURNALING)) {
    // 无日志且未显式启用时跳过池级自动复制。
    close_child();
    return;
  }

  librados::ObjectReadOperation op;
  // 为日志镜像构造读取目标池复制策略的操作。
  cls_client::mirror_mode_get_start(&op);

  using klass = CloneRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_get_mirror_mode>(this);
  // 清空此前探测旧头使用的返回缓冲区。
  m_out_bl.clear();
  // 从子端元数据上下文读取策略，回调负责解码。
  m_imctx->md_ctx.aio_operate(RBD_MIRRORING,
			      comp, &op, &m_out_bl);
  // 释放提交方的完成句柄引用，结果缓冲区仍由请求持有。
  comp->release();
}

// 区分未配置复制、池级自动启用和真正的查询失败。
template <typename I>
void CloneRequest<I>::handle_get_mirror_mode(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 只有读取成功才从缓冲区解码，解码错误同样参与后续判断。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = cls_client::mirror_mode_get_finish(&it, &m_mirror_mode);
  }

  // 策略对象缺失时沿用禁用初值，其他错误会触发子镜像回收。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to retrieve mirror mode: " << cpp_strerror(r)
                 << dendl;

    m_r_saved = r;
  } else if (m_mirror_mode == cls::rbd::MIRROR_MODE_POOL) {
    // 池级自动复制选择日志模式。
    m_mirror_image_mode = cls::rbd::MIRROR_IMAGE_MODE_JOURNAL;
    enable_mirror();
    return;
  }

  // 未启用或查询失败都先关闭子端，由保存的结果区分去留。
  close_child();
}

// 使用已打开的子镜像启动选定的复制模式。
template <typename I>
void CloneRequest<I>::enable_mirror() {
  ldout(m_cct, 15) << dendl;

  using klass = CloneRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_enable_mirror>(this);
  // 新建子镜像按干净状态传入，非主副本同时携带全局编号。
  auto req = mirror::EnableRequest<I>::create(
    m_imctx, m_mirror_image_mode, m_non_primary_global_image_id, true, ctx);
  // 等待启用结果，期间不能释放子上下文。
  req->send();
}

// 将复制启用结果并入克隆的关闭流程。
template <typename I>
void CloneRequest<I>::handle_enable_mirror(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 启用失败会使整个克隆进入回收路径。
  if (r < 0) {
    lderr(m_cct) << "failed to enable mirroring: " << cpp_strerror(r)
               << dendl;
    m_r_saved = r;
  }
  // 无论是否成功，子端都先于父端关闭。
  close_child();
}

// 仅对已成功打开的子镜像发起异步关闭。
template <typename I>
void CloneRequest<I>::close_child() {
  ldout(m_cct, 15) << dendl;

  ceph_assert(m_imctx != nullptr);

  auto ctx = create_context_callback<
    CloneRequest<I>, &CloneRequest<I>::handle_close_child>(this);
  // 由状态机释放上下文，关闭回调只使用请求保存的状态。
  m_imctx->state->close(ctx);
}

// 根据先前步骤和关闭本身的结果决定是否保留子镜像。
template <typename I>
void CloneRequest<I>::handle_close_child(int r) {
  ldout(m_cct, 15) << dendl;

  // 回调执行时上下文已释放，后续移除按标识重新打开。
  m_imctx = nullptr;

  if (r < 0) {
    lderr(m_cct) << "couldn't close image: " << cpp_strerror(r) << dendl;
    // 关闭错误只能填补成功状态，不能覆盖更早的失败。
    if (m_r_saved == 0) {
      m_r_saved = r;
    }
  }

  // 即使仅子端关闭失败，也会尝试移除本次克隆。
  if (m_r_saved < 0) {
    remove_child();
    return;
  }

  // 子端成功关闭后保留镜像，父端关闭失败不会再回到这里。
  close_parent();
}

// 用普通删除流程尽力撤销已经创建的子镜像。
template <typename I>
void CloneRequest<I>::remove_child() {
  ldout(m_cct, 15) << dendl;

  using klass = CloneRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_remove_child>(this);

  // 不强制删除也不从回收站删除，内部回滚无需向外报告进度。
  auto req = librbd::image::RemoveRequest<I>::create(
   m_ioctx, m_name, m_id, false, false, m_no_op, m_op_work_queue, ctx);
  // 让移除请求完成自己的预检查和资源清理后再关闭父端。
  req->send();
}

// 移除失败只记录日志，调用者仍收到最初的克隆错误。
template <typename I>
void CloneRequest<I>::handle_remove_child(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 清理失败可能留下子镜像，此处没有再次重试。
  if (r < 0) {
    lderr(m_cct) << "Error removing failed clone: "
		 << cpp_strerror(r) << dendl;
  }

  // 即使子端残留也继续释放父端上下文。
  close_parent();
}

// 汇合父端校验失败和子端处理结束后的关闭路径。
template <typename I>
void CloneRequest<I>::close_parent() {
  ldout(m_cct, 20) << dendl;
  ceph_assert(m_parent_image_ctx != nullptr);

  auto ctx = create_context_callback<
    CloneRequest<I>, &CloneRequest<I>::handle_close_parent>(this);
  // 父端状态机完成释放后才能通知等待者。
  m_parent_image_ctx->state->close(ctx);
}

// 父端关闭是最后一步，只在此前成功时采用它的错误。
template <typename I>
void CloneRequest<I>::handle_close_parent(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 清除已被状态机释放的父指针。
  m_parent_image_ctx = nullptr;

  if (r < 0) {
    lderr(m_cct) << "failed to close parent image: "
		 << cpp_strerror(r) << dendl;
    // 保留更早的子端错误以供调用者定位失败阶段。
    if (m_r_saved == 0) {
      m_r_saved = r;
    }
  }

  // 将累计结果交给唯一的最终通知入口。
  complete(m_r_saved);
}

// 通知上层等待者后销毁本次克隆请求。
template <typename I>
void CloneRequest<I>::complete(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 回调可唤醒同步调用方，此后不再使用其借出的资源。
  m_on_finish->complete(r);
  delete this;
}

} //namespace image
} //namespace librbd

template class librbd::image::CloneRequest<librbd::ImageCtx>;
