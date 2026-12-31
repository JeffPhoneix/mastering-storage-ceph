// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/EnableFeaturesRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/image/SetFlagsRequest.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/journal/CreateRequest.h"
#include "librbd/journal/TypeTraits.h"
#include "librbd/mirror/EnableRequest.h"
#include "librbd/object_map/CreateRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::EnableFeaturesRequest: "

namespace librbd {
namespace operation {

using util::create_async_context_callback;
using util::create_context_callback;
using util::create_rados_callback;

// 将回调和操作编号传给基类，保留待开启的特性位。
template <typename I>
EnableFeaturesRequest<I>::EnableFeaturesRequest(I &image_ctx,
                                                Context *on_finish,
                                                uint64_t journal_op_tid,
                                                uint64_t features)
  : Request<I>(image_ctx, on_finish, journal_op_tid), m_features(features) {
}

// 在调用方持有本地所有权锁时启动特性变更。
template <typename I>
void EnableFeaturesRequest<I>::send_op() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  // 此断言约束本地锁，独占锁所有权由操作入口另行检查。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  ldout(cct, 20) << this << " " << __func__ << ": features=" << m_features
		 << dendl;
  // 先排队等待镜像状态允许修改。
  send_prepare_lock();
}

// 各阶段通过回调衔接，此处仅判断最终完成。
template <typename I>
bool EnableFeaturesRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << " r=" << r << dendl;

  // 负值留下错误记录，仍按终态返回。
  if (r < 0) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }
  return true;
}

// 取得镜像状态队列中的准备位置。
template <typename I>
void EnableFeaturesRequest<I>::send_prepare_lock() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 将就绪回调转投工作队列，避免继承调用方的锁上下文。
  image_ctx.state->prepare_lock(create_async_context_callback(
    image_ctx, create_context_callback<
    EnableFeaturesRequest<I>,
    &EnableFeaturesRequest<I>::handle_prepare_lock>(this)));
}

// 只有成功进入准备状态才需要后续配对清理。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_prepare_lock(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 镜像已关闭等准备错误直接交给基类结束。
  if (*result < 0) {
    lderr(cct) << "failed to lock image: " << cpp_strerror(*result) << dendl;
    return this->create_context_finisher(*result);
  }

  // 由阻写回调继续，当前回调不销毁请求。
  send_block_writes();
  return nullptr;
}

// 暂停本端新写，等待已有写入排空。
template <typename I>
void EnableFeaturesRequest<I>::send_block_writes() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 在 owner_lock 独占期间登记阻写，等待期间不持有该锁。
  std::unique_lock locker{image_ctx.owner_lock};
  // 调度器在在途写归零后刷新，再异步报告结果。
  image_ctx.io_image_dispatcher->block_writes(create_context_callback<
    EnableFeaturesRequest<I>,
    &EnableFeaturesRequest<I>::handle_block_writes>(this));
}

// 按阻写结果决定能否开始特性检查。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_block_writes(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 失败时尚未置位，公共出口将跳过解除写阻塞。
  if (*result < 0) {
    lderr(cct) << "failed to block writes: " << cpp_strerror(*result) << dendl;
    return handle_finish(*result);
  }
  // 成功后记录本请求应在退出时恢复写入。
  m_writes_blocked = true;

  // 阻写期间检查新日志是否需要参与池级复制。
  send_get_mirror_mode();
  return nullptr;
}

// 只为涉及日志的请求读取池复制配置。
template <typename I>
void EnableFeaturesRequest<I>::send_get_mirror_mode() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 未请求日志时构造同一个完成入口，省去远程读取。
  if ((m_features & RBD_FEATURE_JOURNALING) == 0) {
    Context *ctx = create_context_callback<
      EnableFeaturesRequest<I>,
      &EnableFeaturesRequest<I>::handle_get_mirror_mode>(this);
    // 用记录缺失模拟没有池配置，回调会将其归为成功。
    ctx->complete(-ENOENT);
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 向复制元数据对象请求池模式。
  cls_client::mirror_mode_get_start(&op);

  using klass = EnableFeaturesRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_get_mirror_mode>(this);
  // 清空接收缓冲区，异步结果随请求保留到回调。
  m_out_bl.clear();
  int r = image_ctx.md_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  // 零只表示读请求提交成功，完成句柄的本地引用可释放。
  ceph_assert(r == 0);
  comp->release();
}

// 解析复制策略并在同一临界区计算特性增量及其依赖。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_get_mirror_mode(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 配置缺失时保持复制禁用的默认值。
  cls::rbd::MirrorMode mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
  // 只有实际读取成功才解码返回内容。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::mirror_mode_get_finish(&it, &mirror_mode);
  // 将跳过查询和对象不存在统一视为无池级复制要求。
  } else if (*result == -ENOENT) {
    *result = 0;
  }

  // 其余读取错误及解码错误均在创建资源前退出。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve pool mirror mode: "
               << cpp_strerror(*result) << dendl;
    return handle_finish(*result);
  }

  // 只有整池复制模式需要自动启用当前镜像的复制。
  m_enable_mirroring = (mirror_mode == cls::rbd::MIRROR_MODE_POOL);

  // 将创建决定带出临界区，避免持锁启动日志子请求。
  bool create_journal = false;
  do {
    // 独占 owner_lock 检查锁组件并登记对端限制。
    std::unique_lock locker{image_ctx.owner_lock};

    // avoid accepting new requests from peers while we manipulate
    // the image features
    // 日志重放期间跳过对端阻塞，无锁组件也无需登记。
    if (image_ctx.exclusive_lock != nullptr &&
	(image_ctx.journal == nullptr ||
	 !image_ctx.journal->is_journal_replaying())) {
      // 增加对端请求阻塞计数，锁策略仍可放行特定请求。
      image_ctx.exclusive_lock->block_requests(0);
      m_requests_blocked = true;
    }

    // 以此刻的镜像特性过滤已开启项。
    m_features &= ~image_ctx.features;

    // interlock object-map and fast-diff together
    // 映射与快速差异联动，任一新增都会把另一项纳入更新。
    if (((m_features & RBD_FEATURE_OBJECT_MAP) != 0) ||
        ((m_features & RBD_FEATURE_FAST_DIFF) != 0)) {
      m_features |= (RBD_FEATURE_OBJECT_MAP | RBD_FEATURE_FAST_DIFF);
    }

    // 用最终集合判断依赖，先以本次增量限定写入范围。
    m_new_features = image_ctx.features | m_features;
    m_features_mask = m_features;

    // 对象映射的写入需要独占锁保护。
    if ((m_features & RBD_FEATURE_OBJECT_MAP) != 0) {
      // 允许同批开启独占锁，只拒绝最终集合仍缺锁的情况。
      if ((m_new_features & RBD_FEATURE_EXCLUSIVE_LOCK) == 0) {
	lderr(cct) << "cannot enable object-map. exclusive-lock must be "
                      "enabled before enabling object-map." << dendl;
	*result = -EINVAL;
	break;
      }
      // 初始映射未扫描真实对象，先要求读者将其视为无效。
      m_enable_flags |= RBD_FLAG_OBJECT_MAP_INVALID;
      // 同步写入锁和快速差异位，使依赖包含在更新范围内。
      m_features_mask |= (RBD_FEATURE_EXCLUSIVE_LOCK | RBD_FEATURE_FAST_DIFF);
    }
    // 快速差异也需独立的无效位，不能将空映射当作无变化。
    if ((m_features & RBD_FEATURE_FAST_DIFF) != 0) {
      m_enable_flags |= RBD_FLAG_FAST_DIFF_INVALID;
      // 将独占锁和映射一并纳入快速差异的更新掩码。
      m_features_mask |= (RBD_FEATURE_EXCLUSIVE_LOCK | RBD_FEATURE_OBJECT_MAP);
    }

    // 仅新增日志时才准备创建日志对象。
    if ((m_features & RBD_FEATURE_JOURNALING) != 0) {
      // 最终特性缺少独占锁时拒绝创建日志。
      if ((m_new_features & RBD_FEATURE_EXCLUSIVE_LOCK) == 0) {
	lderr(cct) << "cannot enable journaling. exclusive-lock must be "
                      "enabled before enabling journaling." << dendl;
	*result = -EINVAL;
	break;
      }
      // 将日志依赖的锁位一并写入，并记下锁外创建任务。
      m_features_mask |= RBD_FEATURE_EXCLUSIVE_LOCK;
      create_journal = true;
    }
  } while (false);

  // 离开临界区后再清理，避免重复独占 owner_lock。
  if (*result < 0) {
    return handle_finish(*result);
  }
  // 先创建日志资源，成功回调再推进事件阶段。
  if (create_journal) {
    send_create_journal();
    return nullptr;
  }
  // 不涉及新日志时直接检查现有日志状态。
  send_append_op_event();
  return nullptr;
}

// 按镜像配置初始化日志布局及首个标签。
template <typename I>
void EnableFeaturesRequest<I>::send_create_journal() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 初始标签使用本地复制标识。
  journal::TagData tag_data(librbd::Journal<>::LOCAL_MIRROR_UUID);
  Context *ctx = create_context_callback<
    EnableFeaturesRequest<I>,
    &EnableFeaturesRequest<I>::handle_create_journal>(this);

  typename journal::TypeTraits<I>::ContextWQ* context_wq;
  // 为日志创建请求取得专用工作队列。
  Journal<I>::get_work_queue(cct, &context_wq);

  // 以镜像标识定位日志，按配置传入对象大小阶数、条带宽度和池名。
  journal::CreateRequest<I> *req = journal::CreateRequest<I>::create(
    image_ctx.md_ctx, image_ctx.id,
    image_ctx.config.template get_val<uint64_t>("rbd_journal_order"),
    image_ctx.config.template get_val<uint64_t>("rbd_journal_splay_width"),
    image_ctx.config.template get_val<std::string>("rbd_journal_pool"),
    cls::journal::Tag::TAG_CLASS_NEW, tag_data,
    librbd::Journal<>::IMAGE_CLIENT_ID, context_wq, ctx);

  // 创建结果由子请求回报，此处尚未发布日志特性。
  req->send();
}

// 检查新日志是否可供后续特性变更使用。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_create_journal(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 创建失败时停止，不写头对象的特性位。
  if (*result < 0) {
    lderr(cct) << "failed to create journal: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 创建持久日志后仍按当前上下文决定是否追加事件。
  send_append_op_event();
  return nullptr;
}

// 协调现有日志的追加或重放时序。
template <typename I>
void EnableFeaturesRequest<I>::send_append_op_event() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 基类返回真时等待异步回调，否则直接更新无效标志。
  if (!this->template append_op_event<
      EnableFeaturesRequest<I>,
      &EnableFeaturesRequest<I>::handle_append_op_event>(this)) {
    send_update_flags();
  }

  ldout(cct, 20) << this << " " << __func__ << dendl;
}

// 接收日志事件安全通知或重放就绪通知。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_append_op_event(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 事件失败时不再设置标志或发布特性。
  if (*result < 0) {
    lderr(cct) << "failed to commit journal entry: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 日志阶段通过后先保护尚未重建的映射。
  send_update_flags();
  return nullptr;
}

// 让各版本在新特性可见前就带有无效标记。
template <typename I>
void EnableFeaturesRequest<I>::send_update_flags() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 没有映射相关标志时可以直接写特性。
  if (m_enable_flags == 0) {
    send_set_features();
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << ": enable_flags="
		 << m_enable_flags << dendl;

  Context *ctx = create_context_callback<
    EnableFeaturesRequest<I>,
    &EnableFeaturesRequest<I>::handle_update_flags>(this);

  // 值和掩码相同，只置位选中的 HEAD 和快照标志。
  image::SetFlagsRequest<I> *req =
    image::SetFlagsRequest<I>::create(&image_ctx, m_enable_flags,
                                      m_enable_flags, ctx);
  // 等待子请求汇总所有版本的写入结果。
  req->send();
}

// 确认无效标志已设置后才允许公布映射特性。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_update_flags(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 设置失败时不继续写特性，已完成的步骤未在这里撤销。
  if (*result < 0) {
    lderr(cct) << "failed to update image flags: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 以此前校验过的目标集合修改镜像头。
  send_set_features();
  return nullptr;
}

// 将新特性及其依赖作为一次带掩码的头对象操作提交。
template <typename I>
void EnableFeaturesRequest<I>::send_set_features() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": new_features="
		 << m_new_features << ", features_mask=" << m_features_mask
		 << dendl;

  librados::ObjectWriteOperation op;
  // 只替换掩码选中的位，保留无关特性。
  librbd::cls_client::set_features(&op, m_new_features, m_features_mask);

  using klass = EnableFeaturesRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_set_features>(this);
  // 异步写入元数据池，实际成功与否由完成回调判断。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, comp, &op);
  ceph_assert(r == 0);
  // 释放提交者持有的完成句柄引用。
  comp->release();
}

// 头对象更新是创建映射之前的独立步骤。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_set_features(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 头对象写入失败时跳过映射创建和复制启用。
  if (*result < 0) {
    lderr(cct) << "failed to update features: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 写入成功后检查是否还需分配映射对象。
  send_create_object_map();
  return nullptr;
}

// 根据上下文中的旧特性和本次增量识别首次开启。
template <typename I>
void EnableFeaturesRequest<I>::send_create_object_map() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 已有映射或本次未请求映射时直接检查复制策略。
  if (((image_ctx.features & RBD_FEATURE_OBJECT_MAP) != 0) ||
      ((m_features & RBD_FEATURE_OBJECT_MAP) == 0)) {
    send_enable_mirror_image();
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << dendl;

  Context *ctx = create_context_callback<
    EnableFeaturesRequest<I>,
    &EnableFeaturesRequest<I>::handle_create_object_map>(this);

  // 子请求先按最大版本校验布局，再按各版本大小扩缩映射，新增项标记为不存在。
  object_map::CreateRequest<I> *req =
    object_map::CreateRequest<I>::create(&image_ctx, ctx);
  // 创建过程不扫描实际数据，先前的无效位仍保留。
  req->send();
}

// 汇总映射创建结果，此时特性已经写入。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_create_object_map(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 创建失败会返回错误，本路径不撤销已发布的特性。
  if (*result < 0) {
    lderr(cct) << "failed to create object map: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 仅在所需映射创建完成后尝试自动复制。
  send_enable_mirror_image();
  return nullptr;
}

// 执行池级策略要求的日志复制启用动作。
template <typename I>
void EnableFeaturesRequest<I>::send_enable_mirror_image() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 没有自动启用要求时直接通知头对象变更。
  if (!m_enable_mirroring) {
    send_notify_update();
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << dendl;

  Context *ctx = create_context_callback<
    EnableFeaturesRequest<I>,
    &EnableFeaturesRequest<I>::handle_enable_mirror_image>(this);

  // 使用日志模式，不提供非主镜像全局标识，也不声明数据已同步。
  auto req = mirror::EnableRequest<I>::create(
    &image_ctx, cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, "", false, ctx);
  // 由复制子请求回报启用结果。
  req->send();
}

// 区分附带的复制操作与已经完成的特性修改。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_enable_mirror_image(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 复制失败只记录，不取代随后通知的结果。
  if (*result < 0) {
    lderr(cct) << "failed to enable mirroring: " << cpp_strerror(*result)
               << dendl;
    // not fatal
  }

  // 复制尝试结束后仍需告知观察者特性已变。
  send_notify_update();
  return nullptr;
}

// 在恢复本地写入前发送镜像变更通知。
template <typename I>
void EnableFeaturesRequest<I>::send_notify_update() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  Context *ctx = create_context_callback<
    EnableFeaturesRequest<I>,
    &EnableFeaturesRequest<I>::handle_notify_update>(this);

  // 先标记本地状态有更新，再经观察者通知对端，完成回调负责清理。
  image_ctx.notify_update(ctx);
}

// 保留通知返回值，即使失败也要撤销本地限制。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_notify_update(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 此路径没有额外申请独占锁，无需另行还锁。
  return handle_finish(*result);
}

// 收回本请求登记的阻塞并让镜像状态队列继续。
template <typename I>
Context *EnableFeaturesRequest<I>::handle_finish(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;

  {
    // 独占 owner_lock，避免检查锁组件期间组件被替换。
    std::unique_lock locker{image_ctx.owner_lock};

    // 只撤销本次实际设置且组件仍存在的对端限制。
    if (image_ctx.exclusive_lock != nullptr && m_requests_blocked) {
      image_ctx.exclusive_lock->unblock_requests();
    }
    // 仅在阻写回调成功置位后才减少阻写计数。
    if (m_writes_blocked) {
      image_ctx.io_image_dispatcher->unblock_writes();
    }
  }
  // 释放本地锁后通知 ImageState 结束准备动作。
  image_ctx.state->handle_prepare_lock_complete();

  // 有待提交的日志事件时由基类延后完成，否则返回结束回调。
  return this->create_context_finisher(r);
}

} // namespace operation
} // namespace librbd

template class librbd::operation::EnableFeaturesRequest<librbd::ImageCtx>;
