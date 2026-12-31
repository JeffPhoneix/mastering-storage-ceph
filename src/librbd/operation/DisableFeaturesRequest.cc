// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/DisableFeaturesRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/image/SetFlagsRequest.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/journal/RemoveRequest.h"
#include "librbd/journal/TypeTraits.h"
#include "librbd/mirror/DisableRequest.h"
#include "librbd/object_map/RemoveRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::DisableFeaturesRequest: "

namespace librbd {
namespace operation {

using util::create_async_context_callback;
using util::create_context_callback;
using util::create_rados_callback;

// 保存关闭集合和强制选项，异步阶段共用同一个操作编号。
template <typename I>
DisableFeaturesRequest<I>::DisableFeaturesRequest(I &image_ctx,
                                                  Context *on_finish,
                                                  uint64_t journal_op_tid,
                                                  uint64_t features,
                                                  bool force)
  : Request<I>(image_ctx, on_finish, journal_op_tid), m_features(features),
    m_force(force) {
}

// 在调用方保护镜像所有权状态时启动关闭流程。
template <typename I>
void DisableFeaturesRequest<I>::send_op() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  // 此处只要求持有本地互斥锁，跨客户端所有权稍后复查。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  ldout(cct, 20) << this << " " << __func__ << ": features=" << m_features
		 << dendl;

  // 先与刷新、关闭等镜像状态动作排队。
  send_prepare_lock();
}

// 完成检查只报告错误，不从这里重新发起失败的阶段。
template <typename I>
bool DisableFeaturesRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << " r=" << r << dendl;

  // 负值保留给上层，日志仅补充错误信息。
  if (r < 0) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }
  // 返回真表示不再等待其他阶段。
  return true;
}

// 向 ImageState 登记准备动作，成功后由本请求负责结束该动作。
template <typename I>
void DisableFeaturesRequest<I>::send_prepare_lock() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 将就绪通知转投操作队列，避免沿调用栈再次独占 owner_lock。
  image_ctx.state->prepare_lock(create_async_context_callback(
    image_ctx, create_context_callback<
    DisableFeaturesRequest<I>,
    &DisableFeaturesRequest<I>::handle_prepare_lock>(this)));
}

// 根据状态队列是否接纳请求选择清理入口。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_prepare_lock(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 镜像已关闭等错误发生在阻写之前，无需撤销阻写。
  if (*result < 0) {
    lderr(cct) << "failed to lock image: " << cpp_strerror(*result) << dendl;
    return this->create_context_finisher(*result);
  }

  // 交给写调度器继续，返回空指针让当前适配器保留请求。
  send_block_writes();
  return nullptr;
}

// 让调度器先拦住新写，再等在途写完成并刷新。
template <typename I>
void DisableFeaturesRequest<I>::send_block_writes() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 独占本地所有权锁登记阻写，作用域结束即释放，不跨回调持有。
  std::unique_lock locker{image_ctx.owner_lock};
  // 即使刷新失败，调度器也已增加阻写计数。
  image_ctx.io_image_dispatcher->block_writes(create_context_callback<
    DisableFeaturesRequest<I>,
    &DisableFeaturesRequest<I>::handle_block_writes>(this));
}

// 写入暂停后再决定是否限制其他客户端的管理请求。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_block_writes(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 刷新出错也要走公共出口配对解除阻写。
  if (*result < 0) {
    lderr(cct) << "failed to block writes: " << cpp_strerror(*result) << dendl;
    return handle_finish(*result);
  }
  // 只在回调成功时记录写入已暂停。
  m_writes_blocked = true;

  {
    // 重新独占 owner_lock，避免检查和使用锁组件之间发生替换。
    std::unique_lock locker{image_ctx.owner_lock};
    // avoid accepting new requests from peers while we manipulate
    // the image features
    // 有锁组件且未在重放时才拦截对端，重放路径跳过这一步。
    if (image_ctx.exclusive_lock != nullptr &&
	(image_ctx.journal == nullptr ||
	 !image_ctx.journal->is_journal_replaying())) {
      // 增加阻塞计数并传入零错误码，锁策略仍可放行特定请求。
      image_ctx.exclusive_lock->block_requests(0);
      // 记下本次登记，避免收尾误解开其他请求的限制。
      m_requests_blocked = true;
    }
  }

  // 先离开上面的临界区，取锁阶段会重新获取 owner_lock。
  return send_acquire_exclusive_lock(result);
}

// 按当前所有权决定是发起异步取锁还是同步进入校验。
template <typename I>
Context *DisableFeaturesRequest<I>::send_acquire_exclusive_lock(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  {
    // 在同一临界区检查锁组件并提交申请。
    std::unique_lock locker{image_ctx.owner_lock};
    // if disabling features w/ exclusive lock supported, we need to
    // acquire the lock to temporarily block IO against the image
    // 已是所有者时沿用现有锁，不能把它算作本次新取的锁。
    if (image_ctx.exclusive_lock != nullptr &&
        !image_ctx.exclusive_lock->is_lock_owner()) {
      // 此处记录发起申请，实际成功与否由回调检查。
      m_acquired_lock = true;

      // 回调额外持有锁组件引用，使其存活到取锁结果返回。
      Context *ctx = create_context_callback<
        DisableFeaturesRequest<I>,
        &DisableFeaturesRequest<I>::handle_acquire_exclusive_lock>(
          this, image_ctx.exclusive_lock);
      // 提交后由取锁回调接管，当前栈不再推进。
      image_ctx.exclusive_lock->acquire_lock(ctx);
      return nullptr;
    }
  }

  // 没有锁组件或已持锁时仍须计算依赖和目标特性。
  return handle_acquire_exclusive_lock(result);
}

// 在异步边界后复核独占锁并推导头对象更新范围。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_acquire_exclusive_lock(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 共享持有 owner_lock 读取当前锁组件和所有权。
  image_ctx.owner_lock.lock_shared();
  // 取锁失败先解共享锁，公共出口会独占同一把锁。
  if (*result < 0) {
    lderr(cct) << "failed to lock image: " << cpp_strerror(*result) << dendl;
    image_ctx.owner_lock.unlock_shared();
    return handle_finish(*result);
  // 回调成功也可能没有所有权，此时不能继续拆除特性。
  } else if (image_ctx.exclusive_lock != nullptr &&
             !image_ctx.exclusive_lock->is_lock_owner()) {
    lderr(cct) << "failed to acquire exclusive lock" << dendl;
    // 观察者被列入阻止名单时返回 -EBLOCKLISTED，否则按只读返回 -EROFS。
    *result = image_ctx.exclusive_lock->get_unlocked_op_error();
    image_ctx.owner_lock.unlock_shared();
    return handle_finish(*result);
  }

  // 将依赖校验放在单次循环内，使失败也经过统一解锁点。
  do {
    // 去掉当前镜像已不具备的位，避免按过时的请求拆资源。
    m_features &= image_ctx.features;

    // interlock object-map and fast-diff together
    // 任一位命中都会关闭两项，单独请求关闭快速差异也会移除映射。
    if (((m_features & RBD_FEATURE_OBJECT_MAP) != 0) ||
        ((m_features & RBD_FEATURE_FAST_DIFF) != 0)) {
      m_features |= (RBD_FEATURE_OBJECT_MAP | RBD_FEATURE_FAST_DIFF);
    }

    // 目标值保留其他特性，掩码只指定本次允许写入的位。
    m_new_features = image_ctx.features & ~m_features;
    m_features_mask = m_features;

    // 只有撤销独占锁才需要检查仍然启用的依赖项。
    if ((m_features & RBD_FEATURE_EXCLUSIVE_LOCK) != 0) {
      // 以变更后的集合为准，允许在同一请求中同时关闭依赖。
      if ((m_new_features & RBD_FEATURE_OBJECT_MAP) != 0 ||
          (m_new_features & RBD_FEATURE_JOURNALING) != 0) {
        lderr(cct) << "cannot disable exclusive-lock. object-map "
                      "or journaling must be disabled before "
                      "disabling exclusive-lock." << dendl;
        // 留下对象映射或日志会失去独占写保护，拒绝本次组合。
        *result = -EINVAL;
        break;
      }
      // 把依赖位也纳入头对象写入范围，与独占锁一起清零。
      m_features_mask |= (RBD_FEATURE_OBJECT_MAP |
                          RBD_FEATURE_FAST_DIFF |
                          RBD_FEATURE_JOURNALING);
    }
    // 快速差异关闭后不再保留其无效标志。
    if ((m_features & RBD_FEATURE_FAST_DIFF) != 0) {
      m_disable_flags |= RBD_FLAG_FAST_DIFF_INVALID;
    }
    // 映射删除后还要清理各版本的映射无效标志。
    if ((m_features & RBD_FEATURE_OBJECT_MAP) != 0) {
      m_disable_flags |= RBD_FLAG_OBJECT_MAP_INVALID;
    }
  } while (false);
  // 释放读锁再进入需要独占锁的清理或后续异步阶段。
  image_ctx.owner_lock.unlock_shared();

  // 校验失败时还没有删除日志或对象映射。
  if (*result < 0) {
    return handle_finish(*result);
  }

  // 先确认复制是否依赖待删除的日志。
  send_get_mirror_mode();
  return nullptr;
}

// 仅在关闭日志时读取池复制模式。
template <typename I>
void DisableFeaturesRequest<I>::send_get_mirror_mode() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 保留日志时直接尝试记录特性变更事件。
  if ((m_features & RBD_FEATURE_JOURNALING) == 0) {
    send_append_op_event();
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 构造读取池级配置的类方法调用。
  cls_client::mirror_mode_get_start(&op);

  using klass = DisableFeaturesRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_get_mirror_mode>(this);
  // 将异步响应保存在请求内，供模式回调解码。
  m_out_bl.clear();
  int r = image_ctx.md_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  // 断言只检查提交结果，释放本地完成句柄不会取消回调。
  ceph_assert(r == 0);
  comp->release();
}

// 解析池配置并决定后续是否需要按镜像查询。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_get_mirror_mode(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 只有读取成功才从响应中提取模式。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::mirror_mode_get_finish(&it, &m_mirror_mode);
  }

  // 缺少配置沿用默认禁用模式，其他读取或解码错误终止修改。
  if (*result < 0 && *result != -ENOENT) {
    lderr(cct) << "failed to retrieve pool mirror mode: "
               << cpp_strerror(*result) << dendl;
    return handle_finish(*result);
  }

  ldout(cct, 20) << this << " " << __func__ << ": m_mirror_mode="
                 << m_mirror_mode << dendl;

  // 交由下一阶段依据池模式筛选查询。
  send_get_mirror_image();
  return nullptr;
}

// 在按镜像管理的池中核对复制方式。
template <typename I>
void DisableFeaturesRequest<I>::send_get_mirror_image() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 其余模式直接尝试停用复制，不读取单镜像配置。
  if (m_mirror_mode != cls::rbd::MIRROR_MODE_IMAGE) {
    send_disable_mirror_image();
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 以镜像标识查询共享复制对象中的对应条目。
  cls_client::mirror_image_get_start(&op, image_ctx.id);

  using klass = DisableFeaturesRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_get_mirror_image>(this);
  // 丢弃先前的池模式响应，避免按镜像记录格式误读。
  m_out_bl.clear();
  int r = image_ctx.md_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_out_bl);
  // 提交成功后放掉本地引用，条目内容由回调读取。
  ceph_assert(r == 0);
  comp->release();
}

// 判断能否在保留现有复制关系的情况下删除日志。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_get_mirror_image(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  cls::rbd::MirrorImage mirror_image;

  // 读取成功才覆盖默认构造的复制记录。
  if (*result == 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::mirror_image_get_finish(&it, &mirror_image);
  }

  // 条目缺失时沿用默认的日志模式和停用中状态，其他错误直接退出。
  if (*result < 0 && *result != -ENOENT) {
    lderr(cct) << "failed to retrieve pool mirror image: "
               << cpp_strerror(*result) << dendl;
    return handle_finish(*result);
  }

  // 按镜像开启的日志复制需要显式强制才能随日志关闭。
  if (mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_ENABLED &&
      mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_JOURNAL && !m_force) {
    lderr(cct) << "cannot disable journaling: journal-based mirroring "
               << "enabled and mirror pool mode set to image"
               << dendl;
    // 在拆除日志前向调用方报告依赖冲突。
    *result = -EINVAL;
    return handle_finish(*result);
  }

  // 非日志模式保留复制关系，直接关闭本地日志。
  if (mirror_image.mode != cls::rbd::MIRROR_IMAGE_MODE_JOURNAL) {
    send_close_journal();
  } else {
    // 日志模式先请求清理复制记录。
    send_disable_mirror_image();
  }
  return nullptr;
}

// 将强制策略和删除复制记录的要求一起交给复制子请求。
template <typename I>
void DisableFeaturesRequest<I>::send_disable_mirror_image() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  ldout(cct, 20) << this << " " << __func__ << dendl;

  Context *ctx = create_context_callback<
    DisableFeaturesRequest<I>,
    &DisableFeaturesRequest<I>::handle_disable_mirror_image>(this);

  // 第三个参数为真，要求停用后移除记录。
  mirror::DisableRequest<I> *req =
    mirror::DisableRequest<I>::create(&image_ctx, m_force, true, ctx);
  // 子请求回调决定何时可以继续关闭日志。
  req->send();
}

// 复制清理采用尽力而为的策略。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_disable_mirror_image(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 只记下失败，后续阶段不沿用该错误作为最终结果。
  if (*result < 0) {
    lderr(cct) << "failed to disable image mirroring: " << cpp_strerror(*result)
               << dendl;
    // not fatal
  }

  // 无论复制清理结果如何，都继续摘下本地日志。
  send_close_journal();
  return nullptr;
}

// 在关闭日志前先切断镜像上下文对它的访问。
template <typename I>
void DisableFeaturesRequest<I>::send_close_journal() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  {
    // 独占 owner_lock，使检查和移交共享日志指针连续完成。
    std::unique_lock locker{image_ctx.owner_lock};
    // 仅在本地打开了日志时等待关闭回调。
    if (image_ctx.journal != nullptr) {
      ldout(cct, 20) << this << " " << __func__ << dendl;

      // 将引用移入请求并把上下文中的指针置空。
      std::swap(m_journal, image_ctx.journal);
      Context *ctx = create_context_callback<
	DisableFeaturesRequest<I>,
	&DisableFeaturesRequest<I>::handle_close_journal>(this);

      // 等关闭回调释放该引用后再发起删除。
      m_journal->close(ctx);
      return;
    }
  }

  // 本地没有打开日志也可能存在持久对象。
  send_remove_journal();
}

// 回收已从镜像上下文摘下的日志。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_close_journal(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 关闭报错不阻止释放引用和删除持久日志。
  if (*result < 0) {
    lderr(cct) << "failed to close image journal: " << cpp_strerror(*result)
               << dendl;
  }

  // 此回调只对应已移交到请求的日志引用。
  ceph_assert(m_journal != nullptr);
  // 归还引用后清空指针，后续不再访问该日志实例。
  m_journal->put();
  m_journal = nullptr;

  // 持久对象由独立的删除请求处理。
  send_remove_journal();
  return nullptr;
}

// 通过日志工作队列删除指定镜像的日志。
template <typename I>
void DisableFeaturesRequest<I>::send_remove_journal() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  Context *ctx = create_context_callback<
    DisableFeaturesRequest<I>,
    &DisableFeaturesRequest<I>::handle_remove_journal>(this);

  typename journal::TypeTraits<I>::ContextWQ* context_wq;
  // 获取日志子系统使用的回调队列。
  Journal<I>::get_work_queue(cct, &context_wq);

  // 传入元数据池上下文、镜像标识和镜像日志客户端标识。
  journal::RemoveRequest<I> *req = journal::RemoveRequest<I>::create(
    image_ctx.md_ctx, image_ctx.id, librbd::Journal<>::IMAGE_CLIENT_ID,
    context_wq, ctx);

  // 异步等待日志删除完成，不能凭提交结果修改特性。
  req->send();
}

// 持久日志删除失败时停止后续操作。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_remove_journal(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 此处直接清理阻塞，不重新安装已摘下的日志。
  if (*result < 0) {
    lderr(cct) << "failed to remove image journal: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 复用通用事件入口，由当前日志状态决定是否等待。
  send_append_op_event();
  return nullptr;
}

// 在变更对象映射前协调日志追加或重放进度。
template <typename I>
void DisableFeaturesRequest<I>::send_append_op_event() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 返回真时由日志回调继续，返回假时没有待等的事件。
  if (!this->template append_op_event<
      DisableFeaturesRequest<I>,
      &DisableFeaturesRequest<I>::handle_append_op_event>(this)) {
    // 没有可用日志也需要执行后续映射清理。
    send_remove_object_map();
  }

  ldout(cct, 20) << this << " " << __func__ << dendl;
}

// 接收事件安全通知或重放就绪通知。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_append_op_event(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 日志阶段失败时保留现有映射和头对象特性。
  if (*result < 0) {
    lderr(cct) << "failed to commit journal entry: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 事件阶段通过后才能开始移除映射。
  send_remove_object_map();
  return nullptr;
}

// 根据联动后的特性集合决定是否删除映射对象。
template <typename I>
void DisableFeaturesRequest<I>::send_remove_object_map() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 保留对象映射时直接修改镜像头。
  if ((m_features & RBD_FEATURE_OBJECT_MAP) == 0) {
    send_set_features();
    return;
  }

  Context *ctx = create_context_callback<
    DisableFeaturesRequest<I>,
    &DisableFeaturesRequest<I>::handle_remove_object_map>(this);

  // 子请求枚举 HEAD 和各快照，删除它们各自的映射对象。
  object_map::RemoveRequest<I> *req =
    object_map::RemoveRequest<I>::create(&image_ctx, ctx);
  // 子请求等所有删除回调归还计数，再向这里报告非缺失类错误。
  req->send();
}

// 映射清理允许重复执行时遇到对象缺失。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_remove_object_map(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 映射已不存在也达到删除目的，其他错误阻止写头。
  if (*result < 0 && *result != -ENOENT) {
    lderr(cct) << "failed to remove object map: " << cpp_strerror(*result) << dendl;
    return handle_finish(*result);
  }

  // 映射清理完成后再发布关闭后的特性集合。
  send_set_features();
  return nullptr;
}

// 向镜像头提交带掩码的特性更新。
template <typename I>
void DisableFeaturesRequest<I>::send_set_features() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": new_features="
		 << m_new_features << ", features_mask=" << m_features_mask
		 << dendl;

  librados::ObjectWriteOperation op;
  // 以掩码限定修改范围，保留其他位在服务端的值。
  librbd::cls_client::set_features(&op, m_new_features, m_features_mask);

  using klass = DisableFeaturesRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_set_features>(this);
  // 通过元数据上下文异步写头，完成状态交给回调。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, comp, &op);
  ceph_assert(r == 0);
  // 释放提交方引用，不能据此认定头对象已经更新。
  comp->release();
}

// 检查特性更新结果并处理旧版服务端的掩码限制。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_set_features(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 仅在参数错误且掩码包含日志位时尝试缩小范围。
  if (*result == -EINVAL && (m_features_mask & RBD_FEATURE_JOURNALING) != 0) {
    // NOTE: infernalis OSDs will not accept a mask with new features, so
    // re-attempt with a reduced mask.
    ldout(cct, 5) << this << " " << __func__
                  << ": re-attempt with a reduced mask" << dendl;
    // 移除日志位后再次提交，同一条件不会在新掩码上再次命中。
    m_features_mask &= ~RBD_FEATURE_JOURNALING;
    send_set_features();
  }

  // 上方重发后没有提前返回，本次回调仍会按原负值进入清理。
  if (*result < 0) {
    lderr(cct) << "failed to update features: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 头对象写成功才清除不再适用的无效标志。
  send_update_flags();
  return nullptr;
}

// 只清理由本次关闭操作选中的标志位。
template <typename I>
void DisableFeaturesRequest<I>::send_update_flags() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 未关闭映射相关功能时无需额外写各版本标志。
  if (m_disable_flags == 0) {
    send_notify_update();
    return;
  }

  ldout(cct, 20) << this << " " << __func__ << ": disable_flags="
		 << m_disable_flags << dendl;

  Context *ctx = create_context_callback<
    DisableFeaturesRequest<I>,
    &DisableFeaturesRequest<I>::handle_update_flags>(this);

  // 目标值为零，以掩码清除 HEAD 和所有快照的对应位。
  image::SetFlagsRequest<I> *req =
    image::SetFlagsRequest<I>::create(&image_ctx, 0, m_disable_flags, ctx);
  // 由子请求汇总各版本写入的结果。
  req->send();
}

// 检查各版本标志是否清理成功。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_update_flags(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 此时特性已写入，清理失败不会回滚先前的头对象更新。
  if (*result < 0) {
    lderr(cct) << "failed to update image flags: " << cpp_strerror(*result)
               << dendl;
    return handle_finish(*result);
  }

  // 成功后通知其他客户端重新获知镜像状态。
  send_notify_update();
  return nullptr;
}

// 发起镜像更新通知，等待通知回调再决定是否还锁。
template <typename I>
void DisableFeaturesRequest<I>::send_notify_update() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  Context *ctx = create_context_callback<
    DisableFeaturesRequest<I>,
    &DisableFeaturesRequest<I>::handle_notify_update>(this);

  // 先标记本地镜像状态有更新，再由观察者发送头对象通知，期间维持阻写。
  image_ctx.notify_update(ctx);
}

// 根据锁的来源选择通知后的收尾路径。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_notify_update(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 无锁组件或沿用已有锁时，直接以通知结果结束。
  if (image_ctx.exclusive_lock == nullptr || !m_acquired_lock) {
    return handle_finish(*result);
  }

  // 需要还锁时无论通知是否成功都进入释放阶段。
  send_release_exclusive_lock();
  return nullptr;
}

// 将临时取得的独占锁交还给锁管理器。
template <typename I>
void DisableFeaturesRequest<I>::send_release_exclusive_lock() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 回调持有锁组件引用，覆盖异步释放期间。
  Context *ctx = create_context_callback<
    DisableFeaturesRequest<I>,
    &DisableFeaturesRequest<I>::handle_release_exclusive_lock>(
      this, image_ctx.exclusive_lock);

  // 等释放结果返回再撤销本地阻塞。
  image_ctx.exclusive_lock->release_lock(ctx);
}

// 释放路径使用释放回调的结果，未另存前一次通知结果。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_release_exclusive_lock(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << *result << dendl;

  // 即使释放失败也要恢复本地请求调度。
  return handle_finish(*result);
}

// 汇合准备成功后的退出路径，此处本身不发起独占锁释放。
template <typename I>
Context *DisableFeaturesRequest<I>::handle_finish(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << ": r=" << r << dendl;

  {
    // 独占 owner_lock 检查锁组件并撤销请求限制。
    std::unique_lock locker{image_ctx.owner_lock};
    // 只有本请求曾拦截对端且组件仍存在时才配对解阻。
    if (image_ctx.exclusive_lock != nullptr && m_requests_blocked) {
      image_ctx.exclusive_lock->unblock_requests();
    }

    // 阻写登记早于刷新回调，因此这里连刷新失败也解除一次阻写。
    image_ctx.io_image_dispatcher->unblock_writes();
  }
  // 离开本地锁后结束准备动作，使状态队列可继续执行。
  image_ctx.state->handle_prepare_lock_complete();

  // 基类按需提交日志结束事件，否则返回最终完成上下文。
  return this->create_context_finisher(r);
}

} // namespace operation
} // namespace librbd

template class librbd::operation::DisableFeaturesRequest<librbd::ImageCtx>;
