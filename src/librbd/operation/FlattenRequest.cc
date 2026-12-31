// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/FlattenRequest.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/crypto/CryptoInterface.h"
#include "librbd/crypto/EncryptionFormat.h"
#include "librbd/image/DetachChildRequest.h"
#include "librbd/image/DetachParentRequest.h"
#include "librbd/Types.h"
#include "librbd/io/ObjectRequest.h"
#include "librbd/io/Utils.h"
#include "common/dout.h"
#include "common/errno.h"
#include "osdc/Striper.h"
#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::operation::FlattenRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace operation {

using util::create_context_callback;
using util::create_rados_callback;

// 每个调度槽负责一个数据对象，利用写路径按需复制父数据。
template <typename I>
class C_FlattenObject : public C_AsyncObjectThrottle<I> {
public:
  // 绑定调度器分配的对象号，并按值保留数据池访问上下文。
  C_FlattenObject(AsyncObjectThrottle<I> &throttle, I *image_ctx,
                  IOContext io_context, uint64_t object_no)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx), m_io_context(io_context),
      m_object_no(object_no) {
  }

  // 用返回值区分同步跳过、异步在途和失败。
  int send() override {
    I &image_ctx = this->m_image_ctx;
    // 调度器持有本地所有权锁，允许检查当前锁组件。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
    CephContext *cct = image_ctx.cct;

    // 批次之间可能失去独占锁，停止派发并让上层重新调度。
    if (image_ctx.exclusive_lock != nullptr &&
        !image_ctx.exclusive_lock->is_lock_owner()) {
      ldout(cct, 1) << "lost exclusive lock during flatten" << dendl;
      return -ERESTART;
    }

    // 用零长度写触发复制，只有仍有父范围时才发出请求。
    if (!io::util::trigger_copyup(
            &image_ctx, m_object_no, m_io_context, this)) {
      // stop early if the parent went away - it just means
      // another flatten finished first or the image was resized
      // 正值让调度器立即跳过该对象，不会再有完成回调。
      return 1;
    }

    // 零表示已交给写路径，完成时由当前上下文归还槽位。
    return 0;
  }

private:
  // 数据池的访问上下文，供对象写请求使用。
  IOContext m_io_context;
  // 当前槽位对应的原始对象号，包含加密头偏移。
  uint64_t m_object_no;
};

// 各阶段主动调用完成入口，此处不再切换阶段。
template <typename I>
bool FlattenRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;
  // 记录终态错误并保留原返回值。
  if (r < 0) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }
  return true;
}

// 先复制数据，避免解除父关系后无法读取尚未复制的范围。
template <typename I>
void FlattenRequest<I>::send_op() {
  flatten_objects();
}

// 按对象号半开区间并发触发复制。
template <typename I>
void FlattenRequest<I>::flatten_objects() {
  I &image_ctx = this->m_image_ctx;
  // 初始派发需要在调用方持有 owner_lock 时进行。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  // 所有已派发对象收尾后只向本请求汇报一次。
  auto ctx = create_context_callback<
    FlattenRequest<I>,
    &FlattenRequest<I>::handle_flatten_objects>(this);
  // 工厂为每个对象绑定数据上下文和调度器提供的编号。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_FlattenObject<I> >(),
      boost::lambda::_1, &image_ctx, image_ctx.get_data_io_context(),
      boost::lambda::_2));
  // 结束编号为起点加对象数，加密头不在本轮范围内。
  AsyncObjectThrottle<I> *throttle = new AsyncObjectThrottle<I>(
      this, image_ctx, context_factory, ctx, &m_prog_ctx, m_start_object_no,
      m_start_object_no + m_overlap_objects);
  // 以并发管理操作数限制在途请求，进度交给调用方。
  throttle->start_ops(
    image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// 汇总对象阶段结果，失败时不拆除父关系。
template <typename I>
void FlattenRequest<I>::handle_flatten_objects(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 需要重启时直接把信号传回上层，不在原批次内重新取锁。
  if (r == -ERESTART) {
    ldout(cct, 5) << "flatten operation interrupted" << dendl;
    this->complete(r);
    return;
  // 其他错误也终止流程，已完成的复制不会被撤销。
  } else if (r < 0) {
    lderr(cct) << "flatten encountered an error: " << cpp_strerror(r) << dendl;
    this->complete(r);
    return;
  }

  // 数据范围处理完成才轮到加密头。
  crypto_flatten();
}


// 由加密格式决定如何消除头部对父镜像的依赖。
template <typename I>
void FlattenRequest<I>::crypto_flatten() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 取出镜像当前配置的格式实例。
  auto encryption_format = image_ctx.encryption_format.get();
  // 未配置加密格式时直接检查父端登记。
  if (encryption_format == nullptr) {
    detach_child();
    return;
  }

  ldout(cct, 5) << dendl;

  auto ctx = create_context_callback<
          FlattenRequest<I>,
          &FlattenRequest<I>::handle_crypto_flatten>(this);
  // 等待格式专用操作完成，期间保留父引用。
  encryption_format->flatten(&image_ctx, ctx);
}

// 以加密头处理成功作为解绑前提。
template <typename I>
void FlattenRequest<I>::handle_crypto_flatten(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 失败直接结束，避免提前移除父端记录。
  if (r < 0) {
    lderr(cct) << "error flattening crypto: " << cpp_strerror(r) << dendl;
    this->complete(r);
    return;
  }

  // 此时数据和加密头阶段均已通过。
  detach_child();
}

// 先判断快照是否仍需要父端保留子镜像登记。
template <typename I>
void FlattenRequest<I>::detach_child() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // should have been canceled prior to releasing lock
  // 先读锁定所有权状态，确认有锁组件时本端仍是所有者。
  image_ctx.owner_lock.lock_shared();
  ceph_assert(image_ctx.exclusive_lock == nullptr ||
              image_ctx.exclusive_lock->is_lock_owner());

  // if there are no snaps, remove from the children object as well
  // (if snapshots remain, they have their own parent info, and the child
  // will be removed when the last snap goes away)
  // 再共享持有 image_lock，一起查看深度扁平化特性和快照列表。
  image_ctx.image_lock.lock_shared();
  // 未启用深度扁平化且仍有快照时，快照可能继续依赖父镜像。
  if ((image_ctx.features & RBD_FEATURE_DEEP_FLATTEN) == 0 &&
      !image_ctx.snaps.empty()) {
    // 逆序释放两把锁，下一阶段会重新加锁检查父指针。
    image_ctx.image_lock.unlock_shared();
    image_ctx.owner_lock.unlock_shared();
    // 只处理子端父引用，跳过父端子登记删除。
    detach_parent();
    return;
  }
  // 快照检查结束，保留所有权读锁直到子请求发出。
  image_ctx.image_lock.unlock_shared();

  ldout(cct, 5) << dendl;
  auto ctx = create_context_callback<
    FlattenRequest<I>,
    &FlattenRequest<I>::handle_detach_child>(this);
  // 由子请求按克隆格式撤销父端的子镜像登记。
  auto req = image::DetachChildRequest<I>::create(image_ctx, ctx);
  req->send();
  // 发出后释放本地读锁，异步等待不占用它。
  image_ctx.owner_lock.unlock_shared();
}

// 处理父端登记删除结果。
template <typename I>
void FlattenRequest<I>::handle_detach_child(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 登记已不存在可以继续，其他失败保留子端父引用。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "detach encountered an error: " << cpp_strerror(r) << dendl;
    this->complete(r);
    return;
  }

  // 父端不再需要本次登记，转到子端清理。
  detach_parent();
}

// 在发出头对象修改之前重新检查父镜像是否仍存在。
template <typename I>
void FlattenRequest<I>::detach_parent() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // should have been canceled prior to releasing lock
  // 重新获取所有权读锁，断言当前仍具备修改资格。
  image_ctx.owner_lock.lock_shared();
  ceph_assert(image_ctx.exclusive_lock == nullptr ||
              image_ctx.exclusive_lock->is_lock_owner());

  // stop early if the parent went away - it just means
  // another flatten finished first, so this one is useless.
  // 在镜像读锁内检查父指针，避免与父关系更新交错。
  image_ctx.image_lock.lock_shared();
  // 若其他路径已解除父关系，释放两锁后按成功完成。
  if (!image_ctx.parent) {
    ldout(cct, 5) << "image already flattened" << dendl;
    image_ctx.image_lock.unlock_shared();
    image_ctx.owner_lock.unlock_shared();
    this->complete(0);
    return;
  }
  // 不跨子请求持有保护父指针的镜像锁。
  image_ctx.image_lock.unlock_shared();

  // remove parent from this (base) image
  auto ctx = create_context_callback<
    FlattenRequest<I>,
    &FlattenRequest<I>::handle_detach_parent>(this);
  // 子请求先尝试新接口，遇到 -EOPNOTSUPP 改用旧接口，父引用已不存在也算成功。
  auto req = image::DetachParentRequest<I>::create(image_ctx, ctx);
  req->send();
  // 仅保护到请求发出，完成回调另行执行。
  image_ctx.owner_lock.unlock_shared();
}

// 将最后一步解绑结果交给基类完成机制。
template <typename I>
void FlattenRequest<I>::handle_detach_parent(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 父引用清理失败时此处不重新建立先前的子登记。
  if (r < 0) {
    lderr(cct) << "remove parent encountered an error: " << cpp_strerror(r)
               << dendl;
  }

  // 传回最终状态，由外层通知包装器接收。
  this->complete(r);
}

} // namespace operation
} // namespace librbd

template class librbd::operation::FlattenRequest<librbd::ImageCtx>;
