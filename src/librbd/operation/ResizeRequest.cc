// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/ResizeRequest.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/operation/TrimRequest.h"
#include "common/dout.h"
#include "common/errno.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::operation::ResizeRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace operation {

using util::create_async_context_callback;
using util::create_context_callback;
using util::create_rados_callback;

// 创建请求时只固定目标和选项，原容量要等前序请求完成后读取。
template <typename I>
ResizeRequest<I>::ResizeRequest(I &image_ctx, Context *on_finish,
                                uint64_t new_size, bool allow_shrink, ProgressContext &prog_ctx,
                                uint64_t journal_op_tid, bool disable_journal)
  : Request<I>(image_ctx, on_finish, journal_op_tid),
    m_original_size(0), m_new_size(new_size), m_allow_shrink(allow_shrink),
    m_prog_ctx(prog_ctx), m_new_parent_overlap(0), m_disable_journal(disable_journal),
    m_xlist_item(this)
{
}

// 当前请求销毁时移出队列并接力启动下一次调容。
template <typename I>
ResizeRequest<I>::~ResizeRequest() {
  I &image_ctx = this->m_image_ctx;
  ResizeRequest *next_req = NULL;
  {
    // 持镜像写锁摘除当前节点，使大小查询和入队操作看到同一个队首。
    std::unique_lock image_locker{image_ctx.image_lock};
    ceph_assert(m_xlist_item.remove_myself());
    // 队列非空时只选取最早等待的请求。
    if (!image_ctx.resize_reqs.empty()) {
      next_req = image_ctx.resize_reqs.front();
    }
  }

  // 先释放镜像锁，下一项进入发送路径时还会再取写锁。
  if (next_req != NULL) {
    // 恢复发送入口要求的所有权读锁。
    std::shared_lock owner_locker{image_ctx.owner_lock};
    next_req->send();
  }
}

// 以镜像调容队列串行化从读取旧大小到发布新大小的全过程。
template <typename I>
void ResizeRequest<I>::send() {
  I &image_ctx = this->m_image_ctx;
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  {
    // 把入队、判断队首和读取原容量放在同一临界区。
    std::unique_lock image_locker{image_ctx.image_lock};
    // 被前一项唤醒时节点已在队中，不能重复入队。
    if (!m_xlist_item.is_on_list()) {
      image_ctx.resize_reqs.push_back(&m_xlist_item);
      // 非队首只保留排队状态，由前一项析构时唤醒。
      if (image_ctx.resize_reqs.front() != this) {
        return;
      }
    }

    // 以此前调容已发布的大小为准，避免使用过期的增减方向。
    ceph_assert(image_ctx.resize_reqs.front() == this);
    m_original_size = image_ctx.size;
    // 用同一时刻的父镜像信息计算可保留范围。
    compute_parent_overlap();
  }

  // 离开镜像写锁后复用基类入口，由本请求自行安排日志。
  Request<I>::send();
}

// 在实际取得执行机会时复查排队期间是否已取消。
template <typename I>
void ResizeRequest<I>::send_op() {
  [[maybe_unused]] I &image_ctx = this->m_image_ctx;
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  // 取消时尚未阻写，通过工作队列返回可重启错误。
  if (this->is_canceled()) {
    this->async_complete(-ERESTART);
  } else {
    // 先排空已有写入再选择容量切换路径。
    send_pre_block_writes();
  }
}

// 向镜像分发层登记第一次阻写并等待刷新结果。
template <typename I>
void ResizeRequest<I>::send_pre_block_writes() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 阻写计数在等待前已增加，失败回调也必须配对解除。
  image_ctx.io_image_dispatcher->block_writes(create_context_callback<
    ResizeRequest<I>, &ResizeRequest<I>::handle_pre_block_writes>(this));
}

// 根据第一次阻写结果决定能否进入日志阶段。
template <typename I>
Context *ResizeRequest<I>::handle_pre_block_writes(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // 排空失败时不改变大小，先撤销本次阻写再报告错误。
  if (*result < 0) {
    lderr(cct) << "failed to block writes: " << cpp_strerror(*result) << dendl;
    image_ctx.io_image_dispatcher->unblock_writes();
    return this->create_context_finisher(*result);
  }

  // 保持阻写直到明确日志顺序和可见边界。
  return send_append_op_event();
}

// 用队首实际容量校验缩容许可并协调操作日志。
template <typename I>
Context *ResizeRequest<I>::send_append_op_event() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 调用者禁止缩容时，在记录事件和删除数据之前拒绝请求。
  if (m_new_size < m_original_size && !m_allow_shrink) {
    ldout(cct, 1) << "shrinking the image is not permitted" << dendl;
    // 此处尚未改变镜像，解除阻写并异步返回参数错误。
    image_ctx.io_image_dispatcher->unblock_writes();
    this->async_complete(-EINVAL);
    return nullptr;
  }

  // 禁用日志或没有安排日志回调时，由当前调用直接分流。
  if (m_disable_journal || !this->template append_op_event<
        ResizeRequest<I>, &ResizeRequest<I>::handle_append_op_event>(this)) {
    return send_grow_object_map();
  }

  ldout(cct, 5) << dendl;
  // 日志回调已接管后续处理，空返回值让适配器暂不销毁请求。
  return nullptr;
}

// 在日志允许继续后才公开缩容边界或扩展映射。
template <typename I>
Context *ResizeRequest<I>::handle_append_op_event(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // 日志失败时仍持有第一次阻写，解除后交给统一收尾。
  if (*result < 0) {
    lderr(cct) << "failed to commit journal entry: " << cpp_strerror(*result)
               << dendl;
    image_ctx.io_image_dispatcher->unblock_writes();
    return this->create_context_finisher(*result);
  }

  // 日志已就绪，接下来才区分等长、缩容和扩容。
  return send_grow_object_map();
}

// 在缓存清理后把新旧边界之间的数据交给裁剪子请求。
template <typename I>
void ResizeRequest<I>::send_trim_image() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 持所有权读锁启动子请求，裁剪期间允许新边界内的写入。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  // 传递原始字节范围和上层进度对象，完成后返回本状态机。
  TrimRequest<I> *req = TrimRequest<I>::create(
    image_ctx, create_context_callback<
      ResizeRequest<I>, &ResizeRequest<I>::handle_trim_image>(this),
    m_original_size, m_new_size, m_prog_ctx);
  // 由子请求处理尾部对象和跨越新容量边界的对象，完成后再阻写。
  req->send();
}

// 裁剪结束后决定是否可以进入头部更新阶段。
template <typename I>
Context *ResizeRequest<I>::handle_trim_image(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // 子请求取消时保留重启信号，此时第一次阻写已经解除。
  if (*result == -ERESTART) {
    ldout(cct, 5) << "resize operation interrupted" << dendl;
    return this->create_context_finisher(*result);
  // 其他错误也终止缩容，这里不会恢复已裁剪的数据。
  } else if (*result < 0) {
    lderr(cct) << "failed to trim image: " << cpp_strerror(*result) << dendl;
    return this->create_context_finisher(*result);
  }

  // 重新阻写以隔开裁剪期间的写入和头部大小变更。
  send_post_block_writes();
  return nullptr;
}

// 在删除尾部对象前通过镜像分发层刷新旧写入。
template <typename I>
void ResizeRequest<I>::send_flush_cache() {
  I &image_ctx = this->m_image_ctx;

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 在所有权读锁下建立并发送内部刷新请求。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  auto ctx = create_context_callback<
    ResizeRequest<I>, &ResizeRequest<I>::handle_flush_cache>(this);
  // 将刷新完成状态接回调容状态机。
  auto aio_comp = io::AioCompletion::create_and_start(
    ctx, util::get_image_ctx(&image_ctx), io::AIO_TYPE_FLUSH);
  // 从内部起始层发出刷新，标明来源为镜像内部操作。
  auto req = io::ImageDispatchSpec::create_flush(
    image_ctx, io::IMAGE_DISPATCH_LAYER_INTERNAL_START, aio_comp,
    io::FLUSH_SOURCE_INTERNAL, {});
  req->send();
}

// 刷新完成后才允许使缓存失效。
template <typename I>
Context *ResizeRequest<I>::handle_flush_cache(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // 刷新失败时保留尾部对象并把错误交给完成回调。
  if (*result < 0) {
    lderr(cct) << "failed to flush cache: " << cpp_strerror(*result) << dendl;
    return this->create_context_finisher(*result);
  }

  // 避免后续删除对象后仍命中旧缓存。
  send_invalidate_cache();
  return nullptr;
}

// 请求分发层清理即将过期的缓存内容。
template <typename I>
void ResizeRequest<I>::send_invalidate_cache() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // need to invalidate since we're deleting objects, and
  // ObjectCacher doesn't track non-existent objects
  // 等待失效结果再判断是否可以裁剪。
  image_ctx.io_image_dispatcher->invalidate_cache(create_context_callback<
    ResizeRequest<I>, &ResizeRequest<I>::handle_invalidate_cache>(this));
}

// 在写回完成的前提下容忍缓存暂时被读请求占用。
template <typename I>
Context *ResizeRequest<I>::handle_invalidate_cache(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // ignore busy error -- writeback was successfully flushed so we might be
  // wasting some cache space for trimmed objects, but they will get purged
  // eventually. Most likely cause of the issue was a in-flight cache read
  // 忙错误可能只留下暂未回收的缓存，其他失败则中止。
  if (*result < 0 && *result != -EBUSY) {
    lderr(cct) << "failed to invalidate cache: " << cpp_strerror(*result)
               << dendl;
    return this->create_context_finisher(*result);
  }

  // 旧写入已刷新，可以按目标边界清理数据。
  send_trim_image();
  return nullptr;
}

// 先发布缩容查询边界，再按容量变化选择不同的更新顺序。
template <typename I>
Context *ResizeRequest<I>::send_grow_object_map() {
  I &image_ctx = this->m_image_ctx;

  {
    // 与镜像大小查询共用镜像锁，只有队首且确实缩小时才影响查询。
    std::unique_lock image_locker{image_ctx.image_lock};
    m_shrink_size_visible = true;
  }

  // 目标与当前相同，无需改头部或映射，但仍要解除阻写和收尾。
  if (m_original_size == m_new_size) {
    image_ctx.io_image_dispatcher->unblock_writes();
    return this->create_context_finisher(0);
  // 缩容先限制可访问范围，再放行范围内写入并刷新缓存。
  } else if (m_new_size < m_original_size) {
    image_ctx.io_image_dispatcher->unblock_writes();
    send_flush_cache();
    return nullptr;
  }

  // 扩容依次锁定所有权和镜像状态，稳定独占锁及映射指针。
  image_ctx.owner_lock.lock_shared();
  image_ctx.image_lock.lock_shared();
  // 未启用映射时先释放两把读锁，避免更新头部时重复取锁。
  if (image_ctx.object_map == nullptr) {
    image_ctx.image_lock.unlock_shared();
    image_ctx.owner_lock.unlock_shared();

    // IO is still blocked
    // 保留第一次阻写，直接进入头部扩容。
    send_update_header();
    return nullptr;
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // should have been canceled prior to releasing lock
  // 存在独占锁时只允许当前持有者修改映射。
  ceph_assert(image_ctx.exclusive_lock == nullptr ||
              image_ctx.exclusive_lock->is_lock_owner());

  // 先把新增映射项初始化为对象不存在，随后才扩大头部可见范围。
  image_ctx.object_map->aio_resize(
    m_new_size, OBJECT_NONEXISTENT, create_context_callback<
      ResizeRequest<I>, &ResizeRequest<I>::handle_grow_object_map>(this));
  // 提交后立即释放本地读锁，映射结果由回调接收。
  image_ctx.image_lock.unlock_shared();
  image_ctx.owner_lock.unlock_shared();
  return nullptr;
}

// 扩表结果决定是否继续写入更大的镜像头部。
template <typename I>
Context *ResizeRequest<I>::handle_grow_object_map(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // 扩表失败时不更新头部，解除第一次阻写并返回失败。
  if (*result < 0) {
    lderr(cct) << "failed to resize object map: "
               << cpp_strerror(*result) << dendl;
    image_ctx.io_image_dispatcher->unblock_writes();
    return this->create_context_finisher(*result);
  }

  // IO is still blocked
  // 映射已能覆盖新增范围，继续保持阻写直到发布大小。
  send_update_header();
  return nullptr;
}

// 头部更新后仅缩容且启用了映射时才需再次调整映射。
template <typename I>
Context *ResizeRequest<I>::send_shrink_object_map() {
  I &image_ctx = this->m_image_ctx;

  // 依次取得两把读锁，核对映射存在性和锁所有者。
  image_ctx.owner_lock.lock_shared();
  image_ctx.image_lock.lock_shared();
  // 无映射或已完成扩表时，先退读锁再以写锁发布大小。
  if (image_ctx.object_map == nullptr || m_new_size > m_original_size) {
    image_ctx.image_lock.unlock_shared();
    image_ctx.owner_lock.unlock_shared();

    // 发布本地状态时一并解除此前的阻写。
    update_size_and_overlap();
    return this->create_context_finisher(0);
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "original_size=" << m_original_size << ", "
                << "new_size=" << m_new_size << dendl;

  // should have been canceled prior to releasing lock
  // 缩表同样要求启用独占锁的镜像仍由本端持有。
  ceph_assert(image_ctx.exclusive_lock == nullptr ||
              image_ctx.exclusive_lock->is_lock_owner());

  // 头部已缩小，此时才可移除不再覆盖的映射项。
  image_ctx.object_map->aio_resize(
    m_new_size, OBJECT_NONEXISTENT, create_context_callback<
      ResizeRequest<I>, &ResizeRequest<I>::handle_shrink_object_map>(this));
  // 异步等待期间不占用这两把读锁。
  image_ctx.image_lock.unlock_shared();
  image_ctx.owner_lock.unlock_shared();
  return nullptr;
}

// 区分缩表失败和可以发布本地新容量的情况。
template <typename I>
Context *ResizeRequest<I>::handle_shrink_object_map(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // 此时头部已改，失败只解除阻写并报错，不回写旧头部。
  if (*result < 0) {
    lderr(cct) << "failed to resize object map: "
               << cpp_strerror(*result) << dendl;
    image_ctx.io_image_dispatcher->unblock_writes();
    return this->create_context_finisher(*result);
  }

  // 缩表已完成，可同时切换本地大小和继承范围。
  update_size_and_overlap();
  return this->create_context_finisher(0);
}

// 缩容在裁剪结束后第二次阻写以准备更新头部。
template <typename I>
void ResizeRequest<I>::send_post_block_writes() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 持所有权读锁向分发层登记新的阻写计数。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  image_ctx.io_image_dispatcher->block_writes(create_context_callback<
    ResizeRequest<I>, &ResizeRequest<I>::handle_post_block_writes>(this));
}

// 处理第二次排空结果，此时尾部裁剪已经发生。
template <typename I>
Context *ResizeRequest<I>::handle_post_block_writes(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // 排空失败也需撤销第二次阻写，不能继续改头部。
  if (*result < 0) {
    image_ctx.io_image_dispatcher->unblock_writes();
    lderr(cct) << "failed to block writes prior to header update: "
               << cpp_strerror(*result) << dendl;
    return this->create_context_finisher(*result);
  }

  // 缩容保留第二次阻写进入与扩容共用的头部路径。
  send_update_header();
  return nullptr;
}

// 在写入仍受阻时按镜像格式提交新容量。
template <typename I>
void ResizeRequest<I>::send_update_header() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "original_size=" << m_original_size << ", "
                << "new_size=" << m_new_size << dendl;;

  // should have been canceled prior to releasing lock
  // 共享持有所有权锁，确保检查独占锁到提交头部操作期间归属稳定。
  std::shared_lock owner_locker{image_ctx.owner_lock};
  ceph_assert(image_ctx.exclusive_lock == nullptr ||
              image_ctx.exclusive_lock->is_lock_owner());

  librados::ObjectWriteOperation op;
  // 旧格式只覆盖固定偏移的小端容量字段，保留其他头部内容。
  if (image_ctx.old_format) {
    // rewrite only the size field of the header
    ceph_le64 new_size(m_new_size);
    bufferlist bl;
    bl.append(reinterpret_cast<const char*>(&new_size), sizeof(new_size));
    op.write(offsetof(rbd_obj_header_ondisk, image_size), bl);
  } else {
    // 新格式由对象类方法解释并更新容量。
    cls_client::set_size(&op, m_new_size);
  }

  // 用完成回调取得实际写入结果。
  librados::AioCompletion *rados_completion = create_rados_callback<
    ResizeRequest<I>, &ResizeRequest<I>::handle_update_header>(this);
  // 将操作投递到元数据池的镜像头对象。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid,
    				       rados_completion, &op);
  // 断言只检查提交结果，随后释放调用者持有的完成句柄引用。
  ceph_assert(r == 0);
  rados_completion->release();
}

// 以头部写入结果决定能否进入最后的映射和内存更新。
template <typename I>
Context *ResizeRequest<I>::handle_update_header(int *result) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << *result << dendl;

  // 头部失败时解除阻写，已完成的扩表或裁剪不在此撤销。
  if (*result < 0) {
    lderr(cct) << "failed to update image header: " << cpp_strerror(*result)
               << dendl;
    image_ctx.io_image_dispatcher->unblock_writes();
    return this->create_context_finisher(*result);
  }

  // 仅头部成功后才允许缩小对象映射。
  return send_shrink_object_map();
}

// 计算调容后仍可从父镜像读取的前缀长度。
template <typename I>
void ResizeRequest<I>::compute_parent_overlap() {
  I &image_ctx = this->m_image_ctx;
  ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));

  // 没有打开父镜像时将候选重叠长度置零。
  if (image_ctx.parent == NULL) {
    m_new_parent_overlap = 0;
  } else {
    // 同时受新容量和既有重叠区限制，扩容不能恢复曾截去的继承范围。
    m_new_parent_overlap = std::min(m_new_size, image_ctx.parent_md.overlap);
  }
}

// 统一发布当前镜像的容量及父镜像重叠区。
template <typename I>
void ResizeRequest<I>::update_size_and_overlap() {
  I &image_ctx = this->m_image_ctx;
  {
    // 在同一镜像写锁下更新两个字段，避免读者看到不同阶段的值。
    std::unique_lock image_locker{image_ctx.image_lock};
    image_ctx.size = m_new_size;

    // 只在仍有父镜像且发生缩容时缩短继承范围。
    if (image_ctx.parent != NULL && m_new_size < m_original_size) {
      image_ctx.parent_md.overlap = m_new_parent_overlap;
    }
  }

  // blocked by PRE_BLOCK_WRITES (grow) or POST_BLOCK_WRITES (shrink) state
  // 释放镜像锁后撤销扩容的首次阻写或缩容的第二次阻写。
  image_ctx.io_image_dispatcher->unblock_writes();
}

} // namespace operation
} // namespace librbd

template class librbd::operation::ResizeRequest<librbd::ImageCtx>;
