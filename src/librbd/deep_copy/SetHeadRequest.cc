// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "SetHeadRequest.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/Utils.h"
#include "librbd/image/AttachParentRequest.h"
#include "librbd/image/DetachParentRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::deep_copy::SetHeadRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace deep_copy {

using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

// 保存要由目标 HEAD 呈现的大小、父快照和继承范围。
template <typename I>
SetHeadRequest<I>::SetHeadRequest(I *image_ctx, uint64_t size,
                                  const cls::rbd::ParentImageSpec &spec,
                                  uint64_t parent_overlap,
                                  Context *on_finish)
  : m_image_ctx(image_ctx), m_size(size), m_parent_spec(spec),
    m_parent_overlap(parent_overlap), m_on_finish(on_finish),
    m_cct(image_ctx->cct) {
  // 父数据最多覆盖整个镜像，不能伸出新容量。
  ceph_assert(m_parent_overlap <= m_size);

  ldout(m_cct, 20) << "image_id=" << m_image_ctx->id
                   << ", size=" << m_size
                   << ", parent_spec=" << m_parent_spec
                   << ", parent_overlap=" << m_parent_overlap
                   << dendl;
}

// 按容量、拆除旧父关系、挂接新父关系的顺序执行。
template <typename I>
void SetHeadRequest<I>::send() {
  // 先确定容量，因为缩容会改变可用父重叠。
  send_set_size();
}

// 仅修改头对象中的容量字段，数据范围由后续对象复制处理。
template <typename I>
void SetHeadRequest<I>::send_set_size() {
  // 在镜像共享锁内读取当前容量，与内存大小更新互斥。
  m_image_ctx->image_lock.lock_shared();
  // 大小相同时省去头写入，但仍需核对父关系。
  if (m_image_ctx->size == m_size) {
    // 进入会再次取镜像锁的下一阶段前先解锁。
    m_image_ctx->image_lock.unlock_shared();
    send_detach_parent();
    return;
  }
  // 只在比较时持锁，不跨异步头写入等待。
  m_image_ctx->image_lock.unlock_shared();

  ldout(m_cct, 20) << dendl;

  // Change the image size on disk so that the snapshot picks up
  // the expected size.  We can do this because the last snapshot
  // we process is the sync snapshot which was created to match the
  // image size. We also don't need to worry about trimming because
  // we track the highest possible object number within the sync record
  librados::ObjectWriteOperation op;
  // 将期望字节数编码到头对象操作，供随后创建的快照记录。
  librbd::cls_client::set_size(&op, m_size);

  int r;
  // 在提交尺寸变更前登记独占锁操作。
  auto finish_op_ctx = start_lock_op(&r);
  // 未获准开始时直接返回锁错误，尚未修改头对象。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 把实际写结果交给尺寸处理函数，随后结束本步锁跟踪。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_set_size(r);
      finish_op_ctx->complete(0);
    });
  // 将结果处理包装成元数据池的完成句柄。
  librados::AioCompletion *comp = create_rados_callback(ctx);
  // 异步修改镜像头，内存大小暂时仍是原值。
  r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, comp, &op);
  // 零只表示提交成功，写入是否成功由回调判定。
  ceph_assert(r == 0);
  // 释放调用方持有的句柄引用。
  comp->release();
}

// 在头对象更新成功后同步内存容量和继承上界。
template <typename I>
void SetHeadRequest<I>::handle_set_size(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 写失败时保留原内存大小，不切换父关系。
  if (r < 0) {
    lderr(m_cct) << "failed to update image size: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  {
    // adjust in-memory image size now that it's updated on disk
    // 用镜像独占锁一起修改大小和重叠，避免读者看到不匹配的组合。
    std::unique_lock image_locker{m_image_ctx->image_lock};
    // 仅缩容可能使原有父重叠越过新末端。
    if (m_image_ctx->size > m_size) {
      // 存在父关系且超出新容量时才裁剪，扩容不会自动扩展继承范围。
      if (m_image_ctx->parent_md.spec.pool_id != -1 &&
          m_image_ctx->parent_md.overlap > m_size) {
        m_image_ctx->parent_md.overlap = m_size;
      }
    }
    // 发布新容量后离开写锁作用域。
    m_image_ctx->size = m_size;
  }

  // 按裁剪后的重叠判断是否仍需拆除父关系。
  send_detach_parent();
}

// 检查旧父关系能否保留，必要时先从头对象移除。
template <typename I>
void SetHeadRequest<I>::send_detach_parent() {
  // 共享锁覆盖父标识与重叠的联合比较。
  m_image_ctx->image_lock.lock_shared();
  // 没有旧父关系或两项都已匹配时无需拆除。
  if (m_image_ctx->parent_md.spec.pool_id == -1 ||
      (m_image_ctx->parent_md.spec == m_parent_spec &&
       m_image_ctx->parent_md.overlap == m_parent_overlap)) {
    // 先解锁再进入挂接检查，它会重新读取父元数据。
    m_image_ctx->image_lock.unlock_shared();
    send_attach_parent();
    return;
  }
  // 异步拆除前释放镜像锁，避免跨阶段持锁。
  m_image_ctx->image_lock.unlock_shared();

  ldout(m_cct, 20) << dendl;

  int r;
  // 拆除是独立的头操作，需要重新检查独占锁是否仍接受操作。
  auto finish_op_ctx = start_lock_op(&r);
  // 若锁已丢失，先前成功的容量调整仍保留。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 让拆除结果先驱动状态机，再注销该步的在途计数。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_detach_parent(r);
      finish_op_ctx->complete(0);
    });
  // 由父关系子请求选择头对象支持的拆除接口。
  auto req = image::DetachParentRequest<I>::create(*m_image_ctx, ctx);
  // 等拆除回调成功后才允许挂接新父镜像。
  req->send();
}

// 拆除成功后使内存父元数据与头对象一致。
template <typename I>
void SetHeadRequest<I>::handle_detach_parent(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 拆除失败时不能用新父关系覆盖当前记录。
  if (r < 0) {
    lderr(m_cct) << "failed to remove parent: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  {
    // adjust in-memory parent now that it's updated on disk
    // 独占修改父规格和重叠，读者不会看到旧规格配零重叠的中间步骤。
    std::unique_lock image_locker{m_image_ctx->image_lock};
    // 清除父元数据及其字节范围，此处没有切换已打开的父镜像指针。
    m_image_ctx->parent_md.spec = {};
    m_image_ctx->parent_md.overlap = 0;
  }

  // 退出写锁后判断是否需要新的父关系。
  send_attach_parent();
}

// 复查拆除后的状态，避免为已经匹配的父关系重复写头。
template <typename I>
void SetHeadRequest<I>::send_attach_parent() {
  // 在共享锁下同时比较父规格和重叠长度。
  m_image_ctx->image_lock.lock_shared();
  // 期望无父且已拆除也会命中这一完成分支。
  if (m_image_ctx->parent_md.spec == m_parent_spec &&
      m_image_ctx->parent_md.overlap == m_parent_overlap) {
    // 通知上层前解锁，允许其立即启动快照创建。
    m_image_ctx->image_lock.unlock_shared();
    finish(0);
    return;
  }
  // 挂接请求自行进行异步操作，无需保留比较用的锁。
  m_image_ctx->image_lock.unlock_shared();

  ldout(m_cct, 20) << dendl;

  int r;
  // 挂接前再次登记，不能沿用拆除阶段的锁检查结果。
  auto finish_op_ctx = start_lock_op(&r);
  // 拒绝时不恢复已经拆除的旧父关系。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 先处理挂接结果并更新内存，随后结束本次锁跟踪。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_attach_parent(r);
      finish_op_ctx->complete(0);
    });
  // 旧关系已单独检查，传入假值使用普通挂接路径。
  auto req = image::AttachParentRequest<I>::create(
    *m_image_ctx, m_parent_spec, m_parent_overlap, false, ctx);
  // 等头对象写成功后再更新本地父信息。
  req->send();
}

// 完成最后一步父关系变更并向上层返回。
template <typename I>
void SetHeadRequest<I>::handle_attach_parent(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 挂接失败时不把期望值写进内存，也不回滚前两步。
  if (r < 0) {
    lderr(m_cct) << "failed to attach parent: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  {
    // adjust in-memory parent now that it's updated on disk
    // 独占镜像锁使父规格和重叠对读者一起生效。
    std::unique_lock image_locker{m_image_ctx->image_lock};
    // 按这次挂接使用的规格与字节数更新缓存。
    m_image_ctx->parent_md.spec = m_parent_spec;
    m_image_ctx->parent_md.overlap = m_parent_overlap;
  }

  // 离开镜像写锁后交付成功结果。
  finish(0);
}

// 在所有权共享锁内检查独占锁并登记单次操作。
template <typename I>
Context *SetHeadRequest<I>::start_lock_op(int* r) {
  // 使独占锁指针在检查和登记之间保持稳定。
  std::shared_lock owner_locker{m_image_ctx->owner_lock};
  // 没有独占锁实例时提供无需记账的完成回调。
  if (m_image_ctx->exclusive_lock == nullptr) {
    return new LambdaContext([](int r) {});
  }
  // 登记成功返回注销回调，失败则由独占锁填写错误码。
  return m_image_ctx->exclusive_lock->start_op(r);
}

// 把已执行阶段的结果返回给快照创建或复制请求。
template <typename I>
void SetHeadRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 上层回调可直接继续下一阶段。
  m_on_finish->complete(r);
  // 回调返回后释放本请求，锁操作回调由外层闭包另行持有。
  delete this;
}

} // namespace deep_copy
} // namespace librbd

template class librbd::deep_copy::SetHeadRequest<librbd::ImageCtx>;
