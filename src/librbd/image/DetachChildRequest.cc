// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/DetachChildRequest.h"
#include "common/dout.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/journal/DisabledPolicy.h"
#include "librbd/trash/RemoveRequest.h"

#include <shared_mutex> // for std::shared_lock
#include <string>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::DetachChildRequest: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace image {

using util::create_context_callback;
using util::create_rados_callback;

// 确认临时打开的父镜像已关闭或交给删除流程。
template <typename I>
DetachChildRequest<I>::~DetachChildRequest() {
  ceph_assert(m_parent_image_ctx == nullptr);
}

// 先确定需要解除的历史父关系，再按子镜像操作特性分流。
template <typename I>
void DetachChildRequest<I>::send() {
  {
    // 共享锁保证选择快照和复制父规格期间快照表不会被刷新替换。
    std::shared_lock image_locker{m_image_ctx.image_lock};

    // use oldest snapshot or HEAD for parent spec
    // 有快照时取编号最小的条目，即使当前头部已经脱离父镜像。
    if (!m_image_ctx.snap_info.empty()) {
      m_parent_spec = m_image_ctx.snap_info.begin()->second.parent.spec;
    } else {
      // 无快照时才使用当前头部的父关系。
      m_parent_spec = m_image_ctx.parent_md.spec;
    }
  }

  // 无效池编号表示已无父关系可解除。
  if (m_parent_spec.pool_id == -1) {
    // ignore potential race with parent disappearing
    // 把成功通知排入子镜像工作队列，避免在该分支直接回调。
    m_image_ctx.op_work_queue->queue(create_context_callback<
      DetachChildRequest<I>,
      &DetachChildRequest<I>::finish>(this), 0);
    return;
  // 没有新版克隆子项标记时，反向关系保存在子池索引。
  } else if (!m_image_ctx.test_op_features(RBD_OPERATION_FEATURE_CLONE_CHILD)) {
    clone_v1_remove_child();
    return;
  }

  // 新格式需要访问父池中的镜像头。
  clone_v2_child_detach();
}

// 组装针对原父快照的解除操作并建立父池访问上下文。
template <typename I>
void DetachChildRequest<I>::clone_v2_child_detach() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  librados::ObjectWriteOperation op;
  // 用子池、命名空间及镜像编号精确匹配待删除的子项。
  cls_client::child_detach(&op, m_parent_spec.snap_id,
                           {m_image_ctx.md_ctx.get_id(),
                            m_image_ctx.md_ctx.get_namespace(),
                            m_image_ctx.id});

  // 按之前复制的父规格切换池及命名空间。
  int r = util::create_ioctx(m_image_ctx.md_ctx, "parent image",
                             m_parent_spec.pool_id,
                             m_parent_spec.pool_namespace, &m_parent_io_ctx);
  // 父池无法打开时没有可用的头对象访问路径。
  if (r < 0) {
    // 父池消失视同关联消失，其他访问错误直接上报。
    if (r == -ENOENT) {
      r = 0;
    }
    finish(r);
    return;
  }

  // 从父镜像编号生成后续写入和回读共用的对象名。
  m_parent_header_name = util::header_name(m_parent_spec.image_id);

  auto aio_comp = create_rados_callback<
    DetachChildRequest<I>,
    &DetachChildRequest<I>::handle_clone_v2_child_detach>(this);
  // 提交解除写入，等应答后再读取更新后的子项数。
  r = m_parent_io_ctx.aio_operate(m_parent_header_name, aio_comp, &op);
  ceph_assert(r == 0);
  // 放掉提交方引用，异步操作负责触发应答。
  aio_comp->release();
}

// 区分解除本身失败和可以继续尝试回收的情况。
template <typename I>
void DetachChildRequest<I>::handle_clone_v2_child_detach(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 除记录缺失外，解除错误必须传回调用方。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error detaching child from parent: " << cpp_strerror(r)
               << dendl;
    finish(r);
    return;
  }

  // 即使子项已缺失，先前中断的快照回收也可能尚未完成。
  clone_v2_get_snapshot();
}

// 回读同一父快照，判断解除后是否仍有子项。
template <typename I>
void DetachChildRequest<I>::clone_v2_get_snapshot() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  librados::ObjectReadOperation op;
  // 按原快照编号请求快照信息，避免依赖子镜像的本地视图。
  cls_client::snapshot_get_start(&op, m_parent_spec.snap_id);

  // 清空应答缓冲区，供本轮读取独占使用。
  m_out_bl.clear();
  auto aio_comp = create_rados_callback<
    DetachChildRequest<I>,
    &DetachChildRequest<I>::handle_clone_v2_get_snapshot>(this);
  // 从刚更新的父头读取，完成回调负责解码。
  int r = m_parent_io_ctx.aio_operate(m_parent_header_name, aio_comp, &op,
                                      &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 从此处起回收属于附带操作，失败不改变解除成功的结果。
template <typename I>
void DetachChildRequest<I>::handle_clone_v2_get_snapshot(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 默认保留快照，只有成功解码且符合条件才发起删除。
  bool remove_snapshot = false;
  // 读失败时跳过解码，快照可能已经被其他路径删除。
  if (r == 0) {
    cls::rbd::SnapshotInfo snap_info;
    auto it = m_out_bl.cbegin();
    // 从返回数据提取快照命名空间、名称和子项数。
    r = cls_client::snapshot_get_finish(&it, &snap_info);
    // 解码成功后才保存供异步删除使用的标识。
    if (r == 0) {
      m_parent_snap_namespace = snap_info.snapshot_namespace;
      m_parent_snap_name = snap_info.name;

      // 普通快照即使没有子项也保留，回收站快照还必须没有子项。
      if (cls::rbd::get_snap_namespace_type(m_parent_snap_namespace) ==
            cls::rbd::SNAPSHOT_NAMESPACE_TYPE_TRASH &&
          snap_info.child_count == 0) {
        // snapshot is in trash w/ zero children, so remove it
        remove_snapshot = true;
      }
    }
  }

  // 非缺失错误只记录，不让回收失败阻塞子镜像解除。
  if (r < 0 && r != -ENOENT) {
    ldout(cct, 5) << "failed to retrieve snapshot: " << cpp_strerror(r)
                  << dendl;
  }

  // 未确认可删时直接完成，避免误删仍被引用的快照。
  if (!remove_snapshot) {
    finish(0);
    return;
  }

  // 满足条件后才为删除操作打开父镜像。
  clone_v2_open_parent();
}

// 为快照回收按编号临时打开父镜像的当前头部。
template<typename I>
void DetachChildRequest<I>::clone_v2_open_parent() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 不指定快照且不主动请求只读打开，以便后续修改。
  m_parent_image_ctx = I::create("", m_parent_spec.image_id, nullptr,
                                 m_parent_io_ctx, false);

  // ensure non-primary images can be modified
  // 只取消非主镜像这一项只读限制。
  m_parent_image_ctx->read_only_mask &= ~IMAGE_READ_ONLY_FLAG_NON_PRIMARY;

  auto ctx = create_context_callback<
    DetachChildRequest<I>,
    &DetachChildRequest<I>::handle_clone_v2_open_parent>(this);
  // 跳过继续打开祖先镜像，回调只需当前父镜像的管理接口。
  m_parent_image_ctx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT, ctx);
}

// 为父镜像快照删除配置日志及代理请求策略。
template<typename I>
void DetachChildRequest<I>::handle_clone_v2_open_parent(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 打开失败由打开状态机收尾，放弃回收并报告解除成功。
  if (r < 0) {
    ldout(cct, 5) << "failed to open parent for read/write: "
                  << cpp_strerror(r) << dendl;
    m_parent_image_ctx = nullptr;
    finish(0);
    return;
  }

  // do not attempt to open the parent journal when removing the trash
  // snapshot, because the parent may be not promoted
  // 仅启用日志的镜像需要覆盖日志策略。
  if (m_parent_image_ctx->test_features(RBD_FEATURE_JOURNALING)) {
    // 独占镜像锁替换策略，防止其他读取者看到切换中间状态。
    std::unique_lock image_locker{m_parent_image_ctx->image_lock};
    // 使用禁用策略，避免删除快照时打开未提升镜像的日志。
    m_parent_image_ctx->set_journal_policy(new journal::DisabledPolicy());
  }

  // disallow any proxied maintenance operations
  {
    // 共享持有所有者锁，防止检查期间独占锁对象被替换。
    std::shared_lock owner_locker{m_parent_image_ctx->owner_lock};
    // 未配置独占锁的镜像无需阻止锁相关代理请求。
    if (m_parent_image_ctx->exclusive_lock != nullptr) {
      // 阻止其他客户端通过这个临时上下文代理维护操作。
      m_parent_image_ctx->exclusive_lock->block_requests(0);
    }
  }

  // 两个锁作用域都已结束，可进入异步快照删除。
  clone_v2_remove_snapshot();
}

// 使用父镜像操作接口执行回收站快照删除。
template<typename I>
void DetachChildRequest<I>::clone_v2_remove_snapshot() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  auto ctx = create_context_callback<
    DetachChildRequest<I>,
    &DetachChildRequest<I>::handle_clone_v2_remove_snapshot>(this);
  // 传入回读得到的快照命名空间和名称，等待删除应答。
  m_parent_image_ctx->operations->snap_remove(m_parent_snap_namespace,
                                              m_parent_snap_name, ctx);
}

// 判断是否还需检查父镜像本身的回收资格。
template<typename I>
void DetachChildRequest<I>::handle_clone_v2_remove_snapshot(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 快照删除失败且并非已消失时停止回收，但仍须关闭镜像。
  if (r < 0 && r != -ENOENT) {
    ldout(cct, 5) << "failed to remove trashed clone snapshot: "
                  << cpp_strerror(r) << dendl;
    clone_v2_close_parent();
    return;
  }

  // 本地已无快照时才查询父镜像回收站条目。
  if (m_parent_image_ctx->snaps.empty()) {
    clone_v2_get_parent_trash_entry();
  } else {
    // 仍有快照则保留父镜像并释放临时上下文。
    clone_v2_close_parent();
  }
}

// 查询镜像级回收站，区别于刚才删除的快照。
template<typename I>
void DetachChildRequest<I>::clone_v2_get_parent_trash_entry() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  librados::ObjectReadOperation op;
  // 以父镜像编号查找对应的延迟删除信息。
  cls_client::trash_get_start(&op, m_parent_image_ctx->id);

  // 丢弃上一次快照回读内容，复用缓冲区。
  m_out_bl.clear();
  auto aio_comp = create_rados_callback<
    DetachChildRequest<I>,
    &DetachChildRequest<I>::handle_clone_v2_get_parent_trash_entry>(this);
  // 读取父池的回收站对象，等待回调解码条目。
  int r = m_parent_io_ctx.aio_operate(RBD_TRASH, aio_comp, &op, &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 只允许回收特定来源、状态正常且延迟期已满的父镜像。
template<typename I>
void DetachChildRequest<I>::handle_clone_v2_get_parent_trash_entry(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 查询失败时放弃删除，转入关闭流程。
  if (r < 0 && r != -ENOENT) {
    ldout(cct, 5) << "failed to get parent trash entry: " << cpp_strerror(r)
                  << dendl;
    clone_v2_close_parent();
    return;
  }

  // 条目缺失或解码失败时默认保留镜像。
  bool in_trash = false;

  if (r == 0) {
    cls::rbd::TrashImageSpec trash_spec;
    auto it = m_out_bl.cbegin();
    // 从条目取出来源、状态和允许删除的时间。
    r = cls_client::trash_get_finish(&it, &trash_spec);

    // 必须是用户移入的父镜像，且当前时间已达到允许删除时间。
    if (r == 0 &&
        trash_spec.source == cls::rbd::TRASH_IMAGE_SOURCE_USER_PARENT &&
        trash_spec.state == cls::rbd::TRASH_IMAGE_STATE_NORMAL &&
        trash_spec.deferment_end_time <= ceph_clock_now()) {
      in_trash = true;
    }
  }

  // 仅通过全部检查时才把镜像交给删除请求。
  if (in_trash) {
    clone_v2_remove_parent_from_trash();
  } else {
    // 其余情况由本请求关闭父镜像。
    clone_v2_close_parent();
  }
}

// 将已打开的父镜像移交给非强制删除流程。
template<typename I>
void DetachChildRequest<I>::clone_v2_remove_parent_from_trash() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  auto ctx = create_context_callback<
    DetachChildRequest<I>,
    &DetachChildRequest<I>::handle_clone_v2_remove_parent_from_trash>(this);
  // 使用子镜像工作队列驱动删除，不要求进度通知。
  auto req = librbd::trash::RemoveRequest<I>::create(
      m_parent_io_ctx, m_parent_image_ctx, m_image_ctx.op_work_queue, false,
      m_no_op, ctx);
  // 删除流程负责后续关闭，当前请求等它返回。
  req->send();
}

// 父镜像回收失败只影响清理进度。
template<typename I>
void DetachChildRequest<I>::handle_clone_v2_remove_parent_from_trash(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 记录删除错误，解除子项的结果仍为成功。
  if (r < 0) {
    ldout(cct, 5) << "failed to remove parent image:" << cpp_strerror(r)
                  << dendl;
  }

  // 删除流程已经接管上下文，不能再次关闭。
  m_parent_image_ctx = nullptr;
  finish(0);
}

// 为未移交删除流程的临时父镜像安排关闭。
template<typename I>
void DetachChildRequest<I>::clone_v2_close_parent() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  auto ctx = create_context_callback<
    DetachChildRequest<I>,
    &DetachChildRequest<I>::handle_clone_v2_close_parent>(this);
  // 等待父镜像状态机完成关闭后再释放本请求。
  m_parent_image_ctx->state->close(ctx);
}

// 在关闭回调中结束附带清理。
template<typename I>
void DetachChildRequest<I>::handle_clone_v2_close_parent(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 关闭错误不覆盖子项解除结果。
  if (r < 0) {
    ldout(cct, 5) << "failed to close parent image:" << cpp_strerror(r)
                  << dendl;
  }

  // 清空已关闭的镜像指针以满足析构约束。
  m_parent_image_ctx = nullptr;
  finish(0);
}

// 按旧格式键从子镜像所在池移除反向记录。
template<typename I>
void DetachChildRequest<I>::clone_v1_remove_child() {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 清空父池命名空间以匹配旧格式登记时的键。
  m_parent_spec.pool_namespace = "";

  librados::ObjectWriteOperation op;
  // 只移除当前子镜像编号，保留同一快照的其他子项。
  librbd::cls_client::remove_child(&op, m_parent_spec, m_image_ctx.id);

  auto aio_comp = create_rados_callback<
    DetachChildRequest<I>,
    &DetachChildRequest<I>::handle_clone_v1_remove_child>(this);
  // 写入子池共享索引，旧格式无需到父头查询回收信息。
  int r = m_image_ctx.md_ctx.aio_operate(RBD_CHILDREN, aio_comp, &op);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 旧格式以索引删除结果结束整个请求。
template<typename I>
void DetachChildRequest<I>::handle_clone_v1_remove_child(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 记录已不存在也满足解除目标。
  if (r == -ENOENT) {
    r = 0;
  // 其他负值表示未确认删除，原样通知上层。
  } else if (r < 0) {
    lderr(cct) << "failed to remove child from children list: "
               << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  finish(0);
}

// 交还解除结果，销毁请求时检查临时父镜像是否已释放。
template <typename I>
void DetachChildRequest<I>::finish(int r) {
  auto cct = m_image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::DetachChildRequest<librbd::ImageCtx>;
