// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/SnapshotRemoveRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/ceph_assert.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/image/DetachChildRequest.h"
#include "librbd/mirror/snapshot/RemoveImageStateRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::SnapshotRemoveRequest: " << this << " " \
                           << __func__ << ": "

namespace librbd {
namespace operation {

using util::create_context_callback;
using util::create_rados_callback;

// 保留删除前的快照身份，后续即使移入回收站也沿用原参数。
template <typename I>
SnapshotRemoveRequest<I>::SnapshotRemoveRequest(
    I &image_ctx, Context *on_finish,
    const cls::rbd::SnapshotNamespace &snap_namespace,
    const std::string &snap_name, uint64_t snap_id)
  : Request<I>(image_ctx, on_finish), m_snap_namespace(snap_namespace),
    m_snap_name(snap_name), m_snap_id(snap_id) {
}

// 在所有权锁下重新确认目标仍存在于本地快照索引中。
template <typename I>
void SnapshotRemoveRequest<I>::send_op() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  {
    // 使用镜像读锁避免与刷新或删除本地记录并发。
    std::shared_lock image_locker{image_ctx.image_lock};
    // 等待日志期间目标可能消失，缺项时经工作队列报告未找到。
    if (image_ctx.snap_info.find(m_snap_id) == image_ctx.snap_info.end()) {
      lderr(cct) << "snapshot doesn't exist" << dendl;
      this->async_complete(-ENOENT);
      return;
    }
  }

  // 离开索引读锁后再启动格式相关的删除流程。
  trash_snap();
}

// 专用回调已决定是否继续，进入此处的结果均为终态。
template <typename I>
bool SnapshotRemoveRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;
  // 忙错误有独立业务含义，此处只省略错误日志，不吞掉返回码。
  if (r < 0 && r != -EBUSY) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }
  // 交回基类按日志状态完成并销毁请求。
  return true;
}

// 按头部格式和输入命名空间选择删除起点。
template <typename I>
void SnapshotRemoveRequest<I>::trash_snap() {
  I &image_ctx = this->m_image_ctx;
  // 旧格式不走回收站和子引用扫描，直接尝试释放编号。
  if (image_ctx.old_format) {
    release_snap_id();
    return;
  // 已在回收站的快照直接检查引用，保留本次未执行移入的标记。
  } else if (cls::rbd::get_snap_namespace_type(m_snap_namespace) ==
               cls::rbd::SNAPSHOT_NAMESPACE_TYPE_TRASH) {
    get_snap();
    return;
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  librados::ObjectWriteOperation op;
  // 先在头部将目标移入回收站，子镜像可能仍需该快照。
  cls_client::snapshot_trash_add(&op, m_snap_id);

  // 由回调决定是否需要降级到不支持回收站的路径。
  auto aio_comp = create_rados_callback<
    SnapshotRemoveRequest<I>,
    &SnapshotRemoveRequest<I>::handle_trash_snap>(this);
  // 仅提交头部变更，释放完成句柄引用后等待实际结果。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, aio_comp, &op);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 处理移入回收站的兼容性和重复请求。
template <typename I>
void SnapshotRemoveRequest<I>::handle_trash_snap(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 不支持该方法时跳过新版子列表检查，仍需核对上游父关系。
  if (r == -EOPNOTSUPP) {
    // trash / clone v2 not supported
    detach_child();
    return;
  // 已存在视作已移入，其他错误停止清理并原样返回。
  } else if (r < 0 && r != -EEXIST) {
    lderr(cct) << "failed to move snapshot to trash: " << cpp_strerror(r)
               << dendl;
    this->complete(r);
    return;
  }

  // 本次走过移入路径，后续即使仍有子引用也可报告逻辑删除成功。
  m_trashed_snapshot = true;
  // 从头部重新读取子引用计数，不能沿用移入之前的判断。
  get_snap();
}

// 读取指定编号的持久快照信息以判断能否继续。
template <typename I>
void SnapshotRemoveRequest<I>::get_snap() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  librados::ObjectReadOperation op;
  // 请求包含子镜像数量的快照记录。
  cls_client::snapshot_get_start(&op, m_snap_id);

  auto aio_comp = create_rados_callback<
    SnapshotRemoveRequest<I>,
    &SnapshotRemoveRequest<I>::handle_get_snap>(this);
  // 清空复用缓冲，确保回调只解码本次读结果。
  m_out_bl.clear();
  // 结果写入请求持有的缓冲，提交方随后释放句柄引用。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, aio_comp, &op,
                                       &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 区分需要列举下游子镜像和可直接检查上游父关系的快照。
template <typename I>
void SnapshotRemoveRequest<I>::handle_get_snap(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 只有头部读取成功才尝试解码。
  if (r == 0) {
    cls::rbd::SnapshotInfo snap_info;

    auto it = m_out_bl.cbegin();
    // 将解码错误也纳入本次读取结果。
    r = cls_client::snapshot_get_finish(&it, &snap_info);
    // 先按计数保守标记是否有子引用。
    m_child_attached = (snap_info.child_count > 0);
    // 仅解码成功且计数非零时进一步检查子池是否仍存在。
    if (r == 0 && m_child_attached) {
      list_children();
      return;
    }
  }

  // 读取或解码失败都不能当作无子镜像。
  if (r < 0) {
    lderr(cct) << "failed to retrieve snapshot: " << cpp_strerror(r)
               << dendl;
    this->complete(r);
    return;
  }

  // 无下游引用时继续检查本镜像对应的父快照。
  detach_child();
}

// 为检查失效子引用重新读取当前子镜像集合。
template <typename I>
void SnapshotRemoveRequest<I>::list_children() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  librados::ObjectReadOperation op;
  // 按目标快照号查询下游克隆登记。
  cls_client::children_list_start(&op, m_snap_id);

  // 重新列举前清除上轮编码数据和已解码的子项。
  m_out_bl.clear();
  m_child_images.clear();
  auto aio_comp = create_rados_callback<
    SnapshotRemoveRequest<I>,
    &SnapshotRemoveRequest<I>::handle_list_children>(this);
  // 请求字段跨越异步等待保存响应，提交后释放本地句柄。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, aio_comp, &op,
                                       &m_out_bl);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 解析子列表并把可检查的集合交给逐池核对阶段。
template <typename I>
void SnapshotRemoveRequest<I>::handle_list_children(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 读取成功才把有效载荷解码到已清空的集合。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = cls_client::children_list_finish(&it, &m_child_images);
  }

  // 列表缺失时继续检查，其他读或解码错误直接终止。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve child: " << cpp_strerror(r)
               << dendl;
    this->complete(r);
    return;
  }

  // 空集合不会自动清除先前从快照计数得到的标记。
  detach_stale_child();
}

// 一轮扫描只摘除一个已消失池的子引用，然后重新列举。
template <typename I>
void SnapshotRemoveRequest<I>::detach_stale_child() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 逐项尝试打开子镜像所在池，不检查该镜像的头对象是否存在。
  for (auto& child_image : m_child_images) {
    // 遇到登记项先视为仍有子引用，直到清理回调触发重查。
    m_child_attached = true;
    IoCtx ioctx;
    // 按子池编号创建上下文并设置其命名空间。
    int r = util::create_ioctx(image_ctx.md_ctx, "child image",
                               child_image.pool_id,
                               child_image.pool_namespace, &ioctx);
    // 只有池不存在才足以在此判定登记失效。
    if (r == -ENOENT) {
      librados::ObjectWriteOperation op;
      // 用完整子镜像标识从当前快照的子列表中摘除该项。
      cls_client::child_detach(&op, m_snap_id,
                               {child_image.pool_id,
                                child_image.pool_namespace,
                                child_image.image_id});
      auto aio_comp = create_rados_callback<
        SnapshotRemoveRequest<I>,
        &SnapshotRemoveRequest<I>::handle_detach_stale_child>(this);
      // 将摘除操作提交到本镜像头部，等待回调后再检查余项。
      r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, aio_comp, &op);
      ceph_assert(r == 0);
      aio_comp->release();
      // 本轮列表即将过期，不在旧集合上并发提交更多摘除操作。
      return;
    // 其他访问错误不能证明子池已消失，异步报错退出。
    } else if (r < 0) {
      this->async_complete(r);
      return;
    }
  }

  // 扫描结束后转向本镜像作为子镜像时的父端关系。
  detach_child();
}

// 摘除完成后以新列表重新判断是否仍有子引用。
template <typename I>
void SnapshotRemoveRequest<I>::handle_detach_stale_child(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 引用已经不存在可继续，其他失败停止删除。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to detach stale child: " << cpp_strerror(r)
               << dendl;
    this->complete(r);
    return;
  }

  // 清除旧判断，下一轮每遇到一个剩余子项都会重新置位。
  m_child_attached = false;
  // 重读头部以纳入并发变化及本轮移除结果。
  list_children();
}

// 检查删除目标是否会消除本镜像对某个父快照的最后引用。
template <typename I>
void SnapshotRemoveRequest<I>::detach_child() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  bool detach_child = false;
  {
    // 在同一镜像读锁内比较目标、当前版本和其余快照的父标识。
    std::shared_lock image_locker{image_ctx.image_lock};

    cls::rbd::ParentImageSpec our_pspec;
    // 从目标快照记录中取得其创建时关联的父快照。
    int r = image_ctx.get_parent_spec(m_snap_id, &our_pspec);
    // 读取失败时不能推断父关系已解除。
    if (r < 0) {
      // 快照记录缺失也要向上传递，区别仅在错误报告。
      if (r == -ENOENT) {
        ldout(cct, 1) << "No such snapshot" << dendl;
      } else {
        lderr(cct) << "failed to retrieve parent spec" << dendl;
      }

      // 经工作队列结束，避免在镜像读锁内直接进入收尾。
      this->async_complete(r);
      return;
    }

    // 当前版本已不指向该父快照且其余记录也无引用时才请求摘除。
    if (image_ctx.parent_md.spec != our_pspec &&
        (scan_for_parents(our_pspec) == -ENOENT)) {
      // no other references to the parent image
      detach_child = true;
    }
  }

  // 仍有其他引用或父标识无效时跳过父端修改。
  if (!detach_child) {
    // HEAD image or other snapshots still associated with parent
    // 继续由映射阶段检查下游子引用是否允许物理清理。
    remove_object_map();
    return;
  }

  ldout(cct, 5) << dendl;
  // 子请求完成后才继续处理本快照的对象映射。
  auto ctx = create_context_callback<
    SnapshotRemoveRequest<I>,
    &SnapshotRemoveRequest<I>::handle_detach_child>(this);
  // 子请求自行从最早快照或当前版本选取父标识，此处未直接传入扫描值。
  auto req = image::DetachChildRequest<I>::create(image_ctx, ctx);
  // 在镜像读锁之外启动父端登记清理。
  req->send();
}

// 根据父端摘除结果判断是否继续。
template <typename I>
void SnapshotRemoveRequest<I>::handle_detach_child(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 父端记录已不存在符合清理目标，其他错误原样返回。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to detach child from parent: " << cpp_strerror(r)
               << dendl;
    this->complete(r);
    return;
  }

  // 父端处理结束后还要核对本快照是否仍被子镜像依赖。
  remove_object_map();
}

// 在清理快照附属数据前执行下游子引用检查。
template <typename I>
void SnapshotRemoveRequest<I>::remove_object_map() {
  I &image_ctx = this->m_image_ctx;
  // 有子引用时保留映射、数据池编号和头部记录。
  if (m_child_attached) {
    // if a clone v2 child is attached to this snapshot, we cannot
    // proceed. It's only an error if the snap was already in the trash
    // 本次移入回收站可报告成功，直接清理已有回收站条目则返回忙。
    this->complete(m_trashed_snapshot ? 0 : -EBUSY);
    return;
  }

  CephContext *cct = image_ctx.cct;

  {
    // 先取所有权读锁再取镜像写锁，满足映射删除对独占修改的要求。
    std::shared_lock owner_lock{image_ctx.owner_lock};
    std::unique_lock image_locker{image_ctx.image_lock};
    // 映射存在时须等待其快照删除操作完成。
    if (image_ctx.object_map != nullptr) {
      ldout(cct, 5) << dendl;

      auto ctx = create_context_callback<
        SnapshotRemoveRequest<I>,
        &SnapshotRemoveRequest<I>::handle_remove_object_map>(this);
      // 由对象映射层处理该编号的映射变更并异步回调。
      image_ctx.object_map->snapshot_remove(m_snap_id, ctx);
      return;
    }
  }

  // object map disabled
  // 无映射时释放锁后直接判断是否需清理镜像同步状态。
  remove_image_state();
}

// 映射删除结果决定后续附属状态能否清除。
template <typename I>
void SnapshotRemoveRequest<I>::handle_remove_object_map(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 此阶段收到的负值一律终止，尚未释放数据池编号。
  if (r < 0) {
    lderr(cct) << "failed to remove snapshot object map: " << cpp_strerror(r)
               << dendl;
    this->complete(r);
    return;
  }

  // 映射处理成功，转入镜像状态清理。
  remove_image_state();
}

// 按请求携带的原命名空间决定是否存在待清理的镜像状态。
template <typename I>
void SnapshotRemoveRequest<I>::remove_image_state() {
  I &image_ctx = this->m_image_ctx;

  // 从命名空间变体中提取镜像同步信息。
  const auto* info = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
    &m_snap_namespace);
  // 非镜像同步快照或孤立快照跳过附加状态删除。
  if (info == nullptr || info->is_orphan()) {
    release_snap_id();
    return;
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  auto ctx = create_context_callback<
    SnapshotRemoveRequest<I>,
    &SnapshotRemoveRequest<I>::handle_remove_image_state>(this);
  // 由子请求按快照号定位并删除镜像状态对象。
  auto req = mirror::snapshot::RemoveImageStateRequest<I>::create(
    &image_ctx, m_snap_id, ctx);
  // 等待状态清理结束后再回收编号。
  req->send();
}

// 将附加状态缺失视作清理目标已达成。
template <typename I>
void SnapshotRemoveRequest<I>::handle_remove_image_state(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  if (r < 0) {
    lderr(cct) << "failed to remove image state: " << cpp_strerror(r)
               << dendl;
    // 仅其他错误中止流程并保留快照编号。
    if (r != -ENOENT) {
      this->complete(r);
      return;
    }
  }

  // 附加状态已删除或不存在，继续数据池清理。
  release_snap_id();
}

// 尽可能先释放数据池编号再删除元数据池中的快照记录。
template <typename I>
void SnapshotRemoveRequest<I>::release_snap_id() {
  I &image_ctx = this->m_image_ctx;

  // 数据池上下文不可用时跳过编号回收，仍尝试移除头部记录。
  if (!image_ctx.data_ctx.is_valid()) {
    remove_snap();
    return;
  }

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "snap_name=" << m_snap_name << ", "
                << "snap_id=" << m_snap_id << dendl;

  // 提交前绑定编号释放结果的接收入口。
  auto aio_comp = create_rados_callback<
    SnapshotRemoveRequest<I>,
    &SnapshotRemoveRequest<I>::handle_release_snap_id>(this);
  // 在数据池异步移除自管理快照，随后释放本地完成句柄。
  image_ctx.data_ctx.aio_selfmanaged_snap_remove(m_snap_id, aio_comp);
  aio_comp->release();
}

// 判断数据池是否已不再保留该编号。
template <typename I>
void SnapshotRemoveRequest<I>::handle_release_snap_id(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 编号已不存在可继续，其他错误保留头部记录并返回。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to release snap id: " << cpp_strerror(r) << dendl;
    this->complete(r);
    return;
  }

  // 编号处理完毕才进入最终头部删除。
  remove_snap();
}

// 按格式构造最终删除操作，区别于之前的回收站变更。
template <typename I>
void SnapshotRemoveRequest<I>::remove_snap() {
  I &image_ctx = this->m_image_ctx;

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  librados::ObjectWriteOperation op;
  // 旧格式用原名称定位头部快照。
  if (image_ctx.old_format) {
    cls_client::old_snapshot_remove(&op, m_snap_name);
  } else {
    // 新格式使用编号，不依赖移入回收站后的名称。
    cls_client::snapshot_remove(&op, m_snap_id);
  }

  // 只有头部回调能决定是否移除本地记录。
  auto aio_comp = create_rados_callback<
    SnapshotRemoveRequest<I>,
    &SnapshotRemoveRequest<I>::handle_remove_snap>(this);
  // 在元数据池提交删除，成功投递后释放完成句柄引用。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, aio_comp, &op);
  ceph_assert(r == 0);
  aio_comp->release();
}

// 以最终头部结果决定是否同步本地索引。
template <typename I>
void SnapshotRemoveRequest<I>::handle_remove_snap(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // 此处连记录不存在也作为失败返回，不主动回建已清理的资源。
  if (r < 0) {
    lderr(cct) << "failed to remove snapshot: " << cpp_strerror(r) << dendl;
    this->complete(r);
    return;
  }

  // 先移除本地记录，避免完成通知后仍按原名称查到快照。
  remove_snap_context();
  // 由通用完成入口继续处理可能存在的日志结束事件。
  this->complete(0);
}

// 仅清除本地快照索引，此处没有重建数据写上下文。
template <typename I>
void SnapshotRemoveRequest<I>::remove_snap_context() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  // 镜像写锁覆盖编号列表、快照信息和复合名称索引的同步删除。
  std::unique_lock image_locker{image_ctx.image_lock};
  image_ctx.rm_snap(m_snap_namespace, m_snap_name, m_snap_id);
}

// 检查除删除目标以外是否还有快照指向指定父快照。
template <typename I>
int SnapshotRemoveRequest<I>::scan_for_parents(
    cls::rbd::ParentImageSpec &pspec) {
  I &image_ctx = this->m_image_ctx;
  // 依赖调用方持锁，使遍历与前面对当前版本的比较一致。
  ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));

  // 池编号为负一表示无有效父镜像，不能触发父端摘除。
  if (pspec.pool_id != -1) {
    std::map<uint64_t, SnapInfo>::iterator it;
    // 遍历所有快照记录，只需找到一个额外引用即可停止。
    for (it = image_ctx.snap_info.begin();
         it != image_ctx.snap_info.end(); ++it) {
      // skip our snap id (if checking base image, CEPH_NOSNAP won't match)
      // 排除本次将移除的记录，避免它自身阻止清理。
      if (it->first == m_snap_id) {
        continue;
      }
      // 比较完整父标识，区分同一镜像的不同父快照。
      if (it->second.parent.spec == pspec) {
        break;
      }
    }
    // 有效父标识遍历到底仍未命中才向调用者报告无其他引用。
    if (it == image_ctx.snap_info.end()) {
      return -ENOENT;
    }
  }
  // 已找到引用或根本没有有效父标识时都无需摘除。
  return 0;
}

} // namespace operation
} // namespace librbd

template class librbd::operation::SnapshotRemoveRequest<librbd::ImageCtx>;
