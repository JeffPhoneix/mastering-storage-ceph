// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/SnapshotRenameRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::SnapshotRenameRequest: "

namespace librbd {
namespace operation {

namespace {

template <typename I>
std::ostream& operator<<(std::ostream& os,
                         const typename SnapshotRenameRequest<I>::State& state) {
  switch(state) {
  case SnapshotRenameRequest<I>::STATE_RENAME_SNAP:
    os << "RENAME_SNAP";
    break;
  }
  return os;
}

} // anonymous namespace

// 将源编号与目标名称保留到日志和异步头部阶段。
template <typename I>
SnapshotRenameRequest<I>::SnapshotRenameRequest(I &image_ctx,
						Context *on_finish,
						uint64_t snap_id,
						const std::string &snap_name)
  : Request<I>(image_ctx, on_finish), m_snap_id(snap_id),
    m_snap_name(snap_name), m_state(STATE_RENAME_SNAP) {
}

// 从镜像快照索引补取日志所需的源名称。
template <typename I>
journal::Event SnapshotRenameRequest<I>::create_event(uint64_t op_tid) const {
  I &image_ctx = this->m_image_ctx;
  // 调用者持有镜像锁，读取索引期间本地记录不会被替换。
  ceph_assert(ceph_mutex_is_locked(image_ctx.image_lock));

  std::string src_snap_name;
  // 用源编号查找记录，避免把目标名称当成查找键。
  auto snap_info_it = image_ctx.snap_info.find(m_snap_id);
  // 索引缺项时保留空源名，此处不提前拒绝请求。
  if (snap_info_it != image_ctx.snap_info.end()) {
    src_snap_name = snap_info_it->second.name;
  }

  // 将事务号、稳定编号和名称变化一起交给日志。
  return journal::SnapRenameEvent(op_tid, m_snap_id, src_snap_name,
                                  m_snap_name);
}

// 进入单阶段的快照头部修改。
template <typename I>
void SnapshotRenameRequest<I>::send_op() {
  // 名称冲突仍可能发生，实际结果由头部回调确定。
  send_rename_snap();
}

// 保留重命名的原始错误码并结束状态机。
template <typename I>
bool SnapshotRenameRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": state=" << m_state << ", "
                << "r=" << r << dendl;
  // 失败无需发起其他补偿操作。
  if (r < 0) {
    // 目标重名单独记录，仍向上层返回已存在错误。
    if (r == -EEXIST) {
      ldout(cct, 1) << "snapshot already exists" << dendl;
    } else {
      lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
    }
  }
  // 由基类接手结束事件和请求回收。
  return true;
}

// 根据镜像格式选择兼容的头部重命名方法。
template <typename I>
void SnapshotRenameRequest<I>::send_rename_snap() {
  I &image_ctx = this->m_image_ctx;
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));
  // 在已有所有权锁内取得镜像读锁，保护格式选择和头部提交。
  std::shared_lock image_locker{image_ctx.image_lock};

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  librados::ObjectWriteOperation op;
  // 旧格式走专用快照表更新方法。
  if (image_ctx.old_format) {
    cls_client::old_snapshot_rename(&op, m_snap_id, m_snap_name);
  } else {
    // 新格式按源编号定位待改名的记录。
    cls_client::snapshot_rename(&op, m_snap_id, m_snap_name);
  }

  // 使用通用完成回调，将实际结果送到完成判断。
  librados::AioCompletion *rados_completion = this->create_callback_completion();
  // 只提交元数据修改，本请求不直接重建本地名称索引。
  int r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid,
                                       rados_completion, &op);
  // 提交成功后释放本地句柄引用，操作结果仍由回调报告。
  ceph_assert(r == 0);
  rados_completion->release();
}

} // namespace operation
} // namespace librbd

template class librbd::operation::SnapshotRenameRequest<librbd::ImageCtx>;
