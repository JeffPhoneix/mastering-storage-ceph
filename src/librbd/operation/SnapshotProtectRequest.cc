// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/SnapshotProtectRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::SnapshotProtectRequest: "

namespace librbd {
namespace operation {

namespace {

template <typename I>
std::ostream& operator<<(std::ostream& os,
                         const typename SnapshotProtectRequest<I>::State& state) {
  switch(state) {
  case SnapshotProtectRequest<I>::STATE_PROTECT_SNAP:
    os << "PROTECT_SNAP";
    break;
  }
  return os;
}

} // anonymous namespace

// 保存待保护快照的复合名称，实际编号在发送时解析。
template <typename I>
SnapshotProtectRequest<I>::SnapshotProtectRequest(I &image_ctx,
                                                  Context *on_finish,
						  const cls::rbd::SnapshotNamespace &snap_namespace,
						  const std::string &snap_name)
  : Request<I>(image_ctx, on_finish), m_snap_namespace(snap_namespace),
    m_snap_name(snap_name), m_state(STATE_PROTECT_SNAP) {
}

// 在基类日志阶段后启动保护请求。
template <typename I>
void SnapshotProtectRequest<I>::send_op() {
  // 将状态复查和异步提交交给同一入口。
  send_protect_snap();
}

// 保护请求只完成一次，不把已受保护转换为成功。
template <typename I>
bool SnapshotProtectRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": state=" << m_state << ", "
                << "r=" << r << dendl;
  // 失败只影响错误报告，不改变完成判断。
  if (r < 0) {
    // 已保护的忙错误与其他失败分开记录，返回码仍向上传递。
    if (r == -EBUSY) {
      ldout(cct, 1) << "snapshot is already protected" << dendl;
    } else {
      lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
    }
  }
  // 无论结果如何均进入基类的日志和资源收尾。
  return true;
}

// 在所有权锁下区分同步校验失败和已提交的异步操作。
template <typename I>
void SnapshotProtectRequest<I>::send_protect_snap() {
  I &image_ctx = this->m_image_ctx;
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 校验通过时函数内部已安排头部完成回调。
  int r = verify_and_send_protect_snap();
  // 本地拒绝时没有远端回调，改由工作队列异步结束。
  if (r < 0) {
    this->async_complete(r);
    return;
  }
}

// 在同一镜像读锁内检查分层能力、解析快照并提交状态更新。
template <typename I>
int SnapshotProtectRequest<I>::verify_and_send_protect_snap() {
  I &image_ctx = this->m_image_ctx;
  // 防止本地快照索引在名称查找和保护检查之间变化。
  std::shared_lock image_locker{image_ctx.image_lock};

  CephContext *cct = image_ctx.cct;
  // 未启用分层特性时拒绝保护操作。
  if ((image_ctx.features & RBD_FEATURE_LAYERING) == 0) {
    lderr(cct) << "image must support layering" << dendl;
    return -ENOSYS;
  }

  // 按命名空间和名称查找当前快照编号。
  uint64_t snap_id = image_ctx.get_snap_id(m_snap_namespace, m_snap_name);
  // 无快照哨兵在这里表示目标已不存在。
  if (snap_id == CEPH_NOSNAP) {
    return -ENOENT;
  }

  bool is_protected;
  // 读取该编号对应记录的保护状态。
  int r = image_ctx.is_snap_protected(snap_id, &is_protected);
  // 查询失败时不能依据输出参数决定是否更新。
  if (r < 0) {
    return r;
  }

  // 已经受保护的快照返回忙错误，避免重复提交。
  if (is_protected) {
    return -EBUSY;
  }

  librados::ObjectWriteOperation op;
  // 头部更新使用刚解析的编号，将状态设为受保护。
  cls_client::set_protection_status(&op, snap_id,
                                    RBD_PROTECTION_STATUS_PROTECTED);

  // 由通用完成回调接收对象类实际返回值。
  librados::AioCompletion *rados_completion =
    this->create_callback_completion();
  // 向元数据池提交变更，此处不直接修改本地快照记录。
  r = image_ctx.md_ctx.aio_operate(image_ctx.header_oid, rados_completion,
                                     &op);
  // 释放提交方的句柄引用，返回零仅表示提交成功。
  ceph_assert(r == 0);
  rados_completion->release();
  return 0;
}

} // namespace operation
} // namespace librbd

template class librbd::operation::SnapshotProtectRequest<librbd::ImageCtx>;
