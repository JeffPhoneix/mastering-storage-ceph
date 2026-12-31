// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/object_map/SnapshotRollbackRequest.h"
#include "common/dout.h"
#include "librbd/ImageCtx.h"
#include "librbd/ObjectMap.h"
#include "librbd/object_map/InvalidateRequest.h"
#include "cls/lock/cls_lock_client.h"

#include <iostream>
#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::object_map::SnapshotRollbackRequest: "

namespace librbd {
namespace object_map {

namespace {

std::ostream& operator<<(std::ostream& os,
                         const SnapshotRollbackRequest::State& state) {
  switch(state) {
  case SnapshotRollbackRequest::STATE_READ_MAP:
    os << "READ_MAP";
    break;
  case SnapshotRollbackRequest::STATE_INVALIDATE_MAP:
    os << "INVALIDATE_MAP";
    break;
  case SnapshotRollbackRequest::STATE_WRITE_MAP:
    os << "WRITE_MAP";
    break;
  default:
    os << "UNKNOWN (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return os;
}

} // anonymous namespace

// 从目标快照读取完整映射，供后续覆盖可写头。
void SnapshotRollbackRequest::send() {
  // 先取得源字节，读取失败时不会发起覆盖写。
  send_read_map();
}

// 按刚完成的阶段分派结果，返回真才允许基类通知调用方并销毁请求。
bool SnapshotRollbackRequest::should_complete(int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": state=" << m_state << ", "
                << "r=" << r << dendl;
  // 只保存首次错误，避免源映射失效操作的结果覆盖读错。
  if (r < 0 && m_ret_val == 0) {
    m_ret_val = r;
  }

  // 默认还有异步操作待完成，读阶段启动下一步后保持请求存活。
  bool finished = false;
  switch (m_state) {
  // 读取回调决定是否有可复制的映射内容。
  case STATE_READ_MAP:
    // 包括源对象不存在在内的读错都会先触发源快照失效。
    if (r < 0) {
      // invalidate the snapshot object map
      // 先处理读不出的源快照，再让基类判断可写头是否也要失效。
      send_invalidate_map();
    } else {
      // 读取成功便直接复制原始编码，不在这里逐项解码。
      send_write_map();
    }
    break;
  // 源失效回调和此后可能到来的可写头失效回调都经过此分支。
  case STATE_INVALIDATE_MAP:
    // invalidate the HEAD object map as well
    // 首次读错驱动基类判断是否让可写头失效，最终过滤返回码时用的是当次回调结果。
    finished = Request::should_complete(m_ret_val);
    break;
  // 写入后若又发起失效请求，后续回调仍从此分支进入基类。
  case STATE_WRITE_MAP:
    // 交给基类处理写结果，包括按配置直接结束超时或尝试标记可写头无效。
    finished = Request::should_complete(r);
    break;
  default:
    // 没有可接收该回调的合法阶段，不能继续猜测写入进度。
    ceph_abort();
    break;
  }
  // 返回假时由已提交的子操作再次触发完成判断。
  return finished;
}

// 把快照映射对象的完整内容读入请求私有缓冲区。
void SnapshotRollbackRequest::send_read_map() {
  // 派生类保存的是源快照号，基类的目标始终是可写头。
  std::string snap_oid(ObjectMap<>::object_map_name(m_image_ctx.id, m_snap_id));

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_oid=" << snap_oid
                << dendl;
  // 提交前登记读阶段，确保回调按源读取结果分流。
  m_state = STATE_READ_MAP;

  librados::ObjectReadOperation op;
  // 从字节偏移零读到对象末尾，长度零在这里表示读取全部内容。
  op.read(0, 0, NULL, NULL);

  // 通过通用完成回调重新进入阶段判断。
  librados::AioCompletion *rados_completion = create_callback_completion();
  // 在元数据池读取源对象，响应保留到覆盖写提交。
  int r = m_image_ctx.md_ctx.aio_operate(snap_oid, rados_completion, &op,
                                         &m_read_bl);
  // 断言只检查读操作已提交，实际读错由状态机接收。
  ceph_assert(r == 0);
  // 释放发起方引用，回调仍可访问请求中的缓冲区。
  rados_completion->release();
}

// 将刚读出的完整快照映射覆盖到可写头对象。
void SnapshotRollbackRequest::send_write_map() {
  // 提交期间共享持有所有权锁，阻止本地所有权状态被独占修改。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};

  CephContext *cct = m_image_ctx.cct;
  // 以可写头标识构造目的对象名，保留源快照对象。
  std::string snap_oid(ObjectMap<>::object_map_name(m_image_ctx.id,
                                                    CEPH_NOSNAP));
  ldout(cct, 5) << this << " " << __func__ << ": snap_oid=" << snap_oid
                << dendl;
  // 先切到写阶段，使写错直接进入基类的目标失效判断。
  m_state = STATE_WRITE_MAP;

  librados::ObjectWriteOperation op;
  // 在同一远端操作中先验证映射排他锁，失锁时阻止覆盖。
  rados::cls::lock::assert_locked(&op, RBD_LOCK_NAME, ClsLockType::EXCLUSIVE, "", "");
  // 整对象替换同时截去旧映射可能多出的尾部。
  op.write_full(m_read_bl);

  // 写完成后由状态机判断是否还要等待失效操作。
  librados::AioCompletion *rados_completion = create_callback_completion();
  // 这里只提交映射写入，数据对象回滚由上层收到成功通知后启动。
  int r = m_image_ctx.md_ctx.aio_operate(snap_oid, rados_completion, &op);
  ceph_assert(r == 0);
  // 交还完成句柄引用，所有权读锁随函数返回释放。
  rados_completion->release();
}

// 读失败后先请求将源快照的对象映射标为无效。
void SnapshotRollbackRequest::send_invalidate_map() {
  // 先读锁所有权再写锁镜像，满足子请求检查并修改快照标志的条件。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  std::unique_lock image_locker{m_image_ctx.image_lock};

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
  // 记录正在等待失效结果，以免回调被当成新一次读取。
  m_state = STATE_INVALIDATE_MAP;

  // 使用源快照号和非强制模式，借完成上下文回到当前请求。
  InvalidateRequest<> *req = new InvalidateRequest<>(m_image_ctx, m_snap_id,
                                                     false,
                                                     create_callback_context());
  // 子请求自行处理已失效的情形，需要时把标志写入镜像头。
  req->send();
}

} // namespace object_map
} // namespace librbd
