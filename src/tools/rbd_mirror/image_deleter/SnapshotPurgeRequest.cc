// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_deleter/SnapshotPurgeRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/journal/Policy.h"
#include "tools/rbd_mirror/image_deleter/Types.h"

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_deleter::SnapshotPurgeRequest: " \
                           << this << " " << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_deleter {

using librbd::util::create_context_callback;

// 清理请求从重新打开回收站镜像开始，不复用重放器的镜像上下文。
template <typename I>
void SnapshotPurgeRequest<I>::send() {
  open_image();
}

// 为修改非主镜像的快照准备独立上下文。
template <typename I>
void SnapshotPurgeRequest<I>::open_image() {
  dout(10) << dendl;
  // 按本地标识打开当前版本，不指定快照，也不请求只读打开。
  m_image_ctx = I::create("", m_image_id, nullptr, m_io_ctx, false);

  // ensure non-primary images can be modified
  // 只移除非主角色带来的只读限制，保留其他只读原因。
  m_image_ctx->read_only_mask &= ~librbd::IMAGE_READ_ONLY_FLAG_NON_PRIMARY;

  {
    // 在镜像写锁内替换日志策略，避免打开流程读到旧策略。
    std::unique_lock image_locker{m_image_ctx->image_lock};
    // 清理不打开日志，也不在获取独占锁时分配日志标签。
    m_image_ctx->set_journal_policy(new JournalPolicy());
  }

  // 把打开结果交回当前请求，成功前不能读取快照表。
  Context *ctx = create_context_callback<
    SnapshotPurgeRequest<I>, &SnapshotPurgeRequest<I>::handle_open_image>(
      this);
  // 跳过父镜像的打开，本轮只枚举目标镜像自身的快照。
  m_image_ctx->state->open(librbd::OPEN_FLAG_SKIP_OPEN_PARENT, ctx);
}

// 区分未能打开和已打开后失败，两者的关闭责任不同。
template <typename I>
void SnapshotPurgeRequest<I>::handle_open_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 打开失败时没有可供本请求关闭的镜像，直接向外层报错。
  if (r < 0) {
    derr << "failed to open image '" << m_image_id << "': " << cpp_strerror(r)
         << dendl;
    // 丢弃失败路径上的上下文指针，避免再次关闭。
    m_image_ctx = nullptr;

    finish(r);
    return;
  }

  // 确认镜像已打开后再访问其独占锁对象。
  acquire_lock();
}

// 用进程内的所有权读锁保护独占锁指针，跨客户端取锁另行异步完成。
template <typename I>
void SnapshotPurgeRequest<I>::acquire_lock() {
  dout(10) << dendl;

  // 检查和提交取锁请求期间阻止关闭路径替换独占锁指针。
  m_image_ctx->owner_lock.lock_shared();
  // 未配置独占锁对象时无需等待所有权回调。
  if (m_image_ctx->exclusive_lock == nullptr) {
    // 先释放本地读锁，后续快照操作还要自行获取它。
    m_image_ctx->owner_lock.unlock_shared();

    // 即使没有独占锁对象，也要逐个核对快照保护状态。
    start_snap_unprotect();
    return;
  }

  // 提交镜像独占锁申请，是否获准由回调判断。
  m_image_ctx->exclusive_lock->acquire_lock(create_context_callback<
    SnapshotPurgeRequest<I>, &SnapshotPurgeRequest<I>::handle_acquire_lock>(
      this));
  // 提交后立即放开本地读锁，不跨异步等待持有。
  m_image_ctx->owner_lock.unlock_shared();
}

// 取锁成功才开始枚举，失败则经关闭路径返回原错误。
template <typename I>
void SnapshotPurgeRequest<I>::handle_acquire_lock(int r) {
  dout(10) << "r=" << r << dendl;

  // 没有取得所有权时不能继续修改快照。
  if (r < 0) {
    derr << "failed to acquire exclusive lock: " << cpp_strerror(r) << dendl;
    // 先保存取锁错误，防止关闭结果覆盖它。
    m_ret_val = r;
    close_image();
    return;
  }

  // 从取得所有权后的镜像视图提取快照列表。
  start_snap_unprotect();
}

// 固定本轮标识列表，避免删除时直接遍历会变化的镜像缓存。
template <typename I>
void SnapshotPurgeRequest<I>::start_snap_unprotect() {
  dout(10) << dendl;

  {
    // 用镜像读锁隔开刷新对快照列表的改写。
    std::shared_lock image_locker{m_image_ctx->image_lock};
    m_snaps = m_image_ctx->snaps;
  }
  // 释放读锁后再查首个目标，后续每次只处理一项。
  snap_unprotect();
}

// 按列表末项查出操作所需的命名空间、名称和保护状态。
template <typename I>
void SnapshotPurgeRequest<I>::snap_unprotect() {
  // 初始列表为空或已全部弹出时都经关闭路径完成。
  if (m_snaps.empty()) {
    close_image();
    return;
  }

  // 保留末项直至删除回调成功，解除保护本身不推进列表。
  librados::snap_t snap_id = m_snaps.back();
  // 在同一读锁区间查三项属性，避免刷新在查询之间替换快照信息。
  m_image_ctx->image_lock.lock_shared();
  // 先按标识解析命名空间，避免仅凭同名快照选择目标。
  int r = m_image_ctx->get_snap_namespace(snap_id, &m_snap_namespace);
  // 标识已无法解析时先解锁，再保留查询错误并关闭。
  if (r < 0) {
    m_image_ctx->image_lock.unlock_shared();

    derr << "failed to get snap namespace: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  // 从同一份快照表取得操作接口要求的名称。
  r = m_image_ctx->get_snap_name(snap_id, &m_snap_name);
  // 查名失败不能沿用上一轮的名称，释放读锁后中止。
  if (r < 0) {
    m_image_ctx->image_lock.unlock_shared();

    derr << "failed to get snap name: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  bool is_protected;
  // 检查当前标识是否处于受保护状态。
  r = m_image_ctx->is_snap_protected(snap_id, &is_protected);
  // 查询失败不能按无保护处理，先解锁再带错关闭。
  if (r < 0) {
    m_image_ctx->image_lock.unlock_shared();

    derr << "failed to get snap protection status: " << cpp_strerror(r)
         << dendl;
    m_ret_val = r;
    close_image();
    return;
  }
  // 已复制所需属性，异步修改期间不占用镜像读锁。
  m_image_ctx->image_lock.unlock_shared();

  // 未受保护的快照省去解除保护请求。
  if (!is_protected) {
    snap_remove();
    return;
  }

  dout(10) << "snap_id=" << snap_id << ", "
           << "snap_namespace=" << m_snap_namespace << ", "
           << "snap_name=" << m_snap_name << dendl;

  // 为解除保护重新检查独占锁是否仍接受操作。
  auto finish_op_ctx = start_lock_op(&r);
  // 登记失败说明当前不能执行修改，保留锁层错误并关闭。
  if (finish_op_ctx == nullptr) {
    derr << "lost exclusive lock" << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  // 保存结束操作的回调，处理完解除保护的结果后再调用。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      // 先根据业务结果决定删除还是关闭，再结束本次在途计数。
      handle_snap_unprotect(r);
      // 这里的零仅用于结束在途操作，业务错误已由上一步处理。
      finish_op_ctx->complete(0);
    });
  // 按操作接口约定持有所有权读锁提交，回调时无需沿用此锁。
  std::shared_lock owner_locker{m_image_ctx->owner_lock};
  // 向本地操作层提交指定命名空间和名称的解除保护请求。
  m_image_ctx->operations->execute_snap_unprotect(
    m_snap_namespace, m_snap_name.c_str(), ctx);
}

// 解除保护成功后同步本地缓存，使紧接着的删除能看到新状态。
template <typename I>
void SnapshotPurgeRequest<I>::handle_snap_unprotect(int r) {
  dout(10) << "r=" << r << dendl;

  // 快照仍被使用时保留忙错误，让外层选择较短的重试间隔。
  if (r == -EBUSY) {
    dout(10) << "snapshot in-use" << dendl;
    m_ret_val = r;
    close_image();
    return;
  // 其他错误同样停止本轮，不能继续删除受保护的快照。
  } else if (r < 0) {
    derr << "failed to unprotect snapshot: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  {
    // avoid the need to refresh to delete the newly unprotected snapshot
    // 这里实际持有共享锁，能隔开独占刷新，但不排斥其他共享读者。
    std::shared_lock image_locker{m_image_ctx->image_lock};
    // 解除保护期间尚未弹出末项，用原标识重新定位缓存。
    librados::snap_t snap_id = m_snaps.back();
    auto snap_info_it = m_image_ctx->snap_info.find(snap_id);
    // 仅改写仍存在的条目，避免重新插入已消失的快照。
    if (snap_info_it != m_image_ctx->snap_info.end()) {
      snap_info_it->second.protection_status =
        RBD_PROTECTION_STATUS_UNPROTECTED;
    }
  }

  // 不额外发起刷新，直接尝试删除这一项。
  snap_remove();
}

// 删除是独立的异步操作，即使刚解除保护也要再次登记。
template <typename I>
void SnapshotPurgeRequest<I>::snap_remove() {
  librados::snap_t snap_id = m_snaps.back();
  dout(10) << "snap_id=" << snap_id << ", "
           << "snap_namespace=" << m_snap_namespace << ", "
           << "snap_name=" << m_snap_name << dendl;

  int r;
  // 重新检查所有权，覆盖两次提交之间锁状态变化的情形。
  auto finish_op_ctx = start_lock_op(&r);
  // 锁层拒绝时不弹出标识，带错关闭镜像。
  if (finish_op_ctx == nullptr) {
    derr << "lost exclusive lock" << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  // 让独占锁跟踪本次删除，直到删除结果处理完毕。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      // 先推进下一项或发起关闭，再归还当前操作的在途计数。
      handle_snap_remove(r);
      finish_op_ctx->complete(0);
    });
  // 在所有权读锁保护下向操作层提交当前快照的删除请求。
  std::shared_lock owner_locker{m_image_ctx->owner_lock};
  m_image_ctx->operations->execute_snap_remove(
    m_snap_namespace, m_snap_name.c_str(), ctx);
}

// 删除回调是本轮唯一推进待删列表的位置。
template <typename I>
void SnapshotPurgeRequest<I>::handle_snap_remove(int r) {
  dout(10) << "r=" << r << dendl;

  // 仍在使用时停止本轮，已成功删除的快照不会回滚。
  if (r == -EBUSY) {
    dout(10) << "snapshot in-use" << dendl;
    m_ret_val = r;
    close_image();
    return;
  // 其他删除失败也经关闭路径上报，不能跳过失败项。
  } else if (r < 0) {
    derr << "failed to remove snapshot: " << cpp_strerror(r) << dendl;
    m_ret_val = r;
    close_image();
    return;
  }

  // 删除已获成功应答，弹出当前项并回到保护检查。
  m_snaps.pop_back();
  snap_unprotect();
}

// 把清空列表和中途失败两条路径汇入异步关闭。
template <typename I>
void SnapshotPurgeRequest<I>::close_image() {
  dout(10) << dendl;

  // 由镜像状态机收尾，等关闭回调再完成外层请求。
  m_image_ctx->state->close(create_context_callback<
    SnapshotPurgeRequest<I>,
    &SnapshotPurgeRequest<I>::handle_close_image>(this));
}

// 关闭后清空借用指针，并把关闭结果交给统一错误选择逻辑。
template <typename I>
void SnapshotPurgeRequest<I>::handle_close_image(int r) {
  dout(10) << "r=" << r << dendl;

  m_image_ctx = nullptr;

  // 仅在没有更早业务错误时，关闭失败才成为最终错误。
  if (r < 0) {
    derr << "failed to close: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }
  // 关闭成功也可能仍有需要上报的快照操作错误。
  finish(0);
}

// 优先返回触发关闭的错误，保留外层识别忙状态的能力。
template <typename I>
void SnapshotPurgeRequest<I>::finish(int r) {
  // 取锁、查询或修改失败时已保存负值。
  if (m_ret_val < 0) {
    r = m_ret_val;
  }

  // 通知外层继续删除或重试，随后释放本次请求。
  m_on_finish->complete(r);
  delete this;
}

// 无论是否启用独占锁，登记成功后调用方都要执行一次结束回调。
template <typename I>
Context *SnapshotPurgeRequest<I>::start_lock_op(int* r) {
  // 保护独占锁指针直到在途登记结束。
  std::shared_lock owner_locker{m_image_ctx->owner_lock};
  // 没有独占锁时返回空操作回调，调用点仍可无条件完成它。
  if (m_image_ctx->exclusive_lock == nullptr) {
    return new LambdaContext([](int r) {});
  }
  // 锁层接受时增加在途计数，否则写入错误并返回空指针。
  return m_image_ctx->exclusive_lock->start_op(r);
}

} // namespace image_deleter
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_deleter::SnapshotPurgeRequest<librbd::ImageCtx>;
