// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/rbd/cls_rbd_types.h"
#include "librbd/Operations.h"
#include "common/Cond.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "osdc/Striper.h"

#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/ImageWatcher.h"
#include "librbd/ObjectMap.h"
#include "librbd/Types.h"
#include "librbd/Utils.h"
#include "librbd/api/Config.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/Utils.h"
#include "librbd/journal/DisabledPolicy.h"
#include "librbd/journal/StandardPolicy.h"
#include "librbd/operation/DisableFeaturesRequest.h"
#include "librbd/operation/EnableFeaturesRequest.h"
#include "librbd/operation/FlattenRequest.h"
#include "librbd/operation/MetadataRemoveRequest.h"
#include "librbd/operation/MetadataSetRequest.h"
#include "librbd/operation/MigrateRequest.h"
#include "librbd/operation/ObjectMapIterate.h"
#include "librbd/operation/RebuildObjectMapRequest.h"
#include "librbd/operation/RenameRequest.h"
#include "librbd/operation/ResizeRequest.h"
#include "librbd/operation/SnapshotCreateRequest.h"
#include "librbd/operation/SnapshotProtectRequest.h"
#include "librbd/operation/SnapshotRemoveRequest.h"
#include "librbd/operation/SnapshotRenameRequest.h"
#include "librbd/operation/SnapshotRollbackRequest.h"
#include "librbd/operation/SnapshotUnprotectRequest.h"
#include "librbd/operation/SnapshotLimitRequest.h"
#include "librbd/operation/SparsifyRequest.h"
#include <set>
#include <shared_mutex> // for std::shared_lock
#include <boost/bind/bind.hpp>
#include <boost/scope_exit.hpp>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::Operations: "

namespace librbd {

using namespace boost::placeholders;

namespace {

std::ostream &operator<<(std::ostream &out, const Operation &op) {
  switch (op) {
  case OPERATION_CHECK_OBJECT_MAP:
    out << "check object map";
    break;
  case OPERATION_FLATTEN:
    out << "flatten";
    break;
  case OPERATION_METADATA_UPDATE:
    out << "metadata update";
    break;
  case OPERATION_MIGRATE:
    out << "migrate";
    break;
  case OPERATION_REBUILD_OBJECT_MAP:
    out << "rebuild object map";
    break;
  case OPERATION_RENAME:
    out << "rename";
    break;
  case OPERATION_RESIZE:
    out << "resize";
    break;
  case OPERATION_SNAP_CREATE:
    out << "snap create";
    break;
  case OPERATION_SNAP_PROTECT:
    out << "snap protect";
    break;
  case OPERATION_SNAP_REMOVE:
    out << "snap remove";
    break;
  case OPERATION_SNAP_RENAME:
    out << "snap rename";
    break;
  case OPERATION_SNAP_ROLLBACK:
    out << "snap rollback";
    break;
  case OPERATION_SNAP_UNPROTECT:
    out << "snap unprotect";
    break;
  case OPERATION_SPARSIFY:
    out << "sparsify";
    break;
  case OPERATION_UPDATE_FEATURES:
    out << "update features";
    break;
  default:
    ceph_abort();
    break;
  }
  return out;
}

// 复用一个回调先接收变更结果，成功后再接收镜像头更新通知的结果。
template <typename I>
struct C_NotifyUpdate : public Context {
  // 借用发起变更的镜像来标记本地状态并通知其他观察者。
  I &image_ctx;
  // 保存外层完成回调，两个阶段合计只向它交付一次结果。
  Context *on_finish;
  // 初值表示尚在等待业务结果，置位后返回码来自通知阶段。
  bool notified = false;

  // 构造时只接管收尾工作，发送通知要等实际变更成功。
  C_NotifyUpdate(I &image_ctx, Context *on_finish)
    : image_ctx(image_ctx), on_finish(on_finish) {
  }

  // 首次成功时保留自身供通知回调使用，终态才由基类调用 finish 并释放。
  void complete(int r) override {
    CephContext *cct = image_ctx.cct;
    // 已发出通知后不能再次发送，否则同一回调会循环触发。
    if (notified) {
      // 对端未及时确认不撤销已成功的变更，向上层返回成功。
      if (r == -ETIMEDOUT) {
        // don't fail the op if a peer fails to get the update notification
        lderr(cct) << "update notification timed-out" << dendl;
        r = 0;
      // 旧格式改名可能使原头对象消失，此处也允许通知缺失。
      } else if (r == -ENOENT) {
        // don't fail if header is missing (e.g. v1 image rename)
        ldout(cct, 5) << "update notification on missing header" << dendl;
        r = 0;
      // 其他通知错误仍交给调用方，此时变更本身已经成功。
      } else if (r < 0) {
        lderr(cct) << "update notification failed: " << cpp_strerror(r)
                   << dendl;
      }
      // 将通知阶段折算后的结果一次性交给基类收尾。
      Context::complete(r);
      return;
    }

    // 变更本身失败时原样返回，不能套用通知阶段的错误豁免。
    if (r < 0) {
      // op failed -- no need to send update notification
      Context::complete(r);
      return;
    }

    // 先切换阶段再传出自身，即使立即回调也能识别通知结果。
    notified = true;
    // 先在本地记录更新，再由观察者向镜像头发送通知。
    image_ctx.notify_update(this);
  }
  // 将最终状态传给等待者或外层调度回调。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 每轮按需刷新镜像并判定执行端，只有本地路径进入本实例的同类队列。
template <typename I>
struct C_InvokeAsyncRequest : public Context {
  /**
   * @verbatim
   *
   *               <start>
   *                  |
   *    . . . . . .   |   . . . . . . . . . . . . . . . . . .
   *    .         .   |   .                                 .
   *    .         v   v   v                                 .
   *    .       REFRESH_IMAGE (skip if not needed)          .
   *    .             |                                     .
   *    .             v                                     .
   *    .       ACQUIRE_LOCK (skip if exclusive lock        .
   *    .             |       disabled or has lock)         .
   *    .             |                                     .
   *    .   /--------/ \--------\   . . . . . . . . . . . . .
   *    .   |                   |   .
   *    .   v                   v   .
   *  LOCAL_REQUEST       REMOTE_REQUEST
   *        |                   |
   *        |                   |
   *        \--------\ /--------/
   *                  |
   *                  v
   *              <finish>
   *
   * @endverbatim
   */

  // 重试期间沿用同一个镜像上下文，每轮重新读取其锁状态。
  I &image_ctx;
  // 用于本地排队与归还执行资格，和独占锁策略的请求类型分开。
  Operation operation;
  // 交给独占锁策略判定当前能否接受这类变更。
  exclusive_lock::OperationRequestType request_type;
  // 为真时允许已选快照的视图通过检查，仍会拒绝只读镜像。
  bool permit_snapshot;
  // 保存带具体业务参数的本地入口，启动时补入完成回调。
  boost::function<void(Context*)> local;
  // 保存发给锁持有者的入口，重试复用已绑定的请求参数。
  boost::function<void(Context*)> remote;
  // 由最终结果唤醒调用者，中间的重试不会消费它。
  Context *on_finish;
  // 仅在对端不支持操作后要求下一次取锁主动请求接管。
  bool request_lock = false;

  // 复制两个执行入口，绑定在其中的进度引用仍由调用方维护。
  C_InvokeAsyncRequest(I &image_ctx, Operation operation,
                       exclusive_lock::OperationRequestType request_type,
                       bool permit_snapshot,
                       const boost::function<void(Context*)>& local,
                       const boost::function<void(Context*)>& remote,
                       Context *on_finish)
    : image_ctx(image_ctx), operation(operation), request_type(request_type),
      permit_snapshot(permit_snapshot), local(local), remote(remote),
      on_finish(on_finish) {
  }

  // 从刷新检查开始，首次发送和后续重试共用同一路径。
  void send() {
    send_refresh_image();
  }

  // 只在镜像状态标记为过期时等待刷新。
  void send_refresh_image() {
    // 本地状态仍可用时直接判断写权限和独占锁归属。
    if (!image_ctx.state->is_refresh_required()) {
      send_acquire_exclusive_lock();
      return;
    }

    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << __func__ << dendl;

    // 用独立回调将刷新结果送回当前请求，保留外层完成回调。
    Context *ctx = util::create_context_callback<
      C_InvokeAsyncRequest<I>,
      &C_InvokeAsyncRequest<I>::handle_refresh_image>(this);
    // 将后续取锁步骤延至镜像状态刷新结束。
    image_ctx.state->refresh(ctx);
  }

  // 刷新失败时终止本轮请求，避免按旧特性或旧视图选择执行端。
  void handle_refresh_image(int r) {
    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << __func__ << ": r=" << r << dendl;

    // 直接向外传递刷新错误，不进入业务重试分支。
    if (r < 0) {
      lderr(cct) << "failed to refresh image: " << cpp_strerror(r) << dendl;
      complete(r);
      return;
    }

    // 刷新可能改变独占锁配置，按新状态重新选择执行端。
    send_acquire_exclusive_lock();
  }

  // 在共享锁下检查视图和锁策略，区分直接执行、尝试取锁与主动接管。
  void send_acquire_exclusive_lock() {
    // context can complete before owner_lock is unlocked
    // 提前保存锁引用，后续同步完成可能已释放当前回调对象。
    ceph::shared_mutex &owner_lock(image_ctx.owner_lock);
    // 先稳定独占锁对象，再加镜像读锁核对所选快照。
    owner_lock.lock_shared();
    image_ctx.image_lock.lock_shared();
    // 只读一律拒绝，要求当前可写版本的请求也不能从快照视图启动。
    if (image_ctx.read_only ||
        (!permit_snapshot && image_ctx.snap_id != CEPH_NOSNAP)) {
      // 先逆序放锁再回报只读错误，允许完成路径重新进入镜像。
      image_ctx.image_lock.unlock_shared();
      owner_lock.unlock_shared();
      complete(-EROFS);
      return;
    }
    // 视图检查结束后只保留保护锁归属的共享锁。
    image_ctx.image_lock.unlock_shared();

    // 未启用独占锁时无需联系其他客户端，直接申请本地排队。
    if (image_ctx.exclusive_lock == nullptr) {
      send_local_request();
      owner_lock.unlock_shared();
      return;
    // 需要独占锁却没有观察者时无法协调变更，解锁后按只读返回。
    } else if (image_ctx.image_watcher == nullptr) {
      owner_lock.unlock_shared();
      complete(-EROFS);
      return;
    }

    // 持锁且策略接受当前请求才可跳过取锁流程。
    if (image_ctx.exclusive_lock->is_lock_owner() &&
        image_ctx.exclusive_lock->accept_request(request_type)) {
      send_local_request();
      owner_lock.unlock_shared();
      return;
    }

    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << __func__ << dendl;

    // 异步转交取锁结果，同时保留本次使用的独占锁引用。
    Context *ctx = util::create_async_context_callback(
      image_ctx, util::create_context_callback<
      C_InvokeAsyncRequest<I>,
      &C_InvokeAsyncRequest<I>::handle_acquire_exclusive_lock>(
        this, image_ctx.exclusive_lock));

    // 上轮远端拒绝此操作时改用主动取锁，避免再把同一操作发回去。
    if (request_lock) {
      // current lock owner doesn't support op -- try to perform
      // the action locally
      // 消耗本次接管标志，后续普通重试仍从尝试取锁开始。
      request_lock = false;
      image_ctx.exclusive_lock->acquire_lock(ctx);
    } else {
      // 首次只尝试获取，回调成功仍须核对实际持有者。
      image_ctx.exclusive_lock->try_acquire_lock(ctx);
    }
    // 取锁请求已经交出，等待期间不占用 owner_lock。
    owner_lock.unlock_shared();
  }

  // 取锁回调重新判断锁是否还存在以及本端是否已经持有。
  void handle_acquire_exclusive_lock(int r) {
    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << __func__ << ": r=" << r << dendl;

    // 保留被列入阻止名单的错误，其余取锁失败统一向调用者报告只读。
    if (r < 0) {
      complete(r == -EBLOCKLISTED ? -EBLOCKLISTED : -EROFS);
      return;
    }

    // context can complete before owner_lock is unlocked
    ceph::shared_mutex &owner_lock(image_ctx.owner_lock);
    // 异步间隔允许锁对象变化，重新持读锁再决定本地或远端。
    owner_lock.lock_shared();
    // 独占锁已撤销或已归本端时都走本地队列。
    if (image_ctx.exclusive_lock == nullptr ||
        image_ctx.exclusive_lock->is_lock_owner()) {
      send_local_request();
      owner_lock.unlock_shared();
      return;
    }

    // 仍由其他客户端持锁时在保护下发出代理请求。
    send_remote_request();
    owner_lock.unlock_shared();
  }

  // 在调用方持有 owner_lock 时把操作交给绑定的远端入口。
  void send_remote_request() {
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << __func__ << dendl;

    // 经工作队列回送结果，避免在发起通知的锁内直接重试。
    Context *ctx = util::create_async_context_callback(
      image_ctx, util::create_context_callback<
        C_InvokeAsyncRequest<I>,
        &C_InvokeAsyncRequest<I>::handle_remote_request>(this));
    // 此处只启动远端工作，结果由远端完成回调判定。
    remote(ctx);
  }

  // 根据对端能力及响应是否确定，选择接管、重试或结束。
  void handle_remote_request(int r) {
    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << __func__ << ": r=" << r << dendl;

    // 持锁端不支持时保留原请求参数，刷新后主动争取本地执行。
    if (r == -EOPNOTSUPP) {
      ldout(cct, 5) << operation << " not supported by current lock owner"
                    << dendl;
      request_lock = true;
      send_refresh_image();
      return;
    // 排除不支持、超时和重启后，即使远端返回普通错误也要标记本地状态待刷新。
    } else if (r != -ETIMEDOUT && r != -ERESTART) {
      image_ctx.state->handle_update_notification();

      // 把远端结果原样交回，标记更新并不等待实际刷新。
      complete(r);
      return;
    }

    ldout(cct, 5) << operation << " timed out notifying lock owner" << dendl;
    // 通知超时或收到重启信号时重新查验状态，不能据此推断远端未执行。
    send_refresh_image();
  }

  // 本地路径先排队，获得启动资格前不发起具体的镜像变更。
  void send_local_request() {
    auto ctx = new LambdaContext(
        [this](int r) {
          // 排队期间失去执行资格时先把重启信号传给后继，再重新选端。
          if (r == -ERESTART) {
            image_ctx.operations->finish_op(operation, r);
            send_refresh_image();
            return;
          }
          // 轮到本请求且无需重启才调用实际业务入口。
          execute_local_request();
        });

    // 将启动回调交给按操作种类维护的队列。
    image_ctx.operations->start_op(operation, ctx);
  }

  // 排队回调运行时原来的锁已可能释放，重新持读锁调用本地入口。
  void execute_local_request() {
    std::shared_lock owner_locker{image_ctx.owner_lock};

    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << __func__ << dendl;

    // 让本地完成结果异步返回，避免在业务入口的持锁栈上交接队列。
    Context *ctx = util::create_async_context_callback(
      image_ctx, util::create_context_callback<
        C_InvokeAsyncRequest<I>,
        &C_InvokeAsyncRequest<I>::handle_local_request>(this));
    // 传入本轮专用回调，外层等待者仍由调度请求持有。
    local(ctx);
  }

  // 本地业务结束后先交还执行资格，再决定是否重启。
  void handle_local_request(int r) {
    CephContext *cct = image_ctx.cct;
    ldout(cct, 20) << __func__ << ": r=" << r << dendl;

    // 即使业务失败也要放行队列，否则同类请求会一直等待。
    image_ctx.operations->finish_op(operation, r);

    // 只有重启信号重新走刷新和取锁，其余结果直接结束。
    if (r == -ERESTART) {
      send_refresh_image();
      return;
    }
    complete(r);
  }

  // 调度终止时唤醒同步等待者或调用异步入口传入的回调。
  void finish(int r) override {
    on_finish->complete(r);
  }
};

// 遍历器只在状态不符时调用此判定，返回真会标记对象映射需要失效。
template <typename I>
bool needs_invalidate(I& image_ctx, uint64_t object_no,
		     uint8_t current_state, uint8_t new_state) {
  // 映射记为存在而核查为不存在或待删除时，仍会探测对象，允许这种保守偏差。
  if ( (current_state == OBJECT_EXISTS ||
	current_state == OBJECT_EXISTS_CLEAN) &&
       (new_state == OBJECT_NONEXISTENT ||
	new_state == OBJECT_PENDING)) {
    return false;
  }
  // 其余偏差可能使读取误跳过对象，由遍历器汇总后使映射失效。
  return true;
}

} // anonymous namespace

// 每个镜像实例独立维护队列，锁名带实例地址以区分不同镜像。
template <typename I>
Operations<I>::Operations(I &image_ctx)
  : m_image_ctx(image_ctx),
    m_queue_lock(ceph::make_mutex(
                   util::unique_lock_name("librbd::Operations::m_queue_lock",
                                          this))) {
}

// 将同类操作的占位和排队连在一起，并在真正启动前检查独占锁资格。
template <typename I>
void Operations<I>::start_op(Operation op, Context *ctx) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << __func__ << ": " << op << " " << ctx << dendl;

  // 调用方持有归属锁才能记录入队时是否依赖独占锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  bool requires_lock = m_image_ctx.exclusive_lock != nullptr;

  // 即使立即获得资格，也通过工作队列启动，避免在队列互斥锁内执行业务。
  ctx = util::create_async_context_callback(
      m_image_ctx, new LambdaContext(
        [this, op, requires_lock, ctx](int r) {
          Context *finish_op_ctx = nullptr;
          // 只为原先需要独占锁且未收到重启信号的请求登记在途操作。
          if (requires_lock && r == 0) {
            // 按归属锁、镜像锁的顺序读取当前锁对象，不能沿用入队时的指针。
            std::shared_lock owner_locker{m_image_ctx.owner_lock};
            std::shared_lock image_locker{m_image_ctx.image_lock};
            auto exclusive_lock = m_image_ctx.exclusive_lock;

            // 锁对象消失或拒绝登记都要求上层重新判断执行端。
            if (exclusive_lock == nullptr ||
                (finish_op_ctx = exclusive_lock->start_op(&r)) == nullptr) {
              ldout(m_image_ctx.cct, 20) << "lock owner lost, restarting"
                                         << dendl;
              r = -ERESTART;
            }
          }

          ldout(m_image_ctx.cct, 20) << "start " << op << " " << ctx << dendl;
          // 释放两把读锁后交出启动结果，允许回调自行取锁或归还队列位置。
          ctx->complete(r);
          // 独占锁跟踪只覆盖启动回调，业务完成时另由 finish_op 交接同类队列。
          if (finish_op_ctx != nullptr) {
            finish_op_ctx->complete(0);
          }
        }));

  // 与完成路径共用互斥锁，保证检查占位到追加等待者之间不会错过唤醒。
  std::unique_lock locker{m_queue_lock};
  // 插入失败表示同类操作已在途，保留回调等待前驱交接。
  if (!m_in_flight_ops.insert(op).second) {
    ldout(cct, 20) << __func__ << ": " << op << " in flight" << dendl;
    // 从队尾加入，与完成路径从队首取出配对。
    m_queued_ops[op].push_back(ctx);
    return;
  }

  // 首个占位者无需排队，触发异步包装器进行启动前检查。
  ctx->complete(0);
}

// 在同一把互斥锁下清除空闲标记或把现有位置交给一个等待者。
template <typename I>
void Operations<I>::finish_op(Operation op, int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << __func__ << ": " << op << " r=" << r << dendl;

  // 排除并发入队，防止新请求越过已经等待的队首。
  std::unique_lock locker{m_queue_lock};
  auto &queue = m_queued_ops[op];
  // 没有后继时才释放种类占位，让下一次插入直接启动。
  if (queue.empty()) {
    m_in_flight_ops.erase(op);
    return;
  }

  // 有后继时保留在途标记，只移出最早等待的回调。
  auto ctx = queue.front();
  queue.pop_front();
  // propagate -ERESTART through all the queue
  // 普通业务错误只属于前驱，重启则由每个后继继续向后传递。
  ctx->complete(r == -ERESTART ? r : 0);
}

// 先确认存在可解除的父依赖，再同步等待本地或持锁端完成扁平化。
template <typename I>
int Operations<I>::flatten(ProgressContext &prog_ctx) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "flatten" << dendl;

  // 按需刷新父镜像信息，刷新失败时不使用旧的重叠范围。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 扁平化要写入克隆，拒绝只读打开的镜像。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  {
    // 在镜像读锁下检查父描述，池编号为负一表示没有父镜像。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    if (m_image_ctx.parent_md.spec.pool_id == -1) {
      lderr(cct) << "image has no parent" << dendl;
      return -EINVAL;
    }
  }

  // 为远端进度和完成消息预留同一个请求编号。
  uint64_t request_id = util::reserve_async_request_id();
  // 禁止在快照上执行，本地复制和远端代理都向原进度对象回报。
  r = invoke_async_request(OPERATION_FLATTEN,
                           exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                           false,
                           boost::bind(&Operations<I>::execute_flatten, this,
                                       boost::ref(prog_ctx), _1),
                           boost::bind(&ImageWatcher<I>::notify_flatten,
                                       m_image_ctx.image_watcher, request_id,
                                       boost::ref(prog_ctx), _1));

  ldout(cct, 20) << "flatten finished" << dendl;
  return r;
}

// 将父子重叠的字节范围换算成需复制的数据对象区间。
template <typename I>
void Operations<I>::execute_flatten(ProgressContext &prog_ctx,
                                    Context *on_finish) {
  // 调用方须稳定锁归属，启用独占锁时本端应已持锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "flatten" << dendl;

  // 执行时重新拒绝只读或禁用变更的镜像。
  if (m_image_ctx.read_only || m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 在同一读锁内核对父关系、当前视图和布局，避免混用不同版本的范围。
  m_image_ctx.image_lock.lock_shared();

  // can't flatten a non-clone
  // 等待期间父关系可能已解除，放锁后报告参数无效。
  if (m_image_ctx.parent_md.spec.pool_id == -1) {
    lderr(cct) << "image has no parent" << dendl;
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EINVAL);
    return;
  }
  // 选中了快照时不能改写克隆，先放锁再回报只读。
  if (m_image_ctx.snap_id != CEPH_NOSNAP) {
    lderr(cct) << "snapshots cannot be flattened" << dendl;
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EROFS);
    return;
  }

  // 按条带布局计算加密头占用的对象数，作为数据复制的起始对象号。
  uint64_t crypto_header_objects = Striper::get_num_objects(
      m_image_ctx.layout,
      m_image_ctx.get_area_size(io::ImageArea::CRYPTO_HEADER));

  uint64_t raw_overlap;
  // 读取当前版本与父镜像重叠的原始字节数，此处预期查询一定成功。
  int r = m_image_ctx.get_parent_overlap(CEPH_NOSNAP, &raw_overlap);
  ceph_assert(r == 0);
  // 按普通克隆规则将重叠限制在已打开父镜像的对应区域内。
  auto overlap = m_image_ctx.reduce_parent_overlap(raw_overlap, false);
  // 只有重叠延伸到数据区才有数据对象要复制，不能把头部长度算进去。
  uint64_t data_overlap_objects = Striper::get_num_objects(
      m_image_ctx.layout,
      (overlap.second == io::ImageArea::DATA ? overlap.first : 0));

  // 区间已确定，发起异步复制前结束镜像读锁保护。
  m_image_ctx.image_lock.unlock_shared();

  // leave encryption header flattening to format-specific handler
  // 将起始对象号和对象数量分别交给请求，加密头留给格式专用逻辑。
  operation::FlattenRequest<I> *req = new operation::FlattenRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish),
      crypto_header_objects, data_overlap_objects, prog_ctx);
  // 复制及解除父依赖成功后先发送更新通知，再把结果交还给调度层。
  req->send();
}

// 根据刷新后的镜像状态选择重建对象映射的执行端。
template <typename I>
int Operations<I>::rebuild_object_map(ProgressContext &prog_ctx) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << "rebuild_object_map" << dendl;

  // 刷新失败时不继续按过期的特性集合重建。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 让远端重建进度与发起方的等待请求对应。
  uint64_t request_id = util::reserve_async_request_id();
  // 允许选中快照，持锁端和本地入口使用同一个进度接收者。
  r = invoke_async_request(OPERATION_REBUILD_OBJECT_MAP,
                           exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL, true,
                           boost::bind(&Operations<I>::execute_rebuild_object_map,
                                       this, boost::ref(prog_ctx), _1),
                           boost::bind(&ImageWatcher<I>::notify_rebuild_object_map,
                                       m_image_ctx.image_watcher, request_id,
                                       boost::ref(prog_ctx), _1));

  ldout(cct, 10) << "rebuild object map finished" << dendl;
  return r;
}

// 在本地确认可写且已启用映射后启动重建。
template <typename I>
void Operations<I>::execute_rebuild_object_map(ProgressContext &prog_ctx,
                                               Context *on_finish) {
  // 持有归属锁检查执行资格，启用独占锁时要求本端为持有者。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;

  // 重建会修改映射，只读或禁止操作时直接完成为只读错误。
  if (m_image_ctx.read_only || m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 没有对象映射特性时不能通过重建隐式启用它。
  if (!m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP)) {
    lderr(cct) << "image must support object-map feature" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 把重建进度交给调用者，成功后再通知镜像头观察者。
  operation::RebuildObjectMapRequest<I> *req =
    new operation::RebuildObjectMapRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish), prog_ctx);
  // 异步请求接管完成回调，发送返回时映射可能尚未重建。
  req->send();
}

// 检查允许选中快照，但只提供本地遍历实现。
template <typename I>
int Operations<I>::check_object_map(ProgressContext &prog_ctx) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
  // 先刷新映射所依赖的镜像信息，失败则停止检查。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 复用取锁与队列流程，允许在快照视图执行检查。
  r = invoke_async_request(OPERATION_CHECK_OBJECT_MAP,
                           exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL, true,
                           boost::bind(&Operations<I>::check_object_map, this,
                                       boost::ref(prog_ctx), _1),
			   [this](Context *c) {
                             // 远端入口异步返回不支持，触发调度器主动请求独占锁。
                             m_image_ctx.op_work_queue->queue(c, -EOPNOTSUPP);
                           });

  return r;
}

// 在具备本地执行资格时启动对象遍历，由调用方指定偏差判定规则。
template <typename I>
void Operations<I>::object_map_iterate(ProgressContext &prog_ctx,
				       operation::ObjectIterateWork<I> handle_mismatch,
				       Context *on_finish) {
  // 归属锁保护独占锁引用，存在独占锁时遍历必须由持有者发起。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  // 未启用映射就没有可核对的状态表，直接回报参数错误。
  if (!m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP)) {
    on_finish->complete(-EINVAL);
    return;
  }

  // 将逐对象判定和整体完成回调分开交给遍历器。
  operation::ObjectMapIterateRequest<I> *req =
    new operation::ObjectMapIterateRequest<I>(m_image_ctx, on_finish,
					      prog_ctx, handle_mismatch);
  // 遍历器汇总偏差并按需使映射失效后才完成。
  req->send();
}

// 采用允许保守高估对象存在性的规则检查映射。
template <typename I>
void Operations<I>::check_object_map(ProgressContext &prog_ctx,
				     Context *on_finish) {
  object_map_iterate(prog_ctx, needs_invalidate, on_finish);
}

// 在元数据池预查目标名称，只有明确不存在时才开始改名。
template <typename I>
int Operations<I>::rename(const char *dstname) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": dest_name=" << dstname
                << dendl;

  // 探测目标名对应的镜像格式，调用方不需要返回具体格式。
  int r = librbd::detect_format(m_image_ctx.md_ctx, dstname, NULL, NULL);
  // 除不存在外的探测错误不能当作名称空闲。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error checking for existing image called "
               << dstname << ":" << cpp_strerror(r) << dendl;
    return r;
  }
  // 探测成功表示目标名已被占用，禁止覆盖。
  if (r == 0) {
    lderr(cct) << "rbd image " << dstname << " already exists" << dendl;
    return -EEXIST;
  }

  // 为可能转交持锁端的改名分配请求编号。
  uint64_t request_id = util::reserve_async_request_id();
  // 改名作用于镜像本身，允许调用者选中快照。
  r = invoke_async_request(OPERATION_RENAME,
                           exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                           true,
                           boost::bind(&Operations<I>::execute_rename, this,
                                       dstname, _1),
                           boost::bind(&ImageWatcher<I>::notify_rename,
                                       m_image_ctx.image_watcher, request_id,
                                       dstname, _1));

  // 此处不检查调度结果就设置本地名称，改名是否成功仍须查看返回码。
  m_image_ctx.set_image_name(dstname);
  return r;
}

// 根据镜像头对象名是否随改名变化，选择直接发送或重建监听。
template <typename I>
void Operations<I>::execute_rename(const std::string &dest_name,
                                   Context *on_finish) {
  // 在归属锁下检查日志特性，启用日志时还要求满足独占锁归属。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  if (m_image_ctx.test_features(RBD_FEATURE_JOURNALING)) {
    ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
                m_image_ctx.exclusive_lock->is_lock_owner());
  }

  // 禁用镜像操作时保留原监听，直接拒绝改名。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": dest_name=" << dest_name
                << dendl;

  // 旧格式以名称定位头对象，改名前需要撤销旧监听。
  if (m_image_ctx.old_format) {
    // 持镜像读锁比较当前名，重名时放锁返回且不触碰监听。
    m_image_ctx.image_lock.lock_shared();
    if (m_image_ctx.name == dest_name) {
      m_image_ctx.image_lock.unlock_shared();
      on_finish->complete(-EEXIST);
      return;
    }
    m_image_ctx.image_lock.unlock_shared();

    // unregister watch before and register back after rename
    // 从内向外组装回调，最后由注册结果决定是否发送更新通知。
    on_finish = new C_NotifyUpdate<I>(m_image_ctx, on_finish);
    // 此回调忽略改名返回码，即使改名失败也继续恢复监听。
    on_finish = new LambdaContext([this, on_finish](int r) {
        if (m_image_ctx.old_format) {
          // 旧格式按当前头对象标识重设监听目标。
          m_image_ctx.image_watcher->set_oid(m_image_ctx.header_oid);
        }
	// 将注册结果交给通知回调，先前改名的错误不会由此回调转发。
	m_image_ctx.image_watcher->register_watch(on_finish);
      });
    // 注销回调未检查注销结果，按值保存目标名以跨越异步等待。
    on_finish = new LambdaContext([this, dest_name, on_finish](int r) {
        // 注销结束后重新加归属读锁，再构造并发送改名请求。
        std::shared_lock owner_locker{m_image_ctx.owner_lock};
	operation::RenameRequest<I> *req = new operation::RenameRequest<I>(
	  m_image_ctx, on_finish, dest_name);
	req->send();
      });
    // 真正执行从注销开始，随后依次改名、重新注册和按结果通知。
    m_image_ctx.image_watcher->unregister_watch(on_finish);
    return;
  }
  // 新格式无需重挂监听，改名请求直接持有原完成回调。
  operation::RenameRequest<I> *req = new operation::RenameRequest<I>(
    m_image_ctx, on_finish, dest_name);
  req->send();
}

// 入口接收数据区容量，预检使用包含加密头的原始字节数。
template <typename I>
int Operations<I>::resize(uint64_t size, bool allow_shrink, ProgressContext& prog_ctx) {
  CephContext *cct = m_image_ctx.cct;

  // 在镜像读锁下按当前数据区起点换算原始末端，避免漏算加密头。
  m_image_ctx.image_lock.lock_shared();
  uint64_t raw_size = io::util::area_to_raw_offset(m_image_ctx, size,
                                                   io::ImageArea::DATA);
  ldout(cct, 5) << this << " " << __func__
                << ": size=" << size
                << " raw_size=" << m_image_ctx.size
                << " new_raw_size=" << raw_size << dendl;
  // 放锁后再刷新，刷新过程可能要改写镜像元数据。
  m_image_ctx.image_lock.unlock_shared();

  // 刷新失败时停止调度，执行端还会独立换算目标容量。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 启用对象映射时，按布局折算的对象数不能超过映射容量上限。
  if (m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP) &&
      !ObjectMap<>::is_compatible(m_image_ctx.layout, raw_size)) {
    lderr(cct) << "New size not compatible with object map" << dendl;
    return -EINVAL;
  }

  // 预留远端请求编号，用于关联调整进度和最终结果。
  uint64_t request_id = util::reserve_async_request_id();
  // 仅允许当前版本调整容量，两端都接收数据区字节数及是否允许缩小的标志。
  r = invoke_async_request(OPERATION_RESIZE,
                           exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                           false,
                           boost::bind(&Operations<I>::execute_resize, this,
                                       size, allow_shrink, boost::ref(prog_ctx), _1, 0),
                           boost::bind(&ImageWatcher<I>::notify_resize,
                                       m_image_ctx.image_watcher, request_id,
                                       size, allow_shrink, boost::ref(prog_ctx), _1));

  // 计数位于调度返回之后，包含调度或执行失败的尝试。
  m_image_ctx.perfcounter->inc(l_librbd_resize);
  ldout(cct, 2) << "resize finished" << dendl;
  return r;
}

// 本地执行端重新计算原始容量，统一处理本地、代理及重放入口。
template <typename I>
void Operations<I>::execute_resize(uint64_t size, bool allow_shrink, ProgressContext &prog_ctx,
                                   Context *on_finish,
                                   uint64_t journal_op_tid) {
  // 使用归属锁稳定独占锁引用，需要独占锁时本端必须已持有。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  CephContext *cct = m_image_ctx.cct;
  // 在同一镜像读锁内按执行端的加密布局换算大小并核对视图。
  m_image_ctx.image_lock.lock_shared();
  uint64_t raw_size = io::util::area_to_raw_offset(m_image_ctx, size,
                                                   io::ImageArea::DATA);
  ldout(cct, 5) << this << " " << __func__
                << ": size=" << size
                << " raw_size=" << m_image_ctx.size
                << " new_raw_size=" << raw_size << dendl;

  // 快照、只读或禁用变更时均先放锁再向调用者报告只读。
  if (m_image_ctx.snap_id != CEPH_NOSNAP || m_image_ctx.read_only ||
      m_image_ctx.operations_disabled) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EROFS);
    return;
  // 复用已持有的镜像锁复查特性，映射容纳不下新布局时返回参数错误。
  } else if (m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP,
                                       m_image_ctx.image_lock) &&
             !ObjectMap<>::is_compatible(m_image_ctx.layout, raw_size)) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EINVAL);
    return;
  }
  // 启动阻写和容量更新前释放镜像读锁。
  m_image_ctx.image_lock.unlock_shared();

  // 传入原始字节数和日志事务号，末参数为假表示不强制跳过日志。
  operation::ResizeRequest<I> *req = new operation::ResizeRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish), raw_size,
      allow_shrink, prog_ctx, journal_op_tid, false);
  // 请求阻写后检查缩容许可，允许缩容时经镜像分发器刷回缓存并使缓存失效，再裁剪尾部。
  req->send();
}

// 同步创建入口负责刷新、等待异步结果并只统计成功的创建。
template <typename I>
int Operations<I>::snap_create(const cls::rbd::SnapshotNamespace &snap_namespace,
			       const std::string& snap_name, uint64_t flags,
                               ProgressContext &prog_ctx) {
  // 只读打开时不进入快照创建流程。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  // 先刷新快照目录，失败时不再检查名称或提交创建。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  C_SaferCond ctx;
  // 将栈上条件对象交给异步重载，等待其最终回调后才能离开作用域。
  snap_create(snap_namespace, snap_name, flags, prog_ctx, &ctx);
  r = ctx.wait();

  // 创建或后续通知失败时原样返回，跳过成功计数。
  if (r < 0) {
    return r;
  }

  m_image_ctx.perfcounter->inc(l_librbd_snap_create);
  return r;
}

// 异步创建先快速排除同名快照，再委托调度器选择执行端。
template <typename I>
void Operations<I>::snap_create(const cls::rbd::SnapshotNamespace &snap_namespace,
				const std::string& snap_name, uint64_t flags,
                                ProgressContext &prog_ctx, Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 异步调用者也可能直接进入此处，只读错误可立即回调。
  if (m_image_ctx.read_only) {
    on_finish->complete(-EROFS);
    return;
  }

  // 读锁保护命名空间和名称组成的索引，命中后先解锁再报告重名。
  m_image_ctx.image_lock.lock_shared();
  if (m_image_ctx.get_snap_id(snap_namespace, snap_name) != CEPH_NOSNAP) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EEXIST);
    return;
  }
  m_image_ctx.image_lock.unlock_shared();

  // 为远端创建及其进度消息分配关联编号。
  uint64_t request_id = util::reserve_async_request_id();
  // 允许已选快照，两个入口都保留创建标志，本地新请求的日志事务号传零。
  C_InvokeAsyncRequest<I> *req = new C_InvokeAsyncRequest<I>(
    m_image_ctx, OPERATION_SNAP_CREATE,
    exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL, true,
    boost::bind(&Operations<I>::execute_snap_create, this, snap_namespace, snap_name,
		_1, 0, flags, boost::ref(prog_ctx)),
    boost::bind(&ImageWatcher<I>::notify_snap_create, m_image_ctx.image_watcher,
                request_id, snap_namespace, snap_name, flags,
                boost::ref(prog_ctx), _1),
    on_finish);
  // 交出外层回调后立即启动调度，由请求负责后续刷新和重试。
  req->send();
}

// 启动创建前复查名称占用，覆盖排队或远端转交期间的变化。
template <typename I>
void Operations<I>::execute_snap_create(const cls::rbd::SnapshotNamespace &snap_namespace,
					const std::string &snap_name,
                                        Context *on_finish,
                                        uint64_t journal_op_tid,
                                        uint64_t flags,
                                        ProgressContext &prog_ctx) {
  // 调用方应已稳定归属并在需要时取得独占锁。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 镜像已禁止变更时不分配新快照。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 在镜像读锁下再次查询同一命名空间，若已有快照则放锁回报重名。
  m_image_ctx.image_lock.lock_shared();
  if (m_image_ctx.get_snap_id(snap_namespace, snap_name) != CEPH_NOSNAP) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EEXIST);
    return;
  }
  m_image_ctx.image_lock.unlock_shared();

  // 将日志事务号、创建标志和进度接收者传给创建请求。
  operation::SnapshotCreateRequest<I> *req =
    new operation::SnapshotCreateRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish),
      snap_namespace, snap_name, journal_op_tid, flags, prog_ctx);
  // 提交后由请求回报结果，只有创建成功才继续发送更新通知。
  req->send();
}

// 同步回滚只尝试在本地取得执行资格，单独排队并等待结果。
template <typename I>
int Operations<I>::snap_rollback(const cls::rbd::SnapshotNamespace& snap_namespace,
				 const std::string& snap_name,
                                 ProgressContext& prog_ctx) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 先刷新快照索引，刷新失败时不据旧名称发起回滚。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0)
    return r;

  C_SaferCond cond_ctx;
  {
    // 先持归属读锁准备本地操作，再短暂锁住镜像视图。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    {
      // need to drop image_lock before invalidating cache
      // 视图与名称索引只在预检时读取，后续取锁和缓存失效不能持有此锁。
      std::shared_lock image_locker{m_image_ctx.image_lock};
      // 当前选定的快照已消失时先报告不存在，与下方目标查找分开。
      if (!m_image_ctx.snap_exists) {
        return -ENOENT;
      }

      // 回滚会覆盖当前版本，快照视图或只读打开都不能执行。
      if (m_image_ctx.snap_id != CEPH_NOSNAP || m_image_ctx.read_only) {
        return -EROFS;
      }

      // 按命名空间和名称单独确认回滚目标存在，此处的编号不跨排队保存。
      uint64_t snap_id = m_image_ctx.get_snap_id(snap_namespace, snap_name);
      if (snap_id == CEPH_NOSNAP) {
        lderr(cct) << "No such snapshot found." << dendl;
        return -ENOENT;
      }
    }

    // 传入 false 只尝试取锁，不能在本地执行时直接返回准备错误。
    r = prepare_image_update(exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                             false);
    if (r < 0) {
      return r;
    }

    // 先构造终态回调，让启动失败和请求结束共用相同的队列收尾。
    Context *ctx = new LambdaContext(
      [this, ctx=&cond_ctx](int r) {
        // 先交接回滚队列再唤醒等待者，避免返回后仍要访问调用方状态。
        m_image_ctx.operations->finish_op(OPERATION_SNAP_ROLLBACK, r);
        ctx->complete(r);
      });
    // 复制目标名称和命名空间跨越排队，进度引用由下方同步等待维持。
    ctx = new LambdaContext(
      [this, snap_namespace, snap_name, &prog_ctx, ctx](int r) {
        // 启动失败也走终态回调，本路径不会像通用调度器那样自动重试。
        if (r < 0) {
          ctx->complete(r);
          return;
        }
        // 排队回调重新持有归属读锁，才能启动本地回滚。
        std::shared_lock l{m_image_ctx.owner_lock};
        execute_snap_rollback(snap_namespace, snap_name, prog_ctx, ctx);
      });

    // 与其他回滚共用同一队列，离开作用域后释放归属锁。
    m_image_ctx.operations->start_op(OPERATION_SNAP_ROLLBACK, ctx);
  }

  // 在两把读锁之外等待，回滚失败时直接返回且不增加成功计数。
  r = cond_ctx.wait();
  if (r < 0) {
    return r;
  }

  m_image_ctx.perfcounter->inc(l_librbd_snap_rollback);
  return r;
}

// 在执行时重新解析目标，将快照编号与对应容量一起交给回滚请求。
template <typename I>
void Operations<I>::execute_snap_rollback(const cls::rbd::SnapshotNamespace& snap_namespace,
					  const std::string &snap_name,
                                          ProgressContext& prog_ctx,
                                          Context *on_finish) {
  // 调用者持有归属锁，异步入口也可供日志重放使用。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 禁止变更时直接回报只读，不触发阻写。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 在同一镜像读锁下读取编号和大小，避免查询间快照目录变化。
  m_image_ctx.image_lock.lock_shared();
  uint64_t snap_id = m_image_ctx.get_snap_id(snap_namespace, snap_name);
  // 排队期间目标可能消失，释放读锁后回报不存在。
  if (snap_id == CEPH_NOSNAP) {
    lderr(cct) << "No such snapshot found." << dendl;
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-ENOENT);
    return;
  }

  // 以快照记录的原始字节数为恢复目标，取值后不再持有镜像锁。
  uint64_t new_size = m_image_ctx.get_image_size(snap_id);
  m_image_ctx.image_lock.unlock_shared();

  // async mode used for journal replay
  // 请求负责阻写、按需调整容量、按对象回滚并在汇总后使缓存失效。
  operation::SnapshotRollbackRequest<I> *request =
    new operation::SnapshotRollbackRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish), snap_namespace, snap_name,
      snap_id, new_size, prog_ctx);
  // 缓存失效错误也会经请求回传，不能仅凭对象回滚结束就通知成功。
  request->send();
}

// 同步删除先刷新目录，再等待异步删除和通知完成。
template <typename I>
int Operations<I>::snap_remove(const cls::rbd::SnapshotNamespace& snap_namespace,
			       const std::string& snap_name) {
  // 只读镜像不能修改快照目录。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  // 刷新错误直接返回，避免用过期目录判断目标已删除。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  C_SaferCond ctx;
  // 条件对象承接异步重载的结果，可能在进入等待前已完成。
  snap_remove(snap_namespace, snap_name, &ctx);
  r = ctx.wait();

  // 失败时保留错误码，成功时计数并统一返回零。
  if (r < 0) {
    return r;
  }

  m_image_ctx.perfcounter->inc(l_librbd_snap_remove);
  return 0;
}

// 根据快速差异与日志特性选择代理调度或直接本地删除。
template <typename I>
void Operations<I>::snap_remove(const cls::rbd::SnapshotNamespace& snap_namespace,
				const std::string& snap_name,
				Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 直接使用异步入口也要检查只读状态，错误可同步回调。
  if (m_image_ctx.read_only) {
    on_finish->complete(-EROFS);
    return;
  }

  // quickly filter out duplicate ops
  // 在同一读锁内预查名称及决定调度方式的特性位。
  m_image_ctx.image_lock.lock_shared();
  // 找不到目标就放锁回报不存在，避免将重复删除发给持锁端。
  if (m_image_ctx.get_snap_id(snap_namespace, snap_name) == CEPH_NOSNAP) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-ENOENT);
    return;
  }

  // 快速差异需要协调映射更新，日志需要协调记录，任一启用即走调度器。
  bool proxy_op = ((m_image_ctx.features & RBD_FEATURE_FAST_DIFF) != 0 ||
                   (m_image_ctx.features & RBD_FEATURE_JOURNALING) != 0);
  m_image_ctx.image_lock.unlock_shared();

  // 在镜像锁外创建代理请求，后续仍可能由本端取得执行资格。
  if (proxy_op) {
    // 预留异步编号以匹配远端删除结果。
    uint64_t request_id = util::reserve_async_request_id();
    auto request_type = exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL;
    // 回收站命名空间使用专门的锁策略请求类型，队列种类仍是快照删除。
    if (cls::rbd::get_snap_namespace_type(snap_namespace) ==
        cls::rbd::SNAPSHOT_NAMESPACE_TYPE_TRASH) {
      request_type = exclusive_lock::OPERATION_REQUEST_TYPE_TRASH_SNAP_REMOVE;
    }
    // 允许已选快照，本地和远端都按相同的命名空间及名称定位目标。
    C_InvokeAsyncRequest<I> *req = new C_InvokeAsyncRequest<I>(
      m_image_ctx, OPERATION_SNAP_REMOVE, request_type, true,
      boost::bind(&Operations<I>::execute_snap_remove, this, snap_namespace,
                  snap_name, _1),
      boost::bind(&ImageWatcher<I>::notify_snap_remove,
                  m_image_ctx.image_watcher, request_id, snap_namespace,
                  snap_name, _1),
      on_finish);
    // 将最终回调交给调度器，等待选端和可能的重试。
    req->send();
  } else {
    // 两项特性均关闭时只持归属读锁直接提交，绕过同类调度队列。
    std::shared_lock owner_lock{m_image_ctx.owner_lock};
    execute_snap_remove(snap_namespace, snap_name, on_finish);
  }
}

// 删除执行端在提交前重新核对目标编号和保护状态。
template <typename I>
void Operations<I>::execute_snap_remove(const cls::rbd::SnapshotNamespace& snap_namespace,
					const std::string &snap_name,
                                        Context *on_finish) {
  // 归属锁保护本地执行环境，快速差异开启时额外断言独占锁归属。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  {
    if ((m_image_ctx.features & RBD_FEATURE_FAST_DIFF) != 0) {
      ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
                  m_image_ctx.exclusive_lock->is_lock_owner());
    }
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 禁止变更时不再查询或删除快照。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 持镜像读锁重新解析名称，避免沿用代理前可能过期的编号。
  m_image_ctx.image_lock.lock_shared();
  uint64_t snap_id = m_image_ctx.get_snap_id(snap_namespace, snap_name);
  // 目标在提交前已消失时解锁并回报不存在。
  if (snap_id == CEPH_NOSNAP) {
    lderr(m_image_ctx.cct) << "No such snapshot found." << dendl;
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-ENOENT);
    return;
  }

  bool is_protected;
  // 按刚查到的编号读取保护状态，查询错误不能当成未保护。
  int r = m_image_ctx.is_snap_protected(snap_id, &is_protected);
  // 先释放镜像读锁，再将查询错误传给请求方。
  if (r < 0) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(r);
    return;
  // 明确处于受保护状态时报告忙，调用者需先解除保护。
  } else if (is_protected) {
    lderr(m_image_ctx.cct) << "snapshot is protected" << dendl;
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EBUSY);
    return;
  }
  // 编号和保护状态已核对，异步删除期间不持镜像读锁。
  m_image_ctx.image_lock.unlock_shared();

  // 将名称与编号一起交给删除请求，成功后才广播更新。
  operation::SnapshotRemoveRequest<I> *req =
    new operation::SnapshotRemoveRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish),
      snap_namespace, snap_name, snap_id);
  // 请求接管后续删除及完成回调。
  req->send();
}

// 将用户快照源名解析为编号，避免转交时再按可能变化的源名查找。
template <typename I>
int Operations<I>::snap_rename(const char *srcname, const char *dstname) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": "
                << "snap_name=" << srcname << ", "
                << "new_snap_name=" << dstname << dendl;

  snapid_t snap_id;
  // 只读打开不能更改快照名称。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  // 刷新失败则停止，源名和目标名需依据更新后的目录检查。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0)
    return r;

  {
    // 同一读锁保护两次查找，只在用户命名空间内判断冲突。
    std::shared_lock l{m_image_ctx.image_lock};
    snap_id = m_image_ctx.get_snap_id(cls::rbd::UserSnapshotNamespace(), srcname);
    // 源名没有对应编号时报告不存在。
    if (snap_id == CEPH_NOSNAP) {
      return -ENOENT;
    }
    // 目标名已占用时拒绝改名，包括源名与目标名相同的情况。
    if (m_image_ctx.get_snap_id(cls::rbd::UserSnapshotNamespace(), dstname) != CEPH_NOSNAP) {
      return -EEXIST;
    }
  }

  // 启用日志时协调持锁端执行，允许调用方当前选中了快照。
  if (m_image_ctx.test_features(RBD_FEATURE_JOURNALING)) {
    // 绑定远端请求编号，两个执行入口均传源编号和目标名。
    uint64_t request_id = util::reserve_async_request_id();
    r = invoke_async_request(OPERATION_SNAP_RENAME,
                             exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                             true,
                             boost::bind(&Operations<I>::execute_snap_rename,
                                         this, snap_id, dstname, _1),
                             boost::bind(&ImageWatcher<I>::notify_snap_rename,
                                         m_image_ctx.image_watcher, request_id,
                                         snap_id, dstname, _1));
  } else {
    C_SaferCond cond_ctx;
    {
      // 无日志时持归属读锁直接发起改名，不经过代理队列。
      std::shared_lock owner_lock{m_image_ctx.owner_lock};
      execute_snap_rename(snap_id, dstname, &cond_ctx);
    }

    // 放开归属锁后等待，完成路径可以重新取得该锁。
    r = cond_ctx.wait();
  }

  // 两条路径只要进入执行阶段就计数，结果仍以返回码为准。
  m_image_ctx.perfcounter->inc(l_librbd_snap_rename);
  return r;
}

// 执行端保留原先的源编号，只重新检查目标名称。
template <typename I>
void Operations<I>::execute_snap_rename(const uint64_t src_snap_id,
                                        const std::string &dest_snap_name,
                                        Context *on_finish) {
  // 由调用方稳定锁归属，写日志时还要满足独占锁要求。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  if ((m_image_ctx.features & RBD_FEATURE_JOURNALING) != 0) {
    ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
                m_image_ctx.exclusive_lock->is_lock_owner());
  }

  // 镜像变更已禁用时直接回报只读。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 持读锁复查用户命名空间，防止等待期间目标名已被占用。
  m_image_ctx.image_lock.lock_shared();
  if (m_image_ctx.get_snap_id(cls::rbd::UserSnapshotNamespace(),
			      dest_snap_name) != CEPH_NOSNAP) {
    // Renaming is supported for snapshots from user namespace only.
    // 放锁后报告冲突，不向下提交覆盖已有快照的请求。
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EEXIST);
    return;
  }
  m_image_ctx.image_lock.unlock_shared();

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": "
                << "snap_id=" << src_snap_id << ", "
                << "new_snap_name=" << dest_snap_name << dendl;

  // 目标名预检通过后以源编号构造改名请求，完成时衔接更新通知。
  operation::SnapshotRenameRequest<I> *req =
    new operation::SnapshotRenameRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish), src_snap_id,
      dest_snap_name);
  // 实际改名由异步请求执行，外层等待其回调。
  req->send();
}

// 请求保护快照前检查分层能力及当前保护状态。
template <typename I>
int Operations<I>::snap_protect(const cls::rbd::SnapshotNamespace& snap_namespace,
				const std::string& snap_name) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 保护状态属于可变元数据，只读打开时拒绝修改。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  // 此入口在刷新前检查分层特性，未启用时返回功能不受支持。
  if (!m_image_ctx.test_features(RBD_FEATURE_LAYERING)) {
    lderr(cct) << "image must support layering" << dendl;
    return -ENOSYS;
  }

  // 刷新快照信息失败时不再判断是否已保护。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  {
    // 读锁覆盖从名称到编号再到保护状态的两次查询。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    bool is_protected;
    r = m_image_ctx.is_snap_protected(m_image_ctx.get_snap_id(snap_namespace, snap_name),
                                      &is_protected);
    // 编号无效或快照已消失时保留状态查询的错误。
    if (r < 0) {
      return r;
    }

    // 已保护时按忙返回，重复请求不会作为成功处理。
    if (is_protected) {
      return -EBUSY;
    }
  }

  // 日志开启时经持锁端协调保护变更，允许已选快照。
  if (m_image_ctx.test_features(RBD_FEATURE_JOURNALING)) {
    // 绑定请求编号以接收代理结果，保留完整命名空间和名称。
    uint64_t request_id = util::reserve_async_request_id();
    r = invoke_async_request(OPERATION_SNAP_PROTECT,
                             exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                             true,
                             boost::bind(&Operations<I>::execute_snap_protect,
                                         this, snap_namespace, snap_name, _1),
                             boost::bind(&ImageWatcher<I>::notify_snap_protect,
                                         m_image_ctx.image_watcher, request_id,
					 snap_namespace, snap_name, _1));
  } else {
    C_SaferCond cond_ctx;
    {
      // 未开启日志时在归属读锁下直接启动保护请求。
      std::shared_lock owner_lock{m_image_ctx.owner_lock};
      execute_snap_protect(snap_namespace, snap_name, &cond_ctx);
    }

    // 等待前已放开归属锁，回调结果直接作为接口返回值。
    r = cond_ctx.wait();
  }

  return r;
}

// 在执行端复核保护状态，排除预检之后发生的重复保护。
template <typename I>
void Operations<I>::execute_snap_protect(const cls::rbd::SnapshotNamespace& snap_namespace,
					 const std::string &snap_name,
                                         Context *on_finish) {
  // 持归属锁进入，启用日志时确认本端符合独占锁要求。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  if (m_image_ctx.test_features(RBD_FEATURE_JOURNALING)) {
    ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
                m_image_ctx.exclusive_lock->is_lock_owner());
  }

  // 禁止操作时不再提交保护状态变更。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 用镜像读锁稳定名称索引和对应的快照记录。
  m_image_ctx.image_lock.lock_shared();
  bool is_protected;
  // 重新查询当前编号对应的状态，不能依赖发起方的预检。
  int r = m_image_ctx.is_snap_protected(m_image_ctx.get_snap_id(snap_namespace, snap_name),
                                        &is_protected);
  // 查不到快照时先解锁再传回查询错误。
  if (r < 0) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(r);
    return;
  // 已转为受保护状态时同样放锁，返回忙。
  } else if (is_protected) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EBUSY);
    return;
  }
  m_image_ctx.image_lock.unlock_shared();

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 通过预检后把命名空间和名称交给保护请求，变更成功再通知。
  operation::SnapshotProtectRequest<I> *request =
    new operation::SnapshotProtectRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish), snap_namespace, snap_name);
  // 由请求异步完成保护，调用方无需继续持有镜像读锁。
  request->send();
}

// 解除保护前仅排除已完全解除的状态，过渡状态由后续请求判定。
template <typename I>
int Operations<I>::snap_unprotect(const cls::rbd::SnapshotNamespace& snap_namespace,
				  const std::string& snap_name) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 只读打开不能改写保护状态。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  // 先刷新快照目录，失败时不提交解除请求。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  {
    // 在同一镜像读锁下由名称解析编号并检查是否已解除保护。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    bool is_unprotected;
    r = m_image_ctx.is_snap_unprotected(m_image_ctx.get_snap_id(snap_namespace, snap_name),
                                  &is_unprotected);
    // 快照记录缺失时返回查询错误，不能当作已解除。
    if (r < 0) {
      return r;
    }

    // 对已解除保护的快照重复操作返回参数错误。
    if (is_unprotected) {
      return -EINVAL;
    }
  }

  // 需要写日志时通过调度器处理，保持快照视图可用。
  if (m_image_ctx.test_features(RBD_FEATURE_JOURNALING)) {
    // 预留远端关联编号，两端入口使用同一快照标识。
    uint64_t request_id = util::reserve_async_request_id();
    r = invoke_async_request(OPERATION_SNAP_UNPROTECT,
                             exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                             true,
                             boost::bind(&Operations<I>::execute_snap_unprotect,
                                         this, snap_namespace, snap_name, _1),
                             boost::bind(&ImageWatcher<I>::notify_snap_unprotect,
                                         m_image_ctx.image_watcher, request_id,
					 snap_namespace, snap_name, _1));
  } else {
    C_SaferCond cond_ctx;
    {
      // 无日志时仅在提交本地请求期间持有归属读锁。
      std::shared_lock owner_lock{m_image_ctx.owner_lock};
      execute_snap_unprotect(snap_namespace, snap_name, &cond_ctx);
    }

    // 离开锁作用域后等待解除结果，包括下游检查子镜像产生的错误。
    r = cond_ctx.wait();
  }

  return r;
}

// 本地再次核对目标状态，再由请求检查是否仍有依赖该快照的克隆。
template <typename I>
void Operations<I>::execute_snap_unprotect(const cls::rbd::SnapshotNamespace& snap_namespace,
					   const std::string &snap_name,
                                           Context *on_finish) {
  // 由归属锁稳定执行环境，启用日志时检查独占锁归属。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  if (m_image_ctx.test_features(RBD_FEATURE_JOURNALING)) {
    ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
                m_image_ctx.exclusive_lock->is_lock_owner());
  }

  // 镜像禁止变更时不启动解除保护流程。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 加镜像读锁防止名称索引和保护状态来自不同次刷新。
  m_image_ctx.image_lock.lock_shared();
  bool is_unprotected;
  // 只有明确处于未保护状态才视为重复解除，不能简单取已保护判断的反值。
  int r = m_image_ctx.is_snap_unprotected(m_image_ctx.get_snap_id(snap_namespace, snap_name),
                                          &is_unprotected);
  // 状态查询失败时释放镜像锁并转交错误。
  if (r < 0) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(r);
    return;
  // 等待期间已完全解除时放锁回报参数错误。
  } else if (is_unprotected) {
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EINVAL);
    return;
  }
  m_image_ctx.image_lock.unlock_shared();

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": snap_name=" << snap_name
                << dendl;

  // 请求负责检查子镜像依赖及失败时的状态回退，成功才通知更新。
  operation::SnapshotUnprotectRequest<I> *request =
    new operation::SnapshotUnprotectRequest<I>(
      m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish), snap_namespace, snap_name);
  request->send();
// 异步执行期间由请求持有最终通知回调。
}

// 修改快照数量上限时主动争取在本地执行。
template <typename I>
int Operations<I>::snap_set_limit(uint64_t limit) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": limit=" << limit << dendl;

  // 只读打开时拒绝修改配额。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  // 刷新错误直接返回，不继续请求独占锁。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  C_SaferCond limit_ctx;
  {
    // 以共享归属锁进入准备阶段，函数内部可能暂时放锁。
    std::shared_lock owner_lock{m_image_ctx.owner_lock};
    // 传入 true 允许主动申请独占锁，准备失败就不发出上限更新。
    r = prepare_image_update(exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                             true);
    if (r < 0) {
      return r;
    }

    // 仍持归属读锁时把上限和等待回调交给执行端。
    execute_snap_set_limit(limit, &limit_ctx);
  }

  // 不持归属锁等待配额请求完成，原样返回结果。
  r = limit_ctx.wait();
  return r;
}

// 在已准备好的镜像上提交快照个数上限。
template <typename I>
void Operations<I>::execute_snap_set_limit(const uint64_t limit,
					   Context *on_finish) {
  // 调用者须持有归属锁直至请求发出。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": limit=" << limit
                << dendl;

  // 直接传递原完成回调，此处不额外包装镜像头通知。
  operation::SnapshotLimitRequest<I> *request =
    new operation::SnapshotLimitRequest<I>(m_image_ctx, on_finish, limit);
  // 请求异步写入上限，完成后唤醒同步入口。
  request->send();
}

// 校验特性掩码和依赖，按是否需要本地日志配置选择执行路径。
template <typename I>
int Operations<I>::update_features(uint64_t features, bool enabled) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": features=" << features
                << ", enabled=" << enabled << dendl;

  // 先刷新现有特性，避免据旧状态计算需要联动的位。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 只读镜像不能更新特性，旧格式则不支持这套特性位。
  if (m_image_ctx.read_only) {
    return -EROFS;
  } else if (m_image_ctx.old_format) {
    lderr(cct) << "old-format images do not support features" << dendl;
    return -EINVAL;
  }

  // 关闭操作除可变位外还允许只能禁用的位。
  uint64_t disable_mask = (RBD_FEATURES_MUTABLE |
                           RBD_FEATURES_DISABLE_ONLY);
  // 启用与禁用分别检查允许集合，两种方向都禁止外部改动内部特性位。
  if ((enabled && (features & RBD_FEATURES_MUTABLE) != features) ||
      (!enabled && (features & disable_mask) != features) ||
      ((features & ~RBD_FEATURES_MUTABLE_INTERNAL) != features)) {
    lderr(cct) << "cannot update immutable features" << dendl;
    return -EINVAL;
  }

  // 分开记录本次请求的位和镜像现有的位，供下面补齐组合。
  bool set_object_map = (features & RBD_FEATURE_OBJECT_MAP) == RBD_FEATURE_OBJECT_MAP;
  bool set_fast_diff = (features & RBD_FEATURE_FAST_DIFF) == RBD_FEATURE_FAST_DIFF;
  bool exist_fast_diff = (m_image_ctx.features & RBD_FEATURE_FAST_DIFF) != 0;
  bool exist_object_map = (m_image_ctx.features & RBD_FEATURE_OBJECT_MAP) != 0;

  // 启用其中一项而另一项缺失时补齐两项，关闭映射时也要一并关闭现有快速差异。
  if ((enabled && ((set_object_map && !exist_fast_diff) || (set_fast_diff && !exist_object_map)))
      || (!enabled && (set_object_map && exist_fast_diff))) {
    features |= (RBD_FEATURE_OBJECT_MAP | RBD_FEATURE_FAST_DIFF);
  }

  // 空掩码没有要执行的变更，直接报告参数错误。
  if (features == 0) {
    lderr(cct) << "update requires at least one feature" << dendl;
    return -EINVAL;
  }
  {
    // 在镜像读锁内以补齐后的整组位核对当前状态。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    // 启用集合中只要有一位已开启就拒绝整组请求。
    if (enabled && (features & m_image_ctx.features) != 0) {
      lderr(cct) << "one or more requested features are already enabled"
		 << dendl;
      return -EINVAL;
    }
    // 禁用集合中只要有一位尚未开启也拒绝，不做部分变更。
    if (!enabled && (features & ~m_image_ctx.features) != 0) {
      lderr(cct) << "one or more requested features are already disabled"
		 << dendl;
      return -EINVAL;
    }
  }

  // if disabling journaling, avoid attempting to open the journal
  // when acquiring the exclusive lock in case the journal is corrupt
  // 记录是否临时替换过日志策略，供退出作用域时恢复。
  bool disabling_journal = false;
  // 关闭日志前先阻止取锁流程打开可能已损坏的日志。
  if (!enabled && ((features & RBD_FEATURE_JOURNALING) != 0)) {
    // 独占镜像锁后替换策略，避免其他路径同时访问正在替换的对象。
    std::unique_lock image_locker{m_image_ctx.image_lock};
    m_image_ctx.set_journal_policy(new journal::DisabledPolicy());
    disabling_journal = true;
  }
  // 注册退出清理，后续即使提前返回也会按标志重新安装标准策略。
  BOOST_SCOPE_EXIT_ALL( (this)(disabling_journal) ) {
    if (disabling_journal) {
      // 恢复同样需要镜像写锁，安装的是新建的标准策略实例。
      std::unique_lock image_locker{m_image_ctx.image_lock};
      m_image_ctx.set_journal_policy(
        new journal::StandardPolicy<I>(&m_image_ctx));
    }
  };

  // The journal options are not passed to the lock owner in the
  // update features request. Therefore, if journaling is being
  // enabled, the lock should be locally acquired instead of
  // attempting to send the request to the peer.
  // 启用日志需要本地配置，代理消息未携带这些选项。
  if (enabled && (features & RBD_FEATURE_JOURNALING) != 0) {
    C_SaferCond cond_ctx;
    {
      // 先持归属读锁并主动申请本地执行资格。
      std::shared_lock owner_lock{m_image_ctx.owner_lock};
      r = prepare_image_update(exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                               true);
      // 无法取得本地执行资格时保留错误，不退回远端代理。
      if (r < 0) {
        return r;
      }

      // 新操作以零事务号启动，交给启用请求处理日志选项。
      execute_update_features(features, enabled, &cond_ctx, 0);
    }

    // 释放归属锁后等待本地特性更新完成。
    r = cond_ctx.wait();
  } else {
    // 其余变更可转交持锁端，用请求编号关联代理结果。
    uint64_t request_id = util::reserve_async_request_id();
    // 通用调度路径禁止快照视图，两端接收同一组特性位和启停方向。
    r = invoke_async_request(OPERATION_UPDATE_FEATURES,
                             exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                             false,
                             boost::bind(&Operations<I>::execute_update_features,
                                         this, features, enabled, _1, 0),
                             boost::bind(&ImageWatcher<I>::notify_update_features,
                                         m_image_ctx.image_watcher, request_id,
                                         features, enabled, _1));
  }
  ldout(cct, 2) << "update_features finished" << dendl;
  return r;
}

// 按启停方向创建不同请求，更新通知由各请求内部完成。
template <typename I>
void Operations<I>::execute_update_features(uint64_t features, bool enabled,
                                            Context *on_finish,
                                            uint64_t journal_op_tid) {
  // 归属锁下确认独占锁已由本端持有或未启用。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": features=" << features
                << ", enabled=" << enabled << dendl;

  // 禁止变更时直接完成为只读错误，不创建特性请求。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 启用路径传入日志事务号及已补齐依赖的特性掩码。
  if (enabled) {
    operation::EnableFeaturesRequest<I> *req =
      new operation::EnableFeaturesRequest<I>(
        m_image_ctx, on_finish, journal_op_tid, features);
    // 交由启用请求安排特性更新及相关资源的创建。
    req->send();
  } else {
    // 禁用路径末参数为假，保留对日志镜像复制等依赖的检查。
    operation::DisableFeaturesRequest<I> *req =
      new operation::DisableFeaturesRequest<I>(
        m_image_ctx, on_finish, journal_op_tid, features, false);
    // 由禁用请求负责后续清理和回报结果。
    req->send();
  }
}

// 普通元数据直接按键值写入，镜像级配置覆盖还需要校验和刷新。
template <typename I>
int Operations<I>::metadata_set(const std::string &key,
                                const std::string &value) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": key=" << key << ", value="
                << value << dendl;

  std::string config_key;
  // 识别带配置前缀且后缀非空的键，取出实际选项名。
  bool config_override = util::is_metadata_config_override(key, &config_key);
  if (config_override) {
    // validate config setting
    // 不允许在镜像级覆盖的选项直接拒绝，避免持久化无效配置。
    if (!librbd::api::Config<I>::is_option_name(&m_image_ctx, config_key)) {
      lderr(cct) << "validation for " << key
                 << " failed: not allowed image level override" << dendl;
      return -EINVAL;
    }
    // 通过临时配置对象解析值，解析错误直接返回，不改动当前镜像配置。
    int r = ConfigProxy{false}.set_val(config_key.c_str(), value);
    if (r < 0) {
      return r;
    }
  }

  // 刷新失败时不再根据旧的日志特性选择执行端。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 键值写入要求镜像以可写方式打开。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  // 启用日志时设置和删除共用元数据操作队列，禁止从快照视图调度。
  if (m_image_ctx.test_features(RBD_FEATURE_JOURNALING)) {
    // 为远端写入分配关联编号，两个入口都保留原始键和值。
    uint64_t request_id = util::reserve_async_request_id();
    r = invoke_async_request(OPERATION_METADATA_UPDATE,
                             exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                             false,
                             boost::bind(&Operations<I>::execute_metadata_set,
                                         this, key, value, _1),
                             boost::bind(&ImageWatcher<I>::notify_metadata_set,
                                         m_image_ctx.image_watcher, request_id,
                                         key, value, _1));
  } else {
    C_SaferCond cond_ctx;
    {
      // 无日志时在归属读锁下提交本地写入，由执行端检查快照视图。
      std::shared_lock owner_lock{m_image_ctx.owner_lock};
      execute_metadata_set(key, value, &cond_ctx);
    }

    // 放锁后等待写入和更新通知的最终结果。
    r = cond_ctx.wait();
  }

  // 仅配置覆盖写入成功才再检查刷新，普通元数据无需立即重载。
  if (config_override && r >= 0) {
    // apply new config key immediately
    // 刷新错误会成为最终返回值，此时键值写入本身可能已成功。
    r = m_image_ctx.state->refresh_if_required();
  }

  ldout(cct, 20) << "metadata_set finished" << dendl;
  return r;
}

// 在实际写入点复查变更许可和当前视图。
template <typename I>
void Operations<I>::execute_metadata_set(const std::string &key,
					const std::string &value,
					Context *on_finish) {
  // 要求调用方持归属锁，写日志时还需核对独占锁持有者。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  if ((m_image_ctx.features & RBD_FEATURE_JOURNALING) != 0) {
    ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
                m_image_ctx.exclusive_lock->is_lock_owner());
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": key=" << key << ", value="
                << value << dendl;

  // 禁止操作时直接回报只读，不构造写请求。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 读锁下确认仍在当前版本，直接本地路径也不能写快照元数据。
  m_image_ctx.image_lock.lock_shared();
  if (m_image_ctx.snap_id != CEPH_NOSNAP) {
    // 先释放镜像读锁再回报只读错误。
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EROFS);
    return;
  }
  m_image_ctx.image_lock.unlock_shared();

  // 向请求传递完整元数据键和值，成功后由通知回调标记镜像更新。
  operation::MetadataSetRequest<I> *request =
    new operation::MetadataSetRequest<I>(m_image_ctx,
					 new C_NotifyUpdate<I>(m_image_ctx, on_finish),
					 key, value);
  // 写入由请求异步推进，返回时配置刷新尚未得到确认。
  request->send();
}

// 删除前先读取目标键，配置项删除成功后还需按需重载。
template <typename I>
int Operations<I>::metadata_remove(const std::string &key) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": key=" << key << dendl;

  // 刷新失败时不继续访问头对象或选择代理路径。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 只读打开时直接拒绝删除。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  std::string value;
  // 读取头对象上的值只为确认键存在，后续删除并不比较这个值。
  r = cls_client::metadata_get(&m_image_ctx.md_ctx, m_image_ctx.header_oid, key, &value);
  // 键不存在或读取失败都原样返回，不发送删除。
  if(r < 0)
    return r;

  // 日志开启时由持锁端协调执行，使用与写入相同的队列种类。
  if (m_image_ctx.test_features(RBD_FEATURE_JOURNALING)) {
    // 为远端删除保留关联编号，传递键名即可。
    uint64_t request_id = util::reserve_async_request_id();
    r = invoke_async_request(OPERATION_METADATA_UPDATE,
                             exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                             false,
                             boost::bind(&Operations<I>::execute_metadata_remove,
                                         this, key, _1),
                             boost::bind(&ImageWatcher<I>::notify_metadata_remove,
                                         m_image_ctx.image_watcher, request_id,
                                         key, _1));
  } else {
    C_SaferCond cond_ctx;
    {
      // 无日志时持归属读锁直接发起删除，视图检查留给执行端。
      std::shared_lock owner_lock{m_image_ctx.owner_lock};
      execute_metadata_remove(key, &cond_ctx);
    }

    // 释放归属锁后再等待删除和更新通知。
    r = cond_ctx.wait();
  }

  std::string config_key;
  // 仅在成功移除配置覆盖时检查刷新，让下层配置重新生效。
  if (util::is_metadata_config_override(key, &config_key) && r >= 0) {
    // apply new config key immediately
    // 以刷新结果作为最终状态，刷新失败不会恢复已删除的键。
    r = m_image_ctx.state->refresh_if_required();
  }

  ldout(cct, 20) << "metadata_remove finished" << dendl;
  return r;
}

// 在执行端检查元数据删除能否作用于当前版本。
template <typename I>
void Operations<I>::execute_metadata_remove(const std::string &key,
                                           Context *on_finish) {
  // 归属锁下检查日志要求，启用日志时本端须满足独占锁条件。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  if ((m_image_ctx.features & RBD_FEATURE_JOURNALING) != 0) {
    ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
                m_image_ctx.exclusive_lock->is_lock_owner());
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": key=" << key << dendl;

  // 镜像禁止操作时不发出删除请求。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 在镜像读锁内复查视图，防止提交到已切换的快照。
  m_image_ctx.image_lock.lock_shared();
  if (m_image_ctx.snap_id != CEPH_NOSNAP) {
    // 选中快照时先解锁，再向上层回报只读。
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EROFS);
    return;
  }
  m_image_ctx.image_lock.unlock_shared();

  // 按键构造删除请求，删除成功后再通知其他观察者。
  operation::MetadataRemoveRequest<I> *request =
    new operation::MetadataRemoveRequest<I>(
	m_image_ctx,
	new C_NotifyUpdate<I>(m_image_ctx, on_finish), key);
  // 异步请求接管通知回调，最终结果由外层等待者接收。
  request->send();
}

// 验证目标镜像仍处于迁移关系中，再调度数据复制。
template <typename I>
int Operations<I>::migrate(ProgressContext &prog_ctx) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "migrate" << dendl;

  // 刷新失败时不能按旧的迁移信息选择数据源。
  int r = m_image_ctx.state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 数据复制需要改写目标镜像，只读打开时拒绝。
  if (m_image_ctx.read_only) {
    return -EROFS;
  }

  {
    // 持镜像读锁检查迁移描述，缺少迁移源时返回参数错误。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    if (m_image_ctx.migration_info.empty()) {
      lderr(cct) << "image has no migrating parent" << dendl;
      return -EINVAL;
    }
  }

  // 为跨客户端进度与完成通知分配同一请求编号。
  uint64_t request_id = util::reserve_async_request_id();
  // 只允许当前版本迁移，本地和远端都向调用者提供的进度对象回报。
  r = invoke_async_request(OPERATION_MIGRATE,
                           exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                           false,
                           boost::bind(&Operations<I>::execute_migrate, this,
                                       boost::ref(prog_ctx), _1),
                           boost::bind(&ImageWatcher<I>::notify_migrate,
                                       m_image_ctx.image_watcher, request_id,
                                       boost::ref(prog_ctx), _1));

  ldout(cct, 20) << "migrate finished" << dendl;
  return r;
}

// 在取得执行资格后再次确认迁移源和目标视图。
template <typename I>
void Operations<I>::execute_migrate(ProgressContext &prog_ctx,
                                    Context *on_finish) {
  // 持归属锁进入，需要独占锁时应由持有者启动复制。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "migrate" << dendl;

  // 只读或禁止变更的目标不能接收迁移数据。
  if (m_image_ctx.read_only || m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 在同一次读锁保护下检查迁移关系和当前快照选择。
  m_image_ctx.image_lock.lock_shared();

  // 排队后迁移描述可能已清空，此时解锁并回报参数错误。
  if (m_image_ctx.migration_info.empty()) {
    lderr(cct) << "image has no migrating parent" << dendl;
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EINVAL);
    return;
  }
  // 若已切换为快照视图则放锁回报只读，不能覆盖快照。
  if (m_image_ctx.snap_id != CEPH_NOSNAP) {
    lderr(cct) << "snapshots cannot be migrated" << dendl;
    m_image_ctx.image_lock.unlock_shared();
    on_finish->complete(-EROFS);
    return;
  }

  // 校验结束后释放读锁，避免在异步复制期间阻塞镜像状态更新。
  m_image_ctx.image_lock.unlock_shared();

  // 将复制进度和更新通知交给迁移请求，成功后才发送通知。
  operation::MigrateRequest<I> *req = new operation::MigrateRequest<I>(
    m_image_ctx, new C_NotifyUpdate<I>(m_image_ctx, on_finish), prog_ctx);
  // 启动数据迁移，等待者由完成回调唤醒。
  req->send();
}

// 先校验稀疏化粒度，再为当前镜像版本安排空间回收。
template <typename I>
int Operations<I>::sparsify(size_t sparse_size, ProgressContext &prog_ctx) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "sparsify" << dendl;

  // 粒度以字节计，至少为 4096 且不超过单对象大小，位运算排除非 2 的幂。
  if (sparse_size < 4096 || sparse_size > m_image_ctx.get_object_size() ||
      (sparse_size & (sparse_size - 1)) != 0) {
    lderr(cct) << "sparse size should be power of two not less than 4096"
               << " and not larger image object size" << dendl;
    return -EINVAL;
  }

  // 请求编号用于关联代理端的扫描进度和完成结果。
  uint64_t request_id = util::reserve_async_request_id();
  // 拒绝快照视图，本地与持锁端使用相同的零区间处理粒度。
  int r = invoke_async_request(OPERATION_SPARSIFY,
                               exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL,
                               false,
                               boost::bind(&Operations<I>::execute_sparsify,
                                           this, sparse_size,
                                           boost::ref(prog_ctx), _1),
                               boost::bind(&ImageWatcher<I>::notify_sparsify,
                                           m_image_ctx.image_watcher,
                                           request_id, sparse_size,
                                           boost::ref(prog_ctx), _1));

  ldout(cct, 20) << "resparsify finished" << dendl;
  return r;
}

// 在执行端使用已校验的粒度启动逐对象稀疏化。
template <typename I>
void Operations<I>::execute_sparsify(size_t sparse_size,
                                     ProgressContext &prog_ctx,
                                     Context *on_finish) {
  // 调用方持归属锁，并在启用独占锁时确认本端持有它。
  ceph_assert(ceph_mutex_is_locked(m_image_ctx.owner_lock));
  ceph_assert(m_image_ctx.exclusive_lock == nullptr ||
              m_image_ctx.exclusive_lock->is_lock_owner());

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << "sparsify" << dendl;

  // 禁止变更时直接回报只读，不扫描对象。
  if (m_image_ctx.operations_disabled) {
    on_finish->complete(-EROFS);
    return;
  }

  // 将按字节指定的粒度、进度对象和更新通知回调交给请求。
  auto req = new operation::SparsifyRequest<I>(
    m_image_ctx, sparse_size, new C_NotifyUpdate<I>(m_image_ctx, on_finish),
    prog_ctx);
  // 逐对象工作由下游限并发执行，汇总完成后才进入通知阶段。
  req->send();
}

// 为必须本地执行的变更准备锁归属，退出时恢复调用方的共享锁。
template <typename I>
int Operations<I>::prepare_image_update(
    exclusive_lock::OperationRequestType request_type, bool request_lock) {
  // 调用者已持归属读锁，缺少观察者时保持该锁直接返回只读。
  ceph_assert(ceph_mutex_is_rlocked(m_image_ctx.owner_lock));
  if (m_image_ctx.image_watcher == nullptr) {
    return -EROFS;
  }

  // need to upgrade to a write lock
  C_SaferCond ctx;
  // 先放读锁再取写锁，两次取锁间允许其他路径改变独占锁状态。
  m_image_ctx.owner_lock.unlock_shared();
  // 记录是否实际发起取锁，未发起时不能等待条件对象。
  bool attempting_lock = false;
  {
    // 在写锁保护下重新检查独占锁是否存在、是否归本端及策略是否接受请求。
    std::unique_lock owner_locker{m_image_ctx.owner_lock};
    if (m_image_ctx.exclusive_lock != nullptr &&
        (!m_image_ctx.exclusive_lock->is_lock_owner() ||
         !m_image_ctx.exclusive_lock->accept_request(request_type))) {

      // 仅在需要取锁时登记等待，并暂时阻止其他请求被接纳。
      attempting_lock = true;
      m_image_ctx.exclusive_lock->block_requests(0);

      // 主动模式可请求当前持有者交锁，尝试模式只尝试获取。
      if (request_lock) {
        m_image_ctx.exclusive_lock->acquire_lock(&ctx);
      } else {
        // 尝试取锁返回成功也可能仍由对端持有，后面必须复查。
        m_image_ctx.exclusive_lock->try_acquire_lock(&ctx);
      }
    }
  }

  int r = 0;
  // 离开写锁作用域再等待，允许取锁完成路径更新归属。
  if (attempting_lock) {
    r = ctx.wait();
  }

  // 不论等待结果如何都先重新取得调用方原有的读锁。
  m_image_ctx.owner_lock.lock_shared();
  // 仅在发起过取锁且独占锁仍存在时解除请求阻塞。
  if (attempting_lock && m_image_ctx.exclusive_lock != nullptr) {
    m_image_ctx.exclusive_lock->unblock_requests();
  }

  // 暂时不可用或忙只表示本轮竞争结果，改由当前归属决定能否继续。
  if (r == -EAGAIN || r == -EBUSY) {
    r = 0;
  }
  // 其他取锁错误直接返回，此时已经恢复共享锁并完成解阻。
  if (r < 0) {
    return r;
  // 独占锁仍存在且未归本端时，按观察者是否被列入阻止名单返回相应错误或只读错误。
  } else if (m_image_ctx.exclusive_lock != nullptr &&
             !m_image_ctx.exclusive_lock->is_lock_owner()) {
    return m_image_ctx.exclusive_lock->get_unlocked_op_error();
  }

  // 无需独占锁或已经持有时允许调用方继续本地提交。
  return 0;
}

// 将异步选端和重试过程封装为等待最终结果的同步入口。
template <typename I>
int Operations<I>::invoke_async_request(
    Operation op, exclusive_lock::OperationRequestType request_type,
    bool permit_snapshot, const boost::function<void(Context*)>& local_request,
    const boost::function<void(Context*)>& remote_request) {
  // 栈上条件对象作为最终回调，整个重试期间保持有效。
  C_SaferCond ctx;
  // 请求保留操作种类、策略类型、视图限制和两个候选执行入口。
  C_InvokeAsyncRequest<I> *req = new C_InvokeAsyncRequest<I>(m_image_ctx, op,
                                                             request_type,
                                                             permit_snapshot,
                                                             local_request,
                                                             remote_request,
                                                             &ctx);
  // 发送只启动状态检查，不能把返回当作镜像变更完成。
  req->send();
  // 等待调度器的终态回调，期间绑定的调用方进度引用仍然有效。
  return ctx.wait();
}

} // namespace librbd

// 在此生成默认镜像类型的实现，供头文件中声明的外部实例使用。
template class librbd::Operations<librbd::ImageCtx>;
