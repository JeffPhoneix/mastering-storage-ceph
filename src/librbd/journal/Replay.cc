// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/journal/Replay.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/internal.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageRequest.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::journal::Replay: " << this << " "

namespace librbd {
namespace journal {

namespace {

// 尚未划入刷新批次的修改达到 32 条时主动发起刷新。
static const uint64_t IN_FLIGHT_IO_LOW_WATER_MARK(32);
// 未结算修改达到 64 条时暂停取下一条，等待刷新释放额度。
static const uint64_t IN_FLIGHT_IO_HIGH_WATER_MARK(64);

// 重放管理操作不向前台报告执行百分比。
static NoOpProgressContext no_op_progress_callback;

// 将日志中的管理操作推迟到刷新完成或收到结束记录后执行。
template <typename I, typename E>
struct ExecuteOp : public Context {
  // 借用执行操作的目标镜像。
  I &image_ctx;
  // 保留事件副本，原日志记录可先退出分发栈。
  E event;
  // 把真正执行的结果交给按操作编号配对的回调。
  Context *on_op_complete;

  // 将执行参数和结果接收者一起带过异步等待。
  ExecuteOp(I &image_ctx, const E &event, Context *on_op_complete)
    : image_ctx(image_ctx), event(event), on_op_complete(on_op_complete) {
  }

  // 重建快照创建操作并沿用原日志编号。
  void execute(const journal::SnapCreateEvent &_) {
    // 按命名空间和名称创建，跳过再次发送静默通知。
    image_ctx.operations->execute_snap_create(event.snap_namespace,
					      event.snap_name,
                                              on_op_complete,
                                              event.op_tid,
                                              SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE,
                                              no_op_progress_callback);
  }

  // 按记录指定的命名空间删除快照。
  void execute(const journal::SnapRemoveEvent &_) {
    // 将删除结果交给配对逻辑判断是否已不存在。
    image_ctx.operations->execute_snap_remove(event.snap_namespace,
					      event.snap_name,
                                              on_op_complete);
  }

  // 以快照编号定位改名对象。
  void execute(const journal::SnapRenameEvent &_) {
    // 使用事件记录的目标名称，避免依赖旧名称仍有效。
    image_ctx.operations->execute_snap_rename(event.snap_id,
                                              event.dst_snap_name,
                                              on_op_complete);
  }

  // 恢复指定快照的保护状态。
  void execute(const journal::SnapProtectEvent &_) {
    // 在对应命名空间内执行保护并异步返回结果。
    image_ctx.operations->execute_snap_protect(event.snap_namespace,
					       event.snap_name,
                                               on_op_complete);
  }

  // 按原快照身份解除保护。
  void execute(const journal::SnapUnprotectEvent &_) {
    // 将本地返回码交回重放端，和原日志记录的错误分别过滤。
    image_ctx.operations->execute_snap_unprotect(event.snap_namespace,
						 event.snap_name,
                                                 on_op_complete);
  }

  // 以日志中指定的快照为回滚目标。
  void execute(const journal::SnapRollbackEvent &_) {
    // 回滚可跨多个对象，等操作整体结束后才结算日志。
    image_ctx.operations->execute_snap_rollback(event.snap_namespace,
						event.snap_name,
                                                no_op_progress_callback,
                                                on_op_complete);
  }

  // 应用镜像自身的改名事件。
  void execute(const journal::RenameEvent &_) {
    // 使用日志中的新名称并等待目录更新结果。
    image_ctx.operations->execute_rename(event.image_name,
                                         on_op_complete);
  }

  // 重放容量变化时允许按日志缩小镜像。
  void execute(const journal::ResizeEvent &_) {
    // 目标大小以字节计，传回原事务号以协调后续写入的放行。
    image_ctx.operations->execute_resize(event.size, true, no_op_progress_callback,
                                         on_op_complete, event.op_tid);
  }

  // 重放镜像扁平化操作。
  void execute(const journal::FlattenEvent &_) {
    // 等解除父镜像依赖的操作完成再通知配对逻辑。
    image_ctx.operations->execute_flatten(no_op_progress_callback,
                                          on_op_complete);
  }

  // 恢复镜像允许保留的快照数量上限。
  void execute(const journal::SnapLimitEvent &_) {
    // 将记录的数量直接交给快照限制操作。
    image_ctx.operations->execute_snap_set_limit(event.limit, on_op_complete);
  }

  // 重放功能位的启用或停用。
  void execute(const journal::UpdateFeaturesEvent &_) {
    // 位掩码指定范围，布尔值决定方向，事务号关联准备完成通知。
    image_ctx.operations->execute_update_features(event.features, event.enabled,
						  on_op_complete, event.op_tid);
  }

  // 恢复指定元数据键的值。
  void execute(const journal::MetadataSetEvent &_) {
    // 将原键值一并写入，后续由完成链检查是否要刷新镜像。
    image_ctx.operations->execute_metadata_set(event.key, event.value,
                                               on_op_complete);
  }

  // 重放指定元数据键的删除。
  void execute(const journal::MetadataRemoveEvent &_) {
    // 交给管理操作层删除，缺失错误由重放端统一判断。
    image_ctx.operations->execute_metadata_remove(event.key, on_op_complete);
  }

  // 在真正执行前再次核对前置结果和独占锁状态。
  void finish(int r) override {
    CephContext *cct = image_ctx.cct;
    // 刷新或等待阶段已失败时不再执行镜像修改。
    if (r < 0) {
      lderr(cct) << ": ExecuteOp::" << __func__ << ": r=" << r << dendl;
      // 直接把失败交还原事务，避免配对记录一直占用。
      on_op_complete->complete(r);
      return;
    }

    ldout(cct, 20) << ": ExecuteOp::" << __func__ << dendl;
    // 共享持有所有权锁，防止检查与发起操作之间替换独占锁对象。
    std::shared_lock owner_locker{image_ctx.owner_lock};

    // 排队期间可能已失去独占锁或停止接收操作。
    if (image_ctx.exclusive_lock == nullptr ||
        !image_ctx.exclusive_lock->accept_ops()) {
      ldout(cct, 5) << ": lost exclusive lock -- skipping op" << dendl;
      // 取消此次执行，让上游知道该记录不能按成功提交。
      on_op_complete->complete(-ECANCELED);
      return;
    }

    // 按保存的事件类型进入对应操作接口。
    execute(event);
  }
};

// 在执行链指定的位置检查镜像视图是否需要刷新。
template <typename I>
struct C_RefreshIfRequired : public Context {
  // 提供刷新状态和异步回调队列。
  I &image_ctx;
  // 尚未移交的下一阶段，包装器销毁时负责释放。
  Context *on_finish;

  // 接管调用方提供的后续回调。
  C_RefreshIfRequired(I &image_ctx, Context *on_finish)
    : image_ctx(image_ctx), on_finish(on_finish) {
  }
  // 结束记录指示未执行时，包装器可能直接被删除。
  ~C_RefreshIfRequired() override {
    // 仅释放尚未转交队列或刷新请求的回调。
    delete on_finish;
  }

  // 前序成功才检查刷新需要，所有路径都将后续工作移交。
  void finish(int r) override {
    CephContext *cct = image_ctx.cct;
    // 先取走回调并清空成员，防止析构再次删除。
    Context *ctx = on_finish;
    on_finish = nullptr;

    // 前序失败时不再刷新镜像。
    if (r < 0) {
      lderr(cct) << ": C_RefreshIfRequired::" << __func__ << ": r=" << r << dendl;
      // 异步传递错误，避免在当前锁范围内重入操作。
      image_ctx.op_work_queue->queue(ctx, r);
      return;
    }

    // 仅在镜像状态已过期时等待刷新。
    if (image_ctx.state->is_refresh_required()) {
      ldout(cct, 20) << ": C_RefreshIfRequired::" << __func__ << ": "
                     << "refresh required" << dendl;
      // 由状态刷新回调决定下一步收到的结果。
      image_ctx.state->refresh(ctx);
      return;
    }

    // 视图有效也经工作队列继续，保持异步交接。
    image_ctx.op_work_queue->queue(ctx, 0);
  }
};

} // anonymous namespace

#undef dout_prefix
#define dout_prefix *_dout << "librbd::journal::Replay: " << this << " " \
                           << __func__

// 绑定事件要应用到的镜像，事件来源由调用方管理。
template <typename I>
Replay<I>::Replay(I &image_ctx)
  : m_image_ctx(image_ctx) {
}

// 析构只验证排空结果，不能替代异步关闭。
template <typename I>
Replay<I>::~Replay() {
  // 持锁一致检查刷新、修改和管理操作的剩余状态。
  std::lock_guard locker{m_lock};
  // 刷新数和所属修改数必须都已归零。
  ceph_assert(m_in_flight_aio_flush == 0);
  ceph_assert(m_in_flight_aio_modify == 0);
  // 未划批的回调和已应答待确认的回调都须耗尽。
  ceph_assert(m_aio_modify_unsafe_contexts.empty());
  ceph_assert(m_aio_modify_safe_contexts.empty());
  // 事务表清空时还需确认锁外通知也已结束。
  ceph_assert(m_op_events.empty());
  ceph_assert(m_in_flight_op_events == 0);
}

// 从当前缓冲区位置解码一条日志事件。
template <typename I>
int Replay<I>::decode(bufferlist::const_iterator *it, EventEntry *event_entry) {
  try {
    using ceph::decode;
    // 成功时填入事件变体并推进迭代器。
    decode(*event_entry, *it);
  // 编码损坏转为消息错误，与已解出未知事件类型分开处理。
  } catch (const buffer::error &err) {
    return -EBADMSG;
  }
  return 0;
}

// 分发单条事件，取下一条的许可与本条提交结果分别通知。
template <typename I>
void Replay<I>::process(const EventEntry &event_entry,
                        Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": on_ready=" << on_ready << ", on_safe=" << on_safe
                 << dendl;

  // 放行通知总经工作队列转发，避免在重放锁内递归取下一条。
  on_ready = util::create_async_context_callback(m_image_ctx, on_ready);

  // 共享持有所有权锁，稳定独占锁指针直到事件分发结束。
  std::shared_lock owner_lock{m_image_ctx.owner_lock};
  // 独占锁被移除或已拒绝新操作时不能再改目标镜像。
  if (m_image_ctx.exclusive_lock == nullptr ||
      !m_image_ctx.exclusive_lock->accept_ops()) {
    ldout(cct, 5) << ": lost exclusive lock -- skipping event" << dendl;
    // 从提交回调报告取消，阻止调用方把本条记为成功。
    m_image_ctx.op_work_queue->queue(on_safe, -ECANCELED);
    // 仍释放取下一条的等待，避免消费方卡在当前事件。
    on_ready->complete(0);
    return;
  }

  // 按变体类型选择数据修改、管理操作或标记处理路径。
  std::visit(EventVisitor(this, on_ready, on_safe),
             event_entry.event);
}

// 停止接收新工作并协调尾批刷新和未配对管理操作。
template <typename I>
void Replay<I>::shut_down(bool cancel_ops, Context *on_finish) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << dendl;

  io::AioCompletion *flush_comp = nullptr;
  // 最终通知经镜像队列转发，允许最后一个完成者触发关闭。
  on_finish = util::create_async_context_callback(
    m_image_ctx, on_finish);

  {
    // 在同一锁内截取待刷新列表并检查等待中的操作，避免遗漏并发完成。
    std::lock_guard locker{m_lock};

    // safely commit any remaining AIO modify operations
    // 只要还有刷新或修改在途就建立尾批，即使当前列表为空。
    if ((m_in_flight_aio_flush + m_in_flight_aio_modify) != 0) {
      // 在设置关闭标志前创建内部刷新，不需要独立的事件回调。
      flush_comp = create_aio_flush_completion(nullptr);
      ceph_assert(flush_comp != nullptr);
    }

    // 逐个检查尚留在事务表的操作，按其等待阶段选择唤醒方式。
    for (auto &op_event_pair : m_op_events) {
      OpEvent &op_event = op_event_pair.second;
      // 取消模式要求尚未继续的操作返回可重启错误。
      if (cancel_ops) {
        // cancel ops that are waiting to start (waiting for
        // OpFinishEvent or waiting for ready)
        // 开始记录已放行且仍有等待入口时可直接取消，否则等准备通知。
        if (op_event.on_start_ready == nullptr &&
            op_event.on_op_finish_event != nullptr) {
          Context *on_op_finish_event = nullptr;
          // 取走入口，避免结束记录或完成路径再次调用。
          std::swap(on_op_finish_event, op_event.on_op_finish_event);
          // 让等待中的执行链异步收到重启信号。
          m_image_ctx.op_work_queue->queue(on_op_finish_event, -ERESTART);
        }
      // 正常排空时不再等待可能缺失的结束记录。
      } else if (op_event.on_op_finish_event != nullptr) {
        // start ops waiting for OpFinishEvent
        Context *on_op_finish_event = nullptr;
        // 从事务状态移走唯一的启动或恢复入口。
        std::swap(on_op_finish_event, op_event.on_op_finish_event);
        // 按成功放行等待者，让实际执行结果完成配对。
        m_image_ctx.op_work_queue->queue(on_op_finish_event, 0);
      // 提前启动的操作尚未到达准备点，暂时无法恢复。
      } else if (op_event.on_start_ready != nullptr) {
        // waiting for op ready
        // 让稍后的准备回调直接继续操作。
        op_event_pair.second.finish_on_ready = true;
      }
    }

    // 关闭只允许启动一次，置位后新修改和操作会被拒绝。
    ceph_assert(!m_shut_down);
    m_shut_down = true;

    // 最终回调只能由一个排空路径保管。
    ceph_assert(m_flush_ctx == nullptr);
    // 有管理操作或尾批刷新时必须等最后一方完成。
    if (m_in_flight_op_events > 0 || flush_comp != nullptr) {
      // 移走本地通知指针，防止锁外立即完成。
      std::swap(m_flush_ctx, on_finish);
    }
  }

  // execute the following outside of lock scope
  // 锁内已划好批次，实际刷新放到锁外以免与分发取锁顺序相反。
  if (flush_comp != nullptr) {
    // 重新共享持有镜像所有权锁再进入镜像请求层。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    // 内部刷新负责确认剩余修改，无需写入新的重放事件。
    io::ImageRequest<I>::aio_flush(&m_image_ctx, flush_comp,
                                   io::FLUSH_SOURCE_INTERNAL, {});
  }
  // 只有没有异步工作时，本地仍保留完成通知。
  if (on_finish != nullptr) {
    // 空闲关闭也走先前包装的异步通知。
    on_finish->complete(0);
  }
}

// 主动刷出当前修改批次，不停止接收后续事件。
template <typename I>
void Replay<I>::flush(Context *on_finish) {
  io::AioCompletion *aio_comp;
  {
    // 持锁划定此次刷新覆盖的修改范围。
    std::lock_guard locker{m_lock};
    // 将调用方通知作为刷新自身的回调，和批内修改一起结算。
    aio_comp = create_aio_flush_completion(
      util::create_async_context_callback(m_image_ctx, on_finish));
    // 关闭后创建失败时通知已安排，无需重复回调。
    if (aio_comp == nullptr) {
      return;
    }
  }

  // 先释放重放锁再取镜像所有权共享锁，避免与事件分发形成反序。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  // 向目标镜像提交内部刷新，实际结果由完成对象转发。
  io::ImageRequest<I>::aio_flush(&m_image_ctx, aio_comp,
                                 io::FLUSH_SOURCE_INTERNAL, {});
}

// 提前启动的操作到达一致点后，允许重放端继续读取结束记录。
template <typename I>
void Replay<I>::replay_op_ready(uint64_t op_tid, Context *on_resume) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": op_tid=" << op_tid << dendl;

  // 与结束事件和关闭路径互斥，确保只移交一次恢复入口。
  std::lock_guard locker{m_lock};
  // 准备通知必须对应已登记的开始记录。
  auto op_it = m_op_events.find(op_tid);
  ceph_assert(op_it != m_op_events.end());

  OpEvent &op_event = op_it->second;
  // 此时操作必须已启动且尚未接收结束事件或登记恢复入口。
  ceph_assert(op_event.op_in_progress &&
              op_event.on_op_finish_event == nullptr &&
              op_event.on_finish_ready == nullptr &&
              op_event.on_finish_safe == nullptr);

  // resume processing replay events
  Context *on_start_ready = nullptr;
  // 从事务中取走此前暂扣的开始记录放行通知。
  std::swap(on_start_ready, op_event.on_start_ready);
  // 放行消费方，使关联结束事件有机会被读到。
  on_start_ready->complete(0);

  // cancel has been requested -- send error to paused state machine
  // 关闭等待已存在且未要求正常收尾，说明应取消刚准备好的操作。
  if (!op_event.finish_on_ready && m_flush_ctx != nullptr) {
    // 将重启错误送回暂停的状态机，不再等待结束记录。
    m_image_ctx.op_work_queue->queue(on_resume, -ERESTART);
    return;
  }

  // resume the op state machine once the associated OpFinishEvent
  // is processed
  // 保存恢复入口，后续把原日志记录的执行结果交给它。
  op_event.on_op_finish_event = new LambdaContext(
    [on_resume](int r) {
      // 将结束记录携带的成功或失败原样传回操作。
      on_resume->complete(r);
    });

  // shut down request -- don't expect OpFinishEvent
  // 正常关闭时不会再有结束记录，准备好即可继续。
  if (op_event.finish_on_ready) {
    // 经队列恢复操作，避免持锁进入其状态机。
    m_image_ctx.op_work_queue->queue(on_resume, 0);
  }
}

// 依据日志记录的范围和粒度重放丢弃。
template <typename I>
void Replay<I>::handle_event(const journal::AioDiscardEvent &event,
                             Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": AIO discard event" << dendl;

  bool flush_required;
  // 登记修改并取得本条是否触发批量刷新的决定。
  auto aio_comp = create_aio_modify_completion(on_ready, on_safe,
                                               io::AIO_TYPE_DISCARD,
                                               &flush_required,
                                               {});
  // 关闭已拒绝该修改并安排回调，无需发请求。
  if (aio_comp == nullptr) {
    return;
  }

  // 起点完全越界时由裁剪逻辑完成空请求。
  if (!clipped_io(event.offset, aio_comp)) {
    // 向镜像数据区提交字节范围，沿用记录的丢弃粒度。
    io::ImageRequest<I>::aio_discard(&m_image_ctx, aio_comp,
                                     {{event.offset, event.length}},
                                     io::ImageArea::DATA,
                                     event.discard_granularity_bytes, {});
  }

  // 即使本条越界也已登记，仍要按水位推进刷新。
  if (flush_required) {
    // 在重放锁内划出本批回调，防止与外部刷新重复领取。
    m_lock.lock();
    auto flush_comp = create_aio_flush_completion(nullptr);
    // 发出镜像请求前解锁，允许完成回调重新进入。
    m_lock.unlock();

    // 若关闭已接管排空则无需再发内部刷新。
    if (flush_comp != nullptr) {
      // 刷新将为此前成功的丢弃和写入统一返回提交结果。
      io::ImageRequest<I>::aio_flush(&m_image_ctx, flush_comp,
                                     io::FLUSH_SOURCE_INTERNAL, {});
    }
  }
}

// 将普通写事件还原为镜像数据区异步写入。
template <typename I>
void Replay<I>::handle_event(const journal::AioWriteEvent &event,
                             Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": AIO write event" << dendl;

  // 复制缓冲区描述，以便移交给写请求而保留只读事件。
  bufferlist data = event.data;
  bool flush_required;
  // 先登记写入及其回调，再允许下层异步完成。
  auto aio_comp = create_aio_modify_completion(on_ready, on_safe,
                                               io::AIO_TYPE_WRITE,
                                               &flush_required,
                                               {});
  // 关闭后登记被拒绝，此时不能再使用完成对象。
  if (aio_comp == nullptr) {
    return;
  }

  // 仅当起点仍在当前镜像内时才提交实际写入。
  if (!clipped_io(event.offset, aio_comp)) {
    // 按字节偏移和长度交付日志载荷，不附加额外操作标志。
    io::ImageRequest<I>::aio_write(&m_image_ctx, aio_comp,
                                   {{event.offset, event.length}},
                                   io::ImageArea::DATA, std::move(data),
                                   0, {});
  }

  // 达到未划批条数阈值后在本次写入之后插入刷新。
  if (flush_required) {
    // 锁内固定批次，其他刷新只能领取尚未划出的修改。
    m_lock.lock();
    auto flush_comp = create_aio_flush_completion(nullptr);
    // 解锁后再进入镜像请求层。
    m_lock.unlock();

    // 关闭可能在写入与划批之间发生，需检查是否取得刷新对象。
    if (flush_comp != nullptr) {
      // 等刷新回调再向调用方确认批内写入可提交。
      io::ImageRequest<I>::aio_flush(&m_image_ctx, flush_comp,
                                     io::FLUSH_SOURCE_INTERNAL, {});
    }
  }
}

// 重放显式刷新时将此前修改与刷新事件本身绑定。
template <typename I>
void Replay<I>::handle_event(const journal::AioFlushEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": AIO flush event" << dendl;

  io::AioCompletion *aio_comp;
  {
    // 持锁划定本次刷新之前登记的修改。
    std::lock_guard locker{m_lock};
    // 与水位触发的刷新不同，这里要通知刷新事件自身。
    aio_comp = create_aio_flush_completion(on_safe);
  }

  // 若已关闭则创建函数已向提交回调报告错误。
  if (aio_comp != nullptr) {
    // 在重放锁外提交内部刷新。
    io::ImageRequest<I>::aio_flush(&m_image_ctx, aio_comp,
                                   io::FLUSH_SOURCE_INTERNAL, {});
  }
  // 可以继续取事件，刷新是否成功仍由另一条回调决定。
  on_ready->complete(0);
}

// 将日志中的模式重复写到记录指定的目标范围。
template <typename I>
void Replay<I>::handle_event(const journal::AioWriteSameEvent &event,
                             Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": AIO writesame event" << dendl;

  // 保留可移交的模式缓冲区，覆盖长度由事件另行指定。
  bufferlist data = event.data;
  bool flush_required;
  // 整次重复写占用一个修改名额。
  auto aio_comp = create_aio_modify_completion(on_ready, on_safe,
                                               io::AIO_TYPE_WRITESAME,
                                               &flush_required,
                                               {});
  // 关闭后不再向目标镜像发起重复写。
  if (aio_comp == nullptr) {
    return;
  }

  // 起点在镜像大小之外时仅结算空请求。
  if (!clipped_io(event.offset, aio_comp)) {
    // 以事件字节长度为填充范围，按模式重复写入。
    io::ImageRequest<I>::aio_writesame(&m_image_ctx, aio_comp,
                                       {{event.offset, event.length}},
                                       io::ImageArea::DATA, std::move(data),
                                       0, {});
  }

  // 累积到低水位后为当前批次安排刷新。
  if (flush_required) {
    // 锁内取走等待刷新的修改列表。
    m_lock.lock();
    auto flush_comp = create_aio_flush_completion(nullptr);
    // 释放批次锁再提交异步刷新。
    m_lock.unlock();

    // 仅在关闭路径尚未阻止新刷新时提交。
    if (flush_comp != nullptr) {
      // 刷新完成后再交付这一批的安全通知。
      io::ImageRequest<I>::aio_flush(&m_image_ctx, flush_comp,
                                     io::FLUSH_SOURCE_INTERNAL, {});
    }
  }
}

 // 重放比较写时允许目标内容已经不再匹配旧值。
 template <typename I>
 void Replay<I>::handle_event(const journal::AioCompareAndWriteEvent &event,
                              Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": AIO CompareAndWrite event" << dendl;

  // 分别保留比较值和目标值，两者随请求一起移交。
  bufferlist cmp_data = event.cmp_data;
  bufferlist write_data = event.write_data;
  bool flush_required;
  // 将比较不符的 -EILSEQ 列入本次修改可忽略的结果。
  auto aio_comp = create_aio_modify_completion(on_ready, on_safe,
                                               io::AIO_TYPE_COMPARE_AND_WRITE,
                                               &flush_required,
                                               {-EILSEQ});

  // 此处直接使用完成对象，依赖调用时尚能登记修改。
  if (!clipped_io(event.offset, aio_comp)) {
    // 对记录的字节范围做条件写入，重放不收集失配偏移。
    io::ImageRequest<I>::aio_compare_and_write(&m_image_ctx, aio_comp,
                                               {{event.offset, event.length}},
                                               io::ImageArea::DATA,
                                               std::move(cmp_data),
                                               std::move(write_data),
                                               nullptr, 0, {});
  }

  // 触发批量刷新时仍要等条件写入先提交。
  if (flush_required) {
    // 在重放锁内划分刷新批次。
    m_lock.lock();
    auto flush_comp = create_aio_flush_completion(nullptr);
    // 实际下发前释放重放锁。
    m_lock.unlock();

    // 此路径直接提交创建结果，未另行检查关闭时的空返回值。
    io::ImageRequest<I>::aio_flush(&m_image_ctx, flush_comp,
                                   io::FLUSH_SOURCE_INTERNAL, {});
  }
}

// 用结束记录的事务号找到开始记录，决定启动、恢复或取消操作。
template <typename I>
void Replay<I>::handle_event(const journal::OpFinishEvent &event,
                             Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Op finish event: "
                 << "op_tid=" << event.op_tid << dendl;

  bool op_in_progress;
  bool filter_ret_val;
  Context *on_op_complete = nullptr;
  Context *on_op_finish_event = nullptr;
  {
    // 在锁内一次取出执行入口并登记结束回调，避免与关闭重复唤醒。
    std::lock_guard locker{m_lock};
    // 同一镜像上的多个操作按事务编号独立配对。
    auto op_it = m_op_events.find(event.op_tid);
    // 找不到开始记录时按此前已经提交处理，不补做镜像操作。
    if (op_it == m_op_events.end()) {
      ldout(cct, 10) << ": unable to locate associated op: assuming previously "
                     << "committed." << dendl;
      // 放行下一条，并异步确认这条孤立的结束记录。
      on_ready->complete(0);
      m_image_ctx.op_work_queue->queue(on_safe, 0);
      return;
    }

    OpEvent &op_event = op_it->second;
    // 同一操作不能同时登记两份结束通知。
    ceph_assert(op_event.on_finish_safe == nullptr);
    // 保存结束记录的双回调，等待实际操作完成后一起通知。
    op_event.on_finish_ready = on_ready;
    op_event.on_finish_safe = on_safe;
    // 记下操作是否已在开始记录处启动，决定如何传递失败。
    op_in_progress = op_event.op_in_progress;
    // 取出最终结算回调，未启动便失败时由这里释放。
    std::swap(on_op_complete, op_event.on_op_complete);
    // 取出延迟执行或恢复入口，之后在锁外调用。
    std::swap(on_op_finish_event, op_event.on_op_finish_event);

    // special errors which indicate op never started but was recorded
    // as failed in the journal
    // 用日志中记录的错误查专用集合，区别于本次重放返回的错误。
    filter_ret_val = (op_event.op_finish_error_codes.count(event.r) != 0);
  }

  // 原操作失败时不能当作成功结束来启动修改。
  if (event.r < 0) {
    // 已运行的状态机需要自行消费失败并收尾。
    if (op_in_progress) {
      // bubble the error up to the in-progress op to cancel it
      // 把原始错误交给暂停的操作，等待其最终回调。
      on_op_finish_event->complete(event.r);
    } else {
      // op hasn't been started -- bubble the error up since
      // our image is now potentially in an inconsistent state
      // since simple errors should have been caught before
      // creating the op event
      // 未启动时不会再产生实际完成通知，回收两段回调。
      delete on_op_complete;
      delete on_op_finish_event;
      // 仅豁免预先列出的日志错误，其余错误交给统一结算。
      handle_op_complete(event.op_tid, filter_ret_val ? 0 : event.r);
    }
    return;
  }

  // journal recorded success -- apply the op now
  // 成功记录放行延迟的执行链或唤醒已经准备好的状态机。
  on_op_finish_event->complete(0);
}

// 创建快照会影响后续写入，需提前启动并等待准备点。
template <typename I>
void Replay<I>::handle_event(const journal::SnapCreateEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Snap create event" << dendl;

  // 在事务锁内同时登记操作和暂停取下一条的状态。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 用原操作号绑定开始记录与实际创建结果。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 重复编号或已关闭时登记函数已经通知失败。
  if (on_op_complete == nullptr) {
    return;
  }

  // ignore errors caused due to replay
  // 重放时快照已存在可按成功结算。
  op_event->ignore_error_codes = {-EEXIST};

  // avoid lock cycles
  // 通过队列在锁外检查镜像视图，再执行快照创建。
  m_image_ctx.op_work_queue->queue(new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::SnapCreateEvent>(m_image_ctx, event,
                                                            on_op_complete)),
    0);

  // do not process more events until the state machine is ready
  // since it will affect IO
  // 标记已启动，使结束记录可将失败传回创建状态机。
  op_event->op_in_progress = true;
  // 暂存取下一条的许可，等准备好或创建提前失败。
  op_event->on_start_ready = on_ready;
}

// 删除快照先记下开始记录，等结束记录放行才执行。
template <typename I>
void Replay<I>::handle_event(const journal::SnapRemoveEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Snap remove event" << dendl;

  // 持锁安装延迟删除入口，防止关闭看到半初始化事务。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 保存开始记录的提交通知并取得删除完成回调。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 登记失败时不再构造删除操作。
  if (on_op_complete == nullptr) {
    return;
  }

  // 收到放行后先刷新过期视图，再按名称删除。
  op_event->on_op_finish_event = new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::SnapRemoveEvent>(m_image_ctx, event,
                                                            on_op_complete));

  // ignore errors caused due to replay
  // 已经删除的快照无需再次成功删除。
  op_event->ignore_error_codes = {-ENOENT};

  // 允许继续读取对应结束记录，提交结果仍待定。
  on_ready->complete(0);
}

// 先保存改名意图，结束记录到来时按快照编号执行。
template <typename I>
void Replay<I>::handle_event(const journal::SnapRenameEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Snap rename event" << dendl;

  // 锁内关联快照改名和对应的结束事件。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 登记原操作号及开始记录的提交回调。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 关闭或重复事务不能覆盖已有改名状态。
  if (on_op_complete == nullptr) {
    return;
  }

  // 延迟到执行前刷新快照视图，再使用目标名称。
  op_event->on_op_finish_event = new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::SnapRenameEvent>(m_image_ctx, event,
                                                            on_op_complete));

  // ignore errors caused due to replay
  // 本地改名返回目标已存在时按成功结算。
  op_event->ignore_error_codes = {-EEXIST};

  // 立即开放下一条读取，避免阻塞等待结束事件。
  on_ready->complete(0);
}

// 登记快照保护并推迟到结束记录确认后执行。
template <typename I>
void Replay<I>::handle_event(const journal::SnapProtectEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Snap protect event" << dendl;

  // 将保护操作及其错误过滤规则一起发布到事务表。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 按原编号建立保护操作的完成入口。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 登记被拒时无需再通知上游。
  if (on_op_complete == nullptr) {
    return;
  }

  // 操作放行后先按需刷新，再申请保护。
  op_event->on_op_finish_event = new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::SnapProtectEvent>(m_image_ctx, event,
                                                             on_op_complete));

  // ignore errors caused due to replay
  // 保护操作重放返回忙时允许继续提交。
  op_event->ignore_error_codes = {-EBUSY};

  // 放行读取结束记录，暂不确认保护成功。
  on_ready->complete(0);
}

// 解除保护要区分日志已记录的失败和本次执行的返回值。
template <typename I>
void Replay<I>::handle_event(const journal::SnapUnprotectEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Snap unprotect event" << dendl;

  // 持锁登记事务及两组适用阶段不同的错误码。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 以操作编号保留取消保护的开始通知。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 已关闭或重复编号时不替换原执行入口。
  if (on_op_complete == nullptr) {
    return;
  }

  // 放行后刷新镜像状态再执行取消保护。
  op_event->on_op_finish_event = new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::SnapUnprotectEvent>(m_image_ctx,
                                                               event,
                                                               on_op_complete));

  // ignore errors recorded in the journal
  // 原结束记录为忙时跳过尚未启动的操作并按成功结算。
  op_event->op_finish_error_codes = {-EBUSY};

  // ignore errors caused due to replay
  // 本次执行返回参数错误时允许按重复解除保护处理。
  op_event->ignore_error_codes = {-EINVAL};

  // 交还读取许可，使结束记录可以驱动后续判断。
  on_ready->complete(0);
}

// 将回滚动作保留到结束记录到来或正常排空时。
template <typename I>
void Replay<I>::handle_event(const journal::SnapRollbackEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Snap rollback start event" << dendl;

  // 锁内登记回滚，避免并发关闭漏掉其等待入口。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 将回滚结果与原事务号绑定。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 登记失败时不再发起数据回滚。
  if (on_op_complete == nullptr) {
    return;
  }

  // 保存目标快照，执行前先确保镜像视图有效。
  op_event->on_op_finish_event = new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::SnapRollbackEvent>(m_image_ctx,
                                                              event,
                                                              on_op_complete));

  // 只放行事件读取，回滚结果由操作完成回调报告。
  on_ready->complete(0);
}

// 记录镜像改名意图并等待执行许可。
template <typename I>
void Replay<I>::handle_event(const journal::RenameEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Rename event" << dendl;

  // 保护改名事务与延迟执行入口的关联。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 登记镜像改名的开始记录。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 请求被拒时不重复构造改名状态。
  if (on_op_complete == nullptr) {
    return;
  }

  // 放行后先刷新再执行镜像改名。
  op_event->on_op_finish_event = new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::RenameEvent>(m_image_ctx, event,
                                                        on_op_complete));

  // ignore errors caused due to replay
  // 重放改名遇到名称已存在时过滤该错误。
  op_event->ignore_error_codes = {-EEXIST};

  // 允许消费方继续寻找结束记录。
  on_ready->complete(0);
}

// 提前启动容量调整，防止后续写按旧边界分发。
template <typename I>
void Replay<I>::handle_event(const journal::ResizeEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Resize start event" << dendl;

  // 锁内同时安装调整事务和暂扣的放行回调。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 按操作编号建立容量调整的结算入口。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 重复或关闭时不再发起调整。
  if (on_op_complete == nullptr) {
    return;
  }

  // avoid lock cycles
  // 排队执行刷新检查和调整，避免在事务锁内获取镜像操作所需的锁。
  m_image_ctx.op_work_queue->queue(new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::ResizeEvent>(m_image_ctx, event,
                                                        on_op_complete)), 0);

  // do not process more events until the state machine is ready
  // since it will affect IO
  // 标明状态机已运行，结束记录只需将结果传给它。
  op_event->op_in_progress = true;
  // 等容量调整进入可继续重放的阶段再放行后续写入。
  op_event->on_start_ready = on_ready;
}

// 将扁平化推迟到收到结束许可后执行。
template <typename I>
void Replay<I>::handle_event(const journal::FlattenEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Flatten start event" << dendl;

  // 保护扁平化事务及其等待入口。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 登记解除父镜像依赖所对应的操作编号。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 登记失败时不构造扁平化请求。
  if (on_op_complete == nullptr) {
    return;
  }

  // 在执行前检查镜像状态，避免直接沿用旧的父子关系。
  op_event->on_op_finish_event = new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::FlattenEvent>(m_image_ctx, event,
                                                         on_op_complete));

  // ignore errors caused due to replay
  // 本地扁平化返回参数错误时按可忽略结果结算。
  op_event->ignore_error_codes = {-EINVAL};

  // 让消费端继续取得配对记录。
  on_ready->complete(0);
}

// 复制端在分配本地标签时判断无主状态，这里消费标记无需再次发起升降级。
template <typename I>
void Replay<I>::handle_event(const journal::DemotePromoteEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Demote/Promote event" << dendl;
  // 释放下一条读取并直接确认本标记，无需等待数据刷新。
  on_ready->complete(0);
  on_safe->complete(0);
}

// 将快照数量限制作为需要配对的管理操作。
template <typename I>
void Replay<I>::handle_event(const journal::SnapLimitEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Snap limit event" << dendl;

  // 在锁内保存限制变更及其错误规则。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 按操作编号建立快照限制的完成回调。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 关闭或编号重复时不再设置限制。
  if (on_op_complete == nullptr) {
    return;
  }

  // 等待放行后按最新镜像状态执行数量限制变更。
  op_event->on_op_finish_event = new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::SnapLimitEvent>(m_image_ctx,
							   event,
							   on_op_complete));

  // 本地设置上限返回范围错误时按成功处理。
  op_event->ignore_error_codes = {-ERANGE};

  // 先放行读取，等实际执行后才确认开始记录。
  on_ready->complete(0);
}

// 提前启动功能变更，避免后续请求越过功能切换点。
template <typename I>
void Replay<I>::handle_event(const journal::UpdateFeaturesEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Update features event" << dendl;

  // 持锁发布事务及其对后续事件的暂停要求。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 将原操作编号与功能更新的最终结果关联。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 拒绝登记时不再改变功能位。
  if (on_op_complete == nullptr) {
    return;
  }

  // avoid lock cycles
  // 在工作队列中刷新并执行更新，避免持重放锁进入管理操作。
  m_image_ctx.op_work_queue->queue(new C_RefreshIfRequired<I>(
    m_image_ctx, new ExecuteOp<I, journal::UpdateFeaturesEvent>(
      m_image_ctx, event, on_op_complete)), 0);

  // do not process more events until the state machine is ready
  // since it will affect IO
  // 标记已提前执行，结束事件将恢复该状态机。
  op_event->op_in_progress = true;
  // 等更新进入一致阶段才放行取下一条。
  op_event->on_start_ready = on_ready;
}

// 元数据设置将镜像刷新检查放在修改完成之后。
template <typename I>
void Replay<I>::handle_event(const journal::MetadataSetEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Metadata set event" << dendl;

  // 锁内登记键值操作并组装其执行链。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 保留开始记录回调，直到写入及必要刷新都结束。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 未能登记时不移交键值写入。
  if (on_op_complete == nullptr) {
    return;
  }

  // 包装最终回调，让设置成功后有机会刷新镜像视图。
  on_op_complete = new C_RefreshIfRequired<I>(m_image_ctx, on_op_complete);
  // 结束记录放行时异步执行设置，避免直接重入管理接口。
  op_event->on_op_finish_event = util::create_async_context_callback(
    m_image_ctx, new ExecuteOp<I, journal::MetadataSetEvent>(
      m_image_ctx, event, on_op_complete));

  // 可以继续读取事件，元数据结果尚未确认。
  on_ready->complete(0);
}

// 登记元数据删除，成功后按需更新镜像视图。
template <typename I>
void Replay<I>::handle_event(const journal::MetadataRemoveEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": Metadata remove event" << dendl;

  // 将删除入口和缺失错误规则一起写入事务表。
  std::lock_guard locker{m_lock};
  OpEvent *op_event;
  // 绑定键删除与原操作号，供结束记录查找。
  Context *on_op_complete = create_op_context_callback(event.op_tid, on_ready,
                                                       on_safe, &op_event);
  // 登记失败时不再执行删除。
  if (on_op_complete == nullptr) {
    return;
  }

  // 删除结果先经过刷新检查再到事务结算。
  on_op_complete = new C_RefreshIfRequired<I>(m_image_ctx, on_op_complete);
  // 用异步入口等待结束记录放行实际删除。
  op_event->on_op_finish_event = util::create_async_context_callback(
    m_image_ctx, new ExecuteOp<I, journal::MetadataRemoveEvent>(
      m_image_ctx, event, on_op_complete));

  // ignore errors caused due to replay
  // 本地键已不存在时无需重复删除。
  op_event->ignore_error_codes = {-ENOENT};

  // 放行后续读取以便找到对应结束记录。
  on_ready->complete(0);
}

// 已解码为未知类型的事件按空操作处理。
template <typename I>
void Replay<I>::handle_event(const journal::UnknownEvent &event,
			     Context *on_ready, Context *on_safe) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": unknown event" << dendl;
  // 两个通知均成功，区别于解码阶段的坏消息错误。
  on_ready->complete(0);
  on_safe->complete(0);
}

// 修改应答先决定是否放行下一条，再将成功项留给刷新确认。
template <typename I>
void Replay<I>::handle_aio_modify_complete(Context *on_ready, Context *on_safe,
                                           int r, std::set<int> &filters) {
  // 与刷新回调共用锁，避免批次筛选与登记成功项交错。
  std::lock_guard locker{m_lock};
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": on_ready=" << on_ready << ", "
                 << "on_safe=" << on_safe << ", r=" << r << dendl;

  // 达到高水位的放行回调已被移走，此时不能提前恢复。
  if (on_ready != nullptr) {
    // 取下一条不依赖本次修改的成功与否。
    on_ready->complete(0);
  }

  // 先将该操作允许忽略的错误归一为成功。
  if (filters.find(r) != filters.end())
    r = 0;

  // 未过滤的失败不进入等待刷新成功的集合。
  if (r < 0) {
    lderr(cct) << ": AIO modify op failed: " << cpp_strerror(r) << dendl;
    // 异步报告原错误，之后刷新筛选时会排除这条回调。
    m_image_ctx.op_work_queue->queue(on_safe, r);
    return;
  }

  // will be completed after next flush operation completes
  // 修改应答只登记成功项，等批次刷新后再由本地恢复或复制调用方推进各自的提交位置。
  m_aio_modify_safe_contexts.insert(on_safe);
}

// 按刷新批次结算修改，恢复受水位限制的读取并检查关闭等待。
template <typename I>
void Replay<I>::handle_aio_flush_complete(Context *on_flush_safe,
                                          Contexts &on_safe_ctxs, int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": r=" << r << dendl;

  // 刷新失败也要释放本批名额并向仍待通知的事件传递错误。
  if (r < 0) {
    lderr(cct) << ": AIO flush failed: " << cpp_strerror(r) << dendl;
  }

  Context *on_aio_ready = nullptr;
  Context *on_flush = nullptr;
  {
    // 持锁同步更新在途数、暂停回调和成功集合。
    std::lock_guard locker{m_lock};
    // 每次刷新只结算一次，批内条数不能超过未结算总数。
    ceph_assert(m_in_flight_aio_flush > 0);
    ceph_assert(m_in_flight_aio_modify >= on_safe_ctxs.size());
    // 扣除本次刷新及整批修改，包括之前单独报告失败的项。
    --m_in_flight_aio_flush;
    m_in_flight_aio_modify -= on_safe_ctxs.size();

    // 取走高水位暂扣的放行回调，锁外再恢复读取。
    std::swap(on_aio_ready, m_on_aio_ready);
    // 管理操作、刷新和修改全部结束时才可通知关闭。
    if (m_in_flight_op_events == 0 &&
        (m_in_flight_aio_flush + m_in_flight_aio_modify) == 0) {
      on_flush = m_flush_ctx;
    }

    // strip out previously failed on_safe contexts
    // 逐项核对本批回调，仅保留已成功应答的修改。
    for (auto it = on_safe_ctxs.begin(); it != on_safe_ctxs.end(); ) {
      // 从成功集合移除命中项，保留在本批通知列表中。
      if (m_aio_modify_safe_contexts.erase(*it)) {
        ++it;
      } else {
        // 未命中项已单独报错，从列表删除并继续检查下一项。
        it = on_safe_ctxs.erase(it);
      }
    }
  }

  // 已腾出在途额度，在锁外恢复被暂停的消费方。
  if (on_aio_ready != nullptr) {
    ldout(cct, 10) << ": resuming paused AIO" << dendl;
    on_aio_ready->complete(0);
  }

  // 显式刷新有自己的提交通知，排在批内修改之后。
  if (on_flush_safe != nullptr) {
    on_safe_ctxs.push_back(on_flush_safe);
  }
  // 按列表顺序向成功修改和刷新自身传递同一刷新结果。
  for (auto ctx : on_safe_ctxs) {
    ldout(cct, 20) << ": completing safe context: " << ctx << dendl;
    ctx->complete(r);
  }

  // 若本批是最后的在途工作，最后再完成关闭通知。
  if (on_flush != nullptr) {
    ldout(cct, 20) << ": completing flush context: " << on_flush << dendl;
    on_flush->complete(r);
  }
}

// 为管理操作创建唯一事务状态并保存开始记录的提交回调。
template <typename I>
Context *Replay<I>::create_op_context_callback(uint64_t op_tid,
                                               Context *on_ready,
                                               Context *on_safe,
                                               OpEvent **op_event) {
  CephContext *cct = m_image_ctx.cct;
  // 关闭后拒绝新开始记录，避免增加排空工作量。
  if (m_shut_down) {
    ldout(cct, 5) << ": ignoring event after shut down" << dendl;
    // 仍放行读取，通过提交回调异步报告已关闭。
    on_ready->complete(0);
    m_image_ctx.op_work_queue->queue(on_safe, -ESHUTDOWN);
    return nullptr;
  }

  // 调用方必须在同一锁内检查重复编号并插入新事务。
  ceph_assert(ceph_mutex_is_locked(m_lock));
  // 已有相同编号时保留原事务，拒绝第二条开始记录。
  if (m_op_events.count(op_tid) != 0) {
    lderr(cct) << ": duplicate op tid detected: " << op_tid << dendl;

    // on_ready is already async but on failure invoke on_safe async
    // as well
    // 让取下一条的路径继续，重复错误只交给新记录的提交回调。
    on_ready->complete(0);
    m_image_ctx.op_work_queue->queue(on_safe, -EINVAL);
    return nullptr;
  }

  // 成功登记后增加在途数，直到锁外通知完成才扣减。
  ++m_in_flight_op_events;
  // 将新表项交给具体事件处理器补充执行方式。
  *op_event = &m_op_events[op_tid];
  // 开始记录不能在这里只因登记成功就推进进度。
  (*op_event)->on_start_safe = on_safe;

  // 完成入口只携带编号，回调时重新查表。
  Context *on_op_complete = new C_OpOnComplete(this, op_tid);
  // 保存同一入口供未启动便失败的结束记录回收。
  (*op_event)->on_op_complete = on_op_complete;
  return on_op_complete;
}

// 统一结算管理操作的开始和结束记录，再检查是否可以结束重放。
template <typename I>
void Replay<I>::handle_op_complete(uint64_t op_tid, int r) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << ": op_tid=" << op_tid << ", "
                 << "r=" << r << dendl;

  OpEvent op_event;
  bool shutting_down = false;
  {
    // 在锁内找到唯一事务，移出后才允许回调重入。
    std::lock_guard locker{m_lock};
    auto op_it = m_op_events.find(op_tid);
    ceph_assert(op_it != m_op_events.end());

    // 将所有通知转移到局部状态，避免在表内重复完成。
    op_event = std::move(op_it->second);
    // 此时在途计数仍保留，关闭必须等锁外通知结束。
    m_op_events.erase(op_it);

    // 若关闭已经开始，允许正常排空时没有配对的结束记录。
    if (m_shut_down) {
      ceph_assert(m_flush_ctx != nullptr);
      shutting_down = true;
    }
  }

  // 仍扣着开始许可只应发生在准备点之前的非重启错误。
  ceph_assert(op_event.on_start_ready == nullptr || (r < 0 && r != -ERESTART));
  // 操作提前失败时消费方还在等开始事件放行。
  if (op_event.on_start_ready != nullptr) {
    // blocking op event failed before it became ready
    // 此时不应已登记结束记录的回调。
    ceph_assert(op_event.on_finish_ready == nullptr &&
                op_event.on_finish_safe == nullptr);

    // 释放开始记录的等待，失败另由提交回调传递。
    op_event.on_start_ready->complete(0);
  } else {
    // event kicked off by OpFinishEvent
    // 正常执行应有结束记录的两个回调，关闭排空例外。
    ceph_assert((op_event.on_finish_ready != nullptr &&
                 op_event.on_finish_safe != nullptr) || shutting_down);
  }

  // 若仍留有未取走的等待入口，将本次结果传给它。
  if (op_event.on_op_finish_event != nullptr) {
    op_event.on_op_finish_event->complete(r);
  }

  // 结束记录已经到达时放行其后的事件。
  if (op_event.on_finish_ready != nullptr) {
    op_event.on_finish_ready->complete(0);
  }

  // filter out errors caused by replay of the same op
  // 仅把本操作明确允许的重复执行错误改为成功。
  if (r < 0 && op_event.ignore_error_codes.count(r) != 0) {
    r = 0;
  }

  // 开始记录总要收到最终结果。
  op_event.on_start_safe->complete(r);
  // 结束记录可能因早期失败或关闭而缺席，有则共享同一结果。
  if (op_event.on_finish_safe != nullptr) {
    op_event.on_finish_safe->complete(r);
  }

  // shut down request might have occurred while lock was
  // dropped -- handle if pending
  Context *on_flush = nullptr;
  {
    // 重新取锁，锁外通知期间可能有新的关闭请求到达。
    std::lock_guard locker{m_lock};
    ceph_assert(m_in_flight_op_events > 0);
    // 到此事务的所有通知都已发出，才能减少在途计数。
    --m_in_flight_op_events;
    // 若仍有刷新或修改，关闭通知留给最后完成的一方。
    if (m_in_flight_op_events == 0 &&
        (m_in_flight_aio_flush + m_in_flight_aio_modify) == 0) {
      on_flush = m_flush_ctx;
    }
  }
  // 由管理操作结束排空时，操作错误已通过各事件单独交付。
  if (on_flush != nullptr) {
    // 异步通知关闭完成，避免直接重入销毁流程。
    m_image_ctx.op_work_queue->queue(on_flush, 0);
  }
}

// 登记异步修改，根据未划批数决定刷新，根据总在途数决定暂停。
template <typename I>
io::AioCompletion *
Replay<I>::create_aio_modify_completion(Context *on_ready,
                                        Context *on_safe,
                                        io::aio_type_t aio_type,
                                        bool *flush_required,
                                        std::set<int> &&filters) {
  // 在同一锁内登记回调并更新两种水位，防止刷新截走半批状态。
  std::lock_guard locker{m_lock};
  CephContext *cct = m_image_ctx.cct;
  // 上一次因高水位暂停后，调用方必须等恢复通知再提交。
  ceph_assert(m_on_aio_ready == nullptr);

  // 关闭后不增加修改计数，也不生成完成对象。
  if (m_shut_down) {
    ldout(cct, 5) << ": ignoring event after shut down" << dendl;
    // 放行读取并异步拒绝本条，调用方收到空指针。
    on_ready->complete(0);
    m_image_ctx.op_work_queue->queue(on_safe, -ESHUTDOWN);
    return nullptr;
  }

  // 在途修改跨刷新批次累计，到所属刷新完成才扣除。
  ++m_in_flight_aio_modify;
  // 先按顺序登记提交回调，成功与否由修改应答另行标记。
  m_aio_modify_unsafe_contexts.push_back(on_safe);

  // FLUSH if we hit the low-water mark -- on_safe contexts are
  // completed by flushes-only so that we don't move the journal
  // commit position until safely on-disk

  // 低水位只统计尚未划给某次刷新的条数。
  *flush_required = (m_aio_modify_unsafe_contexts.size() ==
                       IN_FLIGHT_IO_LOW_WATER_MARK);
  if (*flush_required) {
    ldout(cct, 10) << ": hit AIO replay low-water mark: scheduling flush"
                   << dendl;
  }

  // READY for more events if:
  // * not at high-water mark for IO
  // * in-flight ops are at a consistent point (snap create has IO flushed,
  //   shrink has adjusted clip boundary, etc) -- should have already been
  //   flagged not-ready
  // 高水位还包括已交给刷新但尚未结算的修改。
  if (m_in_flight_aio_modify == IN_FLIGHT_IO_HIGH_WATER_MARK) {
    ldout(cct, 10) << ": hit AIO replay high-water mark: pausing replay"
                   << dendl;
    ceph_assert(m_on_aio_ready == nullptr);
    // 移走放行回调，修改应答时便不会提前恢复消费。
    std::swap(m_on_aio_ready, on_ready);
  }

  // when the modification is ACKed by librbd, we can process the next
  // event. when flushed, the completion of the next flush will fire the
  // on_safe callback
  // 建立与请求类型匹配的完成对象，过滤规则随本次修改一起移交。
  auto aio_comp = io::AioCompletion::create_and_start<Context>(
    new C_AioModifyComplete(this, on_ready, on_safe, std::move(filters)),
    util::get_image_ctx(&m_image_ctx), aio_type);
  return aio_comp;
}

// 创建刷新完成对象并将此前待刷新的修改划入本批。
template <typename I>
io::AioCompletion *Replay<I>::create_aio_flush_completion(Context *on_safe) {
  // 调用方须持有批次锁，确保没有修改同时加入当前列表。
  ceph_assert(ceph_mutex_is_locked(m_lock));

  CephContext *cct = m_image_ctx.cct;
  // 关闭后不再建立新批次。
  if (m_shut_down) {
    ldout(cct, 5) << ": ignoring event after shut down" << dendl;
    // 内部刷新没有单独通知，显式刷新则异步报告关闭错误。
    if (on_safe != nullptr) {
      m_image_ctx.op_work_queue->queue(on_safe, -ESHUTDOWN);
    }
    return nullptr;
  }

  // 即使没有待刷新修改，也要跟踪刷新本身的完成。
  ++m_in_flight_aio_flush;

  // associate all prior write/discard ops to this flush request
  // 把本次刷新通知和此前登记的修改交给同一个完成对象。
  auto aio_comp = io::AioCompletion::create_and_start<Context>(
      new C_AioFlushComplete(this, on_safe,
                             std::move(m_aio_modify_unsafe_contexts)),
      util::get_image_ctx(&m_image_ctx), io::AIO_TYPE_FLUSH);
  // 清空待划批列表，让后来的修改只属于下一次刷新。
  m_aio_modify_unsafe_contexts.clear();
  return aio_comp;
}

// 按当前镜像大小检查起始字节是否已完全越界。
template <typename I>
bool Replay<I>::clipped_io(uint64_t image_offset, io::AioCompletion *aio_comp) {
  CephContext *cct = m_image_ctx.cct;

  // 共享持有镜像锁读取容量，避免与调整大小时的更新交错。
  m_image_ctx.image_lock.lock_shared();
  size_t image_size = m_image_ctx.size;
  // 只保留容量快照，完成空请求前释放镜像锁。
  m_image_ctx.image_lock.unlock_shared();

  // 起点等于容量也无可写字节，此处不裁剪仅尾部越界的请求。
  if (image_offset >= image_size) {
    // rbd-mirror image sync might race an IO event w/ associated resize between
    // the point the peer is registered and the sync point is created, so no-op
    // IO events beyond the current image extents since under normal conditions
    // it wouldn't have been recorded in the journal
    ldout(cct, 5) << ": no-op IO event beyond image size" << dendl;
    // 零子请求可能立即触发完成，先临时持有引用。
    aio_comp->get();
    // 不发对象请求，仍让修改走正常应答和批次结算。
    aio_comp->set_request_count(0);
    // 释放临时引用后调用方不得再次提交这个完成对象。
    aio_comp->put();
    return true;
  }

  // 起点在镜像内，由正常镜像请求路径继续处理。
  return false;
}

} // namespace journal
} // namespace librbd

template class librbd::journal::Replay<librbd::ImageCtx>;
