// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Replayer.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/perf_counters_collection.h"
#include "common/perf_counters_key.h"
#include "common/Timer.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/journal/Replay.h"
#include "journal/Journaler.h"
#include "journal/JournalMetadataListener.h"
#include "journal/ReplayHandler.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/image_replayer/CloseImageRequest.h"
#include "tools/rbd_mirror/image_replayer/ReplayerListener.h"
#include "tools/rbd_mirror/image_replayer/Utils.h"
#include "tools/rbd_mirror/image_replayer/journal/EventPreprocessor.h"
#include "tools/rbd_mirror/image_replayer/journal/ReplayStatusFormatter.h"
#include "tools/rbd_mirror/image_replayer/journal/StateBuilder.h"

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::journal::" \
                           << "Replayer: " << this << " " << __func__ << ": "

extern PerfCounters *g_journal_perf_counters;

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

namespace {

// 按源事件时间和配置的延迟秒数计算仍需等待的整秒数。
uint32_t calculate_replay_delay(const utime_t &event_time,
                                int mirroring_replay_delay) {
  // 配置为零或负数时立即处理。
  if (mirroring_replay_delay <= 0) {
    return 0;
  }

  utime_t now = ceph_clock_now();
  // 日志传输和排队已耗尽延迟时不再等待。
  if (event_time + mirroring_replay_delay <= now) {
    return 0;
  }

  // ensure it is rounded up when converting to integer
  // 正的剩余时间加一秒再转整数，恰好整秒时也会多加一秒。
  return (event_time + mirroring_replay_delay - now) + 1;
}

} // anonymous namespace

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;

// 提交回调独占原条目，允许就绪回调提前复用回放器的暂存区。
template <typename I>
struct Replayer<I>::C_ReplayCommitted : public Context {
  // 借用回放器，事件计数使关闭路径等待本次收尾。
  Replayer* replayer;
  // 保留远端确认所需的原始提交编号。
  ReplayEntry replay_entry;
  // 按条保存编码字节数，避免读到下一条的长度。
  uint64_t replay_bytes;
  // 保存延迟等待结束后的起始时刻。
  utime_t replay_start_time;

  // 移入原始条目并复制本条的计量信息。
  C_ReplayCommitted(Replayer* replayer, ReplayEntry &&replay_entry,
                    uint64_t replay_bytes, const utime_t &replay_start_time)
    : replayer(replayer), replay_entry(std::move(replay_entry)),
      replay_bytes(replay_bytes), replay_start_time(replay_start_time) {
  }

  // 将本地提交结果和对应远端条目一起交还回放器。
  void finish(int r) override {
    replayer->handle_process_entry_safe(replay_entry, replay_bytes,
                                        replay_start_time, r);
  }
};

// 接收远端日志元数据通知，稍后重新读取客户端缓存。
template <typename I>
struct Replayer<I>::RemoteJournalerListener
  : public ::journal::JournalMetadataListener {
  // 通过所属回放器取得队列和普通操作跟踪器。
  Replayer* replayer;

  // 将监听生命周期绑定到安装它的回放器。
  RemoteJournalerListener(Replayer* replayer) : replayer(replayer) {}

  // 通知只触发复查，不将传入的元数据指针带出回调。
  void handle_update(::journal::JournalMetadata*) override {
    // 排队前登记在途操作，使关闭路径等候这次检查。
    auto ctx = new C_TrackedOp(
      replayer->m_in_flight_op_tracker,
      new LambdaContext([this](int r) {
        // 在工作线程复查客户端是否仍能接收日志。
        replayer->handle_remote_journal_metadata_updated();
      }));
    // 将复查排入工作队列，避免在元数据通知栈内直接处理。
    replayer->m_threads->work_queue->queue(ctx, 0);
  }
};

// 将远端日志读取器的可读和结束信号接入本地状态机。
template <typename I>
struct Replayer<I>::RemoteReplayHandler : public ::journal::ReplayHandler {
  // 借用启动实时读取的回放器。
  Replayer* replayer;

  // 记录后续通知要送达的实例。
  RemoteReplayHandler(Replayer* replayer) : replayer(replayer) {}
  // 读取停止后由回放器回收此处理器。
  ~RemoteReplayHandler() override {};

  // 可读通知只触发尝试取条目，不保证此时仍有数据。
  void handle_entries_available() override {
    replayer->handle_replay_ready();
  }

  // 将读取结束转换为上层可查询的停止状态。
  void handle_complete(int r) override {
    std::string error;
    // 单独标明自动调节缓存内存不足的情况。
    if (r == -ENOMEM) {
      error = "not enough memory in autotune cache";
    // 其他负值保留底层错误说明。
    } else if (r < 0) {
      error = "replay completed with error: " + cpp_strerror(r);
    }
    // 正常结束也要停止继续取条目。
    replayer->handle_replay_complete(r, error);
  }
};

// 将本地日志的角色变化和管理请求转成回放停止信号。
template <typename I>
struct Replayer<I>::LocalJournalListener
  : public librbd::journal::Listener {
  // 引用当前外部回放所在的实例。
  Replayer* replayer;

  // 每次重建本地外部回放都会重新绑定监听。
  LocalJournalListener(Replayer* replayer) : replayer(replayer) {
  }

  // 本地日志关闭时停止接收新事件。
  void handle_close() override {
    replayer->handle_replay_complete(0, "");
  }

  // 强制提升意味着本地已成为主端，按正常停止处理。
  void handle_promoted() override {
    replayer->handle_replay_complete(0, "force promoted");
  }

  // 重同步还须设置专用标志，让上层选择重建路径。
  void handle_resync() override {
    replayer->handle_resync_image();
  }
};

// 绑定引导留下的状态和通知对象，为这份回放实例创建独立状态锁。
template <typename I>
Replayer<I>::Replayer(
    Threads<I>* threads,
    const std::string& local_mirror_uuid,
    StateBuilder<I>* state_builder,
    ReplayerListener* replayer_listener)
  : m_threads(threads),
    m_local_mirror_uuid(local_mirror_uuid),
    m_state_builder(state_builder),
    m_replayer_listener(replayer_listener),
    m_lock(ceph::make_mutex(librbd::util::unique_lock_name(
      "rbd::mirror::image_replayer::journal::Replayer", this))) {
  dout(10) << dendl;
}

// 析构只检查资源回收结果，异步关闭必须提前完成。
template <typename I>
Replayer<I>::~Replayer() {
  dout(10) << dendl;

  {
    std::unique_lock locker{m_lock};
    unregister_perf_counters();
  }

  // 双端监听和事件辅助对象都不应再持有回放上下文。
  ceph_assert(m_remote_listener == nullptr);
  ceph_assert(m_local_journal_listener == nullptr);
  ceph_assert(m_local_journal_replay == nullptr);
  ceph_assert(m_remote_replay_handler == nullptr);
  ceph_assert(m_event_preprocessor == nullptr);
  ceph_assert(m_replay_status_formatter == nullptr);
  // 两类定时任务均须退出，本地映像也应已交还。
  ceph_assert(m_delayed_preprocess_task == nullptr);
  ceph_assert(m_flush_local_replay_task == nullptr);
  ceph_assert(m_state_builder->local_image_ctx == nullptr);
}

// 从已打开的本地映像取得初始身份，再启动远端日志。
template <typename I>
void Replayer<I>::init(Context* on_finish) {
  dout(10) << dendl;

  {
    auto local_image_ctx = m_state_builder->local_image_ctx;
    // 在映像共享锁下读取名称，防止与改名更新交错。
    std::shared_lock image_locker{local_image_ctx->image_lock};
    m_image_spec = util::compute_image_spec(local_image_ctx->md_ctx,
                                            local_image_ctx->name);
  }

  {
    std::unique_lock locker{m_lock};
    register_perf_counters();
  }

  // 初始化回调独占槽位，成功通知或失败清理时取走。
  ceph_assert(m_on_init_shutdown == nullptr);
  m_on_init_shutdown = on_finish;

  // 远端初始化完成前不启动本地外部回放。
  init_remote_journaler();
}

// 关闭先禁止新工作，再分层等待可能使用本地资源的操作。
template <typename I>
void Replayer<I>::shut_down(Context* on_finish) {
  dout(10) << dendl;

  // 在状态锁下登记关闭通知，与初始化回调返回后的复查互斥。
  std::unique_lock locker{m_lock};
  ceph_assert(m_on_init_shutdown == nullptr);
  m_on_init_shutdown = on_finish;

  // 初始化已交付结果但还没重新拿锁时，由初始化路径接手关闭。
  if (m_state == STATE_INIT) {
    // raced with the last piece of the init state machine
    return;
  // 正在回放时先切到完成态，后续可读通知将直接返回。
  } else if (m_state == STATE_REPLAYING) {
    m_state = STATE_COMPLETE;
  }

  // if shutting down due to an error notification, we don't
  // need to propagate the same error again
  // 本轮关闭独立记录清理错误，避免重复上报先前的回放错误。
  m_error_code = 0;
  m_error_description = "";

  // 撤销尚未到期的事件并按需归还计数。
  cancel_delayed_preprocess_task();
  // 停止等待中的进度刷新，防止关闭后再定时发起。
  cancel_flush_local_replay_task();
  // 换标签也会停启本地回放，先让它完成。
  wait_for_flush();
}

// 将调用方要求的刷新纳入关闭前必须等待的普通操作。
template <typename I>
void Replayer<I>::flush(Context* on_finish) {
  dout(10) << dendl;

  // 包装回调，使本地与远端两段刷新共用一次计数。
  flush_local_replay(new C_TrackedOp(m_in_flight_op_tracker, on_finish));
}

// 查询当前复制进度，允许异步补取缺失标签。
template <typename I>
bool Replayer<I>::get_replay_status(std::string* description,
                                    Context* on_finish) {
  dout(10) << dendl;

  // 在状态锁下检查查询接口并登记本次使用。
  std::unique_lock locker{m_lock};
  // 格式化器尚不可用时不启动补查。
  if (m_replay_status_formatter == nullptr) {
    derr << "replay not running" << dendl;
    // 离锁交还回调，避免上层重入时再次竞争状态锁。
    locker.unlock();

    on_finish->complete(-EAGAIN);
    return false;
  }

  // 异步补查可能跨越关闭请求，完成前保留在途计数。
  on_finish = new C_TrackedOp(m_in_flight_op_tracker, on_finish);
  // 布尔值指示描述是否已同步写好。
  return m_replay_status_formatter->get_or_send_update(description,
                                                       on_finish);
}

// 初始化远端日志客户端，以便读取注册缓存并订阅更新。
template <typename I>
void Replayer<I>::init_remote_journaler() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    Replayer, &Replayer<I>::handle_init_remote_journaler>(this);
  // 由初始化回调决定能否开始本地外部回放。
  m_state_builder->remote_journaler->init(ctx);
}

// 先安装元数据监听，再从缓存验证引导期间可能变化的注册状态。
template <typename I>
void Replayer<I>::handle_init_remote_journaler(int r) {
  dout(10) << "r=" << r << dendl;

  // 持锁串行化监听安装、错误登记和启动决策。
  std::unique_lock locker{m_lock};
  // 初始化失败时还没有实时读取，直接走本地关闭链。
  if (r < 0) {
    derr << "failed to initialize remote journal: " << cpp_strerror(r) << dendl;
    // 保存错误供最终初始化回调返回。
    handle_replay_complete(locker, r, "error initializing remote journal");
    close_local_image();
    return;
  }

  // listen for metadata updates to check for disconnect events
  ceph_assert(m_remote_listener == nullptr);
  m_remote_listener = new RemoteJournalerListener(this);
  // 先订阅后查缓存，覆盖检查前后发生的断连。
  m_state_builder->remote_journaler->add_listener(m_remote_listener);

  cls::journal::Client remote_client;
  // 远端以本端站点标识登记此镜像客户端。
  r = m_state_builder->remote_journaler->get_cached_client(m_local_mirror_uuid,
                                                           &remote_client);
  // 初次检查取不到记录时不能在未知身份下开始回放。
  if (r < 0) {
    derr << "error retrieving remote journal client: " << cpp_strerror(r)
         << dendl;
    handle_replay_complete(locker, r, "error retrieving remote journal client");
    close_local_image();
    return;
  }

  std::string error;
  // 把解码结果写入共享记录，供后续事件预处理使用。
  r = validate_remote_client_state(remote_client,
                                   &m_state_builder->remote_client_meta,
                                   &m_resync_requested, &error);
  // 注册损坏或匹配的客户端已断连时带错误清理。
  if (r < 0) {
    handle_replay_complete(locker, r, error);
    close_local_image();
    return;
  }

  // 远端可用后才向本地日志申请外部回放接口。
  start_external_replay(locker);
}

// 在回放状态锁内取得本地映像共享锁，固定日志引用。
template <typename I>
void Replayer<I>::start_external_replay(std::unique_lock<ceph::mutex>& locker) {
  dout(10) << dendl;

  auto local_image_ctx = m_state_builder->local_image_ctx;
  // 保护日志指针读取和启动请求，避免与映像关闭交错。
  std::shared_lock local_image_locker{local_image_ctx->image_lock};

  ceph_assert(m_local_journal == nullptr);
  // 以引用计数持有本地日志，后续换代时重新获取。
  m_local_journal = local_image_ctx->journal;
  // 引导检查后日志仍可能被关闭。
  if (m_local_journal == nullptr) {
    // 先释放映像锁再进入可能关闭映像的错误路径。
    local_image_locker.unlock();

    derr << "local image journal closed" << dendl;
    handle_replay_complete(locker, -EINVAL, "error accessing local journal");
    close_local_image();
    return;
  }

  // safe to hold pointer to journal after external playback starts
  Context *start_ctx = create_context_callback<
    Replayer, &Replayer<I>::handle_start_external_replay>(this);
  // 本地日志异步提供回放接口，启动回调负责检查结果。
  m_local_journal->start_external_replay(&m_local_journal_replay, start_ctx);
}

// 外部回放就绪后通知上层，再接通远端实时读取。
template <typename I>
void Replayer<I>::handle_start_external_replay(int r) {
  dout(10) << "r=" << r << dendl;

  // 重新取状态锁，协调初始化结果交付和关闭请求。
  std::unique_lock locker{m_lock};
  // 启动失败时无可用接口，需要沿关闭链交回初始化错误。
  if (r < 0) {
    ceph_assert(m_local_journal_replay == nullptr);
    derr << "error starting external replay on local image "
         << m_state_builder->local_image_ctx->id << ": "
         << cpp_strerror(r) << dendl;

    handle_replay_complete(locker, r, "error starting replay on local image");
    close_local_image();
    return;
  }

  // 上层可能在初始化通知中要求关闭，此时不可继续启动。
  if (!notify_init_complete(locker)) {
    return;
  }

  // 进入可回放状态后，监听到的角色变化可以触发停止通知。
  m_state = STATE_REPLAYING;

  // check for resync/promotion state after adding listener
  // 安装监听并检查启动空窗内是否已提升或要求重同步。
  if (!add_local_journal_listener(locker)) {
    return;
  }

  // start remote journal replay
  // 让事件预处理器直接使用已验证的客户端快照映射。
  m_event_preprocessor = EventPreprocessor<I>::create(
    *m_state_builder->local_image_ctx, *m_state_builder->remote_journaler,
    m_local_mirror_uuid, &m_state_builder->remote_client_meta,
    m_threads->work_queue);
  // 状态查询从同一远端日志比较映像和本端客户端的位置。
  m_replay_status_formatter = ReplayStatusFormatter<I>::create(
    m_state_builder->remote_journaler, m_local_mirror_uuid);

  auto cct = static_cast<CephContext *>(m_state_builder->local_image_ctx->cct);
  // 从配置读取实时日志轮询间隔，单位为秒。
  double poll_seconds = cct->_conf.get_val<double>(
    "rbd_mirror_journal_poll_age");
  // 在启动前备好接收可读和结束通知的处理器。
  m_remote_replay_handler = new RemoteReplayHandler(this);
  // 从此由远端日志可读通知驱动逐条回放。
  m_state_builder->remote_journaler->start_live_replay(m_remote_replay_handler,
                                                       poll_seconds);

  // 让上层重新查询已进入回放的映像状态。
  notify_status_updated();
}

// 先接收未来的管理事件，再检查安装监听之前已发生的变化。
template <typename I>
bool Replayer<I>::add_local_journal_listener(
    std::unique_lock<ceph::mutex>& locker) {
  dout(10) << dendl;

  // listen for promotion and resync requests against local journal
  ceph_assert(m_local_journal_listener == nullptr);
  m_local_journal_listener = new LocalJournalListener(this);
  // 订阅关闭、提升和重同步通知，换标签后也要重新订阅。
  m_local_journal->add_listener(m_local_journal_listener);

  // verify that the local image wasn't force-promoted and that a resync hasn't
  // been requested now that we are listening for events
  // 若当前已持有主标签，继续从远端写入会违背本地角色。
  if (m_local_journal->is_tag_owner()) {
    dout(10) << "local image force-promoted" << dendl;
    handle_replay_complete(locker, 0, "force promoted");
    return false;
  }

  bool resync_requested = false;
  // 读取本地日志记录的重同步请求，补查注册监听前的变化。
  int r = m_local_journal->is_resync_requested(&resync_requested);
  // 查询失败以错误结束，不能假定允许继续。
  if (r < 0) {
    dout(10) << "failed to determine resync state: " << cpp_strerror(r)
             << dendl;
    handle_replay_complete(locker, r, "error parsing resync state");
    return false;
  // 此分支以成功码停止启动，没有直接设置成员重同步标志。
  } else if (resync_requested) {
    dout(10) << "local image resync requested" << dendl;
    handle_replay_complete(locker, 0, "resync requested");
    return false;
  }

  // 未发现角色或同步冲突，允许启动读取或继续切换标签。
  return true;
}

// 交付初始化成功时临时解锁，让上层可以立即要求停止。
template <typename I>
bool Replayer<I>::notify_init_complete(std::unique_lock<ceph::mutex>& locker) {
  dout(10) << dendl;

  // 调用者必须仍处在受状态锁保护的初始化阶段。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  ceph_assert(m_state == STATE_INIT);

  // notify that init has completed
  Context *on_finish = nullptr;
  // 先腾空槽位，避免关闭回调覆盖本次初始化回调。
  std::swap(m_on_init_shutdown, on_finish);

  // 离锁通知以允许同步重入，返回后重新检查槽位。
  locker.unlock();
  on_finish->complete(0);
  locker.lock();

  // 槽位再次非空只能是关闭请求，直接关闭本地映像。
  if (m_on_init_shutdown != nullptr) {
    // shut down requested after we notified init complete but before we
    // grabbed the lock
    close_local_image();
    return false;
  }

  // 未收到关闭请求，调用者仍持锁并可以切换到回放态。
  return true;
}

// 最终停止前等待换标签的停启流程退出，避免重复关闭本地接口。
template <typename I>
void Replayer<I>::wait_for_flush() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // ensure that we don't have two concurrent local journal replay shut downs
  dout(10) << dendl;
  // 即使当前没有换代操作，也把后续加锁步骤送回工作队列。
  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      Replayer<I>, &Replayer<I>::handle_wait_for_flush>(this));
  // 这里只等换代计数，普通刷新由另一组在途计数跟踪。
  m_flush_tracker.wait_for_ops(ctx);
}

// 换代操作已经归还接口控制权，可以开始最终停止。
template <typename I>
void Replayer<I>::handle_wait_for_flush(int r) {
  dout(10) << "r=" << r << dendl;

  // 让本地回放先释放可能仍在批量等待的事件。
  shut_down_local_journal_replay();
}

// 停止本地回放，促使滞留的操作进入完成或取消路径。
template <typename I>
void Replayer<I>::shut_down_local_journal_replay() {
  // 在锁内判断换代或初始化是否已留下有效接口。
  std::unique_lock locker{m_lock};

  // 没有回放接口可关时仍要等待已取出的事件。
  if (m_local_journal_replay == nullptr) {
    wait_for_event_replay();
    return;
  }

  // It's required to stop the local journal replay state machine prior to
  // waiting for the events to complete. This is to ensure that IO is properly
  // flushed (it might be batched), wait for any running ops to complete, and
  // to cancel any ops waiting for their associated OnFinish events.
  dout(10) << dendl;
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_shut_down_local_journal_replay>(this);
  // 最终关闭允许取消等待配对结束事件的操作，区别于正常换代。
  m_local_journal_replay->shut_down(true, ctx);
}

// 记录停止错误，继续等待事件归还其引用。
template <typename I>
void Replayer<I>::handle_shut_down_local_journal_replay(int r) {
  dout(10) << "r=" << r << dendl;

  // 在状态锁内更新关闭结果并安排下一阶段。
  std::unique_lock locker{m_lock};
  // 本地停止失败也不能跳过事件排空。
  if (r < 0) {
    derr << "error shutting down journal replay: " << cpp_strerror(r) << dendl;
    handle_replay_error(r, "failed to shut down local journal replay");
  }

  // 等待提交、取消或错误路径分别归还事件计数。
  wait_for_event_replay();
}

// 异步等待所有已取条目完成，不在状态锁内阻塞工作线程。
template <typename I>
void Replayer<I>::wait_for_event_replay() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  dout(10) << dendl;
  // 回调转入工作队列，避免计数已为零时同步重入状态锁。
  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      Replayer<I>, &Replayer<I>::handle_wait_for_event_replay>(this));
  // 计数涵盖延迟等待、预处理以及提交后的排队收尾。
  m_event_replay_tracker.wait_for_ops(ctx);
}

// 事件不再访问本地映像，可以拆除本地监听和回放接口。
template <typename I>
void Replayer<I>::handle_wait_for_event_replay(int r) {
  dout(10) << "r=" << r << dendl;

  // 重新取得状态锁，串行修改本地资源指针。
  std::unique_lock locker{m_lock};
  close_local_image();
}

// 按依赖顺序解除本地监听、外部回放和映像引用。
template <typename I>
void Replayer<I>::close_local_image() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  // 没有打开的本地映像时仍要检查远端读取是否需停止。
  if (m_state_builder->local_image_ctx == nullptr) {
    stop_remote_journaler_replay();
    return;
  }

  dout(10) << dendl;
  // 只有成功安装过本地监听才需要注销。
  if (m_local_journal_listener != nullptr) {
    // blocks if listener notification is in-progress
    // 注销等待正在执行的通知退出，返回后才删除监听对象。
    m_local_journal->remove_listener(m_local_journal_listener);
    delete m_local_journal_listener;
    m_local_journal_listener = nullptr;
  }

  // 初始化中途失败时可能没有外部回放需要解除。
  if (m_local_journal_replay != nullptr) {
    // 交还日志持有的回放接口，随后清除借用指针。
    m_local_journal->stop_external_replay();
    m_local_journal_replay = nullptr;
  }

  // 已无在途事件，此时可以释放借用本地映像的预处理器。
  if (m_event_preprocessor != nullptr) {
    image_replayer::journal::EventPreprocessor<I>::destroy(
      m_event_preprocessor);
    m_event_preprocessor = nullptr;
  }

  // 释放回放器额外持有的日志引用。
  m_local_journal.reset();

  // NOTE: it's important to ensure that the local image is fully
  // closed before attempting to close the remote journal in
  // case the remote cluster is unreachable
  ceph_assert(m_state_builder->local_image_ctx != nullptr);
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_close_local_image>(this);
  // 将共享指针槽交给关闭请求，完成时该槽应已清空。
  auto request = image_replayer::CloseImageRequest<I>::create(
    &m_state_builder->local_image_ctx, ctx);
  // 等本地映像关闭后才尝试停止可能受网络故障影响的远端读取。
  request->send();
}


// 本地关闭结果计入最终错误，远端清理仍继续。
template <typename I>
void Replayer<I>::handle_close_local_image(int r) {
  dout(10) << "r=" << r << dendl;

  // 持锁记录错误并检查共享映像指针的交还情况。
  std::unique_lock locker{m_lock};
  // 关闭出错时保留首个错误，避免后续远端错误将其覆盖。
  if (r < 0) {
    derr << "error closing local image: " << cpp_strerror(r) << dendl;
    handle_replay_error(r, "failed to close local image");
  }

  // 以指针已清空为本地关闭完成的前提。
  ceph_assert(m_state_builder->local_image_ctx == nullptr);
  // 转入实时读取的停止流程。
  stop_remote_journaler_replay();
}

// 仅停止远端日志读取，日志句柄本身留给状态构造器关闭。
template <typename I>
void Replayer<I>::stop_remote_journaler_replay() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 句柄未建立时直接排空其他在途工作。
  if (m_state_builder->remote_journaler == nullptr) {
    wait_for_in_flight_ops();
    return;
  // 初始化未走到实时读取时没有读取处理器要回收。
  } else if (m_remote_replay_handler == nullptr) {
    wait_for_in_flight_ops();
    return;
  }

  dout(10) << dendl;
  // 将停止结果转回工作队列，后续回调会重新取得状态锁。
  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      Replayer<I>, &Replayer<I>::handle_stop_remote_journaler_replay>(this));
  // 等停止回调后再删除接收远端可读通知的对象。
  m_state_builder->remote_journaler->stop_replay(ctx);
}

// 远端读取结束后回收处理器，不因停止错误跳过后续清理。
template <typename I>
void Replayer<I>::handle_stop_remote_journaler_replay(int r) {
  dout(10) << "r=" << r << dendl;

  // 锁内撤下处理器并保留关闭期间的首个错误。
  std::unique_lock locker{m_lock};
  // 停止失败也需要向最终调用者报告。
  if (r < 0) {
    derr << "failed to stop remote journaler replay : " << cpp_strerror(r)
         << dendl;
    handle_replay_error(r, "failed to stop remote journaler replay");
  }

  // 处理器生命周期止于停止回调。
  delete m_remote_replay_handler;
  m_remote_replay_handler = nullptr;

  // 继续等待已经排队的状态查询和通知。
  wait_for_in_flight_ops();
}

// 截断元数据通知来源，再等待已登记的普通操作。
template <typename I>
void Replayer<I>::wait_for_in_flight_ops() {
  dout(10) << dendl;
  // 初始化中途失败也可能已经装好远端监听。
  if (m_remote_listener != nullptr) {
    // 先从远端日志移除监听，再释放对应对象。
    m_state_builder->remote_journaler->remove_listener(m_remote_listener);
    delete m_remote_listener;
    m_remote_listener = nullptr;
  }

  // 将最终通知排到工作线程，避免在等待注册时重入。
  auto ctx = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      Replayer<I>, &Replayer<I>::handle_wait_for_in_flight_ops>(this));
  // 此处等待的还包括异步标签补查和刷新回调。
  m_in_flight_op_tracker.wait_for_ops(ctx);
}

// 排空普通操作后统一完成初始化失败或关闭通知。
template <typename I>
void Replayer<I>::handle_wait_for_in_flight_ops(int r) {
  dout(10) << "r=" << r << dendl;

  // 状态补查已结束，此时才能释放其标签缓存。
  ReplayStatusFormatter<I>::destroy(m_replay_status_formatter);
  m_replay_status_formatter = nullptr;

  Context* on_init_shutdown = nullptr;
  {
    // 在锁内取走唯一通知并公布完成态。
    std::unique_lock locker{m_lock};
    ceph_assert(m_on_init_shutdown != nullptr);
    std::swap(m_on_init_shutdown, on_init_shutdown);
    m_state = STATE_COMPLETE;
  }
  // 离锁返回记录的错误，调用方此后可以销毁回放器。
  on_init_shutdown->complete(m_error_code);
}

// 运行期间收到元数据变化时再次核对本站点的注册状态。
template <typename I>
void Replayer<I>::handle_remote_journal_metadata_updated() {
  dout(20) << dendl;

  // 与停止路径共用状态锁，避免在关闭阶段继续访问映像。
  std::unique_lock locker{m_lock};
  // 排队期间可能已停止，过期通知直接丢弃。
  if (m_state != STATE_REPLAYING) {
    return;
  }

  cls::journal::Client remote_client;
  // 按本端站点身份读取最新的远端客户端缓存。
  int r = m_state_builder->remote_journaler->get_cached_client(
    m_local_mirror_uuid, &remote_client);
  // 运行期缓存未命中只记录并返回，与初始化时的失败处理不同。
  if (r < 0) {
    derr << "failed to retrieve client: " << cpp_strerror(r) << dendl;
    return;
  }

  // 本次只验证连接，不用临时记录覆盖预处理器维护的快照表。
  librbd::journal::MirrorPeerClientMeta remote_client_meta;
  std::string error;
  // 检查记录是否可解码，并按断连策略设置重同步输出。
  r = validate_remote_client_state(remote_client, &remote_client_meta,
                                   &m_resync_requested, &error);
  // 验证失败才停止取条目并通知上层。
  if (r < 0) {
    dout(0) << "client flagged disconnected, stopping image replay" << dendl;
    handle_replay_complete(locker, r, error);
  }
}

// 将连续事件的进度刷新合并到同一次定时操作。
template <typename I>
void Replayer<I>::schedule_flush_local_replay_task() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 按状态锁、定时器锁的顺序检查并占用任务槽。
  std::unique_lock timer_locker{m_threads->timer_lock};
  // 停止后不再安排任务，已有任务时也不重置截止时间。
  if (m_state != STATE_REPLAYING || m_flush_local_replay_task != nullptr) {
    return;
  }

  dout(15) << dendl;
  // 定时器只负责转发，实际刷新在工作队列执行。
  m_flush_local_replay_task = create_async_context_callback(
    m_threads->work_queue, create_context_callback<
      Replayer<I>, &Replayer<I>::handle_flush_local_replay_task>(this));
  // 从本次安排起等待三十秒，后续事件复用这次刷新。
  m_threads->timer->add_event_after(30, m_flush_local_replay_task);
}

// 关闭时撤销定时刷新并清空保存的任务指针。
template <typename I>
void Replayer<I>::cancel_flush_local_replay_task() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 沿用安排任务的锁顺序，与定时器操作互斥。
  std::unique_lock timer_locker{m_threads->timer_lock};
  // 槽位为空时无需取消。
  if (m_flush_local_replay_task != nullptr) {
    dout(10) << dendl;
    // 此处不检查取消结果，已经转入工作队列的任务仍会检查回放状态。
    m_threads->timer->cancel_event(m_flush_local_replay_task);
    m_flush_local_replay_task = nullptr;
  }
}

// 定时刷新经工作队列执行，完成后允许下一轮安排。
template <typename I>
void Replayer<I>::handle_flush_local_replay_task(int) {
  dout(15) << dendl;

  // 在发起刷新前登记普通操作，使关闭流程能等到收尾。
  m_in_flight_op_tracker.start_op();
  auto on_finish = new LambdaContext([this](int) {
      // 回调在状态锁内处理槽位和上层通知。
      std::unique_lock locker{m_lock};

      {
        // 再取定时器锁清空槽位，解除后续调度限制。
        std::unique_lock timer_locker{m_threads->timer_lock};
        m_flush_local_replay_task = nullptr;
      }

      // 定时路径不透传刷新结果，通知上层重新读取当前进度。
      notify_status_updated();
      // 通知已单独登记后再归还本次刷新计数。
      m_in_flight_op_tracker.finish_op();
    });
  // 与显式刷新共用先本地后远端的流程。
  flush_local_replay(on_finish);
}

// 只有本地回放刷新后才要求远端写出已确认的位置。
template <typename I>
void Replayer<I>::flush_local_replay(Context* on_flush) {
  // 在状态锁内检查是否仍有可用回放接口。
  std::unique_lock locker{m_lock};
  // 已停止时离锁按空操作完成，不再访问日志。
  if (m_state != STATE_REPLAYING) {
    locker.unlock();
    on_flush->complete(0);
    return;
  // 切换标签期间旧回放已排空，可以跳到提交位置刷新。
  } else if (m_local_journal_replay == nullptr) {
    // raced w/ a tag creation stop/start, which implies that
    // the replay is flushed
    // 下一阶段会自行取得状态锁，调用前先释放。
    locker.unlock();
    flush_commit_position(on_flush);
    return;
  }

  dout(15) << dendl;
  // 保留调用者通知，交给本地刷新结果选择下一步。
  auto ctx = new LambdaContext(
    [this, on_flush](int r) {
      handle_flush_local_replay(on_flush, r);
    });
  // 等本地已批处理的操作完成后再推进远端刷新。
  m_local_journal_replay->flush(ctx);
}

// 本地失败时直接结束这次刷新，不请求远端写入位置。
template <typename I>
void Replayer<I>::handle_flush_local_replay(Context* on_flush, int r) {
  dout(15) << "r=" << r << dendl;
  // 将本地失败原样交给调用者。
  if (r < 0) {
    derr << "error flushing local replay: " << cpp_strerror(r) << dendl;
    on_flush->complete(r);
    return;
  }

  // 本地刷新通过后再检查远端阶段是否仍适用。
  flush_commit_position(on_flush);
}

// 请求远端日志写出本客户端已累计的提交位置。
template <typename I>
void Replayer<I>::flush_commit_position(Context* on_flush) {
  // 本地刷新期间可能发生关闭，重新持锁检查状态。
  std::unique_lock locker{m_lock};
  // 已退出回放时跳过远端请求，离锁返回成功。
  if (m_state != STATE_REPLAYING) {
    locker.unlock();
    on_flush->complete(0);
    return;
  }

  dout(15) << dendl;
  auto ctx = new LambdaContext(
    [this, on_flush](int r) {
      handle_flush_commit_position(on_flush, r);
    });
  // 由日志元数据层处理待写位置及尚未完成的刷新。
  m_state_builder->remote_journaler->flush_commit_position(ctx);
}

// 远端刷新完成后返回本次调用的最终结果。
template <typename I>
void Replayer<I>::handle_flush_commit_position(Context* on_flush, int r) {
  dout(15) << "r=" << r << dendl;
  // 远端错误仅在本次刷新路径记录和转交。
  if (r < 0) {
    derr << "error flushing remote journal commit position: "
         << cpp_strerror(r) << dendl;
  }

  // 调用方可能是显式刷新请求或定时刷新收尾。
  on_flush->complete(r);
}

// 在状态锁保护下保留最先记录的非零错误及其说明。
template <typename I>
void Replayer<I>::handle_replay_error(int r, const std::string &error) {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 后续清理错误不能掩盖本阶段最早的失败。
  if (m_error_code == 0) {
    m_error_code = r;
    m_error_description = error;
  }
}

// 未持锁的调用方先取得状态锁再判断是否停止。
template <typename I>
bool Replayer<I>::is_replay_complete() const {
  std::unique_lock locker{m_lock};
  return is_replay_complete(locker);
}

// 已持锁时只检查完成态，不重复获取同一把锁。
template <typename I>
bool Replayer<I>::is_replay_complete(
    const std::unique_lock<ceph::mutex>&) const {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  // 完成态表示停止取新条目，资源可能还未释放。
  return (m_state == STATE_COMPLETE);
}

// 为未持状态锁的异步回调提供统一停止入口。
template <typename I>
void Replayer<I>::handle_replay_complete(int r, const std::string &error) {
  // 将错误登记和状态变更放在同一临界区。
  std::unique_lock locker{m_lock};
  handle_replay_complete(locker, r, error);
}

// 先保存错误，仅在从回放态退出时主动通知上层。
template <typename I>
void Replayer<I>::handle_replay_complete(
    const std::unique_lock<ceph::mutex>&, int r, const std::string &error) {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  dout(10) << "r=" << r << ", error=" << error << dendl;
  // 负值才写入错误记录，正常停止不会写入说明字段。
  if (r < 0) {
    derr << "replay encountered an error: " << cpp_strerror(r) << dendl;
    handle_replay_error(r, error);
  }

  // 初始化失败由初始化回调返回，重复停止也不再发通知。
  if (m_state != STATE_REPLAYING) {
    return;
  }

  // 先阻止后续取条目，再让上层查询停止原因。
  m_state = STATE_COMPLETE;
  notify_status_updated();
}

// 从远端可读通知进入受锁保护的取条目流程。
template <typename I>
void Replayer<I>::handle_replay_ready() {
  std::unique_lock locker{m_lock};
  handle_replay_ready(locker);
}

// 每次只取一条，后续由本地就绪通知继续驱动。
template <typename I>
void Replayer<I>::handle_replay_ready(
    std::unique_lock<ceph::mutex>& locker) {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  dout(20) << dendl;
  // 忽略在停止前已排队的可读或就绪通知。
  if (is_replay_complete(locker)) {
    return;
  }

  // 同时取出原始条目和所属标签编号，无数据时等待下一次通知。
  if (!m_state_builder->remote_journaler->try_pop_front(&m_replay_entry,
                                                        &m_replay_tag_tid)) {
    dout(20) << "no entries ready for replay" << dendl;
    return;
  }

  // can safely drop lock once the entry is tracked
  // 解锁前先登记事件，关闭路径据此等待本条处理结束。
  m_event_replay_tracker.start_op();
  locker.unlock();

  dout(20) << "entry tid=" << m_replay_entry.get_commit_tid()
           << "tag_tid=" << m_replay_tag_tid << dendl;
  // 首条或跨标签时须先排空旧代操作，再准备本地标签。
  if (!m_replay_tag_valid || m_replay_tag.tid != m_replay_tag_tid) {
    // must allocate a new local journal tag prior to processing
    // 换代期间保留当前条目，完成后再解码它。
    replay_flush();
    return;
  }

  // 同一代可直接复用已建立的本地标签。
  preprocess_entry();
}

// 跨标签时重建本地外部回放，隔开不同代的操作。
template <typename I>
void Replayer<I>::replay_flush() {
  dout(10) << dendl;
  // 单独登记换代，使最终关闭能等待这次停启。
  m_flush_tracker.start_op();

  // shut down the replay to flush all IO and ops and create a new
  // replayer to handle the new tag epoch
  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_replay_flush_shut_down>(this);
  // 旧代必须仍有运行中的本地回放接口。
  ceph_assert(m_local_journal_replay != nullptr);
  // 正常换代传入假值，区别于最终关闭允许取消操作的路径。
  m_local_journal_replay->shut_down(false, ctx);
}

// 旧代停止后拆掉监听和接口，再检查本地日志是否仍可用。
template <typename I>
void Replayer<I>::handle_replay_flush_shut_down(int r) {
  // 状态锁保护接口替换，普通刷新也在同一把锁下检查接口。
  std::unique_lock locker{m_lock};
  dout(10) << "r=" << r << dendl;

  ceph_assert(m_local_journal != nullptr);
  ceph_assert(m_local_journal_listener != nullptr);

  // blocks if listener notification is in-progress
  // 等旧监听退出后再释放，重启成功后会重新安装。
  m_local_journal->remove_listener(m_local_journal_listener);
  delete m_local_journal_listener;
  m_local_journal_listener = nullptr;

  // 先结束外部回放，再清空借用接口和持有的日志引用。
  m_local_journal->stop_external_replay();
  m_local_journal_replay = nullptr;
  m_local_journal.reset();

  // 旧代停止失败时不重启，离锁交给统一换代收尾。
  if (r < 0) {
    locker.unlock();

    handle_replay_flush(r);
    return;
  }

  // journal might have been closed now that we stopped external replay
  auto local_image_ctx = m_state_builder->local_image_ctx;
  // 停止外部回放后日志可能已关闭，持映像共享锁重新读取。
  std::shared_lock local_image_locker{local_image_ctx->image_lock};
  m_local_journal = local_image_ctx->journal;
  // 日志消失时先按逆序释放两把锁，再报告无效状态。
  if (m_local_journal == nullptr) {
    local_image_locker.unlock();
    locker.unlock();

    derr << "local image journal closed" << dendl;
    // 统一收尾会同时处理换代计数与当前事件计数。
    handle_replay_flush(-EINVAL);
    return;
  }

  auto ctx = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_replay_flush>(this);
  // 使用重新取得的日志引用创建新一代回放接口。
  m_local_journal->start_external_replay(&m_local_journal_replay, ctx);
}

// 汇合旧接口停止失败和新接口启动结果。
template <typename I>
void Replayer<I>::handle_replay_flush(int r) {
  std::unique_lock locker{m_lock};
  dout(10) << "r=" << r << dendl;
  // 在状态锁内结束换代计数，最终关闭可继续等待事件排空。
  m_flush_tracker.finish_op();

  // 换代失败时停止回放，当前条目未提交也不会再收到事件回调。
  if (r < 0) {
    derr << "replay flush encountered an error: " << cpp_strerror(r) << dendl;
    handle_replay_complete(locker, r, "replay flush encountered an error");
    // 由失败路径直接归还当前事件计数。
    m_event_replay_tracker.finish_op();
    return;
  // 停启过程中可能收到关闭要求，此时放弃当前条目。
  } else if (is_replay_complete(locker)) {
    m_event_replay_tracker.finish_op();
    return;
  }

  // check for resync/promotion state after adding listener
  // 重新订阅并复查角色变化，无法继续时也要归还事件计数。
  if (!add_local_journal_listener(locker)) {
    m_event_replay_tracker.finish_op();
    return;
  }
  // 完成受锁保护的接口切换后再请求远端标签。
  locker.unlock();

  // 为仍在等待的首条事件取得新一代的归属。
  get_remote_tag();
}

// 按弹出条目时取得的编号读取远端标签。
template <typename I>
void Replayer<I>::get_remote_tag() {
  dout(15) << "tag_tid: " << m_replay_tag_tid << dendl;

  Context *ctx = create_context_callback<
    Replayer, &Replayer<I>::handle_get_remote_tag>(this);
  // 原始标签保存在成员中，后续同代事件可直接比较编号。
  m_state_builder->remote_journaler->get_tag(m_replay_tag_tid, &m_replay_tag,
                                             ctx);
}

// 校验标签内容，只有成功解码才允许建立本地对应关系。
template <typename I>
void Replayer<I>::handle_get_remote_tag(int r) {
  dout(15) << "r=" << r << dendl;

  // 读取成功后才能解析标签中的站点和前驱。
  if (r == 0) {
    try {
      auto it = m_replay_tag.data.cbegin();
      decode(m_replay_tag_data, it);
    // 将字节流损坏统一转为消息格式错误。
    } catch (const buffer::error &err) {
      r = -EBADMSG;
    }
  }

  // 读取和解码失败都停止回放，不能用旧标签处理新条目。
  if (r < 0) {
    derr << "failed to retrieve remote tag " << m_replay_tag_tid << ": "
         << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to retrieve remote tag");
    // 没有后续提交回调，直接结束本条跟踪。
    m_event_replay_tracker.finish_op();
    return;
  }

  // 标记远端缓存可用，本地分配结果仍须另行等待。
  m_replay_tag_valid = true;
  dout(15) << "decoded remote tag " << m_replay_tag_tid << ": "
           << m_replay_tag_data << dendl;

  // 以解码的远端历史为依据创建本地标签。
  allocate_local_tag();
}

// 把标签及前驱的站点身份从远端视角转换到本地视角。
template <typename I>
void Replayer<I>::allocate_local_tag() {
  dout(15) << dendl;

  std::string mirror_uuid = m_replay_tag_data.mirror_uuid;
  // 远端自称本地的标签，在这里要写成远端站点标识。
  if (mirror_uuid == librbd::Journal<>::LOCAL_MIRROR_UUID) {
    mirror_uuid = m_state_builder->remote_mirror_uuid;
  // 远端记录的本站点标识在本地改用自身标记。
  } else if (mirror_uuid == m_local_mirror_uuid) {
    mirror_uuid = librbd::Journal<>::LOCAL_MIRROR_UUID;
  // 孤立标签代表降级边界，先排除已经在本地发生的降级。
  } else if (mirror_uuid == librbd::Journal<>::ORPHAN_MIRROR_UUID) {
    // handle possible edge condition where daemon can failover and
    // the local image has already been promoted/demoted
    // 读取当前本地标签，检查是否已从本地主代进入孤立状态。
    auto local_tag_data = m_local_journal->get_tag_data();
    // 本地已孤立且有效前驱属于自身时，将这条降级视作过期事件。
    if (local_tag_data.mirror_uuid == librbd::Journal<>::ORPHAN_MIRROR_UUID &&
        (local_tag_data.predecessor.commit_valid &&
         local_tag_data.predecessor.mirror_uuid ==
           librbd::Journal<>::LOCAL_MIRROR_UUID)) {
      dout(15) << "skipping stale demotion event" << dendl;
      // 跳过实际应用，直接按成功确认该降级条目并参与提交位置推进。
      handle_process_entry_safe(m_replay_entry, m_replay_bytes,
                                m_replay_start_time, 0);
      // 没有常规就绪回调，需主动尝试取下一条。
      handle_replay_ready();
      return;
    } else {
      dout(5) << "encountered image demotion: stopping" << dendl;
      // 普通降级先阻止继续取条目，此处仍向下为当前条目分配标签。
      handle_replay_complete(0, "");
    }
  }

  // 复制前驱以保留原始远端数据，编号和提交有效位不变。
  librbd::journal::TagPredecessor predecessor(m_replay_tag_data.predecessor);
  // 前驱也要按相同视角转换，才能在后续引导中核对两端历史。
  if (predecessor.mirror_uuid == librbd::Journal<>::LOCAL_MIRROR_UUID) {
    predecessor.mirror_uuid = m_state_builder->remote_mirror_uuid;
  // 前驱指向本站点时换成本地保留标识。
  } else if (predecessor.mirror_uuid == m_local_mirror_uuid) {
    predecessor.mirror_uuid = librbd::Journal<>::LOCAL_MIRROR_UUID;
  }

  dout(15) << "mirror_uuid=" << mirror_uuid << ", "
           << "predecessor=" << predecessor << ", "
           << "replay_tag_tid=" << m_replay_tag_tid << dendl;
  Context *ctx = create_context_callback<
    Replayer, &Replayer<I>::handle_allocate_local_tag>(this);
  // 等待本地日志确认标签分配后再应用该代事件。
  m_local_journal->allocate_tag(mirror_uuid, predecessor, ctx);
}

// 本地标签建立失败时停止回放，避免在错误的代下处理操作。
template <typename I>
void Replayer<I>::handle_allocate_local_tag(int r) {
  dout(15) << "r=" << r << ", "
           << "tag_tid=" << m_local_journal->get_tag_tid() << dendl;
  // 此时尚未进入本地事件处理，失败分支自行结束事件跟踪。
  if (r < 0) {
    derr << "failed to allocate journal tag: " << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to allocate journal tag");
    m_event_replay_tracker.finish_op();
    return;
  }

  // 本代第一条与后续同代条目共用解码入口。
  preprocess_entry();
}

// 解码远端事件并确定是否要等待配置的回放延迟。
template <typename I>
void Replayer<I>::preprocess_entry() {
  dout(20) << "preprocessing entry tid=" << m_replay_entry.get_commit_tid()
           << dendl;

  // 从原条目取得编码数据，原条目还要用于后续提交确认。
  bufferlist data = m_replay_entry.get_data();
  auto it = data.cbegin();
  // 用本地回放接口解码出可改写的事件结构。
  int r = m_local_journal_replay->decode(&it, &m_event_entry);
  // 解码失败时停止并结束跟踪，不确认该远端条目。
  if (r < 0) {
    derr << "failed to decode journal event" << dendl;
    handle_replay_complete(r, "failed to decode journal event");
    m_event_replay_tracker.finish_op();
    return;
  }

  // 记录日志编码长度，单位为字节，并非映像写入范围。
  m_replay_bytes = data.length();
  // 用事件原时间戳扣除已经过去的时间。
  uint32_t delay = calculate_replay_delay(
    m_event_entry.timestamp,
    m_state_builder->local_image_ctx->mirroring_replay_delay);
  // 无剩余等待时直接进入预处理判断。
  if (delay == 0) {
    handle_preprocess_entry_ready(0);
    return;
  }

  // 在状态锁下复查，防止关闭已撤销任务后又挂入新定时器。
  std::unique_lock locker{m_lock};
  // 已停止则由当前分支归还事件计数。
  if (is_replay_complete(locker)) {
    // don't schedule a delayed replay task if a shut-down is in-progress
    m_event_replay_tracker.finish_op();
    return;
  }

  dout(20) << "delaying replay by " << delay << " sec" << dendl;
  // 再取定时器锁，使安装与取消、到期互斥。
  std::unique_lock timer_locker{m_threads->timer_lock};
  // 下一条尚未获准进入，因此只能有一个等待中的事件。
  ceph_assert(m_delayed_preprocess_task == nullptr);
  m_delayed_preprocess_task = create_context_callback<
    Replayer<I>, &Replayer<I>::handle_delayed_preprocess_task>(this);
  // 按剩余秒数安排定时器，等待期间保留事件计数。
  m_threads->timer->add_event_after(delay, m_delayed_preprocess_task);
}

// 定时器到期只负责移交，预处理在工作线程继续。
template <typename I>
void Replayer<I>::handle_delayed_preprocess_task(int r) {
  dout(20) << "r=" << r << dendl;

  // 定时器持锁调用此函数，清空槽位后取消方不再归还计数。
  ceph_assert(ceph_mutex_is_locked_by_me(m_threads->timer_lock));
  m_delayed_preprocess_task = nullptr;

  // 队列接手当前事件，避免持定时器锁进入需要状态锁的流程。
  m_threads->work_queue->queue(create_context_callback<
    Replayer, &Replayer<I>::handle_preprocess_entry_ready>(this), 0);
}

// 即时和延迟事件在此汇合，决定是否刷新快照映射。
template <typename I>
void Replayer<I>::handle_preprocess_entry_ready(int r) {
  dout(20) << "r=" << r << dendl;
  ceph_assert(r == 0);

  // 从此刻计时，不把人为配置的等待算入回放处理时间。
  m_replay_start_time = ceph_clock_now();
  // 无过期映射且无需改写快照编号时直接提交本地处理。
  if (!m_event_preprocessor->is_required(m_event_entry)) {
    process_entry();
    return;
  }

  Context *ctx = create_context_callback<
    Replayer, &Replayer<I>::handle_preprocess_entry_safe>(this);
  // 预处理器借用当前事件，等待其回调后才能消费改写结果。
  m_event_preprocessor->preprocess(&m_event_entry, ctx);
}

// 预处理成功才允许本地应用，失败不确认远端条目。
template <typename I>
void Replayer<I>::handle_preprocess_entry_safe(int r) {
  dout(20) << "r=" << r << dendl;

  // 预处理失败没有后续本地提交回调。
  if (r < 0) {
    // 取消按失去独占锁正常停止，其他错误保留原错误码。
    if (r == -ECANCELED) {
      handle_replay_complete(0, "lost exclusive lock");
    } else {
      derr << "failed to preprocess journal event" << dendl;
      // 包括快照无法映射在内的错误都会中断本轮回放。
      handle_replay_complete(r, "failed to preprocess journal event");
    }

    // 失败分支负责释放当前事件的跟踪计数。
    m_event_replay_tracker.finish_op();
    return;
  }

  // 此时需要写回的映射已经得到远端确认。
  process_entry();
}

// 将本地处理的流量控制和远端进度确认拆成两个回调。
template <typename I>
void Replayer<I>::process_entry() {
  dout(20) << "processing entry tid=" << m_replay_entry.get_commit_tid()
           << dendl;

  // 就绪通知只允许推进下一条，不能据此确认当前条目。
  Context *on_ready = create_context_callback<
    Replayer, &Replayer<I>::handle_process_entry_ready>(this);
  // 移走原始条目，确保稍后的提交回调对应正确的远端编号。
  Context *on_commit = new C_ReplayCommitted(this, std::move(m_replay_entry),
                                             m_replay_bytes,
                                             m_replay_start_time);

  // 本地接口消费已解码事件，后续由两个回调分别推进。
  m_local_journal_replay->process(m_event_entry, on_ready, on_commit);
}

// 本地已允许继续提交，更新映像身份和速率后尝试下一条。
template <typename I>
void Replayer<I>::handle_process_entry_ready(int r) {
  // 在状态锁内更新名称并衔接下一次取条目。
  std::unique_lock locker{m_lock};

  dout(20) << dendl;
  // 就绪通知按成功处理，提交错误另从安全回调返回。
  ceph_assert(r == 0);

  bool update_status = false;
  {
    auto local_image_ctx = m_state_builder->local_image_ctx;
    // 再持映像共享锁取得名称，检查本条操作是否改变映像标识。
    std::shared_lock image_locker{local_image_ctx->image_lock};
    auto image_spec = util::compute_image_spec(local_image_ctx->md_ctx,
                                               local_image_ctx->name);
    // 标识发生变化时更新缓存并要求上层重新读取。
    if (m_image_spec != image_spec) {
      m_image_spec = image_spec;
      update_status = true;
    }
  }

  // 复用暂存区前按本条编码长度更新处理速率。
  m_replay_status_formatter->handle_entry_processed(m_replay_bytes);

  // 仅名称等标识变化时额外通知，避免每条都触发状态更新。
  if (update_status) {
    unregister_perf_counters();
    register_perf_counters();
    notify_status_updated();
  }

  // attempt to process the next event
  // 复用已持有的状态锁取下一条，无需等待本条提交。
  handle_replay_ready(locker);
}

// 按原始条目的本地提交结果决定是否向远端日志确认。
template <typename I>
void Replayer<I>::handle_process_entry_safe(
    const ReplayEntry &replay_entry, uint64_t replay_bytes,
    const utime_t &replay_start_time, int r) {
  dout(20) << "commit_tid=" << replay_entry.get_commit_tid() << ", r=" << r
           << dendl;

  // 本地提交失败时停止回放，不向远端确认失败条目。
  if (r < 0) {
    derr << "failed to commit journal event: " << cpp_strerror(r) << dendl;
    handle_replay_complete(r, "failed to commit journal event");
  } else {
    ceph_assert(m_state_builder->remote_journaler != nullptr);
    // 日志层按提交编号合并连续完成的条目，保存位置还需后续刷新。
    m_state_builder->remote_journaler->committed(replay_entry);
  }

  auto latency = ceph_clock_now() - replay_start_time;
  if (g_journal_perf_counters) {
    g_journal_perf_counters->inc(l_rbd_mirror_journal_entries);
    g_journal_perf_counters->inc(l_rbd_mirror_journal_replay_bytes,
                                 replay_bytes);
    g_journal_perf_counters->tinc(l_rbd_mirror_journal_replay_latency,
                                  latency);
  }

  // 将剩余收尾移到工作队列，事件计数持续到队列回调执行。
  auto ctx = new LambdaContext(
    [this, replay_bytes, latency](int r) {
      // 持状态锁检查是否还能安排进度刷新。
      std::unique_lock locker{m_lock};
      // 多条完成可共用一次定时刷新，停止态不会新建任务。
      schedule_flush_local_replay_task();

      if (m_perf_counters) {
        m_perf_counters->inc(l_rbd_mirror_journal_entries);
        m_perf_counters->inc(l_rbd_mirror_journal_replay_bytes, replay_bytes);
        m_perf_counters->tinc(l_rbd_mirror_journal_replay_latency, latency);
      }

      // 最后归还事件计数，允许关闭路径继续释放本地资源。
      m_event_replay_tracker.finish_op();
    });
  // 此处只是排队，不能提前结束事件跟踪。
  m_threads->work_queue->queue(ctx, 0);
}

// 收到本地重同步通知后让上层接手重建。
template <typename I>
void Replayer<I>::handle_resync_image() {
  dout(10) << dendl;

  // 与停止状态一起受锁保护，使上层收到通知时能读到标志。
  std::unique_lock locker{m_lock};
  m_resync_requested = true;
  // 按正常停止结束增量回放，重同步意图另由标志表达。
  handle_replay_complete(locker, 0, "resync requested");
}

// 将状态变化异步传给上层，避免持锁直接进入上层查询。
template <typename I>
void Replayer<I>::notify_status_updated() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  dout(10) << dendl;

  // 通知排队前计入普通在途操作，关闭末尾会等待通知返回。
  auto ctx = new C_TrackedOp(m_in_flight_op_tracker, new LambdaContext(
    [this](int) {
      // 上层收到信号后重新查询重同步要求、回放状态和错误。
      m_replayer_listener->handle_notification();
    }));
  // 在工作队列执行通知，当前线程无需等待监听者。
  m_threads->work_queue->queue(ctx, 0);
}

// 关闭时只接管尚未到期的延迟事件。
template <typename I>
void Replayer<I>::cancel_delayed_preprocess_task() {
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  bool canceled_delayed_preprocess_task = false;
  {
    // 在状态锁内再持定时器锁，和到期清空槽位的操作互斥。
    std::unique_lock timer_locker{m_threads->timer_lock};
    // 非空说明定时回调尚未将本条移交工作线程。
    if (m_delayed_preprocess_task != nullptr) {
      dout(10) << dendl;
      // 成功取消后不会有到期回调继续处理该事件。
      canceled_delayed_preprocess_task = m_threads->timer->cancel_event(
        m_delayed_preprocess_task);
      // 持锁看到任务仍在时预期取消必定成功。
      ceph_assert(canceled_delayed_preprocess_task);
      m_delayed_preprocess_task = nullptr;
    }
  }

  // 只有实际取消者才补还计数，避免与已排队的处理路径重复结束。
  if (canceled_delayed_preprocess_task) {
    // wake up sleeping replay
    m_event_replay_tracker.finish_op();
  }
}

// 根据注册数据和本地策略区分损坏、断连及自动重同步。
template <typename I>
int Replayer<I>::validate_remote_client_state(
    const cls::journal::Client& remote_client,
    librbd::journal::MirrorPeerClientMeta* remote_client_meta,
    bool* resync_requested, std::string* error) {
  // 调用方持状态锁，验证结果可能直接更新共享重同步标志。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  // 客户端数据无法解码时返回损坏错误，不触发自动重建。
  if (!util::decode_client_meta(remote_client, remote_client_meta)) {
    // require operator intervention since the data is corrupt
    *error = "error retrieving remote journal client";
    return -EBADMSG;
  }

  auto local_image_ctx = m_state_builder->local_image_ctx;
  dout(5) << "image_id=" << local_image_ctx->id << ", "
          << "remote_client_meta.image_id="
          << remote_client_meta->image_id << ", "
          << "remote_client.state=" << remote_client.state << dendl;
  // 仅目标编号与当前映像一致时，非连接状态才触发断连处理。
  if (remote_client_meta->image_id == local_image_ctx->id &&
      remote_client.state != cls::journal::CLIENT_STATE_CONNECTED) {
    dout(5) << "client flagged disconnected, stopping image replay" << dendl;
    // 读取当前映像的断连重同步策略，两种策略均返回未连接错误。
    if (local_image_ctx->config.template get_val<bool>(
          "rbd_mirroring_resync_after_disconnect")) {
      dout(10) << "disconnected: automatic resync" << dendl;
      // 另置输出标志，让上层在停止后选择重新同步。
      *resync_requested = true;
      *error = "disconnected: automatic resync";
      return -ENOTCONN;
    } else {
      dout(10) << "disconnected" << dendl;
      // 未启用自动恢复时只报告断连，不主动要求重建。
      *error = "disconnected";
      return -ENOTCONN;
    }
  }

  // 编号不匹配也会走到这里，启动时的身份冲突由准备请求单独检查。
  return 0;
}

template <typename I>
void Replayer<I>::register_perf_counters() {
  dout(5) << dendl;

  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  ceph_assert(m_perf_counters == nullptr);

  auto cct = static_cast<CephContext *>(m_state_builder->local_image_ctx->cct);
  auto prio = cct->_conf.get_val<int64_t>("rbd_mirror_image_perf_stats_prio");

  auto local_image_ctx = m_state_builder->local_image_ctx;
  std::string labels = ceph::perf_counters::key_create(
      "rbd_mirror_journal_image",
      {{"pool", local_image_ctx->md_ctx.get_pool_name()},
       {"namespace", local_image_ctx->md_ctx.get_namespace()},
       {"image", local_image_ctx->name}});

  PerfCountersBuilder plb(g_ceph_context, labels, l_rbd_mirror_journal_first,
                          l_rbd_mirror_journal_last);
  plb.add_u64_counter(l_rbd_mirror_journal_entries, "entries",
                      "Number of entries replayed", nullptr, prio);
  plb.add_u64_counter(l_rbd_mirror_journal_replay_bytes, "replay_bytes",
                      "Total bytes replayed", nullptr, prio,
                      unit_t(UNIT_BYTES));
  plb.add_time_avg(l_rbd_mirror_journal_replay_latency, "replay_latency",
                   "Replay latency", nullptr, prio);
  m_perf_counters = plb.create_perf_counters();
  g_ceph_context->get_perfcounters_collection()->add(m_perf_counters);
}

template <typename I>
void Replayer<I>::unregister_perf_counters() {
  dout(5) << dendl;
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));

  PerfCounters *perf_counters = nullptr;
  std::swap(perf_counters, m_perf_counters);

  if (perf_counters != nullptr) {
    g_ceph_context->get_perfcounters_collection()->remove(perf_counters);
    delete perf_counters;
  }
}

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::journal::Replayer<librbd::ImageCtx>;
