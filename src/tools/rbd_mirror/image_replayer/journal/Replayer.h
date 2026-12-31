// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_REPLAYER_H
#define RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_REPLAYER_H

#include "tools/rbd_mirror/image_replayer/Replayer.h"
#include "include/utime.h"
#include "common/AsyncOpTracker.h"
#include "common/ceph_mutex.h"
#include "common/RefCountedObj.h"
#include "cls/journal/cls_journal_types.h"
#include "journal/ReplayEntry.h"
#include "librbd/ImageCtx.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"
#include <string>
#include <type_traits>

namespace journal { class Journaler; }
namespace librbd {

struct ImageCtx;
namespace journal { template <typename I> class Replay; }

} // namespace librbd

namespace rbd {
namespace mirror {

template <typename> struct Threads;

namespace image_replayer {

struct ReplayerListener;

namespace journal {

template <typename> class EventPreprocessor;
template <typename> class ReplayStatusFormatter;
template <typename> class StateBuilder;

// 将远端实时日志交给本地外部回放接口，向映像回放器报告停止和重同步要求。
template <typename ImageCtxT>
class Replayer : public image_replayer::Replayer {
public:
  // 使用与映像类型配套的远端日志实现。
  typedef typename librbd::journal::TypeTraits<ImageCtxT>::Journaler Journaler;

  // 引导完成后创建，沿用已准备好的两端状态。
  static Replayer* create(
      Threads<ImageCtxT>* threads,
      const std::string& local_mirror_uuid,
      StateBuilder<ImageCtxT>* state_builder,
      ReplayerListener* replayer_listener) {
    return new Replayer(threads, local_mirror_uuid, state_builder,
                        replayer_listener);
  }

  // 借用线程、状态和通知接收者，初始化另行启动。
  Replayer(
      Threads<ImageCtxT>* threads,
      const std::string& local_mirror_uuid,
      StateBuilder<ImageCtxT>* state_builder,
      ReplayerListener* replayer_listener);
  // 析构时检查各类监听器、定时器和回放资源已经撤销。
  ~Replayer();

  // 上层在完成关闭或初始化失败收尾后释放实例。
  void destroy() override {
    delete this;
  }

  // 本地外部回放启动后通知初始化结果，远端实时读取稍后开启。
  void init(Context* on_finish) override;
  // 停止取新事件，排空回调后交还资源。
  void shut_down(Context* on_finish) override;

  // 运行中先刷新本地回放，再刷新远端客户端提交位置。
  void flush(Context* on_finish) override;

  // 仅返回真时可立即读取描述，否则由回调告知查询结果。
  bool get_replay_status(std::string* description, Context* on_finish) override;

  // 持锁读取是否仍处于接收事件的阶段。
  bool is_replaying() const override {
    std::unique_lock locker{m_lock};
    return (m_state == STATE_REPLAYING);
  }

  // 供上层区分要求重同步与普通停止。
  bool is_resync_requested() const override {
    std::unique_lock locker(m_lock);
    return m_resync_requested;
  }

  // 在状态锁下取得记录的错误码，零也可能表示主动停止。
  int get_error_code() const override {
    std::unique_lock locker(m_lock);
    return m_error_code;
  }

  // 复制错误说明，避免向调用者暴露可变字符串引用。
  std::string get_error_description() const override {
    std::unique_lock locker(m_lock);
    return m_error_description;
  }

  // 取最近一次识别到的映像名称及其池信息。
  std::string get_image_spec() const {
    std::unique_lock locker(m_lock);
    return m_image_spec;
  }

private:
  /**
   * @verbatim
   *
   *  <init>
   *    |
   *    v                     (error)
   * INIT_REMOTE_JOURNALER  * * * * * * * * * * * * * * * * * * *
   *    |                                                       *
   *    v                     (error)                           *
   * START_EXTERNAL_REPLAY  * * * * * * * * * * * * * * * * * * *
   *    |                                                       *
   *    |  /--------------------------------------------\       *
   *    |  |                                            |       *
   *    v  v   (asok flush)                             |       *
   * REPLAYING -------------> LOCAL_REPLAY_FLUSH        |       *
   *    |       \                 |                     |       *
   *    |       |                 v                     |       *
   *    |       |             FLUSH_COMMIT_POSITION     |       *
   *    |       |                 |                     |       *
   *    |       |                 \--------------------/|       *
   *    |       |                                       |       *
   *    |       | (entries available)                   |       *
   *    |       \-----------> REPLAY_READY              |       *
   *    |                         |                     |       *
   *    |                         | (skip if not        |       *
   *    |                         v  needed)        (error)     *
   *    |                     REPLAY_FLUSH  * * * * * * * * *   *
   *    |                         |                     |   *   *
   *    |                         | (skip if not        |   *   *
   *    |                         v  needed)        (error) *   *
   *    |                     GET_REMOTE_TAG  * * * * * * * *   *
   *    |                         |                     |   *   *
   *    |                         | (skip if not        |   *   *
   *    |                         v  needed)        (error) *   *
   *    |                     ALLOCATE_LOCAL_TAG  * * * * * *   *
   *    |                         |                     |   *   *
   *    |                         v                 (error) *   *
   *    |                     PREPROCESS_ENTRY  * * * * * * *   *
   *    |                         |                     |   *   *
   *    |                         v                 (error) *   *
   *    |                     PROCESS_ENTRY * * * * * * * * *   *
   *    |                         |                     |   *   *
   *    |                         \---------------------/   *   *
   *    v (shutdown)                                        *   *
   * REPLAY_COMPLETE  < * * * * * * * * * * * * * * * * * * *   *
   *    |                                                       *
   *    v                                                       *
   * WAIT_FOR_FLUSH                                             *
   *    |                                                       *
   *    v                                                       *
   * SHUT_DOWN_LOCAL_JOURNAL_REPLAY                             *
   *    |                                                       *
   *    v                                                       *
   * WAIT_FOR_REPLAY                                            *
   *    |                                                       *
   *    v                                                       *
   * CLOSE_LOCAL_IMAGE  < * * * * * * * * * * * * * * * * * * * *
   *    |
   *    v (skip if not started)
   * STOP_REMOTE_JOURNALER_REPLAY
   *    |
   *    v
   * WAIT_FOR_IN_FLIGHT_OPS
   *    |
   *    v
   * <shutdown>
   *
   * @endverbatim
   */

  // 远端条目携带编码载荷及向日志确认时使用的提交编号。
  typedef typename librbd::journal::TypeTraits<ImageCtxT>::ReplayEntry ReplayEntry;

  // 生命周期状态控制取条目和关闭，独立于客户端复制阶段。
  enum State {
    // 远端日志和本地外部回放尚在初始化。
    STATE_INIT,
    // 可以接收条目并安排进度刷新。
    STATE_REPLAYING,
    // 禁止继续取条目，已发出的工作可能还在收尾。
    STATE_COMPLETE
  };

  // 每条事件独立持有自己的提交凭据。
  struct C_ReplayCommitted;
  // 将远端元数据变化转入工作队列。
  struct RemoteJournalerListener;
  // 接收远端可读和读取结束通知。
  struct RemoteReplayHandler;
  // 监听本地关闭、提升及重同步请求。
  struct LocalJournalListener;

  // 借用镜像服务的工作队列、定时器及其锁。
  Threads<ImageCtxT>* m_threads;
  // 远端客户端查找键，也是转换标签归属时的本端身份。
  std::string m_local_mirror_uuid;
  // 在整个回放期间提供本地映像和远端日志。
  StateBuilder<ImageCtxT>* m_state_builder;
  // 由上层接收通知后主动查询回放状态。
  ReplayerListener* m_replayer_listener;

  // 串行化生命周期变化、取条目和错误记录，定时任务另受定时器锁约束。
  mutable ceph::mutex m_lock;

  // 初始打开和事件就绪时取得的映像标识，用于识别改名。
  std::string m_image_spec;
  // 初始化与关闭共用一个回调槽，通知初始化时暂时腾空。
  Context* m_on_init_shutdown = nullptr;

  // 初始状态允许在初始化通知期间接收关闭要求。
  State m_state = STATE_INIT;
  // 保存首个非零错误，进入常规关闭时重新记账。
  int m_error_code = 0;
  // 与当前记录的错误码一起更新。
  std::string m_error_description;
  // 本地重同步通知或配置允许的断连恢复可置位。
  bool m_resync_requested = false;

  // 保持本地日志引用，切换标签停止外部回放时要重新获取。
  ceph::ref_t<typename std::remove_pointer<decltype(ImageCtxT::journal)>::type>
    m_local_journal;
  // 注册到远端元数据的监听器，排空普通操作前先移除。
  RemoteJournalerListener* m_remote_listener = nullptr;

  // 当前标签阶段的本地回放接口，停启之间可为空。
  librbd::journal::Replay<ImageCtxT>* m_local_journal_replay = nullptr;
  // 负责回放前清理快照映射和改写重命名事件。
  EventPreprocessor<ImageCtxT>* m_event_preprocessor = nullptr;
  // 结合日志缓存和事件速率估算进度。
  ReplayStatusFormatter<ImageCtxT>* m_replay_status_formatter = nullptr;
  // 只有启动实时回放后才需停止远端读取。
  RemoteReplayHandler* m_remote_replay_handler = nullptr;
  // 外部回放每次重建后重新安装本地监听。
  LocalJournalListener* m_local_journal_listener = nullptr;

  PerfCounters *m_perf_counters = nullptr;

  // 当前取出的原始条目，提交处理前移入独立回调。
  ReplayEntry m_replay_entry;
  // 当前编码载荷字节数，在事件解码成功后取得。
  uint64_t m_replay_bytes = 0;
  // 从延迟等待结束开始计算本轮处理耗时。
  utime_t m_replay_start_time;
  // 首条事件必须先获取并解码标签，不能只比较初始零编号。
  bool m_replay_tag_valid = false;
  // 本次弹出条目所属的远端标签编号。
  uint64_t m_replay_tag_tid = 0;
  // 缓存最近获取的原始远端标签，供同代后续条目复用。
  cls::journal::Tag m_replay_tag;
  // 解码出的归属和前驱用于分配对应本地标签。
  librbd::journal::TagData m_replay_tag_data;
  // 当前事件的可修改副本，允许下一条进入前完成预处理。
  librbd::journal::EventEntry m_event_entry;

  // 跟踪换标签时的停启，避免关闭同时停止同一本地回放接口。
  AsyncOpTracker m_flush_tracker;

  // 从远端取出到提交收尾或提前放弃，每条事件占用一次计数。
  AsyncOpTracker m_event_replay_tracker;
  // 延迟处理的单条事件，取消成功时由取消方归还事件计数。
  Context *m_delayed_preprocess_task = nullptr;

  // 跟踪状态查询、通知和普通刷新，关闭末尾统一等待。
  AsyncOpTracker m_in_flight_op_tracker;
  // 合并多次事件完成触发的刷新，任务结束后才允许重新安排。
  Context *m_flush_local_replay_task = nullptr;

  // 元数据变化后复核本站点的远端客户端状态。
  void handle_remote_journal_metadata_updated();

  // 回放中至多保留一个延后刷新的任务。
  void schedule_flush_local_replay_task();
  // 关闭时撤销尚待触发的刷新。
  void cancel_flush_local_replay_task();
  // 计入在途操作，刷新结束后通知状态变化。
  void handle_flush_local_replay_task(int r);

  // 先要求本地处理完已提交的回放操作。
  void flush_local_replay(Context* on_flush);
  // 本地失败时直接回报，成功才继续刷新远端位置。
  void handle_flush_local_replay(Context* on_flush, int r);

  // 重新检查运行状态后请求远端保存提交进度。
  void flush_commit_position(Context* on_flush);
  // 把远端刷新结果交给此次刷新调用者。
  void handle_flush_commit_position(Context* on_flush, int r);

  // 启动引导准备的远端日志实例。
  void init_remote_journaler();
  // 安装监听并验证本端的注册记录。
  void handle_init_remote_journaler(int r);

  // 在映像锁保护下获得本地日志并请求外部回放。
  void start_external_replay(std::unique_lock<ceph::mutex>& locker);
  // 通知初始化完成，再判断能否开始实时读取。
  void handle_start_external_replay(int r);

  // 先订阅再复查提升和重同步标志，返回假时停止启动。
  bool add_local_journal_listener(std::unique_lock<ceph::mutex>& locker);

  // 离锁交付初始化结果，若期间收到关闭要求则返回假。
  bool notify_init_complete(std::unique_lock<ceph::mutex>& locker);

  // 等待换标签涉及的旧回放停止和新回放启动。
  void wait_for_flush();
  // 换代结束后才能发起最终关闭。
  void handle_wait_for_flush(int r);

  // 停止本地回放以释放批量操作和等待配对事件的请求。
  void shut_down_local_journal_replay();
  // 记录停止错误后仍然排空事件。
  void handle_shut_down_local_journal_replay(int r);

  // 等待每条已取事件交还计数。
  void wait_for_event_replay();
  // 事件不再使用本地映像后进入关闭。
  void handle_wait_for_event_replay(int r);

  // 解除本地监听和外部回放，再发起映像关闭。
  void close_local_image();
  // 即使本地关闭报错也继续停止远端读取。
  void handle_close_local_image(int r);

  // 仅在已开始实时读取时请求停止。
  void stop_remote_journaler_replay();
  // 归还远端读取回调对象并等待剩余工作。
  void handle_stop_remote_journaler_replay(int r);

  // 移除元数据监听后等待已登记的异步工作。
  void wait_for_in_flight_ops();
  // 交付初始化失败或关闭的最终结果。
  void handle_wait_for_in_flight_ops(int r);

  // 换代时排空旧标签下的本地操作。
  void replay_flush();
  // 释放旧回放并重新取得当前本地日志。
  void handle_replay_flush_shut_down(int r);
  // 换代停启结束后复查停止和角色变化。
  void handle_replay_flush(int r);

  // 按当前条目的远端标签编号请求标签。
  void get_remote_tag();
  // 解码成功后才允许复用该标签。
  void handle_get_remote_tag(int r);

  // 转换两端站点身份并处理降级边界。
  void allocate_local_tag();
  // 本地标签分配成功后才处理本代第一条事件。
  void handle_allocate_local_tag(int r);

  // 持锁记录首个错误，后续错误不覆盖它。
  void handle_replay_error(int r, const std::string &error);

  // 无锁调用者通过此入口读取完成状态。
  bool is_replay_complete() const;
  // 已持状态锁时复用锁，避免递归获取。
  bool is_replay_complete(const std::unique_lock<ceph::mutex>& locker) const;

  // 供外部回调报告停止原因。
  void handle_replay_complete(int r, const std::string &error_desc);
  // 持锁终止取条目并按需通知上层。
  void handle_replay_complete(const std::unique_lock<ceph::mutex>&,
                              int r, const std::string &error_desc);
  // 接收远端可读通知后尝试取一条。
  void handle_replay_ready();
  // 在已有锁下取下一条，成功登记后会释放传入的锁。
  void handle_replay_ready(std::unique_lock<ceph::mutex>& locker);

  // 解码事件并按源端时间戳计算剩余延迟。
  void preprocess_entry();
  // 到期后将处理权从定时器交回工作队列。
  void handle_delayed_preprocess_task(int r);
  // 检查当前事件是否需要快照映射处理。
  void handle_preprocess_entry_ready(int r);
  // 区分失锁取消与预处理错误。
  void handle_preprocess_entry_safe(int r);

  // 分别设置可以继续和提交完成两个回调。
  void process_entry();
  // 收到就绪通知即可更新速率并尝试下一条。
  void handle_process_entry_ready(int r);
  // 按独立保存的条目确认进度并结束在途计数。
  void handle_process_entry_safe(const ReplayEntry& replay_entry,
                                 uint64_t relay_bytes,
                                 const utime_t &replay_start_time, int r);

  // 记录重同步要求，交给上层处理映像重建。
  void handle_resync_image();

  // 排队通知上层重新读取状态。
  void notify_status_updated();

  // 成功撤销延迟任务时负责补齐其事件计数。
  void cancel_delayed_preprocess_task();

  // 解码对端记录，检查当前目标断连时是否要求自动重同步。
  int validate_remote_client_state(
      const cls::journal::Client& remote_client,
      librbd::journal::MirrorPeerClientMeta* remote_client_meta,
      bool* resync_requested, std::string* error);

  void register_perf_counters();
  void unregister_perf_counters();

};

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_replayer::journal::Replayer<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_REPLAYER_JOURNAL_REPLAYER_H
