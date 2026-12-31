// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_H
#define CEPH_LIBRBD_JOURNAL_H

#include "include/int_types.h"
#include "include/Context.h"
#include "include/interval_set.h"
#include "include/rados/librados_fwd.hpp"
#include "common/AsyncOpTracker.h"
#include "common/Cond.h"
#include "common/Timer.h"
#include "common/RefCountedObj.h"
#include "journal/Future.h"
#include "journal/JournalMetadataListener.h"
#include "journal/ReplayEntry.h"
#include "journal/ReplayHandler.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/io/Types.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"

#include <algorithm>
#include <list>
#include <string>
#include <atomic>
#include <unordered_map>

class ContextWQ;
namespace journal { class Journaler; }

namespace librbd {

class ImageCtx;

namespace journal { template <typename> class Replay; }

// 协调镜像预写日志的重放、追加、对象完成记账和镜像站点切换。
template <typename ImageCtxT = ImageCtx>
class Journal : public RefCountedObject {
public:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * UNINITIALIZED ---> INITIALIZING ---> REPLAYING ------> FLUSHING ---> READY
   *    |                 *  .  ^             *  .              *           |
   *    |                 *  .  |             *  .              *           |
   *    |                 *  .  |    (error)  *  . . . . . . .  *           |
   *    |                 *  .  |             *              .  *           |
   *    |                 *  .  |             v              .  *           |
   *    |                 *  .  |         FLUSHING_RESTART   .  *           |
   *    |                 *  .  |             |              .  *           |
   *    |                 *  .  |             |              .  *           |
   *    |                 *  .  |             v              .  *           v
   *    |                 *  .  |         RESTARTING  < * * * * *       STOPPING
   *    |                 *  .  |             |              .              |
   *    |                 *  .  |             |              .              |
   *    |       * * * * * *  .  \-------------/              .              |
   *    |       * (error)    .                               .              |
   *    |       *            .   . . . . . . . . . . . . . . .              |
   *    |       *            .   .                                          |
   *    |       v            v   v                                          |
   *    |     CLOSED <----- CLOSING <---------------------------------------/
   *    |       |
   *    |       v
   *    \---> <finish>
   *
   * @endverbatim
   */
  // 打开和关闭共享状态机，只有就绪与关闭会集中唤醒等待者。
  enum State {
    // 尚未创建底层日志器。
    STATE_UNINITIALIZED,
    // 正在打开日志并读取镜像客户端及标签信息。
    STATE_INITIALIZING,
    // 由内部或外部事件源驱动重放。
    STATE_REPLAYING,
    // 已确定需要重启，先停止并排空旧一轮重放。
    STATE_FLUSHING_RESTART,
    // 正在关闭旧实例以重新打开日志。
    STATE_RESTARTING_REPLAY,
    // 已读完日志，仍须等待应用结果和提交位置刷新。
    STATE_FLUSHING_REPLAY,
    // 本地追加已启动，是否记录新请求还要看策略。
    STATE_READY,
    // 已停止接收新追加，仍可收到日志写入通知。
    STATE_STOPPING,
    // 正在等待后台操作结束并关闭底层实例。
    STATE_CLOSING,
    // 关闭已结束，可向等待者交付结果。
    STATE_CLOSED
  };

  // 镜像自身的日志客户端键，用于定位其提交位置。
  static const std::string IMAGE_CLIENT_ID;
  // 标签中的本地所有者标识。
  static const std::string LOCAL_MIRROR_UUID;
  // 标识镜像已降级且暂时没有所有者。
  static const std::string ORPHAN_MIRROR_UUID;

  // 绑定镜像及共享调度资源，打开操作另行发起。
  Journal(ImageCtxT &image_ctx);
  // 仅允许未打开或关闭完成的实例析构。
  ~Journal();

  // 取得集群上下文共享的专用日志工作队列。
  static void get_work_queue(CephContext *cct, ContextWQ **work_queue);

  // 调用方持镜像锁，检查特性、只读状态和当前快照。
  static bool is_journal_supported(ImageCtxT &image_ctx);
  // 按对象大小阶数、分散宽度和池创建本地日志，等待结果。
  static int create(librados::IoCtx &io_ctx, const std::string &image_id,
                    uint8_t order, uint8_t splay_width,
                    const std::string &object_pool);
  // 同步删除指定镜像的日志。
  static int remove(librados::IoCtx &io_ctx, const std::string &image_id);
  // 同步重置日志并指定本地站点身份。
  static int reset(librados::IoCtx &io_ctx, const std::string &image_id);

  // 借用镜像元数据池和操作队列异步查询标签是否属于本地。
  static void is_tag_owner(ImageCtxT *image_ctx, bool *is_tag_owner,
                           Context *on_finish);
  // 无需已打开的镜像实例，成功时才填写归属判断。
  static void is_tag_owner(librados::IoCtx& io_ctx, std::string& image_id,
                           bool *is_tag_owner, asio::ContextWQ *op_work_queue,
                           Context *on_finish);
  // 返回实际站点标识，调用方须保留输出直到完成。
  static void get_tag_owner(librados::IoCtx& io_ctx, std::string& image_id,
                            std::string *mirror_uuid,
                            asio::ContextWQ *op_work_queue, Context *on_finish);
  // 更新客户端的重新同步请求标志，返回标记写入结果。
  static int request_resync(ImageCtxT *image_ctx);
  // 发起非强制的主角色提升。
  static void promote(ImageCtxT *image_ctx, Context *on_finish);
  // 异步放弃当前主角色。
  static void demote(ImageCtxT *image_ctx, Context *on_finish);

  // 只判断状态是否就绪，不检查追加策略。
  bool is_journal_ready() const;
  // 重放排空及重启期间也返回真。
  bool is_journal_replaying() const;
  // 镜像锁内检查就绪状态和策略，供写路径决定是否生成日志。
  bool is_journal_appending() const;

  // 在下一稳态交付状态结果，打开失败也能经关闭路径通知。
  void wait_for_journal_ready(Context *on_ready);

  // 注册对象日志层，异步打开并重放已有记录。
  void open(Context *on_finish);
  // 通知监听者并等待停止、关闭及对象分发层卸载。
  void close(Context *on_finish);

  // 按缓存标签判断本地是否持有当前日志历史。
  bool is_tag_owner() const;
  // 取当前标签编号的锁内快照。
  uint64_t get_tag_tid() const;
  // 按值返回当前标签的归属和历史衔接信息。
  journal::TagData get_tag_data() const;

  // 以本地已知提交点为前驱创建新标签。
  void allocate_local_tag(Context *on_finish);
  // 使用指定站点和前驱分配标签，完成时更新本地缓存。
  void allocate_tag(const std::string &mirror_uuid,
                    const journal::TagPredecessor &predecessor,
                    Context *on_finish);

  // 请求持久化底层已提交的位置。
  void flush_commit_position(Context *on_finish);

  // 首次用户刷新可解除日志对象的初始直写策略。
  void user_flushed();

  // 按镜像字节范围编码写入，返回供所有对象共用的事务号。
  uint64_t append_write_event(const io::Extents &image_extents,
                              const bufferlist &bl,
                              bool flush_entry);
  // 为每段记录重复模式和目标长度，刷新标志控制是否主动写出。
  uint64_t append_write_same_event(const io::Extents &image_extents,
                                   const bufferlist &bl,
                                   bool flush_entry);
  // 成对保存比较值及新值，比较不匹配可从日志待提交范围中结清。
  uint64_t append_compare_and_write_event(uint64_t offset,
                                          size_t length,
                                          const bufferlist &cmp_bl,
                                          const bufferlist &write_bl,
                                          bool flush_entry);
  // 记录丢弃区间和以字节为单位的粒度。
  uint64_t append_discard_event(const io::Extents &image_extents,
                                uint32_t discard_granularity_bytes,
                                bool flush_entry);
  // 登记单条事件，指定可在日志记账时过滤的返回码。
  uint64_t append_io_event(journal::EventEntry &&event_entry,
                           uint64_t offset, size_t length,
                           bool flush_entry, int filter_ret_val);
  // 无需逐区间跟踪时一次交付整个事件的数据侧结果。
  void commit_io_event(uint64_t tid, int r);
  // 交付镜像字节范围，最后一段完成时按累计结果记账。
  void commit_io_event_extent(uint64_t tid, uint64_t offset, uint64_t length,
                              int r);

  // 追加管理操作的开始标记，保留句柄直到结束记录到达。
  void append_op_event(uint64_t op_tid, journal::EventEntry &&event_entry,
                       Context *on_safe);
  // 追加含业务结果的结束记录并推进配对记录的提交位置。
  void commit_op_event(uint64_t tid, int r, Context *on_safe);
  // 重放中的管理操作按操作号登记可恢复通知。
  void replay_op_ready(uint64_t op_tid, Context *on_resume);

  // 登记日志结果等待者并主动推动尚未完成的写出。
  void flush_event(uint64_t tid, Context *on_safe);
  // 只等日志侧结果，允许底层沿用原批量策略。
  void wait_event(uint64_t tid, Context *on_safe);

  // 原子分配管理操作号，与普通数据事件编号分开。
  uint64_t allocate_op_tid() {
    uint64_t op_tid = ++m_op_tid;
    // 零是尚未分配的标记，计数器回绕不可接受。
    ceph_assert(op_tid != 0);
    return op_tid;
  }

  // 停止本地追加后向外部提供重放器借用指针。
  void start_external_replay(journal::Replay<ImageCtxT> **journal_replay,
                             Context *on_start);
  // 收回外部重放器，随后恢复追加或完成待处理的关闭。
  void stop_external_replay();

  // 登记借用的监听对象，同一指针只保留一份。
  void add_listener(journal::Listener *listener);
  // 等待正在使用快照的通知结束后再移除监听者。
  void remove_listener(journal::Listener *listener);

  // 成功时从客户端缓存返回是否已请求重新同步。
  int is_resync_requested(bool *do_resync);

  // 借出本实例使用的日志工作队列。
  inline ContextWQ *get_work_queue() {
    return m_work_queue;
  }

private:
  // 所属镜像提供配置、元数据池、分发层和操作回调队列。
  ImageCtxT &m_image_ctx;

  // mock unit testing support
  typedef journal::TypeTraits<ImageCtxT> TypeTraits;
  typedef typename TypeTraits::Journaler Journaler;
  typedef typename TypeTraits::Future Future;
  typedef typename TypeTraits::ReplayEntry ReplayEntry;

  // 每个缓冲保存一条已编码的日志记录。
  typedef std::list<bufferlist> Bufferlists;
  // 用于批量交付稳态或日志写入通知。
  typedef std::list<Context *> Contexts;
  // 保留同一次操作按追加顺序产生的所有句柄。
  typedef std::list<Future> Futures;
  // 用镜像字节坐标追踪仍未完成的范围。
  typedef interval_set<uint64_t> ExtentInterval;

  // 一笔镜像事务分别追踪日志结果与数据侧进度，两者可先后到达。
  struct Event {
    // 尾句柄用于等待，提交时则逐一处理所有句柄。
    Futures futures;
    // 日志回调到达时整批取走这些等待者。
    Contexts on_safe_contexts;
    // 对象回报或被后写覆盖时从中扣除对应镜像范围。
    ExtentInterval pending_extents;
    // 仅匹配的负值可在数据侧记账时视为成功，零表示不过滤错误。
    int filter_ret_val = 0;
    // 数据侧已结束或已被覆盖，不保证实际写入成功。
    bool committed_io = false;
    // 日志回调已经到达，是否成功还要查看返回码。
    bool safe = false;
    // 初始为零，保存区间首错或日志回调记录的结果。
    int ret_val = 0;

    // 按键创建空表项时先采用成员默认状态。
    Event() {
    }
    // 将多条追加句柄与原始镜像区间归入同一事务。
    Event(const Futures &_futures, const io::Extents &image_extents,
          int filter_ret_val)
      : futures(_futures), filter_ret_val(filter_ret_val) {
      // 逐段建立待完成集合，不按日志切片个数计数。
      for (auto &extent : image_extents) {
        // 空区间没有可扣减字节，刷新类事件另走整笔完成。
        if (extent.second > 0) {
          // 按起始偏移和字节长度登记。
          pending_extents.insert(extent.first, extent.second);
        }
      }
    }
  };

  // 数据事件表以非零日志事务号索引。
  typedef std::unordered_map<uint64_t, Event> Events;
  // 管理操作号对应尚未配对的开始句柄。
  typedef std::unordered_map<uint64_t, Future> TidToFutures;

  // 把尾条目写入结果关联回原镜像事务。
  struct C_IOEventSafe : public Context {
    // 借用负责管理事件表的日志实例。
    Journal *journal;
    // 保存本组条目共享的事务号。
    uint64_t tid;

    // 在登记通知时固定事务身份。
    C_IOEventSafe(Journal *_journal, uint64_t _tid)
      : journal(_journal), tid(_tid) {
    }

    // 将日志结果交给事件表，与数据侧状态汇合。
    void finish(int r) override {
      journal->handle_io_event_safe(r, tid);
    }
  };

  // 在结束条目刷新期间同时持有管理操作的两端记录。
  struct C_OpEventSafe : public Context {
    // 配对提交所使用的日志实例。
    Journal *journal;
    // 用于关联管理操作开始和结束的编号。
    uint64_t tid;
    // 从待配对表取出的开始记录。
    Future op_start_future;
    // 携带管理操作返回码的结束记录。
    Future op_finish_future;
    // 最终接收提交位置刷新通知的上下文。
    Context *on_safe;

    // 复制两个句柄，异步执行时无需再查配对表。
    C_OpEventSafe(Journal *journal, uint64_t tid, const Future &op_start_future,
                  const Future &op_finish_future, Context *on_safe)
      : journal(journal), tid(tid), op_start_future(op_start_future),
        op_finish_future(op_finish_future), on_safe(on_safe) {
    }

    // 尾条目刷新结束后转交成对提交逻辑。
    void finish(int r) override {
      journal->handle_op_event_safe(r, tid, op_start_future, op_finish_future,
                                    on_safe);
    }
  };

  // 保留底层原条目直到重放应用结果到达。
  struct C_ReplayProcessSafe : public Context {
    // 接收重放结果并决定是否重新打开的日志实例。
    Journal *journal;
    // 只有应用成功才用此身份向底层报告已提交。
    ReplayEntry replay_entry;

    // 移入原条目，使其跨越异步应用阶段。
    C_ReplayProcessSafe(Journal *journal, ReplayEntry &&replay_entry) :
      journal(journal), replay_entry(std::move(replay_entry)) {
    }
    // 交付应用结果，与可继续取件的通知分离。
    void finish(int r) override {
      journal->handle_replay_process_safe(replay_entry, r);
    }
  };

  // 将底层重放读取器的两类通知接入镜像状态机。
  struct ReplayHandler : public ::journal::ReplayHandler {
    // 指向持有此处理器的日志实例。
    Journal *journal;
    // 构造时绑定接收可读和结束通知的实例。
    ReplayHandler(Journal *_journal) : journal(_journal) {
    }

    // 有条目可用时尝试领取一条。
    void handle_entries_available() override {
      journal->handle_replay_ready();
    }
    // 读取结束只启动排空，尚未确认所有条目应用成功。
    void handle_complete(int r) override {
      journal->handle_replay_complete(r);
    }
  };

  // 借用集群级专用工作队列，区别于镜像操作队列。
  ContextWQ *m_work_queue = nullptr;
  // 底层日志器借用的共享定时器。
  SafeTimer *m_timer = nullptr;
  // 与共享定时器配套的互斥锁。
  ceph::mutex *m_timer_lock = nullptr;

  // 当前底层实例，重启时先销毁再创建。
  Journaler *m_journaler;
  // 保护状态转换、标签、管理操作配对和监听者集合。
  mutable ceph::mutex m_lock = ceph::make_mutex("Journal<I>::m_lock");
  // 决定当前能否取重放记录、接受追加或完成关闭。
  State m_state;
  // 打开后取得的单条编码字节上限，零表示尚未取得。
  uint64_t m_max_append_size = 0;
  // 从镜像客户端元数据取得的日志标签类别。
  uint64_t m_tag_class = 0;
  // 当前追加使用的标签事务号，区别于单次写请求编号。
  uint64_t m_tag_tid = 0;
  // 打开时读取的镜像客户端信息。
  journal::ImageClientMeta m_client_meta;
  // 缓存当前标签的站点归属和前驱位置。
  journal::TagData m_tag_data;

  // 记录状态转换期间首个错误，重放成功后清零。
  int m_error_result;
  // 等待下一次就绪或关闭的上下文集合。
  Contexts m_wait_for_state_contexts;

  // 内嵌的底层重放通知接收者。
  ReplayHandler m_replay_handler;
  // 过渡阶段收到关闭请求时置真，使后续收尾优先关闭。
  bool m_close_pending;

  // 独立保护数据事件表、等待者和剩余区间。
  ceph::mutex m_event_lock = ceph::make_mutex("Journal<I>::m_event_lock");
  // 在状态锁下递增分配的数据事件编号，初始为零。
  uint64_t m_event_tid;
  // 按编号保存尚未同时结束日志侧与数据侧的事务。
  Events m_events;

  // 原子抢占首次用户刷新的批量策略切换机会。
  std::atomic<bool> m_user_flushed = false;

  // 管理操作独立使用原子编号序列。
  std::atomic<uint64_t> m_op_tid = { 0 };
  // 状态锁保护尚待结束标记配对的开始记录。
  TidToFutures m_op_futures;

  // 正等待本条允许继续取件，不代表所有在途应用都已提交。
  bool m_processing_entry = false;
  // 构造时置假，本实现未用此字段决定是否放行写入。
  bool m_blocking_writes;

  // 内部和外部重放共用的事件处理器，退出重放后释放。
  journal::Replay<ImageCtxT> *m_journal_replay;

  // 跟踪异步重放结果和标签刷新，供排空与关闭等待。
  AsyncOpTracker m_async_journal_op_tracker;

  // 接收底层日志元数据变更并转交专用队列。
  struct MetadataListener : public ::journal::JournalMetadataListener {
    // 回指所属日志，以便在队列中检查最新状态。
    Journal<ImageCtxT> *journal;

    // 创建监听适配器时固定所属实例。
    MetadataListener(Journal<ImageCtxT> *journal) : journal(journal) { }

    // 只排队触发检查，标签由后续查询获取。
    void handle_update(::journal::JournalMetadata *) override;
  } m_metadata_listener;

  // 按对象地址去重的监听者集合类型。
  typedef std::set<journal::Listener *> Listeners;
  // 保存借用的监听者，通知时复制一份集合。
  Listeners m_listeners;
  // 协调通知批次与等待移除的线程。
  ceph::condition_variable m_listener_cond;
  // 锁外遍历快照期间保持为真，防止监听者提前退出。
  bool m_listener_notify = false;

  // 每轮刷新递增，异步返回时用于淘汰过期结果。
  uint64_t m_refresh_sequence = 0;

  // 已持状态锁的路径直接判断是否在重放相关阶段。
  bool is_journal_replaying(const ceph::mutex &) const;
  // 已持状态锁时直接比较缓存的站点标识。
  bool is_tag_owner(const ceph::mutex &) const;

  // 将单个镜像范围按条目容量拆片，缓冲偏移独立计算。
  void add_write_event_entries(uint64_t offset, size_t length,
                               const bufferlist &bl,
                               uint64_t buffer_offset,
                               Bufferlists *bufferlists);
  // 追加一组记录并登记统一事务，按标志主动刷新或被动等待。
  uint64_t append_io_events(journal::EventType event_type,
                            const Bufferlists &bufferlists,
                            const io::Extents &extents, bool flush_entry,
                            int filter_ret_val);
  // 事件锁内登记等待，结果已知时返回无效句柄。
  Future wait_event(ceph::mutex &lock, uint64_t tid, Context *on_safe);

  // 初始化底层日志器并读取客户端与标签。
  void create_journaler();
  // 进入最终关闭，等待在途工作结束再关底层。
  void destroy_journaler(int r);
  // 关闭旧实例并安排重新打开，保留稳态等待者。
  void recreate_journaler(int r);

  // 数据侧结束时判断是否可以提交日志并删除表项。
  void complete_event(typename Events::iterator it, int r);

  // 设定追加及批量参数，随后进入就绪状态。
  void start_append();

  // 打开成功启动重放，失败经关闭路径通知。
  void handle_open(int r);

  // 仅在重放状态取下一条并启动解码。
  void handle_replay_ready();
  // 读取结束后停止读取并等待应用结果。
  void handle_replay_complete(int r);
  // 释放当前取件位置，尝试推进下一条。
  void handle_replay_process_ready(int r);
  // 按应用结果提交原条目或触发重放重启。
  void handle_replay_process_safe(ReplayEntry replay_entry, int r);

  // 本地追加停止后交付外部重放器，失败则恢复追加。
  void handle_start_external_replay(int r,
                                    journal::Replay<ImageCtxT> **journal_replay,
                                    Context *on_finish);

  // 失败排空后优先检查关闭请求，再决定是否重建。
  void handle_flushing_restart(int r);
  // 正常排空后复核迟到的错误，成功才转入追加。
  void handle_flushing_replay();

  // 本地追加已停止，将结果带入底层关闭。
  void handle_recording_stopped(int r);

  // 释放关闭后的实例，按状态选择重开或最终通知。
  void handle_journal_destroyed(int r);

  // 汇合日志结果和提前结束的数据操作，通知等待者。
  void handle_io_event_safe(int r, uint64_t tid);
  // 成对提交管理记录并刷新提交位置。
  void handle_op_event_safe(int r, uint64_t tid, const Future &op_start_future,
                            const Future &op_finish_future, Context *on_safe);

  // 就绪状态下停止追加，异步等待排空。
  void stop_recording();

  // 保存首错并在稳态集中交付结果。
  void transition_state(State state, int r);

  // 仅就绪或关闭可立即结束稳态等待。
  bool is_steady_state() const;
  // 在过渡态登记下次稳态的通知对象。
  void wait_for_steady_state(Context *on_state);

  // 持锁读取并校验客户端缓存中的重新同步标记。
  int check_resync_requested(bool *do_resync);

  // 按归属与监听需求决定是否发起新一轮标签查询。
  void handle_metadata_updated();
  // 核对轮次和标签编号，锁外通知提升或重新同步。
  void handle_refresh_metadata(uint64_t refresh_sequence, uint64_t tag_tid,
                               journal::TagData tag_data, int r);

};

} // namespace librbd

extern template class librbd::Journal<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_JOURNAL_H
