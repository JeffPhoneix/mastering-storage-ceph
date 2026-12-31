// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_JOURNAL_METADATA_H
#define CEPH_JOURNAL_JOURNAL_METADATA_H

#include "include/int_types.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "common/AsyncOpTracker.h"
#include "common/Cond.h"
#include "common/Timer.h"
#include "common/ceph_mutex.h"
#include "common/RefCountedObj.h"
#include "common/WorkQueue.h"
#include "cls/journal/cls_journal_types.h"
#include "journal/JournalMetadataListener.h"
#include "journal/Settings.h"
#include <boost/noncopyable.hpp>
#include <boost/optional.hpp>
#include <functional>
#include <list>
#include <map>
#include <string>
#include "include/ceph_assert.h"

namespace journal {

// 将日志头的共享状态和当前客户端尚未写回的进度分开维护。
class JournalMetadata : public RefCountedObject, boost::noncopyable {
public:
  // 只有连续提交位置推进时才向调用者索取完成回调。
  typedef std::function<Context*()> CreateContext;
  // 一个对象内以标签号和条目序号表示的回放位置。
  typedef cls::journal::ObjectPosition ObjectPosition;
  // 按新旧排列的各条带位置。
  typedef cls::journal::ObjectPositions ObjectPositions;
  // 客户端恢复时读取的整组提交位置。
  typedef cls::journal::ObjectSetPosition ObjectSetPosition;
  // 日志头中同时存储客户端状态、私有数据和进度。
  typedef cls::journal::Client Client;
  // 一段日志共用的标签及其类别和数据。
  typedef cls::journal::Tag Tag;

  // 刷新时按客户端标识查找当前客户端。
  typedef std::set<Client> RegisteredClients;
  // 逐页追加标签，保留服务端返回的编号顺序。
  typedef std::list<Tag> Tags;

  // 先监听日志头，再读取布局和客户端状态。
  void init(Context *on_init);
  // 停止监听并等待进度刷写、监听回调和在途操作收尾。
  void shut_down(Context *on_finish);

  // 标志在发起初始化时即置位，读取成功须以回调为准。
  bool is_initialized() const { return m_initialized; }

  // 异步取对象大小指数、条带宽度及数据池编号。
  void get_immutable_metadata(uint8_t *order, uint8_t *splay_width,
			      int64_t *pool_id, Context *on_finish);

  // 将保留下界、活动集合和客户端列表写入调用者提供的存储。
  void get_mutable_metadata(uint64_t *minimum_set, uint64_t *active_set,
			    RegisteredClients *clients, Context *on_finish);

  // 等待正在执行的通知结束后登记借用指针。
  void add_listener(JournalMetadataListener *listener);
  // 移除返回后，已有通知不再访问该监听者。
  void remove_listener(JournalMetadataListener *listener);

  // 用本实例的客户端标识和上层私有数据注册。
  void register_client(const bufferlist &data, Context *on_finish);
  // 只更新当前客户端的数据字段。
  void update_client(const bufferlist &data, Context *on_finish);
  // 注销要求客户端标识非空。
  void unregister_client(Context *on_finish);
  // 按传入标识直接查日志头，可查询其他客户端。
  void get_client(const std::string &client_id, cls::journal::Client *client,
                  Context *on_finish);

  // 竞争分配标签号，创建后读回服务端确定的完整标签。
  void allocate_tag(uint64_t tag_class, const bufferlist &data,
                    Tag *tag, Context *on_finish);
  // 读取单个标签，结果缓冲须保留到回调。
  void get_tag(uint64_t tag_tid, Tag *tag, Context *on_finish);
  // 零游标从头列举，非零游标排除该编号及更早标签，可按类别过滤。
  void get_tags(uint64_t start_after_tag_tid,
                const boost::optional<uint64_t> &tag_class, Tags *tags,
                Context *on_finish);

  // 借用构造时保存的提交间隔与容量限制。
  inline const Settings &get_settings() const {
    return m_settings;
  }
  // 返回本实例用于登记和推进进度的客户端标识。
  inline const std::string &get_client_id() const {
    return m_client_id;
  }
  // 返回对象字节容量的以二为底的指数。
  inline uint8_t get_order() const {
    return m_order;
  }
  // 将大小指数换算成单个日志对象的字节容量。
  inline uint64_t get_object_size() const {
    return 1 << m_order;
  }
  // 每个对象集合并列的对象数，也是条带轮转模数。
  inline uint8_t get_splay_width() const {
    return m_splay_width;
  }
  // 负数表示沿用日志头所在的池。
  inline int64_t get_pool_id() const {
    return m_pool_id;
  }

  // 把回调和结果交给工作队列，避免在当前调用栈执行。
  inline void queue(Context *on_finish, int r) {
    m_work_queue->queue(on_finish, r);
  }

  // 借用日志器提供的回调队列。
  inline ContextWQ *get_work_queue() {
    return m_work_queue;
  }

  // 供对象轮询与元数据延迟任务共用的定时器。
  inline SafeTimer &get_timer() {
    return *m_timer;
  }
  // 增删定时任务时须与定时器回调使用同一把锁。
  inline ceph::mutex &get_timer_lock() {
    return *m_timer_lock;
  }

  // 裁剪后只向前移动仍保留的最小集合编号。
  void set_minimum_set(uint64_t object_set);
  // 锁内读取下界，避免与裁剪和刷新并发更新交错。
  inline uint64_t get_minimum_set() const {
    std::lock_guard locker{m_lock};
    return m_minimum_set;
  }

  // 同步等待活动集合更新结果。
  int set_active_set(uint64_t object_set);
  // 异步推进写入集合，目标已覆盖时排队返回成功。
  void set_active_set(uint64_t object_set, Context *on_finish);
  // 在锁内读取本地活动集合，可能已领先于日志头回读值。
  inline uint64_t get_active_set() const {
    std::lock_guard locker{m_lock};
    return m_active_set;
  }

  // 若客户端可见更晚标签则报告当前标签过期。
  void assert_active_tag(uint64_t tag_tid, Context *on_finish);

  // 等待本轮位置刷写结束，同步接口不返回错误码。
  void flush_commit_position();
  // 立即送出待写位置，已有在途写时可登记等待者。
  void flush_commit_position(Context *on_safe);
  // 锁内复制最近刷新出的客户端位置，未送写的进度单独保存。
  void get_commit_position(ObjectSetPosition *commit_position) const {
    std::lock_guard locker{m_lock};
    *commit_position = m_client.commit_position;
  }

  // 复制整份缓存，使调用方遍历时不受下次刷新替换影响。
  void get_registered_clients(RegisteredClients *registered_clients) {
    std::lock_guard locker{m_lock};
    *registered_clients = m_registered_clients;
  }

  // 在锁内按标签分配序号，新标签从零开始并返回自增前的值。
  inline uint64_t allocate_entry_tid(uint64_t tag_tid) {
    std::lock_guard locker{m_lock};
    return m_allocated_entry_tids[tag_tid]++;
  }
  // 回放已见条目后抬高下一可分配序号。
  void reserve_entry_tid(uint64_t tag_tid, uint64_t entry_tid);
  // 从未记录过该标签时返回假，输出参数不变。
  bool get_last_allocated_entry_tid(uint64_t tag_tid, uint64_t *entry_tid) const;

  // 以本地递增编号登记一次追加或回放交付。
  uint64_t allocate_commit_tid(uint64_t object_num, uint64_t tag_tid,
                               uint64_t entry_tid);
  // 对象溢出改写目标对象号，提交次序保持不变。
  void overflow_commit_tid(uint64_t commit_tid, uint64_t object_num);
  // 仅能查询仍在待提交表中的位置。
  void get_commit_entry(uint64_t commit_tid, uint64_t *object_num,
                        uint64_t *tag_tid, uint64_t *entry_tid);
  // 允许乱序确认，只有队首连续完成才安排写回。
  void committed(uint64_t commit_tid, const CreateContext &create_context);

  // 同步通知观察者主动重读日志头。
  void notify_update();
  // 异步发送变更提示，通知回调可为空。
  void async_notify_update(Context *on_safe);

  // 阻塞至跟踪器登记的操作结束。
  void wait_for_ops();

private:
  // 由引用工厂创建共享元数据实例。
  FRIEND_MAKE_REF(JournalMetadata);
  // 借用外部队列和定时器，复制日志头所在池的操作上下文。
  JournalMetadata(ContextWQ *work_queue, SafeTimer *timer, ceph::mutex *timer_lock,
                  librados::IoCtx &ioctx, const std::string &oid,
                  const std::string &client_id, const Settings &settings);
  // 销毁前应已退出初始化状态。
  ~JournalMetadata() override;

  // 标签号映射到下一个可分配的条目序号。
  typedef std::map<uint64_t, uint64_t> AllocatedEntryTids;
  // 仅保存外部监听者的地址。
  typedef std::list<JournalMetadataListener*> Listeners;
  // 汇集等待同一批操作结束的回调。
  typedef std::list<Context*> Contexts;

  // 待提交表把内存编号还原为可以写到日志头的位置。
  struct CommitEntry {
    // 日志数据对象的绝对编号，溢出迁移时会增大。
    uint64_t object_num;
    // 该位置所属标签。
    uint64_t tag_tid;
    // 对象中这条记录的标签内序号。
    uint64_t entry_tid;
    // 已收到上层确认仍可能被更早的未确认记录阻挡。
    bool committed;

    // 为按键插入提供尚未确认的初值。
    CommitEntry() : object_num(0), tag_tid(0), entry_tid(0), committed(false) {
    }
    // 登记位置时先等待上层实际完成。
    CommitEntry(uint64_t _object_num, uint64_t _tag_tid, uint64_t _entry_tid)
      : object_num(_object_num), tag_tid(_tag_tid), entry_tid(_entry_tid),
        committed(false) {
    }
  };
  // 按提交编号排序使表首始终是最早尚未移除的条目。
  typedef std::map<uint64_t, CommitEntry> CommitTids;

  // 将日志头的监听事件转交给所属元数据对象。
  struct C_WatchCtx : public librados::WatchCtx2 {
    // 嵌入式监听上下文借用宿主，关闭时要排空监听回调。
    JournalMetadata *journal_metadata;

    // 固定接收通知和错误的实例。
    C_WatchCtx(JournalMetadata *_journal_metadata)
      : journal_metadata(_journal_metadata) {}

    // 通知内容无需解析，保留应答所需的通知号和句柄。
    void handle_notify(uint64_t notify_id, uint64_t cookie,
                               uint64_t notifier_id, bufferlist& bl) override {
      journal_metadata->handle_watch_notify(notify_id, cookie);
    }
    // 连接异常交给宿主清理监听并判断是否重连。
    void handle_error(uint64_t cookie, int err) override {
      journal_metadata->handle_watch_error(err);
    }
  };

  // 延迟重建失效的日志头监听。
  struct C_WatchReset : public Context {
    // 定时回调通过宿主访问监听句柄。
    JournalMetadata *journal_metadata;

    // 任务排入定时器前就计入关闭等待范围。
    C_WatchReset(JournalMetadata *_journal_metadata)
      : journal_metadata(_journal_metadata) {
      journal_metadata->m_async_op_tracker.start_op();
    }
    // 任务销毁时释放计数，覆盖执行和取消路径。
    ~C_WatchReset() override {
      journal_metadata->m_async_op_tracker.finish_op();
    }
    // 到期时由宿主重查是否仍需监听。
    void finish(int r) override {
      journal_metadata->handle_watch_reset();
    }
  };

  // 合并提交间隔内的多次位置推进。
  struct C_CommitPositionTask : public Context {
    // 借用最新位置，任务本身不冻结创建时的进度。
    JournalMetadata *journal_metadata;

    // 等待定时器期间也算在途操作。
    C_CommitPositionTask(JournalMetadata *_journal_metadata)
      : journal_metadata(_journal_metadata) {
      journal_metadata->m_async_op_tracker.start_op();
    }
    // 取消或执行结束均归还任务计数。
    ~C_CommitPositionTask() override {
      journal_metadata->m_async_op_tracker.finish_op();
    }
    // 定时器持有定时锁，再取元数据锁选定本轮提交位置。
    void finish(int r) override {
      std::lock_guard locker{journal_metadata->m_lock};
      journal_metadata->handle_commit_position_task();
    };
  };

  // 处理广播结束，通知错误只交给内部处理函数。
  struct C_AioNotify : public Context {
    // 由宿主记录广播结果并维护在途计数。
    JournalMetadata* journal_metadata;
    // 可选的广播结束通知，不承载广播错误。
    Context *on_safe;

    // 从构造到析构覆盖异步通知的整个等待期。
    C_AioNotify(JournalMetadata *_journal_metadata, Context *_on_safe)
      : journal_metadata(_journal_metadata), on_safe(_on_safe) {
      journal_metadata->m_async_op_tracker.start_op();
    }
    // 外部回调返回后才允许关闭等待结束。
    ~C_AioNotify() override {
      journal_metadata->m_async_op_tracker.finish_op();
    }
    // 先记录底层结果，再向可选的上层回调报告结束。
    void finish(int r) override {
      journal_metadata->handle_notified(r);
      // 未请求回执时无需额外调用。
      if (on_safe != nullptr) {
        on_safe->complete(0);
      }
    }
  };

  // 把元数据操作结果转换为成功后广播或直接报错。
  struct C_NotifyUpdate : public Context {
    // 通过宿主向同一日志头发送通知。
    JournalMetadata* journal_metadata;
    // 原调用者可省略回调，例如仅推进保留下界时。
    Context *on_safe;

    // 在元数据操作开始前登记，避免关闭遗漏后续广播。
    C_NotifyUpdate(JournalMetadata *_journal_metadata, Context *_on_safe = NULL)
      : journal_metadata(_journal_metadata), on_safe(_on_safe) {
      journal_metadata->m_async_op_tracker.start_op();
    }
    // 广播已接手或错误已交付后释放本阶段计数。
    ~C_NotifyUpdate() override {
      journal_metadata->m_async_op_tracker.finish_op();
    }
    // 根据前一阶段结果选择通知路径。
    void finish(int r) override {
      // 成功时把回调转给广播，避免在此重复完成。
      if (r == 0) {
        journal_metadata->async_notify_update(on_safe);
        return;
      }
      // 失败时跳过广播并保留原错误码。
      if (on_safe != NULL) {
        on_safe->complete(r);
      }
    }
  };

  // 初始化期间衔接布局读取和首次可变状态刷新。
  struct C_ImmutableMetadata : public Context {
    // 布局输出直接写入宿主字段。
    JournalMetadata* journal_metadata;
    // 保存最终初始化结果的接收者。
    Context *on_finish;

    // 在宿主锁内登记跨越监听建立和布局读取的操作。
    C_ImmutableMetadata(JournalMetadata *_journal_metadata, Context *_on_finish)
      : journal_metadata(_journal_metadata), on_finish(_on_finish) {
      std::lock_guard locker{journal_metadata->m_lock};
      journal_metadata->m_async_op_tracker.start_op();
    }
    // 本阶段结束后移出关闭等待范围。
    ~C_ImmutableMetadata() override {
      journal_metadata->m_async_op_tracker.finish_op();
    }
    // 由宿主判断能否继续刷新客户端状态。
    void finish(int r) override {
      journal_metadata->handle_immutable_metadata(r, on_finish);
    }
  };

  // 每次刷新独立持有读回值，完成后再合并到共享缓存。
  struct C_Refresh : public Context {
    // 指向负责合并结果和分发通知的实例。
    JournalMetadata* journal_metadata;
    // 本次读到的保留集合下界。
    uint64_t minimum_set;
    // 本次读到的活动集合编号。
    uint64_t active_set;
    // 当前读取独占的客户端快照。
    RegisteredClients registered_clients;

    // 在元数据锁内登记本次异步读取。
    C_Refresh(JournalMetadata *_journal_metadata)
      : journal_metadata(_journal_metadata), minimum_set(0), active_set(0) {
      std::lock_guard locker{journal_metadata->m_lock};
      journal_metadata->m_async_op_tracker.start_op();
    }
    // 合并和回调结束后归还在途计数。
    ~C_Refresh() override {
      journal_metadata->m_async_op_tracker.finish_op();
    }
    // 在上下文销毁前交出本次读取的字段。
    void finish(int r) override {
      journal_metadata->handle_refresh_complete(this, r);
    }
  };

  // 独立操作日志头所在池的上下文。
  librados::IoCtx m_ioctx;
  // 从池上下文取得的进程环境。
  CephContext *m_cct = nullptr;
  // 所有控制操作共用的日志头对象名。
  std::string m_oid;
  // 当前实例对应的客户端键。
  std::string m_client_id;
  // 复制保存提交间隔和落后客户端限制。
  Settings m_settings;

  // 初始化读取的对象大小指数。
  uint8_t m_order = 0;
  // 每组对象数，初始化成功后才能用于取模。
  uint8_t m_splay_width = 0;
  // 日志数据池编号，默认沿用头对象所在池。
  int64_t m_pool_id = -1;
  // 从发起初始化到开始关闭期间为真。
  bool m_initialized = false;

  // 外部提供的异步完成队列。
  ContextWQ *m_work_queue;
  // 共享定时器负责延迟刷写和重建监听。
  SafeTimer *m_timer;
  // 保护定时事件的登记、取消和触发。
  ceph::mutex *m_timer_lock;

  // 保护位置表、缓存、等待队列和通知计数，调用监听者前释放。
  mutable ceph::mutex m_lock = ceph::make_mutex("JournalMetadata::m_lock");

  // 先递增再分配，首个本地提交编号为一。
  uint64_t m_commit_tid = 0;
  // 已交付但尚未并入连续进度的条目。
  CommitTids m_pending_commit_tids;

  // 通知期间禁止增删的外部监听者列表。
  Listeners m_listeners;

  // 生命周期随实例延续的监听回调对象。
  C_WatchCtx m_watch_ctx;
  // 零表示当前没有可供注销的监听句柄。
  uint64_t m_watch_handle = 0;

  // 裁剪后最早仍保留的对象集合编号。
  uint64_t m_minimum_set = 0;
  // 当前写入端使用的对象集合编号。
  uint64_t m_active_set = 0;
  // 最近一次成功应用的客户端集合。
  RegisteredClients m_registered_clients;
  // 从该集合提取的自身记录，供回放定位。
  Client m_client;

  // 每个标签独立维护下一条序号。
  AllocatedEntryTids m_allocated_entry_tids;

  // 锁外正在遍历监听者列表的通知批次数。
  size_t m_update_notifications = 0;
  // 最后一批通知退出时唤醒等待增删的线程。
  ceph::condition_variable m_update_cond;

  // 主动刷新后要跳过的监听通知次数，不按来源区分。
  size_t m_ignore_watch_notifies = 0;
  // 已发起但尚未完成通知阶段的刷新数。
  size_t m_refreshes_in_progress = 0;
  // 由最后结束的刷新统一完成的等待队列。
  Contexts m_refresh_ctxs;

  // 最近触发连续推进的确认编号，可能小于一并移除的最大编号。
  uint64_t m_commit_position_tid = 0;
  // 本地合并后的各条带位置，供下一次提交和继续累积。
  ObjectSetPosition m_commit_position;
  // 下一批位置的完成回调，被新进度取代时收到过期错误。
  Context *m_commit_position_ctx = nullptr;
  // 延迟写回事件句柄，空值表示没有排定事件。
  Context *m_commit_position_task_ctx = nullptr;

  // 已送出且尚未走完后续刷新通知的批次数。
  size_t m_flush_commits_in_progress = 0;
  // 等待所有在途批次归零的显式刷写回调。
  Contexts m_flush_commit_position_ctxs;

  // 关闭阶段用它等待已登记的异步请求及定时任务。
  AsyncOpTracker m_async_op_tracker;

  // 布局读取成功才进入首次刷新。
  void handle_immutable_metadata(int r, Context *on_init);

  // 发起独立读取，可不登记完成回调。
  void refresh(Context *on_finish);
  // 发布缓存并在锁外通知监听者和刷新等待者。
  void handle_refresh_complete(C_Refresh *refresh, int r);

  // 显式刷写前撤销原来的延迟事件。
  void cancel_commit_task();
  // 同一批待写进度只安排一个定时事件。
  void schedule_commit_task();
  // 取走本批回调并提交当前位置。
  void handle_commit_position_task();

  // 在定时器锁下安排一秒后的重连。
  void schedule_watch_reset();
  // 到期先检查关闭状态，再尝试恢复监听。
  void handle_watch_reset();
  // 先应答广播，再决定是否重读缓存。
  void handle_watch_notify(uint64_t notify_id, uint64_t cookie);
  // 注销旧句柄并按错误类型决定是否重试。
  void handle_watch_error(int err);
  // 接收广播的实际返回码供内部记录。
  void handle_notified(int r);

  // 按活动集合与客户端进度的距离串行标记落后客户端。
  void schedule_laggy_clients_disconnect(Context *on_finish);

  friend std::ostream &operator<<(std::ostream &os,
				  const JournalMetadata &journal_metadata);
};

std::ostream &operator<<(std::ostream &os,
			 const JournalMetadata::RegisteredClients &clients);

std::ostream &operator<<(std::ostream &os,
			 const JournalMetadata &journal_metadata);

} // namespace journal

#endif // CEPH_JOURNAL_JOURNAL_METADATA_H
