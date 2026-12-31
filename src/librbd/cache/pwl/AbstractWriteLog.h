// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PARENT_WRITE_LOG
#define CEPH_LIBRBD_CACHE_PARENT_WRITE_LOG

#include "common/Timer.h"
#include "common/RWLock.h"
#include "common/WorkQueue.h"
#include "common/AsyncOpTracker.h"
#include "librbd/cache/ImageWriteback.h"
#include "librbd/Utils.h"
#include "librbd/BlockGuard.h"
#include "librbd/cache/Types.h"
#include "librbd/cache/pwl/LogOperation.h"
#include "librbd/cache/pwl/ReadRequest.h"
#include "librbd/cache/pwl/Request.h"
#include "librbd/cache/pwl/LogMap.h"
#include "librbd/cache/pwl/Builder.h"
#include <functional>
#include <list>

class Context;

namespace librbd {

struct ImageCtx;

namespace plugin { template <typename> struct Api; }

namespace cache {
namespace pwl {

class GenericLogEntry;
class GenericWriteLogEntry;
class SyncPointLogEntry;
class WriteLogEntry;
struct WriteLogCacheEntry;

// 保存有数据缓冲的写条目，共享引用可跨异步阶段保留条目。
typedef std::list<std::shared_ptr<WriteLogEntry>> WriteLogEntries;
// 按日志顺序容纳写入、丢弃及同步点。
typedef std::list<std::shared_ptr<GenericLogEntry>> GenericLogEntries;
// 汇集改变镜像内容的条目，用于批量更新读映射。
typedef std::list<std::shared_ptr<GenericWriteLogEntry>> GenericWriteLogEntries;
// 后端按批次暂存待回收的各类条目。
typedef std::vector<std::shared_ptr<GenericLogEntry>> GenericLogEntriesVector;

// 一次查询返回与读范围相交的映射片段。
typedef LogMapEntries<GenericWriteLogEntry> WriteLogMapEntries;
// 按镜像范围查找当前可见的写或丢弃条目。
typedef LogMap<GenericWriteLogEntry> WriteLogMap;

/**** Write log entries end ****/

// 用范围冲突决定请求立即取得单元还是等待前一个持有者。
typedef librbd::BlockGuard<GuardedRequest> WriteLogGuard;

class DeferredContexts;
template <typename>
class ImageCacheState;

template<typename T>
class Builder;

template <typename T>
struct C_BlockIORequest;

template <typename T>
struct C_WriteRequest;

// 追加队列通过链表移交一批共享操作，避免复制数据。
using GenericLogOperations = std::list<GenericLogOperationSharedPtr>;


// 协调镜像范围保护、日志同步代和下层回写，存储格式交由后端实现。
template <typename ImageCtxT>
class AbstractWriteLog {
public:
  // 单段用镜像起始字节和字节长度表示。
  typedef io::Extent Extent;
  // 多段请求按输入顺序对应同一缓冲中的连续数据。
  typedef io::Extents Extents;
  // 请求模板以通用日志接口为宿主。
  using This = AbstractWriteLog<ImageCtxT>;
  // 由具体后端提供并管理，用于创建匹配该后端的请求和条目。
  Builder<This> *m_builder;

  // 接管缓存状态，借用镜像、回写和插件接口。
  AbstractWriteLog(ImageCtxT &image_ctx,
                   librbd::cache::pwl::ImageCacheState<ImageCtxT>* cache_state,
                   Builder<This> *builder,
                   cache::ImageWritebackInterface& image_writeback,
		   plugin::Api<ImageCtxT>& plugin_api);
  // 销毁前调用方应已排空工作，析构只检查队列并释放资源。
  virtual ~AbstractWriteLog();
  // 禁止复制带有在途回调和独占状态指针的日志。
  AbstractWriteLog(const AbstractWriteLog&) = delete;
  // 禁止赋值替换异步请求仍在引用的实例。
  AbstractWriteLog &operator=(const AbstractWriteLog&) = delete;

  /// IO methods
  // 按输入次序合并日志命中与下层缺口，结果写入调用方缓冲。
  void read(
      Extents&& image_extents, ceph::bufferlist *bl,
      int fadvise_flags, Context *on_finish);
  // 接管区间和数据，按当前持久化策略通知写请求。
  void write(
      Extents&& image_extents, ceph::bufferlist&& bl,
      int fadvise_flags,
      Context *on_finish);
  // 记录单个字节区间的丢弃，命中此范围的读返回零。
  void discard(
      uint64_t offset, uint64_t length,
      uint32_t discard_granularity_bytes,
      Context *on_finish);
  // 按来源选择等待本地同步点或继续排空下层。
  void flush(
      io::FlushSource flush_source, Context *on_finish);
  // 用一份模式数据覆盖指定的完整逻辑范围。
  void writesame(
      uint64_t offset, uint64_t length,
      ceph::bufferlist&& bl,
      int fadvise_flags, Context *on_finish);
  // 在同一范围保护下比较再写，失败位置相对比较缓冲起点。
  void compare_and_write(
      Extents&& image_extents,
      ceph::bufferlist&& cmp_bl, ceph::bufferlist&& bl,
      uint64_t *mismatch_offset,int fadvise_flags,
      Context *on_finish);

  /// internal state methods
  // 打开或恢复本地池，首次发布状态后通知调用方。
  void init(Context *on_finish);
  // 排空写入与后台任务，更新池状态后交回关闭结果。
  void shut_down(Context *on_finish);
  // 先处理脏条目再回收缓存条目。
  void invalidate(Context *on_finish);
  // 无来源参数的刷新走内部排空流程。
  void flush(Context *on_finish);

  // 普通写和比较写共用的请求基类。
  using C_WriteRequestT = pwl::C_WriteRequest<This>;
  // 可参与范围保护及资源排队的请求接口。
  using C_BlockIORequestT = pwl::C_BlockIORequest<This>;
  // 持有待追加同步点和完成回调的刷新请求。
  using C_FlushRequestT = pwl::C_FlushRequest<This>;
  // 区间丢弃请求仅描述受影响范围及粒度。
  using C_DiscardRequestT = pwl::C_DiscardRequest<This>;
  // 重复写请求区分模式长度与目标长度。
  using C_WriteSameRequestT = pwl::C_WriteSameRequest<This>;

  // 供请求构造日志操作时访问镜像所属的 Ceph 上下文。
  CephContext * get_context();
  // 释放前台占用范围，重新判定冲突者和屏障后的请求。
  void release_guarded_request(BlockGuardCell *cell);
  // 从延迟队首重试分配，遇到首个失败便停止。
  void dispatch_deferred_writes(void);
  // 后端核算请求资源，返回假时请求仍需等待。
  virtual bool alloc_resources(C_BlockIORequestT *req) = 0;
  // 由后端按提前刷新提示准备一组操作，再安排追加。
  virtual void setup_schedule_append(
      pwl::GenericLogOperationsVector &ops, bool do_early_flush,
      C_BlockIORequestT *req) = 0;
  // 按原顺序向后端提交一批操作，可附带待释放范围的请求。
  void schedule_append(pwl::GenericLogOperationsVector &ops, C_BlockIORequestT *req = nullptr);
  // 单条操作也走同一追加队列，同步点可不携带请求。
  void schedule_append(pwl::GenericLogOperationSharedPtr op, C_BlockIORequestT *req = nullptr);
  // 切换同步代并为上一代安排追加，空请求由内部补建。
  void flush_new_sync_point(C_FlushRequestT *flush_req,
                            pwl::DeferredContexts &later);

  // 返回共享同步点，调用方在日志锁内选择写入所属代。
  std::shared_ptr<pwl::SyncPoint> get_current_sync_point() {
    return m_current_sync_point;
  }
  // 为真时允许将持久化等待推迟到刷新边界。
  bool get_persist_on_flush() {
    return m_persist_on_flush;
  }
  // 逐写持久化路径在给操作编号前推进序号。
  void inc_last_op_sequence_num() {
    m_perfcounter->inc(l_librbd_pwl_log_ops, 1);
    ++m_last_op_sequence_num;
  }
  // 返回最近分配的序号，供初始化条目及记录代末边界。
  uint64_t get_last_op_sequence_num() {
    return m_last_op_sequence_num;
  }
  // 获取新操作要写入条目头的同步代号。
  uint64_t get_current_sync_gen() {
    return m_current_sync_gen;
  }
  // 把一组新条目发布到读映射，重叠区间由新条目覆盖。
  void add_into_log_map(pwl::GenericWriteLogEntries &log_entries,
                        C_BlockIORequestT *req);
  // 由后端决定如何把结果交回调用方，去重由请求负责。
  virtual void complete_user_request(Context *&user_req, int r) = 0;

private:
 // 普通写请求指针列表，列表本身不管理请求寿命。
 typedef std::list<pwl::C_WriteRequest<This> *> C_WriteRequests;
 // 资源等待队列还需要容纳丢弃和刷新请求。
 typedef std::list<pwl::C_BlockIORequest<This> *> C_BlockIORequests;

 // 池就绪后置位，刷新入口据此处理未启动的实例。
 std::atomic<bool> m_initialized = {false};

  // 尚未成功回写的逻辑字节总量，出队后仍计入。
  uint64_t m_bytes_dirty = 0;     /* Total bytes yet to flush to RBD */
  // 首次容量检查拒绝请求时记录的最近失败时刻。
  utime_t m_last_alloc_fail;      /* Entry or buffer allocation fail seen */

  // 前台写类请求和全卷屏障共享的范围表。
  pwl::WriteLogGuard m_write_log_guard;

  /* Starts at 0 for a new write log. Incremented on every flush. */
  // 当前接收写入的同步代，恢复时从已有代号继续。
  uint64_t m_current_sync_gen = 0;
  /* Starts at 0 on each sync gen increase. Incremented before applied
     to an operation */
  // 逐写路径递增的序号，本类换代时未显式清零。
  uint64_t m_last_op_sequence_num = 0;

  // 允许首次普通刷新将逐写持久化切换为按刷新持久化。
  bool m_persist_on_write_until_flush = true;

  // 下层回写另用一张范围表，避免同一区间并发覆盖。
  pwl::WriteLogGuard m_flush_guard;
  // 串行化回写单元的释放和等待者重新占用。
  mutable ceph::mutex m_flush_guard_lock;

 /* Debug counters for the places m_async_op_tracker is used */
  std::atomic<int> m_async_complete_ops = {0};
  std::atomic<int> m_async_null_flush_finish = {0};
  std::atomic<int> m_async_process_work = {0};

  /* Hold m_deferred_dispatch_lock while consuming from m_deferred_ios. */
  // 保证一次队首分配循环只有一个消费者，入队仍由主锁保护。
  mutable ceph::mutex m_deferred_dispatch_lock;

  /* Used in release/detain to make BlockGuard preserve submission order */
  // 将前台释放、重试和新到请求的占用操作串行化。
  mutable ceph::mutex m_blockguard_lock;

  /* Use m_blockguard_lock for the following 3 things */
  // 一旦遇到屏障便拦住后续请求，即使屏障本身还在等范围。
  bool m_barrier_in_progress = false;
  // 当前屏障取得的单元，等待冲突消失时可为空。
  BlockGuardCell *m_barrier_cell = nullptr;

  // 关闭清理阶段置假，阻止继续排入后台任务。
  bool m_wake_up_enabled = true;

  // 等待脏队列和在途回写排空后重新检查的回调。
  Contexts m_flush_complete_contexts;

  // 当前开放的同步点，切换时通过前驱链接保留旧代。
  std::shared_ptr<pwl::SyncPoint> m_current_sync_point = nullptr;
  // 初值要求逐写等待，切换后 SSD 可在操作入队时应答。
  bool m_persist_on_flush = false; //If false, persist each write before completion

  // 已从脏队列取出但尚未完成回写收尾的操作数。
  int m_flush_ops_in_flight = 0;
  // 在途操作影响的镜像字节数，重复写按完整区间计。
  int m_flush_bytes_in_flight = 0;
  // 本轮在途回写见过的最低代号，清空后由下一批重设。
  uint64_t m_lowest_flushing_sync_gen = 0;

  /* Writes that have left the block guard, but are waiting for resources */
  // 已取得范围但未获资源的请求，按队首顺序重试。
  C_BlockIORequests m_deferred_ios;

  // 借用镜像提供的定时器周期性发布缓存状态。
  SafeTimer *m_timer = nullptr; /* Used with m_timer_lock */
  // 与定时器共用的锁，串行化重挂事件和关闭取消。
  mutable ceph::mutex *m_timer_lock = nullptr; /* Used with and by m_timer */
  // 当前定时事件的回调地址，取消后清空。
  Context *m_timer_ctx = nullptr;

  // 为本实例的追加、回写调度和等待者恢复提供线程。
  ThreadPool m_thread_pool;

  // 区间丢弃入口保存的字节粒度，恢复旧条目也会读取此字段。
  uint32_t m_discard_granularity_bytes;

  // 调用者持范围锁，返回空表示已挂入冲突等待队列。
  BlockGuardCell* detain_guarded_request_helper(pwl::GuardedRequest &req);
  // 先检查屏障再尝试占用范围，维护当前屏障身份。
  BlockGuardCell* detain_guarded_request_barrier_helper(
      pwl::GuardedRequest &req);
  // 空请求表示保护全卷，成功后在范围锁外执行回调。
  void detain_guarded_request(C_BlockIORequestT *request,
                              pwl::GuardedRequestFunctionContext *guarded_ctx,
                              bool is_barrier);
  void perf_start(const std::string name);
  void perf_stop();
  void log_perf();
  void periodic_stats();
  void arm_periodic_stats();

  // 在主锁内核对文件与元数据，启动后端和线程池。
  void pwl_init(Context *on_finish, pwl::DeferredContexts &later);
  // 关闭前检查排队、在途及脏字节账目均已清空。
  void check_image_cache_state_clean();

  // 等待回写排空，关闭阶段仅等待已经发出的操作。
  void flush_dirty_entries(Context *on_finish);
  // 在主锁内检查代际顺序、条目就绪条件与并发额度。
  bool can_flush_entry(const std::shared_ptr<pwl::GenericLogEntry> log_entry);
  // 只有连续完成的同步代才能推进已回写边界。
  void handle_flushed_sync_point(
      std::shared_ptr<pwl::SyncPointLogEntry> log_entry);
  // 单个写回成功后累加所属代的已回写数。
  void sync_point_writer_flushed(
      std::shared_ptr<pwl::SyncPointLogEntry> log_entry);

  // 恢复期建立首个同步点或封闭补建的上一代。
  void init_flush_new_sync_point(pwl::DeferredContexts &later);
  // 分配下一代并把旧代的汇总激活延至解锁后。
  void new_sync_point(pwl::DeferredContexts &later);
  // 创建使用全卷范围且没有数据负载的刷新请求。
  pwl::C_FlushRequest<AbstractWriteLog<ImageCtxT>>* make_flush_req(
      Context *on_finish);
  // 有新写才换代，空代可复用前一次刷新的等待链。
  void flush_new_sync_point_if_needed(C_FlushRequestT *flush_req,
                                      pwl::DeferredContexts &later);

  // 资源足够时派发，否则登记到延迟队列。
  void alloc_and_dispatch_io_req(C_BlockIORequestT *write_req);
  // 声明批量完成调度接口，实际收尾逻辑见 complete_op_log_entries。
  void schedule_complete_op_log_entries(pwl::GenericLogOperations &&ops,
                                        const int r);
  // 在全卷屏障内等待同步点和脏写，按参数决定是否回收条目。
  void internal_flush(bool invalidate, Context *on_finish);

protected:
  // 日志拥有的镜像缓存描述，跨初始化、运行和关闭使用。
  librbd::cache::pwl::ImageCacheState<ImageCtxT>* m_cache_state = nullptr;

  // 关闭进入等待阶段后阻止后台再选取脏条目。
  std::atomic<bool> m_shutting_down = {false};
  // 排空后进入失效阶段，促使后端集中回收条目。
  std::atomic<bool> m_invalidating = {false};

  // 借用镜像配置、锁及操作队列，须覆盖日志生命周期。
  ImageCtxT &m_image_ctx;

  // 本地日志池文件的完整路径。
  std::string m_log_pool_name;
  // 经过最小值限制及对齐的池容量，单位为字节。
  uint64_t m_log_pool_size;

  // 计入分配上限的已占空间，SSD 恢复时由环形位置重算。
  std::atomic<uint64_t> m_bytes_allocated = {0}; /* Total bytes allocated in write buffers */
  // 已缓存的有效载荷字节数，与逻辑脏范围分别计量。
  uint64_t m_bytes_cached = 0;    /* Total bytes used in write buffers */
  // 扣除保留区域后可分配的最大字节数。
  uint64_t m_bytes_allocated_cap = 0;

  // 记录回收以来的空间不足，促使后台提前回收。
  std::atomic<bool> m_alloc_failed_since_retire = {false};

  // 从写回缓存层之后继续镜像读写，避免再次进入 PWL。
  cache::ImageWritebackInterface& m_image_writeback;
  // 获取镜像共享设施并操作缓存元数据的插件接口。
  plugin::Api<ImageCtxT>& m_plugin_api;

  /*
   * When m_first_free_entry == m_first_valid_entry, the log is
   * empty. There is always at least one free entry, which can't be
   * used.
   */
  // SSD 环形日志下一次追加的起始字节位置。
  uint64_t m_first_free_entry = 0;  /* Entries from here to m_first_valid_entry-1 are free */
  // SSD 环形日志最老有效控制块的字节位置。
  uint64_t m_first_valid_entry = 0; /* Entries from here to m_first_free_entry-1 are valid */

  /* All writes bearing this and all prior sync gen numbers are flushed */
  // 已连续回写完成的最高代，重开时由池根记录恢复。
  uint64_t m_flushed_sync_gen = 0;

  // 关闭阶段等待已登记的读、追加及后台工作完成。
  AsyncOpTracker m_async_op_tracker;
  /* Debug counters for the places m_async_op_tracker is used */
  std::atomic<int> m_async_flush_ops = {0};
  std::atomic<int> m_async_append_ops = {0};

  /* Acquire locks in order declared here */

  // 串行化从日志头选择和回收旧条目的事务。
  mutable ceph::mutex m_log_retire_lock;
  /* Hold a read lock on m_entry_reader_lock to add readers to log entry
   * bufs. Hold a write lock to prevent readers from being added (e.g. when
   * removing log entries from the map). No lock required to remove readers. */
  // 读侧持共享锁建立引用，回收和关闭持独占锁阻止新增引用。
  mutable RWLock m_entry_reader_lock;
  /* Hold m_log_append_lock while appending or retiring log entries. */
  // 协调后端追加与回收对环形位置的修改。
  mutable ceph::mutex m_log_append_lock;
  /* Used for most synchronization */
  // 保护同步代、延迟队列、脏队列及容量账目，按上列顺序最后获取。
  mutable ceph::mutex m_lock;

  /* Use m_blockguard_lock for the following 3 things */
  // 被当前屏障挡住的请求，按到达顺序重新申请范围。
  pwl::WriteLogGuard::BlockOperations m_awaiting_barrier;

  // 后台任务运行期间仍可置位，要求再次检查待办工作。
  bool m_wake_up_requested = false;
  // 已有任务排队或执行，阻止重复调度同一轮工作。
  bool m_wake_up_scheduled = false;
  // 标识当前已有追加者取得批次。
  bool m_appending = false;
  // 选出唯一延迟派发者，避免多线程同时尝试队首分配。
  bool m_dispatching_deferred_ops = false;

  // 待在本地日志刷新数据的操作，关闭时应为空。
  pwl::GenericLogOperations m_ops_to_flush; /* Write ops needing flush in local log */
  // 已排队等待追加的操作，后端按队首取批。
  pwl::GenericLogOperations m_ops_to_append; /* Write ops needing event append in local log */

  // 镜像范围到最新可见日志片段的映射，供读请求查找。
  pwl::WriteLogMap m_blocks_to_log_entries;

  /* New entries are at the back. Oldest at the front */
  // 按追加顺序保留尚未回收的所有条目，包括同步点。
  pwl::GenericLogEntries m_log_entries;
  // 等待选入回写批次的写类条目，失败者放回队首。
  pwl::GenericLogEntries m_dirty_log_entries;

  // 保存本镜像计数器供请求计时与状态采样使用。
  PerfCounters *m_perfcounter = nullptr;

  // 绑定本实例线程池，承接解锁后的异步处理。
  ContextWQ m_work_queue;

  // 主锁内合并唤醒请求，交由后端执行后台工作。
  void wake_up();

  // 第一遍恢复按磁盘类型创建条目并记录缺少同步点的代。
  void update_entries(
      std::shared_ptr<pwl::GenericLogEntry> *log_entry,
      pwl::WriteLogCacheEntry *cache_entry,
      std::map<uint64_t, bool> &missing_sync_points,
      std::map<uint64_t,
      std::shared_ptr<pwl::SyncPointLogEntry>> &sync_point_entries,
      uint64_t entry_index);
  // 第二遍按代关联写入、重建读映射和待回写队列。
  void update_sync_points(
      std::map<uint64_t, bool> &missing_sync_points,
      std::map<uint64_t,
      std::shared_ptr<pwl::SyncPointLogEntry>> &sync_point_entries,
      pwl::DeferredContexts &later);
  // 按后端布局恢复条目的空间用量。
  virtual void inc_allocated_cached_bytes(
      std::shared_ptr<pwl::GenericLogEntry> log_entry) = 0;
  // 构造单条回写的范围释放、下层刷新和最终记账回调。
  Context *construct_flush_entry(
      const std::shared_ptr<pwl::GenericLogEntry> log_entry, bool invalidating);
  // 按镜像范围串行化重叠回写，获准后交镜像队列执行。
  void detain_flush_guard_request(std::shared_ptr<GenericLogEntry> log_entry,
                                  GuardedRequestFunctionContext *guarded_ctx);
  // 从脏队首取出可并发回写的一批，排空时通知等待者。
  void process_writeback_dirty_entries();
  // 在主锁内按具体条目类型检查是否允许回收。
  bool can_retire_entry(const std::shared_ptr<pwl::GenericLogEntry> log_entry);

  // 在追加回调中发布脏条目并逐个完成操作。
  void complete_op_log_entries(pwl::GenericLogOperations &&ops, const int r);

  // 复查容量后分别登记有效数据、脏范围和实际分配字节。
  bool check_allocation(
      C_BlockIORequestT *req, uint64_t bytes_cached, uint64_t bytes_dirtied,
      uint64_t bytes_allocated);
  // 追加者按批取走队首，输出是否需要再检查队列。
  void append_scheduled(
      pwl::GenericLogOperations &ops, bool &ops_remain, bool &appending);

  // 后端负责协调回收、延迟派发和脏数据回写。
  virtual void process_work() = 0;
  // 将已排队操作提交本地存储。
  virtual void append_scheduled_ops(void) = 0;
  // 后端安排入队和请求范围释放的先后关系。
  virtual void schedule_append_ops(pwl::GenericLogOperations &ops, C_BlockIORequestT *req) = 0;
  // 关闭本地池并按后端条件移除文件。
  virtual void remove_pool_file() = 0;
  // 创建或恢复日志池，返回假时由后端报告失败。
  virtual bool initialize_pool(Context *on_finish,
                               pwl::DeferredContexts &later) = 0;
  // 保存命中片段及条目内偏移，收集仍需后端读取的缓冲。
  virtual void collect_read_extents(
      uint64_t read_buffer_offset, LogMapEntry<GenericWriteLogEntry> map_entry,
      std::vector<std::shared_ptr<GenericWriteLogEntry>> &log_entries_to_read,
      std::vector<bufferlist*> &bls_to_read, uint64_t entry_hit_length,
      Extent hit_extent, pwl::C_ReadRequest *read_ctx) = 0;
  // 补齐本地命中数据后触发缺口读取或直接汇总。
  virtual void complete_read(
      std::vector<std::shared_ptr<GenericWriteLogEntry>> &log_entries_to_read,
      std::vector<bufferlist*> &bls_to_read, Context *ctx) = 0;
  // 后端可在追加完成后释放内存中的数据副本。
  virtual void release_ram(
      const std::shared_ptr<pwl::GenericLogEntry> log_entry) {}
  // 后端可为批量操作预分配日志条目。
  virtual void alloc_op_log_entries(pwl::GenericLogOperations &ops) {}
  // 返回本轮是否回收到条目，默认实现不推进回收。
  virtual bool retire_entries(const unsigned long int frees_per_tx) {
    return false;
  }
  // 根据批内是否含数据写决定是否需先读日志，允许延后至解锁再执行。
  virtual void construct_flush_entries(pwl::GenericLogEntries entries_to_flush,
					DeferredContexts &post_unlock,
					bool has_write_entry) = 0;
  // 持主锁将空间和命中计数复制到缓存状态。
  void update_image_cache_state(void);
  // 提交快照时释放传入的锁，完成结果由内部回调处理。
  void write_image_cache_state(std::unique_lock<ceph::mutex>& locker);
  // 后台状态更新失败只记录错误，不改变用户请求结果。
  void handle_write_image_cache_state(int r);
};

} // namespace pwl
} // namespace cache
} // namespace librbd

extern template class librbd::cache::pwl::AbstractWriteLog<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_PARENT_WRITE_LOG
