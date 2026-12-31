// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_PWL_REQUEST_H
#define CEPH_LIBRBD_CACHE_PWL_REQUEST_H

#include "common/perf_counters.h"
#include "include/Context.h"
#include "librbd/cache/pwl/Types.h"
#include "librbd/cache/pwl/LogOperation.h"

namespace librbd {
class BlockGuardCell;

namespace cache {
namespace pwl {

class GuardedRequestFunctionContext;

// 跟踪本次请求能否进入派发，实际空间账目由缓存维护。
struct WriteRequestResources {
  // 后端资源检查成功后置位，普通写收尾时撤销该标记。
  bool allocated = false;
};

/**
 * A request that can be deferred in a BlockGuard to sequence
 * overlapping operations.
 * This is the custodian of the BlockGuard cell for this IO, and the
 * state information about the progress of this IO. This object lives
 * until the IO is persisted in the log.  User request
 * may be completed from here before the IO persists.
 */
// 区分用户应答、内部收尾与区间释放，三者允许在不同阶段发生。
template <typename T>
class C_BlockIORequest : public Context {
public:
  // 借用处理本次请求的写日志实例。
  T &pwl;
  // 接管镜像分段列表，顺序同时决定输入载荷的切片顺序。
  io::Extents image_extents;
  // 保存待写数据或重复模式，丢弃与刷新无需载荷。
  bufferlist bl;
  // 保留上层访问提示，比较写的读阶段沿用这些标志。
  int fadvise_flags;
  // 由后端安排完成的上层回调，与本请求自身的完成分开。
  Context *user_req; /* User write request */
  // 同时提供传输总量与区间保护使用的连续边界。
  ExtentsSummary<io::Extents> image_extents_summary;
  // 标记曾与在先请求重叠，派发时据此判断能否提前刷新。
  bool detained = false;                /* Detained in blockguard (overlapped with a prior IO) */
  // 记录开始尝试资源分配的时刻。
  utime_t allocated_time;               /* When allocation began */

  // 移入分段和载荷后再按本对象持有的分段计算摘要。
  C_BlockIORequest(T &pwl, const utime_t arrived, io::Extents &&extents,
                   bufferlist&& bl, const int fadvise_flags, Context *user_req);
  // 销毁前检查取得过的区间是否均已交还。
  ~C_BlockIORequest() override;
  C_BlockIORequest(const C_BlockIORequest&) = delete;
  C_BlockIORequest &operator=(const C_BlockIORequest&) = delete;

  // 只允许接管一次有效的区间凭据。
  void set_cell(BlockGuardCell *cell);
  // 返回记录的凭据，释放状态由独立标志维护。
  BlockGuardCell *get_cell(void);
  // 首次释放才唤醒等待冲突范围的其他请求。
  void release_cell();

  // 首个应答结果生效，后续内部完成不能覆盖它。
  void complete_user_request(int r);
  // 接收内部完成结果并执行一次具体请求的清理。
  void finish(int r);
  // 由基类用零调用，用户错误已在此前交付。
  virtual void finish_req(int r) = 0;

  // 返回假时由写日志将请求留在资源等待队列。
  virtual bool alloc_resources() = 0;

  // 首次因资源或队列顺序推迟时触发类型专属处理。
  void deferred();

  // 子类可记录首次延迟，实际入队由写日志负责。
  virtual void deferred_handler() = 0;

  // 资源就绪后由具体请求构造并提交日志操作。
  virtual void dispatch()  = 0;

  virtual const char *get_name() const {
    return "C_BlockIORequest";
  }

  // 返回镜像分段数，不能当作传输字节数。
  uint64_t get_image_extents_size() {
    return image_extents.size();
  }

  // 由后端将空间检查结果反馈给派发路径。
  void set_allocated(bool allocated) {
    m_resources.allocated = allocated;
  }

  // 分别报告缓存载荷、脏范围、分配字节和记录条数。
  virtual void setup_buffer_resources(
      uint64_t *bytes_cached, uint64_t *bytes_dirtied, uint64_t *bytes_allocated,
      uint64_t *number_log_entries) = 0;

protected:
  // 整笔请求到达缓存的时刻，包括排队之前的时间。
  utime_t m_arrived_time;
  // 获得资源并开始派发的时刻。
  utime_t m_dispatched_time;              /* When dispatch began */
  // 首次安排用户通知的时间，可能早于持久化完成。
  utime_t m_user_req_completed_time;
  // 曾进入资源等待路径即保持置位，与区间冲突分开记录。
  std::atomic<bool> m_deferred = {false}; /* Deferred because this or a prior IO had to wait for write resources */
  // 保存本请求的资源检查状态。
  WriteRequestResources m_resources;

private:
  // 在提前应答和最终完成之间选出唯一的用户通知者。
  std::atomic<bool> m_user_req_completed = {false};
  // 检测内部收尾被错误地执行多次。
  std::atomic<bool> m_finish_called = {false};
  // 允许入队和最终完成都尝试归还同一凭据。
  std::atomic<bool> m_cell_released = {false};
  // 空值表示未接管区间，归还后仅凭释放标志判断状态。
  BlockGuardCell* m_cell = nullptr;

  template <typename U>
  friend std::ostream &operator<<(std::ostream &os,
                                  const C_BlockIORequest<U> &req);
};

/**
 * This is the custodian of the BlockGuard cell for this write. Block
 * guard is not released until the write persists everywhere (this is
 * how we guarantee that the log will never see
 * overlapping writes).
 */
// 管理一笔数据写的全部分段，比较写仅在匹配后进入相同的追加路径。
template <typename T>
class C_WriteRequest : public C_BlockIORequest<T> {
public:
  using C_BlockIORequest<T>::pwl;
  // 比较通过后才分配写资源，失败时收尾需跳过普通写清理。
  bool compare_succeeded = false;
  // 比较写调用者提供的输出位置，记录输入中首个不匹配的字节下标。
  uint64_t *mismatch_offset;
  // 调用者要求匹配的旧内容。
  bufferlist cmp_bl;
  // 通过缓存读路径得到的实际内容，包含尚未回写的命中数据。
  bufferlist read_bl;
  // 区分需要先读后比的请求和普通写。
  bool is_comp_and_write = false;
  // 请求独占操作组，队列可另外持有其中的每段操作。
  std::unique_ptr<WriteLogOperationSet> op_set = nullptr;

  // 普通写接管新数据和分段，并借用缓存锁选择同步代。
  C_WriteRequest(T &pwl, const utime_t arrived, io::Extents &&image_extents,
                 bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
                 PerfCounters *perfcounter, Context *user_req);

  // 比较写额外接管预期内容和差异位置的输出指针。
  C_WriteRequest(T &pwl, const utime_t arrived, io::Extents &&image_extents,
                 bufferlist&& cmp_bl, bufferlist&& bl, uint64_t *mismatch_offset,
                 int fadvise_flags, ceph::mutex &lock, PerfCounters *perfcounter,
                 Context *user_req);

  ~C_WriteRequest() override;

  // 接收保护凭据，分别记下范围冲突和屏障排队经历。
  void blockguard_acquired(GuardedRequestFunctionContext &guard_ctx);

  /* Common finish to plain write and compare-and-write (if it writes) */
  // 根据比较结果决定是否需要执行已分配写的清理。
  void finish_req(int r) override;

  /* Compare and write will override this */
  // 完成时允许重复写单独记录请求耗时。
  virtual void update_req_stats(utime_t &now);

  // 记录分配起点后尝试预留本次写所需空间。
  bool alloc_resources() override;

  // 普通写只保留基类的延迟标志。
  void deferred_handler() override { }

  // 建立可读映射后决定立即追加还是等待前代。
  void dispatch() override;


  // 为一个镜像范围创建后端条目和操作，模式写可替换创建方式。
  virtual std::shared_ptr<WriteLogOperation> create_operation(uint64_t offset,
                                                              uint64_t len);

  // 分配代号、切分输入并激活汇合对象，换代工作延至锁外执行。
  virtual void setup_log_operations(DeferredContexts &on_exit);

  // 返回真表示前代回调已接管后续调度。
  bool append_write_request(std::shared_ptr<SyncPoint> sync_point);

  // 将整组操作一次性交给后端安排追加。
  virtual void schedule_append();

  const char *get_name() const override {
    return "C_WriteRequest";
  }

protected:
  using C_BlockIORequest<T>::m_resources;
  // 借用缓存统计对象，供各分段共享。
  PerfCounters *m_perfcounter = nullptr;

private:
  // 向后端提示是否适合提前刷新，固态盘实现仍统一排队。
  bool m_do_early_flush = false;
  // 断言立即调度和延迟回调不会重复提交同一组。
  std::atomic<int> m_appended = {0};
  // 曾排在屏障之后的写不走提前刷新分支。
  bool m_queued = false;
  // 借用缓存锁，保护换代、序号分配和前代等待队列。
  ceph::mutex &m_lock;
  template <typename U>
  friend std::ostream &operator<<(std::ostream &os,
                                  const C_WriteRequest<U> &req);
};

/**
 * This is the custodian of the BlockGuard cell for this
 * aio_flush. Block guard is released as soon as the new
 * sync point (if required) is created. Subsequent IOs can
 * proceed while this flush waits for prior IOs to complete
 * and any required sync points to be persisted.
 */
// 刷新请求等待被封闭的同步点完成，屏障凭据由外部路径提前交还。
template <typename T>
class C_FlushRequest : public C_BlockIORequest<T> {
public:
  using C_BlockIORequest<T>::pwl;
  // 内部换代请求可越过普通资源等待队列尝试分配。
  bool internal = false;
  // 需要写入日志的旧代，换代后新写已归入下一代。
  std::shared_ptr<SyncPoint> to_append;

  // 保存刷新范围与通知对象，等待同步点满足追加条件。
  C_FlushRequest(T &pwl, const utime_t arrived,
                 io::Extents &&image_extents,
                 bufferlist&& bl, const int fadvise_flags,
                 ceph::mutex &lock, PerfCounters *perfcounter,
                 Context *user_req);

  ~C_FlushRequest() override {}

  // 为同步点记录申请日志空间。
  bool alloc_resources() override;

  // 追加指定同步点，结果通过该点的等待队列返回。
  void dispatch() override;

  const char *get_name() const override {
    return "C_FlushRequest";
  }

  // 刷新只增加一个元数据条目，不增加写入载荷。
  void setup_buffer_resources(
      uint64_t *bytes_cached, uint64_t *bytes_dirtied,
      uint64_t *bytes_allocated, uint64_t *number_log_entries) override;
private:
  // 持有对应的同步点操作直到请求结束。
  std::shared_ptr<SyncPointLogOperation> op;
  // 同步点操作借此锁与新写登记依赖的路径协调。
  ceph::mutex &m_lock;
  // 记录刷新等待次数和请求总时延。
  PerfCounters *m_perfcounter = nullptr;

  // 屏障已经释放，这里只检查凭据并结束计时。
  void finish_req(int r) override;
  // 每笔刷新首次推迟时计数一次。
  void deferred_handler() override {
    m_perfcounter->inc(l_librbd_pwl_aio_flush_def, 1);
  }

  template <typename U>
  friend std::ostream &operator<<(std::ostream &os,
                                  const C_FlushRequest<U> &req);
};

/**
 * This is the custodian of the BlockGuard cell for this discard. As in the
 * case of write, the block guard is not released until the discard persists
 * everywhere.
 */
// 每笔丢弃处理上层拆出的一段范围，无需分配数据缓冲。
template <typename T>
class C_DiscardRequest : public C_BlockIORequest<T> {
public:
  using C_BlockIORequest<T>::pwl;
  // 持有单个丢弃操作，何时通知请求由后端初始化时决定。
  std::shared_ptr<DiscardLogOperation> op;

  // 保存目标区间及下层回写需要的粒度。
  C_DiscardRequest(T &pwl, const utime_t arrived, io::Extents &&image_extents,
                   uint32_t discard_granularity_bytes, ceph::mutex &lock,
                   PerfCounters *perfcounter, Context *user_req);

  ~C_DiscardRequest() override;
  // 请求结束时归还丢弃范围，放行重叠操作。
  void finish_req(int r) override;

  // 尝试为丢弃元数据预留空间。
  bool alloc_resources() override;

  // 延迟标志由基类维护，丢弃无需额外动作。
  void deferred_handler() override { }

  // 绑定当前代和完成通知，并发布读时补零的映射。
  void setup_log_operations();

  // 资源可用后提交单个丢弃操作。
  void dispatch() override;

  // 接收区间凭据并记录之前是否与其他操作冲突。
  void blockguard_acquired(GuardedRequestFunctionContext &guard_ctx);

  const char *get_name() const override {
    return "C_DiscardRequest";
  }
  // 报告一个条目及其脏范围，载荷和数据分配量保持不变。
  void setup_buffer_resources(
      uint64_t *bytes_cached, uint64_t *bytes_dirtied, uint64_t *bytes_allocated,
      uint64_t *number_log_entries) override;
private:
  // 保留下层丢弃粒度，单位为字节。
  uint32_t m_discard_granularity_bytes;
  // 在缓存锁内选择同步代并登记追加依赖。
  ceph::mutex &m_lock;
  // 借用缓存计数器统计日志操作。
  PerfCounters *m_perfcounter = nullptr;
  template <typename U>
  friend std::ostream &operator<<(std::ostream &os,
                                  const C_DiscardRequest<U> &req);
};

/**
 * This is the custodian of the BlockGuard cell for this write same.
 *
 * A writesame allocates and persists a data buffer like a write, but the
 * data buffer is usually much shorter than the write same.
 */
// 重复写复用分段写流程，区分单次模式和展开后的逻辑长度。
template <typename T>
class C_WriteSameRequest : public C_WriteRequest<T> {
public:
  using C_BlockIORequest<T>::pwl;
  // 接管单个模式缓冲，镜像范围指定重复覆盖的总长度。
  C_WriteSameRequest(T &pwl, const utime_t arrived, io::Extents &&image_extents,
                     bufferlist&& bl, const int fadvise_flags, ceph::mutex &lock,
                     PerfCounters *perfcounter, Context *user_req);

  ~C_WriteSameRequest() override;

  // 单独记录重复写延迟。
  void update_req_stats(utime_t &now) override;

  // 只接受一个镜像范围，同时传递模式和覆盖长度。
  std::shared_ptr<WriteLogOperation> create_operation(uint64_t offset, uint64_t len) override;

  const char *get_name() const override {
    return "C_WriteSameRequest";
  }

  template<typename U>
  friend std::ostream &operator<<(std::ostream &os,
                                  const C_WriteSameRequest<U> &req);
};

// 伴随请求跨越屏障队列和区间冲突队列的状态。
struct BlockGuardReqState {
  // 标明本请求要阻止后续请求越过它。
  bool barrier = false; /* This is a barrier request */
  // 已成为当前屏障，即使还需等待重叠范围释放。
  bool current_barrier = false; /* This is the currently active barrier */
  // 记录是否因范围冲突而被暂扣。
  bool detained = false;
  // 记录是否曾在其他屏障之后等待。
  bool queued = false; /* Queued for barrier */
  friend std::ostream &operator<<(std::ostream &os,
                                  const BlockGuardReqState &r) {
    os << "barrier=" << r.barrier
       << ", current_barrier=" << r.current_barrier
       << ", detained=" << r.detained
       << ", queued=" << r.queued;
    return os;
  }
};

// 获得区间后把凭据及排队状态一并传给派发逻辑。
class GuardedRequestFunctionContext : public Context {
public:
  // 由区间保护器成功授予后填入，未获准时为空。
  BlockGuardCell *cell = nullptr;
  // 记录此请求经历的两种等待和屏障身份。
  BlockGuardReqState state;
  // 移入授权后才可执行的工作，允许异步排队。
  GuardedRequestFunctionContext(boost::function<void(GuardedRequestFunctionContext&)> &&callback)
    : m_callback(std::move(callback)){ }
  ~GuardedRequestFunctionContext(void) override { };
  GuardedRequestFunctionContext(const GuardedRequestFunctionContext&) = delete;
  GuardedRequestFunctionContext &operator=(const GuardedRequestFunctionContext&) = delete;

private:
  // 保存捕获请求对象的后续动作。
  boost::function<void(GuardedRequestFunctionContext&)> m_callback;
  // 此完成事件表示已获得区间，调用方必须先填好凭据。
  void finish(int r) override {
    // 禁止把尚未授予区间的请求送入资源分配路径。
    ceph_assert(cell);
    // 传入自身让具体请求接收凭据和等待状态。
    m_callback(*this);
  }
};

// 将不可变的保护范围与授权后的动作绑定，供冲突队列保存。
class GuardedRequest {
public:
  // 从最早起点到最晚排他终点的连续字节范围。
  const BlockExtent block_extent;
  // 由获得区间的路径触发，等待期间保留原动作。
  GuardedRequestFunctionContext *guard_ctx; /* Work to do when guard on range obtained */

  // 普通请求默认不构成屏障，刷新路径显式传入屏障标志。
  GuardedRequest(const BlockExtent block_extent,
                 GuardedRequestFunctionContext *on_guard_acquire, bool barrier = false)
    : block_extent(block_extent), guard_ctx(on_guard_acquire) {
    // 把屏障身份保存在回调状态中，重新排队时仍能识别。
    guard_ctx->state.barrier = barrier;
  }
  friend std::ostream &operator<<(std::ostream &os,
                                  const GuardedRequest &r) {
    os << "guard_ctx->state=[" << r.guard_ctx->state
       << "], block_extent.block_start=" << r.block_extent.block_start
       << ", block_extent.block_end=" << r.block_extent.block_end;
    return os;
  }
};

} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_PWL_REQUEST_H
