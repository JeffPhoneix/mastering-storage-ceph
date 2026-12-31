// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_RWL_LOG_OPERATION_H
#define CEPH_LIBRBD_CACHE_RWL_LOG_OPERATION_H

#include "include/utime.h"
#include "librbd/cache/pwl/LogEntry.h"
#include "librbd/cache/pwl/SyncPoint.h"

namespace librbd {
namespace cache {
namespace pwl {

class WriteLogOperationSet;

class WriteLogOperation;

class GenericWriteLogOperation;

class SyncPointLogOperation;

class GenericLogOperation;

template <typename T>
class AbstractWriteLog;

// 队列与请求可同时持有操作，允许追加通知后请求先结束。
using GenericLogOperationSharedPtr = std::shared_ptr<GenericLogOperation>;

// 保留一笔写各段的提交顺序。
using GenericLogOperationsVector = std::vector<GenericLogOperationSharedPtr>;

// 操作负责追加阶段的通知，条目则在操作结束后继续供读和回写使用。
class GenericLogOperation {
protected:
  // 借用缓存计数器记录各阶段时耗。
  PerfCounters *m_perfcounter = nullptr;
public:
  // 从请求派发时刻开始计算操作等待。
  utime_t dispatch_time;          // When op created
  // 载荷开始持久化的时间点。
  utime_t buf_persist_start_time; // When buffer persist begins
  // 载荷持久化阶段结束时间。
  utime_t buf_persist_comp_time;  // When buffer persist completes
  // 日志追加开始时间，与载荷阶段分开计时。
  utime_t log_append_start_time;  // When log append begins
  // 追加结束时间，完成通知还可能稍后才到达。
  utime_t log_append_comp_time;   // When log append completes
  // 保存派发时刻和共享统计对象。
  GenericLogOperation(utime_t dispatch_time, PerfCounters *perfcounter);
  // 支持队列通过基类引用释放具体操作。
  virtual ~GenericLogOperation() { };
  GenericLogOperation(const GenericLogOperation&) = delete;
  GenericLogOperation &operator=(const GenericLogOperation&) = delete;
  virtual std::ostream &format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const GenericLogOperation &op);
  // 让通用追加路径取得应写入的日志记录。
  virtual const std::shared_ptr<GenericLogEntry> get_log_entry() = 0;
  // 当日志顺序已确定时通知相关等待者。
  virtual void appending() = 0;
  // 传回追加结果，必要时补发顺序通知。
  virtual void complete(int r) = 0;
  // 同步点自身不计入该代的写入完成数。
  virtual void mark_log_entry_completed() {};
  // 只有改变数据的操作才进入脏条目队列。
  virtual bool is_writing_op() const {
    return false;
  }
  // 为后端丢弃操作预留绑定代号、策略和两类回调的入口。
  virtual void init_op(uint64_t current_sync_gen, bool persist_on_flush,
                    uint64_t last_op_sequence_num, Context *write_persist,
                    Context *write_append) {};
};

// 同步点操作分两次唤醒等待顺序和等待持久化的请求。
class SyncPointLogOperation : public GenericLogOperation {
private:
  // 借用缓存所属的运行上下文。
  CephContext *m_cct;
  // 与请求登记等待者共用缓存锁，同时保护前后代链接。
  ceph::mutex &m_lock;
  // 在锁内标记已开始追加并取走当前顺序等待者。
  std::vector<Context*> append_sync_point();
  // 从后继解除对当前代的引用，同时断开正向链接。
  void clear_earlier_sync_point();
  // 取走刷新等待者，以便锁外通知结果。
  std::vector<Context*> swap_on_sync_point_persisted();
public:
  // 操作执行期间保留同步点和挂在其上的所有等待者。
  std::shared_ptr<SyncPoint> sync_point;
  // 使用调用者提供的缓存锁，与换代及登记路径同步。
  SyncPointLogOperation(ceph::mutex &lock,
                        std::shared_ptr<SyncPoint> sync_point,
                        utime_t dispatch_time,
                        PerfCounters *perfcounter,
                        CephContext *cct);
  ~SyncPointLogOperation() override;
  SyncPointLogOperation(const SyncPointLogOperation&) = delete;
  SyncPointLogOperation &operator=(const SyncPointLogOperation&) = delete;
  std::ostream &format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const SyncPointLogOperation &op);
  // 直接追加已有代边界，不额外创建写条目。
  const std::shared_ptr<GenericLogEntry> get_log_entry() override {
    return sync_point->log_entry;
  }
  // 通知依赖本代顺序的后继工作。
  void appending() override;
  // 解除前后代依赖并将追加结果发给刷新请求。
  void complete(int r) override;
};

// 写与丢弃共用一次性顺序通知和完成通知。
class GenericWriteLogOperation : public GenericLogOperation {
protected:
  // 每个操作单独保护回调指针，协调追加通知与完成补发。
  ceph::mutex m_lock;
  // 借用运行上下文，寿命由缓存管理。
  CephContext *m_cct;
public:
  // 保持本段所属代，完成时据此增加写计数。
  std::shared_ptr<SyncPoint> sync_point;
  // 一旦追加位置有保证即可取走，空值表示未设置或已消费。
  Context *on_write_append = nullptr;  /* Completion for things waiting on this
                                        * write's position in the log to be
                                        * guaranteed */
  // 携带实际追加结果，后端也可选择只安装顺序通知。
  Context *on_write_persist = nullptr; /* Completion for things waiting on this
                                        * write to persist */
  // 固定同步代和派发时间，并为本操作创建独立锁。
  GenericWriteLogOperation(std::shared_ptr<SyncPoint> sync_point,
                           utime_t dispatch_time,
                           PerfCounters *perfcounter,
                           CephContext *cct);
  ~GenericWriteLogOperation() override;
  GenericWriteLogOperation(const GenericWriteLogOperation&) = delete;
  GenericWriteLogOperation &operator=(const GenericWriteLogOperation&) = delete;
  std::ostream &format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const GenericWriteLogOperation &op);
  // 通用完成循环每处理一个写操作就给本代记一次完成。
  void mark_log_entry_completed() override{
    sync_point->log_entry->writes_completed++;
  }
  // 丢弃与写入都需要进入后续回写队列。
  bool is_writing_op() const override {
    return true;
  }
  // 只通知一次本段已获得追加位置。
  void appending() override;
  // 补发顺序事件后将结果交给尚未消费的完成回调。
  void complete(int r) override;
};

// 一个操作对应一个镜像分段，重复写沿用同一套汇合逻辑。
class WriteLogOperation : public GenericWriteLogOperation {
public:
  using GenericWriteLogOperation::m_lock;
  using GenericWriteLogOperation::sync_point;
  using GenericWriteLogOperation::on_write_append;
  using GenericWriteLogOperation::on_write_persist;
  // 引用后端创建的条目，供映射和追加队列共享。
  std::shared_ptr<WriteLogEntry> log_entry;
  // 仅持有本段实际消耗的输入数据。
  bufferlist bl;
  // 标识构造操作时采用的重复写形式，实际载荷长度由条目给出。
  bool is_writesame = false;
  // 普通写向所属操作组登记两种子回调。
  WriteLogOperation(WriteLogOperationSet &set,
                    uint64_t image_offset_bytes,
                    uint64_t write_bytes, CephContext *cct,
                    std::shared_ptr<WriteLogEntry> write_log_entry);
  // 重复写按逻辑覆盖量计脏，模式长度已经记录在条目中。
  WriteLogOperation(WriteLogOperationSet &set,
                    uint64_t image_offset_bytes,
                    uint64_t write_bytes, uint32_t data_len,
                    CephContext *cct,
                    std::shared_ptr<WriteLogEntry> writesame_log_entry);
 ~WriteLogOperation() override;
  WriteLogOperation(const WriteLogOperation&) = delete;
  WriteLogOperation &operator=(const WriteLogOperation&) = delete;
  // 从请求缓冲按字节偏移切出载荷，同时初始化日志元数据。
  void init(bool has_data,
            uint64_t current_sync_gen, uint64_t last_op_sequence_num,
            bufferlist &write_req_bl, uint64_t buffer_offset,
            bool persist_on_flush);
  std::ostream &format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const WriteLogOperation &op);
  // 通用追加路径通过此接口取得本段的数据条目。
  const std::shared_ptr<GenericLogEntry> get_log_entry() override {
    return log_entry;
  }

  // 交付本段结果后记录载荷阶段时延。
  void complete(int r) override;
};


// 每笔多段写共享两组汇合对象，分别等待顺序和最终完成。
class WriteLogOperationSet {
private:
  // 用请求所属的运行上下文创建汇合对象。
  CephContext *m_cct;
  // 由最终汇合回调完成的请求，触发后操作组本身可能被销毁。
  Context *m_on_finish;
public:
  // 固定本次分段采用的持久化策略。
  bool persist_on_flush;
  // 每段都确定追加位置后才解除同步点的顺序依赖。
  C_Gather *extent_ops_appending;
  // 本请求在同步点第一级汇合中占用的子回调。
  Context *on_ops_appending;
  // 等待各段持久化结果和整组追加通知两者到齐。
  C_Gather *extent_ops_persist;
  // 可选的附加完成通知，默认没有订阅者。
  Context *on_ops_persist;
  // 按输入范围顺序暂存待提交的各段操作。
  GenericLogOperationsVector operations;
  // 所有分段共用请求派发时间。
  utime_t dispatch_time; /* When set created */
  // 各段借用所属缓存的统计对象。
  PerfCounters *perfcounter = nullptr;
  // 同一请求的分段都归入同一代。
  std::shared_ptr<SyncPoint> sync_point;
  // 先接好两级通知，再由请求逐段添加子任务并激活。
  WriteLogOperationSet(utime_t dispatched, PerfCounters *perfcounter,
                       std::shared_ptr<SyncPoint> sync_point,
                       const bool persist_on_flush, CephContext *cct,
                       Context *on_finish);
  ~WriteLogOperationSet();
  WriteLogOperationSet(const WriteLogOperationSet&) = delete;
  WriteLogOperationSet &operator=(const WriteLogOperationSet&) = delete;
  friend std::ostream &operator<<(std::ostream &os,
                                  const WriteLogOperationSet &s);
};

// 丢弃只需一条范围记录，具体后端决定在哪个阶段完成请求。
class DiscardLogOperation : public GenericWriteLogOperation {
public:
  using GenericWriteLogOperation::m_lock;
  using GenericWriteLogOperation::sync_point;
  using GenericWriteLogOperation::on_write_append;
  using GenericWriteLogOperation::on_write_persist;
  // 保存丢弃范围及回写粒度，供读命中和下层丢弃共用。
  std::shared_ptr<DiscardLogEntry> log_entry;
  // 创建无载荷条目并按镜像长度纳入本代统计。
  DiscardLogOperation(std::shared_ptr<SyncPoint> sync_point,
                      uint64_t image_offset_bytes,
                      uint64_t write_bytes,
                      uint32_t discard_granularity_bytes,
                      utime_t dispatch_time,
                      PerfCounters *perfcounter,
                      CephContext *cct);
  ~DiscardLogOperation() override;
  DiscardLogOperation(const DiscardLogOperation&) = delete;
  DiscardLogOperation &operator=(const DiscardLogOperation&) = delete;
  // 将丢弃记录交给通用日志队列。
  const std::shared_ptr<GenericLogEntry> get_log_entry() override {
    return log_entry;
  }
  std::ostream &format(std::ostream &os) const;
  friend std::ostream &operator<<(std::ostream &os,
                                  const DiscardLogOperation &op);
};

} // namespace pwl
} // namespace cache
} // namespace librbd

#endif // CEPH_LIBRBD_CACHE_RWL_LOG_OPERATION_H
