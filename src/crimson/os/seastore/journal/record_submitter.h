// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <optional>
#include <seastar/core/circular_buffer.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/shared_future.hh>

#include "include/buffer.h"

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/segment_manager_group.h"
#include "crimson/os/seastore/segment_seq_allocator.h"

namespace crimson::os::seastore {
  class SegmentProvider;
  class JournalTrimmer;
}

namespace crimson::os::seastore::journal {

// 将组批与空间管理分开，分段追加和固定区域绕回共用提交逻辑。
class JournalAllocator {
public:
  // 名称由分配器持有，批内异步回调会继续引用。
  virtual const std::string& get_name() const = 0;
  
  // 记录移入批次前将修改时间交给需要段尾汇总的后端。
  virtual void update_modify_time(record_t& record) = 0;

  // 返回编码元数据所用的块长，单位为字节。
  virtual extent_len_t get_block_size() const = 0;

  // 关闭时保留后端写头或封段可能返回的错误。
  using close_ertr = base_ertr;
  // 调用方须先排空待写批次和在途请求。
  virtual close_ertr::future<> close() = 0;

  // 提供当前记录组应写入的段或环形日志标记。
  virtual segment_nonce_t get_nonce() const  = 0;

  // 给出下一组的分配起点，可能已越过尚未完成的写。
  virtual journal_seq_t get_written_to() const = 0;

  // 设备写结果沿此错误集合传回提交路径。
  using write_ertr = base_ertr;
  // 接收完整编码组，必须在下一次分配前推进写位置。
  virtual write_ertr::future<> write(ceph::bufferlist&& to_write) = 0;

  // 检查是否已有写入目标，批次是否可接收另由提交器判断。
  virtual bool can_write() const = 0;
  
  // 切换写入区域可能在关闭旧段或打开新段时失败。
  using roll_ertr = base_ertr;
  // 完成后从新段或下一圈开始分配。
  virtual roll_ertr::future<> roll() = 0;

  // 按整组最终字节数判断是否应先切换写入区域。
  virtual bool needs_roll(std::size_t length) const = 0;

  // 打开失败时不向上层发布可写序号。
  using open_ertr = base_ertr;
  // 成功结果同时携带逻辑序号和下一写地址。
  using open_ret = open_ertr::future<journal_seq_t>;
  // 新建标志决定是否需要初始化日志的两条尾。
  virtual open_ret open(bool is_mkfs) = 0;

};

/**
 * RecordBatch
 *
 * Maintain a batch of records for submit.
 */
// 聚合共用一次设备写的记录，并为各条记录分别计算数据基址。
class RecordBatch {
  // 批次状态决定能否继续收记录以及由谁完成通知。
  enum class state_t {
    // 空批可绑定新的写入起点。
    EMPTY = 0,
    // 已收记录，仍可追加或交给编码器。
    PENDING,
    // 已编码发出，必须等待写结果才能复用。
    SUBMITTING
  };

public:
  // 数组构造后再按槽号初始化容量。
  RecordBatch() = default;
  // 空闲队列和异步回调都持有批次地址，禁止移动和复制。
  RecordBatch(RecordBatch&&) = delete;
  RecordBatch(const RecordBatch&) = delete;
  RecordBatch& operator=(RecordBatch&&) = delete;
  RecordBatch& operator=(const RecordBatch&) = delete;

  // 空批才能重新分配给当前提交位置。
  bool is_empty() const {
    return state == state_t::EMPTY;
  }

  // 正在积累记录的批次可在腾出写名额时发出。
  bool is_pending() const {
    return state == state_t::PENDING;
  }

  // 只有在途批次可由设备完成回调交还。
  bool is_submitting() const {
    return state == state_t::SUBMITTING;
  }

  // 槽号用于核对空闲指针是否仍指向原数组元素。
  std::size_t get_index() const {
    return index;
  }

  // 返回尚未编码的记录数，用于判断下一条是否触达容量。
  std::size_t get_num_records() const {
    return pending.get_size();
  }

  // 容量以记录条数计，独立于编码字节阈值。
  std::size_t get_batch_capacity() const {
    return batch_capacity;
  }

  // 非空时读取待编码组的长度明细，供换段检查。
  const record_group_size_t& get_submit_size() const {
    assert(state != state_t::EMPTY);
    return pending.size;
  }

  // 首条记录确定组起点，编码接管后此处不再保留。
  std::optional<journal_seq_t> get_write_base() const {
    return write_base;
  }

  // 判断是否必须停止向当前批添加记录。
  bool needs_flush() const {
    assert(state != state_t::SUBMITTING);
    assert(pending.get_size() <= batch_capacity);
    // 空批没有需要发出的数据。
    if (state == state_t::EMPTY) {
      return false;
    } else {
      assert(state == state_t::PENDING);
      // 条数达到上限即触发，编码字节数则须严格超过阈值。
      return (pending.get_size() >= batch_capacity ||
              pending.size.get_encoded_length() > batch_flush_size);
    }
  }

  // 提交前借用整个记录组，编码后不能再依赖这里的内容。
  const record_group_t& get_record_group() const {
    return pending;
  }

  // 只试算追加结果，调用方仍持有待提交的记录。
  struct evaluation_t {
    // 包括组头、对齐填充和数据在内的预计大小。
    record_group_size_t submit_size;
    // 此标志只比较字节阈值，不涵盖条数和在途深度。
    bool is_full;
  };
  // 以实际设备块长重新估算合批后的元数据对齐开销。
  evaluation_t evaluate_submit(
      const record_size_t& rsize,
      extent_len_t block_size) const {
    assert(!needs_flush());
    // 既有批次未触发强制提交时才允许试加一条。
    auto submit_size = pending.size.get_encoded_length_after(
        rsize, block_size);
    bool is_full = submit_size.get_encoded_length() > batch_flush_size;
    return {submit_size, is_full};
  }

  // 为固定槽位设置条数上限和字节阈值。
  void initialize(std::size_t i,
                  std::size_t _batch_capacity,
                  std::size_t _batch_flush_size) {
    ceph_assert(_batch_capacity > 0);
    index = i;
    batch_capacity = _batch_capacity;
    batch_flush_size = _batch_flush_size;
    // 预留记录容器容量，后续提交时再移入实际记录。
    pending.reserve(batch_capacity);
  }

  // Add to the batch, the future will be resolved after the batch is
  // written.
  //
  // write_base must be assigned when the state is empty
  // 批内等待者使用分配器写接口的错误类型。
  using add_pending_ertr = JournalAllocator::write_ertr;
  // 异步结果包含本条数据基址和整组写入范围。
  using add_pending_fut = add_pending_ertr::future<record_locator_t>;
  // 分开返回立即可用的估算地址和写成功后的准确位置。
  struct add_pending_ret_t {
    // The supposed record base if no metadata,
    // only useful in case of ool.
    // 仅累计前序数据长度，供段外写先登记延迟分配地址。
    journal_seq_t record_base_regardless_md;
    // 等到整组写完才可取包含最终元数据长度的定位信息。
    add_pending_fut future;
  };
  // 首条必须提供组起点，后续条目复用同一个完成通知。
  add_pending_ret_t add_pending(
      const std::string& name,
      record_t&&,
      extent_len_t block_size,
      std::optional<journal_seq_t> maybe_write_base);

  // Encode the batched records for write.
  // 编码结果把预定位置和实际写入字节绑定在一起。
  struct encode_ret_t {
    // 发出前需核对此位置仍是分配器的下一写点。
    journal_seq_t write_base;
    // 缓冲链包含整个记录组，可直接移交后端。
    ceph::bufferlist bl;
  };
  // 编码时取已确认的提交边界和本次写入区域的标记。
  encode_ret_t encode_batch(
      const journal_seq_t& committed_to,
      segment_nonce_t segment_nonce);

  // Set the write result and reset for reuse
  // 有值表示实际写入字节数，空值向整批报告失败。
  using maybe_result_t = std::optional<extent_len_t>;
  // 每批只结算一次，通知所有等待者后允许重新使用。
  void set_result(maybe_result_t maybe_write_length);

  // The fast path that is equivalent to submit a single record as a batch.
  //
  // Essentially, equivalent to the combined logic of:
  // add_pending(), encode_batch() and set_result() above without
  // the intervention of the shared io_promise.
  //
  // Note the current RecordBatch can be reused afterwards.
  // 单条立即写直接返回编码链，不占用批次共享通知。
  ceph::bufferlist submit_pending_fast(
      record_group_t&&,
      extent_len_t block_size,
      const journal_seq_t& committed_to,
      segment_nonce_t segment_nonce);

private:
  // 估算新记录对当前批总长度的影响，不修改批内记录。
  record_group_size_t get_encoded_length_after(
      const record_t& record,
      extent_len_t block_size) const {
    return pending.size.get_encoded_length_after(
        record.size, block_size);
  }

  // 从空闲到待写再到在途，完成回调将其复位。
  state_t state = state_t::EMPTY;
  // 批次数组内的固定下标。
  std::size_t index = 0;
  // 每批允许容纳的最大记录条数。
  std::size_t batch_capacity = 0;
  // 合批后的编码字节数超过此值就应发出。
  std::size_t batch_flush_size = 0;
  // Valid at state_t::PENDING
  // 待写阶段锁定的组起点，组内各条共用。
  std::optional<journal_seq_t> write_base;

  // 持有尚未编码的记录及累计长度。
  record_group_t pending;
  // 编码前保存本次发出的记录条数。
  std::size_t submitting_size = 0;
  // 在途组总字节数，用于核对完成结果。
  extent_len_t submitting_length = 0;
  // 在途组对齐后的元数据字节数，用于还原各条数据地址。
  extent_len_t submitting_mdlength = 0;

  // 整批共用长度信息，各等待者另存本条在数据区内的偏移。
  struct promise_result_t {
    // 整组跨度决定下一提交边界。
    extent_len_t write_length;
    // 跳过组元数据后才是首条数据。
    extent_len_t mdlength;
  };
  // 空结果使该批每条记录都得到输入输出错误。
  using maybe_promise_result_t = std::optional<promise_result_t>;
  // 首条入批时创建，设备写收尾时一次唤醒整批。
  std::optional<seastar::shared_promise<maybe_promise_result_t> > io_promise;
};

/**
 * RecordSubmitter
 *
 * Submit records concurrently with RecordBatch with SegmentAllocator.
 *
 * Configurations and controls:
 * - io_depth: the io-depth limit to SegmentAllocator;
 * - batch_capacity: the number limit of records in a RecordBatch;
 * - batch_flush_size: the bytes threshold to force flush a RecordBatch to
 *   control the maximum latency;
 * - preferred_fullness: the fullness threshold to flush a RecordBatch;
 */
// 在同一分片内用在途计数和等待通知协调组批与写入区域切换。
class RecordSubmitter {
  // 这里只描述设备写深度，当前批能否继续接收还有独立条件。
  enum class state_t {
    // 没有尚待完成的设备写。
    IDLE = 0, // outstanding_io == 0
    // 已有写在途且仍有可用名额。
    PENDING,  // outstanding_io <  io_depth_limit
    // 名额已满，当前批仍可能容纳更多记录。
    FULL      // outstanding_io == io_depth_limit
    // OVERFLOW: outstanding_io >  io_depth_limit is impossible
  };

public:
  // 按深度预建批次数组，另留一个槽收集等待发出的记录。
  RecordSubmitter(std::size_t io_depth,
                  std::size_t batch_capacity,
                  std::size_t batch_flush_size,
                  double preferred_fullness,
		  JournalAllocator&);

  // 返回底层写入目标的名称。
  const std::string& get_name() const {
    return journal_allocator.get_name();
  }

  // 编码新组时取此前已按序确认的末端。
  journal_seq_t get_committed_to() const {
    return committed_to;
  }

  // whether is available to submit a record
  // 未被切换或待刷阻塞且没有切换错误时才能接收。
  bool is_available() const;

  // get the stats since last_stats
  writer_stats_t get_stats() const;

  // wait for available if cannot submit, should check is_available() again
  // when the future is resolved.
  using wa_ertr = base_ertr;
  // 等待放行并检查切换错误，成功唤醒不独占下一个名额。
  wa_ertr::future<> wait_available();

  // when available, check for the submit action
  // according to the pending record size
  // 根据合批后的空间需求和字节阈值选择动作。
  enum class action_t {
    // 整组在当前区域放不下，先切换再重算。
    ROLL,
    // 可以放下，但预计编码字节数超过强制提交阈值。
    SUBMIT_FULL,
    // 可以放下且未超字节阈值，仍可能因其他条件立即提交。
    SUBMIT_NOT_FULL
  };
  // 调用前必须已确认可用，试算不会接管记录。
  action_t check_action(const record_size_t&) const;

  // when available, roll the segment if needed
  // 切换中的错误经等待路径反馈给提交方。
  using roll_segment_ertr = base_ertr;
  // 先发出旧批再切换，期间阻止其他记录加入。
  roll_segment_ertr::future<> roll_segment();

  // when available, submit the record if possible
  // 单条直写与批量路径对外提供同样的地址和完成通知。
  using submit_ret = RecordBatch::add_pending_ret_t;
  // 段外写紧接着换段时可把满深度等待交给换段流程。
  submit_ret submit(record_t&&, bool with_atomic_roll_segment=false);

  // 收尾时只允许向前推进，同批各条确认相同末端也合法。
  void update_committed_to(const journal_seq_t& new_committed_to) {
    assert(new_committed_to != JOURNAL_SEQ_NULL);
    assert(committed_to == JOURNAL_SEQ_NULL ||
           committed_to <= new_committed_to);
    committed_to = new_committed_to;
  }

  // open for write, generate the correct print name, and register metrics
  // 打开沿用底层分配器的错误集合。
  using open_ertr = base_ertr;
  // 返回后端为本次打开确定的起始序号。
  using open_ret = open_ertr::future<journal_seq_t>;
  // 按新建或挂载模式打开分配器。
  open_ret open(store_index_t store_index, bool is_mkfs);

  // 关闭时将后端的收尾错误返回给日志层。
  using close_ertr = base_ertr;
  // 调用者必须先排空写入，此方法只核验并清理状态。
  close_ertr::future<> close();

private:
  // 根据在途数重新计算是否还有设备写名额。
  void update_state();

  // 每发出一组占用一个名额，批内条数不改变深度。
  void increment_io() {
    ++num_outstanding_io;
    stats.io_depth_stats.increment(num_outstanding_io);
    update_state();
  }

  // 归还名额时优先发出受阻的待写批。
  void decrement_io_with_flush();

  // 从空闲队列取出一个固定槽作为新的收集批。
  void pop_free_batch() {
    assert(p_current_batch == nullptr);
    assert(!free_batch_ptrs.empty());
    p_current_batch = free_batch_ptrs.front();
    assert(p_current_batch->is_empty());
    // 检查固定下标和对象地址一致再从空闲队列摘除。
    assert(p_current_batch == &batches[p_current_batch->get_index()]);
    free_batch_ptrs.pop_front();
  }

  void account_submission(const record_group_t&);

  // 完成路径用空值表示整组写失败。
  using maybe_result_t = RecordBatch::maybe_result_t;
  // 通知批内等待者并将槽位归还空闲队列。
  void finish_submit_batch(RecordBatch*, maybe_result_t);

  // 更换收集批后异步写出旧批，由完成回调回收资源。
  void flush_current_batch();

  // 初始没有在途设备写。
  state_t state = state_t::IDLE;
  // 统计尚未收尾的设备写次数，单条直写也占一次。
  std::size_t num_outstanding_io = 0;
  // 限制同时在途的写组数。
  std::size_t io_depth_limit;
  // 原始元数据和数据占编码总长的比例超过此值时触发提交。
  double preferred_fullness;

  // 借用日志或段外写入器持有的空间分配器。
  JournalAllocator& journal_allocator;
  // committed_to may be in a previous journal segment
  // 初始没有可引用的提交末端，切换区域时保留之前的进度。
  journal_seq_t committed_to = JOURNAL_SEQ_NULL;

  // 独占固定地址的批次数组，包含一个额外收集槽。
  std::unique_ptr<RecordBatch[]> batches;
  // should not be nullptr after constructed
  // 唯一接受新记录的批次，发出前先换成空槽。
  RecordBatch* p_current_batch = nullptr;
  // 只存可复用槽的指针，对象仍由数组持有。
  seastar::circular_buffer<RecordBatch*> free_batch_ptrs;

  // blocked for rolling or lack of resource
  // 多个提交者共享的放行通知，存在期间禁止加入新记录。
  std::optional<seastar::shared_promise<> > wait_available_promise;
  // 切换失败时置位，后续等待直接报错直到关闭复位。
  bool has_io_error = false;
  // when needs flush but io depth is full,
  // wait for decrement_io_with_flush()
  // 单个等待者等到腾出名额且旧批已发出，设备写结果另行通知。
  std::optional<seastar::promise<> > wait_unfull_flush_promise;

  writer_stats_t stats;
  mutable writer_stats_t last_stats;

  seastar::metrics::metric_group metrics;
};

}
