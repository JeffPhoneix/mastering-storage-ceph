// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "crimson/common/log.h"

#include <boost/intrusive_ptr.hpp>

#include <seastar/core/future.hh>

#include "include/ceph_assert.h"
#include "include/buffer.h"
#include "include/denc.h"

#include "crimson/osd/exceptions.h"
#include "crimson/os/seastore/journal.h"
#include "include/uuid.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/random_block_manager/rbm_device.h"
#include <algorithm>
#include <limits>
#include <list>
#include "crimson/os/seastore/journal/record_submitter.h"
#include "crimson/os/seastore/journal/circular_journal_space.h"
#include "crimson/os/seastore/record_scanner.h"

using namespace std::literals;

namespace crimson::os::seastore::journal {

// 环形日志直接使用随机块设备提供的绝对地址读写接口。
using RBMDevice = random_block_device::RBMDevice;

/**
 * CircularBoundedJournal
 *
 * 
 * CircularBoundedJournal (CBJournal) is the journal that works like circular
 * queue. With CBJournal, Seastore will append some of the records if the size
 * of the record is small (most likely metadata), at which point the head
 * (written_to) will be moved. Then, eventually, Seastore applies the records
 * in CBjournal to RBM (TODO).
 *
 * - Commit time
 * After submit_record is done, written_to is increased(this in-memory value)
 * ---written_to represents where the new record will be appended.
 *
 * - Replay time
 * At replay time, CBJournal begins to replay records in CBjournal by reading
 * records from dirty_tail. Then, CBJournal examines whether the records is valid
 * one by one, at which point written_to is recovered
 * if the valid record is founded.
 */

// 此常量以字节计，实际扫描对齐取设备报告的块长。
constexpr uint64_t DEFAULT_BLOCK_SIZE = 4096;

// 在固定区域内循环追加，并为通用扫描器提供按圈校验和读取能力。
class CircularBoundedJournal : public Journal, RecordScanner {
public:
  // 借用裁剪器和设备，构造时尚未创建或恢复日志头。
  CircularBoundedJournal(
      store_index_t store_index,
      JournalTrimmer &trimmer, RBMDevice* device, const std::string &path);
  // 异步写头由显式关闭完成，析构函数不等待设备。
  ~CircularBoundedJournal() {}

  // 事务管理器通过该引用发布提交后的头尾进度。
  JournalTrimmer &get_trimmer() final {
    return trimmer;
  }

  writer_stats_t get_writer_stats() const final {
    return record_submitter.get_stats();
  }

  // 初始化空环并返回首个可写序号。
  open_for_mkfs_ret open_for_mkfs() final;

  // 回放完成后从恢复的写点继续追加。
  open_for_mount_ret open_for_mount() final;

  // 提交器已空闲时才能关闭并写回头块。
  close_ertr::future<> close() final;

  // 对上层报告随机块后端，圈号沿用段序号字段。
  backend_type_t get_type() final {
    return backend_type_t::RANDOM_BLOCK;
  }

  // 接管记录，在有序收尾阶段用最终物理位置调用提交回调。
  submit_record_ertr::future<> submit_record(
    record_t &&record,
    OrderingHandle &handle,
    transaction_type_t t_src,
    on_submission_func_t &&on_submission
  ) final;

  // 当前实现直接返回就绪结果，未用传入句柄等待流水线。
  seastar::future<> flush(
    OrderingHandle &handle
  ) final {
    // TODO
    return seastar::now();
  }

  // 先恢复两条尾和释放历史，再将适用的增量交给调用者。
  replay_ret replay(delta_handler_t &&delta_handler) final;

  // 设备读取只需物理偏移，跨圈排序另用完整序号。
  rbm_abs_addr get_rbm_addr(journal_seq_t seq) const {
    return convert_paddr_to_abs_addr(seq.offset);
  }

  /**
   *
   * CircularBoundedJournal write
   *
   * NVMe will support a large block write (< 512KB) with atomic write unit command.
   * With this command, we expect that the most of incoming data can be stored
   * as a single write call, which has lower overhead than existing
   * way that uses a combination of system calls such as write() and sync().
   *
   */

  // 裁剪事务完成缓存提交后通过此入口同步两条尾。
  seastar::future<> update_journal_tail(
    journal_seq_t dirty,
    journal_seq_t alloc) {
    return cjs.update_journal_tail(dirty, alloc);
  }
  // 取环形头中的脏尾作为回放候选起点。
  journal_seq_t get_dirty_tail() const {
    return cjs.get_dirty_tail();
  }
  // 分配尾更早时也要保留相应的分配增量。
  journal_seq_t get_alloc_tail() const {
    return cjs.get_alloc_tail();
  }

  // 注入事务管理器共享的写流水线，提交前必须完成绑定。
  void set_write_pipeline(WritePipeline *_write_pipeline) final {
    write_pipeline = _write_pipeline;
  }

  // 回绕构造物理地址时沿用同一设备。
  device_id_t get_device_id() const {
    return cjs.get_device_id();
  }
  // 扫描与提交共用底层设备块长。
  extent_len_t get_block_size() const {
    return cjs.get_block_size();
  }

  // 扫描器以日志区末端作为本圈读取上界。
  rbm_abs_addr get_journal_end() const {
    return cjs.get_journal_end();
  }

  // 回放按有效记录组的末端恢复下一写位置。
  void set_written_to(journal_seq_t seq) {
    cjs.set_written_to(seq);
  }

  // 返回追加游标，不能据此断定设备写已完成。
  journal_seq_t get_written_to() {
    return cjs.get_written_to();
  }

  // 绕回时跳过分片头块，直接定位第一组记录。
  rbm_abs_addr get_records_start() const {
    return cjs.get_records_start();
  }

  // 从指定尾序号开始逐条分发增量，包括可能跨圈的部分。
  Journal::replay_ret scan_valid_record_delta(
    scan_delta_handler_t &&delta_handler,
    journal_seq_t tail);

  // 本圈结束后将扫描地址重置到首块并切换预期圈号。
  void try_read_rolled_header(scan_valid_records_cursor &cursor) {
    paddr_t addr = convert_abs_addr_to_paddr(
      get_records_start(),
      get_device_id());
    cursor.seq.offset = addr;
    cursor.seq.segment_seq += 1;
  }

  // 以设备块长初始化通用扫描器的读粒度。
  void initialize_cursor(scan_valid_records_cursor& cursor) final {
    cursor.block_size = get_block_size();
  };

  // 扫描当前连续区间，将通过验证的记录组拆成增量。
  Journal::replay_ret replay_segment(
    scan_delta_handler_t &handler, scan_valid_records_cursor& cursor);

  // 按物理地址和字节长度异步读取扫描缓冲。
  read_ret read(paddr_t start, size_t len) final;

  // 根据组头中的提交进度判断是否读到了旧圈残留。
  bool is_record_segment_seq_invalid(scan_valid_records_cursor &cursor,
    record_group_header_t &h) final;

  // 整个环的物理末端对各个起始地址都相同。
  int64_t get_segment_end_offset(paddr_t addr) final {
    return get_journal_end();
  }

  // 是否需要软件校验取决于随机块设备的保护能力。
  bool is_checksum_needed() final {
    return cjs.is_checksum_needed();
  }

  // 报告总容量与长度类型上限的较小值，实际追加仍需检查本圈余量。
  extent_len_t get_max_write_length() const final {
    // the journal can be larger than what extent_len_t can hold
    return std::min<size_t>(
      cjs.get_records_total_size(),
      std::numeric_limits<extent_len_t>::max());
  }

  // Test interfaces
  
  CircularJournalSpace& get_cjs() {
    return cjs;
  }

  read_validate_record_metadata_ret test_read_validate_record_metadata(
    scan_valid_records_cursor &cursor,
    segment_nonce_t nonce)
  {
    return read_validate_record_metadata(cursor, nonce);
  }

  void test_initialize_cursor(scan_valid_records_cursor &cursor)
  {
    initialize_cursor(cursor);
  }

private:
  // 保留分片内存储实例编号，传给提交器的打开路径。
  store_index_t store_index;
  // 借用上层裁剪器，回放发布尾序号，在线裁剪读取最新进度。
  JournalTrimmer &trimmer;
  // 保存工厂传入的路径，实际读写通过设备对象完成。
  std::string path;
  // 指向外部流水线，初始为空，提交时要求已经设置。
  WritePipeline *write_pipeline = nullptr;
  /**
   * initialized
   *
   * true after open_device_read_header, set to false in close().
   * Indicates that device is open and in-memory header is valid.
   */
  // 本类另有同名标志，实际打开检查的是空间分配器中的状态。
  bool initialized = false;

  // start address where the newest record will be written
  // should be in range [get_records_start(), get_journal_end())
  // written_to.segment_seq is circulation seq to track 
  // the sequence to written records
  // 持有头副本和追加位置，生命周期覆盖引用它的提交器。
  CircularJournalSpace cjs;
  // 统一管理批次、在途写深度和已确认的提交边界。
  RecordSubmitter record_submitter; 

  struct {
    uint64_t submit_record_count = 0;
    uint64_t submit_record_size = 0;
    std::chrono::duration<double> submit_record_latency_total = 0.0s;

    uint64_t submit_record_roll_count = 0;
    std::chrono::duration<double> submit_record_roll_latency_total = 0.0s;

    uint64_t submit_record_wait_count = 0;
    std::chrono::duration<double> submit_record_wait_latency_total = 0.0s;
  } stats;
  seastar::metrics::metric_group metrics;
  void register_metrics();
};

}

