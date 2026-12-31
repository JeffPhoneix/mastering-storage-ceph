// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>

#include "crimson/os/seastore/ordering_handle.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/segment_seq_allocator.h"
#include "crimson/os/seastore/cached_extent.h"

namespace crimson::os::seastore {

namespace random_block_device {
class RBMDevice;
}

class SegmentManagerGroup;
class SegmentProvider;
class JournalTrimmer;

// 统一分段与环形日志的写入排序、启动重放及裁剪边界访问。
class Journal {
public:
  // 事务完成回调通过该对象推进日志头和两条保留边界。
  virtual JournalTrimmer &get_trimmer() = 0;

  // 返回日志写入器的统计快照。
  virtual writer_stats_t get_writer_stats() const = 0;

  // 初建日志可能因底层写入失败而无法建立起始位置。
  /**
   * initializes journal for mkfs writes -- must run prior to calls
   * to submit_record.
   */
  using open_for_mkfs_ertr = crimson::errorator<
    crimson::ct_error::input_output_error
    >;
  // 打开成功时返回日志序列，供上层初始化写入位置。
  using open_for_mkfs_ret = open_for_mkfs_ertr::future<journal_seq_t>;
  // 格式化走新建路径，完成前不能提交第一条记录。
  virtual open_for_mkfs_ret open_for_mkfs() = 0;

  // 已有日志的打开与初建共享结果类型和 I/O 错误。
  /**
   * initializes journal for new writes -- must run prior to calls
   * to submit_record.  Should be called after replay if not a new
   * Journal.
   */
  using open_for_mount_ertr = open_for_mkfs_ertr;
  using open_for_mount_ret = open_for_mkfs_ret;
  // 挂载先恢复旧记录，再取得后续追加位置。
  virtual open_for_mount_ret open_for_mount() = 0;

  // 关闭日志时仍可能收到在途写入的 I/O 错误。
  /// close journal
  using close_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 等待具体日志结束写入并释放所用资源。
  virtual close_ertr::future<> close() = 0;

  // 提交接口区分请求范围问题和实际写入失败。
  /**
   * submit_record
   *
   * write record with the ordering handle
   */
  using submit_record_ertr = crimson::errorator<
    crimson::ct_error::erange,
    crimson::ct_error::input_output_error
    >;
  // 回调接收记录数据基址与写入范围，事务管理器据此完成缓存提交。
  using on_submission_func_t = std::function<
    void(record_locator_t)>;
  // 移交记录与回调，借用事务排序句柄直到日志完成有序收尾。
  virtual submit_record_ertr::future<> submit_record(
    record_t &&record,
    OrderingHandle &handle,
    transaction_type_t t_src,
    on_submission_func_t &&on_submission) = 0;

  // 冲刷使用与提交相同的流水线阶段和锁，避免越过先前的写入。
  /**
   * flush
   *
   * Wait for all outstanding IOs on handle to commit.
   * Note, flush() machinery must go through the same pipeline
   * stages and locks as submit_record.
   */
  virtual seastar::future<> flush(OrderingHandle &handle) = 0;

  // 由事务管理器注入共享写流水线，日志只保存借用关系。
  /// sets write pipeline reference
  virtual void set_write_pipeline(WritePipeline *_write_pipeline) = 0;

  // 恢复保留设备读取的地址、范围及 I/O 错误供上层处理。
  /**
   * Read deltas and pass to delta_handler
   *
   * record_block_start (argument to delta_handler) is the start of the
   * of the first block in the record
   */
  using replay_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enoent,
    crimson::ct_error::erange>;
  // 重放通过回调逐条交付增量，最终结果只表示遍历是否成功。
  using replay_ret = replay_ertr::future<>;
  // 回调结合两条尾界决定是否应用，返回应用标志与可能为空的缓存区间引用。
  using delta_handler_t = std::function<
    replay_ertr::future<std::pair<bool, CachedExtentRef>>(
      const record_locator_t&,
      const delta_info_t&,
      const journal_seq_t&, // dirty_tail
      const journal_seq_t&, // alloc_tail
      sea_time_point modify_time)>;
  // 由后端确定有效记录顺序，再将增量交给恢复逻辑。
  virtual replay_ret replay(
    delta_handler_t &&delta_handler) = 0;

  // 允许事务管理器通过统一接口销毁选中的日志。
  virtual ~Journal() {}

  // 返回实际日志后端，有缓存层时可与数据设备后端不同。
  virtual backend_type_t get_type() = 0;

  // 供调用者判断该日志路径是否需要计算校验值。
  virtual bool is_checksum_needed() = 0; 

  // 返回单条记录编码后的字节上限，包含编码开销。
  /// largest encoded record the journal accepts
  virtual extent_len_t get_max_write_length() const = 0;

protected:
  // 按物理起点记录最近扫描到的清除位置，查找时使用精确键。
  using alloc_map_t = std::map<paddr_t, journal_seq_t>;
  // 预扫描与正式重放使用相同的错误传播路径。
  using scan_alloc_map_ertr = replay_ertr;
  using scan_alloc_map_ret = scan_alloc_map_ertr::future<alloc_map_t>;
  // 构建过滤旧增量所需的清除索引，不直接释放设备空间。
  scan_alloc_map_ret scan_alloc_map();

  // 内部遍历回调只接收位置、增量和时间，无需返回缓存对象。
  using scan_delta_handler_t = std::function<
    replay_ertr::future<bool>(
      const record_locator_t&,
      const delta_info_t&,
      sea_time_point modify_time)>;
  // 从给定日志尾界开始，按具体布局扫描有效记录中的增量。
  virtual replay_ret scan_valid_record_delta(
    scan_delta_handler_t &&delta_handler,
    journal_seq_t tail) = 0;

  // 脏区间仍依赖的日志位置限制可裁剪范围。
  virtual journal_seq_t get_dirty_tail() const = 0;
  // 分配信息另有保留边界，恢复时两者取早。
  virtual journal_seq_t get_alloc_tail() const = 0;
};
// 事务管理器独占选定的日志实例。
using JournalRef = std::unique_ptr<Journal>;

namespace journal {

// 以段提供者为存储来源，允许按数据层需求开启启动预扫。
JournalRef make_segmented(
  store_index_t store_index,
  SegmentProvider &provider,
  JournalTrimmer &trimmer,
  bool scan_alloc_on_boot);

// 以随机块设备为存储来源，使用固定范围内循环推进的日志。
JournalRef make_circularbounded(
  store_index_t store_index,
  JournalTrimmer &trimmer,
  crimson::os::seastore::random_block_device::RBMDevice* device,
  std::string path);

}

}
