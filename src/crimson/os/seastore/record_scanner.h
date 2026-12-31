// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/os/seastore/segment_manager.h"


namespace crimson::os::seastore {

// 共用按记录组扫描的状态机，具体布局提供读取和边界规则。
class RecordScanner {
public:
  // 沿用设备读取错误，保留介质故障和非法范围的区别。
  using read_ertr = SegmentManager::read_ertr;
  // 扫描和消费回调通过同一错误集合中止遍历。
  using scan_valid_records_ertr = read_ertr;
  // 完成结果不携带用量，续扫位置与待处理队列保留在游标中。
  using scan_valid_records_ret = scan_valid_records_ertr::future<>;
  // 处理者按值取得位置，借用队首的组头和元数据直到异步结果完成。
  using found_record_handler_t = std::function<
    scan_valid_records_ertr::future<>(
      record_locator_t record_locator,
      // callee may assume header and bl will remain valid until
      // returned future resolves
      const record_group_header_t &header,
      const bufferlist &mdbuf)>;
  // 按已交付记录组的字节数控制本轮扫描，预算只在外层轮次结束时检查。
  scan_valid_records_ret scan_valid_records(
    scan_valid_records_cursor &cursor, ///< [in, out] cursor, updated during call
    segment_nonce_t nonce,             ///< [in] nonce for segment
    size_t budget,                     ///< [in] max budget to use
    found_record_handler_t &handler    ///< [in] handler for records
  ); ///< @return used budget

  // 取出与当前后端结束边界使用同一坐标系的字节偏移。
  device_off_t get_segment_off(paddr_t addr) const {
    // 分段地址只比较段内位置，不叠加设备上的段起点。
    if (addr.is_absolute_segmented()) {
      auto& seg_addr = addr.as_seg_paddr();
      return seg_addr.get_segment_off();
    }
    // 其余输入必须是绝对随机块地址，不能用记录相对地址做边界检查。
    assert(addr.is_absolute_random_block());
    auto& blk_addr = addr.as_blk_paddr();
    // 环形日志直接使用设备字节偏移。
    return blk_addr.get_device_off();
  }

protected:
  // 读取失败沿错误通道上报，区别于正常找到有效记录末尾。
  /// read record metadata for record starting at start
  using read_validate_record_metadata_ertr = read_ertr;
  // 有值时同时保留已解码的组头和供后续解析的完整元数据。
  using read_validate_record_metadata_ret =
    read_validate_record_metadata_ertr::future<
      std::optional<std::pair<record_group_header_t, bufferlist>>
    >;
  // 从游标位置读取并校验组头，调用者决定是否将结果入队。
  read_validate_record_metadata_ret read_validate_record_metadata(
    scan_valid_records_cursor &cursor,
    segment_nonce_t nonce);

  // 尾部数据读取失败直接传播，校验不符则返回布尔假。
  /// read and validate data
  using read_validate_data_ertr = read_ertr;
  using read_validate_data_ret = read_validate_data_ertr::future<bool>;
  // 依据组头跳过元数据并读取数据区，异步期间组头必须有效。
  read_validate_data_ret read_validate_data(
    paddr_t record_base,
    const record_group_header_t &header  ///< caller must ensure lifetime through
                                         ///  future resolution
  );

  // 允许环形布局排除其他轮次留下的记录，返回真表示当前头不可采用。
  virtual bool is_record_segment_seq_invalid(scan_valid_records_cursor &cursor,
    record_group_header_t &h) = 0;

  // 返回可读范围的结束偏移，恰好读到边界仍合法。
  virtual int64_t get_segment_end_offset(paddr_t addr) = 0;

  // 异步读取完成后把缓冲区随结果交给扫描器。
  using read_ret = read_ertr::future<bufferptr>;
  // 具体后端负责解释物理起点并读取指定字节数。
  virtual read_ret read(paddr_t start, size_t len) = 0;

  // 处理者失败沿扫描错误通道传递，队首不会在失败路径弹出。
  using consume_record_group_ertr = scan_valid_records_ertr;
  // 为队首构造位置并累计预算，等待处理成功后才移除该组。
  consume_record_group_ertr::future<> consume_next_records(
      scan_valid_records_cursor& cursor,
      found_record_handler_t& handler,
      std::size_t& budget_used);

  // 由布局实现设置块大小并处理初始保留区域。
  virtual void initialize_cursor(scan_valid_records_cursor &cursor) = 0;

  // 派生扫描器负责自身持有的设备或日志资源。
  virtual ~RecordScanner() {}

};

}
