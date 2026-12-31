// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "crimson/os/seastore/segment_manager_group.h"

#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_journal);

namespace crimson::os::seastore {

// 从段末预留空间读取封段信息，交由上层判断是否属于当前段实例。
SegmentManagerGroup::read_segment_tail_ret
SegmentManagerGroup::read_segment_tail(segment_id_t segment)
{
  // 先确认段所属设备已注册，再按设备号借用管理器。
  assert(has_device(segment.device_id()));
  auto& segment_manager = *segment_managers[segment.device_id()];
  // 通过设备的分配式读取接口取得整块对齐的段尾缓冲区。
  return segment_manager.read(
    paddr_t::make_seg_paddr(
      segment,
      // 从段末倒推预留长度，得到段内字节偏移。
      segment_manager.get_segment_size() - get_rounded_tail_length()),
    get_rounded_tail_length()
  ).handle_error(
    // 只透传接口声明的错误，其他错误视为调用约束被破坏。
    read_segment_header_ertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SegmentManagerGroup::read_segment_tail"
    )
  ).safe_then([=, &segment_manager](bufferptr bptr) -> read_segment_tail_ret {
    LOG_PREFIX(SegmentManagerGroup::read_segment_tail);
    DEBUG("segment {} bptr size 0x{:x}", segment, bptr.length());

    segment_tail_t tail;
    bufferlist bl;
    // 将读取结果接入缓冲链供解码器顺序访问。
    bl.push_back(bptr);

    DEBUG("segment {} block crc 0x{:x}",
          segment,
          bl.begin().crc32c(segment_manager.get_block_size(), 0));

    auto bp = bl.cbegin();
    try {
      // 从段尾预留区开头解码，调试输出的校验值不参与此判断。
      decode(tail, bp);
    } catch (ceph::buffer::error &e) {
      DEBUG("segment {} unable to decode tail, skipping -- {}",
            segment, e.what());
      // 有字节但无法解码时报告无有效段尾，与设备读取失败区分。
      return crimson::ct_error::enodata::make();
    }
    DEBUG("segment {} tail {}", segment, tail);
    // 成功结果携带段尾结构，后续仍需与段头核对。
    return read_segment_tail_ret(
      read_segment_tail_ertr::ready_future_marker{},
      tail);
  });
}

// 读取指定物理段的起始块，提取类型和用于恢复顺序的段头。
SegmentManagerGroup::read_segment_header_ret
SegmentManagerGroup::read_segment_header(segment_id_t segment)
{
  // 只有组内设备的段号才能用于索引管理器。
  assert(has_device(segment.device_id()));
  auto& segment_manager = *segment_managers[segment.device_id()];
  // 从段内零偏移读足按块向上取整的头部空间。
  return segment_manager.read(
    paddr_t::make_seg_paddr(segment, 0),
    get_rounded_header_length()
  ).handle_error(
    // 将约定内的读取错误交给扫描方，意外错误触发断言。
    read_segment_header_ertr::pass_further{},
    crimson::ct_error::assert_all(
      "Invalid error in SegmentManagerGroup::read_segment_header"
    )
  ).safe_then([=, &segment_manager](bufferptr bptr) -> read_segment_header_ret {
    LOG_PREFIX(SegmentManagerGroup::read_segment_header);
    DEBUG("segment {} bptr size 0x{:x}", segment, bptr.length());

    segment_header_t header;
    bufferlist bl;
    // 保留首块内容供解码器按盘上格式读取。
    bl.push_back(bptr);

    DEBUG("segment {} block crc 0x{:x}",
          segment,
          bl.begin().crc32c(segment_manager.get_block_size(), 0));

    auto bp = bl.cbegin();
    try {
      // 只解出段头，日志段筛选留给枚举调用方。
      decode(header, bp);
    } catch (ceph::buffer::error &e) {
      DEBUG("segment {} unable to decode header, skipping -- {}",
            segment, e.what());
      // 不能解码的头作为无数据上报，枚举可以跳过该段。
      return crimson::ct_error::enodata::make();
    }
    DEBUG("segment {} header {}", segment, header);
    // 成功时把已解码的头随异步结果返回。
    return read_segment_header_ret(
      read_segment_header_ertr::ready_future_marker{},
      header);
  });
}

// 为分段扫描准备起点和块粒度，兼顾从中间位置续扫。
void SegmentManagerGroup::initialize_cursor(
  scan_valid_records_cursor &cursor)
{
  LOG_PREFIX(SegmentManagerGroup::initialize_cursor);
  // 按游标所在段选择设备，避免使用其他设备的寻址参数。
  assert(has_device(cursor.get_segment_id().device_id()));
  auto& segment_manager =
    *segment_managers[cursor.get_segment_id().device_id()];
  // 仅从段首启动时需要跳过段头，续扫不能重复前移。
  if (cursor.get_segment_offset() == 0) {
    INFO("start to scan segment {}", cursor.get_segment_id());
    // 第一块保留给段头，记录组从其后开始探测。
    cursor.increment_seq(segment_manager.get_block_size());
  }
  // 每轮都刷新块大小，供扫描器检查长度和偏移对齐。
  cursor.block_size = segment_manager.get_block_size();
}

// 将通用扫描器的物理读取路由给对应的分段设备。
SegmentManagerGroup::read_ret
SegmentManagerGroup::read(paddr_t start, size_t len) 
{
  LOG_PREFIX(SegmentManagerGroup::read);
  // 排除未注册的设备，避免通过空槽发起读取。
  assert(has_device(start.get_device_id()));
  auto& segment_manager = *segment_managers[start.get_device_id()];
  TRACE("reading data {}~0x{:x}", start, len);
  // 保留段地址，由具体管理器转换为设备上的字节位置。
  return segment_manager.read(
    start,
    len 
  ).safe_then([](auto bptr) {
    // 成功后移交缓冲区，读取错误沿原通道返回。
    return read_ret(
      read_ertr::ready_future_marker{},
      std::move(bptr)
    );
  });
}

// 枚举组内所有设备的物理段，为日志重放收集候选段头。
SegmentManagerGroup::find_journal_segment_headers_ret
SegmentManagerGroup::find_journal_segment_headers()
{
  // 在两层异步遍历期间同时保留管理器列表和输出向量。
  return seastar::do_with(
    get_segment_managers(),
    find_journal_segment_headers_ret_bare{},
    [this](auto &sms, auto& ret) -> find_journal_segment_headers_ret
  {
    // 逐设备扫描，每台设备都使用自己的段数上限。
    return crimson::do_for_each(sms,
      [this, &ret](SegmentManager *sm)
    {
      LOG_PREFIX(SegmentManagerGroup::find_journal_segment_headers);
      // 保存本轮设备号，供内层异步回调组合完整段号。
      auto device_id = sm->get_device_id();
      auto num_segments = sm->get_num_segments();
      DEBUG("processing {} with {} segments",
            device_id_printer_t{device_id}, num_segments);
      // 从零枚举到段数之前，设备内段号不会跨设备累加。
      return crimson::do_for_each(
        boost::counting_iterator<device_segment_id_t>(0),
        boost::counting_iterator<device_segment_id_t>(num_segments),
        [this, &ret, device_id](device_segment_id_t d_segment_id)
      {
        // 物理身份由设备号与设备内段号共同确定。
        segment_id_t segment_id{device_id, d_segment_id};
        // 等待该段头读取和筛选完成再继续下一段。
        return read_segment_header(segment_id
        ).safe_then([segment_id, &ret](auto &&header) {
          // 只收集日志段，跳过存放独立区间数据的段。
          if (header.get_type() == segment_type_t::JOURNAL) {
            // 保留实际物理段号，便于重放准备阶段与头内编号比对。
            ret.emplace_back(std::make_pair(segment_id, std::move(header)));
          }
        }).handle_error(
          // 不存在的段不产生候选项，继续扫描。
          crimson::ct_error::enoent::handle([](auto) {
            return find_journal_segment_headers_ertr::now();
          }),
          // 头部无法解码也允许跳过，避免未初始化段阻断枚举。
          crimson::ct_error::enodata::handle([](auto) {
            return find_journal_segment_headers_ertr::now();
          }),
          // 介质读取失败必须中止，不能把缺失的日志当作空段。
          crimson::ct_error::input_output_error::pass_further{}
        );
      });
    }).safe_then([&ret]() mutable {
      // 遍历结束后整体移交结果，日志序列排序由重放方完成。
      return find_journal_segment_headers_ret{
        find_journal_segment_headers_ertr::ready_future_marker{},
        std::move(ret)};
    });
  });
}

} // namespace crimson::os::seastore
