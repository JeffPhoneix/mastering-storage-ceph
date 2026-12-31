// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "crimson/os/seastore/record_scanner.h"

#include "crimson/os/seastore/logging.h"

SET_SUBSYS(seastore_journal);

namespace crimson::os::seastore {

// 先借后续组头确认可消费的记录，无法继续读头时再校验剩余数据。
RecordScanner::scan_valid_records_ret
RecordScanner::scan_valid_records(
  scan_valid_records_cursor &cursor,
  segment_nonce_t nonce,
  size_t budget,
  found_record_handler_t &handler)
{
  LOG_PREFIX(RecordScanner::scan_valid_records);
  // 用具体后端的寻址规则初始化或续用调用者的游标。
  initialize_cursor(cursor);
  DEBUG("starting at {}, budget=0x{:x}", cursor, budget);
  // 每次调用单独累计消费字节数，跨异步轮次保持计数地址稳定。
  auto retref = std::make_unique<size_t>(0);
  auto &budget_used = *retref;
  // 每轮尝试读取一个组头或校验一个尾部组，错误直接终止循环。
  return crimson::repeat(
    [=, &cursor, &budget_used, &handler, this]() mutable
    -> scan_valid_records_ertr::future<seastar::stop_iteration> {
      return [=, &handler, &cursor, &budget_used, this] {
	// 仍可能找到下一组头时优先读取元数据，暂不读整组数据。
	if (!cursor.last_valid_header_found) {
	  // 用本次段标识排除物理空间上一次使用时留下的记录。
	  return read_validate_record_metadata(cursor, nonce
	  ).safe_then([=, &cursor](auto md) {
	    // 空结果表示已到有效头的末尾，底层读错误不会进入此分支。
	    if (!md) {
	      // 停止向后探测组头，保留已经排队但尚未消费的组。
	      cursor.last_valid_header_found = true;
	      // 只有队列也为空才算扫描完成，否则还需处理尾部。
	      if (cursor.is_complete()) {
	        INFO("complete at {}, invalid record group metadata",
                     cursor);
	      } else {
	        DEBUG("found invalid record group metadata at {}, "
	              "processing {} pending record groups",
	              cursor.seq,
	              cursor.pending_record_groups.size());
	      }
	      return scan_valid_records_ertr::now();
	    } else {
	      // 取出已验证的组头及完整元数据，供异步处理者借用。
	      auto& [header, md_bl] = *md;
	      DEBUG("found valid {} at {}", header, cursor.seq);
	      // 入队时保存原起点、更新提交边界，并按整组长度前移游标。
	      cursor.emplace_record_group(header, std::move(md_bl));
	      return scan_valid_records_ertr::now();
	    }
	  }).safe_then([=, &cursor, &budget_used, &handler, this] {
	    DEBUG("processing committed record groups until {}, {} pending",
		  cursor.last_committed,
		  cursor.pending_record_groups.size());
	    // 一轮内连续消费提交边界允许的队首，期间不单独检查预算。
	    return crimson::repeat(
	      [=, &budget_used, &cursor, &handler, this] {
		// 没有待处理组时结束内层循环，交由外层判断是否已到末尾。
		if (cursor.pending_record_groups.empty()) {
		  /* This is only possible if the segment is empty.
		   * A record's last_commited must be prior to its own
		   * location since it itself cannot yet have been committed
		   * at its own time of submission.  Thus, the most recently
		   * read record must always fall after cursor.last_committed */
		  return scan_valid_records_ertr::make_ready_future<
		    seastar::stop_iteration>(seastar::stop_iteration::yes);
		}
		// 按发现顺序检查最早的组，不能先越过它处理后面的组。
		auto &next = cursor.pending_record_groups.front();
		// 用当前序列号和队首保存的起点恢复该组的日志位置。
		journal_seq_t next_seq = {cursor.seq.segment_seq, next.offset};
		// 边界为空或组起点严格晚于边界时先保留该组，相等时仍会消费。
		if (cursor.last_committed == JOURNAL_SEQ_NULL ||
		    next_seq > cursor.last_committed) {
		  return scan_valid_records_ertr::make_ready_future<
		    seastar::stop_iteration>(seastar::stop_iteration::yes);
		}
		// 这条路径直接交付元数据，无需再读该组数据做尾部校验。
		return consume_next_records(cursor, handler, budget_used
		).safe_then([] {
		  // 处理成功后继续检查下一队首是否也已到达提交边界。
		  return scan_valid_records_ertr::make_ready_future<
		    seastar::stop_iteration>(seastar::stop_iteration::no);
		});
	      });
	  });
	} else {
	  // 已停止读头且扫描尚未结束，此时必须还有待校验的组。
	  assert(!cursor.pending_record_groups.empty());
	  auto &next = cursor.pending_record_groups.front();
	  // 没有更新的组头提供提交信息，逐组读取实际数据验证完整性。
	  return read_validate_data(next.offset, next.header
	  ).safe_then([this, FNAME, &budget_used, &cursor, &handler, &next](auto valid) {
	    // 数据校验不符即截断有效前缀，读取异常则通过错误通道退出。
	    if (!valid) {
	      INFO("complete at {}, invalid record group data at {}, {}",
		   cursor, next.offset, next.header);
	      // 连同失败组一起丢弃其后所有待处理组，避免跨过损坏位置重放。
	      cursor.pending_record_groups.clear();
	      return scan_valid_records_ertr::now();
	    }
            // 数据校验通过后复用同一交付和出队流程。
            return consume_next_records(cursor, handler, budget_used);
	  });
	}
      }().safe_then([=, &budget_used, &cursor] {
	// 每轮结束才比较消费量，所以即使预算为零也可能已做过读取。
	if (cursor.is_complete() || budget_used >= budget) {
	  DEBUG("finish at {}, budget_used=0x{:x}, budget=0x{:x}",
                cursor, budget_used, budget);
	  return seastar::stop_iteration::yes;
	} else {
	  // 预算尚有余额且未到末尾，沿更新后的游标继续。
	  return seastar::stop_iteration::no;
	}
      });
    // 捕获计数对象使循环引用始终有效，成功结果本身不返回字节数。
    }).safe_then([retref=std::move(retref)] {
      return scan_valid_records_ertr::make_ready_future();
    });
}

// 分两步读取元数据，先用首块确定长度再按需补齐其余块。
RecordScanner::read_validate_record_metadata_ret
RecordScanner::read_validate_record_metadata(
  scan_valid_records_cursor &cursor,
  segment_nonce_t nonce)
{
  LOG_PREFIX(RecordScanner::read_validate_record_metadata);
  // 固定当前组头的物理起点和本次扫描的块字节数。
  paddr_t start = cursor.seq.offset;
  auto block_size = cursor.get_block_size();
  // 连一个完整首块都放不下时正常结束探测，不发越界读取。
  if (get_segment_off(cursor.seq.offset) + block_size > get_segment_end_offset(cursor.seq.offset)) {
    DEBUG("failed -- record group header block {}~0x{:x} > segment_size 0x{:x}",
      start, block_size, get_segment_end_offset(cursor.seq.offset));
    return read_validate_record_metadata_ret(
      read_validate_record_metadata_ertr::ready_future_marker{},
      std::nullopt);
  }
  TRACE("reading record group header block {}~0x{:x}", start, block_size);
  // 只读首块，等头部给出可信范围后才决定后续读取长度。
  return read(start, block_size
  ).safe_then([this, FNAME, nonce, block_size, &cursor](bufferptr bptr)
              -> read_validate_record_metadata_ret {
    bufferlist bl;
    // 将首块接入缓冲链，后续校验仍需这些原始字节。
    bl.append(bptr);
    // 解码组头并核对段标识，防止复用区间内的旧头被接受。
    auto maybe_header = try_decode_records_header(bl, nonce);
    // 解码失败或标识不符以空结果表示有效记录结束。
    if (!maybe_header.has_value()) {
      return read_validate_record_metadata_ret(
        read_validate_record_metadata_ertr::ready_future_marker{},
        std::nullopt);
    }

    auto& header = *maybe_header;
    // 元数据至少占一块，元数据和数据的字节数都须为整块。
    if (header.mdlength < block_size ||
        header.mdlength % block_size != 0 ||
        header.dlength % block_size != 0 ||
	// 非空提交位置还必须落在块边界。
	(header.committed_to != JOURNAL_SEQ_NULL &&
	get_segment_off(header.committed_to.offset) %
	cursor.get_block_size() != 0) ||
	// 以当前起点加两部分长度检查整组是否越过后端结束位置。
	(get_segment_off(cursor.seq.offset) + header.mdlength + header.dlength >
	get_segment_end_offset(cursor.seq.offset))) {
      ERROR("failed, invalid record group header {}", header);
      // 已解码头的几何字段非法时报告 I/O 错误，不能静默截断。
      return crimson::ct_error::input_output_error::make();
    }

    // 由具体布局识别无效序列，命中时不再向后读取。
    if (is_record_segment_seq_invalid(cursor, header)) {
      return read_validate_record_metadata_ret(
        read_validate_record_metadata_ertr::ready_future_marker{},
        std::nullopt);
    }

    // 元数据恰占首块时直接交给下方统一校验。
    if (header.mdlength == block_size) {
      return read_validate_record_metadata_ret(
        read_validate_record_metadata_ertr::ready_future_marker{},
        std::make_pair(std::move(header), std::move(bl))
      );
    }

    // 从下一块开始只补读元数据缺少的字节，避开实际数据区。
    paddr_t rest_start = cursor.seq.offset.add_offset(block_size);
    auto rest_len = header.mdlength - block_size;
    TRACE("reading record group header rest {}~0x{:x}", rest_start, rest_len);
    // 补读期间由回调保管已解码的头及首块。
    return read(rest_start, rest_len
    ).safe_then([header=std::move(header), bl=std::move(bl)
                ](auto&& bptail) mutable {
      // 按原顺序拼合两次读取，恢复校验覆盖的完整范围。
      bl.push_back(bptail);
      return read_validate_record_metadata_ret(
        read_validate_record_metadata_ertr::ready_future_marker{},
        std::make_pair(std::move(header), std::move(bl)));
    });
  }).safe_then([](auto p) {
    // 对完整元数据核验校验和，只有通过才允许进入待处理队列。
    if (p && validate_records_metadata(p->second)) {
      return read_validate_record_metadata_ret(
        read_validate_record_metadata_ertr::ready_future_marker{},
        std::move(*p)
      );
    } else {
      // 空候选和元数据校验不符都终止继续探测，区别于读取失败。
      return read_validate_record_metadata_ret(
        read_validate_record_metadata_ertr::ready_future_marker{},
        std::nullopt);
    }
  });

}

// 单独验证缺少后续提交依据的记录组数据。
RecordScanner::read_validate_data_ret RecordScanner::read_validate_data(
  paddr_t record_base,
  const record_group_header_t &header)
{
  LOG_PREFIX(RecordScanner::read_validate_data);
  // 在组起点上跳过全部元数据，得到数据区首字节地址。
  auto data_addr = record_base.add_offset(header.mdlength);
  TRACE("reading record group data blocks {}~0x{:x}", data_addr, header.dlength);
  // 严格按组头声明的字节数读取，队首在回调完成前仍保留组头。
  return read(
    data_addr,
    header.dlength
  ).safe_then([=, &header](auto bptr) {
    bufferlist bl;
    bl.append(bptr);
    // 将实际数据的校验和与头中保存的值比较，结果决定尾部是否截断。
    return validate_records_data(header, bl);
  });
}

// 消费最早待处理组，保持组头和缓冲链活到处理者完成。
RecordScanner::consume_record_group_ertr::future<>
RecordScanner::consume_next_records(
  scan_valid_records_cursor& cursor,
  found_record_handler_t& handler,
  std::size_t& budget_used)
{
  LOG_PREFIX(RecordScanner::consume_next_records);
  // 借用队首，游标当前读位置可能已经领先多个组。
  auto& next = cursor.pending_record_groups.front();
  // 预算按整组占用计费，包括元数据和数据两部分。
  auto total_length = next.header.dlength + next.header.mdlength;
  // 先记入本次调用的累计量，回调失败会中止本轮扫描。
  budget_used += total_length;
  // 构造同时包含数据基址和整组写入范围的位置描述。
  auto locator = record_locator_t{
    // 记录相对地址以跳过元数据后的数据起点为基准。
    next.offset.add_offset(next.header.mdlength),
    write_result_t{
      // 写入序列仍从组头开始，配合总长度可还原组末位置。
      journal_seq_t{
        cursor.seq.segment_seq,
        next.offset
      },
      total_length
    }
  };
  DEBUG("processing {} at {}, budget_used=0x{:x}",
        next.header, locator, budget_used);
  // 将位置、组头和元数据交给异步处理者，等待其完成。
  return handler(
    locator,
    next.header,
    next.mdbuffer
  ).safe_then([FNAME, &cursor] {
    // 仅成功回调会增加已消费计数并出队，失败时保留队首。
    cursor.pop_record_group();
    // 读头已停止且最后一个待处理组也已移除时才完成。
    if (cursor.is_complete()) {
      INFO("complete at {}, no more record group", cursor);
    }
  });
}

}
