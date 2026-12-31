// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "circular_journal_space.h"

#include <fmt/format.h>
#include <fmt/os.h>

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/async_cleaner.h"
#include "crimson/os/seastore/journal/circular_bounded_journal.h"

SET_SUBSYS(seastore_journal);

namespace crimson::os::seastore::journal {

std::ostream &operator<<(std::ostream &out,
    const CircularJournalSpace::cbj_header_t &header)
{
  return out << "cbj_header_t(" 
	     << "dirty_tail=" << header.dirty_tail
	     << ", alloc_tail=" << header.alloc_tail
	     << ", magic=" << header.magic
             << ")";
}

// 构造只绑定设备，直到格式化或回放才有可用的日志头。
CircularJournalSpace::CircularJournalSpace(RBMDevice * device) : device(device) {}
  
// 判断追加后能否让下一写位置仍严格落在环内。
bool CircularJournalSpace::needs_roll(std::size_t length) const {
  // 恰好抵达末端也要提前绕回，写路径不拆分记录组。
  if (length + get_rbm_addr(get_written_to()) >= get_journal_end()) {
    return true;
  }
  return false;
}

// 取设备实际块长供记录编码和头块读写使用。
extent_len_t CircularJournalSpace::get_block_size() const {
  return device->get_block_size();
}

// 绕回只更新内存地址与圈号，不清除旧圈数据。
CircularJournalSpace::roll_ertr::future<> CircularJournalSpace::roll() {
  // 跳过固定头块并保留设备编号。
  paddr_t paddr = convert_abs_addr_to_paddr(
    get_records_start(),
    get_device_id());
  auto seq = get_written_to();
  // 同一物理位置再次使用时用递增圈号区分新旧记录。
  seq.segment_seq++;
  assert(seq.segment_seq < MAX_SEG_SEQ);
  // 一次安装新圈的起始序号，后续提交从这里取基址。
  set_written_to(
    journal_seq_t{seq.segment_seq, paddr});
  return roll_ertr::now();
}

// 在本圈预占完整记录组的字节范围并返回设备写结果。
CircularJournalSpace::write_ertr::future<>
CircularJournalSpace::write(ceph::bufferlist&& to_write) {
  LOG_PREFIX(CircularJournalSpace::write);
  // 首次追加前必须已经建立有效圈号。
  assert(get_written_to().segment_seq != NULL_SEG_SEQ);
  auto encoded_size = to_write.length();
  // 超过可用量意味着上层空间预留失效，此处直接终止。
  if (encoded_size > get_records_available_size()) {
    ceph_abort_msg("should be impossible with EPM reservation");
  }

  // 保留旧地址作为本次写入目标。
  auto target = get_rbm_addr(get_written_to());
  auto new_written_to = target + encoded_size;
  // 提交器应已完成绕回判断，末端不能成为下一写点。
  assert(new_written_to < get_journal_end());
  paddr_t paddr = convert_abs_addr_to_paddr(
    new_written_to,
    get_device_id());
  // 先推进以免并发提交重用这段空间，写失败也不在这里回退。
  set_written_to(
    journal_seq_t{get_written_to().segment_seq, paddr});
  DEBUG("length {}, commit target {}, used_size {}",
        encoded_size, target, get_records_used_size());

  // 将原目标和缓冲链交给设备，允许的写错误向上传递。
  return device_write_bl(target, to_write
  ).handle_error(
    write_ertr::pass_further{},
    crimson::ct_error::assert_all( "Invalid error" )
  );
}

// 用给定种子和设备元数据生成本次格式化的记录标记。
segment_nonce_t calc_new_nonce(
  uint32_t crc,
  unsigned char const *data,
  unsigned length)
{
  // 清除种子最高位后再对输入字节计算校验值。
  crc &= std::numeric_limits<uint32_t>::max() >> 1;
  return ceph_crc32c(crc, data, length);
}

// 新建时写初始头，挂载时沿用扫描恢复的写点。
CircularJournalSpace::open_ret CircularJournalSpace::open(bool is_mkfs) {
  std::ostringstream oss;
  oss << device_id_printer_t{get_device_id()};
  print_name = oss.str();

  // 只有格式化路径可以重置回收边界和记录标记。
  if (is_mkfs) {
    LOG_PREFIX(CircularJournalSpace::open);
    assert(device);
    ceph::bufferlist bl;
    CircularJournalSpace::cbj_header_t head;
    assert(device->get_journal_size());
    // 第零圈从头块之后开始，此时还没有待回放的脏记录。
    head.dirty_tail =
      journal_seq_t{0,
	convert_abs_addr_to_paddr(
	  get_records_start(),
	  device->get_device_id())};
    // 空日志的分配尾和脏尾重合。
    head.alloc_tail = head.dirty_tail;
    auto meta = device->get_meta();
    // 将随机种子与存储实例标识混合，降低误认旧记录的可能。
    head.magic = calc_new_nonce(
      std::rand() % std::numeric_limits<uint32_t>::max(),
      reinterpret_cast<const unsigned char *>(meta.seastore_id.bytes()),
      sizeof(meta.seastore_id.uuid));
    encode(head, bl);
    // 先安装内存头并把写点放在空环起点。
    header = head;
    set_written_to(head.dirty_tail);
    initialized = true;
    DEBUG(
      "initialize header block in CircularJournalSpace length {}, head: {}",
      bl.length(), header);
    // 等待初始头块写入成功才向提交器返回可写序号。
    co_await write_header(
    ).handle_error(
      open_ertr::pass_further{},
      crimson::ct_error::assert_all(
        "Invalid error write_header"
      )
    );

    co_return get_written_to();
  }
  // 普通打开依赖先前回放已加载头块，不再从设备重读。
  ceph_assert(initialized);
  // 圈号仍为空时补成首圈，保留已有物理偏移。
  if (written_to.segment_seq == NULL_SEG_SEQ) {
    written_to.segment_seq = 0;
  }
  co_return get_written_to();
}

// 编码当前头副本，校验范围不含块内剩余空间。
ceph::bufferlist CircularJournalSpace::encode_header()
{
  bufferlist bl;
  encode(header, bl);
  // 没有端到端保护时在编码字段后预留校验位。
  if (!device->is_end_to_end_data_protection()) {
    auto header_crc_filler = bl.append_hole(sizeof(checksum_t));
    auto bliter = bl.cbegin();
    // 从头起仅覆盖固定编码长度，读取时使用相同初值。
    auto header_crc = bliter.crc32c(
      ceph::encoded_sizeof_bounded<cbj_header_t>(),
      -1);
    ceph_le32 header_crc_le;
    header_crc_le = header_crc;
    // 按小端字节序把结果填入预留位置。
    header_crc_filler.copy_in(
      sizeof(checksum_t),
      reinterpret_cast<const char *>(&header_crc_le));
  }
  return bl;
}

// 将已对齐的记录组作为一次向量写交给随机块设备。
CircularJournalSpace::submit_ertr::future<>
CircularJournalSpace::device_write_bl(
    rbm_abs_addr offset, bufferlist &bl)
{
  LOG_PREFIX(CircularJournalSpace::device_write_bl);
  auto length = bl.length();
  // 终点等于日志末端也拒绝，调用者必须先安排绕回。
  if (offset + length >= get_journal_end()) {
    co_return co_await submit_ertr::future<>(crimson::ct_error::erange::make());
  }
  DEBUG(
    "overwrite in CircularJournalSpace, offset {}, length {}",
    offset,
    length);
  // Hand the block-aligned record straight to writev: the SPDK driver routes it
  // through do_writev (sector-aligned DMA data extents go zero-copy, only the
  // sub-sector metadata is coalesced), and the kernel driver issues a vectored
  // dma_write. Gathering into one buffer here would memcpy the whole record and
  // defeat that.
  // 等待设备完成并向上转交提交接口认可的错误。
  co_await device->writev(offset, bl
  ).handle_error(
    submit_ertr::pass_further{},
    crimson::ct_error::assert_all( "Invalid error device->writev" )
  );
}

// 从单个头块恢复两条尾序号和格式化标记。
CircularJournalSpace::read_header_ret
CircularJournalSpace::read_header()
{
  LOG_PREFIX(CircularJournalSpace::read_header);
  assert(device);
  // 按设备块长申请读缓冲，避免把后面的记录读入头部。
  auto bptr = bufferptr(device->alloc_io_buffer(
			device->get_block_size()));
  DEBUG("reading {}", device->get_shard_journal_start());
  // 各分片从各自的日志起点取头。
  co_await device->read(device->get_shard_journal_start(), bptr);
  
  bufferlist bl;
  bl.append(bptr);
  auto bp = bl.cbegin();
  cbj_header_t cbj_header;
  bool decode_failed = false;
  try {
    // 先解码版本化字段，再按设备能力决定是否验证附加校验和。
    decode(cbj_header, bp);
  } catch (ceph::buffer::error &e) {
    ERROR("unable to read header block");
    decode_failed = true;
  }
  // 头格式无法解析时返回未找到错误，区别于校验值不符。
  if (decode_failed) {
    co_return co_await read_header_ret(crimson::ct_error::enoent::make());
  }
  // 只有写端会附带软件校验和的设备才读取该字段。
  if (!device->is_end_to_end_data_protection()) {
    auto bliter = bl.cbegin();
    auto test_crc = bliter.crc32c(
      ceph::encoded_sizeof_bounded<cbj_header_t>(),
      -1);
    ceph_le32 recorded_crc_le;
    // 校验计算已将迭代器移到紧随头字段的小端校验值。
    decode(recorded_crc_le, bliter);
    uint32_t recorded_crc = recorded_crc_le;
    // 校验不符返回空可选值，不进入上层的类型化错误分支。
    if (test_crc != recorded_crc) {
      ERROR("error, header crc mismatch.");
      co_return std::nullopt;
    }
  }
  // 成功时连同原始块返回，缓冲区随结果保留。
  co_return std::make_pair(cbj_header, bl);
}

// 将当前两条尾和标记写入本分片的固定头块。
CircularJournalSpace::submit_ertr::future<>
CircularJournalSpace::write_header()
{
  LOG_PREFIX(CircularJournalSpace::write_header);
  // 在发起异步写之前生成本次头内容的快照。
  ceph::bufferlist bl = encode_header();
  ceph_assert(bl.length() <= get_block_size());
  DEBUG(
    "sync header of CircularJournalSpace, length {}",
    bl.length());
  assert(device);
  auto iter = bl.begin();
  assert(bl.length() < get_block_size());
  // 申请整块缓冲，只复制已编码的头部字节。
  bufferptr bp = bufferptr(device->alloc_io_buffer(get_block_size()));
  iter.copy(bl.length(), bp.c_str());
  // 移交整块并等待设备写完成，允许的错误交给各调用路径处理。
  co_await device->write(device->get_shard_journal_start(), std::move(bp)
  ).handle_error(
    submit_ertr::pass_further{},
    crimson::ct_error::assert_all( "Invalid error device->write" )
  );
}

}
