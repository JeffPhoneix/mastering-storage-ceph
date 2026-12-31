// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#pragma once

#include <optional>
#include <seastar/core/circular_buffer.hh>
#include <seastar/core/metrics.hh>
#include <seastar/core/shared_future.hh>

#include "include/buffer.h"

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/journal.h"
#include "crimson/os/seastore/random_block_manager.h"
#include "crimson/os/seastore/random_block_manager/rbm_device.h"
#include "crimson/os/seastore/journal/record_submitter.h"
#include "crimson/os/seastore/async_cleaner.h"

namespace crimson::os::seastore {
  class SegmentProvider;
  class JournalTrimmer;
}

namespace crimson::os::seastore::journal {

class CircularBoundedJournal;
// 在随机块设备的固定日志区内分配连续写入位置，绕回时只换圈号。
class CircularJournalSpace : public JournalAllocator {

 public:
  // 打开时从设备编号生成名称，供共享提交器区分写入目标。
  const std::string& get_name() const final {
    return print_name;
  }

  // 记录组编码按底层设备块大小对齐。
  extent_len_t get_block_size() const final;

  // 此处只检查设备指针，挂载是否完成另由打开路径核验。
  bool can_write() const final {
    return (device != nullptr);
  }

  // 同一次格式化的各圈共用头块标记，圈次另由日志序号区分。
  segment_nonce_t get_nonce() const final {
    return header.magic;
  }

  // 按整个记录组的编码字节数判断本圈能否容纳。
  bool needs_roll(std::size_t length) const final;

  // 跳过本圈余量，把下一写位置切到记录区首块。
  roll_ertr::future<> roll() final;

  // 返回已分配空间的末端，在途写也计入其中。
  journal_seq_t get_written_to() const final {
    return written_to;
  }

  // 接管编码结果并在发起设备写之前推进位置。
  write_ertr::future<> write(ceph::bufferlist&& to_write) final;

  // 环形区没有需要汇总修改时间的段尾。
  void update_modify_time(record_t& record) final {}

  // 关闭时先把内存中的两个回收边界写回头块。
  close_ertr::future<> close() final {
    return write_header(
    ).safe_then([this]() -> close_ertr::future<> {
      // 仅在头块写成功后撤销初始化状态。
      initialized = false;
      return close_ertr::now();
    }).handle_error(
      Journal::open_for_mount_ertr::pass_further{},
      crimson::ct_error::assert_all(
	"Invalid error write_header"
      )
    );
  }

  // 格式化建立新头，普通挂载复用回放确定的位置。
  open_ret open(bool is_mkfs) final;

 public:
  // 设备由外部管理，日志区只借用它进行块读写。
  CircularJournalSpace(RBMDevice * device);

  struct cbj_header_t;
  // 记录写和头块写沿用日志提交的错误集合。
  using submit_ertr = Journal::submit_record_ertr;
  /*
   * device_write_bl
   *
   * @param device address to write
   * @param bufferlist to write
   *
   */
  // 按设备绝对字节位置写出整个缓冲链，越界返回范围错误。
  submit_ertr::future<>
  device_write_bl(rbm_abs_addr offset, ceph::bufferlist &bl);

  // 读取既可能遇到设备错误，也可能找不到可解码的头。
  using read_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enoent,
    crimson::ct_error::erange>;
  using read_header_ertr = read_ertr;
  // 有值时同时保留解码后的字段和原始头块，校验不符时返回空值。
  using read_header_ret = read_header_ertr::future<
	std::optional<std::pair<cbj_header_t, bufferlist>>
	>;
  /*
   * read_header
   *
   * read header block from given absolute address
   *
   * @param absolute address
   *
   */
  // 从当前分片的日志起点读取一个块。
  read_header_ret read_header();

  // 按设备保护能力决定是否在字段后附加校验和。
  ceph::bufferlist encode_header();

  // 用单块写入替换分片日志头。
  submit_ertr::future<> write_header();


  /**
   * CircularBoundedJournal structure
   *
   * +-------------------------------------------------------+
   * |   header    | record | record | record | record | ... |
   * +-------------------------------------------------------+
   *               ^-----------block aligned-----------------^
   * <----fixed---->
   */

  // 头块只保存恢复边界和标记，下一写位置由扫描重建。
  struct cbj_header_t {
    // start offset of CircularBoundedJournal in the device
    // 脏区间回放的起始序号，同时参与环内用量计算。
    journal_seq_t dirty_tail;
    // 分配信息的回放边界可与脏区间边界独立推进。
    journal_seq_t alloc_tail;
    // 新建日志时生成，扫描时据此筛除其他格式化周期的记录。
    segment_nonce_t magic;

    // 读写共用版本一的字段顺序，附加校验和在此编码之外。
    DENC(cbj_header_t, v, p) {
      DENC_START(1, 1, p);
      denc(v.dirty_tail, p);
      denc(v.alloc_tail, p);
      denc(v.magic, p);
      DENC_FINISH(p);
    }
  };

  /**
   *
   * Write position for CircularBoundedJournal
   *
   * | written to rbm |    written length to CircularBoundedJournal    | new write |
   * ----------------->------------------------------------------------>
   *                  ^      	                                       ^
   *            applied_to                                        written_to
   *
   */

  // 取设备字节地址时丢弃圈号，比较先后仍须使用完整序号。
  rbm_abs_addr get_rbm_addr(journal_seq_t seq) const {
    return convert_paddr_to_abs_addr(seq.offset);
  }
  // 回放和追加共用此入口，写指针必须落在记录区的半开区间内。
  void set_written_to(journal_seq_t seq) {
    [[maybe_unused]] rbm_abs_addr addr = convert_paddr_to_abs_addr(seq.offset);
    assert(addr >= get_records_start());
    assert(addr < get_journal_end());
    written_to = seq;
  }
  // 将绝对偏移还原为物理地址时需要所属设备编号。
  device_id_t get_device_id() const {
    return device->get_device_id();
  }

  // 读取头副本中的脏数据边界，可能尚未同步最新事务进度。
  journal_seq_t get_dirty_tail() const {
    return header.dirty_tail;
  }
  // 读取头副本中分配信息的保留起点。
  journal_seq_t get_alloc_tail() const {
    return header.alloc_tail;
  }

  /* 
    Size-related interfaces
     +---------------------------------------------------------+
     |   header      | record | record | record | record | ... | 
     +---------------------------------------------------------+
     ^               ^                                         ^
     |               |                                         |
   get_journal_start |                                     get_journal_end
              get_records_start
                     <-- get_records_total_size + block_size -->
     <--------------- get_journal_size ------------------------>
  */

  // 沿环从脏尾量到下一写位置，结果以字节计。
  size_t get_records_used_size() const {
    auto rbm_written_to = get_rbm_addr(get_written_to());
    auto rbm_tail = get_rbm_addr(get_dirty_tail());
    // 写地址较小时补上整个记录区跨度，包含容量计算扣留的一块。
    return rbm_written_to >= rbm_tail ?
      rbm_written_to - rbm_tail :
      rbm_written_to + get_records_total_size() + get_block_size()
      - rbm_tail;
  }
  // 可用容量扣除头块和一个保留块，使空环与满环能按地址区分。
  size_t get_records_total_size() const {
    assert(device);
    // a block is for header and a block is reserved to denote the end
    return device->get_journal_size() - (2 * get_block_size());
  }
  // 首个记录紧邻分片头块，绕回也从这里开始。
  rbm_abs_addr get_records_start() const {
    assert(device);
    return device->get_shard_journal_start() + get_block_size();
  }
  // 剩余字节分布在环上，单次追加还要检查末端边界。
  size_t get_records_available_size() const {
    return get_records_total_size() - get_records_used_size();
  }
  // 对指定字节数额外检查可能需要绕回的情形。
  bool is_available_size(uint64_t size) {
    auto rbm_written_to = get_rbm_addr(get_written_to());
    auto rbm_tail = get_rbm_addr(get_dirty_tail());
    // 写点在脏尾之后且尾部放不下时，还会比较已用量减去尾部余量的差值。
    if (rbm_written_to > rbm_tail && 
	(get_journal_end() - rbm_written_to) < size &&
	size > (get_records_used_size() - 
	(get_journal_end() - rbm_written_to))) {
      return false;
    } 
    // 未被前一条件拒绝时再按总剩余量判断。
    return get_records_available_size() >= size;
  }
  // 返回分片日志区之后的第一个设备字节地址。
  rbm_abs_addr get_journal_end() const {
    assert(device);
    return device->get_shard_journal_start() + device->get_journal_size();
  }

  // 从绝对偏移读取，长度由调用方提供的缓冲区决定。
  read_ertr::future<> read(
    uint64_t offset,
    bufferptr &bptr) {
    assert(device);
    return device->read(offset, bptr);
  }

  // 回放只合并尾部增量到内存，避免旧记录把已保存的边界拉回。
  void update_journal_tail_on_startup(
    journal_seq_t dirty,
    journal_seq_t alloc) {
    LOG_PREFIX(CircularJournalSpace);
    SUBDEBUG(seastore_journal,
      "update tail during replay: dirty={} alloc={}",
      dirty, alloc);
    // 脏尾尚未建立或记录给出更晚位置时才替换。
    if (dirty > header.dirty_tail ||
        header.dirty_tail == JOURNAL_SEQ_NULL) {
      header.dirty_tail = dirty;
    }
    // 分配尾单独比较，允许重复应用同一位置。
    if (alloc >= header.alloc_tail ||
        header.alloc_tail == JOURNAL_SEQ_NULL) {
      header.alloc_tail = alloc;
    }
  }

  // 在线裁剪直接采用调用者给出的两条边界并等待头块写完。
  seastar::future<> update_journal_tail(
    journal_seq_t dirty,
    journal_seq_t alloc) {
    header.dirty_tail = dirty;
    header.alloc_tail = alloc;
    // 内存已更新，写头错误走断言路径，没有回滚或重试。
    return write_header(
    ).handle_error(
      crimson::ct_error::assert_all(
      "encountered invalid error in update_journal_tail"
    ));
  }

  // 回放安装头块后置位，挂载打开依赖此标志。
  void set_initialized(bool init) {
    initialized = init;
  }

  // 将读出的头复制到日志区，后续扫描可继续推进其中的尾。
  void set_cbj_header(cbj_header_t& head) {
    header = head;
  }

  // 按值取头，扫描器使用其中的格式化标记。
  cbj_header_t get_cbj_header() {
    return header;
  }

  // 设备不提供端到端保护时才要求软件校验。
  bool is_checksum_needed() {
    return !device->is_end_to_end_data_protection();
  }

  // 扫描器借用设备分配满足读请求要求的缓冲区。
  RBMDevice& get_device() {
    assert(device);
    return *device;
  }

 private:
  // 缓存打开时生成的设备名称以供引用。
  std::string print_name;
  // 保存最近加载或更新的头内容，内存修改先于写回。
  cbj_header_t header;
  // 指向当前分片日志所在的随机块设备。
  RBMDevice* device;
  // 圈号和物理偏移共同标识下一次追加位置。
  journal_seq_t written_to;
  // 新建或回放建立头状态后为真，成功关闭后复位。
  bool initialized = false;
};

std::ostream &operator<<(std::ostream &out, const CircularJournalSpace::cbj_header_t &header);

}

WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::journal::CircularJournalSpace::cbj_header_t)

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::journal::CircularJournalSpace::cbj_header_t> : fmt::ostream_formatter {};
#endif
