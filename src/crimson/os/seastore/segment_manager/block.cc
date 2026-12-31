// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include <boost/range/irange.hpp>

#include <fmt/format.h>

#include <seastar/core/metrics.hh>

#include "include/buffer.h"

#include "crimson/common/config_proxy.h"
#include "crimson/common/errorator-utils.h"
#include "crimson/common/coroutine.h"

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/segment_manager/block.h"

SET_SUBSYS(seastore_device);
/*
 * format:
 * - D<device-id> S<segment-id> offset=<off>~<len> poffset=<off> information
 * - D<device-id> poffset=<off>~<len> information
 *
 * levels:
 * - INFO:  major initiation, closing and segment operations
 * - DEBUG: INFO details, major read and write operations
 * - TRACE: DEBUG details
 */

using segment_state_t = crimson::os::seastore::Segment::segment_state_t;

template <> struct fmt::formatter<segment_state_t>: fmt::formatter<std::string_view> {
  // parse is inherited from formatter<string_view>.
  template <typename FormatContext>
  auto format(segment_state_t s, FormatContext& ctx) const {
    std::string_view name = "unknown";
    switch (s) {
    case segment_state_t::EMPTY:
      name = "empty";
      break;
    case segment_state_t::OPEN:
      name = "open";
      break;
    case segment_state_t::CLOSED:
      name = "closed";
      break;
    }
    return formatter<string_view>::format(name, ctx);
  }
};

namespace crimson::os::seastore::segment_manager::block {

// 单个段变更也从分片表起点写出整块对齐的状态数据。
write_ertr::future<>
SegmentStateTracker::write_out(
  device_id_t device_id,
  BlockIODriver &driver,
  uint64_t offset)
{
  LOG_PREFIX(SegmentStateTracker::write_out);
  DEBUG("{} poffset=0x{:x}~0x{:x}",
        device_id_printer_t{device_id}, offset, bptr.length());
  // 直接返回驱动的完成结果，此处不另存快照或重试。
  return driver.write(device_id, offset, bptr);
}

// 挂载时从超级块指定的字节偏移读回本分片状态。
write_ertr::future<>
SegmentStateTracker::read_in(
  device_id_t device_id,
  BlockIODriver &driver,
  uint64_t offset)
{
  LOG_PREFIX(SegmentStateTracker::read_in);
  DEBUG("{} poffset=0x{:x}~0x{:x}",
        device_id_printer_t{device_id}, offset, bptr.length());
  // 以对齐后的缓冲区长度读取，成功后才能检查遗留的打开段。
  return driver.read(
    device_id,
    offset,
    bptr.length(),
    bptr);
}
using std::vector;
// 按超级块、所有分片状态表、各分片段数据的顺序划分设备。
static
device_superblock_t make_superblock(
  device_id_t device_id,
  device_config_t sm_config,
  const seastar::stat_data &data)
{
  LOG_PREFIX(block_make_superblock);
  using crimson::common::get_conf;

  // 取得设备未报告长度时使用的配置容量。
  auto config_size = get_conf<Option::size_t>(
    "seastore_device_size");

  // 驱动返回非零字节数时优先采用实测容量。
  size_t size = (data.size == 0) ? config_size : data.size;

  // 普通块设备按配置段长切分，尾部不足一段的空间舍弃。
  auto config_segment_size = get_conf<Option::size_t>(
    "seastore_segment_size");
  // 先用未扣元数据的段数估算状态表所需空间。
  size_t raw_segments = size / config_segment_size;
  // 每核预留的表分别向上对齐到设备块长。
  size_t shard_tracker_size = SegmentStateTracker::get_raw_size(
    raw_segments / seastar::this_smp_shard_count(),
    data.block_size);
  // 所有表连续排列在首个超级块之后。
  size_t total_tracker_size = shard_tracker_size * seastar::this_smp_shard_count();
  size_t tracker_off = data.block_size;   //superblock
  // 扣除首块和全部表后重新计算实际完整段数。
  size_t segments = (size - tracker_off - total_tracker_size) / config_segment_size;
  // 各核均分完整段，余段不计入任一分片。
  size_t segments_per_shard = segments / seastar::this_smp_shard_count();

  vector<device_shard_info_t> shard_infos(seastar::this_smp_shard_count());
  // 为每核记录独立的表位置和连续数据区。
  for (unsigned int i = 0; i < seastar::this_smp_shard_count(); i++) {
    // 分片容量仅计算分配到的整段字节数。
    shard_infos[i].size = segments_per_shard * config_segment_size;
    shard_infos[i].segments = segments_per_shard;
    // 表按预留长度等距排列，不随实际使用的槽数缩短。
    shard_infos[i].tracker_offset = tracker_off + i * shard_tracker_size;
    // 数据区从最后一张表之后开始，按分片数据字节数推进。
    shard_infos[i].first_segment_offset = tracker_off + total_tracker_size
                             + i * segments_per_shard * config_segment_size;
  }

  INFO("{} disk_size=0x{:x}, segment_size=0x{:x}, block_size=0x{:x}",
       device_id_printer_t{device_id},
       size,
       uint64_t(config_segment_size),
       data.block_size);
  for (unsigned int i = 0; i < seastar::this_smp_shard_count(); i++) {
    INFO("shard {} infos: {}", i, shard_infos[i]);
  }

  // 将布局和设备配置一并交给分段超级块保存。
  return device_superblock_t::make_segmented(
    seastar::this_smp_shard_count(),
    config_segment_size,
    data.block_size,
    std::move(sm_config),
    std::move(shard_infos));
}

// 把设备标记和编码后的布局装入首个设备块。
static
BlockSegmentManager::access_ertr::future<>
write_superblock(
    device_id_t device_id,
    BlockIODriver &driver,
    device_superblock_t sb)
{
  LOG_PREFIX(block_write_superblock);
  DEBUG("{} write {}", device_id_printer_t{device_id}, sb);
  // 先检查布局约束和带固定前缀的编码长度。
  sb.validate();
  assert(SUPERBLOCK_HEADER_PREFIX +
	 ceph::encoded_sizeof<device_superblock_t>(sb) < sb.block_size);
  // 由驱动分配合适的缓冲区，并保留到异步写结束。
  return seastar::do_with(
    bufferptr(driver.alloc_io_buffer(sb.block_size)),
    [=, &driver](auto &bp)
  {
    // 清零整块，避免在固定前缀和编码尾部留下未初始化字节。
    bp.zero();
    // magic at offset 0, followed by 37 bytes of null padding (already zero)
    std::memcpy(bp.c_str(),
		CRIMSON_DEVICE_SUPERBLOCK_MAGIC.data(), SUPERBLOCK_MAGIC_SIZE);
    // DENC-encoded superblock at offset 60
    bufferlist bl;
    // 编码可变长度的配置和分片数组。
    encode(sb, bl);
    auto iter = bl.begin();
    // 按实际编码长度再次确认不会写出首块。
    assert(SUPERBLOCK_HEADER_PREFIX + bl.length() < sb.block_size);
    iter.copy(bl.length(), bp.c_str() + SUPERBLOCK_HEADER_PREFIX);
    // 返回偏移零处整块写入的结果，失败时不继续初始化分片。
    return driver.write(device_id, 0, bp);
  });
}

// 先按探测块长读首块，再从固定前缀后恢复设备布局。
static
BlockSegmentManager::access_ertr::future<device_superblock_t>
read_superblock(BlockIODriver &driver, seastar::stat_data sd)
{
  LOG_PREFIX(block_read_superblock);
  DEBUG("reading superblock ...");
  // 让驱动分配的读缓冲区跨越读取和解码两个阶段。
  return seastar::do_with(
    bufferptr(driver.alloc_io_buffer(sd.block_size)),
    [=, &driver](auto &bp)
  {
    // 设备身份尚未解码，读请求用空设备号标识。
    return driver.read(
      DEVICE_ID_NULL, // unknown
      0,
      bp.length(),
      bp
    ).safe_then([=, &bp] {
      // verify magic at offset 0
      superblock_magic_t disk_magic;
      std::memcpy(disk_magic.data(), bp.c_str(), SUPERBLOCK_MAGIC_SIZE);
      // 格式标记不符直接终止，不能按空设备继续挂载。
      if (disk_magic != CRIMSON_DEVICE_SUPERBLOCK_MAGIC) {
        ERROR("invalid superblock magic, got: {:02x}",
          fmt::join(
            std::views::transform(disk_magic,
              [](std::byte b) { return std::to_integer<uint8_t>(b); }),
            " "));
        ceph_abort_msg("invalid superblock magic");
      }
      // decode DENC superblock from offset 60
      bufferlist bl;
      // 只把前缀之后的区域交给解码器。
      bl.append(bp.c_str() + SUPERBLOCK_HEADER_PREFIX,
		bp.length() - SUPERBLOCK_HEADER_PREFIX);
      device_superblock_t ret;
      auto bliter = bl.cbegin();
      try {
        // 从首块恢复配置、段长及分片位置。
        decode(ret, bliter);
      // 解码异常进入断言路径，未转换为可重试的读错误。
      } catch (...) {
        ERROR("got decode error!");
        ceph_assert(0 == "invalid superblock");
      }
      // 检查解码结果连同前缀仍在探测块长以内。
      assert(SUPERBLOCK_HEADER_PREFIX +
	     ceph::encoded_sizeof<device_superblock_t>(ret) <= sd.block_size);
      // 向后续探测或挂载步骤交付已解码的超级块。
      return BlockSegmentManager::access_ertr::future<device_superblock_t>(
        BlockSegmentManager::access_ertr::ready_future_marker{},
        ret);
    });
  });
}

// 创建句柄时绑定已打开的段，写入下界从零开始。
BlockSegment::BlockSegment(
  BlockSegmentManager &manager, segment_id_t id)
  : manager(manager), id(id) {}

// 状态表位于数据区之外，单段无需再扣除元数据。
segment_off_t BlockSegment::get_write_capacity() const
{
  return manager.get_segment_size();
}

// 交出当前写入末端，等待管理器完成关段。
Segment::close_ertr::future<> BlockSegment::close()
{
  return manager.segment_close(id, write_pointer);
}

// 在下发数据前检查并预留本次写区间。
Segment::write_ertr::future<> BlockSegment::write(
  segment_off_t offset, ceph::bufferlist bl)
{
  LOG_PREFIX(BlockSegment::write);
  // 将句柄身份与调用者给出的段内字节偏移组合。
  auto paddr = paddr_t::make_seg_paddr(id, offset);
  DEBUG("{} offset=0x{:x}~0x{:x} poffset=0x{:x} ...",
        id, offset, bl.length(), manager.get_offset(paddr));

  // 拒绝回写以及起点或长度未对齐的请求，允许向前留空。
  if (offset < write_pointer ||
      offset % manager.superblock.block_size != 0 ||
      bl.length() % manager.superblock.block_size != 0) {
    ERROR("{} offset=0x{:x}~0x{:x} poffset=0x{:x} invalid write",
          id, offset, bl.length(), manager.get_offset(paddr));
    return crimson::ct_error::invarg::make();
  }

  // 末端超过单段容量时返回空间不足，指针保持原值。
  if (offset + bl.length() > manager.superblock.segment_size) {
    ERROR("{} offset=0x{:x}~0x{:x} poffset=0x{:x} write out of the range 0x{:x}",
          id, offset, bl.length(), manager.get_offset(paddr),
          manager.superblock.segment_size);
    return crimson::ct_error::enospc::make();
  }

  // 先推进下次写入的下界，后续驱动失败也不在此回退。
  write_pointer = offset + bl.length();
  // 数据写入的完成和错误由管理器返回的异步结果传递。
  return manager.segment_write(paddr, bl);
}

// 普通块设备可直接跳写，此调用不填零也不改变软件指针。
Segment::write_ertr::future<> BlockSegment::advance_wp(
  segment_off_t offset) {
  return write_ertr::now();
}

// 将段标为关闭并统计未使用的尾部空间。
Segment::close_ertr::future<> BlockSegmentManager::segment_close(
    segment_id_t id, segment_off_t write_pointer)
{
  LOG_PREFIX(BlockSegmentManager::segment_close);
  // 以设备内段号选槽，只有写指针之后的字节计作未用尾部。
  auto s_id = id.device_segment_id();
  int unused_bytes = get_segment_size() - write_pointer;
  INFO("{} unused_bytes=0x{:x} ...", id, unused_bytes);

  // 写入末端不得越界，且本设备的状态表须已建立。
  assert(unused_bytes >= 0);
  assert(id.device_id() == get_device_id());
  assert(tracker);

  // 这里不复查打开状态，调用者负责遵守先打开再关闭的顺序。
  tracker->set(s_id, segment_state_t::CLOSED);
  ++stats.closed_segments;
  stats.closed_segments_unused_bytes += unused_bytes;
  stats.metadata_write.increment(tracker->get_size());
  // 关段结果取决于整表写出，失败不会撤销前面的内存修改。
  return tracker->write_out(
      get_device_id(), *driver,
      shard_info.tracker_offset);
}

// 把通过段接口的写请求交给当前分片驱动。
Segment::write_ertr::future<> BlockSegmentManager::segment_write(
  paddr_t addr,
  ceph::bufferlist bl,
  bool ignore_check)
{
  // 这里只断言设备归属和长度对齐，忽略检查参数不参与判断。
  assert(addr.get_device_id() == get_device_id());
  assert((bl.length() % superblock.block_size) == 0);
  stats.data_write.increment(bl.length());
  // 按物理字节地址提交缓冲链，驱动接管数据并按块长处理对齐。
  return driver->writev(
      get_device_id(),
      get_offset(addr),
      std::move(bl),
      superblock.block_size);
}

// 析构本身没有等待异步关闭的步骤。
BlockSegmentManager::~BlockSegmentManager()
{
}

// 根据逻辑分片数在各执行核上建立本地服务。
seastar::future<> BlockSegmentManager::start(uint32_t shard_nums)
{
  LOG_PREFIX(BlockSegmentManager::start);
  // 保留启动时传入的分片总数。
  device_shard_nums = shard_nums;
  // 向上取整保证实例足够，末轮多出的实例由挂载时识别。
  auto num_shard_services = (device_shard_nums + seastar::this_smp_shard_count() - 1 ) / seastar::this_smp_shard_count();
  INFO("device_shard_nums={} seastar::smp={}, num_shard_services={}", device_shard_nums, seastar::this_smp_shard_count(), num_shard_services);
  // 各核以相同路径和设备身份构造本地管理器组。
  return shard_devices.start(
    num_shard_services,
    device_path,
    get_device_type(),
    get_device_id());
}

// 等待分布在各核的管理器组停止。
seastar::future<> BlockSegmentManager::stop()
{
  return shard_devices.stop();
}

// 从当前核的实例数组中借用指定设备。
Device& BlockSegmentManager::get_sharded_device(store_index_t store_index)
{
  // 核内索引必须落在启动时分配的范围内。
  assert(store_index < shard_devices.local().mshard_devices.size());
  return *shard_devices.local().mshard_devices[store_index];
}

// 建立当前实例专用的驱动并探测设备属性。
BlockSegmentManager::access_ertr::future<seastar::stat_data>
BlockSegmentManager::open_driver()
{
  // 未配置 SPDK 传输地址时采用内核驱动，否则工厂还要检查设备类型和编译支持。
  driver = make_block_io_driver(device_path, get_device_type());
  // 以读写和数据同步标志打开，成功后保留驱动供后续访问。
  return driver->open(
    device_path,
    seastar::open_flags::rw | seastar::open_flags::dsync);
}

// 启动分片服务前通过根实例探测磁盘上的逻辑分片数。
SegmentManager::read_ertr::future<uint32_t> BlockSegmentManager::get_shard_nums()
{
  // 先取得设备块长，才能确定超级块读取长度。
  return open_driver(
  ).safe_then([this](auto sd) {
    // 从设备首块读取格式化时保存的分片布局。
    return read_superblock(*driver, sd);
  }).safe_then([this](auto sb) {
    // 确认磁盘身份与待启动设备一致。
    ceph_assert(sb.config.spec.id == get_device_id());
    ceph_assert(sb.config.spec.dtype == get_device_type());
    // The root device's driver is only used for this probe; the sharded
    // devices open their own. Close it so the SPDK qpair and controller
    // reference are released.
    // 复制分片数跨越关闭操作，关闭成功后再交给启动方。
    return driver->close().safe_then([shard_num = sb.shard_num] {
      return read_ertr::make_ready_future<uint32_t>(shard_num);
    });
  // 探测链上的错误统一走断言路径。
  }).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in BlockSegmentManager::get_shard_nums"
    )
  );
}

// 在所有核发起挂载并等待各核的本地实例完成。
BlockSegmentManager::mount_ret BlockSegmentManager::mount()
{
  return shard_devices.invoke_on_all([](auto &local_device) {
    // 单核内依次挂载，避免同时启动该核的全部实例。
    return seastar::do_for_each(local_device.mshard_devices, [](auto& mshard_device) {
      // 单实例挂载错误由此处视为不可接受的错误。
      return mshard_device->shard_mount(
      ).handle_error(
        crimson::ct_error::assert_all(
          "Invalid error in BlockSegmentManager::mount"
      ));
    });
  });
}

// 根据磁盘布局恢复属于当前实例的段状态。
BlockSegmentManager::mount_ret BlockSegmentManager::shard_mount()
{
  LOG_PREFIX(BlockSegmentManager::shard_mount);
  // 每个实例重新打开驱动，独立读取共享超级块。
  return open_driver(
  ).safe_then([=, this](auto sd) {
    return read_superblock(*driver, sd);
  }).safe_then([=, this](auto sb) ->mount_ertr::future<> {
    // 设备号和类型不符时禁止使用这份布局。
    ceph_assert(sb.config.spec.id == get_device_id());
    ceph_assert(sb.config.spec.dtype == get_device_type());
    // 核内索引每增加一，磁盘分片号跨过一整轮执行核。
    if(seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index >= sb.shard_num) {
      INFO("{} shard_id {} out of range {}",
      device_id_printer_t{get_device_id()},
        seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index,
        sb.shard_num);
      // 向上取整多出的实例成功跳过恢复，不创建状态表。
      shard_status = false;
      return mount_ertr::now();
    }
    // 取出本实例的状态表和数据区位置。
    shard_info = sb.shard_infos[seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index];
    INFO("{} read {}", device_id_printer_t{get_device_id()}, shard_info);
    // 验证布局后保存超级块，后续读写据此判断段界和对齐。
    sb.validate();
    superblock = sb;
    stats.data_read.increment(
        ceph::encoded_sizeof<device_superblock_t>(superblock));
    // 按实际段数分配整块对齐的状态缓冲区。
    tracker = std::make_unique<SegmentStateTracker>(
      shard_info.segments,
      superblock.block_size);
    stats.data_read.increment(tracker->get_size());
    // 从本分片表起点读取，失败时不执行状态修复。
    return tracker->read_in(
      get_device_id(),
      *driver,
      shard_info.tracker_offset
    ).safe_then([this] {
      // 扫描整个对齐缓冲区，包含末块的填充槽位。
      for (device_segment_id_t i = 0; i < tracker->get_capacity(); ++i) {
	// 遗留的打开段可能已有数据，封闭后交由上层扫描判定用途。
	if (tracker->get(i) == segment_state_t::OPEN) {
	  tracker->set(i, segment_state_t::CLOSED);
	}
      }
      stats.metadata_write.increment(tracker->get_size());
      // 即使没有遗留打开段也会整表写回，等待其完成才结束恢复。
      return tracker->write_out(
          get_device_id(), *driver,
          shard_info.tracker_offset);
    });
  }).safe_then([this, FNAME] {
    INFO("{} complete", device_id_printer_t{get_device_id()});
    register_metrics(store_index);
  });
}

// 将共享布局写入与各核空表初始化分成前后两个阶段。
BlockSegmentManager::mkfs_ret BlockSegmentManager::mkfs(
  device_config_t sm_config)
{
  // 仅由本核首个实例写超级块，失败则不分发第二阶段。
  return shard_devices.local().mshard_devices[0]->primary_mkfs(sm_config
  ).safe_then([this] {
    // 共享布局可读后再通知各核初始化各自的表。
    return shard_devices.invoke_on_all([](auto &local_device) {
      // 每核依次处理本地实例，分片初始化错误进入断言路径。
      return seastar::do_for_each(local_device.mshard_devices, [](auto& mshard_device) {
        return mshard_device->shard_mkfs(
        ).handle_error(
          crimson::ct_error::assert_all(
            "Invalid error in BlockSegmentManager::mkfs"
        ));
      });
    });
  });
}

// 用临时驱动创建所有分片共用的设备布局。
BlockSegmentManager::mkfs_ret BlockSegmentManager::primary_mkfs(
  device_config_t sm_config)
{
  LOG_PREFIX(BlockSegmentManager::primary_mkfs);
  // 格式化请求必须与构造时指定的设备类型相符。
  ceph_assert(sm_config.spec.dtype == superblock.config.spec.dtype);
  INFO("{} path={}, {}",
       device_id_printer_t{get_device_id()}, device_path, sm_config);

  seastar::stat_data stat;
  device_superblock_t sb;

  using crimson::common::get_conf;
  // 只有启用创建设备选项时才按配置容量检查并创建路径。
  if (get_conf<bool>("seastore_block_create")) {
    auto size = get_conf<Option::size_t>("seastore_device_size");
     co_await check_create_device(device_path, size);
  }
  // 临时驱动只用于探测和首块写入，不交给挂载实例。
  auto local_driver = make_block_io_driver(device_path, get_device_type());
  // 等待设备打开，布局依赖返回的容量和块长。
  stat = co_await local_driver->open(
    device_path,
    seastar::open_flags::rw | seastar::open_flags::dsync);
  // 根据设备几何参数生成各分片的绝对偏移。
  sb = make_superblock(get_device_id(), sm_config, stat);
  stats.metadata_write.increment(ceph::encoded_sizeof<device_superblock_t>(sb));
  // 等待超级块写入，写成功或失败都进入关闭步骤。
  co_await write_superblock(get_device_id(), *local_driver, sb
  ).finally([&local_driver] {
    // 关闭临时驱动后才结束这次写入链。
    return local_driver->close();
  });
  INFO("{} complete", device_id_printer_t{get_device_id()});
}

// 按共享超级块中的位置初始化分片空表。
BlockSegmentManager::mkfs_ret BlockSegmentManager::shard_mkfs()
{
  LOG_PREFIX(BlockSegmentManager::shard_mkfs);
  // 打开分片驱动后重新读首块，使用实际写入的布局。
  return open_driver(
  ).safe_then([this](auto sd) {
    return read_superblock(*driver, sd);
  }).safe_then([this, FNAME](auto sb) {
    // 核对设备身份，避免把空表写到其他设备。
    ceph_assert(sb.config.spec.id == get_device_id());
    ceph_assert(sb.config.spec.dtype == get_device_type());
    // 格式化按执行核号选表，此处没有叠加核内存储索引。
    shard_info = sb.shard_infos[seastar::this_shard_id()];
    INFO("{} read {}", device_id_printer_t{get_device_id()}, shard_info);
    // 核验布局后创建全部槽位均为空闲的表。
    sb.validate();
    tracker.reset(new SegmentStateTracker(
      shard_info.segments, sb.block_size));
    stats.metadata_write.increment(tracker->get_size());
    // 从本核的表起点写出，数据区原有内容不在写入范围内。
    return tracker->write_out(
      get_device_id(), *driver,
      shard_info.tracker_offset);
  }).finally([this] {
    // 无论前面的读写是否成功，收尾都尝试关闭驱动。
    return driver->close();
  }).safe_then([FNAME, this] {
    INFO("{} complete", device_id_printer_t{get_device_id()});
    return mkfs_ertr::now();
  });
}

// 关闭本实例打开的设备，返回驱动的异步关闭结果。
BlockSegmentManager::close_ertr::future<> BlockSegmentManager::close()
{
  LOG_PREFIX(BlockSegmentManager::close);
  INFO("{}", device_id_printer_t{get_device_id()});
  metrics.clear();
  return driver->close();
}

// 仅为空闲段创建可写句柄。
SegmentManager::open_ertr::future<SegmentRef> BlockSegmentManager::open(
  segment_id_t id)
{
  LOG_PREFIX(BlockSegmentManager::open);
  // 从完整段号提取状态表下标。
  auto s_id = id.device_segment_id();
  INFO("{} ...", id);

  // 设备组须已把请求路由到正确的设备。
  assert(id.device_id() == get_device_id());

  // 按实际段数排除越界编号及状态表填充槽。
  if (s_id >= get_num_segments()) {
    ERROR("{} segment-id out of range {}", id, get_num_segments());
    return crimson::ct_error::invarg::make();
  }

  // 打开中或已关闭但未释放的段均不能再次分配。
  if (tracker->get(s_id) != segment_state_t::EMPTY) {
    ERROR("{} invalid state {} != EMPTY", id, tracker->get(s_id));
    return crimson::ct_error::invarg::make();
  }

  // 在首次异步等待前占用槽位，写表失败也不在这里恢复空闲。
  tracker->set(s_id, segment_state_t::OPEN);
  stats.metadata_write.increment(tracker->get_size());
  // 以整表写入成功作为发放句柄的前提。
  return tracker->write_out(
      get_device_id(), *driver,
      shard_info.tracker_offset
  ).safe_then([this, id, FNAME] {
    ++stats.opened_segments;
    DEBUG("{} done", id);
    // 新段引用交给分配器，随后才可写段头。
    return open_ertr::future<SegmentRef>(
      open_ertr::ready_future_marker{},
      SegmentRef(new BlockSegment(*this, id)));
  });
}

// 回收请求把关闭段转为空闲，数据区不会被清零。
SegmentManager::release_ertr::future<> BlockSegmentManager::release(
  segment_id_t id)
{
  LOG_PREFIX(BlockSegmentManager::release);
  auto s_id = id.device_segment_id();
  INFO("{} ...", id);

  // 先确认设备归属，再用分片实际段数约束下标。
  assert(id.device_id() == get_device_id());

  if (s_id >= get_num_segments()) {
    ERROR("{} segment-id out of range {}", id, get_num_segments());
    return crimson::ct_error::invarg::make();
  }

  // 拒绝释放仍打开的段，也拒绝重复归还空段。
  if (tracker->get(s_id) != segment_state_t::CLOSED) {
    ERROR("{} invalid state {} != CLOSED", id, tracker->get(s_id));
    return crimson::ct_error::invarg::make();
  }

  // 先改变内存表，写回失败时没有本地回滚。
  tracker->set(s_id, segment_state_t::EMPTY);
  ++stats.released_segments;
  stats.metadata_write.increment(tracker->get_size());
  // 上层清理器等待此写完成后才更新自己的空闲段记录。
  return tracker->write_out(
      get_device_id(), *driver,
      shard_info.tracker_offset);
}

// 将一次连续的段内读取分散到多个目标缓冲区。
SegmentManager::read_ertr::future<> BlockSegmentManager::readv(
  paddr_t addr,
  std::vector<bufferptr> ptrs)
{
  LOG_PREFIX(BlockSegmentManager::readv);
  size_t len = 0;
  // 汇总全部目标的字节数，统一检查对齐和段尾。
  for (auto &ptr : ptrs) {
    len += ptr.length();
  }
  // 分离段序号和段内偏移，分别用于查表与范围检查。
  auto& seg_addr = addr.as_seg_paddr();
  auto id = seg_addr.get_segment_id();
  auto s_id = id.device_segment_id();
  auto s_off = seg_addr.get_segment_off();
  // 将分段地址换算为驱动使用的设备字节位置。
  auto p_off = get_offset(addr);
  DEBUG("{} offset=0x{:x}~0x{:x} poffset=0x{:x} ...", id, s_off, len, p_off);

  // 请求应已按设备号分派。
  assert(addr.get_device_id() == get_device_id());

  // 此处检查起点和总长的块对齐，未逐项检查分片长度。
  if (s_off % superblock.block_size != 0 ||
      len % superblock.block_size != 0) {
    ERROR("{} offset=0x{:x}~0x{:x} poffset=0x{:x} invalid read", id, s_off, len, p_off);
    return crimson::ct_error::invarg::make();
  }

  // 拒绝本分片段号范围以外的地址。
  if (s_id >= get_num_segments()) {
    ERROR("{} offset=0x{:x}~0x{:x} poffset=0x{:x} segment-id out of range {}",
          id, s_off, len, p_off, get_num_segments());
    return crimson::ct_error::invarg::make();
  }

  // 即使下一段物理相邻也不能用一次请求跨段读取。
  if (s_off + len > superblock.segment_size) {
    ERROR("{} offset=0x{:x}~0x{:x} poffset=0x{:x} read out of range 0x{:x}",
          id, s_off, len, p_off, superblock.segment_size);
    return crimson::ct_error::invarg::make();
  }

  // 空段可能残留旧数据，返回不存在以供扫描方跳过。
  if (tracker->get(s_id) == segment_state_t::EMPTY) {
    // XXX: not an error during scanning,
    // might need refactor to increase the log level
    DEBUG("{} offset=0x{:x}~0x{:x} poffset=0x{:x} invalid state {}",
          id, s_off, len, p_off, tracker->get(s_id));
    return crimson::ct_error::enoent::make();
  }

  stats.data_read.increment(len);
  // 移交目标向量，由驱动负责实际读取和完成通知。
  return driver->readv(
    get_device_id(),
    p_off,
    std::move(ptrs));
}

// 将一个段内区间读入调用者提供的缓冲区。
SegmentManager::read_ertr::future<> BlockSegmentManager::read(
  paddr_t addr,
  size_t len,
  ceph::bufferptr &out)
{
  LOG_PREFIX(BlockSegmentManager::read);
  // 段号用于判断状态，段内偏移用于检查请求范围。
  auto& seg_addr = addr.as_seg_paddr();
  auto id = seg_addr.get_segment_id();
  auto s_id = id.device_segment_id();
  auto s_off = seg_addr.get_segment_off();
  // 设备物理位置还要计入本分片数据区起点。
  auto p_off = get_offset(addr);
  DEBUG("{} offset=0x{:x}~0x{:x} poffset=0x{:x} ...", id, s_off, len, p_off);

  // 核对完整地址中的设备号，避免跨设备套用本地布局。
  assert(addr.get_device_id() == get_device_id());

  // 起点和字节数都必须是设备块长的整数倍。
  if (s_off % superblock.block_size != 0 ||
      len % superblock.block_size != 0) {
    ERROR("{} offset=0x{:x}~0x{:x} poffset=0x{:x} invalid read", id, s_off, len, p_off);
    return crimson::ct_error::invarg::make();
  }

  // 先排除越界段号，不能仅依赖表的对齐容量。
  if (s_id >= get_num_segments()) {
    ERROR("{} offset=0x{:x}~0x{:x} poffset=0x{:x} segment-id out of range {}",
          id, s_off, len, p_off, get_num_segments());
    return crimson::ct_error::invarg::make();
  }

  // 允许读到段末，超出部分不截断而是整次拒绝。
  if (s_off + len > superblock.segment_size) {
    ERROR("{} offset=0x{:x}~0x{:x} poffset=0x{:x} read out of range 0x{:x}",
          id, s_off, len, p_off, superblock.segment_size);
    return crimson::ct_error::invarg::make();
  }

  // 空段直接返回不存在，打开和关闭状态都可继续读。
  if (tracker->get(s_id) == segment_state_t::EMPTY) {
    // XXX: not an error during scanning,
    // might need refactor to increase the log level
    DEBUG("{} offset=0x{:x}~0x{:x} poffset=0x{:x} invalid state {}",
          id, s_off, len, p_off, tracker->get(s_id));
    return crimson::ct_error::enoent::make();
  }

  stats.data_read.increment(len);
  // 驱动完成后调用方才能使用目标中的这段数据。
  return driver->read(
    get_device_id(),
    p_off,
    len,
    out);
}

void BlockSegmentManager::register_metrics(store_index_t store_index)
{
  LOG_PREFIX(BlockSegmentManager::register_metrics);
  if (!shard_status) {
    INFO("{} shard {} is not active, skip registering metrics",
         device_id_printer_t{get_device_id()}, store_index);
    return;
  }

  DEBUG("{}", device_id_printer_t{get_device_id()});
  namespace sm = seastar::metrics;
  std::vector<sm::label_instance> label_instances;
  label_instances.push_back(sm::label_instance("device_id", get_device_id()));
  label_instances.push_back(
    sm::label_instance("shard_device_index", std::to_string(store_index)));
  stats.reset();

  metrics.add_group(
    "segment_manager",
    {
      sm::make_counter(
        "data_read_num",
        stats.data_read.num,
        sm::description("total number of data read"),
        label_instances
      ),
      sm::make_counter(
        "data_read_bytes",
        stats.data_read.bytes,
        sm::description("total bytes of data read"),
        label_instances
      ),
      sm::make_counter(
        "data_write_num",
        stats.data_write.num,
        sm::description("total number of data write"),
        label_instances
      ),
      sm::make_counter(
        "data_write_bytes",
        stats.data_write.bytes,
        sm::description("total bytes of data write"),
        label_instances
      ),
      sm::make_counter(
        "metadata_write_num",
        stats.metadata_write.num,
        sm::description("total number of metadata write"),
        label_instances
      ),
      sm::make_counter(
        "metadata_write_bytes",
        stats.metadata_write.bytes,
        sm::description("total bytes of metadata write"),
        label_instances
      ),
      sm::make_counter(
        "opened_segments",
        stats.opened_segments,
        sm::description("total segments opened"),
        label_instances
      ),
      sm::make_counter(
        "closed_segments",
        stats.closed_segments,
        sm::description("total segments closed"),
        label_instances
      ),
      sm::make_counter(
        "closed_segments_unused_bytes",
        stats.closed_segments_unused_bytes,
        sm::description("total unused bytes of closed segments"),
        label_instances
      ),
      sm::make_counter(
        "released_segments",
        stats.released_segments,
        sm::description("total segments released"),
	      label_instances
      ),
    }
  );
}

}
