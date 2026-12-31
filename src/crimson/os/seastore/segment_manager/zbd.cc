// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>
#include <linux/blkzoned.h>

#include <fmt/format.h>
#include "crimson/os/seastore/segment_manager/zbd.h"
#include "crimson/common/config_proxy.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/common/errorator-utils.h"
#include "include/buffer.h"

SET_SUBSYS(seastore_device);

#define SECT_SHIFT	9
#define RESERVED_ZONES 	1
// 内核以 512 字节扇区计数，数据布局在常规分区之外再跳过一个分区。
// limit the max padding buf size to 1MB
#define MAX_PADDING_SIZE 4194304

using z_op = crimson::os::seastore::segment_manager::zbd::zone_op;
template <> struct fmt::formatter<z_op>: fmt::formatter<std::string_view> {
  template <typename FormatContext>
  auto format(z_op s, FormatContext& ctx) const {
    std::string_view name = "Unknown";
    switch (s) {
      using enum z_op;
        case OPEN:
          name = "BLKOPENZONE";
          break;
        case FINISH:
          name = "BLKFINISHZONE";
          break;
        case CLOSE:
          name = "BLKCLOSEZONE";
          break;
        case RESET:
          name = "BLKRESETZONE";
          break;
    }
    return formatter<string_view>::format(name, ctx);
  }
};

namespace crimson::os::seastore::segment_manager::zbd {

// 根据磁盘分片数为每个执行核建立管理器组。
seastar::future<> ZBDSegmentManager::start(uint32_t shard_nums)
{
  LOG_PREFIX(ZBDSegmentManager::start);
  // 保留启动方给出的逻辑分片总数。
  device_shard_nums = shard_nums;
  // 每核实例数向上取整，最后一轮可能存在无对应分片的实例。
  auto num_shard_services = (device_shard_nums + seastar::this_smp_shard_count() - 1 ) / seastar::this_smp_shard_count();
  INFO("device_shard_nums={} seastar::smp={}, num_shard_services={}", device_shard_nums, seastar::this_smp_shard_count(), num_shard_services);
  // 各核使用同一路径和设备身份创建本地实例。
  return shard_devices.start(
    num_shard_services,
    device_path,
    get_device_type(),
    get_device_id());

}

// 返回所有核停止设备服务的完成结果。
seastar::future<> ZBDSegmentManager::stop()
{
  return shard_devices.stop();
}

// 按核内索引取得本执行核上的设备引用。
Device& ZBDSegmentManager::get_sharded_device(store_index_t store_index)
{
  // 索引须在已创建的本地数组内。
  assert(store_index < shard_devices.local().mshard_devices.size());
  return *shard_devices.local().mshard_devices[store_index];
}

// 打开成功时同时交付文件和探测到的设备属性。
using open_device_ret = ZBDSegmentManager::access_ertr::future<
  std::pair<seastar::file, seastar::stat_data>>;
// 先读取路径属性，再按调用者指定的标志打开直接访问文件。
static open_device_ret open_device(
  const std::string &path,
  seastar::open_flags mode)
{
  LOG_PREFIX(ZBDSegmentManager::open_device);
  // 跟随符号链接获取目标属性，后续读取首块需要块长。
  return seastar::file_stat(
    path, seastar::follow_symlink::yes
  ).then([FNAME, mode, &path](auto stat) mutable {
    // 统计成功后再打开，路径引用须保持有效直到异步回调使用。
    return seastar::open_file_dma(path, mode).then([=](auto file) {
       DEBUG("open of device {} successful, size 0x{:x}",
        path,
        stat.size);
      // 将文件与先前的属性一起交给探测、格式化或挂载步骤。
      return std::make_pair(file, stat);
    });
  }).handle_exception(
    [FNAME](auto e) -> open_device_ret {
	ERROR("got error {}",
	e);
      // 路径查询和打开异常均转换为设备输入输出错误。
      return crimson::ct_error::input_output_error::make();
    }
  );
}

// 根据内核报告的分区几何参数计算磁盘布局。
static device_superblock_t make_metadata(
  uint64_t total_size,
  device_config_t config,
  const seastar::stat_data &data,
  size_t zone_size_sectors,
  size_t zone_capacity_sectors,
  size_t nr_cnv_zones,
  size_t num_zones)
{
  LOG_PREFIX(ZBDSegmentManager::make_metadata);

  // Using only SWR zones in a SMR drive, for now
  // 按常规分区集中在前部的假设跳过它们和预留区。
  auto skipped_zones = RESERVED_ZONES + nr_cnv_zones;
  // 扣除跳过的区域后必须仍有数据分区。
  assert(num_zones > skipped_zones);

  // TODO: support Option::size_t seastore_segment_size
  // to allow zones_per_segment > 1 with striping.
  // 用完整分区跨度换算物理字节数，要求整盘由等长分区构成。
  size_t zone_size = zone_size_sectors << SECT_SHIFT;
  assert(total_size == num_zones * zone_size);
  // 可写容量单独换算，不能用它推算下一分区起点。
  size_t zone_capacity = zone_capacity_sectors << SECT_SHIFT;
  // 当前一个段正好覆盖一个物理分区。
  size_t segment_size = zone_size;
  size_t zones_per_segment = segment_size / zone_size;
  // 先扣除保留区，再按完整段均分给各执行核。
  size_t segments = (num_zones - skipped_zones) / zones_per_segment;
  size_t per_shard_segments = segments / seastar::this_smp_shard_count();
  // 容量按可写字节统计，均分后的余段不会进入分片布局。
  size_t available_size = zone_capacity * segments;
  size_t per_shard_available_size = zone_capacity * per_shard_segments;


  WARN("Ignoring configuration values for device and segment size");
  INFO(
    "device size: 0x{:x}, available size: 0x{:x},"
    " block size: 0x{:x}, allocated size: 0x{:x},"
    " total zones {}, zone size: 0x{:x}, zone capacity: 0x{:x},"
    " total segments: {}, zones per segment: {}, segment size: 0x{:x}"
    " conv zones: {}, swr zones: {}, per shard segments: {}"
    " per shard available size: 0x{:x}",
    total_size,
    available_size,
    data.block_size,
    data.allocated_size,
    num_zones,
    zone_size,
    zone_capacity,
    segments,
    zones_per_segment,
    zone_capacity * zones_per_segment,
    nr_cnv_zones,
    num_zones - nr_cnv_zones,
    per_shard_segments,
    per_shard_available_size);

  // 每个执行核在超级块中占一项布局记录。
  std::vector<device_shard_info_t> shard_infos(seastar::this_smp_shard_count());
  // 逐核分配连续的整段区间。
  for (unsigned int i = 0; i < seastar::this_smp_shard_count(); i++) {
    // 本核容量只计有效字节，段数用于限定本地编号。
    shard_infos[i].size = per_shard_available_size;
    shard_infos[i].segments = per_shard_segments;
    // 跳过前置区域和前序分片时都使用完整物理跨度。
    shard_infos[i].first_segment_offset = zone_size * skipped_zones
      + i * segment_size * per_shard_segments;
    INFO("First segment offset for shard {} is: 0x{:x}",
         i, shard_infos[i].first_segment_offset);
  }

  // 分开保存分区大小与容量，供地址换算和写入检查分别使用。
  auto ret = device_superblock_t::make_zbd(
    seastar::this_smp_shard_count(),
    segment_size,
    data.block_size,
    std::move(config),
    zone_size,
    zone_capacity,
    zones_per_segment,
    std::move(shard_infos));
  // 通过布局校验后才把超级块交给首块写入步骤。
  ret.validate();
  return ret;
}

// 让变长分区报告的存储随异步查询对象一起释放。
struct ZoneReport {
  // 同一分配区的头部后紧跟分区描述数组。
  struct blk_zone_report *hdr;
  // 按请求分区数一次分配头部和全部描述项。
  ZoneReport(int nr_zones) 
    : hdr((blk_zone_report *)malloc(
	    sizeof(struct blk_zone_report) + nr_zones * sizeof(struct blk_zone))){;}
  // 查询结束后释放报告，移出后的空指针也可安全释放。
  ~ZoneReport(){
    free(hdr);
  }
  // 禁止浅拷贝，避免多个对象释放同一份报告。
  ZoneReport(const ZoneReport &) = delete;
  // 移动时只转交指针，不复制内核填写的数组。
  ZoneReport(ZoneReport &&rhs) : hdr(rhs.hdr) {
    // 源对象放弃释放责任。
    rhs.hdr = nullptr;
  }
};

// 读取块设备的扇区总数并返回字节容量。
static seastar::future<size_t> get_blk_dev_size(
  seastar::file &device)
{
  // 让内核写入的计数变量存活到异步查询完成。
  return seastar::do_with(
    (uint64_t)0,
    [&](auto& size_sects) {
      // 请求整盘扇区数，结果通过指针回填。
      return device.ioctl(
        BLKGETSIZE,
	(void *)&size_sects
      ).then([&](int ret) {
        // 排除零容量后按每扇区 512 字节换算。
        ceph_assert(size_sects);
        size_t size = size_sects << SECT_SHIFT;
	return seastar::make_ready_future<size_t>(size);
      });
  });
}

// 格式化时一次重置整个设备范围，随后才会写入新布局。
// zone_size should be in 512B sectors
static seastar::future<> reset_device(
  seastar::file &device,
  uint64_t zone_size_sects,
  uint64_t nr_zones)
{
  // 保持范围结构有效，直到内核完成重置请求。
  return seastar::do_with(
    blk_zone_range{},
    [&, nr_zones, zone_size_sects](auto &range) {
      // 从零扇区开始，长度覆盖所有分区而非仅数据段。
      range.sector = 0;
      range.nr_sectors = zone_size_sects * nr_zones;
      // 提交全盘重置，此处没有逐分区的回滚步骤。
      return device.ioctl(
	BLKRESETZONE, 
	&range
      ).then([&](int ret){
	// 正常返回时未单独检查整数返回码，异常沿异步链传播。
	return seastar::now();
      });
    }
  );
}

// 读取报告首项的可写扇区数作为统一分区容量。
static seastar::future<size_t> get_zone_capacity(
  seastar::file &device,
  uint32_t nr_zones)
{
  // 报告缓冲区由异步作用域持有到取值结束。
  return seastar::do_with(
    ZoneReport(nr_zones),
    [&](auto &zr) {
        // 从设备起点请求给定数量的分区描述。
        zr.hdr->sector = 0;
        zr.hdr->nr_zones = nr_zones;
	// 内核在同一缓冲区内填入分区属性。
	return device.ioctl(
          BLKREPORTZONE,
          zr.hdr
        ).then([&](int ret) {
	// 直接取第一个分区的容量，未逐项验证各区是否等容。
	return seastar::make_ready_future<size_t>(zr.hdr->zones[0].capacity);
      });
    }
  );
}

// get the number of conventional zones of SMR HDD,
// they are randomly writable and don't respond to zone operations
// 统计布局计算需要跳过的常规分区数量。
static seastar::future<size_t> get_nr_cnv_zones(
  seastar::file &device,
  uint32_t nr_zones)
{
  // 为整盘报告准备存储，等待统计完成再释放。
  return seastar::do_with(
    ZoneReport(nr_zones),
    [&](auto &zr) {
      // 设置报告起点和请求项数。
      zr.hdr->sector = 0;
      zr.hdr->nr_zones = nr_zones;
      // 重新查询分区描述，按类型区分常规区与顺序写区。
      return device.ioctl(
	BLKREPORTZONE,
        zr.hdr
      ).then([&, nr_zones](int ret) {
        size_t cnv_zones = 0;
	// 循环上限用传入的分区数，依赖报告覆盖全部请求项。
	for (uint32_t i = 0; i < nr_zones; i++) {
	  // 仅累计常规类型，不记录这些分区的具体位置。
	  if (zr.hdr->zones[i].type == BLK_ZONE_TYPE_CONVENTIONAL)
	    cnv_zones++;
	}
	return seastar::make_ready_future<size_t>(cnv_zones);
      });
    }
  );
}


// 将连续缓冲区写到给定的设备字节偏移。
static write_ertr::future<> do_write(
  seastar::file &device,
  uint64_t offset,
  bufferptr &bptr)
{
  LOG_PREFIX(ZBDSegmentManager::do_write);
  DEBUG("offset 0x{:x} len 0x{:x}",
    offset,
    bptr.length());
  // 提交缓冲区裸地址，调用方须保留数据直到写入结束。
  return device.dma_write(
    offset,
    bptr.c_str(),
    bptr.length() 
  ).handle_exception(
    [FNAME](auto e) -> write_ertr::future<size_t> {
      ERROR("dma_write got error {}",
        e);
      // 设备异常转成上层可识别的输入输出错误。
      return crimson::ct_error::input_output_error::make();
    }
  ).then([length = bptr.length()](auto result) -> write_ertr::future<> {
    // 即使请求正常返回，字节数不符也按失败处理。
    if (result != length) {
      return crimson::ct_error::input_output_error::make();
    }
    return write_ertr::now();
  });
}

// 将缓冲链转换为可分批提交的向量写请求。
static write_ertr::future<> do_writev(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  bufferlist&& bl,
  size_t block_size)
{
  LOG_PREFIX(ZBDSegmentManager::do_writev);
  DEBUG("{} offset 0x{:x} len 0x{:x}",
    device_id_printer_t{device_id}, offset, bl.length());
  // writev requires each buffer to be aligned to the disks' block
  // size, we need to rebuild here
  // 先按设备块长重组分片，再取得指向数据的向量。
  bl.rebuild_aligned(block_size);
  
  // 同时持有向量描述和底层缓冲链，直到各批写入结束。
  return seastar::do_with(
    bl.prepare_iovs(),
    std::move(bl),
    [&device, device_id, offset, FNAME](auto& iovs, auto& bl)
  {
    // 各批并行提交，某批失败不会撤销其他批已写入的数据。
    return write_ertr::parallel_for_each(
      iovs,
      [&device, device_id, offset, FNAME](auto& p)
    {
      // 每批用相对字节偏移定位，完成长度按该批单独核验。
      auto off = offset + p.offset;
      auto len = p.length;
      auto& iov = p.iov;
      DEBUG("{} poffset=0x{:x}~0x{:x} dma_write ...",
	    device_id_printer_t{device_id},
            off, len);
      // 移交本批向量，底层数据仍由外层作用域保留。
      return device.dma_write(off, std::move(iov)
      ).handle_exception(
        [FNAME, device_id, off, len](auto e) -> write_ertr::future<size_t>
      {
        ERROR("{} poffset=0x{:x}~0x{:x} dma_write got error -- {}",
	      device_id_printer_t{device_id}, off, len, e);
        // 单批异常转为输入输出错误并传回并行操作。
        return crimson::ct_error::input_output_error::make();
      }).then([FNAME, device_id, off, len](size_t written) -> write_ertr::future<> {
        // 短写也使整次请求失败，此处不续写剩余字节。
        if (written != len) {
          ERROR("{} poffset=0x{:x}~0x{:x} dma_write len=0x{:x} inconsistent",
		device_id_printer_t{device_id}, off, len, written);
          return crimson::ct_error::input_output_error::make();
        }
        DEBUG("{} poffset=0x{:x}~0x{:x} dma_write done",
	      device_id_printer_t{device_id},
              off, len);
        return write_ertr::now();
      });
    });
  });
}

// 格式化时将分区布局和设备配置写到设备首块。
static ZBDSegmentManager::access_ertr::future<>
write_metadata(seastar::file &device, device_superblock_t sb)
{
  // 固定前缀与编码内容必须能放入同一个块。
  assert(SUPERBLOCK_HEADER_PREFIX +
	 ceph::encoded_sizeof<device_superblock_t>(sb) < sb.block_size);
  // 用页对齐缓冲区承载首块，写完之前保持其有效。
  return seastar::do_with(
    bufferptr(ceph::buffer::create_page_aligned(sb.block_size)),
    [=, &device](auto &bp) {
      LOG_PREFIX(ZBDSegmentManager::write_metadata);
      DEBUG("block_size 0x{:x}", sb.block_size);
      // 预先清零固定前缀的空隙和块尾的未用空间。
      bp.zero();
      // magic at offset 0, followed by 37 bytes of null padding (just zero'ed)
      std::memcpy(bp.c_str(),
		  CRIMSON_DEVICE_SUPERBLOCK_MAGIC.data(), SUPERBLOCK_MAGIC_SIZE);
      // DENC-encoded superblock at offset 60
      bufferlist bl;
      // 将设备布局编码成缓冲链，准备复制到固定头部之后。
      encode(sb, bl);
      auto iter = bl.begin();
      // 用实际长度再次检查首块边界。
      assert(SUPERBLOCK_HEADER_PREFIX + bl.length() < sb.block_size);
      DEBUG("buffer length 0x{:x}", bl.length());
      iter.copy(bl.length(), bp.c_str() + SUPERBLOCK_HEADER_PREFIX);
      DEBUG("doing writeout");
      // 等整块写入成功后格式化流程才能继续。
      return do_write(device, 0, bp);
    });
}

// 读取连续区间并要求设备完整填充请求长度。
static read_ertr::future<> do_read(
  seastar::file &device,
  uint64_t offset,
  size_t len,
  bufferptr &bptr)
{
  LOG_PREFIX(ZBDSegmentManager::do_read);
  // 接收区必须至少能容纳请求字节数。
  assert(len <= bptr.length());
  DEBUG("offset 0x{:x} len 0x{:x}",
    offset,
    len);
  // 从指定物理字节偏移直接读入调用方提供的内存。
  return device.dma_read(
    offset,
    bptr.c_str(),
    len
  ).handle_exception(
    [FNAME](auto e) -> read_ertr::future<size_t> {
      ERROR("dma_read got error {}",
        e);
      // 将异步读异常映射到设备读错误。
      return crimson::ct_error::input_output_error::make();
    }
  ).then([len](auto result) -> read_ertr::future<> {
    // 短读不能作为完整数据交付，也不在此自动补读。
    if (result != len) {
      return crimson::ct_error::input_output_error::make();
    }
    return read_ertr::now();
  });
}

// 用一次向量读取填充多个目标，并核验合计字节数。
static read_ertr::future<> do_readv(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  std::vector<bufferptr> ptrs)
{
  LOG_PREFIX(block_do_readv);
  std::vector<iovec> iov;
  size_t len = 0;
  // 逐项提取裸地址和长度，底层存储须保持到读取完成。
  for (auto &ptr : ptrs) {
    iov.emplace_back(ptr.c_str(), ptr.length());
    len += ptr.length();
  }
  TRACE("{} poffset=0x{:x}~0x{:x} {} buffers",
    device_id_printer_t{device_id}, offset, len, ptrs.size());
  // 移交向量描述，完成回调只保留核验所需的长度等信息。
  return device.dma_read(offset, std::move(iov)
  ).handle_exception(
    //FIXME: this is a little bit tricky, since seastar::future<T>::handle_exception
    //	returns seastar::future<T>, to return an crimson::ct_error, we have to create
    //	a seastar::future<T> holding that crimson::ct_error. This is not necessary
    //	once seastar::future<T>::handle_exception() returns seastar::futurize_t<T>
    [FNAME, device_id, offset, len](auto e) -> read_ertr::future<size_t>
  {
    ERROR("{} poffset=0x{:x}~0x{:x} got error -- {}",
          device_id_printer_t{device_id}, offset, len, e);
    // 设备异常通过带类型的读错误返回。
    return crimson::ct_error::input_output_error::make();
  }).then([FNAME, device_id, offset, len](auto result) -> read_ertr::future<> {
    // 总字节数不匹配时即使部分目标已填充也报告失败。
    if (result != len) {
      ERROR("{} poffset=0x{:x}~0x{:x} read len=0x{:x} inconsistent",
            device_id_printer_t{device_id}, offset, len, result);
      return crimson::ct_error::input_output_error::make();
    }
    TRACE("{} poffset=0x{:x}~0x{:x} done", device_id_printer_t{device_id}, offset, len);
    return read_ertr::now();
  });
}

// 从首块校验格式标记并恢复分区布局。
static
ZBDSegmentManager::access_ertr::future<device_superblock_t>
read_metadata(seastar::file &device, seastar::stat_data sd)
{
  // 按设备报告的块长申请页对齐缓冲区，保留到解码完成。
  return seastar::do_with(
    bufferptr(ceph::buffer::create_page_aligned(sd.block_size)),
    [=, &device](auto &bp) {
      // 从零偏移读满首块，读取失败时不会尝试解码。
      return do_read(
	device,
	0,
	bp.length(),
	bp
      ).safe_then([=, &bp] {
        LOG_PREFIX(ZBDSegmentManager::read_metadata);
	// verify magic at offset 0
	superblock_magic_t disk_magic;
	std::memcpy(disk_magic.data(), bp.c_str(), SUPERBLOCK_MAGIC_SIZE);
	// 格式标记不符直接终止，不把未知布局当作空设备。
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
	// 跳过固定头部，只从编码区开始解析。
	bl.append(bp.c_str() + SUPERBLOCK_HEADER_PREFIX,
		  bp.length() - SUPERBLOCK_HEADER_PREFIX);
	device_superblock_t ret;
	auto bliter = bl.cbegin();
        try {
	  // 从缓冲链恢复分片数组和设备配置。
	  decode(ret, bliter);
        // 编码损坏会终止进程，不进入普通读错误重试路径。
        } catch (...) {
          ERROR("got decode error!");
          ceph_abort_msg("failed to decode superblock");
        }
        // 先验证布局约束，再向调用方交付元数据。
        ret.validate();
	return ZBDSegmentManager::access_ertr::future<device_superblock_t>(
	  ZBDSegmentManager::access_ertr::ready_future_marker{},
	  ret);
      });
    });
}

// 启动前通过磁盘布局确定需要多少逻辑分片。
ZBDSegmentManager::read_ertr::future<uint32_t> ZBDSegmentManager::get_shard_nums()
{
  // 以读写方式打开设备，获取首块读取所需的属性。
  return open_device(
    device_path, seastar::open_flags::rw
  ).safe_then([this](auto p) {
    // 探测句柄移入当前实例，本函数没有显式关闭步骤。
    device = std::move(p.first);
    auto sd = p.second;
    // 等首块完整读取并通过校验后才能使用分片数。
    return read_metadata(device, sd);
  }).safe_then([this](auto meta){
    // 核对设备号和设备类型，防止套用其他设备的布局。
    ceph_assert(meta.config.spec.id == get_device_id());
    ceph_assert(meta.config.spec.dtype == get_device_type());
    // 返回格式化时记录的分片数，是否要求等于当前核数由布局校验配置决定。
    return read_ertr::make_ready_future<uint32_t>(meta.shard_num);
  }).handle_error(
    // 探测设备或读取布局失败按断言路径处理。
    crimson::ct_error::assert_all(
      "Invalid error in ZBDSegmentManager::get_shard_nums"
  ));
}

// 在分发挂载前先核对分区命令所需的访问方式。
ZBDSegmentManager::mount_ret ZBDSegmentManager::mount()
{
  LOG_PREFIX(ZBDSegmentManager::mount);
  // 分区控制依赖内核接口，配置了 SPDK 传输地址则直接返回输入输出错误。
  if (!crimson::common::local_conf().get_val<std::string>(
        "seastore_spdk_transport_id").empty()) {
    ERROR("seastore_spdk_transport_id is set but device type is ZBD; "
          "SPDK is not supported for zoned (ZNS) devices. Unset it or use a "
          "non-zoned device.");
    return crimson::ct_error::input_output_error::make();
  }
  // 各核分别挂载本地管理器组。
  return shard_devices.invoke_on_all([](auto &local_device) {
    // 每核依次打开实例，单实例错误在此进入断言路径。
    return seastar::do_for_each(local_device.mshard_devices, [](auto& mshard_device) {
      return mshard_device->shard_mount(
      ).handle_error(
        crimson::ct_error::assert_all(
          "Invalid error in ZBDSegmentManager::mount"
      ));
    });
  });
}

// 恢复本实例的寻址参数，不在挂载时重置任何分区。
ZBDSegmentManager::mount_ret ZBDSegmentManager::shard_mount()
{
  // 为当前实例独立打开设备。
  return open_device(
    device_path, seastar::open_flags::rw
  ).safe_then([=, this](auto p) {
    // 保留文件句柄供后续分区命令和数据读写使用。
    device = std::move(p.first);
    auto sd = p.second;
    // 从共享首块恢复所有分片的物理位置。
    return read_metadata(device, sd);
  }).safe_then([=, this](auto meta){
    // 核对磁盘配置与当前设备身份。
    ceph_assert(meta.config.spec.id == get_device_id());
    ceph_assert(meta.config.spec.dtype == get_device_type());
    LOG_PREFIX(ZBDSegmentManager::shard_mount);
    // 以核内索引乘当前核数再加核号，得到磁盘分片序号。
    if(seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index >= meta.shard_num) {
      INFO("{} shard_id {} out of range {}",
        device_id_printer_t{get_device_id()},
        seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index,
        meta.shard_num);
      // 多出的实例没有对应数据区，标为无效并正常结束。
      shard_status = false;
      return mount_ertr::now();
    }
    // 仅有效实例保存本分片起点和完整设备布局。
    shard_info = meta.shard_infos[seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index];
    metadata = meta;
    return mount_ertr::now();
  });
}

// 格式化先在主实例重置设备并写布局，再由各实例读取。
ZBDSegmentManager::mkfs_ret ZBDSegmentManager::mkfs(
  device_config_t config)
{
  LOG_PREFIX(ZBDSegmentManager::mkfs);
  // 在任何重置动作之前拒绝不支持的 SPDK 配置。
  if (!crimson::common::local_conf().get_val<std::string>(
        "seastore_spdk_transport_id").empty()) {
    ERROR("seastore_spdk_transport_id is set but device type is ZBD; "
          "SPDK is not supported for zoned (ZNS) devices. Unset it or use a "
          "non-zoned device.");
    return crimson::ct_error::input_output_error::make();
  }
  // 由发起核的首个实例执行一次全盘初始化。
  return shard_devices.local().mshard_devices[0]->primary_mkfs(config
    ).safe_then([this] {
    // 主阶段成功后再向各核分发读回操作。
    return shard_devices.invoke_on_all([](auto &local_device) {
      // 同一核依次初始化各实例，读回失败走断言路径。
      return seastar::do_for_each(local_device.mshard_devices, [](auto& mshard_device) {
        return mshard_device->shard_mkfs(
        ).handle_error(
          crimson::ct_error::assert_all(
            "Invalid error in ZBDSegmentManager::mkfs"
        ));
      });
    });
  });
}

// 查询分区参数，重置设备并生成新的共享超级块。
ZBDSegmentManager::mkfs_ret ZBDSegmentManager::primary_mkfs(
  device_config_t config)
{
  LOG_PREFIX(ZBDSegmentManager::primary_mkfs);
  INFO("starting, device_path {}", device_path);
  // 保持临时文件、设备属性及各项查询结果跨异步步骤有效。
  return seastar::do_with(
    seastar::file{},
    seastar::stat_data{},
    device_superblock_t{},
    size_t(),
    size_t(),
    size_t(),
    size_t(),
    [=, this]
    (auto &device,
     auto &stat,
     auto &sb,
     auto &zone_size_sects,
     auto &nr_zones,
     auto &size,
     auto &nr_cnv_zones) {
      // 先取得可执行分区控制命令的读写句柄。
      return open_device(
	device_path,
	seastar::open_flags::rw
      ).safe_then([=, this, &device, &stat, &sb, &zone_size_sects, &nr_zones, &size, &nr_cnv_zones](auto p) {
	// 保存文件和属性，后续命令依次填充布局参数。
	device = p.first;
	stat = p.second;
	// 先查询整盘分区数量，用于确定重置范围和报告长度。
	return device.ioctl(
	  BLKGETNRZONES,
	  (void *)&nr_zones
	).then([&](int ret) {
	  // 没有可用分区时构造系统异常，中止后续探测和写入。
	  if (nr_zones == 0) {
	    return seastar::make_exception_future<int>(
	      std::system_error(std::make_error_code(std::errc::io_error)));
	  }
	  // 分区长度按扇区回填，不能直接当字节数使用。
	  return device.ioctl(BLKGETZONESZ, (void *)&zone_size_sects);
	}).then([&](int ret) {
          // 确认跨度非零后才能构造完整的重置范围。
          ceph_assert(zone_size_sects);
	  // 先发起全盘重置，若重置成功而后续步骤失败，原数据不会恢复。
	  return reset_device(device, zone_size_sects, nr_zones);
        }).then([&] {
          // 重置完成后查询整盘字节容量。
          return get_blk_dev_size(device);
	}).then([&](auto devsize) {
          size = devsize;
	  // 统计布局起点需要跳过的常规分区数。
	  return get_nr_cnv_zones(device, nr_zones);
	}).then([&](auto cnv_zones) {
	  DEBUG("Found {} conventional zones", cnv_zones);
	  nr_cnv_zones = cnv_zones;
	  // 另取分区可写容量，不能以物理跨度替代。
	  return get_zone_capacity(device, nr_zones);
	}).then([&, FNAME, config](auto zone_capacity_sects) {
          // 零容量无法形成可分配的段。
          ceph_assert(zone_capacity_sects);
          DEBUG("zone_size in sectors {}, zone_capacity in sectors {}",
                zone_size_sects, zone_capacity_sects);
	  // 结合设备容量、分区数量及两种扇区长度计算各核布局。
	  sb = make_metadata(
            size,
	    config,
	    stat,
	    zone_size_sects,
	    zone_capacity_sects,
	    nr_cnv_zones,
	    nr_zones);
          // 核对设备号后先缓存布局，此时首块尚未写入。
          ceph_assert(sb.config.spec.id == device_id);
	  metadata = sb;
	  stats.metadata_write.increment(
	    ceph::encoded_sizeof<device_superblock_t>(sb));
	  DEBUG("Wrote to stats.");
	  // 将新布局提交到设备偏移零处。
	  return write_metadata(device, sb);
	}).finally([&, FNAME] {
	  DEBUG("Closing device.");
	  // 打开成功后的探测或写入无论成败都尝试关闭临时文件。
	  return device.close(); 
	}).safe_then([FNAME] {
	  DEBUG("Returning from mkfs.");
	  // 成功路径等待关闭完成后才通知其他实例读回。
	  return mkfs_ertr::now();
	});
      });
    });
}

// 每个本地实例读回主阶段写入的布局，无需再建状态表。
ZBDSegmentManager::mkfs_ret ZBDSegmentManager::shard_mkfs()
{
  LOG_PREFIX(ZBDSegmentManager::shard_mkfs);
  INFO("starting, device_path {}", get_device_path());
  // 打开临时访问所需的设备文件并取得块长。
  return open_device(
    device_path, seastar::open_flags::rw
  ).safe_then([=, this](auto p) {
    device = std::move(p.first);
    auto sd = p.second;
    // 读首块并验证共享元数据。
    return read_metadata(device, sd);
  }).safe_then([=, this](auto meta){
    // 核对身份后按执行核号取分片，此处未叠加核内索引。
    ceph_assert(meta.config.spec.id == get_device_id());
    ceph_assert(meta.config.spec.dtype == get_device_type());
    shard_info = meta.shard_infos[seastar::this_shard_id()];
    metadata = meta;
    // 在读回成功路径关闭句柄，读取失败会跳过此回调。
    return device.close();
  }).safe_then([FNAME] {
    DEBUG("Returning from shard_mkfs.");
    return mkfs_ertr::now();
  });
}

// Return range of sectors to operate on.
// 将分片起点和段跨度从字节换算成内核要求的扇区范围。
struct blk_zone_range make_range(
  segment_id_t id,
  size_t segment_size,
  size_t first_segment_offset)
{
  // 起点包含前序分片，长度覆盖整段物理区间而非仅可写部分。
  return blk_zone_range{
    (id.device_segment_id() * (segment_size >> SECT_SHIFT)
                           + (first_segment_offset >> SECT_SHIFT)),
    (segment_size >> SECT_SHIFT)
  };
}

// 单段控制命令统一以输入输出错误报告失败。
using blk_zone_op_ertr = crimson::errorator<
  crimson::ct_error::input_output_error>;
// 完成结果仅表示命令成败，不返回新的硬件写指针。
using blk_zone_op_ret = blk_zone_op_ertr::future<>;
// 将段生命周期操作转换成内核分区命令并检查完成结果。
blk_zone_op_ret blk_zone_op(seastar::file &device,
		            blk_zone_range &range,
			    zone_op op) {
  LOG_PREFIX(ZBDSegmentManager::blk_zone_op);

  unsigned long ioctl_op = 0;
  // 根据调用阶段选择操作，同一个范围可用于打开、结束或重置。
  switch (op) {
    using enum zone_op;
    // 显式打开目标分区，允许后续追加。
    case OPEN:
      ioctl_op = BLKOPENZONE;
      break;
    // 封尾使用完成命令，结束该分区本轮写入。
    case FINISH:
      ioctl_op = BLKFINISHZONE;
      break;
    // 回收时重置分区，允许下轮从头写入。
    case RESET:
      ioctl_op = BLKRESETZONE;
      break;
    // 普通关闭命令与封尾分开，本文件关段路径未选用它。
    case CLOSE:
      ioctl_op = BLKCLOSEZONE;
      break;
    // 未识别的枚举没有有效命令号，进入断言路径。
    default:
      ERROR("Invalid zone operation {}", op);
      ceph_assert(ioctl_op);
  }

  // 范围由外层异步作用域持有，直到控制调用返回。
  return device.ioctl(
    ioctl_op,
    &range
  ).then_wrapped([=](auto f) -> blk_zone_op_ret {
    // 异步请求本身失败时直接转为输入输出错误。
    if (f.failed()) {
      ERROR("{} ioctl failed", op);
      return crimson::ct_error::input_output_error::make();
    } else {
      int ret = f.get();
      // 正常返回还须检查内核返回码，只有零表示成功。
      if (ret == 0) {
	return seastar::now();
      } else {
        ERROR("{} ioctl failed with return code {}", op, ret);
	// 非零结果与异步异常向上报告相同错误。
	return crimson::ct_error::input_output_error::make();
      }
    }
  });
}

// 根据上层分配的段号打开对应分区，成功后才发放句柄。
ZBDSegmentManager::open_ertr::future<SegmentRef> ZBDSegmentManager::open(
  segment_id_t id)
{
  LOG_PREFIX(ZBDSegmentManager::open);
  // 保留内核引用的扇区范围直到打开完成。
  return seastar::do_with(
    blk_zone_range{},
    [=, this](auto &range) {
      // 由本分片起点和完整段跨度定位，依赖上层传入有效段号。
      range = make_range(
	id,
	metadata.segment_size,
        shard_info.first_segment_offset);
      // 直接请求设备打开分区，没有本地空闲状态表检查。
      return blk_zone_op(
	device,
	range,
	zone_op::OPEN
      );
    }
  ).safe_then([=, this] {
    DEBUG("segment {}, open successful", id);
    // 打开失败不会进入创建段引用的回调。
    return open_ertr::future<SegmentRef>(
      open_ertr::ready_future_marker{},
      SegmentRef(new ZBDSegment(*this, id))
    );
  });
}

// 清理器归还一段时重置其对应的完整分区。
ZBDSegmentManager::release_ertr::future<> ZBDSegmentManager::release(
  segment_id_t id) 
{
  LOG_PREFIX(ZBDSegmentManager::release);
  DEBUG("Resetting zone/segment {}", id);
  // 为异步重置保留稳定的范围存储。
  return seastar::do_with(
    blk_zone_range{},
    [=, this](auto &range) {
      // 按本分片物理起点计算待回收的扇区区间。
      range = make_range(
	id,
	metadata.segment_size,
        shard_info.first_segment_offset);
      // 由上层判定段已可回收，此处直接向设备发出重置。
      return blk_zone_op(
	device,
	range,
	zone_op::RESET
      );
    }
  ).safe_then([=] {
    DEBUG("segment release successful");
    // 重置成功后才通知清理器可以更新空闲记录。
    return release_ertr::now();
  });
}

// 读取多个目标时按合计长度检查单段容量。
SegmentManager::read_ertr::future<> ZBDSegmentManager::readv(
  paddr_t addr,
  std::vector<bufferptr> ptrs)
{
  LOG_PREFIX(ZBDSegmentManager::readv);
  size_t len = 0;
  // 逐项累计目标长度，得到连续源区间的总字节数。
  for (auto &ptr : ptrs) {
    len += ptr.length();
  }
  auto& seg_addr = addr.as_seg_paddr();
  // 段号不能越过当前分片分配到的段数。
  if (seg_addr.get_segment_id().device_segment_id() >= get_num_segments()) {
    ERROR("invalid segment {}",
      seg_addr.get_segment_id().device_segment_id());
    return crimson::ct_error::invarg::make();
  }
  
  // 读末端不得进入物理分区尾部的不可用区间。
  if (seg_addr.get_segment_off() + len > metadata.segment_capacity) {
    ERROR("invalid read offset {}, len 0x{:x}",
      addr,
      len);
    return crimson::ct_error::invarg::make();
  }
  // 按完整跨度换算设备地址，再移交目标向量。
  return do_readv(
    get_device_id(),
    device,
    get_offset(addr),
    std::move(ptrs));
}

// 从一个分区的有效字节范围读取连续数据。
SegmentManager::read_ertr::future<> ZBDSegmentManager::read(
  paddr_t addr,
  size_t len,
  ceph::bufferptr &out)
{
  LOG_PREFIX(ZBDSegmentManager::read);
  auto& seg_addr = addr.as_seg_paddr();
  // 排除不存在的段后才可换算物理位置。
  if (seg_addr.get_segment_id().device_segment_id() >= get_num_segments()) {
    ERROR("invalid segment {}",
      seg_addr.get_segment_id().device_segment_id());
    return crimson::ct_error::invarg::make();
  }
  
  // 使用可写容量限制读范围，越界请求整体拒绝。
  if (seg_addr.get_segment_off() + len > metadata.segment_capacity) {
    ERROR("invalid read offset {}, len 0x{:x}",
      addr,
      len);
    return crimson::ct_error::invarg::make();
  }
  // 此处不查段状态，直接将读取结果交给调用方。
  return do_read(
    device,
    get_offset(addr),
    len,
    out);
}

// 封尾时结束整个分区，传入的写指针不改变命令范围。
Segment::close_ertr::future<> ZBDSegmentManager::segment_close(
  segment_id_t id, segment_off_t write_pointer)
{
  LOG_PREFIX(ZBDSegmentManager::segment_close);
  // 让扇区范围在异步命令执行期间保持有效。
  return seastar::do_with(
    blk_zone_range{},
    [=, this](auto &range) {
      // 用完整段跨度定位，包含未写满的尾部。
      range = make_range(
	id,
	metadata.segment_size,
        shard_info.first_segment_offset);
      // 请求结束本轮写入，成功后须重置分区才能从头复用。
      return blk_zone_op(
	device,
	range,
	zone_op::FINISH
      );
    }
  ).safe_then([=] {
    DEBUG("zone finish successful");
    // 只有设备确认完成才向段分配器报告关段成功。
    return Segment::close_ertr::now();
  });
}

// 把段句柄检查过的写请求转换成设备向量写。
Segment::write_ertr::future<> ZBDSegmentManager::segment_write(
  paddr_t addr,
  ceph::bufferlist bl,
  bool ignore_check)
{
  LOG_PREFIX(ZBDSegmentManager::segment_write);
  // 断言设备归属和长度对齐，布尔参数不会跳过这些断言。
  assert(addr.get_device_id() == get_device_id());
  assert((bl.length() % metadata.block_size) == 0);
  auto& seg_addr = addr.as_seg_paddr();
  DEBUG("write to segment {} at offset 0x{:x}, physical offset 0x{:x}, len 0x{:x}",
    seg_addr.get_segment_id(),
    seg_addr.get_segment_off(),
    get_offset(addr),
    bl.length());
  stats.data_write.increment(bl.length());
  // 按物理位置移交缓冲链，由下层重组对齐并检查各批结果。
  return do_writev(
    get_device_id(),
    device, 
    get_offset(addr), 
    std::move(bl), 
    metadata.block_size);
}

// 返回当前实例所保存的缓存设备集合引用。
device_set_t& ZBDSegmentManager::get_cache_devices()
{
  return metadata.config.cache_devices;
};

// 从读回的布局中取得关联的数据设备集合。
device_set_t& ZBDSegmentManager::get_data_devices()
{
  return metadata.config.data_devices;
}

// 读取设备规格的识别值，与首块格式标记分开。
magic_t ZBDSegmentManager::get_magic() const
{
  return metadata.config.spec.magic;
};

// 句柄对外提供可写容量，供分配器确定段尾位置。
segment_off_t ZBDSegment::get_write_capacity() const
{
  return manager.get_segment_size();
}

// 关闭管理器持有的文件，不改变单个分区的状态记录。
SegmentManager::close_ertr::future<> ZBDSegmentManager::close()
{
  // 有文件时等待异步关闭，否则直接完成。
  if (device) {
    return device.close();
  }
  return seastar::now();
}

// 将段号和当前软件指针交给管理器执行封尾命令。
Segment::close_ertr::future<> ZBDSegment::close()
{
  return manager.segment_close(id, write_pointer);
}

// 顺序写要求新数据恰好从当前软件指针开始。
Segment::write_ertr::future<> ZBDSegment::write(
  segment_off_t offset, ceph::bufferlist bl)
{
  LOG_PREFIX(ZBDSegment::write);
  // 回写、跳写或起点不对齐均返回参数错误。
  if (offset != write_pointer || offset % manager.metadata.block_size != 0) {
    ERROR("Segment offset and zone write pointer mismatch. "
          "segment {} segment-offset 0x{:x} write pointer 0x{:x}",
          id, offset, write_pointer);
    return crimson::ct_error::invarg::make();
  }
  // 即使物理分区还有空间，也不能超过报告的可写容量。
  if (offset + bl.length() > manager.metadata.segment_capacity) {
    return crimson::ct_error::enospc::make();
  }
  
  // 在等待设备前预留本次范围，写失败不会自动校正软件指针。
  write_pointer = offset + bl.length();
  // 以原起点构造分段地址，实际完成由向量写结果决定。
  return manager.segment_write(paddr_t::make_seg_paddr(id, offset), bl);
}

// 分轮追加全零数据以推进硬件写入位置。
Segment::write_ertr::future<> ZBDSegment::write_padding_bytes(
  size_t padding_bytes)
{
  LOG_PREFIX(ZBDSegment::write_padding_bytes);
  DEBUG("Writing 0x{:x} padding bytes to segment {} at wp 0x{:x}",
        padding_bytes, id, write_pointer);

  // 剩余字节数保存在循环回调中，上一轮成功后才开始下一轮。
  return crimson::repeat([padding_bytes, this] () mutable {
    size_t bufsize = 0;
    // 宏值为 4194304 字节，每轮最多写 4 MiB，末轮只写余量。
    if (padding_bytes >= MAX_PADDING_SIZE) {
      bufsize = MAX_PADDING_SIZE;
    } else {
      bufsize = padding_bytes;
    }

    // 扣除本轮计划写入量，剩余值供成功回调决定是否继续。
    padding_bytes -= bufsize;
    // 按本轮大小申请页对齐内存，写入内容全部置零。
    bufferptr bp(ceph::buffer::create_page_aligned(bufsize));
    bp.zero();
    bufferlist padd_bl;
    // 将零缓冲区加入普通段写路径，共用顺序和容量检查。
    padd_bl.append(bp);
    // 从当前指针追加，失败则停止循环，已完成的填充不会撤回。
    return write(write_pointer, padd_bl).safe_then([padding_bytes]() {
      // 只有最后一批写成功才通知调用方可以写段尾。
      if (padding_bytes == 0) {
        return write_ertr::make_ready_future<seastar::stop_iteration>(seastar::stop_iteration::yes);
      } else {
        // 仍有余量时以更新后的指针开始下一轮。
        return write_ertr::make_ready_future<seastar::stop_iteration>(seastar::stop_iteration::no);
      }
    });
  });
}

// Advance write pointer, to given offset.
// 分配器写段尾前用此入口填满当前写入位置与段尾之间的空隙。
Segment::write_ertr::future<> ZBDSegment::advance_wp(
  segment_off_t offset)
{
  LOG_PREFIX(ZBDSegment::advance_wp);

  DEBUG("Advancing write pointer from 0x{:x} to 0x{:x}", write_pointer, offset);
  // 顺序写分区不支持倒退，拒绝后保持原位置。
  if (offset < write_pointer) {
    return crimson::ct_error::invarg::make();
  }

  // 目标和当前指针均以段内字节计，差值就是填充长度。
  size_t padding_bytes = offset - write_pointer;

  // 已在目标位置时无需分配缓冲区或提交空写。
  if (padding_bytes == 0) {
    return write_ertr::now();
  }

  // 调用者必须保证空隙能按完整设备块填充。
  assert(padding_bytes % manager.metadata.block_size == 0);

  // 容量在各轮实际写入时检查，先前成功的轮次可能已推进指针。
  return write_padding_bytes(padding_bytes);
}

}
