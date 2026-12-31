// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab


#include <stdexcept>

#include <seastar/core/reactor.hh>

#include "include/buffer.h"

#include "crimson/common/config_proxy.h"
#include "crimson/common/errorator-utils.h"

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/block_io_driver.h"
#ifdef HAVE_CRIMSON_SPDK
#include "crimson/os/seastore/spdk_block_io_driver.h"
#endif

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

// 默认按页对齐分配指定字节数，所有权交给封装它的缓冲区。
ceph::unique_leakable_ptr<ceph::buffer::raw>
BlockIODriver::alloc_io_buffer(size_t len)
{
  return ceph::buffer::create_page_aligned(len);
}

// ---------------------------------------------------------------------------
// Kernel/io_uring raw block I/O helpers.
//
// These are the long-standing BlockSegmentManager do_* helpers, moved here
// unchanged so both backends share a single implementation. They are kept as
// namespace-scope free functions (rather than member functions of the
// anonymous-namespace driver below) so the parallel_for_each lambdas retain
// linkage.
// ---------------------------------------------------------------------------

// 沿用驱动的错误集合，让辅助函数能直接接入上层写请求。
using write_ertr = BlockIODriver::write_ertr;
// 读取失败也统一通过类型化的 I/O 错误上报。
using read_ertr = BlockIODriver::read_ertr;

// 向已打开的文件写一个连续缓冲区，设备号只用于标识请求。
static write_ertr::future<> do_write(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  bufferptr &bptr)
{
  LOG_PREFIX(block_io_driver_do_write);
  // 以缓冲区实际字节数作为提交长度和完成时的核对依据。
  auto len = bptr.length();
  TRACE("{} poffset=0x{:x}~0x{:x} ...",
        device_id_printer_t{device_id}, offset, len);
  // 从绝对字节偏移开始借用源内存，调用方须保持它有效直到写结束。
  return device.dma_write(
    offset,
    bptr.c_str(),
    len
  ).handle_exception(
    [FNAME, device_id, offset, len](auto e) -> write_ertr::future<size_t> {
    ERROR("{} poffset=0x{:x}~0x{:x} got error -- {}",
          device_id_printer_t{device_id}, offset, len, e);
    // 把异步异常转换为写接口允许的错误，跳过正常的长度检查。
    return crimson::ct_error::input_output_error::make();
  }).then([FNAME, device_id, offset, len](auto result) -> write_ertr::future<> {
    // 即使内核没有抛异常，短写也不能算整块成功。
    if (result != len) {
      ERROR("{} poffset=0x{:x}~0x{:x} write len=0x{:x} inconsistent",
            device_id_printer_t{device_id}, offset, len, result);
      // 已写的前缀可能留在设备上，这里不补写也不回滚。
      return crimson::ct_error::input_output_error::make();
    }
    TRACE("{} poffset=0x{:x}~0x{:x} done", device_id_printer_t{device_id}, offset, len);
    // 只确认这次 DMA 写满，事务提交仍由日志层排序。
    return write_ertr::now();
  });
}

// 将一条连续设备区间的写入拆成可并发提交的向量批次。
static write_ertr::future<> do_writev(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  bufferlist&& bl,
  size_t block_size)
{
  LOG_PREFIX(block_io_driver_do_writev);
  TRACE("{} poffset=0x{:x}~0x{:x}, {} buffers",
        device_id_printer_t{device_id}, offset, bl.length(), bl.get_num_buffers());

  // writev requires each buffer to be aligned to the disks' block
  // size, we need to rebuild here
  // 按设备块大小重整分片，避免仅总长度对齐而单个向量不满足要求。
  bl.rebuild_aligned(block_size);

  // 让向量描述和持有底层内存的缓冲链一起存活到各批写结束。
  return seastar::do_with(
    // 从重整后的链生成带相对偏移和总长度的各批描述。
    bl.prepare_iovs(),
    std::move(bl),
    [&device, device_id, offset, FNAME](auto& iovs, auto& bl)
  {
    // 各批按自己的位置写入，完成顺序不决定数据排列。
    return write_ertr::parallel_for_each(
      iovs,
      [&device, device_id, offset, FNAME](auto& p) mutable
    {
      // 每批起点相对于整条缓冲链，叠加请求起点得到设备绝对字节位置。
      auto off = offset + p.offset;
      // 在移交向量前保存该批应写的总字节数。
      auto len = p.length;
      auto& iov = p.iov;
      TRACE("{} poffset=0x{:x}~0x{:x} dma_write ...",
            device_id_printer_t{device_id}, off, len);
      // 只移动描述符，指向的数据仍由外层缓冲链持有。
      return device.dma_write(off, std::move(iov)
      ).handle_exception(
        [FNAME, device_id, off, len](auto e) -> write_ertr::future<size_t>
      {
        ERROR("{} poffset=0x{:x}~0x{:x} dma_write got error -- {}",
              device_id_printer_t{device_id}, off, len, e);
	// 单批异常使聚合写失败，其他已提交的批次可能已写入。
	return crimson::ct_error::input_output_error::make();
      }).then([FNAME, device_id, off, len](size_t written) -> write_ertr::future<> {
	// 按批核对完成量，不能用其他批次的成功掩盖短写。
	if (written != len) {
          ERROR("{} poffset=0x{:x}~0x{:x} dma_write len=0x{:x} inconsistent",
                device_id_printer_t{device_id}, off, len, written);
	  // 将长度不符也交给并行操作的错误通道。
	  return crimson::ct_error::input_output_error::make();
	}
        TRACE("{} poffset=0x{:x}~0x{:x} dma_write done",
              device_id_printer_t{device_id}, off, len);
	// 此处只完成一个批次，外层仍须等待其余请求。
	return write_ertr::now();
      });
    });
  });
}

// 从设备连续读取指定字节数，允许目标缓冲区比请求更大。
static read_ertr::future<> do_read(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  size_t len,
  bufferptr &bptr)
{
  LOG_PREFIX(block_io_driver_do_read);
  TRACE("{} poffset=0x{:x}~0x{:x} ...", device_id_printer_t{device_id}, offset, len);
  // 先检查目标容量，防止 DMA 越过调用方提供的内存。
  assert(len <= bptr.length());
  // 直接写入借用的目标地址，完成前调用方不能回收该内存。
  return device.dma_read(
    offset,
    bptr.c_str(),
    len
  ).handle_exception(
    //FIXME: this is a little bit tricky, since seastar::future<T>::handle_exception
    //	returns seastar::future<T>, to return an crimson::ct_error, we have to create
    //	a seastar::future<T> holding that crimson::ct_error. This is not necessary
    //	once seastar::future<T>::handle_exception() returns seastar::futurize_t<T>
    [FNAME, device_id, offset, len](auto e) -> read_ertr::future<size_t>
  {
    ERROR("{} poffset=0x{:x}~0x{:x} got error -- {}",
          device_id_printer_t{device_id}, offset, len, e);
    // 保留异常状态向上传递，避免将失败解释为读到零字节。
    return crimson::ct_error::input_output_error::make();
  }).then([FNAME, device_id, offset, len](auto result) -> read_ertr::future<> {
    // 返回字节数必须等于请求长度，不能把未填满的尾部交给解码器。
    if (result != len) {
      ERROR("{} poffset=0x{:x}~0x{:x} read len=0x{:x} inconsistent",
            device_id_printer_t{device_id}, offset, len, result);
      return crimson::ct_error::input_output_error::make();
    }
    TRACE("{} poffset=0x{:x}~0x{:x} done", device_id_printer_t{device_id}, offset, len);
    // 只有请求覆盖的前缀可作为本次读取结果使用。
    return read_ertr::now();
  });
}

// 将设备上的连续字节流按目标缓冲区顺序分散读取。
static read_ertr::future<> do_readv(
  device_id_t device_id,
  seastar::file &device,
  uint64_t offset,
  std::vector<bufferptr> ptrs)
{
  LOG_PREFIX(block_io_driver_do_readv);
  // 向量元素只记录地址和长度，不增加底层缓冲区的引用计数。
  std::vector<iovec> iov;
  // 从零累计全部目标的预期字节数。
  size_t len = 0;
  // 依次登记每个目标，保持调用方给出的切分顺序。
  for (auto &ptr : ptrs) {
    iov.emplace_back(ptr.c_str(), ptr.length());
    len += ptr.length();
  }
  TRACE("{} poffset=0x{:x}~0x{:x} {} buffers",
    device_id_printer_t{device_id}, offset, len, ptrs.size());
  // 只移交向量，回调未捕获 ptrs，外部须另持目标内存直到读取结束。
  return device.dma_read(offset, std::move(iov)
  ).handle_exception(
    [FNAME, device_id, offset, len](auto e) -> read_ertr::future<size_t>
  {
    ERROR("{} poffset=0x{:x}~0x{:x} got error -- {}",
          device_id_printer_t{device_id}, offset, len, e);
    // 整次向量读共用一个错误结果，不逐段返回状态。
    return crimson::ct_error::input_output_error::make();
  }).then([FNAME, device_id, offset, len](auto result) -> read_ertr::future<> {
    // 总量不足时无法确认所有目标都已填满，整次读取报错。
    if (result != len) {
      ERROR("{} poffset=0x{:x}~0x{:x} read len=0x{:x} inconsistent",
            device_id_printer_t{device_id}, offset, len, result);
      return crimson::ct_error::input_output_error::make();
    }
    TRACE("{} poffset=0x{:x}~0x{:x} done", device_id_printer_t{device_id}, offset, len);
    // 所有分片合计读足才通知上层使用这批数据。
    return read_ertr::now();
  });
}

namespace {

// 将分段设备的绝对偏移请求转交当前分片的内核文件接口。
/**
 * KernelBlockIODriver
 *
 * Default transport: byte-addressed DMA against a seastar::file, backed by
 * io_uring (or the configured Seastar reactor backend) and the kernel NVMe
 * driver.
 */
class KernelBlockIODriver final : public BlockIODriver {
  // 打开后保存文件句柄，后续读写不再按路径查找设备。
  seastar::file device;

public:
  // 构造阶段不打开设备，实际访问推迟到 open。
  KernelBlockIODriver() = default;

  // 打开路径并返回后端划分空间所需的容量和对齐粒度。
  open_ertr::future<seastar::stat_data> open(
    const std::string &path,
    seastar::open_flags flags) final
  {
    LOG_PREFIX(KernelBlockIODriver::open);
    // 跟随符号链接取得实际目标的属性，供后续补齐设备信息。
    return seastar::file_stat(path, seastar::follow_symlink::yes
    ).then([this, path, flags, FNAME](auto stat) mutable {
      // 沿用调用方的访问标志，异步打开支持 DMA 的文件。
      return seastar::open_file_dma(path, flags
      ).then([this, stat, path, FNAME](auto file) mutable {
        // 保存打开的句柄，再通过该句柄查询设备容量。
        device = file;
        return device.size().then(
            [this, stat, path, FNAME](auto size) mutable {
          // 用实际可寻址字节数覆盖路径查询得到的大小。
          stat.size = size;
          // Use Seastar's DMA alignment for optimal I/O alignment; clamp to
          // laddr_t::UNIT_SIZE since SeaStore operates at 4 KiB granularity
          // and rejects smaller device-reported block sizes.
          // 写对齐和逻辑地址最小单位取较大值，作为上层块大小。
          stat.block_size = std::max<uint64_t>(device.disk_write_dma_alignment(),
                                               laddr_t::UNIT_SIZE);
          INFO("path={} successful, size=0x{:x}, block_size=0x{:x}",
               path, stat.size, stat.block_size);
          // 等两项几何参数都确定后再交给调用方。
          return stat;
        });
      });
    }).handle_exception([FNAME, path](auto e)
        -> open_ertr::future<seastar::stat_data> {
      ERROR("path={} got error -- {}", path, e);
      // 属性查询、打开和容量查询的异常均收敛为 I/O 错误。
      return crimson::ct_error::input_output_error::make();
    });
  }

  // 等待文件关闭完成后再兑现驱动的关闭请求。
  close_ertr::future<> close() final
  {
    return device.close().then([] {
      return close_ertr::now();
    });
  }

  // 复用本实例的文件句柄，源缓冲区仍由调用者持有。
  write_ertr::future<> write(
    device_id_t device_id,
    uint64_t offset,
    bufferptr &bptr) final
  {
    return do_write(device_id, device, offset, bptr);
  }

  // 将缓冲链和上层选定的块大小交给分批写路径。
  write_ertr::future<> writev(
    device_id_t device_id,
    uint64_t offset,
    bufferlist &&bl,
    size_t block_size) final
  {
    return do_writev(device_id, device, offset, std::move(bl), block_size);
  }

  // 透传请求长度，避免按目标容量多读相邻数据。
  read_ertr::future<> read(
    device_id_t device_id,
    uint64_t offset,
    size_t len,
    bufferptr &out) final
  {
    return do_read(device_id, device, offset, len, out);
  }

  // 移交缓冲区列表，按列表顺序填入连续的设备数据。
  read_ertr::future<> readv(
    device_id_t device_id,
    uint64_t offset,
    std::vector<bufferptr> ptrs) final
  {
    return do_readv(device_id, device, offset, std::move(ptrs));
  }
};

} // anonymous namespace

// 这里只选择块传输方式，设备空间采用何种分配后端已由上层决定。
BlockIODriverRef make_block_io_driver(
  const std::string &path,
  device_type_t dtype)
{
  // 传输标识取自当前配置，路径参数不参与这里的选择。
  auto trid = crimson::common::local_conf().get_val<std::string>(
    "seastore_spdk_transport_id");
  // 未指定标识时直接使用内核路径，即使编入了 SPDK 也一样。
  if (trid.empty()) {
    return std::make_unique<KernelBlockIODriver>();
  }
  // SPDK requested (transport id set).
  // 指定 SPDK 时拒绝需要分区命令的 ZBD，避免当普通块设备操作。
  if (dtype == device_type_t::ZBD) {
    // ZBD needs the ZNS command set, which BlockIODriver does not model — refuse
    // rather than silently fall back or corrupt a zoned namespace. ZBD never
    // routes through this factory in practice (see ZBDSegmentManager), but guard
    // here too for safety.
    throw std::invalid_argument(
      "seastore_spdk_transport_id is set but device type is ZBD; "
      "SPDK is not supported for zoned (ZNS) devices");
  }
// 只有编入支持才能用该标识构造驱动，否则在打开前同步抛错。
#ifdef HAVE_CRIMSON_SPDK
  return std::make_unique<SPDKBlockIODriver>(trid);
#else
  throw std::invalid_argument(
    "seastore_spdk_transport_id is set but this build has WITH_CRIMSON_SPDK=OFF");
#endif
}

}
