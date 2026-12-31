// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <vector>

#include <seastar/core/file.hh>
#include <seastar/core/future.hh>

#include "include/buffer_fwd.h"

#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"

namespace crimson::os::seastore {

// 分段块设备直接使用此接口，随机块的 NVMe 驱动继承它并另设工厂。
/**
 * BlockIODriver
 *
 * Shared low-level raw block I/O primitive used by both SeaStore backends:
 * the segmented backend (BlockSegmentManager) and the random-block backend
 * (NVMeBlockDevice). It abstracts byte-addressed DMA reads and writes against
 * an underlying device so the transport (kernel io_uring vs. SPDK polled NVMe)
 * can be swapped without touching the backends above it.
 *
 * A driver instance is owned by, and used on, a single Seastar shard. All
 * offsets are absolute byte offsets into the device.
 */
class BlockIODriver {
public:
  // 写接口按整次请求返回结果，无法报告部分成功的范围。
  using write_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 读错误通过异步结果传递，缓冲区内容不能充当成功标志。
  using read_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 接口允许区分权限、路径和介质错误，具体映射由实现决定。
  using open_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::permission_denied,
    crimson::ct_error::enoent>;
  // 调用者通过关闭结果等待底层句柄释放。
  using close_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;

  // 支持经基类指针销毁具体驱动，异步关闭另由调用方发起。
  virtual ~BlockIODriver() = default;

  // 按指定模式打开路径，返回设备字节容量与块大小。
  /// Open the underlying device and return its detected {size, block_size}.
  virtual open_ertr::future<seastar::stat_data> open(
    const std::string &path,
    seastar::open_flags flags) = 0;

  // 使用者应先结束对该设备的读写再关闭句柄。
  /// Close the underlying device.
  virtual close_ertr::future<> close() = 0;

  // 从给定位置写出整个源缓冲区，完成前须保留其内容。
  /// Write a single buffer at the given absolute device offset.
  virtual write_ertr::future<> write(
    device_id_t device_id,
    uint64_t offset,
    bufferptr &bptr) = 0;

  // 接收可重排的缓冲链，按给定块大小满足传输对齐要求。
  /// Scatter-write a bufferlist at the given absolute device offset.
  /// Buffers are re-aligned to block_size as required by the transport.
  virtual write_ertr::future<> writev(
    device_id_t device_id,
    uint64_t offset,
    bufferlist &&bl,
    size_t block_size) = 0;

  // 目标至少容纳请求的字节数，读取结果原地写入。
  /// Read len bytes at the given absolute device offset into out.
  virtual read_ertr::future<> read(
    device_id_t device_id,
    uint64_t offset,
    size_t len,
    bufferptr &out) = 0;

  // 连续读取各目标长度之和，调用者须在完成前保留目标存储。
  /// Gather-read at the given absolute device offset into ptrs.
  virtual read_ertr::future<> readv(
    device_id_t device_id,
    uint64_t offset,
    std::vector<bufferptr> ptrs) = 0;

  // 允许具体传输实现提供满足自身 DMA 约束的内存。
  /// Allocate a buffer suitable for DMA on this transport. The default is a
  /// plain page-aligned buffer; the SPDK driver overrides this to allocate
  /// from its registered hugepage pool, enabling the zero-copy paths.
  virtual ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_io_buffer(
    size_t len);
};
// 由使用该驱动的设备实例独占其生命周期。
using BlockIODriverRef = std::unique_ptr<BlockIODriver>;

// 构造只决定传输实现，实际设备探测在打开时进行。
/**
 * make_block_io_driver
 *
 * The single point that selects the I/O transport. Returns the SPDK driver
 * when seastore_spdk_transport_id is configured (and supported for dtype),
 * otherwise the kernel/io_uring driver. dtype lets the factory reject
 * transports that a device type cannot use (e.g. SPDK for ZBD/ZNS).
 *
 * Construction is synchronous and non-blocking for both transports (the SPDK
 * driver defers env init / device probe to open()), so the result is the
 * driver directly rather than a future.
 */
BlockIODriverRef make_block_io_driver(
  const std::string &path,
  device_type_t dtype);

}
