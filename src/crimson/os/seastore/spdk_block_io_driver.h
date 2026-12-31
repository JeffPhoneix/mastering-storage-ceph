// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>
#include <vector>

#include "crimson/os/seastore/block_io_driver.h"
#include "crimson/os/seastore/spdk_nvme_io.h"

namespace crimson::os::seastore {

// 分段后端先按设备号选定段管理器，交给本驱动的偏移均为命名空间内的绝对字节位置。
/**
 * SPDKBlockIODriver
 *
 * Tier-1 SPDK transport: a BlockIODriver whose data path runs over an SPDK NVMe
 * queue pair (polled from the Seastar reactor) instead of io_uring. Consumed by
 * the segmented backend; the RBM backend uses SPDKNVMeIODriver, which composes
 * the same spdk_nvme_io helper.
 *
 * One instance per shard. The transport id (PCI address) is supplied at
 * construction; open()'s path argument is ignored (the device is the transport
 * id). Buffers are allocated DMA-safe via alloc_io_buffer(); I/O whose buffer is
 * not already DMA-safe is bounced through a temporary hugepage buffer.
 */
class SPDKBlockIODriver final : public BlockIODriver {
public:
  // 工厂选中 SPDK 后只保存端点，直到 open 才连接控制器。
  explicit SPDKBlockIODriver(std::string transport_id)
    : transport_id(std::move(transport_id)) {}

  // 忽略文件路径和打开标志，待本分片可提交请求后返回容量和供 SeaStore 使用的块大小。
  open_ertr::future<seastar::stat_data> open(
    const std::string &path, seastar::open_flags flags) final;
  // 调用方应先等在途请求结束，关闭过程会撤销本实例对完成轮询的使用。
  close_ertr::future<> close() final;

  // 从 offset 起写入整个缓冲区，调用方须保持源数据有效且不变直到写完成。
  write_ertr::future<> write(
    device_id_t device_id, uint64_t offset, bufferptr &bptr) final;
  // 按列表顺序连续写入，总长度须为原生扇区的整数倍，单个片段可以不足一扇区。
  write_ertr::future<> writev(
    device_id_t device_id, uint64_t offset,
    bufferlist &&bl, size_t block_size) final;
  // 将 len 字节读入已有缓冲区，调用方须提供足够空间并持有到读取结束。
  read_ertr::future<> read(
    device_id_t device_id, uint64_t offset, size_t len, bufferptr &out) final;
  // 每个目标缓冲区独立发起读请求，起始偏移和各段长度都要按原生扇区对齐。
  read_ertr::future<> readv(
    device_id_t device_id, uint64_t offset, std::vector<bufferptr> ptrs) final;

  // 按字节申请可供设备直接访问的内存，复用的内容不保证清零。
  ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_io_buffer(size_t len) final;

private:
  // 配置值可以是裸 PCI 地址或完整的 SPDK 传输标识，也是查找共享控制器的键。
  std::string transport_id;
  // 每个实例持有自己的传输状态，同一控制器在同一分片上的队列对可由多个实例共用。
  spdk_nvme_io nvme;
};

}
