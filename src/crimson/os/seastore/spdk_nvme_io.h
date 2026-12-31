// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <optional>
#include <string>

#include <seastar/core/future.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/internal/poll.hh>   // complete seastar::reactor::poller
#include <seastar/core/timer.hh>
#include <seastar/core/lowres_clock.hh>

#include "include/buffer_fwd.h"
#include "crimson/common/errorator.h"

// 控制器句柄由同一传输标识下的实例共享。
struct spdk_nvme_ctrlr;
// 命名空间决定可寻址范围和原生扇区大小。
struct spdk_nvme_ns;
// 每个分片通过自己的队列对提交和收割数据命令。
struct spdk_nvme_qpair;
// 完成项仅在回调中用于判定命令结果。
struct spdk_nvme_cpl;
// 透传接口接收驱动已填好的命令描述符。
struct spdk_nvme_cmd;

namespace crimson::os::seastore {

// 分段设备和随机块设备共用此传输层，事务提交顺序由上层控制。
/**
 * spdk_nvme_io
 *
 * Transport-only SPDK machinery shared by SPDKBlockIODriver (data path) and
 * SPDKNVMeIODriver (NVMe control plane), so neither duplicates it and there is
 * no inheritance diamond. It owns the controller/namespace handles, the
 * per-shard queue pair and its Seastar completion poller, and bridges SPDK
 * completion callbacks to Seastar futures.
 *
 * One instance per shard. probe()/detach() are process/controller scoped;
 * start_shard()/stop_shard() and submit_io() are per-shard and must run on the
 * shard that owns the queue pair.
 */
class spdk_nvme_io {
public:
  // 初始实例未连接，打开设备时再探测目标。
  spdk_nvme_io() = default;
  // 析构不发起异步关闭，驱动须先停轮询再解除连接。
  ~spdk_nvme_io();

  // 复制会重复持有未计数的控制器和队列引用。
  spdk_nvme_io(const spdk_nvme_io&) = delete;
  // 禁止赋值覆盖仍需由当前实例释放的引用。
  spdk_nvme_io& operator=(const spdk_nvme_io&) = delete;

  // 打开流程须等待探测结束，连接期间协程可让出执行权，成功后才可启动分片。
  /// Initialize the SPDK env (once process-wide) and attach to the controller
  /// at transport_id, storing its first active namespace. Blocking probe; call
  /// at open() time.
  seastar::future<> probe(const std::string& transport_id);

  // 释放本实例的控制器引用，最后一个引用负责拆除共享队列。
  /// Detach from the controller.
  seastar::future<> detach();

  // 在执行后续读写的分片调用，首次使用该槽位时开启完成轮询。
  /// Take a reference on this shard's io queue pair, allocating it on first
  /// use, and run its completion poller while referenced.
  void start_shard();
  // 调用前须等在途请求结束，最后一个用户离开会停止收割完成项。
  /// Drop the reference; the queue pair is kept until detach().
  void stop_shard();

  // 同一控制器在同一分片上的多个实例共用一个槽位。
  struct shard_qpair;

  // 普通读写以统一的输入输出错误向两种驱动报告失败。
  /// errorator shared with BlockIODriver (errorator<input_output_error>).
  using io_ertr = crimson::errorator<crimson::ct_error::input_output_error>;

  // 起点和长度须按原生扇区对齐，写入时设备读取缓冲区，读取时设备填充缓冲区。
  /// Submit a read or write of len bytes at absolute byte offset; the future
  /// resolves on completion. buf must stay alive (and, for writes, unchanged)
  /// until then, and must be DMA-safe (see raw_spdk_dma). io_flags carries
  /// NVMe command flags (e.g. PRACT|PRCHK_GUARD for end-to-end protection).
  seastar::future<> submit_io(
    bool is_write, uint64_t offset, void* buf, size_t len,
    uint32_t io_flags = 0);

  // 调用方保持数据有效至返回的异步操作完成，读回时可能还需从中转区复制。
  /// DMA-safe read/write with an io_uring-equivalent errorator result: bounces
  /// `data` through a hugepage buffer when it is not already DMA-safe, asserts
  /// shard affinity, and maps SPDK errors to input_output_error. Shared by
  /// SPDKBlockIODriver and SPDKNVMeIODriver.
  io_ertr::future<> do_io(
    bool is_write, uint64_t offset, char* data, size_t len,
    uint32_t io_flags = 0);

  // 一次调用可按控制器的散布聚集段数上限拆成多条命令，整体成功须等全部完成。
  /// Write a whole (block-aligned) bufferlist in a single NVMe command via a
  /// sector-aligned SGL. Data extents that are already sector-aligned DMA
  /// buffers travel zero-copy; only the sub-sector encoded-metadata fragments
  /// are coalesced into a sector-aligned hugepage buffer (the small copy).
  /// Relies on seastore's [block-aligned metadata][block-aligned data] record
  /// layout, so it needs no on-disk change. Replaces the per-backend
  /// "rebuild_aligned + per-fragment bounce" path; shared by both
  /// SPDKBlockIODriver and SPDKNVMeIODriver.
  io_ertr::future<> do_writev(
    uint64_t offset, ceph::bufferlist&& bl, uint32_t io_flags = 0);

  // 管理命令借用调用方的缓冲区，提交失败或完成项报错均返回负一。
  /// Submit a raw NVMe admin command; returns 0 on success, -1 on error. The
  /// admin queue is pumped (process_admin_completions) until completion. A
  /// command still outstanding after 30s aborts the process, since buf could
  /// otherwise be freed while the device may still DMA into it.
  seastar::future<int> admin_raw(spdk_nvme_cmd& cmd, void* buf, size_t len);
  // 透传数据命令依靠本分片轮询，队列满时的提交重试不计入完成超时。
  /// Submit a raw NVMe I/O command on this shard's qpair (completed by the
  /// existing poller); returns 0 on success, -1 on error. Same 30s timeout
  /// behaviour as admin_raw().
  seastar::future<int> io_raw(spdk_nvme_cmd& cmd, void* buf, size_t len);

  // 连接有效时查询首个活动命名空间的字节容量。
  uint64_t size_bytes() const;
  // 返回每个原生扇区的字节数，驱动可向上层报告更大的对齐单位。
  uint32_t block_size() const;
  // 随机块驱动打开时取走探测选中的命名空间编号。
  uint32_t get_nsid() const { return nsid; }

  // 借用共享控制器以读取设备能力，使用期受连接引用约束。
  spdk_nvme_ctrlr* get_ctrlr() const { return ctrlr; }
  // 借用对应命名空间以读取其标识数据。
  spdk_nvme_ns* get_ns() const { return ns; }
  // 两个句柄齐备仅表示已挂接，提交数据命令还需启动队列。
  bool attached() const { return ctrlr != nullptr && ns != nullptr; }

private:
  // 队列回调负责兑现并释放普通读写的 promise。
  static void io_complete(void* arg, const spdk_nvme_cpl* cpl);

  // 接管单条命令的段表和游标，数据本身由外层批次持有。
  /// Submit a prepared SGL write context (heap-owned; freed in its completion
  /// callback), with the same ENOMEM drain-and-retry flow as submit_io().
  seastar::future<> submit_writev(
    void* writev_ctx, uint64_t lba, uint32_t lba_count, uint32_t io_flags);


  // 保存输入原串作为注册表键，关闭时仍按该串查找。
  std::string transport_id;
  // 非空表示本实例持有一个控制器引用。
  spdk_nvme_ctrlr* ctrlr = nullptr;
  // 随控制器借用的首个活动命名空间，解除连接时清空。
  spdk_nvme_ns* ns = nullptr;
  // 探测后缓存每扇区字节数，用于把偏移和长度换算为逻辑块。
  uint32_t sector_size = 0;
  // 零为初始值，解除连接后缓存的编号不能用来判断是否在线。
  uint32_t nsid = 0;

  // 启动后借用当前分片的队列，停止时只清除本地指针。
  spdk_nvme_qpair* qpair = nullptr;
  // 指向注册表中的分片槽位，用于增减轮询用户数。
  shard_qpair* shared = nullptr;
  // 仅零号分片启动周期性管理队列轮询，停止时取消。
  std::optional<seastar::timer<seastar::lowres_clock>> admin_timer;
  // 启动时记录执行分片编号，普通读写据此核对队列归属。
  unsigned owning_shard = 0;
};

}
