// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/os/seastore/spdk_block_io_driver.h"

#include <cstring>

#include <seastar/core/do_with.hh>

#include <spdk/env.h>

#include "include/buffer.h"

#include "crimson/common/errorator-utils.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/spdk_dma_buffer.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

// 接入控制器的首个活动命名空间，为段管理器构造设备几何信息。
SPDKBlockIODriver::open_ertr::future<seastar::stat_data>
SPDKBlockIODriver::open(const std::string &path, seastar::open_flags)
{
  LOG_PREFIX(SPDKBlockIODriver::open);
  // The device is the transport id, not `path`.
  // 探测时在注册表锁内复用控制器或取得连接资格，其他分片释放锁后等待并重新查表。
  return nvme.probe(transport_id
  ).then([this, FNAME] {
    // 取得控制器引用后才能绑定本分片的队列对，首个使用者向反应器注册完成轮询。
    nvme.start_shard();
    // 这里只提供构造超级块所需的两项信息，其余文件属性保持值初始化结果。
    seastar::stat_data stat = {};
    // 容量取自所选命名空间，按字节计量。
    stat.size = nvme.size_bytes();
    // Same contract as KernelBlockIODriver: SeaStore works in
    // laddr_t::UNIT_SIZE units, so report at least that. I/O is still issued
    // in native sectors (spdk_nvme_io converts byte offsets to LBAs).
    // 上报块大小至少覆盖一个逻辑地址单元，底层换算 LBA 仍使用设备原生扇区大小。
    stat.block_size = std::max<uint64_t>(nvme.block_size(), laddr_t::UNIT_SIZE);
    INFO("transport={} size=0x{:x} block_size=0x{:x}",
         transport_id, stat.size, stat.block_size);
    // 至此调用方才能使用返回的几何信息并向该队列提交读写。
    return stat;
  }).handle_exception([FNAME, this](auto e)
      -> open_ertr::future<seastar::stat_data> {
    ERROR("transport={} probe/open failed -- {}", transport_id, e);
    // 将异步打开链上的异常统一交给上层按 I/O 错误处理，本次打开不再尝试其他传输。
    return crimson::ct_error::input_output_error::make();
  });
}

// 先停止本实例使用队列，再释放进程内共享的控制器引用。
SPDKBlockIODriver::close_ertr::future<> SPDKBlockIODriver::close()
{
  // 取消本实例的管理定时器（若有），仅当本分片最后一个用户退出时撤销完成轮询。
  nvme.stop_shard();
  // 在注册表锁内递减控制器引用计数，只有最后一次释放才断开控制器并移除表项。
  return nvme.detach().then([] {
    // 其他分片仍可持有控制器，本实例释放完引用即可报告关闭成功。
    return close_ertr::now();
  });
}

// 段释放时，状态跟踪器通过这条单缓冲区写路径回写已更新的段状态表。
SPDKBlockIODriver::write_ertr::future<> SPDKBlockIODriver::write(
  device_id_t, uint64_t offset, bufferptr &bptr)
{
  // 写方向遇到无法直接 DMA 的源地址会先复制到大页，非空写须等设备完成回调才能报成功。
  // 队列请求池耗尽时底层处理完成项并让出执行权后重试，其他提交错误或完成错误转为 I/O 错误。
  return nvme.do_io(/*is_write=*/true, offset, bptr.c_str(), bptr.length());
}

// 段管理器已换算设备偏移并核对块对齐，这里交由传输层按原生扇区组织写入。
SPDKBlockIODriver::write_ertr::future<> SPDKBlockIODriver::writev(
  device_id_t /*device_id*/, uint64_t offset, bufferlist &&bl,
  size_t /*block_size*/)
{
  // One write per record: zero-copy when the record is already a single DMA
  // buffer, otherwise a single gathered DMA write. Replaces the rebuild_aligned
  // + per-fragment-bounce path, which rebuilt every buffer into non-DMA memory
  // and issued a separate command per fragment.
  // 一次逻辑写可拆成多条命令，能直接 DMA 的整扇区片段原地引用，其余片段合并到大页。
  // 底层保留源列表和合并缓冲区直到所有命令结束，任一命令失败都不会撤销已完成的写入。
  return nvme.do_writev(offset, std::move(bl));
}

// 按调用方指定的字节数读取，驱动不会调整目标缓冲区的长度。
SPDKBlockIODriver::read_ertr::future<> SPDKBlockIODriver::read(
  device_id_t, uint64_t offset, size_t len, bufferptr &out)
{
  // 读方向若借用大页中转，只有设备读取成功后才复制到 out，复制结束后才通知上层。
  return nvme.do_io(/*is_write=*/false, offset, out.c_str(), len);
}

// 把设备上的连续区间按目标缓冲区长度切分，各段可独立完成。
SPDKBlockIODriver::read_ertr::future<> SPDKBlockIODriver::readv(
  device_id_t device_id, uint64_t offset, std::vector<bufferptr> ptrs)
{
  // 将缓冲区引用和字节游标保留到整批结束，避免异步读取或回拷时目标内存已释放。
  return seastar::do_with(
    std::move(ptrs), (uint64_t)offset,
    [this](std::vector<bufferptr> &ptrs, uint64_t &off)
  {
    // 即使某一段失败也会等其余读取结束再返回错误，已读成功的缓冲区可能已被改写。
    return read_ertr::parallel_for_each(
      ptrs,
      [this, &off](bufferptr &p) {
      // 遍历器按向量顺序同步调用此函数，先保存本段起点，完成回调不参与游标分配。
      auto at = off;
      // 下一段紧接当前段，零长度缓冲区不占设备空间。
      off += p.length();
      // 每段单独换算扇区号和扇区数，仅检查整批总长对齐不足以保证各次读取正确。
      return nvme.do_io(false, at, p.c_str(), p.length());
    });
  });
}

// 让段管理器可以直接为上层分配 SPDK 已注册的大页内存，减少读写时的中转复制。
ceph::unique_leakable_ptr<ceph::buffer::raw>
SPDKBlockIODriver::alloc_io_buffer(size_t len)
{
  // 返回的 raw 负责释放内存，同分片释放时可回池，跨分片释放时直接交还给 DPDK。
  return create_spdk_dma(len);
}

}
