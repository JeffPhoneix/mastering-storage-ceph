//-*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "spdk_nvme_io_driver.h"

#include <cstring>

#include <seastar/core/do_with.hh>

#include <spdk/nvme.h>
#include <spdk/nvme_spec.h>
#include <spdk/version.h>

#include "include/buffer.h"

#include "crimson/common/errorator-utils.h"
#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/spdk_dma_buffer.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore::random_block_device::nvme {

// 把分片驱动当前的保护状态转换成数据命令标志。
uint32_t SPDKNVMeIODriver::pi_flags() const
{
  // 启用时同时请求保护处理和防护标签检查，关闭时不附加标志。
  return pi_enabled
    ? (SPDK_NVME_IO_FLAGS_PRACT | SPDK_NVME_IO_FLAGS_PRCHK_GUARD)
    : 0;
}

// 挂载时将盘上保护模式同步给本实例。
void SPDKNVMeIODriver::set_protection_info(bool enabled, uint32_t block_size)
{
  // SPDK I/O is issued in the namespace's LBA size as probed at open(). That
  // must be the PI LBA size: SPDK does not refresh its cached namespace
  // geometry after a raw Format NVM, which is why
  // supports_end_to_end_protection() is false and mkfs never formats for PI
  // over SPDK. A namespace formatted for PI elsewhere is probed fresh at
  // mount, so the sizes agree.
  // 启用保护要求盘上逻辑块大小与探测出的命名空间粒度一致。
  ceph_assert_always(!enabled || block_size == nvme.block_size());
  // 核对通过后才更新后续命令使用的开关和块大小。
  pi_enabled = enabled;
  nvme_block_size = block_size;
}

// 根据传输标识探测控制器并初始化本核的队列使用关系。
SPDKNVMeIODriver::open_ertr::future<seastar::stat_data>
SPDKNVMeIODriver::open(const std::string &, seastar::open_flags)
{
  LOG_PREFIX(SPDKNVMeIODriver::open);
  // 等探测成功后再访问命名空间和控制器数据。
  return nvme.probe(transport_id
  ).then([this, FNAME] {
    // 底层先在注册表锁下定位本核队列槽，首个使用者启动完成轮询。
    nvme.start_shard();
    // 保存当前命名空间编号，供设备层查询。
    namespace_id = nvme.get_nsid();

    // Capabilities from the SPDK identify data (same NVMe wire layout as the
    // kernel identify path), expressed as raw caps_t values.
    nvme_identify_controller_data_t idc;
    // 复制控制器缓存页到通用布局，避免向上层暴露底层指针。
    std::memcpy(idc.raw, spdk_nvme_ctrlr_get_data(nvme.get_ctrlr()),
                sizeof(idc.raw));
    caps.ctrl_identified = true;
    // 将掉电原子写入单位从零基值还原为实际块数。
    caps.awupf = idc.awupf + 1;

    nvme_identify_namespace_data_t idn;
    // 通过命名空间缓存取得建议写入参数。
    std::memcpy(idn.raw, spdk_nvme_ns_get_data(nvme.get_ns()),
                sizeof(idn.raw));
    caps.ns_identified = true;
    // 仅在能力位有效时发布零基粒度和对齐量。
    if (idn.nsfeat.opterf == 1) {
      caps.opterf = true;
      caps.npwg = idn.npwg;
      caps.npwa = idn.npwa;
    }

    seastar::stat_data stat = {};
    // 设备容量取自所选命名空间的字节数。
    stat.size = nvme.size_bytes();
    // Same contract as KernelNVMeIODriver: report at least
    // RBM_SUPERBLOCK_SIZE.
    // 对外块大小取实际逻辑块与超级块保留长度中的较大值。
    stat.block_size = std::max<uint64_t>(nvme.block_size(), RBM_SUPERBLOCK_SIZE);
    INFO("transport={} size=0x{:x} block_size=0x{:x} awupf={}",
         transport_id, stat.size, stat.block_size, caps.awupf);
    return stat;
  // 探测或后续初始化抛出的异常统一转为打开错误。
  }).handle_exception([FNAME, this](auto e)
      -> open_ertr::future<seastar::stat_data> {
    ERROR("transport={} probe/open failed -- {}", transport_id, e);
    return crimson::ct_error::input_output_error::make();
  });
}

// 关闭时先退出队列使用，再释放控制器引用。
SPDKNVMeIODriver::close_ertr::future<> SPDKNVMeIODriver::close()
{
  // 本核最后一个使用者停止完成轮询，其他实例仍可共享队列。
  nvme.stop_shard();
  // 等待底层在注册表中减引用，最后一个引用释放时才分离控制器。
  return nvme.detach().then([] {
    return close_ertr::now();
  });
}

// 单缓冲读将字节范围和保护标志一起交给队列层。
SPDKNVMeIODriver::read_ertr::future<> SPDKNVMeIODriver::read(
  device_id_t, uint64_t offset, size_t len, bufferptr &out)
{
  // 零字节读取不需要提交命令。
  if (len == 0) {
    return read_ertr::now();
  }
  // 读方向传假，非直接访问内存由底层在完成后复制回目标。
  return nvme.do_io(/*is_write=*/false, offset, out.c_str(), len, pi_flags());
}

// 向量读为各段确定连续偏移并并发提交。
SPDKNVMeIODriver::read_ertr::future<> SPDKNVMeIODriver::readv(
  device_id_t device_id, uint64_t offset, std::vector<bufferptr> ptrs)
{
  // 让目标缓冲和偏移游标存活到整批读取结束。
  return seastar::do_with(
    std::move(ptrs), (uint64_t)offset,
    [this](std::vector<bufferptr> &ptrs, uint64_t &off)
  {
    // 每段有独立完成结果，外层等待所有段收尾。
    return read_ertr::parallel_for_each(
      ptrs,
      [this, &off](bufferptr &p) {
      // 下发前先保存本段位置并推进游标，完成回调不再改变位置。
      auto at = off;
      off += p.length();
      // 把当前段的目标指针和保护标志交给本核队列。
      return nvme.do_io(false, at, p.c_str(), p.length(), pi_flags());
    });
  });
}

// 单段写借用源缓冲，由上层保持至设备完成。
SPDKNVMeIODriver::write_ertr::future<> SPDKNVMeIODriver::write(
  device_id_t, uint64_t offset, bufferptr &bptr, uint16_t /*stream*/)
{
  // Streams are advisory; SPDK maps them to qpairs, of which we have one per
  // shard, so the stream hint is currently ignored.
  // 写方向传真，底层按内存是否适合直接访问决定是否中转。
  return nvme.do_io(/*is_write=*/true, offset, bptr.c_str(), bptr.length(),
                    pi_flags());
}

// 将整条记录交给底层安排分散聚集写入。
SPDKNVMeIODriver::write_ertr::future<> SPDKNVMeIODriver::writev(
  device_id_t /*device_id*/, uint64_t offset,
  bufferlist &&bl, size_t /*block_size*/, uint16_t /*stream*/)
{
  // One write per record: zero-copy when the record is already a single DMA
  // buffer (the common RBM case), otherwise a single gathered DMA write.
  // Replaces the rebuild_aligned + per-fragment-bounce path, which rebuilt every
  // buffer into non-DMA memory and issued a separate command per fragment.
  // 实际命令数还受底层每条命令可承载的散布段数限制。
  return nvme.do_writev(offset, std::move(bl), pi_flags());
}

// 从已打开的控制器取得识别数据，无需重新提交管理命令。
seastar::future<std::optional<nvme_identify_controller_data_t>>
SPDKNVMeIODriver::identify_controller()
{
  nvme_identify_controller_data_t d;
  // 复制完整缓存页后立即返回独立副本。
  std::memcpy(d.raw, spdk_nvme_ctrlr_get_data(nvme.get_ctrlr()),
              sizeof(d.raw));
  return seastar::make_ready_future<
    std::optional<nvme_identify_controller_data_t>>(std::move(d));
}

// 取得当前命名空间的格式及保护设置快照。
seastar::future<std::optional<nvme_identify_namespace_data_t>>
SPDKNVMeIODriver::identify_namespace()
{
  nvme_identify_namespace_data_t d;
  // 直接复制底层缓存，调用方无需持有命名空间指针。
  std::memcpy(d.raw, spdk_nvme_ns_get_data(nvme.get_ns()), sizeof(d.raw));
  return seastar::make_ready_future<
    std::optional<nvme_identify_namespace_data_t>>(std::move(d));
}

namespace {
// Map a crimson passthrough command (linux nvme_passthru_cmd layout) to an
// spdk_nvme_cmd.
// 将内核透传布局中使用的命令字映射到用户态提交结构。
void to_spdk_cmd(const nvme_passthru_cmd &in, struct spdk_nvme_cmd &out)
{
  // 清零未转发的字段，再设置操作码和命名空间。
  out = {};
  out.opc = in.opcode;
  out.nsid = in.nsid;
  // Command dwords 2-3 (CDW2/CDW3). SPDK renamed these struct fields from
  // rsvd2/rsvd3 to cdw2/cdw3 in v26.05 (commit 1f7ad2abd); both name the same
  // SQE position, so forward them under whichever name the SPDK version uses.
#if SPDK_VERSION >= SPDK_VERSION_NUM(26, 5, 0)
  out.cdw2 = in.cdw2;
  out.cdw3 = in.cdw3;
#else
  out.rsvd2 = in.cdw2;
  out.rsvd3 = in.cdw3;
#endif
  // 连续复制第十至第十五号命令双字，保留专用参数的位布局。
  out.cdw10 = in.cdw10;
  out.cdw11 = in.cdw11;
  out.cdw12 = in.cdw12;
  out.cdw13 = in.cdw13;
  out.cdw14 = in.cdw14;
  out.cdw15 = in.cdw15;
  // The data buffer is passed separately to admin_raw()/io_raw(); the metadata
  // pointer (in.metadata) is not forwarded -- the spdk_nvme_ctrlr_cmd_*_raw API
  // used here takes no separate metadata buffer. No current caller needs it.
}
} // anonymous namespace

// 通过控制器管理队列发送转换后的命令。
nvme_command_ertr::future<int> SPDKNVMeIODriver::pass_admin(
  nvme_admin_command_t &admin_cmd)
{
  struct spdk_nvme_cmd c;
  // 将命令字段与单独传递的数据缓冲分开。
  to_spdk_cmd(admin_cmd.common, c);
  // 底层在管理锁内提交，等待期间尝试取锁推进完成并在锁外让出执行权。
  return nvme.admin_raw(
    c, (void*)(uintptr_t)admin_cmd.common.addr, admin_cmd.common.data_len
  ).then([](int rc) {
    // 返回命令结果供上层检查，超时仍在途时底层会终止进程以免提前释放缓冲。
    return nvme_command_ertr::make_ready_future<int>(rc);
  });
}

// 数据透传经由本核队列，与管理命令的完成驱动方式不同。
nvme_command_ertr::future<int> SPDKNVMeIODriver::pass_through_io(
  nvme_io_command_t &io_cmd)
{
  struct spdk_nvme_cmd c;
  // 将通用命令视图转换为队列可识别的命令字。
  to_spdk_cmd(io_cmd.common, c);
  // 底层在队列资源不足时推进完成后重试，提交成功后由本核轮询器推进。
  return nvme.io_raw(
    c, (void*)(uintptr_t)io_cmd.common.addr, io_cmd.common.data_len
  ).then([](int rc) {
    // 传回底层完成状态，不能把提交成功当作数据已经传输完毕。
    return nvme_command_ertr::make_ready_future<int>(rc);
  });
}

// 接受丢弃提示但不实际释放介质映射。
discard_ertr::future<> SPDKNVMeIODriver::discard(uint64_t, uint64_t)
{
  // TRIM is advisory; SPDK dataset-management deallocate is not implemented in
  // this first version, so discard is a no-op (no correctness impact).
  // 立即完成只表示此层无需等待，与分配器归还区间相互独立。
  return discard_ertr::now();
}

// 为设备读写分配适合直接传输的缓冲。
ceph::unique_leakable_ptr<ceph::buffer::raw>
SPDKNVMeIODriver::alloc_io_buffer(size_t len)
{
  // 交回专用内存的所有权，减少提交时的中转复制。
  return crimson::os::seastore::create_spdk_dma(len);
}

}
