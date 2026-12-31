// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include "crimson/os/seastore/logging.h"

#include "include/buffer.h"
#include "rbm_device.h"
#include "include/interval_set.h"
#include "include/intarith.h"
#include "block_rb_manager.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore {

device_spec_t get_rbm_ephemeral_device_spec(
  device_id_t id)
{
  magic_t magic = 0xfffa;
  return device_spec_t{
    magic,
    device_type_t::EPHEMERAL_MAIN,
    backend_type_t::RANDOM_BLOCK,
    id};
}

device_config_t get_rbm_ephemeral_device_config(
  device_id_t id,
  device_set_t cache_devices,
  device_set_t data_devices,
  bool is_major_device)
{
  seastore_meta_t meta = {};
  return {is_major_device,
          get_rbm_ephemeral_device_spec(id),
          meta,
          cache_devices,
          data_devices};
}

// 日志外元数据只接收一个物理起点，必须一次取得连续空间。
paddr_t BlockRBManager::alloc_extent(size_t size)
{
  LOG_PREFIX(BlockRBManager::alloc_extent);
  assert(allocator);
  // 向本分片的内存分配器预留指定字节。
  auto alloc = allocator->alloc_extent(size);
  // 找不到连续段时以空地址通知上层。
  if (!alloc) {
    return P_ADDR_NULL;
  }
  // 单地址接口不能表达多个区间或部分成功。
  ceph_assert((*alloc).num_intervals() == 1);
  auto extent = (*alloc).begin();
  ceph_assert(size == extent.get_len());
  // 把设备内偏移和设备编号组合为随机块物理地址。
  paddr_t paddr = convert_abs_addr_to_paddr(
    extent.get_start(),
    device->get_device_id());
  DEBUG("allocated addr: {}, size: {}, requested size: {}",
	paddr, extent.get_len(), size);
  return paddr;
}

// 数据区间可拆分，按段返回物理地址和长度供放置管理器再切分。
BlockRBManager::allocate_ret_bare
BlockRBManager::alloc_extents(size_t size, paddr_t hint)
{
  LOG_PREFIX(BlockRBManager::alloc_extents);
  assert(allocator);
  // 空提示从零开始查找，有提示时仅取设备内偏移。
  rbm_abs_addr rbm_hint =
    (hint == P_ADDR_NULL ? 0 : convert_paddr_to_abs_addr(hint));
  // 一次请求交给同一个分配器，允许跨多个空洞。
  auto alloc = allocator->alloc_extents(size, rbm_hint);
  // 空列表表示本次未得到任何区间。
  if (!alloc) {
    return {};
  }
  allocate_ret_bare ret;
  size_t len = 0;
  // 按区间集合的地址顺序输出，可能与实际选取顺序不同。
  for (auto extent = (*alloc).begin();
       extent != (*alloc).end();
       extent++) {
    // 累加合并后的区间长度以检查总量。
    len += extent.get_len();
    // 每个区间都要补回同一设备的编号。
    paddr_t paddr = convert_abs_addr_to_paddr(
      extent.get_start(),
      device->get_device_id());
    DEBUG("allocated addr: {}, size: {}, requested size: {}",
         paddr, extent.get_len(), size);
    // 交给上层的是物理起点与字节长度。
    ret.push_back(
      {std::move(paddr),
      static_cast<extent_len_t>(extent.get_len())});
  }
  // 成功时所有返回段必须覆盖请求的总字节数。
  ceph_assert(size == len);
  return ret;
}

// 提交回调以原物理地址确认预留。
void BlockRBManager::complete_allocation(
    paddr_t paddr, size_t size)
{
  assert(allocator);
  // 转回预留集合使用的设备偏移。
  rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
  // 只更新预留状态，确认本身没有设备写入。
  allocator->complete_allocation(addr, size);
}

// 挂载清理器时根据已打开设备的布局创建空闲索引。
BlockRBManager::open_ertr::future<> BlockRBManager::open()
{
  assert(device);
  // 容量和对齐粒度必须已由设备层确定。
  assert(device->get_available_size() > 0);
  assert(device->get_block_size() > 0);
  // 跳过本分片的日志保留区。
  auto ool_start = get_start_rbm_addr();
  // 先把余下范围全设为空闲，随后由恢复扫描扣除存活区间。
  allocator->init(
    ool_start,
    device->get_shard_end() -
    ool_start,
    device->get_block_size());
  // 此处只完成内存初始化，无需等待磁盘扫描。
  return open_ertr::now();
}

// 读写边界按整个分片检查，区别于分配器的数据区边界。
bool BlockRBManager::check_valid_range(rbm_abs_addr addr, bufferptr &bptr) {
  LOG_PREFIX(BlockRBManager::check_valid_range);
  // 起点包含在内，末端是下一分片的边界。
  rbm_abs_addr start = device->get_shard_start();
  rbm_abs_addr end = device->get_shard_end();
  // 恰好写到尾后边界合法，越过任一端则拒绝。
  if (addr < start || addr + bptr.length() > end) {
    ERROR("out of range: start {}, end {}, addr {}, length {}",
      start, end, addr, bptr.length());
    return false;
  }
  return true;
}

// 随机块写入器可能已合并相邻区间，这里按整个缓冲检查分片边界。
BlockRBManager::write_ertr::future<> BlockRBManager::write(
  paddr_t paddr,
  bufferptr bptr)
{
  ceph_assert(device);
  // 页对齐由调用方保证，违反约束会触发断言。
  ceph_assert(bptr.is_page_aligned());
  // 将物理地址解成设备字节偏移。
  rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
  // 越界时直接返回范围错误，不发起设备写入。
  if (!check_valid_range(addr, bptr)) {
    co_return co_await write_ertr::future<>(
      crimson::ct_error::erange::make());
  }
  // 等待设备写入结果，错误沿当前协程传回。
  co_return co_await device->write(
    addr,
    std::move(bptr));
}

// 将本分片数据读入调用方提供的缓冲。
BlockRBManager::read_ertr::future<> BlockRBManager::read(
  paddr_t paddr,
  bufferptr &bptr)
{
  ceph_assert(device);
  // 读目标必须满足页对齐约束。
  ceph_assert(bptr.is_page_aligned());
  // 设备读接口接收绝对偏移。
  rbm_abs_addr addr = convert_paddr_to_abs_addr(paddr);
  // 越界读在提交前以范围错误结束。
  if (!check_valid_range(addr, bptr)) {
    co_return co_await read_ertr::future<>(
      crimson::ct_error::erange::make());
  }
  // 缓冲按引用传递，读取完成后调用方才能使用内容。
  co_return co_await device->read(
    addr,
    bptr);
}

// 先撤销内存索引，再异步关闭设备。
BlockRBManager::close_ertr::future<> BlockRBManager::close()
{
  ceph_assert(device);
  // 即使后续关闭设备失败，空闲树也已清空。
  allocator->close();
  // 将设备关闭的完成或错误交还上层。
  co_return co_await device->close();
}

// 将分散的缓冲链整理为一次连续写入。
BlockRBManager::write_ertr::future<> BlockRBManager::write(
  rbm_abs_addr addr,
  bufferlist &bl)
{
  LOG_PREFIX(BlockRBManager::write);
  ceph_assert(device);
  bufferptr bptr;
  try {
    // 按整条链的字节数申请设备适用的缓冲。
    bptr = bufferptr(device->alloc_io_buffer(bl.length()));
    auto iter = bl.cbegin();
    // 复制全部片段，后续写入不再依赖原链。
    iter.copy(bl.length(), bptr.c_str());
  // 缓冲准备异常走断言终止路径，不会作为可重试写错误返回。
  } catch (const std::exception &e) {
    DEBUG("write: exception creating aligned buffer {}", e);
    ceph_assert(0 == "unhandled exception");
  }
  // 绝对地址重载直接下发，未调用物理地址重载的分片范围检查。
  co_return co_await device->write(
    addr,
    std::move(bptr));
}

#ifdef UNIT_TESTS_BUILT
void BlockRBManager::prefill_fragmented_device()
{
  LOG_PREFIX(BlockRBManager::prefill_fragmented_device);
  // the first 3 blocks must be allocated to lba root
  // and backref root during mkfs
  for (size_t block = get_block_size() * 3;
      block <= get_size() - get_block_size() * 3;
      block += get_block_size() * 2) {
    DEBUG("marking {}~{} used",
      get_start_rbm_addr() + block,
      get_block_size());
    allocator->mark_extent_used(
      get_start_rbm_addr() + block,
      get_block_size());
  }
}
#endif

}
