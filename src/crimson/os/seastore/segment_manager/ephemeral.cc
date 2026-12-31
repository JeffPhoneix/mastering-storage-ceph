// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include "crimson/common/log.h"

#include "include/buffer.h"
#include "crimson/os/seastore/segment_manager/ephemeral.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_seastore_device);
  }
}

namespace crimson::os::seastore::segment_manager {

std::ostream &operator<<(std::ostream &lhs, const ephemeral_config_t &c) {
  return lhs << "ephemeral_config_t(size=0x"
             << std::hex << c.size
             << ", block_size=0x" << c.block_size
             << ", segment_size=0x" << c.segment_size
             << std::dec << ")";
}

EphemeralSegmentManagerRef create_test_ephemeral(
  device_id_t id,
  device_type_t dtype)
{
  return EphemeralSegmentManagerRef(
    new EphemeralSegmentManager(id, dtype, DEFAULT_TEST_EPHEMERAL));
}

device_spec_t get_ephemeral_device_spec(
  device_id_t id,
  bool is_cache,
  bool is_cold)
{
  magic_t magic = 0xabcd;
  return device_spec_t{
    magic,
    is_cache
      ? device_type_t::EPHEMERAL_MAIN
      : (is_cold
         ? device_type_t::EPHEMERAL_COLD
         : device_type_t::EPHEMERAL_MAIN),
    backend_type_t::SEGMENTED,
    id};
}

device_config_t get_ephemeral_device_config(
  device_id_t id,
  device_set_t cache_devices,
  device_set_t data_devices,
  bool is_major_device)
{
  seastore_meta_t meta = {};
  return {is_major_device,
          get_ephemeral_device_spec(
            id,
            !is_major_device,
            is_major_device && !cache_devices.empty()),
          meta,
          cache_devices,
          data_devices};
}

// 绑定管理器和段号，后续读写共享同一映射。
EphemeralSegment::EphemeralSegment(
  EphemeralSegmentManager &manager, segment_id_t id)
  : manager(manager), id(id) {}

// 映射内无需给段元数据预留空间。
segment_off_t EphemeralSegment::get_write_capacity() const
{
  return manager.get_segment_size();
}

// 管理器成功关段后再让出一次执行权。
Segment::close_ertr::future<> EphemeralSegment::close()
{
  // 关段错误跳过成功回调，直接传给调用者。
  return manager.segment_close(id).safe_then([] {
    return seastar::yield();
  });
}

// 在复制前区分起点非法与段内空间不足。
Segment::write_ertr::future<> EphemeralSegment::write(
  segment_off_t offset, ceph::bufferlist bl)
{
  // 只检查起点对齐及指针下界，写成功也不会推进指针。
  if (offset < write_pointer || offset % manager.config.block_size != 0)
    return crimson::ct_error::invarg::make();

  // 末端恰好落在段界合法，越界则不复制任何字节。
  if (offset + bl.length() > (size_t)manager.get_segment_size())
    return crimson::ct_error::enospc::make();

  // 将段号和段内偏移合成地址，交给管理器检查共享状态。
  return manager.segment_write(paddr_t::make_seg_paddr(id, offset), bl);
}

// 匿名映射可直接定位写入，跳过空隙无需实际推进。
Segment::write_ertr::future<> EphemeralSegment::advance_wp(
  segment_off_t offset)
{
  return write_ertr::now();
}

// 先封闭段，再异步交还执行权。
Segment::close_ertr::future<> EphemeralSegmentManager::segment_close(segment_id_t id)
{
  // 仅取设备内段序号作为下标。
  auto s_id = id.device_segment_id();
  // 重复关闭或关闭空段均返回参数错误。
  if (segment_state[s_id] != segment_state_t::OPEN)
    return crimson::ct_error::invarg::make();

  // 在让出执行权前禁止后续普通写入。
  segment_state[s_id] = segment_state_t::CLOSED;
  return Segment::close_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

// 格式化只保存设备描述，映射由初始化入口另行建立。
EphemeralSegmentManager::mkfs_ret
EphemeralSegmentManager::mkfs(device_config_t _config)
{
  logger().info(
    "Mkfs ephemeral segment manager with {}",
    _config);
  // 设备号和类型必须与构造时的身份一致。
  ceph_assert(_config.spec.id == device_id);
  ceph_assert(_config.spec.dtype == dtype);
  // 留存配置供元数据和设备集合查询。
  device_config = _config;
  return mkfs_ertr::now();
}

// 将缓冲链复制到映射，直接调用时需自行检查段界。
Segment::write_ertr::future<> EphemeralSegmentManager::segment_write(
  paddr_t addr,
  ceph::bufferlist bl,
  bool ignore_check)
{
  auto& seg_addr = addr.as_seg_paddr();
  logger().debug(
    "segment_write to segment {} at offset 0x{:x}, "
    "physical offset 0x{:x}, len 0x{:x}, crc 0x{:x}",
    seg_addr.get_segment_id(),
    seg_addr.get_segment_off(),
    get_offset(addr),
    bl.length(),
    bl.crc32c(1));
  // 显式跳过检查时不访问状态表，默认只允许写打开的段。
  if (!ignore_check && segment_state[seg_addr.get_segment_id().device_segment_id()] 
      != segment_state_t::OPEN)
    return crimson::ct_error::invarg::make();

  // 连续复制所有分片，随后让出执行权时数据已可见。
  bl.begin().copy(bl.length(), buffer + get_offset(addr));
  // 异步完成信号不代表磁盘持久化。
  return Segment::write_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

// 检查布局能否整分后申请整台内存设备。
EphemeralSegmentManager::init_ertr::future<> EphemeralSegmentManager::init()
{
  logger().info(
    "Initing ephemeral segment manager with config {}",
    config);

  // 块长须为 4 KiB 的倍数，此处依赖调用方排除零值。
  if (config.block_size % (4<<10) != 0) {
    return crimson::ct_error::invarg::make();
  }
  // 每段应由完整的块组成。
  if (config.segment_size % config.block_size != 0) {
    return crimson::ct_error::invarg::make();
  }
  // 拒绝无法编入完整段的尾部空间。
  if (config.size % config.segment_size != 0) {
    return crimson::ct_error::invarg::make();
  }

  // memset 0 is not needed: anonymous mapping is zero-filled
  // 私有匿名映射没有文件后端，初始内容由系统置零。
  void* addr = ::mmap(nullptr, config.size, PROT_READ | PROT_WRITE,
                      MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);

  // 按整段数扩展状态表，新增项可直接打开。
  segment_state.resize(config.size / config.segment_size, segment_state_t::EMPTY);

  // 映射失败时状态表已调整，但不会把失败值存入基址。
  if (addr == MAP_FAILED)
    return crimson::ct_error::enospc::make();

  // 仅成功路径发布可用于地址换算的基址。
  buffer = (char*)addr;

  // 让出执行权后调用者才收到初始化成功。
  return init_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

// 映射生存期跟随管理器，跨越接口上的关闭和挂载。
EphemeralSegmentManager::~EphemeralSegmentManager()
{
  // 尚未取得映射时无需释放。
  if (buffer) {
    ::munmap(buffer, config.size);
  }
}

// 重挂载沿用原映射，不恢复旧句柄的追加位置。
void EphemeralSegmentManager::remount()
{
  // 逐段保留空闲和已关闭状态。
  for (auto &i : segment_state) {
    // 未正常关闭的段可能仍有数据，不能直接当作空段。
    if (i == Segment::segment_state_t::OPEN)
      i = Segment::segment_state_t::CLOSED;
  }
}

// 在交出句柄前同步占用指定段。
SegmentManager::open_ertr::future<SegmentRef> EphemeralSegmentManager::open(
  segment_id_t id)
{
  auto s_id = id.device_segment_id();
  // 先拒绝不存在的段，避免状态表越界。
  if (s_id >= get_num_segments()) {
    logger().error("EphemeralSegmentManager::open: invalid segment {}", id);
    return crimson::ct_error::invarg::make();
  }

  // 已关闭的段也须先释放才能重新打开。
  if (segment_state[s_id] != segment_state_t::EMPTY) {
    logger().error("EphemeralSegmentManager::open: segment {} not empty", id);
    return crimson::ct_error::invarg::make();
  }

  // 检查和占用之间没有异步等待点。
  segment_state[s_id] = segment_state_t::OPEN;
  // 调用者接管新句柄的引用。
  return open_ertr::make_ready_future<SegmentRef>(new EphemeralSegment(*this, id));
}

// 归还时先擦除整段数据，再允许复用。
SegmentManager::release_ertr::future<> EphemeralSegmentManager::release(
  segment_id_t id)
{
  auto s_id = id.device_segment_id();
  logger().debug("EphemeralSegmentManager::release: {}", id);

  // 越界段号没有对应映射区间。
  if (s_id >= get_num_segments()) {
    logger().error(
      "EphemeralSegmentManager::release: invalid segment {}",
      id);
    return crimson::ct_error::invarg::make();
  }

  // 打开的段可能仍有写入，空段也不能重复释放。
  if (segment_state[s_id] != segment_state_t::CLOSED) {
    logger().error(
      "EphemeralSegmentManager::release: segment id {} not closed",
      id);
    return crimson::ct_error::invarg::make();
  }

  // 从段首清零完整段长，包括此前跳过的空隙。
  ::memset(buffer + get_offset(paddr_t::make_seg_paddr(id, 0)), 0, config.segment_size);
  // 标为空闲后才让出执行权，此时其他请求可以重新打开。
  segment_state[s_id] = segment_state_t::EMPTY;
  return release_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

// 读取只依赖地址范围，空段也允许读。
SegmentManager::read_ertr::future<> EphemeralSegmentManager::read(
  paddr_t addr,
  size_t len,
  ceph::bufferptr &out)
{
  auto& seg_addr = addr.as_seg_paddr();
  // 段号须落在映射覆盖范围内。
  if (seg_addr.get_segment_id().device_segment_id() >= get_num_segments()) {
    logger().error(
      "EphemeralSegmentManager::read: invalid segment {}",
      addr);
    return crimson::ct_error::invarg::make();
  }

  // 即使映射连续也拒绝延伸到下一段的请求。
  if (seg_addr.get_segment_off() + len > config.segment_size) {
    logger().error(
      "EphemeralSegmentManager::read: invalid offset {}~0x{:x}!",
      addr,
      len);
    return crimson::ct_error::invarg::make();
  }

  // 源位置包含段内偏移，目标从首字节开始填充。
  out.copy_in(0, len, buffer + get_offset(addr));

  bufferlist bl;
  bl.push_back(out);
  logger().debug(
    "segment_read to segment {} at offset 0x{:x}, "
    "physical offset 0x{:x}, length 0x{:x}, crc 0x{:x}",
    seg_addr.get_segment_id().device_segment_id(),
    seg_addr.get_segment_off(),
    get_offset(addr),
    len,
    bl.begin().crc32c(len, 1));

  // 数据已复制，调度让步只延后完成通知。
  return read_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

// 按目标缓冲区长度拆分映射中的连续区间。
SegmentManager::read_ertr::future<> EphemeralSegmentManager::readv(
  paddr_t addr,
  std::vector<bufferptr> ptrs)
{
  size_t len = 0;
  // 先汇总全部长度，避免越界时只填了一部分目标。
  for (auto &ptr : ptrs) {
    len += ptr.length();
  }
  auto& seg_addr = addr.as_seg_paddr();
  // 在换算映射偏移前排除无效段号。
  if (seg_addr.get_segment_id().device_segment_id() >= get_num_segments()) {
    logger().error(
      "EphemeralSegmentManager::readv: invalid segment {}",
      addr);
    return crimson::ct_error::invarg::make();
  }

  // 以总长检查段尾，任何分片都不能跨入下一段。
  if (seg_addr.get_segment_off() + len > config.segment_size) {
    logger().error(
      "EphemeralSegmentManager::read: invalid offset {}~0x{:x}!",
      addr,
      len);
    return crimson::ct_error::invarg::make();
  }

  // 首个分片从请求的段内起点读取。
  auto offset = get_offset(addr);
  // 每轮填满当前目标，再跳过已复制的源字节。
  for (auto &ptr : ptrs) {
    ptr.copy_in(0, ptr.length(), buffer + offset);
    offset += ptr.length();
  }

  logger().debug(
    "segment_read to segment {} at offset 0x{:x}, "
    "physical offset 0x{:x}, length 0x{:x}",
    seg_addr.get_segment_id().device_segment_id(),
    seg_addr.get_segment_off(),
    get_offset(addr),
    len);

  // 全部分片可见后再异步返回。
  return read_ertr::now().safe_then([] {
    return seastar::yield();
  });
}

}
