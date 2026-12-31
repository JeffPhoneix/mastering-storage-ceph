// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <sys/mman.h>
#include <string.h>

#include <fcntl.h>

#include "crimson/common/log.h"
#include "crimson/common/errorator-utils.h"
#include "crimson/os/seastore/logging.h"

#include "include/buffer.h"
#include "rbm_device.h"
#include "nvme_block_device.h"
#include "block_rb_manager.h"

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore::random_block_device {

// 主实例根据实际容量生成整台随机块设备的分片表。
RBMDevice::mkfs_ret RBMDevice::do_primary_mkfs(device_config_t config,
  int shard_num, size_t journal_size) {
  LOG_PREFIX(RBMDevice::do_primary_mkfs);
  // 默认无需创建文件，以已完成的结果统一后续等待路径。
  check_create_device_ret maybe_create = check_create_device_ertr::now();
  using crimson::common::get_conf;
  // 仅当允许创建且有实际路径时检查后端文件。
  if (get_conf<bool>("seastore_block_create") && !get_device_path().empty()) {
    // 配置容量用于创建，最终布局以设备查询结果为准。
    auto size = get_conf<Option::size_t>("seastore_device_size");
    // 发起创建检查，失败时不应继续写超级块。
    maybe_create = check_create_device(get_device_path(), size);
  }

  // 等待创建完成后才查询实际容量和块大小。
  co_await std::move(maybe_create);
  // 将成功结果包装成可选值，统一处理下方的查询失败。
  auto st = co_await stat_device(
  ).safe_then([] (auto st) mutable {
    return std::optional<seastar::stat_data>(st);
  // 任一查询错误都折叠为空值。
  }).handle_error(crimson::ct_error::all_same_way([]{
    return std::nullopt;
  }));

  // 缺少设备几何信息时以输入输出错误结束格式化。
  if (!st) {
    co_return co_await mkfs_ertr::future<>(
      crimson::ct_error::input_output_error::make()
    );
  }

  // 置设备号高位，使盘上编号落入随机块地址空间。
  config.spec.id |= 0x80;
  // 取设备报告的字节粒度和总容量。
  const size_t cur_block_size = (*st).block_size;
  const size_t cur_total_size = (*st).size;
  // 只有机械盘允许不预留日志空间。
  ceph_assert_always(journal_size > 0 ||
                     config.spec.dtype == device_type_t::HDD);
  // 总容量要容得下日志，分片数必须可作除数。
  ceph_assert_always(cur_total_size >= journal_size);
  ceph_assert_always(shard_num > 0);

  // 先均分再向下按块取整，尾部余量不分给最后一片。
  const size_t aligned_size =
    (cur_total_size / shard_num) -
    ((cur_total_size / shard_num) % cur_block_size);

  std::vector<device_shard_info_t> shard_infos(shard_num);
  // 逐片记录相同长度及其从设备起点算起的偏移。
  for (int i = 0; i < shard_num; i++) {
    shard_infos[i].size = aligned_size;
    shard_infos[i].start_offset = i * aligned_size;
    // 这里仅断言分片大于日志长度，头部保留区另计。
    assert(shard_infos[i].size > journal_size);
  }
  // 格式化实例先按当前核编号选取本地分片。
  shard_info = shard_infos[seastar::this_shard_id()];
  // 将几何信息、设备配置和完整分片表一起写入内存超级块。
  super = device_superblock_t::make_rbm(
    shard_num,
    cur_block_size,
    cur_total_size,
    journal_size,
    std::move(config),
    std::move(shard_infos));
  DEBUG("super {} ", super);
  // 核对编码后的设备号与工厂创建的设备一致。
  ceph_assert(super.config.spec.id == device_id);

  // write super block
  // 以读写和同步数据写入标志打开，等待成功再探测特性。
  co_await open(get_device_path(),
    seastar::open_flags::rw | seastar::open_flags::dsync
  ).handle_error(
    // 只向格式化调用方传递约定的错误，其余触发断言。
    mkfs_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error open in RBMDevice::do_primary_mkfs")
  );
  // 先确定保护模式，超级块校验字段的取值依赖此结果。
  co_await initialize_nvme_features();
  // 等待超级块写入成功后才进入下方关闭步骤。
  co_await write_rbm_superblock(
  ).handle_error(
    mkfs_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error write_rbm_superblock in RBMDevice::do_primary_mkfs"
  ));
  // 正常路径关闭格式化句柄，前面的失败不会经过这一行。
  co_await close();
}

// 将超级块编码为带固定前缀的单块写入。
write_ertr::future<> RBMDevice::write_rbm_superblock()
{
  bufferlist meta_b_header;
  // 先将校验字段清零，避免校验值参与自身计算。
  super.crc = 0;
  encode(super, meta_b_header);
  // If NVMeDevice supports data protection, CRC for checksum is not required
  // NVMeDevice is expected to generate and store checksum internally.
  // CPU overhead for CRC might be saved.
  // 已启用设备保护时用全一值标明省略软件校验。
  if (is_end_to_end_data_protection()) {
    super.crc = -1;
  } else {
    // 软件校验只覆盖清零后编码的结构体。
    super.crc = meta_b_header.crc32c(-1);
  }

  bufferlist bl;
  // 再次编码才包含最终校验字段。
  encode(super, bl);
  // 申请一个设备块并清零前缀填充和剩余空间。
  auto bp = bufferptr(alloc_io_buffer(super.block_size));
  bp.zero();
  // magic at offset 0, followed by 37 bytes of null padding (just zeroed)
  // 在块首放置可先于解码检查的固定标识。
  std::memcpy(bp.c_str(),
	      CRIMSON_DEVICE_SUPERBLOCK_MAGIC.data(), SUPERBLOCK_MAGIC_SIZE);
  // DENC-encoded superblock at offset 60
  // 确保前缀加编码内容能放入一个设备块。
  assert(SUPERBLOCK_HEADER_PREFIX + bl.length() < super.block_size);
  auto iter = bl.begin();
  // 跳过整个固定前缀再复制编码正文。
  iter.copy(bl.length(), bp.c_str() + SUPERBLOCK_HEADER_PREFIX);
  // 等待设备起点的写入结果，不在这里确认事务。
  co_return co_await write(RBM_START_ADDRESS, bp);
}

// 将盘上超级块读入局部对象，验证通过后再更新设备视图。
read_ertr::future<device_superblock_t> RBMDevice::read_rbm_superblock(
  rbm_abs_addr addr)
{
  LOG_PREFIX(RBMDevice::read_rbm_superblock);
  // 读取前块大小须由设备查询提供。
  assert(super.block_size > 0);
  auto bptr = bufferptr(alloc_io_buffer(super.block_size));
  // 等待读满一个块后才检查内容。
  co_await read(addr, bptr);

  // verify magic at offset 0
  superblock_magic_t disk_magic;
  // 单独复制前缀标识，避免把错误设备的数据送入解码器。
  std::memcpy(disk_magic.data(), bptr.c_str(), SUPERBLOCK_MAGIC_SIZE);
  // 标识不匹配直接按输入输出错误拒绝。
  if (disk_magic != CRIMSON_DEVICE_SUPERBLOCK_MAGIC) {
    ERROR("invalid superblock magic in read_rbm_superblock, got: {:02x}",
      fmt::join(
        std::views::transform(disk_magic,
          [](std::byte b) { return std::to_integer<uint8_t>(b); }),
        " "));
    co_return co_await read_ertr::future<device_superblock_t>(
      crimson::ct_error::input_output_error::make()
    );
  }

  // decode DENC superblock from offset 60
  bufferlist bl;
  // 从前缀之后开始解码，跳过标识及填充。
  bl.append(bptr.c_str() + SUPERBLOCK_HEADER_PREFIX,
	    bptr.length() - SUPERBLOCK_HEADER_PREFIX);
  auto p = bl.cbegin();
  device_superblock_t super_block;
  bool err = false;
  try {
    // 解码到局部副本，保留旧视图直到校验完成。
    decode(super_block, p);
  // 捕获缓冲解码异常，在异常处理块外返回异步错误。
  } catch (ceph::buffer::error& e) {
    DEBUG("read_rbm_superblock: unable to decode rbm super block {}",
	  e.what());
    err = true;
  }
  // 解码失败时不使用部分填充的分片信息。
  if (err) {
    co_return co_await read_ertr::future<device_superblock_t>(
      crimson::ct_error::input_output_error::make()
    );
  }
  // 暂存盘上校验值，重建写入时清零校验字段的编码。
  checksum_t crc = super_block.crc;
  bufferlist meta_b_header;
  super_block.crc = 0;
  encode(super_block, meta_b_header);
  // 按超级块自身记录的块大小再核对编码边界。
  assert(SUPERBLOCK_HEADER_PREFIX +
	 ceph::encoded_sizeof<device_superblock_t>(super_block) <
	 super_block.block_size);

  // Do CRC verification only if data protection is not supported.
  // 由盘上保护模式决定是否重算软件校验。
  if (super_block.is_end_to_end_data_protection() == false) {
    // 校验不符以输入输出错误返回，不发布该布局。
    if (meta_b_header.crc32c(-1) != crc) {
      DEBUG("bad crc on super block, expected {} != actual {} ",
	    meta_b_header.crc32c(-1), crc);
      co_return co_await read_ertr::future<device_superblock_t>(
	crimson::ct_error::input_output_error::make()
      );
    }
  } else {
    // 设备保护模式要求盘上校验字段为约定的全一值。
    ceph_assert_always(crc == (checksum_t)-1);
  }
  // 恢复原校验字段并核对设备编号。
  super_block.crc = crc;
  ceph_assert(super_block.config.spec.id == device_id);
  // 更新设备缓存，同时向调用方返回已验证的副本。
  super = super_block;
  DEBUG("got {} ", super);
  co_return co_await read_ertr::future<device_superblock_t>(
    read_ertr::ready_future_marker{},
    super_block
  );
}

// 每个本地实例独立打开设备并取出属于自己的分片记录。
RBMDevice::mount_ret RBMDevice::do_shard_mount()
{
  // 挂载句柄保留给后续读写，打开失败不会进入布局读取。
  co_await open(get_device_path(),
    seastar::open_flags::rw | seastar::open_flags::dsync
  ).handle_error(
    mkfs_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error open in RBMDevice::do_shard_mount")
  );

  // 先从介质取得读首块所需的块大小。
  auto st = co_await stat_device(
  ).safe_then([] (auto st) mutable {
    return std::optional<seastar::stat_data>(st);
  // 查询失败统一转为空结果供挂载路径判断。
  }).handle_error(crimson::ct_error::all_same_way([]{
    return std::nullopt;
  }));
  // 无法确定块大小时直接报告输入输出错误。
  if (!st) {
    co_return co_await mount_ertr::future<>(
      crimson::ct_error::input_output_error::make()
    );

  }
  assert((*st).block_size > 0);
  // 用实测块大小引导读取，成功后由盘上布局更新设备视图。
  super.block_size = (*st).block_size;
  // 所有分片都从同一个设备起点读取分片表。
  auto s = co_await read_rbm_superblock(RBM_START_ADDRESS
  ).handle_error(
    mount_ertr::pass_further{},
    crimson::ct_error::assert_all(
    "Invalid error read_rbm_superblock in RBMDevice::do_shard_mount")
  );
  LOG_PREFIX(RBMDevice::do_shard_mount);
  // 核内实例按核数跨步编号，末轮可能超出盘上分片总数。
  if(seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index >= s.shard_num) {
    INFO("{} shard_id {} out of range {}",
         device_id_printer_t{get_device_id()},
         seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index,
         s.shard_num);
    // 将多出的实例标为无对应分片，正常返回且不访问越界下标。
    shard_status = false;
    co_return;
  }
  // 取全局分片号对应的绝对起点和字节长度。
  shard_info = s.shard_infos[seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index];
  INFO("{} read {}", device_id_printer_t{get_device_id()}, shard_info);
  // 对有对应分片的实例继续检查超级块布局约束。
  s.validate();
}

// 根设备仅为探测分片数临时打开，分片实例会另开句柄。
read_ertr::future<uint32_t> RBMDevice::get_shard_nums()
{
  // 探测路径把打开失败视为断言错误。
  co_await open(get_device_path(),
    seastar::open_flags::rw | seastar::open_flags::dsync
  ).handle_error(
    crimson::ct_error::assert_all(
    "Invalid error open in RBMDevice::get_shard_nums")
  );

  // 查询真实块大小，异常同样不走普通挂载错误返回。
  auto st = co_await stat_device(
  ).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error stat_device in RBMDevice::get_shard_nums")
  );

  assert(st.block_size > 0);
  // 在解码前先提供首块读取长度。
  super.block_size = st.block_size;
  // 复用完整超级块验证，不能只从裸字节猜测分片数。
  auto sb = co_await read_rbm_superblock(RBM_START_ADDRESS
  ).handle_error(
    crimson::ct_error::assert_all(
      "Invalid error in RBMDevice::get_shard_nums")
  );

  // The root device is only opened for this probe; the sharded devices open
  // their own. Close it so the SPDK qpair and controller reference are
  // released.
  // 等待根句柄释放后才将盘上分片数交还调用方。
  co_await close();
  co_return sb.shard_num;
}

EphemeralRBMDeviceRef create_test_ephemeral(
  device_id_t id,
  uint64_t journal_size,
  uint64_t data_size)
{
  std::string path;
  return EphemeralRBMDeviceRef(
    new EphemeralRBMDevice(
      path,
      DEVICE_ID_RANDOM_BLOCK_MIN + id,
      (journal_size + data_size) * seastar::this_smp_shard_count() +
	random_block_device::RBMDevice::get_shard_reserved_size(),
      EphemeralRBMDevice::TEST_BLOCK_SIZE));
}

open_ertr::future<> EphemeralRBMDevice::open(
  const std::string &in_path,
   seastar::open_flags mode) {
  LOG_PREFIX(EphemeralRBMDevice::open);
  if (buf) {
    return open_ertr::now();
  }

  DEBUG(
    "Initializing test memory device {}",
    size);

  // memset 0 is not needed: anonymous mapping is zero-filled
  void* addr = ::mmap(nullptr, size, PROT_READ | PROT_WRITE,
    MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);

  buf = (char*)addr;

  return open_ertr::now();
}

// Complete an I/O asynchronously like a real device does, see
// EphemeralSegmentManager. Tests of the transaction batching depend on it.
template <typename ertr>
static typename ertr::template future<> complete_async()
{
  return ertr::now().safe_then([] {
    return seastar::yield();
  });
}

write_ertr::future<> EphemeralRBMDevice::write(
  uint64_t offset,
  bufferptr bptr,
  uint16_t stream) {
  LOG_PREFIX(EphemeralRBMDevice::write);
  ceph_assert(buf);
  DEBUG(
    "EphemeralRBMDevice: write offset {} len {}",
    offset,
    bptr.length());

  ::memcpy(buf + offset, bptr.c_str(), bptr.length());

  return complete_async<write_ertr>();
}

read_ertr::future<> EphemeralRBMDevice::_readv(
  uint64_t offset,
  std::vector<bufferptr> ptrs) {
  LOG_PREFIX(EphemeralRBMDevice::_readv);
  ceph_assert(buf);
  DEBUG(
    "EphemeralRBMDevice: read offset {} {} buffers",
    offset,
    ptrs.size());

  for (auto &ptr : ptrs) {
    ptr.copy_in(0, ptr.length(), buf + offset);
    offset += ptr.length();
  }

  return complete_async<read_ertr>();
}

read_ertr::future<> EphemeralRBMDevice::read(
  uint64_t offset,
  bufferptr &bptr) {
  LOG_PREFIX(EphemeralRBMDevice::read);
  ceph_assert(buf);
  DEBUG(
    "EphemeralRBMDevice: read offset {} len {}",
    offset,
    bptr.length());

  bptr.copy_in(0, bptr.length(), buf + offset);
  return complete_async<read_ertr>();
}

Device::close_ertr::future<> EphemeralRBMDevice::close() {
  LOG_PREFIX(EphemeralRBMDevice::close);
  DEBUG(" close ");
  return close_ertr::now();
}

write_ertr::future<> EphemeralRBMDevice::writev(
  uint64_t offset,
  ceph::bufferlist bl,
  uint16_t stream) {
  LOG_PREFIX(EphemeralRBMDevice::writev);
  ceph_assert(buf);
  DEBUG(
    "EphemeralRBMDevice: write offset {} len {}",
    offset,
    bl.length());

  bl.begin().copy(bl.length(), buf + offset);
  return complete_async<write_ertr>();
}

EphemeralRBMDevice::mount_ret EphemeralRBMDevice::mount() {
  return do_shard_mount();
}

EphemeralRBMDevice::mkfs_ret EphemeralRBMDevice::mkfs(device_config_t config) {
  return do_primary_mkfs(config, seastar::this_smp_shard_count(), DEFAULT_TEST_CBJOURNAL_SIZE);
}

}

