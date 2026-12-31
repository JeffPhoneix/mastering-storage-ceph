// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <array>
#include <cstddef>
#include <memory>
#include <string>
#include <string_view>

#include "include/buffer_fwd.h"

#include "common/fmt_common.h"
#include "crimson/common/errorator.h"
#include "crimson/os/seastore/seastore_types.h"
#include "crimson/common/smp_helpers.h"

struct rbm_test_t;

namespace crimson::os::seastore {

// 同次格式化的设备共享此数值标识，挂载时与主设备核对。
using magic_t = uint64_t;

// 描述单个设备在存储集合中的身份及寻址方式。
struct device_spec_t {
  // 零为无效值，组内设备共用非零标识，另用设备号区分成员。
  magic_t magic = 0;
  // 介质类型用于在选定后端内选择具体设备实现。
  device_type_t dtype = device_type_t::NONE;
  // 空间管理方式决定使用段地址还是随机块地址。
  backend_type_t btype = backend_type_t::NONE;
  // 空编号不能作为实际设备号参与路由。
  device_id_t id = DEVICE_ID_NULL;
  // 按固定顺序编解码设备身份，读写双方共享版本一布局。
  DENC(device_spec_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.magic, p);
    denc(v.dtype, p);
    denc(v.btype, p);
    denc(v.id, p);
    DENC_FINISH(p);
  }
};

std::ostream& operator<<(std::ostream&, const device_spec_t&);

// 以设备号索引盘上声明的设备规格。
using device_set_t =
  std::map<device_id_t, device_spec_t>;

// 格式化时将本设备身份、所属存储和关联设备表一并写入。
struct device_config_t {
  // 数据设备设为真，缓存设备设为假。
  bool major_dev = false;
  // 当前设备自身的编号、介质和后端组合。
  device_spec_t spec;
  // 以所属 OSD 的文件系统标识关联同一存储下的设备。
  seastore_meta_t meta;
  // 主设备用此表记录关联的缓存层。
  device_set_t cache_devices;
  // 数据设备表独立保存，避免将数据层成员当成缓存层。
  device_set_t data_devices;
  // 编解码时先处理本设备，再依次处理缓存和数据设备表。
  DENC(device_config_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.major_dev, p);
    denc(v.spec, p);
    denc(v.meta, p);
    denc(v.cache_devices, p);
    denc(v.data_devices, p);
    DENC_FINISH(p);
  }
  // 为数据设备构造带两份设备清单的主设备配置。
  static device_config_t create_data(
    uuid_d new_osd_fsid,
    device_id_t id,
    device_type_t d_type,
    backend_type_t b_type,
    device_set_t sds,
    device_set_t dds,
    magic_t magic) {
    return device_config_t{
             true,
             // 将调用方选定的后端和介质分别保存在当前设备规格中。
             device_spec_t{
               magic,
               d_type,
               b_type,
               id},
             // 用新建 OSD 的标识绑定这两份设备清单。
             seastore_meta_t{new_osd_fsid},
             sds,
             dds};
   }
  // 缓存设备只登记自身及所属 OSD，不递归携带设备清单。
  static device_config_t create_cache(
    uuid_d new_osd_fsid,
    device_id_t id,
    device_type_t d_type,
    backend_type_t b_type,
    magic_t magic) {
    return device_config_t{
             // 关闭主设备标志，使挂载校验要求缓存设备表为空。
             false,
             device_spec_t{
               magic,
               d_type,
               b_type,
               id},
             seastore_meta_t{new_osd_fsid},
             // 显式构造空缓存表，末尾的数据表由缺省初始化得到空表。
             device_set_t()};
  }
};

std::ostream& operator<<(std::ostream&, const device_config_t&);

/* -----------------------------------------------------------------------
 * Unified superblock written at offset 0 on every Crimson device type:
 *   HDD (block-segment), ZBD (zoned-block), RBM (random-block / NVMe)
 * -----------------------------------------------------------------------
 */

// 固定长度的字节前缀位于编码体之外，读取时先识别格式。
/// On-disk superblock magic type (23 bytes, matching classic BlueStore prefix size).
/// Written outside the DENC envelope at device offset 0.
using superblock_magic_t = std::array<std::byte, 23>;

// 所有介质共用这组识别字节，具体后端由配置字段区分。
/// Magic identifying all Crimson device superblocks: "CRIMSON_DEVICE\0..."
constexpr superblock_magic_t CRIMSON_DEVICE_SUPERBLOCK_MAGIC = {{
    std::byte{'C'}, std::byte{'R'}, std::byte{'I'}, std::byte{'M'},
    std::byte{'S'}, std::byte{'O'}, std::byte{'N'}, std::byte{'_'},
    std::byte{'D'}, std::byte{'E'}, std::byte{'V'}, std::byte{'I'},
    std::byte{'C'}, std::byte{'E'}, std::byte{0},   std::byte{0},
    std::byte{0},   std::byte{0},   std::byte{0},   std::byte{0},
    std::byte{0},   std::byte{0},   std::byte{0}
}};

// 计算前缀长度时包含魔数数组内已有的零字节。
/// Size constants for the on-disk prefix (magic + null padding) that
/// precedes the DENC-encoded superblock, matching the classic BlueStore
/// 60-byte label prefix layout.
constexpr size_t SUPERBLOCK_MAGIC_SIZE = sizeof(CRIMSON_DEVICE_SUPERBLOCK_MAGIC); // 23
// 额外保留填充区，使编码体从第六十字节偏移开始。
constexpr size_t SUPERBLOCK_MAGIC_PAD  = 37; // matching the UID block in BlueStore's
constexpr size_t SUPERBLOCK_HEADER_PREFIX = SUPERBLOCK_MAGIC_SIZE + SUPERBLOCK_MAGIC_PAD;
// 在编译期固定盘上起点，防止常量变化悄然移动解码位置。
static_assert(SUPERBLOCK_HEADER_PREFIX == 60);

// 校验时要求超级块内的版本字段与此值完全相等。
/// Current superblock format version
constexpr uint8_t CRIMSON_DEVICE_SUPERBLOCK_VERSION = 1;

// 用独立位记录设备已启用的可选能力。
/// Feature bits stored in device_superblock_t::feature
enum class device_feature_t : uint64_t {
  // 该位标记 NVMe 端到端保护，供重新打开设备时恢复设置。
  NVME_END_TO_END_PROTECTION = 1,
};

// 每个分片各占一项，未使用的布局字段保留零值。
/// Unified per-shard layout info for all device types.
/// Fields unused by a given device type are left at their zero default.
struct device_shard_info_t {
  // 当前分片的可用字节数，区别于整盘容量。
  size_t size = 0;                    ///< usable shard size in bytes (all)
  // 分段管理器可在此分片内寻址的段数。
  size_t segments = 0;                ///< number of segments (HDD/ZBD; 0 for RBM)
  // 由首段的设备字节偏移和段号计算实际读写位置。
  uint64_t first_segment_offset = 0;  ///< byte offset of first segment (HDD/ZBD)
  // 普通分段设备在此字节位置保存各段的状态。
  uint64_t tracker_offset = 0;        ///< byte offset of segment-state tracker (HDD)
  // 随机块后端以此设备字节偏移定位分片起点。
  uint64_t start_offset = 0;          ///< byte offset of shard start (RBM)

  // 两类后端共用字段顺序，未使用的偏移也占编码位置。
  DENC(device_shard_info_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.size, p);
    denc(v.segments, p);
    denc(v.first_segment_offset, p);
    denc(v.tracker_offset, p);
    denc(v.start_offset, p);
    DENC_FINISH(p);
  }

  auto fmt_print_ctx(auto& ctx) const -> decltype(ctx.out()) {
    return fmt::format_to(ctx.out(),
      "device_shard_info(size={:#x}, segments={}, "
      "first_segment_offset={:#x}, tracker_offset={:#x}, start_offset={:#x})",
      size, segments, first_segment_offset, tracker_offset, start_offset);
  }
};

std::ostream& operator<<(std::ostream&, const device_shard_info_t&);

// 描述设备公共属性及各分片布局，读取后按后端分别校验。
/// Unified on-disk superblock for all Crimson device types.
/// Fields specific to a device type are zero for other types.
struct device_superblock_t {
  // --- Fixed header (all device types) ---
  // NOTE: the magic string is written/read separately at device offset 0,
  // outside this DENC-encoded structure (see SUPERBLOCK_HEADER_PREFIX).
  // 盘内布局版本另存于编码体，与外部前缀分别核验。
  uint16_t version = CRIMSON_DEVICE_SUPERBLOCK_VERSION;
  // 声明有效分片数量，决定挂载时遍历多少项。
  uint16_t shard_num = 0;
  // 相邻逻辑段的字节跨度，分区设备的可写容量可能更小。
  size_t segment_size = 0;   ///< logical segment size in bytes (HDD/ZBD; 0 for RBM)
  // 上层读写及布局校验所用的块字节数。
  size_t block_size = 0;
  // 后端类型和设备集合随布局一起持久化。
  device_config_t config;

  // --- Device-type-specific size information (union concept) ---
  // 随机块分片的起点要落在这个整盘字节范围内。
  size_t total_size = 0;          ///< total device capacity in bytes (RBM)
  // 为随机块日志记录的区域字节数，HDD 校验允许为零。
  uint64_t journal_size = 0;      ///< journal area size in bytes (RBM)
  // 分区设备每段可写上限按各区容量相加。
  size_t segment_capacity = 0;    ///< usable bytes/segment = zone_capacity*zones_per_segment (ZBD)
  // 每段包含的物理区数量用于折算段容量。
  size_t zones_per_segment = 0;   ///< zones per segment (ZBD)
  // 物理区间距决定相邻区的起始位置。
  size_t zone_size = 0;           ///< physical zone size in bytes (ZBD)
  // 单区可写字节数可能小于物理区间距。
  size_t zone_capacity = 0;       ///< usable zone capacity in bytes (ZBD)

  // --- Per-shard information ---
  // 随机块挂载用当前分片号加反应器总数乘存储索引，定位对应布局。
  std::vector<device_shard_info_t> shard_infos;

  // --- RBM-specific remaining fields ---
  // 随机块超级块启用端到端保护时以全一标记代替软件校验值。
  checksum_t crc = 0;
  // 用位掩码组合设备特性，默认未设置任何位。
  uint64_t feature = 0;          ///< device_feature_t bits
  // 端到端保护使用的 NVMe 逻辑块字节数单独记录。
  uint32_t nvme_block_size = 0;  ///< NVMe logical block size (E2E protection)

  // 顺序编码公共字段、各类几何信息、分片表及随机块附加字段。
  DENC(device_superblock_t, v, p) {
    DENC_START(1, 1, p);
    denc(v.version, p);
    denc(v.shard_num, p);
    denc(v.segment_size, p);
    denc(v.block_size, p);
    denc(v.config, p);
    denc(v.total_size, p);
    denc(v.journal_size, p);
    denc(v.segment_capacity, p);
    denc(v.zones_per_segment, p);
    denc(v.zone_size, p);
    denc(v.zone_capacity, p);
    denc(v.shard_infos, p);
    denc(v.crc, p);
    denc(v.feature, p);
    denc(v.nvme_block_size, p);
    DENC_FINISH(p);
  }

  // 对已解码布局做断言检查，外部前缀由读取方核验。
  void validate() const;

  // 生成普通分段布局，其他后端专用字段保持默认值。
  /// Create a superblock for a segmented (HDD/SSD) device.
  static device_superblock_t make_segmented(
    uint16_t shard_num,
    size_t segment_size,
    size_t block_size,
    device_config_t config,
    std::vector<device_shard_info_t> shard_infos)
  {
    device_superblock_t sb;
    // 记录分片数和固定段长，供按段号寻址。
    sb.shard_num = shard_num;
    sb.segment_size = segment_size;
    sb.block_size = block_size;
    // 接管设备配置及调用者已算好的各分片布局。
    sb.config = std::move(config);
    sb.shard_infos = std::move(shard_infos);
    return sb;
  }

  // 为分区设备同时保存逻辑段跨度和物理区几何信息。
  /// Create a superblock for a ZBD (zone-based) segmented device.
  static device_superblock_t make_zbd(
    uint16_t shard_num,
    size_t segment_size,
    size_t block_size,
    device_config_t config,
    size_t zone_size,
    size_t zone_capacity,
    size_t zones_per_segment,
    std::vector<device_shard_info_t> shard_infos)
  {
    device_superblock_t sb;
    sb.shard_num = shard_num;
    sb.segment_size = segment_size;
    sb.block_size = block_size;
    sb.config = std::move(config);
    // 按可写区容量而非物理区长度计算每段可写总量。
    sb.segment_capacity = zone_capacity * zones_per_segment;
    sb.zones_per_segment = zones_per_segment;
    sb.zone_size = zone_size;
    sb.zone_capacity = zone_capacity;
    // 分片起始位置由调用者划分后随超级块保存。
    sb.shard_infos = std::move(shard_infos);
    return sb;
  }

  // 生成按字节划分的随机块布局，不填充分段几何字段。
  /// Create a superblock for an RBM (random-block) device.
  static device_superblock_t make_rbm(
    uint16_t shard_num,
    size_t block_size,
    size_t total_size,
    uint64_t journal_size,
    device_config_t config,
    std::vector<device_shard_info_t> shard_infos)
  {
    device_superblock_t sb;
    sb.shard_num = shard_num;
    sb.block_size = block_size;
    // 分开记录设备总字节数和日志区域字节数。
    sb.total_size = total_size;
    sb.journal_size = journal_size;
    // 将随机块设备身份和分片起点表随结果返回。
    sb.config = std::move(config);
    sb.shard_infos = std::move(shard_infos);
    return sb;
  }

  // 只测试端到端保护位，其他特性不改变判断。
  bool is_end_to_end_data_protection() const {
    return feature & (uint64_t)device_feature_t::NVME_END_TO_END_PROTECTION;
  }
  // 置位时保留已登记的其他设备特性。
  void set_end_to_end_data_protection() {
    feature |= (uint64_t)device_feature_t::NVME_END_TO_END_PROTECTION;
  }

  auto fmt_print_ctx(auto& ctx) const -> decltype(ctx.out()) {
    fmt::format_to(ctx.out(),
      "device_superblock(version={}, shard_num={}, "
      "segment_size={:#x}, block_size={:#x}, config={}, "
      "total_size={:#x}, journal_size={:#x}, "
      "segment_capacity={:#x}, zones_per_segment={}, "
      "zone_size={:#x}, zone_capacity={:#x}, "
      "crc={}, feature={:#x}, nvme_block_size={}, shards:[",
      (unsigned)version, shard_num,
      segment_size, block_size, config,
      total_size, journal_size,
      segment_capacity, zones_per_segment,
      zone_size, zone_capacity,
      crc, feature, nvme_block_size);
    for (const auto& si : shard_infos) {
      fmt::format_to(ctx.out(), "{},", si);
    }
    return fmt::format_to(ctx.out(), "])");
  }
};

std::ostream& operator<<(std::ostream&, const device_superblock_t&);

class Device;
// 工厂返回独占引用，分片使用者另外借用具体设备对象。
using DeviceRef = std::unique_ptr<Device>;

// 在同一接口下管理设备启动、格式化、挂载及分片读取。
/**
 * Device
 *
 * Represents a general device regardless of the underlying medium.
 */
class Device {
// interfaces used by device
public:
  // 构造时固定路径、介质和设备号，暂不访问磁盘。
  Device(const std::string &path, device_type_t dtype, device_id_t id)
    : device_path(path), dtype(dtype), device_id(id) {}
  // 允许所有者通过基类销毁设备，关闭操作有独立的异步接口。
  virtual ~Device() {}

  // 由需要创建分片实例的后端覆盖，默认立即完成。
  virtual seastar::future<> start(uint32_t shard_nums) {
    return seastar::now();
  }

  // 默认没有分片服务需要停止，实际文件关闭由 close 负责。
  virtual seastar::future<> stop() {
    return seastar::now();
  }

  // called on the shard to get this shard device;
  // 未区分存储实例的实现直接借出自身。
  virtual Device& get_sharded_device(store_index_t store_index = 0) {
    return *this;
  }

  // 格式化与挂载共享访问错误，文件空间不足可单独识别。
  using access_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::permission_denied,
    crimson::ct_error::enoent,
    // the backing device file does not fit on its filesystem; a
    // configuration problem rather than a device failure
    crimson::ct_error::enospc>;

  // 格式化沿用访问错误集合，成功时无需返回布局对象。
  using mkfs_ertr = access_ertr;
  using mkfs_ret = mkfs_ertr::future<>;
  // 将给定设备配置写入具体后端的初始布局。
  virtual mkfs_ret mkfs(device_config_t) = 0;

  // 挂载结果通过同一错误通道报告设备访问失败。
  using mount_ertr = access_ertr;
  using mount_ret = access_ertr::future<>;
  // 加载已有盘上布局，为分片访问准备状态。
  virtual mount_ret mount() = 0;

  // 工厂只返回选定后端的对象，启动和打开由外层编排。
  static seastar::future<DeviceRef> make_device(
    const std::string &device,
    device_type_t dtype,
    backend_type_t btype,
    device_id_t id);

// interfaces used by each device shard
public:
  // 借用设备保存的路径，引用随对象销毁失效。
  const std::string &get_device_path() const {
    return device_path;
  }

  // 取路由编号前排除空值和保留编号。
  device_id_t get_device_id() const {
    assert(device_id <= DEVICE_ID_MAX_VALID);
    return device_id;
  }

  // 返回盘上记录的设备组标识，供挂载时核对成员归属。
  virtual magic_t get_magic() const = 0;

  // 返回介质类型，不能单凭该值判定日志实现。
  device_type_t get_device_type() const {
    return dtype;
  }

  // 提供空间管理类型，供事务管理器组装日志和回收器。
  virtual backend_type_t get_backend_type() const = 0;

  // 借出标识所属存储的元数据。
  virtual const seastore_meta_t &get_meta() const = 0;

  // 返回读写对齐和扫描取整所需的块字节数。
  virtual extent_len_t get_block_size() const = 0;

  // 返回具体后端提供的可用容量，单位为字节。
  virtual std::size_t get_available_size() const = 0;

  // 允许调用方访问本设备配置中的缓存层清单。
  virtual device_set_t& get_cache_devices() = 0;

  // 数据层清单与缓存层清单分别暴露。
  virtual device_set_t& get_data_devices() = 0;

  // 后端未声明支持时不能假定设备已提供端到端保护。
  virtual bool is_end_to_end_data_protection() const {
    return false;
  }

  // 默认按页对齐分配，具体设备可改用驱动专用内存。
  virtual ceph::unique_leakable_ptr<ceph::buffer::raw> alloc_io_buffer(
    size_t len) {
    return ceph::buffer::create_page_aligned(len);
  }

  // 关闭失败经 I/O 错误传递，调用者须等异步结果。
  using close_ertr = crimson::errorator<
    crimson::ct_error::input_output_error>;
  // 释放当前实例打开的设备资源。
  virtual close_ertr::future<> close() = 0;

  // 设备层还可能在发起底层读取前拒绝无效地址或范围。
  using read_ertr = crimson::errorator<
    crimson::ct_error::input_output_error,
    crimson::ct_error::invarg,
    crimson::ct_error::enoent,
    crimson::ct_error::erange>;
  // 由后端解析物理地址，将指定字节数写入借用的目标。
  virtual read_ertr::future<> read(
    paddr_t addr,
    size_t len,
    ceph::bufferptr &out) = 0;

  // 从同一物理起点连续读入多个目标，顺序由向量决定。
  virtual read_ertr::future<> readv(paddr_t addr, std::vector<bufferptr> vecs) = 0;

  // 为没有预分配目标的调用者返回拥有数据的缓冲区。
  read_ertr::future<ceph::bufferptr> read(
    paddr_t addr,
    size_t len
  ) {
    // 通过虚接口分配适配当前驱动的内存，并固定缓冲对象地址。
    auto ptrref = std::make_unique<ceph::bufferptr>(
      alloc_io_buffer(len));
    // 向具体后端借出对象，后续回调持有其所有权直到异步读取结束。
    return read(addr, len, *ptrref
    ).safe_then([ptrref=std::move(ptrref)]() mutable {
      // 仅成功时移交结果，失败时由捕获对象释放缓冲区。
      return read_ertr::make_ready_future<bufferptr>(std::move(*ptrref));
    });
  }
  // 默认用当前反应器数，能探测盘上分片数的后端可覆盖。
  virtual read_ertr::future<uint32_t> get_shard_nums() {
    return read_ertr::make_ready_future<uint32_t>(seastar::this_smp_shard_count());
  }
protected:
  // 保存实际打开的设备路径，构造后不随请求变化。
  const std::string device_path;
  // 记录建实例时选定的介质，空类型仅为初始占位。
  const device_type_t dtype = device_type_t::NONE;
  // 分片实例共享所属设备编号，空值不能用于寻址。
  const device_id_t device_id = DEVICE_ID_NULL;
private:
  void set_device_id(device_id_t id) {
    const_cast<device_id_t&>(device_id) = id;
  }
  friend struct ::rbm_test_t;
};

// 创建文件复用设备访问的错误分类，包括预分配空间不足。
using check_create_device_ertr = Device::access_ertr;
using check_create_device_ret = check_create_device_ertr::future<>;

// 将存储目录与直接指定的块入口转换成后端使用的路径。
/**
 * Normalize device argument for both segmented and RBM backends.
 *
 * Examples:
 * - "/var/lib/ceph/osd/osd.0" -> "/var/lib/ceph/osd/osd.0/block"
 * - "/var/lib/ceph/osd/osd.0/block" -> unchanged
 * - "/var/lib/ceph/osd/osd.0/block.db" (file/symlink) -> unchanged
 * - "/var/lib/ceph/osd/osd.0/block.1" (directory) -> ".../block.1/block"
 * - "/dev/nvme0n1" -> unchanged
 */
std::string normalize_device_path(const std::string& device);

// 以字节数指定新设备容量，已有文件不会被重新截断。
check_create_device_ret check_create_device(
  const std::string path,
  size_t size);

// 为同一路径上的多个存储索引分别持有设备实现。
template <typename T>
class MultiShardDevices {
  public:
    // 向量下标对应存储索引，每项独占一个实例。
    std::vector<std::unique_ptr<T>> mshard_devices;

  public:
  // 以共同的设备身份和不同的存储索引构造各实例。
  MultiShardDevices(size_t count,
                    const std::string path,
                    device_type_t dtype,
                    device_id_t id)
  : mshard_devices() {
    // 预留实例数对应的槽位，随后按索引顺序填入。
    mshard_devices.reserve(count);
    // 从零开始逐个创建，保证构造参数中的索引与向量位置一致。
    for (size_t store_index = 0; store_index < count; ++store_index) {
      mshard_devices.emplace_back(std::make_unique<T>(
        path, dtype, id, store_index));
    }
  }
  // 释放各实例的所有权，此处没有等待异步关闭。
  ~MultiShardDevices() {
    mshard_devices.clear();
  }
};

}

WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::device_spec_t)
WRITE_CLASS_DENC(crimson::os::seastore::device_config_t)
WRITE_CLASS_DENC_BOUNDED(crimson::os::seastore::device_shard_info_t)
WRITE_CLASS_DENC(crimson::os::seastore::device_superblock_t)

#if FMT_VERSION >= 90000
template <> struct fmt::formatter<crimson::os::seastore::device_config_t> : fmt::ostream_formatter {};
template <> struct fmt::formatter<crimson::os::seastore::device_spec_t> : fmt::ostream_formatter {};
#endif
