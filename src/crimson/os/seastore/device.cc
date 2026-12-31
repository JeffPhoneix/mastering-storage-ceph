// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "device.h"

#include <sys/stat.h>

#include <filesystem>
#include <system_error>

#include <seastar/core/seastar.hh>
#include <seastar/core/smp.hh>

#include "include/types.h"

#include "segment_manager.h"
#include "random_block_manager.h"
#include "random_block_manager/rbm_device.h"

SET_SUBSYS(seastore);

namespace crimson::os::seastore {

// 将目录或直接设备入口统一成后端实际打开的路径。
std::string normalize_device_path(const std::string& device)
{
  std::string device_path = device;
  // 设备节点已指向目标，不能再拼接文件名。
  if (device_path.rfind("/dev/", 0) == 0) {
    return device_path;
  }

  // 只检查最后一个路径分量，避免父目录名影响判断。
  const auto last_slash = device_path.find_last_of('/');
  const std::string basename =
    // 没有分隔符时把整个相对路径当作文件名。
    (last_slash == std::string::npos) ?
      device_path :
      device_path.substr(last_slash + 1);

  // Concrete OSD device entry (file or symlink), e.g. .../block or .../block.db
  // 已指定标准块文件时保持原样。
  if (basename == "block") {
    return device_path;
  }
  // 带后缀的入口可能是文件，也可能是容纳块文件的目录。
  if (basename.rfind("block.", 0) == 0) {
    // SeaStore secondary devices use a directory named block.<id> that
    // contains the actual block file (see SeaStore::_mkfs / _mount).
    struct ::stat st;
    // 只有跟随链接后确认是目录才下探，查询失败也保留原路径。
    if (::stat(device_path.c_str(), &st) == 0 && S_ISDIR(st.st_mode)) {
      device_path += "/block";
    }
    return device_path;
  }

  // 其余输入按存储目录解释，补上默认块文件名。
  device_path += "/block";
  return device_path;
}

std::ostream& operator<<(std::ostream& out, const device_spec_t& ds)
{
  return out << "device_spec("
             << "magic=0x" << std::hex << ds.magic << std::dec
             << ", dtype=" << ds.dtype
             << ", " << device_id_printer_t{ds.id}
             << ")";
}

std::ostream& operator<<(std::ostream& out, const device_config_t& conf)
{
  out << "device_config_t("
      << "major_dev=" << conf.major_dev
      << ", spec=" << conf.spec
      << ", meta=" << conf.meta
      << ", cache(";
  for (const auto& [k, v] : conf.cache_devices) {
    out << device_id_printer_t{k}
        << ": " << v << ", ";
  }
  out << "), data(";
  for (const auto& [k, v] : conf.data_devices) {
    out << device_id_printer_t{k}
        << ": " << v << ", ";
  }
  return out << "))";
}

std::ostream& operator<<(std::ostream& out, const device_shard_info_t& si)
{
  fmt::print(out, "{}", si);
  return out;
}

std::ostream& operator<<(std::ostream& out, const device_superblock_t& sb)
{
  fmt::print(out, "{}", sb);
  return out;
}

// 检查盘上布局的公共字段及各后端的几何约束，违反约束会触发断言。
void device_superblock_t::validate() const
{
  // NOTE: magic is validated at the read site, outside this struct.
  // 解码后的布局版本必须与当前实现相符。
  ceph_assert(version == CRIMSON_DEVICE_SUPERBLOCK_VERSION);
  // 仅在启用严格匹配时要求盘上分区数等于当前反应器数量。
  if (crimson::common::get_conf<bool>(
          "seastore_require_partition_count_match_reactor_count")) {
    ceph_assert(shard_num == seastar::this_smp_shard_count());
  }
  // 后续按块取模依赖非零的字节粒度。
  ceph_assert(block_size > 0);
  // 设备组标识必须非零，与盘头固定前缀分开检查。
  ceph_assert(config.spec.magic != 0);
  // allow HDD devices use segmented backend
  // 同一介质可采用不同后端，不能从介质类型直接推断布局。
  ceph_assert(config.spec.btype != backend_type_t::NONE);
  // 排除物理地址编码中保留的设备号。
  ceph_assert(config.spec.id <= DEVICE_ID_MAX_VALID);
  // 非主设备不能再声明自己的缓存设备集合。
  if (!config.major_dev) {
    ceph_assert(config.cache_devices.empty());
  }
  // 逐项核验缓存设备表，这一循环不检查数据设备表。
  for (const auto& [k, v] : config.cache_devices) {
    // 缓存设备不能指向当前主设备自身。
    ceph_assert(k != config.spec.id);
    // 映射键必须可编码为有效设备号且与条目内部编号一致。
    ceph_assert(k <= DEVICE_ID_MAX_VALID);
    ceph_assert(k == v.id);
    // 条目必须带有非零标识及枚举范围内的介质类型。
    ceph_assert(v.magic != 0);
    ceph_assert(v.dtype > device_type_t::NONE);
    ceph_assert(v.dtype < device_type_t::NUM_TYPES);
  }
  // 分区设备还要检查单段可写字节数能用段内偏移表示。
  if (config.spec.dtype == device_type_t::ZBD) {
    // ZBD: check zone/segment geometry
    ceph_assert(segment_capacity > 0);
    ceph_assert_always(segment_capacity <= SEGMENT_OFF_MAX);
  }
  // 从盘上配置选择后续布局约束。
  auto backend = config.spec.btype;
  // 分段布局按固定段长定位，段长须为整块且能用段内偏移表示。
  if (backend == backend_type_t::SEGMENTED) {
    ceph_assert(segment_size > 0 && segment_size % block_size == 0);
    ceph_assert_always(segment_size <= SEGMENT_OFF_MAX);
    // 确保每个声明的分片都能找到布局项，允许向量还有额外项。
    ceph_assert(shard_infos.size() >= shard_num);
    // 逐分片核对容量和段数，防止越过设备偏移或段号编码范围。
    for (unsigned int i = 0; i < shard_num; i++) {
      ceph_assert(shard_infos[i].size > 0);
      ceph_assert_always(shard_infos[i].size <= DEVICE_OFF_MAX);
      // 每个分片至少有一段，且段数不能超出可表示上限。
      ceph_assert(shard_infos[i].segments > 0);
      ceph_assert_always(shard_infos[i].segments <= DEVICE_SEGMENT_ID_MAX);
      // 普通分段设备还依赖独立的段状态表，分区设备跳过这些检查。
      if (config.spec.dtype != device_type_t::ZBD) {
        // HDD: check tracker and first-segment offsets
        // 分片字节数须大于一段并按块对齐。
        ceph_assert(shard_infos[i].size > segment_size &&
                    shard_infos[i].size % block_size == 0);
        // 状态表起点要避开设备零偏移且落在块边界。
        ceph_assert(shard_infos[i].tracker_offset > 0 &&
                    shard_infos[i].tracker_offset % block_size == 0);
        // 首段起点必须在状态表起点之后并满足块对齐。
        ceph_assert(shard_infos[i].first_segment_offset >
                      shard_infos[i].tracker_offset &&
                    shard_infos[i].first_segment_offset % block_size == 0);
      }
    }
  } else {
    // RBM
    // 随机块布局用整盘容量限制各分片起点。
    ceph_assert(total_size > 0);
    // 排除未知后端，再检查布局表能覆盖全部分片。
    ceph_assert(config.spec.btype == backend_type_t::RANDOM_BLOCK);
    ceph_assert(shard_infos.size() >= shard_num);
    // 逐项核对随机块分片的容量、日志区域和起始地址。
    for (unsigned int i = 0; i < shard_num; i++) {
      // 分片要大于一个块，且整块可寻址。
      ceph_assert(shard_infos[i].size > block_size &&
                  shard_infos[i].size % block_size == 0);
      ceph_assert_always(shard_infos[i].size <= DEVICE_OFF_MAX);
      // 非 HDD 必须有按块对齐的非空日志区，HDD 可跳过该约束。
      ceph_assert((journal_size > 0 && journal_size % block_size == 0) ||
                   config.spec.dtype == device_type_t::HDD);
      // 此处只检查起点位于盘内且对齐，未将分片长度加到起点上。
      ceph_assert(shard_infos[i].start_offset < total_size &&
                  shard_infos[i].start_offset % block_size == 0);
    }
  }
}

// 按指定空间管理后端创建设备对象，挂载由调用方另行发起。
seastar::future<DeviceRef>
Device::make_device(
  const std::string& device,
  device_type_t dtype,
  backend_type_t btype,
  device_id_t id)
{
  // 分段后端再按介质类型选择普通块或分区设备管理器。
  if (btype == backend_type_t::SEGMENTED) {
    // 将派生类所有权随异步结果转为统一设备引用。
    return SegmentManager::get_segment_manager(device, dtype, id
    ).then([](DeviceRef ret) {
      return ret;
    });
  } else {
    // 未指定后端不能默认当作随机块设备。
    ceph_assert(btype != backend_type_t::NONE);
    // 随机块工厂负责选择介质实现并转换设备编号。
    return get_rb_device(device, dtype, id
    ).then([](DeviceRef ret) {
      return ret;
    });
  }
}

namespace {

// 把创建阶段的系统错误映射到设备访问接口声明的错误集合。
/// Translate the errno of a failed device file creation into the matching
/// seastore error. Keeping the conditions apart matters: "the device file
/// does not fit on this filesystem" and "the disk is broken" need very
/// different responses from whoever reads the log.
check_create_device_ret create_device_error(const std::error_code &ec)
{
  switch (ec.value()) {
  // 空间不足单独上报，便于调用方调整设备容量。
  case ENOSPC:
    return crimson::ct_error::enospc::make();
  // 权限不足与操作被禁止共用访问拒绝结果。
  case EACCES:
  case EPERM:
    return crimson::ct_error::permission_denied::make();
  // 保留路径缺失，其他未识别错误归入 I/O 失败。
  case ENOENT:
    return crimson::ct_error::enoent::make();
  default:
    return crimson::ct_error::input_output_error::make();
  }
}

// 在创建失败后补查所在文件系统容量，最终仍返回空间不足。
/// Spell out an ENOSPC: the bare errno leaves the reader guessing how much
/// room was wanted and how much there was. Note that the size is per device,
/// and a seastore OSD may create several devices under the same mount point.
check_create_device_ret no_space_error(const std::string &path, size_t size)
{
  LOG_PREFIX(block_check_create_device);
  // query the directory, not the file: the failed attempt has already been
  // cleaned up by the time we get here
  // 从父目录查询剩余空间，相对文件名没有父目录时使用当前目录。
  auto dir = std::filesystem::path(path).parent_path();
  return seastar::file_system_space(
    dir.empty() ? "." : dir.native()
  ).handle_exception([](auto) {
    // the explanation is best-effort; the error itself is what matters
    // 空间查询自身失败也不能替换最初的分配错误。
    return std::filesystem::space_info{};
  }).then([path, size, FNAME](auto space) -> check_create_device_ret {
    ERROR("path={} out of space: need 0x{:x} ({}), the filesystem has {} "
          "available of {}; lower seastore_device_size or use a larger device",
          path, size, byte_u_t(size),
          byte_u_t(space.available), byte_u_t(space.capacity));
    // 容量信息仅用于说明失败原因，不在此处缩小设备重试。
    return crimson::ct_error::enospc::make();
  });
}

}

// 只给新建的块文件设置长度并预留空间，重入时保留已有入口。
check_create_device_ret check_create_device(
  const std::string path,
  size_t size)
{
  LOG_PREFIX(block_check_create_device);
  INFO("path={}, size=0x{:x}", path, size);
  // 用排他创建区分本次新文件和原有文件，限定后续清理范围。
  return seastar::open_file_dma(
    path,
    seastar::open_flags::exclusive |
    seastar::open_flags::rw |
    seastar::open_flags::create
  ).then([size, FNAME, path](auto file) {
    // 保持文件对象存活，直到分配和关闭的异步操作结束。
    return seastar::do_with(
      file,
      [size, FNAME, path](auto &f) -> seastar::future<>
    {
      DEBUG("path={} created, truncating to 0x{:x}", path, size);
      ceph_assert(f);
      // 先将逻辑文件长度设为请求的设备字节数。
      return f.truncate(
        size
      ).then([&f, size] {
        // 再为从零开始的整个区间分配空间，使容量不足在建盘时暴露。
        return f.allocate(0, size);
      }).finally([&f] {
        // 截断或分配失败也要等待关闭，再决定是否移除文件。
        return f.close();
      });
    }).handle_exception([FNAME, path](auto eptr) {
      // The open above is exclusive|create, so reaching here means we are
      // the ones who created the file. Take it away again: a device file
      // left behind half-allocated is indistinguishable from a complete
      // one to the next mkfs, which would then "succeed" and only fail
      // once the OSD is serving writes.
      WARN("path={} removing the partially created device file", path);
      // 仅在新建成功后的操作失败时尝试删除，删除异常在此消化。
      return seastar::remove_file(path).handle_exception([FNAME, path](auto rm_eptr) {
        ERROR("path={} could not remove the partially created device file -- {}; "
              "delete it before retrying", path, rm_eptr);
      }).then([eptr = std::move(eptr)]() mutable {
        // 重新传播进入清理路径的异常，供外层按原始错误码分类。
        return seastar::make_exception_future<>(std::move(eptr));
      });
    });
  // 汇合打开失败和新文件初始化结果，统一转为设备错误类型。
  }).then_wrapped([path, size, FNAME](auto f) -> check_create_device_ret {
    // 正常完成意味着新文件的关闭操作也已结束。
    if (!f.failed()) {
      DEBUG("path={} complete", path);
      std::ignore = f.discard_result();
      return seastar::now();
    }

    std::error_code ec;
    try {
      // 取出失败结果抛出的异常，以便区分系统错误和其他异常。
      f.get();
      return seastar::now();
    } catch (const std::system_error &e) {
      // 保存系统错误码，留给下方幂等和空间不足分支。
      ec = e.code();
    } catch (const std::exception &e) {
      ERROR("path={} creation error -- {}", path, e.what());
      // 没有可用系统错误码时只能报告 I/O 失败。
      return crimson::ct_error::input_output_error::make();
    } catch (...) {
      ERROR("path={} creation error", path);
      // 未知异常同样不能作为创建成功返回。
      return crimson::ct_error::input_output_error::make();
    }

    // 已存在即视为成功，此处不会核验旧文件是否达到请求大小。
    if (ec.value() == EEXIST) {
      DEBUG("path={} exists", path);
      return seastar::now();
    }
    // 空间不足时等待附加查询完成并保留专用错误。
    if (ec.value() == ENOSPC) {
      return no_space_error(path, size);
    }
    ERROR("path={} size=0x{:x} creation error -- {}", path, size, ec.message());
    // 其余系统错误由统一映射函数转换。
    return create_device_error(ec);
  });
}
}
