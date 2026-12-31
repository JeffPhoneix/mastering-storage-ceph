// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_TYPES_H
#define CEPHFS_MIRROR_TYPES_H

#include <map>
#include <set>
#include <iosfwd>
#include <string>
#include <string_view>
#include <variant>

#include "include/rados/librados.hpp"
#include "include/cephfs/libcephfs.h"
#include "mds/mdstypes.h"

namespace cephfs {
namespace mirror {

// 元数据池中的公共镜像对象，既供监听也承载目录同步统计。
static const std::string CEPHFS_MIRROR_OBJECT("cephfs_mirror");
// 统计键在此前缀后依次拼接文件系统名、对端 UUID 和目录路径。
static const std::string CEPHFS_MIRROR_SYNC_STAT_OMAP_PREFIX("sync_stat");

// 上报属性保留原始类型，序列化时据此选择 JSON 字段类型。
typedef std::variant<bool, uint64_t, std::string> AttributeValue;
// 一个文件系统或单个对端各自维护一份按名称覆盖的属性表。
typedef std::map<std::string, AttributeValue> Attributes;

// distinct filesystem identifier
// 镜像动作和对端集合都用编号与名称的组合作为文件系统身份。
struct Filesystem {
  // 本地编号来自 FSMap，远端按名称挂载时用零占位。
  fs_cluster_id_t fscid;
  // 挂载时用此名称在目标集群内选择文件系统。
  std::string fs_name;

  // 同名重建后编号不同，不能视为同一个文件系统。
  bool operator==(const Filesystem &rhs) const {
    return (fscid == rhs.fscid &&
            fs_name == rhs.fs_name);
  }

  // 任一身份字段改变都会使两者不等。
  bool operator!=(const Filesystem &rhs) const {
    return !(*this == rhs);
  }

  // 为有序容器提供与相等判断一致的键顺序。
  bool operator<(const Filesystem &rhs) const {
    // 优先按编号区分，避免同名文件系统合并。
    if (fscid != rhs.fscid) {
      return fscid < rhs.fscid;
    }

    // 编号相同的条目再按名称排序。
    return fs_name < rhs.fs_name;
  }
};

// specification of a filesystem -- pool id the metadata pool id.
// 启用通知同时传递挂载目标与监听对象所在的池。
struct FilesystemSpec {
  // 默认构造未指定目标，使用前需填好编号和池信息。
  FilesystemSpec() = default;
  // 将集群监听器已识别的文件系统与其元数据池配对。
  FilesystemSpec(const Filesystem &filesystem, uint64_t pool_id)
    : filesystem(filesystem),
      pool_id(pool_id) {
  }
  // 从分散字段构造时复制名称，避免依赖外部视图的寿命。
  FilesystemSpec(fs_cluster_id_t fscid, std::string_view fs_name, uint64_t pool_id)
    : filesystem(Filesystem{fscid, std::string(fs_name)}),
      pool_id(pool_id) {
  }

  // 交给镜像控制器定位对应的文件系统动作。
  Filesystem filesystem;
  // 用此元数据池编号创建访问镜像对象的 I/O 上下文。
  uint64_t pool_id;

  // 身份相同但元数据池不同的规格也不相等。
  bool operator==(const FilesystemSpec &rhs) const {
    return (filesystem == rhs.filesystem &&
            pool_id == rhs.pool_id);
  }

  // 按文件系统身份和池编号依次比较完整规格。
  bool operator<(const FilesystemSpec &rhs) const {
    // 身份不同就沿用文件系统自身的顺序。
    if (filesystem != rhs.filesystem) {
      return filesystem < rhs.filesystem;
    }

    // 仅在身份相同时由元数据池编号决定顺序。
    return pool_id < rhs.pool_id;
  }
};

std::ostream& operator<<(std::ostream& out, const Filesystem &filesystem);
std::ostream& operator<<(std::ostream& out, const FilesystemSpec &spec);

// 共享集群客户端，使服务上报可复用本地连接。
typedef std::shared_ptr<librados::Rados> RadosRef;
// 重放器通过共享句柄访问本地元数据池中的同步统计。
typedef std::shared_ptr<librados::IoCtx> IoCtxRef;

// not a shared_ptr since the type is incomplete
// 挂载句柄是裸指针，持有方负责卸载和释放，借用方不能延长其寿命。
typedef ceph_mount_info *MountRef;

// 用粗粒度单调时钟计算重启等待时间，避免受系统时间调整影响。
using clock = ceph::coarse_mono_clock;
// 记录失败或被隔离的时刻，供后续计算已等待的时长。
using monotime = ceph::coarse_mono_time;

// 保存一个快照的元数据键值，包括远端快照携带的源快照编号。
using SnapMetadata = std::map<std::string, std::string>;
// 按源快照编号索引元数据，使两端可按同一编号匹配。
using SnapMetadataMap = std::map<uint64_t, SnapMetadata>;
} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_TYPES_H
