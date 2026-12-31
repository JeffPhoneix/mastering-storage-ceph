// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_TYPES_H
#define LIBRBD_TYPES_H

#include "include/types.h"
#include "cls/rbd/cls_rbd_types.h"
#include "deep_copy/Types.h"
#include <map>
#include <memory>
#include <string>

namespace neorados { class IOContext; }

namespace librbd {

// Performance counters
enum {
  l_librbd_first = 26000,

  l_librbd_rd,               // read ops
  l_librbd_rd_bytes,         // bytes read
  l_librbd_rd_latency,       // average latency
  l_librbd_wr,
  l_librbd_wr_bytes,
  l_librbd_wr_latency,
  l_librbd_discard,
  l_librbd_discard_bytes,
  l_librbd_discard_latency,
  l_librbd_flush,
  l_librbd_flush_latency,

  l_librbd_ws,
  l_librbd_ws_bytes,
  l_librbd_ws_latency,

  l_librbd_cmp,
  l_librbd_cmp_bytes,
  l_librbd_cmp_latency,

  l_librbd_snap_create,
  l_librbd_snap_remove,
  l_librbd_snap_rollback,
  l_librbd_snap_rename,

  l_librbd_notify,
  l_librbd_resize,

  l_librbd_readahead,
  l_librbd_readahead_bytes,

  l_librbd_invalidate_cache,

  l_librbd_opened_time,
  l_librbd_lock_acquired_time,

  l_librbd_last,
};

// 每次派发可持有独立引用，镜像切换读快照时旧上下文仍可被在途请求使用。
typedef std::shared_ptr<neorados::IOContext> IOContext;

// 深复制用源快照编号查对应的目标快照编号。
typedef std::map<uint64_t, uint64_t> SnapSeqs;

// 记录一个镜像版本从哪个父快照继承数据及继承边界。
/// Full information about an image's parent.
struct ParentImageInfo {
  /// Identification of the parent.
  // 父池、命名空间、镜像标识和快照号共同定位读取来源。
  cls::rbd::ParentImageSpec spec;

  /** @brief Where the portion of data shared with the child image ends.
   * Since images can be resized multiple times, the portion of data shared
   * with the child image is not necessarily min(parent size, child size).
   * If the child image is first shrunk and then enlarged, the common portion
   * will be shorter. */
  // 共享前缀按字节计，缩容后再扩容不会自动恢复已截断的继承区。
  uint64_t overlap = 0;
};

// 按快照编号保存创建时的镜像视图，供切换、裁剪和父读查询。
struct SnapInfo {
  // 在同一快照命名空间内按名称反查编号。
  std::string name;
  // 区分用户、镜像复制等不同用途的快照。
  cls::rbd::SnapshotNamespace snap_namespace;
  // 快照时的镜像字节数，独立于当前头版本容量。
  uint64_t size;
  // 读历史版本时使用当时的父镜像和重叠范围。
  ParentImageInfo parent;
  // 保留保护、解除保护中等状态，不能简化为布尔值。
  uint8_t protection_status;
  // 该版本独有的标志位，包括对象映射是否失效。
  uint64_t flags;
  // 记录快照时间，供按编号查询。
  utime_t timestamp;
  // 将同一版本的属性一起复制到快照表项。
  SnapInfo(std::string _name,
           const cls::rbd::SnapshotNamespace &_snap_namespace,
           uint64_t _size, const ParentImageInfo &_parent,
           uint8_t _protection_status, uint64_t _flags, utime_t _timestamp)
    : name(_name), snap_namespace(_snap_namespace), size(_size),
      parent(_parent), protection_status(_protection_status), flags(_flags),
      timestamp(_timestamp) {
  }
};

// 打开请求按位选择父链、旧格式和迁移处理方式。
enum {
  // 只打开当前层，跳过父镜像的递归打开。
  OPEN_FLAG_SKIP_OPEN_PARENT = 1 << 0,
  // 指定按旧格式查找镜像。
  OPEN_FLAG_OLD_FORMAT       = 1 << 1,
  // 允许打开流程忽略迁移状态。
  OPEN_FLAG_IGNORE_MIGRATING = 1 << 2
};

// 分开记录只读原因，角色变化时仍可保留用户限制。
enum ImageReadOnlyFlag {
  // 调用者显式请求只读打开。
  IMAGE_READ_ONLY_FLAG_USER        = 1 << 0,
  // 非主镜像角色施加的只读限制。
  IMAGE_READ_ONLY_FLAG_NON_PRIMARY = 1 << 1,
};

// 创建快照时独立控制映射维护和暂停写入通知。
enum SnapCreateFlag {
  // 跳过快照对象映射的创建步骤。
  SNAP_CREATE_FLAG_SKIP_OBJECT_MAP             = 1 << 0,
  // 不向监听者发出静默请求。
  SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE         = 1 << 1,
  // 仍尝试静默，允许通知失败后继续创建。
  SNAP_CREATE_FLAG_IGNORE_NOTIFY_QUIESCE_ERROR = 1 << 2,
};

// 迁移期间用源定位信息和版本对应关系构造数据读取路径。
struct MigrationInfo {
  // 原生源池编号，负一表示没有指定该池。
  int64_t pool_id = -1;
  // 在源池内限定镜像所在的命名空间。
  std::string pool_namespace;
  // 保留源镜像名称供按名定位。
  std::string image_name;
  // 原生镜像的唯一标识，与可修改的名称分开。
  std::string image_id;
  // 导入源的描述串可独立于本地池编号存在。
  std::string source_spec;
  // 每个源版本对应深复制所需的目标快照序列。
  deep_copy::SnapMap snap_map;
  // 迁移写使用所选源映射对应各版本中最大的重叠字节数。
  uint64_t overlap = 0;
  // 指示迁移时是否将继承的数据一并展开。
  bool flatten = false;

  // 默认构造保留无源状态。
  MigrationInfo() {
  }
  // 将本次迁移的源和快照关系复制到镜像上下文使用的记录中。
  MigrationInfo(int64_t pool_id, const std::string& pool_namespace,
                const std::string& image_name, const std::string& image_id,
                const std::string& source_spec,
                const deep_copy::SnapMap &snap_map, uint64_t overlap,
                bool flatten)
    : pool_id(pool_id), pool_namespace(pool_namespace), image_name(image_name),
      image_id(image_id), source_spec(source_spec), snap_map(snap_map),
      overlap(overlap), flatten(flatten) {
  }

  // 只有既无源池又无源描述时才视为没有迁移信息。
  bool empty() const {
    return (pool_id == -1 && source_spec.empty());
  }
};

} // namespace librbd

#endif // LIBRBD_TYPES_H
