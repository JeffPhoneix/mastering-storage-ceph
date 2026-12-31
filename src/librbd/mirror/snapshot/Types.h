// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_TYPES_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_TYPES_H

#include "cls/rbd/cls_rbd_types.h"
#include "include/buffer.h"
#include "include/types.h"

#include <map>
#include <string>

namespace librbd {
namespace mirror {
namespace snapshot {

// 主快照的镜像策略位可组合使用，与底层创建标志分开传递。
enum CreatePrimaryFlags {
  // 允许筛选后没有发送对端，供启用或角色切换等流程使用。
  CREATE_PRIMARY_FLAG_IGNORE_EMPTY_PEERS = (1 << 0),
  // 将主快照标成降级交接点，供对端识别角色变化。
  CREATE_PRIMARY_FLAG_DEMOTED            = (1 << 1),
  // 放宽前序角色限制，未完成的普通非主快照仍须先处理。
  CREATE_PRIMARY_FLAG_FORCE              = (1 << 2)
};

// 状态流的零号对象以此头部开头，正文紧随其后。
struct ImageStateHeader {
  // 状态对象总数包含零号对象，默认零值尚未提供有效计数。
  uint32_t object_count = 0;

  // 读取时先准备空头部，随后由解码填充。
  ImageStateHeader() {
  }
  // 写入时使用计算出的分片总数，删除时也可预置后备计数。
  ImageStateHeader(uint32_t object_count) : object_count(object_count) {
  }

  // 把带版本的计数追加到正文之前。
  void encode(bufferlist &bl) const;
  // 消费头部并让迭代器指向后续正文。
  void decode(bufferlist::const_iterator &it);
};

WRITE_CLASS_ENCODER(ImageStateHeader);

// 保存单份用户快照需要在副本上对齐的属性。
struct SnapState {
  // 与名称合起来标识快照所属空间。
  cls::rbd::SnapshotNamespace snap_namespace;
  // 采集时的源端名称，供另一端对齐重命名。
  std::string name;
  // 快照保护状态码，默认零，采集时从快照表复制。
  uint8_t protection_status = 0;

  // 为映射插入和后续解码提供空记录。
  SnapState() {
  }
  // 从同一条快照信息复制命名空间、名称和保护状态。
  SnapState(const cls::rbd::SnapshotNamespace &snap_namespace,
            const std::string &name, uint8_t protection_status)
    : snap_namespace(snap_namespace), name(name),
      protection_status(protection_status) {
  }

  // 三项属性全部相同才视为同一份快照状态。
  bool operator==(const SnapState& rhs) const {
    return snap_namespace == rhs.snap_namespace &&
           name == rhs.name && protection_status == rhs.protection_status;
  }

  // 按命名空间、名称和保护状态依次比较，供快照映射排序。
  bool operator<(const SnapState& rhs) const {
    // 命名空间不同就不比较各自空间中的名称。
    if (snap_namespace != rhs.snap_namespace) {
      return snap_namespace < rhs.snap_namespace;
    }
    // 在同一空间内先按名称确定顺序。
    if (name != rhs.name) {
      return name < rhs.name;
    }
    // 同名记录按保护状态码区分。
    return protection_status < rhs.protection_status;
  }

  // 按固定顺序写入单个快照的三项属性。
  void encode(bufferlist &bl) const;
  // 从状态流恢复快照属性，编号由外层映射提供。
  void decode(bufferlist::const_iterator &it);
  void dump(Formatter *f) const;
};

std::ostream& operator<<(std::ostream& os, const SnapState& snap_state);

WRITE_CLASS_ENCODER(SnapState);

// 镜像快照携带的可复制属性，数据对象由回放器另行复制。
struct ImageState {
  // 从目录查到的源镜像名称。
  std::string name;
  // 去除隐式启用位后的特性掩码。
  uint64_t features = 0;
  // 源镜像允许的快照个数上限，采集前初始化为零。
  uint64_t snap_limit = 0;
  // 按源端快照编号索引用户快照状态。
  std::map<uint64_t, SnapState> snapshots;
  // 过滤内部键后的元数据，值按二进制缓冲区保留。
  std::map<std::string, bufferlist> metadata;

  // 允许采集流程逐步填充或由读请求整体解码。
  ImageState() {
  }
  // 从已有属性构造独立的状态记录，包含元数据映射。
  ImageState(const std::string &name, uint64_t features, uint64_t snap_limit,
             const std::map<uint64_t, SnapState> &snapshots,
             const std::map<std::string, bufferlist> &metadata)
    : name(name), features(features), snap_limit(snap_limit),
      snapshots(snapshots), metadata(metadata) {
  }

  // 相等判断只覆盖到快照映射，元数据不同也可能相等。
  bool operator==(const ImageState& rhs) const {
    return name == rhs.name && features == rhs.features &&
           snap_limit == rhs.snap_limit && snapshots == rhs.snapshots;
  }

  // 排序与相等判断采用相同字段范围，不比较元数据。
  bool operator<(const ImageState& rhs) const {
    // 首先按镜像名称区分记录。
    if (name != rhs.name) {
      return name < rhs.name;
    }
    // 同名镜像继续比较特性掩码。
    if (features != rhs.features) {
      return features < rhs.features;
    }
    // 特性相同后按允许的快照数量排序。
    if (snap_limit != rhs.snap_limit) {
      return snap_limit < rhs.snap_limit;
    }
    // 最后按源端编号及对应的快照属性比较映射。
    return snapshots < rhs.snapshots;
  }

  // 序列化包含未参与比较的元数据。
  void encode(bufferlist &bl) const;
  // 从连续状态流恢复全部属性和两个映射。
  void decode(bufferlist::const_iterator &it);
  void dump(Formatter *f) const;
};

std::ostream& operator<<(std::ostream& os, const ImageState& image_state);

WRITE_CLASS_ENCODER(ImageState);

} // namespace snapshot
} // namespace mirror
} // namespace librbd

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_TYPES_H
