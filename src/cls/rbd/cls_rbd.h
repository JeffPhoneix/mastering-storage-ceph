// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef __CEPH_CLS_RBD_H
#define __CEPH_CLS_RBD_H

#include "include/types.h"
#include "include/buffer_fwd.h"
#include "include/rbd_types.h"
#include "common/Formatter.h"
#include "cls/rbd/cls_rbd_types.h"

/// information about our parent image, if any
// 父镜像身份可由多个快照共享，当前镜像头的继承范围单独记录。
struct cls_rbd_parent {
  // 负池号表示尚未指定父池。
  int64_t pool_id = -1;
  // 空字符串指默认池命名空间，旧接口无法表达其他命名空间。
  std::string pool_namespace;
  // 用稳定的镜像标识定位父镜像，改名不改变引用。
  std::string image_id;
  // 父端必须固定到快照，默认哨兵不能作为克隆源。
  snapid_t snap_id = CEPH_NOSNAP;
  // 从偏移零开始继承的字节数，缺值表示镜像头不再引用父端，显式零仍有记录。
  std::optional<uint64_t> head_overlap = std::nullopt;

  // 缺少父键时可用默认实例表示空身份。
  cls_rbd_parent() {
  }
  // 将父快照定位信息与本次挂接的覆盖长度合成持久化记录。
  cls_rbd_parent(const cls::rbd::ParentImageSpec& parent_image_spec,
                 const std::optional<uint64_t>& head_overlap)
    : pool_id(parent_image_spec.pool_id),
      pool_namespace(parent_image_spec.pool_namespace),
      image_id(parent_image_spec.image_id), snap_id(parent_image_spec.snap_id),
      head_overlap(head_overlap) {
  }

  // 只判断身份是否完整，分离镜像头后快照仍可使用该身份。
  inline bool exists() const {
    return (pool_id >= 0 && !image_id.empty() && snap_id != CEPH_NOSNAP);
  }

  // 比较挂接目标时忽略继承长度，缩容不会改变父快照身份。
  inline bool operator==(const cls_rbd_parent& rhs) const {
    return (pool_id == rhs.pool_id &&
            pool_namespace == rhs.pool_namespace &&
            image_id == rhs.image_id &&
            snap_id == rhs.snap_id);
  }
  // 复用同一身份规则判断是否改挂了其他父端。
  inline bool operator!=(const cls_rbd_parent& rhs) const {
    return !(*this == rhs);
  }

  // 按最低可用服务端能力选择父记录布局。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    // NOTE: remove support for version 1 after Nautilus EOLed
    uint8_t version = 1;
    if ((features & CEPH_FEATURE_SERVER_NAUTILUS) != 0ULL) {
      // break backwards compatability when using nautilus or later OSDs
      version = 2;
    }

    // 最低可读版本同步提升，避免旧解码器把命名空间当作镜像标识。
    ENCODE_START(version, version, bl);
    encode(pool_id, bl);
    // 旧布局紧接池号存放镜像标识。
    if (version >= 2) {
      encode(pool_namespace, bl);
    }
    encode(image_id, bl);
    encode(snap_id, bl);
    // 第一版只能写整数，缺值与零在磁盘上无法区分。
    if (version == 1) {
      encode(head_overlap.value_or(0ULL), bl);
    } else {
      // 第二版保留继承范围是否存在的信息。
      encode(head_overlap, bl);
    }
    ENCODE_FINISH(bl);
  }

  // 按记录自身的版本恢复父引用，读取时无需重新查询集群版本。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(pool_id, bl);
    // 第一版没有命名空间字段，新建实例沿用默认命名空间。
    if (struct_v >= 2) {
      decode(pool_namespace, bl);
    }
    decode(image_id, bl);
    decode(snap_id, bl);
    if (struct_v == 1) {
      uint64_t overlap;
      decode(overlap, bl);
      // 旧记录即使读到零也会形成有值的可选量。
      head_overlap = overlap;
    } else {
      // 新记录可明确表示只为快照保留父身份。
      decode(head_overlap, bl);
    }
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_int("pool_id", pool_id);
    f->dump_string("pool_namespace", pool_namespace);
    f->dump_string("image_id", image_id);
    f->dump_unsigned("snap_id", snap_id);
    if (head_overlap) {
      f->dump_unsigned("head_overlap", *head_overlap);
    }
  }

  static std::list<cls_rbd_parent> generate_test_instances() {
    std::list<cls_rbd_parent> o;
    o.emplace_back();
    o.push_back(cls_rbd_parent{{1, "", "image id", 234}, {}});
    o.push_back(cls_rbd_parent{{1, "", "image id", 234}, {123}});
    o.push_back(cls_rbd_parent{{1, "ns", "image id", 234}, {123}});
    return o;
  }
};
// 让通用编码入口将服务端能力传给父记录。
WRITE_CLASS_ENCODER_FEATURES(cls_rbd_parent)

// 每个快照键保存一份创建时的镜像状态及后续可更新的引用信息。
struct cls_rbd_snap {
  // 与快照键后缀对应，默认哨兵指向当前镜像头。
  snapid_t id = CEPH_NOSNAP;
  // 名称与快照命名空间共同参与重名检查。
  std::string name;
  // 快照时的逻辑字节数，不随镜像头扩缩容变化。
  uint64_t image_size = 0;
  // 解除保护期间仍禁止删除，只有未保护状态允许移除。
  uint8_t protection_status = RBD_PROTECTION_STATUS_UNPROTECTED;
  // 旧布局在每份快照内保存完整的父身份和继承长度。
  cls_rbd_parent parent;
  // 独立保存快照标志，之后可按掩码修改。
  uint64_t flags = 0;
  // 由创建快照的服务端记录时间。
  utime_t timestamp;
  // 缺少命名空间的旧记录按用户快照解释。
  cls::rbd::SnapshotNamespace snapshot_namespace = {
    cls::rbd::UserSnapshotNamespace{}};
  // 对应独立子镜像集合的引用数，非零时阻止快照删除。
  uint32_t child_count = 0;
  // 新布局仅在快照内保存继承字节数，父身份从镜像头读取。
  std::optional<uint64_t> parent_overlap = std::nullopt;

  // 为旧编码未携带的尾部字段提供初始值。
  cls_rbd_snap() {
  }
  // 创建记录时同时接收旧式父引用和新版可选范围，写入前再按能力转换。
  cls_rbd_snap(snapid_t id, const std::string& name, uint64_t image_size,
               uint8_t protection_status, const cls_rbd_parent& parent,
               uint64_t flags, utime_t timestamp,
               const cls::rbd::SnapshotNamespace& snapshot_namespace,
               uint32_t child_count,
               const std::optional<uint64_t>& parent_overlap)
    : id(id), name(name), image_size(image_size),
      protection_status(protection_status), parent(parent), flags(flags),
      timestamp(timestamp), snapshot_namespace(snapshot_namespace),
      child_count(child_count), parent_overlap(parent_overlap) {
  }

  // 只有新版服务端可用且快照仍内嵌有效父身份时才需要迁移。
  bool migrate_parent_format(uint64_t features) const {
    return (((features & CEPH_FEATURE_SERVER_NAUTILUS) != 0) &&
            (parent.exists()));
  }

  // 结构版本固定为八，最低兼容版本决定中间是否保留旧字段。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    // NOTE: remove support for versions < 8 after Nautilus EOLed
    uint8_t min_version = 1;
    if ((features & CEPH_FEATURE_SERVER_NAUTILUS) != 0ULL) {
      // break backwards compatability when using nautilus or later OSDs
      min_version = 8;
    }

    ENCODE_START(8, min_version, bl);
    encode(id, bl);
    encode(name, bl);
    encode(image_size, bl);
    // 兼容旧读者时保留废弃特性槽及内嵌父记录，维持后续字段偏移。
    if (min_version < 8) {
      uint64_t image_features = 0;
      encode(image_features, bl); // unused -- preserve ABI
      encode(parent, bl, features);
    }
    // 保护状态之后各字段按引入顺序追加，供不同代际读者截取。
    encode(protection_status, bl);
    encode(flags, bl);
    encode(snapshot_namespace, bl);
    encode(timestamp, bl);
    encode(child_count, bl);
    // 新布局通过这个尾字段区分无父引用与零字节继承。
    encode(parent_overlap, bl);
    ENCODE_FINISH(bl);
  }

  // 分别依据兼容版本识别布局、依据结构版本判断尾字段是否存在。
  void decode(ceph::buffer::list::const_iterator& p) {
    DECODE_START(8, p);
    decode(id, p);
    decode(name, p);
    decode(image_size, p);
    // 兼容旧布局时必须消费废弃槽位，才能对齐后续字段。
    if (struct_compat < 8) {
      uint64_t features;
      decode(features, p); // unused -- preserve ABI
    }
    // 第二版起才有内嵌父记录，最低兼容版本达到八后已移出。
    if (struct_v >= 2 && struct_compat < 8) {
      decode(parent, p);
    }
    // 第三版之前新建实例沿用未保护状态。
    if (struct_v >= 3) {
      decode(protection_status, p);
    }
    // 第四版开始可独立恢复快照标志。
    if (struct_v >= 4) {
      decode(flags, p);
    }
    // 第五版开始可区分用户、组等快照命名空间。
    if (struct_v >= 5) {
      decode(snapshot_namespace, p);
    }
    // 第六版开始保存创建时刻。
    if (struct_v >= 6) {
      decode(timestamp, p);
    }
    // 第七版开始记录挂接的子镜像数。
    if (struct_v >= 7) {
      decode(child_count, p);
    }
    // 第八版可直接恢复快照自身的父覆盖范围。
    if (struct_v >= 8) {
      decode(parent_overlap, p);
    }
    DECODE_FINISH(p);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("id", id);
    f->dump_string("name", name);
    f->dump_unsigned("image_size", image_size);
    if (parent.exists()) {
      f->open_object_section("parent");
      parent.dump(f);
      f->close_section();
    }
    switch (protection_status) {
    case RBD_PROTECTION_STATUS_UNPROTECTED:
      f->dump_string("protection_status", "unprotected");
      break;
    case RBD_PROTECTION_STATUS_UNPROTECTING:
      f->dump_string("protection_status", "unprotecting");
      break;
    case RBD_PROTECTION_STATUS_PROTECTED:
      f->dump_string("protection_status", "protected");
      break;
    default:
      ceph_abort();
    }
    f->open_object_section("namespace");
    snapshot_namespace.dump(f);
    f->close_section();
    f->dump_stream("timestamp") << timestamp;
    f->dump_unsigned("child_count", child_count);
    if (parent_overlap) {
      f->dump_unsigned("parent_overlap", *parent_overlap);
    }
  }

  static std::list<cls_rbd_snap> generate_test_instances() {
    std::list<cls_rbd_snap> o;
    o.emplace_back();
    // the parent field is ignored in v8 and up, so let's avoid setting it.
    // otherwise check-generated.sh would fail due to the disprepancies between
    // the original dump and re-encoded dump
    o.push_back(cls_rbd_snap{1, "snap", 123456,
                             RBD_PROTECTION_STATUS_PROTECTED, {}, 31, {},
                             cls::rbd::UserSnapshotNamespace{}, 543, {}});
    o.push_back(cls_rbd_snap{1, "snap", 123456,
                             RBD_PROTECTION_STATUS_PROTECTED, {}, 31, {},
                             cls::rbd::UserSnapshotNamespace{}, 543, {0}});
    o.push_back(cls_rbd_snap{1, "snap", 123456,
                             RBD_PROTECTION_STATUS_PROTECTED, {}, 31, {},
                             cls::rbd::UserSnapshotNamespace{}, 543, {123}});
    return o;
  }
};
// 快照编码需透传服务端能力，以便选择兼容布局。
WRITE_CLASS_ENCODER_FEATURES(cls_rbd_snap)

#endif // __CEPH_CLS_RBD_H
