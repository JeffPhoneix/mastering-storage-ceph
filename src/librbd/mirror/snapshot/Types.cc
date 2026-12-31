// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/Formatter.h"
#include "include/container_ios.h"
#include "include/encoding.h"
#include "include/stringify.h"
#include "librbd/mirror/snapshot/Types.h"

namespace librbd {
namespace mirror {
namespace snapshot {

// 编码独立的版本一头部，使删除流程只读计数即可定位分片。
void ImageStateHeader::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 记录对象个数，包含承载头部的零号对象。
  encode(object_count, bl);
  ENCODE_FINISH(bl);
}

// 从零号对象起始处读取带版本的计数。
void ImageStateHeader::decode(bufferlist::const_iterator& bl) {
  DECODE_START(1, bl);
  // 读取对象总数，结束头部解码后剩余字节属于状态正文。
  decode(object_count, bl);
  DECODE_FINISH(bl);
}

// 编码快照属性，快照编号由外层映射编码。
void SnapState::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 先写命名空间和名称，再写保护状态码。
  encode(snap_namespace, bl);
  encode(name, bl);
  encode(protection_status, bl);
  ENCODE_FINISH(bl);
}

// 按写入顺序从同一迭代器还原一份快照记录。
void SnapState::decode(bufferlist::const_iterator& bl) {
  DECODE_START(1, bl);
  // 命名空间和名称确定快照身份，最后一个字段恢复保护状态。
  decode(snap_namespace, bl);
  decode(name, bl);
  decode(protection_status, bl);
  DECODE_FINISH(bl);
}

void SnapState::dump(Formatter *f) const {
  f->open_object_section("namespace");
  snap_namespace.dump(f);
  f->close_section();
  f->dump_string("name", name);
  f->dump_unsigned("protection_status", protection_status);
}

std::ostream& operator<<(std::ostream& os, const SnapState& snap_state) {
  os << "["
     << "namespace=" << snap_state.snap_namespace << ", "
     << "name=" << snap_state.name << ", "
     << "protection=" << static_cast<int>(snap_state.protection_status)
     << "]";
  return os;
}

// 在分片之前生成完整的版本一镜像状态流。
void ImageState::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 先写镜像级属性，快照上限按个数保存。
  encode(name, bl);
  encode(features, bl);
  encode(snap_limit, bl);
  // 编码源快照编号到各自属性的映射。
  encode(snapshots, bl);
  // 元数据虽不参与状态比较，仍须完整交给副本。
  encode(metadata, bl);
  ENCODE_FINISH(bl);
}

// 从已拼接并去掉分片头部的正文解码镜像状态。
void ImageState::decode(bufferlist::const_iterator& bl) {
  DECODE_START(1, bl);
  // 按编码次序恢复名称、特性位和快照上限。
  decode(name, bl);
  decode(features, bl);
  decode(snap_limit, bl);
  // 先恢复源端快照映射，再取回二进制元数据值。
  decode(snapshots, bl);
  decode(metadata, bl);
  DECODE_FINISH(bl);
}

void ImageState::dump(Formatter *f) const {
  f->dump_string("name", name);
  f->dump_unsigned("features", features);
  f->dump_unsigned("snap_limit", snap_limit);
  f->open_array_section("snapshots");
  for (auto &[id, snap_state] : snapshots) {
    f->open_object_section(stringify(id).c_str());
    snap_state.dump(f);
    f->close_section(); // snap_state
  }
  f->close_section(); // snapshots
  f->open_object_section("metadata");
  for (auto &it : metadata) {
    f->dump_stream(it.first.c_str()) << it.second;
  }
  f->close_section(); // metadata
}

std::ostream& operator<<(std::ostream& os, const ImageState& image_state) {
  os << "["
     << "name=" << image_state.name << ", "
     << "features=" << image_state.features << ", "
     << "snap_limit=" << image_state.snap_limit << ", "
     << "snaps=" << image_state.snapshots << ", "
     << "metadata_count=" << image_state.metadata.size()
     << "]";
  return os;
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd
