// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_TYPES_H
#define CEPH_LIBRBD_OBJECT_MAP_TYPES_H

namespace librbd {
namespace object_map {

// 按对象累计跨快照的差异，取值描述比较结果，与单幅映射的存在状态分开。
enum DiffState {
  // diff-iterate: hole with or without data captured in intermediate snapshot
  // deep-copy: hole without data captured in intermediate snapshot
  // 起止均为空洞时，差异遍历可忽略中间数据，深复制还要求中间也无数据。
  DIFF_STATE_HOLE         = 0,
  // diff-iterate, deep-copy: unchanged data
  // 对象仍有数据，比较期间未发现需要复制的变化。
  DIFF_STATE_DATA         = 1,
  // diff-iterate: new hole (data -> hole)
  // deep-copy: new hole (data -> hole) or hole with data captured in
  //            intermediate snapshot
  // 终点为空洞但需处理删除，深复制还要保留中间快照曾有数据的历史。
  DIFF_STATE_HOLE_UPDATED = 2,
  // diff-iterate, deep-copy: new data (hole -> data) or changed data
  // 终点有数据，期间出现新增或修改，需要按变化对象处理。
  DIFF_STATE_DATA_UPDATED = 3
};

} // namespace object_map
} // namespace librbd

#endif // CEPH_LIBRBD_OBJECT_MAP_TYPES_H
