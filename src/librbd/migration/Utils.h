// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_UTILS_H
#define CEPH_LIBRBD_MIGRATION_UTILS_H

#include "include/common_fwd.h"
#include "librbd/io/Types.h"
#include "librbd/migration/Types.h"
#include <optional>
#include <string>

namespace librbd {
namespace migration {
namespace util {

// 解析迁移源的 HTTP 或 HTTPS 地址，返回零才可用输出建立会话，失败返回 -EINVAL。
int parse_url(CephContext* cct, const std::string& url, UrlSpec* url_spec);

// 按版本从旧到新传递上一版字节数，在本版差异中标记请求范围内因缩容而消失的字节。
void zero_shrunk_snapshot(CephContext* cct, const io::Extents& image_extents,
                          uint64_t snap_id, uint64_t new_size,
                          std::optional<uint64_t> *previous_size,
                          io::SparseExtents* sparse_extents);
// 按非空升序请求列表原地重组差异，写入归到下一可用请求点，读取仍取原版本。
void merge_snapshot_delta(const io::SnapIds& snap_ids,
                          io::SnapshotDelta* snapshot_delta);

} // namespace util
} // namespace migration
} // namespace librbd

#endif // CEPH_LIBRBD_MIGRATION_UTILS_H
