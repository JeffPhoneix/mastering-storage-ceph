// -*- mode:c++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <string>

namespace rbd {
namespace mirror {
namespace image_sync {
namespace util {

// 返回包含末尾分隔点的前缀，供同步快照命名和远端父镜像检查共用。
std::string get_snapshot_name_prefix(const std::string& local_mirror_uuid);

} // namespace util
} // namespace image_sync
} // namespace mirror
} // namespace rbd
