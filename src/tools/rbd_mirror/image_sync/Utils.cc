// -*- mode:c++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Utils.h"

namespace rbd {
namespace mirror {
namespace image_sync {
namespace util {

namespace {

// 各镜像端创建的同步快照共用这段名称开头。
static const std::string SNAP_NAME_PREFIX(".rbd-mirror");

} // anonymous namespace

// 用本地镜像端的 UUID 区分不同复制方在同一远端镜像上留下的快照。
std::string get_snapshot_name_prefix(const std::string& local_mirror_uuid) {
  // 末尾的点划定匹配边界，创建请求会在其后追加本次随机生成的 UUID。
  return SNAP_NAME_PREFIX + "." + local_mirror_uuid + ".";
}

} // namespace util
} // namespace image_sync
} // namespace mirror
} // namespace rbd
