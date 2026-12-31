// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_REPLAYER_UTILS_H
#define RBD_MIRROR_IMAGE_REPLAYER_UTILS_H

#include "include/rados/librados_fwd.hpp"
#include <string>

namespace cls { namespace journal { struct Client; } }
namespace librbd { namespace journal { struct MirrorPeerClientMeta; } }

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace util {

// 用池名、可选命名空间和镜像名构造可读名称，镜像改名后需重新计算。
std::string compute_image_spec(librados::IoCtx& io_ctx,
                               const std::string& image_name);

// 从日志客户端登记数据提取镜像对端元数据，失败返回假并保留输出参数原值。
bool decode_client_meta(const cls::journal::Client& client,
                        librbd::journal::MirrorPeerClientMeta* client_meta);

} // namespace util
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

#endif // RBD_MIRROR_IMAGE_REPLAYER_UTILS_H
