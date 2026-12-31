// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_IMAGE_TYPES_H
#define LIBRBD_IMAGE_TYPES_H

namespace librbd {
namespace image {

// 创建镜像时用这些位控制是否执行镜像复制启用步骤。
enum {
  // 单独指定跳过位时，即使池按整池模式复制也跳过启用。
  CREATE_FLAG_SKIP_MIRROR_ENABLE  = 1 << 0,
  // 单独指定强制位时，池未采用整池模式也进入启用流程。
  CREATE_FLAG_FORCE_MIRROR_ENABLE = 1 << 1,
  // 创建请求提取这两位后按完整值比较，两个位同时置位不等于任一单独选项。
  CREATE_FLAG_MIRROR_ENABLE_MASK = (CREATE_FLAG_SKIP_MIRROR_ENABLE |
                                    CREATE_FLAG_FORCE_MIRROR_ENABLE),
};

} // namespace image
} // librbd

#endif // LIBRBD_IMAGE_TYPES_H
