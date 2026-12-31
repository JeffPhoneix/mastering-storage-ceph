// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_API_IMAGE_H
#define LIBRBD_API_IMAGE_H

#include "include/rbd/librbd.hpp"
#include "include/rados/librados_fwd.hpp"
#include "librbd/Types.h"
#include <map>
#include <set>
#include <string>

namespace librbd {

class ImageOptions;
class ProgressContext;

struct ImageCtx;

namespace api {

// 汇集镜像目录、克隆关系、快照切换及跨镜像操作。
template <typename ImageCtxT = librbd::ImageCtx>
struct Image {
  // 第二版目录按镜像名称索引稳定编号。
  typedef std::map<std::string, std::string> ImageNameToIds;

  // 数据池上下文不可用时仍可从镜像头查询记录的池编号。
  static int64_t get_data_pool_id(ImageCtxT *ictx);

  // 按需刷新镜像后返回操作特性位集。
  static int get_op_features(ImageCtxT *ictx, uint64_t *op_features);

  // 清空结果并列出当前命名空间的镜像，含尚未移除完的记录。
  static int list_images(librados::IoCtx& io_ctx,
                         std::vector<image_spec_t> *images);
  // 只向映射插入第二版目录中的名称和编号。
  static int list_images_v2(librados::IoCtx& io_ctx,
                            ImageNameToIds *images);

  // 返回实际父镜像和父快照，迁移中跳过作为中间层的源镜像。
  static int get_parent(ImageCtxT *ictx,
                        librbd::linked_image_spec_t *parent_image,
                        librbd::snap_spec_t *parent_snap);

  // 清空结果后列出当前快照或头版本下各快照的直接子镜像。
  static int list_children(ImageCtxT *ictx,
                           std::vector<librbd::linked_image_spec_t> *images);
  // 按指定父快照列出直接子镜像，调用方需稳定镜像特性。
  static int list_children(ImageCtxT *ictx,
                           const cls::rbd::ParentImageSpec &parent_spec,
                           std::vector<librbd::linked_image_spec_t> *images);

  // 按编号只读打开后代继续枚举，已消失的镜像结束该分支。
  static int list_descendants(IoCtx& io_ctx, const std::string &image_id,
                              const std::optional<size_t> &max_level,
                              std::vector<librbd::linked_image_spec_t> *images);
  // 从选定快照或全部快照查后代，未指定层数时继续递归。
  static int list_descendants(ImageCtxT *ictx,
                              const std::optional<size_t> &max_level,
                              std::vector<librbd::linked_image_spec_t> *images);
  // 在调用方保护的镜像状态下从指定父快照扩展，零层不再下探。
  static int list_descendants(ImageCtxT *ictx,
                              const cls::rbd::ParentImageSpec &parent_spec,
                              const std::optional<size_t> &max_level,
                              std::vector<librbd::linked_image_spec_t> *images);

  // 按选项创建目标再复制，缺省布局会写回选项。
  static int deep_copy(ImageCtxT *ictx, librados::IoCtx& dest_md_ctx,
                       const char *destname, ImageOptions& opts,
                       ProgressContext &prog_ctx);
  // 在已打开的镜像之间复制到源选定版本，可要求解除父依赖。
  static int deep_copy(ImageCtxT *src, ImageCtxT *dest, bool flatten,
                       ProgressContext &prog_ctx);

  // 按命名空间和名称切换快照，空指针或空名称表示回到头版本。
  static int snap_set(ImageCtxT *ictx,
                      const cls::rbd::SnapshotNamespace &snap_namespace,
	              const char *snap_name);
  // 按编号等待镜像状态机完成版本切换。
  static int snap_set(ImageCtxT *ictx, uint64_t snap_id);

  // 按名称删除镜像，结合池策略决定保留回收站条目或立即移除。
  static int remove(librados::IoCtx& io_ctx, const std::string &image_name,
                    ProgressContext& prog_ctx);

  // 逐个解除直接子镜像对指定用户快照的依赖，按镜像个数报告进度。
  static int flatten_children(ImageCtxT *ictx, const char* snap_name, ProgressContext& pctx);

  // 按调用接口解析选项并等待镜像加密格式化完成。
  static int encryption_format(ImageCtxT *ictx, encryption_format_t format,
                               encryption_options_t opts, size_t opts_size,
                               bool c_api);
  // 按规格顺序准备加密格式，交给加载请求沿父链处理。
  static int encryption_load(ImageCtxT *ictx, const encryption_spec_t *specs,
                             size_t spec_count, bool c_api);
};

} // namespace api
} // namespace librbd

// 常规镜像上下文的实例由实现文件提供。
extern template class librbd::api::Image<librbd::ImageCtx>;

#endif // LIBRBD_API_IMAGE_H
