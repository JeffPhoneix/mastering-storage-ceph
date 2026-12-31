// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_API_TRASH_H
#define LIBRBD_API_TRASH_H

#include "include/rados/librados_fwd.hpp"
#include "include/rbd/librbd.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include <set>
#include <string>
#include <vector>

namespace librbd {

class ProgressContext;

struct ImageCtx;

namespace api {

// 管理镜像目录与回收站之间的转移及最终删除。
template <typename ImageCtxT = librbd::ImageCtx>
struct Trash {
  // 由恢复调用方限定本次可接受的条目来源。
  typedef std::set<cls::rbd::TrashImageSource> TrashImageSources;
  // 普通恢复入口不接管迁移临时隐藏的源镜像。
  static const TrashImageSources ALLOWED_RESTORE_SOURCES;

  // 按名称解析镜像，延迟秒数决定何时允许非强制删除。
  static int move(librados::IoCtx &io_ctx, rbd_trash_image_source_t source,
                  const std::string &image_name, uint64_t delay);
  // 已知镜像 ID 时直接发起移入流程，名称用于日后恢复。
  static int move(librados::IoCtx &io_ctx, rbd_trash_image_source_t source,
                  const std::string &image_name, const std::string &image_id,
                  uint64_t delay);
  // 按 ID 返回来源、原名和以秒表示的删除及到期时间。
  static int get(librados::IoCtx &io_ctx, const std::string &id,
                 trash_image_info_t *info);
  // 追加条目，可排除来源为正在删除的内部记录。
  static int list(librados::IoCtx &io_ctx,
                  std::vector<trash_image_info_t> &entries,
                  bool exclude_user_remove_source);
  // 按截止时间和可选池使用率筛选用户条目，按镜像数报告进度。
  static int purge(IoCtx& io_ctx, time_t expire_ts,
                   float threshold, ProgressContext& pctx);
  // 强制模式可跳过延迟期，仍须通过条目状态检查。
  static int remove(librados::IoCtx &io_ctx, const std::string &image_id,
                    bool force, ProgressContext& prog_ctx);
  // 只恢复允许来源的镜像，新名为空时复用原名。
  static int restore(librados::IoCtx &io_ctx,
                     const TrashImageSources& trash_image_sources,
                     const std::string &image_id,
                     const std::string &image_new_name);

};

} // namespace api
} // namespace librbd

extern template class librbd::api::Trash<librbd::ImageCtx>;

#endif // LIBRBD_API_TRASH_H
