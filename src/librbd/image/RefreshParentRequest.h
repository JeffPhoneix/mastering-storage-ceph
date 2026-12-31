// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_REFRESH_PARENT_REQUEST_H
#define CEPH_LIBRBD_IMAGE_REFRESH_PARENT_REQUEST_H

#include "include/int_types.h"
#include "include/rados/librados_fwd.hpp"
#include "librbd/Types.h"

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 将准备父镜像、发布新指针和回收剩余上下文分成三个阶段。
template <typename ImageCtxT = ImageCtx>
class RefreshParentRequest {
public:
  // 返回由外层刷新或切换快照流程管理的请求，阶段完成后仍可使用。
  static RefreshParentRequest *create(ImageCtxT &child_image_ctx,
                                      const ParentImageInfo &parent_md,
                                      const MigrationInfo &migration_info,
                                      Context *on_finish) {
    return new RefreshParentRequest(child_image_ctx, parent_md, migration_info,
                                    on_finish);
  }

  // 调用方持有子镜像锁时判断现有父上下文能否沿用。
  static bool is_refresh_required(ImageCtxT &child_image_ctx,
                                  const ParentImageInfo &parent_md,
                                  const MigrationInfo &migration_info);

  // 准备新父上下文，完成通知不代表子镜像已切换。
  void send();
  // 在子镜像写锁内同时交换父镜像及其集群连接。
  void apply();
  // 关闭请求手中剩余的镜像，使用单独的收尾回调。
  void finalize(Context *on_finish);

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    | (open required)
   *    |----------------> OPEN_PARENT * * * * * * * * * * * * * * *
   *    |                     |                                    *
   *    |                     v                        (on error)  *
   *    \----------------> <apply>                                 *
   *                          |                                    *
   *                          | (close required)                   *
   *                          |-----------------> CLOSE_PARENT     *
   *                          |                      |             *
   *                          |                      v             *
   *                          |                   RESET_EXISTENCE  *
   *                          |                      |             *
   *                          |                      v             *
   *                          \-----------------> <finish> < * * * *
   *
   * @endverbatim
   */

  // 保存本轮刷新选中的父规格及迁移来源。
  RefreshParentRequest(ImageCtxT &child_image_ctx,
                       const ParentImageInfo &parent_md,
                       const MigrationInfo &migration_info, Context *on_finish);

  // 借用将要切换继承来源的镜像。
  ImageCtxT &m_child_image_ctx;
  // 目标父快照及从头部起算的重叠字节数。
  ParentImageInfo m_parent_md;
  // 非空时由迁移流程解析并打开源镜像。
  MigrationInfo m_migration_info;
  // 准备阶段的完成对象，收尾时替换为新回调。
  Context *m_on_finish;

  // 交换前暂存新父镜像，交换后持有待关闭的旧父镜像。
  ImageCtxT *m_parent_image_ctx = nullptr;
  // 随父镜像一起移交的可选独立集群连接。
  librados::Rados *m_parent_rados = nullptr;

  // 保存打开回调的首个错误，供重置缓存后恢复。
  int m_error_result;

  // 当前已挂父上下文但目标不再需要时请求关闭。
  static bool is_close_required(ImageCtxT &child_image_ctx,
                                const ParentImageInfo &parent_md,
                                const MigrationInfo &migration_info);
  // 缺少上下文或目标身份变化时需要重新打开。
  static bool is_open_required(ImageCtxT &child_image_ctx,
                               const ParentImageInfo &parent_md,
                               const MigrationInfo &migration_info);
  // 结合父链位置、重叠范围和迁移信息判定是否需要父镜像。
  static bool does_parent_exist(ImageCtxT &child_image_ctx,
                                const ParentImageInfo &parent_md,
                                const MigrationInfo &migration_info);

  // 选择迁移源打开流程或普通只读父快照打开流程。
  void send_open_parent();
  // 把打开结果交回外层，留待其决定后续阶段。
  Context *handle_open_parent(int *result);

  // 关闭当前由请求持有的父上下文。
  void send_close_parent();
  // 释放配套连接并启动对象存在性缓存重置。
  Context *handle_close_parent(int *result);

  // 通知子镜像对象分发层丢弃过期的存在性信息。
  void send_reset_existence_cache();
  // 以已记录的打开错误优先完成收尾阶段。
  Context *handle_reset_existence_cache(int *result);

  // 无需等待后续操作时直接完成当前阶段。
  void send_complete(int r);

  // 只保留首次打开失败，不让后续成功将其清除。
  void save_result(int *result) {
    if (m_error_result == 0 && *result < 0) {
      m_error_result = *result;
    }
  }

};

} // namespace image
} // namespace librbd

extern template class librbd::image::RefreshParentRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_REFRESH_PARENT_REQUEST_H
