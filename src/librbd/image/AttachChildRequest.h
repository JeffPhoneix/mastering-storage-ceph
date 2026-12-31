// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_ATTACH_CHILD_REQUEST_H
#define CEPH_LIBRBD_IMAGE_ATTACH_CHILD_REQUEST_H

#include "include/common_fwd.h"
#include "include/int_types.h"
#include "include/rados/librados.hpp"

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 维护从父快照查找子镜像的反向记录，迁移时还要撤销旧记录。
template <typename ImageCtxT = ImageCtx>
class AttachChildRequest {
public:
  // 调用方须让涉及的镜像上下文存活到完成通知。
  static AttachChildRequest* create(ImageCtxT *image_ctx,
                                    ImageCtxT *parent_image_ctx,
                                    const librados::snap_t &parent_snap_id,
                                    ImageCtxT *old_parent_image_ctx,
                                    const librados::snap_t &old_parent_snap_id,
                                    uint32_t clone_format,
                                    Context* on_finish) {
      return new AttachChildRequest(image_ctx, parent_image_ctx, parent_snap_id,
                                    old_parent_image_ctx, old_parent_snap_id,
                                    clone_format, on_finish);
  }

  // 保存两端快照编号，允许新旧父镜像的编号不同。
  AttachChildRequest(ImageCtxT *image_ctx,
                     ImageCtxT *parent_image_ctx,
                     const librados::snap_t &parent_snap_id,
                     ImageCtxT *old_parent_image_ctx,
                     const librados::snap_t &old_parent_snap_id,
                     uint32_t clone_format,
                     Context* on_finish);

  // 启动一次登记，完成后请求自行销毁。
  void send();

private:
  /**
   * @verbatim
   *
   *                     <start>
   *    (clone v1)          |        (clone v2)
   *      /----------------/ \---------------\
   *      |                                  |
   *      v                                  v
   *  V1 ADD CHILD                       V2 SET CLONE
   *      |                                  |
   *      v                                  v
   *  V1 VALIDATE PROTECTED              V2 ATTACH CHILD
   *      |                                  |
   *      |                                  v
   *  V1 REMOVE CHILD FROM OLD PARENT    V2 DETACH CHILD FROM OLD PARENT
   *      |                                  |
   *      \----------------\ /---------------/
   *                        |
   *                        v
   *                     <finish>
   *
   * @endverbatim
   */

  // 子镜像提供登记身份及旧格式索引所在的元数据池。
  ImageCtxT *m_image_ctx;
  // 新父镜像提供快照保护状态或新版索引所在的头对象。
  ImageCtxT *m_parent_image_ctx;
  // 反向记录归属的目标快照编号。
  librados::snap_t m_parent_snap_id;
  // 普通克隆传空，迁移重挂时指向待解除关联的一端。
  ImageCtxT *m_old_parent_image_ctx;
  // 仅有旧父镜像时才用于删除原快照下的记录。
  librados::snap_t m_old_parent_snap_id;
  // 克隆格式决定反向记录的位置，值为一时使用共享索引。
  uint32_t m_clone_format;
  // 最终通知克隆或迁移流程继续。
  Context* m_on_finish;

  // 沿用子镜像的运行上下文记录各阶段结果。
  CephContext *m_cct;

  // 在子镜像所在池登记父快照到子镜像的映射。
  void v1_add_child();
  // 区分新建时的冲突与重挂时可接受的重复登记。
  void handle_v1_add_child(int r);

  // 重新读取父镜像状态以核对登记期间的保护变化。
  void v1_refresh();
  // 只有确认目标快照仍受保护才允许清理旧关系。
  void handle_v1_refresh(int r);

  // 有旧父镜像时移除旧索引项。
  void v1_remove_child_from_old_parent();
  // 将旧索引项已不存在视为清理完成。
  void handle_v1_remove_child_from_old_parent(int r);

  // 在子镜像头标明以后按新版协议解除关系。
  void v2_set_op_feature();
  // 特性写成功后才能改动新父镜像头。
  void handle_v2_set_op_feature(int r);

  // 向目标父快照登记包含池和命名空间的子镜像身份。
  void v2_child_attach();
  // 确认目标记录存在后再转入旧端清理。
  void handle_v2_child_attach(int r);

  // 重挂时向原父快照发出解除请求。
  void v2_child_detach_from_old_parent();
  // 将旧端清理结果归并为整次登记的结果。
  void handle_v2_child_detach_from_old_parent(int r);

  // 通知调用方后释放请求，已完成的跨对象写入不会在这里撤回。
  void finish(int r);
};

} // namespace image
} // namespace librbd

extern template class librbd::image::AttachChildRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_ATTACH_CHILD_REQUEST_H
