// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_SET_HEAD_REQUEST_H
#define CEPH_LIBRBD_DEEP_COPY_SET_HEAD_REQUEST_H

#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include "common/snap_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Types.h"
#include <map>
#include <set>
#include <string>
#include <tuple>

class Context;

namespace librbd {
namespace deep_copy {

// 按指定版本调整目标 HEAD 的容量和父关系，供创建快照或结束同步使用。
template <typename ImageCtxT = librbd::ImageCtx>
class SetHeadRequest {
public:
  // 分配一次性请求，完成后自行销毁。
  static SetHeadRequest* create(ImageCtxT *image_ctx, uint64_t size,
                                const cls::rbd::ParentImageSpec &parent_spec,
                                uint64_t parent_overlap,
                                Context *on_finish) {
    return new SetHeadRequest(image_ctx, size, parent_spec, parent_overlap,
                              on_finish);
  }

  // 保存期望的头信息，父重叠字节数不得超过目标容量。
  SetHeadRequest(ImageCtxT *image_ctx, uint64_t size,
                 const cls::rbd::ParentImageSpec &parent_spec,
                 uint64_t parent_overlap, Context *on_finish);

  // 从尺寸检查开始，所有属性已匹配时可以直接完成。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v (skip if not needed)
   * SET_SIZE
   *    |
   *    v (skip if not needed)
   * DETACH_PARENT
   *    |
   *    v (skip if not needed)
   * ATTACH_PARENT
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用要修改头对象和内存元数据的目标镜像。
  ImageCtxT *m_image_ctx;
  // 期望的 HEAD 容量，单位为字节。
  uint64_t m_size;
  // 要挂接的父镜像及其快照标识，空规格表示无父镜像。
  cls::rbd::ParentImageSpec m_parent_spec;
  // 从父镜像继承的前缀字节数，改变它也可能需要先拆除旧关系。
  uint64_t m_parent_overlap;
  // 三个阶段完成或任一步失败时交付结果。
  Context *m_on_finish;

  // 用目标端上下文记录头属性修改结果。
  CephContext *m_cct;

  // 仅在容量有变化时修改头对象记录。
  void send_set_size();
  // 更新内存大小，缩容时同步裁剪父重叠。
  void handle_set_size(int r);

  // 父标识或重叠不匹配时先移除已有关系。
  void send_detach_parent();
  // 拆除成功后清空内存中的父元数据。
  void handle_detach_parent(int r);

  // 复查当前父关系，仅在未达目标状态时挂接。
  void send_attach_parent();
  // 将已写入的父规格和重叠一起发布到内存。
  void handle_attach_parent(int r);

  // 为单步头修改登记在途操作，拒绝时返回空指针和错误码。
  Context *start_lock_op(int* r);

  // 通知上层并释放一次性请求。
  void finish(int r);
};

} // namespace deep_copy
} // namespace librbd

extern template class librbd::deep_copy::SetHeadRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_DEEP_COPY_SET_HEAD_REQUEST_H
