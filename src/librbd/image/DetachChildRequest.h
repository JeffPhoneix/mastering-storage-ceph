// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_DETACH_CHILD_REQUEST_H
#define CEPH_LIBRBD_IMAGE_DETACH_CHILD_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "librbd/Types.h"
#include "librbd/internal.h"

class Context;

namespace librbd {

class ImageCtx;

namespace image {

// 解除父快照对子镜像的登记，必要时尝试回收失去最后一个子项的父快照。
template <typename ImageCtxT = ImageCtx>
class DetachChildRequest {
public:
  // 创建只需借用子镜像的解除请求。
  static DetachChildRequest* create(ImageCtxT& image_ctx, Context* on_finish) {
    return new DetachChildRequest(image_ctx, on_finish);
  }

  // 保存子镜像和外层回调，父镜像仅在回收时临时打开。
  DetachChildRequest(ImageCtxT& image_ctx, Context* on_finish)
    : m_image_ctx(image_ctx), m_on_finish(on_finish) {
  }
  // 析构前必须移交或关闭临时打开的父镜像。
  ~DetachChildRequest();

  // 从最早快照或当前头部确定原父关系并选择协议。
  void send();

private:
  /**
   * @verbatim
   *
   *                 <start>
   *                    |
   *     (v1)           | (v2)
   *    /--------------/ \--------------\
   *    |                               |
   *    v                               v
   * REMOVE_CHILD                   CHILD_DETACH
   *    |                               |
   *    |                               v
   *    |                           GET_SNAPSHOT
   *    |  (snapshot in-use)          . |
   *    |/. . . . . . . . . . . . . . . |
   *    |                               v
   *    |                           OPEN_PARENT
   *    |                               |
   *    |                               v           (has more children)
   *    |                           REMOVE_SNAPSHOT ---------------\
   *    |                               |                          |
   *    |                               v                  (noent) |
   *    |     (auto-delete when     GET_PARENT_TRASH_ENTRY . . . .\|
   *    |      last child detached)     |                          |
   *    |                               v                          v
   *    |                           REMOVE_PARENT_FROM_TRASH   CLOSE_PARENT
   *    |                               |                          |
   *    |/------------------------------/--------------------------/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 子镜像提供原父规格、子项身份和工作队列。
  ImageCtxT& m_image_ctx;
  // 最终返回解除结果，附带回收失败不覆盖成功。
  Context* m_on_finish;

  // 按父池及命名空间建立的访问上下文。
  librados::IoCtx m_parent_io_ctx;
  // 锁内复制的父快照定位信息，跨异步阶段保留。
  cls::rbd::ParentImageSpec m_parent_spec;
  // 父镜像头对象名，供解除和回读共用。
  std::string m_parent_header_name;

  // 回收快照时使用的快照命名空间，区别于池命名空间。
  cls::rbd::SnapshotNamespace m_parent_snap_namespace;
  // 与快照命名空间配对传给删除操作的名称。
  std::string m_parent_snap_name;

  // 仅回收期间持有，关闭或移交删除请求后清空。
  ImageCtxT* m_parent_image_ctx = nullptr;

  // 串行复用的快照信息与回收站条目应答缓冲区。
  ceph::bufferlist m_out_bl;
  // 删除父镜像时无需向外报告进度。
  NoOpProgressContext m_no_op;

  // 在父镜像头解除当前子项。
  void clone_v2_child_detach();
  // 确认解除后继续判断快照是否可回收。
  void handle_clone_v2_child_detach(int r);

  // 读取解除后的父快照状态和剩余子项数。
  void clone_v2_get_snapshot();
  // 仅为回收站中已无子项的快照打开父镜像。
  void handle_clone_v2_get_snapshot(int r);

  // 建立可执行快照删除操作的临时镜像上下文。
  void clone_v2_open_parent();
  // 限制临时上下文的日志和代理操作。
  void handle_clone_v2_open_parent(int r);

  // 按回读到的名字和命名空间删除快照。
  void clone_v2_remove_snapshot();
  // 根据剩余快照决定是否继续检查整个父镜像。
  void handle_clone_v2_remove_snapshot(int r);

  // 查询父镜像自身的回收站条目。
  void clone_v2_get_parent_trash_entry();
  // 检查来源、状态以及延迟删除期限。
  void handle_clone_v2_get_parent_trash_entry(int r);

  // 将临时打开的镜像交给回收站删除请求。
  void clone_v2_remove_parent_from_trash();
  // 删除尝试结束后丢弃已移交的上下文引用。
  void handle_clone_v2_remove_parent_from_trash(int r);

  // 无需删除整个镜像时主动关闭临时上下文。
  void clone_v2_close_parent();
  // 完成关闭后结束附带回收。
  void handle_clone_v2_close_parent(int r);

  // 从旧格式子池索引删除子项。
  void clone_v1_remove_child();
  // 旧索引项已缺失也算解除成功。
  void handle_clone_v1_remove_child(int r);

  // 交还解除结果并销毁本请求。
  void finish(int r);

};

} // namespace image
} // namespace librbd

extern template class librbd::image::DetachChildRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_DETACH_CHILD_REQUEST_H
