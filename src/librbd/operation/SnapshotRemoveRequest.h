// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_SNAPSHOT_REMOVE_REQUEST_H
#define CEPH_LIBRBD_OPERATION_SNAPSHOT_REMOVE_REQUEST_H

#include "librbd/operation/Request.h"
#include "include/buffer.h"
#include "librbd/Types.h"
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 将快照从可见名称移入回收站，并在引用允许时清除关联资源。
template <typename ImageCtxT = ImageCtx>
class SnapshotRemoveRequest : public Request<ImageCtxT> {
public:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * TRASH_SNAP
   *    |
   *    v (skip if unsupported)
   * GET_SNAP
   *    |
   *    v (skip if unnecessary)
   * LIST_CHILDREN <-------------\
   *    |                        |
   *    v (skip if unnecessary)  | (repeat as needed)
   * DETACH_STALE_CHILD ---------/
   *    |
   *    v (skip if unnecessary)
   * DETACH_CHILD
   *    |
   *    v (skip if disabled/in-use)
   * REMOVE_OBJECT_MAP
   *    |
   *    v (skip if not mirror snapshot)
   * REMOVE_IMAGE_STATE
   *    |
   *    v (skip if in-use)
   * RELEASE_SNAP_ID
   *    |
   *    v (skip if in-use)
   * REMOVE_SNAP
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 为已有快照身份的调用者创建请求，发送后由完成链回收。
  static SnapshotRemoveRequest *create(
      ImageCtxT &image_ctx, const cls::rbd::SnapshotNamespace &snap_namespace,
      const std::string &snap_name, uint64_t snap_id, Context *on_finish) {
    return new SnapshotRemoveRequest(image_ctx, on_finish, snap_namespace,
                                     snap_name, snap_id);
  }

  // 同时保留原命名空间、名称和编号，供不同格式及清理阶段使用。
  SnapshotRemoveRequest(ImageCtxT &image_ctx, Context *on_finish,
			const cls::rbd::SnapshotNamespace &snap_namespace,
		        const std::string &snap_name,
			uint64_t snap_id);

protected:
  // 在实际执行前复查本地快照记录是否仍在。
  void send_op() override;
  // 删除阶段通过专用回调衔接，通用完成只接收终态。
  bool should_complete(int r) override;

  // 用原命名空间与名称记录删除意图。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::SnapRemoveEvent(op_tid, m_snap_namespace, m_snap_name);
  }

private:
  // 保存入口处的命名空间，移入回收站后仍据此判断镜像同步类型。
  cls::rbd::SnapshotNamespace m_snap_namespace;
  // 保存最近一次从头部列出的子镜像池、命名空间和镜像标识。
  cls::rbd::ChildImageSpecs m_child_images;
  // 供旧格式按名删除以及清除本地名称索引。
  std::string m_snap_name;
  // 供新格式头部、对象映射和数据池定位同一快照。
  uint64_t m_snap_id;
  // 本次移入回收站成功或返回已存在时置位，直接清理回收站时保持为假。
  bool m_trashed_snapshot = false;
  // 记录子引用是否仍阻止物理清理，摘除失效项后重新判断。
  bool m_child_attached = false;

  // 复用为快照信息和子镜像列表的异步读缓冲。
  ceph::bufferlist m_out_bl;

  // 旧格式直接回收编号，新格式优先处理回收站。
  void trash_snap();
  // 区分不支持回收站、已移入和真正失败。
  void handle_trash_snap(int r);

  // 从头部重新读取快照的子引用计数。
  void get_snap();
  // 有子引用时继续列举，无引用时检查本镜像的父关系。
  void handle_get_snap(int r);

  // 拉取当前仍登记在快照下的子镜像集合。
  void list_children();
  // 将列表解码到本轮集合并处理列表缺失。
  void handle_list_children(int r);

  // 每轮最多提交一次已消失子池的引用清理。
  void detach_stale_child();
  // 清理后重新列举，避免继续依赖旧集合。
  void handle_detach_stale_child(int r);

  // 检查本镜像是否还需在父镜像下登记为子镜像。
  void detach_child();
  // 父端引用已不存在时仍可继续清理。
  void handle_detach_child(int r);

  // 有下游子引用时保留快照，否则按需移除对象映射。
  void remove_object_map();
  // 映射删除成功后进入镜像同步状态清理。
  void handle_remove_object_map(int r);

  // 按原快照类型决定是否移除附加镜像状态。
  void remove_image_state();
  // 容忍附加状态已被移除的情况。
  void handle_remove_image_state(int r);

  // 向有效的数据池归还自管理快照号。
  void release_snap_id();
  // 编号已不存在时仍可继续删除头部记录。
  void handle_release_snap_id(int r);

  // 使用镜像格式对应的定位方式删除快照元数据。
  void remove_snap();
  // 头部确认删除后才移除本地索引。
  void handle_remove_snap(int r);

  // 在镜像写锁下同时删除编号及名称索引项。
  void remove_snap_context();
  // 仅在父标识有效且无其他快照引用它时返回未找到。
  int scan_for_parents(cls::rbd::ParentImageSpec &pspec);

};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::SnapshotRemoveRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_SNAPSHOT_REMOVE_REQUEST_H
