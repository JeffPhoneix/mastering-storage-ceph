// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_SNAPSHOT_CREATE_REQUEST_H
#define CEPH_LIBRBD_DEEP_COPY_SNAPSHOT_CREATE_REQUEST_H

#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include "common/snap_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Types.h"
#include "librbd/internal.h"

#include <map>
#include <set>
#include <string>
#include <tuple>

class Context;

namespace librbd {
namespace deep_copy {

// 为一个源用户快照重建目标 HEAD 属性、快照记录和可选对象映射。
template <typename ImageCtxT = librbd::ImageCtx>
class SnapshotCreateRequest {
public:
  // 创建单次异步请求，由完成路径回收。
  static SnapshotCreateRequest* create(ImageCtxT *dst_image_ctx,
                                       const std::string &snap_name,
                                       const cls::rbd::SnapshotNamespace &snap_namespace,
                                       uint64_t size,
                                       const cls::rbd::ParentImageSpec &parent_spec,
                                       uint64_t parent_overlap,
                                       Context *on_finish) {
    return new SnapshotCreateRequest(dst_image_ctx, snap_name, snap_namespace, size,
                                     parent_spec, parent_overlap, on_finish);
  }

  // 复制快照名称、命名空间和该版本应记录的父关系与容量。
  SnapshotCreateRequest(ImageCtxT *dst_image_ctx,
                        const std::string &snap_name,
			const cls::rbd::SnapshotNamespace &snap_namespace,
			uint64_t size,
                        const cls::rbd::ParentImageSpec &parent_spec,
                        uint64_t parent_overlap, Context *on_finish);

  // 先配置 HEAD，再调用快照操作。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * SET_HEAD
   *    |
   *    v
   * CREATE_SNAP
   *    |
   *    v (skip if not needed)
   * CREATE_OBJECT_MAP
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用目标上下文访问快照索引、独占锁及元数据池。
  ImageCtxT *m_dst_image_ctx;
  // 目标用户快照名称，创建后据此查找本地编号。
  std::string m_snap_name;
  // 传给创建操作的命名空间，当前复制路径创建用户快照。
  cls::rbd::SnapshotNamespace m_snap_namespace;
  // 快照记录的镜像字节数，也决定对象映射条目数。
  uint64_t m_size;
  // 目标侧父镜像及父快照标识。
  cls::rbd::ParentImageSpec m_parent_spec;
  // 该版从父镜像继承的字节数。
  uint64_t m_parent_overlap;
  // 快照及所需映射就绪后通知外层复制请求。
  Context *m_on_finish;

  // 目标镜像所属的日志上下文。
  CephContext *m_cct;
  // 快照操作需要进度接口，此处不向对象复制进度转发。
  NoOpProgressContext m_prog_ctx;

  // 将目标可写版本调整到待创建快照的状态。
  void send_set_head();
  // HEAD 调整失败时不再创建快照。
  void handle_set_head(int r);

  // 跳过常规对象映射处理和静默通知，提交本地快照创建。
  void send_create_snap();
  // 快照成功后按目标功能决定是否初始化映射。
  void handle_create_snap(int r);

  // 以本地快照编号创建指定容量的空对象映射。
  void send_create_object_map();
  // 返回映射写入结果，失败不撤销已建快照。
  void handle_create_object_map(int r);

  // 为创建快照和写映射分别登记独占锁操作。
  Context *start_lock_op(int* r);

  // 结束本次创建并释放请求。
  void finish(int r);
};

} // namespace deep_copy
} // namespace librbd

extern template class librbd::deep_copy::SnapshotCreateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_DEEP_COPY_SNAPSHOT_CREATE_REQUEST_H
