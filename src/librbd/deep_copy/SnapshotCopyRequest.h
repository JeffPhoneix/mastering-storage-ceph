// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_DEEP_COPY_SNAPSHOT_COPY_REQUEST_H
#define CEPH_LIBRBD_DEEP_COPY_SNAPSHOT_COPY_REQUEST_H

#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include "common/RefCountedObj.h"
#include "common/snap_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Types.h"
#include <map>
#include <set>
#include <string>
#include <tuple>

class Context;

namespace librbd {

namespace asio { struct ContextWQ; }

namespace deep_copy {

// 先整理目标快照及保护状态，再向对象复制阶段交付版本配对。
template <typename ImageCtxT = librbd::ImageCtx>
class SnapshotCopyRequest : public RefCountedObject {
public:
  // 创建带初始引用的请求，外层可另持引用以便取消。
  static SnapshotCopyRequest* create(ImageCtxT *src_image_ctx,
                                     ImageCtxT *dst_image_ctx,
                                     librados::snap_t src_snap_id_start,
                                     librados::snap_t src_snap_id_end,
                                     librados::snap_t dst_snap_id_start,
                                     bool flatten, asio::ContextWQ *work_queue,
                                     SnapSeqs *snap_seqs, Context *on_finish) {
    return new SnapshotCopyRequest(src_image_ctx, dst_image_ctx,
                                   src_snap_id_start, src_snap_id_end,
                                   dst_snap_id_start, flatten, work_queue,
                                   snap_seqs, on_finish);
  }

  // 固定两端起点、源终点和现有配对副本，两端须同时有基线或同时从零开始。
  SnapshotCopyRequest(ImageCtxT *src_image_ctx, ImageCtxT *dst_image_ctx,
                      librados::snap_t src_snap_id_start,
                      librados::snap_t src_snap_id_end,
                      librados::snap_t dst_snap_id_start,
                      bool flatten, asio::ContextWQ *work_queue,
                      SnapSeqs *snap_seqs, Context *on_finish);

  // 在修改目标前分别核对两端的父镜像规格。
  void send();
  // 仅设置取消标志，已发操作在回调检查点处理取消。
  void cancel();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |   /-----------\
   *    |   |           |
   *    v   v           | (repeat as needed)
   * UNPROTECT_SNAP ----/
   *    |
   *    |   /-----------\
   *    |   |           |
   *    v   v           | (repeat as needed)
   * REMOVE_SNAP -------/
   *    |
   *    |   /-----------\
   *    |   |           |
   *    v   v           | (repeat as needed)
   * CREATE_SNAP -------/
   *    |
   *    |   /-----------\
   *    |   |           |
   *    v   v           | (repeat as needed)
   * PROTECT_SNAP ------/
   *    |
   *    v
   * SET_HEAD (skip if not needed)
   *    |
   *    v
   * RESIZE_OBJECT_MAP (skip if not needed)
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 用升序集合保存扫描范围，异步返回后可按编号续扫。
  typedef std::set<librados::snap_t> SnapIdSet;

  // 提供待复制版本的大小、父重叠和保护状态。
  ImageCtxT *m_src_image_ctx;
  // 接收快照修改并提供本地编号索引。
  ImageCtxT *m_dst_image_ctx;
  // 源基线编号，创建与保护扫描从其后开始。
  librados::snap_t m_src_snap_id_start;
  // 包含在范围内的源终点，HEAD 用 CEPH_NOSNAP 表示。
  librados::snap_t m_src_snap_id_end;
  // 目标基线编号，清理时保留它及更早版本。
  librados::snap_t m_dst_snap_id_start;
  // 展平时创建的版本不再指定父镜像和重叠。
  bool m_flatten;
  // 将入口父关系校验失败的通知移交给调用方工作队列。
  asio::ContextWQ *m_work_queue;
  // 调用者提供的配对表，仅在本阶段成功时覆盖。
  SnapSeqs *m_snap_seqs_result;
  // 请求私有的源到目标编号映射，支持沿用已有配对。
  SnapSeqs m_snap_seqs;
  // 快照整理结束时通知上层继续复制或处理失败。
  Context *m_on_finish;

  // 使用目标端上下文记录两端版本配对和保护状态。
  CephContext *m_cct;
  // 截至指定终点的源快照编号，起点由各阶段单独跳过。
  SnapIdSet m_src_snap_ids;
  // 构造时已有的目标快照编号，不随随后创建的快照扩充。
  SnapIdSet m_dst_snap_ids;
  // 阶段内最近选中的编号，切换阶段用 HEAD 哨兵重置游标。
  librados::snap_t m_prev_snap_id = CEPH_NOSNAP;

  // 当前异步操作使用的快照名，跨回调保留。
  std::string m_snap_name;
  // 由待创建的源快照信息复制出的命名空间。
  cls::rbd::SnapshotNamespace m_snap_namespace;

  // 目标各版共用的有效父规格，可从历史快照中取得。
  cls::rbd::ParentImageSpec m_dst_parent_spec;

  // 只协调取消标志的读写，版本遍历由串行回调推进。
  ceph::mutex m_lock;
  // 取消请求不会撤销已完成的目标修改。
  bool m_canceled = false;

  // 找出应解除保护的目标快照，先于删除执行。
  void send_snap_unprotect();
  // 同步本地保护状态并决定是否续扫。
  void handle_snap_unprotect(int r);

  // 只删除基线之后缺少配对的目标用户快照。
  void send_snap_remove();
  // 删除成功后从已删除编号之后继续。
  void handle_snap_remove(int r);

  // 为缺失的用户快照创建目标版本，特殊终点可映射到 HEAD。
  void send_snap_create();
  // 查出目标分配的编号并写入私有配对表。
  void handle_snap_create(int r);

  // 逐项对齐源端要求保留的保护状态。
  void send_snap_protect();
  // 保护成功后检查取消并继续扫描。
  void handle_snap_protect(int r);

  // 终点涉及 HEAD 时设置最终容量和父关系。
  void send_set_head();
  // HEAD 属性就绪后检查对象映射大小。
  void handle_set_head(int r);

  // 目标已载入的对象映射条目数不符时异步调整。
  void send_resize_object_map();
  // 以映射调整结果结束快照阶段。
  void handle_resize_object_map(int r);

  // 返回真表示已交付取消结果，调用处必须立即返回。
  bool handle_cancellation();

  // 将入口校验错误排队，保留原始错误码。
  void error(int r);

  // 在单个镜像内核对所有有效父规格并输出共同值。
  int validate_parent(ImageCtxT *image_ctx, cls::rbd::ParentImageSpec *spec);

  // 为尚未持所有权锁的路径申请独占锁操作计数。
  Context *start_lock_op(int* r);
  // 复用调用者已持的所有权锁，避免调整映射时重复取锁。
  Context *start_lock_op(ceph::shared_mutex &owner_locki, int* r);

  // 成功才发布配对副本，随后通知上层并归还初始引用。
  void finish(int r);
};

} // namespace deep_copy
} // namespace librbd

extern template class librbd::deep_copy::SnapshotCopyRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_DEEP_COPY_SNAPSHOT_COPY_REQUEST_H
