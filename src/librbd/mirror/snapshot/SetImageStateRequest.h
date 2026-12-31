// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_SET_IMAGE_STATE_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_SET_IMAGE_STATE_REQUEST_H

#include "librbd/mirror/snapshot/Types.h"

#include <map>
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 为主镜像快照采集可复制的属性，写完状态对象后再标记完成。
template <typename ImageCtxT = librbd::ImageCtx>
class SetImageStateRequest {
public:
  // 由底层快照创建流程传入已经分配的镜像快照编号。
  static SetImageStateRequest *create(ImageCtxT *image_ctx, uint64_t snap_id,
                                      Context *on_finish) {
    return new SetImageStateRequest(image_ctx, snap_id, on_finish);
  }

  // 绑定源镜像、目标快照和创建流程的回调。
  SetImageStateRequest(ImageCtxT *image_ctx, uint64_t snap_id,
                       Context *on_finish)
    : m_image_ctx(image_ctx), m_snap_id(snap_id), m_on_finish(on_finish) {
  }

  // 先查目录中的镜像名，随后逐步填充状态。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_NAME
   *    |
   *    v
   * GET_SNAP_LIMIT
   *    |
   *    v
   * GET_METADATA
   *    |
   *    v
   * WRITE_IMAGE_STATE
   *    |
   *    v
   * UPDATE_PRIMARY_SNAPSHOT
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用源镜像，提供目录、头对象和内存快照表。
  ImageCtxT *m_image_ctx;
  // 同时用于状态对象命名和头对象中的完成位更新。
  uint64_t m_snap_id;
  // 最终更新成功或任一步失败时交还创建流程。
  Context *m_on_finish;

  // 汇集名称、特性、快照限制、用户快照和过滤后的元数据。
  ImageState m_image_state;

  // 目录查询与快照上限查询依次复用的接收区。
  bufferlist m_bl;
  // 当前采集流程未使用此缓冲区，编码由写请求负责。
  bufferlist m_state_bl;

  // 用镜像编号查目录，取得要复制的名称。
  void get_name();
  // 解码名称后才能继续查询快照上限。
  void handle_get_name(int r);

  // 从镜像头读取允许的快照数量。
  void get_snap_limit();
  // 保存上限并转入元数据采集。
  void handle_get_snap_limit(int r);

  // 分页获取过滤内部键后的镜像元数据。
  void get_metadata();
  // 补齐内存特性位和用户快照信息。
  void handle_get_metadata(int r);

  // 把采集结果写到该快照专属的状态对象。
  void write_image_state();
  // 写入完整成功后才可更新完成位。
  void handle_write_image_state(int r);

  // 在镜像头上标记主快照状态已就绪。
  void update_primary_snapshot();
  // 传回头对象更新结果，区分状态已写和标记已写。
  void handle_update_primary_snapshot(int r);

  // 通知创建流程后释放采集结果。
  void finish(int r);
};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::SetImageStateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_SET_IMAGE_STATE_REQUEST_H
