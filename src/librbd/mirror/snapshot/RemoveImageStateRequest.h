// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_REMOVE_IMAGE_STATE_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_REMOVE_IMAGE_STATE_REQUEST_H

#include "include/buffer.h"
#include "include/types.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 删除镜像快照关联的状态对象，快照编号由外层另行释放。
template <typename ImageCtxT = librbd::ImageCtx>
class RemoveImageStateRequest {
public:
  // 由快照删除流程传入所属镜像和待清理编号。
  static RemoveImageStateRequest *create(ImageCtxT *image_ctx, uint64_t snap_id,
                                         Context *on_finish) {
      return new RemoveImageStateRequest(image_ctx, snap_id, on_finish);
  }

  // 保留对象定位信息和外层完成通知。
  RemoveImageStateRequest(ImageCtxT *image_ctx, uint64_t snap_id,
                          Context *on_finish)
    : m_image_ctx(image_ctx), m_snap_id(snap_id), m_on_finish(on_finish) {
  }

  // 先获取分片总数，再从最高下标向零删除。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_OBJECT_COUNT
   *    |
   *    v
   * REMOVE_OBJECT (repeat for
   *    |           every object)
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 通过镜像元数据池访问状态对象。
  ImageCtxT *m_image_ctx;
  // 与镜像编号一起确定本次删除的对象集合。
  uint64_t m_snap_id;
  // 将清理结果交回快照删除流程。
  Context *m_on_finish;

  // 仅用于从零号对象读取状态头。
  bufferlist m_bl;

  // 递减前是剩余对象数，递减后也是本轮删除的下标。
  size_t m_object_count = 0;

  // 读取带有对象总数的零号对象。
  void get_object_count();
  // 解释状态头，无法解码时仍尝试清理已知对象。
  void handle_get_object_count(int r);

  // 每次只删除一个分片，头部留到最后。
  void remove_object();
  // 已缺失的分片视为删完，其他错误中断遍历。
  void handle_remove_object(int r);

  // 交付结果并释放请求，不回建已删对象。
  void finish(int r);
};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::RemoveImageStateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_REMOVE_IMAGE_STATE_REQUEST_H
