// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_GET_IMAGE_STATE_REQUEST_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_GET_IMAGE_STATE_REQUEST_H

#include "include/buffer.h"
#include "include/types.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

struct ImageState;

// 从指定镜像快照的状态对象还原镜像属性和用户快照列表。
template <typename ImageCtxT = librbd::ImageCtx>
class GetImageStateRequest {
public:
  // 调用者提供可写状态对象，只有成功回调后才能使用结果。
  static GetImageStateRequest *create(ImageCtxT *image_ctx, uint64_t snap_id,
                                      ImageState *image_state,
                                      Context *on_finish) {
    return new GetImageStateRequest(image_ctx, snap_id, image_state, on_finish);
  }

  // 保存读取目标及输出地址，不接管输出对象的所有权。
  GetImageStateRequest(ImageCtxT *image_ctx, uint64_t snap_id,
                       ImageState *image_state, Context *on_finish)
    : m_image_ctx(image_ctx), m_snap_id(snap_id), m_image_state(image_state),
      m_on_finish(on_finish) {
  }

  // 从零号对象开始，按编号串行收集状态。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * READ_OBJECT (repeat for
   *    |         every object)
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 决定使用本地还是远端的元数据池和镜像编号。
  ImageCtxT *m_image_ctx;
  // 状态所属镜像快照在该侧的编号。
  uint64_t m_snap_id;
  // 最后一次解码写入的调用者对象。
  ImageState *m_image_state;
  // 返回读取或解码结果，随后释放请求。
  Context *m_on_finish;

  // 单次整对象读取的缓冲区，每轮清空。
  bufferlist m_bl;
  // 按编号拼接的状态正文，排除零号对象中的头部。
  bufferlist m_state_bl;

  // 包含零号对象在内的对象总数，首次解码前未知。
  size_t m_object_count = 0;
  // 当前读取的对象下标，从零递增。
  size_t m_object_index = 0;

  // 根据镜像编号、快照编号和下标定位一个对象。
  void read_object();
  // 首轮解析对象总数，每轮追加正文并判断是否读完。
  void handle_read_object(int r);

  // 全部读取成功后才解码状态并通知调用者。
  void finish(int r);
};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::GetImageStateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_GET_IMAGE_STATE_REQUEST_H
