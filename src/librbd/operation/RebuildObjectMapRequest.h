// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_REBUILD_OBJECT_MAP_REQUEST_H
#define CEPH_LIBRBD_OPERATION_REBUILD_OBJECT_MAP_REQUEST_H

#include "include/int_types.h"
#include "librbd/AsyncRequest.h"

namespace librbd {

class ImageCtx;
class ProgressContext;

namespace operation {

// 对齐映射长度、核验对象并保存结果，最后清除无效标志。
template <typename ImageCtxT = ImageCtx>
class RebuildObjectMapRequest : public AsyncRequest<ImageCtxT> {
public:

  // 借用镜像和进度上下文，每个请求至多尝试一次裁剪。
  RebuildObjectMapRequest(ImageCtxT &image_ctx, Context *on_finish,
                          ProgressContext &prog_ctx)
    : AsyncRequest<ImageCtxT>(image_ctx, on_finish), m_image_ctx(image_ctx),
      m_prog_ctx(prog_ctx), m_attempted_trim(false)
  {
  }

  // 从检查映射长度开始重建。
  void send() override;

protected:
  // 按回调所属阶段决定继续、恢复或结束。
  bool should_complete(int r) override;

private:
  /**
   * Rebuild object map goes through the following state machine to
   * verify per-object state:
   *
   * <start>
   *  .   |               . . . . . . . . . .
   *  .   |               .                 .
   *  .   v               v                 .
   *  . STATE_RESIZE_OBJECT_MAP . . . > STATE_TRIM_IMAGE
   *  .          |
   *  .          v
   *  . . . > STATE_VERIFY_OBJECTS
   *             |
   *             v
   *          STATE_SAVE_OBJECT_MAP
   *             |
   *             v
   *          STATE_UPDATE_HEADER
   *
   * The _RESIZE_OBJECT_MAP state will be skipped if the object map
   * is appropriately sized for the image. The _TRIM_IMAGE state will
   * only be hit if the resize failed due to an in-use object.
   */
  // 标识当前等待哪一次异步操作返回。
  enum State {
    // 等待映射长度与目标对象数对齐。
    STATE_RESIZE_OBJECT_MAP,
    // 缩短映射遇到占用项时先裁剪尾部。
    STATE_TRIM_IMAGE,
    // 从实际对象版本修正内存映射。
    STATE_VERIFY_OBJECTS,
    // 等待修正后的映射写入完成。
    STATE_SAVE_OBJECT_MAP,
    // 等待镜像头无效标志清除结果。
    STATE_UPDATE_HEADER
  };

  // 当前镜像提供所选版本、布局和对象映射实例。
  ImageCtxT &m_image_ctx;
  // 裁剪和逐对象遍历共用上层进度接收器。
  ProgressContext &m_prog_ctx;
  // 初始检查长度，若已匹配可直接切换到核验阶段。
  State m_state = STATE_RESIZE_OBJECT_MAP;
  // 首次遇到尾部占用后置位，避免重复裁剪循环。
  bool m_attempted_trim;

  // 按目标字节数调整映射容量。
  void send_resize_object_map();
  // 清理阻碍映射收缩的尾部范围。
  void send_trim_image();
  // 用重建专用差异策略扫描对象版本。
  void send_verify_objects();
  // 持久化已修正的映射。
  void send_save_object_map();
  // 为所选版本清除映射和快速差异无效位。
  void send_update_header();

  // 返回快照大小或考虑队首调整请求的 HEAD 目标字节数。
  uint64_t get_image_size() const;

};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::RebuildObjectMapRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_REBUILD_OBJECT_MAP_REQUEST_H
