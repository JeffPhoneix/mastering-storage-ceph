// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIRROR_SNAPSHOT_IMAGE_META_H
#define CEPH_LIBRBD_MIRROR_SNAPSHOT_IMAGE_META_H

#include "include/rados/librados.hpp"
#include <string>

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {
namespace snapshot {

// 保存按镜像站点区分的重同步请求，生命周期由调用者管理。
template <typename ImageCtxT>
class ImageMeta {
public:
  // 分配可反复加载的元数据对象，异步操作结束时不会自行销毁。
  static ImageMeta* create(ImageCtxT* image_ctx,
                           const std::string& mirror_uuid) {
    return new ImageMeta(image_ctx, mirror_uuid);
  }

  // 绑定本地镜像和组成内部元数据键的站点标识。
  ImageMeta(ImageCtxT* image_ctx, const std::string& mirror_uuid);

  // 异步读取重同步标志，键缺失时将不存在错误交给调用者。
  void load(Context* on_finish);
  // 先写镜像头再通知观察者，通知结果也计入保存结果。
  void save(Context* on_finish);

  // 初始未请求重同步，由管理接口置位并由回放准备流程读取。
  bool resync_requested = false;

private:
  /**
   * @verbatim
   *
   * <start>
   *   |
   *   v
   * METADATA_GET
   *   |
   *   v
   * <idle>
   *   |
   *   v
   * METADATA_SET
   *   |
   *   v
   * NOTIFY_UPDATE
   *   |
   *   v
   * <finish>
   *
   * @endverbatim
   */

  // 借用目标镜像，操作期间须保持头对象上下文有效。
  ImageCtxT* m_image_ctx;
  // 本地池的镜像标识，用于区分不同站点的请求。
  std::string m_mirror_uuid;

  // 加载与通知共用应答缓冲区，重用前须等前一次操作完成。
  bufferlist m_out_bl;

  // 解析布尔字段，区分无记录和内容损坏。
  void handle_load(Context* on_finish, int r);

  // 保存成功才继续发送头更新通知。
  void handle_save(Context* on_finish, int r);

  // 直接向镜像头的观察者发送更新消息。
  void notify_update(Context* on_finish);
  // 将通知的完成状态原样返回给保存发起者。
  void handle_notify_update(Context* on_finish, int r);

};

} // namespace snapshot
} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::snapshot::ImageMeta<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_SNAPSHOT_IMAGE_META_H
