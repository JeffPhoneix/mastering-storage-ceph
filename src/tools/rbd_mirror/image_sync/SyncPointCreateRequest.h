// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_IMAGE_SYNC_SYNC_POINT_CREATE_REQUEST_H
#define RBD_MIRROR_IMAGE_SYNC_SYNC_POINT_CREATE_REQUEST_H

#include "librbd/internal.h"
#include "Types.h"
#include <string>

class Context;
namespace journal { class Journaler; }
namespace librbd { class ImageCtx; }
namespace librbd { namespace journal { struct MirrorPeerClientMeta; } }

namespace rbd {
namespace mirror {
namespace image_sync {

// 为深复制登记一个同步点，并在远端创建对应的用户快照。
template <typename ImageCtxT = librbd::ImageCtx>
class SyncPointCreateRequest {
public:
  // 返回尚未发送的请求，调用者发送后由请求自行释放。
  static SyncPointCreateRequest* create(
      ImageCtxT *remote_image_ctx,
      const std::string &local_mirror_uuid,
      SyncPointHandler* sync_point_handler,
      Context *on_finish) {
    return new SyncPointCreateRequest(remote_image_ctx, local_mirror_uuid,
                                      sync_point_handler, on_finish);
  }

  // 构造时复制已有进度并预留一个新同步点，原列表至多含一个点。
  SyncPointCreateRequest(
      ImageCtxT *remote_image_ctx,
      const std::string &local_mirror_uuid,
      SyncPointHandler* sync_point_handler,
      Context *on_finish);

  // 从登记快照名开始，最后一次刷新成功才向调用方报告成功。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * UPDATE_SYNC_POINTS < . .
   *    |                   .
   *    v                   .
   * REFRESH_IMAGE          .
   *    |                   . (repeat on EEXIST)
   *    v                   .
   * CREATE_SNAP  . . . . . .
   *    |
   *    v
   * REFRESH_IMAGE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用远端源镜像上下文，快照操作和两次刷新均作用于它。
  ImageCtxT *m_remote_image_ctx;
  // 保存本地镜像端标识，名称冲突后仍沿用同一前缀。
  std::string m_local_mirror_uuid;
  // 借用引导流程创建的处理器，提交时保留已有快照映射。
  SyncPointHandler* m_sync_point_handler;
  // 向 ImageSync 返回创建结果的一次性回调。
  Context *m_on_finish;

  // 队尾是本次待创建的同步点，冲突重试只替换其终点名称。
  SyncPoints m_sync_points_copy;
  // 满足快照创建接口的进度参数要求，不上报对象复制进度。
  librbd::NoOpProgressContext m_prog_ctx;

  // 为队尾取新名字并提交完整同步点列表。
  void send_update_sync_points();
  // 登记失败时终止，成功后才刷新远端视图。
  void handle_update_sync_points(int r);

  // 在尝试创建前刷新远端镜像的快照信息。
  void send_refresh_image();
  // 根据首次刷新结果决定能否发起快照操作。
  void handle_refresh_image(int r);

  // 按已登记的名字请求创建远端用户快照。
  void send_create_snap();
  // 仅在重名时重新登记，创建成功后还需刷新。
  void handle_create_snap(int r);

  // 让后续复制能在远端镜像上下文中查询新快照。
  void send_final_refresh_image();
  // 将末次刷新结果作为创建流程的最终结果。
  void handle_final_refresh_image(int r);

  // 通知调用方后销毁请求，后续不能再访问它。
  void finish(int r);
};

} // namespace image_sync
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_sync::SyncPointCreateRequest<librbd::ImageCtx>;

#endif // RBD_MIRROR_IMAGE_SYNC_SYNC_POINT_CREATE_REQUEST_H
