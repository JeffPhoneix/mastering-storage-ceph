// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// DemoteRequest 借用已打开的映像，调用者创建后通过 send 发起一次降级。
// get_info 将登记、角色和主站标识写入请求成员，只有已启用的本地主映像才能继续。
// acquire_lock 在所有权读锁下访问独占锁组件，取锁完成后还要复查持有者。
// m_blocked_requests 记录是否阻塞过对端请求，供 finish 在成功或失败时配对解除。
// demote 按模式选择后端，release_lock 在降级失败时也会执行。
// m_ret_val 初始为零，保存的降级错误优先于释放错误，最终由 m_on_finish 接收结果。
#ifndef CEPH_LIBRBD_MIRROR_DEMOTE_REQUEST_H
#define CEPH_LIBRBD_MIRROR_DEMOTE_REQUEST_H

#include "cls/rbd/cls_rbd_types.h"
#include "librbd/mirror/Types.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace mirror {

template <typename ImageCtxT = librbd::ImageCtx>
class DemoteRequest {
public:
  static DemoteRequest *create(ImageCtxT &image_ctx, Context *on_finish) {
    return new DemoteRequest(image_ctx, on_finish);
  }

  DemoteRequest(ImageCtxT &image_ctx, Context *on_finish)
    : m_image_ctx(image_ctx), m_on_finish(on_finish) {
  }

  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_INFO
   *    |
   *    v
   * ACQUIRE_LOCK * * * *
   *    |               *
   *    v               *
   * DEMOTE             *
   *    |               *
   *    v               *
   * RELEASE_LOCK       *
   *    |               *
   *    v               *
   * <finish> < * * * * *
   *
   * @endverbatim
   */

  ImageCtxT &m_image_ctx;
  Context *m_on_finish;

  int m_ret_val = 0;
  bool m_blocked_requests = false;

  cls::rbd::MirrorImage m_mirror_image;
  PromotionState m_promotion_state = PROMOTION_STATE_PRIMARY;
  std::string m_primary_mirror_uuid;

  void get_info();
  void handle_get_info(int r);

  void acquire_lock();
  void handle_acquire_lock(int r);

  void demote();
  void handle_demote(int r);

  void release_lock();
  void handle_release_lock(int r);

  void finish(int r);

};

} // namespace mirror
} // namespace librbd

extern template class librbd::mirror::DemoteRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIRROR_DEMOTE_REQUEST_H
