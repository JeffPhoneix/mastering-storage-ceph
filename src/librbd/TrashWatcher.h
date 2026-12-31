// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_TRASH_WATCHER_H
#define CEPH_LIBRBD_TRASH_WATCHER_H

#include "include/int_types.h"
#include "include/rados/librados_fwd.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Watcher.h"
#include "librbd/trash_watcher/Types.h"

namespace librbd {

namespace asio { struct ContextWQ; }
namespace watcher {
namespace util {
template <typename> struct HandlePayloadVisitor;
} // namespace util
} // namespace watcher

// 监听池内回收站目录对象，按条目加入和移出事件分派给具体消费者。
template <typename ImageCtxT = librbd::ImageCtx>
class TrashWatcher : public Watcher {
  // 允许通用访问器调用私有载荷处理函数并按返回值完成应答。
  friend struct watcher::util::HandlePayloadVisitor<TrashWatcher<ImageCtxT>>;
public:
  // 使用指定池和命名空间的回收站对象，注册由调用者发起。
  TrashWatcher(librados::IoCtx &io_ctx, asio::ContextWQ *work_queue);

  // 广播加入事件和回收站条目信息，回调报告通知结果。
  static void notify_image_added(librados::IoCtx &io_ctx,
                                 const std::string& image_id,
                                 const cls::rbd::TrashImageSpec& spec,
                                 Context *on_finish);
  // 仅广播离开回收站的镜像标识，恢复镜像也会发出此事件。
  static void notify_image_removed(librados::IoCtx &io_ctx,
                                   const std::string& image_id,
                                   Context *on_finish);

protected:
  // 派生类可根据条目来源和延迟删除时间决定是否安排清理。
  virtual void handle_image_added(const std::string &image_id,
                                  const cls::rbd::TrashImageSpec& spec) = 0;
  // 条目已移出目录，消费者按镜像标识更新自己的记录。
  virtual void handle_image_removed(const std::string &image_id) = 0;

private:
  // 解码失败也确认收到，防止发送方仅因本端无法解析而等待超时。
  void handle_notify(uint64_t notify_id, uint64_t handle,
                     uint64_t notifier_id, bufferlist &bl) override;

  // 同步交付加入事件，返回真让访问器立即应答。
  bool handle_payload(const trash_watcher::ImageAddedPayload &payload,
                      Context *on_notify_ack);
  // 把移出事件交给派生类，访问器负责完成应答。
  bool handle_payload(const trash_watcher::ImageRemovedPayload &payload,
                      Context *on_notify_ack);
  // 未知载荷不触发目录变更处理，仍允许确认收到。
  bool handle_payload(const trash_watcher::UnknownPayload &payload,
                      Context *on_notify_ack);
};

} // namespace librbd

extern template class librbd::TrashWatcher<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_TRASH_WATCHER_H
