// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_DISABLE_FEATURES_REQUEST_H
#define CEPH_LIBRBD_OPERATION_DISABLE_FEATURES_REQUEST_H

#include "librbd/ImageCtx.h"
#include "librbd/operation/Request.h"
#include "cls/rbd/cls_rbd_client.h"

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 在写入暂停期间撤销特性，按依赖顺序拆除日志和对象映射。
template <typename ImageCtxT = ImageCtx>
class DisableFeaturesRequest : public Request<ImageCtxT> {
public:
  // 创建尚未发送的请求，由调用者选择是否强制停用镜像复制。
  static DisableFeaturesRequest *create(ImageCtxT &image_ctx, Context *on_finish,
                                        uint64_t journal_op_tid,
                                        uint64_t features, bool force) {
    return new DisableFeaturesRequest(image_ctx, on_finish, journal_op_tid,
                                      features, force);
  }

  // 将完成通知和日志操作编号交给基类，保留待关闭的位集合。
  DisableFeaturesRequest(ImageCtxT &image_ctx, Context *on_finish,
                         uint64_t journal_op_tid, uint64_t features, bool force);

protected:
  // 从镜像状态队列开始，进入时调用方持有 owner_lock。
  void send_op() override;
  // 各阶段自行衔接，传到完成入口的结果均为终态。
  bool should_complete(int r) override;
  // 改变写路径，须等写入受阻后再由本请求安排日志事件。
  bool can_affect_io() const override {
    return true;
  }
  // 用归并后的特性位记录操作，false 表示重放时执行关闭。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::UpdateFeaturesEvent(op_tid, m_features, false);
  }

private:
  /**
   * DisableFeatures goes through the following state machine:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * STATE_PREPARE_LOCK
   *    |
   *    v
   * STATE_BLOCK_WRITES
   *    |
   *    v
   * STATE_ACQUIRE_EXCLUSIVE_LOCK (skip if not
   *    |                          required)
   *    | (disabling journaling)
   *    \-------------------\
   *    |                    |
   *    |                    V
   *    |                 STATE_GET_MIRROR_MODE
   *    |(not                |
   *    | disabling          v
   *    | journaling)     STATE_GET_MIRROR_IMAGE
   *    |                    |
   *    |                    v
   *    |                 STATE_DISABLE_MIRROR_IMAGE (skip if not
   *    |                    |                        required)
   *    |                    v
   *    |                 STATE_CLOSE_JOURNAL
   *    |                    |
   *    |                    v
   *    |                 STATE_REMOVE_JOURNAL
   *    |                    |
   *    |/-------------------/
   *    |
   *    v
   * STATE_APPEND_OP_EVENT (skip if journaling
   *    |                   disabled)
   *    v
   * STATE_REMOVE_OBJECT_MAP (skip if not
   *    |                     disabling object map)
   *    v
   * STATE_SET_FEATURES
   *    |
   *    v
   * STATE_UPDATE_FLAGS
   *    |
   *    v
   * STATE_NOTIFY_UPDATE
   *    |
   *    v
   * STATE_RELEASE_EXCLUSIVE_LOCK (skip if not
   *    |                          required)
   *    | (unblock writes)
   *    v
   * <finish>
   *
   * @endverbatim
   *
   */

  // 输入为请求关闭的位，校验时过滤并补齐联动位。
  uint64_t m_features;
  // 允许越过按镜像启用的日志复制检查，并传给复制停用请求。
  bool m_force;

  // 本次发起过取锁，通知完成时据此决定是否交还锁。
  bool m_acquired_lock = false;
  // 记录阻写成功，收尾路径不以此字段为解阻条件。
  bool m_writes_blocked = false;
  // 当前实现未读写此标记，不能据此判断 image_lock 的持有情况。
  bool m_image_lock_acquired = false;
  // 只为本请求实际设置的对端阻塞解除一次限制。
  bool m_requests_blocked = false;

  // 从现有特性扣除关闭集合后得到的目标值。
  uint64_t m_new_features = 0;
  // 要从 HEAD 和快照清除的无效标志，零表示跳过。
  uint64_t m_disable_flags = 0;
  // 限制头对象中可改的位，关闭独占锁时包含依赖位。
  uint64_t m_features_mask = 0;

  // 从镜像上下文移交来的日志引用，关闭回调负责归还。
  decltype(ImageCtxT::journal) m_journal = nullptr;
  // 池配置缺失时沿用禁用模式。
  cls::rbd::MirrorMode m_mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
  // 两次串行查询复用此缓冲区，回调按各自格式解码。
  bufferlist m_out_bl;

  // 排队等待镜像状态允许操作锁。
  void send_prepare_lock();
  // 准备失败直接结束，成功后开始阻写。
  Context *handle_prepare_lock(int *result);

  // 阻止本地新写并等待在途写入排空。
  void send_block_writes();
  // 写入暂停后按重放状态决定是否拦截对端请求。
  Context *handle_block_writes(int *result);

  // 仅在有锁组件且本端未持锁时异步申请。
  Context *send_acquire_exclusive_lock(int *result);
  // 复查实际所有权并计算可安全关闭的特性。
  Context *handle_acquire_exclusive_lock(int *result);

  // 关闭日志时查询池的复制策略。
  void send_get_mirror_mode();
  // 将池模式交给单镜像检查阶段。
  Context *handle_get_mirror_mode(int *result);

  // 仅按镜像管理时读取当前镜像的复制记录。
  void send_get_mirror_image();
  // 区分依赖日志的复制和可保留的快照复制。
  Context *handle_get_mirror_image(int *result);

  // 请求停用复制并删除复制记录。
  void send_disable_mirror_image();
  // 复制停用失败仍允许关闭日志。
  Context *handle_disable_mirror_image(int *result);

  // 从共享上下文摘下日志后再异步关闭。
  void send_close_journal();
  // 释放摘下的引用并转入持久日志删除。
  Context *handle_close_journal(int *result);

  // 按镜像标识发起日志删除。
  void send_remove_journal();
  // 删除失败阻止继续修改头对象。
  Context *handle_remove_journal(int *result);

  // 由仍在工作的日志接管操作事件。
  void send_append_op_event();
  // 等事件安全或重放获准后再删除对象映射。
  Context *handle_append_op_event(int *result);

  // 按本次关闭集合决定是否删除各版本的映射。
  void send_remove_object_map();
  // 允许映射已经不存在。
  Context *handle_remove_object_map(int *result);

  // 按掩码写镜像头的特性字段。
  void send_set_features();
  // 检查旧服务端兼容分支和头对象写入结果。
  Context *handle_set_features(int *result);

  // 清除已关闭功能留下的无效标志。
  void send_update_flags();
  // 标志写入成功才进入通知阶段。
  Context *handle_update_flags(int *result);

  // 将头对象变更通知观察者。
  void send_notify_update();
  // 区分沿用的独占锁和本请求申请的锁。
  Context *handle_notify_update(int *result);

  // 异步交还本次申请的独占锁。
  void send_release_exclusive_lock();
  // 用释放结果进入公共清理。
  Context *handle_release_exclusive_lock(int *result);

  // 恢复请求和写入，结束状态队列中的准备动作。
  Context *handle_finish(int r);
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::DisableFeaturesRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_DISABLE_FEATURES_REQUEST_H
