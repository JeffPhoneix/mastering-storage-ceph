// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_ENABLE_FEATURES_REQUEST_H
#define CEPH_LIBRBD_OPERATION_ENABLE_FEATURES_REQUEST_H

#include "librbd/operation/Request.h"

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 协调特性依赖、日志创建和各版本映射初始化。
template <typename ImageCtxT = ImageCtx>
class EnableFeaturesRequest : public Request<ImageCtxT> {
public:
  // 分配待发送请求，调用方提供完成回调和日志操作编号。
  static EnableFeaturesRequest *create(ImageCtxT &image_ctx, Context *on_finish,
                                       uint64_t journal_op_tid,
                                       uint64_t features) {
    return new EnableFeaturesRequest(image_ctx, on_finish, journal_op_tid,
                                     features);
  }

  // 保存请求位，实际增量在阻写后按当前特性确定。
  EnableFeaturesRequest(ImageCtxT &image_ctx, Context *on_finish,
                        uint64_t journal_op_tid, uint64_t features);

protected:
  // 从镜像状态队列开始串行化本次变更。
  void send_op() override;
  // 收到终态结果后不再调度新阶段。
  bool should_complete(int r) override;
  // 写路径会改变，由本请求选择记录事件的时机。
  bool can_affect_io() const override {
    return true;
  }
  // 记录归并后的特性位，真值表示重放时开启。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::UpdateFeaturesEvent(op_tid, m_features, true);
  }

private:
  /**
   * EnableFeatures goes through the following state machine:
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
   * STATE_GET_MIRROR_MODE
   *    |
   *    v
   * STATE_CREATE_JOURNAL (skip if not
   *    |                  required)
   *    v
   * STATE_APPEND_OP_EVENT (skip if journaling
   *    |                   disabled)
   *    v
   * STATE_UPDATE_FLAGS
   *    |
   *    v
   * STATE_SET_FEATURES
   *    |
   *    v
   * STATE_CREATE_OBJECT_MAP (skip if not
   *    |                     required)
   *    v
   * STATE_ENABLE_MIRROR_IMAGE
   *    |
   *    V
   * STATE_NOTIFY_UPDATE
   *    |
   *    | (unblock writes)
   *    v
   * <finish>
   * @endverbatim
   *
   */

  // 调用方请求的位，稍后过滤已开启项并补齐映射依赖。
  uint64_t m_features;

  // 池级复制策略要求在特性生效后启用日志复制。
  bool m_enable_mirroring = false;
  // 标记本次是否需要恢复对端管理请求。
  bool m_requests_blocked = false;
  // 阻写回调成功后置位，控制收尾是否恢复写入。
  bool m_writes_blocked = false;

  // 旧特性与本次增量的并集，用于检查最终依赖。
  uint64_t m_new_features = 0;
  // 新建映射尚未核实数据，先为各版本设置这些无效位。
  uint64_t m_enable_flags = 0;
  // 头对象更新范围，包括必须同步保持的依赖位。
  uint64_t m_features_mask = 0;

  // 保存池复制模式的异步读取结果。
  bufferlist m_out_bl;

  // 请求镜像状态队列留出变更窗口。
  void send_prepare_lock();
  // 准备成功后才能登记阻写。
  Context *handle_prepare_lock(int *result);

  // 等待在途写完成并刷新。
  void send_block_writes();
  // 记录阻写结果，成功后检查复制策略。
  Context *handle_block_writes(int *result);

  // 按日志特性决定是否读取池模式。
  void send_get_mirror_mode();
  // 校验依赖并分流到日志创建或事件阶段。
  Context *handle_get_mirror_mode(int *result);

  // 按镜像配置初始化日志。
  void send_create_journal();
  // 日志创建成功后继续协调操作事件。
  Context *handle_create_journal(int *result);

  // 尝试向当前日志追加事件或等待重放。
  void send_append_op_event();
  // 事件就绪后才允许设置无效位。
  Context *handle_append_op_event(int *result);

  // 在公布特性前将相关版本标记为无效。
  void send_update_flags();
  // 检查标志写入是否允许继续。
  Context *handle_update_flags(int *result);

  // 以目标值和依赖掩码修改镜像头。
  void send_set_features();
  // 头对象写成功后才开始创建映射。
  Context *handle_set_features(int *result);

  // 仅为新开启的对象映射初始化存储。
  void send_create_object_map();
  // 等待各版本映射的创建结果。
  Context *handle_create_object_map(int *result);

  // 按池策略选择是否开启日志复制。
  void send_enable_mirror_image();
  // 复制失败也继续通知特性更新。
  Context *handle_enable_mirror_image(int *result);

  // 通知观察者镜像头发生变化。
  void send_notify_update();
  // 将通知结果交给公共清理路径。
  Context *handle_notify_update(int *result);

  // 按登记状态恢复调度并结束准备动作。
  Context *handle_finish(int r);
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::EnableFeaturesRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_ENABLE_FEATURES_REQUEST_H
