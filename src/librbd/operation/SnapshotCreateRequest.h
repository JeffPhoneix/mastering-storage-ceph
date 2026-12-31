// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATION_SNAPSHOT_CREATE_REQUEST_H
#define CEPH_LIBRBD_OPERATION_SNAPSHOT_CREATE_REQUEST_H

#include "cls/rbd/cls_rbd_types.h"
#include "librbd/Types.h"
#include "librbd/operation/Request.h"
#include <string>

class Context;

namespace librbd {

class ImageCtx;
class ProgressContext;

namespace operation {

// 在写入暂停期间创建快照，并在恢复写入前切换数据写上下文。
template <typename ImageCtxT = ImageCtx>
class SnapshotCreateRequest : public Request<ImageCtxT> {
public:
  /**
   * Snap Create goes through the following state machine:
   *
   * @verbatim
   *
   *            <start>
   *               |
   *               v
   *           STATE_NOTIFY_QUIESCE  * * * * * * * * * * * * *
   *               |                                         *
   *               v                                         *
   *           STATE_SUSPEND_REQUESTS                        *
   *               |                                         *
   *               v                                         *
   *           STATE_SUSPEND_AIO * * * * * * * * * * * * * * *
   *               |                                         *
   *               v                                         *
   *           STATE_APPEND_OP_EVENT (skip if journal        *
   *               |                  disabled)              *
   *   (retry)     v                                         *
   *   . . . > STATE_ALLOCATE_SNAP_ID                        *
   *   .           |                                         *
   *   .           v                                         *
   *   . . . . STATE_CREATE_SNAP * * * * * * * * * * *       *
   *               |                                 *       *
   *               v                                 *       *
   *           STATE_CREATE_OBJECT_MAP (skip if      *       *
   *               |                    disabled)    *       *
   *               v                                 *       *
   *           STATE_CREATE_IMAGE_STATE (skip if     *       *
   *               |                     not mirror  *       *
   *               |                     snapshot)   *       *
   *               |                                 v       *
   *               |              STATE_RELEASE_SNAP_ID      *
   *               |                     |                   *
   *               |                     v                   *
   *               \------------> STATE_NOTIFY_UNQUIESCE < * *
   *                                     |
   *                                     v
   *                                  <finish>
   * @endverbatim
   *
   * The _CREATE_STATE state may repeat back to the _ALLOCATE_SNAP_ID state
   * if a stale snapshot context is allocated. If the create operation needs
   * to abort, the error path is followed to record the result in the journal
   * (if enabled) and bubble the originating error code back to the client.
   */
  // 复制快照身份和创建选项，借用进度对象报告静默通知进度。
  SnapshotCreateRequest(ImageCtxT &image_ctx, Context *on_finish,
                        const cls::rbd::SnapshotNamespace &snap_namespace,
                        const std::string &snap_name, uint64_t journal_op_tid,
                        uint64_t flags, ProgressContext &prog_ctx);

protected:
  // 检查数据池后按选项发起静默通知。
  void send_op() override;
  // 通用异步完成只用于终止请求，各阶段由各自回调推进。
  bool should_complete(int r) override {
    return true;
  }
  // 创建会切换后续写入的快照序列，阻写成功后再处理日志。
  bool can_affect_io() const override {
    return true;
  }
  // 以命名空间和名称标识待创建快照，此时尚未分配编号。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::SnapCreateEvent(op_tid, m_snap_namespace, m_snap_name);
  }

private:
  // 区分用户、镜像同步等不同用途的同名快照。
  cls::rbd::SnapshotNamespace m_snap_namespace;
  // 保存跨异步阶段使用的快照名称。
  std::string m_snap_name;
  // 置位时即使存在对象映射也跳过快照映射创建。
  bool m_skip_object_map;
  // 置位时同时跳过静默与解除静默通知，本地仍需阻写。
  bool m_skip_notify_quiesce;
  // 允许静默通知失败后继续创建，不影响后续阻写错误。
  bool m_ignore_notify_quiesce_error;
  // 由上层持有，传给观察者通知路径。
  ProgressContext &m_prog_ctx;

  // 静默通知填入的请求号，用于匹配解除通知。
  uint64_t m_request_id = 0;
  // 首个保存的负错误码，零表示尚无已记录失败。
  int m_ret_val = 0;
  // 仅阻写回调成功后置位，决定收尾时是否放行写入。
  bool m_writes_blocked = false;

  // 数据池分配的自管理快照号，初值表示尚未分配。
  uint64_t m_snap_id = CEPH_NOSNAP;
  // 提交头部操作时保存的镜像字节数。
  uint64_t m_size;
  // 与容量同时采集的父镜像标识和重叠区。
  ParentImageInfo m_parent_info;

  // 按选项通知观察者暂停应用活动。
  void send_notify_quiesce();
  // 判断是否允许带着静默通知错误继续。
  Context *handle_notify_quiesce(int *result);

  // 当前直接转入本地阻写，尚未单独暂停调容请求。
  void send_suspend_requests();
  // 预留给暂停请求阶段的回调，当前发送路径未注册它。
  Context *handle_suspend_requests(int *result);

  // 阻止后续写入并等待在途写入排空。
  void send_suspend_aio();
  // 记录阻写是否成功，决定进入日志还是恢复通知。
  Context *handle_suspend_aio(int *result);

  // 在分配编号前等待日志追加或重放许可。
  void send_append_op_event();
  // 日志失败时直接进入解除静默流程。
  Context *handle_append_op_event(int *result);

  // 从数据池异步申请可用于头部记录的快照号。
  void send_allocate_snap_id();
  // 仅在取得有效编号后尝试写入元数据。
  Context *handle_allocate_snap_id(int *result);

  // 保存本地镜像信息并向头部添加快照记录。
  void send_create_snap();
  // 区分编号过期、需回收编号的失败与已建成快照。
  Context *handle_create_snap(int *result);

  // 按选项为已建快照保存对象映射。
  Context *send_create_object_map();
  // 映射失败也要让后续写入感知已创建的快照。
  Context *handle_create_object_map(int *result);

  // 仅主端镜像同步快照需额外保存镜像状态。
  Context *send_create_image_state();
  // 无论保存结果如何都先更新本地快照上下文。
  Context *handle_create_image_state(int *result);

  // 头部添加失败后回收已分配的编号。
  void send_release_snap_id();
  // 回收结束后继续恢复写入和观察者活动。
  Context *handle_release_snap_id(int *result);

  // 撤销已记录的阻写，按原选项决定是否发送解除通知。
  Context *send_notify_unquiesce();
  // 用先前保存的创建结果覆盖解除通知结果。
  Context *handle_notify_unquiesce(int *result);

  // 在镜像写锁下发布快照索引、写序列和迁移映射。
  void update_snap_context();

  // 跨越后续清理步骤保留最早的业务失败。
  void save_result(int *result) {
    // 已保存错误时不让新结果替换它。
    if (m_ret_val == 0 && *result < 0) {
      m_ret_val = *result;
    }
  }
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::SnapshotCreateRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATION_SNAPSHOT_CREATE_REQUEST_H
