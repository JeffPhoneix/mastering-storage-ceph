// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_TRASH_REMOVE_REQUEST_H
#define CEPH_LIBRBD_TRASH_REMOVE_REQUEST_H

#include "include/common_fwd.h"
#include "include/utime.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include <string>

class Context;

namespace librbd {

struct ImageCtx;
class ProgressContext;
namespace asio { struct ContextWQ; }

namespace trash {

// 协调回收站状态与镜像删除，延迟期是否允许删除由调用方判断。
template <typename ImageCtxT = librbd::ImageCtx>
class RemoveRequest {
public:
  // 仅有 ID 时由下层打开镜像，调用方提供工作队列、进度接收者和完成回调。
  static RemoveRequest* create(librados::IoCtx &io_ctx,
                               const std::string &image_id,
                               asio::ContextWQ *op_work_queue, bool force,
                               ProgressContext &prog_ctx, Context *on_finish) {
    return new RemoveRequest(io_ctx, image_id, op_work_queue, force, prog_ctx,
                             on_finish);
  }

  // 接管已打开镜像的关闭责任，供解除克隆关系后清理父镜像的路径复用。
  static RemoveRequest* create(librados::IoCtx &io_ctx, ImageCtxT *image_ctx,
                               asio::ContextWQ *op_work_queue, bool force,
                               ProgressContext &prog_ctx, Context *on_finish) {
    return new RemoveRequest(io_ctx, image_ctx, op_work_queue, force, prog_ctx,
                             on_finish);
  }


  // 复制回收站键，保留空镜像指针，状态更新失败时无需关闭镜像。
  RemoveRequest(librados::IoCtx &io_ctx, const std::string &image_id,
                asio::ContextWQ *op_work_queue, bool force,
                ProgressContext &prog_ctx, Context *on_finish)
    : m_io_ctx(io_ctx), m_image_id(image_id), m_op_work_queue(op_work_queue),
      m_force(force), m_prog_ctx(prog_ctx), m_on_finish(on_finish),
      m_cct(reinterpret_cast<CephContext *>(io_ctx.cct())) {
  }

  // 从非空上下文复制 ID，镜像关闭后仍可用它更新或删除条目。
  RemoveRequest(librados::IoCtx &io_ctx, ImageCtxT *image_ctx,
                asio::ContextWQ *op_work_queue, bool force,
                ProgressContext &prog_ctx, Context *on_finish)
    : m_io_ctx(io_ctx), m_image_ctx(image_ctx), m_image_id(m_image_ctx->id),
      m_op_work_queue(op_work_queue), m_force(force), m_prog_ctx(prog_ctx),
      m_on_finish(on_finish),
      m_cct(reinterpret_cast<CephContext *>(io_ctx.cct())) {
  }

  // 启动一次删除，完成通知后请求自行销毁。
  void send();

private:
  /*
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * SET_STATE (removing) * * * * * * *> CLOSE_IMAGE
   *    |                                    |
   *    v                                    |
   * REMOVE_IMAGE * * *> SET_STATE (normal)  |
   *    |                   |                |
   *    v                   |                |
   * REMOVE_TRASH_ENTRY     |                |
   *    |                   |                |
   *    v                   |                |
   * <finish> <-------------/<---------------/
   *
   * @endverbatim
   */

  // 借用目标镜像所在的元数据池和命名空间，供两层请求共同使用。
  librados::IoCtx &m_io_ctx;
  // 可选的已打开镜像，交给镜像层后本层不再解引用。
  ImageCtxT *m_image_ctx = nullptr;
  // 原名可能已被复用，按稳定的镜像 ID 操作回收站条目。
  std::string m_image_id;
  // 透传调用方的工作队列，供镜像层调度异步工作。
  asio::ContextWQ *m_op_work_queue;
  // 为真时下层可在抢锁失败后尝试关闭独占锁再继续，仍需检查快照。
  bool m_force;
  // 借用进度接收者，镜像层裁剪数据时向其报告进度。
  ProgressContext &m_prog_ctx;
  // 只在删除及相应收尾结束后通知调用方一次。
  Context *m_on_finish;

  // 从池上下文取得的日志环境，不由请求释放。
  CephContext *m_cct;

  // 首次目标为删除中，镜像删除失败时改为正常以尝试恢复条目状态。
  cls::rbd::TrashImageState m_trash_set_state =
      cls::rbd::TRASH_IMAGE_STATE_REMOVING;
  // 首次期望正常，恢复时期望删除中，防止覆盖并发恢复镜像的状态。
  cls::rbd::TrashImageState m_trash_expect_state =
      cls::rbd::TRASH_IMAGE_STATE_NORMAL;
  // 零表示尚无主错误，负值跨关闭或状态恢复回调保留。
  int m_ret_val = 0;

  // 复用同一条件写入接口标记删除或撤回标记。
  void set_state();
  // 根据写入方向决定进入删除、关闭已有镜像或结束恢复。
  void handle_set_state(int r);

  // 仅在标记删除失败且尚未移交镜像时负责关闭。
  void close_image();
  // 关闭错误只记日志，向上保留标记失败的原因。
  void handle_close_image(int r);

  // 告知镜像层此次删除来自回收站，原名相关的清理已在移入阶段执行。
  void remove_image();
  // 镜像删除失败则尝试恢复状态，成功才清除条目。
  void handle_remove_image(int r);

  // 按 ID 单独提交回收站键删除。
  void remove_trash_entry();
  // 条目清理失败也按镜像删除成功通知上层。
  void handle_remove_trash_entry(int r);

  // 交付最终结果并回收本请求。
  void finish(int r);
};

} // namespace trash
} // namespace librbd

extern template class librbd::trash::RemoveRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_TRASH_REMOVE_REQUEST_H
