// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_DELETE_TRASH_MOVE_REQUEST_H
#define CEPH_RBD_MIRROR_IMAGE_DELETE_TRASH_MOVE_REQUEST_H

#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/mirror/Types.h"
#include <string>

struct Context;
namespace librbd {
struct ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {
namespace image_deleter {

// 把本地镜像移入镜像专用的延迟删除流程，实际清理由删除器另行调度。
template <typename ImageCtxT = librbd::ImageCtx>
class TrashMoveRequest {
public:
  // 按全局标识创建一次性请求，重同步标志影响孤立镜像的准入。
  static TrashMoveRequest* create(librados::IoCtx& io_ctx,
                                  const std::string& global_image_id,
                                  bool resync,
                                  librbd::asio::ContextWQ* op_work_queue,
                                  Context* on_finish) {
    return new TrashMoveRequest(io_ctx, global_image_id, resync, op_work_queue,
                                on_finish);
  }

  // 保存调用方提供的池、工作队列和完成回调，构造时不发起操作。
  TrashMoveRequest(librados::IoCtx& io_ctx, const std::string& global_image_id,
                   bool resync, librbd::asio::ContextWQ* op_work_queue,
                   Context* on_finish)
    : m_io_ctx(io_ctx), m_global_image_id(global_image_id), m_resync(resync),
      m_op_work_queue(op_work_queue), m_on_finish(on_finish) {
  }

  // 异步查询本地映射，结束时回调并释放请求。
  void send();

private:
  /*
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_MIRROR_IMAGE_ID
   *    |
   *    v
   * GET_MIRROR_INFO
   *    |
   *    v
   * DISABLE_MIRROR_IMAGE
   *    |
   *    v
   * OPEN_IMAGE
   *    |
   *    v (skip if not needed)
   * RESET_JOURNAL
   *    |
   *    v (skip if not needed)
   * ACQUIRE_LOCK
   *    |
   *    v
   * TRASH_MOVE
   *    |
   *    v
   * REMOVE_MIRROR_IMAGE
   *    |
   *    v
   * CLOSE_IMAGE
   *    |
   *    v
   * NOTIFY_TRASH_ADD
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 借用本地池上下文，映射查询和移入操作沿用同一命名空间。
  librados::IoCtx &m_io_ctx;
  // 跨站点的镜像标识，用于反查本地标识和通知镜像状态变化。
  std::string m_global_image_id;
  // 为真时允许处理孤立镜像，仍禁止移走本地主镜像。
  bool m_resync;
  // 借给镜像信息查询的工作队列，日志重置另取日志队列。
  librbd::asio::ContextWQ *m_op_work_queue;
  // 报告移入流程的结果，不等待延迟删除完成。
  Context *m_on_finish;

  // 接收全局标识反查结果，存活到异步解码。
  ceph::bufferlist m_out_bl;
  // 映射得到的本地标识，后续打开和回收站操作均按此定位。
  std::string m_image_id;
  // 保留查得的镜像模式和全局标识，只修改禁用状态再写回。
  cls::rbd::MirrorImage m_mirror_image;
  // 主从角色决定是否允许开始禁用镜像复制。
  librbd::mirror::PromotionState m_promotion_state;
  // 接收查询返回的主站标识，本请求直接按角色分支。
  std::string m_primary_mirror_uuid;
  // 保存来源、原名和两个时间点，移入与通知复用同一份描述。
  cls::rbd::TrashImageSpec m_trash_image_spec;
  // 打开成功后用于读取配置和申请锁，关闭后置空。
  ImageCtxT *m_image_ctx = nullptr;;
  // 保存需要跨关闭或通知阶段传递的错误，零表示尚未记录失败。
  int m_ret_val = 0;
  // 仅在移入请求成功后置位，独立决定是否发送新增通知。
  bool m_moved_to_trash = false;

  // 从镜像目录按全局标识查本地标识。
  void get_mirror_image_id();
  // 反查失败时停止，不能凭名称猜测本地目标。
  void handle_get_mirror_image_id(int r);

  // 查询复制模式和当前主从角色。
  void get_mirror_info();
  // 排除本地主镜像及非重同步场景下的孤立镜像。
  void handle_get_mirror_info(int r);

  // 向镜像目录写入正在禁用状态。
  void disable_mirror_image();
  // 确认状态更新成功后才能打开目标。
  void handle_disable_mirror_image(int r);

  // 用清理专用日志策略打开当前版本。
  void open_image();
  // 镜像缺失时只清理残留的镜像复制记录。
  void handle_open_image(int r);

  // 日志模式重建日志，快照模式跳过此步。
  void reset_journal();
  // 允许日志不存在，其他重置错误终止移入。
  void handle_reset_journal(int r);

  // 检查模式对独占锁的要求，并在可用时申请所有权。
  void acquire_lock();
  // 取得独占锁后才提交需要该锁的移入请求。
  void handle_acquire_lock(int r);

  // 按镜像配置计算延迟截止时间并提交移入。
  void trash_move();
  // 移入成功才标记需要发送回收站通知。
  void handle_trash_move(int r);

  // 移除复制关系，既可用于移入后也可用于镜像已消失时。
  void remove_mirror_image();
  // 保存复制记录清理错误并进入关闭阶段。
  void handle_remove_mirror_image(int r);

  // 仅对成功打开的上下文发起异步关闭。
  void close_image();
  // 依据移入结果决定是否广播新增条目。
  void handle_close_image(int r);

  // 把本地标识和回收站描述交给监听者。
  void notify_trash_add();
  // 通知失败只记日志，沿用先前的业务结果。
  void handle_notify_trash_add(int r);

  // 汇总结果并在回调之后释放请求。
  void finish(int r);

};

} // namespace image_deleter
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_deleter::TrashMoveRequest<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_DELETE_TRASH_WATCHER_H
