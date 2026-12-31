// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_DELETER_TRASH_REMOVE_REQUEST_H
#define CEPH_RBD_MIRROR_IMAGE_DELETER_TRASH_REMOVE_REQUEST_H

#include "include/rados/librados.hpp"
#include "include/buffer.h"
#include "cls/rbd/cls_rbd_types.h"
#include "librbd/internal.h"
#include "tools/rbd_mirror/image_deleter/Types.h"
#include <string>
#include <vector>

class Context;
class ContextWQ;
namespace librbd {
struct ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {
namespace image_deleter {

// 执行一次到期删除尝试，调用方负责定时调度及失败重试。
template <typename ImageCtxT = librbd::ImageCtx>
class TrashRemoveRequest {
public:
  // 创建自释放请求，错误分类写回调用方持有的删除任务。
  static TrashRemoveRequest* create(librados::IoCtx &io_ctx,
                                    const std::string &image_id,
                                    ErrorResult *error_result,
                                    librbd::asio::ContextWQ *op_work_queue,
                                    Context *on_finish) {
    return new TrashRemoveRequest(io_ctx, image_id, error_result, op_work_queue,
                                  on_finish);
  }

  // 保存本地标识并借用池、分类输出、工作队列和完成回调。
  TrashRemoveRequest(librados::IoCtx &io_ctx, const std::string &image_id,
                     ErrorResult *error_result,
                     librbd::asio::ContextWQ *op_work_queue,
                     Context *on_finish)
    : m_io_ctx(io_ctx), m_image_id(image_id), m_error_result(error_result),
      m_op_work_queue(op_work_queue), m_on_finish(on_finish) {
  }

  // 发起异步复查，回调成功也可能表示条目已经无需处理。
  void send();

private:
  /*
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * GET_TRASH_IMAGE_SPEC
   *    |
   *    v
   * SET_TRASH_STATE
   *    |
   *    v
   * GET_SNAP_CONTEXT
   *    |
   *    v
   * PURGE_SNAPSHOTS
   *    |
   *    v
   * TRASH_REMOVE
   *    |
   *    v
   * NOTIFY_TRASH_REMOVE
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 引用删除器所在的本地池上下文，用于读取回收站和镜像头。
  librados::IoCtx &m_io_ctx;
  // 已到期任务的本地镜像标识，贯穿复查和实际移除。
  std::string m_image_id;
  // 指向外层任务的错误分类，须保持有效直到最终回调。
  ErrorResult *m_error_result;
  // 传给底层镜像删除请求的异步工作队列。
  librbd::asio::ContextWQ *m_op_work_queue;
  // 向删除器报告本轮结果，由它释放并发名额并决定重试。
  Context *m_on_finish;

  // 先后接收条目描述和快照上下文，每次读取前清空。
  ceph::bufferlist m_out_bl;
  // 执行时重新取出的条目，用于核对来源和状态。
  cls::rbd::TrashImageSpec m_trash_image_spec;
  // 根据快照上下文序号决定是否进入清理请求，初始为否。
  bool m_has_snapshots = false;
  // 满足底层删除进度接口，本流程不记录复制进度。
  librbd::NoOpProgressContext m_progress_ctx;

  // 读取当前条目，防止按过期通知直接删除。
  void get_trash_image_spec();
  // 过滤非镜像来源并检查能否进入删除状态。
  void handle_get_trash_image_spec(int r);

  // 以正常状态为前提标记正在删除，允许续做已开始的删除。
  void set_trash_state();
  // 识别条目消失和旧对象类不支持状态更新两种情况。
  void handle_set_trash_state(int r);

  // 读取本地镜像头的快照上下文。
  void get_snap_context();
  // 按解码结果判断是否需要打开镜像清快照。
  void handle_get_snap_context(int r);

  // 必要时把逐项清理交给快照请求。
  void purge_snapshots();
  // 将快照忙转换为外层的短间隔重试提示。
  void handle_purge_snapshots(int r);

  // 提交底层回收站移除请求并等待结果。
  void remove_image();
  // 区分仍有关联快照、普通错误和已移除。
  void handle_remove_image(int r);

  // 向回收站观察者广播条目移除事件。
  void notify_trash_removed();
  // 通知失败不重新执行已经完成的删除。
  void handle_notify_trash_removed(int r);

  // 回传本轮结果后销毁请求对象。
  void finish(int r);

};

} // namespace image_deleter
} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::image_deleter::TrashRemoveRequest<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_IMAGE_DELETER_TRASH_REMOVE_REQUEST_H
