// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_PROMOTE_REQUEST_H
#define CEPH_LIBRBD_JOURNAL_PROMOTE_REQUEST_H

#include "include/int_types.h"
#include "common/ceph_mutex.h"
#include "cls/journal/cls_journal_types.h"
#include "journal/Future.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace journal {

// 通过本地所有的标签和首条角色事件建立新主时期。
template <typename ImageCtxT = ImageCtx>
class PromoteRequest {
public:
  // 构造时指定是否强制切断与正常降级时期的衔接。
  static PromoteRequest* create(ImageCtxT *image_ctx, bool force,
                                Context *on_finish) {
    return new PromoteRequest(image_ctx, force, on_finish);
  }

  // 保存调用方镜像和选择前驱所需的强制标志。
  PromoteRequest(ImageCtxT *image_ctx, bool force, Context *on_finish);

  // 启动一次提升流程，结束时自行释放。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * OPEN * * * * * * * * * *
   *    |                   *
   *    v                   *
   * ALLOCATE_TAG * * * * * *
   *    |                   *
   *    v                   *
   * APPEND_EVENT * * *     *
   *    |             *     *
   *    v             *     *
   * COMMIT_EVENT     *     *
   *    |             *     *
   *    v             *     *
   * STOP_APPEND <* * *     *
   *    |                   *
   *    v                   *
   * SHUT_DOWN <* * * * * * *
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 提供标签分配和位置提交的日志接口。
  typedef typename TypeTraits<ImageCtxT>::Journaler Journaler;
  // 保存提升条目的追加结果及提交身份。
  typedef typename TypeTraits<ImageCtxT>::Future Future;

  // 借用目标镜像及其回调队列。
  ImageCtxT *m_image_ctx;
  // 为真时即使已有无主标签也走强制提升分支。
  bool m_force;
  // 最终向外层报告提升结果。
  Context *m_on_finish;

  // 为角色变更单独打开的日志实例。
  Journaler *m_journaler = nullptr;
  // 零表示尚无阶段错误，关闭时优先返回已存错误。
  int m_ret_val = 0;

  // 只保护打开流程的输出，不替代镜像独占锁。
  ceph::mutex m_lock;
  // 用于在原镜像标签类别下继续分配。
  ImageClientMeta m_client_meta;
  // 先标识前驱时期，分配成功后改指本地新时期。
  uint64_t m_tag_tid = 0;
  // 原时期所有者决定是否有正常降级边界可接。
  TagData m_tag_data;

  // 接收新分配的本地标签。
  cls::journal::Tag m_tag;
  // 把安全写入与位置提交关联到同一条事件。
  Future m_future;

  // 读取镜像最新日志时期。
  void send_open();
  // 打开成功才选择新时期的前驱。
  void handle_open(int r);

  // 依据强制标志和原所有者构造本地标签。
  void allocate_tag();
  // 安装新编号后开始追加。
  void handle_allocate_tag(int r);

  // 写入提升标记并要求刷出。
  void append_event();
  // 写入成功才进入提交阶段。
  void handle_append_event(int r);

  // 推进并刷新镜像客户端位置。
  void commit_event();
  // 记录刷新错误后停止追加。
  void handle_commit_event(int r);

  // 异步退出本次追加会话。
  void stop_append();
  // 合并停止错误再关闭日志。
  void handle_stop_append(int r);

  // 停止临时日志实例。
  void shut_down();
  // 删除实例并传递关闭结果。
  void handle_shut_down(int r);

  // 返回最早失败并释放请求。
  void finish(int r);

};

} // namespace journal
} // namespace librbd

extern template class librbd::journal::PromoteRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_JOURNAL_PROMOTE_REQUEST_H
