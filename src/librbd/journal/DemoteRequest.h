// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_DEMOTE_REQUEST_H
#define CEPH_LIBRBD_JOURNAL_DEMOTE_REQUEST_H

#include "common/ceph_mutex.h"
#include "cls/journal/cls_journal_types.h"
#include "journal/Future.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"

struct Context;

namespace librbd {

struct ImageCtx;

namespace journal {

// 通过无主标签及其首条事件记录日志镜像让出主角色的边界。
template <typename ImageCtxT = librbd::ImageCtx>
class DemoteRequest {
public:
  // 创建一次性降级请求，外层负责镜像独占锁流程。
  static DemoteRequest *create(ImageCtxT &image_ctx, Context *on_finish) {
    return new DemoteRequest(image_ctx, on_finish);
  }

  // 绑定镜像及最终回调并初始化输出保护锁。
  DemoteRequest(ImageCtxT &image_ctx, Context *on_finish);
  // 析构前临时日志实例必须已释放。
  ~DemoteRequest();

  // 从打开日志和核对当前所有者开始。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * OPEN_JOURNALER * * * * *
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
   * SHUT_DOWN_JOURNALER <* *
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 用镜像日志接口查询提交位置并写入新标签。
  typedef typename TypeTraits<ImageCtxT>::Journaler Journaler;
  // 跟踪角色事件写入，随后用于标记已提交。
  typedef typename TypeTraits<ImageCtxT>::Future Future;

  // 借用镜像的元数据池、标识和操作队列。
  ImageCtxT &m_image_ctx;
  // 返回降级结果，外层据此继续释放锁。
  Context *m_on_finish;

  // 独立于常规写路径的短期日志实例。
  Journaler *m_journaler = nullptr;
  // 零表示尚无错误，优先保存最早的失败。
  int m_ret_val = 0;

  // 供打开请求同步写回元数据，不承担跨客户端互斥。
  ceph::mutex m_lock;
  // 提供新旧标签共用的类别。
  ImageClientMeta m_client_meta;
  // 打开时为旧标签编号，分配后改为无主标签编号。
  uint64_t m_tag_tid = 0;
  // 用旧标签所有者校验本地是否仍为主。
  TagData m_tag_data;

  // 接收分配出的无主标签。
  cls::journal::Tag m_tag;
  // 同一追加凭据用于等待安全写入和推进客户端位置。
  Future m_future;

  // 以镜像客户端身份打开日志。
  void open_journaler();
  // 仅允许本地持有标签时继续。
  void handle_open_journaler(int r);

  // 将镜像客户端提交点写作无主标签的前驱。
  void allocate_tag();
  // 安装新标签编号后再追加标记。
  void handle_allocate_tag(int r);

  // 在无主时期写入角色切换事件。
  void append_event();
  // 写入成功后才能标记事件已提交。
  void handle_append_event(int r);

  // 刷出本地镜像客户端的提交位置。
  void commit_event();
  // 记录位置刷新结果并结束追加。
  void handle_commit_event(int r);

  // 等待追加器停止。
  void stop_append();
  // 保留更早的错误再关闭日志。
  void handle_stop_append(int r);

  // 统一关闭成功或中途失败的临时实例。
  void shut_down_journaler();
  // 释放日志资源并交付关闭状态。
  void handle_shut_down_journaler(int r);

  // 选择最早错误回调并自毁。
  void finish(int r);

};

} // namespace journal
} // namespace librbd

extern template class librbd::journal::DemoteRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_JOURNAL_DEMOTE_REQUEST_H
