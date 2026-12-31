// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_REMOVE_REQUEST_H
#define CEPH_LIBRBD_JOURNAL_REMOVE_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"
#include "librbd/ImageCtx.h"
#include "journal/Journaler.h"
#include "librbd/journal/TypeTraits.h"
#include "common/Timer.h"

using librados::IoCtx;
using journal::Journaler;

class Context;
class ContextWQ;

namespace journal {
  class Journaler;
}

namespace librbd {

class ImageCtx;

namespace journal {

// 删除镜像日志，也供创建中途失败时清理残留。
template<typename ImageCtxT = ImageCtx>
class RemoveRequest {
public:
  // 绑定待清理的镜像和客户端，暂不访问存储。
  static RemoveRequest *create(IoCtx &ioctx, const std::string &image_id,
                                      const std::string &client_id,
                                      ContextWQ *op_work_queue, Context *on_finish) {
    return new RemoveRequest(ioctx, image_id, client_id,
                                    op_work_queue, on_finish);
  }

  // 从探测头对象开始，结束后自行释放。
  void send();

private:
  // 选择提供头探测和强制删除的日志接口。
  typedef typename TypeTraits<ImageCtxT>::Journaler Journaler;

  // 保存跨回调使用的标识及借用的队列。
  RemoveRequest(IoCtx &ioctx, const std::string &image_id,
                       const std::string &client_id,
                       ContextWQ *op_work_queue, Context *on_finish);

  // 头对象所在池和命名空间。
  IoCtx &m_ioctx;
  // 用来定位日志的镜像标识。
  std::string m_image_id;
  // 打开待删日志时的客户端身份。
  std::string m_image_client_id;
  // 临时实例使用的工作队列。
  ContextWQ *m_op_work_queue;
  // 接收探测、初始化或删除阶段的最终结果。
  Context *m_on_finish;

  // 从池取得的集群上下文。
  CephContext *m_cct;
  // 本请求独占的临时日志实例。
  Journaler *m_journaler;
  // 借用镜像层计时器。
  SafeTimer *m_timer;
  // 与共享计时器配套的互斥锁。
  ceph::mutex *m_timer_lock;
  // 关闭前保存的结果，零也包括探测时头已不存在。
  int m_r_saved;

  // 检查是否还存在可删除的头。
  void stat_journal();
  // 区分已删除和无法探测。
  Context *handle_stat_journal(int *result);

  // 加载删除对象所需的元数据。
  void init_journaler();
  // 初始化返回缺失时仍尝试删除。
  Context *handle_init_journaler(int *result);

  // 强制清理日志对象及头。
  void remove_journal();
  // 保存删除结果并转入关闭。
  Context *handle_remove_journal(int *result);

  // 所有探测分支都须关闭临时实例。
  void shut_down_journaler(int r);
  // 释放实例后返回先前保存的结果。
  Context *handle_journaler_shutdown(int *result);
};

} // namespace journal
} // namespace librbd

extern template class librbd::journal::RemoveRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_JOURNAL_REMOVE_REQUEST_H
