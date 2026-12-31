// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_RESET_REQUEST_H
#define CEPH_LIBRBD_JOURNAL_RESET_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"
#include "librbd/journal/TypeTraits.h"
#include "common/Timer.h"
#include <string>

class Context;
class ContextWQ;

namespace journal { class Journaler; }

namespace librbd {

class ImageCtx;

namespace journal {

// 按旧布局删除并重建镜像日志，成功后从新标签开始记录。
template<typename ImageCtxT = ImageCtx>
class ResetRequest {
public:
  // 返回待发送的堆请求，最终回调后请求自行释放。
  static ResetRequest *create(librados::IoCtx &io_ctx,
                              const std::string &image_id,
                              const std::string &client_id,
                              const std::string &mirror_uuid,
                              ContextWQ *op_work_queue, Context *on_finish) {
    return new ResetRequest(io_ctx, image_id, client_id, mirror_uuid,
                            op_work_queue, on_finish);
  }

  // 复制跨阶段使用的标识，池上下文和工作队列由外部维持至请求结束。
  ResetRequest(librados::IoCtx &io_ctx, const std::string &image_id,
               const std::string &client_id, const std::string &mirror_uuid,
               ContextWQ *op_work_queue, Context *on_finish)
    : m_io_ctx(io_ctx), m_image_id(image_id), m_client_id(client_id),
      m_mirror_uuid(mirror_uuid), m_op_work_queue(op_work_queue),
      m_on_finish(on_finish),
      m_cct(reinterpret_cast<CephContext *>(m_io_ctx.cct())) {
  }

  // 启动一次异步重置，最终状态只经完成回调返回。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * INIT_JOURNALER
   *    |
   *    v
   * SHUT_DOWN_JOURNALER
   *    |
   *    v
   * REMOVE_JOURNAL
   *    |
   *    v
   * CREATE_JOURNAL
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 按镜像上下文选择负责读取原日志布局的底层类型。
  typedef typename TypeTraits<ImageCtxT>::Journaler Journaler;

  // 借用日志头所在池的上下文，贯穿读取、删除和创建。
  librados::IoCtx &m_io_ctx;
  // 用稳定的镜像标识定位同一份日志。
  std::string m_image_id;
  // 重新注册的镜像客户端标识，区别于镜像对端的客户端标识。
  std::string m_client_id;
  // 新日志首个标签的属主，Journal::reset 传空串表示本地。
  std::string m_mirror_uuid;
  // 接收关闭后的续办回调，并供删除和创建子请求使用。
  ContextWQ *m_op_work_queue;
  // 持有最终通知入口，Journal::reset 通过它等待结果。
  Context *m_on_finish;

  // 从池上下文取得的集群上下文，供各阶段记录错误。
  CephContext *m_cct;
  // 仅在读取旧布局期间拥有该实例，关闭回调释放后不再访问。
  Journaler *m_journaler = nullptr;
  // 跨关闭阶段保存首个错误，零表示尚可继续删除。
  int m_ret_val = 0;

  // 日志对象大小以字节计为 2 的 order 次方。
  uint8_t m_order = 0;
  // 一组日志对象中交错写入的对象数。
  uint8_t m_splay_width = 0;
  // 显式对象池的反查结果，空串让创建请求沿用日志头所在池。
  std::string m_object_pool_name;

  // 打开旧日志以读取不可变布局。
  void init_journaler();
  // 保存布局或初始化错误，并统一安排关闭。
  void handle_init_journaler(int r);

  // 异步关闭读取布局所用的句柄。
  void shut_down_journaler();
  // 释放临时实例，确认没有前序错误才删除。
  void handle_journaler_shutdown(int r);

  // 交由独立删除请求清除旧日志。
  void remove_journal();
  // 删除成功后才能进入创建阶段。
  void handle_remove_journal(int r);

  // 按保存的布局建立新的标签链和镜像客户端。
  void create_journal();
  // 将重建结果作为重置的最终状态。
  void handle_create_journal(int r);

  // 通知调用方并结束本请求的生命周期。
  void finish(int r);

};

} // namespace journal
} // namespace librbd

extern template class librbd::journal::ResetRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_JOURNAL_REMOVE_REQUEST_H
