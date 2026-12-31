// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_CREATE_REQUEST_H
#define CEPH_LIBRBD_JOURNAL_CREATE_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include "librbd/ImageCtx.h"
#include "journal/Journaler.h"
#include "librbd/journal/Types.h"
#include "librbd/journal/TypeTraits.h"
#include "cls/journal/cls_journal_types.h"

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

// 依次建立日志头、初始标签和镜像客户端记录。
template<typename ImageCtxT = ImageCtx>
class CreateRequest {
public:
  // 工厂只保存参数，调用方需另行启动请求。
  static CreateRequest *create(IoCtx &ioctx, const std::string &imageid,
                                      uint8_t order, uint8_t splay_width,
                                      const std::string &object_pool,
                                      uint64_t tag_class, TagData &tag_data,
                                      const std::string &client_id,
                                      ContextWQ *op_work_queue, Context *on_finish) {
    return new CreateRequest(ioctx, imageid, order, splay_width, object_pool,
                                    tag_class, tag_data, client_id, op_work_queue,
                                    on_finish);
  }

  // 参数错误可同步完成，启动后请求自行管理寿命。
  void send();

private:
  // 按镜像类型选择日志元数据接口。
  typedef typename TypeTraits<ImageCtxT>::Journaler Journaler;

  // 复制布局和标签，允许调用方释放栈上的标签数据。
  CreateRequest(IoCtx &ioctx, const std::string &imageid, uint8_t order,
                       uint8_t splay_width, const std::string &object_pool,
                       uint64_t tag_class, TagData &tag_data,
                       const std::string &client_id, ContextWQ *op_work_queue,
                       Context *on_finish);

  // 借用日志头所在池及命名空间。
  IoCtx &m_ioctx;
  // 同时用于创建和回滚的镜像标识。
  std::string m_image_id;
  // 单个日志对象字节容量以二为底的指数。
  uint8_t m_order;
  // 每组轮流接收条目的日志对象数。
  uint8_t m_splay_width;
  // 可选的日志数据池名，空串表示与头同池。
  std::string m_object_pool;
  // 初始类别参数，可用 TAG_CLASS_NEW 请求新类别。
  uint64_t m_tag_class;
  // 上层指定的首任所有者及前驱。
  TagData m_tag_data;
  // 注册和清理共用的镜像客户端身份。
  std::string m_image_client_id;
  // 借给日志实例及回滚请求的工作队列。
  ContextWQ *m_op_work_queue;
  // 创建成功或清理结束时通知上层。
  Context *m_on_finish;

  // 从池上下文取得共享计时服务所需的集群上下文。
  CephContext *m_cct;
  // 接收分配结果，注册时读取实际类别。
  cls::journal::Tag m_tag;
  // 依次承载标签和客户端两种编码。
  bufferlist m_bl;
  // 由请求创建并在关闭回调中释放。
  Journaler *m_journaler;
  // 镜像层共享的计时器。
  SafeTimer *m_timer;
  // 交由日志实例同步共享计时器操作。
  ceph::mutex *m_timer_lock;
  // 跨关闭和回滚保留创建阶段的返回码。
  int m_r_saved;

  // 负值让底层沿用头所在池，指定池时改存数字编号。
  int64_t m_pool_id = -1;

  // 解析可选数据池名。
  void get_pool_id();

  // 按已确定的布局创建头对象。
  void create_journal();
  // 只有头创建成功才分配标签。
  Context *handle_create_journal(int *result);

  // 写入首个日志时期的所有权。
  void allocate_journal_tag();
  // 分配失败时跳过注册并进入清理。
  Context *handle_journal_tag(int *result);

  // 将实际类别登记到镜像客户端。
  void register_client();
  // 注册结果决定关闭后是否回滚。
  Context *handle_register_client(int *result);

  // 暂存业务结果并停止临时实例。
  void shut_down_journaler(int r);
  // 释放实例后选择成功返回或清理。
  Context *handle_journaler_shutdown(int *result);

  // 发起独立请求删除可能残留的日志。
  void remove_journal();
  // 保留原始错误并结束回滚。
  Context *handle_remove_journal(int *result);

  // 完成调用方回调后释放请求。
  void complete(int r);
};

} // namespace journal
} // namespace librbd

extern template class librbd::journal::CreateRequest<librbd::ImageCtx>;

#endif /* CEPH_LIBRBD_JOURNAL_CREATE_REQUEST_H */
