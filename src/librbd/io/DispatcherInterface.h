// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_DISPATCHER_INTERFACE_H
#define CEPH_LIBRBD_IO_DISPATCHER_INTERFACE_H

#include "include/int_types.h"

struct Context;

namespace librbd {
namespace io {

// 镜像和对象调度器共享按层注册、发送及异步拆除的契约。
template <typename DispatchT>
struct DispatcherInterface {
public:
  // 单层实现负责决定是否接手请求。
  typedef DispatchT Dispatch;
  // 层编号给出遍历顺序和恢复位置。
  typedef typename DispatchT::DispatchLayer DispatchLayer;
  // 请求规格保存跨层参数与恢复上下文。
  typedef typename DispatchT::DispatchSpec DispatchSpec;

  // 允许按接口指针销毁已关闭的具体调度器。
  virtual ~DispatcherInterface() {
  }

  // 摘下全部层，清理链结束后通知调用者。
  virtual void shut_down(Context* on_finish) = 0;

  // 注册后由调度器负责关闭并释放该层。
  virtual void register_dispatch(Dispatch* dispatch) = 0;
  // 查询指定层当前是否可被查找到。
  virtual bool exists(DispatchLayer dispatch_layer) = 0;
  // 摘下单层并异步清理，缺席时也完成回调。
  virtual void shut_down_dispatch(DispatchLayer dispatch_layer,
                                  Context* on_finish) = 0;

  // 从请求记录的位置之后继续寻找可处理的层。
  virtual void send(DispatchSpec* dispatch_spec) = 0;
};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_DISPATCHER_INTERFACE_H
