// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef LIBRBD_IO_ASYNC_OPERATION_H
#define LIBRBD_IO_ASYNC_OPERATION_H

#include "include/ceph_assert.h"
#include "include/xlist.h"
#include <list>

class Context;

namespace librbd {

class ImageCtx;

namespace io {

// 用镜像内按启动顺序排列的节点界定一次刷新要等哪些操作。
class AsyncOperation {
public:

  // 初建时尚未关联镜像，嵌入节点保存自身地址。
  AsyncOperation()
    : m_image_ctx(NULL), m_xlist_item(this)
  {
  }

  // 销毁前必须已摘链，否则镜像仍能遍历到失效地址。
  ~AsyncOperation()
  {
    ceph_assert(!m_xlist_item.is_on_list());
  }

  // 挂链期间返回真，摘链后即使保留镜像指针也返回假。
  inline bool started() const {
    return m_xlist_item.is_on_list();
  }

  // 一次性把本节点登记为镜像最新操作。
  void start_op(ImageCtx &image_ctx);
  // 摘除节点并把等待责任移交给更早的操作或执行器。
  void finish_op();

  // 只等待本节点之前仍在途的操作，排除自身和后来者。
  void flush(Context *on_finish);

private:

  // 启动时绑定的镜像提供链表、锁和回调执行器。
  ImageCtx *m_image_ctx;
  // 侵入式节点支持乱序完成时从当前位置直接摘除。
  xlist<AsyncOperation *>::item m_xlist_item;
  // 在镜像异步操作锁下接收需要等到本节点及更早操作退出的回调。
  std::list<Context *> m_flush_contexts;

};

} // namespace io
} // namespace librbd

#endif // LIBRBD_IO_ASYNC_OPERATION_H
