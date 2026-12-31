// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_ASYNC_REQUEST_H
#define CEPH_LIBRBD_ASYNC_REQUEST_H

#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "include/xlist.h"
#include "include/compat.h"

namespace librbd {

class ImageCtx;

// 为镜像多阶段请求统一登记、协作取消和最终通知。
template <typename ImageCtxT = ImageCtx>
class AsyncRequest
{
public:
  // 构造即加入在途表，调用方必须提供最终回调。
  AsyncRequest(ImageCtxT &image_ctx, Context *on_finish);
  // 支持经基类销毁派生请求，摘链由完成路径负责。
  virtual ~AsyncRequest();

  // 接收阶段结果，由派生状态机决定是否结束。
  void complete(int r) {
    // 返回假时请求继续存活，后续阶段仍可回调本对象。
    if (should_complete(r)) {
      // 仅在终态转换对外返回码，阶段判断看到原始结果。
      r = filter_return_code(r);
      // 默认路径会删除自身，此后不能再访问成员。
      finish_and_destroy(r);
    }
  }

  // 派生类负责启动第一步并接续后续完成通知。
  virtual void send() = 0;

  // 供状态机在可中止的位置查询取消意图。
  inline bool is_canceled() const {
    return m_canceled;
  }
  // 只设置标记，在途操作仍须经完成路径摘链。
  inline void cancel() {
    m_canceled = true;
  }

protected:
  // 借用所属镜像的队列、锁和在途表。
  ImageCtxT &m_image_ctx;

  // 为对象操作创建回到本请求的完成句柄。
  librados::AioCompletion *create_callback_completion();
  // 生成在完成线程直接推进状态机的上下文。
  Context *create_callback_context();
  // 生成先转入操作队列再推进状态机的上下文。
  Context *create_async_callback_context();

  // 延后处理结果，避免在原调用栈内进入下一阶段。
  void async_complete(int r);

  // 用本阶段结果决定是否可以交付最终结果。
  virtual bool should_complete(int r) = 0;
  // 默认透传返回码，派生类可转换允许忽略的错误。
  virtual int filter_return_code(int r) const {
    return r;
  }

  // NOTE: temporary until converted to new state machine format
  // 默认在收尾和外部通知结束后释放请求。
  virtual void finish_and_destroy(int r) {
    // 管理操作可重写此入口，先等配对日志提交再调用基类收尾。
    finish(r);
    delete this;
  }

  // 先解除在途登记，再向发起者交付结果。
  virtual void finish(int r) {
    finish_request();
    // 等待请求集合排空的回调可能已先于此处运行。
    m_on_finish->complete(r);
  }

private:
  // 请求自身的最终结果接收者，与排空等待者分开。
  Context *m_on_finish;
  // 初始为假，取消操作只将它置真。
  bool m_canceled;
  // 嵌入链表节点使请求可直接从所属镜像摘除。
  typename xlist<AsyncRequest<ImageCtxT> *>::item m_xlist_item;

  // 在取消遍历可见的链表上登记自身。
  void start_request();
  // 最后摘链者负责唤醒本轮全部等待者。
  void finish_request();
};

} // namespace librbd

extern template class librbd::AsyncRequest<librbd::ImageCtx>;

#endif //CEPH_LIBRBD_ASYNC_REQUEST_H
