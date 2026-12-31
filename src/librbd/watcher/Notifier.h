// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_WATCHER_NOTIFIER_H
#define CEPH_LIBRBD_WATCHER_NOTIFIER_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include <list>

namespace librbd {

namespace asio { struct ContextWQ; }

namespace watcher {

// 接收一次广播中各监听者的应答和超时名单。
struct NotifyResponse;

// 每个实例向固定对象发送通知，并跟踪本实例尚未收尾的发送。
class Notifier {
public:
  // 传给 librados 的通知超时时间，单位为毫秒。
  static const uint64_t NOTIFY_TIMEOUT;

  // 借用工作队列和对象所在的 I/O 上下文，保存对象名副本。
  Notifier(asio::ContextWQ *work_queue, librados::IoCtx &ioctx,
           const std::string &oid);
  // 销毁前须停止新发送并等在途通知清零。
  ~Notifier();

  // 在途数为零时将完成回调排入队列，单条通知的错误另行上报。
  void flush(Context *on_finish);
  // 广播已编码的消息，响应存储和完成回调均可省略，提供的存储须保持到解码结束。
  void notify(bufferlist &bl, NotifyResponse *response, Context *on_finish);

private:
  // 按登记顺序保存等待同一次归零的回调。
  typedef std::list<Context*> Contexts;

  // 让每次异步发送独占一份回包缓冲区，直到 RADOS 调用完成入口。
  struct C_AioNotify : public Context {
    // 回到发起者扣减在途数，故发起者必须活到回包处理结束。
    Notifier *notifier;
    // 调用者提供解码目标，空指针表示只关心通知状态。
    NotifyResponse *response;
    // 可选的单次通知回调，由工作队列传递最终状态。
    Context *on_finish;
    // 供 librados 写入整组应答的原始字节。
    bufferlist out_bl;

    // 把本次发送的输出位置与完成回调绑定在一起。
    C_AioNotify(Notifier *notifier, NotifyResponse *response,
                Context *on_finish);

    // 按返回码决定是否解析应答，再统一结束本次发送。
    void finish(int r) override;
  };

  // 借用上层队列，通知和排空回调都由它调度。
  asio::ContextWQ *m_work_queue;
  // 沿用监听对象所在的池和命名空间。
  librados::IoCtx &m_ioctx;
  // 从 I/O 上下文取得本实例的日志上下文。
  CephContext *m_cct;
  // 同一发送器的所有广播都指向这个对象。
  std::string m_oid;

  // 串行化发送登记、完成扣减和排空等待者的增删。
  ceph::mutex m_aio_notify_lock;
  // 从提交前登记到回包处理结束的通知数，零表示无需继续等回包。
  size_t m_pending_aio_notifies = 0;
  // 只在计数非零时积累，归零时整批移交工作队列。
  Contexts m_aio_notify_flush_ctxs;

  // 接收单次通知结果，在同一临界区安排排空和单次回调。
  void handle_notify(int r, Context *on_finish);

};

} // namespace watcher
} // namespace librbd

#endif // CEPH_LIBRBD_WATCHER_NOTIFIER_H
