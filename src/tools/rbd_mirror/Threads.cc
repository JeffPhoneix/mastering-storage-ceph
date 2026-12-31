// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/Threads.h"
#include "common/Timer.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/asio/ContextWQ.h"

namespace rbd {
namespace mirror {

// 为共享同一执行环境的池重放器建立队列和安全定时器。
template <typename I>
Threads<I>::Threads(std::shared_ptr<librados::Rados>& rados) {
  // 定时器沿用本地连接所属的进程上下文。
  auto cct = static_cast<CephContext*>(rados->cct());
  // 通过本地客户端建立异步引擎，为镜像任务提供执行环境。
  asio_engine = new librbd::AsioEngine(rados);
  // 只借用引擎内的队列，调用者可将定时器上的工作转交给它。
  work_queue = asio_engine->get_work_queue();

  // 启用安全回调模式，到期回调在持有共享定时器锁时执行。
  timer = new SafeTimer(cct, timer_lock, true);
  // 启动计时线程后各组件才可依赖事件到期通知。
  timer->init();
}

// 按定时器向工作队列投递任务的方向依次停止两者。
template <typename I>
Threads<I>::~Threads() {
  {
    // 与事件注册和到期回调互斥地进入关闭流程。
    std::lock_guard timer_locker{timer_lock};
    // 停止计时线程，防止排空队列期间又有定时任务入队。
    timer->shutdown();
  }
  // 定时器已停止，可释放其对象。
  delete timer;

  // 在定时器锁外等队列计数归零，让需要该锁的回调能继续。
  work_queue->drain();
  // 队列归引擎管理，到此才释放它的执行环境。
  delete asio_engine;
}

} // namespace mirror
} // namespace rbd

template class rbd::mirror::Threads<librbd::ImageCtx>;
