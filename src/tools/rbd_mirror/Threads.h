// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_THREADS_H
#define CEPH_RBD_MIRROR_THREADS_H

#include "include/common_fwd.h"
#include "include/rados/librados_fwd.hpp"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include <memory>

class ThreadPool;

namespace librbd {
struct AsioEngine;
struct ImageCtx;
namespace asio { struct ContextWQ; }
} // namespace librbd

namespace rbd {
namespace mirror {

// 集中管理镜像守护进程共享的异步执行资源。
template <typename ImageCtxT = librbd::ImageCtx>
class Threads {
public:
  // 持有基于本地集群连接创建的执行引擎。
  librbd::AsioEngine* asio_engine = nullptr;
  // 借用引擎提供的回调队列，生命周期随引擎结束。
  librbd::asio::ContextWQ* work_queue = nullptr;

  // 负责远端池轮询和服务状态延迟上报等定时任务。
  SafeTimer *timer = nullptr;
  // 各组件用同一把锁串行化定时事件的安装、取消和执行。
  ceph::mutex timer_lock = ceph::make_mutex("Threads::timer_lock");

  // 从已连接的本地客户端取得执行环境。
  explicit Threads(std::shared_ptr<librados::Rados>& rados);
  // 禁止复制独占管理的定时器和引擎。
  Threads(const Threads&) = delete;
  // 禁止赋值覆盖仍被回调借用的资源。
  Threads& operator=(const Threads&) = delete;

  // 先关闭定时器，再等工作队列排空后释放引擎。
  ~Threads();
};

} // namespace mirror
} // namespace rbd

extern template class rbd::mirror::Threads<librbd::ImageCtx>;

#endif // CEPH_RBD_MIRROR_THREADS_H
