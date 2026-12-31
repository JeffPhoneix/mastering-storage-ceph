// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_ASIO_ENGINE_H
#define CEPH_LIBRBD_ASIO_ENGINE_H

#include "include/common_fwd.h"
#include "include/rados/librados_fwd.hpp"
#include <memory>
#include <boost/asio/dispatch.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/post.hpp>

struct Context;
namespace neorados { struct RADOS; }

namespace librbd {

namespace asio { struct ContextWQ; }

// 复用客户端事件循环，为镜像内部操作和用户回调分别提供串行通道。
class AsioEngine {
public:
  // 从已有客户端取得集群接口和执行环境。
  explicit AsioEngine(std::shared_ptr<librados::Rados> rados);
  // 打开镜像时可直接使用池上下文所属的连接。
  explicit AsioEngine(librados::IoCtx& io_ctx);
  // 释放引擎持有的回调通道和工作队列。
  ~AsioEngine();

  // 固定引擎身份，避免转移或复制已借出的队列。
  AsioEngine(AsioEngine&&) = delete;
  AsioEngine(const AsioEngine&) = delete;
  AsioEngine& operator=(const AsioEngine&) = delete;

  // 借出供对象请求使用的集群接口。
  inline neorados::RADOS& get_rados_api() {
    return *m_rados_api;
  }

  // 允许异步设施直接绑定客户端事件循环。
  inline boost::asio::io_context& get_io_context() {
    return m_io_context;
  }
  // 接受循环引用的接口也可直接接收引擎。
  inline operator boost::asio::io_context&() {
    return m_io_context;
  }

  // 普通执行器类型不包含串行约束。
  using executor_type = boost::asio::io_context::executor_type;
  // 返回允许多个线程并发执行任务的执行器。
  inline executor_type get_executor() {
    return m_io_context.get_executor();
  }

  // 客户端完成回调显式使用此通道才能彼此串行。
  inline boost::asio::strand<executor_type>& get_api_strand() {
    // API client callbacks should never fire concurrently
    return *m_api_strand;
  }

  // 借出内部操作队列，其执行顺序独立于客户端回调。
  inline asio::ContextWQ* get_work_queue() {
    return m_context_wq.get();
  }

  // 当前线程已在运行此循环时可能直接执行，调用方须允许重入。
  template <typename T>
  void dispatch(T&& t) {
    boost::asio::dispatch(m_io_context, std::forward<T>(t));
  }
  // 传递结果后上下文可能已在当前栈内销毁。
  void dispatch(Context* ctx, int r);

  // 把任务排入事件循环，避免在当前调用栈内执行。
  template <typename T>
  void post(T&& t) {
    boost::asio::post(m_io_context, std::forward<T>(t));
  }
  // 排队后由执行线程接管上下文的完成责任。
  void post(Context* ctx, int r);

private:
  // 持有提供集群服务和事件循环的新接口。
  std::shared_ptr<neorados::RADOS> m_rados_api;
  // 借用集群配置以协调共享线程数。
  CephContext* m_cct;

  // 底层循环由客户端驱动，镜像不另起运行线程。
  boost::asio::io_context& m_io_context;
  // 同一引擎的用户回调共用此串行执行器。
  std::unique_ptr<boost::asio::strand<executor_type>> m_api_strand;
  // 队列析构时自行等待内部操作排空。
  std::unique_ptr<asio::ContextWQ> m_context_wq;
};

} // namespace librbd

#endif // CEPH_LIBRBD_ASIO_ENGINE_H
