// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/asio/error.hpp>
#include <boost/asio/placeholders.hpp>
#include <boost/bind/bind.hpp>
#include "common/debug.h"
#include "common/ceph_context.h"
#include "CacheServer.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_immutable_obj_cache
#undef dout_prefix
#define dout_prefix *_dout << "ceph::cache::CacheServer: " << this << " " \
                           << __func__ << ": "


namespace ceph {
namespace immutable_obj_cache {

// 将监听器关联到服务端事件循环，保留控制器提供的消息处理函数。
CacheServer::CacheServer(CephContext* cct, const std::string& file,
                         ProcessMsg processmsg)
  : cct(cct), m_server_process_msg(processmsg),
    m_local_path(file), m_acceptor(m_io_service) {}

// 销毁监听资源之前停止分派事件。
CacheServer::~CacheServer() {
  stop();
}

// 先挂起一次接入操作，再在当前线程驱动所有会话。
int CacheServer::run() {
  ldout(cct, 20) << dendl;

  // 设置监听失败时直接向控制器返回错误码。
  int ret = start_accept();
  if (ret != 0) {
    return ret;
  }

  try {
    // 正常返回值是执行过的处理器数量，退出时统一报告成功。
    ret = m_io_service.run();
  // 事件循环抛出的异常在这一层转为负值。
  } catch (const std::exception& e) {
    ldout(cct, 1) << "m_io_service run fails: " << e.what() << dendl;
    return -1;
  }
  return 0;
}

// 让运行中的事件循环退出，此处没有逐个等待会话完成。
int CacheServer::stop() {
  m_io_service.stop();
  return 0;
}

// 按打开、绑定、监听的顺序准备本地域套接字。
int CacheServer::start_accept() {
  ldout(cct, 20) << dendl;

  boost::system::error_code ec;
  // 从端点取得协议，打开失败时无需尝试绑定。
  m_acceptor.open(m_local_path.protocol(), ec);
  if (ec) {
    lderr(cct) << "failed to open domain socket: " << ec.message() << dendl;
    return -ec.value();
  }

  // 将监听描述符绑定到客户端配置的同一路径。
  m_acceptor.bind(m_local_path, ec);
  // 路径不可绑定时把系统错误转为负值返回。
  if (ec) {
    lderr(cct) << "failed to bind to domain socket '"
               << m_local_path << "': " << ec.message() << dendl;
    return -ec.value();
  }

  // 使用套接字库提供的最大待接入队列长度。
  m_acceptor.listen(boost::asio::socket_base::max_listen_connections, ec);
  // 监听失败时不再提交异步接入。
  if (ec) {
    lderr(cct) << "failed to listen on domain socket: " << ec.message()
               << dendl;
    return -ec.value();
  }

  // 首次接入操作为随后启动的事件循环提供待处理工作。
  accept();
  return 0;
}

// 每次接入前分配新会话，防止复用其他连接的收包状态。
void CacheServer::accept() {
  CacheSessionPtr new_session = nullptr;

  // 会话沿用服务端事件循环和控制器回调。
  new_session.reset(new CacheSession(m_io_service,
                    m_server_process_msg, cct));

  // 完成处理器持有会话共享引用，局部变量退出后套接字仍然有效。
  m_acceptor.async_accept(new_session->socket(),
      boost::bind(&CacheServer::handle_accept, this, new_session,
        boost::asio::placeholders::error));
}

// 接入成功才为当前连接启动读帧并续接下一条连接。
void CacheServer::handle_accept(CacheSessionPtr new_session,
                                const boost::system::error_code& error) {
  ldout(cct, 20) << dendl;
  // 失败直接结束本次接入链，此分支没有重新挂起监听请求。
  if (error) {
    // operation_absort
    lderr(cct) << "async accept fails : " << error.message() << dendl;
    return;
  }

  // TODO(dehao) : session setting
  // 首次异步读接手会话引用，无需等首条请求完成。
  new_session->start();

  // lanuch next accept
  // 继续接收其他客户端，已有会话独立推进。
  accept();
}

}  // namespace immutable_obj_cache
}  // namespace ceph
