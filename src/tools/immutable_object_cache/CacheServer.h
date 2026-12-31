// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_CACHE_SERVER_H
#define CEPH_CACHE_CACHE_SERVER_H

#include <boost/asio/io_context.hpp>
#include <boost/asio/local/stream_protocol.hpp>

#include "Types.h"
#include "SocketCommon.h"
#include "CacheSession.h"


namespace ceph {
namespace immutable_obj_cache {

using boost::asio::local::stream_protocol;

// 为本机缓存客户端监听域套接字，每条连接使用独立会话。
class CacheServer {
 public:
  // 保存监听路径和控制器回调，实际绑定在运行时进行。
  CacheServer(CephContext* cct, const std::string& file, ProcessMsg processmsg);
  // 析构时停止事件分派。
  ~CacheServer();

  // 在调用线程运行事件循环，启动监听失败时返回负值。
  int run();
  // 打开端点并提交第一次异步接入。
  int start_accept();
  // 请求事件循环退出，不等待所有会话回包。
  int stop();

 private:
  // 为下一个客户端准备接收套接字。
  void accept();
  // 成功后启动会话并继续接入新连接。
  void handle_accept(CacheSessionPtr new_session,
                     const boost::system::error_code& error);

 private:
  // 借用守护进程上下文供会话使用。
  CephContext* cct;
  // 监听操作与各会话的读写共享同一事件循环。
  boost::asio::io_context m_io_service;
  // 复制到每个会话的控制器请求入口。
  ProcessMsg m_server_process_msg;
  // 绑定到文件系统中的本地地址。
  stream_protocol::endpoint m_local_path;
  // 持有监听描述符，已接入的连接由会话持有。
  stream_protocol::acceptor m_acceptor;
};

}  // namespace immutable_obj_cache
}  // namespace ceph

#endif
