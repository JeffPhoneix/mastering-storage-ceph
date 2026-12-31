// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_SESSION_H
#define CEPH_CACHE_SESSION_H

#include <boost/asio/io_context.hpp>
#include <boost/asio/local/stream_protocol.hpp>

#include "Types.h"
#include "SocketCommon.h"

namespace ceph {
namespace immutable_obj_cache {

using boost::asio::local::stream_protocol;
using boost::asio::io_context;

// 每个客户端连接独立保存注册信息，异步读通过共享引用延长会话寿命。
class CacheSession : public std::enable_shared_from_this<CacheSession> {
 public:
  // 绑定服务端事件循环和同步请求处理入口。
  CacheSession(io_context& io_service, ProcessMsg process_msg,
                CephContext* ctx);
  // 最后一个共享引用释放时关闭连接。
  ~CacheSession();
  // 将本会话的套接字交给监听器接入客户端。
  stream_protocol::socket& socket();
  // 仅关闭当前连接，不影响监听器。
  void close();
  // 接入成功后开始读取第一条请求。
  void start();
  // 在复用的头部缓冲区中收齐固定前缀。
  void read_request_header();
  // 核验已读字节数，再根据头部启动正文读取。
  void handle_request_header(const boost::system::error_code& err,
                             size_t bytes_transferred);
  // 按正文长度单独分配本帧存储。
  void read_request_data(uint64_t data_len);
  // 解码并同步处理请求，随后继续接收。
  void handle_request_data(bufferptr bp, uint64_t data_len,
                          const boost::system::error_code& err,
                          size_t bytes_transferred);
  // 借出请求指针给控制器，返回前需完成对请求的访问。
  void process(ObjectCacheRequest* req);
  // 记录传输故障，不发起重连。
  void fault(const boost::system::error_code& ec);
  // 接管回复对象，编码后异步写出。
  void send(ObjectCacheRequest* msg);

  // 注册时复制版本字符串，空串保留兼容语义。
  void set_client_version(const std::string &version);
  // 返回会话内的版本引用，供控制器选择缺失应答。
  const std::string &client_version() const;

 private:
  // 单个客户端的双向本地字节流。
  stream_protocol::socket m_dm_socket;
  // 由监听器传入的请求处理函数。
  ProcessMsg m_server_process_msg;
  // 借用守护进程上下文记录连接错误。
  CephContext* m_cct;

  // 注册前默认为空，未携带版本的客户端也保持空值。
  std::string m_client_version;

  // 每轮读完正文并处理请求后才复用此帧头。
  bufferptr m_bp_header;
};

// 监听器和异步读回调通过共享指针移交会话。
typedef std::shared_ptr<CacheSession> CacheSessionPtr;

}  // namespace immutable_obj_cache
}  // namespace ceph

#endif  // CEPH_CACHE_SESSION_H
