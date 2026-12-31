// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/asio/ip/tcp.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http.hpp>
#include "include/ceph_assert.h"

#include "rgw_client_io.h"

namespace rgw {
namespace asio {

namespace beast = boost::beast;
// Beast 按调用者提供的缓冲区分段交付正文，解析进度随本次请求保存。
using parser_type = beast::http::request_parser<beast::http::buffer_body>;

// 将 HTTP 报文转换为 RGW 请求环境，并把响应头交给具体流发送。
class ClientIO : public io::RestfulClient,
                 public io::BuffererSink {
 protected:
  // 借用连接循环本轮的解析器，正文读取沿用已解析的头部状态。
  parser_type& parser;
 private:
  // 由监听端的实际传输方式决定是否设置安全端口。
  const bool is_ssl;
  // 用同一种 TCP 端点类型保存两端的地址和端口。
  using endpoint_type = boost::asio::ip::tcp::endpoint;
  // 本地端口用于填充服务端环境项。
  endpoint_type local_endpoint;
  // 对端地址来自连接，独立于客户端提供的转发头。
  endpoint_type remote_endpoint;

  // 每个请求单独持有一份供路由和认证读取的环境。
  RGWEnv env;

  // 聚合状态行与响应头，满缓冲或主动刷新时回调本对象。
  rgw::io::StaticOutputBufferer<> txbuf;

  // 初值由请求协议决定，提前发送最终状态时可能撤销复用。
  bool keepalive = false;
  // 记录本次请求是否带有精确匹配的继续发送提示。
  bool expect100continue = false;
  // 临时响应刷新返回后才置位，供最终状态判断正文边界。
  bool sent100continue = false;

 public:
  // 在请求头解析完成后保存端点快照和握手意图。
  ClientIO(parser_type& parser, bool is_ssl,
           const endpoint_type& local_endpoint,
           const endpoint_type& remote_endpoint);
  // 连接和解析器由外层协程管理。
  ~ClientIO() override;

  // 将请求行、字段和端点写入同一份环境。
  int init_env(CephContext *cct) override;
  // 结清本层请求计数，返回本次收尾新增的字节数。
  size_t complete_request() override;
  // 将积存的响应头字节交给流写入。
  void flush() override;
  // 写最终状态行时决定是否还允许下一次请求。
  size_t send_status(int status, const char *status_name) override;
  // 立即刷新临时响应，使等待中的客户端可以发送正文。
  size_t send_100_continue() override;
  // 按视图长度写入一对响应字段。
  size_t send_header(const std::string_view& name,
                     const std::string_view& value) override;
  // 以十进制字节数声明固定长度正文。
  size_t send_content_length(uint64_t len) override;
  // 补齐连接策略和空行后刷新头部。
  size_t complete_header() override;

  // 正文绕过头部缓冲，调用者应已完成响应头。
  size_t send_body(const char* buf, size_t len) override {
    return write_data(buf, len);
  }

  // 让外层过滤器和请求状态共享环境，避免复制后各自修改。
  RGWEnv& get_env() noexcept override {
    return env;
  }

  // 连接循环在最终状态生成后重新查询复用决定。
  bool keep_alive() const { return keepalive; }
};

} // namespace asio
} // namespace rgw
