// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/algorithm/string/predicate.hpp>
#include <boost/asio/write.hpp>

#include "rgw_asio_client.h"
#include "rgw_perf_counters.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace rgw::asio;

// 从已读完的请求头提取本轮连接策略，端点按值保留到请求结束。
ClientIO::ClientIO(parser_type& parser, bool is_ssl,
                   const endpoint_type& local_endpoint,
                   const endpoint_type& remote_endpoint)
  : parser(parser), is_ssl(is_ssl),
    local_endpoint(local_endpoint),
    remote_endpoint(remote_endpoint),
    // 以自身为输出目标，刷新时通过派生类写入实际传输流。
    txbuf(*this),
    // 先采纳 Beast 根据版本和连接头推导的复用意图。
    keepalive(parser.keep_alive()),
    // 此处直接比较字段值，大小写不同的值不会置位。
    expect100continue(parser.get()[beast::http::field::expect] == "100-continue")
{
}

// 析构不补发响应，正常收尾由请求处理路径显式调用。
ClientIO::~ClientIO() = default;

// 将 Beast 的报文信息转换为通用请求状态可读取的环境。
int ClientIO::init_env(CephContext *cct)
{
  // 只初始化环境配置，保留前端此前写入的 TLS 协商信息。
  env.init(cct);

  // 本层同时登记排队和活跃计数，完成时成对扣减。
  perfcounter->inc(l_rgw_qlen);
  perfcounter->inc(l_rgw_qactive);

  // 只读取当前报文的头，正文仍由同一解析器按需提供。
  const auto& request = parser.get();
  const auto& headers = request;
  // 按解析器的字段顺序逐项生成环境键值。
  for (auto header = headers.begin(); header != headers.end(); ++header) {
    const auto& field = header->name(); // enum type for known headers
    const auto& name = header->name_string();
    const auto& value = header->value();

    // 正文长度使用独立键，写完跳过通用前缀转换。
    if (field == beast::http::field::content_length) {
      env.set("CONTENT_LENGTH", std::string(value));
      continue;
    }
    // 正文类型也按 CGI 约定单列，供上层识别媒体类型。
    if (field == beast::http::field::content_type) {
      env.set("CONTENT_TYPE", std::string(value));
      continue;
    }

    static constexpr std::string_view HTTP_{"HTTP_"};

    // 其余头统一加 HTTP_ 前缀，例如认证头映射为 HTTP_AUTHORIZATION。
    std::string key{HTTP_};
    key.reserve(name.size() + HTTP_.size());
    // 开启双向替换，将连字符和下划线互换，其余字母转大写。
    uppercase_dash_transform(name, std::back_inserter(key), true);
    // 将字段值复制到环境，同一键再次出现时覆盖先前的值。
    env.set(std::move(key), std::string(value));
  }

  // 将 Beast 的十进制版本编码拆成主次版本，例如 11 对应 1.1。
  int major = request.version() / 10;
  int minor = request.version() % 10;
  env.set("HTTP_VERSION", std::to_string(major) + '.' + std::to_string(minor));

  // 保留请求方法原文，供 REST 层选择操作。
  env.set("REQUEST_METHOD", std::string(request.method_string()));

  // split uri from query
  // 先保留原始目标视图，按首个问号划分查询部分。
  auto uri = request.target();
  auto pos = uri.find('?');
  // 有分隔符时单独保存其后内容，即使查询串为空。
  if (pos != uri.npos) {
    auto query = uri.substr(pos + 1);
    env.set("QUERY_STRING", std::string(query));
    // 截短局部视图，使脚本路径不含查询参数。
    uri = uri.substr(0, pos);
  }
  env.set("SCRIPT_URI", std::string(uri));

  // 保留完整目标，req_info 优先从这里拆出查询串，缺少问号时才读取 QUERY_STRING。
  env.set("REQUEST_URI", std::string(request.target()));

  // 从本地套接字取实际服务端口，避免依赖 Host 中的端口声明。
  char port_buf[16];
  snprintf(port_buf, sizeof(port_buf), "%d", local_endpoint.port());
  env.set("SERVER_PORT", port_buf);
  // 只有经过 TLS 的请求才额外标出安全端口。
  if (is_ssl) {
    env.set("SERVER_PORT_SECURE", port_buf);
  }
  // 这里只记录网络对端，用户身份留给认证策略确定。
  env.set("REMOTE_ADDR", remote_endpoint.address().to_string());
  // TODO: set REMOTE_USER if authenticated
  return 0;
}

// 过滤器完成输出后撤销本轮计数，本层不再生成响应字节。
size_t ClientIO::complete_request()
{
  // 若上层收尾抛出传输异常，process_request 的异常分支另行扣减。
  perfcounter->inc(l_rgw_qlen, -1);
  perfcounter->inc(l_rgw_qactive, -1);
  return 0;
}

// 强制提交尚未填满的头部缓冲，底层写异常沿调用栈传播。
void ClientIO::flush()
{
  txbuf.pubsync();
}

// 生成最终响应状态行，并排除无法辨认下一条报文起点的连接。
size_t ClientIO::send_status(int status, const char* status_name)
{
  // 客户端可能已经抢先发正文，也可能还在等临时响应。
  if (expect100continue && !sent100continue) {
    // a client expecting 100-continue is not required to wait for the
    // '100 Continue' response before sending the request body. if we
    // complete the request before sending 100 Continue (for example, due
    // to an authorization error), we don't know whether any following
    // bytes on this connection correspond to this request's body or the
    // next request's header. so we must disable keepalive and require the
    // client to use a new tcp connection for any subsequent requests
    // 让响应头声明关闭，并让连接循环跳过残余正文排空。
    keepalive = false;
  }

  static constexpr size_t STATUS_BUF_SIZE = 128;

  char statusbuf[STATUS_BUF_SIZE];
  // 最终响应行固定使用 HTTP/1.1，写入长度不含字符串终止符。
  const auto statuslen = snprintf(statusbuf, sizeof(statusbuf),
                                  "HTTP/1.1 %d %s\r\n", status, status_name);

  // 返回缓冲接收的字节数，此时整组头部可能尚未写出。
  return txbuf.sputn(statusbuf, statuslen);
}

// 单独发送完整临时响应，解除客户端等待正文许可的状态。
size_t ClientIO::send_100_continue()
{
  const char HTTP_100_CONTINUE[] = "HTTP/1.1 100 CONTINUE\r\n\r\n";
  // 去掉末尾的空字符，保留结束临时响应的两个换行序列。
  const size_t sent = txbuf.sputn(HTTP_100_CONTINUE,
                                  sizeof(HTTP_100_CONTINUE) - 1);
  // 必须先刷新再标记成功，否则写失败会留下错误的继续发送状态。
  flush();
  sent100continue = true;
  return sent;
}

// 为包含字段名和行尾的日期行预留固定字节空间。
static constexpr size_t TIME_BUF_SIZE = 128;
// 以协调世界时生成日期字段，返回零表示省略该行。
static size_t dump_date_header(char (&timestr)[TIME_BUF_SIZE])
{
  const time_t gtime = time(nullptr);
  struct tm result;
  // 用调用栈上的时间结构接收转换结果。
  struct tm const * const tmp = gmtime_r(&gtime, &result);
  // 转换失败时避免读取无效时间结构。
  if (tmp == nullptr) {
    return 0;
  }
  return strftime(timestr, sizeof(timestr),
                  "Date: %a, %d %b %Y %H:%M:%S %Z\r\n", tmp);
}

// 在正文之前补全公共头部并提交到流。
size_t ClientIO::complete_header()
{
  size_t sent = 0;

  char timestr[TIME_BUF_SIZE];
  // 只有日期格式化成功才把该行计入新增字节。
  if (dump_date_header(timestr)) {
    sent += txbuf.sputn(timestr, strlen(timestr));
  }

  // 使用发送最终状态后保留下来的连接策略。
  if (keep_alive()) {
    constexpr char CONN_KEEP_ALIVE[] = "Connection: Keep-Alive\r\n";
    sent += txbuf.sputn(CONN_KEEP_ALIVE, sizeof(CONN_KEEP_ALIVE) - 1);
  } else {
    // 明示客户端后续请求需要重新连接。
    constexpr char CONN_KEEP_CLOSE[] = "Connection: close\r\n";
    sent += txbuf.sputn(CONN_KEEP_CLOSE, sizeof(CONN_KEEP_CLOSE) - 1);
  }

  // 用额外的空行分隔响应头与正文。
  constexpr char HEADER_END[] = "\r\n";
  sent += txbuf.sputn(HEADER_END, sizeof(HEADER_END) - 1);

  // 正文会直接写流，必须先送出此前缓冲的头部。
  flush();
  return sent;
}

// 将一个字段序列化到头部缓冲，返回含分隔符和行尾的长度。
size_t ClientIO::send_header(const std::string_view& name,
                             const std::string_view& value)
{
  static constexpr char HEADER_SEP[] = ": ";
  static constexpr char HEADER_END[] = "\r\n";

  size_t sent = 0;

  // 按视图给出的长度复制，名称和值都无需以空字符结尾。
  sent += txbuf.sputn(name.data(), name.length());
  sent += txbuf.sputn(HEADER_SEP, sizeof(HEADER_SEP) - 1);
  sent += txbuf.sputn(value.data(), value.length());
  sent += txbuf.sputn(HEADER_END, sizeof(HEADER_END) - 1);

  return sent;
}

// 将已知的正文总字节数编码为固定长度响应头。
size_t ClientIO::send_content_length(uint64_t len)
{
  static constexpr size_t CONLEN_BUF_SIZE = 128;

  char sizebuf[CONLEN_BUF_SIZE];
  const auto sizelen = snprintf(sizebuf, sizeof(sizebuf),
                                "Content-Length: %" PRIu64 "\r\n", len);

  // 这里只追加字段，统一由结束头部的调用刷新。
  return txbuf.sputn(sizebuf, sizelen);
}
