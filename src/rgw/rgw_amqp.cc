// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_amqp.h"
#if __has_include(<rabbitmq-c/amqp.h>)
#include <rabbitmq-c/amqp.h>
#include <rabbitmq-c/ssl_socket.h>
#include <rabbitmq-c/tcp_socket.h>
#include <rabbitmq-c/framing.h>
#else
#include <amqp.h>
#include <amqp_ssl_socket.h>
#include <amqp_tcp_socket.h>
#include <amqp_framing.h>
#endif // __has_include(<rabbitmq-c/amqp.h>)
#include "include/ceph_assert.h"
#include <sstream>
#include <cstring>
#include <unordered_map>
#include <string>
#include <vector>
#include <thread>
#include <atomic>
#include <mutex>
#include <shared_mutex> // for std::shared_lock
#include <boost/lockfree/queue.hpp>
#include <boost/functional/hash.hpp>
#include "common/Clock.h" // for ceph_clock_now()
#include "common/dout.h"
#include <openssl/ssl.h>

#define dout_subsys ceph_subsys_rgw_notification

// TODO investigation, not necessarily issues:
// (1) in case of single threaded writer context use spsc_queue
// (2) support multiple channels
// (3) check performance of emptying queue to local list, and go over the list and publish
// (4) use std::shared_mutex (c++17) or equivalent for the connections lock

namespace rgw::amqp {

// RGW AMQP status codes for publishing
// 代理否认或拒绝消息时交给确认回调的结果。
static const int RGW_AMQP_STATUS_BROKER_NACK =            -0x1001;
// 查无连接、状态失效或连接析构时使用的关闭错误。
static const int RGW_AMQP_STATUS_CONNECTION_CLOSED =      -0x1002;
// 本地发送队列已满，消息所有权未交给后台。
static const int RGW_AMQP_STATUS_QUEUE_FULL =             -0x1003;
// 消息已经调用发布接口，但没有空余的确认回调槽。
static const int RGW_AMQP_STATUS_MAX_INFLIGHT =           -0x1004;
// 管理器缺失或已要求停止时拒绝新的发布。
static const int RGW_AMQP_STATUS_MANAGER_STOPPED =        -0x1005;
// RGW AMQP status code for connection opening
// 建连按失败阶段保留状态，底层错误另由应答字段记录。
static const int RGW_AMQP_STATUS_CONN_ALLOC_FAILED =      -0x2001;
static const int RGW_AMQP_STATUS_SOCKET_ALLOC_FAILED =    -0x2002;
static const int RGW_AMQP_STATUS_SOCKET_OPEN_FAILED =     -0x2003;
// 登录失败与传输层连接失败分别报告。
static const int RGW_AMQP_STATUS_LOGIN_FAILED =           -0x2004;
static const int RGW_AMQP_STATUS_CHANNEL_OPEN_FAILED =    -0x2005;
// 被动检查交换器失败时不尝试替调用方创建交换器。
static const int RGW_AMQP_STATUS_VERIFY_EXCHANGE_FAILED = -0x2006;
// 队列声明、开启发布确认和登记消费者分别检查结果。
static const int RGW_AMQP_STATUS_Q_DECLARE_FAILED =       -0x2007;
static const int RGW_AMQP_STATUS_CONFIRM_DECLARE_FAILED = -0x2008;
static const int RGW_AMQP_STATUS_CONSUME_DECLARE_FAILED = -0x2009;
// 显式指定的证书文件加载失败会中断本次建连。
static const int RGW_AMQP_STATUS_SOCKET_CACERT_FAILED =   -0x2010;

// 套接字打开失败时尚无代理应答，使用本地应答类型区分。
static const int RGW_AMQP_RESPONSE_SOCKET_ERROR =         -0x3008;
// 没有可提取的详细错误码时使用零值。
static const int RGW_AMQP_NO_REPLY_CODE =                 0x0;

// the amqp_connection_info struct does not hold any memory and just points to the URL string
// so, strings are copied into connection_id_t
// 把地址解析器借用的文本复制到可跨线程传递的连接键中。
connection_id_t::connection_id_t(const amqp_connection_info& info, const std::string& _exchange)
    : host(info.host), port(info.port), vhost(info.vhost), exchange(_exchange), ssl(info.ssl) {}

// equality operator and hasher functor are needed
// so that connection_id_t could be used as key in unordered_map
// 复用只比较主机、端口、虚拟主机和交换器，未区分加密标志或凭据。
bool operator==(const connection_id_t& lhs, const connection_id_t& rhs) {
  return lhs.host == rhs.host && lhs.port == rhs.port &&
    lhs.vhost == rhs.vhost && lhs.exchange == rhs.exchange;
}

// 哈希与相等判断使用同一组字段。
struct connection_id_hasher {
  // 按固定顺序合并端点与交换器，主题不参与连接选择。
  std::size_t operator()(const connection_id_t& k) const {
    std::size_t h = 0;
    boost::hash_combine(h, k.host);
    boost::hash_combine(h, k.port);
    boost::hash_combine(h, k.vhost);
    boost::hash_combine(h, k.exchange);
    return h;
  }
};

std::string to_string(const connection_id_t& id) {
  return fmt::format("{}://{}:{}{}?exchange={}",
      id.ssl ? "amqps" : "amqp",
      id.host, id.port, id.vhost, id.exchange);
}

// automatically cleans amqp state when gets out of scope
// 在建连中途返回或旧连接拆除时统一释放底层状态。
class ConnectionCleaner {
  private:
    // 非空表示作用域结束时仍负有销毁责任。
    amqp_connection_state_t state;
  public:
    // 接管本轮需要清理的库连接句柄。
    ConnectionCleaner(amqp_connection_state_t _state) : state(_state) {}
    // 提前退出建连流程也会执行此处的回收。
    ~ConnectionCleaner() {
      // 成功移交后句柄已置空，避免重复销毁。
      if (state) {
        // 释放该状态关联的套接字等资源。
        amqp_destroy_connection(state);
      }
    }
    // call reset() if cleanup is not needed anymore
    // 完整建连成功后由连接对象接手，不再执行作用域清理。
    void reset() {
      state = nullptr;
    }
};

// struct for holding the callback and its tag in the callback list
// 在同一确认通道内按投递序号关联异步等待方。
struct reply_callback_with_tag_t {
  // 对应代理确认帧携带的序号，重建通道后重新计数。
  uint64_t tag;
  // 保存通知发送方传入的结果接收函数。
  reply_callback_t cb;

  // 登记时复制回调，使其能在消息包装对象释放后继续存活。
  reply_callback_with_tag_t(uint64_t _tag, reply_callback_t _cb) : tag(_tag), cb(_cb) {}

  // 允许按帧中的单个序号查找对应回调。
  bool operator==(uint64_t rhs) {
    return tag == rhs;
  }
};

// 按登记顺序保存尚未收到结果的回调，批量确认从头消费。
typedef std::vector<reply_callback_with_tag_t> CallbackList;

// struct for holding the connection state object as well as the exchange
// 连接表项可跨多次重连保留，底层句柄只代表当前这次连接。
struct connection_t {
  // 借用管理器传入的网关上下文。
  CephContext* cct = nullptr;
  // 空句柄表示尚未建成或已断开，后台据此尝试重连。
  amqp_connection_state_t state = nullptr;
  // 保存代理分配的回复队列名副本，随本轮连接释放。
  amqp_bytes_t reply_to_queue = amqp_empty_bytes;
  // 下一个本地确认序号从一开始，仅在登记回调时递增。
  uint64_t delivery_tag = 1;
  // 当前建连或拆除原因，拆除时也传给所有未决回调。
  int status = AMQP_STATUS_OK;
  // 区分正常应答、库异常、服务端异常和本地套接字错误。
  int reply_type = AMQP_RESPONSE_NORMAL;
  // 保存底层库错误、代理应答码或无法解码时的方法号。
  int reply_code = RGW_AMQP_NO_REPLY_CODE;
  // 只记录已发布且成功登记的确认请求，不含尚在发送队列中的消息。
  CallbackList callbacks;
  // 初始即可重试，后台失败后再按固定间隔推迟下次尝试。
  ceph::coarse_real_clock::time_point next_reconnect = ceph::coarse_real_clock::now();
  // 确认发布使用此路由标志，当前建连路径未把外部参数写入它。
  bool mandatory = false;
  // 创建时固定传输方式，重连沿用最初解析的协议。
  const bool use_ssl = false;
  // 保存登录用户名副本以便脱离原地址缓存重连。
  std::string user;
  // 重连时与用户名一起交给代理登录接口。
  std::string password;
  // 关闭验证时同时禁用对端证书和主机名检查。
  bool verify_ssl = true;
  // 可选证书路径由连接持有，不借用调用方的字符串。
  boost::optional<std::string> ca_location;
  // 空闲回收从创建或最近一次出队找到连接时计时。
  utime_t timestamp = ceph_clock_now();

  // 复制登录和证书设置，后续重连不再依赖地址解析器的临时指针。
  connection_t(CephContext* _cct, const amqp_connection_info& info, bool _verify_ssl, boost::optional<const std::string&> _ca_location) :
    cct(_cct), use_ssl(info.ssl), user(info.user), password(info.password), verify_ssl(_verify_ssl), ca_location(_ca_location) {}

  // cleanup of all internal connection resource
  // the object can still remain, and internal connection
  // resources created again on successful reconnection
  // 拆除本次连接并结束已有等待，保留表项中的重连参数。
  void destroy(int s) {
    // 传入值也将作为未决消息的回调结果。
    status = s;
    // 用局部清理器接手旧句柄，退出时才真正释放库状态。
    ConnectionCleaner clean_state(state);
    // 先标记为不可发布，后台下次检查可转入重连。
    state = nullptr;
    // 释放复制的队列名并恢复为空，后续重复清理不再持有旧地址。
    amqp_bytes_free(reply_to_queue);
    reply_to_queue = amqp_empty_bytes;
    // fire all remaining callbacks
    // 逐个结束已登记的等待，不把这些消息重新排队。
    std::for_each(callbacks.begin(), callbacks.end(), [this](auto& cb_tag) {
        // 直接传递拆除方提供的状态，不另行转换为关闭错误。
        cb_tag.cb(status);
        ldout(cct, 20) << "AMQP destroy: invoking callback with tag=" << cb_tag.tag << dendl;
      });
    // 清除已通知的回调，防止新连接的确认再次命中旧请求。
    callbacks.clear();
    // 新确认通道从第一个投递序号重新关联。
    delivery_tag = 1;
  }

  // 这里只检查本地连接句柄，并未探测远端是否仍存活。
  bool is_ok() const {
    return (state != nullptr);
  }

  // dtor also destroys the internals
  // 表项被移除时用关闭错误结束尚未完成的确认。
  ~connection_t() {
    destroy(RGW_AMQP_STATUS_CONNECTION_CLOSED);
  }
};

// convert connection info to string
std::string to_string(const amqp_connection_info& info) {
  std::stringstream ss;
  ss << "connection info:" <<
        "\nHost: " << info.host <<
        "\nPort: " << info.port <<
        "\nUser: " << info.user <<
        "\nPassword: " << info.password <<
        "\nvhost: " << info.vhost <<
        "\nSSL support: " << info.ssl << std::endl;
  return ss.str();
}

// convert reply to error code
// 从不同种类的建连应答中提取可保存的详细状态。
int reply_to_code(const amqp_rpc_reply_t& reply) {
  switch (reply.reply_type) {
    // 无应答和正常应答都没有附加错误码，仍须结合应答类型判断。
    case AMQP_RESPONSE_NONE:
    case AMQP_RESPONSE_NORMAL:
      return RGW_AMQP_NO_REPLY_CODE;
    // 客户端库异常直接保留库返回值。
    case AMQP_RESPONSE_LIBRARY_EXCEPTION:
      return reply.library_error;
    case AMQP_RESPONSE_SERVER_EXCEPTION:
      // 代理提供已解码的关闭信息时优先读取应答码。
      if (reply.reply.decoded) {
        const amqp_connection_close_t* m = (amqp_connection_close_t*)reply.reply.decoded;
        return m->reply_code;
      }
      // 未取得解码内容时退回方法标识。
      return reply.reply.id;
  }
  // 未识别的应答类型不填充额外错误码。
  return RGW_AMQP_NO_REPLY_CODE;
}

// convert reply to string
std::string to_string(const amqp_rpc_reply_t& reply) {
  std::stringstream ss;
  switch (reply.reply_type) {
    case AMQP_RESPONSE_NORMAL:
      return "";
    case AMQP_RESPONSE_NONE:
      return "missing RPC reply type";
    case AMQP_RESPONSE_LIBRARY_EXCEPTION:
      return amqp_error_string2(reply.library_error);
    case AMQP_RESPONSE_SERVER_EXCEPTION:
      {
        switch (reply.reply.id) {
          case AMQP_CONNECTION_CLOSE_METHOD:
            ss << "server connection error: ";
            break;
          case AMQP_CHANNEL_CLOSE_METHOD:
            ss << "server channel error: ";
            break;
          default:
            ss << "server unknown error: ";
            break;
        }
        if (reply.reply.decoded) {
          amqp_connection_close_t* m = (amqp_connection_close_t*)reply.reply.decoded;
          ss << m->reply_code << " text: " << std::string((char*)m->reply_text.bytes, m->reply_text.len);
        }
        return ss.str();
      }
    default:
      ss << "unknown error, method id: " << reply.reply.id;
      return ss.str();
  }
}

// convert status enum to string
std::string to_string(amqp_status_enum s) {
  switch (s) {
    case AMQP_STATUS_OK:
      return "AMQP_STATUS_OK";
    case AMQP_STATUS_NO_MEMORY:
      return "AMQP_STATUS_NO_MEMORY";
    case AMQP_STATUS_BAD_AMQP_DATA:
      return "AMQP_STATUS_BAD_AMQP_DATA";
    case AMQP_STATUS_UNKNOWN_CLASS:
      return "AMQP_STATUS_UNKNOWN_CLASS";
    case AMQP_STATUS_UNKNOWN_METHOD:
      return "AMQP_STATUS_UNKNOWN_METHOD";
    case AMQP_STATUS_HOSTNAME_RESOLUTION_FAILED:
      return "AMQP_STATUS_HOSTNAME_RESOLUTION_FAILED";
    case AMQP_STATUS_INCOMPATIBLE_AMQP_VERSION:
      return "AMQP_STATUS_INCOMPATIBLE_AMQP_VERSION";
    case AMQP_STATUS_CONNECTION_CLOSED:
      return "AMQP_STATUS_CONNECTION_CLOSED";
    case AMQP_STATUS_BAD_URL:
      return "AMQP_STATUS_BAD_URL";
    case AMQP_STATUS_SOCKET_ERROR:
      return "AMQP_STATUS_SOCKET_ERROR";
    case AMQP_STATUS_INVALID_PARAMETER:
      return "AMQP_STATUS_INVALID_PARAMETER";
    case AMQP_STATUS_TABLE_TOO_BIG:
      return "AMQP_STATUS_TABLE_TOO_BIG";
    case AMQP_STATUS_WRONG_METHOD:
      return "AMQP_STATUS_WRONG_METHOD";
    case AMQP_STATUS_TIMEOUT:
      return "AMQP_STATUS_TIMEOUT";
    case AMQP_STATUS_TIMER_FAILURE:
      return "AMQP_STATUS_TIMER_FAILURE";
    case AMQP_STATUS_HEARTBEAT_TIMEOUT:
      return "AMQP_STATUS_HEARTBEAT_TIMEOUT";
    case AMQP_STATUS_UNEXPECTED_STATE:
      return "AMQP_STATUS_UNEXPECTED_STATE";
    case AMQP_STATUS_SOCKET_CLOSED:
      return "AMQP_STATUS_SOCKET_CLOSED";
    case AMQP_STATUS_SOCKET_INUSE:
      return "AMQP_STATUS_SOCKET_INUSE";
    case AMQP_STATUS_BROKER_UNSUPPORTED_SASL_METHOD:
      return "AMQP_STATUS_BROKER_UNSUPPORTED_SASL_METHOD";
#if AMQP_VERSION >= AMQP_VERSION_CODE(0, 8, 0, 0)
    case AMQP_STATUS_UNSUPPORTED:
      return "AMQP_STATUS_UNSUPPORTED";
#endif
    case _AMQP_STATUS_NEXT_VALUE:
      return "AMQP_STATUS_INTERNAL";
    case AMQP_STATUS_TCP_ERROR:
        return "AMQP_STATUS_TCP_ERROR";
    case AMQP_STATUS_TCP_SOCKETLIB_INIT_ERROR:
      return "AMQP_STATUS_TCP_SOCKETLIB_INIT_ERROR";
    case _AMQP_STATUS_TCP_NEXT_VALUE:
      return "AMQP_STATUS_INTERNAL";
    case AMQP_STATUS_SSL_ERROR:
      return "AMQP_STATUS_SSL_ERROR";
    case AMQP_STATUS_SSL_HOSTNAME_VERIFY_FAILED:
      return "AMQP_STATUS_SSL_HOSTNAME_VERIFY_FAILED";
    case AMQP_STATUS_SSL_PEER_VERIFY_FAILED:
      return "AMQP_STATUS_SSL_PEER_VERIFY_FAILED";
    case AMQP_STATUS_SSL_CONNECTION_FAILED:
      return "AMQP_STATUS_SSL_CONNECTION_FAILED";
    case _AMQP_STATUS_SSL_NEXT_VALUE:
      return "AMQP_STATUS_INTERNAL";
#if AMQP_VERSION >= AMQP_VERSION_CODE(0, 11, 0, 0)
    case AMQP_STATUS_SSL_SET_ENGINE_FAILED:
      return "AMQP_STATUS_SSL_SET_ENGINE_FAILED";
#endif
    default:
      return "AMQP_STATUS_UNKNOWN";
  }
}

// TODO: add status_to_string on the connection object to print full status

// convert int status to string - including RGW specific values
std::string status_to_string(int s) {
  switch (s) {
    case RGW_AMQP_STATUS_BROKER_NACK:
      return "RGW_AMQP_STATUS_BROKER_NACK";
    case RGW_AMQP_STATUS_CONNECTION_CLOSED:
      return "RGW_AMQP_STATUS_CONNECTION_CLOSED";
    case RGW_AMQP_STATUS_QUEUE_FULL:
      return "RGW_AMQP_STATUS_QUEUE_FULL";
    case RGW_AMQP_STATUS_MAX_INFLIGHT:
      return "RGW_AMQP_STATUS_MAX_INFLIGHT";
    case RGW_AMQP_STATUS_MANAGER_STOPPED:
      return "RGW_AMQP_STATUS_MANAGER_STOPPED";
    case RGW_AMQP_STATUS_CONN_ALLOC_FAILED:
      return "RGW_AMQP_STATUS_CONN_ALLOC_FAILED";
    case RGW_AMQP_STATUS_SOCKET_ALLOC_FAILED:
      return "RGW_AMQP_STATUS_SOCKET_ALLOC_FAILED";
    case RGW_AMQP_STATUS_SOCKET_OPEN_FAILED:
      return "RGW_AMQP_STATUS_SOCKET_OPEN_FAILED";
    case RGW_AMQP_STATUS_LOGIN_FAILED:
      return "RGW_AMQP_STATUS_LOGIN_FAILED";
    case RGW_AMQP_STATUS_CHANNEL_OPEN_FAILED:
      return "RGW_AMQP_STATUS_CHANNEL_OPEN_FAILED";
    case RGW_AMQP_STATUS_VERIFY_EXCHANGE_FAILED:
      return "RGW_AMQP_STATUS_VERIFY_EXCHANGE_FAILED";
    case RGW_AMQP_STATUS_Q_DECLARE_FAILED:
      return "RGW_AMQP_STATUS_Q_DECLARE_FAILED";
    case RGW_AMQP_STATUS_CONFIRM_DECLARE_FAILED:
      return "RGW_AMQP_STATUS_CONFIRM_DECLARE_FAILED";
    case RGW_AMQP_STATUS_CONSUME_DECLARE_FAILED:
      return "RGW_AMQP_STATUS_CONSUME_DECLARE_FAILED";
    case RGW_AMQP_STATUS_SOCKET_CACERT_FAILED:
      return "RGW_AMQP_STATUS_SOCKET_CACERT_FAILED";
  }
  return to_string((amqp_status_enum)s);
}

// check the result from calls and return if error (=null)
// 空结果按调用点给出的建连阶段记错并返回，由作用域清理器回收状态。
#define RETURN_ON_ERROR(C, S, OK) \
  if (!OK) { \
    C->status = S; \
    return false; \
  }

// in case of RPC calls, getting the RPC reply and return if an error is detected
// 同步调用返回非空后还要查应答，异常时同时保存阶段、类型和详细码。
#define RETURN_ON_REPLY_ERROR(C, ST, S) { \
      const auto reply = amqp_get_rpc_reply(ST); \
      if (reply.reply_type != AMQP_RESPONSE_NORMAL) { \
        C->status = S; \
        C->reply_type = reply.reply_type; \
        C->reply_code = reply_to_code(reply); \
        return false; \
      } \
    }

// 普通发布和交换器检查共用第一条通道。
static const amqp_channel_t CHANNEL_ID = 1;
// 确认发布独占第二条通道的投递序号空间。
static const amqp_channel_t CONFIRMING_CHANNEL_ID = 2;

// utility function to create a connection, when the connection object already exists
// 首次建连与重连共用此流程，所有步骤通过后才发布新句柄。
bool new_state(connection_t* conn, const connection_id_t& conn_id) {
  // state must be null at this point
  // 旧状态必须先拆除，不能直接覆盖仍有回调的连接。
  ceph_assert(!conn->state);
  // reset all status codes
  // 清除上次尝试的失败信息，避免新错误带上旧应答码。
  conn->status = AMQP_STATUS_OK;
  conn->reply_type = AMQP_RESPONSE_NORMAL;
  conn->reply_code = RGW_AMQP_NO_REPLY_CODE;

  // 本轮先分配独立的底层连接状态。
  auto state = amqp_new_connection();
  // 分配失败时尚无资源需要交给清理器。
  if (!state) {
    conn->status = RGW_AMQP_STATUS_CONN_ALLOC_FAILED;
    return false;
  }
  // make sure that the connection state is cleaned up in case of error
  // 从这里起任一提前返回都会销毁未完成的连接。
  ConnectionCleaner state_guard(state);

  // create and open socket
  amqp_socket_t *socket = nullptr;
  // 依首次解析出的协议选择加密或普通套接字。
  if (conn->use_ssl) {
    // 加密分支随后按库版本取得底层证书上下文。
    socket = amqp_ssl_socket_new(state);
#if AMQP_VERSION >= AMQP_VERSION_CODE(0, 10, 0, 1)
    SSL_CTX* ssl_ctx = reinterpret_cast<SSL_CTX*>(amqp_ssl_socket_get_context(socket));
#else
    // taken from https://github.com/alanxz/rabbitmq-c/pull/560
    struct hack {
		  const struct amqp_socket_class_t *klass;
		  SSL_CTX *ctx;
	  };

	  struct hack *h = reinterpret_cast<struct hack*>(socket);
    SSL_CTX* ssl_ctx = h->ctx;
#endif
    // ensure system CA certificates get loaded
    // 加载系统默认证书查找路径，此处未检查返回值。
    SSL_CTX_set_default_verify_paths(ssl_ctx);
  }
  else {
    // 明文连接直接使用普通传输套接字。
    socket = amqp_tcp_socket_new(state);
  }

  // 套接字为空时报告分配失败，前面的加密上下文访问早于此检查。
  if (!socket) {
    conn->status = RGW_AMQP_STATUS_SOCKET_ALLOC_FAILED;
    return false;
  }
  // 仅加密连接需要应用证书验证设置。
  if (conn->use_ssl) {
    // 显式关闭验证时同时跳过对端证书和主机名核验。
    if (!conn->verify_ssl) {
      amqp_ssl_socket_set_verify_peer(socket, 0);
      amqp_ssl_socket_set_verify_hostname(socket, 0);
    }
    // 即使关闭了验证，提供证书路径时仍会尝试加载。
    if (conn->ca_location.has_value()) {
      // 把连接持有的证书路径交给底层库。
      const auto s = amqp_ssl_socket_set_cacert(socket, conn->ca_location.get().c_str());
      // 加载失败保留原始错误码并放弃本次连接。
      if (s != AMQP_STATUS_OK) {
        conn->status = RGW_AMQP_STATUS_SOCKET_CACERT_FAILED;
        conn->reply_code = s;
        return false;
      }
    }
  }
  // 按连接键中的主机和端口打开传输连接。
  const auto s = amqp_socket_open(socket, conn_id.host.c_str(), conn_id.port);
  // 负返回值在登录前就终止流程，标记为套接字错误。
  if (s < 0) {
    conn->status = RGW_AMQP_STATUS_SOCKET_OPEN_FAILED;
    conn->reply_type = RGW_AMQP_RESPONSE_SOCKET_ERROR;
    conn->reply_code = s;
    return false;
  }

  // login to broker
  // 使用保存的凭据登录指定虚拟主机，本次协商不请求心跳。
  const auto reply = amqp_login(state,
      conn_id.vhost.c_str(),
      AMQP_DEFAULT_MAX_CHANNELS,
      AMQP_DEFAULT_FRAME_SIZE,
      0,                        // no heartbeat TODO: add conf
      AMQP_SASL_METHOD_PLAIN,   // TODO: add other types of security
      conn->user.c_str(),
      conn->password.c_str());
  // 登录应答异常时保留类型和详细码，不继续打开通道。
  if (reply.reply_type != AMQP_RESPONSE_NORMAL) {
    conn->status = RGW_AMQP_STATUS_LOGIN_FAILED;
    conn->reply_type = reply.reply_type;
    conn->reply_code = reply_to_code(reply);
    return false;
  }

  // open channels
  {
    // 先建立普通发布通道。
    const auto ok = amqp_channel_open(state, CHANNEL_ID);
    // 分别检查调用结果和代理应答，任一失败都放弃整条连接。
    RETURN_ON_ERROR(conn, RGW_AMQP_STATUS_CHANNEL_OPEN_FAILED, ok);
    RETURN_ON_REPLY_ERROR(conn, state, RGW_AMQP_STATUS_CHANNEL_OPEN_FAILED);
  }
  {
    // 另开确认通道，普通发布不会占用其确认序号。
    const auto ok = amqp_channel_open(state, CONFIRMING_CHANNEL_ID);
    // 确认通道也必须成功建立才会保留连接。
    RETURN_ON_ERROR(conn, RGW_AMQP_STATUS_CHANNEL_OPEN_FAILED, ok);
    RETURN_ON_REPLY_ERROR(conn, state, RGW_AMQP_STATUS_CHANNEL_OPEN_FAILED);
  }
  {
    // 在第二条通道上启用发布确认。
    const auto ok = amqp_confirm_select(state, CONFIRMING_CHANNEL_ID);
    // 代理不接受确认模式时不降级为普通发布。
    RETURN_ON_ERROR(conn, RGW_AMQP_STATUS_CONFIRM_DECLARE_FAILED, ok);
    RETURN_ON_REPLY_ERROR(conn, state, RGW_AMQP_STATUS_CONFIRM_DECLARE_FAILED);
  }

  // verify that the topic exchange is there
  // TODO: make this step optional
  {
    // 被动声明要求目标交换器已经存在，不负责创建交换器。
    const auto ok = amqp_exchange_declare(state,
      CHANNEL_ID,
      amqp_cstring_bytes(conn_id.exchange.c_str()),
      amqp_cstring_bytes("topic"),
      1, // passive - exchange must already exist on broker
      1, // durable
      0, // dont auto-delete
      0, // not internal
      amqp_empty_table);
    // 交换器校验未通过时不再声明回复队列。
    RETURN_ON_ERROR(conn, RGW_AMQP_STATUS_VERIFY_EXCHANGE_FAILED, ok);
    RETURN_ON_REPLY_ERROR(conn, state, RGW_AMQP_STATUS_VERIFY_EXCHANGE_FAILED);
  }
  {
    // create queue for confirmations
    // 让代理分配独占、非持久且自动删除的回复队列。
    const auto queue_ok = amqp_queue_declare(state,
        CHANNEL_ID,         // use the regular channel for this call
        amqp_empty_bytes,   // let broker allocate queue name
        0,                  // not passive - create the queue
        0,                  // not durable
        1,                  // exclusive
        1,                  // auto-delete
        amqp_empty_table    // not args TODO add args from conf: TTL, max length etc.
        );
    // 必须取得有效声明结果才能引用代理返回的队列名。
    RETURN_ON_ERROR(conn, RGW_AMQP_STATUS_Q_DECLARE_FAILED, queue_ok);
    RETURN_ON_REPLY_ERROR(conn, state, RGW_AMQP_STATUS_Q_DECLARE_FAILED);

    // define consumption for connection
    // 在确认通道登记独占消费者，并设置无需客户端再次确认。
    const auto consume_ok = amqp_basic_consume(state,
        CONFIRMING_CHANNEL_ID,
        queue_ok->queue,
        amqp_empty_bytes, // broker will generate consumer tag
        1,                // messages sent from client are never routed back
        1,                // client does not ack thr acks
        1,                // exclusive access to queue
        amqp_empty_table  // no parameters
        );

    // 消费登记及应答都正常后才允许移交连接状态。
    RETURN_ON_ERROR(conn, RGW_AMQP_STATUS_CONSUME_DECLARE_FAILED, consume_ok);
    RETURN_ON_REPLY_ERROR(conn, state, RGW_AMQP_STATUS_CONSUME_DECLARE_FAILED);
    // broker generated consumer_tag could be used to cancel sending of n/acks from broker - not needed

    // 取消失败清理，把底层句柄的销毁责任交给连接表项。
    state_guard.reset();
    conn->state = state;
    // 复制队列名供后续发布属性使用，避免依赖本次应答缓冲区。
    conn->reply_to_queue = amqp_bytes_malloc_dup(queue_ok->queue);
  }
  // 至此后台可以用新句柄尝试发布。
  return true;
}

/// struct used for holding messages in the message queue
// 发送线程和后台线程通过队列交接一份自包含的消息。
struct message_wrapper_t {
  // 保存连接键，出队时连接可能已失效或被回收。
  const connection_id_t conn_id;
  // 主题作为交换器的路由键。
  const std::string topic;
  // 拷贝事件正文，使异步发布不再依赖请求栈。
  const std::string message;
  // 空回调走普通通道，非空回调需要登记确认。
  const reply_callback_t cb;

  // 构造时保留各输入的副本，队列只传递包装对象指针。
  message_wrapper_t(const connection_id_t& _conn_id,
      const std::string& _topic,
      const std::string& _message,
      reply_callback_t _cb) : conn_id(_conn_id), topic(_topic), message(_message), cb(_cb) {}
};

// 连接表独占表项，删除时触发连接析构。
using connection_t_ptr = std::unique_ptr<connection_t>;

// 相同端点和交换器复用表项，包括暂时没有有效句柄的项。
typedef std::unordered_map<connection_id_t, connection_t_ptr, connection_id_hasher> ConnectionList;
// 固定容量队列只保存裸指针，生产者与消费者显式交接删除责任。
typedef boost::lockfree::queue<message_wrapper_t*, boost::lockfree::fixed_sized<true>> MessageQueue;

// macros used inside a loop where an iterator is either incremented or erased
// 保留当前表项时先前移迭代器，再检查下一条连接。
#define INCREMENT_AND_CONTINUE(IT) \
          ++IT; \
          continue;

// 删除时重新持有连接表锁，使用擦除返回的后继并退还一个连接名额。
#define ERASE_AND_CONTINUE(IT,CONTAINER) \
          { \
            std::lock_guard lock(connections_lock); \
            IT=CONTAINER.erase(IT); \
            --connection_count; \
            continue; \
          }

// 请求线程登记连接和排队，后台线程负责发消息、收确认和重连。
class Manager {
public:
  // 上限按连接表项数计算，包含等待重连的项。
  const size_t max_connections;
  // 单条连接可保留的未决确认回调数。
  const size_t max_inflight;
  // 所有连接共用的待发送消息数量上限。
  const size_t max_queue;
  // 从最近使用时间起计算的空闲秒数。
  const size_t max_idle_time;
private:
  // 创建新表项时递增，后台擦除表项时递减。
  std::atomic<size_t> connection_count;
  // 停止标志供提交入口和后台循环共同检查。
  std::atomic<bool> stopped;
  // 单次读取代理帧的等待上限，与单条消息的确认期限无关。
  struct timeval read_timeout;
  // 维护连接键到可重连状态的映射。
  ConnectionList connections;
  // 多个发布调用把包装指针推入此队列，由后台统一取出。
  MessageQueue messages;
  // 累计成功移交到队列的消息数。
  std::atomic<size_t> queued;
  // 累计由后台消费的消息数，包含发送失败的消息。
  std::atomic<size_t> dequeued;
  // 管理器和连接共同借用的上下文须活到线程结束。
  CephContext* const cct;
  // 连接登记、取遍历边界和擦除时持锁，后台查找及回调向量修改并未全程持锁。
  mutable std::mutex connections_lock;
  // 空轮询后的休眠间隔，构造参数以毫秒计。
  const ceph::coarse_real_clock::duration idle_time;
  // 后台重连失败后推迟下一次尝试的固定间隔。
  const ceph::coarse_real_clock::duration reconnect_time;
  // 后台线程持有当前实例地址，析构时必须等待退出。
  std::thread runner;

  // 消费一条已入队的消息，按是否提供回调决定发布方式。
  void publish_internal(message_wrapper_t* message) {
    // 出队即接管指针，任一返回路径都会释放消息包装。
    const std::unique_ptr<message_wrapper_t> msg_owner(message);
    const auto& conn_id = message->conn_id;
    // 根据保存的键重新查表，这里没有取得连接表锁。
    auto conn_it = connections.find(conn_id);
    // 排队期间表项可能已因空闲而被删除。
    if (conn_it == connections.end()) {
      ldout(cct, 1) << "AMQP publish: connection '" << to_string(conn_id) << "' not found" << dendl;
      // 只有请求确认的发送方能收到出队后的关闭错误。
      if (message->cb) {
        message->cb(RGW_AMQP_STATUS_CONNECTION_CLOSED);
      }
      // 查找失败直接丢弃本条消息，不在此处重建表项。
      return;
    }

    auto& conn = conn_it->second;

    // 找到表项即刷新活动时间，即使接下来发现连接不可用。
    conn->timestamp = ceph_clock_now();

    // 句柄已失效时不等待重连，当前消息直接结束。
    if (!conn->is_ok()) {
      // connection had an issue while message was in the queue
      ldout(cct, 1) << "AMQP publish: connection '" << to_string(conn_id) << "' is closed" << dendl;
      // 有等待方时主动返回关闭结果，避免等待不存在的确认帧。
      if (message->cb) {
        message->cb(RGW_AMQP_STATUS_CONNECTION_CLOSED);
      }
      return;
    }

    // 无回调时不登记序号，也不要求消息必须可路由。
    if (message->cb == nullptr) {
      // 使用普通通道发布，交换器来自连接键，路由键取消息主题。
      const auto rc = amqp_basic_publish(conn->state,
        CHANNEL_ID,
        amqp_cstring_bytes(conn_id.exchange.c_str()),
        amqp_cstring_bytes(message->topic.c_str()),
        0, // does not have to be routable
        0, // not immediate
        nullptr, // no properties needed
        amqp_cstring_bytes(message->message.c_str()));
      // 库接受发布即可结束本次处理，未等待代理确认。
      if (rc == AMQP_STATUS_OK) {
        ldout(cct, 20) << "AMQP publish (no callback): OK" << dendl;
        return;
      }
      ldout(cct, 1) << "AMQP publish (no callback): failed with error " << status_to_string(rc) << dendl;
      // an error occurred, close connection
      // it will be retied by the main loop
      // 普通发布失败也拆除共享连接，并通知其上已有的确认等待方。
      conn->destroy(rc);
      return;
    }

    // 确认路径额外携带持久投递模式和回复地址。
    amqp_basic_properties_t props;
    // 标记下方赋值的两个属性，供库编码进消息头。
    props._flags =
      AMQP_BASIC_DELIVERY_MODE_FLAG |
      AMQP_BASIC_REPLY_TO_FLAG;
    // 请求持久投递，实际结果仍须等待代理应答。
    props.delivery_mode = 2; // persistent delivery TODO take from conf
    // 取本轮连接建立时复制的队列名。
    props.reply_to = conn->reply_to_queue;

    // 先向确认通道发布，之后才检查本地回调容量。
    const auto rc = amqp_basic_publish(conn->state,
      CONFIRMING_CHANNEL_ID,
      amqp_cstring_bytes(conn_id.exchange.c_str()),
      amqp_cstring_bytes(message->topic.c_str()),
      // 传入连接当前保存的路由要求，默认值为假。
      conn->mandatory,
      0, // not immediate
      &props,
      amqp_cstring_bytes(message->message.c_str()));

    // 库接受消息后才登记等待代理应答的回调。
    if (rc == AMQP_STATUS_OK) {
      // 容量按当前连接的未决回调数计算。
      auto const q_len = conn->callbacks.size();
      // 只有未满时才分配本地投递序号。
      if (q_len < max_inflight) {
        ldout(cct, 20) << "AMQP publish (with callback, tag=" << conn->delivery_tag << "): OK. Queue has: " << q_len << " callbacks" << dendl;
        // 先用当前序号关联回调，再为下次登记递增。
        conn->callbacks.emplace_back(conn->delivery_tag++, message->cb);
      } else {
        // immediately invoke callback with error
        ldout(cct, 1) << "AMQP publish (with callback): failed with error: callback queue full" << dendl;
        // 此时发布已被接受，超限只报告无法跟踪确认，此分支也未递增序号。
        message->cb(RGW_AMQP_STATUS_MAX_INFLIGHT);
      }
    } else {
      // an error occurred, close connection
      // it will be retied by the main loop
      ldout(cct, 1) << "AMQP publish (with callback): failed with error: " << status_to_string(rc) << dendl;
      // 先用发布错误结束已经登记的其他等待方，留待后台重连。
      conn->destroy(rc);
      // immediately invoke callback with error
      // 当前消息尚未登记，需单独回调一次。
      message->cb(rc);
    }
  }

  // the managers thread:
  // (1) empty the queue of messages to be published
  // (2) loop over all connections and read acks
  // (3) manages deleted connections
  // (4) TODO reconnect on connection errors
  // (5) TODO cleanup timedout callbacks
  // 后台每轮先消费发送队列，再逐连接尝试读一帧。
  void run() noexcept {
    // give the runner thread a name for easier debugging
    ceph_pthread_setname("amqp_manager");

    // 帧存储在各连接间复用，只在本轮读取成功后解释内容。
    amqp_frame_t frame;
    // 停止标志在轮次边界检查，不保证发完队列中的全部消息。
    while (!stopped) {

      // publish all messages in the queue
      // 将已取出的每个指针交给发布函数管理生命周期。
      const auto count = messages.consume_all(std::bind(&Manager::publish_internal, this, std::placeholders::_1));
      // 按消费数量累计，尚未收到确认的消息也已计入。
      dequeued += count;
      ConnectionList::iterator conn_it;
      ConnectionList::const_iterator end_it;
      {
        // thread safe access to the connection list
        // once the iterators are fetched they are guaranteed to remain valid
        // 只在取得遍历边界时与连接登记互斥，网络操作在锁外进行。
        std::lock_guard lock(connections_lock);
        conn_it = connections.begin();
        end_it = connections.end();
      }
      // 记录本轮是否出现非超时读结果，用于决定是否休眠。
      auto incoming_message = false;
      // loop over all connections to read acks
      // 各分支必须前移或删除当前项，避免重复停在同一连接。
      for (;conn_it != end_it;) {

        // 以当前键重建连接，表项本身保留登录参数和回调列表。
        const auto& conn_id = conn_it->first;
        auto& conn = conn_it->second;

        // 最近使用时间按秒比较，超过空闲阈值时先回收，不再尝试重连。
        if(conn->timestamp.sec() + max_idle_time < ceph_clock_now()) {
          ldout(cct, 20) << "AMQP run: Time for deleting a connection due to idle behaviour: " << ceph_clock_now() << dendl;
          // 宏内持锁删除表项并更新计数，析构会结束已登记的回调。
          ERASE_AND_CONTINUE(conn_it, connections);
        }

        // try to reconnect the connection if it has an error
        // 没有底层句柄的表项仅参与重连检查。
        if (!conn->is_ok()) {
          const auto now = ceph::coarse_real_clock::now();
          // 未到重试时刻就跳过该项，避免连续拨号。
          if (now >= conn->next_reconnect) {
            // pointers are used temporarily inside the amqp_connection_info object
            // as read-only values, hence the assignment, and const_cast are safe here
            ldout(cct, 20) << "AMQP run: retry connection" << dendl;
            // 复用原连接设置重新握手，不重发此前失败的消息。
            if (!new_state(conn.get(), conn_id)) {
              ldout(cct, 10) << "AMQP run: connection '" << to_string(conn_id) << "' retry failed. error: " <<
                status_to_string(conn->status) << " (" << conn->reply_code << ")"  << dendl;
              // TODO: add error counter for failed retries
              // TODO: add exponential backoff for retries
              // 失败后从本轮取到的时间起推迟固定间隔。
              conn->next_reconnect = now + reconnect_time;
            } else {
              ldout(cct, 10) << "AMQP run: connection '" << to_string(conn_id) << "' retry successful" << dendl;
            }
          }
          // 即使本轮重连成功也到下一轮才读取确认。
          INCREMENT_AND_CONTINUE(conn_it);
        }

        // 每条有效连接只等待一个短读周期，避免长期占用管理线程。
        const auto rc = amqp_simple_wait_frame_noblock(conn->state, &frame, &read_timeout);

        // 读超时仅表示本轮无帧，不会使某条消息的确认超时。
        if (rc == AMQP_STATUS_TIMEOUT) {
          // TODO mark connection as idle
          INCREMENT_AND_CONTINUE(conn_it);
        }

        // this is just to prevent spinning idle, does not indicate that a message
        // was successfully processed or not
        // 读错误也会阻止本轮进入空闲休眠。
        incoming_message = true;

        // check if error occurred that require reopening the connection
        // 非超时读错使当前句柄失效。
        if (rc != AMQP_STATUS_OK) {
          // an error occurred, close connection
          // it will be retied by the main loop
          ldout(cct, 1) << "AMQP run: connection read error: " << status_to_string(rc) << dendl;
          // 把读错误传给未决回调，保留表项供后续重连。
          conn->destroy(rc);
          INCREMENT_AND_CONTINUE(conn_it);
        }

        // 只有方法帧才进入确认和关闭分派。
        if (frame.frame_type != AMQP_FRAME_METHOD) {
          ldout(cct, 10) << "AMQP run: ignoring non n/ack messages. frame type: "
            << unsigned(frame.frame_type) << dendl;
          // handler is for publish confirmation only - handle only method frames
          INCREMENT_AND_CONTINUE(conn_it);
        }

        // 投递序号在当前连接的回调表中查找。
        uint64_t tag;
        // 批量标志决定是否同时结束较早的未决项。
        bool multiple;
        // 本帧覆盖的回调共用同一个结果。
        int result;

        // 按方法分派，只有确认、否认和拒绝会继续查找投递序号。
        switch (frame.payload.method.id) {
          // 代理的 ACK 确认发布，不代表下游消费者已处理事件。
          case AMQP_BASIC_ACK_METHOD:
            {
              result = AMQP_STATUS_OK;
              // 从已解码的确认方法取得序号及批量标志。
              const auto ack = (amqp_basic_ack_t*)frame.payload.method.decoded;
              ceph_assert(ack);
              tag = ack->delivery_tag;
              multiple = ack->multiple;
              break;
            }
          // 否认使用网关错误码，同样支持批量结束。
          case AMQP_BASIC_NACK_METHOD:
            {
              result = RGW_AMQP_STATUS_BROKER_NACK;
              // 读取否认覆盖的最后一个序号及范围标志。
              const auto nack = (amqp_basic_nack_t*)frame.payload.method.decoded;
              ceph_assert(nack);
              tag = nack->delivery_tag;
              multiple = nack->multiple;
              break;
            }
          // 拒绝复用否认错误码，但只作用于指定的单项。
          case AMQP_BASIC_REJECT_METHOD:
            {
              result = RGW_AMQP_STATUS_BROKER_NACK;
              const auto reject = (amqp_basic_reject_t*)frame.payload.method.decoded;
              tag = reject->delivery_tag;
              multiple = false;
              break;
            }
          // 代理关闭连接或通道时都拆除整条连接。
          case AMQP_CONNECTION_CLOSE_METHOD:
            // TODO on channel close, no need to reopen the connection
          case AMQP_CHANNEL_CLOSE_METHOD:
            {
              // other side closed the connection, no need to continue
              ldout(cct, 10) << "AMQP run: connection was closed by broker" << dendl;
              // 此处沿用成功读帧的返回值，未决回调收到的是该值而非关闭错误码。
              conn->destroy(rc);
              INCREMENT_AND_CONTINUE(conn_it);
            }
          // 不可路由返回帧只记日志，不移除回调，也不通知等待方失败。
          case AMQP_BASIC_RETURN_METHOD:
            // message was not delivered, returned to sender
            ldout(cct, 10) << "AMQP run: message was not routable" << dendl;
            INCREMENT_AND_CONTINUE(conn_it);
            break;
          // 其他方法不改变未决确认列表。
          default:
            // unexpected method
            ldout(cct, 10) << "AMQP run: unexpected message" << dendl;
            INCREMENT_AND_CONTINUE(conn_it);
        }

        // 按投递序号定位回调，批量应答也要求末端序号仍在表中。
        const auto tag_it = std::find(conn->callbacks.begin(), conn->callbacks.end(), tag);
        // 未找到精确序号时整帧跳过，已移除的回调不会再次执行。
        if (tag_it != conn->callbacks.end()) {
          // 批量标志表示从最早未决项处理到当前序号为止。
          if (multiple) {
            // n/ack all up to (and including) the tag
            ldout(cct, 20) << "AMQP run: multiple n/acks received with tag=" << tag << " and result=" << result << dendl;
            // 从尚未被单独确认的第一项开始。
            auto it = conn->callbacks.begin();
            // 只消费序号不大于上界的前缀，保留后续发布的等待项。
            while (it != conn->callbacks.end() && it->tag <= tag) {
              ldout(cct, 20) << "AMQP run: invoking callback with tag=" << it->tag << dendl;
              // 先通知当前等待方，再移除其登记。
              it->cb(result);
              // 擦除后继续使用返回的后继，避免沿用失效的向量迭代器。
              it = conn->callbacks.erase(it);
            }
          } else {
            // n/ack a specific tag
            ldout(cct, 20) << "AMQP run: n/ack received, invoking callback with tag=" << tag << " and result=" << result << dendl;
            // 单项应答可越过更早的未决请求，直接通知匹配项。
            tag_it->cb(result);
            // 移除已触发项，后续批量确认只会遍历剩余回调。
            conn->callbacks.erase(tag_it);
          }
        } else {
          ldout(cct, 10) << "AMQP run: unsolicited n/ack received with tag=" << tag << dendl;
        }
        // just increment the iterator
        // 当前帧处理完毕后继续轮询下一条连接。
        ++conn_it;
      }
      // if no messages were received or published, sleep for 100ms
      // 既没消费消息也没得到非超时读结果时才休眠。
      if (count == 0 && !incoming_message) {
        // 休眠期间新入队的消息要等后台再次轮询。
        std::this_thread::sleep_for(idle_time);
      }
    }
  }

  // used in the dtor for message cleanup
  // 停机时直接删除未出队的消息，不执行其中的回调。
  static void delete_message(const message_wrapper_t* message) {
    delete message;
  }

public:
  // 创建固定容量的发送队列，并在成员初始化期间启动后台线程。
  Manager(size_t _max_connections,
      size_t _max_inflight,
      size_t _max_queue,
      long _usec_timeout,
      unsigned idle_time_ms,
      unsigned reconnect_time_ms,
      CephContext* _cct) :
    max_connections(_max_connections),
    max_inflight(_max_inflight),
    max_queue(_max_queue),
    // 空闲回收阈值固定为三十秒，区别于空轮询的休眠时长。
    max_idle_time(30),
    connection_count(0),
    stopped(false),
    // 秒字段置零，传入的单次读等待时间以微秒计。
    read_timeout{0, _usec_timeout},
    // 按连接上限预分配哈希桶，减少插入导致的重新散列。
    connections(_max_connections),
    // 发送队列按消息条数限制容量。
    messages(max_queue),
    queued(0),
    dequeued(0),
    cct(_cct),
    // 空转休眠和重连间隔均由毫秒转换为时钟时长。
    idle_time(std::chrono::milliseconds(idle_time_ms)),
    reconnect_time(std::chrono::milliseconds(reconnect_time_ms)),
    // 线程以当前对象为入口，构造函数体执行前已经启动。
    runner(&Manager::run, this) {
      // The hashmap has "max connections" as the initial number of buckets,
      // and allows for 10 collisions per bucket before rehash.
      // This is to prevent rehashing so that iterators are not invalidated
      // when a new connection is added.
      // 调高装载因子减少重新散列，不能替代对并发访问的同步。
      connections.max_load_factor(10.0);
  }

  // non copyable
  // 管理器绑定自身线程和队列，禁止复制或赋值。
  Manager(const Manager&) = delete;
  const Manager& operator=(const Manager&) = delete;

  // stop the main thread
  // 请求后台停止，线程真正退出由析构时的等待确认。
  void stop() {
    stopped = true;
  }

  // connect to a broker, or reuse an existing connection if already connected
  // 为端点登记或复用连接，返回值只表示是否取得表项。
  bool connect(connection_id_t& id, const std::string& url, const std::string& exchange, bool mandatory_delivery, bool verify_ssl,
        boost::optional<const std::string&> ca_location) {
    // 停止后拒绝建立新表项。
    if (stopped) {
      ldout(cct, 1) << "AMQP connect: manager is stopped" << dendl;
      return false;
    }

    amqp_connection_info info;
    // cache the URL so that parsing could happen in-place
    // 复制含结束符的可写地址，解析器会原地拆分并借用其中的字符。
    std::vector<char> url_cache(url.c_str(), url.c_str()+url.size()+1);
    // 从地址提取主机、虚拟主机、凭据和传输方式。
    const auto retcode = amqp_parse_url(url_cache.data(), &info);
    // 解析失败不会占用连接名额，也不会安排重连。
    if (AMQP_STATUS_OK != retcode) {
      ldout(cct, 1) << "AMQP connect: URL parsing failed. error: " << retcode << dendl;
      return false;
    }
    // 复制连接键并附加交换器，凭据与验证选项不参与键比较。
    connection_id_t tmp_id(info, exchange);

    // 持锁串行化查重、容量检查和插入，首次网络握手也在这段锁内。
    std::lock_guard lock(connections_lock);
    // 先查已有项，达到连接上限时仍可复用。
    const auto it = connections.find(tmp_id);
    // 即使旧项正在等待重连也直接复用，不用本次参数更新凭据或证书。
    if (it != connections.end()) {
      // connection found - return even if non-ok
      ldout(cct, 20) << "AMQP connect: connection found" << dendl;
      // 把表内保存的键返回给后续发布调用。
      id = it->first;
      return true;
    }

    // connection not found, creating a new one
    // 表项数已达上限时立即失败，不插入占位记录。
    if (connection_count >= max_connections) {
      ldout(cct, 1) << "AMQP connect: max connections exceeded" << dendl;
      return false;
    }
    // if error occurred during creation the creation will be retried in the main thread
    // 先占一个名额，初次握手失败的项也计入上限。
    ++connection_count;
    // 保存登录及证书设置，此处没有将 mandatory_delivery 赋给连接。
    auto conn = std::make_unique<connection_t>(cct, info, verify_ssl, ca_location);
    // 同步尝试建立首个句柄，失败后仍继续登记表项。
    if (new_state(conn.get(), tmp_id)) {
        ldout(cct, 10) << "AMQP connect: new connection is created. Total connections: " << connection_count << dendl;
    } else {
        ldout(cct, 1) << "AMQP connect: new connection '" << to_string(tmp_id) << "' is created. but state creation failed (will retry). error: " <<
            status_to_string(conn->status) << " (" << conn->reply_code << ")"  << dendl;
    }
    // 将连接所有权交给管理器，后台可据空句柄识别重连需求。
    connections.emplace(tmp_id, std::move(conn));
    // 输出独立的连接键，调用者无需持有表内对象。
    id = std::move(tmp_id);
    // 即使本轮没有可用句柄，登记完成也返回真。
    return true;
  }

  // TODO publish with confirm is needed in "none" case as well, cb should be invoked publish is ok (no ack)
  // 普通发送只尝试本地入队，不等待后台查表或发送。
  int publish(const connection_id_t& conn_id,
    const std::string& topic,
    const std::string& message) {
    // 已停止时直接返回错误，不再分配消息。
    if (stopped) {
      ldout(cct, 1) << "AMQP publish: manager is not running" << dendl;
      return RGW_AMQP_STATUS_MANAGER_STOPPED;
    }
    // 空回调指示后台使用普通通道。
    auto wrapper = std::make_unique<message_wrapper_t>(conn_id, topic, message, nullptr);
    // 只有队列接受指针后才交出包装对象的删除责任。
    if (messages.push(wrapper.get())) {
      // 后台消费或停机清理负责删除，当前指针解除所有权。
      std::ignore = wrapper.release();
      // 仅成功入队才增加累计值。
      ++queued;
      return AMQP_STATUS_OK;
    }
    ldout(cct, 1) << "AMQP publish: queue is full" << dendl;
    // 队列已满时局部指针自动销毁消息，调用方同步取得错误。
    return RGW_AMQP_STATUS_QUEUE_FULL;
  }

  // 确认发送把回调随消息排队，入队结果与最终确认分开传递。
  int publish_with_confirm(const connection_id_t& conn_id,
    const std::string& topic,
    const std::string& message,
    reply_callback_t cb) {
    // 停止时不会登记回调，等待方须自行处理同步错误。
    if (stopped) {
      ldout(cct, 1) << "AMQP publish_with_confirm: manager is not running" << dendl;
      return RGW_AMQP_STATUS_MANAGER_STOPPED;
    }
    // 将回调复制进消息，出队后才可能转入连接的确认列表。
    auto wrapper = std::make_unique<message_wrapper_t>(conn_id, topic, message, cb);
    // 队列接受消息后由后台决定是否能实际发送。
    if (messages.push(wrapper.get())) {
      // 成功移交指针后本地不再销毁消息。
      std::ignore = wrapper.release();
      ++queued;
      // 返回零仅表示排队成功，上层仍需等待回调结果。
      return AMQP_STATUS_OK;
    }
    ldout(cct, 1) << "AMQP publish_with_confirm: queue is full" << dendl;
    // 入队失败没有后台回调，上层须直接结束本次等待。
    return RGW_AMQP_STATUS_QUEUE_FULL;
  }

  // dtor wait for thread to stop
  // then connection are cleaned-up
  // 先停止消费线程，再回收尚未发送的包装对象和连接表。
  ~Manager() {
    // 阻止后台开启下一轮处理。
    stopped = true;
    // 等到后台不再访问队列和连接，才能在当前线程清理。
    runner.join();
    // 未出队消息只删除，已登记的回调由随后析构的连接另行结束。
    messages.consume_all(delete_message);
  }

  // get the number of connections
  size_t get_connection_count() const {
    return connection_count;
  }

  // get the number of in-flight messages
  size_t get_inflight() const {
    size_t sum = 0;
    std::lock_guard lock(connections_lock);
    std::for_each(connections.begin(), connections.end(), [&sum](auto& conn_pair) {
        // concurrent access to the callback vector is safe without locking
        sum += conn_pair.second->callbacks.size();
      });
    return sum;
  }

  // running counter of the queued messages
  size_t get_queued() const {
    return queued;
  }

  // running counter of the dequeued messages
  size_t get_dequeued() const {
    return dequeued;
  }
};

// singleton manager
// note that the manager itself is not a singleton, and multiple instances may co-exist
// 全局入口共用此实例，空指针表示尚未初始化或已经关闭。
static Manager* s_manager = nullptr;
// 读锁让多个连接和发布调用并行，写锁排斥这些调用以创建或销毁实例。
static std::shared_mutex s_manager_mutex;

// 默认允许登记的连接数，包含暂时断开的连接。
static const size_t MAX_CONNECTIONS_DEFAULT = 256;
// 每条连接默认可保留的确认回调数。
static const size_t MAX_INFLIGHT_DEFAULT = 8192;
// 所有连接共用的默认发送队列容量。
static const size_t MAX_QUEUE_DEFAULT = 8192;
// 每次轮询一条连接最多等一百微秒。
static const long READ_TIMEOUT_USEC = 100;
// 无消息活动时休眠一百毫秒。
static const unsigned IDLE_TIME_MS = 100;
// 后台重连失败后间隔一百毫秒重试。
static const unsigned RECONNECT_TIME_MS = 100;

// 创建共享管理器并启动消息处理线程。
bool init(CephContext* cct) {
  // 独占锁覆盖判空和发布指针，避免并发初始化两个管理器。
  std::unique_lock lock(s_manager_mutex);
  // 重复初始化返回假，不替换正在运行的实例。
  if (s_manager) {
    return false;
  }
  // TODO: take conf from CephContext
  // 使用固定容量与三种等待时长，网关上下文由外部持有。
  s_manager = new Manager(MAX_CONNECTIONS_DEFAULT, MAX_INFLIGHT_DEFAULT, MAX_QUEUE_DEFAULT,
      READ_TIMEOUT_USEC, IDLE_TIME_MS, RECONNECT_TIME_MS, cct);
  return true;
}

// 关闭全局发布入口并等待后台资源回收。
void shutdown() {
  // 等待持读锁的连接和入队调用结束，销毁期间禁止新调用取得实例。
  std::unique_lock lock(s_manager_mutex);
  // 析构会等待后台退出并释放连接，整个过程仍持写锁。
  delete s_manager;
  // 清除已释放的地址，后续发布可据此返回停止错误。
  s_manager = nullptr;
}

// 通过共享管理器将通知端点转换为可复用的连接标识。
bool connect(connection_id_t& conn_id, const std::string& url, const std::string& exchange, bool mandatory_delivery, bool verify_ssl,
        boost::optional<const std::string&> ca_location) {
  // 读锁覆盖整个建连调用，内部再取连接表锁。
  std::shared_lock lock(s_manager_mutex);
  // 管理器不存在时无法登记地址。
  if (!s_manager) return false;
  // 传递端点和验证选项，是否复用由内部连接键决定。
  return s_manager->connect(conn_id, url, exchange, mandatory_delivery, verify_ssl, ca_location);
}

// 提交通知事件，无确认模式只向发送方报告入队状态。
int publish(const connection_id_t& conn_id,
    const std::string& topic,
    const std::string& message) {
  // 共享锁保证提交期间管理器不会被关闭。
  std::shared_lock lock(s_manager_mutex);
  // 无管理器时直接报告停止，消息不会进入队列。
  if (!s_manager) return RGW_AMQP_STATUS_MANAGER_STOPPED;
  // 将本地队列是否接收的结果原样返回。
  return s_manager->publish(conn_id, topic, message);
}

// 为需要代理确认的通知提交事件及等待方回调。
int publish_with_confirm(const connection_id_t& conn_id,
    const std::string& topic,
    const std::string& message,
    reply_callback_t cb) {
  // 读锁仅覆盖提交，等待代理确认发生在调用返回之后。
  std::shared_lock lock(s_manager_mutex);
  // 缺少管理器时同步报错，不会有后续回调。
  if (!s_manager) return RGW_AMQP_STATUS_MANAGER_STOPPED;
  // 返回入队状态，确认结果由传入的回调另行交付。
  return s_manager->publish_with_confirm(conn_id, topic, message, cb);
}

size_t get_connection_count() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return 0;
  return s_manager->get_connection_count();
}

size_t get_inflight() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return 0;
  return s_manager->get_inflight();
}

size_t get_queued() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return 0;
  return s_manager->get_queued();
}

size_t get_dequeued() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return 0;
  return s_manager->get_dequeued();
}

size_t get_max_connections() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return MAX_CONNECTIONS_DEFAULT;
  return s_manager->max_connections;
}

size_t get_max_inflight() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return MAX_INFLIGHT_DEFAULT;
  return s_manager->max_inflight;
}

size_t get_max_queue() {
  std::shared_lock lock(s_manager_mutex);
  if (!s_manager) return MAX_QUEUE_DEFAULT;
  return s_manager->max_queue;
}

} // namespace amqp

