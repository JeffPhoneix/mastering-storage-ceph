// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/HttpClient.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ReadResult.h"
#include "librbd/migration/Utils.h"
#include <boost/asio/buffer.hpp>
#include <boost/asio/post.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/read.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast/core.hpp>
#include <boost/beast/http/read.hpp>
#include <boost/lexical_cast.hpp>
#include <deque>

namespace librbd {
namespace migration {

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::HttpClient::" \
                           << "HttpSession " << this << " " << __func__ \
                           << ": "

/**
 * boost::beast utilizes non-inheriting template classes for handling plain vs
 * encrypted TCP streams. Utilize a base-class for handling the majority of the
 * logic for handling connecting, disconnecting, reseting, and sending requests.
 */

// 明文和加密会话共用收发队列，所有状态迁移都在客户端串行执行器上进行。
template <typename I>
template <typename D>
class HttpClient<I>::HttpSession : public HttpSessionInterface {
public:
  // 启动首次连接，打开回调沿解析和连接步骤传递。
  void init(Context* on_finish) override {
    ceph_assert(m_http_client->m_strand.running_in_this_thread());

    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 只有尚未初始化的会话可从这里进入首次连接。
    ceph_assert(m_state == STATE_UNINITIALIZED);
    m_state = STATE_CONNECTING;

    // 先异步解析主机和端口，得到候选地址后才建立连接。
    resolve_host(on_finish);
  }

  // 记录唯一的关闭等待者，按当前连接阶段决定何时断开。
  void shut_down(Context* on_finish) override {
    ceph_assert(m_http_client->m_strand.running_in_this_thread());

    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 关闭需要有效回调，不能覆盖已有等待者。
    ceph_assert(on_finish != nullptr);
    ceph_assert(m_on_shutdown == nullptr);
    m_on_shutdown = on_finish;

    // 保存旧阶段再标记关闭，使随后进入的请求立即被拒绝。
    auto current_state = m_state;
    m_state = STATE_SHUTTING_DOWN;

    // 尚无可用连接时直接通知，无需进行协议断开。
    if (current_state == STATE_UNINITIALIZED) {
      // never initialized or resolve/connect failed
      on_finish->complete(0);
      return;
    // 正在连接或重置时留给状态迁移路径继续收尾。
    } else if (current_state != STATE_READY) {
      // delay shutdown until current state transition completes
      return;
    }

    // 就绪连接先走具体协议的断开步骤，再处理底层套接字。
    disconnect(new LambdaContext([this](int r) { handle_shut_down(r); }));
  }

  // 接纳新工作，串行检查连接状态和发送队首。
  void issue(std::shared_ptr<Work>&& work) override {
    ceph_assert(m_http_client->m_strand.running_in_this_thread());

    auto cct = m_http_client->m_cct;
    ldout(cct, 20) << "work=" << work.get() << dendl;

    // 关闭开始后不再入队，直接把关闭错误交给该请求。
    if (is_shutdown()) {
      lderr(cct) << "cannot issue HTTP request, client is shutdown"
                 << dendl;
      work->complete(-ESHUTDOWN, {});
      return;
    }

    // 入队前记录队列是否为空，避免为已在写的队首重复发起写入。
    bool first_issue = m_issue_queue.empty();
    m_issue_queue.emplace_back(work);
    // 连接就绪且本项成为首项时才主动启动发送。
    if (m_state == STATE_READY && first_issue) {
      ldout(cct, 20) << "sending http request: work=" << work.get() << dendl;
      finalize_issue(std::move(work));
    // 连接不可用时保留请求，由第一个入队者重新触发解析。
    } else if (m_state == STATE_UNINITIALIZED) {
      ldout(cct, 20) << "resetting HTTP session: work=" << work.get() << dendl;
      m_state = STATE_RESET_CONNECTING;
      // 内部重连不携带首次打开回调，结果由排队请求接收。
      resolve_host(nullptr);
    } else {
      ldout(cct, 20) << "queueing HTTP request: work=" << work.get() << dendl;
    }
  }

  // 在发起实际写入前登记一次在途操作。
  void finalize_issue(std::shared_ptr<Work>&& work) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 20) << "work=" << work.get() << dendl;

    // 此计数跟踪异步读写回调，等待响应的队列长度另计。
    ++m_in_flight_requests;
    // 按派生会话的流类型选择明文或加密写入。
    (*work)(derived().stream());
  }

  // 写完成后决定保留重发、失败通知或转入接收队列。
  void handle_issue(boost::system::error_code ec,
                    std::shared_ptr<Work>&& work) override {
    ceph_assert(m_http_client->m_strand.running_in_this_thread());

    auto cct = m_http_client->m_cct;
    ldout(cct, 20) << "work=" << work.get() << ", ec=" << ec.what() << dendl;

    // 先归还本次写的在途计数，最后返回的回调才可启动重置。
    ceph_assert(m_in_flight_requests > 0);
    --m_in_flight_requests;
    // 若另一方向已要求重置，保留发送队首供新连接重发。
    if (maybe_finalize_reset()) {
      // previous request is attempting reset to this request will be resent
      return;
    }

    // 正常写回调与发送队首对应，先出队再决定去向。
    ceph_assert(!m_issue_queue.empty());
    m_issue_queue.pop_front();

    // 关闭优先于写入结果，该请求不再进入响应队列。
    if (is_shutdown()) {
      lderr(cct) << "client shutdown during in-flight request" << dendl;
      work->complete(-ESHUTDOWN, {});

      // 检查其他在途回调是否也已退出。
      maybe_finalize_shutdown();
      return;
    }

    // 写失败后需要恢复连接，但只有部分错误保留当前请求。
    if (ec) {
      // 描述符失效、断流、中止或消息不完整时允许重发。
      if (ec == boost::asio::error::bad_descriptor ||
          ec == boost::asio::error::broken_pipe ||
          ec == boost::asio::error::connection_reset ||
          ec == boost::asio::error::operation_aborted ||
          ec == boost::asio::ssl::error::stream_truncated ||
          ec == boost::beast::http::error::end_of_stream ||
          ec == boost::beast::http::error::partial_message) {
        ldout(cct, 5) << "remote peer stream closed, retrying request" << dendl;
        // 放回队首以保持与后续尚未发送请求的相对顺序。
        m_issue_queue.push_front(work);
      // 超时只失败本项，重置完成后不会再次发送它。
      } else if (ec == boost::beast::error::timeout) {
        lderr(cct) << "timed-out while issuing request" << dendl;
        work->complete(-ETIMEDOUT, {});
      } else {
        lderr(cct) << "failed to issue request: " << ec.message() << dendl;
        // 其他写错误直接转成负错误值交给调用方。
        work->complete(-ec.value(), {});
      }

      // attempt to recover the connection
      // 即使本项已失败，仍要为剩余工作恢复连接。
      reset();
      return;
    }

    // 写成功只表示可以按发送顺序等待响应。
    bool first_receive = m_receive_queue.empty();
    m_receive_queue.push_back(work);
    // 仅首个待响应项启动读取，后续项共用同一解析缓冲。
    if (first_receive) {
      receive(std::move(work));
    }

    // TODO disable pipelining for non-idempotent requests

    // pipeline the next request into the stream
    // 无需等待当前响应就可发送下一项，同一方向只启动一次写。
    if (!m_issue_queue.empty()) {
      work = m_issue_queue.front();
      ldout(cct, 20) << "sending http request: work=" << work.get() << dendl;
      finalize_issue(std::move(work));
    }
  }

protected:
  // 借用持有会话的客户端来访问串行执行器和地址信息。
  HttpClient* m_http_client;

  // 将解析回调绑定到与套接字相同的执行队列。
  HttpSession(HttpClient* http_client)
    : m_http_client(http_client), m_resolver(http_client->m_strand) {
  }

  // 派生类负责把候选地址转换成可收发的连接。
  virtual void connect(boost::asio::ip::tcp::resolver::results_type results,
                       Context* on_finish) = 0;
  // 先完成协议层断开，再由公共逻辑关闭底层连接。
  virtual void disconnect(Context* on_finish) = 0;
  // 重连前按传输类型决定是否重建流。
  virtual void reset_stream() = 0;

  // 直接关闭最底层套接字，不向调用方传播关闭错误。
  void close_socket() {
    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << dendl;

    boost::system::error_code ec;
    derived().stream().lowest_layer().close(ec);
  }

private:
  // 区分首次打开、可用连接、重试期间的三个阶段以及关闭过程。
  enum State {
    // 尚未连接或上次解析、连接失败。
    STATE_UNINITIALIZED,
    // 首次连接携带打开回调。
    STATE_CONNECTING,
    // 允许发送队首并接收已发请求的响应。
    STATE_READY,
    // 等待旧连接上的异步读写回调退出。
    STATE_RESET_PENDING,
    // 正在断开旧流，队列已整理为重发顺序。
    STATE_RESET_DISCONNECTING,
    // 正在为积压请求重新解析或连接。
    STATE_RESET_CONNECTING,
    // 已拒绝新请求，等待现有操作收尾。
    STATE_SHUTTING_DOWN,
    // 关闭完成时传给状态迁移函数的目标值。
    STATE_SHUTDOWN,
  };

  // 只有串行执行器中的会话操作可推进当前阶段。
  State m_state = STATE_UNINITIALIZED;
  // 首次连接和重连共用地址解析器。
  boost::asio::ip::tcp::resolver m_resolver;

  // 保存延迟完成的关闭回调，空值表示尚未请求关闭。
  Context* m_on_shutdown = nullptr;

  // 已启动但未返回的读写次数，归零才可重排请求或结束关闭。
  uint64_t m_in_flight_requests = 0;
  // 队首包含正在写入的项，直到写回调正常出队。
  std::deque<std::shared_ptr<Work>> m_issue_queue;
  // 按写完顺序保存待响应项，首项对应当前读操作。
  std::deque<std::shared_ptr<Work>> m_receive_queue;

  // 留存解析当前响应后多读的字节，重置时丢弃。
  boost::beast::flat_buffer m_buffer;
  // HEAD 专用解析器只消费响应头。
  std::optional<boost::beast::http::parser<false, EmptyBody>> m_header_parser;
  // 普通响应解析器接收字符串正文，也承接转换后的头部。
  std::optional<boost::beast::http::parser<false, StringBody>> m_parser;

  // 通过模板派生类型选择具体流，避免混用两套套接字接口。
  D& derived() {
    return static_cast<D&>(*this);
  }

  // 异步解析资源主机，空回调标识内部重连。
  void resolve_host(Context* on_finish) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 解析器使用地址中的主机和端口，回调继续携带首次打开等待者。
    m_resolver.async_resolve(
      m_http_client->m_url_spec.host, m_http_client->m_url_spec.port,
      [this, on_finish](boost::system::error_code ec, auto results) {
          handle_resolve_host(ec, results, on_finish); });
  }

  // 将解析失败映射为上层错误，成功则交给具体传输实现。
  void handle_resolve_host(
      boost::system::error_code ec,
      boost::asio::ip::tcp::resolver::results_type results,
      Context* on_finish) {
    auto cct = m_http_client->m_cct;
    // 未单独映射的错误沿用底层错误值的负数。
    int r = -ec.value();
    ldout(cct, 15) << "r=" << r << dendl;

    if (ec) {
      // 主机不存在返回未找到，临时解析失败则提示可重试。
      if (ec == boost::asio::error::host_not_found) {
        r = -ENOENT;
      } else if (ec == boost::asio::error::host_not_found_try_again) {
        // TODO: add retry throttle
        // 此处分发可重试错误，不在解析回调中循环重试。
        r = -EAGAIN;
      }

      lderr(cct) << "failed to resolve host '"
                 << m_http_client->m_url_spec.host << "': "
                 << cpp_strerror(r) << dendl;
      // 退回未初始化状态，由状态机区分首次失败和重连失败。
      advance_state(STATE_UNINITIALIZED, r, on_finish);
      return;
    }

    // 传入全部候选地址，连接结果统一回到公共状态机。
    connect(results, new LambdaContext([this, on_finish](int r) {
      handle_connect(r, on_finish); }));
  }

  // 在传输层确认连接结果后决定能否发送请求。
  void handle_connect(int r, Context* on_finish) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << "r=" << r << dendl;

    // 连接失败退回未初始化，后续新工作可以再次触发连接。
    if (r < 0) {
      lderr(cct) << "failed to connect to host '"
                 << m_http_client->m_url_spec.host << "': "
                 << cpp_strerror(r) << dendl;
      advance_state(STATE_UNINITIALIZED, r, on_finish);
      return;
    }

    // 加密会话到达这里时也已完成握手。
    advance_state(STATE_READY, 0, on_finish);
  }

  // 协议断开结束后继续清理套接字。
  void handle_shut_down(int r) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << "r=" << r << dendl;

    // 断开失败只记录，仍要推进关闭，避免遗留等待者。
    if (r < 0) {
      lderr(cct) << "failed to disconnect stream: " << cpp_strerror(r)
                 << dendl;
    }

    // cancel all in-flight send/receives (if any)
    // 尝试终止双向收发，让未返回的操作进入回调。
    shutdown_socket();

    // 没有在途操作时可在这里直接结算关闭。
    maybe_finalize_shutdown();
  }

  // 只有最后一个在途操作退出后才结算排队工作。
  void maybe_finalize_shutdown() {
    // 仍有读写回调持有工作项时等待它们各自返回。
    if (m_in_flight_requests > 0) {
      return;
    }

    // cancel any queued IOs
    // 以关闭错误结束尚在发送队列的请求。
    fail_queued_work(-ESHUTDOWN);

    // 用成功状态通知关闭等待者，区别于各请求的取消错误。
    advance_state(STATE_SHUTDOWN, 0, nullptr);
  }

  // 在串行执行器中检查是否已停止接纳请求。
  bool is_shutdown() const {
    ceph_assert(m_http_client->m_strand.running_in_this_thread());
    return (m_state == STATE_SHUTTING_DOWN || m_state == STATE_SHUTDOWN);
  }

  // 从就绪状态发起连接恢复，暂不立即销毁旧流。
  void reset() {
    ceph_assert(m_http_client->m_strand.running_in_this_thread());
    ceph_assert(m_state == STATE_READY);

    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 先标记待重置，让另一方向的回调保留队首。
    m_state = STATE_RESET_PENDING;
    maybe_finalize_reset();
  }

  // 返回真表示本轮已由重置流程接管，调用者不能再出队。
  bool maybe_finalize_reset() {
    // 非待重置状态继续常规收发处理。
    if (m_state != STATE_RESET_PENDING) {
      return false;
    }

    // 旧连接仍有操作时保留队列，由最后一个回调继续。
    if (m_in_flight_requests > 0) {
      return true;
    }

    ceph_assert(m_http_client->m_strand.running_in_this_thread());
    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 抛弃旧连接上预读的响应字节，不能交给新连接解析。
    m_buffer.clear();

    // move in-flight request back to the front of the issue queue
    // 将已发未答的工作按原顺序放到未发工作之前。
    m_issue_queue.insert(m_issue_queue.begin(),
                         m_receive_queue.begin(), m_receive_queue.end());
    // 所有待答项都已转回发送队列，旧队列不再持有它们。
    m_receive_queue.clear();

    // 标记断开阶段后才调用可能同步完成的协议断开。
    m_state = STATE_RESET_DISCONNECTING;
    disconnect(new LambdaContext([this](int r) { handle_reset(r); }));
    return true;
  }

  // 旧流断开回调负责触发下一阶段。
  void handle_reset(int r) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << "r=" << r << dendl;

    // 断开错误会记录，常规重置仍会继续重连。
    if (r < 0) {
      lderr(cct) << "failed to disconnect stream: " << cpp_strerror(r)
                 << dendl;
    }

    // 通过统一迁移入口检查期间是否收到关闭请求。
    advance_state(STATE_RESET_CONNECTING, r, nullptr);
  }

  // 关闭底层双向传输并释放套接字。
  int shutdown_socket() {
    // 已关闭的套接字无需再次操作。
    if (!derived().stream().lowest_layer().is_open()) {
      return 0;
    }

    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << dendl;

    boost::system::error_code ec;
    // 同时结束接收和发送方向。
    derived().stream().lowest_layer().shutdown(
      boost::asio::ip::tcp::socket::shutdown_both, ec);

    // 未连接可继续关闭，其他错误则提前返回负错误码。
    if (ec && ec != boost::beast::errc::not_connected) {
      lderr(cct) << "failed to shutdown socket: " << ec.message() << dendl;
      return -ec.value();
    }

    // 双向关闭后释放底层套接字资源。
    close_socket();
    return 0;
  }

  // 为接收队首启动一次响应读取。
  void receive(std::shared_ptr<Work>&& work) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << "work=" << work.get() << dendl;

    // 接收队列必须仍持有当前项，读回调也计入在途数。
    ceph_assert(!m_receive_queue.empty());
    ++m_in_flight_requests;

    // receive the response for this request
    // 每个响应使用新的解析状态，保留连接级预读缓冲。
    m_parser.emplace();
    // 大小查询只读取首部，不能按资源长度等待正文。
    if (work->header_only()) {
      // HEAD requests don't transfer data but the parser still cares about max
      // content-length
      m_header_parser.emplace();
      // 放宽首部解析器的长度上限，以容纳大于单次读限制的资源。
      m_header_parser->body_limit(std::numeric_limits<uint64_t>::max());

      // 捕获工作项直到首部读取结束，随后复用普通响应处理。
      boost::beast::http::async_read_header(
        derived().stream(), m_buffer, *m_header_parser,
        [this, work=std::move(work)]
        (boost::beast::error_code ec, std::size_t) mutable {
          handle_receive(ec, std::move(work));
        });
    } else {
      // 普通正文限制为32 MiB，约束一次范围响应的大小。
      m_parser->body_limit(1 << 25); // max RBD object size
      // 异步读取完整响应，不能把部分正文提前交付。
      boost::beast::http::async_read(
        derived().stream(), m_buffer, *m_parser,
        [this, work=std::move(work)]
        (boost::beast::error_code ec, std::size_t) mutable {
          handle_receive(ec, std::move(work));
        });
    }
  }

  // 收到响应后先处理连接生命周期，再校验协议状态。
  void handle_receive(boost::system::error_code ec,
                      std::shared_ptr<Work>&& work) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 15) << "work=" << work.get() << ", ec=" << ec.what() << dendl;

    // 读回调先归还在途计数，可能正好解除重置等待。
    ceph_assert(m_in_flight_requests > 0);
    --m_in_flight_requests;
    // 若写端已触发重置，保留当前待答项供统一重发。
    if (maybe_finalize_reset()) {
      // previous request is attempting reset to this request will be resent
      return;
    }

    // 正常路径只弹出与当前响应对应的队首。
    ceph_assert(!m_receive_queue.empty());
    m_receive_queue.pop_front();

    // 关闭期间即使收到响应也按关闭错误通知该项。
    if (is_shutdown()) {
      lderr(cct) << "client shutdown with in-flight request" << dendl;
      work->complete(-ESHUTDOWN, {});

      // 当前读已退出，检查是否可结束整个关闭流程。
      maybe_finalize_shutdown();
      return;
    }

    // 传输失败时不能使用尚未解析完整的报文。
    if (ec) {
      // 与发送侧一致，断流和不完整消息等错误保留重试资格。
      if (ec == boost::asio::error::bad_descriptor ||
          ec == boost::asio::error::broken_pipe ||
          ec == boost::asio::error::connection_reset ||
          ec == boost::asio::error::operation_aborted ||
          ec == boost::asio::ssl::error::stream_truncated ||
          ec == boost::beast::http::error::end_of_stream ||
          ec == boost::beast::http::error::partial_message) {
        ldout(cct, 5) << "remote peer stream closed, retrying request" << dendl;
        // 恢复待答队首，重置时会与后续待答项一起前移。
        m_receive_queue.push_front(work);
      // 超时直接完成该项，避免它随后再次进入重发队列。
      } else if (ec == boost::beast::error::timeout) {
        lderr(cct) << "timed-out while receiving response" << dendl;
        work->complete(-ETIMEDOUT, {});
      } else {
        lderr(cct) << "failed to receive response: " << ec.message() << dendl;
        // 其他接收错误按底层错误值上报。
        work->complete(-ec.value(), {});
      }

      // 清理失效连接并安排尚未完成的请求重发。
      reset();
      return;
    }

    Response response;
    // 将只含首部的解析结果转入统一响应类型。
    if (work->header_only()) {
      m_parser.emplace(std::move(*m_header_parser));
    }
    // 从解析器取走完整报文，供状态判断和业务回调消费。
    response = m_parser->release();

    // basic response code handling in a common location
    int r = 0;
    auto result = response.result();
    // 资源不存在与访问被拒绝分别映射为不同的负错误码。
    if (result == boost::beast::http::status::not_found) {
      lderr(cct) << "requested resource does not exist" << dendl;
      r = -ENOENT;
    } else if (result == boost::beast::http::status::forbidden) {
      lderr(cct) << "permission denied attempting to access resource" << dendl;
      r = -EACCES;
    // 其余非成功状态统一按输入输出错误返回，包括重定向。
    } else if (boost::beast::http::to_status_class(result) !=
                 boost::beast::http::status_class::successful) {
      lderr(cct) << "failed to retrieve resource: HTTP " << result << dendl;
      r = -EIO;
    }

    // 移交响应前保存连接是否还能继续用于后续请求。
    bool need_eof = response.need_eof();
    // 协议失败仅交付错误，成功才转移响应正文。
    if (r < 0) {
      work->complete(r, {});
    } else {
      work->complete(0, std::move(response));
    }

    // 需要连接结束时重置，后续流水请求需在新连接上重发。
    if (need_eof) {
      ldout(cct, 20) << "reset required for non-pipelined response: "
                     << "work=" << work.get() << dendl;
      reset();
    // 连接可复用且还有待答项时，按队列顺序读取下一条。
    } else if (!m_receive_queue.empty()) {
      auto work = m_receive_queue.front();
      receive(std::move(work));
    }
  }

  // 按进入时的状态决定由打开、关闭还是重连流程消费结果。
  void advance_state(State next_state, int r, Context* on_finish) {
    auto cct = m_http_client->m_cct;
    auto current_state = m_state;
    ldout(cct, 15) << "current_state=" << current_state << ", "
                   << "next_state=" << next_state << ", "
                   << "r=" << r << dendl;

    // 关闭请求优先，不能让迟到的连接结果把状态改回就绪。
    if (current_state != STATE_SHUTTING_DOWN) {
      m_state = next_state;
    }

    // 首次连接的结果只交给打开时传入的等待者。
    if (current_state == STATE_CONNECTING) {
      // 初次连接失败先清理套接字，再返回原始错误。
      if (next_state == STATE_UNINITIALIZED) {
        shutdown_socket();
        on_finish->complete(r);
        return;
      // 就绪时通知打开成功，后续请求可开始提交。
      } else if (next_state == STATE_READY) {
        on_finish->complete(r);
        return;
      }
    // 关闭期间的连接回调改由关闭流程接管。
    } else if (current_state == STATE_SHUTTING_DOWN) {
      ceph_assert(m_on_shutdown != nullptr);
      // 若连接刚刚成功，立即对这条新连接执行协议断开。
      if (next_state == STATE_READY) {
        // shut down requested while connecting/resetting
        disconnect(new LambdaContext([this](int r) { handle_shut_down(r); }));
        return;
      // 连接失败或旧流刚断开时无需继续重连，清理后通知关闭等待者。
      } else if (next_state == STATE_UNINITIALIZED ||
                 next_state == STATE_RESET_CONNECTING) {
        shutdown_socket();
        m_on_shutdown->complete(r);
        return;
      // 在途操作归零后的最终通知使用保存的关闭回调。
      } else if (next_state == STATE_SHUTDOWN) {
        m_on_shutdown->complete(r);
        return;
      }
    // 常规重置在断开后重建传输环境，忽略旧流断开错误。
    } else if (current_state == STATE_RESET_DISCONNECTING) {
      // disconnected from peer -- ignore errors and reconnect
      ceph_assert(next_state == STATE_RESET_CONNECTING);
      ceph_assert(on_finish == nullptr);
      // 先关闭旧套接字，再让派生类按需替换流。
      shutdown_socket();
      reset_stream();
      // 重新解析地址，避免固定使用旧连接的端点。
      resolve_host(nullptr);
      return;
    // 内部重连没有独立的打开等待者。
    } else if (current_state == STATE_RESET_CONNECTING) {
      ceph_assert(on_finish == nullptr);
      // 成功后仅启动发送队首，其余工作由写回调依次推进。
      if (next_state == STATE_READY) {
        // restart queued IO
        if (!m_issue_queue.empty()) {
          auto& work = m_issue_queue.front();
          finalize_issue(std::move(work));
        }
        return;
      // 重连失败时关闭套接字，不能让已排队的请求无限等待。
      } else if (next_state == STATE_UNINITIALIZED) {
        shutdown_socket();

        // fail all queued IO
        // 将重连错误分发给所有仍在发送队列中的工作项。
        fail_queued_work(r);
        return;
      }
    }

    lderr(cct) << "unexpected state transition: "
               << "current_state=" << current_state << ", "
               << "next_state=" << next_state << dendl;
    // 其他状态组合违反会话迁移约定。
    ceph_assert(false);
  }

  // 按值保留工作项引用直到完成回调返回。
  void complete_work(std::shared_ptr<Work> work, int r, Response&& response) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 20) << "work=" << work.get() << ", r=" << r << dendl;

    work->complete(r, std::move(response));
  }

  // 对仍待发送的所有工作项广播同一失败。
  void fail_queued_work(int r) {
    auto cct = m_http_client->m_cct;
    ldout(cct, 10) << "r=" << r << dendl;

    // 每项以空响应结束，不再触发单项重试。
    for (auto& work : m_issue_queue) {
      complete_work(work, r, {});
    }
    // 释放队列引用，此路径要求待响应队列已经清空。
    m_issue_queue.clear();
    ceph_assert(m_receive_queue.empty());
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::HttpClient::" \
                           << "PlainHttpSession " << this << " " << __func__ \
                           << ": "

// 明文会话在普通套接字上复用公共收发状态机。
template <typename I>
class HttpClient<I>::PlainHttpSession : public HttpSession<PlainHttpSession> {
public:
  // 让套接字回调与会话队列在同一执行器串行运行。
  PlainHttpSession(HttpClient* http_client)
    : HttpSession<PlainHttpSession>(http_client),
      m_stream(http_client->m_strand) {
  }
  // 在派生类的套接字成员析构前关闭底层连接。
  ~PlainHttpSession() override {
    this->close_socket();
  }

  // 返回实际套接字供公共读写和关闭逻辑操作。
  inline boost::asio::ip::tcp::socket&
  stream() {
    return m_stream;
  }

protected:
  // 尝试解析得到的候选地址，明文连接无需额外握手。
  void connect(boost::asio::ip::tcp::resolver::results_type results,
               Context* on_finish) override {
    auto http_client = this->m_http_client;
    auto cct = http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 新一轮连接要求原套接字已关闭。
    ceph_assert(!m_stream.is_open());
    // 异步连接结束后把零或负错误码交回公共状态机。
    boost::asio::async_connect(m_stream,
			       results,
			       [on_finish](boost::system::error_code ec,
					   const auto& endpoint) {
				 on_finish->complete(-ec.value());
			       });
  }

  // 明文协议无需额外断开步骤，可同步进入底层清理。
  void disconnect(Context* on_finish) override {
    on_finish->complete(0);
  }

  // 已关闭的普通套接字对象可直接用于下一次连接。
  void reset_stream() override {
    // no-op -- tcp_stream object can be reused after shut down
  }

private:
  // 持有本次明文会话的传输端点。
  boost::asio::ip::tcp::socket m_stream;
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::HttpClient::" \
                           << "SslHttpSession " << this << " " << __func__ \
                           << ": "

// 加密会话在连接和断开阶段分别增加握手与协议关闭。
template <typename I>
class HttpClient<I>::SslHttpSession : public HttpSession<SslHttpSession> {
public:
  // 共享客户端的验证配置，底层异步操作仍绑定同一串行队列。
  SslHttpSession(HttpClient* http_client)
    : HttpSession<SslHttpSession>(http_client),
      m_stream(http_client->m_strand, http_client->m_ssl_context) {
  }
  // 流对象析构前直接关闭底层套接字。
  ~SslHttpSession() override {
    this->close_socket();
  }

  // 公共报文读写使用加密流，连接管理访问它的底层套接字。
  inline boost::asio::ssl::stream<boost::asio::ip::tcp::socket>&
  stream() {
    return m_stream;
  }

protected:
  // 先建立底层连接，成功后才能协商加密。
  void connect(boost::asio::ip::tcp::resolver::results_type results,
               Context* on_finish) override {
    auto http_client = this->m_http_client;
    auto cct = http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 重连前旧传输端点必须已关闭。
    ceph_assert(!m_stream.lowest_layer().is_open());
    // 候选端点连接结果先交给加密会话，不提前通知打开成功。
    async_connect(
      m_stream.lowest_layer(),
      results,
      [this, on_finish](boost::system::error_code ec, const auto& endpoint) {
        handle_connect(-ec.value(), on_finish);
      });
  }

  // 异步结束加密协议，再让公共逻辑处理套接字。
  void disconnect(Context* on_finish) override {
    auto http_client = this->m_http_client;
    auto cct = http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 保留断开等待者直到协议关闭回调。
    m_stream.async_shutdown(
      [this, on_finish](boost::system::error_code ec) {
        handle_disconnect(ec, on_finish);
      });
  }

  // 关闭过的加密流不能直接用于下一次握手。
  void reset_stream() override {
    auto http_client = this->m_http_client;
    auto cct = http_client->m_cct;
    ldout(cct, 15) << dendl;

    // ssl_stream object can't be reused after shut down -- move-in
    // a freshly constructed instance
    // 用相同执行器和验证配置构造全新流，丢弃旧会话状态。
    m_stream = boost::asio::ssl::stream<boost::asio::ip::tcp::socket>(
      http_client->m_strand, http_client->m_ssl_context);
  }

private:
  // 独占加密状态及其下层传输套接字。
  boost::asio::ssl::stream<boost::asio::ip::tcp::socket> m_stream;

  // 检查传输连接是否满足握手前提。
  void handle_connect(int r, Context* on_finish) {
    auto http_client = this->m_http_client;
    auto cct = http_client->m_cct;
    ldout(cct, 15) << dendl;

    // 底层连接失败直接上报，不能继续协商。
    if (r < 0) {
      lderr(cct) << "failed to connect to host '"
                 << http_client->m_url_spec.host << "': "
                 << cpp_strerror(r) << dendl;
      on_finish->complete(r);
      return;
    }

    // 把原连接等待者移交给握手流程。
    handshake(on_finish);
  }

  // 在发起客户端握手之前配置证书与主机身份校验。
  void handshake(Context* on_finish) {
    auto http_client = this->m_http_client;
    auto cct = http_client->m_cct;
    ldout(cct, 15) << dendl;

    auto& host = http_client->m_url_spec.host;
    // 要求验证对端证书，将证书校验结果交给回调。
    m_stream.set_verify_mode(
      boost::asio::ssl::verify_peer |
      boost::asio::ssl::verify_fail_if_no_peer_cert);
    // 按本次连接的主机名和自签名选项构造验证回调。
    m_stream.set_verify_callback(
      [host, next=boost::asio::ssl::host_name_verification(host),
       ignore_self_signed=http_client->m_ignore_self_signed_cert]
      (bool preverified, boost::asio::ssl::verify_context& ctx) {
        // 仅在预验证失败且明确允许自签名时检查例外类型。
        if (!preverified && ignore_self_signed) {
          auto ec = X509_STORE_CTX_get_error(ctx.native_handle());
          switch (ec) {
          // 只放行叶证书自签名或链中自签名两类错误。
          case X509_V_ERR_DEPTH_ZERO_SELF_SIGNED_CERT:
          case X509_V_ERR_SELF_SIGNED_CERT_IN_CHAIN:
            // ignore self-signed cert issues
            preverified = true;
            break;
          default:
            break;
          }
        }
        // 将调整后的预验证结果继续交给主机名校验器。
        return next(preverified, ctx);
      });

    // Set SNI Hostname (many hosts need this to handshake successfully)
    // 在握手中声明目标主机，虚拟主机据此选择证书。
    if(!SSL_set_tlsext_host_name(m_stream.native_handle(),
                                 http_client->m_url_spec.host.c_str())) {
      // 设置失败直接传回加密库错误，不启动握手。
      int r = -::ERR_get_error();
      lderr(cct) << "failed to initialize SNI hostname: " << cpp_strerror(r)
                 << dendl;
      on_finish->complete(r);
      return;
    }

    // Perform the SSL/TLS handshake
    // 以客户端角色异步握手，保留连接回调直到结果确定。
    m_stream.async_handshake(
      boost::asio::ssl::stream_base::client,
      [this, on_finish](boost::system::error_code ec) {
        handle_handshake(ec, on_finish);
      });
  }

  // 将握手结果作为整个加密连接的完成状态。
  void handle_handshake(boost::system::error_code ec, Context* on_finish) {
    auto http_client = this->m_http_client;
    auto cct = http_client->m_cct;
    ldout(cct, 15) << "ec=" << ec.what() << dendl;

    // 协商失败不能将底层已连通误报为会话就绪。
    if (ec) {
      lderr(cct) << "failed to complete SSL handshake: " << ec.message()
                 << dendl;
      on_finish->complete(-ec.value());
      return;
    }

    // 握手完成后才允许公共状态机启动请求。
    on_finish->complete(0);
  }

  // 将加密关闭结果交给公共断开流程。
  void handle_disconnect(boost::system::error_code ec, Context* on_finish) {
    auto http_client = this->m_http_client;
    auto cct = http_client->m_cct;
    ldout(cct, 15) << "ec=" << ec.what() << dendl;

    // 关闭时容忍对端提前断流，其他协议错误仍需上报。
    if (ec && ec != boost::asio::ssl::error::stream_truncated) {
      lderr(cct) << "failed to shut down SSL: " << ec.message() << dendl;
      on_finish->complete(-ec.value());
      return;
    }

    on_finish->complete(0);
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::HttpClient: " << this \
                           << " " << __func__ << ": "

// 为资源创建串行执行器并准备加密连接配置。
template <typename I>
HttpClient<I>::HttpClient(I* image_ctx, const std::string& url)
  : m_cct(image_ctx->cct), m_image_ctx(image_ctx),
    m_asio_engine(image_ctx->asio_engine), m_url(url),
    m_strand(boost::asio::make_strand(*m_asio_engine)),
    m_ssl_context(boost::asio::ssl::context::sslv23_client) {
    // 使用默认信任路径验证远端证书。
    m_ssl_context.set_default_verify_paths();
}

// 先同步检查地址，再排队创建具体会话。
template <typename I>
void HttpClient<I>::open(Context* on_finish) {
  ldout(m_cct, 10) << "url=" << m_url << dendl;

  // 解析协议、主机、端口与路径，供连接和请求构造共用。
  int r = util::parse_url(m_cct, m_url, &m_url_spec);
  // 地址无效时直接完成参数错误，此时没有会话需要断开。
  if (r < 0) {
    lderr(m_cct) << "failed to parse url '" << m_url << "': " << cpp_strerror(r)
                 << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 将会话创建与后续收发安排在同一串行执行器上。
  boost::asio::post(m_strand, [this, on_finish]() mutable {
    create_http_session(on_finish); });
}

// 将关闭操作投递到会话队列，调用线程不直接修改连接状态。
template <typename I>
void HttpClient<I>::close(Context* on_finish) {
  boost::asio::post(m_strand, [this, on_finish]() mutable {
    shut_down_http_session(on_finish); });
}

// 用不下载正文的方式查询整个资源长度。
template <typename I>
void HttpClient<I>::get_size(uint64_t* size, Context* on_finish) {
  ldout(m_cct, 10) << dendl;

  Request req;
  // 选择 HEAD 使接收端只解析首部。
  req.method(boost::beast::http::verb::head);

  // 保留输出地址和回调，等待响应后再填写容量。
  issue(
    std::move(req), [this, size, on_finish](int r, Response&& response) {
      handle_get_size(r, std::move(response), size, on_finish);
    });
}

// 从成功的首部响应读取资源字节数。
template <typename I>
void HttpClient<I>::handle_get_size(int r, Response&& response, uint64_t* size,
                                    Context* on_finish) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 连接或协议失败直接传递，不能读取空响应。
  if (r < 0) {
    lderr(m_cct) << "failed to retrieve size: " << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  // 缺少长度字段时无法确定容量，返回参数错误。
  } else if (!response.has_content_length()) {
    lderr(m_cct) << "failed to retrieve size: missing content-length" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  auto content_length = response[boost::beast::http::field::content_length];
  try {
    // 按无符号字节数转换，只有转换成功才写入输出。
    *size = boost::lexical_cast<uint64_t>(content_length);
  // 字段存在但内容无法转换时报告报文错误。
  } catch (boost::bad_lexical_cast&) {
    lderr(m_cct) << "invalid content-length in response" << dendl;
    on_finish->complete(-EBADMSG);
    return;
  }

  on_finish->complete(0);
}

// 每段独立请求一个范围，由同一完成对象按目标偏移汇总。
template <typename I>
void HttpClient<I>::read(io::Extents&& byte_extents, bufferlist* data,
                         Context* on_finish) {
  ldout(m_cct, 20) << dendl;

  // 将调用方通知绑定到整次读取，单段回调只结算自己的份额。
  auto aio_comp = io::AioCompletion::create_and_start(
    on_finish, librbd::util::get_image_ctx(m_image_ctx), io::AIO_TYPE_READ);
  // 预先登记全部子请求，不能在首个响应返回时提前完成。
  aio_comp->set_request_count(byte_extents.size());

  // utilize ReadResult to assemble multiple byte extents into a single bl
  // since boost::beast doesn't support multipart responses out-of-the-box
  // 结果链由调用方提供，拼装器记录区间顺序。
  io::ReadResult read_result{data};
  aio_comp->read_result = std::move(read_result);
  aio_comp->read_result.set_image_extents(byte_extents);

  // issue a range get request for each extent
  // 输出从零开始紧密排列，与远端资源的绝对偏移分开计算。
  uint64_t buffer_offset = 0;
  // 每个区间创建独立回调，保存该段应写入的输出位置。
  for (auto [byte_offset, byte_length] : byte_extents) {
    auto ctx = new io::ReadResult::C_ImageReadRequest(
      aio_comp, buffer_offset, {{byte_offset, byte_length}});
    // 下一段紧跟本段，跳过远端区间之间的空隙。
    buffer_offset += byte_length;

    Request req;
    // 每条 GET 只请求一个连续字节范围。
    req.method(boost::beast::http::verb::get);

    std::stringstream range;
    // 长度必须为正，范围首部使用包含末字节的闭区间。
    ceph_assert(byte_length > 0);
    range << "bytes=" << byte_offset << "-" << (byte_offset + byte_length - 1);
    // 将计算出的字节范围写入请求头。
    req.set(boost::beast::http::field::range, range.str());

    // 保留本段预期长度和结果上下文，收到响应后再校验。
    issue(
      std::move(req),
      [this, byte_offset=byte_offset, byte_length=byte_length, ctx]
      (int r, Response&& response) {
        handle_read(r, std::move(response), byte_offset, byte_length, &ctx->bl,
                    ctx);
     });
  }
}

// 校验单段响应后向拼装器报告字节数或负错误。
template <typename I>
void HttpClient<I>::handle_read(int r, Response&& response,
                                uint64_t byte_offset, uint64_t byte_length,
                                bufferlist* data, Context* on_finish) {
  ldout(m_cct, 20) << "bytes=" << byte_offset << "~" << byte_length << ", "
                   << "r=" << r << dendl;

  // 传输和通用状态检查失败时不消费正文。
  if (r < 0) {
    lderr(m_cct) << "failed to read requested byte range: "
                 << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  // 只接受 206 部分内容响应，即使返回 200 也按读取失败处理。
  } else if (response.result() != boost::beast::http::status::partial_content) {
    lderr(m_cct) << "failed to retrieve requested byte range: HTTP "
                 << response.result() << dendl;
    on_finish->complete(-EIO);
    return;
  // 正文过短或过长都与预分配区间不符。
  } else if (byte_length != response.body().size()) {
    lderr(m_cct) << "unexpected short range read: "
                 << "wanted=" << byte_length << ", "
                 << "received=" << response.body().size() << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 通过检查后才替换本段缓冲，其他段由各自回调管理。
  data->clear();
  data->append(response.body());
  // 按实际字节数结算，最后一个子请求完成后才汇总。
  on_finish->complete(data->length());
}

// 将工作项引用移动到队列任务中，等待会话决定何时写出。
template <typename I>
void HttpClient<I>::issue(std::shared_ptr<Work>&& work) {
  boost::asio::post(m_strand, [this, work=std::move(work)]() mutable {
    m_http_session->issue(std::move(work)); });
}

// 根据已解析的协议建立客户端唯一的会话对象。
template <typename I>
void HttpClient<I>::create_http_session(Context* on_finish) {
  ldout(m_cct, 15) << dendl;

  // 打开要求尚未创建会话，关闭不会自动清除此指针。
  ceph_assert(m_http_session == nullptr);
  switch (m_url_spec.scheme) {
  // 普通地址使用明文套接字。
  case URL_SCHEME_HTTP:
    m_http_session = std::make_unique<PlainHttpSession>(this);
    break;
  // 加密地址增加证书验证及握手步骤。
  case URL_SCHEME_HTTPS:
    m_http_session = std::make_unique<SslHttpSession>(this);
    break;
  default:
    // 地址解析应已排除不支持的协议。
    ceph_assert(false);
    break;
  }

  // 构造完成后才开始解析主机，打开回调继续传给会话。
  m_http_session->init(on_finish);
}

// 将客户端关闭请求转交给已有会话。
template <typename I>
void HttpClient<I>::shut_down_http_session(Context* on_finish) {
  ldout(m_cct, 15) << dendl;

  // 地址解析失败等情况下没有会话需要清理。
  if (m_http_session == nullptr) {
    on_finish->complete(0);
    return;
  }

  // 有会话时由它协调在途回调和关闭通知。
  m_http_session->shut_down(on_finish);
}

} // namespace migration
} // namespace librbd

template class librbd::migration::HttpClient<librbd::ImageCtx>;
