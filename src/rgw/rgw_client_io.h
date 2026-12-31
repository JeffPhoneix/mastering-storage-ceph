// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <exception>
#include <string>
#include <string_view>
#include <streambuf>
#include <istream>
#include <stdlib.h>
#include <system_error>

#include "include/types.h"
#include "rgw_common.h"


class RGWRestfulIO;

namespace rgw {
namespace io {

// 用系统错误码携带流读写失败，供请求收尾区分断连与其他异常。
using Exception = std::system_error;

/* The minimal and simplest subset of methods that a client of RadosGW can be
 * interacted with. */
// 将每个请求的环境建立、访问和结束约定放在协议无关的接口上。
class BasicClient {
protected:
  // 派生类负责从前端报文填充环境，非零结果交回初始化入口。
  virtual int init_env(CephContext *cct) = 0;

public:
  // 支持经基础接口释放具体客户端。
  virtual ~BasicClient() = default;

  /* Initialize the BasicClient and inject CephContext. */
  // 分派前调用一次，注入上下文并返回环境初始化结果。
  int init(CephContext *cct);

  /* Return the RGWEnv describing the environment that a given request lives in.
   * The method does not throw exceptions. */
  // 返回本请求共享的环境引用，调用者不接管其生命周期。
  virtual RGWEnv& get_env() noexcept = 0;

  /* Complete request.
   * On success returns number of bytes generated for a direct client of RadosGW.
   * On failure throws rgw::io::Exception containing errno. */
  // 结束过滤链并返回收尾新生成的字节数，写失败可抛出异常。
  virtual size_t complete_request() = 0;
}; /* rgw::io::Client */


// 将客户端收发计量与具体 HTTP 报文编码分开。
class Accounter {
public:
  // 允许通过计量接口销毁实现对象。
  virtual ~Accounter() = default;

  /* Enable or disable the accounting of both sent and received data. Changing
   * the state does not affect the counters. */
  // 开关只影响后续计量，切换时保留已有累计值。
  virtual void set_account(bool enabled) = 0;

  /* Return number of bytes sent to a direct client of RadosGW (direct means
   * eg. a web server instance in the case of using FastCGI front-end) when
   * the accounting was enabled. */
  // 读取计量开启期间累计的发送字节数。
  virtual uint64_t get_bytes_sent() const = 0;

  /* Return number of bytes received from a direct client of RadosGW (direct
   * means eg. a web server instance in the case of using FastCGI front-end)
   * when the accounting was enabled. */
  // 读取计量开启期间累计的接收字节数。
  virtual uint64_t get_bytes_received() const = 0;
}; /* rgw::io::Accounter */


/* Interface abstracting restful interactions with clients, usually through
 * the HTTP protocol. The methods participating in the response generation
 * process should be called in the specific order:
 *   1. send_100_continue() - at most once,
 *   2. send_status() - exactly once,
 *   3. Any of:
 *      a. send_header(),
 *      b. send_content_length() XOR send_chunked_transfer_encoding()
 *         Please note that only one of those two methods must be called
           at most once.
 *   4. complete_header() - exactly once,
 *   5. send_body()
 *   6. complete_request() - exactly once.
 * There are no restrictions on flush() - it may be called in any moment.
 *
 * Receiving data from a client isn't a subject to any further call order
 * restrictions besides those imposed by BasicClient. That is, get_env()
 * and recv_body can be mixed. */
// 约束临时响应、最终状态、字段、正文与收尾的调用顺序。
class RestfulClient : public BasicClient {
  // 允许包装层直接转交受保护的环境初始化调用。
  template<typename T> friend class DecoratedRestfulClient;

public:
  /* Generate the 100 Continue message.
   * On success returns number of bytes generated for a direct client of RadosGW.
   * On failure throws rgw::io::Exception containing errno. */
  // 在最终状态前至多发送一次正文继续许可。
  virtual size_t send_100_continue() = 0;

  /* Generate the response's status part taking the HTTP status code as @status
   * and its name pointed in @status_name.
   * On success returns number of bytes generated for a direct client of RadosGW.
   * On failure throws rgw::io::Exception containing errno. */
  // 以状态码和说明文本开启唯一的最终响应。
  virtual size_t send_status(int status, const char *status_name) = 0;

  /* Generate header. On success returns number of bytes generated for a direct
   * client of RadosGW. On failure throws rgw::io::Exception containing errno.
   *
   * std::string_view is being used because of length it internally carries. */
  // 按两个视图的有效长度生成一行响应头。
  virtual size_t send_header(const std::string_view& name,
                             const std::string_view& value) = 0;

  /* Inform a client about a content length. Takes number of bytes as @len.
   * On success returns number of bytes generated for a direct client of RadosGW.
   * On failure throws rgw::io::Exception containing errno.
   *
   * CALL LIMITATIONS:
   *  - The method must be called EXACTLY ONCE.
   *  - The method is interchangeable with send_chunked_transfer_encoding(). */
  // 固定长度模式提供总字节数，与分块模式互斥。
  virtual size_t send_content_length(uint64_t len) = 0;

  /* Inform a client that the chunked transfer encoding will be used.
   * On success returns number of bytes generated for a direct client of RadosGW.
   * On failure throws rgw::io::Exception containing errno.
   *
   * CALL LIMITATIONS:
   *  - The method must be called EXACTLY ONCE.
   *  - The method is interchangeable with send_content_length(). */
  // 默认不生成分块头，使用分块时须由过滤器或前端实现。
  virtual size_t send_chunked_transfer_encoding() {
    /* This is a null implementation. We don't send anything here, even the HTTP
     * header. The intended behaviour should be provided through a decorator or
     * directly by a given front-end. */
    return 0;
  }

  /* Generate completion (the CRLF sequence separating headers and body in
   * the case of HTTP) of headers. On success returns number of generated bytes
   * for a direct client of RadosGW. On failure throws rgw::io::Exception with
   * errno. */
  // 结束头部后才能按选定的传输模式写正文。
  virtual size_t complete_header() = 0;

  /* Receive no more than @max bytes from a request's body and store it in
   * buffer pointed by @buf. On success returns number of bytes received from
   * a direct client of RadosGW that has been stored in @buf. On failure throws
   * rgw::io::Exception containing errno. */
  // 最多填充指定字节数，返回实际交给调用者的正文长度。
  virtual size_t recv_body(char* buf, size_t max) = 0;

  /* Generate a part of response's body by taking exactly @len bytes from
   * the buffer pointed by @buf. On success returns number of generated bytes
   * of response's body. On failure throws rgw::io::Exception. */
  // 发送指定长度的正文片段，失败通过异常传递。
  virtual size_t send_body(const char* buf, size_t len) = 0;

  /* Flushes all already generated data to a direct client of RadosGW.
   * On failure throws rgw::io::Exception containing errno. */
  // 可在报文生成途中刷新当前积累的数据。
  virtual void flush() = 0;
} /* rgw::io::RestfulClient */;


/* Abstract decorator over any implementation of rgw::io::RestfulClient
 * which could be provided both as a pointer-to-object or the object itself. */
// 让按值组合的过滤链和运行时插入的指针过滤链共用转发逻辑。
template <typename DecorateeT>
class DecoratedRestfulClient : public RestfulClient {
  // 不同模板实例可访问彼此的内层对象。
  template<typename T> friend class DecoratedRestfulClient;
  // 允许计量入口改接动态过滤器的下游指针。
  friend RGWRestfulIO;

  // 去掉可选的指针层，统一取得实际客户端类型。
  typedef typename std::remove_pointer<DecorateeT>::type DerefedDecorateeT;

  // 编译时排除不能承接 REST 调用的包装目标。
  static_assert(std::is_base_of<RestfulClient, DerefedDecorateeT>::value,
                "DecorateeT must be a subclass of rgw::io::RestfulClient");

  // 按值时持有内层对象，按指针时只借用目标。
  DecorateeT decoratee;

  /* There is an indirection layer over accessing decoratee to share the same
   * code base between dynamic and static decorators. The difference is about
   * what we store internally: pointer to a decorated object versus the whole
   * object itself. */
  // 值类型直接返回成员引用，避免复制带状态的过滤器。
  template <typename T = void,
            typename std::enable_if<
    ! std::is_pointer<DecorateeT>::value, T>::type* = nullptr>
  DerefedDecorateeT& get_decoratee() {
    return decoratee;
  }

protected:
  // 指针类型通过解引用访问，目标必须在调用期间存活。
  template <typename T = void,
            typename std::enable_if<
    std::is_pointer<DecorateeT>::value, T>::type* = nullptr>
  DerefedDecorateeT& get_decoratee() {
    return *decoratee;
  }

  /* Dynamic decorators (those storing a pointer instead of the decorated
   * object itself) can be reconfigured on-the-fly. HOWEVER: there are no
   * facilities for orchestrating such changes. Callers must take care of
   * atomicity and thread-safety. */
  // 只有指针包装允许改接下游，调用方负责协调并发访问。
  template <typename T = void,
            typename std::enable_if<
    std::is_pointer<DecorateeT>::value, T>::type* = nullptr>
  void set_decoratee(DerefedDecorateeT& new_dec) {
    decoratee = &new_dec;
  }

  // 沿过滤链初始化底层环境，避免每层重复执行公共初始化。
  int init_env(CephContext *cct) override {
    return get_decoratee().init_env(cct);
  }

public:
  // 保留传入对象的存储方式，静态过滤器可随链一起移动。
  explicit DecoratedRestfulClient(DecorateeT&& decoratee)
    : decoratee(std::forward<DecorateeT>(decoratee)) {
  }

  // 转交最终状态，重排过滤器据此判断何时能下发此前暂存的响应字段。
  size_t send_status(const int status,
                     const char* const status_name) override {
    return get_decoratee().send_status(status, status_name);
  }

  // 临时响应独立转发，不在本层改变最终状态。
  size_t send_100_continue() override {
    return get_decoratee().send_100_continue();
  }

  // 转交字段视图，由需要延迟输出的层保存内容。
  size_t send_header(const std::string_view& name,
                     const std::string_view& value) override {
    return get_decoratee().send_header(name, value);
  }

  // 将正文总字节数传到长度控制层。
  size_t send_content_length(const uint64_t len) override {
    return get_decoratee().send_content_length(len);
  }

  // 传递分块选择，让实现分块的层接管编码。
  size_t send_chunked_transfer_encoding() override {
    return get_decoratee().send_chunked_transfer_encoding();
  }

  // 让下游按所选传输方式决定何时真正发出头部。
  size_t complete_header() override {
    return get_decoratee().complete_header();
  }

  // 将调用者的可写窗口交给内层并返回实际读取量。
  size_t recv_body(char* const buf, const size_t max) override {
    return get_decoratee().recv_body(buf, max);
  }

  // 原样传递正文片段，保留下层报告的生成长度。
  size_t send_body(const char* const buf,
                   const size_t len) override {
    return get_decoratee().send_body(buf, len);
  }

  // 让刷新动作一直到达持有输出缓冲的层。
  void flush() override {
    return get_decoratee().flush();
  }

  // 共享最内层请求环境，动态插入过滤器后仍可访问原对象。
  RGWEnv& get_env() noexcept override {
    return get_decoratee().get_env();
  }

  // 逐层完成延迟输出并传回收尾新增的字节数。
  size_t complete_request() override {
    return get_decoratee().complete_request();
  }
} /* rgw::io::DecoratedRestfulClient */;


/* Interface that should be provided by a front-end class wanting to use
 * the low-level buffering offered by i.e. StaticOutputBufferer. */
// 约定缓冲区满或主动刷新时接收整段字节的写入端。
class BuffererSink {
public:
  // 允许具体流通过公共输出接口析构。
  virtual ~BuffererSink() = default;

  /* Send exactly @len bytes from the memory location pointed by @buf.
   * On success returns @len. On failure throws rgw::io::Exception. */
  // 成功应写满指定长度，短写失败须由实现抛出异常。
  virtual size_t write_data(const char *buf, size_t len) = 0;
};

/* Utility class providing RestfulClient's implementations with facilities
 * for low-level buffering without relying on dynamic memory allocations.
 * The buffer is carried entirely on stack. This narrows down applicability
 * to these situations where buffers are relatively small. This perfectly
 * fits the needs of composing an HTTP header. Without that a front-end
 * might need to issue a lot of small IO operations leading to increased
 * overhead on syscalls and fragmentation of a message if the Nagle's
 * algorithm won't be able to form a single TCP segment (usually when
 * running on extremely fast network interfaces like the loopback). */
// 用默认 4096 字节的内嵌数组合并细碎的响应头写入。
template <size_t BufferSizeV = 4096>
class StaticOutputBufferer : public std::streambuf {
  // 至少保留一个字符位置供溢出路径使用。
  static_assert(BufferSizeV >= sizeof(std::streambuf::char_type),
                "Buffer size must be bigger than a single char_type.");

  // 沿用流缓冲的整数类型以便同时表示字符和结束标志。
  using std::streambuf::int_type;

  // 常规写区已满时把触发溢出的字符一同送出。
  int_type overflow(const int_type c) override {
    // 使用构造时预留的末位并推进指针，使本字符计入刷新长度。
    *pptr() = c;
    pbump(sizeof(std::streambuf::char_type));

    // 同步返回零表示成功，原字符已被接收。
    if (! sync()) {
      /* No error, the buffer has been successfully synchronized. */
      return c;
    } else {
      // 非零同步结果通过流的失败标志上报。
      return std::streambuf::traits_type::eof();
    }
  }

  // 将当前写入区一次性交给输出端，异常时不在这里重发。
  int sync() override {
    // 写指针距起点的差值就是待发送字节数。
    const auto len = static_cast<size_t>(std::streambuf::pptr() -
                                         std::streambuf::pbase());
    // 先回退写指针，即使后续写出抛异常也不会保留旧长度。
    std::streambuf::pbump(-len);
    // 写入端必须完整消费该段或抛出异常。
    sink.write_data(std::streambuf::pbase(), len);
    /* Always return success here. In case of failure write_data() will throw
     * rgw::io::Exception. */
    return 0;
  }

  // 借用实现实际发送的前端，缓冲区自身不持有套接字。
  BuffererSink& sink;
  // 最后一格仅供溢出路径追加触发刷新的字符。
  std::streambuf::char_type buffer[BufferSizeV];

public:
  // 绑定输出端，并为流缓冲划定常规写入范围。
  explicit StaticOutputBufferer(BuffererSink& sink)
    : sink(sink) {
    // 从可直接写入的容量中扣除一个字符。
    constexpr size_t len = sizeof(buffer) - sizeof(std::streambuf::char_type);
    // 让流在到达预留位置时改走溢出回调。
    std::streambuf::setp(buffer, buffer + len);
  }
};

} /* namespace io */
} /* namespace rgw */


/* We're doing this nasty thing only because of extensive usage of templates
 * to implement the static decorator pattern. C++ templates de facto enforce
 * mixing interfaces with implementation. Additionally, those classes derive
 * from RGWRestfulIO defined here. I believe that including in the middle of
 * file is still better than polluting it directly. */
#include "rgw_client_io_filters.h"


/* RGWRestfulIO: high level interface to interact with RESTful clients. What
 * differentiates it from rgw::io::RestfulClient is providing more specific APIs
 * like rgw::io::Accounter or the AWS Auth v4 stuff implemented by filters
 * while hiding the pipelined architecture from clients.
 *
 * rgw::io::Accounter came in as a part of rgw::io::AccountingFilter. */
// 在静态传输链外提供计量入口，并允许认证阶段插入正文过滤器。
class RGWRestfulIO : public rgw::io::AccountingFilter<rgw::io::RestfulClient*> {
  // 保持动态过滤器存活，链路本身只保存裸指针。
  std::vector<std::shared_ptr<DecoratedRestfulClient>> filters;

public:
  // 随请求释放本层持有的过滤器引用。
  ~RGWRestfulIO() override = default;

  // 用借来的前端链作为计量层的初始下游。
  RGWRestfulIO(CephContext *_cx, rgw::io::RestfulClient* engine)
    : AccountingFilter<rgw::io::RestfulClient*>(_cx, std::move(engine)) {
  }

  // 将新过滤器插到计量层之后，最后加入的最先收到调用。
  void add_filter(std::shared_ptr<DecoratedRestfulClient> new_filter) {
    // 先保存旧入口作为新层的下游，防止改接后形成自引用。
    new_filter->set_decoratee(this->get_decoratee());
    // 把计量层的下一跳切换到刚接好的过滤器。
    this->set_decoratee(*new_filter);
    // 保存共享所有权，避免调用方释放引用后链路悬空。
    filters.emplace_back(std::move(new_filter));
  }
}; /* RGWRestfulIO */


/* Type conversions to work around lack of req_state type hierarchy matching
 * (e.g.) REST backends (may be replaced w/dynamic typed req_state). */
// 从通用请求状态取得 REST 接口，先断言实际类型符合约定。
static inline rgw::io::RestfulClient* RESTFUL_IO(req_state* s) {
  ceph_assert(dynamic_cast<rgw::io::RestfulClient*>(s->cio) != nullptr);

  return static_cast<rgw::io::RestfulClient*>(s->cio);
}

// 通过运行时转换找到同一客户端的计量接口。
static inline rgw::io::Accounter* ACCOUNTING_IO(req_state* s) {
  auto ptr = dynamic_cast<rgw::io::Accounter*>(s->cio);
  // 不提供计量接口的客户端不能走这条访问路径。
  ceph_assert(ptr != nullptr);

  return ptr;
}

// 签名验证需要动态插入过滤器，因此要求完整的 RGWRestfulIO 对象。
static inline RGWRestfulIO* AWS_AUTHv4_IO(const req_state* const s) {
  ceph_assert(dynamic_cast<RGWRestfulIO*>(s->cio) != nullptr);

  return static_cast<RGWRestfulIO*>(s->cio);
}


// 将请求正文的按段读取适配为输入流的取字符操作。
class RGWClientIOStreamBuf : public std::streambuf {
protected:
  // 借用经过认证过滤和计量的请求客户端。
  RGWRestfulIO &rio;
  // 每次向客户端请求的最大字节数。
  size_t const window_size;
  // 再次填充时为回退读取预留的字节数。
  size_t const putback_size;
  // 一次分配读取窗口和回退区的合计容量。
  std::vector<char> buffer;

public:
  // 记录窗口及回退长度，推迟到首次取字符时才读取正文。
  RGWClientIOStreamBuf(RGWRestfulIO &rio, size_t ws, size_t ps = 1)
    : rio(rio),
      window_size(ws),
      putback_size(ps),
      buffer(ws + ps)
  {
    // 空指针标识尚无上一轮数据可供回退。
    setg(nullptr, nullptr, nullptr);
  }

  // 读区耗尽时尝试补充正文，并将读异常映射为流结束。
  std::streambuf::int_type underflow() override {
    // 窗口仍有数据时只查看当前字符，不推进读指针。
    if (gptr() < egptr()) {
      return traits_type::to_int_type(*gptr());
    }

    char * const base = buffer.data();
    char * start;

    // 已建立读区时才从旧窗口尾部搬移回退字节。
    if (nullptr != eback()) {
      /* We need to skip moving bytes on first underflow. In such case
       * there is simply no previous data we should preserve for unget()
       * or something similar. */
      std::memmove(base, egptr() - putback_size, putback_size);
      // 再次填充时把可读起点移到回退区之后。
      start = base + putback_size;
    } else {
      // 首次读取从数组首字节开始。
      start = base;
    }

    size_t read_len = 0;
    try {
      // 实际接收地址始终是数组首部，再次填充会从回退区开始写，而可读起点已后移。
      read_len = rio.recv_body(base, window_size);
    // 输入流调用者在这里看到结束标志，无法直接取得原始错误码。
    } catch (rgw::io::Exception&) {
      return traits_type::eof();
    }
    // 未读到正文时不建立新的可读区。
    if (0 == read_len) {
      return traits_type::eof();
    }

    // 读区终点按起点加实读长度计算，回退下界仍是数组首部。
    setg(base, start, start + read_len);

    // 返回当前字符供上层查看，消费动作由输入流完成。
    return traits_type::to_int_type(*gptr());
  }
};

// 利用基类构造顺序先建立缓冲，再把它交给标准输入流。
class RGWClientIOStream : private RGWClientIOStreamBuf, public std::istream {
/* Inheritance from RGWClientIOStreamBuf is a kind of shadow, undirect
 * form of composition here. We cannot do that explicitly because istream
 * ctor is being called prior to construction of any member of this class. */

public:
  // 该适配器每次请求一个字节，并指定两个字节的回退空间。
  explicit RGWClientIOStream(RGWRestfulIO &s)
    : RGWClientIOStreamBuf(s, 1, 2),
      std::istream(static_cast<RGWClientIOStreamBuf *>(this)) {
  }
};
