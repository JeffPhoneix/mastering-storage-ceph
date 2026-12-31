// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_MIGRATION_HTTP_CLIENT_H
#define CEPH_LIBRBD_MIGRATION_HTTP_CLIENT_H

#include "include/common_fwd.h"
#include "include/int_types.h"
#include "librbd/io/Types.h"
#include "librbd/migration/HttpProcessorInterface.h"
#include "librbd/migration/Types.h"
#include <boost/asio/io_context.hpp>
#include <boost/asio/strand.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/asio/ssl/context.hpp>
#include <boost/asio/ssl/stream.hpp>
#include <boost/beast/version.hpp>
#include <boost/beast/http/empty_body.hpp>
#include <boost/beast/http/message.hpp>
#include <boost/beast/http/string_body.hpp>
#include <boost/beast/http/write.hpp>
#include <functional>
#include <memory>
#include <string>
#include <utility>

struct Context;

namespace librbd {

struct AsioEngine;
struct ImageCtx;

namespace migration {

// 为单个迁移资源维护连接，将大小查询和分段读排入同一会话。
template <typename ImageCtxT>
class HttpClient {
public:
  // 查询请求无需上传正文。
  using EmptyBody = boost::beast::http::empty_body;
  // 用字符串保存响应正文，按字节长度读取。
  using StringBody = boost::beast::http::string_body;
  // 默认请求用于 HEAD 和范围 GET。
  using Request = boost::beast::http::request<EmptyBody>;
  // 统一响应类型，只有头部的结果也通过它回传。
  using Response = boost::beast::http::response<StringBody>;

  // 描述可在原请求上修改字段的预处理函数。
  using RequestPreprocessor = std::function<void(Request&)>;

  // 分配客户端后仍需打开才能提交读取。
  static HttpClient* create(ImageCtxT* image_ctx, const std::string& url) {
    return new HttpClient(image_ctx, url);
  }

  // 绑定镜像引擎和资源地址，解析留到打开阶段。
  HttpClient(ImageCtxT* image_ctx, const std::string& url);
  // 不允许复制会话及其待完成队列。
  HttpClient(const HttpClient&) = delete;
  HttpClient& operator=(const HttpClient&) = delete;

  // 首次连接就绪或建立失败时回调。
  void open(Context* on_finish);
  // 将关闭请求排到会话所在的串行队列。
  void close(Context* on_finish);

  // 从资源响应头取字节数，失败时不填充输出。
  void get_size(uint64_t* size, Context* on_finish);

  // 接管源区间，按输入顺序定位各段在输出链中的位置。
  void read(io::Extents&& byte_extents, bufferlist* data,
            Context* on_finish);

  // 仅允许放行特定自签名错误，主机名仍要校验。
  void set_ignore_self_signed_cert(bool ignore) {
    m_ignore_self_signed_cert = ignore;
  }

  // 借用外部处理器，调用方须保证每次发送时它仍有效。
  void set_http_processor(HttpProcessorInterface* http_processor) {
    m_http_processor = http_processor;
  }

  // 将具体请求和回调封装为可在重连后再次发送的工作项。
  template <class Body, typename Completion>
  void issue(boost::beast::http::request<Body>&& request,
             Completion&& completion) {
    // 通过统一接口让不同请求类型共用会话队列。
    struct WorkImpl : Work {
      // 借用客户端以取得预处理器和写完成的接收方。
      HttpClient* http_client;
      // 工作项持有报文，异步写入时底层缓冲仍须有效。
      boost::beast::http::request<Body> request;
      // 保存最终响应的消费者，单次写完不会触发它。
      Completion completion;

      // 一并接管请求及回调，跨越排队和重发。
      WorkImpl(HttpClient* http_client,
               boost::beast::http::request<Body>&& request,
               Completion&& completion)
        : http_client(http_client), request(std::move(request)),
          completion(std::move(completion)) {
      }
      // 工作项通过共享引用流转，禁止复制成两个独立完成源。
      WorkImpl(const WorkImpl&) = delete;
      WorkImpl& operator=(const WorkImpl&) = delete;

      // 返回请求自身对连接结束的要求。
      bool need_eof() const override {
        return request.need_eof();
      }

      // HEAD 即使携带资源长度也只接收响应头。
      bool header_only() const override {
        return (request.method() == boost::beast::http::verb::head);
      }

      // 将最终错误或完整响应移交给具体操作。
      void complete(int r, Response&& response) override {
        completion(r, std::move(response));
      }

      // 在普通套接字上异步发送队首请求。
      void operator()(boost::asio::ip::tcp::socket& stream) override {
        // 每次发送都重新处理请求头，允许重试时刷新签名。
        preprocess_request();

        // 写回调持有工作项引用，完成后由会话决定重试还是等响应。
        boost::beast::http::async_write(
          stream, request,
          [http_session=http_client->m_http_session.get(),
           work=this->shared_from_this()]
          (boost::beast::error_code ec, std::size_t) mutable {
            http_session->handle_issue(ec, std::move(work));
          });
      }

      // 加密连接使用相同的队列协议，报文写入握手后的流。
      void operator()(
	  boost::asio::ssl::stream<boost::asio::ip::tcp::socket>& stream) override {
        // 在密文封装前完成来源特有的首部修改。
        preprocess_request();

        // 保持请求存活至写回调，再把结果交回会话状态机。
        boost::beast::http::async_write(
          stream, request,
          [http_session=http_client->m_http_session.get(),
           work=this->shared_from_this()]
          (boost::beast::error_code ec, std::size_t) mutable {
            http_session->handle_issue(ec, std::move(work));
          });
      }

      // 只有注册了处理器的来源才需要额外修改请求。
      void preprocess_request() {
        if (http_client->m_http_processor) {
          // 直接修改工作项内的报文，后续写操作使用修改后的字段。
          http_client->m_http_processor->process_request(request);
        }
      }
    };

    // 预先设置公共字段，供发送时的签名处理使用。
    initialize_default_fields(request);
    // 以共享所有权交给串行队列，避免提交函数返回后报文失效。
    issue(std::make_shared<WorkImpl>(this, std::move(request),
                                     std::move(completion)));
  }

private:
  // 工作项由发送队列、接收队列和异步回调共同持有。
  struct Work;
  // 隔离明文和加密连接的具体流类型。
  struct HttpSessionInterface {
    // 允许客户端通过统一接口销毁具体会话。
    virtual ~HttpSessionInterface() {}

    // 首次解析并连接，完成结果交回打开请求。
    virtual void init(Context* on_finish) = 0;
    // 停止接纳新工作并安排连接收尾。
    virtual void shut_down(Context* on_finish) = 0;

    // 将工作项放入发送队列，是否立即发送取决于连接状态。
    virtual void issue(std::shared_ptr<Work>&& work) = 0;
    // 写完成时归还工作项，尚需接收响应才能判定业务成功。
    virtual void handle_issue(boost::system::error_code ec,
                              std::shared_ptr<Work>&& work) = 0;
  };

  // 用共享引用让写回调和待响应队列指向同一份请求。
  struct Work : public std::enable_shared_from_this<Work> {
    // 最后一个引用释放时析构具体请求和回调。
    virtual ~Work() {}
    // 查询请求是否需要以连接结束划分边界。
    virtual bool need_eof() const = 0;
    // 决定接收端是否只解析首部。
    virtual bool header_only() const = 0;
    // 结束工作项并移交响应，失败可传空响应。
    virtual void complete(int r, Response&&) = 0;
    // 在未加密连接上启动写入。
    virtual void operator()(boost::asio::ip::tcp::socket& stream) = 0;
    // 在加密连接上启动写入。
    virtual void operator()(
        boost::asio::ssl::stream<boost::asio::ip::tcp::socket>& stream) = 0;
  };

  // 公共状态机通过派生类型取得实际传输流。
  template <typename D> struct HttpSession;
  // 明文会话可复用关闭后的套接字对象。
  struct PlainHttpSession;
  // 加密会话重连前需要替换流对象。
  struct SslHttpSession;

  // 借用源镜像环境记录连接和协议错误。
  CephContext* m_cct;
  // 创建多段读完成对象时关联到源镜像。
  ImageCtxT* m_image_ctx;
  // 共享执行引擎承载会话异步操作。
  std::shared_ptr<AsioEngine> m_asio_engine;
  // 原始资源地址在打开时解析。
  std::string m_url;

  // 解析后的协议决定会话类型，主机和路径用于连接与请求。
  UrlSpec m_url_spec;

  // 默认不豁免自签名证书错误。
  bool m_ignore_self_signed_cert = false;

  // 可空的非拥有指针，供特定来源在发送前处理首部。
  HttpProcessorInterface* m_http_processor = nullptr;

  // 串行执行会话状态迁移和收发队列操作。
  boost::asio::strand<boost::asio::io_context::executor_type> m_strand;

  // 加密流使用客户端持有的验证配置。
  boost::asio::ssl::context m_ssl_context;
  // 独占按地址协议选择的会话，关闭操作本身不清空指针。
  std::unique_ptr<HttpSessionInterface> m_http_session;

  // 在工作项入队前写入所有请求共享的目标和身份字段。
  template <typename Fields>
  void initialize_default_fields(Fields& fields) const {
    // 资源路径用于请求目标，主机名用于虚拟主机路由。
    fields.target(m_url_spec.path);
    fields.set(boost::beast::http::field::host, m_url_spec.host);
    // 以当前协议库版本标识发起请求的客户端。
    fields.set(boost::beast::http::field::user_agent,
               BOOST_BEAST_VERSION_STRING);
  }

  // 将长度首部解析为调用方需要的无符号字节数。
  void handle_get_size(int r, Response&& response, uint64_t* size,
                       Context* on_finish);

  // 校验单段响应状态和正文长度后完成该段读取。
  void handle_read(int r, Response&& response, uint64_t byte_offset,
                   uint64_t byte_length, bufferlist* data, Context* on_finish);

  // 将封装后的工作项移交给会话执行队列。
  void issue(std::shared_ptr<Work>&& work);

  // 按协议构造唯一会话并启动解析。
  void create_http_session(Context* on_finish);
  // 无会话时直接完成，否则等待会话执行关闭流程。
  void shut_down_http_session(Context* on_finish);
};

} // namespace migration
} // namespace librbd

extern template class librbd::migration::HttpClient<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_MIGRATION_HTTP_CLIENT_H
