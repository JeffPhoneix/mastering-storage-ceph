// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/async/yield_context.h"
#include "common/Cond.h"
#include "rgw_common.h"
#include "rgw_string.h"
#include "rgw_http_client_types.h"

#include <atomic>
#include <boost/url.hpp>

// 一项请求头由名称和未拼接的值组成。
using param_pair_t = std::pair<std::string, std::string>;
// 顺序容器允许保留多个同名请求头。
using param_vec_t = std::vector<param_pair_t>;

// 创建默认出站管理器并尝试启动工作线程。
void rgw_http_client_init(CephContext *cct);
// 停止全局管理器并配对释放本入口初始化的库资源。
void rgw_http_client_cleanup();

struct rgw_http_req_data;
class RGWHTTPManager;

/**
 * RGWEndpoint - Represents an HTTP endpoint with additional metdata such as connection routing.
 *
 * Wraps boost::urls::url for proper URL manipulation (set_path, set_query,
 * set_host) instead of raw string concatenation.
 *
 * Carries a CURLOPT_CONNECT_TO override for IP-level routing.
 *
 * Fields:
 *  - endpoint_url_lookup_id: The initially configured endpoint URL (immutable).
 *                 Used as a lookup key in RGWRESTConn to find the ResolvedEndpoint
 *                 for health tracking (marking IPs as up/down).
 *  - url:         boost::urls::url for the request URL (mutable via set_path, etc.).
 *  - connect_to:  libcurl CONNECT_TO string (format: "host:port:addr:port").
 */
// 将用于健康跟踪的原始端点与实际发送的 URL 分开保存。
struct RGWEndpoint {
private:
  // 保留配置地址作为查找键，路径或主机改写不改变该键。
  std::string endpoint_url_lookup_id;
  // 请求路径、查询串和主机的修改落在这个可变地址中。
  boost::urls::url url;
  // 非空时指定实际连接目标，保留请求 URL 的主机信息。
  std::string connect_to;

public:
  // 允许先构造空端点，稍后再设置地址。
  RGWEndpoint() = default;

  // 字符串指针入口沿用相同的 URI 解析规则。
  RGWEndpoint(const char* u) : RGWEndpoint(std::string(u)) {}

  // 先保留原始查找键，只有解析成功才填充请求地址。
  RGWEndpoint(const std::string& u) : endpoint_url_lookup_id(u) {
    auto r = boost::urls::parse_uri(u);
    if (r.has_value()) {
      url = r.value();
    }
  }

  // 同时记录连接映射，解析失败也不会撤销已保存的键和映射。
  RGWEndpoint(const std::string& u, const std::string& c)
    : endpoint_url_lookup_id(u), connect_to(c) {
    auto r = boost::urls::parse_uri(u);
    if (r.has_value()) {
      url = r.value();
    }
  }

  // 尝试替换请求地址，解析失败时保留此前的地址。
  void set_url(const std::string& u) {
    auto r = boost::urls::parse_uri(u);
    if (r.has_value()) {
      url = r.value();
    }
    // 仅在原键为空时补入传入文本，这一步不依赖解析成功。
    if (endpoint_url_lookup_id.empty()) {
      endpoint_url_lookup_id = u;
    }
  }

  // 序列化当前可变地址，供传输层使用。
  std::string get_url() const { return std::string(url.buffer()); }
  // 返回原始端点键的借用引用，供连接健康记录定位。
  const std::string& get_endpoint_url_lookup_id() const { return endpoint_url_lookup_id; }

  // 传入已经编码的路径，避免把转义符再次编码。
  void set_path(const std::string& path) { url.set_encoded_path(path); }
  // 更新编码后的查询部分，允许调用方携带前导问号。
  void set_query(const std::string& q) {
    // 空输入保留原查询串。
    if (q.empty()) return;
    // strip leading '?' - if present, boost::urls adds it automatically
    url.set_encoded_query(q[0] == '?' ? q.substr(1) : q);
  }
  // 单独更改 URL 主机，不触碰连接映射。
  void set_host(const std::string& h) { url.set_host(h); }

  // 为后续拼接资源补齐路径分隔符。
  void add_trailing_slash() {
    // 沿用编码后的路径以保留对象键中的转义序列。
    auto path = std::string(url.encoded_path());
    // 空路径也要补为根路径，已有尾斜杠时保持原样。
    if (path.empty() || path.back() != '/') {
      path += '/';
      url.set_encoded_path(path);
    }
  }

  // 设置连接层的主机和端口替换规则。
  void set_connect_to(const std::string& c) { connect_to = c; }
  // 初始化请求时读取映射，空串表示无需覆盖。
  const std::string& get_connect_to() const { return connect_to; }

  friend std::ostream& operator<<(std::ostream& os, const RGWEndpoint& ep) {
    os << "RGWEndpoint: url=" << ep.url.buffer()
       << " endpoint_url_lookup_id=" << (ep.endpoint_url_lookup_id.empty() ? "<empty>" : ep.endpoint_url_lookup_id)
       << " connect_to=" << (ep.connect_to.empty() ? "<empty>" : ep.connect_to);
    return os;
  }
};

// 一个实例绑定一次出站请求，具体收发行为由派生类提供。
class RGWHTTPClient : public RGWIOProvider,
                      public NoDoutPrefix
{
  // 管理器负责建立传输状态并在完成时回写 HTTP 状态。
  friend class RGWHTTPManager;

  // 基类保留的发送缓冲区，当前收发器另用字符串供数。
  bufferlist send_bl;
  // 与基类缓冲区配套的游标，具体发送位置由派生回调管理。
  bufferlist::iterator send_iter;
  // 单独记录是否指定长度，使显式零字节与未知长度可区分。
  bool has_send_len;
  // 初始为零，完成时可写入远端状态或回调错误对应的状态。
  long http_status;
  // 非默认上传方法也可显式要求从回调读取请求体。
  bool send_data_hint{false};
  // 接收暂停前已消费的字节数，恢复重放时按块扣除。
  size_t receive_pause_skip{0}; /* how many bytes to skip next time receive_data is called
                                   due to being paused */

  // 提交时复制给完成通知的外部指针，客户端不释放它。
  void *user_info{nullptr};

  // 初始化后持有一份引用，直到客户端析构才释放。
  rgw_http_req_data *req_data;

  // 初值取自网关配置，选项为假时同时禁用证书链和主机名检查。
  bool verify_ssl; // Do not validate self signed certificates, default to false

  // 自定义可信证书文件路径，初值可来自环境变量。
  std::string ca_path;

  // 启用校验时可配合私钥提交客户端证书。
  std::string client_cert;

  // 与客户端证书成对配置的私钥路径。
  std::string client_key;

  // 客户端预留的原子标记，管理线程实际使用自己的停机标志。
  std::atomic<unsigned> stopped { 0 };

protected:
  // 借用网关配置上下文，供初始化和传输参数选择使用。
  CephContext *cct;

  // 实际发送的方法名也参与上传和无正文模式选择。
  std::string method;
  // 同时携带请求地址和可选连接覆盖规则。
  RGWEndpoint endpoint;

  // 初始地址中协议分隔符之前的部分。
  std::string protocol;
  // 初始地址拆出的主机部分可能包含端口。
  std::string host;
  // 去掉首个路径斜杠后的前缀，非空时补齐尾斜杠。
  std::string resource_prefix;

  // 调用方指定的请求体字节数，须配合长度有效标志使用。
  size_t send_len{0};

  // 提交前积累的头字段，初始化时转换为 curl 链表。
  param_vec_t headers;

  // 总传输期限按秒计，零关闭此项期限。
  long  req_timeout{0L};
  // 连接阶段期限按秒计，零沿用库的默认连接期限。
  long  req_connect_timeout{0L};

  // 读取证书环境并拆分初始地址，供派生请求构造资源路径。
  void init();

  // 声明用于查询请求所属的管理器。
  RGWHTTPManager *get_manager();

  // 绑定引用计数状态并配置句柄，尚未加入传输循环。
  int init_request(rgw_http_req_data *req_data);

  // 派生类按字节接收响应头行，负值将作为本地错误保存。
  virtual int receive_header(void *ptr, size_t len) {
    return 0;
  }
  // 接收响应正文时可请求暂停，默认忽略内容并返回成功。
  virtual int receive_data(void *ptr, size_t len, bool *pause) {
    return 0;
  }

  // 返回填入缓冲区的字节数，零且未请求暂停表示供数结束。
  virtual int send_data(void *ptr, size_t len, bool *pause=nullptr) {
    return 0;
  }

  /* Callbacks for libcurl. */
  // 将库的头行回调转给已登记客户端。
  static size_t receive_http_header(void *ptr,
                                    size_t size,
                                    size_t nmemb,
                                    void *_info);

  // 从重放块扣除已消费前缀后再交付响应数据。
  static size_t receive_http_data(void *ptr,
                                  size_t size,
                                  size_t nmemb,
                                  void *_info);

  // 将上传供数结果转换成字节数或暂停标记。
  static size_t send_http_data(void *ptr,
                               size_t size,
                               size_t nmemb,
                               void *_info);

  // 派生类协调流控时使用请求自身的锁。
  ceph::mutex& get_req_lock();

  /* needs to be called under req_lock() */
  // 持请求锁切换上传方向的期望状态。
  void _set_write_paused(bool pause);
  // 持请求锁切换接收方向的期望状态。
  void _set_read_paused(bool pause);
public:
  // 尚无 HTTP 响应时使用零值。
  static const long HTTP_STATUS_NOSTATUS     = 0;
  // 供上层区分远端认证失败并按服务语义重新映射。
  static const long HTTP_STATUS_UNAUTHORIZED = 401;
  // 资源不存在时仍可读取原始状态。
  static const long HTTP_STATUS_NOTFOUND     = 404;

  // 接收就绪通知使用的通道位。
  static constexpr int HTTPCLIENT_IO_READ    = 0x1;
  // 发送就绪通知使用的通道位。
  static constexpr int HTTPCLIENT_IO_WRITE   = 0x2;
  // 管理器在整次请求结束时使用的控制通道位。
  static constexpr int HTTPCLIENT_IO_CONTROL = 0x4;

  // 析构时发起取消并放弃客户端引用。
  virtual ~RGWHTTPClient();
  // 保存上下文、方法和端点，传输资源在提交时才取得。
  explicit RGWHTTPClient(CephContext *cct,
                         const std::string& _method,
                         const RGWEndpoint& _endpoint);

  std::ostream& gen_prefix(std::ostream& out) const override;


  // 追加而不覆盖已有同名头。
  void append_header(const std::string& name, const std::string& val) {
    headers.push_back(std::pair<std::string, std::string>(name, val));
  }

  // 显式声明上传字节数，传零也会启用长度配置。
  void set_send_length(size_t len) {
    send_len = len;
    has_send_len = true;
  }

  // 为其他方法开启上传提示，关闭提示不会禁用默认上传方法。
  void set_send_data_hint(bool hint) {
    send_data_hint = hint;
  }

  // 读取 HTTP 状态，传输结果另由等待接口返回。
  long get_http_status() const {
    return http_status;
  }

  // 供完成路径在通知等待者前写入状态。
  void set_http_status(long _http_status) {
    http_status = _http_status;
  }

  // 设置出站 TLS 对端校验开关。
  void set_verify_ssl(bool flag) {
    verify_ssl = flag;
  }

  // set request timeout in seconds
  // zero (default) mean that request will never timeout
  // 指定一次传输的总期限，初始化句柄时生效。
  void set_req_timeout(long timeout) {
    req_timeout = timeout;
  }

  // set request for connect phase timeout in seconds. 
  // ensures wrong url hits don't stay alive post this limit
  // 单独约束建立连接的阶段。
  void set_req_connect_timeout(long connect_timeout) {
    req_connect_timeout = connect_timeout;
  }

  // 经全局管理器提交，随后按调用方提供的等待方式取得结果。
  int process(const DoutPrefixProvider* dpp, optional_yield y);

  // 仅对已经绑定请求状态的实例等待，可挂起协程或阻塞线程。
  int wait(const DoutPrefixProvider* dpp, optional_yield y);
  // 请求摘除传输，线程模式下返回时可能尚未完成取消。
  void cancel();
  // 查询请求结果是否已发布，调用前必须已有请求状态。
  bool is_done();

  // 返回借用指针，需要跨越客户端寿命时须另持引用。
  rgw_http_req_data *get_req_data() { return req_data; }

  std::string to_str();

  // 未绑定请求返回参数错误，在途时读取不会等待完成。
  int get_req_retcode();

  // 返回携带连接信息的当前端点引用。
  const RGWEndpoint& get_endpoint() const {
    return endpoint;
  }

  // 整体替换端点时也替换原始查找键和连接规则。
  void set_endpoint(const RGWEndpoint& _endpoint) {
    endpoint = _endpoint;
  }

  // 仅更新端点内的 URL，不重新拆分构造时缓存的前缀。
  void set_url(const std::string& _url) {
    endpoint.set_url(_url);
  }

  // 在提交前选择请求方法。
  void set_method(const std::string& _method) {
    method = _method;
  }

  // 保存外部完成上下文，提交时管理器会另存一份指针。
  void set_io_user_info(void *_user_info) override {
    user_info = _user_info;
  }

  // 取回外部指针，不转移对象所有权。
  void *get_io_user_info() override {
    return user_info;
  }

  // 覆盖初始化时可能从环境取得的可信证书路径。
  void set_ca_path(const std::string& _ca_path) {
    ca_path = _ca_path;
  }

  // 设置出站双向认证使用的证书文件。
  void set_client_cert(const std::string& _client_cert) {
    client_cert = _client_cert;
  }

  // 指定证书配套的私钥，未给出时不会单独配置证书。
  void set_client_key(const std::string& _client_key) {
    client_key = _client_key;
  }
};


// 仅收集调用方关注的响应头，名称匹配忽略大小写。
class RGWHTTPHeadersCollector : public RGWHTTPClient {
public:
  // 头名取分隔符之前的文本。
  typedef std::string header_name_t;
  // 值独立保存，回调结束后仍可访问。
  typedef std::string header_value_t;
  // 指定感兴趣的名称，空集合不会收集任何头。
  typedef std::set<header_name_t, ltstr_nocase> header_spec_t;

  // 构造时复制筛选集合，后续回调使用固定规则。
  RGWHTTPHeadersCollector(CephContext * const cct,
                          const std::string& method,
                          const RGWEndpoint& endpoint,
                          const header_spec_t &relevant_headers)
    : RGWHTTPClient(cct, method, endpoint),
      relevant_headers(relevant_headers) {
  }

  // 返回已收集字段的副本。
  std::map<header_name_t, header_value_t, ltstr_nocase> get_headers() const {
    return found_headers;
  }

  /* Throws std::out_of_range */
  // 按名称取得首个匹配值的引用，缺失时抛出异常。
  const header_value_t& get_header_value(const header_name_t& name) const {
    return found_headers.at(name);
  }

protected:
  // 拆分单行响应头并跳过不关注的字段。
  int receive_header(void *ptr, size_t len) override;

private:
  // 保存本次收集所用的只读名称集合。
  const std::set<header_name_t, ltstr_nocase> relevant_headers;
  // 按忽略大小写的名称保留首次插入的值。
  std::map<header_name_t, header_value_t, ltstr_nocase> found_headers;
};


// 在响应头筛选之外提供字符串上传和缓冲区接收。
class RGWHTTPTransceiver : public RGWHTTPHeadersCollector {
  // 由调用方提供并保持有效，收到的正文按顺序追加。
  bufferlist * const read_bl;
  // 持有上传内容副本，使分批读取不依赖调用方字符串。
  std::string post_data;
  // 下一段尚未发送的字节偏移，从零开始推进。
  size_t post_data_index;

public:
  // 沿用网关的证书校验配置，可另指定要截取的响应头。
  RGWHTTPTransceiver(CephContext * const cct,
                     const std::string& method,
                     const RGWEndpoint& endpoint,
                     bufferlist * const read_bl,
                     const header_spec_t intercept_headers = {})
    : RGWHTTPHeadersCollector(cct, method, endpoint, intercept_headers),
      read_bl(read_bl),
      post_data_index(0) {
  }

  // 此重载允许调用方显式覆盖证书校验选项。
  RGWHTTPTransceiver(CephContext * const cct,
                     const std::string& method,
                     const RGWEndpoint& endpoint,
                     bufferlist * const read_bl,
                     const bool verify_ssl,
                     const header_spec_t intercept_headers = {})
    : RGWHTTPHeadersCollector(cct, method, endpoint, intercept_headers),
      read_bl(read_bl),
      post_data_index(0) {
    set_verify_ssl(verify_ssl);
  }

  // 复制请求体，长度设置和发送偏移不在这里更新。
  void set_post_data(const std::string& _post_data) {
    this->post_data = _post_data;
  }

protected:
  // 每次最多填满本次提供的空间，耗尽后返回零。
  int send_data(void* ptr, size_t len, bool *pause=nullptr) override;

  // 整块追加响应数据，返回零表示接收回调成功。
  int receive_data(void *ptr, size_t len, bool *pause) override {
    read_bl->append((char *)ptr, len);
    return 0;
  }
};

// 保留以提交数据为名的收发器别名。
typedef RGWHTTPTransceiver RGWPostHTTPData;


class RGWCompletionManager;

// 表示单个方向的操作，入队时才转换为双向暂停掩码。
enum RGWHTTPRequestSetState {
  // 零值没有对应的切换动作，传入状态接口会走错误分支。
  SET_NOP = 0,
  // 暂停向远端发送请求体。
  SET_WRITE_PAUSED = 1,
  // 请求恢复上传供数。
  SET_WRITE_RESUME = 2,
  // 暂停向客户端交付响应体。
  SET_READ_PAUSED  = 3,
  // 请求继续接收响应体。
  SET_READ_RESUME  = 4,
};

// 管理出站请求的登记、传输推进、取消和完成通知。
class RGWHTTPManager {
  // 跨线程仅传递编号和状态快照，消费时重新查找请求。
  struct set_state {
    // 编号只在本管理器的登记表内解释。
    uint64_t id;
    // 同时描述发送和接收方向要保留的暂停位。
    int bitmask;

    // 入队时复制目标状态，避免持有待销毁的请求指针。
    set_state(uint64_t _id, int _bitmask) : id(_id), bitmask(_bitmask) {}
  };
  // 借用配置上下文取得事件等待时限等参数。
  CephContext *cct;
  // 可选的协程完成管理器，接收控制通道通知。
  RGWCompletionManager *completion_mgr;
  // 持有多路传输句柄，析构时在停止线程后清理。
  void *multi_handle;
  // 区分直接挂接句柄与唤醒工作线程两种提交路径。
  bool is_started = false;
  // 工作线程在循环边界检查该退出请求。
  std::atomic<unsigned> going_down { 0 };
  // 顺序重复停止时跳过已做过的回收步骤。
  std::atomic<unsigned> is_stopped { 0 };

  // 共享检查待办状态，独占修改登记表、取消列表和编号进度。
  ceph::shared_mutex reqs_lock = ceph::make_shared_mutex("RGWHTTPManager::reqs_lock");
  // 以管理器分配的编号保存请求，完成摘表时释放管理器引用。
  std::map<uint64_t, rgw_http_req_data *> reqs;
  // 每个待取消项额外持有一份引用，直至工作线程处理。
  std::list<rgw_http_req_data *> unregistered_reqs;
  // 独立保护流控队列，提交变更时无需在请求锁内再取登记表锁。
  ceph::mutex reqs_change_state_lock =
    ceph::make_mutex("RGWHTTPManager::reqs_change_state_lock");
  // 保留状态提交顺序，工作线程换出整批后逐项应用。
  std::list<set_state> reqs_change_state;
  // 预留的完成表，当前完成路径直接从登记表摘除请求。
  std::map<uint64_t, rgw_http_req_data *> complete_reqs;
  // 下次登记使用的编号，摘表时不会递减。
  int64_t num_reqs = 0;
  // 下次尝试挂接的确切编号，成功时推进到当前编号加一。
  int64_t max_threaded_req = 0;
  // 下标零供工作线程读取，下标一供提交者写入唤醒信号。
  int thread_pipe[2];

  // 分配编号并登记，实际传输还需挂接句柄。
  void register_request(rgw_http_req_data *req_data);
  // 自行取得登记表写锁后执行完成清理。
  void complete_request(rgw_http_req_data *req_data);
  // 调用者已持有写锁，摘表后交还管理器引用。
  void _complete_request(rgw_http_req_data *req_data);
  // 首次撤销登记时排队并返回真，重复撤销返回假。
  bool unregister_request(rgw_http_req_data *req_data);
  // 在登记表写锁内摘除句柄，未完成的请求按取消收尾。
  void _unlink_request(rgw_http_req_data *req_data);
  // 为直接摘除路径取得写锁。
  void unlink_request(rgw_http_req_data *req_data);
  // 先发布结果和可选 HTTP 状态，再取得表锁摘除。
  void finish_request(rgw_http_req_data *req_data, int r, long http_status = -1);
  // 已持有表锁时使用，不覆盖客户端原有 HTTP 状态。
  void _finish_request(rgw_http_req_data *req_data, int r);
  // 在当前登记表中查找编号，忽略已经退出的请求。
  void _set_req_state(set_state& ss);
  // 把单次传输加入多路句柄，挂接失败返回输入输出错误。
  int link_request(rgw_http_req_data *req_data);

  // 工作线程按状态切换、取消、新挂接的次序处理待办。
  void manage_pending_requests();

  // 将线程入口转交给拥有请求集合的管理器。
  class ReqsThread : public Thread {
    // 借用管理器，所有者等待线程退出后才销毁它。
    RGWHTTPManager *manager;

  public:
    // 创建线程对象时绑定唯一的管理器。
    explicit ReqsThread(RGWHTTPManager *_m) : manager(_m) {}
    // 执行管理器的等待和完成循环。
    void *entry() override;
  };

  // 仅在线程模式创建，停止时等待并删除。
  ReqsThread *reqs_thread = nullptr;

  // 推进多路传输并消费完成消息，正常停机时取消余下请求。
  void *reqs_thread_entry();

  // 向管道写入唤醒信号，请求内容由各队列保存。
  int signal_thread();

public:
  // 创建多路句柄，可选择接入外部完成通知。
  RGWHTTPManager(CephContext *_cct, RGWCompletionManager *completion_mgr = NULL);
  // 析构时先停止工作线程再释放多路句柄。
  ~RGWHTTPManager();

  // 建立唤醒管道并启动工作线程，系统调用失败返回负错误号。
  int start();
  // 唤醒并等待工作线程退出，随后关闭管道。
  void stop();

  // 提交成功只表示已登记并安排传输。
  int add_request(RGWHTTPClient *client);
  // 线程模式将取消移交给工作线程，直接模式当场摘除。
  int remove_request(RGWHTTPClient *client);
  // 持请求锁提交双向状态快照，仅线程模式支持。
  int set_request_state(RGWHTTPClient *client, RGWHTTPRequestSetState state);
};

// 为单次出站请求提供共用全局管理器的入口。
class RGWHTTP
{
public:
  // 提交后不等待响应，空请求视为空操作。
  static int send(RGWHTTPClient *req);
  // 提交成功才进入等待，返回请求完成结果。
  static int process(const DoutPrefixProvider* dpp, RGWHTTPClient *req,
                     optional_yield y);
};
