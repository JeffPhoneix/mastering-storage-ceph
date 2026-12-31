// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/expected.hpp"
#include "rgw_http_client.h"

// 对象迭代器通过这个接口向上传请求交付数据。
class RGWGetDataCB;

// 出站 HTTP 请求基类负责解析响应头并缓存简单请求的响应体。
class RGWHTTPSimpleRequest : public RGWHTTPClient {
protected:
  // 记录头回调解析的最近状态码，基类完成时写入的是基类自己的同名字段。
  int http_status;
  // 保存状态码映射出的本地结果，临时继续应答不更新它。
  int status;

  // 头表读写期间用作用域锁管理提前返回。
  using unique_lock = std::unique_lock<std::mutex>;

  // 互斥保护接收回调写表、完成阶段读取和外部取走头表。
  std::mutex out_headers_lock;
  // 按大写下划线形式的头名存值，同名头只保留最后一次写入。
  std::map<std::string, std::string> out_headers;
  // 保存连接提供的查询参数，追加顺序与向量一致。
  param_vec_t params;

  // 借用转发过程的输入迭代器，空指针表示没有正文可发送。
  bufferlist::iterator *send_iter;

  // 缓存上限初值为零，转发形参不会赋给它，只有长度头会更新它。
  size_t max_response; /* we need this as we don't stream out response */
  // 本请求持有的响应前缀，可在转发结束时移给调用者。
  bufferlist response;

  // 单个头入表后调用，负值会中断接收。
  virtual int handle_header(std::string_view name, std::string_view val);
  // 空行触发整组头回调，默认无需额外处理。
  virtual int handle_headers(const std::map<std::string, std::string>& headers, int http_status) { return 0; }
  // 将额外参数和请求自带参数依次追加到目标查询串。
  void get_params_str(std::map<std::string, std::string>& extra_args, std::string& dest);

public:
  // 初始化出站方法和端点，状态与缓存上限从零开始。
  RGWHTTPSimpleRequest(CephContext *_cct, const std::string& _method, const RGWEndpoint& _endpoint,
                       param_vec_t *_headers, param_vec_t *_params) : RGWHTTPClient(_cct, _method, _endpoint),
                http_status(0), status(0),
                send_iter(NULL),
                max_response(0) {
    // 复制可选头表与参数，调用方无需保留原向量。
    set_headers(_headers);
    set_params(_params);
  }

  // 替换待发头集合，空指针保留现状。
  void set_headers(param_vec_t *_headers) {
    if (_headers)
      headers = *_headers;
  }

  // 复制查询参数，空指针不会清空已保存的参数。
  void set_params(param_vec_t *_params) {
    if (_params)
      params = *_params;
  }

  // 每次接收一行响应头，输入只在回调期间有效。
  int receive_header(void *ptr, size_t len) override;
  // 在缓存上限内保留正文，超出部分不触发暂停。
  int receive_data(void *ptr, size_t len, bool *pause) override;
  // 按传输层提供的容量填入正文，返回实际字节数。
  int send_data(void *ptr, size_t len, bool* pause=nullptr) override;

  // 返回内部缓存引用，其寿命受请求对象约束。
  bufferlist& get_response() { return response; }

  // 取走当前头表并清空请求侧内容。
  void get_out_headers(std::map<std::string, std::string> *pheaders); /* modifies out_headers */

  // 读取原始协议状态，供需要区分具体响应码的调用方使用。
  int get_http_status() { return http_status; }
  // 请求层负错误优先于状态行对应的本地结果。
  int get_status();
};

// 在简单 HTTP 收发之上提供按目标区域重新签名的转发。
class RGWRESTSimpleRequest : public RGWHTTPSimpleRequest {
  // 可选区域组 API 名用于推导出站签名区域。
  std::optional<std::string> api_name;
public:
  // 将转发目标、初始字段和签名区域提示保存在请求中。
  RGWRESTSimpleRequest(CephContext *_cct, const std::string& _method, const RGWEndpoint& _endpoint,
                       param_vec_t *_headers, param_vec_t *_params,
                       std::optional<std::string> _api_name) : RGWHTTPSimpleRequest(_cct, _method, _endpoint, _headers, _params), api_name(_api_name) {}

  // return the http status of the response or an error code from the transport
  // 签名失败或状态码为零才返回错误，非零状态码不保证正文已收齐。
  auto forward_request(const DoutPrefixProvider *dpp, const RGWAccessKey& key, const req_info& info, size_t max_response, bufferlist *inbl, bufferlist *outbl, optional_yield y, std::string service="")
    -> tl::expected<int, int>;
};

// 发送队列取出数据后向生产者报告剩余量的接口。
class RGWWriteDrainCB {
public:
  // 构造时无需绑定具体请求。
  RGWWriteDrainCB() = default;
  // 允许由回调实现的拥有者通过基类释放。
  virtual ~RGWWriteDrainCB() = default;
  // 参数是取数后排队的字节数，通知发生在写锁外。
  virtual void notify(uint64_t pending_size) = 0;
};

// 在请求拥有的环境中构造与目标地址一致的签名头。
class RGWRESTGenerateHTTPHeaders : public DoutPrefix {
  // 借用网关上下文以读取签名配置。
  CephContext *cct;
  // 指向出站环境，最终由请求遍历并复制到发送头。
  RGWEnv *new_env;
  // 指向同一请求的签名信息，含路径、查询参数和扩展头。
  req_info *new_info;
  // 根据 API 名或主机名确定的签名区域。
  std::string region;
  // 签名服务标识决定是否使用 S3 规则。
  std::string service;
  // 持有方法字符串，保证请求信息内的字符指针有效。
  std::string method;
  // 保存已设置资源路径和查询串的目标副本。
  RGWEndpoint endpoint;
  // 初始化使用同名形参拼接路径，当前实现未读取该成员。
  std::string resource;

public:
  // 环境与请求信息由外部请求持有，必须覆盖生成器使用期。
  RGWRESTGenerateHTTPHeaders(CephContext *_cct, RGWEnv *_env, req_info *_info);
  // 同时准备发送端点和带资源前缀的签名路径。
  void init(const std::string& method, const std::string& host,
            const std::string& resource_prefix, const RGWEndpoint& endpoint,
            const std::string& resource, const param_vec_t& params,
            std::optional<std::string> api_name);
  // 规范化附加头，并把扩展头登记到签名信息。
  void set_extra_headers(const std::map<std::string, std::string>& extra_headers);
  // 从原生属性恢复用户元数据与 ACL，策略读取可失败。
  int set_obj_attrs(const DoutPrefixProvider *dpp, std::map<std::string, bufferlist>& rgw_attrs);
  // 合入已转换的 HTTP 属性，保留普通字段的原键名。
  void set_http_attrs(const std::map<std::string, std::string>& http_attrs);
  // 将访问策略按权限分组写成授权头。
  void set_policy(const RGWAccessControlPolicy& policy);
  // 可提供完整正文供签名器计算摘要，失败返回负值。
  int sign(const DoutPrefixProvider *dpp, RGWAccessKey& key, const bufferlist *opt_content);

  // 借用初始化后生成的端点，供请求复制。
  const RGWEndpoint& get_endpoint() const { return endpoint; }
};

// 流式请求将接收交给消费者，并从生产者维护的队列取数发送。
class RGWHTTPStreamRWRequest : public RGWHTTPSimpleRequest {
public:
    // 消费接口允许保留未处理的输入尾部。
    class ReceiveCB;

private:
  // 本类收发实现未使用这把锁，暂停状态由基类请求锁协调。
  ceph::mutex lock =
    ceph::make_mutex("RGWHTTPStreamRWRequest");
  // 保护发送队列、已交付字节数以及流式写入与结束标志。
  ceph::mutex write_lock =
    ceph::make_mutex("RGWHTTPStreamRWRequest::write_lock");
  // 借用响应消费者，收到嵌入元数据长度头时要求它有效。
  ReceiveCB *cb{nullptr};
  // 借用发送进度监听者，取数后在写锁外通知。
  RGWWriteDrainCB *write_drain_cb{nullptr};
  // 保存未消费尾部和本轮新到的正文。
  bufferlist in_data;
  // 预留的块内偏移，当前接收实现没有推进它。
  size_t chunk_ofs{0};
  // 接收进度按字节累计，部分消费时按回调返回值推进。
  size_t ofs{0};
  // 已复制进传输缓冲的累计字节数，用于判断是否仍欠数据。
  uint64_t write_ofs{0};
  // 恢复入口检查的本地标志，底层请求另有实际暂停位。
  bool read_paused{false};
  // 此成员不控制底层发送暂停，发送回调用输出参数请求暂停。
  bool send_paused{false};
  // 开启后暂时空队列仍可等待后续追加。
  bool stream_writes{false};
  // 生产者调用结束接口后置真，队列中仍可有待发字节。
  bool write_stream_complete{false};
protected:
  // 发送前可整体换入正文，提交后由写锁保护追加和取出。
  bufferlist outbl;

  // 从扩展头提取前置元数据的字节数。
  int handle_header(std::string_view name, std::string_view val) override;
  // 头表锁内转交一组响应头及其状态码。
  int handle_headers(const std::map<std::string, std::string>& headers, int http_status) override;
public:
  // 取不到数据时通过暂停标志区分等待和结束。
  int send_data(void *ptr, size_t len, bool *pause) override;
  // 把输入交给消费者，允许其暂停传输或报告部分消费。
  int receive_data(void *ptr, size_t len, bool *pause) override;

  // 流式正文消费者可先接收响应头和元数据边界。
  class ReceiveCB {
    protected:
      // 正文开头附带的元数据字节数，默认没有前缀。
      uint64_t extra_data_len{0};
    public:
      // 消费者初始尚未收到任何头部提示。
      ReceiveCB() = default;
      // 允许通过接口析构派生消费者。
      virtual ~ReceiveCB() = default;
      // 负值报告错误，零表示消费完毕，正值表示本次消费的字节数。
      virtual int handle_data(bufferlist& bl, bool *pause = nullptr) = 0;
      // 默认接受头表，派生类可在正文到达前拒绝应答。
      virtual int handle_headers(const std::map<std::string, std::string>& headers, int http_status) { return 0; }
      // 收到长度扩展头时更新前置数据边界。
      virtual void set_extra_data_len(uint64_t len) {
        extra_data_len = len;
      }
  };

  // 无消费者的构造方式允许后续再绑定回调。
  RGWHTTPStreamRWRequest(CephContext *_cct, const std::string& _method, const RGWEndpoint& _endpoint,
                         param_vec_t *_headers, param_vec_t *_params) : RGWHTTPSimpleRequest(_cct, _method, _endpoint, _headers, _params) {
  }
  // 构造时借用消费者，外部须保持它存活到回调结束。
  RGWHTTPStreamRWRequest(CephContext *_cct, const std::string& _method, const RGWEndpoint& _endpoint, ReceiveCB *_cb,
                         param_vec_t *_headers, param_vec_t *_params) : RGWHTTPSimpleRequest(_cct, _method, _endpoint, _headers, _params),
									cb(_cb) {
  }
  // 析构不接管两个外部回调的所有权。
  virtual ~RGWHTTPStreamRWRequest() override {}

  // 提交前交换整个待发缓冲，原内容交回调用方。
  void set_outbl(bufferlist& _outbl) {
    outbl.swap(_outbl);
  }

  // 安装负责接收头和正文的外部消费者。
  void set_in_cb(ReceiveCB *_cb) { cb = _cb; }
  // 安装负责根据队列余量调节生产速度的回调。
  void set_write_drain_cb(RGWWriteDrainCB *_cb) { write_drain_cb = _cb; }

  // 请求管理器恢复接收，已完成的请求不会重新启动。
  void unpause_receive();

  // 移走输入链并申请恢复可能已暂停的上传。
  void add_send_data(bufferlist& bl);

  // 控制发送回调是否等待后续流式输入。
  void set_stream_write(bool s);

  // 在写锁内读取尚未交给传输层的字节数。
  uint64_t get_pending_send_size();

  /* finish streaming writes */
  // 标记生产结束并申请恢复发送，已声明的总长度仍须满足。
  void finish_write();

  // 空管理器选择公共发送入口，成功仅表示提交。
  virtual int send(RGWHTTPManager *mgr);

  // 等待完成后按非空输出指针提取元数据，最后可移走全部响应头。
  int complete_request(const DoutPrefixProvider* dpp, optional_yield y,
                       std::string *etag = nullptr,
                       real_time *mtime = nullptr,
                       uint64_t *psize = nullptr,
                       std::map<std::string, std::string> *pattrs = nullptr,
                       std::map<std::string, std::string> *pheaders = nullptr);
};

// 将 REST 寻址和延迟签名加入双向流式请求。
class RGWRESTStreamRWRequest : public RGWHTTPStreamRWRequest {
  // 准备阶段复制的可选凭据，发送时才实际签名。
  std::optional<RGWAccessKey> sign_key;
  // 准备完成后才存在，发送入口据此拒绝未初始化的请求。
  std::optional<RGWRESTGenerateHTTPHeaders> headers_gen;
  // 拥有出站头环境，供生成器和请求信息共享。
  RGWEnv new_env;
  // 保存签名用的资源、方法和参数，引用上述环境。
  req_info new_info;

protected:
  // 用于指定签名区域的可选 API 名。
  std::optional<std::string> api_name;
  // 决定桶名进入主机前缀还是资源路径。
  HostStyle host_style;
public:
  // 让请求信息从构造起就关联本请求的独立环境。
  RGWRESTStreamRWRequest(CephContext *_cct, const std::string& _method, const RGWEndpoint& _endpoint, RGWHTTPStreamRWRequest::ReceiveCB *_cb,
                         param_vec_t *_headers, param_vec_t *_params,
                         std::optional<std::string> _api_name, HostStyle _host_style = PathStyle) :
                         RGWHTTPStreamRWRequest(_cct, _method, _endpoint, _cb, _headers, _params),
                         new_info(_cct, &new_env),
                         api_name(_api_name), host_style(_host_style) {
  }
  // 可选凭据和生成器随请求一起销毁。
  virtual ~RGWRESTStreamRWRequest() override {}

  // 字符串入口编码资源，传入正文时会交换其内容。
  int send_prepare(const DoutPrefixProvider *dpp, RGWAccessKey *key, std::map<std::string, std::string>& extra_headers, const std::string& resource, bufferlist *send_data = nullptr /* optional input data */);
  // 对象入口分别编码桶键和对象名，仅完成准备。
  int send_prepare(const DoutPrefixProvider *dpp, RGWAccessKey& key, std::map<std::string, std::string>& extra_headers, const rgw_obj& obj);
  // 签名后提交，签名失败时不会进入发送队列。
  int send(RGWHTTPManager *mgr) override;

  // 对象入口转换为资源字符串后直接准备并提交。
  int send_request(const DoutPrefixProvider *dpp, RGWAccessKey& key, std::map<std::string, std::string>& extra_headers, const rgw_obj& obj, RGWHTTPManager *mgr);
  // 支持可选凭据、指定管理器和可选完整正文的发送入口。
  int send_request(const DoutPrefixProvider *dpp, RGWAccessKey *key, std::map<std::string, std::string>& extra_headers, const std::string& resource, RGWHTTPManager *mgr, bufferlist *send_data = nullptr /* optional input data */);

  // 声明用于补充查询参数的接口。
  void add_params(param_vec_t *params);

private:
  // 内部入口接收已编码资源，准备寻址、头和可选正文。
  int do_send_prepare(const DoutPrefixProvider *dpp, RGWAccessKey *key, std::map<std::string, std::string>& extra_headers, const std::string& resource, bufferlist *send_data = nullptr /* optional input data */);
};

// 固定使用 GET 的流式读取请求。
class RGWRESTStreamReadRequest : public RGWRESTStreamRWRequest {
public:
  // 允许为对象读取指定桶寻址模式。
  RGWRESTStreamReadRequest(CephContext *_cct, const RGWEndpoint& _endpoint, ReceiveCB *_cb, param_vec_t *_headers,
		param_vec_t *_params, std::optional<std::string> _api_name,
                HostStyle _host_style = PathStyle) : RGWRESTStreamRWRequest(_cct, "GET", _endpoint, _cb, _headers, _params, _api_name, _host_style) {}
};

// 只请求响应头的流式查询。
class RGWRESTStreamHeadRequest : public RGWRESTStreamRWRequest {
public:
  // 固定使用 HEAD 并沿用基类默认的路径寻址。
  RGWRESTStreamHeadRequest(CephContext *_cct, const RGWEndpoint& _endpoint, ReceiveCB *_cb, param_vec_t *_headers,
		param_vec_t *_params, std::optional<std::string> _api_name) : RGWRESTStreamRWRequest(_cct, "HEAD", _endpoint, _cb, _headers, _params, _api_name) {}
};

// 由调用方选择方法的流式发送请求。
class RGWRESTStreamSendRequest : public RGWRESTStreamRWRequest {
public:
  // 透传方法、接收回调和寻址模式以支持不同写操作。
  RGWRESTStreamSendRequest(CephContext *_cct, const std::string& method,
                           const RGWEndpoint& _endpoint,
                           ReceiveCB *_cb, param_vec_t *_headers, param_vec_t *_params,
                           std::optional<std::string> _api_name,
                           HostStyle _host_style = PathStyle) : RGWRESTStreamRWRequest(_cct, method, _endpoint, _cb, _headers, _params, _api_name, _host_style) {}
};

// 面向对象迭代读取的 S3 流式上传请求。
class RGWRESTStreamS3PutObj : public RGWHTTPStreamRWRequest {
  // 为 PUT 签名提供区域提示。
  std::optional<std::string> api_name;
  // 决定上传时桶名所在的主机或路径位置。
  HostStyle host_style;
  // 请求拥有的对象迭代回调，准备就绪前为空。
  RGWGetDataCB *out_cb;
  // 持有上传所需的属性头、授权头和日期。
  RGWEnv new_env;
  // 关联上传环境，供签名器读取路径和扩展字段。
  req_info new_info;
  // 生成器借用前两个成员，随请求一起释放。
  RGWRESTGenerateHTTPHeaders headers_gen;
public:
  // 初始化上传上下文，此时还没有建立对象数据回调。
  RGWRESTStreamS3PutObj(CephContext *_cct, const std::string& _method, const RGWEndpoint& _endpoint, param_vec_t *_headers,
		param_vec_t *_params, std::optional<std::string> _api_name,
                HostStyle _host_style) : RGWHTTPStreamRWRequest(_cct, _method, _endpoint, nullptr, _headers, _params),
                api_name(_api_name), host_style(_host_style),
                out_cb(NULL), new_info(cct, &new_env), headers_gen(_cct, &new_env, &new_info) {}
  // 释放由准备阶段分配的上传回调。
  ~RGWRESTStreamS3PutObj() override;

  // 根据桶与对象名设置 PUT 地址和签名上下文。
  void send_init(const rgw_obj& obj);
  // 从 RGW 属性提取元数据及策略后准备回调。
  void send_ready(const DoutPrefixProvider *dpp, RGWAccessKey& key, std::map<std::string, bufferlist>& rgw_attrs);
  // 接收已经分开的 HTTP 属性与访问策略。
  void send_ready(const DoutPrefixProvider *dpp, RGWAccessKey& key, const std::map<std::string, std::string>& http_attrs,
                  RGWAccessControlPolicy& policy);
  // 使用已装入的头签名并创建数据回调。
  void send_ready(const DoutPrefixProvider *dpp, RGWAccessKey& key);

  // 按寻址、属性和签名的顺序完成上传初始化。
  void put_obj_init(const DoutPrefixProvider *dpp, RGWAccessKey& key, const rgw_obj& obj, std::map<std::string, bufferlist>& attrs);

  // 返回借用指针，供对象迭代器向该请求投递分片。
  RGWGetDataCB *get_out_cb() { return out_cb; }
};
