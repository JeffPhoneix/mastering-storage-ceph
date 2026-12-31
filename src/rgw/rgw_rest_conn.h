// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_rest_client.h"
#include "common/ceph_json.h"
#include "common/RefCountedObj.h"
#include "include/common_fwd.h"
#include "rgw_sal_fwd.h"

#include <atomic>
#include <boost/asio/ip/address.hpp>

class RGWSI_Zone;

// 将远端返回的 JSON 正文解析为调用方指定的类型。
template<class T>
inline int parse_decode_json(T& t, bufferlist& bl)
{
  JSONParser p;
  // 正文语法无效时不进入对象解码。
  if (!p.parse(bl)) {
    return -EINVAL;
  }

  try {
    // 按目标类型的解码约定读取已解析节点。
    decode_json_obj(t, &p);
  // 字段结构不符合目标类型时也统一返回参数错误。
  } catch (JSONDecoder::err& e) {
    return -EINVAL;
  }
  return 0;
}

// 描述以空键为结束标记的查询参数数组元素。
struct rgw_http_param_pair {
  // 借用键字符串，空指针表示数组到此结束。
  const char *key;
  // 值指针为空表示只有名称的参数。
  const char *val;
};

// append a null-terminated rgw_http_param_pair list into a list of string pairs
// 向已有向量追加参数副本，保留原有元素。
inline void append_param_list(param_vec_t& params, const rgw_http_param_pair* pp)
{
  // 数组指针为空或当前键为空时停止遍历。
  while (pp && pp->key) {
    std::string k = pp->key;
    // 将缺省值转换为空串，拼查询串时只输出键。
    std::string v = (pp->val ? pp->val : "");
    // 复制后的字符串归向量所有，后续不再依赖原数组。
    params.emplace_back(make_pair(std::move(k), std::move(v)));
    ++pp;
  }
}

// copy a null-terminated rgw_http_param_pair list into a list of std::string pairs
// 从可空的参数数组生成独立向量。
inline param_vec_t make_param_list(const rgw_http_param_pair* pp)
{
  param_vec_t params;
  // 复用追加逻辑处理结束标记与空值。
  append_param_list(params, pp);
  return params;
}

// 将有序键值映射转换为请求使用的参数序列。
inline param_vec_t make_param_list(const std::map<std::string, std::string> *pp)
{
  param_vec_t params;
  // 没有映射时返回空序列。
  if (!pp) {
    return params;
  }
  // 按映射遍历顺序复制每对参数。
  for (auto iter : *pp) {
    params.emplace_back(make_pair(iter.first, iter.second));
  }
  return params;
}

// Build a CURLOPT_CONNECT_TO entry "host:port:addr:port". libcurl requires
// IPv6 addresses to be enclosed in brackets.
// 创建仅改变传输目标地址的连接提示，端口保持不变。
std::string make_connect_to(const std::string& host, uint16_t port,
                            const boost::asio::ip::address& addr);

/**
 * ResolvedIP - Per-IP connection status tracking.
 *
 * Each resolved IP address has its own failure status. An IP is considered
 * "down" if last_failure is non-zero and less than rgw_rest_conn_ip_fail_timeout_secs old.
 * After the timeout, the IP becomes eligible for retry.
 */
// 同一端点的不同解析地址分别记账，允许单个地址退避。
struct ResolvedIP {
  // 同时用作传输层连接提示和失败反馈的匹配键。
  std::string connect_to;  // Pre-computed "host:port:ip:port" for CURLOPT_CONNECT_TO
  // 原子保存最近失败的实时时刻，零表示当前无失败标记。
  mutable std::atomic<ceph::real_time> last_failure;

  // 空记录初始可选，尚无指定的地址映射。
  ResolvedIP() : last_failure(ceph::real_clock::zero()) {}

  // 新解析到的地址从未失败状态开始参与轮询。
  explicit ResolvedIP(std::string _connect_to)
    : connect_to(std::move(_connect_to)), last_failure(ceph::real_clock::zero()) {}

  // Move & assignment operations (required because std::atomic is not movable)
  // 移交映射字符串并取出原子时间值，供向量移动元素。
  ResolvedIP(ResolvedIP&& o) noexcept
    : connect_to(std::move(o.connect_to)), last_failure(o.last_failure.load()) {}

  // 替换映射时同步继承对应地址的失败时间快照。
  ResolvedIP& operator=(ResolvedIP&& o) noexcept {
    connect_to = std::move(o.connect_to);
    last_failure.store(o.last_failure.load());
    return *this;
  }

  // Delete copy (std::atomic is not copyable)
  // 禁止复制构造含原子状态的地址记录。
  ResolvedIP(const ResolvedIP&) = delete;
  // 赋值只能显式移动，不能复制原子成员。
  ResolvedIP& operator=(const ResolvedIP&) = delete;

  // 再次失败会从当前时刻重新计算退避窗口。
  void mark_down() const { last_failure.store(ceph::real_clock::now()); }
  // 清零后下一次选址可立即使用该地址。
  void mark_up() const { last_failure.store(ceph::real_clock::zero()); }
};

/**
 * ResolvedEndpoint - A zone endpoint URL with its resolved IP addresses.
 *
 * Tracks per-IP connection status. An endpoint is considered "down" only when
 * ALL of its IPs are marked as failed (within the retry timeout window).
 */
// 以配置 URL 为单位组织地址轮询及近期失败信息。
struct ResolvedEndpoint {
  // 保存未拼接请求路径的原地址，供失败时反查。
  std::string url;                // e.g., "https://s3.abc.com:8443"
  // 解析得到的协议用于选择缺省端口。
  std::string scheme;             // e.g., "https"
  // 解析主机名和构造连接映射时共用这个值。
  std::string host;               // e.g., "s3.abc.com"
  // 解析前端口为负，未显式指定时按协议补齐。
  int port = -1;                  // e.g., 8443
  // 空列表允许传输层自行解析，非空时可逐地址退避。
  std::vector<ResolvedIP> resolved_ips;  // Per-IP connect_to strings with health status
  // 同一端点的请求共享原子轮询序号，取模后才是地址下标。
  mutable std::atomic<size_t> ip_rr_index{0};    // round-robin index for IPs
  // 汇总时间仅决定是否逐项检查，单个地址失败不会直接封禁整个端点。
  mutable std::atomic<ceph::real_time> last_failure_time; // most recent IP failure seen on this endpoint

  // 初始汇总时间为零，选址可走快速判断。
  ResolvedEndpoint() : last_failure_time(ceph::real_clock::zero()) {}

  // Custom move constructor (required because of atomics in ResolvedIP)
  // 移动端点时连同地址列表一起保留轮询进度和最近失败时间。
  ResolvedEndpoint(ResolvedEndpoint&& other) noexcept
    : url(std::move(other.url)),
      scheme(std::move(other.scheme)),
      host(std::move(other.host)),
      port(other.port),
      resolved_ips(std::move(other.resolved_ips)),
      ip_rr_index(other.ip_rr_index.load()),
      last_failure_time(other.last_failure_time.load())
  {}

  // Custom move assignment
  // 用来源端点的解析结果和状态快照替换当前条目。
  ResolvedEndpoint& operator=(ResolvedEndpoint&& other) noexcept {
    url = std::move(other.url);
    scheme = std::move(other.scheme);
    host = std::move(other.host);
    port = other.port;
    // 整体接管包含逐地址失败时间的列表。
    resolved_ips = std::move(other.resolved_ips);
    // 原子计数和时间各自读取，不构成联合快照。
    ip_rr_index.store(other.ip_rr_index.load());
    last_failure_time.store(other.last_failure_time.load());
    return *this;
  }

  // Delete copy operations
  // 端点内含独立的原子状态，因此禁止复制构造。
  ResolvedEndpoint(const ResolvedEndpoint&) = delete;
  // 禁用复制赋值以保留显式的状态移交方式。
  ResolvedEndpoint& operator=(const ResolvedEndpoint&) = delete;

  // Find IP status by connect_to string
  // 通过请求实际采用的连接映射定位失败地址。
  ResolvedIP* find_ip_status(const std::string& connect_to_str) {
    // 在当前端点内逐一比较完整映射字符串。
    for (auto& ip : resolved_ips) {
      // 返回向量元素的借用指针，供调用方更新其原子时间。
      if (ip.connect_to == connect_to_str) return &ip;
    }
    // 无匹配时调用者会退回到标记该端点全部地址。
    return nullptr;
  }
};

// 封装远端身份、端点选择及区域间 REST 请求的提交和回收。
class RGWRESTConn
{
  // 借用网关上下文，读取连接和退避配置。
  CephContext *cct;
  // 连接级轮询序号先递增再对端点数取模。
  std::atomic<int64_t> endpoint_rr_index = { 0 }; // Round-robin counter for resolved_endpoints
  // 记录是否进入无地址提示的回退阶段，用于抑制重复切换日志。
  std::atomic<bool> in_endpoint_fallback = { false }; // Set while no endpoint has a usable IP
  // 持有配置端点和构造时解析出的地址集合。
  std::vector<ResolvedEndpoint> resolved_endpoints;
  // 发往目标端点时使用的签名凭据。
  RGWAccessKey key;
  // 来源区域组标识，可作为系统参数传给远端。
  std::string self_zone_group;
  // 标识远端区域，供区分不同连接的选址记录。
  std::string remote_id;
  // 目标区域组的可选 API 名，影响签名区域。
  std::optional<std::string> api_name;
  // 控制对象请求采用路径还是虚拟主机寻址。
  HostStyle host_style;

  // 构造期间逐个解析地址，失败时保留相应 URL 条目。
  void resolve_endpoints(void);

public:

  // 驱动存在时从本区域取得系统凭据和来源区域组。
  RGWRESTConn(CephContext *_cct,
              rgw::sal::Driver* driver,
              const std::string& _remote_id,
              const std::list<std::string>& endpoints,
              std::optional<std::string> _api_name,
              HostStyle _host_style = PathStyle);
  // 由调用方直接提供签名凭据与区域组，适用于临时转发连接。
  RGWRESTConn(CephContext *_cct,
	      const std::string& _remote_id,
	      const std::list<std::string>& endpoints,
	      RGWAccessKey _cred,
	      std::string _zone_group,
	      std::optional<std::string> _api_name,
	      HostStyle _host_style = PathStyle);

  // custom move needed for atomic
  // 移动构造保留原连接的轮询位置和回退状态。
  RGWRESTConn(RGWRESTConn&& other);
  // 移动赋值会替换当前地址集合与凭据。
  RGWRESTConn& operator=(RGWRESTConn&& other);
  // 支持通过基类释放不同参数策略的连接。
  virtual ~RGWRESTConn() = default;

  // 应传入新端点，set_url 不清除旧连接提示，也不覆盖已有的失败查找键。
  int get_endpoint(RGWEndpoint& endpoint);
  // 按值取端点的便捷形式不转交选址错误码。
  RGWEndpoint get_endpoint();
  // 只读借用全部配置记录，地址失败时间仍可被并发更新。
  const std::vector<ResolvedEndpoint>& get_resolved_endpoints() const { return resolved_endpoints; }
  // 按完整配置 URL 查找记录，未找到返回空指针。
  ResolvedEndpoint* find_resolved_endpoint(const std::string& url);
  // 先按原 URL 定位端点，命中端点却匹配不到连接映射时才标记其全部地址。
  void set_endpoint_unconnectable(const RGWEndpoint& endpoint);
  // 取得生成来源系统参数所需的区域组标识。
  const std::string& get_self_zonegroup() {
    return self_zone_group;
  }
  // 返回构造时保存的远端标识。
  const std::string& get_remote_id() {
    return remote_id;
  }
  // 向请求准备阶段提供连接持有的签名密钥引用。
  RGWAccessKey& get_key() {
    return key;
  }

  // 按值取得可选的目标签名区域提示。
  std::optional<std::string> get_api_name() const {
    return api_name;
  }

  // 读取构造对象请求时应采用的桶寻址方式。
  HostStyle get_host_style() {
    return host_style;
  }

  // 资源封装借用连接所用的网关上下文。
  CephContext *get_ctx() {
    return cct;
  }
  // 统计配置的 URL 数量，包括没有解析出地址的项。
  size_t get_endpoint_count() const { return resolved_endpoints.size(); }

  // 默认附加有效身份和来源区域组，外部 S3 连接可覆盖此策略。
  virtual void populate_params(param_vec_t& params, const rgw_owner* uid, const std::string& zonegroup);

  /* sync request */
  // 转发调用等待应答，返回值区分原始 HTTP 状态与本地失败。
  auto forward(const DoutPrefixProvider *dpp, const rgw_owner& uid,
               const req_info& info, size_t max_response,
               bufferlist *inbl, bufferlist *outbl, optional_yield y)
    -> tl::expected<int, int>;

  /* sync request */
  // IAM 转发显式指定签名服务，不额外注入普通区域参数。
  auto forward_iam(const DoutPrefixProvider *dpp, const req_info& info,
                   size_t max_response, bufferlist *inbl,
                   bufferlist *outbl, optional_yield y)
    -> tl::expected<int, int>;

  /* async requests */
  // 仅准备 PUT 寻址，调用者还需设置属性并提交。
  int put_obj_send_init(const rgw_obj& obj, const rgw_http_param_pair *extra_params, RGWRESTStreamS3PutObj **req);
  // 带身份及属性初始化上传请求，成功时移交待提交的请求指针。
  int put_obj_async_init(const DoutPrefixProvider *dpp, const rgw_owner& uid, const rgw_obj& obj,
                         std::map<std::string, bufferlist>& attrs, RGWRESTStreamS3PutObj **req);
  // 等待上传结果并释放请求，失败时同样消耗该指针。
  int complete_request(const DoutPrefixProvider* dpp,
                       RGWRESTStreamS3PutObj *req, std::string& etag,
                       ceph::real_time *mtime, optional_yield y);

  /* pick an IP to 'connect-to' given the endpoint url */
  // 按开关与失败窗口选择地址，找不到时不添加连接提示。
  void populate_connect_to(RGWEndpoint& endpoint, ResolvedEndpoint& res_ep);

  // 汇集远端对象读取需要的身份、同步条件及响应消费方式。
  struct get_obj_params {
    // 可选有效所有者，用于区域间系统参数。
    const rgw_owner *uid{nullptr};
    // 可另行指定远端权限检查所依据的用户。
    const rgw_user *perm_check_uid{nullptr};
    // 借用入站请求以复制允许转发的扩展头。
    req_info *info{nullptr};
    // 非空时要求对象在指定时刻之后修改过。
    const ceph::real_time *mod_ptr{nullptr};
    // 非空时要求对象在指定时刻之后未再修改。
    const ceph::real_time *unmod_ptr{nullptr};
    // 两种时间条件默认都输出纳秒精度。
    bool high_precision_time{true};

    // 非空时形成实体标记匹配条件。
    std::string etag;

    // 目标区域短标识，零表示省略该请求头。
    uint32_t mod_zone_id{0};
    // 目标放置组版本，零时不传递版本提示。
    uint64_t mod_pg_ver{0};

    // 要求远端把元数据附在对象正文之前。
    bool prepend_metadata{false};
    // 为真使用 GET，默认使用 HEAD。
    bool get_op{false};
    // 额外请求区域同步所需的对象统计信息。
    bool rgwx_stat{false};
    // 控制是否向远端附加清单同步开关。
    bool sync_manifest{false};
    // 控制是否附加云分层对象同步开关。
    bool sync_cloudtiered{false};

    // 默认请求远端跳过解密。
    bool skip_decrypt{true};
    // 借用响应消费者，若有前置元数据长度头则必须提供。
    RGWHTTPStreamRWRequest::ReceiveCB *cb{nullptr};

    // 显式启用后才发送范围头，允许零到零表示首字节。
    bool range_is_set{false};
    // 请求范围起点，以字节为单位。
    uint64_t range_start{0};
    // 请求范围末字节的位置，包含该字节。
    uint64_t range_end{0};
    // 可选目标区域轨迹，用于构造尚未复制到目标的条件。
    rgw_zone_set_entry *dst_zone_trace{nullptr};
  };

  // 可选择仅准备或立即提交，成功后由调用方管理返回的请求。
  int get_obj(const DoutPrefixProvider *dpp, const rgw_obj& obj, const get_obj_params& params, bool send, RGWRESTStreamRWRequest **req);

  // 兼容分散参数的调用方式，实际传递的选项以结构体赋值为准。
  int get_obj(const DoutPrefixProvider *dpp, const rgw_owner* uid,
              const rgw_user* perm_check_uid,
              req_info *info /* optional */, const rgw_obj& obj,
              const ceph::real_time *mod_ptr, const ceph::real_time *unmod_ptr,
              uint32_t mod_zone_id, uint64_t mod_pg_ver,
              bool prepend_metadata, bool get_op, bool rgwx_stat, bool sync_manifest,
              bool skip_decrypt, rgw_zone_set_entry *dst_zone_trace, bool sync_cloudtiered,
              bool send, RGWHTTPStreamRWRequest::ReceiveCB *cb, RGWRESTStreamRWRequest **req);
  // 等待对象请求并释放它，各元数据输出均可按需省略。
  int complete_request(const DoutPrefixProvider* dpp,
                       RGWRESTStreamRWRequest *req,
                       std::string *etag,
                       ceph::real_time *mtime,
                       uint64_t *psize,
                       std::map<std::string, std::string> *pattrs,
                       std::map<std::string, std::string> *pheaders,
                       optional_yield y);

  // 以 GET 读取资源并将响应追加到指定缓冲，允许附带输入。
  int get_resource(const DoutPrefixProvider *dpp,
                   const std::string& resource,
		   param_vec_t *extra_params,
                   std::map<std::string, std::string>* extra_headers,
                   bufferlist& bl,
                   bufferlist *send_data,
                   RGWHTTPManager *mgr,
                   optional_yield y);

  // 指定方法访问资源并等待完成，提供的输入缓冲可被请求接管。
  int send_resource(const DoutPrefixProvider *dpp,
                   const std::string& method,
                   const std::string& resource,
		           rgw_http_param_pair *extra_params,
                   std::map<std::string, std::string>* extra_headers,
                   bufferlist& bl,
                   bufferlist *send_data,
                   RGWHTTPManager *mgr,
                   optional_yield y);

  // 读取可带正文的资源并把 JSON 结果解码到目标对象。
  template <class T>
  int get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, param_vec_t *params,
                        bufferlist *in_data, optional_yield y, T& t);
  // 不带正文时只需提供查询参数和目标对象。
  template <class T>
  int get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, param_vec_t *params,
                        optional_yield y, T& t);
  // 接受空键终止的参数数组并复用向量入口。
  template <class T>
  int get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, const rgw_http_param_pair *pp,
                        optional_yield y, T& t);

private:
  // 按需将来源区域组编码为系统查询参数。
  void populate_zonegroup(param_vec_t& params, const std::string& zonegroup) {
    // 区域组为空时完全省略该键。
    if (!zonegroup.empty()) {
      params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "zonegroup", zonegroup));
    }
  }
  // 将有效所有者转换成远端识别的身份参数。
  void populate_uid(param_vec_t& params, const rgw_owner* uid) {
    // 空指针表示不附带用户身份。
    if (uid) {
      params.emplace_back(RGW_SYS_PARAM_PREFIX "uid", to_string(*uid));
    }
  }
};

// 连接普通 S3 服务时保留签名和选址，但关闭默认的区域参数注入。
class S3RESTConn : public RGWRESTConn {

public:

  // 使用驱动取得凭据，同时沿用指定的桶寻址方式。
  S3RESTConn(CephContext *_cct, rgw::sal::Driver* driver, const std::string& _remote_id, const std::list<std::string>& endpoints, std::optional<std::string> _api_name, HostStyle _host_style = PathStyle) :
    RGWRESTConn(_cct, driver, _remote_id, endpoints, _api_name, _host_style) {}
  // 允许外部 S3 目标使用单独提供的访问凭据。
  S3RESTConn(CephContext *_cct, const std::string& _remote_id, const std::list<std::string>& endpoints, RGWAccessKey _cred, std::string _zone_group, std::optional<std::string> _api_name, HostStyle _host_style = PathStyle):
    RGWRESTConn(_cct, _remote_id, endpoints, _cred, _zone_group, _api_name, _host_style) {}
  // 地址与凭据由连接基类统一释放。
  ~S3RESTConn() override = default;

  // 保留调用者已有参数，不自动增加内部用户和区域组字段。
  void populate_params(param_vec_t& params, const rgw_owner* uid,
                       const std::string& zonegroup) override {
    // do not populate any params in S3 REST Connection.
    return;
  }
};


// 先等待资源读取结束，再解析成功响应的正文。
template<class T>
int RGWRESTConn::get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, param_vec_t *params,
                                   bufferlist *in_data, optional_yield y, T& t)
{
  bufferlist bl;
  // 不提供额外头和专用管理器，按连接默认路径获取资源。
  int ret = get_resource(dpp, resource, params, nullptr, bl, in_data, nullptr, y);
  // 请求失败时直接保留原错误，避免解码错误响应。
  if (ret < 0) {
    return ret;
  }

  // 解码历次接收累积的缓冲，若重试前已收过错误正文，最终成功仍可能解析失败。
  ret = parse_decode_json(t, bl);
  // 网络成功后仍可能因 JSON 结构不匹配失败。
  if (ret < 0) {
    return ret;
  }

  return 0;
}

// 无正文的向量入口将输入指针留空。
template<class T>
int RGWRESTConn::get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, param_vec_t *params,
                                   optional_yield y, T& t)
{
  return get_json_resource(dpp, resource, params, nullptr, y, t);
}

// 把参数数组适配到不带正文的向量入口。
template<class T>
int RGWRESTConn::get_json_resource(const DoutPrefixProvider *dpp, const std::string& resource, const rgw_http_param_pair *pp,
                                   optional_yield y, T& t)
{
  // 复制参数确保在同步读取期间有独立存储。
  param_vec_t params = make_param_list(pp);
  // 复用同一套取回及解码错误处理。
  return get_json_resource(dpp, resource, &params, y, t);
}

// 将流式响应各批数据按到达顺序归入一个缓冲链。
class RGWStreamIntoBufferlist : public RGWHTTPStreamRWRequest::ReceiveCB {
  // 借用目标缓冲，其寿命必须覆盖全部接收回调。
  bufferlist& bl;
public:
  // 创建时绑定最终保存响应的缓冲。
  explicit RGWStreamIntoBufferlist(bufferlist& _bl) : bl(_bl) {}
  // 接收全部输入，不请求暂停。
  int handle_data(bufferlist& inbl, bool *pause) override {
    // 移交缓冲链而非仅借用本次输入。
    bl.claim_append(inbl);
    // 返回移交后剩余的零长度，表示这批数据已全部消费。
    return inbl.length();
  }
};

// 通过引用计数使 GET 请求及其接收缓冲跨越协程挂起点。
class RGWRESTReadResource : public RefCountedObject, public RGWIOProvider {
  // 沿用连接上下文构造底层读请求。
  CephContext *cct;
  // 借用连接以取得密钥并反馈端点失败。
  RGWRESTConn *conn;
  // 保存将在提交时编码的资源路径。
  std::string resource;
  // 构造时复制业务参数，再按连接策略追加系统参数。
  param_vec_t params;
  // 保存提交签名前需要合并的附加头。
  std::map<std::string, std::string> headers;
  // 持有回调逐批收集的响应，供等待或解码入口读取。
  bufferlist bl;
  // 接收回调绑定上面的成员缓冲。
  RGWStreamIntoBufferlist cb;

  // 可选的外部调度器，空指针选择默认管理器。
  RGWHTTPManager *mgr;
  // 内嵌请求与包装对象共同存活，端点在构造时选定。
  RGWRESTStreamReadRequest req;

  // 两种参数来源共用的读请求初始化步骤。
  void init_common(param_vec_t *extra_headers);

public:
  // 从空键终止数组建立待提交的 GET 请求。
  RGWRESTReadResource(RGWRESTConn *_conn,
		      const std::string& _resource,
		      const rgw_http_param_pair *pp,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr);

  // 从参数向量复制请求配置，调用方可随后释放原向量。
  RGWRESTReadResource(RGWRESTConn *_conn,
		      const std::string& _resource,
		      param_vec_t& _params,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr);
  // 包装对象释放时一并销毁成员请求和接收缓冲。
  ~RGWRESTReadResource() = default;

  // 返回底层请求对应的 I/O 标识，供协程关联完成事件。
  rgw_io_id get_io_id(int io_type) {
    return req.get_io_id(io_type);
  }

  // 将协程提供的上下文指针保存到底层请求。
  void set_io_user_info(void *user_info) override {
    req.set_io_user_info(user_info);
  }

  // 取回与当前请求关联的外部上下文。
  void *get_io_user_info() override {
    return req.get_io_user_info();
  }

  // 在传输完成后检查状态并按目标类型解码。
  template <class T>
  int decode_resource(T *dest);

  // 提交并等待 GET 完成，正文仍留在成员缓冲中。
  int read(const DoutPrefixProvider *dpp, optional_yield y);

  // 只提交读取，成功后需继续持有本对象等待完成。
  int aio_read(const DoutPrefixProvider *dpp);

  std::string to_str() {
    return req.to_str();
  }

  // 取得远端原始 HTTP 状态码。
  int get_http_status() {
    return req.get_http_status();
  }

  // 等待异步读取，只有请求与响应状态都通过时才交出原始正文。
  int wait(const DoutPrefixProvider* dpp, bufferlist *pbl, optional_yield y) {
    // 先等到底层完成，避免与接收回调并发访问缓冲。
    int ret = req.wait(dpp, y);
    // 底层失败时不写调用方的输出。
    if (ret < 0) {
      // 仅内部错误触发连接的地址退避记录。
      if (ret == -ERR_INTERNAL_ERROR) {
        conn->set_endpoint_unconnectable(req.get_endpoint());
      }
      return ret;
    }

    // 再检查请求层和响应状态的合并结果。
    if (req.get_status() < 0) {
      return req.get_status();
    }
    // 复制缓冲链到输出，包装对象仍保留正文。
    *pbl = bl;
    return 0;
  }

  // 等待异步读取并将成功响应解码到指定对象。
  template <class T>
  int wait(const DoutPrefixProvider* dpp, T *dest, optional_yield y);

  // 将同步读取与类型解码合为一步。
  template <class T>
  int fetch(const DoutPrefixProvider *dpp, T *dest, optional_yield y);
};


// 从已收齐的资源响应中生成类型化结果。
template <class T>
int RGWRESTReadResource::decode_resource(T *dest)
{
  // 在解释正文之前先查询最终状态。
  int ret = req.get_status();
  // 失败响应不应作为成功资源解码。
  if (ret < 0) {
    return ret;
  }
  // 将成员缓冲中的 JSON 写入调用者的目标对象。
  ret = parse_decode_json(*dest, bl);
  // 格式或字段错误仍作为读取结果返回。
  if (ret < 0) {
    return ret;
  }
  return 0;
}

// 同步取得资源并在传输成功后解码。
template <class T>
int RGWRESTReadResource::fetch(const DoutPrefixProvider *dpp, T *dest, optional_yield y)
{
  // 先提交并等待，保证响应缓冲不再追加。
  int ret = read(dpp, y);
  // 请求失败时保留原返回值。
  if (ret < 0) {
    return ret;
  }

  // 复用与异步等待一致的解码路径。
  ret = decode_resource(dest);
  // 解码失败时不能把本次获取报告为成功。
  if (ret < 0) {
    return ret;
  }
  return 0;
}

// 对已提交的读请求等待完成并交付类型化结果。
template <class T>
int RGWRESTReadResource::wait(const DoutPrefixProvider* dpp, T *dest,
                              optional_yield y)
{
  // 等待成员请求，不会重新发起 GET。
  int ret = req.wait(dpp, y);
  // 底层失败时跳过成功正文解码。
  if (ret < 0) {
    // 内部错误需反馈给连接，供后续选址避开失败地址。
    if (ret == -ERR_INTERNAL_ERROR) {
      conn->set_endpoint_unconnectable(req.get_endpoint());
    }
    return ret;
  }

  // 等待成功后再检查状态并解析成员缓冲。
  ret = decode_resource(dest);
  // 将状态或解码错误传回等待者。
  if (ret < 0) {
    return ret;
  }
  return 0;
}

// 通过引用计数维持带方法和正文的资源请求直到协程消费结果。
class RGWRESTSendResource : public RefCountedObject, public RGWIOProvider {
  // 从连接借用上下文构造流式请求。
  CephContext *cct;
  // 借用连接提供出站签名凭据和失败记录。
  RGWRESTConn *conn;
  // 保存调用方选择的 HTTP 方法。
  std::string method;
  // 保存提交时使用的资源路径。
  std::string resource;
  // 业务参数与连接追加的系统参数共同参与签名。
  param_vec_t params;
  // 附加头在提交时并入出站请求。
  std::map<std::string, std::string> headers;
  // 保存远端返回的正文，与交给请求的上传缓冲分离。
  bufferlist bl;
  // 成员消费者负责将响应追加到上述缓冲。
  RGWStreamIntoBufferlist cb;

  // 可选的 HTTP 调度器，由调用方管理寿命。
  RGWHTTPManager *mgr;
  // 成员请求接管发送缓冲并借用本对象的接收回调。
  RGWRESTStreamRWRequest req;

  // 在构造阶段合并连接参数和额外头。
  void init_common(param_vec_t *extra_headers);

public:
  // 使用以空键结尾的参数数组创建发送对象。
  RGWRESTSendResource(RGWRESTConn *_conn,
                      const std::string& _method,
		      const std::string& _resource,
		      const rgw_http_param_pair *pp,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr);

  // 复制查询向量并保留指定的请求方法。
  RGWRESTSendResource(RGWRESTConn *_conn,
                      const std::string& _method,
		      const std::string& _resource,
		      param_vec_t& params,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr);

  // 随包装对象释放成员请求以及已收集的正文。
  ~RGWRESTSendResource() = default;

  // 用实际 HTTP 请求的标识匹配协程完成事件。
  rgw_io_id get_io_id(int io_type) {
    return req.get_io_id(io_type);
  }

  // 将外部协程上下文透传给成员请求。
  void set_io_user_info(void *user_info) override {
    req.set_io_user_info(user_info);
  }

  // 从成员请求取回关联的上下文指针。
  void *get_io_user_info() override {
    return req.get_io_user_info();
  }

  // 接管发送缓冲并等到本次请求结束。
  int send(const DoutPrefixProvider *dpp, bufferlist& bl, optional_yield y);

  // 交换输入缓冲后异步提交，由等待接口交付结果。
  int aio_send(const DoutPrefixProvider *dpp, bufferlist& bl);

  std::string to_str() {
    return req.to_str();
  }

  // 读取响应状态行的原始数字码。
  int get_http_status() {
    return req.get_http_status();
  }

  // 等待并交出原始正文，出错时也可以额外解析错误对象。
  template <class E = int>
  int wait(const DoutPrefixProvider* dpp, bufferlist *pbl,
           optional_yield y, E *err_result = nullptr) {
    // 等待返回后即使失败也保留已接收的内容。
    int ret = req.wait(dpp, y);
    // 输出指针必须有效，失败正文同样会被复制。
    *pbl = bl;

    // 内部错误才会使连接记录该端点的失败时间。
    if (ret == -ERR_INTERNAL_ERROR) {
      conn->set_endpoint_unconnectable(req.get_endpoint());
    }

    // 仅在等待失败且提供错误对象时尝试解码错误正文。
    if (ret < 0 && err_result ) {
      ret = parse_decode_json(*err_result, bl);
    }

    // 原始缓冲重载最终返回请求状态，忽略错误正文的解码返回值。
    return req.get_status();
  }

  // 按调用方给出的成功类型和可选错误类型解释响应。
  template <class T, class E = int>
  int wait(const DoutPrefixProvider* dpp, T *dest,
           optional_yield y, E *err_result = nullptr);
};

// 类型化等待会复用返回码变量，错误正文解析结果会影响后续控制流。
template <class T, class E>
int RGWRESTSendResource::wait(const DoutPrefixProvider* dpp, T *dest,
                              optional_yield y, E *err_result)
{
  // 先等待实际传输完成，再决定要解码的对象。
  int ret = req.wait(dpp, y);
  // 等待返回内部错误时向连接反馈实际端点。
  if (ret == -ERR_INTERNAL_ERROR) {
    conn->set_endpoint_unconnectable(req.get_endpoint());
  }

  // 等待未报错时才用最终请求状态更新返回码。
  if (ret >= 0) {
    ret = req.get_status();
  }

  // 有错误接收对象时尝试将响应解释为错误详情。
  if (ret < 0 && err_result) {
    // 此赋值会替换原请求错误，解码成功后还会继续解析目标对象。
    ret = parse_decode_json(*err_result, bl);
  }

  // 只有当前返回码仍为负时才在此退出。
  if (ret < 0) {
    return ret;
  }

  // 到达这里必须提供有效目标指针，使用同一正文执行目标类型解码。
  ret = parse_decode_json(*dest, bl);
  // 最后一次解码失败会作为等待结果返回。
  if (ret < 0) {
    return ret;
  }
  return 0;

}

// 固定使用 POST，复用发送资源的缓冲移交和等待逻辑。
class RGWRESTPostResource : public RGWRESTSendResource {
public:
  // 从参数数组建立 POST 请求。
  RGWRESTPostResource(RGWRESTConn *_conn,
		      const std::string& _resource,
		      const rgw_http_param_pair *pp,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "POST", _resource,
                                                                  pp, extra_headers, _mgr) {}

  // 从向量复制 POST 的查询参数。
  RGWRESTPostResource(RGWRESTConn *_conn,
		      const std::string& _resource,
		      param_vec_t& params,
		      param_vec_t *extra_headers,
		      RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "POST", _resource,
                                                                  params, extra_headers, _mgr) {}

};

// 固定使用 PUT 的资源发送封装。
class RGWRESTPutResource : public RGWRESTSendResource {
public:
  // 接受空键终止的参数列表并转交 PUT 方法。
  RGWRESTPutResource(RGWRESTConn *_conn,
		     const std::string& _resource,
		     const rgw_http_param_pair *pp,
		     param_vec_t *extra_headers,
		     RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "PUT", _resource,
                                                                  pp, extra_headers, _mgr) {}

  // 使用查询向量构造同一 PUT 请求。
  RGWRESTPutResource(RGWRESTConn *_conn,
		     const std::string& _resource,
		     param_vec_t& params,
		     param_vec_t *extra_headers,
		     RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "PUT", _resource,
                                                                  params, extra_headers, _mgr) {}

};

// 固定使用 DELETE 并沿用通用资源响应处理。
class RGWRESTDeleteResource : public RGWRESTSendResource {
public:
  // 从参数数组构造删除请求。
  RGWRESTDeleteResource(RGWRESTConn *_conn,
		     const std::string& _resource,
		     const rgw_http_param_pair *pp,
		     param_vec_t *extra_headers,
		     RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "DELETE", _resource,
                                                                  pp, extra_headers, _mgr) {}

  // 使用向量形态的查询参数指定删除目标。
  RGWRESTDeleteResource(RGWRESTConn *_conn,
		     const std::string& _resource,
		     param_vec_t& params,
		     param_vec_t *extra_headers,
		     RGWHTTPManager *_mgr) : RGWRESTSendResource(_conn, "DELETE", _resource,
                                                                  params, extra_headers, _mgr) {}

};
