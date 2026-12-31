// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_rest_conn.h"
#include "rgw_sal.h"
#include <boost/asio/io_context.hpp>
#include <boost/asio/ip/tcp.hpp>

#include <boost/url.hpp>

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 为传输层生成连接地址映射，保留原主机名和服务端口。
std::string make_connect_to(const std::string& host, uint16_t port,
                            const boost::asio::ip::address& addr)
{
  // 匹配端口与实际连接端口采用同一数值。
  const std::string port_str = std::to_string(port);
  // 用方括号包住 IPv6 地址，避免其中的冒号被识别为字段分隔符。
  const std::string addr_str = addr.is_v6() ? "[" + addr.to_string() + "]"
                                            : addr.to_string();
  return host + ":" + port_str + ":" + addr_str + ":" + port_str;
}

// 连接构造时逐一解析端点并缓存可供轮询的地址。
void RGWRESTConn::resolve_endpoints() {
  // TODO: resolve endpoints concurrently using async_resolve on a shared io_context.
  //       In practice zones have a single endpoint or at most a handful of individual
  //       RGW instances, and resolution runs once at process startup, so sequential
  //       cost is negligible. A natural time to address this would be when adding
  //       periodic DNS re-resolution.
  // 每个配置地址独立解析，一项失败不阻断后续端点。
  for (auto& res_ep : resolved_endpoints) {
    const std::string& ep_url = res_ep.url;
    // parse URL
    // 从原始 URL 提取协议、主机和端口。
    boost::system::result<boost::urls::url_view> r = boost::urls::parse_uri(ep_url);
    // 无法解析时保留原记录，跳过该项地址预解析。
    if (r.has_error()) {
      ldout(cct, 0) << "RGWRESTConn: invalid endpoint url=" << ep_url
                    << " err=" << r.error().message() << dendl;
      continue;
    }
    boost::urls::url_view u = r.value();

    // scheme
    std::string scheme = std::string(u.scheme());
    // 协议为空时按普通 HTTP 确定默认端口。
    if (scheme.empty()) {
      scheme = "http";
    }
    res_ep.scheme = scheme;

    // host
    // 保存主机名供解析和连接映射共同使用。
    res_ep.host = std::string(u.host());
    // 主机为空时无法构造地址映射，继续检查下一个端点。
    if (res_ep.host.empty()) {
      ldout(cct, 0) << "RGWRESTConn: endpoint url=" << ep_url
                    << " has empty host" << dendl;
      continue;
    }

    // port
    // URL 指定端口时优先使用显式值。
    if (u.has_port()) {
      try {
        // 字符串先转整数再收窄为十六位端口。
        res_ep.port = static_cast<uint16_t>(std::stoi(std::string(u.port())));
      // 转换抛出异常时放弃该端点的预解析。
      } catch (...) {
        ldout(cct, 0) << "RGWRESTConn: invalid port in endpoint url=" << ep_url<< dendl;
        continue;
      }
    } else {
      // 未指定端口时只有 HTTPS 采用四百四十三端口。
      res_ep.port = (scheme == "https" ? 443 : 80);
    }

    // resolve all IP addresses for the host
    // 每个端点使用局部执行环境完成同步解析。
    boost::asio::io_context io_ctx;
    boost::asio::ip::tcp::resolver resolver(io_ctx);
    boost::system::error_code ec;
    // 只查询主机地址，连接端口由上面的 URL 决定。
    auto results = resolver.resolve(res_ep.host, "", ec);
    // 解析成功且存在候选地址时才建立逐地址状态。
    if (!ec && !results.empty()) {
      res_ep.resolved_ips.reserve(results.size());
      // 每条解析结果各自持有连接映射和失败时间。
      for (const auto& entry : results) {
        const auto addr = entry.endpoint().address();
        // 预先生成映射，选址时无需再次拼装。
        res_ep.resolved_ips.emplace_back(make_connect_to(res_ep.host, res_ep.port, addr));
        ldout(cct, 2) << "endpoint_url=" << ep_url << " resolved to ip=" << addr << dendl;
      }
      ldout(cct, 2) << "endpoint=" << ep_url << " resolved to "
                << res_ep.resolved_ips.size() << " IP addresses" << dendl;
    // 未获得地址时保留空列表，选址仍可让传输层自行解析。
    } else {
      ldout(cct, 0) << "WARNING: RGWRESTConn no IP addresses found for endpoint=" << ep_url
                    << (ec ? " err=" + ec.message() : "") << dendl;
    }
  }
}

// 使用本地存储驱动提供的区域身份建立远端连接。
RGWRESTConn::RGWRESTConn(CephContext *_cct, rgw::sal::Driver* driver,
                         const string& _remote_id,
                         const list<string>& remote_endpoints,
                         std::optional<string> _api_name,
                         HostStyle _host_style)
  : cct(_cct),
    remote_id(_remote_id),
    api_name(_api_name),
    host_style(_host_style)
{
  // 为配置中的每个端点保留独立记录。
  resolved_endpoints.reserve(remote_endpoints.size());
  // 按配置顺序保存原始 URL，后续失败反馈也用它查找记录。
  for (const auto& ep_url : remote_endpoints) {
    ResolvedEndpoint res_ep;
    res_ep.url = ep_url;
    resolved_endpoints.push_back(std::move(res_ep));
  }
  // 先生成地址缓存，再从可选驱动补齐签名凭据。
  resolve_endpoints();

  // 驱动为空时不从区域服务提取身份。
  if (driver) {
    // 用本区域系统密钥签署发往远端的请求。
    key = driver->get_zone()->get_system_key();
    // 系统查询参数携带来源区域组标识。
    self_zone_group = driver->get_zone()->get_zonegroup().get_id();
  }
}

// 显式提供凭据和来源区域组，供转发等无需查询驱动的路径使用。
RGWRESTConn::RGWRESTConn(CephContext *_cct,
                         const string& _remote_id,
                         const list<string>& remote_endpoints,
                         RGWAccessKey _cred,
                         std::string _zone_group,
                         std::optional<string> _api_name,
                         HostStyle _host_style)
  : cct(_cct),
    key(_cred),
    self_zone_group(_zone_group),
    remote_id(_remote_id),
    api_name(_api_name),
    host_style(_host_style)
{
  // 按目标区域配置的地址数预留空间。
  resolved_endpoints.reserve(remote_endpoints.size());
  // 先保存所有原始端点，再统一解析各自的地址。
  for (const auto& ep_url : remote_endpoints) {
    ResolvedEndpoint res_ep;
    res_ep.url = ep_url;
    resolved_endpoints.push_back(std::move(res_ep));
  }
  // 即使凭据由调用方提供，地址仍按连接实例重新解析。
  resolve_endpoints();
}

// 移动连接时接管端点记录，并读取原子计数和回退标记的当前值。
RGWRESTConn::RGWRESTConn(RGWRESTConn&& other)
  : cct(other.cct),
    endpoint_rr_index(other.endpoint_rr_index.load()),
    in_endpoint_fallback(other.in_endpoint_fallback.load()),
    resolved_endpoints(std::move(other.resolved_endpoints)),
    key(std::move(other.key)),
    self_zone_group(std::move(other.self_zone_group)),
    remote_id(std::move(other.remote_id)),
    api_name(std::move(other.api_name)),
    host_style(other.host_style)
{
}

// 用另一个连接的选址状态、身份和目标配置替换本实例。
RGWRESTConn& RGWRESTConn::operator=(RGWRESTConn&& other)
{
  cct = other.cct;
  // 原子字段逐项取值，移动操作本身没有锁住整个连接。
  endpoint_rr_index = other.endpoint_rr_index.load();
  in_endpoint_fallback = other.in_endpoint_fallback.load();
  // 移交地址缓存及逐地址失败记录，无需再次进行域名解析。
  resolved_endpoints = std::move(other.resolved_endpoints);
  // 凭据、来源区域组和目标签名配置随端点一起转移。
  key = std::move(other.key);
  self_zone_group = std::move(other.self_zone_group);
  remote_id = std::move(other.remote_id);
  api_name = std::move(other.api_name);
  host_style = other.host_style;
  return *this;
}

// 按最初配置的 URL 找到可更新失败时间的端点记录。
ResolvedEndpoint* RGWRESTConn::find_resolved_endpoint(const std::string& url)
{
  // 遍历连接拥有的端点，返回首个精确匹配项。
  for (auto& res_ep : resolved_endpoints) {
    // 比较配置地址，避免对象路径和查询串影响定位。
    if (res_ep.url == url) {
      return &res_ep;
    }
  }
  // 未找到时由失败反馈路径放弃更新。
  return nullptr;
}

// 在已选端点内选择一个可重试的地址，作为传输层连接提示。
void RGWRESTConn::populate_connect_to(RGWEndpoint& endpoint, ResolvedEndpoint& resolved_endpoint)
{
  // 未开启指定地址连接时不添加提示。
  if (!cct->_conf->rgw_rest_conn_connect_to_resolved_ips) {
    return;
  }

  // 没有预解析地址时交由传输层处理主机名。
  if (resolved_endpoint.resolved_ips.empty()) {
    return;
  }

  // 失败退避时间以秒计，本轮各候选共用一次取时。
  const auto ip_fail_timeout = cct->_conf->rgw_rest_conn_ip_fail_timeout_secs;
  const size_t num_ips = resolved_endpoint.resolved_ips.size();
  auto now = ceph::real_clock::now();

  // Round-robin through IPs, skipping any that are marked down
  // 尝试次数最多等于地址数，轮询位置由并发请求共享。
  for (size_t i = 0; i < num_ips; ++i) {
    // 原子后增取得本次序号，取模定位端点内的候选地址。
    size_t idx = resolved_endpoint.ip_rr_index++ % num_ips;
    ResolvedIP& ip_status = resolved_endpoint.resolved_ips[idx];

    // 读取单个地址最近失败时间的快照。
    const auto& last_fail = ip_status.last_failure.load();
    // 零时间表示没有生效中的失败记录，可立即使用。
    if (ceph::real_clock::is_zero(last_fail)) {
      endpoint.set_connect_to(ip_status.connect_to);  // IP is up
      return;
    }

    // 将经过的实际时间换算为秒与退避配置比较。
    auto diff = ceph::to_seconds<double>(now - last_fail);
    // 达到超时边界即可再试，无需先做探活。
    if (diff >= ip_fail_timeout) {
      // Failure expired, mark IP as up and use it
      // 清零与上面的读取分开执行，期间其他请求写入的新失败时间也可能被清掉。
      ip_status.mark_up();
      ldout(cct, 5) << "IP " << ip_status.connect_to << " failure expired, marking up" << dendl;
      endpoint.set_connect_to(ip_status.connect_to);
      return;
    }
  }

  // All IPs are down - do not populate connect_to; i.e.,
  // let libcurl handle it without connect_to hint.
  ldout(cct, 5) << "All IPs down for endpoint=" << resolved_endpoint.url
    << " - skip connect_to hint" << dendl;
}

// 先轮询远端 URL，再为选中项尝试指定可连接地址。
int RGWRESTConn::get_endpoint(RGWEndpoint& endpoint)
{
  // 完全未配置端点时没有可回退的 URL，直接报参数错误。
  if (resolved_endpoints.empty()) {
    ldout(cct, 0) << "ERROR: endpoints not configured for upstream zone" << dendl;
    return -EINVAL;
  }

  // 本轮按同一时间点和秒级窗口判断端点是否可选。
  const auto ip_fail_timeout = cct->_conf->rgw_rest_conn_ip_fail_timeout_secs;
  auto now = ceph::real_clock::now();

  // Helper to check if an endpoint has at least one available IP
  // 用端点最近失败时间决定是否需要逐地址检查。
  auto endpoint_has_available_ip = [&](ResolvedEndpoint& res_ep) -> bool {
    // If no IP resolution, endpoint is available (will use DNS directly)
    // 无缓存地址时保留由传输层直接解析的机会。
    if (res_ep.resolved_ips.empty()) {
      return true;
    }

    // Fast path: if no recent failures at endpoint level, all IPs are available
    // 读取端点汇总时间，避免每次都扫描所有地址。
    const auto& ep_last_fail = res_ep.last_failure_time.load();
    // 未记录失败或记录已过期时直接放行端点。
    if (ceph::real_clock::is_zero(ep_last_fail) ||
        ceph::to_seconds<double>(now - ep_last_fail) >= ip_fail_timeout) {
      return true;
    }

    // Slow path: check individual IPs (only when there's a recent failure)
    // 近期出现过失败时，找到一个可尝试的地址即可使用该端点。
    for (auto& ip_status : res_ep.resolved_ips) {
      const auto& last_fail = ip_status.last_failure.load();
      // 未记录失败的地址仍然可选。
      if (ceph::real_clock::is_zero(last_fail)) {
        return true;  // This IP is up
      }
      auto diff = ceph::to_seconds<double>(now - last_fail);
      // 超时也允许重试，真正选中地址时再清除失败时间。
      if (diff >= ip_fail_timeout) {
        return true;  // This IP's failure has expired
      }
    }
    // 所有缓存地址仍处于退避期，本轮跳过该端点。
    return false;  // All IPs are down
  };

  size_t num = 0;
  size_t selected_idx = 0;
  // 以端点数量限制尝试次数，避免全部不可用时无限轮询。
  while (num < resolved_endpoints.size()) {
    // 共享序号先递增再取模，初值为零时从序号一开始。
    int i = ++endpoint_rr_index;
    selected_idx = i % resolved_endpoints.size();

    ResolvedEndpoint& res_ep = resolved_endpoints[selected_idx];

    // 找到可用候选就保存原始 URL 并结束端点轮询。
    if (endpoint_has_available_ip(res_ep)) {
      endpoint.set_url(res_ep.url);
      break;
    }

    ldout(cct, 5) << "endpoint url=" << res_ep.url << " all IPs down, trying next" << dendl;
    // 只累计被跳过的候选次数。
    num++;
  }

  // 轮询次数耗尽仍返回最后尝试的 URL，不主动指定连接地址。
  if (num == resolved_endpoints.size()) {
    // Every tracked IP is down. Return an endpoint without a connect_to hint rather than failing
    ResolvedEndpoint& res_ep = resolved_endpoints[selected_idx];
    endpoint.set_url(res_ep.url);
    // 原子交换只让首次进入回退状态的调用记录切换。
    if (!in_endpoint_fallback.exchange(true)) {
      ldout(cct, 1) << "no endpoint has a reachable IP for remote_id=" << remote_id
        << " (" << resolved_endpoints.size() << " endpoint(s)); returning endpoint "
        << "URLs without a connect_to hint so libcurl can resolve and connect "
        << "on its own" << dendl;
    }
    // 回退也算选址成功，实际连接结果由后续传输决定。
    return 0;
  }

  // 重新选到可用端点后退出回退状态，只记录一次恢复。
  if (in_endpoint_fallback.load() && in_endpoint_fallback.exchange(false)) {
    ldout(cct, 1) << "remote_id=" << remote_id << " has a reachable endpoint "
      << "again (" << endpoint.get_url() << "), no longer falling back" << dendl;
  }

  // 在该 URL 的地址集合中独立轮询，按配置附加连接提示。
  populate_connect_to(endpoint, resolved_endpoints[selected_idx]);
  ldout(cct, 20) << "get_endpoint picked " << endpoint << dendl;

  return 0;
}

// 便捷入口按值返回端点，调用者无法从返回码判断选址失败。
RGWEndpoint RGWRESTConn::get_endpoint()
{
  RGWEndpoint endpoint;
  // 忽略选址错误，未配置时返回默认构造的端点。
  get_endpoint(endpoint);
  return endpoint;
}

// 将请求失败反馈到连接的候选地址，后续选址按时间窗口避开它们。
void RGWRESTConn::set_endpoint_unconnectable(const RGWEndpoint& endpoint)
{
  // 用端点保留的初始地址定位记录，另取本次实际指定的连接映射。
  const string& endpoint_id = endpoint.get_endpoint_url_lookup_id();
  const string& connect_to = endpoint.get_connect_to();

  // 查找当前连接拥有的原始端点。
  ResolvedEndpoint* res_ep = find_resolved_endpoint(endpoint_id);
  // 缺少标识或不属于本连接时不修改任何地址状态。
  if (endpoint_id.empty() || !res_ep) {
    ldout(cct, 0) << "ERROR: endpoint is not valid or not found: "
      << endpoint << dendl;
    return;
  }

  // Update endpoint-level last_failure_time for fast-path optimization
  auto now = ceph::real_clock::now();
  // 先更新时间汇总，让后续选择有机会进入逐地址检查。
  res_ep->last_failure_time.store(now);

  // If we have a connect_to string, mark that specific IP as down as well
  // 有连接映射时优先缩小到具体地址。
  if (!connect_to.empty()) {
    // 按完整映射匹配，区分同一端点下的多个地址。
    ResolvedIP* res_ip = res_ep->find_ip_status(connect_to);
    // 命中后只记录这个地址的失败并立即返回。
    if (res_ip) {
      res_ip->mark_down();
      ldout(cct, 10) << "set IP unconnectable: " << connect_to << dendl;
      return;
    }
  }

  // Fallback: mark all IPs for this endpoint as down
  // 未指定或未找到对应地址时，对该端点全部缓存地址记录失败。
  for (auto& res_ip : res_ep->resolved_ips) {
    res_ip.mark_down();
  }
  ldout(cct, 10) << "set all IPs unconnectable for endpoint=" << endpoint << dendl;
}

// 普通区域间请求按顺序补充有效身份与来源区域组。
void RGWRESTConn::populate_params(param_vec_t& params, const rgw_owner* uid, const string& zonegroup)
{
  // 有目标身份时才生成用户系统参数。
  populate_uid(params, uid);
  // 来源区域组由本连接提供，空值不写入。
  populate_zonegroup(params, zonegroup);
}

// 转发原请求并保留原始 HTTP 状态，仅对特定本地失败重选端点。
auto RGWRESTConn::forward(const DoutPrefixProvider *dpp, const rgw_owner& uid,
                          const req_info& info, size_t max_response,
                          bufferlist *inbl, bufferlist *outbl, optional_yield y)
  -> tl::expected<int, int>
{
  // 上限包含首次尝试，总共最多二十次。
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  // 每次重新选址并创建独立请求，旧状态和响应头不会沿用。
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    RGWEndpoint endpoint;
    // 选择可用 URL 及可选的地址提示。
    int ret = get_endpoint(endpoint);
    // 连接配置错误直接返回，不消耗剩余重试次数。
    if (ret < 0) {
      return tl::unexpected(ret);
    }

    param_vec_t params;
    // 将有效所有者和本地区域组放入待签名参数。
    populate_params(params, &uid, self_zone_group);
    // 使用原方法和目标 API 名创建本轮转发请求。
    RGWRESTSimpleRequest req(cct, info.method, endpoint, NULL, &params, api_name);
    // 每轮从同一输入缓冲起点发送，等到取得状态或本地错误。
    auto result = req.forward_request(dpp, key, info, max_response, inbl, outbl, y);
    // 远端 HTTP 503 也是有效返回值，交给上层解释，不触发这里的重试。
    if (result) {
      return result;
    // 仅服务不可用这一错误分支允许继续，签名等其他错误直接返回。
    } else if (result.error() != -ERR_SERVICE_UNAVAILABLE) {
      return result;
    }
    // 将本轮失败记录到连接，影响下一次选址。
    set_endpoint_unconnectable(endpoint);
    if (tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
      ldpp_dout(dpp, 20) << __func__  << "(): failed to forward request. retries=" << tries << dendl;
    }
  }
  // 连续耗尽全部尝试后把失败收束为 I/O 错误。
  return tl::unexpected(-EIO);
}

// 按 IAM 服务规则转发，独立于普通区域请求的身份参数注入。
auto RGWRESTConn::forward_iam(const DoutPrefixProvider *dpp, const req_info& info,
                              size_t max_response, bufferlist *inbl,
                              bufferlist *outbl, optional_yield y)
  -> tl::expected<int, int>
{
  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  // 最多进行二十次选址和转发尝试。
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    RGWEndpoint endpoint;
    // 为本轮新请求选择远端。
    int ret = get_endpoint(endpoint);
    // 无端点可用等选址错误无需在此重复尝试。
    if (ret < 0) {
      return tl::unexpected(ret);
    }

    // IAM 使用空的附加参数列表，不调用普通的区域参数填充。
    param_vec_t params;
    // 显式服务名使签名准备采用 IAM 处理规则。
    std::string service = "iam";
    // 为本轮构造独立请求，随后传入服务提示完成转发。
    RGWRESTSimpleRequest req(cct, info.method, endpoint, NULL, &params, api_name);
    // coverity[uninit_use_in_call:SUPPRESS]
    auto result = req.forward_request(dpp, key, info, max_response, inbl, outbl, y, service);
    // 取得任何 HTTP 响应码即由调用者解释。
    if (result) {
      return result;
    // 其他本地错误没有重试分支。
    } else if (result.error() != -ERR_SERVICE_UNAVAILABLE) {
      return result;
    }
    // 记录未取得有效应答的端点，下一轮重新选择。
    set_endpoint_unconnectable(endpoint);
    if (tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
      ldpp_dout(dpp, 20) << __func__  << "(): failed to forward request. retries=" << tries << dendl;
    }
  }
  // 所有尝试均未取得应答时返回 I/O 错误。
  return tl::unexpected(-EIO);
}

// 为分阶段 PUT 创建请求并完成寻址，属性和提交由后续步骤补充。
int RGWRESTConn::put_obj_send_init(const rgw_obj& obj, const rgw_http_param_pair *extra_params, RGWRESTStreamS3PutObj **req)
{
  RGWEndpoint endpoint;
  // 分配请求前先检查端点配置。
  int ret = get_endpoint(endpoint);
  // 选址失败时没有新请求可交还。
  if (ret < 0)
    return ret;

  param_vec_t params;
  // 这里没有有效用户参数，仅按连接策略补充来源信息。
  populate_params(params, nullptr, self_zone_group);

  // 调用者可附带额外的对象查询参数。
  if (extra_params) {
    // 按空键终止的参数列表逐项复制。
    append_param_list(params, extra_params);
  }

  // 创建使用连接寻址模式的上传请求，随后按对象设置路径。
  RGWRESTStreamS3PutObj *wr = new RGWRESTStreamS3PutObj(cct, "PUT", endpoint, NULL, &params, api_name, host_style);
  // coverity[uninit_use_in_call:SUPPRESS]
  wr->send_init(obj);
  // 交出已寻址的请求，此时尚未创建上传数据回调。
  *req = wr;
  return 0;
}

// 为异步对象上传同时准备地址、属性、签名和迭代回调。
int RGWRESTConn::put_obj_async_init(const DoutPrefixProvider *dpp, const rgw_owner& uid, const rgw_obj& obj,
                                    map<string, bufferlist>& attrs,
                                    RGWRESTStreamS3PutObj **req)
{
  RGWEndpoint endpoint;
  // 上传请求绑定本次选出的端点。
  int ret = get_endpoint(endpoint);
  // 配置错误在分配上传对象前返回。
  if (ret < 0)
    return ret;

  param_vec_t params;
  // 此入口还携带指定的有效所有者。
  populate_params(params, &uid, self_zone_group);
  // 创建请求后按原生对象属性准备上传头和回调。
  RGWRESTStreamS3PutObj *wr = new RGWRESTStreamS3PutObj(cct, "PUT", endpoint, NULL, &params, api_name, host_style);
  // coverity[uninit_use_in_call:SUPPRESS]
  wr->put_obj_init(dpp, key, obj, attrs);
  // 返回待提交的请求，初始化成功不表示远端已收到对象。
  *req = wr;
  return 0;
}

// 等待对象上传结束，提取结果并回收请求。
int RGWRESTConn::complete_request(const DoutPrefixProvider* dpp,
                                  RGWRESTStreamS3PutObj *req, string& etag,
                                  real_time *mtime, optional_yield y)
{
  // 完成时读取实体标记和可选修改时间。
  int ret = req->complete_request(dpp, y, &etag, mtime);
  // 只有指定的内部错误才触发端点失败反馈。
  if (ret == -ERR_INTERNAL_ERROR) {
    ldout(cct, 5) << __func__ << ": complete_request() returned ret=" << ret << dendl;
    // 必须在销毁请求前取得实际使用的地址。
    set_endpoint_unconnectable(req->get_endpoint());
  }

  // 无论等待结果如何都释放请求及其拥有的上传回调。
  delete req;

  return ret;
}

// 根据调用方需要为条件读取生成时间头。
static void set_date_header(const real_time *t, map<string, string>& headers, bool high_precision_time, const string& header_name)
{
  // 空时间指针表示不添加该条件。
  if (!t) {
    return;
  }
  stringstream s;
  // 转为可按 GMT 输出的时间表示。
  utime_t tm = utime_t(*t);
  // 高精度模式保留纳秒，普通模式按常规时间格式输出。
  if (high_precision_time) {
    tm.gmtime_nsec(s);
  } else {
    tm.gmtime(s);
  }
  // 用生成的时间替换同名条件头。
  headers[header_name] = s.str();
}

// 将不同类型的条件值统一转换为请求头文本。
template <class T>
static void set_header(T val, map<string, string>& headers, const string& header_name)
{
  stringstream s;
  // 按值类型的流输出规则生成字符串。
  s << val;
  headers[header_name] = s.str();
}


// 将分散的对象读取选项转交给结构化入口。
int RGWRESTConn::get_obj(const DoutPrefixProvider *dpp, const rgw_owner *uid,
                         const rgw_user *perm_check_uid,
                         req_info *info /* optional */, const rgw_obj& obj,
                         const real_time *mod_ptr, const real_time *unmod_ptr,
                         uint32_t mod_zone_id, uint64_t mod_pg_ver,
                         bool prepend_metadata, bool get_op, bool rgwx_stat,
                         bool sync_manifest, bool skip_decrypt,
                         rgw_zone_set_entry *dst_zone_trace, bool sync_cloudtiered,
                         bool send, RGWHTTPStreamRWRequest::ReceiveCB *cb, RGWRESTStreamRWRequest **req)
{
  get_obj_params params;
  // 分开传递有效所有者和专用于权限检查的用户。
  params.uid = uid;
  params.perm_check_uid = perm_check_uid;
  // 可选原请求用于继承部分扩展头。
  params.info = info;
  // 此重载仅复制修改时间下界和放置组版本，未转交 unmod_ptr 与 mod_zone_id。
  params.mod_ptr = mod_ptr;
  params.mod_pg_ver = mod_pg_ver;
  // 元数据是否前置与选择 GET 或 HEAD 分别控制。
  params.prepend_metadata = prepend_metadata;
  params.get_op = get_op;
  // 分别传递统计、清单同步、解密和云分层选项。
  params.rgwx_stat = rgwx_stat;
  params.sync_manifest = sync_manifest;
  params.skip_decrypt = skip_decrypt;
  params.sync_cloudtiered = sync_cloudtiered;
  // 复制目标轨迹供远端判断是否已经复制。
  params.dst_zone_trace = dst_zone_trace;
  // 借用调用者的消费者，异步发送后仍需保持其有效。
  params.cb = cb;
  // 由公共入口决定仅准备请求还是立即提交。
  return get_obj(dpp, obj, params, send, req);
}

// 依据同步条件和对象版本构造远端 GET 或 HEAD 请求。
int RGWRESTConn::get_obj(const DoutPrefixProvider *dpp, const rgw_obj& obj, const get_obj_params& in_params, bool send, RGWRESTStreamRWRequest **req)
{
  RGWEndpoint endpoint;
  // 在创建流式请求之前固定本轮端点。
  int ret = get_endpoint(endpoint);
  // 选址失败直接返回，尚未写入请求输出指针。
  if (ret < 0)
    return ret;

  param_vec_t params;
  // 先加入连接策略允许的身份和来源参数。
  populate_params(params, in_params.uid, self_zone_group);
  // 可单独指定目标区域执行权限检查时使用的用户。
  if (in_params.perm_check_uid) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "perm-check-uid", to_string(*in_params.perm_check_uid)));
  }
  // 请求把元数据置于正文前部，消费者需识别相应长度头。
  if (in_params.prepend_metadata) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "prepend-metadata", "true"));
  }
  // 通过系统查询参数请求统计信息，与 HTTP 方法单独选择。
  if (in_params.rgwx_stat) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "stat", "true"));
  }
  // 以无值参数向远端请求同步对象清单。
  if (in_params.sync_manifest) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "sync-manifest", ""));
  }
  // 云分层对象同步也通过独立的无值开关传递。
  if (in_params.sync_cloudtiered) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "sync-cloudtiered", ""));
  }
  // 要求远端跳过解密时才附加该参数。
  if (in_params.skip_decrypt) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "skip-decrypt", ""));
  }
  // 将目标区域轨迹作为排除已复制对象的条件。
  if (in_params.dst_zone_trace) {
    params.push_back(param_pair_t(RGW_SYS_PARAM_PREFIX "if-not-replicated-to", in_params.dst_zone_trace->to_str()));
  }
  // 有实例标识时明确请求该版本。
  if (!obj.key.instance.empty()) {
    params.push_back(param_pair_t("versionId", obj.key.instance));
  }
  // 需要正文时创建 GET 请求并沿用连接的桶寻址方式。
  if (in_params.get_op) {
    *req = new RGWRESTStreamReadRequest(cct, endpoint, in_params.cb, NULL, &params, api_name, host_style);
  } else {
    // 否则使用 HEAD，该构造入口采用默认路径寻址。
    *req = new RGWRESTStreamHeadRequest(cct, endpoint, in_params.cb, NULL, &params, api_name);
  }
  map<string, string> extra_headers;
  // 有原请求时仅继承指定前缀的扩展头。
  if (in_params.info) {
    const auto& orig_map = in_params.info->env->get_map();

    /* add original headers that start with HTTP_X_AMZ_ */
    static constexpr char SEARCH_AMZ_PREFIX[] = "HTTP_X_AMZ_";
    // 从有序映射中首个可能匹配的键开始向后扫描。
    for (auto iter= orig_map.lower_bound(SEARCH_AMZ_PREFIX); iter != orig_map.end(); ++iter) {
      const string& name = iter->first;
      // 原签名日期不能沿用，出站签名会重新生成日期。
      if (name == "HTTP_X_AMZ_DATE") /* don't forward date from original request */
        continue;
      // 键名离开前缀区间后，后续不再可能匹配。
      if (name.compare(0, strlen(SEARCH_AMZ_PREFIX), SEARCH_AMZ_PREFIX) != 0)
        break;
      // 复制其余扩展头供后续重新签名。
      extra_headers[iter->first] = iter->second;
    }
  }

  // 修改与未修改两个时间条件各自可选，共用时间精度开关。
  set_date_header(in_params.mod_ptr, extra_headers, in_params.high_precision_time, "HTTP_IF_MODIFIED_SINCE");
  set_date_header(in_params.unmod_ptr, extra_headers, in_params.high_precision_time, "HTTP_IF_UNMODIFIED_SINCE");
  // 有实体标记时要求远端对象与其匹配。
  if (!in_params.etag.empty()) {
    set_header(in_params.etag, extra_headers, "HTTP_IF_MATCH");
  }
  // 非零目标区域短标识才作为同步条件发送。
  if (in_params.mod_zone_id != 0) {
    set_header(in_params.mod_zone_id, extra_headers, "HTTP_DEST_ZONE_SHORT_ID");
  }
  // 放置组版本为零表示不附加此版本提示。
  if (in_params.mod_pg_ver != 0) {
    set_header(in_params.mod_pg_ver, extra_headers, "HTTP_DEST_PG_VER");
  }
  // 只有显式开启范围读取才解释起止偏移。
  if (in_params.range_is_set) {
    char buf[64];
    // 构造两端均包含在内的字节范围。
    snprintf(buf, sizeof(buf), "bytes=%lld-%lld", (long long)in_params.range_start, (long long)in_params.range_end);
    // 将范围加入本次请求的附加头。
    set_header(buf, extra_headers, "RANGE");
  }

  // 先完成对象地址和条件头准备，实际签名在提交时进行。
  // coverity[uninit_use_in_call:SUPPRESS]
  int r = (*req)->send_prepare(dpp, key, extra_headers, obj);
  // 准备失败与提交失败共用回收路径。
  if (r < 0) {
    goto done_err;
  }
  
  // 延迟发送时将已准备的请求留给调用方自行提交。
  if (!send) {
    return 0;
  }

  // 传入空管理器，由默认 HTTP 管理器接手请求。
  r = (*req)->send(nullptr);
  // 提交失败时不能把请求留给调用方等待。
  if (r < 0) {
    goto done_err;
  }
  return 0;
done_err:
  // 回收本次创建的请求并清空输出，避免重复使用。
  delete *req;
  *req = nullptr;
  return r;
}

// 等待通用流式对象请求结束并消耗传入的请求指针。
int RGWRESTConn::complete_request(const DoutPrefixProvider* dpp,
                                  RGWRESTStreamRWRequest *req,
                                  string *etag,
                                  real_time *mtime,
                                  uint64_t *psize,
                                  map<string, string> *pattrs,
                                  map<string, string> *pheaders,
                                  optional_yield y)
{
  // 先按需取回实体标记、时间、大小、对象属性和响应头。
  int ret = req->complete_request(dpp, y, etag, mtime, psize, pattrs, pheaders);
  // 指定内部错误会影响后续选址，此处不重发对象请求。
  if (ret == -ERR_INTERNAL_ERROR) {
    ldout(cct, 5) << __func__ << ": complete_request() returned ret=" << ret << dendl;
    // 在请求仍存活时向连接反馈端点失败。
    set_endpoint_unconnectable(req->get_endpoint());
  }
  // 即使完成失败也释放请求，调用者不能再次等待。
  delete req;

  return ret;
}

// 读取远端资源到调用方缓冲，按完成结果决定是否重试。
int RGWRESTConn::get_resource(const DoutPrefixProvider *dpp,
                     const string& resource,
		     param_vec_t *extra_params,
		     map<string, string> *extra_headers,
		     bufferlist& bl,
                     bufferlist *send_data,
		     RGWHTTPManager *mgr,
		     optional_yield y)
{
  int ret = 0;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  // 首次尝试也计入二十次上限，每轮都重新构造请求。
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    RGWEndpoint endpoint;
    // 重新选址以避开先前标记失败的地址。
    ret = get_endpoint(endpoint);
    // 选址本身失败时立即结束。
    if (ret < 0)
      return ret;

    param_vec_t params;

    // 可选业务参数先按原顺序复制到本轮向量。
    if (extra_params) {
      params.insert(params.end(), extra_params->begin(), extra_params->end());
    }

    // 再按连接类型补上来源区域组。
    populate_params(params, nullptr, self_zone_group);

    // 每轮都向同一输出缓冲追加，此处没有清空上一次响应。
    RGWStreamIntoBufferlist cb(bl);

    // 栈上请求借用接收回调，本轮退出前会等待完成。
    RGWRESTStreamReadRequest req(cct, endpoint, &cb, NULL, &params, api_name, host_style);

    map<string, string> headers;
    // 复制调用方提供的附加头，避免签名准备影响原表。
    if (extra_headers) {
      headers.insert(extra_headers->begin(), extra_headers->end());
    }

    // 首轮准备会换走输入正文，重试仍传原指针，不会自动补回已移走的字节。
    ret = req.send_request(dpp, &key, headers, resource, mgr, send_data);
    // 提交错误直接返回，只有完成阶段的特定错误可重试。
    if (ret < 0) {
      ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
      return ret;
    }

    // 等待传输结束后才能判断是否需要重新选址。
    ret = req.complete_request(dpp, y);
    // 仅内部错误触发失败反馈和重试判断。
    if (ret == -ERR_INTERNAL_ERROR) {
      // 标记本次选择的端点或具体地址。
      set_endpoint_unconnectable(endpoint);
      // 尚有次数就重新选址，只有一个端点时仍可能选回原 URL。
      if (tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(dpp, 20) << __func__  << "(): failed to get resource. retries=" << tries << dendl;
        continue;
      }
    }
    if (ret < 0) {
      ldpp_dout(dpp, 5) << __func__ << ": complete_request() returned ret=" << ret << dendl;
    }
    // 成功、其他错误或最后一次内部错误都结束循环。
    break;
  }

  return ret;
}

// 按调用方指定的方法发送资源请求，并收集响应正文。
int RGWRESTConn::send_resource(const DoutPrefixProvider *dpp, const std::string& method,
                        const std::string& resource, rgw_http_param_pair *extra_params,
		                std::map<std::string, std::string> *extra_headers, bufferlist& bl,
                        bufferlist *send_data, RGWHTTPManager *mgr, optional_yield y)
{
  int ret = 0;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  // 每轮创建独立请求，最多尝试二十次。
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    RGWEndpoint endpoint;
    // 选择本次发送的目标端点。
    ret = get_endpoint(endpoint);
    // 配置错误直接退出，不进入传输重试。
    if (ret < 0)
      return ret;

    param_vec_t params;

    // 有附加参数时从空键终止的列表复制。
    if (extra_params) {
      params = make_param_list(extra_params);
    }

    // 在业务参数之后补充区域连接的系统参数。
    populate_params(params, nullptr, self_zone_group);

    // 接收回调持续追加到调用方缓冲，重试时没有重置已收内容。
    RGWStreamIntoBufferlist cb(bl);

    // 用指定方法创建本轮请求，保留连接的桶寻址模式。
    RGWRESTStreamSendRequest req(cct, method, endpoint, &cb, NULL, &params, api_name, host_style);

    std::map<std::string, std::string> headers;
    // 可选头按值复制到本轮签名环境的输入表。
    if (extra_headers) {
      headers.insert(extra_headers->begin(), extra_headers->end());
    }

    // 正文会被交换进请求，重试循环没有重新构造原始输入。
    ret = req.send_request(dpp, &key, headers, resource, mgr, send_data);
    // 准备或提交失败时直接结束，不执行完成阶段的重试。
    if (ret < 0) {
      ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
      return ret;
    }

    // 等待本轮请求完成以获得最终返回码。
    ret = req.complete_request(dpp, y);
    // 内部错误会更新失败记录，其他结果不会重新发送。
    if (ret == -ERR_INTERNAL_ERROR) {
      // 把本次端点反馈给下一轮选址。
      set_endpoint_unconnectable(endpoint);
      // 仅剩余次数大于零时继续循环。
      if (tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(dpp, 20) << __func__  << "(): failed to send resource. retries=" << tries << dendl;
        continue;
      }
    }
    if (ret < 0) {
      ldpp_dout(dpp, 5) << __func__ << ": complete_request() resource=" << resource << " returned ret=" << ret << dendl;
    }
    // 保留最后一次完成结果返回调用者。
    break;
  }

  return ret;
}

// 从空键终止的参数数组构造读资源对象，构造时即选择端点。
RGWRESTReadResource::RGWRESTReadResource(RGWRESTConn *_conn,
                                         const string& _resource,
		                         const rgw_http_param_pair *pp,
					 param_vec_t *extra_headers,
                                         RGWHTTPManager *_mgr)
  : cct(_conn->get_ctx()), conn(_conn), resource(_resource),
    params(make_param_list(pp)), cb(bl), mgr(_mgr),
    req(cct, conn->get_endpoint(), &cb, NULL, NULL, _conn->get_api_name())
{
  // 统一合入区域参数和额外请求头。
  init_common(extra_headers);
}

// 从已有参数向量复制读请求配置，响应回调绑定对象内的缓冲。
RGWRESTReadResource::RGWRESTReadResource(RGWRESTConn *_conn,
                                         const string& _resource,
					 param_vec_t& _params,
					 param_vec_t *extra_headers,
                                         RGWHTTPManager *_mgr)
  : cct(_conn->get_ctx()), conn(_conn), resource(_resource), params(_params),
    cb(bl), mgr(_mgr), req(cct, conn->get_endpoint(), &cb, NULL, NULL, _conn->get_api_name())
{
  // 两种参数入口共用后续请求设置。
  init_common(extra_headers);
}

// 完成读资源请求在提交前的参数装配。
void RGWRESTReadResource::init_common(param_vec_t *extra_headers)
{
  // 按连接类型补充本地区域组，未指定有效所有者。
  conn->populate_params(params, nullptr, conn->get_self_zonegroup());

  // 有附加头时复制到以字段名为键的映射。
  if (extra_headers) {
    headers.insert(extra_headers->begin(), extra_headers->end());
  }

  // 将合并结果复制给已构造的 GET 请求。
  req.set_params(&params);
}

// 提交读请求并在本次调用中等待结束。
int RGWRESTReadResource::read(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 使用连接凭据签名，交给构造时指定的管理器。
  int ret = req.send_request(dpp, &conn->get_key(), headers, resource, mgr);
  // 未成功提交时不再等待。
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
    return ret;
  }

  // 等到回调结束，响应正文已由成员回调收集。
  ret = req.complete_request(dpp, y);
  // 内部错误只反馈端点，本封装没有自动重试循环。
  if (ret == -ERR_INTERNAL_ERROR) {
    // 使用请求实际绑定的地址更新失败时间。
    conn->set_endpoint_unconnectable(req.get_endpoint());
    ldpp_dout(dpp, 20) << __func__ << ": complete_request() returned ret=" << ret << dendl;
  }

  return ret;
}

// 仅提交资源读取，由外部协程在完成通知后取结果。
int RGWRESTReadResource::aio_read(const DoutPrefixProvider *dpp)
{
  // 使用成员请求使接收回调在函数返回后仍有归属。
  int ret = req.send_request(dpp, &conn->get_key(), headers, resource, mgr);
  // 入队失败由发起方立即处理。
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
    return ret;
  }

  // 读协程在提交成功后把引用存入 http_op，等完成通知到达再调用 wait。
  return 0;
}

// 用指定方法和空键终止的参数数组构造发送对象。
RGWRESTSendResource::RGWRESTSendResource(RGWRESTConn *_conn,
                                         const string& _method,
                                         const string& _resource,
		                         const rgw_http_param_pair *pp,
					 param_vec_t *extra_headers,
                                         RGWHTTPManager *_mgr)
  : cct(_conn->get_ctx()), conn(_conn), method(_method), resource(_resource),
    params(make_param_list(pp)), cb(bl), mgr(_mgr),
    req(cct, method.c_str(), conn->get_endpoint(), &cb, NULL, NULL, _conn->get_api_name(), _conn->get_host_style())
{
  // 将连接系统参数及额外头补入成员请求。
  init_common(extra_headers);
}

// 从参数向量建立发送对象，构造时绑定端点和响应缓冲。
RGWRESTSendResource::RGWRESTSendResource(RGWRESTConn *_conn,
                                         const string& _method,
                                         const string& _resource,
					 param_vec_t& params,
					 param_vec_t *extra_headers,
                                         RGWHTTPManager *_mgr)
  : cct(_conn->get_ctx()), conn(_conn), method(_method), resource(_resource), params(params),
    cb(bl), mgr(_mgr), req(cct, method.c_str(), conn->get_endpoint(), &cb, NULL, NULL, _conn->get_api_name(), _conn->get_host_style())
{
  // 复用与数组入口相同的请求初始化步骤。
  init_common(extra_headers);
}

// 为发送资源请求准备最终查询参数和附加头。
void RGWRESTSendResource::init_common(param_vec_t *extra_headers)
{
  // 连接的虚函数决定是否加入来源区域组。
  conn->populate_params(params, nullptr, conn->get_self_zonegroup());

  // 只在调用方提供头集合时填充发送映射。
  if (extra_headers) {
    headers.insert(extra_headers->begin(), extra_headers->end());
  }

  // 复制合并后的参数供稍后的签名和路径生成使用。
  req.set_params(&params);
}

// 接管请求正文并等待远端资源操作完成。
int RGWRESTSendResource::send(const DoutPrefixProvider *dpp, bufferlist& outbl, optional_yield y)
{
  // 交换缓冲前先记录待发总字节数。
  req.set_send_length(outbl.length());
  // 正文转入成员请求，即使提交失败也不会在这里换回。
  req.set_outbl(outbl);

  // 使用本连接凭据和已配置的方法提交。
  int ret = req.send_request(dpp, &conn->get_key(), headers, resource, mgr);
  // 提交失败时跳过等待，直接返回错误。
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
    return ret;
  }

  // 等待请求完成并收集远端应答。
  ret = req.complete_request(dpp, y);
  // 内部错误时仅更新后续请求的选址状态。
  if (ret == -ERR_INTERNAL_ERROR) {
    // 将实际发送端点标记为近期失败。
    conn->set_endpoint_unconnectable(req.get_endpoint());
    ldpp_dout(dpp, 20) << __func__ << ": complete_request() returned ret=" << ret << dendl;
  }

  return ret;
}

// 异步移交正文并提交请求，结果由后续等待入口读取。
int RGWRESTSendResource::aio_send(const DoutPrefixProvider *dpp, bufferlist& outbl)
{
  // 先记录输入长度，供延迟签名判断正文是否完整。
  req.set_send_length(outbl.length());
  // 请求接管缓冲，调用者无需维持原缓冲内容。
  req.set_outbl(outbl);

  // 经成员请求向管理器排队，回调将写入对象内的响应缓冲。
  int ret = req.send_request(dpp, &conn->get_key(), headers, resource, mgr);
  // 入队失败立即上报，不产生本函数内的等待。
  if (ret < 0) {
    ldpp_dout(dpp, 5) << __func__ << ": send_request() resource=" << resource << " returned ret=" << ret << dendl;
    return ret;
  }

  // 发送协程以 http_op 持有本对象，正常完成时先调用 wait 取结果再释放引用。
  return 0;
}
