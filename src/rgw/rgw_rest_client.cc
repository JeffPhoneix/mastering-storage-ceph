// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <fmt/chrono.h>

#include "rgw_common.h"
#include "rgw_rest_client.h"
#include "rgw_acl_s3.h"
#include "rgw_auth_s3.h"
#include "rgw_http_errors.h"

#include "common/strtol.h"
#include "include/str_list.h"
#include "rgw_crypt_sanitize.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 合并底层请求结果和状态行解析结果，优先报告请求层失败。
int RGWHTTPSimpleRequest::get_status()
{
  // 请求尚未初始化时底层也会返回参数错误。
  int retcode = get_req_retcode();
  // 传输或回调失败不能被先前收到的成功状态行覆盖。
  if (retcode < 0) {
    return retcode;
  }
  // 请求层没有负错误时才使用响应状态的本地映射。
  return status;
}

// 简单请求从规范化的长度头确定可缓存的响应字节数。
int RGWHTTPSimpleRequest::handle_header(std::string_view name, std::string_view val)
{
  // 其他字段已由上层收集，无需在这里解释。
  if (name == "CONTENT_LENGTH") {
    // 按无符号大小解析，零长度也是有效结果。
    auto len = ceph::parse<std::size_t>(val);
    // 无法表示的长度通过负返回值通知 HTTP 回调层中止。
    if (!len) {
      ldpp_dout(this, 0) << "ERROR: failed converting content length (" << val << ") to int " << dendl;
      return -EINVAL;
    }

    // 直接采用头中声明的长度，没有与转发调用传来的上限取较小值。
    max_response = *len;
  }

  return 0;
}

// 接收出站 HTTP 请求的一行响应头，区分状态行、普通字段和头部结束。
int RGWHTTPSimpleRequest::receive_header(void *ptr, size_t len)
{
  // HTTP 包装层已持请求锁，再取头表锁排除并发移交，调用头部回调时两把锁都未释放。
  unique_lock guard(out_headers_lock);

  // 按回调给出的字节数借用输入，不能假定末尾有空字符。
  std::string_view line(static_cast<const char*>(ptr), len);
  ldpp_dout(this, 30) << "receive_http_header" << dendl;

  // 先识别真正的空行，再剥离其他行的换行符。
  if (line == "\r\n" || line == "\n") {
    // End of headers (empty line "\r\n")
    ldpp_dout(this, 30) << "All headers received" << dendl;
    // 临时应答的空行也会触发回调，下一组头仍沿用这张表。
    return handle_headers(out_headers, http_status);
  }

  // 标准行结束符占两个字节。
  if (line.ends_with("\r\n")) {
    line.remove_suffix(2);
  // 兼容仅带换行符的输入。
  } else if (line.ends_with("\n")) {
    line.remove_suffix(1);
  }
  ldpp_dout(this, 30) << "received header: " << line << dendl;

  // 仅跳过开头的空格和制表符，保留字段值尾部。
  auto trim = [](std::string_view & v) {
    auto n = v.find_first_not_of(" \t");
    // 全为空白时清空视图，避免用无效位置截取。
    if (n == v.npos) {
      v = std::string_view{};
    } else {
      v.remove_prefix(n);
    }
  };
  // 去掉行首空白再寻找状态或字段名。
  trim(line);
  // 空白行在这里忽略，不再触发整组头回调。
  if (line.empty()) {
    return 0;
  }

  // 状态行以空白分隔，普通头通常以冒号分隔。
  auto sep = line.find_first_of(" \t:");
  // 找不到分隔符时忽略这一行。
  if (sep == line.npos) {
    return 0;
  }
  // 左侧用于识别协议或头名，右侧跳过一个分隔字符。
  auto left = line.substr(0, sep);
  auto right = line.substr(sep + 1, line.npos);
  // 清除值前的可选空白。
  trim(right);

  // 带版本号和不带版本号的协议标记都按状态行解析。
  if (left == "HTTP" || left.starts_with("HTTP/")) {
    // First line
    // 只取数字部分，排除后面的原因短语。
    sep = right.find_first_of(" \t");
    auto status_tok = right.substr(0, sep);
    // .value_or(0) mimics atol's behavior on receiving no digits.
    // 无法解析时保留零，转发路径将其视为没有有效状态。
    http_status = ceph::parse<std::uint16_t>(status_tok).value_or(0);
    // 100 只更新原始状态码，若后续状态行缺失，转发仍会读到这个非零值。
    if (http_status == 100) {
      return 0;
    }
    // 同时保留原始 HTTP 码和供本地调用者使用的错误码。
    status = rgw_http_error_to_errno(http_status);
  } else {
    std::string header_name;
    // 大写并将连字符转成下划线，便于按固定键提取响应属性。
    uppercase_dash_transform(left, std::back_inserter(header_name));
    // 复制值以脱离回调缓冲区，同名字段以后到的值为准。
    out_headers[header_name] = std::string{right};
    // 先保存再通知单头回调，即使解析失败字段也已入表。
    return handle_header(header_name, right);
  }
  return 0;
}

// 转发时用当前时间重建日期头。
static void get_new_date_str(string& date_str)
{
  date_str = rgw_to_asctime(ceph_clock_now());
}

// 流式请求按 GMT 格式生成 HTTP 日期。
static std::string get_gmt_date_str()
{
  auto now_time = ceph::real_clock::now();
  // 转为秒级日历时间后再按格林尼治时区格式化。
  time_t rawtime = ceph::real_clock::to_time_t(now_time);

  // Fri, 21 Dec 2012 00:00:00 GMT
  return fmt::format("{:%a, %d %b %Y %T %Z}", fmt::gmtime(rawtime));
}

// 从转发请求借用的迭代器向 HTTP 层提供一批正文字节。
int RGWHTTPSimpleRequest::send_data(void *ptr, size_t len, bool* pause)
{
  // 没有输入时直接结束发送，此路径不申请暂停。
  if (!send_iter)
    return 0;

  // 回调容量可能大于剩余数据，末批只复制实际可读的部分。
  if (len > send_iter->get_remaining())
    len = send_iter->get_remaining();

  // 复制同时推进迭代器，下次回调从未发送的位置继续。
  send_iter->copy(len, (char *)ptr);

  // 发送回调向传输层返回实际填入的字节数。
  return len;
}

// 简单请求在内存中保留响应前缀，不向下游流式交付。
int RGWHTTPSimpleRequest::receive_data(void *ptr, size_t len, bool *pause)
{
  size_t cp_len, left_len;

  // 先比较再相减，防止已缓存长度超过上限时无符号下溢。
  left_len = max_response > response.length() ? (max_response - response.length()) : 0;
  // 上限为零或已用尽时忽略数据，返回零仍表示回调成功。
  if (left_len == 0)
    return 0; /* don't read extra data */

  // 跨过缓存边界的这一批只保留能放下的字节。
  cp_len = (len > left_len) ? left_len : len;
  bufferptr p((char *)ptr, cp_len);

  // 将副本并入请求拥有的响应缓冲。
  response.append(p);

  // 接收包装层仅将负值视为失败，成功时自行确认整批输入。
  return 0;
}

// 把单个键值对追加到带起始问号的查询串。
static void append_param(string& dest, const string& name, const string& val)
{
  // 首项负责开启查询串，后续项用连接符隔开。
  if (dest.empty()) {
    dest.append("?");
  } else {
    dest.append("&");
  }
  string url_name;
  // 键名先编码，避免其中的分隔符改变参数边界。
  url_encode(name, url_name);
  dest.append(url_name);

  // 空值只输出键名，保留无值子资源的写法。
  if (!val.empty()) {
    string url_val;
    // 值与键分别编码后再插入等号。
    url_encode(val, url_val);
    dest.append("=");
    dest.append(url_val);
  }
}

// 按映射和向量两组来源拼装查询参数。
static void do_get_params_str(const param_vec_t& params, map<string, string>& extra_args, string& dest)
{
  map<string, string>::iterator miter;
  // 先按映射顺序写入请求已有参数。
  for (miter = extra_args.begin(); miter != extra_args.end(); ++miter) {
    append_param(dest, miter->first, miter->second);
  }
  // 再按连接提供的顺序追加参数，不跨两组去重。
  for (auto iter = params.begin(); iter != params.end(); ++iter) {
    append_param(dest, iter->first, iter->second);
  }
}

// 合并本次请求保存的参数与调用点提供的额外参数。
void RGWHTTPSimpleRequest::get_params_str(map<string, string>& extra_args, string& dest)
{
  do_get_params_str(params, extra_args, dest);
}

// 将当前收集的响应头一次性交给调用者。
void RGWHTTPSimpleRequest::get_out_headers(map<string, string> *pheaders)
{
  // 与接收回调互斥，保证交换和清理之间没有新头写入。
  unique_lock guard(out_headers_lock);
  // 交换后请求侧持有调用者原来的表。
  pheaders->swap(out_headers);
  // 清掉换入的旧内容，后续读取不会重复得到本批头。
  out_headers.clear();
}

// 用重建后的请求信息生成 S3 第二版授权头。
static int sign_request_v2(const DoutPrefixProvider *dpp, const RGWAccessKey& key,
                        const string& region, const string& service,
                        RGWEnv& env, req_info& info,
                        const bufferlist *opt_content)
{
  /* don't sign if no key is provided */
  // 空密钥表示不添加授权头，调用者仍可继续发送。
  if (key.key.empty()) {
    return 0;
  }

  auto cct = dpp->get_cct();

  if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    for (const auto& i: env.get_map()) {
      ldpp_dout(dpp, 20) << __func__ << "():> " << i.first << " -> " << rgw::crypt_sanitize::x_meta_map{i.first, i.second} << dendl;
    }
  }

  string canonical_header;
  // 规范化失败时缺少可签名的输入，返回参数错误。
  if (!rgw_create_s3_canonical_header(dpp, RGW_OP_UNKNOWN, info, NULL, canonical_header, false)) {
    ldpp_dout(dpp, 0) << "failed to create canonical s3 header" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "generated canonical header: " << canonical_header << dendl;

  string digest;
  try {
    // 用密钥对规范化请求签名，访问密钥标识稍后写入授权头。
    digest = rgw::auth::s3::get_v2_signature(cct, key.key, canonical_header);
  // 将签名实现抛出的整数错误传回请求准备阶段。
  } catch (int ret) {
    return ret;
  }

  // 按第二版协议组合访问密钥标识和签名值。
  string auth_hdr = "AWS " + key.id + ":" + digest;
  ldpp_dout(dpp, 15) << "generated auth header: " << auth_hdr << dendl;

  // 写回出站环境，发送前再统一提取请求头。
  env.set("AUTHORIZATION", auth_hdr);

  return 0;
}

// 根据区域、服务和可选的完整正文准备第四版请求签名。
static int sign_request_v4(const DoutPrefixProvider *dpp, const RGWAccessKey& key,
                           const string& region, const string& service,
                           RGWEnv& env, req_info& info,
                           const bufferlist *opt_content)
{
  /* don't sign if no key is provided */
  // 没有密钥时跳过签名，也不生成配套的签名头。
  if (key.key.empty()) {
    return 0;
  }

  auto cct = dpp->get_cct();

  if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    for (const auto& i: env.get_map()) {
      ldpp_dout(dpp, 20) << __func__ << "():> " << i.first << " -> " << rgw::crypt_sanitize::x_meta_map{i.first, i.second} << dendl;
    }
  }

  rgw::auth::s3::AWSSignerV4::prepare_result_t sigv4_data;
  // 服务名决定签名器是否采用 S3 操作规则。
  if (service == "s3") {
    // 提供正文时签名器计算内容摘要，否则可沿用已有摘要头。
    sigv4_data = rgw::auth::s3::AWSSignerV4::prepare(dpp, key.id, region, service, info, opt_content, true);
  } else {
    // 其他服务使用非 S3 的规范化规则。
    sigv4_data = rgw::auth::s3::AWSSignerV4::prepare(dpp, key.id, region, service, info, opt_content, false);
  }
  // 用准备结果中的签名函数生成整组出站头。
  auto sigv4_headers = sigv4_data.signature_factory(dpp, key.key, sigv4_data);

  // 将日期、授权等签名结果逐项写回同一请求环境。
  for (auto& entry : sigv4_headers) {
    ldpp_dout(dpp, 20) << __func__ << "(): sigv4 header: " << entry.first << ": " << entry.second << dendl;
    env.set(entry.first, entry.second);
  }

  return 0;
}

// 根据本地客户端签名版本配置选择出站签名方式。
static int sign_request(const DoutPrefixProvider *dpp, const RGWAccessKey& key,
                        const string& region, const string& service,
                        RGWEnv& env, req_info& info,
                        const bufferlist *opt_content)
{
  // 读取发起端允许的最高版本，独立于入站认证策略。
  auto authv = dpp->get_cct()->_conf.get_val<int64_t>("rgw_s3_client_max_sig_ver");
  // 正值且小于四时走兼容的第二版路径。
  if (authv > 0 &&
      authv <= 3) {
    return sign_request_v2(dpp, key, region, service, env, info, opt_content);
  }

  // 零、负值及至少为四的配置都进入第四版路径。
  return sign_request_v4(dpp, key, region, service, env, info, opt_content);
}

// 从单个服务域名标签提取区域名。
static string extract_region_name(string&& s)
{
  // 不带区域的 S3 标签使用默认区域。
  if (s == "s3") {
      return "us-east-1";
  }
  // 连字符形式将区域名放在服务前缀之后。
  if (boost::algorithm::starts_with(s, "s3-")) {
    return s.substr(3);
  }
  // 其余标签按原值返回。
  return std::move(s);
}


// 从已知主机名格式推断签名区域，并按需修正服务名。
static bool identify_scope(const DoutPrefixProvider *dpp,
                           CephContext *cct,
                           const string& host,
                           string *region,
                           string& service)
{
  // 后缀不匹配就交给调用方按区域组配置兜底。
  if (!boost::algorithm::ends_with(host, "amazonaws.com")) {
    ldpp_dout(dpp, 20) << "NOTICE: cannot identify region for connection to: " << host << dendl;
    return false;
  }

  vector<string> vec;

  // 将主机名拆为标签，以便跳过桶名前缀。
  get_str_vec(host, ".", vec);

  string ser = service;
  // 调用方未指定服务时先按 S3 解释。
  if (service.empty()) {
    service = "s3"; /* default */
  }

  // 从左到右寻找首个可识别的服务标签。
  for (auto iter = vec.begin(); iter != vec.end(); ++iter) {
    auto& s = *iter;
    // 这三种服务都尝试从下一个标签读取区域。
    if (s == "s3" ||
        s == "execute-api" ||
        s == "iam") {
      // 其中只有网关服务明确覆盖传入的服务名。
      if (s == "execute-api") {
        service = s;
      }
      // 前移到预期的区域标签。
      ++iter;
      // 服务后没有标签时不能确定区域。
      if (iter == vec.end()) {
        ldpp_dout(dpp, 0) << "WARNING: cannot identify region name from host name: " << host << dendl;
        return false;
      }
      auto& next = *iter;
      // 紧接公共域名表示省略了区域，采用默认值。
      if (next == "amazonaws") {
        *region = "us-east-1";
        return true;
      }
      // 其余情况把紧随服务的标签当作区域。
      *region = next;
      return true;
    // 兼容区域与服务合写在一个标签中的旧式地址。
    } else if (boost::algorithm::starts_with(s, "s3-")) {
      *region = extract_region_name(std::move(s));
      return true;
    }
  }

  // 没有可识别的标签时允许上层采用本地配置。
  return false;
}

// 综合区域组 API 名、服务提示和目标主机确定签名范围。
static void scope_from_api_name(const DoutPrefixProvider *dpp,
                                CephContext *cct,
                                const string& host,
                                std::optional<string> api_name,
                                string *region,
                                string& service)
{
  // 指定 API 名且没有显式服务时优先采用该名称作为 S3 区域。
  if (api_name && service.empty()) {
    *region = *api_name;
    service = "s3";
    return;
  }

  // 无法从主机推断时使用本地配置的区域组名。
  if (!identify_scope(dpp, cct, host, region, service)) {
    // 显式的 IAM 服务在回退时仍保留。
    if (service == "iam") {
      *region = cct->_conf->rgw_zonegroup;
    } else {
      // 其他服务回退到区域组对应的 S3 签名范围。
      *region = cct->_conf->rgw_zonegroup;
      service = "s3";
    }
    return;
  }
}

// 用目标连接的凭据重建并发送请求，将 HTTP 应答与本地失败分开交给上层。
auto RGWRESTSimpleRequest::forward_request(const DoutPrefixProvider *dpp, const RGWAccessKey& key, const req_info& info, size_t max_response, bufferlist *inbl, bufferlist *outbl, optional_yield y, std::string service)
  -> tl::expected<int, int>
{

  string date_str;
  // 原请求可能经过排队，转发时重新生成日期。
  get_new_date_str(date_str);

  // 使用独立环境组装出站头，避免改写原请求环境。
  RGWEnv new_env;
  req_info new_info(cct, &new_env);
  // 从入站信息重建方法、路径和参数，后续在副本上调整。
  new_info.rebuild_from(info);
  string bucket_encode;
  string request_uri_encode;
  // 跳过开头的斜杠，找出第一段路径的相对长度。
  size_t pos = new_info.request_uri.substr(1, new_info.request_uri.size() - 1).find("/");
  string bucket = new_info.request_uri.substr(1, pos);
  // 只对首段重新编码，其余路径沿用已有表示。
  url_encode(bucket, bucket_encode);
  // 找到第二段时从原路径的分隔斜杠开始拼回后缀。
  if (std::string::npos != pos)
    request_uri_encode = string("/") + bucket_encode + new_info.request_uri.substr(pos + 1);
  else
    request_uri_encode = string("/") + bucket_encode;
  // 后续签名与实际发送都使用重建后的路径。
  new_info.request_uri = request_uri_encode;

  // 将连接附带的系统参数加入待签名请求。
  for (auto& param : params) {
    new_info.args.append(param.first, param.second);
  }

  // 日期与主机取自本次转发，目标主机可能与客户端访问的不同。
  new_env.set("HTTP_DATE", date_str.c_str());
  new_env.set("HTTP_HOST", host.c_str());
  const char* const content_md5 = info.env->get("HTTP_CONTENT_MD5");
  // 原请求提供内容校验头时将它带到出站环境。
  if (content_md5) {
    new_env.set("HTTP_CONTENT_MD5", content_md5);
  }

  string region;
  string s;
  // 显式服务提示会影响签名范围和摘要头的选择。
  if (!service.empty()) {
    s = service;
  }

  // 确定目标区域及最终采用的服务名。
  scope_from_api_name(dpp, cct, host, api_name, &region, s);

  const char *maybe_payload_hash = info.env->get("HTTP_X_AMZ_CONTENT_SHA256");
  // 除 IAM 外，允许签名器使用入站请求携带的正文摘要。
  if (maybe_payload_hash && s != "iam") {
    new_env.set("HTTP_X_AMZ_CONTENT_SHA256", maybe_payload_hash);
  }

  // So `x-amz-` headers in the `x_meta_map` will be properly signed.
  meta_map_t& meta_map = new_info.x_meta_map;
  // 遍历重建出的扩展头，补齐签名器读取的环境字段。
  for (const auto& [k, v] : meta_map) {
    // 摘要已按服务单独处理，这里不能再次复制。
    if (boost::iequals(k, "x-amz-content-sha256")) {
      continue;
    }
    // 为扩展头生成带环境前缀的键。
    std::string key{"HTTP_"};
    key.reserve(key.size() + k.size());
    // 按环境变量的大小写和分隔符规则转换后保存值。
    uppercase_dash_transform(k, std::back_inserter(key), true);
    new_env.set(std::move(key), v);
  }

  const char* content_type = info.env->get("CONTENT_TYPE");
  // 有内容类型时将其加入出站头集合。
  if (content_type) {
    new_env.set("HTTP_CONTENT_TYPE", content_type);
  }

  // 此处不直接传入正文，第四版签名从环境查找已有摘要。
  int ret = sign_request(dpp, key, region, s, new_env, new_info, nullptr);
  // 签名失败时尚未提交网络请求，返回本地错误。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to sign request" << dendl;
    return tl::unexpected(ret);
  }

  // IAM 签名完成后移除仅供内部使用的摘要参数。
  if (s == "iam") {
    new_info.args.remove("PayloadHash");
  }

  // 从最终环境提取包含授权信息的实际发送头。
  for (const auto& kv: new_env.get_map()) {
    headers.emplace_back(kv);
  }

  string params_str;
  // 拼接参数映射和连接向量，两组中同名项可能重复出现。
  get_params_str(new_info.args.get_params(), params_str);

  // 将签名使用的路径和拼好的查询串装入目标端点。
  endpoint.set_path(new_info.request_uri);
  endpoint.set_query(params_str);

  bufferlist::iterator bliter;

  // 有输入缓冲时才设置发送迭代器，空缓冲也可声明零长度。
  if (inbl) {
    bliter = inbl->begin();
    // 迭代器位于本函数栈上，仅供下面等待完成的发送过程使用。
    send_iter = &bliter;

    // 声明整个输入的字节数，供 HTTP 层决定发送长度。
    set_send_length(inbl->length());
  }

  // 沿用被转发请求的方法。
  method = new_info.method;

  // 提交成功后等待完成，但丢弃返回值，收到状态行后再发生的传输错误不会覆盖该状态。
  std::ignore = process(dpp, y);

  // 未拿到非零状态码时统一报告服务不可用。
  if (http_status == 0) {
    // no http status, generally means the service is not available
    return tl::unexpected(-ERR_SERVICE_UNAVAILABLE);
  }

  // 调用方需要正文时连错误响应也一并移交，供上层解析。
  if (outbl) {
    *outbl = std::move(response);
  }

  // 即使是四百或五百系列应答也作为 HTTP 状态值返回。
  return http_status;
}

// 将对象迭代器产出的数据送入远端 PUT 的待发队列。
class RGWRESTStreamOutCB : public RGWGetDataCB {
  // 反向引用拥有此回调的请求，不能独立延长请求寿命。
  RGWRESTStreamS3PutObj *req;
public:
  // 创建时绑定唯一的上传目标。
  explicit RGWRESTStreamOutCB(RGWRESTStreamS3PutObj *_req) : req(_req) {}
  // 输入偏移和长度都按当前缓冲中的字节计。
  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override; /* callback for object iteration when sending data */
};

// 按对象读取回调指定的区间提交数据，不等待远端确认。
int RGWRESTStreamOutCB::handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len)
{
  dout(20) << "RGWRESTStreamOutCB::handle_data bl.length()=" << bl.length() << " bl_ofs=" << bl_ofs << " bl_len=" << bl_len << dendl;
  // 覆盖整块时可直接移交缓冲链。
  if (!bl_ofs && bl_len == bl.length()) {
    // 追加操作会取走原缓冲中的数据并请求恢复发送。
    req->add_send_data(bl);
    return 0;
  }

  // 只发送子区间时单独复制指定字节，排除前后无关数据。
  bufferptr bp(bl.c_str() + bl_ofs, bl_len);
  bufferlist new_bl;
  new_bl.push_back(bp);

  // 将片段缓冲移交给同一发送队列。
  req->add_send_data(new_bl);
  return 0;
}

// 上传请求负责释放准备阶段创建的对象读取回调。
RGWRESTStreamS3PutObj::~RGWRESTStreamS3PutObj()
{
  delete out_cb;
}

// 将一个被授权者追加到对应权限的授权头值。
static void grants_by_type_add_one_grant(map<int, string>& grants_by_type, int perm, const ACLGrant& grant)
{
  // 相同权限共用一个字符串，首次访问会建立空项。
  string& s = grants_by_type[perm];

  // 同一权限下多个被授权者用逗号分隔。
  if (!s.empty())
    s.append(", ");

  // 用户授权按规范标识符输出。
  if (const auto user = grant.get_user(); user) {
    s.append("id=\"" + to_string(user->id) + "\"");
  // 邮箱授权需要使用专门的邮箱字段。
  } else if (const auto email = grant.get_email(); email) {
    s.append("emailAddress=\"" + email->address + "\"");
  // 组授权使用 S3 约定的组地址。
  } else if (const auto group = grant.get_group(); group) {
    std::string uri;
    // 把内部组类型转换成协议要求的 URI。
    rgw::s3::acl_group_to_uri(group->type, uri);
    s.append("uri=\"" + uri + "\"");
  }
}

// 描述一种内部权限与出站授权头的对应关系。
struct grant_type_to_header {
  // 检查授权项时要求完整包含此权限掩码。
  int type;
  // 空头名用作映射表结束标记。
  const char *header;
};

// 匹配按表序提前退出，因此完全控制优先于各单项权限。
struct grant_type_to_header grants_headers_def[] = {
  { RGW_PERM_FULL_CONTROL, "x-amz-grant-full-control"},
  { RGW_PERM_READ,         "x-amz-grant-read"},
  { RGW_PERM_WRITE,        "x-amz-grant-write"},
  { RGW_PERM_READ_ACP,     "x-amz-grant-read-acp"},
  { RGW_PERM_WRITE_ACP,    "x-amz-grant-write-acp"},
  { 0, NULL}
};

// 判断授权是否包含指定权限，并在命中时登记被授权者。
static bool grants_by_type_check_perm(map<int, string>& grants_by_type, int perm, const ACLGrant& grant, int check_perm)
{
  // 复合权限要求所有位都满足。
  if ((perm & check_perm) == check_perm) {
    // 按被检查的权限归组，避免用原始复合掩码作键。
    grants_by_type_add_one_grant(grants_by_type, check_perm, grant);
    return true;
  }
  // 未命中时让外层继续考察下一种权限。
  return false;
}

// 将一条授权归入映射表中第一个匹配的权限组。
static void grants_by_type_add_perm(map<int, string>& grants_by_type, int perm, const ACLGrant& grant)
{
  struct grant_type_to_header *t;

  // 遇到空头名结束，未匹配的授权不会生成头。
  for (t = grants_headers_def; t->header; t++) {
    // 一旦登记就返回，不会把一条授权展开为多个头。
    if (grants_by_type_check_perm(grants_by_type, perm, grant, t->type))
      return;
  }
}

// 将已归组的授权同时写入发送环境和签名元数据。
static void add_grants_headers(map<int, string>& grants, RGWEnv& env, meta_map_t& meta_map)
{
  struct grant_type_to_header *t;

  // 遍历支持的权限类型，按映射表选择协议头名。
  for (t = grants_headers_def; t->header; t++) {
    map<int, string>::iterator iter = grants.find(t->type);
    // 只为实际收集到授权的类型添加字段。
    if (iter != grants.end()) {
      env.set(t->header,iter->second);
      // 保持签名所见的授权值与实际发送值一致。
      meta_map[t->header] = iter->second;
    }
  }
}

// 借用请求持有的环境和信息对象，让后续修改对签名阶段可见。
RGWRESTGenerateHTTPHeaders::RGWRESTGenerateHTTPHeaders(CephContext *_cct, RGWEnv *_env, req_info *_info) :
                                                DoutPrefix(_cct, dout_subsys, "rest gen http headers: "),
                                                cct(_cct),
                                                new_env(_env),
                                                new_info(_info) {
}

// 同步准备传输端点和签名所需的请求表示。
void RGWRESTGenerateHTTPHeaders::init(const string& _method, const string& host,
                                      const string& resource_prefix, const RGWEndpoint& _endpoint,
                                      const string& resource, const param_vec_t& params,
                                      std::optional<string> api_name)
{
  // 在生成签名头之前固定服务及区域范围。
  scope_from_api_name(this, cct, host, api_name, &region, service);

  string params_str;
  // 先取现有参数构造线上查询串，再扩充签名参数表。
  map<string, string>& args = new_info->args.get_params();
  do_get_params_str(params, args, params_str);

  /* merge params with extra args so that we can sign correctly */
  // 把连接参数逐个加入请求信息，使签名器也能看到这些字段。
  for (auto iter = params.begin(); iter != params.end(); ++iter) {
    // 参数键值编码时保留斜杠。
    constexpr bool encode_slash = false; // not for query params
    new_info->args.append(url_encode(iter->first, encode_slash),
                          url_encode(iter->second, encode_slash));
  }

  // 在端点副本上设置本次资源和查询串。
  endpoint = _endpoint;
  endpoint.set_path(resource);
  endpoint.set_query(params_str);

  // 生成本次请求日期，并使用寻址调整后的主机名。
  const std::string date_str = get_gmt_date_str();
  new_env->set("HTTP_DATE", date_str.c_str());
  new_env->set("HTTP_HOST", host);

  // 先保存方法字符串，再让请求信息引用它的字符数据。
  method = _method;
  new_info->method = method.c_str();
  new_info->host = host;

  // 签名路径从根开始，依次拼接端点前缀和资源名。
  new_info->script_uri = "/";
  new_info->script_uri.append(resource_prefix);
  new_info->script_uri.append(resource);
  // 让两种 URI 表示指向同一个待签名路径。
  new_info->request_uri = new_info->script_uri;
}

// 在头名规范化后识别需要纳入扩展元数据的字段。
static bool is_x_amz(const string& s) {
  return boost::algorithm::starts_with(s, "x-amz-");
}

// 将调用方补充的请求头并入发送环境。
void RGWRESTGenerateHTTPHeaders::set_extra_headers(const map<string, string>& extra_headers)
{
  // 逐项规范化头名，保留对应的原始值。
  for (auto iter : extra_headers) {
    const string& name = lowercase_dash_http_attr(iter.first);
    new_env->set(name, iter.second.c_str());
    // 亚马逊扩展头还需同步到签名使用的元数据表。
    if (is_x_amz(name)) {
      new_info->x_meta_map[name] = iter.second;
    }
  }
}

// 从 RGW 原生属性提取用户元数据和访问控制策略。
int RGWRESTGenerateHTTPHeaders::set_obj_attrs(const DoutPrefixProvider *dpp, map<string, bufferlist>& rgw_attrs)
{
  map<string, string> new_attrs;

  /* merge send headers */
  // 遍历对象属性，筛选可映射为用户元数据的键。
  for (auto& attr: rgw_attrs) {
    bufferlist& bl = attr.second;
    const string& name = attr.first;
    string val = bl.c_str();
    // 仅替换内部元数据前缀，保留用户自定义后缀。
    if (name.compare(0, sizeof(RGW_ATTR_META_PREFIX) - 1, RGW_ATTR_META_PREFIX) == 0) {
      string header_name = RGW_AMZ_META_PREFIX;
      header_name.append(name.substr(sizeof(RGW_ATTR_META_PREFIX) - 1));
      new_attrs[header_name] = val;
    }
  }

  RGWAccessControlPolicy policy;
  // 从同一属性集恢复对象 ACL。
  int ret = rgw_policy_from_attrset(dpp, cct, rgw_attrs, &policy);
  // 策略读取失败时提前返回，尚未合入暂存的元数据。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: couldn't get policy ret=" << ret << dendl;
    return ret;
  }

  // 先加入用户元数据，再由策略补充授权头。
  set_http_attrs(new_attrs);
  set_policy(policy);

  return 0;
}

// 合并已经按 HTTP 字段表示的属性。
void RGWRESTGenerateHTTPHeaders::set_http_attrs(const map<string, string>& http_attrs)
{
  /* merge send headers */
  // 逐个区分扩展字段和普通内容字段的存储形式。
  for (auto& attr: http_attrs) {
    const string& val = attr.second;
    const string& name = lowercase_dash_http_attr(attr.first);
    // 扩展字段的规范名和值同时供出站环境与签名使用。
    if (is_x_amz(name)) {
      new_env->set(name, val);
      new_info->x_meta_map[name] = val;
    } else {
      // 普通字段保留调用方的键名，以便签名器按原键查找。
      new_env->set(attr.first, val); /* Ugh, using the uppercase representation,
                                       as the signing function calls info.env.get("CONTENT_TYPE").
                                       This needs to be cleaned up! */
    }
  }
}

// 将对象策略中的授权列表转换成 S3 授权头。
void RGWRESTGenerateHTTPHeaders::set_policy(const RGWAccessControlPolicy& policy)
{
  /* update acl headers */
  // 借用策略中的 ACL，无需修改原授权记录。
  const RGWAccessControlList& acl = policy.get_acl();
  map<int, string> grants_by_type;
  // 每个被授权者按其权限掩码归入一个头值列表。
  for (const auto& [id, grant] : acl.get_grant_map()) {
    ACLPermission perm = grant.get_permission();
    // 按映射表的匹配顺序选定授权类型。
    grants_by_type_add_perm(grants_by_type, perm.get_permissions(), grant);
  }
  // 所有被授权者归组后再一次性填充两份头部表示。
  add_grants_headers(grants_by_type, *new_env, new_info->x_meta_map);
}

// 以初始化阶段选定的签名范围为当前环境生成授权信息。
int RGWRESTGenerateHTTPHeaders::sign(const DoutPrefixProvider *dpp, RGWAccessKey& key, const bufferlist *opt_content)
{
  // 可选正文只在调用方能够提供完整内容时参与摘要计算。
  int ret = sign_request(dpp, key, region, service, *new_env, *new_info, opt_content);
  // 将签名错误交还调用方，由各发送路径决定是否停止。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to sign request" << dendl;
    return ret;
  }

  return 0;
}

// 为流式对象上传准备桶寻址方式和 PUT 目标。
void RGWRESTStreamS3PutObj::send_init(const rgw_obj& obj)
{
  string resource_str;
  string resource;
  // 在端点副本上调整主机，避免覆盖原连接配置。
  RGWEndpoint new_endpoint = endpoint;
  string new_host = host;

   const auto& bucket_name = obj.bucket.name;

  // 虚拟主机模式把桶名移到主机前缀，路径只保留对象标识。
  if (host_style == VirtualStyle) {
    resource_str = obj.get_oid();
    new_host = bucket_name + "." + new_host;
    // 实际发送端点也要采用带桶名的主机。
    new_endpoint.set_host(new_host);
  } else {
    // 路径模式将桶名作为对象标识之前的第一段。
    resource_str = bucket_name + "/" + obj.get_oid();
  }
  // 补齐端点与资源间的路径分隔符。
  new_endpoint.add_trailing_slash();

  //do not encode slash in object key name
  // 编码资源时保留对象键中的路径分隔符。
  url_encode(resource_str, resource, false);

  ldpp_dout(this, 20) << __func__ << "(): host = " << host << " , resource = " << resource
    << " , new_host = " << new_host << " , new_endpoint = " << new_endpoint  << dendl;

  // 无论构造时的方法为何，这条上传路径固定使用 PUT。
  method = "PUT";
  // 按最终主机、路径和查询参数准备签名上下文。
  headers_gen.init(method, new_host, resource_prefix, new_endpoint, resource, params, api_name);

  // 保存生成器组装好的端点，供稍后提交请求使用。
  endpoint = headers_gen.get_endpoint();
}

// 从原生对象属性准备流式上传的请求头。
void RGWRESTStreamS3PutObj::send_ready(const DoutPrefixProvider *dpp, RGWAccessKey& key, map<string, bufferlist>& rgw_attrs)
{
  // 此重载不检查属性转换返回值，策略解析失败后仍会继续准备。
  headers_gen.set_obj_attrs(dpp, rgw_attrs);

  // 进入共用的签名与回调创建阶段。
  send_ready(dpp, key);
}

// 调用方已提供 HTTP 属性和策略时无需再解码对象属性。
void RGWRESTStreamS3PutObj::send_ready(const DoutPrefixProvider *dpp, RGWAccessKey& key, const map<string, string>& http_attrs,
                                       RGWAccessControlPolicy& policy)
{
  // 先写入内容与元数据头，再加入策略对应的授权头。
  headers_gen.set_http_attrs(http_attrs);
  headers_gen.set_policy(policy);

  // 两组字段准备好后统一签名。
  send_ready(dpp, key);
}

// 完成上传头的准备并创建供对象读取方使用的回调。
void RGWRESTStreamS3PutObj::send_ready(const DoutPrefixProvider *dpp, RGWAccessKey& key)
{
  // 正文尚未汇齐，签名时传空指针，此处未向上返回签名错误。
  headers_gen.sign(dpp, key, nullptr);

  // 将当前环境中的字段复制到 HTTP 客户端发送列表。
  for (const auto& kv: new_env.get_map()) {
    headers.emplace_back(kv);
  }

  // 请求持有回调，调用方通过借用指针分批投递数据。
  out_cb = new RGWRESTStreamOutCB(this);
}

// 将对象寻址和原生属性转换串成一次上传初始化。
void RGWRESTStreamS3PutObj::put_obj_init(const DoutPrefixProvider *dpp, RGWAccessKey& key, const rgw_obj& obj, map<string, bufferlist>& attrs)
{
  // 先确定签名所用的目标地址。
  send_init(obj);
  // 再加入属性并建立上传回调，尚未向管理器提交。
  send_ready(dpp, key, attrs);
}

// 从规范化头表取字符串，缺失时清掉调用方的旧值。
void set_str_from_headers(map<string, string>& out_headers, const string& header_name, string& str)
{
  map<string, string>::iterator iter = out_headers.find(header_name);
  // 命中时复制头值，避免依赖稍后可能移走的头表。
  if (iter != out_headers.end()) {
    str = iter->second;
  } else {
    // 缺失字段用空串表示。
    str.clear();
  }
}

// 将远端传回的秒数和可选纳秒数还原为修改时间。
static int parse_rgwx_mtime(const DoutPrefixProvider *dpp, CephContext *cct, const string& s, ceph::real_time *rt)
{
  string err;
  vector<string> vec;

  // 按点号拆分两个整数部分。
  get_str_vec(s, ".", vec);

  // 至少需要秒数字段。
  if (vec.empty()) {
    return -EINVAL;
  }

  // 秒数按十进制严格解析，缺省纳秒为零。
  long secs = strict_strtol(vec[0].c_str(), 10, &err);
  long nsecs = 0;
  // 秒数转换失败时不写输出时间。
  if (!err.empty()) {
    ldpp_dout(dpp, 0) << "ERROR: failed converting mtime (" << s << ") to real_time " << dendl;
    return -EINVAL;
  }

  // 有第二段时把它直接当纳秒整数，不按小数位数缩放。
  if (vec.size() > 1) {
    nsecs = strict_strtol(vec[1].c_str(), 10, &err);
    // 纳秒字段格式错误同样中止完成流程。
    if (!err.empty()) {
      ldpp_dout(dpp, 0) << "ERROR: failed converting mtime (" << s << ") to real_time " << dendl;
      return -EINVAL;
    }
  }

  // 两部分均解析成功后才更新调用方的时间。
  *rt = utime_t(secs, nsecs).to_real_time();

  return 0;
}

// 按对象地址构造可直接交给请求准备阶段的资源路径。
static void send_prepare_convert(const rgw_obj& obj, string *resource)
{
  string urlsafe_bucket, urlsafe_object;
  // 用带租户分隔符的桶键定位目标，桶段单独编码。
  url_encode(obj.bucket.get_key(':', 0), urlsafe_bucket);
  // do not encode slash. It leads to 404 errors when fetching objects inside folders.
  // 保留对象名中的斜杠，使路径层次与远端一致。
  url_encode(obj.key.name, urlsafe_object, false);
  *resource = urlsafe_bucket + "/" + urlsafe_object;
}

// 将对象形式的发送请求转交给资源字符串重载。
int RGWRESTStreamRWRequest::send_request(const DoutPrefixProvider *dpp, RGWAccessKey& key, map<string, string>& extra_headers, const rgw_obj& obj, RGWHTTPManager *mgr)
{
  string resource;
  // 先按桶和对象各自的规则转换资源名。
  send_prepare_convert(obj, &resource);

  // 字符串发送入口还会经过其自身的路径编码步骤。
  return send_request(dpp, &key, extra_headers, resource, mgr);
}

// 只准备对象请求，留给调用方决定提交时机。
int RGWRESTStreamRWRequest::send_prepare(const DoutPrefixProvider *dpp, RGWAccessKey& key, map<string, string>& extra_headers, const rgw_obj& obj)
{
  string resource;
  // 将桶键与对象名编码为资源路径。
  send_prepare_convert(obj, &resource);

  // 已完成分段编码，直接进入内部准备函数。
  return do_send_prepare(dpp, &key, extra_headers, resource);
}

// 为字符串形式的资源准备可选的上传正文。
int RGWRESTStreamRWRequest::send_prepare(const DoutPrefixProvider *dpp, RGWAccessKey *key, map<string, string>& extra_headers, const string& resource,
                                           bufferlist *send_data)
{
  string new_resource;
  //do not encode slash
  // 对整个资源编码但保留路径分隔符。
  url_encode(resource, new_resource, false);

  // 将编码结果和可空正文交给共用准备流程。
  return do_send_prepare(dpp, key, extra_headers, new_resource, send_data);
}

// 确定实际寻址方式，保存延迟签名和发送所需的输入。
int RGWRESTStreamRWRequest::do_send_prepare(const DoutPrefixProvider *dpp, RGWAccessKey *key, map<string, string>& extra_headers, const string& resource,
                                         bufferlist *send_data)
{
  // 复制原端点以便根据桶名改变主机。
  RGWEndpoint new_endpoint = endpoint;

  // 确保端点基础路径与资源之间有分隔符。
  new_endpoint.add_trailing_slash();

  string new_resource;
  string bucket_name;
  string old_resource = resource;
  string new_host = host;

  // 去掉资源开头的一条斜杠，避免重复拼接。
  if (resource[0] == '/') {
    new_resource = resource.substr(1);
  } else {
    new_resource = resource;
  }

  // 第一段作为虚拟主机模式候选桶名。
  size_t pos = new_resource.find("/");
  bucket_name = new_resource.substr(0, pos);

  //when dest is a bucket with out other params, uri should end up with '/'
  // 只有桶名且无参数时先补分隔符，后面仍按原查找结果判断有无对象。
  if(pos == string::npos && params.size() == 0 && host_style == VirtualStyle) {
    new_resource.append("/");
  }

  // 虚拟主机模式把桶从路径搬到主机名中。
  if (host_style == VirtualStyle) {
    new_host = bucket_name + "." + host;
    // 传输端点和签名使用同一个带桶主机名。
    new_endpoint.set_host(new_host);
    // 原资源没有分隔符表示只访问桶，清空剩余路径。
    if(pos == string::npos) {
      new_resource = "";
    } else {
      // 有对象时只保留桶名之后的部分。
      new_resource = new_resource.substr(pos+1);
    }
  }
  // 调整主机后确保端点仍有路径分隔符。
  new_endpoint.add_trailing_slash();

  // 就地构造生成器，借用本请求保存的环境和请求信息。
  headers_gen.emplace(cct, &new_env, &new_info);

  ldpp_dout(this, 20) << __func__ << "(): host = " << host << " , resource = " << resource
    << " , new_host = " << new_host << " , new_endpoint = " << new_endpoint
    << " , new_resource = " << new_resource << dendl;

  // 同时生成传输地址和待签名的路径与参数。
  headers_gen->init(method, new_host, resource_prefix, new_endpoint, new_resource, params, api_name);

  // 签名前加入调用者指定的条件头和元数据。
  headers_gen->set_http_attrs(extra_headers);

  // 有凭据时复制保存，使实际发送不依赖调用方密钥的寿命。
  if (key) {
    sign_key = *key;
  }

  // 提供完整输入缓冲时同时设置长度和上传提示。
  if (send_data) {
    // 在交换缓冲前记录字节总数。
    set_send_length(send_data->length());
    // 接管正文缓冲，后续发送从请求自己的队列取数据。
    set_outbl(*send_data);
    // 即使方法本身不能表明有正文，也提示底层准备发送。
    set_send_data_hint(true);
  }

  // 用准备后的方法和端点更新 HTTP 客户端。
  method = new_info.method;
  endpoint = headers_gen->get_endpoint();

  return 0;
}

// 一次完成资源准备和请求提交，响应另行等待。
int RGWRESTStreamRWRequest::send_request(const DoutPrefixProvider *dpp, RGWAccessKey *key, map<string, string>& extra_headers, const string& resource,
                                         RGWHTTPManager *mgr, bufferlist *send_data)
{
  // 准备阶段可能接管调用方的正文缓冲。
  int ret = send_prepare(dpp, key, extra_headers, resource, send_data);
  // 准备失败时不进入签名和提交阶段。
  if (ret < 0) {
    return ret;
  }

  // 返回提交结果，远端操作结果由完成路径取得。
  return send(mgr);
}


// 临近提交时根据已备齐的正文和凭据生成请求头。
int RGWRESTStreamRWRequest::send(RGWHTTPManager *mgr)
{
  // 尚未完成准备就没有可用的签名环境，拒绝提交。
  if (!headers_gen) {
    ldpp_dout(this, 0) << "ERROR: " << __func__ << "(): send_prepare() was not called: likely a bug!" << dendl;
    return -EINVAL;
  }

  const bufferlist *outblp{nullptr};

  // 只比较长度，不检查是否显式设置过长度，默认零值也会与空缓冲匹配。
  if (send_len == outbl.length()) {
    outblp = &outbl;
  }

  // 未提供凭据时直接使用已有请求头。
  if (sign_key) {
    // 使用当前可用的完整正文或空指针生成签名。
    int r = headers_gen->sign(this, *sign_key, outblp);
    // 签名失败时请求仍未交给 HTTP 管理器。
    if (r < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to sign request" << dendl;
      return r;
    }
  }

  // 签名完成后再复制环境，确保授权字段也会发送。
  for (const auto& kv: new_env.get_map()) {
    headers.emplace_back(kv);
  }

  // 交给流式基类选择默认或调用方指定的管理器。
  return RGWHTTPStreamRWRequest::send(mgr);
}

// 等待流式请求结束，按需提取对象元数据和完整响应头。
int RGWHTTPStreamRWRequest::complete_request(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             string *etag,
                                             real_time *mtime,
                                             uint64_t *psize,
                                             map<string, string> *pattrs,
                                             map<string, string> *pheaders)
{
  // 不持头表锁等待底层置位 done，收到头部结束空行时正文可能还没到达。
  int ret = wait(dpp, y);
  // 底层失败时直接返回，不再填写各可选输出。
  if (ret < 0) {
    return ret;
  }

  // 读取和移交头表期间排除取走头表的其他调用，提前返回也自动解锁。
  unique_lock guard(out_headers_lock);

  // 请求了实体标记时先提取，缺失会清空输出。
  if (etag) {
    set_str_from_headers(out_headers, "ETAG", *etag);
  }
  // 只有状态映射非负才解释对象时间和大小。
  if (status >= 0) {
    // 空输出指针表示调用方无需修改时间。
    if (mtime) {
      string mtime_str;
      // 从区域同步扩展头读取时间文本。
      set_str_from_headers(out_headers, "RGWX_MTIME", mtime_str);
      // 非空时按秒和纳秒解析。
      if (!mtime_str.empty()) {
        int ret = parse_rgwx_mtime(this, cct, mtime_str, mtime);
        // 格式错误立即返回，此前给出的实体标记不会回滚。
        if (ret < 0) {
          return ret;
        }
      } else {
        // 缺少时间头时显式写入默认时间点。
        *mtime = real_time();
      }
    }
    // 只有请求了对象大小才要求远端提供可解析的大小字段。
    if (psize) {
      string size_str;
      // 取对象字节数，传输正文可能另含嵌入元数据。
      set_str_from_headers(out_headers, "RGWX_OBJECT_SIZE", size_str);
      string err;
      // 将十进制文本转换到调用方的大小输出。
      *psize = strict_strtoll(size_str.c_str(), 10, &err);
      // 缺失或非法大小都视为远端元数据错误。
      if (!err.empty()) {
        ldpp_dout(this, 0) << "ERROR: failed parsing embedded metadata object size (" << size_str << ") to int " << dendl;
        return -EIO;
      }
    }
  }

  // 仅在需要属性时扫描响应头，保留输出表中其他已有项。
  for (auto iter = out_headers.begin(); pattrs && iter != out_headers.end(); ++iter) {
    const string& attr_name = iter->first;
    // 只将带区域扩展属性前缀的头还原为对象属性。
    if (attr_name.compare(0, sizeof(RGW_HTTP_RGWX_ATTR_PREFIX) - 1, RGW_HTTP_RGWX_ATTR_PREFIX) == 0) {
      std::string name;
      name.reserve(attr_name.size() - (sizeof(RGW_HTTP_RGWX_ATTR_PREFIX) - 1));
      // 去掉协议前缀并恢复小写和连字符形式。
      lowercase_dash_transform(
          std::string_view{attr_name}.substr(
              sizeof(RGW_HTTP_RGWX_ATTR_PREFIX) - 1),
          std::back_inserter(name));
      // 同名属性用本次响应值覆盖。
      (*pattrs)[std::move(name)] = iter->second;
    }
  }

  // 在所有单项提取结束后才能移走整张头表。
  if (pheaders) {
    *pheaders = std::move(out_headers);
  }
  // 返回状态行对应的本地结果。
  return status;
}

// 在一组响应头结束时通知流式消费者。
int RGWHTTPStreamRWRequest::handle_headers(const map<string, string>& headers, int http_status)
{
  // 注册了消费者才转交状态和头表，回调仍处于头表锁内。
  if (cb) {
    return cb->handle_headers(headers, http_status);
  }

  // 无消费者时允许传输继续。
  return 0;
}

// 流式模式关注正文前的内嵌元数据长度，不沿用简单请求的缓存上限。
int RGWHTTPStreamRWRequest::handle_header(std::string_view name, std::string_view val)
{
  // 只有该扩展头会改变正文消费者的分段依据。
  if (name == "RGWX_EMBEDDED_METADATA_LEN") {
    // 长度以字节为单位，允许显式为零。
    auto len = ceph::parse<std::uint64_t>(val);
    // 非法长度使头回调失败，防止按错误边界拆分正文。
    if (!len) {
      ldpp_dout(this, 0) << "ERROR: failed converting embedded metadata len (" << val << ") to int " << dendl;
      return -EINVAL;
    }

    // 这里直接解引用回调，接收该头的请求必须事先安装消费者。
    cb->set_extra_data_len(*len);
  }
  return 0;
}

// 把新到字节与上次未消费的尾部合并后交给流式消费者。
int RGWHTTPStreamRWRequest::receive_data(void *ptr, size_t len, bool *pause)
{
  // 保存本轮输入长度，区分网络交付量和消费者报告的进度。
  size_t orig_len = len;

  // 没有消费者时跳过缓存，仅推进偏移。
  if (cb) {
    // 新输入追加在尚未处理的旧字节之后。
    in_data.append((const char *)ptr, len);

    // 记录回调前总长度，允许消费者自行从缓冲移走数据。
    size_t orig_in_data_len = in_data.length();

    // 消费者可请求暂停，包装层会记住本批长度，恢复时跳过传输层重送的字节。
    int ret = cb->handle_data(in_data, pause);
    // 负值直接中止接收，不推进本轮偏移。
    if (ret < 0)
      return ret;
    // 零表示这批积累数据已处理完，清空缓冲。
    if (ret == 0) {
      in_data.clear();
    } else {
      /* partial read */
      // 部分消费允许缩短缓冲，但不能向其中追加内容。
      ceph_assert(in_data.length() <= orig_in_data_len);
      // 正返回值表示已消费字节数，用于计算剩余尾部。
      len = ret;
      bufferlist bl;
      // 基于回调前长度计算还需保留的字节数。
      size_t left_to_read = orig_in_data_len - len;
      // 若消费者尚未移走全部已处理前缀，只补删差额。
      if (in_data.length() > left_to_read) {
        in_data.splice(0, in_data.length() - left_to_read, &bl);
      }
    }
  }
  // 部分消费按返回值推进，其余情况按本次新到字节数推进。
  ofs += len;
  // 未消费的尾部由本对象保存，向包装层返回本轮原始长度。
  return orig_len;
}

// 切换空队列时是否仍需等待生产者的流式写模式。
void RGWHTTPStreamRWRequest::set_stream_write(bool s) {
  // 与发送回调共用写锁，使空队列判断看到一致的模式。
  std::lock_guard wl{write_lock};
  stream_writes = s;
}

// 请求 HTTP 管理器恢复已暂停的接收。
void RGWHTTPStreamRWRequest::unpause_receive()
{
  // 基类要求持有请求锁才能检查管理器和实际暂停状态。
  std::lock_guard req_locker{get_req_lock()};
  // 这里检查派生类的本地标志，底层另行核对请求数据中的暂停位。
  if (!read_paused) {
    // 基类忽略已结束或未暂停的请求，其余情况由管理器排队通知传输线程恢复。
    _set_read_paused(false);
  }
}

// 生产者交出一批数据，并通知传输层可以继续取数。
void RGWHTTPStreamRWRequest::add_send_data(bufferlist& bl)
{
  // 写锁保护追加，基类请求锁保护随后对管理器和发送暂停位的检查。
  std::scoped_lock locker{get_req_lock(), write_lock};
  // 将输入链移到队尾，调用方不再保有这批待发内容。
  outbl.claim_append(bl);
  // 先入队再申请恢复，底层已结束时不会重新提交。
  _set_write_paused(false);
}

// 返回调用瞬间仍在本地排队的字节数。
uint64_t RGWHTTPStreamRWRequest::get_pending_send_size()
{
  // 与追加及取数使用同一写锁，读取一致的队列长度。
  std::lock_guard wl{write_lock};
  return outbl.length();
}

// 生产者声明不再追加，已排队的字节仍要发送。
void RGWHTTPStreamRWRequest::finish_write()
{
  // 同时保护完成标记和请求暂停状态，与追加路径采用相同的锁组合。
  std::scoped_lock locker{get_req_lock(), write_lock};
  // 让空队列分支不再仅因流式模式而等待新数据。
  write_stream_complete = true;
  // 唤醒可能正在等数据的传输，使其重新判断是否结束。
  _set_write_paused(false);
}

// HTTP 层拉取待发字节时区分暂时缺数据和真正结束。
int RGWHTTPStreamRWRequest::send_data(void *ptr, size_t len, bool *pause)
{
  uint64_t out_len;
  uint64_t send_size;
  {
    // 持写锁检查队列、生产者完成标记和累计发送量，防止并发追加改变判断。
    std::lock_guard wl{write_lock};

    // 队列空时需要结合模式和声明的总长度决定是否暂停。
    if (outbl.length() == 0) {
      // 流尚未关闭或声明长度尚未满足时，零字节返回须配合暂停标志。
      if ((stream_writes && !write_stream_complete) ||
          (write_ofs < send_len)) {
        *pause = true;
      }
      // 没有请求暂停时，底层可把零字节视为输入结束。
      return 0;
    }

    // 单次取数不能超过回调缓冲容量或当前排队量。
    len = std::min(len, (size_t)outbl.length());

    bufferlist bl;
    // 从队首摘下本批，剩余部分留待下一次回调。
    outbl.splice(0, len, &bl);
    send_size = bl.length();
    // 只有实际取到数据才写入传输缓冲并累计字节数。
    if (send_size > 0) {
      memcpy(ptr, bl.c_str(), send_size);
      // 此偏移表示交给 HTTP 层的字节，不代表远端已确认。
      write_ofs += send_size;
    }

    // 在解锁前记下本次取数后的队列长度。
    out_len = outbl.length();
  }
  /* don't need to be under write_lock here, avoid deadlocks in case notify callback
   * needs to lock */
  // 解锁后通知生产方，允许回调再次访问队列而不自锁。
  if (write_drain_cb) {
    // 通知携带取数时的快照，并发追加可能已改变当前长度。
    write_drain_cb->notify(out_len);
  }
  // 返回实际提供给传输层的字节数。
  return send_size;
}

// 将已准备好的流式请求提交到 HTTP 管理器。
int RGWHTTPStreamRWRequest::send(RGWHTTPManager *mgr)
{
  // 未指定管理器时走公共异步发送入口。
  if (!mgr) {
    return RGWHTTP::send(this);
  }

  // 显式管理器接手调度，调用方仍需保持请求存活。
  int r = mgr->add_request(this);
  // 入队失败直接回传，不能按远端操作成功处理。
  if (r < 0)
    return r;

  // 成功只表明已提交，最终状态仍需等待。
  return 0;
}
