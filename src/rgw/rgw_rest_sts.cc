// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <openssl/ssl.h>
#include <openssl/x509.h>
#include <openssl/pem.h>
#include <openssl/bio.h>
#include <netdb.h>

#include <cerrno>
#include <vector>
#include <string>
#include <array>
#include <iomanip>
#include <string_view>
#include <sstream>
#include <memory>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/format.hpp>
#include <boost/optional.hpp>
#include <boost/utility/in_place_factory.hpp>
#include <boost/tokenizer.hpp>



#include "ceph_ver.h"
#include "common/errno.h"
#include "common/Formatter.h"
#include "common/utf8.h"
#include "common/ceph_json.h"

#include "rgw_rest.h"
#include "rgw_account.h"
#include "rgw_auth.h"
#include "rgw_auth_registry.h"
#include "jwt-cpp/jwt.h"
#include "rgw_rest_sts.h"
#include "rgw_sts_jwks.h"

#include "rgw_formats.h"
#include "rgw_client_io.h"

#include "rgw_request.h"
#include "rgw_process.h"
#include "rgw_iam_policy.h"
#include "rgw_iam_policy_keywords.h"

#include "rgw_sts.h"
#include "rgw_rest_oidc_provider.h"
#include "rgw_url.h"
#include "rgw_asio_thread.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

namespace rgw::auth::sts {

// 仅当请求提供非空 Web 令牌时才尝试此认证引擎。
bool
WebTokenEngine::is_applicable(const std::string& token) const noexcept
{
  return ! token.empty();
}

// 从角色 ARN 的账户段提取提供方查找范围，解析失败返回空串。
std::string
WebTokenEngine::get_role_tenant(const string& role_arn) const
{
  string tenant;
  auto r_arn = rgw::ARN::parse(role_arn);
  // 这里保留原始账户段，稍后再区分账户编号与租户名。
  if (r_arn) {
    tenant = r_arn->account;
  }
  return tenant;
}

// 从角色资源路径取用于按名加载的末段。
std::string
WebTokenEngine::get_role_name(const string& role_arn) const
{
  string role_name;
  auto r_arn = rgw::ARN::parse(role_arn);
  // 只有 ARN 解析成功才有可拆分的资源部分。
  if (r_arn) {
    role_name = r_arn->resource;
  }
  // 跳过空资源，保留解析失败时的空名称。
  if (!role_name.empty()) {
    auto pos = role_name.find_last_of('/');
    // 有路径时去掉最后一个斜杠及之前的部分，路径一致性由服务层检查。
    if(pos != string::npos) {
      role_name = role_name.substr(pos + 1);
    }
  }
  return role_name;
}

// 先查目标角色范围内的身份提供方，再按账户条件考虑全局记录。
int WebTokenEngine::load_provider(const DoutPrefixProvider* dpp, optional_yield y,
                                  const string& role_arn, const string& iss,
                                  RGWOIDCProviderInfo& info,
                                  bool& is_global_oidc) const
{
  // 提供方查找范围来自目标角色，签发者只用于选择该范围内的记录。
  string tenant = get_role_tenant(role_arn);
  // 默认按局部提供方处理，只有全局读取成功才翻转标记。
  is_global_oidc = false;

  // 保留原签发者供发现请求使用，在副本中移除匹配的地址片段。
  string idp_url = iss;
  auto pos = idp_url.find("http://");
  // 没找到 HTTP 片段才尝试 HTTPS。
  if (pos == std::string::npos) {
    pos = idp_url.find("https://");
    // 匹配 HTTPS 时删除八个字符，不再单独去掉 www。
    if (pos != std::string::npos) {
      idp_url.erase(pos, 8);
    } else {
      pos = idp_url.find("www.");
      // 两种协议片段都未匹配时才尝试移除 www。
      if (pos != std::string::npos) {
        idp_url.erase(pos, 4);
      }
    }
  } else {
    // HTTP 分支去掉七个字符以形成查找键。
    idp_url.erase(pos, 7);
  }

  // 先读取角色所属范围内登记的客户端列表和证书指纹。
  int r = driver->load_oidc_provider(dpp, y, tenant, idp_url, info, nullptr);
  // Global providers are account-scoped only: fall back only when the role's
  // tenant is a valid account id. Legacy tenant-based roles must not be able
  // to consume global providers.
  // 只有账户编号有效且局部记录缺失才回退，其他读取错误原样返回。
  if (r == -ENOENT && tenant != global_oidc_id &&
      rgw::account::validate_id(tenant)) {
    ldpp_dout(dpp, 20) << "no OIDC provider found for tenant '" << tenant
        << "' and url '" << idp_url << "', trying global" << dendl;
    // 复用同一个提供方地址，在全局范围再查一次。
    r = driver->load_oidc_provider(dpp, y, global_oidc_id, idp_url, info, nullptr);
    // 将实际命中全局记录的结果交给身份对象。
    if (r == 0) {
      is_global_oidc = true;
    }
  }
  return r;
}

// 对提供方登记的客户端标识逐项做精确比较。
bool
WebTokenEngine::is_client_id_valid(vector<string>& client_ids, const string& client_id) const
{
  // 任一条目相等即可提前成功，遍历完仍未匹配则返回失败。
  for (auto it : client_ids) {
    if (it == client_id) {
      return true;
    }
  }
  return false;
}

// 将一张 PEM 证书的指纹与提供方登记值比较。
bool
WebTokenEngine::is_cert_valid(const vector<string>& thumbprints, const string& cert) const
{
  //calculate thumbprint of cert
  // 从证书字符串建立只读输入，局部智能指针负责各条返回路径的释放。
  std::unique_ptr<BIO, decltype(&BIO_free_all)> certbio(BIO_new_mem_buf(cert.data(), cert.size()), BIO_free_all);
  std::unique_ptr<BIO, decltype(&BIO_free_all)> keybio(BIO_new(BIO_s_mem()), BIO_free_all);
  string pw="";
  // 解析出独立持有的证书对象，失败时无法进行指纹匹配。
  std::unique_ptr<X509, decltype(&X509_free)> x_509cert(PEM_read_bio_X509(certbio.get(), nullptr, nullptr, const_cast<char*>(pw.c_str())), X509_free);
  if (!x_509cert) {
    return false;
  }
  // 这里的 SHA-1 用来计算证书指纹，令牌签名另行验证。
  const EVP_MD* fprint_type = EVP_sha1();
  unsigned int fprint_size;
  unsigned char fprint[EVP_MAX_MD_SIZE];

  // 摘要计算失败就拒绝该证书，不读取未填充的缓冲区。
  if (!X509_digest(x_509cert.get(), fprint_type, fprint, &fprint_size)) {
    return false;
  }
  stringstream ss;
  // 逐字节输出两位十六进制字符，保留前导零且不加分隔符。
  for (unsigned int i = 0; i < fprint_size; i++) {
    ss << std::setfill('0') << std::setw(2) << std::hex << (0xFF & (unsigned int)fprint[i]);
  }
  std::string digest = ss.str();

  // 任一登记指纹忽略大小写后相等即可接受。
  for (auto& it : thumbprints) {
    if (boost::iequals(it,digest)) {
      return true;
    }
  }
  return false;
}

// 把声明递归展开为键值对，重复项的保留规则取决于目标容器。
template <typename T>
void
WebTokenEngine::recurse_and_insert(const string& key, const jwt::claim& c, T& t) const
{
  string s_val;
  jwt::claim::type c_type = c.get_type();
  switch(c_type) {
    // 空值不产生可用于条件匹配的条目。
    case jwt::claim::type::null:
      break;
    // 布尔值和两类数值共用 JSON 文本表示。
    case jwt::claim::type::boolean:
    case jwt::claim::type::number:
    case jwt::claim::type::int64:
    {
      s_val = c.to_json().serialize();
      t.emplace(std::make_pair(key, s_val));
      break;
    }
    // 字符串取实际内容，避免把 JSON 引号带入策略条件。
    case jwt::claim::type::string:
    {
      s_val = c.to_json().to_str();
      t.emplace(std::make_pair(key, s_val));
      break;
    }
    // 数组中的每个元素沿用同一个键，支持多值声明。
    case jwt::claim::type::array:
    {
      const picojson::array& arr = c.as_array();
      // 对嵌套数组或对象继续展开，直到得到标量。
      for (auto& a : arr) {
        recurse_and_insert(key, jwt::claim(a), t);
      }
      break;
    }
    // 对象成员改用自己的名称，不保留父键路径。
    case jwt::claim::type::object:
    {
      const picojson::object& obj = c.as_object();
      // 逐个递归写入同一容器，来自不同层级的同名项可能相遇。
      for (auto& m : obj) {
        recurse_and_insert(m.first, jwt::claim(m.second), t);
      }
      break;
    }
  }
  return;
}

//Extract all token claims so that they can be later used in the Condition element of Role's trust policy
// 将普通声明与需要单独授权的主体标签分开收集。
WebTokenEngine::token_t
WebTokenEngine::get_token_claims(const jwt::decoded_jwt& decoded) const
{
  WebTokenEngine::token_t token;
  // 遍历载荷声明，令牌头中的算法和密钥标识不进入条件表。
  const auto& claims = decoded.get_payload_claims();

  for (auto& c : claims) {
    // 跳过保留的标签命名空间，稍后单独检查其结构。
    if (c.first == string(princTagsNamespace)) {
      continue;
    }
    // 同名声明可对应多个值，供身份应用器填充策略环境。
    recurse_and_insert(c.first, c.second, token);
  }
  return token;
}

//Offline validation of incoming Web Token which is a signed JWT (JSON Web Token)
// 在交出声明、主体标签和提供方范围前完成提供方检查及验签。
std::tuple<boost::optional<WebTokenEngine::token_t>, boost::optional<WebTokenEngine::principal_tags_t>, bool>
WebTokenEngine::get_from_jwt(const DoutPrefixProvider* dpp, const std::string& token, const req_state* const s,
			     optional_yield y) const
{
  bool is_global_oidc = false;
  WebTokenEngine::token_t t;
  WebTokenEngine::principal_tags_t principal_tags;
  try {
    // 解码仅为读取候选声明，此时还不能据此授予身份。
    const auto& decoded = jwt::decode(token);

    auto& payload = decoded.get_payload();
    ldpp_dout(dpp, 20) << " payload = " << payload << dendl;

    // 先收集后续构造身份所需的声明，验证失败时整批丢弃。
    t = get_token_claims(decoded);

    string iss;
    // 签发者用于定位登记记录和发现密钥地址。
    if (decoded.has_issuer()) {
      iss = decoded.get_issuer();
    }

    set<string> aud;
    // 受众可能有多个，逐一匹配提供方的客户端列表。
    if (decoded.has_audience()) {
      aud = decoded.get_audience();
    }

    string client_id;
    // 优先读取下划线形式的客户端标识。
    if (decoded.has_payload_claim("client_id")) {
      client_id = decoded.get_payload_claim("client_id").as_string();
    }
    // 第一种写法缺失或为空时兼容驼峰写法。
    if (client_id.empty() && decoded.has_payload_claim("clientId")) {
      client_id = decoded.get_payload_claim("clientId").as_string();
    }
    string azp;
    // 授权方标识也可作为客户端匹配的候选值。
    if (decoded.has_payload_claim("azp")) {
      azp = decoded.get_payload_claim("azp").as_string();
    }

    // 结合请求中的角色与令牌中的签发者查找提供方。
    string role_arn = s->info.args.get("RoleArn");
    RGWOIDCProviderInfo provider;
    // 记录实际命中的范围，供后续创建身份时使用。
    int r = load_provider(dpp, y, role_arn, iss, provider, is_global_oidc);
    // 找不到提供方或读取失败均不能继续认证。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "Couldn't get oidc provider info using input iss" << iss << dendl;
      throw std::system_error(EACCES, std::system_category());
    }
    // 只有出现约定命名空间时才提取独立的主体标签。
    if (decoded.has_payload_claim(string(princTagsNamespace))) {
      auto& cl = decoded.get_payload_claim(string(princTagsNamespace));
      // 标签必须是对象或数组，标量会进入下方异常分支。
      if (cl.get_type() == jwt::claim::type::object || cl.get_type() == jwt::claim::type::array) {
        // 展开后用集合去除完全相同的键值对。
        recurse_and_insert("dummy", cl, principal_tags);
        for (auto it : principal_tags) {
          ldpp_dout(dpp, 5) << "Key: " << it.first << " Value: " << it.second << dendl;
        }
      } else {
        ldpp_dout(dpp, 0) << "Malformed principal tags" << cl.as_string() << dendl;
        // 非法标签结构使整份令牌失效。
        throw std::system_error(EINVAL, std::system_category());
      }
    }
    // 提供方未登记客户端时跳过这组匹配，仍需验证签名。
    if (! provider.client_ids.empty()) {
      bool found = false;
      // 任一受众命中即可结束遍历。
      for (auto& it : aud) {
        if (is_client_id_valid(provider.client_ids, it)) {
          found = true;
          break;
        }
      }
      // 受众未命中时再考察客户端和授权方，三者都不匹配才拒绝。
      if (! found && ! is_client_id_valid(provider.client_ids, client_id) && ! is_client_id_valid(provider.client_ids, azp)) {
        ldpp_dout(dpp, 0) << "Client id in token doesn't match with that registered with oidc provider" << dendl;
        throw std::system_error(EACCES, std::system_category());
      }
    }
    //Validate signature
    // 缺少算法声明时返回空结果，不尝试选择密钥。
    if (decoded.has_algorithm()) {
      auto& algorithm = decoded.get_algorithm();
      try {
        // 按签发者发现密钥并验签，标准异常在这里转换为访问拒绝。
        validate_signature(dpp, decoded, algorithm, iss, provider.thumbprints, y);
      } catch (const std::exception& e) {
        throw std::system_error(EACCES, std::system_category());
      }
    } else {
      // 用未设置的可选值表示失败，与成功但没有标签区分。
      return {boost::none, boost::none, false};
    }
  // 解码、提供方检查或验签抛出的标准异常统一丢弃候选身份。
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 5) << "Invalid JWT token" << dendl;
    return {boost::none, boost::none, false};
  }
  // 验证成功后才把声明及全局提供方标志一起返回。
  return {t, principal_tags, is_global_oidc};
}

// 从签发者的发现文档取得公钥集合地址。
std::string
WebTokenEngine::get_cert_url(const string& iss, const DoutPrefixProvider *dpp, optional_yield y) const
{
  string cert_url;
  string openidc_wellknown_url = iss;
  bufferlist openidc_resp;

  // 访问末字符要求地址非空，去除结尾斜杠避免拼出双斜杠。
  if (openidc_wellknown_url.back() == '/') {
    openidc_wellknown_url.pop_back();
  }
  // 发现路径追加在原有签发者路径之下。
  openidc_wellknown_url.append("/.well-known/openid-configuration");

  // 将发现文档响应保存在本次调用的缓冲区中。
  RGWHTTPTransceiver openidc_req(cct, "GET", openidc_wellknown_url, &openidc_resp);

  // 把请求让出上下文交给 HTTP 层，调用返回后再解析内容。
  int res = openidc_req.process(dpp, y);
  if (res < 0) {
    ldpp_dout(dpp, 10) << "HTTP request res: " << res << dendl;
    // 此处抛出整数错误码，不会匹配上层仅捕获标准异常的分支。
    throw -EINVAL;
  }

  //Debug only
  ldpp_dout(dpp, 20) << "HTTP status: " << openidc_req.get_http_status() << dendl;
  ldpp_dout(dpp, 20) << "JSON Response is: " << openidc_resp.c_str() << dendl;

  JSONParser parser;
  // 文档无法解析时保持空地址，由调用者拒绝。
  if (parser.parse(openidc_resp)) {
    JSONObj::data_val val;
    // 仅使用发现文档中的 jwks_uri，缺失时同样返回空串。
    if (parser.get_data("jwks_uri", &val)) {
      cert_url = val.str.c_str();
      ldpp_dout(dpp, 20) << "Cert URL is: " << cert_url.c_str() << dendl;
    } else {
      ldpp_dout(dpp, 0) << "Malformed json returned while fetching openidc url" << dendl;
    }
  }
  return cert_url;
}

// 顺序尝试解析出的流式套接字地址，向调用者移交首个已连接的描述符。
int
WebTokenEngine::create_connection(const DoutPrefixProvider* dpp, const std::string& hostname, int port) const
{
  struct addrinfo hints = {};
  // 不限定地址族，使解析器可以返回不同协议族的地址。
  hints.ai_family = AF_UNSPEC;
  hints.ai_socktype = SOCK_STREAM;
  struct addrinfo* addrs = nullptr;
  const auto service = std::to_string(port);
  // 端口转为服务字符串，解析失败时没有可尝试的地址。
  int ret = getaddrinfo(hostname.c_str(), service.c_str(), &hints, &addrs);
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "getaddrinfo failed for host: " << hostname
                    << ": " << gai_strerror(ret) << dendl;
    return -1;
  }

  // 用负值表示尚未建立连接或所有候选地址均失败。
  int sock = -1;
  // 每轮按当前候选地址的协议创建套接字。
  for (auto ai = addrs; ai != nullptr; ai = ai->ai_next) {
    sock = socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    // 单个套接字创建失败仍可继续尝试后续地址。
    if (sock < 0) {
      ldpp_dout(dpp, 10) << "creation of socket failed: " << sock << dendl;
      continue;
    }
    // 连接成功即退出循环，保留描述符供 TLS 使用。
    if (connect(sock, ai->ai_addr, ai->ai_addrlen) == 0) {
      break;
    }
    ldpp_dout(dpp, 10) << "connection to " << hostname << ":" << port
                      << " failed: " << cpp_strerror(errno) << dendl;
    // 关闭未连接成功的描述符并重置结果，避免返回已关闭的值。
    close(sock);
    sock = -1;
  }
  // 地址链在连接尝试结束后即可释放，与成功建立的连接相互独立。
  freeaddrinfo(addrs);
  return sock;
}

// 截取对端给出的最后一张完整证书，位置本身不证明它是根证书。
std::string
WebTokenEngine::extract_last_certificate(const DoutPrefixProvider* dpp, const std::string& pem_chain) const
{
  const std::string BEGIN_MARKER = "-----BEGIN CERTIFICATE-----";
  const std::string END_MARKER = "-----END CERTIFICATE-----";

  // Find the last occurrence of BEGIN marker
  size_t begin_pos = pem_chain.rfind(BEGIN_MARKER);
  // 没有起始标记时无法选择证书，交由指纹检查方处理异常。
  if (begin_pos == std::string::npos) {
    ldpp_dout(dpp, 10) << "No BEGIN marker found in certificate chain" << dendl;
    throw std::runtime_error("No BEGIN marker found in certificate chain");
  }

  // Find the END marker that comes after the last BEGIN marker
  size_t end_pos = pem_chain.find(END_MARKER, begin_pos);
  // 最后一个起始标记之后必须有结束标记，不能退回前一张证书。
  if (end_pos == std::string::npos) {
    ldpp_dout(dpp, 10) << "No matching END marker found after last BEGIN marker" << dendl;
    throw std::runtime_error("No matching END marker found after last BEGIN marker");
  }

  // Calculate the start and length of the complete certificate (including markers)
  // 将两端标记计入长度，确保截取结果能交给 PEM 读取器。
  size_t cert_length = (end_pos + END_MARKER.length()) - begin_pos;

  // Extract the complete certificate
  std::string last_cert = pem_chain.substr(begin_pos, cert_length);

  return last_cert;
}

// 结束 TLS 会话并释放会话及上下文，套接字仍由调用方关闭。
void
WebTokenEngine::shutdown_ssl(const DoutPrefixProvider* dpp, SSL* ssl, SSL_CTX* ctx) const
{
  // 第一次关闭可能只发出了本端的关闭通知。
  int status = SSL_shutdown(ssl);
  //status = 0, we have issued shutdown but not acknowledged by remote connection
  //status = 1, remote connection has shutdown
  //status !=1 && != 0, error
  // 仅在尚未收到对端确认时再调用一次。
  if (status == 0) {
    status = SSL_shutdown(ssl);
  }
  // 关闭未完成也继续回收资源，不把连接留给后续请求。
  if (status != 1) {
    auto error = SSL_get_error(ssl, status);
    ldpp_dout(dpp, 10) << "SSL shutdown failed with error: "<< error << dendl;
  }
  // 释放会话后，从会话借用的证书链也不再可用。
  SSL_free(ssl); // This also frees cert chains
  SSL_CTX_free(ctx);
}

// 单独连接密钥端点，复制对端证书链用于地址指纹检查。
std::string
WebTokenEngine::connect_to_host_get_cert_chain(const DoutPrefixProvider* dpp, const std::string& hostname, int port) const
{
  // 这里直接解析地址、连接和握手，可能阻塞当前线程。
  maybe_warn_about_blocking(dpp);

  // Create SSL context
  SSL_CTX* ctx = SSL_CTX_new(TLS_client_method());
  // 上下文分配失败时尚未创建连接对象。
  if (!ctx) {
    throw std::runtime_error("Failed to create SSL context");
  }

  // Create SSL connection
  SSL* ssl = SSL_new(ctx);
  // 会话分配失败须先释放已取得的上下文。
  if (!ssl) {
    SSL_CTX_free(ctx);
    throw std::runtime_error("Failed to create SSL object");
  }

  // Create socket and connect
  // 建立 TCP 连接后由本函数负责关闭描述符。
  int sock = create_connection(dpp, hostname, port);
  // 连接失败分支只释放上下文，未显式释放前面创建的会话。
  if (sock < 0) {
    SSL_CTX_free(ctx);
    throw std::runtime_error("Failed to connect to host:" + hostname);
  }

  // 将已连接的套接字绑定到会话，随后用主机名选择服务端证书。
  SSL_set_fd(ssl, sock);

  // Set SNI hostname
  SSL_set_tlsext_host_name(ssl, hostname.c_str());

  // Perform handshake
  // 握手失败时直接释放会话和上下文并关闭套接字。
  if (SSL_connect(ssl) != 1) {
    SSL_free(ssl);
    SSL_CTX_free(ctx);
    close(sock);
    throw std::runtime_error("SSL handshake failed");
  }

  std::string chain_pem;

  // Get the peer certificate (server's certificate)
  // 单独取得对端证书引用，使用完需与借用的链分开释放。
  X509* cert = SSL_get_peer_certificate(ssl);
  // 对端未提供证书时结束已建立的会话并关闭连接。
  if (!cert) {
    shutdown_ssl(dpp, ssl, ctx);
    close(sock);
    throw std::runtime_error("No certificate was presented");
  }

  // Get the chain
  // 链由会话持有，必须在关闭会话前完成序列化。
  STACK_OF(X509)* chain = SSL_get_peer_cert_chain(ssl);
  // 获取链失败时还要释放先前独立取得的证书引用。
  if (!chain) {
    X509_free(cert);
    shutdown_ssl(dpp, ssl, ctx);
    close(sock);
    throw std::runtime_error("Failed to get certificate chain");
  }

  // Create BIO for PEM output
  BIO* bio = BIO_new(BIO_s_mem());
  // 创建输出缓冲失败时依次回收证书、会话和连接。
  if (!bio) {
    X509_free(cert);
    shutdown_ssl(dpp, ssl, ctx);
    close(sock);
    throw std::runtime_error("Failed to to create BIO for PEM");
  }

  // Write the server's certificate first
  // 首张证书写入失败时连同输出缓冲一起释放，不返回残缺内容。
  if (!PEM_write_bio_X509(bio, cert)) {
    BIO_free(bio);
    X509_free(cert);
    shutdown_ssl(dpp, ssl, ctx);
    close(sock);
    throw std::runtime_error("Failed to write server certificate to BIO");
  }
  // 写入完成后释放单独的证书引用，链内元素仍由会话持有。
  X509_free(cert);

  // Write the rest of the chain
  int chain_length = sk_X509_num(chain);
  // 按对端提供的次序逐张追加，后续按末张证书比较指纹。
  for (int i = 0; i < chain_length; i++) {
    X509* chain_cert = sk_X509_value(chain, i);
    // 空元素会中止整条链的提取，释放已写入的缓冲和连接。
    if (!chain_cert) {
      BIO_free(bio);
      shutdown_ssl(dpp, ssl, ctx);
      close(sock);
      throw std::runtime_error("NULL certificate encountered in chain at position " + std::to_string(i));
    }
    // 任一证书编码失败都丢弃部分结果并关闭会话。
    if (!PEM_write_bio_X509(bio, chain_cert)) {
      BIO_free(bio);
      shutdown_ssl(dpp, ssl, ctx);
      close(sock);
      throw std::runtime_error("Failed to write chain certificate to BIO at position " + std::to_string(i));
    }
  }

  // Get the PEM data
  char* pem_data;
  // 缓冲指针由 BIO 持有，必须在释放之前按实际字节数复制。
  long pem_size = BIO_get_mem_data(bio, &pem_data);
  chain_pem = std::string(pem_data, pem_size);

  // Cleanup
  // 返回值已有独立副本，可依次释放缓冲、会话和套接字。
  BIO_free(bio);
  shutdown_ssl(dpp, ssl, ctx);
  close(sock);

  return chain_pem;
}

// 使用裸 RSA 公钥参数验签，调用点已将算法限定在以下三种。
bool
WebTokenEngine::validate_signature_using_n_e(const DoutPrefixProvider* dpp, const jwt::decoded_jwt& decoded, const std::string &algorithm, const std::string& n, const std::string& e) const
{
  try {
    // 令牌指定的摘要长度决定用哪一个验证器，公钥来自同一候选项。
    if (algorithm == "RS256") {
      auto verifier = jwt::verify()
                  .allow_algorithm(jwt::algorithm::rs256().setModulusAndExponent(n,e));
      verifier.verify(decoded);
    // 使用对应的三百八十四位摘要验证签名。
    } else if (algorithm == "RS384") {
      auto verifier = jwt::verify()
                  .allow_algorithm(jwt::algorithm::rs384().setModulusAndExponent(n,e));
      verifier.verify(decoded);
    // 使用对应的五百一十二位摘要验证签名。
    } else if (algorithm == "RS512") {
      auto verifier = jwt::verify()
                  .allow_algorithm(jwt::algorithm::rs512().setModulusAndExponent(n,e));
      verifier.verify(decoded);
    }
  // 当前公钥验证失败时让外层继续尝试其他候选项。
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 10) << std::string("Signature validation using n, e failed: ") + e.what() << dendl;
    return false;
  }
  ldpp_dout(dpp, 10) << "Verified signature using n and e"<< dendl;
  // 成功返回依赖调用方先筛选算法，此函数没有额外的未知算法拒绝分支。
  return true;
}

// 根据配置和已登记指纹决定是否检查密钥地址的 TLS 证书。
bool WebTokenEngine::verify_oidc_thumbprint(const DoutPrefixProvider* dpp, const std::string& cert_url,
    const std::vector<std::string>& thumbprints) const
{
  // 未启用地址验证时跳过连接，证书字段另有指纹判断。
  if (!cct->_conf.get_val<bool>("rgw_enable_jwks_url_verification")) {
    ldpp_dout(dpp, 5) << "Verification of JWKS endpoint is turned off." << dendl;
    return true;
  }

  // 即使启用地址验证，空指纹列表也使此步骤直接通过。
  if (thumbprints.empty()) {
    ldpp_dout(dpp, 5) << "No thumbprints registered with oidc provider,"
                         " skipping JWKS url verification" << dendl;
    return true;
  }

  // Fetch and verify cert according to https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc_verify-thumbprint.html
  std::string hostname;
  uint16_t port = 0;
  // 从密钥地址取主机和端口，缺省用四百四十三，解析失败则拒绝。
  if (!rgw::parse_url_host_port(cert_url, hostname, port, 443)) {
    ldpp_dout(dpp, 5) << "Failed to parse JWKS url: " << cert_url << dendl;
    return false;
  }
  ldpp_dout(dpp, 20) << "Validating hostname: " << hostname << " port: " << port << dendl;
  // 获取证书链发生在下方捕获范围之外，连接异常向上传播。
  const auto cert_chain = connect_to_host_get_cert_chain(dpp, hostname, port);
  std::string cert;
  try {
    // 用链尾证书进行比较，无法截取完整证书时返回失败。
    cert = extract_last_certificate(dpp, cert_chain);
    ldpp_dout(dpp, 20) << "last cert: " << cert << dendl;
  } catch(const std::exception& e) {
    ldpp_dout(dpp, 20) << "Extracting last cert of jwks uri failed with: " << e.what() << dendl;
    return false;
  }

  // 指纹均不匹配时阻止后续密钥下载。
  if (!is_cert_valid(thumbprints, cert)) {
    ldpp_dout(dpp, 20) << "Cert doesn't match that with the thumbprints registered with oidc provider: " << cert.c_str() << dendl;
    return false;
  }

  return true;
}

// 发现并读取签发者的密钥集合，直到某个候选项完成验签。
void
WebTokenEngine::validate_signature(
    const DoutPrefixProvider *dpp,
    const jwt::decoded_jwt& decoded,
    const string& algorithm,
    const string& iss,
    const vector<string>& thumbprints,
    optional_yield y) const
{
  // 在发起发现请求之前拒绝列出的对称签名算法。
  if ("HS256" == algorithm || "HS384" == algorithm || "HS512" == algorithm) {
    ldpp_dout(dpp, 0) << "JWT signed by HMAC algos are currently not supported"
                      << dendl;
    throw std::system_error(EINVAL, std::system_category());
  }

  // 从签发者而非角色 ARN 推导密钥集合地址。
  const auto cert_url = get_cert_url(iss, dpp, y);
  // 地址为空或端点指纹检查失败时不再请求密钥。
  if (cert_url.empty() || !verify_oidc_thumbprint(dpp, cert_url, thumbprints)) {
    ldpp_dout(dpp, 5)
        << "Not able to validate JWKS url with registered thumbprints" << dendl;
    throw std::system_error(EINVAL, std::system_category());
  }

  // Get certificate
  bufferlist cert_resp;
  // 使用单独的 HTTP 请求取得密钥集合正文。
  RGWHTTPTransceiver cert_req(cct, "GET", cert_url, &cert_resp);

  // 请求返回负值时终止，不能用不完整的响应验签。
  const int res = cert_req.process(dpp, y);
  if (res < 0) {
    ldpp_dout(dpp, 10) << "HTTP request res: " << res << dendl;
    throw std::system_error(EINVAL, std::system_category());
  }
  //Debug only
  ldpp_dout(dpp, 20) << "HTTP status: " << cert_req.get_http_status() << dendl;
  ldpp_dout(dpp, 20) << "JSON Response is: " << cert_resp.c_str() << dendl;

  ceph_json::value cert_json;
  // 只有解析成 JSON 后才能按字段筛选候选公钥。
  if (!ceph_json::parse(cert_resp, cert_json)) {
    ldpp_dout(dpp, 0) << "Malformed json returned while fetching cert" << dendl;
    throw std::system_error(EINVAL, std::system_category());
  }

  try {
    std::optional<std::string> token_kid;
    // 保留令牌是否提供密钥标识的信息，缺失时不强制匹配。
    if (decoded.has_key_id()) {
      token_kid = decoded.get_key_id();
    }
    // 优先选取标识匹配且用途合适的项，无匹配或未给标识时回退到全部密钥。
    auto keys = detail::select_jwks_keys(
        ceph_json::require_array(cert_json, "keys"), token_kid);
    // 候选指针借自当前 JSON 文档，验签期间文档一直存活。
    for (const auto* selected_key : keys) {
      const auto& key = *selected_key;
      if (const auto kid = ceph_json::field<std::string>(key, "kid"); kid) {
        ldpp_dout(dpp, 20) << "Checking key id: " << *kid << dendl;
      }

      // 明确标为非签名用途的密钥跳过，未标用途仍可尝试。
      if (const auto use = ceph_json::field<std::string>(key, "use");
          use && "sig" != *use) {
        continue;
      }

      // 存在证书数组就走证书分支，同一项不会再按裸公钥重试。
      if (const auto x5c =
              ceph_json::field<std::vector<std::string>>(key, "x5c");
          x5c) {
        string cert;
        bool found_valid_cert = false;
        // 启用地址验证时跳过逐张证书指纹比较，此处读取的是配置开关。
        const bool skip_thumbprint_verification =
            cct->_conf.get_val<bool>("rgw_enable_jwks_url_verification");
        // 关闭地址验证且没有登记指纹时，证书分支直接抛错。
        if (!skip_thumbprint_verification && thumbprints.empty()) {
          ldpp_dout(dpp, 0) << "x5c cert validation requires registered "
                               "thumbprints, but thumbprint list is empty"
                            << dendl;
          throw std::system_error(EINVAL, std::system_category());
        }
        // 按数组顺序补齐 PEM 标记，选出第一张符合指纹规则的证书。
        for (const auto& encoded_cert : *x5c) {
          cert = "-----BEGIN CERTIFICATE-----\n" + encoded_cert +
                 "\n-----END CERTIFICATE-----";
          ldpp_dout(dpp, 20) << "Certificate is: " << cert.c_str() << dendl;
          // 跳过比较时取首张，否则必须命中某个登记指纹。
          if (skip_thumbprint_verification || is_cert_valid(thumbprints, cert)) {
            found_valid_cert = true;
            break;
          }
        }
        // 空数组或全部不匹配时换下一个密钥项。
        if (!found_valid_cert) {
          ldpp_dout(dpp, 10) << "Cert doesn't match that with the "
                                "thumbprints registered with oidc provider: "
                             << cert.c_str() << dendl;
          continue;
        }
        try {
          //verify method takes care of expired tokens also
          // 每次只允许所选算法，验证器同时处理令牌过期检查。
          const auto verify_with = [&decoded](auto allowed_algorithm) {
            jwt::verify()
                .allow_algorithm(std::move(allowed_algorithm))
                .verify(decoded);
          };

          // 证书提供 RSA 公钥时按声明的 RS 系列算法构造验证器。
          if ("RS256" == algorithm) {
            return verify_with(jwt::algorithm::rs256 {cert});
          }
          if ("RS384" == algorithm) {
            return verify_with(jwt::algorithm::rs384 {cert});
          }
          if ("RS512" == algorithm) {
            return verify_with(jwt::algorithm::rs512 {cert});
          }
          // ES 系列使用对应的椭圆曲线签名验证器。
          if ("ES256" == algorithm) {
            return verify_with(jwt::algorithm::es256 {cert});
          }
          if ("ES384" == algorithm) {
            return verify_with(jwt::algorithm::es384 {cert});
          }
          if ("ES512" == algorithm) {
            return verify_with(jwt::algorithm::es512 {cert});
          }
          // PS 系列使用对应的 RSA-PSS 验证器。
          if ("PS256" == algorithm) {
            return verify_with(jwt::algorithm::ps256 {cert});
          }
          if ("PS384" == algorithm) {
            return verify_with(jwt::algorithm::ps384 {cert});
          }
          if ("PS512" == algorithm) {
            return verify_with(jwt::algorithm::ps512 {cert});
          }

          ldpp_dout(dpp, 5) << "Unsupported algorithm: " << algorithm << dendl;
        // 本次证书验证异常不会直接终止其他候选密钥的尝试。
        } catch (const std::exception& e) {
          ldpp_dout(dpp, 10)
              << "Signature validation using x5c failed" << e.what() << dendl;
        }
        // 未支持的算法或验证失败均转到下一项。
        continue;
      }

      // Try bare key validation
      ldpp_dout(dpp, 20) << "Trying bare key validation" << dendl;
      // 裸公钥分支跳过明确声明为非 RSA 的项。
      if (const auto kty = ceph_json::field<std::string>(key, "kty");
          kty && "RSA" != *kty) {
        ldpp_dout(dpp, 10)
            << "Only RSA bare key validation is currently supported" << dendl;
        continue;
      }

      // 只有这三种算法才会进入模数和指数验证函数。
      if ("RS256" == algorithm || "RS384" == algorithm || "RS512" == algorithm) {
        const auto n = ceph_json::field<std::string>(key, "n"); // modulus
        const auto e = ceph_json::field<std::string>(key, "e"); // exponent
        // 两个参数都存在且验签通过才提前返回，否则继续枚举。
        if (n && e &&
            validate_signature_using_n_e(dpp, decoded, algorithm, *n, *e)) {
          return;
        }
        ldpp_dout(dpp, 10)
            << "Bare key parameters (n&e) are not present for key" << dendl;
      }
    }
    ldpp_dout(dpp, 0) << "Signature can not be validated with the JWKS present."
                      << dendl;
    // 所有候选均未通过时抛错，避免将遍历结束当作验证成功。
    throw std::system_error(EINVAL, std::system_category());
  // 密钥文档字段解码异常统一转换为参数错误。
  } catch (const JSONDecoder::err&) {
    ldpp_dout(dpp, 0) << "keys not present in JSON" << dendl;
    throw std::system_error(EINVAL, std::system_category());
  }
}

// 把验证通过的令牌和角色信息组合为可应用到请求的身份。
WebTokenEngine::result_t
WebTokenEngine::authenticate( const DoutPrefixProvider* dpp,
                              const std::string& token,
                              const req_state* const s,
			      optional_yield y) const
{
  // 空令牌直接返回引擎拒绝结果，不进行解码或角色读取。
  if (! is_applicable(token)) {
    return result_t::deny();
  }

  try {
    // 取得经验证的声明、独立的主体标签及实际提供方范围。
    auto [t, princ_tags, is_global_oidc] = get_from_jwt(dpp, token, s, y);
    // 只有声明可用时才继续查找角色，空结果在下方统一拒绝。
    if (t) {
      string role_session = s->info.args.get("RoleSessionName");
      // 会话名称参与角色会话身份构造，此时缺失即拒绝。
      if (role_session.empty()) {
        ldout(s->cct, 0) << "Role Session Name is empty " << dendl;
        return result_t::deny(-EACCES);
      }
      string role_arn = s->info.args.get("RoleArn");
      // 分别提取查找范围和角色末段名称，完整路径随后由服务层核对。
      string role_tenant = get_role_tenant(role_arn);
      string role_name = get_role_name(role_arn);

      rgw_account_id role_account;
      // 有效账户编号移入账户参数，清空租户以选择账户角色查找路径。
      if (rgw::account::validate_id(role_tenant)) {
        role_account = std::move(role_tenant);
        role_tenant.clear();
      }

      // 按选定范围构造角色句柄，再通过存储层读取实际角色。
      std::unique_ptr<rgw::sal::RGWRole> role = driver->get_role(role_name, role_tenant, role_account);
      int ret = role->load_by_name(dpp, y);
      // 加载失败统一拒绝身份申请，不在认证阶段区分角色是否存在。
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "Role not found: name:" << role_name << " tenant: " << role_tenant << dendl;
        return result_t::deny(-EACCES);
      }

      std::optional<RGWAccountInfo> account;
      // 账户角色还需加载所属账户供身份应用器使用。
      if (!role_account.empty()) {
        account.emplace();
        rgw::sal::Attrs attrs; // ignored
        RGWObjVersionTracker objv; // ignored
        // 这里只保留账户信息，属性与版本不参与身份构造。
        ret = driver->load_account_by_id(dpp, y, role_account,
                                         *account, attrs, objv);
        // 账户读取失败时不退回传统租户身份。
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "Role account " << role_account << " not found" << dendl;
          return result_t::deny(-EACCES);
        }
      }

      // 从角色元数据取得资源标签，与令牌携带的主体标签分开传递。
      boost::optional<multimap<string,string>> role_tags = role->get_tags();
      // 工厂接收角色 ID、会话、声明和账户信息，准备填充请求环境。
      auto apl = apl_factory->create_apl_web_identity(
          cct, s, role->get_id(), role_session, role_tenant,
          *t, role_tags, princ_tags, std::move(account), is_global_oidc);
      // 将身份应用器移交认证策略，目标角色的信任检查仍在后面。
      return result_t::grant(std::move(apl));
    }
    // 令牌验证未交出声明时不构造身份。
    return result_t::deny(-EACCES);
  }
  // 此处将标准异常映射为访问拒绝。
  catch (const std::exception& e) {
    return result_t::deny(-EACCES);
  }
}

} // namespace rgw::auth::sts

// 操作完成时把执行结果交给通用 HTTP 响应流程。
void RGWREST_STS::send_response()
{
  // 失败时用操作返回值更新请求错误，成功时沿用当前状态。
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  // 先输出状态，再由通用收尾逻辑结束响应头并刷出格式化缓冲区。
  dump_errno(s);
  end_header(s);
}

// 对当前租户范围检查申请用户会话令牌的权限。
int RGWSTSGetSessionToken::verify_permission(optional_yield y)
{
  rgw::Partition partition = rgw::Partition::aws;
  rgw::Service service = rgw::Service::s3;
  // 此处资源使用 S3 服务和空资源名，动作仍为 STS 的取令牌权限。
  if (!verify_user_permission(this,
                              s,
                              rgw::ARN(partition, service, "", s->user->get_tenant(), ""),
                              rgw::IAM::stsGetSessionToken)) {
    ldpp_dout(this, 0) << "User does not have permission to perform GetSessionToken" << dendl;
    // 用户策略未允许时向请求处理层返回访问拒绝。
    return -EACCES;
  }

  return 0;
}

// 读取用户会话输入并检查显式给出的有效秒数。
int RGWSTSGetSessionToken::get_params()
{
  // 设备序列号和验证码随请求对象传递，此处只校验时长。
  duration = s->info.args.get("DurationSeconds");
  serialNumber = s->info.args.get("SerialNumber");
  tokenCode = s->info.args.get("TokenCode");

  // 省略时长时由服务请求构造函数选取默认值。
  if (! duration.empty()) {
    string err;
    // 按十进制严格转换，转换错误在构造服务请求前返回。
    uint64_t duration_in_secs = strict_strtoll(duration.c_str(), 10, &err);
    if (!err.empty()) {
      ldpp_dout(this, 0) << "Invalid value of input duration: " << duration << dendl;
      return -EINVAL;
    }

    // 下限取自请求类型，上限使用网关配置，两端都允许相等。
    if (duration_in_secs < STS::GetSessionTokenRequest::getMinDuration() ||
            duration_in_secs > s->cct->_conf->rgw_sts_max_session_duration) {
      ldpp_dout(this, 0) << "Invalid duration in secs: " << duration_in_secs << dendl;
      return -EINVAL;
    }
  }

  return 0;
}

// 为当前认证用户签发临时凭证，不加载目标角色。
void RGWSTSGetSessionToken::execute(optional_yield y)
{
  // 保留参数错误供完成阶段回包，失败时不调用签发服务。
  if (op_ret = get_params(); op_ret < 0) {
    return;
  }

  // 这个操作使用局部服务对象，绑定当前用户和认证身份。
  STS::STSService sts(s->cct, driver, s->user->get_id(), s->auth.identity.get());

  // 通过请求对象把时长及设备字段传给服务层。
  STS::GetSessionTokenRequest req(duration, serialNumber, tokenCode);
  // 服务按当前身份生成凭证，未配置签发密钥等错误会随状态返回。
  const auto& [ret, creds] = sts.getSessionToken(this, req);
  op_ret = std::move(ret);
  //Dump the output
  // 仅在签发成功时打开凭证结果节点。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("GetSessionTokenResponse", RGW_REST_STS_XMLNS);
    s->formatter->open_object_section("GetSessionTokenResult");
    s->formatter->open_object_section("Credentials");
    // 由凭证对象输出临时访问密钥、会话令牌和到期时间。
    creds.dump(s->formatter);
    s->formatter->close_section();
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 合并客户端表单与 Web 身份应用器写入的参数。
int RGWSTSAssumeRoleWithWebIdentity::get_params()
{
  // 时长、可选提供方标识和会话策略来自请求表单。
  duration = s->info.args.get("DurationSeconds");
  providerId = s->info.args.get("ProviderId");
  policy = s->info.args.get("Policy");
  roleArn = s->info.args.get("RoleArn");
  roleSessionName = s->info.args.get("RoleSessionName");
  // 小写提供方字段、主体和受众由认证阶段补入，受众可来自客户端标识。
  iss = s->info.args.get("provider_id");
  sub = s->info.args.get("sub");
  aud = s->info.args.get("aud");

  // 签发前要求角色、会话名、主体和受众都非空。
  if (roleArn.empty() || roleSessionName.empty() || sub.empty() || aud.empty()) {
    ldpp_dout(this, 0) << "ERROR: one of role arn or role session name or sub or aud is empty" << dendl;
    return -EINVAL;
  }

  // 只有提交会话策略时才额外解析该文档。
  if (! policy.empty()) {
    try {
      // 按配置检查会话策略，这份文档与角色自身的信任策略用途不同。
      const rgw::IAM::Policy p(
	s->cct, nullptr, policy,
	s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals"));
    }
    // 将客户端提交的策略解析错误和具体原因交回响应层。
    catch (rgw::IAM::PolicyParseException& e) {
      ldpp_dout(this, 5) << "failed to parse policy: " << e.what() << "policy" << policy << dendl;
      s->err.message = e.what();
      return -ERR_MALFORMED_DOC;
    }
  }

  return 0;
}

// 对已认证的 Web 身份检查目标角色的信任条件及会话标签权限。
int RGWSTSAssumeRoleWithWebIdentity::verify_permission(optional_yield y)
{
  //blocking role chaining as it is not officially supported in RGW
  //this logic applies only to AssumeRole* calls.
  //this needs to be revisited in case any other STS op uses this method
  //to verify its permission.
  //disallow temporary credentials from invoking assumerole* calls
  // 拒绝已有角色身份再次扮演角色，并保留具体错误说明。
  if (s->auth.identity && s->auth.identity->get_identity_type() == TYPE_ROLE) {
    s->err.message = "Role chaining is not supported";
    return -EPERM;
  }
  // A capped Keystone identity (e.g. a project reader) must not assume a
  // role. AssumeRole does not scope access, it replaces the identity with a
  // role identity (TYPE_ROLE) that has its own permissions and no perm_mask,
  // so it would remove the cap entirely. Refuse up front; the role's trust
  // policy, evaluated below, can never re-grant what the cap forbids.
  // 受权限掩码限制的 Keystone 身份不能通过角色切换解除限制。
  if (s->auth.identity && is_capped_keystone_identity(s->perm_mask, *s->auth.identity)) {
    ldpp_dout(this, 4) << "read-only Keystone identity may not assume a role"
                       << dendl;
    return -EPERM;
  }
  // 服务对象借用本次认证身份，保存到操作成员供执行阶段复用。
  STS::STSService _sts(s->cct, driver, s->user->get_id(), s->auth.identity.get());
  sts = std::move(_sts);

  string rArn = s->info.args.get("RoleArn");
  // 按 ARN 加载角色并核对完整路径，服务对象持有成功读到的角色。
  const auto& [ret, role] = sts.getRoleInfo(s, rArn, y);
  // 读取或路径检查失败时直接上交服务错误。
  if (ret < 0) {
    ldpp_dout(this, 0) << "failed to get role info using role arn: " << rArn << dendl;
    return ret;
  }
  // 再取结构化 ARN 作为后续两次资源权限检查的目标。
  auto arn = rgw::ARN::parse(rArn);
  // 无法得到资源标识时返回参数错误。
  if (!arn) {
    ldpp_dout(this, 0) << "failed to parse role arn: " << rArn << dendl;
    return -EINVAL;
  }
  // 使用角色保存的信任策略，不能由请求中的会话策略替代。
  string policy = role->get_assume_role_policy();

  // tenanted roles will have an empty account id, resulting in an empty
  // rgw_owner. this means that account users will always use cross-account
  // rules for policy evaluation
  // 用角色账户确定资源所有者，供跨账户授权规则判断。
  const rgw_owner owner = role->get_account_id();

  //Parse the policy
  //TODO - This step should be part of Role Creation
  try {
    // resource policy is not restricted to the current tenant
    const std::string* policy_tenant = nullptr;

    // 信任文档按资源策略解析，不施加当前租户限制。
    const rgw::IAM::Policy p(s->cct, policy_tenant, policy, false);
    // 身份应用器加入的主体标签或角色标签都可能触发额外授权。
    if (!s->principal_tags.empty()) {
      // require sts:TagSession permission
      constexpr uint64_t op = rgw::IAM::stsTagSession;
      // 同时传入条件环境、信任文档、身份策略和会话策略检查标签权限。
      if (!verify_resource_permission(this, s->env, *s->auth.identity,
                                      op, *arn, boost::none, owner, p,
                                      s->iam_identity_policies,
                                      s->session_policies)) {
        ldpp_dout(this, 0) << "evaluating policy for stsTagSession returned deny/pass" << dendl;
        // 标签权限不足时不再继续检查扮演动作。
        return -EPERM;
      }
    }
    // 无论是否携带标签，都必须检查 Web 身份专用的扮演动作。
    constexpr uint64_t op = rgw::IAM::stsAssumeRoleWithWebIdentity;
    // 在同一角色和请求环境上评估，未获允许则返回权限错误。
    if (!verify_resource_permission(this, s->env, *s->auth.identity,
                                    op, *arn, boost::none, owner, p,
                                    s->iam_identity_policies,
                                    s->session_policies)) {
      ldpp_dout(this, 0) << "evaluating policy for op: " << op << " returned deny/pass" << dendl;
      return -EPERM;
    }
  // 存储中的信任文档无法解析时拒绝授权。
  } catch (rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 0) << "failed to parse policy: " << e.what() << dendl;
    return -EPERM;
  }

  return 0;
}

// 用鉴权时保留的服务对象为 Web 身份签发角色会话。
void RGWSTSAssumeRoleWithWebIdentity::execute(optional_yield y)
{
  // 参数不完整或会话策略有误时只保留失败状态供回包。
  if (op_ret = get_params(); op_ret < 0) {
    return;
  }

  // 将认证补入的声明和主体标签一并传给服务请求。
  STS::AssumeRoleWithWebIdentityRequest req(s->cct, duration, providerId, policy, roleArn,
                        roleSessionName, iss, sub, aud, s->principal_tags);
  // 服务使用已保存的角色限制会话秒数，再生成角色身份和凭证。
  STS::AssumeRoleWithWebIdentityResponse response = sts.assumeRoleWithWebIdentity(this, req);
  // Web 响应把状态放在内层角色结果中，提取后供统一收尾使用。
  op_ret = std::move(response.assumeRoleResp.retCode);

  //Dump the output
  // 成功时同时返回来源身份信息和新签发的角色会话。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("AssumeRoleWithWebIdentityResponse", RGW_REST_STS_XMLNS);
    s->formatter->open_object_section("AssumeRoleWithWebIdentityResult");
    encode_json("SubjectFromWebIdentityToken", response.sub , s->formatter);
    encode_json("Audience", response.aud , s->formatter);
    s->formatter->open_object_section("AssumedRoleUser");
    // 输出扮演后的身份，区分令牌主体与角色会话用户。
    response.assumeRoleResp.user.dump(s->formatter);
    s->formatter->close_section();
    s->formatter->open_object_section("Credentials");
    // 凭证由内层结果提供，外层还携带提供方和受众。
    response.assumeRoleResp.creds.dump(s->formatter);
    s->formatter->close_section();
    encode_json("Provider", response.providerId , s->formatter);
    encode_json("PackedPolicySize", response.assumeRoleResp.packedPolicySize , s->formatter);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 为普通角色会话读取角色、外部标识、策略及设备参数。
int RGWSTSAssumeRole::get_params()
{
  // 时长先保留为字符串，角色上限由签发服务读取。
  duration = s->info.args.get("DurationSeconds");
  externalId = s->info.args.get("ExternalId");
  policy = s->info.args.get("Policy");
  roleArn = s->info.args.get("RoleArn");
  roleSessionName = s->info.args.get("RoleSessionName");
  serialNumber = s->info.args.get("SerialNumber");
  tokenCode = s->info.args.get("TokenCode");

  // 缺少角色 ARN 或会话名就不能构造目标会话。
  if (roleArn.empty() || roleSessionName.empty()) {
    ldpp_dout(this, 0) << "ERROR: one of role arn or role session name is empty" << dendl;
    return -EINVAL;
  }

  // 未提供附加会话策略时无需解析空文档。
  if (! policy.empty()) {
    try {
      // 试解析本次会话的权限文档，按配置决定对非法主体的处理。
      const rgw::IAM::Policy p(
	s->cct, nullptr, policy,
	s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals"));
    }
    // 客户端策略错误保留解析说明并按文档错误返回。
    catch (rgw::IAM::PolicyParseException& e) {
      ldpp_dout(this, 0) << "failed to parse policy: " << e.what() << "policy" << policy << dendl;
      s->err.message = e.what();
      return -ERR_MALFORMED_DOC;
    }
  }

  return 0;
}

// 检查普通认证身份是否允许切换到指定角色。
int RGWSTSAssumeRole::verify_permission(optional_yield y)
{
  //blocking role chaining as it is not officially supported in RGW
  //this logic applies only to AssumeRole* calls.
  //this needs to be revisited in case any other STS op uses this method
  //to verify its permission.
  //disallow temporary credentials from invoking assumerole* calls
  // 已有角色身份在读取目标信任策略前即被拒绝。
  if (s->auth.identity && s->auth.identity->get_identity_type() == TYPE_ROLE) {
    s->err.message = "Role chaining is not supported";
    return -EPERM;
  }
  // A capped Keystone identity (e.g. a project reader) must not assume a
  // role. AssumeRole does not scope access, it replaces the identity with a
  // role identity (TYPE_ROLE) that has its own permissions and no perm_mask,
  // so it would remove the cap entirely. Refuse up front; the role's trust
  // policy, evaluated below, can never re-grant what the cap forbids.
  // 受限 Keystone 身份不能通过切换角色扩展权限。
  if (s->auth.identity && is_capped_keystone_identity(s->perm_mask, *s->auth.identity)) {
    ldpp_dout(this, 4) << "read-only Keystone identity may not assume a role"
                       << dendl;
    return -EPERM;
  }
  // 用当前用户和身份建立请求专用服务，后续执行继续使用该成员。
  STS::STSService _sts(s->cct, driver, s->user->get_id(), s->auth.identity.get());
  sts = std::move(_sts);

  string rArn = s->info.args.get("RoleArn");
  // 查找角色并校验 ARN 路径，失败时保留具体返回码。
  const auto& [ret, role] = sts.getRoleInfo(s, rArn, y);
  if (ret < 0) {
    ldpp_dout(this, 0) << "failed to get role info using role arn: " << rArn << dendl;
    return ret;
  }
  // 把目标 ARN 转成策略求值所需的资源对象。
  auto arn = rgw::ARN::parse(rArn);
  // 解析失败按参数错误结束，不能用空资源继续鉴权。
  if (!arn) {
    ldpp_dout(this, 0) << "failed to parse role arn: " << rArn << dendl;
    return -EINVAL;
  }
  // 从目标角色读取决定谁可扮演它的策略。
  string policy = role->get_assume_role_policy();

  // tenanted roles will have an empty account id, resulting in an empty
  // rgw_owner. this means that account users will always use cross-account
  // rules for policy evaluation
  // 使用目标账户而非调用账户作为资源所有者。
  const rgw_owner owner = role->get_account_id();

  //Parse the policy
  //TODO - This step should be part of Role Creation
  try {
    // resource policy is not restricted to the current tenant
    const std::string* policy_tenant = nullptr;

    // 按资源策略解释信任文档，允许策略涉及其他租户。
    const rgw::IAM::Policy p(s->cct, policy_tenant, policy, false);
    // 请求已有主体标签时，必须额外获得会话打标签权限。
    if (!s->principal_tags.empty()) {
      // require sts:TagSession permission
      constexpr uint64_t op = rgw::IAM::stsTagSession;
      // 将当前条件、身份及会话策略与角色信任文档一起评估。
      if (!verify_resource_permission(this, s->env, *s->auth.identity,
                                      op, *arn, boost::none, owner, p,
                                      s->iam_identity_policies,
                                      s->session_policies)) {
        ldpp_dout(this, 0) << "evaluating policy for stsTagSession returned deny/pass" << dendl;
        // 未获标签权限时提前拒绝，不签发去掉标签的会话。
        return -EPERM;
      }
    }
    // 普通角色切换检查 AssumeRole 动作，与 Web 身份动作分开授权。
    constexpr uint64_t op = rgw::IAM::stsAssumeRole;
    // 标签检查通过也不能代替目标角色对扮演动作的授权。
    if (!verify_resource_permission(this, s->env, *s->auth.identity,
                                    op, *arn, boost::none, owner, p,
                                    s->iam_identity_policies,
                                    s->session_policies)) {
      ldpp_dout(this, 0) << "evaluating policy for op: " << op << " returned deny/pass" << dendl;
      return -EPERM;
    }
  // 角色信任策略解析失败按权限错误处理。
  } catch (rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 0) << "failed to parse policy: " << e.what() << dendl;
    return -EPERM;
  }

  return 0;
}

// 为通过普通角色授权的调用者生成临时会话。
void RGWSTSAssumeRole::execute(optional_yield y)
{
  // 执行阶段的参数错误由操作完成回调回传。
  if (op_ret = get_params(); op_ret < 0) {
    return;
  }

  // 将外部标识、设备参数和会话策略组装为普通角色请求。
  STS::AssumeRoleRequest req(s->cct, duration, externalId, policy, roleArn,
                        roleSessionName, serialNumber, tokenCode);
  // 普通签发路径会再次加载角色，按读到的时长上限校验请求。
  STS::AssumeRoleResponse response = sts.assumeRole(s, req, y);
  // 保留服务返回码，即使签发失败也会进入统一完成阶段。
  op_ret = std::move(response.retCode);
  //Dump the output
  // 仅成功时返回凭证、角色会话用户及策略大小字段。
  if (op_ret == 0) {
    s->formatter->open_object_section_in_ns("AssumeRoleResponse", RGW_REST_STS_XMLNS);
    s->formatter->open_object_section("AssumeRoleResult");
    s->formatter->open_object_section("Credentials");
    // 输出本次新生成的临时凭证。
    response.creds.dump(s->formatter);
    s->formatter->close_section();
    s->formatter->open_object_section("AssumedRoleUser");
    // 角色会话用户标识与发起请求的原用户身份分开。
    response.user.dump(s->formatter);
    s->formatter->close_section();
    encode_json("PackedPolicySize", response.packedPolicySize , s->formatter);
    s->formatter->close_section();
    s->formatter->close_section();
  }
}

// 查询自身身份无需额外的操作授权，前面的请求认证仍然执行。
int RGWSTSGetCallerIdentity::verify_permission(optional_yield y)
{
  // https://docs.aws.amazon.com/STS/latest/APIReference/API_GetCallerIdentity.html
  // Permissions are not required because the same information is returned when access is denied.

  return 0;
}

// 从已认证请求状态分别取得账户、用户标识和调用者 ARN。
void RGWSTSGetCallerIdentity::execute(optional_yield y)
{
  std::string account;
  std::string userid;
  std::string arn;

  // 优先返回身份关联的账户编号。
  if (const auto& acc = s->auth.identity->get_account(); acc) {
    account = acc->id;
  }

  // 无账户编号时以当前用户的租户名填充账户字段。
  if(account.empty()) {
    account = s->user->get_tenant();
  }
  // 用户标识取自策略环境，缺失时保留空字符串。
  if (auto it = s->env.find("aws:userid"); it != s->env.end()) {
    userid = it->second;
  }

  // 由具体身份实现决定是否有可表示调用者的 ARN。
  auto a = s->auth.identity->get_caller_identity();
  // 仅转换有效结果，缺失时仍输出空的 ARN 字段。
  if(a) {
    arn = a->to_string();
  }

  // 三个字段都由现有请求上下文生成，无需签发新凭证。
  s->formatter->open_object_section_in_ns("GetCallerIdentityResponse", RGW_REST_STS_XMLNS);
  s->formatter->open_object_section("GetCallerIdentityResult");
  encode_json("Arn",  arn, s->formatter);
  encode_json("UserId", userid, s->formatter);
  encode_json("Account", account, s->formatter);
  s->formatter->close_section();
  s->formatter->close_section();
}

// 将 Web 身份认证策略应用于本次请求。
int RGW_Auth_STS::authorize(const DoutPrefixProvider *dpp,
                            rgw::sal::Driver* driver,
                            const rgw::auth::StrategyRegistry& auth_registry,
                            req_state *s, optional_yield y)
{
  // 认证通过后由策略加载用户、填充条件环境并接管身份应用器。
  return rgw::auth::Strategy::apply(dpp, auth_registry.get_sts(), s, y);
}

// 动作工厂按请求创建独立操作，生命周期由请求框架管理。
using op_generator = RGWOp*(*)();
// 无桶 POST 的协议识别和实际操作分派共用同一张动作表。
static const std::unordered_map<std::string_view, op_generator> op_generators = {
  {"AssumeRole", []() -> RGWOp* {return new RGWSTSAssumeRole;}},
  {"GetSessionToken", []() -> RGWOp* {return new RGWSTSGetSessionToken;}},
  {"AssumeRoleWithWebIdentity", []() -> RGWOp* {return new RGWSTSAssumeRoleWithWebIdentity;}},
  {"GetCallerIdentity", []() -> RGWOp* {return new RGWSTSGetCallerIdentity;}}
};

// 供 S3 管理器判断当前表单是否应交给 STS。
bool RGWHandler_REST_STS::action_exists(const req_state* s)
{
  // 只查询已解析的动作参数，缺失时不接管请求。
  if (s->info.args.exists("Action")) {
    const std::string action_name = s->info.args.get("Action");
    // 精确匹配已注册动作，这一步尚未创建操作或认证用户。
    return op_generators.contains(action_name);
  }
  return false;
}

// 请求框架选择 POST 方法后，按动作名创建对应操作。
RGWOp *RGWHandler_REST_STS::op_post()
{
  // 直接使用处理器时仍需检查动作是否存在。
  if (s->info.args.exists("Action")) {
    const std::string action_name = s->info.args.get("Action");
    const auto action_it = op_generators.find(action_name);
    // 只在命中工厂时分配对象，后续由框架执行认证和权限检查。
    if (action_it != op_generators.end()) {
      return action_it->second();
    }
    ldpp_dout(s, 10) << "unknown action '" << action_name << "' for STS handler" << dendl;
  } else {
    ldpp_dout(s, 10) << "missing action argument in STS handler" << dendl;
  }
  // 动作未知或缺失时交由请求框架处理无可用操作的情况。
  return nullptr;
}

// 在通用处理器初始化前设置本次请求的协议类型。
int RGWHandler_REST_STS::init(rgw::sal::Driver* driver,
                              req_state *s,
                              rgw::io::BasicClient *cio)
{
  // 后续协议处理通过请求状态识别 STS 方言和标记。
  s->dialect = "sts";
  s->prot_flags = RGW_REST_STS;

  // 由基类绑定存储驱动、请求状态和客户端连接。
  return RGWHandler_REST::init(driver, s, cio);
}

// 按动作选择请求认证方式，角色授权留给各操作检查。
int RGWHandler_REST_STS::authorize(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 只有 Web 身份扮演请求使用专门的令牌认证策略。
  if (s->info.args.exists("Action") && s->info.args.get("Action") == "AssumeRoleWithWebIdentity") {
    return RGW_Auth_STS::authorize(dpp, driver, auth_registry, s, y);
  }
  // 其余三个动作复用 S3 请求认证，包括查询自身身份。
  return RGW_Auth_S3::authorize(dpp, driver, auth_registry, s, y);
}

// 独立管理器可直接创建 STS 处理器，S3 无桶分派也能直接构造同类对象。
RGWHandler_REST*
RGWRESTMgr_STS::get_handler(rgw::sal::Driver* driver,
			    req_state* const s,
			    const rgw::auth::StrategyRegistry& auth_registry,
			    const std::string& frontend_prefix)
{
  // 处理器借用注册表，具体操作等到解析 POST 动作时才创建。
  return new RGWHandler_REST_STS(auth_registry);
}
