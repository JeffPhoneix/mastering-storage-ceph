// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <errno.h>
#include <fnmatch.h>

#include <algorithm>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string.hpp>
#include <fstream>

#include "common/errno.h"
#include "common/ceph_json.h"
#include "include/timegm.h"
#include "include/types.h"
#include "include/str_list.h"

#include "rgw_common.h"
#include "rgw_keystone.h"
#include "common/armor.h"
#include "common/Cond.h"
#include "rgw_perf_counters.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw
#define PKI_ANS1_PREFIX "MII"

using namespace std;

// 仅根据编码前缀选择缓存键格式，此处不验证令牌真伪。
bool rgw_is_pki_token(const string& token)
{
  // 比较时排除字符串常量末尾的空字符。
  return token.compare(0, sizeof(PKI_ANS1_PREFIX) - 1, PKI_ANS1_PREFIX) == 0;
}

// 将调用者提供的令牌转换为查找、写入和失效时共用的键。
void rgw_get_token_id(const string& token, string& token_id)
{
  // 普通令牌直接作为键，保留原始大小写和长度。
  if (!rgw_is_pki_token(token)) {
    token_id = token;
    return;
  }

  // PKI 令牌较长，缓存索引只需要固定长度的摘要。
  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];

  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  // 此处允许在 FIPS 模式下用摘要建立索引。
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  // 按实际字节数计算，避免把令牌当作以零结尾的文本截断。
  hash.Update((const unsigned char *)token.c_str(), token.size());
  hash.Final(m);

  // 输出参数可能存着上一次的键，追加十六进制字符前先清空。
  token_id.clear();
  // 每个摘要字节对应两个十六进制字符。
  token_id.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 1);
  buf_to_hex(m, std::back_inserter(token_id));
}


namespace rgw {
namespace keystone {

// 为后续直接拼接版本路径提供以斜杠结尾的服务地址。
std::string CephCtxConfig::get_endpoint_url() const noexcept
{
  // 首次调用保存配置快照，此后不会随配置重新读取地址。
  static const std::string url = g_ceph_context->_conf->rgw_keystone_url;

  // 保留空地址供请求层判错，已有尾斜杠时也无需补齐。
  if (url.empty() || boost::algorithm::ends_with(url, "/")) {
    return url;
  } else {
    // 仅在缺少分隔符时构造并复用补齐后的地址。
    static const std::string url_normalised = url + '/';
    return url_normalised;
  }
}

/* secrets */
// 两种密码来源都未配置时返回空串。
const std::string CephCtxConfig::empty{""};

// 按块读取密码文件并去掉首尾空白。
static inline std::string read_secret(const std::string& file_path)
{
  using namespace std;

  // 每轮最多读取 1024 字节，文件总长度不受单块大小限制。
  constexpr int16_t size{1024};
  char buf[size];
  string s;

  s.reserve(size);
  // 以二进制模式打开，打开失败时保留空结果。
  ifstream ifs(file_path, ios::in | ios::binary);
  if (ifs) {
    // 持续拼接各块，短读后仍会再尝试读取。
    while (true) {
      auto sbuf = ifs.rdbuf();
      auto len =  sbuf->sgetn(buf, size);
      // 本轮没有取到字节才结束，未单独区分读错和文件结束。
      if (!len)
	break;
      // 按实际长度追加，缓冲区无需额外的结束符。
      s.append(buf, len);
    }
    // 去掉首尾空白后可能为空，下方访问末字符依赖仍有内容。
    boost::algorithm::trim(s);
    if (s.back() == '\n')
      s.pop_back();
  }
  return s;
}

// 管理员密码优先从指定文件取得。
std::string CephCtxConfig::get_admin_password() const noexcept  {
  auto& apv = g_ceph_context->_conf->rgw_keystone_admin_password_path;
  // 只要配置了路径就直接返回读取结果，打开失败也不回退到明文配置。
  if (!apv.empty()) {
    return read_secret(apv);
  } else {
    // 未指定路径时才检查内联密码。
    auto& apv = g_ceph_context->_conf->rgw_keystone_admin_password;
    if (!apv.empty()) {
      return apv;
    }
  }
  // 未配置密码也由上层决定是否继续申请令牌。
  return empty;
}

// 为访问 Keystone 的请求取得管理员令牌并标明是否命中缓存。
int Service::get_admin_token(const DoutPrefixProvider *dpp,
                             TokenCache& token_cache,
                             const Config& config,
                             optional_yield y,
                             std::string& token,
                             bool& token_cached)
{
  TokenEnvelope t;

  /* Try cache first before calling Keystone for a new admin token. */
  // 查找同时检查过期时间，命中时直接返回原始令牌。
  if (token_cache.find_admin(t)) {
    ldpp_dout(dpp, 20) << "found cached admin token" << dendl;
    token = t.token.id;
    // 只有命中才写入真值，调用方需预先把标志置为假。
    token_cached = true;
    return 0;
  }

  /* Call Keystone now. */
  // 缓存查找已释放互斥锁，远端请求等待期间允许其他请求查表。
  const auto ret = issue_admin_token_request(dpp, config, y, t);
  // 仅将成功解析的响应放入缓存，失败时原样上报错误。
  if (! ret) {
    token_cache.add_admin(t);
    // 发往服务端的是令牌正文，缓存键可能只是其摘要。
    token = t.token.id;
  }

  return ret;
}

// 向 Keystone v3 提交管理员身份和项目范围并解码签发结果。
int Service::issue_admin_token_request(const DoutPrefixProvider *dpp,
                                       const Config& config,
                                       optional_yield y,
                                       TokenEnvelope& t)
{
  std::string token_url = config.get_endpoint_url();
  // 空地址无法构成请求，在执行网络操作前返回参数错误。
  if (token_url.empty()) {
    return -EINVAL;
  }

  bufferlist token_bl;
  // 响应正文写入本地缓冲区，签发的令牌另从响应头取出。
  RGWGetKeystoneAdminToken token_req(dpp->get_cct(), "POST", "", &token_bl);
  token_req.append_header("Content-Type", "application/json");
  JSONFormatter jf;

  // 用同一份配置生成密码认证和项目限定信息。
  AdminTokenRequest req_serializer(config);
  req_serializer.dump(&jf);

  std::stringstream ss;
  // 将格式化器中的 JSON 写入请求体，并按序列化后的字节数声明长度。
  jf.flush(ss);
  token_req.set_post_data(ss.str());
  token_req.set_send_length(ss.str().length());
  // 在已规范化的基址后拼接 v3 签发接口。
  token_url.append("v3/auth/tokens");

  token_req.set_url(token_url);

  // 传递可选协程上下文，等请求返回后再读取状态和响应体。
  int ret = token_req.process(dpp, y);

  /* Detect rejection earlier than during the token parsing step. */
  // 优先把 HTTP 401 映射为访问被拒，避免按成功令牌解析错误正文。
  if (token_req.get_http_status() ==
          RGWGetKeystoneAdminToken::HTTP_STATUS_UNAUTHORIZED) {
    return -EACCES;
  }

  // throw any other http or connection errors
  // 其余负返回值保留传输层给出的原因。
  if (ret < 0) {
    return ret;
  }

  // 组合响应头中的令牌值与正文中的身份及过期时间。
  ret = t.parse(dpp, token_req.get_subject_token(), token_bl);
  // 响应结构不符合预期时不让调用方缓存这次结果。
  if (ret != 0) {
    return -EINVAL;
  }

  return 0;
}

// 为后续 Barbican 密钥请求向 Keystone 获取专用凭据。
int Service::get_keystone_barbican_token(const DoutPrefixProvider *dpp,
                                         optional_yield y,
                                         std::string& token)
{
  using keystone_config_t = rgw::keystone::CephCtxConfig;
  using keystone_cache_t = rgw::keystone::TokenCache;

  CephContext* cct = dpp->get_cct();
  // 与管理员令牌共用配置类型对应的缓存实例。
  auto& config = keystone_config_t::get_instance();
  auto& token_cache = keystone_cache_t::get_instance<keystone_config_t>();

  std::string token_url = config.get_endpoint_url();
  // 此路径先检查地址，即使有缓存也不能跳过空地址错误。
  if (token_url.empty()) {
    return -EINVAL;
  }

  rgw::keystone::TokenEnvelope t;

  /* Try cache first. */
  // 只按 Barbican 专用键查找，命中后省去签发请求。
  if (token_cache.find_barbican(t)) {
    ldpp_dout(dpp, 20) << "found cached barbican token" << dendl;
    token = t.token.id;
    return 0;
  }

  bufferlist token_bl;
  // 缓冲区接收身份正文，收发器另行保留令牌响应头。
  RGWKeystoneHTTPTransceiver token_req(cct, "POST", "", &token_bl);
  token_req.append_header("Content-Type", "application/json");
  JSONFormatter jf;

  // 使用 Barbican 专用的用户、密码和项目生成请求。
  BarbicanTokenRequest req_serializer(cct);
  req_serializer.dump(&jf);

  std::stringstream ss;
  // 先导出完整 JSON 再设置发送字节数。
  jf.flush(ss);
  token_req.set_post_data(ss.str());
  token_req.set_send_length(ss.str().length());
  // 签发地址仍属 Keystone，实际取密钥由调用方完成。
  token_url.append("v3/auth/tokens");

  token_req.set_url(token_url);

  ldpp_dout(dpp, 20) << "Requesting secret from barbican url=" << token_url << dendl;
  // 沿用调用方的等待上下文提交请求。
  int ret = token_req.process(dpp, y);
  // 该分支先传播负返回值，再检查剩余响应的 HTTP 状态。
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "Barbican process error:" << token_bl.c_str() << dendl;
    return ret;
  }

  /* Detect rejection earlier than during the token parsing step. */
  // 未在前面返回的未授权响应统一记为访问被拒。
  if (token_req.get_http_status() ==
      RGWKeystoneHTTPTransceiver::HTTP_STATUS_UNAUTHORIZED) {
    return -EACCES;
  }

  // 从头部和正文还原凭据，解析失败不更新专用缓存键。
  ret = t.parse(dpp, token_req.get_subject_token(), token_bl);
  if (ret != 0) {
    return -EINVAL;
  }

  // 先登记可复用的身份快照，再交出供 Barbican 使用的原始令牌。
  token_cache.add_barbican(t);
  token = t.token.id;
  return 0;
}


// 判断服务令牌是否具有与指定模式匹配的角色。
bool TokenEnvelope::has_role(const std::string& r) const
{
  list<Role>::const_iterator iter;
  // 逐个检查角色名，任意一个匹配即可提前结束。
  for (iter = roles.cbegin(); iter != roles.cend(); ++iter) {
      // 模式来自调用者，零表示完整名称匹配。
      if (fnmatch(r.c_str(), ((*iter).name.c_str()), 0) == 0) {
        return true;
      }
  }
  return false;
}

// 将外部提供的令牌值与 Keystone 返回的身份信息合并。
int TokenEnvelope::parse(const DoutPrefixProvider *dpp,
                         const std::string& token_str,
                         ceph::bufferlist& bl)
{
  JSONParser parser;
  // 非法 JSON 直接返回参数错误，避免继续访问字段。
  if (! parser.parse(bl)) {
    ldpp_dout(dpp, 0) << "Keystone token parse error: malformed json" << dendl;
    return -EINVAL;
  }

  // 只读取顶层首个 token 对象。
  JSONObjIter token_iter = parser.find_first("token");

  try {
    // 缺少目标对象时即使 JSON 合法也无法建立身份。
    if (! token_iter.end()) {
      // 先解码必需字段，成功后才采用调用方传入的令牌值。
      decode(*token_iter);
      token.id = token_str;
    } else {
      return -EINVAL;
    }
  // 把字段缺失、类型或日期解析异常收敛为同一返回码。
  } catch (const JSONDecoder::err& err) {
    ldpp_dout(dpp, 0) << "Keystone token parse error: " << err.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

/*
 * Maybe one day we'll have the parser find this in Keystone replies.
 * But for now, we use the confguration to augment the list of roles.
 */
// 依据本地角色配置重新计算身份标志和权限档位。
void TokenEnvelope::update_roles(const std::vector<std::string> & plain,
                                 const std::vector<std::string> & admin,
                                 const std::vector<std::string> & system_reader,
                                 const std::vector<std::string> & project_reader,
                                 const std::vector<std::string> & implicit_deny)
{
  auto contains = [](const std::vector<std::string>& list, const std::string& name) {
    // 在当前类别中逐一匹配配置模式，任一命中即可归类。
    for (const auto& r: list) {
      if (fnmatch(r.c_str(), name.c_str(), 0) == 0) {
        return true;
      }
    }
    return false;
  };

  // nullopt = no accepted role yet
  // 清除旧的准入结论，空值与已准入但权限为零含义不同。
  perm_tier.reset();
  // 每个角色独立分类，再合并各角色能提供的最高档位。
  for (auto& role: roles) {
    // 管理员与系统读者标志分别计算，后者本身不设置权限档位。
    role.is_admin = contains(admin, role.name);
    // 令牌认证引擎判定管理员时还会排除同一角色兼为系统读者的情况。
    role.is_system_reader = contains(system_reader, role.name);

    std::optional<uint32_t> tier;
    // 同一角色命中多个类别时优先采用管理员权限。
    if      (role.is_admin)                       tier = RGW_PERM_FULL_CONTROL;
    // 项目读者仅取得读取数据和读取访问控制信息的权限。
    else if (contains(project_reader, role.name)) tier = RGW_PERM_READ | RGW_PERM_READ_ACP;
    // 隐式拒绝仍形成有效档位，优先于同名普通角色。
    else if (contains(implicit_deny, role.name))  tier = RGW_PERM_NONE;
    // 仅普通角色命中时也给出完整掩码，但不会设置管理员标志。
    else if (contains(plain, role.name))          tier = RGW_PERM_FULL_CONTROL;

    // 可选值即使装着零也会参与合并。
    if(tier){
      // 跨角色按数值取最大值，零权限角色不会抹去其他角色的授权。
      perm_tier = std::max(perm_tier.value_or(RGW_PERM_NONE), *tier);
    }
  }
}

// 将准入结果转换为远端身份使用的权限掩码。
uint32_t TokenEnvelope::effective_perm_mask() const
{
  // 未匹配任何档位时也返回零，判断准入须另查 admitted。
  return perm_tier.value_or(RGW_PERM_NONE);
}

// 从普通令牌表取出有效快照。
bool TokenCache::find(const std::string& token_id,
                      rgw::keystone::TokenEnvelope& token)
{
  // 读命中会移动链表节点，需与替换和主动失效互斥。
  std::lock_guard l{lock};
  return find_locked(token_id, token, tokens, tokens_lru);
}

// 在独立的服务令牌表中查找，避免与普通令牌混用。
bool TokenCache::find_service(const std::string& token_id,
                              rgw::keystone::TokenEnvelope& token)
{
  // 服务表与普通表共用互斥锁，各自维护访问顺序。
  std::lock_guard l{lock};
  return find_locked(token_id, token, service_tokens, service_tokens_lru);
}

// 在调用者指定的一对索引和链表中完成查找、过期清理与提序。
bool TokenCache::find_locked(const std::string& token_id, rgw::keystone::TokenEnvelope& token,
                             std::map<std::string, token_entry>& tokens, std::list<std::string>& tokens_lru)
{
  // 调用方必须已持锁，确保查到的迭代器不会被并发淘汰。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));
  map<string, token_entry>::iterator iter = tokens.find(token_id);
  // 索引缺失时不改输出参数，交由调用方决定是否访问远端。
  if (iter == tokens.end()) {
    if (perfcounter) perfcounter->inc(l_rgw_keystone_token_cache_miss);
    return false;
  }

  token_entry& entry = iter->second;
  // 先摘下旧节点，过期时直接删除，命中时重新放到队首。
  tokens_lru.erase(entry.lru_iter);

  // 到达截止秒即失效，本次按未命中返回。
  if (entry.token.expired()) {
    tokens.erase(iter);
    if (perfcounter) perfcounter->inc(l_rgw_keystone_token_cache_miss);
    return false;
  }
  // 锁内复制完整身份，调用者不持有可能被淘汰的表项引用。
  token = entry.token;

  // 将刚访问的键移到队首并同步更新反向迭代器。
  tokens_lru.push_front(token_id);
  entry.lru_iter = tokens_lru.begin();

  if (perfcounter) perfcounter->inc(l_rgw_keystone_token_cache_hit);

  return true;
}

// 按最近登记的管理员键查普通表。
bool TokenCache::find_admin(rgw::keystone::TokenEnvelope& token)
{
  // 在同一临界区读取当前键和对应记录，避免与换发交错。
  std::lock_guard l{lock};

  return find_locked(admin_token_id, token, tokens, tokens_lru);
}

// 使用 Barbican 专用键从共享的普通表取出凭据。
bool TokenCache::find_barbican(rgw::keystone::TokenEnvelope& token)
{
  // 持锁覆盖键选择与过期清理，避免读到替换中的节点。
  std::lock_guard l{lock};

  return find_locked(barbican_token_id, token, tokens, tokens_lru);
}

// 按调用方计算好的键写入普通令牌快照。
void TokenCache::add(const std::string& token_id,
                     const rgw::keystone::TokenEnvelope& token)
{
  // 插入和容量淘汰期间禁止其他线程移动同一链表。
  std::lock_guard l{lock};
  add_locked(token_id, token, tokens, tokens_lru);
}

// 登记已通过服务角色检查的令牌。
void TokenCache::add_service(const std::string& token_id,
                             const rgw::keystone::TokenEnvelope& token)
{
  // 在锁内更新服务表及其独立的淘汰顺序。
  std::lock_guard l{lock};
  add_locked(token_id, token, service_tokens, service_tokens_lru);
}

// 在指定缓存中替换同键记录并将条目数限制在配置上限内。
void TokenCache::add_locked(const std::string& token_id, const rgw::keystone::TokenEnvelope& token,
                            std::map<std::string, token_entry>& tokens, std::list<std::string>& tokens_lru)
{
  // 整个替换过程依赖外层持锁，不能让查找看见已摘除的迭代器。
  ceph_assert(ceph_mutex_is_locked_by_me(lock));
  map<string, token_entry>::iterator iter = tokens.find(token_id);
  // 若键已存在，先移除旧位置以免一个键占用两个名额。
  if (iter != tokens.end()) {
    token_entry& e = iter->second;
    tokens_lru.erase(e.lru_iter);
  }

  // 新增与覆盖都记为最近使用，表项保存指向新节点的迭代器。
  tokens_lru.push_front(token_id);
  token_entry& entry = tokens[token_id];
  entry.token = token;
  entry.lru_iter = tokens_lru.begin();

  // 每张表独立按条目数限容，上限为零时新条目也立即淘汰。
  while (tokens_lru.size() > max) {
    // 从队尾选择最久未使用的键。
    list<string>::reverse_iterator riter = tokens_lru.rbegin();
    iter = tokens.find(*riter);
    // 链表中的键必须能定位表项，两个容器要成对删除。
    ceph_assert(iter != tokens.end());
    tokens.erase(iter);
    tokens_lru.pop_back();
  }
}

// 登记后续验证请求应使用的管理员令牌。
void TokenCache::add_admin(const rgw::keystone::TokenEnvelope& token)
{
  // 一次持锁完成当前键切换与写表，查找者只能看到更新前或更新后的状态。
  std::lock_guard l{lock};

  // 旧键若不同仍可留在普通表中，后续管理员查找只跟随新键。
  rgw_get_token_id(token.token.id, admin_token_id);
  add_locked(admin_token_id, token, tokens, tokens_lru);
}

// 更新 Barbican 凭据的索引和快照。
void TokenCache::add_barbican(const rgw::keystone::TokenEnvelope& token)
{
  // 将专用键的修改与普通表的容量淘汰放在同一临界区。
  std::lock_guard l{lock};

  // 由原始令牌生成查找键，表项内仍保留完整值。
  rgw_get_token_id(token.token.id, barbican_token_id);
  add_locked(barbican_token_id, token, tokens, tokens_lru);
}

// 主动使普通表中的指定键失效，不触及服务令牌表。
void TokenCache::invalidate(const DoutPrefixProvider *dpp, const std::string& token_id)
{
  // 与命中提序和替换串行，确保删除时链表迭代器仍有效。
  std::lock_guard l{lock};
  map<string, token_entry>::iterator iter = tokens.find(token_id);
  // 已过期或已被其他请求移除时无需再次清理。
  if (iter == tokens.end())
    return;

  ldpp_dout(dpp, 20) << "invalidating revoked token id=" << token_id << dendl;
  token_entry& e = iter->second;
  // 在销毁保存迭代器的表项前先摘除对应节点。
  tokens_lru.erase(e.lru_iter);
  tokens.erase(iter);
}

// 验证请求遇到缓存凭据被拒时，通过当前管理员键清除记录。
void TokenCache::invalidate_admin(const DoutPrefixProvider *dpp)
{
  // 按引用传入成员键，实际查表在失效函数持锁后进行。
  invalidate(dpp, admin_token_id);
}

// 读取析构开始标志，不借此延长缓存对象的生存期。
bool TokenCache::going_down() const
{
  return down_flag;
}

}; /* namespace keystone */
}; /* namespace rgw */

// 解码带有独立 id 和 expires 字段的令牌对象。
void rgw::keystone::TokenEnvelope::Token::decode_json(JSONObj *obj)
{
  string expires_iso8601;
  struct tm t;

  // 两个字段都必需，与下方 v3 正文的 expires_at 结构不同。
  JSONDecoder::decode_json("id", id, obj, true);
  JSONDecoder::decode_json("expires", expires_iso8601, obj, true);

  // 将 ISO 时间按 UTC 转成自纪元起的秒数。
  if (parse_iso8601(expires_iso8601.c_str(), &t)) {
    expires = internal_timegm(&t);
  } else {
    // 时间无效时清零并抛出解码异常，阻止使用未确定的有效期。
    expires = 0;
    throw JSONDecoder::err("Failed to parse ISO8601 expiration date from Keystone response.");
  }
}

// 从角色记录提取本地模式匹配需要的名称。
void rgw::keystone::TokenEnvelope::Role::decode_json(JSONObj *obj)
{
  // 允许省略角色编号，名称则必须提供。
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("name", name, obj, true);
}

// 出现域对象时要求同时提供标识和名称。
void rgw::keystone::TokenEnvelope::Domain::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj, true);
  JSONDecoder::decode_json("name", name, obj, true);
}

// 读取授权项目，允许响应不附带项目域。
void rgw::keystone::TokenEnvelope::Project::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj, true);
  JSONDecoder::decode_json("name", name, obj, true);
  // 项目域与登录用户所属域分别解码。
  JSONDecoder::decode_json("domain", domain, obj);
}

// 读取令牌代表的用户及其可选所属域。
void rgw::keystone::TokenEnvelope::User::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj, true);
  JSONDecoder::decode_json("name", name, obj, true);
  JSONDecoder::decode_json("domain", domain, obj);
}

// 应用凭据对象一旦存在，就必须包含标识、名称和限制标志。
void rgw::keystone::TokenEnvelope::ApplicationCredential::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj, true);
  JSONDecoder::decode_json("name", name, obj, true);
  JSONDecoder::decode_json("restricted", restricted, obj, true);
}

// 从 v3 的 token 子对象提取建立项目身份所需的数据。
void rgw::keystone::TokenEnvelope::decode(JSONObj* const root_obj)
{
  std::string expires_iso8601;

  // 用户、到期时间、角色列表和项目缺少任一项都会引发解码异常。
  JSONDecoder::decode_json("user", user, root_obj, true);
  JSONDecoder::decode_json("expires_at", expires_iso8601, root_obj, true);
  JSONDecoder::decode_json("roles", roles, root_obj, true);
  JSONDecoder::decode_json("project", project, root_obj, true);

  // Optional application_credential field (only present for app cred auth)
  ApplicationCredential tmp_app_cred;
  // 仅在返回应用凭据时写入可选字段。
  if (JSONDecoder::decode_json("application_credential", tmp_app_cred, root_obj, false)) {
    app_cred = std::move(tmp_app_cred);
  }

  struct tm t;
  // 将签发方给出的绝对时间换成缓存可直接比较的 UTC 秒数。
  if (parse_iso8601(expires_iso8601.c_str(), &t)) {
    token.expires = internal_timegm(&t);
  } else {
    // 失败时先使令牌过期，再把异常交给外层解析入口。
    token.expires = 0;
    throw JSONDecoder::err("Failed to parse ISO8601 expiration date"
                           "from Keystone response.");
  }
}

/* This utility function shouldn't conflict with the overload of std::to_string
 * provided by string_ref since Boost 1.54 as it's defined outside of the std
 * namespace. I hope we'll remove it soon - just after merging the Matt's PR
 * for bundled Boost. It would allow us to forget that CentOS 7 has Boost 1.53. */
// 按视图长度复制配置文本，供 JSON 编码器使用。
static inline std::string to_string(const std::string_view& s)
{
  return std::string(s.data(), s.length());
}

// 生成管理员密码认证所需的身份和项目范围。
void rgw::keystone::AdminTokenRequest::dump(Formatter* const f) const
{
  f->open_object_section("token_request");
    f->open_object_section("auth");
      f->open_object_section("identity");
        // 声明密码方式，使下方用户凭据对应到指定认证方法。
        f->open_array_section("methods");
          f->dump_string("", "password");
        f->close_section();
        f->open_object_section("password");
          f->open_object_section("user");
            // 用户名由管理员域限定，密码通过配置接口按需取得。
            f->open_object_section("domain");
              encode_json("name", ::to_string(conf.get_admin_domain()), f);
            f->close_section();
            encode_json("name", ::to_string(conf.get_admin_user()), f);
            encode_json("password", ::to_string(conf.get_admin_password()), f);
          f->close_section();
        f->close_section();
      f->close_section();
      // 显式限定项目，使签发结果带有项目上下文。
      f->open_object_section("scope");
        f->open_object_section("project");
          // 优先使用项目名，未配置时兼容旧租户名。
          if (! conf.get_admin_project().empty()) {
            encode_json("name", ::to_string(conf.get_admin_project()), f);
          } else {
            encode_json("name", ::to_string(conf.get_admin_tenant()), f);
          }
          // 项目与登录用户使用同一管理员域配置。
          f->open_object_section("domain");
            encode_json("name", ::to_string(conf.get_admin_domain()), f);
          f->close_section();
        f->close_section();
      f->close_section();
    f->close_section();
  f->close_section();
}

// 构造用于访问 Barbican 的项目级密码认证正文。
void rgw::keystone::BarbicanTokenRequest::dump(Formatter* const f) const
{
  f->open_object_section("token_request");
    f->open_object_section("auth");
      f->open_object_section("identity");
        // 选择密码认证，凭据取自当前上下文的专用配置。
        f->open_array_section("methods");
          f->dump_string("", "password");
        f->close_section();
        f->open_object_section("password");
          f->open_object_section("user");
            // 按 Barbican 用户所在域限定登录名。
            f->open_object_section("domain");
              encode_json("name", cct->_conf->rgw_keystone_barbican_domain, f);
            f->close_section();
            encode_json("name", cct->_conf->rgw_keystone_barbican_user, f);
            encode_json("password", cct->_conf->rgw_keystone_barbican_password, f);
          f->close_section();
        f->close_section();
      f->close_section();
      // 单独指定本次签发所请求的项目范围。
      f->open_object_section("scope");
        f->open_object_section("project");
          // 未设专用项目时使用 Barbican 租户名作为项目名。
          if (!cct->_conf->rgw_keystone_barbican_project.empty()) {
            encode_json("name", cct->_conf->rgw_keystone_barbican_project, f);
          } else {
            encode_json("name", cct->_conf->rgw_keystone_barbican_tenant, f);
          }
          // 使用专用域限定项目，避免同名项目混淆。
          f->open_object_section("domain");
            encode_json("name", cct->_conf->rgw_keystone_barbican_domain, f);
          f->close_section();
        f->close_section();
      f->close_section();
    f->close_section();
  f->close_section();
}
