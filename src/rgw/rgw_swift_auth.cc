// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <array>
#include <algorithm>
#include <span>
#include <string_view>

#include <boost/container/static_vector.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/algorithm/string.hpp>

#include "rgw_swift_auth.h"
#include "rgw_rest.h"

#include "common/ceph_crypto.h"
#include "common/Clock.h"

#include "include/random.h"
#include "include/timegm.h"

#include "rgw_client_io.h"
#include "rgw_http_client.h"
#include "include/str_list.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

// 未指定服务路径前缀时，签发响应沿用这个默认入口。
#define DEFAULT_SWIFT_PREFIX "/swift"

using namespace std;
using namespace ceph::crypto;


namespace rgw {
namespace auth {
namespace swift {

/* TempURL: applier */
// 临时链接认证生效时，按查询参数设置下载响应的内容处置方式。
void TempURLApplier::modify_request_state(const DoutPrefixProvider* dpp, req_state* s) const       /* in/out */
{
  bool inline_exists = false;
  // 文件名缺失时返回空串，后面改用对象名作备用值。
  const std::string& filename = s->info.args.get("filename");

  // 只检查行内展示参数是否存在，其值不参与判断。
  s->info.args.get("inline", &inline_exists);
  // 行内展示优先于调用者指定的文件名。
  if (inline_exists) {
    s->content_disp.override = "inline";
  } else if (!filename.empty()) {
    // 显式文件名用于覆盖对象已有的下载方式。
    std::string fenc;
    // 先编码文件名再拼入响应头的引号内。
    url_encode(filename, fenc);
    s->content_disp.override = "attachment; filename=\"" + fenc + "\"";
  } else {
    std::string fenc;
    // 没有显式设置时取对象名，备用值只在需要时使用。
    url_encode(s->object->get_name(), fenc);
    s->content_disp.fallback = "attachment; filename=\"" + fenc + "\"";
  }

  ldpp_dout(dpp, 20) << "finished applying changes to req_state for TempURL: "
                    << " content_disp override " << s->content_disp.override
                    << " content_disp fallback " << s->content_disp.fallback
                    << dendl;

}

void TempURLApplier::write_ops_log_entry(rgw_log_entry& entry) const
{
  LocalApplier::write_ops_log_entry(entry);
  entry.temp_url = true;
}

/* TempURL: engine */
// 任一必需参数出现便检查临时链接，完整性由认证入口再判定。
bool TempURLEngine::is_applicable(const req_state* const s) const noexcept
{
  return s->info.args.exists("temp_url_sig") ||
         s->info.args.exists("temp_url_expires");
}

// 在认证前根据路径定位实际桶所有者，取得用于校验的用户资料。
void TempURLEngine::get_owner_info(const DoutPrefixProvider* dpp, const req_state* const s,
                                   RGWUserInfo& owner_info, optional_yield y) const
{
  /* We cannot use req_state::bucket_name because it isn't available
   * now. It will be initialized in RGWHandler_REST_SWIFT::postauth_init(). */
  // 此时正式桶名尚未初始化，只能读取初步解析的路径字段。
  const string& bucket_name = s->init_state.url_bucket;

  /* TempURL requires that bucket and object names are specified. */
  // 缺桶名或对象时无法确定本次临时链接的目标。
  if (bucket_name.empty() || rgw::sal::Object::empty(s->object)) {
    throw -EPERM;
  }

  /* TempURL case is completely different than the Keystone auth - you may
   * get account name only through extraction from URL. In turn, knowledge
   * about account is necessary to obtain its bucket tenant. Without that,
   * the access would be limited to accounts with empty tenant. */
  string bucket_tenant;
  // 路径未带账户名时保留空租户，直接按桶名加载。
  if (!s->account_name.empty()) {
    bool found = false;
    std::unique_ptr<rgw::sal::User> user;

    // 将路径中的账户名拆为可能带租户的用户标识。
    rgw_user uid(s->account_name);
    // 未显式给出租户时先尝试租户名与用户标识相同的形式。
    if (uid.tenant.empty()) {
      rgw_user tenanted_uid(uid.id, uid.id);
      // 获取句柄后仍需加载成功才能采用这个候选用户。
      user = driver->get_user(tenanted_uid);
      if (user->load_user(dpp, s->yield) >= 0) {
	/* Succeeded */
	// 标记成功以跳过原始标识的回退查询。
	found = true;
      }
    }

    // 显式租户或前一候选失败时按原始标识重查。
    if (!found) {
      user = driver->get_user(uid);
      // 无法确定账户所属租户时终止，不继续猜测桶归属。
      if (user->load_user(dpp, s->yield) < 0) {
	throw -EPERM;
      }
    }

    // 此处只取路径账户的租户，校验身份还要从桶元数据确定。
    bucket_tenant = user->get_tenant();
  }

  // 用租户和初始桶名组成存储驱动的查询键。
  rgw_bucket b;
  b.tenant = std::move(bucket_tenant);
  b.name = std::move(bucket_name);
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 借用请求的让出上下文加载桶，结果由局部独占句柄持有。
  int ret = driver->load_bucket(dpp, b, &bucket, s->yield);
  // 保留驱动错误抛给外层认证入口统一拒绝。
  if (ret < 0) {
    throw ret;
  }

  // 仅用户类型的桶所有者能沿此路径查找临时链接密钥。
  const rgw_user* uid = std::get_if<rgw_user>(&bucket->get_info().owner);
  // 账户类型的所有者没有可供本分支加载的用户标识。
  if (!uid) {
    throw -EPERM;
  }

  ldpp_dout(dpp, 20) << "temp url user (bucket owner): " << bucket->get_info().owner
                 << dendl;

  std::unique_ptr<rgw::sal::User> user;
  // 按桶记录中的实际所有者重新获取用户句柄。
  user = driver->get_user(*uid);
  // 所有者资料不可读时不能采用先前查询的路径账户代替。
  if (user->load_user(dpp, s->yield) < 0) {
    throw -EPERM;
  }

  // 将资料复制给调用方，局部用户句柄随后即可释放。
  owner_info = user->get_info();
}

// 将日期格式的到期时间统一成签名和时效检查共用的秒数文本。
std::string TempURLEngine::convert_from_iso8601(std::string expires) const
{
  /* Swift's TempURL allows clients to send the expiration as ISO8601-
   * compatible strings. Though, only plain UNIX timestamp are taken
   * for the HMAC calculations. We need to make the conversion. */
  struct tm date_t;
  // 无法按日期解析时保留原文，允许直接传入数字时间戳。
  if (!parse_iso8601(expires.c_str(), &date_t, nullptr, true)) {
    return expires;
  } else {
    // 按 UTC 转为自 Unix 纪元起的秒数。
    return std::to_string(internal_timegm(&date_t));
  }
}

// 以网关当前时间的整秒值判断链接是否已到期。
bool TempURLEngine::is_expired(const std::string& expires) const
{
  string err;
  const utime_t now = ceph_clock_now();
  // 以十进制解析到期时间，再转成比较使用的无符号秒值。
  const uint64_t expiration = (uint64_t)strict_strtoll(expires.c_str(),
                                                       10, &err);
  // 解析报错与过期走同一拒绝路径。
  if (!err.empty()) {
    dout(5) << "failed to parse temp_url_expires: " << err << dendl;
    return true;
  }

  // 到期秒本身已不可用，只有更晚的秒值能通过。
  if (expiration <= (uint64_t)now.sec()) {
    dout(5) << "temp url expired: " << expiration << " <= " << now.sec() << dendl;
    return true;
  }

  return false;
}

// 拒绝可能借清单或复制来源引用其他对象的临时链接请求。
bool TempURLEngine::is_disallowed_header_present(const req_info& info) const
{
  static const auto headers = {
    "HTTP_X_OBJECT_MANIFEST",
    "HTTP_X_COPY_FROM",
  };

  // 任一受限头出现即命中，无需解析头值。
  return std::any_of(std::begin(headers), std::end(headers),
                     [&info](const char* header) {
                       return info.env->exists(header);
                     });
}

// 从 Swift 登录名取得本地权限查询使用的子用户名。
std::string extract_swift_subuser(const std::string& swift_user_name)
{
  // 只按首个冒号切分，保留后续字符。
  size_t pos = swift_user_name.find(':');
  // 没有分隔符时使用完整名称。
  if (std::string::npos == pos) {
    return swift_user_name;
  } else {
    // 有账户前缀时只把其后部分交给子用户权限查询。
    return swift_user_name.substr(pos + 1);
  }
}

// 把临时链接的签名输入与选定的摘要及文本格式组合起来。
template <class HASHFLAVOR, SignatureFlavor SIGNATUREFLAVOR>
class TempURLSignatureT : public rgw::auth::swift::FormatSignature<HASHFLAVOR,SIGNATUREFLAVOR> {
  using UCHARPTR = const unsigned char*;
  using base_t = SignatureHelperT<HASHFLAVOR>;
  using format_signature_t = rgw::auth::swift::FormatSignature<HASHFLAVOR,SIGNATUREFLAVOR>;
public:
  // 对一个方法、路径和到期时间组合生成待比较文本。
  const char* calc(const std::string& key,
                   const std::string_view& method,
                   const std::string_view& path,
                   const std::string& expires) {
    // 每次尝试使用当前所有者密钥初始化独立计算状态。
    HASHFLAVOR hmac((UCHARPTR) key.data(), key.size());

    // 按方法、到期秒数、路径的次序输入，字段间各放一个换行。
    hmac.Update((UCHARPTR) method.data(), method.size());
    hmac.Update((UCHARPTR) "\n", 1);
    hmac.Update((UCHARPTR) expires.c_str(), expires.size());
    hmac.Update((UCHARPTR) "\n", 1);
    hmac.Update((UCHARPTR) path.data(), path.size());
    // 原始摘要写入基类缓冲区，供选定的文本格式读取。
    hmac.Final(base_t::dest);

    // 返回的指针引用当前实例，下次计算会覆盖结果。
    return  format_signature_t::result();
  }
}; /* TempURLSignatureT */
// 为不同签名表示提供统一接口，基类本身代表不支持的格式。
class TempURLEngine::SignatureHelper {
public:
  SignatureHelper() {};
  // 工厂返回基类指针，析构时需释放实际派生对象。
  virtual ~SignatureHelper() {};
  // 无法选择具体算法时不生成签名文本。
  virtual const char* calc(const std::string& key,
    const std::string_view& method,
    const std::string_view& path,
    const std::string& expires) {
    return nullptr;
  }
  // 未识别格式始终比较失败。
  virtual bool is_equal_to(const std::string& rhs) {
    return false;
  };
  // 按请求签名的前缀或长度选择具体实现。
  static std::unique_ptr<SignatureHelper> get_sig_helper(std::string_view x);
};
// 将运行时选择的格式适配到编译期确定的计算类型。
class TempURLSignature {
  friend TempURLEngine;
  // 复用默认不匹配的基类承接无效格式。
  using BadSignatureHelper = TempURLEngine::SignatureHelper;
  // 每种算法与编码组合都通过相同的虚接口调用。
  template<typename HASHFLAVOR, SignatureFlavor SIGNATUREFLAVOR>
  class SignatureHelper_x : public TempURLEngine::SignatureHelper
  {
    friend TempURLEngine;
    // 保存最近一次计算结果，紧随其后的比较读取同一实例。
    TempURLSignatureT<HASHFLAVOR,SIGNATUREFLAVOR> d;
  public:
    SignatureHelper_x() {};
    ~SignatureHelper_x() { };
    // 将本次候选组合转交对应的摘要和格式实现。
    virtual const char* calc(const std::string& key,
      const std::string_view& method,
      const std::string_view& path,
      const std::string& expires) {
      return d.calc(key,method,path,expires);
    }
    // 直接检查刚生成的文本，不重新计算。
    virtual bool is_equal_to(const std::string& rhs) {
      return d.is_equal_to(rhs);
    };
  };
};

// 从客户端提供的文本形式选择校验器，无法识别时返回拒绝匹配的实现。
std::unique_ptr<TempURLEngine::SignatureHelper> TempURLEngine::SignatureHelper::get_sig_helper(std::string_view x) {
  size_t pos = x.find(':');
  // 没有非空算法前缀时，按每字节两个十六进制字符推断摘要类型。
  if (pos == x.npos || pos <= 0) {
    // 只有三种已支持的摘要长度可以选择具体计算器。
    switch(x.length()) {
    case CEPH_CRYPTO_HMACSHA1_DIGESTSIZE*2:
      return std::make_unique<TempURLSignature::SignatureHelper_x<ceph::crypto::HMACSHA1,rgw::auth::swift::SignatureFlavor::BARE_HEX>>();
    case CEPH_CRYPTO_HMACSHA256_DIGESTSIZE*2:
      return std::make_unique<TempURLSignature::SignatureHelper_x<ceph::crypto::HMACSHA256,rgw::auth::swift::SignatureFlavor::BARE_HEX>>();
    case CEPH_CRYPTO_HMACSHA512_DIGESTSIZE*2:
      return std::make_unique<TempURLSignature::SignatureHelper_x<ceph::crypto::HMACSHA512,rgw::auth::swift::SignatureFlavor::BARE_HEX>>();
    }
    // 其他长度不进入任何实际摘要计算。
    return std::make_unique<TempURLSignature::BadSignatureHelper>();
  }
  // 有命名前缀时按冒号前的算法名选择 URL 安全编码格式。
  std::string_view type { x.substr(0,pos) };
  // 仅接受下列小写名称，仍需随后比较完整文本。
  if (type == "sha1") {
    return std::make_unique<TempURLSignature::SignatureHelper_x<ceph::crypto::HMACSHA1,rgw::auth::swift::SignatureFlavor::NAMED_BASE64>>();
  } else if (type == "sha256") {
    return std::make_unique<TempURLSignature::SignatureHelper_x<ceph::crypto::HMACSHA256,rgw::auth::swift::SignatureFlavor::NAMED_BASE64>>();
  } else if (type == "sha512") {
    return std::make_unique<TempURLSignature::SignatureHelper_x<ceph::crypto::HMACSHA512,rgw::auth::swift::SignatureFlavor::NAMED_BASE64>>();
  }
  // 未知算法名沿用不匹配实现，不回退到按长度猜测。
  return std::make_unique<TempURLSignature::BadSignatureHelper>();
};

// 将签名覆盖的路径和实际对象名范围放在同一处校验。
class TempURLEngine::PrefixableSignatureHelper {

  // 借用请求解码后的完整路径，供前缀范围检查使用。
  const std::string_view decoded_uri;
  // 对象名长度决定从完整路径尾部去掉多少字节。
  const std::string_view object_name;
  // 保存截至容器分隔符的路径视图，不复制请求字符串。
  std::string_view no_obj_uri;

  // 缺省表示签单个路径，显式空前缀表示整个容器。
  const boost::optional<const std::string&> prefix;
  // 独占本次请求选择的校验器，在各候选组合之间复用。
  std::unique_ptr<SignatureHelper> base_sig_helper;

public:
  // 绑定请求路径和可选前缀，所引用的字符串需覆盖整个校验过程。
  PrefixableSignatureHelper(const std::string_view sig,
	                    const std::string& _decoded_uri,
	                    const std::string& object_name,
                            const boost::optional<const std::string&> prefix)
    : decoded_uri(_decoded_uri),
      object_name(object_name),
      prefix(prefix),
      // 在遍历密钥和方法之前只选择一次签名格式。
      base_sig_helper(TempURLEngine::SignatureHelper::get_sig_helper(sig)) {
    /* Transform: v1/acct/cont/obj - > v1/acct/cont/
     *
     * NOTE(rzarzynski): we really want to substr() on std::string_view,
     * not std::string. Otherwise we would end with no_obj_uri referencing
     * a temporary. */
    // 从完整路径去掉对象名，留下构建前缀签名所需的容器路径。
    no_obj_uri = \
      decoded_uri.substr(0, decoded_uri.length() - object_name.length());
  };

  // 按链接类型选择本次计算覆盖的路径文本。
  const char* calc(const std::string& key,
                   const std::string_view& method,
                   const std::string_view& path,
                   const std::string& expires) {
    // 未指定前缀时直接使用外层传入的候选路径。
    if (!prefix) {
      return base_sig_helper->calc(key, method, path, expires);
    } else {
      // 前缀链接固定使用带标记的容器路径和声明前缀。
      const auto prefixed_path = \
        string_cat_reserve("prefix:", no_obj_uri, *prefix);
      return base_sig_helper->calc(key, method, prefixed_path, expires);
    }
  }

  // 前缀链接既要签名匹配，也要求实际请求处在签名范围内。
  bool is_equal_to(const std::string& rhs) const {
    // 先验证候选文本，未通过时无需拼接路径。
    bool is_auth_ok = base_sig_helper->is_equal_to(rhs);

    // 只有签名已匹配且显式给出前缀才额外检查范围。
    if (prefix && is_auth_ok) {
      const auto prefix_uri = string_cat_reserve(no_obj_uri, *prefix);
      // 用包含容器路径的前缀比对实际解码路径。
      is_auth_ok = boost::algorithm::starts_with(decoded_uri, prefix_uri);
    }

    return is_auth_ok;
  }
}; /* TempURLEngine::PrefixableSignatureHelper */

// 先确定临时链接是否适用，再校验所有者、时效和请求范围。
TempURLEngine::result_t
TempURLEngine::authenticate(const DoutPrefixProvider* dpp, const req_state* const s, optional_yield y) const
{
  // 没有临时链接参数时让策略继续尝试令牌认证。
  if (! is_applicable(s)) {
    return result_t::deny();
  }

  /* NOTE(rzarzynski): RGWHTTPArgs::get(), in contrast to RGWEnv::get(),
   * never returns nullptr. If the requested parameter is absent, we will
   * get the empty string. */
  // 获取原签名并把到期时间转换为统一的秒数文本。
  const std::string& temp_url_sig = s->info.args.get("temp_url_sig");
  const std::string& temp_url_expires = \
    convert_from_iso8601(s->info.args.get("temp_url_expires"));

  // 参数缺失或为空只返回普通拒绝，后续引擎仍有机会认证。
  if (temp_url_sig.empty() || temp_url_expires.empty()) {
    return result_t::deny();
  }

  /* Though, for prefixed tempurls we need to differentiate between empty
   * prefix and lack of prefix. Empty prefix means allowance for whole
   * container. */
  // 保留可选值的存在性，不能把显式空前缀当成未指定。
  const boost::optional<const std::string&> temp_url_prefix = \
    s->info.args.get_optional("temp_url_prefix");

  RGWUserInfo owner_info;
  try {
    // 通过实际桶记录取得所有者资料和候选密钥。
    get_owner_info(dpp, s, owner_info, y);
  } catch (...) {
    // 查询异常统一转为明确拒绝，停止尝试后续认证引擎。
    ldpp_dout(dpp, 5) << "cannot get user_info of account's owner" << dendl;
    return result_t::reject();
  }

  // 所有者没有配置临时链接密钥时无法认证该链接。
  if (owner_info.temp_url_keys.empty()) {
    ldpp_dout(dpp, 5) << "user does not have temp url key set, aborting" << dendl;
    return result_t::reject();
  }

  // 链接到期或时间解析失败都以权限错误终止。
  if (is_expired(temp_url_expires)) {
    ldpp_dout(dpp, 5) << "temp url link expired" << dendl;
    return result_t::reject(-EPERM);
  }

  // 携带受限头时以参数错误终止，避免请求扩展到其他对象。
  if (is_disallowed_header_present(s->info)) {
    ldout(cct, 5) << "temp url rejected due to disallowed header" << dendl;
    return result_t::reject(-EINVAL);
  }

  /* We need to verify two paths because of compliance with Swift, Tempest
   * and old versions of RadosGW. The second item will have the prefix
   * of Swift API entry point removed. */

  /* XXX can we search this ONCE? */
  // 计算配置前缀去掉尾部斜杠后的长度，供第二种路径切片使用。
  const size_t pos = g_conf()->rgw_swift_url_prefix.find_last_not_of('/') + 1;
  const std::string_view ref_uri = s->decoded_uri;
  // 同时保留完整路径和按配置偏移截取的兼容路径。
  const std::array<std::string_view, 2> allowed_paths = {
    ref_uri,
    ref_uri.substr(pos + 1)
  };

  /* Account owner calculates the signature also against a HTTP method. */
  // 最多需要为一次请求尝试三种签名方法。
  boost::container::static_vector<std::string_view, 3> allowed_methods;
  // 查询对象元数据时还允许使用为读取或写入签发的链接。
  if (strcmp("HEAD", s->info.method) == 0) {
    /* HEAD requests are specially handled. */
    /* TODO: after getting a newer boost (with static_vector supporting
     * initializers lists), get back to the good notation:
     *   allowed_methods = {"HEAD", "GET", "PUT" };
     * Just for now let's use emplace_back to construct the vector. */
    allowed_methods.emplace_back("HEAD");
    allowed_methods.emplace_back("GET");
    allowed_methods.emplace_back("PUT");
  } else if (strlen(s->info.method) > 0) {
    // 其他非空方法只尝试请求自身的方法名。
    allowed_methods.emplace_back(s->info.method);
  }

  /* Need to try each combination of keys, allowed path and methods. */
  // 为整个候选遍历建立一个校验器，保留请求路径和前缀视图。
  PrefixableSignatureHelper sig_helper {
    temp_url_sig,
    s->decoded_uri,
    s->object->get_name(),
    temp_url_prefix
  };

  // 逐个尝试桶所有者配置的密钥，任一组合通过即可结束。
  for (const auto& kv : owner_info.temp_url_keys) {
    const int temp_url_key_num = kv.first;
    const string& temp_url_key = kv.second;

    // 空密钥槽直接跳过，不参与计算。
    if (temp_url_key.empty()) {
      continue;
    }

    // 每个可用密钥都尝试两种路径形式。
    for (const auto& path : allowed_paths) {
      // 对当前路径遍历允许的方法，方法列表为空时不会匹配。
      for (const auto& method : allowed_methods) {
        // 先更新校验器内部结果，再用同一次计算的结果比较。
        const char* const local_sig = sig_helper.calc(temp_url_key, method,
                                                      path, temp_url_expires);

        ldpp_dout(dpp, 20) << "temp url signature [" << temp_url_key_num
                          << "] (calculated): " << local_sig
                          << dendl;

        // 签名及必要的路径范围都通过后才创建所有者身份。
        if (sig_helper.is_equal_to(temp_url_sig)) {
          auto apl = apl_factory->create_apl_turl(cct, s, owner_info);
          // 将身份移交策略，后续由应用阶段写入请求状态。
          return result_t::grant(std::move(apl));
        } else {
          ldpp_dout(dpp,  5) << "temp url signature mismatch: " << local_sig
                            << " != " << temp_url_sig  << dendl;
        }
      }
    }
  }

  // 所有组合都未通过时明确拒绝，不能再转到匿名认证。
  return result_t::reject();
}


/* External token */
// 外部认证必须同时有待验证令牌和服务地址。
bool ExternalTokenEngine::is_applicable(const std::string& token) const noexcept
{
  // 空令牌留给后续匿名判断。
  if (token.empty()) {
    return false;
  } else if (g_conf()->rgw_swift_auth_url.empty()) {
    // 地址为空时不发起外部请求。
    return false;
  } else {
    return true;
  }
}

// 从外部服务取得 Swift 名称，再加载本地权限所需的用户资料。
ExternalTokenEngine::result_t
ExternalTokenEngine::authenticate(const DoutPrefixProvider* dpp,
                                  const std::string& token,
                                  const req_state* const s, optional_yield y) const
{
  // 不适用时返回普通拒绝，允许策略继续。
  if (! is_applicable(token)) {
    return result_t::deny();
  }

  // 在配置地址和令牌校验路径之间补足斜杠。
  std::string auth_url = g_conf()->rgw_swift_auth_url;
  if (auth_url.back() != '/') {
    auth_url.append("/");
  }

  // 拼出外部服务的令牌查询地址。
  auth_url.append("token");
  auto url_buf = fmt::format("{}/{}", auth_url, token);

  // 收集认证组和有效期响应头，下面只用组头映射用户。
  RGWHTTPHeadersCollector validator(cct, "GET", url_buf, { "X-Auth-Groups", "X-Auth-Ttl" });

  ldpp_dout(dpp, 10) << "rgw_swift_validate_token url=" << url_buf << dendl;

  // 将让出上下文传给 HTTP 客户端，取得处理结果后再读响应头。
  int ret = validator.process(dpp, y);
  // 请求失败抛出原错误码，由认证策略转为普通拒绝。
  if (ret < 0) {
    throw ret;
  }

  std::string swift_user;
  try {
    std::vector<std::string> swift_groups;
    // 按逗号拆分服务返回的组列表。
    get_str_vec(validator.get_header_value("X-Auth-Groups"),
                ",", swift_groups);

    // 没有可用成员时无法建立本地身份。
    if (0 == swift_groups.size()) {
      return result_t::deny(-EPERM);
    } else {
      // 约定首项为 Swift 用户名，其余组不直接转成资源授权。
      swift_user = std::move(swift_groups[0]);
    }
  // 缺失组头时将查找异常转成权限错误。
  } catch (const std::out_of_range&) {
    /* The X-Auth-Groups header isn't present in the response. */
    return result_t::deny(-EPERM);
  }

  // 首项为空同样不能用于用户查找。
  if (swift_user.empty()) {
    return result_t::deny(-EPERM);
  }

  ldpp_dout(dpp, 10) << "swift user=" << swift_user << dendl;

  std::unique_ptr<rgw::sal::User> user;
  // 用完整 Swift 名称从驱动取得本地用户句柄。
  ret = driver->get_user_by_swift(dpp, swift_user, s->yield, &user);
  // 映射失败向策略传播驱动错误，不构造空用户。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "NOTICE: couldn't map swift user" << dendl;
    throw ret;
  }

  std::optional<RGWAccountInfo> account;
  std::vector<IAM::Policy> policies;
  // 用本地用户资料和属性加载可选账户及关联身份策略。
  ret = load_account_and_policies(dpp, y, driver, user->get_info(),
                                  user->get_attrs(), account, policies);
  // 加载失败时拒绝使用不完整的授权上下文。
  if (ret < 0) {
    return result_t::deny(-EPERM);
  }

  // 把用户、账户和策略移交本地身份工厂，子用户名用于求权限上限。
  auto apl = apl_factory->create_apl_local(
      cct, s, std::move(user), std::move(account),
      std::move(policies), extract_swift_subuser(swift_user),
      std::nullopt, LocalApplier::NO_ACCESS_KEY, false /* is_impersonating */);
  // 交回认证结果，资源操作仍需单独授权。
  return result_t::grant(std::move(apl));
}

// 生成签发和校验共用的二进制令牌，调用者传入空缓冲区。
static int build_token(const string& swift_user,
                       const string& key,
                       const uint64_t nonce,
                       const utime_t& expiration,
                       bufferlist& bl)
{
  using ceph::encode;
  // 按固定次序写入完整用户名、随机值和绝对到期时刻。
  encode(swift_user, bl);
  encode(nonce, bl);
  encode(expiration, bl);

  // 为追加在载荷后的固定长度摘要分配空间。
  bufferptr p(CEPH_CRYPTO_HMACSHA1_DIGESTSIZE);

  std::string buf;
  buf.reserve(bl.length() * 2);
  buf_to_hex(std::span{bl.c_str(), bl.length()}, std::back_inserter(buf));
  dout(20) << "build_token token=" << buf << dendl;

  // 备好协议使用的定长临时密钥缓冲区。
  char k[CEPH_CRYPTO_HMACSHA1_DIGESTSIZE];
  // FIPS zeroization audit 20191116: this memset is not intended to
  // wipe out a secret after use.
  // 先初始化整个缓冲区，再按既有令牌格式逐字节合入密钥。
  memset(k, 0, sizeof(k));
  const char *s = key.c_str();
  // 各轮按固定缓冲区长度循环定位并保留已有位。
  for (int i = 0; i < (int)key.length(); i++, s++) {
    k[i % CEPH_CRYPTO_HMACSHA1_DIGESTSIZE] |= *s;
  }
  // 计算覆盖当前已编码载荷的摘要，随后立即清除临时密钥。
  calc_hmac_sha1(k, sizeof(k), bl.c_str(), bl.length(), p.c_str());
  ::ceph::crypto::zeroize_for_security(k, sizeof(k));

  // 将摘要追加到载荷尾部，外层再把整条记录转为文本。
  bl.append(p);

  return 0;

}

// 为新签发的令牌确定随机值及到期时刻。
static int encode_token(CephContext *cct, string& swift_user, string& key,
			bufferlist& bl)
{
  // 每次签发生成新的六十四位随机值。
  const auto nonce = ceph::util::generate_random_number<uint64_t>();

  // 在当前时刻上加配置的有效秒数，得到令牌携带的绝对时刻。
  utime_t expiration = ceph_clock_now();
  expiration += cct->_conf->rgw_swift_token_expiration;

  // 使用与验证端相同的编码过程，直接返回其状态。
  return build_token(swift_user, key, nonce, expiration, bl);
}


/* AUTH_rgwtk (signed token): engine */
// 通过固定前缀识别网关自行签发的令牌。
bool SignedTokenEngine::is_applicable(const std::string& token) const noexcept
{
  // 空令牌不进入本地解码。
  if (token.empty()) {
    return false;
  } else {
    // 前缀只用于选择引擎，后续还要验证完整载荷。
    return token.compare(0, 10, "AUTH_rgwtk") == 0;
  }
}

// 解码本地令牌，并以当前用户记录重建整条令牌进行核对。
SignedTokenEngine::result_t
SignedTokenEngine::authenticate(const DoutPrefixProvider* dpp,
                                const std::string& token,
                                const req_state* const s) const
{
  // 非本地格式交给后续引擎尝试。
  if (! is_applicable(token)) {
    return result_t::deny(-EPERM);
  }

  /* Effective token string is the part after the prefix. */
  // 去掉路由前缀，剩余文本按十六进制还原。
  const std::string etoken = token.substr(strlen("AUTH_rgwtk"));
  const size_t etoken_len = etoken.length();

  // 每两个字符表示一个字节，奇数长度无法完整解码。
  if (etoken_len & 1) {
    ldpp_dout(dpp, 0) << "NOTICE: failed to verify token: odd token length="
	          << etoken_len << dendl;
    throw -EINVAL;
  }

  // 按还原后的字节数分配缓冲区。
  ceph::bufferptr p(etoken_len/2);
  int ret = hex_to_buf(etoken.c_str(), p.c_str(), etoken_len);
  // 转换失败时向策略抛出转换器返回的错误。
  if (ret < 0) {
    throw ret;
  }

  ceph::bufferlist tok_bl;
  // 让缓冲列表持有还原的数据，供字段解码和最后的整体比较共用。
  tok_bl.append(p);

  uint64_t nonce;
  utime_t expiration;
  std::string swift_user;

  try {
    auto iter = tok_bl.cbegin();

    using ceph::decode;
    // 按签发顺序读取载荷，尾部摘要留在原缓冲区中一并比较。
    decode(swift_user, iter);
    decode(nonce, iter);
    decode(expiration, iter);
  // 数据截断等解码异常统一转为参数错误。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "NOTICE: failed to decode token" << dendl;
    throw -EINVAL;
  }

  const utime_t now = ceph_clock_now();
  // 令牌到期时刻严格早于当前时刻才走此拒绝分支。
  if (expiration < now) {
    ldpp_dout(dpp, 0) << "NOTICE: old timed out token was used now=" << now
	          << " token.expiration=" << expiration
                  << dendl;
    return result_t::deny(-EPERM);
  }

  std::unique_ptr<rgw::sal::User> user;
  // 根据令牌中完整的 Swift 名称查找当前用户。
  ret = driver->get_user_by_swift(dpp, swift_user, s->yield, &user);
  // 用户查询错误保留驱动错误码交给认证策略。
  if (ret < 0) {
    throw ret;
  }

  std::optional<RGWAccountInfo> account;
  std::vector<IAM::Policy> policies;
  // 从当前用户资料加载账户和策略，令牌本身不携带这些授权。
  ret = load_account_and_policies(dpp, s->yield, driver, user->get_info(),
                                  user->get_attrs(), account, policies);
  // 无法加载时返回普通拒绝，不使用部分结果。
  if (ret < 0) {
    return result_t::deny(-EPERM);
  }

  ldpp_dout(dpp, 10) << "swift_user=" << swift_user << dendl;

  // 在用户的 Swift 凭据表中按完整名称定位当前记录。
  const auto siter = user->get_info().swift_keys.find(swift_user);
  // 已不存在对应条目时不能认可这份令牌。
  if (siter == std::end(user->get_info().swift_keys)) {
    return result_t::deny(-EPERM);
  }

  const auto swift_key = siter->second;

  bufferlist local_tok_bl;
  // 沿用原随机值和到期时刻，用当前记录重建待比较的二进制内容。
  ret = build_token(swift_user, swift_key.key, nonce, expiration, local_tok_bl);
  // 构造失败时不进入后续字节比较。
  if (ret < 0) {
    throw ret;
  }

  // 先要求总长度一致，确保接下来比较覆盖双方全部内容。
  if (local_tok_bl.length() != tok_bl.length()) {
    ldpp_dout(dpp, 0) << "NOTICE: tokens length mismatch:"
                  << " tok_bl.length()=" << tok_bl.length()
	          << " local_tok_bl.length()=" << local_tok_bl.length()
                  << dendl;
    return result_t::deny(-EPERM);
  }

  // 用户字段、时效字段和摘要必须逐字节一致。
  if (memcmp(local_tok_bl.c_str(), tok_bl.c_str(),
             local_tok_bl.length()) != 0) {
    std::string buf;
    buf.reserve(local_tok_bl.length() * 2);

    buf_to_hex(
        std::span{local_tok_bl.c_str(), local_tok_bl.length()},
        std::back_inserter(buf));

    ldpp_dout(dpp, 0) << "NOTICE: tokens mismatch tok=" << buf << dendl;
    // 内容不符时返回普通拒绝，不移交身份。
    return result_t::deny(-EPERM);
  }

  // 验证通过后才交出用户、账户和策略，由子用户名称决定权限上限。
  auto apl = apl_factory->create_apl_local(
      cct, s, std::move(user), std::move(account),
      std::move(policies), extract_swift_subuser(swift_user),
      std::nullopt, LocalApplier::NO_ACCESS_KEY, false /* is_impersonating */);
  // 策略取得身份应用器后停止尝试其他充分条件引擎。
  return result_t::grant(std::move(apl));
}

} /* namespace swift */
} /* namespace auth */
} /* namespace rgw */


// 处理独立认证端点的凭据交换，返回后续存储请求使用的地址和令牌。
void RGW_SWIFT_Auth_Get::execute(optional_yield y)
{
  // 默认以权限错误收尾，缺少凭据时直接沿用。
  int ret = -EPERM;

  // 同时读取登录名和密钥，后面按完整登录名核对用户条目。
  const char *key = s->info.env->get("HTTP_X_AUTH_KEY");
  const char *user_name = s->info.env->get("HTTP_X_AUTH_USER");

  // 使响应状态按 Swift 协议处理。
  s->prot_flags |= RGW_REST_SWIFT;

  string user_str;
  std::unique_ptr<rgw::sal::User> user;
  bufferlist bl;
  RGWAccessKey *swift_key;
  map<string, RGWAccessKey>::iterator siter;

  // 优先采用配置的对外地址和路径前缀。
  string swift_url = g_conf()->rgw_swift_url;
  string swift_prefix = g_conf()->rgw_swift_url_prefix;
  string tenant_path;

  /*
   * We did not allow an empty Swift prefix before, but we want it now.
   * So, we take rgw_swift_url_prefix = "/" to yield the empty prefix.
   * The rgw_swift_url_prefix = "" is the default and yields "/swift"
   * in a backwards-compatible way.
   */
  // 未设置前缀时保留历史默认路径。
  if (swift_prefix.size() == 0) {
    swift_prefix = DEFAULT_SWIFT_PREFIX;
  } else if (swift_prefix == "/") {
    // 显式单斜杠表示版本路径前不再加服务前缀。
    swift_prefix.clear();
  } else {
    // 自定义前缀缺少起始斜杠时补齐。
    if (swift_prefix[0] != '/') {
      swift_prefix.insert(0, "/");
    }
  }

  // 未配置对外地址时从当前请求环境推导协议、主机及端口。
  if (swift_url.size() == 0) {
    bool add_port = false;
    auto server_port = s->info.env->get_optional("SERVER_PORT_SECURE");
    const char *protocol;
    // 存在安全端口时选择加密协议，默认端口无需额外拼接。
    if (server_port) {
      add_port = (*server_port != "443");
      protocol = "https";
    } else {
      // 否则使用普通协议，仅在端口已知且非默认时补端口。
      server_port = s->info.env->get_optional("SERVER_PORT");
      if (server_port) {
        add_port = (*server_port != "80");
      }
      protocol = "http";
    }
    const char *host = s->info.env->get("HTTP_HOST");
    // 缺少主机且没有配置地址时无法返回可用入口。
    if (!host) {
      dout(0) << "NOTICE: server is misconfigured, missing rgw_swift_url_prefix or rgw_swift_url, HTTP_HOST is not set" << dendl;
      // 将地址构造失败标记为参数错误并统一结束响应。
      ret = -EINVAL;
      goto done;
    }
    // 按协议和主机拼装基础地址。
    swift_url = protocol;
    swift_url.append("://");
    swift_url.append(host);
    // 只在主机字段没有冒号时补入非默认端口。
    if (add_port && !strchr(host, ':')) {
      swift_url.append(":");
      swift_url.append(*server_port);
    }
  }

  // 缺少任一凭据头就保留初始权限错误，不查询用户。
  if (!key || !user_name)
    goto done;

  user_str = user_name;

  // 按完整 Swift 登录名查找所属本地用户。
  ret = driver->get_user_by_swift(s, user_str, s->yield, &user);
  // 查找失败统一映射为访问拒绝。
  if (ret < 0) {
    ret = -EACCES;
    goto done;
  }

  // 用户映射成功后仍须确认对应的 Swift 凭据条目存在。
  siter = user->get_info().swift_keys.find(user_str);
  if (siter == user->get_info().swift_keys.end()) {
    // 缺少同名凭据时停止签发。
    ret = -EPERM;
    goto done;
  }
  // 借用用户记录中的条目，用户句柄在响应构造期间保持有效。
  swift_key = &siter->second;

  // 提供的密钥必须与该登录名对应的值一致。
  if (swift_key->key.compare(key) != 0) {
    dout(0) << "NOTICE: RGW_SWIFT_Auth_Get::execute(): bad swift key" << dendl;
    ret = -EPERM;
    goto done;
  }

  // 固定租户名优先决定响应地址中的账户段。
  if (!g_conf()->rgw_swift_tenant_name.empty()) {
    tenant_path = "/AUTH_";
    tenant_path.append(g_conf()->rgw_swift_tenant_name);
  } else if (g_conf()->rgw_swift_account_in_url) {
    // 未指定固定租户且要求地址含账户时，改用当前用户标识。
    tenant_path = "/AUTH_";
    tenant_path.append(user->get_id().to_str());
  }

  // 返回版本化存储入口，供客户端后续访问容器和对象。
  dump_header(s, "X-Storage-Url", swift_url + swift_prefix + "/v1" +
              tenant_path);

  using rgw::auth::swift::encode_token;
  // 用已核实的凭据签发令牌，失败时跳过两个令牌响应头。
  if ((ret = encode_token(s->cct, swift_key->id, swift_key->key, bl)) < 0)
    goto done;

  {
    // 固定前缀让后续请求能选择本地令牌引擎。
    static constexpr auto PREFIX = "AUTH_rgwtk"sv;
    std::string token_val;
    // 每个二进制字节展开成两个字符，并为前缀和结尾预留空间。
    token_val.reserve(PREFIX.size() + bl.length() * 2 + 1);

    // 先写前缀，再追加完整二进制令牌的十六进制表示。
    token_val.append(PREFIX);
    buf_to_hex(std::span{bl.c_str(), bl.length()}, std::back_inserter(token_val));

    // 为兼容两种客户端头名，同一令牌写入两个响应头。
    dump_header(s, "X-Storage-Token", token_val);
    dump_header(s, "X-Auth-Token", token_val);
  }

  // 成功结果全部位于响应头，返回无正文状态。
  ret = STATUS_NO_CONTENT;

done:
  // 所有出口统一将结果映射为请求状态并结束响应头。
  set_req_state_err(s, ret);
  dump_errno(s);
  end_header(s);
}

// 为凭据交换端点设置独立的协议名称和 JSON 响应格式。
int RGWHandler_SWIFT_Auth::init(rgw::sal::Driver* driver, req_state *state,
				rgw::io::BasicClient *cio)
{
  state->dialect = "swift-auth";
  state->formatter = new JSONFormatter;
  state->format = RGWFormat::JSON;

  // 交给通用处理器关联存储驱动、请求状态和客户端连接。
  return RGWHandler::init(driver, state, cio);
}

// 签发端点允许未持令牌的请求进入，实际凭据由执行阶段核验。
int RGWHandler_SWIFT_Auth::authorize(const DoutPrefixProvider *dpp, optional_yield)
{
  return 0;
}

// 为本次认证 GET 请求分配独立的令牌签发操作。
RGWOp *RGWHandler_SWIFT_Auth::op_get()
{
  return new RGW_SWIFT_Auth_Get;
}
