// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/**
 * Server-side encryption integrations with Key Management Systems (SSE-KMS)
 */

#include <sys/stat.h>
#include <optional>
#include "include/str_map.h"
#include "common/safe_io.h"
#include "rgw/rgw_crypt.h"
#include "rgw/rgw_keystone.h"
#include "rgw/rgw_b64.h"
#include "rgw/rgw_kms.h"
#include "rgw/rgw_kmip_client.h"
#include "rgw/rgw_perf_counters.h"
#include "rgw_kms_cache.h"
#include "rgw_string.h"
#include <rapidjson/allocators.h>
#include <rapidjson/document.h>
#include <rapidjson/writer.h>
#include "rapidjson/error/error.h"
#include "rapidjson/error/en.h"
#include <regex>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace rgw;

#ifndef FORTEST_VIRTUAL
#define  FORTEST_VIRTUAL	/**/
#endif

/**
 * Memory pool for use with rapidjson.  This version
 * carefully zeros out all memory before returning it to
 * the system.
 */
#define ALIGNTYPE double
#define MINCHUNKSIZE 4096
// 为解析含密钥的 JSON 文档集中分配内存，随文档释放整条块链。
class ZeroPoolAllocator {
private:
    // 每个块同时记录前一块的位置和析构时要清零的长度。
    struct element {
	// 链向此前分配的块，扩容时保留已有值的地址。
	struct element *next;
	// 以字节记录清零范围。
	int size;
	// 从这里起访问块内变长数据区。
	char data[4];
    // 链头也是当前分配使用的块。
    } *b;
    // 当前块剩余的字节计数，分配时从尾部扣减。
    size_t left;
public:
    // 告知解析器无需对单个值调用释放函数。
    static const bool kNeedFree { false };
    // 空池从零余量开始，首次非空请求才申请内存。
    ZeroPoolAllocator(){
	b = 0;
	left = 0;
    }
    // 析构时逐块覆盖可能含有密钥的内容后再归还内存。
    ~ZeroPoolAllocator(){
        element *p;
	// 先保留下一个块的位置，当前块释放后不再访问它。
	while ((p = b)) {
	    b = p->next;
	    memset(p->data, 0, p->size);
	    free(p);
	}
    }
    // 按对齐后的大小从当前块划出连续空间。
    void * Malloc(size_t size) {
	void *r;
	// 零长度不占用池空间。
	if (!size) return 0;
	// 向上取整到对齐类型大小的整数倍。
	size = (size + sizeof(ALIGNTYPE)-1)&(-sizeof(ALIGNTYPE));
	// 剩余空间不足时在链首追加新块。
	if (size > left) {
		size_t ns { size };
		// 小申请也至少按四千零九十六字节选取块大小。
		if (ns < MINCHUNKSIZE) ns = MINCHUNKSIZE;
		element *nw { (element *) malloc(sizeof *b + ns) };
		// 申请失败返回空指针，不替换原链头。
		if (!nw) {
// std::cerr << "out of memory" << std::endl;
			return 0;
		}
		// 可用计数还要扣除头部大小，后面会继续减去本次申请量。
		left = ns - sizeof *b;
		nw->size = ns;
		// 新块接在旧链之前，旧块留到析构时统一处理。
		nw->next = b;
		b = nw;
	}
	// 从剩余计数向低地址划出本次区域。
	left -= size;
	r = static_cast<void*>(b->data + left);
	return r;
    }
    // 调整大小时另取新区域，旧区域仍归池管理。
    void* Realloc(void* p, size_t old, size_t nw) {
        // 新长度为零时无需复制。
        if (!nw) return 0;
        void *r = Malloc(nw);
	// 最多复制新旧长度中的较小值。
	if (nw > old) nw = old;
	// 只有获得新空间且原内容非空时才复制。
	if (r && old) memcpy(r, p, nw);
	return r;
    }
    // 单项释放违反整池管理约定，调用会触发断言。
    static void Free(void *p) {
	ceph_assert(0 == "Free should not be called");
    }
private:
    //! Copy constructor is not permitted.
    ZeroPoolAllocator(const ZeroPoolAllocator& rhs) /* = delete */;
    //! Copy assignment operator is not permitted.
    ZeroPoolAllocator& operator=(const ZeroPoolAllocator& rhs) /* = delete */;
};

// 文档节点使用清零池，解析栈单独使用标准分配器。
typedef rapidjson::GenericDocument<rapidjson::UTF8<>,
		ZeroPoolAllocator,
		rapidjson::CrtAllocator
		> ZeroPoolDocument;
// 逐层访问响应字段时沿用文档的值类型。
typedef rapidjson::GenericValue<rapidjson::UTF8<>, ZeroPoolAllocator> ZeroPoolValue;

/**
 * Construct a full URL string by concatenating a "base" URL with another path,
 * ensuring there is one and only one forward slash between them. If path is
 * empty, the URL is not changed.
 */
// 拼接后端地址、引擎路径和密钥标识时只修正拼接处的斜杠。
static void concat_url(std::string &url, std::string path) {
  bool url_has_slash = !url.empty() && url.back() == '/';
  // 空路径保留原地址，兼容已经包含操作路径的前缀。
  if (!path.empty()) {
    // 双方均带斜杠时移除地址末尾的一个。
    if (url_has_slash && path.front() == '/') {
      url.pop_back();
    } else if (!url_has_slash && path.front() != '/') {
      // 两侧都没有分隔符时补上路径边界。
      url.push_back('/');
    }
    url.append(path);
  }
}

// Barbican 请求前检查标识的十六进制分组格式，不另验版本位。
static bool validate_barbican_key_id(std::string_view key_id) {
  // Barbican expects UUID4 secret ids.
  // See barbican: common/utils.py, api/controllers/secrets.py
  static const std::regex uuid_4_re{
      R"(^[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}$)"};
  return std::regex_match(key_id.data(), uuid_4_re);
}

/**
 * Determine if a string (url) ends with a given suffix.
 * Must deal with (ignore) trailing slashes.
 */
// 判定 Vault 前缀是否已含旧版导出路径，允许尾随斜杠。
static bool string_ends_maybe_slash(std::string_view hay,
    std::string_view needle)
{
  auto hay_len { hay.size() };
  auto needle_len { needle.size() };
  // 总长度不足时不能形成候选后缀。
  if (hay_len < needle_len) return false;
  auto hay_suffix_start { hay.data() + (hay_len - needle_len) };
  // 每去掉一个末尾斜杠就把候选窗口向前移动一个字节。
  while (hay_len > needle_len && hay[hay_len-1] == '/') {
    --hay_len;
    --hay_suffix_start;
  }
  std::string_view hay_suffix { hay_suffix_start, needle_len };
  // 按原大小写比较完整后缀。
  return hay_suffix == needle;
}

// 将字符串字段名和值复制到请求文档的分配器中。
template<typename E, typename A = ZeroPoolAllocator>
static inline void
add_name_val_to_obj(std::string &n, std::string &v, rapidjson::GenericValue<E,A> &d,
  A &allocator)
{
  rapidjson::GenericValue<E,A> name, val;
  // 传入明确长度，使文档不依赖外部字符串的寿命。
  name.SetString(n.c_str(), n.length(), allocator);
  val.SetString(v.c_str(), v.length(), allocator);
  d.AddMember(name, val, allocator);
}

// 将开关写成 JSON 布尔值，供创建和删除桶密钥使用。
template<typename E, typename A = ZeroPoolAllocator>
static inline void
add_name_val_to_obj(std::string &n, bool v, rapidjson::GenericValue<E,A> &d,
  A &allocator)
{
  rapidjson::GenericValue<E,A> name, val;
  name.SetString(n.c_str(), n.length(), allocator);
  // 保留布尔类型，避免服务端收到文本形式的开关。
  val.SetBool(v);
  d.AddMember(name, val, allocator);
}

// 固定字段名配字符串值时复用同一套复制规则。
template<typename E, typename A = ZeroPoolAllocator>
static inline void
add_name_val_to_obj(const char *n, std::string &v, rapidjson::GenericValue<E,A> &d,
  A &allocator)
{
  std::string ns{n, strlen(n) };
  add_name_val_to_obj(ns, v, d, allocator);
}

// 固定字段名配布尔值时转入布尔重载。
template<typename E, typename A = ZeroPoolAllocator>
static inline void
add_name_val_to_obj(const char *n, bool v, rapidjson::GenericValue<E,A> &d,
  A &allocator)
{
  std::string ns{n, strlen(n) };
  add_name_val_to_obj(ns, v, d, allocator);
}

// 引擎名称之后的参数按名称索引，无等号的参数值为空串。
typedef std::map<std::string, std::string> EngineParmMap;


// 两种服务端加密模式共用 Vault 请求流程，各自提供配置来源。
class SSEContext {
protected:
  // 具体上下文由调用方在栈上管理，密钥引擎只借用。
  virtual ~SSEContext(){};
public:
  // 选择本次加密模式使用的外部密钥服务。
  virtual const std::string & backend() = 0;
  // 提供 Vault 请求的基础地址。
  virtual const std::string & addr() = 0;
  // 决定是否需要从本地加载令牌。
  virtual const std::string & auth() = 0;
  // 非空时将请求限定到指定 Vault 命名空间。
  virtual const std::string & k_namespace() = 0;
  // 指定引擎挂载路径，也用于判断旧版兼容模式。
  virtual const std::string & prefix() = 0;
  // 返回引擎名称及可选参数，分派前再拆分。
  virtual const std::string & secret_engine() = 0;
  // 自定义服务端信任根路径。
  virtual const std::string & ssl_cacert() = 0;
  // 网关向 Vault 出示的客户端证书。
  virtual const std::string & ssl_clientcert() = 0;
  // 与客户端证书配套的私钥位置。
  virtual const std::string & ssl_clientkey() = 0;
  // 令牌模式下需要检查权限并读取的文件。
  virtual const std::string & token_file() = 0;
  // 决定出站请求是否验证 Vault 证书。
  virtual const bool verify_ssl() = 0;
};

// 为键值和 Transit 引擎共用认证、传输和密钥解码。
class VaultSecretEngine: public SecretEngine {

protected:
  // 创建 HTTP 收发器时使用的网关上下文。
  CephContext *cct;
  // 借用当前加密模式的配置，不能超出其作用域使用。
  SSEContext & kctx;

  // 检查令牌文件权限，成功返回去除尾部空白后的字节数。
  int load_token_from_file(const DoutPrefixProvider *dpp, std::string *vault_token)
  {

    int res = 0;
    std::string token_file = kctx.token_file();
    // 令牌模式缺少文件路径时直接拒绝，不回退到代理认证。
    if (token_file.empty()) {
      ldpp_dout(dpp, 0) << "ERROR: Vault token file not set in rgw_crypt_vault_token_file" << dendl;
      return -EINVAL;
    }
    ldpp_dout(dpp, 20) << "Vault token file: " << token_file << dendl;

    struct stat token_st;
    // 无法取得文件状态时统一报告文件不存在。
    if (stat(token_file.c_str(), &token_st) != 0) {
      ldpp_dout(dpp, 0) << "ERROR: Vault token file '" << token_file << "' not found  " << dendl;
      return -ENOENT;
    }

    // 禁止组写、组执行和其他用户的所有访问，仍允许组读。
    if (token_st.st_mode & (S_IWGRP | S_IXGRP | S_IRWXO)) {
      ldpp_dout(dpp, 0) << "ERROR: Vault token file '" << token_file << "' permissions are "
                    << "too open, the maximum allowed is 0740" << dendl;
      return -EACCES;
    }

    char buf[2048];
    // 最多读入两千零四十八字节，后续按实际读取长度处理。
    res = safe_read_file("", token_file.c_str(), buf, sizeof(buf));
    // 读取失败保留底层负错误码。
    if (res < 0) {
      if (-EACCES == res) {
        ldpp_dout(dpp, 0) << "ERROR: Permission denied reading Vault token file" << dendl;
      } else {
        ldpp_dout(dpp, 0) << "ERROR: Failed to read Vault token file with error " << res << dendl;
      }
      return res;
    }
    // drop trailing newlines
    // 去掉全部尾部空白，文件中的换行不会进入认证头。
    while (res && isspace(buf[res-1])) {
      --res;
    }
    // 复制有效部分后擦除整个栈缓冲。
    vault_token->assign(std::string{buf, static_cast<size_t>(res)});
    memset(buf, 0, sizeof(buf));
    ::ceph::crypto::zeroize_for_security(buf, sizeof(buf));
    return res;
  }

  // 按当前上下文组装 Vault 请求，响应体交给具体引擎解释。
  FORTEST_VIRTUAL
  int send_request(const DoutPrefixProvider *dpp, const char *method, std::string_view infix,
    std::string_view key_id,
    const std::string& postdata,
    optional_yield y,
    bufferlist &secret_bl)
  {
    int res;
    string vault_token = "";
    // 只有令牌认证模式主动读取文件。
    if (RGW_SSE_KMS_VAULT_AUTH_TOKEN == kctx.auth()){
      ldpp_dout(dpp, 20) << "Loading Vault Token from filesystem" << dendl;
      res = load_token_from_file(dpp, &vault_token);
      // 获取令牌失败时尚未向 Vault 发起请求。
      if (res < 0){
        return res;
      }
    }

    std::string secret_url = kctx.addr();
    // 缺少服务地址时不能只用后续路径构造请求。
    if (secret_url.empty()) {
      ldpp_dout(dpp, 0) << "ERROR: Vault address not set in rgw_crypt_vault_addr" << dendl;
      return -EINVAL;
    }

    // 依次追加挂载前缀、操作路径和目标标识。
    concat_url(secret_url, kctx.prefix());
    concat_url(secret_url, std::string(infix));
    concat_url(secret_url, std::string(key_id));

    // 由调用方提供响应缓冲，使上层能按操作解析返回内容。
    RGWHTTPTransceiver secret_req(cct, method, secret_url, &secret_bl);

    // 有请求体时同步设置字节长度和 JSON 媒体类型。
    if (postdata.length()) {
      secret_req.set_post_data(postdata);
      secret_req.set_send_length(postdata.length());
      secret_req.append_header("Content-Type", "application/json");
    }

    // 只有非空令牌才写入 Vault 认证头。
    if (!vault_token.empty()) {
      secret_req.append_header("X-Vault-Token", vault_token);
    }

    string vault_namespace = kctx.k_namespace();
    // 命名空间缺省时不覆盖服务端默认选择。
    if (!vault_namespace.empty()){
      ldpp_dout(dpp, 20) << "Vault Namespace: " << vault_namespace << dendl;
      secret_req.append_header("X-Vault-Namespace", vault_namespace);
    }

    // 使用当前加密模式的证书验证开关。
    secret_req.set_verify_ssl(kctx.verify_ssl());

    // 配置了自定义信任根才覆盖默认路径。
    if (!kctx.ssl_cacert().empty()) {
      secret_req.set_ca_path(kctx.ssl_cacert());
    }

    // 按需设置网关客户端证书。
    if (!kctx.ssl_clientcert().empty()) {
      secret_req.set_client_cert(kctx.ssl_clientcert());
    }
    // 私钥路径独立判断，未设置时不调用对应接口。
    if (!kctx.ssl_clientkey().empty()) {
      secret_req.set_client_key(kctx.ssl_clientkey());
    }

    // 将调用方的可选协程上下文传给 HTTP 收发流程。
    res = secret_req.process(dpp, y);

    // map 401 to EACCES instead of EPERM
    // 优先识别远端未授权响应，将其统一映射为访问被拒。
    if (secret_req.get_http_status() ==
        RGWHTTPTransceiver::HTTP_STATUS_UNAUTHORIZED) {
      ldpp_dout(dpp, 0) << "ERROR: Vault request failed authorization" << dendl;
      return -EACCES;
    }
    // 其他传输或请求错误原样向引擎返回。
    if (res < 0) {
      ldpp_dout(dpp, 0) << "ERROR: Request to Vault failed with error " << res << dendl;
      return res;
    }

    ldpp_dout(dpp, 20) << "Request to Vault returned " << res << " and HTTP status "
      << secret_req.get_http_status() << dendl;

    return res;
  }

  // 键值读取采用无请求体的 GET，标识直接跟在前缀后。
  int send_request(const DoutPrefixProvider *dpp, std::string_view key_id,
                   optional_yield y, bufferlist &secret_bl)
  {
    return send_request(dpp, "GET", "", key_id, string{}, y, secret_bl);
  }

  // 将响应中的 Base64 文本解码为可含零字节的实际密钥。
  int decode_secret(const DoutPrefixProvider *dpp, std::string encoded, std::string& actual_key){
    try {
      actual_key = from_base64(encoded);
    // 无法解码时以参数错误退出，长度由上层另验。
    } catch (std::exception&) {
      ldpp_dout(dpp, 0) << "ERROR: Failed to base64 decode key retrieved from Vault" << dendl;
      return -EINVAL;
    }
    // 成功后覆盖本函数持有的编码副本。
    memset(encoded.data(), 0, encoded.length());
    return 0;
  }

public:

  // 共用收发逻辑，保留调用方选择的配置上下文引用。
  VaultSecretEngine(CephContext *_c, SSEContext & _k) : cct(_c), kctx(_k) {
  }
};

// Transit 对新对象生成数据密钥，同时兼容按版本导出旧密钥。
class TransitSecretEngine: public VaultSecretEngine {
public:
  // 控制写入时是否走旧导出路径及导出地址如何拼接。
  int compat;
  // 新写入采用数据密钥接口。
  static const int COMPAT_NEW_ONLY = 0;
  // 同时兼容版本化标识读取和新式写入。
  static const int COMPAT_OLD_AND_NEW = 1;
  // 旧模式假定配置前缀已包含导出路径。
  static const int COMPAT_ONLY_OLD = 2;
  // 尚未指定时根据挂载前缀推断。
  static const int COMPAT_UNSET = -1;

private:
  // 保存解析出的引擎参数副本。
  EngineParmMap parms;

  // 从旧式标识最后一段提取版本号，供索引导出响应。
  int get_key_version(std::string_view key_id, string& version)
  {
    size_t pos = 0;

    pos = key_id.rfind("/");
    // 必须出现路径分隔符才检查其后的版本段。
    if (pos != std::string_view::npos){
      std::string_view token = key_id.substr(pos+1, key_id.length()-pos);
      // 非空且每个字符都是十进制数字才接受，保留原始文本。
      if (!token.empty() && token.find_first_not_of("0123456789") == std::string_view::npos){
        version.assign(std::string(token));
        return 0;
      }
    }
    // 缺少版本或格式无效时让导出调用方拒绝请求。
    return -1;
  }

public:
  // 先读取显式兼容参数，再为未指定模式的配置推断默认值。
  TransitSecretEngine(CephContext *cct, SSEContext & kctx, EngineParmMap parms): VaultSecretEngine(cct, kctx), parms(parms) {
    compat = COMPAT_UNSET;
    // 遍历配置项，仅识别兼容模式参数。
    for (auto& e: parms) {
      if (e.first == "compat") {
	// 单独写出参数名且没有值时启用混合模式。
	if (e.second.empty()) {
	  compat = COMPAT_OLD_AND_NEW;
	} else {
	  size_t ep;

	  // 按整数前缀解析，尾部多余字符只记录警告。
	  compat = std::stoi(e.second, &ep);
	  if (ep != e.second.length()) {
	    lderr(cct) << "warning: vault transit secrets engine : compat="
	      << e.second << " trailing junk? (ignored)" << dendl;
	  }
	}
	continue;
      }
      lderr(cct) << "ERROR: vault transit secrets engine : parameter "
	<< e.first << "=" << e.second << " ignored" << dendl;
    }
    // 未设置兼容值时才依据前缀选择新旧路径。
    if (compat == COMPAT_UNSET) {
      std::string_view v { kctx.prefix() };
      // 前缀已指向导出接口时按旧式处理，避免重复拼接。
      if (string_ends_maybe_slash(v,"/export/encryption-key")) {
	compat = COMPAT_ONLY_OLD;
      } else {
	compat = COMPAT_NEW_ONLY;
      }
    }
  }

  // 按指定版本读取导出的密钥，结果由版本字符串精确定位。
  int get_key(const DoutPrefixProvider *dpp, std::string_view key_id,
              optional_yield y, std::string& actual_key) override
  {
    ZeroPoolDocument d;
    ZeroPoolValue *v;
    string version;
    bufferlist secret_bl;

    // 标识没有合法版本段时不发送导出请求。
    if (get_key_version(key_id, version) < 0){
      ldpp_dout(dpp, 20) << "Missing or invalid key version" << dendl;
      return -EINVAL;
    }

    // 旧式前缀已带导出路径，其他模式需要额外追加。
    int res = send_request(dpp, "GET", compat == COMPAT_ONLY_OLD ? "" : "/export/encryption-key",
                           key_id, string{}, y, secret_bl);
    // 请求失败直接返回，不尝试解析错误响应。
    if (res < 0) {
      return res;
    }

    ldpp_dout(dpp, 20) << "Parse response into JSON Object" << dendl;

    // 为字符串流补结束符，再把响应解析到清零池文档。
    secret_bl.append('\0');
    rapidjson::StringStream isw(secret_bl.c_str());
    d.ParseStream<>(isw);

    // 无法解析时返回参数错误，不继续索引字段。
    if (d.HasParseError()) {
      ldpp_dout(dpp, 0) << "ERROR: Failed to parse JSON response from Vault: "
	 << rapidjson::GetParseError_En(d.GetParseError()) << dendl;
      return -EINVAL;
    }
    // 解析成功后清空原始响应，后续只访问文档副本。
    secret_bl.zero();

    // 从根对象依次进入数据、密钥集合和请求版本。
    const char *elements[] = {"data", "keys", version.c_str()};
    v = &d;
    // 每轮将当前节点推进到下一级，缺少路径时停止。
    for (auto &elem: elements) {
      // 中间节点必须是对象，才能继续按名称查找。
      if (!v->IsObject()) {
	v = nullptr;
	break;
      }
      auto endr { v->MemberEnd() };
      auto itr { v->FindMember(elem) };
      // 版本或上级字段不存在时清空候选指针。
      if (itr == endr) {
	v = nullptr;
	break;
      }
      v = &itr->value;
    }
    // 最终节点必须是可解码的字符串。
    if (!v || !v->IsString()) {
      ldpp_dout(dpp, 0) << "ERROR: Key not found in JSON response from Vault using Transit Engine" << dendl;
      return -EINVAL;
    }
    // 将指定版本的密钥文本转成二进制输出。
    return decode_secret(dpp, v->GetString(), actual_key);
  }

  // 为新对象准备数据密钥，把可供日后恢复的密文留在待写属性中。
  int make_actual_key(const DoutPrefixProvider *dpp, map<string, bufferlist>& attrs,
                      optional_yield y, std::string& actual_key)
  {
    // 从上游已填好的加密属性读取主密钥标识。
    std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
    // 仅旧模式直接按版本导出，不生成封装后的数据密钥。
    if (compat == COMPAT_ONLY_OLD) {
      return get_key(dpp, key_id, y, actual_key);
    }
    // 新式写入不接受带路径分隔符的密钥标识。
    if (key_id.find("/") != std::string::npos) {
      ldpp_dout(dpp, 0) << "sorry, can't allow / in keyid" << dendl;
      return -EINVAL;
    }
/*
	data: {context }
	post to prefix + /datakey/plaintext/ + key_id
	jq: .data.plaintext	-> key
	jq: .data.ciphertext	-> (to-be) named attribute
    return decode_secret(json_obj, actual_key)
*/
    // 使用请求准备阶段保存的加密上下文，读回时须再次提供。
    std::string context = get_str_attribute(attrs, RGW_ATTR_CRYPT_CONTEXT);
    ZeroPoolDocument d { rapidjson::kObjectType };
    auto &allocator { d.GetAllocator() };
    bufferlist secret_bl;

    // 将上下文作为 JSON 字符串加入生成请求。
    add_name_val_to_obj("context", context, d, allocator);
    rapidjson::StringBuffer buf;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buf);
    // 序列化失败时尚未向 Vault 请求新密钥。
    if (!d.Accept(writer)) {
      ldpp_dout(dpp, 0) << "ERROR: can't make json for vault" << dendl;
      return -EINVAL;
    }
    std::string post_data { buf.GetString() };

    // 请求同时返回可立即使用的明文和可保存的封装密文。
    int res = send_request(dpp, "POST", "/datakey/plaintext/", key_id,
                           post_data, y, secret_bl);
    // 远端调用失败直接传回，不尝试改用旧接口。
    if (res < 0) {
      ldpp_dout(dpp, 0) << "ERROR: Failed to send request to Vault, res: "
                        << res << " response: " << string_view(secret_bl.c_str(), secret_bl.length()) << dendl;
      return res;
    }

    ldpp_dout(dpp, 20) << "Parse response into JSON Object" << dendl;

    // 补齐字符串结束符，复用请求文档解析响应。
    secret_bl.append('\0');
    rapidjson::StringStream isw(secret_bl.c_str());
    d.SetNull();
    d.ParseStream<>(isw);

    // 语法错误使本次生成结果不可用。
    if (d.HasParseError()) {
      ldpp_dout(dpp, 0) << "ERROR: Failed to parse JSON response from Vault: "
	 << rapidjson::GetParseError_En(d.GetParseError()) << dendl;
      return -EINVAL;
    }
    // 解析成功后清空含明文的原始响应缓冲。
    secret_bl.zero();

    // 先要求根节点为对象，才能查找数据成员。
    if (!d.IsObject()) {
      ldpp_dout(dpp, 0) << "ERROR: response from Vault is not an object" << dendl;
      return -EINVAL;
    }
    {
      auto data_itr { d.FindMember("data") };
      // 缺少数据节点时无法取得成对的明文与密文。
      if (data_itr == d.MemberEnd()) {
	ldpp_dout(dpp, 0) << "ERROR: no .data in response from Vault" << dendl;
        return -EINVAL;
      }
      // 按 Vault 响应约定将数据成员作为对象查找两个字段。
      auto ciphertext_itr { data_itr->value.FindMember("ciphertext") };
      auto plaintext_itr { data_itr->value.FindMember("plaintext") };
      // 缺少密文时，即使有明文也不能为后续读取保存恢复材料。
      if (ciphertext_itr == data_itr->value.MemberEnd()) {
	ldpp_dout(dpp, 0) << "ERROR: no .data.ciphertext in response from Vault" << dendl;
	return -EINVAL;
      }
      // 没有明文则本次写入无法建立加密器。
      if (plaintext_itr == data_itr->value.MemberEnd()) {
	ldpp_dout(dpp, 0) << "ERROR: no .data.plaintext in response from Vault" << dendl;
	return -EINVAL;
      }
      auto &ciphertext_v { ciphertext_itr->value };
      auto &plaintext_v { plaintext_itr->value };
      // 密文必须能按字符串写入对象属性。
      if (!ciphertext_v.IsString()) {
	ldpp_dout(dpp, 0) << "ERROR: .data.ciphertext not a string in response from Vault" << dendl;
	return -EINVAL;
      }
      // 明文必须是可供 Base64 解码的文本。
      if (!plaintext_v.IsString()) {
	ldpp_dout(dpp, 0) << "ERROR: .data.plaintext not a string in response from Vault" << dendl;
	return -EINVAL;
      }
      // 先修改内存属性，后面的解码仍可能失败，此处没有提交对象。
      set_attr(attrs, RGW_ATTR_CRYPT_DATAKEY, ciphertext_v.GetString());
      // 只把解码后的明文返回给加密调用方。
      return decode_secret(dpp, plaintext_v.GetString(), actual_key);
    }
  }

  // 从对象属性恢复原有密钥，不能为读取重新生成一把。
  int reconstitute_actual_key(const DoutPrefixProvider *dpp, const map<string, bufferlist>& attrs,
                              optional_yield y, std::string& actual_key)
  {
    std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
    // 取出写入阶段保存的封装数据密钥。
    std::string wrapped_key = get_str_attribute(attrs, RGW_ATTR_CRYPT_DATAKEY);
    // 旧模式或标识含斜杠时转向版本导出，随后还要验证版本段。
    if (compat == COMPAT_ONLY_OLD || key_id.rfind("/") != std::string::npos) {
      return get_key(dpp, key_id, y, actual_key);
    }
/*
	.data.ciphertext <- (to-be) named attribute
	data: {context ciphertext}
	post to prefix + /decrypt/ + key_id
	jq: .data.plaintext
    return decode_secret(json_obj, actual_key)
*/
    // 解封使用对象保存的原始加密上下文。
    std::string context = get_str_attribute(attrs, RGW_ATTR_CRYPT_CONTEXT);
    ZeroPoolDocument d { rapidjson::kObjectType };
    auto &allocator { d.GetAllocator() };
    bufferlist secret_bl;

    // 上下文和封装密文必须一起提交给解密接口。
    add_name_val_to_obj("context", context, d, allocator);
    add_name_val_to_obj("ciphertext", wrapped_key, d, allocator);
    rapidjson::StringBuffer buf;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buf);
    // 请求体无法序列化时直接返回参数错误。
    if (!d.Accept(writer)) {
      ldpp_dout(dpp, 0) << "ERROR: can't make json for vault" << dendl;
      return -EINVAL;
    }
    std::string post_data { buf.GetString() };

    // 用主密钥标识选择解封路径，响应应包含原数据密钥的明文。
    int res = send_request(dpp, "POST", "/decrypt/", key_id,
                           post_data, y, secret_bl);
    // 解封失败不回退到生成接口，避免拿新密钥读取旧对象。
    if (res < 0) {
      ldpp_dout(dpp, 0) << "ERROR: Failed to send request to Vault for decrypt, res: "
                        << res << " response: " << string_view(secret_bl.c_str(), secret_bl.length()) << dendl;
      return res;
    }

    ldpp_dout(dpp, 20) << "Parse response into JSON Object" << dendl;

    // 重新使用文档存储响应，后续不再需要原请求节点。
    secret_bl.append('\0');
    rapidjson::StringStream isw(secret_bl.c_str());
    d.SetNull();
    d.ParseStream<>(isw);

    // 无法解析时保留失败结果，不读取输出字段。
    if (d.HasParseError()) {
      ldpp_dout(dpp, 0) << "ERROR: Failed to parse JSON response from Vault: "
	 << rapidjson::GetParseError_En(d.GetParseError()) << dendl;
      return -EINVAL;
    }
    // 解析成功后覆盖原始解封响应。
    secret_bl.zero();

    // 根节点类型不匹配时拒绝按成员访问。
    if (!d.IsObject()) {
      ldpp_dout(dpp, 0) << "ERROR: response from Vault is not an object" << dendl;
      return -EINVAL;
    }
    {
      auto data_itr { d.FindMember("data") };
      // 没有数据成员就无法定位明文。
      if (data_itr == d.MemberEnd()) {
	ldpp_dout(dpp, 0) << "ERROR: no .data in response from Vault" << dendl;
        return -EINVAL;
      }
      auto plaintext_itr { data_itr->value.FindMember("plaintext") };
      // 解封只要求返回明文，无需再次保存密文。
      if (plaintext_itr == data_itr->value.MemberEnd()) {
	ldpp_dout(dpp, 0) << "ERROR: no .data.plaintext in response from Vault" << dendl;
	return -EINVAL;
      }
      auto &plaintext_v { plaintext_itr->value };
      // 仅允许字符串形式的编码密钥进入解码器。
      if (!plaintext_v.IsString()) {
	ldpp_dout(dpp, 0) << "ERROR: .data.plaintext not a string in response from Vault" << dendl;
	return -EINVAL;
      }
      // 将恢复的原始字节交回对象解密流程。
      return decode_secret(dpp, plaintext_v.GetString(), actual_key);
    }
  }

  // 按桶密钥名称创建支持上下文派生的 Transit 密钥。
  int create_bucket_key(const DoutPrefixProvider *dpp,
                        const std::string& key_name, optional_yield y)
  {
/*
	.data.ciphertext <- (to-be) named attribute
	data: {"type": "chacha20-poly1305", "derived": true}
	post to prefix + key_name
	empty output.
*/
    ZeroPoolDocument d { rapidjson::kObjectType };
    auto &allocator { d.GetAllocator() };
    bufferlist dummy_bl;
    std::string chacha20_poly1305 { "chacha20-poly1305" };

    // 此处选择的是 Vault 桶密钥类型，对象数据的加密算法由上层选择。
    add_name_val_to_obj("type", chacha20_poly1305, d, allocator);
    // 设置派生开关以便数据密钥请求携带上下文。
    add_name_val_to_obj("derived", true, d, allocator);
    rapidjson::StringBuffer buf;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buf);
    // 请求体生成失败时不触发远端创建。
    if (!d.Accept(writer)) {
      ldpp_dout(dpp, 0) << "ERROR: can't make json for vault" << dendl;
      return -EINVAL;
    }
    std::string post_data { buf.GetString() };

    // 在密钥管理路径创建指定名称的密钥，调用方另行保存名称。
    int res = send_request(dpp, "POST", "/keys/", key_name,
                           post_data, y, dummy_bl);
    // 创建失败直接上报，成功时不从响应体提取明文。
    if (res < 0) {
      ldpp_dout(dpp, 0) << "ERROR: key creation failed by Vault, ret: "
        << res << " response: "
        << std::string_view(dummy_bl.c_str(), dummy_bl.length())
        << dendl;
      return res;
    }
    return 0;
  }

  // 删除桶密钥分两次请求，先允许删除再删除密钥本身。
  int delete_bucket_key(const DoutPrefixProvider *dpp,
                        const std::string& key_name, optional_yield y)
  {
/*
	/keys/<keyname>/config
	data: {"deletion_allowed": true}
	post to prefix + key_name
	empty output.
*/
    ZeroPoolDocument d { rapidjson::kObjectType };
    auto &allocator { d.GetAllocator() };
    bufferlist dummy_bl;
    std::ostringstream path_temp;
    path_temp << "/keys/";
    path_temp << key_name;
    // 先保存密钥资源路径，再追加配置后缀得到另一个目标。
    std::string delete_path { path_temp.str() };
    path_temp << "/config";
    std::string config_path { path_temp.str() };

    // 生成允许删除的布尔配置项。
    add_name_val_to_obj("deletion_allowed", true, d, allocator);
    rapidjson::StringBuffer buf;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buf);
    // 配置序列化失败时两个远端操作均未执行。
    if (!d.Accept(writer)) {
      ldpp_dout(dpp, 0) << "ERROR: can't make json for vault" << dendl;
      return -EINVAL;
    }
    std::string post_data { buf.GetString() };

    // 修改指定密钥的删除许可，成功后才能进入第二步。
    int res = send_request(dpp, "POST", "", config_path,
                           post_data, y, dummy_bl);
    // 修改失败时停止，不再尝试删除。
    if (res < 0) {
      ldpp_dout(dpp, 0) << "ERROR: unexpected response from Vault marking key to delete, ret: "
        << res << " response: "
        << std::string_view(dummy_bl.c_str(), dummy_bl.length())
        << dendl;
      return res;
    }

    // 对密钥本身发出无请求体的删除请求。
    res = send_request(dpp, "DELETE", "", delete_path,
                       string{}, y, dummy_bl);
    // 第二步失败时向上返回错误，此处没有撤销先前的许可变更。
    if (res < 0) {
      ldpp_dout(dpp, 0) << "ERROR: unexpected response from Vault deleting key, ret: "
        << res << " response: "
        << std::string_view(dummy_bl.c_str(), dummy_bl.length())
        << dendl;
      return res;
    }
    return 0;
  }
};

// 键值引擎直接读取指定标识下的密钥，不生成对象专属密文。
class KvSecretEngine: public VaultSecretEngine {

public:

  // 使用共用的 Vault 配置，额外引擎参数只记录后忽略。
  KvSecretEngine(CephContext *cct, SSEContext & kctx, EngineParmMap parms): VaultSecretEngine(cct, kctx){
    if (!parms.empty()) {
      lderr(cct) << "ERROR: vault kv secrets engine takes no parameters (ignoring them)" << dendl;
    }
  }

  // 具体请求的临时文档和缓冲在取钥函数内释放。
  virtual ~KvSecretEngine(){}

  // 按键值引擎响应的两层数据结构提取密钥文本。
  int get_key(const DoutPrefixProvider *dpp, std::string_view key_id,
              optional_yield y, std::string& actual_key) override {
    ZeroPoolDocument d;
    ZeroPoolValue *v;
    bufferlist secret_bl;

    // 通过共用 GET 入口读取目标标识的值。
    int res = send_request(dpp, key_id, y, secret_bl);
    // 请求失败直接保留原错误，跳过 JSON 解析。
    if (res < 0) {
      return res;
    }

    ldpp_dout(dpp, 20) << "Parse response into JSON Object" << dendl;

    // 将连续响应补成以零结尾的输入流。
    secret_bl.append('\0');
    rapidjson::StringStream isw(secret_bl.c_str());
    d.ParseStream<>(isw);

    // 响应不是合法 JSON 时拒绝本次取钥。
    if (d.HasParseError()) {
      ldpp_dout(dpp, 0) << "ERROR: Failed to parse JSON response from Vault: "
	 << rapidjson::GetParseError_En(d.GetParseError()) << dendl;
      return -EINVAL;
    }
    // 文档已拥有字段副本，清空原始响应。
    secret_bl.zero();

    // 按固定路径依次查找外层数据、内层数据和密钥字段。
    static const char *elements[] = {"data", "data", "key"};
    v = &d;
    // 每轮在上一轮取得的节点内继续查找。
    for (auto &elem: elements) {
      // 路径中途遇到非对象时停止下钻。
      if (!v->IsObject()) {
	v = nullptr;
	break;
      }
      auto endr { v->MemberEnd() };
      auto itr { v->FindMember(elem) };
      // 任一字段缺失都使整条路径无效。
      if (itr == endr) {
	v = nullptr;
	break;
      }
      v = &itr->value;
    }
    // 路径完整且末端为字符串才有可解码的材料。
    if (!v || !v->IsString()) {
      ldpp_dout(dpp, 0) << "ERROR: Key not found in JSON response from Vault using KV Engine" << dendl;
      return -EINVAL;
    }
    // 输出解码后的二进制密钥，实际长度由加解密准备阶段核对。
    return decode_secret(dpp, v->GetString(), actual_key);
  }

};

class KmipSecretEngine;
// 单次取钥依次完成名称展开、唯一定位和读取，保留前一步错误。
class KmipGetTheKey {
private:
	// 从网关配置读取名称模板并构造收发请求。
	CephContext *cct;
	// 先存放展开后的名称，唯一命中后改存协议标识。
	std::string work;
	// 查找失败后阻止下一步误用名称发起获取。
	bool failed = false;
	// 记录最近一次协议结果或本地命中数检查错误。
	int ret;
protected:
	// 每次调用创建独立的取钥状态。
	KmipGetTheKey(CephContext *cct) : cct(cct) {}
	// 将对象属性里的标识展开为服务端名称。
	KmipGetTheKey& keyid_to_keyname(std::string_view key_id);
	// 仅接受恰好一个查找结果。
	KmipGetTheKey& get_uniqueid_for_keyname(const DoutPrefixProvider* dpp, optional_yield y);
	// 使用选出的唯一标识读取密钥，保留此前定位失败的错误码。
	int get_key_for_uniqueid(const DoutPrefixProvider* dpp, optional_yield y, std::string &);
	// 只向适配引擎开放分阶段调用接口。
	friend KmipSecretEngine;
};

// 从配置模板构造 KMIP 查找名称。
KmipGetTheKey&
KmipGetTheKey::keyid_to_keyname(std::string_view key_id)
{
	work = cct->_conf->rgw_crypt_kmip_kms_key_template;
	std::string keyword = "$keyid";
	std::string replacement = std::string(key_id);
	size_t pos = 0;
	// 模板为空时直接使用调用方提供的标识。
	if (work.length() == 0) {
		work = std::move(replacement);
	} else {
		// 遍历模板中尚未处理的部分，替换每个占位符。
		while (pos < work.length()) {
			pos = work.find(keyword, pos);
			// 没有剩余占位符时保留其余文本。
			if (pos == std::string::npos) break;
			work.replace(pos, keyword.length(), replacement);
			// 跳过刚插入的内容，不递归展开标识本身。
			pos += key_id.length();
		}
	}
	return *this;
}

// 按名称向 KMIP 查询候选对象，消除同名歧义后才允许取钥。
KmipGetTheKey&
KmipGetTheKey::get_uniqueid_for_keyname(const DoutPrefixProvider* dpp,
                                        optional_yield y)
{
	// 创建仅负责查找的收发对象，结果列表由它管理。
	RGWKMIPTransceiver secret_req(cct, RGWKMIPTransceiver::LOCATE);

	// 请求期间借用工作字符串，等待结束前不能覆盖名称。
	secret_req.name = work.data();
	// 入队后阻塞等待查找结果，负值会阻断下一阶段。
	ret = secret_req.process(dpp, y);
	if (ret < 0) {
		failed = true;
	// 查询本身成功但零命中时报告密钥不存在。
	} else if (!secret_req.outlist->string_count) {
		ret = -ENOENT;
		lderr(cct) << "error: locate returned no results for "
			<< secret_req.name << dendl;
		failed = true;
	// 多个同名对象无法唯一选择，拒绝任取首项。
	} else if (secret_req.outlist->string_count != 1) {
		ret = -EINVAL;
		lderr(cct) << "error: locate found "
			<< secret_req.outlist->string_count
			<< " results for " << secret_req.name << dendl;
		failed = true;
	} else {
		// 在查找对象析构前复制唯一标识，供下一次独立请求使用。
		work = std::string(secret_req.outlist->strings[0]);
	}
	return *this;
}

// 按协议标识取得原始密钥字节并转给调用者。
int
KmipGetTheKey::get_key_for_uniqueid(const DoutPrefixProvider* dpp,
                                    optional_yield y, std::string& actual_key)
{
	// 定位失败时直接交回保存的错误，不再发送获取请求。
	if (failed) return ret;
	// 使用新的收发对象，避免沿用查找阶段的完成状态。
	RGWKMIPTransceiver secret_req(cct, RGWKMIPTransceiver::GET);
	// 将已复制的唯一标识作为获取条件。
	secret_req.unique_id = work.data();
	// 等待工作线程校验对称密钥类型及原始编码格式。
	ret = secret_req.process(dpp, y);
	// 获取失败不读取输出缓冲。
	if (ret < 0) {
		failed = true;
	} else {
		// 按实际字节数复制，局部请求析构后会擦除其原始副本。
		actual_key = std::string((char*)(secret_req.outkey->data),
			secret_req.outkey->keylen);
	}
	return ret;
}

// 将按标识取钥接口适配为 KMIP 的查找和获取两步操作。
class KmipSecretEngine: public SecretEngine {

protected:
  // 借用网关上下文，供每次新建取钥状态使用。
  CephContext *cct;

public:

  // 引擎本身不持有连接，实际句柄由工作线程管理。
  KmipSecretEngine(CephContext *cct) {
    this->cct = cct;
  }

  // 调用者只接收最终密钥或最先阻断流程的错误。
  int get_key(const DoutPrefixProvider *dpp, std::string_view key_id,
              optional_yield y, std::string& actual_key) override
  {
	int r;
	// 先展开名称并取得唯一标识，再用该标识取回二进制材料。
	r = KmipGetTheKey{cct}
		.keyid_to_keyname(key_id)
		.get_uniqueid_for_keyname(dpp, y)
		.get_key_for_uniqueid(dpp, y, actual_key);
	return r;
  }
};

static int get_actual_key_from_conf(const DoutPrefixProvider* dpp,
                                    std::string_view key_id,
                                    std::string_view key_selector,
                                    std::string& actual_key)
{
  int res = 0;

  CephContext* cct = dpp->get_cct();
  static map<string,string> str_map = get_str_map(
      cct->_conf->rgw_crypt_s3_kms_encryption_keys);

  map<string, string>::iterator it = str_map.find(std::string(key_id));
  if (it == str_map.end())
    return -EINVAL;

  std::string master_key;
  try {
    master_key = from_base64((*it).second);
  } catch (std::exception&) {
    ldpp_dout(dpp, 5) << "ERROR: get_actual_key_from_conf invalid encryption key id "
                  << "which contains character that is not base64 encoded."
                  << dendl;
    return -EINVAL;
  }

  if (master_key.length() == AES_256_KEYSIZE) {
    uint8_t _actual_key[AES_256_KEYSIZE];
    if (AES_256_ECB_encrypt(dpp, cct,
        reinterpret_cast<const uint8_t*>(master_key.c_str()), AES_256_KEYSIZE,
        reinterpret_cast<const uint8_t*>(key_selector.data()),
        _actual_key, AES_256_KEYSIZE)) {
      actual_key = std::string((char*)&_actual_key[0], AES_256_KEYSIZE);
    } else {
      res = -EIO;
    }
    ::ceph::crypto::zeroize_for_security(_actual_key, sizeof(_actual_key));
  } else {
    ldpp_dout(dpp, 20) << "Wrong size for key=" << key_id << dendl;
    res = -EIO;
  }

  return res;
}

// 使用 Keystone 提供的服务令牌请求 Barbican 的原始密钥载荷。
static int request_key_from_barbican(const DoutPrefixProvider *dpp,
                                     std::string_view key_id,
                                     const std::string& barbican_token,
                                     optional_yield y,
                                     std::string& actual_key) {
  // 先校验标识分组格式再把它加入请求路径。
  if (!validate_barbican_key_id(key_id)) {
    return -EINVAL;
  }

  int res;

  CephContext* cct = dpp->get_cct();
  std::string secret_url = cct->_conf->rgw_barbican_url;
  // 未配置基础地址时不发出请求。
  if (secret_url.empty()) {
    ldpp_dout(dpp, 0) << "ERROR: conf rgw_barbican_url is not set" << dendl;
    return -EINVAL;
  }
  // 定位到指定秘密的载荷子资源，避免获取元数据文档。
  concat_url(secret_url, "/v1/secrets/");
  concat_url(secret_url, std::string(key_id));
  concat_url(secret_url, "/payload");

  bufferlist secret_bl;
  // 通过 GET 接收二进制响应，附带服务认证令牌。
  RGWHTTPTransceiver secret_req(cct, "GET", secret_url, &secret_bl);
  secret_req.append_header("Accept", "application/octet-stream");
  secret_req.append_header("X-Auth-Token", barbican_token);

  // 将可选协程上下文传给 HTTP 请求执行器。
  res = secret_req.process(dpp, y);
  // map 401 to EACCES instead of EPERM
  // 未授权响应优先映射为访问被拒。
  if (secret_req.get_http_status() ==
      RGWHTTPTransceiver::HTTP_STATUS_UNAUTHORIZED) {
    return -EACCES;
  }
  // 其他请求错误保持底层返回值。
  if (res < 0) {
    return res;
  }

  // 只有成功状态且载荷正好是三十二字节才接受。
  if (secret_req.get_http_status() >=200 &&
      secret_req.get_http_status() < 300 &&
      secret_bl.length() == AES_256_KEYSIZE) {
    // 按完整长度复制二进制密钥，随后清空响应缓冲。
    actual_key.assign(secret_bl.c_str(), secret_bl.length());
    secret_bl.zero();
    } else {
      // 状态或密钥长度不符合约定时统一报告访问失败。
      res = -EACCES;
    }
  return res;
}

// 为访问 Barbican 取得服务身份，再以此身份读取目标密钥。
static int get_actual_key_from_barbican(const DoutPrefixProvider *dpp,
                                        std::string_view key_id,
                                        optional_yield y,
                                        std::string& actual_key)
{
  int res = 0;
  std::string token;

  // 获取服务令牌失败时本层统一返回参数错误。
  if (rgw::keystone::Service::get_keystone_barbican_token(dpp, y, token) < 0) {
    ldpp_dout(dpp, 5) << "Failed to retrieve token for Barbican" << dendl;
    return -EINVAL;
  }

  // 将取钥阶段的实际返回码传回后端分派入口。
  res = request_key_from_barbican(dpp, key_id, token, y, actual_key);
  if (res != 0) {
    ldpp_dout(dpp, 5) << "Failed to retrieve secret from Barbican:" << key_id << dendl;
  }
  return res;
}


// 从配置字符串中拆出引擎名及按名称索引的参数。
std::string config_to_engine_and_parms(CephContext *cct,
    const char* which,
    std::string& secret_engine_str,
    EngineParmMap& secret_engine_parms)
{
  std::ostringstream oss;
  std::vector<std::string> secret_engine_v;
  std::string secret_engine;

  // 先按空格分词，后续遍历的是展开配置元变量之前的分词结果。
  get_str_vec(secret_engine_str, " ", secret_engine_v);

  // 对原字符串执行配置展开，展开消息只用于报告。
  cct->_conf.early_expand_meta(secret_engine_str, &oss);
  auto meta_errors {oss.str()};
  if (meta_errors.length()) {
    meta_errors.erase(meta_errors.find_last_not_of("\n")+1);
    lderr(cct) << "ERROR: while expanding " << which << ": "
	<< meta_errors << dendl;
  }
  // 按出现顺序处理各段，首个非空名称确定引擎。
  for (auto& e: secret_engine_v) {
    if (!secret_engine.length()) {
      secret_engine = std::move(e);
      continue;
    }
    // 其余各段只按第一个等号切分，保留值中的其他等号。
    auto p { e.find('=') };
    // 无等号时保留空值供兼容模式识别。
    if (p == std::string::npos) {
      secret_engine_parms.emplace(std::move(e), "");
      continue;
    }
    std::string key{ e.substr(0,p) };
    std::string val{ e.substr(p+1) };
    // 插入已有参数名不会覆盖先前记录的值。
    secret_engine_parms.emplace(std::move(key), std::move(val));
  }
  return secret_engine;
}


// 根据当前加密模式提供的 Vault 配置选择密钥引擎和读写操作。
static int get_actual_key_from_vault(const DoutPrefixProvider *dpp,
                                     SSEContext & kctx,
                                     map<string, bufferlist>& attrs,
                                     optional_yield y,
                                     std::string& actual_key, bool make_it)
{
  CephContext* cct = dpp->get_cct();
  std::string secret_engine_str = kctx.secret_engine();
  EngineParmMap secret_engine_parms;
  // 分离引擎名称与参数，避免把兼容选项当作名称的一部分。
  auto secret_engine { config_to_engine_and_parms(
    cct, "rgw_crypt_vault_secret_engine",
    secret_engine_str, secret_engine_parms) };
  ldpp_dout(dpp, 20) << "Vault authentication method: " << kctx.auth() << dendl;
  ldpp_dout(dpp, 20) << "Vault Secrets Engine: " << secret_engine << dendl;

  // 键值引擎读写均按对象属性中的标识读取已有密钥。
  if (RGW_SSE_KMS_VAULT_SE_KV == secret_engine){
    std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
    KvSecretEngine engine(cct, kctx, std::move(secret_engine_parms));
    // 直接返回键值查询结果，不增加封装密钥属性。
    return engine.get_key(dpp, key_id, y, actual_key);
  }
  // Transit 需要根据兼容配置和读写方向选择具体接口。
  else if (RGW_SSE_KMS_VAULT_SE_TRANSIT == secret_engine){
    TransitSecretEngine engine(cct, kctx, std::move(secret_engine_parms));
    std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
    // 写入可生成新数据密钥，读取只能恢复已有密钥。
    return make_it
	? engine.make_actual_key(dpp, attrs, y, actual_key)
	: engine.reconstitute_actual_key(dpp, attrs, y, actual_key);
  }
  else {
    ldpp_dout(dpp, 0) << "Missing or invalid secret engine" << dendl;
    // 未识别引擎时拒绝取钥，不隐式改用其他后端。
    return -EINVAL;
  }
}


// 写对象时允许 Transit 生成新密钥并更新待写属性。
static int make_actual_key_from_vault(const DoutPrefixProvider *dpp,
                                     SSEContext & kctx,
                                     map<string, bufferlist>& attrs,
                                     optional_yield y,
                                     std::string& actual_key)
{
  return get_actual_key_from_vault(dpp, kctx, attrs, y, actual_key, true);
}


// 读对象时选择恢复分支，沿用已保存的封装密文和上下文。
static int reconstitute_actual_key_from_vault(const DoutPrefixProvider *dpp,
                                              SSEContext & kctx,
                                              map<string, bufferlist>& attrs,
                                              optional_yield y,
                                              std::string& actual_key)
{
  return get_actual_key_from_vault(dpp, kctx, attrs, y, actual_key, false);
}


// 将后端分派传入的密钥标识转交给 KMIP 适配器。
static int get_actual_key_from_kmip(const DoutPrefixProvider *dpp,
                                    std::string_view key_id,
                                    optional_yield y,
                                    std::string& actual_key)
{
  // 当前固定为键值方式，没有从用户配置解析其他 KMIP 引擎。
  std::string secret_engine = RGW_SSE_KMS_KMIP_SE_KV;

  if (RGW_SSE_KMS_KMIP_SE_KV == secret_engine){
    KmipSecretEngine engine(dpp->get_cct());
    // 由引擎完成名称定位及二进制密钥获取。
    return engine.get_key(dpp, key_id, y, actual_key);
  }
  else{
    ldpp_dout(dpp, 0) << "Missing or invalid secret engine" << dendl;
    return -EINVAL;
  }
}
// 将 SSE-KMS 的后端和 Vault 配置映射到共用接口。
class KMSContext : public SSEContext {
  // 所有配置引用均来自同一网关上下文。
  CephContext *cct;
public:
  // 按请求借用配置，避免复制整套服务参数。
  KMSContext(CephContext*_cct) : cct{_cct} {};
  // 结束配置视图的寿命，网关上下文仍归调用方。
  ~KMSContext() override {};
  // 根据 SSE-KMS 后端选择 Barbican、Vault 或 KMIP 等分支。
  const std::string & backend() override {
    return cct->_conf->rgw_crypt_s3_kms_backend;
  };
  // 返回 SSE-KMS 的 Vault 服务地址。
  const std::string & addr() override {
    return cct->_conf->rgw_crypt_vault_addr;
  };
  // 选择 SSE-KMS 访问 Vault 时的令牌来源。
  const std::string & auth() override {
    return cct->_conf->rgw_crypt_vault_auth;
  };
  // 提供密钥请求使用的 Vault 命名空间。
  const std::string & k_namespace() override {
    return cct->_conf->rgw_crypt_vault_namespace;
  };
  // 取出普通 KMS 挂载前缀供拼接操作路径。
  const std::string & prefix() override {
    return cct->_conf->rgw_crypt_vault_prefix;
  };
  // 返回未经分词的引擎配置，可能包含兼容参数。
  const std::string & secret_engine() override {
    return cct->_conf->rgw_crypt_vault_secret_engine;
  };
  // 指定验证 KMS 服务证书的信任根。
  const std::string & ssl_cacert() override {
    return cct->_conf->rgw_crypt_vault_ssl_cacert;
  };
  // 取出向 KMS 出示的客户端证书路径。
  const std::string & ssl_clientcert() override {
    return cct->_conf->rgw_crypt_vault_ssl_clientcert;
  };
  // 取出 KMS 客户端证书对应的私钥路径。
  const std::string & ssl_clientkey() override {
    return cct->_conf->rgw_crypt_vault_ssl_clientkey;
  };
  // 令牌认证读取普通 Vault 令牌文件。
  const std::string & token_file() override {
    return cct->_conf->rgw_crypt_vault_token_file;
  };
  // 将普通 Vault 的证书校验策略传给 HTTP 层。
  const bool verify_ssl() override {
    return cct->_conf->rgw_crypt_vault_verify_ssl;
  };
};

// SSE-S3 有独立的后端和 Vault 配置，复用相同的请求实现。
class SseS3Context : public SSEContext {
  // 从请求关联的网关上下文读取桶加密配置。
  CephContext *cct;
public:
  // 此静态声明未用于下方引擎选择，实际名称来自配置。
  static const std::string sse_s3_secret_engine;
  // 为桶密钥操作和对象密钥操作构造同一类配置视图。
  SseS3Context(CephContext*_cct) : cct{_cct} {};
  // 析构视图不会释放借入的上下文。
  ~SseS3Context(){};
  // 读取桶托管加密专用的后端选择。
  const std::string & backend() override {
   return cct->_conf->rgw_crypt_sse_s3_backend;
  };
  // 请求发送到 SSE-S3 配置的 Vault 地址。
  const std::string & addr() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_addr;
  };
  // 决定桶密钥服务请求是否读取本地令牌。
  const std::string & auth() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_auth;
  };
  // 桶加密使用独立配置的 Vault 命名空间。
  const std::string & k_namespace() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_namespace;
  };
  // 拼接桶密钥管理及对象数据密钥操作的挂载路径。
  const std::string & prefix() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_prefix;
  };
  // 提供桶加密引擎名称和附带参数。
  const std::string & secret_engine() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_secret_engine;
  };
  // 返回桶密钥服务使用的信任根文件。
  const std::string & ssl_cacert() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_ssl_cacert;
  };
  // 指定桶加密请求使用的网关证书。
  const std::string & ssl_clientcert() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_ssl_clientcert;
  };
  // 选择桶加密客户端身份对应的私钥。
  const std::string & ssl_clientkey() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_ssl_clientkey;
  };
  // 从 SSE-S3 专用文件加载认证令牌。
  const std::string & token_file() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_token_file;
  };
  // 独立选择是否校验桶密钥服务的证书。
  const bool verify_ssl() override {
    return cct->_conf->rgw_crypt_sse_s3_vault_verify_ssl;
  };
};

// 根据请求环境和网关开关决定直接访问后端还是交给缓存。
static int maybe_cache_kms_fetch(
    const DoutPrefixProvider* dpp, const std::string& cache_prefix,
    const std::string& key_id, rgw::kms::KMSCache* kms_cache,
    const kms::KMSCache::FetchFn& fetch, std::string& actual_key,
    optional_yield y) {
  // 缺少缓存实例和显式关闭缓存都会走直接取钥路径。
  if (kms_cache == nullptr ||
      !dpp->get_cct()->_conf->rgw_crypt_s3_kms_cache_enabled) {
    // 将后端结果直接写入调用者提供的明文输出。
    const auto ret = fetch(actual_key);
    if (perfcounter) {
      // 直接路径仅将未找到计为永久错误，其他负值归入临时错误。
      if (ret == -ENOENT) {
        perfcounter->inc(l_rgw_kms_error_permanent);
      } else if (ret < 0) {
        perfcounter->inc(l_rgw_kms_error_transient);
      }
    }
    return ret;
  }
  // 缓存按前缀和标识查找，需要访问后端时再执行取钥函数。
  return kms_cache->do_cache(dpp, cache_prefix, key_id, fetch, actual_key, y);
}

// 按对象属性恢复密钥，为不同后端和封装密文构造缓存标识。
int reconstitute_actual_key_from_kms(
    const DoutPrefixProvider* dpp, map<string, bufferlist>& attrs,
    rgw::kms::KMSCache* kms_cache, optional_yield y, std::string& actual_key) {
  // 保留原始密钥标识供远端请求使用，缓存标识单独计算。
  std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
  KMSContext kctx{dpp->get_cct()};
  const std::string& kms_backend{kctx.backend()};

  ldpp_dout(dpp, 20) << "Getting KMS encryption key for key " << key_id
                     << dendl;
  ldpp_dout(dpp, 20) << "SSE-KMS backend is " << kms_backend << dendl;

  // 默认直接以密钥标识区分同一后端的缓存项。
  std::string cache_key_id = key_id;
  // 此处比较完整配置串，带额外参数的 Transit 配置不会命中这个判断。
  if (RGW_SSE_KMS_BACKEND_VAULT == kms_backend &&
      kctx.secret_engine() == RGW_SSE_KMS_VAULT_SE_TRANSIT) {
    const std::string wrapped_key =
        get_str_attribute(attrs, RGW_ATTR_CRYPT_DATAKEY);
    // Vault Transit in "old" compat mode behaves like the other K/V
    // style KMS in that it does not use DATAKEY.
    // 有封装密文时追加其摘要，区分同一主密钥下的不同数据密钥。
    if (!wrapped_key.empty()) {
      cache_key_id = string_cat_reserve(
          key_id, "T", calc_hash_sha256(wrapped_key).to_str());
    }
  } else if (RGW_SSE_KMS_BACKEND_TESTING == kms_backend) {
    // The testing backend uses keysel to derive per-object keys with
    // the same keyid.
    const std::string key_selector =
        get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYSEL);
    if (!key_selector.empty()) {
      cache_key_id = string_cat_reserve(
          key_id, "S", calc_hash_sha256(key_selector).to_str());
    }
  }

  // 将实际后端访问封装为可延后执行的操作，命中缓存时可跳过。
  const auto fetch = [&](std::string& out_secret) -> int {
    std::optional<PerfGuard> perf;
    // 计时范围只覆盖实际访问后端的过程。
    if (perfcounter) {
      perf.emplace(perfcounter, l_rgw_kms_fetch_lat);
    }
    // Barbican 以原始标识请求服务令牌保护的载荷。
    if (RGW_SSE_KMS_BACKEND_BARBICAN == kms_backend) {
      return get_actual_key_from_barbican(dpp, key_id, y, out_secret);
    }

    // Vault 读取已有属性，按引擎选择直接取值或解封。
    if (RGW_SSE_KMS_BACKEND_VAULT == kms_backend) {
      return reconstitute_actual_key_from_vault(
          dpp, kctx, attrs, y, out_secret);
    }

    // KMIP 分支按名称查找再获取，未直接使用缓存标识请求远端。
    if (RGW_SSE_KMS_BACKEND_KMIP == kms_backend) {
      return get_actual_key_from_kmip(dpp, key_id, y, out_secret);
    }

    if (RGW_SSE_KMS_BACKEND_TESTING == kms_backend) {
      std::string key_selector =
          get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYSEL);
      std::this_thread::sleep_for(
          std::chrono::milliseconds(
              dpp->get_cct()->_conf->rgw_crypt_s3_kms_testing_delay));
      return get_actual_key_from_conf(dpp, key_id, key_selector, out_secret);
    }
    ldpp_dout(dpp, 0) << "ERROR: Invalid rgw_crypt_s3_kms_backend: "
                      << kms_backend << dendl;
    // 无匹配后端时明确返回配置错误。
    return -EINVAL;
  };
  // 将后端名加入缓存前缀，隔离不同服务中的同名密钥。
  const std::string cache_prefix = string_cat_reserve("kms_", kms_backend);
  // 缓存查找使用派生标识，取钥函数仍捕获原始属性与标识。
  return maybe_cache_kms_fetch(
      dpp, cache_prefix, cache_key_id, kms_cache, fetch, actual_key, y);
}

// 为对象写入准备明文密钥，按后端决定是否需要生成新材料。
int make_actual_key_from_kms(const DoutPrefixProvider *dpp,
                             map<string, bufferlist>& attrs,
                             rgw::kms::KMSCache* kms_cache,
                             optional_yield y,
                             std::string& actual_key)
{
  KMSContext kctx { dpp->get_cct() };
  const std::string &kms_backend { kctx.backend() };
  // Vault 写入直接进入引擎分派，绕过这里的读取缓存。
  if (RGW_SSE_KMS_BACKEND_VAULT == kms_backend)
    return make_actual_key_from_vault(dpp, kctx, attrs, y, actual_key);
  // 其他后端复用按标识恢复密钥的路径及其缓存规则。
  return reconstitute_actual_key_from_kms(dpp, attrs, kms_cache, y, actual_key);
}

// 用 SSE-S3 配置恢复对象密钥，此入口不经过 SSE-KMS 缓存。
int reconstitute_actual_key_from_sse_s3(const DoutPrefixProvider *dpp,
                                        map<string, bufferlist>& attrs,
                                        optional_yield y,
                                        std::string& actual_key)
{
  std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
  // 后端选择来自桶托管加密配置，标识来自对象属性。
  SseS3Context kctx { dpp->get_cct() };
  const std::string &kms_backend { kctx.backend() };

  ldpp_dout(dpp, 20) << "Getting SSE-S3  encryption key for key " << key_id << dendl;
  ldpp_dout(dpp, 20) << "SSE-KMS backend is " << kms_backend << dendl;

  // 仅 Vault 后端进入恢复流程，其他配置返回参数错误。
  if (RGW_SSE_KMS_BACKEND_VAULT == kms_backend) {
    return reconstitute_actual_key_from_vault(dpp, kctx, attrs, y, actual_key);
  }

  ldpp_dout(dpp, 0) << "ERROR: Invalid rgw_crypt_sse_s3_backend: " << kms_backend << dendl;
  return -EINVAL;
}

// 在桶密钥标识已写入属性后准备 SSE-S3 对象加密。
int make_actual_key_from_sse_s3(const DoutPrefixProvider *dpp,
                                map<string, bufferlist>& attrs,
                                optional_yield y,
                                std::string& actual_key)
{
  SseS3Context kctx { dpp->get_cct() };
  const std::string kms_backend { kctx.backend() };
  // 不支持的后端在生成数据密钥前即被拒绝。
  if (RGW_SSE_KMS_BACKEND_VAULT != kms_backend) {
    ldpp_dout(dpp, 0) << "ERROR: Unsupported rgw_crypt_sse_s3_backend: " << kms_backend << dendl;
    return -EINVAL;
  }
  // 传入可修改的属性表，供 Transit 写回封装密文。
  return make_actual_key_from_vault(dpp, kctx, attrs, y, actual_key);
}


// 调用方发现桶保存的标识与目标名称不一致时请求创建桶密钥。
int create_sse_s3_bucket_key(const DoutPrefixProvider *dpp,
                             const std::string& bucket_key,
                             optional_yield y)
{
  CephContext* cct = dpp->get_cct();
  SseS3Context kctx { cct };

  const std::string kms_backend { kctx.backend() };
  // 先限定后端为 Vault，再检查具体引擎是否支持创建。
  if (RGW_SSE_KMS_BACKEND_VAULT != kms_backend) {
    ldpp_dout(dpp, 0) << "ERROR: Unsupported rgw_crypt_sse_s3_backend: " << kms_backend << dendl;
    return -EINVAL;
  }

  std::string secret_engine_str = kctx.secret_engine();
  EngineParmMap secret_engine_parms;
  // 解析桶加密专用的引擎参数，保留兼容选项。
  auto secret_engine { config_to_engine_and_parms(
    cct, "rgw_crypt_sse_s3_vault_secret_engine",
    secret_engine_str, secret_engine_parms) };
  // 只有 Transit 实现按名称管理桶密钥的接口。
  if (RGW_SSE_KMS_VAULT_SE_TRANSIT == secret_engine){
    TransitSecretEngine engine(cct, kctx, std::move(secret_engine_parms));
    // 创建成功后由上层另行更新桶属性，此处只返回服务端操作结果。
    return engine.create_bucket_key(dpp, bucket_key, y);
  }
  else {
    ldpp_dout(dpp, 0) << "Missing or invalid secret engine" << dendl;
    // 其他引擎无法执行桶密钥创建。
    return -EINVAL;
  }
}

// 上层确认保存名称与桶模板匹配且含桶标识占位符后才请求删除。
int remove_sse_s3_bucket_key(const DoutPrefixProvider *dpp,
                             const std::string& bucket_key,
                             optional_yield y)
{
  CephContext* cct = dpp->get_cct();
  SseS3Context kctx { cct };
  std::string secret_engine_str = kctx.secret_engine();
  EngineParmMap secret_engine_parms;
  // 删除入口直接解析 SSE-S3 引擎配置，没有重复创建入口的后端检查。
  auto secret_engine { config_to_engine_and_parms(
    cct, "rgw_crypt_sse_s3_vault_secret_engine",
    secret_engine_str, secret_engine_parms) };
  // 只有 Transit 进入修改删除许可和删除密钥的两步流程。
  if (RGW_SSE_KMS_VAULT_SE_TRANSIT == secret_engine){
    TransitSecretEngine engine(cct, kctx, std::move(secret_engine_parms));
    // 直接返回删除结果，由上层决定如何处理桶删除失败。
    return engine.delete_bucket_key(dpp, bucket_key, y);
  }
  else {
    ldpp_dout(dpp, 0) << "Missing or invalid secret engine" << dendl;
    // 缺少可用的桶密钥管理引擎时不执行删除。
    return -EINVAL;
  }
}
