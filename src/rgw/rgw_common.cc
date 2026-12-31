// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <errno.h>
#include <vector>
#include <algorithm>
#include <iomanip>  // for std::setprecision, std::fixed
#include <string>
#include <boost/tokenizer.hpp>

#include "common/ceph_json.h"
#include "common/Formatter.h"
#include "common/versioned_variant.h"

#include "rgw_op.h"
#include "rgw_common.h"
#include "rgw_acl.h"
#include "rgw_string.h"
#include "rgw_http_errors.h"
#include "rgw_arn.h"

#include "global/global_init.h"
#include "common/ceph_crypto.h"
#include "common/openssl_opts_handler.h"
#include "common/Clock.h"
#include "common/convenience.h"
#include "common/strtol.h"
#include "include/str_list.h"
#include "include/timegm.h"
#include "rgw_crypt_sanitize.h"
#include "rgw_bucket_sync.h"
#include "rgw_sync_policy.h"

#include <sstream>

#define dout_context g_ceph_context

static constexpr auto dout_subsys = ceph_subsys_rgw;

using rgw::ARN;
using rgw::IAM::Effect;
using rgw::IAM::op_to_perm;
using rgw::IAM::Policy;

// 此分片数常量取 32 位无符号最大值，判断无索引桶另看当前索引布局。
const uint32_t RGWBucketInfo::NUM_SHARDS_BLIND_BUCKET(UINT32_MAX);

// 公共表用非负编号查找响应，零映射到 200，重定向和条件请求也在表内。
rgw_http_errors rgw_http_s3_errors({
    { 0, {200, "" }},
    { STATUS_CREATED, {201, "Created" }},
    { STATUS_ACCEPTED, {202, "Accepted" }},
    { STATUS_NO_CONTENT, {204, "NoContent" }},
    { STATUS_PARTIAL_CONTENT, {206, "" }},
    { ERR_PERMANENT_REDIRECT, {301, "PermanentRedirect" }},
    { ERR_WEBSITE_REDIRECT, {301, "WebsiteRedirect" }},
    { STATUS_REDIRECT, {303, "" }},
    { ERR_NOT_MODIFIED, {304, "NotModified" }},
    { EINVAL, {400, "InvalidArgument" }},
    { ERR_INVALID_REQUEST, {400, "InvalidRequest" }},
    { ERR_INVALID_DIGEST, {400, "InvalidDigest" }},
    { ERR_BAD_DIGEST, {400, "BadDigest" }},
    { ERR_INVALID_LOCATION_CONSTRAINT, {400, "InvalidLocationConstraint" }},
    { ERR_ILLEGAL_LOCATION_CONSTRAINT_EXCEPTION, {400, "IllegalLocationConstraintException" }},
    { ERR_ZONEGROUP_DEFAULT_PLACEMENT_MISCONFIGURATION, {400, "ZonegroupDefaultPlacementMisconfiguration" }},
    { ERR_INVALID_BUCKET_NAME, {400, "InvalidBucketName" }},
    { ERR_INVALID_OBJECT_NAME, {400, "InvalidObjectName" }},
    { ERR_UNRESOLVABLE_EMAIL, {400, "UnresolvableGrantByEmailAddress" }},
    { ERR_INVALID_PART, {400, "InvalidPart" }},
    { ERR_INVALID_PART_ORDER, {400, "InvalidPartOrder" }},
    { ERR_REQUEST_TIMEOUT, {400, "RequestTimeout" }},
    { ERR_TOO_LARGE, {400, "EntityTooLarge" }},
    { ERR_TOO_SMALL, {400, "EntityTooSmall" }},
    { ERR_TOO_MANY_BUCKETS, {400, "TooManyBuckets" }},
    { ERR_MALFORMED_XML, {400, "MalformedXML" }},
    // 正文认证收尾发现摘要不符时使用专用的请求错误。
    { ERR_AMZ_CONTENT_SHA256_MISMATCH, {400, "XAmzContentSHA256Mismatch" }},
    { ERR_MALFORMED_DOC, {400, "MalformedPolicyDocument"}},
    { ERR_INVALID_TAG, {400, "InvalidTag"}},
    { ERR_MALFORMED_ACL_ERROR, {400, "MalformedACLError" }},
    { ERR_INVALID_CORS_RULES_ERROR, {400, "InvalidRequest" }},
    { ERR_INVALID_WEBSITE_ROUTING_RULES_ERROR, {400, "InvalidRequest" }},
    { ERR_INVALID_ENCRYPTION_ALGORITHM, {400, "InvalidEncryptionAlgorithmError" }},
    { ERR_INVALID_RETENTION_PERIOD,{400, "InvalidRetentionPeriod"}},
    { ERR_LIMIT_EXCEEDED, {409, "LimitExceeded" }},
    { ERR_LENGTH_REQUIRED, {411, "MissingContentLength" }},
    // 普通对象鉴权失败返回的负权限错误在取绝对值后命中此处。
    { EACCES, {403, "AccessDenied" }},
    { EPERM, {403, "AccessDenied" }},
    { ERR_AUTHORIZATION, {403, "AuthorizationError" }},
    // 签名不匹配与访问标识无效共用拒绝状态，但客户端收到不同错误名。
    { ERR_SIGNATURE_NO_MATCH, {403, "SignatureDoesNotMatch" }},
    { ERR_INVALID_ACCESS_KEY, {403, "InvalidAccessKeyId" }},
    { ERR_USER_SUSPENDED, {403, "UserSuspended" }},
    { ERR_BUCKET_SUSPENDED, {403, "BucketSuspended" }},
    { ERR_REQUEST_TIME_SKEWED, {403, "RequestTimeTooSkewed" }},
    { ERR_QUOTA_EXCEEDED, {403, "QuotaExceeded" }},
    { ERR_MFA_REQUIRED, {403, "AccessDenied" }},
    // 普通缺项默认为对象键缺失，桶和上传任务另有专用编号。
    { ENOENT, {404, "NoSuchKey" }},
    { ERR_NO_SUCH_BUCKET, {404, "NoSuchBucket" }},
    { ERR_NO_SUCH_WEBSITE_CONFIGURATION, {404, "NoSuchWebsiteConfiguration" }},
    { ERR_NO_SUCH_UPLOAD, {404, "NoSuchUpload" }},
    { ERR_NOT_FOUND, {404, "NotFound"}},
    { ERR_NO_SUCH_LC, {404, "NoSuchLifecycleConfiguration"}},
    { ERR_NO_SUCH_BUCKET_POLICY, {404, "NoSuchBucketPolicy"}},
    { ERR_NO_SUCH_USER, {404, "NoSuchUser"}},
    { ERR_NO_ROLE_FOUND, {404, "NoSuchEntity"}},
    { ERR_NO_CORS_FOUND, {404, "NoSuchCORSConfiguration"}},
    { ERR_NO_SUCH_SUBUSER, {404, "NoSuchSubUser"}},
    { ERR_NO_SUCH_ENTITY, {404, "NoSuchEntity"}},
    { ERR_NO_SUCH_CORS_CONFIGURATION, {404, "NoSuchCORSConfiguration"}},
    { ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION, {404, "ObjectLockConfigurationNotFoundError"}},
    { ERR_METHOD_NOT_ALLOWED, {405, "MethodNotAllowed" }},
    { ETIMEDOUT, {408, "RequestTimeout" }},
    { EEXIST, {409, "BucketAlreadyExists" }},
    { ERR_BUCKET_EXISTS, {409, "BucketAlreadyExists" }},
    { ERR_USER_EXIST, {409, "UserAlreadyExists" }},
    { ERR_EMAIL_EXIST, {409, "EmailExists" }},
    { ERR_KEY_EXIST, {409, "KeyExists"}},
    { ERR_TAG_CONFLICT, {409, "OperationAborted"}},
    { ERR_POSITION_NOT_EQUAL_TO_LENGTH, {409, "PositionNotEqualToLength"}},
    { ERR_OBJECT_NOT_APPENDABLE, {409, "ObjectNotAppendable"}},
    { ERR_INVALID_BUCKET_STATE, {409, "InvalidBucketState"}},
    { ERR_INVALID_OBJECT_STATE, {403, "InvalidObjectState"}},
    { ERR_INVALID_SECRET_KEY, {400, "InvalidSecretKey"}},
    { ERR_INVALID_KEY_TYPE, {400, "InvalidKeyType"}},
    { ERR_INVALID_CAP, {400, "InvalidCapability"}},
    { ERR_INVALID_TENANT_NAME, {400, "InvalidTenantName" }},
    { ENOTEMPTY, {409, "BucketNotEmpty" }},
    { ERR_PRECONDITION_FAILED, {412, "PreconditionFailed" }},
    { ERANGE, {416, "InvalidRange" }},
    { ERR_UNPROCESSABLE_ENTITY, {422, "UnprocessableEntity" }},
    { ERR_LOCKED, {423, "Locked" }},
    { ERR_INTERNAL_ERROR, {500, "InternalError" }},
    { ERR_NOT_IMPLEMENTED, {501, "NotImplemented" }},
    { ERR_SERVICE_UNAVAILABLE, {503, "ServiceUnavailable"}},
    { EBUSY, {503, "ServiceUnavailable"}},
    // 调度拒绝和执行前限流都可映射为 SlowDown，只有正的等待秒数才会触发 Retry-After。
    { ERR_RATE_LIMITED, {503, "SlowDown"}},
    { ERR_ZERO_IN_URL, {400, "InvalidRequest" }},
    { ERR_NO_SUCH_TAG_SET, {404, "NoSuchTagSet"}},
    { ERR_NO_SUCH_BUCKET_ENCRYPTION_CONFIGURATION, {404, "ServerSideEncryptionConfigurationNotFoundError"}},
    { ERR_NO_SUCH_PUBLIC_ACCESS_BLOCK_CONFIGURATION, {404, "NoSuchPublicAccessBlockConfiguration"}},
    { ERR_ACCOUNT_EXISTS, {409, "AccountAlreadyExists"}},
    { ERR_RESTORE_ALREADY_IN_PROGRESS, {409, "RestoreAlreadyInProgress"}},
    { ERR_CONCURRENT_MODIFICATION, {409, "ConcurrentModification"}},
    { EDQUOT, {507, "InsufficientCapacity"}},
    { ENOSPC, {507, "InsufficientCapacity"}},
    { ERR_ACLS_NOT_SUPPORTED, {400, "AccessControlListNotSupported"}},
    { ERR_INVALID_BUCKET_ACL, {400, "InvalidBucketAclWithObjectOwnership"}},
    { ERR_NO_SUCH_OWNERSHIP_CONTROLS, {404, "OwnershipControlsNotFoundError"}},
    { ERR_EXPIRED_TOKEN, {400, "ExpiredToken"}},
});

// Swift 优先区分未认证与无权访问，同为 EPERM 在 S3 返回 403。
rgw_http_errors rgw_http_swift_errors({
    { EACCES, {403, "AccessDenied" }},
    { EPERM, {401, "AccessDenied" }},
    { ENAMETOOLONG, {400, "Metadata name too long" }},
    { ERR_USER_SUSPENDED, {401, "UserSuspended" }},
    { ERR_BUCKET_SUSPENDED, {403, "BucketSuspended" }},
    { ERR_INVALID_UTF8, {412, "Invalid UTF8" }},
    { ERR_BAD_URL, {412, "Bad URL" }},
    { ERR_NOT_SLO_MANIFEST, {400, "Not an SLO manifest" }},
    { ERR_QUOTA_EXCEEDED, {413, "QuotaExceeded" }},
    { ENOTEMPTY, {409, "There was a conflict when trying "
                       "to complete your request." }},
    /* FIXME(rzarzynski): we need to find a way to apply Swift's error handling
     * procedures also for ERR_ZERO_IN_URL. This make a problem as the validation
     * is performed very early, even before setting the req_state::proto_flags. */
    { ERR_ZERO_IN_URL, {412, "Invalid UTF8 or contains NULL"}},
    // 同一限流原因在 Swift 优先命中此项，不使用公共表的状态。
    { ERR_RATE_LIMITED, {498, "Rate Limited"}},
});

// STS 专用错误先于公共映射匹配。
rgw_http_errors rgw_http_sts_errors({
    { ERR_PACKED_POLICY_TOO_LARGE, {400, "PackedPolicyTooLarge" }},
    { ERR_INVALID_IDENTITY_TOKEN, {400, "InvalidIdentityToken" }},
});

// IAM 将缺失实体与 S3 的缺失对象区分开。
rgw_http_errors rgw_http_iam_errors({
    { EINVAL, {400, "InvalidInput" }},
    { ENOENT, {404, "NoSuchEntity"}},
    { ERR_ROLE_EXISTS, {409, "EntityAlreadyExists"}},
    { ERR_DELETE_CONFLICT, {409, "DeleteConflict"}},
    { EEXIST, {409, "EntityAlreadyExists"}},
    { ERR_INTERNAL_ERROR, {500, "ServiceFailure" }},
});

using namespace std;
using namespace ceph::crypto;

// 新请求从正常响应状态起步。
rgw_err::
rgw_err()
{
  clear();
}

// 重置状态和协议码，已有消息文本不会在这里清空。
void rgw_err::
clear()
{
  http_ret = 200;
  ret = 0;
  err_code.clear();
}

// 只有默认的 200 才算清空，其他成功码也会返回假。
bool rgw_err::
is_clear() const
{
  return (http_ret == 200);
}

// 允许重定向及 304 走非错误路径。
bool rgw_err::
is_err() const
{
  return !(http_ret >= 200 && http_ret <= 399);
}

// The requestURI transferred from the frontend can be abs_path or absoluteURI
// If it is absoluteURI, we should adjust it to abs_path for the following 
// S3 authorization and some other processes depending on the requestURI
// The absoluteURI can start with "http://", "https://", "ws://" or "wss://"
// 从支持的绝对请求目标中取出路径，查询部分留给构造函数拆分。
static string get_abs_path(const string& request_uri) {
  const static string ABS_PREFIXES[] = {"http://", "https://", "ws://", "wss://"};
  bool isAbs = false;
  // 逐个按大小写匹配协议前缀，首次命中即停止。
  for (int i = 0; i < 4; ++i) {
    if (boost::algorithm::starts_with(request_uri, ABS_PREFIXES[i])) {
      isAbs = true;
      break;
    } 
  }
  // 未识别的形式原样交还，避免按任意斜杠截断对象名。
  if (!isAbs) {  // it is not a valid absolute uri
    return request_uri;
  }
  // 从协议分隔符之后找首个斜杠，此时还没拆查询串，查询值中的斜杠也可能命中。
  size_t beg_pos = request_uri.find("://") + 3;
  size_t len = request_uri.size();
  beg_pos = request_uri.find('/', beg_pos);
  // 没有后续斜杠时保留原串，不补根路径。
  if (beg_pos == string::npos) return request_uri;
  return request_uri.substr(beg_pos, len - beg_pos);
}

// 把桶所有者投影为请求头可直接比较的标识。
static std::string to_expected_bucket_owner(const rgw_owner &o)
{
  struct visitor
  {
    // 账户拥有的桶使用完整账户号。
    std::string operator()(const rgw_account_id &a) { return a; }
    // 用户拥有的桶只取 id，不拼接租户或命名空间。
    std::string operator()(const rgw_user &u) { return u.id; }
  };
  return std::visit(visitor{}, o);
}

// 从前端环境提取请求目标，保留编码供后续路由和签名使用。
req_info::req_info(CephContext *cct, const class RGWEnv *env) : env(env) {
  // 方法缺失时借用空串，两个 URI 分别回退到网关配置。
  method = env->get("REQUEST_METHOD", "");
  script_uri = env->get("SCRIPT_URI", cct->_conf->rgw_script_uri.c_str());
  request_uri = env->get("REQUEST_URI", cct->_conf->rgw_request_uri.c_str());
  // 已以斜杠开头的目标无需剥离协议和主机。
  if (request_uri[0] != '/') {
    request_uri = get_abs_path(request_uri);
  }
  // 只在第一个问号处分割，即使其后为空也不再读取 QUERY_STRING。
  auto pos = request_uri.find('?');
  if (pos != string::npos) {
    request_params = request_uri.substr(pos + 1);
    request_uri = request_uri.substr(0, pos);
  } else {
    request_params = env->get("QUERY_STRING", "");
  }
  // 单独保存主机，后续可据此识别虚拟主机式桶名。
  host = env->get("HTTP_HOST", "");

  // strip off any trailing :port from host (added by CrossFTP and maybe others)
  // 从最后一个冒号检查端口候选，避免在首个冒号处截断地址。
  size_t colon_offset = host.find_last_of(':');
  if (colon_offset != string::npos) {
    bool all_digits = true;
    // 后缀出现任意非数字便保留整个主机串。
    for (unsigned i = colon_offset + 1; i < host.size(); ++i) {
      if (!isdigit(host[i])) {
	all_digits = false;
	break;
      }
    }
    // 空后缀也会通过循环，末尾孤立的冒号会被截去。
    if (all_digits) {
      host.resize(colon_offset);
    }
  }
}

// 转发时复用已解析参数，目标实例仍绑定自己的环境。
void req_info::rebuild_from(const req_info& src)
{
  // 仅借用源请求的方法字符串，转发使用期间源字符串须保持有效。
  method = src.method;
  script_uri = src.script_uri;
  // 转发端从参数表重新拼查询串，目标的 request_params 不随此次赋值更新。
  args = src.args;
  // 有路由改写结果就以它为新路径，否则沿用原路径。
  if (src.effective_uri.empty()) {
    request_uri = src.request_uri;
  } else {
    request_uri = src.effective_uri;
  }
  // 新路径已经吸收改写结果，清掉旧的二次选择依据。
  effective_uri.clear();
  host = src.host;

  // 只从副本移除旧签名日期，forward_request 会在新环境中设置 HTTP_DATE 并重新签名。
  x_meta_map = src.x_meta_map;
  x_meta_map.erase("x-amz-date");
}


// 为一次请求绑定进程服务、环境和编号，记录本次采用的配置。
req_state::req_state(CephContext* _cct, const RGWProcessEnv& penv,
                     RGWEnv* e, uint64_t id)
  : cct(_cct), penv(penv), info(_cct, e), id(id)
{
  enable_ops_log = e->get_enable_ops_log();
  enable_usage_log = e->get_enable_usage_log();
  // 对象授权按此模式决定是否回查桶权限。
  defer_to_bucket_acls = e->get_defer_to_bucket_acls();

  // 后续耗时按同一时钟相对此起点计算。
  time = Clock::now();
}

// 请求结束时释放当前格式化器，前端环境仍由调用者管理。
req_state::~req_state() {
  delete formatter;
}

std::ostream& req_state::gen_prefix(std::ostream& out) const
{
  std::ios oldState(nullptr);
  oldState.copyfmt(out);

  out << "req " << id << ' '
      << std::setprecision(3) << std::fixed << time_elapsed() // '0.123s'
      << ' ';

  out.copyfmt(oldState);
  return out;

}

// 命中时一起写回状态码和协议错误名，未命中保留输出。
bool search_err(rgw_http_errors& errs, int err_no, int& http_ret, string& code)
{
  auto r = errs.find(err_no);
  if (r != errs.end()) {
    http_ret = r->second.first;
    code = r->second.second;
    return true;
  }
  return false;
}

// 将内部返回值转换为协议响应，实际发送由 REST 层负责。
void set_req_state_err(struct rgw_err& err,	/* out */
			int err_no,		/* in  */
			const int prot_flags)	/* in  */
{
  // 正负两种输入都先归一为非负的查表编号。
  if (err_no < 0)
    err_no = -err_no;

  // 成功状态也按编号取负，例如 STATUS_CREATED 对应 HTTP 201，不能仅凭 ret 为负判定失败。
  err.ret = -err_no;
  // 已有非空协议码就保留原 HTTP 状态和错误名，即使本次传入的内部结果不同。
  if (!err.err_code.empty()) { // request already set the error
    return;
  }

  // Swift 命中即结束，缺项才继续检查其他适用表。
  if (prot_flags & RGW_REST_SWIFT) {
    if (search_err(rgw_http_swift_errors, err_no, err.http_ret, err.err_code))
      return;
  }

  // 安全令牌服务先尝试自己的错误名称。
  if (prot_flags & RGW_REST_STS) {
    if (search_err(rgw_http_sts_errors, err_no, err.http_ret, err.err_code))
      return;
  }

  // 身份管理请求优先使用实体和策略相关的映射。
  if (prot_flags & RGW_REST_IAM) {
    if (search_err(rgw_http_iam_errors, err_no, err.http_ret, err.err_code))
      return;
  }

  //Default to searching in s3 errors
  // 专用表未覆盖的情况共用 S3 映射。
  if (search_err(rgw_http_s3_errors, err_no, err.http_ret, err.err_code))
      return;
  dout(0) << "WARNING: set_req_state_err err_no=" << err_no
	<< " resorting to 500" << dendl;

  // 完全未知的编号统一返回内部错误，避免遗留成功状态。
  err.http_ret = 500;
  err.err_code = "UnknownError";
}

// 在状态映射后附加调用方提供的错误说明。
void set_req_state_err(req_state* s, int err_no, const string& err_msg)
{
  // 没有请求上下文时无处保存响应。
  if (s) {
    set_req_state_err(s, err_no);
    // Swift 将非空说明直接用作错误码，其余情况写消息字段。
    if (s->prot_flags & RGW_REST_SWIFT && !err_msg.empty()) {
      /* TODO(rzarzynski): there never ever should be a check like this one.
       * It's here only for the sake of the patch's backportability. Further
       * commits will move the logic to a per-RGWHandler replacement of
       * the end_header() function. Alternatively, we might consider making
       * that just for the dump(). Please take a look on @cbodley's comments
       * in PR #10690 (https://github.com/ceph/ceph/pull/10690). */
      s->err.err_code = err_msg;
    } else {
      s->err.message = err_msg;
    }
  }
}

// 有请求时按该请求的协议标志选择映射。
void set_req_state_err(req_state* s, int err_no)
{
  if (s) {
    set_req_state_err(s->err, err_no, s->prot_flags);
  }
}

// 将错误写进响应格式化器，外层负责结束响应头并发送。
void dump(req_state* s)
{
  std::optional<Formatter::ObjectSection> error_response;
  // 三类查询接口按优先级选一个命名空间，作用域结束自动闭合外层。
  if (s->prot_flags & RGW_REST_IAM) {
    error_response.emplace(*s->formatter, "ErrorResponse", RGW_REST_IAM_XMLNS);
  } else if (s->prot_flags & RGW_REST_SNS) {
    error_response.emplace(*s->formatter, "ErrorResponse", RGW_REST_SNS_XMLNS);
  } else if (s->prot_flags & RGW_REST_STS) {
    error_response.emplace(*s->formatter, "ErrorResponse", RGW_REST_STS_XMLNS);
  }

  // HTML 直接输出字段，其他格式需要配对的错误节点。
  if (s->format != RGWFormat::HTML)
    s->formatter->open_object_section("Error");
  // 无协议码时仍输出消息。
  if (!s->err.err_code.empty())
    s->formatter->dump_string("Code", s->err.err_code);
  s->formatter->dump_string("Message", s->err.message);
  // 桶名和请求号仅在已知时暴露，主机标识始终输出。
  if (!s->bucket_name.empty())	// TODO: connect to expose_bucket
    s->formatter->dump_string("BucketName", s->bucket_name);
  if (!s->trans_id.empty())	// TODO: connect to expose_bucket or another toggle
    s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->dump_string("HostId", s->host_id);
  if (s->format != RGWFormat::HTML)
    s->formatter->close_section(); // Error
}

// 缓存环境变量前缀和不含终止符的字节数。
struct str_len {
  const char *str;
  int len;
};

#define STR_LEN_ENTRY(s) { s, sizeof(s) - 1 }

// 首项兼作统一输出前缀，空指针标记遍历终点。
struct str_len meta_prefixes[] = { STR_LEN_ENTRY("HTTP_X_AMZ_"),
                                   STR_LEN_ENTRY("HTTP_X_GOOG_"),
                                   STR_LEN_ENTRY("HTTP_X_DHO_"),
                                   STR_LEN_ENTRY("HTTP_X_RGW_"),
                                   STR_LEN_ENTRY("HTTP_X_OBJECT_"),
                                   STR_LEN_ENTRY("HTTP_X_CONTAINER_"),
                                   STR_LEN_ENTRY("HTTP_X_ACCOUNT_"),
                                   {NULL, 0} };

// 从环境重新归集可签名的扩展头和加密属性。
void req_info::init_meta_info(const DoutPrefixProvider *dpp, bool *found_bad_meta, const int prot_flags)
{
  // 两张派生表都先清空，防止重复初始化时再次拼接旧值。
  x_meta_map.clear();
  crypt_attribute_map.clear();

  // 每个环境项逐一尝试支持的协议前缀。
  for (const auto& kv: env->get_map()) {
    const char *prefix;
    const string& header_name = kv.first;
    const string& val = kv.second;
    for (int prefix_num = 0; (prefix = meta_prefixes[prefix_num].str) != NULL; prefix_num++) {
      int len = meta_prefixes[prefix_num].len;
      const char *p = header_name.c_str();
      // 只有前缀完全匹配才把后缀作为元数据名。
      if (strncmp(p, prefix, len) == 0) {
        ldpp_dout(dpp, 10) << "meta>> " << p << dendl;
        const char *name = p+len; /* skip the prefix */
        int name_len = header_name.size() - len;

        // 按实际后缀长度比较，短于 META_ 的匹配前缀也会置位，调用方负责初值。
        if (found_bad_meta && strncmp(name, "META_", name_len) == 0)
          *found_bad_meta = true;

        // 去掉 HTTP_ 后统一使用首项的前缀，Swift 不启用双向分隔符转换。
        string name_low = lowercase_dash_http_attr(string(meta_prefixes[0].str + 5) + name,
                                                   !(prot_flags & RGW_REST_SWIFT));

        auto it = x_meta_map.find(name_low);
        // 不同来源归一到同一键时，先去旧值尾部空白再用逗号追加。
        if (it != x_meta_map.end()) {
          string old = it->second;
          boost::algorithm::trim_right(old);
          old.append(",");
          old.append(val);
          x_meta_map[name_low] = old;
        } else {
          x_meta_map[name_low] = val;
        }
        // 仅比较前二十个字符，另表保留本次原值而非拼接值。
        if (strncmp(name_low.c_str(), "x-amz-server-side-encryption", 20) == 0) {
          crypt_attribute_map[name_low] = val;
        }
      }
    }
  }
  for (const auto& kv: x_meta_map) {
    ldpp_dout(dpp, 10) << "x>> " << kv.first << ":" << rgw::crypt_sanitize::x_meta_map{kv.first, kv.second} << dendl;
  }
}

std::ostream& operator<<(std::ostream& oss, const rgw_err &err)
{
  oss << "rgw_err(http_ret=" << err.http_ret << ", err_code='" << err.err_code << "') ";
  return oss;
}

// 给已有扩展头追加一项，首次出现直接保存。
void rgw_add_amz_meta_header(
  meta_map_t& x_meta_map,
  const std::string& k,
  const std::string& v)
{
  auto it = x_meta_map.find(k);
  // 只裁剪旧值右侧空白，保留新值原貌。
  if (it != x_meta_map.end()) {
    std::string old = it->second;
    boost::algorithm::trim_right(old);
    old.append(",");
    old.append(v);
    x_meta_map[k] = old;
  } else {
    x_meta_map[k] = v;
  }
}

// 按指定策略更新头，返回更新前是否存在该键。
bool rgw_set_amz_meta_header(
  meta_map_t& x_meta_map,
  const std::string& k,
  const std::string& v,
  rgw_set_action_if_set a)
{
  auto it { x_meta_map.find(k) };
  bool r { it != x_meta_map.end() };
  switch(a) {
  default:
    ceph_assert(a == 0);
  // 丢弃模式即使缺键也不插入。
  case DISCARD:
    break;
  case APPEND:
    // 追加模式仅在已有值时需要逗号分隔。
    if (r) {
	std::string old { it->second };
	boost::algorithm::trim_right(old);
	old.append(",");
	old.append(v);
	x_meta_map[k] = old;
	break;
    }
    /* fall through */
  // 追加遇到缺键时与覆盖共用赋值路径。
  case OVERWRITE:
    x_meta_map[k] = v;
  }
  return r;
}

// 仅剥去成对双引号及闭引号后的普通空格。
string rgw_string_unquote(const string& s)
{
  if (s[0] != '"' || s.size() < 2)
    return s;

  int len;
  // 至少保留两个字符用于判定引号是否配对。
  for (len = s.size(); len > 2; --len) {
    if (s[len - 1] != ' ')
      break;
  }

  // 未闭合时连尾部空格也原样返回。
  if (s[len-1] != '"')
    return s;

  return s.substr(1, len - 2);
}

// 检查日期解析剩余部分是否只含空白，空指针表示解析失败。
static bool check_str_end(const char *s)
{
  if (!s)
    return false;

  while (*s) {
    if (!isspace(*s))
      return false;
    s++;
  }
  return true;
}

// 检查时区起始三字符，不要求其后立即结束。
static bool check_gmt_end(const char *s)
{
  if (!s || !*s)
    return false;

  // 略过日期与时区之间的空白再比较。
  while (isspace(*s)) {
    ++s;
  }

  /* check for correct timezone */
  if ((strncmp(s, "GMT", 3) != 0) &&
      (strncmp(s, "UTC", 3) != 0)) {
    return false;
  }

  return true;
}

// 旧式长星期名配两位年份，另验零时区标记。
static bool parse_rfc850(const char *s, struct tm *t)
{
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(t, 0, sizeof(*t));
  return check_gmt_end(strptime(s, "%A, %d-%b-%y %H:%M:%S ", t));
}

// 无时区的传统日期形式要求年份后只剩空白。
static bool parse_asctime(const char *s, struct tm *t)
{
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(t, 0, sizeof(*t));
  return check_str_end(strptime(s, "%a %b %d %H:%M:%S %Y", t));
}

// 短星期名配四位年份，末尾接受 GMT 或 UTC。
static bool parse_rfc1123(const char *s, struct tm *t)
{
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(t, 0, sizeof(*t));
  return check_gmt_end(strptime(s, "%a, %d %b %Y %H:%M:%S ", t));
}

// 由时间解析器读取数字时区，再排除多余尾串。
static bool parse_rfc1123_alt(const char *s, struct tm *t)
{
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(t, 0, sizeof(*t));
  return check_str_end(strptime(s, "%a, %d %b %Y %H:%M:%S %z", t));
}

// 依次尝试兼容格式，每轮清空时间结构，首次成功即返回。
bool parse_rfc2616(const char *s, struct tm *t)
{
  return parse_rfc850(s, t) || parse_asctime(s, t) || parse_rfc1123(s, t) || parse_rfc1123_alt(s,t);
}

// 分开解析整秒和可选的小数秒，调用方应预置纳秒为零。
bool parse_iso8601(const char *s, struct tm *t, uint32_t *pns, bool extended_format)
{
  // FIPS zeroization audit 20191115: this memset is not security related.
  memset(t, 0, sizeof(*t));
  const char *p;

  // 空指针按空输入走统一失败路径。
  if (!s)
    s = "";

  // 扩展格式允许日期与时间用字母或空格分隔。
  if (extended_format) {
    p = strptime(s, "%Y-%m-%dT%T", t);
    if (!p) {
      p = strptime(s, "%Y-%m-%d %T", t);
    }
  } else {
    // 紧凑格式按连续数字读取各时间分量。
    p = strptime(s, "%Y%m%dT%H%M%S", t);
  }
  // 整秒部分不完整时不能继续解释后缀。
  if (!p) {
    dout(0) << "parse_iso8601 failed" << dendl;
    return false;
  }
  // 只检查解析器尚未消耗的部分。
  const std::string_view str = rgw_trim_whitespace(std::string_view(p));
  int len = str.size();

  // 整秒可省略时区标志，此路径不写纳秒输出。
  if (len == 0 || (len == 1 && str[0] == 'Z'))
    return true;

  // 有小数时必须同时具备小数点和末尾的 Z。
  if (str[0] != '.' ||
      str[len - 1] != 'Z')
    return false;

  uint32_t ms;
  std::string_view nsstr = str.substr(1,  len - 2);
  // 先按完整数字串转换，失败时即使不需要纳秒也拒绝。
  int r = stringtoul(std::string(nsstr), &ms);
  if (r < 0)
    return false;

  // 调用方只检查格式时跳过精度换算。
  if (!pns) {
    return true;
  }

  // 截短视图只改变倍率下标，已解析的整数不会随之截断。
  if (nsstr.size() > 9) {
    nsstr = nsstr.substr(0, 9);
  }

  uint64_t mul_table[] = { 0,
    100000000LL,
    10000000LL,
    1000000LL,
    100000LL,
    10000LL,
    1000LL,
    100LL,
    10LL,
    1 };


  // 按小数位数补足到纳秒精度。
  *pns = ms * mul_table[nsstr.size()];

  return true;
}

// 以首次分隔位置拆出独立字符串，缺分隔符时不改输出。
int parse_key_value(const string& in_str, const char *delim, string& key, string& val)
{
  // 空指针不能作为查找串。
  if (delim == NULL)
    return -EINVAL;

  auto pos = in_str.find(delim);
  if (pos == string::npos)
    return -EINVAL;

  // 值从匹配位置后一字节开始，适用于单字节分隔符。
  key = rgw_trim_whitespace(in_str.substr(0, pos));
  val = rgw_trim_whitespace(in_str.substr(pos + 1));

  return 0;
}

// 默认只拆第一个等号，保留值中的等号。
int parse_key_value(const string& in_str, string& key, string& val)
{
  return parse_key_value(in_str, "=", key,val);
}

// 视图版本借用输入存储，找不到分隔符则返回空选项。
boost::optional<std::pair<std::string_view, std::string_view>>
parse_key_value(const std::string_view& in_str,
                const std::string_view& delim)
{
  const size_t pos = in_str.find(delim);
  if (pos == std::string_view::npos) {
    return boost::none;
  }

  // 两端裁剪后仍指向原串，值同样只跨过一个字节。
  const auto key = rgw_trim_whitespace(in_str.substr(0, pos));
  const auto val = rgw_trim_whitespace(in_str.substr(pos + 1));

  return std::make_pair(key, val);
}

// 按默认等号拆出两个借用视图。
boost::optional<std::pair<std::string_view, std::string_view>>
parse_key_value(const std::string_view& in_str)
{
  return parse_key_value(in_str, "=");
}

// 把 HTTP 日期或扩展时间串转换成网关使用的实时时间。
int parse_time(const char *time_str, real_time *time)
{
  struct tm tm;
  // 整秒格式不会写小数部分，预置零纳秒。
  uint32_t ns = 0;

  // 两类解析均失败才返回参数错误。
  if (!parse_rfc2616(time_str, &tm) && !parse_iso8601(time_str, &tm, &ns)) {
    return -EINVAL;
  }

  // 将日历分量按 UTC 换算为秒，再合入纳秒。
  time_t sec = internal_timegm(&tm);
  *time = utime_t(sec, ns).to_real_time();

  return 0;
}

#define TIME_BUF_SIZE 128

// 输出带三位毫秒和零时区标志的时间串。
void rgw_to_iso8601(const real_time& t, char *dest, int buf_size)
{
  utime_t ut(t);

  char buf[TIME_BUF_SIZE];
  struct tm result;
  time_t epoch = ut.sec();
  // 转换或日期排版失败时直接返回，不写目标缓冲区。
  struct tm *tmp = gmtime_r(&epoch, &result);
  if (tmp == NULL)
    return;

  if (strftime(buf, sizeof(buf), "%Y-%m-%dT%T", tmp) == 0)
    return;

  // 微秒除以千截去不足一毫秒的部分。
  snprintf(dest, buf_size, "%s.%03dZ", buf, (int)(ut.usec() / 1000));
}

// 用固定大小的中间缓冲区复用时间输出格式。
void rgw_to_iso8601(const real_time& t, string *dest)
{
  char buf[TIME_BUF_SIZE];
  rgw_to_iso8601(t, buf, sizeof(buf));
  *dest = buf;
}


// 沿用时间对象自身的文本表示。
string rgw_to_asctime(const utime_t& t)
{
  stringstream s;
  t.asctime(s);
  return s.str();
}

/*
 * calculate the sha1 value of a given msg and key
 */
// 按显式字节长度计算认证码，结果写入调用方提供的二进制缓冲区。
void calc_hmac_sha1(const char *key, int key_len,
                    const char *msg, int msg_len, char *dest)
/* destination should be CEPH_CRYPTO_HMACSHA1_DIGESTSIZE bytes long */
{
  HMACSHA1 hmac((const unsigned char *)key, key_len);
  hmac.Update((const unsigned char *)msg, msg_len);
  hmac.Final((unsigned char *)dest);
}

/*
 * calculate the sha256 value of a given msg and key
 */
// 用指定长度的密钥和消息生成固定长度的认证码。
void calc_hmac_sha256(const char *key, int key_len,
                      const char *msg, int msg_len, char *dest)
{
  char hash_sha256[CEPH_CRYPTO_HMACSHA256_DIGESTSIZE];

  HMACSHA256 hmac((const unsigned char *)key, key_len);
  hmac.Update((const unsigned char *)msg, msg_len);
  hmac.Final((unsigned char *)hash_sha256);

  // 复制完整二进制结果，不追加字符串终止符。
  memcpy(dest, hash_sha256, CEPH_CRYPTO_HMACSHA256_DIGESTSIZE);
}

using ceph::crypto::SHA256;

/*
 * calculate the sha256 hash value of a given msg
 */
// 对视图覆盖的全部字节计算摘要，保留二进制形式。
sha256_digest_t calc_hash_sha256(const std::string_view& msg)
{
  sha256_digest_t hash;

  SHA256 hasher;
  hasher.Update(reinterpret_cast<const unsigned char*>(msg.data()), msg.size());
  hasher.Final(hash.v);

  return hash;
}

// 为分段输入创建独立摘要状态，由关闭操作释放。
SHA256* calc_hash_sha256_open_stream()
{
  return new SHA256;
}

// 按到达顺序累积本段指定字节，暂不取出摘要。
void calc_hash_sha256_update_stream(SHA256 *hash, const char *msg, int len)
{
  hash->Update((const unsigned char *)msg, len);
}

// 结束当前摘要并通过二级指针撤销调用方的句柄。
string calc_hash_sha256_close_stream(SHA256 **phash)
{
  SHA256 *hash = *phash;
  // 即便没有提交过数据，也要生成空消息的摘要。
  if (!hash) {
    hash = calc_hash_sha256_open_stream();
  }
  char hash_sha256[CEPH_CRYPTO_SHA256_DIGESTSIZE];

  hash->Final((unsigned char *)hash_sha256);

  std::string hex_str;
  // 每个摘要字节对应两个十六进制字符。
  hex_str.reserve(CEPH_CRYPTO_SHA256_DIGESTSIZE * 2);
  buf_to_hex(hash_sha256, std::back_inserter(hex_str));

  // 释放后置空，后续关闭不会再次释放同一实例。
  delete hash;
  *phash = NULL;
  
  return hex_str;
}

// 先取出上一段的最终结果，再为下一段建立空状态。
std::string calc_hash_sha256_restart_stream(SHA256 **phash)
{
  const auto hash = calc_hash_sha256_close_stream(phash);
  *phash = calc_hash_sha256_open_stream();

  return hash;
}

// 按首个等号拆分单项，返回一表示只有名称，仍是可接收参数。
int NameVal::parse()
{
  auto delim_pos = str.find('=');
  int ret = 0;

  if (delim_pos == string::npos) {
    name = str;
    val = "";
    ret = 1;
  } else {
    // 值内后续等号原样保留。
    name = str.substr(0, delim_pos);
    val = str.substr(delim_pos + 1);
  }

  return ret; 
}

// 解析查询串并按用途分表，已有内容由设置原串的调用方管理。
int RGWHTTPArgs::parse(const DoutPrefixProvider *dpp)
{
  int pos = 0;
  bool end = false;

  // 空串直接成功，不制造空参数。
  if (str.empty())
    return 0;

  // 兼容带前导问号的查询串。
  if (str[pos] == '?')
    pos++;

  // 每轮先按原始与号切段，避免把编码后的与号当分界。
  while (!end) {
    int fpos = str.find('&', pos);
    // 末段没有分隔符，仍需消费到串尾再结束。
    if (fpos  < pos) {
       end = true;
       fpos = str.size();
    }
    // 先按查询规则解码整段再拆等号，因此编码的等号也可能成为分界。
    std::string nameval = url_decode(str.substr(pos, fpos - pos), true);
    NameVal nv(std::move(nameval));
    int ret = nv.parse();
    // 裸子资源名和显式空值都会进入参数表。
    if (ret >= 0) {
      string& name = nv.get_name();
      // 名称任意位置含此精确片段时，将整个名称转为小写。
      if (name.find("X-Amz-") != string::npos) {
        std::for_each(name.begin(),
          name.end(),
          [](char &c){
            if (c != '-') {
              c = ::tolower(static_cast<unsigned char>(c));
            }
        });
      }
      string& val = nv.get_val();
      static constexpr std::initializer_list<const char*>
          sensitive_keyword_list = {"password"};
      bool is_sensitive = false;
      for (const auto& key : sensitive_keyword_list) {
        if (name.find(key) != std::string::npos) {
          is_sensitive = true;
          break;
        }
      }
      ldpp_dout(dpp, 10) << "name: " << name
                         << " val: " << (is_sensitive ? "****" : val) << dendl;
      // 分类保存原值，后出现的同名参数可以覆盖先前值。
      append(name, val);
    }

    // 从分隔符后一字节继续，末轮由结束标志退出。
    pos = fpos + 1;
  }

  return 0;
}

// 同名项可能存在于多张表，逐表删除但不重算分类标志。
void RGWHTTPArgs::remove(const string& name)
{
  auto val_iter = val_map.find(name);
  if (val_iter != std::end(val_map)) {
    val_map.erase(val_iter);
  }

  // 系统参数即使已经对普通查找可见，也要清理独立副本。
  auto sys_val_iter = sys_val_map.find(name);
  if (sys_val_iter != std::end(sys_val_map)) {
    sys_val_map.erase(sys_val_iter);
  }

  // 同步移除签名使用的子资源条目。
  auto subres_iter = sub_resources.find(name);
  if (subres_iter != std::end(sub_resources)) {
    sub_resources.erase(subres_iter);
  }
}

// 先决定参数可见范围，再提取签名所需的子资源。
void RGWHTTPArgs::append(const string& name, const string& val)
{
  // 保留前缀的内部参数先隔离在系统表中。
  if (name.compare(0, sizeof(RGW_SYS_PARAM_PREFIX) - 1, RGW_SYS_PARAM_PREFIX) == 0) {
    sys_val_map[name] = val;
  } else {
    val_map[name] = val;
  }

// when sub_resources exclusive by object are added, please remember to update obj_sub_resource in RGWHTTPArgs::exist_obj_excl_sub_resource().
  // 列出的子资源保留名称和值，普通参数不会全部参与此表。
  if ((name.compare("acl") == 0) ||
      (name.compare("cors") == 0) ||
      (name.compare("notification") == 0) ||
      (name.compare("location") == 0) ||
      (name.compare("logging") == 0) ||
      (name.compare("usage") == 0) ||
      (name.compare("lifecycle") == 0) ||
      (name.compare("delete") == 0) ||
      (name.compare("uploads") == 0) ||
      (name.compare("partNumber") == 0) ||
      (name.compare("uploadId") == 0) ||
      (name.compare("versionId") == 0) ||
      (name.compare("start-date") == 0) ||
      (name.compare("end-date") == 0) ||
      (name.compare("versions") == 0) ||
      (name.compare("versioning") == 0) ||
      (name.compare("website") == 0) ||
      (name.compare("requestPayment") == 0) ||
      (name.compare("torrent") == 0) ||
      (name.compare("tagging") == 0) ||
      (name.compare("append") == 0) ||
      (name.compare("position") == 0) ||
      (name.compare("policyStatus") == 0) ||
      (name.compare("publicAccessBlock") == 0)) {
    sub_resources[name] = val;
  // 仅对其余以小写字母 r 开头的名称检查响应头覆盖选项。
  } else if (name[0] == 'r') { // root of all evil
    if ((name.compare("response-content-type") == 0) ||
        (name.compare("response-content-language") == 0) ||
        (name.compare("response-expires") == 0) ||
        (name.compare("response-cache-control") == 0) ||
        (name.compare("response-content-disposition") == 0) ||
        (name.compare("response-content-encoding") == 0)) {
      sub_resources[name] = val;
      // 记录曾出现响应修饰项，供后续快速判断。
      has_resp_modifier = true;
    }
  } else if  ((name.compare("subuser") == 0) ||
              (name.compare("key") == 0) ||
              (name.compare("caps") == 0) ||
              (name.compare("index") == 0) ||
              (name.compare("policy") == 0) ||
              (name.compare("quota") == 0) ||
              (name.compare("list") == 0) ||
              (name.compare("object") == 0) ||
              (name.compare("sync") == 0)) {
    // 管理类子资源只记首个名称，签名表中的值固定为空。
    if (!admin_subresource_added) {
      sub_resources[name] = "";
      admin_subresource_added = true;
    }
  }
}

// 从普通可见表借用值，存在标志区分缺项和空串。
const string& RGWHTTPArgs::get(const string& name, bool *exists) const
{
  auto iter = val_map.find(name);
  bool e = (iter != std::end(val_map));
  if (exists)
    *exists = e;
  if (e)
    return iter->second;
  // 缺项返回成员引用，避免返回临时字符串。
  return empty_str;
}

// 将缺项表示为空选项，存在的空串仍有引用。
boost::optional<const std::string&>
RGWHTTPArgs::get_optional(const std::string& name) const
{
  bool exists;
  const std::string& value = get(name, &exists);
  if (exists) {
    return value;
  } else {
    return boost::none;
  }
}

// 严格读取布尔参数，缺项时不改目标值。
int RGWHTTPArgs::get_bool(const string& name, bool *val, bool *exists) const
{
  map<string, string>::const_iterator iter;
  iter = val_map.find(name);
  bool e = (iter != val_map.end());
  if (exists)
    *exists = e;

  // 仅对存在的项检查文本，忽略大小写但不接受数字。
  if (e) {
    const char *s = iter->second.c_str();

    if (strcasecmp(s, "false") == 0) {
      *val = false;
    } else if (strcasecmp(s, "true") == 0) {
      *val = true;
    } else {
      // 参数存在且不合法，调用方仍可从存在标志区分缺项。
      return -EINVAL;
    }
  }

  return 0;
}

// 字符指针形式沿用严格解析和可选的存在标志。
int RGWHTTPArgs::get_bool(const char *name, bool *val, bool *exists) const
{
  string s(name);
  return get_bool(s, val, exists);
}

// 宽松读取把格式错误和缺失都折算为指定默认值。
void RGWHTTPArgs::get_bool(const char *name, bool *val, bool def_val) const
{
  bool exists = false;
  if ((get_bool(name, val, &exists) < 0) ||
      !exists) {
    *val = def_val;
  }
}

// 读取十进制整数，缺失和非法都会填默认值，返回码区分二者。
int RGWHTTPArgs::get_int(const char *name, int *val, int def_val) const
{
  bool exists = false;
  string val_str;
  val_str = get(name, &exists);
  // 缺项属于正常回退。
  if (!exists) {
    *val = def_val;
    return 0;
  }

  string err;

  // 严格转换报错时覆盖转换结果并通知调用方。
  *val = (int)strict_strtol(val_str.c_str(), 10, &err);
  if (!err.empty()) {
    *val = def_val;
    return -EINVAL;
  }
  return 0;
}

// 绕过普通可见表直接读取系统项，返回值为副本。
string RGWHTTPArgs::sys_get(const string& name, bool * const exists) const
{
  const auto iter = sys_val_map.find(name);
  const bool e = (iter != sys_val_map.end());

  if (exists) {
    *exists = e;
  }

  return e ? iter->second : string();
}

// 先看前端安全端口标志，再按配置决定是否采信代理。
bool rgw_transport_is_secure(CephContext *cct, const RGWEnv& env)
{
  const auto& m = env.get_map();
  // frontend connected with ssl
  // 只检查环境键是否存在，不解析其值。
  if (m.count("SERVER_PORT_SECURE")) {
    return true;
  }
  // ignore proxy headers unless explicitly enabled
  // 未信任转发信息时，代理头不能改变传输判定。
  if (!cct->_conf->rgw_trust_forwarded_https) {
    return false;
  }
  // https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/Forwarded
  // Forwarded: by=<identifier>; for=<identifier>; host=<host>; proto=<http|https>
  // 标准转发头按子串匹配协议。
  auto i = m.find("HTTP_FORWARDED");
  if (i != m.end() && i->second.find("proto=https") != std::string::npos) {
    return true;
  }
  // https://developer.mozilla.org/en-US/docs/Web/HTTP/Headers/X-Forwarded-Proto
  // 旧式转发头要求值完整匹配小写协议名。
  i = m.find("HTTP_X_FORWARDED_PROTO");
  if (i != m.end() && i->second == "https") {
    return true;
  }
  return false;
}


namespace {

// 将请求中的身份、桶和访问限制提供给通用授权逻辑。
struct perm_state_from_req_state : public perm_state_base {
  // 借用当前请求以便按需读取未复制的头和参数。
  req_state * const s;
  // 缺桶时使用默认桶信息，仍可进行用户级判断。
  perm_state_from_req_state(req_state * const _s)
    : perm_state_base(_s->cct,
		      _s->env,
		      _s->auth.identity.get(),
		      _s->bucket.get() ? _s->bucket->get_info() : RGWBucketInfo(),
		      _s->bucket_object_ownership,
		      _s->perm_mask,
		      _s->defer_to_bucket_acls,
		      _s->public_access_block),
      s(_s) {}

  // 区分明确接受付费、未声明和声明值无效三种情况。
  std::optional<bool> get_request_payer() const override {
    const char *request_payer = s->info.env->get("HTTP_X_AMZ_REQUEST_PAYER");
    // 请求头优先，只有缺头时才检查查询参数。
    if (!request_payer) {
      bool exists;
      request_payer = s->info.args.get("x-amz-request-payer", &exists).c_str();
      // 两处都缺失表示未同意付费。
      if (!exists) {
        return false;
      }
    }

    // 仅接受不区分大小写的请求者标志，其他值返回空选项。
    if (strcasecmp(request_payer, "requester") == 0) {
      return true;
    }

    return std::nullopt;
  }

  // 将可能缺失的来源头交给桶访问控制表匹配。
  const char *get_referer() const override {
    return s->info.env->get("HTTP_REFERER");
  }
};

// 资源策略缺失时保持未决，存在时同时收集匹配的主体。
Effect eval_or_pass(const DoutPrefixProvider* dpp,
                    const boost::optional<Policy>& policy,
                    const rgw::IAM::Environment& env,
                    boost::optional<const rgw::auth::Identity&> id,
                    const uint64_t op,
                    boost::optional<const ARN&> resource,
                    boost::optional<rgw::auth::Principal>& principal) {
  if (!policy) {
    return Effect::Pass;
  } else {
    return policy->eval(dpp, env, id, op, resource, principal);
  }
}

// 合并同一类策略，显式拒绝优先于任意允许。
Effect eval_identity_or_session_policies(const DoutPrefixProvider* dpp,
			  const vector<Policy>& policies,
                          const rgw::IAM::Environment& env,
                          const uint64_t op,
                          const ARN& arn) {
  // 空集合保持未决，另存先前是否出现允许。
  auto policy_res = Effect::Pass, prev_res = Effect::Pass;
  // 每份身份或会话策略都针对同一操作和资源求值。
  for (auto& policy : policies) {
    boost::optional<rgw::auth::Principal> principal; // ignored
    // 不另传资源主体，命中拒绝即可停止遍历。
    if (policy_res = policy.eval(env, boost::none, op, arn, principal);
        policy_res == Effect::Deny) {
      ldpp_dout(dpp, 10) << __func__ << " Deny from " << policy << dendl;
      return policy_res;
    // 记住允许并继续寻找可能覆盖它的拒绝。
    } else if (policy_res == Effect::Allow) {
      ldpp_dout(dpp, 20) << __func__ << " Allow from " << policy << dendl;
      prev_res = Effect::Allow;
    // 后续未命中不能抹掉先前的允许。
    } else if (policy_res == Effect::Pass && prev_res == Effect::Allow) {
      policy_res = Effect::Allow;
    }
  }
  return policy_res;
}

} // anonymous namespace

// determine whether a request is allowed or denied within an account
// identity_arn is used to match Resource/NotResource arns for identity policy,
// while resource_arn is used to match Resource/NotResource arns for resource
// policy. when the resource policy being evaluated is a role trust policy,
// the given resource_arn must be boost::none
// 合并身份、资源和会话三方结果，保留未决供上层选择回退。
Effect evaluate_iam_policies(
    const DoutPrefixProvider* dpp,
    const rgw::IAM::Environment& env,
    const rgw::auth::Identity& identity,
    bool account_root, uint64_t op,
    const rgw::ARN& identity_arn,
    boost::optional<const ARN&> resource_arn,
    const boost::optional<Policy>& resource_policy,
    const vector<Policy>& identity_policies,
    const vector<Policy>& session_policies,
    bool cross_account)
{
  // 先用身份侧资源名评估调用者自身策略。
  auto identity_res = eval_identity_or_session_policies(
      dpp, identity_policies, env, op, identity_arn);
  // 身份显式拒绝时无需再找其他授权来源。
  if (identity_res == Effect::Deny) {
    ldpp_dout(dpp, 10) << __func__ << ": explicit deny from identity-based policy" << dendl;
    return Effect::Deny;
  }

  // Principal matched by resource policy
  boost::optional<rgw::auth::Principal> principal;
  // 资源侧使用独立的可选资源名，记录授权指向哪类主体。
  auto resource_res = eval_or_pass(dpp, resource_policy, env, identity,
                                   op, resource_arn, principal);
  // 资源拒绝也能覆盖身份允许。
  if (resource_res == Effect::Deny) {
    ldpp_dout(dpp, 10) << __func__ << ": explicit deny from resource-based policy" << dendl;
    return Effect::Deny;
  }

  //Take into account session policies, if the identity making a request is a role
  // 有会话策略时在此分支内完成裁决，不进入后面的根身份兜底。
  if (!session_policies.empty()) {
    // 会话限制与身份策略使用同一个资源名。
    auto session_res = eval_identity_or_session_policies(
        dpp, session_policies, env, op, identity_arn);
    // 会话显式拒绝不能由资源授权抵消。
    if (session_res == Effect::Deny) {
      ldpp_dout(dpp, 10) << __func__ << ": explicit deny from session policy" << dendl;
      return Effect::Deny;
    }
    // 身份与会话均允许时已满足交集要求。
    if (session_res == Effect::Allow && identity_res == Effect::Allow) {
      ldpp_dout(dpp, 10) << __func__ << ": allowed by session and identity-based policy" << dendl;
      return Effect::Allow;
    }
    // 交集未通过时还要区分资源策略直接授予了谁。
    if (principal) {
      if (principal->is_role()) {
        //Intersection of session policy and identity policy plus intersection of session policy and bucket policy
        // 授权给角色本身仍要求会话策略允许。
        if (session_res == Effect::Allow && resource_res == Effect::Allow) {
          ldpp_dout(dpp, 10) << __func__ << ": allowed by session and resource-based policy" << dendl;
          return Effect::Allow;
        }
      }
      // tenanted roles may also match the user principal that assumed the role
      // 直接授予角色会话或用户时，只需资源允许且此前没有显式拒绝。
      if (principal->is_assumed_role() || principal->is_user()) {
        //Intersection of session policy and identity policy plus bucket policy
        if (resource_res == Effect::Allow) {
          ldpp_dout(dpp, 10) << __func__ << ": allowed by resource-based policy" << dendl;
          return Effect::Allow;
        }
      }
    }
    ldpp_dout(dpp, 10) << __func__ << ": implicit deny from session policy" << dendl;
    // 无适用授权时保留未决，不把缺少允许等同于显式拒绝。
    return Effect::Pass;
  }

  // unless granted to the account principal, Allow from resource policy
  // overrides implicit deny from identity. but only same-account evaluation
  // considers both
  // 无会话限制时先判断资源侧授权能否独立生效。
  if (resource_res == Effect::Allow) {
    // 同账户授予账户主体时仍需继续检查身份授权或根身份。
    if (!cross_account && principal && principal->is_account()) {
      ldpp_dout(dpp, 10) << __func__ << ": account principal allowed by "
          "resource-based policy, but identity-based policy still required" << dendl;
    } else {
      ldpp_dout(dpp, 10) << __func__ << ": allowed by resource-based policy" << dendl;
      return Effect::Allow;
    }
  }

  // 身份明确允许可独立通过此阶段。
  if (identity_res == Effect::Allow) {
    ldpp_dout(dpp, 10) << __func__ << ": allowed by identity-based policy" << dendl;
    return Effect::Allow;
  }

  // 根身份只在此前没有显式拒绝且未进入会话分支时兜底。
  if (account_root) {
    ldpp_dout(dpp, 10) << __func__ << ": granted to account root" << dendl;
    return Effect::Allow;
  }

  ldpp_dout(dpp, 10) << __func__ << ": implicit deny from identity-based policy" << dendl;
  return Effect::Pass;
}

// 用户级操作没有资源策略，按是否强制策略决定能否再查访问控制表。
bool verify_user_permission(const DoutPrefixProvider* dpp,
                            perm_state_base * const s,
                            const RGWAccessControlPolicy& user_acl,
                            const vector<rgw::IAM::Policy>& user_policies,
                            const vector<rgw::IAM::Policy>& session_policies,
                            const rgw::ARN& res,
                            const uint64_t op,
                            bool mandatory_policy)
{
  const bool account_root = (s->identity->get_identity_type() == TYPE_ROOT);
  constexpr bool cross_account = false;
  // 此处按非跨账户求值，身份和会话均针对传入资源。
  const auto effect = evaluate_iam_policies(dpp, s->env, *s->identity,
                                            account_root, op, res, res, {},
                                            user_policies, session_policies,
                                            cross_account);
  // 显式拒绝阻止继续查表。
  if (effect == Effect::Deny) {
    return false;
  }
  // 明确允许时无需再转换权限位。
  if (effect == Effect::Allow) {
    return true;
  }

  // 强制策略模式下未决也视为无权。
  if (mandatory_policy) {
    // no policies, and policy is mandatory
    ldpp_dout(dpp, 20) << "no policies for a policy mandatory op " << op << dendl;
    return false;
  }

  // 只有可回退时才将操作号映射为传统权限位。
  auto perm = op_to_perm(op);

  return verify_user_permission_no_policy(dpp, s, user_acl, perm);
}

// 仅将没有完整控制掩码的 Keystone 身份视为受限。
bool is_capped_keystone_identity(uint32_t perm_mask,
                                 const rgw::auth::Identity& identity)
{
  return perm_mask != RGW_PERM_FULL_CONTROL &&
         identity.get_identity_type() == TYPE_KEYSTONE;
}

// 核验所有者快捷授权是否还受身份掩码约束。
bool verify_owner_permission(const rgw::auth::Identity& identity,
                             uint32_t perm_mask,
                             const rgw_owner& owner, uint32_t perm)
{
  // 非所有者不能通过这条快捷路径。
  if (!identity.is_owner_of(owner))
    return false;
  // 受限所有者也必须覆盖请求的全部权限位。
  if (is_capped_keystone_identity(perm_mask, identity))
    return (perm & perm_mask) == perm;
  return true;
}

// 在没有策略裁决时检查用户级授权。
bool verify_user_permission_no_policy(const DoutPrefixProvider* dpp,
                                      struct perm_state_base * const s,
                                      const RGWAccessControlPolicy& user_acl,
                                      const int perm)
{
  // 角色不能借用空账户访问控制表的默认许可。
  if (s->identity->get_identity_type() == TYPE_ROLE)
    return false;

  /* A capped Keystone identity must not pass the account-scoped
   * default-allows below (CreateBucket, Swift account metadata,
   * bulk-upload container creation). Enforce the mask before the empty-ACL
   * shortcut. A bucket policy naming the user is evaluated earlier in
   * verify_user_permission() and is unaffected. */
  // 在空表放行之前先拦住超出 Keystone 掩码的操作。
  if (is_capped_keystone_identity(s->perm_mask, *s->identity) &&
      (perm & (int)s->perm_mask) != perm)
    return false;

  /* S3 doesn't support account ACLs, so user_acl will be uninitialized. */
  // 以表中所有者为空识别未初始化的账户访问控制表。
  if (user_acl.get_owner().empty())
    return true;

  // 有账户访问控制表时先检查请求身份的权限上限。
  if ((perm & (int)s->perm_mask) != perm)
    return false;

  // 只让授权表核对本次所需位。
  return user_acl.verify_permission(dpp, *s->identity, perm, perm);
}

// 从当前请求取出身份策略和会话策略进行用户级鉴权。
bool verify_user_permission(const DoutPrefixProvider* dpp,
                            req_state * const s,
                            const rgw::ARN& res,
                            const uint64_t op,
                            bool mandatory_policy)
{
  perm_state_from_req_state ps(s);

  // 属于账户的身份强制要求策略裁决，即使调用方允许回退。
  if (s->auth.identity->get_account()) {
    // account users always require an Allow from identity-based policy
    mandatory_policy = true;
  }
  return verify_user_permission(dpp, &ps, s->user_acl, s->iam_identity_policies, s->session_policies, res, op, mandatory_policy);
}

// 用当前用户访问控制表直接核对权限位。
bool verify_user_permission_no_policy(const DoutPrefixProvider* dpp, 
                                      req_state * const s,
                                      const int perm)
{
  perm_state_from_req_state ps(s);
  return verify_user_permission_no_policy(dpp, &ps, s->user_acl, perm);
}

// 对通用资源保留三态结果，跨账户时分别要求身份侧和资源侧授权。
Effect evaluate_resource_permission(
    const DoutPrefixProvider* dpp,
    const rgw::IAM::Environment& env,
    const rgw::auth::Identity& identity,
    uint64_t op,
    const rgw::ARN& identity_arn,
    boost::optional<const rgw::ARN&> resource_arn,
    const rgw_owner& resource_owner,
    const boost::optional<rgw::IAM::Policy>& resource_policy,
    const std::vector<rgw::IAM::Policy>& identity_policies,
    const std::vector<rgw::IAM::Policy>& session_policies)
{
  ldpp_dout(dpp, 16) << __func__ << ": policy: " << resource_policy
      << " resource: " << identity_arn << dendl;

  // 只有带账户的身份进入账户所有权判断。
  if (identity.get_account()) {
    const bool account_root = (identity.get_identity_type() == TYPE_ROOT);
    // 目标不属于当前身份时拆开两侧，防止单侧允许直接放行。
    if (!identity.is_owner_of(resource_owner)) {
      ldpp_dout(dpp, 4) << "cross-account request for resource owner "
          << resource_owner << " != " << identity.get_aclowner().id << dendl;
      constexpr bool cross_account = true;
      // cross-account requests evaluate the identity-based policies separately
      // from the resource-based policies and require Allow from both
      // 身份侧不传资源策略，保留根身份和会话约束。
      const auto identity_res = evaluate_iam_policies(
          dpp, env, identity, account_root, op, identity_arn, resource_arn,
          {}, identity_policies, session_policies, cross_account);
      // 身份拒绝可直接终止，未决仍要检查资源是否拒绝。
      if (identity_res == rgw::IAM::Effect::Deny) {
        return Effect::Deny;
      }
      boost::optional<rgw::auth::Principal> principal; // ignored
      // 单独评估资源对当前主体的授权。
      const auto resource_res = eval_or_pass(dpp, resource_policy, env, identity,
                                             op, resource_arn, principal);
      // 资源明确拒绝优先于身份结果。
      if (resource_res == Effect::Deny) {
        ldpp_dout(dpp, 10) << __func__ << ": explicit deny from resource-based policy" << dendl;
        return Effect::Deny;
      }
      // 资源未表态时，即使身份允许也只返回未决。
      if (resource_res == Effect::Pass) {
        ldpp_dout(dpp, 10) << __func__ << ": implicit deny from resource-based policy" << dendl;
        return Effect::Pass;
      }
      // 资源已允许，最终结果取决于身份侧。
      return identity_res;
    } else {
      // require an Allow from either identity- or resource-based policy
      constexpr bool cross_account = false;
      // 同账户可在一次求值中合并各来源。
      return evaluate_iam_policies(
          dpp, env, identity, account_root, op, identity_arn, resource_arn,
          resource_policy, identity_policies, session_policies, cross_account);
    }
  }

  // 无账户身份既不启用根权限也不拆分跨账户判断。
  constexpr bool account_root = false;
  constexpr bool cross_account = false;
  return evaluate_iam_policies(
      dpp, env, identity, account_root, op, identity_arn, resource_arn,
      resource_policy, identity_policies, session_policies, cross_account);
}

// 将三态收紧为布尔许可，未决不触发额外查表。
bool verify_resource_permission(
    const DoutPrefixProvider* dpp,
    const rgw::IAM::Environment& env,
    const rgw::auth::Identity& identity,
    uint64_t op,
    const rgw::ARN& identity_arn,
    boost::optional<const rgw::ARN&> resource_arn,
    const rgw_owner& resource_owner,
    const boost::optional<rgw::IAM::Policy>& resource_policy,
    const std::vector<rgw::IAM::Policy>& identity_policies,
    const std::vector<rgw::IAM::Policy>& session_policies)
{
  return Effect::Allow == evaluate_resource_permission(
      dpp, env, identity, op, identity_arn,
      resource_arn, resource_owner, resource_policy,
      identity_policies, session_policies);
}

// 判断付费桶访问前提，满足后仍要检查操作权限。
bool verify_requester_payer_permission(const perm_state_base *s)
{
  // 桶未要求请求者付费时免去声明。
  if (!s->bucket_info.requester_pays)
    return true;

  // 桶所有者访问自己的桶无需另行接受付费。
  if (s->identity->is_owner_of(s->bucket_info.owner))
    return true;

  // 匿名访问无法承担请求费用。
  if (s->identity->is_anonymous()) {
    return false;
  }

  // 缺失声明与无效声明均不能通过，只有明确同意才放行。
  auto request_payer = s->get_request_payer();
  if (request_payer) {
    return *request_payer;
  }

  return false;
}

// 针对传入的一组桶授权来源裁决一次，跨账户调用方会分两次传入。
bool verify_bucket_permission(const DoutPrefixProvider* dpp,
                              const perm_state_base * const s,
                              const rgw::ARN& arn,
                              bool account_root,
                              const RGWAccessControlPolicy& user_acl,
                              const RGWAccessControlPolicy& bucket_acl,
			      const boost::optional<Policy>& bucket_policy,
                              const vector<Policy>& identity_policies,
                              const vector<Policy>& session_policies,
                              const uint64_t op,
                              bool cross_account,
                              bool* granted_by_acl)
{
  // 付费要求先于策略判断，策略允许也不能跳过。
  if (!verify_requester_payer_permission(s))
    return false;

  if (bucket_policy) {
    ldpp_dout(dpp, 16) << __func__ << ": policy: " << bucket_policy.get()
		       << " resource: " << arn << dendl;
  }

  // If RestrictPublicBuckets is enabled and the bucket policy allows public access,
  // deny the request if the requester is not in the bucket owner account
  // 启用公开桶限制且策略公开时，拒绝非桶所有者。
  if (s->public_access_block.RestrictPublicBuckets &&
      bucket_policy && rgw::IAM::is_public(dpp, *bucket_policy) &&
      !s->identity->is_owner_of(s->bucket_info.owner)) {
    ldpp_dout(dpp, 10) << __func__ << ": public policies are blocked by the RestrictPublicBuckets block public access setting" << dendl;
    return false;
  }

  // 两侧都匹配调用方传入的 ARN，普通 PUT 在这里传入目标对象的 ARN。
  const auto effect = evaluate_iam_policies(
      dpp, s->env, *s->identity, account_root, op, arn, arn,
      bucket_policy, identity_policies, session_policies, cross_account);
  // 明确拒绝时不能再靠访问控制表放行。
  if (effect == Effect::Deny) {
    return false;
  }
  // 策略允许直接返回，不设置访问控制表授权标志。
  if (effect == Effect::Allow) {
    return true;
  }

  // 未决才转成桶权限位，沿用调用方实际传入的两张表。
  const auto perm = op_to_perm(op);
  return verify_bucket_permission_no_policy(dpp, s, user_acl, bucket_acl, perm, granted_by_acl);
}

// 先核对期望桶主，再依据账户归属组合桶授权来源。
bool verify_bucket_permission(const DoutPrefixProvider* dpp,
                              req_state * const s,
                              const rgw::ARN& arn,
                              const RGWAccessControlPolicy& user_acl,
                              const RGWAccessControlPolicy& bucket_acl,
			      const boost::optional<Policy>& bucket_policy,
                              const vector<Policy>& user_policies,
                              const vector<Policy>& session_policies,
                              const uint64_t op)
{
  perm_state_from_req_state ps(s);
  // 从原请求环境取期望值，缺头不施加此约束。
  auto expected = s->info.env->get("HTTP_X_AMZ_EXPECTED_BUCKET_OWNER");

  // 比较实际桶主的协议标识，失配在策略求值前失败。
  if (expected && expected != to_expected_bucket_owner(s->bucket->get_owner())) {
    ldpp_dout(dpp, 4) << "ERROR: The expected-source-bucket-owner does not match bucket owner." << dendl;
    return false;
  }

  // 账户身份按桶的所有者决定是否需要两侧独立授权。
  if (ps.identity->get_account()) {
    const bool account_root = (ps.identity->get_identity_type() == TYPE_ROOT);
    if (!ps.identity->is_owner_of(s->bucket_owner.id)) {
      ldpp_dout(dpp, 4) << "cross-account request for bucket owner "
          << s->bucket_owner.id << " != " << s->owner.id << dendl;
      constexpr bool cross_account = true;
      // cross-account requests evaluate the identity-based policies separately
      // from the resource-based policies and require Allow from both
      // 跨账户先只传身份和会话策略，失败会短路第二次判断。
      return verify_bucket_permission(dpp, &ps, arn, account_root, {}, {}, {},
                                      user_policies, session_policies, op,
                                      cross_account, &s->granted_by_acl)
          // 资源侧去掉根身份特权和身份策略，独立核对桶策略与授权表。
          && verify_bucket_permission(dpp, &ps, arn, false, user_acl,
                                      bucket_acl, bucket_policy, {}, {}, op,
                                      cross_account, &s->granted_by_acl);
    } else {
      constexpr bool cross_account = false;
      // don't consult acls for same-account access. require an Allow from
      // either identity- or resource-based policy
      // 同账户合并策略，传空表以免沿用请求中的传统授权。
      return verify_bucket_permission(dpp, &ps, arn, account_root, {}, {},
                                      bucket_policy, user_policies,
                                      session_policies, op,
                                      cross_account, &s->granted_by_acl);
    }
  }
  // 非账户身份保留用户和桶两张表作为未决时的后备。
  constexpr bool account_root = false;
  constexpr bool cross_account = false;
  return verify_bucket_permission(dpp, &ps, arn, account_root,
                                  user_acl, bucket_acl,
                                  bucket_policy, user_policies,
                                  session_policies, op,
                                  cross_account, &s->granted_by_acl);
}

// 在给定权限上限内按桶表、用户表的顺序查找授权。
bool verify_bucket_permission_no_policy(const DoutPrefixProvider* dpp,
                                        const perm_state_base * const ps,
					const RGWAccessControlPolicy& user_acl,
					const RGWAccessControlPolicy& bucket_acl,
					const int perm, bool* granted_by_acl)
{
  // 任一所需位超出掩码就直接拒绝。
  if ((perm & (int)ps->perm_mask) != perm)
    return false;

  // 桶表同时考虑来源头以及是否忽略公开授权。
  if (bucket_acl.verify_permission(dpp, *ps->identity, perm, perm,
                                   ps->get_referer(),
                                   ps->public_access_block.IgnorePublicAcls)) {
    ldpp_dout(dpp, 10) << __func__ << ": granted by bucket acl" << dendl;
    // 仅在授权成功且调用方需要追踪时置位，不重置此前结果。
    if (granted_by_acl) {
      *granted_by_acl = true;
    }
    return true;
  }
  // 桶表未授予时再查用户表，任一命中即可。
  if (user_acl.verify_permission(dpp, *ps->identity, perm, perm)) {
    ldpp_dout(dpp, 10) << __func__ << ": granted by user acl" << dendl;
    if (granted_by_acl) {
      *granted_by_acl = true;
    }
    return true;
  }
  return false;
}

// 用指定两张表检查权限并把授权来源写回请求，此入口不另查付费。
bool verify_bucket_permission_no_policy(const DoutPrefixProvider* dpp, req_state * const s,
					const RGWAccessControlPolicy& user_acl,
					const RGWAccessControlPolicy& bucket_acl,
					const int perm)
{
  perm_state_from_req_state ps(s);
  return verify_bucket_permission_no_policy(dpp,
                                            &ps,
                                            user_acl,
                                            bucket_acl,
                                            perm, &s->granted_by_acl);
}

// 使用请求自带授权表的入口还要检查请求者付费。
bool verify_bucket_permission_no_policy(const DoutPrefixProvider* dpp, req_state * const s, const int perm)
{
  perm_state_from_req_state ps(s);

  // 未确认承担费用时终止，避免仅凭表项通过。
  if (!verify_requester_payer_permission(&ps))
    return false;

  // 将请求中已加载的用户和桶授权表交给掩码检查。
  return verify_bucket_permission_no_policy(dpp,
                                            &ps,
                                            s->user_acl,
                                            s->bucket_acl,
                                            perm, &s->granted_by_acl);
}

// 对指定桶资源名复用请求中已加载的策略和授权表。
bool verify_bucket_permission(const DoutPrefixProvider* dpp, req_state* s,
                              const rgw::ARN& arn, uint64_t op)
{
  return verify_bucket_permission(dpp, s, arn, s->user_acl, s->bucket_acl,
                                  s->iam_policy, s->iam_identity_policies,
                                  s->session_policies, op);
}

// 从当前桶构造资源名，调用方只需给出操作号。
bool verify_bucket_permission(const DoutPrefixProvider* dpp, req_state* s, uint64_t op)
{
  // 缺少可用桶时直接拒绝，无法构造有效目标。
  if (rgw::sal::Bucket::empty(s->bucket)) {
    // request is missing a bucket name
    return false;
  }
  return verify_bucket_permission(dpp, s, ARN(s->bucket->get_key()), op);
}


// 只在配置模式与本次尝试一致时把对象权限交给桶表判断。
static inline bool check_deferred_bucket_only_acl(const DoutPrefixProvider* dpp,
                                                  struct perm_state_base * const ps,
						  const RGWAccessControlPolicy& user_acl,
						  const RGWAccessControlPolicy& bucket_acl,
						  const uint8_t deferred_check,
						  const int perm, bool* granted_by_acl = nullptr)
{
  // 权限状态的委托字段为布尔值，非零模式在构造时已折为一。
  return (ps->defer_to_bucket_acls == deferred_check \
	  && verify_bucket_permission_no_policy(dpp, ps, user_acl, bucket_acl, perm,
                                                granted_by_acl));
}

// 针对单个对象求值，付费与公开访问限制仍取自所属桶。
bool verify_object_permission(const DoutPrefixProvider* dpp, struct perm_state_base * const ps,
			      const rgw_obj& obj, bool account_root,
                              const RGWAccessControlPolicy& user_acl,
                              const RGWAccessControlPolicy& bucket_acl,
                              const RGWAccessControlPolicy& object_acl,
                              const boost::optional<Policy>& bucket_policy,
                              const vector<Policy>& identity_policies,
                              const vector<Policy>& session_policies,
                              const uint64_t op,
                              bool cross_account,
                              bool* granted_by_acl)
{
  // 即便对象本身有授权也需先通过付费检查。
  if (!verify_requester_payer_permission(ps))
    return false;

  // If RestrictPublicBuckets is enabled and the bucket policy allows public access,
  // deny the request if the requester is not in the bucket owner account
  // 公开桶限制依据桶所有权判断，与对象归属的跨账户分支分开。
  if (ps->public_access_block.RestrictPublicBuckets &&
      bucket_policy && rgw::IAM::is_public(dpp, *bucket_policy) &&
      !ps->identity->is_owner_of(ps->bucket_info.owner)) {
    ldpp_dout(dpp, 10) << __func__ << ": public policies are blocked by the RestrictPublicBuckets block public access setting" << dendl;
    return false;
  }

  // 将对象键纳入资源名，避免只按桶范围匹配。
  const auto arn = rgw::ARN(obj);
  const auto effect = evaluate_iam_policies(
      dpp, ps->env, *ps->identity, account_root, op, arn, arn,
      bucket_policy, identity_policies, session_policies, cross_account);
  // 策略拒绝阻断所有后续对象授权表检查。
  if (effect == Effect::Deny) {
    return false;
  }
  // 策略已经允许时不再查对象表。
  if (effect == Effect::Allow) {
    return true;
  }

  // 未决才映射到权限位并尝试桶、对象和用户授权。
  const auto perm = op_to_perm(op);
  return verify_object_permission_no_policy(dpp, ps, user_acl, bucket_acl,
                                            object_acl, perm, granted_by_acl);
}

// 对指定对象选择账户授权路径，同时校验请求指明的桶主。
bool verify_object_permission(const DoutPrefixProvider* dpp, req_state * const s,
			      const rgw_obj& obj,
                              const RGWAccessControlPolicy& user_acl,
                              const RGWAccessControlPolicy& bucket_acl,
                              const RGWAccessControlPolicy& object_acl,
                              const boost::optional<Policy>& bucket_policy,
                              const vector<Policy>& identity_policies,
                              const vector<Policy>& session_policies,
                              const uint64_t op)
{
  perm_state_from_req_state ps(s);
  auto expected = s->info.env->get("HTTP_X_AMZ_EXPECTED_BUCKET_OWNER");

  // 期望头针对请求桶，不能拿对象所有者代替。
  if (expected && expected != to_expected_bucket_owner(s->bucket->get_owner())) {
    ldpp_dout(dpp, 4) << "ERROR: The expected-source-bucket-owner does not match bucket owner." << dendl;
    return false;
  }

  // 账户身份需要先确定本次授权的资源归属。
  if (ps.identity->get_account()) {
    const bool account_root = (ps.identity->get_identity_type() == TYPE_ROOT);

    // 对象表没有所有者时才回退到桶主。
    const rgw_owner& object_owner = !object_acl.get_owner().empty() ?
        object_acl.get_owner().id : s->bucket_owner.id;
    // 按对象归属拆分跨账户判断，即使桶主与对象所有者不同。
    if (!ps.identity->is_owner_of(object_owner)) {
      ldpp_dout(dpp, 4) << "cross-account request for object owner "
          << object_owner << " != " << s->owner.id << dendl;
      constexpr bool cross_account = true;
      // cross-account requests evaluate the identity-based policies separately
      // from the resource-based policies and require Allow from both
      // 身份侧清空所有资源授权来源，先验证调用者自身资格。
      return verify_object_permission(dpp, &ps, obj, account_root, {}, {}, {}, {},
                                      identity_policies, session_policies, op,
                                      cross_account, &s->granted_by_acl)
          // 身份侧通过后，资源侧只使用三张授权表及桶策略。
          && verify_object_permission(dpp, &ps, obj, false,
                                      user_acl, bucket_acl, object_acl,
                                      bucket_policy, {}, {}, op,
                                      cross_account, &s->granted_by_acl);
    } else {
      constexpr bool cross_account = false;
      // don't consult acls for same-account access. require an Allow from
      // either identity- or resource-based policy
      // 同账户仅组合策略，不带入实际访问控制表。
      return verify_object_permission(dpp, &ps, obj, account_root, {}, {}, {},
                                      bucket_policy, identity_policies,
                                      session_policies, op,
                                      cross_account, &s->granted_by_acl);
    }
  }
  // 无账户身份保留对象表等传统授权来源。
  constexpr bool account_root = false;
  constexpr bool cross_account = false;
  return verify_object_permission(dpp, &ps, obj, account_root,
                                  user_acl, bucket_acl,
                                  object_acl, bucket_policy,
                                  identity_policies, session_policies, op,
                                  cross_account, &s->granted_by_acl);
}

// 策略未决后依次尝试配置的桶委托、对象授权和 Swift 兼容路径。
bool verify_object_permission_no_policy(const DoutPrefixProvider* dpp,
                                        struct perm_state_base * const ps,
					const RGWAccessControlPolicy& user_acl,
					const RGWAccessControlPolicy& bucket_acl,
					const RGWAccessControlPolicy& object_acl,
					const int perm, bool *granted_by_acl)
{
  // 两种非零配置在权限上下文中都变为一，只能匹配第一项，按原权限回查桶和用户授权表。
  if (check_deferred_bucket_only_acl(dpp, ps, user_acl, bucket_acl, RGW_DEFER_TO_BUCKET_ACLS_RECURSE, perm, granted_by_acl) ||
      check_deferred_bucket_only_acl(dpp, ps, user_acl, bucket_acl, RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL, RGW_PERM_FULL_CONTROL, granted_by_acl)) {
    return true;
  }

  // object ACLs don't apply for BucketOwnerEnforced
  // 桶主强制拥有对象时跳过对象表，其他模式按掩码和公开授权限制判断。
  if (ps->bucket_object_ownership != rgw::s3::ObjectOwnership::BucketOwnerEnforced &&
      object_acl.verify_permission(dpp, *ps->identity, ps->perm_mask, perm,
                                   nullptr, /* http referrer */
                                   ps->public_access_block.IgnorePublicAcls)) {
    ldpp_dout(dpp, 10) << __func__ << ": granted by object acl" << dendl;
    // 对象表实际放行才记录授权来源。
    if (granted_by_acl) {
      *granted_by_acl = true;
    }
    return true;
  }

  // 未启用 Swift 授权时到此即拒绝。
  if (!ps->cct->_conf->rgw_enforce_swift_acls)
    return false;

  // 转换为 Swift 专用位之前先用原权限核对身份上限。
  if ((perm & (int)ps->perm_mask) != perm)
    return false;

  int swift_perm = 0;
  // 读取对象或读取授权表均映射为容器内对象读权限。
  if (perm & (RGW_PERM_READ | RGW_PERM_READ_ACP))
    swift_perm |= RGW_PERM_READ_OBJS;
  // 写操作另加容器内对象写权限。
  if (perm & RGW_PERM_WRITE)
    swift_perm |= RGW_PERM_WRITE_OBJS;

  // 无可映射权限时不能用空掩码放行。
  if (!swift_perm)
    return false;

  /* we already verified the user mask above, so we pass swift_perm as the mask here,
     otherwise the mask might not cover the swift permissions bits */
  // 以转换后的权限检查桶表，并传入请求来源。
  if (bucket_acl.verify_permission(dpp, *ps->identity, swift_perm, swift_perm,
                                   ps->get_referer())) {
    ldpp_dout(dpp, 10) << __func__ << ": granted by bucket acl" << dendl;
    if (granted_by_acl) {
      *granted_by_acl = true;
    }
    return true;
  }
  // 桶表未通过时最后尝试用户表，成功同样记录来源。
  if (user_acl.verify_permission(dpp, *ps->identity, swift_perm, swift_perm)) {
    ldpp_dout(dpp, 10) << __func__ << ": granted by user acl" << dendl;
    if (granted_by_acl) {
      *granted_by_acl = true;
    }
    return true;
  }
  return false;
}

// 直接检查对象权限位时仍需满足桶的付费要求。
bool verify_object_permission_no_policy(const DoutPrefixProvider* dpp, req_state *s, int perm)
{
  perm_state_from_req_state ps(s);

  if (!verify_requester_payer_permission(&ps))
    return false;

  // 使用请求中三张授权表并回写是否由表授权。
  return verify_object_permission_no_policy(dpp,
                                            &ps,
                                            s->user_acl,
                                            s->bucket_acl,
                                            s->object_acl,
                                            perm, &s->granted_by_acl);
}

// 用请求当前的桶键、对象键以及已加载策略发起完整对象鉴权。
bool verify_object_permission(const DoutPrefixProvider* dpp, req_state *s, uint64_t op)
{
  return verify_object_permission(dpp, s,
                                  rgw_obj(s->bucket->get_key(), s->object->get_key()),
                                  s->user_acl,
                                  s->bucket_acl,
                                  s->object_acl,
                                  s->iam_policy,
                                  s->iam_identity_policies,
                                  s->session_policies,
                                  op);
}


// 保留期已过或获准绕过治理保留时，仍须通过法律保留检查。
int verify_object_lock(const DoutPrefixProvider* dpp, const rgw::sal::Attrs& attrs, const bool bypass_perm, const bool bypass_governance_mode) {
  auto aiter = attrs.find(RGW_ATTR_OBJECT_RETENTION);
  // 缺少保留期属性时仍需检查法律保留。
  if (aiter != attrs.end()) {
    RGWObjectRetention obj_retention;
    try {
      // 属性解码失败返回存储错误，不能当成没有保护。
      decode(obj_retention, aiter->second);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: failed to decode RGWObjectRetention" << dendl;
      return -EIO;
    }
    // 截止时间转成秒后严格晚于当前时间才限制操作。
    if (ceph::real_clock::to_time_t(obj_retention.get_retain_until_date()) > ceph_clock_now()) {
      // 仅治理模式同时具备绕过权限和显式绕过请求才可越过保留期。
      if (obj_retention.get_mode().compare("GOVERNANCE") != 0 || !bypass_perm || !bypass_governance_mode) {
        return -EACCES;
      }
    }
  }
  // 即使成功绕过治理保留，也要独立核验法律保留。
  aiter = attrs.find(RGW_ATTR_OBJECT_LEGAL_HOLD);
  if (aiter != attrs.end()) {
    RGWObjectLegalHold obj_legal_hold;
    try {
      // 法律保留属性损坏同样按读失败返回。
      decode(obj_legal_hold, aiter->second);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: failed to decode RGWObjectLegalHold" << dendl;
      return -EIO;
    }
    // 启用法律保留时无条件拒绝，治理绕过参数对此无效。
    if (obj_legal_hold.is_enabled()) {
      return -EACCES;
    }
  }

  return 0;
}


// 用单字节索引查出百分号编码的半字节值。
class HexTable
{
  // 为所有可能的输入字节预留位置。
  char table[256];

public:
  // 先标记为无效，再分别填入数字和两种大小写的十六进制字母。
  HexTable() {
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(table, -1, sizeof(table));
    int i;
    for (i = '0'; i<='9'; i++)
      table[i] = i - '0';
    for (i = 'A'; i<='F'; i++)
      table[i] = i - 'A' + 0xa;
    for (i = 'a'; i<='f'; i++)
      table[i] = i - 'a' + 0xa;
  }

  // 转成无符号字节再索引，避免高位字节产生负下标。
  char to_num(char c) {
    return table[static_cast<unsigned char>(c)];
  }
};

// 首次转换时初始化共享只读查找表。
static char hex_to_num(char c)
{
  static HexTable hex_table;
  return hex_table.to_num(c);
}

// 按路径或查询语义逐字节还原转义，遇到原始问号后切换模式。
std::string url_decode(const std::string_view& src_str, bool in_query)
{
  std::string dest_str;
  dest_str.reserve(src_str.length() + 1);

  // 普通字符消耗一字节，完整百分号编码消耗三字节。
  for (auto src = std::begin(src_str); src != std::end(src_str); ++src) {
    if (*src != '%') {
      if (!in_query || *src != '+') {
        // 只有直接出现的问号切换模式，解码出的问号不会回到此分支。
        if (*src == '?') {
          in_query = true;
        }
        dest_str.push_back(*src);
      } else {
        // 查询区域中的加号表示空格，路径中的加号原样保留。
        dest_str.push_back(' ');
      }
    } else {
      /* 3 == strlen("%%XX") */
      // 不足三字节时停止并返回已解码前缀。
      if (std::distance(src, std::end(src_str)) < 3) {
        break;
      }

      src++;
      // 分别读取高低四位，循环末尾再越过第二个数字。
      const char c1 = hex_to_num(*src++);
      const char c2 = hex_to_num(*src);
      // 查表得到负值时丢弃全部结果，与尾部截断不同。
      if (c1 < 0 || c2 < 0) {
        return std::string();
      } else {
        dest_str.push_back(c1 << 4 | c2);
      }
    }
  }
 
  return dest_str;
}

// 将无符号字节转成百分号和两位大写十六进制并追加。
void rgw_uri_escape_char(char c, string& dst)
{
  char buf[16];
  snprintf(buf, sizeof(buf), "%%%.2X", (int)(unsigned char)c);
  dst.append(buf);
}

// 判断单个字节能否按网关的 URL 规则原样传输。
static bool char_needs_url_encoding(char c)
{
  // 空格、控制字节和非 ASCII 字节均需转义。
  if (c <= 0x20 || c >= 0x7f)
    return true;

  // 逐项识别会影响分隔或解析的标点。
  switch (c) {
    case 0x22:
    case 0x23:
    case 0x25:
    case 0x26:
    case 0x2B:
    case 0x2C:
    case 0x2F:
    case 0x3A:
    case 0x3B:
    case 0x3C:
    case 0x3E:
    case 0x3D:
    case 0x3F:
    case 0x40:
    case 0x5B:
    case 0x5D:
    case 0x5C:
    case 0x5E:
    case 0x60:
    case 0x7B:
    case 0x7D:
      return true;
  }
  return false;
}

// 将编码结果追加到目标串，调用方选择是否保留斜杠。
void url_encode(const string& src, string& dst, bool encode_slash)
{
  const char *p = src.c_str();
  // 按长度遍历，内嵌零字节也会被编码。
  for (unsigned i = 0; i < src.size(); i++, p++) {
    // 保留斜杠的选项优先于通用转义表。
    if ((!encode_slash && *p == 0x2F) || !char_needs_url_encoding(*p)) {
      dst.append(p, 1);
    }else {
      rgw_uri_escape_char(*p, dst);
    }
  }
}

// 返回独立字符串，斜杠规则与追加版本一致。
std::string url_encode(const std::string& src, bool encode_slash)
{
  std::string dst;
  url_encode(src, dst, encode_slash);

  return dst;
}

// 按优先顺序只删除一个匹配片段，查找位置不限定在开头。
std::string url_remove_prefix(const std::string& url)
{
  std::string dst = url;
  auto pos = dst.find("http://");
  // 仅未找到明文协议时再找安全协议。
  if (pos == std::string::npos) {
    pos = dst.find("https://");
    if (pos != std::string::npos) {
      dst.erase(pos, 8);
    } else {
      // 两种协议都缺失时才尝试移除站点前缀。
      pos = dst.find("www.");
      if (pos != std::string::npos) {
        dst.erase(pos, 4);
      }
    }
  } else {
    dst.erase(pos, 7);
  }

  return dst;
}

// 将路径作为一个整体编码，点和斜杠都不能保留为路径语法。
void path_encode(const std::string& src, std::string& dst)
{
  const char *p = src.c_str();
  // 先清空输出，源和目标应使用不同存储。
  dst.clear();

  for (unsigned i = 0; i < src.size(); i++, p++) {
    /* For paths, always encode '.' and '/' */
    // 点号另行处理，斜杠已包含在通用转义表中。
    if ((*p == 0x2E) || char_needs_url_encoding(*p)) {
      rgw_uri_escape_char(*p, dst);
    } else {
      dst.append(p, 1);
    }
  }
}

// 为路径编码分配独立结果串。
std::string path_encode(const std::string& src)
{
  std::string dst;
  path_encode(src, dst);

  return dst;
}

// 复制首尾非空白字符之间的闭区间。
string rgw_trim_whitespace(const string& src)
{
  // 空输入无需计算末字符下标。
  if (src.empty()) {
    return string();
  }

  int start = 0;
  // 从左侧跳过连续空白。
  for (; start != (int)src.size(); start++) {
    if (!isspace(src[start]))
      break;
  }

  int end = src.size() - 1;
  // 全为空白时起点已越过末尾。
  if (end < start) {
    return string();
  }

  // 从右侧回扫到首个非空白处，不越过已确定的起点。
  for (; end > start; end--) {
    if (!isspace(src[end]))
      break;
  }

  return src.substr(start, end - start + 1);
}

// 仅缩短视图两端，不改变或复制底层字符。
std::string_view rgw_trim_whitespace(const std::string_view& src)
{
  std::string_view res = src;

  // 每次移除前先判空，兼容全空白视图。
  while (res.size() > 0 && std::isspace(res.front())) {
    res.remove_prefix(1);
  }
  while (res.size() > 0 && std::isspace(res.back())) {
    res.remove_suffix(1);
  }
  return res;
}

// 先裁剪空白，再尝试剥去一对外层双引号。
string rgw_trim_quotes(const string& val)
{
  string s = rgw_trim_whitespace(val);
  // 少于两个字符不可能配对。
  if (s.size() < 2)
    return s;

  int start = 0;
  int end = s.size() - 1;
  int quotes_count = 0;

  if (s[start] == '"') {
    start++;
    quotes_count++;
  }
  if (s[end] == '"') {
    end--;
    quotes_count++;
  }
  // 两端都命中才使用移动后的边界，单侧引号仍保留。
  if (quotes_count == 2) {
    return s.substr(start, end - start + 1);
  }
  return s;
}

// 完整权限排在单项之前，输出时可优先合并成通配符。
static struct rgw_name_to_flag cap_names[] = { {"*",     RGW_CAP_ALL},
                  {"read",  RGW_CAP_READ},
		  {"write", RGW_CAP_WRITE},
		  {NULL, 0} };

// 根据给定名称表合并标志，未知词不贡献任何位。
static int rgw_parse_list_of_flags(struct rgw_name_to_flag *mapping,
			    const string& str, uint32_t *perm)
{
  list<string> strs;
  // 先按通用列表规则拆分，再逐项匹配。
  get_str_list(str, strs);
  list<string>::iterator iter;
  uint32_t v = 0;
  for (iter = strs.begin(); iter != strs.end(); ++iter) {
    string& s = *iter;
    // 空名称标记映射结束，重复命中按位或不会重复计数。
    for (int i = 0; mapping[i].type_name; i++) {
      if (s.compare(mapping[i].type_name) == 0)
        v |= mapping[i].flag;
    }
  }

  // 覆盖输出掩码，即使没有匹配也以零值成功返回。
  *perm = v;
  return 0;
}

// 按管理能力的读写标志解释权限文本。
int RGWUserCaps::parse_cap_perm(const string& str, uint32_t *perm)
{
  return rgw_parse_list_of_flags(cap_names, str, perm);
}

// 拆出能力类别并在解析权限之前验证类别。
int RGWUserCaps::get_cap(const string& cap, string& type, uint32_t *pperm)
{
  int pos = cap.find('=');
  // 只有存在等号才更新类别，缺等号时沿用传入值。
  if (pos >= 0) {
    type = rgw_trim_whitespace(cap.substr(0, pos));
  }

  // 未知类别直接报错，与忽略未知权限词的行为不同。
  if (!is_valid_cap_type(type))
    return -ERR_INVALID_CAP;

  string cap_perm;
  uint32_t perm = 0;
  // 等号后没有内容时保留零权限。
  if (pos < (int)cap.size() - 1) {
    cap_perm = cap.substr(pos + 1);
    // 非空权限列表按能力映射表转换，失败原样上传。
    int r = RGWUserCaps::parse_cap_perm(cap_perm, &perm);
    if (r < 0)
      return r;
  }

  *pperm = perm;

  return 0;
}

// 将一条能力合入用户已有权限。
int RGWUserCaps::add_cap(const string& cap)
{
  uint32_t perm;
  string type;

  // 先解析再写表，非法类别不会产生新条目。
  int r = get_cap(cap, type, &perm);
  if (r < 0)
    return r;

  // 追加授权不清除该类别已有的其他位。
  caps[type] |= perm;

  return 0;
}

// 只撤销指定能力位，不影响其他类别。
int RGWUserCaps::remove_cap(const string& cap)
{
  uint32_t perm;
  string type;

  // 解析失败时保持原授权。
  int r = get_cap(cap, type, &perm);
  if (r < 0)
    return r;

  map<string, uint32_t>::iterator iter = caps.find(type);
  // 缺少待撤销类别也视为成功。
  if (iter == caps.end())
    return 0;

  uint32_t& old_perm = iter->second;
  // 清掉指定权限，最后一位消失时移除整个类别。
  old_perm &= ~perm;
  if (!old_perm)
    caps.erase(iter);

  return 0;
}

// 逐项添加分号分隔的能力，失败不回滚前面已合入的项。
int RGWUserCaps::add_from_string(const string& str)
{
  int start = 0;
  do {
    auto end = str.find(';', start);
    // 末项没有分号时一直取到输入末尾。
    if (end == string::npos)
      end = str.size();

    // 当前项失败立即结束，不继续解析后续类别。
    int r = add_cap(str.substr(start, end - start));
    if (r < 0)
      return r;

    start = end + 1;
  } while (start < (int)str.size());

  return 0;
}

// 逐项撤销分号分隔的能力，保留首个错误之前的变更。
int RGWUserCaps::remove_from_string(const string& str)
{
  int start = 0;
  do {
    auto end = str.find(';', start);
    // 没有后续分隔符时将剩余文本作为最后一项。
    if (end == string::npos)
      end = str.size();

    // 每项独立清位，出错停止且不恢复先前权限。
    int r = remove_cap(str.substr(start, end - start));
    if (r < 0)
      return r;

    start = end + 1;
  } while (start < (int)str.size());

  return 0;
}

// 使用默认字段名输出用户能力列表。
void RGWUserCaps::dump(Formatter *f) const
{
  dump(f, "caps");
}

list<RGWUserCaps> RGWUserCaps::generate_test_instances()
{
  list<RGWUserCaps> o;
  o.emplace_back();
  RGWUserCaps caps;
  caps.add_cap("read");
  caps.add_cap("write");
  o.push_back(std::move(caps));
  return o;
}

// 将每类能力按名称和可读权限列表序列化。
void RGWUserCaps::dump(Formatter *f, const char *name) const
{
  f->open_array_section(name);
  map<string, uint32_t>::const_iterator iter;
  // 每个类别单独输出，临时掩码用于剔除已表示的位。
  for (iter = caps.begin(); iter != caps.end(); ++iter)
  {
    f->open_object_section("cap");
    f->dump_string("type", iter->first);
    uint32_t perm = iter->second;
    string perm_str;
    for (int i=0; cap_names[i].type_name; i++) {
      // 组合位必须全部命中，优先使用表中靠前的简写。
      if ((perm & cap_names[i].flag) == cap_names[i].flag) {
	if (perm_str.size())
	  perm_str.append(", ");

	perm_str.append(cap_names[i].type_name);
	// 已输出的权限不再拆成单项重复输出。
	perm &= ~cap_names[i].flag;
      }
    }
    // 没有可识别的权限时写入空权限标记。
    if (perm_str.empty())
      perm_str = "<none>";

    f->dump_string("perm", perm_str);
    f->close_section();
  }

  f->close_section();
}

// 承接一项能力的结构化输入。
struct RGWUserCap {
  // 类别用作最终权限表的键。
  string type;
  // 文本权限解析后保存为位集合。
  uint32_t perm;

  // 读取类别和权限文本并转换为内部表示。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("type", type, obj);
    string perm_str;
    JSONDecoder::decode_json("perm", perm_str, obj);
    // 权限转换失败时按解码异常上报。
    if (RGWUserCaps::parse_cap_perm(perm_str, &perm) < 0) {
      throw JSONDecoder::err("failed to parse permissions");
    }
  }
};

// 从能力数组重建按类别查找的权限。
void RGWUserCaps::decode_json(JSONObj *obj)
{
  list<RGWUserCap> caps_list;
  // 先解码整个列表，再修改目标表。
  decode_json_obj(caps_list, obj);

  list<RGWUserCap>::iterator iter;
  // 同类别后项覆盖前项，未出现的类别不在这里清除。
  for (iter = caps_list.begin(); iter != caps_list.end(); ++iter) {
    RGWUserCap& cap = *iter;
    caps[cap.type] = cap.perm;
  }
}

// 检查指定管理能力是否完整覆盖请求的操作。
int RGWUserCaps::check_cap(const string& cap, uint32_t perm) const
{
  auto iter = caps.find(cap);

  // 类别不存在或缺任何一位都返回权限错误。
  if ((iter == caps.end()) ||
      (iter->second & perm) != perm) {
    return -EPERM;
  }

  return 0;
}

// 只接受网关列出的管理能力类别。
bool RGWUserCaps::is_valid_cap_type(const string& tp)
{
  static const char *cap_type[] = { "user",
                                    "users",
                                    "buckets",
                                    "metadata",
                                    "info",
                                    "usage",
                                    "zone",
                                    "bilog",
                                    "mdlog",
                                    "datalog",
                                    "roles",
                                    "user-policy",
                                    "amz-cache",
                                    "oidc-provider",
                                    "user-info-without-keys",
                                    "ratelimit",
                                    "accounts",
                                    "dedup"};

  // 逐一精确比较，遍历结束仍未找到则拒绝。
  for (unsigned int i = 0; i < sizeof(cap_type) / sizeof(char *); ++i) {
    if (tp.compare(cap_type[i]) == 0) {
      return true;
    }
  }

  return false;
}

// 在未转义的冒号处分离存储池名与命名空间。
void rgw_pool::from_str(const string& s)
{
  name.clear();
  // 转义的冒号属于名称，返回的剩余区间从首个未转义冒号之后开始。
  auto sr = rgw_unescape_str(s, '\\', ':', std::back_inserter(name));
  // 仅分隔符后仍有内容时才重读命名空间，空余串不会清除旧值。
  if (sr) {
    ns.clear();
    rgw_unescape_str(sr, '\\', ':', std::back_inserter(ns));
    /* ignore return; if nonempty, it means that we had a colon
     * in the middle of ns that wasn't escaped, we're going to stop there
     */
  }
}

// 分别转义池名和命名空间，保留中间冒号的分隔作用。
string rgw_pool::to_str() const
{
  string esc_name;
  rgw_escape_str(name, '\\', ':', std::back_inserter(esc_name));
  // 无命名空间时省略分隔符。
  if (ns.empty()) {
    return esc_name;
  }
  string esc_ns;
  rgw_escape_str(ns, '\\', ':', std::back_inserter(esc_ns));
  return esc_name + ":" + esc_ns;
}

// 从旧逻辑对象编码恢复底层对象地址。
void rgw_raw_obj::decode_from_rgw_obj(bufferlist::const_iterator& bl)
{
  using ceph::decode;
  rgw_obj old_obj;
  // 先用原对象格式读取桶信息和对象键。
  decode(old_obj, bl);

  // 补入桶标记生成对象名和定位键，池取旧记录的显式数据池。
  get_obj_bucket_and_oid_loc(old_obj, oid, loc);
  pool = old_obj.get_explicit_data_pool();
}

std::list<rgw_raw_obj> rgw_raw_obj::generate_test_instances()
{
  std::list<rgw_raw_obj> o;
  rgw_raw_obj r;
  r.oid = "foo";
  r.loc = "bar";
  r.pool.name = "baz";
  r.pool.ns = "ns";
  o.push_back(std::move(r));
  return o;
}

// 操作类别有独立删除位，不能套用管理能力的读写映射。
static struct rgw_name_to_flag op_type_mapping[] = { {"*",  RGW_OP_TYPE_ALL},
                  {"read",  RGW_OP_TYPE_READ},
		  {"write", RGW_OP_TYPE_WRITE},
		  {"delete", RGW_OP_TYPE_DELETE},
		  {NULL, 0} };


// 将允许的操作列表转为用户操作掩码。
int rgw_parse_op_type_list(const string& str, uint32_t *perm)
{
  return rgw_parse_list_of_flags(op_type_mapping, str, perm);
}

// 沿冒号推进两个游标，逐轮校验通配模式和分隔符数量。
bool match_policy(const std::string& pattern, const std::string& input,
                  uint32_t flag)
{
  // 仅动作匹配启用大小写不敏感选项。
  const uint32_t flag2 = (flag & MATCH_POLICY_ACTION) ?
      MATCH_CASE_INSENSITIVE : 0;

  std::string_view::size_type last_pos_input = 0, last_pos_pattern = 0;
  while (true) {
    // 分别寻找输入和模式的下一个分隔位置。
    auto cur_pos_input = input.find(":", last_pos_input);
    auto cur_pos_pattern = pattern.find(":", last_pos_pattern);

    // 第二参数直接使用分隔位置作为长度，非首段可能覆盖后续内容。
    auto substr_input = input.substr(last_pos_input, cur_pos_input);
    auto substr_pattern = pattern.substr(last_pos_pattern, cur_pos_pattern);

    // 任一轮通配匹配失败即可拒绝。
    if (!match_wildcards(substr_pattern, substr_input, flag2))
      return false;

    // 模式到最后一段时输入也必须没有剩余分隔符。
    if (cur_pos_pattern == pattern.npos)
      return cur_pos_input == input.npos;
    // 输入先耗尽说明模式还有未匹配部分。
    if (cur_pos_input == input.npos)
      return false;

    // 分别越过本轮分隔符，不假设两边片段等长。
    last_pos_pattern = cur_pos_pattern + 1;
    last_pos_input = cur_pos_input + 1;
  }
}

// 桶实例的初值由各成员声明和构造函数提供。
RGWBucketInfo::RGWBucketInfo()
{
}

// 释放桶信息时由成员自行销毁可选策略等资源。
RGWBucketInfo::~RGWBucketInfo()
{
}

// 按版本化顺序持久化桶实例，保留旧版用户所有者字段的位置。
void RGWBucketInfo::encode(bufferlist& bl) const {
  // rgw_owner is now encoded at the end. if the owner is a user, duplicate the
  // encoding of its id/tenant/ns in the existing locations for backward compat.
  // otherwise, encode empty strings there
  // 账户所有者没有旧式用户分量，对应位置写空串。
  const rgw_user* user = std::get_if<rgw_user>(&owner);
  std::string empty;

  ENCODE_START(24, 4, bl);
  encode(bucket, bl);
  // 旧读者先从桶标识之后取得用户编号。
  if (user) {
    encode(user->id, bl);
  } else {
    encode(empty, bl);
  }
  encode(flags, bl);
  encode(zonegroup, bl);
  // 先写秒级兼容时间，后面另存完整精度。
  uint64_t ct = real_clock::to_time_t(creation_time);
  encode(ct, bl);
  // 放置、实例、配额和付费设置按固定顺序写入。
  encode(placement_rule, bl);
  encode(has_instance_obj, bl);
  encode(quota, bl);
  encode(requester_pays, bl);
  // 旧用户租户字段位于付费标志之后。
  if (user) {
    encode(user->tenant, bl);
  } else {
    encode(empty, bl);
  }
  encode(has_website, bl);
  // 仅启用网站时才有对应配置负载。
  if (has_website) {
    encode(website_conf, bl);
  }
  encode(swift_versioning, bl);
  // 仅 Swift 版本控制启用时才附带历史版本位置。
  if (swift_versioning) {
    encode(swift_ver_location, bl);
  }
  // 从此位置恢复完整创建时间和重分片状态。
  encode(creation_time, bl);
  encode(mdsearch_config, bl);
  encode(reshard_status, bl);
  encode(new_bucket_instance_id, bl);
  // 桶标志决定流中是否存在对象锁配置。
  if (obj_lock_enabled()) {
    encode(obj_lock, bl);
  }
  // 缺失和内容为空的同步策略都只写否定标志。
  bool has_sync_policy = !empty_sync_policy();
  encode(has_sync_policy, bl);
  if (has_sync_policy) {
    encode(*sync_policy, bl);
  }
  // 完整布局之后仍保留旧用户命名空间槽位。
  encode(layout, bl);
  if (user) {
    encode(user->ns, bl);
  } else {
    encode(empty, bl);
  }
  // 末尾带类型的所有者才可区分账户和用户。
  ceph::versioned_variant::encode(owner, bl); // v24
  ENCODE_FINISH(bl);
}

// 依据记录版本消费字段，兼容旧分片布局和分散的用户标识。
void RGWBucketInfo::decode(bufferlist::const_iterator& bl) {
  rgw_user user;
  DECODE_START_LEGACY_COMPAT_LEN_32(24, 4, 4, bl);
  decode(bucket, bl);
  // 旧版用户字符串先暂存，待租户和命名空间读齐后再决定是否采用。
  if (struct_v >= 2) {
    string s;
    decode(s, bl);
    user.from_str(s);
  }
  // 桶标志和区域组从不同版本开始出现。
  if (struct_v >= 3)
    decode(flags, bl);
  if (struct_v >= 5)
    decode(zonegroup, bl);
  // 只要有秒级字段就必须读走，避免后续字段错位。
  if (struct_v >= 6) {
    uint64_t ct;
    decode(ct, bl);
    // 新版本稍后有高精度值，旧版才采用此秒数。
    if (struct_v < 17)
      creation_time = ceph::real_clock::from_time_t((time_t)ct);
  }
  // 依次按引入版本恢复放置规则、实例标志和配额。
  if (struct_v >= 7)
    decode(placement_rule, bl);
  if (struct_v >= 8)
    decode(has_instance_obj, bl);
  if (struct_v >= 9)
    decode(quota, bl);
  // 第 22 版起统一读取布局，不再单独消费分片数和哈希类型。
  static constexpr uint8_t new_layout_v = 22;
  if (struct_v >= 10 && struct_v < new_layout_v)
    decode(layout.current_index.layout.normal.num_shards, bl);
  if (struct_v >= 11 && struct_v < new_layout_v)
    decode(layout.current_index.layout.normal.hash_type, bl);
  // 分别恢复请求付费开关和旧用户租户。
  if (struct_v >= 12)
    decode(requester_pays, bl);
  if (struct_v >= 13)
    decode(user.tenant, bl);
  if (struct_v >= 14) {
    decode(has_website, bl);
    // 未启用网站时重置配置，避免复用对象残留旧值。
    if (has_website) {
      decode(website_conf, bl);
    } else {
      website_conf = RGWBucketWebsiteConf();
    }
  }
  // 仅中间版本在此处单独保存索引类型。
  if (struct_v >= 15 && struct_v < new_layout_v) {
    uint32_t it;
    decode(it, bl);
    layout.current_index.layout.type = (rgw::BucketIndexType)it;
  } else {
    // 默认普通索引，新版完整布局会覆盖此值。
    layout.current_index.layout.type = rgw::BucketIndexType::Normal;
  }
  // 读可选历史版本位置前先清除旧状态。
  swift_versioning = false;
  swift_ver_location.clear();
  if (struct_v >= 16) {
    decode(swift_versioning, bl);
    // 开关关闭时流中没有位置字段。
    if (swift_versioning) {
      decode(swift_ver_location, bl);
   }
  }
  // 完整时间取代前面读过的兼容秒值。
  if (struct_v >= 17) {
    decode(creation_time, bl);
  }
  // 搜索配置与重分片进度分别按引入版本读取。
  if (struct_v >= 18) {
    decode(mdsearch_config, bl);
  }
  if (struct_v >= 19) {
    decode(reshard_status, bl);
    decode(new_bucket_instance_id, bl);
  }
  // 记录版本和桶标志同时满足才消费对象锁配置。
  if (struct_v >= 20 && obj_lock_enabled()) {
    decode(obj_lock, bl);
  }
  // 可选同步策略在完整布局之前解码。
  if (struct_v >= 21) {
    decode(sync_policy, bl);
  }
  // 新布局一次恢复索引与日志代际信息。
  if (struct_v >= 22) {
    decode(layout, bl);
  }
  // 旧用户的最后一个分量是命名空间。
  if (struct_v >= 23) {
    decode(user.ns, bl);
  }
  // 新版采用带类型的所有者，旧版才组装用户。
  if (struct_v >= 24) {
    ceph::versioned_variant::decode(owner, bl);
  } else {
    owner = std::move(user); // user was decoded piecewise above
  }

  // 仅普通索引缺少日志布局时，从当前索引补出第零代日志。
  if (layout.logs.empty() &&
      layout.current_index.layout.type == rgw::BucketIndexType::Normal) {
    layout.logs.push_back(rgw::log_layout_from_index(0, layout.current_index));
  }
  DECODE_FINISH(bl);
}

// 接管传入的同步规则，替换原可选策略。
void RGWBucketInfo::set_sync_policy(rgw_sync_policy_info&& policy)
{
  sync_policy = std::move(policy);
}

// 缺失策略和已分配但无规则的策略对持久化等价。
bool RGWBucketInfo::empty_sync_policy() const
{
  if (!sync_policy) {
    return true;
  }

  return sync_policy->empty();
}

struct rgw_pool;
struct rgw_placement_rule;
class RGWUserCaps;

// 从单个文本字段恢复带转义的池地址。
void decode_json_obj(rgw_pool& pool, JSONObj *obj)
{
  string s;
  decode_json_obj(s, obj);
  pool = rgw_pool(s);
}

// 放置规则沿用字符串表示，避免展开内部结构。
void encode_json(const char *name, const rgw_placement_rule& r, Formatter *f)
{
  encode_json(name, r.to_str(), f);
}

// 输出可由池地址解析器还原的转义形式。
void encode_json(const char *name, const rgw_pool& pool, Formatter *f)
{
  f->dump_string(name, pool.to_str());
}

// 将外层指定的字段名交给能力列表序列化器。
void encode_json(const char *name, const RGWUserCaps& val, Formatter *f)
{
  val.dump(f, name);
}

list<RGWBucketEnt> RGWBucketEnt::generate_test_instances()
{
  list<RGWBucketEnt> o;
  RGWBucketEnt e;
  init_bucket(&e.bucket, "tenant", "bucket", "pool", ".index_pool", "marker", "10");
  e.size = 1024;
  e.size_rounded = 4096;
  e.count = 1;
  o.push_back(std::move(e));
  o.emplace_back();
  return o;
}

// 输出桶目录项，沿用旧字段名表示创建时间。
void RGWBucketEnt::dump(Formatter *f) const
{
  encode_json("bucket", bucket, f);
  encode_json("size", size, f);
  encode_json("size_rounded", size_rounded, f);
  utime_t ut(creation_time);
  encode_json("mtime", ut, f); /* mtime / creation time discrepancy needed for backward compatibility */
  encode_json("count", count, f);
  encode_json("placement_rule", placement_rule.to_str(), f);
}

list<rgw_obj> rgw_obj::generate_test_instances()
{
  list<rgw_obj> o;
  rgw_bucket b;
  init_bucket(&b, "tenant", "bucket", "pool", ".index_pool", "marker", "10");
  o.push_back(rgw_obj(b, "object"));
  o.emplace_back();
  return o;
}

// 将桶引用和对应放置规则一起序列化。
void rgw_bucket_placement::dump(Formatter *f) const
{
  encode_json("bucket", bucket, f);
  encode_json("placement_rule", placement_rule, f);
}

list<RGWBucketInfo> RGWBucketInfo::generate_test_instances()
{
  list<RGWBucketInfo> o;
  // Since things without a log will have one synthesized on decode,
  // ensure the things we attempt to encode will have one added so we
  // round-trip properly.
  auto gen_layout = [](rgw::BucketLayout& l) {
    l.current_index.gen = 0;
    l.current_index.layout.normal.hash_type = rgw::BucketHashType::Mod;
    l.current_index.layout.type = rgw::BucketIndexType::Normal;
    l.current_index.layout.normal.num_shards = 11;
    l.logs.push_back(log_layout_from_index(
                       l.current_index.gen,
                       l.current_index));
  };


  RGWBucketInfo i;
  init_bucket(&i.bucket, "tenant", "bucket", "pool", ".index_pool", "marker", "10");
  i.owner = "owner";
  i.flags = BUCKET_SUSPENDED;
  gen_layout(i.layout);
  o.push_back(std::move(i));
  i = RGWBucketInfo{};
  gen_layout(i.layout);
  o.push_back(std::move(i));
  return o;
}

// 输出桶实例元数据，索引布局在此展开成兼容字段。
void RGWBucketInfo::dump(Formatter *f) const
{
  encode_json("bucket", bucket, f);
  utime_t ut(creation_time);
  encode_json("creation_time", ut, f);
  encode_json("owner", owner, f);
  encode_json("flags", flags, f);
  encode_json("zonegroup", zonegroup, f);
  encode_json("placement_rule", placement_rule, f);
  encode_json("has_instance_obj", has_instance_obj, f);
  encode_json("quota", quota, f);
  // 取当前索引的分片和哈希参数，不遍历历史布局。
  encode_json("num_shards", layout.current_index.layout.normal.num_shards, f);
  encode_json("bi_shard_hash_type", (uint32_t)layout.current_index.layout.normal.hash_type, f);
  encode_json("requester_pays", requester_pays, f);
  encode_json("has_website", has_website, f);
  // 网站配置只随启用标志输出。
  if (has_website) {
    encode_json("website_conf", website_conf, f);
  }
  encode_json("swift_versioning", swift_versioning, f);
  encode_json("swift_ver_location", swift_ver_location, f);
  encode_json("index_type", (uint32_t)layout.current_index.layout.type, f);
  encode_json("mdsearch_config", mdsearch_config, f);
  encode_json("reshard_status", (int)reshard_status, f);
  encode_json("new_bucket_instance_id", new_bucket_instance_id, f);
  // 空同步规则省略，避免把无规则误作显式配置。
  if (!empty_sync_policy()) {
    encode_json("sync_policy", *sync_policy, f);
  }
  // 对象锁配置由桶功能位决定是否输出。
  if (obj_lock_enabled()) {
    encode_json("obj_lock", obj_lock, f);
  }
}

// 从结构化桶记录恢复身份、布局及可选功能。
void RGWBucketInfo::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("bucket", bucket, obj);
  utime_t ut;
  // 先读取兼容时间类型再转回实时时间。
  JSONDecoder::decode_json("creation_time", ut, obj);
  creation_time = ut.to_real_time();
  JSONDecoder::decode_json("owner", owner, obj);
  JSONDecoder::decode_json("flags", flags, obj);
  JSONDecoder::decode_json("zonegroup", zonegroup, obj);
  /* backward compatability with region */
  // 新字段为空时沿用旧区域名称。
  if (zonegroup.empty()) {
    JSONDecoder::decode_json("region", zonegroup, obj);
  }
  string pr;
  JSONDecoder::decode_json("placement_rule", pr, obj);
  // 从字符串拆出放置目标和存储类别。
  placement_rule.from_str(pr);
  JSONDecoder::decode_json("has_instance_obj", has_instance_obj, obj);
  JSONDecoder::decode_json("quota", quota, obj);
  // 旧格式的独立分片字段直接填入当前普通索引。
  JSONDecoder::decode_json("num_shards", layout.current_index.layout.normal.num_shards, obj);
  uint32_t hash_type;
  JSONDecoder::decode_json("bi_shard_hash_type", hash_type, obj);
  layout.current_index.layout.normal.hash_type = static_cast<rgw::BucketHashType>(hash_type);
  JSONDecoder::decode_json("requester_pays", requester_pays, obj);
  JSONDecoder::decode_json("has_website", has_website, obj);
  // 仅在开关启用时读取嵌套网站配置。
  if (has_website) {
    JSONDecoder::decode_json("website_conf", website_conf, obj);
  }
  JSONDecoder::decode_json("swift_versioning", swift_versioning, obj);
  JSONDecoder::decode_json("swift_ver_location", swift_ver_location, obj);
  uint32_t it;
  // 将数值类型还原到当前索引布局。
  JSONDecoder::decode_json("index_type", it, obj);
  layout.current_index.layout.type = (rgw::BucketIndexType)it;
  JSONDecoder::decode_json("mdsearch_config", mdsearch_config, obj);
  int rs;
  // 此处恢复重分片状态，未读取新桶实例标识。
  JSONDecoder::decode_json("reshard_status", rs, obj);
  reshard_status = (cls_rgw_reshard_status)rs;

  rgw_sync_policy_info sp;
  JSONDecoder::decode_json("sync_policy", sp, obj);
  // 只用非空规则替换当前可选策略。
  if (!sp.empty()) {
    set_sync_policy(std::move(sp));
  }
  // 先前读取的功能位决定是否解码对象锁。
  if (obj_lock_enabled()) {
    JSONDecoder::decode_json("obj_lock", obj_lock, obj);
  }
}

list<RGWUserInfo> RGWUserInfo::generate_test_instances()
{
  list<RGWUserInfo> o;
  RGWUserInfo i;
  i.user_id = "user_id";
  i.display_name =  "display_name";
  i.user_email = "user@email";
  i.account_id = "RGW12345678901234567";
  i.path = "/";
  i.create_date = ceph::real_time{std::chrono::hours(1)};
  i.tags.emplace("key", "value");
  i.group_ids.insert("group");
  RGWAccessKey k1, k2;
  k1.id = "id1";
  k1.key = "key1";
  k2.id = "id2";
  k2.subuser = "subuser";
  RGWSubUser u;
  u.name = "id2";
  u.perm_mask = 0x1;
  i.access_keys[k1.id] = k1;
  i.swift_keys[k2.id] = k2;
  i.subusers[u.name] = u;
  o.push_back(std::move(i));

  o.emplace_back();
  return o;
}

// 子用户输出需要从父记录补齐用户前缀。
static void user_info_dump_subuser(const char *name, const RGWSubUser& subuser, Formatter *f, void *parent)
{
  RGWUserInfo *info = static_cast<RGWUserInfo *>(parent);
  subuser.dump(f, info->user_id.to_str());
}

// 普通访问键采用含独立访问标识的输出形式。
static void user_info_dump_key(const char *name, const RGWAccessKey& key, Formatter *f, void *parent)
{
  RGWUserInfo *info = static_cast<RGWUserInfo *>(parent);
  key.dump(f, info->user_id.to_str(), false);
}

// Swift 凭据以用户名标识，省略独立访问标识。
static void user_info_dump_swift_key(const char *name, const RGWAccessKey& key, Formatter *f, void *parent)
{
  RGWUserInfo *info = static_cast<RGWUserInfo *>(parent);
  key.dump(f, info->user_id.to_str(), true);
}

// 按访问标识收集普通凭据，重名时后项覆盖。
static void decode_access_keys(map<string, RGWAccessKey>& m, JSONObj *o)
{
  RGWAccessKey k;
  k.decode_json(o);
  m[k.id] = k;
}

// 先按 Swift 格式解码，再用所得标识建立索引。
static void decode_swift_keys(map<string, RGWAccessKey>& m, JSONObj *o)
{
  RGWAccessKey k;
  k.decode_json(o, true);
  m[k.id] = k;
}

// 用去掉父用户前缀的名称建立子用户表。
static void decode_subusers(map<string, RGWSubUser>& m, JSONObj *o)
{
  RGWSubUser u;
  u.decode_json(o);
  m[u.name] = u;
}


// 配对权限位集合和对外文本，表顺序决定组合位的优先级。
struct rgw_flags_desc {
  // 完整命中这些位才输出对应名称。
  uint32_t mask;
  // 空指针与零掩码共同标识表尾。
  const char *str;
};

// 先匹配完全控制和读写组合，再尝试独立权限。
static struct rgw_flags_desc rgw_perms[] = {
 { RGW_PERM_FULL_CONTROL, "full-control" },
 { RGW_PERM_READ | RGW_PERM_WRITE, "read-write" },
 { RGW_PERM_READ, "read" },
 { RGW_PERM_WRITE, "write" },
 { RGW_PERM_READ_ACP, "read-acp" },
 { RGW_PERM_WRITE_ACP, "write-acp" },
 { 0, NULL }
};

// 将授权位按组合优先的顺序写入指定长度的文本缓冲区。
void rgw_perm_to_str(uint32_t mask, char *buf, int len)
{
  const char *sep = "";
  int pos = 0;
  // 零掩码有独立的无权限表示。
  if (!mask) {
    snprintf(buf, len, "<none>");
    return;
  }
  // 每轮保存剩余位，便于识别无法表示的掩码。
  while (mask) {
    uint32_t orig_mask = mask;
    for (int i = 0; rgw_perms[i].mask; i++) {
      struct rgw_flags_desc *desc = &rgw_perms[i];
      // 只消费完整命中的组合，分隔符从第二项开始加入。
      if ((mask & desc->mask) == desc->mask) {
        pos += snprintf(buf + pos, len - pos, "%s%s", sep, desc->str);
        // 这里仅检查计数相等，调用方需提供足够空间。
        if (pos == len)
          return;
        sep = ", ";
        // 消费已输出的位，全部耗尽时结束。
        mask &= ~desc->mask;
        if (!mask)
          return;
      }
    }
    // 剩余位均无描述时停止，避免重复扫描。
    if (mask == orig_mask) // no change
      break;
  }
}

// 解析不区分大小写的短权限名，空值与非法名称分别表示。
uint32_t rgw_str_to_perm(const char *str)
{
  if (strcasecmp(str, "") == 0)
    return RGW_PERM_NONE;
  else if (strcasecmp(str, "read") == 0)
    return RGW_PERM_READ;
  else if (strcasecmp(str, "write") == 0)
    return RGW_PERM_WRITE;
  // 组合权限使用无连字符的短写法。
  else if (strcasecmp(str, "readwrite") == 0)
    return RGW_PERM_READ | RGW_PERM_WRITE;
  else if (strcasecmp(str, "full") == 0)
    return RGW_PERM_FULL_CONTROL;

  // 未知文本返回非法标志，不能当成空权限。
  return RGW_PERM_INVALID;
}

// 复用描述表将不同种类的位集合转换为逗号分隔文本。
template <class T>
static void mask_to_str(T *mask_list, uint32_t mask, char *buf, int len)
{
  const char *sep = "";
  int pos = 0;
  // 空集合无需遍历描述表。
  if (!mask) {
    snprintf(buf, len, "<none>");
    return;
  }
  // 每轮只输出剩余掩码完整包含的描述项。
  while (mask) {
    uint32_t orig_mask = mask;
    for (int i = 0; mask_list[i].mask; i++) {
      T *desc = &mask_list[i];
      if ((mask & desc->mask) == desc->mask) {
        pos += snprintf(buf + pos, len - pos, "%s%s", sep, desc->str);
        if (pos == len)
          return;
        sep = ", ";
        // 移除已输出位，避免组合和单项重复出现。
        mask &= ~desc->mask;
        if (!mask)
          return;
      }
    }
    // 一轮没有消耗任何位就停止，忽略未知位。
    if (mask == orig_mask) // no change
      break;
  }
}

// 子用户权限采用访问控制位名称。
static void perm_to_str(uint32_t mask, char *buf, int len)
{
  return mask_to_str(rgw_perms, mask, buf, len);
}

// 操作上限分别表示读、写和删除。
static struct rgw_flags_desc op_type_flags[] = {
 { RGW_OP_TYPE_READ, "read" },
 { RGW_OP_TYPE_WRITE, "write" },
 { RGW_OP_TYPE_DELETE, "delete" },
 { 0, NULL }
};

// 用操作类别表输出用户可执行的操作。
void op_type_to_str(uint32_t mask, char *buf, int len)
{
  return mask_to_str(op_type_flags, mask, buf, len);
}

// 此输入路径只读取读写次数、字节限制和开关。
void RGWRateLimitInfo::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("max_read_ops", max_read_ops, obj);
  JSONDecoder::decode_json("max_write_ops", max_write_ops, obj);
  JSONDecoder::decode_json("max_read_bytes", max_read_bytes, obj);
  JSONDecoder::decode_json("max_write_bytes", max_write_bytes, obj);
  JSONDecoder::decode_json("enabled", enabled, obj);
}

// 输出额外包含列举及删除次数，输入字段集合与此不同。
void RGWRateLimitInfo::dump(Formatter *f) const
{
  f->dump_int("max_read_ops", max_read_ops);
  f->dump_int("max_write_ops", max_write_ops);
  f->dump_int("max_list_ops", max_list_ops);
  f->dump_int("max_delete_ops", max_delete_ops);
  f->dump_int("max_read_bytes", max_read_bytes);
  f->dump_int("max_write_bytes", max_write_bytes);
  f->dump_bool("enabled", enabled);
}

// 输出用户元数据，子用户和两类凭据分别按所属用户展开。
void RGWUserInfo::dump(Formatter *f) const
{

  encode_json("user_id", user_id.to_str(), f);
  encode_json("display_name", display_name, f);
  encode_json("email", user_email, f);
  encode_json("suspended", (int)suspended, f);
  encode_json("max_buckets", (int)max_buckets, f);

  // 回调借用当前用户补齐每条嵌套记录的身份。
  encode_json_map("subusers", NULL, "subuser", NULL, user_info_dump_subuser,(void *)this, subusers, f);
  encode_json_map("keys", NULL, "key", NULL, user_info_dump_key,(void *)this, access_keys, f);
  encode_json_map("swift_keys", NULL, "key", NULL, user_info_dump_swift_key,(void *)this, swift_keys, f);

  encode_json("caps", caps, f);

  char buf[256];
  // 将操作位组合转成文本，与管理能力列表分开表示。
  op_type_to_str(op_mask, buf, sizeof(buf));
  encode_json("op_mask", (const char *)buf, f);

  // 系统和管理员标志仅在置位时输出。
  if (system) { /* no need to show it for every user */
    encode_json("system", (bool)system, f);
  }
  if (admin) {
    encode_json("admin", (bool)admin, f);
  }
  // 默认放置目标和存储类别拆为两个字段。
  encode_json("default_placement", default_placement.name, f);
  encode_json("default_storage_class", default_placement.get_storage_class(), f);
  encode_json("placement_tags", placement_tags, f);
  encode_json("bucket_quota", quota.bucket_quota, f);
  encode_json("user_quota", quota.user_quota, f);
  encode_json("temp_url_keys", temp_url_keys, f);

  string user_source_type;
  // 身份来源映射为协议文本，未列出的类型统一写为无来源。
  switch ((RGWIdentityType)type) {
  case TYPE_RGW:
    user_source_type = "rgw";
    break;
  case TYPE_KEYSTONE:
    user_source_type = "keystone";
    break;
  case TYPE_LDAP:
    user_source_type = "ldap";
    break;
  case TYPE_NONE:
    user_source_type = "none";
    break;
  case TYPE_ROOT:
    user_source_type = "root";
    break;
  default:
    user_source_type = "none";
    break;
  }
  encode_json("type", user_source_type, f);
  // 账户归属、路径和组成员关系随用户记录保存。
  encode_json("mfa_ids", mfa_ids, f);
  encode_json("account_id", account_id, f);
  encode_json("path", path, f);
  encode_json("create_date", create_date, f);
  encode_json("tags", tags, f);
  encode_json("group_ids", group_ids, f);
}

// 从用户记录恢复身份、凭据索引和操作限制。
void RGWUserInfo::decode_json(JSONObj *obj)
{
  string uid;

  // 用户标识为必填项，按带租户的表示拆解。
  JSONDecoder::decode_json("user_id", uid, obj, true);
  user_id.from_str(uid);

  JSONDecoder::decode_json("display_name", display_name, obj);
  JSONDecoder::decode_json("email", user_email, obj);
  bool susp = false;
  // 布尔停用状态转回兼容的单字节字段。
  JSONDecoder::decode_json("suspended", susp, obj);
  suspended = (__u8)susp;
  JSONDecoder::decode_json("max_buckets", max_buckets, obj);

  // 三个数组使用各自的键提取规则重建映射。
  JSONDecoder::decode_json("keys", access_keys, decode_access_keys, obj);
  JSONDecoder::decode_json("swift_keys", swift_keys, decode_swift_keys, obj);
  JSONDecoder::decode_json("subusers", subusers, decode_subusers, obj);

  JSONDecoder::decode_json("caps", caps, obj);

  string mask_str;
  JSONDecoder::decode_json("op_mask", mask_str, obj);
  // 操作列表单独转为位集合，不参与能力表解析。
  rgw_parse_op_type_list(mask_str, &op_mask);

  // 系统和管理员权限分别从布尔输入恢复，初值均为关闭。
  bool sys = false;
  JSONDecoder::decode_json("system", sys, obj);
  system = (__u8)sys;
  bool ad = false;
  JSONDecoder::decode_json("admin", ad, obj);
  admin = (__u8)ad;
  // 放置规则拆分读取，桶配额与用户总配额分开保留。
  JSONDecoder::decode_json("default_placement", default_placement.name, obj);
  JSONDecoder::decode_json("default_storage_class", default_placement.storage_class, obj);
  JSONDecoder::decode_json("placement_tags", placement_tags, obj);
  JSONDecoder::decode_json("bucket_quota", quota.bucket_quota, obj);
  JSONDecoder::decode_json("user_quota", quota.user_quota, obj);
  JSONDecoder::decode_json("temp_url_keys", temp_url_keys, obj);

  string user_source_type;
  JSONDecoder::decode_json("type", user_source_type, obj);
  // 仅识别列出的来源文本，未知值不进入任何赋值分支。
  if (user_source_type == "rgw") {
    type = TYPE_RGW;
  } else if (user_source_type == "keystone") {
    type = TYPE_KEYSTONE;
  } else if (user_source_type == "ldap") {
    type = TYPE_LDAP;
  } else if (user_source_type == "root") {
    type = TYPE_ROOT;
  } else if (user_source_type == "none") {
    type = TYPE_NONE;
  }
  // 恢复多因素设备及账户内路径、标签和所属组。
  JSONDecoder::decode_json("mfa_ids", mfa_ids, obj);
  JSONDecoder::decode_json("account_id", account_id, obj);
  JSONDecoder::decode_json("path", path, obj);
  JSONDecoder::decode_json("create_date", create_date, obj);
  JSONDecoder::decode_json("tags", tags, obj);
  JSONDecoder::decode_json("group_ids", group_ids, obj);
}


list<RGWSubUser> RGWSubUser::generate_test_instances()
{
  list<RGWSubUser> o;
  RGWSubUser u;
  u.name = "name";
  u.perm_mask = 0xf;
  o.push_back(std::move(u));
  o.emplace_back();
  return o;
}

// 独立子用户记录使用本地名称和可读权限。
void RGWSubUser::dump(Formatter *f) const
{
  encode_json("id", name, f);
  char buf[256];
  perm_to_str(perm_mask, buf, sizeof(buf));
  encode_json("permissions", (const char *)buf, f);
}

// 嵌入父用户时用冒号连接两级名称。
void RGWSubUser::dump(Formatter *f, const string& user) const
{
  string s = user;
  s.append(":");
  s.append(name);
  encode_json("id", s, f);
  char buf[256];
  perm_to_str(perm_mask, buf, sizeof(buf));
  encode_json("permissions", (const char *)buf, f);
}

// 解析结构化记录中的带连字符权限名，未识别时返回零位。
uint32_t str_to_perm(const string& s)
{
  if (s.compare("read") == 0)
    return RGW_PERM_READ;
  else if (s.compare("write") == 0)
    return RGW_PERM_WRITE;
  else if (s.compare("read-write") == 0)
    return RGW_PERM_READ | RGW_PERM_WRITE;
  else if (s.compare("full-control") == 0)
    return RGW_PERM_FULL_CONTROL;
  return 0;
}

// 从复合标识和权限文本恢复子用户。
void RGWSubUser::decode_json(JSONObj *obj)
{
  string uid;
  JSONDecoder::decode_json("id", uid, obj);
  int pos = uid.find(':');
  // 仅找到冒号时才更新本地名称。
  if (pos >= 0)
    name = uid.substr(pos + 1);
  string perm_str;
  JSONDecoder::decode_json("permissions", perm_str, obj);
  // 未识别的权限文本不会产生授权位。
  perm_mask = str_to_perm(perm_str);
}

list<RGWAccessKey> RGWAccessKey::generate_test_instances()
{
  list<RGWAccessKey> o;
  RGWAccessKey k;
  k.id = "id";
  k.key = "key";
  k.subuser = "subuser";
  o.push_back(std::move(k));
  o.emplace_back();
  return o;
}

// 完整凭据记录同时保留子用户、启用状态和创建时间。
void RGWAccessKey::dump(Formatter *f) const
{
  encode_json("access_key", id, f);
  encode_json("secret_key", key, f);
  encode_json("subuser", subuser, f);
  encode_json("active", active, f);
  encode_json("create_date", create_date, f);
}

// 精简凭据只序列化访问标识与密钥。
void RGWAccessKey::dump_plain(Formatter *f) const
{
  encode_json("access_key", id, f);
  encode_json("secret_key", key, f);
}

// 按协议构造凭据所属用户名并选择标识字段。
void RGWAccessKey::dump(Formatter *f, const string& user, bool swift) const
{
  string u = user;
  // 仅有子用户时才追加冒号和后缀。
  if (!subuser.empty()) {
    u.append(":");
    u.append(subuser);
  }
  encode_json("user", u, f);
  // Swift 以复合用户名为标识，省略单独的访问键字段。
  if (!swift) {
    encode_json("access_key", id, f);
  }
  encode_json("secret_key", key, f);
  encode_json("active", active, f);
  encode_json("create_date", create_date, f);
}

// 普通凭据要求同时提供访问标识和密钥。
void RGWAccessKey::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("access_key", id, obj, true);
  JSONDecoder::decode_json("secret_key", key, obj, true);
  // 缺少独立子用户字段时才从复合用户名提取。
  if (!JSONDecoder::decode_json("subuser", subuser, obj)) {
    string user;
    JSONDecoder::decode_json("user", user, obj);
    int pos = user.find(':');
    if (pos >= 0) {
      subuser = user.substr(pos + 1);
    }
  }
  // 输入未声明启用状态时保留原值。
  if (bool tmp = false; JSONDecoder::decode_json("active", tmp, obj)) {
    active = tmp; // update only if "active" is present
  }
  JSONDecoder::decode_json("create_date", create_date, obj);
}

// 根据凭据类型选择用户标识的读取方式。
void RGWAccessKey::decode_json(JSONObj *obj, bool swift) {
  // 非 Swift 输入直接复用普通凭据解码。
  if (!swift) {
    decode_json(obj);
    return;
  }

  // 缺少子用户字段时才从必填用户名恢复标识及可选后缀。
  if (!JSONDecoder::decode_json("subuser", subuser, obj)) {
    JSONDecoder::decode_json("user", id, obj, true);
    int pos = id.find(':');
    if (pos >= 0) {
      subuser = id.substr(pos + 1);
    }
  }
  // 密钥必填，状态和日期另行读取。
  JSONDecoder::decode_json("secret_key", key, obj, true);
  JSONDecoder::decode_json("active", active, obj);
  JSONDecoder::decode_json("create_date", create_date, obj);
}


// 账户记录分开保存总配额、桶配额与各类资源数量上限。
void RGWAccountInfo::dump(Formatter * const f) const
{
  encode_json("id", id, f);
  encode_json("tenant", tenant, f);
  encode_json("name", name, f);
  encode_json("email", email, f);
  encode_json("quota", quota, f);
  encode_json("bucket_quota", bucket_quota, f);
  encode_json("max_users", max_users, f);
  encode_json("max_roles", max_roles, f);
  encode_json("max_groups", max_groups, f);
  encode_json("max_buckets", max_buckets, f);
  encode_json("max_access_keys", max_access_keys, f);
}

// 恢复账户归属、两级配额和身份资源上限。
void RGWAccountInfo::decode_json(JSONObj* obj)
{
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("tenant", tenant, obj);
  JSONDecoder::decode_json("name", name, obj);
  JSONDecoder::decode_json("email", email, obj);
  JSONDecoder::decode_json("quota", quota, obj);
  JSONDecoder::decode_json("bucket_quota", bucket_quota, obj);
  JSONDecoder::decode_json("max_users", max_users, obj);
  JSONDecoder::decode_json("max_roles", max_roles, obj);
  JSONDecoder::decode_json("max_groups", max_groups, obj);
  JSONDecoder::decode_json("max_buckets", max_buckets, obj);
  JSONDecoder::decode_json("max_access_keys", max_access_keys, obj);
}

std::list<RGWAccountInfo> RGWAccountInfo::generate_test_instances()
{
  std::list<RGWAccountInfo> o;
  o.emplace_back();
  auto p = RGWAccountInfo{};
  p.id = "account1";
  p.tenant = "tenant1";
  p.name = "name1";
  p.email = "email@example.com";
  p.max_users = 10;
  p.max_roles = 10;
  p.max_groups = 10;
  p.max_buckets = 10;
  p.max_access_keys = 10;
  o.push_back(std::move(p));
  return o;
}

// 组标识与账户、租户及路径一起输出，名称只是一项属性。
void RGWGroupInfo::dump(Formatter * const f) const
{
  encode_json("id", id, f);
  encode_json("tenant", tenant, f);
  encode_json("name", name, f);
  encode_json("path", path, f);
  encode_json("account_id", account_id, f);
}

// 从组记录恢复账户归属及路径，成员关系另存于用户记录。
void RGWGroupInfo::decode_json(JSONObj* obj)
{
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("tenant", tenant, obj);
  JSONDecoder::decode_json("name", name, obj);
  JSONDecoder::decode_json("path", path, obj);
  JSONDecoder::decode_json("account_id", account_id, obj);
}

std::list<RGWGroupInfo> RGWGroupInfo::generate_test_instances()
{
  std::list<RGWGroupInfo> o;
  o.emplace_back();
  auto p = RGWGroupInfo{};
  p.id = "id";
  p.tenant = "tenant";
  p.name = "name";
  p.path = "/path/";
  p.account_id = "account";
  o.push_back(std::move(p));
  return o;
}

// 输出字节与向上取整的千字节两套统计口径。
void RGWStorageStats::dump(Formatter *f) const
{
  encode_json("size", size, f);
  encode_json("size_actual", size_rounded, f);
  // 只有具备利用量统计时才输出对应字节数。
  if (dump_utilized) {
    encode_json("size_utilized", size_utilized, f);
  }
  encode_json("size_kb", rgw_rounded_kb(size), f);
  encode_json("size_kb_actual", rgw_rounded_kb(size_rounded), f);
  // 同一开关也控制换算后的利用量。
  if (dump_utilized) {
    encode_json("size_kb_utilized", rgw_rounded_kb(size_utilized), f);
  }
  encode_json("num_objects", num_objects, f);
}

// 对象键由名称、版本实例和命名空间共同表示。
void rgw_obj_key::dump(Formatter *f) const
{
  encode_json("name", name, f);
  encode_json("instance", instance, f);
  encode_json("ns", ns, f);
}

// 分别恢复对象名、版本实例和命名空间。
void rgw_obj_key::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("name", name, obj);
  JSONDecoder::decode_json("instance", instance, obj);
  JSONDecoder::decode_json("ns", ns, obj);
}

// 底层对象地址包含存储池、对象名和定位键。
void rgw_raw_obj::dump(Formatter *f) const
{
  encode_json("pool", pool, f);
  encode_json("oid", oid, f);
  encode_json("loc", loc, f);
}

// 直接读取底层地址，无需从逻辑桶补标记。
void rgw_raw_obj::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("oid", oid, obj);
  JSONDecoder::decode_json("loc", loc, obj);
}

// 逻辑对象序列化保留桶与对象键的层次。
void rgw_obj::dump(Formatter *f) const
{
  encode_json("bucket", bucket, f);
  encode_json("key", key, f);
}

// 拆解桶名、实例号和可选的十进制分片号。
int rgw_bucket_parse_bucket_instance(const string& bucket_instance, string *bucket_name, string *bucket_id, int *shard_id)
{
  // 先从末尾分隔，保留前半部分供判断是否含分片。
  auto pos = bucket_instance.rfind(':');
  // 连桶与实例之间的分隔符都没有时拒绝输入。
  if (pos == string::npos) {
    return -EINVAL;
  }

  string first = bucket_instance.substr(0, pos);
  string second = bucket_instance.substr(pos + 1);

  pos = first.find(':');

  // 只有一个冒号时最后一段是实例号，负一表示未指定分片。
  if (pos == string::npos) {
    *shard_id = -1;
    *bucket_name = first;
    *bucket_id = second;
    return 0;
  }

  // 有多个冒号时取首尾之间的全部内容作为实例号。
  *bucket_name = first.substr(0, pos);
  *bucket_id = first.substr(pos + 1);

  string err;
  // 分片转换失败返回参数错误，此时桶名和实例号已经写入。
  *shard_id = strict_strtol(second.c_str(), 10, &err);
  if (!err.empty()) {
    return -EINVAL;
  }

  return 0;
}

// 先读取本地配置确定存储后端，再决定是否从监视器加载配置。
boost::intrusive_ptr<CephContext>
rgw_global_init(const std::map<std::string,std::string> *defaults,
		    std::vector < const char* >& args,
		    uint32_t module_type, code_environment_t code_env,
		    int flags)
{
  // Load the config from the files, but not the mon
  global_pre_init(defaults, args, module_type, code_env, flags);

  // Init and load specific openssl algorithm
  // 在全局初始化完成前执行一次密码库初始化。
  ceph::crypto::init_openssl_once();

  // Get the store backend
  const auto& config_store = g_conf().get_val<std::string>("rgw_backend_store");

  // 仅为这三种后端追加跳过监视器配置的标志，其他后端沿用调用方传入的标志。
  if ((config_store == "dbstore") ||
      (config_store == "posix") || 
      (config_store == "daos")) {
    // These stores don't use the mon
    flags |= CINIT_FLAG_NO_MON_CONFIG;
  }

  // Finish global init, indicating we already ran pre-init
  // 复用预初始化结果，避免重复执行第一阶段。
  return global_init(defaults, args, module_type, code_env, flags, false);
}

// 为新写入生成独立版本标签，序号从一开始。
void RGWObjVersionTracker::generate_new_write_ver(CephContext *cct)
{
  write_version.ver = 1;
#define TAG_LEN 24

  // 清除旧标签后写入下划线和二十四个随机字母数字字符。
  write_version.tag.clear();
  append_rand_alpha(cct, write_version.tag, write_version.tag, TAG_LEN);
}

// 从桶属性构造租户范围内的策略，缺失时返回空选项。
boost::optional<rgw::IAM::Policy>
get_iam_policy_from_attr(CephContext* cct,
                         const std::map<std::string, bufferlist>& attrs,
                         const std::string& tenant)
{
  // 属性存在就直接解析，解析异常不在此处转为空策略。
  if (auto i = attrs.find(RGW_ATTR_IAM_POLICY); i != attrs.end()) {
    return Policy(cct, &tenant, i->second.to_str(), false);
  } else {
    return boost::none;
  }
}
