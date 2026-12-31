// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp


#include <errno.h>
#include <limits.h>

#include <boost/algorithm/string.hpp>
#include <boost/tokenizer.hpp>
#include "ceph_ver.h"
#include "common/HTMLFormatter.h"
#include "common/XMLFormatter.h"
#include "common/split.h"
#include "common/utf8.h"
#include "include/str_list.h"
#include "rgw_common.h"
#include "rgw_zone.h"
#include "rgw_auth_s3.h"
#include "rgw_formats.h"
#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_rest_swift.h"
#include "rgw_rest_s3.h"
#include "rgw_swift_auth.h"
#include "rgw_cors_s3.h"
#include "rgw_perf_counters.h"

#include "rgw_client_io.h"
#include "rgw_resolve.h"

#include "rgw_ratelimit.h"
#include <numeric>

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 状态行把数字状态码与供前端输出的原因短语配对。
struct rgw_http_status_code {
  // 零值只标记静态表结束。
  int code;
  // 初始化后索引仍借用静态字符串。
  const char *name;
};

// 这里只列 HTTP 表述，内部错误到状态码的转换由请求错误映射完成。
const static struct rgw_http_status_code http_codes[] = {
  { 100, "Continue" },
  { 200, "OK" },
  { 201, "Created" },
  { 202, "Accepted" },
  { 204, "No Content" },
  { 205, "Reset Content" },
  { 206, "Partial Content" },
  { 207, "Multi Status" },
  { 208, "Already Reported" },
  { 300, "Multiple Choices" },
  { 301, "Moved Permanently" },
  { 302, "Found" },
  { 303, "See Other" },
  { 304, "Not Modified" },
  { 305, "User Proxy" },
  { 306, "Switch Proxy" },
  { 307, "Temporary Redirect" },
  { 308, "Permanent Redirect" },
  { 400, "Bad Request" },
  { 401, "Unauthorized" },
  { 402, "Payment Required" },
  { 403, "Forbidden" },
  { 404, "Not Found" },
  { 405, "Method Not Allowed" },
  { 406, "Not Acceptable" },
  { 407, "Proxy Authentication Required" },
  { 408, "Request Timeout" },
  { 409, "Conflict" },
  { 410, "Gone" },
  { 411, "Length Required" },
  { 412, "Precondition Failed" },
  { 413, "Request Entity Too Large" },
  { 414, "Request-URI Too Long" },
  { 415, "Unsupported Media Type" },
  { 416, "Requested Range Not Satisfiable" },
  { 417, "Expectation Failed" },
  { 422, "Unprocessable Entity" },
  { 498, "Rate Limited"},
  { 500, "Internal Server Error" },
  { 501, "Not Implemented" },
  { 503, "Slow Down"},
  { 507, "Insufficient Storage"},
  { 0, NULL },
};

// 出站映射决定对象扩展属性在响应中使用的头名。
struct rgw_http_attr {
  // 用存储层属性全名查表。
  const char *rgw_attr;
  // 保留客户端可见的连字符拼写。
  const char *http_attr;
};

/*
 * mapping between rgw object attrs and output http fields
 */
// 网站重定向属性在普通 S3 端点按元数据返回。
static const struct rgw_http_attr base_rgw_to_http_attrs[] = {
  { RGW_ATTR_CONTENT_LANG,      "Content-Language" },
  { RGW_ATTR_EXPIRES,           "Expires" },
  { RGW_ATTR_CACHE_CONTROL,     "Cache-Control" },
  { RGW_ATTR_CONTENT_DISP,      "Content-Disposition" },
  { RGW_ATTR_CONTENT_ENC,       "Content-Encoding" },
  { RGW_ATTR_USER_MANIFEST,     "X-Object-Manifest" },
  { RGW_ATTR_X_ROBOTS_TAG ,     "X-Robots-Tag" },
  { RGW_ATTR_STORAGE_CLASS ,    "X-Amz-Storage-Class" },
  /* RGW_ATTR_AMZ_WEBSITE_REDIRECT_LOCATION header depends on access mode:
   * S3 endpoint: x-amz-website-redirect-location
   * S3Website endpoint: Location
   */
  { RGW_ATTR_AMZ_WEBSITE_REDIRECT_LOCATION, "x-amz-website-redirect-location" },
};


// 入站映射以网关环境变量名为键。
struct generic_attr {
  // 前端已把请求头转换为环境字段。
  const char *http_header;
  // 命中后按此属性名写入请求的通用属性集合。
  const char *rgw_attr;
};

/*
 * mapping between http env fields and rgw object attrs
 */
// Content-Type 使用独立环境键，其余各项带 HTTP 前缀。
static const struct generic_attr generic_attrs[] = {
  { "CONTENT_TYPE",             RGW_ATTR_CONTENT_TYPE },
  { "HTTP_CONTENT_LANGUAGE",    RGW_ATTR_CONTENT_LANG },
  { "HTTP_EXPIRES",             RGW_ATTR_EXPIRES },
  { "HTTP_CACHE_CONTROL",       RGW_ATTR_CACHE_CONTROL },
  { "HTTP_CONTENT_DISPOSITION", RGW_ATTR_CONTENT_DISP },
  { "HTTP_CONTENT_ENCODING",    RGW_ATTR_CONTENT_ENC },
  { "HTTP_X_ROBOTS_TAG",        RGW_ATTR_X_ROBOTS_TAG },
};

// 供协议操作把读出的对象属性还原成响应头。
map<string, string> rgw_to_http_attrs;
// 预处理只提取这张表登记过的环境字段。
static map<string, string> generic_attrs_map;
// 发送状态行时按 HTTP 数字码取原因短语。
map<int, const char *> http_status_names;

/* avoid duplicate hostnames in hostnames lists */
// 普通端点合并本地配置和区域组域名。
static set<string> hostnames_set;
// 网站端点单独匹配，命中时可覆盖普通域名的拆分结果。
static set<string> hostnames_s3website_set;

// 网关启动或重载区域组时填充共享映射和域名集合，函数内没有清空旧条目。
void rgw_rest_init(CephContext *cct, const rgw::sal::ZoneGroup& zone_group)
{
  // 先登记内置出站字段，后面的扩展配置可覆盖同名属性。
  for (const auto& rgw2http : base_rgw_to_http_attrs)  {
    rgw_to_http_attrs[rgw2http.rgw_attr] = rgw2http.http_attr;
  }

  // 入站另建索引，因为环境键与实际 HTTP 头拼写不同。
  for (const auto& http2rgw : generic_attrs) {
    generic_attrs_map[http2rgw.http_header] = http2rgw.rgw_attr;
  }

  list<string> extended_http_attrs;
  // 解析允许随对象保存的扩展头列表。
  get_str_list(cct->_conf->rgw_extended_http_attrs, extended_http_attrs);

  list<string>::iterator iter;
  // 每个扩展头共用一个存储键，分别建立读写两个方向的映射。
  for (iter = extended_http_attrs.begin(); iter != extended_http_attrs.end(); ++iter) {
    string rgw_attr = RGW_ATTR_PREFIX;
    // bidirectional mimics the '-' -> '_' behavior
    // 在属性前缀后追加小写规范名并转换分隔符。
    lowercase_dash_transform(*iter, std::back_inserter(rgw_attr), true);

    // 读回时使用适合 HTTP 输出的头名。
    rgw_to_http_attrs[rgw_attr] = camelcase_dash_http_attr(*iter);

    // 写入时按前端的大写环境键查找同一属性。
    string http_header = "HTTP_";
    uppercase_dash_transform(*iter, std::back_inserter(http_header));

    generic_attrs_map[http_header] = rgw_attr;
  }

  // 遇到零码哨兵就停止，避免登记空短语。
  for (const struct rgw_http_status_code *h = http_codes; h->code; h++) {
    http_status_names[h->code] = h->name;
  }

  std::list<std::string> rgw_dns_names;
  std::string rgw_dns_names_str = cct->_conf->rgw_dns_name;
  // 本地域名允许用逗号或空格分隔。
  get_str_list(rgw_dns_names_str, ", ", rgw_dns_names);
  hostnames_set.insert(rgw_dns_names.begin(), rgw_dns_names.end());

  std::list<std::string> names;
  // 将区域组公布的普通端点并入已有集合。
  zone_group.get_hostnames(names);
  hostnames_set.insert(names.begin(), names.end());
  // 排除空后缀，避免它参与任意主机名的比较。
  hostnames_set.erase(""); // filter out empty hostnames
  ldout(cct, 20) << "RGW hostnames: " << hostnames_set << dendl;
  /* TODO: We should have a sanity check that no hostname matches the end of
   * any other hostname, otherwise we will get ambiguous results from
   * rgw_find_host_in_domains.
   * Eg: 
   * Hostnames: [A, B.A]
   * Inputs: [Z.A, X.B.A]
   * Z.A clearly splits to subdomain=Z, domain=Z
   * X.B.A ambiguously splits to both {X, B.A} and {X.B, A}
   */

  // 网站域名使用独立配置项和区域组列表。
  zone_group.get_s3website_hostnames(names);
  hostnames_s3website_set.insert(cct->_conf->rgw_dns_s3website_name);
  hostnames_s3website_set.insert(names.begin(), names.end());
  // 未配置网站域名时不保留空串占位。
  hostnames_s3website_set.erase(""); // filter out empty hostnames
  ldout(cct, 20) << "RGW S3website hostnames: " << hostnames_s3website_set << dendl;
  /* TODO: we should repeat the hostnames_set sanity check here
   * and ALSO decide about overlap, if any
   */
}

// 忽略大小写比较末尾，调用方只在匹配成功后使用候选起点。
static bool str_ends_with_nocase(const string& s, const string& suffix, size_t *pos)
{
  size_t len = suffix.size();
  // 先排除更长的后缀，防止无符号长度相减下溢。
  if (len > (size_t)s.size()) {
    return false;
  }

  ssize_t p = s.size() - len;
  // 即使随后比较失败，也可能已经写入位置。
  if (pos) {
    *pos = p;
  }

  return boost::algorithm::iends_with(s, suffix);
}

// 按集合迭代顺序返回首个完整域名匹配，重叠后缀不保证最长者优先。
static bool rgw_find_host_in_domains(const string& host, string *domain, string *subdomain,
                                     const set<string>& valid_hostnames_set)
{
  set<string>::iterator iter;
  /** TODO, Future optimization
   * store hostnames_set elements _reversed_, and look for a prefix match,
   * which is much faster than a suffix match.
   */
  // 逐一尝试托管域，后缀不符时继续找下一个。
  for (iter = valid_hostnames_set.begin(); iter != valid_hostnames_set.end(); ++iter) {
    size_t pos;
    if (!str_ends_with_nocase(host, *iter, &pos))
      continue;

    // 主机本身就是端点时没有可提取的桶名。
    if (pos == 0) {
      *domain = host;
      subdomain->clear();
    } else {
      // 后缀前必须有点号，避免把非独立标签误认成域名。
      if (host[pos - 1] != '.') {
	continue;
      }

      // 从原主机名截取两段，保留大小写并去掉中间的点。
      *domain = host.substr(pos);
      *subdomain = host.substr(0, pos - 1);
    }
    return true;
  }
  // 未命中时不改写输出，调用方还可尝试别名解析。
  return false;
}

// 将同一状态交给正文格式器和前端，状态行写入失败只记日志。
static void dump_status(req_state *s, int status,
			const char *status_name)
{
  // 早期失败可能尚未选定响应格式。
  if (s->formatter) {
    s->formatter->set_status(status, status_name);
  }
  try {
    // 客户端接口接收数字码和短语，后续仍需单独结束响应头。
    RESTFUL_IO(s)->send_status(status, status_name);
  } catch (rgw::io::Exception& e) {
    ldpp_dout(s, 0) << "ERROR: s->cio->send_status() returned err="
                     << e.what() << dendl;
  }
}

// 结束当前格式化文档，尝试发出尾部后重置请求格式器。
void rgw_flush_formatter_and_reset(req_state *s, Formatter *formatter)
{
  std::ostringstream oss;
  // 先补齐文档尾部，再把积累的内容取到输出流。
  formatter->output_footer();
  formatter->flush(oss);
  std::string outs(oss.str());
  // HEAD 保留响应头语义，丢弃格式化出的正文。
  if (!outs.empty() && s->op != OP_HEAD) {
    dump_body(s, outs);
  }

  // 即使正文为空或发送失败也清除请求上的格式器状态。
  s->formatter->reset();
}

// 流式输出只刷出当前片段，保留后续段落所需的格式状态。
void rgw_flush_formatter(req_state *s, Formatter *formatter)
{
  std::ostringstream oss;
  formatter->flush(oss);
  std::string outs(oss.str());
  // 中途刷新也必须跳过 HEAD 正文。
  if (!outs.empty() && s->op != OP_HEAD) {
    dump_body(s, outs);
  }
}

// 拼出供调用方使用的状态文本，此重载不接触连接。
void dump_errno(int http_ret, string& out) {
  stringstream ss;

  ss <<  http_ret << " " << http_status_names[http_ret];
  out = ss.str();
}

// 已映射的请求错误只取 HTTP 状态码参与文本拼接。
void dump_errno(const struct rgw_err &err, string& out) {
  dump_errno(err.http_ret, out);
}

// 从请求当前错误状态发出状态行，成功响应也走这里。
void dump_errno(req_state *s)
{
  dump_status(s, s->err.http_ret, http_status_names[s->err.http_ret]);
}

// 显式状态码只用于这次输出，不回写请求错误对象。
void dump_errno(req_state *s, int http_ret)
{
  dump_status(s, http_ret, http_status_names[http_ret]);
}

// 将头名和值交给当前前端，捕获写入异常后不向调用者返回错误码。
void dump_header(req_state* const s,
                 const std::string_view& name,
                 const std::string_view& val)
{
  try {
    RESTFUL_IO(s)->send_header(name, val);
  } catch (rgw::io::Exception& e) {
    ldpp_dout(s, 0) << "ERROR: s->cio->send_header() returned err="
                     << e.what() << dendl;
  }
}

// 从存储属性生成头值时排除末尾可能附带的一个空字符。
void dump_header(req_state* const s,
                 const std::string_view& name,
                 ceph::buffer::list& bl)
{
  return dump_header(s, name, rgw_sanitized_hdrval(bl));
}

// 按十进制输出整数，只发送格式化后的有效字节。
void dump_header(req_state* const s,
                 const std::string_view& name,
                 const long long val)
{
  char buf[32];
  const auto len = snprintf(buf, sizeof(buf), "%lld", val);

  return dump_header(s, name, std::string_view(buf, len));
}

// 秒以下部分用微秒除以十，截取到小数点后五位。
void dump_header(req_state* const s,
                 const std::string_view& name,
                 const utime_t& ut)
{
  char buf[32];
  const auto len = snprintf(buf, sizeof(buf), "%lld.%05d",
	                    static_cast<long long>(ut.sec()),
                            static_cast<int>(ut.usec() / 10));

  return dump_header(s, name, std::string_view(buf, len));
}

// 通过前端长度接口声明正文字节数，并公布字节范围支持。
void dump_content_length(req_state* const s, const uint64_t len)
{
  try {
    RESTFUL_IO(s)->send_content_length(len);
  } catch (rgw::io::Exception& e) {
    ldpp_dout(s, 0) << "ERROR: s->cio->send_content_length() returned err="
                     << e.what() << dendl;
  }
  // 即使长度接口抛出已捕获的异常，也会尝试写范围头。
  dump_header(s, "Accept-Ranges", "bytes");
}

// 为没有预先计算长度的响应启用分块传输。
static void dump_chunked_encoding(req_state* const s)
{
  // omit transfer-encoding for HEAD requests so ChunkingFilter doesn't
  // try to write the final chunk
  // HEAD 连终止块也不能发送，因此跳过分块过滤器。
  if(s->op == OP_HEAD)
    return;
  try {
    RESTFUL_IO(s)->send_chunked_transfer_encoding();
  } catch (rgw::io::Exception& e) {
    ldpp_dout(s, 0) << "ERROR: RESTFUL_IO(s)->send_chunked_transfer_encoding()"
                     << " returned err=" << e.what() << dendl;
  }
}

// 根据协议选择实体标签的引号规则。
void dump_etag(req_state* const s,
               const std::string_view& etag,
               const bool quoted)
{
  // 没有标签时省略整个字段。
  if (etag.empty()) {
    return;
  }

  // 只有未要求引号的 Swift 响应直接输出原值。
  if (s->prot_flags & RGW_REST_SWIFT && ! quoted) {
    return dump_header(s, "etag", etag);
  } else {
    return dump_header_quoted(s, "ETag", etag);
  }
}

// 仅在配置允许且已确定桶名时向客户端披露桶。
void dump_bucket_from_state(req_state *s)
{
  if (g_conf()->rgw_expose_bucket && ! s->bucket_name.empty()) {
    // 多租户场景先拼租户和桶名，再一起做 URL 编码。
    if (! s->bucket_tenant.empty()) {
      dump_header(s, "Bucket",
                  url_encode(s->bucket_tenant + "/" + s->bucket_name));
    } else {
      dump_header(s, "Bucket", url_encode(s->bucket_name));
    }
  }
}

// 空目标不会产生 Location 头。
void dump_redirect(req_state * const s, const std::string& redirect)
{
  return dump_header_if_nonempty(s, "Location", redirect);
}

// 将时间按 UTC 整秒格式化到固定缓冲区，返回有效字节数。
static size_t dump_time_header_impl(char (&timestr)[TIME_BUF_SIZE],
                                    const real_time t)
{
  const utime_t ut(t);
  time_t secs = static_cast<time_t>(ut.sec());

  struct tm result;
  // 使用调用栈上的日期结构接收转换结果。
  const struct tm * const tmp = gmtime_r(&secs, &result);
  // 转换失败时以零长度通知调用者。
  if (tmp == nullptr) {
    return 0;
  }

  return strftime(timestr, sizeof(timestr),
                  "%a, %d %b %Y %H:%M:%S %Z", tmp);
}

// 仅在日期转换和格式化均成功时写入响应头。
void dump_time_header(req_state *s, const char *name, real_time t)
{
  char timestr[TIME_BUF_SIZE];

  const size_t len = dump_time_header_impl(timestr, t);
  // 零长度时不能把栈缓冲区当成完整日期发送。
  if (len == 0) {
    return;
  }

  return dump_header(s, name, std::string_view(timestr, len));
}

// 字符串接口直接使用缓冲区，未检查日期转换返回的长度。
std::string dump_time_to_str(const real_time& t)
{
  char timestr[TIME_BUF_SIZE];
  dump_time_header_impl(timestr, t);

  return timestr;
}


// 对象最后修改时间采用 HTTP 日期格式。
void dump_last_modified(req_state *s, real_time t)
{
  dump_time_header(s, "Last-Modified", t);
}

// 用纪元秒和九位纳秒表示时间，保留秒以下精度。
void dump_epoch_header(req_state *s, const char *name, real_time t)
{
  utime_t ut(t);
  char buf[65];
  const auto len = snprintf(buf, sizeof(buf), "%lld.%09lld",
                            (long long)ut.sec(),
                            (long long)ut.nsec());

  return dump_header(s, name, std::string_view(buf, len));
}

// 正文时间字段使用 ISO 8601 字符串。
void dump_time(req_state *s, const char *name, real_time t)
{
  char buf[TIME_BUF_SIZE];
  rgw_to_iso8601(t, buf, sizeof(buf));

  s->formatter->dump_string(name, buf);
}

// 先截到整秒，再沿用正文的时间编码。
void dump_time_exact_seconds(req_state *s, const char *name, real_time t)
{
  dump_time(s, name, std::chrono::time_point_cast<std::chrono::seconds>(t));
}

// 在指定节内输出所有者标识，未指定节名时使用 Owner。
void dump_owner(req_state *s, const std::string& id, const string& name,
		const char *section)
{
  if (!section)
    section = "Owner";
  s->formatter->open_object_section(section);
  s->formatter->dump_string("ID", id);
  // 缺少展示名时仍保留必需的标识字段。
  if (!name.empty()) {
    s->formatter->dump_string("DisplayName", name);
  }
  s->formatter->close_section();
}

// 先把所有者类型转换为统一的字符串标识。
void dump_owner(req_state *s, const rgw_owner& owner, const string& name,
		const char *section)
{
  std::string id = to_string(owner);
  dump_owner(s, id, name, section);
}

// 按已匹配的跨域规则输出允许项和预检缓存期限。
void dump_access_control(req_state *s, const char *origin,
			 const char *meth,
			 const char *hdr, const char *exp_hdr,
			 uint32_t max_age) {
  // 没有有效来源时整组跨域头都省略。
  if (origin && (origin[0] != '\0')) {
    dump_header(s, "Access-Control-Allow-Origin", origin);
    /* If the server specifies an origin host rather than "*",
     * then it must also include Origin in the Vary response header
     * to indicate to clients that server responses will differ
     * based on the value of the Origin request header.
     */
    // 指定来源时让缓存按请求来源区分响应。
    if (strcmp(origin, "*") != 0) {
      dump_header(s, "Vary", "Origin");
    }

    // 只列出规则返回的非空方法列表。
    if (meth && (meth[0] != '\0')) {
      dump_header(s, "Access-Control-Allow-Methods", meth);
    }
    // 允许客户端提交的头与客户端能读取的响应头分开声明。
    if (hdr && (hdr[0] != '\0')) {
      dump_header(s, "Access-Control-Allow-Headers", hdr);
    }
    if (exp_hdr && (exp_hdr[0] != '\0')) {
      dump_header(s, "Access-Control-Expose-Headers", exp_hdr);
    }
    // 无效哨兵表示未指定缓存秒数，零秒仍可输出。
    if (max_age != CORS_MAX_AGE_INVALID) {
      dump_header(s, "Access-Control-Max-Age", max_age);
    }
  }
}

// 由操作根据请求和跨域配置决定是否生成响应头。
void dump_access_control(req_state *s, RGWOp *op)
{
  string origin;
  string method;
  string header;
  string exp_header;
  unsigned max_age = CORS_MAX_AGE_INVALID;

  // 未生成匹配结果就不发送任何允许项。
  if (!op->generate_cors_headers(origin, method, header, exp_header, &max_age))
    return;

  dump_access_control(s, origin.c_str(), method.c_str(), header.c_str(),
		      exp_header.c_str(), max_age);
}

// 同一请求只输出一次格式化文档的开头。
void dump_start(req_state *s)
{
  if (!s->content_started) {
    s->formatter->output_header();
    // 标记的是正文格式已开始，HTTP 头仍可能尚未结束。
    s->content_started = true;
  }
}

// 将请求跟踪标识写入协议约定的响应头。
void dump_trans_id(req_state *s)
{
  // Swift 的两个兼容字段共用同一事务标识。
  if (s->prot_flags & RGW_REST_SWIFT) {
    dump_header(s, "X-Trans-Id", s->trans_id);
    dump_header(s, "X-Openstack-Request-Id", s->trans_id);
  // 其他路径只在标识非空时输出 S3 请求号。
  } else if (s->trans_id.length()) {
    dump_header(s, "x-amz-request-id", s->trans_id);
  }
}

// 补齐公共响应头并提交头部，随后刷出格式器中已有的正文。
void end_header(req_state* s, RGWOp* op, const char *content_type,
		const int64_t proposed_content_length, bool force_content_type,
		bool force_no_error)
{
  string ctype;

  // 错误与成功响应都带上可用的请求标识。
  dump_trans_id(s);

  // 仅成功访问付费桶且身份不是桶主时声明请求者付费。
  if ((!s->is_err()) && s->bucket &&
      (!s->auth.identity->is_owner_of(s->bucket->get_info().owner)) &&
      (s->bucket->get_info().requester_pays)) {
    dump_header(s, "x-amz-request-charged", "requester");
  }

  // 预处理失败时可能还没有可计算跨域规则的操作。
  if (op) {
    dump_access_control(s, op);
  }

  // Swift 未指定类型时即使正文为空也要求生成类型。
  if (s->prot_flags & RGW_REST_SWIFT && !content_type) {
    force_content_type = true;
  }

  /* do not send content type if content length is zero
     and the content type was not set by the user */
  // 强制指定或出错时按格式重选类型，否则只为空缺且已有内容的响应补类型。
  if (force_content_type || s->is_err() ||
      (!content_type && s->formatter && s->formatter->get_len() != 0)) {
    ctype = to_mime_type(s->format);
    // Swift 的自动类型同时声明 UTF-8 字符集。
    if (s->prot_flags & RGW_REST_SWIFT)
      ctype.append("; charset=utf-8");
    content_type = ctype.c_str();
  }
  // 自定义错误正文可要求跳过通用错误文档，保留调用方给出的长度。
  if (!force_no_error && s->is_err()) {
    // 先输出文档开头和请求错误字段，再封尾计算完整长度。
    dump_start(s);
    dump(s);
    s->formatter->output_footer();
    // 错误文档使用实际格式化字节数，覆盖原先预计的成功正文长度。
    dump_content_length(s, s->formatter ? s->formatter->get_len() : 0);
  } else {
    // 分块哨兵与省略长度哨兵分开处理。
    if (proposed_content_length == CHUNKED_TRANSFER_ENCODING) {
      dump_chunked_encoding(s);
    // 显式零长度也要写出，只有省略哨兵才跳过。
    } else if (proposed_content_length != NO_CONTENT_LENGTH) {
      dump_content_length(s, proposed_content_length);
    }
  }

  // 调用方和格式器均未指定类型时省略此头。
  if (content_type) {
    dump_header(s, "Content-Type", content_type);
  }

  // 优先使用配置的服务名，留空则带上网关发行版名。
  std::string srv = g_conf().get_val<std::string>("rgw_service_provider_name");
  if (!srv.empty()) {
    dump_header(s, "Server", srv);
  } else {
    dump_header(s, "Server", "Ceph Object Gateway (" CEPH_RELEASE_NAME ")");
  }

  try {
    // 通知前端结束头部，此时请求仍可继续写正文。
    RESTFUL_IO(s)->complete_header();
  } catch (rgw::io::Exception& e) {
    ldpp_dout(s, 0) << "ERROR: RESTFUL_IO(s)->complete_header() returned err="
		     << e.what() << dendl;
  }

  // 从正文阶段开始统计传输量，头部异常也会走到这里。
  ACCOUNTING_IO(s)->set_account(true);
  if (s->formatter) {
    // 先清空已生成的内容，后续流式数据可继续单独发送。
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 用非空端点和当前请求路径重建跳转地址。
static void build_redirect_url(req_state *s, const string& redirect_base, string *redirect_url)
{
  string& dest_uri = *redirect_url;
  
  dest_uri = redirect_base;
  /*
   * request_uri is always start with slash, so we need to remove
   * the unnecessary slash at the end of dest_uri.
   */
  // 路径自带起始斜杠，只去掉端点末尾的一个斜杠。
  if (dest_uri[dest_uri.size() - 1] == '/') {
    dest_uri = dest_uri.substr(0, dest_uri.size() - 1);
  }
  dest_uri += s->info.request_uri;
  // 查询参数独立保存，有内容时才补问号。
  if (!s->info.request_params.empty()) {
    dest_uri += "?";
    dest_uri += s->info.request_params;
  }
}

// 请求提前终止时让协议层先接管错误，剩余错误再走公共回包。
void abort_early(req_state *s, RGWOp* op, int err_no,
		 RGWHandler* handler, optional_yield y)
{
  string error_content("");
  // 路由或初始化失败可能没有格式器，此时用 JSON 承载错误。
  if (!s->formatter) {
    s->formatter = new JSONFormatter;
    s->format = RGWFormat::JSON;
  }

  // op->error_handler is responsible for calling it's handler error_handler
  // 已有操作时由它负责转交处理器，避免两次处理同一错误。
  if (op != NULL) {
    int new_err_no;
    // 回调可以替换错误码、提供自定义正文或自行完成响应。
    new_err_no = op->error_handler(err_no, &error_content, y);
    ldpp_dout(s, 20) << "op->ERRORHANDLER: err_no=" << err_no
		      << " new_err_no=" << new_err_no << dendl;
    err_no = new_err_no;
  // 操作还未创建时直接给已选中的处理器一次接管机会。
  } else if (handler != NULL) {
    int new_err_no;
    new_err_no = handler->error_handler(err_no, &error_content, y);
    ldpp_dout(s, 20) << "handler->ERRORHANDLER: err_no=" << err_no
		      << " new_err_no=" << new_err_no << dendl;
    err_no = new_err_no;
  }

  // If the error handler(s) above dealt with it completely, they should have
  // returned 0. If non-zero, we need to continue here.
  // 回调返回零表示已完成响应，不能再写第二条状态行。
  if (err_no) {
    // Watch out, we might have a custom error state already set!
    // 保留协议层预设的非零且非 200 状态。
    if (!s->err.http_ret || s->err.http_ret == 200) {
      // 只有仍处于初始状态时才按内部错误生成协议错误。
      set_req_state_err(s, err_no);
    }

    // 资源未找到且已指定目标区域时，把本次回包改为永久跳转。
    if (s->err.http_ret == 404 && !s->redirect_zone_endpoint.empty()) {
      s->err.http_ret = 301;
      err_no = -ERR_PERMANENT_REDIRECT;
      // 让客户端携原路径和查询参数访问目标区域。
      build_redirect_url(s, s->redirect_zone_endpoint, &s->redirect);
    }

    // 所有状态改写必须先于状态行输出。
    dump_errno(s);
    // 只给具有正等待时间的限流错误附上重试提示。
    if (err_no == -ERR_RATE_LIMITED && s->ratelimit_retry_after > 0) {
      dump_header(s, "Retry-After",
                  static_cast<long long>(s->ratelimit_retry_after));
    }
    // 桶信息仍受暴露配置限制。
    dump_bucket_from_state(s);
    // 只有永久重定向和网站重定向在此选择跳转目标。
    if (err_no == -ERR_PERMANENT_REDIRECT || err_no == -ERR_WEBSITE_REDIRECT) {
      string dest_uri;
      // 优先采用已经构造好的完整地址。
      if (!s->redirect.empty()) {
        dest_uri = s->redirect;
      // 缺少显式地址时尝试用区域组端点重建。
      } else if (!s->zonegroup_endpoint.empty()) {
        build_redirect_url(s, s->zonegroup_endpoint, &dest_uri);
      }

      // 两种来源都为空就不发 Location。
      if (!dest_uri.empty()) {
        dump_redirect(s, dest_uri);
      }
    }

    // 自定义错误页与通用错误文档互斥。
    if (!error_content.empty()) {
      /*
       * TODO we must add all error entries as headers here:
       * when having a working errordoc, then the s3 error fields are
       * rendered as HTTP headers, e.g.:
       *   x-amz-error-code: NoSuchKey
       *   x-amz-error-message: The specified key does not exist.
       *   x-amz-error-detail-Key: foo
       */
      // 按自定义正文长度结束头部，最后一个参数禁止再生成标准错误体。
      end_header(s, op, NULL, error_content.size(), false, true);
      try {
        // 直接写自定义内容，写失败只记录异常，不再重发状态。
        RESTFUL_IO(s)->send_body(error_content.c_str(), error_content.size());
      } catch (rgw::io::Exception& e) {
        ldpp_dout(s, 0) << "ERROR: abort_early: send_body() returned err="
                        << e.what() << dendl;
      }
    } else {
      // 无自定义正文时由公共收尾根据请求错误生成内容。
      end_header(s, op);
    }
  }
  // 即使协议回调已接管响应，本次提前退出仍计入失败请求。
  perfcounter->inc(l_rgw_failed_req);
}

// 通知等待中的客户端可以继续发送请求体，这不是最终状态。
void dump_continue(req_state * const s)
{
  try {
    RESTFUL_IO(s)->send_100_continue();
  } catch (rgw::io::Exception& e) {
    ldpp_dout(s, 0) << "ERROR: RESTFUL_IO(s)->send_100_continue() returned err="
		     << e.what() << dendl;
  }
}

// 输出字节范围，结束偏移包含在返回区间内。
void dump_range(req_state* const s,
                const uint64_t ofs,
                const uint64_t end,
		const uint64_t total)
{
  /* dumping range into temp buffer first, as libfcgi will fail to digest
   * %lld */
  char range_buf[128];
  size_t len;

  // 总长度为零时用星号代替不存在的起止位置。
  if (! total) {
    len = snprintf(range_buf, sizeof(range_buf), "bytes */%lld",
                   static_cast<long long>(total));
  } else {
    len = snprintf(range_buf, sizeof(range_buf), "bytes %lld-%lld/%lld",
                   static_cast<long long>(ofs),
                   static_cast<long long>(end),
                   static_cast<long long>(total));
  }

  return dump_header(s, "Content-Range", std::string_view(range_buf, len));
}


// 向前端提交正文，发送异常转换为负错误码。
int dump_body(req_state* const s,
              const char* const buf,
              const size_t len)
{
  bool healthcheck = false;
  // we dont want to limit health checks
  if(s->op_type == RGW_OP_GET_HEALTH_CHECK)
    healthcheck = true;
  // 发送前按拟写字节数扣减用户额度，失败路径在此不回补。
  if(len > 0 && !healthcheck) {
    const char *method = s->info.method;
    s->ratelimit_data->decrease_bytes(method, s->ratelimit_user_name, len, &s->user_ratelimit);
    // 只有已绑定有效桶时才同时扣减桶额度。
    if(!rgw::sal::Bucket::empty(s->bucket.get()))
      s->ratelimit_data->decrease_bytes(method, s->ratelimit_bucket_marker, len, &s->bucket_ratelimit);
  }
  try {
    return RESTFUL_IO(s)->send_body(buf, len);
  } catch (rgw::io::Exception& e) {
    return -e.code().value();
  }
}

// 以缓冲链实际长度发送，正文可含零字节。
int dump_body(req_state* const s, /* const */ ceph::buffer::list& bl)
{
  return dump_body(s, bl.c_str(), bl.length());
}

// 字符串正文同样显式传长度，避免在内嵌零处截断。
int dump_body(req_state* const s, const std::string& str)
{
  return dump_body(s, str.c_str(), str.length());
}

// 最多读取指定字节数，按实际读到的正长度扣减额度。
int recv_body(req_state* const s,
              char* const buf,
              const size_t max)
{
  int len;
  try {
    // 先从前端接收，异常时直接返回负错误码。
    len = RESTFUL_IO(s)->recv_body(buf, max);
  } catch (rgw::io::Exception& e) {
    return -e.code().value();
  }
  bool healthcheck = false;
  // we dont want to limit health checks
  if(s->op_type ==  RGW_OP_GET_HEALTH_CHECK)
    healthcheck = true;
  // 读到流尾时不发生新的字节扣减。
  if(len > 0 && !healthcheck) {
    const char *method = s->info.method;
    s->ratelimit_data->decrease_bytes(method, s->ratelimit_user_name, len, &s->user_ratelimit);
    // 请求已有桶上下文时再计入桶级限额。
    if(!rgw::sal::Bucket::empty(s->bucket.get()))
      s->ratelimit_data->decrease_bytes(method, s->ratelimit_bucket_marker, len, &s->bucket_ratelimit);
  }
  return len;

}

// 收集范围和条件读取头，实际是否返回对象数据由后续操作决定。
int RGWGetObj_ObjStore::get_params(optional_yield y)
{
  // 保存范围原文，供后续按对象大小解释偏移。
  range_str = s->info.env->get("HTTP_RANGE");
  // 时间条件和实体标签条件分别保留，缺失的头不在这里补值。
  if_mod = s->info.env->get("HTTP_IF_MODIFIED_SINCE");
  if_unmod = s->info.env->get("HTTP_IF_UNMODIFIED_SINCE");
  if_match = s->info.env->get("HTTP_IF_MATCH");
  if_nomatch = s->info.env->get("HTTP_IF_NONE_MATCH");

  // 仅系统请求可使用目标区域版本信息和内部统计参数。
  if (s->system_request) {
    // 未提供目标区域短标识或版本号时按零读取。
    mod_zone_id = s->info.env->get_int("HTTP_DEST_ZONE_SHORT_ID", 0);
    mod_pg_ver = s->info.env->get_int("HTTP_DEST_PG_VER", 0);
    // 内部 stat 参数按是否出现判断，不解析其值。
    rgwx_stat = s->info.args.exists(RGW_SYS_PARAM_PREFIX "stat");
    // 统计请求关闭数据读取，原本关闭的读取也不会被重新开启。
    get_data &= (!rgwx_stat);
  }

  return 0;
}

// 直接取已解码的参数值，同时允许调用者区分空值与缺参。
int RESTArgs::get_string(req_state *s, const string& name,
			 const string& def_val, string *val, bool *existed)
{
  // RGWHTTPArgs::parse() has already url-decoded the value. decoding it
  // again would turn an encoded '+' into a space and '%25XX' into a byte
  bool exists;
  *val = s->info.args.get(name, &exists);

  // 存在标志可省略，提供时反映原请求而非默认值。
  if (existed)
    *existed = exists;

  // 只有键缺失才替换输出，显式空串仍是有效输入。
  if (!exists) {
    *val = def_val;
    return 0;
  }

  return 0;
}

// 读取无符号长整数，缺参成功与转换失败分开返回。
int RESTArgs::get_uint64(req_state *s, const string& name,
			 uint64_t def_val, uint64_t *val, bool *existed)
{
  bool exists;
  string sval = s->info.args.get(name, &exists);

  // 在转换前报告键是否存在，非法输入也算已提供。
  if (existed)
    *existed = exists;

  // 缺少参数时直接使用调用方的数值，无需字符串转换。
  if (!exists) {
    *val = def_val;
    return 0;
  }

  // 显式值交给无符号转换器，保留其错误码。
  int r = stringtoull(sval, val);
  if (r < 0)
    return r;

  return 0;
}

// 有符号长整数按原始文本解析，允许调用方另查存在性。
int RESTArgs::get_int64(req_state *s, const string& name,
			int64_t def_val, int64_t *val, bool *existed)
{
  bool exists;
  string sval = s->info.args.get(name, &exists);

  // 先写存在标志，避免把解析失败误当成缺参。
  if (existed)
    *existed = exists;

  // 默认值只填补缺失的键。
  if (!exists) {
    *val = def_val;
    return 0;
  }

  // 使用有符号转换并向上传递负错误码。
  int r = stringtoll(sval, val);
  if (r < 0)
    return r;

  return 0;
}

// 按无符号 32 位目标读取参数。
int RESTArgs::get_uint32(req_state *s, const string& name,
			 uint32_t def_val, uint32_t *val, bool *existed)
{
  bool exists;
  string sval = s->info.args.get(name, &exists);

  // 可选输出记录查询串中是否包含该键。
  if (existed)
    *existed = exists;

  // 缺参时返回预设的无符号值。
  if (!exists) {
    *val = def_val;
    return 0;
  }

  // 显式传入的文本必须通过对应宽度的数值转换。
  int r = stringtoul(sval, val);
  if (r < 0)
    return r;

  return 0;
}

// 读取有符号 32 位值，返回码独立于解析出的数值。
int RESTArgs::get_int32(req_state *s, const string& name,
			int32_t def_val, int32_t *val, bool *existed)
{
  bool exists;
  string sval = s->info.args.get(name, &exists);

  // 即使后面转换出错也保留键的存在信息。
  if (existed)
    *existed = exists;

  // 键缺失时不尝试解析空字符串。
  if (!exists) {
    *val = def_val;
    return 0;
  }

  // 让调用方收到转换器的原始失败原因。
  int r = stringtol(sval, val);
  if (r < 0)
    return r;

  return 0;
}

// 将日期参数解析为同时保存秒和纳秒的时间值。
int RESTArgs::get_time(req_state *s, const string& name,
		       const utime_t& def_val, utime_t *val, bool *existed)
{
  bool exists;
  string sval = s->info.args.get(name, &exists);

  // 需要区分显式日期与默认时间时可取存在标志。
  if (existed)
    *existed = exists;

  // 未给日期就沿用完整默认时间，包括其亚秒部分。
  if (!exists) {
    *val = def_val;
    return 0;
  }

  uint64_t epoch, nsec;

  // 日期解析失败时不使用未完成的两个时间分量。
  int r = utime_t::parse_date(sval, &epoch, &nsec);
  if (r < 0)
    return r;

  // 成功后再合并纪元秒和秒内纳秒。
  *val = utime_t(epoch, nsec);

  return 0;
}

// 只提取日期对应的纪元秒，忽略亚秒分量。
int RESTArgs::get_epoch(req_state *s, const string& name, uint64_t def_val, uint64_t *epoch, bool *existed)
{
  bool exists;
  string date = s->info.args.get(name, &exists);

  // 存在性与日期是否合法由两个输出分别表达。
  if (existed)
    *existed = exists;

  // 没有日期参数时直接返回默认秒数。
  if (!exists) {
    *epoch = def_val;
    return 0;
  }

  // 纳秒输出传空指针，日期格式错误仍向上传递。
  int r = utime_t::parse_date(date, epoch, NULL);
  if (r < 0)
    return r;

  return 0;
}

// 布尔开关区分未出现、仅出现键名和显式真假值。
int RESTArgs::get_bool(req_state *s, const string& name, bool def_val, bool *val, bool *existed)
{
  bool exists;
  string sval = s->info.args.get(name, &exists);

  // 调用方可以辨别默认值与请求显式选择的相同值。
  if (existed)
    *existed = exists;

  // 未出现开关才按调用方默认值成功返回。
  if (!exists) {
    *val = def_val;
    return 0;
  }

  const char *str = sval.c_str();

  // 只写键名也表示启用，文字真值忽略大小写。
  if (sval.empty() ||
      strcasecmp(str, "true") == 0 ||
      sval.compare("1") == 0) {
    *val = true;
    return 0;
  }

  // 剩余输入只接受 false 或零，非法值恢复默认并报告参数错误。
  if (strcasecmp(str, "false") != 0 &&
      sval.compare("0") != 0) {
    *val = def_val;
    return -EINVAL;
  }

  *val = false;
  return 0;
}


// 流式操作首次启动时确定状态并发出公共头。
void RGWRESTFlusher::do_start(int ret)
{
  // 将当前操作结果映射为 HTTP 状态，后面的片段不能改写它。
  set_req_state_err(s, ret); /* no going back from here */
  dump_errno(s);
  // 初始化正文格式，再由公共收尾提交头部。
  dump_start(s);
  end_header(s, op);
  // 对公共收尾后的请求格式器再次执行封尾和重置。
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 后续刷新只输出已积累的数据，不再提交状态行。
void RGWRESTFlusher::do_flush()
{
  rgw_flush_formatter(s, s->formatter);
}

// PUT 有声明长度时先按最大上传字节数拒绝过大请求。
int RGWPutObj_ObjStore::verify_params()
{
  // 长度缺失时留待逐块读取阶段检查累计大小。
  if (s->length) {
    off_t len = atoll(s->length);
    if (len > (off_t)(s->cct->_conf->rgw_max_put_size)) {
      return -ERR_TOO_LARGE;
    }
  }

  return 0;
}

// 保存客户端提供的 Base64 摘要，供上传流程核对。
int RGWPutObj_ObjStore::get_params(optional_yield y)
{
  supplied_md5_b64 = s->info.env->get("HTTP_CONTENT_MD5");

  return 0;
}

// 从当前对象偏移继续读取一块，返回本次有效字节数。
int RGWPutObj_ObjStore::get_data(bufferlist& bl)
{
  size_t cl;
  // 单次分配上限取配置的块字节数。
  uint64_t chunk_size = s->cct->_conf->rgw_max_chunk_size;
  if (s->length) {
    // 定长请求扣除已消费偏移，最后一块只申请剩余部分。
    cl = atoll(s->length) - ofs;
    if (cl > chunk_size)
      cl = chunk_size;
  } else {
    // 未知总长时每轮尝试读取完整块。
    cl = chunk_size;
  }

  int len = 0;
  {
    // 将本轮请求体读取计入传输统计。
    ACCOUNTING_IO(s)->set_account(true);
    bufferptr bp(cl);

    // 前端返回实际读取量，不能把申请大小直接追加到对象。
    const auto read_len  = recv_body(s, bp.c_str(), cl);
    // 此处出错直接退出，未执行下方关闭计量的语句。
    if (read_len < 0) {
      return read_len;
    }

    len = read_len;
    // 只追加已填入的区间，偏移由上层按返回长度推进。
    bl.append(bp, 0, len);

    ACCOUNTING_IO(s)->set_account(false);
  }

  // 追加后再检查累计大小，超限时调用方必须先看错误码。
  if ((uint64_t)ofs + len > s->cct->_conf->rgw_max_put_size) {
    return -ERR_TOO_LARGE;
  }

  return len;
} /* RGWPutObj_ObjStore::get_data(bufferlist& bl) */


/*
 * parses params in the format: 'first; param1=foo; param2=bar'
 */
// 把媒体类型或表单字段主值与分号后的参数分开。
void RGWPostObj_ObjStore::parse_boundary_params(const std::string& params_str,
                                                std::string& first,
                                                std::map<std::string,
                                                std::string>& params)
{
  size_t pos = params_str.find(';');
  // 没有分号就只取去除首尾空白的主值。
  if (std::string::npos == pos) {
    first = rgw_trim_whitespace(params_str);
    return;
  }

  // 保留首段供调用方判断媒体类型。
  first = rgw_trim_whitespace(params_str.substr(0, pos));
  pos++;

  // 每轮取到下一个分号，末段直接延伸至字符串末尾。
  while (pos < params_str.size()) {
    size_t end = params_str.find(';', pos);
    if (std::string::npos == end) {
      end = params_str.size();
    }

    std::string param = params_str.substr(pos, end - pos);
    // 只以第一个等号切分，值内其余等号保留。
    size_t eqpos = param.find('=');

    // 有值参数去掉名称空白和值的外围引号，同名后项覆盖前项。
    if (std::string::npos != eqpos) {
      std::string param_name = rgw_trim_whitespace(param.substr(0, eqpos));
      std::string val = rgw_trim_quotes(param.substr(eqpos + 1));
      params[std::move(param_name)] = std::move(val);
    } else {
      // 无等号仍登记参数名，值为空串。
      params[rgw_trim_whitespace(param)] = "";
    }

    // 越过已消费的分号，继续扫描下一项。
    pos = end + 1;
  }
}

// 解析单行分段头，分开字段名、主值和附加参数。
int RGWPostObj_ObjStore::parse_part_field(const std::string& line,
                                          std::string& field_name,  /* out */
                                          post_part_field& field)   /* out */
{
  size_t pos = line.find(':');
  // 缺少冒号无法识别字段，终止该段解析。
  if (pos == string::npos)
    return -EINVAL;

  field_name = line.substr(0, pos);
  // 冒号后没有内容仍接受字段名。
  if (pos >= line.size() - 1)
    return 0;

  // 复用分号解析规则提取 name 等属性。
  parse_boundary_params(line.substr(pos + 1), field.val, field.params);

  return 0;
}

// 调用方提供两个可读字节，只有连续的回车换行才算行尾。
static bool is_crlf(const char *s)
{
  return (*s == '\r' && *(s + 1) == '\n');
}

/*
 * find the index of the boundary, if exists, or optionally the next end of line
 * also returns how many bytes to skip
 */
// 搜索当前窗口中的行尾或分隔符，分别返回内容长度和额外丢弃的字节数。
static int index_of(ceph::bufferlist& bl,
                    uint64_t max_len,
                    const std::string& str,
                    const bool check_crlf,
                    bool& reached_boundary,
                    int& skip)
{
  // 每轮先清掉上次命中的边界和跳过量。
  reached_boundary = false;
  skip = 0;

  // 快速比较会取前两个字符，过短的边界不能参与搜索。
  if (str.size() < 2) // we assume boundary is at least 2 chars (makes it easier with crlf checks)
    return -EINVAL;

  // 缓冲区连完整边界都容不下时直接报告未找到。
  if (bl.length() < str.size())
    return -1;

  const char *buf = bl.c_str();
  const char *s = str.c_str();

  // 扫描上限不能超过实际缓存字节数。
  if (max_len > bl.length())
    max_len = bl.length();

  // 逐字节推进候选起点，首个命中决定本轮切分位置。
  for (uint64_t i = 0; i < max_len; i++, buf++) {
    // 按行读时把回车换行留在输出里，正文模式则允许任意换行。
    if (check_crlf &&
	i >= 1 &&
	is_crlf(buf - 1)) {
      return i + 1; // skip the crlf
    }
    // 先比对起始两字节，再核对整段边界文本。
    if ((i < max_len - str.size() + 1) &&
	(buf[0] == s[0] && buf[1] == s[1]) &&
	(strncmp(buf, s, str.size()) == 0)) {
      // 标记当前分段结束，边界本身不算正文。
      reached_boundary = true;
      skip = str.size();

      /* oh, great, now we need to swallow the preceding crlf
       * if exists
       */
      // 将边界前紧邻的回车换行从内容长度移入跳过量。
      if ((i >= 2) &&
	  is_crlf(buf - 2)) {
	i -= 2;
	skip += 2;
      }
      return i;
    }
  }

  // 未命中时调用者仍可消费本轮数据。
  return -1;
}

// 从跨次保留的缓冲区切出一行或一段正文，并识别表单终止标志。
int RGWPostObj_ObjStore::read_with_boundary(ceph::bufferlist& bl,
                                            uint64_t max,
                                            const bool check_crlf,
                                            bool& reached_boundary,
                                            bool& done)
{
  // 在目标字节数之外预留回车换行和完整边界的探测空间。
  uint64_t cl = max + 2 + boundary.size();

  // 现有数据不足目标量时才补读，保留上轮预读的前缀。
  if (max > in_data.length()) {
    uint64_t need_to_read = cl - in_data.length();

    bufferptr bp(need_to_read);

    // 只在接收请求体期间计量，检查错误前先关闭计量。
    ACCOUNTING_IO(s)->set_account(true);
    const auto read_len = recv_body(s, bp.c_str(), need_to_read);
    ACCOUNTING_IO(s)->set_account(false);
    if (read_len < 0) {
      return read_len;
    }
    // 短读时只缓存实际收到的部分。
    in_data.append(bp, 0, read_len);
  }

  // 遇到普通分隔符只结束当前段，整个表单是否结束另行判断。
  done = false;
  int skip;
  // 同时取得切分点和分隔符占用量，按行模式还会在换行处停下。
  const int index = index_of(in_data, cl, boundary, check_crlf,
                             reached_boundary, skip);
  // 找到切分点就用它替换原目标长度。
  if (index >= 0) {
    max = index;
  }

  // 未读满时把可交付长度限制在缓存范围内。
  if (max > in_data.length()) {
    max = in_data.length();
  }

  // 先截出返回内容，后续游标还会越过不交付的分隔字节。
  bl.substr_of(in_data, 0, max);

  ceph::bufferlist new_read_data;

  /*
   * now we need to skip boundary for next time, also skip any crlf, or
   * check to see if it's the last final boundary (marked with "--" at the end
   */
  // 仅边界命中才需要检查后面两个字节的含义。
  if (reached_boundary) {
    int left = in_data.length() - max;
    // 尾部不足以判断下一段或终止符时再补读差额。
    if (left < skip + 2) {
      int need = skip + 2 - left;
      bufferptr boundary_bp(need);
      ACCOUNTING_IO(s)->set_account(true);
      // 这次补读也计入请求体流量。
      const int r = recv_body(s, boundary_bp.c_str(), need);
      ACCOUNTING_IO(s)->set_account(false);
      // 补读失败直接返回，尚未更新剩余数据窗口。
      if (r < 0) {
        return r;
      }
      // 此处分配的整块都会追加，未按非负返回值另行截短。
      in_data.append(boundary_bp);
    }
    // 游标越过边界和可能被剔除的前置换行。
    max += skip; // skip boundary for next time
    if (in_data.length() >= max + 2) {
      const char *data = in_data.c_str();
      // 普通边界后的换行一并消费，下一轮从分段头开始。
      if (is_crlf(data + max)) {
	max += 2;
      } else {
	// 两个连字符标记最后一个边界，同时将终止信息传回上层。
	if (*(data + max) == '-' &&
	    *(data + max + 1) == '-') {
	  done = true;
	  max += 2;
	}
      }
    }
  }

  // 只保留尚未消费的尾部，供下一次读取复用。
  new_read_data.substr_of(in_data, max, in_data.length() - max);
  in_data = new_read_data;

  return 0;
}

// 解析表单头时开启行尾检测，允许逐行读取字段。
int RGWPostObj_ObjStore::read_line(ceph::bufferlist& bl,
                                   const uint64_t max,
                                   bool& reached_boundary,
                                   bool& done)
{
  return read_with_boundary(bl, max, true, reached_boundary, done);
}

// 读取文件数据时关闭行尾检测，避免把文件中的换行当成分段。
int RGWPostObj_ObjStore::read_data(ceph::bufferlist& bl,
                                   const uint64_t max,
                                   bool& reached_boundary,
                                   bool& done)
{
  return read_with_boundary(bl, max, false, reached_boundary, done);
}


// 读完当前表单段的字段，空行之后的数据留给正文读取。
int RGWPostObj_ObjStore::read_form_part_header(struct post_form_part* const part,
                                               bool& done)
{
  bufferlist bl;
  bool reached_boundary;
  uint64_t chunk_size = s->cct->_conf->rgw_max_chunk_size;
  // 以配置块大小作为单次读行的目标字节数。
  int r = read_line(bl, chunk_size, reached_boundary, done);
  if (r < 0) {
    return r;
  }

  // 已见最终边界时不再构建新分段。
  if (done) {
    return 0;
  }

  // 首行可能只是起始边界，需要再取一行作为字段。
  if (reached_boundary) { // skip the first boundary
    r = read_line(bl, chunk_size, reached_boundary, done);
    if (r < 0) {
      return r;
    // 第二次读取也可能已抵达表单末尾。
    } else if (done) {
      return 0;
    }
  }

  // 每轮解析一个字段并保留到当前分段，直到空行或边界。
  while (true) {
  /*
   * iterate through fields
   */
    // 去掉行尾和外围空白后再判定是否为分隔空行。
    std::string line = rgw_trim_whitespace(string(bl.c_str(), bl.length()));

    if (line.empty()) {
      break;
    }

    struct post_part_field field;

    string field_name;
    // 格式错误立即中止，避免把错误字段当成正文。
    r = parse_part_field(line, field_name, field);
    if (r < 0) {
      return r;
    }

    // 按忽略大小写的字段名保存，后来的同名项覆盖原项。
    part->fields[field_name] = field;

    // 表单项名称来自内容处置头的 name 参数。
    if (stringcasecmp(field_name, "Content-Disposition") == 0) {
      part->name = field.params["name"];
    }

    // 当前行已碰到边界时不再消耗下一段的头部。
    if (reached_boundary) {
      break;
    }

    // 继续读下一行，接收错误原样返回。
    r = read_line(bl, chunk_size, reached_boundary, done);
    if (r < 0) {
      return r;
    }
  }

  return 0;
}

// 按名称取文本表单项，缺失时保持调用方输出不变。
bool RGWPostObj_ObjStore::part_str(parts_collection_t& parts,
                                   const std::string& name,
                                   std::string* val)
{
  const auto iter = parts.find(name);
  // 查不到键时返回假，区别于已提交空文本。
  if (std::end(parts) == iter) {
    return false;
  }

  ceph::bufferlist& data = iter->second.data;
  // 按数据长度构造字符串，再去掉外围空白。
  std::string str = string(data.c_str(), data.length());
  *val = rgw_trim_whitespace(str);
  return true;
}

// 取表单文本并为缺失项提供同样去除空白的默认值。
std::string RGWPostObj_ObjStore::get_part_str(parts_collection_t& parts,
                                              const std::string& name,
                                              const std::string& def_val)
{
  std::string val;

  // 已存在的空项也优先于默认值。
  if (part_str(parts, name, &val)) {
    return val;
  } else {
    return rgw_trim_whitespace(def_val);
  }
}

// 取表单项的原始字节，保留首尾空白。
bool RGWPostObj_ObjStore::part_bl(parts_collection_t& parts,
                                  const std::string& name,
                                  ceph::bufferlist* pbl)
{
  const auto iter = parts.find(name);
  // 缺少该项时不替换输出缓冲链。
  if (std::end(parts) == iter) {
    return false;
  }

  *pbl = iter->second.data;
  return true;
}

// 表单上传要求已知请求总长，并用它预检大小。
int RGWPostObj_ObjStore::verify_params()
{
  /*  check that we have enough memory to store the object
  note that this test isn't exact and may fail unintentionally
  for large requests is */
  // 缺少长度与声明零字节是两种不同情况。
  if (!s->length) {
    return -ERR_LENGTH_REQUIRED;
  }
  off_t len = atoll(s->length);
  // 上限比较包括表单头和边界在内的请求长度。
  if (len > (off_t)(s->cct->_conf->rgw_max_put_size)) {
    return -ERR_TOO_LARGE;
  }

  // 长度通过后才记录可选内容摘要。
  supplied_md5_b64 = s->info.env->get("HTTP_CONTENT_MD5");

  return 0;
}

// 从请求头确定表单分隔符，为后续读取内嵌参数做准备。
int RGWPostObj_ObjStore::get_params(optional_yield y)
{
  // 客户端等待继续信号时，读取表单字段前必须先回应。
  if (s->expect_cont) {
    /* OK, here it really gets ugly. With POST, the params are embedded in the
     * request body, so we need to continue before being able to actually look
     * at them. This diverts from the usual request flow. */
    dump_continue(s);
    // 清掉待发送标记，避免后续阶段重复发送临时响应。
    s->expect_cont = false;
  }

  std::string req_content_type_str = s->info.env->get("CONTENT_TYPE", "");
  std::string req_content_type;
  std::map<std::string, std::string> params;
  // 从同一个头中分别取媒体类型和边界参数。
  parse_boundary_params(req_content_type_str, req_content_type, params);

  // 拒绝其他媒体类型，同时保存可供上层使用的原因。
  if (req_content_type.compare("multipart/form-data") != 0) {
    err_msg = "Request Content-Type is not multipart/form-data";
    return -EINVAL;
  }

  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    ldpp_dout(s, 20) << "request content_type_str="
		      << req_content_type_str << dendl;
    ldpp_dout(s, 20) << "request content_type params:" << dendl;

    for (const auto& pair : params) {
      ldpp_dout(s, 20) << " " << pair.first << " -> " << pair.second
			<< dendl;
    }
  }

  // 按参数名查找分隔符，缺键时无法定位表单项。
  const auto iter = params.find("boundary");
  if (std::end(params) == iter) {
    err_msg = "Missing multipart boundary specification";
    return -EINVAL;
  }

  /* Create the boundary. */
  // 正文实际分隔行比头中给出的值多两个前导连字符。
  boundary = "--";
  boundary.append(iter->second);

  return 0;
}


// 按参数正文大小限制读入 ACL 文档。
int RGWPutACLs_ObjStore::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // 包装器读取成功后调用 AWS4 认证收尾，但返回的仍是读取状态。
  std::tie(op_ret, data) = read_all_input(s, max_size, false);
  ldpp_dout(s, 20) << "RGWPutACLs_ObjStore::get_params read data is: " << data.c_str() << dendl;
  return op_ret;
}

// 将生命周期配置正文保存到操作，读取错误由操作结果传递。
int RGWPutLC_ObjStore::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // 此处虽传入 false，当前操作层包装器调用底层时使用默认分块选项。
  std::tie(op_ret, data) = read_all_input(s, max_size, false);
  return op_ret;
}

// 读取桶级对象锁配置，使用参数文档的字节上限。
int RGWPutBucketObjectLock_ObjStore::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // 将正文和返回码一同交给后续配置解析。
  std::tie(op_ret, data) = read_all_input(s, max_size, false);
  return op_ret;
}

// 读取对象法律保留设置，暂存原始正文供操作解释。
int RGWPutObjLegalHold_ObjStore::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // 先返回读取结果，避免把接收失败当作空配置。
  std::tie(op_ret, data) = read_all_input(s, max_size, false);
  return op_ret;
}


// 无声明长度时逐轮扩大读取窗口，短读即结束。
static std::tuple<int, bufferlist> read_all_chunked_input(req_state *s, const uint64_t max_read)
{
#define READ_CHUNK 4096
#define MAX_READ_CHUNK (128 * 1024)
  // 首轮读取 4 KiB，满读后最多扩到每轮 128 KiB。
  int need_to_read = READ_CHUNK;
  // 累计量预先包含本轮计划读取的字节数。
  int total = need_to_read;
  bufferlist bl;

  int read_len = 0;
  do {
    // 末尾额外留一字节供字符串访问。
    bufferptr bp(need_to_read + 1);
    read_len = recv_body(s, bp.c_str(), need_to_read);
    // 前端失败时随错误码返回此前已积累的内容。
    if (read_len < 0) {
      return std::make_tuple(read_len, std::move(bl));
    }

    // 末尾补零但不把它计入缓冲链长度。
    bp.c_str()[read_len] = '\0';
    bp.set_length(read_len);
    bl.append(bp);

    // 只有本轮读满才扩窗并检查累计上限。
    if (read_len == need_to_read) {
      if (need_to_read < MAX_READ_CHUNK)
	need_to_read *= 2;

      // 超限时已追加本轮数据，返回范围错误和现有缓冲链。
      if ((unsigned)total > max_read) {
	return std::make_tuple(-ERANGE, std::move(bl));
      }
      // 为下次满读检查预先计入下一窗口。
      total += need_to_read;
    } else {
      // 短读直接结束，这条路径没有再次比较总长度。
      break;
    }
  } while (true);

  return std::make_tuple(0, std::move(bl));
}

// 依据长度字段是否存在选择定长或分块读取，结果同时携带状态和字节链。
std::tuple<int, bufferlist > rgw_rest_read_all_input(req_state *s,
                                        const uint64_t max_len,
                                        const bool allow_chunked)
{
  size_t cl = 0;
  int len = 0;
  bufferlist bl;

  // 优先使用预处理选中的长度文本。
  if (s->length)
    cl = atoll(s->length);
  // 禁止分块且未提供长度时直接报告需要长度。
  else if (!allow_chunked)
    return std::make_tuple(-ERR_LENGTH_REQUIRED, std::move(bl));

  // 显式零长度不会落入后面的缺长分块分支。
  if (cl) {
    // 定长输入在分配内存前按字节上限拒绝。
    if (cl > (size_t)max_len) {
      return std::make_tuple(-ERANGE, std::move(bl));
    }

    bufferptr bp(cl + 1);
  
    // 只调用一次前端接收，负值作为读取错误返回。
    len = recv_body(s, bp.c_str(), cl);
    if (len < 0) {
      return std::make_tuple(len, std::move(bl));
    }

    // 以实际返回值设置有效区间，额外的零字节不属于正文。
    bp.c_str()[len] = '\0';
    bp.set_length(len);
    bl.append(bp);

  // 仅允许分块且确实没有长度字段时检查传输编码。
  } else if (allow_chunked && !s->length) {
    const char *encoding = s->info.env->get("HTTP_TRANSFER_ENCODING");
    // 编码必须精确等于小写 chunked，否则仍按缺长拒绝。
    if (!encoding || strcmp(encoding, "chunked") != 0)
      return std::make_tuple(-ERR_LENGTH_REQUIRED, std::move(bl));

    int ret = 0;
    // 分块读取失败也保留已经取得的数据。
    std::tie(ret, bl) = read_all_chunked_input(s, max_len);
    if (ret < 0)
      return std::make_tuple(ret, std::move(bl));
  }

  return std::make_tuple(0, std::move(bl));
}

// 完成分段上传需要上传标识和正文中的分段清单。
int RGWCompleteMultipart_ObjStore::get_params(optional_yield y)
{
  upload_id = s->info.args.get("uploadId");

  // 标识为空就立即退出，不再接收清单。
  if (upload_id.empty()) {
    op_ret = -ENOTSUP;
    return op_ret;
  }

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // 按参数正文限制读取清单，读取失败阻止后续合并。
  std::tie(op_ret, data) = read_all_input(s, max_size);
  if (op_ret < 0)
    return op_ret;

  return 0;
}

// 解析同一次上传内的分段分页位置和返回条数。
int RGWListMultipart_ObjStore::get_params(optional_yield y)
{
  upload_id = s->info.args.get("uploadId");

  // 此处只暂存错误而未返回，后面的条数解析可能覆盖它。
  if (upload_id.empty()) {
    op_ret = -ENOTSUP;
  }
  string marker_str = s->info.args.get("part-number-marker");

  // 仅非空游标才按十进制转换，格式错误立即返回。
  if (!marker_str.empty()) {
    string err;
    marker = strict_strtol(marker_str.c_str(), 10, &err);
    if (!err.empty()) {
      ldpp_dout(s, 20) << "bad marker: "  << marker << dendl;
      op_ret = -EINVAL;
      return op_ret;
    }
  }
  
  string str = s->info.args.get("max-parts");
  // 以当前最大分段数为默认值，并按网关列表上限约束结果。
  op_ret = parse_value_and_bound(str, max_parts, 0,
			g_conf().get_val<uint64_t>("rgw_max_listing_results"),
			max_parts);

  return op_ret;
}

// 为桶内未完成的上传解析筛选条件、编码方式和续查位置。
int RGWListBucketMultiparts_ObjStore::get_params(optional_yield y)
{
  // 前缀限定键范围，分隔符决定如何分组。
  delimiter = s->info.args.get("delimiter");
  prefix = s->info.args.get("prefix");
  string str = s->info.args.get("max-uploads");
  // 用默认页大小和网关上限解析客户端请求的上传数。
  op_ret = parse_value_and_bound(str, max_uploads, 0,
			g_conf().get_val<uint64_t>("rgw_max_listing_results"),
			default_max);
  // 页大小无效时不再构造游标。
  if (op_ret < 0) {
    return op_ret;
  }

  // 区分未请求编码和显式提供空编码。
  if (auto encoding_type = s->info.args.get_optional("encoding-type");
      encoding_type != boost::none) {
    // 仅接受忽略大小写的 url，其他值附带明确的错误消息。
    if (strcasecmp(encoding_type->c_str(), "url") != 0) {
      op_ret = -EINVAL;
      s->err.message="Invalid Encoding Method specified in Request";
      return op_ret;
    }
    // 后续响应按 URL 编码输出键名。
    encode_url = true;
  }

  string key_marker = s->info.args.get("key-marker");
  string upload_id_marker = s->info.args.get("upload-id-marker");
  // 仅有上传标识不能启动续查，还需要非空键名。
  if (!key_marker.empty()) {
    std::unique_ptr<rgw::sal::MultipartUpload> upload;
    // 通过当前桶把键名和上传标识组合成上传实例。
    upload = s->bucket->get_multipart_upload(key_marker,
					 upload_id_marker);
    // 分别保留存储层元数据位置和对外的两段游标。
    marker_meta = upload->get_meta();
    marker_key = upload->get_key();
    marker_upload_id = upload->get_upload_id();
  }

  return 0;
}

// 批量删除先确定目标桶，再接收待删除对象清单。
int RGWDeleteMultiObj_ObjStore::get_params(optional_yield y)
{

  // 未指定桶时不能把清单应用到任意桶。
  if (s->bucket_name.empty()) {
    op_ret = -EINVAL;
    return op_ret;
  }

  // everything is probably fine, set the bucket
  // 操作借用请求已持有的桶实例。
  bucket = s->bucket.get();

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // 读取清单只准备参数，逐项删除留给执行阶段。
  std::tie(op_ret, data) = read_all_input(s, max_size, false);
  return op_ret;
}

// 普通管理响应在完成阶段补发头部，流式响应只需刷新剩余内容。
void RGWRESTOp::send_response()
{
  // 用量查询在读取第一页之前就已启动响应，后续读取失败也不能再发状态行。
  if (!flusher.did_start()) {
    // 操作结束时才把最终结果映射到请求状态。
    set_req_state_err(s, get_ret());
    dump_errno(s);
    // 传入当前操作以便公共收尾计算跨域头。
    end_header(s, this);
  }
  // 两条路径都将尚未输出的片段交给前端。
  flusher.flush();
}

// 用请求用户持有的能力集合调用具体管理操作的授权规则。
int RGWRESTOp::verify_permission(optional_yield)
{
  // 例如查询用量要求 usage 读能力，基类未实现的规则默认拒绝。
  return check_caps(s->user->get_info().caps);
}

// 按预处理得到的方法创建操作，此时请求者认证尚在后面。
RGWOp* RGWHandler_REST::get_op(void)
{
  RGWOp *op;
  // 由已匹配资源的虚函数细分同一方法下的具体操作。
  switch (s->op) {
   case OP_GET:
     op = op_get();
     break;
   case OP_PUT:
     op = op_put();
     break;
   case OP_DELETE:
     op = op_delete();
     break;
   // HEAD 独立分派，是否复用读取操作由协议处理器决定。
   case OP_HEAD:
     op = op_head();
     break;
   case OP_POST:
     op = op_post();
     break;
   // 显式 COPY 方法单独分派，PUT 仍由各自的工厂解释。
   case OP_COPY:
     op = op_copy();
     break;
   case OP_OPTIONS:
     op = op_options();
     break;
   // 未知方法与工厂返回空指针都由请求主流程转为方法不允许。
   default:
     return NULL;
  }

  // 仅为已支持的操作绑定驱动、共享请求状态和当前处理器。
  if (op) {
    op->init(driver, s, this);
  }
  return op;
} /* get_op */

// 请求收尾先释放操作，再释放操作借用的处理器。
void RGWHandler_REST::put_op(RGWOp* op)
{
  delete op;
} /* put_op */

// 在协议允许协商时按查询参数、请求头、默认类型的次序选格式。
int RGWHandler_REST::allocate_formatter(req_state *s,
					RGWFormat default_type,
					bool configurable)
{
  // 先使已记录的类型失效，首次分配时不能误走同类型复用。
  s->format = RGWFormat::BAD_FORMAT; // set to invalid value to allocation happens anyway
  auto type = default_type;
  // 固定格式的协议忽略客户端的格式偏好。
  if (configurable) {
    string format_str = s->info.args.get("format");
    // 查询参数只识别下列小写名称。
    if (format_str.compare("xml") == 0) {
      type = RGWFormat::XML;
    } else if (format_str.compare("json") == 0) {
      type = RGWFormat::JSON;
    } else if (format_str.compare("html") == 0) {
      type = RGWFormat::HTML;
    } else {
      // 参数缺失或无法识别时再尝试 Accept 头。
      const char *accept = s->info.env->get("HTTP_ACCEPT");
      if (accept) {
        // trim at first ;
        std::string_view format = accept;
        // 只比较首个分号之前的文本，不在此解析多项权重。
        format = format.substr(0, format.find(';'));

        // 不匹配列出的媒体类型时保留协议默认值。
        if (format == "text/xml" || format == "application/xml") {
          type = RGWFormat::XML;
        } else if (format == "application/json") {
          type = RGWFormat::JSON;
        } else if (format == "text/html") {
          type = RGWFormat::HTML;
        }
      }
    }
  }
  // 将选定的类型和实际格式器同时落到请求状态。
  return RGWHandler_REST::reallocate_formatter(s, type);
}

// 复用同类型实例或释放旧实例后按协议构造新格式器。
int RGWHandler_REST::reallocate_formatter(req_state *s, const RGWFormat type)
{
  // 相同类型依赖已有实例，只清除之前积累的输出。
  if (s->format == type) {
    // do nothing, just reset
    ceph_assert(s->formatter);
    s->formatter->reset();
    return 0;
  }

  // 请求持有格式器，切换类型时先解除旧指针。
  delete s->formatter;
  s->formatter = nullptr;
  s->format = type;

  // 清单删除按批量结果的字段约定输出。
  const string& mm = s->info.args.get("multipart-manifest");
  const bool multipart_delete = (mm.compare("delete") == 0);
  // 只有 Swift 才把解包上传纳入这组特殊格式。
  const bool swift_bulkupload = s->prot_flags & RGW_REST_SWIFT &&
                                s->info.args.exists("extract-archive");
  switch (s->format) {
    case RGWFormat::PLAIN:
      {
        // 批量类纯文本响应需要保留字段名和值的对应关系。
        const bool use_kv_syntax = s->info.args.exists("bulk-delete") ||
                                   multipart_delete || swift_bulkupload;
        s->formatter = new RGWFormatter_Plain(use_kv_syntax);
        break;
      }
    case RGWFormat::XML:
      {
        // 同类 XML 响应使用小写下划线字段名。
        const bool lowercase_underscore = s->info.args.exists("bulk-delete") ||
                                          multipart_delete || swift_bulkupload;

        s->formatter = new XMLFormatter(false, lowercase_underscore);
        break;
      }
    case RGWFormat::JSON:
      // JSON 输出关闭美化排版。
      s->formatter = new JSONFormatter(false);
      break;
    case RGWFormat::HTML:
      // 网站协议标志决定 HTML 格式器的工作模式。
      s->formatter = new HTMLFormatter(s->prot_flags & RGW_REST_WEBSITE);
      break;
    default:
      // 无法构造对应格式器时返回参数错误，旧实例已释放。
      return -EINVAL;

  };
  //s->formatter->reset(); // All formatters should reset on create already

  return 0;
}
// This function enforces Amazon's spec for bucket names.
// (The requirements, not the recommendations.)
// 通用桶名检查允许无桶请求，具体协议还可施加其他限制。
int RGWHandler_REST::validate_bucket_name(const string& bucket)
{
  int len = bucket.size();
  if (len < 3) {
    // 空名称表示路径没有桶，只有一到两个字节的名称才在这里报错。
    if (len == 0) {
      // This request doesn't specify a bucket at all
      return 0;
    }
    // Name too short
    return -ERR_INVALID_BUCKET_NAME;
  }
  // 上限按字符串字节数计算。
  else if (len > MAX_BUCKET_NAME_LEN) {
    // Name too long
    return -ERR_INVALID_BUCKET_NAME;
  }

  const char *s = bucket.c_str();
  // 逐字节排除保留值和路径分隔符，不在此验证完整 DNS 语法。
  for (int i = 0; i < len; ++i, ++s) {
    if (*(unsigned char *)s == 0xff)
      return -ERR_INVALID_BUCKET_NAME;
    if (*(unsigned char *)s == '/')
      return -ERR_INVALID_BUCKET_NAME;
  }

  return 0;
}

// "The name for a key is a sequence of Unicode characters whose UTF-8 encoding
// is at most 1024 bytes long."
// However, we can still have control characters and other nasties in there.
// Just as long as they're utf-8 nasties.
// 对象键同时受编码字节数和 UTF-8 合法性约束。
int RGWHandler_REST::validate_object_name(const string& object)
{
  int len = object.size();
  // 多字节字符也按实际编码长度计入上限。
  if (len > MAX_OBJ_NAME_LEN) {
    // Name too long
    return -ERR_INVALID_OBJECT_NAME;
  }

  // 编码检查返回非零时拒绝该对象键。
  if (check_utf8(object.c_str(), len)) {
    // Object names must be valid UTF-8.
    return -ERR_INVALID_OBJECT_NAME;
  }
  return 0;
}

// 按大小写精确匹配 HTTP 方法，结果供处理器选择操作。
static http_op op_from_method(const char *method)
{
  // 方法缺失时不解引用空指针，交给后续分派拒绝。
  if (!method)
    return OP_UNKNOWN;
  if (strcmp(method, "GET") == 0)
    return OP_GET;
  if (strcmp(method, "PUT") == 0)
    return OP_PUT;
  if (strcmp(method, "DELETE") == 0)
    return OP_DELETE;
  if (strcmp(method, "HEAD") == 0)
    return OP_HEAD;
  if (strcmp(method, "POST") == 0)
    return OP_POST;
  if (strcmp(method, "COPY") == 0)
    return OP_COPY;
  if (strcmp(method, "OPTIONS") == 0)
    return OP_OPTIONS;

  // 未识别的方法不在预处理阶段生成回包。
  return OP_UNKNOWN;
}

// 请求者认证后、目标重定向前准备桶策略和 IAM 条件。
int RGWHandler_REST::init_permissions(RGWOp* op, optional_yield y)
{
  // 创建桶不能要求目标桶已存在，只构造 IAM 判断环境。
  if (op->get_type() == RGW_OP_CREATE_BUCKET) {
    rgw_build_iam_environment(s);
    return 0;
  }

  // 常规路径先构建桶策略，成功后再填充 IAM 环境。
  return do_init_permissions(op, y);
}

// 目标确定后按操作选择是否还需对象策略，实际授权由操作另行判断。
int RGWHandler_REST::read_permissions(RGWOp* op_obj, optional_yield y)
{
  bool only_bucket = false;

  // 这里决定策略读取范围，不依据方法直接授予访问权。
  switch (s->op) {
  case OP_HEAD:
  case OP_GET:
    // GET 和 HEAD 允许下层加载对象策略。
    only_bucket = false;
    break;
  case OP_PUT:
  case OP_POST:
  case OP_COPY:
    /* is it a 'multi-object delete' request? */
    // 批量删除的对象列在正文中，此处只沿用桶级上下文。
    if (s->info.args.exists("delete")) {
      only_bucket = true;
      break;
    }
    // 处理器标记为对象更新时还需读取对象策略。
    if (is_obj_update_op()) {
      only_bucket = false;
      break;
    }
    /* is it a 'create bucket' request? */
    // 创建桶已在初始化阶段准备环境，无需补读目标策略。
    if (op_obj->get_type() == RGW_OP_CREATE_BUCKET)
      return 0;
    
    // 其余写入沿用先前准备的桶信息。
    only_bucket = true;
    break;
  case OP_DELETE:
    // 删除标签保留对象策略读取，普通删除只需桶级上下文。
    if (!s->info.args.exists("tagging")){
      only_bucket = true;
    }
    break;
  case OP_OPTIONS:
    // 跨域预检沿用桶策略。
    only_bucket = true;
    break;
  default:
    // 未定义读取范围的方法按参数错误退出。
    return -EINVAL;
  }

  // 仅需桶时下层直接返回，否则按操作的预取要求构建对象策略。
  auto ret = do_read_permissions(op_obj, only_bucket, y);
  switch (s->op) {
  case OP_HEAD:
  case OP_GET:
    // 只在读取类请求得到不存在错误后补充删除标记信息。
    if (ret == -ENOENT /* note, access already accounted for */) [[unlikely]] {
      // 跟随逻辑头加载状态，忽略本次加载返回码以保留先前错误。
      (void) s->object->load_obj_state(s, s->yield, true /* follow_olh */);
      auto tf = s->object->is_delete_marker() ? "true" : "false";
      // 即使不是删除标记也按当前状态写出 false。
      dump_header(s, "x-amz-delete-marker", tf);
      /* for a specific version delete marker, return 405 MethodNotAllowed
       * as required by the S3 API */
      // 显式指定版本且该版本是删除标记时才改报方法不允许。
      if (s->object->is_delete_marker() &&
          !s->object_key.instance.empty()) {
        // 同时回显命中的版本号，其他不存在情况保留原错误。
        dump_header(s, "x-amz-version-id", s->object_key.instance);
        ret = -ERR_METHOD_NOT_ALLOWED;
      }
    }
  default:
    break;
  }

  return ret;
}

// 在当前管理器登记路径并接管子管理器，补齐尚未注册的中间路径。
void RGWRESTMgr::register_resource(string resource, RGWRESTMgr *mgr)
{
  // 注册键统一从斜杠开始，查找时直接与 URI 前缀比较。
  string r = "/";
  r.append(resource);

  /* do we have a resource manager registered for this entry point? */
  map<string, RGWRESTMgr *>::iterator iter = resource_mgrs.find(r);
  // 同路径重新注册时先释放旧管理器及其子资源。
  if (iter != resource_mgrs.end()) {
    delete iter->second;
  }
  resource_mgrs[r] = mgr;
  // 长度索引存路径名，查找时再从主表取当前实例。
  resources_by_size.insert(pair<size_t, string>(r.size(), r));

  /* now build default resource managers for the path (instead of nested entry points)
   * e.g., if the entry point is /auth/v1.0/ then we'd want to create a default
   * manager for /auth/
   */

  // 跳过起始斜杠，从第一个路径段末尾开始补齐。
  size_t pos = r.find('/', 1);

  // 逐层截取中间前缀，末尾斜杠不再产生新层。
  while (pos != r.size() - 1 && pos != string::npos) {
    string s = r.substr(0, pos);

    iter = resource_mgrs.find(s);
    // 保留显式注册的管理器，只为缺失的前缀建占位节点。
    if (iter == resource_mgrs.end()) { /* only register it if one does not exist */
      resource_mgrs[s] = new RGWRESTMgr; /* a default do-nothing manager */
      // 占位路径也参与最长匹配，避免误落到默认协议。
      resources_by_size.insert(pair<size_t, string>(s.size(), s));
    }

    // 越过当前分隔符继续找更深一层。
    pos = r.find('/', pos + 1);
  }
}

// 替换未命中显式资源时使用的默认管理器。
void RGWRESTMgr::register_default_mgr(RGWRESTMgr *mgr)
{
  // 默认管理器由当前节点单独持有，替换时释放旧实例。
  delete default_mgr;
  default_mgr = mgr;
}

// 按最长完整路径前缀逐层下钻，并把剩余 URI 回传给请求。
RGWRESTMgr* RGWRESTMgr::get_resource_mgr(req_state* const s,
                                         const std::string& uri,
                                         std::string* const out_uri)
{
  // 若本层不再匹配子资源，剩余路径就是当前输入。
  *out_uri = uri;

  multimap<size_t, string>::reverse_iterator iter;

  // 从最长注册键开始比较，同长度的不同资源也逐一尝试。
  for (iter = resources_by_size.rbegin(); iter != resources_by_size.rend(); ++iter) {
    string& resource = iter->second;
    // 前缀后必须结束或紧接斜杠，因而 /admin 不会截走 /adminx。
    if (uri.compare(0, iter->first, resource) == 0 &&
	(uri.size() == iter->first ||
	 uri[iter->first] == '/')) {
      // 只剥掉已匹配部分，留给子管理器的非空后缀仍以斜杠开头。
      std::string suffix = uri.substr(iter->first);
      // 命中后直接返回子树结果，子树失败不会回到本层改试默认协议。
      return resource_mgrs[resource]->get_resource_mgr(s, suffix, out_uri);
    }
  }

  // 显式路径全部落空后才给默认协议处理完整剩余路径的机会。
  if (default_mgr) {
    return default_mgr->get_resource_mgr_as_default(s, uri, out_uri);
  }

  // 没有默认节点时返回自身，能否创建处理器取决于该节点的实现。
  return this;
}

void RGWREST::register_x_headers(const string& s_headers)
{
  std::vector<std::string> hdrs = get_str_vec(s_headers);
  for (auto& hdr : hdrs) {
    boost::algorithm::to_upper(hdr); // XXX
    (void) x_headers.insert(hdr);
  }
}

// 销毁路由树时按主表释放子节点，长度索引没有独立所有权。
RGWRESTMgr::~RGWRESTMgr()
{
  map<string, RGWRESTMgr *>::iterator iter;
  // 每个子管理器析构时继续回收其下级资源。
  for (iter = resource_mgrs.begin(); iter != resource_mgrs.end(); ++iter) {
    delete iter->second;
  }
  // 默认节点不在主表中，需单独释放。
  delete default_mgr;
}

// 默认 S3 管理器排除控制接口后在此把主机中的桶并入请求路径。
int rgw_rest_transform_s3_vhost_style(req_state* s)
{
  // We need to know if this RGW instance is running the s3website API with a
  // higher priority than regular S3 API, or possibly in place of the regular
  // S3 API.
  // Map the listing of rgw_enable_apis in REVERSE order, so that items near
  // the front of the list have a higher number assigned (and -1 for items not in the list).
  // 启用列表顺序同时决定普通 S3 与网站模式的优先级。
  const auto apis = ceph::split(g_conf()->rgw_enable_apis);
  // 未出现的接口保留负值，低于任何已启用接口。
  int api_priority_s3 = -1;
  int api_priority_s3website = -1;
  auto api_s3website_priority_rawpos = std::find(apis.begin(), apis.end(), "s3website");
  auto api_s3_priority_rawpos = std::find(apis.begin(), apis.end(), "s3");
  // 从首次出现位置到末尾的距离越大，配置顺序越靠前。
  if (api_s3_priority_rawpos != apis.end()) {
    api_priority_s3 = std::distance(api_s3_priority_rawpos, apis.end());
  }
  // 网站接口独立计算优先级，以便只有网站接口时也能选中。
  if (api_s3website_priority_rawpos != apis.end()) {
    api_priority_s3website = std::distance(api_s3website_priority_rawpos, apis.end());
  }
  ldpp_dout(s, 10) << "rgw api priority: s3=" << api_priority_s3 << " s3website=" << api_priority_s3website << dendl;
  // 网站未启用时不使用其域名做网站匹配。
  bool s3website_enabled = api_priority_s3website >= 0;

  req_info& info = s->info;
  // 有主机名时才尝试提取桶，缺失时仍可按配置选择网站模式。
  if (info.host.size()) {
    ssize_t pos;
    // 方括号包裹的地址按右括号截取，保留 IPv6 内部冒号。
    if (info.host.find('[') == 0) {
      pos = info.host.find(']');
      if (pos >=1) {
        info.host = info.host.substr(1, pos-1);
      }
    } else {
      // 普通主机名从首个冒号处去掉端口。
      pos = info.host.find(':');
      if (pos >= 0) {
        info.host = info.host.substr(0, pos);
      }
    }
    ldpp_dout(s, 10) << "host=" << info.host << dendl;
    string domain;
    string subdomain;
    bool in_hosted_domain_s3website = false;
    // 先从普通端点集合提取域名和作为候选桶的子域。
    bool in_hosted_domain = rgw_find_host_in_domains(info.host, &domain, &subdomain, hostnames_set);

    string s3website_domain;
    string s3website_subdomain;

    // 网站接口启用后独立检查网站端点。
    if (s3website_enabled) {
      in_hosted_domain_s3website = rgw_find_host_in_domains(info.host, &s3website_domain, &s3website_subdomain, hostnames_s3website_set);
      // 网站域名直接命中时采用它的拆分结果，即使普通域也已命中。
      if (in_hosted_domain_s3website) {
	in_hosted_domain = true; // TODO: should hostnames be a strict superset of hostnames_s3website?
        domain = s3website_domain;
        subdomain = s3website_subdomain;
      }
    }

    ldpp_dout(s, 20)
      << "subdomain=" << subdomain 
      << " domain=" << domain 
      << " in_hosted_domain=" << in_hosted_domain 
      << " in_hosted_domain_s3website=" << in_hosted_domain_s3website 
      << dendl;

    // 两类域均未直接命中且允许解析时才查询别名。
    if (g_conf()->rgw_resolve_cname
	&& !in_hosted_domain
	&& !in_hosted_domain_s3website) {
      string cname;
      bool found;
      // 查询原主机的规范名，后续以返回的命中标志决定是否重试匹配。
      int r = rgw_resolver->resolve_cname(info.host, cname, &found);
      // 解析错误在此仅告警，不直接结束请求。
      if (r < 0) {
	ldpp_dout(s, 0)
	  << "WARNING: rgw_resolver->resolve_cname() returned r=" << r
	  << dendl;
      }

      // 找到别名后重新走域名拆分，原始主机仍可用于后面的回退。
      if (found) {
	ldpp_dout(s, 5) << "resolved host cname " << info.host << " -> "
			 << cname << dendl;
	in_hosted_domain =
	  rgw_find_host_in_domains(cname, &domain, &subdomain, hostnames_set);

        // 网站模式也允许通过别名识别端点。
        if (s3website_enabled
	    && !in_hosted_domain_s3website) {
	  in_hosted_domain_s3website =
	    rgw_find_host_in_domains(cname, &s3website_domain,
				     &s3website_subdomain,
				     hostnames_s3website_set);
	  // 网站别名命中后同步替换普通匹配使用的域和子域。
	  if (in_hosted_domain_s3website) {
	    in_hosted_domain = true; // TODO: should hostnames be a
				     // strict superset of hostnames_s3website?
	    domain = s3website_domain;
	    subdomain = s3website_subdomain;
	  }
        }

        ldpp_dout(s, 20)
          << "subdomain=" << subdomain 
          << " domain=" << domain 
          << " in_hosted_domain=" << in_hosted_domain 
          << " in_hosted_domain_s3website=" << in_hosted_domain_s3website 
          << dendl;
      }
    }

    // Handle A/CNAME records that point to the RGW storage, but do match the
    // CNAME test above, per issue http://tracker.ceph.com/issues/15975
    // If BOTH domain & subdomain variables are empty, then none of the above
    // cases matched anything, and we should fall back to using the Host header
    // directly as the bucket name.
    // As additional checks:
    // - if the Host header is an IP, we're using path-style access without DNS
    // - Also check that the Host header is a valid bucket name before using it.
    // - Don't enable virtual hosting if no hostnames are configured
    // 没有子域且主机不等于已匹配端点时，才考虑把整个主机当作桶。
    if (subdomain.empty()
        && (domain.empty() || domain != info.host)
        && !looks_like_ip_address(info.host.c_str())
        && RGWHandler_REST::validate_bucket_name(info.host) == 0
        && !(hostnames_set.empty() && hostnames_s3website_set.empty())) {
      // 此回退还要求已有域名配置、主机不像 IP 且通过通用桶名检查。
      subdomain.append(info.host);
      in_hosted_domain = 1;
    }

    // 网站接口优先级更高时，即使没命中网站域也选择网站模式。
    if (s3website_enabled && api_priority_s3website > api_priority_s3) {
      in_hosted_domain_s3website = 1;
    }

    // 把选择结果留给 S3 管理器决定是否转入网站子树。
    if (in_hosted_domain_s3website) {
      s->prot_flags |= RGW_REST_WEBSITE;
    }


    // 只有拿到非空桶名才改写路径，裸端点继续使用原路径。
    if (in_hosted_domain && !subdomain.empty()) {
      string encoded_bucket = "/";
      encoded_bucket.append(subdomain);
      // 原路径缺少起始斜杠时补齐桶与对象间的分隔符。
      if (s->info.request_uri[0] != '/')
        encoded_bucket.append("/");
      encoded_bucket.append(s->info.request_uri);
      // 只替换路由使用的路径，保留预处理保存的签名路径。
      s->info.request_uri = encoded_bucket;
    }

    // 有实际域名匹配时将其记录到请求。
    if (!domain.empty()) {
      s->info.domain = domain;
    }

    ldpp_dout(s, 20)
      << "final domain/bucket"
      << " subdomain=" << subdomain
      << " domain=" << domain
      << " in_hosted_domain=" << in_hosted_domain
      << " in_hosted_domain_s3website=" << in_hosted_domain_s3website
      << " s->info.domain=" << s->info.domain
      << " s->info.request_uri=" << s->info.request_uri
      << dendl;
  // 缺少主机也可由接口顺序选中网站模式。
  } else if (s3website_enabled && api_priority_s3website > api_priority_s3) {
    // If the Host header is missing, but the s3website API is enabled and has
    // a higher priority than the regular S3 API, then we should still treat
    // the request as a website request.
    s->prot_flags |= RGW_REST_WEBSITE;
  }

  // 无匹配域时采用本地 DNS 配置。
  if (s->info.domain.empty()) {
    s->info.domain = s->cct->_conf->rgw_dns_name;
  }

  // 从改写后的编码路径重新解码，避免对已解码结果二次解码。
  s->decoded_uri = url_decode(s->info.request_uri);
  /* Validate for being free of the '\0' buried in the middle of the string. */
  // 拒绝解码后含零字节的路径，防止比较双方看到不同长度。
  if (std::strlen(s->decoded_uri.c_str()) != s->decoded_uri.length()) {
    return -ERR_ZERO_IN_URL;
  }

  return 0;
}

// 在选择协议前准备共享请求状态，失败时由请求主流程统一回包。
int RGWREST::preprocess(req_state *s, rgw::io::BasicClient* cio)
{
  req_info& info = s->info;

  /* save the request uri used to hash on the client side. request_uri may suffer
     modifications as part of the bucket encoding in the subdomain calling format.
     request_uri_aws4 will be used under aws4 auth */
  // 在虚拟主机改写之前保存客户端签名使用的路径。
  s->info.request_uri_aws4 = s->info.request_uri;

  // 先绑定前端连接，使后续预处理错误也能沿当前连接返回。
  s->cio = cio;

  // 首轮资源匹配使用解码路径，原始路径继续独立保留。
  s->decoded_uri = url_decode(s->info.request_uri);
  /* Validate for being free of the '\0' buried in the middle of the string. */
  // 编码的零字节会截断 C 字符串，必须在路由前拒绝。
  if (std::strlen(s->decoded_uri.c_str()) != s->decoded_uri.length()) {
    return -ERR_ZERO_IN_URL;
  }

  /* FastCGI specification, section 6.3
   * http://www.fastcgi.com/devkit/doc/fcgi-spec.html#S6.3
   * ===
   * The Authorizer application receives HTTP request information from the Web
   * server on the FCGI_PARAMS stream, in the same format as a Responder. The
   * Web server does not send CONTENT_LENGTH, PATH_INFO, PATH_TRANSLATED, and
   * SCRIPT_NAME headers.
   * ===
   * Ergo if we are in Authorizer role, we MUST look at HTTP_CONTENT_LENGTH
   * instead of CONTENT_LENGTH for the Content-Length.
   *
   * There is one slight wrinkle in this, and that's older versions of
   * nginx/lighttpd/apache setting BOTH headers. As a result, we have to check
   * both headers and can't always simply pick A or B.
   */
  // 同时查看标准环境键和带 HTTP 前缀的兼容键。
  const char* content_length = info.env->get("CONTENT_LENGTH");
  const char* http_content_length = info.env->get("HTTP_CONTENT_LENGTH");
  // 两个指针恰有一个非空时直接采用存在的字段。
  if (!http_content_length != !content_length) {
    /* Easy case: one or the other is missing */
    s->length = (content_length ? content_length : http_content_length);
  // 同时出现两个字段时只有启用兼容选项才比较数值。
  } else if (s->cct->_conf->rgw_content_length_compat &&
	     content_length && http_content_length) {
    /* Hard case: Both are set, we have to disambiguate */
    int64_t content_length_i, http_content_length_i;

    // 先分别解析候选长度，最终选中的文本还会再次严格校验。
    content_length_i = parse_content_length(content_length);
    http_content_length_i = parse_content_length(http_content_length);

    // Now check them:
    // 兼容键无效就保留标准键，即使两者都无效也交给后续校验。
    if (http_content_length_i < 0) {
      // HTTP_CONTENT_LENGTH is invalid, ignore it
    // 只有兼容键有效时采用它。
    } else if (content_length_i < 0) {
      // CONTENT_LENGTH is invalid, and HTTP_CONTENT_LENGTH is valid
      // Swap entries
      content_length = http_content_length;
    } else {
      // both CONTENT_LENGTH and HTTP_CONTENT_LENGTH are valid
      // Let's pick the larger size
      // 两个值都合法时选择较大的字节数。
      if (content_length_i < http_content_length_i) {
	// prefer the larger value
	content_length = http_content_length;
      }
    }
    // 保留选中的环境字符串，供需要区分缺长和零长度的操作使用。
    s->length = content_length;
    // End of: else if (s->cct->_conf->rgw_content_length_compat &&
    //   content_length &&
    // http_content_length)
  } else {
    /* no content length was defined */
    // 两者均缺失或同时存在但未开兼容模式时都按无长度字段处理。
    s->length = NULL;
  }

  // 仅对已选中的字段设置数值长度。
  if (s->length) {
    // 空文本表示零字节，长度指针仍非空。
    if (*s->length == '\0') {
      s->content_length = 0;
    } else {
      string err;
      // 非空长度必须通过严格十进制转换。
      s->content_length = strict_strtoll(s->length, 10, &err);
      if (!err.empty()) {
	ldpp_dout(s, 10) << "bad content length, aborting" << dendl;
	// 转换失败在协议处理器创建前结束。
	return -EINVAL;
      }
    }
  }

  // 可解析的负数也不是合法的正文长度。
  if (s->content_length < 0) {
    ldpp_dout(s, 10) << "negative content length, aborting" << dendl;
    return -EINVAL;
  }

  map<string, string>::iterator giter;
  // 遍历启动时登记的内置和扩展头映射。
  for (giter = generic_attrs_map.begin(); giter != generic_attrs_map.end();
       ++giter) {
    // 按环境键查询前端提供的值。
    const char *env = info.env->get(giter->first.c_str());
    // 只复制实际存在的字段，以存储属性名索引。
    if (env) {
      s->generic_attrs[giter->second] = env;
    }
  }

  // 开启继续响应后才记录客户端是否等待临时状态。
  if (g_conf()->rgw_print_continue) {
    const char *expect = info.env->get("HTTP_EXPECT");
    // 这里只设置待发送标记，实际发送时机由操作决定。
    s->expect_cont = (expect && !strcasecmp(expect, "100-continue"));
  }
  // 将方法转为分派枚举，未知值留到选择操作时处理。
  s->op = op_from_method(info.method);

  return 0;
}

// 为一次请求选择资源、创建协议处理器并初始化元数据，错误通过输出参数返回。
RGWHandler_REST* RGWREST::get_handler(
  rgw::sal::Driver*  const driver,
  req_state* const s,
  const rgw::auth::StrategyRegistry& auth_registry,
  const std::string& frontend_prefix,
  RGWRestfulIO* const rio,
  RGWRESTMgr** const pmgr,
  int* const init_error
) {
  // 先准备 URI、方法和连接，预处理失败时不进入路由树。
  *init_error = preprocess(s, rio);
  if (*init_error < 0) {
    return nullptr;
  }

  // 将前端前缀与解码路径一起匹配，未消费的部分回写相对路径。
  RGWRESTMgr *m = mgr.get_manager(s, frontend_prefix, s->decoded_uri,
                                  &s->relative_uri);
  // 管理器选择失败在此统一映射为方法不允许。
  if (! m) {
    *init_error = -ERR_METHOD_NOT_ALLOWED;
    return nullptr;
  }

  // 调用方可取回选中的管理器以查询请求日志策略。
  if (pmgr) {
    *pmgr = m;
  }

  // 让具体资源用共享认证策略注册表构造处理器，实际认证稍后进行。
  RGWHandler_REST* handler = m->get_handler(driver, s, auth_registry, frontend_prefix);
  // 只命中占位节点等无法创建处理器的情形同样拒绝。
  if (! handler) {
    *init_error = -ERR_METHOD_NOT_ALLOWED;
    return NULL;
  }

  ldpp_dout(s, 20) << __func__ << " handler=" << typeid(*handler).name() << dendl;
  
  // 让协议处理器绑定驱动和连接，并完成协议专属的请求解析。
  *init_error = handler->init(driver, s, rio);
  // 初始化失败保留具体错误码，由选中管理器回收未交付的实例。
  if (*init_error < 0) {
    m->put_handler(handler);
    return nullptr;
  }

  // 协议标志确定后才提取元数据，同时记录是否发现异常字段。
  s->info.init_meta_info(s, &s->has_bad_meta, s->prot_flags);

  // 成功后由请求主流程取得操作并在收尾时归还处理器。
  return handler;
} /* get stream handler */
