// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/algorithm/string/predicate.hpp>
#include <boost/format.hpp>
#include <boost/optional.hpp>
#include <boost/utility/in_place_factory.hpp>

#include "include/ceph_assert.h"
#include "ceph_ver.h"

#include "common/Formatter.h"
#include "common/utf8.h"
#include "common/ceph_json.h"

#include "rgw_rest_swift.h"
#include "rgw_acl_swift.h"
#include "rgw_cors_swift.h"
#include "rgw_formats.h"
#include "rgw_client_io.h"
#include "rgw_compression.h"

#include "rgw_auth.h"
#include "rgw_auth_registry.h"
#include "rgw_swift_auth.h"

#include "rgw_request.h"
#include "rgw_process.h"

#include "rgw_zone.h"
#include "rgw_sal.h"

#include "services/svc_zone.h"

#include <array>
#include <string_view>
#include <sstream>
#include <memory>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 将表单规定的五个字段按固定顺序交给所选摘要算法，编码方式由第二个模板参数决定。
template <class HASHFLAVOR, rgw::auth::swift::SignatureFlavor SIGNATUREFLAVOR>
class FormPostSignatureT: public rgw::auth::swift::FormatSignature<HASHFLAVOR,SIGNATUREFLAVOR>
{
  // 按原始字节传入显式长度，字段中的零字节不会截断输入。
  using UCHARPTR = const unsigned char*;
  // 借用签名基类保存本次计算的二进制摘要。
  using base_t = rgw::auth::swift::SignatureHelperT<HASHFLAVOR>;
  // 复用 Swift 对裸十六进制和带算法名编码的输出规则。
  using format_signature_t = rgw::auth::swift::FormatSignature<HASHFLAVOR,SIGNATUREFLAVOR>;
public:
  // 返回值指向当前计算器持有的结果，调用方在销毁它之前完成比较。
  const char* calc(const std::string& key,
      const std::string_view& path_info,
      const std::string_view& redirect,
      const std::string_view& max_file_size,
      const std::string_view& max_file_count,
      const std::string_view& expires) {
    // 每次尝试都用当前桶所有者的一把临时密钥重新初始化。
    HASHFLAVOR hmac((UCHARPTR) key.data(), key.size());

    // 首行取请求路径，不能换成随后拼出的单个文件名。
    hmac.Update((UCHARPTR) path_info.data(), path_info.size());
    hmac.Update((UCHARPTR) "\n", 1);

    // 重定向地址即使为空也要保留这一行的换行符。
    hmac.Update((UCHARPTR) redirect.data(), redirect.size());
    hmac.Update((UCHARPTR) "\n", 1);

    // 文件大小按表单文本签入，转成整数再输出可能丢掉前导零。
    hmac.Update((UCHARPTR) max_file_size.data(), max_file_size.size());
    hmac.Update((UCHARPTR) "\n", 1);

    // 文件数也参与签名，此处没有统计实际上传的文件数。
    hmac.Update((UCHARPTR) max_file_count.data(), max_file_count.size());
    hmac.Update((UCHARPTR) "\n", 1);

    // 到期时间是最后一项，末尾不再追加换行。
    hmac.Update((UCHARPTR) expires.data(), expires.size());

    // 先写完原始摘要，编码器才能生成供比较的文本。
    hmac.Final(base_t::dest);

    return format_signature_t::result();
  }
};
// 用同一接口容纳运行时选出的算法，基类本身充当始终拒绝的实现。
class RGWFormPost::SignatureHelper {
public:
  // 工厂通过基类指针交出所有权，销毁时需要释放具体计算器。
  virtual ~SignatureHelper() {};
  // 无法识别格式时不生成可供接受的摘要。
  virtual const char* calc(const std::string& key,
    const std::string_view& path_info,
    const std::string_view& redirect,
    const std::string_view& max_file_size,
    const std::string_view& max_file_count,
    const std::string_view& expires) {
    return nullptr;
  };
  // 空指针让调用方区分未生成结果与有效签名文本。
  virtual const char* get_signature() const {
    return nullptr;
  };
  // 即使输入也为空，缺省实现仍然拒绝匹配。
  virtual bool is_equal_to(const std::string& rhs) {
    return false;
  };
  // 签名的外形只用于选择实现，真实性由后续比较确定。
  static std::unique_ptr<SignatureHelper> get_sig_helper(std::string_view x);
};
// 将具体算法和编码组合接入表单的运行时接口。
template<typename HASHFLAVOR, rgw::auth::swift::SignatureFlavor SIGNATUREFLAVOR>
class RGWFormPost::SignatureHelper_x : public RGWFormPost::SignatureHelper
{
  friend RGWFormPost;
private:
  // 每个实例独立保留一次计算所需的摘要与格式化结果。
  FormPostSignatureT<HASHFLAVOR,SIGNATUREFLAVOR> d;
public:
  ~SignatureHelper_x() { };
  SignatureHelper_x() {};
  // 原样转交五项签名输入，保持空字段和原始文本。
  virtual const char* calc(const std::string& key,
    const std::string_view& path_info,
    const std::string_view& redirect,
    const std::string_view& max_file_size,
    const std::string_view& max_file_count,
    const std::string_view& expires) {
    return d.calc(key,path_info,redirect,
      max_file_size,max_file_count,expires) ;
  };
  // 只借出内部结果，下一次计算可能改写它。
  virtual const char* get_signature() const {
    return d.get_signature();
  };
  // 由对应的编码实现比较客户端提交的完整签名。
  virtual bool is_equal_to(const std::string& rhs) {
    return d.is_equal_to(rhs);
  };
};

// 兼容按长度辨认的旧格式和显式声明算法的新格式。
std::unique_ptr<RGWFormPost::SignatureHelper> RGWFormPost::SignatureHelper::get_sig_helper(std::string_view x) {
  size_t pos = x.find(':');
  // 无冒号或冒号位于首字节时都走长度分支。
  if (pos == x.npos || pos <= 0) {
    // 每个摘要字节对应两个十六进制字符，长度只筛选候选算法。
    switch(x.length()) {
    case CEPH_CRYPTO_HMACSHA1_DIGESTSIZE*2:
      return std::make_unique<SignatureHelper_x<ceph::crypto::HMACSHA1,rgw::auth::swift::SignatureFlavor::BARE_HEX>>();
    case CEPH_CRYPTO_HMACSHA256_DIGESTSIZE*2:
      return std::make_unique<SignatureHelper_x<ceph::crypto::HMACSHA256,rgw::auth::swift::SignatureFlavor::BARE_HEX>>();
    case CEPH_CRYPTO_HMACSHA512_DIGESTSIZE*2:
      return std::make_unique<SignatureHelper_x<ceph::crypto::HMACSHA512,rgw::auth::swift::SignatureFlavor::BARE_HEX>>();
    }
    // 未知长度仍返回可调用的对象，使逐把试签统一得到失败。
    return std::make_unique<BadSignatureHelper>();
  }
  // 只截取首个冒号前的算法名，比较时仍使用完整输入。
  std::string_view type { x.substr(0,pos) };
  // 仅识别下列小写算法名，计算结果保留算法前缀并使用 URL 安全的 Base64 编码。
  if (type == "sha1") {
    return std::make_unique<SignatureHelper_x<ceph::crypto::HMACSHA1,rgw::auth::swift::SignatureFlavor::NAMED_BASE64>>();
  } else if (type == "sha256") {
    return std::make_unique<SignatureHelper_x<ceph::crypto::HMACSHA256,rgw::auth::swift::SignatureFlavor::NAMED_BASE64>>();
  } else if (type == "sha512") {
    return std::make_unique<SignatureHelper_x<ceph::crypto::HMACSHA512,rgw::auth::swift::SignatureFlavor::NAMED_BASE64>>();
  }
  // 未知名称不会再退回按总长度猜测算法。
  return std::make_unique<BadSignatureHelper>();
};

// 解析账户列举范围，通用执行循环按该范围分批取容器。
int RGWListBuckets_ObjStore_SWIFT::get_params(optional_yield y)
{
  // 前缀仅过滤输出，两个游标直接约束后端列举。
  prefix = s->info.args.get("prefix");
  marker = s->info.args.get("marker");
  end_marker = s->info.args.get("end_marker");
  // 只看参数是否存在，写成 reverse=false 也会触发逆序。
  wants_reversed = s->info.args.exists("reverse");

  // 交换上下界让后端仍按正序扫描，输出时再反转。
  if (wants_reversed) {
    std::swap(marker, end_marker);
  }

  std::string limit_str = s->info.args.get("limit");
  // 非空限制值才覆盖默认值。
  if (!limit_str.empty()) {
    std::string err;
    // 严格按十进制读取条数，语法错误和范围错误分别回报。
    long l = strict_strtol(limit_str.c_str(), 10, &err);
    if (!err.empty()) {
      return -EINVAL;
    }

    // 允许零条，超出账户列举上限或为负才拒绝。
    if (l > (long)limit_max || l < 0) {
      return -ERR_PRECONDITION_FAILED;
    }

    limit = (uint64_t)l;
  }

  // 全局允许统计时才解析请求级开关。
  if (s->cct->_conf->rgw_swift_need_stats) {
    bool stats, exists;
    int r = s->info.args.get_bool("stats", &stats, &exists);

    // 无法识别布尔值时终止列举。
    if (r < 0) {
      return r;
    }

    // 省略参数则保留默认开启状态。
    if (exists) {
      need_stats = stats;
    }
  } else {
    // 全局关闭后客户端无法单独开启统计。
    need_stats = false;
  }

  return 0;
}

// 为账户 GET 和 HEAD 生成共用的统计、配额与访问控制头。
static void dump_account_metadata(req_state * const s,
                                  const RGWUsageStats& global_stats,
                                  const std::map<std::string, RGWUsageStats> &policies_stats,
                                  /* const */map<string, bufferlist>& attrs,
                                  const RGWQuotaInfo& quota,
                                  int32_t max_buckets,
                                  const RGWAccessControlPolicy& policy)
{
  /* Adding X-Timestamp to keep align with Swift API */
  // 账户时间戳取当前时钟，与容器创建时间的含义不同。
  dump_header(s, "X-Timestamp", ceph_clock_now());

  // 同时报告逻辑字节数与按存储粒度取整的字节数。
  dump_header(s, "X-Account-Container-Count", global_stats.buckets_count);
  dump_header(s, "X-Account-Object-Count", global_stats.objects_count);
  dump_header(s, "X-Account-Bytes-Used", global_stats.bytes_used);
  dump_header(s, "X-Account-Bytes-Used-Actual", global_stats.bytes_used_rounded);

  // 每个放置策略单列一组用量，策略名转换成响应头中的字段。
  for (const auto& kv : policies_stats) {
    const auto& policy_name = camelcase_dash_http_attr(kv.first);
    const auto& policy_stats = kv.second;

    dump_header_infixed(s, "X-Account-Storage-Policy-", policy_name,
                        "-Container-Count", policy_stats.buckets_count);
    dump_header_infixed(s, "X-Account-Storage-Policy-", policy_name,
                        "-Object-Count", policy_stats.objects_count);
    dump_header_infixed(s, "X-Account-Storage-Policy-", policy_name,
                        "-Bytes-Used", policy_stats.bytes_used);
    dump_header_infixed(s, "X-Account-Storage-Policy-", policy_name,
                        "-Bytes-Used-Actual", policy_stats.bytes_used_rounded);
  }

  /* Dump TempURL-related stuff */
  // 仅请求权限掩码恰为完全控制时才允许输出临时密钥。
  if (s->perm_mask == RGW_PERM_FULL_CONTROL) {
    auto iter = s->user->get_info().temp_url_keys.find(0);
    // 第零槽对应不带编号的主密钥，缺失或为空时省略。
    if (iter != std::end(s->user->get_info().temp_url_keys) && ! iter->second.empty()) {
      dump_header(s, "X-Account-Meta-Temp-Url-Key", iter->second);
    }

    // 第一槽对应协议中的第二把密钥，独立于主密钥检查。
    iter = s->user->get_info().temp_url_keys.find(1);
    if (iter != std::end(s->user->get_info().temp_url_keys) && ! iter->second.empty()) {
      dump_header(s, "X-Account-Meta-Temp-Url-Key-2", iter->second);
    }
  }

  /* Dump quota headers. */
  // 配额开启后分别检查字节和对象数上限，负值不发出。
  if (quota.enabled) {
    if (quota.max_size >= 0) {
      dump_header(s, "X-Account-Meta-Quota-Bytes", quota.max_size);
    }

    /* Limit on the number of objects in a given account is a RadosGW's
     * extension. Swift's account quota WSGI filter doesn't support it. */
    // 对象数上限可以独立于字节上限生效。
    if (quota.max_objects >= 0) {
      dump_header(s, "X-Account-Meta-Quota-Count", quota.max_objects);
    }
  }

  /* Limit on the number of containers in a given account is a RadosGW's
   * extension. Swift's account quota WSGI filter doesn't support it. */
  // 容器数量限制单独判断，不受上述配额开关控制。
  if (max_buckets >= 0) {
    dump_header(s, "X-Account-Meta-Quota-Containers", max_buckets);
  }

  /* Dump user-defined metadata items and generic attrs. */
  const size_t PREFIX_LEN = sizeof(RGW_ATTR_META_PREFIX) - 1;
  map<string, bufferlist>::iterator iter;
  // 从内部属性前缀的下界开始，只输出有协议映射的属性。
  for (iter = attrs.lower_bound(RGW_ATTR_PREFIX); iter != attrs.end(); ++iter) {
    const char *name = iter->first.c_str();
    map<string, string>::const_iterator geniter = rgw_to_http_attrs.find(name);

    // 已知通用头优先，其余用户属性去掉内部前缀再加账户头前缀。
    if (geniter != rgw_to_http_attrs.end()) {
      dump_header(s, geniter->second, iter->second);
    } else if (strncmp(name, RGW_ATTR_META_PREFIX, PREFIX_LEN) == 0) {
      dump_header_prefixed(s, "X-Account-Meta-",
                           camelcase_dash_http_attr(name + PREFIX_LEN, false),
                           iter->second);
    }
  }

  /* Dump account ACLs, if any */
  // 将内部策略转换为 Swift 账户 ACL，有可表示的内容才发头。
  auto account_acls = rgw::swift::format_account_acl(policy);
  if (account_acls) {
    dump_header(s, "X-Account-Access-Control", std::move(*account_acls));
  }
}

// 首批到达或无批次退出时确定响应状态和输出模式。
void RGWListBuckets_ObjStore_SWIFT::send_response_begin(bool has_buckets)
{
  // 原操作错误优先，不能被空列表状态覆盖。
  if (op_ret) {
    set_req_state_err(s, op_ret);
  // 纯文本空列表使用无内容状态，结构化格式仍可输出空数组。
  } else if (!has_buckets && s->format == RGWFormat::PLAIN) {
    op_ret = STATUS_NO_CONTENT;
    set_req_state_err(s, op_ret);
  }

  // 无需预报长度时立即发头，此时只看得到已累计的批次统计。
  if (! s->cct->_conf->rgw_swift_enforce_content_length) {
    /* Adding account stats in the header to keep align with Swift API */
    dump_account_metadata(s,
            global_stats,
            policies_stats,
            s->user->get_attrs(),
            s->user->get_info().quota.user_quota,
            s->user->get_max_buckets(),
            s->user_acl);
    dump_errno(s);
    dump_header(s, "Accept-Ranges", "bytes");
    // 长度尚未知，后续条目可分批发送。
    end_header(s, this, NULL, NO_CONTENT_LENGTH, true);
  }

  // 仅正常列表打开数组，供结束回调配对关闭。
  if (! op_ret) {
    dump_start(s);
    s->formatter->open_array_section_with_attrs("account",
            FormatterAttrs("name", s->user->get_display_name().c_str(), NULL));

    // 记录已开启列表正文，后续批次据此决定能否输出。
    sent_data = true;
  }
}

// 用容器名与前缀比较，供有序批次二分定位。
static bool bucket_prefix_less(const RGWBucketEnt& e, std::string_view p)
{
  return e.bucket.name < p;
}

// 接收已计入账户统计的一批容器，选择立即发送或延迟逆序输出。
void RGWListBuckets_ObjStore_SWIFT::handle_listing_chunk(std::span<RGWBucketEnt> buckets)
{
  // 正序无需跨批保存条目。
  if (!wants_reversed) {
    return send_response_data(buckets);
  }

  /* Just store in the reversal buffer. Its content will be handled later,
   * in send_response_end(). */
  // 无过滤时整批反向移到队首，使较晚批次排在较早批次之前。
  if (prefix.empty()) {
    reverse_buffer.insert(reverse_buffer.begin(),
                          std::make_move_iterator(buckets.rbegin()),
                          std::make_move_iterator(buckets.rend()));
    return;
  }

  // only keep the entries that match the prefix
  // 有前缀时跳到第一个可能匹配的容器。
  auto i = std::lower_bound(buckets.begin(), buckets.end(),
                            prefix, bucket_prefix_less);
  // 匹配项在有序批次内连续，遇到首个不匹配项即可停止。
  for (; i != buckets.end() && boost::algorithm::starts_with(i->bucket.name, prefix);
       ++i) {
    // 移入队首后原批次可释放，结束阶段按队列顺序输出。
    reverse_buffer.push_front(std::move(*i));
  }
}

// 在当前有序批次中过滤正序列表正文。
void RGWListBuckets_ObjStore_SWIFT::send_response_data(std::span<const RGWBucketEnt> buckets)
{
  // 未打开数组时不追加任何容器条目。
  if (! sent_data) {
    return;
  }

  /* Take care of the prefix parameter of Swift API. There is no business
   * in applying the filter earlier as we really need to go through all
   * entries regardless of it (the headers like X-Account-Container-Count
   * aren't affected by specifying prefix). */
  // 用名称下界跳过前缀之前的容器，不改变已累计的用量。
  auto i = std::lower_bound(buckets.begin(), buckets.end(),
                            prefix, bucket_prefix_less);
  // 只序列化连续匹配的区间。
  for (; i != buckets.end() && boost::algorithm::starts_with(i->bucket.name, prefix);
       ++i) {
    dump_bucket_entry(*i);
  }
}

// 将单个容器转换为账户列表记录。
void RGWListBuckets_ObjStore_SWIFT::dump_bucket_entry(const RGWBucketEnt& ent)
{
  s->formatter->open_object_section("container");
  s->formatter->dump_string("name", ent.bucket.name);

  // 关闭统计时只输出名称，避免将未读取的用量写成零。
  if (need_stats) {
    s->formatter->dump_int("count", ent.count);
    s->formatter->dump_int("bytes", ent.size);
    dump_time(s, "last_modified", ent.modification_time);
  }

  s->formatter->close_section();

  // 流式模式逐项刷新，固定长度模式保留全部内容用于计长。
  if (! s->cct->_conf->rgw_swift_enforce_content_length) {
    rgw_flush_formatter(s, s->formatter);
  }
}

// 通用列举循环退出时统一排空缓存并结束响应。
void RGWListBuckets_ObjStore_SWIFT::send_response_end()
{
  // 逆序跨越多个批次，直到此处顺序才完整。
  if (wants_reversed) {
    for (const auto& ent : reverse_buffer) {
      dump_bucket_entry(ent);
    }
  }

  // 只有开始阶段打开了数组才关闭。
  if (sent_data) {
    s->formatter->close_section();
  }

  // 强制长度时延迟到这里才输出账户头，统计已包含后续批次。
  if (s->cct->_conf->rgw_swift_enforce_content_length) {
    /* Adding account stats in the header to keep align with Swift API */
    dump_account_metadata(s,
            global_stats,
            policies_stats,
            s->user->get_attrs(),
            s->user->get_info().quota.user_quota,
            s->user->get_max_buckets(),
            s->user_acl);
    dump_errno(s);
    // 以格式化后的实际字节数声明正文长度。
    end_header(s, this, nullptr, s->formatter->get_len(), true);
  }

  // 刷出数组尾部或整个缓冲响应，然后重置格式化器。
  if (sent_data || s->cct->_conf->rgw_swift_enforce_content_length) {
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 解析容器内对象的分页、层级和返回数量要求。
int RGWListBucket_ObjStore_SWIFT::get_params(optional_yield y)
{
  // 将 Swift 的起止游标和条数映射到通用列表参数。
  prefix = s->info.args.get("prefix");
  marker = s->info.args.get("marker");
  end_marker = s->info.args.get("end_marker");
  max_keys = s->info.args.get("limit");

  // non-standard
  // 非标准选项允许无序列举，缺省仍按键顺序处理。
  s->info.args.get_bool("allow_unordered", &allow_unordered, false);

  delimiter = s->info.args.get("delimiter");

  // 先用通用配置约束条数，解析失败直接返回。
  op_ret = parse_max_keys();
  if (op_ret < 0) {
    return op_ret;
  }
  // S3 behavior is to silently cap the max-keys.
  // Swift behavior is to abort.
  // 再检查约束后的值是否超过 Swift 默认上限。
  if (max > default_max)
    return -ERR_PRECONDITION_FAILED;

  string path_args;
  // 显式空路径也表示按根目录列举。
  if (s->info.args.exists("path")) { // should handle empty path
    path_args = s->info.args.get("path");
    // 路径会派生前缀和分隔符，不能再同时指定非空值。
    if (!delimiter.empty() || !prefix.empty()) {
      return -EINVAL;
    }
    // 用斜杠把路径下的直接对象与子目录分开。
    prefix = path_args;
    delimiter="/";

    path = prefix;
    // 记录带末尾斜杠的目录名，回包时跳过目录自身。
    if (path.size() && path[path.size() - 1] != '/')
      path.append("/");

    int len = prefix.size();
    int delim_size = delimiter.size();

    // 查询前缀也补齐分隔符，避免匹配同名开头的相邻目录。
    if (len >= delim_size) {
      if (prefix.substr(len - delim_size).compare(delimiter) != 0)
        prefix.append(delimiter);
    }
  }

  return 0;
}

// 列表和统计响应共用容器头，统计信息允许缺省。
static void dump_container_metadata(req_state *,
                                    const std::optional<RGWStorageStats>& stats,
                                    const RGWQuotaInfo&,
                                    const RGWBucketWebsiteConf&);

// 将对象记录和公共前缀归并为同一份 Swift 列表。
void RGWListBucket_ObjStore_SWIFT::send_response()
{
  // 两个迭代器分别跟踪尚未输出的对象和子目录。
  vector<rgw_bucket_dir_entry>::iterator iter = objs.begin();
  map<string, bool>::iterator pref_iter = common_prefixes.begin();

  dump_start(s);
  // 先记录容器统计和配置，再构造用于计算长度的正文。
  dump_container_metadata(s, stats, quota.bucket_quota,
                          s->bucket->get_info().website_conf);

  s->formatter->open_array_section_with_attrs("container",
					      FormatterAttrs("name",
							     s->bucket->get_name().c_str(),
							     NULL));

  // 每轮至少消费一项，直至两个来源都耗尽。
  while (iter != objs.end() || pref_iter != common_prefixes.end()) {
    bool do_pref = false;
    bool do_objs = false;
    rgw_obj_key key;
    // 只有对象未耗尽时才能读取当前键。
    if (iter != objs.end()) {
      key = iter->key;
    }
    // 一方耗尽后只消费另一方。
    if (pref_iter == common_prefixes.end())
      do_objs = true;
    else if (iter == objs.end())
      do_pref = true;
    // 对象与前缀同名时优先对象，并同时消耗重复前缀。
    else if (!key.empty() && key.name.compare(pref_iter->first) == 0) {
      do_objs = true;
      ++pref_iter;
    // 其余情况按名称选择较小的一侧。
    } else if (!key.empty() && key.name.compare(pref_iter->first) <= 0)
      do_objs = true;
    else
      do_pref = true;

    // 有序对象必须越过起始游标，无序模式跳过这次比较。
    if (do_objs && (allow_unordered || marker.empty() || marker < key)) {
      // 跳过目录标记自身，但仍需推进迭代器。
      if (key.name.compare(path) == 0)
        goto next;

      s->formatter->open_object_section("object");
      s->formatter->dump_string("name", key.name);
      s->formatter->dump_string("hash", iter->meta.etag);
      // 返回索引中的计费字节数，附加用户数据仅在存在时输出。
      s->formatter->dump_int("bytes", iter->meta.accounted_size);
      if (!iter->meta.user_data.empty())
        s->formatter->dump_string("user_custom_data", iter->meta.user_data);
      string single_content_type = iter->meta.content_type;
      // 内容类型非空才输出，多值时尝试取最后一项。
      if (iter->meta.content_type.size()) {
        // content type might hold multiple values, just dump the last one
        ssize_t pos = iter->meta.content_type.rfind(',');
        // 找到非首位的逗号后跳过分隔符和后续空格。
        if (pos > 0) {
          ++pos;
          while (single_content_type[pos] == ' ')
            ++pos;
          single_content_type = single_content_type.substr(pos);
        }
        s->formatter->dump_string("content_type", single_content_type);
      }
      dump_time(s, "last_modified", iter->meta.mtime);
      s->formatter->close_section();
    }

    // 公共前缀仍须严格大于起始游标，即使对象允许无序。
    if (do_pref &&  (marker.empty() || pref_iter->first.compare(marker.name) > 0)) {
      const string& name = pref_iter->first;
      // 仅有分隔符的名称不作为子目录输出。
      if (name.compare(delimiter) == 0)
        goto next;

      s->formatter->open_object_section_with_attrs("subdir", FormatterAttrs("name", name.c_str(), NULL));

      /* swift is a bit inconsistent here */
      // XML 使用名称字段，其他格式使用子目录字段。
      switch (s->format) {
        case RGWFormat::XML:
          s->formatter->dump_string("name", name);
          break;
        default:
          s->formatter->dump_string("subdir", name);
      }
      s->formatter->close_section();
    }
next:
    // 被过滤的条目也走同一推进点，避免反复检查同一键。
    if (do_objs)
      ++iter;
    else
      ++pref_iter;
  }

  s->formatter->close_section();

  int64_t content_len = 0;
  // 成功时按编码后正文长度判断是否应返回无内容。
  if (! op_ret) {
    content_len = s->formatter->get_len();
    if (content_len == 0) {
      op_ret = STATUS_NO_CONTENT;
    }
  // 已有正值在此归零，负值则保留为错误。
  } else if (op_ret > 0) {
    op_ret = 0;
  }

  // 先发送状态和长度，失败时不再刷新列表正文。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, NULL, content_len);
  if (op_ret < 0) {
    return;
  }

  // 发送完毕后清空本次格式化结果。
  rgw_flush_formatter_and_reset(s, s->formatter);
} // RGWListBucket_ObjStore_SWIFT::send_response

// 从桶状态生成统计、读写策略、版本和配额等响应头。
static void dump_container_metadata(req_state *s,
                                    const std::optional<RGWStorageStats>& stats,
                                    const RGWQuotaInfo& quota,
                                    const RGWBucketWebsiteConf& ws_conf)
{
  /* Adding X-Timestamp to keep align with Swift API */
  // 容器时间戳取创建时间，修改时间另行输出。
  dump_header(s, "X-Timestamp", utime_t(s->bucket->get_info().creation_time));

  // 缺少统计时省略数量和用量，避免误报空桶。
  if (stats) {
    dump_header(s, "X-Container-Object-Count", stats->num_objects);
    dump_header(s, "X-Container-Bytes-Used", stats->size);
    dump_header(s, "X-Container-Bytes-Used-Actual", stats->size_rounded);
  }

  // 仅无对象键时输出容器 ACL、放置规则及用户属性。
  if (rgw::sal::Object::empty(s->object.get())) {
    std::string read_acl, write_acl;
    // 将桶策略拆成独立的读写列表，空列表不发对应头。
    rgw::swift::format_container_acls(s->bucket_acl, read_acl, write_acl);

    if (read_acl.size()) {
      dump_header(s, "X-Container-Read", read_acl);
    }
    if (write_acl.size()) {
      dump_header(s, "X-Container-Write", write_acl);
    }
    // 存储策略名可缺省，存储类别仍从放置规则取得。
    if (!s->bucket->get_placement_rule().name.empty()) {
      dump_header(s, "X-Storage-Policy", s->bucket->get_placement_rule().name);
    }
    dump_header(s, "X-Storage-Class", s->bucket->get_placement_rule().get_storage_class());

    /* Dump user-defined metadata items and generic attrs. */
    const size_t PREFIX_LEN = sizeof(RGW_ATTR_META_PREFIX) - 1;
    map<string, bufferlist>::iterator iter;
    // 遍历桶属性，未识别的内部属性不直接暴露。
    for (iter = s->bucket_attrs.lower_bound(RGW_ATTR_PREFIX);
         iter != s->bucket_attrs.end();
         ++iter) {
      const char *name = iter->first.c_str();
      map<string, string>::const_iterator geniter = rgw_to_http_attrs.find(name);

      // 通用属性沿用标准头名，自定义元数据改用容器前缀。
      if (geniter != rgw_to_http_attrs.end()) {
        dump_header(s, geniter->second, iter->second);
      } else if (strncmp(name, RGW_ATTR_META_PREFIX, PREFIX_LEN) == 0) {
        dump_header_prefixed(s, "X-Container-Meta-",
                             camelcase_dash_http_attr(name + PREFIX_LEN, false),
                             iter->second);
      }
    }
  }

  /* Dump container versioning info. */
  // 只为已指定版本容器的位置输出编码后的名称。
  if (! s->bucket->get_info().swift_ver_location.empty()) {
    dump_header(s, "X-Versions-Location",
                url_encode(s->bucket->get_info().swift_ver_location));
  }

  /* Dump quota headers. */
  // 配额启用时逐项省略负数表示的无限制值。
  if (quota.enabled) {
    if (quota.max_size >= 0) {
      dump_header(s, "X-Container-Meta-Quota-Bytes", quota.max_size);
    }

    if (quota.max_objects >= 0) {
      dump_header(s, "X-Container-Meta-Quota-Count", quota.max_objects);
    }
  }

  /* Dump Static Website headers. */
  // 按已配置的站点属性回传索引和错误文档等元数据。
  if (! ws_conf.index_doc_suffix.empty()) {
    dump_header(s, "X-Container-Meta-Web-Index", ws_conf.index_doc_suffix);
  }

  if (! ws_conf.error_doc.empty()) {
    dump_header(s, "X-Container-Meta-Web-Error", ws_conf.error_doc);
  }

  // 显式目录标记类型与运行时回退的默认类型分开处理。
  if (! ws_conf.subdir_marker.empty()) {
    dump_header(s, "X-Container-Meta-Web-Directory-Type",
                ws_conf.subdir_marker);
  }

  if (! ws_conf.listing_css_doc.empty()) {
    dump_header(s, "X-Container-Meta-Web-Listings-CSS",
                ws_conf.listing_css_doc);
  }

  // 目录列表只在启用时写出真值。
  if (ws_conf.listing_enabled) {
    dump_header(s, "X-Container-Meta-Web-Listings", "true");
  }

  /* Dump bucket's modification time. Compliance with the Swift API really
   * needs that. */
  // 最后补上桶修改时间，与创建时间分别报告。
  dump_last_modified(s, s->bucket_mtime);
}

// 账户 HEAD 在通用统计查询后再读取用户属性。
void RGWStatAccount_ObjStore_SWIFT::execute(optional_yield y)
{
  // 先由基类收集账户用量。
  RGWStatAccount_ObjStore::execute(y);
  // 属性读取结果直接覆盖操作状态，回包据此判断成功与否。
  op_ret = s->user->read_attrs(s, s->yield);
  // 保存本次用户属性供响应阶段使用。
  attrs = s->user->get_attrs();
}

// 账户统计成功时只发元数据头。
void RGWStatAccount_ObjStore_SWIFT::send_response()
{
  // 非负结果统一映射为无内容，错误不附加成功统计。
  if (op_ret >= 0) {
    op_ret = STATUS_NO_CONTENT;
    dump_account_metadata(s,
            global_stats,
            policies_stats,
            attrs,
            s->user->get_info().quota.user_quota,
            s->user->get_max_buckets(),
            s->user_acl);
  }

  // 沿用失败码或无内容状态，以零正文长度结束响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);

  end_header(s, NULL, NULL, 0,  true);

  dump_start(s);
}

// 容器 HEAD 与列举共享元数据，但不构造对象列表。
void RGWStatBucket_ObjStore_SWIFT::send_response()
{
  // 只在成功时加入桶统计、配额和站点配置。
  if (op_ret >= 0) {
    op_ret = STATUS_NO_CONTENT;
    dump_container_metadata(s, stats, quota.bucket_quota,
                            s->bucket->get_info().website_conf);
  }

  // 失败时仍按原错误映射状态并结束响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);

  end_header(s, this, NULL, 0, true);
  dump_start(s);
}

// 将容器请求中的 ACL 和跨域字段分别解析为可选更新。
static int get_swift_container_settings(req_state * const s,
                                        rgw::sal::Driver*  const driver,
                                        RGWAccessControlPolicy& policy,
                                        bool * const has_policy,
                                        uint32_t * rw_mask,
                                        RGWCORSConfiguration * const cors_config,
                                        bool * const has_cors)
{
  // 保留头缺失与显式空值的区别，以便只修改指定方向的权限。
  const char * const read_list = s->info.env->get("HTTP_X_CONTAINER_READ");
  const char * const write_list = s->info.env->get("HTTP_X_CONTAINER_WRITE");

  // 初始化为未提供策略，不能将缺省头解释为清空 ACL。
  *has_policy = false;

  // 任一方向提供头就解析列表，并用掩码记录涉及的方向。
  if (read_list || write_list) {
    int r = rgw::swift::create_container_policy(s, driver,
                                                s->owner,
                                                read_list,
                                                write_list,
                                                *rw_mask,
                                                policy);
    // 策略无效时停止，避免继续构造部分跨域更新。
    if (r < 0) {
      return r;
    }

    // 只有成功生成策略才通知调用者应用它。
    *has_policy = true;
  }

  // 跨域配置与 ACL 有独立的存在标志。
  *has_cors = false;

  /*Check and update CORS configuration*/
  // 收集允许来源、请求头、可见响应头和缓存期限。
  const char *allow_origins = s->info.env->get("HTTP_X_CONTAINER_META_ACCESS_CONTROL_ALLOW_ORIGIN");
  const char *allow_headers = s->info.env->get("HTTP_X_CONTAINER_META_ACCESS_CONTROL_ALLOW_HEADERS");
  const char *expose_headers = s->info.env->get("HTTP_X_CONTAINER_META_ACCESS_CONTROL_EXPOSE_HEADERS");
  const char *max_age = s->info.env->get("HTTP_X_CONTAINER_META_ACCESS_CONTROL_MAX_AGE");
  // 只有提供允许来源才触发跨域配置更新。
  if (allow_origins) {
    RGWCORSConfiguration_SWIFT *swift_cors = new RGWCORSConfiguration_SWIFT;
    // 在临时对象上解析完整规则，成功后再复制到输出参数。
    int r = swift_cors->create_update(allow_origins, allow_headers, expose_headers, max_age);
    if (r < 0) {
      ldpp_dout(s, 0) << "Error creating/updating the cors configuration" << dendl;
      // 失败时销毁临时配置并传回解析错误。
      delete swift_cors;
      return r;
    }
    // 标记有效配置并复制内容，调用者无需管理临时对象。
    *has_cors = true;
    *cors_config = *swift_cors;
    cors_config->dump();
    // 复制完成后释放临时规则。
    delete swift_cors;
  }

  return 0;
}

#define ACCT_REMOVE_ATTR_PREFIX     "HTTP_X_REMOVE_ACCOUNT_META_"
#define ACCT_PUT_ATTR_PREFIX        "HTTP_X_ACCOUNT_META_"
#define CONT_REMOVE_ATTR_PREFIX     "HTTP_X_REMOVE_CONTAINER_META_"
#define CONT_PUT_ATTR_PREFIX        "HTTP_X_CONTAINER_META_"

// 将显式删除头和空值写入头统一变成待删除的内部属性名。
static void get_rmattrs_from_headers(const req_state * const s,
				     const char * const put_prefix,
				     const char * const del_prefix,
				     set<string>& rmattr_names)
{
  const size_t put_prefix_len = strlen(put_prefix);
  const size_t del_prefix_len = strlen(del_prefix);

  // 逐个检查环境字段，每轮重新选择匹配的前缀长度。
  for (const auto& kv : s->info.env->get_map()) {
    size_t prefix_len = 0;
    const char * const p = kv.first.c_str();

    // 显式删除只要求头名匹配，普通写入还要求值为空。
    if (strncasecmp(p, del_prefix, del_prefix_len) == 0) {
      /* Explicitly requested removal. */
      prefix_len = del_prefix_len;
    } else if ((strncasecmp(p, put_prefix, put_prefix_len) == 0)
	       && kv.second.empty()) {
      /* Removal requested by putting an empty value. */
      prefix_len = put_prefix_len;
    }

    // 只有命中的字段才剥去头前缀并转换成存储键。
    if (prefix_len > 0) {
      string name(RGW_ATTR_META_PREFIX);
      /* For backward compatibility */
      // 同时登记兼容旧命名规则的键。
      name.append(lowercase_dash_http_attr(p + prefix_len, true));
      rmattr_names.insert(name);

      // 再登记另一种转换结果，集合会合并相同的键。
      name = RGW_ATTR_META_PREFIX;
      name.append(lowercase_dash_http_attr(p + prefix_len, false));
      rmattr_names.insert(name);
    }
  }
}

// 通过可选值区分不改版本配置、清空位置和指定新位置。
static int get_swift_versioning_settings(
  req_state * const s,
  std::optional<std::string>& swift_ver_location)
{
  /* Removing the Swift's versions location has lower priority than setting
   * a new one. That's the reason why we're handling it first. */
  const std::string vlocdel =
    s->info.env->get("HTTP_X_REMOVE_VERSIONS_LOCATION", "");
  // 删除头非空时构造已赋值的空字符串，表示清除。
  if (vlocdel.size()) {
    swift_ver_location.emplace();
  }

  // 设置头按是否存在判断，优先级高于先前的删除请求。
  if (s->info.env->exists("HTTP_X_VERSIONS_LOCATION")) {
    /* If the Swift's versioning is globally disabled but someone wants to
     * enable it for a given container, new version of Swift will generate
     * the precondition failed error. */
    // 全局关闭版本功能时，即使设置头值为空也走失败分支。
    if (! s->cct->_conf->rgw_swift_versioning_enabled) {
      return -ERR_PRECONDITION_FAILED;
    }

    // 保留客户端提供的位置供桶操作应用。
    swift_ver_location = s->info.env->get("HTTP_X_VERSIONS_LOCATION", "");
  }

  return 0;
}

// 创建容器前组装访问策略、放置规则和版本设置。
int RGWCreateBucket_ObjStore_SWIFT::get_params(optional_yield y)
{
  // 与容器元数据更新共用 ACL 和跨域解析，错误立即上交。
  int r = get_swift_container_settings(s, driver, policy, &has_policy,
				       &policy_rw_mask, &cors_config, &has_cors);
  if (r < 0) {
    return r;
  }

  // 未指定读写列表才按请求所有者创建默认策略。
  if (!has_policy) {
    policy.create_default(s->owner.id, s->owner.display_name);
  }

  // 使用当前区域组的接口名作为位置约束。
  location_constraint = driver->get_zone()->get_zonegroup().get_api_name();
  // 收集显式删除和空值属性，供后续元数据处理。
  get_rmattrs_from_headers(s, CONT_PUT_ATTR_PREFIX,
                           CONT_REMOVE_ATTR_PREFIX, rmattr_names);
  // 用存储策略头和初始化时记录的存储类别构造放置规则。
  createparams.placement_rule.init(s->info.env->get("HTTP_X_STORAGE_POLICY", ""),
                                   s->info.storage_class);

  // 最后检查版本位置，失败会阻止后续创建。
  return get_swift_versioning_settings(s, createparams.swift_ver_location);
}

// 将两类元数据超限错误转换为带具体限制的参数错误。
static inline int handle_metadata_errors(req_state* const s, const int op_ret)
{
  // 单个属性过大时报告配置允许的字节数。
  if (op_ret == -EFBIG) {
    /* Handle the custom error message of exceeding maximum custom attribute
     * (stored as xattr) size. */
    const auto error_message = boost::str(
      boost::format("Metadata value longer than %lld")
        % s->cct->_conf.get_val<Option::size_t>("rgw_max_attr_size"));
    // 同时设置请求错误正文和返回值，调用方须保留这条消息。
    set_req_state_err(s, EINVAL, error_message);
    return -EINVAL;
  // 属性数量超限时改用单请求条目上限。
  } else if (op_ret == -E2BIG) {
    const auto error_message = boost::str(
      boost::format("Too many metadata items; max %lld")
        % s->cct->_conf.get_val<uint64_t>("rgw_max_attrs_num_in_req"));
    set_req_state_err(s, EINVAL, error_message);
    return -EINVAL;
  }

  // 其他错误保持原码，留给调用方按操作映射。
  return op_ret;
}

// 创建响应区分新建、已有容器和元数据错误。
void RGWCreateBucket_ObjStore_SWIFT::send_response()
{
  // 先检查是否已经生成专用错误消息。
  const auto meta_ret = handle_metadata_errors(s, op_ret);
  // 若错误已转换，只更新结果，避免重新映射覆盖自定义消息。
  if (meta_ret != op_ret) {
    op_ret = meta_ret;
  } else {
    // 新建成功返回已创建，桶已存在则按已接受回包。
    if (!op_ret) {
      op_ret = STATUS_CREATED;
    } else if (op_ret == -ERR_BUCKET_EXISTS) {
      op_ret = STATUS_ACCEPTED;
    }
    set_req_state_err(s, op_ret);
  }

  // 写出状态后结束响应头并清理格式化缓存。
  dump_errno(s);
  /* Propose ending HTTP header with 0 Content-Length header. */
  end_header(s, this, NULL, 0);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 删除容器成功时返回无内容，保留失败的协议映射。
void RGWDeleteBucket_ObjStore_SWIFT::send_response()
{
  int r = op_ret;
  // 用局部状态生成响应，不改写原操作结果。
  if (!r)
    r = STATUS_NO_CONTENT;

  set_req_state_err(s, r);
  dump_errno(s);
  // 指定零长度后刷新并重置格式化器。
  end_header(s, this, NULL, 0);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 把相对延时、绝对时间或显式清除转换成可选的对象到期时间。
static int get_delete_at_param(req_state *s, boost::optional<real_time> &delete_at)
{
  /* Handle Swift object expiration. */
  real_time delat_proposal;
  string x_delete = s->info.env->get("HTTP_X_DELETE_AFTER", "");

  // 非空相对延时优先，否则尝试绝对时间头。
  if (x_delete.empty()) {
    x_delete = s->info.env->get("HTTP_X_DELETE_AT", "");
  } else {
    /* X-Delete-After HTTP is present. It means we need add its value
     * to the current time. */
    // 相对秒数以当前时间为基准，绝对秒数沿用默认纪元基准。
    delat_proposal = real_clock::now();
  }

  // 两种时间都为空时才考虑清除指令。
  if (x_delete.empty()) {
    // 未赋值表示不指定到期更新，赋值为零时间则表示清除。
    delete_at = boost::none;
    // 删除头只检查存在性，不解析头值。
    if (s->info.env->exists("HTTP_X_REMOVE_DELETE_AT")) {
      delete_at = boost::in_place(real_time());
    }
    return 0;
  }
  string err;
  // 严格解析十进制秒数，转换失败拒绝本次写入。
  long ts = strict_strtoll(x_delete.c_str(), 10, &err);

  if (!err.empty()) {
    return -EINVAL;
  }

  // 把秒数累加到选定的时间基准上。
  delat_proposal += make_timespan(ts);
  // 比较时重新取当前时间，已过去的时间不能用于设置过期。
  if (delat_proposal < real_clock::now()) {
    return -EINVAL;
  }

  // 仅在校验成功后向调用方交出绝对时间。
  delete_at = delat_proposal;

  return 0;
}

// 先检查通用写权限，再区分匿名与已认证请求的拒绝状态。
int RGWPutObj_ObjStore_SWIFT::verify_permission(optional_yield y)
{
  // 保留通用校验结果，下面只调整返回给请求循环的错误码。
  op_ret = RGWPutObj_ObjStore::verify_permission(y);

  /* We have to differentiate error codes depending on whether user is
   * anonymous (401 Unauthorized) or he doesn't have necessary permissions
   * (403 Forbidden). */
  // 匿名访问被拒时改为 Swift 映射到 401 的错误，其他结果原样返回。
  if (s->auth.identity->is_anonymous() && op_ret == -EACCES) {
    return -EPERM;
  } else {
    return op_ret;
  }
}

// 查询清单分段的逻辑字节数，补齐未指定值或拒绝不一致的声明。
int RGWPutObj_ObjStore_SWIFT::update_slo_segment_size(rgw_slo_entry& entry) {

  int r = 0;
  const string& path = entry.path;

  /* If the path starts with slashes, strip them all. */
  // 略过所有前导斜杠，空串或全斜杠无法给出桶名。
  const size_t pos_init = path.find_first_not_of('/');

  if (pos_init == string::npos) {
    return -EINVAL;
  }

  // 首个有效分隔符之前为桶名，之后的斜杠属于对象键。
  const size_t pos_sep = path.find('/', pos_init);
  // 没有桶与对象之间的分隔符时拒绝此条清单。
  if (pos_sep == string::npos) {
    return -EINVAL;
  }

  string bucket_name = path.substr(pos_init, pos_sep - pos_init);
  string obj_name = path.substr(pos_sep + 1);

  std::unique_ptr<rgw::sal::Bucket> bucket;

  // 分段位于其他桶时，用当前请求用户的租户重新加载桶。
  if (bucket_name.compare(s->bucket->get_name()) != 0) {
    r = driver->load_bucket(s, rgw_bucket(s->user->get_tenant(), bucket_name),
                            &bucket, s->yield);
    // 查桶失败立即中断清单解析，不把缺失分段当成空对象。
    if (r < 0) {
      ldpp_dout(this, 0) << "could not get bucket info for bucket="
			 << bucket_name << dendl;
      return r;
    }
  } else {
    // 同桶时复制已加载的桶句柄，省去再次查桶。
    bucket = s->bucket->clone();
  }

  /* fetch the stored size of the seg (or error if not valid) */
  // 为分段构造独立对象句柄，不切换请求的清单目标。
  std::unique_ptr<rgw::sal::Object> slo_seg = bucket->get_object(rgw_obj_key(obj_name));

  /* no prefetch */
  // 只启用原子访问，检查大小无需预取内容。
  slo_seg->set_atomic(true);

  bool compressed;
  RGWCompressionInfo cs_info;
  uint64_t size_bytes{0};

  // 读取对象属性和状态，分段不存在等错误原样返回。
  r = slo_seg->get_obj_attrs(s->yield, s);
  if (r < 0) {
    return r;
  }

  // 先取对象大小，再检查是否要换算成压缩前大小。
  size_bytes = slo_seg->get_size();

  // 解析压缩属性失败按存储错误处理，不能用未经确认的大小。
  r = rgw_compression_info_from_attrset(slo_seg->get_attrs(), compressed, cs_info);
  if (r < 0) {
    return -EIO;
  }

  // 压缩分段按原始字节数参与清单校验和总长计算。
  if (compressed) {
    size_bytes = cs_info.orig_size;
  }

  /* "When the PUT operation sees the multipart-manifest=put query
   * parameter, it reads the request body and verifies that each
   * segment object exists and that the sizes and ETags match. If
   * there is a mismatch, the PUT operation fails."
   */
  // 只有非零声明才要求相等，此函数没有比较分段的实体标签。
  if (entry.size_bytes &&
      (entry.size_bytes != size_bytes)) {
    return -EINVAL;
  }

  // 即使原值为零也回填实际大小，供上层累加。
  entry.size_bytes = size_bytes;

  return 0;
} /* RGWPutObj_ObjStore_SWIFT::update_slo_segment_sizes */

// 解析对象写入条件、到期设置和大对象清单，再交给通用上传流程。
int RGWPutObj_ObjStore_SWIFT::get_params(optional_yield y)
{
  // 请求初始化已标出非法元数据时提前拒绝。
  if (s->has_bad_meta) {
    return -EINVAL;
  }

  // 未给长度时只接受明确指定的分块传输。
  if (!s->length) {
    const char *encoding = s->info.env->get("HTTP_TRANSFER_ENCODING");
    // 缺少编码或编码值不匹配都返回需要长度的错误。
    if (!encoding || strcmp(encoding, "chunked") != 0) {
      ldpp_dout(this, 20) << "neither length nor chunked encoding" << dendl;
      return -ERR_LENGTH_REQUIRED;
    }

    // 通知后续读取按分块上传处理。
    chunked_upload = true;
  }

  // 区分客户端提交的内容标签和用于条件覆盖的两个标签头。
  supplied_etag = s->info.env->get("HTTP_ETAG");
  if_match = s->info.env->get("HTTP_IF_MATCH");
  if_nomatch = s->info.env->get("HTTP_IF_NONE_MATCH");

  // 仅缺少显式媒体类型时才从对象名推断。
  if (!s->generic_attrs.count(RGW_ATTR_CONTENT_TYPE)) {
    ldpp_dout(this, 5) << "content type wasn't provided, trying to guess" << dendl;
    // 取最后一个点后的扩展名，末尾的点不提供类型线索。
    const char *suffix = strrchr(s->object->get_name().c_str(), '.');
    if (suffix) {
      suffix++;
      if (*suffix) {
	string suffix_str(suffix);
	// 只在扩展名表命中时写入通用对象属性。
	auto mime = rgw_find_mime_by_ext(suffix_str);
	if (!mime.empty()) {
	  s->generic_attrs[RGW_ATTR_CONTENT_TYPE] = mime;
	}
      }
    }
  }

  // 用请求所有者初始化新对象的默认访问策略。
  policy.create_default(s->owner.id, s->owner.display_name);

  // 解析过期时间，拒绝无效时间后才继续读取清单。
  int r = get_delete_at_param(s, delete_at);
  if (r < 0) {
    ldpp_dout(this, 5) << "ERROR: failed to get Delete-At param" << dendl;
    return r;
  }

  // 管理员配置了额外头名时才查找对象的自定义数据。
  if (!s->cct->_conf->rgw_swift_custom_header.empty()) {
    string custom_header = s->cct->_conf->rgw_swift_custom_header;
    auto data = s->info.env->get_optional(custom_header);
    // 请求确实携带该头时保留其值，供索引记录使用。
    if (data) {
      user_data = *data;
    }
  }

  // 动态大对象通过头指定清单，静态大对象通过查询参数选择。
  dlo_manifest = s->info.env->get("HTTP_X_OBJECT_MANIFEST");
  bool exists;
  string multipart_manifest = s->info.args.get("multipart-manifest", &exists);
  // 区分未提供参数和显式传空值，后者也会被拒绝。
  if (exists) {
    // PUT 请求只接受写清单的参数值。
    if (multipart_manifest != "put") {
      ldpp_dout(this, 5) << "invalid multipart-manifest http param: " << multipart_manifest << dendl;
      return -EINVAL;
    }

#define MAX_SLO_ENTRY_SIZE (1024 + 128) // 1024 - max obj name, 128 - enough extra for other info
    // 由最大分段数和单项估算字节数限制读取的清单正文。
    uint64_t max_len = s->cct->_conf->rgw_max_slo_entries * MAX_SLO_ENTRY_SIZE;
    
    // 为通用写入保留清单结构和原始请求数据。
    slo_info = new RGWSLOInfo;
    
    int r = 0;
    // 一次读取同时得到解析结果和原始字节，失败时停止处理。
    std::tie(r, slo_info->raw_data) = rgw_rest_get_json_input_keep_data(s->cct, s, slo_info->entries, max_len);
    if (r < 0) {
      ldpp_dout(this, 5) << "failed to read input for slo r=" << r << dendl;
      return r;
    }

    // 字节数合规仍可能包含过多短条目，需单独限制条数。
    if ((int64_t)slo_info->entries.size() > s->cct->_conf->rgw_max_slo_entries) {
      ldpp_dout(this, 5) << "too many entries in slo request: " << slo_info->entries.size() << dendl;
      return -EINVAL;
    }

    // 组合标签使用各分段标签文本的顺序摘要。
    MD5 etag_sum;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    etag_sum.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    uint64_t total_size = 0;
    // 每轮累加一个分段的标签及经核实的逻辑大小。
    for (auto& entry : slo_info->entries) {
      // 摘要输入来自清单中的标签文本，不读取分段正文。
      etag_sum.Update((const unsigned char *)entry.etag.c_str(),
                      entry.etag.length());

      /* if size_bytes == 0, it should be replaced with the
       * real segment size (which could be 0);  this follows from the
       * fact that Swift requires all segments to exist, but permits
       * the size_bytes element to be omitted from the SLO manifest, see
       * https://docs.openstack.org/swift/latest/api/large_objects.html
       */
      // 校验并补齐大小，任一分段失败就放弃生成完整清单结果。
      r = update_slo_segment_size(entry);
      if (r < 0) {
	return r;
      }

      // 只有有效分段的逻辑字节数计入组合对象总长。
      total_size += entry.size_bytes;

      ldpp_dout(this, 20) << "slo_part: " << entry.path
                        << " size=" << entry.size_bytes
                        << " etag=" << entry.etag
                        << dendl;
    }
    // 完成供 PUT 回包使用的组合标签，并保存逻辑总长。
    complete_etag(etag_sum, &lo_etag);
    slo_info->total_size = total_size;

    // 上传偏移记录已消费的清单字节，不能用组合对象总长代替。
    ofs = slo_info->raw_data.length();
  }

  // 基类在这里仅保存 Content-MD5 头，实际内容校验留到写入阶段。
  return RGWPutObj_ObjStore::get_params(y);
}

// 根据写入结果和对象类型选择响应状态及实体标签。
void RGWPutObj_ObjStore_SWIFT::send_response()
{
  // 将元数据超限转换为参数错误，其他非零值也沿此分支保留。
  const auto meta_ret = handle_metadata_errors(s, op_ret);
  if (meta_ret) {
    op_ret = meta_ret;
  } else {
    // 零返回值映射为创建成功。
    if (!op_ret) {
      op_ret = STATUS_CREATED;
    }
    set_req_state_err(s, op_ret);
  }

  // 有组合标签时优先回传它，否则使用普通上传标签。
  if (! lo_etag.empty()) {
    /* Static Large Object of Swift API has two etags represented by
     * following members:
     *  - etag - for the manifest itself (it will be stored in xattrs),
     *  - lo_etag - for the content composited from SLO's segments.
     *    The value is calculated basing on segments' etags.
     * In response for PUT request we have to expose the second one.
     * The first one may be obtained by GET with "multipart-manifest=get"
     * in query string on a given SLO. */
    dump_etag(s, lo_etag, true /* quoted */);
  } else {
    dump_etag(s, etag);
  }

  // 补上修改时间，再用最终操作结果生成状态并结束响应。
  dump_last_modified(s, mtime);
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
  // 刷出剩余格式化内容后重置缓存。
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 解析可选账户 ACL，缺少头时不请求替换现有策略。
static int get_swift_account_settings(req_state * const s,
                                      rgw::sal::Driver*  const driver,
                                      RGWAccessControlPolicy& policy,
                                      bool * const has_policy)
{
  *has_policy = false;

  const char * const acl_attr = s->info.env->get("HTTP_X_ACCOUNT_ACCESS_CONTROL");
  // 显式提供的头即使为空也交给策略解析器。
  if (acl_attr) {
    // 用请求所有者和账户访问控制文本构造内部策略。
    int r = rgw::swift::create_account_policy(s, driver, s->owner,
                                              acl_attr, policy);
    // 解析失败立即返回，不设置更新标志。
    if (r < 0) {
      return r;
    }

    // 调用者只在标志为真时应用解析后的策略。
    *has_policy = true;
  }

  return 0;
}

// 账户元数据更新同时支持替换账户策略和删除属性。
int RGWPutMetadataAccount_ObjStore_SWIFT::get_params(optional_yield y)
{
  // 在解析 ACL 之前拒绝已标记非法的元数据。
  if (s->has_bad_meta) {
    return -EINVAL;
  }

  // 账户策略无效时不继续收集属性删除请求。
  int ret = get_swift_account_settings(s, driver, policy, &has_policy);
  if (ret < 0) {
    return ret;
  }

  // 仅按账户级头前缀生成删除集合。
  get_rmattrs_from_headers(s, ACCT_PUT_ATTR_PREFIX, ACCT_REMOVE_ATTR_PREFIX,
			   rmattr_names);
  return 0;
}

// 账户更新成功返回无内容，超限时保留详细错误。
void RGWPutMetadataAccount_ObjStore_SWIFT::send_response()
{
  // 优先识别数量或大小超限，避免覆盖专用消息。
  const auto meta_ret = handle_metadata_errors(s, op_ret);
  if (meta_ret != op_ret) {
    op_ret = meta_ret;
  } else {
    // 其余情况只将成功码转换为无内容。
    if (!op_ret) {
      op_ret = STATUS_NO_CONTENT;
    }
    set_req_state_err(s, op_ret);
  }

  // 发送账户更新状态并清空响应缓冲。
  dump_errno(s);
  end_header(s, this);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 收集本次容器更新实际指定的策略、属性和版本位置。
int RGWPutMetadataBucket_ObjStore_SWIFT::get_params(optional_yield y)
{
  // 非法元数据不能与其他容器配置一起应用。
  if (s->has_bad_meta) {
    return -EINVAL;
  }

  // 解析读写掩码及跨域配置，未指定的策略保留未更新状态。
  int r = get_swift_container_settings(s, driver, policy, &has_policy,
				       &policy_rw_mask, &cors_config, &has_cors);
  if (r < 0) {
    return r;
  }

  // 按容器头命名规则收集待移除属性。
  get_rmattrs_from_headers(s, CONT_PUT_ATTR_PREFIX, CONT_REMOVE_ATTR_PREFIX,
			   rmattr_names);
  // 将请求存储策略和存储类别合成放置规则。
  placement_rule.init(s->info.env->get("HTTP_X_STORAGE_POLICY", ""), s->info.storage_class);

  // 返回版本设置校验结果，未指定时不要求清空旧值。
  return get_swift_versioning_settings(s, swift_ver_location);
}

// 生成容器元数据更新的无内容响应或具体错误。
void RGWPutMetadataBucket_ObjStore_SWIFT::send_response()
{
  // 已映射的元数据错误保留其自定义说明。
  const auto meta_ret = handle_metadata_errors(s, op_ret);
  if (meta_ret != op_ret) {
    op_ret = meta_ret;
  } else {
    // 只有零结果会转成无内容，参数错误仍保留失败状态。
    if (!op_ret && (op_ret != -EINVAL)) {
      op_ret = STATUS_NO_CONTENT;
    }
    set_req_state_err(s, op_ret);
  }

  // 输出状态并结束本次容器更新响应。
  dump_errno(s);
  end_header(s, this);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 对象元数据更新还可改变到期时间和动态大对象清单。
int RGWPutMetadataObject_ObjStore_SWIFT::get_params(optional_yield y)
{
  // 已检测到非法元数据时不继续解析到期头。
  if (s->has_bad_meta) {
    return -EINVAL;
  }

  /* Handle Swift object expiration. */
  // 共用 PUT 的到期时间规则，解析失败直接返回。
  int r = get_delete_at_param(s, delete_at);
  if (r < 0) {
    ldpp_dout(this, 5) << "ERROR: failed to get Delete-At param" << dendl;
    return r;
  }

  // 记录动态清单头，供通用更新操作使用。
  dlo_manifest = s->info.env->get("HTTP_X_OBJECT_MANIFEST");

  return 0;
}

// 对象元数据更新成功按已接受回包。
void RGWPutMetadataObject_ObjStore_SWIFT::send_response()
{
  // 超限错误已有详细消息，无需再次设置请求状态。
  const auto meta_ret = handle_metadata_errors(s, op_ret);
  if (meta_ret != op_ret) {
    op_ret = meta_ret;
  } else {
    // 仅成功时替换为已接受，其他错误按原码映射。
    if (!op_ret) {
      op_ret = STATUS_ACCEPTED;
    }
    set_req_state_err(s, op_ret);
  }

  // 成功时明确正文为空，错误响应仍可携带说明。
  if (!s->is_err()) {
    dump_content_length(s, 0);
  }

  // 完成响应并清空本次格式化结果。
  dump_errno(s);
  end_header(s, this);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 批量删除和清单删除共用正文汇总，正文状态独立于外层 HTTP 状态。
static void bulkdelete_respond(const unsigned num_deleted,
                               const unsigned int num_unfound,
                               const std::list<RGWBulkDelete::fail_desc_t>& failures,
                               const int prot_flags,                  /* in  */
                               ceph::Formatter& formatter)            /* out */
{
  formatter.open_object_section("delete");

  string resp_status;
  string resp_body;

  // 存在失败明细时优先从中选取汇总错误。
  if (!failures.empty()) {
    int reason = ERR_INVALID_REQUEST;
    // 依次检查失败项，最后一个符合条件的错误决定汇总原因。
    for (const auto& fail_desc : failures) {
      // 未找到和访问拒绝不覆盖默认的无效请求原因。
      if (-ENOENT != fail_desc.err && -EACCES != fail_desc.err) {
        reason = fail_desc.err;
      }
    }
    rgw_err err;
    // 使用局部错误对象映射协议状态，避免改动已发送的请求状态。
    set_req_state_err(err, reason, prot_flags);
    dump_errno(err, resp_status);
  // 无失败且既未删除也未遇到缺失项时判为空请求。
  } else if (0 == num_deleted && 0 == num_unfound) {
    /* 400 Bad Request */
    dump_errno(400, resp_status);
    resp_body = "Invalid bulk delete.";
  } else {
    /* 200 OK */
    // 仅存在未找到项也可得到成功的正文状态。
    dump_errno(200, resp_status);
  }

  // 分别报告删除数和未找到数，后者不并入成功删除数。
  encode_json("Number Deleted", num_deleted, &formatter);
  encode_json("Number Not Found", num_unfound, &formatter);
  encode_json("Response Body", resp_body, &formatter);
  encode_json("Response Status", resp_status, &formatter);

  formatter.open_array_section("Errors");
  // 每个失败项都保留路径和自身状态，不受汇总原因筛选影响。
  for (const auto& fail_desc : failures) {
    formatter.open_array_section("object");

    stringstream ss_name;
    ss_name << fail_desc.path;
    encode_json("Name", ss_name.str(), &formatter);

    rgw_err err;
    // 按当前协议独立映射每一项的错误。
    set_req_state_err(err, fail_desc.err, prot_flags);
    string status;
    dump_errno(err, status);
    encode_json("Status", status, &formatter);
    formatter.close_section();
  }
  formatter.close_section();

  formatter.close_section();
}

// 删除权限沿用通用校验，仅对匿名拒绝调整返回码。
int RGWDeleteObj_ObjStore_SWIFT::verify_permission(optional_yield y)
{
  // 先确认原始权限结果，不能把其他删除错误当作身份问题。
  op_ret = RGWDeleteObj_ObjStore::verify_permission(y);

  /* We have to differentiate error codes depending on whether user is
   * anonymous (401 Unauthorized) or he doesn't have necessary permissions
   * (403 Forbidden). */
  // 匿名访问拒绝映射到 401，已认证用户的拒绝保留 403。
  if (s->auth.identity->is_anonymous() && op_ret == -EACCES) {
    return -EPERM;
  } else {
    return op_ret;
  }
}

// 区分普通对象删除和清单连同分段的批量删除。
int RGWDeleteObj_ObjStore_SWIFT::get_params(optional_yield y)
{
  const string& mm = s->info.args.get("multipart-manifest");
  // 只有明确指定删除清单模式才启用批量结果格式。
  multipart_delete = (mm.compare("delete") == 0);

  // 继续解析通用删除参数，保留其错误。
  return RGWDeleteObj_ObjStore::get_params(y);
}

// 普通删除用状态码报告结果，清单删除另在正文汇总。
void RGWDeleteObj_ObjStore_SWIFT::send_response()
{
  int r = op_ret;

  // 清单模式固定外层为成功，原操作结果留给正文判断。
  if (multipart_delete) {
    r = 0;
  // 普通删除仅在成功时改成无内容。
  } else if(!r) {
    r = STATUS_NO_CONTENT;
  }

  // 用局部结果生成状态，保留原始错误供后续分支使用。
  set_req_state_err(s, r);
  dump_errno(s);

  // 批量明细长度事先未知，使用分块响应。
  if (multipart_delete) {
    end_header(s, this /* RGWOp */, nullptr /* contype */,
               CHUNKED_TRANSFER_ENCODING);

    // 已创建删除器时优先使用实际累计的结果。
    if (deleter) {
      bulkdelete_respond(deleter->get_num_deleted(),
                         deleter->get_num_unfound(),
                         deleter->get_failures(),
                         s->prot_flags,
                         *s->formatter);
    // 未启动分段删除且清单不存在时，计为一个未找到项。
    } else if (-ENOENT == op_ret) {
      bulkdelete_respond(0, 1, {}, s->prot_flags, *s->formatter);
    } else {
      // 其他情况用请求中的桶和对象键构造单条失败记录。
      RGWBulkDelete::acct_path_t path;
      path.bucket_name = s->bucket_name;
      path.obj_key = s->object->get_key();

      RGWBulkDelete::fail_desc_t fail_desc;
      fail_desc.err = op_ret;
      fail_desc.path = path;

      // 把原错误附到清单路径，复用批量正文格式。
      bulkdelete_respond(0, 0, { fail_desc }, s->prot_flags, *s->formatter);
    }
  } else {
    // 普通删除无需构造逐项结果。
    end_header(s, this);
  }

  // 统一刷新正文并释放格式化缓存中的内容。
  rgw_flush_formatter_and_reset(s, s->formatter);

}

// 尝试从对象属性取媒体类型，缺少属性时保持输出参数原值。
static void get_contype_from_attrs(map<string, bufferlist>& attrs,
				   string& content_type)
{
  map<string, bufferlist>::iterator iter = attrs.find(RGW_ATTR_CONTENT_TYPE);
  // 只有存在对应键时才解出字符串。
  if (iter != attrs.end()) {
    content_type = rgw_bl_str(iter->second);
  }
}

// 将对象存储属性转为响应头，并应用临时链接的下载偏好。
static void dump_object_metadata(const DoutPrefixProvider* dpp, req_state * const s,
				 const map<string, bufferlist>& attrs)
{
  map<string, string> response_attrs;

  // 逐项区分标准属性、静态大对象标记和用户元数据。
  for (auto kv : attrs) {
    const char * name = kv.first.c_str();
    const auto aiter = rgw_to_http_attrs.find(name);

    // 先暂存标准头，给后续下载处置规则留下覆盖机会。
    if (aiter != std::end(rgw_to_http_attrs)) {
      response_attrs[aiter->second] = rgw_bl_str(kv.second);
    // 静态大对象仅依据标记存在性发头，避免解释旧编码的值。
    } else if (strcmp(name, RGW_ATTR_SLO_UINDICATOR) == 0) {
      // this attr has an extra length prefix from encode() in prior versions
      dump_header(s, "X-Object-Meta-Static-Large-Object", "True");
    // 自定义属性剥去内部前缀后改用对象元数据头名。
    } else if (strncmp(name, RGW_ATTR_META_PREFIX,
		       sizeof(RGW_ATTR_META_PREFIX)-1) == 0) {
      name += sizeof(RGW_ATTR_META_PREFIX) - 1;
      dump_header_prefixed(s, "X-Object-Meta-",
                           camelcase_dash_http_attr(name, false), kv.second);
    }
  }

  /* Handle override and fallback for Content-Disposition HTTP header.
   * At the moment this will be used only by TempURL of the Swift API. */
  const auto cditer = rgw_to_http_attrs.find(RGW_ATTR_CONTENT_DISP);
  // 只有已注册对应标准头时才参与下载处置选择。
  if (cditer != std::end(rgw_to_http_attrs)) {
    const auto& name = cditer->second;

    // 显式覆盖值优先于对象上已有的处置方式。
    if (!s->content_disp.override.empty()) {
      response_attrs[name] = s->content_disp.override;
    // 回退值仅填补缺失的响应头，不能覆盖存储值。
    } else if (!s->content_disp.fallback.empty()
        && response_attrs.find(name) == std::end(response_attrs)) {
      response_attrs[name] = s->content_disp.fallback;
    }
  }

  // 选择完成后再发送标准头，避免同名头重复输出。
  for (const auto& kv : response_attrs) {
    dump_header(s, kv.first, kv.second);
  }

  const auto iter = attrs.find(RGW_ATTR_DELETE_AT);
  // 到期时间使用二进制编码，需要单独解码。
  if (iter != std::end(attrs)) {
    utime_t delete_at;
    try {
      decode(delete_at, iter->second);
      // 零时间表示未设置，其余只输出纪元秒数。
      if (!delete_at.is_zero()) {
        dump_header(s, "X-Delete-At", delete_at.sec());
      }
    // 解码失败只省略该头，不终止整个对象响应。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: cannot decode object's " RGW_ATTR_DELETE_AT
                          " attr, ignoring"
                       << dendl;
    }
  }
}

// 复制目标按当前请求所有者生成默认策略。
int RGWCopyObj_ObjStore_SWIFT::init_dest_policy()
{
  dest_policy.create_default(s->owner.id, s->owner.display_name);

  return 0;
}

// 收集源对象条件、目标元数据合并方式和到期设置。
int RGWCopyObj_ObjStore_SWIFT::get_params(optional_yield y)
{
  // 时间条件使用通用头，标签条件读取复制专用头。
  if_mod = s->info.env->get("HTTP_IF_MODIFIED_SINCE");
  if_unmod = s->info.env->get("HTTP_IF_UNMODIFIED_SINCE");
  if_match = s->info.env->get("HTTP_COPY_IF_MATCH");
  if_nomatch = s->info.env->get("HTTP_COPY_IF_NONE_MATCH");

  const char * const fresh_meta = s->info.env->get("HTTP_X_FRESH_METADATA");
  // 仅显式真值选择完全替换，其他值均合并属性。
  if (fresh_meta && strcasecmp(fresh_meta, "TRUE") == 0) {
    attrs_mod = rgw::sal::ATTRSMOD_REPLACE;
  } else {
    attrs_mod = rgw::sal::ATTRSMOD_MERGE;
  }

  // 复用目标对象到期时间校验，错误直接阻止复制。
  int r = get_delete_at_param(s, delete_at);
  if (r < 0) {
    ldpp_dout(this, 5) << "ERROR: failed to get Delete-At param" << dendl;
    return r;
  }

  return 0;
}

// RADOS 在源桶跨区域组或指定源区域时启动拉取，只有收到进度偏移才调用这里。
void RGWCopyObj_ObjStore_SWIFT::send_partial_response(off_t ofs)
{
  // 消费者已在锁内弹出偏移并解锁，写响应期间远端拉取仍可继续入队。
  // 首次进度只发一次响应头，后续回调不再改变 HTTP 状态。
  if (! sent_header) {
    // 零结果先转为创建状态，不能据此判断后端复制已经结束。
    if (! op_ret)
      op_ret = STATUS_CREATED;
    set_req_state_err(s, op_ret);
    dump_errno(s);
    end_header(s, this);

    /* Send progress information. Note that this diverge from the original swift
     * spec. We do this in order to keep connection alive.
     */
    // 前面已把零转换为非零的创建状态，正常成功路径不会在这里打开进度数组。
    if (op_ret == 0) {
      s->formatter->open_array_section("progress");
    }
    // 记录已发头，使最终回调不再生成第二组响应头。
    sent_header = true;
  } else {
    // 后续进度写入本次收到的字节偏移。
    s->formatter->dump_int("ofs", (uint64_t)ofs);
  }
  // 刷新后继续消费，拉取协程置位 done 且队列排空后，copy_object 才返回拉取结果。
  rgw_flush_formatter(s, s->formatter);
}

// 将复制源路径、请求用户标识和源修改时间写入响应头。
void RGWCopyObj_ObjStore_SWIFT::dump_copy_info()
{
  /* Dump X-Copied-From. */
  // 分别编码源桶和对象名，保留两者间的分隔符。
  dump_header(s, "X-Copied-From", url_encode(src_bucket->get_name()) +
              "/" + url_encode(s->src_object->get_name()));

  /* Dump X-Copied-From-Account. */
  /* XXX tenant */
  // 账户字段取当前用户标识，未另行拼接租户。
  dump_header(s, "X-Copied-From-Account", url_encode(s->user->get_id().id));

  /* Dump X-Copied-From-Last-Modified. */
  // 源修改时间与目标对象的新修改时间分开报告。
  dump_time_header(s, "X-Copied-From-Last-Modified", src_mtime);
}

// 根据进度回调是否已经发送响应头选择最终收尾方式。
void RGWCopyObj_ObjStore_SWIFT::send_response()
{
  // 尚未发头时可以完整报告最终状态和目标属性。
  if (! sent_header) {
    string content_type;
    if (! op_ret)
      op_ret = STATUS_CREATED;
    set_req_state_err(s, op_ret);
    dump_errno(s);
    // 目标标签与修改时间来自复制结果。
    dump_etag(s, etag);
    dump_last_modified(s, mtime);
    // 补充来源信息后再取目标媒体类型及其他元数据。
    dump_copy_info();
    get_contype_from_attrs(attrs, content_type);
    dump_object_metadata(this, s, attrs);
    // 未取得媒体类型时使用二进制缺省值。
    end_header(s, this, !content_type.empty() ? content_type.c_str()
	       : "binary/octet-stream");
  } else {
    // 首次进度已发出状态，即使复制最终失败，这里也只关闭并刷新格式化段。
    s->formatter->close_section();
    rgw_flush_formatter(s, s->formatter);
  }
}

// 对象读取先执行通用权限检查，再按 Swift 身份区分拒绝状态。
int RGWGetObj_ObjStore_SWIFT::verify_permission(optional_yield y)
{
  // 保留通用读权限结果，供匿名分支判别。
  op_ret = RGWGetObj_ObjStore::verify_permission(y);

  /* We have to differentiate error codes depending on whether user is
   * anonymous (401 Unauthorized) or he doesn't have necessary permissions
   * (403 Forbidden). */
  // 仅匿名且访问被拒时改为需要认证，其他失败不变。
  if (s->auth.identity->is_anonymous() && op_ret == -EACCES) {
    return -EPERM;
  } else {
    return op_ret;
  }
}

// 决定读取组合对象还是清单自身。
int RGWGetObj_ObjStore_SWIFT::get_params(optional_yield y)
{
  const string& mm = s->info.args.get("multipart-manifest");
  // 显式请求清单时跳过大对象展开。
  skip_manifest = (mm.compare("get") == 0);

  // 继续由通用读取操作解析范围及条件头。
  return RGWGetObj_ObjStore::get_params(y);
}

// 读失败时先允许错误处理器接管，再决定是否自行回包。
int RGWGetObj_ObjStore_SWIFT::send_response_data_error(optional_yield y)
{
  std::string error_content;
  // 使用处理器返回的新错误码，站点错误文档可能已经完成响应。
  op_ret = error_handler(op_ret, &error_content, y);
  // 返回零表示无需再次发头或发送正文。
  if (! op_ret) {
    /* The error handler has taken care of the error. */
    return 0;
  }

  bufferlist error_bl;
  // 将剩余错误内容交给统一输出路径，是否写正文仍受状态限制。
  error_bl.append(error_content);
  return send_response_data(error_bl, 0, error_bl.length());
}

// 首块生成响应头，后续块仅发送调用方指定的缓冲区间。
int RGWGetObj_ObjStore_SWIFT::send_response_data(bufferlist& bl,
                                                 const off_t bl_ofs,
                                                 const off_t bl_len)
{
  string content_type;

  // 已发头的流不能再改状态或重复输出元数据。
  if (sent_header) {
    goto send_data;
  }

  // 错误文档按自定义状态发头，正文仍由下方的数据开关和操作结果控制。
  if (custom_http_ret) {
    set_req_state_err(s, 0);
    dump_errno(s, custom_http_ret);
  } else {
    // 只有成功的范围读取才转换为部分内容状态。
    set_req_state_err(s, (partial_content && !op_ret) ? STATUS_PARTIAL_CONTENT
		    : op_ret);
    dump_errno(s);

    // 普通错误由结束响应头的路径处理，不发送对象内容。
    if (s->is_err()) {
      end_header(s, this);
      return 0;
    }
  }

  // 请求带范围时报告对象内的起止偏移和对象总大小。
  if (range_str) {
    dump_range(s, ofs, end, s->obj_size);
  }

  // 写入长度和对象属性之前再次排除错误状态。
  if (s->is_err()) {
    end_header(s, this);
    return 0;
  }

  // 响应长度取本次要返回的总字节数，可能小于完整对象。
  dump_content_length(s, total_len);
  dump_last_modified(s, lastmod);
  dump_header(s, "X-Timestamp", utime_t(lastmod));
  // 静态大对象另带协议标记头。
  if (is_slo) {
    dump_header(s, "X-Static-Large-Object", "True");
  }

  // 成功时才输出实体标签和对象元数据。
  if (! op_ret) {
    // 优先使用组合对象标签，缺省时查找已存属性。
    if (! lo_etag.empty()) {
      dump_etag(s, lo_etag, true /* quoted */);
    } else {
      auto iter = attrs.find(RGW_ATTR_ETAG);
      // 未保存标签时不生成空标签头。
      if (iter != attrs.end()) {
        dump_etag(s, iter->second.to_str());
      }
    }

    // 分别取得结束响应头所需的媒体类型和其他对象头。
    get_contype_from_attrs(attrs, content_type);
    dump_object_metadata(this, s, attrs);
  }

  // 无类型时使用二进制默认值，随后标记响应头已发。
  end_header(s, this, !content_type.empty() ? content_type.c_str()
	     : "binary/octet-stream");

  sent_header = true;

send_data:
  // HEAD 与失败请求都不写数据块。
  if (get_data && !op_ret) {
    // 偏移相对于本次缓冲区，长度按字节计，写出失败交还上层。
    const auto r = dump_body(s, bl.c_str() + bl_ofs, bl_len);
    if (r < 0) {
      return r;
    }
  }
  // 正常完成本次输出后刷新并重置格式化器。
  rgw_flush_formatter_and_reset(s, s->formatter);

  return 0;
}

// 将跨域预检结果映射为拒绝响应或允许访问的头部。
void RGWOptionsCORS_ObjStore_SWIFT::send_response()
{
  string hdrs, exp_hdrs;
  // 未取得缓存时长前保留无效哨兵值。
  uint32_t max_age = CORS_MAX_AGE_INVALID;
  /*EACCES means, there is no CORS registered yet for the bucket
   *ENOENT means, there is no match of the Origin in the list of CORSRule
   */
  // 来源未匹配规则与未配置跨域策略统一按拒绝处理。
  if (op_ret == -ENOENT)
    op_ret = -EACCES;
  // 失败立即结束响应，不能附加允许访问的头。
  if (op_ret < 0) {
    set_req_state_err(s, op_ret);
    dump_errno(s);
    end_header(s, NULL);
    return;
  }
  // 从匹配规则取得允许头、暴露头及缓存时长。
  get_response_params(hdrs, exp_hdrs, &max_age);
  dump_errno(s);
  // 将请求来源和方法与规则结果一起写出。
  dump_access_control(s, origin, req_meth, hdrs.c_str(), exp_hdrs.c_str(),
		      max_age);
  end_header(s, NULL);
}

// 从请求正文按行取出一批账户内路径，交给通用删除循环。
int RGWBulkDelete_ObjStore_SWIFT::get_data(
  list<RGWBulkDelete::acct_path_t>& items, bool * const is_truncated)
{
  // 单行缓冲共 2048 字节，还需容纳字符串终止符。
  constexpr size_t MAX_LINE_SIZE = 2048;

  // 用配置的块大小把客户端输入适配为按行读取的流。
  RGWClientIOStreamBuf ciosb(static_cast<RGWRestfulIO&>(*(s->cio)),
			     size_t(s->cct->_conf->rgw_max_chunk_size));
  istream cioin(&ciosb);

  char buf[MAX_LINE_SIZE];
  // 每次成功读到一行才尝试生成删除项。
  while (cioin.getline(buf, sizeof(buf))) {
    string path_str(buf);

    ldpp_dout(this, 20) << "extracted Bulk Delete entry: " << path_str << dendl;

    RGWBulkDelete::acct_path_t path;

    /* We need to skip all slashes at the beginning in order to preserve
     * compliance with Swift. */
    // 跳过所有前导斜杠，空行和全斜杠行不计入批次。
    const size_t start_pos = path_str.find_first_not_of('/');

    if (string::npos != start_pos) {
      /* Separator is the first slash after the leading ones. */
      // 先按原始斜杠切分再解码，避免把转义字符误当作分隔符。
      const size_t sep_pos = path_str.find('/', start_pos);

      // 有分隔符时分别解码桶名和剩余对象键。
      if (string::npos != sep_pos) {
        path.bucket_name = url_decode(path_str.substr(start_pos,
                                                      sep_pos - start_pos));
        path.obj_key = url_decode(path_str.substr(sep_pos + 1));
      } else {
        /* It's guaranteed here that bucket name is at least one character
         * long and is different than slash. */
        // 没有分隔符时只填写桶名，表示容器级删除。
        path.bucket_name = url_decode(path_str.substr(start_pos));
      }

      // 将解析出的路径按输入顺序追加到本批。
      items.push_back(path);
    }

    // 达到批次上限就要求调用方再次取数据，未预读下一条。
    if (items.size() == MAX_CHUNK_ENTRIES) {
      *is_truncated = true;
      return 0;
    }
  }

  // 按行读取停止后不再续批，这里未区分流尾与超长行导致的失败。
  *is_truncated = false;
  return 0;
}

// 用外层操作状态和删除器累计的逐项结果组成响应。
void RGWBulkDelete_ObjStore_SWIFT::send_response()
{
  // 外层先按操作结果发头，正文采用分块传输。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this /* RGWOp */, nullptr /* contype */,
             CHUNKED_TRANSFER_ENCODING);

  // 取出跨批累计的删除数、缺失数和失败路径。
  bulkdelete_respond(deleter->get_num_deleted(),
                     deleter->get_num_unfound(),
                     deleter->get_failures(),
                     s->prot_flags,
                     *s->formatter);
  // 刷出汇总正文并重置格式化器。
  rgw_flush_formatter_and_reset(s, s->formatter);
}


// 把客户端请求体包装为归档解析器独占的顺序输入流。
std::unique_ptr<RGWBulkUploadOp::StreamGetter>
RGWBulkUploadOp_ObjStore_SWIFT::create_stream()
{
  // 读取器按归档要求提供限长读取和定长读取两种接口。
  class SwiftStreamGetter : public StreamGetter {
    // 借用上传操作作为日志上下文。
    const DoutPrefixProvider* dpp;
    // 请求声明的总字节数限定该流的读取范围。
    const size_t conlen;
    // 从流起点累计读取的字节数，跨多次调用保留。
    size_t curpos;
    // 借用请求状态访问连接和上传配置。
    req_state* const s;

  public:
    // 新归档从零偏移开始，读取器由通用上传操作持有。
    SwiftStreamGetter(const DoutPrefixProvider* dpp, req_state* const s, const size_t conlen)
      : dpp(dpp),
        conlen(conlen),
        curpos(0),
        s(s) {
    }

    // 最多读取调用方所需的字节数，允许短读。
    ssize_t get_at_most(size_t want, ceph::bufferlist& dst) override {
      /* maximum requested by a caller */
      /* data provided by client */
      /* RadosGW's limit. */
      const size_t max_chunk_size = \
        static_cast<size_t>(s->cct->_conf->rgw_max_chunk_size);
      // 请求量、正文剩余量和单块上限共同决定本轮大小。
      const size_t max_to_read = std::min({ want, conlen - curpos, max_chunk_size });

      ldpp_dout(dpp, 20) << "bulk_upload: get_at_most max_to_read="
                        << max_to_read
                        << ", dst.c_str()=" << reinterpret_cast<intptr_t>(dst.c_str()) << dendl;

      // 为本轮分配缓冲区，再从客户端接收数据。
      bufferptr bp(max_to_read);
      const auto read_len = recv_body(s, bp.c_str(), max_to_read);
      // 这里先按读取结果追加缓冲，负值检查位于追加之后。
      dst.append(bp, 0, read_len);
      //const auto read_len = recv_body(s, dst.c_str(), max_to_read);
      // 读取出错时返回错误，位置计数不推进。
      if (read_len < 0) {
        return read_len;
      }

      // 按实际读取量前移，累计量超过上传上限才报告过大。
      curpos += read_len;
      return curpos > s->cct->_conf->rgw_max_put_size ? -ERR_TOO_LARGE
                                                      : read_len;
    }

    // 归档头等定长结构要求本次读取恰好满足请求。
    ssize_t get_exactly(size_t want, ceph::bufferlist& dst) override {
      ldpp_dout(dpp, 20) << "bulk_upload: get_exactly want=" << want << dendl;

      /* FIXME: do this in a loop. */
      // 当前只调用一次限长读取，不循环拼接短读。
      const auto ret = get_at_most(want, dst);
      ldpp_dout(dpp, 20) << "bulk_upload: get_exactly ret=" << ret << dendl;
      // 底层错误原样返回，非负但不足的结果视为无效输入。
      if (ret < 0) {
        return ret;
      } else if (static_cast<size_t>(ret) != want) {
        return -EINVAL;
      } else {
        return want;
      }
    }
  };

  // 缺少声明长度时记录参数错误，空指针使归档执行循环退出。
  if (! s->length) {
    op_ret = -EINVAL;
    return nullptr;
  } else {
    ldpp_dout(this, 20) << "bulk upload: create_stream for length="
                      << s->length << dendl;

    // 从请求长度构造独立流实例，所有权随智能指针移交。
    const size_t conlen = atoll(s->length);
    return std::unique_ptr<SwiftStreamGetter>(new SwiftStreamGetter(this, s, conlen));
  }
}

// 批量上传将外层操作状态和归档内各文件的创建结果分别返回。
void RGWBulkUploadOp_ObjStore_SWIFT::send_response()
{
  // 先结束分块响应头，后续汇总不会改写外层状态。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this /* RGWOp */, nullptr /* contype */,
             CHUNKED_TRANSFER_ENCODING);
  // 清空之前的格式化内容，再构造归档结果。
  rgw_flush_formatter_and_reset(s, s->formatter);

  s->formatter->open_object_section("delete");

  std::string resp_status;
  std::string resp_body;

  // 有失败项时依据末项和终止错误集合选择正文状态。
  if (! failures.empty()) {
    rgw_err err;

    const auto last_err = { failures.back().err };
    // 在仅含末项错误的序列中查找连续的 -EACCES 和 -EPERM，长度不足使条件恒假。
    if (boost::algorithm::contains(last_err, terminal_errors)) {
      /* The terminal errors are affecting the status of the whole upload. */
      set_req_state_err(err, failures.back().err, s->prot_flags);
    } else {
      // 未命中终止序列就报告通用无效请求，逐项原因仍保留。
      set_req_state_err(err, ERR_INVALID_REQUEST, s->prot_flags);
    }

    dump_errno(err, resp_status);
  // 既无创建也无失败说明没有可报告的有效文件，正文标为错误。
  } else if (0 == num_created && failures.empty()) {
    /* Nothing created, nothing failed. This means the archive contained no
     * entity we could understand (regular file or directory). We need to
     * send 400 Bad Request to an HTTP client in the internal status field. */
    dump_errno(400, resp_status);
    resp_body = "Invalid Tar File: No Valid Files";
  } else {
    /* 200 OK */
    // 存在创建且无失败时实际写入正文的状态为 201。
    dump_errno(201, resp_status);
  }

  // 正文同时保留成功计数和整体状态，便于识别部分完成。
  encode_json("Number Files Created", num_created, s->formatter);
  encode_json("Response Body", resp_body, s->formatter);
  encode_json("Response Status", resp_status, s->formatter);

  s->formatter->open_array_section("Errors");
  // 逐个保留失败路径及其独立的 Swift 状态。
  for (const auto& fail_desc : failures) {
    s->formatter->open_array_section("object");

    encode_json("Name", fail_desc.path, s->formatter);

    rgw_err err;
    // 使用局部错误对象，避免单项结果改变请求级状态。
    set_req_state_err(err, fail_desc.err, s->prot_flags);
    std::string status;
    dump_errno(err, status);
    encode_json("Status", status, s->formatter);

    s->formatter->close_section();
  }
  s->formatter->close_section();

  s->formatter->close_section();
  // 完整写出汇总及明细后清空格式化缓存。
  rgw_flush_formatter_and_reset(s, s->formatter);
}


// 独立跨域策略入口按 XML 返回配置的策略片段。
void RGWGetCrossDomainPolicy_ObjStore_SWIFT::send_response()
{
  set_req_state_err(s, op_ret);
  dump_errno(s);
  // 明确使用 XML 媒体类型，不依赖处理器默认的格式化器。
  end_header(s, this, "application/xml");

  std::stringstream ss;

  ss << R"(<?xml version="1.0"?>)" << "\n"
     << R"(<!DOCTYPE cross-domain-policy SYSTEM )"
     << R"("http://www.adobe.com/xml/dtds/cross-domain-policy.dtd" >)" << "\n"
     << R"(<cross-domain-policy>)" << "\n"
     << g_conf()->rgw_cross_domain_policy << "\n"
     << R"(</cross-domain-policy>)";

  // 把已包裹根元素的策略作为完整正文发送。
  dump_body(s, ss.str());
}

void RGWGetHealthCheck_ObjStore_SWIFT::send_response()
{
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, "application/xml");

  if (op_ret) {
    static constexpr char DISABLED[] = "DISABLED BY FILE";
    dump_body(s, DISABLED, strlen(DISABLED));
  }
}

// 能力名称对应可见性标志和可选输出函数，当前各项均标为公开。
const vector<pair<string, RGWInfo_ObjStore_SWIFT::info>> RGWInfo_ObjStore_SWIFT::swift_info =
{
    {"bulk_delete", {false, RGWInfo_ObjStore_SWIFT::list_bulk_delete}},
    {"container_quotas", {false, nullptr}},
    {"swift", {false, RGWInfo_ObjStore_SWIFT::list_swift_data}},
    {"tempurl", { false, RGWInfo_ObjStore_SWIFT::list_tempurl_data}},
    {"slo", {false, RGWInfo_ObjStore_SWIFT::list_slo_data}},
    {"account_quotas", {false, nullptr}},
    {"staticweb", {false, nullptr}},
    {"tempauth", {false, RGWInfo_ObjStore_SWIFT::list_tempauth_data}},
};

// 按能力表生成信息查询结果，独立于容器和对象分派。
void RGWInfo_ObjStore_SWIFT::execute(optional_yield y)
{
  bool is_admin_info_enabled = false;

  // 读取管理信息所需的签名和期限参数。
  const string& swiftinfo_sig = s->info.args.get("swiftinfo_sig");
  const string& swiftinfo_expires = s->info.args.get("swiftinfo_expires");

  // 这里只判断签名非空和期限有效，没有计算或比较签名。
  if (!swiftinfo_sig.empty() &&
      !swiftinfo_expires.empty() &&
      !is_expired(swiftinfo_expires, this)) {
    is_admin_info_enabled = true;
  }

  s->formatter->open_object_section("info");

  // 顺序遍历能力表，按管理标志筛除不可见条目。
  for (const auto& pair : swift_info) {
    if(!is_admin_info_enabled && pair.second.is_admin_info)
      continue;

    // 没有输出函数的能力仍以空对象声明支持。
    if (!pair.second.list_data) {
      s->formatter->open_object_section((pair.first).c_str());
      s->formatter->close_section();
    }
    else {
      // 具体能力从当前配置和驱动读取限制及存储策略。
      pair.second.list_data(*(s->formatter), s->cct->_conf, driver);
    }
  }

  s->formatter->close_section();
}

// 将收集的能力信息随请求状态返回。
void RGWInfo_ObjStore_SWIFT::send_response()
{
  // 此入口把负结果转换成无内容状态。
  if (op_ret <  0) {
    op_ret = STATUS_NO_CONTENT;
  }
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
  // 发出完整信息对象后重置格式化器。
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 公布单请求批量删除限制，区别于内部每批读取条数。
void RGWInfo_ObjStore_SWIFT::list_bulk_delete(Formatter& formatter,
                                                const ConfigProxy& config,
                                                rgw::sal::Driver* driver)
{
  formatter.open_object_section("bulk_delete");
  formatter.dump_int("max_deletes_per_request", config->rgw_delete_multi_obj_max_num); 
  formatter.close_section();

}

// 汇总上传、列举、元数据限制与当前区域组的放置策略。
void RGWInfo_ObjStore_SWIFT::list_swift_data(Formatter& formatter,
                                              const ConfigProxy& config,
                                              rgw::sal::Driver* driver)
{
  formatter.open_object_section("swift");
  // 文件上限以字节计，容器列举上限以条目计。
  formatter.dump_int("max_file_size", config->rgw_max_put_size);
  formatter.dump_int("container_listing_limit", RGW_LIST_BUCKETS_LIMIT_MAX);

  string ceph_version(CEPH_GIT_NICE_VER);
  formatter.dump_string("version", ceph_version);

  const size_t max_attr_name_len = \
    g_conf().get_val<Option::size_t>("rgw_max_attr_name_len");
  // 名称限制非零时扣除内部属性前缀，得到可用名称长度。
  if (max_attr_name_len) {
    const size_t meta_name_limit = \
      max_attr_name_len - strlen(RGW_ATTR_PREFIX RGW_AMZ_META_PREFIX);
    formatter.dump_int("max_meta_name_length", meta_name_limit);
  }

  const size_t meta_value_limit = g_conf().get_val<Option::size_t>("rgw_max_attr_size");
  // 配置值为零时不公布单个元数据值的长度上限。
  if (meta_value_limit) {
    formatter.dump_int("max_meta_value_length", meta_value_limit);
  }

  const size_t meta_num_limit = \
    g_conf().get_val<uint64_t>("rgw_max_attrs_num_in_req");
  // 同样只报告非零的单请求元数据数量限制。
  if (meta_num_limit) {
    formatter.dump_int("max_meta_count", meta_num_limit);
  }

  formatter.open_array_section("policies");
  // 从驱动所在区域组读取可供客户端选择的策略。
  const rgw::sal::ZoneGroup& zonegroup = driver->get_zone()->get_zonegroup();

  std::set<std::string> targets;
  // 先收集全部放置目标，再逐个输出名称。
  zonegroup.get_placement_target_names(targets);
  for (const auto& placement_targets : targets) {
    formatter.open_object_section("policy");
    // 仅匹配区域组默认放置名的条目标记为默认。
    if (placement_targets.compare(zonegroup.get_default_placement_name()) == 0)
      formatter.dump_bool("default", true);
    formatter.dump_string("name", placement_targets.c_str());
    formatter.close_section();
  }
  formatter.close_section();

  // 对象和容器名称上限取自请求处理器的常量。
  formatter.dump_int("max_object_name_size", RGWHandler_REST::MAX_OBJ_NAME_LEN);
  formatter.dump_bool("strict_cors_mode", true);
  formatter.dump_int("max_container_name_length", RGWHandler_REST::MAX_BUCKET_NAME_LEN);
  formatter.close_section();
}

// 对外声明临时认证支持账户访问控制列表。
void RGWInfo_ObjStore_SWIFT::list_tempauth_data(Formatter& formatter,
                                                 const ConfigProxy& config,
                                                 rgw::sal::Driver* driver)
{
  formatter.open_object_section("tempauth");
  formatter.dump_bool("account_acls", true);
  formatter.close_section();
}
// 列出临时链接支持的方法，具体请求仍需独立认证。
void RGWInfo_ObjStore_SWIFT::list_tempurl_data(Formatter& formatter,
                                                const ConfigProxy& config,
                                                rgw::sal::Driver* driver)
{
  formatter.open_object_section("tempurl");
  formatter.open_array_section("methods");
  formatter.dump_string("methodname", "GET");
  formatter.dump_string("methodname", "HEAD");
  formatter.dump_string("methodname", "PUT");
  formatter.dump_string("methodname", "POST");
  formatter.dump_string("methodname", "DELETE");
  formatter.close_section();
  formatter.close_section();
}

// 公布静态大对象写入清单时检查的最大分段数。
void RGWInfo_ObjStore_SWIFT::list_slo_data(Formatter& formatter,
                                            const ConfigProxy& config,
                                            rgw::sal::Driver* driver)
{
  formatter.open_object_section("slo");
  formatter.dump_int("max_manifest_segments", config->rgw_max_slo_entries);
  formatter.close_section();
}

// 判断能力查询中的期限是否已经失效。
bool RGWInfo_ObjStore_SWIFT::is_expired(const std::string& expires, const DoutPrefixProvider *dpp)
{
  string err;
  const utime_t now = ceph_clock_now();
  // 按十进制解析后转成无符号纪元秒数。
  const uint64_t expiration = (uint64_t)strict_strtoll(expires.c_str(),
                                                       10, &err);
  // 解析错误按过期处理，不能开启管理信息。
  if (!err.empty()) {
    ldpp_dout(dpp, 5) << "failed to parse siginfo_expires: " << err << dendl;
    return true;
  }

  // 到期秒本身也视为失效。
  if (expiration <= (uint64_t)now.sec()) {
    ldpp_dout(dpp, 5) << "siginfo expired: " << expiration << " <= " << now.sec() << dendl;
    return true;
  }

  return false;
}


// 在通用操作初始化前保存路径前缀，实际目标要等读到文件头才能确定。
void RGWFormPost::init(rgw::sal::Driver* const driver,
                       req_state* const s,
                       RGWHandler* const dialect_handler)
{
  // 容器级请求没有对象前缀，只有对象级表单需要清空原键。
  if (!rgw::sal::Object::empty(s->object)) {
    prefix = s->object->get_name();
    // 保留对象句柄供后续流程使用，避免把前缀本身当作上传目标。
    s->object->set_key(rgw_obj_key());
  }

  // 将同一请求状态交给通用表单上传操作。
  return RGWPostObj_ObjStore::init(driver, s, dialect_handler);
}

// 把表单声明的 max_file_size 转换为写入循环使用的字节上限。
std::size_t RGWFormPost::get_max_file_size() /*const*/
{
  // 未提供大小时采用与签名输入一致的零值。
  std::string max_str = get_part_str(ctrl_parts, "max_file_size", "0");

  std::string err;
  // 先按有符号十进制解析再转无符号，这里没有单独拒绝负数。
  const std::size_t max_file_size =
    static_cast<uint64_t>(strict_strtoll(max_str.c_str(), 10, &err));

  // 转换出错也返回零，调用方不会在这里得到独立的解析错误。
  if (! err.empty()) {
    ldpp_dout(this, 5) << "failed to parse FormPost's max_file_size: " << err
                     << dendl;
    return 0;
  }

  return max_file_size;
}

// 对照网关当前的整秒时间检查表单期限。
bool RGWFormPost::is_non_expired()
{
  // 缺失期限按纪元起点处理，正常时钟下会判过期。
  std::string expires = get_part_str(ctrl_parts, "expires", "0");

  std::string err;
  // 解析结果先转为无符号秒数再比较，负数并不等同于解析失败。
  const uint64_t expires_timestamp =
    static_cast<uint64_t>(strict_strtoll(expires.c_str(), 10, &err));

  // 无法转换时与超时共用拒绝路径。
  if (! err.empty()) {
    ldpp_dout(this, 5) << "failed to parse FormPost's expires: " << err << dendl;
    return false;
  }

  const utime_t now = ceph_clock_now();
  // 到期的那一秒已经不可用。
  if (std::cmp_less_equal(expires_timestamp, now.sec())) {
    ldpp_dout(this, 5) << "FormPost form expired: "
            << expires_timestamp << " <= " << now.sec() << dendl;
    return false;
  }

  return true;
}

// 从目标桶所有者取得临时密钥，任一非空密钥验证通过即可。
bool RGWFormPost::is_integral()
{
  // get_part_str 去掉字段首尾空白，各把密钥都与这份签名文本比较。
  const std::string form_signature = get_part_str(ctrl_parts, "signature");
  bool r = false;

  try {
    // 先替换请求用户，再构造后续权限检查使用的身份。
    s->user = get_owner_info(s);
    auto result = rgw::auth::transform_old_authinfo(
        this, s->yield, driver, s->user.get());
    // 身份转换失败时直接拒绝，不能仅凭找到用户继续。
    if (!result) {
      return false;
    }
    // 身份在比较签名前就写入请求，后续失败靠中止请求阻止执行。
    s->auth.identity = std::move(result).value();
  // 查桶、加载用户等异常在这里统一折叠为验签失败。
  } catch (...) {
    ldpp_dout(this, 5) << "cannot get user_info of account's owner" << dendl;
    return false;
  }

  // 逐个尝试用户记录中的密钥槽，允许轮换期间多把密钥并存。
  for (const auto& kv : s->user->get_info().temp_url_keys) {
    const int temp_url_key_num = kv.first;
    const string& temp_url_key = kv.second;

    // 空槽不参与计算，所有槽都为空时保留初始失败值。
    if (temp_url_key.empty()) {
      continue;
    }

    // 路径取 request_uri，其余四项去掉首尾空白，只有缺失的数值字段才补成文本 0。
    auto sig_helper{ RGWFormPost::SignatureHelper::get_sig_helper(form_signature) };
    sig_helper->calc(temp_url_key,
                    s->info.request_uri,
                    get_part_str(ctrl_parts, "redirect"),
                    get_part_str(ctrl_parts, "max_file_size", "0"),
                    get_part_str(ctrl_parts, "max_file_count", "0"),
                    get_part_str(ctrl_parts, "expires", "0"));

    // 无结果时的占位文本只用于日志，不参与匹配。
    const char* local_sig = sig_helper->get_signature();
    if (!local_sig) local_sig = "???";

    ldpp_dout(this, 20) << "FormPost signature [" << temp_url_key_num << "]"
                      << " (calculated): " << local_sig << dendl;

    // 比较由签名实现完成，当前密钥不匹配仍可继续下一轮。
    r = sig_helper->is_equal_to(form_signature);
    if (!r) {
      ldpp_dout(this, 5) << "FormPost's signature mismatch: "
                       << local_sig << " != " << form_signature << dendl;
    }
    // 命中后停止，避免后续不匹配覆盖成功结果。
    if (r) {
      break;
    }
  }

  return r;
}

// 先定位桶所属租户，再加载桶记录中真正持有临时密钥的用户。
auto RGWFormPost::get_owner_info(const req_state* const s) const
  -> std::unique_ptr<rgw::sal::User>
{
  /* We cannot use req_state::bucket_name because it isn't available
   * now. It will be initialized in RGWHandler_REST_SWIFT::postauth_init(). */
  // 这里取路径暂存名，常规流程在调用表单的 get_params 前已经执行过 postauth_init。
  const string& bucket_name = s->init_state.url_bucket;

  std::unique_ptr<rgw::sal::User> user;
  std::string bucket_tenant;

  /* TempURL in Formpost only requires that bucket name is specified. */
  // 缺少容器就无法确定该用谁的密钥。
  if (bucket_name.empty()) {
    throw -EPERM;
  }

  // URL 账户用于确定查桶的租户，缺省时保留空租户。
  if (!s->account_name.empty()) {
    RGWUserInfo uinfo;
    bool found = false;

    const rgw_user uid(s->account_name);
    // 未显式指定租户时先尝试租户名与用户标识相同的记录。
    if (uid.tenant.empty()) {
      const rgw_user tenanted_uid(uid.id, uid.id);
      user = driver->get_user(tenanted_uid);

      // 只有加载成功才跳过原始用户标识的查找。
      if (user->load_user(s, s->yield) >= 0) {
        /* Succeeded. */
        found = true;
      }
    }

    // 显式租户或首次加载失败时按原标识再查。
    if (!found) {
      user = driver->get_user(uid);
      // 查不到路径账户就不能可靠定位目标桶。
      if (user->load_user(s, s->yield) < 0) {
	throw -EPERM;
      }
    }

    // 从加载的用户记录提取租户，后面仍要独立查桶所有者。
    bucket_tenant = user->get_tenant();
  }

  /* Need to get user info of bucket owner. */
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 用租户和容器名加载桶元数据，沿用请求的协程上下文。
  int ret = driver->load_bucket(s, rgw_bucket(bucket_tenant, bucket_name),
                                &bucket, s->yield);
  // 将存储错误抛给外层验签逻辑统一处理。
  if (ret < 0) {
    throw ret;
  }

  const rgw_owner& owner = bucket->get_owner();
  // 所有者是联合类型，只有用户类型提供这里需要的临时密钥。
  const rgw_user* uid = std::get_if<rgw_user>(&owner);
  if (!uid) {
    ldpp_dout(this, 20) << "bucket " << *bucket <<  " is not owned by a user "
        "so has no temp url keys" << dendl;
    throw -EPERM;
  }

  ldpp_dout(this, 20) << "temp url user (bucket owner): " << *uid << dendl;

  // 重新按桶所有者取用户，不能沿用用于解析租户的账户。
  user = driver->get_user(*uid);
  // 用户句柄还未包含完整记录，加载失败则拒绝。
  if (user->load_user(s, s->yield) < 0) {
    throw -EPERM;
  }

  // 把已加载用户的所有权交给请求状态。
  return user;
}

// RGWPostObj::init_processing 在读取权限信息后解析表单，此时尚未校验写权限。
int RGWFormPost::get_params(optional_yield y)
{
  /* The parentt class extracts boundary info from the Content-Type. */
  // 基类按需先发 100 Continue，再区分大小写复核媒体类型并解析边界。
  int ret = RGWPostObj_ObjStore::get_params(y);
  if (ret < 0) {
    return ret;
  }

  // 默认策略取此时的请求所有者，后面的验签会另行设置用户和身份。
  policy.create_default(s->owner.id, s->owner.display_name);

  /* Let's start parsing the HTTP body by parsing each form part step-
   * by-step till encountering the first part with file data. */
  // 每轮读取一个分段头，到首个文件时把正文留给执行阶段。
  do {
    struct post_form_part part;
    ret = read_form_part_header(&part, stream_done);
    // 分段头读取错误原样交给提前回包路径。
    if (ret < 0) {
      return ret;
    }

    if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
      ldpp_dout(this, 20) << "read part header -- part.name="
                        << part.name << dendl;

      for (const auto& pair : part.fields) {
        ldpp_dout(this, 20) << "field.name=" << pair.first << dendl;
        ldpp_dout(this, 20) << "field.val=" << pair.second.val << dendl;
        ldpp_dout(this, 20) << "field.params:" << dendl;

        for (const auto& param_pair : pair.second.params) {
          ldpp_dout(this, 20) << " " << param_pair.first
                            << " -> " << param_pair.second << dendl;
        }
      }
    }

    // 需要分段内容时已经遇到流尾，按表单结构错误退出。
    if (stream_done) {
      /* Unexpected here. */
      err_msg = "Malformed request";
      return -EINVAL;
    }

    const auto field_iter = part.fields.find("Content-Disposition");
    // 首个文件只要求存在文件名参数，这里没有检查其值是否为空。
    if (std::end(part.fields) != field_iter &&
        std::end(field_iter->second.params) != field_iter->second.params.find("filename")) {
      /* First data part ahead. */
      // 保存头部供文件名与内容类型查询，文件数据仍在输入流中。
      current_data_part = std::move(part);

      /* Stop the iteration. We can assume that all control parts have been
       * already parsed. The rest of HTTP body should contain data parts
       * only. They will be picked up by ::get_data(). */
      break;
    } else {
      /* Control part ahead. Receive, parse and driver for later usage. */
      bool boundary;
      // 每个控制字段最多按一个配置块读取，必须同时找到分隔符。
      ret = read_data(part.data, s->cct->_conf->rgw_max_chunk_size,
                      boundary, stream_done);
      // 底层读取失败保留原错误码，缺少边界则报告参数无效。
      if (ret < 0) {
        return ret;
      } else if (! boundary) {
        err_msg = "Couldn't find boundary";
        return -EINVAL;
      }

      // 按字段名保存内容，首个文件之前同名的后项覆盖前项。
      ctrl_parts[part.name] = std::move(part);
    }
  } while (! stream_done);

  // 允许空文件，通用循环按累计偏移 ofs 检查上限，切换文件时没有将它归零。
  min_len = 0;
  max_len = get_max_file_size();

  // 只有控制字段而没有文件时不进入写入阶段。
  if (! current_data_part) {
    err_msg = "FormPost: no files to process";
    return -EINVAL;
  }

  // 先排除到期表单，省去查桶和逐把验证密钥。
  if (! is_non_expired()) {
    err_msg = "FormPost: Form Expired";
    return -EPERM;
  }

  // 所有密钥都未匹配或用户加载失败时返回同一权限错误。
  if (! is_integral()) {
    err_msg = "FormPost: Invalid Signature";
    return -EPERM;
  }

  // 返回后基类先校验整个请求的声明长度，稍后才检查 s3PutObject 权限。
  return 0;
}

// 用请求路径中的前缀和当前文件名构造对象键。
std::string RGWFormPost::get_current_filename() const
{
  try {
    const auto& field = current_data_part->fields.at("Content-Disposition");
    const auto iter = field.params.find("filename");

    // 只做字符串拼接，前缀末尾不会自动补斜杠。
    if (std::end(field.params) != iter) {
      return prefix + iter->second;
    }
  } catch (std::out_of_range&) {
    /* NOP */;
  }

  // 缺少处置头或文件名参数时只返回前缀。
  return prefix;
}

// 从当前文件段取媒体类型，避免沿用整个表单的类型。
std::string RGWFormPost::get_current_content_type() const
{
  try {
    const auto& field = current_data_part->fields.at("Content-Type");
    return field.val;
  } catch (std::out_of_range&) {
    /* NOP */;
  }

  // 未提供分段类型时返回空字符串。
  return std::string();
}

// 当前文件写入器完成后才探测下一段，通知发布失败只记日志，仍会检查下一文件。
bool RGWFormPost::is_next_file_to_upload()
{
  // 读到最终边界后不再从连接取头部。
  if (! stream_done) {
    /* We have at least one additional part in the body. */
    struct post_form_part part;
    // 读取下一段时同时更新整份表单的结束标志。
    int r = read_form_part_header(&part, stream_done);
    // 读头失败与没有下一文件都返回假，不把本次错误写入 op_ret，也不重试。
    if (r < 0) {
      return false;
    }

    const auto field_iter = part.fields.find("Content-Disposition");
    if (std::end(part.fields) != field_iter) {
      const auto& params = field_iter->second.params;
      const auto& filename_iter = params.find("filename");

      // 后续文件要求文件名非空，满足时才替换当前分段。
      if (std::end(params) != filename_iter && ! filename_iter->second.empty()) {
        current_data_part = std::move(part);
        return true;
      }
    }
  }

  // 没有合格的下一段就结束上传，已完成的文件不会在此撤销。
  return false;
}

// 每次给写入循环提供当前文件的一块数据。
int RGWFormPost::get_data(ceph::bufferlist& bl, bool& again)
{
  bool boundary;

  // 同时探测本文件边界与整份表单的终止边界。
  int r = read_data(bl, s->cct->_conf->rgw_max_chunk_size,
                    boundary, stream_done);
  // 负值作为读取错误传播，不能当作文件长度。
  if (r < 0) {
    return r;
  }

  /* Tell RGWPostObj::execute(optional_yield y) that it has some data to put. */
  // 遇到文件边界只停止当前文件，最后一块仍可含有效字节。
  again = !boundary;

  return bl.length();
}

// override error_handler() to map error messages from abort_early(), which
// doesn't end up calling our send_response()
// 提前终止时把表单错误正文交给通用错误响应流程。
int RGWFormPost::error_handler(int err_no, std::string *error_content, optional_yield y)
{
  // 仅有具体消息时才覆盖正文，原错误码继续决定状态。
  if (!err_msg.empty()) {
    *error_content = err_msg;
  }
  // 保留非零错误码，让通用回包路径按消息字节数发送正文。
  return err_no;
}

// 正常完成回调依据控制字段决定是否发出重定向。
void RGWFormPost::send_response()
{
  std::string redirect = get_part_str(ctrl_parts, "redirect");
  // 只要地址非空就覆盖当前操作结果，此处分支未检查写入是否成功。
  if (! redirect.empty()) {
    op_ret = STATUS_REDIRECT;
  }

  // 先映射状态，再把表单消息放入请求错误字段。
  set_req_state_err(s, op_ret);
  s->err.err_code = err_msg;
  dump_errno(s);
  // 有重定向目标时在结束响应头前写出地址。
  if (! redirect.empty()) {
    dump_redirect(s, redirect);
  }
  end_header(s, this);
}

// 操作分派只检查媒体类型和边界参数，尚未读取或验证表单。
bool RGWFormPost::is_formpost_req(req_state* const s)
{
  std::string content_type;
  std::map<std::string, std::string> params;

  // 拆开媒体类型和参数，避免把带参数的整个头值直接比较。
  parse_boundary_params(s->info.env->get("CONTENT_TYPE", ""),
                        content_type, params);

  // 分派忽略媒体类型大小写且只检查边界键，命中后仍可能被基类的精确比较拒绝。
  return boost::algorithm::iequals(content_type, "multipart/form-data") &&
         params.count("boundary") > 0;
}


// 账户 GET 列出可见容器。
RGWOp *RGWHandler_REST_Service_SWIFT::op_get()
{
  return new RGWListBuckets_ObjStore_SWIFT;
}

// 账户 HEAD 只返回账户统计及元数据。
RGWOp *RGWHandler_REST_Service_SWIFT::op_head()
{
  return new RGWStatAccount_ObjStore_SWIFT;
}

// 账户 PUT 仅支持将归档展开到其包含的容器。
RGWOp *RGWHandler_REST_Service_SWIFT::op_put()
{
  // 查询参数存在即选择批量上传，此处不判断参数值。
  if (s->info.args.exists("extract-archive")) {
    return new RGWBulkUploadOp_ObjStore_SWIFT;
  }
  // 无匹配操作时由请求框架报告方法不允许。
  return nullptr;
}

// 账户 POST 在批量删除和账户元数据更新之间选择。
RGWOp *RGWHandler_REST_Service_SWIFT::op_post()
{
  // 批量删除标志优先于普通元数据写入。
  if (s->info.args.exists("bulk-delete")) {
    return new RGWBulkDelete_ObjStore_SWIFT;
  }
  return new RGWPutMetadataAccount_ObjStore_SWIFT;
}

// 账户 DELETE 只接受批量路径列表。
RGWOp *RGWHandler_REST_Service_SWIFT::op_delete()
{
  if (s->info.args.exists("bulk-delete")) {
    return new RGWBulkDelete_ObjStore_SWIFT;
  }
  // 缺少批量标志时不提供删除整个账户的操作。
  return NULL;
}

// 借用当前请求读取错误文档，保留原请求的 HTTP 状态。
int RGWSwiftWebsiteHandler::serve_errordoc(const int http_ret,
                                           const std::string error_doc,
					   optional_yield y)
{
  /* Try to throw it all away. */
  // 丢弃格式化器中尚未发出的内容，为替代正文腾出空间。
  s->formatter->reset();

  // 临时读操作只在本次错误处理期间存活。
  class RGWGetErrorPage : public RGWGetObj_ObjStore_SWIFT {
  public:
    RGWGetErrorPage(rgw::sal::Driver* const driver,
                    RGWHandler_REST* const handler,
                    req_state* const s,
                    const int http_ret) {
      /* Calling a virtual from the base class is safe as the subobject should
       * be properly initialized and we haven't overridden the init method. */
      // 绑定原处理器和请求状态，强制读取错误文档正文。
      init(driver, s, handler);
      set_get_data(true);
      // 文档读取成功时仍向客户端报告原错误状态。
      set_custom_http_response(http_ret);
    }

    // 截住错误文档自身的错误，避免递归请求另一份错误文档。
    int error_handler(const int err_no,
                      std::string* const error_content, optional_yield y) override {
      /* Enforce that any error generated while getting the error page will
       * not be send to a client. This allows us to recover from the double
       * fault situation by sending the original message. */
      return 0;
    }
  } get_errpage_op(driver, handler, s, http_ret);

  /* This is okay.  It's an error, so nothing will run after this, and it can be
   * called by abort_early(), which can be called before s->object or s->bucket
   * are set up. */
  // 错误对象名由十进制状态码和配置的后缀拼成。
  s->object_key = std::to_string(http_ret) + error_doc;
  // 已有桶时直接取得绑定桶的句柄，否则先由驱动创建。
  if (!rgw::sal::Bucket::empty(s->bucket.get())) {
    s->object = s->bucket->get_object(s->object_key);
  } else {
    s->object = driver->get_object(s->object_key);
  }

  // 将栈上的读操作借给子请求，调用结束后不再持有它。
  RGWOp* newop = &get_errpage_op;
  RGWRequest req(0);
  // 跳过再次改派但仍要校验权限，返回零只说明分派走完，未检查读操作的 op_ret。
  return rgw_process_authenticated(handler, newop, &req, s, y, driver, true);
}

// 仅在可以读取站点配置时尝试接管通用错误响应。
int RGWSwiftWebsiteHandler::error_handler(const int err_no,
                                          std::string* const error_content,
					  optional_yield y)
{
  // 早期失败可能尚未取得桶，此时保留原错误码。
  if (!s->bucket.get()) {
    /* No bucket, default no-op handler */
    return err_no;
  }

  const auto& ws_conf = s->bucket->get_info().website_conf;

  // 方法、身份和错误文档配置同时满足才替换正文。
  if (can_be_website_req() && ! ws_conf.error_doc.empty()) {
    // 先将内部错误映射为 HTTP 状态，用它定位错误对象。
    set_req_state_err(s, err_no);
    // 返回子请求结果，零表示外层无需再发送默认错误。
    return serve_errordoc(s->err.http_ret, ws_conf.error_doc, y);
  }

  /* Let's go to the default, no-op handler. */
  return err_no;
}

// 只有显式的真值才启用强制站点模式。
bool RGWSwiftWebsiteHandler::is_web_mode() const
{
  const std::string_view webmode = s->info.env->get("HTTP_X_WEB_MODE", "");
  return boost::algorithm::iequals(webmode, "true");
}

// 判断请求是否允许站点改派，这一步不授予对象读取权限。
bool RGWSwiftWebsiteHandler::can_be_website_req() const
{
  /* Static website works only with the GET or HEAD method. Nothing more. */
  static const std::set<std::string_view> ws_methods = { "GET", "HEAD" };
  // 先排除写入等方法，避免后续匿名判断改变写请求。
  if (ws_methods.count(s->info.method) == 0) {
    return false;
  }

  /* We also need to handle early failures from the auth system. In such cases
   * req_state::auth.identity may be empty. Let's treat that the same way as
   * the anonymous access. */
  // 认证过早失败时允许进入站点错误处理，不解引用空身份。
  if (! s->auth.identity) {
    return true;
  }

  /* Swift serves websites only for anonymous requests unless client explicitly
   * requested this behaviour by supplying X-Web-Mode HTTP header set to true. */
  // 已认证的非匿名请求还需显式请求站点模式。
  if (s->auth.identity->is_anonymous() || is_web_mode()) {
    return true;
  }

  return false;
}

// 为缺少末尾斜杠的目录路径创建独立重定向操作。
RGWOp* RGWSwiftWebsiteHandler::get_ws_redirect_op()
{
  class RGWMovedPermanently: public RGWOp {
    // 保存补全后的地址，直到完成回调写入响应头。
    const std::string location;
  public:
    explicit RGWMovedPermanently(const std::string& location)
      : location(location) {
    }

    // 重定向操作本身不读取目标对象，权限钩子直接通过。
    int verify_permission(optional_yield) override {
      return 0;
    }

    // 执行阶段只记录永久重定向，回包留给完成阶段。
    void execute(optional_yield) override {
      op_ret = -ERR_PERMANENT_REDIRECT;
      return;
    }

    // 将永久重定向映射为零长度响应并附上新地址。
    void send_response() override {
      set_req_state_err(s, op_ret);
      dump_errno(s);
      dump_content_length(s, 0);
      dump_redirect(s, location);
      end_header(s, this);
    }

    const char* name() const override {
      return "RGWMovedPermanently";
    }
  };

  // 在原始 URI 后补斜杠，保留原有路径编码。
  return new RGWMovedPermanently(s->info.request_uri + '/');
}

// 将目录请求转换为同一桶内的索引对象读取。
RGWOp* RGWSwiftWebsiteHandler::get_ws_index_op()
{
  /* Retarget to get obj on requested index file. */
  // 子目录保留原前缀，桶根直接使用索引名。
  if (! s->object->empty()) {
    s->object->set_name(s->object->get_name() +
                s->bucket->get_info().website_conf.get_index_doc());
  } else {
    s->object->set_name(s->bucket->get_info().website_conf.get_index_doc());
  }
  // 将改名后的对象绑定到已加载的桶，后续按对象读取权限。
  s->object->set_bucket(s->bucket.get());

  auto getop = new RGWGetObj_ObjStore_SWIFT;
  // 保留原请求方法的正文语义，HEAD 只取响应头。
  getop->set_get_data(boost::algorithm::equals("GET", s->info.method));

  return getop;
}

// 将对象路径转为容器列表前缀，让通用列表操作执行查询。
RGWOp* RGWSwiftWebsiteHandler::get_ws_listing_op()
{
  class RGWWebsiteListing : public RGWListBucket_ObjStore_SWIFT {
    // 原对象键随后会被清空，列表操作需要独立保存目录前缀。
    const std::string prefix_override;

    // 固定使用当前目录、默认条数和斜杠分隔符查询一层。
    int get_params(optional_yield) override {
      prefix = prefix_override;
      max = default_max;
      delimiter = "/";
      return 0;
    }

    void send_response() override {
      /* Generate the header now. */
      set_req_state_err(s, op_ret);
      dump_errno(s);
      dump_container_metadata(s, stats, quota.bucket_quota,
                              s->bucket->get_info().website_conf);
      end_header(s, this, "text/html");
      if (op_ret < 0) {
        return;
      }

      /* Now it's the time to start generating HTML bucket listing.
       * All the crazy stuff with crafting tags will be delegated to
       * RGWSwiftWebsiteListingFormatter. */
      std::stringstream ss;
      RGWSwiftWebsiteListingFormatter htmler(ss, prefix);

      const auto& ws_conf = s->bucket->get_info().website_conf;
      htmler.generate_header(s->decoded_uri,
                             ws_conf.listing_css_doc);

      for (const auto& pair : common_prefixes) {
        std::string subdir_name = pair.first;
        if (! subdir_name.empty()) {
          /* To be compliant with Swift we need to remove the trailing
           * slash. */
          subdir_name.pop_back();
        }

        htmler.dump_subdir(subdir_name);
      }

      for (const rgw_bucket_dir_entry& obj : objs) {
        if (! common_prefixes.count(obj.key.name + '/')) {
          htmler.dump_object(obj);
        }
      }

      htmler.generate_footer();
      dump_body(s, ss.str());
    }
  public:
    /* Taking prefix_override by value to leverage std::string r-value ref
     * ctor and thus avoid extra memory copying/increasing ref counter. */
    explicit RGWWebsiteListing(std::string prefix_override)
      : prefix_override(std::move(prefix_override)) {
    }
  };

  // 先保存路径再清空对象键，使后续权限读取针对容器。
  std::string prefix = s->object->get_name();
  s->object->set_key(rgw_obj_key());

  // 将前缀移交给替代操作，避免引用被改写的请求字段。
  return new RGWWebsiteListing(std::move(prefix));
}

// 只有类型和大小都符合目录标记的对象才触发子目录改派。
bool RGWSwiftWebsiteHandler::is_web_dir() const
{
  // 先解码对象名，再去掉用于访问目录的末尾斜杠。
  std::string subdir_name = url_decode(s->object->get_name());

  /* Remove character from the subdir name if it is "/". */
  // 空路径和仅含一个斜杠的路径均没有可查询的标记名。
  if (subdir_name.empty()) {
    return false;
  } else if (subdir_name.back() == '/') {
    subdir_name.pop_back();
    if (subdir_name.empty()) {
      return false;
    }
  }

  // 使用单独的对象句柄探测，保留原请求对象供后续改派。
  std::unique_ptr<rgw::sal::Object> obj = s->bucket->get_object(rgw_obj_key(std::move(subdir_name)));

  /* First, get attrset of the object we'll try to retrieve. */
  // 为标记对象启用原子访问和数据预取。
  obj->set_atomic(true);
  obj->set_prefetch_data();

  // 状态读取失败按未识别目录处理，调用者保留原操作。
  if (obj->load_obj_state(s, s->yield, false)) {
    return false;
  }

  /* A nonexistent object cannot be a considered as a marker representing
   * the emulation of catalog in FS hierarchy. */
  // 成功加载状态也可能只得到对象不存在的记录。
  if (! obj->exists()) {
    return false;
  }

  /* Decode the content type. */
  std::string content_type;
  // 读取对象实际的媒体类型供标记匹配。
  get_contype_from_attrs(obj->get_attrs(), content_type);

  const auto& ws_conf = s->bucket->get_info().website_conf;
  // 桶未指定标记类型时才使用默认目录类型。
  const std::string subdir_marker = ws_conf.subdir_marker.empty()
                                      ? "application/directory"
                                      : ws_conf.subdir_marker;
  // 类型相同仍要求对象最多一个字节，排除较大的同类型对象。
  return subdir_marker == content_type && obj->get_size() <= 1;
}

// 在当前桶内探测传入的索引键，不在这里拼接子目录。
bool RGWSwiftWebsiteHandler::is_index_present(const std::string& index) const
{
  std::unique_ptr<rgw::sal::Object> obj = s->bucket->get_object(rgw_obj_key(index));

  // 对探测句柄设置原子访问和预取，不改动请求对象。
  obj->set_atomic(true);
  obj->set_prefetch_data();

  // 读取状态失败允许调用者继续考虑目录列表。
  if (obj->load_obj_state(s, s->yield, false)) {
    return false;
  }

  /* A nonexistent object cannot be a considered as a viable index. We will
   * try to list the bucket or - if this is impossible - return an error. */
  // 仅以存在标志决定是否选用索引，读取权限稍后检查。
  return obj->exists();
}

// 桶权限初始化后、读取对象权限前，决定是否替换原操作。
int RGWSwiftWebsiteHandler::retarget_bucket(RGWOp* op, RGWOp** new_op)
{
  ldpp_dout(s, 10) << "Starting retarget" << dendl;
  RGWOp* op_override = nullptr;

  /* In Swift static web content is served if the request is anonymous or
   * has X-Web-Mode HTTP header specified to true. */
  // 只有允许站点访问的请求才按桶配置选择替代操作。
  if (can_be_website_req()) {
    const auto& ws_conf = s->bucket->get_info().website_conf;
    const auto& index = s->bucket->get_info().website_conf.get_index_doc();

    // 优先补齐路径斜杠，再尝试索引，最后考虑已启用的列表。
    if (s->decoded_uri.back() != '/') {
      op_override = get_ws_redirect_op();
    } else if (! index.empty() && is_index_present(index)) {
      op_override = get_ws_index_op();
    } else if (ws_conf.listing_enabled) {
      op_override = get_ws_listing_op();
    }
  }

  // 找到替代操作才释放旧操作，不能再使用原指针。
  if (op_override) {
    handler->put_op(op);
    // 新操作复用同一请求上下文，随后由请求循环继续检查权限。
    op_override->init(driver, s, handler);

    *new_op = op_override;
  } else {
    // 未改派时明确交还原操作。
    *new_op = op;
  }

  /* Return 404 Not Found is the request has web mode enforced but we static web
   * wasn't able to serve it accordingly. */
  // 仅显式强制站点模式时才把无替代操作转成未找到。
  return ! op_override && is_web_mode() ? -ENOENT : 0;
}

// 对象级改派还必须确认当前对象代表目录。
int RGWSwiftWebsiteHandler::retarget_object(RGWOp* op, RGWOp** new_op)
{
  ldpp_dout(s, 10) << "Starting object retarget" << dendl;
  RGWOp* op_override = nullptr;

  /* In Swift static web content is served if the request is anonymous or
   * has X-Web-Mode HTTP header specified to true. */
  // 先按请求类型筛选，再读对象状态，普通请求无需探测。
  if (can_be_website_req() && is_web_dir()) {
    const auto& ws_conf = s->bucket->get_info().website_conf;
    const auto& index = s->bucket->get_info().website_conf.get_index_doc();

    // 探测时只用配置的索引名，选中后 get_ws_index_op 才拼入当前子目录前缀。
    if (s->decoded_uri.back() != '/') {
      op_override = get_ws_redirect_op();
    } else if (! index.empty() && is_index_present(index)) {
      op_override = get_ws_index_op();
    } else if (ws_conf.listing_enabled) {
      op_override = get_ws_listing_op();
    }
  } else {
    /* A regular request or the specified object isn't a subdirectory marker.
     * We don't need any re-targeting. Error handling (like sending a custom
     * error page) will be performed by error_handler of the actual RGWOp. */
    // 非目录直接返回，调用方传入的操作指针保持不变。
    return 0;
  }

  // 成功改派时销毁原操作并重新初始化接替者。
  if (op_override) {
    handler->put_op(op);
    op_override->init(driver, s, handler);

    // 将新操作交回请求循环，供权限检查和最终释放。
    *new_op = op_override;
  } else {
    *new_op = op;
  }

  /* Return 404 Not Found if we aren't able to re-target for subdir marker. */
  // 已识别目录却没有可用操作时，即使未强制站点模式也返回未找到。
  return ! op_override ? -ENOENT : 0;
}


// 容器读请求用正文开关区分列对象和只取统计。
RGWOp *RGWHandler_REST_Bucket_SWIFT::get_obj_op(bool get_data)
{
  // 本类继承的 ACL 判定固定为假，常规 Swift 请求不会进入此分支。
  if (is_acl_op()) {
    return new RGWGetACLs_ObjStore_SWIFT;
  }

  // GET 需要对象列表，HEAD 只需容器头部。
  if (get_data)
    return new RGWListBucket_ObjStore_SWIFT;
  else
    return new RGWStatBucket_ObjStore_SWIFT;
}

// 容器 GET 请求列出对象。
RGWOp *RGWHandler_REST_Bucket_SWIFT::op_get()
{
  return get_obj_op(true);
}

// 容器 HEAD 省去列表正文。
RGWOp *RGWHandler_REST_Bucket_SWIFT::op_head()
{
  return get_obj_op(false);
}

// 容器 PUT 可用于展开归档或创建容器。
RGWOp *RGWHandler_REST_Bucket_SWIFT::op_put()
{
  // 保留 ACL 专用入口，默认判定不会选中它。
  if (is_acl_op()) {
    return new RGWPutACLs_ObjStore_SWIFT;
  }
  // 展开归档优先于普通创建操作。
  if(s->info.args.exists("extract-archive")) {
    return new RGWBulkUploadOp_ObjStore_SWIFT;
  }
  return new RGWCreateBucket_ObjStore_SWIFT;
}

// 删除目标是当前容器，具体条件由通用删除操作检查。
RGWOp *RGWHandler_REST_Bucket_SWIFT::op_delete()
{
  return new RGWDeleteBucket_ObjStore_SWIFT;
}

// 容器 POST 根据媒体类型分流，表单文件名直接形成对象名。
RGWOp *RGWHandler_REST_Bucket_SWIFT::op_post()
{
  // 符合分段表单条件才交给签名上传，否则更新容器元数据。
  if (RGWFormPost::is_formpost_req(s)) {
    return new RGWFormPost;
  } else {
    return new RGWPutMetadataBucket_ObjStore_SWIFT;
  }
}

// 用容器的跨域规则响应预检。
RGWOp *RGWHandler_REST_Bucket_SWIFT::op_options()
{
  return new RGWOptionsCORS_ObjStore_SWIFT;
}


// 对象 GET 和 HEAD 共用读取操作，只切换是否返回数据。
RGWOp *RGWHandler_REST_Obj_SWIFT::get_obj_op(bool get_data)
{
  // 默认关闭独立 ACL 操作，正常读取继续构造对象操作。
  if (is_acl_op()) {
    return new RGWGetACLs_ObjStore_SWIFT;
  }

  RGWGetObj_ObjStore_SWIFT *get_obj_op = new RGWGetObj_ObjStore_SWIFT;
  // 在通用分派器初始化前写入正文开关。
  get_obj_op->set_get_data(get_data);
  return get_obj_op;
}

// GET 允许输出对象数据。
RGWOp *RGWHandler_REST_Obj_SWIFT::op_get()
{
  return get_obj_op(true);
}

// HEAD 保留对象元数据并抑制正文。
RGWOp *RGWHandler_REST_Obj_SWIFT::op_head()
{
  return get_obj_op(false);
}

// 对象 PUT 同时承接直接写入、归档展开和转换后的复制请求。
RGWOp *RGWHandler_REST_Obj_SWIFT::op_put()
{
  // ACL 分支受默认关闭的判定控制。
  if (is_acl_op()) {
    return new RGWPutACLs_ObjStore_SWIFT;
  }
  // 展开标志先于复制源检查，因此两者同时出现时走归档上传。
  if(s->info.args.exists("extract-archive")) {
    return new RGWBulkUploadOp_ObjStore_SWIFT;
  }
  // 初始化阶段已解析复制源，源桶为空才按普通对象上传。
  if (s->init_state.src_bucket.empty())
    return new RGWPutObj_ObjStore_SWIFT;
  else
    return new RGWCopyObj_ObjStore_SWIFT;
}

// 删除操作稍后再判断是否连同静态大对象分段一起删除。
RGWOp *RGWHandler_REST_Obj_SWIFT::op_delete()
{
  return new RGWDeleteObj_ObjStore_SWIFT;
}

// 对象 POST 可把路径作为表单文件名前缀。
RGWOp *RGWHandler_REST_Obj_SWIFT::op_post()
{
  // 普通 POST 更新原对象元数据，分段表单走独立上传操作。
  if (RGWFormPost::is_formpost_req(s)) {
    return new RGWFormPost;
  } else {
    return new RGWPutMetadataObject_ObjStore_SWIFT;
  }
}

// 保留直接复制入口，常规 COPY 在初始化时已转换为 PUT。
RGWOp *RGWHandler_REST_Obj_SWIFT::op_copy()
{
  return new RGWCopyObj_ObjStore_SWIFT;
}

// 对象级预检也由 Swift 跨域操作响应。
RGWOp *RGWHandler_REST_Obj_SWIFT::op_options()
{
  return new RGWOptionsCORS_ObjStore_SWIFT;
}


// 默认请求者校验在操作选定后调用这里，把认证结果应用到同一请求。
int RGWHandler_REST_SWIFT::authorize(const DoutPrefixProvider *dpp, optional_yield y)
{
  return rgw::auth::Strategy::apply(dpp, auth_strategy, s, y);
}

// 认证完成后确定桶所属租户并校验路径，尚未授予操作权限。
int RGWHandler_REST_SWIFT::postauth_init(optional_yield y)
{
  struct req_init_state* t = &s->init_state;

  /* XXX Stub this until Swift Auth sets account into URL. */
  // 账户位于路径且用户为匿名时，以解析出的账户作为桶租户。
  if (g_conf()->rgw_swift_account_in_url
      && s->user->get_id().id == RGW_USER_ANON_ID) {
    s->bucket_tenant = s->account_name;
  } else {
    /* tenant must be taken from request. Can't use auth.identity->get_tenant(),
       because there are cases when users from different tenant may be granted
       access via ACL to this bucket */
    // 其他情况使用请求用户的租户，允许访问者身份与资源租户不同。
    s->bucket_tenant = s->user->get_tenant();
  }
  // 复制请求可能在初始化时已将暂存桶改为目标桶。
  s->bucket_name = t->url_bucket;

  // 账户或容器请求也需要空对象句柄，供后续统一访问。
  if (!s->object) {
    /* Need an object, even an empty one */
    s->object = driver->get_object(rgw_obj_key());
  }

  ldpp_dout(s, 10) << "s->object=" <<
    (!s->object->empty() ? s->object->get_key() : rgw_obj_key("<NULL>"))
           << " s->bucket="
	   << rgw_make_bucket_entry_name(s->bucket_tenant, s->bucket_name)
	   << dendl;

  int ret;
  // 按租户、容器、对象的顺序检查，首个错误即中止。
  ret = rgw_validate_tenant_name(s->bucket_tenant);
  if (ret)
    return ret;
  // 容器名采用 Swift 自己的限制。
  ret = validate_bucket_name(s->bucket_name);
  if (ret)
    return ret;
  // 对象名使用通用校验规则。
  ret = validate_object_name(s->object->get_name());
  if (ret)
    return ret;

  // 仅复制请求还需要补齐并验证源端名称。
  if (!t->src_bucket.empty()) {
    /*
     * We don't allow cross-tenant copy at present. It requires account
     * names in the URL for Swift.
     */
    // 源租户取请求用户所在租户，不从复制头另选租户。
    s->src_tenant_name = s->user->get_tenant();
    s->src_bucket_name = t->src_bucket;

    // 目标名有效不能代替源容器校验。
    ret = validate_bucket_name(s->src_bucket_name);
    if (ret < 0) {
      return ret;
    }
    // 源对象句柄在初始化时已经构造，直接校验其名称。
    ret = validate_object_name(s->src_object->get_name());
    if (ret < 0) {
      return ret;
    }
  }

  return 0;
}

// 按 Swift 容器命名规则检查解码后的名称。
int RGWHandler_REST_SWIFT::validate_bucket_name(const string& bucket)
{
  const size_t len = bucket.size();

  // 长度按字节计算，超限时保留实际值和允许值供错误回包。
  if (len > MAX_BUCKET_NAME_LEN) {
    /* Bucket Name too long. Generate custom error message and bind it
     * to an R-value reference. */
    const auto msg = boost::str(
      boost::format("Container name length of %lld longer than %lld")
        % len % int(MAX_BUCKET_NAME_LEN));
    // 先记录自定义消息，再把错误交给请求循环。
    set_req_state_err(s, ERR_INVALID_BUCKET_NAME, msg);
    return -ERR_INVALID_BUCKET_NAME;
  }


  // 空名代表账户级路径，允许通过且无需读取首字节。
  if (len == 0)
    return 0;

  // 非空容器名不得以点开始。
  if (bucket[0] == '.')
    return -ERR_INVALID_BUCKET_NAME;

  // 编码错误单独返回，区别于合法编码中的禁用字符。
  if (check_utf8(bucket.c_str(), len))
    return -ERR_INVALID_UTF8;

  const char *s = bucket.c_str();

  // 逐字节排除保留值和路径分隔符。
  for (size_t i = 0; i < len; ++i, ++s) {
    if (*(unsigned char *)s == 0xff)
      return -ERR_INVALID_BUCKET_NAME;
    if (*(unsigned char *)s == '/')
      return -ERR_INVALID_BUCKET_NAME;
  }

  return 0;
}

// 从剩余路径原地取出一个分量，同时推进待解析字符串。
static void next_tok(string& str, string& tok, char delim)
{
  // 输入耗尽时清空输出，避免沿用上一段。
  if (str.size() == 0) {
    tok = "";
    return;
  }
  tok = str;
  int pos = str.find(delim);
  // 只有分隔符位于首字节之后才切分并保留余串。
  if (pos > 0) {
    tok = str.substr(0, pos);
    str = str.substr(pos + 1);
  } else {
    // 无分隔符或分隔符在开头时，整串作为本次结果。
    str = "";
  }
}

// 在认证前解析路径层级和查询参数，供管理器选择处理器。
int RGWHandler_REST_SWIFT::init_from_header(rgw::sal::Driver* driver,
					    req_state* const s,
                                            const std::string& frontend_prefix)
{
  string req;
  string first;

  // 先标记协议，让后续参数解析和错误映射识别 Swift。
  s->prot_flags |= RGW_REST_SWIFT;

  // 拼回前端前缀，视图在本地字符串存活期间逐段前移。
  auto reqbuf = fmt::format("{}{}", frontend_prefix, s->decoded_uri);
  std::string_view req_name = reqbuf;

  // args.set requires a `const std::string&`
  std::string p;

  // 仅含查询的请求直接取当前视图，否则使用已分离的参数串。
  if (req_name.starts_with('?')) {
    p = req_name;
  } else {
    p = s->info.request_params;
  }

  // 先保存查询文本再解析，方法分派会检查其中的操作标志。
  s->info.args.set(p);
  s->info.args.parse(s);

  /* Skip the leading slash of URL hierarchy. */
  // 不以斜杠开头时只保留已解析参数，不继续拆资源层级。
  if (!req_name.starts_with('/')) {
    return 0;
  } else {
    req_name.remove_prefix(1);
  }

  // 去掉首斜杠后为空时，挂在根路径的 Swift 要求提供版本路径。
  if (req_name.empty()) {
    return g_conf()->rgw_swift_url_prefix == "/" ? -ERR_BAD_URL : 0;
  }

  req = req_name;

  size_t pos = req.find('/');
  // 非根部署才可能需要额外消费一个协议前缀分量。
  if (std::string::npos != pos && g_conf()->rgw_swift_url_prefix != "/") {
    bool cut_url = g_conf()->rgw_swift_url_prefix.length();
    first = req.substr(0, pos);

    // 仅在首段完整匹配且配置非空时推进到版本段。
    if (first.compare(g_conf()->rgw_swift_url_prefix) == 0) {
      if (cut_url) {
        /* Rewind to the "v1/..." part. */
        next_tok(req, first, '/');
      }
    }
  // 只给出协议前缀而缺少版本时预设纯文本错误格式。
  } else if (req.compare(g_conf()->rgw_swift_url_prefix) == 0) {
    s->formatter = new RGWFormatter_Plain;
    return -ERR_BAD_URL;
  } else {
    first = req;
  }

  std::string tenant_path;
  // 固定租户配置会将账户段加入必需的路径前缀。
  if (! g_conf()->rgw_swift_tenant_name.empty()) {
    tenant_path = "/AUTH_";
    tenant_path.append(g_conf()->rgw_swift_tenant_name);
  }

  /* verify that the request_uri conforms with what's expected */
  // 根挂载省去协议目录，其他挂载把它置于版本段之前。
  const std::string swift_url_prefix =
      (g_conf()->rgw_swift_url_prefix == "/")
          ? fmt::format("/v1{}", tenant_path)
          : fmt::format("/{}/v1{}", g_conf()->rgw_swift_url_prefix, tenant_path);

  // 此处只比较字符串前缀，没有单独检查版本段的结束位置。
  if (!reqbuf.starts_with(swift_url_prefix)) {
    return -ENOENT;
  }

  // 默认纯文本，同时允许查询参数或请求头协商格式。
  int ret = allocate_formatter(s, RGWFormat::PLAIN, true);
  if (ret < 0)
    return ret;

  string ver;

  // 消费版本段后才根据配置判断下一段是否为账户。
  next_tok(req, ver, '/');

  // 配置了固定租户或要求在 URL 中携带账户时，都要读取账户段。
  if (!tenant_path.empty() || g_conf()->rgw_swift_account_in_url) {
    string account_name;
    next_tok(req, account_name, '/');

    /* Erase all pre-defined prefixes like "AUTH_" or "KEY_". */
    const vector<string> skipped_prefixes = { "AUTH_", "KEY_" };

    // 逐个尝试已知账户前缀，至多剥掉一个。
    for (const auto& pfx : skipped_prefixes) {
      const size_t comp_len = min(account_name.length(), pfx.length());
      if (account_name.compare(0, comp_len, pfx) == 0) {
        /* Prefix is present. Drop it. */
        account_name = account_name.substr(comp_len);
        break;
      }
    }

    // 去掉前缀后必须还有账户名，否则缺少定位资源的必要条件。
    if (account_name.empty()) {
      return -ERR_PRECONDITION_FAILED;
    } else {
      // 账户名留给认证和匿名租户解析使用。
      s->account_name = account_name;
    }
  }

  // 账户之后的第一段才是容器名。
  next_tok(req, first, '/');

  ldpp_dout(s, 10) << "ver=" << ver << " first=" << first << " req=" << req << dendl;
  // 未提供容器时保留账户级分派。
  if (first.size() == 0)
    return 0;

  // 有效资源路径去掉协议、版本和账户前缀。
  s->info.effective_uri = "/" + first;

  // Save bucket to tide us over until token is parsed.
  // 暂存容器名，等请求用户确定后再组合租户。
  s->init_state.url_bucket = first;

  // 容器之后的整段余串都属于对象键，内部斜杠不再切分。
  if (req.size()) {
    s->object_key.name = req;
    // 可选版本头决定对象实例，缺省为空。
    s->object_key.instance = s->info.env->get("HTTP_X_OBJECT_VERSION_ID", ""); /* rgw swift extension */
    // 先创建未绑定桶的对象句柄，这一步不证明对象存在。
    s->object = driver->get_object(s->object_key);
    // 将对象名补入后续使用的有效资源路径。
    s->info.effective_uri.append("/" + s->object->get_name());
  }

  return 0;
}

// 选定资源层级之后、按方法创建操作之前统一复制请求的源和目标。
int RGWHandler_REST_SWIFT::init(rgw::sal::Driver* driver, req_state* s,
				rgw::io::BasicClient *cio)
{
  struct req_init_state *t = &s->init_state;

  s->dialect = "swift";

  // 不论请求方法都先解析非空的 X-Copy-From，显式 COPY 稍后会重设源端。
  std::string copy_source = s->info.env->get("HTTP_X_COPY_FROM", "");
  if (! copy_source.empty()) {
    rgw_obj_key key;
    // 拆出源容器和对象键，格式错误立即中止初始化。
    bool result = RGWCopyObj::parse_copy_location(copy_source, t->src_bucket, key, s);
    if (!result)
      return -ERR_BAD_URL;
    // 保存源键并创建独立句柄，后续读取源端权限时使用。
    s->src_object_key = key;
    s->src_object = driver->get_object(key);
    // 无法取得源句柄也按无效路径返回。
    if (!s->src_object)
      return -ERR_BAD_URL;
  }

  // 显式 COPY 的 URI 表示源，目标必须另从请求头取得。
  if (s->op == OP_COPY) {
    std::string req_dest = s->info.env->get("HTTP_DESTINATION", "");
    // 缺少目标时不能将请求转换成写入。
    if (req_dest.empty())
      return -ERR_BAD_URL;

    std::string dest_bucket_name;
    rgw_obj_key dest_obj_key;
    // 使用与复制源相同的路径解析规则拆出目标。
    bool result =
      RGWCopyObj::parse_copy_location(req_dest, dest_bucket_name,
				      dest_obj_key, s);
    // 目标解析失败时尚未交换源和目标。
    if (!result)
       return -ERR_BAD_URL;

    std::string dest_object_name = dest_obj_key.name;

    /* convert COPY operation into PUT */
    // 先保存原路径和对象副本，避免改名同时改掉复制源。
    t->src_bucket = t->url_bucket;
    s->src_object_key = s->object_key;
    s->src_object = s->object->clone();
    // 把暂存桶和对象名称改为目标，认证后按目标初始化。
    t->url_bucket = dest_bucket_name;
    s->object_key.name = dest_object_name;
    s->object->set_name(dest_object_name);
    // 后续方法分派进入带源桶的 PUT 分支。
    s->op = OP_PUT;
  }

  // 把可选存储类别留给后续放置策略选择。
  s->info.storage_class = s->info.env->get("HTTP_X_OBJECT_STORAGE_CLASS", "");

  // 最后由通用处理器绑定驱动、请求和客户端连接。
  return RGWHandler_REST::init(driver, s, cio);
}

// 按路径层级构造处理器，具体操作要等处理器初始化后才能确定。
RGWHandler_REST*
RGWRESTMgr_SWIFT::get_handler(rgw::sal::Driver* driver,
			      req_state* const s,
                              const rgw::auth::StrategyRegistry& auth_registry,
                              const std::string& frontend_prefix)
{
  // 在选择处理器前填充请求中的容器名和对象句柄。
  int ret = RGWHandler_REST_SWIFT::init_from_header(driver, s, frontend_prefix);
  // 解析失败只返回空指针，外层管理器将空处理器映射为方法不允许。
  if (ret < 0) {
    ldpp_dout(s, 10) << "init_from_header returned err=" << ret <<  dendl;
    return nullptr;
  }

  // 各层处理器借用注册表中的同一 Swift 认证策略。
  const auto& auth_strategy = auth_registry.get_swift();

  // 没有容器名时进入账户级请求处理。
  if (s->init_state.url_bucket.empty()) {
    return new RGWHandler_REST_Service_SWIFT(auth_strategy);
  }

  // 有容器而没有有效对象键时选择容器级处理器。
  if (rgw::sal::Object::empty(s->object.get())) {
    return new RGWHandler_REST_Bucket_SWIFT(auth_strategy);
  }

  // 剩余路径作为对象请求处理，尚未检查该对象是否存在。
  return new RGWHandler_REST_Obj_SWIFT(auth_strategy);
}

// 能力查询使用独立入口，无需按版本路径拆分容器和对象。
RGWHandler_REST* RGWRESTMgr_SWIFT_Info::get_handler(
  rgw::sal::Driver* driver,
  req_state* const s,
  const rgw::auth::StrategyRegistry& auth_registry,
  const std::string& frontend_prefix)
{
  // 仍标记 Swift 协议，专用处理器自行决定认证行为。
  s->prot_flags |= RGW_REST_SWIFT;
  const auto& auth_strategy = auth_registry.get_swift();
  return new RGWHandler_REST_SWIFT_Info(auth_strategy);
}

// 容器操作失败时允许站点处理器用错误文档接管响应。
int RGWHandler_REST_Bucket_SWIFT::error_handler(int err_no,
						std::string *error_content,
						optional_yield y)
{
  return website_handler->error_handler(err_no, error_content, y);
}

// 对象错误沿用同一站点规则，未接管时保留原错误。
int RGWHandler_REST_Obj_SWIFT::error_handler(int err_no,
					     std::string *error_content,
					     optional_yield y)
{
  return website_handler->error_handler(err_no, error_content, y);
}
