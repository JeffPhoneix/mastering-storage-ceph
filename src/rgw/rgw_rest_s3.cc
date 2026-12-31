// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/algorithm/string/case_conv.hpp>
#include <cstdint>
#include <errno.h>
#include <algorithm>
#include <array>
#include <string.h>
#include <string_view>

#include "common/ceph_crypto.h"
#include "common/dout.h"
#include "common/split.h"
#include "common/strtol.h"
#include "common/Formatter.h"
#include "common/utf8.h"
#include "common/ceph_json.h"
#include "common/safe_io.h"
#include "common/errno.h"
#include "auth/Crypto.h"
#include "rgw_cksum.h"
#include "rgw_common.h"
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/tokenizer.hpp>
#define BOOST_BIND_GLOBAL_PLACEHOLDERS
#ifdef HAVE_WARN_IMPLICIT_CONST_INT_FLOAT_CONVERSION
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wimplicit-const-int-float-conversion"
#endif
#ifdef HAVE_WARN_IMPLICIT_CONST_INT_FLOAT_CONVERSION
#pragma clang diagnostic pop
#endif
#undef BOOST_BIND_GLOBAL_PLACEHOLDERS

#include <liboath/oath.h>

#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_s3control.h"
#include "rgw_rest_s3website.h"
#include "rgw_rest_pubsub.h"
#ifdef WITH_RADOSGW_LANCEDB
#include "rgw_rest_s3vector.h"
#endif
#include "rgw_auth_s3.h"
#include "rgw_acl.h"
#include "rgw_policy_s3.h"
#include "driver/rados/rgw_user.h"
#include "rgw_cors.h"
#include "rgw_cors_s3.h"
#include "rgw_tag_s3.h"

#include "rgw_client_io.h"

#include "rgw_keystone.h"
#include "rgw_auth_keystone.h"
#include "rgw_auth_registry.h"

#include "rgw_es_query.h"

#include <typeinfo> // for 'typeid'

#include "rgw_ldap.h"
#include "rgw_token.h"
#include "rgw_rest_role.h"
#include "rgw_crypt.h"
#include "rgw_crypt_sanitize.h"
#include "rgw_rest_user_policy.h"
#include "rgw_zone.h"
#include "rgw_bucket_sync.h"

#include "include/ceph_assert.h"
#include "rgw_role.h"
#include "rgw_rest_sts.h"
#include "rgw_rest_iam.h"
#include "rgw_rest_bucket_logging.h"
#include "rgw_sts.h"
#include "rgw_cksum_pipe.h"
#include "rgw_s3select.h"
#include "rgw_cuobj.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace rgw;
using namespace ceph::crypto;

// 开始账户级列桶响应，后续各批桶共用同一根节点。
void list_all_buckets_start(req_state *s)
{
  s->formatter->open_array_section_in_ns("ListAllMyBucketsResult", XMLNS_AWS_S3);
}

// 最后一批桶输出后才闭合整个列表。
void list_all_buckets_end(req_state *s)
{
  s->formatter->close_section();
}

// 每个桶只公开桶名和创建时间。
void dump_bucket(req_state *s, const RGWBucketEnt& ent)
{
  s->formatter->open_object_section("Bucket");
  s->formatter->dump_string("Name", ent.bucket.name);
  dump_time(s, "CreationDate", ent.creation_time);
  s->formatter->close_section();
}

// 批量删除用正错误码查单项结果，调用方负责将负返回值取反。
void rgw_get_errno_s3(rgw_http_error *e , int err_no)
{
  rgw_http_errors::const_iterator r = rgw_http_s3_errors.find(err_no);

  // 命中同一条记录时成对取值，避免状态码与错误正文不一致。
  if (r != rgw_http_s3_errors.end()) {
    e->http_ret = r->second.first;
    e->s3_code = r->second.second;
  } else {
    // 未命中时单项日志记 500，批量删除正文用 UnknownError 描述该项。
    e->http_ret = 500;
    e->s3_code = "UnknownError";
  }
}

// 用请求保留的对象键、标签及修改时间匹配桶生命周期规则。
static inline std::string get_s3_expiration_header(
  req_state* s,
  const ceph::real_time& mtime)
{
  /* Use the client-supplied request key (s->object_key), not the
   * OLH-resolved key. OLH resolution fills in the current version's instance
   * id even when the client did not request a specific version, which would
   * otherwise make every versioned-bucket response look like a versionId
   * request. s3_expiration_header() keys its current-version decision off an
   * empty instance. */
  // 用请求键的空实例识别当前版本，避免解析出的实际版本号改变规则判断。
  return rgw::lc::s3_expiration_header(
    s, s->object_key, s->tagset, mtime, s->bucket_attrs);
}

// 返回值指示能否同时使用输出的分段上传中止日期和规则标识。
static inline bool get_s3_multipart_abort_header(
  req_state* s, const ceph::real_time& mtime,
  ceph::real_time& date, std::string& rule_id)
{
  return rgw::lc::s3_multipart_abort_header(
          s, s->object->get_key(), mtime, s->bucket_attrs, date, rule_id);
}

// 每项把一个查询参数绑定到允许覆盖的响应头。
struct response_attr_param {
  // 空指针标记映射表结束。
  const char *param;
  // 保存写回客户端时使用的标准头名。
  const char *http_attr;
};

// 只遍历列出的覆盖项，不把任意查询参数转发为响应头。
static struct response_attr_param resp_attr_params[] = {
  {"response-content-type", "Content-Type"},
  {"response-content-language", "Content-Language"},
  {"response-expires", "Expires"},
  {"response-cache-control", "Cache-Control"},
  {"response-content-disposition", "Content-Disposition"},
  {"response-content-encoding", "Content-Encoding"},
  {NULL, NULL},
};

#define SSE_C_GROUP 1
#define KMS_GROUP 2

// 合并请求和桶的加密设置，结果保存在本次请求的加密属性表中。
int get_encryption_defaults(req_state *s)
{
  // 用两个独立标志记录已见的加密头族，零表示尚未匹配。
  int meta_sse_group = 0;
  // 客户密钥头也以通用加密前缀开头，必须优先匹配。
  constexpr auto sse_c_prefix = "x-amz-server-side-encryption-customer-";
  // 通用算法头也是服务端加密属性族的公共前缀。
  constexpr auto encrypt_attr = "x-amz-server-side-encryption";
  // 上下文由请求提供，桶策略只为其他字段提供默认值。
  constexpr auto context_attr = "x-amz-server-side-encryption-context";
  // 主密钥标识可从桶的默认加密配置继承。
  constexpr auto kms_attr = "x-amz-server-side-encryption-aws-kms-key-id";
  // 桶密钥开关与主密钥标识分别检查是否已显式提供。
  constexpr auto bucket_key_attr = "x-amz-server-side-encryption-bucket-key-enabled";
  // 记录是否成功解码桶策略，未配置时仍会校验请求头之间的关系。
  bool bucket_configuration_found { false };
  // 请求显式指定算法时，配套参数也由请求提供。
  bool rest_only { false };

  // 遍历所有加密属性，冲突判断与头的出现顺序无关。
  for (auto& kv : s->info.crypt_attribute_map) {
    if (kv.first.find(sse_c_prefix) == 0)
      meta_sse_group |= SSE_C_GROUP;
    else if (kv.first.find(encrypt_attr) == 0)
      meta_sse_group |= KMS_GROUP;
  }
  // 客户密钥与服务端管理的加密参数互斥。
  if (meta_sse_group == (SSE_C_GROUP|KMS_GROUP)) {
    s->err.message = "Server side error - can't do sse-c & sse-kms|sse-s3";
    return -EINVAL;
  }

  const auto& buck_attrs = s->bucket_attrs;
  // 从已加载的桶属性读取加密策略，缺失时跳过解码。
  auto aiter = buck_attrs.find(RGW_ATTR_BUCKET_ENCRYPTION_POLICY);
  RGWBucketEncryptionConfig bucket_encryption_conf;
  if (aiter != buck_attrs.end()) {
    ldpp_dout(s, 5) << "Found RGW_ATTR_BUCKET_ENCRYPTION_POLICY on "
	    << s->bucket_name << dendl;

    bufferlist::const_iterator iter{&aiter->second};

    try {
      // 按持久化格式还原算法、主密钥标识和桶密钥开关。
      bucket_encryption_conf.decode(iter);
      bucket_configuration_found = true;
    } catch (const buffer::error& e) {
      // 策略损坏时终止请求，不能当作未配置继续写入。
      s->err.message = "Server side error - can't decode bucket_encryption_conf";
      ldpp_dout(s, 5) << __func__ <<  "decode bucket_encryption_conf failed" << dendl;
      return -EINVAL;
    }
  }
  // 分段上传会复用会话加密配置，也要在此检查桶是否禁止客户提供密钥。
  if (meta_sse_group & SSE_C_GROUP) {
    /*
     * checked here so part uploads are covered; they never reach the
     * encrypt path that gates a new object write
     */
    // 禁用检查失败要把具体错误传回上传操作。
    int r = rgw_s3_check_sse_c_blocked(s);
    if (r < 0) {
      return r;
    }
    ldpp_dout(s, 20) << "get_encryption_defaults: no defaults cause sse-c forced"
	<< dendl;
    // 客户密钥路径不继承桶的服务端密钥。
    return 0;			// sse-c: no defaults here
  }
  // 先取桶配置作为候选值，再判断哪些可以补进请求。
  std::string sse_algorithm { bucket_encryption_conf.sse_algorithm() };
  auto kms_master_key_id { bucket_encryption_conf.kms_master_key_id() };
  bool bucket_key_enabled { bucket_encryption_conf.bucket_key_enabled() };
  // 记录实际出现或补入的专用参数，供最后校验算法。
  bool kms_attr_seen = false;
  if (bucket_configuration_found) {
    ldpp_dout(s, 5) << "RGW_ATTR_BUCKET_ENCRYPTION ALGO: "
	  <<  sse_algorithm << dendl;
  }

  // 区分客户端显式选择算法和由桶补全算法两种情况。
  auto iter = s->info.crypt_attribute_map.find(encrypt_attr);
  if (iter != s->info.crypt_attribute_map.end()) {
ldpp_dout(s, 20) << "get_encryption_defaults: found encrypt_attr " << encrypt_attr << " = " << iter->second << ", setting sse_algorithm to that" << dendl;
    rest_only = true;
    sse_algorithm = iter->second;
  } else if (sse_algorithm != "") {
    // 仅在请求缺少算法时写入非空默认值。
    rgw_set_amz_meta_header(s->info.crypt_attribute_map, encrypt_attr, sse_algorithm, OVERWRITE);
  }

  // 单独指定主密钥标识时不能借用桶的算法头。
  iter = s->info.crypt_attribute_map.find(kms_attr);
  if (iter != s->info.crypt_attribute_map.end()) {
ldpp_dout(s, 20) << "get_encryption_defaults: found kms_attr " << kms_attr << " = " << iter->second << ", setting kms_attr_seen" << dendl;
    // 缺少显式算法时，即使表中刚补了桶算法也不能接受请求自带的密钥标识。
    if (!rest_only) {
      s->err.message = std::string("incomplete rest sse parms: ") + kms_attr + " not valid without kms";
      ldpp_dout(s, 5) << __func__ << "argument problem: " << s->err.message << dendl;
      return -EINVAL;
    }
    kms_attr_seen = true;
  } else if (!rest_only && kms_master_key_id != "") {
ldpp_dout(s, 20) << "get_encryption_defaults: no kms_attr, but kms_master_key_id = " << kms_master_key_id << ", setting kms_attr_seen" << dendl;
    // 仅采用桶默认算法的请求可以继承桶的主密钥。
    kms_attr_seen = true;
    rgw_set_amz_meta_header(s->info.crypt_attribute_map, kms_attr, kms_master_key_id, OVERWRITE);
  }

  // 桶密钥开关即使显式为假也算请求提供了专用参数。
  iter = s->info.crypt_attribute_map.find(bucket_key_attr);
  if (iter != s->info.crypt_attribute_map.end()) {
ldpp_dout(s, 20) << "get_encryption_defaults: found bucket_key_attr " << bucket_key_attr << " = " << iter->second << ", setting kms_attr_seen" << dendl;
    // 请求自行指定桶密钥开关时也必须同时指定算法。
    if (!rest_only) {
      s->err.message = std::string("incomplete rest sse parms: ") + bucket_key_attr + " not valid without kms";
      ldpp_dout(s, 5) << __func__ << "argument problem: " << s->err.message << dendl;
      return -EINVAL;
    }
    kms_attr_seen = true;
  } else if (!rest_only && bucket_key_enabled) {
ldpp_dout(s, 20) << "get_encryption_defaults: no bucket_key_attr, but bucket_key_enabled,  setting kms_attr_seen" << dendl;
    // 默认开关为真才补入对应头。
    kms_attr_seen = true;
    rgw_set_amz_meta_header(s->info.crypt_attribute_map, bucket_key_attr, "true", OVERWRITE);
  }

  // 加密上下文只能随请求显式指定的算法使用。
  iter = s->info.crypt_attribute_map.find(context_attr);
  if (iter != s->info.crypt_attribute_map.end()) {
ldpp_dout(s, 20) << "get_encryption_defaults: found context_attr " << context_attr << " = " << iter->second << ", setting kms_attr_seen" << dendl;
    // 同样拒绝只给加密上下文却依赖默认算法的请求。
    if (!rest_only) {
      s->err.message = std::string("incomplete rest sse parms: ") + context_attr + " not valid without kms";
      ldpp_dout(s, 5) << __func__ << "argument problem: " << s->err.message << dendl;
      return -EINVAL;
    }
    kms_attr_seen = true;
  }

  // 此处只补全用于一致性判断的局部算法名。
  if (kms_attr_seen && sse_algorithm == "") {
ldpp_dout(s, 20) << "get_encryption_defaults: kms_attr but no algorithm, defaulting to aws_kms" << dendl;
    sse_algorithm = "aws:kms";
  }
for (const auto& kv: s->info.crypt_attribute_map) {
ldpp_dout(s, 20) << "get_encryption_defaults:  final map: " << kv.first << " = " << kv.second << dendl;
}
ldpp_dout(s, 20) << "get_encryption_defaults:  kms_attr_seen is " << kms_attr_seen << " and sse_algorithm is " << sse_algorithm << dendl;
  // 已出现专用参数却选择其他算法时拒绝混用。
  if (kms_attr_seen && sse_algorithm != "aws:kms") {
    s->err.message = "algorithm <" + sse_algorithm + "> but got sse-kms attributes";
    return -EINVAL;
  }

  return 0;
}

// 网站读取先检查对象自身的重定向属性。
int RGWGetObj_ObjStore_S3Website::send_response_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) {
  map<string, bufferlist>::iterator iter;
  iter = attrs.find(RGW_ATTR_AMZ_WEBSITE_REDIRECT_LOCATION);
  if (iter != attrs.end()) {
    bufferlist &bl = iter->second;
    // 把属性值留在请求上下文，供生成目标地址头使用。
    s->redirect = bl.c_str();
    s->err.http_ret = 301;
    ldpp_dout(this, 20) << __CEPH_ASSERT_FUNCTION << " redirecting per x-amz-website-redirect-location=" << s->redirect << dendl;
    // 用网站专用错误终止数据流，同时发出空正文重定向。
    op_ret = -ERR_WEBSITE_REDIRECT;
    set_req_state_err(s, op_ret);
    dump_errno(s);
    dump_content_length(s, 0);
    dump_redirect(s, s->redirect);
    end_header(s, this);
    return op_ret;
  } else {
    // 没有跳转时沿用普通对象读取的分块回包路径。
    return RGWGetObj_ObjStore_S3::send_response_data(bl, bl_ofs, bl_len);
  }
}

// 网站读失败复用普通读取的空数据回调。
int RGWGetObj_ObjStore_S3Website::send_response_data_error(optional_yield y)
{
  return RGWGetObj_ObjStore_S3::send_response_data_error(y);
}

// 收集同步、分段和传输选项，再交给公共层解析读取条件。
int RGWGetObj_ObjStore_S3::get_params(optional_yield y)
{
  // for multisite sync requests, only read the slo manifest itself, rather than
  // all of the data from its parts. the parts will sync as separate objects
  // 同步端可要求直接读取清单，避免展开其引用的数据。
  skip_manifest = s->info.args.exists(RGW_SYS_PARAM_PREFIX "sync-manifest");

  // multisite sync requests should fetch encrypted data, along with the
  // attributes needed to support decryption on the other zone
  // 只有系统请求才允许通过内部参数跳过解密。
  if (s->system_request) {
    skip_decrypt = s->info.args.exists(RGW_SYS_PARAM_PREFIX "skip-decrypt");
  }

  // multisite sync requests should fetch cloudtiered objects
  // 云分层同步选项单独从内部参数表读取。
  sync_cloudtiered = s->info.args.exists(RGW_SYS_PARAM_PREFIX "sync-cloudtiered");

  // 目标区域轨迹用于判断对象是否已经复制到指定位置。
  dst_zone_trace = s->info.args.get(RGW_SYS_PARAM_PREFIX "if-not-replicated-to");
  // 执行层据此选择读取种子文件的分支。
  get_torrent = s->info.args.exists("torrent");

  // 只有显式启用校验和模式才尝试返回存储的摘要。
  auto checksum_mode_hdr =
    s->info.env->get_optional("HTTP_X_AMZ_CHECKSUM_MODE");
  checksum_mode =
    (checksum_mode_hdr &&
     boost::algorithm::iequals(*checksum_mode_hdr, "enabled"));

  // optional part number
  // 缺少分段号表示按普通对象读取。
  auto optstr = s->info.args.get_optional("partNumber");
  if (optstr) {
    string err;
    // 严格按十进制解析，格式错误映射为分段错误。
    multipart_part_num = strict_strtol(optstr->c_str(), 10, &err);
    if (!err.empty()) {
      s->err.message = "Invalid partNumber: " + err;
      ldpp_dout(s, 10) << "bad part number " << *optstr << ": " << err << dendl;
      return -ERR_INVALID_PART;
    }
  }

  // 客户端提供传输描述符后要求使用远程直接内存访问。
  if (auto rdma_token = s->info.env->get_optional("HTTP_X_AMZ_RDMA_TOKEN")) {
    // 服务不可用时直接报错，避免改用普通正文传输。
    if (!RGWCuObjServer::available()) {
      // The client asked for an out-of-band transfer that cannot be served
      // (cuObject library not installed, or init failed). Do not silently
      // fall back to the HTTP body.
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: RDMA token received but cuObject "
                            "is unavailable" << dendl;
      return -ERR_INTERNAL_ERROR;
    }
    // 描述符保留到读完数据后再交给传输服务。
    rdma_descriptor = *rdma_token;
    rdma_active = true;
  }

  // 公共层继续读取范围和条件请求头。
  return RGWGetObj_ObjStore::get_params(y);
}

// 提前退出读取时回收尚未在传输完成路径归还的缓冲区。
RGWGetObj_ObjStore_S3::~RGWGetObj_ObjStore_S3()
{
  if (rdma_buf) {
    auto* cuobj = RGWCuObjServer::get_instance();
    // 只有服务实例仍可用时才能归还池中条目。
    if (cuobj) {
      cuobj->release_buffer(static_cast<RGWCuObjServer::RDMABufEntry*>(rdma_buf));
    }
    rdma_buf = nullptr;
  }
}

// 结束读取时驱动延迟的远程写入和首次响应头输出。
void RGWGetObj_ObjStore_S3::send_response()
{
  // 只为需要正文且尚未发头的远程读取执行收尾。
  if (rdma_active && get_data && !sent_header) {
    // complete() runs after all reads and filters, including manifest GETs
    // that do not send an explicit EOF callback.
    // 完成标志让空回调进入写出阶段，区别于普通空块。
    rdma_complete = true;
    bufferlist bl;
    const int ret = send_response_data(bl, 0, 0);
    // 保存失败结果后立即走 HTTP 错误回包，非零 op_ret 阻止再次发起 RDMA 写入。
    if (ret < 0) {
      op_ret = ret;
      send_response_data_error(s->yield);
    }
  }
}

// 即使没有可发送的数据，也让统一回包逻辑看到操作错误。
int RGWGetObj_ObjStore_S3::send_response_data_error(optional_yield y)
{
  bufferlist bl;
  return send_response_data(bl, 0 , 0);
}

// 读取单值属性，区分未设置与已有内容损坏。
template <class T>
int decode_attr_bl_single_value(map<string, bufferlist>& attrs, const char *attr_name, T *result, T def_val)
{
  map<string, bufferlist>::iterator iter = attrs.find(attr_name);
  // 缺少属性沿用调用者给出的默认值。
  if (iter == attrs.end()) {
    *result = def_val;
    return 0;
  }
  bufferlist& bl = iter->second;
  // 零字节属性同样按未设置处理。
  if (bl.length() == 0) {
    *result = def_val;
    return 0;
  }
  auto bliter = bl.cbegin();
  try {
    decode(*result, bliter);
  } catch (buffer::error& err) {
    // 非空内容无法解码才报告存储数据错误。
    return -EIO;
  }
  return 0;
}

// 检查整个字符串，避免控制字符进入响应头。
inline bool str_has_cntrl(const std::string s) {
  return std::any_of(s.begin(), s.end(), ::iscntrl);
}

// 以字符串终止符为界复用控制字符检查。
inline bool str_has_cntrl(const char* s) {
  std::string _s(s);
  return str_has_cntrl(_s);
}

// remove any aws-chunked entries from the comma-separated list
// 从内容编码中剔除上传时的分块封装，保留其余编码顺序。
static std::string content_encoding_without_aws_chunked(std::string_view value)
{
  std::string result;
  result.reserve(value.size());

  // 逐个检查编码名，只有完整匹配的分块标记才跳过。
  for (std::string_view part : ceph::split(value, ", ")) {
    if (part == "aws-chunked") {
      continue;
    }
    // 分隔符只加在保留下来的两项之间。
    if (!result.empty()) {
      result += ", ";
    }
    result += part;
  }

  return result;
}

// 首块决定 HTTP 状态和元数据，后续块复用已发送的头。
int RGWGetObj_ObjStore_S3::send_response_data(bufferlist& bl, off_t bl_ofs,
					      off_t bl_len)
{
  // a partNumber read returns one part like a Range response (206 + Content-Range)
  // the AWS SDKs rely on. require the part to fit so a backend lacking its size
  // emits no impossible range or bare 206. exclude skip_decrypt (ciphertext length
  // != plaintext offsets) and assembled large objects (lo_etag replaces the body).
  // 范围依次为首字节、末字节和完整长度，两个端点均包含在内。
  using range_tuple = std::tuple<uint64_t, uint64_t, uint64_t>;
  // 延迟到范围信息齐全后再填值，缺省时不发送范围头。
  std::optional<range_tuple> content_range;

  // 只有无显式范围、未跳过解密且没有组合标签时，才尝试推导完整对象内的非空分段范围。
  const bool is_part_range = !range_str && !skip_decrypt && lo_etag.empty() &&
      multipart_part_num && multipart_part_ofs && multipart_full_obj_size &&
      total_len && *multipart_part_ofs + total_len <= *multipart_full_obj_size;
  // 客户端显式请求的字节范围优先。
  if (range_str) {
    content_range.emplace(start, end, s->obj_size);
  } else if (is_part_range) {
    // 分段偏移加长度指向下一字节，末端需要减一。
    content_range.emplace(*multipart_part_ofs,
                          *multipart_part_ofs + total_len - 1,
                          *multipart_full_obj_size);
  }

  // 操作出错时绕过远程传输，留给下方 HTTP 错误路径回包。
  if (rdma_active && get_data && !sent_header && !op_ret) {
    // 完成回调到来前各块只累积到同一缓冲区。
    if (!rdma_complete) {
      // A zero-length callback is not necessarily the end of the operation:
      // filters and manifest parts may still fail. Defer success to complete().
      if (bl_len > 0) {
        // 先检查已用字节再做减法，防止剩余长度下溢。
        if (rdma_buf_offset > total_len ||
            static_cast<uint64_t>(bl_len) > total_len - rdma_buf_offset) {
          return -EIO;
        }
        // 分块累积期间也要确认传输服务实例仍可用。
        auto* cuobj = RGWCuObjServer::get_instance();
        if (!cuobj) {
          return -EIO;
        }
        // 首个非空块按本次读取总字节数申请一次缓冲区。
        if (!rdma_buf) {
          // A range only needs space for the response, not the whole object.
          rdma_buf = cuobj->acquire_buffer(total_len);
          if (!rdma_buf) {
            // 缓冲池无法满足申请时向上报告忙。
            return -EBUSY;
          }
        }
        auto* entry = static_cast<RGWCuObjServer::RDMABufEntry*>(rdma_buf);
        // 另按实际池条目容量核对写入范围。
        if (rdma_buf_offset > entry->size ||
            static_cast<uint64_t>(bl_len) > entry->size - rdma_buf_offset) {
          return -EIO;
        }
        // 从本块指定偏移复制，目标偏移跨回调累计。
        bl.begin(bl_ofs).copy(bl_len,
            static_cast<char*>(entry->ptr) + rdma_buf_offset);
        rdma_buf_offset += bl_len;
      }
      // 暂不发成功头，远程写入仍可能失败。
      return 0;
    }

    // 完成时发现数据不足也不能提交远程写入。
    if (rdma_buf_offset != total_len) {
      return -EIO;
    }
    // 空对象无需分配缓冲区或发起远程写入。
    if (rdma_buf) {
      // 最终提交前重取服务实例，失败时保留缓冲区供析构清理。
      auto* cuobj = RGWCuObjServer::get_instance();
      if (!cuobj) {
        return -EIO;
      }
      auto* entry = static_cast<RGWCuObjServer::RDMABufEntry*>(rdma_buf);
      // 同步写入从客户端缓冲区偏移零开始，即使请求的是对象中间的一段。
      const ssize_t ret = cuobj->rdma_write_to_client(
          s->object->get_name(), entry, 0, rdma_buf_offset, rdma_descriptor);
      // 无论写入是否成功都归还条目并清空指针，避免析构重复释放。
      cuobj->release_buffer(entry);
      rdma_buf = nullptr;
      // 后续分块失败时客户端可能已收到部分数据，此处原样返回错误，不重传。
      if (ret < 0) {
        ldpp_dout(this, 0) << "rgw_cuobj: ERROR: failed to write to client via RDMA: "
                          << cpp_strerror(ret) << dendl;
        return ret;
      }
      // 先记录实际传输字节，短写仍按输入输出错误处理。
      s->rdma_bytes_transferred = ret;
      // 非负返回值也必须与累计长度完全相等才算成功。
      if (static_cast<size_t>(ret) != rdma_buf_offset) {
        ldpp_dout(this, 0) << "rgw_cuobj: ERROR: short RDMA write: " << ret
                          << " of " << rdma_buf_offset << " bytes" << dendl;
        return -EIO;
      }
    }
    // The synchronous RDMA write has completed. Only now may HTTP success
    // allow the client to consume or reuse its registered buffer.
  }

  const char *content_type = NULL;
  string content_type_str;
  // 先汇总可覆盖的响应头，再与对象存储属性合并。
  map<string, string> response_attrs;
  map<string, string>::iterator riter;
  // 仅内部请求需要的元数据前缀独立于对象数据块。
  bufferlist metadata_bl;

  // 用对象修改时间计算可选的生命周期到期头。
  string expires = get_s3_expiration_header(s, lastmod);

  // 后续回调直接发送当前数据片段。
  if (sent_header)
    goto send_data;

  // 自定义状态优先，用于网站错误文档等特殊响应。
  if (custom_http_ret) {
    set_req_state_err(s, 0);
    dump_errno(s, custom_http_ret);
  } else {
    // 只有读取成功才能将范围响应标成部分内容。
    set_req_state_err(s, ((partial_content || is_part_range) && !op_ret)
                  ? STATUS_PARTIAL_CONTENT : op_ret);
    dump_errno(s);
  }

  // 失败时跳过正常对象属性，转入统一结束响应头的路径。
  if (op_ret)
    goto done;

  // 用完整对象大小说明本次返回区间的位置。
  if (content_range) {
    const auto& [first, last, complete] = *content_range;
    // 范围头的总长取完整对象长度，不能用本次发送字节数代替。
    dump_range(s, first, last, complete);
  }

  // 系统请求可要求将对象属性作为正文前缀传输。
  if (s->system_request &&
      s->info.args.exists(RGW_SYS_PARAM_PREFIX "prepend-metadata")) {

    dump_header(s, "Rgwx-Object-Size", (long long)total_len);

    // 只查询状态时保留原大小头，正文仅计入元数据。
    if (rgwx_stat) {
      /*
       * in this case, we're not returning the object's content, only the prepended
       * extra metadata
       */
      total_len = 0;
    }

    // 明确告知同步接收方本端已走权限检查路径。
    dump_header(s, "Rgwx-Perm-Checked", "true");

    // check for GetObject(Version)Tagging permission to include tags in response
    // 指定版本时读取标签需要对应的版本级权限。
    auto action = s->object_key.instance.empty() ? rgw::IAM::s3GetObjectTagging : rgw::IAM::s3GetObjectVersionTagging;
    // since we are already under s->system_request, if the request is not impersonating,
    // it can be assumed that it is not a user-mode replication.
    // 管理员或通过标签权限检查的身份才能收到嵌入的标签。
    bool keep_tags = s->auth.identity->is_admin() || verify_object_permission(this, s, action);

    // remove tags from attrs if the user doesn't have permission
    bufferlist tags_bl;
    // 无权读取时暂时移除标签，防止随整个属性表序列化。
    if (!keep_tags) {
      auto iter = attrs.find(RGW_ATTR_TAGS);
      if (iter != attrs.end()) {
        ldpp_dout(this, 4) << "removing tags from attrs due to missing permission on " << rgw::IAM::action_bit_string(action) << dendl;

        tags_bl = iter->second;
        attrs.erase(iter);
      }
    }

    /* JSON encode object metadata */
    // 将筛选后的属性和修改时间封装在同一份元数据中。
    JSONFormatter jf;
    jf.open_object_section("obj_metadata");
    encode_json("attrs", attrs, &jf);
    utime_t ut(lastmod);
    encode_json("mtime", ut, &jf);
    jf.close_section();
    stringstream ss;
    jf.flush(ss);
    metadata_bl.append(ss.str());
    // 单独报告前缀字节数，同时把它计入本次响应总长度。
    dump_header(s, "Rgwx-Embedded-Metadata-Len", metadata_bl.length());
    total_len += metadata_bl.length();

    // restore tags
    // 恢复先前保存的非空标签，供后续属性处理使用。
    if (tags_bl.length()) {
      attrs[RGW_ATTR_TAGS] = std::move(tags_bl);
    }
  }

  // 系统读取有有效修改时间时附带复制所需的版本信息。
  if (s->system_request && !real_clock::is_zero(lastmod)) {
    /* we end up dumping mtime in two different methods, a bit redundant */
    dump_epoch_header(s, "Rgwx-Mtime", lastmod);
    uint64_t pg_ver = 0;
    // 缺失的放置组版本按零处理，解码失败只记录日志。
    int r = decode_attr_bl_single_value(attrs, RGW_ATTR_PG_VER, &pg_ver, (uint64_t)0);
    if (r < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to decode pg ver attr, ignoring" << dendl;
    }
    // 即使解码报错，该路径仍会输出当前版本变量的值。
    dump_header(s, "Rgwx-Obj-PG-Ver", pg_ver);

    uint32_t source_zone_short_id = 0;
    // 来源区域短标识同样允许缺失。
    r = decode_attr_bl_single_value(attrs, RGW_ATTR_SOURCE_ZONE, &source_zone_short_id, (uint32_t)0);
    if (r < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to decode pg ver attr, ignoring" << dendl;
    }
    // 零值不作为有效来源区域发送。
    if (source_zone_short_id != 0) {
      dump_header(s, "Rgwx-Source-Zone-Short-Id", source_zone_short_id);
    }
  }

  // 输出解密阶段准备好的加密响应头。
  for (auto &it : crypt_http_responses)
    dump_header(s, it.first, it.second);

  // 数据已走远程写入时，HTTP 正文长度为零。
  if (rdma_active && get_data) {
    dump_content_length(s, 0);
    // Match the HTTP status for ordinary and ranged GET responses.
    // 单独告诉客户端读取范围状态及实际写入字节数。
    dump_header(s, "x-amz-rdma-reply",
                ((partial_content || is_part_range) && !custom_http_ret) ? "206" : "200");
    dump_header(s, "x-amz-rdma-bytes-transferred", s->rdma_bytes_transferred);
  } else {
    // 普通响应按本次读取长度和可能的元数据前缀声明字节数。
    dump_content_length(s, total_len);
  }
  dump_last_modified(s, lastmod);
  dump_header_if_nonempty(s, "x-amz-version-id", version_id);
  dump_header_if_nonempty(s, "x-amz-expiration", expires);  
  // 可追加对象以下一个可写字节位置提示客户端续写。
  if (attrs.find(RGW_ATTR_APPEND_PART_NUM) != attrs.end()) {
    dump_header(s, "x-rgw-object-type", "Appendable");
    dump_header(s, "x-rgw-next-append-position", s->obj_size);
  } else {
    dump_header(s, "x-rgw-object-type", "Normal");
  }
  // replication status
  // 有复制状态属性才返回对应的协议头。
  if (auto i = attrs.find(RGW_ATTR_OBJ_REPLICATION_STATUS);
      i != attrs.end()) {
    dump_header(s, "x-amz-replication-status", i->second);
  }
  // 复制轨迹逐区域输出，解码失败只略过轨迹。
  if (auto i = attrs.find(RGW_ATTR_OBJ_REPLICATION_TRACE);
      i != attrs.end()) {
    try {
      std::vector<rgw_zone_set_entry> zones;
      auto p = i->second.cbegin();
      decode(zones, p);
      // 每个来源区域单独占一个响应头。
      for (const auto& zone : zones) {
        dump_header(s, "x-rgw-replicated-from", zone.to_str());
      }
    } catch (const buffer::error&) {} // omit x-rgw-replicated-from headers
  }
  // 复制时间同样是可选信息，损坏不阻断对象读取。
  if (auto i = attrs.find(RGW_ATTR_OBJ_REPLICATION_TIMESTAMP);
      i != attrs.end()) {
    try {
      ceph::real_time replicated_time;
      decode(replicated_time, i->second);
      dump_time_header(s, "x-rgw-replicated-at", replicated_time);
    } catch (const buffer::error&) {}
  }

  // 已知正分段数时才声明分段总数。
  if (multipart_parts_count && *multipart_parts_count > 0) {
    dump_header(s, "x-amz-mp-parts-count", *multipart_parts_count);
  }

  if (! op_ret) {
    // 拼接对象优先使用组合后的实体标签。
    if (! lo_etag.empty()) {
      /* Handle etag of Swift API's large objects (DLO/SLO). It's entirely
       * legit to perform GET on them through S3 API. In such situation,
       * a client should receive the composited content with corresponding
       * etag value. */
      dump_etag(s, lo_etag);
    } else {
      // 普通对象从存储属性取实体标签。
      auto iter = attrs.find(RGW_ATTR_ETAG);
      if (iter != attrs.end()) {
        dump_etag(s, iter->second.to_str());
      }
    }

    // omit the stored full-object checksum headers if a Range is requested
    // TODO: detect when a Range coincides with a single part of a multipart
    // upload, and return its part checksum?
    // 显式字节范围不能直接使用整个对象的校验值。
    if (checksum_mode && !range_str) {
      if (auto i = attrs.find(RGW_ATTR_CKSUM); i != attrs.end()) {
	try {
	  rgw::cksum::Cksum cksum;
	  decode(cksum, i->second);
	  rgw::cksum::ChecksumTypeResult cksum_type;
	  // 单段读取单独判断校验类型，整对象还要考虑是否分段。
	  if (multipart_part_num) {
	    cksum_type = rgw::cksum::get_part_checksum_type(cksum);
	  } else {
	    cksum_type = rgw::cksum::get_checksum_type(cksum,
		(multipart_parts_count && multipart_parts_count > 0) /* is_multipart */);
	  }
	  // 组合校验值只有在返回整个对象时才附加分段数。
	  if (std::get<0>(cksum_type) == rgw::cksum::Cksum::FLAG_COMPOSITE) {
	    /* cksum was computed with a digest algorithm, or predates the 2025
	       update that introduced CRC combining */
	    // 单段校验值无需拼接整个对象的段数。
	    if (multipart_part_num) {
	      ldpp_dout_fmt(this, 16,
		  "INFO: {} ChecksumMode==ENABLED element-name {} value {}",
		  __func__, cksum.element_name(), cksum.to_armor());
	      dump_header(s, cksum.header_name(), cksum.to_armor());
	    } else {
	      ldpp_dout_fmt(this, 16,
		  "INFO: {} ChecksumMode==ENABLED element-name {} value {}-{}",
		  __func__, cksum.element_name(), cksum.to_armor(),
		  *multipart_parts_count);
	      dump_header(s, cksum.header_name(),
		  fmt::format("{}-{}", cksum.to_armor(), *multipart_parts_count));
	    }
	  } else {
	    /* a full object checksum, if multipart, because the checksum is CRC family */
	    auto elt_name = cksum.element_name();
	    auto armored_cksum = cksum.to_armor();

	    ldpp_dout_fmt(this, 16,
			  "INFO: {} ChecksumMode==ENABLED element-name {} value {}",
			  __func__, cksum.element_name(), cksum.to_armor());
	    // 非组合校验值直接发送编码后的摘要。
	    dump_header(s, cksum.header_name(), armored_cksum);
	  }
	  // 同时指明客户端应如何解释这个校验值。
	  dump_header(s, "x-amz-checksum-type", std::get<1>(cksum_type));
	}  catch (buffer::error& err) {
	  ldpp_dout(this, 0) << "ERROR: failed to decode rgw::cksum::Cksum"
			     << dendl;
	  /* XXX agreed to handle this case as if there is no checksum
	   * to avoid data unavailable */
	}
      }
    } /* checksum_mode */
     
    rgw::sal::RGWRestoreStatus restore_status;
    // 从恢复状态区分正在恢复和已可用的副本。
    auto r_iter = attrs.find(RGW_ATTR_RESTORE_STATUS);
    if (r_iter != attrs.end()) {
      bufferlist rbl = r_iter->second;
      auto iter = rbl.cbegin();
      decode(restore_status, iter);

      //restore status
      // 恢复尚未结束时不报告副本到期时间。
      if (restore_status == rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress) {
        dump_header(s, "x-amz-restore", "ongoing-request=\"true\"");
      } else {
        // 已完成的临时恢复还要报告副本过期时间。
        auto attr_iter = attrs.find(RGW_ATTR_RESTORE_TYPE);
        if (attr_iter != attrs.end()) {
          rgw::sal::RGWRestoreType rt;
          bufferlist bl = attr_iter->second;
          auto iter = bl.cbegin();
	   decode(rt, iter);

          if (rt == rgw::sal::RGWRestoreType::Temporary) {
            auto expire_iter = attrs.find(RGW_ATTR_RESTORE_EXPIRY_DATE);
            ceph::real_time expiration_date;

            // 有持久化到期时间时解码为绝对时间。
  	    if (expire_iter != attrs.end()) {
              bufferlist bl = expire_iter->second;
              auto iter = bl.cbegin();
              decode(expiration_date, iter);
            }

            //restore status
            dump_header_if_nonempty(s, "x-amz-restore", "ongoing-request=\"false\", expiry-date=\""+ dump_time_to_str(expiration_date) +"\"");

            // temporary restore; set storage-class to cloudtier storage class
            auto c_iter = attrs.find(RGW_ATTR_CLOUDTIER_STORAGE_CLASS);

            // 临时副本沿用云端存储类别对外展示。
            if (c_iter != attrs.end()) {
              attrs[RGW_ATTR_STORAGE_CLASS] = c_iter->second;
            }
          }
        }
      }
    }

    // 逐项读取允许覆盖的响应参数，区分缺失与显式空值。
    for (struct response_attr_param *p = resp_attr_params; p->param; p++) {
      bool exists;
      string val = s->info.args.get(p->param, &exists);
      if (exists) {
	/* reject unauthenticated response header manipulation, see
	 * https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObject.html */
	// 匿名读取即使获准访问对象也不能改写响应头。
	if (s->auth.identity->is_anonymous()) {
	  return -ERR_INVALID_REQUEST;
	}
        /* HTTP specification says no control characters should be present in
         * header values: https://tools.ietf.org/html/rfc7230#section-3.2
         *      field-vchar    = VCHAR / obs-text
         *
         * Failure to validate this permits a CRLF injection in HTTP headers,
         * whereas S3 GetObject only permits specific headers.
         */
        // 拒绝含控制字符的覆盖值，避免破坏头字段边界。
        if(str_has_cntrl(val)) {
          /* TODO: return a more distinct error in future;
           * stating what the problem is */
          return -ERR_INVALID_REQUEST;
        }

	// 内容类型由结束响应头的接口单独发送。
	if (strcmp(p->param, "response-content-type") != 0) {
	  response_attrs[p->http_attr] = val;
	} else {
	  // 保存字符串本体，使指针在退出循环后仍然有效。
	  content_type_str = val;
	  content_type = content_type_str.c_str();
	}
      }
    }

    // 把存储属性转换成协议头，并保留查询参数的优先级。
    for (auto iter = attrs.begin(); iter != attrs.end(); ++iter) {
      const char *name = iter->first.c_str();
      map<string, string>::iterator aiter = rgw_to_http_attrs.find(name);
      if (aiter != rgw_to_http_attrs.end()) {
        // 仅为尚未覆盖的头补入对象属性。
        if (response_attrs.count(aiter->second) == 0) {
          /* Was not already overridden by a response param. */

          size_t len = iter->second.length();
          string s(iter->second.c_str(), len);
          // 去掉存储值尾部的空字符，保留中间的字节。
          while (len && !s[len - 1]) {
            --len;
            s.resize(len);
          }

          if (aiter->first == RGW_ATTR_CONTENT_ENC) {
            // Amazon S3 stores the resulting object without the aws-chunked
            // value in the content-encoding header. If aws-chunked is the only
            // value that you pass in the content-encoding header, S3 considers
            // the content-encoding header empty and does not return this header
            // when your retrieve the object.
            // 去除分块编码后若没有其他编码就省略该头。
            std::string encoding = content_encoding_without_aws_chunked(s);
            if (!encoding.empty()) {
              response_attrs[aiter->second] = std::move(encoding);
            }
          } else {
            response_attrs[aiter->second] = std::move(s);
          }
        }
      } else if (iter->first.compare(RGW_ATTR_CONTENT_TYPE) == 0) {
        /* Special handling for content_type. */
        // 只有未指定覆盖值才使用对象原有内容类型。
        if (!content_type) {
          content_type_str = rgw_bl_str(iter->second);
          content_type = content_type_str.c_str();
        }
      } else if (strcmp(name, RGW_ATTR_SLO_UINDICATOR) == 0) {
        // this attr has an extra length prefix from encode() in prior versions
        dump_header(s, "X-Object-Meta-Static-Large-Object", "True");
      } else if (strncmp(name, RGW_ATTR_META_PREFIX,
			 sizeof(RGW_ATTR_META_PREFIX)-1) == 0) {
        /* User custom metadata. */
        // 去掉内部属性前缀再发送用户元数据。
        name += sizeof(RGW_ATTR_PREFIX) - 1;
        dump_header(s, name, iter->second);
      } else if (iter->first.compare(RGW_ATTR_TAGS) == 0) {
        // 标签属性只对外报告条数。
        RGWObjTags obj_tags;
        try{
          auto it = iter->second.cbegin();
          // 这里解码失败只记录日志，下面仍会从标签对象取得条数。
          obj_tags.decode(it);
        } catch (buffer::error &err) {
          ldpp_dout(this,0) << "Error caught buffer::error couldn't decode TagSet " << dendl;
        }
        dump_header(s, RGW_AMZ_TAG_COUNT, obj_tags.count());
      } else if (iter->first.compare(RGW_ATTR_OBJECT_RETENTION) == 0 && get_retention){
        // 获准读取保留设置后才输出模式和截止时间。
        RGWObjectRetention retention;
        try {
          decode(retention, iter->second);
          // 保留期限按绝对日期格式返回，模式和时间来自同一份属性。
          dump_header(s, "x-amz-object-lock-mode", retention.get_mode());
          string date = ceph::to_iso_8601(retention.get_retain_until_date());
          dump_header(s, "x-amz-object-lock-retain-until-date", date.c_str());
        } catch (buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode RGWObjectRetention" << dendl;
        }
      } else if (iter->first.compare(RGW_ATTR_OBJECT_LEGAL_HOLD) == 0 && get_legal_hold) {
        // 法律保留状态使用独立的读取权限标志。
        RGWObjectLegalHold legal_hold;
        try {
          decode(legal_hold, iter->second);
          dump_header(s, "x-amz-object-lock-legal-hold",legal_hold.get_status());
        } catch (buffer::error& err) {
          ldpp_dout(this, 0) << "ERROR: failed to decode RGWObjectLegalHold" << dendl;
        }
      }
    }
  }

done:
  // 统一写出已合并的响应属性，避免同名头重复。
  for (riter = response_attrs.begin(); riter != response_attrs.end();
       ++riter) {
    dump_header(s, riter->first, riter->second);
  }

  // 条件读取命中缓存时仍返回验证缓存所需的时间和实体标签。
  if (op_ret == -ERR_NOT_MODIFIED) {
      dump_last_modified(s, lastmod);

      auto iter = attrs.find(RGW_ATTR_ETAG);
      if (iter != attrs.end())
        dump_etag(s, iter->second.to_str());

      // 缓存控制和失效时间在未修改响应中也可更新。
      iter = attrs.find(RGW_ATTR_CACHE_CONTROL);
      if (iter != attrs.end())
        dump_header(s, rgw_to_http_attrs[RGW_ATTR_CACHE_CONTROL], iter->second);

      iter = attrs.find(RGW_ATTR_EXPIRES);
      if (iter != attrs.end())
        dump_header(s, rgw_to_http_attrs[RGW_ATTR_EXPIRES], iter->second);

      // 未修改响应到此结束头部，不再为对象选择默认内容类型。
      end_header(s, this);
  } else {
      // 未能确定类型时使用二进制默认值。
      if (!content_type)
          content_type = "binary/octet-stream";

      end_header(s, this, content_type);
  }

  // 元数据前缀只在首次结束响应头后写入。
  if (metadata_bl.length()) {
    dump_body(s, metadata_bl);
  }
  // 记录头已发送，后续块不能重新选择状态码。
  sent_header = true;

send_data:
  // 仅成功且需要正文的读取输出数据。
  if (get_data && !op_ret) {
    // 远程传输已经完成，避免再经 HTTP 发送一份。
    if (rdma_active) {
      return 0;
    }
    // 只发送本次回调指定的字节片段并传播输出失败。
    int r = dump_body(s, bl.c_str() + bl_ofs, bl_len);
    // 数据发送错误回传给读链，已发出的响应头不能重写。
    if (r < 0)
      return r;
  }

  return 0;
}

// 按对象或指定分段建立读取解密链。
int RGWGetObj_ObjStore_S3::get_decrypt_filter(std::unique_ptr<RGWGetObj_Filter> *filter, RGWGetObj_Filter* cb, bufferlist* manifest_bl)
{
  // 同步请求要求保留密文时不安装解密过滤器。
  if (skip_decrypt) { // bypass decryption for multisite sync requests
    return 0;
  }

  static constexpr bool copy_source = false;
  // Only use part_num for actual multipart objects (parts_count is set)
  // 只有已知分段数时才传入分段号，零表示不指定。
  uint32_t part_num = (multipart_part_num && multipart_parts_count)
                        ? static_cast<uint32_t>(*multipart_part_num)
                        : 0;
  // 把解密后的数据交给下游回调，同时收集加密响应头。
  return ::get_decrypt_filter(filter, cb, s, attrs, manifest_bl, &crypt_http_responses, copy_source,
                              part_num, encrypted_obj_size);
}

// 先认证原请求，再判断是否允许缓存代理提供另一组请求头。
int RGWGetObj_ObjStore_S3::verify_requester(const rgw::auth::StrategyRegistry& auth_registry, optional_yield y) 
{
  int ret = -EINVAL;
  ret = RGWOp::verify_requester(auth_registry, y);
  // 能力检查返回零、首次认证成功且存在缓存头时才二次认证。
  if(!s->user->get_caps().check_cap("amz-cache", RGW_CAP_READ) && !ret && s->info.env->exists("HTTP_X_AMZ_CACHE"))
    ret = override_range_hdr(auth_registry, y);
  return ret;
}

// 用缓存头重建认证环境，结束时单独处理原范围头。
int RGWGetObj_ObjStore_S3::override_range_hdr(const rgw::auth::StrategyRegistry& auth_registry, optional_yield y)
{
  int ret = -EINVAL;
  ldpp_dout(this, 10) << "cache override headers" << dendl;
  RGWEnv* rgw_env = const_cast<RGWEnv *>(s->info.env);
  // 这里保存原范围值的指针，二次认证成功时尝试用它恢复范围头。
  const char* backup_range = rgw_env->get("HTTP_RANGE");
  const char hdrs_split[2] = {(char)178,'\0'};
  const char kv_split[2] = {(char)177,'\0'};
  const char* cache_hdr = rgw_env->get("HTTP_X_AMZ_CACHE");
  // 先拆各个头，再按另一分隔字节拆键值。
  for (std::string_view hdr : ceph::split(cache_hdr, hdrs_split)) {
    auto kv = ceph::split(hdr, kv_split);
    auto k = kv.begin();
    // 每项必须恰好两段，格式错误立即退出。
    if (std::distance(k, kv.end()) != 2) {
      return -EINVAL;
    }
    auto v = std::next(k);
    // 将头名转换成请求环境使用的前缀和下划线形式。
    std::string key = "HTTP_";
    key.append(*k);
    boost::replace_all(key, "-", "_");
    ldpp_dout(this, 10) << "after splitting cache kv key: " << key  << " " << *v << dendl;
    // 每项立即写入请求环境，后续格式错误不会撤销已写入的项。
    rgw_env->set(std::move(key), std::string(*v));
  }
  // 让公共认证逻辑重新检查替换后的请求。
  ret = RGWOp::verify_requester(auth_registry, y);
  // 仅成功且原来有范围头时恢复它，其余情况删除范围头。
  if(!ret && backup_range) {
    rgw_env->set("HTTP_RANGE",backup_range);
  } else {
    // 原先没有范围或重验失败时都清除当前范围。
    rgw_env->remove("HTTP_RANGE");
  }
  return ret;
}


// 将对象标签解码为标签集响应，未设置时保留空容器。
void RGWGetObjTags_ObjStore_S3::send_response_data(bufferlist& bl)
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  // 操作失败时不再生成成功标签文档。
  if (!op_ret){
    s->formatter->open_object_section_in_ns("Tagging", XMLNS_AWS_S3);
    s->formatter->open_object_section("TagSet");
    if (has_tags){
      RGWObjTagSet_S3 tagset;
      auto iter = bl.cbegin();
      try {
        tagset.decode(iter);
      } catch (buffer::error& err) {
        ldpp_dout(this,0) << "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
        // 响应头已经发出，解码错误只记入操作结果并停止输出。
        op_ret= -EIO;
        return;
      }
      tagset.dump_xml(s->formatter);
    }
    s->formatter->close_section();
    s->formatter->close_section();
    // 完整标签集写出后重置格式化器。
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 将上传的对象标签文档转换为存储使用的二进制属性。
int RGWPutObjTags_ObjStore_S3::get_params(optional_yield y)
{
  RGWXMLParser parser;

  if (!parser.init()){
    return -EINVAL;
  }

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;

  int r = 0;
  bufferlist data;
  // 按配置的字节上限读完整请求体并保留读取错误。
  std::tie(r, data) = read_all_input(s, max_size, false);

  if (r < 0)
    return r;

  // XML 语法错误和缺失必需根节点均映射为文档错误。
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    return -ERR_MALFORMED_XML;
  }

  RGWObjTagging_S3 tagging;

  try {
    RGWXMLDecoder::decode_xml("Tagging", tagging, &parser, true);
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "Malformed tagging request: " << err << dendl;
    return -ERR_MALFORMED_XML;
  }

  RGWObjTags obj_tags;
  // 重建标签集时执行标签约束检查，失败不编码。
  r = tagging.rebuild(obj_tags);
  if (r < 0)
    return r;

  // 留给对象写入阶段保存已验证的标签。
  obj_tags.encode(tags_bl);
  ldpp_dout(this, 20) << "Read " << obj_tags.count() << "tags" << dendl;

  return 0;
}

// 对象标签写入只回传操作状态。
void RGWPutObjTags_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

}

// 删除对象标签成功时用无正文状态应答。
void RGWDeleteObjTags_ObjStore_S3::send_response()
{
  if (op_ret == 0){
    op_ret = STATUS_NO_CONTENT;
  }
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

// 桶标签读取成功才生成标签集文档。
void RGWGetBucketTags_ObjStore_S3::send_response_data(bufferlist& bl)
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  if (!op_ret) {
  s->formatter->open_object_section_in_ns("Tagging", XMLNS_AWS_S3);
  s->formatter->open_object_section("TagSet");
  // 有标签时按存储编码还原，空集合无需解码。
  if (has_tags){
    RGWObjTagSet_S3 tagset;
    auto iter = bl.cbegin();
    try {
      tagset.decode(iter);
    } catch (buffer::error& err) {
      ldpp_dout(this,0) << "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
      // 此时已经发送状态，损坏的标签会中断正文。
      op_ret= -EIO;
      return;
    }
    tagset.dump_xml(s->formatter);
  }
  s->formatter->close_section();
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 校验桶标签并为非主区域保留转发所需的原始正文。
int RGWPutBucketTags_ObjStore_S3::get_params(const DoutPrefixProvider *dpp, optional_yield y)
{
  RGWXMLParser parser;

  if (!parser.init()){
    return -EINVAL;
  }

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  int r = 0;
  bufferlist data;

  // 在桶标签解析前限制整个请求体大小。
  std::tie(r, data) = read_all_input(s, max_size, false);

  if (r < 0)
    return r;

  // 先验证文档语法，再解码必需的标签根节点。
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    return -ERR_MALFORMED_XML;
  }

  RGWObjTagging_S3 tagging;
  try {
    RGWXMLDecoder::decode_xml("Tagging", tagging, &parser, true);
  } catch (RGWXMLDecoder::err& err) {

    ldpp_dout(dpp, 5) << "Malformed tagging request: " << err << dendl;
    return -ERR_MALFORMED_XML;
  }

  // 桶级标签集按五十项上限重建。
  RGWObjTags obj_tags(50); // A tag set can contain as many as 50 tags, or it can be empty.
  r = tagging.rebuild(obj_tags);
  if (r < 0)
    return r;

  // 本地属性使用校验后的二进制标签集。
  obj_tags.encode(tags_bl);
  ldpp_dout(dpp, 20) << "Read " << obj_tags.count() << "tags" << dendl;

  // forward bucket tags requests to meta master zone
  // 非元数据主区域还需要原始 XML，移交后无需复制正文。
  if (!driver->is_meta_master()) {
    /* only need to keep this data around if we're not meta master */
    in_data = std::move(data);
  }

  return 0;
}

// 桶标签更新失败时映射错误并结束响应头。
void RGWPutBucketTags_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

// 桶标签删除只在成功时改为无正文状态。
void RGWDeleteBucketTags_ObjStore_S3::send_response()
{
  // A successful DeleteBucketTagging should
  // return a 204 status code.
  if (op_ret == 0)
    op_ret = STATUS_NO_CONTENT;
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

namespace {

// 规则开关和删除标记开关共用大小写敏感的状态校验。
bool is_valid_status(const string& s) {
  return (s == "Enabled" ||
          s == "Disabled");
}

// 启用的复制规则集中存入这个固定策略组。
static string enabled_group_id = "s3-bucket-replication:enabled";
// 停用的规则保留在另一个组，便于读回配置。
static string disabled_group_id = "s3-bucket-replication:disabled";

// 在 S3 复制文档和桶的同步策略组之间转换。
struct ReplicationConfiguration {
  // 角色名参与文档编解码，下方同步管道另取请求所有者。
  string role;

  // 每条复制规则对应一条带优先级的桶同步管道。
  struct Rule {
    // 删除标记复制有独立于整条规则的状态。
    struct DeleteMarkerReplication {
      // 保存文档原值，留到规则校验阶段判断。
      string status;

      // 从删除标记节点读取开关。
      void decode_xml(XMLObj *obj) {
        RGWXMLDecoder::decode_xml("Status", status, obj);
      }

      // 将开关写回删除标记配置。
      void dump_xml(Formatter *f) const {
        encode_xml("Status", status, f);
      }

      // 缺失或无法识别的状态会使包含它的规则无效。
      bool is_valid(CephContext *cct) const {
        bool result = is_valid_status(status);
        if (!result) {
          ldout(cct, 5) << "NOTICE: bad status provided in DeleteMarkerReplication element (status=" << status << ")" << dendl;
        }
        return result;
      }
    };

    // 来源限制使用网关扩展的区域列表。
    struct Source { /* rgw extension */
      // 空列表表示不限定来源区域。
      std::vector<string> zone_names;

      // 收集重复出现的来源区域名。
      void decode_xml(XMLObj *obj) {
        RGWXMLDecoder::decode_xml("Zone", zone_names, obj);
      }

      // 按名称输出来源区域，隐藏内部标识。
      void dump_xml(Formatter *f) const {
        encode_xml("Zone", zone_names, f);
      }
    };

    // 复制目标包含桶地址和可选的落地属性。
    struct Destination {
      // 描述副本访问控制中的所有者转换。
      struct AccessControlTranslation {
        // 所有者字符串可携带显式租户。
        string owner;

        // 先保留原始名称，转换管道时再解析用户。
        void decode_xml(XMLObj *obj) {
          RGWXMLDecoder::decode_xml("Owner", owner, obj);
        }
        // 输出目标所有者的字符串表示。
        void dump_xml(Formatter *f) const {
          encode_xml("Owner", owner, f);
        }
      };

      // 未指定时不为管道建立所有者转换。
      std::optional<AccessControlTranslation> acl_translation;
      // 账户字段保留在协议层，空串按缺省处理。
      std::optional<string> account;
      // 此处保存桶资源名，转换前还要验证所属服务。
      string bucket;
      // 可选存储类别决定副本的目标类别。
      std::optional<string> storage_class;
      // 目标区域名仅在显式限制区域时使用。
      std::vector<string> zone_names;

      // 解析目标桶及可选字段，将空值规范为缺省。
      void decode_xml(XMLObj *obj) {
        RGWXMLDecoder::decode_xml("AccessControlTranslation", acl_translation, obj);
        RGWXMLDecoder::decode_xml("Account", account, obj);
        // 空账户不应作为显式目标账户保留。
        if (account && account->empty()) {
          account.reset();
        }
        RGWXMLDecoder::decode_xml("Bucket", bucket, obj);
        RGWXMLDecoder::decode_xml("StorageClass", storage_class, obj);
        // 未提供有效类别时不覆盖目标默认类别。
        if (storage_class && storage_class->empty()) {
          storage_class.reset();
        }
        RGWXMLDecoder::decode_xml("Zone", zone_names, obj); /* rgw extension */
      }

      // 将目标属性及扩展区域名输出到复制文档。
      void dump_xml(Formatter *f) const {
        encode_xml("AccessControlTranslation", acl_translation, f);
        encode_xml("Account", account, f);
        encode_xml("Bucket", bucket, f);
        encode_xml("StorageClass", storage_class, f);
        encode_xml("Zone", zone_names, f);
      }
    };

    // 筛选复制源对象时支持单条件和组合条件。
    struct Filter {
      // 保存一个用于匹配源对象的标签条件。
      struct Tag {
        // 键指定需要比较的标签。
        string key;
        // 值可为空，仍能与非空键组成条件。
        string value;

        // 只有键值同时为空才忽略整个条件。
        bool empty() const {
          return key.empty() && value.empty();
        }

        // 从同一标签节点读取配对的键和值。
        void decode_xml(XMLObj *obj) {
          RGWXMLDecoder::decode_xml("Key", key, obj);
          RGWXMLDecoder::decode_xml("Value", value, obj);
        };

        // 输出单个匹配条件的两个字段。
        void dump_xml(Formatter *f) const {
          encode_xml("Key", key, f);
          encode_xml("Value", value, f);
        }
      };

      // 组合条件把前缀和多个标签放在同一节点。
      struct AndElements {
        // 同一组合至多保留一个前缀。
        std::optional<string> prefix;
        // 收集解码后非空的标签条件。
        std::vector<Tag> tags;

        // 既没有前缀又没有标签时可以省略组合节点。
        bool empty() const {
          return !prefix &&
            (tags.size() == 0);
        }

        // 先解码可选前缀，再逐条筛选标签。
        void decode_xml(XMLObj *obj) {
          std::vector<Tag> _tags;
          RGWXMLDecoder::decode_xml("Prefix", prefix, obj);
          // 清除空前缀以免占用唯一的前缀位置。
          if (prefix && prefix->empty()) {
            prefix.reset();
          }
          RGWXMLDecoder::decode_xml("Tag", _tags, obj);
          // 仅把有实际内容的标签移入组合。
          for (auto& t : _tags) {
            if (!t.empty()) {
              tags.push_back(std::move(t));
            }
          }
        };

        // 一次输出组合中的前缀与全部标签。
        void dump_xml(Formatter *f) const {
          encode_xml("Prefix", prefix, f);
          encode_xml("Tag", tags, f);
        }
      };

      // 顶层前缀也接收旧版规则直接指定的前缀。
      std::optional<string> prefix;
      // 单标签条件不需要组合节点。
      std::optional<Tag> tag;
      // 多标签或前缀加标签通过组合节点表达。
      std::optional<AndElements> and_elements;

      // 三种条件都不存在时省略过滤器。
      bool empty() const {
        return (!prefix && !tag && !and_elements);
      }

      // 分别清除空前缀、空标签和空组合，供后续冲突检查。
      void decode_xml(XMLObj *obj) {
        RGWXMLDecoder::decode_xml("Prefix", prefix, obj);
        if (prefix && prefix->empty()) {
          prefix.reset();
        }
        RGWXMLDecoder::decode_xml("Tag", tag, obj);
        // 以键值是否同时为空判断标签是否有效占位。
        if (tag && tag->empty()) {
          tag.reset();
        }
        RGWXMLDecoder::decode_xml("And", and_elements, obj);
        // 组合内部已过滤空项，外层再清除空壳。
        if (and_elements && and_elements->empty()) {
          and_elements.reset();
        }
      };

      // 将保留下来的条件按原有层级写回。
      void dump_xml(Formatter *f) const {
        encode_xml("Prefix", prefix, f);
        encode_xml("Tag", tag, f);
        encode_xml("And", and_elements, f);
      }

      // 检查顶层互斥条件和跨层重复的前缀。
      bool is_valid(CephContext *cct) const {
        // 同时指定标签和前缀应使用组合形式。
        if (tag && prefix) {
          ldout(cct, 5) << "NOTICE: both tag and prefix were provided in replication filter rule" << dendl;
          return false;
        }

        if (and_elements) {
          // 两层都指定前缀会让管道的单个前缀字段产生歧义。
          if (prefix && and_elements->prefix) {
            ldout(cct, 5) << "NOTICE: too many prefixes were provided in re" << dendl;
            return false;
          }
        }
        return true;
      };

      // 将协议中的多种条件形式合并到源端过滤器。
      int to_sync_pipe_filter(CephContext *cct,
                              rgw_sync_pipe_filter *f) const {
        // 冲突时在写入目标过滤器前返回。
        if (!is_valid(cct)) {
          return -EINVAL;
        }
        if (prefix) {
          f->prefix = *prefix;
        }
        // 顶层单标签也加入同一个匹配集合。
        if (tag) {
          f->tags.insert(rgw_sync_pipe_filter_tag(tag->key, tag->value));
        }

        if (and_elements) {
          if (and_elements->prefix) {
            f->prefix = *and_elements->prefix;
          }
          // 逐项合并组合标签，集合按自身比较规则去重。
          for (auto& t : and_elements->tags) {
            f->tags.insert(rgw_sync_pipe_filter_tag(t.key, t.value));
          }
        }
        return 0;
      }

      // 按条件数量选择能表达管道过滤器的 XML 结构。
      void from_sync_pipe_filter(const rgw_sync_pipe_filter& f) {
        // 仅有前缀时可直接返回顶层条件。
        if (f.prefix && f.tags.empty()) {
          prefix = f.prefix;
          return;
        }
        if (f.prefix) {
          // 前缀与标签共存时预先建立组合。
          and_elements.emplace();
          and_elements->prefix = f.prefix;
        } else if (f.tags.size() == 1) {
          // 无前缀且仅有一个标签时直接填充单标签字段。
          auto iter = f.tags.begin();
          if (iter == f.tags.end()) {
            /* should never happen */
            return;
          }
          auto& t = *iter;
          tag.emplace();
          tag->key = t.key;
          tag->value = t.value;
          return;
        }

        // 没有剩余标签时无需再分配组合节点。
        if (f.tags.empty()) {
          return;
        }

        // 多标签但无前缀时也必须创建组合节点。
        if (!and_elements) {
          and_elements.emplace();
        }

        // 将每个内部标签复制到独立的协议节点。
        for (auto& t : f.tags) {
          auto& tag = and_elements->tags.emplace_back();
          tag.key = t.key;
          tag.value = t.value;
        }
      }
    };

    // 将配置中的区域名解析为当前区域组内的标识集合。
    set<rgw_zone_id> get_zone_ids_from_names(rgw::sal::Driver* driver,
                                             const vector<string>& zone_names) const {
      set<rgw_zone_id> ids;

      for (auto& name : zone_names) {
	std::unique_ptr<rgw::sal::Zone> zone;
	// 每次按名称查找，只有成功的结果才加入集合。
	int ret = driver->get_zone()->get_zonegroup().get_zone_by_name(name, &zone);
	if (ret >= 0) {
	  rgw_zone_id id = zone->get_id();
	  ids.insert(std::move(id));
        }
      }

      return ids;
    }

    // 读回复制配置时执行反向映射。
    vector<string> get_zone_names_from_ids(rgw::sal::Driver* driver,
                                           const set<rgw_zone_id>& zone_ids) const {
      vector<string> names;

      for (auto& id : zone_ids) {
	std::unique_ptr<rgw::sal::Zone> zone;
	// 无法解析的区域标识不会出现在返回列表中。
	int ret = driver->get_zone()->get_zonegroup().get_zone_by_id(id.id, &zone);
	if (ret >= 0) {
	  names.emplace_back(zone->get_name());
	}
      }

      return names;
    }

    // 可选删除标记设置在本规则中参与有效性校验。
    std::optional<DeleteMarkerReplication> delete_marker_replication;
    // 省略来源时允许全部来源区域。
    std::optional<Source> source;
    // 目标桶决定管道的写入位置。
    Destination destination;
    // 未设置时不追加源对象筛选条件。
    std::optional<Filter> filter;
    // 规则标识直接沿用为管道标识。
    string id;
    // 优先级在整个配置内必须唯一。
    int32_t priority;
    // 规则状态决定进入启用组还是停用组。
    string status;

    // 兼容规则直属前缀和新版过滤器两种文档结构。
    void decode_xml(XMLObj *obj) {
      RGWXMLDecoder::decode_xml("DeleteMarkerReplication", delete_marker_replication, obj);
      RGWXMLDecoder::decode_xml("Source", source, obj);
      RGWXMLDecoder::decode_xml("Destination", destination, obj);
      RGWXMLDecoder::decode_xml("ID", id, obj);

      std::optional<string> prefix;
      RGWXMLDecoder::decode_xml("Prefix", prefix, obj);
      // 旧版前缀先进入内部统一的过滤器表示。
      if (prefix) {
        filter.emplace();
        filter->prefix = prefix;
      }

      // 尚无过滤器时保留节点缺失这一状态。
      if (!filter) {
        RGWXMLDecoder::decode_xml("Filter", filter, obj);
      } else {
        /* don't want to have filter reset because it might have been initialized
         * when decoding prefix
         */
        // 已有旧版前缀时在同一个过滤器上继续解析。
        RGWXMLDecoder::decode_xml("Filter", *filter, obj);
      }

      RGWXMLDecoder::decode_xml("Priority", priority, obj);
      RGWXMLDecoder::decode_xml("Status", status, obj);
    }

    // 读回时统一使用过滤器节点表示匹配条件。
    void dump_xml(Formatter *f) const {
      encode_xml("DeleteMarkerReplication", delete_marker_replication, f);
      encode_xml("Source", source, f);
      encode_xml("Destination", destination, f);
      encode_xml("Filter", filter, f);
      encode_xml("ID", id, f);
      encode_xml("Priority", priority, f);
      encode_xml("Status", status, f);
    }

    // 规则本身及出现的子配置都必须通过校验。
    bool is_valid(CephContext *cct) const {
      if (!is_valid_status(status)) {
        ldout(cct, 5) << "NOTICE: bad status provided in rule (status=" << status << ")" << dendl;
        return false;
      }
      // 缺省的可选节点无需校验其内部字段。
      if ((filter && !filter->is_valid(cct)) ||
          (delete_marker_replication && !delete_marker_replication->is_valid(cct))) {
        return false;
      }
      return true;
    }

    // 从请求身份和复制规则生成用户模式的同步管道。
    int to_sync_policy_pipe(req_state *s, rgw::sal::Driver* driver,
                            rgw_sync_bucket_pipes *pipe,
                            bool *enabled) const {
      if (!is_valid(s->cct)) {
        return -EINVAL;
      }

      // 后续需要用户租户，账户类型所有者在此路径尚不支持。
      if (!std::holds_alternative<rgw_user>(s->owner.id)) {
        // Currently, replication configuration is only supported for rgw_user
        ldpp_dout(s, 1) << "NOTICE: replication configuration is only supported for rgw_user" << dendl;
        return -ERR_NOT_IMPLEMENTED;
      }

      // 管道保留规则标识和优先级，便于读回时还原。
      pipe->id = id;
      pipe->params.priority = priority;

      // Here we are sure that s->owner.id is of type rgw_user
      const auto& tenant_owner = std::get_if<rgw_user>(&s->owner.id)->tenant;

      // 目标必须是资源部分非空的 S3 资源名。
      auto dest_bk_arn = ARN::parse(destination.bucket);
      if (!dest_bk_arn || dest_bk_arn->service != rgw::Service::s3 || dest_bk_arn->resource.empty()) {
        s->err.message = "Invalid bucket ARN";
        return -EINVAL;
      }

      // 以请求所有者的租户和资源部分组成目标桶键。
      rgw_bucket_key dest_bk(tenant_owner,
                             dest_bk_arn->resource);

      // 显式来源列表逐个解析，未限制时才设置全部来源。
      if (source && !source->zone_names.empty()) {
        pipe->source.zones = get_zone_ids_from_names(driver, source->zone_names);
      } else {
        // 只有省略来源列表才设为所有区域，名称解析失败不会在此补成全部。
        pipe->source.set_all_zones(true);
      }
      // 目标区域独立选择，不能从来源区域推导。
      if (!destination.zone_names.empty()) {
        pipe->dest.zones = get_zone_ids_from_names(driver, destination.zone_names);
      } else {
        pipe->dest.set_all_zones(true);
      }
      pipe->dest.bucket.emplace(dest_bk);

      // 过滤器约束的是源对象，转换失败立即终止。
      if (filter) {
        int r = filter->to_sync_pipe_filter(s->cct, &pipe->params.source.filter);
        if (r < 0) {
          return r;
        }
      }
      // 配置所有者转换时先继承租户，再解析可能带租户的用户名。
      if (destination.acl_translation) {
        rgw_user u;
        u.tenant = tenant_owner;
        u.from_str(destination.acl_translation->owner); /* explicit tenant will override tenant,
                                                           otherwise will inherit it from s->user */
        pipe->params.dest.acl_translation.emplace();
        pipe->params.dest.acl_translation->owner = u;
      }
      // 将副本存储类别交给目标端参数。
      pipe->params.dest.storage_class = destination.storage_class;

      // 通过输出参数通知调用方应归入哪个策略组。
      *enabled = (status == "Enabled");

      // 管道以请求所有者身份运行，文档里的角色名未在这里使用。
      pipe->params.mode = rgw_sync_pipe_params::Mode::MODE_USER;
      pipe->params.user = to_string(s->owner.id);

      return 0;
    }

    // 从管道还原规则，启用状态由外层策略组提供。
    void from_sync_policy_pipe(rgw::sal::Driver* driver,
                              const rgw_sync_bucket_pipes& pipe,
                              bool enabled) {
      id = pipe.id;
      status = (enabled ? "Enabled" : "Disabled");
      priority = pipe.params.priority;

      // 全区域来源省略扩展节点，受限来源才反查名称。
      if (pipe.source.all_zones) {
        source.reset();
      } else if (pipe.source.zones) {
        source.emplace();
        source->zone_names = get_zone_names_from_ids(driver, *pipe.source.zones);
      }

      // 仅在目标有明确区域集合时输出区域名。
      if (!pipe.dest.all_zones &&
          pipe.dest.zones) {
        destination.zone_names = get_zone_names_from_ids(driver, *pipe.dest.zones);
      }

      // 将管道中的目标用户转回协议字符串。
      if (pipe.params.dest.acl_translation) {
        destination.acl_translation.emplace();
        destination.acl_translation->owner = pipe.params.dest.acl_translation->owner.to_str();
      }

      // 未指定存储类别时维持可选字段缺省。
      if (pipe.params.dest.storage_class) {
        destination.storage_class = *pipe.params.dest.storage_class;
      }

      if (pipe.dest.bucket) {
        // The bucket name may already contain the full ARN from data
        // written before commit b8f89327e1a ("rgw: handle destination
        // bucket as an ARN in ReplicationConfiguration").  Detect this
        // to avoid producing a doubled ARN like
        // "arn:aws:s3:::arn:aws:s3:::bucket".
        // 兼容已经存成完整资源名的桶，避免重复拼接前缀。
        auto existing = ARN::parse(pipe.dest.bucket->name);
        if (existing && existing->service == rgw::Service::s3) {
          destination.bucket = existing->to_string();
        } else {
          destination.bucket = ARN(*pipe.dest.bucket).to_string();
        }
      }

      // 从管道重建匹配条件，无条件时移除空节点。
      filter.emplace();
      filter->from_sync_pipe_filter(pipe.params.source.filter);

      // 空过滤器不生成冗余的协议节点。
      if (filter->empty()) {
        filter.reset();
      }
    }
  };

  // 规则按解码或从策略组追加的顺序保存。
  std::vector<Rule> rules;

  // 读取配置级角色及所有重复的规则节点。
  void decode_xml(XMLObj *obj) {
    RGWXMLDecoder::decode_xml("Role", role, obj);
    RGWXMLDecoder::decode_xml("Rule", rules, obj);
  }

  // 将整组规则序列化到调用者打开的配置节点。
  void dump_xml(Formatter *f) const {
    encode_xml("Role", role, f);
    encode_xml("Rule", rules, f);
  }

  // 把一份配置拆成两个固定组，跨组检查优先级。
  int to_sync_policy_groups(req_state *s, rgw::sal::Driver* driver,
                            vector<rgw_sync_policy_group> *result) const {
    // 结果下标零对应启用，一对应停用。
    result->resize(2);

    rgw_sync_policy_group& enabled_group = (*result)[0];
    rgw_sync_policy_group& disabled_group = (*result)[1];

    enabled_group.id = enabled_group_id;
    enabled_group.status = rgw_sync_policy_group::Status::ENABLED;
    disabled_group.id = disabled_group_id;
    // 停用组仍被允许，不能将其理解为显式禁止同步。
    disabled_group.status = rgw_sync_policy_group::Status::ALLOWED; /* not enabled, not forbidden */

    std::unordered_set<int32_t> priorities; // used to check for duplicates
    // 每条规则在转换前先占用一个全局优先级。
    for (auto& rule : rules) {
      // 即使两条规则状态不同，重复优先级也会拒绝整份配置。
      if (!priorities.insert(rule.priority).second) {
        s->err.message = fmt::format("Found duplicate priority {}.", rule.priority);
        return -EINVAL;
      }

      rgw_sync_bucket_pipes pipe;
      bool enabled;
      // 转换失败立即返回，调用者不能使用已填充的部分结果。
      int r = rule.to_sync_policy_pipe(s, driver, &pipe, &enabled);
      if (r < 0) {
        ldpp_dout(s, 5) << "NOTICE: failed to convert replication configuration into sync policy pipe (rule.id=" << rule.id << "): " << cpp_strerror(-r) << dendl;
        return r;
      }

      // 只将管道移动到其状态对应的组。
      if (enabled) {
        enabled_group.pipes.emplace_back(std::move(pipe));
      } else {
        disabled_group.pipes.emplace_back(std::move(pipe));
      }
    }
    return 0;
  }

  // 读取一个策略组并向已有配置追加规则。
  void from_sync_policy_group(rgw::sal::Driver* driver,
                              const rgw_sync_policy_group& group) {

    // 只有明确启用的组才还原为启用状态。
    bool enabled = (group.status == rgw_sync_policy_group::Status::ENABLED);

    // 每条管道独立还原，保留之前读入的另一组。
    for (auto& pipe : group.pipes) {
      auto& rule = rules.emplace_back();
      rule.from_sync_policy_pipe(driver, pipe, enabled);
    }
  }
};

}

// 只读取由 S3 复制接口维护的两个策略组。
void RGWGetBucketReplication_ObjStore_S3::send_response_data()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  ReplicationConfiguration conf;

  // 桶没有同步策略时保留空配置。
  if (s->bucket->get_info().sync_policy) {
    auto policy = s->bucket->get_info().sync_policy;

    // 按固定组名取出启用规则，忽略不属于本接口的同步组。
    auto iter = policy->groups.find(enabled_group_id);
    if (iter != policy->groups.end()) {
      conf.from_sync_policy_group(driver, iter->second);
    }
    // 停用规则也要返回，以便客户端再次编辑。
    iter = policy->groups.find(disabled_group_id);
    if (iter != policy->groups.end()) {
      conf.from_sync_policy_group(driver, iter->second);
    }
  }

  // 失败时不写成功配置文档。
  if (!op_ret) {
  s->formatter->open_object_section_in_ns("ReplicationConfiguration", XMLNS_AWS_S3);
  conf.dump_xml(s->formatter);
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 读取复制配置并在更新桶策略前完成规则转换。
int RGWPutBucketReplication_ObjStore_S3::get_params(optional_yield y)
{
  RGWXMLParser parser;

  if (!parser.init()){
    return -EINVAL;
  }

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  int r = 0;
  bufferlist data;

  // 限制复制文档字节数，读取失败保留原错误。
  std::tie(r, data) = read_all_input(s, max_size, false);

  if (r < 0)
    return r;

  // 区分 XML 解析错误与后续规则语义错误。
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    return -ERR_MALFORMED_XML;
  }

  ReplicationConfiguration conf;
  try {
    // 按配置根节点解码整份规则列表。
    RGWXMLDecoder::decode_xml("ReplicationConfiguration", conf, &parser);
  } catch (RGWXMLDecoder::err& err) {

    ldpp_dout(this, 5) << "Malformed tagging request: " << err << dendl;
    return -ERR_MALFORMED_XML;
  }

  // 转换完成后才把两个组交给后续桶更新流程。
  r = conf.to_sync_policy_groups(s, driver, &sync_policy_groups);
  if (r < 0) {
    return r;
  }

  // forward requests to meta master zone
  // 非主区域保留原始请求体以便转发。
  if (!driver->is_meta_master()) {
    /* only need to keep this data around if we're not meta master */
    in_data = std::move(data);
  }

  return 0;
}

// 返回复制配置更新结果，无需回显整份规则。
void RGWPutBucketReplication_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

// 删除时仅移除两个专用组，保留其他同步策略。
void RGWDeleteBucketReplication_ObjStore_S3::update_sync_policy(rgw_sync_policy_info *policy)
{
  policy->groups.erase(enabled_group_id);
  policy->groups.erase(disabled_group_id);
}

// 将删除复制配置的结果映射为协议状态。
void RGWDeleteBucketReplication_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

// 解析账户列桶游标与每页桶数。
int RGWListBuckets_ObjStore_S3::get_params(optional_yield y)
{
  auto continuation_token = s->info.args.get_optional("continuation-token");
  // 续传令牌直接作为本次列桶起点。
  if (continuation_token) {
    marker = *continuation_token;
  }

  auto max_buckets = s->info.args.get_optional("max-buckets");
  if (max_buckets) {
    // 页大小必须能完整解析为整数。
    std::optional value = ceph::parse<int64_t>(*max_buckets);
    if (!value) {
      s->err.message = "max-buckets must be an integer";
      return -EINVAL;
    }
    // 显式页大小限制在一至一万之间。
    if (*value < 1 || *value > 10000) {
      s->err.message = "max-buckets must be between 1 and 10000 inclusive";
      return -EINVAL;
    }
    // 通过范围校验后才覆盖操作的默认分页上限。
    limit = *value;
  }
  // TODO: support "prefix" and "bucket-region" params?

  // a request is only considered to be "paginated" if it specifies
  // either "max-buckets" or "continuation-token"
  // 两个分页参数都缺失时保留旧接口的无限制行为。
  if (!continuation_token && !max_buckets) {
    limit = -1; /* no limit */
  }

  return 0;
}

// 为跨批输出打开一个列桶响应。
void RGWListBuckets_ObjStore_S3::send_response_begin(bool has_buckets)
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  dump_start(s);
  // Explicitly use chunked transfer encoding so that we can stream the result
  // to the user without having to wait for the full length of it.
  // 结果总长度尚未知，采用分块传输。
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);

  if (! op_ret) {
    list_all_buckets_start(s);
    dump_owner(s, s->user->get_id(), s->user->get_display_name());
    s->formatter->open_array_section("Buckets");
    // 只有成功打开桶数组后才允许后续批次写入。
    sent_data = true;
  }
}

// 输出一批桶并刷新，保持外层数组打开。
void RGWListBuckets_ObjStore_S3::send_response_data(std::span<const RGWBucketEnt> buckets)
{
  // 初始响应失败时忽略后续批次。
  if (!sent_data)
    return;

  for (const auto& ent : buckets) {
    dump_bucket(s, ent);
  }
  rgw_flush_formatter(s, s->formatter);
}

// 结束桶数组后在同级写出下一页令牌。
void RGWListBuckets_ObjStore_S3::send_response_end()
{
  if (sent_data) {
    s->formatter->close_section(); // Buckets
    // 非空游标才提示客户端继续列桶。
    if (!marker.empty()) {
      s->formatter->dump_string("ContinuationToken", marker);
    }
    list_all_buckets_end(s);
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

int RGWGetUsage_ObjStore_S3::get_params(optional_yield y)
{
  start_date = s->info.args.get("start-date");
  end_date = s->info.args.get("end-date");
  return 0;
}

static void dump_usage_categories_info(Formatter *formatter, const rgw_usage_log_entry& entry, map<string, bool> *categories)
{
  formatter->open_array_section("categories");
  map<string, rgw_usage_data>::const_iterator uiter;
  for (uiter = entry.usage_map.begin(); uiter != entry.usage_map.end(); ++uiter) {
    if (categories && !categories->empty() && !categories->count(uiter->first))
      continue;
    const rgw_usage_data& usage = uiter->second;
    formatter->open_object_section("Entry");
    encode_json("Category", uiter->first, formatter);
    encode_json("BytesSent", usage.bytes_sent, formatter);
    encode_json("BytesReceived", usage.bytes_received, formatter);
    encode_json("Ops", usage.ops, formatter);
    encode_json("SuccessfulOps", usage.successful_ops, formatter);
    formatter->close_section(); // Entry
  }
  formatter->close_section(); // Category
}

static void dump_usage_bucket_info(Formatter *formatter, const std::string& name, const bucket_meta_entry& entry)
{
  formatter->open_object_section("Entry");
  encode_json("Bucket", name, formatter);
  encode_json("Bytes", entry.size, formatter);
  encode_json("Bytes_Rounded", entry.size_rounded, formatter);
  formatter->close_section(); // entry
}

void RGWGetUsage_ObjStore_S3::send_response()
{
  if (op_ret < 0)
    set_req_state_err(s, op_ret);
  dump_errno(s);

  // Explicitly use chunked transfer encoding so that we can stream the result
  // to the user without having to wait for the full length of it.
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);
  dump_start(s);
  if (op_ret < 0)
    return;

  Formatter *formatter = s->formatter;
  string last_owner;
  bool user_section_open = false;

  formatter->open_object_section("Usage");
  if (show_log_entries) {
    formatter->open_array_section("Entries");
  }
  map<rgw_user_bucket, rgw_usage_log_entry>::iterator iter;
  for (iter = usage.begin(); iter != usage.end(); ++iter) {
    const rgw_user_bucket& ub = iter->first;
    const rgw_usage_log_entry& entry = iter->second;

    if (show_log_entries) {
      if (ub.user.compare(last_owner) != 0) {
        if (user_section_open) {
          formatter->close_section();
          formatter->close_section();
        }
        formatter->open_object_section("User");
        formatter->dump_string("Owner", ub.user);
        formatter->open_array_section("Buckets");
        user_section_open = true;
        last_owner = ub.user;
      }
      formatter->open_object_section("Bucket");
      formatter->dump_string("Bucket", ub.bucket);
      utime_t ut(entry.epoch, 0);
      ut.gmtime(formatter->dump_stream("Time"));
      formatter->dump_int("Epoch", entry.epoch);

      dump_usage_categories_info(formatter, entry, &categories);

      formatter->open_object_section("s3select");
      if (categories.empty() || categories.count("s3select")) {
        encode_json("BytesProcessed", entry.s3select_usage.bytes_processed, formatter);
        encode_json("BytesReturned", entry.s3select_usage.bytes_returned, formatter);
      }
      formatter->close_section(); // s3select

      formatter->close_section(); // bucket
    }

    summary_map[ub.user].aggregate(entry, &categories);
  }

  if (show_log_entries) {
     if (user_section_open) {
       formatter->close_section(); // buckets
       formatter->close_section(); //user
     }
     formatter->close_section(); // entries
   }

   if (show_log_sum) {
     formatter->open_array_section("Summary");
     map<string, rgw_usage_log_entry>::iterator siter;
     for (siter = summary_map.begin(); siter != summary_map.end(); ++siter) {
       const rgw_usage_log_entry& entry = siter->second;
       formatter->open_object_section("User");
       formatter->dump_string("User", siter->first);
       dump_usage_categories_info(formatter, entry, &categories);
       rgw_usage_data total_usage;
       entry.sum(total_usage, categories);
       formatter->open_object_section("Total");
       encode_json("BytesSent", total_usage.bytes_sent, formatter);
       encode_json("BytesReceived", total_usage.bytes_received, formatter);
       encode_json("Ops", total_usage.ops, formatter);
       encode_json("SuccessfulOps", total_usage.successful_ops, formatter);
       encode_json("BytesProcessed", entry.s3select_usage.bytes_processed, formatter);
       encode_json("BytesReturned", entry.s3select_usage.bytes_returned, formatter);
       formatter->close_section(); // total
       formatter->close_section(); // user
     }

     if (s->cct->_conf->rgw_rest_getusage_op_compat) {
       formatter->open_object_section("Stats");
     }

     // send info about quota config
     auto user_info = s->user->get_info();
     encode_json("QuotaMaxBytes", user_info.quota.user_quota.max_size, formatter);
     encode_json("QuotaMaxBuckets", user_info.max_buckets, formatter);
     encode_json("QuotaMaxObjCount", user_info.quota.user_quota.max_objects, formatter);
     encode_json("QuotaMaxBytesPerBucket", user_info.quota.bucket_quota.max_size, formatter);
     encode_json("QuotaMaxObjCountPerBucket", user_info.quota.bucket_quota.max_objects, formatter);
     // send info about user's capacity utilization
     encode_json("TotalBytes", stats.size, formatter);
     encode_json("TotalBytesRounded", stats.size_rounded, formatter);
     encode_json("TotalEntries", stats.num_objects, formatter);

     if (s->cct->_conf->rgw_rest_getusage_op_compat) {
       formatter->close_section(); //Stats
     }

     formatter->close_section(); // summary
   }

  formatter->open_array_section("CapacityUsed");
  formatter->open_object_section("User");
  formatter->open_array_section("Buckets");
  for (const auto& biter : buckets_usage) {
    const bucket_meta_entry& entry = biter.second;
    dump_usage_bucket_info(formatter, biter.first, entry);
  }
  formatter->close_section(); // Buckets
  formatter->close_section(); // User
  formatter->close_section(); // CapacityUsed

  formatter->close_section(); // usage
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 两版对象列表共用筛选、数量和系统扩展参数。
int RGWListBucket_ObjStore_S3::get_common_params()
{
  // 版本子资源决定后续游标与响应结构。
  list_versions = s->info.args.exists("versions");
  prefix = s->info.args.get("prefix");

  // non-standard
  // 无序枚举需要显式开启。
  s->info.args.get_bool("allow-unordered", &allow_unordered, false);
  delimiter = s->info.args.get("delimiter");
  max_keys = s->info.args.get("max-keys");
  // 先校验每页上限，失败时不再解析分片。
  op_ret = parse_max_keys();
  if (op_ret < 0) {
   return op_ret;
  }
  encoding_type = s->info.args.get("encoding-type");
  // 自选索引分片和扩展容器只在系统请求分支解析。
  if (s->system_request) {
    s->info.args.get_bool("objs-container", &objs_container, false);
    const char *shard_id_str = s->info.env->get("HTTP_RGWX_SHARD_ID");
    if (shard_id_str) {
      string err;
      // 分片头按十进制严格解析，非法值不会回退到默认分片。
      shard_id = strict_strtol(shard_id_str, 10, &err);
      if (!err.empty()) {
        ldpp_dout(this, 5) << "bad shard id specified: " << shard_id_str << dendl;
        return -EINVAL;
      }
    } else {
     // 未指定头时使用请求已解析出的桶实例分片。
     shard_id = s->bucket_instance_shard_id;
    }
  }

  // Parse x-amz-optional-object-attributes header.
  // 可选属性列表中明确要求恢复状态才输出该信息。
  const char* opt_attrs = s->info.env->get("HTTP_X_AMZ_OPTIONAL_OBJECT_ATTRIBUTES");
  if (opt_attrs) {
    auto tokens = ceph::split(opt_attrs, ", ");
    fetch_restore_status =
        std::find(tokens.begin(), tokens.end(), "RestoreStatus") != tokens.end();
  }

  return 0;
}

// 第一版按是否列版本选择单字段或复合游标。
int RGWListBucket_ObjStore_S3::get_params(optional_yield y)
{
  int ret = get_common_params();
  if (ret < 0) {
    return ret;
  }
  // 普通列表只需键名，版本列表还要定位同名键的具体版本。
  if (!list_versions) {
    marker = s->info.args.get("marker");
  } else {
    marker.name = s->info.args.get("key-marker");
    marker.instance = s->info.args.get("version-id-marker");
  }
  return 0;
}

// 第二版优先采用续传令牌，并分别记录参数是否出现。
int RGWListBucket_ObjStore_S3v2::get_params(optional_yield y)
{
int ret = get_common_params();
if (ret < 0) {
  return ret;
}
// 第二版默认省略每个对象的所有者。
s->info.args.get_bool("fetch-owner", &fetchOwner, false);
startAfter = s->info.args.get("start-after", &start_after_exist);
continuation_token = s->info.args.get("continuation-token", &continuation_token_exist);
// 只有令牌缺失才采用起始键，即使显式令牌为空也优先。
if(!continuation_token_exist) {
  marker = startAfter;
} else {
  marker = continuation_token;
}
return 0;
}

/**
 * Emit <RestoreStatus> XML element for a listing entry.
 * Only emits for RestoreAlreadyInProgress and CloudRestored states.
 */
// 根据桶索引中的恢复状态决定是否附加恢复信息。
static void dump_restore_status(req_state* s,
                                const rgw_bucket_dir_entry_meta& meta)
{
  using RGWRestoreStatus = rgw::sal::RGWRestoreStatus;
  auto status = static_cast<RGWRestoreStatus>(meta.restore_status);

  // 未在恢复或已恢复状态的条目省略整个节点。
  if (status != RGWRestoreStatus::RestoreAlreadyInProgress &&
      status != RGWRestoreStatus::CloudRestored) {
    return;
  }

  bool in_progress = (status == RGWRestoreStatus::RestoreAlreadyInProgress);
  s->formatter->open_object_section("RestoreStatus");
  s->formatter->dump_bool("IsRestoreInProgress", in_progress);
  // 恢复完成且到期时间非零时才输出截止时间。
  if (!in_progress && meta.restore_expiry_date != ceph::real_time{}) {
    dump_time(s, "RestoreExpiryDate", meta.restore_expiry_date);
  }
  s->formatter->close_section(); // RestoreStatus
}

// 输出版本列表共享的桶、筛选条件与公共前缀。
void RGWListBucket_ObjStore_S3::send_common_versioned_response()
{
  if (!s->bucket_tenant.empty()) {
    s->formatter->dump_string("Tenant", s->bucket_tenant);
  }
  s->formatter->dump_string("Name", s->bucket_name);
  s->formatter->dump_string("Prefix", prefix);
  s->formatter->dump_int("MaxKeys", max);
  if (!delimiter.empty()) {
    s->formatter->dump_string("Delimiter", delimiter);
  }
  // 每页上限为零时对外不声明截断。
  s->formatter->dump_string("IsTruncated", (max && is_truncated ? "true"
              : "false"));

  if (!common_prefixes.empty()) {
      map<string, bool>::iterator pref_iter;
      // 每个已合并的前缀独立输出，按请求决定是否编码。
      for (pref_iter = common_prefixes.begin();
      pref_iter != common_prefixes.end(); ++pref_iter) {
      s->formatter->open_array_section("CommonPrefixes");
      dump_urlsafe(s, encode_key, "Prefix", pref_iter->first, false);

      s->formatter->close_section();
      }
    }
  }

// 第一版版本列表用键和版本号共同标记分页边界。
void RGWListBucket_ObjStore_S3::send_versioned_response()
{
  s->formatter->open_object_section_in_ns("ListVersionsResult", XMLNS_AWS_S3);
  // 在输出公共前缀之前确定键名编码。
  if (strcasecmp(encoding_type.c_str(), "url") == 0) {
    s->formatter->dump_string("EncodingType", "url");
    encode_key = true;
  }
  RGWListBucket_ObjStore_S3::send_common_versioned_response();
  s->formatter->dump_string("KeyMarker", marker.name);
  s->formatter->dump_string("VersionIdMarker", marker.instance);
  // 页面截断并且存在后继位置时才返回下一对游标。
  if (is_truncated && !next_marker.empty()) {
    dump_urlsafe(s ,encode_key, "NextKeyMarker", next_marker.name);
    // 下一页游标的实例为空时写出字面量 null。
    if (next_marker.instance.empty()) {
      s->formatter->dump_string("NextVersionIdMarker", "null");
    }
    else {
      s->formatter->dump_string("NextVersionIdMarker", next_marker.instance);
    }
  }

  // 版本条目只在操作成功后填充。
  if (op_ret >= 0) {
    // 系统请求可要求额外包裹条目数组。
    if (objs_container) {
      s->formatter->open_array_section("Entries");
    }

    vector<rgw_bucket_dir_entry>::iterator iter;
    // 每个索引条目按删除标记或普通版本选择节点。
    for (iter = objs.begin(); iter != objs.end(); ++iter) {
      const char *section_name = (iter->is_delete_marker() ? "DeleteMarker"
          : "Version");
      s->formatter->open_object_section(section_name);
      if (objs_container) {
        s->formatter->dump_bool("IsDeleteMarker", iter->is_delete_marker());
      }
      rgw_obj_key key(iter->key);
      dump_urlsafe(s ,encode_key, "Key", key.name);
      string version_id = key.instance;
      // 没有实例号的历史对象也必须输出版本标识。
      if (version_id.empty()) {
        version_id = "null";
      }
      // 额外的版本序号、内部标签和纳秒时间仅供系统请求。
      if (s->system_request) {
        if (iter->versioned_epoch > 0) {
          s->formatter->dump_int("VersionedEpoch", iter->versioned_epoch);
        }
        s->formatter->dump_string("RgwxTag", iter->tag);
        utime_t ut(iter->meta.mtime);
        ut.gmtime_nsec(s->formatter->dump_stream("RgwxMtime"));
      }
      s->formatter->dump_string("VersionId", version_id);
      s->formatter->dump_bool("IsLatest", iter->is_current());
      dump_time_exact_seconds(s, "LastModified", iter->meta.mtime);
      // 删除标记没有可报告的数据长度、摘要或恢复信息。
      if (!iter->is_delete_marker()) {
        s->formatter->dump_format("ETag", "\"%s\"", iter->meta.etag.c_str());
        // 返回计费字节数，存储类别转换为规范名称。
        s->formatter->dump_int("Size", iter->meta.accounted_size);
        auto& storage_class = rgw_placement_rule::get_canonical_storage_class(iter->meta.storage_class);
        s->formatter->dump_string("StorageClass", storage_class.c_str());
        if (fetch_restore_status) {
          dump_restore_status(s, iter->meta);
        }
      }
      // 两种版本条目均返回所有者和对象类型。
      dump_owner(s, iter->meta.owner, iter->meta.owner_display_name);
      // 可追加类型由条目元数据决定，与版本是否最新无关。
      if (iter->meta.appendable) {
        s->formatter->dump_string("Type", "Appendable");
      } else {
        s->formatter->dump_string("Type", "Normal");
      }
      s->formatter->close_section(); // Version/DeleteMarker
    }
    if (objs_container) {
      s->formatter->close_section(); // Entries
    }
    s->formatter->close_section(); // ListVersionsResult
  }
  rgw_flush_formatter_and_reset(s, s->formatter);
}


// 输出普通列表的筛选参数、截断标志及公共前缀。
void RGWListBucket_ObjStore_S3::send_common_response()
{
  if (!s->bucket_tenant.empty()) {
    s->formatter->dump_string("Tenant", s->bucket_tenant);
  }
  s->formatter->dump_string("Name", s->bucket_name);
  s->formatter->dump_string("Prefix", prefix);
  s->formatter->dump_int("MaxKeys", max);
  // 分隔符非空时依照请求的键编码方式返回。
  if (!delimiter.empty()) {
    dump_urlsafe(s, encode_key, "Delimiter", delimiter, false);
  }
  s->formatter->dump_string("IsTruncated", (max && is_truncated ? "true"
              : "false"));

    // 分组后的前缀独立于对象条目输出。
    if (!common_prefixes.empty()) {
      map<string, bool>::iterator pref_iter;
      for (pref_iter = common_prefixes.begin();
      pref_iter != common_prefixes.end(); ++pref_iter) {
      s->formatter->open_array_section("CommonPrefixes");
      dump_urlsafe(s, encode_key, "Prefix", pref_iter->first, false);
      s->formatter->close_section();
      }
    }
  }

// 第一版先发送状态，再按普通或版本列表组织正文。
void RGWListBucket_ObjStore_S3::send_response()
{
  if (op_ret < 0) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);

  // Explicitly use chunked transfer encoding so that we can stream the result
  // to the user without having to wait for the full length of it.
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);
  dump_start(s);
  // 出错后不再开始成功列表。
  if (op_ret < 0) {
    return;
  }
  // 版本列表自行完成刷新，返回后不重复输出。
  if (list_versions) {
    send_versioned_response();
    return;
  }

  s->formatter->open_object_section_in_ns("ListBucketResult", XMLNS_AWS_S3);
  if (strcasecmp(encoding_type.c_str(), "url") == 0) {
    s->formatter->dump_string("EncodingType", "url");
    encode_key = true;
  }
  
  RGWListBucket_ObjStore_S3::send_common_response();
  
  if (op_ret >= 0) {
    // JSON 共用一个数组，XML 为每个对象重复节点。
    if (s->format == RGWFormat::JSON) {
      s->formatter->open_array_section("Contents");
    }
    vector<rgw_bucket_dir_entry>::iterator iter;
    // 逐条从索引键还原用户可见的对象名。
    for (iter = objs.begin(); iter != objs.end(); ++iter) {

      rgw_obj_key key(iter->key);
      /* conditionally format JSON in the obvious way--I'm unsure if
       * AWS actually does this */
      if (s->format == RGWFormat::XML) {
	s->formatter->open_array_section("Contents");
      } else {
	// json
	s->formatter->open_object_section("dummy");
      }
      dump_urlsafe(s ,encode_key, "Key", key.name);
      dump_time_exact_seconds(s, "LastModified", iter->meta.mtime);
      s->formatter->dump_format("ETag", "\"%s\"", iter->meta.etag.c_str());
      // 大小取计费字节，时间按整秒输出。
      s->formatter->dump_int("Size", iter->meta.accounted_size);
      auto& storage_class = rgw_placement_rule::get_canonical_storage_class(iter->meta.storage_class);
      s->formatter->dump_string("StorageClass", storage_class.c_str());
      // 只在客户端请求可选属性时追加恢复信息。
      if (fetch_restore_status) {
        dump_restore_status(s, iter->meta);
      }
      dump_owner(s, iter->meta.owner, iter->meta.owner_display_name);
      // 系统请求额外获得索引条目的内部标签。
      if (s->system_request) {
	s->formatter->dump_string("RgwxTag", iter->tag);
      }
      if (iter->meta.appendable) {
	s->formatter->dump_string("Type", "Appendable");
	} else {
	s->formatter->dump_string("Type", "Normal");
      }
      // JSON has one extra section per element
      s->formatter->close_section();
    } // foreach obj
    if (s->format == RGWFormat::JSON) {
      s->formatter->close_section();
    }
  }
  s->formatter->dump_string("Marker", marker.name);
  // 列表被截断且游标有效时才给出续列位置。
  if (is_truncated && !next_marker.empty()) {
    dump_urlsafe(s, encode_key, "NextMarker", next_marker.name);
  }
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
} /* RGWListBucket_ObjStore_S3::send_response() */

// 第二版版本列表使用键与版本两种续传令牌。
void RGWListBucket_ObjStore_S3v2::send_versioned_response()
{
  s->formatter->open_object_section_in_ns("ListVersionsResult", XMLNS_AWS_S3);
  // 先写出公共版本字段，再分别报告本次使用的两个游标。
  RGWListBucket_ObjStore_S3v2::send_common_versioned_response();
  s->formatter->dump_string("KeyContinuationToken", marker.name);
  s->formatter->dump_string("VersionIdContinuationToken", marker.instance);
  // 仅截断页返回下一对令牌。
  if (is_truncated && !next_marker.empty()) {
    s->formatter->dump_string("NextKeyContinuationToken", next_marker.name);
    s->formatter->dump_string("NextVersionIdContinuationToken", next_marker.instance);
  }

  // 此处在公共版本字段写出后才启用后续键名编码。
  if (strcasecmp(encoding_type.c_str(), "url") == 0) {
    s->formatter->dump_string("EncodingType", "url");
    encode_key = true;
  }

  if (op_ret >= 0) {
    if (objs_container) {
      s->formatter->open_array_section("Entries");
    }

    vector<rgw_bucket_dir_entry>::iterator iter;
    // 此版本列表以 DeleteContinuationToken 标识删除条目。
    for (iter = objs.begin(); iter != objs.end(); ++iter) {
      const char *section_name = (iter->is_delete_marker() ? "DeleteContinuationToken"
          : "Version");
      s->formatter->open_object_section(section_name);
      if (objs_container) {
        s->formatter->dump_bool("IsDeleteContinuationToken", iter->is_delete_marker());
      }
      rgw_obj_key key(iter->key);
      dump_urlsafe(s, encode_key, "Key", key.name);
      string version_id = key.instance;
      // 空实例按 S3 的空版本约定输出。
      if (version_id.empty()) {
        version_id = "null";
      }
      // 内部同步所需的高精度时间不向普通请求发送。
      if (s->system_request) {
        if (iter->versioned_epoch > 0) {
          s->formatter->dump_int("VersionedEpoch", iter->versioned_epoch);
        }
        s->formatter->dump_string("RgwxTag", iter->tag);
        utime_t ut(iter->meta.mtime);
        ut.gmtime_nsec(s->formatter->dump_stream("RgwxMtime"));
      }
      s->formatter->dump_string("VersionId", version_id);
      s->formatter->dump_bool("IsLatest", iter->is_current());
      dump_time_exact_seconds(s, "LastModified", iter->meta.mtime);
      // 只有数据版本才输出摘要、计费大小和恢复状态。
      if (!iter->is_delete_marker()) {
        s->formatter->dump_format("ETag", "\"%s\"", iter->meta.etag.c_str());
        s->formatter->dump_int("Size", iter->meta.accounted_size);
        auto& storage_class = rgw_placement_rule::get_canonical_storage_class(iter->meta.storage_class);
        s->formatter->dump_string("StorageClass", storage_class.c_str());
        if (fetch_restore_status) {
          dump_restore_status(s, iter->meta);
        }
      }
      // 所有者由第二版的显式请求开关控制。
      if (fetchOwner == true) {
        dump_owner(s, iter->meta.owner, iter->meta.owner_display_name);
      }
      s->formatter->close_section();
    }


    if (objs_container) {
      s->formatter->close_section();
    }

     // 此路径在公共前缀循环内写出条目数和可选起始键。
     if (!common_prefixes.empty()) {
      map<string, bool>::iterator pref_iter;
      for (pref_iter = common_prefixes.begin();
      pref_iter != common_prefixes.end(); ++pref_iter) {
      s->formatter->open_array_section("CommonPrefixes");
      dump_urlsafe(s, encode_key, "Prefix", pref_iter->first, false);

      // 此处只计对象条数，与普通第二版列表的计数范围不同。
      s->formatter->dump_int("KeyCount",objs.size());
      if (start_after_exist) {
        s->formatter->dump_string("StartAfter", startAfter);
      }
      s->formatter->close_section();
      }
    }

    s->formatter->close_section();
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 第二版普通列表在条目之后返回分页信息。
void RGWListBucket_ObjStore_S3v2::send_response()
{
  if (op_ret < 0) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);

  // Explicitly use chunked transfer encoding so that we can stream the result
  // to the user without having to wait for the full length of it.
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);
  dump_start(s);
  // 错误状态发送后停止生成列表。
  if (op_ret < 0) {
    return;
  }
  // 版本请求交给使用复合令牌的响应路径。
  if (list_versions) {
    send_versioned_response();
    return;
  }

  s->formatter->open_object_section_in_ns("ListBucketResult", XMLNS_AWS_S3);
  if (strcasecmp(encoding_type.c_str(), "url") == 0) {
    s->formatter->dump_string("EncodingType", "url");
    encode_key = true;
  }

  // 公共前缀和后续对象键共用已选编码。
  RGWListBucket_ObjStore_S3::send_common_response();
  if (op_ret >= 0) {
    vector<rgw_bucket_dir_entry>::iterator iter;
    // 每条索引记录生成一个对象节点。
    for (iter = objs.begin(); iter != objs.end(); ++iter) {
      rgw_obj_key key(iter->key);
      s->formatter->open_array_section("Contents");
      dump_urlsafe(s, encode_key, "Key", key.name);
      dump_time_exact_seconds(s, "LastModified", iter->meta.mtime);
      s->formatter->dump_format("ETag", "\"%s\"", iter->meta.etag.c_str());
      s->formatter->dump_int("Size", iter->meta.accounted_size);
      auto& storage_class = rgw_placement_rule::get_canonical_storage_class(iter->meta.storage_class);
      s->formatter->dump_string("StorageClass", storage_class.c_str());
      // 恢复信息和所有者由两个独立选项控制。
      if (fetch_restore_status) {
        dump_restore_status(s, iter->meta);
      }
      if (fetchOwner == true) {
        dump_owner(s, iter->meta.owner, iter->meta.owner_display_name);
      }
      // 内部标签仍只对系统请求可见。
      if (s->system_request) {
        s->formatter->dump_string("RgwxTag", iter->tag);
      }
      if (iter->meta.appendable) {
        s->formatter->dump_string("Type", "Appendable");
      } else {
        s->formatter->dump_string("Type", "Normal");
      }
      s->formatter->close_section();
    }
  }
  // 请求携带的令牌与下一页令牌分别回显。
  if (continuation_token_exist) {
    s->formatter->dump_string("ContinuationToken", continuation_token);
  }
  if (is_truncated && !next_marker.empty()) {
    s->formatter->dump_string("NextContinuationToken", next_marker.name);
  }
  // 普通第二版列表把每个公共前缀也计作一项。
  s->formatter->dump_int("KeyCount", objs.size() + common_prefixes.size());
  if (start_after_exist) {
    s->formatter->dump_string("StartAfter", startAfter);
  }
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}


// 同时报告桶的放置目标和区域组对应的接口名称。
void RGWGetBucketLocation_ObjStore_S3::send_response()
{
  dump_errno(s);
  // 放置目标直接取自桶信息，不依赖后续区域组查询成功。
  dump_header(s, "x-rgw-bucket-placement-target", 
    s->bucket->get_info().placement_rule.name);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  std::unique_ptr<rgw::sal::ZoneGroup> zonegroup;
  string api_name;

  // 按桶记录的区域组标识查询对外名称。
  int ret = driver->get_zonegroup(s->bucket->get_info().zonegroup, &zonegroup);
  if (ret >= 0) {
    api_name = zonegroup->get_api_name();
  } else  {
    // 查询失败时非默认组回退到标识，默认组保留空位置。
    if (s->bucket->get_info().zonegroup != "default") {
      api_name = s->bucket->get_info().zonegroup;
    }
  }

  s->formatter->dump_format_ns("LocationConstraint", XMLNS_AWS_S3,
			       "%s", api_name.c_str());
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 返回桶的版本控制配置，保留从未启用与已暂停的区别。
void RGWGetBucketVersioning_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  s->formatter->open_object_section_in_ns("VersioningConfiguration", XMLNS_AWS_S3);
  // 只有已进入版本控制的桶才返回状态和多因素删除开关。
  if (versioned) {
    const char *status = (versioning_enabled ? "Enabled" : "Suspended");
    s->formatter->dump_string("Status", status);
    const char *mfa_status = (mfa_enabled ? "Enabled" : "Disabled");
    s->formatter->dump_string("MfaDelete", mfa_status);
  }
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 保存版本配置的解码结果，供请求参数阶段统一检查。
struct ver_config_status {
  // 暂停为初值，遇到非法状态会另设无效标记。
  int status{VersioningSuspended};

  // 多因素删除需要区分未要求变更与显式关闭。
  enum MFAStatus {
    // 未提供有效开关时保留未知状态。
    MFA_UNKNOWN,
    // 请求明确关闭删除时的多因素验证。
    MFA_DISABLED,
    // 请求明确开启删除时的多因素验证。
    MFA_ENABLED,
  } mfa_status{MFA_UNKNOWN};
  // 单独保留无法识别的开关值导致的错误。
  int retcode{0};

  // 版本状态必须有效，多因素删除字段可以缺省。
  void decode_xml(XMLObj *obj) {
    string status_str;
    string mfa_str;
    RGWXMLDecoder::decode_xml("Status", status_str, obj);
    if (status_str == "Enabled") {
      status = VersioningEnabled;
    } else if (status_str != "Suspended") {
      // 除启用和暂停外的值都标为无效。
      status = VersioningStatusInvalid;
    }


    // 只有出现可选字段时才尝试改变多因素删除设置。
    if (RGWXMLDecoder::decode_xml("MfaDelete", mfa_str, obj)) {
      if (mfa_str == "Enabled") {
        mfa_status = MFA_ENABLED;
      } else if (mfa_str == "Disabled") {
        mfa_status = MFA_DISABLED;
      } else {
        // 非法值与缺省值都保持未知，通过错误码区分。
        retcode = -EINVAL;
      }
    }
  }
};

// 解析版本控制变更并保留转发所需的文档。
int RGWSetBucketVersioning_ObjStore_S3::get_params(optional_yield y)
{
  int r = 0;
  bufferlist data;
  // 对配置正文施加参数字节上限。
  std::tie(r, data) =
    read_all_input(s, s->cct->_conf->rgw_max_put_param_size, false);
  if (r < 0) {
    return r;
  }

  RGWXMLDecoder::XMLParser parser;
  // 初始化失败属于内部错误，文档解析失败属于参数错误。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
    return -EIO;
  }

  char* buf = data.c_str();
  if (!parser.parse(buf, data.length(), 1)) {
    ldpp_dout(this, 10) << "NOTICE: failed to parse data: " << buf << dendl;
    r = -EINVAL;
    return r;
  }

  ver_config_status status_conf;

  // 缺少版本配置根节点时不能采用结构初值。
  if (!RGWXMLDecoder::decode_xml("VersioningConfiguration", status_conf, &parser)) {
    ldpp_dout(this, 10) << "NOTICE: bad versioning config input" << dendl;
    return -EINVAL;
  }

  // 仅非主区域复制正文用于元数据转发。
  if (!driver->is_meta_master()) {
    /* only need to keep this data around if we're not meta master */
    in_data.append(data);
  }

  versioning_status = status_conf.status;
  // 无效版本状态先记错，后续仍解析多因素开关。
  if (versioning_status == VersioningStatusInvalid) {
    r = -EINVAL;
  }

  // 单独记录是否要求变更，避免缺省字段关闭已有设置。
  if (status_conf.mfa_status != ver_config_status::MFA_UNKNOWN) {
    mfa_set_status = true;
    switch (status_conf.mfa_status) {
      case ver_config_status::MFA_DISABLED:
        mfa_status = false;
        break;
      case ver_config_status::MFA_ENABLED:
        mfa_status = true;
        break;
      default:
        ldpp_dout(this, 0) << "ERROR: RGWSetBucketVersioning_ObjStore_S3::get_params(optional_yield y): unexpected switch case mfa_status=" << status_conf.mfa_status << dendl;
        r = -EIO;
    }
  } else if (status_conf.retcode < 0) {
    // 未得到有效开关时仍需传播解码阶段记录的错误。
    r = status_conf.retcode;
  }
  return r;
}

// 版本配置更新只返回最终状态。
void RGWSetBucketVersioning_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
}

// 校验网站配置的跳转方式、索引文档及路由数量。
int RGWSetBucketWebsite_ObjStore_S3::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;

  int r = 0;
  bufferlist data;
  // 限长读取网站文档，保留原始内容供后续使用。
  std::tie(r, data) = read_all_input(s, max_size, false);

  if (r < 0) {
    return r;
  }

  in_data.append(data);

  RGWXMLDecoder::XMLParser parser;
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
    return -EIO;
  }

  char* buf = data.c_str();
  if (!parser.parse(buf, data.length(), 1)) {
    ldpp_dout(this, 5) << "failed to parse xml: " << buf << dendl;
    return -EINVAL;
  }

  try {
    // 网站配置根节点为必需项，解码异常转换为参数错误。
    RGWXMLDecoder::decode_xml("WebsiteConfiguration", website_conf, &parser, true);
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "unexpected xml: " << buf << dendl;
    return -EINVAL;
  }

  // 全站重定向必须给出主机，其余配置必须提供非空首页后缀。
  if (website_conf.is_redirect_all && website_conf.redirect_all.hostname.empty()) {
    s->err.message = "A host name must be provided to redirect all requests (e.g. \"example.com\").";
    ldpp_dout(this, 5) << s->err.message << dendl;
    return -EINVAL;
  } else if (!website_conf.is_redirect_all && !website_conf.is_set_index_doc) {
    s->err.message = "A value for IndexDocument Suffix must be provided if RedirectAllRequestsTo is empty";
    ldpp_dout(this, 5) << s->err.message << dendl;
    return -EINVAL;
  } else if (!website_conf.is_redirect_all && website_conf.is_set_index_doc &&
             website_conf.index_doc_suffix.empty()) {
    s->err.message = "The IndexDocument Suffix is not well formed";
    ldpp_dout(this, 5) << s->err.message << dendl;
    return -EINVAL;
  }

#define WEBSITE_ROUTING_RULES_MAX_NUM      50
  // 负配置回退到五十条规则，零则不允许任何规则。
  int max_num = s->cct->_conf->rgw_website_routing_rules_max_num;
  if (max_num < 0) {
    max_num = WEBSITE_ROUTING_RULES_MAX_NUM;
  }
  int routing_rules_num = website_conf.routing_rules.rules.size();
  // 超限时回报实际条数和生效的上限。
  if (routing_rules_num > max_num) {
    ldpp_dout(this, 4) << "An website routing config can have up to "
                     << max_num
                     << " rules, request website routing rules num: "
                     << routing_rules_num << dendl;
    s->err.message = std::to_string(routing_rules_num) +" routing rules provided, the number of routing rules in a website configuration is limited to "
                     + std::to_string(max_num)
                     + ".";
    return -ERR_INVALID_WEBSITE_ROUTING_RULES_ERROR;
  }

  return 0;
}

// 只有网站配置写入失败时才改写请求错误。
void RGWSetBucketWebsite_ObjStore_S3::send_response()
{
  if (op_ret < 0)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
}

// 网站配置删除成功映射为无正文响应。
void RGWDeleteBucketWebsite_ObjStore_S3::send_response()
{
  if (op_ret == 0) {
    op_ret = STATUS_NO_CONTENT;
  }
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
}

// 网站配置读取成功后才序列化桶内保存的规则。
void RGWGetBucketWebsite_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  // 失败时响应头已结束，不再访问配置。
  if (op_ret < 0) {
    return;
  }

  RGWBucketWebsiteConf& conf = s->bucket->get_info().website_conf;

  s->formatter->open_object_section_in_ns("WebsiteConfiguration", XMLNS_AWS_S3);
  conf.dump_xml(s->formatter);
  s->formatter->close_section(); // WebsiteConfiguration
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 用响应头报告桶内对象数和使用字节数。
static void dump_bucket_metadata(req_state *s,
                                 RGWStorageStats& stats)
{
  dump_header(s, "X-RGW-Object-Count", static_cast<long long>(stats.num_objects));
  dump_header(s, "X-RGW-Bytes-Used", static_cast<long long>(stats.size));
}

// 只有查询显式要求统计时才设置读取标志。
int RGWStatBucket_ObjStore_S3::get_params(optional_yield y)
{
  report_stats = s->info.args.exists("read-stats");

  return 0;
}

// 桶状态请求按统计选项与所有者身份决定返回哪些扩展头。
void RGWStatBucket_ObjStore_S3::send_response()
{
  if (op_ret >= 0) {
    // 普通探测不要求输出对象数量和容量。
    if (report_stats) {
      dump_bucket_metadata(s, stats);
    }
    // only bucket's owner is allowed to get the quota settings of the account
    // 配额信息仅向桶所有者公开。
    if (s->auth.identity->is_owner_of(s->bucket->get_owner())) {
      const auto& user_info = s->user->get_info();
      const auto& bucket_quota = s->bucket->get_info().quota; // bucket quota

      dump_header(s, "X-RGW-Quota-Max-Buckets", static_cast<long long>(user_info.max_buckets));
      // 用户和桶的容量、对象数上限分别受各自开关控制。
      if (user_info.quota.user_quota.enabled) {
        dump_header(s, "X-RGW-Quota-User-Size", static_cast<long long>(user_info.quota.user_quota.max_size));
        dump_header(s, "X-RGW-Quota-User-Objects", static_cast<long long>(user_info.quota.user_quota.max_objects));
      }
      if (bucket_quota.enabled) {
        dump_header(s, "X-RGW-Quota-Bucket-Size", static_cast<long long>(bucket_quota.max_size));
        dump_header(s, "X-RGW-Quota-Bucket-Objects", static_cast<long long>(bucket_quota.max_objects));
      }
    }
  }

  // 把操作结果统一映射到无对象正文的响应。
  set_req_state_err(s, op_ret);
  dump_errno(s);

  end_header(s, this);
  dump_start(s);
}

// 从显式授权头或预定义访问控制列表构造写入策略。
static int create_s3_policy(req_state *s, rgw::sal::Driver* driver,
			    RGWAccessControlPolicy& policy,
			    const ACLOwner& owner)
{
  if (s->has_acl_header) {
    // 两种授权形式同时出现时拒绝请求。
    if (!s->canned_acl.empty())
      return -ERR_INVALID_REQUEST;

    // 显式授权需要驱动参与解析被授权者。
    return rgw::s3::create_policy_from_headers(s, s->yield, driver, owner,
                                               *s->info.env, policy);
  }

  // 预定义授权还要结合桶所有者和对象所有权模式。
  return rgw::s3::create_canned_acl(owner, s->bucket_owner,
                                    s->bucket_object_ownership,
                                    s->canned_acl, policy, s->err.message);
}

// 专用位置节点在结束标签处保存文本。
class RGWLocationConstraint : public XMLObj
{
public:
  // 构造时位置字符串保持为空。
  RGWLocationConstraint() {}
  // 文本随节点析构自动释放。
  ~RGWLocationConstraint() override {}
  // 缺少元素名时不接受当前节点。
  bool xml_end(const char *el) override {
    if (!el)
      return false;

    location_constraint = get_data();

    return true;
  }

  // 保存节点内容，尚未拆分区域和放置目标。
  string location_constraint;
};

// BucketIndex
// 桶索引节点缓存解析树中两个可选子节点的位置。
struct RGWCreateBucketIndex : XMLObj {
  // 指向索引类型节点，存在索引配置时必须提供。
  XMLObj* type = nullptr;
  // 分片数可省略，由建桶参数阶段验证范围。
  XMLObj* num_shards = nullptr;

  // 等子节点全部解析后再查找类型和分片数。
  bool xml_end(const char*) override {
    type = find_first("Type");
    num_shards = find_first("NumShards");
    return true;
  }
};

// CreateBucketConfiguration
// 建桶根节点把位置约束和索引配置交给参数解析阶段。
struct RGWCreateBucketConfig : XMLObj {
  // 位置约束通过普通文本节点读取。
  XMLObj* location_constraint = nullptr;
  // 索引节点由下方工厂分配为专用类型。
  RGWCreateBucketIndex* index = nullptr;

  // 只借用解析树内的节点，结构缺失留给调用者判断。
  bool xml_end(const char*) override {
    location_constraint = find_first("LocationConstraint");
    index = static_cast<RGWCreateBucketIndex*>(find_first("BucketIndex"));
    return true;
  }
};

// 根据元素名为建桶文档分配对应的解析节点。
class RGWCreateBucketParser : public RGWXMLParser {
  // 根和索引需要结束回调，其余字段使用普通文本节点。
  XMLObj *alloc_obj(const char *el) override {
    using namespace std::string_view_literals;
    if (el == "CreateBucketConfiguration"sv) {
      return new RGWCreateBucketConfig;
    } else if (el == "BucketIndex"sv) {
      return new RGWCreateBucketIndex;
    }
    return new XMLObj;
  }
};

// 在创建桶之前验证桶名、访问策略、位置和索引选项。
int RGWCreateBucket_ObjStore_S3::get_params(optional_yield y)
{
  bool relaxed_names = s->cct->_conf->rgw_relaxed_s3_bucket_names;

  int r;
  // 系统请求跳过这里针对外部客户端的桶名约束。
  if (!s->system_request) {
    r = valid_s3_bucket_name(s->bucket_name, relaxed_names);
    if (r) return r;
  }

  // 以请求所有者构造初始授权，失败则不继续读取配置。
  r = create_s3_policy(s, driver, policy, s->owner);
  if (r < 0)
    return r;

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;

  int op_ret = 0;
  bufferlist data;
  // 建桶可不带正文，因此单独容忍缺少长度的错误。
  std::tie(op_ret, data) = read_all_input(s, max_size, false);

  if ((op_ret < 0) && (op_ret != -ERR_LENGTH_REQUIRED))
    return op_ret;

  // 非主区域保留原文供转发建桶请求。
  if (!driver->is_meta_master()) {
    in_data.append(data);
  }

  // 只有非空正文才要求合法的建桶文档。
  if (data.length()) {
    RGWCreateBucketParser parser;

    if (!parser.init()) {
      ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
      return -EIO;
    }

    char* buf = data.c_str();
    bool success = parser.parse(buf, data.length(), 1);
    ldpp_dout(this, 20) << "create bucket input data=" << buf << dendl;

    if (!success) {
      ldpp_dout(this, 0) << "failed to parse input: " << buf << dendl;
      return -EINVAL;
    }

    // 解析成功仍需确认存在指定的根节点。
    auto config = static_cast<RGWCreateBucketConfig*>(
        parser.find_first("CreateBucketConfiguration"));
    if (!config) {
      s->err.message = "Missing required element CreateBucketConfiguration";
      return -EINVAL;
    }

    // 先保留完整位置文本，稍后统一拆分放置目标。
    if (config->location_constraint) {
      location_constraint = config->location_constraint->get_data();

      ldpp_dout(this, 10) << "create bucket location constraint: "
          << location_constraint << dendl;
    }

    // 索引配置整体可选，一旦出现则类型不可缺少。
    if (config->index) {
      if (!config->index->type) {
        s->err.message = "Missing required element Type in BucketIndex";
        return -EINVAL;
      }
      rgw::BucketIndexType type;
      // 只接受能转换为内部索引类型的名称。
      if (!parse(config->index->type->get_data(), type)) {
        s->err.message = "Unknown Type in BucketIndex";
        return -EINVAL;
      }
      createparams.index_type = type;

      // 显式分片数仅适用于普通索引。
      if (config->index->num_shards) {
        if (type != rgw::BucketIndexType::Normal) {
          s->err.message = "NumShards requires Type to be Normal";
          return -EINVAL;
        }
        // 分片数必须能表示为无符号三十二位整数。
        auto val = ceph::parse<uint32_t>(config->index->num_shards->get_data());
        if (!val) {
          s->err.message = "Failed to parse integer NumShards in BucketIndex";
          return -EINVAL;
        }
        // 显式零值不能当成自动选择分片数。
        if (*val == 0) {
          s->err.message = "NumShards must be greater than 0";
          return -EINVAL;
        }
        // 动态分片配置也限制建桶时可指定的初始数量。
        const auto limit = s->cct->_conf.get_val<uint64_t>("rgw_max_dynamic_shards");
        if (*val > limit) {
          s->err.message = fmt::format("NumShards cannot exceed {}", limit);
          return -EINVAL;
        }
        createparams.index_shards = val;
      }
    }
  }

  // 冒号前为位置，后为放置目标，存储类别另从请求取得。
  size_t pos = location_constraint.find(':');
  if (pos != string::npos) {
    createparams.placement_rule.init(location_constraint.substr(pos + 1),
                                     s->info.storage_class);
    location_constraint = location_constraint.substr(0, pos);
  } else {
    // 未给出目标时仍传递请求指定的存储类别。
    createparams.placement_rule.storage_class = s->info.storage_class;
  }
  // 建桶时对象锁开关仅接受忽略大小写的布尔文本。
  auto iter = s->info.x_meta_map.find("x-amz-bucket-object-lock-enabled");
  if (iter != s->info.x_meta_map.end()) {
    if (!boost::algorithm::iequals(iter->second, "true") && !boost::algorithm::iequals(iter->second, "false")) {
      return -EINVAL;
    }
    createparams.obj_lock_enabled = boost::algorithm::iequals(iter->second, "true");
  }

  // 所有权模式独立校验，解析器提供具体错误说明。
  if (auto i = s->info.x_meta_map.find("x-amz-object-ownership");
      i != s->info.x_meta_map.end()) {
    rgw::s3::ObjectOwnership tmp;
    if (!rgw::s3::parse(i->second, tmp, s->err.message)) {
      return -EINVAL;
    }
    object_ownership = std::move(tmp);
  }
  return 0;
}

// 根据兼容配置决定桶已存在时如何应答。
void RGWCreateBucket_ObjStore_S3::send_response()
{
  if (op_ret == -ERR_BUCKET_EXISTS) {
    const auto eexist_override = s->cct->_conf.get_val<bool>("rgw_bucket_eexist_override");
    // 未启用覆盖选项时仅将这个特定错误转成成功。
    if (! eexist_override) [[likely]] {
      op_ret = 0;
    } else {
      s->err.message = "The requested bucket name is not available. The bucket namespace is shared by all users of the system. Specify a different name and try again.";
    }
  }

  // 先按兼容选项调整结果，再映射剩余错误。
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);

  // 成功的系统请求额外返回供元数据同步使用的 JSON。
  if (op_ret == 0 && s->system_request) {
    s->format = RGWFormat::JSON;
    end_header(s, this, to_mime_type(s->format));
    JSONFormatter f; /* use json formatter for system requests output */

    const RGWBucketInfo& info = s->bucket->get_info();
    const obj_version& ep_objv = s->bucket->get_version();
    f.open_object_section("info");
    // 桶入口版本和桶实例版本分别编码，不能混用。
    encode_json("entry_point_object_ver", ep_objv, &f);
    encode_json("object_ver", info.objv_tracker.read_version, &f);
    encode_json("bucket_info", info, &f);
    f.close_section();
    rgw_flush_formatter_and_reset(s, &f);
    return;
  }
  // 普通请求或失败的系统请求到此结束，不附带内部桶版本。
  end_header(s, this);
}

// 删除桶成功时只在响应局部变量中改为无正文状态。
void RGWDeleteBucket_ObjStore_S3::send_response()
{
  int r = op_ret;
  if (!r)
    r = STATUS_NO_CONTENT;

  set_req_state_err(s, r);
  dump_errno(s);
  end_header(s, this);
}

// 将查询串中的元数据并入请求，是否接收加密项由调用点决定。
static inline void map_qs_metadata(req_state* s, bool crypto_too)
{
  /* merge S3 valid user metadata from the query-string into
   * x_meta_map, which maps them to attributes */
  const auto& params = const_cast<RGWHTTPArgs&>(s->info.args).get_params();
  // 先统一参数名大小写，再按前缀筛选。
  for (const auto& elt : params) {
    std::string k = boost::algorithm::to_lower_copy(elt.first);
    if (k.find("x-amz-meta-") == /* offset */ 0) {
      // 普通元数据沿用添加头字段时的合并逻辑。
      rgw_add_amz_meta_header(s->info.x_meta_map, k, elt.second);
    }
    // 允许加密参数时同名值采用覆盖语义。
    if (crypto_too && k.find("x-amz-server-side-encryption") == /* offset */ 0) {
      rgw_set_amz_meta_header(s->info.crypt_attribute_map, k, elt.second, OVERWRITE);
    }
  }
}

// 上传操作在 init_processing 中解析这些约束，失败会在 verify_permission 前返回。
int RGWPutObj_ObjStore_S3::get_params(optional_yield y)
{
  // 请求远程传输但服务不可用时不能继续接收数据。
  if (s->info.env->get_optional("HTTP_X_AMZ_RDMA_TOKEN")) {
    if (!RGWCuObjServer::available()) {
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: RDMA token received but cuObject "
                            "is unavailable" << dendl;
      return -ERR_INTERNAL_ERROR;
    }
    rdma_active = true;
  }

  // 即使携带 RDMA 描述符，缺少长度头时仍须声明 chunked。
  if (!s->length) {
    const char *encoding = s->info.env->get("HTTP_TRANSFER_ENCODING");
    if (!encoding || strcmp(encoding, "chunked") != 0) {
      ldout(s->cct, 20) << "neither length nor chunked encoding" << dendl;
      return -ERR_LENGTH_REQUIRED;
    }

    // 没有固定长度时记录分块模式，供执行层决定是否核对声明长度。
    chunked_upload = true;
  }

  int ret;

  // 先合入查询串加密项，再按桶配置补缺并检查冲突。
  map_qs_metadata(s, true);
  ret = get_encryption_defaults(s);
  if (ret < 0) {
    ldpp_dout(this, 5) << __func__ << "(): get_encryption_defaults() returned ret=" << ret << dendl;
    return ret;
  }

  // 写入策略使用认证后的所有者和当前桶的所有权设置。
  ret = create_s3_policy(s, driver, policy, s->owner);
  if (ret < 0)
    return ret;

  // 保留条件写头，供实际写入时检查目标对象。
  if_match = s->info.env->get("HTTP_IF_MATCH");
  if_nomatch = s->info.env->get("HTTP_IF_NONE_MATCH");

  /* handle object tagging */
  // 上传头中的标签以键值串形式解析。
  auto tag_str = s->info.env->get("HTTP_X_AMZ_TAGGING");
  if (tag_str){
    ret = obj_tags.set_from_string(tag_str);
    if (ret < 0){
      ldpp_dout(this,0) << "setting obj tags failed with " << ret << dendl;
      // 此写入接口把无效标签统一映射为参数错误。
      if (ret == -ERR_INVALID_TAG){
        ret = -EINVAL; //s3 returns only -EINVAL for PUT requests
      }

      return ret;
    }
  }

  //handle object lock
  auto obj_lock_mode_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_MODE");
  auto obj_lock_date_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE");
  auto obj_legal_hold_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_LEGAL_HOLD");
  // 保留模式和截止时间必须成对出现。
  if (obj_lock_mode_str && obj_lock_date_str) {
    auto date = ceph::from_iso_8601(obj_lock_date_str);
    // 时间必须能解析且按秒比较晚于当前时间。
    if (!date || ceph::real_clock::to_time_t(*date) <= ceph_clock_now()) {
        ret = -EINVAL;
        ldpp_dout(this,0) << "invalid x-amz-object-lock-retain-until-date value" << dendl;
        return ret;
    }
    // 只接受治理和合规两种精确拼写的保留模式。
    if (strcmp(obj_lock_mode_str, "GOVERNANCE") != 0 && strcmp(obj_lock_mode_str, "COMPLIANCE") != 0) {
        ret = -EINVAL;
        ldpp_dout(this,0) << "invalid x-amz-object-lock-mode value" << dendl;
        return ret;
    }
    obj_retention = new RGWObjectRetention(obj_lock_mode_str, *date);
  } else if ((obj_lock_mode_str && !obj_lock_date_str) || (!obj_lock_mode_str && obj_lock_date_str)) {
    // 只给出保留参数中的一项也要拒绝。
    ret = -EINVAL;
    ldpp_dout(this,0) << "need both x-amz-object-lock-mode and x-amz-object-lock-retain-until-date " << dendl;
    return ret;
  }
  // 法律保留独立于期限设置，只接受明确的开关值。
  if (obj_legal_hold_str) {
    if (strcmp(obj_legal_hold_str, "ON") != 0 && strcmp(obj_legal_hold_str, "OFF") != 0) {
        ret = -EINVAL;
        ldpp_dout(this,0) << "invalid x-amz-object-lock-legal-hold value" << dendl;
        return ret;
    }
    obj_legal_hold = new RGWObjectLegalHold(obj_legal_hold_str);
  }
  // 未启用对象锁的桶不能接收上述任一对象锁属性。
  if (!s->bucket->get_info().obj_lock_enabled() && (obj_retention || obj_legal_hold)) {
    ldpp_dout(this, 0) << "ERROR: object retention or legal hold can't be set if bucket object lock not configured" << dendl;
    ret = -ERR_INVALID_REQUEST;
    return ret;
  }
  // 上传标识定位分段会话，分段号定位本次写入。
  multipart_upload_id = s->info.args.get("uploadId");
  multipart_part_str = s->info.args.get("partNumber");
  if (!multipart_part_str.empty()) {
    string err;
    // 先检查十进制格式，再限制段号为一至一万。
    multipart_part_num = strict_strtol(multipart_part_str.c_str(), 10, &err);
    if (!err.empty()) {
      ldpp_dout(s, 10) << "bad part number: " << multipart_part_str << ": " << err << dendl;
      return -EINVAL;
    }
    // 分段编号从一开始，零不能指代首段。
    if (multipart_part_num < 1 || multipart_part_num > 10000) {
      ldpp_dout(s, 10) << "part number out of range: " << multipart_part_num << dendl;
      return -EINVAL;
    }
  } else if (!multipart_upload_id.empty()) {
    ldpp_dout(s, 10) << "part number with no multipart upload id" << dendl;
    // 带上传标识却没有段号时无法定位待写分段。
    return -EINVAL;
  }

  // 追加请求还要给出期望的起始字节位置。
  append = s->info.args.exists("append");
  if (append) {
    string pos_str = s->info.args.get("position");
    string err;
    // 先按有符号数解析以拒绝负偏移，校验后再转无符号。
    long long pos_tmp = strict_strtoll(pos_str.c_str(), 10, &err);
    if (!err.empty()) {
      ldpp_dout(s, 10) << "bad position: " << pos_str << ": " << err << dendl;
      return -EINVAL;
    } else if (pos_tmp < 0) {
      ldpp_dout(s, 10) << "bad position: " << pos_str << ": " << "position shouldn't be negative" << dendl;
      return -EINVAL;
    }
    // 校验通过后按非负字节偏移传递追加位置。
    position = uint64_t(pos_tmp);
  }

  // 公共上传层读取客户端提供的 Content-MD5，供后续核对数据。
  return RGWPutObj_ObjStore::get_params(y);
}

// 普通 HTTP 上传在正文读完时触发可选的载荷校验，分段复制和 RDMA 另走取数路径。
int RGWPutObj_ObjStore_S3::get_data(bufferlist& bl)
{
  // 公共层按剩余长度和块大小读入数据，返回本次字节数或负错误。
  const int ret = RGWPutObj_ObjStore::get_data(bl);
  // 正数表示仍有本批数据，负数保留读取错误，只有零触发收尾。
  if (ret == 0) {
    // 若请求带有校验器，收尾函数会移走它，执行层再次调用时不会重复验证。
    const int ret_auth = do_aws4_auth_completion();
    // 先前的数据块可能已交给过滤器，校验失败让执行层在写入器 complete 前退出。
    if (ret_auth < 0) {
      return ret_auth;
    }
  }

  return ret;
}

// 将配置指定的成功状态转换为网关内部状态，其他值沿用默认成功。
static int get_success_retcode(int code)
{
  switch (code) {
    case 201:
      return STATUS_CREATED;
    case 204:
      return STATUS_NO_CONTENT;
  }
  return 0;
}

// 按普通上传、复制分段或追加写选择返回字段。
void RGWPutObj_ObjStore_S3::send_response()
{
  // 写入已失败时直接输出错误，不能被成功状态配置覆盖。
  if (op_ret) {
    set_req_state_err(s, op_ret);
    dump_errno(s);
  } else {
    // 配置为 201 或 204 时会改写 op_ret，后面的追加位置判断也会看到新值。
    if (s->cct->_conf->rgw_s3_success_create_obj_status) {
      op_ret = get_success_retcode(
	s->cct->_conf->rgw_s3_success_create_obj_status);
      // 成功状态也按内部编号的负值写入 s->err.ret，例如 HTTP 201 对应 -STATUS_CREATED。
      set_req_state_err(s, op_ret);
    }

    // 以本次写入时间重新计算生命周期到期信息。
    string expires = get_s3_expiration_header(s, mtime);

    for (auto &it : crypt_http_responses)
      dump_header(s, it.first, it.second);

    // 无复制源时通过头返回实体标签，正文为空。
    if (copy_source.empty()) {
      dump_errno(s);
      dump_etag(s, etag);
      dump_content_length(s, 0);
      // 远程写入还要回报传输状态和对象字节数。
      if (rdma_active) {
        dump_header(s, "x-amz-rdma-reply", "200");
        dump_header(s, "x-amz-rdma-bytes-transferred", s->obj_size);
      }
      // 版本与到期时间均按非空值输出。
      dump_header_if_nonempty(s, "x-amz-version-id", version_id);
      dump_header_if_nonempty(s, "x-amz-expiration", expires);
      // 仅返回能用协议头表示的完整对象校验值。
      if (cksum && cksum->aws()) {
	dump_header(s, "x-amz-checksum-type", "FULL_OBJECT");
	dump_header(s, cksum->header_name(), cksum->to_armor());
      }
    } else {
      // 分段复制先发版本和校验头，再把实体标签放入结果文档。
      dump_errno(s);
      dump_header_if_nonempty(s, "x-amz-version-id", version_id);
      dump_header_if_nonempty(s, "x-amz-expiration", expires);
      if (cksum && cksum->aws()) {
	dump_header(s, "x-amz-checksum-type", "FULL_OBJECT");
	dump_header(s, cksum->header_name(), cksum->to_armor());
      }
      // 分段复制在文档中返回结果，不能沿用普通上传的空正文。
      end_header(s, this, to_mime_type(s->format));
      dump_start(s);
      struct tm tmp;
      // 将修改时间转换为协调世界时，按秒生成复制结果。
      utime_t ut(mtime);
      time_t secs = (time_t)ut.sec();
      gmtime_r(&secs, &tmp);
      char buf[TIME_BUF_SIZE];
      s->formatter->open_object_section_in_ns("CopyPartResult",
          "http://s3.amazonaws.com/doc/2006-03-01/");
      if (strftime(buf, sizeof(buf), "%Y-%m-%dT%T.000Z", &tmp) > 0) {
        s->formatter->dump_string("LastModified", buf);
      }
      s->formatter->dump_format("ETag", "\"%s\"", etag.c_str());
      s->formatter->close_section();
      rgw_flush_formatter_and_reset(s, s->formatter);
      // 复制结果已刷新，避免重复结束响应头。
      return;
    }
  }
  if (append) {
    // 仅 op_ret 仍为零或发生位置冲突时，才用当前计费大小提示下一字节偏移。
    if (op_ret == 0 || op_ret == -ERR_POSITION_NOT_EQUAL_TO_LENGTH) {
      dump_header(s, "x-rgw-next-append-position", cur_accounted_size);
    }
  }
  // 系统请求有有效修改时间时额外回传时间戳。
  if (s->system_request && !real_clock::is_zero(mtime)) {
    // 同步调用方使用原始时间戳保留对象修改时间。
    dump_epoch_header(s, "Rgwx-Mtime", mtime);
  }
  end_header(s, this);
}

// 将字符串编码为内部属性，已有同名键不会被替换。
static inline void set_attr(map<string, bufferlist>& attrs, const char* key, const std::string& value)
{
  bufferlist bl;
  encode(value,bl);
  attrs.emplace(key, std::move(bl));
}

// 字符指针形式也先编码再移交属性表。
static inline void set_attr(map<string, bufferlist>& attrs, const char* key, const char* value)
{
  bufferlist bl;
  encode(value,bl);
  attrs.emplace(key, std::move(bl));
}

// 分段复制时按源对象身份构造读取解密过滤器。
int RGWPutObj_ObjStore_S3::get_decrypt_filter(
    std::unique_ptr<RGWGetObj_Filter>* filter,
    RGWGetObj_Filter* cb,
    map<string, bufferlist>& attrs,
    bufferlist* manifest_bl)
{
  static constexpr bool copy_source = true;
  // 源桶标记、桶名和键必须取自复制源，目标请求另有身份。
  rgw_crypt_src_identity src_identity{copy_source_bucket_info.bucket.marker, copy_source_bucket_name, copy_source_object_name};
  // part_num=0 for copy source (full object read)
  // 源端解密不在这里填充目标端加密响应头。
  return ::get_decrypt_filter(filter, cb, s, attrs, manifest_bl, nullptr, copy_source,
                              0, 0, &src_identity);
}

// 分段写入从上传会话恢复加密上下文，普通上传按当前请求建立过滤器。
int RGWPutObj_ObjStore_S3::get_encrypt_filter(
    std::unique_ptr<rgw::sal::DataProcessor> *filter,
    rgw::sal::DataProcessor *cb)
{
  int res = 0;
  // 有上传标识时先取该会话的元数据对象。
  if (!multipart_upload_id.empty()) {
    std::unique_ptr<rgw::sal::MultipartUpload> upload =
      s->bucket->get_multipart_upload(s->object->get_name(),
				  multipart_upload_id);
    std::unique_ptr<rgw::sal::Object> obj = upload->get_meta_obj();
    // 指定额外数据位置后读取初始化时保存的加密属性。
    obj->set_in_extra_data(true);
    res = obj->get_obj_attrs(s->yield, this);
    // 只有元数据读取成功才能恢复会话的块加密器。
    if (res == 0) {
      std::unique_ptr<BlockCrypt> block_crypt;
      /* We are adding to existing object.
       * We use crypto mode that configured as if we were decrypting. */
      static constexpr bool copy_source = false;
      // Pass part_number for AEAD IV derivation - ensures unique IVs across parts
      // 从已有元数据恢复加密上下文，用于本次分段写入。
      res = rgw_s3_prepare_decrypt(s, s->yield, obj->get_attrs(),
                                   &block_crypt, &crypt_http_responses, copy_source,
                                   multipart_part_num);
      // 成功但没有加密器表示无需安装过滤器。
      if (res == 0 && block_crypt != nullptr) {
        /*
         * AEAD UploadPart: fold fresh per-UploadPart entropy into the part key so
         * re-uploading the same part can't reuse (key, IV). Refuse the upload if
         * the backend can't persist per-part salts rather than silently falling
         * back to a deterministic part key.
         */
        // 认证加密模式为本次分段写入单独生成随机盐。
        if (is_aead_mode(get_str_attribute(obj->get_attrs(), RGW_ATTR_CRYPT_MODE))) {
          // 后端无法保存分段盐时拒绝写入，防止后续无法解密。
          if (!upload->supports_crypt_part_salts()) {
            ldpp_dout(this, 0) << "ERROR: AEAD multipart upload requires a supported backend" << dendl;
            return -ERR_NOT_IMPLEMENTED;
          }
          std::string part_salt(AES_256_GCM_PART_SALT_SIZE, '\0');
          // 每次上传重新取随机字节，同一段号的重传也不会直接沿用旧盐。
          s->cct->random()->get_bytes(part_salt.data(), part_salt.size());
          // 段号和本次生成的盐共同交给块加密器。
          block_crypt->set_part_number(multipart_part_num, part_salt);
          // string_view selects the raw-bytes set_attr overload, not the local
          // length-prefixing one; the writer reads it back via to_str().
          // 同一份盐随分段属性保存，完成上传时仍需使用。
          set_attr(this->attrs, RGW_ATTR_CRYPT_PART_SALT, std::string_view(part_salt));
        }
        // 过滤器接管块加密器，并把密文交给下游处理器。
        filter->reset(new RGWPutObj_BlockEncrypt(s, s->cct, cb, std::move(block_crypt), s->yield));
      }
    }
    /* it is ok, to not have encryption at all */
  }
  else
  {
    std::unique_ptr<BlockCrypt> block_crypt;
    // Pass part_number for AEAD IV derivation - ensures unique IVs across parts
    // 普通上传由请求参数生成目标属性及客户端响应头。
    res = rgw_s3_prepare_encrypt(s, s->yield, attrs, &block_crypt,
                                 crypt_http_responses, multipart_part_num);
    if (res == 0 && block_crypt != nullptr) {
      filter->reset(new RGWPutObj_BlockEncrypt(s, s->cct, cb, std::move(block_crypt), s->yield));
    }
  }
  return res;
}

// 将表单键中的首个文件名占位符替换为上传文件名。
void RGWPostObj_ObjStore_S3::rebuild_key(rgw::sal::Object* obj)
{
  string key = obj->get_name();
  static string var = "${filename}";
  int pos = key.find(var);
  // 没有占位符时保留客户端给出的完整键。
  if (pos < 0)
    return;

  string new_key = key.substr(0, pos);
  new_key.append(filename);
  new_key.append(key.substr(pos + var.size()));

  // 修改的是存储对象句柄，后续策略检查从句柄读取最终键。
  obj->set_key(new_key);
}

// 返回替换占位符后的目标对象名。
std::string RGWPostObj_ObjStore_S3::get_current_filename() const
{
  return s->object->get_name();
}

// 当前文件类型来自已经解析的表单字段。
std::string RGWPostObj_ObjStore_S3::get_current_content_type() const
{
  return content_type;
}

// 先读取文件前的表单字段，文件内容留给流式读取阶段。
int RGWPostObj_ObjStore_S3::get_params(optional_yield y)
{
  // 公共层先准备表单解析环境。
  op_ret = RGWPostObj_ObjStore::get_params(y);
  // 表单边界准备失败时不能继续解析字段。
  if (op_ret < 0) {
    return op_ret;
  }

  // 查询串只接收普通元数据，加密设置从表单单独提取。
  map_qs_metadata(s, false);

  bool done;
  do {
    struct post_form_part part;
    // 每轮先读字段头，判断是否已到文件内容。
    int r = read_form_part_header(&part, done);
    if (r < 0)
      return r;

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

    // 预期还有字段头时遇到终止边界视为请求损坏。
    if (done) { /* unexpected here */
      err_msg = "Malformed request";
      return -EINVAL;
    }

    // 遇到文件部分只保存字段头和原文件名，暂停消费正文。
    if (stringcasecmp(part.name, "file") == 0) { /* beginning of data transfer */
      struct post_part_field& field = part.fields["Content-Disposition"];
      map<string, string>::iterator iter = field.params.find("filename");
      // 文件名可省略，存在时用于后面的对象键替换。
      if (iter != field.params.end()) {
	filename = iter->second;
      }
      parts[part.name] = part;
      break;
    }

    bool boundary;
    // 普通字段必须在配置的单块字节上限内遇到边界。
    uint64_t chunk_size = s->cct->_conf->rgw_max_chunk_size;
    r = read_data(part.data, chunk_size, boundary, done);
    if (r < 0 || !boundary) {
      err_msg = "Couldn't find boundary";
      return -EINVAL;
    }
    // 保留字段原始数据，既用于构造对象属性也参与策略验证。
    parts[part.name] = part;
    string part_str(part.data.c_str(), part.data.length());
    // 字段原值同时加入上传策略的条件环境。
    env.add_var(part.name, part_str);
  } while (!done);

  // 遍历已收集字段，将加密与校验信息转换为上传层使用的形式。
  for (auto &p: parts) {
    if (boost::istarts_with(p.first, "x-amz-server-side-encryption")) {
      bufferlist &d { p.second.data };
      std::string v { rgw_trim_whitespace(std::string_view(d.c_str(), d.length())) };
      // 去除外围空白后覆盖同名加密属性。
      rgw_set_amz_meta_header(s->info.crypt_attribute_map, p.first, v, OVERWRITE);
    }
    /* checksum headers */
    auto& k = p.first;
    auto cksum_type =  rgw::cksum::parse_cksum_type_hdr(k);
    // 识别到摘要字段时同时登记算法和摘要值。
    if (cksum_type != rgw::cksum::Type::none) {
      put_prop("HTTP_X_AMZ_CHECKSUM_ALGORITHM", to_uc_string(cksum_type));
      bufferlist& d = p.second.data;
      std::string v {
	rgw_trim_whitespace(std::string_view(d.c_str(), d.length()))};
      put_prop(ys_header_mangle(fmt::format("HTTP-{}", k)), v);
    }
  } /* each part */

  // 先补全桶加密默认值，冲突时不进入文件写入阶段。
  int r = get_encryption_defaults(s);
  if (r < 0) {
    ldpp_dout(this, 5)
      << __func__ << "(): get_encryption_defaults() returned ret=" << r << dendl;
    return r;
  }

  ldpp_dout(this, 20) << "adding bucket to policy env: " << s->bucket->get_name()
		      << dendl;
  // 以实际目标桶名参与表单条件校验。
  env.add_var("bucket", s->bucket->get_name());

  string object_str;
  // 缺少键与替换后得到空键都无法确定目标。
  if (!part_str(parts, "key", &object_str)) {
    err_msg = "Key not specified";
    return -EINVAL;
  }

  // 保存表单原键并从当前桶取得对象句柄。
  s->object_key = object_str;
  s->object = s->bucket->get_object(s->object_key);

  // 上传策略需要看到文件名替换后的实际对象名。
  rebuild_key(s->object.get());

  if (rgw::sal::Object::empty(s->object.get())) {
    err_msg = "Empty object name";
    return -EINVAL;
  }

  // 策略环境中的键取最终名称，避免只校验替换前的模板。
  env.add_var("key", s->object->get_name());

  part_str(parts, "Content-Type", &content_type);

  /* AWS permits POST without Content-Type: http://tracker.ceph.com/issues/20201 */
  // 非空内容类型也加入策略环境。
  if (! content_type.empty()) {
    env.add_var("Content-Type", content_type);
  }

  std::string storage_class;
  part_str(parts, "x-amz-storage-class", &storage_class);

  // 显式存储类别必须能与已选目标组成有效放置规则。
  if (! storage_class.empty()) {
    s->dest_placement.storage_class = storage_class;
    if (!driver->valid_placement(s->dest_placement)) {
      ldpp_dout(this, 0) << "NOTICE: invalid dest placement: "
			 << s->dest_placement.to_str() << dendl;
      err_msg = "The storage class you specified is not valid";
      return -EINVAL;
    }
  }

  // 利用忽略大小写排序的字段表定位用户元数据区间。
  map<string, struct post_form_part, ltstr_nocase>::iterator piter =
    parts.upper_bound(RGW_AMZ_META_PREFIX);
  for (; piter != parts.end(); ++piter) {
    string n = piter->first;
    // 离开此前缀后其余字段无需再扫描。
    if (strncasecmp(n.c_str(), RGW_AMZ_META_PREFIX,
		    sizeof(RGW_AMZ_META_PREFIX) - 1) != 0)
      break;

    string attr_name = RGW_ATTR_PREFIX;
    attr_name.append(n);

    /* need to null terminate it */
    bufferlist& data = piter->second.data;
    string str = string(data.c_str(), data.length());

    bufferlist attr_bl;
    // 存储的元数据值包含结尾空字符。
    attr_bl.append(str.c_str(), str.size() + 1);

    attrs[attr_name] = attr_bl;
  }
  // TODO: refactor this and the above loop to share code
  // 网站重定向字段不在普通元数据前缀内，需要单独提取。
  piter = parts.find(RGW_AMZ_WEBSITE_REDIRECT_LOCATION);
  if (piter != parts.end()) {
    string n = piter->first;
    string attr_name = RGW_ATTR_PREFIX;
    attr_name.append(n);
    /* need to null terminate it */
    bufferlist& data = piter->second.data;
    string str = string(data.c_str(), data.length());

    bufferlist attr_bl;
    attr_bl.append(str.c_str(), str.size() + 1);

    attrs[attr_name] = attr_bl;
  }

  // 先核验表单策略和访问控制，再接受对象标签。
  r = get_policy(y);
  if (r < 0)
    return r;

  r = get_tags();
  if (r < 0)
    return r;

  // 文件流的长度上下界来自已解析的上传策略。
  min_len = post_policy.min_length;
  max_len = post_policy.max_length;

  return 0;
} /* RGWPostObj_Objstore_S3::get_params() */

// 表单提供标签时按 XML 文档解析并转为对象属性。
int RGWPostObj_ObjStore_S3::get_tags()
{
  string tags_str;
  if (part_str(parts, "tagging", &tags_str)) {
    RGWXMLParser parser;
    if (!parser.init()){
      ldpp_dout(this, 0) << "Couldn't init RGWObjTags XML parser" << dendl;
      err_msg = "Server couldn't process the request";
      return -EINVAL; // TODO: This class of errors in rgw code should be a 5XX error
    }
    // XML 语法失败在表单路径按参数错误返回。
    if (!parser.parse(tags_str.c_str(), tags_str.size(), 1)) {
      ldpp_dout(this,0 ) << "Invalid Tagging XML" << dendl;
      err_msg = "Invalid Tagging XML";
      return -EINVAL;
    }

    RGWObjTagging_S3 tagging;

    try {
      // 标签根节点不可省略。
      RGWXMLDecoder::decode_xml("Tagging", tagging, &parser, true);
    } catch (RGWXMLDecoder::err& err) {
      ldpp_dout(this, 5) << "Malformed tagging request: " << err << dendl;
      return -EINVAL;
    }

    RGWObjTags obj_tags;
    // 重建标签集失败时不写入待保存的属性表。
    int r = tagging.rebuild(obj_tags);
    if (r < 0)
      return r;

    bufferlist tags_bl;
    obj_tags.encode(tags_bl);
    ldpp_dout(this, 20) << "Read " << obj_tags.count() << "tags" << dendl;
    // 标签与其他表单属性一起交给对象写入阶段。
    attrs[RGW_ATTR_TAGS] = tags_bl;
  }


  return 0;
}

// 验证浏览器上传的签名和策略条件，再构造对象访问控制列表。
int RGWPostObj_ObjStore_S3::get_policy(optional_yield y)
{
  // 只有提供策略时才进入表单专用认证，签名输入保留原始编码。
  if (part_bl(parts, "policy", &s->auth.s3_postobj_creds.encoded_policy)) {
    bool aws4_auth = false;

    /* x-amz-algorithm handling */
    using rgw::auth::s3::AWS4_HMAC_SHA256_STR;
    // 算法字段精确匹配时走第四版，否则按第二版取凭据。
    if ((part_str(parts, "x-amz-algorithm", &s->auth.s3_postobj_creds.x_amz_algorithm)) &&
        (s->auth.s3_postobj_creds.x_amz_algorithm == AWS4_HMAC_SHA256_STR)) {
      ldpp_dout(this, 0) << "Signature verification algorithm AWS v4 (AWS4-HMAC-SHA256)" << dendl;
      aws4_auth = true;
    } else {
      ldpp_dout(this, 0) << "Signature verification algorithm AWS v2" << dendl;
    }

    // check that the signature matches the encoded policy
    // 第四版分别要求凭据、签名和日期字段。
    if (aws4_auth) {
      /* AWS4 */

      /* x-amz-credential handling */
      // 凭据中同时包含访问密钥标识和签名范围。
      if (!part_str(parts, "x-amz-credential",
                    &s->auth.s3_postobj_creds.x_amz_credential)) {
        ldpp_dout(this, 0) << "No S3 aws4 credential found!" << dendl;
        err_msg = "Missing aws4 credential";
        return -EINVAL;
      }

      /* x-amz-signature handling */
      // 表单签名独立于请求头中的常规授权字段。
      if (!part_str(parts, "x-amz-signature",
                    &s->auth.s3_postobj_creds.signature)) {
        ldpp_dout(this, 0) << "No aws4 signature found!" << dendl;
        err_msg = "Missing aws4 signature";
        return -EINVAL;
      }

      /* x-amz-date handling */
      // 这里检查日期字段是否出现，并未在此解析时间。
      std::string received_date_str;
      if (!part_str(parts, "x-amz-date", &received_date_str)) {
        ldpp_dout(this, 0) << "No aws4 date found!" << dendl;
        err_msg = "Missing aws4 date";
        return -EINVAL;
      }
    } else {
      /* AWS2 */

      // check that the signature matches the encoded policy
      // 第二版使用独立的访问密钥标识和签名字段。
      if (!part_str(parts, "AWSAccessKeyId",
                    &s->auth.s3_postobj_creds.access_key)) {
        ldpp_dout(this, 0) << "No S3 aws2 access key found!" << dendl;
        err_msg = "Missing aws2 access key";
        return -EINVAL;
      }

      if (!part_str(parts, "signature", &s->auth.s3_postobj_creds.signature)) {
        ldpp_dout(this, 0) << "No aws2 signature found!" << dendl;
        err_msg = "Missing aws2 signature";
        return -EINVAL;
      }
    }

    // 临时会话令牌可省略，显式提供时不可为空。
    if (part_str(parts, "x-amz-security-token", &s->auth.s3_postobj_creds.x_amz_security_token)) {
      if (s->auth.s3_postobj_creds.x_amz_security_token.size() == 0) {
        err_msg = "Invalid token";
        return -EINVAL;
      }
    }

    /* FIXME: this is a makeshift solution. The browser upload authentication will be
     * handled by an instance of rgw::auth::Completer spawned in Handler's authorize()
     * method. */
    // 用浏览器上传策略认证编码后的文档，并将身份应用到当前请求。
    const int ret = rgw::auth::Strategy::apply(this, auth_registry_ptr->get_s3_post(), s, y);
    // 认证失败在此统一返回访问拒绝，不继续解析策略内容。
    if (ret != 0) {
      return -EACCES;
    } else {
      ldpp_dout(this, 20) << "Successful Signature Verification!" << dendl;
    }

    ceph::bufferlist decoded_policy;
    try {
      // 签名通过后再解码文档内容，避免改变签名输入。
      decoded_policy.decode_base64(s->auth.s3_postobj_creds.encoded_policy);
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "failed to decode_base64 policy" << dendl;
      err_msg = "Could not decode policy";
      return -EINVAL;
    }

    ldpp_dout(this, 20) << "POST policy: "
                      << std::string_view{decoded_policy.c_str(), decoded_policy.length()} << dendl;

    // 将策略解析为条件及长度范围，优先保留具体错误说明。
    int r = post_policy.from_json(decoded_policy, err_msg);
    if (r < 0) {
      if (err_msg.empty()) {
	err_msg = "Failed to parse policy";
      }
      ldpp_dout(this, 0) << err_msg << dendl;
      return -EINVAL;
    }

    // 按签名版本标记已经由认证阶段核验过的字段。
    if (aws4_auth) {
      /* AWS4 */
      post_policy.set_var_checked("x-amz-signature");
    } else {
      /* AWS2 */
      post_policy.set_var_checked("AWSAccessKeyId");
      post_policy.set_var_checked("signature");
    }
    post_policy.set_var_checked("policy");

    // 签名通过后仍需逐项验证表单值是否满足策略条件。
    r = post_policy.check(&env, err_msg);
    if (r < 0) {
      if (err_msg.empty()) {
	err_msg = "Policy check failed";
      }
      ldpp_dout(this, 0) << "policy check failed" << dendl;
      return r;
    }

  } else {
    ldpp_dout(this, 0) << "No attached policy found!" << dendl;
  }

  string canned_acl;
  // 无论是否带策略，都从表单提取预定义访问控制列表。
  part_str(parts, "acl", &canned_acl);

  ldpp_dout(this, 20) << "canned_acl=" << canned_acl << dendl;
  // 以当前身份和桶的所有权规则生成最终授权。
  int r = rgw::s3::create_canned_acl(s->owner, s->bucket_owner,
                                     s->bucket_object_ownership,
                                     canned_acl, policy, s->err.message);
  if (r < 0) {
    err_msg = "Bad canned ACLs";
    return r;
  }

  return 0;
}

// 文件后还有表单部分时消费到最终边界。
int RGWPostObj_ObjStore_S3::complete_get_params()
{
  bool done;
  do {
    struct post_form_part part;
    // 每轮解析下一个字段头，读取失败直接上抛。
    int r = read_form_part_header(&part, done);
    if (r < 0) {
      return r;
    }

    ceph::bufferlist part_data;
    bool boundary;
    uint64_t chunk_size = s->cct->_conf->rgw_max_chunk_size;
    // 剩余字段也必须在一块内结束，内容不再加入前面的策略环境。
    r = read_data(part.data, chunk_size, boundary, done);
    if (r < 0 || !boundary) {
      return -EINVAL;
    }

    /* Just reading the data but not storing any results of that. */
  } while (!done);

  return 0;
}

// 按字节上限读取文件块，用边界决定是否继续拉取。
int RGWPostObj_ObjStore_S3::get_data(ceph::bufferlist& bl, bool& again)
{
  bool boundary;
  bool done;

  const uint64_t chunk_size = s->cct->_conf->rgw_max_chunk_size;
  int r = read_data(bl, chunk_size, boundary, done);
  if (r < 0) {
    return r;
  }

  // 文件边界和整个表单的结束边界可能不同。
  if (boundary) {
    if (!done) {
      /* Reached end of data, let's drain the rest of the params */
      // 先消费尾随字段，避免将其内容当作文件数据。
      r = complete_get_params();
      if (r < 0) {
       return r;
      }
    }
  }

  // 最后一块仍可能有字节，继续标志只取决于是否遇到边界。
  again = !boundary;
  // 返回文件内容字节数，不计入随后消费的其他表单字段。
  return bl.length();
}

// 上传成功后重定向优先于客户端要求的成功状态。
void RGWPostObj_ObjStore_S3::send_response()
{
  if (op_ret == 0 && parts.count("success_action_redirect")) {
    string redirect;

    part_str(parts, "success_action_redirect", &redirect);

    string tenant;
    string bucket;
    string key;
    string etag_str = "\"";

    etag_str.append(etag);
    etag_str.append("\"");

    string etag_url;

    // 对各查询值独立编码，保留带引号的实体标签语义。
    url_encode(s->bucket_tenant, tenant); /* surely overkill, but cheap */
    url_encode(s->bucket_name, bucket);
    url_encode(s->object->get_name(), key);
    url_encode(etag_str, etag_url);

    // 存在租户时在目标地址中一并传递租户和桶。
    if (!s->bucket_tenant.empty()) {
      /*
       * What we really would like is to quaily the bucket name, so
       * that the client could simply copy it and paste into next request.
       * Unfortunately, in S3 we cannot know if the client will decide
       * to come through DNS, with "bucket.tenant" syntax, or through
       * URL with "tenant\bucket" syntax. Therefore, we provide the
       * tenant separately.
       */
      redirect.append("?tenant=");
      redirect.append(tenant);
      redirect.append("&bucket=");
      redirect.append(bucket);
    } else {
      redirect.append("?bucket=");
      redirect.append(bucket);
    }
    redirect.append("&key=");
    redirect.append(key);
    redirect.append("&etag=");
    redirect.append(etag_url);

    // 拼接完成后校验整个地址，失败就转入错误回包。
    int r = check_utf8(redirect.c_str(), redirect.size());
    if (r < 0) {
      // 地址构造失败发生在写入之后，此处只改变回包结果。
      op_ret = r;
      goto done;
    }
    // 地址有效才发送跳转头并选择重定向状态。
    dump_redirect(s, redirect);
    op_ret = STATUS_REDIRECT;
  } else if (op_ret == 0 && parts.count("success_action_status")) {
    string status_string;
    uint32_t status_int;

    part_str(parts, "success_action_status", &status_string);

    // an unparsable value defaults to 204, like any value outside 200/201.
    // the object is already written, so don't turn this into an error
    // 状态字段无法解析时走默认的无正文分支。
    if (stringtoul(status_string, &status_int) < 0) {
      status_int = 0;
    }

    // 仅 200 和 201 有单独处理，其余值返回 204。
    switch (status_int) {
      case 200:
	break;
      case 201:
	op_ret = STATUS_CREATED;
	break;
      default:
	op_ret = STATUS_NO_CONTENT;
	break;
    }
  } else if (! op_ret) {
    // 未指定任何成功动作时也采用无正文状态。
    op_ret = STATUS_NO_CONTENT;
  }

done:
  // 只有创建状态需要构造上传结果正文和加密响应头。
  if (op_ret == STATUS_CREATED) {
    for (auto &it : crypt_http_responses)
      dump_header(s, it.first, it.second);
    s->formatter->open_object_section("PostResponse");
    // 以请求域名形成地址，租户存在时使用带租户的桶路径。
    std::string base_uri = compute_domain_uri(s);
    if (!s->bucket_tenant.empty()){
      s->formatter->dump_format("Location", "%s/%s:%s/%s",
                                base_uri.c_str(),
                                url_encode(s->bucket_tenant).c_str(),
                                url_encode(s->bucket_name).c_str(),
                                url_encode(s->object->get_name()).c_str());
      s->formatter->dump_string("Tenant", s->bucket_tenant);
    } else {
      s->formatter->dump_format("Location", "%s/%s/%s",
                                base_uri.c_str(),
                                url_encode(s->bucket_name).c_str(),
                                url_encode(s->object->get_name()).c_str());
    }
    s->formatter->dump_string("Bucket", s->bucket_name);
    s->formatter->dump_string("Key", s->object->get_name());
    s->formatter->dump_format("ETag", "\"%s\"", etag.c_str());
    s->formatter->close_section();
  }
  // 将表单阶段的错误说明转交统一响应逻辑。
  s->err.message = err_msg;
  set_req_state_err(s, op_ret);
  dump_errno(s);
  // 成功时按已格式化内容的字节数声明长度。
  if (op_ret >= 0) {
    dump_content_length(s, s->formatter->get_len());
  }
  // 无正文时改用响应头携带实体标签。
  if (op_ret == STATUS_NO_CONTENT) {
    dump_etag(s, etag);
  }
  end_header(s, this);
  // 只有创建结果还有待刷新的文档。
  if (op_ret != STATUS_CREATED)
    return;

  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 按表单选定的加密设置包装文件写入处理器。
int RGWPostObj_ObjStore_S3::get_encrypt_filter(
    std::unique_ptr<rgw::sal::DataProcessor> *filter,
    rgw::sal::DataProcessor *cb)
{
  std::unique_ptr<BlockCrypt> block_crypt;
  int res = rgw_s3_prepare_encrypt(s, s->yield, attrs, &block_crypt,
                                   crypt_http_responses);
  // 只有准备成功且确实需要加密才转移加密器所有权。
  if (res == 0 && block_crypt != nullptr) {
    filter->reset(new RGWPutObj_BlockEncrypt(s, s->cct, cb, std::move(block_crypt), s->yield));
  }
  return res;
}

// 恢复请求保留临时副本的可选存续天数。
struct RestoreObjectRequest {
  // 缺省与显式零天由后续参数校验区分。
  std::optional<int64_t> days;

  // 从恢复文档读取天数，暂不换算成时间戳。
  void decode_xml(XMLObj *obj) {
    RGWXMLDecoder::decode_xml("Days", days, obj);
  }

  // 回写可选的存续天数字段。
  void dump_xml(Formatter *f) const {
    encode_xml("Days", days, f);
  }
};

// 解析恢复请求并保留未指定存续天数的语义。
int RGWRestoreObj_ObjStore_S3::get_params(optional_yield y)
{ 
  std::string expected_bucket_owner;

  // 这里只读取预期桶所有者到局部变量，未据此作授权判断。
  if (s->info.env->get("x-amz-expected-bucket-owner") != nullptr) {
    expected_bucket_owner = s->info.env->get("x-amz-expected-bucket-owner");
  }

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;

  RGWXMLDecoder::XMLParser parser;
  int r = 0;
  bufferlist data;
  // 在解析恢复文档前检查输入长度和读取结果。
  std::tie(r, data) = read_all_input(s, max_size, false);

  if (r < 0) {
    return r;
  }

  if(!parser.init()) {
    return -EINVAL;
  }

   // XML 语法失败使用文档错误，字段解码异常使用参数错误。
   if (!parser.parse(data.c_str(), data.length(), 1)) {
    return -ERR_MALFORMED_XML;
  }

  RestoreObjectRequest request;

  try {
    RGWXMLDecoder::decode_xml("RestoreRequest", request, &parser);
  }
  catch (RGWXMLDecoder::err &err) {
    ldpp_dout(this, 5) << "Malformed restore request: " << err << dendl;
    return -EINVAL;
  }

  // 仅显式天数需要校验，至少保留一天。
  if (request.days) {
    if (request.days.value() < 1) {
      s->err.message = "Days must be a positive integer";
      return -EINVAL;
    }
    expiry_days = request.days.value();
    ldpp_dout(this, 10) << "expiry_days=" << expiry_days << dendl;
  } else {
    // 缺省天数保留为空，不能替换成零天。
    expiry_days=nullopt;
    ldpp_dout(this, 10) << "expiry_days=" << expiry_days << dendl;
  }

  return 0;
}

// 按恢复请求的受理结果或已有恢复状态选择响应。
void RGWRestoreObj_ObjStore_S3::send_response()
{
  // 负值直接走错误回包，不再解释为恢复状态枚举。
  if (restore_ret < 0) {
    set_req_state_err(s, restore_ret);
    dump_errno(s);
    end_header(s, this);
    dump_start(s);
    return;
  }

  if (restore_ret == 0) {
    // 返回 202 表示请求已受理，不能据此认定对象已恢复。
    s->err.http_ret = 202; // OK
 } else {
    rgw::sal::RGWRestoreStatus st = static_cast<rgw::sal::RGWRestoreStatus>(restore_ret);

    // 重复提交正在进行的恢复会收到专用错误及进行中标志。
    if (st == rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress) {
      restore_ret = -ERR_RESTORE_ALREADY_IN_PROGRESS;
      set_req_state_err(s, restore_ret);
      dump_header(s, "x-amz-restore", "ongoing-request=\"true\"");
    } else if (st == rgw::sal::RGWRestoreStatus::CloudRestored) {
      rgw::sal::Attrs attrs;
      ceph::real_time expiration_date;
      rgw::sal::RGWRestoreType rt = rgw::sal::RGWRestoreType::None;
      // 已恢复时从对象属性分别读取恢复类型和到期时间。
      attrs = s->object->get_attrs();
      auto expire_iter = attrs.find(RGW_ATTR_RESTORE_EXPIRY_DATE);
      auto type_iter = attrs.find(RGW_ATTR_RESTORE_TYPE);

      if (expire_iter != attrs.end()) {
        bufferlist bl = expire_iter->second;
        auto iter = bl.cbegin();
        decode(expiration_date, iter);
      }

      if (type_iter != attrs.end()) {
        bufferlist bl = type_iter->second;
        auto iter = bl.cbegin();
        decode(rt, iter);
      }

      // 临时副本额外报告失效日期，其他类型只报告恢复结束。
      if (rt == rgw::sal::RGWRestoreType::Temporary) {
        s->err.http_ret = 200; // OK
        dump_header(s, "x-amz-restore", "ongoing-request=\"false\", expiry-date=\""+ dump_time_to_str(expiration_date) +"\"");
      } else {
        s->err.http_ret = 200;
        dump_header(s, "x-amz-restore", "ongoing-request=\"false\"");
      }
    }
  } 

  dump_errno(s);
  end_header(s, this);
  dump_start(s);
}

// 收集删除前提、治理模式选项并完成请求认证。
int RGWDeleteObj_ObjStore_S3::get_params(optional_yield y)
{
  const char *if_unmod = s->info.env->get("HTTP_X_AMZ_DELETE_IF_UNMODIFIED_SINCE");
  const char *if_last_mod_time_match = s->info.env->get("HTTP_X_AMZ_IF_MATCH_LAST_MODIFIED_TIME");
  const char *if_size_match = s->info.env->get("HTTP_X_AMZ_IF_MATCH_SIZE");
  if_match = s->info.env->get("HTTP_IF_MATCH");

  // 只有系统请求可指定如何处理前置条件错误。
  if (s->system_request) {
    s->info.args.get_bool(RGW_SYS_PARAM_PREFIX "no-precondition-error", &no_precondition_error, false);
  }

  // 未修改时间先解码，再分别保留秒和纳秒。
  if (if_unmod) {
    std::string if_unmod_decoded = url_decode(if_unmod);
    uint64_t epoch;
    uint64_t nsec;
    if (utime_t::parse_date(if_unmod_decoded, &epoch, &nsec) < 0) {
      ldpp_dout(this, 10) << "failed to parse time: " << if_unmod_decoded << dendl;
      return -EINVAL;
    }
    unmod_since = utime_t(epoch, nsec).to_real_time();
  }

  // 精确匹配修改时间使用独立条件，解析失败返回原错误。
  if (if_last_mod_time_match) {
    std::string if_last_mod_match_decoded = url_decode(if_last_mod_time_match);
    int r = parse_time(if_last_mod_match_decoded.c_str(), &last_mod_time_match);
    // 修改时间解析失败保留时间解析器返回的错误。
    if (r < 0) {
      ldpp_dout(this, 10) << "failed to parse time: " << if_last_mod_match_decoded << dendl;
      return r;
    }
  }

  if(if_size_match) {
    string err;
    // 大小按十进制解析后转为无符号字节数，此处只检查解析错误。
    long long size_tmp = strict_strtoll(if_size_match, 10, &err);
    if (!err.empty()) {
      ldpp_dout(s, 10) << "bad size: " << if_size_match << ": " << err << dendl;
      return -EINVAL;
    }
    size_match = uint64_t(size_tmp);
  }

  // 此头仅表示请求绕过治理保留，是否获准仍取决于权限检查。
  const char *bypass_gov_header = s->info.env->get("HTTP_X_AMZ_BYPASS_GOVERNANCE_RETENTION");
  if (bypass_gov_header) {
    std::string bypass_gov_decoded = url_decode(bypass_gov_header);
    bypass_governance_mode = boost::algorithm::iequals(bypass_gov_decoded, "true");
  }

  // we're not reading any request body, so this should just match
  // the sha256 hash of an empty buffer
  // 在执行删除前完成可能挂起的正文认证。
  return do_aws4_auth_completion();
}

// 把不存在的目标视为已删除，便于重复提交单对象删除。
void RGWDeleteObj_ObjStore_S3::send_response()
{
  int r = op_ret;
  // 仅调整回包用的局部结果，其他失败照常映射。
  if (r == -ENOENT)
    r = 0;
  if (!r)
    r = STATUS_NO_CONTENT;

  set_req_state_err(s, r);
  dump_errno(s);
  // 分别返回对象版本和是否为删除标记。
  dump_header_if_nonempty(s, "x-amz-version-id", version_id);
  if (delete_marker) {
    dump_header(s, "x-amz-delete-marker", "true");
  }
  end_header(s, this);
}

// 复制目标按当前请求单独建立访问控制策略。
int RGWCopyObj_ObjStore_S3::init_dest_policy()
{
  /* build a policy for the target object */
  return create_s3_policy(s, driver, dest_policy, s->owner);
}

// 分开收集复制源的读取条件和目标的写入属性。
int RGWCopyObj_ObjStore_S3::get_params(optional_yield y)
{
  //handle object lock
  auto obj_lock_mode_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_MODE");
  auto obj_lock_date_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE");
  auto obj_legal_hold_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_LEGAL_HOLD");
  // 目标保留期限必须在未来，并且与保留模式配对。
  if (obj_lock_mode_str && obj_lock_date_str) {
    auto date = ceph::from_iso_8601(obj_lock_date_str);
    if (!date || ceph::real_clock::to_time_t(*date) <= ceph_clock_now()) {
      s->err.message = "invalid x-amz-object-lock-retain-until-date value";
      ldpp_dout(this,0) << s->err.message << dendl;
      return -EINVAL;
    }
    // 目标只接受治理或合规模式。
    if (strcmp(obj_lock_mode_str, "GOVERNANCE") != 0 && strcmp(obj_lock_mode_str, "COMPLIANCE") != 0) {
      s->err.message = "invalid x-amz-object-lock-mode value";
      ldpp_dout(this,0) << s->err.message << dendl;
      return -EINVAL;
    }
    obj_retention = new RGWObjectRetention(obj_lock_mode_str, *date);
  } else if (obj_lock_mode_str || obj_lock_date_str) {
    // 只给出其中一个字段时指明缺少配套参数。
    s->err.message = "need both x-amz-object-lock-mode and x-amz-object-lock-retain-until-date ";
    ldpp_dout(this,0) << s->err.message << dendl;
    return -EINVAL;
  }
  // 法律保留可独立设置，但必须是合法开关。
  if (obj_legal_hold_str) {
    if (strcmp(obj_legal_hold_str, "ON") != 0 && strcmp(obj_legal_hold_str, "OFF") != 0) {
      s->err.message = "invalid x-amz-object-lock-legal-hold value";
      ldpp_dout(this,0) << s->err.message << dendl;
      return -EINVAL;
    }
    obj_legal_hold = new RGWObjectLegalHold(obj_legal_hold_str);
  }

  // 复制专用条件头约束源对象的时间和实体标签。
  if_mod = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE_IF_MODIFIED_SINCE");
  if_unmod = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE_IF_UNMODIFIED_SINCE");
  if_match = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE_IF_MATCH");
  if_nomatch = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE_IF_NONE_MATCH");
  // 普通匹配条件约束被写入的目标。
  dest_if_match = s->info.env->get("HTTP_IF_MATCH");
  dest_if_nomatch = s->info.env->get("HTTP_IF_NONE_MATCH");

  // 仅内部请求能指定来源区域和只复制较新版本。
  if (s->system_request) {
    source_zone = s->info.args.get(RGW_SYS_PARAM_PREFIX "source-zone");
    s->info.args.get_bool(RGW_SYS_PARAM_PREFIX "copy-if-newer", &copy_if_newer, false);
  }

  const char *copy_source_temp = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE");
  // 有复制源头时才解释元数据和标签处理指令。
  if (copy_source_temp) {
    copy_source = copy_source_temp;
  }
  auto tmp_md_d = s->info.env->get("HTTP_X_AMZ_METADATA_DIRECTIVE");
  if (tmp_md_d) {
    // 保留源属性与用请求属性替换是两种独立模式。
    if (strcasecmp(tmp_md_d, "COPY") == 0) {
      attrs_mod = rgw::sal::ATTRSMOD_NONE;
    } else if (strcasecmp(tmp_md_d, "REPLACE") == 0) {
      attrs_mod = rgw::sal::ATTRSMOD_REPLACE;
    } else if (!source_zone.empty()) {
      // 指定来源区域时未知元数据指令回退为保留源属性。
      attrs_mod = rgw::sal::ATTRSMOD_NONE; // default for intra-zone_group copy
    } else {
      s->err.message = "Unknown metadata directive.";
      ldpp_dout(this, 0) << s->err.message << dendl;
      return -EINVAL;
    }
    // 保存原始元数据指令供执行阶段判断。
    md_directive = tmp_md_d;
  }

  // 缺少标签指令时默认继承源标签。
  copy_source_tags = true;

  auto tagging_directive = s->info.env->get("HTTP_X_AMZ_TAGGING_DIRECTIVE");
  if (tagging_directive) {
    // 替换指令未附带新标签时也要使用空集合覆盖。
    if (strcasecmp(tagging_directive, "REPLACE") == 0) {
      RGWObjTags new_tags;
      auto tag_str = s->info.env->get("HTTP_X_AMZ_TAGGING");
      if (tag_str) {
        int r = new_tags.set_from_string(tag_str);
        if (r < 0) {
          ldpp_dout(this, 0) << "setting obj tags failed with " << r << dendl;
          // 与直接上传一致，无效标签转为参数错误。
          if (r == -ERR_INVALID_TAG) {
            r = -EINVAL;
          }
          return r;
        }
      }
      obj_tags = std::move(new_tags);
      // 阻止后续复制逻辑再取源标签覆盖新集合。
      copy_source_tags = false;
    } else if (strcasecmp(tagging_directive, "COPY") != 0) {
      s->err.message = "Unknown tagging directive.";
      ldpp_dout(this, 0) << s->err.message << dendl;
      return -EINVAL;
    }
  }

  // a copy from another zone is written verbatim, so the default does not apply
  // 未指定来源区域的复制才在这里应用目标桶加密默认值。
  if (source_zone.empty()) {
    int ret = get_encryption_defaults(s);
    if (ret < 0) {
      ldpp_dout(this, 5)
        << __func__ << "(): get_encryption_defaults() returned ret=" << ret << dendl;
      return ret;
    }
  }

  // 同租户同桶同键、未指定源版本且未要求替换属性时，延后比较放置规则。
  if (source_zone.empty() &&
      (s->bucket->get_tenant() == s->src_tenant_name) &&
      (s->bucket->get_name() == s->src_bucket_name) &&
      (s->object->get_name() == s->src_object->get_name()) &&
      s->src_object_key.instance.empty() &&
      (attrs_mod != rgw::sal::ATTRSMOD_REPLACE)) {
    need_to_check_storage_class = true;
  }

  return 0;
}

// 在获得源放置规则后判定自复制是否真的改变了存储位置。
int RGWCopyObj_ObjStore_S3::check_storage_class(const rgw_placement_rule& src_placement)
{
  // 两端规则相同时拒绝前面筛出的无变化自复制。
  if (src_placement == s->dest_placement) {
    /* can only copy object into itself if replacing attrs */
    s->err.message = "This copy request is illegal because it is trying to copy "
      "an object to itself without changing the object's metadata, "
      "storage class, website redirect location or encryption attributes.";
    ldpp_dout(this, 0) << s->err.message << dendl;
    return -ERR_INVALID_REQUEST;
  }
  return 0;
}

// 首次回调发出复制响应头，后续回调只追加进度。
void RGWCopyObj_ObjStore_S3::send_partial_response(off_t ofs)
{
  if (! sent_header) {
    if (op_ret)
    set_req_state_err(s, op_ret);
    dump_errno(s);

    // 将目标加密方式随首次响应头发送。
    for (auto &it : crypt_http_responses)
      dump_header(s, it.first, it.second);

    // Explicitly use chunked transfer encoding so that we can stream the result
    // to the user without having to wait for the full length of it.
    // 最终长度尚未知，复制进度采用分块传输。
    end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);
    dump_start(s);
    // 只有成功状态才打开复制结果节点。
    if (op_ret == 0) {
      s->formatter->open_object_section_in_ns("CopyObjectResult", XMLNS_AWS_S3);
    }
    // 标记已开始响应，后续进度回调不得重发状态行。
    sent_header = true;
  } else {
    /* Send progress field. Note that this diverge from the original S3
     * spec. We do this in order to keep connection alive.
     */
    // 后续进度值来自回调提供的字节偏移。
    s->formatter->dump_int("Progress", (uint64_t)ofs);
  }
  // 刷新当前输出但保留格式化状态供完成时继续使用。
  rgw_flush_formatter(s, s->formatter);
}

// 复制结束时补发尚未发出的头并写入最终结果。
void RGWCopyObj_ObjStore_S3::send_response()
{
  // 未触发进度回调的复制也必须先初始化响应。
  if (!sent_header)
    send_partial_response(0);

  // 若进度回调已发头而复制最终失败，此处不会重发状态行或补写成功结果。
  if (op_ret == 0) {
    dump_time_exact_seconds(s, "LastModified", mtime);
    if (!etag.empty()) {
      s->formatter->dump_format("ETag", "\"%s\"",etag.c_str());
    }
    s->formatter->close_section();
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 先刷新已有格式化内容，再直接发送已生成的访问控制文档。
void RGWGetACLs_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
  rgw_flush_formatter(s, s->formatter);
  dump_body(s, acls);
}

// 复用公共访问控制参数解析并处理仅通过头授权的请求。
int RGWPutACLs_ObjStore_S3::get_params(optional_yield y)
{
  int ret =  RGWPutACLs_ObjStore::get_params(y);
  // 公共层读取成功后才调用延迟认证收尾。
  if (ret >= 0) {
    const int ret_auth = do_aws4_auth_completion();
    if (ret_auth < 0) {
      return ret_auth;
    }
  } else {
    /* a request body is not required an S3 PutACLs request--n.b.,
     * s->length is non-null iff a content length was parsed (the
     * ACP or canned ACL could be in any of 3 headers, don't worry
     * about that here) */
    // 只有已解析长度头且公共层报告缺少长度时才兼容放行。
    if ((ret == -ERR_LENGTH_REQUIRED) &&
	!!(s->length)) {
      return 0;
    }
  }
  return ret;
}

// 依据目标是否为桶调整预定义授权，再交给统一策略构造器。
int RGWPutACLs_ObjStore_S3::get_policy_from_state(const ACLOwner& owner,
                                                  RGWAccessControlPolicy& policy)
{
  // bucket-* canned acls do not apply to bucket
  // 桶级操作会清除名称中含桶关键字的预定义授权。
  if (rgw::sal::Object::empty(s->object.get())) {
    if (s->canned_acl.find("bucket") != string::npos)
      s->canned_acl.clear();
  }

  return create_s3_policy(s, driver, policy, owner);
}

// 返回访问控制更新状态，无需再次输出策略文档。
void RGWPutACLs_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

// 读取目标版本、预期所有者及属性列表的分页条件。
int RGWGetObjAttrs_ObjStore_S3::get_params(optional_yield y)
{
  string err;
  auto& env = s->info.env;
  version_id = s->info.args.get("versionId");

  auto hdr = env->get_optional("HTTP_X_AMZ_EXPECTED_BUCKET_OWNER");
  if (hdr) {
    expected_bucket_owner = *hdr;
  }

  // 分段数量上限来自请求头，格式错误返回分段错误。
  hdr = env->get_optional("HTTP_X_AMZ_MAX_PARTS");
  if (hdr) {
    max_parts = strict_strtol(hdr->c_str(), 10, &err);
    if (!err.empty()) {
      s->err.message = "Invalid value for MaxParts: " + err;
      ldpp_dout(s, 10) << "Invalid value for MaxParts " << *hdr << ": "
		       << err << dendl;
      return -ERR_INVALID_PART;
    }
    // 客户端要求超过一千段时按一千截断。
    max_parts = std::min(*max_parts, 1000);
  }

  // 分段游标按段号解析，与对象版本标识互相独立。
  hdr = env->get_optional("HTTP_X_AMZ_PART_NUMBER_MARKER");
  if (hdr) {
    marker = strict_strtol(hdr->c_str(), 10, &err);
    if (!err.empty()) {
      s->err.message = "Invalid value for PartNumberMarker: " + err;
      ldpp_dout(s, 10) << "Invalid value for PartNumberMarker " << *hdr << ": "
		       << err << dendl;
      return -ERR_INVALID_PART;
    }
  }

  // 将请求的属性名称转换成后续逐项检查的位标志。
  hdr = env->get_optional("HTTP_X_AMZ_OBJECT_ATTRIBUTES");
  if (hdr) {
    requested_attributes = recognize_attrs(*hdr);
  }

  /* XXX skipping SSE-C params for now */

  return 0;
} /* RGWGetObjAttrs_ObjStore_S3::get_params(...) */

// 读取属性只检查解密准备条件，无需构造传输数据的过滤器。
int RGWGetObjAttrs_ObjStore_S3::get_decrypt_filter(
    std::unique_ptr<RGWGetObj_Filter> *filter,
    RGWGetObj_Filter* cb, bufferlist* manifest_bl)
{
  // we aren't actually decrypting the data, but for objects encrypted with
  // SSE-C we do need to verify that required headers are present and valid
  //
  // in the SSE-KMS and SSE-S3 cases, this unfortunately causes us to fetch
  // decryption keys which we don't need :(
  // 只核验当前对象的加密参数，不采用复制源头字段。
  static constexpr bool copy_source = false;
  // 不接收块加密器和加密响应头，仅传播校验结果。
  return rgw_s3_prepare_decrypt(s, s->yield, attrs, nullptr,
                                nullptr, copy_source);
}

// 按属性选择位生成结果，分段详情在回包阶段单独列举。
void RGWGetObjAttrs_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);

  if (op_ret == 0) {
    // 成功后以实际读取到的对象实例回报版本。
    version_id = s->object->get_instance();

    // x-amz-delete-marker: DeleteMarker // not sure we can plausibly do this?
    dump_last_modified(s, lastmod);
    // 回报的是实际读取的版本，空版本标识省略。
    dump_header_if_nonempty(s, "x-amz-version-id", version_id);
    // x-amz-request-charged: RequestCharged
  }

  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  if (op_ret == 0) {
    s->formatter->open_object_section("GetObjectAttributes");
    // 请求实体标签时优先使用已有的组合标签。
    if (requested_attributes & as_flag(ReqAttributes::Etag)) {
      if (lo_etag.empty()) {
       auto iter = attrs.find(RGW_ATTR_ETAG);
       if (iter != attrs.end()) {
	 lo_etag = iter->second.to_str();
       }
      }
      s->formatter->dump_string("ETag", lo_etag);
    }

    // 只有请求校验信息才解码存储的校验属性。
    if (requested_attributes & as_flag(ReqAttributes::Checksum)) {
      s->formatter->open_object_section("Checksum");
      auto iter = attrs.find(RGW_ATTR_CKSUM);
      if (iter != attrs.end()) {
	try {
	  rgw::cksum::Cksum cksum;
	  auto bliter = iter->second.cbegin();
	  // 解码失败只记录错误，当前响应头已经发出。
	  cksum.decode(bliter);
	  // 结合分段信息判断组合校验与整对象校验。
	  auto cksum_type =
	    rgw::cksum::get_checksum_type(cksum,
	      (multipart_parts_count && multipart_parts_count > 0) /* is_multipart */);
	  // 组合摘要后附段数，其他摘要直接输出。
	  if (std::get<0>(cksum_type) == rgw::cksum::Cksum::FLAG_COMPOSITE) {
	    /* cksum was computed with a digest algorithm, or predates the 2025
	       update that introduced CRC combining */
	    s->formatter->dump_string(cksum.element_name(),
				      fmt::format("{}-{}", cksum.to_armor(),
						  *multipart_parts_count));
	  } else {
	    /* a full object checksum, if multipart, because the checksum is CRC family */
	    s->formatter->dump_string(cksum.element_name(), cksum.to_armor());
	  }
	  s->formatter->dump_string("ChecksumType", std::get<1>(cksum_type));
	} catch (buffer::error& err) {
	  ldpp_dout(this, 0)
	    << "ERROR: could not decode stored cksum, caught buffer::error" << dendl;
	}
      }
      s->formatter->close_section(); /* Checksum */
    } /* Checksum */

    // 需要分段详情且已知段数为正时才访问对象清单。
    if (requested_attributes & as_flag(ReqAttributes::ObjectParts)) {
      if (multipart_parts_count && multipart_parts_count > 0) {

	/* XXX the following was needed to see a manifest at list_parts()! */
	// 加载对象状态使列段接口能看到清单，失败后此处仍继续。
	op_ret = s->object->load_obj_state(s, s->yield);
	if (op_ret < 0) {
	  ldpp_dout_fmt(this, 0,
			"ERROR: {} load_obj_state() failed ret={}", __func__,
			op_ret);
	}

	ldpp_dout_fmt(this, 16,
		      "{} attr flags={} parts_count={}",
		      __func__, requested_attributes, *multipart_parts_count);

        s->formatter->open_object_section("ObjectParts");

	bool truncated = false;
	int next_marker;

	using namespace rgw::sal;

	// 默认从零游标开始，最多取一千段，输出参数接收续列位置。
	int ret =
	  s->object->list_parts(
            this, s->cct,
	    max_parts ? *max_parts : 1000,
	    marker ? *marker : 0,
	    &next_marker, &truncated,
	    [&](const Object::Part& part) -> int {
	      // 每次回调写一个分段的编号、字节数和可选摘要。
	      s->formatter->open_object_section("Part");
	      s->formatter->dump_int("PartNumber", part.part_number);
	      s->formatter->dump_unsigned("Size", part.part_size);
	      // 存在分段校验算法时才追加该段摘要。
	      if (part.cksum.type != rgw::cksum::Type::none) {
		/* parts always have a non-digest checksum */
		s->formatter->dump_string(part.cksum.element_name(), part.cksum.to_armor());
	      }
	      s->formatter->close_section(); /* Part */
	      return 0;
	    }, s->yield);

	// 列段失败只记录日志，不在此处重新发送 HTTP 状态。
	if (ret < 0) {
	  ldpp_dout_fmt(this, 0,
			"ERROR: {} list-parts failed for {}",
			__func__, s->object->get_name());
	}
	/* AWS docs disagree on the name of this element */
	// 两个兼容字段报告全部段数，当前页是否结束另由截断位说明。
	s->formatter->dump_int("PartsCount", *multipart_parts_count);
	s->formatter->dump_int("TotalPartsCount", *multipart_parts_count);
	s->formatter->dump_bool("IsTruncated", truncated);
	if (max_parts) {
	  s->formatter->dump_int("MaxParts", *max_parts);
	}
	// 只有截断时下一段游标才有意义。
	if(truncated) {
	  s->formatter->dump_int("NextPartNumberMarker", next_marker);
	}
	if (marker) {
	  s->formatter->dump_int("PartNumberMarker", *marker);
	}
	s->formatter->close_section();
      } /* multipart_parts_count positive */
    } /* ObjectParts */

    // 对象大小按请求上下文中的总字节数返回。
    if (requested_attributes & as_flag(ReqAttributes::ObjectSize)) {
      s->formatter->dump_int("ObjectSize", s->obj_size);
    }

    // 缺少存储类别属性时按标准类别回报。
    if (requested_attributes & as_flag(ReqAttributes::StorageClass)) {
      auto iter = attrs.find(RGW_ATTR_STORAGE_CLASS);
      if (iter != attrs.end()) {
	s->formatter->dump_string("StorageClass", iter->second.to_str());
      } else {
	s->formatter->dump_string("StorageClass", "STANDARD");
      }
    }
    s->formatter->close_section();
  } /* op_ret == 0 */

  rgw_flush_formatter_and_reset(s, s->formatter);
} /* RGWGetObjAttrs_ObjStore_S3::send_response */

// 从已加载的桶属性中取出并解码生命周期配置。
void RGWGetLC_ObjStore_S3::execute(optional_yield y)
{
  config.set_ctx(s->cct);

  map<string, bufferlist>::iterator aiter = s->bucket_attrs.find(RGW_ATTR_LC);
  // 未配置和已有配置损坏分别返回不存在和输入输出错误。
  if (aiter == s->bucket_attrs.end()) {
    op_ret = -ENOENT;
    return;
  }

  bufferlist::const_iterator iter{&aiter->second};
  try {
      // 反序列化存储格式，成功后留给响应阶段生成 XML。
      config.decode(iter);
    } catch (const buffer::error& e) {
      ldpp_dout(this, 0) << __func__ <<  "decode life cycle config failed" << dendl;
      op_ret = -EIO;
      return;
    }
}

// 将缺失的生命周期配置转换为专用协议错误。
void RGWGetLC_ObjStore_S3::send_response()
{
  if (op_ret) {
    if (op_ret == -ENOENT) {
      set_req_state_err(s, ERR_NO_SUCH_LC);
    } else {
      set_req_state_err(s, op_ret);
    }
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  // 只有成功解码才输出完整规则文档。
  if (op_ret < 0)
    return;

  encode_xml("LifecycleConfiguration", XMLNS_AWS_S3, config, s->formatter);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 写入生命周期规则后只报告操作状态。
void RGWPutLC_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

// 删除生命周期设置成功时返回无正文状态。
void RGWDeleteLC_ObjStore_S3::send_response()
{
  if (op_ret == 0)
      op_ret = STATUS_NO_CONTENT;
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);
}

// 读取跨域规则时将属性缺失解释为未配置跨域访问。
void RGWGetCORS_ObjStore_S3::send_response()
{
  if (op_ret) {
    if (op_ret == -ENOENT)
      set_req_state_err(s, ERR_NO_SUCH_CORS_CONFIGURATION);
    else
      set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, NULL, to_mime_type(s->format));
  dump_start(s);
  // 成功后使用 S3 专用序列化方式直接输出跨域文档。
  if (! op_ret) {
    string cors;
    RGWCORSConfiguration_S3 *s3cors =
      static_cast<RGWCORSConfiguration_S3 *>(&bucket_cors);
    stringstream ss;

    s3cors->to_xml(ss);
    cors = ss.str();
    dump_body(s, cors);
  }
}

// 校验跨域配置根节点和规则条数，再生成桶属性。
int RGWPutCORS_ObjStore_S3::get_params(optional_yield y)
{
  RGWCORSXMLParser_S3 parser(this, s->cct);
  RGWCORSConfiguration_S3 *cors_config;

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;

  int r = 0;
  bufferlist data;
  // 先按配置限制跨域文档的输入字节数。
  std::tie(r, data) = read_all_input(s, max_size, false);
  if (r < 0) {
    return r;
  }

  if (!parser.init()) {
    return -EINVAL;
  }

  char* buf = data.c_str();
  // 空缓冲或 XML 语法错误都无法生成规则。
  if (!buf || !parser.parse(buf, data.length(), 1)) {
    return -ERR_MALFORMED_XML;
  }
  // 即使语法正确也必须找到跨域配置根节点。
  cors_config =
    static_cast<RGWCORSConfiguration_S3 *>(parser.find_first(
					     "CORSConfiguration"));
  if (!cors_config) {
    return -ERR_MALFORMED_XML;
  }

#define CORS_RULES_MAX_NUM      100
  // 负上限回退到一百条，零值仍作为有效限制。
  int max_num = s->cct->_conf->rgw_cors_rules_max_num;
  if (max_num < 0) {
    max_num = CORS_RULES_MAX_NUM;
  }
  int cors_rules_num = cors_config->get_rules().size();
  // 超出条数限制时使用跨域规则专用错误。
  if (cors_rules_num > max_num) {
    ldpp_dout(this, 4) << "An cors config can have up to "
                     << max_num
                     << " rules, request cors rules num: "
                     << cors_rules_num << dendl;
    s->err.message = "The number of CORS rules should not exceed allowed limit of "
                     + std::to_string(max_num) + " rules.";
    return -ERR_INVALID_CORS_RULES_ERROR;
  }

  // forward bucket cors requests to meta master zone
  // 非主区域转发使用原文，本地存储使用下方编码结果。
  if (!driver->is_meta_master()) {
    /* only need to keep this data around if we're not meta master */
    in_data.append(data);
  }

  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    ldpp_dout(this, 15) << "CORSConfiguration";
    cors_config->to_xml(*_dout);
    *_dout << dendl;
  }

  // 在解析树销毁前把配置编码到操作持有的缓冲区。
  cors_config->encode(cors_bl);

  return 0;
}

// 跨域配置写入结果直接结束响应头。
void RGWPutCORS_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, NULL, to_mime_type(s->format));
  dump_start(s);
}

// 删除不存在的跨域配置与成功删除采用相同的无正文状态。
void RGWDeleteCORS_ObjStore_S3::send_response()
{
  int r = op_ret;
  if (!r || r == -ENOENT)
    r = STATUS_NO_CONTENT;

  set_req_state_err(s, r);
  dump_errno(s);
  end_header(s, NULL);
}

// 跨域预检根据来源和方法匹配结果返回允许的请求头。
void RGWOptionsCORS_ObjStore_S3::send_response()
{
  string hdrs, exp_hdrs;
  uint32_t max_age = CORS_MAX_AGE_INVALID;
  /*EACCES means, there is no CORS registered yet for the bucket
   *ENOENT means, there is no match of the Origin in the list of CORSRule
   */
  // 没有匹配来源时按拒绝访问回包。
  if (op_ret == -ENOENT)
    op_ret = -EACCES;
  if (op_ret < 0) {
    set_req_state_err(s, op_ret);
    dump_errno(s);
    end_header(s, NULL);
    return;
  }
  // 预检通过后才取得允许头、公开头和缓存有效期。
  get_response_params(hdrs, exp_hdrs, &max_age);

  dump_errno(s);
  // 将命中的来源和请求方法一并写入跨域响应。
  dump_access_control(s, origin, req_meth, hdrs.c_str(), exp_hdrs.c_str(),
		      max_age);
  end_header(s, NULL);
}

// 返回默认加密配置的写入状态。
void RGWPutBucketEncryption_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

// 桶加密属性缺失需要映射为未配置加密的专用错误。
void RGWGetBucketEncryption_ObjStore_S3::send_response()
{
  if (op_ret) {
    if (op_ret == -ENOENT)
      set_req_state_err(s, ERR_NO_SUCH_BUCKET_ENCRYPTION_CONFIGURATION);
    else
      set_req_state_err(s, op_ret);
  }

  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  // 成功时输出完整的服务端加密配置。
  if (!op_ret) {
    // 使用桶级加密配置根节点，区别于单个对象的加密头。
    encode_xml("ServerSideEncryptionConfiguration", XMLNS_AWS_S3,
      bucket_encryption_conf, s->formatter);
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 删除加密配置只将成功转换为无正文。
void RGWDeleteBucketEncryption_ObjStore_S3::send_response()
{
  if (op_ret == 0) {
    op_ret = STATUS_NO_CONTENT;
  }

  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s,this);
}

// 解析桶的对象所有权规则，保留具体的文档错误说明。
int RGWPutBucketOwnershipControls_ObjStore_S3::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  int ret = 0;
  // 将原文限长读入操作成员，供后续阶段使用。
  std::tie(ret, data) = read_all_input(s, max_size, false);
  if (ret < 0) {
    return ret;
  }

  RGWXMLParser parser;
  if (!parser.init()) {
    return -EINVAL;
  }
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    ldpp_dout(this, 5) << "ERROR: malformed XML" << dendl;
    return -ERR_MALFORMED_XML;
  }
  // 语法有效仍需检查所有权控制根节点。
  XMLObj* o = parser.find_first("OwnershipControls");
  if (!o) {
    s->err.message = "Missing required element OwnershipControls";
    return -ERR_MALFORMED_XML;
  }
  // 解码规则失败时保留解析器写入请求的错误信息。
  if (!ownership.decode_xml(o, s->err.message)) {
    return -ERR_MALFORMED_XML;
  }
  return 0;
}

// 写入所有权控制后仅报告操作结果。
void RGWPutBucketOwnershipControls_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

// 读取时将缺失的所有权控制与普通读取错误分开。
void RGWGetBucketOwnershipControls_ObjStore_S3::send_response()
{
  if (op_ret) {
    if (op_ret == -ENOENT)
      set_req_state_err(s, -ERR_NO_SUCH_OWNERSHIP_CONTROLS);
    else
      set_req_state_err(s, op_ret);
  }

  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  // 只有成功读取才返回所有权文档。
  if (!op_ret) {
    encode_xml("OwnershipControls", XMLNS_AWS_S3, ownership, s->formatter);
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 删除所有权设置成功后返回空正文。
void RGWDeleteBucketOwnershipControls_ObjStore_S3::send_response()
{
  if (op_ret == 0) {
    op_ret = STATUS_NO_CONTENT;
  }

  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// 将计费开关转换为请求者或桶所有者两种协议取值。
void RGWGetRequestPayment_ObjStore_S3::send_response()
{
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  s->formatter->open_object_section_in_ns("RequestPaymentConfiguration", XMLNS_AWS_S3);
  const char *payer = requester_pays ? "Requester" :  "BucketOwner";
  s->formatter->dump_string("Payer", payer);
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 付款配置解析器负责从普通节点中提取付款主体。
class RGWSetRequestPaymentParser : public RGWXMLParser
{
  // 所有元素都用通用节点保存，不在解析时解释付款人。
  XMLObj *alloc_obj(const char *el) override {
    return new XMLObj;
  }

public:
  // 构造时无需设置付款人，读取配置时再决定默认值。
  RGWSetRequestPaymentParser() {}
  // 解析节点随基类解析器释放。
  ~RGWSetRequestPaymentParser() override {}

  // 要求配置根节点存在，付款字段缺省时由桶所有者付费。
  int get_request_payment_payer(bool *requester_pays) {
    XMLObj *config = find_first("RequestPaymentConfiguration");
    if (!config)
      return -EINVAL;

    *requester_pays = false;

    // 没有付款字段时保持刚设置的默认值。
    XMLObj *field = config->find_first("Payer");
    if (!field)
      return 0;

    auto& s = field->get_data();

    // 忽略大小写匹配两种付款主体，其他名称无效。
    if (stringcasecmp(s, "Requester") == 0) {
      *requester_pays = true;
    } else if (stringcasecmp(s, "BucketOwner") != 0) {
      return -EINVAL;
    }

    return 0;
  }
};

// 限长读取付款设置并提取布尔开关。
int RGWSetRequestPayment_ObjStore_S3::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;

  int r = 0;
  std::tie(r, in_data) = read_all_input(s, max_size, false);

  if (r < 0) {
    return r;
  }


  RGWSetRequestPaymentParser parser;

  // 区分解析器初始化失败和用户文档格式错误。
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
    return -EIO;
  }

  char* buf = in_data.c_str();
  if (!parser.parse(buf, in_data.length(), 1)) {
    ldpp_dout(this, 10) << "failed to parse data: " << buf << dendl;
    return -EINVAL;
  }

  // 由专用解析器决定缺省付款人及非法值的处理。
  return parser.get_request_payment_payer(&requester_pays);
}

// 返回付款设置变更的最终状态。
void RGWSetRequestPayment_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// 初始化上传会话时确定后续各段共享的属性和校验方式。
int RGWInitMultipart_ObjStore_S3::get_params(optional_yield y)
{
  int ret;

  // 在保存上传元数据之前补齐桶默认加密设置。
  ret = get_encryption_defaults(s);
  if (ret < 0) {
    ldpp_dout(this, 5) << __func__ << "(): get_encryption_defaults() returned ret=" << ret << dendl;
    return ret;
  }

  // 会话的初始访问控制以当前请求所有者为准。
  ret = create_s3_policy(s, driver, policy, s->owner);
  if (ret < 0)
    return ret;

  // 标签在初始化阶段解析，非法标签按上传参数错误返回。
  auto tag_str = s->info.env->get("HTTP_X_AMZ_TAGGING");
  if(tag_str) {
    ret = obj_tags.set_from_string(tag_str);
    if (ret < 0) {
      ldpp_dout(this, 0) << "setting obj tags failed with " << ret << dendl;
      if (ret == -ERR_INVALID_TAG) {
        ret = -EINVAL; // s3 returns only -EINVAL for PUT requests
      }
      return ret;
    }
  }

  //handle object lock
  auto obj_lock_mode_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_MODE");
  auto obj_lock_date_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE");
  auto obj_legal_hold_str = s->info.env->get("HTTP_X_AMZ_OBJECT_LOCK_LEGAL_HOLD");
  // 保留期限和模式必须配套，截止时间按秒比较且须在未来。
  if (obj_lock_mode_str && obj_lock_date_str) {
    auto date = ceph::from_iso_8601(obj_lock_date_str);
    // 解析失败和已经到期都不能创建带保留期限的上传。
    if (!date || ceph::real_clock::to_time_t(*date) <= ceph_clock_now()) {
      ldpp_dout(this,0) << "invalid x-amz-object-lock-retain-until-date value" << dendl;
      return -EINVAL;;
    }
    // 限定可保存到会话中的两种保留模式。
    if (strcmp(obj_lock_mode_str, "GOVERNANCE") != 0 && strcmp(obj_lock_mode_str, "COMPLIANCE") != 0) {
      ldpp_dout(this,0) << "invalid x-amz-object-lock-mode value" << dendl;
      return -EINVAL;
    }
    obj_retention = RGWObjectRetention(obj_lock_mode_str, *date);
  } else if ((obj_lock_mode_str && !obj_lock_date_str) || (!obj_lock_mode_str && obj_lock_date_str)) {
    ldpp_dout(this,0) << "need both x-amz-object-lock-mode and x-amz-object-lock-retain-until-date " << dendl;
    return -EINVAL;
  }
  // 法律保留开关单独校验，不能用其他布尔拼写。
  if (obj_legal_hold_str) {
    if (strcmp(obj_legal_hold_str, "ON") != 0 && strcmp(obj_legal_hold_str, "OFF") != 0) {
      ldpp_dout(this,0) << "invalid x-amz-object-lock-legal-hold value" << dendl;
      return -EINVAL;
    }
    obj_legal_hold = RGWObjectLegalHold(obj_legal_hold_str);
  }
  // 目标桶未开启对象锁时拒绝携带任一锁定属性。
  if (!s->bucket->get_info().obj_lock_enabled() && (obj_retention || obj_legal_hold)) {
    ldpp_dout(this, 0) << "ERROR: object retention or legal hold can't be set if bucket object lock not configured" << dendl;
    return -ERR_INVALID_REQUEST;
  }

  /* checksums */
  auto checksum_type_hdr =
    s->info.env->get_optional("HTTP_X_AMZ_CHECKSUM_TYPE");

  /* composite or "full object" */
  // 先选分段算法，再结合客户端指定的校验类型生成标志。
  cksum_algo = putobj::multipart_cksum_algo(*(s->info.env));
  cksum_flags = putobj::parse_cksum_flags(cksum_algo, checksum_type_hdr);

  // 算法和组合方式不兼容时不能创建上传会话。
  auto aok = cksum::permitted_cksum_algo_and_type(cksum_algo, cksum_flags);
  if (! std::get<0>(aok)) {
    ldpp_dout_fmt(this, 5,
		  "ERROR: {} checksum type {} not compatible with checksum algorithm {}",
		  __func__, std::get<1>(aok), std::get<2>(aok));
    return -ERR_INVALID_REQUEST;
  }

  return 0;
} /* RGWInitMultipart_ObjStore_S3::get_params() */

// 返回上传标识，并报告加密、生命周期和校验选项。
void RGWInitMultipart_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  for (auto &it : crypt_http_responses)
     dump_header(s, it.first, it.second);
  ceph::real_time abort_date;
  string rule_id;
  // 以会话修改时间匹配未完成上传的自动中止规则。
  bool exist_multipart_abort = get_s3_multipart_abort_header(s, mtime, abort_date, rule_id);
  // 只有命中规则时输出中止日期及非空规则标识。
  if (exist_multipart_abort) {
    dump_time_header(s, "x-amz-abort-date", abort_date);
    dump_header_if_nonempty(s, "x-amz-abort-rule-id", rule_id);
  }
  // 有实际校验算法时通知客户端后续分段所用算法。
  if (cksum_algo != rgw::cksum::Type::none) {
    dump_header(s, "x-amz-checksum-algorithm", to_uc_string(cksum_algo));
  }
  end_header(s, this, to_mime_type(s->format));
  // 初始化成功才把桶、键和上传标识交给客户端。
  if (op_ret == 0) {
    dump_start(s);
    s->formatter->open_object_section_in_ns("InitiateMultipartUploadResult", XMLNS_AWS_S3);
    if (!s->bucket_tenant.empty())
      s->formatter->dump_string("Tenant", s->bucket_tenant);
    s->formatter->dump_string("Bucket", s->bucket_name);
    s->formatter->dump_string("Key", s->object->get_name());
    s->formatter->dump_string("UploadId", upload_id);
    s->formatter->close_section();
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 初始化只准备加密属性与响应头，还没有分段数据需要加密。
int RGWInitMultipart_ObjStore_S3::prepare_encryption(map<string, bufferlist>& attrs)
{
  int res = 0;
  res = rgw_s3_prepare_encrypt(s, s->yield, attrs, nullptr, crypt_http_responses);
  return res;
}

// 读取完成清单后补充条件写参数并结束正文认证。
int RGWCompleteMultipart_ObjStore_S3::get_params(optional_yield y)
{
  // 公共层读取合并清单失败时无需再处理条件头。
  int ret = RGWCompleteMultipart_ObjStore::get_params(y);
  if (ret < 0) {
    return ret;
  }

  // 匹配条件约束最终合并写入的目标对象。
  if_match = s->info.env->get("HTTP_IF_MATCH");
  if_nomatch = s->info.env->get("HTTP_IF_NONE_MATCH");

  // 查询中的元数据和加密参数也参与完成阶段。
  map_qs_metadata(s, true);

  return do_aws4_auth_completion();
}

// 根据会话保存的加密模式判断合并前需要的客户密钥检查。
int RGWCompleteMultipart_ObjStore_S3::verify_encryption(map<string, bufferlist>& attrs,
                                                        rgw::cksum::Type cksum_type)
{
  // s3 only needs the sse-c key here for checksummed uploads; verify it whenever it's sent
  const std::string stored_mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
  // 即使后面允许省略密钥，也要先检查桶是否已禁用客户密钥。
  if (stored_mode.starts_with("SSE-C")) {
    /*
     * an sse-c multipart upload may have started before the bucket
     * blocked sse-c; refuse to complete it
     */
    int res = rgw_s3_check_sse_c_blocked(s);
    if (res < 0) {
      return res;
    }
  }
  // 仅客户密钥模式、无校验算法且完全未给客户密钥头时提前通过。
  if (stored_mode.starts_with("SSE-C") &&
      cksum_type == rgw::cksum::Type::none &&
      !s->info.env->exists_prefix("HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_")) {
    return 0;
  }
  static constexpr bool copy_source = false;
  // 其余情况验证解密参数并准备响应头，无需输出块加密器。
  return rgw_s3_prepare_decrypt(s, s->yield, attrs, nullptr,
                                &crypt_http_responses, copy_source);
}

// 合并完成后回报版本和加密头，成功才生成对象结果。
void RGWCompleteMultipart_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  // 最终对象版本与加密响应头在成功文档之前发送。
  dump_header_if_nonempty(s, "x-amz-version-id", version_id);
  for (auto &it : crypt_http_responses)
    dump_header(s, it.first, it.second);
  end_header(s, this, to_mime_type(s->format));
  if (op_ret == 0) {
    dump_start(s);
    s->formatter->open_object_section_in_ns("CompleteMultipartUploadResult", XMLNS_AWS_S3);
    // 用请求域名和可选租户构造最终对象地址。
    std::string base_uri = compute_domain_uri(s);
    if (!s->bucket_tenant.empty()) {
      s->formatter->dump_format("Location", "%s/%s:%s/%s",
	  base_uri.c_str(),
	  s->bucket_tenant.c_str(),
	  s->bucket_name.c_str(),
	  s->object->get_name().c_str()
          );
      s->formatter->dump_string("Tenant", s->bucket_tenant);
    } else {
      s->formatter->dump_format("Location", "%s/%s/%s",
	  base_uri.c_str(),
	  s->bucket_name.c_str(),
	  s->object->get_name().c_str()
          );
    }
    s->formatter->dump_string("Bucket", s->bucket_name);
    s->formatter->dump_string("Key", s->object->get_name());
    s->formatter->dump_format("ETag", "\"%s\"", etag.c_str());
    // 已生成编码摘要时按分段对象判定并报告校验类型。
    if (armored_cksum) [[likely]] {
      auto cksum_type
	= rgw::cksum::get_checksum_type(*cksum, true /* is_multipart */);
      s->formatter->dump_string(cksum->element_name(), *armored_cksum);
      s->formatter->dump_string("ChecksumType", std::get<1>(cksum_type));
    }
    s->formatter->close_section();
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 中止上传成功只返回无正文状态，失败保留具体错误。
void RGWAbortMultipart_ObjStore_S3::send_response()
{
  int r = op_ret;
  if (!r)
    r = STATUS_NO_CONTENT;

  set_req_state_err(s, r);
  dump_errno(s);
  end_header(s, this);
}

// 列举单次上传已保存的分段和续列游标。
void RGWListMultipart_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  // Explicitly use chunked transfer encoding so that we can stream the result
  // to the user without having to wait for the full length of it.
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);

  if (op_ret == 0) {
    dump_start(s);
    s->formatter->open_object_section_in_ns("ListPartsResult", XMLNS_AWS_S3);
    map<uint32_t, std::unique_ptr<rgw::sal::MultipartPart>>::iterator iter;
    map<uint32_t, std::unique_ptr<rgw::sal::MultipartPart>>::reverse_iterator test_iter;
    int cur_max = 0;

    // 从有序段表末项取本页最大段号，空页保持零。
    iter = upload->get_parts().begin();
    test_iter = upload->get_parts().rbegin();
    if (test_iter != upload->get_parts().rend()) {
      cur_max = test_iter->first;
    }
    if (!s->bucket_tenant.empty())
      s->formatter->dump_string("Tenant", s->bucket_tenant);
    s->formatter->dump_string("Bucket", s->bucket_name);
    s->formatter->dump_string("Key", s->object->get_name());
    s->formatter->dump_string("UploadId", upload_id);
    s->formatter->dump_string("StorageClass", placement->get_storage_class());
    // 当前游标与下一游标分开返回，是否续列还要看截断标志。
    s->formatter->dump_int("PartNumberMarker", marker);
    s->formatter->dump_int("NextPartNumberMarker", cur_max);
    s->formatter->dump_int("MaxParts", max_parts);
    s->formatter->dump_string("IsTruncated", (truncated ? "true" : "false"));

    // 所有者从上传策略中取得。
    ACLOwner& owner = policy.get_owner();
    dump_owner(s, owner.id, owner.display_name);

    /* TODO: missing initiator:
       Container element that identifies who initiated the multipart upload. If the initiator is an AWS account, this element provides the same information as the Owner element. If the initiator is an IAM User, this element provides the user ARN and display name, see https://docs.aws.amazon.com/AmazonS3/latest/API/API_ListParts.html */

    // 只对协议支持的算法输出校验名称。
    if (cksum && cksum->aws()) {
      s->formatter->dump_string("ChecksumAlgorithm", cksum->uc_type_string());
    }

    // 按段号逐个输出修改时间、实体标签和字节数。
    for (; iter != upload->get_parts().end(); ++iter) {
      // 迭代器只借用会话持有的分段对象，输出过程不转移所有权。
      rgw::sal::MultipartPart* part = iter->second.get();
      s->formatter->open_object_section("Part");

      dump_time_exact_seconds(s, "LastModified", part->get_mtime());

      s->formatter->dump_unsigned("PartNumber", part->get_num());
      s->formatter->dump_format("ETag", "\"%s\"", part->get_etag().c_str());
      s->formatter->dump_unsigned("Size", part->get_size());
      // 每段单独判断是否存在可返回的校验值。
      auto& part_cksum = part->get_cksum();
      if (part_cksum && part_cksum->aws()) {
	s->formatter->dump_string(part_cksum->element_name(),
				  part_cksum->to_armor());
      }
      s->formatter->close_section();
    }
    s->formatter->close_section();
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
}

// 列举桶内未完成的上传，按键和上传标识共同分页。
void RGWListBucketMultiparts_ObjStore_S3::send_response()
{
  if (op_ret < 0)
    set_req_state_err(s, op_ret);
  dump_errno(s);

  // Explicitly use chunked transfer encoding so that we can stream the result
  // to the user without having to wait for the full length of it.
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);
  dump_start(s);
  // 请求失败时结束响应，不生成空上传列表。
  if (op_ret < 0)
    return;

  s->formatter->open_object_section_in_ns("ListMultipartUploadsResult", XMLNS_AWS_S3);
  if (!s->bucket_tenant.empty())
    s->formatter->dump_string("Tenant", s->bucket_tenant);
  s->formatter->dump_string("Bucket", s->bucket_name);
  if (!prefix.empty())
    s->formatter->dump_string("Prefix", prefix);
  // 当前页和下一页的两组游标分别按非空字段输出。
  if (!marker_key.empty())
    s->formatter->dump_string("KeyMarker", marker_key);
  if (!marker_upload_id.empty())
    s->formatter->dump_string("UploadIdMarker", marker_upload_id);
  if (!next_marker_key.empty())
    s->formatter->dump_string("NextKeyMarker", next_marker_key);
  if (!next_marker_upload_id.empty())
    s->formatter->dump_string("NextUploadIdMarker", next_marker_upload_id);
  s->formatter->dump_int("MaxUploads", max_uploads);
  if (!delimiter.empty())
    s->formatter->dump_string("Delimiter", delimiter);
  s->formatter->dump_string("IsTruncated", (is_truncated ? "true" : "false"));

  if (op_ret >= 0) {
    vector<std::unique_ptr<rgw::sal::MultipartUpload>>::iterator iter;
    // 每次上传独立成项，同一个键可对应多个上传标识。
    for (iter = uploads.begin(); iter != uploads.end(); ++iter) {
      rgw::sal::MultipartUpload* upload = iter->get();
      s->formatter->open_array_section("Upload");
      dump_urlsafe(s, encode_url, "Key", upload->get_key(), false);
      s->formatter->dump_string("UploadId", upload->get_upload_id());
      // 此处发起人与所有者都取上传记录的所有者。
      const ACLOwner& owner = upload->get_owner();
      dump_owner(s, owner.id, owner.display_name, "Initiator");
      dump_owner(s, owner.id, owner.display_name); // Owner
      s->formatter->dump_string("StorageClass", "STANDARD");
      dump_time(s, "Initiated", upload->get_mtime());
      s->formatter->close_section();
    }
    // 按分隔符合并的公共前缀与上传项分开返回。
    if (!common_prefixes.empty()) {
      s->formatter->open_array_section("CommonPrefixes");
      for (const auto& kv : common_prefixes) {
        dump_urlsafe(s, encode_url, "Prefix", kv.first, false);
      }
      s->formatter->close_section();
    }
  }
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 批量删除先读取请求体，再解析治理选项和完成认证。
int RGWDeleteMultiObj_ObjStore_S3::get_params(optional_yield y)
{
  // 公共层读取失败时不能继续解析或执行对象清单。
  int ret = RGWDeleteMultiObj_ObjStore::get_params(y);
  if (ret < 0) {
    return ret;
  }

  // 请求绕过治理保留只设置意图，具体删除仍需授权。
  const char *bypass_gov_header = s->info.env->get("HTTP_X_AMZ_BYPASS_GOVERNANCE_RETENTION");
  if (bypass_gov_header) {
    std::string bypass_gov_decoded = url_decode(bypass_gov_header);
    bypass_governance_mode = boost::algorithm::iequals(bypass_gov_decoded, "true");
  }

  // 执行各对象删除之前检查完整正文的签名。
  return do_aws4_auth_completion();
}

// 批量请求的 HTTP 状态至多发送一次。
void RGWDeleteMultiObj_ObjStore_S3::send_status()
{
  // 防止完成阶段再次输出已在批处理开始时发送的状态。
  if (! status_dumped) {
    if (op_ret < 0)
      set_req_state_err(s, op_ret);
    dump_errno(s);
    // 标记整批状态已写出，逐项失败不再触发第二个状态行。
    status_dumped = true;
  }
}

// 逐对象操作开始前打开分块响应，后续失败写在结果内。
void RGWDeleteMultiObj_ObjStore_S3::begin_response()
{

  if (!status_dumped) {
    send_status();
  }

  dump_start(s);
  // Explicitly use chunked transfer encoding so that we can stream the result
  // to the user without having to wait for the full length of it.
  // 各对象的执行结果尚未知，无法提前给出完整正文长度。
  end_header(s, this, to_mime_type(s->format), CHUNKED_TRANSFER_ENCODING);
  s->formatter->open_object_section_in_ns("DeleteResult", XMLNS_AWS_S3);

  // 先刷新结果根节点，后续由批量分派流程分批刷新条目。
  rgw_flush_formatter(s, s->formatter);
}

// 逐项删除回调把结果加入共用正文，区分请求版本和删除标记版本。
void RGWDeleteMultiObj_ObjStore_S3::send_partial_response(const rgw_obj_key& key,
							  bool delete_marker,
							  const string& marker_version_id,
                                                          int ret)
{
  // 空键不产生单项结果。
  if (!key.empty()) {
    delete_multi_obj_entry ops_log_entry;
    ops_log_entry.key = key.name;
    ops_log_entry.version_id = key.instance;
    if (ret == 0) {
      ops_log_entry.error = false;
      ops_log_entry.http_status = 200;
      ops_log_entry.delete_marker = delete_marker;
      if (delete_marker) {
        ops_log_entry.marker_version_id = marker_version_id;
      }
      // 静默模式仅省略成功条目，失败仍会返回。
      if (!quiet) {
        s->formatter->open_object_section("Deleted");
        s->formatter->dump_string("Key", key.name);
        if (!key.instance.empty()) {
            s->formatter->dump_string("VersionId", key.instance);
        }
        // 删除标记的版本可能与请求指定的对象版本不同。
        if (delete_marker) {
            s->formatter->dump_bool("DeleteMarker", true);
            s->formatter->dump_string("DeleteMarkerVersionId", marker_version_id);
        }
        s->formatter->close_section();
      }
    } else if (ret < 0) {
      // 单项失败写入正文，已经发出的整批状态保持不变。
      struct rgw_http_error r;
      int err_no;

      s->formatter->open_object_section("Error");

      // 将负返回值转为正的错误表键，取得协议错误名。
      err_no = -ret;
      rgw_get_errno_s3(&r, err_no);

      ops_log_entry.error = true;
      ops_log_entry.http_status = r.http_ret;
      ops_log_entry.error_message = r.s3_code;

      s->formatter->dump_string("Key", key.name);
      s->formatter->dump_string("VersionId", key.instance);
      // 单项错误码和消息都使用映射得到的协议名称。
      s->formatter->dump_string("Code", r.s3_code);
      s->formatter->dump_string("Message", r.s3_code);
      s->formatter->close_section();
    }

    ops_log_entries.push_back(std::move(ops_log_entry));
  }
}

// 整批对象处理结束后刷新剩余结果并重置格式化器。
void RGWDeleteMultiObj_ObjStore_S3::end_response()
{
  rgw_flush_formatter_and_reset(s, s->formatter);
}

void RGWGetObjLayout_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this, "application/json");

  JSONFormatter f;

  if (op_ret < 0) {
    return;
  }

  f.open_object_section("result");
  s->object->dump_obj_layout(this, s->yield, &f);
  f.close_section();
  rgw_flush_formatter(s, &f);
}

// 将元数据检索头解析为字段名到索引类型的映射。
int RGWConfigBucketMetaSearch_ObjStore_S3::get_params(optional_yield y)
{
  auto iter = s->info.x_meta_map.find("x-amz-meta-search");
  // 缺少配置头时不能把请求解释成清空配置。
  if (iter == s->info.x_meta_map.end()) {
    s->err.message = "X-Rgw-Meta-Search header not provided";
    ldpp_dout(this, 5) << s->err.message << dendl;
    return -EINVAL;
  }

  list<string> expressions;
  // 先按逗号拆分字段，再按分号分离可选类型。
  get_str_list(iter->second, ",", expressions);

  for (auto& expression : expressions) {
    vector<string> args;
    get_str_vec(expression, ";", args);

    // 每项至少有键，最多再附带一个类型。
    if (args.empty()) {
      s->err.message = "invalid empty expression";
      ldpp_dout(this, 5) << s->err.message << dendl;
      return -EINVAL;
    }
    if (args.size() > 2) {
      s->err.message = string("invalid expression: ") + expression;
      ldpp_dout(this, 5) << s->err.message << dendl;
      return -EINVAL;
    }

    // 键和类型都去掉外围空白并统一成小写。
    string key = boost::algorithm::to_lower_copy(rgw_trim_whitespace(args[0]));
    string val;
    if (args.size() > 1) {
      val = boost::algorithm::to_lower_copy(rgw_trim_whitespace(args[1]));
    }

    // 只允许索引带用户元数据前缀的字段。
    if (!boost::algorithm::starts_with(key, RGW_AMZ_META_PREFIX)) {
      s->err.message = string("invalid expression, key must start with '" RGW_AMZ_META_PREFIX "' : ") + expression;
      ldpp_dout(this, 5) << s->err.message << dendl;
      return -EINVAL;
    }

    // 配置表只保存去掉协议前缀的名称。
    key = key.substr(sizeof(RGW_AMZ_META_PREFIX) - 1);

    ESEntityTypeMap::EntityType entity_type;

    // 无类型默认按字符串索引，整数和日期各接受两种名称。
    if (val.empty() || val == "str" || val == "string") {
      entity_type = ESEntityTypeMap::ES_ENTITY_STR;
    } else if (val == "int" || val == "integer") {
      entity_type = ESEntityTypeMap::ES_ENTITY_INT;
    } else if (val == "date" || val == "datetime") {
      entity_type = ESEntityTypeMap::ES_ENTITY_DATE;
    } else {
      s->err.message = string("invalid entity type: ") + val;
      ldpp_dout(this, 5) << s->err.message << dendl;
      return -EINVAL;
    }

    // 同名字段再次出现时由后一个类型覆盖。
    mdsearch_config[key] = entity_type;
  }

  return 0;
}

// 写入元数据检索配置后只回报状态。
void RGWConfigBucketMetaSearch_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// 把桶内保存的索引类型转换回客户端可用的字段描述。
void RGWGetBucketMetaSearch_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, NULL, to_mime_type(s->format));

  Formatter *f = s->formatter;
  f->open_array_section("GetBucketMetaSearchResult");
  // 遍历每个配置项，恢复用户元数据前缀。
  for (auto& e : s->bucket->get_info().mdsearch_config) {
    f->open_object_section("Entry");
    string k = string("x-amz-meta-") + e.first;
    f->dump_string("Key", k.c_str());
    const char *type;
    // 整数和日期使用短名，其他类型回退为字符串。
    switch (e.second) {
      case ESEntityTypeMap::ES_ENTITY_INT:
        type = "int";
        break;
      case ESEntityTypeMap::ES_ENTITY_DATE:
        type = "date";
        break;
      default:
        type = "str";
    }
    f->dump_string("Type", type);
    f->close_section();
  }
  f->close_section();
  rgw_flush_formatter(s, f);
}

// 清除检索配置后直接结束响应头。
void RGWDelBucketMetaSearch_ObjStore_S3::send_response()
{
  if (op_ret)
    set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// 桶级对象锁更新只报告执行结果。
void RGWPutBucketObjectLock_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

// 读取桶级对象锁成功后返回锁配置文档。
void RGWGetBucketObjectLock_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  // 失败时不再从桶信息中提取对象锁规则。
  if (op_ret) {
    return;
  }
  encode_xml("ObjectLockConfiguration", s->bucket->get_info().obj_lock, s->formatter);
  rgw_flush_formatter_and_reset(s, s->formatter);
}


// 收集治理绕过请求及对象保留期限文档。
int RGWPutObjRetention_ObjStore_S3::get_params(optional_yield y)
{
  const char *bypass_gov_header = s->info.env->get("HTTP_X_AMZ_BYPASS_GOVERNANCE_RETENTION");
  if (bypass_gov_header) {
    std::string bypass_gov_decoded = url_decode(bypass_gov_header);
    // 仅解码后等于真的值才设置绕过请求标志。
    bypass_governance_mode = boost::algorithm::iequals(bypass_gov_decoded, "true");
  }

  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // 限长读取原始保留文档，读取错误直接交给上层。
  std::tie(op_ret, data) = read_all_input(s, max_size, false);
  return op_ret;
}

// 更新对象保留期限后只返回状态。
void RGWPutObjRetention_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

// 成功时输出指定对象的保留模式和截止时间。
void RGWGetObjRetention_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  // 出错时不序列化尚未取得的保留信息。
  if (op_ret) {
    return;
  }
  encode_xml("Retention", obj_retention, s->formatter);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 法律保留开关写入后没有成功正文。
void RGWPutObjLegalHold_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

// 查询成功时将对象的法律保留状态编码为独立文档。
void RGWGetObjLegalHold_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  // 失败后跳过法律保留节点的生成。
  if (op_ret) {
    return;
  }
  encode_xml("LegalHold", obj_legal_hold, s->formatter);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 桶策略状态接口返回公开性判断，不返回策略原文。
void RGWGetBucketPolicyStatus_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  s->formatter->open_object_section_in_ns("PolicyStatus", XMLNS_AWS_S3);
  // https://docs.aws.amazon.com/AmazonS3/latest/API/RESTBucketGETPolicyStatus.html
  // mentions TRUE and FALSE, but boto/aws official clients seem to want lower
  // case which is returned by AWS as well; so let's be bug to bug compatible
  // with the API
  // 使用布尔值输出已计算的公开状态。
  s->formatter->dump_bool("IsPublic", isPublic);
  s->formatter->close_section();
  rgw_flush_formatter_and_reset(s, s->formatter);

}

// 保存阻止公共访问设置后结束响应头。
void RGWPutBucketPublicAccessBlock_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

// 将已读取的公共访问限制配置写入响应。
void RGWGetBucketPublicAccessBlock_ObjStore_S3::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, to_mime_type(s->format));
  dump_start(s);

  access_conf.dump_xml(s->formatter);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 服务根路径的普通读取列出当前身份可见的桶。
RGWOp *RGWHandler_REST_Service_S3::op_get()
{
  if (is_usage_op()) {
    return new RGWGetUsage_ObjStore_S3;
  } else {
    return new RGWListBuckets_ObjStore_S3;
  }
}

// 服务级预检交给跨域操作检查来源和请求方法。
RGWOp *RGWHandler_REST_Service_S3::op_options()
{
  return new RGWOptionsCORS_ObjStore_S3;
}

// 服务级头请求复用列桶操作。
RGWOp *RGWHandler_REST_Service_S3::op_head()
{
  return new RGWListBuckets_ObjStore_S3;
}

// 桶级读取按是否需要数据区分列对象与查询桶状态。
RGWOp *RGWHandler_REST_Bucket_S3::get_obj_op(bool get_data) const
{
  // Non-website mode
  // 只有列对象才解析列表协议版本。
  if (get_data) {
    int list_type = 1;
    s->info.args.get_int("list-type", &list_type, 1);
    switch (list_type) {
      case 1:
        return new RGWListBucket_ObjStore_S3;
      case 2:
        // 第二版使用续传令牌，并允许按需返回所有者。
        return new RGWListBucket_ObjStore_S3v2;
      default:
        ldpp_dout(s, 5) << __func__ << ": unsupported list-type " << list_type << dendl;
        // 未识别的列表版本沿用第一版处理。
        return new RGWListBucket_ObjStore_S3;
    }
  } else {
    // 不需要正文时只创建桶状态操作。
    return new RGWStatBucket_ObjStore_S3;
  }
}

// 按首次命中的桶子资源选择操作，未命中才列对象。
RGWOp *RGWHandler_REST_Bucket_S3::op_get()
{
  /* XXX maybe we could replace this with an indexing operation */
  // 这里查子资源表，常规解析把加密参数留在普通参数表中。
  if (s->info.args.sub_resource_exists("encryption"))
    return nullptr;

  // 日志配置由专用处理器创建读取操作。
  if (s->info.args.sub_resource_exists("logging"))
    return RGWHandler_REST_BucketLogging_S3::create_get_op();

  // 位置与版本配置分别读取桶的放置和版本状态。
  if (s->info.args.sub_resource_exists("location"))
    return new RGWGetBucketLocation_ObjStore_S3;

  if (s->info.args.sub_resource_exists("versioning"))
    return new RGWGetBucketVersioning_ObjStore_S3;

  // 网站功能关闭时返回空操作，不能退化成对象列表。
  if (s->info.args.sub_resource_exists("website")) {
    if (!s->cct->_conf->rgw_enable_static_website) {
      return NULL;
    }
    return new RGWGetBucketWebsite_ObjStore_S3;
  }

  // 元数据检索也要先检查功能开关。
  if (s->info.args.exists("mdsearch")) {
    if (!s->cct->_conf->rgw_enable_mdsearch) {
      return NULL;
    }
    return new RGWGetBucketMetaSearch_ObjStore_S3;
  }

  // 访问控制、跨域和付款设置按此顺序优先于上传列表。
  if (is_acl_op()) {
    return new RGWGetACLs_ObjStore_S3;
  } else if (is_cors_op()) {
    return new RGWGetCORS_ObjStore_S3;
  } else if (is_request_payment_op()) {
    return new RGWGetRequestPayment_ObjStore_S3;
  } else if (s->info.args.exists("uploads")) {
    // 桶上的复数上传参数列举会话，单次会话列段需要对象路径。
    return new RGWListBucketMultiparts_ObjStore_S3;
  } else if(is_lc_op()) {
    // 生命周期与桶策略各自读取不同的配置。
    return new RGWGetLC_ObjStore_S3;
  } else if(is_policy_op()) {
    return new RGWGetBucketPolicy;
  } else if (is_tagging_op()) {
    // 桶路径的标签和对象锁请求针对桶级配置。
    return new RGWGetBucketTags_ObjStore_S3;
  } else if (is_object_lock_op()) {
    return new RGWGetBucketObjectLock_ObjStore_S3;
  } else if (is_notification_op()) {
    // 通知操作由启用发布订阅的处理器工厂提供。
    return RGWHandler_REST_PSNotifs_S3::create_get_op();
  } else if (is_replication_op()) {
    // 复制配置需要将内部同步组转换为协议规则。
    return new RGWGetBucketReplication_ObjStore_S3;
  } else if (is_policy_status_op()) {
    // 策略公开性判断和阻止公共访问配置是不同资源。
    return new RGWGetBucketPolicyStatus_ObjStore_S3;
  } else if (is_block_public_access_op()) {
    return new RGWGetBucketPublicAccessBlock_ObjStore_S3;
  } else if (is_bucket_encryption_op()) {
    // 这里按普通参数表识别默认加密配置。
    return new RGWGetBucketEncryption_ObjStore_S3;
  } else if (is_bucket_ownership_op()) {
    // 所有权控制独立于访问控制列表。
    return new RGWGetBucketOwnershipControls_ObjStore_S3;
  }
  // 普通桶读取根据列表版本选择列举操作。
  return get_obj_op(true);
}

// 桶头请求先识别访问控制与上传列表，其余查询桶状态。
RGWOp *RGWHandler_REST_Bucket_S3::op_head()
{
  if (is_acl_op()) {
    return new RGWGetACLs_ObjStore_S3;
  } else if (s->info.args.exists("uploads")) {
    return new RGWListBucketMultiparts_ObjStore_S3;
  }
  return get_obj_op(false);
}

// 桶写请求先尝试更新指定配置，最后才解释为创建桶。
RGWOp *RGWHandler_REST_Bucket_S3::op_put()
{
  // 与下面的普通加密参数判断使用不同的参数表。
  if (s->info.args.sub_resource_exists("encryption"))
    return nullptr;
  if (s->info.args.sub_resource_exists("logging"))
    // 日志写入由桶日志模块提供具体操作。
    return RGWHandler_REST_BucketLogging_S3::create_put_op();
  if (s->info.args.sub_resource_exists("versioning"))
    // 版本变更独立于网站等可选配置。
    return new RGWSetBucketVersioning_ObjStore_S3;
  if (s->info.args.sub_resource_exists("website")) {
    // 未开启网站服务时拒绝对应配置写入。
    if (!s->cct->_conf->rgw_enable_static_website) {
      return NULL;
    }
    return new RGWSetBucketWebsite_ObjStore_S3;
  }
  // 标签、授权和跨域各有独立的输入文档及校验流程。
  if (is_tagging_op()) {
    return new RGWPutBucketTags_ObjStore_S3;
  } else if (is_acl_op()) {
    return new RGWPutACLs_ObjStore_S3;
  } else if (is_cors_op()) {
    return new RGWPutCORS_ObjStore_S3;
  } else if (is_request_payment_op()) {
    // 付款变更只影响承担请求费用的主体。
    return new RGWSetRequestPayment_ObjStore_S3;
  } else if(is_lc_op()) {
    // 生命周期规则与桶策略分别交给对应操作解析。
    return new RGWPutLC_ObjStore_S3;
  } else if(is_policy_op()) {
    return new RGWPutBucketPolicy;
  } else if (is_object_lock_op()) {
    // 桶级对象锁设置不会走对象保留期限写入路径。
    return new RGWPutBucketObjectLock_ObjStore_S3;
  } else if (is_notification_op()) {
    // 通知配置写入转交发布订阅模块。
    return RGWHandler_REST_PSNotifs_S3::create_put_op();
  } else if (is_replication_op()) {
    RGWBucketSyncPolicyHandlerRef sync_policy_handler;
    // 选取复制写操作之前先确认当前区域支持同步策略。
    int ret = driver->get_sync_policy_handler(s, nullopt, nullopt,
					     &sync_policy_handler, null_yield);
    // 查询失败、没有处理器或使用旧配置时都不创建复制操作。
    if (ret < 0 || !sync_policy_handler ||
        sync_policy_handler->is_legacy_config()) {
      return nullptr;
    }

    return new RGWPutBucketReplication_ObjStore_S3;
  } else if (is_block_public_access_op()) {
    // 公共访问限制与默认加密设置由各自的配置操作保存。
    return new RGWPutBucketPublicAccessBlock_ObjStore_S3;
  } else if (is_bucket_encryption_op()) {
    return new RGWPutBucketEncryption_ObjStore_S3;
  } else if (is_bucket_ownership_op()) {
    // 所有权变更不经过建桶参数解析。
    return new RGWPutBucketOwnershipControls_ObjStore_S3;
  }
  // 没有匹配的配置子资源时才创建桶。
  return new RGWCreateBucket_ObjStore_S3;
}

// 区分删除桶配置与删除整个桶，匹配顺序影响最终目标。
RGWOp *RGWHandler_REST_Bucket_S3::op_delete()
{
  // 先检查子资源表，后面的加密判断才检查普通参数表。
  if (s->info.args.sub_resource_exists("encryption"))
    return nullptr;

  // 标签、跨域、生命周期和策略命中后都只删除对应设置。
  if (is_tagging_op()) {
    return new RGWDeleteBucketTags_ObjStore_S3;
  } else if (is_cors_op()) {
    return new RGWDeleteCORS_ObjStore_S3;
  } else if(is_lc_op()) {
    return new RGWDeleteLC_ObjStore_S3;
  } else if(is_policy_op()) {
    return new RGWDeleteBucketPolicy;
  } else if (is_notification_op()) {
    // 通知删除使用专用工厂，复制删除只移除对应同步组。
    return RGWHandler_REST_PSNotifs_S3::create_delete_op();
  } else if (is_replication_op()) {
    return new RGWDeleteBucketReplication_ObjStore_S3;
  } else if (is_block_public_access_op()) {
    // 公共访问限制、加密和所有权各有独立的删除操作。
    return new RGWDeleteBucketPublicAccessBlock;
  } else if (is_bucket_encryption_op()) {
    return new RGWDeleteBucketEncryption_ObjStore_S3;
  } else if (is_bucket_ownership_op()) {
    return new RGWDeleteBucketOwnershipControls_ObjStore_S3;
  }

  // 网站开关关闭时也不能将删除网站配置误作删桶。
  if (s->info.args.sub_resource_exists("website")) {
    if (!s->cct->_conf->rgw_enable_static_website) {
      return NULL;
    }
    return new RGWDeleteBucketWebsite_ObjStore_S3;
  }

  // 检索功能不可用时保留空操作结果。
  if (s->info.args.exists("mdsearch")) {
    if (!s->cct->_conf->rgw_enable_mdsearch) {
      return NULL;
    }
    return new RGWDelBucketMetaSearch_ObjStore_S3;
  }

  // 未匹配任何上述子资源才走整桶删除。
  return new RGWDeleteBucket_ObjStore_S3;
}

// 桶级提交先识别批量删除和配置操作，再尝试表单上传。
RGWOp *RGWHandler_REST_Bucket_S3::op_post()
{
  // 批量删除的对象清单在正文中，路径只需给出桶。
  if (s->info.args.exists("delete")) {
    return new RGWDeleteMultiObj_ObjStore_S3;
  }

  // 日志提交转交专用处理器。
  if (s->info.args.exists("logging")) {
    return RGWHandler_REST_BucketLogging_S3::create_post_op();
  }

  // 配置检索索引前必须开启元数据检索。
  if (s->info.args.exists("mdsearch")) {
    if (!s->cct->_conf->rgw_enable_mdsearch) {
      return NULL;
    }
    return new RGWConfigBucketMetaSearch_ObjStore_S3;
  }

  // 表单上传在读取表单后才能确定对象键。
  return new RGWPostObj_ObjStore_S3;
}

// 桶级预检复用跨域规则检查。
RGWOp *RGWHandler_REST_Bucket_S3::op_options()
{
  return new RGWOptionsCORS_ObjStore_S3;
}

// 普通对象读取与头请求共用操作类，通过标志控制正文。
RGWOp *RGWHandler_REST_Obj_S3::get_obj_op(bool get_data)
{
  // 新建的操作由公共分派层初始化，请求结束时由处理器释放。
  RGWGetObj_ObjStore_S3 *get_obj_op = new RGWGetObj_ObjStore_S3;
  // 标志会在数据回调中决定是否实际输出对象字节。
  get_obj_op->set_get_data(get_data);
  return get_obj_op;
}

// 对象读取先分派专用子资源，最后才返回对象内容。
RGWOp *RGWHandler_REST_Obj_S3::op_get()
{
  if (is_acl_op()) {
    return new RGWGetACLs_ObjStore_S3;
  } else if (s->info.args.exists("uploadId")) {
    // 对象加上传标识表示列举该会话已上传的分段。
    return new RGWListMultipart_ObjStore_S3;
  } else if (s->info.args.exists("layout")) {
    return new RGWGetObjLayout_ObjStore_S3;
  } else if (is_tagging_op()) {
    // 标签集和对象属性分别有独立的返回文档。
    return new RGWGetObjTags_ObjStore_S3;
  } else if (is_attributes_op()) {
    return new RGWGetObjAttrs_ObjStore_S3;
  } else if (is_obj_retention_op()) {
    // 保留期限与法律保留状态分别读取。
    return new RGWGetObjRetention_ObjStore_S3;
  } else if (is_obj_legal_hold_op()) {
    return new RGWGetObjLegalHold_ObjStore_S3;
  }
  // 普通对象读取允许数据回调发送正文。
  return get_obj_op(true);
}

// 对象头请求沿用授权和列段特例，其余只取对象头。
RGWOp *RGWHandler_REST_Obj_S3::op_head()
{
  if (is_acl_op()) {
    return new RGWGetACLs_ObjStore_S3;
  } else if (s->info.args.exists("uploadId")) {
    return new RGWListMultipart_ObjStore_S3;
  }
  // 关闭正文输出，仍使用普通对象读取操作。
  return get_obj_op(false);
}

// 先匹配对象属性变更，再根据初始化阶段的复制源选择写入方式。
RGWOp *RGWHandler_REST_Obj_S3::op_put()
{
  // 这些子资源只修改访问控制、标签或锁定状态。
  if (is_acl_op()) {
    return new RGWPutACLs_ObjStore_S3;
  } else if (is_tagging_op()) {
    return new RGWPutObjTags_ObjStore_S3;
  } else if (is_obj_retention_op()) {
    return new RGWPutObjRetention_ObjStore_S3;
  } else if (is_obj_legal_hold_op()) {
    return new RGWPutObjLegalHold_ObjStore_S3;
  }

  // 分段复制未在初始化时设置整对象复制源，仍由上传操作处理。
  if (s->init_state.src_bucket.empty())
    // 普通写入和分段上传都在上传操作内进一步解析参数。
    return new RGWPutObj_ObjStore_S3;
  else
    // 已解析出完整源桶的请求进入整对象复制流程。
    return new RGWCopyObj_ObjStore_S3;
}

// 优先删除标签，否则按上传标识是否为空决定删除目标。
RGWOp *RGWHandler_REST_Obj_S3::op_delete()
{
  if (is_tagging_op()) {
    return new RGWDeleteObjTags_ObjStore_S3;
  }
  string upload_id = s->info.args.get("uploadId");

  // 空上传标识走对象删除，非空标识只中止对应会话。
  if (upload_id.empty())
    return new RGWDeleteObj_ObjStore_S3;
  else
    return new RGWAbortMultipart_ObjStore_S3;
}

// 对象提交按完成上传、发起上传、恢复和查询的顺序匹配。
RGWOp *RGWHandler_REST_Obj_S3::op_post()
{
  // 此处判断参数是否出现，优先级高于发起上传的复数参数。
  if (s->info.args.exists("uploadId"))
    return new RGWCompleteMultipart_ObjStore_S3;

  // 不带会话标识的上传初始化将分配新的上传标识。
  if (s->info.args.exists("uploads"))
    return new RGWInitMultipart_ObjStore_S3;
  
  // 恢复请求的受理状态与副本可用状态分开处理。
  if (s->info.args.exists("restore"))
    return new RGWRestoreObj_ObjStore_S3;
  
  // 对象内容查询由专用操作工厂创建。
  if (is_select_op())
    return rgw::s3select::create_s3select_op();

  // 其余提交按浏览器表单上传解释。
  return new RGWPostObj_ObjStore_S3;
}

// 对象级预检也由跨域操作计算允许的请求头。
RGWOp *RGWHandler_REST_Obj_S3::op_options()
{
  return new RGWOptionsCORS_ObjStore_S3;
}

// 认证前从相对路径建立路由所需的桶名、对象键和查询参数。
int RGWHandler_REST_S3::init_from_header(rgw::sal::Driver* driver,
					 req_state* s,
					 RGWFormat default_formatter,
					 bool configurable_format)
{
  string req;
  string first;

  const char *req_name = s->relative_uri.c_str();
  const char *p;

  // 相对地址直接以问号开头时从此处取查询，否则使用预处理结果。
  if (*req_name == '?') {
    p = req_name;
  } else {
    p = s->info.request_params.c_str();
  }

  // 参数解析同时建立普通参数和子资源索引，供后续分派使用。
  s->info.args.set(p);
  // 后面的操作选择依赖这次解析，认证也会复用同一份参数。
  s->info.args.parse(s);

  /* must be called after the args parsing */
  // 在路径判断前分配格式化器，后续错误也需要按协议回包。
  int ret = allocate_formatter(s, default_formatter, configurable_format);
  if (ret < 0)
    return ret;

  // 没有路径分隔符或仅有根路径时不提取新的桶和键。
  if (*req_name != '/')
    return 0;

  req_name++;

  if (!*req_name)
    return 0;

  req = req_name;
  // 只在第一个斜杠处分段，键内部的斜杠必须保留。
  int pos = req.find('/');
  if (pos >= 0) {
    first = req.substr(0, pos);
  } else {
    first = req;
  }

  /*
   * XXX The intent of the check for empty is apparently to let the bucket
   * name from DNS to be set ahead. However, we currently take the DNS
   * bucket and re-insert it into URL in rgw_rest.cc:RGWREST::preprocess().
   * So, this check is meaningless.
   *
   * Rather than dropping this, the code needs to be changed into putting
   * the bucket (and its tenant) from DNS and Host: header (HTTP_HOST)
   * into req_status.bucket_name directly.
   */
  // 未预置桶名时把首段暂存到初始化状态，租户解析要等认证完成。
  if (s->init_state.url_bucket.empty()) {
    // Save bucket to tide us over until token is parsed.
    s->init_state.url_bucket = first;
    string encoded_obj_str;
    // 剩余路径整体作为对象名，只有桶时保留空键。
    if (pos >= 0) {
      encoded_obj_str = req.substr(pos+1);
    }

    // 键名来自相对路径，不在这里再次执行地址解码。
    s->object_key.name = encoded_obj_str;
    // 版本参数随对象名一起定位具体实例。
    s->object_key.instance = s->info.args.get("versionId");

    /* dang: s->bucket is never set here, since it's created with permissions.
     * These calls will always create an object with no bucket. */
    // 非空键才创建对象句柄，此时可能还没有绑定桶。
    if (!encoded_obj_str.empty()) {
      if (s->bucket) {
	s->object = s->bucket->get_object(s->object_key);
      } else {
	// 先由驱动按键创建句柄，不能据此认定对象存在。
	s->object = driver->get_object(s->object_key);
      }
    }
  } else {
    // 已有桶名时剩余整段路径都属于对象键。
    s->object_key.name = req_name;
    s->object_key.instance = s->info.args.get("versionId");

    // 优先通过已有桶获取对象，否则交给驱动创建。
    if (s->bucket) {
      s->object = s->bucket->get_object(s->object_key);
    } else {
      s->object = driver->get_object(s->object_key);
    }
  }
  return 0;
}

// 身份确定后解析租户限定的桶名并记录多因素验证结果。
int RGWHandler_REST_S3::postauth_init(optional_yield y)
{
  // 初始化状态保存认证前尚未拆出租户的目标桶和来源桶。
  struct req_init_state *t = &s->init_state;

  // 认证身份提供未显式指定租户时使用的默认租户。
  const std::string& auth_tenant = s->auth.identity->get_tenant();

  // 将路由阶段保存的桶字符串拆到请求的租户和桶名字段。
  int ret = rgw_parse_url_bucket(t->url_bucket, auth_tenant,
                                 s->bucket_tenant, s->bucket_name);
  if (ret) {
    return ret;
  }

  ldpp_dout(s, 10) << "s->object=" << s->object
           << " s->bucket=" << rgw_make_bucket_entry_name(s->bucket_tenant, s->bucket_name) << dendl;

  // 校验拆出的租户，失败时不进入桶权限初始化。
  ret = rgw_validate_tenant_name(s->bucket_tenant);
  if (ret)
    return ret;
  // 桶名和对象句柄非空时校验键名，此时尚未查证目标是否存在。
  if (!s->bucket_name.empty() && !rgw::sal::Object::empty(s->object.get())) {
    ret = validate_object_name(s->object->get_name());
    if (ret)
      return ret;
  }

  // 整对象复制还要独立解析来源桶，不能沿用目标租户结果。
  if (!t->src_bucket.empty()) {
    ret = rgw_parse_url_bucket(t->src_bucket, auth_tenant,
                               s->src_tenant_name, s->src_bucket_name);
    if (ret) {
      return ret;
    }
    // 来源租户也必须通过名称检查。
    ret = rgw_validate_tenant_name(s->src_tenant_name);
    if (ret)
      return ret;
  }

  // 只有带多因素验证头时才调用用户验证接口。
  const char *mfa = s->info.env->get("HTTP_X_AMZ_MFA");
  if (mfa) {
    // 验证结果写入请求标志，本函数末尾没有直接返回此次调用的错误码。
    ret = s->user->verify_mfa(string(mfa), &s->mfa_verified, s, y);
  }

  return 0;
}

// 在选择具体操作前收集授权、复制源和存储类别请求头。
int RGWHandler_REST_S3::init(rgw::sal::Driver* driver, req_state *s,
                             rgw::io::BasicClient *cio)
{
  int ret;

  // 标记请求使用的协议，随后检查已有的租户及对象字段。
  s->dialect = "s3";

  ret = rgw_validate_tenant_name(s->bucket_tenant);
  if (ret)
    return ret;
  if (!s->bucket_name.empty()) {
    ret = validate_object_name(s->object->get_name());
    if (ret)
      return ret;
  }

  // 预定义授权保留原值，显式授权头另记存在标志。
  const char *cacl = s->info.env->get("HTTP_X_AMZ_ACL");
  if (cacl)
    s->canned_acl = cacl;

  s->has_acl_header = s->info.env->exists_prefix("HTTP_X_AMZ_GRANT");

  const char *copy_source = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE");
  // 排除带复制范围或上传标识的分段路径，只预解析整对象复制源。
  if (copy_source &&
      (! s->info.env->get("HTTP_X_AMZ_COPY_SOURCE_RANGE")) &&
      (! s->info.args.exists("uploadId"))) {
    rgw_obj_key key;

    // 把来源桶暂存到初始化状态，来源键单独保存版本信息。
    ret = RGWCopyObj::parse_copy_location(copy_source,
                                          s->init_state.src_bucket,
                                          key,
                                          s);
    // 此解析器返回真才表示成功，失败在这里转成参数错误。
    if (!ret) {
      ldpp_dout(s, 0) << "failed to parse copy location" << dendl;
      return -EINVAL; // XXX why not -ERR_INVALID_BUCKET_NAME or -ERR_BAD_URL?
    }
    // 保留源键与独立句柄，供后续源端权限和读取流程使用。
    s->src_object_key = key;
    s->src_object = driver->get_object(key);
  }

  // 请求指定的存储类别供后续选择目标放置规则。
  const char *sc = s->info.env->get("HTTP_X_AMZ_STORAGE_CLASS");
  if (sc) {
    s->info.storage_class = sc;
  }

  // 将驱动、请求状态和客户端输入输出绑定到公共处理器。
  return RGWHandler_REST::init(driver, s, cio);
}

// 由操作的请求者验证入口调用，按动作选择认证策略。
int RGWHandler_REST_S3::authorize(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 使用网页身份换取角色凭据的动作交给临时令牌服务认证。
  if (s->info.args.exists("Action") && s->info.args.get("Action") == "AssumeRoleWithWebIdentity") {
    return RGW_Auth_STS::authorize(dpp, driver, auth_registry, s, y);
  }
  // 主策略先确定身份，资源授权仍由后续操作的权限检查决定。
  return RGW_Auth_S3::authorize(dpp, driver, auth_registry, s, y);
}

// 签名版本与凭据所在位置分别识别。
enum class AwsVersion {
  // 未匹配已知算法时保留未知版本。
  UNKNOWN,
  // 第二版按访问密钥标识和规范化资源认证。
  V2,
  // 第四版还需要凭据范围、签名头和载荷信息。
  V4
};

// 凭据来源决定后续各签名字段的读取方式。
enum class AwsRoute {
  // 尚未选择凭据来源时使用初始值。
  UNKNOWN,
  // 查询串路径也用于判断无签名请求是否可尝试匿名身份。
  QUERY_STRING,
  // 非空授权头优先于查询串。
  HEADERS
};

// 只识别签名格式和来源，这一步尚未验证签名。
static inline std::pair<AwsVersion, AwsRoute>
discover_aws_flavour(const req_info& info)
{
  using rgw::auth::s3::AWS4_HMAC_SHA256_STR;

  AwsVersion version = AwsVersion::UNKNOWN;
  AwsRoute route = AwsRoute::UNKNOWN;

  const char* http_auth = info.env->get("HTTP_AUTHORIZATION");
  // 非空但格式未知的授权头也不会回退到查询串。
  if (http_auth && http_auth[0]) {
    /* Authorization in Header */
    route = AwsRoute::HEADERS;

    // 先匹配第四版算法前缀，再识别第二版授权前缀。
    if (!strncmp(http_auth, AWS4_HMAC_SHA256_STR,
                 strlen(AWS4_HMAC_SHA256_STR))) {
      /* AWS v4 */
      version = AwsVersion::V4;
    } else if (!strncmp(http_auth, "AWS ", 4)) {
      /* AWS v2 */
      version = AwsVersion::V2;
    }
  } else {
    // 授权头为空或缺失时才从查询参数辨认签名。
    route = AwsRoute::QUERY_STRING;

    // 查询算法优先于第二版访问密钥参数。
    if (info.args.get("x-amz-algorithm") == AWS4_HMAC_SHA256_STR) {
      /* AWS v4 */
      version = AwsVersion::V4;
    } else if (!info.args.get("AWSAccessKeyId").empty()) {
      /* AWS v2 */
      version = AwsVersion::V2;
    }
  }

  return std::make_pair(version, route);
}

/*
 * verify that a signed request comes from the keyholder
 * by checking the signature against our locally-computed version
 *
 * it tries AWS v4 before AWS v2
 */
// 在认证后端配置允许时将主策略应用到本次请求。
int RGW_Auth_S3::authorize(const DoutPrefixProvider *dpp,
                           rgw::sal::Driver* const driver,
                           const rgw::auth::StrategyRegistry& auth_registry,
                           req_state* const s, optional_yield y)
{

  /* neither keystone and rados enabled; warn and exit! */
  // 三种认证来源均关闭时直接拒绝，不进入策略链。
  if (!driver->ctx()->_conf->rgw_s3_auth_use_rados &&
      !driver->ctx()->_conf->rgw_s3_auth_use_keystone &&
      !driver->ctx()->_conf->rgw_s3_auth_use_ldap) {
    ldpp_dout(dpp, 0) << "WARNING: no authorization backend enabled! Users will never authenticate." << dendl;
    return -EPERM;
  }

  // 策略将身份和可选校验器移入请求状态，认证通过时正文可能尚未读完。
  return rgw::auth::Strategy::apply(dpp, auth_registry.get_s3_main(), s, y);
}

// 认证处理器复用路径解析，但默认响应格式选择 JSON。
int RGWHandler_Auth_S3::init(rgw::sal::Driver* driver, req_state *state,
                             rgw::io::BasicClient *cio)
{
  // 此入口允许请求参数改变默认格式，解析失败不再绑定客户端。
  int ret = RGWHandler_REST_S3::init_from_header(driver, state, RGWFormat::JSON, true);
  if (ret < 0)
    return ret;

  // 公共初始化只在请求解析成功后执行。
  return RGWHandler_REST::init(driver, state, cio);
}

namespace {
// utility classes and functions for handling parameters with the following format:
// Attributes.entry.{N}.{key|value}={VALUE}
// N - any unsigned number
// VALUE - url encoded string

// and Attribute is holding key and value
// ctor and set are done according to the "type" argument
// if type is not "key" or "value" its a no-op
// 将表单中分开发送的属性名与值合并为一项。
class Attribute {
  // 保存后续追加到请求参数中的实际名称。
  std::string key;
  // 保存同一编号下解码后的属性值。
  std::string value;
public:
  // 首次遇到编号时键和值任一方都可以先到。
  Attribute(const std::string& type, const std::string& key_or_value) {
    set(type, key_or_value);
  }
  // 根据字段类型只更新对应一侧，保留已收到的另一侧。
  void set(const std::string& type, const std::string& key_or_value) {
    // 键和值按类型分别写入，其他类型不改变已保存内容。
    if (type == "key") {
      key = key_or_value;
    } else if (type == "value") {
      value = key_or_value;
    }
  }
  // 读取聚合后的参数名，引用依附于当前条目。
  const std::string& get_key() const { return key; }
  // 读取聚合后的参数值，供追加到请求使用。
  const std::string& get_value() const { return value; }
};

// 用无符号编号配对可能交错出现的键和值。
using AttributeMap = std::map<unsigned, Attribute>;

// aggregate the attributes into a map
// the key and value are associated by the index (N)
// no assumptions are made on the order in which these parameters are added
// 解析按点分段的属性条目并更新对应编号。
void update_attribute_map(const std::string& input, AttributeMap& map) {
  const boost::char_separator<char> sep(".");
  const boost::tokenizer tokens(input, sep);
  auto token = tokens.begin();
  // 前两段必须标识属性项，其他命名空间直接跳过。
  if (*token != "Attributes") {
      return;
  }
  ++token;

  if (*token != "entry") {
      return;
  }
  ++token;

  // 第三段必须能转换为无符号编号。
  const auto parsed = ceph::parse<unsigned>(*token);
  if (!parsed) {
    return;
  }
  const unsigned idx = *parsed;
  ++token;

  std::string key_or_value = "";
  // get the rest of the string regardless of dots
  // this is to allow dots in the value
  // 重新拼合剩余片段，保留属性内容中的点号。
  while (token != tokens.end()) {
    key_or_value.append(*token+".");
    ++token;
  }
  // remove last separator
  // 去掉拼接时额外加入的末尾分隔符。
  key_or_value.pop_back();

  // 第一个等号左侧决定更新键还是值。
  auto pos = key_or_value.find("=");
  if (pos != std::string::npos) {
    const auto key_or_value_lhs = key_or_value.substr(0, pos);
    constexpr bool in_query = true; // replace '+' with ' '
    // 按查询串规则解码右侧，加号在此表示空格。
    const auto key_or_value_rhs = url_decode(key_or_value.substr(pos + 1, key_or_value.size() - 1), in_query);
    const auto map_it = map.find(idx);
    // 新编号创建半条记录，已有编号则就地补齐或更新。
    if (map_it == map.end()) {
      // new entry
      map.emplace(std::make_pair(idx, Attribute(key_or_value_lhs, key_or_value_rhs)));
    } else {
      // existing entry
      map_it->second.set(key_or_value_lhs, key_or_value_rhs);
    }
  }
}
}

// 将服务根路径提交的动作字段并入请求，供服务选择和签名处理。
void parse_post_action(const std::string& post_body, req_state* s)
{
  if (post_body.size() > 0) {
    // 正文包含动作字样时才按表单参数拆分。
    if (post_body.find("Action") != string::npos) {
      const boost::char_separator<char> sep("&");
      const boost::tokenizer<boost::char_separator<char>> tokens(post_body, sep);
      AttributeMap map;
      // 每轮以第一个等号分隔名称和值，忽略没有等号的片段。
      for (const auto& t : tokens) {
        const auto pos = t.find("=");
        if (pos != string::npos) {
          const auto key = t.substr(0, pos);
          // 编号属性需要先配对，普通字段解码后直接加入请求。
          if (boost::starts_with(key, "Attributes.")) {
            update_attribute_map(t, map);
          } else {
            constexpr bool in_query = true; // replace '+' with ' '
            s->info.args.append(t.substr(0, pos),
                              url_decode(t.substr(pos+1, t.size() -1), in_query));
          }
        }
      }
      // update the regular args with the content of the attribute map
      // 遍历完所有字段后再按编号追加聚合出的参数。
      for (const auto& attr : map) {
          s->info.args.append(attr.second.get_key(), attr.second.get_value());
      }
    }
  }
  // PayloadHash is present if request is fwd from secondary site in multisite
  // environment, so then do not calculate and append.
  // 已携带载荷摘要时沿用原值，避免重算转发请求的摘要。
  if (!s->info.args.exists("PayloadHash")) {
    // 摘要取原始正文字节，不能用解码后的参数表替代。
    const auto payload_hash = rgw::auth::s3::calc_v4_payload_hash(post_body);
    s->info.args.append("PayloadHash", payload_hash);
  }
}

// 启用向量支持时，候选请求须为没有普通查询参数的 JSON 提交。
#ifdef WITH_RADOSGW_LANCEDB
// s3vector requests looks like bucket POST operations
// where the "bucket name" is the operation name.
// with JSON payload
// and no user provided params
// POST /<op name> HTTP/1.1
// Content-type: application/json
bool is_s3vector_op(const req_state* s) {
  const auto content_type = s->info.env->get_optional("CONTENT_TYPE");
  const auto& params = s->info.args.get_params();
  return std::string_view(s->info.method) == "POST" &&
    std::count_if(params.begin(), params.end(), [](const auto& p) {
        return !p.first.starts_with(RGW_SYS_PARAM_PREFIX);
    }) == 0 &&
    content_type &&
    *content_type == "application/json";
}
#endif // WITH_RADOSGW_LANCEDB

// 记录可用的服务开关，并按需持有控制和网站子管理器。
RGWRESTMgr_S3::RGWRESTMgr_S3(bool enable_s3control,
                             bool _enable_s3website,
                             bool _enable_sts,
                             bool _enable_iam,
                             bool _enable_pubsub,
                             bool _enable_s3vector)
  : enable_sts(_enable_sts),
    enable_iam(_enable_iam),
    enable_pubsub(_enable_pubsub)
#ifdef WITH_RADOSGW_LANCEDB
    , enable_s3vector(_enable_s3vector)
#endif
{
  // 控制接口关闭时不分配对应的子管理器。
  if (enable_s3control) {
    s3control = std::make_unique<RGWRESTMgr_S3Control>();
  }
  // 网站支持还需要后续请求命中网站域名。
  if (_enable_s3website) {
    s3website = std::make_unique<RGWRESTMgr_S3Website>();
  }
}
// 子管理器由成员智能指针随主管理器销毁。
RGWRESTMgr_S3::~RGWRESTMgr_S3() = default;

// 默认资源入口先识别账户控制路径，再转换虚拟主机风格的桶地址。
RGWRESTMgr* RGWRESTMgr_S3::get_resource_mgr_as_default(req_state* s,
                                                       const std::string& uri,
                                                       std::string* out_uri)
{
  // s3control apis all expect the request header x-amz-account-id,
  // and s3 apis don't. use that to disambiguate between s3control
  // and requests to s3 buckets named v20180820
  // 需要同时启用控制服务且携带账户标识才尝试控制路由。
  if (s3control && s->info.env->exists("HTTP_X_AMZ_ACCOUNT_ID")) {
    ldpp_dout(s, 20) << "checking for s3control path v20180820 in "
        "request_uri=" << uri << dendl;
    // route matching requests RGWRESTMgr_S3Control
    // 控制接口使用固定的版本化路径根。
    constexpr std::string_view s3control_root = "/v20180820";
    // 要求完整版本前缀后紧接路径边界，避免误匹配更长名称。
    if (auto i = std::ranges::mismatch(s3control_root, uri);
        i.in1 == s3control_root.end() && // matched full string
        (i.in2 == uri.end() || *i.in2 == '/')) { // end or /
      // 移除版本根路径后只把后缀交给控制管理器。
      const auto suffix = std::string{i.in2, uri.end()}; // trim prefix
      return s3control->get_resource_mgr(s, suffix, out_uri);
    }
  }

  // check the Host header for virtual-host style requests, and
  // rewrite the request_uri with the subdomain as the bucket name.
  // this applies to s3 and s3website requests, but not s3control
  // 先把主机名中的桶信息纳入请求路径，失败则不继续分派。
  int ret = rgw_rest_transform_s3_vhost_style(s);
  if (ret < 0) {
    return nullptr;
  }
  // use the updated decoded_uri for routing
  // 必须使用转换后的解码地址重新选择资源。
  const std::string& new_uri = s->decoded_uri;

  // route matching requests to RGWRESTMgr_S3Website
  const bool in_s3website_domain = (s->prot_flags & RGW_REST_WEBSITE);
  // 网站子管理器存在且请求带网站协议标志才切换到网站处理。
  if (s3website && in_s3website_domain) {
    return s3website->get_resource_mgr(s, new_uri, out_uri);
  }

  // 其余请求继续按普通资源树匹配。
  return RGWRESTMgr::get_resource_mgr(s, new_uri, out_uri);
}

// 首先选择资源层级的处理器，具体操作由后续方法分派决定。
RGWHandler_REST* RGWRESTMgr_S3::get_handler(rgw::sal::Driver* driver,
					    req_state* const s,
                                            const rgw::auth::StrategyRegistry& auth_registry,
                                            const std::string& frontend_prefix)
{
  // 解析相对路径和查询参数，普通 S3 请求默认使用 XML。
  int ret = RGWHandler_REST_S3::init_from_header(driver, s, RGWFormat::XML, true);
  if (ret < 0) {
    // 空处理器由公共入口转换为方法不允许错误。
    return nullptr;
  }

  // 没有桶名时进入服务级入口。
  if (s->init_state.url_bucket.empty()) {
    // no bucket
    // 根路径提交需要先读取正文才能识别目标服务。
    if (s->op == OP_POST) {
      // POST will be one of: IAM, STS or topic service
      const auto max_size = s->cct->_conf->rgw_max_put_param_size;
      int ret;
      bufferlist data;
      // 限制预读正文大小，读取失败以未选到处理器结束。
      std::tie(ret, data) = rgw_rest_read_all_input(s, max_size, false);
      if (ret < 0) {
        return nullptr;
      }
      // 将动作加入请求参数后依次检查临时令牌、身份管理和主题服务。
      parse_post_action(data.to_str(), s);
      // 服务既要启用，也要识别出此次请求的动作。
      if (enable_sts && RGWHandler_REST_STS::action_exists(s)) {
        return new RGWHandler_REST_STS(auth_registry);
      }
      // 身份管理处理器还需要接收已读出的请求体。
      if (enable_iam && RGWHandler_REST_IAM::action_exists(s)) {
        return new RGWHandler_REST_IAM(auth_registry, data);
      }
      if (enable_pubsub && RGWHandler_REST_PSTopic_AWS::action_exists(s)) {
        // 主题处理器接管正文，调用方不再使用该缓冲区。
        return new RGWHandler_REST_PSTopic_AWS(auth_registry, std::move(data));
      }
      // 根路径提交没有匹配的服务时不回退到普通列桶。
      return nullptr;
    }
    // non-POST S3 service without a bucket
    // 其他无桶请求使用服务级处理器。
    return new RGWHandler_REST_Service_S3(auth_registry);
  }
  // 已有非空对象键时优先选择对象处理器。
  if (!rgw::sal::Object::empty(s->object.get())) {
    // has object
    // 此时对象只用于区分路由层级，实际存在性和访问权仍待核验。
    return new RGWHandler_REST_Obj_S3(auth_registry);
  }
  // 只有桶名却携带对象专用子资源时拒绝继续分派。
  if (s->info.args.exist_obj_excl_sub_resource()) {
    return nullptr;
  }
  // has bucket
// 编译并开启向量支持时，匹配的桶级请求在普通桶处理器之前分流。
#ifdef WITH_RADOSGW_LANCEDB
  if (enable_s3vector && is_s3vector_op(s)) {
    ldpp_dout(s, 20) << "INFO: s3vector op: " << s->init_state.url_bucket << dendl;
    // the payload is read when the handler is initialized
    return new RGWHandler_REST_s3Vector(auth_registry);
  }
#endif // WITH_RADOSGW_LANCEDB
  // 桶级处理器还需要发布订阅开关来识别通知子资源。
  return new RGWHandler_REST_Bucket_S3(auth_registry, enable_pubsub);
}

// 网站入口默认生成网页格式，仍按服务、桶和对象区分处理器。
RGWHandler_REST* RGWRESTMgr_S3Website::get_handler(
    rgw::sal::Driver* driver,
    req_state* const s,
    const rgw::auth::StrategyRegistry& auth_registry,
    const std::string& frontend_prefix)
{
  int ret = RGWHandler_REST_S3::init_from_header(driver, s, RGWFormat::HTML, true);
  if (ret < 0) {
    return nullptr;
  }

  // 无桶请求先选服务处理器，后续网站重定向阶段还会检查桶。
  if (s->init_state.url_bucket.empty()) {
    return new RGWHandler_REST_Service_S3Website(auth_registry);
  }
  // 桶根路径可以在权限初始化后解析成首页对象。
  if (rgw::sal::Object::empty(s->object)) {
    return new RGWHandler_REST_Bucket_S3Website(auth_registry);
  }
  return new RGWHandler_REST_Obj_S3Website(auth_registry);
}

// 检查去掉末尾斜杠的名字是否对应实际对象，供首页选择使用。
bool RGWHandler_REST_S3Website::web_dir() const {
  std::string subdir_name;
  if (!rgw::sal::Object::empty(s->object.get())) {
    subdir_name = url_decode(s->object->get_name());
  }

  // 空键不做额外探测，单独一个斜杠也不会被截掉。
  if (subdir_name.empty()) {
    return false;
  } else if (subdir_name.back() == '/' && subdir_name.size() > 1) {
    subdir_name.pop_back();
  }

  // 另建探测句柄，避免替换请求当前的目标。
  std::unique_ptr<rgw::sal::Object> obj = s->bucket->get_object(rgw_obj_key(subdir_name));

  // 为探测句柄启用原子对象访问语义。
  obj->set_atomic(true);

  // 加载失败和对象不存在都向调用方返回假。
  if (obj->load_obj_state(s, s->yield) < 0) {
    return false;
  }
  // 只有状态加载成功且对象存在才将该路径视为文件。
  return obj->exists();
}

// 网站重定向前保留原始键，错误路由仍需按原路径匹配。
int RGWHandler_REST_S3Website::init(rgw::sal::Driver* driver, req_state *s,
                                    rgw::io::BasicClient* cio)
{
  // save the original object name before retarget() replaces it with the
  // result of get_effective_key(). the error_handler() needs the original
  // object name for redirect handling
  // 桶根路径没有对象时用空字符串代表原始请求。
  if (!rgw::sal::Object::empty(s->object.get())) {
    original_object_name = s->object->get_name();
  } else {
    original_object_name = "";
  }

  // 继续收集普通 S3 处理器需要的头和复制信息。
  return RGWHandler_REST_S3::init(driver, s, cio);
}

// 在桶权限初始化后、读取目标权限前按网站规则重选对象。
int RGWHandler_REST_S3Website::retarget(RGWOp* op, RGWOp** new_op, optional_yield y) {
  // 保留原操作实例，重定向目标通过请求状态传递。
  *new_op = op;
  ldpp_dout(s, 10) << __func__ << " Starting retarget" << dendl;

  // 非网站请求无需改写对象。
  if (!(s->prot_flags & RGW_REST_WEBSITE))
    return 0;

  // 区分找不到桶和已有桶但未配置网站两类失败。
  if (rgw::sal::Bucket::empty(s->bucket.get())) {
    // TODO-FUTURE: if the bucket does not exist, maybe expose it here?
    return -ERR_NO_SUCH_BUCKET;
  }

  // 桶存在但未启用网站时不能按普通对象路径继续。
  if (!s->bucket->get_info().has_website) {
    // TODO-FUTURE: if the bucket has no WebsiteConfig, expose it here
    return -ERR_NO_SUCH_WEBSITE_CONFIGURATION;
  }

  rgw_obj_key new_obj;
  string key_name;
  // 从原键或桶根路径开始计算有效对象名。
  if (!rgw::sal::Object::empty(s->object.get())) {
    key_name = s->object->get_name();
  }
  // 桶根和目录路径补上首页后缀，非斜杠结尾且探测到已有文件时沿用原键。
  bool get_res = s->bucket->get_info().website_conf.get_effective_key(key_name, &new_obj.name, web_dir());
  // 无法得到有效键时提供首页配置错误说明。
  if (!get_res) {
    s->err.message = "The IndexDocument Suffix is not configurated or not well formed!";
    ldpp_dout(s, 5) << s->err.message << dendl;
    return -EINVAL;
  }

  ldpp_dout(s, 10) << "retarget get_effective_key " << s->object << " -> "
		    << new_obj << dendl;

  RGWBWRoutingRule rrule;
  // 正常路由用有效键和零错误码检查是否命中跳转规则。
  bool should_redirect =
    s->bucket->get_info().website_conf.should_redirect(new_obj.name, 0, &rrule);

  if (should_redirect) {
    // 按当前主机及传输安全性推导默认协议和地址。
    const string& hostname = s->info.env->get("HTTP_HOST", "");
    const string& protocol =
      (rgw_transport_is_secure(s->cct, *s->info.env) ? "https" : "http");
    int redirect_code = 0;
    // 规则匹配用有效键，构造跳转地址时传入原请求键。
    rrule.apply_rule(protocol, hostname, key_name, &s->redirect,
		    &redirect_code);
    // APply a custom HTTP response code
    // 规则给出正状态码时保留它供错误回包阶段使用。
    if (redirect_code > 0)
      s->err.http_ret = redirect_code; // Apply a custom HTTP response code
    ldpp_dout(s, 10) << "retarget redirect code=" << redirect_code
		      << " proto+host:" << protocol << "://" << hostname
		      << " -> " << s->redirect << dendl;
    // 专用返回值使外层停止执行原对象读取并发送跳转。
    return -ERR_WEBSITE_REDIRECT;
  }

  /*
   * FIXME: if s->object != new_obj, drop op and create a new op to handle
   * operation. Or remove this comment if it's not applicable anymore
   * dang: This could be problematic, since we're not actually replacing op, but
   * we are replacing s->object.  Something might have a pointer to it.
   */
  // 同时更新请求键和桶绑定的句柄，后续权限检查面向新目标。
  s->object_key = new_obj;
  s->object = s->bucket->get_object(new_obj);

  return 0;
}

// 网站读取需要首页或目标对象的正文。
RGWOp* RGWHandler_REST_S3Website::op_get()
{
  return get_obj_op(true);
}

// 网站头请求也参与重定向，但不发送对象数据。
RGWOp* RGWHandler_REST_S3Website::op_head()
{
  return get_obj_op(false);
}

// 复用当前身份读取错误文档，同时保留原失败的 HTTP 状态。
int RGWHandler_REST_S3Website::serve_errordoc(const DoutPrefixProvider *dpp, int http_ret, const string& errordoc_key, optional_yield y) {
  int ret = 0;
  // 丢弃尚未发送的格式化内容，避免混入错误页。
  s->formatter->reset(); /* Try to throw it all away */

  // 新建局部持有的读取操作，构造失败用负一通知外层回退。
  std::shared_ptr<RGWGetObj_ObjStore_S3Website> getop( static_cast<RGWGetObj_ObjStore_S3Website*>(op_get()));
  if (getop.get() == NULL) {
    return -1; // Trigger double error handler
  }
  // 绑定同一请求上下文，清除新操作上的范围和条件读取字段。
  getop->init(driver, s, this);
  // 这里只清空新操作的条件字段，执行时 get_params 仍会从共享请求环境读取原始头。
  getop->range_str = NULL;
  getop->if_mod = NULL;
  getop->if_unmod = NULL;
  getop->if_match = NULL;
  getop->if_nomatch = NULL;
  /* This is okay.  It's an error, so nothing will run after this, and it can be
   * called by abort_early(), which can be called before s->object or s->bucket
   * are set up. Note, it won't have bucket. */
  // 错误文档是新的读取目标，原请求的对象权限不能直接沿用。
  s->object_key = errordoc_key;
  s->object = driver->get_object(errordoc_key);

  // 重新初始化桶权限，失败交回原错误路径。
  ret = init_permissions(getop.get(), y);
  if (ret < 0) {
    ldpp_dout(s, 20) << "serve_errordoc failed, init_permissions ret=" << ret << dendl;
    // 权限初始化失败时返回约定的回退值，不把二次错误替换成主错误。
    return -1; // Trigger double error handler
  }

  // 读取新目标的权限信息，供下方验证。
  ret = read_permissions(getop.get(), y);
  if (ret < 0) {
    ldpp_dout(s, 20) << "serve_errordoc failed, read_permissions ret=" << ret << dendl;
    return -1; // Trigger double error handler
  }

  // 读取错误页成功时仍应使用触发错误页的状态。
  if (http_ret) {
     getop->set_custom_http_response(http_ret);
  }

  // 在验证操作掩码前完成该读取的处理准备。
  ret = getop->init_processing(y);
  if (ret < 0) {
    ldpp_dout(s, 20) << "serve_errordoc failed, init_processing ret=" << ret << dendl;
    return -1; // Trigger double error handler
  }

  // 先检查身份允许的操作范围，再校验错误文档的访问权限。
  ret = getop->verify_op_mask();
  // 操作掩码失败时不进入错误页对象的权限判断。
  if (ret < 0) {
    ldpp_dout(s, 20) << "serve_errordoc failed, verify_op_mask ret=" << ret << dendl;
    return -1; // Trigger double error handler
  }

  // 无权读取错误页时回退，避免公开受限对象。
  ret = getop->verify_permission(y);
  if (ret < 0) {
    ldpp_dout(s, 20) << "serve_errordoc failed, verify_permission ret=" << ret << dendl;
    return -1; // Trigger double error handler
  }

  // 错误页请求参数也必须通过读取操作的校验。
  ret = getop->verify_params();
  if (ret < 0) {
    ldpp_dout(s, 20) << "serve_errordoc failed, verify_params ret=" << ret << dendl;
    return -1; // Trigger double error handler
  }

  // No going back now
  // 执行前准备完成后由新操作负责发送响应。
  getop->pre_exec();
  /*
   * FIXME Missing headers:
   * With a working errordoc, the s3 error fields are rendered as HTTP headers,
   *   x-amz-error-code: NoSuchKey
   *   x-amz-error-message: The specified key does not exist.
   *   x-amz-error-detail-Key: foo
   */
  // 调用执行和完成接口后直接返回零，此处未再检查操作内部结果。
  getop->execute(y);
  // 结束这一次嵌套读取，不再由外层操作重复完成错误页。
  getop->complete();
  return 0;
}

// 网站出错时优先尝试错误路由，其次才考虑自定义错误文档。
int RGWHandler_REST_S3Website::error_handler(int err_no,
					     string* error_content,
					     optional_yield y) {
  int new_err_no = -1;
  // 将正负两种内部错误统一为正键，未命中时保留负一。
  rgw_http_errors::const_iterator r = rgw_http_s3_errors.find(err_no > 0 ? err_no : -err_no);
  int http_error_code = -1;

  if (r != rgw_http_s3_errors.end()) {
    http_error_code = r->second.first;
  }
  ldpp_dout(s, 10) << "RGWHandler_REST_S3Website::error_handler err_no=" << err_no << " http_ret=" << http_error_code << dendl;

  RGWBWRoutingRule rrule;
  bool have_bucket = !rgw::sal::Bucket::empty(s->bucket.get());
  bool should_redirect = false;
  // 只有取得桶后才有网站规则可查。
  if (have_bucket) {
    // 错误规则使用原始请求键和映射后的状态，避免首页替换改变匹配结果。
    should_redirect =
      s->bucket->get_info().website_conf.should_redirect(original_object_name,
							 http_error_code, &rrule);
  }

  // 命中错误跳转时以当前主机及协议为默认值生成地址。
  if (should_redirect) {
    const string& hostname = s->info.env->get("HTTP_HOST", "");
    const string& protocol =
      (rgw_transport_is_secure(s->cct, *s->info.env) ? "https" : "http");
    int redirect_code = 0;
    rrule.apply_rule(protocol, hostname, original_object_name,
                     &s->redirect, &redirect_code);
    // Apply a custom HTTP response code
    // 显式跳转码留在请求中，外层错误处理会尊重已设置的状态。
    if (redirect_code > 0)
      s->err.http_ret = redirect_code; // Apply a custom HTTP response code
    ldpp_dout(s, 10) << "error handler redirect code=" << redirect_code
		      << " proto+host:" << protocol << "://" << hostname
		      << " -> " << s->redirect << dendl;
    // 返回跳转信号，由外层输出目标地址。
    return -ERR_WEBSITE_REDIRECT;
  } else if (err_no == -ERR_WEBSITE_REDIRECT) {
    // Do nothing here, this redirect will be handled in abort_early's ERR_WEBSITE_REDIRECT block
    // Do NOT fire the ErrorDoc handler
  } else if (have_bucket && !s->bucket->get_info().website_conf.error_doc.empty()) {
    /* This serves an entire page!
       On success, it will return zero, and no further content should be sent to the socket
       On failure, we need the double-error handler
     */
    // 沿用当前身份重新检查错误文档的读取权限。
    new_err_no = RGWHandler_REST_S3Website::serve_errordoc(s, http_error_code, s->bucket->get_info().website_conf.error_doc, y);
    // 负一保留原错误，零表示已接管响应，外层不应重复写入。
    if (new_err_no != -1) {
      err_no = new_err_no;
    }
  } else {
    ldpp_dout(s, 20) << "No special error handling today!" << dendl;
  }

  return err_no;
}

// 对象路径使用能识别网站重定向属性的读取操作。
RGWOp* RGWHandler_REST_Obj_S3Website::get_obj_op(bool get_data)
{
  /** If we are in website mode, then it is explicitly impossible to run GET or
   * HEAD on the actual directory. We must convert the request to run on the
   * suffix object instead!
   */
  RGWGetObj_ObjStore_S3Website* op = new RGWGetObj_ObjStore_S3Website;
  op->set_get_data(get_data);
  return op;
}

// 网站桶根路径也创建对象读取操作，实际首页键稍后确定。
RGWOp* RGWHandler_REST_Bucket_S3Website::get_obj_op(bool get_data)
{
  /** If we are in website mode, then it is explicitly impossible to run GET or
   * HEAD on the actual directory. We must convert the request to run on the
   * suffix object instead!
   */
  RGWGetObj_ObjStore_S3Website* op = new RGWGetObj_ObjStore_S3Website;
  op->set_get_data(get_data);
  return op;
}

// 网站服务入口同样先创建读取操作，是否有桶在重选目标时判断。
RGWOp* RGWHandler_REST_Service_S3Website::get_obj_op(bool get_data)
{
  /** If we are in website mode, then it is explicitly impossible to run GET or
   * HEAD on the actual directory. We must convert the request to run on the
   * suffix object instead!
   */
  RGWGetObj_ObjStore_S3Website* op = new RGWGetObj_ObjStore_S3Website;
  op->set_get_data(get_data);
  return op;
}


namespace rgw::auth::s3 {

// 不需要延后检查正文的认证路径用空工厂满足统一接口。
static rgw::auth::Completer::cmplptr_t
null_completer_factory(const boost::optional<std::string>& secret_key)
{
  return nullptr;
}


// 从普通请求提取认证材料，具体密钥由后端查找。
AWSEngine::VersionAbstractor::auth_data_t
AWSGeneralAbstractor::get_auth_data(const req_state* const s) const
{
  AwsVersion version;
  AwsRoute route;
  // 先识别版本与来源，供禁用预签名链接的配置检查。
  std::tie(version, route) = discover_aws_flavour(s->info);

  /* x-amz-algorithm in the query means a presigned v4 url, even when signed in the header */
  // 禁用时除了查询串路径，也检查带算法参数的混合请求。
  if (s->cct->_conf->rgw_s3_auth_disable_signature_url &&
      (route == AwsRoute::QUERY_STRING ||
       s->info.args.exists("x-amz-algorithm"))) {
    ldpp_dout(s, 10) << "Presigned URLs are disabled by admin" << dendl;
    // 将禁用原因交给策略层转换为客户端可见的拒绝说明。
    throw -ERR_PRESIGNED_URL_DISABLED;
  }
  
  // 第二版自行辨认来源，第四版显式传入是否使用查询串。
  if (version == AwsVersion::V2) {
    return get_auth_data_v2(s);
  } else if (version == AwsVersion::V4) {
    return get_auth_data_v4(s, route == AwsRoute::QUERY_STRING);
  } else {
    /* FIXME(rzarzynski): handle anon user. */
    // 未识别版本无法构造普通签名材料。
    throw -EINVAL;
  }

}

// 普通第四版请求按标准模式规范化签名头，关闭旧客户端兼容选项。
boost::optional<std::string>
AWSGeneralAbstractor::get_v4_canonical_headers(
  const req_info& info,
  const std::string_view& signedheaders,
  const bool using_qs) const
{
  // 凭据来源影响规范头的生成，最后一个参数选择标准模式。
  return rgw::auth::s3::get_v4_canonical_headers(cct, info, signedheaders,
                                                 using_qs, false);
}

// 为待发出的请求准备签名材料，实际签名推迟到取得密钥之后。
AWSSignerV4::prepare_result_t
AWSSignerV4::prepare(const DoutPrefixProvider *dpp,
                     const std::string& access_key_id,
                     const string& region,
                     const string& service,
                     const req_info& info,
                     const bufferlist *opt_content,
                     bool s3_op)
{
  std::string signed_hdrs;

  // 日期头和凭据范围共用同一时间点，避免跨日不一致。
  ceph::real_time timestamp = ceph::real_clock::now();

  map<string, string> extra_headers;

  std::string date = ceph::to_iso_8601(timestamp, ceph::iso_8601_format::BasicYMDhms);

  // 凭据范围将签名限定在对应日期、区域和服务。
  std::string credential_scope = gen_v4_scope(timestamp, region, service);

  // 新生成的日期头也必须参与规范化。
  extra_headers["x-amz-date"] = date;

  string content_hash;

  // 已提供正文缓冲时按实际字节计算摘要，包括显式空缓冲。
  if (opt_content) {
    content_hash = rgw::auth::s3::calc_v4_payload_hash(opt_content->to_str());
    extra_headers["x-amz-content-sha256"] = content_hash;
  } else {
    // check if the header was already set (e.g. from a forwarded request)
    // 未提供正文时先沿用已有摘要头。
    const char* existing_hash = info.env->get("HTTP_X_AMZ_CONTENT_SHA256");
    if (existing_hash) {
      // use existing header value
      // 已有的摘要值同时进入实际发送的额外头集合。
      extra_headers["x-amz-content-sha256"] = existing_hash;
    } else {
    /* Some S3-compatible services require x-amz-content-sha256 header to always
     * be present and included in the signature, even for unsigned payload.
     * AWS S3 specification states that this header is required for all requests. */
    // 也没有现成摘要时使用未签名载荷标记。
    extra_headers["x-amz-content-sha256"] = AWS4_UNSIGNED_PAYLOAD_HASH;
    }
  }

  /* craft canonical headers */
  // 合并额外头并同时生成有序的签名头名称列表。
  std::string canonical_headers = \
    gen_v4_canonical_headers(info, extra_headers, &signed_hdrs);

  using sanitize = rgw::crypt_sanitize::log_content;
  ldpp_dout(dpp, 10) << "canonical headers format = "
                     << sanitize{canonical_headers} << dendl;

  bool is_non_s3_op = !s3_op;

  const char* exp_payload_hash = nullptr;
  string payload_hash;
  // if the request is related to topics (bucket notification), they are part of
  // sns service and hence it's a no_s3_op,
  // 非对象服务或主题动作使用预读正文时记录的摘要参数。
  if (is_non_s3_op || RGWHandler_REST_PSTopic_AWS::action_exists(info)) {
    //For non s3 ops, we need to calculate the payload hash
    payload_hash = info.args.get("PayloadHash");
    exp_payload_hash = payload_hash.c_str();
  } else {
    /* Get the expected hash. */
    // 普通请求没有新算出的摘要时按请求信息确定期望值。
    if (content_hash.empty()) {
      exp_payload_hash = rgw::auth::s3::get_v4_exp_payload_hash(info);
    } else {
      exp_payload_hash = content_hash.c_str();
    }
  }

  /* Craft canonical URI. Using std::move later so let it be non-const. */
  // 规范化路径和查询串，为待发请求生成稳定的签名输入。
  auto canonical_uri = rgw::auth::s3::gen_v4_canonical_uri(info);


  /* Craft canonical query string. std::moving later so non-const here. */
  // 非 S3 动作的参数处理方式由操作类别决定。
  auto canonical_qs = rgw::auth::s3::gen_v4_canonical_qs(info, is_non_s3_op);

  auto cct = dpp->get_cct();

  /* Craft canonical request. */
  // 方法、地址、签名头和载荷摘要共同确定规范请求摘要。
  auto canonical_req_hash = \
    rgw::auth::s3::get_v4_canon_req_hash(cct,
                                         info.method,
                                         std::move(canonical_uri),
                                         std::move(canonical_qs),
                                         std::move(canonical_headers),
                                         signed_hdrs,
                                         exp_payload_hash,
                                         dpp);

  // 将日期和凭据范围与规范请求摘要绑定为待签名文本。
  auto string_to_sign = \
    rgw::auth::s3::get_v4_string_to_sign(cct,
                                         AWS4_HMAC_SHA256_STR,
                                         date,
                                         credential_scope,
                                         std::move(canonical_req_hash),
                                         dpp);

  // 返回签名函数供调用者在提供密钥后执行。
  const auto sig_factory = gen_v4_signature;

  /* Requests authenticated with the Query Parameters are treated as unsigned.
   * From "Authenticating Requests: Using Query Parameters (AWS Signature
   * Version 4)":
   *
   *   You don't include a payload hash in the Canonical Request, because
   *   when you create a presigned URL, you don't know the payload content
   *   because the URL is used to upload an arbitrary payload. Instead, you
   *   use a constant string UNSIGNED-PAYLOAD.
   *
   * This means that, in the absence of a trailer, we don't need to spawn
   * a completer. Both aws4_auth_needs_complete and aws4_auth_streaming_mode
   * are set to false by default. We don't need to change that. */
  // 把额外请求头与签名材料一起交出，发送时二者必须一致。
  return {
    access_key_id,
    date,
    credential_scope,
    std::move(signed_hdrs),
    std::move(string_to_sign),
    std::move(extra_headers),
    sig_factory,
  };
}

// 使用准备阶段的凭据范围和待签名文本生成出站授权头。
AWSSignerV4::signature_headers_t
gen_v4_signature(const DoutPrefixProvider *dpp,
                 const std::string_view& secret_key,
                 const AWSSignerV4::prepare_result_t& sig_info)
{
  // 此时才使用调用者提供的密钥计算签名。
  auto signature = rgw::auth::s3::get_v4_signature(sig_info.scope,
                                                   dpp->get_cct(),
                                                   secret_key,
                                                   sig_info.string_to_sign,
                                                   dpp);
  AWSSignerV4::signature_headers_t result;

  // 先复制准备阶段参与签名的额外头。
  for (auto& entry : sig_info.extra_headers) {
    result[entry.first] = entry.second;
  }
  auto& payload_hash = result["x-amz-content-sha256"];
  // 空摘要头用未签名载荷标记补齐。
  if (payload_hash.empty()) {
    payload_hash = AWS4_UNSIGNED_PAYLOAD_HASH;
  }
  // 授权头携带访问密钥标识、范围、签名头列表和计算结果。
  string auth_header = string("AWS4-HMAC-SHA256 Credential=").append(sig_info.access_key_id) + "/";
  auth_header.append(sig_info.scope + ",SignedHeaders=")
             .append(sig_info.signed_headers + ",Signature=")
             .append(signature);
  result["Authorization"] = auth_header;

  return result;
}


// 解析入站第四版请求，分别准备签名验证和可选的正文收尾。
AWSEngine::VersionAbstractor::auth_data_t
AWSGeneralAbstractor::get_auth_data_v4(const req_state* const s,
                                       const bool using_qs) const
{
  // 这些视图借用当前请求保存的凭据字段。
  std::string_view access_key_id;
  std::string_view signed_hdrs;

  std::string_view date;
  std::string_view credential_scope;
  std::string_view client_signature;
  std::string_view session_token;

  // 依凭据来源解析访问密钥、范围、时间、签名及临时令牌。
  int ret = rgw::auth::s3::parse_v4_credentials(s->info,
						access_key_id,
						credential_scope,
						signed_hdrs,
						client_signature,
						date,
						session_token,
						using_qs,
                                                s);
  // 保留凭据解析给出的错误，不能用残缺字段继续构造签名。
  if (ret < 0) {
    throw ret;
  }

  /* craft canonical headers */
  // 只按客户端声明的签名头列表重建规范头。
  boost::optional<std::string> canonical_headers = \
    get_v4_canonical_headers(s->info, signed_hdrs, using_qs);
  if (canonical_headers) {
    using sanitize = rgw::crypt_sanitize::log_content;
    ldpp_dout(s, 10) << "canonical headers format = "
                      << sanitize{*canonical_headers} << dendl;
  } else {
    // 无法重建签名头时拒绝认证。
    throw -EPERM;
  }

  // 已选择的操作类型决定正文是否已在服务分派时读取。
  bool is_non_s3_op = rgw::auth::s3::is_non_s3_op(s->op_type);

  const char* exp_payload_hash = nullptr;
  string payload_hash;
  if (is_non_s3_op) {
    //For non s3 ops, we need to calculate the payload hash
    // 非 S3 动作复用根路径解析时保存的正文摘要。
    payload_hash = s->info.args.get("PayloadHash");
    exp_payload_hash = payload_hash.c_str();
  } else {
    /* Get the expected hash. */
    // 普通请求从协议头确定期望摘要或流式传输标记。
    exp_payload_hash = rgw::auth::s3::get_v4_exp_payload_hash(s->info);
  }

  /* Craft canonical URI. Using std::move later so let it be non-const. */
  // 按入站请求的路径和凭据来源重建签名使用的地址。
  auto canonical_uri = rgw::auth::s3::get_v4_canonical_uri(s->info);

  /* Craft canonical query string. std::moving later so non-const here. */
  // 预签名查询串需要按其专用规则处理签名参数。
  auto canonical_qs = rgw::auth::s3::get_v4_canonical_qs(s->info, using_qs);

  /* Craft canonical method. */
  // 跨域预检可能需要使用客户端计划执行的方法。
  auto canonical_method = rgw::auth::s3::get_canonical_method(s, s->op_type, s->info);

  /* Craft canonical request. */
  // 合并规范字段时使用声明的载荷摘要，此时实际正文可能尚未读完。
  auto canonical_req_hash = \
    rgw::auth::s3::get_v4_canon_req_hash(s->cct,
                                         std::move(canonical_method),
                                         std::move(canonical_uri),
                                         std::move(canonical_qs),
                                         std::move(*canonical_headers),
                                         signed_hdrs,
                                         exp_payload_hash,
                                         s);

  // 由规范请求摘要、日期和范围生成服务端待签名文本。
  auto string_to_sign = \
    rgw::auth::s3::get_v4_string_to_sign(s->cct,
                                         AWS4_HMAC_SHA256_STR,
                                         date,
                                         credential_scope,
                                         std::move(canonical_req_hash),
                                         s);

  // 先绑定凭据范围，具体后端查到密钥后才能计算期望签名。
  const auto sig_factory = std::bind(rgw::auth::s3::get_v4_signature,
                                     credential_scope,
                                     std::placeholders::_1,
                                     std::placeholders::_2,
                                     std::placeholders::_3,
                                     s);

  // some ops don't expect a request body at all, so never call complete() to
  // validate the payload hash. check empty signed payloads now and return a
  // null completer below
  constexpr std::string_view empty_sha256sum = // echo -n | sha256sum
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  // 空正文可能没有后续读取回调，因此在此检查已签名的空载荷摘要。
  if (is_v4_payload_empty(s) &&
      !is_v4_payload_unsigned(exp_payload_hash) &&
      exp_payload_hash != empty_sha256sum) {
    ldpp_dout(s, 4) << "ERROR: empty payload checksum mismatch, expected "
        << empty_sha256sum << " got " << exp_payload_hash << dendl;
    // 即使后面不创建校验器，也不能接受与空载荷不符的摘要。
    throw -ERR_AMZ_CONTENT_SHA256_MISMATCH;
  }

  /* Traditional UNSIGNED-PAYLOAD requests do not require a completer, but since
   * 2022, even unsigned payload requests can be sent as aws-chunked and may
   * have a checksum trailer */

  // 分开识别是否签载荷、是否分块以及尾部是否有校验和或签名。
  auto traditional_v4_unsigned =
    is_traditional_v4_unsigned_payload(exp_payload_hash);
  auto v4_unsigned = is_v4_payload_unsigned(exp_payload_hash);
  auto v4_unsigned_chunked = is_v4_payload_unsigned_chunked(exp_payload_hash);
  auto checksum_trailer = have_checksum_trailer(exp_payload_hash);
  auto trailer_signature = expect_trailer_signature(exp_payload_hash);

  // 传统未签名载荷、无校验尾部的未签名载荷、空正文和非 S3 操作均跳过延迟校验。
  if (traditional_v4_unsigned ||
      (v4_unsigned && !checksum_trailer) ||
      is_v4_payload_empty(s) ||
      is_non_s3_op) {
    ldpp_dout(s, 10) << __func__ << ": UNSIGNED-PAYLOAD or other v4 no-completer case" << dendl;
    // 空工厂只跳过正文收尾，后端仍需验证请求签名。
    return {
      access_key_id,
      client_signature,
      session_token,
      std::move(string_to_sign),
      sig_factory,
      null_completer_factory
    };
  } else {
    /* We're going to handle a signed payload. Be aware that even empty HTTP
     * body (no payload) requires verification:
     *
     *   The x-amz-content-sha256 header is required for all AWS Signature
     *   Version 4 requests. It provides a hash of the request payload. If
     *   there is no payload, you must provide the hash of an empty string. */
    // 需要延后验证时，先区分整体摘要与流式分块签名。
    if (!is_v4_payload_streamed(exp_payload_hash)) {
      ldpp_dout(s, 10) << "delaying v4 auth" << dendl;

      /* payload in a single chunk */
      // 仅为下列操作提供整体摘要校验，未列出的操作在默认分支报错。
      switch (s->op_type)
      {
        case RGW_OP_CREATE_BUCKET:
        case RGW_OP_PUT_OBJ:
        case RGW_OP_PUT_ACLS:
        case RGW_OP_PUT_CORS:
        case RGW_OP_PUT_BUCKET_ENCRYPTION:
        case RGW_OP_GET_BUCKET_ENCRYPTION:
        case RGW_OP_DELETE_BUCKET_ENCRYPTION:
        case RGW_OP_INIT_MULTIPART: // in case that Init Multipart uses CHUNK encoding
        case RGW_OP_COMPLETE_MULTIPART:
        case RGW_OP_SET_BUCKET_VERSIONING:
        case RGW_OP_DELETE_OBJ:
        case RGW_OP_DELETE_MULTI_OBJ:
        case RGW_OP_ADMIN_SET_METADATA:
        case RGW_OP_SYNC_DATALOG_NOTIFY:
        case RGW_OP_SYNC_DATALOG_NOTIFY2:
        case RGW_OP_SYNC_MDLOG_NOTIFY:
        case RGW_OP_PERIOD_POST:
        case RGW_OP_SET_BUCKET_WEBSITE:
        case RGW_OP_PUT_BUCKET_POLICY:
        case RGW_OP_PUT_OBJ_TAGGING:
	case RGW_OP_PUT_BUCKET_TAGGING:
	case RGW_OP_PUT_BUCKET_REPLICATION:
        case RGW_OP_PUT_LC:
        case RGW_OP_RESTORE_OBJ:
        case RGW_OP_SET_REQUEST_PAYMENT:
        case RGW_OP_PUBSUB_NOTIF_CREATE:
        case RGW_OP_PUBSUB_NOTIF_DELETE:
        case RGW_OP_PUBSUB_NOTIF_LIST:
        case RGW_OP_PUT_BUCKET_OBJ_LOCK:
        case RGW_OP_PUT_OBJ_RETENTION:
        case RGW_OP_PUT_OBJ_LEGAL_HOLD:
        case RGW_STS_GET_CALLER_IDENTITY:
        case RGW_STS_GET_SESSION_TOKEN:
        case RGW_STS_ASSUME_ROLE:
        case RGW_OP_PUT_BUCKET_PUBLIC_ACCESS_BLOCK:
        case RGW_OP_GET_BUCKET_PUBLIC_ACCESS_BLOCK:
        case RGW_OP_DELETE_BUCKET_PUBLIC_ACCESS_BLOCK:
	case RGW_OP_GET_OBJ://s3select its post-method(payload contain the query) , the request is get-object
        case RGW_OP_PUT_BUCKET_LOGGING:
        case RGW_OP_POST_BUCKET_LOGGING:
        case RGW_OP_GET_BUCKET_LOGGING: 
        case RGW_OP_PUT_BUCKET_OWNERSHIP_CONTROLS:
        case RGW_OP_PUT_PUBLIC_ACCESS_BLOCK:
        case RGW_OP_S3VECTOR_CREATE_INDEX:
        case RGW_OP_S3VECTOR_CREATE_VECTOR_BUCKET:
        case RGW_OP_S3VECTOR_DELETE_INDEX:
        case RGW_OP_S3VECTOR_DELETE_VECTOR_BUCKET:
        case RGW_OP_S3VECTOR_DELETE_VECTOR_BUCKET_POLICY:
        case RGW_OP_S3VECTOR_DELETE_VECTORS:
        case RGW_OP_S3VECTOR_GET_INDEX:
        case RGW_OP_S3VECTOR_GET_VECTOR_BUCKET:
        case RGW_OP_S3VECTOR_GET_VECTOR_BUCKET_POLICY:
        case RGW_OP_S3VECTOR_GET_VECTORS:
        case RGW_OP_S3VECTOR_LIST_INDEXES:
        case RGW_OP_S3VECTOR_LIST_VECTOR_BUCKETS:
        case RGW_OP_S3VECTOR_LIST_VECTORS:
        case RGW_OP_S3VECTOR_PUT_VECTOR_BUCKET_POLICY:
        case RGW_OP_S3VECTOR_PUT_VECTORS:
        case RGW_OP_S3VECTOR_QUERY_VECTORS:
          // 以上分支共用同一个按整份正文核对摘要的工厂。
          break;
        default:
          ldpp_dout(s, 10) << "ERROR: AWS4 completion for operation: " << s->op_type << ", NOT IMPLEMENTED" << dendl;
          // 未支持的操作明确失败，不能跳过正文验证。
          throw -ERR_NOT_IMPLEMENTED;
      }

      // 工厂创建的读取过滤器累计实际字节摘要，完成时再与期望值比较。
      const auto cmpl_factory = std::bind(AWSv4ComplSingle::create,
                                          s,
                                          std::placeholders::_1);
      return {
        access_key_id,
        client_signature,
        session_token,
        std::move(string_to_sign),
        sig_factory,
        cmpl_factory
      };
    } else {
      ldpp_dout(s, 10) << "body content detected in multiple chunks" << dendl;

      /* payload in multiple chunks */

      // 流式校验器在这里仅允许用于对象写入。
      switch(s->op_type)
      {
        case RGW_OP_PUT_OBJ:
          break;
        default:
          ldpp_dout(s, 10) << "ERROR: AWS4 completion for this operation NOT IMPLEMENTED (streaming mode)" << dendl;
          // 其他操作没有流式正文收尾实现，必须在认证阶段明确失败。
          throw -ERR_NOT_IMPLEMENTED;
      }

      ldpp_dout(s, 10) << "aws4 seed signature ok... delaying v4 auth" << dendl;

      /* In the case of streamed payload client sets the x-amz-content-sha256
       * to "STREAMING-AWS4-HMAC-SHA256-PAYLOAD" but uses "UNSIGNED-PAYLOAD"
       * when constructing the Canonical Request. */

      /* In the case of single-chunk upload client set the header's value is
       * coherent with the one used for Canonical Request crafting. */

      /* In the case of query string-based authentication there should be no
       * x-amz-content-sha256 header and the value "UNSIGNED-PAYLOAD" is used
       * for CanonReq. */

      // 各标志独立组合，描述校验器如何消费数据块和尾部字段。
      uint32_t flags{AWSv4ComplMulti::FLAG_NONE};

      // 载荷未签名并不意味着没有尾部信息。
      if (v4_unsigned) {
	flags |= AWSv4ComplMulti::FLAG_UNSIGNED_PAYLOAD;
      }

      // 存在尾部校验和时必须继续消费末块之后的字段。
      if (checksum_trailer) {
	flags |= AWSv4ComplMulti::FLAG_TRAILING_CHECKSUM;
      }

      // 未签名分块格式仍需按分块边界解析。
      if (v4_unsigned_chunked) {
	flags |= AWSv4ComplMulti::FLAG_UNSIGNED_CHUNKED;
      }

      // 尾部签名单独标识，不能仅根据校验和是否存在推断。
      if (trailer_signature) {
	flags |= AWSv4ComplMulti::FLAG_TRAILER_SIGNATURE;
      }

      // 保存日期、凭据范围和首个签名，待后端提供密钥后建立流式校验器。
      const auto cmpl_factory = std::bind(AWSv4ComplMulti::create,
                                          s,
                                          date,
                                          credential_scope,
                                          client_signature,
					  flags,
                                          std::placeholders::_1);
      // 将签名和正文校验两套工厂一起交给认证引擎。
      return {
        access_key_id,
        client_signature,
        session_token,
        std::move(string_to_sign),
        sig_factory,
        cmpl_factory
      };
    }
  }
}


// 旧版客户端走相同的头规范化接口，但开启兼容模式。
boost::optional<std::string>
AWSGeneralBoto2Abstractor::get_v4_canonical_headers(
  const req_info& info,
  const std::string_view& signedheaders,
  const bool using_qs) const
{
  return rgw::auth::s3::get_v4_canonical_headers(cct, info, signedheaders,
                                                 using_qs, true);
}


// 第二版分别处理预签名参数的到期时间与授权头的时钟偏差。
AWSEngine::VersionAbstractor::auth_data_t
AWSGeneralAbstractor::get_auth_data_v2(const req_state* const s) const
{
  std::string_view access_key_id;
  std::string_view signature;
  std::string_view session_token;
  bool qsr = false;

  const char* http_auth = s->info.env->get("HTTP_AUTHORIZATION");
  // 缺少非空授权头时从查询串提取访问密钥和签名。
  if (! http_auth || http_auth[0] == '\0') {
    /* Credentials are provided in query string. We also need to verify
     * the "Expires" parameter now. */
    access_key_id = s->info.args.get("AWSAccessKeyId");
    signature = s->info.args.get("Signature");
    qsr = true;

    // 预签名请求必须提供绝对过期时间。
    std::string_view expires = s->info.args.get("Expires");
    if (expires.empty()) {
      throw -EPERM;
    }

    /* It looks we have the guarantee that expires is a null-terminated,
     * and thus string_view::data() can be safely used. */
    // 时间以纪元秒比较，到达截止秒即视为过期。
    const time_t exp = atoll(expires.data());
    time_t now;
    time(&now);

    if (now >= exp) {
      throw -EPERM;
    }
    // 查询中的安全令牌可省略，出现时不能是空值。
    if (s->info.args.exists("x-amz-security-token")) {
      session_token = s->info.args.get("x-amz-security-token");
      if (session_token.size() == 0) {
        throw -EPERM;
      }
    }

  } else {
    /* The "Authorization" HTTP header is being used. */
    // 跳过已识别的授权前缀，以最后一个冒号拆开密钥标识和签名。
    const std::string_view auth_str(http_auth + strlen("AWS "));
    const size_t pos = auth_str.rfind(':');
    // 找不到分隔符时凭据字段保持为空，统一入口随后拒绝。
    if (pos != std::string_view::npos) {
      access_key_id = auth_str.substr(0, pos);
      signature = auth_str.substr(pos + 1);
    }

    // 授权头路径从独立的安全令牌头读取临时凭据。
    auto token = s->info.env->get_optional("HTTP_X_AMZ_SECURITY_TOKEN");
    if (token) {
      session_token = *token;
      // 显式提供空令牌不能退化为长期凭据认证。
      if (session_token.size() == 0) {
        throw -EPERM;
      }
    }
  }

  /* Let's canonize the HTTP headers that are covered by the AWS auth v2. */
  std::string string_to_sign;
  utime_t header_time;
  // 以已分派的操作类型和认证来源生成第二版待签名文本。
  if (! rgw_create_s3_canonical_header(s, s->op_type, s->info, &header_time, string_to_sign,
        qsr)) {
    ldpp_dout(s, 10) << "failed to create the canonized auth header\n"
                   << rgw::crypt_sanitize::auth{s,string_to_sign} << dendl;
    throw -EPERM;
  }

  ldpp_dout(s, 10) << "string_to_sign:\n"
                 << rgw::crypt_sanitize::auth{s,string_to_sign} << dendl;

  // 查询串已检查绝对到期时间，只有头认证再检查请求时间偏差。
  if (!qsr && !is_time_skew_ok(header_time)) {
    throw -ERR_REQUEST_TIME_SKEWED;
  }

  // 第二版返回自己的签名算法，不安装第四版正文校验器。
  return {
    std::move(access_key_id),
    std::move(signature),
    std::move(session_token),
    std::move(string_to_sign),
    rgw::auth::s3::get_v2_signature,
    null_completer_factory
  };
}


// 浏览器第二版上传使用表单中的原始编码策略作为待签名内容。
AWSEngine::VersionAbstractor::auth_data_t
AWSBrowserUploadAbstractor::get_auth_data_v2(const req_state* const s) const
{
  return {
    s->auth.s3_postobj_creds.access_key,
    s->auth.s3_postobj_creds.signature,
    s->auth.s3_postobj_creds.x_amz_security_token,
    s->auth.s3_postobj_creds.encoded_policy.to_str(),
    rgw::auth::s3::get_v2_signature,
    null_completer_factory
  };
}

// 浏览器第四版上传从凭据中分离密钥标识和签名范围。
AWSEngine::VersionAbstractor::auth_data_t
AWSBrowserUploadAbstractor::get_auth_data_v4(const req_state* const s) const
{
  const std::string_view credential = s->auth.s3_postobj_creds.x_amz_credential;

  /* grab access key id */
  // 首个斜杠前的部分供后端定位访问密钥。
  const size_t pos = credential.find("/");
  const std::string_view access_key_id = credential.substr(0, pos);
  ldpp_dout(s, 10) << "access key id = " << access_key_id << dendl;

  /* grab credential scope */
  // 剩余范围用于绑定第四版签名计算函数。
  const std::string_view credential_scope = credential.substr(pos + 1);
  ldpp_dout(s, 10) << "credential scope = " << credential_scope << dendl;

  const auto sig_factory = std::bind(rgw::auth::s3::get_v4_signature,
                                     credential_scope,
                                     std::placeholders::_1,
                                     std::placeholders::_2,
                                     std::placeholders::_3,
                                     s);

  // 表单上传验证编码后的策略，文件长度和字段约束由策略另行检查。
  return {
    access_key_id,
    s->auth.s3_postobj_creds.signature,
    s->auth.s3_postobj_creds.x_amz_security_token,
    s->auth.s3_postobj_creds.encoded_policy.to_str(),
    sig_factory,
    null_completer_factory
  };
}

// 表单凭据按已提取的算法字段选择签名版本。
AWSEngine::VersionAbstractor::auth_data_t
AWSBrowserUploadAbstractor::get_auth_data(const req_state* const s) const
{
  // 只有明确指定第四版算法时才按范围凭据解析。
  if (s->auth.s3_postobj_creds.x_amz_algorithm == AWS4_HMAC_SHA256_STR) {
    ldpp_dout(s, 0) << "Signature verification algorithm AWS v4"
                     << " (AWS4-HMAC-SHA256)" << dendl;
    // 第四版凭据包含签名范围，不能按第二版的独立密钥字段读取。
    return get_auth_data_v4(s);
  } else {
    ldpp_dout(s, 0) << "Signature verification algorithm AWS v2" << dendl;
    return get_auth_data_v2(s);
  }
}

// 所有具体认证后端先通过版本适配器取得统一的认证材料。
AWSEngine::result_t
AWSEngine::authenticate(const DoutPrefixProvider* dpp, const req_state* const s, optional_yield y) const
{
  /* Small reminder: an ver_abstractor is allowed to throw! */
  // 普通请求与浏览器表单可使用不同的待签名内容。
  const auto auth_data = ver_abstractor.get_auth_data(s);

  // 缺少密钥标识或签名时不调用具体凭据后端。
  if (auth_data.access_key_id.empty() || auth_data.client_signature.empty()) {
    // 该引擎返回未授权，是否尝试下一引擎由策略决定。
    return result_t::deny(-EINVAL);
  } else {
    // 将请求签名、可选令牌和两种工厂交给具体引擎判定。
    return authenticate(dpp,
                        auth_data.access_key_id,
		        auth_data.client_signature,
			auth_data.session_token,
			auth_data.string_to_sign,
                        auth_data.signature_factory,
			auth_data.completer_factory,
			s, y);
  }
}

} // namespace rgw::auth::s3

// 各目录认证引擎实例共用一个辅助对象，关闭时显式释放。
rgw::LDAPHelper* rgw::auth::s3::LDAPEngine::ldh = nullptr;
// 互斥量用于初始化临界区和有效性查询，未覆盖所有指针访问。
std::mutex rgw::auth::s3::LDAPEngine::mtx;

// 仅在目录认证启用且服务器地址非空时初始化共享连接。
void rgw::auth::s3::LDAPEngine::init(CephContext* const cct)
{
  if (! cct->_conf->rgw_s3_auth_use_ldap ||
      cct->_conf->rgw_ldap_uri.empty()) {
    return;
  }

  // 外层判空未持锁，不能据此推断和关闭操作互斥。
  if (! ldh) {
    // 串行创建共享辅助对象，作用域退出时自动释放锁。
    std::lock_guard<std::mutex> lck(mtx);
    // 等锁期间其他初始化者可能已经创建对象，持锁后再次确认。
    if (! ldh) {
      // 绑定身份和搜索范围取自同一套目录配置。
      const string& ldap_uri = cct->_conf->rgw_ldap_uri;
      const string& ldap_binddn = cct->_conf->rgw_ldap_binddn;
      const string& ldap_searchdn = cct->_conf->rgw_ldap_searchdn;
      const string& ldap_searchfilter = cct->_conf->rgw_ldap_searchfilter;
      const string& ldap_dnattr = cct->_conf->rgw_ldap_dnattr;
      // 单独解析服务绑定凭据供辅助对象使用。
      std::string ldap_bindpw = parse_rgw_ldap_bindpw(cct);

      // 在锁内创建实例，随后初始化并尝试绑定目录。
      ldh = new rgw::LDAPHelper(ldap_uri, ldap_binddn, ldap_bindpw,
                                ldap_searchdn, ldap_searchfilter, ldap_dnattr);

      // 此处未根据初始化或绑定返回值清除共享指针。
      ldh->init();
      ldh->bind();
    }
  }
}

// 在初始化锁下检查指针存在性，不能据此确认目录绑定成功。
bool rgw::auth::s3::LDAPEngine::valid() {
  // 与初始化共用互斥量，检查期间不会与锁内的创建步骤交错。
  std::lock_guard<std::mutex> lck(mtx);
  return (!!ldh);
}

// 返回空扩展策略，让远程身份沿用默认访问控制匹配方式。
rgw::auth::RemoteApplier::acl_strategy_t
rgw::auth::s3::LDAPEngine::get_acl_strategy() const
{
  //This is based on the assumption that the default acl strategy in
  // get_perms_from_aclspec, will take care. Extra acl spec is not required.
  return nullptr;
}

// 从目录令牌构造普通远程账户的身份信息。
rgw::auth::RemoteApplier::AuthInfo
rgw::auth::s3::LDAPEngine::get_creds_info(const rgw::RGWToken& token) const noexcept
{
  /* The short form of "using" can't be used here -- we're aliasing a class'
   * member. */
  using acct_privilege_t = \
    rgw::auth::RemoteApplier::AuthInfo::acct_privilege_t;

  // 用户标识和显示名均来自令牌，完整权限掩码仍受资源授权约束。
  return rgw::auth::RemoteApplier::AuthInfo {
    rgw_user(token.id),
    token.id,
    RGW_PERM_FULL_CONTROL,
    acct_privilege_t::IS_PLAIN_ACCT,
    rgw::auth::RemoteApplier::AuthInfo::NO_ACCESS_KEY,
    rgw::auth::RemoteApplier::AuthInfo::NO_SUBUSER,
    rgw::auth::RemoteApplier::AuthInfo::NO_KEYSTONE_USER,
    TYPE_LDAP
  };
}

// 从访问密钥标识还原目录令牌并交由目录服务认证。
rgw::auth::Engine::result_t
rgw::auth::s3::LDAPEngine::authenticate(
  const DoutPrefixProvider* dpp,
  const std::string_view& access_key_id,
  const std::string_view& signature,
  const std::string_view& session_token,
  const string_to_sign_t& string_to_sign,
  const signature_factory_t&,
  const completer_factory_t& completer_factory,
  const req_state* const s,
  optional_yield y) const
{
  /* boost filters and/or string_ref may throw on invalid input */
  rgw::RGWToken base64_token;
  try {
    // 解码异常转成无效令牌，由下方统一判断。
    base64_token = rgw::from_base64(access_key_id);
  } catch (...) {
    // 统一交给令牌有效性检查处理解码异常。
    base64_token = std::string("");
  }

  // 无有效目录令牌时该引擎不授予身份。
  if (! base64_token.valid()) {
    return result_t::deny();
  }

  //TODO: Uncomment, when we have a migration plan in place.
  //Check if a user of type other than 'ldap' is already present, if yes, then
  //return error.
  /*RGWUserInfo user_info;
  user_info.user_id = base64_token.id;
  if (rgw_get_user_info_by_uid(driver, user_info.user_id, user_info) >= 0) {
    if (user_info.type != TYPE_LDAP) {
      ldpp_dout(dpp, 10) << "ERROR: User id of type: " << user_info.type << " is already present" << dendl;
      return nullptr;
    }
  }*/

  // 这里调用目录服务核验令牌中的身份和凭据。
  if (ldh->auth(base64_token.id, base64_token.key) != 0) {
    return result_t::deny(-ERR_INVALID_ACCESS_KEY);
  }

  // 成功后构造远程身份，不向正文工厂提供本地密钥。
  auto apl = apl_factory->create_apl_remote(cct, s, get_acl_strategy(),
                                            get_creds_info(base64_token));
  // 需要签名密钥的流式工厂无法仅凭目录认证结果建立。
  return result_t::grant(std::move(apl), completer_factory(boost::none));
} /* rgw::auth::s3::LDAPEngine::authenticate */

// 关闭时删除共享目录对象并清空指针，此处没有取得初始化锁。
void rgw::auth::s3::LDAPEngine::shutdown() {
  if (ldh) {
    // 认证路径直接使用共享对象，关闭前需由外层协调在途访问。
    delete ldh;
    ldh = nullptr;
  }
}

/* LocalEngine */
// 本地认证按访问密钥定位用户，核对签名后构造权限检查身份。
rgw::auth::Engine::result_t
rgw::auth::s3::LocalEngine::authenticate(
  const DoutPrefixProvider* dpp,
  const std::string_view& _access_key_id,
  const std::string_view& signature,
  const std::string_view& session_token,
  const string_to_sign_t& string_to_sign,
  const signature_factory_t& signature_factory,
  const completer_factory_t& completer_factory,
  const req_state* const s,
  optional_yield y) const
{
  /* get the user info */
  std::unique_ptr<rgw::sal::User> user;
  const std::string access_key_id(_access_key_id);
  /* TODO(rzarzynski): we need to have string-view taking variant. */
  // 访问密钥索引查不到用户时返回无效密钥。
  if (driver->get_user_by_access_key(dpp, access_key_id, y, &user) < 0) {
      ldpp_dout(dpp, 5) << "error reading user info, uid=" << access_key_id
              << " can't authenticate" << dendl;
      return result_t::deny(-ERR_INVALID_ACCESS_KEY);
  }
  //TODO: Uncomment, when we have a migration plan in place.
  /*else {
    if (s->user->type != TYPE_RGW) {
      ldpp_dout(dpp, 10) << "ERROR: User id of type: " << s->user->type
                     << " is present" << dendl;
      throw -EPERM;
    }
  }*/

  std::optional<RGWAccountInfo> account;
  std::vector<IAM::Policy> policies;
  // 一并加载所属账户与身份策略，失败时不能构造完整的本地身份。
  int ret = load_account_and_policies(dpp, y, driver, user->get_info(),
                                      user->get_attrs(), account, policies);
  if (ret < 0) {
    // 无法加载策略时拒绝本次身份，不能按空策略继续。
    return result_t::deny(-EPERM);
  }

  // 再从用户记录确认密钥仍存在，并取得对应子用户。
  const auto iter = user->get_info().access_keys.find(access_key_id);
  // 索引命中但用户记录中不存在对应密钥时也不授予身份。
  if (iter == std::end(user->get_info().access_keys)) {
    ldpp_dout(dpp, 0) << "ERROR: access key not encoded in user info" << dendl;
    return result_t::deny(-EPERM);
  }
  // 此引用依附于用户记录，后面移交的是持有用户的智能指针。
  const RGWAccessKey& k = iter->second;

  /* Ignore signature for HTTP OPTIONS */
  // 本地跨域预检在取得用户及密钥记录后跳过下方签名比较。
  if (s->op_type == RGW_OP_OPTIONS_CORS) {
    // 将已加载的用户、账户和策略移交给本地身份对象。
    auto apl = apl_factory->create_apl_local(
        cct, s, std::move(user), std::move(account), std::move(policies),
        k.subuser, std::nullopt, access_key_id, false /* is_impersonating */);
    // 预检仍会把身份和可选校验器交给策略层。
    return result_t::grant(std::move(apl), completer_factory(k.key));
  }

  // 普通请求用该密钥及版本适配器生成的文本计算期望签名。
  const VersionAbstractor::server_signature_t server_signature = \
    signature_factory(cct, k.key, string_to_sign);
  auto compare = signature.compare(server_signature);

  ldpp_dout(dpp, 15) << "string_to_sign="
                 << rgw::crypt_sanitize::log_content{string_to_sign}
                 << dendl;
  ldpp_dout(dpp, 15) << "server signature=" << server_signature << dendl;
  ldpp_dout(dpp, 15) << "client signature=" << signature << dendl;
  ldpp_dout(dpp, 15) << "compare=" << compare << dendl;

  // 客户端签名不一致时不允许进入代理身份选择。
  if (compare != 0) {
    // 本地引擎返回签名不匹配，最终错误仍取决于策略组合。
    return result_t::deny(-ERR_SIGNATURE_NO_MATCH);
  }

  aplptr_t apl;

  // if this is a system request and we have rgwx-perm-check-uid passed,
  // we do impersonation
  // 只有已核验签名的系统用户才处理代查权限的内部参数。
  if (user->get_info().system) {
    // 从系统参数表中单独取得要代查权限的用户标识。
    const std::string perm_check_uid = s->info.args.sys_get(RGW_SYS_PARAM_PREFIX "perm-check-uid");
    if (!perm_check_uid.empty()) {
      // 按指定用户标识重新取得权限检查的目标账户。
      auto perm_check_user = driver->get_user(rgw_user(perm_check_uid));
      // 无法加载目标用户时不能退回系统用户权限。
      if (int r = perm_check_user->load_user(dpp, y); r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: unable to load user info for "
                          << perm_check_uid << dendl;
        return result_t::deny(r);
      }

      // 清空签名者的账户和策略，避免混入被代理用户的授权上下文。
      account.reset();
      policies.clear();
      // load account and policies for the impersonated user
      // 按目标用户重新加载账户和身份策略，失败保留具体错误。
      int ret = load_account_and_policies(dpp, y, driver, perm_check_user->get_info(),
                                          perm_check_user->get_attrs(), account, policies);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: unable to load account and policies for "
                          << perm_check_uid << dendl;
        // 目标策略加载失败时停止创建代理身份。
        return result_t::deny(ret);
      }

      // 代理身份不继承签名者的子用户和访问密钥标识。
      apl = apl_factory->create_apl_local(
          cct, s, std::move(perm_check_user), std::move(account), std::move(policies),
          rgw::auth::LocalApplier::NO_SUBUSER, std::nullopt, rgw::auth::LocalApplier::NO_ACCESS_KEY,
          true /* is_impersonating */);
    }
  }

  // 未选择代理身份时使用签名者及该密钥关联的子用户。
  if (!apl) {
    // if we don't have impersonation, use the original user
    // and the original access key id for logging
    apl = apl_factory->create_apl_local(
        cct, s, std::move(user), std::move(account), std::move(policies),
        k.subuser, std::nullopt, access_key_id, false /* is_impersonating */);
  }

  // 身份可被替换，正文验证仍使用原请求签名密钥。
  return result_t::grant(std::move(apl), completer_factory(k.key));
}

// 将临时令牌记录的远程账户、权限掩码和特权级别恢复为身份材料。
rgw::auth::RemoteApplier::AuthInfo
rgw::auth::s3::STSEngine::get_creds_info(const STS::SessionToken& token) const noexcept
{
  using acct_privilege_t = \
    rgw::auth::RemoteApplier::AuthInfo::acct_privilege_t;

  // 账户类型取自令牌，管理员标志独立决定账户特权。
  return rgw::auth::RemoteApplier::AuthInfo {
    token.user,
    token.acct_name,
    token.perm_mask,
    (token.is_admin) ? acct_privilege_t::IS_ADMIN_ACCT: acct_privilege_t::IS_PLAIN_ACCT,
    token.access_key_id,
    rgw::auth::RemoteApplier::AuthInfo::NO_SUBUSER,
    rgw::auth::RemoteApplier::AuthInfo::NO_KEYSTONE_USER,
    token.acct_type
  };
}

// 将传输编码的临时令牌还原为会话字段，身份和期限稍后核验。
int
rgw::auth::s3::STSEngine::get_session_token(const DoutPrefixProvider* dpp, const std::string_view& session_token,
                                            STS::SessionToken& token) const
{
  string decodedSessionToken;
  try {
    // 先去掉传输编码，格式错误按参数无效处理。
    decodedSessionToken = rgw::from_base64(session_token);
  } catch (...) {
    ldpp_dout(dpp, 0) << "ERROR: Invalid session token, not base64 encoded." << dendl;
    return -EINVAL;
  }

  // 未配置令牌服务密钥时无法继续解释会话。
  if (cct->_conf->rgw_sts_key.empty()) {
    ldpp_dout(dpp, 1) << "ERROR: rgw sts key not set" << dendl;
    return -EINVAL;
  }
  string error;
  // 用服务配置创建解密处理器，创建失败不再消费令牌。
  auto keyhandler = STS::secret_to_handler(cct, cct->_conf->rgw_sts_key, error);
  if (! keyhandler) {
    ldpp_dout(dpp, 0) << "Invalid rgw sts key; " << error << dendl;
    return -EINVAL;
  }
  error.clear();

  string decrypted_str;
  buffer::list en_input, dec_output;
  // 输入缓冲借用已解码的字符串，解密结果写到另一缓冲区。
  en_input = buffer::list::static_from_string(decodedSessionToken);

  // 令牌无法解密时按权限错误返回，区别于后续结构解码失败。
  int ret = keyhandler->decrypt_ext(cct, 14, en_input, dec_output, &error);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: Decryption failed: " << error << dendl;
    return -EPERM;
  } else {
    try {
      // 在解密输出末尾追加终止字节，再按会话格式反序列化。
      dec_output.append('\0');
      auto iter = dec_output.cbegin();
      decode(token, iter);
    } catch (const buffer::error& e) {
      ldpp_dout(dpp, 0) << "ERROR: decode SessionToken failed: " << e.what() << dendl;
      // 明文不能解成会话结构时报告参数错误。
      return -EINVAL;
    }
  }
  return 0;
}

// 验证临时会话与本次签名，再按令牌账户类型选择身份实现。
rgw::auth::Engine::result_t
rgw::auth::s3::STSEngine::authenticate(
  const DoutPrefixProvider* dpp,
  const std::string_view& _access_key_id,
  const std::string_view& signature,
  const std::string_view& session_token,
  const string_to_sign_t& string_to_sign,
  const signature_factory_t& signature_factory,
  const completer_factory_t& completer_factory,
  const req_state* const s,
  optional_yield y) const
{
  // 查询串、请求头和浏览器表单均无令牌时该引擎不适用。
  if (! s->info.args.exists("x-amz-security-token") &&
      ! s->info.env->exists("HTTP_X_AMZ_SECURITY_TOKEN") &&
      s->auth.s3_postobj_creds.x_amz_security_token.empty()) {
    // 没有令牌时返回未获授权，是否继续由策略控制标志决定。
    return result_t::deny();
  }

  STS::SessionToken token;
  // 令牌解析失败返回明确拒绝，策略在此停止尝试同一链上的后续引擎。
  if (int ret = get_session_token(dpp, session_token, token); ret < 0) {
    return result_t::reject(ret);
  }
  //Authentication
  // 默认使用会话自己的凭据，跨区域转发另行选择签名者。
  bool is_impersonating = false;
  std::string secret_access_key;
  //Check if access key is not the same passed in by client
  // 请求密钥与会话标识不一致时检查是否为允许的系统代理。
  if (token.access_key_id != _access_key_id) {
    /* In case the request is forwarded from secondary in case of multi-site,
      we by-pass authentication using the session token credentials,
      instead we use the system user's credentials that was used to sign
      this request */
    std::unique_ptr<rgw::sal::User> user;
    const std::string access_key_id(_access_key_id);
    // 先按请求携带的密钥标识加载实际签名用户。
    if (driver->get_user_by_access_key(dpp, access_key_id, y, &user) < 0) {
        ldpp_dout(dpp, 5) << "error reading user info, uid=" << access_key_id
                << " can't authenticate" << dendl;
        return result_t::reject(-ERR_INVALID_ACCESS_KEY);
    }
    // only allow system users as this could be a forwarded request from secondary
    // 只有元数据主区域上的系统用户签名才允许与令牌身份不同。
    if (user->get_info().system && driver->is_meta_master()) {
      // 用户记录也必须包含本次签名使用的密钥。
      const auto iter = user->get_info().access_keys.find(access_key_id);
      if (iter == std::end(user->get_info().access_keys)) {
        ldpp_dout(dpp, 0) << "ERROR: access key not encoded in user info" << dendl;
        return result_t::reject(-EPERM);
      }
      const RGWAccessKey& k = iter->second;
      // 代理路径使用系统密钥核验请求，并记下代理状态。
      secret_access_key = k.key;
      is_impersonating = true;
    } else {
      ldpp_dout(dpp, 0) << "Invalid access key" << dendl;
      // 普通用户或非主区域无法走这个代签分支。
      return result_t::reject(-EPERM);
    }
  } else {
    // 密钥标识相同时用令牌内的临时密钥核验。
    secret_access_key = token.secret_access_key;
  }
  //Check if the token has expired
  // 仅在令牌携带非空到期时间时执行时间校验。
  if (! token.expiration.empty()) {
    std::string expiration = token.expiration;
    if (! expiration.empty()) {
      // 严格解析绝对时间，格式错误和实际过期分别返回。
      auto exp = ceph::from_iso_8601(expiration, ceph::iso_8601_mode::strict);
      if (exp) {
        real_clock::time_point now = real_clock::now();
        // 到达截止时刻即拒绝该会话。
        if (now >= *exp) {
          ldpp_dout(dpp, 0) << "ERROR: Token expired" << dendl;
          return result_t::reject(-ERR_EXPIRED_TOKEN);
        }
      } else {
        ldpp_dout(dpp, 0) << "ERROR: Invalid expiration: " << expiration << dendl;
        // 不能解析的到期时间按权限错误处理。
        return result_t::reject(-EPERM);
      }
    }
  }
  //Check for signature mismatch
  // 按前面选定的签名者密钥计算服务端签名。
  const VersionAbstractor::server_signature_t server_signature = \
    signature_factory(cct, secret_access_key, string_to_sign);
  auto compare = signature.compare(server_signature);

  ldpp_dout(dpp, 15) << "string_to_sign="
                 << rgw::crypt_sanitize::log_content{string_to_sign}
                 << dendl;
  ldpp_dout(dpp, 15) << "server signature=" << server_signature << dendl;
  ldpp_dout(dpp, 15) << "client signature=" << signature << dendl;
  ldpp_dout(dpp, 15) << "compare=" << compare << dendl;

  // 签名不符立即拒绝，不加载角色或账户策略。
  if (compare != 0) {
    return result_t::reject(-ERR_SIGNATURE_NO_MATCH);
  }

  // Get all the authorization info
  rgw_user user_id;
  string role_id;
  rgw::auth::RoleApplier::Role r;
  rgw::auth::RoleApplier::TokenAttrs t_attrs;
  // 令牌带角色标识时重新加载角色当前的身份和权限配置。
  if (! token.roleId.empty()) {
    std::unique_ptr<rgw::sal::RGWRole> role = driver->get_role(token.roleId);
    // 找不到角色时不能仅靠令牌继续构造角色身份。
    if (role->load_by_id(dpp, y) < 0) {
      return result_t::deny(-EPERM);
    }
    // 角色名称、路径和租户从当前记录取得，令牌提供查找标识。
    r.id = token.roleId;
    r.name = role->get_name();
    r.path = role->get_path();
    r.tenant = role->get_tenant();

    const auto& account_id = role->get_account_id();
    // 有所属账户的角色还需加载账户信息。
    if (!account_id.empty()) {
      r.account.emplace();
      rgw::sal::Attrs attrs; // ignored
      RGWObjVersionTracker objv; // ignored
      // 后续只使用账户内容，不保留属性表及对象版本。
      int ret = driver->load_account_by_id(dpp, y, account_id,
                                           *r.account, attrs, objv);
      if (ret < 0) {
        ldpp_dout(dpp, 1) << "ERROR: failed to load account "
            << account_id << " for role " << r.name
            << ": " << cpp_strerror(ret) << dendl;
        return result_t::deny(-EPERM);
      }
    }

    // 把角色内联策略正文移入待应用的角色信息。
    for (auto& [name, policy] : role->get_info().perm_policy_map) {
      r.inline_policies.push_back(std::move(policy));
    }
    // 托管策略保留资源名，由角色身份后续解释。
    for (auto& arn : role->get_info().managed_policies.arns) {
      r.managed_policies.push_back(std::move(arn));
    }
  }

  // 外部账户通过远程身份工厂应用令牌中的权限信息。
  if (token.acct_type == TYPE_KEYSTONE || token.acct_type == TYPE_LDAP) {
    auto apl = remote_apl_factory->create_apl_remote(cct, s, get_acl_strategy(),
                                            get_creds_info(token));
    // 这里正文校验工厂接收会话密钥，与前面选择请求签名者分开。
    return result_t::grant(std::move(apl), completer_factory(token.secret_access_key));
  } else if (token.acct_type == TYPE_ROLE) {
    // 角色会话保留原用户、会话策略、声明和主体标签。
    t_attrs.user_id = std::move(token.user); // This is mostly needed to assign the owner of a bucket during its creation
    t_attrs.token_policy = std::move(token.policy);
    t_attrs.role_session_name = std::move(token.role_session);
    t_attrs.token_claims = std::move(token.token_claims);
    t_attrs.token_issued_at = std::move(token.issued_at);
    // 主体标签随会话移交，供后续策略条件使用。
    t_attrs.principal_tags = std::move(token.principal_tags);
    // 角色身份同时接收当前角色配置和令牌中的会话限制。
    auto apl = role_apl_factory->create_apl_role(cct, s, std::move(r),
                                                 std::move(t_attrs), is_impersonating);
    // 即使由系统用户代签，角色分支传给正文校验工厂的仍是会话密钥。
    return result_t::grant(std::move(apl), completer_factory(token.secret_access_key));
  } else { // This is for all local users of type TYPE_RGW|ROOT|NONE
    // 本地账户必须能从令牌确定具体用户。
    if (token.user.empty()) {
      ldpp_dout(dpp, 5) << "ERROR: got session token with empty user id" << dendl;
      return result_t::reject(-EPERM);
    }
    // load user info
    // 重新加载本地用户，不能仅依赖签发时保存的信息。
    auto user = driver->get_user(token.user);
    int ret = user->load_user(dpp, y);
    // 会话对应的本地用户已无法加载时明确拒绝认证。
    if (ret < 0) {
      ldpp_dout(dpp, 5) << "ERROR: failed reading user info: uid=" << token.user << dendl;
      return result_t::reject(-EPERM);
    }

    std::optional<RGWAccountInfo> account;
    std::vector<IAM::Policy> policies;
    // 重新加载账户和策略失败时返回 deny，是否继续尝试其他引擎由策略决定。
    ret = load_account_and_policies(dpp, y, driver, user->get_info(),
                                    user->get_attrs(), account, policies);
    if (ret < 0) {
      return result_t::deny(-EPERM);
    }

    string subuser;
    // 本地身份采用令牌权限掩码，并保留请求的访问密钥标识。
    auto apl = local_apl_factory->create_apl_local(
        cct, s, std::move(user), std::move(account), std::move(policies),
        subuser, token.perm_mask, std::string(_access_key_id), false /* is_impersonating */);
    // 返回身份与正文校验器，由策略层写入请求状态。
    return result_t::grant(std::move(apl), completer_factory(token.secret_access_key));
  }
}

// 判断匿名引擎能否参与认证，资源是否公开仍由权限阶段判定。
bool rgw::auth::s3::S3AnonymousEngine::is_applicable(
  const req_state* s
) const noexcept {
  AwsVersion version;
  AwsRoute route;
  // 复用签名识别结果，避免把已识别的签名请求当成匿名请求。
  std::tie(version, route) = discover_aws_flavour(s->info);

  /* If HTTP OPTIONS and no authentication provided using the
   * anonymous engine is applicable */
  // 预检只要求签名版本未知，这里不再限制凭据来源。
  if (s->op == OP_OPTIONS && version == AwsVersion::UNKNOWN) {
    return true;
  }

  // 其他请求还要求走查询串路径，未知格式的非空授权头不满足条件。
  return route == AwsRoute::QUERY_STRING && version == AwsVersion::UNKNOWN;
}
