// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <cerrno>
#include <array>
#include <concepts>
#include <optional>
#include <cstdlib>
#include <system_error>
#include <span>
#include <sstream>
#include <string_view>

#include <unistd.h>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/optional.hpp>
#include <boost/utility/in_place_factory.hpp>
#include <fmt/format.h>

#include "common/dout.h"
#include "include/scope_guard.h"
#include "common/XMLFormatter.h"
#include "common/Clock.h"
#include "common/armor.h"
#include "common/async/spawn_throttle.h"
#include "common/errno.h"
#include "common/mime.h"
#include "common/utf8.h"
#include "common/ceph_json.h"
#include "common/static_ptr.h"
#include "common/perf_counters_key.h"
#include "rgw_cksum.h"
#include "rgw_cksum_digest.h"
#include "rgw_common.h"
#include "common/split.h"
#include "rgw_tracer.h"

#include "rgw_zone.h"
#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_acl_swift.h"
#include "driver/rados/rgw_user.h"
#include "rgw_bucket.h"
#include "rgw_log.h"
#include "rgw_multi.h"
#include "rgw_multi_del.h"
#include "rgw_cors.h"
#include "rgw_cors_s3.h"
#include "rgw_rest_conn.h"
#include "rgw_rest_s3.h"
#include "rgw_tar.h"
#include "rgw_client_io.h"
#include "rgw_compression.h"
#include "rgw_role.h"
#include "rgw_tag_s3.h"
#include "rgw_crypt.h"
#include "rgw_perf_counters.h"
#include "rgw_process_env.h"
#include "rgw_notify_event_type.h"
#include "rgw_sal.h"
#include "rgw_torrent.h"
#include "rgw_cksum_pipe.h"
#include "rgw_lua_data_filter.h"
#include "rgw_lua.h"
#include "rgw_lua_request.h"
#include "rgw_iam_managed_policy.h"
#include "rgw_bucket_sync.h"
#include "rgw_bucket_logging.h"
#include "rgw_restore.h"
#include "rgw_restore_waiter.h"

#include "services/svc_zone.h"
#include "services/svc_quota.h"
#include "services/svc_sys_obj.h"

#include "cls/lock/cls_lock_client.h"
#include "cls/rgw/cls_rgw_client.h"


#include "include/ceph_assert.h"

#include "compressor/Compressor.h"

#ifdef WITH_ARROW_FLIGHT
#include "rgw_flight.h"
#include "rgw_flight_frontend.h"
#endif

#include "rgw_cuobj.h"

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/rgw_op.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace librados;
using ceph::crypto::MD5;
using boost::optional;
using boost::none;

using rgw::ARN;
using rgw::IAM::Effect;
using rgw::IAM::Policy;

// 此处分段命名空间常量未直接参与写入，上传元对象由会话接口定位。
static string mp_ns = RGW_OBJ_NS_MULTIPART;
// 此文件没有用影子命名空间常量拼接尾部对象名，布局由驱动决定。
static string shadow_ns = RGW_OBJ_NS_SHADOW;

// 转发批量上传中的建桶请求时要重新构造请求路径。
static void forward_req_info(const DoutPrefixProvider *dpp, CephContext *cct, req_info& info, const std::string& bucket_name);

// this probably should belong in the rgw_iam_policy_keywords, I'll get it to it
// at some point
// 已有对象标签只描述写入前的对象。
static constexpr auto S3_EXISTING_OBJTAG = "s3:ExistingObjectTag";
// 资源标签条件可能取自桶或具体对象。
static constexpr auto S3_RESOURCE_TAG = "s3:ResourceTag";
// 条件值里的变量引用也会触发标签读取。
static constexpr auto S3_RUNTIME_RESOURCE_VAL = "${s3:ResourceTag";

// try to parse the xml <Error> response body
// 从主区域的 XML 错误体提取协议错误信息，返回值表示是否识别错误节点。
bool parse_aws_s3_error(const std::string& input, rgw_err& err)
{
  RGWXMLParser parser;
  // 解析器初始化失败或文档不完整时不修改已有错误。
  if (!parser.init()) {
    return false;
  }
  if (!parser.parse(input.c_str(), input.length(), 1)) {
    return false;
  }
  // 必须找到错误节点，节点中的错误码和消息则分别按存在性填充。
  auto error = parser.find_first("Error");
  if (!error) {
    return false;
  }
  if (auto code = error->find_first("Code"); code) {
    err.err_code = code->get_data();
  }
  if (auto message = error->find_first("Message"); message) {
    err.message = message->get_data();
  }
  return true;
}

// try to parse the json error response body.
// 兼容嵌套错误对象和直接在根上返回字段的 JSON 响应。
static bool parse_json_error(const std::string& input, rgw_err& err)
{
  JSONParser parser;
  if (!parser.parse(input.c_str(), input.length())) {
    return false;
  }
  // 缺少外层错误节点时仍尝试读取顶层字段。
  JSONObj* error = parser.find_obj("Error");
  if (!error) {
    error = &parser;
  }
  // 两个字段独立可选，解析成功并不保证取得错误码。
  if (auto code = error->find_obj("Code"); code) {
    err.err_code = code->get_data();
  }
  if (auto message = error->find_obj("Message"); message) {
    err.message = message->get_data();
  }
  return true;
}

// parse the error response body. s3/iam/sts use xml, but the admin api
// uses json
// 根据首个非空白字符选择主区域错误体的解析方式。
static bool parse_error_response(const std::string& input, rgw_err& err)
{
  const auto pos = input.find_first_not_of(" \t\r\n");
  // 空响应没有可恢复的协议错误信息。
  if (pos == std::string::npos) {
    return false;
  }
  // 只尝试与起始符匹配的格式，未知格式留给状态码处理。
  switch (input[pos]) {
    case '<':
      return parse_aws_s3_error(input, err);
    case '{':
    case '[':
      return parse_json_error(input, err);
    default:
      return false;
  }
}

// 在非元数据主区域转发控制请求，调用方仍负责后续本地操作。
int rgw_forward_request_to_master(const DoutPrefixProvider* dpp,
                                  const rgw::SiteConfig& site,
                                  const rgw_owner& effective_owner,
                                  bufferlist* indata, JSONParser* jp,
                                  const req_info& req, rgw_err& err,
                                  optional_yield y)
{
  const auto& period = site.get_period();
  // 没有周期配置或本地就是元数据主区域时无需远程往返。
  if (!period) {
    return 0; // not multisite
  }
  if (site.is_meta_master()) {
    return 0; // don't need to forward metadata requests
  }
  const auto& pmap = period->period_map;
  // 先定位主区域组，再从其中定位主区域，任一映射缺失都不能转发。
  auto zg = pmap.zonegroups.find(pmap.master_zonegroup);
  if (zg == pmap.zonegroups.end()) {
    return -EINVAL;
  }
  auto z = zg->second.zones.find(zg->second.master_zone);
  if (z == zg->second.zones.end()) {
    return -EINVAL;
  }
  // 用本区域系统凭据建立连接，实际请求所有者另行传递。
  const RGWAccessKey& creds = site.get_zone_params().system_key;

  bufferlist data;
  // 没有请求体时用局部空缓冲满足转发接口。
  if (indata == nullptr) {
    // forward() needs an input bufferlist to set the content-length
    indata = &data;
  }

  // use the master zone's endpoints
  // 连接目标使用主区域端点，同时保留来源区域组身份。
  auto conn = RGWRESTConn{dpp->get_cct(), z->second.id, z->second.endpoints,
                          creds, site.get_zonegroup().id, zg->second.api_name};
  bufferlist outdata;
  // 控制请求最多接收一百二十八 KiB 的响应体。
  constexpr size_t max_response_size = 128 * 1024; // we expect a very small response
  auto result = conn.forward(dpp, effective_owner, req,
                             max_response_size, indata, &outdata, y);
  // 传输失败尚无可解释的 HTTP 状态，直接返回连接错误。
  if (!result) {
    return result.error();
  }
  err.http_ret = *result;
  // 错误体只补充协议细节，无法识别也不改变状态码映射。
  if (err.is_err() && outdata.length()) { // 4xx or 5xx
    std::ignore = parse_error_response(rgw_bl_str(outdata), err);
  }
  // 先返回主区域的失败状态，不能把错误体当成功结果解析。
  int ret = rgw_http_error_to_errno(err.http_ret);
  if (ret < 0) {
    return ret;
  }
  // 只有调用方要求读取成功响应时才强制解析 JSON。
  if (jp && !jp->parse(outdata)) {
    ldpp_dout(dpp, 0) << "failed parsing response from master zonegroup" << dendl;
    return -EINVAL;
  }
  return 0;
}

// 将范围头转换为逻辑字节闭区间，负起点留到获知对象大小时解释。
int RGWGetObj::parse_range(void)
{
  int r = -ERANGE;
  string rs(range_str);
  string ofs_str;
  string end_str;

  // 记录非法范围能否降级为整对象读取。
  ignore_invalid_range = s->cct->_conf->rgw_ignore_get_invalid_range;
  partial_content = false;

  size_t pos = rs.find("bytes=");
  // 未找到标准前缀时兼容单位大小写及周围空白。
  if (pos == string::npos) {
    pos = 0;
    while (isspace(rs[pos]))
      pos++;
    int end = pos;
    while (isalpha(rs[end]))
      end++;
    // 不识别的范围单位直接忽略，不进入非法字节区间的报错分支。
    if (strncasecmp(rs.c_str(), "bytes", end - pos) != 0)
      return 0;
    while (isspace(rs[end]))
      end++;
    if (rs[end] != '=')
      return 0;
    rs = rs.substr(end + 1);
  } else {
    rs = rs.substr(pos + 6); /* size of("bytes=")  */
  }
  // 缺少区间分隔符时进入范围错误处理。
  pos = rs.find('-');
  if (pos == string::npos)
    goto done;

  partial_content = true;

  ofs_str = rs.substr(0, pos);
  end_str = rs.substr(pos + 1);
  // 末端省略表示一直读取到对象末尾。
  if (end_str.length()) {
    end = atoll(end_str.c_str());
    if (end < 0)
      goto done;
  }

  if (ofs_str.length()) {
    ofs = atoll(ofs_str.c_str());
  } else { // RFC2616 suffix-byte-range-spec
    // 只给后缀长度时以负偏移表示从尾部倒数。
    ofs = -end;
    end = -1;
  }

  // 显式末端不能早于起点。
  if (end >= 0 && end < ofs)
    goto done;

  range_parsed = true;
  return 0;

done:
  // 忽略非法区间时恢复整对象边界并允许再次解析。
  if (ignore_invalid_range) {
    partial_content = false;
    ofs = 0;
    end = -1;
    range_parsed = false; // allow retry
    r = 0;
  }

  return r;
}

// 从二进制扩展属性还原 ACL，损坏时不能当作没有设置策略。
static int decode_policy(const DoutPrefixProvider *dpp,
                         CephContext *cct,
                         bufferlist& bl,
                         RGWAccessControlPolicy& policy)
{
  auto iter = bl.cbegin();
  try {
    policy.decode(iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
    return -EIO;
  }
  if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    ldpp_dout(dpp, 15) << __func__ << " Read AccessControlPolicy";
    rgw::s3::write_policy_xml(policy, *_dout);
    *_dout << dendl;
  }
  return 0;
}


// 从用户属性查找账户 ACL，让上层区分缺失和解码失败。
static int get_user_policy_from_attr(const DoutPrefixProvider *dpp,
                                     CephContext * const cct,
				     map<string, bufferlist>& attrs,
				     RGWAccessControlPolicy& policy    /* out */)
{
  auto i = attrs.find(RGW_ATTR_ACL);
  if (i == attrs.end()) {
    return -ENOENT;
  }
  return decode_policy(dpp, cct, i->second, policy);
}

/**
 * Get the AccessControlPolicy for an object off of disk.
 * policy: must point to a valid RGWACL, and will be filled upon return.
 * bucket: name of the bucket containing the object.
 * object: name of the object to get the ACL for.
 * Returns: 0 on success, -ERR# otherwise.
 */
// 读取桶 ACL，只有属性缺失才回退到桶所有者的默认授权。
int rgw_op_get_bucket_policy_from_attr(const DoutPrefixProvider *dpp, 
                                       CephContext *cct,
				       rgw::sal::Driver* driver,
				       const rgw_owner& bucket_owner,
				       map<string, bufferlist>& bucket_attrs,
				       RGWAccessControlPolicy& policy,
				       optional_yield y)
{
  map<string, bufferlist>::iterator aiter = bucket_attrs.find(RGW_ATTR_ACL);

  // 已有策略必须成功解码，不能静默扩大访问范围。
  if (aiter != bucket_attrs.end()) {
    int ret = decode_policy(dpp, cct, aiter->second, policy);
    if (ret < 0)
      return ret;
  } else {
    ldpp_dout(dpp, 0) << "WARNING: couldn't find acl header for bucket, generating default" << dendl;
    policy.create_default(bucket_owner, "");
  }
  return 0;
}

// 通过同一个对象读操作取得 ACL 和可选的存储类别。
static int get_obj_policy_from_attr(const DoutPrefixProvider *dpp, 
                                    CephContext *cct,
				    rgw::sal::Driver* driver,
				    const ACLOwner& bucket_owner,
				    RGWAccessControlPolicy& policy,
                                    string *storage_class,
				    rgw::sal::Object* obj,
                                    optional_yield y)
{
  bufferlist bl;
  int ret = 0;

  std::unique_ptr<rgw::sal::Object::ReadOp> rop = obj->get_read_op();

  // 先准备对象状态，避免将目标不存在误判为未设置 ACL。
  ret = rop->prepare(y, dpp);
  if (ret < 0) {
    return ret;
  }

  ret = rop->get_attr(dpp, RGW_ATTR_ACL, bl, y);
  if (ret >= 0) {
    ret = decode_policy(dpp, cct, bl, policy);
    if (ret < 0)
      return ret;
  // 对象存在但缺少授权属性时使用桶所有者创建默认策略。
  } else if (ret == -ENODATA) {
    /* object exists, but policy is broken */
    ldpp_dout(dpp, 0) << "WARNING: couldn't find acl header for object, generating default" << dendl;
    policy.create_default(bucket_owner.id, bucket_owner.display_name);
    ret = 0;
  }

  // 仅在调用方需要时查询存储类别，读取失败清空输出。
  if (storage_class) {
    bufferlist scbl;
    int r = rop->get_attr(dpp, RGW_ATTR_STORAGE_CLASS, scbl, y);
    if (r >= 0) {
      *storage_class = scbl.to_str();
    } else {
      storage_class->clear();
    }
  }

  return ret;
}

// 从属性恢复公开访问限制，缺失或解码异常时使用默认配置。
static PublicAccessBlockConfiguration
get_public_access_conf_from_attr(const map<string, bufferlist>& attrs)
{
  PublicAccessBlockConfiguration configuration;
  if (auto aiter = attrs.find(RGW_ATTR_PUBLIC_ACCESS);
      aiter != attrs.end()) {
    bufferlist::const_iterator iter{&aiter->second};
    try {
      configuration.decode(iter);
    } catch (const buffer::error&) {
      // reset to default
      configuration = PublicAccessBlockConfiguration{};
    }
  }
  return configuration;
}

// 将桶级和所属账户级的公开访问限制合并到当前请求。
static int read_public_access_conf(const DoutPrefixProvider *dpp,
                                   optional_yield y, rgw::sal::Driver* driver,
                                   const rgw_owner& bucket_owner,
                                   const std::map<std::string, bufferlist>& bucket_attrs,
                                   PublicAccessBlockConfiguration& config)
{
  auto bucket_config = get_public_access_conf_from_attr(bucket_attrs);

  const auto* account_id = std::get_if<rgw_account_id>(&bucket_owner);
  // 用户直接拥有的桶没有额外账户层配置。
  if (!account_id) {
    config = std::move(bucket_config);
    return 0;
  }

  // if the bucket owner is an account, check for account-level config
  RGWAccountInfo account_info;
  std::map<std::string, bufferlist> account_attrs;
  RGWObjVersionTracker objv; // ignored
  // 账户读取失败时不能仅靠桶配置放行。
  int r = driver->load_account_by_id(dpp, y, *account_id, account_info,
                                     account_attrs, objv);
  if (r < 0) {
    ldpp_dout(dpp, 1) << "ERROR: " << __func__ <<  " failed to load bucket "
        "owner's account=" << *account_id << " with " << cpp_strerror(r) << dendl;
    return r;
  }

  auto account_config = get_public_access_conf_from_attr(account_attrs);
  // 两个层级中任一启用的限制都要生效。
  config = config_union(bucket_config, account_config);
  return 0;
}

// 在取得桶授权信息之前检查暂停状态和桶名。
static int read_bucket_policy(const DoutPrefixProvider *dpp, 
                              rgw::sal::Driver* driver,
                              req_state *s,
                              RGWBucketInfo& bucket_info,
                              map<string, bufferlist>& bucket_attrs,
                              RGWAccessControlPolicy& policy,
                              rgw_bucket& bucket,
			      optional_yield y)
{
  // 普通身份不能借助桶 ACL 绕过暂停限制。
  if (!s->auth.identity->is_admin() && bucket_info.bucket_suspended()) {
    ldpp_dout(dpp, 0) << "NOTICE: bucket " << bucket_info.bucket.name
        << " is suspended" << dendl;
    return -ERR_BUCKET_SUSPENDED;
  }

  if (bucket.name.empty()) {
    return 0;
  }

  int ret = rgw_op_get_bucket_policy_from_attr(dpp, s->cct, driver, bucket_info.owner,
                                               bucket_attrs, policy, y);
  // 将底层缺失转换成桶级协议错误。
  if (ret == -ENOENT) {
    ret = -ERR_NO_SUCH_BUCKET;
  }

  return ret;
}

// 根据操作实际访问的资源选择对象或上传元对象来读取权限。
static int read_obj_policy(const DoutPrefixProvider *dpp, 
                           rgw::sal::Driver* driver,
                           req_state *s,
                           RGWBucketInfo& bucket_info,
                           map<string, bufferlist>& bucket_attrs,
                           RGWAccessControlPolicy& acl,
                           string *storage_class,
                           boost::optional<Policy>& policy,
                           rgw::sal::Bucket* bucket,
                           rgw::sal::Object* object,
                           optional_yield y,
                           bool copy_src=false)
{
  string upload_id;
  upload_id = s->info.args.get("uploadId");
  std::unique_ptr<rgw::sal::Object> mpobj;
  rgw_obj obj;

  // 非管理员不能通过直接访问对象绕开暂停桶检查。
  if (!s->auth.identity->is_admin() && bucket_info.bucket_suspended()) {
    ldpp_dout(dpp, 0) << "NOTICE: bucket " << bucket_info.bucket.name
        << " is suspended" << dendl;
    return -ERR_BUCKET_SUSPENDED;
  }

  // when getting policy info for copy-source obj, upload_id makes no sense.
  // 'copy_src' is used to make this function backward compatible.
  // 复制源仍要查源对象，不能误用目标上传会话的 ACL。
  if (!upload_id.empty() && !copy_src) {
    /* multipart upload */
    std::unique_ptr<rgw::sal::MultipartUpload> upload;
    upload = bucket->get_multipart_upload(object->get_name(), upload_id);
    mpobj = upload->get_meta_obj();
    // 上传元对象位于额外数据区，替换的只是本次检查使用的句柄。
    mpobj->set_in_extra_data(true);
    object = mpobj.get();
  }
  // 桶策略与对象 ACL 共同用于后面的权限判断。
  policy = get_iam_policy_from_attr(s->cct, bucket_attrs, s->bucket_tenant);

  int ret = get_obj_policy_from_attr(dpp, s->cct, driver, s->bucket_owner,
				     acl, storage_class, object, s->yield);
  // 找不到对象时还须判断是否允许调用者获知该名字不存在。
  if (ret == -ENOENT) {
    // the object doesn't exist, but we can't expose that information to clients
    // that don't have permission to list the bucket and learn that for
    // themselves. in that case, return -EACCES instead
    RGWAccessControlPolicy bucket_policy;
    ret = rgw_op_get_bucket_policy_from_attr(dpp, s->cct, driver, bucket_info.owner,
                                             bucket_attrs, bucket_policy, y);
    if (ret < 0) {
      return ret;
    }

    // 管理员可以直接获知对象缺失。
    if (s->auth.identity->is_admin()) {
      return -ENOENT;
    }

    // 将目标名作为前缀，让带前缀限制的列桶权限参与判断。
    s->env.emplace("s3:prefix", object->get_name());

    // 无列桶权限时隐藏对象是否存在，改报拒绝访问。
    if (verify_bucket_permission(dpp, s, bucket->get_key(), s->user_acl,
                                 bucket_policy, policy, s->iam_identity_policies,
                                 s->session_policies, rgw::IAM::s3ListBucket)) {
      return -ENOENT;
    } else {
      return -EACCES;
    }
  }

  return ret;
}

// try to read swift account acls from the owning user
// 为 Swift 请求补齐所有者账户的访问控制信息。
static int get_swift_owner_account_acl(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       rgw::sal::Driver* driver,
                                       const ACLOwner& owner,
                                       RGWAccessControlPolicy& policy)
{
  // only rgw_user owners support swift acls
  // 只有用户类型的所有者才可按用户标识读取属性。
  const rgw_user* uid = std::get_if<rgw_user>(&owner.id);
  if (uid == nullptr) {
    return 0;
  }
  if (uid->empty()) {
    return 0;
  }

  std::unique_ptr<rgw::sal::User> user = driver->get_user(*uid);
  int ret = user->read_attrs(dpp, y);
  if (!ret) {
    ret = get_user_policy_from_attr(dpp, dpp->get_cct(),
                                    user->get_attrs(), policy);
  }
  // 缺少策略时为所有者构造默认 ACL，其他读取错误仍需传播。
  if (-ENOENT == ret) {
    /* In already existing clusters users won't have ACL. In such case
     * assuming that only account owner has the rights seems to be
     * reasonable. That allows to have only one verification logic.
     * NOTE: there is small compatibility kludge for global, empty tenant:
     *  1. if we try to reach an existing bucket, its owner is considered
     *     as account owner.
     *  2. otherwise account owner is identity stored in s->owner. */
    policy.create_default(owner.id, owner.display_name);
    ret = 0;
  }
  return ret;
}

/**
 * Get the AccessControlPolicy for an user, bucket or object off of disk.
 * s: The req_state to draw information from.
 * only_bucket: If true, reads the user and bucket ACLs rather than the object ACL.
 * Returns: 0 on success, -ERR# otherwise.
 */
// 把桶定位、授权、跨区域路由与目标放置规则装入请求状态。
int rgw_build_bucket_policies(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, req_state* s, optional_yield y)
{
  int ret = 0;

  string bi = s->info.args.get(RGW_SYS_PARAM_PREFIX "bucket-instance");
  // 系统参数可指定桶实例，解析失败时不能退回同名桶。
  if (!bi.empty()) {
    // note: overwrites s->bucket_name, may include a tenant/
    ret = rgw_bucket_parse_bucket_instance(bi, &s->bucket_name, &s->bucket_instance_id, &s->bucket_instance_shard_id);
    if (ret < 0) {
      return ret;
    }
  }

  const RGWZoneGroup& zonegroup = s->penv.site->get_zonegroup();

  /* check if copy source is within the current domain */
  // 复制请求先探查源桶所属区域组，供目标不在本地时判断路由。
  if (!s->src_bucket_name.empty()) {
    std::unique_ptr<rgw::sal::Bucket> src_bucket;
    ret = driver->load_bucket(dpp, rgw_bucket(s->src_tenant_name,
                                              s->src_bucket_name),
                              &src_bucket, y);
    if (ret == 0) {
      s->local_source = zonegroup.equals(src_bucket->get_info().zonegroup);
    }
  }

  // ACLOwner for swift's s->user_acl. may be retargeted to s->bucket_owner
  const ACLOwner* acct_acl_user = &s->owner;

  if (!s->bucket_name.empty()) {
    s->bucket_exists = true;

    /* This is the only place that s->bucket is created.  It should never be
     * overwritten. */
    // 使用目标租户、桶名和实例载入当前桶。
    ret = driver->load_bucket(dpp, rgw_bucket(s->bucket_tenant, s->bucket_name,
                                              s->bucket_instance_id),
                              &s->bucket, y);
    if (ret < 0) {
      // 仅缺桶可进入特殊处理，其他存储错误原样返回。
      if (ret != -ENOENT) {
	string bucket_log;
	bucket_log = rgw_make_bucket_entry_name(s->bucket_tenant, s->bucket_name);
	ldpp_dout(dpp, 0) << "NOTICE: couldn't get bucket from bucket_name (name="
	  << bucket_log << ")" << dendl;
	return ret;
      }
      s->bucket_exists = false;
      // 预检请求即使没找到桶也可能由全局跨域配置应答。
      if (s->op_type == RGW_OP_OPTIONS_CORS) {
        ldpp_dout(dpp, 0) << "NOTICE: RGW_OP_OPTIONS_CORS shouldn't return -ERR_NO_SUCH_BUCKET in case we have a global CORS!" << dendl;
        return 0;
      }
      return -ERR_NO_SUCH_BUCKET;
    }
    // 把请求对象绑定到刚加载的桶，后续属性操作依赖此句柄。
    if (!rgw::sal::Object::empty(s->object.get())) {
      s->object->set_bucket(s->bucket.get());
    }
    
    // 缓存修改时间与属性，再从桶 ACL 确定授权主体。
    s->bucket_mtime = s->bucket->get_modification_time();
    s->bucket_attrs = s->bucket->get_attrs();
    ret = read_bucket_policy(dpp, driver, s, s->bucket->get_info(),
			     s->bucket->get_attrs(),
			     s->bucket_acl, s->bucket->get_key(), y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "failed to read bucket policy, err: "
          << cpp_strerror(ret) << dendl;
      return ret;
    }

    // Swift 账户权限改用实际桶所有者。
    s->bucket_owner = s->bucket_acl.get_owner();
    acct_acl_user = &s->bucket_owner;

    const std::string& bucket_zonegroup_id = s->bucket->get_info().zonegroup;

    /* the zonegroup that holds the bucket, which is where any redirect has to
     * point. using the local zonegroup here would send the client back to the
     * endpoint it just used, and clients that follow redirects would loop */
    // 查出桶所在区域组的名称和端点，为可能的重定向准备位置。
    const RGWZoneGroup* bucket_zonegroup = rgw::find_zonegroup_by_id(
        zonegroup, s->penv.site->get_period(), bucket_zonegroup_id);
    if (bucket_zonegroup) {
      s->zonegroup_endpoint = rgw::get_zonegroup_endpoint(*bucket_zonegroup);
      s->zonegroup_name = bucket_zonegroup->get_name();
    }

    if (!zonegroup.equals(bucket_zonegroup_id)) {
      ldpp_dout(dpp, 0) << "NOTICE: request for data in a different zonegroup ("
          << bucket_zonegroup_id << " != "
          << zonegroup.get_id() << ")" << dendl;
      /* we now need to make sure that the operation actually requires copy source, that is
       * it's a copy operation
       */
      // 主区域组系统请求和位置查询可留在本地。
      if (driver->get_zone()->get_zonegroup().is_master_zonegroup() && s->system_request) {
        /*If this is the master, don't redirect*/
      } else if (s->op_type == RGW_OP_GET_BUCKET_LOCATION ) {
        /* If op is get bucket location, don't redirect */
      // 跨区域复制只有本地源和明确目标键等条件同时满足才免于此处重定向。
      } else if (!s->local_source ||
          (s->op != OP_PUT && s->op != OP_COPY) ||
          rgw::sal::Object::empty(s->object.get())) {
        if (s->zonegroup_endpoint.empty()) {
          ldpp_dout(dpp, 0) << "NOTICE: no endpoint found for zonegroup "
              << bucket_zonegroup_id << ", responding without a redirect "
              "location" << dendl;
        }
        return -ERR_PERMANENT_REDIRECT;
      }
    }

    /* init dest placement */
    // 请求指定的存储类别优先，缺省字段继承桶的放置规则。
    s->dest_placement.storage_class = s->info.storage_class;
    s->dest_placement.inherit_from(s->bucket->get_placement_rule());

    // 在构造写入器前拒绝驱动不支持的放置组合。
    if (!driver->valid_placement(s->dest_placement)) {
      ldpp_dout(dpp, 0) << "NOTICE: invalid dest placement: " << s->dest_placement.to_str() << dendl;
      return -EINVAL;
    }

    // 取得有效公开访问限制，再读取对象归属控制。
    ret = read_public_access_conf(dpp, y, driver,
                                  s->bucket->get_owner(),
                                  s->bucket->get_attrs(),
                                  s->public_access_block);
    if (ret < 0) {
      return ret;
    }
    s->bucket_object_ownership = rgw::s3::get_object_ownership(s->bucket_attrs);
  }

  /* handle user ACL only for those APIs which support it */
  // Swift 已识别用户还要加载账户级授权。
  if (s->dialect == "swift" && !s->user->get_id().empty()) {
    ret = get_swift_owner_account_acl(dpp, y, driver, *acct_acl_user, s->user_acl);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "NOTICE: couldn't get user attrs for handling ACL "
          "(user_id=" << s->user->get_id() << ", ret=" << ret << ")" << dendl;
      return ret;
    }
  }

  try {
    // 解析桶策略供后续操作复用，异常时只给管理员保留修复入口。
    s->iam_policy = get_iam_policy_from_attr(s->cct, s->bucket_attrs, s->bucket_tenant);
  } catch (const std::exception& e) {
    ldpp_dout(dpp, 0) << "Error reading IAM Policy: " << e.what() << dendl;

    // This really shouldn't happen. We parse the policy when it's given to us,
    // so a parsing failure here means we broke backward compatibility. The only
    // sensible thing to do in this case is to deny access, because the policy
    // may have.
    //
    // However, the only way for an administrator to repair such a bucket is to
    // send a PutBucketPolicy or DeleteBucketPolicy request as an admin/system
    // user. We can allow such requests, because even if the policy denied
    // access, admin/system users override that error from verify_permission().
    if (!s->auth.identity->is_admin()) {
      ret = -EACCES;
    }
  }

  bool success = driver->get_zone()->get_redirect_endpoint(&s->redirect_zone_endpoint);
  if (success) {
    ldpp_dout(dpp, 20) << "redirect_zone_endpoint=" << s->redirect_zone_endpoint << dendl;
  }

  return ret;
}

/**
 * Get the AccessControlPolicy for a bucket or object off of disk.
 * s: The req_state to draw information from.
 * only_bucket: If true, reads the bucket ACL rather than the object ACL.
 * Returns: 0 on success, -ERR# otherwise.
 */
// 仅对存在目标键的请求建立对象级权限上下文。
int rgw_build_object_policies(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
			      req_state *s, bool prefetch_data, optional_yield y)
{
  if (rgw::sal::Object::empty(s->object)) {
    return 0;
  }
  // 缺桶时无法读取目标对象的策略。
  if (!s->bucket_exists) {
    return -ERR_NO_SUCH_BUCKET;
  }

  // 启用原子状态检查，是否预取正文由具体操作决定。
  s->object->set_atomic(true);
  if (prefetch_data) {
    s->object->set_prefetch_data();
  }

  return read_obj_policy(dpp, driver, s, s->bucket->get_info(), s->bucket_attrs,
                         s->object_acl, nullptr, s->iam_policy, s->bucket.get(),
                         s->object.get(), y);
}

// 从共享授权环境撤销复制源引入的标签条件。
static int rgw_iam_remove_objtags(const DoutPrefixProvider *dpp, req_state* s, rgw::sal::Object* object, bool has_existing_obj_tag, bool has_resource_tag) {
  object->set_atomic(true);
  // 读取标签原值以便按键和值精确筛选环境项。
  int op_ret = object->get_obj_attrs(s->yield, dpp);
  if (op_ret < 0)
    return op_ret;
  rgw::sal::Attrs attrs = object->get_attrs();
  auto tags = attrs.find(RGW_ATTR_TAGS);
  if (tags != attrs.end()) {
    RGWObjTags tagset;
    try {
      auto bliter = tags->second.cbegin();
      tagset.decode(bliter);
    } catch (buffer::error& err) {
      ldpp_dout(s, 0) << "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
      return -EIO;
    }
    // 每个标签可能同时进入两类条件，分别查找和删除。
    for (auto& tag: tagset.get_tags()) {
      if (has_existing_obj_tag) {
        vector<std::unordered_multimap<string, string>::iterator> iters;
        string key = "s3:ExistingObjectTag/" + tag.first;
        // 同名条件可有多个值，先收集匹配迭代器再擦除。
        auto result = s->env.equal_range(key);
        for (auto& it = result.first; it != result.second; ++it)
        {
          if (tag.second == it->second) {
            iters.emplace_back(it);
          }
        }
        for (auto& it : iters) {
          s->env.erase(it);
        }
      }//end if has_existing_obj_tag
      // 资源标签使用另一组键，不能只清理已有对象标签。
      if (has_resource_tag) {
        vector<std::unordered_multimap<string, string>::iterator> iters;
        string key = "s3:ResourceTag/" + tag.first;
        auto result = s->env.equal_range(key);
        for (auto& it = result.first; it != result.second; ++it)
        {
          if (tag.second == it->second) {
            iters.emplace_back(it);
          }
        }
        for (auto& it : iters) {
          s->env.erase(it);
        }
      }//end if has_resource_tag
    }
  }
  return 0;
}

// 忽略空条件键，同名条件允许保留多个值。
void rgw_add_to_iam_environment(rgw::IAM::Environment& e, std::string_view key, std::string_view val){
  // This variant just adds non empty key pairs to IAM env., values can be empty
  // in certain cases like tagging
  if (!key.empty())
    e.emplace(key,val);
}

// 将序列化标签还原到请求并按策略需要填入条件环境。
static int rgw_iam_add_tags_from_bl(req_state* s, bufferlist& bl, bool has_existing_obj_tag=false, bool has_resource_tag=false){
  RGWObjTags& tagset = s->tagset;
  try {
    auto bliter = bl.cbegin();
    tagset.decode(bliter);
  } catch (buffer::error& err) {
    ldpp_dout(s, 0) << "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
    return -EIO;
  }

  // 两种标签条件可以同时出现，分别判断是否添加。
  for (const auto& tag: tagset.get_tags()){
    if (has_existing_obj_tag)
      rgw_add_to_iam_environment(s->env, "s3:ExistingObjectTag/" + tag.first, tag.second);
    if (has_resource_tag)
      rgw_add_to_iam_environment(s->env, "s3:ResourceTag/" + tag.first, tag.second);
  }
  return 0;
}

// 从指定对象读取标签，供复制源等独立资源鉴权。
static int rgw_iam_add_objtags(const DoutPrefixProvider *dpp, req_state* s, rgw::sal::Object* object, bool has_existing_obj_tag, bool has_resource_tag) {
  object->set_atomic(true);
  int op_ret = object->get_obj_attrs(s->yield, dpp);
  if (op_ret < 0)
    return op_ret;
  rgw::sal::Attrs attrs = object->get_attrs();
  auto tags = attrs.find(RGW_ATTR_TAGS);
  // 没有标签属性时无需构造条件条目。
  if (tags != attrs.end()){
    return rgw_iam_add_tags_from_bl(s, tags->second, has_existing_obj_tag, has_resource_tag);
  }
  return 0;
}

// 对请求目标使用克隆句柄读取标签，避免改变原对象的版本选择。
static int rgw_iam_add_objtags(const DoutPrefixProvider *dpp, req_state* s, bool has_existing_obj_tag, bool has_resource_tag) {
  if (!rgw::sal::Object::empty(s->object.get())) {
    // get_obj_attrs() sets the resolved version as the instance. read the
    // tags through a clone so s->object keeps the instance from the request
    auto obj = s->object->clone();
    return rgw_iam_add_objtags(dpp, s, obj.get(), has_existing_obj_tag, has_resource_tag);
  }
  return 0;
}

// 读取桶标签时只加入资源标签条件。
static int rgw_iam_add_buckettags(const DoutPrefixProvider *dpp, req_state* s, rgw::sal::Bucket* bucket) {
  rgw::sal::Attrs attrs = bucket->get_attrs();
  auto tags = attrs.find(RGW_ATTR_TAGS);
  if (tags != attrs.end()) {
    return rgw_iam_add_tags_from_bl(s, tags->second, false, true);
  }
  return 0;
}

// 默认从请求绑定的目标桶提取标签。
int rgw_iam_add_buckettags(const DoutPrefixProvider *dpp, req_state* s) {
  return rgw_iam_add_buckettags(dpp, s, s->bucket.get());
}

// 将存在的服务端加密头映射为策略条件。
static void rgw_iam_add_crypt_attrs(rgw::IAM::Environment& e,
                                    const meta_map_t& attrs)
{
  constexpr auto encrypt_attr = "x-amz-server-side-encryption";
  constexpr auto s3_encrypt_attr = "s3:x-amz-server-side-encryption";
  if (auto h = attrs.find(encrypt_attr); h != attrs.end()) {
    rgw_add_to_iam_environment(e, s3_encrypt_attr, h->second);
  }

  constexpr auto customer_algo_attr = "x-amz-server-side-encryption-customer-algorithm";
  constexpr auto s3_customer_algo_attr = "s3:x-amz-server-side-encryption-customer-algorithm";
  // 客户提供密钥的模式只加入算法名称。
  if (auto h = attrs.find(customer_algo_attr); h != attrs.end()) {
    rgw_add_to_iam_environment(e, s3_customer_algo_attr, h->second);
  }

  constexpr auto kms_attr = "x-amz-server-side-encryption-aws-kms-key-id";
  constexpr auto s3_kms_attr = "s3:x-amz-server-side-encryption-aws-kms-key-id";
  // 密钥管理服务的密钥标识使用独立条件键。
  if (auto h = attrs.find(kms_attr); h != attrs.end()) {
    rgw_add_to_iam_environment(e, s3_kms_attr, h->second);
  }
}

// 汇总三类策略对两类标签的依赖，避免无条件读取对象属性。
static std::tuple<bool, bool> rgw_check_policy_condition(const DoutPrefixProvider *dpp,
                                                          boost::optional<rgw::IAM::Policy> iam_policy,
                                                          boost::optional<vector<rgw::IAM::Policy>> identity_policies,
                                                          boost::optional<vector<rgw::IAM::Policy>> session_policies,
                                                          bool check_obj_exist_tag=true) {
  bool has_existing_obj_tag = false, has_resource_tag = false;
  bool iam_policy_s3_exist_tag = false, iam_policy_s3_resource_tag = false;
  if (iam_policy) {
    // 桶级检查可以关闭对已有对象标签的探测。
    if (check_obj_exist_tag) {
      iam_policy_s3_exist_tag = iam_policy->has_partial_conditional(S3_EXISTING_OBJTAG);
    }
    // 资源标签既可作为条件键，也可嵌在条件值里。
    iam_policy_s3_resource_tag = iam_policy->has_partial_conditional(S3_RESOURCE_TAG) || iam_policy->has_partial_conditional_value(S3_RUNTIME_RESOURCE_VAL);
  }

  bool identity_policy_s3_exist_tag = false, identity_policy_s3_resource_tag = false;
  if (identity_policies) {
    // 遍历身份策略直到两种标签需求都已确定。
    for (auto& identity_policy : identity_policies.get()) {
      if (check_obj_exist_tag) {
        if (identity_policy.has_partial_conditional(S3_EXISTING_OBJTAG))
          identity_policy_s3_exist_tag = true;
      }
      if (identity_policy.has_partial_conditional(S3_RESOURCE_TAG) || identity_policy.has_partial_conditional_value(S3_RUNTIME_RESOURCE_VAL))
        identity_policy_s3_resource_tag = true;
      if (identity_policy_s3_exist_tag && identity_policy_s3_resource_tag) // check all policies till both are set to true
        break;
    }
  }

  bool session_policy_s3_exist_tag = false, session_policy_s3_resource_flag = false;
  if (session_policies) {
    // 会话策略也能单独引入标签依赖。
    for (auto& session_policy : session_policies.get()) {
      if (check_obj_exist_tag) {
        if (session_policy.has_partial_conditional(S3_EXISTING_OBJTAG))
          session_policy_s3_exist_tag = true;
      }
      if (session_policy.has_partial_conditional(S3_RESOURCE_TAG) || session_policy.has_partial_conditional_value(S3_RUNTIME_RESOURCE_VAL))
        session_policy_s3_resource_flag = true;
      if (session_policy_s3_exist_tag && session_policy_s3_resource_flag)
        break;
    }
  }

  // 任一策略引用就要准备对应条件，返回顺序为已有对象标签、资源标签。
  has_existing_obj_tag = iam_policy_s3_exist_tag || identity_policy_s3_exist_tag || session_policy_s3_exist_tag;
  has_resource_tag = iam_policy_s3_resource_tag || identity_policy_s3_resource_tag || session_policy_s3_resource_flag;
  return make_tuple(has_existing_obj_tag, has_resource_tag);
}

// 使用当前请求的桶、身份和会话策略判断标签需求。
std::tuple<bool, bool> rgw_check_policy_condition(const DoutPrefixProvider *dpp, req_state* s, bool check_obj_exist_tag) {
  return rgw_check_policy_condition(dpp, s->iam_policy, s->iam_identity_policies, s->session_policies, check_obj_exist_tag);
}

// 将显式 ACL 授权头转换为写入策略可匹配的条件。
static void rgw_add_grant_to_iam_environment(rgw::IAM::Environment& e, req_state *s){

  using header_pair_t = std::pair <const char*, const char*>;
  static const std::initializer_list <header_pair_t> acl_header_conditionals {
    {"HTTP_X_AMZ_GRANT_READ", "s3:x-amz-grant-read"},
    {"HTTP_X_AMZ_GRANT_WRITE", "s3:x-amz-grant-write"},
    {"HTTP_X_AMZ_GRANT_READ_ACP", "s3:x-amz-grant-read-acp"},
    {"HTTP_X_AMZ_GRANT_WRITE_ACP", "s3:x-amz-grant-write-acp"},
    {"HTTP_X_AMZ_GRANT_FULL_CONTROL", "s3:x-amz-grant-full-control"}
  };

  // 没有授权头就跳过映射，避免为缺省授权制造条件值。
  if (s->has_acl_header){
    for (const auto& c: acl_header_conditionals){
      auto hdr = s->info.env->get(c.first);
      if(hdr) {
        e.emplace(c.second, hdr);
      }
    }
  }
}

// 在操作补充资源条件前构造请求共有的身份和传输条件。
void rgw_build_iam_environment(req_state* s)
{
  const auto& m = s->info.env->get_map();
  // 两种时间表示来自同一次时钟采样。
  auto t = ceph::real_clock::now();
  s->env.emplace("aws:CurrentTime", ceph::to_iso_8601(t));
  s->env.emplace("aws:EpochTime", std::to_string(ceph::real_clock::to_time_t(t)));
  // TODO: This is fine for now, but once we have STS we'll need to
  // look and see. Also this won't work with the IdentityApplier
  // model, since we need to know the actual credential.
  s->env.emplace("aws:PrincipalType", "User");

  auto i = m.find("HTTP_REFERER");
  if (i != m.end()) {
    s->env.emplace("aws:Referer", i->second);
  }

  // 仅在传输判定为安全时加入安全传输条件。
  if (rgw_transport_is_secure(s->cct, *s->info.env)) {
    s->env.emplace("aws:SecureTransport", "true");
  }

  const auto remote_addr_param = s->cct->_conf->rgw_remote_addr_param;
  // 优先使用配置指定的来源字段，否则读取直接对端。
  if (remote_addr_param.length()) {
    i = m.find(remote_addr_param);
  } else {
    i = m.find("REMOTE_ADDR");
  }
  if (i != m.end()) {
    const string* ip = &(i->second);
    string temp;
    // 转发地址列表只取首个逗号之前的地址。
    if (remote_addr_param == "HTTP_X_FORWARDED_FOR") {
      const auto comma = ip->find(',');
      if (comma != string::npos) {
	temp.assign(*ip, 0, comma);
	ip = &temp;
      }
    }
    s->env.emplace("aws:SourceIp", *ip);
  }

  i = m.find("HTTP_USER_AGENT"); {
  if (i != m.end())
    s->env.emplace("aws:UserAgent", i->second);
  }

  // 用户名与已认证的子用户身份分别提供给策略。
  if (s->user) {
    // What to do about aws::userid? One can have multiple access
    // keys so that isn't really suitable. Do we have a durable
    // identifier that can persist through name changes?
    s->env.emplace("aws:username", s->user->get_id().id);
  }

  if (s->auth.identity) {
    s->env.emplace("rgw:subuser", s->auth.identity->get_subuser().c_str());
  }

  // 安全令牌头是否存在决定会话认证条件的布尔文本。
  i = m.find("HTTP_X_AMZ_SECURITY_TOKEN");
  if (i != m.end()) {
    s->env.emplace("sts:authentication", "true");
  } else {
    s->env.emplace("sts:authentication", "false");
  }
}

// 读取复制状态时按对象修改时间核对同步进度，按需回写已完成标志。
void handle_replication_status_header(
    const DoutPrefixProvider *dpp, optional_yield y,
    rgw::sal::Attrs& attrs,
    req_state* s,
    const ceph::real_time &obj_mtime) {
  auto attr_iter = attrs.find(RGW_ATTR_OBJ_REPLICATION_STATUS);
  // 只复查仍为待复制的对象，避免每次读取都改写属性。
  if (attr_iter != attrs.end() && attr_iter->second.to_str() == "PENDING") {
    if (s->object->is_sync_completed(dpp, y, obj_mtime)) {
      s->object->set_atomic(true);
      rgw::sal::Attrs setattrs, rmattrs;
      bufferlist bl;
      bl.append("COMPLETED");
      setattrs[RGW_ATTR_OBJ_REPLICATION_STATUS] = bl;
      // 临时启用原子检查更新状态，写入返回后立即关闭该标志。
      int ret = s->object->set_obj_attrs(dpp, &setattrs, &rmattrs, y, 0);
      s->object->set_atomic(false);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to set object replication status to COMPLETED ret=" << ret << dendl;
        return;
      }

      ldpp_dout(dpp, 20) << *s->object << " has amz-replication-status header set to COMPLETED" << dendl;

      // 持久化成功才同步本次响应使用的属性副本。
      attrs[RGW_ATTR_OBJ_REPLICATION_STATUS] = std::move(bl); // update the attrs so that the status is reflected in the response
    }
  }
}

/*
 * GET on CloudTiered objects either it will synced to other zones.
 * In all other cases, it will try to fetch the object from remote cloud endpoint.
 *
 * @return:
 * Note - return status may differ based on whether it is RESTORE op or
 *        READTHROUGH/GET op.
 *        for e.g, ERR_INVALID_OBJECT_STATE is sent for non cloud-transitioned
 *        incase of restore op and ERR_REQUEST_TIMEOUT is applicable only for
 *        read-through etc.
 *  `<0` :  failed to process; s->err.message & op_ret set accrodingly
 *  `0`  :  restore request initiated
 *  `1`  :  restore is already in progress
 *  `2`  :  already restored
 */
// 在毫秒预算内优先等待本地恢复通知，定期回读存储以发现其他实例的进度。
static int wait_for_restore_completion(req_state* s, const DoutPrefixProvider *dpp,
                                        int64_t timeout_ms,
                                        std::shared_ptr<rgw::restore::RestoreWaiter> waiter = nullptr,
                                        std::shared_ptr<rgw::restore::RestoreWaiterRegistry> registry = nullptr,
                                        optional_yield y = null_yield)
{
  // 超时预算不可用或没有等待设施时不进入等待循环。
  if (timeout_ms <= 0 || (!waiter && !registry)) {
    ldpp_dout(dpp, 5) << "restore is still in progress, please check restore status and retry" << dendl;
    s->err.message = "restore is still in progress";
    return -ERR_REQUEST_TIMEOUT;
  }

  // If waiter not provided, register one now (for RestoreAlreadyInProgress case)
  std::unique_ptr<rgw::restore::WaiterGuard> guard;
  // 没有预注册的等待者时按桶键和对象键加入现有恢复等待。
  if (!waiter) {
    waiter = registry->register_waiter(
      s->bucket->get_key(),
      s->object->get_key()
    );
    if (!waiter) {
      ldpp_dout(dpp, 5) << "restore waiter unavailable, returning timeout" << dendl;
      s->err.message = "restore is still in progress";
      return -ERR_REQUEST_TIMEOUT;
    }
    // 本次注册的等待者随局部守卫退出而注销，外部传入的等待者由外层管理。
    guard = std::make_unique<rgw::restore::WaiterGuard>(
      registry,
      waiter
    );
  }

  const auto start_time = ceph::real_clock::now();
  constexpr int64_t poll_interval_ms = 200;  // Poll RADOS every 200ms for cross-instance restores
  int64_t remaining_ms = timeout_ms;

  auto elapsed_ms = [start_time]() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
      ceph::real_clock::now() - start_time).count();
  };

  // 单轮等待不超过剩余时间，轮询和读取开销也计入总预算。
  while (remaining_ms > 0) {
    // Try waiting on condition variable for notification
    const int64_t wait_time_ms = (poll_interval_ms < remaining_ms) ? poll_interval_ms : remaining_ms;

    const bool notified = waiter->wait_for(std::chrono::milliseconds(wait_time_ms), y);

    if (notified) {
      // Got notification from restore processor
      // 收到通知后按获取语义读取失败标志及结果，缺少具体错误时按读写错误返回。
      if (waiter->failed.load(std::memory_order_acquire)) {
        const int result = waiter->result.load(std::memory_order_acquire);
        ldpp_dout(dpp, 0) << "Restore failed after " << elapsed_ms() << "ms (notified)" << dendl;
        s->err.message = "restore operation failed";
        return result < 0 ? result : -EIO;
      }
      ldpp_dout(dpp, 10) << "Restore completed successfully in " << elapsed_ms() << "ms (notified)" << dendl;
      return static_cast<int>(rgw::sal::RGWRestoreStatus::CloudRestored);
    }

    // No notification - poll RADOS to check status (for cross-instance restores)
    // Invalidate cache to force fresh read from RADOS
    // 本地未收到通知时先失效缓存，避免重复看到旧的恢复状态。
    s->object->invalidate();
    int ret = s->object->get_obj_attrs(y, dpp);
    // 暂时读不到属性时扣除已经耗费的时间，在剩余预算内重新等待。
    if (ret < 0) {
      ldpp_dout(dpp, 5) << "Failed to read object attrs during restore wait: " << ret << dendl;
      // Continue waiting - transient error
      remaining_ms = timeout_ms - elapsed_ms();
      continue;
    }

    const rgw::sal::Attrs& attrs = s->object->get_attrs();
    auto attr_iter = attrs.find(RGW_ATTR_RESTORE_STATUS);
    if (attr_iter != attrs.end()) {
      rgw::sal::RGWRestoreStatus restore_status;
      auto iter = attr_iter->second.cbegin();
      decode(restore_status, iter);

      // 轮询只有读到明确的完成或失败状态才提前结束。
      if (restore_status == rgw::sal::RGWRestoreStatus::CloudRestored) {
        ldpp_dout(dpp, 10) << "Restore completed successfully in " << elapsed_ms() << "ms (polled)" << dendl;
        return static_cast<int>(rgw::sal::RGWRestoreStatus::CloudRestored);
      }
      if (restore_status == rgw::sal::RGWRestoreStatus::RestoreFailed) {
        ldpp_dout(dpp, 0) << "Restore failed after " << elapsed_ms() << "ms (polled)" << dendl;
        s->err.message = "restore operation failed";
        return -EIO;
      }
      // else RestoreAlreadyInProgress - continue waiting
    }

    // Update remaining time based on actual elapsed time
    // 用真实耗时重算剩余毫秒数，避免把轮询耗时排除在超时预算之外。
    remaining_ms = timeout_ms - elapsed_ms();
  }

  // Timeout reached
  ldpp_dout(dpp, 5) << "Restore timeout after " << elapsed_ms() << "ms, still in progress" << dendl;
  // 等待超时只结束本次请求，后台恢复仍可能继续。
  s->err.message = "restore is still in progress";
  return -ERR_REQUEST_TIMEOUT;
}

// 根据布局和恢复状态决定直接读取、等待现有任务或发起云端恢复。
int handle_cloudtier_obj(req_state* s, const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
                         rgw::sal::Attrs& attrs, bool sync_cloudtiered, std::optional<uint64_t> days,
                         bool read_through, optional_yield y)
{
  int op_ret = 0;
  ldpp_dout(dpp, 20) << "reached handle cloud tier " << dendl;
  rgw::restore::Restore* restore_handle = driver ? driver->get_rgwrestore() : nullptr;
  auto waiter_registry = restore_handle ? restore_handle->get_waiter_registry() : nullptr;
  auto attr_iter = attrs.find(RGW_ATTR_MANIFEST);
  // 缺少云布局时普通读取和显式恢复采用不同返回值。
  if (attr_iter == attrs.end()) {
    if (!read_through) {
      op_ret = -ERR_INVALID_OBJECT_STATE;
      s->err.message = "only cloud tier object can be restored";
      return op_ret;
    } else { //ignore for read-through
      return 0;
    }
  }
  RGWObjManifest m;
  try { 
    decode(m, attr_iter->second);
    // 非云端清单无需读穿，显式要求恢复则报告对象状态不符。
    if (!m.is_tier_type_s3()) {
      ldpp_dout(dpp, 20) << "not a cloud tier object " <<  s->object->get_key().name << dendl;
      if (!read_through) {
        op_ret = -ERR_INVALID_OBJECT_STATE;
        s->err.message = "only cloud tier object can be restored";
        return op_ret;
      } else { //ignore for read-through
        return 0;
      }
    }
    RGWObjTier tier_config;
    m.get_tier_config(&tier_config);
    // 同步云分层描述时直接带回类型和配置，不启动本地恢复。
    if (sync_cloudtiered) {
      bufferlist t, t_tier;
      t.append(m.get_tier_type());
      attrs[RGW_ATTR_CLOUD_TIER_TYPE] = t;
      encode(tier_config, t_tier);
      attrs[RGW_ATTR_CLOUD_TIER_CONFIG] = t_tier;
      return op_ret;
    }
    attr_iter = attrs.find(RGW_ATTR_RESTORE_STATUS);
    rgw::sal::RGWRestoreStatus restore_status = rgw::sal::RGWRestoreStatus::None;
    if (attr_iter != attrs.end()) {
      bufferlist bl = attr_iter->second;
      auto iter = bl.cbegin();
      decode(restore_status, iter);
    }

    // Non-versioned bucket: only the implicit version exists. Versionless
    // requests on versioned buckets need no handling here; s->object
    // already carries the OLH-resolved current version from the head read.
    // 非版本桶只接受空版本语义，不能用任意版本号发起恢复。
    if (!s->bucket->versioned() && s->object->have_instance()) {
      if (!s->object->get_key().have_null_instance()) {
        s->err.message = "versionId is not allowed for a non-versioned bucket";
        return -ERR_INVALID_REQUEST;
      }
      s->object->set_instance("");
    }

    // 已在恢复时复用当前任务，显式请求直接返回进行中状态。
    if (restore_status == rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress) {
      if (read_through) {
        // For glacier tier, fail immediately as restores can take hours/days
        // 归档层恢复可能远超请求时限，读穿不在此等待。
        int64_t timeout_ms = (tier_config.tier_placement.tier_type == "cloud-s3-glacier")
          ? 0 : s->cct->_conf.get_val<int64_t>("rgw_read_through_timeout_ms");
        return wait_for_restore_completion(s, dpp, timeout_ms, nullptr, waiter_registry, y);
      } else {
       	// for restore-op, corresponds to RESTORE_ALREADY_IN_PROGRESS
        return static_cast<int>(rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress);
      } 
    } else if (restore_status == rgw::sal::RGWRestoreStatus::CloudRestored) {
      // corresponds to CLOUD_RESTORED
      // 显式恢复已恢复对象时尝试调整临时副本的过期日期。
      if (!read_through) { //update expiry date iff its temp restored copy
        op_ret = driver->get_rgwrestore()->update_cloud_restore_exp_date(s->bucket.get(),
                                              		      s->object.get(), days, dpp, y);

        if (op_ret < 0) {
	        ldpp_dout(dpp, 20) << "Updating expiry-date of restored object " << s->object->get_key() << " failed - " << op_ret << dendl;
          s->err.message = "failed to update expiry-date of the restored object";
          return op_ret;
        }
      }
      return static_cast<int>(rgw::sal::RGWRestoreStatus::CloudRestored);
    } else { // first time restore or previous restore failed.
      // Restore the object.
      std::unique_ptr<rgw::sal::PlacementTier> tier;
      rgw_placement_rule target_placement;
      target_placement.inherit_from(s->bucket->get_placement_rule());
      auto attr_iter = attrs.find(RGW_ATTR_STORAGE_CLASS);
      if (attr_iter != attrs.end()) {
        target_placement.storage_class = attr_iter->second.to_str();
      }
      // 由存储类别和放置配置取得实际分层目标。
      op_ret = driver->get_zone()->get_zonegroup().get_placement_tier(target_placement, &tier);
      if (op_ret < 0) {
	ldpp_dout(dpp, -1) << "failed to fetch tier placement handle, ret = " << op_ret << dendl;
        return op_ret;
      } else {
        ldpp_dout(dpp, 20) << "getting tier placement handle cloud tier for " <<
                         " storage class " << target_placement.storage_class << dendl;
      }

      if (!tier->is_tier_type_s3()) {
        ldpp_dout(dpp, -1) << "ERROR: not s3 tier type - " << tier->get_tier_type() <<
                       " for storage class " << target_placement.storage_class << dendl;
        s->err.message = "failed to restore object";
        return -EINVAL;
      }

      if (read_through) {
        // 只有分层目标允许读穿才可由读取请求触发恢复。
        if (tier->allow_read_through()) {
          days = tier->get_read_through_restore_days();
        } else { //read-through is not enabled
          op_ret = -ERR_INVALID_OBJECT_STATE;
          s->err.message = "Read through is not enabled for this config";
          return op_ret;
        }
      }

      // For read-through, register waiter BEFORE initiating restore
      std::shared_ptr<rgw::restore::RestoreWaiter> waiter;
      std::unique_ptr<rgw::restore::WaiterGuard> guard;

      // 先注册等待者再启动恢复，避免快速完成的通知无人接收。
      if (read_through && waiter_registry) {
        // For glacier tier, fail immediately as restores can take hours/days
        int64_t timeout_ms = (tier->get_tier_type() == "cloud-s3-glacier")
          ? 0 : s->cct->_conf.get_val<int64_t>("rgw_read_through_timeout_ms");
        if (timeout_ms > 0) {
          waiter = waiter_registry->register_waiter(
            s->bucket->get_key(),
            s->object->get_key()
          );
          guard = std::make_unique<rgw::restore::WaiterGuard>(
            waiter_registry,
            waiter
          );
        }
      }

      // 把恢复任务交给驱动，提交成功后读穿请求仍需等数据就绪。
      op_ret = driver->get_rgwrestore()->restore_obj_from_cloud(s->bucket.get(),
		      s->object.get(), tier.get(), days, dpp, y);

      if (op_ret < 0) {
	ldpp_dout(dpp, 0) << "Restore of object " << s->object->get_key() << " failed" << op_ret << dendl;
        s->err.message = "failed to restore object";
        return op_ret;
      }

      ldpp_dout(dpp, 20) << "Restore of object " << s->object->get_key() << " initiated" << dendl;

      if (read_through) {
        // For glacier tier, fail immediately as restores can take hours/days
        int64_t timeout_ms = (tier->get_tier_type() == "cloud-s3-glacier")
          ? 0 : s->cct->_conf.get_val<int64_t>("rgw_read_through_timeout_ms");
        // 将任务启动时注册的等待者传给等待循环，避免重复注册。
        return wait_for_restore_completion(s, dpp, timeout_ms, waiter, waiter_registry, y);
      }
      return op_ret;
    }
  } catch (const buffer::end_of_buffer&) {
    //empty manifest; it's not cloud-tiered
    if (!read_through) {
      op_ret = -ERR_INVALID_OBJECT_STATE;
      s->err.message = "only cloud tier object can be restored";
    }
  } catch (const std::exception& e) {
  }
  return op_ret;
}

// 在具体操作收取正文前按请求需要发出继续传输响应并输出桶信息。
void rgw_bucket_object_pre_exec(req_state *s)
{
  if (s->expect_cont)
    dump_continue(s);

  dump_bucket_from_state(s);
}

// 按读取用途、版本和对象锁状态确定需要的权限。
int RGWGetObj::verify_permission(optional_yield y)
{
  s->object->set_atomic(true);

  // 仅在预计会消费完整正文时提示预取。
  if (prefetch_data()) {
    s->object->set_prefetch_data();
  }

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  // for system requests, assume replication context and validate replication permissions.
  // non-impersonated or standard system requests will be handled in rgw_process_authenticated().
  const bool is_replication_request = s->system_request;

  // 对象锁开启后分别检查保留期和法律保留信息的读取权限。
  if (s->bucket->get_info().obj_lock_enabled()) {
    get_retention = verify_object_permission(this, s, rgw::IAM::s3GetObjectRetention);
    if (is_replication_request && !get_retention) {
      s->err.message = "missing s3:GetObjectRetention permission";
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;

      return -EACCES;
    }

    get_legal_hold = verify_object_permission(this, s, rgw::IAM::s3GetObjectLegalHold);
    if (is_replication_request && !get_legal_hold) {
      s->err.message = "missing s3:GetObjectLegalHold permission";
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;

      return -EACCES;
    }
  }

  // 复制需要同时获取访问控制信息，先检查对应版本的 ACL 权限。
  if (is_replication_request) {
    // check for s3:GetObject(Version)Acl permission
    action = s->object_key.instance.empty() ? rgw::IAM::s3GetObjectAcl : rgw::IAM::s3GetObjectVersionAcl;
    if (!verify_object_permission(this, s, action)) {
      s->err.message = fmt::format("missing {} permission", rgw::IAM::action_bit_string(action));
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;

      return -EACCES;
    }

    // check for s3:GetObjectForReplication permission
    // for versioned buckets, sync requests include `versionId`; for non-versioned, they don't.
    // so s3:GetObjectForReplication doesn't help to be introduced as it doesn't add any value.
    action = rgw::IAM::s3GetObjectVersionForReplication;
    // 专用复制权限通过可直接放行，否则尝试普通读取权限。
    if (verify_object_permission(this, s, action)) {
      return 0;
    }

    // fallback to s3:GetObject(Version) permission
    action = s->object_key.instance.empty() ? rgw::IAM::s3GetObject : rgw::IAM::s3GetObjectVersion;

    // sse-kms is not supported by s3:GetObject(Version) permission
    bufferlist bl;
    // 使用密钥管理服务加密的对象不能用普通读取权限替代复制权限。
    if (s->object->get_attr(RGW_ATTR_CRYPT_MODE, bl) && bl.to_str() == "SSE-KMS") {
      s->err.message = "object is encrypted with SSE-KMS, missing s3:GetObjectVersionForReplication permission";
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;

      return -EACCES;
    }
  // 下载种子使用独立权限，版本选择也影响动作名称。
  } else if (get_torrent) {
    action = s->object_key.instance.empty() ? rgw::IAM::s3GetObjectTorrent : rgw::IAM::s3GetObjectVersionTorrent;
  } else {
    action = s->object_key.instance.empty() ? rgw::IAM::s3GetObject : rgw::IAM::s3GetObjectVersion;
  }

  if (!verify_object_permission(this, s, action)) {
    s->err.message = fmt::format("missing {} permission", rgw::IAM::action_bit_string(action));

    if (is_replication_request) {
      ldpp_dout(this, 4) << "ERROR: fetching object for replication object=" << s->object << " reason=" << s->err.message << dendl;
    }

    return -EACCES;
  }

  return 0;
}

// 派生操作通过基类接口释放，具体请求资源由各成员自行析构。
RGWOp::~RGWOp(){};

// 在资源授权之外检查用户操作掩码及区域写入能力。
int RGWOp::verify_op_mask()
{
  uint32_t required_mask = op_mask();

  ldpp_dout(this, 20) << "required_mask= " << required_mask
      << " user.op_mask=" << s->user->get_info().op_mask << dendl;

  // 用户必须具备所需的全部操作位。
  if ((s->user->get_info().op_mask & required_mask) != required_mask) {
    return -EPERM;
  }

  // 只读区域拒绝非系统身份发起的修改。
  if (!s->system_request && (required_mask & RGW_OP_TYPE_MODIFY) && !driver->get_zone()->is_writeable()) {
    ldpp_dout(this, 5) << "NOTICE: modify request to a read-only zone by a "
        "non-system user, permission denied"  << dendl;
    return -EPERM;
  }

  return 0;
}

// 根据目标版本选择读取标签权限，并按策略补全标签条件。
int RGWGetObjTags::verify_permission(optional_yield y)
{
  auto iam_action = s->object_key.instance.empty() ?
    rgw::IAM::s3GetObjectTagging:
    rgw::IAM::s3GetObjectVersionTagging;

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);
  if (!verify_object_permission(this, s,iam_action))
    return -EACCES;

  return 0;
}

// 获取标签前发送必要的继续响应和桶信息。
void RGWGetObjTags::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 读取对象属性并将标签缓冲交给协议响应层。
void RGWGetObjTags::execute(optional_yield y)
{
  rgw::sal::Attrs attrs;

  s->object->set_atomic(true);

  // 只有属性读取成功才区分是否设置过标签。
  op_ret = s->object->get_obj_attrs(y, this);

  if (op_ret == 0){
    attrs = s->object->get_attrs();
    auto tags = attrs.find(RGW_ATTR_TAGS);
    if(tags != attrs.end()){
      has_tags = true;
      tags_bl.append(tags->second);
    }
  }
  send_response_data(tags_bl);
}

// 写标签时分别从对象和桶取得策略所需的条件值。
int RGWPutObjTags::verify_permission(optional_yield y)
{
  auto iam_action = s->object_key.instance.empty() ?
    rgw::IAM::s3PutObjectTagging:
    rgw::IAM::s3PutObjectVersionTagging;

  //Using buckets tags for authorization makes more sense.
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, true);
  if (has_s3_existing_tag)
    rgw_iam_add_objtags(this, s, true, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);
  if (!verify_object_permission(this, s,iam_action))
    return -EACCES;
  return 0;
}

// 用请求中的完整标签集替换目标属性。
void RGWPutObjTags::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  if (rgw::sal::Object::empty(s->object.get())){
    op_ret= -EINVAL; // we only support tagging on existing objects
    return;
  }

  // 在记日志和改写前确认对象状态可读。
  op_ret = s->object->get_obj_attrs(y, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << s->object
                       << " ret=" << op_ret << dendl;
    return;
  }
  const auto etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();
  // 桶日志失败时停止本次标签更新。
  op_ret = rgw::bucketlogging::log_record(driver,
      rgw::bucketlogging::LoggingType::Journal,
      s->object.get(),
      s,
      canonical_name(),
      etag,
      s->object->get_size(),
      this, y, false, false, false);
  if (op_ret < 0) {
    return;
  }

  // 通过原子属性修改检测并发覆盖，将取消错误映射成标签冲突。
  s->object->set_atomic(true);
  op_ret = s->object->modify_obj_attrs(RGW_ATTR_TAGS, tags_bl, y, this);
  if (op_ret == -ECANCELED){
    op_ret = -ERR_TAG_CONFLICT;
  }
}

// 删除标签前执行桶对象请求的响应准备。
void RGWDeleteObjTags::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}


// 按是否指定版本检查移除标签的权限。
int RGWDeleteObjTags::verify_permission(optional_yield y)
{
  if (!rgw::sal::Object::empty(s->object.get())) {
    auto iam_action = s->object_key.instance.empty() ?
      rgw::IAM::s3DeleteObjectTagging:
      rgw::IAM::s3DeleteObjectVersionTagging;

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);
  if (!verify_object_permission(this, s, iam_action))
    return -EACCES;
  }
  return 0;
}

// 删除标签属性时保留对象正文和其他元数据。
void RGWDeleteObjTags::execute(optional_yield y)
{
  if (rgw::sal::Object::empty(s->object.get()))
    return;

  // 先取得目标大小等属性，供删除标签的桶日志使用。
  op_ret = s->object->get_obj_attrs(y, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << s->object
                       << " ret=" << op_ret << dendl;
    return;
  }
  const auto etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();
  op_ret = rgw::bucketlogging::log_record(driver,
      rgw::bucketlogging::LoggingType::Journal,
      s->object.get(),
      s,
      canonical_name(),
      etag,
      s->object->get_size(),
      this, y, false, false, false);
  if (op_ret < 0) {
    return;
  }

  // 仅在日志成功后移除标签键。
  op_ret = s->object->delete_obj_attrs(this, RGW_ATTR_TAGS, y);
}

// 检查桶标签读取权限，按需准备资源标签。
int RGWGetBucketTags::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketTagging)) {
    return -EACCES;
  }

  return 0;
}

// 输出当前桶的响应上下文。
void RGWGetBucketTags::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 从请求缓存读取桶标签，缺少属性时返回标签集不存在。
void RGWGetBucketTags::execute(optional_yield y)
{
  auto iter = s->bucket_attrs.find(RGW_ATTR_TAGS);
  if (iter != s->bucket_attrs.end()) {
    has_tags = true;
    tags_bl.append(iter->second);
  } else {
    op_ret = -ERR_NO_SUCH_TAG_SET;
  }
  send_response_data(tags_bl);
}

// 变更桶标签需要桶级写标签权限。
int RGWPutBucketTags::verify_permission(optional_yield y) {
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketTagging)) {
    return -EACCES;
  }

  return 0;
}

// 将标签请求转到元数据主区域，再更新本地桶属性。
void RGWPutBucketTags::execute(optional_yield y)
{

  op_ret = get_params(this, y);
  if (op_ret < 0) 
    return;

  // 主区域拒绝后不再执行本地写入。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 发生版本竞争时在最新属性副本上重新覆盖标签键。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    rgw::sal::Attrs attrs = s->bucket->get_attrs();
    attrs[RGW_ATTR_TAGS] = tags_bl;
    return s->bucket->merge_and_store_attrs(this, attrs, y);
  }, y);

}

// 为删除桶标签准备响应头。
void RGWDeleteBucketTags::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 删除桶标签也检查写标签权限。
int RGWDeleteBucketTags::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketTagging)) {
    return -EACCES;
  }

  return 0;
}

// 先转发删除请求，再从桶属性集合中移除标签。
void RGWDeleteBucketTags::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 在重试回调内重新取桶状态，避免用旧副本覆盖并发修改。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    rgw::sal::Attrs& attrs = s->bucket->get_attrs();
    attrs.erase(RGW_ATTR_TAGS);
    op_ret = s->bucket->put_info(this, false, real_time(), y);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "RGWDeleteBucketTags() failed to remove RGW_ATTR_TAGS on bucket="
			 << s->bucket->get_name()
			 << " returned err= " << op_ret << dendl;
    }
    return op_ret;
  }, y);
}

// 读取复制配置前检查桶策略中的资源标签条件。
int RGWGetBucketReplication::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetReplicationConfiguration)) {
    return -EACCES;
  }

  return 0;
}

// 在返回复制配置前准备桶信息。
void RGWGetBucketReplication::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 由协议响应层生成复制配置内容，此处不再次加载桶。
void RGWGetBucketReplication::execute(optional_yield y)
{
  send_response_data();
}

// 检查修改复制规则所需的桶权限。
int RGWPutBucketReplication::verify_permission(optional_yield y) {
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutReplicationConfiguration)) {
    return -EACCES;
  }

  return 0;
}

// 解析并转发复制配置，再按组标识合入本地同步策略。
void RGWPutBucketReplication::execute(optional_yield y) {

  op_ret = get_params(y);
  if (op_ret < 0) 
    return;

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 每次重试以当前策略为起点，保留未被请求覆盖的组。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    auto sync_policy = (s->bucket->get_info().sync_policy ? *s->bucket->get_info().sync_policy : rgw_sync_policy_info());

    for (auto& group : sync_policy_groups) {
      sync_policy.groups[group.id] = group;
    }

    s->bucket->get_info().set_sync_policy(std::move(sync_policy));

    // 写回桶实例失败时把错误交给竞争重试逻辑。
    int ret = s->bucket->put_info(this, false, real_time(), y);
    if (ret < 0) {
      ldpp_dout(this, 0) << "ERROR: put_bucket_instance_info (bucket=" << s->bucket << ") returned ret=" << ret << dendl;
      return ret;
    }

    return 0;
  }, y);
}

// 删除复制配置前输出必要的桶信息。
void RGWDeleteBucketReplication::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 删除复制配置使用独立的策略动作。
int RGWDeleteBucketReplication::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3DeleteReplicationConfiguration)) {
    return -EACCES;
  }

  return 0;
}

// 主区域接受删除后再修改本地复制策略。
void RGWDeleteBucketReplication::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    // 没有同步策略时按已删除返回。
    if (!s->bucket->get_info().sync_policy) {
      return 0;
    }

    rgw_sync_policy_info sync_policy = *s->bucket->get_info().sync_policy;

    // 在当前策略的副本上执行协议定义的删除操作。
    update_sync_policy(&sync_policy);

    s->bucket->get_info().set_sync_policy(std::move(sync_policy));

    int ret = s->bucket->put_info(this, false, real_time(), y);
    if (ret < 0) {
      ldpp_dout(this, 0) << "ERROR: put_bucket_instance_info (bucket=" << s->bucket << ") returned ret=" << ret << dendl;
      return ret;
    }

    return 0;
  }, y);
}

// 消费一次性的载荷认证器，重复进入时不再验证同一条流。
int RGWOp::do_aws4_auth_completion()
{
  ldpp_dout(this, 5) << "NOTICE: call to do_aws4_auth_completion"  << dendl;
  if (s->auth.completer) {
    /* TODO(rzarzynski): yes, we're really called twice on PUTs. Only first
     * call passes, so we disable second one. This is old behaviour, sorry!
     * Plan for tomorrow: seek and destroy. */
    // 先移走认证器，即使后续报告错误也不会重复调用它。
    auto completer = std::move(s->auth.completer);

    try {
      // 区分签名载荷摘要不符和读取过程中抛出的输入输出错误。
      if (!completer->complete()) {
        return -ERR_AMZ_CONTENT_SHA256_MISMATCH;
      }
    } catch (const rgw::io::Exception& e) {
      return -e.code().value();
    }

    ldpp_dout(this, 10) << "v4 auth ok -- do_aws4_auth_completion" << dendl;
  }

  return 0;
}

// 按桶所有者的身份类型读取用户或账户配额。
int get_owner_quota_info(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                rgw::sal::Driver* driver,
                                const rgw_owner& owner,
                                RGWQuota& quotas)
{
  return std::visit(fu2::overload(
      [&] (const rgw_user& uid) {
        auto user = driver->get_user(uid);
        int r = user->load_user(dpp, y);
        if (r >= 0) {
          quotas = user->get_info().quota;
        }
        return r;
      },
      [&] (const rgw_account_id& account_id) {
        RGWAccountInfo info;
        rgw::sal::Attrs attrs; // ignored
        RGWObjVersionTracker objv; // ignored
        int r = driver->load_account_by_id(dpp, y, account_id, info, attrs, objv);
        if (r >= 0) {
          // 账户总配额与该账户下的默认桶配额分开保存。
          quotas.user_quota = info.quota;
          quotas.bucket_quota = info.bucket_quota;
        }
        return r;
      }), owner);
}

// 在请求初始化时选择有效配额，实际字节数由写入阶段核验。
int RGWOp::init_quota()
{
  /* no quota enforcement for system requests */
  // 系统请求跳过此处的配额初始化。
  if (s->system_request)
    return 0;

  /* init quota related stuff */
  // 用户操作掩码不含修改权限时不加载写入配额。
  if (!(s->user->get_info().op_mask & RGW_OP_TYPE_MODIFY)) {
    return 0;
  }

  /* Need a bucket to get quota */
  // 没有桶就无法确定应计费的所有者。
  if (rgw::sal::Bucket::empty(s->bucket.get())) {
    return 0;
  }

  RGWQuota user_quotas;

  // consult the bucket owner's quota
  // 跨用户写入仍按桶所有者查询配额。
  int r = get_owner_quota_info(this, s->yield, driver,
                               s->bucket_owner.id, user_quotas);
  if (r < 0) {
    return r;
  }

  // 先取得驱动默认值，再用明确启用的配置覆盖。
  driver->get_quota(quota);

  // 桶自己的限制优先于所有者设置的默认桶限制。
  if (s->bucket->get_info().quota.enabled) {
    quota.bucket_quota = s->bucket->get_info().quota;
  } else if (user_quotas.bucket_quota.enabled) {
    quota.bucket_quota = user_quotas.bucket_quota;
  }

  // 所有者总额度独立于单桶额度。
  if (user_quotas.user_quota.enabled) {
    quota.user_quota = user_quotas.user_quota;
  }

  return 0;
}

// 从桶属性解码跨域规则，单独记录是否存在配置。
int RGWOp::read_bucket_cors()
{
  bufferlist bl;

  map<string, bufferlist>::iterator aiter = s->bucket_attrs.find(RGW_ATTR_CORS);
  if (aiter == s->bucket_attrs.end()) {
    ldpp_dout(this, 20) << "no CORS configuration attr found" << dendl;
    return 0; /* no CORS configuration found */
  }

  cors_exist = true;

  bl = aiter->second;

  auto iter = bl.cbegin();
  try {
    // 属性存在但无法解码时报告存储错误，不能当作没有规则。
    bucket_cors.decode(iter);
  } catch (buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: could not decode CORS, caught buffer::error" << dendl;
    return -EIO;
  }
  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    RGWCORSConfiguration_S3 *s3cors = static_cast<RGWCORSConfiguration_S3 *>(&bucket_cors);
    ldpp_dout(this, 15) << "Read RGWCORSConfiguration";
    s3cors->to_xml(*_dout);
    *_dout << dendl;
  }
  return 0;
}

// 只有来源、请求头和方法均配置后才构造全局跨域规则。
int RGWOp::read_global_cors()
{
  string allow_origins, allow_headers, allow_methods, expose_headers;
  int ret = g_conf().get_val("rgw_gcors_allow_origins", &allow_origins);
  if (ret < 0 || allow_origins.empty()) {
    ldpp_dout(this, 20) << "no global CORS allow origins found, ret=" << cpp_strerror(ret) << dendl;
    return 0;
  }
  ret = g_conf().get_val("rgw_gcors_allow_headers", &allow_headers);
  if (ret < 0 || allow_headers.empty()) {
    ldpp_dout(this, 20) << "no global CORS allow headers found, ret=" << cpp_strerror(ret) << dendl;
    return 0;
  }
  ret = g_conf().get_val("rgw_gcors_allow_methods", &allow_methods);
  if (ret < 0 || allow_methods.empty()) {
    ldpp_dout(this, 20) << "no global CORS allow methods found, ret=" << cpp_strerror(ret) << dendl;
    return 0;
  }
  g_conf().get_val("rgw_gcors_expose_headers", &expose_headers);
  // 将三个配置项解析为一条可参与匹配的规则。
  if (RGWCORSRule::create_rule(allow_origins.c_str(), allow_headers.c_str(), expose_headers.c_str(), allow_methods.c_str(),
                               optional_global_cors) < 0) {
    ldpp_dout(this, 20) << "no global CORS configuration found" << dendl;
    return 0;
  }

  cors_exist = true;

  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    XMLFormatter f;
    RGWCORSRule_S3 *s3cors = static_cast<RGWCORSRule_S3 *>(&(*optional_global_cors));
    ldpp_dout(this, 15) << "Read global RGWCORSRule";
    s3cors->to_xml(f);
    f.flush(*_dout);
    *_dout << dendl;
  }
  return 0;
}

/** CORS 6.2.6.
 * If any of the header field-names is not a ASCII case-insensitive match for
 * any of the values in list of headers do not set any additional headers and
 * terminate this set of steps.
 * */
// 依据匹配规则筛选请求头并生成浏览器可见的响应字段。
static void get_cors_response_headers(const DoutPrefixProvider *dpp, RGWCORSRule *rule, const char *req_hdrs, string& hdrs, string& exp_hdrs, unsigned *max_age) {
  if (req_hdrs) {
    list<string> hl;
    get_str_list(req_hdrs, hl);
    for(list<string>::iterator it = hl.begin(); it != hl.end(); ++it) {
      // 未获准的请求头不加入允许列表。
      if (!rule->is_header_allowed((*it).c_str(), (*it).length())) {
        ldpp_dout(dpp, 5) << "Header " << (*it) << " is not registered in this rule" << dendl;
      } else {
        ldpp_dout(dpp, 20) << "Header " << (*it) << " is registered in this rule" << dendl;
        if (hdrs.length() > 0) hdrs.append(",");
        hdrs.append((*it));
      }
    }
  }
  rule->format_exp_headers(exp_hdrs);
  *max_age = rule->get_max_age();
}

/**
 * Generate the CORS header response
 *
 * This is described in the CORS standard, section 6.2.
 */
// 按请求来源和方法选择跨域响应规则。
bool RGWOp::generate_cors_headers(string& origin, string& method, string& headers, string& exp_headers, unsigned *max_age)
{
  /* CORS 6.2.1. */
  const char *orig = s->info.env->get("HTTP_ORIGIN");
  // 没有来源头时无需生成跨域响应。
  if (!orig) {
    return false;
  }

  /* Custom: */
  cors_exist = false;
  origin = orig;

  read_global_cors();
  op_ret = read_bucket_cors();
  if (!cors_exist) {
    ldpp_dout(this, 2) << "No global CORS or bucket CORS configuration set yet" << dendl;
    return false;
  }

  /* CORS 6.2.2–6.2.5: first rule matching origin, method, and preflight headers. */
  const char *req_meth = s->info.env->get("HTTP_ACCESS_CONTROL_REQUEST_METHOD");
  // 非预检请求可直接使用当前请求方法。
  if (!req_meth) {
    req_meth = s->info.method;
  }
  const char *req_hdrs = s->info.env->get("HTTP_ACCESS_CONTROL_REQUEST_HEADERS");

  RGWCORSRule *rule = bucket_cors.match_rule(orig, req_meth, req_hdrs);
  auto is_allowed_to_generate_rule_cors_header = [this, &origin, &method, &headers, &exp_headers, &max_age, req_meth, req_hdrs] (RGWCORSRule *rule) {
    if (!rule)
      return false;

    /*
     * Set the Allowed-Origin header to a asterisk if this is allowed in the rule
     * and no Authorization was send by the client
     *
     * The origin parameter specifies a URI that may access the resource.  The browser must enforce this.
     * For requests without credentials, the server may specify "*" as a wildcard,
     * thereby allowing any origin to access the resource.
     */
    const char *authorization = s->info.env->get("HTTP_AUTHORIZATION");
    // 只有未携带授权头时才把通配来源直接回显为星号。
    if (!authorization && rule->has_wildcard_origin())
      origin = "*";

    /* CORS 6.2.3. */
    if (req_meth) {
      method = req_meth;
    }

    /* CORS 6.2.6. */
    get_cors_response_headers(this, rule, req_hdrs, headers, exp_headers, max_age);

    return true;
  };

  if (is_allowed_to_generate_rule_cors_header(rule)) {
    return true;
  }

  // 桶规则没有生成响应时再试已配置的全局规则。
  if (optional_global_cors.has_value() &&
      optional_global_cors->matches(orig, req_meth, req_hdrs) &&
      is_allowed_to_generate_rule_cors_header(&(*optional_global_cors))) {
    return true;
  }

  return false;
}

// 校验实际请求是否满足来源和方法限制，预检由专用操作处理。
int RGWOp::verify_cors_match()
{
  if (get_type() == RGW_OP_OPTIONS_CORS) {
    return 0;
  }

  const char *orig = s->info.env->get("HTTP_ORIGIN");
  // 没有来源头时跳过实际请求的跨域匹配。
  if (!orig || !*orig) {
    return 0;
  }

  // if we have global/bucket cors config, it will set cors_exist=true
  cors_exist = false;
  read_global_cors();
  read_bucket_cors();

  // 桶和全局均无配置时不额外限制实际请求。
  if (!cors_exist) {
    /* No CORS configuration at all — nothing to enforce. */
    ldpp_dout(this, 20) << "verify_cors_origin: no CORS config, skipping verification" << dendl;
    return 0;
  }

  const char *req_meth = s->info.method;
  if (!req_meth || strcmp(req_meth, "") == 0) {
    return 0;
  }

  // 先尝试桶规则，再尝试全局规则，两者均未命中才拒绝。
  RGWCORSRule *rule = bucket_cors.match_rule(orig, req_meth, nullptr);
  if (rule) {
    ldpp_dout(this, 10) << "verify_cors_match: origin=" << orig
                        << " method=" << req_meth << " allowed by bucket CORS rule" << dendl;
    return 0;
  }

  if (optional_global_cors.has_value() &&
      optional_global_cors->matches(orig, req_meth, nullptr)) {
    ldpp_dout(this, 10) << "verify_cors_match: origin=" << orig
                        << " method=" << req_meth << " allowed by global CORS rule" << dendl;
    return 0;
  }

  ldpp_dout(this, 5) << "verify_cors_match: origin=" << orig
                     << " method=" << req_meth
                     << " rejected — not in CORS AllowedMethods" << dendl;
  return -EACCES;
}

// 从分段属性还原访问策略，缺失和损坏分别返回错误。
int rgw_policy_from_attrset(const DoutPrefixProvider *dpp, CephContext *cct, map<string, bufferlist>& attrset, RGWAccessControlPolicy *policy)
{
  map<string, bufferlist>::iterator aiter = attrset.find(RGW_ATTR_ACL);
  if (aiter == attrset.end())
    return -EIO;

  bufferlist& bl = aiter->second;
  auto iter = bl.cbegin();
  try {
    policy->decode(iter);
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
    return -EIO;
  }
  if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    ldpp_dout(dpp, 15) << __func__ << " Read AccessControlPolicy";
    rgw::s3::write_policy_xml(*policy, *_dout);
    *_dout << dendl;
  }
  return 0;
}

// 把清单中的分段映射为独立对象读，并核对其元数据与权限。
int RGWGetObj::read_user_manifest_part(rgw::sal::Bucket* bucket,
                                       const rgw_bucket_dir_entry& ent,
                                       const RGWAccessControlPolicy& bucket_acl,
                                       const boost::optional<Policy>& bucket_policy,
                                       const off_t start_ofs,
                                       const off_t end_ofs,
                                       bool swift_slo)
{
  ldpp_dout(this, 20) << "user manifest obj=" << ent.key.name
      << "[" << ent.key.instance << "]" << dendl;
  RGWGetObj_CB cb(this);
  RGWGetObj_Filter* filter = &cb;
  boost::optional<RGWGetObj_Decompress> decompress;

  int64_t cur_ofs = start_ofs;
  int64_t cur_end = end_ofs;

  std::unique_ptr<rgw::sal::Object> part = bucket->get_object(ent.key);

  RGWAccessControlPolicy obj_policy;

  ldpp_dout(this, 20) << "reading obj=" << part << " ofs=" << cur_ofs
      << " end=" << cur_end << dendl;

  part->set_atomic(true);
  part->set_prefetch_data();

  std::unique_ptr<rgw::sal::Object::ReadOp> read_op = part->get_read_op();

  // 动态清单按列桶时取得的标签做条件读，避免读入已替换的段。
  if (!swift_slo) {
    /* SLO etag is optional */
    read_op->params.if_match = ent.meta.etag.c_str();
  }

  op_ret = read_op->prepare(s->yield, this);
  if (op_ret < 0)
    return op_ret;
  // 先按计费长度转换段内边界，再根据压缩布局调整物理范围。
  op_ret = part->range_to_ofs(ent.meta.accounted_size, cur_ofs, cur_end);
  if (op_ret < 0)
    return op_ret;
  bool need_decompress;
  op_ret = rgw_compression_info_from_attrset(part->get_attrs(), need_decompress, cs_info);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to decode compression info" << dendl;
    return -EIO;
  }

  if (need_decompress)
  {
    // 解压原长与索引计费长度冲突时无法沿用清单定位。
    if (cs_info.orig_size != ent.meta.accounted_size) {
      // hmm.. something wrong, object not as expected, abort!
      ldpp_dout(this, 0) << "ERROR: expected cs_info.orig_size=" << cs_info.orig_size
          << ", actual read size=" << ent.meta.size << dendl;
      return -EIO;
    }
    decompress.emplace(s->cct, &cs_info, partial_content, filter);
    filter = &*decompress;
  }
  else
  {
    /*
     * AEAD on-disk size includes auth tags; use the stored plaintext
     * size for comparison against the bucket index entry.
     */
    uint64_t obj_size = part->get_size();
    uint64_t original_size = 0;
    // 加密段可能另存明文长度，比较前先校正大小。
    if (rgw_get_aead_original_size(this, part->get_attrs(), &original_size)) {
      obj_size = original_size;
    }
    if (obj_size != ent.meta.size) {
      // hmm.. something wrong, object not as expected, abort!
      ldpp_dout(this, 0) << "ERROR: expected obj_size=" << obj_size
          << ", actual read size=" << ent.meta.size << dendl;
      return -EIO;
    }
  }

  // 每段单独读取 ACL，清单本身可读并不授予所有分段的权限。
  op_ret = rgw_policy_from_attrset(s, s->cct, part->get_attrs(), &obj_policy);
  if (op_ret < 0)
    return op_ret;

  /* We can use global user_acl because LOs cannot have segments
   * stored inside different accounts. */
  if (s->auth.identity->is_admin()) {
    ldpp_dout(this, 2) << "overriding permissions due to admin operation" << dendl;
  } else if (!verify_object_permission(this, s, part->get_obj(), s->user_acl,
				       bucket_acl, obj_policy, bucket_policy,
				       s->iam_identity_policies, s->session_policies, action)) {
    return -EPERM;
  }
  // 空段无正文可迭代。
  if (ent.meta.size == 0) {
    return 0;
  }

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_get_obj_b, cur_end - cur_ofs);
  // 将段内范围转换为实际读区间，成功后刷新过滤器余量。
  filter->fixup_range(cur_ofs, cur_end);
  op_ret = read_op->iterate(this, cur_ofs, cur_end, filter, s->yield);
  if (op_ret >= 0)
	  op_ret = filter->flush();
  return op_ret;
}

// 分页列出动态清单前缀下的对象，用累计长度定位请求覆盖的段。
static int iterate_user_manifest_parts(const DoutPrefixProvider *dpp, 
                                       CephContext * const cct,
                                       rgw::sal::Driver* const driver,
                                       const off_t ofs,
                                       const off_t end,
                                       rgw::sal::Bucket* bucket,
                                       const string& obj_prefix,
                                       const RGWAccessControlPolicy& bucket_acl,
                                       const boost::optional<Policy>& bucket_policy,
                                       uint64_t * const ptotal_len,
                                       uint64_t * const pobj_size,
                                       string * const pobj_sum,
                                       int (*cb)(rgw::sal::Bucket* bucket,
                                                 const rgw_bucket_dir_entry& ent,
                                                 const RGWAccessControlPolicy& bucket_acl,
                                                 const boost::optional<Policy>& bucket_policy,
                                                 off_t start_ofs,
                                                 off_t end_ofs,
                                                 void *param,
                                                 bool swift_slo),
                                       void * const cb_param,
				       optional_yield y)
{
  uint64_t obj_ofs = 0, len_count = 0;
  bool found_start = false, found_end = false, handled_end = false;
  string delim;

  utime_t start_time = ceph_clock_now();

  rgw::sal::Bucket::ListParams params;
  params.prefix = obj_prefix;
  params.delim = delim;

  rgw::sal::Bucket::ListResults results;
  MD5 etag_sum;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  etag_sum.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  do {
    static constexpr auto MAX_LIST_OBJS = 100u;
    // 本页失败时停止，不能把已累计的部分长度当作完整对象。
    int r = bucket->list(dpp, params, MAX_LIST_OBJS, results, y);
    if (r < 0) {
      return r;
    }

    for (rgw_bucket_dir_entry& ent : results.objs) {
      const uint64_t cur_total_len = obj_ofs;
      // 用计费字节数累计逻辑位置，压缩后的存储长度不能定位清单中的段。
      const uint64_t obj_size = ent.meta.accounted_size;
      uint64_t start_ofs = 0, end_ofs = obj_size;

      // 用段尾是否越过请求起点确定首个参与读取的段。
      if ((ptotal_len || cb) && !found_start && cur_total_len + obj_size > (uint64_t)ofs) {
	start_ofs = ofs - obj_ofs;
	found_start = true;
      }

      obj_ofs += obj_size;
      // 请求汇总标签时按列举顺序累计各段的实体标签。
      if (pobj_sum) {
        etag_sum.Update((const unsigned char *)ent.meta.etag.c_str(),
                        ent.meta.etag.length());
      }

      // 将包含末字节的请求终点转为段内开区间上界，方便相减得到长度。
      if ((ptotal_len || cb) && !found_end && obj_ofs > (uint64_t)end) {
	end_ofs = end - cur_total_len + 1;
	found_end = true;
      }

      rgw::op_counters::CountersContainer counters;
      rgw::op_counters::tinc(counters, l_rgw_op_get_obj_lat,
                            (ceph_clock_now() - start_time));

      if (found_start && !handled_end) {
        len_count += end_ofs - start_ofs;

        // 传入回调才真正读取重叠区间，统计阶段只推进偏移。
        if (cb) {
          r = cb(bucket, ent, bucket_acl, bucket_policy, start_ofs, end_ofs,
		 cb_param, false /* swift_slo */);
          if (r < 0) {
            return r;
          }
        }
      }

      // 到达终点的本段仍需处理，下一段才停止向回调传送数据。
      handled_end = found_end;
      start_time = ceph_clock_now();
    }
  } while (results.is_truncated);

  // 范围覆盖长度和整个对象的逻辑长度通过不同的输出参数返回。
  if (ptotal_len) {
    *ptotal_len = len_count;
  }
  if (pobj_size) {
    *pobj_size = obj_ofs;
  }
  if (pobj_sum) {
    complete_etag(etag_sum, pobj_sum);
  }

  return 0;
}

// 静态清单按逻辑起点索引各段，关联读取时需要的桶和策略。
struct rgw_slo_part {
  // 借用分段所在桶的访问控制列表，供逐段授权使用。
  RGWAccessControlPolicy *bucket_acl = nullptr;
  // 可选的桶策略指针，未设置时回调传入空策略。
  Policy* bucket_policy = nullptr;
  // 通过此桶句柄打开分段，允许同一清单引用不同桶。
  rgw::sal::Bucket* bucket;
  // 存放去掉桶名前缀后的对象键。
  string obj_name;
  // 段的逻辑字节数用于把请求区间裁到段内。
  uint64_t size = 0;
  // 清单提供的实体标签随分段信息传给读取回调。
  string etag;
};

// 静态清单已有段偏移映射，可从覆盖起点的段开始遍历。
static int iterate_slo_parts(const DoutPrefixProvider *dpp,
                             CephContext *cct,
                             rgw::sal::Driver* driver,
                             off_t ofs,
                             off_t end,
                             map<uint64_t, rgw_slo_part>& slo_parts,
                             int (*cb)(rgw::sal::Bucket* bucket,
                                       const rgw_bucket_dir_entry& ent,
                                       const RGWAccessControlPolicy& bucket_acl,
                                       const boost::optional<Policy>& bucket_policy,
                                       off_t start_ofs,
                                       off_t end_ofs,
                                       void *param,
                                       bool swift_slo),
                             void *cb_param)
{
  bool found_start = false, found_end = false;

  if (slo_parts.empty()) {
    return 0;
  }

  utime_t start_time = ceph_clock_now();

  map<uint64_t, rgw_slo_part>::iterator iter = slo_parts.upper_bound(ofs);
  // 回退到起点所在段，避免从下一个段首漏读。
  if (iter != slo_parts.begin()) {
    --iter;
  }

  uint64_t obj_ofs = iter->first;

  // 逐段裁剪首尾边界，越过请求末端后停止。
  for (; iter != slo_parts.end() && !found_end; ++iter) {
    rgw_slo_part& part = iter->second;
    rgw_bucket_dir_entry ent;

    ent.key.name = part.obj_name;
    ent.meta.accounted_size = ent.meta.size = part.size;
    ent.meta.etag = part.etag;

    uint64_t cur_total_len = obj_ofs;
    uint64_t start_ofs = 0, end_ofs = ent.meta.size - 1;

    if (!found_start && cur_total_len + ent.meta.size > (uint64_t)ofs) {
      start_ofs = ofs - obj_ofs;
      found_start = true;
    }

    obj_ofs += ent.meta.size;

    if (!found_end && obj_ofs > (uint64_t)end) {
      end_ofs = end - cur_total_len;
      found_end = true;
    }

    rgw::op_counters::CountersContainer counters;
    rgw::op_counters::tinc(counters, l_rgw_op_get_obj_lat,
                          (ceph_clock_now() - start_time));

    if (found_start) {
      // 统计遍历不传回调，实际读取才需要携带每段的桶权限上下文。
      if (cb) {
        ldpp_dout(dpp, 20) << "iterate_slo_parts()"
                          << " obj=" << part.obj_name
                          << " start_ofs=" << start_ofs
                          << " end_ofs=" << end_ofs
                          << dendl;

	// SLO is a Swift thing, and Swift has no knowledge of S3 Policies.
        int r = cb(part.bucket, ent, *part.bucket_acl,
		   (part.bucket_policy ?
		    boost::optional<Policy>(*part.bucket_policy) : none),
		   start_ofs, end_ofs, cb_param, true /* swift_slo */);
	if (r < 0)
          return r;
      }
    }

    start_time = ceph_clock_now();
  }

  return 0;
}

// 将清单遍历回调转交给当前读取操作的单段读取实现。
static int get_obj_user_manifest_iterate_cb(rgw::sal::Bucket* bucket,
                                            const rgw_bucket_dir_entry& ent,
                                            const RGWAccessControlPolicy& bucket_acl,
                                            const boost::optional<Policy>& bucket_policy,
                                            const off_t start_ofs,
                                            const off_t end_ofs,
                                            void * const param,
                                            bool swift_slo = false)
{
  RGWGetObj *op = static_cast<RGWGetObj *>(param);
  return op->read_user_manifest_part(
    bucket, ent, bucket_acl, bucket_policy, start_ofs, end_ofs, swift_slo);
}

// 按动态清单指定的桶和前缀计算总长并分段回传数据。
int RGWGetObj::handle_user_manifest(const char *prefix, optional_yield y)
{
  const std::string_view prefix_view(prefix);
  ldpp_dout(this, 2) << "RGWGetObj::handle_user_manifest() prefix="
                   << prefix_view << dendl;

  const size_t pos = prefix_view.find('/');
  if (pos == string::npos) {
    return -EINVAL;
  }

  const std::string& auth_tenant = s->auth.identity->get_tenant();
  const std::string bucket_name = url_decode(prefix_view.substr(0, pos));
  const std::string obj_prefix = url_decode(prefix_view.substr(pos + 1));

  RGWAccessControlPolicy _bucket_acl;
  RGWAccessControlPolicy *bucket_acl;
  boost::optional<Policy> _bucket_policy;
  boost::optional<Policy>* bucket_policy;
  RGWBucketInfo bucket_info;
  std::unique_ptr<rgw::sal::Bucket> ubucket;
  rgw::sal::Bucket* pbucket = NULL;
  int r = 0;

  // 跨桶清单另取目标桶及策略，不能沿用清单所在桶的授权。
  if (bucket_name.compare(s->bucket->get_name()) != 0) {
    map<string, bufferlist> bucket_attrs;
    r = driver->load_bucket(this, rgw_bucket(auth_tenant, bucket_name),
                            &ubucket, y);
    if (r < 0) {
      ldpp_dout(this, 0) << "could not get bucket info for bucket="
		       << bucket_name << dendl;
      return r;
    }
    bucket_acl = &_bucket_acl;
    r = read_bucket_policy(this, driver, s, ubucket->get_info(), bucket_attrs, *bucket_acl, ubucket->get_key(), y);
    if (r < 0) {
      ldpp_dout(this, 0) << "failed to read bucket policy" << dendl;
      return r;
    }
    _bucket_policy = get_iam_policy_from_attr(s->cct, bucket_attrs, auth_tenant);
    bucket_policy = &_bucket_policy;
    pbucket = ubucket.get();
  } else {
    pbucket = s->bucket.get();
    bucket_acl = &s->bucket_acl;
    bucket_policy = &s->iam_policy;
  }

  /* dry run to find out:
   * - total length (of the parts we are going to send to client),
   * - overall DLO's content size,
   * - md5 sum of overall DLO's content (for etag of Swift API). */
  // 先取得全对象长度，才能把后缀范围换算成绝对位置。
  r = iterate_user_manifest_parts(this, s->cct, driver, ofs, end,
        pbucket, obj_prefix, *bucket_acl, *bucket_policy,
        nullptr, &s->obj_size, &lo_etag,
	nullptr /* cb */, nullptr /* cb arg */, y);
  if (r < 0) {
    return r;
  }
  s->object->set_obj_size(s->obj_size);

  r = s->object->range_to_ofs(s->obj_size, ofs, end);
  if (r < 0) {
    return r;
  }

  // 再按规范化范围统计要发送的长度。
  r = iterate_user_manifest_parts(this, s->cct, driver, ofs, end,
        pbucket, obj_prefix, *bucket_acl, *bucket_policy,
        &total_len, nullptr, nullptr,
	nullptr, nullptr, y);
  if (r < 0) {
    return r;
  }

  // 只请求元数据时跳过真正传送分段的遍历。
  if (!get_data) {
    bufferlist bl;
    send_response_data(bl, 0, 0);
    return 0;
  }

  // 最后一轮带上数据回调，才真正读取并发送范围内的各段。
  r = iterate_user_manifest_parts(this, s->cct, driver, ofs, end,
        pbucket, obj_prefix, *bucket_acl, *bucket_policy,
        nullptr, nullptr, nullptr,
	get_obj_user_manifest_iterate_cb, (void *)this, y);
  if (r < 0) {
    return r;
  }

  if (!total_len) {
    bufferlist bl;
    send_response_data(bl, 0, 0);
  }

  return r;
}

// 按静态清单顺序建立逻辑偏移到分段和桶策略的映射。
int RGWGetObj::handle_slo_manifest(bufferlist& bl, optional_yield y)
{
  RGWSLOInfo slo_info;
  auto bliter = bl.cbegin();
  try {
    decode(slo_info, bliter);
  } catch (buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode slo manifest" << dendl;
    return -EIO;
  }
  ldpp_dout(this, 2) << "RGWGetObj::handle_slo_manifest()" << dendl;

  vector<RGWAccessControlPolicy> allocated_acls;
  map<string, pair<RGWAccessControlPolicy *, boost::optional<Policy>>> policies;
  map<string, std::unique_ptr<rgw::sal::Bucket>> buckets;
  const std::string& auth_tenant = s->auth.identity->get_tenant();

  map<uint64_t, rgw_slo_part> slo_parts;

  MD5 etag_sum;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  etag_sum.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  total_len = 0;

  // 从每条清单路径拆出桶名与对象键，非法路径不能用于定位分段。
  for (const auto& entry : slo_info.entries) {
    const string& path = entry.path;

    /* If the path starts with slashes, strip them all. */
    const size_t pos_init = path.find_first_not_of('/');
    /* According to the documentation of std::string::find following check
     * is not necessary as we should get the std::string::npos propagation
     * here. This might be true with the accuracy to implementation's bugs.
     * See following question on SO:
     * http://stackoverflow.com/questions/1011790/why-does-stdstring-findtext-stdstringnpos-not-return-npos
     */
    if (pos_init == string::npos) {
      return -EINVAL;
    }

    const size_t pos_sep = path.find('/', pos_init);
    if (pos_sep == string::npos) {
      return -EINVAL;
    }

    string bucket_name = path.substr(pos_init, pos_sep - pos_init);
    string obj_name = path.substr(pos_sep + 1);

    rgw::sal::Bucket* bucket;
    RGWAccessControlPolicy *bucket_acl;
    Policy* bucket_policy;

    if (bucket_name.compare(s->bucket->get_name()) != 0) {
      const auto& piter = policies.find(bucket_name);
      // 同一个外部桶复用已加载的策略和句柄。
      if (piter != policies.end()) {
        bucket_acl = piter->second.first;
        bucket_policy = piter->second.second.get_ptr();
	bucket = buckets[bucket_name].get();
      } else {
	RGWAccessControlPolicy& _bucket_acl = allocated_acls.emplace_back();

	std::unique_ptr<rgw::sal::Bucket> tmp_bucket;
	int r = driver->load_bucket(this, rgw_bucket(auth_tenant, bucket_name),
                                    &tmp_bucket, y);
        if (r < 0) {
          ldpp_dout(this, 0) << "could not get bucket info for bucket="
			   << bucket_name << dendl;
          return r;
        }
        bucket = tmp_bucket.get();
        bucket_acl = &_bucket_acl;
        // 首次遇到外部桶时独立读取其访问策略。
        r = read_bucket_policy(this, driver, s, tmp_bucket->get_info(), tmp_bucket->get_attrs(), *bucket_acl,
                               tmp_bucket->get_key(), y);
        if (r < 0) {
          ldpp_dout(this, 0) << "failed to read bucket ACL for bucket "
                           << bucket << dendl;
          return r;
	}
	auto _bucket_policy = get_iam_policy_from_attr(
	  s->cct, tmp_bucket->get_attrs(), auth_tenant);
        bucket_policy = _bucket_policy.get_ptr();
	buckets[bucket_name].swap(tmp_bucket);
        policies[bucket_name] = make_pair(bucket_acl, _bucket_policy);
      }
    } else {
      bucket = s->bucket.get();
      bucket_acl = &s->bucket_acl;
      bucket_policy = s->iam_policy.get_ptr();
    }

    rgw_slo_part part;
    part.bucket_acl = bucket_acl;
    part.bucket_policy = bucket_policy;
    part.bucket = bucket;
    part.obj_name = obj_name;
    part.size = entry.size_bytes;
    part.etag = entry.etag;
    ldpp_dout(this, 20) << "slo_part: bucket=" << part.bucket
                      << " obj=" << part.obj_name
                      << " size=" << part.size
                      << " etag=" << part.etag
                      << dendl;

    // 静态大对象的组合标签按清单顺序累计各段的标签文本。
    etag_sum.Update((const unsigned char *)entry.etag.c_str(),
                    entry.etag.length());

    // 用写入本段之前的累计字节数作为起点，供范围查询定位。
    slo_parts[total_len] = part;
    total_len += part.size;
  } /* foreach entry */

  // 根据各段标签结束汇总计算，清单本身的正文摘要不能替代它。
  complete_etag(etag_sum, &lo_etag);

  s->obj_size = slo_info.total_size;
  s->object->set_obj_size(slo_info.total_size);
  ldpp_dout(this, 20) << "s->obj_size=" << s->obj_size << dendl;

  // 以清单总长度规范化客户端区间，再分派给覆盖该区间的段。
  int r = s->object->range_to_ofs(total_len, ofs, end);
  if (r < 0) {
    return r;
  }

  total_len = end - ofs + 1;
  ldpp_dout(this, 20) << "Requested: ofs=" << ofs
                    << " end=" << end
                    << " total=" << total_len
                    << dendl;

  r = iterate_slo_parts(this, s->cct, driver, ofs, end, slo_parts,
        get_obj_user_manifest_iterate_cb, (void *)this);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 将过滤后的有效窗口交给协议层输出。
int RGWGetObj::get_data_cb(bufferlist& bl, off_t bl_ofs, off_t bl_len)
{
  /* garbage collection related handling:
   * defer_gc disabled for https://tracker.ceph.com/issues/47866 */
  return send_response_data(bl, bl_ofs, bl_len);
}

// 按读写上下文查找数据脚本，为当前请求创建相应的过滤器。
template <typename LuaFilterT, typename BaseFilterT>
requires std::derived_from<LuaFilterT, BaseFilterT>
static int make_lua_data_filter(req_state * const s,
                                const DoutPrefixProvider * const dpp,
                                const rgw::lua::context ctx,
                                std::unique_ptr<BaseFilterT>& filter,
                                BaseFilterT * const cb)
{
  const auto [script, rc] = rgw::lua::read_script_or_bytecode(
    s, s->penv.lua.manager.get(), s->bucket_tenant, s->yield, ctx);

  // 未配置脚本时保留原链，其他加载错误向上传播。
  if (-ENOENT == rc) {
    return 0;
  }

  if (rc < 0) {
    ldpp_dout(dpp, 5) << "WARNING: failed to read data script. error: " << rc << dendl;
    return rc;
  }

  // 将脚本过滤器交给调用方持有，下游仍由原处理链管理。
  filter = std::make_unique<LuaFilterT>(s, script, cb);
  return 0;
}

// 把读取脚本接到面向客户端的输出链。
int RGWGetObj::get_lua_filter(std::unique_ptr<RGWGetObj_Filter>* filter, RGWGetObj_Filter* cb)
{
  return make_lua_data_filter<rgw::lua::RGWGetObjFilter>(
    s, this, rgw::lua::context::getData, *filter, cb);
}

// 元数据请求、认证探测和范围读取都避免预取完整对象开头。
bool RGWGetObj::prefetch_data()
{
  /* HEAD request, stop prefetch*/
  if (!get_data || s->info.env->exists("HTTP_X_RGW_AUTH")) {
    return false;
  }

  range_str = s->info.env->get("HTTP_RANGE");
  // TODO: add range prefetch
  // 范围可提前解析，实际边界仍要等对象长度确定。
  if (range_str) {
    parse_range();
    return false;
  }

  return get_data;
}

// 读取对象前执行通用响应准备。
void RGWGetObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 属性中存在标签时才为当前请求解码标签集。
static inline void rgw_cond_decode_objtags(
  req_state *s,
  const std::map<std::string, buffer::list> &attrs)
{
  const auto& tags = attrs.find(RGW_ATTR_TAGS);
  if (tags != attrs.end()) {
    try {
      bufferlist::const_iterator iter{&tags->second};
      s->tagset.decode(iter);
    // 标签解码异常只记录日志，不直接把当前操作改成失败。
    } catch (buffer::error& err) {
      ldpp_dout(s, 0)
	<< "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
    }
  }
}

/**
 * Calculate the correct object size for AEAD modes.
 *
 * Used for range request and Content-Length handling. When compression is
 * present, stays in the compressed domain and avoids using ORIGINAL_SIZE
 * since the compressed->encrypted pipeline differs from plaintext->encrypted.
 */
// 为范围换算取得明文长度，优先使用适用的原长属性。
static bool rgw_calc_aead_obj_size(const DoutPrefixProvider* dpp,
                                   const std::map<std::string, bufferlist>& attrs,
                                   uint64_t encrypted_size,
                                   bool has_compression,
                                   uint64_t* out_size)
{
  if (!out_size) {
    return false;
  }
  // 没有压缩时尝试直接读取原长，未命中则交给密文长度换算。
  if (!has_compression &&
      rgw_get_aead_original_size(dpp, attrs, out_size)) {
    return true;
  }
  return rgw_get_aead_decrypted_size(dpp, attrs, encrypted_size, out_size);
}

// 准备条件读取，识别清单和存储变换后按请求区间输出。
void RGWGetObj::execute(optional_yield y)
{
  bufferlist bl;
  gc_invalidate_time = ceph_clock_now();
  gc_invalidate_time += (s->cct->_conf->rgw_gc_obj_min_wait / 2);

  bool need_decompress = false;
  int64_t ofs_x = 0, end_x = 0;
  bool encrypted = false;

  RGWGetObj_CB cb(this);
  RGWGetObj_Filter* filter = (RGWGetObj_Filter *)&cb;
  boost::optional<RGWGetObj_Decompress> decompress;
#ifdef WITH_ARROW_FLIGHT
  boost::optional<rgw::flight::FlightGetObj_Filter> flight_filter;
#endif
  std::unique_ptr<RGWGetObj_Filter> decrypt;
  std::unique_ptr<RGWGetObj_Filter> run_lua;
  map<string, bufferlist>::iterator attr_iter;

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_get_obj, 1);

  std::unique_ptr<rgw::sal::Object::ReadOp> read_op(s->object->get_read_op());
  std::string etag;

  op_ret = get_params(y);
  if (op_ret < 0)
    goto done_err;

  // 解析范围和条件日期，失败时走统一错误响应。
  op_ret = init_common();
  if (op_ret < 0)
    goto done_err;

  // 将条件日期和实体标签传给后端，系统请求另启用高精度时间比较。
  read_op->params.mod_ptr = mod_ptr;
  read_op->params.unmod_ptr = unmod_ptr;
  read_op->params.high_precision_time = s->system_request; /* system request need to use high precision time */
  read_op->params.mod_zone_id = mod_zone_id;
  read_op->params.mod_pg_ver = mod_pg_ver;
  read_op->params.if_match = if_match;
  read_op->params.if_nomatch = if_nomatch;
  read_op->params.lastmod = &lastmod;
  // 指定段号时让后端定位对应段。
  if (multipart_part_num) {
    read_op->params.part_num = &*multipart_part_num;
  }
  if (s->info.env->get_optional("HTTP_X_RGW_CACHE_REQUEST"))
    s->object->set_cache_request();

  // 读准备阶段核对条件并取回对象属性，成功后再选择正文路径。
  op_ret = read_op->prepare(s->yield, this);
  // 记录准备阶段解析出的实际版本和存储字节数。
  version_id = s->object->get_instance();
  s->obj_size = s->object->get_size();
  // Preserve encrypted size before compression/decompression modifies s->obj_size
  // (needed for AEAD decrypt filter range clamping)
  encrypted_obj_size = s->obj_size;
  attrs = s->object->get_attrs();
  // 单段响应还需要总段数、段起点和完整对象大小。
  multipart_parts_count = read_op->params.parts_count;
  multipart_part_ofs = read_op->params.part_ofs;
  multipart_full_obj_size = read_op->params.full_obj_size;
  if (op_ret < 0)
    goto done_err;

  /* STAT ops don't need data, and do no i/o */
  // 仅查询对象状态时不构造数据传输链。
  if (get_type() == RGW_OP_STAT_OBJ) {
    return;
  }
  
  if (s->info.env->exists("HTTP_X_RGW_AUTH")) {
    op_ret = 0;
    goto done_err;
  }
  /* start gettorrent */
  if (get_torrent) {
    attr_iter = attrs.find(RGW_ATTR_CRYPT_MODE);
    if (attr_iter != attrs.end()) {
      std::string crypt_mode = attr_iter->second.to_str();
      // Block torrents for any SSE-C mode (SSE-C-AES256, SSE-C-AES256-GCM, etc.)
      // 使用客户密钥的对象不能走种子下载。
      if (crypt_mode.compare(0, 5, "SSE-C") == 0) {
        ldpp_dout(this, 0) << "ERROR: torrents are not supported for objects "
            "encrypted with SSE-C" << dendl;
        op_ret = -EINVAL;
        goto done_err;
      }
    }
    // read torrent info from attr
    bufferlist torrentbl;
    op_ret = rgw_read_torrent_file(this, s->object.get(), torrentbl, y);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to get_torrent_file ret= " << op_ret
                       << dendl;
      goto done_err;
    }
    op_ret = send_response_data(torrentbl, 0, torrentbl.length());
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to send_response_data ret= " << op_ret << dendl;
      goto done_err;
    }
    return;
  }
  /* end gettorrent */

  // run lua script on decompressed and decrypted data - first filter runs last
  // 脚本层先接近响应端安装，后面再接解压和解密层。
  op_ret = get_lua_filter(&run_lua, filter);
  if (run_lua != nullptr) {
    filter = run_lua.get();
  }
  if (op_ret < 0) {
    goto done_err;
  }

#ifdef WITH_ARROW_FLIGHT
  if (s->penv.flight_store) {
    if (ofs == 0) {
      // insert a GetObj_Filter to monitor and create flight
      flight_filter.emplace(s, filter);
      filter = &*flight_filter;
    }
  } else {
    ldpp_dout(this, 0) << "ERROR: flight_store not created in " << __func__ << dendl;
  }
#endif


  // 从对象属性恢复写入时保存的压缩块映射。
  op_ret = rgw_compression_info_from_attrset(attrs, need_decompress, cs_info);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to decode compression info, cannot decompress" << dendl;
    goto done_err;
  }

  // where encryption and compression are combined, compression was applied to
  // the data before encryption. if the system header rgwx-skip-decrypt is
  // present, we have to skip the decompression filter too
  encrypted = attrs.count(RGW_ATTR_CRYPT_MODE);

  // 需要保留密文时不对其直接执行解压。
  if (need_decompress && (!encrypted || !skip_decrypt)) {
    s->obj_size = cs_info.orig_size;
    s->object->set_obj_size(cs_info.orig_size);
    decompress.emplace(s->cct, &cs_info, partial_content, filter);
    filter = &*decompress;
  }

  handle_replication_status_header(this, y, attrs, s, lastmod);

  attr_iter = attrs.find(RGW_ATTR_OBJ_REPLICATION_TRACE);
  if (attr_iter != attrs.end()) {
    try {
      std::vector<rgw_zone_set_entry> zones;
      auto p = attr_iter->second.cbegin();
      decode(zones, p);
      // 目标已在复制轨迹内时返回未修改，避免重复向同一目的地复制。
      for (const auto& zone: zones) {
        if (zone == dst_zone_trace) {
          op_ret = -ERR_NOT_MODIFIED;
          ldpp_dout(this, 4) << "Object already has been copied to this destination. Returning "
            << op_ret << dendl;
          goto done_err;
        }
      }
    } catch (const buffer::error&) {}
  }

  // 需要正文的普通读取才尝试云端读穿。
  if (get_type() == RGW_OP_GET_OBJ && get_data) {
    std::optional<uint64_t> days;
    op_ret = handle_cloudtier_obj(s, this, driver, attrs, sync_cloudtiered, days, true, y);
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "Cannot get cloud tiered object: " << *s->object
                       <<". Failing with " << op_ret << dendl;
      goto done_err;
    }
    // If restore completed (via wait), invalidate cache and reload attrs
    if (op_ret == static_cast<int>(rgw::sal::RGWRestoreStatus::CloudRestored)) {
      // Invalidate cached state to force fresh read from RADOS with updated manifest
      // 恢复成功后废弃占位对象缓存，重新取得实际属性。
      s->object->invalidate();

      op_ret = s->object->get_obj_attrs(y, this);
      if (op_ret < 0) {
        ldpp_dout(this, 0) << "ERROR: failed to reload attrs after restore" << dendl;
        goto done_err;
      }
      attrs = s->object->get_attrs();
      // keep the original size that decompression already set up
      if (!decompress) {
        s->obj_size = s->object->get_size();
      }
    }
  }

  attr_iter = attrs.find(RGW_ATTR_USER_MANIFEST);
  // 动态清单交给前缀遍历路径，跳过展开时仍读清单自身。
  if (attr_iter != attrs.end() && !skip_manifest) {
    op_ret = handle_user_manifest(attr_iter->second.c_str(), y);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to handle user manifest ret="
		       << op_ret << dendl;
      goto done_err;
    }
    return;
  }

  attr_iter = attrs.find(RGW_ATTR_SLO_MANIFEST);
  // 静态清单按显式段列表读取，不使用动态前缀。
  if (attr_iter != attrs.end() && !skip_manifest) {
    is_slo = true;
    op_ret = handle_slo_manifest(attr_iter->second, y);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to handle slo manifest ret=" << op_ret
		       << dendl;
      goto done_err;
    }
    return;
  }

  /**
   * For AEAD encryption: use original size for Content-Length/ranges.
   * Key rule: compression active => never use AEAD decrypted fallback.
   * Use encrypted_obj_size (saved earlier) as the raw encrypted input.
   */
  if (encrypted && !skip_decrypt) {
    // 压缩对象已由压缩记录给出原始长度，避免重复扣除加密开销。
    if (need_decompress) {
      // compression active: cs_info.orig_size already set obj_size
    } else {
      // no compression: try ORIGINAL_SIZE, then decrypted fallback
      uint64_t size = 0;
      if (rgw_calc_aead_obj_size(this, attrs, encrypted_obj_size, false, &size)) {
        s->obj_size = size;
        s->object->set_obj_size(s->obj_size);
      }
    }
  }

  // for range requests with obj size 0
  // 零字节对象无法满足显式字节范围。
  if (range_str && !(s->obj_size)) {
    total_len = 0;
    op_ret = -ERANGE;
    goto done_err;
  }

  // 先确定客户端逻辑区间，再扩展到底层存储块。
  op_ret = s->object->range_to_ofs(s->obj_size, ofs, end);
  if (op_ret < 0)
    goto done_err;
  total_len = (ofs <= end ? end + 1 - ofs : 0);

  /* Check whether the object has expired. Swift API documentation
   * stands that we should return 404 Not Found in such case. */
  // 已过期对象即使底层尚未清理也按不存在应答。
  if (need_object_expiration() && s->object->is_expired()) {
    op_ret = -ENOENT;
    goto done_err;
  }

  /* Decode S3 objtags, if any */
  rgw_cond_decode_objtags(s, attrs);

  start = ofs;

  attr_iter = attrs.find(RGW_ATTR_MANIFEST);
  // 解密层置于解压层之前，逆转写入时的变换顺序。
  op_ret = this->get_decrypt_filter(&decrypt, filter,
                                    attr_iter != attrs.end() ? &(attr_iter->second) : nullptr);
  if (decrypt != nullptr) {
    filter = decrypt.get();
  }
  if (op_ret < 0) {
    goto done_err;
  }

  ofs_x = ofs;
  end_x = end;
  // 只调整实际迭代使用的副本，保留逻辑响应边界。
  filter->fixup_range(ofs_x, end_x);


  // 无需正文或区间为空时只完成响应头。
  if (!get_data || ofs > end) {
    send_response_data(bl, 0, 0);
    if (!get_data) {
      rgw::op_counters::inc(counters, l_rgw_op_head_obj, 1);
      rgw::op_counters::tinc(counters, l_rgw_op_head_obj_lat, s->time_elapsed());
    }
    return;
  }

  rgw::op_counters::inc(counters, l_rgw_op_get_obj_b, end-ofs);

  // 后端按物理区间迭代，通过过滤器交付逻辑字节。
  op_ret = read_op->iterate(this, ofs_x, end_x, filter, s->yield);

  if (op_ret >= 0)
    // 迭代成功仍要检查尾块刷新结果。
    op_ret = filter->flush();

  rgw::op_counters::tinc(counters, l_rgw_op_get_obj_lat, s->time_elapsed());

  if (op_ret < 0) {
    goto done_err;
  }

  // 发送空末块结束输出，错误统一进入协议错误响应。
  op_ret = send_response_data(bl, 0, 0);
  if (op_ret < 0) {
    goto done_err;
  }
  return;

done_err:
  send_response_data_error(y);
}

// 将范围及条件时间头转换为后端读参数。
int RGWGetObj::init_common()
{
  if (range_str) {
    /* range parsed error when prefetch */
    // 已在预取判断中解析的范围无需重复处理。
    if (!range_parsed) {
      int r = parse_range();
      if (r < 0)
        return r;
    }
  }
  if (if_mod) {
    if (parse_time(if_mod, &mod_time) < 0)
      return -EINVAL;
    mod_ptr = &mod_time;
  }

  if (if_unmod) {
    if (parse_time(if_unmod, &unmod_time) < 0)
      return -EINVAL;
    unmod_ptr = &unmod_time;
  }

  return 0;
}

// 列出所属桶使用用户范围的权限检查。
int RGWListBuckets::verify_permission(optional_yield y)
{
  rgw::Partition partition = rgw::Partition::aws;
  rgw::Service service = rgw::Service::s3;

  const std::string& tenant = s->auth.identity->get_tenant();
  if (!verify_user_permission(this, s, ARN(partition, service, "", tenant, "*"), rgw::IAM::s3ListAllMyBuckets, false)) {
    return -EACCES;
  }

  return 0;
}

int RGWGetUsage::verify_permission(optional_yield y)
{
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  return 0;
}

// 按所有者分页列桶，按需累计各放置策略下的用量。
void RGWListBuckets::execute(optional_yield y)
{
  bool done;
  bool started = false;
  uint64_t total_count = 0;

  const uint64_t max_buckets = s->cct->_conf->rgw_list_buckets_max_chunk;

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_list_buckets, 1);

  // 即使首批结果返回前出错，作用域守卫也会补齐响应的开始和结束。
  auto g = make_scope_guard([this, &started] {
      if (!started) {
        send_response_begin(false);
      }
      send_response_end();
    });

  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  // 支持账户元数据的协议先读取用户属性。
  if (supports_account_metadata()) {
    op_ret = s->user->read_attrs(this, s->yield);
    if (op_ret < 0) {
      return;
    }
  }

  /* We need to have stats for all our policies - even if a given policy
   * isn't actually used in a given account. In such situation its usage
   * stats would be simply full of zeros. */
  std::set<std::string> targets;
  driver->get_zone()->get_zonegroup().get_placement_target_names(targets);
  for (const auto& policy : targets) {
    policies_stats[policy] = {};
  }

  rgw::sal::BucketList listing;
  do {
    uint64_t read_count;
    // 区分零条、明确上限和不限量三种请求。
    if (limit == 0) {
      break;
    } else if (limit > 0) {
      read_count = min(limit - total_count, max_buckets);
    } else {
      read_count = max_buckets;
    }

    // 匿名请求跳过后端列桶并清空续列位置。
    if (s->auth.identity->is_anonymous()) {
      ldpp_dout(this, 20) << "skipping list_buckets() for anonymous user" << dendl;
      marker.clear();
      break;
    }

    // 按页请求后端列表，后续页使用返回的续列标记。
    op_ret = driver->list_buckets(this, s->owner.id, s->auth.identity->get_tenant(),
                                  marker, end_marker, read_count, should_get_stats(), listing, y);

    if (op_ret < 0) {
      /* hmm.. something wrong here.. the user was authenticated, so it
         should exist */
      ldpp_dout(this, 10) << "WARNING: failed on list_buckets owner="
			<< s->owner.id << dendl;
      break;
    }

    // 即使本页条目较少也使用后端给出的下一页位置。
    marker = listing.next_marker;

    for (const auto& ent : listing.buckets) {
      global_stats.bytes_used += ent.size;
      global_stats.bytes_used_rounded += ent.size_rounded;
      global_stats.objects_count += ent.count;

      /* operator[] still can create a new entry for storage policy seen
       * for first time. */
      auto& policy_stats = policies_stats[ent.placement_rule.to_str()];
      policy_stats.bytes_used += ent.size;
      policy_stats.bytes_used_rounded += ent.size_rounded;
      policy_stats.buckets_count++;
      policy_stats.objects_count += ent.count;
    }
    global_stats.buckets_count += listing.buckets.size();
    total_count += listing.buckets.size();

    // 达到请求上限或后端已无下一页时结束。
    done = (limit >= 0 && std::cmp_greater_equal(total_count, limit));

    // 首个成功页只开启一次响应，后续各页直接追加条目。
    if (!started) {
      send_response_begin(!listing.buckets.empty());
      started = true;
    }

    handle_listing_chunk(listing.buckets);
  } while (!marker.empty() && !done);
  
  rgw::op_counters::tinc(counters, l_rgw_op_list_buckets_lat, s->time_elapsed());
}

void RGWGetUsage::execute(optional_yield y)
{
  uint64_t start_epoch = 0;
  uint64_t end_epoch = (uint64_t)-1;
  op_ret = get_params(y);
  if (op_ret < 0)
    return;
    
  if (!start_date.empty()) {
    op_ret = utime_t::parse_date(start_date, &start_epoch, NULL);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to parse start date" << dendl;
      return;
    }
  }
    
  if (!end_date.empty()) {
    op_ret = utime_t::parse_date(end_date, &end_epoch, NULL);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to parse end date" << dendl;
      return;
    }
  }
     
  uint32_t max_entries = 1000;

  bool is_truncated = true;

  RGWUsageIter usage_iter;

  while (is_truncated) {
    if (s->bucket) {
      op_ret = s->bucket->read_usage(this, start_epoch, end_epoch, max_entries, &is_truncated,
				     usage_iter, usage);
    } else {
      op_ret = s->user->read_usage(this, start_epoch, end_epoch, max_entries, &is_truncated,
				   usage_iter, usage);
    }
    if (op_ret == -ENOENT) {
      op_ret = 0;
      is_truncated = false;
    }

    if (op_ret < 0) {
      return;
    }
  }

  op_ret = rgw_sync_all_stats(this, y, driver, s->user->get_id(),
                              s->user->get_tenant());
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to sync user stats" << dendl;
    return;
  }

  op_ret = rgw_user_get_all_buckets_stats(this, driver, s->user.get(), buckets_usage, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get user's buckets stats" << dendl;
    return;
  }

  ceph::real_time synced; // ignored
  ceph::real_time updated; // ignored
  op_ret = driver->load_stats(this, y, s->user->get_id(),
                              stats, synced, updated);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: can't read user header"  << dendl;
    return;
  }
  
  return;
}

// 账户状态请求依赖用户级读取权限。
int RGWStatAccount::verify_permission(optional_yield y)
{
  if (!verify_user_permission_no_policy(this, s, RGW_PERM_READ)) {
    return -EACCES;
  }

  return 0;
}

// 按页汇总账户下的桶，同时保留各放置规则的独立用量。
void RGWStatAccount::execute(optional_yield y)
{
  uint64_t max_buckets = s->cct->_conf->rgw_list_buckets_max_chunk;

  /* We need to have stats for all our policies - even if a given policy
   * isn't actually used in a given account. In such situation its usage
   * stats would be simply full of zeros. */
  std::set<std::string> names;
  driver->get_zone()->get_zonegroup().get_placement_target_names(names);
  // 预先登记所有放置目标，未使用的策略也能返回零值。
  for (const auto& policy : names) {
    policies_stats.emplace(policy, decltype(policies_stats)::mapped_type());
  }

  rgw::sal::BucketList listing;
  do {
    // 列桶时要求返回用量，续页继续使用上一次的标记。
    op_ret = driver->list_buckets(this, s->owner.id, s->auth.identity->get_tenant(),
                                  listing.next_marker, string(),
                                  max_buckets, true, listing, y);
    if (op_ret < 0) {
      /* hmm.. something wrong here.. the user was authenticated, so it
         should exist */
      ldpp_dout(this, 10) << "WARNING: failed on list_buckets owner="
			<< s->owner.id << " ret=" << op_ret << dendl;
      return;
    }

    // 原始字节数和取整后的用量分开累加，不能互相代替。
    for (const auto& ent : listing.buckets) {
      global_stats.bytes_used += ent.size;
      global_stats.bytes_used_rounded += ent.size_rounded;
      global_stats.objects_count += ent.count;

      /* operator[] still can create a new entry for storage policy seen
       * for first time. */
      // 按桶实际放置规则归类，允许遇到未预先登记的策略。
      auto& policy_stats = policies_stats[ent.placement_rule.to_str()];
      policy_stats.bytes_used += ent.size;
      policy_stats.bytes_used_rounded += ent.size_rounded;
      policy_stats.buckets_count++;
      policy_stats.objects_count += ent.count;
    }
    global_stats.buckets_count += listing.buckets.size();
  } while (!listing.next_marker.empty());
}

// 读取版本状态按桶资源及其标签授权。
int RGWGetBucketVersioning::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketVersioning)) {
    return -EACCES;
  }

  return 0;
}

// 在返回版本配置前准备桶响应信息。
void RGWGetBucketVersioning::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 从桶实例区分已启用、暂停和未开启的版本状态。
void RGWGetBucketVersioning::execute(optional_yield y)
{
  if (! s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  versioned = s->bucket->versioned();
  versioning_enabled = s->bucket->versioning_enabled();
  mfa_enabled = s->bucket->get_info().mfa_enabled();
}

// 变更版本管理需要桶级配置写权限。
int RGWSetBucketVersioning::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketVersioning)) {
    return -EACCES;
  }

  return 0;
}

// 在接收版本配置前按需发送继续响应。
void RGWSetBucketVersioning::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 校验对象锁和多因素认证约束后更新桶的版本标志。
void RGWSetBucketVersioning::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  if (! s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  // 开启对象锁的桶不能通过暂停版本管理绕过保护。
  if (s->bucket->get_info().obj_lock_enabled() && versioning_status != VersioningEnabled) {
    s->err.message = "bucket versioning cannot be disabled on buckets with object lock enabled";
    ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
    op_ret = -ERR_INVALID_BUCKET_STATE;
    return;
  }

  bool cur_mfa_status = s->bucket->get_info().mfa_enabled();

  // 仅在请求的多因素认证状态确实改变时要求验证。
  mfa_set_status &= (mfa_status != cur_mfa_status);

  if (mfa_set_status &&
      !s->mfa_verified) {
    op_ret = -ERR_MFA_REQUIRED;
    return;
  }
  //if mfa is enabled for bucket, make sure mfa code is validated in case versioned status gets changed
  // 桶已启用多因素认证时，实际改变暂停位也需要验证。
  if (cur_mfa_status) {
    bool req_versioning_status = false;
    //if requested versioning status is not the same as the one set for the bucket, return error
    if (versioning_status == VersioningEnabled) {
      req_versioning_status = (s->bucket->get_info().flags & BUCKET_VERSIONS_SUSPENDED) != 0;
    } else if (versioning_status == VersioningSuspended) {
      req_versioning_status = (s->bucket->get_info().flags & BUCKET_VERSIONS_SUSPENDED) == 0;
    }
    if (req_versioning_status && !s->mfa_verified) {
      op_ret = -ERR_MFA_REQUIRED;
      return;
    }
  }

  // 主区域接受配置后才开始本地桶实例写入。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  bool modified = mfa_set_status;

  // 冲突重试时重新应用认证和版本标志。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [&] {
      if (mfa_set_status) {
        if (mfa_status) {
          s->bucket->get_info().flags |= BUCKET_MFA_ENABLED;
        } else {
          s->bucket->get_info().flags &= ~BUCKET_MFA_ENABLED;
        }
      }

      // 启用版本时保留版本桶标志并清除暂停位。
      if (versioning_status == VersioningEnabled) {
	s->bucket->get_info().flags |= BUCKET_VERSIONED;
	s->bucket->get_info().flags &= ~BUCKET_VERSIONS_SUSPENDED;
        modified = true;
      // 暂停仍保留版本桶标志，因此追加写检查仍会拒绝。
      } else if (versioning_status == VersioningSuspended) {
	s->bucket->get_info().flags |= (BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED);
        modified = true;
      } else {
	return op_ret;
      }
      // 将桶属性和新的版本状态一起持久化。
      s->bucket->set_attrs(rgw::sal::Attrs(s->bucket_attrs));
      return s->bucket->put_info(this, false, real_time(), y);
    }, y);

  if (!modified) {
    return;
  }

  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket->get_name()
		     << " returned err=" << op_ret << dendl;
    return;
  }
}

int RGWGetBucketWebsite::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketWebsite)) {
    return -EACCES;
  }

  return 0;
}

void RGWGetBucketWebsite::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWGetBucketWebsite::execute(optional_yield y)
{
  if (!s->bucket->get_info().has_website) {
    op_ret = -ERR_NO_SUCH_WEBSITE_CONFIGURATION;
  }
}

int RGWSetBucketWebsite::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketWebsite)) {
    return -EACCES;
  }

  return 0;
}

void RGWSetBucketWebsite::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWSetBucketWebsite::execute(optional_yield y)
{
  op_ret = get_params(y);

  if (op_ret < 0)
    return;

  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << " forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
      s->bucket->get_info().has_website = true;
      s->bucket->get_info().website_conf = website_conf;
      op_ret = s->bucket->put_info(this, false, real_time(), y);
      return op_ret;
    }, y);

  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket->get_name()
        << " returned err=" << op_ret << dendl;
    return;
  }
}

int RGWDeleteBucketWebsite::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3DeleteBucketWebsite)) {
    return -EACCES;
  }

  return 0;
}

void RGWDeleteBucketWebsite::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWDeleteBucketWebsite::execute(optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: forward_to_master failed on bucket=" << s->bucket->get_name()
      << "returned err=" << op_ret << dendl;
    return;
  }
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
      s->bucket->get_info().has_website = false;
      s->bucket->get_info().website_conf = RGWBucketWebsiteConf();
      op_ret = s->bucket->put_info(this, false, real_time(), y);
      return op_ret;
    }, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket
        << " returned err=" << op_ret << dendl;
    return;
  }
}

// 查询桶状态按列桶动作检查权限。
int RGWStatBucket::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  // This (a HEAD request on a bucket) is governed by the s3:ListBucket permission.
  if (!verify_bucket_permission(this, s, rgw::IAM::s3ListBucket)) {
    return -EACCES;
  }

  return 0;
}

// 在读取桶状态前输出共用响应头。
void RGWStatBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// read the bucket's stats for RGWObjCategory::Main
// 从指定索引布局读取各类别统计，供桶状态和列表复用。
static int load_bucket_stats(const DoutPrefixProvider* dpp, optional_yield y,
                             rgw::sal::Bucket& bucket, RGWStorageStats& stats)
{
  const auto& index = bucket.get_info().layout.current_index;
  std::string bver, mver; // ignored
  std::map<RGWObjCategory, RGWStorageStats> categories;

  // 分片号为负表示查询整个索引的统计。
  int r = bucket.read_stats(dpp, y, index, -1, &bver, &mver, categories);
  if (r < 0) {
    return r;
  }
  // 对外统计只取主对象类别，不把所有内部类别相加。
  stats = categories[RGWObjCategory::Main];
  return 0;
}

// 确认桶存在后仅按请求需要加载统计。
void RGWStatBucket::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  if (report_stats) {
    op_ret = load_bucket_stats(this, y, *s->bucket, stats);
  }
}

// 先解析列举参数，让授权策略能约束可列举的键空间。
int RGWListBucket::verify_permission(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    return op_ret;
  }
  // 将非空前缀和分隔符分别作为策略条件。
  if (!prefix.empty())
    s->env.emplace("s3:prefix", prefix);

  if (!delimiter.empty())
    s->env.emplace("s3:delimiter", delimiter);

  // 把请求数量和无序模式也交给策略判断。
  s->env.emplace("s3:max-keys", std::to_string(max));

  // expose rgw's allow-unordered extension to policy evaluation
  s->env.emplace("rgw:allow-unordered", allow_unordered ? "true" : "false");

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  // 列出历史版本需要版本列表权限。
  if (!verify_bucket_permission(this,
                                s,
				list_versions ?
				rgw::IAM::s3ListBucketVersions :
				rgw::IAM::s3ListBucket)) {
    return -EACCES;
  }

  return 0;
}

// 把单页键数限制在零与配置上限之间，允许只探测不取条目。
int RGWListBucket::parse_max_keys()
{
  // Bound max value of max-keys to configured value for security
  // Bound min value of max-keys to '0'
  // Some S3 clients explicitly send max-keys=0 to detect if the bucket is
  // empty without listing any items.
  return parse_value_and_bound(max_keys, max, 0,
			g_conf().get_val<uint64_t>("rgw_max_listing_results"),
			default_max);
}

// 列举前完成桶响应准备。
void RGWListBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 从桶的列表接口获取名字与公共前缀，正文写入路径不直接生成列表。
void RGWListBucket::execute(optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  // 无索引桶明确拒绝列举，不能用列桶结果判断正文是否写入。
  if (const auto& current_index = s->bucket->get_info().layout.current_index;
      current_index.layout.type == rgw::BucketIndexType::Indexless) {
    s->err.message = "Indexless buckets cannot be listed";
    op_ret = -ERR_METHOD_NOT_ALLOWED;
    return;
  }

  // 无序列举不能同时按分隔符聚合公共前缀。
  if (allow_unordered && !delimiter.empty()) {
    ldpp_dout(this, 0) <<
      "ERROR: unordered bucket listing requested with a delimiter" << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 附加统计不可用时仍继续列举对象。
  if (need_container_stats()) {
    stats.emplace();
    if (int ret = load_bucket_stats(this, y, *s->bucket, *stats); ret < 0) {
      stats = std::nullopt; // just don't return stats
    }
  }

  // 将前缀、起止标记和版本模式传给后端限定本页范围。
  rgw::sal::Bucket::ListParams params;
  params.prefix = prefix;
  params.delim = delimiter;
  params.marker = marker;
  params.end_marker = end_marker;
  params.list_versions = list_versions;
  params.allow_unordered = allow_unordered;
  // 可选择只列单个索引分片。
  params.shard_id = shard_id;
  if (s->info.env->get_optional("HTTP_X_RGW_CACHE_REQUEST"))
    s->bucket->set_cache_request();

  rgw::sal::Bucket::ListResults results;

  // RADOS 列桶遇到待定索引项会核对实际对象状态，成功后才消费本页结果。
  op_ret = s->bucket->list(this, params, max, results, y);
  if (op_ret >= 0) {
    // 续列位置和截断标志都采用后端结果，不能仅按本页数量推断。
    next_marker = results.next_marker;
    is_truncated = results.is_truncated;
    objs = std::move(results.objs);
    common_prefixes = std::move(results.common_prefixes);
  }

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_list_obj, 1);
  rgw::op_counters::tinc(counters, l_rgw_op_list_obj_lat, s->time_elapsed());
}

// 查询桶所属位置也要通过资源标签及桶权限检查。
int RGWGetBucketLocation::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketLocation)) {
    return -EACCES;
  }

  return 0;
}

// 从账户资料取得建桶数量上限。
static int get_account_max_buckets(const DoutPrefixProvider* dpp,
                                   optional_yield y,
                                   rgw::sal::Driver* driver,
                                   const rgw_account_id& id,
                                   int32_t& max_buckets)
{
  RGWAccountInfo info;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;

  int ret = driver->load_account_by_id(dpp, y, id, info, attrs, objv);
  if (ret < 0) {
    ldpp_dout(dpp, 4) << "failed to load account owner: " << cpp_strerror(ret) << dendl;
    return ret;
  }

  max_buckets = info.max_buckets;
  return 0;
}

// list the user's buckets to check whether they're at their maximum
// 按桶所有者选择上限，逐页扣减已有桶数。
static int check_owner_max_buckets(const DoutPrefixProvider* dpp,
                                   rgw::sal::Driver* driver, req_state* s,
                                   optional_yield y)
{
  int32_t remaining = 0;

  const rgw_account_id* account = std::get_if<rgw_account_id>(&s->owner.id);
  // 所有者为账户时从账户资料读取上限，否则采用用户的桶数限制。
  if (account) {
    int ret = get_account_max_buckets(dpp, y, driver, *account, remaining);
    if (ret < 0) {
      return ret;
    }
  } else {
    remaining = s->user->get_max_buckets();
  }

  // 负数表示不限量，零表示没有可用名额。
  if (remaining < 0) { // unlimited
    return 0;
  }
  if (!remaining) {
    return -EPERM;
  }

  const uint64_t chunk_size = dpp->get_cct()->_conf->rgw_list_buckets_max_chunk;
  const std::string& tenant = s->auth.identity->get_tenant();

  rgw::sal::BucketList listing;
  do {
    size_t to_read = std::max<size_t>(chunk_size, remaining);

    // 逐页取回已有桶，剩余名额用完就可以提前拒绝。
    int ret = driver->list_buckets(dpp, s->owner.id, tenant, listing.next_marker,
                                   "", to_read, false, listing, y);
    if (ret < 0) {
      return ret;
    }

    remaining -= listing.buckets.size();
    if (remaining <= 0) {
      return -ERR_TOO_MANY_BUCKETS;
    }
  } while (!listing.next_marker.empty());

  return 0;
}

// 创建桶时按预期资源名授权，同时检查归属和公开访问限制。
int RGWCreateBucket::verify_permission(optional_yield y)
{
  /* This check is mostly needed for S3 that doesn't support account ACL.
   * Swift doesn't allow to delegate any permission to an anonymous user,
   * so it will become an early exit in such case. */
  // 匿名身份不能成为新桶所有者。
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  rgw_bucket bucket;
  bucket.name = s->bucket_name;
  bucket.tenant = s->bucket_tenant;
  ARN arn = ARN(bucket);
  if (!verify_user_permission(this, s, arn, rgw::IAM::s3CreateBucket, false)) {
    return -EACCES;
  }

  // CreateBucket doesn't call rgw_build_bucket_policies() to initialize this
  // 尚无目标桶时先按所有者取得公开访问约束。
  int r = read_public_access_conf(this, y, driver, s->owner.id, s->bucket_attrs,
                                  s->public_access_block);
  if (r < 0) {
    return -EACCES;
  }

  // reject public canned acls
  if (s->public_access_block.BlockPublicAcls &&
      (s->canned_acl == "public-read" ||
       s->canned_acl == "public-read-write" ||
       s->canned_acl == "authenticated-read")) {
    return -EACCES;
  }

  // 显式指定对象归属还需单独的归属配置权限。
  if (object_ownership) {
    // x-amz-object-ownership requires s3:PutBucketOwnershipControls permission
    if (!verify_user_permission(this, s, arn, rgw::IAM::s3PutBucketOwnershipControls, false)) {
      return -EACCES;
    }
  }

  // 身份租户与目标不同时进一步检查跨租户例外。
  if (s->auth.identity->get_tenant() != s->bucket_tenant) {
    //AssumeRole is meant for cross account access
    // 角色身份允许跨账户访问，其他身份不能在不同租户下建桶。
    if (s->auth.identity->get_identity_type() != TYPE_ROLE) {
      ldpp_dout(this, 10) << "user cannot create a bucket in a different tenant"
                        << " (user_id.tenant=" << s->user->get_tenant()
                        << " requested=" << s->bucket_tenant << ")"
                        << dendl;
      return -EACCES;
    }
  }

  // 资源授权通过后仍要检查所有者是否还有可创建的桶数。
  return check_owner_max_buckets(this, driver, s, y);
}

// 建桶前按请求需要发送继续响应。
void RGWCreateBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 对象元数据采用整体替换，旧自定义键列入删除集合。
static void prepare_add_del_attrs(const map<string, bufferlist>& orig_attrs,
                                  map<string, bufferlist>& out_attrs,
                                  map<string, bufferlist>& out_rmattrs)
{
  for (const auto& kv : orig_attrs) {
    const string& name = kv.first;

    /* Check if the attr is user-defined metadata item. */
    if (name.compare(0, sizeof(RGW_ATTR_META_PREFIX) - 1,
                     RGW_ATTR_META_PREFIX) == 0) {
      /* For the objects all existing meta attrs have to be removed. */
      out_rmattrs[name] = kv.second;
    // 未被新值覆盖的系统属性仍需保留。
    } else if (out_attrs.find(name) == std::end(out_attrs)) {
      out_attrs[name] = kv.second;
    }
  }
}

/* Fuse resource metadata basing on original attributes in @orig_attrs, set
 * of _custom_ attribute names to remove in @rmattr_names and attributes in
 * @out_attrs. Place results in @out_attrs.
 *
 * NOTE: it's supposed that all special attrs already present in @out_attrs
 * will be preserved without any change. Special attributes are those which
 * names start with RGW_ATTR_META_PREFIX. They're complement to custom ones
 * used for X-Account-Meta-*, X-Container-Meta-*, X-Amz-Meta and so on.  */
// 桶元数据按增量合并，仅移除显式指定的旧键。
static void prepare_add_del_attrs(const map<string, bufferlist>& orig_attrs,
                                  const set<string>& rmattr_names,
                                  map<string, bufferlist>& out_attrs)
{
  for (const auto& kv : orig_attrs) {
    const string& name = kv.first;

    /* Check if the attr is user-defined metadata item. */
    if (name.compare(0, strlen(RGW_ATTR_META_PREFIX),
                     RGW_ATTR_META_PREFIX) == 0) {
      /* For the buckets all existing meta attrs are preserved,
         except those that are listed in rmattr_names. */
      // 删除列表命中时也移除本轮待写入的同名值。
      if (rmattr_names.find(name) != std::end(rmattr_names)) {
        const auto aiter = out_attrs.find(name);

        if (aiter != std::end(out_attrs)) {
          out_attrs.erase(aiter);
        }
      } else {
        /* emplace() won't alter the map if the key is already present.
         * This behaviour is fully intensional here. */
        // 只补入缺失项，让请求中的新值优先。
        out_attrs.emplace(kv);
      }
    } else if (out_attrs.find(name) == std::end(out_attrs)) {
      out_attrs[name] = kv.second;
    }
  }
}


// 把协议解析得到的通用属性转换成存储属性。
static void populate_with_generic_attrs(const req_state * const s,
                                        map<string, bufferlist>& out_attrs)
{
  for (const auto& kv : s->generic_attrs) {
    bufferlist& attrbl = out_attrs[kv.first];
    const string& val = kv.second;
    attrbl.clear();
    attrbl.append(val.c_str(), val.size() + 1);
  }
}


// 从普通属性分离配额设置，避免同时存入两套表示。
static int filter_out_quota_info(std::map<std::string, bufferlist>& add_attrs,
                                 const std::set<std::string>& rmattr_names,
                                 RGWQuotaInfo& quota,
                                 bool * quota_extracted = nullptr)
{
  bool extracted = false;

  /* Put new limit on max objects. */
  auto iter = add_attrs.find(RGW_ATTR_QUOTA_NOBJS);
  std::string err;
  // 对象数限制必须能严格解析为十进制整数。
  if (std::end(add_attrs) != iter) {
    quota.max_objects =
      static_cast<int64_t>(strict_strtoll(iter->second.c_str(), 10, &err));
    if (!err.empty()) {
      return -EINVAL;
    }
    add_attrs.erase(iter);
    extracted = true;
  }

  /* Put new limit on bucket (container) size. */
  iter = add_attrs.find(RGW_ATTR_QUOTA_MSIZE);
  // 容量上限按字节保存，解析成功后从通用集合移走。
  if (iter != add_attrs.end()) {
    quota.max_size =
      static_cast<int64_t>(strict_strtoll(iter->second.c_str(), 10, &err));
    if (!err.empty()) {
      return -EINVAL;
    }
    add_attrs.erase(iter);
    extracted = true;
  }

  // 显式删除将对应限制重置为负一。
  for (const auto& name : rmattr_names) {
    /* Remove limit on max objects. */
    if (name.compare(RGW_ATTR_QUOTA_NOBJS) == 0) {
      quota.max_objects = -1;
      extracted = true;
    }

    /* Remove limit on max bucket size. */
    if (name.compare(RGW_ATTR_QUOTA_MSIZE) == 0) {
      quota.max_size = -1;
      extracted = true;
    }
  }

  /* Swift requires checking on raw usage instead of the 4 KiB rounded one. */
  // Swift 依据原始用量检查配额，任一正上限即可启用限制。
  quota.check_on_raw = true;
  quota.enabled = quota.max_size > 0 || quota.max_objects > 0;

  // 可选输出区分显式修改额度与沿用原配置。
  if (quota_extracted) {
    *quota_extracted = extracted;
  }

  return 0;
}


static void filter_out_website(std::map<std::string, ceph::bufferlist>& add_attrs,
                               const std::set<std::string>& rmattr_names,
                               RGWBucketWebsiteConf& ws_conf)
{
  std::string lstval;

  /* Let's define a mapping between each custom attribute and the memory where
   * attribute's value should be stored. The memory location is expressed by
   * a non-const reference. */
  const auto mapping  = {
    std::make_pair(RGW_ATTR_WEB_INDEX,     std::ref(ws_conf.index_doc_suffix)),
    std::make_pair(RGW_ATTR_WEB_ERROR,     std::ref(ws_conf.error_doc)),
    std::make_pair(RGW_ATTR_WEB_LISTINGS,  std::ref(lstval)),
    std::make_pair(RGW_ATTR_WEB_LIST_CSS,  std::ref(ws_conf.listing_css_doc)),
    std::make_pair(RGW_ATTR_SUBDIR_MARKER, std::ref(ws_conf.subdir_marker))
  };

  for (const auto& kv : mapping) {
    const char * const key = kv.first;
    auto& target = kv.second;

    auto iter = add_attrs.find(key);

    if (std::end(add_attrs) != iter) {
      /* The "target" is a reference to ws_conf. */
      target = iter->second.c_str();
      add_attrs.erase(iter);
    }

    if (rmattr_names.count(key)) {
      target = std::string();
    }
  }

  if (! lstval.empty()) {
    ws_conf.listing_enabled = boost::algorithm::iequals(lstval, "true");
  }
}

// 在目标区域组内选择放置规则并检查用户是否可用。
int select_bucket_placement(const DoutPrefixProvider* dpp,
                                   const RGWZoneGroup& zonegroup,
                                   const RGWUserInfo& user,
                                   rgw_placement_rule& rule)
{
  std::string_view selected = "requested";

  // select placement: requested rule > user default > zonegroup default
  // 未指定规则名时依次继承用户默认和区域组默认。
  if (rule.name.empty()) {
    selected = "user-default";
    rule.inherit_from(user.default_placement);
    if (rule.name.empty()) {
      selected = "zonegroup-default";
      rule.inherit_from(zonegroup.default_placement);
      if (rule.name.empty()) {
        ldpp_dout(dpp, 0) << "ERROR: misconfigured zonegroup " << zonegroup.id
            << ", default placement should not be empty" << dendl;
        return -ERR_ZONEGROUP_DEFAULT_PLACEMENT_MISCONFIGURATION;
      }
    }
  }

  // look up the zonegroup placement target
  auto target = zonegroup.placement_targets.find(rule.name);
  // 选中的规则必须在目标区域组注册。
  if (target == zonegroup.placement_targets.end()) {
    ldpp_dout(dpp, 0) << "could not find " << selected << " placement target "
        << rule.name << " within zonegroup" << dendl;
    return -ERR_INVALID_LOCATION_CONSTRAINT;
  }

  // check the user's permission tags
  // 放置目标还可能要求用户具备特定标签。
  if (!target->second.user_permitted(user.placement_tags)) {
    ldpp_dout(dpp, 0) << "user not permitted to use placement rule "
        << target->first << dendl;
    return -EPERM;
  }

  ldpp_dout(dpp, 20) << "using " << selected << " placement target "
      << rule.name << dendl;
  return 0;
}

// 把 Swift 容器元数据与桶配置放进同一次可重试更新。
int put_swift_bucket_metadata(const DoutPrefixProvider* dpp,
                              req_state* s,
                              RGWAccessControlPolicy& policy,
                              bool const has_policy,
                              uint32_t policy_rw_mask,
                              const RGWCORSConfiguration& cors_config,
                              bool const has_cors,
                              std::optional<std::string> swift_ver_location,
                              const std::set<std::string>& rmattr_names,
                              optional_yield y) {
  std::map<std::string, ceph::bufferlist> attrs;
  // 用户元数据解析失败时不能继续覆盖原属性。
  int op_ret = rgw_get_request_metadata(dpp, s->cct, s->info, attrs, false);
  if (op_ret < 0) {
    return op_ret;
  }

  return retry_raced_bucket_write(
      dpp, s->bucket.get(),
      [s, has_policy, policy_rw_mask, &policy, cors_config, has_cors, &attrs,
       dpp, rmattr_names, swift_ver_location] {
        /* Encode special metadata first as we're using std::map::emplace under
         * the hood. This method will add the new items only if the map doesn't
         * contain such keys yet. */
        // 仅在请求带有新策略时替换访问控制信息。
        if (has_policy) {
          if (s->dialect.compare("swift") == 0) {
            rgw::swift::merge_policy(policy_rw_mask, s->bucket_acl, policy);
          }
          buffer::list bl;
          policy.encode(bl);
          attrs.emplace(RGW_ATTR_ACL, std::move(bl));
        }

        // 跨域配置作为独立的编码属性保存。
        if (has_cors) {
          buffer::list bl;
          cors_config.encode(bl);
          attrs.emplace(RGW_ATTR_CORS, std::move(bl));
        }

        /* It's supposed that following functions WILL NOT change any
         * special attributes (like RGW_ATTR_ACL) if they are already
         * present in attrs. */
        prepare_add_del_attrs(s->bucket_attrs, rmattr_names, attrs);
        populate_with_generic_attrs(s, attrs);

        /* According to the Swift's behaviour and its container_quota
         * WSGI middleware implementation: anyone with write permissions
         * is able to set the bucket quota. This stays in contrast to
         * account quotas that can be set only by clients holding
         * reseller admin privileges. */
        // 配额进入桶实例信息，不能只更新用户属性。
        int ret = filter_out_quota_info(attrs, rmattr_names,
                                        s->bucket->get_info().quota);
        if (ret < 0) {
          return ret;
        }

        // 修改版本存放位置时同步更新 Swift 版本开关。
        if (swift_ver_location) {
          s->bucket->get_info().swift_ver_location = *swift_ver_location;
          s->bucket->get_info().swift_versioning =
              (!swift_ver_location->empty());
        }

        /* Web site of Swift API. */
        filter_out_website(attrs, rmattr_names,
                           s->bucket->get_info().website_conf);
        s->bucket->get_info().has_website =
            !s->bucket->get_info().website_conf.is_empty();

        /* Setting attributes also stores the provided bucket info. Due
         * to this fact, the new quota settings can be serialized with
         * the same call. */
        // 一次写回合并后的属性和桶实例配置，避免分两次修改版本。
        s->bucket->set_attrs(attrs);
        constexpr bool exclusive = false;  // overwrite
        constexpr ceph::real_time no_set_mtime{};
        return s->bucket->put_info(dpp, exclusive, no_set_mtime, s->yield);
      },
      y);
}

// 按默认配置决定新桶是否禁止使用客户提供的加密密钥。
static void set_default_bucket_encryption(
    CephContext* cct, rgw::sal::Attrs& attrs)
{
  if (cct->_conf->rgw_s3_block_sse_c_by_default) {
    RGWBucketEncryptionConfig config(
        std::vector<std::string>{"SSE-C"});
    config.encode(attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY]);
  }
}

// 解析建桶位置和放置规则，区分同名桶复用与真正的新建。
void RGWCreateBucket::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  const rgw::SiteConfig& site = *s->penv.site;
  const std::optional<RGWPeriod>& period = site.get_period();
  const RGWZoneGroup& my_zonegroup = site.get_zonegroup();
  const std::string rgwx_zonegroup = s->info.args.get(RGW_SYS_PARAM_PREFIX "zonegroup");
  const RGWZoneGroup* bucket_zonegroup = &my_zonegroup;

  // Validate LocationConstraint if it's provided and enforcement is strict
  // 严格模式下先把请求中的区域名称解析为区域组。
  if (!location_constraint.empty() && !relaxed_region_enforcement) {
    if (period) {
      auto location_iter = period->period_map.zonegroups_by_api.find(location_constraint);
      if (location_iter == period->period_map.zonegroups_by_api.end()) {
        ldpp_dout(this, 0) << "location constraint (" << location_constraint
            << ") can't be found." << dendl;
        op_ret = -ERR_INVALID_LOCATION_CONSTRAINT;
        s->err.message = fmt::format("The {} location constraint is not valid.",
                                     location_constraint);
        return;
      }
      bucket_zonegroup = &location_iter->second;
    } else if (location_constraint != my_zonegroup.api_name) { // if we don't have a period, we can only use the current zonegroup - so check if the location matches by api name here
      ldpp_dout(this, 0) << "location constraint (" << location_constraint
          << ") doesn't match zonegroup (" << my_zonegroup.api_name << ")" << dendl;
      op_ret = -ERR_ILLEGAL_LOCATION_CONSTRAINT_EXCEPTION;
      s->err.message = fmt::format("The {} location constraint is incompatible "
                                   "for the region specific endpoint this request was sent to.",
                                   location_constraint);
      return;
    }
  }
  // If it's a system request, use the provided zonegroup if available
  else if (s->system_request && !rgwx_zonegroup.empty()) {
    // 在当前周期查找选定的区域组，不能使用未知组创建桶。
    if (period) {
      auto zonegroup_iter = period->period_map.zonegroups.find(rgwx_zonegroup);
      if (zonegroup_iter == period->period_map.zonegroups.end()) {
        ldpp_dout(this, 0) << "could not find zonegroup " << rgwx_zonegroup
            << " in current period" << dendl;
        op_ret = -ENOENT;
        return;
      }
      bucket_zonegroup = &zonegroup_iter->second;
    }
  }

  const bool enforce_location_match =
    !period ||               // No period: no multisite, so no need to enforce location match.
    !s->system_request ||    // All user requests are enforced to match zonegroup's location.
    !my_zonegroup.is_master; // but if it's a system request (forwarded) only allow remote creation on master zonegroup.
  // 要求位置匹配时拒绝发往错误区域组的请求。
  if (enforce_location_match && !my_zonegroup.equals(bucket_zonegroup->get_id())) {
    ldpp_dout(this, 0) << "location constraint (" << bucket_zonegroup->api_name
        << ") doesn't match zonegroup (" << my_zonegroup.api_name << ")" << dendl;
    op_ret = -ERR_ILLEGAL_LOCATION_CONSTRAINT_EXCEPTION;
    s->err.message = fmt::format("The {} location constraint is incompatible "
                                 "for the region specific endpoint this request was sent to.",
                                 bucket_zonegroup->api_name);
    return;
  }

  // Set the final zonegroup ID
  createparams.zonegroup_id = bucket_zonegroup->id;

  // select and validate the placement target
  // 明确区域组后再选择该组允许的放置目标。
  op_ret = select_bucket_placement(this, *bucket_zonegroup, s->user->get_info(),
                                   createparams.placement_rule);
  if (op_ret < 0) {
    return;
  }

  // 目标属于本区域组时还要确认本地具备相应存储配置。
  if (my_zonegroup.equals(bucket_zonegroup->get_id())) {
    // look up the zone placement pool
    createparams.zone_placement = rgw::find_zone_placement(
        this, site.get_zone_params(), createparams.placement_rule);
    if (!createparams.zone_placement) {
      op_ret = -ERR_INVALID_LOCATION_CONSTRAINT;
      return;
    }
  }

  // read the bucket info if it exists
  // 重查同名桶，只有不存在才按新建继续。
  op_ret = driver->load_bucket(this, rgw_bucket(s->bucket_tenant, s->bucket_name),
                               &s->bucket, y);
  if (op_ret < 0 && op_ret != -ENOENT)
    return;
  s->bucket_exists = (op_ret != -ENOENT);
  ceph_assert(s->bucket); // creates handle even on ENOENT

  if (s->bucket_exists) {
    const RGWBucketInfo& info = s->bucket->get_info();

    // 非系统请求不能借重复建桶改变所属区域组。
    if (!s->system_request && createparams.zonegroup_id != info.zonegroup) {
      s->err.message = "Cannot modify existing bucket's zonegroup";
      op_ret = -EEXIST;
      return;
    }

    if (!createparams.swift_ver_location) {
      createparams.swift_ver_location = info.swift_ver_location;
    }

    // don't allow changes to placement
    // 原放置规则无法由重复创建请求替换。
    if (createparams.placement_rule != info.placement_rule) {
      s->err.message = "Cannot modify existing bucket's placement rule";
      op_ret = -EEXIST;
      return;
    }

    // prevent re-creation with different index type or shard count
    // 显式请求的索引类型或分片数与当前布局不符时按同名冲突退出。
    if ((createparams.index_type && *createparams.index_type !=
         info.layout.current_index.layout.type) ||
        (createparams.index_shards && *createparams.index_shards !=
         info.layout.current_index.layout.normal.num_shards)) {
      s->err.message =
          "Cannot modify existing bucket's index type or shard count";
      op_ret = -EEXIST;
      return;
    }

    // don't allow changes to object lock
    // 已有桶的对象锁状态也必须与请求一致。
    if (createparams.obj_lock_enabled != info.obj_lock_enabled()) {
      s->err.message = "Cannot modify existing bucket's object lock";
      op_ret = -EEXIST;
      return;
    }

    // don't allow changes to the acl policy
    RGWAccessControlPolicy old_policy;
    // 取出原 ACL 判断此次创建是否试图改变授权。
    int r = rgw_op_get_bucket_policy_from_attr(this, s->cct, driver, info.owner,
                                               s->bucket->get_attrs(),
                                               old_policy, y);
    if (r >= 0 && old_policy != policy) {
      s->err.message = "Cannot modify existing access control policy";
      op_ret = -EEXIST;
      return;
    }

    // For s3::CreateBucket just return back if bucket exists, as we do not allow
    // any changes in bucket config param. need_metadata_upload() is always false
    // for S3, so use the check to decide if its s3 request and not swift request.
    // 不支持附带元数据更新时直接报告桶已存在。
    if (!need_metadata_upload()) {
      op_ret = -ERR_BUCKET_EXISTS;
      return;
    } else {
      // For swift, update the bucket metadata and do not call createbucket.
      // Swift 允许在既有容器上更新元数据。
      op_ret = put_swift_bucket_metadata(
          this, s, policy, has_policy, policy_rw_mask, cors_config, has_cors,
          createparams.swift_ver_location, rmattr_names, y);
      return;
    }
  }

  s->bucket_owner = policy.get_owner();
  createparams.owner = s->bucket_owner.id;

  buffer::list aclbl;
  policy.encode(aclbl);
  createparams.attrs[RGW_ATTR_ACL] = std::move(aclbl);

  if (has_cors) {
    buffer::list corsbl;
    cors_config.encode(corsbl);
    createparams.attrs[RGW_ATTR_CORS] = std::move(corsbl);
  }

  // 显式的对象归属配置随新桶属性持久化。
  if (object_ownership) {
    rgw::s3::OwnershipControls controls;
    controls.object_ownership = *object_ownership;
    encode(controls, createparams.attrs[RGW_ATTR_OWNERSHIP_CONTROLS]);
  } // TODO: config option to set default ownership when not requested

  if (need_metadata_upload()) {
    /* It's supposed that following functions WILL NOT change any special
     * attributes (like RGW_ATTR_ACL) if they are already present in attrs. */
    op_ret = rgw_get_request_metadata(this, s->cct, s->info,
                                      createparams.attrs, false);
    if (op_ret < 0) {
      return;
    }
    prepare_add_del_attrs(s->bucket_attrs, rmattr_names, createparams.attrs);
    populate_with_generic_attrs(s, createparams.attrs);

    RGWQuotaInfo quota;
    // 把容量限制从普通元数据中分离到创建参数。
    op_ret = filter_out_quota_info(createparams.attrs, rmattr_names, quota);
    if (op_ret < 0) {
      return;
    }
    createparams.quota = quota;

    /* Web site of Swift API. */
    RGWBucketInfo& info = s->bucket->get_info();
    filter_out_website(createparams.attrs, rmattr_names, info.website_conf);
    info.has_website = !info.website_conf.is_empty();
  }

  set_default_bucket_encryption(s->cct, createparams.attrs);

  // 非主区域先向元数据主区域申请权威桶身份。
  if (!driver->is_meta_master()) {
    // apply bucket creation on the master zone first
    JSONParser jp;
    op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                           &in_data, &jp, s->info, s->err, y);
    if (op_ret < 0) {
      return;
    }

    RGWBucketInfo master_info;
    // 从主区域响应还原桶信息，避免各区域独立生成桶标识。
    JSONDecoder::decode_json("bucket_info", master_info, &jp);

    // update params with info from the master
    // 本地创建沿用主区域的标识、配额、锁状态和创建时间。
    createparams.marker = master_info.bucket.marker;
    createparams.bucket_id = master_info.bucket.bucket_id;
    createparams.zonegroup_id = master_info.zonegroup;
    createparams.obj_lock_enabled = master_info.obj_lock_enabled();
    createparams.quota = master_info.quota;
    createparams.creation_time = master_info.creation_time;
  }

  ldpp_dout(this, 10) << "user=" << s->user << " bucket=" << s->bucket << dendl;
  // 由桶驱动根据确定后的参数创建本地实例。
  op_ret = s->bucket->create(this, createparams, y);

  /* continue if EEXIST and create_bucket will fail below.  this way we can
   * recover from a partial create by retrying it. */
  ldpp_dout(this, 20) << "Bucket::create() returned ret=" << op_ret << " bucket=" << s->bucket << dendl;
} /* RGWCreateBucket::execute() */

// 删桶前按桶标签检查删除权限。
int RGWDeleteBucket::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3DeleteBucket)) {
    return -EACCES;
  }

  return 0;
}

// 删除前输出目标桶的响应信息。
void RGWDeleteBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 由桶所属区域组确认桶为空，再协调主区域和本地删除。
void RGWDeleteBucket::execute(optional_yield y)
{
  if (s->bucket_name.empty()) {
    op_ret = -EINVAL;
    return;
  }

  if (!s->bucket_exists) {
    ldpp_dout(this, 0) << "ERROR: bucket " << s->bucket_name << " not found" << dendl;
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  const bool own_bucket = s->penv.site->get_zonegroup().get_id() == s->bucket->get_info().zonegroup;

  // 归属按区域组判断，与请求者是否为桶所有者无关。
  if (own_bucket) {
    // only if we own the bucket
    // 同步统计失败只警告，检查桶是否为空失败则必须中止。
    op_ret = s->bucket->sync_owner_stats(this, y, nullptr);
    if (op_ret < 0) {
      ldpp_dout(this, 1) << "WARNING: failed to sync user stats before bucket delete: op_ret= " << op_ret << dendl;
    }

    op_ret = s->bucket->check_empty(this, y);
    if (op_ret < 0) {
      return;
    }
  }

  // 主区域拒绝删除时不继续清除本地资源。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    if (op_ret == -ENOENT) {
      /* adjust error, we want to return with NoSuchBucket and not
       * NoSuchKey */
      op_ret = -ERR_NO_SUCH_BUCKET;
    }
    return;
  }

  // 仅由所属区域组移除桶级加密密钥。
  if (own_bucket) {
    op_ret = rgw_remove_sse_s3_bucket_key(s, y);
    if (op_ret != 0) {
        // do nothing; it will already have been logged
    }
  }

  // 不递归清理对象，删除竞争返回取消时按成功收尾。
  op_ret = s->bucket->remove(this, false, y);
  if (op_ret < 0 && op_ret == -ECANCELED) {
      // lost a race, either with mdlog sync or another delete bucket operation.
      // in either case, we've already called ctl.bucket->unlink_bucket()
      op_ret = 0;
  }


  // 删除后的日志使用独立返回码，避免覆盖原操作结果。
  auto ret = rgw::bucketlogging::log_record(driver,
      rgw::bucketlogging::LoggingType::Standard,
      s->object.get(),
      s,
      canonical_name(),
      "",
      s->object ? s->object->get_size() : 0,
      this,
      y,
      true,
      false,
      true);
  if (ret  < 0) {
    ldpp_dout(this, 5) << "WARNING: in Standard mode, bucket delete operation ignores bucket logging failure: " << ret << dendl;
 }
  log_op = false;

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_del_bucket, 1);
  rgw::op_counters::tinc(counters, l_rgw_op_del_bucket_lat, s->time_elapsed());

  return;
}

// 在授权前拆出复制源和目标写入参数，让两端策略各自看到正确的资源。
int RGWPutObj::init_processing(optional_yield y) {
  // writes don't target the version named by a versionId param. execute()
  // gives versioning-enabled buckets a new version, others get the null version
  // 清掉请求中指定的目标版本，写入实例由执行阶段按桶状态选择。
  s->object->clear_instance();

  // 先还原路径转义，范围头仍按字节区间单独解析。
  copy_source = url_decode(s->info.env->get("HTTP_X_AMZ_COPY_SOURCE", ""));
  copy_source_range = s->info.env->get("HTTP_X_AMZ_COPY_SOURCE_RANGE");
  size_t pos;
  int ret;

  /* handle x-amz-copy-source */
  std::string_view cs_view(copy_source);
  // 即使头值为空也要走格式校验，不能退回普通上传。
  if (s->info.env->exists("HTTP_X_AMZ_COPY_SOURCE")) {
    if (cs_view.starts_with('/'))
      cs_view.remove_prefix(1);
    copy_source_bucket_name = std::string(cs_view);
    // 只用第一个斜杠分桶，后续斜杠属于对象名。
    pos = copy_source_bucket_name.find("/");
    if (pos == std::string::npos) {
      ret = -EINVAL;
      ldpp_dout(this, 5) << "x-amz-copy-source bad format" << dendl;
      return ret;
    }
    copy_source_object_name =
      copy_source_bucket_name.substr(pos + 1, copy_source_bucket_name.size());
    copy_source_bucket_name = copy_source_bucket_name.substr(0, pos);
#define VERSION_ID_STR "?versionId="
    // 从源键末尾分离版本选择器，避免把查询串当作键的一部分。
    pos = copy_source_object_name.find(VERSION_ID_STR);
    if (pos != std::string::npos) {
      copy_source_version_id =
        copy_source_object_name.substr(pos + sizeof(VERSION_ID_STR) - 1);
      copy_source_object_name =
        copy_source_object_name.substr(0, pos);
    }
    // 去掉版本后必须仍有源对象名。
    if (copy_source_object_name.empty()) {
      //means copy_source_object_name is empty string so the url is formatted badly
      ret = -EINVAL;
      ldpp_dout(this, 5) << "x-amz-copy-source bad format" << dendl;
      return ret;
    }
    // 冒号限定的是源桶租户，省略时沿用请求身份的租户。
    pos = copy_source_bucket_name.find(":");
    if (pos == std::string::npos) {
      // if tenant is not specified in x-amz-copy-source, use tenant of the requester
      copy_source_tenant_name = s->auth.identity->get_tenant();
    } else {
      copy_source_tenant_name = copy_source_bucket_name.substr(0, pos);
      copy_source_bucket_name = copy_source_bucket_name.substr(pos + 1, copy_source_bucket_name.size());
      // 显式指定租户也不能省略桶名。
      if (copy_source_bucket_name.empty()) {
        ret = -EINVAL;
        ldpp_dout(this, 5) << "source bucket name is empty" << dendl;
        return ret;
      }
    }
    std::unique_ptr<rgw::sal::Bucket> bucket;
    // 用源租户定位桶，目标桶的策略不能替代源端读授权。
    ret = driver->load_bucket(this, rgw_bucket(copy_source_tenant_name,
                                               copy_source_bucket_name),
                              &bucket, y);
    if (ret < 0) {
      ldpp_dout(this, 5) << __func__ << "(): load_bucket() returned ret=" << ret << dendl;
      // 把桶查找失败与后续找不到对象区分开。
      if (ret == -ENOENT) {
        ret = -ERR_NO_SUCH_BUCKET;
      }
      return ret;
    }
    // 临时桶句柄即将释放，保留重建源对象和读取策略所需的两组信息。
    copy_source_bucket_info = bucket->get_info();
    copy_source_bucket_attrs = bucket->get_attrs();

    /* handle x-amz-copy-source-range */
    // 只有提供范围头才覆盖默认区间，整对象的末字节稍后从源状态取得。
    if (copy_source_range) {
      string range = copy_source_range;
      pos = range.find("bytes=");
      // 单位前缀必须从首字符开始。
      if (pos == std::string::npos || pos != 0) {
        ret = -EINVAL;
        ldpp_dout(this, 5) << "x-amz-copy-source-range bad format" << dendl;
        return ret;
      }
      /* 6 is the length of "bytes=" */
      range = range.substr(pos + 6);
      // 连字符分隔两个包含在范围内的字节位置。
      pos = range.find("-");
      if (pos == std::string::npos) {
        ret = -EINVAL;
        ldpp_dout(this, 5) << "x-amz-copy-source-range bad format" << dendl;
        return ret;
      }
      string first = range.substr(0, pos);
      string last = range.substr(pos + 1);
      // 拒绝数字以外的字符，这项检查本身不会排除空串。
      if (first.find_first_not_of("0123456789") != std::string::npos ||
	  last.find_first_not_of("0123456789") != std::string::npos) {
        ldpp_dout(this, 5) << "x-amz-copy-source-range bad format not an integer" << dendl;
        ret = -EINVAL;
        return ret;
      }
      // 按十进制转换，两个端点相等时仍要复制一个字节。
      copy_source_range_fst = strtoull(first.c_str(), NULL, 10);
      copy_source_range_lst = strtoull(last.c_str(), NULL, 10);
      if (copy_source_range_fst > copy_source_range_lst) {
        ret = -ERANGE;
        ldpp_dout(this, 5) << "x-amz-copy-source-range bad format first number bigger than second" << dendl;
        return ret;
      }
    }
  } /* copy_source */

  // 先让协议层解析上传参数和 ACL，再判断是否允许公开授权。
  ret = get_params(y);
  if (ret < 0) {
    ldpp_dout(this, 20) << "get_params() returned ret=" << ret << dendl;
    return ret;
  }

  // 桶禁止公开 ACL 时，在接收正文之前拒绝请求。
  if (s->public_access_block.BlockPublicAcls && policy.is_public(this)) {
    return -EACCES;
  }

  // 协议支持配额时由通用初始化装入有效限额，稍后按实际写入量检查。
  return RGWOp::init_processing(y);
}

// 复制上传要同时具备读源对象和写目标键的权限。
int RGWPutObj::verify_permission(optional_yield y)
{
  if (! copy_source.empty()) {

    RGWAccessControlPolicy cs_acl;
    boost::optional<Policy> policy;
    // 用初始化时保存的桶信息和源版本构造独立读句柄。
    auto cs_bucket = driver->get_bucket(copy_source_bucket_info);
    auto cs_object = cs_bucket->get_object(rgw_obj_key(copy_source_object_name,
                                                       copy_source_version_id));
    // 对源对象启用原子读检查并提示预取，目标对象仍用于写入。
    cs_object->set_atomic(true);
    cs_object->set_prefetch_data();

    /* check source object permissions */
    // 读取源对象 ACL 和源桶策略，失败时不能沿用目标端权限。
    int ret = read_obj_policy(this, driver, s, copy_source_bucket_info, copy_source_bucket_attrs, cs_acl, nullptr,
                              policy, cs_bucket.get(), cs_object.get(), y, true);
    if (ret < 0) {
      return ret;
    }

    RGWAccessControlPolicy cs_bucket_acl;
    // 单独还原源桶 ACL，供对象权限检查一起评估。
    ret = rgw_op_get_bucket_policy_from_attr(this, s->cct, driver,
                                             copy_source_bucket_info.owner,
                                             copy_source_bucket_attrs, cs_bucket_acl, y);
    if (ret < 0) {
      return ret;
    }

    // add source object tags for permission evaluation
    // 仅在策略引用标签条件时把源标签放进共享的请求环境。
    auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, policy, s->iam_identity_policies, s->session_policies);
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, cs_object.get(), has_s3_existing_tag, has_s3_resource_tag);

    // 指定版本后检查版本读取权限，普通读取授权未必足够。
    const auto action = copy_source_version_id.empty() ?
        rgw::IAM::s3GetObject :
        rgw::IAM::s3GetObjectVersion;

    // 按源对象资源名结合身份策略、会话策略和源端 ACL 判断。
    if (!verify_object_permission(this, s, cs_object->get_obj(),
                                  s->user_acl, cs_bucket_acl, cs_acl,
                                  policy, s->iam_identity_policies,
                                  s->session_policies, action)) {
      return -EACCES;
    }

    // 复用请求环境校验目标前，撤下刚加入的源标签。
    rgw_iam_remove_objtags(this, s, cs_object.get(), has_s3_existing_tag, has_s3_resource_tag);
  }

  // 把显式授权头和预设 ACL 都交给目标策略匹配。
  rgw_add_grant_to_iam_environment(s->env, s);

  rgw_add_to_iam_environment(s->env, "s3:x-amz-acl", s->canned_acl);

  // 请求要写入的标签与已有对象标签使用不同的条件键。
  for (const auto& kv: obj_tags.get_tags()) {
    rgw_add_to_iam_environment(s->env, "s3:RequestObjectTag/"+kv.first, kv.second);
  }

  // add server-side encryption headers
  // 让目标策略可以限制本次写入的加密方式。
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);

  // Add bucket tags for authorization
  // 目标资源标签从桶读取，不沿用复制源条件。
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  // 即使源端可读，仍须对目标键授予写入权限。
  if (!verify_bucket_permission(this, s, ARN(s->object->get_obj()),
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  return 0;
}


// 进入实际收数前执行桶和对象操作共用的响应准备。
void RGWPutObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 把复制源的读取回调接到当前上传操作的分段缓冲。
class RGWPutObj_CB : public RGWGetObj_Filter
{
  // 借用发起读取的操作，回调随本次范围读取结束。
  RGWPutObj *op;
public:
  // 保存接收明文片段的上传操作。
  explicit RGWPutObj_CB(RGWPutObj *_op) : op(_op) {}
  ~RGWPutObj_CB() override {}

  // 只转交过滤器标出的有效窗口，底层块可能覆盖更大范围。
  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override {
    return op->get_data_cb(bl, bl_ofs, bl_len);
  }
};

// 按回调顺序拼接同一轮范围读取返回的多个片段。
int RGWPutObj::get_data_cb(bufferlist& bl, off_t bl_ofs, off_t bl_len)
{
  bufferlist bl_tmp;
  // 从块内字节偏移开始截取，不能直接追加整块。
  bl.begin(bl_ofs).copy(bl_len, bl_tmp);

  bl_aux.append(bl_tmp);

  // 返回此次接收的字节数，累计长度由缓冲区记录。
  return bl_len;
}

// 以源对象逻辑字节闭区间读取，向目标写入链交付还原后的内容。
int RGWPutObj::get_data(const off_t fst, const off_t lst, bufferlist& bl)
{
  RGWPutObj_CB cb(this);
  // 从接收端向外组装读过滤器，后接入的解密层最先接触存储数据。
  RGWGetObj_Filter* filter = &cb;
  boost::optional<RGWGetObj_Decompress> decompress;
  std::unique_ptr<RGWGetObj_Filter> decrypt;
  RGWCompressionInfo cs_info;
  map<string, bufferlist> attrs;
  int ret = 0;

  uint64_t obj_size;
  int64_t new_ofs, new_end;

  // 保留调用方的逻辑区间，让过滤器只改本次底层读取边界。
  new_ofs = fst;
  new_end = lst;

  // 每轮按同一源键和版本建立读操作。
  auto bucket = driver->get_bucket(copy_source_bucket_info);
  auto obj = bucket->get_object(rgw_obj_key(copy_source_object_name,
                                            copy_source_version_id));
  auto read_op = obj->get_read_op();

  // 准备成功后才能依赖对象大小和编码属性。
  ret = read_op->prepare(s->yield, this);
  if (ret < 0)
    return ret;

  obj_size = obj->get_size();
  // 保存变换前的密文字节数，供没有压缩信息时推算明文长度。
  uint64_t encrypted_size = obj_size; // capture before any mutation

  bool need_decompress;
  // 压缩属性损坏时无法可靠定位原始字节，按读错误退出。
  op_ret = rgw_compression_info_from_attrset(obj->get_attrs(), need_decompress, cs_info);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to decode compression info" << dendl;
    return -EIO;
  }

  bool partial_content = true;
  // 以压缩记录中的原长校验范围，并让解压层裁出所需片段。
  if (need_decompress)
  {
    obj_size = cs_info.orig_size;
    decompress.emplace(s->cct, &cs_info, partial_content, filter);
    filter = &*decompress;
  }

  // 有布局清单时一并提供给解密层，用于识别分段边界。
  auto attr_iter = obj->get_attrs().find(RGW_ATTR_MANIFEST);
  op_ret = this->get_decrypt_filter(&decrypt,
                                    filter,
                                    obj->get_attrs(),
                                    attr_iter != obj->get_attrs().end() ? &(attr_iter->second) : nullptr);
  // 解密结果交给已装好的解压层或最终回调。
  if (decrypt != nullptr) {
    filter = decrypt.get();
  }
  if (op_ret < 0) {
    return op_ret;
  }

  /**
   * For AEAD encryption: adjust obj_size for range validation.
   * Key rule: compression active => never use AEAD decrypted fallback.
   */
  if (decrypt != nullptr) {
    if (need_decompress) {
      // compression active: cs_info.orig_size already set obj_size
    } else {
      // no compression: try ORIGINAL_SIZE, then decrypted fallback (safe)
      uint64_t size = 0;
      // 仅在没有解压层时用加密属性或密文长度修正逻辑大小。
      if (rgw_calc_aead_obj_size(this, obj->get_attrs(), encrypted_size,
                                obj->get_attrs().count(RGW_ATTR_COMPRESSION), &size)) {
        obj_size = size;
      }
    }
  }

  // 按逻辑长度规范化区间，非法起点在访问数据前返回。
  ret = obj->range_to_ofs(obj_size, new_ofs, new_end);
  if (ret < 0)
    return ret;

  // 让各层把逻辑区间扩展到实际需要读取的存储块。
  filter->fixup_range(new_ofs, new_end);
  // 迭代期间回调把还原的有效字节累积到操作缓冲。
  ret = read_op->iterate(this, new_ofs, new_end, filter, s->yield);

  // 读取失败时保留原错误，成功时还要检查过滤器尾块。
  if (ret >= 0)
    ret = filter->flush();

  // 移走已收集的片段，调用方必须先检查返回码再消费。
  bl.claim_append(bl_aux);

  return ret;
}

// special handling for compression type = "random" with multipart uploads
// 随机压缩策略下，同次分段上传要能重现相同的算法选择。
static CompressorRef get_compressor_plugin(const req_state *s,
                                           const std::string& compression_type)
{
  // 显式算法名可以直接交给插件工厂。
  if (compression_type != "random") {
    return Compressor::create(s->cct, compression_type);
  }

  bool is_multipart{false};
  const auto& upload_id = s->info.args.get("uploadId", &is_multipart);

  // 普通上传无需在多个请求间保持选择一致。
  if (!is_multipart) {
    return Compressor::create(s->cct, compression_type);
  }

  // use a hash of the multipart upload id so all parts use the same plugin
  // 用上传标识而非分段号选算法，选中无压缩时不建过滤器。
  const auto alg = std::hash<std::string>{}(upload_id) % Compressor::COMP_ALG_LAST;
  if (alg == Compressor::COMP_ALG_NONE) {
    return nullptr;
  }
  return Compressor::create(s->cct, alg);
}

// 仅在配置和下载方式允许时收集种子文件所需的分片信息。
auto RGWPutObj::get_torrent_filter(rgw::sal::DataProcessor* cb)
    -> std::optional<RGWPutObj_Torrent>
{
  auto& conf = get_cct()->_conf;
  if (!conf->rgw_torrent_flag) {
    return std::nullopt; // torrent generation disabled
  }
  const auto max_len = conf->rgw_torrent_max_size;
  const auto piece_len = conf->rgw_torrent_sha_unit;
  // 最大长度或分片长度为零都无法启用这条路径。
  if (!max_len || !piece_len) {
    return std::nullopt; // invalid configuration
  }
  // 使用客户密钥的对象无法通过种子提供所需密钥。
  if (crypt_http_responses.count("x-amz-server-side-encryption-customer-algorithm")) {
    return std::nullopt; // downloading the torrent would require customer keys
  }
  return RGWPutObj_Torrent{cb, max_len, piece_len};
}

// 让写入脚本在处理完当前块后继续调用下游处理器。
int RGWPutObj::get_lua_filter(std::unique_ptr<rgw::sal::DataProcessor>* filter, rgw::sal::DataProcessor* cb)
{
  return make_lua_data_filter<rgw::lua::RGWPutObjFilter>(
    s, this, rgw::lua::context::putData, *filter, cb);
}

// Content-MD5 is the standard base64 encoding of the object's 16-byte MD5
// digest (RFC 1864). ceph_unarmor() also accepts the URL-safe alphabet and
// stops at the first '='-padded group without rejecting any trailing
// characters, so a decoded length of 16 is not enough: require the header to
// match the digest's canonical base64 encoding as well.
// 同时检查摘要字节数和标准编码，防止宽松解码接受多余字符。
static bool decode_content_md5(std::string_view b64,
                               char (&bin)[CEPH_CRYPTO_MD5_DIGESTSIZE + 1])
{
  // 解码结果必须恰好占十六字节，缓冲中的额外空间不属于摘要。
  if (ceph_unarmor(bin, std::end(bin), b64.data(), b64.data() + b64.size())
          != CEPH_CRYPTO_MD5_DIGESTSIZE) {
    return false;
  }
  // base64 of a 16-byte digest is 24 characters, with no line break
  constexpr int canonical_len = 4 * ((CEPH_CRYPTO_MD5_DIGESTSIZE + 2) / 3);
  char canonical[canonical_len];
  // 将结果重新编码并逐字比较，连填充后的尾随内容也要拒绝。
  ceph_armor(canonical, std::end(canonical),
             bin, bin + CEPH_CRYPTO_MD5_DIGESTSIZE);
  return b64 == std::string_view(canonical, canonical_len);
}

// 按上传类型选写入器，流式送入正文，校验通过后才交给后端完成。
void RGWPutObj::execute(optional_yield y)
{
  // 请求摘要先解码为二进制，再与本地摘要按十六进制文本比较。
  char supplied_md5_bin[CEPH_CRYPTO_MD5_DIGESTSIZE + 1];
  std::string supplied_md5;
  supplied_md5.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  std::string calc_md5;
  calc_md5.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  bufferlist bl, aclbl, bs;
  int len;
  
  off_t fst;
  off_t lst;

  auto counters = rgw::op_counters::get(s);

  // 大对象清单默认跳过正文摘要累积，显式摘要头会重新开启它。
  bool need_calc_md5 = (dlo_manifest == NULL) && (slo_info == NULL);
  rgw::op_counters::inc(counters, l_rgw_op_put_obj, 1);

  // report latency on return
  // 作用域结束时统一计时，提前返回的失败请求也会经过这里。
  auto put_lat = make_scope_guard([&] {
      rgw::op_counters::tinc(counters, l_rgw_op_put_obj_lat, s->time_elapsed());
    });

  // 空目标沿用参数错误，缺桶则另报桶不存在。
  op_ret = -EINVAL;
  if (rgw::sal::Object::empty(s->object.get())) {
    return;
  }

  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  // 读取系统请求携带的逻辑头序号和版本，供普通写入器使用。
  op_ret = get_system_versioning_params(s, &olh_epoch, &version_id);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "get_system_versioning_params() returned ret="
		      << op_ret << dendl;
    return;
  }

  // 即使写入清单，客户指定的正文摘要也必须核验。
  if (supplied_md5_b64) {
    need_calc_md5 = true;

    ldpp_dout(this, 15) << "supplied_md5_b64=" << supplied_md5_b64 << dendl;
    // 编码无效可立即拒绝，内容不符则要等数据全部读完。
    if (!decode_content_md5(supplied_md5_b64, supplied_md5_bin)) {
      op_ret = -ERR_INVALID_DIGEST;
      return;
    }

    // 将合法的二进制期望值转成与计算结果相同的表示。
    buf_to_hex(std::span{supplied_md5_bin, CEPH_CRYPTO_MD5_DIGESTSIZE}, std::back_inserter(supplied_md5));
    ldpp_dout(this, 15) << "supplied_md5=" << supplied_md5 << dendl;
  }

  // 只有预知请求长度才提前查配额，实际收数后还会再查。
  if (!chunked_upload) { /* with chunked upload we don't know how big is the upload.
                            we also check sizes at the end anyway */
    op_ret = s->bucket->check_quota(this, quota, s->content_length, y);
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "check_quota() returned ret=" << op_ret << dendl;
      return;
    }
  }

  // 若协议层还提供了实体标签，这里会覆盖前面保存的期望文本。
  if (supplied_etag) {
    supplied_md5 = supplied_etag;
  }

  // 上传标识决定是否只写一个分段，优先于追加模式。
  const bool multipart = !multipart_upload_id.empty();

  /* Handle object versioning of Swift API. */
  // 单个分段不替换最终对象，跳过旧版本的 Swift 备份。
  if (! multipart) {
    op_ret = s->object->swift_versioning_copy(s->owner, s->user->get_id(),
                                              this, s->yield);
    if (op_ret < 0) {
      return;
    }
  }

  // make reservation for notification if needed
  // 通知句柄保留到写入结束，预留和确认分别位于正文处理的两侧。
  std::unique_ptr<rgw::sal::Notification> res
		     = driver->get_notification(
		       s->object.get(), s->src_object.get(), s,
		       rgw::notify::ObjectCreatedPut, y);
  // 只有非分段请求在此预留通知，预留失败就不启动写入器。
  if(!multipart) {
    op_ret = res->publish_reserve(this, &obj_tags);
    if (op_ret < 0) {
      return;
    }
  }

  // create the object processor
  // 请求独占写入器，RADOS 写入器析构时等数据写结束，再尝试删除仍在清单中的对象。
  std::unique_ptr<rgw::sal::Writer> processor;

  // 默认使用请求的目标放置规则，分段上传要改用初始化时的规则。
  rgw_placement_rule *pdest_placement = &s->dest_placement;

  s->object->set_trace(s->trace->GetContext());

  if (multipart) {
    std::unique_ptr<rgw::sal::MultipartUpload> upload;
    // 对象名和上传标识共同定位上传会话。
    upload = s->bucket->get_multipart_upload(s->object->get_name(),
					 multipart_upload_id);
    // 从会话取回放置规则，若完成或中止已移除会话则停止写段。
    op_ret = upload->get_info(this, s->yield, &pdest_placement);

    s->trace->SetAttribute(tracing::rgw::UPLOAD_ID, multipart_upload_id);
    multipart_trace = tracing::rgw::tracer.add_span(name(), upload->get_trace());

    if (op_ret < 0) {
      if (op_ret != -ENOENT) {
        ldpp_dout(this, 0) << "ERROR: get_multipart_info returned " << op_ret << ": " << cpp_strerror(-op_ret) << dendl;
      } else {// -ENOENT: raced with upload complete/cancel, no need to spam log
        ldpp_dout(this, 20) << "failed to get multipart info (returned " << op_ret << ": " << cpp_strerror(-op_ret) << "): probably raced with upload complete / cancel" << dendl;
      }
      return;
    }

    // 各段沿用初始化时确定的校验算法及组合方式。
    multipart_cksum_type = upload->cksum_type;
    multipart_cksum_flags = upload->cksum_flags;

    /* upload will go out of scope, so copy the dest placement for later use */
    // 把规则复制到请求状态并重定向指针，避免会话句柄离开作用域后悬空。
    s->dest_placement = *pdest_placement;
    pdest_placement = &s->dest_placement;
    ldpp_dout(this, 20) << "dest_placement for part=" << *pdest_placement << dendl;
    // 单段写入器只提交这一段，RADOS 独占创建段头遇到重名时会换随机前缀再试一次。
    processor = upload->get_writer(this, s->yield, s->object.get(),
				   s->owner, pdest_placement,
				   multipart_part_num, multipart_part_str);
  } else if(append) {
    // 追加检查桶是否曾启用版本管理，暂停版本管理也不能走此分支。
    if (s->bucket->versioned()) {
      op_ret = -ERR_INVALID_BUCKET_STATE;
      return;
    }
    // RADOS 准备追加时按已有计费字节数核对位置，新对象只能从零开始。
    processor = driver->get_append_writer(this, s->yield, s->object.get(),
					 s->owner,
					 pdest_placement, s->req_id, position,
					 &cur_accounted_size);
  } else {
    // 普通写入只在版本管理启用时选择非空的新实例。
    if (s->bucket->versioning_enabled()) {
      // 系统请求已有版本时沿用，否则生成实例并保存响应所需的版本号。
      if (!version_id.empty()) {
        s->object->set_instance(version_id);
      } else {
	s->object->gen_rand_obj_instance_name();
        version_id = s->object->get_instance();
      }
    } else {
      // get_obj_attrs() sets the current version as the instance, so reading
      // the attrs (for a notification metadata filter, or for policy tag
      // conditions) may have pinned it. without versioning enabled, write
      // the null version
      // 清除先前读属性可能固定的实例，让本次写入指向空版本。
      s->object->clear_instance();
    }
    // 普通 PUT 交给驱动创建原子写入器，RADOS 用请求标识标记本次写入，POSIX 则写临时文件。
    processor = driver->get_atomic_writer(this, s->yield, s->object.get(),
					 s->owner,
					 pdest_placement, olh_epoch, s->req_id);
  }
  // 带缓存请求头时把标志传给目标对象。
  if (s->info.env->get_optional("HTTP_X_RGW_CACHE_REQUEST"))
    s->object->set_cache_request();

  // RADOS 原子写在这里确定条带布局，头尾分池或禁用内联时，正文全部写到尾部。
  op_ret = processor->prepare(s->yield);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "processor->prepare() returned ret=" << op_ret
		      << dendl;
    return;
  }
  // 源端游标限定复制区间，普通上传保留默认零值并以请求体结束为准。
  fst = copy_source_range_fst;
  lst = copy_source_range_lst;
  if (!copy_source.empty()) {
    auto bucket = driver->get_bucket(copy_source_bucket_info);
    auto obj = bucket->get_object(rgw_obj_key(copy_source_object_name,
                                              copy_source_version_id));

    // 授权后重新获取源状态，确认当前仍有可复制的数据。
    op_ret = obj->load_obj_state(this, s->yield);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "ERROR: get copy source obj state returned with error" << op_ret << dendl;
      return;
    }
    bufferlist bl;
    // 检查布局清单以区分云端占位对象与已恢复数据。
    if (obj->get_attr(RGW_ATTR_MANIFEST, bl)) {
      RGWObjManifest m;
      try{
        decode(m, bl);
        // a temporarily restored object keeps the cloud tier type, but only
        // the stub left by a transition has no data
        // 同时满足云分层和本地长度为零才按占位对象拒绝。
        if (m.is_tier_type_s3() && obj->get_size() == 0) {
          op_ret = -ERR_INVALID_OBJECT_STATE;
          s->err.message = "This object was transitioned to cloud-s3";
          ldpp_dout(this, 4) << "Cannot copy cloud tiered object. Failing with "
                         << op_ret << dendl;
          return;
        }
      // 空清单不触发云分层拒绝，其他解码异常也只记录警告。
      } catch (const buffer::end_of_buffer&) {
        // ignore empty manifest; it's not cloud-tiered
      } catch (const std::exception& e) {
        ldpp_dout(this, 1) << "WARNING: failed to decode object manifest for "
            << *s->object << ": " << e.what() << dendl;
      }
    }

    // 成功载入状态仍可能表示源键不存在。
    if (!obj->exists()){
      op_ret = -ENOENT;
      return;
    }
    // 未指定范围时按逻辑计费长度计算闭区间末端。
    if (!copy_source_range) {
      lst = obj->get_accounted_size() - 1;
    }
  }

  // no filters by default
  // 初始入口直达写入器，每装一层就用新层替换入口。
  rgw::sal::DataProcessor *filter = processor.get();

  // 按最终放置规则取压缩策略，分段可能使用会话保存的目标。
  const auto& compression_type = driver->get_compression_type(*pdest_placement);
  CompressorRef plugin;
  // 可选过滤器由当前操作栈持有，入口指针只指向其中已启用的层。
  std::optional<RGWPutObj_Compress> compressor;
  std::optional<RGWPutObj_Torrent> torrent;

  /* XXX Cksum::DigestVariant was designed to avoid allocation, but going with
   * factory method to avoid issues with move assignment when wrapped */
  std::unique_ptr<rgw::putobj::RGWPutObj_Cksum> cksum_filter;
  std::unique_ptr<rgw::sal::DataProcessor> encrypt;
  std::unique_ptr<rgw::sal::DataProcessor> run_lua;

  /* data processor filters--last filter runs first */
  // 追加绕过整个过滤器组，普通上传和分段都可进入。
  if (!append) { // compression and encryption only apply to full object uploads
    // 先把加密层接到写入器，后装的压缩层才能先处理明文。
    op_ret = get_encrypt_filter(&encrypt, filter);
    if (op_ret < 0) {
      return;
    }
    if (encrypt != nullptr) {
      filter = &*encrypt;
    }
    // a zonegroup feature is required to combine compression and encryption
    const RGWZoneGroup& zonegroup = s->penv.site->get_zonegroup();
    // 已启用加密时，区域组还须支持压缩与加密组合。
    const bool compress_encrypted = zonegroup.supports(rgw::zone_features::compress_encrypted);
    if (compression_type != "none" &&
        (encrypt == nullptr || compress_encrypted)) {
      plugin = get_compressor_plugin(s, compression_type);
      // 插件不可用时保留原链继续上传，不会记录压缩布局。
      if (!plugin) {
        ldpp_dout(this, 1) << "Cannot load plugin for compression type "
            << compression_type << dendl;
      } else {
        // 压缩层把输出交给加密层或直接交给写入器。
        compressor.emplace(s->cct, plugin, filter);
        filter = &*compressor;
        // always send incompressible hint when rgw is itself doing compression
        // 提示底层避免重复压缩，实际是否压缩要等数据处理完再判断。
        s->object->set_compressed();
      }
    }
    // 种子过滤器在存储变换前观察内容。
    if (torrent = get_torrent_filter(filter); torrent) {
      filter = &*torrent;
    }
    /* checksum lua filters must run before compression and encryption
     * filters, checksum first (probably?) */
    // 脚本装载失败会中止写入，没有脚本时保持原入口。
    op_ret = get_lua_filter(&run_lua, filter);
    if (op_ret < 0) {
      return;
    }
    if (run_lua) {
      filter = &*run_lua;
    }
    /* optional streaming checksum */
    try {
      // 根据请求和分段会话构建可选校验层。
      cksum_filter =
	rgw::putobj::RGWPutObj_Cksum::Factory(
               filter, *s->info.env,
	       multipart_cksum_type,
	       multipart_cksum_flags);
    // 将工厂的异常转为操作错误码，尚未开始读取正文。
    } catch (const rgw::io::Exception& e) {
      op_ret = -e.code().value();
      return;
    }

    // 校验层最后装入，因而最先收到每个输入块。
    if (cksum_filter) {
      filter = &*cksum_filter;
    }
  } /* !append */

  std::string rdma_descr;
  bool rdma_put = false;
  auto* cuobj_srv = RGWCuObjServer::get_instance();
  // An RDMA token without a usable cuObject server was already rejected in
  // RGWPutObj_ObjStore_S3::get_params().
  // 复制源优先走对象读取，只有可用的传输服务才能接收令牌。
  if (cuobj_srv && cuobj_srv->is_available() && copy_source.empty()) {
    auto rdma_token = s->info.env->get_optional("HTTP_X_AMZ_RDMA_TOKEN");
    if (rdma_token) {
      rdma_descr = *rdma_token;
      rdma_put = true;
    }
  }

  if (rdma_put) {
    // 从描述符取得总字节数，零值按无效参数拒绝。
    size_t total = RGWCuObjServer::parse_rdma_descriptor_size(rdma_descr);
    if (total == 0) {
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: failed to parse size from RDMA descriptor" << dendl;
      op_ret = -EINVAL;
      return;
    }
    ldpp_dout(this, 20) << "rgw_cuobj: RDMA PUT size=" << total
                        << " from descriptor" << dendl;
    // 申请能容纳整次传输的缓冲，资源不足时返回服务不可用。
    auto* rbuf = cuobj_srv->acquire_buffer(total);
    if (!rbuf) {
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: no RDMA buffer available for "
                         << total << " bytes" << dendl;
      op_ret = -ERR_SERVICE_UNAVAILABLE;
      return;
    }

    // 从客户端取回完整数据后再切块送入公共写入链。
    ssize_t rdma_ret = cuobj_srv->rdma_read_from_client(s->object->get_name(), rbuf, 0, total, rdma_descr);
    if (rdma_ret < 0) {
      // 读失败先归还缓冲，保留参数错误并将其他失败归为输入输出错误。
      cuobj_srv->release_buffer(rbuf);
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: RDMA read failed: " << rdma_ret << dendl;
      op_ret = (rdma_ret == -EINVAL) ? -EINVAL : -EIO;
      return;
    }
    // 短读也要释放缓冲，不能把已读前缀当作完整对象。
    if (static_cast<size_t>(rdma_ret) != total) {
      cuobj_srv->release_buffer(rbuf);
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: short RDMA read: " << rdma_ret
                        << " of " << total << " bytes" << dendl;
      op_ret = -EIO;
      return;
    }

    tracepoint(rgw_op, before_data_transfer, s->req_id.c_str());
    uint64_t chunk_size = s->cct->_conf->rgw_max_chunk_size;
    uint64_t data_ofs = 0;
    uint64_t rdma_total = static_cast<uint64_t>(rdma_ret);
    // 按配置的最大块字节数切分，最后一轮只取剩余部分。
    while (data_ofs < rdma_total) {
      size_t clen = std::min(chunk_size, rdma_total - data_ofs);
      bufferlist data;
      // 将当前窗口复制进独立数据块，缓冲稍后可归还给传输服务。
      data.append(static_cast<char*>(rbuf->ptr) + data_ofs, clen);

      // 摘要覆盖过滤器变换前的输入字节。
      if (need_calc_md5) {
        hash.Update(reinterpret_cast<const unsigned char*>(data.c_str()), data.length());
      }

      // 移交块所有权，链中任一层失败都要归还传输缓冲。
      op_ret = filter->process(std::move(data), ofs);
      if (op_ret < 0) {
        cuobj_srv->release_buffer(rbuf);
        ldpp_dout(this, 0) << "rgw_cuobj: ERROR: filter->process() returned ret=" << op_ret << dendl;
        return;
      }
      // 只有整块被接受才推进目标偏移和传输缓冲游标。
      ofs += clen;
      data_ofs += clen;
    }
    tracepoint(rgw_op, after_data_transfer, s->req_id.c_str(), ofs);

    // 空块通知各层输出尾部，即使刷新失败也要归还缓冲。
    op_ret = filter->process({}, ofs);
    cuobj_srv->release_buffer(rbuf);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "rgw_cuobj: ERROR: filter->process() returned ret=" << op_ret << dendl;
      return;
    }
    // 单独记录远程传输字节数，并把逻辑长度同步给目标对象。
    s->obj_size = ofs;
    s->rdma_bytes_transferred = ofs;
    s->object->set_obj_size(ofs);
  } else {
    tracepoint(rgw_op, before_data_transfer, s->req_id.c_str());
    // 每轮从请求体或源对象取得一块，两条路径共用后续写入和校验。
    do {
      bufferlist data;
      // 源游标越过闭区间末端时无需再发起范围读。
      if (fst > lst)
        break;
      if (copy_source.empty()) {
        // 由具体协议实现读取下一块，请求体结束以零长度表示。
        len = get_data(data);
      } else {
        // 单轮读取不越过源末字节，减一是因为两端都包含在内。
        off_t cur_lst = min<off_t>(fst + s->cct->_conf->rgw_max_chunk_size - 1, lst);
        op_ret = get_data(fst, cur_lst, data);
        if (op_ret < 0)
          return;
        // 按实际还原的字节数推进源游标，并补计复制产生的正文长度。
        len = data.length();
        s->content_length += len;
        fst += len;
      }
      // 负值保留读取错误，零值则进入正常刷新流程。
      if (len < 0) {
        op_ret = len;
        ldpp_dout(this, 20) << "get_data() returned ret=" << op_ret << dendl;
        return;
      } else if (len == 0) {
        break;
      }

      // 在移交缓冲之前按输入顺序累计摘要。
      if (need_calc_md5) {
        hash.Update((const unsigned char *)data.c_str(), data.length());
      }

      // RADOS 原子写可暂存首块并异步写尾部，处理链返回成功时数据仍可能在途。
      op_ret = filter->process(std::move(data), ofs);
      // 处理链报错时不能继续推进偏移，也不能调用写入器完成接口。
      if (op_ret < 0) {
        ldpp_dout(this, 20) << "processor->process() returned ret="
            << op_ret << dendl;
        return;
      }

      // 按输入字节数推进，压缩或加密后的存储长度由下游维护。
      ofs += len;
    } while (len > 0);
    tracepoint(rgw_op, after_data_transfer, s->req_id.c_str(), ofs);

    // flush any data in filters
    // 空块让各层排出暂存数据，随后才检查实际收到的字节数是否符合声明。
    op_ret = filter->process({}, ofs);
    if (op_ret < 0) {
      return;
    }

    // 已知长度与实际收数不符时按请求超时退出，不调用完成接口。
    if (!chunked_upload && ofs != s->content_length) {
      op_ret = -ERR_REQUEST_TIMEOUT;
      return;
    }
    // 保存本次写入的逻辑字节数，供配额和后端计费使用。
    s->obj_size = ofs;
    s->object->set_obj_size(ofs);
  }

  /* For AEAD modes, ensure ORIGINAL_SIZE is set now that final size is known.
   * This handles cases where size was unknown at encryption setup:
   * - Chunked uploads without x-amz-decoded-content-length
   * - Copy-source-range operations
   * Without this, bucket index would get size=0 for chunked AEAD uploads. */
  {
    const auto mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
    if (is_aead_mode(mode)) {
      // 仅补齐此前未知的明文长度，避免索引将分块上传计为零字节。
      if (attrs.find(RGW_ATTR_CRYPT_ORIGINAL_SIZE) == attrs.end()) {
        set_attr(attrs, RGW_ATTR_CRYPT_ORIGINAL_SIZE, std::to_string(s->obj_size));
      }
    }
  }

  rgw::op_counters::inc(counters, l_rgw_op_put_obj_b, s->obj_size);

  // 收完正文才能完成依赖载荷的签名检查，失败时停止提交。
  op_ret = do_aws4_auth_completion();
  if (op_ret < 0) {
    return;
  }

  // 用实际逻辑长度复查配额，也覆盖最初无法预检的分块上传。
  op_ret = s->bucket->check_quota(this, quota, s->obj_size, y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "second check_quota() returned op_ret=" << op_ret << dendl;
    return;
  }

  // 结束摘要计算，后续按请求头决定是否进行比较。
  hash.Final(m);

  // 只有确实产生压缩数据才记录算法、原长和块映射。
  if (compressor && compressor->is_compressed()) {
    bufferlist tmp;
    RGWCompressionInfo cs_info;
    assert(plugin != nullptr);
    // plugin exists when the compressor does
    // coverity[dereference:SUPPRESS]
    cs_info.compression_type = plugin->get_type_name();
    cs_info.orig_size = s->obj_size;
    cs_info.compressor_message = compressor->get_compressor_message();
    // 移交压缩块边界，后续范围读取靠它定位存储区间。
    cs_info.blocks = std::move(compressor->get_compression_blocks());
    encode(cs_info, tmp);
    attrs[RGW_ATTR_COMPRESSION] = tmp;
    ldpp_dout(this, 20) << "storing " << RGW_ATTR_COMPRESSION
        << " with type=" << cs_info.compression_type
        << ", orig_size=" << cs_info.orig_size
        << ", compressor_message=" << cs_info.compressor_message
        << ", blocks=" << cs_info.blocks.size() << dendl;
  }
  if (torrent) {
    // 生成种子后仅把非空结果写入扩展属性。
    auto bl = torrent->bencode_torrent(s->object->get_name());
    if (bl.length()) {
      ldpp_dout(this, 20) << "storing " << bl.length()
         << " bytes of torrent info in " << RGW_ATTR_TORRENT << dendl;
      attrs[RGW_ATTR_TORRENT] = std::move(bl);
    }
  }

  buf_to_hex(m, std::back_inserter(calc_md5));

  // 先以计算出的摘要作为本次写入的实体标签。
  etag = calc_md5;

  // 头部格式已经通过校验，此处拒绝的是正文摘要不符。
  if (supplied_md5_b64 && (calc_md5 != supplied_md5)) {
    op_ret = -ERR_BAD_DIGEST;
    return;
  }

  // 把已授权的访问控制策略编码进待提交的对象属性。
  policy.encode(aclbl);
  emplace_attr(RGW_ATTR_ACL, std::move(aclbl));

  // 动态大对象保存引用前缀，非法清单不能随对象提交。
  if (dlo_manifest) {
    op_ret = encode_dlo_manifest_attr(dlo_manifest, attrs);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "bad user manifest: " << dlo_manifest << dendl;
      return;
    }
  }

  RGWBucketSyncPolicyHandlerRef policy_handler;
  // 读取桶同步策略失败时无法确定复制状态，直接终止。
  op_ret = driver->get_sync_policy_handler(this, std::nullopt, s->bucket->get_key(), &policy_handler, s->yield);

  if (op_ret < 0) {
    ldpp_dout(this, 0) << "failed to read sync policy for bucket: " << s->bucket << dendl;
    return;
  }
  // 名称和标签匹配导出规则时仅标记待复制，远端尚未确认。
  if (policy_handler && policy_handler->bucket_exports_object(s->object->get_name(), obj_tags)) {
    bufferlist repl_bl;
    repl_bl.append("PENDING");
    emplace_attr(RGW_ATTR_OBJ_REPLICATION_STATUS, std::move(repl_bl));
  }

  // 静态大对象保存显式分段列表，供后续读取按序拼接。
  if (slo_info) {
    bufferlist manifest_bl;
    encode(*slo_info, manifest_bl);
    emplace_attr(RGW_ATTR_SLO_MANIFEST, std::move(manifest_bl));
  }

  // 协议提供的实体标签不匹配时返回不可处理实体错误。
  if (supplied_etag && etag.compare(supplied_etag) != 0) {
    op_ret = -ERR_UNPROCESSABLE_ENTITY;
    return;
  }
  bl.append(etag.c_str(), etag.size());
  // 将最终标签与其他属性交给同一次完成调用。
  emplace_attr(RGW_ATTR_ETAG, std::move(bl));

  // 流式校验独立于实体标签，分段可从会话继承算法。
  if (cksum_filter) {
    const auto& hdr = cksum_filter->header();

    // 从请求环境取期望值，此时流式校验已看过全部输入。
    auto expected_ck = cksum_filter->expected(*s->info.env);
    auto cksum_verify =
      cksum_filter->verify(*s->info.env); // valid or no supplied cksum
    cksum = get<1>(cksum_verify);
    // 未指定期望值也能保存计算值，指定时必须比对通过。
    if ((!expected_ck) ||
	std::get<0>(cksum_verify)) {
      buffer::list cksum_bl;

      ldpp_dout_fmt(this, 16,
		    "{} checksum verified "
		    "\n\tcomputed={} == \n\texpected={}",
		    (hdr.second) ? hdr.second : "(no supplied checksum header)",
		    cksum->to_armor(),
		    (!!expected_ck) ? expected_ck : "(checksum unavailable)");

      // 保存带算法信息的校验结果，供读取或分段汇总使用。
      cksum->encode(cksum_bl);
      emplace_attr(RGW_ATTR_CKSUM, std::move(cksum_bl));
    } else {
      /* content checksum mismatch */
      auto computed_ck = cksum->to_armor();

      ldpp_dout_fmt(this, 4,
		    "{} content checksum mismatch"
		    "\n\tcalculated={} != \n\texpected={}",
		    hdr.second,
		    computed_ck,
		    (!!expected_ck) ? expected_ck : "(checksum unavailable)");

      // 校验不符即停止，已处理的数据块不能据此认作对象写入成功。
      op_ret = -ERR_BAD_DIGEST;
      return;
    }
  }

  // 先合并通用属性，再解析协议携带的用户元数据。
  populate_with_generic_attrs(s, attrs);
  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);

  if (op_ret < 0) {
    return;
  }
  // 编码过期时间和对象标签，按需把标签带回请求状态。
  encode_delete_at_attr(delete_at, attrs);
  encode_obj_tags_attr(obj_tags, attrs);
  rgw_cond_decode_objtags(s, attrs);

  /* Add a custom metadata to expose the information whether an object
   * is an SLO or not. Appending the attribute must be performed AFTER
   * processing any input from user in order to prohibit overwriting. */
  // 最后补上静态大对象标志，防止用户元数据替换系统标志。
  if (slo_info) {
    bufferlist slo_userindicator_bl;
    slo_userindicator_bl.append("True", 4);
    emplace_attr(RGW_ATTR_SLO_UINDICATOR, std::move(slo_userindicator_bl));
  }
  // 法律保留开关与按日期限制删除的保留策略分别编码。
  if (obj_legal_hold) {
    bufferlist obj_legal_hold_bl;
    obj_legal_hold->encode(obj_legal_hold_bl);
    emplace_attr(RGW_ATTR_OBJECT_LEGAL_HOLD, std::move(obj_legal_hold_bl));
  }
  if (obj_retention) {
    bufferlist obj_retention_bl;
    obj_retention->encode(obj_retention_bl);
    emplace_attr(RGW_ATTR_OBJECT_RETENTION, std::move(obj_retention_bl));
  }
 
  // 非分段写入在完成前记录桶日志，此处失败仍能阻止提交。
  if (!multipart) {
    op_ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Journal, s->object.get(), s, canonical_name(), etag, s->object->get_size(), this, y, false, false, false);
    // 日志失败时尚未调用完成接口，调用方会收到本次日志错误。
    if (op_ret  < 0) {
      return;
   }
  }

  // don't track the individual parts of multipart uploads. they replicate in
  // full after CompleteMultipart
  // 单段不请求记录复制日志，合并完成时才按整对象复制。
  const uint32_t complete_flags = multipart ? 0 : rgw::sal::FLAG_LOG_OP;

  tracepoint(rgw_op, processor_complete_enter, s->req_id.c_str());
  // 将请求的日志、协程和跟踪上下文传给完成阶段，索引回调所需的数据由 RADOS 另行保存。
  const req_context rctx{this, s->yield, s->trace.get()};

  // 有索引的 RADOS 原子写先等尾部写完，再准备索引、写对象头并异步提交索引更新。
  op_ret =
    processor->complete(s->obj_size, etag, &mtime, real_time(), attrs,
			cksum, (delete_at ? *delete_at : real_time()),
			if_match, if_nomatch,
			(user_data.empty() ? nullptr : &user_data),
			nullptr, nullptr, rctx, complete_flags);
  // 写入器返回时索引回调可能尚未执行，不能据此确定新名字何时出现在列表中。
  tracepoint(rgw_op, processor_complete_exit, s->req_id.c_str());
  // 完成失败不确认通知，RADOS 写头超时时保留待定索引项，供列桶核对实际状态。
  if (op_ret < 0) {
    return;
  }
  // 此处未要求回传 canceled，RADOS 无条件写因并发替换而转为成功时也会走到通知确认。
  // 分段请求虽跳过通知预留，仍会调用同一个确认接口。
  auto ret = res->publish_commit(this, s->obj_size, mtime, etag, s->object->get_instance());
  // 通知错误只记日志，不覆盖已经返回的写入结果。
  if (ret < 0) {
    ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
    // too late to rollback operation, hence op_ret is not set here
  }
} /* RGWPutObj::execute() */

// 在授权前解析并验证表单参数，防止表单绕过公开 ACL 限制。
int RGWPostObj::init_processing(optional_yield y)
{
  /* Read in the data from the POST form. */
  int ret = get_params(y);
  if (ret < 0) {
    return ret;
  }

  ret = verify_params();
  if (ret < 0) {
    return ret;
  }

  // the POST form's acl is parsed into policy, not s->canned_acl
  if (s->public_access_block.BlockPublicAcls && policy.is_public(this)) {
    return -EACCES;
  }

  return RGWOp::init_processing(y);
}

// 使用表单确定的目标键检查对象写权限。
int RGWPostObj::verify_permission(optional_yield y)
{
  // add server-side encryption headers
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);

  ldpp_dout(this, 20) << "user policy count=" << s->iam_identity_policies.size() << dendl;

  if (!verify_bucket_permission(this, s, ARN(s->object->get_obj()),
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  return 0;
}

// 进入文件上传阶段前执行共用准备。
void RGWPostObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 逐个处理表单文件，每个文件独立完成写入和事件确认。
void RGWPostObj::execute(optional_yield y)
{
  boost::optional<RGWPutObj_Compress> compressor;
  CompressorRef plugin;
  std::string supplied_md5;
  supplied_md5.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);

  /* Start iteration over data fields. It's necessary as Swift's FormPost
   * is capable to handle multiple files in single form. */
  do {
    unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];
    MD5 hash;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    ceph::buffer::list bl, aclbl;

    // 先按声明的请求长度检查额度，实际文件大小稍后复核。
    op_ret = s->bucket->check_quota(this, quota, s->content_length, y);
    if (op_ret < 0) {
      return;
    }

    if (supplied_md5_b64) {
      char supplied_md5_bin[CEPH_CRYPTO_MD5_DIGESTSIZE + 1];
      ldpp_dout(this, 15) << "supplied_md5_b64=" << supplied_md5_b64 << dendl;
      // 摘要格式不合法时，在创建当前文件的写入器之前拒绝请求。
      if (!decode_content_md5(supplied_md5_b64, supplied_md5_bin)) {
        op_ret = -ERR_INVALID_DIGEST;
        return;
      }

      supplied_md5.clear();
      buf_to_hex(std::span{supplied_md5_bin, CEPH_CRYPTO_MD5_DIGESTSIZE}, std::back_inserter(supplied_md5));
      ldpp_dout(this, 15) << "supplied_md5=" << supplied_md5 << dendl;
    }

    // 用当前文件名取得目标对象，版本开启时为该文件单独生成实例。
    std::unique_ptr<rgw::sal::Object> obj =
		     s->bucket->get_object(rgw_obj_key(get_current_filename()));
    if (s->bucket->versioning_enabled()) {
      obj->gen_rand_obj_instance_name();
    }

    // make reservation for notification if needed
    // 通知使用单独的对象句柄，作用域覆盖本轮事件确认。
    std::unique_ptr<rgw::sal::Object> notify_obj =
		     s->bucket->get_object(rgw_obj_key(get_current_filename()));
    std::unique_ptr<rgw::sal::Notification> res
      = driver->get_notification(notify_obj.get(), s->src_object.get(), s,
                                 rgw::notify::ObjectCreatedPost, y);
    op_ret = res->publish_reserve(this);
    if (op_ret < 0) {
      return;
    }

    std::unique_ptr<rgw::sal::Writer> processor;
    // every file needs a tail tag of its own, not the req_id shared by the whole post
    std::string tag;
    // 同一表单共享请求标识，每个文件再附加随机串以区分尾部对象。
    append_rand_alpha(s->cct, s->req_id, tag, 32);
    processor = driver->get_atomic_writer(this, s->yield, obj.get(),
					 s->owner,
					 &s->dest_placement, 0, tag);
    // 准备失败时不继续读取当前文件。
    op_ret = processor->prepare(s->yield);
    if (op_ret < 0) {
      return;
    }

    std::unique_ptr<rgw::putobj::RGWPutObj_Cksum> cksum_filter;
    std::unique_ptr<rgw::sal::DataProcessor> encrypt;

    /* No filters by default. */
    rgw::sal::DataProcessor *filter = processor.get();

    /* last filter runs first */
    // 此路径优先安装加密层，没有加密时才尝试压缩。
    op_ret = get_encrypt_filter(&encrypt, filter);
    if (op_ret < 0) {
      return;
    }
    if (encrypt != nullptr) {
      filter = encrypt.get();
    } else {
      const auto& compression_type = driver->get_compression_type(s->dest_placement);
      if (compression_type != "none") {
        plugin = Compressor::create(s->cct, compression_type);
        if (!plugin) {
          ldpp_dout(this, 1) << "Cannot load plugin for compression type "
                           << compression_type << dendl;
        } else {
          compressor.emplace(s->cct, plugin, filter);
          filter = &*compressor;
        }
      }
    }

    /* XXX no lua filter? */

    /* optional streaming checksum */
    try {
      // 由当前请求头决定是否在变换前累计额外校验值。
      cksum_filter =
	rgw::putobj::RGWPutObj_Cksum::Factory(
               filter, *s->info.env, rgw::cksum::Type::none /* no override */,
	       rgw::cksum::Cksum::FLAG_CKSUM_NONE);
    } catch (const rgw::io::Exception& e) {
      op_ret = -e.code().value();
      return;
    }
    if (cksum_filter) {
      filter = &*cksum_filter;
    }

    bool again;
    do {
      ceph::bufferlist data;
      // 协议层通过返回长度和继续标志共同界定当前文件。
      int len = get_data(data, again);

      // 区分表单读取失败和当前文件结束。
      if (len < 0) {
        op_ret = len;
        return;
      }

      if (!len) {
        break;
      }

      /* XXXX we should modernize to use component buffers? */
      hash.Update((const unsigned char *)data.c_str(), data.length());
      // 把本块移交给当前文件的处理链，失败时停止后续文件。
      op_ret = filter->process(std::move(data), ofs);
      if (op_ret < 0) {
        return;
      }

      ofs += len;

      // 每块写入后按累计字节检查表单规定的上限。
      if (ofs > max_len) {
        op_ret = -ERR_TOO_LARGE;
        return;
      }
    } while (again);

    // flush
    // 排出尾块后再判断文件是否达到最小长度。
    op_ret = filter->process({}, ofs);
    if (op_ret < 0) {
      return;
    }

    if (ofs < min_len) {
      op_ret = -ERR_TOO_SMALL;
      return;
    }

    s->obj_size = ofs;
    // 同步请求对象与实际写入句柄的逻辑长度。
    s->object->set_obj_size(ofs);
    obj->set_obj_size(ofs);

    /* For AEAD modes, always overwrite ORIGINAL_SIZE with the actual file
     * payload size. set_gcm_plaintext_size() stored s->content_length which,
     * for POST form uploads, is the entire HTTP body (form fields + boundaries
     * + file data) — not just the file payload. */
    {
      const auto mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
      // 表单结束后才有准确的明文长度供加密属性使用。
      if (is_aead_mode(mode)) {
        set_attr(attrs, RGW_ATTR_CRYPT_ORIGINAL_SIZE, std::to_string(s->obj_size));
      }
    }

    // 以文件实际长度再次检查配额。
    op_ret = s->bucket->check_quota(this, quota, s->obj_size, y);
    if (op_ret < 0) {
      return;
    }

    hash.Final(m);
    etag.clear();
    etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
    buf_to_hex(m, std::back_inserter(etag));

    // 请求提供摘要时必须与本文件的实体标签一致。
    if (supplied_md5_b64 && etag != supplied_md5) {
      op_ret = -ERR_BAD_DIGEST;
      return;
    }

    bl.append(etag.c_str(), etag.size());
    emplace_attr(RGW_ATTR_ETAG, std::move(bl));

    policy.encode(aclbl);
    emplace_attr(RGW_ATTR_ACL, std::move(aclbl));

    const std::string content_type = get_current_content_type();
    if (! content_type.empty()) {
      ceph::bufferlist ct_bl;
      ct_bl.append(content_type.c_str(), content_type.size() + 1);
      emplace_attr(RGW_ATTR_CONTENT_TYPE, std::move(ct_bl));
    }

    // 实际发生压缩才保存供读取恢复的块映射。
    if (compressor && compressor->is_compressed()) {
      ceph::bufferlist tmp;
      RGWCompressionInfo cs_info;
      assert(plugin != nullptr);
      // plugin exists when the compressor does
      // coverity[dereference:SUPPRESS]
      cs_info.compression_type = plugin->get_type_name();
      cs_info.orig_size = s->obj_size;
      cs_info.compressor_message = compressor->get_compressor_message();
      cs_info.blocks = std::move(compressor->get_compression_blocks());
      encode(cs_info, tmp);
      emplace_attr(RGW_ATTR_COMPRESSION, std::move(tmp));
    }

    // 校验通过才将计算结果编码到文件属性。
    if (cksum_filter) {
      auto cksum_verify =
          cksum_filter->verify(*s->info.env); // valid or no supplied cksum
      cksum = get<1>(cksum_verify);
      if (std::get<0>(cksum_verify)) {
        buffer::list cksum_bl;
        cksum->encode(cksum_bl);
        emplace_attr(RGW_ATTR_CKSUM, std::move(cksum_bl));
      } else {
        /* content checksum mismatch */
        const auto &hdr = cksum_filter->header();

        ldpp_dout_fmt(this, 4,
		      "{} content checksum mismatch"
		      "\n\tcalculated={} != \n\texpected={}",
		      hdr.second,
		      cksum->to_armor(),
		      cksum_filter->expected(*s->info.env));

        // 校验失败时不完成当前文件，已成功的其他文件仍然保留。
        op_ret = -ERR_BAD_DIGEST;
        return;
      }
    }

    const req_context rctx{this, s->yield, s->trace.get()};
    real_time mtime;
    // 每个文件独立请求记录操作日志，当前文件提交失败不会撤销此前已完成的文件。
    op_ret = processor->complete(s->obj_size, etag, &mtime, real_time(),
				 attrs, cksum,
				 (delete_at ? *delete_at : real_time()),
				 nullptr, nullptr, nullptr, nullptr, nullptr,
				 rctx, rgw::sal::FLAG_LOG_OP);
    if (op_ret < 0) {
      return;
    }

    // send request to notification manager
    // 事件确认读取当前文件的版本，失败仅记日志。
    int ret = res->publish_commit(this, ofs, mtime, etag, obj->get_instance());
    if (ret < 0) {
      ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
      // too late to rollback operation, hence op_ret is not set here
    }

    /* XXX shouldn't we have an op-counter update here? */

  } while (is_next_file_to_upload());
} /* RGWPostObj::execute() */

// 将临时链接使用的两组密钥从普通元数据中分离。
void RGWPutMetadataAccount::filter_out_temp_url(map<string, bufferlist>& add_attrs,
                                                const set<string>& rmattr_names,
                                                map<int, string>& temp_url_keys)
{
  map<string, bufferlist>::iterator iter;

  iter = add_attrs.find(RGW_ATTR_TEMPURL_KEY1);
  if (iter != add_attrs.end()) {
    temp_url_keys[0] = iter->second.c_str();
    add_attrs.erase(iter);
  }

  iter = add_attrs.find(RGW_ATTR_TEMPURL_KEY2);
  if (iter != add_attrs.end()) {
    temp_url_keys[1] = iter->second.c_str();
    add_attrs.erase(iter);
  }

  // 显式删除按密钥槽位标记清空。
  for (const string& name : rmattr_names) {
    if (name.compare(RGW_ATTR_TEMPURL_KEY1) == 0) {
      temp_url_keys[0] = string();
    }
    if (name.compare(RGW_ATTR_TEMPURL_KEY2) == 0) {
      temp_url_keys[1] = string();
    }
  }
}

// 在账户授权前解析元数据，识别需要额外权限的字段。
int RGWPutMetadataAccount::init_processing(optional_yield y)
{
  /* First, go to the base class. At the time of writing the method was
   * responsible only for initializing the quota. This isn't necessary
   * here as we are touching metadata only. I'm putting this call only
   * for the future. */
  op_ret = RGWOp::init_processing(y);
  if (op_ret < 0) {
    return op_ret;
  }

  op_ret = get_params(y);
  if (op_ret < 0) {
    return op_ret;
  }

  // 取回原账户属性，供增量合并使用。
  op_ret = s->user->read_attrs(this, y);
  if (op_ret < 0) {
    return op_ret;
  }
  orig_attrs = s->user->get_attrs();

  if (has_policy) {
    bufferlist acl_bl;
    policy.encode(acl_bl);
    attrs.emplace(RGW_ATTR_ACL, std::move(acl_bl));
  }

  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs, false);
  if (op_ret < 0) {
    return op_ret;
  }
  prepare_add_del_attrs(orig_attrs, rmattr_names, attrs);
  populate_with_generic_attrs(s, attrs);

  /* Try extract the TempURL-related stuff now to allow verify_permission
   * evaluate whether we need FULL_CONTROL or not. */
  filter_out_temp_url(attrs, rmattr_names, temp_url_keys);

  /* The same with quota except a client needs to be reseller admin. */
  // 单独记录是否修改了配额，供权限阶段拦截。
  op_ret = filter_out_quota_info(attrs, rmattr_names, new_quota,
                                 &new_quota_extracted);
  if (op_ret < 0) {
    return op_ret;
  }

  return 0;
}

// 普通元数据写权限不足以修改所有账户字段。
int RGWPutMetadataAccount::verify_permission(optional_yield y)
{
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  if (!verify_user_permission_no_policy(this, s, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  /* Altering TempURL keys requires FULL_CONTROL. */
  // 更新临时链接密钥需要完全控制权限。
  if (!temp_url_keys.empty() && s->perm_mask != RGW_PERM_FULL_CONTROL) {
    return -EPERM;
  }

  /* We are failing this intensionally to allow system user/reseller admin
   * override in rgw_process.cc. This is the way to specify a given RGWOp
   * expect extra privileges.  */
  // 修改配额要求更高权限，普通检查返回拒绝供上层判断特权例外。
  if (new_quota_extracted) {
    return -EACCES;
  }

  return 0;
}

// 重载用户后将专用字段和普通属性一并写回。
void RGWPutMetadataAccount::execute(optional_yield y)
{
  /* Params have been extracted earlier. See init_processing(). */
  op_ret = s->user->load_user(this, y);
  if (op_ret < 0) {
    return;
  }

  /* Handle the TempURL-related stuff. */
  if (!temp_url_keys.empty()) {
    // 只替换本次指定的密钥槽位。
    for (auto& pair : temp_url_keys) {
      s->user->get_info().temp_url_keys[pair.first] = std::move(pair.second);
    }
  }

  /* Handle the quota extracted at the verify_permission step. */
  // 请求未提及配额时保留原值。
  if (new_quota_extracted) {
    s->user->get_info().quota.user_quota = std::move(new_quota);
  }

  /* We are passing here the current (old) user info to allow the function
   * optimize-out some operations. */
  s->user->set_attrs(attrs);
  op_ret = s->user->store_user(this, y, false, &s->user->get_info());
}

// 按容器写入权限检查 Swift 元数据更新。
int RGWPutMetadataBucket::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission_no_policy(this, s, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  return 0;
}

// 准备容器元数据修改响应。
void RGWPutMetadataBucket::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 只允许更新容器属性，不能借此迁移已有桶。
void RGWPutMetadataBucket::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }
  // 请求明确指定的放置规则必须与现有规则相符。
  if (!placement_rule.empty() &&
      placement_rule != s->bucket->get_placement_rule()) {
    op_ret = -EEXIST;
    return;
  }

  op_ret = put_swift_bucket_metadata(this, s, policy, has_policy,
                                     policy_rw_mask, cors_config, has_cors,
                                     swift_ver_location, rmattr_names, y);
}

// 对象元数据修改按目标对象的访问控制检查。
int RGWPutMetadataObject::verify_permission(optional_yield y)
{
  // This looks to be something specific to Swift. We could add
  // operations like swift:PutMetadataObject to the Policy Engine.
  if (!verify_object_permission_no_policy(this, s, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  return 0;
}

// 在读取元数据更新请求前准备桶信息。
void RGWPutMetadataObject::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 对现有对象原子替换自定义元数据，保留系统属性。
void RGWPutMetadataObject::execute(optional_yield y)
{
  rgw::sal::Attrs attrs, rmattrs;

  s->object->set_atomic(true);

  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);
  if (op_ret < 0) {
    return;
  }

  /* check if obj exists, read orig attrs */
  // 先读旧属性以确定删除集合和对象锁状态。
  op_ret = s->object->get_obj_attrs(s->yield, s);
  if (op_ret < 0) {
    return;
  }

  /* Check whether the object has expired. Swift API documentation
   * stands that we should return 404 Not Found in such case. */
  // 已过期对象不能通过修改元数据重新出现。
  if (need_object_expiration() && s->object->is_expired()) {
    op_ret = -ENOENT;
    return;
  }

  // this rewrites the metadata of an existing version in place, so refuse it
  // while object lock protects the version. swift has no way to bypass
  // governance mode
  // 启用对象锁时还须检查当前版本是否允许修改。
  if (s->bucket->get_info().obj_lock_enabled()) {
    op_ret = verify_object_lock(this, s->object->get_attrs(), false, false);
    if (op_ret < 0) {
      if (op_ret == -EACCES) {
        s->err.message = "forbidden by object lock";
      }
      return;
    }
  }

  /* Filter currently existing attributes. */
  // 分开准备新增和删除的键，再合入通用头与过期时间。
  prepare_add_del_attrs(s->object->get_attrs(), attrs, rmattrs);
  populate_with_generic_attrs(s, attrs);
  encode_delete_at_attr(delete_at, attrs);

  // 动态清单引用需要先通过格式校验。
  if (dlo_manifest) {
    op_ret = encode_dlo_manifest_attr(dlo_manifest, attrs);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "bad user manifest: " << dlo_manifest << dendl;
      return;
    }
  }

  // 将设置和删除集合交给同一次属性更新。
  op_ret = s->object->set_obj_attrs(this, &attrs, &rmattrs, s->yield, rgw::sal::FLAG_LOG_OP);
}

// 先解析恢复参数再进入通用请求初始化。
int RGWRestoreObj::init_processing(optional_yield y)
{
  int op_ret = get_params(y);
  if (op_ret < 0) {
    return op_ret;
  }

  return RGWOp::init_processing(y);
}

// 按目标对象资源检查恢复权限。
int RGWRestoreObj::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission(this, s, ARN(s->object->get_obj()),
                                rgw::IAM::s3RestoreObject)) {
    return -EACCES;
  }

  return 0;
}

// 准备显式恢复请求的响应上下文。
void RGWRestoreObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 读取对象的云分层状态，并将恢复结果单独留给响应层。
void RGWRestoreObj::execute(optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }
  
  s->object->set_atomic(true);
  // 属性读取失败也要填充恢复结果。
  int op_ret = s->object->get_obj_attrs(y, this);
  if (op_ret < 0) {
    ldpp_dout(this, 1) << "failed to fetch get_obj_attrs op ret = " << op_ret << dendl;
    restore_ret = op_ret;
    return;
  }
  rgw::sal::Attrs attrs;
  attrs = s->object->get_attrs();
  // 显式恢复传入保留天数，不走普通读取的同步等待分支。
  op_ret = handle_cloudtier_obj(s, this, driver, attrs, false, expiry_days, false, y);
  restore_ret = op_ret;
  ldpp_dout(this, 20) << "Restore completed of object: " << *s->object << "with op ret: " << restore_ret <<dendl;

  return;
} 

// 展开静态大对象清单，将段路径交给批量删除器。
int RGWDeleteObj::handle_slo_manifest(bufferlist& bl, optional_yield y)
{
  RGWSLOInfo slo_info;
  auto bliter = bl.cbegin();
  try {
    decode(slo_info, bliter);
  } catch (buffer::error& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode slo manifest" << dendl;
    return -EIO;
  }

  try {
    deleter = std::unique_ptr<RGWBulkDelete::Deleter>(\
          new RGWBulkDelete::Deleter(this, driver, s));
  } catch (const std::bad_alloc&) {
    return -ENOMEM;
  }

  list<RGWBulkDelete::acct_path_t> items;
  // 对每段拆分桶和对象键，非法路径不能进入删除列表。
  for (const auto& iter : slo_info.entries) {
    const string& path_str = iter.path;

    const size_t pos_init = path_str.find_first_not_of('/');
    if (std::string_view::npos == pos_init) {
      return -EINVAL;
    }

    const size_t sep_pos = path_str.find('/', pos_init);
    if (std::string_view::npos == sep_pos) {
      return -EINVAL;
    }

    RGWBulkDelete::acct_path_t path;

    path.bucket_name = url_decode(path_str.substr(pos_init, sep_pos - pos_init));
    path.obj_key = url_decode(path_str.substr(sep_pos + 1));

    items.push_back(path);
  }

  /* Request removal of the manifest object itself. */
  // 分段路径收集完后再将静态清单对象自身排入同一批。
  RGWBulkDelete::acct_path_t path;
  path.bucket_name = s->bucket_name;
  path.obj_key = s->object->get_key();
  items.push_back(path);

  // 将收集的路径按批处理，并保留分项失败。
  int ret = deleter->delete_chunk(items, y);
  if (ret < 0) {
    return ret;
  }

  return 0;
}

// 先解析删除条件和版本信息，供后续授权使用。
int RGWDeleteObj::init_processing(optional_yield y)
{
  int ret = get_params(y);
  if (ret) {
    return ret;
  }
  return RGWOp::init_processing(y);
}

// 区分普通删除、指定版本删除和绕过治理保留的权限。
int RGWDeleteObj::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  const auto arn = ARN{s->object->get_obj()};
  const auto action = s->object_key.instance.empty() ?
      rgw::IAM::s3DeleteObject :
      rgw::IAM::s3DeleteObjectVersion;

  if (!verify_bucket_permission(this, s, arn, action)) {
    return -EACCES;
  }

  // 请求绕过治理保留时单独核验绕过权限。
  if (s->bucket->get_info().obj_lock_enabled() && bypass_governance_mode) {
    // require s3BypassGovernanceRetention for x-amz-bypass-governance-retention
    bypass_perm = verify_bucket_permission(this, s, arn, rgw::IAM::s3BypassGovernanceRetention);
  }

  // 对启用多因素认证的桶检查版本删除所需凭据。
  if (s->bucket->get_info().mfa_enabled() &&
      !s->object_key.instance.empty() &&
      !s->mfa_verified) {
    ldpp_dout(this, 5) << "NOTICE: object delete request with a versioned object, mfa auth not provided" << dendl;
    return -ERR_MFA_REQUIRED;
  }

  return 0;
}

// 删除前执行通用响应准备。
void RGWDeleteObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 根据版本、对象锁和清单类型选择删除路径。
void RGWDeleteObj::execute(optional_yield y)
{
  if (!s->bucket_exists) {
    op_ret = -ERR_NO_SUCH_BUCKET;
    return;
  }

  if (!rgw::sal::Object::empty(s->object.get())) {
    uint64_t obj_size = 0;
    std::string etag;
    bool null_verid;
    {
      int state_loaded = -1;
      // 仅删除具体实例时检查锁，同时记住显式指定的空版本。
      bool check_obj_lock = s->object->have_instance() && s->bucket->get_info().obj_lock_enabled();
      null_verid = (s->object->get_instance() == "null");

      // 读取删除前状态以保存事件大小、实体标签和锁属性。
      op_ret = state_loaded = s->object->load_obj_state(this, s->yield, true);
      if (op_ret < 0) {
        // 过期判断和清单删除依赖旧状态，读取失败不能继续。
        if (need_object_expiration() || multipart_delete) {
          return;
        }

        if (check_obj_lock) {
          /* check if obj exists, read orig attrs */
          // 未找到实体也可能命中删除标记，此时不检查对象锁。
          if (op_ret == -ENOENT) {
            /* object maybe delete_marker, skip check_obj_lock*/
            check_obj_lock = false;
          } else {
            return;
          }
        }
      } else {
        obj_size = s->object->get_size();
        etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();
      }

      // ignore return value from get_obj_attrs in all other cases
      // 不依赖旧属性的删除允许继续，由后端决定最终结果。
      op_ret = 0;
      if (check_obj_lock) {
        ceph_assert(state_loaded == 0);
        int object_lock_response = verify_object_lock(this, s->object->get_attrs(), bypass_perm, bypass_governance_mode);
        // 保留期或法律保留禁止删除时必须在事件预留前返回。
        if (object_lock_response != 0) {
          op_ret = object_lock_response;
          if (op_ret == -EACCES) {
            s->err.message = "forbidden by object lock";
          }
          return;
        }
      }

      // 显式要求删除静态大对象时不能降级成普通单键删除。
      if (multipart_delete) {
        if (state_loaded < 0) {
          op_ret = -ERR_NOT_SLO_MANIFEST;
          return;
        }

	bufferlist slo_attr;
	if (s->object->get_attr(RGW_ATTR_SLO_MANIFEST, slo_attr)) {
          op_ret = handle_slo_manifest(slo_attr, y);
          if (op_ret < 0) {
            ldpp_dout(this, 0) << "ERROR: failed to handle slo manifest ret=" << op_ret << dendl;
          }
        } else {
          op_ret = -ERR_NOT_SLO_MANIFEST;
        }

        return;
      }
    }

    // make reservation for notification if needed
    // 启用版本且未指定实例时预留创建删除标记的事件。
    const auto versioned_object = s->bucket->versioning_enabled();
    const auto event_type = versioned_object &&
      s->object_key.instance.empty() ?
      rgw::notify::ObjectRemovedDeleteMarkerCreated :
      rgw::notify::ObjectRemovedDelete;
    std::unique_ptr<rgw::sal::Notification> res
      = driver->get_notification(s->object.get(), s->src_object.get(), s,
				event_type, y);
    op_ret = res->publish_reserve(this);
    if (op_ret < 0) {
      return;
    }

    s->object->set_atomic(true);
    
    bool ver_restored = false;
    // Swift 如能恢复历史版本就不再执行下方的普通删除。
    op_ret = s->object->swift_versioning_restore(s->owner, s->user->get_id(),
                                                 ver_restored, this, y);
    if (op_ret < 0) {
      return;
    }

    if (!ver_restored) {
      uint64_t epoch = 0;

      /* Swift's versioning mechanism hasn't found any previous version of
       * the object that could be restored. This means we should proceed
       * with the regular delete path. */
      // 获取系统指定的逻辑头序号和删除标记版本。
      op_ret = get_system_versioning_params(s, &epoch, &version_id);
      if (op_ret < 0) {
	return;
      }

      // 把桶版本状态、时间精度、大小及标签条件一起交给删除操作。
      std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = s->object->get_delete_op();
      del_op->params.obj_owner = s->owner;
      del_op->params.bucket_owner = s->bucket_owner.id;
      del_op->params.versioning_status = s->bucket->get_info().versioning_status();
      del_op->params.unmod_since = unmod_since;
      del_op->params.last_mod_time_match = last_mod_time_match;
      del_op->params.high_precision_time = s->system_request;
      del_op->params.olh_epoch = epoch;
      del_op->params.marker_version_id = version_id;
      del_op->params.null_verid = null_verid;
      del_op->params.size_match = size_match;
      del_op->params.if_match = if_match;

      if (s->info.env->get_optional("HTTP_X_RGW_CACHE_REQUEST"))
        s->object->set_cache_request();

      // 后端根据版本语义决定移除实例还是写入删除标记。
      op_ret = del_op->delete_obj(this, y, rgw::sal::FLAG_LOG_OP);
      // 删除成功后以驱动结果为准返回删除标记和实际版本。
      if (op_ret >= 0) {
	delete_marker = del_op->result.delete_marker;
	version_id = del_op->result.version_id;
      }

      /* Check whether the object has expired. Swift API documentation
       * stands that we should return 404 Not Found in such case. */
      // 对协议视为已过期的对象返回不存在。
      if (need_object_expiration() && s->object->is_expired()) {
        op_ret = -ENOENT;
        return;
      }
    }

    // 此处日志位于删除之后，失败只记录警告。
    if (op_ret == 0) {
      if (auto ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Journal, s->object.get(), s, canonical_name(), etag, obj_size, this, y, false, false, false); ret < 0) {
          // don't reply with an error in case of failed delete logging
          ldpp_dout(this, 5) << "WARNING: DELETE operation ignores bucket logging failure: " << ret << dendl;
      }
    }

    // 并发取消按成功处理，前置条件失败仅在显式允许时忽略。
    if (op_ret == -ECANCELED) {
      op_ret = 0;
    }
    if (op_ret == -ERR_PRECONDITION_FAILED && no_precondition_error) {
      op_ret = 0;
    }

    auto counters = rgw::op_counters::get(s);
    rgw::op_counters::inc(counters, l_rgw_op_del_obj, 1);
    rgw::op_counters::inc(counters, l_rgw_op_del_obj_b, obj_size);
    rgw::op_counters::tinc(counters, l_rgw_op_del_obj_lat, s->time_elapsed());

    if (op_ret < 0) {
      return;
    }

    // send request to notification manager
    // 最终结果为成功才确认通知，使用删除前保存的大小和标签。
    int ret = res->publish_commit(this, obj_size, ceph::real_clock::now(), etag, version_id);
    if (ret < 0) {
      ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
      // too late to rollback operation, hence op_ret is not set here
    }
  } else {
    op_ret = -EINVAL;
  }
}

// 判断目标是否会启用加密，除了请求头还要考虑默认密钥。
static bool copy_dest_requests_encryption(req_state* s)
{
  for (const auto& attr : {"x-amz-server-side-encryption-customer-algorithm",
                            "x-amz-server-side-encryption"}) {
    if (s->info.crypt_attribute_map.count(attr)) {
      return true;
    }
  }
  /*
   * rgw_crypt_default_encryption_key produces an RGW-AUTO encrypt
   * filter without any explicit SSE header (bucket-level encryption
   * already synthesizes the header upstream and is covered above).
   */
  if (!s->cct->_conf->rgw_crypt_default_encryption_key.empty()) {
    return true;
  }
  return false;
}

/*
 * A copy onto itself is legal when it changes the object's encryption. CBC
 * and GCM are different schemes, so a CBC object copied under GCM changes.
 * A copy that would store the object unencrypted does not count.
 */
// 比较目标加密方案和密钥标识，供同键复制判断是否发生有效变更。
static bool copy_changes_encryption(req_state* s)
{
  const auto& req = s->info.crypt_attribute_map;
  auto get = [&req] (const char* name) {
    auto i = req.find(name);
    return i == req.end() ? std::string{} : i->second;
  };
  const std::string cipher =
      s->cct->_conf->rgw_crypt_sse_algorithm == "aes-256-gcm" ? "-GCM" : "";
  const auto sse = get("x-amz-server-side-encryption");

  std::string mode;
  const char* key_attr = nullptr;
  std::string key;
  if (!get("x-amz-server-side-encryption-customer-algorithm").empty()) {
    mode = "SSE-C-AES256" + cipher;
    key_attr = RGW_ATTR_CRYPT_KEYMD5;
    key = get("x-amz-server-side-encryption-customer-key-md5");
  } else if (sse == "aws:kms") {
    mode = "SSE-KMS" + cipher;
    key_attr = RGW_ATTR_CRYPT_KEYID;
    key = get("x-amz-server-side-encryption-aws-kms-key-id");
  } else if (!sse.empty()) {
    mode = "AES256" + cipher;
  } else if (!s->cct->_conf->rgw_crypt_default_encryption_key.empty()) {
    mode = "RGW-AUTO" + cipher;
  } else {
    return false;
  }

  const auto& attrs = s->src_object->get_attrs();
  // 模式改变已足以判定加密方式变化。
  if (mode != get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE)) {
    return true;
  }
  if (!key_attr) {
    return false;
  }
  std::string stored = get_str_attribute(attrs, key_attr);
  // 保存的二进制密钥摘要先转换成与请求头一致的文本。
  if (strcmp(key_attr, RGW_ATTR_CRYPT_KEYMD5) == 0) {
    stored = rgw::to_base64(stored);
  }
  return key != stored;
}

// 为复制操作提供源解密、目标加密和重压缩策略。
class RGWCopyObjDPF : public RGWRecompressDPF {
  // 借用本次请求的源、目标对象及协议参数。
  req_state* s;
  // 保存已考虑区域组特性的目标压缩策略。
  std::string normalized_dest_compression;
  // 引用响应头集合，让加密准备阶段的输出返回协议层。
  std::map<std::string, std::string>& crypt_http_responses;

protected:
  // 按复制源的密钥头准备解密，使用属性副本避免改写源状态。
  int get_decrypt_crypt(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        const rgw::sal::Attrs& src_attrs,
                        std::unique_ptr<BlockCrypt>* crypt) override
  {
    // copy: rgw_s3_prepare_decrypt takes non-const attrs
    auto mutable_attrs = src_attrs;
    return rgw_s3_prepare_decrypt(s, y, mutable_attrs, crypt,
                                  nullptr, true /* copy_source */);
  }

  // 为目标重新建立加密属性，防止沿用源端密钥信息。
  int get_encrypt_crypt(const DoutPrefixProvider* dpp,
                        optional_yield y,
                        rgw::sal::Attrs& dest_attrs,
                        std::unique_ptr<BlockCrypt>* crypt) override
  {
    // strip all old crypt attrs — CopyObj may change key/mode
    auto it = dest_attrs.lower_bound(RGW_ATTR_CRYPT_PREFIX);
    // 按有序属性的公共前缀删除旧加密项，遇到其他属性即停止。
    while (it != dest_attrs.end() &&
           it->first.compare(0, sizeof(RGW_ATTR_CRYPT_PREFIX) - 1,
                             RGW_ATTR_CRYPT_PREFIX) == 0) {
      it = dest_attrs.erase(it);
    }
    std::unique_ptr<BlockCrypt> block_crypt;
    // 创建成功才把目标加密器所有权交给处理链。
    int ret = rgw_s3_prepare_encrypt(s, y, dest_attrs, &block_crypt,
                                     crypt_http_responses);
    if (ret < 0) return ret;
    *crypt = std::move(block_crypt);
    return 0;
  }

  // 向重压缩逻辑提供已调整的目标算法。
  const std::string& get_dest_compression() override {
    return normalized_dest_compression;
  }

  // 以区域组特性判断能否同时压缩和加密。
  bool supports_compress_encrypted() override {
    return s->penv.site->get_zonegroup().supports(
        rgw::zone_features::compress_encrypted);
  }

  // stable codec for multipart copies
  // 复用上传的算法选择方式，让同一次分段复制使用一致的算法。
  CompressorRef create_compressor(const std::string& type) override {
    return get_compressor_plugin(s, type);
  }

  // 在目标对象上标记由网关执行的压缩。
  void mark_compressed() override {
    s->object->set_compressed();
  }

  // 大小发生变化时同步请求持有的源对象内存状态，供日志和通知使用。
  void on_obj_size_changed(uint64_t new_size) override {
    // The src_object's in-memory state is what downstream consumers
    // in RGWCopyObj::execute (bucket logging, publish_commit, op
    // counters) read via the obj_size reference held by the base.
    s->src_object->set_obj_size(new_size);
  }

  // 复用目标加密判定，避免与执行阶段采取不同策略。
  bool dest_requests_encryption() const {
    return copy_dest_requests_encryption(s);
  }

public:
  // 绑定本次复制依赖的请求、长度引用和响应头集合。
  RGWCopyObjDPF(req_state* s_,
                uint64_t& obj_size,
                const rgw::sal::Attrs& src_attrs,
                const std::string& dest_compression,
                std::map<std::string, std::string>& crypt_http_responses_)
    : RGWRecompressDPF(s_->cct, obj_size, src_attrs),
      s(s_),
      normalized_dest_compression(dest_compression),
      crypt_http_responses(crypt_http_responses_)
  {}

  // 源端已加密或目标要求加密时都要经过加密处理链。
  bool need_crypt() override {
    // source is encrypted, or the destination requests encryption
    return src_attrs.count(RGW_ATTR_CRYPT_MODE) || dest_requests_encryption();
  }

  // 判断是否必须实际搬运正文，供后端选择复制方式。
  bool need_copy_data() override {
    if (need_crypt()) return true;

    // compression change: preserve fast path for same-codec copies
    bool src_compressed = false;
    RGWCompressionInfo cs_info;
    // 无法解析源压缩属性时不假定可以复用原布局。
    if (rgw_compression_info_from_attrset(src_attrs, src_compressed,
                                          cs_info) < 0) {
      return true;
    }
    // 随机策略不能预先视为同算法，其余情况比较实际编码方式。
    bool compression_matches =
        normalized_dest_compression != "random" &&
        ((!src_compressed && normalized_dest_compression == "none") ||
         (src_compressed &&
          cs_info.compression_type == normalized_dest_compression));
    return !compression_matches;
  }
};

// 从复制路径分离桶、对象名和可选的源版本。
bool RGWCopyObj::parse_copy_location(const std::string_view& url_src,
				     string& bucket_name,
				     rgw_obj_key& key,
                                     req_state* s)
{
  std::string_view name_str;
  std::string_view params_str;

  // search for ? before url-decoding so we don't accidentally match %3F
  size_t pos = url_src.find('?');
  if (pos == string::npos) {
    name_str = url_src;
  } else {
    name_str = url_src.substr(0, pos);
    params_str = url_src.substr(pos + 1);
  }

  if (name_str.empty()) {
    return false;
  }
  if (name_str[0] == '/') // trim leading slash
    name_str.remove_prefix(1);

  std::string dec_src = url_decode(name_str);

  pos = dec_src.find('/');
  // 缺少分隔符就无法把源路径唯一拆成桶和对象。
  if (pos == string::npos)
    return false;

  bucket_name = dec_src.substr(0, pos);
  key.name = dec_src.substr(pos + 1);

  if (key.name.empty()) {
    return false;
  }

  // 查询部分独立解析，版本参数不属于对象名。
  if (! params_str.empty()) {
    RGWHTTPArgs args;
    args.set(std::string(params_str));
    args.parse(s);

    key.instance = args.get("versionId", NULL);
  }

  return true;
}

// 清除目标实例，完成通用初始化后加载独立的源桶。
int RGWCopyObj::init_processing(optional_yield y)
{
  // see RGWPutObj::init_processing()
  s->object->clear_instance();

  op_ret = RGWOp::init_processing(y);
  if (op_ret < 0) {
    return op_ret;
  }

  op_ret = get_params(y);
  if (op_ret < 0)
    return op_ret;

  op_ret = get_system_versioning_params(s, &olh_epoch, &version_id);
  if (op_ret < 0) {
    return op_ret;
  }

  // 按源租户和桶名查询，源桶缺失映射成桶级错误。
  op_ret = driver->load_bucket(this, rgw_bucket(s->src_tenant_name,
                                                s->src_bucket_name),
                               &src_bucket, y);
  if (op_ret < 0) {
    if (op_ret == -ENOENT) {
      op_ret = -ERR_NO_SUCH_BUCKET;
    }
    return op_ret;
  }

  /* This is the only place the bucket is set on src_object */
  // 给源对象绑定实际源桶，后续读取不能沿用目标桶。
  s->src_object->set_bucket(src_bucket.get());
  return 0;
}

// 先检查本地源的读取权限，再独立评估目标写入策略。
int RGWCopyObj::verify_permission(optional_yield y)
{
  RGWAccessControlPolicy src_acl;
  boost::optional<Policy> src_policy;
  rgw_placement_rule src_placement;

  // add server-side encryption headers
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);

  /* get buckets info (source and dest) */
  // 指定远端来源时不在此处执行本地源授权分支。
  if (s->local_source &&  source_zone.empty()) {
    s->src_object->set_atomic(true);
    s->src_object->set_prefetch_data();

    /* check source object permissions */
    // 读取源 ACL 时同时取得存储类别，供同键复制判断使用。
    op_ret = read_obj_policy(this, driver, s, src_bucket->get_info(),
			     src_bucket->get_attrs(), src_acl, &src_placement.storage_class,
			     src_policy, src_bucket.get(), s->src_object.get(), y);
    if (op_ret < 0) {
      return op_ret;
    }

    RGWAccessControlPolicy src_bucket_acl;
    op_ret = rgw_op_get_bucket_policy_from_attr(this, s->cct, driver,
                                                src_bucket->get_owner(),
                                                src_bucket->get_attrs(),
                                                src_bucket_acl, y);
    if (op_ret < 0) {
      return op_ret;
    }

    auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, src_policy, s->iam_identity_policies, s->session_policies);
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, s->src_object.get(), has_s3_existing_tag, has_s3_resource_tag);

    // 源版本是否显式指定决定读取动作。
    const auto action = s->src_object_key.instance.empty() ?
        rgw::IAM::s3GetObject :
        rgw::IAM::s3GetObjectVersion;

    if (!verify_bucket_permission(this, s, ARN(s->src_object->get_obj()),
                                  s->user_acl, src_bucket_acl,
                                  src_policy, s->iam_identity_policies,
                                  s->session_policies, action)) {
      return -EACCES;
    }

    // 在进入目标授权前移除源标签条件。
    rgw_iam_remove_objtags(this, s, s->src_object.get(), has_s3_existing_tag, has_s3_resource_tag);
  }

  RGWAccessControlPolicy dest_bucket_policy;

  s->object->set_atomic(true);

  /* check dest bucket permissions */
  // 目标端重新读取桶策略，不能复用源桶权限。
  op_ret = read_bucket_policy(this, driver, s, s->bucket->get_info(),
			      s->bucket->get_attrs(),
                              dest_bucket_policy, s->bucket->get_key(), y);
  if (op_ret < 0) {
    return op_ret;
  }
  auto dest_iam_policy = get_iam_policy_from_attr(s->cct, s->bucket->get_attrs(), s->bucket_tenant);

  //Add destination bucket tags for authorization
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, dest_iam_policy, s->iam_identity_policies, s->session_policies);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s, s->bucket.get());

  rgw_add_to_iam_environment(s->env, "s3:x-amz-copy-source", copy_source);
  if (md_directive)
    rgw_add_to_iam_environment(s->env, "s3:x-amz-metadata-directive",
                               *md_directive);

  /*
   * The destination object is tagged whether the tag-set is replaced (from the
   * request) or copied (from the source), so both paths must authorize object
   * tagging and expose the tags to policy conditions. For a copied tag-set the
   * source is read here to learn whether the destination will carry tags.
   */
  std::optional<RGWObjTags> dest_obj_tags = obj_tags;
  // 请求继承标签且未显式提供新值时，从源属性恢复待写标签。
  if (!dest_obj_tags && copy_source_tags &&
      s->local_source && source_zone.empty()) {
    op_ret = s->src_object->get_obj_attrs(y, this);
    if (op_ret < 0) {
      return op_ret;
    }
    const auto& src_attrs = s->src_object->get_attrs();
    auto titer = src_attrs.find(RGW_ATTR_TAGS);
    if (titer != src_attrs.end()) {
      RGWObjTags tagset;
      try {
        auto bliter = titer->second.cbegin();
        tagset.decode(bliter);
      } catch (buffer::error& err) {
        ldpp_dout(s, 0) << "ERROR: caught buffer::error, couldn't decode TagSet" << dendl;
        return -EIO;
      }
      dest_obj_tags = std::move(tagset);
    }
  }

  // 将实际要写入的标签作为请求条件参与授权。
  if (dest_obj_tags) {
    for (const auto& kv : dest_obj_tags->get_tags()) {
      rgw_add_to_iam_environment(s->env, "s3:RequestObjectTag/" + kv.first, kv.second);
    }
  }

  // 对目标键检查写权限，不能由源读取权限代替。
  if (!verify_bucket_permission(this, s, ARN(s->object->get_obj()),
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  // writing or clearing object tags requires the tagging permission too
  // 写入或清空标签都需要额外的标签修改权限。
  if (dest_obj_tags &&
      !verify_bucket_permission(this, s, ARN(s->object->get_obj()),
                                rgw::IAM::s3PutObjectTagging)) {
    return -EACCES;
  }

  /* follow up on previous checks that required reading source object head */
  // 对仍需检查的本地复制，先排除加密方案已经改变的情况。
  if (need_to_check_storage_class && s->local_source &&
      !copy_changes_encryption(s)) {
    src_placement.inherit_from(src_bucket->get_placement_rule());

    op_ret  = check_storage_class(src_placement);
    if (op_ret < 0) {
      return op_ret;
    }
  }

  // 生成目标访问控制策略供实际写入使用。
  op_ret = init_dest_policy();
  if (op_ret < 0) {
    return op_ret;
  }

  return 0;
}


// 规范化复制时间条件，并检查目标 ACL 和用户元数据。
int RGWCopyObj::init_common()
{
  if (if_mod) {
    if (parse_time(if_mod, &mod_time) < 0) {
      op_ret = -EINVAL;
      return op_ret;
    }
    mod_ptr = &mod_time;
  }

  if (if_unmod) {
    if (parse_time(if_unmod, &unmod_time) < 0) {
      op_ret = -EINVAL;
      return op_ret;
    }
    unmod_ptr = &unmod_time;
  }

  // outside verify_permission(), where admin requests can override -EACCES
  // 桶阻止公开授权时拒绝公开的目标策略。
  if (s->public_access_block.BlockPublicAcls && dest_policy.is_public(this)) {
    op_ret = -EACCES;
    return op_ret;
  }

  bufferlist aclbl;
  dest_policy.encode(aclbl);
  emplace_attr(RGW_ATTR_ACL, std::move(aclbl));

  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);
  if (op_ret < 0) {
    return op_ret;
  }
  populate_with_generic_attrs(s, attrs);

  // 显式目标标签编码到复制属性，后续按复制指令合并。
  if (obj_tags) {
    obj_tags->encode(attrs[RGW_ATTR_TAGS]);
  }

  return 0;
}

// 通过后端保留的操作指针回传已复制的字节偏移。
static void copy_obj_progress_cb(off_t ofs, void *param)
{
  RGWCopyObj *op = static_cast<RGWCopyObj *>(param);
  op->progress_cb(ofs);
}

// 按配置的最小字节间隔筛选进度，减少队列和响应开销。
void RGWCopyObj::progress_cb(off_t ofs)
{
  if (!s->cct->_conf->rgw_copy_obj_progress)
    return;

  if (ofs - last_ofs <
      static_cast<off_t>(s->cct->_conf->rgw_copy_obj_progress_every_bytes)) {
    return;
  }

  // 与请求侧消费者共用互斥锁，先把偏移入队再唤醒等待者。
  std::lock_guard<std::mutex> l(progress_tracker->mtx);
  progress_tracker->ofs_queue.push(ofs);
  progress_tracker->cv.notify_one();

  // 只在真正入队后更新上次报告位置，未达阈值的增量可继续累积。
  last_ofs = ofs;
}

// 在请求侧消费远端复制进度，等后端结束且队列排空后返回。
void RGWCopyObj::progress_cb_handler()
{
  // 互斥锁保护偏移队列，远端抓取协程另用原子完成标志通知收尾。
  std::unique_lock<std::mutex> l(progress_tracker->mtx);
  // 收到完成信号也要发送此前入队的剩余进度。
  while(!progress_tracker->done || !progress_tracker->ofs_queue.empty()) {
    // 等待期间释放队列锁，被唤醒后重新检查完成标志和积压项。
    progress_tracker->cv.wait(l, [&]() {
      return progress_tracker->done || !progress_tracker->ofs_queue.empty();
    });

    while (!progress_tracker->ofs_queue.empty()) {
      auto ofs = progress_tracker->ofs_queue.front();
      progress_tracker->ofs_queue.pop();
      // 发送响应期间让出互斥锁，允许复制回调继续入队。
      l.unlock();
      send_partial_response(ofs);
      // 重新持锁后再判断队列，期间生产者可能已经追加新偏移。
      l.lock();
    }
  }
}

// 在实际复制前准备协议响应。
void RGWCopyObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 预留复制事件，准备目标版本和属性后由存储驱动执行复制。
void RGWCopyObj::execute(optional_yield y)
{
  if (init_common() < 0)
    return;

  // expose replacement tags to the notification event payload
  if (obj_tags) {
    s->tagset = *obj_tags;
  }

  // make reservation for notification if needed
  std::unique_ptr<rgw::sal::Notification> res
				   = driver->get_notification(
				     s->object.get(), s->src_object.get(),
				     s, rgw::notify::ObjectCreatedCopy, y);

  // expose replacement tags to notification filtering
  // 预留失败时不能启动目标写入。
  op_ret = res->publish_reserve(this, obj_tags ? &*obj_tags : nullptr);
  if (op_ret < 0) {
    return;
  }

  // 系统指定的版本优先，否则仅在启用版本时生成新实例。
  if ( ! version_id.empty()) {
    s->object->set_instance(version_id);
  } else if (s->bucket->versioning_enabled()) {
    s->object->gen_rand_obj_instance_name();
  }

  s->src_object->set_atomic(true);
  s->object->set_atomic(true);

  encode_delete_at_attr(delete_at, attrs);

  // 保留期与法律保留按目标请求编码。
  if (obj_retention) {
    bufferlist obj_retention_bl;
    obj_retention->encode(obj_retention_bl);
    emplace_attr(RGW_ATTR_OBJECT_RETENTION, std::move(obj_retention_bl));
  }
  if (obj_legal_hold) {
    bufferlist obj_legal_hold_bl;
    obj_legal_hold->encode(obj_legal_hold_bl);
    emplace_attr(RGW_ATTR_OBJECT_LEGAL_HOLD, std::move(obj_legal_hold_bl));
  }

  uint64_t obj_size = 0;
  {
    // get src object size (cached in obj_ctx from verify_permission())
    // 加载源状态以检查实际大小、布局和云端占位状态。
    op_ret = s->src_object->load_obj_state(this, s->yield, true);
    if (op_ret < 0) {
      return;
    }
    obj_size = s->src_object->get_size();

    /* Check if the src object is cloud-tiered */
    bufferlist bl;
    if (s->src_object->get_attr(RGW_ATTR_MANIFEST, bl)) {
      RGWObjManifest m;
      try{
        decode(m, bl);
	// if object size is zero, then it transitioned object
        // 已恢复数据仍可带云分层标志，只有零长度占位对象被拒绝。
        if (m.is_tier_type_s3() && (obj_size == 0)) {
          op_ret = -ERR_INVALID_OBJECT_STATE;
          s->err.message = "This object was transitioned to cloud-s3";
          ldpp_dout(this, 4) << "Cannot copy cloud tiered object. Failing with "
                         << op_ret << dendl;
          return;
        }
      } catch (const buffer::end_of_buffer&) {
        // ignore empty manifest; it's not cloud-tiered
      } catch (const std::exception& e) {
        ldpp_dout(this, 1) << "WARNING: failed to decode object manifest for "
            << *s->object << ": " << e.what() << dendl;
      }
    }


    // 非系统复制按源计费长度检查单件大小及目标桶额度。
    if (!s->system_request) { // no quota enforcement for system requests
      if (s->src_object->get_accounted_size() > static_cast<size_t>(s->cct->_conf->rgw_max_put_size)) {
        op_ret = -ERR_TOO_LARGE;
        return;
      }
      // enforce quota against the destination bucket owner
      op_ret = s->bucket->check_quota(this, quota, s->src_object->get_accounted_size(), y);
      if (op_ret < 0) {
        return;
      }
    }
  }

  bool high_precision_time = (s->system_request);

  /* Handle object versioning of Swift API. In case of copying to remote this
   * should fail gently (op_ret == 0) as the dst_obj will not exist here. */
  // 复制覆盖前按 Swift 版本规则备份目标。
  op_ret = s->object->swift_versioning_copy(s->owner, s->user->get_id(),
                                            this, s->yield);
  if (op_ret < 0) {
    return;
  }

  etag = s->src_object->get_attrs()[RGW_ATTR_ETAG].to_str();
  // 目标写入日志失败时尚可中止复制。
  op_ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Journal, s->object.get(), s, canonical_name(), etag, obj_size, this, y, false, false, false);
  if (op_ret < 0) {
    return;
  }

  // 替换元数据但保留源标签时需单独补回标签属性。
  if (copy_source_tags && attrs_mod == rgw::sal::ATTRSMOD_REPLACE) {
    bufferlist tags_bl;
    if (s->src_object->get_attr(RGW_ATTR_TAGS, tags_bl)) {
      attrs[RGW_ATTR_TAGS] = std::move(tags_bl);
    }
  }

  /*
   * Compute the normalized destination compression for CopyObject.
   * When the effective destination will be encrypted and the zonegroup
   * doesn't support compress_encrypted, force "none" to prevent
   * writing an incompatible compressed+encrypted layout.
   */
  const auto& raw_dest_compression =
      driver->get_compression_type(s->dest_placement);
  std::string dest_compression = raw_dest_compression;

  // 目标需要加密而区域组不支持组合时，主动取消目标压缩。
  if (copy_dest_requests_encryption(s) &&
      !s->penv.site->get_zonegroup().supports(
          rgw::zone_features::compress_encrypted)) {
    dest_compression = "none";
  }

  // 让驱动通过处理器判断是否需要实际重写数据。
  RGWCopyObjDPF copy_obj_dpf(s, obj_size, s->src_object->get_attrs(),
                              dest_compression, crypt_http_responses);

  // 同时下传源和目标条件、属性策略、进度回调与变换接口。
  op_ret = s->src_object->copy_object(s->owner,
	   s->user->get_id(),
	   &s->info,
	   source_zone,
	   s->object.get(),
	   s->bucket.get(),
	   src_bucket.get(),
	   s->dest_placement,
	   &src_mtime,
	   &mtime,
	   mod_ptr,
	   unmod_ptr,
	   high_precision_time,
	   if_match,
	   if_nomatch,
	   dest_if_match,
	   dest_if_nomatch,
	   attrs_mod,
	   copy_if_newer,
	   attrs,
	   RGWObjCategory::Main,
	   olh_epoch,
	   delete_at,
	   (version_id.empty() ? NULL : &version_id),
	   &s->req_id, /* use req_id as tag */
	   &etag,
	   copy_obj_progress_cb, (void *)this,
	   &copy_obj_dpf,
	   this,
	   s->yield);

  // 源读取日志单独记错，返回给客户端的仍是复制结果。
  int ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Standard, s->src_object.get(), s, "REST.COPY.OBJECT_GET", etag, obj_size, this, y, true, true, false);
  if (ret < 0) {
    ldpp_dout(this, 5) << "WARNING: COPY operation ignores bucket logging failure of the GET part: " << ret << dendl;
  }
  if (op_ret < 0) {
    return;
  }

  // send request to notification manager
  // 仅复制成功才确认目标事件，通知失败不撤销复制。
  ret = res->publish_commit(this, obj_size, mtime, etag, s->object->get_instance());
  if (ret < 0) {
    ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
    // too late to rollback operation, hence op_ret is not set here
  }

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_copy_obj, 1);
  rgw::op_counters::inc(counters, l_rgw_op_copy_obj_b, obj_size);
  rgw::op_counters::tinc(counters, l_rgw_op_copy_obj_lat, s->time_elapsed());
}

// 按桶、对象或指定版本选择读取 ACL 的权限和标签来源。
int RGWGetACLs::verify_permission(optional_yield y)
{
  bool perm;
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (!rgw::sal::Object::empty(s->object.get())) {
    auto iam_action = s->object_key.instance.empty() ?
      rgw::IAM::s3GetObjectAcl :
      rgw::IAM::s3GetObjectVersionAcl;
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);
    perm = verify_object_permission(this, s, iam_action);
  } else {
    if (!s->bucket_exists) {
      return -ERR_NO_SUCH_BUCKET;
    }
    if (has_s3_resource_tag)
      rgw_iam_add_buckettags(this, s);
    perm = verify_bucket_permission(this, s, rgw::IAM::s3GetBucketAcl);
  }
  if (!perm)
    return -EACCES;

  return 0;
}

// 在返回访问控制列表前准备桶响应头。
void RGWGetACLs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 依据目标是否带对象键序列化对应的访问策略。
void RGWGetACLs::execute(optional_yield y)
{
  stringstream ss;
  if (rgw::sal::Object::empty(s->object.get())) {
    rgw::s3::write_policy_xml(s->bucket_acl, ss);
  } else {
    rgw::s3::write_policy_xml(s->object_acl, ss);
  }
  acls = ss.str();
}

// 把请求授权头纳入策略环境，再区分桶与对象版本的写权限。
int RGWPutACLs::verify_permission(optional_yield y)
{
  bool perm;

  rgw_add_to_iam_environment(s->env, "s3:x-amz-acl", s->canned_acl);

  rgw_add_grant_to_iam_environment(s->env, s);
  // 有对象键时按实例选择动作，否则按桶标签判断桶级修改。
  if (!rgw::sal::Object::empty(s->object.get())) {
    auto iam_action = s->object_key.instance.empty() ? rgw::IAM::s3PutObjectAcl : rgw::IAM::s3PutObjectVersionAcl;
    op_ret = rgw_iam_add_objtags(this, s, true, true);
    perm = verify_object_permission(this, s, iam_action);
  } else {
    op_ret = rgw_iam_add_buckettags(this, s);
    perm = verify_bucket_permission(this, s, rgw::IAM::s3PutBucketAcl);
  }
  if (!perm)
    return -EACCES;

  return 0;
}

// 将逗号分隔的属性名按大小写无关的方式累积成请求位掩码。
uint16_t RGWGetObjAttrs::recognize_attrs(const std::string& hdr, uint16_t deflt)
{
  auto attrs{deflt};
  auto sa = ceph::split(hdr, ",");
  for (auto& k : sa) {
    if (boost::iequals(k, "etag")) {
      attrs |= as_flag(ReqAttributes::Etag);
    }
    if (boost::iequals(k, "checksum")) {
      attrs |= as_flag(ReqAttributes::Checksum);
    }
    if (boost::iequals(k, "objectparts")) {
      attrs |= as_flag(ReqAttributes::ObjectParts);
    }
    if (boost::iequals(k, "objectsize")) {
      attrs |= as_flag(ReqAttributes::ObjectSize);
    }
    if (boost::iequals(k, "storageclass")) {
      attrs |= as_flag(ReqAttributes::StorageClass);
    }
  }
  return attrs;
} /* RGWGetObjAttrs::recognize_attrs */

// 请求属性需要同时具备读取对象和读取属性两项权限。
int RGWGetObjAttrs::verify_permission(optional_yield y)
{
  bool perm = false;
  auto [has_s3_existing_tag, has_s3_resource_tag] =
    rgw_check_policy_condition(this, s);

  if (! rgw::sal::Object::empty(s->object.get())) {

    // 两个动作必须针对同一个当前对象或指定版本。
    auto iam_action1 = s->object_key.instance.empty() ?
      rgw::IAM::s3GetObject :
      rgw::IAM::s3GetObjectVersion;

    auto iam_action2 = s->object_key.instance.empty() ?
      rgw::IAM::s3GetObjectAttributes :
      rgw::IAM::s3GetObjectVersionAttributes;

    if (has_s3_existing_tag || has_s3_resource_tag) {
      rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);
    }

    perm = (verify_object_permission(this, s, iam_action1) &&
	    verify_object_permission(this, s, iam_action2));
  }

  if (! perm) {
    return -EACCES;
  }

  return 0;
}

// 读取选定属性前按需发出继续响应。
void RGWGetObjAttrs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 复用对象读路径取得布局、长度和校验信息。
void RGWGetObjAttrs::execute(optional_yield y)
{
  RGWGetObj::execute(y);
} /* RGWGetObjAttrs::execute */

// 检查桶生命周期规则的读取权限和资源标签。
int RGWGetLC::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  bool perm;
  perm = verify_bucket_permission(this, s, rgw::IAM::s3GetLifecycleConfiguration);
  if (!perm)
    return -EACCES;

  return 0;
}

// 修改生命周期配置前评估桶标签条件。
int RGWPutLC::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  bool perm;
  perm = verify_bucket_permission(this, s, rgw::IAM::s3PutLifecycleConfiguration);
  if (!perm)
    return -EACCES;

  return 0;
}

// 删除生命周期规则也需要相应的桶配置权限。
int RGWDeleteLC::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  bool perm;
  perm = verify_bucket_permission(this, s, rgw::IAM::s3PutLifecycleConfiguration);
  if (!perm)
    return -EACCES;

  return 0;
}

// 在接收访问控制文档前执行共用准备。
void RGWPutACLs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 为返回生命周期配置准备桶信息。
void RGWGetLC::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 在接收生命周期规则前按需通知客户端继续发送。
void RGWPutLC::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 清除生命周期配置前准备协议响应。
void RGWDeleteLC::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 从请求头或策略文档构造 ACL，按资源类型分别持久化。
void RGWPutACLs::execute(optional_yield y)
{
  // 强制桶所有者拥有对象时不允许另设 ACL。
  if (s->bucket_object_ownership == rgw::s3::ObjectOwnership::BucketOwnerEnforced) {
    s->err.message = "Cannot set ACLs when ObjectOwnership is BucketOwnerEnforced.";
    op_ret = -ERR_ACLS_NOT_SUPPORTED;
    return;
  }

  // 选取已有策略是为了校验新策略中的所有者。
  const RGWAccessControlPolicy& existing_policy = \
    (rgw::sal::Object::empty(s->object.get()) ? s->bucket_acl : s->object_acl);

  const ACLOwner& existing_owner = existing_policy.get_owner();

  op_ret = get_params(y);
  if (op_ret < 0) {
    // 策略正文超出允许范围时改报文档格式错误。
    if (op_ret == -ERANGE) {
      ldpp_dout(this, 4) << "The size of request xml data is larger than the max limitation, data size = "
                       << s->length << dendl;
      op_ret = -ERR_MALFORMED_XML;
      s->err.message = "The XML you provided was larger than the maximum " +
                       std::to_string(s->cct->_conf->rgw_max_put_param_size) +
                       " bytes allowed.";
    }
    return;
  }

  char* buf = data.c_str();
  ldpp_dout(this, 15) << "read len=" << data.length() << " data=" << (buf ? buf : "") << dendl;

  // 预设 ACL 和非空策略正文不能同时指定。
  if (!s->canned_acl.empty() && data.length() > 0) {
    op_ret = -EINVAL;
    return;
  }

  RGWAccessControlPolicy new_policy;
  // 头部授权以原所有者为基础，否则解析请求中的策略文档。
  if (!s->canned_acl.empty() || s->has_acl_header) {
    op_ret = get_policy_from_state(existing_owner, new_policy);
  } else {
    op_ret = rgw::s3::parse_policy(this, y, driver, {data.c_str(), data.length()},
                                   new_policy, s->err.message);
  }
  if (op_ret < 0)
    return;

  // only allow acl owner to change if the requester views them as equivalent.
  // the requester may change between their user id and account id.
  // 只有请求身份同时代表新旧所有者时才允许切换所有者标识。
  if (!existing_owner.empty() &&
      existing_owner.id != new_policy.get_owner().id &&
      !(s->auth.identity->is_owner_of(existing_owner.id) &&
        s->auth.identity->is_owner_of(new_policy.get_owner().id))) {
    s->err.message = "Cannot modify ACL Owner";
    op_ret = -EPERM;
    return;
  }

  const RGWAccessControlList& req_acl = new_policy.get_acl();
  const multimap<string, ACLGrant>& req_grant_map = req_acl.get_grant_map();
#define ACL_GRANTS_MAX_NUM      100
  int max_num = s->cct->_conf->rgw_acl_grants_max_num;
  if (max_num < 0) {
    max_num = ACL_GRANTS_MAX_NUM;
  }

  int grants_num = req_grant_map.size();
  // 在转发或写属性之前限制授权条目总数。
  if (grants_num > max_num) {
    ldpp_dout(this, 4) << "An acl can have up to " << max_num
        << " grants, request acl grants num: " << grants_num << dendl;
    op_ret = -ERR_LIMIT_EXCEEDED;
    s->err.message = "The request is rejected, because the acl grants number you requested is larger than the maximum "
                     + std::to_string(max_num)
                     + " grants allowed in an acl.";
    return;
  }

  // forward bucket acl requests to meta master zone
  // 只有桶 ACL 更新走元数据主区域转发。
  if ((rgw::sal::Object::empty(s->object.get()))) {
    op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                           &data, nullptr, s->info, s->err, y);
    if (op_ret < 0) {
      ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
      return;
    }
  }

  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    ldpp_dout(this, 15) << "Old AccessControlPolicy";
    rgw::s3::write_policy_xml(existing_policy, *_dout);
    *_dout << dendl;

    ldpp_dout(this, 15) << "New AccessControlPolicy:";
    rgw::s3::write_policy_xml(new_policy, *_dout);
    *_dout << dendl;
  }

  // 有效公开访问限制禁止写入公开策略时终止修改。
  if (s->public_access_block.BlockPublicAcls &&
      new_policy.is_public(this)) {
    op_ret = -EACCES;
    return;
  }

  // 对象 ACL 更新在写属性之前先记桶日志。
  if (!rgw::sal::Object::empty(s->object)) {
    // in journal mode we log only object ACLs
    const auto etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();
    op_ret = rgw::bucketlogging::log_record(driver,
        rgw::bucketlogging::LoggingType::Journal,
        s->object.get(),
        s,
        canonical_name(),
        etag,
        s->object->get_size(),
        this, y, false, false, false);
    if (op_ret < 0) {
      return;
    }
  }

  bufferlist bl;
  new_policy.encode(bl);
  map<string, bufferlist> attrs;

  // 对象走原子属性修改，桶则合并到已有属性集合。
  if (!rgw::sal::Object::empty(s->object.get())) {
    s->object->set_atomic(true);
    //if instance is empty, we should modify the latest object
    op_ret = s->object->modify_obj_attrs(RGW_ATTR_ACL, bl, s->yield, this);
  } else {
    map<string,bufferlist> attrs = s->bucket_attrs;
    attrs[RGW_ATTR_ACL] = bl;
    op_ret = s->bucket->merge_and_store_attrs(this, attrs, y);
  }
  // 此处把并发取消按成功收尾，区别于对象标签的冲突映射。
  if (op_ret == -ECANCELED) {
    op_ret = 0; /* lost a race, but it's ok because acls are immutable */
  }
}

// 校验生命周期规则并交给生命周期服务安装。
void RGWPutLC::execute(optional_yield y)
{
  // 无索引桶不能通过对象列举执行生命周期规则。
  if (const auto& current_index = s->bucket->get_info().layout.current_index;
      current_index.layout.type == rgw::BucketIndexType::Indexless) {
    s->err.message = "Indexless buckets do not support lifecycle policy";
    op_ret = -ERR_METHOD_NOT_ALLOWED;
    return;
  }

  bufferlist bl;

  RGWLifecycleConfiguration_S3 config(s->cct);
  RGWXMLParser parser;
  RGWLifecycleConfiguration_S3 new_config(s->cct);

  // amazon says that Content-MD5 is required for this op specifically, but MD5
  // is not a security primitive and FIPS mode makes it difficult to use. if the
  // client provides the header we'll try to verify its checksum, but the header
  // itself is no longer required
  std::optional<std::string> content_md5_bin;

  content_md5 = s->info.env->get("HTTP_CONTENT_MD5");
  // 提供内容摘要时先解码并核实摘要长度。
  if (content_md5 != nullptr) {
    try {
      content_md5_bin = rgw::from_base64(std::string_view(content_md5));
    } catch (...) {
      s->err.message = "Request header Content-MD5 contains character "
                       "that is not base64 encoded.";
      ldpp_dout(this, 5) << s->err.message << dendl;
      op_ret = -ERR_BAD_DIGEST;
      return;
    }
    if (content_md5_bin->size() != CEPH_CRYPTO_MD5_DIGESTSIZE) {
      s->err.message = "The Content-MD5 you specified is not valid.";
      ldpp_dout(this, 5) << s->err.message << dendl;
      op_ret = -ERR_INVALID_DIGEST;
      return;
    }
  }

  if (!parser.init()) {
    op_ret = -EINVAL;
    return;
  }

  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  char* buf = data.c_str();
  ldpp_dout(this, 15) << "read len=" << data.length() << " data=" << (buf ? buf : "") << dendl;

  // 对收到的完整规则文档计算摘要，内容不符时拒绝应用。
  if (content_md5_bin) {
    MD5 data_hash;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    data_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    unsigned char data_hash_res[CEPH_CRYPTO_MD5_DIGESTSIZE];
    data_hash.Update(reinterpret_cast<const unsigned char*>(buf), data.length());
    data_hash.Final(data_hash_res);

    if (memcmp(data_hash_res, content_md5_bin->c_str(), CEPH_CRYPTO_MD5_DIGESTSIZE) != 0) {
      op_ret = -ERR_BAD_DIGEST;
      s->err.message = "The Content-MD5 you specified did not match what we received.";
      ldpp_dout(this, 5) << s->err.message
                       << " Specified content md5: " << content_md5
                       << ", calculated content md5: " << data_hash_res
                       << dendl;
      return;
    }
  }

  // 拒绝格式无效或缺少配置根节点的文档。
  if (!parser.parse(buf, data.length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  try {
    RGWXMLDecoder::decode_xml("LifecycleConfiguration", config, &parser);
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "Bad lifecycle configuration: " << err << dendl;
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  // 重建内部规则集合，通过校验才继续转发。
  op_ret = config.rebuild(new_config);
  if (op_ret < 0)
    return;

  if (s->cct->_conf->subsys.should_gather<ceph_subsys_rgw, 15>()) {
    XMLFormatter xf;
    new_config.dump_xml(&xf);
    stringstream ss;
    xf.flush(ss);
    ldpp_dout(this, 15) << "New LifecycleConfiguration:" << ss.str() << dendl;
  }

  // 先由元数据主区域接受变更。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 通过生命周期服务写入本地配置和调度所需状态。
  op_ret = driver->get_rgwlc()->set_bucket_config(this, y, s->bucket.get(),
                                                  s->bucket_attrs, &new_config);
  if (op_ret < 0) {
    return;
  }
  return;
}

// 主区域接受删除后再清除本地生命周期配置。
void RGWDeleteLC::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // remove RGW_ATTR_LC and remove the bucket from the 'lc list'
  constexpr bool update_attrs = true;
  // 通过生命周期服务移除桶配置，保留其返回的错误。
  op_ret = driver->get_rgwlc()->remove_bucket_config(this, y, s->bucket.get(),
                                                     update_attrs);
  if (op_ret < 0) {
    return;
  }
  return;
}

// 读取跨域规则前检查桶级策略条件。
int RGWGetCORS::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketCORS)) {
    return -EACCES;
  }

  return 0;
}

// 区分跨域属性读取失败和桶尚未设置规则。
void RGWGetCORS::execute(optional_yield y)
{
  op_ret = read_bucket_cors();
  if (op_ret < 0)
    return ;

  if (!cors_exist) {
    ldpp_dout(this, 2) << "No CORS configuration set yet for this bucket" << dendl;
    op_ret = -ERR_NO_CORS_FOUND;
    return;
  }
}

// 更新跨域规则需要配置写权限。
int RGWPutCORS::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketCORS)) {
    return -EACCES;
  }

  return 0;
}

// 解析并转发跨域配置，随后合入本地桶属性。
void RGWPutCORS::execute(optional_yield y)
{
  rgw_raw_obj obj;

  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 桶版本竞争时重新执行属性合并。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this] {
      rgw::sal::Attrs attrs(s->bucket_attrs);
      attrs[RGW_ATTR_CORS] = cors_bl;
      return s->bucket->merge_and_store_attrs(this, attrs, s->yield);
    }, y);
}

// 删除规则检查与设置跨域配置相同的写权限。
int RGWDeleteCORS::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  // No separate delete permission
  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketCORS)) {
    return -EACCES;
  }

  return 0;
}

// 转发成功后从本地桶属性中删除跨域配置。
void RGWDeleteCORS::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this] {
      // 每轮重试重新检查规则是否存在，避免盲目写回。
      op_ret = read_bucket_cors();
      if (op_ret < 0)
	return op_ret;

      if (!cors_exist) {
	ldpp_dout(this, 2) << "No CORS configuration set yet for this bucket" << dendl;
	op_ret = -ENOENT;
	return op_ret;
      }

      rgw::sal::Attrs& attrs = s->bucket->get_attrs();
      attrs.erase(RGW_ATTR_CORS);
      op_ret = s->bucket->put_info(this, false, real_time(), s->yield);
      if (op_ret < 0) {
	ldpp_dout(this, 0) << "RGWLC::RGWDeleteCORS() failed to set attrs on bucket=" << s->bucket->get_name()
			 << " returned err=" << op_ret << dendl;
      }
      return op_ret;
    }, y);
}

// 从已匹配的预检规则提取允许头和缓存时长。
void RGWOptionsCORS::get_response_params(string& hdrs, string& exp_hdrs, unsigned *max_age) {
  get_cors_response_headers(this, rule, req_hdrs, hdrs, exp_hdrs, max_age);
}

// 同时匹配来源、请求方法和请求头，未命中可再试全局规则。
int RGWOptionsCORS::validate_cors_request(RGWCORSConfiguration *cc) {
  rule = cc->match_rule(origin, req_meth, req_hdrs);
  if (!rule) {
    ldpp_dout(this, 10) << "no CORS rule matching origin=" << origin
                        << " method=" << req_meth << dendl;
    return -ENOENT;
  }

  return 0;
}

// 全局规则也必须满足本次预检的全部匹配条件。
int RGWOptionsCORS::validate_global_cors_request(RGWCORSRule *global_cors_rule) {
  ldpp_dout(this, 20) << "Validating request with global CORS" << dendl;
  rule = global_cors_rule;
  if (!rule || !rule->matches(origin, req_meth, req_hdrs)) {
    ldpp_dout(this, 10) << "no global CORS rule matching origin=" << origin
                        << " method=" << req_meth << dendl;
    return -ENOENT;
  }

  return 0;
}

// 组合桶级和全局规则来回答浏览器预检。
void RGWOptionsCORS::execute(optional_yield y)
{
  op_ret = read_bucket_cors();
  read_global_cors();
  if (!cors_exist) {
      ldpp_dout(this, 2) << "No CORS configuration set yet for this bucket nor globally" << dendl;
      op_ret = -ENOENT;
      return;
  }

  origin = s->info.env->get("HTTP_ORIGIN");
  // 预检必须明确提供来源及预期的实际请求方法。
  if (!origin) {
    ldpp_dout(this, 0) << "Missing mandatory Origin header" << dendl;
    op_ret = -EINVAL;
    return;
  }
  req_meth = s->info.env->get("HTTP_ACCESS_CONTROL_REQUEST_METHOD");
  if (!req_meth) {
    ldpp_dout(this, 0) << "Missing mandatory Access-control-request-method header" << dendl;
    op_ret = -EINVAL;
    return;
  }
  req_hdrs = s->info.env->get("HTTP_ACCESS_CONTROL_REQUEST_HEADERS");
  // 桶规则优先，匹配失败且存在全局规则才回退。
  op_ret = validate_cors_request(&bucket_cors);
  if ((op_ret < 0 || !rule) && optional_global_cors.has_value()) {
    op_ret = validate_global_cors_request(&(*optional_global_cors)) ;
  }
  if (op_ret < 0 || !rule) {
    origin = req_meth = NULL;
    return;
  }
}

// 查询请求者付费模式需要读取桶计费配置的权限。
int RGWGetRequestPayment::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketRequestPayment)) {
    return -EACCES;
  }

  return 0;
}

// 输出计费模式前补齐桶响应信息。
void RGWGetRequestPayment::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 直接使用桶实例保存的请求者付费开关。
void RGWGetRequestPayment::execute(optional_yield y)
{
  requester_pays = s->bucket->get_info().requester_pays;
}

// 变更付费主体需单独的桶级配置权限。
int RGWSetRequestPayment::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketRequestPayment)) {
    return -EACCES;
  }

  return 0;
}

// 接收付费主体配置前执行通用准备。
void RGWSetRequestPayment::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 主区域接受请求后持久化本地桶的付费开关。
void RGWSetRequestPayment::execute(optional_yield y)
{

  op_ret = get_params(y);
  if (op_ret < 0)
    return;
  
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &in_data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  s->bucket->get_info().requester_pays = requester_pays;
  op_ret = s->bucket->put_info(this, false, real_time(), y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket->get_name()
		     << " returned err=" << op_ret << dendl;
    return;
  }
  s->bucket_attrs = s->bucket->get_attrs();
}

// 创建上传会话时按目标键的写权限检查标签和加密条件。
int RGWInitMultipart::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  // add server-side encryption headers
  // 将请求加密头加入条件环境，避免初始化时绕过桶的加密限制。
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);

  if (!verify_bucket_permission(this, s, ARN(s->object->get_obj()),
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  return 0;
}

// 在创建会话前执行通用请求准备。
void RGWInitMultipart::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 将最终对象所需的属性保存到上传会话，供写段和合并共用。
void RGWInitMultipart::execute(optional_yield y)
{
  multipart_trace = tracing::rgw::tracer.start_trace(tracing::rgw::MULTIPART, s->trace_enabled);
  bufferlist aclbl, tracebl;

  // 解析协议参数后才能判断新对象的公开授权。
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  // the acl set here is applied to the completed object
  // 桶禁止公开授权时不创建上传元对象。
  if (s->public_access_block.BlockPublicAcls && policy.is_public(this)) {
    op_ret = -EACCES;
    return;
  }

  // 缺少目标键时不继续初始化。
  if (rgw::sal::Object::empty(s->object.get()))
    return;

  if (multipart_trace) {
    tracing::encode(multipart_trace->GetContext(), tracebl);
    attrs[RGW_ATTR_TRACE] = tracebl;
  }

  // 把创建时的 ACL 和通用属性留给合并后的对象。
  policy.encode(aclbl);
  attrs[RGW_ATTR_ACL] = aclbl;

  populate_with_generic_attrs(s, attrs);

  /* select encryption mode */
  // 先建立加密属性，失败时不能签发上传标识。
  op_ret = prepare_encryption(attrs);
  if (op_ret != 0)
    return;

  // 合入用户元数据和标签，后续单段不必重复携带。
  op_ret = rgw_get_request_metadata(this, s->cct, s->info, attrs);
  if (op_ret < 0) {
    return;
  }

  encode_obj_tags_attr(obj_tags, attrs);
  rgw_cond_decode_objtags(s, attrs);

  std::unique_ptr<rgw::sal::MultipartUpload> upload;
  // 根据目标键取得会话句柄，实际上传标识由初始化生成。
  upload = s->bucket->get_multipart_upload(s->object->get_name(),
				       upload_id);

  /* apparently, we are assured of upload */
  // 法律保留和保留期由会话传给最终对象。
  upload->obj_legal_hold = obj_legal_hold;
  upload->obj_retention = obj_retention;
  // 固定校验算法与组合标志，后续各段需与之兼容。
  upload->cksum_type = cksum_algo;
  /* cksum_flags have been validated against algorithm, so, e.g., if
   * FLAG_COMPOSITE is set, the algorithm can be used with a composite/
   * digest checksum (e.g., it's not CRC64NVME) */
  upload->cksum_flags = cksum_flags;

  // 由后端持久化会话属性与放置规则，成功后才读取上传标识。
  op_ret = upload->init(this, s->yield, s->owner, s->dest_placement, attrs);
  if (op_ret == 0) {
    upload_id = upload->get_upload_id();
  }
  s->trace->SetAttribute(tracing::rgw::UPLOAD_ID, upload_id);
  multipart_trace->UpdateName(tracing::rgw::MULTIPART + upload_id);

} /* RGWInitMultipart::execute() */

// 完成请求也会写新对象，先去掉请求指定的目标版本。
int RGWCompleteMultipart::init_processing(optional_yield y)
{
  // see RGWPutObj::init_processing()
  s->object->clear_instance();

  return RGWOp::init_processing(y);
}

// 合并会改变目标键，重新按当前策略检查写权限。
int RGWCompleteMultipart::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  // add server-side encryption headers
  // 让合并请求携带的加密头参与策略求值。
  rgw_iam_add_crypt_attrs(s->env, s->info.crypt_attribute_map);

  if (!verify_bucket_permission(this, s, ARN(s->object->get_obj()),
                                rgw::IAM::s3PutObject)) {
    return -EACCES;
  }

  return 0;
}

// 在读取分段清单前执行共用请求准备。
void RGWCompleteMultipart::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 从后端返回的分段记录组合校验值，无需重新读取整个正文。
static inline int
try_sum_part_cksums(const DoutPrefixProvider *dpp,
		    CephContext *cct,
		    rgw::sal::MultipartUpload* upload,
		    RGWMultiCompleteUpload* parts,
		    std::optional<rgw::cksum::Cksum>& out_cksum,
		    std::optional<std::string>& armored_cksum,
		    optional_yield y)
{
  /* 1. need checksum-algorithm header (if invalid, fail)
     2. conditional on have-checksum,
     3. need digest for supplied algo
     4. iterate over parts, confirm each has same algo, if not, fail
     5. for each part-checksum, accumlate bytes into new checksum
     6. return armored and append "-<nparts>"
     7. verify -- if invalid, fail */

    /* rgw_sal.h says that list_parts is called for the side effect of loading
     * the parts of an upload into "cache"--the api is strange and truncated
     * flag suggests that it needs to be called multiple times to handle large
     * uploads--but does not explain how that affects the hidden cache;  I'm
     * assuming it turns over? */

  int op_ret = 0;
  bool truncated = false;
  // 从起始标记开始，每次按请求列出的段数取一页。
  int marker = 0;
  auto num_parts = int(parts->parts.size());

  rgw::cksum::Type& cksum_type = upload->cksum_type;
  uint16_t cksum_flags = upload->cksum_flags;

  int again_count{0};
 again:
  // 下一页沿用后端写回的标记，读取失败立即终止组合。
  op_ret = upload->list_parts(dpp, cct, num_parts, marker,
			      &marker, &truncated, y);
  if (op_ret < 0) {
    return op_ret;
  }

  // 返回截断时继续分页，退出循环后才读取会话缓存。
  if (truncated) {

    ldpp_dout_fmt(dpp, 20,
		  "WARNING: {} upload->list_parts {} {} truncated, "
		  "again_count={}!",
		  __func__, num_parts, marker, again_count);

    truncated = false;
    ++again_count;
    goto again;
  }

  // 没有启用校验算法时不生成组合值。
  if (cksum_type == rgw::cksum::Type::none) [[unlikely]] {
    /* ordinary, no-checksum case */
    return 0;
  }

  // 算法和会话标志共同确定如何合并各段结果。
  auto cksum_combiner = rgw::cksum::CombinerFactory(cksum_type, cksum_flags);

  /* returns the parts (currently?) in cache */
  auto parts_ix{0};
  auto& parts_map = upload->get_parts();
  // 按缓存的段号顺序取校验记录。
  for (auto& part : parts_map) {
    ++parts_ix;
    auto& part_cksum = part.second->get_cksum();

    // 缺少任一参与组合的校验值都无法继续。
    if (! part_cksum) {
      ldpp_dout_fmt(dpp, 0,
		    "ERROR: multipart part checksum not present (ix=={})",
		    parts_ix);
      op_ret = -ERR_INVALID_REQUEST;
      return op_ret;
    }

    ldpp_dout_fmt(dpp, 16,
		  "INFO: {} iterate part: {} {} {}",
		  __func__, parts_ix, part_cksum->type_string(),
		  part_cksum->to_armor());

    // 拒绝把不同算法的结果混在同一上传中。
    if ((part_cksum->type != cksum_type)) {
      /* if parts have inconsistent checksum, fail now */

      ldpp_dout_fmt(dpp, 14,
		    "ERROR: multipart part checksum type mismatch\n\tcomplete "
		    "multipart header={} part={}",
		    to_string(part_cksum->type), to_string(cksum_type));

      op_ret = -ERR_INVALID_REQUEST;
      return op_ret;
    }

    /* the checksum of the final object is a checksum (of the same type,
     * presumably) of the concatenated checksum bytes of the parts, plus
     * "-<num-parts>.  See
     * https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html#large-object-checksums
     */
    // 同时提供段长度，让依赖字节数的组合算法正确拼接。
    cksum_combiner->append(*part_cksum, part.second->get_size());

  } /* all-parts */

  /* we cannot verify this checksum, only compute it */
  // 保留结构化结果用于存储，另生成响应所用的文本。
  out_cksum = cksum_combiner->final();

  armored_cksum = [&]() -> std::string {
    std::string armor = out_cksum->to_armor();
    // 只有复合校验值才追加段数后缀。
    if (out_cksum->composite()) {
      armor += fmt::format("-{}", num_parts);
    }
    return armor;
  }();

  ldpp_dout_fmt(dpp, 16,
		"INFO: {} combined checksum {} {}",
		__func__,
		out_cksum->type_string(),
		out_cksum->to_armor(),
		*armored_cksum);

  return op_ret;
} /* try_sum_part_chksums */

// 校验合并清单，在上传元对象上与其他完成和中止请求互斥。
void RGWCompleteMultipart::execute(optional_yield y)
{
  RGWMultiCompleteUpload* parts;
  RGWMultiXMLParser parser;
  std::unique_ptr<rgw::sal::MultipartUpload> upload;
  off_t ofs = 0;
  uint64_t olh_epoch = 0;

  op_ret = get_params(y);
  if (op_ret < 0)
    return;
  // 先取得系统指定的目标版本及逻辑头序号。
  op_ret = get_system_versioning_params(s, &olh_epoch, &version_id);
  if (op_ret < 0) {
    return;
  }

  // 请求必须包含可解析的分段清单。
  if (!data.length()) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  // 解析器初始化失败属于内部错误，与输入格式错误区分。
  if (!parser.init()) {
    op_ret = -EIO;
    return;
  }

  if (!parser.parse(data.c_str(), data.length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  // 先查标准根节点，未取得有效段时再试兼容名称。
  parts = static_cast<RGWMultiCompleteUpload *>(parser.find_first("CompleteMultipartUpload"));
  if (!parts || parts->parts.empty()) {
    // CompletedMultipartUpload is incorrect but some versions of some libraries use it, see PR #41700
    parts = static_cast<RGWMultiCompleteUpload *>(parser.find_first("CompletedMultipartUpload"));
  }

  // 两种名称都没有提供分段时拒绝空合并。
  if (!parts || parts->parts.empty()) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  // 访问会话前先限制待合并的段数。
  if ((int)parts->parts.size() >
      s->cct->_conf->rgw_multipart_part_upload_limit) {
    op_ret = -ERANGE;
    return;
  }

  // 用目标键和上传标识定位同一会话，读取放置和校验配置。
  upload = s->bucket->get_multipart_upload(s->object->get_name(), upload_id);

  rgw_placement_rule* dest_placement;
  op_ret = upload->get_info(this, s->yield, &dest_placement);

  ldpp_dout(this, 16) <<
    fmt::format("INFO: {}->get_multipart_upload for obj {}, {} cksum_type {}",
		s->bucket->get_name(),
		s->object->get_name(), upload_id,
		(!!upload) ? to_string(upload->cksum_type) : "nil")
		<< dendl;

  if (op_ret < 0) {
    /* XXX this fails consistently when !checksum */
    ldpp_dout(this, 0) <<
      "WARNING: MultipartUpload::get_info() for placement failed "
		       << "ret=" << op_ret << dendl;
    // 已知需要校验时不能忽略配置读取失败，否则还可继续核对元对象。
    if (upload->cksum_type != rgw::cksum::Type::none) {
      op_ret =  -ERR_INTERNAL_ERROR;
      return;
    }
  }

  RGWCompressionInfo cs_info;
  bool compressed = false;
  uint64_t accounted_size = 0;

  list<rgw_obj_index_key> remove_objs; /* objects to be removed from index listing */

  // 锁作用在本次上传的元对象上，按最终对象名选择散列位置。
  std::unique_ptr<rgw::sal::Object> meta_obj = upload->get_meta_obj();
  meta_obj->set_in_extra_data(true);
  meta_obj->set_hash_source(s->object->get_name());

  /* take a cls lock on meta_obj to prevent racing completions (or retries)
     from deleting the parts*/
  // 配置值是单次租期的秒数，RADOS 取锁后每隔半个租期尝试续租。
  int max_lock_secs_mp =
    s->cct->_conf.get_val<int64_t>("rgw_mp_lock_max_time");
  const ceph::timespan dur = std::chrono::seconds(max_lock_secs_mp);

  // 完成和中止使用同一锁名，写单段仍可能与此处并发。
  serializer = meta_obj->get_serializer(this, y, "RGWCompleteMultipart");
  op_ret = serializer->try_lock(this, dur, y);
  // 元对象消失也可能是上次合并已成功但响应丢失。
  if (op_ret == -ENOENT) {
    // CompleteMultipartUpload should be idempotent - return success if the
    // upload already completed. but note that this check isn't reliable in
    // cases where the upload completed successfully but was later overwritten
    // or deleted
    // 仅在现有对象的实体标签匹配请求清单时恢复成功结果。
    if (check_previously_completed(parts)) {
      ldpp_dout(this, 4) << "NOTICE: This multipart completion is already completed" << dendl;
      op_ret = 0;
      return;
    }
    s->err.message = "The specified multipart upload does not exist.";
    // 无法证明已完成时向客户端报告上传不存在。
    op_ret = -ERR_NO_SUCH_UPLOAD;
    return;
  }
  // 其余取锁错误统一返回内部错误，响应消息提示已有合并在进行。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "failed to acquire lock" << dendl;
    op_ret = -ERR_INTERNAL_ERROR;
    s->err.message = "This multipart completion is already in progress";
    return;
  }

  // 持锁读取会话属性，后续早退由响应阶段负责释放仍持有的锁。
  op_ret = meta_obj->get_obj_attrs(s->yield, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << meta_obj
		     << " ret=" << op_ret << dendl;
    return;
  }

  // 用初始化保存的属性核对本次合并的加密要求。
  op_ret = verify_encryption(meta_obj->get_attrs(), upload->cksum_type);
  if (op_ret < 0) {
    return;
  }
  s->trace->SetAttribute(tracing::rgw::UPLOAD_ID, upload_id);
  jspan_context trace_ctx(false, false);
  extract_span_context(meta_obj->get_attrs(), trace_ctx);
  multipart_trace = tracing::rgw::tracer.add_span(name(), trace_ctx);

  /* checksum computation */
  // 仅为启用了校验的上传汇总各段结果。
  if (upload->cksum_type != rgw::cksum::Type::none) {
    op_ret = try_sum_part_cksums(this, s->cct, upload.get(), parts, cksum,
				 armored_cksum, y);
    if (op_ret < 0) {
      ldpp_dout(this, 16) << "ERROR: try_sum_part_cksums failed, obj="
			  << meta_obj << " ret=" << op_ret << dendl;
      return;
    }
  }

  // 选定最终实例，启用版本时优先使用系统传来的版本号。
  if (s->bucket->versioning_enabled()) {
    if (!version_id.empty()) {
      s->object->set_instance(version_id);
    } else {
      s->object->gen_rand_obj_instance_name();
      version_id = s->object->get_instance();
    }
  } else {
    // see RGWPutObj::execute()
    // 未启用版本时解除读属性时可能固定的实例。
    s->object->clear_instance();
  }

  // 以会话属性为最终对象属性的基础。
  auto& target_attrs = meta_obj->get_attrs();

  if (cksum) {
    /* validate computed checksum against supplied checksum, if present */
    // 提取客户端随完成请求提供的整对象校验值。
    auto [hdr_cksum, supplied_cksum] =
      rgw::putobj::find_hdr_cksum(*(s->info.env));

      ldpp_dout_fmt(this, 10,
		    "INFO: client supplied checksum {}: {} ",
		    hdr_cksum.header_name(), supplied_cksum);

    /* in late 2024, we observed some minio SDK clients assert a checksum that
     * was a cryptographically valid *digest*, but omitted the part count;
     *
     * in addition, from 2025, AWS specifies that multipart uploads using CRC
     * checksums may (CRC32, CRC32c) or must (CRC64NVME) be computed as full
     * object checksums [1], so perhaps should not suffix a part count.
     *
     * for the present, it appears safe to accept both forms regardless of the
     * checksum algorithm.
     *
     * [1] https://docs.aws.amazon.com/AmazonS3/latest/userguide/checking-object-integrity.html
     */

    // 未提供期望值时仍可保存服务端计算结果。
    if (! supplied_cksum.empty()) {
      const std::string_view acm = *armored_cksum;
      const std::string_view scm = supplied_cksum;
      // 完整文本不同才退回比较摘要前缀，复合值先扣除段数后缀长度。
      if (scm != acm) {
        auto c_len = acm.length();
        if (cksum->composite()) {
          auto parts_suffix = fmt::format("-{}", parts->parts.size());
          c_len -= parts_suffix.length();
        }
        auto c_res = scm.compare(0, c_len, acm, 0, c_len);
        // 摘要部分不同则在写入目标前终止。
        if (c_res != 0) {
          ldpp_dout_fmt(this, 4,
                        "{} content checksum mismatch"
                        "\n\tcalculated={} != \n\texpected={}",
                        hdr_cksum.header_name(), armored_cksum, supplied_cksum);
          op_ret = -ERR_BAD_DIGEST;
          return;
        }
      }
    }

    buffer::list cksum_bl;
    // 将结构化校验值随目标属性一起传给存储驱动。
    cksum->encode(cksum_bl);
    target_attrs.emplace(RGW_ATTR_CKSUM, std::move(cksum_bl));
  } /* cksum */

  // 通知过滤和最终合并都要看到会话继承的属性。
  s->object->set_attrs(target_attrs);

  // make reservation for notification if needed
  std::unique_ptr<rgw::sal::Notification> res;
  res = driver->get_notification(
	    s->object.get(), nullptr, s,
	    rgw::notify::ObjectCreatedCompleteMultipartUpload, y);
  // 为最终对象创建事件预留空间，失败时仍未执行合并。
  op_ret = res->publish_reserve(this);
  if (op_ret < 0) {
    return;
  }

  // 引用元对象的版本跟踪器，删除冲突后重读属性会更新同一份版本记录。
  RGWObjVersionTracker& objv_tracker = meta_obj->get_version_tracker();

  using prefix_map_t = rgw::sal::MultipartUpload::prefix_map_t;
  prefix_map_t processed_prefixes; 

  // no etag and size before completion
  // 在提交合并前写桶日志，失败时保留上传会话。
  op_ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Journal, s->object.get(), s, canonical_name(), "", 0, this, y, false, false, false);
  if (op_ret < 0) {
    return;
  }

  // RADOS 续租失败会清除持锁标志，提交前发现失锁就停止，避免与另一请求争写对象头。
  if (!serializer->is_locked()) {
    // lock renewal failed, it's not safe to commit the head object
    op_ret = -ERR_INTERNAL_ERROR;
    s->err.message = "This multipart completion is already in progress";
    return;
  }

  // 由后端按清单和条件头完成目标写入，回传长度、待清理项和已用前缀。
  op_ret =
    upload->complete(this, y, s->cct, parts->parts, remove_objs, accounted_size,
                     compressed, cs_info, ofs, s->req_id, s->owner, olh_epoch,
                     s->object.get(), processed_prefixes, if_match, if_nomatch);

  // 合并失败时跳过元对象删除，进入统一响应收尾。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: upload complete failed ret=" << op_ret << dendl;
    return;
  }

  // 目标写入已完成，随后清理会话时使用独立的返回码。
  s->obj_size = ofs;

  // 清掉本轮合并已处理的条目，后续只收集并发产生的孤段。
  remove_objs.clear();

  // use cls_version_check() when deleting the meta object to detect part uploads that raced
  // with upload->complete(). any parts that finish after that won't be part of the final
  // upload, so they need to be gc'd and removed from the bucket index before retrying
  // deletion of the multipart meta object
  static constexpr auto MAX_DELETE_RETRIES = 15u;
  // 最多尝试删除十五次，仅版本冲突且仍有次数时继续。
  for (auto i = 0u; i < MAX_DELETE_RETRIES; i++) {
    // remove the upload meta object ; the meta object is not versioned
    // when the bucket is, as that would add an unneeded delete marker
    // 带版本检查直接删除元对象，避免在版本桶产生删除标记。
    int ret = meta_obj->delete_object(this, y, rgw::sal::FLAG_PREVENT_VERSIONING, &remove_objs, &objv_tracker);
    if (ret != -ECANCELED || i == MAX_DELETE_RETRIES - 1) {
      if (ret >= 0) {
        /* serializer's exclusive lock is released */
        // 删除成功意味着附着的锁也已释放，响应阶段无需重复解锁。
        serializer->clear_locked();
      } else {
        ldpp_dout(this, 1) << "ERROR: failed to remove object " << meta_obj << ", ret: " << ret << dendl;
      }
      break;
    }

    ldpp_dout(this, 20) << "deleting meta_obj is cancelled due to mismatch cls_version: " << objv_tracker << dendl;
    // 版本冲突说明元对象已变化，丢弃旧跟踪值后重新读取。
    objv_tracker.clear();

    ret = meta_obj->get_obj_attrs(s->yield, this);
    // 无法获得新版本就结束清理，不推翻已经成功的合并。
    if (ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to get obj attrs, obj=" << meta_obj
			 << " ret=" << ret << dendl;

      if (ret != -ENOENT) {
	ldpp_dout(this, 0) << "ERROR: failed to remove object " << meta_obj << dendl;
      }
      break;
    }

    // 对照已使用的前缀清理迟到的孤段，失败只记日志并继续尝试删除。
    ret = upload->cleanup_orphaned_parts(this, s->cct, y, meta_obj->get_obj(), remove_objs, processed_prefixes);
    if (ret < 0) {
      ldpp_dout(this, 0) << "ERROR: failed to cleanup orphaned parts. ret=" << ret << dendl;
    }
  }

  const ceph::real_time upload_time = upload->get_mtime();
  // 从最终对象属性取实体标签，供响应和事件共用。
  etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();

  // send request to notification manager
  // 事件提交失败不会重新执行合并。
  auto ret = res->publish_commit(this, ofs, upload_time, etag, s->object->get_instance());
  if (ret < 0) {
    ldpp_dout(this, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
    // too late to rollback operation, hence op_ret is not set here
  }
} // RGWCompleteMultipart::execute

// 用现有对象的分段实体标签辨认重复的完成请求。
bool RGWCompleteMultipart::check_previously_completed(const RGWMultiCompleteUpload* parts)
{
  // re-calculate the etag from the parts and compare to the existing object
  // 无法读到目标属性时缺少证明上次完成的依据。
  int ret = s->object->get_obj_attrs(s->yield, this);
  if (ret < 0) {
    ldpp_dout(this, 0) << __func__ << "() ERROR: get_obj_attrs() returned ret=" << ret << dendl;
    return false;
  }
  rgw::sal::Attrs sattrs = s->object->get_attrs();
  string oetag = sattrs[RGW_ATTR_ETAG].to_str();

  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  // 按段号顺序去掉引号并还原二进制摘要，不能直接散列十六进制文本。
  for (const auto& [index, part] : parts->parts) {
    std::string partetag = rgw_string_unquote(part);
    char petag[CEPH_CRYPTO_MD5_DIGESTSIZE];
    hex_to_buf(partetag.c_str(), petag, CEPH_CRYPTO_MD5_DIGESTSIZE);
    hash.Update((const unsigned char *)petag, sizeof(petag));
    ldpp_dout(this, 20)
      << __func__ << "() re-calculating multipart etag: part: "
      << index << ", etag: " << partetag << dendl;
  }

  unsigned char final_etag[CEPH_CRYPTO_MD5_DIGESTSIZE];
  std::string final_etag_str;
  final_etag_str.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 16);
  hash.Final(final_etag);
  buf_to_hex(final_etag, std::back_inserter(final_etag_str));
  // 摘要后附上段数，形成可与已存标签比较的完整值。
  fmt::format_to(std::back_inserter(final_etag_str), "-{}", parts->parts.size());

  // 即使目标同名，标签不匹配也不能认定本次上传已完成。
  if (oetag.compare(final_etag_str) != 0) {
    ldpp_dout(this, 1) << __func__ << "() NOTICE: etag mismatch: object etag:"
                                  << oetag << ", re-calculated etag:" << final_etag_str << dendl;
    return false;
  }
  ldpp_dout(this, 5) << __func__
                     << "() object etag and re-calculated etag match, etag: "
                     << oetag << dendl;
  // 匹配后复用现有标签，并尝试恢复响应需要的校验信息。
  etag = oetag;

  /* assign cksum and armored_cksum */
  auto iter = sattrs.find(RGW_ATTR_CKSUM);
  if (iter != sattrs.end()) {
    auto bliter = iter->second.cbegin();
    try {
      rgw::cksum::Cksum tcksum;
      tcksum.decode(bliter);
      cksum = std::move(tcksum);

      /* extract a multipart etag's part-count suffix, or "" if
       * (impossibly) it's not present */
      // 从已验证的标签取段数后缀，供复合校验响应使用。
      auto extract_part_count = [](std::string& etag) -> std::string {
        std::string str{""};
        auto pos = etag.find("-");
        if (pos != std::string::npos) {
          str = etag.substr(pos, etag.length()-pos);
        }
          return str;
      };

      armored_cksum = cksum->to_armor();
      if (cksum->composite()) {
        *armored_cksum += extract_part_count(etag);
      }
    // 附加校验属性解码失败不改变先前的标签匹配结果。
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "ERROR: could not decode stored cksum, caught buffer::error" << dendl;
    }
  }

  return true;
}

// 在发送响应前统一处理合并途中早退遗留的锁。
void RGWCompleteMultipart::complete()
{
  /* release exclusive lock iff not already */
  // 仍标记持锁时才解锁，RADOS 会先等续租协程退出，解锁错误不替换合并结果。
  if (unlikely(serializer.get() && serializer->is_locked())) {
    int r = serializer->unlock(this, s->yield);
    if (r < 0) {
      ldpp_dout(this, 0) << "WARNING: failed to unlock " << *serializer.get() << dendl;
    }
  }

  send_response();
}

// 中止使用独立的上传取消权限，不能从写权限推导。
int RGWAbortMultipart::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  if (!verify_bucket_permission(this, s, ARN(s->object->get_obj()),
                                rgw::IAM::s3AbortMultipartUpload)) {
    return -EACCES;
  }

  return 0;
}

// 在取消会话前完成共用请求准备。
void RGWAbortMultipart::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 按上传标识取消未完成的会话并释放互斥锁。
void RGWAbortMultipart::execute(optional_yield y)
{
  op_ret = -EINVAL;
  string upload_id;
  upload_id = s->info.args.get("uploadId");
  std::unique_ptr<rgw::sal::Object> meta_obj;
  std::unique_ptr<rgw::sal::MultipartUpload> upload;

  // 缺少上传标识或目标键时沿用参数错误。
  if (upload_id.empty() || rgw::sal::Object::empty(s->object.get()))
    return;

  upload = s->bucket->get_multipart_upload(s->object->get_name(), upload_id);
  // 从上传元对象读取跟踪信息，是否还能中止由后面的取锁结果决定。
  meta_obj = upload->get_meta_obj();
  meta_obj->set_in_extra_data(true);
  meta_obj->get_obj_attrs(s->yield, this);

  jspan_context trace_ctx(false, false);
  if (tracing::rgw::tracer.is_enabled()) {
    // read meta object attributes for trace info
    extract_span_context(meta_obj->get_attrs(), trace_ctx);
  }
  multipart_trace = tracing::rgw::tracer.add_span(name(), trace_ctx);

  int max_lock_secs_mp =
    s->cct->_conf.get_val<int64_t>("rgw_mp_lock_max_time");
  const ceph::timespan dur = std::chrono::seconds(max_lock_secs_mp);
  // 与合并路径争用同一个有时限的元对象锁。
  auto serializer = meta_obj->get_serializer(this, y, "RGWCompleteMultipart");
  op_ret = serializer->try_lock(this, dur, y);
  if (op_ret < 0) {
    // 元对象不存在时转换为协议的上传不存在错误。
    if (op_ret == -ENOENT) {
      op_ret = -ERR_NO_SUCH_UPLOAD;
    }
    return;
  }
  // 中止失败也要尝试解锁，操作结果保留后端中止返回码。
  op_ret = upload->abort(this, s->cct, y);
  serializer->unlock(this, y);
}

// 列单个会话的分段使用对象级列段权限。
int RGWListMultipart::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  if (!verify_object_permission(this, s, rgw::IAM::s3ListMultipartUploadParts))
    return -EACCES;

  return 0;
}

// 读取分段列表前执行通用准备。
void RGWListMultipart::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 从会话属性恢复授权及校验信息，再按段号分页。
void RGWListMultipart::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  upload = s->bucket->get_multipart_upload(s->object->get_name(), upload_id);

  rgw::sal::Attrs attrs;
  // 读取会话的放置规则和属性，读错或 ACL 损坏都不能继续列段。
  op_ret = upload->get_info(this, s->yield, &placement, &attrs);
  /* decode policy */
  map<string, bufferlist>::iterator iter = attrs.find(RGW_ATTR_ACL);
  if (iter != attrs.end()) {
    auto bliter = iter->second.cbegin();
    try {
      policy.decode(bliter);
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
      op_ret = -EIO;
    }
  }
  if (op_ret < 0)
    return;

  // 仅在保存了校验属性时解码，损坏时报告存储错误。
  iter = attrs.find(RGW_ATTR_CKSUM);
  if (iter != attrs.end()) {
    auto bliter = iter->second.cbegin();
    try {
      rgw::cksum::Cksum tcksum;
      tcksum.decode(bliter);
      cksum = std::move(tcksum);
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "ERROR: could not decode stored cksum, caught buffer::error" << dendl;
      op_ret = -EIO;
    }
  }
  if (op_ret < 0)
    return;

  // 按段数上限和起始标记查询，并带回是否还有下一页。
  op_ret = upload->list_parts(this, s->cct, max_parts, marker, NULL, &truncated, y);
}

// 列桶内所有未完成上传使用桶级权限和桶标签。
int RGWListBucketMultiparts::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this,
                                s,
				rgw::IAM::s3ListBucketMultipartUploads))
    return -EACCES;

  return 0;
}

// 进入上传会话列表读取前执行共用准备。
void RGWListBucketMultiparts::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 按前缀列出上传会话，以对象键和上传标识共同续页。
void RGWListBucketMultiparts::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  // Swift 路径参数隐含斜杠分隔，不允许另给前缀或分隔符。
  if (s->prot_flags & RGW_REST_SWIFT) {
    string path_args;
    path_args = s->info.args.get("path");
    if (!path_args.empty()) {
      if (!delimiter.empty() || !prefix.empty()) {
        op_ret = -EINVAL;
        return;
      }
      prefix = path_args;
      delimiter="/";
    }
  }

  // 由桶接口读取上传列表和公共前缀。
  op_ret = s->bucket->list_multiparts(this, prefix, marker_meta,
				      delimiter, max_uploads, uploads,
				      &common_prefixes, &is_truncated, y);
  if (op_ret < 0) {
    return;
  }

  // 同一个键可有多个会话，非空页要同时保存最后一项的两个标记。
  if (!uploads.empty()) {
    next_marker_key = uploads.back()->get_key();
    next_marker_upload_id = uploads.back()->get_upload_id();
  }
}

void RGWGetHealthCheck::execute(optional_yield y)
{
  if (!g_conf()->rgw_healthcheck_disabling_path.empty() &&
      (::access(g_conf()->rgw_healthcheck_disabling_path.c_str(), F_OK) == 0)) {
    /* Disabling path specified & existent in the filesystem. */
    op_ret = -ERR_SERVICE_UNAVAILABLE; /* 503 */
  } else {
    op_ret = 0; /* 200 OK */
  }
}

// 在批量删除授权前解析请求级选项。
int RGWDeleteMultiObj::init_processing(optional_yield y)
{
  int ret = get_params(y);
  if (ret) {
    return ret;
  }

  return RGWOp::init_processing(y);
}

// 批次级判断只准备公共条件，实际删除权限逐键核对。
int RGWDeleteMultiObj::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
  if (has_s3_existing_tag || has_s3_resource_tag)
    rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  // 记录是否有权绕过治理保留，后续仍要检查各对象的保护状态。
  if (s->bucket->get_info().obj_lock_enabled() && bypass_governance_mode) {
    // require s3BypassGovernanceRetention for x-amz-bypass-governance-retention
    bypass_perm = verify_bucket_permission(this, s, rgw::IAM::s3BypassGovernanceRetention);
  }

  return 0;
}

// 开始逐项响应前先完成共用协议准备。
void RGWDeleteMultiObj::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWDeleteMultiObj::write_ops_log_entry(rgw_log_entry& entry) const {
  int num_err = 0;
  int num_ok = 0;
  for (auto iter = ops_log_entries.begin();
       iter != ops_log_entries.end();
       ++iter) {
    if (iter->error) {
      num_err++;
    } else {
      num_ok++;
    }
  }
  entry.delete_multi_obj_meta.num_err = num_err;
  entry.delete_multi_obj_meta.num_ok = num_ok;
  entry.delete_multi_obj_meta.objects = std::move(ops_log_entries);
}

// 在批量删除的指定阶段对单个对象运行请求脚本。
int RGWDeleteMultiObj::run_lua_script(rgw::lua::context ctx,
                                      const rgw::sal::Object* multi_delete_obj,
                                      optional_yield y)
{
  auto [lua_script, rc] = rgw::lua::read_script_or_bytecode(s, s->penv.lua.manager.get(),
                                                  s->bucket_tenant, y, ctx);
  // 没有脚本时直接继续，其他加载错误另行上报。
  if (rc == -ENOENT) {
    // no script, nothing to do
  } else if (rc < 0) {
    ldpp_dout(this, 5) <<
      "WARNING: failed to execute " << rgw::lua::to_string(ctx) << " script. "
      "error: " << rc << dendl;
  } else {
    int script_return_code = 0;
    rc = rgw::lua::request::execute(s->penv.rest, s->penv.olog.get(), s, this,
                                    lua_script, script_return_code, multi_delete_obj);

    if (rc < 0) {
      ldpp_dout(this, 5) <<
        "WARNING: failed to execute " << rgw::lua::to_string(ctx) << " script. "
        "error: " << rc << dendl;
    }
    return script_return_code;
  }
  return 0;
}

// 逐项执行授权、对象锁检查和条件删除，错误写入该项的响应。
void RGWDeleteMultiObj::handle_individual_object(const RGWMultiDelObject& object,
                                                 optional_yield y,
                                                 const bool skip_olh_obj_update)
{
  const string& key = object.get_key();
  const string& instance = object.get_version_id();
  rgw_obj_key o(key, instance);
  // add the object key to the dout prefix so we can trace concurrent calls
  struct ObjectPrefix : public DoutPrefixPipe {
    const rgw_obj_key& o;
    ObjectPrefix(const DoutPrefixProvider& dpp, const rgw_obj_key& o)
        : DoutPrefixPipe(dpp), o(o) {}
    void add_prefix(std::ostream& out) const override {
      out << o << ' ';
    }
  } prefix{*this, o};
  const DoutPrefixProvider* dpp = &prefix;

  using Clock = ceph::coarse_real_clock;
  const auto started_at = Clock::now();

  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(o);
  // 空键在创建删除操作前单独拒绝。
  if (o.empty()) {
    send_partial_response(o, false, "", -EINVAL);
    return;
  }

  // verify object delete permission
  const auto action = o.instance.empty() ?
      rgw::IAM::s3DeleteObject :
      rgw::IAM::s3DeleteObjectVersion;
  // 本项授权失败只结束当前对象，不阻止其他键的处理。
  if (!verify_bucket_permission(dpp, s, ARN(obj->get_obj()), s->user_acl,
                                s->bucket_acl, s->iam_policy,
                                s->iam_identity_policies,
                                s->session_policies, action)) {
    send_partial_response(o, false, "", -EACCES);
    return;
  }

  uint64_t obj_size = 0;
  std::string etag;

  if (!rgw::sal::Object::empty(obj.get())) {
    int state_loaded = -1;
    // 只有显式版本且桶启用了对象锁才需要校验保留信息。
    bool check_obj_lock = obj->have_instance() && bucket->get_info().obj_lock_enabled();
    const auto ret = state_loaded = obj->load_obj_state(dpp, y, true);

    if (ret < 0) {
      // 目标不存在时可能是删除标记，其他读错不能绕过锁检查。
      if (ret == -ENOENT) {
        // object maybe delete_marker, skip check_obj_lock
        check_obj_lock = false;
      } else if (check_obj_lock) {
        // Something went wrong.
        send_partial_response(o, false, "", ret);
        return;
      }
    } else {
      obj_size = obj->get_size();
      etag = obj->get_attrs()[RGW_ATTR_ETAG].to_str();
    }

    // 逐版本检查保留期及法律保留，拒绝时立即输出该项错误。
    if (check_obj_lock) {
      ceph_assert(state_loaded == 0);
      int object_lock_response = verify_object_lock(dpp, obj->get_attrs(), bypass_perm, bypass_governance_mode);
      if (object_lock_response != 0) {
        send_partial_response(o, false, "", object_lock_response);
        return;
      }
    }
  }

  // make reservation for notification if needed
  const auto versioned_object = s->bucket->versioning_enabled();
  const auto event_type = versioned_object && o.instance.empty() ?
                          rgw::notify::ObjectRemovedDeleteMarkerCreated :
                          rgw::notify::ObjectRemovedDelete;
  std::unique_ptr<rgw::sal::Notification> res
          = driver->get_notification(obj.get(), s->src_object.get(), s, event_type, y);
  // 预留删除通知失败时还未调用存储驱动。
  int r = res->publish_reserve(dpp);
  if (r < 0) {
    send_partial_response(o, false, "", r);
    return;
  }

  obj->set_atomic(true);

  std::string version_id; // empty
  // 每个删除操作单独携带版本语义和请求提供的时间、标签、大小条件。
  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = obj->get_delete_op();
  del_op->params.versioning_status = obj->get_bucket()->get_info().versioning_status();
  del_op->params.obj_owner = s->owner;
  del_op->params.bucket_owner = s->bucket_owner.id;
  del_op->params.marker_version_id = version_id;
  del_op->params.null_verid = (instance == "null");
  del_op->params.last_mod_time_match = object.get_last_mod_time();
  del_op->params.if_match = object.get_if_match();
  del_op->params.size_match = object.get_size_match();

  // allow skipping deletion of the current object when the Lua postAuth script returns RGW_ABORT_REQUEST
  int script_return_code = run_lua_script(rgw::lua::context::postAuth, obj.get(), y);
  // 脚本返回禁止时跳过后端删除，这里没有把脚本返回码赋给删除结果。
  if (script_return_code != -EPERM) {
    // 调度器可要求推迟更新逻辑对象头，避免同名版本逐次更新。
    r = del_op->delete_obj(dpp, y,
                          rgw::sal::FLAG_LOG_OP | (skip_olh_obj_update ? rgw::sal::FLAG_SKIP_UPDATE_OLH : 0));
    // 删除不存在的键按幂等成功返回。
    if (r == -ENOENT) {
      r = 0;
    }
  }
  // 删除后脚本不覆盖已取得的结果。
  std::ignore = run_lua_script(rgw::lua::context::postRequest, obj.get(), y);

  if (auto ret = rgw::bucketlogging::log_record(driver, rgw::bucketlogging::LoggingType::Any, obj.get(), s, canonical_name(), etag, obj_size, this, y, true, false, false); ret < 0) {
    // don't reply with an error in case of failed delete logging
    ldpp_dout(this, 5) << "WARNING: multi DELETE operation ignores bucket logging failure: " << ret << dendl;
  }

  // 当前结果为零才确认事件，通知错误不能回滚删除。
  if (r == 0) {
    // send request to notification manager
    int ret = res->publish_commit(dpp, obj_size, ceph::real_clock::now(), etag, version_id);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: publishing notification failed, with error: " << ret << dendl;
      // too late to rollback operation, hence op_ret is not set here
    }
  }
  
  // 分项响应携带后端实际生成的删除标记及版本。
  send_partial_response(o, del_op->result.delete_marker, del_op->result.version_id, r);

  auto counters = rgw::op_counters::get(s);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj, 1);
  rgw::op_counters::inc(counters, l_rgw_op_del_obj_b, obj_size);
  rgw::op_counters::tinc(counters, l_rgw_op_del_obj_lat, Clock::now() - started_at);
}

// 把每个键和原始下标交给并发调度器，分别提供删除和逻辑头更新回调。
void RGWDeleteMultiObj::handle_objects(const std::vector<RGWMultiDelObject>& objects,
                                       uint32_t max_aio,
                                       boost::asio::yield_context yield)
{
  std::vector<rgw::multi_delete::Item> items;
  items.reserve(objects.size());

  // 下标保留对原请求中每项条件的引用，调度顺序可以变化。
  for (size_t i = 0; i < objects.size(); ++i) {
    items.push_back(rgw::multi_delete::Item{
      rgw_obj_key(objects[i].get_key(), objects[i].get_version_id()),
      i,
    });
  }

  // 按桶版本状态和并发上限调度，延后的逻辑头更新由独立回调完成。
  rgw::multi_delete::dispatch(
      items,
      bucket->versioned(),
      max_aio,
      yield,
      [this, &objects] (const rgw::multi_delete::Item& item,
                        bool skip_update_olh,
                        boost::asio::yield_context y) {
        handle_individual_object(objects[item.index], y, skip_update_olh);
      },
      [this] (const rgw_obj_key& key, boost::asio::yield_context y) {
        // 用对象键重新取得句柄执行逻辑头更新。
        bucket->get_object(key)->update_olh(this, y, rgw::sal::FLAG_LOG_OP);
      },
      [this] {
        rgw_flush_formatter(s, s->formatter);
      });
}

// 先校验整批请求，再开启可逐项返回结果的响应。
void RGWDeleteMultiObj::execute(optional_yield y)
{
  const char* buf = data.c_str();
  if (!buf) {
    op_ret = -EINVAL;
    return;
  }

  RGWMultiDelXMLParser parser;
  if (!parser.init()) {
    op_ret = -EINVAL;
    return;
  }

  // 无法解析删除文档时尚未开始任何单项删除。
  if (!parser.parse(buf, data.length(), 1)) {
    s->err.message = "Failed to parse xml input";
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  auto multi_delete = static_cast<RGWMultiDelDelete *>(parser.find_first("Delete"));
  if (!multi_delete) {
    s->err.message = "Missing require element Delete";
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  // 缺少对象列表或列表为空都不能启动调度。
  if (multi_delete->objects.empty()) {
    s->err.message = "Missing required element Object";
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  constexpr int DEFAULT_MAX_NUM = 1000;
  int max_num = s->cct->_conf->rgw_delete_multi_obj_max_num;
  if (max_num < 0) {
    max_num = DEFAULT_MAX_NUM;
  }
  const int multi_delete_object_num = multi_delete->objects.size();
  // 超过单批上限时拒绝整批，不截取前一部分执行。
  if (multi_delete_object_num > max_num) {
    s->err.message = fmt::format("Object count limit {} exceeded", max_num);
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  if (multi_delete->is_quiet())
    quiet = true;

  // 启用多因素认证时要在启动任何删除之前扫描是否包含指定版本。
  if (s->bucket->get_info().mfa_enabled()) {
    bool has_versioned = false;
    for (auto object : multi_delete->objects) {
      const string& instance = object.get_version_id();
      if (!instance.empty()) {
        has_versioned = true;
        break;
      }
    }
    // 任一指定版本要求验证时，缺少凭据会使整批失败。
    if (has_versioned && !s->mfa_verified) {
      ldpp_dout(this, 5) << "NOTICE: multi-object delete request with a versioned object, mfa auth not provided" << dendl;
      op_ret = -ERR_MFA_REQUIRED;
      return;
    }
  }

  begin_response();

  // process up to max_aio object deletes in parallel
  // 并发度下限为一，避免配置为零时没有工作可推进。
  const uint32_t max_aio = std::max<uint32_t>(1, s->cct->_conf->rgw_multi_obj_del_max_aio);

  // if we're not already running in a coroutine, spawn one
  // 没有现成协程时创建局部事件循环，保持请求列表存活到调度完成。
  if (!y) {
    auto& objects = multi_delete->objects;

    boost::asio::io_context context;
    boost::asio::spawn(context,
        [this, &objects, max_aio] (boost::asio::yield_context yield) {
          handle_objects(objects, max_aio, yield);
        },
        [] (std::exception_ptr eptr) {
          if (eptr) std::rethrow_exception(eptr);
        });
    // 驱动局部循环直到任务结束后才能关闭批量响应。
    context.run();
  } else {
    // use the existing coroutine's yield context
    handle_objects(multi_delete->objects, max_aio,
                   y.get_yield_context());
  }

  /*  set the return code to zero, errors at this point will be
  dumped to the response */
  // 分项失败已写入响应体，批次返回零不代表每个键都删除成功。
  op_ret = 0;

  // will likely segfault if begin_response() has not been called
  end_response();
}

// 若在开始逐项响应之前失败，由此发送请求级状态。
void RGWDeleteMultiObj::send_response()
{
  // if we haven't already written a response, send the error response
  send_status();
}

// 对每条路径重新读取桶策略，此处检查的动作是删除桶。
bool RGWBulkDelete::Deleter::verify_permission(RGWBucketInfo& binfo,
                                               map<string, bufferlist>& battrs,
                                               ACLOwner& bucket_owner /* out */,
					       optional_yield y)
{
  RGWAccessControlPolicy bacl;
  int ret = read_bucket_policy(dpp, driver, s, binfo, battrs, bacl, binfo.bucket, y);
  if (ret < 0) {
    return false;
  }

  auto policy = get_iam_policy_from_attr(s->cct, battrs, binfo.bucket.tenant);

  bucket_owner = bacl.get_owner();

  /* We can use global user_acl because each BulkDelete request is allowed
   * to work on entities from a single account only. */
  return verify_bucket_permission(dpp, s, binfo.bucket, s->user_acl,
				  bacl, policy, s->iam_identity_policies, s->session_policies, rgw::IAM::s3DeleteBucket);
}

// 删除单条 Swift 路径，分别累计成功、未找到和真实错误。
bool RGWBulkDelete::Deleter::delete_single(const acct_path_t& path, optional_yield y)
{
  std::unique_ptr<rgw::sal::Bucket> bucket;
  ACLOwner bowner;
  RGWObjVersionTracker ot;

  // 每条路径都可能属于不同桶，先按认证租户加载。
  int ret = driver->load_bucket(dpp, rgw_bucket(s->auth.identity->get_tenant(),
                                                path.bucket_name),
                                &bucket, y);
  if (ret < 0) {
    goto binfo_fail;
  }

  // 无权操作该桶时记录失败路径，不进入删除分支。
  if (!verify_permission(bucket->get_info(), bucket->get_attrs(), bowner, y)) {
    ret = -EACCES;
    goto auth_fail;
  }

  // 有对象键时按对象版本规则删除，否则尝试删除容器。
  if (!path.obj_key.empty()) { // object deletion
    ACLOwner bucket_owner;

    bucket_owner.id = bucket->get_info().owner;
    std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(path.obj_key);
    obj->set_atomic(true);

    std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = obj->get_delete_op();
    del_op->params.versioning_status = obj->get_bucket()->get_info().versioning_status();
    del_op->params.obj_owner = bowner;
    del_op->params.bucket_owner = bucket_owner.id;

    ret = del_op->delete_obj(dpp, y, rgw::sal::FLAG_LOG_OP);
    if (ret < 0) {
      goto delop_fail;
    }
  } else { // bucket deletion
    // 容器删除需要协调元数据主区域。
    if (!driver->is_meta_master()) {
      // apply bucket deletion on the master zone first
      req_info req = s->info;
      forward_req_info(dpp, s->cct, req, path.bucket_name);

      rgw_err err; // unused
      ret = rgw_forward_request_to_master(dpp, *s->penv.site, s->owner.id,
                                          nullptr, nullptr, req, err, y);
      if (ret < 0) {
        goto delop_fail;
      }
    }
    ret = bucket->remove(dpp, false, s->yield);
    if (ret < 0) {
      goto delop_fail;
    }
  }

  num_deleted++;
  return true;

binfo_fail:
    // 缺失桶计入未找到，其他读取错误保留路径和错误码。
    if (-ENOENT == ret) {
      ldpp_dout(dpp, 20) << "cannot find bucket = " << path.bucket_name << dendl;
      num_unfound++;
    } else {
      ldpp_dout(dpp, 20) << "cannot get bucket info, ret = " << ret << dendl;

      fail_desc_t failed_item = {
        .err  = ret,
        .path = path
      };
      failures.push_back(failed_item);
    }
    return false;

auth_fail:
    ldpp_dout(dpp, 20) << "wrong auth for " << path << dendl;
    {
      fail_desc_t failed_item = {
        .err  = ret,
        .path = path
      };
      failures.push_back(failed_item);
    }
    return false;

delop_fail:
    // 删除阶段的缺失同样单独计数，不混入其他失败。
    if (-ENOENT == ret) {
      ldpp_dout(dpp, 20) << "cannot find entry " << path << dendl;
      num_unfound++;
    } else {
      fail_desc_t failed_item = {
        .err  = ret,
        .path = path
      };
      failures.push_back(failed_item);
    }
    return false;
}

// 遍历本批全部路径，单项失败由删除器内部汇总。
bool RGWBulkDelete::Deleter::delete_chunk(const std::list<acct_path_t>& paths, optional_yield y)
{
  ldpp_dout(dpp, 20) << "in delete_chunk" << dendl;
  for (auto path : paths) {
    ldpp_dout(dpp, 20) << "bulk deleting path: " << path << dendl;
    delete_single(path, y);
  }

  return true;
}

// 顶层不做统一放行判定，权限在解析出各条路径后逐项检查。
int RGWBulkDelete::verify_permission(optional_yield y)
{
  return 0;
}

// 开始读取批量路径前完成协议准备。
void RGWBulkDelete::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 分批读取路径并删除，截断标志决定是否继续收取下一批。
void RGWBulkDelete::execute(optional_yield y)
{
  deleter = std::unique_ptr<Deleter>(new Deleter(this, driver, s));

  bool is_truncated = false;
  do {
    list<RGWBulkDelete::acct_path_t> items;

    int ret = get_data(items, &is_truncated);
    if (ret < 0) {
      return;
    }

    ret = deleter->delete_chunk(items, y);
  } while (!op_ret && is_truncated);

  return;
}


// 批量上传将访问拒绝和权限不足列为终止整批的错误。
constexpr std::array<int, 2> RGWBulkUploadOp::terminal_errors;

// 批量上传先限制匿名身份、写权限和租户范围。
int RGWBulkUploadOp::verify_permission(optional_yield y)
{
  if (s->auth.identity->is_anonymous()) {
    return -EACCES;
  }

  if (! verify_user_permission_no_policy(this, s, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  // 归档路径不能借建桶操作跨到其他租户。
  if (s->auth.identity->get_tenant() != s->bucket_tenant) {
    ldpp_dout(this, 10) << "user cannot create a bucket in a different tenant"
        << " (authorized user tenant=" << s->auth.identity->get_tenant()
        << " requested=" << s->bucket_tenant << ")" << dendl;
    return -EACCES;
  }

  // 此入口对负的用户桶数配置直接拒绝。
  if (s->user->get_max_buckets() < 0) {
    return -EPERM;
  }

  return 0;
}

// 读取归档数据前按需告知客户端继续发送。
void RGWBulkUploadOp::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 跳过路径前导分隔符，把首个组件作为桶名并保留余下对象键。
boost::optional<std::pair<std::string, rgw_obj_key>>
RGWBulkUploadOp::parse_path(const std::string_view& path)
{
  /* We need to skip all slashes at the beginning in order to preserve
   * compliance with Swift. */
  const size_t start_pos = path.find_first_not_of('/');

  if (std::string_view::npos != start_pos) {
    /* Separator is the first slash after the leading ones. */
    const size_t sep_pos = path.substr(start_pos).find('/');

    if (std::string_view::npos != sep_pos) {
      const auto bucket_name = path.substr(start_pos, sep_pos - start_pos);
      const auto obj_name = path.substr(sep_pos + 1);

      return std::make_pair(std::string(bucket_name),
                            rgw_obj_key(std::string(obj_name)));
    } else {
      /* It's guaranteed here that bucket name is at least one character
       * long and is different than slash. */
      return std::make_pair(std::string(path.substr(start_pos)),
                            rgw_obj_key());
    }
  }

  return none;
}

// 根据请求针对账户、容器还是对象前缀决定归档路径如何拼接。
std::pair<std::string, std::string>
RGWBulkUploadOp::handle_upload_path(req_state *s)
{
  std::string bucket_path, file_prefix;
  if (! s->init_state.url_bucket.empty()) {
    file_prefix = bucket_path = s->init_state.url_bucket + "/";
    if (!rgw::sal::Object::empty(s->object.get())) {
      const std::string& object_name = s->object->get_name();

      /* As rgw_obj_key::empty() already verified emptiness of s->object->get_name(),
       * we can safely examine its last element. */
      if (object_name.back() == '/') {
        file_prefix.append(object_name);
      } else {
        file_prefix.append(object_name).append("/");
      }
    }
  }
  return std::make_pair(bucket_path, file_prefix);
}

// 创建归档目录对应的桶之前核对所有者剩余名额。
int RGWBulkUploadOp::handle_dir_verify_permission(optional_yield y)
{
  return check_owner_max_buckets(this, driver, s, y);
}

// 为账户级批量请求补上目标桶路径，保持转发使用的各个地址一致。
static void forward_req_info(const DoutPrefixProvider *dpp, CephContext *cct, req_info& info, const std::string& bucket_name)
{
  /* the request of container or object level will contain bucket name.
   * only at account level need to append the bucket name */
  // 路径已经包含桶名时不重复追加。
  if (info.script_uri.find(bucket_name) != std::string::npos) {
    return;
  }

  ldpp_dout(dpp, 20) << "append the bucket: "<< bucket_name << " to req_info" << dendl;
  info.script_uri.append("/").append(bucket_name);
  info.request_uri_aws4 = info.request_uri = info.script_uri;
  info.effective_uri = "/" + bucket_name;
}

// 绑定批量上传使用的驱动、请求状态和协议处理器。
void RGWBulkUploadOp::init(rgw::sal::Driver* const driver,
                           req_state* const s,
                           RGWHandler* const h)
{
  RGWOp::init(driver, s, h);
}

// 将归档目录映射为容器，已有桶可直接复用。
int RGWBulkUploadOp::handle_dir(const std::string_view path, optional_yield y)
{
  ldpp_dout(this, 20) << "got directory=" << path << dendl;

  int ret = handle_dir_verify_permission(y);
  if (ret < 0) {
    return ret;
  }

  std::string bucket_name;
  rgw_obj_key object_junk;
  std::tie(bucket_name, object_junk) =  *parse_path(path);

  rgw_bucket new_bucket;
  new_bucket.tenant = s->bucket_tenant; /* ignored if bucket exists */
  new_bucket.name = bucket_name;

  // load the bucket
  std::unique_ptr<rgw::sal::Bucket> bucket;
  ret = driver->load_bucket(this, new_bucket, &bucket, y);

  // return success if it exists
  // 仅缺桶触发创建，其他加载结果直接返回。
  if (ret != -ENOENT) {
    return ret;
  }
  ceph_assert(bucket); // creates handle even on ENOENT

  const auto& zonegroup = s->penv.site->get_zonegroup();

  rgw::sal::Bucket::CreateParams createparams;
  createparams.owner = s->user->get_id();
  createparams.zonegroup_id = zonegroup.id;
  createparams.placement_rule.storage_class = s->info.storage_class;
  // 结合用户默认值和区域组选择容器的存储位置。
  op_ret = select_bucket_placement(this, zonegroup, s->user->get_info(),
                                   createparams.placement_rule);
  createparams.zone_placement = rgw::find_zone_placement(
      this, s->penv.site->get_zone_params(), createparams.placement_rule);

  {
    // create a default acl
    RGWAccessControlPolicy policy;
    policy.create_default(s->owner.id, s->owner.display_name);
    ceph::bufferlist aclbl;
    policy.encode(aclbl);
    createparams.attrs[RGW_ATTR_ACL] = std::move(aclbl);
  }

  set_default_bucket_encryption(s->cct, createparams.attrs);

  // 非主区域建桶要复用主区域分配的桶标识与配置。
  if (!driver->is_meta_master()) {
    // apply bucket creation on the master zone first
    bufferlist in_data;
    JSONParser jp;
    req_info req = s->info;
    forward_req_info(this, s->cct, req, bucket_name);

    ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                        &in_data, &jp, req, s->err, y);
    if (ret < 0) {
      return ret;
    }

    RGWBucketInfo master_info;
    JSONDecoder::decode_json("bucket_info", master_info, &jp);

    // update params with info from the master
    createparams.marker = master_info.bucket.marker;
    createparams.bucket_id = master_info.bucket.bucket_id;
    createparams.obj_lock_enabled = master_info.obj_lock_enabled();
    createparams.quota = master_info.quota;
    createparams.creation_time = master_info.creation_time;
  }

  return bucket->create(this, createparams, y);
}


// 每个归档文件按其实际目标桶的 ACL 和策略授权。
bool RGWBulkUploadOp::handle_file_verify_permission(RGWBucketInfo& binfo,
						    const rgw_obj& obj,
                                                    std::map<std::string, ceph::bufferlist>& battrs,
                                                    ACLOwner& bucket_owner /* out */,
						    optional_yield y)
{
  RGWAccessControlPolicy bacl;
  // 读取桶策略失败时不能把文件当成已获授权。
  op_ret = read_bucket_policy(this, driver, s, binfo, battrs, bacl, binfo.bucket, y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "cannot read_policy() for bucket" << dendl;
    return false;
  }

  auto policy = get_iam_policy_from_attr(s->cct, battrs, binfo.bucket.tenant);

  return verify_bucket_permission(this, s, ARN(obj), s->user_acl, bacl, policy,
                                  s->iam_identity_policies, s->session_policies,
                                  rgw::IAM::s3PutObject);
}

// 把单个归档文件作为独立对象写入，边界由归档头的字节数给出。
int RGWBulkUploadOp::handle_file(const std::string_view path,
                                 const size_t size,
                                 AlignedStreamGetter& body, optional_yield y)
{

  ldpp_dout(this, 20) << "got file=" << path << ", size=" << size << dendl;

  // 文件超过单次上传限制时跳过写入器创建。
  if (size > static_cast<size_t>(s->cct->_conf->rgw_max_put_size)) {
    op_ret = -ERR_TOO_LARGE;
    return op_ret;
  }

  std::string bucket_name;
  rgw_obj_key object;
  std::tie(bucket_name, object) = *parse_path(path);

  std::unique_ptr<rgw::sal::Bucket> bucket;
  ACLOwner bowner;

  // 用路径拆出的桶定位目标，未找到时不能直接写文件。
  op_ret = driver->load_bucket(this, rgw_bucket(s->auth.identity->get_tenant(),
                                                bucket_name),
                               &bucket, y);
  if (op_ret < 0) {
    if (op_ret == -ENOENT) {
      ldpp_dout(this, 20) << "non existent directory=" << bucket_name << dendl;
    }
    return op_ret;
  }

  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(object);

  // 即使批量请求已授权，仍要逐文件核对目标键权限。
  if (! handle_file_verify_permission(bucket->get_info(),
				      obj->get_obj(),
				      bucket->get_attrs(), bowner, y)) {
    ldpp_dout(this, 20) << "object creation unauthorized" << dendl;
    op_ret = -EACCES;
    return op_ret;
  }

  // 先按归档声明的大小检查桶配额。
  op_ret = bucket->check_quota(this, quota, size, y);
  if (op_ret < 0) {
    return op_ret;
  }

  // 版本桶为每个文件分配独立实例。
  if (bucket->versioning_enabled()) {
    obj->gen_rand_obj_instance_name();
  }

  // 局部放置规则继承实际目标桶设置，供选择压缩方式。
  rgw_placement_rule dest_placement = s->dest_placement;
  dest_placement.inherit_from(bucket->get_placement_rule());

  std::unique_ptr<rgw::sal::Writer> processor;
  // every file needs a tail tag of its own, not the req_id shared by the whole upload
  std::string tag;
  // 在共享请求标识后加入随机串，区分不同文件的尾部数据。
  append_rand_alpha(s->cct, s->req_id, tag, 32);
  // 此处传入请求的放置规则，与上方合并过的局部变量有别。
  processor = driver->get_atomic_writer(this, s->yield, obj.get(), bowner,
				       &s->dest_placement, 0, tag);
  op_ret = processor->prepare(s->yield);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "cannot prepare processor due to ret=" << op_ret << dendl;
    return op_ret;
  }

  /* No filters by default. */
  rgw::sal::DataProcessor *filter = processor.get();

  const auto& compression_type = driver->get_compression_type(dest_placement);
  CompressorRef plugin;
  boost::optional<RGWPutObj_Compress> compressor;
  // 允许压缩时尝试加载插件，加载失败则继续原写入链。
  if (compression_type != "none") {
    plugin = Compressor::create(s->cct, compression_type);
    if (! plugin) {
      ldpp_dout(this, 1) << "Cannot load plugin for rgw_compression_type "
          << compression_type << dendl;
    } else {
      compressor.emplace(s->cct, plugin, filter);
      filter = &*compressor;
    }
  }

  /* Upload file content. */
  ssize_t len = 0;
  size_t ofs = 0;
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  do {
    ceph::bufferlist data;
    len = body.get_at_most(s->cct->_conf->rgw_max_chunk_size, data);

    ldpp_dout(this, 20) << "body=" << data.c_str() << dendl;
    if (len < 0) {
      op_ret = len;
      return op_ret;
    } else if (len > 0) {
      hash.Update((const unsigned char *)data.c_str(), data.length());
      // 文件数据块按逻辑偏移顺序交给处理链。
      op_ret = filter->process(std::move(data), ofs);
      if (op_ret < 0) {
        ldpp_dout(this, 20) << "filter->process() returned ret=" << op_ret << dendl;
        return op_ret;
      }

      ofs += len;
    }

  } while (len > 0);

  // flush
  // 先排出过滤器尾块，再比较累计字节数与归档头。
  op_ret = filter->process({}, ofs);
  if (op_ret < 0) {
    return op_ret;
  }

  // 文件截断不能作为较短的有效对象完成。
  if (ofs != size) {
    ldpp_dout(this, 10) << "real file size different from declared" << dendl;
    op_ret = -EINVAL;
    return op_ret;
  }

  // 完成前复查配额，捕获流式写入期间的用量变化。
  op_ret = bucket->check_quota(this, quota, size, y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "quota exceeded for path=" << path << dendl;
    return op_ret;
  }

  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];
  hash.Final(m);
  ceph::bufferlist etag_bl;
  append_bl(etag_bl, CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 1, [&](auto iter) {
    iter = buf_to_hex(m, iter);
    *iter++ = '\0';
    return iter;
  });

  /* Create metadata: ETAG. */
  std::map<std::string, ceph::bufferlist> attrs;
  attrs.emplace(RGW_ATTR_ETAG, etag_bl);

  /* Create metadata: ACLs. */
  RGWAccessControlPolicy policy;
  // 为归档中的新对象生成所有者默认 ACL。
  policy.create_default(s->owner.id, s->owner.display_name);
  ceph::bufferlist aclbl;
  policy.encode(aclbl);
  attrs.emplace(RGW_ATTR_ACL, std::move(aclbl));

  /* Create metadata: compression info. */
  // 只有实际压缩的文件才保存原长和压缩块布局。
  if (compressor && compressor->is_compressed()) {
    ceph::bufferlist tmp;
    RGWCompressionInfo cs_info;
    assert(plugin != nullptr);
    // plugin exists when the compressor does
    // coverity[dereference:SUPPRESS]
    cs_info.compression_type = plugin->get_type_name();
    cs_info.orig_size = size;
    cs_info.compressor_message = compressor->get_compressor_message();
    cs_info.blocks = std::move(compressor->get_compression_blocks());
    encode(cs_info, tmp);
    attrs.emplace(RGW_ATTR_COMPRESSION, std::move(tmp));
  }

  /* XXX I don't think bulk upload can support checksums */

  /* Complete the transaction. */
  const req_context rctx{this, s->yield, s->trace.get()};
  // 每个文件独立提交并请求记录操作日志，返回值供归档循环汇总。
  op_ret = processor->complete(size, etag_bl.c_str(), nullptr, ceph::real_time(),
			       attrs, rgw::cksum::no_cksum,
			       ceph::real_time() /* delete_at */,
			       nullptr, nullptr, nullptr, nullptr, nullptr,
			       rctx, rgw::sal::FLAG_LOG_OP);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "processor::complete returned op_ret=" << op_ret << dendl;
  }

  return op_ret;
}

// 依次解析归档头，按条目类型分派建桶和对象上传。
void RGWBulkUploadOp::execute(optional_yield y)
{
  ceph::bufferlist buffer(64 * 1024);

  ldpp_dout(this, 20) << "start" << dendl;

  /* Create an instance of stream-abstracting class. Having this indirection
   * allows for easy introduction of decompressors like gzip and bzip2. */
  auto stream = create_stream();
  if (! stream) {
    return;
  }

  /* Handling the $UPLOAD_PATH accordingly to the Swift's Bulk middleware. See: 
   * https://github.com/openstack/swift/blob/2.13.0/swift/common/middleware/bulk.py#L31-L41 */
  std::string bucket_path, file_prefix;
  std::tie(bucket_path, file_prefix) = handle_upload_path(s);

  auto status = rgw::tar::StatusIndicator::create();
  do {
    // 必须取得完整归档块才能解释下一条记录。
    op_ret = stream->get_exactly(rgw::tar::TAR_BLOCK_SIZE, buffer);
    if (op_ret < 0) {
      ldpp_dout(this, 2) << "cannot read header" << dendl;
      return;
    }

    /* We need to re-interpret the buffer as a TAR block. Exactly two blocks
     * must be tracked to detect out end-of-archive. It occurs when both of
     * them are empty (zeroed). Tracing this particular inter-block dependency
     * is responsibility of the rgw::tar::StatusIndicator class. */
    boost::optional<rgw::tar::HeaderView> header;
    std::tie(status, header) = rgw::tar::interpret_block(status, buffer);

    // 空块参与归档结束判定，只有有效头才进入条目处理。
    if (! status.empty() && header) {
      /* This specific block isn't empty (entirely zeroed), so we can parse
       * it as a TAR header and dispatch. At the moment we do support only
       * regular files and directories. Everything else (symlinks, devices)
       * will be ignored but won't cease the whole upload. */
      switch (header->get_filetype()) {
        case rgw::tar::FileType::NORMAL_FILE: {
          ldpp_dout(this, 2) << "handling regular file" << dendl;

          std::string filename;
	  if (bucket_path.empty())
	    filename = header->get_filename();
	  else
	    filename = file_prefix + std::string(header->get_filename());
          // 将声明的文件长度交给受限读取器，避免读到下一条记录。
	  auto body = AlignedStreamGetter(0, header->get_filesize(),
                                          rgw::tar::TAR_BLOCK_SIZE, *stream);
          op_ret = handle_file(filename,
                               header->get_filesize(),
                               body, y);
          // 仅成功写入的普通文件计入创建数，失败则保留文件路径和错误码。
          if (! op_ret) {
            /* Only regular files counts. */
            num_created++;
          } else {
            failures.emplace_back(op_ret, std::string(filename));
          }
          break;
        }
        case rgw::tar::FileType::DIRECTORY: {
          ldpp_dout(this, 2) << "handling regular directory" << dendl;

          std::string_view dirname = bucket_path.empty() ? header->get_filename() : bucket_path;
          op_ret = handle_dir(dirname, y);
          // 已存在的容器可继续使用，其他失败按目录记录。
          if (op_ret < 0 && op_ret != -ERR_BUCKET_EXISTS) {
            failures.emplace_back(op_ret, std::string(dirname));
          }
          break;
        }
        default: {
          /* Not recognized. Skip. */
          op_ret = 0;
          break;
        }
      }

      /* In case of any problems with sub-request authorization Swift simply
       * terminates whole upload immediately. */
      // 权限被拒绝时终止整个归档上传，其他单项错误可以留在失败列表中。
      if (boost::algorithm::contains(std::initializer_list<int>{ op_ret },
                                     terminal_errors)) {
        ldpp_dout(this, 2) << "terminating due to ret=" << op_ret << dendl;
        break;
      }
    } else {
      ldpp_dout(this, 2) << "an empty block" << dendl;
      op_ret = 0;
    }

    buffer.clear();
  } while (! status.eof());

  return;
}

// 离开文件作用域时跳过未读内容和对齐填充，使下一次读取对准归档头。
RGWBulkUploadOp::AlignedStreamGetter::~AlignedStreamGetter()
{
  const size_t aligned_length = length + (-length % alignment);
  ceph::bufferlist junk;

  // 析构读取绕过文件长度上限，连同块末填充一起消费。
  DecoratedStreamGetter::get_exactly(aligned_length - position, junk);
}

// 限制单次读取不越过当前文件末尾，按实际返回字节推进位置。
ssize_t RGWBulkUploadOp::AlignedStreamGetter::get_at_most(const size_t want,
                                                          ceph::bufferlist& dst)
{
  const size_t max_to_read = std::min(want, length - position);
  const auto len = DecoratedStreamGetter::get_at_most(max_to_read, dst);
  if (len > 0) {
    position += len;
  }
  return len;
}

// 精确读取后只累计正的返回长度，错误码不能改变游标。
ssize_t RGWBulkUploadOp::AlignedStreamGetter::get_exactly(const size_t want,
                                                          ceph::bufferlist& dst)
{
  const auto len = DecoratedStreamGetter::get_exactly(want, dst);
  if (len > 0) {
    position += len;
  }
  return len;
}

// 按当前或指定版本的读取权限限制属性访问。
int RGWGetAttrs::verify_permission(optional_yield y)
{
  s->object->set_atomic(true);

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  auto iam_action = s->object_key.instance.empty() ?
    rgw::IAM::s3GetObject :
    rgw::IAM::s3GetObjectVersion;

  if (!verify_object_permission(this, s, iam_action)) {
    return -EACCES;
  }

  return 0;
}

// 为属性查询准备目标桶响应信息。
void RGWGetAttrs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 取得对象属性快照后按请求的属性名筛选。
void RGWGetAttrs::execute(optional_yield y)
{
  op_ret = get_params();
  if (op_ret < 0)
    return;

  s->object->set_atomic(true);

  op_ret = s->object->get_obj_attrs(s->yield, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << s->object
        << " ret=" << op_ret << dendl;
    return;
  }

  /* XXX RGWObject::get_obj_attrs() does not support filtering (yet) */
  auto& obj_attrs = s->object->get_attrs();
  // 指定名称时只返回存在的项，未指定则遍历整个集合。
  if (attrs.size() != 0) {
    /* return only attrs requested */
    for (auto& att : attrs) {
      auto iter = obj_attrs.find(att.first);
      if (iter != obj_attrs.end()) {
	att.second = iter->second;
      }
    }
  } else {
    /* return all attrs */
    for  (auto& att : obj_attrs) {
      attrs.insert(get_attrs_t::value_type(att.first, att.second));;
    }
  }

  return;
 }

// 根据目标层级检查移除扩展属性所需的写权限。
int RGWRMAttrs::verify_permission(optional_yield y)
{
  // This looks to be part of the RGW-NFS machinery and has no S3 or
  // Swift equivalent.
  bool perm;
  if (!rgw::sal::Object::empty(s->object.get())) {
    perm = verify_object_permission_no_policy(this, s, RGW_PERM_WRITE);
  } else {
    perm = verify_bucket_permission_no_policy(this, s, RGW_PERM_WRITE);
  }
  if (!perm)
    return -EACCES;

  return 0;
}

// 删除扩展属性前执行通用准备。
void RGWRMAttrs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 把请求解析为删除集合，不同时设置新的属性。
void RGWRMAttrs::execute(optional_yield y)
{
  op_ret = get_params();
  if (op_ret < 0)
    return;

  s->object->set_atomic(true);

  // 空的设置集合使本次原子更新仅移除指定键。
  op_ret = s->object->set_obj_attrs(this, nullptr, &attrs, y, rgw::sal::FLAG_LOG_OP);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to delete obj attrs, obj=" << s->object
		       << " ret=" << op_ret << dendl;
  }
  return;
}

// 设置扩展属性按桶或对象分别校验写权限。
int RGWSetAttrs::verify_permission(optional_yield y)
{
  // This looks to be part of the RGW-NFS machinery and has no S3 or
  // Swift equivalent.
  bool perm;
  if (!rgw::sal::Object::empty(s->object.get())) {
    perm = verify_object_permission_no_policy(this, s, RGW_PERM_WRITE);
  } else {
    perm = verify_bucket_permission_no_policy(this, s, RGW_PERM_WRITE);
  }
  if (!perm)
    return -EACCES;

  return 0;
}

// 接收扩展属性前准备协议响应。
void RGWSetAttrs::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 根据目标类型选择对象属性更新或桶属性合并。
void RGWSetAttrs::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  // 对象路径不传删除集合，桶路径保留其他现有属性。
  if (!rgw::sal::Object::empty(s->object.get())) {
    rgw::sal::Attrs a(attrs);
    op_ret = s->object->set_obj_attrs(this, &a, nullptr, y, rgw::sal::FLAG_LOG_OP);
  } else {
    op_ret = s->bucket->merge_and_store_attrs(this, attrs, y);
  }

} /* RGWSetAttrs::execute() */

void RGWGetObjLayout::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

void RGWGetObjLayout::execute(optional_yield y)
{
}


// 配置桶元数据搜索前检查所有者权限。
int RGWConfigBucketMetaSearch::verify_permission(optional_yield y)
{
  if (!verify_owner_permission(*s->auth.identity, s->perm_mask,
                               s->bucket_owner.id, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  return 0;
}

// 在读取搜索配置前准备桶响应信息。
void RGWConfigBucketMetaSearch::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 将解析出的搜索字段配置写入桶实例。
void RGWConfigBucketMetaSearch::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "NOTICE: get_params() returned ret=" << op_ret << dendl;
    return;
  }

  s->bucket->get_info().mdsearch_config = mdsearch_config;

  op_ret = s->bucket->put_info(this, false, real_time(), y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket->get_name()
        << " returned err=" << op_ret << dendl;
    return;
  }
  s->bucket_attrs = s->bucket->get_attrs();
}

// 查询元数据搜索配置也要检查所有者身份。
int RGWGetBucketMetaSearch::verify_permission(optional_yield y)
{
  if (!verify_owner_permission(*s->auth.identity, s->perm_mask,
                               s->bucket_owner.id, RGW_PERM_READ)) {
    return -EACCES;
  }

  return 0;
}

// 为读取搜索配置准备通用响应头。
void RGWGetBucketMetaSearch::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 限制清除桶元数据搜索设置的调用者。
int RGWDelBucketMetaSearch::verify_permission(optional_yield y)
{
  if (!verify_owner_permission(*s->auth.identity, s->perm_mask,
                               s->bucket_owner.id, RGW_PERM_WRITE)) {
    return -EACCES;
  }

  return 0;
}

// 删除搜索设置前输出必要的桶信息。
void RGWDelBucketMetaSearch::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 清空搜索配置并写回实例，未删除对象自身的元数据。
void RGWDelBucketMetaSearch::execute(optional_yield y)
{
  s->bucket->get_info().mdsearch_config.clear();

  op_ret = s->bucket->put_info(this, false, real_time(), y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "NOTICE: put_bucket_info on bucket=" << s->bucket->get_name()
        << " returned err=" << op_ret << dendl;
    return;
  }
  s->bucket_attrs = s->bucket->get_attrs();
}


// 处理器析构时不主动释放初始化时借用的驱动和请求状态。
RGWHandler::~RGWHandler()
{
}

// 将请求处理器绑定到当前驱动和请求状态。
int RGWHandler::init(rgw::sal::Driver* _driver,
                     req_state *_s,
                     rgw::io::BasicClient *cio)
{
  driver = _driver;
  s = _s;

  return 0;
}

// 先构建桶策略，成功后才为具体操作准备公共授权环境。
int RGWHandler::do_init_permissions(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 桶授权数据缺失按拒绝访问处理，其他错误保留原码。
  int ret = rgw_build_bucket_policies(dpp, driver, s, y);
  if (ret < 0) {
    ldpp_dout(dpp, 10) << "init_permissions on " << s->bucket
        << " failed, ret=" << ret << dendl;
    return ret==-ENODATA ? -EACCES : ret;
  }

  rgw_build_iam_environment(s);
  return ret;
}

// 根据操作是否仅依赖桶权限决定是否加载对象授权状态。
int RGWHandler::do_read_permissions(RGWOp *op, bool only_bucket, optional_yield y)
{
  // 桶级操作复用初始化结果，无需为尚未创建的目标读对象 ACL。
  if (only_bucket) {
    /* already read bucket info */
    return 0;
  }
  // 由具体操作决定读权限时是否同时预取对象数据。
  int ret = rgw_build_object_policies(op, driver, s, op->prefetch_data(), y);

  if (ret < 0) {
    ldpp_dout(op, 10) << "read_permissions on " << s->bucket << ":"
		      << s->object << " only_bucket=" << only_bucket
		      << " ret=" << ret << dendl;
    // 先统一缺失授权数据的错误，再为匿名身份转换拒绝码。
    if (ret == -ENODATA)
      ret = -EACCES;
    if (s->auth.identity->is_anonymous() && ret == -EACCES)
      ret = -EPERM;
  }

  return ret;
}

// 把协议相关的错误响应定制交给当前请求的处理器。
int RGWOp::error_handler(int err_no, string *error_content, optional_yield y) {
  return dialect_handler->error_handler(err_no, error_content, y);
}

// 默认处理器保留原错误码，允许协议实现覆盖。
int RGWHandler::error_handler(int err_no, string *error_content, optional_yield) {
  // This is the do-nothing error handler
  return err_no;
}

std::ostream& RGWOp::gen_prefix(std::ostream& out) const
{
  // append <dialect>:<op name> to the prefix
  return s->gen_prefix(out) << s->dialect << ':' << name() << ' ';
}

// 用操作返回码设置请求错误并完成默认响应。
void RGWDefaultResponseOp::send_response() {
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s);
}

// 写入桶策略成功时返回无正文状态。
void RGWPutBucketPolicy::send_response()
{
  if (!op_ret) {
    /* A successful Put Bucket Policy should return a 204 on success */
    op_ret = STATUS_NO_CONTENT;
  }
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

// 校验桶策略写权限，保留未放弃自访问的所有者根身份入口。
int RGWPutBucketPolicy::verify_permission(optional_yield y)
{
  // If the user is the root account of the bucket owner,
  // and x-amz-confirm-remove-self-bucket-access was not set,
  // then the user can put bucket policy.
  // 只有所有者根身份且桶未记录移除自访问标志才直接通过。
  if (s->auth.identity->is_root_of(s->bucket_owner.id) &&
      s->bucket_attrs.find(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS) == s->bucket_attrs.end()) {
    return 0;
  }

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketPolicy)) {
    return -EACCES;
  }

  return 0;
}

// 按配置的参数字节上限读取策略正文。
int RGWPutBucketPolicy::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // At some point when I have more time I want to make a version of
  // rgw_rest_read_all_input that doesn't use malloc.
  std::tie(op_ret, data) = read_all_input(s, max_size, false);

  // And throws exceptions.
  return op_ret;
}

// 协调主区域写入后解析策略，并按公开访问限制更新本地桶属性。
void RGWPutBucketPolicy::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  try {
    const Policy p(
      s->cct, &s->bucket_tenant, data.to_str(),
      s->cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals"));
    rgw::sal::Attrs attrs(s->bucket_attrs);
    // 桶禁止公开策略时拒绝会授予公共访问的新文档。
    if (s->public_access_block.BlockPublicPolicy &&
        rgw::IAM::is_public(this, p)) {
      op_ret = -EACCES;
      return;
    }

    // 重试时先清空旧文本，避免把文档重复追加到属性。
    op_ret = retry_raced_bucket_write(this, s->bucket.get(), [&p, this, &attrs] {
        attrs[RGW_ATTR_IAM_POLICY].clear();
        attrs[RGW_ATTR_IAM_POLICY].append(p.text);
        // 确认头决定是否保留移除自身访问的标志。
        if (s->info.env->exists("HTTP_X_AMZ_CONFIRM_REMOVE_SELF_BUCKET_ACCESS")) {
          attrs[RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS].clear();
        } else {
          attrs.erase(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS);
        }
        op_ret = s->bucket->merge_and_store_attrs(this, attrs, s->yield);
        return op_ret;
      }, y);
  // 策略语法或主体校验抛出的异常转为请求参数错误。
  } catch (rgw::IAM::PolicyParseException& e) {
    ldpp_dout(this, 5) << "failed to parse policy: " << e.what() << dendl;
    op_ret = -EINVAL;
    s->err.message = e.what();
  }
}

// 查询成功才输出策略文档，失败沿用请求错误响应。
void RGWGetBucketPolicy::send_response()
{
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this, "application/json");
  dump_body(s, policy);
}

// 按自访问标志判断所有者根身份是否仍享有读取例外。
int RGWGetBucketPolicy::verify_permission(optional_yield y)
{
  // If the user is the root account of the bucket owner,
  // and x-amz-confirm-remove-self-bucket-access was not set,
  // then the user can put bucket policy.
  if (s->auth.identity->is_root_of(s->bucket_owner.id) &&
      s->bucket_attrs.find(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS) == s->bucket_attrs.end()) {
    return 0;
  }

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketPolicy)) {
    return -EACCES;
  }

  return 0;
}

// 读取桶策略原文，缺少属性和空文档都报告未配置。
void RGWGetBucketPolicy::execute(optional_yield y)
{
  rgw::sal::Attrs attrs(s->bucket_attrs);
  auto aiter = attrs.find(RGW_ATTR_IAM_POLICY);
  if (aiter == attrs.end()) {
    ldpp_dout(this, 20) << "can't find bucket IAM POLICY attr bucket_name = "
        << s->bucket_name << dendl;
    op_ret = -ERR_NO_SUCH_BUCKET_POLICY;
    s->err.message = "The bucket policy does not exist";
    return;
  } else {
    policy = attrs[RGW_ATTR_IAM_POLICY];

    if (policy.length() == 0) {
      ldpp_dout(this, 10) << "The bucket policy does not exist, bucket: "
          << s->bucket_name << dendl;
      op_ret = -ERR_NO_SUCH_BUCKET_POLICY;
      s->err.message = "The bucket policy does not exist";
      return;
    }
  } 
}

// 删除策略成功时用无正文状态结束请求。
void RGWDeleteBucketPolicy::send_response()
{
  if (!op_ret) {
    /* A successful Delete Bucket Policy should return a 204 on success */
    op_ret = STATUS_NO_CONTENT;
  }
  if (op_ret) {
    set_req_state_err(s, op_ret);
  }
  dump_errno(s);
  end_header(s, this);
}

// 删除策略也要遵守所有者对自访问例外的选择。
int RGWDeleteBucketPolicy::verify_permission(optional_yield y)
{
  // If the user is the root account of the bucket owner,
  // and x-amz-confirm-remove-self-bucket-access was not set,
  // then the user can put bucket policy.
  if (s->auth.identity->is_root_of(s->bucket_owner.id) &&
      s->bucket_attrs.find(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS) == s->bucket_attrs.end()) {
    return 0;
  }

  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3DeleteBucketPolicy)) {
    return -EACCES;
  }

  return 0;
}

// 主区域确认删除后同时清理本地策略及配套标志。
void RGWDeleteBucketPolicy::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 在竞争重试中取最新属性，删除两个键后统一写回。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this] {
      rgw::sal::Attrs& attrs = s->bucket->get_attrs();
      attrs.erase(RGW_ATTR_IAM_POLICY);
      attrs.erase(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS);
      op_ret = s->bucket->put_info(this, false, real_time(), s->yield);
      return op_ret;
    }, y);
}

// 接收桶对象锁配置前准备响应头。
void RGWPutBucketObjectLock::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 检查修改桶默认保留规则的配置权限。
int RGWPutBucketObjectLock::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketObjectLockConfiguration)) {
    return -EACCES;
  }

  return 0;
}

// 在已启用版本管理的桶上校验并安装对象锁配置。
void RGWPutBucketObjectLock::execute(optional_yield y)
{
  // 暂停版本管理的桶不能在此开启对象锁。
  if (!s->bucket->get_info().versioning_enabled()) {
    s->err.message = "Object lock cannot be enabled unless the "
        "bucket has versioning enabled";
    ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
    op_ret = -ERR_INVALID_BUCKET_STATE;
    return;
  }

  RGWXMLDecoder::XMLParser parser;
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
    op_ret = -EINVAL;
    return;
  }
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }
  // 解析配置文档时区分格式错误和后面的期限校验失败。
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  try {
    RGWXMLDecoder::decode_xml("ObjectLockConfiguration", obj_lock, &parser, true);
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "unexpected xml:" << err << dendl;
    op_ret = -ERR_MALFORMED_XML;
    return;
  }
  // 只有配置了默认规则时才校验保留周期。
  if (obj_lock.has_rule() && !obj_lock.retention_period_valid()) {
    s->err.message = "retention period must be a positive integer value";
    ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
    op_ret = -ERR_INVALID_RETENTION_PERIOD;
    return;
  }

  // 先将配置交给元数据主区域，失败时不操作本地实例。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << __func__ << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 每轮重试都重新判断是否需要首次启用对象锁。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    if (!s->bucket->get_info().obj_lock_enabled()) {
      // automatically enable object lock if the bucket is versioning-enabled
      // 初次开启前复查版本状态，防止并发暂停后仍写入开启标志。
      if (!s->bucket->get_info().versioning_enabled()) {
        s->err.message = "Object lock cannot be enabled unless the "
            "bucket has versioning enabled";
        ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
        return -ERR_INVALID_BUCKET_STATE;
      }
      s->bucket->get_info().flags |= BUCKET_OBJ_LOCK_ENABLED;
    }

    // 将开关和默认规则作为同一次桶实例修改保存。
    s->bucket->get_info().obj_lock = obj_lock;
    op_ret = s->bucket->put_info(this, false, real_time(), y);
    return op_ret;
  }, y);
  return;
}

// 查询对象锁配置前准备桶信息。
void RGWGetBucketObjectLock::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 按资源标签检查读取桶对象锁配置的权限。
int RGWGetBucketObjectLock::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketObjectLockConfiguration)) {
    return -EACCES;
  }

  return 0;
}

// 桶尚未开启对象锁时返回配置不存在。
void RGWGetBucketObjectLock::execute(optional_yield y)
{
  if (!s->bucket->get_info().obj_lock_enabled()) {
    op_ret = -ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION;
    return;
  }
}

// 分开检查写保留期权限和绕过治理模式的权限。
int RGWPutObjRetention::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  if (!verify_object_permission(this, s, rgw::IAM::s3PutObjectRetention)) {
    return -EACCES;
  }
  // 先解析请求才能判断是否要求绕过现有保留约束。
  op_ret = get_params(y);
  if (op_ret) {
    return op_ret;
  }
  // 明确要求绕过才查询额外权限，最终是否生效还取决于原模式。
  if (bypass_governance_mode) {
    bypass_perm = verify_object_permission(this, s, rgw::IAM::s3BypassGovernanceRetention);
  }
  return 0;
}

// 修改对象保留期前执行通用准备。
void RGWPutObjRetention::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 对照当前版本仍生效的保留规则校验新日期和模式。
void RGWPutObjRetention::execute(optional_yield y)
{
  // 桶未开启对象锁时不能单独设置对象保留期。
  if (!s->bucket->get_info().obj_lock_enabled()) {
    s->err.message = "object retention can't be set if bucket object lock not configured";
    ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
    op_ret = -ERR_INVALID_REQUEST;
    return;
  }

  RGWXMLDecoder::XMLParser parser;
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
    op_ret = -EINVAL;
    return;
  }

  if (!parser.parse(data.c_str(), data.length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  try {
    RGWXMLDecoder::decode_xml("Retention", obj_retention, &parser, true);
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "unexpected xml:" << err << dendl;
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  // 拒绝已过期的目标保留日期。
  if (ceph::real_clock::to_time_t(obj_retention.get_retain_until_date()) < ceph_clock_now()) {
    s->err.message = "the retain-until date must be in the future";
    ldpp_dout(this, 0) << "ERROR: " << s->err.message << dendl;
    op_ret = -EINVAL;
    return;
  }
  bufferlist bl;
  obj_retention.encode(bl);

  //check old retention
  // 读取现有版本属性，判断此次修改是否会削弱已有保护。
  op_ret = s->object->get_obj_attrs(s->yield, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: get obj attr error"<< dendl;
    return;
  }
  rgw::sal::Attrs attrs = s->object->get_attrs();
  auto aiter = attrs.find(RGW_ATTR_OBJECT_RETENTION);
  // 有旧规则时必须成功解码，损坏不能当作没有保护。
  if (aiter != attrs.end()) {
    RGWObjectRetention old_obj_retention;
    try {
      decode(old_obj_retention, aiter->second);
    } catch (buffer::error& err) {
      ldpp_dout(this, 0) << "ERROR: failed to decode RGWObjectRetention" << dendl;
      op_ret = -EIO;
      return;
    }
    const auto old_until = ceph::real_clock::to_time_t(old_obj_retention.get_retain_until_date());
    // an expired retention no longer restricts changes
    // 旧期限已过时无需再限制模式切换或缩短。
    if (old_until > ceph_clock_now()) {
      // 同时具备权限且请求明确要求时才启用治理绕过。
      const bool bypass = bypass_perm && bypass_governance_mode;
      if (ceph::real_clock::to_time_t(obj_retention.get_retain_until_date()) < old_until) {
        // 只有治理模式且绕过生效才允许缩短尚未届满的期限。
        if (old_obj_retention.get_mode() != "GOVERNANCE" || !bypass) {
          s->err.message = "proposed retain-until date shortens an existing retention period and governance bypass check failed";
          op_ret = -EACCES;
          return;
        }
      }
      if (old_obj_retention.get_mode() != obj_retention.get_mode()) {
        // 生效中的合规模式不能降级为治理模式。
        if (obj_retention.get_mode() == "GOVERNANCE") {
          s->err.message = "can't change retention mode from COMPLIANCE to GOVERNANCE";
          op_ret = -EACCES;
          return;
        }
        // 从治理模式切换到合规模式也要通过绕过检查。
        if (!bypass) {
          s->err.message = "can't change retention mode from GOVERNANCE without governance bypass";
          op_ret = -EACCES;
          return;
        }
      }
    }
  }

  const auto etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();
  // 在改写保留属性之前完成桶日志记录。
  op_ret = rgw::bucketlogging::log_record(driver,
      rgw::bucketlogging::LoggingType::Journal,
      s->object.get(),
      s,
      canonical_name(),
      etag,
      s->object->get_size(),
      this, y, false, false, false);
  if (op_ret < 0) {
    return;
  }

  // 仅更新当前目标的保留属性，不改桶的默认规则。
  op_ret = s->object->modify_obj_attrs(RGW_ATTR_OBJECT_RETENTION, bl, s->yield, this);

  return;
}

// 读取保留期限使用独立的对象权限。
int RGWGetObjRetention::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  if (!verify_object_permission(this, s, rgw::IAM::s3GetObjectRetention)) {
    return -EACCES;
  }
  return 0;
}

// 返回保留日期前准备响应上下文。
void RGWGetObjRetention::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 区分未开启对象锁、对象无保留配置和已存属性损坏。
void RGWGetObjRetention::execute(optional_yield y)
{
  if (!s->bucket->get_info().obj_lock_enabled()) {
    s->err.message = "bucket object lock not configured";
    ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
    op_ret = -ERR_INVALID_REQUEST;
    return;
  }
  // 加载具体版本的属性，不能拿桶默认期限代替。
  op_ret = s->object->get_obj_attrs(s->yield, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << s->object
                       << " ret=" << op_ret << dendl;
    return;
  }
  rgw::sal::Attrs attrs = s->object->get_attrs();
  auto aiter = attrs.find(RGW_ATTR_OBJECT_RETENTION);
  // 对象没有单独的保留属性时返回配置不存在。
  if (aiter == attrs.end()) {
    op_ret = -ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION;
    return;
  }

  bufferlist::const_iterator iter{&aiter->second};
  try {
    obj_retention.decode(iter);
  } catch (const buffer::error& e) {
    ldpp_dout(this, 0) << __func__ <<  "decode object retention config failed" << dendl;
    op_ret = -EIO;
    return;
  }
  return;
}

// 法律保留开关使用独立于期限规则的修改权限。
int RGWPutObjLegalHold::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  if (!verify_object_permission(this, s, rgw::IAM::s3PutObjectLegalHold)) {
    return -EACCES;
  }
  return 0;
}

// 在接收法律保留文档前准备共用响应。
void RGWPutObjLegalHold::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 解析法律保留状态并只更新对象上对应的属性。
void RGWPutObjLegalHold::execute(optional_yield y) {
  // 桶未开启对象锁时拒绝设置法律保留。
  if (!s->bucket->get_info().obj_lock_enabled()) {
    s->err.message = "object legal hold can't be set if bucket object lock not enabled";
    ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
    op_ret = -ERR_INVALID_REQUEST;
    return;
  }

  RGWXMLDecoder::XMLParser parser;
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
    op_ret = -EINVAL;
    return;
  }

  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  // 要求文档可解析且包含预期的保留状态节点。
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  try {
    RGWXMLDecoder::decode_xml("LegalHold", obj_legal_hold, &parser, true);
  } catch (RGWXMLDecoder::err &err) {
    ldpp_dout(this, 5) << "unexpected xml:" << err << dendl;
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  // 先核实对象属性可读，再用目标状态记录桶日志。
  op_ret = s->object->get_obj_attrs(y, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << s->object
                       << " ret=" << op_ret << dendl;
    return;
  }
  const auto etag = s->object->get_attrs()[RGW_ATTR_ETAG].to_str();
  op_ret = rgw::bucketlogging::log_record(driver,
      rgw::bucketlogging::LoggingType::Journal,
      s->object.get(),
      s,
      canonical_name(),
      etag,
      s->object->get_size(),
      this, y, false, false, false);
  if (op_ret < 0) {
    return;
  }

  bufferlist bl;
  obj_legal_hold.encode(bl);
  //if instance is empty, we should modify the latest object
  // 桶日志通过后才持久化法律保留开关。
  op_ret = s->object->modify_obj_attrs(RGW_ATTR_OBJECT_LEGAL_HOLD, bl, s->yield, this);
  return;
}

// 读取法律保留状态也需要专门的对象权限。
int RGWGetObjLegalHold::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s);
    if (has_s3_existing_tag || has_s3_resource_tag)
      rgw_iam_add_objtags(this, s, has_s3_existing_tag, has_s3_resource_tag);

  if (!verify_object_permission(this, s, rgw::IAM::s3GetObjectLegalHold)) {
    return -EACCES;
  }
  return 0;
}

// 查询法律保留状态前补齐桶信息。
void RGWGetObjLegalHold::pre_exec()
{
  rgw_bucket_object_pre_exec(s);
}

// 读取目标版本的法律保留属性，缺失时不假设为关闭。
void RGWGetObjLegalHold::execute(optional_yield y)
{
  if (!s->bucket->get_info().obj_lock_enabled()) {
    s->err.message = "bucket object lock not configured";
    ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
    op_ret = -ERR_INVALID_REQUEST;
    return;
  }
  map<string, bufferlist> attrs;
  op_ret = s->object->get_obj_attrs(s->yield, this);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to get obj attrs, obj=" << s->object
                       << " ret=" << op_ret << dendl;
    return;
  }
  auto aiter = s->object->get_attrs().find(RGW_ATTR_OBJECT_LEGAL_HOLD);
  // 区分未设置法律保留和已有值无法解码。
  if (aiter == s->object->get_attrs().end()) {
    op_ret = -ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION;
    return;
  }

  bufferlist::const_iterator iter{&aiter->second};
  try {
    obj_legal_hold.decode(iter);
  } catch (const buffer::error& e) {
    ldpp_dout(this, 0) << __func__ <<  "decode object legal hold config failed" << dendl;
    op_ret = -EIO;
    return;
  }
  return;
}

void RGWGetClusterStat::execute(optional_yield y)
{
  op_ret = driver->cluster_stat(stats_op);
}

// 检查查询桶是否公开的权限，按需加入资源标签。
int RGWGetBucketPolicyStatus::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketPolicyStatus)) {
    return -EACCES;
  }

  return 0;
}

// 桶策略或访问控制列表任一公开都会影响结果。
void RGWGetBucketPolicyStatus::execute(optional_yield y)
{
  isPublic = (s->iam_policy && rgw::IAM::is_public(this, *s->iam_policy)) ||
             s->bucket_acl.is_public(this);
}

// 变更公开访问限制时仍使用现有桶策略鉴权。
int RGWPutBucketPublicAccessBlock::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketPublicAccessBlock)) {
    return -EACCES;
  }

  return 0;
}

// 限制公开访问配置请求体的读取大小。
int RGWPutBucketPublicAccessBlock::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  std::tie(op_ret, data) = read_all_input(s, max_size, false);
  return op_ret;
}

// 解析并转发公开访问限制，再将编码结果合并到桶属性。
void RGWPutBucketPublicAccessBlock::execute(optional_yield y)
{
  RGWXMLDecoder::XMLParser parser;
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
    op_ret = -EINVAL;
    return;
  }

  op_ret = get_params(y);
  if (op_ret < 0)
    return;

  // 文档格式或配置节点无效时不转发。
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    ldpp_dout(this, 0) << "ERROR: malformed XML" << dendl;
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  try {
    RGWXMLDecoder::decode_xml("PublicAccessBlockConfiguration", access_conf, &parser, true);
  } catch (RGWXMLDecoder::err &err) {
    ldpp_dout(this, 5) << "unexpected xml:" << err << dendl;
    op_ret = -ERR_MALFORMED_XML;
    s->err.message = err.what();
    return;
  }

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  bufferlist bl;
  access_conf.encode(bl);
  // 在桶写冲突重试中仅更新公开访问属性。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, &bl] {
      rgw::sal::Attrs attrs(s->bucket_attrs);
      attrs[RGW_ATTR_PUBLIC_ACCESS] = bl;
      return s->bucket->merge_and_store_attrs(this, attrs, s->yield);
    }, y);

}

// 读取桶级公开访问限制需通过资源标签和权限检查。
int RGWGetBucketPublicAccessBlock::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketPublicAccessBlock)) {
    return -EACCES;
  }

  return 0;
}

// 此处返回桶自身配置，区别于鉴权用的账户与桶合并结果。
void RGWGetBucketPublicAccessBlock::execute(optional_yield y)
{
  auto attrs = s->bucket_attrs;
  // 未显式保存桶级属性时返回配置不存在，解码损坏另报存储错误。
  if (auto aiter = attrs.find(RGW_ATTR_PUBLIC_ACCESS);
      aiter == attrs.end()) {
    ldpp_dout(this, 20) << "can't find bucket IAM POLICY attr bucket_name = "
		       << s->bucket_name << dendl;

    op_ret = -ERR_NO_SUCH_PUBLIC_ACCESS_BLOCK_CONFIGURATION;
    s->err.message = "The public access block configuration was not found";

    return;
  } else {
    bufferlist::const_iterator iter{&aiter->second};
    try {
      access_conf.decode(iter);
    } catch (const buffer::error& e) {
      ldpp_dout(this, 0) << __func__ <<  "decode access_conf failed" << dendl;
      op_ret = -EIO;
      return;
    }
  }
}


// 清除公开访问限制成功后返回无正文状态。
void RGWDeleteBucketPublicAccessBlock::send_response()
{
  if (!op_ret) {
    /* A successful Delete request should return a 204 */
    op_ret = STATUS_NO_CONTENT;
  }

  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// 删除桶级公开访问限制检查同一配置写权限。
int RGWDeleteBucketPublicAccessBlock::verify_permission(optional_yield y)
{
  auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
  if (has_s3_resource_tag)
    rgw_iam_add_buckettags(this, s);

  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketPublicAccessBlock)) {
    return -EACCES;
  }

  return 0;
}

// 转发成功后只移除桶级限制，账户级限制仍可参与鉴权。
void RGWDeleteBucketPublicAccessBlock::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 从当前属性集合移除配置并在版本冲突时重试。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this] {
      rgw::sal::Attrs& attrs = s->bucket->get_attrs();
      attrs.erase(RGW_ATTR_PUBLIC_ACCESS);
      op_ret = s->bucket->put_info(this, false, real_time(), s->yield);
      return op_ret;
    }, y);
}

// 按参数大小上限读取桶加密配置。
int RGWPutBucketEncryption::get_params(optional_yield y)
{
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  std::tie(op_ret, data) = read_all_input(s, max_size, false);
  return op_ret;
}

// 验证更改桶默认加密策略的权限。
int RGWPutBucketEncryption::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketEncryption)) {
    return -EACCES;
  }
  return 0;
}

// 核对算法、密钥标识和日志目标约束后保存加密策略。
void RGWPutBucketEncryption::execute(optional_yield y)
{
  RGWXMLDecoder::XMLParser parser;
  if (!parser.init()) {
    ldpp_dout(this, 0) << "ERROR: failed to initialize parser" << dendl;
    op_ret = -EINVAL;
    return;
  }
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    ldpp_dout(this, 0) << "ERROR: malformed XML" << dendl;
    op_ret = -ERR_MALFORMED_XML;
    return;
  }

  try {
    RGWXMLDecoder::decode_xml("ServerSideEncryptionConfiguration", bucket_encryption_conf, &parser, true);
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "unexpected xml:" << err << dendl;
    op_ret = -ERR_MALFORMED_XML;
    return;
  }
  // 只有选择密钥管理服务算法才能指定相应的主密钥标识。
  if (!bucket_encryption_conf.kms_master_key_id().empty() &&
      bucket_encryption_conf.sse_algorithm() != "aws:kms") {
    s->err.message = "KMSMasterKeyID is not applicable if SSEAlgorithm is not aws:kms";
    ldpp_dout(this, 4) << "ERROR: " << s->err.message << dendl;
    op_ret = -EINVAL;
    return;
  }

  // a bucket logging target must not have default encryption: PutBucketLogging
  // refuses such a target, and records for an encrypted target are dropped
  // 桶已作为日志目标时不能设置非空的默认加密算法。
  if (!bucket_encryption_conf.sse_algorithm().empty() &&
      rgw::bucketlogging::is_logging_target(this, s->bucket->get_attrs())) {
    ldpp_dout(this, 1) << "ERROR: bucket '" << s->bucket->get_key()
      << "' is a bucket logging target and cannot be configured with encryption" << dendl;
    s->err.message = fmt::format("Bucket '{}' is a bucket logging target and cannot be configured with encryption",
                                 s->bucket->get_name());
    op_ret = -EINVAL;
    return;
  }

  // 通过本地校验后再向元数据主区域转发。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  bufferlist conf_bl;
  bucket_encryption_conf.encode(conf_bl);
  // 将编码后的默认加密策略合并到当前桶属性。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y, &conf_bl] {
    rgw::sal::Attrs attrs = s->bucket->get_attrs();
    attrs[RGW_ATTR_BUCKET_ENCRYPTION_POLICY] = conf_bl;
    return s->bucket->merge_and_store_attrs(this, attrs, y);
  }, y);
}

// 查询默认加密设置需要桶加密配置读取权限。
int RGWGetBucketEncryption::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketEncryption)) {
    return -EACCES;
  }
  return 0;
}

// 从桶属性还原默认加密配置，区分缺失和数据损坏。
void RGWGetBucketEncryption::execute(optional_yield y)
{
  const auto& attrs = s->bucket_attrs;
  if (auto aiter = attrs.find(RGW_ATTR_BUCKET_ENCRYPTION_POLICY);
      aiter == attrs.end()) {
    ldpp_dout(this, 20) << "can't find BUCKET ENCRYPTION attr for bucket_name = " << s->bucket_name << dendl;
    op_ret = -ENOENT;
    s->err.message = "The server side encryption configuration was not found";
    return;
  } else {
    bufferlist::const_iterator iter{&aiter->second};
    try {
      bucket_encryption_conf.decode(iter);
    } catch (const buffer::error& e) {
      ldpp_dout(this, 0) << __func__ <<  "decode bucket_encryption_conf failed" << dendl;
      op_ret = -EIO;
      return;
    }
  }
}

// 清除默认加密配置仍需修改加密策略的权限。
int RGWDeleteBucketEncryption::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketEncryption)) {
    return -EACCES;
  }
  return 0;
}

// 主区域确认后同时删除加密策略与关联密钥标识。
void RGWDeleteBucketEncryption::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 在每轮重试中从最新属性集合清掉两个关联键。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    rgw::sal::Attrs& attrs = s->bucket->get_attrs();
    attrs.erase(RGW_ATTR_BUCKET_ENCRYPTION_POLICY);
    attrs.erase(RGW_ATTR_BUCKET_ENCRYPTION_KEY_ID);
    op_ret = s->bucket->put_info(this, false, real_time(), y);
    return op_ret;
  }, y);
}

// 变更对象归属控制需要桶级归属配置写权限。
int RGWPutBucketOwnershipControls::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketOwnershipControls)) {
    return -EACCES;
  }
  return 0;
}

// 更新对象归属设置时检查强制桶所有权与现有授权是否兼容。
void RGWPutBucketOwnershipControls::execute(optional_yield y)
{
  op_ret = get_params(y);
  if (op_ret < 0) {
    return;
  }

  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &data, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  bufferlist conf_bl;
  encode(ownership, conf_bl);

  // construct a default private acl for BucketOwnerEnforced comparison
  // 以桶所有者的默认私有 ACL 作为允许强制归属的参照。
  RGWAccessControlPolicy private_acl;
  private_acl.create_default(s->bucket_owner.id,
                             s->bucket_owner.display_name);

  // 重试时重新读取 ACL，避免依据并发修改前的授权决定是否放行。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(),
      [this, y, &conf_bl, &private_acl] {
        rgw::sal::Attrs& attrs = s->bucket->get_attrs();

        using rgw::s3::ObjectOwnership::BucketOwnerEnforced;
        if (ownership.object_ownership == BucketOwnerEnforced) {
          // reject BucketOwnerEnforced if the bucket's acl doesn't
          // match the default private acl policy
          RGWAccessControlPolicy bucket_acl;
          // 存在 ACL 时必须成功解码并与私有策略一致。
          if (auto i = attrs.find(RGW_ATTR_ACL); i != attrs.end()) {
            try {
              auto p = i->second.cbegin();
              decode(bucket_acl, p);
            } catch (const buffer::error&) {
              ldpp_dout(this, 20) << "failed to decode RGW_ATTR_ACL" << dendl;
              return -EIO;
            }
            // 仍向其他主体授权时要求先收回授权。
            if (bucket_acl != private_acl) {
              s->err.message = "The bucket's ACL must be made private "
                  "before setting BucketOwnerEnforced.";
              return -ERR_INVALID_BUCKET_ACL;
            }
          }
        }

        // 校验通过才将归属设置写入当前桶实例。
        attrs[RGW_ATTR_OWNERSHIP_CONTROLS] = conf_bl;
        return s->bucket->put_info(this, false, real_time(), y);
      }, y);
}

// 查看对象归属设置使用独立的桶配置读权限。
int RGWGetBucketOwnershipControls::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketOwnershipControls)) {
    return -EACCES;
  }
  return 0;
}

// 读取桶中保存的归属配置，缺少属性时不构造虚拟结果。
void RGWGetBucketOwnershipControls::execute(optional_yield y)
{
  const auto& attrs = s->bucket_attrs;
  if (auto aiter = attrs.find(RGW_ATTR_OWNERSHIP_CONTROLS);
      aiter == attrs.end()) {
    op_ret = -ENOENT;
    s->err.message = "The bucket ownership controls were not found";
    return;
  } else {
    bufferlist::const_iterator iter{&aiter->second};
    try {
      decode(ownership, iter);
    } catch (const buffer::error& e) {
      ldpp_dout(this, 0) << __func__ << " failed to decode "
          "RGW_ATTR_OWNERSHIP_CONTROLS: " << e.what() << dendl;
      op_ret = -EIO;
      return;
    }
  }
}

// 删除归属配置沿用设置归属控制的权限。
int RGWDeleteBucketOwnershipControls::verify_permission(optional_yield y)
{
  if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketOwnershipControls)) {
    return -EACCES;
  }
  return 0;
}

// 先转发删除请求，再移除本地桶属性中的归属控制。
void RGWDeleteBucketOwnershipControls::execute(optional_yield y)
{
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 移除键后整体写回桶实例，冲突时重新执行删除。
  op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, y] {
    rgw::sal::Attrs& attrs = s->bucket->get_attrs();
    attrs.erase(RGW_ATTR_OWNERSHIP_CONTROLS);
    return s->bucket->put_info(this, false, real_time(), y);
  }, y);
}

// 按清单条目还原分段路径、实体标签和逻辑字节数。
void rgw_slo_entry::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("path", path, obj);
  JSONDecoder::decode_json("etag", etag, obj);
  JSONDecoder::decode_json("size_bytes", size_bytes, obj);
}

// 依据源属性和分段布局建立解密层，把还原结果交给下游回调。
int get_decrypt_filter(
  std::unique_ptr<RGWGetObj_Filter>* filter,
  RGWGetObj_Filter* cb,
  req_state* s,
  std::map<std::string, bufferlist>& attrs,
  bufferlist* manifest_bl,
  std::map<std::string, std::string>* crypt_http_responses,
  bool copy_source,
  uint32_t part_num,
  off_t encrypted_total_size,
  const rgw_crypt_src_identity* src_identity)
{
  std::unique_ptr<BlockCrypt> block_crypt;
  // 传入复制源标志、段号和源身份，供协议层选择对应的解密参数。
  int res = rgw_s3_prepare_decrypt(s, s->yield, attrs, &block_crypt,
                                   crypt_http_responses, copy_source, part_num,
                                   src_identity);
  if (res < 0) {
    return res;
  }
  // 无需解密时成功返回，不改变调用方原有过滤链。
  if (block_crypt == nullptr) {
    return 0;
  }

  // in case of a multipart upload, we need to know the part lengths to
  // correctly decrypt across part boundaries
  // 分段长度按密文字节记录，用于跨段时切换解密边界。
  std::vector<uint64_t> parts_len;

  // Read (S3 part number, GCM salt) pairs from the attribute (set by Complete).
  // 每项保存实际段号和对应盐值，段号不一定等于数组下标加一。
  std::vector<std::pair<uint32_t, std::string>> part_keys;
  if (auto it = attrs.find(RGW_ATTR_CRYPT_PART_NUMS); it != attrs.end()) {
    try {
      auto p = it->second.cbegin();
      using ceph::decode;
      decode(part_keys, p);
    // 段号属性损坏时先记录错误，后续仍会尝试兼容路径。
    } catch (const buffer::error&) {
      ldpp_dout(s, 1) << "failed to decode RGW_ATTR_CRYPT_PART_NUMS" << dendl;
      // Continue with empty part_keys - will fail for multipart, ok for single-part
    }
  }

  /*
   * GET ?partNumber=N receives the full pair vector; reduce it to the requested
   * part so the salt/key derivation is correct and the vector matches the
   * single-part manifest.
   */
  // 单段读取必须按请求段号查找，不能直接沿用首段的参数。
  if (part_num > 0 && !part_keys.empty()) {
    size_t idx = part_keys.size();
    for (size_t k = 0; k < part_keys.size(); k++) {
      if (part_keys[k].first == static_cast<uint32_t>(part_num)) { idx = k; break; }
    }
    // 已有映射却没有请求的段号时明确报告无效分段。
    if (idx == part_keys.size()) {
      return -ERR_INVALID_PART;
    }
    // 只保留选中的一项，使密钥参数与单段布局一致。
    auto sel = std::move(part_keys[idx]);
    part_keys.clear();
    part_keys.push_back(std::move(sel));
  }

  /*
   * No CRYPT_PART_NUMS attr but a part was requested: derive from part_num with
   * an empty salt.
   */
  // 缺少映射时使用请求段号和空盐值构造兼容参数。
  if (part_keys.empty() && part_num > 0) {
    part_keys.push_back({static_cast<uint32_t>(part_num), {}});
  }

  // for replicated objects, the original part lengths are preserved in an xattr
  // 优先读取复制时保留的原始分段长度，避免按副本的新布局解密。
  if (auto i = attrs.find(RGW_ATTR_CRYPT_PARTS); i != attrs.end()) {
    try {
      auto p = i->second.cbegin();
      using ceph::decode;
      decode(parts_len, p);
    } catch (const buffer::error&) {
      // 已有长度记录却无法解码时拒绝继续，不能猜测分段边界。
      ldpp_dout(s, 1) << "failed to decode RGW_ATTR_CRYPT_PARTS" << dendl;
      return -EIO;
    }
  } else if (manifest_bl) {
    // otherwise, we read the part lengths from the manifest
    // 缺少独立长度属性时从对象布局清单恢复各段长度。
    res = RGWGetObj_BlockDecrypt::read_manifest_parts(s, *manifest_bl,
                                                      parts_len);
    if (res < 0) {
      return res;
    }
  }

  /**
   * For AEAD ciphers (GCM), we need encrypted_total_size to properly clamp
   * range requests to the actual on-disk object size. AEAD ciphers expand
   * data (block_size != encrypted_block_size due to auth tags).
   *
   * Derivation priority:
   *   1. parts_len sum - most accurate, already in encrypted domain
   *   2. CRYPT_ORIGINAL_SIZE - convert plaintext to encrypted size
   *
   * Skip derivation for compressed objects: compression changes the input
   * to encryption, so plaintext_to_encrypted(ORIGINAL_SIZE) would be wrong.
   * Compressed objects rely on the decompression filter for size handling.
   */
  // 调用方未给密文总长且加密会扩块时，才需要推算范围上界。
  if (encrypted_total_size == 0 &&
      block_crypt->get_block_size() != block_crypt->get_encrypted_block_size()) {
    // 各段密文长度已包含认证开销，可直接按字节累加。
    if (!parts_len.empty()) {
      for (uint64_t part_len : parts_len) {
        encrypted_total_size += part_len;
      }
    // 未压缩时原始长度才等于加密输入长度，可据此补算密文大小。
    } else if (!attrs.count(RGW_ATTR_COMPRESSION)) {
      uint64_t orig_size = 0;
      if (rgw_get_aead_original_size(s, attrs, &orig_size)) {
        encrypted_total_size = aead_plaintext_to_encrypted_size(orig_size);
      }
    }
  }

  const bool has_compression = attrs.count(RGW_ATTR_COMPRESSION);
  // 把解密器和分段信息移交给过滤器，下游回调仍由调用方持有。
  *filter = std::make_unique<RGWGetObj_BlockDecrypt>(
      s, s->cct, cb, std::move(block_crypt),
      std::move(parts_len), std::move(part_keys), encrypted_total_size,
      has_compression, s->yield);
  return 0;
}
