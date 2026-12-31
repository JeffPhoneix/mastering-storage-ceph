// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string.h>
#include <algorithm>
#include <chrono>
#include <iostream>
#include <map>
#include <thread>

#include <boost/asio/steady_timer.hpp>

#include "common/XMLFormatter.h"
#include <common/errno.h>
#include "include/random.h"
#include "rgw_lc.h"
#include "rgw_lc_tier.h"
#include "rgw_string.h"
#include "rgw_zone.h"
#include "rgw_common.h"
#include "rgw_rest.h"
#include "rgw_tag_s3.h"
#include "svc_zone.h"
#include "rgw_rados.h"

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/predicate.hpp>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 在调用线程或协程内执行有限次尝试，保留最后一次操作的错误码。
int retry_on_transient_error(optional_yield y, const DoutPrefixProvider *dpp,
                  CephContext *cct, const char *op_name,
                  std::function<int()> op)
{
  // 上限包含首次执行，循环从零开始计数。
  const int max_attempts = cct->_conf.get_val<int64_t>("rgw_cloud_tier_retry_limit");
  // 初始等待和等待上限都以毫秒计。
  const int64_t initial_ms = cct->_conf.get_val<int64_t>("rgw_cloud_tier_retry_delay_ms");
  const int64_t max_ms = cct->_conf.get_val<int64_t>("rgw_cloud_tier_retry_max_ms");

  int ret = 0;
  // 每轮重新调用闭包，闭包引用的上下文可保留上一轮进度。
  for (int i = 0; i < max_attempts; i++) {
    ret = op();
    // 503 -> -EBUSY and 500 -> -ERR_INTERNAL_ERROR are transient on S3 backends
    // 仅繁忙和内部错误进入退避，普通输入输出错误直接交回上层。
    if (ret != -EBUSY && ret != -ERR_INTERNAL_ERROR) return ret;
    // 用尽次数后无需再等待。
    if (i == max_attempts - 1) {
      ldpp_dout(dpp, 0) << op_name << ": exhausted " << max_attempts
                        << " transient-error retries (ret=" << ret << "), giving up" << dendl;
      return ret;
    }

    // 每次翻倍，限制移位次数后再按最大等待时间截断。
    int64_t base = std::min(initial_ms << std::min(i, 30), max_ms);
    // 从基准延时随机扣除至多一成，错开多个网关的重试。
    int delay_ms = base - ceph::util::generate_random_number<int>(0, base / 10);

    ldpp_dout(dpp, 1) << op_name << ": transient error (ret=" << ret << "), attempt "
                      << (i + 1) << "/" << max_attempts << "; retrying after "
                      << delay_ms << "ms" << dendl;

    // 协程在自己的执行器上等待定时器，期间线程可处理其他请求。
    if (y) {
      auto& yc = y.get_yield_context();
      boost::asio::steady_timer t(yc.get_executor());
      t.expires_after(std::chrono::milliseconds(delay_ms));
      boost::system::error_code ec;
      t.async_wait(yc[ec]);
      // 等待中断时保留远端错误，停止重试。
      if (ec) return ret;
    } else {
      // 同步调用没有可挂起的协程，直接阻塞当前线程。
      std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    }
  }
  return ret;
}

// 单片的源数据范围与远端回执只保存在本轮内存中。
struct rgw_lc_multipart_part_info {
  // 发送前填入从一开始的片号。
  int part_num{0};
  // 相对源对象开头的字节偏移。
  uint64_t ofs{0};
  // 实际上传字节数，尾片可短于配置片长。
  uint64_t size{0};
  // 合并请求必须使用该片 PUT 返回的实体标签。
  std::string etag;
};

// 把索引中的源版本信息和目标策略带到请求头生成阶段。
struct rgw_lc_obj_properties {
  // 源修改时间用于远端查重，也用于判定旧上传状态能否复用。
  ceph::real_time mtime;
  // 源实体标签随元数据保存，和远端分片回执分开。
  std::string etag;
  // 桶索引的版本纪元，按十进制写入自定义头。
  uint64_t versioned_epoch{0};
  // 借用上下文内的授权映射，避免为每片复制映射表。
  std::map<std::string, RGWTierACLMapping>& target_acl_mappings;
  // 远端存储类决定目标服务如何存放对象。
  std::string target_storage_class;

  // 复制本次迁移的源标识，授权映射仍由上下文持有。
  rgw_lc_obj_properties(ceph::real_time _mtime, std::string _etag,
      uint64_t _versioned_epoch, std::map<std::string,
      RGWTierACLMapping>& _t_acl_mappings,
      std::string _t_storage_class) :
    mtime(_mtime), etag(_etag),
    versioned_epoch(_versioned_epoch),
    target_acl_mappings(_t_acl_mappings),
    target_storage_class(_t_storage_class) {}
};

// 日志池中的记录只标识上传会话和源快照，不记录已传片号。
struct rgw_lc_multipart_upload_info {
  // 远端初始化返回的会话标识，供续传、合并和撤销共用。
  std::string upload_id;
  // 源对象总字节数，大小变化使旧会话失效。
  uint64_t obj_size;
  // 对照本轮索引修改时间识别同名覆盖。
  ceph::real_time mtime;
  // 与时间和大小一起校验源内容标识。
  std::string etag;

  // 按版本一固定顺序写入会话标识和三个校验字段。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(upload_id, bl);
    encode(obj_size, bl);
    encode(mtime, bl);
    encode(etag, bl);
    ENCODE_FINISH(bl);
  }

  // 按相同顺序恢复字段，解码异常由状态读取入口转换为错误码。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(upload_id, bl);
    decode(obj_size, bl);
    decode(mtime, bl);
    decode(etag, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(rgw_lc_multipart_upload_info)

// 生成可直接拼到云端键末尾的版本后缀。
static inline string get_key_instance(const rgw_obj_key& key)
{
  // if non-current entry, add the encoded version id to the
  // transitioned object name.
  // 空实例和特殊的 null 版本都不附加分隔符。
  if (key.need_to_encode_instance()) {
    return "-" + key.instance;
  }
  return "";
}

// 把目标键中仍单独保存的有效实例折入资源名。
static inline string get_key_oid(const rgw_obj_key& key)
{
  string oid = key.name;
  // 已拼好版本后缀的目标键通常没有单独实例。
  if (!key.instance.empty() &&
      !key.have_null_instance()) {
    oid += string("-") + key.instance;
  }
  return oid;
}

// 组合远端桶与对象键，供按资源发出的 REST 请求使用。
static inline string obj_to_aws_path(const rgw_obj& obj)
{
  return obj.bucket.name + "/" + get_key_oid(obj.key);
}

// 迁移、查重和恢复共用命名规则，确保访问同一个远端键。
static inline string make_target_obj_name(const RGWLCCloudTierCtx& tier_ctx)
{
  string target_obj_name;
  // 每个源桶独占目标桶时可以直接使用对象名。
  if (tier_ctx.target_by_bucket) {
    // Per-bucket targeting: object key only, no source bucket prefix
    target_obj_name = tier_ctx.obj->get_name();
  } else {
    // Legacy: include source bucket name as prefix
    // 多个桶共享目标时，用源桶名隔开同名对象。
    target_obj_name = tier_ctx.bucket_info.bucket.name + "/" +
                      tier_ctx.obj->get_name();
  }
  /** Append version ID for non-current objects (existing behavior),
   * or for current objects when retain_current_version is enabled */
  // 历史版本总是尝试附加版本号，当前版本取决于保留策略。
  if (!tier_ctx.o.is_current() || tier_ctx.retain_current_version) {
    target_obj_name += get_key_instance(tier_ctx.obj->get_key());
  }
  return target_obj_name;
}

// 读取上次上传会话，区分记录不存在与记录不可用。
static int read_upload_status(const DoutPrefixProvider *dpp, rgw::sal::Driver *driver,
    const rgw_raw_obj *status_obj, rgw_lc_multipart_upload_info *status,
    optional_yield y)
{
  int ret = 0;
  // 只有 RADOS 驱动提供此处依赖的系统对象服务。
  rgw::sal::RadosStore *rados = dynamic_cast<rgw::sal::RadosStore*>(driver);

  if (!rados) {
    ldpp_dout(dpp, 0) << "ERROR: Not a RadosStore. Cannot be transitioned to cloud." << dendl;
    return -1;
  }

  auto& pool = status_obj->pool;
  const auto oid = status_obj->oid;
  auto sysobj = rados->svc()->sysobj;
  bufferlist bl;

  // 按传入的池和对象名读取整条记录，不取得版本跟踪器。
  ret = rgw_get_system_obj(sysobj, pool, oid, bl, nullptr, nullptr,
      y, dpp);

  // 保留不存在的错误码，让调用方决定是否新建会话。
  if (ret < 0) {
    return ret;
  }

  // 已存在的空对象不能当作首次上传。
  if (bl.length() > 0) {
    try {
      auto p = bl.cbegin();
      // 从缓冲区起点恢复上传标识和源快照。
      status->decode(p);
    // 损坏的状态不能安全用于续传，按读失败返回。
    } catch (buffer::error& e) {
      ldpp_dout(dpp, 10) << "failed to decode status obj: "
        << e.what() << dendl;
      return -EIO;
    }
  } else {
    return -EIO;
  }

  return 0;
}

// 将远端刚分配的上传标识与本次源快照一起登记到本地。
static int put_upload_status(const DoutPrefixProvider *dpp, rgw::sal::Driver *driver,
    const rgw_raw_obj *status_obj, rgw_lc_multipart_upload_info *status,
    optional_yield y)
{
  int ret = 0;
  rgw::sal::RadosStore *rados = dynamic_cast<rgw::sal::RadosStore*>(driver);

  // 驱动不匹配时无法登记，交由上传方决定是否继续。
  if (!rados) {
    ldpp_dout(dpp, 0) << "ERROR: Not a RadosStore. Cannot be transitioned to cloud." << dendl;
    return -1;
  }

  auto& pool = status_obj->pool;
  const auto oid = status_obj->oid;
  auto sysobj = rados->svc()->sysobj;
  bufferlist bl;
  // 先序列化完整状态，避免分别写入标识和校验字段。
  status->encode(bl);

  // 独占创建不覆盖已有记录，写冲突也由调用方接收。
  ret = rgw_put_system_obj(dpp, sysobj, pool, oid, bl, true, nullptr,
      real_time{}, y);

  return ret;
}

// 按本地系统对象名清理记录，远端会话需另行结束。
static int delete_upload_status(const DoutPrefixProvider *dpp, rgw::sal::Driver *driver,
    const rgw_raw_obj *status_obj, optional_yield y)
{
  int ret = 0;
  rgw::sal::RadosStore *rados = dynamic_cast<rgw::sal::RadosStore*>(driver);

  // 缺少系统对象服务时不能执行清理。
  if (!rados) {
    ldpp_dout(dpp, 0) << "ERROR: Not a RadosStore. Cannot be transitioned to cloud." << dendl;
    return -1;
  }

  auto& pool = status_obj->pool;
  const auto oid = status_obj->oid;
  auto sysobj = rados->svc()->sysobj;

  // 删除未附带版本条件，不会核对记录中的上传标识。
  ret = rgw_delete_system_obj(dpp, sysobj, pool, oid, nullptr, y);

  return ret;
}

// 这些内容描述头可直接保留，其余属性另按名称筛选。
static std::set<string> keep_headers = { "CONTENT_TYPE",
                                         "CONTENT_ENCODING",
                                         "CONTENT_DISPOSITION",
                                         "CONTENT_LANGUAGE" };

/*
 * mapping between rgw object attrs and output http fields
 *
 static const struct rgw_http_attr base_rgw_to_http_attrs[] = {
 { RGW_ATTR_CONTENT_LANG,      "Content-Language" },
 { RGW_ATTR_EXPIRES,           "Expires" },
 { RGW_ATTR_CACHE_CONTROL,     "Cache-Control" },
 { RGW_ATTR_CONTENT_DISP,      "Content-Disposition" },
 { RGW_ATTR_CONTENT_ENC,       "Content-Encoding" },
 { RGW_ATTR_USER_MANIFEST,     "X-Object-Manifest" },
 { RGW_ATTR_X_ROBOTS_TAG ,     "X-Robots-Tag" },
 { RGW_ATTR_STORAGE_CLASS ,    "X-Amz-Storage-Class" },
// RGW_ATTR_AMZ_WEBSITE_REDIRECT_LOCATION header depends on access mode:
// S3 endpoint: x-amz-website-redirect-location
// S3Website endpoint: Location
{ RGW_ATTR_AMZ_WEBSITE_REDIRECT_LOCATION, "x-amz-website-redirect-location" },
}; */

// 把本地扩展属性整理为发送端可继续筛选的候选头。
static void init_headers(map<string, bufferlist>& attrs,
    map<string, string>& headers)
{
  // 逐个检查属性名，未命中任何规则的内部属性不转发。
  for (auto& kv : attrs) {
    const char * name = kv.first.c_str();
    const auto aiter = rgw_to_http_attrs.find(name);

    // 已登记的标准属性优先采用通用映射名。
    if (aiter != std::end(rgw_to_http_attrs)) {
      headers[aiter->second] = rgw_bl_str(kv.second);
    } else if (strncmp(name, RGW_ATTR_META_PREFIX,
          sizeof(RGW_ATTR_META_PREFIX)-1) == 0) {
      // 保留用户元数据前缀，后续再截取其中的云端头名。
      name += sizeof(RGW_ATTR_META_PREFIX) - 1;
      headers[fmt::format("{}{}", RGW_ATTR_META_PREFIX, name)] = rgw_bl_str(kv.second);
    } else if (strcmp(name,RGW_ATTR_CONTENT_TYPE) == 0) {
      // 内容类型单独使用发送白名单认识的名称。
      headers["CONTENT_TYPE"] = rgw_bl_str(kv.second);
    }
  }
}

// 描述从远端响应头恢复本地扩展属性的对应关系。
struct generic_attr {
  // 查找时使用接收端提供的环境变量式头名。
  const char *http_header;
  // 值写入恢复对象时使用的属性键。
  const char *rgw_attr;
};

/*
 * mapping between http env fields and rgw object attrs
 */
// 只还原列出的标准字段，版本纪元另行识别。
static const struct generic_attr generic_attrs[] = {
  { "CONTENT_TYPE",             RGW_ATTR_CONTENT_TYPE },
  { "HTTP_CONTENT_LANGUAGE",    RGW_ATTR_CONTENT_LANG },
  { "HTTP_EXPIRES",             RGW_ATTR_EXPIRES },
  { "HTTP_CACHE_CONTROL",       RGW_ATTR_CACHE_CONTROL },
  { "HTTP_CONTENT_DISPOSITION", RGW_ATTR_CONTENT_DISP },
  { "HTTP_CONTENT_ENCODING",    RGW_ATTR_CONTENT_ENC },
  { "HTTP_X_ROBOTS_TAG",        RGW_ATTR_X_ROBOTS_TAG },
  { "ETAG",                     RGW_ATTR_ETAG },
};

/* Restore object from remote endpoint.
 */
// 把归档恢复拆成提交、轮询和下载，允许调用方跨轮保存进行中标志。
int rgw_cloud_tier_restore_object(RGWLCCloudTierCtx& tier_ctx,
                         std::map<std::string, std::string>& headers,
                         real_time* pset_mtime, std::string& etag,
                         uint64_t& accounted_size, rgw::sal::Attrs& attrs,
                         std::optional<uint64_t> days,
                         RGWZoneGroupTierS3Glacier& glacier_params,
			 bool& in_progress,
                         void* cb) {
  RGWRESTConn::get_obj_params req_params;
  std::string target_obj_name;
  int ret = 0;
  rgw_lc_obj_properties obj_properties(tier_ctx.o.meta.mtime, tier_ctx.o.meta.etag,
        tier_ctx.o.versioned_epoch, tier_ctx.acl_mappings,
        tier_ctx.target_storage_class);

  rgw_bucket dest_bucket;
  dest_bucket.name = tier_ctx.target_bucket_name;
  // 使用迁移时的桶前缀和版本规则定位归档副本。
  target_obj_name = make_target_obj_name(tier_ctx);

  rgw_obj dest_obj(dest_bucket, rgw_obj_key(target_obj_name));

  // 提交和探测共用一次重试预算，闭包保留已受理状态。
  ret = retry_on_transient_error(tier_ctx.y, tier_ctx.dpp, tier_ctx.cct, __func__, [&]() -> int {
    // 已有解冻任务时直接查状态，避免重复提交。
    if (!in_progress) { // first time. Send RESTORE req.
      ret = cloud_tier_restore(tier_ctx.dpp, tier_ctx.conn, dest_obj, days, glacier_params, tier_ctx.y);
      ldpp_dout(tier_ctx.dpp, 20) << __func__ << "Restoring object=" << target_obj_name << "returned ret = " << ret << dendl;
      // 提交失败时尚未置位，瞬时错误可重新提交。
      if (ret < 0 ) {
        ldpp_dout(tier_ctx.dpp, -1) << __func__ << "ERROR: failed to restore object=" << dest_obj << "; ret = " << ret << dendl;
        return ret;
      }
      // 先标记已受理，后续探测失败重试时仍跳过提交。
      in_progress = true;
    }

    // now send HEAD request and verify if restore is complete on glacier/tape endpoint
    // 每次执行闭包先查一次，仍在解冻时最多再查两次。
    static constexpr int MAX_RETRIES = 2;
    uint32_t retries = 0;
    do {
      // 仅发 HEAD，无需接收正文或修改时间。
      ret = rgw_cloud_tier_get_object(tier_ctx, true, headers, nullptr, etag,
                                      accounted_size, attrs, nullptr);
      // 探测失败不能推断解冻完成，返回给退避逻辑。
      if (ret < 0) {
        ldpp_dout(tier_ctx.dpp, 0) << __func__ << "ERROR: failed to fetch HEAD from cloud for obj=" << tier_ctx.obj << " , ret = " << ret << dendl;
        return ret;
      }
      // 每次按响应头更新调用方持有的状态。
      in_progress = is_restore_in_progress(tier_ctx.dpp, headers);
    } while(retries++ < MAX_RETRIES && in_progress);
    return 0;
  });
  // 探测阶段失败时不尝试下载。
  if (ret < 0) return ret;

  // 仍在解冻时以零返回，上层据标志跳过本地数据收尾。
  if (in_progress) {
    ldpp_dout(tier_ctx.dpp, 20) << __func__ << "Restoring object=" << target_obj_name << " still in progress; returning " << dendl;
    return 0;
  }

  // 下载有独立的尝试次数，重试时复用接收回调。
  ret = retry_on_transient_error(tier_ctx.y, tier_ctx.dpp, tier_ctx.cct, __func__, [&]() {
    return rgw_cloud_tier_get_object(tier_ctx, false, headers, pset_mtime,
                                     etag, accounted_size, attrs, cb);
  });

  ldpp_dout(tier_ctx.dpp, 20) << __func__ << "(): fetching object from cloud bucket:" << dest_bucket << ", object: " << target_obj_name << " returned ret:" << ret << dendl;

  return ret;
}

/* Read object or just head from remote endpoint.
 */
// 从远端读取对象头或正文，按普通云端响应重建本地属性。
int rgw_cloud_tier_get_object(RGWLCCloudTierCtx& tier_ctx, bool head,
                         std::map<std::string, std::string>& headers,
                         real_time* pset_mtime, std::string& etag,
                         uint64_t& accounted_size, rgw::sal::Attrs& attrs,
                         void* cb) {
  RGWRESTConn::get_obj_params req_params;
  std::string target_obj_name;
  int ret = 0;
  rgw_lc_obj_properties obj_properties(tier_ctx.o.meta.mtime, tier_ctx.o.meta.etag,
        tier_ctx.o.versioned_epoch, tier_ctx.acl_mappings,
        tier_ctx.target_storage_class);
  RGWRESTStreamRWRequest *in_req;

  rgw_bucket dest_bucket;
  dest_bucket.name = tier_ctx.target_bucket_name;
  // 查重与恢复都通过相同的目标名称访问对象。
  target_obj_name = make_target_obj_name(tier_ctx);

  rgw_obj dest_obj(dest_bucket, rgw_obj_key(target_obj_name));

  /* init input connection */
  // 只有完整读取才启用 GET，探测使用 HEAD。
  req_params.get_op = !head;
  // 下载回调由上层提供，仅读头时可传空指针。
  req_params.cb = (RGWHTTPStreamRWRequest::ReceiveCB *)cb;

  ldpp_dout(tier_ctx.dpp, 20) << __func__ << "(): fetching object from cloud bucket:" << dest_bucket << ", object: " << target_obj_name << dendl;

  static constexpr int NUM_ENPOINT_IOERROR_RETRIES = 20;
  // 这里最多发送二十次请求，独立于外层瞬时错误退避。
  for (int tries = 0; tries < NUM_ENPOINT_IOERROR_RETRIES; tries++) {
    // 立即发出请求并取得稍后等待的请求对象。
    ret = tier_ctx.conn.get_obj(tier_ctx.dpp, dest_obj, req_params, true /* send */, &in_req);
    // 发起阶段出错直接返回，不进入完成阶段的重试。
    if (ret < 0) {
      ldpp_dout(tier_ctx.dpp, 0) << "ERROR: " << __func__ << "(): conn.get_obj() returned ret=" << ret << dendl;
      return ret;
    }

    /* fetch headers */
    // accounted_size in complete_request() reads from RGWX_OBJECT_SIZE which is set
    // only for internal ops/sync. So instead read from headers[CONTENT_LEN].
    // Same goes for pattrs.
    // 等待响应并由连接释放请求，普通云端的大小和属性从响应头提取。
    ret = tier_ctx.conn.complete_request(tier_ctx.dpp, in_req, &etag, pset_mtime, nullptr, nullptr, &headers, tier_ctx.y);
    if (ret < 0) {
      // 仅完成阶段的输入输出错误且还有次数时重新发起请求。
      if (ret == -EIO && tries < NUM_ENPOINT_IOERROR_RETRIES - 1) {
        ldpp_dout(tier_ctx.dpp, 20) << __func__  << "(): failed to fetch object from remote. retries=" << tries << dendl;
        continue;
      }
      return ret;
    }
    break;
  }

  // 映射表为函数静态对象，每次调用都会重新写入各项。
  static map<string, string> generic_attrs_map;
  for (const auto& http2rgw : generic_attrs) {
    generic_attrs_map[http2rgw.http_header] = http2rgw.rgw_attr;
  }

  // 逐个将响应值按实际字节长度装入属性缓冲区。
  for (auto header: headers) {
    const char* name = header.first.c_str();
    const string& val = header.second;
    bufferlist bl;
    bl.append(val.c_str(), val.size());

    const auto aiter = generic_attrs_map.find(name);
    // 标准头按表写入本地属性，已有同名值会被覆盖。
    if (aiter != std::end(generic_attrs_map)) {
      attrs[aiter->second] = bl;
    } else {
      // 其余头转为小写并统一连字符后再识别版本纪元。
      std::string s1 = boost::algorithm::to_lower_copy(header.first);
      std::replace(s1.begin(), s1.end(), '_', '-');

      // copy versioned epoch
      if (s1 == "x-amz-meta-rgwx-versioned-epoch") {
        attrs[s1] = bl;
      }
    }
    
    // 从十进制内容长度取得预期字节数，供上层核对实际接收量。
    if (header.first == "CONTENT_LENGTH") {
      char* end = nullptr;
      accounted_size = strtoull(val.c_str(), &end, 10);	    
    }
  }

  /*
   * The HTTP ETag header value is a quoted-string per RFC 7232.
   * Strip the surrounding quotes so we do not double quote them.
   */
  // 输出参数去掉外层引号，避免后续再次加引号。
  etag = rgw_string_unquote(etag);

  // 属性表里的实体标签也需单独去引号。
  if (auto i = attrs.find(RGW_ATTR_ETAG); i != attrs.end()) {
    const string unquoted = rgw_string_unquote(i->second.to_str());
    bufferlist bl;
    bl.append(unquoted);
    i->second = std::move(bl);
  }

  ldpp_dout(tier_ctx.dpp, 20) << __func__ << "(): Successfully fetched object from cloud bucket:" << dest_bucket << ", object: " << target_obj_name << dendl;
  return ret;
}

// 只比较迁移时记录的源修改时间，不比较远端对象自身的修改时间。
static bool is_already_tiered(const DoutPrefixProvider *dpp,
                             std::map<std::string, std::string>& headers,
                             ceph::real_time& mtime) {
  char buf[32];
  map<string, string> attrs = headers;

  for (const auto& a : attrs) {
    ldpp_dout(dpp, 20) << "GetCrf attr[" << a.first << "] = " << a.second <<dendl;
  }
  // 与上传端保持相同的秒数和九位纳秒格式。
  utime_t ut(mtime);
  snprintf(buf, sizeof(buf), "%lld.%09lld",
      (long long)ut.sec(),
      (long long)ut.nsec());

  string s = attrs["X_AMZ_META_RGWX_SOURCE_MTIME"];

  // 兼容返回全小写头名的端点。
  if (s.empty())
    s = attrs["x_amz_meta_rgwx_source_mtime"];

  ldpp_dout(dpp, 20) << "is_already_tiered attrs[X_AMZ_META_RGWX_SOURCE_MTIME] = " << s <<dendl;
  ldpp_dout(dpp, 20) << "is_already_tiered mtime buf = " << buf <<dendl;

  // 缺少标记或文本不完全相同都不能跳过上传。
  if (!s.empty() && !strcmp(s.c_str(), buf)){
    return 1;
  }
  return 0;
}

// 根据归档端点的恢复头决定本轮是否应推迟下载。
bool is_restore_in_progress(const DoutPrefixProvider *dpp,
                            std::map<std::string, std::string>& headers) {
  map<string, string> attrs = headers;

  for (const auto& a : attrs) {
    ldpp_dout(dpp, 20) << "GetCrf attr[" << a.first << "] = " << a.second <<dendl;
  }
  string s = attrs["X_AMZ_RESTORE"];

  // 大写头缺失或为空时再查小写形式。
  if (s.empty())
    s = attrs["x_amz_restore"];

  ldpp_dout(dpp, 0) << "is_already_tiered attrs[X_AMZ_RESTORE] = " << s <<dendl;

  // 仅匹配明确的进行中标记，缺头也会让上层尝试下载。
  if (!s.empty()){
    const char *r_str = "ongoing-request=\"true\"";
    const char *found = std::strstr(s.c_str(), r_str);
    if (found) {
    	return true;
    }
  }
  return false;;
}

/* Read object locally & also initialize dest rest obj based on read attrs */
// 将本地对象的一段闭区间读取对接到远端请求的数据回调。
class RGWLCStreamRead
{
  // 保留创建读取器时传入的网关上下文。
  CephContext *cct;
  // 本地准备和遍历操作沿用调用方的日志上下文。
  const DoutPrefixProvider *dpp;
  // 准备成功后复制的源属性，用于生成请求头和授权策略。
  std::map<std::string, bufferlist> attrs;
  // 源对象完整长度，以字节计。
  uint64_t obj_size;
  // 借用源对象以创建读取操作并取得键和属性。
  rgw::sal::Object *obj;
  // 引用索引中预期的修改时间，准备读取后据此检查并发改写。
  const real_time &mtime;

  // 默认发送整对象，设置分片后改用下面的局部范围。
  bool multipart{false};
  // 当前片的正文长度，单位为字节。
  uint64_t m_part_size{0};
  // 当前片首字节在源对象内的位置。
  off_t m_part_off{0};
  // 当前片末字节的位置，读取时包含该字节。
  off_t m_part_end{0};

  // 读取器独占本次准备和遍历共用的操作对象。
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op;
  // 实际读取起点，整对象从零开始。
  off_t ofs{0};
  // 实际读取终点，由总长或片边界计算。
  off_t end{0};
  // 将源键、正文长度和可发送属性交给写端。
  rgw_rest_obj rest_obj;

  // 当前读路径直接返回各步骤结果，未用此成员保存错误。
  int retcode{0};

  // 本地读取可沿用任务的协程等待方式。
  optional_yield y;

  public:
  // 为一次尝试取得独立读取操作，源对象和预期时间仍由外部持有。
  RGWLCStreamRead(CephContext *_cct, const DoutPrefixProvider *_dpp,
      rgw::sal::Object *_obj, const real_time &_mtime,
      optional_yield _y) :
    cct(_cct), dpp(_dpp), obj(_obj), mtime(_mtime),
    read_op(obj->get_read_op()), y(_y) {}

  // 成员析构时释放读取操作，源对象仍归调用方。
  ~RGWLCStreamRead() {};
  // 保存供后续遍历使用的字节闭区间。
  int set_range(off_t _ofs, off_t _end);
  // 输出已选范围的两端，供传输函数驱动读取。
  int get_range(off_t &_ofs, off_t &_end);
  // 返回读取器内部的请求描述，调用方须在读取器存活时使用。
  rgw_rest_obj& get_rest_obj();
  // 在准备前指定片长和源区间。
  void set_multipart(uint64_t part_size, off_t part_off, off_t part_end);
  // 校验源时间后准备请求描述和读取范围。
  int init();
  // 为整对象解析属性，为单片仅填键和长度。
  int init_rest_obj();
  // 将指定区间交给输出回调并返回遍历结果。
  int read(off_t ofs, off_t end, RGWGetDataCB *out_cb);
};

/* Send PUT op to remote endpoint */
// 封装一次普通上传或单片上传从建请求到收取回执的过程。
class RGWLCCloudStreamPut
{
  // 用于准备签名及报告请求失败的调用上下文。
  const DoutPrefixProvider *dpp;
  // 保存本次写入的源标识和目标策略，授权表仍按引用共享。
  rgw_lc_obj_properties obj_properties;
  // 由迁移上下文提供端点、签名凭据和完成接口。
  RGWRESTConn& conn;
  // 借用本次传输已拼好版本后缀的目标对象。
  const rgw_obj& dest_obj;
  // 完成阶段取得的远端实体标签，合并分片时必须非空。
  std::string etag;
  // 初始化后供发送和回调使用，正常完成时由连接删除。
  RGWRESTStreamS3PutObj *out_req{nullptr};

  // 单片请求还需要远端会话及片序号。
  struct multipart_info {
    // 未设置分片参数时走普通 PUT。
    bool is_multipart{false};
    // 关联远端已创建的上传会话。
    std::string upload_id;
    // 发送查询参数使用从一开始的序号。
    int part_num{0};
    // 保存调用方传入的片长，实际发送长度由读端描述提供。
    uint64_t part_size;
  } multipart;

  // 各操作直接返回结果，当前路径不读取此字段。
  int retcode;

  // 等待远端完成时沿用发起方的协程。
  optional_yield y;

  public:
  // 每次尝试单独保存回执，复用调用方的连接和目标键。
  RGWLCCloudStreamPut(const DoutPrefixProvider *_dpp,
      const rgw_lc_obj_properties&  _obj_properties,
      RGWRESTConn& _conn,
      const rgw_obj& _dest_obj,
      optional_yield _y) :
    dpp(_dpp), obj_properties(_obj_properties), conn(_conn), dest_obj(_dest_obj),
    y(_y) {
    }
  // 按当前上传模式创建尚未发送的请求。
  int init();
  // 判断内容描述头是否可原名转发。
  static bool keep_attr(const std::string& h);
  // 生成整对象上传或分片初始化所需的头集合。
  static void init_send_attrs(const DoutPrefixProvider *dpp, const rgw_rest_obj& rest_obj,
      const rgw_lc_obj_properties& obj_properties,
      std::map<std::string, std::string>& attrs);
  // 在发送前确定请求长度和签名所需的属性。
  void send_ready(const DoutPrefixProvider *dpp, const rgw_rest_obj& rest_obj);
  // 可从显式提供的响应头中提取实体标签。
  void handle_headers(const std::map<std::string, std::string>& headers);
  // 只有非空回执才写入调用方输出参数。
  bool get_etag(std::string *petag);
  // 在建请求前绑定会话和片号。
  void set_multipart(const std::string& upload_id, int part_num, uint64_t part_size);
  // 提交请求后仍需由读端提供正文。
  int send();
  // 借出请求持有的回调供本地遍历写入数据。
  RGWGetDataCB *get_cb();
  // 等待远端结果并结束请求对象的使用期。
  int complete_request();
};

// 只保存边界，实际读取延后到发送启动之后。
int RGWLCStreamRead::set_range(off_t _ofs, off_t _end) {
  ofs = _ofs;
  end = _end;

  return 0;
}

// 一并交出首尾偏移，避免传输端重复换算片长。
int RGWLCStreamRead::get_range(off_t &_ofs, off_t &_end) {
  _ofs = ofs;
  _end = end;

  return 0;
}

// 写端使用同一次准备得到的键和属性。
rgw_rest_obj& RGWLCStreamRead::get_rest_obj() {
  return rest_obj;
}

// 记录单片范围，稍后初始化时据此跳过整对象属性编码。
void RGWLCStreamRead::set_multipart(uint64_t part_size, off_t part_off, off_t part_end) {
  multipart = true;
  m_part_size = part_size;
  m_part_off = part_off;
  m_part_end = part_end;
}

// 在发出远端写请求前检查读取到的对象是否仍匹配生命周期条目。
int RGWLCStreamRead::init() {
  real_time read_mtime;

  // 让准备操作返回实际修改时间。
  read_op->params.lastmod = &read_mtime;

  // 打开源对象并取得后续读取所需的状态。
  int ret = read_op->prepare(y, dpp);
  // 准备失败时不能用未取得的时间或属性继续组装请求。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: fail to prepare read_op, ret = " << ret << dendl;
    return ret;
  }

  // 扫描后对象已变化则取消本次读取，避免用旧元数据上传新内容。
  if (read_mtime != mtime) {
    /* raced */
    return -ECANCELED;
  }

  // 在时间一致后取得属性和整对象字节数。
  attrs = obj->get_attrs();
  obj_size = obj->get_size();

  // 将读取结果转换为写端描述，授权解码错误也会向上传递。
  ret = init_rest_obj();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: fail to initialize rest_obj, ret = " << ret << dendl;
    return ret;
  }

  // 整对象末偏移按长度减一计算，分片沿用调用方指定的闭区间。
  if (!multipart) {
    set_range(0, obj_size - 1);
  } else {
    set_range(m_part_off, m_part_end);
  }
  return 0;
}

// 组装发送端需要的源对象信息，区分整对象和单片的属性责任。
int RGWLCStreamRead::init_rest_obj() {
  /* Initialize rgw_rest_obj. 
   * Reference: do_decode_rest_obj
   * Check how to copy headers content */ 
  // 保留源键供写端记录原始名称和版本。
  rest_obj.init(obj->get_key());

  // 正文长度必须与本次遍历范围一致。
  if (!multipart) {
    rest_obj.content_len = obj_size;
  } else {
    rest_obj.content_len = m_part_size;
  }

  /* For multipart attrs are sent as part of InitMultipartCR itself */
  // 分片初始化已发送对象级属性，单片请求到此即可返回。
  if (multipart) {
    return 0;
  }

  /*
   * XXX: verify if its right way to copy attrs into rest obj
   */
  // 先映射可转发的源属性，再单独解析二进制授权策略。
  init_headers(attrs, rest_obj.attrs);

  const auto aiter = attrs.find(RGW_ATTR_ACL);
  // 缺少授权属性只警告，存在时必须能解码。
  if (aiter != attrs.end()) {
    bufferlist& bl = aiter->second;
    auto bliter = bl.cbegin();
    try {
      rest_obj.acls.decode(bliter);
    // 策略损坏时返回读错误，避免继续按错误授权组装整对象请求。
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: failed to decode policy off attrs" << dendl;
      return -EIO;
    }
  } else {
    ldpp_dout(dpp, 0) << "WARNING: acl attrs not provided" << dendl;
  }
  return 0;
}

// 按闭区间遍历源数据，分块送入远端写请求提供的回调。
int RGWLCStreamRead::read(off_t ofs, off_t end, RGWGetDataCB *out_cb) {
  int ret = read_op->iterate(dpp, ofs, end, out_cb, y);
  return ret;
}

// 选择普通 PUT 或带上传标识和片号的 PUT。
int RGWLCCloudStreamPut::init() {
  int ret = -1;
  /* init output connection */
  // 同一会话内重传相同片号时仍定位到该片。
  if (multipart.is_multipart) {
    char buf[32];
    snprintf(buf, sizeof(buf), "%d", multipart.part_num);
    rgw_http_param_pair params[] = { { "uploadId", multipart.upload_id.c_str() },
                                     { "partNumber", buf },
                                     { nullptr, nullptr } };
    // 把会话与十进制片号加入请求查询参数。
    ret = conn.put_obj_send_init(dest_obj, params, &out_req);
  } else {
    // 整对象请求无需分片查询参数。
    ret = conn.put_obj_send_init(dest_obj, nullptr, &out_req);
  }

  // 同时检查返回码和请求指针，此处原样返回连接的状态码。
  if (ret < 0 || !out_req) {
    ldpp_dout(dpp, 0) << "ERROR: failed to create RGWRESTStreamS3PutObj request" << dendl;
    return ret;
  }

  return 0;
}

// 只允许白名单里的内容头直接透传。
bool RGWLCCloudStreamPut::keep_attr(const string& h) {
  return (keep_headers.find(h) != keep_headers.end());
}

// 从源属性、授权映射和索引快照构造目标云端请求头。
void RGWLCCloudStreamPut::init_send_attrs(const DoutPrefixProvider *dpp,
    const rgw_rest_obj& rest_obj,
    const rgw_lc_obj_properties& obj_properties,
    std::map<string, string>& attrs) {

  map<string, RGWTierACLMapping>& acl_mappings(obj_properties.target_acl_mappings);
  const std::string& target_storage_class = obj_properties.target_storage_class;

  // 清掉上次输出，防止旧授权或版本头残留。
  attrs.clear();

  // 对每个候选头先判断能否按原名保留。
  for (auto& hi : rest_obj.attrs) {
    if (keep_attr(hi.first)) {
      attrs.insert(hi);
    } else {
      // 其他名称转小写后从首个 x-amz 起截取，未命中的属性丢弃。
      std::string s1 = boost::algorithm::to_lower_copy(hi.first);
      const char* k = std::strstr(s1.c_str(), "x-amz");
      if (k) {
        attrs[k] = hi.second;
      }
    }
  }

  // 取出源授权列表，按权限归并目标主体。
  const auto acl = rest_obj.acls.get_acl();

  map<int, vector<string> > access_map;

  // 未配置身份映射时不生成授权头。
  if (!acl_mappings.empty()) {
    // 逐条把源主体转换为目标端认识的身份。
    for (auto& grant : acl.get_grant_map()) {
      auto& orig_grantee = grant.first;
      auto& perm = grant.second;

      string grantee;

      const auto& am = acl_mappings;

      const auto iter = am.find(orig_grantee);
      // 未找到映射就跳过该授权，不能直接沿用源端身份。
      if (iter == am.end()) {
        ldpp_dout(dpp, 20) << "acl_mappings: Could not find " << orig_grantee << " .. ignoring" << dendl;
        continue;
      }

      // 目标标识和类型都取自匹配的映射项。
      grantee = iter->second.dest_id;

      string type;

      // 规范用户、邮箱和组分别使用不同的授权参数名。
      switch (iter->second.type) {
        case ACL_TYPE_CANON_USER:
          type = "id";
          break;
        case ACL_TYPE_EMAIL_USER:
          type = "emailAddress";
          break;
        case ACL_TYPE_GROUP:
          type = "uri";
          break;
        // 未知身份类型无法构造有效授权项。
        default:
          continue;
      }

      string tv = type + "=" + grantee;

      int flags = perm.get_permission().get_permissions();
      // 包含完整控制权限时按整个掩码归组，不再拆成单项。
      if ((flags & RGW_PERM_FULL_CONTROL) == RGW_PERM_FULL_CONTROL) {
        access_map[flags].push_back(tv);
        continue;
      }

      // 其余权限逐位展开，同一主体可出现在多个授权头中。
      for (int i = 1; i <= RGW_PERM_WRITE_ACP; i <<= 1) {
        if (flags & i) {
          access_map[i].push_back(tv);
        }
      }
    }
  }

  // 每种权限共用一个头，值中列出全部对应主体。
  for (const auto& aiter : access_map) {
    int grant_type = aiter.first;

    string header_str("x-amz-grant-");

    // 根据权限区分对象读写、策略读写和完全控制。
    switch (grant_type) {
      case RGW_PERM_READ:
        header_str.append("read");
        break;
      case RGW_PERM_WRITE:
        header_str.append("write");
        break;
      case RGW_PERM_READ_ACP:
        header_str.append("read-acp");
        break;
      case RGW_PERM_WRITE_ACP:
        header_str.append("write-acp");
        break;
      case RGW_PERM_FULL_CONTROL:
        header_str.append("full-control");
        break;
    }

    string s;

    // 用逗号分隔同一权限的多个主体，首项前不加分隔符。
    for (const auto& viter : aiter.second) {
      if (!s.empty()) {
        s.append(", ");
      }
      s.append(viter);
    }

    ldpp_dout(dpp, 20) << "acl_mappings: set acl: " << header_str << "=" << s << dendl;

    // 用合并后的授权覆盖同名请求头。
    attrs[header_str] = s;
  }

  /* Copy target storage class */
  // 显式指定目标存储类，未配置时使用标准类。
  if (!target_storage_class.empty()) {
    attrs["x-amz-storage-class"] = target_storage_class;
  } else {
    attrs["x-amz-storage-class"] = "STANDARD";
  }

  /* New attribute to specify its transitioned from RGW */
  // 标识迁移来源并请求支持云分层的接收端保留属性。
  attrs["x-amz-meta-rgwx-source"] = "rgw";
  attrs["x-rgw-cloud"] = "true";
  attrs["x-rgw-cloud-keep-attrs"] = "true";

  char buf[32];
  // 将版本纪元编码为恢复端可识别的十进制文本。
  snprintf(buf, sizeof(buf), "%llu", (long long)obj_properties.versioned_epoch);
  attrs["x-amz-meta-rgwx-versioned-epoch"] = buf;

  // 将源时间写成秒和九位纳秒，供后续 HEAD 逐字比较。
  utime_t ut(obj_properties.mtime);
  snprintf(buf, sizeof(buf), "%lld.%09lld",
      (long long)ut.sec(),
      (long long)ut.nsec());

  attrs["x-amz-meta-rgwx-source-mtime"] = buf;
  // 单独保存源实体标签，远端上传可能产生不同标签。
  attrs["x-amz-meta-rgwx-source-etag"] = obj_properties.etag;
  // url-encoded; decode the fields for restore if required
  // 编码源键以便在头值里保留特殊字符。
  attrs["x-amz-meta-rgwx-source-key"] = url_encode(rest_obj.key.name);
  // 只有源实例非空时才额外记录原始版本号。
  if (!rest_obj.key.instance.empty()) {
    attrs["x-amz-meta-rgwx-source-version-id"] = url_encode(rest_obj.key.instance);
  }
  for (const auto& a : attrs) {
    ldpp_dout(dpp, 30) << "init_send_attrs attr[" << a.first << "] = " << a.second <<dendl;
  }
}

// 在正文到来前按本次读取范围准备发送长度和请求头。
void RGWLCCloudStreamPut::send_ready(const DoutPrefixProvider *dpp, const rgw_rest_obj& rest_obj) {
  auto r = static_cast<RGWRESTStreamS3PutObj *>(out_req);
  // 调用前必须已通过连接创建写请求。
  ceph_assert(r);

  std::map<std::string, std::string> new_attrs;
  // 单片沿用初始化时的对象属性，普通上传在此生成。
  if (!multipart.is_multipart) {
    init_send_attrs(dpp, rest_obj, obj_properties, new_attrs);
  }

  // 预告本次正文的精确字节数。
  r->set_send_length(rest_obj.content_len);

  RGWAccessControlPolicy policy;

  // 使用目标连接的密钥准备请求，授权映射已经放在头中。
  r->send_ready(dpp, conn.get_key(), new_attrs, policy);
}

// 从给定头集合更新回执，缺少实体标签时保留原值。
void RGWLCCloudStreamPut::handle_headers(const map<string, string>& headers) {
  if (auto h = headers.find("ETAG"); h != headers.end()) {
    etag = h->second;
  }
}

// 无标签时不改动输出，分片调用方据此拒绝合并。
bool RGWLCCloudStreamPut::get_etag(string *petag) {
  if (etag.empty()) {
    return false;
  }
  *petag = etag;
  return true;
}

// 设置分片模式并复制会话参数，供初始化请求使用。
void RGWLCCloudStreamPut::set_multipart(const string& upload_id, int part_num, uint64_t part_size) {
  multipart.is_multipart = true;
  multipart.upload_id = upload_id;
  multipart.part_num = part_num;
  multipart.part_size = part_size;
}

// 将写请求交给 HTTP 层，提交结果尚不能证明远端写入完成。
int RGWLCCloudStreamPut::send() {
  int ret = RGWHTTP::send(out_req);
  return ret;
}

// 读取器必须在请求完成并释放前使用这个输出回调。
RGWGetDataCB *RGWLCCloudStreamPut::get_cb() {
  return out_req->get_out_cb();
}

// 等待远端回执并取回实体标签，连接随后删除请求对象。
int RGWLCCloudStreamPut::complete_request() {
  return conn.complete_request(dpp, out_req, etag, &obj_properties.mtime, y);
}

/* Read local copy and write to Cloud endpoint */
// 串起一次读取和一次上传，只有完成调用成功才报告传输成功。
static int cloud_tier_transfer_object(const DoutPrefixProvider* dpp,
                            RGWLCStreamRead* readf, RGWLCCloudStreamPut* writef) {
  std::string url;
  bufferlist bl;
  bool sent_attrs{false};
  int ret{0};
  off_t ofs;
  off_t end;

  // 先校验源快照，失败时尚未启动本次 PUT。
  ret = readf->init();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: fail to initialize in_crf, ret = " << ret << dendl;
    return ret;
  }
  // 从同一读取器取得字节范围和发送描述。
  readf->get_range(ofs, end);
  rgw_rest_obj& rest_obj = readf->get_rest_obj();
  // 此标志只在本次函数调用内有效，重试会重新建请求。
  if (!sent_attrs) {
    // 按上传模式建立远端写请求，失败时不读取正文。
    ret = writef->init();
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: fail to initialize out_crf, ret = " << ret << dendl;
      return ret;
    }

    // 先给出长度和签名头，再把请求提交给 HTTP 层。
    writef->send_ready(dpp, rest_obj);
    ret = writef->send();
    // 提交出错直接返回，尚未进入回执等待。
    if (ret < 0) {
      return ret;
    }
    sent_attrs = true;
  }

  // 让本地遍历把各块数据交给已启动的上传请求。
  ret = readf->read(ofs, end, writef->get_cb());

  // 中途读失败直接退出，本路径没有调用下方完成接口。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: fail to read from in_crf, ret = " << ret << dendl;
    return ret;
  }

  // 所有数据交出后还须等待远端结果，完成失败同样向上传递。
  ret = writef->complete_request();
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: fail to complete request, ret = " << ret << dendl;
    return ret;
  }

  return 0;
}

// 整对象只用一对读写器，重试由外层迁移入口发起。
static int cloud_tier_plain_transfer(RGWLCCloudTierCtx& tier_ctx) {
  int ret;

  // 固定生成源标记和访问控制头所需的属性。
  rgw_lc_obj_properties obj_properties(tier_ctx.o.meta.mtime, tier_ctx.o.meta.etag,
                        tier_ctx.o.versioned_epoch, tier_ctx.acl_mappings,
                        tier_ctx.target_storage_class);
  std::string target_obj_name;

  rgw_bucket dest_bucket;
  dest_bucket.name = tier_ctx.target_bucket_name;

  // 使用与查重一致的目标键，版本后缀已包含在名称里。
  target_obj_name = make_target_obj_name(tier_ctx);

  rgw_obj dest_obj(dest_bucket, rgw_obj_key(target_obj_name));

  // 为源对象启用底层原子访问检查。
  tier_ctx.obj->set_atomic(true);

  /* Prepare Read from source */
  /* TODO: Define readf, writef as stack variables. For some reason,
   * when used as stack variables (esp., readf), the transition seems to
   * be taking lot of time eventually erroring out at times.
   */
  std::shared_ptr<RGWLCStreamRead> readf;
  // 读端持有本轮读取操作，并以索引修改时间为预期值。
  readf.reset(new RGWLCStreamRead(tier_ctx.cct, tier_ctx.dpp,
        tier_ctx.obj, tier_ctx.o.meta.mtime, tier_ctx.y));

  std::shared_ptr<RGWLCCloudStreamPut> writef;
  // 写端借用栈上的目标对象，传输在本函数返回前执行。
  writef.reset(new RGWLCCloudStreamPut(tier_ctx.dpp, obj_properties, tier_ctx.conn,
               dest_obj, tier_ctx.y));

  /* actual Read & Write */
  // 让两个局部智能指针覆盖整个回调和完成等待阶段。
  ret = cloud_tier_transfer_object(tier_ctx.dpp, readf.get(), writef.get());

  return ret;
}

// 为指定片号上传一段源数据，成功后交出合并所需的回执。
static int cloud_tier_send_multipart_part(RGWLCCloudTierCtx& tier_ctx,
                                const std::string& upload_id,
                                const rgw_lc_multipart_part_info& part_info,
                                std::string *petag) {
  int ret;

  rgw_lc_obj_properties obj_properties(tier_ctx.o.meta.mtime, tier_ctx.o.meta.etag,
                        tier_ctx.o.versioned_epoch, tier_ctx.acl_mappings,
                        tier_ctx.target_storage_class);
  std::string target_obj_name;
  off_t end;

  rgw_bucket dest_bucket;
  dest_bucket.name = tier_ctx.target_bucket_name;

  // 各片共用同一远端对象键，片号放在查询参数里。
  target_obj_name = make_target_obj_name(tier_ctx);

  rgw_obj dest_obj(dest_bucket, rgw_obj_key(target_obj_name));

  // 单片读取同样开启源对象原子检查。
  tier_ctx.obj->set_atomic(true);

  // 片长换算为包含最后一个字节的结束偏移。
  end = part_info.ofs + part_info.size - 1;
  std::shared_ptr<RGWLCCloudStreamPut> writef;
  // per-part retry: the outer retry restarts from part 1 since upload state
  // doesn't persist which parts have been sent
  // 每片单独退避，重试时重新创建读取操作和 HTTP 请求。
  ret = retry_on_transient_error(tier_ctx.y, tier_ctx.dpp, tier_ctx.cct, __func__, [&]() {
    auto rf = std::make_shared<RGWLCStreamRead>(tier_ctx.cct, tier_ctx.dpp,
          tier_ctx.obj, tier_ctx.o.meta.mtime, tier_ctx.y);
    auto wf = std::make_shared<RGWLCCloudStreamPut>(tier_ctx.dpp,
          obj_properties, tier_ctx.conn, dest_obj, tier_ctx.y);
    // 读端固定源区间，写端固定会话及片号。
    rf->set_multipart(part_info.size, part_info.ofs, end);
    wf->set_multipart(upload_id, part_info.part_num, part_info.size);
    // 本轮会再次检查源修改时间并等待单片回执。
    int r = cloud_tier_transfer_object(tier_ctx.dpp, rf.get(), wf.get());
    // 只延长成功写端的生命期，供闭包外提取标签。
    if (r == 0) writef = wf;
    return r;
  });
  // 传输失败时没有可用的成功写端。
  if (ret < 0) return ret;

  // 缺少远端标签就无法列入合并清单，按输入输出错误处理。
  if (!(writef->get_etag(petag))) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to get etag from PUT request" << dendl;
    return -EIO;
  }

  return 0;
}

// 向归档对象发出解冻请求，受理后仍需通过对象头确认可读。
int cloud_tier_restore(const DoutPrefixProvider *dpp, RGWRESTConn& dest_conn,
                       const rgw_obj& dest_obj, std::optional<uint64_t> days,
                       RGWZoneGroupTierS3Glacier& glacier_params,
                       optional_yield y) {
  // 用 restore 子资源将本次 POST 与分片操作区分开。
  rgw_http_param_pair params[] = {{"restore", nullptr}, {nullptr, nullptr}};
  // XXX: include versionId=VersionId in the params above

  stringstream ss;
  XMLFormatter formatter;
  int ret;

  bufferlist bl, out_bl;
  // 目标键已经按迁移规则包含必要的源桶前缀和版本号。
  string resource = obj_to_aws_path(dest_obj);

  std::optional<std::string> tier_v;
  // 未指定档位时省略作业参数，否则选择加急或标准档。
  if (glacier_params.glacier_restore_tier_type != GlacierRestoreTierType::NoTier) {
    tier_v = (glacier_params.glacier_restore_tier_type == GlacierRestoreTierType::Expedited) ? "Expedited" : "Standard";
  }
  // 用可选字段构造归档服务要求的恢复请求体。
  struct RestoreRequest {
	  // 远端解冻副本保留天数，序列化前会由分层配置覆盖。
	  std::optional<uint64_t> days;
	  // 恢复速度档位，空值不产生作业参数节点。
	  std::optional<std::string> tier;

    // 先保存调用参数，实际编码采用下方最终赋值。
    explicit RestoreRequest(std::optional<uint64_t> _days, std::optional<std::string> _tier) : days(_days), tier(_tier) {}

    // 输出天数和可选的归档作业参数。
    void dump_xml(Formatter *f) const {
      encode_xml("Days", days, f);
      // 仅有档位时才添加嵌套的作业参数。
      if (tier) {
      	f->open_object_section("GlacierJobParameters");
	      encode_xml("Tier", tier, f);
      	f->close_section();
      };
    }
  } req_enc(days, tier_v);

  // 非空响应体按错误文档解析，以识别重复提交。
  struct RestoreResult {
    // 服务端错误码用于区分已在恢复和其他失败。
    std::string code;

    // 从错误节点提取业务码，供外层判断能否继续轮询。
    void decode_xml(XMLObj *obj) {
      RGWXMLDecoder::decode_xml("Code", code, obj);
    }
  } result;

  // 实际发给远端的天数取自归档配置，覆盖传入的 days。
  req_enc.days = glacier_params.glacier_restore_days;
  req_enc.tier = tier_v;
  // 将最终请求编码成恢复服务使用的 XML。
  encode_xml("RestoreRequest", req_enc, &formatter);

  formatter.flush(ss);
  bl.append(ss.str());

  // 提交解冻任务，此时尚未取得对象数据。
  ret = dest_conn.send_resource(dpp, "POST", resource, params, nullptr,
                                out_bl, &bl, nullptr, y);

  // 繁忙直接交回退避层，不尝试解析错误体。
  if (ret == -EBUSY) return ret;
  if (ret < 0) {
    ldpp_dout(dpp, 0) << __func__ << "ERROR: failed to send Restore request to cloud for obj=" << dest_obj << " , ret = " << ret << dendl;
  } else {
    ldpp_dout(dpp, 0) << __func__ << "Sent Restore request to cloud for obj=" << dest_obj << " , ret = " << ret << dendl;
  }

  // 有响应体时即使传输返回负值也继续辨认已在恢复的情况。
  if (out_bl.length() > 0) {
    RGWXMLDecoder::XMLParser parser;
    // 无法初始化解析器时无法确认远端任务状态。
    if (!parser.init()) {
      ldpp_dout(dpp, 0) << "ERROR: failed to initialize xml parser for parsing restore request response from server" << dendl;
      return -EIO;
    }

    // 非法响应体统一作为输入输出错误返回。
    if (!parser.parse(out_bl.c_str(), out_bl.length(), 1)) {
      string str(out_bl.c_str(), out_bl.length());
      ldpp_dout(dpp, 5) << "ERROR: failed to parse xml restore: " << str << dendl;
      return -EIO;
    }

    try {
      // 必须找到错误节点才能按业务码判定重复提交。
      RGWXMLDecoder::decode_xml("Error", result, &parser, true);
    } catch (RGWXMLDecoder::err& err) {
      string str(out_bl.c_str(), out_bl.length());
      ldpp_dout(dpp, 5) << "ERROR: unexpected xml: " << str << dendl;
      return -EIO;
    }

    ldpp_dout(dpp, 0) << "ERROR: Restore request received result : " << result.code << dendl;
    // 只有已在解冻这一错误允许转为成功并继续探测。
    if (result.code != "RestoreAlreadyInProgress") {
      return -EIO;
    } else { // treat as success
      return 0;
    }

    ldpp_dout(dpp, 0) << "ERROR: restore req failed with error: " << result.code << dendl;
  }

  // 空响应体沿用发送结果。
  return ret;
}

// 用上传标识撤销远端未完成的分片会话。
static int cloud_tier_abort_multipart(const DoutPrefixProvider *dpp,
      RGWRESTConn& dest_conn, const rgw_obj& dest_obj,
      const std::string& upload_id, optional_yield y) {
  int ret;
  bufferlist out_bl;
  bufferlist bl;
  // 通过查询参数限定会话，避免把请求解释为删除普通对象。
  rgw_http_param_pair params[] = { { "uploadId", upload_id.c_str() }, {nullptr, nullptr} };

  string resource = obj_to_aws_path(dest_obj);
  // 向目标对象资源发送带会话标识的删除请求。
  ret = dest_conn.send_resource(dpp, "DELETE", resource, params, nullptr,
      out_bl, &bl, nullptr, y);


  // 繁忙保留原码供上层退避，其他负值也原样传回。
  if (ret == -EBUSY) return ret;
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to abort multipart upload for dest object=" << dest_obj << " (ret=" << ret << ")" << dendl;
    return ret;
  }

  return 0;
}

// 创建远端分片会话并从响应正文取得后续各片共用的标识。
static int cloud_tier_init_multipart(const DoutPrefixProvider *dpp,
      RGWRESTConn& dest_conn, const rgw_obj& dest_obj,
      uint64_t obj_size, std::map<std::string, std::string>& attrs,
      std::string& upload_id, optional_yield y) {
  bufferlist out_bl;
  bufferlist bl;

  // 解析初始化结果中的目标信息及会话标识。
  struct InitMultipartResult {
    // 响应中的桶名仅用于记录返回结果。
    std::string bucket;
    // 远端回显的键不替换调用方构造的目标键。
    std::string key;
    // 后续上传和撤销需要回传这个标识。
    std::string upload_id;

    // 从初始化结果节点分别读取桶、键和会话字段。
    void decode_xml(XMLObj *obj) {
      RGWXMLDecoder::decode_xml("Bucket", bucket, obj);
      RGWXMLDecoder::decode_xml("Key", key, obj);
      RGWXMLDecoder::decode_xml("UploadId", upload_id, obj);
    }
  } result;

  int ret;
  // 使用 uploads 子资源请求分配新会话。
  rgw_http_param_pair params[] = { { "uploads", nullptr }, {nullptr, nullptr} };

  string resource = obj_to_aws_path(dest_obj);

  // 对象级授权、存储类和源标记在初始化时一次发送。
  ret = dest_conn.send_resource(dpp, "POST", resource, params, &attrs,
      out_bl, &bl, nullptr, y);

  // 发起失败直接返回，此时还没有可用于撤销的标识。
  if (ret == -EBUSY) return ret;
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to initialize multipart upload for dest object=" << dest_obj << dendl;
    return ret;
  }
  /*
   * If one of the following fails we cannot abort upload, as we cannot
   * extract the upload id. If one of these fail it's very likely that that's
   * the least of our problem.
   */
  RGWXMLDecoder::XMLParser parser;
  // 解析器初始化失败时远端可能已经创建会话。
  if (!parser.init()) {
    ldpp_dout(dpp, 0) << "ERROR: failed to initialize xml parser for parsing multipart init response from server" << dendl;
    return -EIO;
  }

  // 无法解析完整响应时不能提取可复用的上传状态。
  if (!parser.parse(out_bl.c_str(), out_bl.length(), 1)) {
    string str(out_bl.c_str(), out_bl.length());
    ldpp_dout(dpp, 5) << "ERROR: failed to parse xml initmultipart: " << str << dendl;
    return -EIO;
  }

  try {
    // 要求初始化结果根节点存在，解码异常统一转为读写错误。
    RGWXMLDecoder::decode_xml("InitiateMultipartUploadResult", result, &parser, true);
  } catch (RGWXMLDecoder::err& err) {
    string str(out_bl.c_str(), out_bl.length());
    ldpp_dout(dpp, 5) << "ERROR: unexpected xml: " << str << dendl;
    return -EIO;
  }

  ldpp_dout(dpp, 20) << "init multipart result: bucket=" << result.bucket << " key=" << result.key << " upload_id=" << result.upload_id << dendl;

  // 将解析所得标识交给调用方，本处没有另行检查空值。
  upload_id = result.upload_id;

  return 0;
}

// 将按片号排序的远端回执提交给指定会话，等待合并结果。
static int cloud_tier_complete_multipart(const DoutPrefixProvider *dpp,
      RGWRESTConn& dest_conn, const rgw_obj& dest_obj,
      std::string& upload_id,
      const std::map<int, rgw_lc_multipart_part_info>& parts,
      optional_yield y) {
  // 合并请求必须定位到上传各片时使用的同一会话。
  rgw_http_param_pair params[] = { { "uploadId", upload_id.c_str() }, {nullptr, nullptr} };

  stringstream ss;
  XMLFormatter formatter;
  int ret;

  bufferlist bl, out_bl;
  string resource = obj_to_aws_path(dest_obj);

  // 合并正文只列片号与对应标签，源偏移无需发送。
  struct CompleteMultipartReq {
    // 有序映射决定片在最终对象中的排列顺序。
    std::map<int, rgw_lc_multipart_part_info> parts;

    // 复制本轮已收齐的分片清单供序列化。
    explicit CompleteMultipartReq(const std::map<int, rgw_lc_multipart_part_info>& _parts) : parts(_parts) {}

    // 逐片输出合并服务需要的 XML 节点。
    void dump_xml(Formatter *f) const {
      // 以映射键作为片号，配对该次 PUT 收到的实体标签。
      for (const auto& p : parts) {
        f->open_object_section("Part");
        encode_xml("PartNumber", p.first, f);
        encode_xml("ETag", p.second.etag, f);
        f->close_section();
      };
    }
  } req_enc(parts);

  // 合并成功响应还包含最终对象标识。
  struct CompleteMultipartResult {
    // 此字段未被下方解码赋值，不能据此取得实际位置。
    std::string location;
    // 先接收位置字段，再接收桶名字段。
    std::string bucket;
    // 合并结果回显的目标键。
    std::string key;
    // 合并后的对象标签，与单片标签用途不同。
    std::string etag;

    // 从合并结果节点提取回显字段供记录。
    void decode_xml(XMLObj *obj) {
      // 此处位置也写入桶名变量，随后又读取桶名。
      RGWXMLDecoder::decode_xml("Location", bucket, obj);
      RGWXMLDecoder::decode_xml("Bucket", bucket, obj);
      RGWXMLDecoder::decode_xml("Key", key, obj);
      RGWXMLDecoder::decode_xml("ETag", etag, obj);
    }
  } result;

  // 用完整清单生成合并请求体。
  encode_xml("CompleteMultipartUpload", req_enc, &formatter);

  formatter.flush(ss);
  bl.append(ss.str());

  // 发出针对该会话的合并请求，分片 PUT 全部成功仍需这一步。
  ret = dest_conn.send_resource(dpp, "POST", resource, params, nullptr,
      out_bl, &bl, nullptr, y);


  // 发送失败保留原始错误码，交由外层决定保留还是撤销会话。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to complete multipart upload for dest object=" << dest_obj << dendl;
    return ret;
  }
  /*
   * If one of the following fails we cannot abort upload, as we cannot
   * extract the upload id. If one of these fail it's very likely that that's
   * the least of our problem.
   */
  RGWXMLDecoder::XMLParser parser;
  // 无法建立解析器时不能确认合并结果。
  if (!parser.init()) {
    ldpp_dout(dpp, 0) << "ERROR: failed to initialize xml parser for parsing multipart init response from server" << dendl;
    return -EIO;
  }

  // 响应无法解析时返回错误，远端可能已经执行合并。
  if (!parser.parse(out_bl.c_str(), out_bl.length(), 1)) {
    string str(out_bl.c_str(), out_bl.length());
    ldpp_dout(dpp, 5) << "ERROR: failed to parse xml Completemultipart: " << str << dendl;
    return -EIO;
  }

  try {
    // 要求出现合并结果节点，不能仅凭发送成功判定完成。
    RGWXMLDecoder::decode_xml("CompleteMultipartUploadResult", result, &parser, true);
  } catch (RGWXMLDecoder::err& err) {
    string str(out_bl.c_str(), out_bl.length());
    ldpp_dout(dpp, 5) << "ERROR: unexpected xml: " << str << dendl;
    return -EIO;
  }

  ldpp_dout(dpp, 20) << "complete multipart result: location=" << result.location << " bucket=" << result.bucket << " key=" << result.key << " etag=" << result.etag << dendl;

  return ret;
}

// 尽力清理远端会话和本地状态，两步失败都只记录。
static int cloud_tier_abort_multipart_upload(RGWLCCloudTierCtx& tier_ctx,
      const rgw_obj& dest_obj, const rgw_raw_obj& status_obj,
      const std::string& upload_id) {
  int ret;

  // 先对指定上传标识执行可退避的远端撤销。
  ret = retry_on_transient_error(tier_ctx.y, tier_ctx.dpp, tier_ctx.cct, __func__, [&]() {
    return cloud_tier_abort_multipart(tier_ctx.dpp, tier_ctx.conn, dest_obj, upload_id, tier_ctx.y);
  });

  // 远端撤销失败也继续清理本地记录。
  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to abort multipart upload dest obj=" << dest_obj << " upload_id=" << upload_id << " ret=" << ret << dendl;
    /* ignore error, best effort */
  }
  /* remove status obj */
  // 删除本地状态后，下一次迁移将无法从该记录找回旧会话。
  ret = delete_upload_status(tier_ctx.dpp, tier_ctx.driver, &status_obj, tier_ctx.y);
  // 清理失败不覆盖触发撤销的原始传输错误。
  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to remove sync status obj obj=" << status_obj << " ret=" << ret << dendl;
    // ignore error, best effort 
  }
  return 0;
}

// 根据源快照选择复用或新建会话，再逐片上传并合并。
static int cloud_tier_multipart_transfer(RGWLCCloudTierCtx& tier_ctx) {
  rgw_obj src_obj;
  rgw_obj dest_obj;

  uint64_t obj_size;
  std::string src_etag;
  rgw_rest_obj rest_obj;

  rgw_lc_multipart_upload_info status;

  std::map<std::string, std::string> new_attrs;

  rgw_raw_obj status_obj;

  RGWBucketInfo b;
  std::string target_obj_name;
  rgw_bucket target_bucket;

  int ret;

  // 固定用于比对本地记录和生成远端元数据的源信息。
  rgw_lc_obj_properties obj_properties(tier_ctx.o.meta.mtime, tier_ctx.o.meta.etag,
        tier_ctx.o.versioned_epoch, tier_ctx.acl_mappings,
        tier_ctx.target_storage_class);

  uint64_t part_size{0};
  uint32_t num_parts{0};

  // 片号与字节偏移只在本轮推进，不随会话写入日志池。
  int cur_part{0};
  uint64_t cur_ofs{0};
  // 按片号积累本次收到的标签，供最终合并。
  std::map<int, rgw_lc_multipart_part_info> parts;

  // 分片范围依据生命周期扫描所得的对象字节数。
  obj_size = tier_ctx.o.meta.size;

  target_bucket.name = tier_ctx.target_bucket_name;

  // 初始化、单片写入和合并必须指向同一个目标键。
  target_obj_name = make_target_obj_name(tier_ctx);
  dest_obj.init(target_bucket, target_obj_name);

  // 从本区域日志池存取会话状态，这里没有消费多站点日志游标。
  rgw_pool pool = static_cast<rgw::sal::RadosStore*>(tier_ctx.driver)->svc()->zone->get_zone_params().log_pool;
  // 用固定前缀和源对象标识组成状态对象名。
  status_obj = rgw_raw_obj(pool, "lc_multipart_" + tier_ctx.obj->get_oid());

  // 在创建远端会话前先找上次留下的标识。
  ret = read_upload_status(tier_ctx.dpp, tier_ctx.driver, &status_obj, &status, tier_ctx.y);

  // 仅记录不存在时可直接新建，其他读取错误先终止迁移。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to read sync status of object " << src_obj << " ret=" << ret << dendl;
    return ret;
  }

  // 找到记录后还需验证它描述的源对象仍与本轮一致。
  if (ret >= 0) {
    // check here that mtime and size did not change
    // 时间、总长度、实体标签任一变化都使原会话失效。
    if (status.mtime != obj_properties.mtime || status.obj_size != obj_size ||
        status.etag != obj_properties.etag) {
      // 尝试撤销旧会话并删除记录，再按无记录路径重新初始化。
      cloud_tier_abort_multipart_upload(tier_ctx, dest_obj, status_obj, status.upload_id);
      ret = -ENOENT;
    }
  }

  // 没有可复用标识时，先按整对象模式准备初始化属性。
  if (ret == -ENOENT) {
    RGWLCStreamRead readf(tier_ctx.cct, tier_ctx.dpp, tier_ctx.obj, tier_ctx.o.meta.mtime, tier_ctx.y);

    // 此处未检查准备返回码，后续单片读取仍会各自校验源时间。
    readf.init();

    rest_obj = readf.get_rest_obj();

    // 将对象级元数据和授权映射放入初始化请求。
    RGWLCCloudStreamPut::init_send_attrs(tier_ctx.dpp, rest_obj, obj_properties, new_attrs);

    // 先取得远端分配的会话标识，失败时没有新状态可登记。
    ret = cloud_tier_init_multipart(tier_ctx.dpp, tier_ctx.conn, dest_obj, obj_size, new_attrs, status.upload_id, tier_ctx.y);
    if (ret < 0) {
      return ret;
    }

    // 把该标识绑定到本轮索引快照。
    status.obj_size = obj_size;
    status.mtime = obj_properties.mtime;
    status.etag = obj_properties.etag;

    // 发送首片前尝试独占写入状态，供后续尝试查找。
    ret = put_upload_status(tier_ctx.dpp, tier_ctx.driver, &status_obj, &status, tier_ctx.y);

    // 登记失败仍继续使用内存中的标识，不能假定重试一定找得到它。
    if (ret < 0) {
      ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to driver multipart upload state, ret=" << ret << dendl;
      // continue with upload anyway
    }
  }

#define MULTIPART_MAX_PARTS 10000
  {
    // 按一万片估算片长下限，整数除法向下取整。
    uint64_t min_part_size = obj_size / MULTIPART_MAX_PARTS;
    uint64_t min_conf_size = tier_ctx.multipart_min_part_size;

    // 将配置片长先抬到非尾片允许的最小值。
    if (min_conf_size < MULTIPART_MIN_POSSIBLE_PART_SIZE) {
      min_conf_size = MULTIPART_MIN_POSSIBLE_PART_SIZE;
    }
    // 只对配置值施加上限，按总大小算出的值稍后另行比较。
    if (min_conf_size > MULTIPART_MAX_POSSIBLE_PART_SIZE) {
      min_conf_size = MULTIPART_MAX_POSSIBLE_PART_SIZE;
    }

    // 取两个下限的较大值，估算有余数时片数仍可能超过一万。
    part_size = std::max(min_conf_size, min_part_size);
    // 对非空对象向上取整，确保最后不足一片的数据也被发送。
    num_parts = 1 + (obj_size - 1) / part_size;
  }
  // 即使复用上传标识，也从第一片和偏移零重新发送。
  cur_part = 1;
  cur_ofs = 0;

  // 按片号串行上传，前一片成功后才进入下一轮。
  for (; (uint32_t)cur_part <= num_parts; ++cur_part) {
    ldpp_dout(tier_ctx.dpp, 20) << "cur_part = "<< cur_part << ", info.ofs = " << cur_ofs << ", info.size = " << part_size << ", obj size = " << obj_size<< ", num_parts:" << num_parts << dendl;
    // 在有序清单中为本片保留源范围和回执位置。
    rgw_lc_multipart_part_info& cur_part_info = parts[cur_part];
    cur_part_info.part_num = cur_part;
    cur_part_info.ofs = cur_ofs;
    // 尾片只传剩余字节，避免越过源对象末尾。
    cur_part_info.size = std::min(part_size, obj_size - cur_ofs);

    // 先算好下一片偏移，当前片重试仍用已保存的范围。
    cur_ofs += cur_part_info.size;

    // 将单片返回的标签直接填入合并清单。
    ret = cloud_tier_send_multipart_part(tier_ctx,
            status.upload_id,
            cur_part_info,
            &cur_part_info.etag);

    // 繁忙时保留会话交给外层重试，其他失败尝试撤销。
    if (ret == -EBUSY) return ret;
    if (ret < 0) {
      ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to send multipart part of obj=" << tier_ctx.obj << ", sync via multipart upload, upload_id=" << status.upload_id << " part number " << cur_part << " (error: " << cpp_strerror(-ret) << ")" << dendl;
      // 清理结果不替换本片的失败码。
      cloud_tier_abort_multipart_upload(tier_ctx, dest_obj, status_obj, status.upload_id);
      return ret;
    }

  }

  // 所有片均有回执后才请求远端合并。
  ret = cloud_tier_complete_multipart(tier_ctx.dpp, tier_ctx.conn, dest_obj, status.upload_id, parts, tier_ctx.y);
  // 合并繁忙时也保留状态，下次尝试先重新检查目标对象。
  if (ret == -EBUSY) return ret;
  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to complete multipart upload of obj=" << tier_ctx.obj << " (error: " << cpp_strerror(-ret) << ")" << dendl;
    // 其他合并错误走尽力撤销路径，再返回合并错误。
    cloud_tier_abort_multipart_upload(tier_ctx, dest_obj, status_obj, status.upload_id);
    return ret;
  }

  /* remove status obj */
  // 确认合并后删除本地会话记录，不再向远端发撤销请求。
  ret = delete_upload_status(tier_ctx.dpp, tier_ctx.driver, &status_obj, tier_ctx.y);
  // 删除失败仅记录，远端合并成功仍向上报告成功。
  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to abort multipart upload obj=" << tier_ctx.obj << " upload_id=" << status.upload_id << " part number " << cur_part << " (" << cpp_strerror(-ret) << ")" << dendl;
    // ignore error, best effort 
  }
  return 0;
}

/* Check if object has already been transitioned */
// 通过目标对象头判断是否已有匹配的迁移副本。
static int cloud_tier_check_object(RGWLCCloudTierCtx& tier_ctx, bool& already_tiered) {
  int ret;
  std::map<std::string, std::string> headers;
  std::string etag;
  uint64_t accounted_size;
  rgw::sal::Attrs attrs;

  /* Fetch Head object */
  // 只探测元数据，避免为查重下载整个对象。
  ret = rgw_cloud_tier_get_object(tier_ctx, true, headers, nullptr, etag, accounted_size, attrs, nullptr);

  // 探测失败不修改调用方预置的查重结论。
  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to fetch HEAD from cloud for obj=" << tier_ctx.obj << " , ret = " << ret << dendl;
    return ret;
  }

  // 以源修改时间标记判断是否跳过，未校验内容或持有跨区域锁。
  already_tiered = is_already_tiered(tier_ctx.dpp, headers, tier_ctx.o.meta.mtime);

  if (already_tiered) {
    ldpp_dout(tier_ctx.dpp, 20) << "is_already_tiered true" << dendl;
  } else {
    ldpp_dout(tier_ctx.dpp, 20) << "is_already_tiered false..going with out_crf writing" << dendl;
  }

  return ret;
}

// 探测目标桶，统一两种桶不存在的错误表示。
static int cloud_tier_bucket_exists(RGWLCCloudTierCtx& tier_ctx)
{
  bufferlist out_bl;
  string resource = tier_ctx.target_bucket_name;

  // 直接对桶资源发 HEAD，避免对已有桶重复建桶。
  int ret = tier_ctx.conn.send_resource(tier_ctx.dpp, "HEAD", resource,
                                        nullptr, nullptr, out_bl, nullptr,
                                        nullptr, tier_ctx.y);
  // 只有明确不存在才允许进入建桶路径。
  if (ret == -ERR_NO_SUCH_BUCKET || ret == -ENOENT) {
    return -ENOENT;
  }
  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "HEAD target bucket " << resource
                               << " returned ret=" << ret << dendl;
  }
  return ret;
}

// 按区域和可选源桶标签建桶，兼容不接受标签的端点。
static int cloud_tier_create_bucket(RGWLCCloudTierCtx& tier_ctx, bool with_tags = true) {
  bufferlist out_bl;
  int ret = 0;
  pair<string, string> key(tier_ctx.storage_class, tier_ctx.target_bucket_name);
  stringstream ss;
  XMLFormatter formatter;
  bufferlist bl;

  // 仅在确有建桶参数时生成配置文档。
  struct CreateBucketReq {
	  // 可选的目标区域约束。
	  std::optional<std::string>  lconstraint;
    // 独立目标桶可继承源桶的标签集合。
    RGWObjTagSet_S3 tags;

    // 跳过未设置的区域和空标签集合。
    void dump_xml(Formatter *f) const {
      if (lconstraint) {
        encode_xml("LocationConstraint", lconstraint, f);
      };
      if (!tags.empty()) {
        encode_xml("Tags", tags, f);
      }
    }
  } req_enc;

  // 从非空响应中识别可接受的桶已存在错误。
  struct CreateBucketResult {
    // 保存端点返回的建桶业务错误码。
    std::string code;

    // 提取错误码以判断并发建桶的结果。
    void decode_xml(XMLObj *obj) {
      RGWXMLDecoder::decode_xml("Code", code, obj);
    }
  } result;

  ldpp_dout(tier_ctx.dpp, 30) << "Cloud_tier_ctx: creating bucket:" << tier_ctx.target_bucket_name << dendl;
  string resource = tier_ctx.target_bucket_name;

  // 非空区域才写入请求，空值交给端点默认行为。
  if (!tier_ctx.location_constraint.empty()) {
    req_enc.lconstraint = tier_ctx.location_constraint;
  }
  // 只有按源桶分配目标且允许带标签时才读取源桶属性。
  if (with_tags && tier_ctx.target_by_bucket) {
    auto& attrs = tier_ctx.obj->get_bucket()->get_attrs();
    // 找到标签属性后按桶标签格式解码。
    if (auto i = attrs.find(RGW_ATTR_TAGS); i != attrs.end()) {
      // 解码失败时清空可能部分填充的集合，继续建桶。
      if (decode_bl(i->second, req_enc.tags) < 0) {
        ldpp_dout(tier_ctx.dpp, 0) << "WARNING: failed to decode TagSet, "
                                      "creating target bucket without tags" << dendl;
        req_enc.tags.clear();
      }
    }
  }

  // 无区域也无标签时保留空请求体。
  if (req_enc.lconstraint || !req_enc.tags.empty()) {
    encode_xml("CreateBucketConfiguration", req_enc, &formatter);

    formatter.flush(ss);
    bl.append(ss.str());
  }

  // 对目标桶发 PUT，保留响应体供后续判断。
  ret = tier_ctx.conn.send_resource(tier_ctx.dpp, "PUT", resource, nullptr, nullptr,
                                    out_bl, &bl, nullptr, tier_ctx.y);

  /*
   * Transient remote errors (503 -> -EBUSY, 500 -> -ERR_INTERNAL_ERROR) are
   * retried by the caller's retry_on_transient_error wrapper, so surface them
   * as-is rather than flattening to -EIO.
   */
  // 两种瞬时错误优先交给外层重试，保留原有标签策略。
  if (ret == -EBUSY || ret == -ERR_INTERNAL_ERROR) {
    return ret;
  }
  // tags are best effort
  // 带标签失败时去掉标签再试一次，递归调用不会再次带标签。
  if (ret < 0 && !req_enc.tags.empty()) {
    ldpp_dout(tier_ctx.dpp, 0) << "WARNING: creating target bucket " << tier_ctx.target_bucket_name
                               << " with tags returned ret=" << ret << ", retrying without tags" << dendl;
    return cloud_tier_create_bucket(tier_ctx, false);
  }
  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "create target bucket : " << tier_ctx.target_bucket_name << " returned ret:" << ret << dendl;
  }
  // 非空响应按错误文档解析，空响应直接沿用发送结果。
  if (out_bl.length() > 0) {
    RGWXMLDecoder::XMLParser parser;
    // 无法初始化解析器时不能确认桶已存在。
    if (!parser.init()) {
      ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to initialize xml parser for parsing create_bucket response from server" << dendl;
      return -EIO;
    }

    // 无效 XML 无法证明建桶成功。
    if (!parser.parse(out_bl.c_str(), out_bl.length(), 1)) {
      string str(out_bl.c_str(), out_bl.length());
      ldpp_dout(tier_ctx.dpp, 5) << "ERROR: failed to parse xml createbucket: " << str << dendl;
      return -EIO;
    }

    try {
      // 解码要求存在错误根节点，格式不符时返回读写错误。
      RGWXMLDecoder::decode_xml("Error", result, &parser, true);
    } catch (RGWXMLDecoder::err& err) {
      string str(out_bl.c_str(), out_bl.length());
      ldpp_dout(tier_ctx.dpp, 5) << "ERROR: unexpected xml: " << str << dendl;
      return -EIO;
    }

    // 两种已存在响应均按成功处理，此处不再核实桶归属。
    if (result.code != "BucketAlreadyOwnedByYou" && result.code != "BucketAlreadyExists") {
      ldpp_dout(tier_ctx.dpp, 0) << "ERROR: Creating target bucket failed with error: " << result.code << dendl;
      // 其他业务错误优先保留发送错误，否则转成输入输出错误。
      return (ret < 0) ? ret : -EIO;
    }
    // benign "already owned/exists" response
    return 0;
  }

  // no response body: propagate any transport error instead of masking as success
  return ret;
}

// 一次迁移依次确认桶、查重并按对象大小选择上传方式。
static int do_cloud_tier_transfer_object(RGWLCCloudTierCtx& tier_ctx, std::set<std::string>& cloud_targets) {
  int ret = 0;

  // check if target bucket is in local cache
  // 工作线程按目标桶名缓存已确认的桶，跨尝试复用。
  auto it = cloud_targets.find(tier_ctx.target_bucket_name);
  tier_ctx.target_bucket_created = (it != cloud_targets.end());

  // 缓存未命中才访问远端桶资源。
  if (!tier_ctx.target_bucket_created) {
    // not in cache; check if bucket exists on remote
    // 先探测再建桶，桶探测失败会阻止本轮对象上传。
    ret = cloud_tier_bucket_exists(tier_ctx);
    if (ret == -EBUSY) return ret;
    // 仅明确缺桶时才创建，其他负值原样上报。
    if (ret == -ENOENT) {
      ret = cloud_tier_create_bucket(tier_ctx);
      if (ret == -EBUSY) return ret;
      // 建桶失败不能把桶名放入可用集合。
      if (ret < 0) {
        ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to create target bucket on the cloud endpoint ret=" << ret << dendl;
        return ret;
      }
    } else if (ret < 0) {
      ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to check target bucket on the cloud endpoint ret=" << ret << dendl;
      return ret;
    }
    // 桶确认可用即可缓存，无需等本次对象上传成功。
    tier_ctx.target_bucket_created = true;
    cloud_targets.insert(tier_ctx.target_bucket_name);
  }

  /* Since multiple zones may try to transition the same object to the cloud,
   * verify if the object is already transitioned. And since its just a best
   * effort, do not bail out in case of any errors.
   */
  // 查重默认未命中，多个区域仍可能同时通过检查。
  bool already_tiered = false;
  // 即使桶已缓存，每个对象也要单独检查源时间标记。
  ret = cloud_tier_check_object(tier_ctx, already_tiered);

  // 对象探测只对繁忙提前返回，其余错误记录后继续上传。
  if (ret == -EBUSY) return ret;
  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to check object on the cloud endpoint ret=" << ret << dendl;
  }

  // 已匹配时直接返回成功，不重新上传或推断原上传方式。
  if (already_tiered) {
    ldpp_dout(tier_ctx.dpp, 20) << "Object (" << tier_ctx.o.key << ") is already tiered" << dendl;
    return 0;
  }

  uint64_t size = tier_ctx.o.meta.size;
  uint64_t multipart_sync_threshold = tier_ctx.multipart_sync_threshold;

  // 实际分片门槛至少为 5 MiB。
  if (multipart_sync_threshold < MULTIPART_MIN_POSSIBLE_PART_SIZE) {
    multipart_sync_threshold = MULTIPART_MIN_POSSIBLE_PART_SIZE;
  }

  // 严格小于门槛走整对象上传，相等时已经走分片。
  if (size < multipart_sync_threshold) {
    ret = cloud_tier_plain_transfer(tier_ctx);
  } else {
    // 记录本次选用的上传模式，供上层写回本地云对象信息。
    tier_ctx.is_multipart_upload = true;
    ret = cloud_tier_multipart_transfer(tier_ctx);
  } 

  if (ret < 0) {
    ldpp_dout(tier_ctx.dpp, 0) << "ERROR: failed to transition object ret=" << ret << dendl;
  }

  return ret;
}

// 外层退避重跑整个迁移决策，复用桶集合并重新探测对象。
int rgw_cloud_tier_transfer_object(RGWLCCloudTierCtx& tier_ctx, std::set<std::string>& cloud_targets) {
  return retry_on_transient_error(tier_ctx.y, tier_ctx.dpp, tier_ctx.cct, __func__,
      [&]() { return do_cloud_tier_transfer_object(tier_ctx, cloud_targets); });
}
