// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <functional>

#include "rgw_lc.h"
#include "rgw_rest_conn.h"
#include "rgw_rados.h"
#include "rgw_zone.h"
#include "rgw_sal_rados.h"
#include "rgw_cr_rest.h"

// 默认分片长度以字节表示，实际迁移从分层配置读取片长。
#define DEFAULT_MULTIPART_SYNC_PART_SIZE (32 * 1024 * 1024)
// 非尾片下限为 5 MiB，同时用作分片上传门槛的下限。
#define MULTIPART_MIN_POSSIBLE_PART_SIZE (5 * 1024 * 1024)
// 配置片长最多按 5 GiB 参与计算，使用宽整数避免乘法溢出。
#define MULTIPART_MAX_POSSIBLE_PART_SIZE (5ULL * 1024 * 1024 * 1024)

// 一次迁移或恢复借用调用方的源对象和远端连接，重试沿用同一上下文。
struct RGWLCCloudTierCtx {
  // 从网关配置读取尝试次数和毫秒退避参数。
  CephContext *cct;
  // 让远端请求和本地读写沿用发起任务的日志前缀。
  const DoutPrefixProvider *dpp;

  /* Source */
  // 桶索引条目提供预期修改时间、版本状态和分片总字节数。
  rgw_bucket_dir_entry& o;
  // 通过本地驱动访问区域日志池中的上传状态。
  rgw::sal::Driver *driver;
  // 共享目标桶时用源桶名区分对象，回写时沿用桶放置规则。
  RGWBucketInfo& bucket_info;
  // 本地云分层存储类，临时恢复时保留供再次转回云端。
  std::string storage_class;
  // 恢复数据在本地使用的放置存储类。
  std::string restore_storage_class;
  // 临时恢复时保存的云层类型，供后续识别原分层。
  std::string tier_type;

  // 从此对象取得源键、读取操作和桶标签。
  rgw::sal::Object *obj;

  /* Remote */
  // 调用方按目标端点和凭据建立的连接，必须覆盖所有请求。
  RGWRESTConn& conn;
  // 非空时随建桶请求指定区域。
  std::string location_constraint;
  // 已按分层命名规则展开的远端桶名，也是工作线程缓存键。
  std::string target_bucket_name;
  // 写入远端对象的存储类，空值在组装请求时转为 STANDARD。
  std::string target_storage_class;

  // 以源授权主体为键，指定目标身份类型和标识。
  std::map<std::string, RGWTierACLMapping> acl_mappings;
  // 配置的最小片长以字节计，迁移前由调用方填入。
  uint64_t multipart_min_part_size;
  // 对象字节数达到修正后的阈值即走分片上传。
  uint64_t multipart_sync_threshold;

  // 选中分片路径时置位，供上层写本地云对象记录。
  bool is_multipart_upload{false};
  // 每次尝试先按工作线程缓存重算，桶可用后置真。
  bool target_bucket_created{true};
  // 按桶分配目标时，远端键省去源桶名前缀。
  bool target_by_bucket{false};
  // 开启时当前版本也尝试在目标键后追加有效版本号。
  bool retain_current_version{false};

  // 有协程上下文时退避可让出执行线程。
  optional_yield y;

  // 构造时复制目标名称并绑定借用对象，分片参数由迁移入口另填。
  RGWLCCloudTierCtx(CephContext* _cct, const DoutPrefixProvider *_dpp,
      rgw_bucket_dir_entry& _o, rgw::sal::Driver *_driver,
      RGWBucketInfo &_binfo, rgw::sal::Object *_obj,
      RGWRESTConn& _conn, std::string& _bucket,
      std::string& _storage_class, bool _target_by_bucket,
      optional_yield _y) :
    cct(_cct), dpp(_dpp), o(_o), driver(_driver), bucket_info(_binfo),
    obj(_obj), conn(_conn), target_bucket_name(_bucket),
    target_storage_class(_storage_class),
    target_by_bucket(_target_by_bucket), y(_y) {}
};

/* Transition object to cloud endpoint */
// 复用工作线程已确认的目标桶集合，成功后由调用方决定本地对象去留。
int rgw_cloud_tier_transfer_object(RGWLCCloudTierCtx& tier_ctx, std::set<std::string>& cloud_targets);

// 指定 head 时只取响应头，下载时由调用方的接收回调消费正文。
int rgw_cloud_tier_get_object(RGWLCCloudTierCtx& tier_ctx, bool head,
                         std::map<std::string, std::string>& headers,
                         real_time* pset_mtime, std::string& etag,
                         uint64_t& accounted_size, rgw::sal::Attrs& attrs,
                         void* cb);
// 返回零仍需检查 in_progress，解冻未完成时没有下载正文。
int rgw_cloud_tier_restore_object(RGWLCCloudTierCtx& tier_ctx,
                         std::map<std::string, std::string>& headers,
                         real_time* pset_mtime, std::string& etag,
                         uint64_t& accounted_size, rgw::sal::Attrs& attrs,
                  	 std::optional<uint64_t> days,
                         RGWZoneGroupTierS3Glacier& glacier_params,
			 bool& in_progress,
                         void* cb);

// 向归档端点提出解冻请求，已在解冻也视为受理。
int cloud_tier_restore(const DoutPrefixProvider *dpp,
                       RGWRESTConn& dest_conn, const rgw_obj& dest_obj,
                       std::optional<uint64_t> days,
                       RGWZoneGroupTierS3Glacier& glacier_params,
                       optional_yield y);

// 仅在恢复响应头明确标出仍在进行时返回真。
bool is_restore_in_progress(const DoutPrefixProvider *dpp,
                            std::map<std::string, std::string>& headers);

// 对繁忙和内部错误限次重调整个操作，调用方须考虑上轮已产生的副作用。
int retry_on_transient_error(optional_yield y, const DoutPrefixProvider *dpp, CephContext *cct,
                  const char *op_name, std::function<int()> op);
