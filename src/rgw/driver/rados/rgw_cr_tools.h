// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_cr_rados.h"
#include "rgw_tools.h"
#include "rgw_lc.h"

#include "services/svc_bucket_sync.h"

// 创建协程和排队的请求各自保存参数副本，工作线程据此组装用户管理操作。
struct rgw_user_create_params {
  // 用户标识包含租户，供管理层定位待创建的用户。
  rgw_user user;
  // 新用户的显示名，空串不会标记为已指定。
  std::string display_name;
  // 管理操作会接收此邮箱值，包括空串。
  std::string email;
  // 调用方提供的访问密钥标识，留空时可由管理层生成。
  std::string access_key;
  // 与访问标识配对的密钥内容，可单独留空请求生成。
  std::string secret_key;
  // 空串保留管理层的类型选择，非空时仅精确匹配 swift 才选择 Swift。
  std::string key_type; /* "swift" or "s3" */
  // 非空时交给用户管理层解析的管理权限字符串。
  std::string caps;

  // 默认只请求补齐缺少的密钥部分，关闭后仍可传入已有密钥。
  bool generate_key{true};
  // 决定新用户是否从创建时起就处于停用状态。
  bool suspended{false};
  // 以桶为单位，未指定才读取集群默认值，显式零值会保留。
  std::optional<int32_t> max_buckets;
  // 写入用户的系统身份标志，与管理权限列表分别设置。
  bool system{false};
  // 传给管理操作的排他标志，底层新用户写入另按 overwrite_new_user 决定能否覆盖。
  bool exclusive{false};
  // 控制本层是否显式填入默认配额，关闭后用户管理层仍可套用默认值。
  bool apply_quota{true};
};

// 创建请求只回传完成状态，调用方无法从该协程取回生成的密钥。
using RGWUserCreateCR = RGWSimpleWriteOnlyAsyncCR<rgw_user_create_params>;

// 按用户标识查询，调用方无需准备邮箱或访问密钥。
struct rgw_get_user_info_params {
  // 用户控制器用这个完整标识读取用户元数据。
  rgw_user user;
};

// 调用方提供共享的用户信息对象，等协程成功完成后再读取。
using RGWGetUserInfoCR = RGWSimpleAsyncCR<rgw_get_user_info_params, RGWUserInfo>;

// 按桶入口查当前实例，参数中不固定历史实例编号。
struct rgw_get_bucket_info_params {
  // 租户限定桶名的查找范围。
  std::string tenant;
  // 与租户一起组成桶入口键，供日志裁剪流程核对当前实例。
  std::string bucket_name;
};

// 请求与调用方共享结果容器，桶句柄本身仍由容器独占。
struct rgw_get_bucket_info_result {
  // 驱动先分配句柄再加载元数据，指针非空不能代替成功状态。
  std::unique_ptr<rgw::sal::Bucket> bucket;
};

// 元数据主区通过该协程在本地解析桶名，恢复后再从桶句柄读取实例编号。
using RGWGetBucketInfoCR = RGWSimpleAsyncCR<rgw_get_bucket_info_params, rgw_get_bucket_info_result>;


// 将目标桶与本次要写入的生命周期规则一起交给异步请求。
struct rgw_bucket_lifecycle_config_params {
  // 请求只复制裸指针，调用方须让桶存活到工作线程用完它。
  rgw::sal::Bucket* bucket;
  // 随请求复制的桶属性，生命周期服务在其副本中替换规则属性。
  rgw::sal::Attrs bucket_attrs;
  // 服务将这份规则编码到桶属性中，随后登记生命周期任务。
  RGWLifecycleConfiguration config;
};

// 只请求保存配置和登记桶，完成时不等待后台扫描或删除对象。
using RGWBucketLifecycleConfigCR = RGWSimpleWriteOnlyAsyncCR<rgw_bucket_lifecycle_config_params>;

// 数据同步与桶索引日志裁剪共用这组策略查询条件。
struct rgw_bucket_get_sync_policy_params {
  // 省略区域时采用本地区域的同步策略。
  std::optional<rgw_zone_id> zone;
  // 省略桶时只查区域策略，指定桶但未给实例编号时先解析桶入口。
  std::optional<rgw_bucket> bucket;
};

// 共享结果将策略处理器从工作线程交给等待中的协程。
struct rgw_bucket_get_sync_policy_result {
  // 仅查区域时，未知远端区域可能得到空引用，即使查询返回零。
  RGWBucketSyncPolicyHandlerRef policy_handler;
};

// 请求负责查询策略，桶实例缺失时是否补同步元数据由上层协程决定。
using RGWBucketGetSyncPolicyHandlerCR = RGWSimpleAsyncCR<rgw_bucket_get_sync_policy_params, rgw_bucket_get_sync_policy_result>;

