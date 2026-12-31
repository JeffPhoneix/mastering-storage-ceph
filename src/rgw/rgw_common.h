// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 * Copyright (C) 2015 Yehuda Sadeh <yehuda@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once

#include <array>
#include <cstdint>
#include <iterator>
#include <ranges>
#include <string_view>
#include <unordered_map>

#include <fmt/format.h>

#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>

#include "include/neorados/RADOS.hpp"

#include "common/ceph_crypto.h"
#include "common/random_string.h"
#include "common/tracer.h"
#include "common/versioned_variant.h"
#include "rgw_acl.h"
#include "rgw_bucket_layout.h"
#include "rgw_cors.h"
#include "rgw_basic_types.h"
#include "rgw_iam_policy.h"
#include "rgw_quota_types.h"
#include "rgw_string.h"
#include "common/async/yield_context.h"
#include "rgw_website.h"
#include "rgw_object_lock.h"
#include "rgw_object_ownership.h"
#include "rgw_tag.h"
#include "rgw_op_type.h"
#include "rgw_sync_policy.h"
#include "cls/version/cls_version_types.h"
#include "cls/user/cls_user_types.h"
#include "cls/rgw/cls_rgw_types.h"
#include "include/rados/librados.hpp"
#include "rgw_public_access.h"
#include "rgw_sal_fwd.h"

namespace ceph {
  class Formatter;
}

namespace rgw::sal {
  using Attrs = std::map<std::string, ceph::buffer::list>;
}

namespace rgw::lua {
  class Background;
}

struct RGWProcessEnv;

using ceph::crypto::MD5;

// 网关持久化属性共用此前缀，协议头需先映射到对应属性名。
#define RGW_ATTR_PREFIX  "user.rgw."
#define RGW_ATTR_S3VECTOR_STORAGE RGW_ATTR_PREFIX "s3vector-storage"

// 内部转发时环境键与线上头名使用不同分隔符。
#define RGW_HTTP_RGWX_ATTR_PREFIX "RGWX_ATTR_"
#define RGW_HTTP_RGWX_ATTR_PREFIX_OUT "Rgwx-Attr-"

// 扩展头统一到小写前缀，用户元数据再带一层分类。
#define RGW_AMZ_PREFIX "x-amz-"
#define RGW_AMZ_META_PREFIX RGW_AMZ_PREFIX "meta-"
#define RGW_AMZ_WEBSITE_REDIRECT_LOCATION RGW_AMZ_PREFIX "website-redirect-location"
#define RGW_AMZ_TAG_COUNT RGW_AMZ_PREFIX "tagging-count"

// 查询解析先隔离此前缀的参数，系统请求可显式开放。
#define RGW_SYS_PARAM_PREFIX "rgwx-"

// 权限表、限流和生命周期配置分别存放，读取时按属性键区分。
#define RGW_ATTR_ACL		RGW_ATTR_PREFIX "acl"
#define RGW_ATTR_RATELIMIT	RGW_ATTR_PREFIX "ratelimit"
#define RGW_ATTR_LC		RGW_ATTR_PREFIX "lc"
#define RGW_ATTR_CORS		RGW_ATTR_PREFIX "cors"
// 实体标签与校验和各有独立字段，不能互相替代。
#define RGW_ATTR_ETAG RGW_ATTR_PREFIX "etag"
#define RGW_ATTR_CKSUM          RGW_ATTR_PREFIX "cksum"
#define RGW_ATTR_BLAKE3         RGW_ATTR_PREFIX "blake3"
#define RGW_ATTR_BUCKETS	RGW_ATTR_PREFIX "buckets"
// 用户元数据键保留协议前缀，常规内容头各用固定属性。
#define RGW_ATTR_META_PREFIX	RGW_ATTR_PREFIX RGW_AMZ_META_PREFIX
#define RGW_ATTR_CONTENT_TYPE	RGW_ATTR_PREFIX "content_type"
#define RGW_ATTR_CACHE_CONTROL	RGW_ATTR_PREFIX "cache_control"
#define RGW_ATTR_CONTENT_DISP	RGW_ATTR_PREFIX "content_disposition"
#define RGW_ATTR_CONTENT_ENC	RGW_ATTR_PREFIX "content_encoding"
#define RGW_ATTR_CONTENT_LANG	RGW_ATTR_PREFIX "content_language"
#define RGW_ATTR_EXPIRES	RGW_ATTR_PREFIX "expires"
// 计划删除时间与客户端缓存的过期时间分开存储。
#define RGW_ATTR_DELETE_AT 	RGW_ATTR_PREFIX "delete_at"
#define RGW_ATTR_ID_TAG    	RGW_ATTR_PREFIX "idtag"
#define RGW_ATTR_TAIL_TAG    	RGW_ATTR_PREFIX "tail_tag"
#define RGW_ATTR_SHADOW_OBJ    	RGW_ATTR_PREFIX "shadow_name"
// 对象布局清单、用户清单和共享清单由不同键区分。
#define RGW_ATTR_MANIFEST    	RGW_ATTR_PREFIX "manifest"
#define RGW_ATTR_USER_MANIFEST  RGW_ATTR_PREFIX "user_manifest"
#define RGW_ATTR_SHARE_MANIFEST RGW_ATTR_PREFIX "shared_manifest"
#define RGW_ATTR_AMZ_WEBSITE_REDIRECT_LOCATION	RGW_ATTR_PREFIX RGW_AMZ_WEBSITE_REDIRECT_LOCATION
#define RGW_ATTR_SLO_MANIFEST   RGW_ATTR_PREFIX "slo_manifest"
/* Information whether an object is SLO or not must be exposed to
 * user through custom HTTP header named X-Static-Large-Object. */
// 静态大对象的外部标志独立于内部清单内容。
#define RGW_ATTR_SLO_UINDICATOR RGW_ATTR_META_PREFIX "static-large-object"
#define RGW_ATTR_X_ROBOTS_TAG	RGW_ATTR_PREFIX "x-robots-tag"
#define RGW_ATTR_STORAGE_CLASS  RGW_ATTR_PREFIX "storage_class"
#define RGW_ATTR_BUCKET_LOGGING RGW_ATTR_PREFIX "logging"
#define RGW_ATTR_BUCKET_LOGGING_MTIME RGW_ATTR_PREFIX "logging-mtime"
#define RGW_ATTR_BUCKET_LOGGING_SOURCES RGW_ATTR_PREFIX "logging-sources"
#define RGW_ATTR_ARCHIVE_INSTANCE_MTIME RGW_ATTR_PREFIX "zone.archive.instance.mtime"

/* S3 Object Lock*/
// 桶对象锁配置、对象保留截止条件和法律保留分别存储。
#define RGW_ATTR_OBJECT_LOCK        RGW_ATTR_PREFIX "object-lock"
#define RGW_ATTR_OBJECT_RETENTION   RGW_ATTR_PREFIX "object-retention"
#define RGW_ATTR_OBJECT_LEGAL_HOLD  RGW_ATTR_PREFIX "object-legal-hold"

// S3 Object Ownership
// 桶所有权模式决定对象授权表是否参与判断。
#define RGW_ATTR_OWNERSHIP_CONTROLS RGW_ATTR_PREFIX "ownership-controls"

// 同步用的来源区域和版本与对象标签分开保存。
#define RGW_ATTR_PG_VER 	RGW_ATTR_PREFIX "pg_ver"
#define RGW_ATTR_SOURCE_ZONE    RGW_ATTR_PREFIX "source_zone"
#define RGW_ATTR_TAGS           RGW_ATTR_PREFIX RGW_AMZ_PREFIX "tagging"

// 云分层对象的恢复状态、有效期和转换时间分别记录。
#define RGW_ATTR_CLOUDTIER_STORAGE_CLASS  RGW_ATTR_PREFIX "cloudtier_storage_class"
#define RGW_ATTR_RESTORE_STATUS   RGW_ATTR_PREFIX "restore-status"
#define RGW_ATTR_RESTORE_TYPE   RGW_ATTR_PREFIX "restore-type"
#define RGW_ATTR_RESTORE_TIME   RGW_ATTR_PREFIX "restored-at"
#define RGW_ATTR_RESTORE_EXPIRY_DATE   RGW_ATTR_PREFIX "restore-expiry-date"
#define RGW_ATTR_TRANSITION_TIME RGW_ATTR_PREFIX "transition-at"
#define RGW_ATTR_RESTORE_VERSIONED_EPOCH RGW_ATTR_PREFIX "restore-versioned-epoch"

// 两个临时地址密钥槽允许按编号选择凭据。
#define RGW_ATTR_TEMPURL_KEY1   RGW_ATTR_META_PREFIX "temp-url-key"
#define RGW_ATTR_TEMPURL_KEY2   RGW_ATTR_META_PREFIX "temp-url-key-2"

/* Account/container quota of the Swift API. */
// Swift 分别限制对象数量和总字节数。
#define RGW_ATTR_QUOTA_NOBJS    RGW_ATTR_META_PREFIX "quota-count"
#define RGW_ATTR_QUOTA_MSIZE    RGW_ATTR_META_PREFIX "quota-bytes"

/* Static Web Site of Swift API. */
#define RGW_ATTR_WEB_INDEX      RGW_ATTR_META_PREFIX "web-index"
#define RGW_ATTR_WEB_ERROR      RGW_ATTR_META_PREFIX "web-error"
#define RGW_ATTR_WEB_LISTINGS   RGW_ATTR_META_PREFIX "web-listings"
#define RGW_ATTR_WEB_LIST_CSS   RGW_ATTR_META_PREFIX "web-listings-css"
#define RGW_ATTR_SUBDIR_MARKER  RGW_ATTR_META_PREFIX "web-directory-type"

// 逻辑对象头的目标、版本、标识和待完成记录共用独立前缀。
#define RGW_ATTR_OLH_PREFIX     RGW_ATTR_PREFIX "olh."

#define RGW_ATTR_OLH_INFO       RGW_ATTR_OLH_PREFIX "info"
#define RGW_ATTR_OLH_VER        RGW_ATTR_OLH_PREFIX "ver"
#define RGW_ATTR_OLH_ID_TAG     RGW_ATTR_OLH_PREFIX "idtag"
#define RGW_ATTR_OLH_PENDING_PREFIX RGW_ATTR_OLH_PREFIX "pending."

// 压缩描述与追加写分段序号各自持久化。
#define RGW_ATTR_COMPRESSION    RGW_ATTR_PREFIX "compression"
#define RGW_ATTR_TORRENT        RGW_ATTR_PREFIX "torrent"

#define RGW_ATTR_APPEND_PART_NUM    RGW_ATTR_PREFIX "append_part_num"

/* Attrs to store cloudtier config information. These are used internally
 * for the replication of cloudtiered objects but not stored as xattrs in
 * the head object. */
#define RGW_ATTR_CLOUD_TIER_TYPE    RGW_ATTR_PREFIX "cloud_tier_type"
#define RGW_ATTR_CLOUD_TIER_CONFIG    RGW_ATTR_PREFIX "cloud_tier_config"

// 复制状态与来源轨迹、时间各自占用属性。
#define RGW_ATTR_OBJ_REPLICATION_STATUS RGW_ATTR_PREFIX "amz-replication-status"
#define RGW_ATTR_OBJ_REPLICATION_TRACE RGW_ATTR_PREFIX "replication-trace"
#define RGW_ATTR_OBJ_REPLICATION_TIMESTAMP RGW_ATTR_PREFIX "replicated-at"

/* IAM Policy */
// 桶资源策略、用户策略和托管策略使用不同键，公开访问限制独立生效。
#define RGW_ATTR_IAM_POLICY                    RGW_ATTR_PREFIX "iam-policy"
#define RGW_ATTR_USER_POLICY                   RGW_ATTR_PREFIX "user-policy"
#define RGW_ATTR_MANAGED_POLICY                RGW_ATTR_PREFIX "managed-policy"
#define RGW_ATTR_PUBLIC_ACCESS                 RGW_ATTR_PREFIX "public-access"
#define RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS RGW_ATTR_PREFIX "iam-policy-remove-self-access"

/* RGW File Attributes */
#define RGW_ATTR_UNIX_KEY1      RGW_ATTR_PREFIX "unix-key1"
#define RGW_ATTR_UNIX1          RGW_ATTR_PREFIX "unix1"

// 加密模式和密钥标识归入独立属性前缀。
#define RGW_ATTR_CRYPT_PREFIX   RGW_ATTR_PREFIX "crypt."
#define RGW_ATTR_CRYPT_MODE     RGW_ATTR_CRYPT_PREFIX "mode"
#define RGW_ATTR_CRYPT_KEYMD5   RGW_ATTR_CRYPT_PREFIX "keymd5"
#define RGW_ATTR_CRYPT_KEYID    RGW_ATTR_CRYPT_PREFIX "keyid"
#define RGW_ATTR_CRYPT_KEYSEL   RGW_ATTR_CRYPT_PREFIX "keysel"
#define RGW_ATTR_CRYPT_CONTEXT  RGW_ATTR_CRYPT_PREFIX "context"
#define RGW_ATTR_CRYPT_DATAKEY  RGW_ATTR_CRYPT_PREFIX "datakey"
// 分段加密另存各段长度和编号，原始大小独立记录。
#define RGW_ATTR_CRYPT_PARTS    RGW_ATTR_CRYPT_PREFIX "part-lengths"
#define RGW_ATTR_CRYPT_PART_NUMS RGW_ATTR_CRYPT_PREFIX "part-numbers"
#define RGW_ATTR_CRYPT_PART_SALT  RGW_ATTR_CRYPT_PREFIX "part-salt"
#define RGW_ATTR_CRYPT_SALT     RGW_ATTR_CRYPT_PREFIX "salt"
#define RGW_ATTR_CRYPT_ORIGINAL_SIZE RGW_ATTR_CRYPT_PREFIX "original-size"
#define RGW_ATTR_CRYPT_PREFETCH_ALIGN RGW_ATTR_CRYPT_PREFIX "prefetch-align"

/* SSE-S3 Encryption Attributes */
// 桶默认加密策略与密钥标识共用桶级前缀。
#define RGW_ATTR_BUCKET_ENCRYPTION_PREFIX RGW_ATTR_PREFIX "sse-s3."
#define RGW_ATTR_BUCKET_ENCRYPTION_POLICY RGW_ATTR_BUCKET_ENCRYPTION_PREFIX "policy"
#define RGW_ATTR_BUCKET_ENCRYPTION_KEY_ID RGW_ATTR_BUCKET_ENCRYPTION_PREFIX "key-id"

#define RGW_ATTR_TRACE RGW_ATTR_PREFIX "trace"

#define RGW_ATTR_BUCKET_NOTIFICATION RGW_ATTR_PREFIX "bucket-notification"

#define RGW_ATTR_INTERNAL_MTIME RGW_ATTR_PREFIX "rgw-internal-mtime"

// 响应格式同时影响媒体类型和错误正文的节点组织。
enum class RGWFormat : int8_t {
  BAD_FORMAT = -1,
  PLAIN = 0,
  XML,
  JSON,
  HTML,
};

// 将已选格式映射到响应头使用的媒体类型。
static inline const char* to_mime_type(const RGWFormat f)
{
  switch (f) {
  case RGWFormat::XML:
    return "application/xml";
    break;
  case RGWFormat::JSON:
    return "application/json";
    break;
  case RGWFormat::HTML:
    return "text/html";
    break;
  case RGWFormat::PLAIN:
    return "text/plain";
    break;
  // 未知枚举没有默认的协议媒体类型。
  default:
    return "invalid format";
  }
}

// 管理接口的读写能力可以按位组合。
#define RGW_CAP_READ            0x1
#define RGW_CAP_WRITE           0x2
#define RGW_CAP_ALL             (RGW_CAP_READ | RGW_CAP_WRITE)

// 同一请求可叠加协议标志，错误映射按实现规定的顺序选择。
#define RGW_REST_SWIFT          0x1
#define RGW_REST_SWIFT_AUTH     0x2
#define RGW_REST_S3             0x4
#define RGW_REST_WEBSITE     0x8
#define RGW_REST_STS            0x10
#define RGW_REST_IAM            0x20
#define RGW_REST_SNS            0x40
#define RGW_REST_S3CONTROL      0x80

// 身份管理错误外层使用对应服务版本的命名空间。
inline constexpr const char* RGW_REST_IAM_XMLNS =
    "https://iam.amazonaws.com/doc/2010-05-08/";

// 消息通知响应使用自己的版本标识。
inline constexpr const char* RGW_REST_SNS_XMLNS =
    "https://sns.amazonaws.com/doc/2010-03-31/";

// 安全令牌服务的错误包装与身份管理分开。
inline constexpr const char* RGW_REST_STS_XMLNS =
    "https://sts.amazonaws.com/doc/2011-06-15/";

#define RGW_SUSPENDED_USER_AUID (uint64_t)-2

// 操作上限将删除与写入分开，修改类操作覆盖两者。
#define RGW_OP_TYPE_READ         0x01
#define RGW_OP_TYPE_WRITE        0x02
#define RGW_OP_TYPE_DELETE       0x04

#define RGW_OP_TYPE_MODIFY       (RGW_OP_TYPE_WRITE | RGW_OP_TYPE_DELETE)
#define RGW_OP_TYPE_ALL          (RGW_OP_TYPE_READ | RGW_OP_TYPE_WRITE | RGW_OP_TYPE_DELETE)

// 新建用户及缺少该字段的旧记录共用默认桶数上限。
#define RGW_DEFAULT_MAX_BUCKETS 1000

// 配置区分原权限与完全控制，但传入 perm_state_base 的布尔形参时两者都会变成一。
#define RGW_DEFER_TO_BUCKET_ACLS_RECURSE 1
#define RGW_DEFER_TO_BUCKET_ACLS_FULL_CONTROL 2

// 这些内部状态经映射后才成为实际 HTTP 状态码。
#define STATUS_CREATED           1900
#define STATUS_ACCEPTED          1901
#define STATUS_NO_CONTENT        1902
#define STATUS_PARTIAL_CONTENT   1903
#define STATUS_REDIRECT          1904
#define STATUS_NO_APPLY          1905
#define STATUS_APPLIED           1906

// 网关专用错误以正值定义，操作失败通常返回其负值。
#define ERR_INVALID_BUCKET_NAME  2000
#define ERR_INVALID_OBJECT_NAME  2001
#define ERR_NO_SUCH_BUCKET       2002
#define ERR_METHOD_NOT_ALLOWED   2003
#define ERR_INVALID_DIGEST       2004
#define ERR_BAD_DIGEST           2005
#define ERR_UNRESOLVABLE_EMAIL   2006
#define ERR_INVALID_PART         2007
#define ERR_INVALID_PART_ORDER   2008
#define ERR_NO_SUCH_UPLOAD       2009
#define ERR_REQUEST_TIMEOUT      2010
#define ERR_LENGTH_REQUIRED      2011
#define ERR_REQUEST_TIME_SKEWED  2012
#define ERR_BUCKET_EXISTS        2013
#define ERR_BAD_URL              2014
#define ERR_PRECONDITION_FAILED  2015
#define ERR_NOT_MODIFIED         2016
#define ERR_INVALID_UTF8         2017
#define ERR_UNPROCESSABLE_ENTITY 2018
#define ERR_TOO_LARGE            2019
#define ERR_TOO_MANY_BUCKETS     2020
#define ERR_INVALID_REQUEST      2021
#define ERR_TOO_SMALL            2022
#define ERR_NOT_FOUND            2023
#define ERR_PERMANENT_REDIRECT   2024
#define ERR_LOCKED               2025
#define ERR_QUOTA_EXCEEDED       2026
#define ERR_SIGNATURE_NO_MATCH   2027
#define ERR_INVALID_ACCESS_KEY   2028
#define ERR_MALFORMED_XML        2029
#define ERR_USER_EXIST           2030
#define ERR_NOT_SLO_MANIFEST     2031
#define ERR_EMAIL_EXIST          2032
#define ERR_KEY_EXIST            2033
#define ERR_INVALID_SECRET_KEY   2034
#define ERR_INVALID_KEY_TYPE     2035
#define ERR_INVALID_CAP          2036
#define ERR_INVALID_TENANT_NAME  2037
#define ERR_WEBSITE_REDIRECT     2038
#define ERR_NO_SUCH_WEBSITE_CONFIGURATION 2039
#define ERR_AMZ_CONTENT_SHA256_MISMATCH 2040
#define ERR_NO_SUCH_LC           2041
#define ERR_NO_SUCH_USER         2042
#define ERR_NO_SUCH_SUBUSER      2043
#define ERR_MFA_REQUIRED         2044
#define ERR_NO_SUCH_CORS_CONFIGURATION 2045
#define ERR_NO_SUCH_OBJECT_LOCK_CONFIGURATION  2046
#define ERR_INVALID_RETENTION_PERIOD 2047
#define ERR_NO_SUCH_BUCKET_ENCRYPTION_CONFIGURATION 2048
#define ERR_NO_SUCH_PUBLIC_ACCESS_BLOCK_CONFIGURATION 2049
#define ERR_USER_SUSPENDED       2100
#define ERR_BUCKET_SUSPENDED     2101
#define ERR_INTERNAL_ERROR       2200
#define ERR_NOT_IMPLEMENTED      2201
#define ERR_SERVICE_UNAVAILABLE  2202
#define ERR_ROLE_EXISTS          2203
#define ERR_MALFORMED_DOC        2204
#define ERR_NO_ROLE_FOUND        2205
#define ERR_DELETE_CONFLICT      2206
#define ERR_NO_SUCH_BUCKET_POLICY  2207
#define ERR_INVALID_LOCATION_CONSTRAINT 2208
#define ERR_TAG_CONFLICT         2209
#define ERR_INVALID_TAG          2210
#define ERR_ZERO_IN_URL          2211
#define ERR_MALFORMED_ACL_ERROR  2212
#define ERR_ZONEGROUP_DEFAULT_PLACEMENT_MISCONFIGURATION 2213
#define ERR_INVALID_ENCRYPTION_ALGORITHM                 2214
#define ERR_INVALID_CORS_RULES_ERROR                     2215
#define ERR_NO_CORS_FOUND        2216
#define ERR_INVALID_WEBSITE_ROUTING_RULES_ERROR          2217
#define ERR_RATE_LIMITED         2218
#define ERR_POSITION_NOT_EQUAL_TO_LENGTH                 2219
#define ERR_OBJECT_NOT_APPENDABLE                        2220
#define ERR_INVALID_BUCKET_STATE                         2221
#define ERR_INVALID_OBJECT_STATE			 2222
#define ERR_PRESIGNED_URL_EXPIRED			 2223
#define ERR_PRESIGNED_URL_DISABLED     2224
#define ERR_AUTHORIZATION        2225 // SNS 403 AuthorizationError
#define ERR_ILLEGAL_LOCATION_CONSTRAINT_EXCEPTION 2226
#define ERR_ACLS_NOT_SUPPORTED   2227 // 400 AccessControlListNotSupported
#define ERR_INVALID_BUCKET_ACL   2228 // 400 InvalidBucketAclWithObjectOwnership
#define ERR_NO_SUCH_OWNERSHIP_CONTROLS 2229 // 404 OwnershipControlsNotFoundError

#define ERR_BUSY_RESHARDING      2300 // also in cls_rgw_types.h, don't change!
#define ERR_NO_SUCH_ENTITY       2301
#define ERR_LIMIT_EXCEEDED       2302
#define ERR_CONCURRENT_MODIFICATION 2303

// STS Errors
#define ERR_PACKED_POLICY_TOO_LARGE 2400
#define ERR_INVALID_IDENTITY_TOKEN  2401

#define ERR_NO_SUCH_TAG_SET 2402
#define ERR_ACCOUNT_EXISTS 2403

#define ERR_RESTORE_ALREADY_IN_PROGRESS 2500
#define ERR_EXPIRED_TOKEN 2501

#ifndef UINT32_MAX
#define UINT32_MAX (0xffffffffu)
#endif

// 访问句柄隐藏底层实现类型。
typedef void *RGWAccessHandle;

/* Helper class used for RGWHTTPArgs parsing */
// 临时持有解码后的一项查询内容，供参数分类使用。
class NameVal
{
   // 保存拆分前的内容以便按首个等号取值。
   const std::string str;
   // 名称允许解析器在归类前规范大小写。
   std::string name;
   // 缺等号和空值都保存为空串。
   std::string val;
 public:
    // 自持输入副本，不依赖调用者的临时串。
    explicit NameVal(const std::string& nv) : str(nv) {}

    // 返回一表示裸名称，零表示存在等号。
    int parse();

    // 借出可修改的名称供协议规范化。
    std::string& get_name() { return name; }
    // 值引用仅在当前解析对象存活时有效。
    std::string& get_val() { return val; }
};

/** Stores the XML arguments associated with the HTTP request in req_state*/
// 将原始查询串、可见参数、系统参数和签名子资源分开维护。
class RGWHTTPArgs {
  // 前者保存原串，后者为缺项查找提供稳定的空引用。
  std::string str, empty_str;
  // 普通查找只访问本表，同名参数保留最后赋入的值。
  std::map<std::string, std::string> val_map;
  // 内部参数在显式开放后仍保留独立副本。
  std::map<std::string, std::string> sys_val_map;
  // 签名子资源只收录选定名称，管理类可能省略值。
  std::map<std::string, std::string> sub_resources;
  // 记录本轮是否出现过响应头修饰参数。
  bool has_resp_modifier = false;
  // 限制管理类子资源只取首次命中的名称。
  bool admin_subresource_added = false;
 public:
  // 空构造允许请求处理器稍后再提供查询串。
  RGWHTTPArgs() = default;
  // 带原串构造时立即完成拆分和分类。
  explicit RGWHTTPArgs(const std::string& s, const DoutPrefixProvider *dpp) {
      set(s);
      parse(dpp);
  }

  /** Set the arguments; as received */
  // 更换原串时重置普通表和子资源，系统表及管理项标志未重置。
  void set(const std::string& s) {
    has_resp_modifier = false;
    val_map.clear();
    sub_resources.clear();
    str = s;
  }
  /** parse the received arguments */
  // 按原始与号分段后解码，允许没有等号的项。
  int parse(const DoutPrefixProvider *dpp);
  // 加入已解码的名称和值并同步维护分类。
  void append(const std::string& name, const std::string& val);
  // 从三张映射中删除同名项，不回写原串。
  void remove(const std::string& name);
  /** Get the value for a specific argument parameter */
  // 返回借用引用，可选输出标志区分缺项与空值。
  const std::string& get(const std::string& name, bool *exists = NULL) const;
  // 缺项返回空选项，存在时借用表内字符串。
  boost::optional<const std::string&>
  get_optional(const std::string& name) const;
  // 严格读取时非法文本报错，缺项则保持输出不变。
  int get_bool(const std::string& name, bool *val, bool *exists) const;
  // 指针名称版本同样可回传存在性。
  int get_bool(const char *name, bool *val, bool *exists) const;
  // 指定默认值时缺项和非法文本均采用默认值。
  void get_bool(const char *name, bool *val, bool def_val) const;
  // 整数格式错误时填入默认值并返回参数错误。
  int get_int(const char *name, int *val, int def_val) const;

  /** Get the value for specific system argument parameter */
  // 直接从内部表取副本，不要求参数已经开放。
  std::string sys_get(const std::string& name, bool *exists = nullptr) const;

  /** see if a parameter is contained in this RGWHTTPArgs */
  // 只检查普通查找当前可见的名称。
  bool exists(const char *name) const {
    return (val_map.find(name) != std::end(val_map));
  }
  // 检查是否已被归入子资源集合。
  bool sub_resource_exists(const char *name) const {
    return (sub_resources.find(name) != std::end(sub_resources));
  }
  // 判断查询中是否出现仅适用于对象的子资源。
  bool exist_obj_excl_sub_resource() const {
    const char* const obj_sub_resource[] = {"append", "torrent", "uploadId",
                                            "partNumber", "versionId"};
    // 命中任一对象专用项即可提前结束。
    for (unsigned i = 0; i != std::size(obj_sub_resource); i++) {
      if (sub_resource_exists(obj_sub_resource[i])) return true;
    }
    return false;
  }

  // 借出普通表供直接修改，不会自动重建其他分类。
  std::map<std::string, std::string>& get_params() {
    return val_map;
  }
  // 只读遍历当前可见的参数。
  const std::map<std::string, std::string>& get_params() const {
    return val_map;
  }
  // 内部参数可独立调整，已复制到普通表的项不会联动。
  std::map<std::string, std::string>& get_sys_params() {
    return sys_val_map;
  }
  // 只读访问保留前缀的内部参数。
  const std::map<std::string, std::string>& get_sys_params() const {
    return sys_val_map;
  }
  // 返回按名称排序的子资源供签名拼接。
  const std::map<std::string, std::string>& get_sub_resources() const {
    return sub_resources;
  }
  // 计数以可见表的不同名称为准。
  unsigned get_num_params() const {
    return val_map.size();
  }
  // 返回解析时记录的标志，不重新扫描参数。
  bool has_response_modifier() const {
    return has_resp_modifier;
  }
  // 将现有系统项复制到普通表，调用方负责判定请求身份。
  void set_system() { /* make all system params visible */
    std::map<std::string, std::string>::iterator iter;
    // 同名项由系统值覆盖，后续新增的系统项不会自动同步。
    for (iter = sys_val_map.begin(); iter != sys_val_map.end(); ++iter) {
      val_map[iter->first] = iter->second;
    }
  }
  // 取回设置时的原串，增删映射不改变这里的内容。
  const std::string& get_str() {
    return str;
  }
}; // RGWHTTPArgs

// 按不区分大小写的键借用配置字符串，缺项返回给定指针。
const char *rgw_conf_get(const std::map<std::string, std::string, ltstr_nocase>& conf_map, const char *name, const char *def_val);
// 以空选项表示缺失，存在时引用原表。
boost::optional<const std::string&> rgw_conf_get_optional(const std::map<std::string, std::string, ltstr_nocase>& conf_map, const std::string& name);
// 仅缺项使用默认整数，已有文本按普通整数转换读取。
int rgw_conf_get_int(const std::map<std::string, std::string, ltstr_nocase>& conf_map, const char *name, int def_val);
// 将已有文本交给网关布尔解析规则。
bool rgw_conf_get_bool(const std::map<std::string, std::string, ltstr_nocase>& conf_map, const char *name, bool def_val);

class RGWEnv;

// 记录环境初始化时取得的日志开关和桶授权模式。
class RGWConf {
  friend class RGWEnv;
  // 控制请求是否记录操作日志。
  int enable_ops_log;
  // 控制是否记录用量信息。
  int enable_usage_log;
  // 零表示不在对象授权前先委托桶检查。
  uint8_t defer_to_bucket_acls;
  // 从上下文读取本环境采用的配置。
  void init(CephContext *cct);
public:
  // 初始启用两类日志，等待环境配置覆盖。
  RGWConf()
    : enable_ops_log(1),
      enable_usage_log(1),
      defer_to_bucket_acls(0) {
  }
};

// 环境名称按大小写不敏感的顺序查找。
using env_map_t = std::map<std::string, std::string, ltstr_nocase>;

// 持有前端提供的请求变量及配套配置。
class RGWEnv {
  // 变量值的借用指针依赖对应表项的存储。
  env_map_t env_map;
  // 每个环境保留自己的配置值。
  RGWConf conf;
public:
  // 只初始化配置，变量可由前端逐个填入。
  void init(CephContext *cct);
  // 从环境数组导入键值并加载配置。
  void init(CephContext *cct, char **envp);
  // 按名称写入或替换变量。
  void set(std::string name, std::string val);
  // 缺项返回默认指针，未指定时可能为空。
  const char *get(const char *name, const char *def_val = nullptr) const;
  // 通过可选引用区分未设置与显式空串。
  boost::optional<const std::string&>
  get_optional(const std::string& name) const;
  // 以整数读取变量，缺项使用调用方默认值。
  int get_int(const char *name, int def_val = 0) const;
  // 用网关布尔规则解释环境文本。
  bool get_bool(const char *name, bool def_val = 0);
  // 缺失或数值转换抛出异常时返回默认大小。
  size_t get_size(const char *name, size_t def_val = 0) const;
  // 检查键是否存在，不要求值非空。
  bool exists(const char *name) const;
  // 用有序表定位候选，再按字节比较前缀。
  bool exists_prefix(const char *prefix) const;
  // 删除变量后不能再使用该值的借用引用。
  void remove(const char *name);
  // 供元数据归集和传输安全判断只读遍历。
  const std::map<std::string, std::string, ltstr_nocase>& get_map() const { return env_map; }
  // 请求初始化时复制操作日志选择。
  int get_enable_ops_log() const {
    return conf.enable_ops_log;
  }

  // 请求初始化时复制用量日志选择。
  int get_enable_usage_log() const {
    return conf.enable_usage_log;
  }

  // 传给权限上下文以选择桶授权回退方式。
  int get_defer_to_bucket_acls() const {
    return conf.defer_to_bucket_acls;
  }
};

// return true if the connection is secure. this either means that the
// connection arrived via ssl, or was forwarded as https by a trusted proxy
// 安全端口标志直接生效，代理信息须先由配置允许。
bool rgw_transport_is_secure(CephContext *cct, const RGWEnv& env);

// 前端方法归类供处理器选择操作，无法识别时保留未知状态。
enum http_op {
  OP_GET,
  OP_PUT,
  OP_DELETE,
  OP_HEAD,
  OP_POST,
  OP_COPY,
  OP_OPTIONS,
  OP_UNKNOWN,
};

class RGWAccessControlPolicy;
class JSONObj;

// 对象版本按指定字段名写入结构化记录。
void encode_json(const char *name, const obj_version& v, Formatter *f);
// 以指定字段名输出管理能力数组。
void encode_json(const char *name, const RGWUserCaps& val, Formatter *f);

// 从结构化字段恢复对象版本。
void decode_json_obj(obj_version& v, JSONObj *obj);

// 身份来源影响根权限、角色回退和 Keystone 权限上限。
enum RGWIdentityType
{
  TYPE_NONE=0,
  TYPE_RGW=1,
  TYPE_KEYSTONE=2,
  TYPE_LDAP=3,
  TYPE_ROLE=4,
  TYPE_WEB=5,
  TYPE_ROOT=6, // account root user
};

// 放置规则以单个文本字段表示。
void encode_json(const char *name, const rgw_placement_rule& val, ceph::Formatter *f);
// 从文本字段恢复目标和存储类别。
void decode_json_obj(rgw_placement_rule& v, JSONObj *obj);

// 流输出沿用放置规则的规范字符串。
inline std::ostream& operator<<(std::ostream& out, const rgw_placement_rule& rule) {
  return out << rule.to_str();
}

class RateLimiter;
// 限流按配置周期计算次数和字节预算，关闭时跳过整组检查，零额度不产生等待。
struct RGWRateLimitInfo {
  // 写类操作的次数上限。
  int64_t max_write_ops;
  // 读类操作的次数上限。
  int64_t max_read_ops;
  // 列举可使用单独的次数预算。
  int64_t max_list_ops;
  // 删除可使用单独的次数预算。
  int64_t max_delete_ops;
  // 写入流量按字节计量。
  int64_t max_write_bytes;
  // 读取流量按字节计量。
  int64_t max_read_bytes;
  // 默认不启用该组限制。
  bool enabled = false;
  // 新配置各数值从零开始。
  RGWRateLimitInfo()
    : max_write_ops(0), max_read_ops(0), max_list_ops(0), max_delete_ops(0), max_write_bytes(0), max_read_bytes(0)  {}

  // 第二版在读写次数之后插入列举和删除次数。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(max_write_ops, bl);
    encode(max_read_ops, bl);
    encode(max_list_ops, bl);
    encode(max_delete_ops, bl);
    encode(max_write_bytes, bl);
    encode(max_read_bytes, bl);
    encode(enabled, bl);
    ENCODE_FINISH(bl);
  }
  // 依据版本补齐旧记录中不存在的计数项。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(max_write_ops, bl);
    decode(max_read_ops, bl);
    // 第一版没有列举预算，回填零且不消费字节。
    if (struct_v >= 2) {
      decode(max_list_ops, bl);
    } else {
      max_list_ops = 0;
    }
    // 删除预算同样需要按版本决定是否从流中读取。
    if (struct_v >= 2) {
      decode(max_delete_ops, bl);
    } else {
      max_delete_ops = 0;
    }
    // 余下读写流量和开关在两个版本中顺序相同。
    decode(max_write_bytes, bl);
    decode(max_read_bytes, bl);
    decode(enabled, bl);
    DECODE_FINISH(bl);
  }

  // 输出各类次数、字节预算和开关。
  void dump(Formatter *f) const;

  // 文本输入只读取读写预算及启用状态。
  void decode_json(JSONObj *obj);

};
WRITE_CLASS_ENCODER(RGWRateLimitInfo)

// 网关用户持久记录，认证凭据、操作上限和账户归属各自保存。
struct RGWUserInfo
{
  // 带租户和命名空间的用户标识。
  rgw_user user_id;
  // 展示名称与认证使用的用户标识分离。
  std::string display_name;
  // 用户联系邮箱随身份记录持久化。
  std::string user_email;
  // 普通凭据以访问标识为键。
  std::map<std::string, RGWAccessKey> access_keys;
  // Swift 凭据按其用户标识单独索引。
  std::map<std::string, RGWAccessKey> swift_keys;
  // 子用户名映射到各自的权限上限。
  std::map<std::string, RGWSubUser> subusers;
  // 非零时请求处理层可在执行操作前拒绝用户。
  __u8 suspended;
  // 用户持有桶的数量限制，与容量配额分开。
  int32_t max_buckets;
  // 限制读、写、删除三类操作。
  uint32_t op_mask;
  // 按管理资源类别记录可执行的管理操作。
  RGWUserCaps caps;
  // 用户的管理身份标志，默认关闭。
  __u8 admin = 0;
  // 系统身份标志独立于管理身份。
  __u8 system = 0;
  // 创建桶未另选放置位置时使用的规则。
  rgw_placement_rule default_placement;
  // 限制可用放置规则的标签列表。
  std::list<std::string> placement_tags;
  // 按编号存放 Swift 临时地址密钥。
  std::map<int, std::string> temp_url_keys;
  // 同时保存用户总配额和单桶配额。
  RGWQuota quota;
  // 持久化身份类型的数值表示。
  uint32_t type;
  // 关联的多因素认证设备标识集合。
  std::set<std::string> mfa_ids;
  // 记录所属账户，供账户身份解析使用。
  rgw_account_id account_id;
  // 账户内身份路径默认位于根目录。
  std::string path = "/";
  // 用户身份的创建时刻。
  ceph::real_time create_date;
  // 同一标签键可保存多条值。
  std::multimap<std::string, std::string> tags;
  // 仅保存所属组标识，组信息独立维护。
  boost::container::flat_set<std::string, std::less<>> group_ids;

  // 新用户默认未停用，操作类别全开，身份来源待确定。
  RGWUserInfo()
    : suspended(0),
      max_buckets(RGW_DEFAULT_MAX_BUCKETS),
      op_mask(RGW_OP_TYPE_ALL),
      type(TYPE_NONE) {
  }

  // 仅查普通凭据表，返回表内指针，此处不检查启用状态。
  RGWAccessKey* get_key(const std::string& access_key) {
    // 空表和查无此键均返回空指针。
    if (access_keys.empty())
      return nullptr;

    auto k = access_keys.find(access_key);
    if (k == access_keys.end())
      return nullptr;
    else
      return &(k->second);
  }

  // 写入兼容旧单凭据记录的用户编码，尾部追加账户字段。
  void encode(bufferlist& bl) const {
     ENCODE_START(23, 9, bl);
     // 废弃编号仍占用原有槽位。
     encode((uint64_t)0, bl); // old auid
     std::string access_key;
     std::string secret_key;
     // 旧格式只容纳按键排序的第一份凭据，空表写空串。
     if (!access_keys.empty()) {
       std::map<std::string, RGWAccessKey>::const_iterator iter = access_keys.begin();
       const RGWAccessKey& k = iter->second;
       access_key = k.id;
       secret_key = k.key;
     }
     encode(access_key, bl);
     encode(secret_key, bl);
     encode(display_name, bl);
     encode(user_email, bl);
     std::string swift_name;
     std::string swift_key;
     // Swift 同样在旧字段中保留第一项。
     if (!swift_keys.empty()) {
       std::map<std::string, RGWAccessKey>::const_iterator iter = swift_keys.begin();
       const RGWAccessKey& k = iter->second;
       swift_name = k.id;
       swift_key = k.key;
     }
     encode(swift_name, bl);
     encode(swift_key, bl);
     // 新读者使用独立用户标识以及完整凭据和子用户映射。
     encode(user_id.id, bl);
     encode(access_keys, bl);
     encode(subusers, bl);
     encode(suspended, bl);
     encode(swift_keys, bl);
     // 数量限制、管理能力和操作上限是不同授权维度。
     encode(max_buckets, bl);
     encode(caps, bl);
     encode(op_mask, bl);
     encode(system, bl);
     encode(default_placement, bl);
     encode(placement_tags, bl);
     // 两级配额之间保留临时地址密钥的位置。
     encode(quota.bucket_quota, bl);
     encode(temp_url_keys, bl);
     encode(quota.user_quota, bl);
     encode(user_id.tenant, bl);
     encode(admin, bl);
     encode(type, bl);
     encode(mfa_ids, bl);
     {
       // 已移除字段仍写空值，以保持后续字段对齐。
       std::string assumed_role_arn; // removed
       encode(assumed_role_arn, bl);
     }
     // 命名空间之后追加账户归属、路径和组关系。
     encode(user_id.ns, bl);
     encode(account_id, bl);
     encode(path, bl);
     encode(create_date, bl);
     encode(tags, bl);
     encode(group_ids, bl);
     ENCODE_FINISH(bl);
  }
  // 逐版恢复用户记录，历史占位字段也必须从输入中消费。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START_LEGACY_COMPAT_LEN_32(23, 9, 9, bl);
     // 旧编号只读出以推进游标。
     if (struct_v >= 2) {
       uint64_t old_auid;
       decode(old_auid, bl);
     }
     std::string access_key;
     std::string secret_key;
    decode(access_key, bl);
    decode(secret_key, bl);
    // 没有多凭据映射的版本从单项重建普通凭据表。
    if (struct_v < 6) {
      RGWAccessKey k;
      k.id = access_key;
      k.key = secret_key;
      access_keys[access_key] = k;
    }
    decode(display_name, bl);
    decode(user_email, bl);
    /* We populate swift_keys map later nowadays, but we have to decode. */
    std::string swift_name;
    std::string swift_key;
    // 旧 Swift 用户名与密钥从不同版本开始出现。
    if (struct_v >= 3) decode(swift_name, bl);
    if (struct_v >= 4) decode(swift_key, bl);
    // 独立用户编号出现前沿用访问标识。
    if (struct_v >= 5)
      decode(user_id.id, bl);
    else
      user_id.id = access_key;
    // 新版从完整映射恢复全部普通凭据和子用户。
    if (struct_v >= 6) {
      decode(access_keys, bl);
      decode(subusers, bl);
    }
    // 缺停用位的记录按未停用处理。
    suspended = 0;
    if (struct_v >= 7) {
      decode(suspended, bl);
    }
    // 读取完整 Swift 表，早期单项字段已在前面消费。
    if (struct_v >= 8) {
      decode(swift_keys, bl);
    }
    // 缺少桶数限制时采用默认上限。
    if (struct_v >= 10) {
      decode(max_buckets, bl);
    } else {
      max_buckets = RGW_DEFAULT_MAX_BUCKETS;
    }
    // 只有带管理能力的记录才消费能力表。
    if (struct_v >= 11) {
      decode(caps, bl);
    }
    // 旧记录没有操作掩码时保留全部类别。
    if (struct_v >= 12) {
      decode(op_mask, bl);
    } else {
      op_mask = RGW_OP_TYPE_ALL;
    }
    // 系统标志、默认放置和标签在同一版本引入。
    if (struct_v >= 13) {
      decode(system, bl);
      decode(default_placement, bl);
      decode(placement_tags, bl); /* tags of allowed placement rules */
    }
    // 先有单桶配额，后续版本再加入临时密钥和总配额。
    if (struct_v >= 14) {
      decode(quota.bucket_quota, bl);
    }
    if (struct_v >= 15) {
     decode(temp_url_keys, bl);
    }
    if (struct_v >= 16) {
      decode(quota.user_quota, bl);
    }
    // 旧版没有租户时显式清除，避免沿用先前身份。
    if (struct_v >= 17) {
      decode(user_id.tenant, bl);
    } else {
      user_id.tenant.clear();
    }
    // 管理身份、来源和多因素设备各有独立版本门槛。
    if (struct_v >= 18) {
      decode(admin, bl);
    }
    if (struct_v >= 19) {
      decode(type, bl);
    }
    if (struct_v >= 20) {
      decode(mfa_ids, bl);
    }
    // 已废弃的角色名仍需读走以定位后续字段。
    if (struct_v >= 21) {
      std::string assumed_role_arn; // removed
      decode(assumed_role_arn, bl);
    }
    // 未保存命名空间的版本回退为空。
    if (struct_v >= 22) {
      decode(user_id.ns, bl);
    } else {
      user_id.ns.clear();
    }
    // 账户字段成组出现，旧版路径回退到根目录。
    if (struct_v >= 23) {
      decode(account_id, bl);
      decode(path, bl);
      decode(create_date, bl);
      decode(tags, bl);
      decode(group_ids, bl);
    } else {
      path = "/";
    }
    DECODE_FINISH(bl);
  }
  // 输出用户及按协议展开的嵌套凭据。
  void dump(Formatter *f) const;
  static std::list<RGWUserInfo> generate_test_instances();

  // 从文本记录恢复用户及各类索引。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(RGWUserInfo)

// user account metadata
// 账户将资源总配额、单桶配额与各类数量限制分开持久化。
struct RGWAccountInfo {
  // 账户作为资源所有者时使用此标识。
  rgw_account_id id;
  // 账户所属租户限定命名范围。
  std::string tenant;
  // 账户名称独立于稳定的账户号。
  std::string name;
  // 账户联系邮箱与用户邮箱分别保存。
  std::string email;
  // 账户整体使用量的配额。
  RGWQuotaInfo quota;
  // 应用于单个桶的配额。
  RGWQuotaInfo bucket_quota;

  // 用户数未指定时采用以下默认上限。
  static constexpr int32_t DEFAULT_USER_LIMIT = 1000;
  // 当前账户可容纳的用户数量上限。
  int32_t max_users = DEFAULT_USER_LIMIT;

  // 角色数量使用独立上限。
  static constexpr int32_t DEFAULT_ROLE_LIMIT = 1000;
  // 限定本账户允许创建的角色数量。
  int32_t max_roles = DEFAULT_ROLE_LIMIT;

  // 用户组数量单独计数。
  static constexpr int32_t DEFAULT_GROUP_LIMIT = 1000;
  // 约束账户下可建立的用户组总数。
  int32_t max_groups = DEFAULT_GROUP_LIMIT;

  // 桶数限制与桶内存储配额无关。
  static constexpr int32_t DEFAULT_BUCKET_LIMIT = 1000;
  // 记录该账户实际采用的桶数上限。
  int32_t max_buckets = DEFAULT_BUCKET_LIMIT;

  // 访问密钥数量采用独立的较小默认值。
  static constexpr int32_t DEFAULT_ACCESS_KEY_LIMIT = 4;
  // 记录账户配置的访问密钥数量约束。
  int32_t max_access_keys = DEFAULT_ACCESS_KEY_LIMIT;

  // 先写账户基本字段和数量限制，最后追加单桶配额。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(id, bl);
    encode(tenant, bl);
    encode(name, bl);
    encode(email, bl);
    encode(quota, bl);
    encode(max_users, bl);
    encode(max_roles, bl);
    encode(max_groups, bl);
    encode(max_buckets, bl);
    encode(max_access_keys, bl);
    encode(bucket_quota, bl);
    ENCODE_FINISH(bl);
  }

  // 按原有顺序恢复账户，兼容没有单桶配额的第一版。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(id, bl);
    decode(tenant, bl);
    decode(name, bl);
    decode(email, bl);
    decode(quota, bl);
    decode(max_users, bl);
    decode(max_roles, bl);
    decode(max_groups, bl);
    decode(max_buckets, bl);
    decode(max_access_keys, bl);
    // 只有第二版及以后才消费末尾配额。
    if (struct_v >= 2) {
      decode(bucket_quota, bl);
    }
    DECODE_FINISH(bl);
  }

  // 输出账户信息及所有资源限制。
  void dump(Formatter* f) const;
  // 从结构化记录读取账户约束。
  void decode_json(JSONObj* obj);
  static std::list<RGWAccountInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWAccountInfo)

// user group metadata
// 用户组独立保存标识、名称和所属账户。
struct RGWGroupInfo {
  // 用户记录以此标识引用组。
  std::string id;
  // 所属租户限定组所在的命名范围。
  std::string tenant;
  // 组名与引用标识分别保存。
  std::string name;
  // 组在账户内的层次路径。
  std::string path;
  // 将该组关联到具体账户。
  rgw_account_id account_id;

  // 首版按标识、租户、名称、路径和账户顺序写入。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(id, bl);
    encode(tenant, bl);
    encode(name, bl);
    encode(path, bl);
    encode(account_id, bl);
    ENCODE_FINISH(bl);
  }

  // 还原组的定位信息，成员集合不在此记录中。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(id, bl);
    decode(tenant, bl);
    decode(name, bl);
    decode(path, bl);
    decode(account_id, bl);
    DECODE_FINISH(bl);
  }

  // 对外输出组身份和归属。
  void dump(Formatter* f) const;
  // 从结构化字段恢复组记录。
  void decode_json(JSONObj* obj);
  static std::list<RGWGroupInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWGroupInfo)

/// `RGWObjVersionTracker`
/// ======================
///
/// What and why is this?
/// ---------------------
///
/// This is a wrapper around `cls_version` functionality. If two RGWs
/// (or two non-synchronized threads in the same RGW) are accessing
/// the same object, they may race and overwrite each other's work.
///
/// This class solves this issue by tracking and recording an object's
/// version in the extended attributes. Operations are failed with
/// ECANCELED if the version is not what we expect.
///
/// How to Use It
/// -------------
///
/// When preparing a read operation, call `prepare_op_for_read`.
/// For a write, call `prepare_op_for_write` when preparing the
/// operation, and `apply_write` after it succeeds.
///
/// Adhere to the following guidelines:
///
/// - Each RGWObjVersionTracker should be used with only one object.
///
/// - If you receive `ECANCELED`, throw away whatever you were doing
///   based on the content of the versioned object, re-read, and
///   restart as appropriate.
///
/// - If one code path uses RGWObjVersionTracker, then they all
///   should. In a situation where a writer should unconditionally
///   overwrite an object, call `generate_new_write_ver` on a default
///   constructed `RGWObjVersionTracker`.
///
/// - If we have a version from a previous read, we will check against
///   it and fail the read if it doesn't match. Thus, if we want to
///   re-read a new version of the object, call `clear()` on the
///   `RGWObjVersionTracker`.
///
/// - This type is not thread-safe. Every thread must have its own
///   instance.
///
// 每个实例仅跟踪一个对象，靠存储端版本比较发现竞争，不能供线程共享修改。
struct RGWObjVersionTracker {
  // 已观察版本也是下一次条件操作的比较依据。
  obj_version read_version; //< The version read from an object. If
			    //  set, this value is used to check the
			    //  stored version.
  // 可显式指定写后版本，零序号表示让存储端递增。
  obj_version write_version; //< Set the object to this version on
			     //  write, if set.

  /// Pointer to the read version.
  // 返回读取结果的存放位置，首次读取也需要有效地址。
  obj_version* version_for_read() {
    return &read_version;
  }

  /// If we have a write version, return a pointer to it. Otherwise
  /// return null. This is used in `prepare_op_for_write` to treat the
  /// `write_version` as effectively an `option` type.
  // 未指定写版本时返回空指针以选择递增操作。
  obj_version* version_for_write() {
    if (write_version.ver == 0)
      return nullptr;

    return &write_version;
  }

  /// If read_version is non-empty, return a pointer to it, otherwise
  /// null. This is used internally by `prepare_op_for_read` and
  /// `prepare_op_for_write` to treat the `read_version` as
  /// effectively an `option` type.
  // 没有已知读版本时不向存储端附加相等条件。
  obj_version* version_for_check() {
    if (read_version.ver == 0)
      return nullptr;

    return &read_version;
  }

  /// This function is to be called on any read operation. If we have
  /// a non-empty `read_version`, assert on the OSD that the object
  /// has the same version. Also reads the version into `read_version`.
  ///
  /// This function is defined in `rgw_rados.cc` rather than `rgw_common.cc`.
  // 将可选等值检查和版本读取放入同一读操作。
  void prepare_op_for_read(librados::ObjectReadOperation* op);

  /// This function is to be called on any read operation. If we have
  /// a non-empty `read_version`, assert on the OSD that the object
  /// has the same version. Also reads the version into `read_version`.
  ///
  /// This function is defined in `rgw_rados.cc` rather than
  /// `rgw_common.cc`.
  // 读操作将结果写回本实例的 read_version，调用方须保留实例直到读取完成。
  void prepare_read(neorados::ReadOp& op);

  /// This function is to be called on any write operation. If we have
  /// a non-empty read operation, assert on the OSD that the object
  /// has the same version. If we have a non-empty `write_version`,
  /// set the object to it. Otherwise increment the version on the OSD.
  ///
  /// This function is defined in `rgw_rados.cc` rather than
  /// `rgw_common.cc`.
  // 将版本前提与设置或递增版本一起附加到写操作。
  void prepare_op_for_write(librados::ObjectWriteOperation* op);

  /// This function is to be called on any write operation. If we have
  /// a non-empty read operation, assert on the OSD that the object
  /// has the same version. If we have a non-empty `write_version`,
  /// set the object to it. Otherwise increment the version on the OSD.
  ///
  /// This function is defined in `rgw_rados.cc` rather than
  /// `rgw_common.cc`.
  // 只准备写操作，成功后仍由调用者更新本地版本。
  void prepare_write(neorados::WriteOp& op);

  /// This function is to be called after the completion of any write
  /// operation on which `prepare_op_for_write` was called. If we did
  /// not set the write version explicitly, it increments
  /// `read_version`. If we did, it sets `read_version` to
  /// `write_version`. In either case, it clears `write_version`.
  ///
  /// RADOS write operations, at least those not using the relatively
  /// new RETURNVEC flag, cannot return more information than an error
  /// code. Thus, write operations can't simply fill in the read
  /// version the way read operations can, so prepare_op_for_write`
  /// instructs the OSD to increment the object as stored in RADOS and
  /// `apply_write` increments our `read_version` in RAM.
  ///
  /// This function is defined in `rgw_rados.cc` rather than
  /// `rgw_common.cc`.
  // 写成功后采用显式版本或递增已核对的读版本，无旧版本可推算时读版本仍为空。
  void apply_write();

  /// Clear `read_version` and `write_version`, making the instance
  /// identical to a default-constructed instance.
  // 遇到版本冲突时清除读写条件，调用方需重新读取并据新内容计算后再试。
  void clear() {
    read_version = obj_version();
    write_version = obj_version();
  }

  /// Set `write_version` to a new, unique version.
  ///
  /// An `obj_version` contains an opaque, random tag and a
  /// sequence. If the tags of two `obj_version`s don't match, the
  /// versions are unordered and unequal. This function creates a
  /// version with a new tag, ensuring that any other process
  /// operating on the object will receive `ECANCELED` and will know
  /// to re-read the object and restart whatever it was doing.
  // 生成新标签和起始序号，不会自动清空已有读条件。
  void generate_new_write_ver(CephContext* cct);
};

inline std::ostream& operator<<(std::ostream& out, const RGWObjVersionTracker &ot)
{
  out << "{r=" << ot.read_version << ",w=" << ot.write_version << "}";
  return out;
}

// 桶状态允许多位共存，暂停版本控制和暂停整个桶含义不同。
enum RGWBucketFlags {
  // 桶级停用位独立于所有者的用户状态。
  BUCKET_SUSPENDED = 0x1,
  // 标记桶已进入版本管理，即使随后暂停也可保留。
  BUCKET_VERSIONED = 0x2,
  // 暂停产生新版本时仍可保留既有版本。
  BUCKET_VERSIONS_SUSPENDED = 0x4,
  // 该位为负向开关，置位表示禁用数据同步。
  BUCKET_DATASYNC_DISABLED = 0X8,
  // 版本管理中的多因素保护标志。
  BUCKET_MFA_ENABLED = 0X10,
  // 决定持久记录是否携带对象锁配置。
  BUCKET_OBJ_LOCK_ENABLED = 0X20,
  // 逻辑删除状态与临时停用分开判断。
  BUCKET_DELETED = 0X40,
  // 标识向量桶以供操作区分资源类型。
  BUCKET_VECTOR = 0X80,
};

class RGWSI_Zone;

#include "rgw_cksum.h"


// this represents the at-rest bucket instance object and is stored as
// a system object
// 桶实例记录保存稳定配置，运行期版本条件只随内存对象存在。
struct RGWBucketInfo {
  // 桶标识关联名称、租户和具体实例。
  rgw_bucket bucket;
  // 资源归属可能是用户或账户，决定授权时的所有权比较。
  rgw_owner owner;
  // 组合功能与状态位，默认全部清除。
  uint32_t flags{0};
  // 桶归属的区域组用于确定服务范围。
  std::string zonegroup;
  // 桶创建时刻在新格式中保留完整精度。
  ceph::real_time creation_time;
  // 指定存储放置目标和类别。
  rgw_placement_rule placement_rule;
  // 区分独立实例对象和旧式内嵌桶信息。
  bool has_instance_obj{false};
  // 跟踪桶元数据的并发更新条件，不写入桶自身编码。
  RGWObjVersionTracker objv_tracker; /* we don't need to serialize this, for runtime tracking */
  // 限制此桶使用量，独立于用户总配额。
  RGWQuotaInfo quota;

  // layout of bucket index objects
  // 包含当前索引布局和日志代际，重分片时需区分代次。
  rgw::BucketLayout layout;

  // Represents the shard number for blind bucket.
  // 保留值标识特殊桶，不能按常规分片数遍历。
  const static uint32_t NUM_SHARDS_BLIND_BUCKET;

  // 开启后非所有者需要明确接受请求费用。
  bool requester_pays{false};

  // 控制是否随桶信息读写网站配置。
  bool has_website{false};
  // 仅网站功能启用时才有对应序列化内容。
  RGWBucketWebsiteConf website_conf;

  // Swift 版本机制还要让位于已有的桶版本标志。
  bool swift_versioning{false};
  // 启用 Swift 版本机制时保存历史版本目标位置。
  std::string swift_ver_location;

  // 元数据搜索字段名映射到字段类型编号。
  std::map<std::string, uint32_t> mdsearch_config;

  // 未指定校验算法时以无算法为初值。
  rgw::cksum::Type cksum_type = rgw::cksum::Type::none;

  // resharding
  // 记录重分片阶段，新桶默认无重分片任务。
  cls_rgw_reshard_status reshard_status{cls_rgw_reshard_status::NOT_RESHARDING};
  // 重分片期间指向替换原桶的实例标识。
  std::string new_bucket_instance_id;

  // 桶级保留配置由对象锁功能位控制。
  RGWObjectLock obj_lock;

  // 可选桶同步规则，空规则与缺失都可省略负载。
  std::optional<rgw_sync_policy_info> sync_policy;

  // 输出带兼容所有者字段的桶实例编码。
  void encode(bufferlist& bl) const;
  // 按版本还原旧索引字段和新式布局。
  void decode(bufferlist::const_iterator& bl);
  // 将当前索引参数展开到结构化桶记录。
  void dump(Formatter *f) const;
  static std::list<RGWBucketInfo> generate_test_instances();

  // 读取兼容区域名称及可选配置。
  void decode_json(JSONObj *obj);

  // 只检查版本标志，暂停状态也可能为真。
  bool versioned() const { return (flags & BUCKET_VERSIONED) != 0; }
  // 只保留版本、暂停和多因素相关的位。
  int versioning_status() const { return flags & (BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED | BUCKET_MFA_ENABLED); }
  // 必须已开启且没有暂停才算当前启用。
  bool versioning_enabled() const { return (versioning_status() & (BUCKET_VERSIONED | BUCKET_VERSIONS_SUSPENDED)) == BUCKET_VERSIONED; }
  // 单独判断版本操作的多因素保护位。
  bool mfa_enabled() const { return (versioning_status() & BUCKET_MFA_ENABLED) != 0; }
  // 未设置禁用位即表示桶标志允许同步。
  bool datasync_flag_enabled() const { return (flags & BUCKET_DATASYNC_DISABLED) == 0; }
  // 判断是否应读取或写入对象锁配置。
  bool obj_lock_enabled() const { return (flags & BUCKET_OBJ_LOCK_ENABLED) != 0; }
  // 返回桶级停用状态。
  bool bucket_suspended() const { return (flags & BUCKET_SUSPENDED) != 0; }
  // 仅检查逻辑删除位，不查询底层对象是否存在。
  bool bucket_deleted() const { return (flags & BUCKET_DELETED) != 0; }
  // 从持久标志识别向量桶。
  bool is_vector() const { return (flags & BUCKET_VECTOR) != 0; }

  // 即使标准版本机制暂停，只要仍标记为版本桶就不走 Swift 机制。
  bool has_swift_versioning() const {
    /* A bucket may be versioned through one mechanism only. */
    return swift_versioning && !versioned();
  }

  // 移入规则并替换原同步策略。
  void set_sync_policy(rgw_sync_policy_info&& policy);

  // 缺失或没有规则时都返回真。
  bool empty_sync_policy() const;

  // 根据当前代布局判断是否无索引。
  bool is_indexless() const {
    return rgw::is_layout_indexless(layout.current_index);
  }
  // 只读借用当前索引代及其布局。
  const rgw::bucket_index_layout_generation& get_current_index() const {
    return layout.current_index;
  }
  // 返回当前代本身供调用方就地更新。
  rgw::bucket_index_layout_generation& get_current_index() {
    return layout.current_index;
  }

  // 创建尚未加载持久化记录的桶信息。
  RGWBucketInfo();
  // 桶信息销毁时释放所持有的配置。
  ~RGWBucketInfo();
};
WRITE_CLASS_ENCODER(RGWBucketInfo)

// 桶名入口指向具体实例，同时兼容旧版直接内嵌的桶信息。
struct RGWBucketEntryPoint
{
  // 解析桶名后要访问的实例。
  rgw_bucket bucket;
  // 记录入口关联的用户或账户。
  rgw_owner owner;
  // 入口创建时间保留秒级兼容字段。
  ceph::real_time creation_time;
  // 标记是否已经链接到所有者的桶目录。
  bool linked;

  // 仅旧记录内嵌完整桶信息时置位。
  bool has_bucket_info;
  // 消费旧入口时从此处取得实际桶配置。
  RGWBucketInfo old_bucket_info;

  // 新入口初始未链接，也不携带旧式记录。
  RGWBucketEntryPoint() : linked(false), has_bucket_info(false) {}

  // 保留旧用户和时间槽位，再写完整所有者与时间。
  void encode(bufferlist& bl) const {
    const rgw_user* user = std::get_if<rgw_user>(&owner);
    ENCODE_START(10, 8, bl);
    encode(bucket, bl);
    // 账户类型在旧用户编号位置写入空占位。
    if (user) {
      encode(user->id, bl);
    } else {
      encode(std::string{}, bl); // empty user id
    }
    encode(linked, bl);
    // 先写兼容秒数，再写完整精度时间。
    uint64_t ctime = (uint64_t)real_clock::to_time_t(creation_time);
    encode(ctime, bl);
    // 'rgw_user owner' converted to 'rgw_owner'
    ceph::converted_variant::encode(owner, bl);
    encode(creation_time, bl);
    ENCODE_FINISH(bl);
  }
  // 先保存记录起点，旧格式需要从头按桶实例重新解码。
  void decode(bufferlist::const_iterator& bl) {
    auto orig_iter = bl;
    DECODE_START_LEGACY_COMPAT_LEN_32(10, 4, 4, bl);
    // 第八版之前没有分离的入口，不能按新字段顺序继续读。
    if (struct_v < 8) {
      /* ouch, old entry, contains the bucket info itself */
      // 用迭代器副本从原始起点恢复内嵌内容，随后提前返回。
      old_bucket_info.decode(orig_iter);
      has_bucket_info = true;
      return;
    }
    // 新格式只保存引用和链接信息。
    has_bucket_info = false;
    decode(bucket, bl);
    std::string user_id;
    decode(user_id, bl);
    decode(linked, bl);
    uint64_t ctime;
    decode(ctime, bl);
    // 第十版以前仅有秒级时间。
    if (struct_v < 10) {
      creation_time = real_clock::from_time_t((time_t)ctime);
    }
    // 第九版起读取完整所有者，旧版只能恢复无租户的用户。
    if (struct_v >= 9) {
      ceph::converted_variant::decode(owner, bl);
    } else {
      owner = rgw_user{"", user_id};
    }
    // 第十版及以后采用末尾完整时间。
    if (struct_v >= 10) {
      decode(creation_time, bl);
    }
    DECODE_FINISH(bl);
  }

  // 输出入口到实例的关联信息。
  void dump(Formatter *f) const;
  // 从文本记录还原入口。
  void decode_json(JSONObj *obj);
  static std::list<RGWBucketEntryPoint> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWBucketEntryPoint)

// 按对象类别累计容量和对象数，区分原始、对齐与实际利用量。
struct RGWStorageStats
{
  // 统计归属的对象分类。
  RGWObjCategory category;
  // 未按分配粒度取整的字节数。
  uint64_t size;
  // 对齐后累计的字节数。
  uint64_t size_rounded;
  // 纳入统计的对象总数。
  uint64_t num_objects;
  // 压缩和加密后的利用字节数。
  uint64_t size_utilized{0}; //< size after compression, encryption
  // 控制是否输出两种单位的利用量。
  bool dump_utilized;        // whether dump should include utilized values

  // 初始无类别且计数为零，默认包含利用量。
  RGWStorageStats(bool _dump_utilized=true)
    : category(RGWObjCategory::None),
      size(0),
      size_rounded(0),
      num_objects(0),
      dump_utilized(_dump_utilized)
  {}

  // 同时输出字节数和向上取整的千字节数。
  void dump(Formatter *f) const;
}; // RGWStorageStats

class RGWEnv;

/* Namespaced forward declarations. */
namespace rgw {
  namespace auth {
    namespace s3 {
      class AWSBrowserUploadAbstractor;
      class STSEngine;
    }
    class Completer;
  }
  namespace io {
    class BasicClient;
  }
}

// 扩展头按规范名称有序保存，重复值归并到同一键。
using meta_map_t = boost::container::flat_map <std::string, std::string>;

// 保存协议层请求目标和头信息，供路由、签名和转发分别取用。
struct req_info {
  // 借用前端环境，重建请求时仍绑定目标自己的环境。
  const RGWEnv *env;
  // 保存分类后的查询项，独立于未解析的参数串。
  RGWHTTPArgs args;
  // 归一化的扩展头，同名值可用逗号合并。
  meta_map_t x_meta_map;
  // 对匹配加密前缀的头另存原值。
  meta_map_t crypt_attribute_map;

  // 从主机头中去掉数字端口后的名称。
  std::string host;
  // 借用方法字符串，转发副本也只复制指针。
  const char *method = nullptr;
  // 脚本入口缺失时可使用网关配置。
  std::string script_uri;
  // 已去掉查询部分的请求路径，路由仍可能改写。
  std::string request_uri;
  // 预处理在虚拟主机改写前留存的第四版签名路径。
  std::string request_uri_aws4;
  // 保存路由选择后的有效路径，转发时优先采用。
  std::string effective_uri;
  // 优先取请求目标首个问号之后的内容，无问号时才取 QUERY_STRING。
  std::string request_params;
  // 保存主机匹配得到的服务域名。
  std::string domain;
  // 请求指定的存储类别，供目标放置选择使用。
  std::string storage_class;

  // 从环境取方法、路径、查询和主机，尚未完成身份认证。
  req_info(CephContext *cct, const RGWEnv *env);
  // 转发时复制参数表和选定路径，保留目标环境，不复制源请求的原始查询串。
  void rebuild_from(const req_info& src);
  // 重新收集扩展头，可选地向调用方报告异常元数据名称。
  void init_meta_info(const DoutPrefixProvider *dpp, bool *found_bad_meta, const int prot_flags);
};

// 暂存认证前还不能最终确定租户归属的桶名。
struct req_init_state {
  /* Keeps [[tenant]:]bucket until we parse the token. */
  // 目标桶暂时保留可能存在的租户前缀。
  std::string url_bucket;
  // 复制源桶与目标桶分别解析。
  std::string src_bucket;
};

#include "rgw_auth.h"

class RGWObjectCtx;

/** Store all the state necessary to complete and respond to an HTTP request*/
// 一次请求的共享上下文贯穿前端、认证、鉴权、执行和错误回包。
struct req_state : DoutPrefixProvider {
  // 借用进程上下文读取网关配置。
  CephContext *cct;
  // 服务集合由外层持有，必须覆盖本次请求的生命周期。
  const RGWProcessEnv& penv;
  // 前端提供的客户端读写接口，由预处理绑定。
  rgw::io::BasicClient *cio{nullptr};
  // REST 预处理把方法文本映射为此枚举，供处理器选择具体操作。
  http_op op{OP_UNKNOWN};
  // 具体网关操作类型可进一步区分同一方法的不同用途。
  RGWOpType op_type{};
  // 持有本次请求使用的限流器，扣减和退还操作令牌时使用同一实例。
  std::shared_ptr<RateLimiter> ratelimit_data;
  // 保存本次采用的用户级速率预算。
  RGWRateLimitInfo user_ratelimit;
  // 桶级预算独立于用户级预算。
  RGWRateLimitInfo bucket_ratelimit;
  // 账户级预算可覆盖同账户下多个用户。
  RGWRateLimitInfo account_ratelimit;
  // 限流器估算的重试秒数，调度阶段直接拒绝时仍为零，错误回包省略 Retry-After。
  int64_t ratelimit_retry_after{0};
  // 以桶标记区分限流计数目标。
  std::string ratelimit_bucket_marker;
  // 保存用户计量键，桶级拒绝时可据此归还令牌。
  std::string ratelimit_user_name;
  // 标记响应正文是否已开始组织。
  bool content_started{false};
  // 默认纯文本，协议处理器可以重新选择。
  RGWFormat format{RGWFormat::PLAIN};
  // 请求持有当前格式化器，析构时负责释放。
  ceph::Formatter *formatter{nullptr};
  // 解码路径供资源解析使用，预处理会拒绝内嵌零字节。
  std::string decoded_uri;
  // 供处理器记录相对请求路径。
  std::string relative_uri;
  // 借用请求长度的文本表示，缺失时可为空。
  const char *length{nullptr};
  // 解析后的请求体字节数，与对象总大小分开。
  int64_t content_length{0};
  // 从通用请求头提取的待保存属性。
  std::map<std::string, std::string> generic_attrs;
  // 内部结果、协议状态和消息在失败路径汇合于此。
  rgw_err err;
  // 是否需要处理客户端等待继续发送正文的请求。
  bool expect_cont{false};
  // 目标对象大小，以字节计。
  uint64_t obj_size{0};
  // 单独累计远程直接内存访问传输的字节数。
  uint64_t rdma_bytes_transferred{0};
  // 从请求环境复制的操作记录开关。
  bool enable_ops_log;
  // 从请求环境复制的用量记录开关。
  bool enable_usage_log;
  // 单独收集对象查询操作的用量。
  rgw_s3select_usage_data s3select_usage;
  // 请求侧用字节保存委托模式，传给权限基类时会转换为布尔值。
  uint8_t defer_to_bucket_acls;
  // 身份可使用的传统权限位上限，初始没有授予任何位。
  uint32_t perm_mask{0};

  /* Set once when url_bucket is parsed and not violated thereafter. */
  // 从请求地址确定的账户名称，后续阶段复用同一结果。
  std::string account_name;

  // 解析后的目标桶租户。
  std::string bucket_tenant;
  // 目标桶名也可能随错误正文返回。
  std::string bucket_name;
  // 请求指定的逻辑对象名和版本实例。
  rgw_obj_key object_key; // requested object name and version id

  /* bucket is only created in rgw_build_bucket_policies() and should never be
   * overwritten */
  // 请求独占策略加载阶段建立的桶句柄。
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 当前目标对象由请求持有，鉴权使用其键构造资源名。
  std::unique_ptr<rgw::sal::Object> object;
  // 复制源可能属于不同租户。
  std::string src_tenant_name;
  // 源桶名独立于写入目标。
  std::string src_bucket_name;
  // 复制源也可指定具体版本。
  rgw_obj_key src_object_key; // requested source object name and version id
  // 独立持有源对象以同时核对源读和目标写权限。
  std::unique_ptr<rgw::sal::Object> src_object;
  // 保存桶授权表的所有者，桶级跨账户判断用它与认证身份比较。
  ACLOwner bucket_owner;
  // Resource owner for the authenticated identity, initialized in authorize()
  // 认证身份对应的资源所有者，可能与桶主不同。
  ACLOwner owner;

  // 保存目标区域组的名称。
  std::string zonegroup_name;
  // 永久重定向可用区域组端点拼接地址。
  std::string zonegroup_endpoint;
  // 显式指定的桶实例用于区分同名桶的不同代。
  std::string bucket_instance_id;
  // 负一代表请求未指定实例分片。
  int bucket_instance_shard_id{-1};
  // 本地缺失时可将原本的未找到响应改为跨区重定向。
  std::string redirect_zone_endpoint;

  // 已生成的完整跳转地址优先于临时拼接。
  std::string redirect;

  // 当前桶元数据的修改时刻。
  real_time bucket_mtime;
  // 保存读取的桶属性，含策略与访问限制的编码。
  std::map<std::string, ceph::bufferlist> bucket_attrs;
  // 区分已创建桶句柄与已确认桶存在。
  bool bucket_exists{false};
  // 记录写入目标最终采用的放置规则。
  rgw_placement_rule dest_placement;

  // 扩展头归集发现异常名称时置位。
  bool has_bad_meta{false};

  // 请求独占当前用户句柄，身份对象另行持有。
  std::unique_ptr<rgw::sal::User> user;

  // 认证结果与仍需验证的正文信息跟随请求流转。
  struct {
    /* TODO(rzarzynski): switch out to the static_ptr for both members. */

    /* Object having the knowledge about an authenticated identity and allowing
     * to apply it during the authorization phase (verify_permission() methods
     * of a given RGWOp). Thus, it bounds authentication and authorization steps
     * through a well-defined interface. For more details, see rgw_auth.h. */
    // 保存认证后供各操作判断主体和所有权的身份。
    std::unique_ptr<rgw::auth::Identity> identity;

    // AWS4 正文校验前先移出共享指针，即使校验失败，再次进入也不会从请求取到同一验证器。
    std::shared_ptr<rgw::auth::Completer> completer;

    /* A container for credentials of the S3's browser upload. It's necessary
     * because: 1) the ::authenticate() method of auth engines and strategies
     * take req_state only; 2) auth strategies live much longer than RGWOps -
     * there is no way to pass additional data dependencies through ctors. */
    // 表单上传操作写入凭据，认证组件在同一次请求中读取。
    class {
      /* Writer. */
      friend class RGWPostObj_ObjStore_S3;
      /* Reader. */
      friend class rgw::auth::s3::AWSBrowserUploadAbstractor;
      friend class rgw::auth::s3::STSEngine;

      // 表单中指明的访问标识。
      std::string access_key;
      // 客户端提交的策略签名。
      std::string signature;
      // 表单声明的签名算法。
      std::string x_amz_algorithm;
      // 第四版签名凭据包含访问标识和适用范围。
      std::string x_amz_credential;
      // 用于签名的请求日期。
      std::string x_amz_date;
      // 临时凭据携带的安全令牌。
      std::string x_amz_security_token;
      // 保存参与验签的编码策略内容。
      ceph::bufferlist encoded_policy;
    } s3_postobj_creds;
  } auth;

  // 用户级授权表可作为桶授权的后备来源。
  RGWAccessControlPolicy user_acl;
  // 桶级授权表还可参与对象权限委托。
  RGWAccessControlPolicy bucket_acl;
  // 对象表中的所有者优先用于判断对象跨账户访问。
  RGWAccessControlPolicy object_acl;

  // 策略条件使用的环境与前端原始环境变量分开维护。
  rgw::IAM::Environment env;
  // 可选桶资源策略，缺失只表示该来源未表态。
  boost::optional<rgw::IAM::Policy> iam_policy;
  // PublicAccessBlock configuration that applies to this request
  // 当前请求实际采用的公开访问限制。
  PublicAccessBlockConfiguration public_access_block;
  // 默认写入者拥有对象，桶主强制模式下跳过对象表授权。
  rgw::s3::ObjectOwnership bucket_object_ownership = rgw::s3::ObjectOwnership::ObjectWriter;
  // 身份侧的策略集合，与资源策略和会话限制分开求值。
  std::vector<rgw::IAM::Policy> iam_identity_policies;

  /* Is the request made by an user marked as a system one?
   * Being system user means we also have the admin status. */
  // 标记已识别的系统请求，操作权限覆盖另查认证身份。
  bool system_request{false};

  // 保存预定义授权方案的名称。
  std::string canned_acl;
  // 标记是否显式携带授权头。
  bool has_acl_header{false};
  // 授权表曾放行时置位，后续检查不会在入口自动清零。
  bool granted_by_acl{false};
  // 区分复制源是否位于本地。
  bool local_source{false}; /* source is local */

  // 协议组合决定错误映射、响应包装和扩展头转换。
  int prot_flags{0};

  /* Content-Disposition override for TempURL of Swift API. */
  // Swift 临时地址可指定下载时使用的内容处置方式。
  struct {
    // 显式覆盖值优先于默认选择。
    std::string override;
    // 未提供覆盖值时可采用的后备值。
    std::string fallback;
  } content_disp;

  // 错误正文中的主机标识。
  std::string host_id;

  // 保存本次协议输入，鉴权从中读取请求头和参数。
  req_info info;
  // 认证前暂存的名称在身份确定后再解析。
  req_init_state init_state;

  // 同一粗粒度实时时钟用于记录起点和计算经过时间。
  using Clock = ceph::coarse_real_clock;
  // 请求上下文构造时记录的起始时刻。
  Clock::time_point time;

  // 每次查询都按当前时刻重新计算耗时。
  Clock::duration time_elapsed() const { return Clock::now() - time; }

  // 记录请求所采用的协议方言。
  std::string dialect;
  // 保存网关分配的请求标识文本。
  std::string req_id;
  // 事务标识非空时作为错误正文的请求号。
  std::string trans_id;
  // 前端传入的数值编号，与文本标识分开保存。
  uint64_t id;

  // 本次对象操作携带的标签集合。
  RGWObjTags tagset;

  // 仅在多因素验证通过后标记成功。
  bool mfa_verified{false};

  /// optional coroutine context
  // 可选协程挂起上下文，默认没有挂起能力。
  optional_yield yield{null_yield};

  //token claims from STS token for ops log (can be used for Keystone token also)
  std::vector<std::string> token_claims;

  // 临时会话策略在身份授权之外施加限制。
  std::vector<rgw::IAM::Policy> session_policies;

  jspan_ptr trace;
  bool trace_enabled = false;

  //Principal tags that come in as part of AssumeRoleWithWebIdentity
  // 保存联合身份会话传入的主体标签，供条件判断使用。
  std::vector<std::pair<std::string, std::string>> principal_tags;

  // 绑定进程服务和前端环境，按请求初始化配置和时间。
  req_state(CephContext* _cct, const RGWProcessEnv& penv, RGWEnv* e, uint64_t id);
  // 释放格式化器，独占句柄随成员析构。
  ~req_state();


  // 交换所有权，传入引用会接收请求此前持有的用户。
  void set_user(std::unique_ptr<rgw::sal::User>& u) { user.swap(u); }
  // 依据协议状态范围判断，重定向不算错误。
  bool is_err() const { return err.is_err(); }

  // implements DoutPrefixProvider
  std::ostream& gen_prefix(std::ostream& out) const override;
  CephContext* get_cct() const override { return cct; }
  unsigned get_subsys() const override { return ceph_subsys_rgw; }
};

// 按当前协议映射内部结果，允许传空请求。
void set_req_state_err(req_state*, int);
// 同时附带消息，Swift 对非空消息采用特殊处理。
void set_req_state_err(req_state*, int, const std::string&);
// 只填充错误记录，协议标志由调用方明确传入。
void set_req_state_err(struct rgw_err&, int, const int);
// 用当前格式化器组织错误正文，不直接发送网络响应。
void dump(req_state*);

/** Store basic data on bucket */
// 桶目录项保存列举所需摘要，避免逐桶加载完整实例。
struct RGWBucketEnt {
  // 桶目录中的资源标识。
  rgw_bucket bucket;
  // 对象逻辑大小之和，以字节计。
  size_t size;
  // 各对象按粒度取整后的累计字节数。
  size_t size_rounded;
  // 编码保留创建时刻的完整值和旧秒数。
  ceph::real_time creation_time;
  // 修改时刻未单独写入下方二进制格式。
  ceph::real_time modification_time;
  // 桶内对象数，与分片数量无关。
  uint64_t count;

  /* The placement_rule is necessary to calculate per-storage-policy statics
   * of the Swift API. Although the info available in RGWBucketInfo, we need
   * to duplicate it here to not affect the performance of buckets listing. */
  // 冗余保存放置规则以便按存储策略归类统计。
  rgw_placement_rule placement_rule;

  // 空目录项的大小和对象数均从零开始。
  RGWBucketEnt()
    : size(0),
      size_rounded(0),
      count(0) {
  }
  // 复制时保留整份目录摘要。
  RGWBucketEnt(const RGWBucketEnt&) = default;
  // 移动时转交桶标识和放置规则等成员。
  RGWBucketEnt(RGWBucketEnt&&) = default;
  // 从用户目录条目接管桶信息并复制统计值。
  explicit RGWBucketEnt(const rgw_user& u, cls_user_bucket_entry&& e)
    : bucket(u, std::move(e.bucket)),
      size(e.size),
      size_rounded(e.size_rounded),
      creation_time(e.creation_time),
      count(e.count) {
  }

  // 赋值时连同统计和时间字段一起替换。
  RGWBucketEnt& operator=(const RGWBucketEnt&) = default;

  // 转回用户目录结构，只传递两种结构共同使用的字段。
  void convert(cls_user_bucket_entry *b) const {
    bucket.convert(&b->bucket);
    b->size = size;
    b->size_rounded = size_rounded;
    b->creation_time = creation_time;
    b->count = count;
  }

  // 新版仍保留空桶名槽位和旧秒级时间，完整桶标识另写。
  void encode(bufferlist& bl) const {
    ENCODE_START(7, 5, bl);
    // 大小统一用六十四位编码，旧时间槽仍按三十二位写入。
    uint64_t s = size;
    // issue tracked here: https://tracker.ceph.com/issues/61160
    // coverity[store_truncates_time_t:SUPPRESS]
    __u32 mt = ceph::real_clock::to_time_t(creation_time);
    std::string empty_str;  // originally had the bucket name here, but we encode bucket later
    encode(empty_str, bl);
    encode(s, bl);
    encode(mt, bl);
    encode(count, bl);
    encode(bucket, bl);
    // 尾部依次补齐取整大小、精确时间和放置规则。
    s = size_rounded;
    encode(s, bl);
    encode(creation_time, bl);
    encode(placement_rule, bl);
    ENCODE_FINISH(bl);
  }
  // 按引入版本恢复目录项，缺字段时沿用兼容值。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(7, 5, 5, bl);
    __u32 mt;
    uint64_t s;
    std::string empty_str;  // backward compatibility
    // 先消费旧桶名占位和基础统计。
    decode(empty_str, bl);
    decode(s, bl);
    decode(mt, bl);
    size = s;
    // 第六版前只能从旧秒数重建创建时间。
    if (struct_v < 6) {
      creation_time = ceph::real_clock::from_time_t(mt);
    }
    // 对象数和完整桶标识分别从第二、三版起出现。
    if (struct_v >= 2)
      decode(count, bl);
    if (struct_v >= 3)
      decode(bucket, bl);
    // 未单独存取整大小时沿用刚读出的原始大小。
    if (struct_v >= 4)
      decode(s, bl);
    size_rounded = s;
    // 新版再读取完整创建时间和放置规则。
    if (struct_v >= 6)
      decode(creation_time, bl);
    if (struct_v >= 7)
      decode(placement_rule, bl);
    DECODE_FINISH(bl);
  }
  // 输出目录统计时沿用旧时间字段名称。
  void dump(Formatter *f) const;
  static std::list<RGWBucketEnt> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWBucketEnt)

// 缓存引用同时记录查找位置和观察到的代数。
struct rgw_cache_entry_info {
  // 定位被引用的缓存条目。
  std::string cache_locator;
  // 区分同一位置前后不同的缓存内容。
  uint64_t gen;

  // 尚未关联条目时从第零代开始。
  rgw_cache_entry_info() : gen(0) {}
};

inline std::ostream& operator<<(std::ostream& out, const rgw_obj &o) {
  return out << o.bucket.name << ":" << o.get_oid();
}

// 分段上传初始化时保存目标放置、保留要求和校验选项。
struct multipart_upload_info
{
  // 后续各段使用上传初始化确定的放置规则。
  rgw_placement_rule dest_placement;
  //object lock
  // 表示是否提供保留期，与保留内容分开编码。
  bool obj_retention_exist{false};
  // 表示是否提供法律保留，区别于显式关闭。
  bool obj_legal_hold_exist{false};
  // 保存保留模式及截止时间。
  RGWObjectRetention obj_retention;
  // 保存法律保留状态。
  RGWObjectLegalHold obj_legal_hold;
  // 未协商算法时默认无校验类型。
  rgw::cksum::Type cksum_type {rgw::cksum::Type::none};
  // 校验附加选项独立于算法编号。
  uint16_t cksum_flags{rgw::cksum::Cksum::FLAG_CKSUM_NONE};

  // 存在标志和两项保留内容都会写入，不能按标志跳读。
  void encode(bufferlist& bl) const {
    ENCODE_START(4, 1, bl);
    encode(dest_placement, bl);
    encode(obj_retention_exist, bl);
    encode(obj_legal_hold_exist, bl);
    encode(obj_retention, bl);
    encode(obj_legal_hold, bl);
    // 算法以十六位数值存储，随后写入选项位。
    uint16_t ct{uint16_t(cksum_type)};
    encode(ct, bl);
    encode(cksum_flags, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本逐步恢复上传初始化时的约束。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(4, 1, 1, bl);
    decode(dest_placement, bl);
    // 第二版才开始同时记录两种对象保护。
    if (struct_v >= 2) {
      decode(obj_retention_exist, bl);
      decode(obj_legal_hold_exist, bl);
      decode(obj_retention, bl);
      decode(obj_legal_hold, bl);
      // 第三版有算法，第四版才追加选项位。
      if (struct_v >= 3) {
	uint16_t ct;
	decode(ct, bl);
	cksum_type = rgw::cksum::Type(ct);
	if (struct_v >= 4) {
	  decode(cksum_flags, bl);
	}
      }
    } else {
      // 首版只有目标放置，明确清除两个存在标志。
      obj_retention_exist = false;
      obj_legal_hold_exist = false;
    }
    DECODE_FINISH(bl);
  }

  void dump(Formatter *f) const {
    dest_placement.dump(f);
  }

  static std::list<multipart_upload_info> generate_test_instances() {
    std::list<multipart_upload_info> o;
    o.emplace_back();
    o.emplace_back();
    o.back().dest_placement.name = "dest_placement";
    o.back().dest_placement.storage_class = "dest_storage_class";
    return o;
  }
};
WRITE_CLASS_ENCODER(multipart_upload_info)

// 仅空指针使用默认值，其他文本只有命中肯定词才为真。
static inline int rgw_str_to_bool(const char *s, int def_val)
{
  if (!s)
    return def_val;

  return (strcasecmp(s, "true") == 0 ||
          strcasecmp(s, "on") == 0 ||
          strcasecmp(s, "yes") == 0 ||
          strcasecmp(s, "1") == 0);
}

// 用下划线连接原前缀和指定长度的随机字母数字串。
inline void
append_rand_alpha(
    CephContext* cct,
    const std::string& src,
    std::string& dest,
    int len)
{
  dest = fmt::format("{}_{}", src, gen_rand_alphanumeric(cct, len));
}

// 按一千零二十四字节向上取整，返回千字节数。
static inline uint64_t rgw_rounded_kb(uint64_t bytes)
{
  return (bytes + 1023) / 1024;
}

// 对象按四千零九十六字节边界向上对齐，结果仍是字节。
static inline uint64_t rgw_rounded_objsize(uint64_t bytes)
{
  return ((bytes + 4095) & ~4095);
}

// 先按对象粒度对齐，再换算成千字节。
static inline uint64_t rgw_rounded_objsize_kb(uint64_t bytes)
{
  return ((bytes + 4095) & ~4095) / 1024;
}

/* implement combining step, S3 header canonicalization;  k is a
 * valid header and in lc form */
// 相同小写头名的多个值按逗号合并。
void rgw_add_amz_meta_header(
  meta_map_t& x_meta_map,
  const std::string& k,
  const std::string& v);

// 丢弃、覆盖或追加由调用方选择，丢弃对缺键也不插入。
enum rgw_set_action_if_set {
  DISCARD=0, OVERWRITE, APPEND
};

// 返回操作前是否已有该头，与本次是否发生写入无关。
bool rgw_set_amz_meta_header(
  meta_map_t& x_meta_map,
  const std::string& k,
  const std::string& v, rgw_set_action_if_set f);

// 只剥去成对外层引号，容许闭引号后有空格。
extern std::string rgw_string_unquote(const std::string& s);
// 将逗号分隔输入拆到调用方的字符串数组。
extern void parse_csv_string(const std::string& ival, std::vector<std::string>& ovals);
// 按第一个等号分离键和值，缺等号时报错。
extern int parse_key_value(const std::string& in_str, std::string& key, std::string& val);
// 自定义分隔符命中后只跳过一个字节。
extern int parse_key_value(const std::string& in_str, const char *delim, std::string& key, std::string& val);

// 返回借用视图对，缺分隔符时没有结果。
extern boost::optional<std::pair<std::string_view,std::string_view>>
parse_key_value(const std::string_view& in_str,
                const std::string_view& delim);
// 借用输入按默认等号切分，调用者须保留原串。
extern boost::optional<std::pair<std::string_view,std::string_view>>
parse_key_value(const std::string_view& in_str);

// 配对文本名称与组合后要置入的标志位。
struct rgw_name_to_flag {
  // 空指针表示映射表结束。
  const char *type_name;
  // 名称匹配时按位合入结果。
  uint32_t flag;
};

/** time parsing */
// 接受 HTTP 日期或扩展时间格式，均失败返回参数错误。
extern int parse_time(const char *time_str, real_time *time);
// 尝试多种历史 HTTP 日期写法。
extern bool parse_rfc2616(const char *s, struct tm *t);
// 可选择紧凑日期，整秒输入不会写入可选纳秒指针。
extern bool parse_iso8601(const char *s, struct tm *t, uint32_t *pns = NULL, bool extended_format = true);
// 返回去掉两端空白的独立字符串。
extern std::string rgw_trim_whitespace(const std::string& src);
// 返回借用底层存储的裁剪视图。
extern std::string_view rgw_trim_whitespace(const std::string_view& src);
// 先去首尾空白，再剥一对双引号。
extern std::string rgw_trim_quotes(const std::string& val);

// 按给定缓冲区容量输出带毫秒的零时区时间。
extern void rgw_to_iso8601(const real_time& t, char *dest, int buf_size);
// 将同一时间表示写入字符串。
extern void rgw_to_iso8601(const real_time& t, std::string *dest);
// 采用时间对象自身的传统日期格式。
extern std::string rgw_to_asctime(const utime_t& t);

// 抽取授权必需的共享输入，使无完整请求的调用方也能提供权限条件。
struct perm_state_base {
  // 借用配置上下文判断是否启用 Swift 授权。
  CephContext *cct;
  // 借用策略条件环境，必须在求值期间保持有效。
  const rgw::IAM::Environment& env;
  // 认证主体由外部持有，授权期间需可用。
  rgw::auth::Identity *identity;
  // 按值保存桶信息，所有权与付费判断读取此副本。
  const RGWBucketInfo bucket_info;
  // 决定对象表是否参与授权。
  rgw::s3::ObjectOwnership bucket_object_ownership;
  // 用于传统授权路径的权限位上限。
  int perm_mask;
  // 此处只保留布尔值，传入模式二也会变为一，无法再与模式二相等。
  bool defer_to_bucket_acls;
  // 保存当前适用的公开访问阻止设置。
  PublicAccessBlockConfiguration public_access_block;

  // 环境与身份按引用或指针借用，桶及限制配置复制到本次检查中。
  perm_state_base(CephContext *_cct,
                  const rgw::IAM::Environment& _env,
                  rgw::auth::Identity *_identity,
                  const RGWBucketInfo& _bucket_info,
                  rgw::s3::ObjectOwnership bucket_object_ownership,
                  int _perm_mask,
                  // 此形参已将请求中的多值模式收窄为开关。
                  bool _defer_to_bucket_acls,
                  PublicAccessBlockConfiguration _public_access_block = {}) :
                                                cct(_cct),
                                                env(_env),
                                                identity(_identity),
                                                bucket_info(_bucket_info),
                                                bucket_object_ownership(bucket_object_ownership),
                                                perm_mask(_perm_mask),
                                                defer_to_bucket_acls(_defer_to_bucket_acls),
                                                public_access_block(_public_access_block)
  {}

  // 支持通过基类释放派生权限上下文。
  virtual ~perm_state_base() {}

  // 返回可为空的来源头，供桶表匹配。
  virtual const char *get_referer() const = 0;
  // 请求适配器对缺项返回假、非法值返回空选项，付费检查仅接受真。
  virtual std::optional<bool> get_request_payer() const = 0; /*
                                                              * empty state means that request_payer param was not passed in
                                                              */

};

// 没有前端请求时由调用者直接提供来源和付费选择。
struct perm_state : public perm_state_base {
  // 借用来源字符串，生命周期由调用方保证。
  const char *referer;
  // 只保存是否同意付费，无法另表非法输入。
  bool request_payer;

  // 复用基类权限条件，公开访问设置采用默认参数。
  perm_state(CephContext *_cct,
             const rgw::IAM::Environment& _env,
             rgw::auth::Identity *_identity,
             const RGWBucketInfo& _bucket_info,
             rgw::s3::ObjectOwnership bucket_object_ownership,
             int _perm_mask,
             bool _defer_to_bucket_acls,
             const char *_referer,
             bool _request_payer) : perm_state_base(_cct,
                                                    _env,
                                                    _identity,
                                                    _bucket_info,
                                                    bucket_object_ownership,
                                                    _perm_mask,
                                                    _defer_to_bucket_acls),
                                    referer(_referer),
                                    request_payer(_request_payer) {}

  // 直接返回构造时传入的来源指针。
  const char *get_referer() const override {
    return referer;
  }

  // 包装已知布尔值，返回的选项始终有值。
  std::optional<bool> get_request_payer() const override {
    return request_payer;
  }
};

/* A Keystone identity whose role tier caps its implicit permissions
 * (a project reader or an implicit-deny role). The identity-type check
 * matters: Swift read-only subusers of local users also carry a reduced
 * perm_mask but must not be treated as capped Keystone identities. */
// 只有 Keystone 身份且掩码受限时才启用特殊所有者限制。
bool is_capped_keystone_identity(uint32_t perm_mask,
                                 const rgw::auth::Identity& identity);

/* Can this owner perform this operation?
 *
 * Returns true when the identity owns the resource and its permission mask
 * allows the requested permission. A normal owner has full control, so
 * anything passes. A capped identity (a Keystone reader or implicit-deny
 * role) is limited to what its mask allows: reads pass, writes do not.
 *
 * This is the one place an owner grant checks the cap. A policy that allows
 * the user runs earlier and can still grant more. */
// 先要求资源归属匹配，再检查受限所有者的权限位。
bool verify_owner_permission(const rgw::auth::Identity& identity,
                             uint32_t perm_mask,
                             const rgw_owner& owner, uint32_t perm);

/** Check if the req_state's user has the necessary permissions
 * to do the requested action  */
// 在掩码内查桶表和用户表，可选地记录表授权成功。
bool verify_bucket_permission_no_policy(
  const DoutPrefixProvider* dpp,
  const perm_state_base * const s,
  const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl,
  const int perm, bool* granted_by_acl = nullptr);

// 用户级回退排除角色，空表快捷许可仍受 Keystone 上限约束。
bool verify_user_permission_no_policy(const DoutPrefixProvider* dpp,
                                      struct perm_state_base * const s,
                                      const RGWAccessControlPolicy& user_acl,
                                      const int perm);

// 依据委托和所有权模式选择可用授权表，参数为权限位。
bool verify_object_permission_no_policy(const DoutPrefixProvider* dpp,
                                        struct perm_state_base * const s,
					const RGWAccessControlPolicy& user_acl,
					const RGWAccessControlPolicy& bucket_acl,
					const RGWAccessControlPolicy& object_acl,
					const int perm,
                                        bool *granted_by_acl = nullptr);

// determine whether a request is allowed or denied within an account
// 分别指定身份与资源侧的匹配目标，返回允许、拒绝或未决。
rgw::IAM::Effect evaluate_iam_policies(
    const DoutPrefixProvider* dpp,
    const rgw::IAM::Environment& env,
    const rgw::auth::Identity& identity,
    bool account_root, uint64_t op,
    const rgw::ARN& identity_arn,
    boost::optional<const rgw::ARN&> resource_arn,
    const boost::optional<rgw::IAM::Policy>& resource_policy,
    const std::vector<rgw::IAM::Policy>& identity_policies,
    const std::vector<rgw::IAM::Policy>& session_policies,
    bool cross_account);

// 默认要求策略允许，账户身份即使传假也会强制此要求。
bool verify_user_permission(const DoutPrefixProvider* dpp,
                            req_state * const s,
                            const rgw::ARN& res,
                            const uint64_t op,
                            bool mandatory_policy=true);
// 直接对请求用户表检查权限位，不评估策略。
bool verify_user_permission_no_policy(const DoutPrefixProvider* dpp,
                                      req_state * const s,
                                      int perm);
// evaluate permissions on a non-s3 resource like a notification topic
// or role trust policy
// 通用资源跨账户求值保留未决，调用方可区分显式拒绝。
rgw::IAM::Effect evaluate_resource_permission(
    const DoutPrefixProvider* dpp,
    const rgw::IAM::Environment& env,
    const rgw::auth::Identity& identity,
    uint64_t op,
    const rgw::ARN& identity_arn,
    boost::optional<const rgw::ARN&> resource_arn,
    const rgw_owner& resource_owner,
    const boost::optional<rgw::IAM::Policy>& resource_policy,
    const std::vector<rgw::IAM::Policy>& identity_policies,
    const std::vector<rgw::IAM::Policy>& session_policies);

// verify permissions on a non-s3 resource like a notification topic
// or role trust policy
// 只接受明确允许，未决也返回假。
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
    const std::vector<rgw::IAM::Policy>& session_policies);

// 按传入授权来源做一轮桶判断，调用方负责拆分跨账户检查。
bool verify_bucket_permission(const DoutPrefixProvider* dpp,
                              const perm_state_base * const s,
                              const rgw::ARN& arn,
                              bool account_root,
                              const RGWAccessControlPolicy& user_acl,
                              const RGWAccessControlPolicy& bucket_acl,
			      const boost::optional<rgw::IAM::Policy>& bucket_policy,
                              const std::vector<rgw::IAM::Policy>& identity_policies,
                              const std::vector<rgw::IAM::Policy>& session_policies,
                              const uint64_t op,
                              bool cross_account,
                              bool *granted_by_acl = nullptr);
// 使用显式策略和授权表，先核验请求中的期望桶主。
bool verify_bucket_permission(
  const DoutPrefixProvider* dpp,
  req_state * const s,
  const rgw::ARN& arn,
  const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl,
  const boost::optional<rgw::IAM::Policy>& bucket_policy,
  const std::vector<rgw::IAM::Policy>& identity_policies,
  const std::vector<rgw::IAM::Policy>& session_policies,
  const uint64_t op);
// 普通 PUT 用此重载检查目标写权限，资源名指向对象，授权表和策略取自请求。
bool verify_bucket_permission(const DoutPrefixProvider* dpp, req_state* s,
                              const rgw::ARN& arn, uint64_t op);
// 从请求桶派生资源名，缺桶时拒绝。
bool verify_bucket_permission(const DoutPrefixProvider* dpp,
                              req_state* s, uint64_t op);
// 用给定授权表直接核验桶权限，此重载不检查付费声明。
bool verify_bucket_permission_no_policy(
  const DoutPrefixProvider* dpp,
  req_state * const s,
  const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl,
  const int perm);
// 使用请求自带授权表时先检查桶付费要求。
bool verify_bucket_permission_no_policy(const DoutPrefixProvider* dpp,
                                        req_state * const s,
					const int perm);
// 对指定对象和授权来源判断操作，跨账户归属优先取对象所有者。
extern bool verify_object_permission(
  const DoutPrefixProvider* dpp,
  req_state * const s,
  const rgw_obj& obj,
  const RGWAccessControlPolicy& user_acl,
  const RGWAccessControlPolicy& bucket_acl,
  const RGWAccessControlPolicy& object_acl,
  const boost::optional<rgw::IAM::Policy>& bucket_policy,
  const std::vector<rgw::IAM::Policy>& identity_policies,
  const std::vector<rgw::IAM::Policy>& session_policies,
  const uint64_t op);
// 对请求当前桶和对象执行完整的对象权限判断。
extern bool verify_object_permission(const DoutPrefixProvider* dpp, req_state *s, uint64_t op);
// 跳过策略求值，仍检查付费、委托模式和对象授权表。
extern bool verify_object_permission_no_policy(const DoutPrefixProvider* dpp, req_state *s,
					       int perm);
// 绕过治理保留需要授权和显式请求，法律保留另查。
extern int verify_object_lock(
  const DoutPrefixProvider* dpp,
  const rgw::sal::Attrs& attrs,
  const bool bypass_perm,
  const bool bypass_governance_mode);

/** Convert an input URL into a sane object name
 * by converting %-escaped std::strings into characters, etc*/
// 将单个字节转为百分号编码并追加。
extern void rgw_uri_escape_char(char c, std::string& dst);
// 查询模式将加号还原为空格，路径模式遇原始问号后切换。
extern std::string url_decode(const std::string_view& src_str,
                              bool in_query = false);
// 向现有结果追加编码，默认连斜杠也转义。
extern void url_encode(const std::string& src, std::string& dst,
                       bool encode_slash = true);
// 创建新串返回相同编码结果。
extern std::string url_encode(const std::string& src, bool encode_slash = true);
// 按协议优先级移除一个匹配片段，可能保留后续站点前缀。
extern std::string url_remove_prefix(const std::string& url); // Removes http, https and www from url
// 覆盖输出并转义路径中的点和斜杠。
extern void path_encode(const std::string& src, std::string& dst);
// 返回独立的完整路径编码。
extern std::string path_encode(const std::string& src);
// 路径还原沿用通用解码器的查询切换规则。
static inline std::string path_decode(const std::string_view& src_str,
                              bool in_query = false)
{
  return url_decode(src_str, in_query);
}
/* destination should be CEPH_CRYPTO_HMACSHA1_DIGESTSIZE bytes long */
// 按显式长度读取密钥和消息，目标需容纳完整二进制认证码。
extern void calc_hmac_sha1(const char *key, int key_len,
                          const char *msg, int msg_len, char *dest);

// 用两个视图的实际字节数计算并按值返回认证码。
static inline sha1_digest_t
calc_hmac_sha1(const std::string_view& key, const std::string_view& msg) {
  sha1_digest_t dest;
  calc_hmac_sha1(key.data(), key.size(), msg.data(), msg.size(),
                 reinterpret_cast<char*>(dest.v));
  return dest;
}

/* destination should be CEPH_CRYPTO_HMACSHA256_DIGESTSIZE bytes long */
// 将固定长度的二进制认证码写入调用方缓冲区。
extern void calc_hmac_sha256(const char *key, int key_len,
                             const char *msg, int msg_len,
                             char *dest);

// 由返回对象提供输出空间，输入可包含零字节。
static inline sha256_digest_t
calc_hmac_sha256(const char *key, const int key_len,
                 const char *msg, const int msg_len) {
  sha256_digest_t dest;
  calc_hmac_sha256(key, key_len, msg, msg_len,
                   reinterpret_cast<char*>(dest.v));
  return dest;
}

// 视图输入无需额外终止符，长度按各自视图传递。
static inline sha256_digest_t
calc_hmac_sha256(const std::string_view& key, const std::string_view& msg) {
  sha256_digest_t dest;
  calc_hmac_sha256(key.data(), key.size(),
                   msg.data(), msg.size(),
                   reinterpret_cast<char*>(dest.v));
  return dest;
}

// 直接把上一轮二进制摘要作为本轮密钥，不经过文本转换。
static inline sha256_digest_t
calc_hmac_sha256(const sha256_digest_t &key,
                 const std::string_view& msg) {
  sha256_digest_t dest;
  calc_hmac_sha256(reinterpret_cast<const char*>(key.v), sha256_digest_t::SIZE,
                   msg.data(), msg.size(),
                   reinterpret_cast<char*>(dest.v));
  return dest;
}

// 动态密钥使用容器当前字节数，消息长度由视图提供。
static inline sha256_digest_t
calc_hmac_sha256(const std::vector<unsigned char>& key,
                 const std::string_view& msg) {
  sha256_digest_t dest;
  calc_hmac_sha256(reinterpret_cast<const char*>(key.data()), key.size(),
                   msg.data(), msg.size(),
                   reinterpret_cast<char*>(dest.v));
  return dest;
}

// 固定数组的全部元素均作为密钥字节参与计算。
template<size_t KeyLenN>
static inline sha256_digest_t
calc_hmac_sha256(const std::array<unsigned char, KeyLenN>& key,
                 const std::string_view& msg) {
  sha256_digest_t dest;
  calc_hmac_sha256(reinterpret_cast<const char*>(key.data()), key.size(),
                   msg.data(), msg.size(),
                   reinterpret_cast<char*>(dest.v));
  return dest;
}

// 一次性计算消息摘要，返回二进制值。
extern sha256_digest_t calc_hash_sha256(const std::string_view& msg);

// 创建分段摘要状态，使用结束时必须关闭。
extern ceph::crypto::SHA256* calc_hash_sha256_open_stream();
// 向有效状态追加指定字节数，调用后可继续输入。
extern void calc_hash_sha256_update_stream(ceph::crypto::SHA256* hash,
                                           const char* msg,
                                           int len);
// 返回十六进制摘要并释放状态，通过传入地址清空句柄。
extern std::string calc_hash_sha256_close_stream(ceph::crypto::SHA256** phash);
// 取出当前摘要后立即换成新状态，供下一段独立计数。
extern std::string calc_hash_sha256_restart_stream(ceph::crypto::SHA256** phash);

// 从文本合成读写删除操作掩码，未知名称不置位。
extern int rgw_parse_op_type_list(const std::string& str, uint32_t *perm);

// 动作允许忽略大小写。
static constexpr uint32_t MATCH_POLICY_ACTION = 0x01;
// 资源名称标志本身不会启用大小写折叠。
static constexpr uint32_t MATCH_POLICY_ARN = 0x02;

// 按冒号推进匹配，模式与输入需要同时耗尽分隔符。
extern bool match_policy(const std::string& pattern, const std::string& input,
                         uint32_t flag);

/*
 * Converts to lowercase with upper after a separator
 *
 * `THIS_KIND_OF_STRING` to `This_Kind_Of_String` and possibly
 * `This-Kind-Of-String` if `convert2dash` is true. Not actually CamelCase
 * as generally understood.
 *
 * \param[in] in Range to transform
 * \param[out] out Output iterator
 * \param[in] convert2dash Transform '_' to '-'
 *
 * \return A structure of input and output iterators, as with std::transform.
 */
// 将头名各段首字符大写，其余小写，可选择统一分隔符。
inline auto
camelcase_dash_transform(
    std::ranges::input_range auto&& in,
    std::output_iterator<char> auto out,
    bool convert2dash = true)
{
  // 把开头视为刚经过分隔符，使首字符也按段首处理。
  bool last_sep = true;
  return std::ranges::transform(
      std::forward<decltype(in)>(in), out, [&last_sep, convert2dash](char c) -> char {
    switch (c) {
    case '_':
    case '-':
      // 两种分隔符都会重启段首状态，开关只改变输出符号。
      last_sep = true;
      return convert2dash ? '-' : c;
    default:
      // 当前字符消耗段首状态，下一普通字符改用小写。
      c = last_sep ? toupper(static_cast<unsigned char>(c)) : tolower(static_cast<unsigned char>(c));
      last_sep = false;
      return c;
    }
  });
}

/*
 * Converts to lowercase with upper after a separator
 *
 * `THIS_KIND_OF_STRING` to `This_Kind_Of_String` and possibly
 * `This-Kind-Of-String` if `convert2dash` is true. Not actually CamelCase
 * as generally understood.
 *
 * \param[in] in Range to transform
 * \param[in] convert2dash Transform '_' to '-'
 *
 * \return Transformed string
 */
// 保留输入，另建同长度的规范头名。
inline std::string
camelcase_dash_http_attr(const std::string& in, bool convert2dash = true)
{
  std::string out;
  out.reserve(in.size());
  // 将逐字符结果追加到预留空间的输出串。
  camelcase_dash_transform(in, std::back_inserter(out), convert2dash);
  return out;
}

/*
 * Converts to lowercase with upper after a separator
 *
 * `THIS_KIND_OF_STRING` to `This_Kind_Of_String` and possibly
 * `This-Kind-Of-String` if `convert2dash` is true. Not actually CamelCase
 * as generally understood.
 *
 * \param[in] in Range to transform
 * \param[in] convert2dash Transform '_' to '-'
 *
 * \return Transformed string move-constructed from 'in'.
 */
// 临时串可原地逐字符改写，再移交结果。
inline std::string
camelcase_dash_http_attr(std::string&& in, bool convert2dash = true)
{
  camelcase_dash_transform(in, in.begin(), convert2dash);
  return std::move(in);
}

/*
 * Converts uppercase to lowercase and underscores to dashes
 *
 * `THIS_KIND_OF_STRING` to `this-kind-of-string`
 *
 * \param[in] in Range to transform
 * \param[out] out Output iterator
 * \param[in] bidirectional Transform '-' to '_'
 *
 * \return A structure of input and output iterators, as with std::transform.
 */
// 产生小写头名，可选择交换原有连字符与下划线。
inline auto
lowercase_dash_transform(
    std::ranges::input_range auto&& in,
    std::output_iterator<char> auto out,
    bool bidirectional = false)
{
  return std::ranges::transform(
      std::forward<decltype(in)>(in), out, [bidirectional](char c) -> char {
        switch (c) {
        // 下划线始终变成连字符。
        case '_':
          return '-';
        // 只有双向模式会反向转换原有的连字符。
        case '-':
          return bidirectional ? '_' : '-';
        default:
          return tolower(static_cast<unsigned char>(c));
        }
      });
}

/*
 * Converts uppercase to lowercase and underscores to dashes
 *
 * `THIS_KIND_OF_STRING` to `this-kind-of-string`
 *
 * \param[in] in String to transform
 * \param[in] bidirectional Transform '-' to '_'
 *
 * \return Transformed string
 */
// 保留原头名，在新串中完成小写规范化。
inline std::string
lowercase_dash_http_attr(const std::string& in, bool bidirectional = false)
{
  std::string out;
  out.reserve(in.size());
  // 按调用方指定的方向处理原分隔符。
  lowercase_dash_transform(in, std::back_inserter(out), bidirectional);
  return out;
}

/*
 * Converts uppercase to lowercase and underscores to dashes
 *
 * `THIS_KIND_OF_STRING` to `this-kind-of-string`
 *
 * \param[in] in String to transform
 * \param[in] bidirectional Transform '-' to '_'
 *
 * \return Transformed string move-constructed from 'in'.
 */
// 就地转换临时头名并移动返回，避免再次复制字符。
inline std::string
lowercase_dash_http_attr(std::string&& in, bool bidirectional = false)
{
  lowercase_dash_transform(in, in.begin(), bidirectional);
  return std::move(in);
}

/*
 * Converts lower to upper and dashes to underscores
 *
 * 'this-kind-of-string' to 'THIS_KIND_OF_STRING'
 *
 * \param[in] in Range to transform
 * \param[out] out Output iterator
 * \param[in] bidirectional Transform '_' to '-'
 *
 * \return A structure of input and output iterators, as with std::transform.
 */
// 将头名转换为大写环境变量形式，可选择双向交换分隔符。
inline auto
uppercase_dash_transform(
    std::ranges::input_range auto&& in,
    std::output_iterator<char> auto out,
    bool bidirectional = false)
{
  return std::ranges::transform(
      std::forward<decltype(in)>(in), out, [bidirectional](char c) -> char {
        switch (c) {
        // 连字符始终转为下划线。
        case '-':
          return '_';
        case '_':
          // 双向模式把原有下划线反向还原成连字符。
          if (bidirectional)
            return '-';
          else
            return toupper(static_cast<unsigned char>(c));
        default:
          return toupper(static_cast<unsigned char>(c));
        }
      });
}

// 初始化供后续网络请求复用的客户端句柄管理设施。
void rgw_setup_saved_curl_handles();
// 清理留存的客户端句柄。
void rgw_release_all_curl_handles();

/// Escape one character with another
///
/// \note This function appends, it does not clear its output.
///
/// \param[in] in Input string
/// \param[in] esc_char Character with which to escape
/// \param[in] special_char Character to be escaped
/// \param[in] out Output iterator to append
///
/// \return New output iterator
// 向输出迭代器追加转义结果并返回新的写入位置。
inline auto
rgw_escape_str(
    std::ranges::input_range auto&& in,
    char esc_char,
    char special_char,
    std::output_iterator<char> auto out)
{
  // 逐字符遍历输入，普通字符只需输出一次。
  for (const auto c : std::forward<decltype(in)>(in)) {
    // 转义符本身也要加前缀，以便反向解析区分字面值。
    if (c == esc_char || c == special_char) {
      *out++ = esc_char;
    }
    *out++ = c;
  }
  return out;
}

/// Unescapes an escaped character
///
/// \note This function appends, it does not clear its output.
///
/// \param[in] in Input string
/// \param[in] esc_char Character with which we escaped
/// \param[in] special_char Character which was to be escaped
/// \param[in] out Output iterator to append
///
/// \return If we encounter `special_char` not preceded by `esc_char`,
///         return a subrange beginning with the next character,
///         otherwise an empty subrange.
// 返回的未消费区间仍指向输入，因此只接受可借用范围或左值。
template <std::ranges::input_range In>
  requires std::ranges::borrowed_range<In> || std::is_lvalue_reference_v<In&&>
inline auto
rgw_unescape_str(
    In&& in,
    char esc_char,
    char special_char,
    std::output_iterator<char> auto out)
{
  // 记录下一字符是否必须按字面值输出。
  bool esc = false;

  auto it = std::ranges::begin(in);
  auto end = std::ranges::end(in);
  // 每轮先推进游标，命中分隔符时剩余区间从其后开始。
  while (it != end) {
    const char c = *it;
    ++it;
    // 未转义的转义符只改变状态，孤立尾符不会写出。
    if (!esc && c == esc_char) {
      esc = true;
      continue;
    }
    // 仅未被转义的特殊字符可以结束本段。
    if (!esc && c == special_char) {
      break;
    }
    // 输出一个字面字符后解除转义状态。
    *out++ = c;
    esc = false;
  }
  // 输入耗尽与分隔符恰在末尾都会得到空区间。
  return std::ranges::subrange{it, end};
}

/// Return a string copy of the given bufferlist with trailing nulls removed
// 将缓冲链复制成文本，只剔除尾部连续的零字节。
static inline std::string rgw_bl_str(const ceph::buffer::list& bl)
{
  // use to_str() instead of c_str() so we don't reallocate a flat bufferlist
  std::string s = bl.to_str();
  // with to_str(), the result may include null characters. trim trailing nulls
  // 每次删除后重新判空，保留中间的零字节。
  while (!s.empty() && s.back() == '\0') {
    s.pop_back();
  }
  return s;
}

// 从缓冲链起点解码一个值，缓冲区异常统一映射为读写错误。
template <typename T>
int decode_bl(const bufferlist& bl, T& t)
{
  auto iter = bl.cbegin();
  try {
    // 使用局部游标，不要求整个缓冲链恰好耗尽。
    decode(t, iter);
  // 只转换缓冲区解码异常，不在此回滚输出对象。
  } catch (buffer::error& err) {
    return -EIO;
  }
  return 0;
}

// 将头名大写并互换两类分隔符，保持字符数量不变。
static inline std::string ys_header_mangle(std::string_view name)
{
  /* can we please stop doing this? */
  std::string out;
  out.reserve(name.length());
  std::transform(std::begin(name), std::end(name),
		 std::back_inserter(out), [](const int c) {
		   return c == '-' ? '_' : c == '_' ? '-' : std::toupper(c);
		 });
  return out;
} /* ys_header_mangle */

// 解析桶名和实例号，可选分片缺失时写入负一。
extern int rgw_bucket_parse_bucket_instance(const std::string& bucket_instance, std::string *bucket_name, std::string *bucket_id, int *shard_id);

// 先按本地配置选择后端，再完成对应的进程初始化。
boost::intrusive_ptr<CephContext>
rgw_global_init(const std::map<std::string,std::string> *defaults,
		    std::vector < const char* >& args,
		    uint32_t module_type, code_environment_t code_env,
		    int flags);


// 用专用释放接口归还异步完成对象的引用。
struct AioCompletionDeleter {
  // 释放调用方引用不表示操作已完成，也不等待回调。
  void operator()(librados::AioCompletion* c) { c->release(); }
};
// 仅托管调用方的完成句柄引用，异步提交时传入的回调参数由调用方另行安排释放。
using aio_completion_ptr = std::unique_ptr<librados::AioCompletion, AioCompletionDeleter>;

// 仅当策略属性存在时才按指定租户构造策略。
extern boost::optional<rgw::IAM::Policy>
get_iam_policy_from_attr(CephContext* cct,
                         const std::map<std::string, bufferlist>& attrs,
                         const std::string& tenant);

// 给底层对象名加桶标记前缀，空名保持为空。
static inline void prepend_bucket_marker(const rgw_bucket& bucket, const std::string& orig_oid, std::string& oid)
{
  // 无标记或无原名时不额外引入下划线。
  if (bucket.marker.empty() || orig_oid.empty()) {
    oid = orig_oid;
  } else {
    // 标记和原始对象名用一个下划线隔开。
    oid = bucket.marker;
    oid.append("_");
    oid.append(orig_oid);
  }
}

// 从逻辑对象生成底层对象名和可选定位键。
static inline void get_obj_bucket_and_oid_loc(const rgw_obj& obj, std::string& oid, std::string& locator)
{
  const rgw_bucket& bucket = obj.bucket;
  // 对象名使用桶标记隔离不同实例。
  prepend_bucket_marker(bucket, obj.get_oid(), oid);
  const std::string& loc = obj.key.get_loc();
  // 仅非空定位键需要相同前缀，否则清除旧输出。
  if (!loc.empty()) {
    prepend_bucket_marker(bucket, loc, locator);
  } else {
    locator.clear();
  }
}

/// Truncate a bufferlist to a given length
///
/// \param[inout] bl The bufferlist to truncate
/// \param[in] len The new size
// 把缓冲链限制到指定字节数，不负责扩展短输入。
inline void
truncate_bl(buffer::list& bl, std::size_t len)
{
  // 只移除目标长度之后的后缀。
  if (len < bl.length()) {
    bl.splice(len, bl.length() - len);
  }
}

/// Reserve a size and append to a bufferlist
///
/// \param[inout] bl The list to which we append
/// \param[in] reserve The maximum that we will append
/// \param[in] appender A function taking an iterator that it increments
///                     and returns. The function *must not* append more
///                     than was reserved.
// 预留最大追加空间，写入回调须返回末字节后一位置且不得越界。
inline void
append_bl(
    buffer::list& bl,
    std::size_t reserve,
    std::invocable<char*> auto&& appender)
requires std::is_same_v<std::invoke_result_t<decltype(appender), char*>, char*>
{
  // 记录追加前的长度，收尾时保留原有全部数据。
  auto orig_size = bl.length();
  // 在链尾一次性预留可写区并取得起始地址。
  auto iter = bl.append_hole(reserve).c_str();
  const auto start = iter;
  // 同步调用写入者，返回指针与起点之差就是实际追加量。
  iter = std::forward<decltype(appender)>(appender)(iter);
  // 从尾部裁掉本次预留但未使用的字节。
  truncate_bl(bl, orig_size + (iter - start));
}
