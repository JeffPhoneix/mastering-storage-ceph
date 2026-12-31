// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <memory>
#include <variant>

#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>

#include "include/types.h"
#include "rgw_common.h"
#include "rgw_sal.h"

/*
 * Defined Bucket Index Namespaces
 */
// 分段上传的内部条目使用独立命名空间，避免与普通对象同名。
#define RGW_OBJ_NS_MULTIPART "multipart"
// 影子对象使用另一命名空间，与分段上传条目分开。
#define RGW_OBJ_NS_SHADOW    "shadow"

extern void init_bucket(rgw_bucket *b, const char *t, const char *n, const char *dp, const char *ip, const char *m, const char *id);

// 解析内部桶键，分片输出可省略，缺少分片时向接收方写入负一。
extern int rgw_bucket_parse_bucket_key(CephContext *cct, const std::string& key,
                                       rgw_bucket* bucket, int *shard_id);

// 构造不带实例号的存储入口名，空租户沿用裸桶名。
extern std::string rgw_make_bucket_entry_name(const std::string& tenant_name,
                                              const std::string& bucket_name);

// 解析 S3 的租户限定语法，显式空租户会覆盖认证租户。
[[nodiscard]] int rgw_parse_url_bucket(const std::string& bucket,
                                       const std::string& auth_tenant,
                                       std::string &tenant_name,
                                       std::string &bucket_name);

// 从指定游标继续桶及对象改属，返回错误时可能已有部分对象完成。
extern int rgw_chown_bucket_and_objects(rgw::sal::Driver* driver,
					rgw::sal::Bucket* bucket,
					const rgw_owner& new_owner,
					const std::string& new_owner_name,
					const std::string& marker,
					std::string *err_msg,
					const DoutPrefixProvider *dpp,
					optional_yield y);
