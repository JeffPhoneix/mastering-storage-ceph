// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include <string>
#include <iosfwd>
#include <include/types.h>

#include "common/async/yield_context.h"
#include "rgw_xml.h"
#include "rgw_acl.h"
#include "rgw_object_ownership.h"
#include "rgw_sal_fwd.h"

// 显式授权头从请求环境读取，接口只借用该环境。
class RGWEnv;

namespace rgw::s3 {

// 仅识别两种预定义组的完整 URI，未命中返回 ACL_GROUP_NONE。
ACLGroupTypeEnum acl_uri_to_group(std::string_view uri);
// 成功时写入组地址，失败时保留调用者原有的字符串。
bool acl_group_to_uri(ACLGroupTypeEnum group, std::string& uri);

// 解析时逐项填充策略，返回负值后调用者应丢弃可能只填了一部分的结果。
/// Construct a policy from an AccessControlPolicy xml document. Email grantees
/// are looked up and converted to a corresponding CanonicalUser grant. All user
/// ids are verified to exist.
int parse_policy(const DoutPrefixProvider* dpp, optional_yield y,
                 rgw::sal::Driver* driver, std::string_view document,
                 RGWAccessControlPolicy& policy, std::string& err_msg);

// 向调用者的流追加 S3 可表达的授权，供读取 ACL 的响应使用。
/// Write an AccessControlPolicy xml document for the given policy.
void write_policy_xml(const RGWAccessControlPolicy& policy,
                      std::ostream& out);

// 先按桶的对象所有权模式确定策略所有者，再按预设名称展开授权。
/// Construct a policy from a s3 canned acl string.
int create_canned_acl(const ACLOwner& owner,
                      const ACLOwner& bucket_owner,
                      ObjectOwnership object_ownership,
                      const std::string& canned_acl,
                      RGWAccessControlPolicy& policy,
                      std::string& error_message);

// 逐个解析显式授权头并追加授权，缺少某个头不会补上对应权限。
/// Construct a policy from x-amz-grant-* request headers.
int create_policy_from_headers(const DoutPrefixProvider* dpp,
                               optional_yield y,
                               rgw::sal::Driver* driver,
                               const ACLOwner& owner,
                               const RGWEnv& env,
                               RGWAccessControlPolicy& policy);

} // namespace rgw::s3
