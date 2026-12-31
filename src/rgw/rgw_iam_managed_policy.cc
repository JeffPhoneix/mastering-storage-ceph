// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_iam_managed_policy.h"
#include "rgw_iam_policy.h"

namespace rgw::IAM {

// 这份策略声明全部 IAM 动作及列出的组织查询动作。
// Type: AWS managed policy
// Creation time: February 06, 2015, 18:40 UTC
// Edited time: June 21, 2019, 19:40 UTC
// ARN: arn:aws:iam::aws:policy/IAMFullAccess
// Policy version: v2 (default)
static constexpr std::string_view IAMFullAccess = R"(
{
  "Version" : "2012-10-17",
  "Statement" : [
    {
      "Effect" : "Allow",
      "Action" : [
        "iam:*",
        "organizations:DescribeAccount",
        "organizations:DescribeOrganization",
        "organizations:DescribeOrganizationalUnit",
        "organizations:DescribePolicy",
        "organizations:ListChildren",
        "organizations:ListParents",
        "organizations:ListPoliciesForTarget",
        "organizations:ListRoots",
        "organizations:ListPolicies",
        "organizations:ListTargetsForPolicy"
      ],
      "Resource" : "*"
    }
  ]
})";

// IAM 只读集合还显式列出报告生成和策略模拟动作。
// Type: AWS managed policy
// Creation time: February 06, 2015, 18:40 UTC
// Edited time: January 25, 2018, 19:11 UTC
// ARN: arn:aws:iam::aws:policy/IAMReadOnlyAccess
// Policy version: v4 (default)
static constexpr std::string_view IAMReadOnlyAccess = R"(
{
  "Version" : "2012-10-17",
  "Statement" : [
    {
      "Effect" : "Allow",
      "Action" : [
        "iam:GenerateCredentialReport",
        "iam:GenerateServiceLastAccessedDetails",
        "iam:Get*",
        "iam:List*",
        "iam:SimulateCustomPolicy",
        "iam:SimulatePrincipalPolicy"
      ],
      "Resource" : "*"
    }
  ]
})";

// SNS 全访问声明覆盖任意资源上的 SNS 动作。
// Type: AWS managed policy
// Creation time: February 06, 2015, 18:41 UTC
// Edited time: February 06, 2015, 18:41 UTC
// ARN: arn:aws:iam::aws:policy/AmazonSNSFullAccess
// Policy version: v1 (default)
static constexpr std::string_view AmazonSNSFullAccess = R"(
{
  "Version" : "2012-10-17",
  "Statement" : [
    {
      "Action" : [
        "sns:*"
      ],
      "Effect" : "Allow",
      "Resource" : "*"
    }
  ]
})";

// SNS 只读集合包含主题属性查询和列表动作。
// Type: AWS managed policy
// Creation time: February 06, 2015, 18:41 UTC
// Edited time: February 06, 2015, 18:41 UTC
// ARN: arn:aws:iam::aws:policy/AmazonSNSReadOnlyAccess
// Policy version: v1 (default)
static constexpr std::string_view AmazonSNSReadOnlyAccess = R"(
{
  "Version" : "2012-10-17",
  "Statement" : [
    {
      "Effect" : "Allow",
      "Action" : [
        "sns:GetTopicAttributes",
        "sns:List*"
      ],
      "Resource" : "*"
    }
  ]
})";

// S3 全访问正文同时列出对象 Lambda 动作。
// Type: AWS managed policy
// Creation time: February 06, 2015, 18:40 UTC
// Edited time: September 27, 2021, 20:16 UTC
// ARN: arn:aws:iam::aws:policy/AmazonS3FullAccess
// Policy version: v2 (default)
static constexpr std::string_view AmazonS3FullAccess = R"(
{
  "Version" : "2012-10-17",
  "Statement" : [
    {
      "Effect" : "Allow",
      "Action" : [
        "s3:*",
        "s3-object-lambda:*"
      ],
      "Resource" : "*"
    }
  ]
})";

// S3 只读正文区分普通 S3 与对象 Lambda 的查询范围。
// Type: AWS managed policy
// Creation time: February 06, 2015, 18:40 UTC
// Edited time: August 10, 2023, 21:31 UTC
// ARN: arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess
// Policy version: v3 (default)
static constexpr std::string_view AmazonS3ReadOnlyAccess = R"(
{
  "Version" : "2012-10-17",
  "Statement" : [
    {
      "Effect" : "Allow",
      "Action" : [
        "s3:Get*",
        "s3:List*",
        "s3:Describe*",
        "s3-object-lambda:Get*",
        "s3-object-lambda:List*"
      ],
      "Resource" : "*"
    }
  ]
})";

// 从内置正文构造策略，调用方仍需结合请求动作和资源求值。
auto get_managed_policy(CephContext* cct, std::string_view arn)
    -> std::optional<Policy>
{
  // 解析这些共享策略时不传入特定租户。
  const std::string* tenant = nullptr;
  // 关闭无效主体的严格拒绝选项，其他解析错误仍可抛出。
  constexpr bool reject = false; // reject_invalid_principals
  // 使用完整 ARN 精确匹配，不能只凭末尾名称选择策略。
  if (arn == "arn:aws:iam::aws:policy/IAMFullAccess") {
    return Policy{cct, tenant, std::string{IAMFullAccess}, reject};
  } else if (arn == "arn:aws:iam::aws:policy/IAMReadOnlyAccess") {
    // IAM 只读引用选择单独的动作清单。
    return Policy{cct, tenant, std::string{IAMReadOnlyAccess}, reject};
  } else if (arn == "arn:aws:iam::aws:policy/AmazonSNSFullAccess") {
    // SNS 全访问引用绑定到服务通配动作。
    return Policy{cct, tenant, std::string{AmazonSNSFullAccess}, reject};
  } else if (arn == "arn:aws:iam::aws:policy/AmazonSNSReadOnlyAccess") {
    // SNS 只读引用仅加载列出的查询授权。
    return Policy{cct, tenant, std::string{AmazonSNSReadOnlyAccess}, reject};
  } else if (arn == "arn:aws:iam::aws:policy/AmazonS3FullAccess") {
    // S3 全访问引用使用独立正文，不合并其他服务策略。
    return Policy{cct, tenant, std::string{AmazonS3FullAccess}, reject};
  } else if (arn == "arn:aws:iam::aws:policy/AmazonS3ReadOnlyAccess") {
    // S3 只读引用按正文中的动作前缀限制范围。
    return Policy{cct, tenant, std::string{AmazonS3ReadOnlyAccess}, reject};
  }
  // 未知 ARN 返回空值，加载身份策略时可跳过该项。
  return {};
}

// 将附加关系编码为版本一的属性值，当前布局不依赖特性位。
void encode(const ManagedPolicies& m, bufferlist& bl, uint64_t f)
{
  // 结构版本和最低兼容版本均为一。
  ENCODE_START(1, 1, bl);
  // 只写 ARN 集合，避免把内置策略正文固化到每个用户属性。
  encode(m.arns, bl);
  // 回填本段编码长度，供读取方定位结构边界。
  ENCODE_FINISH(bl);
}

// 还原附加关系，具体 ARN 的合法性由查询阶段判断。
void decode(ManagedPolicies& m, bufferlist::const_iterator& bl)
{
  // 先检查结构版本和可读范围。
  DECODE_START(1, bl);
  // 解出集合后仍须逐项查找对应的策略定义。
  decode(m.arns, bl);
  // 将读位置移到该结构末尾。
  DECODE_FINISH(bl);
}

} // namespace rgw::IAM
