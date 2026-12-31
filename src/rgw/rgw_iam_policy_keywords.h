// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string_view>

#include <fmt/format.h>

namespace rgw::IAM {

// 解析器依据类别限制键的父节点，并区分版本、效果和主体类型等保留字。
enum class TokenKind {
  pseudo, top, statement, cond_op, cond_key, version_key, effect_key,
  princ_type
};

// 同一标识贯穿关键字查表、解析栈和条件求值，具体条件键名另存为字符串。
enum class TokenID {
  /// Pseudo-token
  // 根对象没有对应的输入键，用此标识接收顶层成员。
  Top,

  /// Top-level tokens
  Version, Id, Statement,

  /// Statement level tokens
  // 正向和排除字段分别登记，重复检查按各自的标识进行。
  Sid, Effect, Principal, NotPrincipal, Action, NotAction,
  Resource, NotResource, Condition,

  /// Condition Operators!
  /// Any of these, except Null, can have an IfExists variant.

  // String!
  // 字符串比较可遍历请求中同名键的多个值。
  StringEquals, StringNotEquals, StringEqualsIgnoreCase,
  StringNotEqualsIgnoreCase, StringLike, StringNotLike,
  // 全称要求每个请求值都能命中候选，存在量词只需一对命中。
  ForAllValuesStringEquals, ForAnyValueStringEquals,
  ForAllValuesStringLike, ForAnyValueStringLike,
  ForAllValuesStringEqualsIgnoreCase, ForAnyValueStringEqualsIgnoreCase,

  // Numeric!
  // 数值关系以请求值为左操作数，以策略里的候选为右操作数。
  NumericEquals, NumericNotEquals, NumericLessThan, NumericLessThanEquals,
  NumericGreaterThan, NumericGreaterThanEquals,

  // Date!
  // 日期比较先把两侧转换到同一时间类型。
  DateEquals, DateNotEquals, DateLessThan, DateLessThanEquals,
  DateGreaterThan, DateGreaterThanEquals,

  // Bool!
  // 布尔转换也接受数字文本，零和非零的结果不同。
  Bool,

  // Binary!
  // 二进制相等比较解码后的字节。
  BinaryEquals,

  // IP Address!
  // 地址匹配会按前缀去掉主机位。
  IpAddress, NotIpAddress,

  // Amazon Resource Names! (Does S3 need this?)
  // 两个正向操作共用 ARN 模式匹配，两个反向操作要求没有匹配项。
  ArnEquals, ArnNotEquals, ArnLike, ArnNotLike,

  // Null!
  // 单独检查环境中是否缺键，在普通缺键规则之前求值。
  Null,

#if 0 // Keys are done at runtime now

      /// Condition Keys!
  awsCurrentTime,
  awsEpochTime,
  awsTokenIssueTime,
  awsMultiFactorAuthPresent,
  awsMultiFactorAuthAge,
  awsPrincipalType,
  awsReferer,
  awsSecureTransport,
  awsSourceArn,
  awsSourceIp,
  awsSourceVpc,
  awsSourceVpce,
  awsUserAgent,
  awsuserid,
  awsusername,
  s3x_amz_acl,
  s3x_amz_grant_permission,
  s3x_amz_copy_source,
  s3x_amz_server_side_encryption,
  s3x_amz_server_side_encryption_customer_algorithm,
  s3x_amz_server_side_encryption_aws_kms_key_id,
  s3x_amz_metadata_directive,
  s3x_amz_storage_class,
  s3VersionId,
  s3LocationConstraint,
  s3prefix,
  s3delimiter,
  s3max_keys,
  s3signatureversion,
  s3authType,
  s3signatureAge,
  s3x_amz_content_sha256,
  rgwsubuser,
#else
  CondKey,
#endif

  ///
  /// Versions!
  ///
  // 查表命中版本字面量后，由关键字的附加值填入策略版本。
  v2008_10_17,
  v2012_10_17,

  ///
  /// Effects!
  ///
  // 策略文本只能声明允许或拒绝，未命中由求值器另行表示。
  Allow,
  Deny,

  /// Principal Types!
  // 主体类型决定如何解释同一个字符串，例如带点的裸名称在不同类型下含义不同。
  AWS,
  Federated,
  Service,
  CanonicalUser
};


// 记录策略声明的语言版本，省略时由 Policy 采用较早版本。
enum class Version {
  v2008_10_17,
  v2012_10_17
};


// 完整策略求值保留三种结果，供上层合并身份、资源和会话策略。
enum class Effect {
  // 命中允许语句后还要继续检查后续拒绝语句。
  Allow,
  // 命中显式拒绝时即可结束整份策略的求值。
  Deny,
  // 完整求值没有适用语句，调用方仍需结合其他授权依据判断。
  Pass
};

inline std::string_view to_string(Effect e)
{
  using enum Effect;
  switch (e) {
  case Allow:
    return "Allow";
  case Pass:
    return "Pass";
  case Deny:
    return "Deny";
  }
  return "Unknown Effect";
}

inline std::ostream& operator <<(std::ostream& m, const Effect& e)
{
  return m << to_string(e);
}

// 列出条件值的语义类型，实际转换由条件操作符选择。
enum class Type {
  string,
  number,
  date,
  boolean,
  binary,
  ipaddr,
  arn,
  null
};
} // namespace rgw::IAM

template<>
struct fmt::formatter<rgw::IAM::Effect> : formatter<std::string_view> {
  template<typename FormatContext>
  auto format(const rgw::IAM::Effect& e, FormatContext& ctx) const {
    auto s = to_string(e);
    return formatter<std::string_view>::format(s, ctx);
  }
};
