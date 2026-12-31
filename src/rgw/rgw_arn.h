// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once
#include <string>
#include <boost/optional.hpp>

#include <fmt/ostream.h>

class rgw_obj;
class rgw_bucket;

namespace rgw {

// 分区按枚举匹配，策略模式还可指定跨分区通配。
enum struct Partition {
  aws, aws_cn, aws_us_gov, wildcard
  // If we wanted our own ARNs for principal type unique to us
  // (maybe to integrate better with Swift) or for anything else we
  // provide that doesn't map onto S3, we could add an 'rgw'
  // partition type.
};

// 服务名解析为已知枚举，通配值仅用于模式侧匹配。
enum struct Service {
  apigateway, appstream, artifact, autoscaling, aws_portal, acm,
  cloudformation, cloudfront, cloudhsm, cloudsearch, cloudtrail,
  cloudwatch, events, logs, codebuild, codecommit, codedeploy,
  codepipeline, cognito_idp, cognito_identity, cognito_sync,
  config, datapipeline, dms, devicefarm, directconnect,
  ds, dynamodb, ec2, ecr, ecs, ssm, elasticbeanstalk, elasticfilesystem,
  elasticloadbalancing, elasticmapreduce, elastictranscoder, elasticache,
  es, gamelift, glacier, health, iam, importexport, inspector, iot,
  kms, kinesisanalytics, firehose, kinesis, lambda, lightsail,
  machinelearning, aws_marketplace, aws_marketplace_management,
  mobileanalytics, mobilehub, opsworks, opsworks_cm, polly,
  redshift, rds, route53, route53domains, sts, servicecatalog,
  ses, sns, sqs, s3, s3vectors, swf, sdb, states, storagegateway, support,
  trustedadvisor, waf, workmail, workspaces, wildcard
};

/* valid format:
 * 'arn:partition:service:region:account-id:resource'
 * The 'resource' part can be further broken down via ARNResource
*/
// 策略资源模式与请求资源共用这五个字段，匹配时二者有方向之分。
struct ARN {
  // 标识资源所属的云分区。
  Partition partition;
  // 区分对象存储、身份管理等服务的资源命名空间。
  Service service;
  // 区域字段允许为空，匹配时忽略大小写。
  std::string region;
  // Once we refit tenant, we should probably use that instead of a
  // string.
  // RGW 构造桶和对象资源时把租户放入账户段。
  std::string account;
  // 保留完整资源后缀，对象键大小写参与匹配。
  std::string resource;

  // 默认仅分区和服务为通配值，其余字符串为空。
  ARN()
    : partition(Partition::wildcard), service(Service::wildcard) {}
  // 接收已经拆分的各段，不再解析或校验文本。
  ARN(Partition partition, Service service, std::string region,
      std::string account, std::string resource)
    : partition(partition), service(service), region(std::move(region)),
      account(std::move(account)), resource(std::move(resource)) {}
  // 从对象的桶和键名构造 S3 资源。
  ARN(const rgw_obj& o);
  // 仅指向桶，资源末尾不追加斜杠。
  ARN(const rgw_bucket& b);
  // 将调用方给出的对象名接在桶名之后。
  ARN(const rgw_bucket& b, const std::string& o);
  // IAM 名称自带路径时由调用者提供类型后的分隔符。
  ARN(const std::string& resource_name, const std::string& type, const std::string& tenant, bool has_path=false);

  // 解析失败返回空值，策略资源解析会显式打开通配模式。
  static boost::optional<ARN> parse(const std::string& s,
				    bool wildcard = false);
  // 输出包含空区域和空账户占位分隔符的完整标识。
  std::string to_string() const;

  // `this` is the pattern
  // 以当前对象为策略模式筛选候选资源，不能单凭命中决定授权。
  bool match(const ARN& candidate) const;
};

// 为通用字符串转换提供与成员函数相同的表示。
inline std::string to_string(const ARN& a) {
  return a.to_string();
}

// 流输出复用完整标识的字符串形式。
inline std::ostream& operator <<(std::ostream& m, const ARN& a) {
  return m << to_string(a);
}

// 相等要求各段精确相等，不展开通配符。
bool operator ==(const ARN& l, const ARN& r);
// 实现以任一字段较小为真，不能据此推断逐字段字典序。
bool operator <(const ARN& l, const ARN& r);

/* valid formats (only resource part):
 * 'resource'
 * 'resourcetype/resource'
 * 'resourcetype/resource/qualifier'
 * 'resourcetype/resource:qualifier'
 * 'resourcetype:resource'
 * 'resourcetype:resource:qualifier'
 * Note that 'resourceType' cannot be wildcard
*/
// 进一步拆分 ARN 的资源后缀，允许省略类型或限定部分。
struct ARNResource {
  // 单独的星号可作为资源名。
  constexpr static const char* const wildcard = "*";
  // 首段表示类型，只有资源名时留空。
  std::string resource_type;
  // 存放去掉类型与限定部分后的名称。
  std::string resource;
  // 保存第二处分隔之后的剩余内容。
  std::string qualifier;

  // 默认表示不限定类型的通配资源。
  ARNResource() : resource_type(""), resource(wildcard), qualifier("") {}
  
  // 保存调用方已拆分的三个部分，不再检查分隔符。
  ARNResource(const std::string& _resource_type, const std::string& _resource, const std::string& _qualifier) : 
    resource_type(std::move(_resource_type)), resource(std::move(_resource)), qualifier(std::move(_qualifier)) {}

  // 按冒号或斜杠拆分，类型段为单独星号时拒绝带名称的形式。
  static boost::optional<ARNResource> parse(const std::string& s);
  
  // 带类型时统一用冒号连接，原始分隔方式不保留。
  std::string to_string() const;
};

// 仅输出资源部分，不补上分区和服务。
inline std::string to_string(const ARNResource& r) {
  return r.to_string();
}

} // namespace rgw

namespace std {
// 服务枚举作为反向名称表的键时使用整数哈希。
template<>
struct hash<::rgw::Service> {
  // 采用枚举底层数值，不依赖服务名拼写。
  size_t operator()(const ::rgw::Service& s) const noexcept {
    // Invoke a default-constructed hash object for int.
    return hash<int>()(static_cast<int>(s));
  }
};
} // namespace std

// 格式化 ARN 时沿用流输出的字段顺序。
template <> struct fmt::formatter<rgw::ARN> : ostream_formatter {};
