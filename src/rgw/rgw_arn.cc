// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_arn.h"
#include "rgw_common.h"
#include <regex>

using namespace std;

namespace rgw {

namespace {
// 将首个捕获组转换为分区，未知名称不能充当通配符。
boost::optional<Partition> to_partition(const smatch::value_type& p,
					bool wildcards) {
  // 普通 AWS、中国区和美国政府区各自保留独立枚举。
  if (p == "aws") {
    return Partition::aws;
  } else if (p == "aws-cn") {
    return Partition::aws_cn;
  } else if (p == "aws-us-gov") {
    return Partition::aws_us_gov;
  // 只有显式允许通配时才接收整个分区段为星号。
  } else if (p == "*" && wildcards) {
    return Partition::wildcard;
  } else {
    // 其他输入导致完整 ARN 解析失败。
    return boost::none;
  }

  ceph_abort();
}

// 按协议中的服务名查表，调用者决定是否接受星号。
boost::optional<Service> to_service(const smatch::value_type& s,
				    bool wildcards) {
  // 固定表保留协议使用的连字符拼写，查找时区分大小写。
  static const unordered_map<string, Service> services = {
    { "acm", Service::acm },
    { "apigateway", Service::apigateway },
    { "appstream", Service::appstream },
    { "artifact", Service::artifact },
    { "autoscaling", Service::autoscaling },
    { "aws-marketplace", Service::aws_marketplace },
    { "aws-marketplace-management",
      Service::aws_marketplace_management },
    { "aws-portal", Service::aws_portal },
    { "cloudformation", Service::cloudformation },
    { "cloudfront", Service::cloudfront },
    { "cloudhsm", Service::cloudhsm },
    { "cloudsearch", Service::cloudsearch },
    { "cloudtrail", Service::cloudtrail },
    { "cloudwatch", Service::cloudwatch },
    { "codebuild", Service::codebuild },
    { "codecommit", Service::codecommit },
    { "codedeploy", Service::codedeploy },
    { "codepipeline", Service::codepipeline },
    { "cognito-identity", Service::cognito_identity },
    { "cognito-idp", Service::cognito_idp },
    { "cognito-sync", Service::cognito_sync },
    { "config", Service::config },
    { "datapipeline", Service::datapipeline },
    { "devicefarm", Service::devicefarm },
    { "directconnect", Service::directconnect },
    { "dms", Service::dms },
    { "ds", Service::ds },
    { "dynamodb", Service::dynamodb },
    { "ec2", Service::ec2 },
    { "ecr", Service::ecr },
    { "ecs", Service::ecs },
    { "elasticache", Service::elasticache },
    { "elasticbeanstalk", Service::elasticbeanstalk },
    { "elasticfilesystem", Service::elasticfilesystem },
    { "elasticloadbalancing", Service::elasticloadbalancing },
    { "elasticmapreduce", Service::elasticmapreduce },
    { "elastictranscoder", Service::elastictranscoder },
    { "es", Service::es },
    { "events", Service::events },
    { "firehose", Service::firehose },
    { "gamelift", Service::gamelift },
    { "glacier", Service::glacier },
    { "health", Service::health },
    { "iam", Service::iam },
    { "importexport", Service::importexport },
    { "inspector", Service::inspector },
    { "iot", Service::iot },
    { "kinesis", Service::kinesis },
    { "kinesisanalytics", Service::kinesisanalytics },
    { "kms", Service::kms },
    { "lambda", Service::lambda },
    { "lightsail", Service::lightsail },
    { "logs", Service::logs },
    { "machinelearning", Service::machinelearning },
    { "mobileanalytics", Service::mobileanalytics },
    { "mobilehub", Service::mobilehub },
    { "opsworks", Service::opsworks },
    { "opsworks-cm", Service::opsworks_cm },
    { "polly", Service::polly },
    { "rds", Service::rds },
    { "redshift", Service::redshift },
    { "route53", Service::route53 },
    { "route53domains", Service::route53domains },
    { "s3", Service::s3 },
    { "s3vectors", Service::s3vectors },
    { "sdb", Service::sdb },
    { "servicecatalog", Service::servicecatalog },
    { "ses", Service::ses },
    { "sns", Service::sns },
    { "sqs", Service::sqs },
    { "ssm", Service::ssm },
    { "states", Service::states },
    { "storagegateway", Service::storagegateway },
    { "sts", Service::sts },
    { "support", Service::support },
    { "swf", Service::swf },
    { "trustedadvisor", Service::trustedadvisor },
    { "waf", Service::waf },
    { "workmail", Service::workmail },
    { "workspaces", Service::workspaces }};

  // 通配服务不在具体服务表中，须在查询前单独处理。
  if (wildcards && s == "*") {
    return Service::wildcard;
  }

  // 非通配输入必须精确命中已知服务。
  auto i = services.find(s);
  // 未识别的服务不会退化为任意服务。
  if (i == services.end()) {
    return boost::none;
  } else {
    return i->second;
  }
}
}
// 对象授权使用租户、桶名和键名，区域留空。
ARN::ARN(const rgw_obj& o)
  : partition(Partition::aws),
    service(Service::s3),
    region(),
    account(o.bucket.tenant),
    resource(o.bucket.name)
{
  // 斜杠区分桶与对象，版本实例不拼入资源名。
  resource.push_back('/');
  resource.append(o.key.name);
}

// 桶级操作仅匹配桶名，账户段取桶的租户。
ARN::ARN(const rgw_bucket& b)
  : partition(Partition::aws),
    service(Service::s3),
    region(),
    account(b.tenant),
    resource(b.name) { }

// 已分开持有桶和键名时生成相同的对象资源结构。
ARN::ARN(const rgw_bucket& b, const std::string& o)
  : partition(Partition::aws),
    service(Service::s3),
    region(),
    account(b.tenant),
    resource(b.name) {
  // 即使对象名为空也会保留分隔符，与桶级资源不同。
  resource.push_back('/');
  resource.append(o);
}

// IAM 资源用类型作为前缀，租户写入账户段。
ARN::ARN(const std::string& resource_name, const std::string& type, const std::string& tenant, bool has_path)
  : partition(Partition::aws),
    service(Service::iam),
    region(),
    account(tenant),
    resource(type) {
  // 名称未携带路径时才主动补上斜杠。
  if (! has_path)
    resource.push_back('/');
  // 保留调用方提供的路径和名称，不做规范化。
  resource.append(resource_name);
}

// 将文本拆成五个字段，策略资源与普通标识采用不同的字符限制。
boost::optional<ARN> ARN::parse(const std::string& s, bool wildcards) {
  // 通配模式允许星号，但最后的资源组也不能含冒号。
  static const std::regex rx_wild("arn:([^:]*):([^:]*):([^:]*):([^:]*):([^:]*)",
			     std::regex_constants::ECMAScript |
			     std::regex_constants::optimize);
  // 普通模式仅前四组排除星号，资源尾段可包含星号或冒号。
  static const std::regex rx_no_wild(
    "arn:([^:*]*):([^:*]*):([^:*]*):([^:*]*):(.*)",
    std::regex_constants::ECMAScript |
    std::regex_constants::optimize);

  smatch match;

  // 仅在允许通配时才把单独星号展开为五段通配。
  if ((s == "*") && wildcards) {
    return ARN(Partition::wildcard, Service::wildcard, "*", "*", "*");
  // 要求整个输入匹配，结果包含原文和五个捕获组。
  } else if (regex_match(s, match, wildcards ? rx_wild : rx_no_wild) &&
	     match.size() == 6) {
    // 分区与服务还要通过枚举校验，不能只依赖分隔符数量。
    if (auto p = to_partition(match[1], wildcards)) {
      // 服务校验同样受通配开关约束。
      if (auto s = to_service(match[2], wildcards)) {
	// 区域、账户和资源原样保留，租户范围由策略解析方另行约束。
	return ARN(*p, *s, match[3], match[4], match[5]);
      }
    }
  }
  // 格式或任一枚举无效都返回空值。
  return boost::none;
}

// 将内部字段还原为带固定前缀的 ARN 文本。
std::string ARN::to_string() const {
  std::string s{"arn:"};

  // 按分区枚举写出对应的协议拼写。
  if (partition == Partition::aws) {
    s.append("aws:");
  } else if (partition == Partition::aws_cn) {
    s.append("aws-cn:");
  } else if (partition == Partition::aws_us_gov) {
    s.append("aws-us-gov:");
  } else {
    // 其余分区值输出通配标记。
    s.append("*:");
  }

  // 反向表将枚举还原为协议中的服务名。
  static const std::unordered_map<Service, string> services = {
    { Service::acm, "acm" },
    { Service::apigateway, "apigateway" },
    { Service::appstream, "appstream" },
    { Service::artifact, "artifact" },
    { Service::autoscaling, "autoscaling" },
    { Service::aws_marketplace, "aws-marketplace" },
    { Service::aws_marketplace_management, "aws-marketplace-management" },
    { Service::aws_portal, "aws-portal" },
    { Service::cloudformation, "cloudformation" },
    { Service::cloudfront, "cloudfront" },
    { Service::cloudhsm, "cloudhsm" },
    { Service::cloudsearch, "cloudsearch" },
    { Service::cloudtrail, "cloudtrail" },
    { Service::cloudwatch, "cloudwatch" },
    { Service::codebuild, "codebuild" },
    { Service::codecommit, "codecommit" },
    { Service::codedeploy, "codedeploy" },
    { Service::codepipeline, "codepipeline" },
    { Service::cognito_identity, "cognito-identity" },
    { Service::cognito_idp, "cognito-idp" },
    { Service::cognito_sync, "cognito-sync" },
    { Service::config, "config" },
    { Service::datapipeline, "datapipeline" },
    { Service::devicefarm, "devicefarm" },
    { Service::directconnect, "directconnect" },
    { Service::dms, "dms" },
    { Service::ds, "ds" },
    { Service::dynamodb, "dynamodb" },
    { Service::ec2, "ec2" },
    { Service::ecr, "ecr" },
    { Service::ecs, "ecs" },
    { Service::elasticache, "elasticache" },
    { Service::elasticbeanstalk, "elasticbeanstalk" },
    { Service::elasticfilesystem, "elasticfilesystem" },
    { Service::elasticloadbalancing, "elasticloadbalancing" },
    { Service::elasticmapreduce, "elasticmapreduce" },
    { Service::elastictranscoder, "elastictranscoder" },
    { Service::es, "es" },
    { Service::events, "events" },
    { Service::firehose, "firehose" },
    { Service::gamelift, "gamelift" },
    { Service::glacier, "glacier" },
    { Service::health, "health" },
    { Service::iam, "iam" },
    { Service::importexport, "importexport" },
    { Service::inspector, "inspector" },
    { Service::iot, "iot" },
    { Service::kinesis, "kinesis" },
    { Service::kinesisanalytics, "kinesisanalytics" },
    { Service::kms, "kms" },
    { Service::lambda, "lambda" },
    { Service::lightsail, "lightsail" },
    { Service::logs, "logs" },
    { Service::machinelearning, "machinelearning" },
    { Service::mobileanalytics, "mobileanalytics" },
    { Service::mobilehub, "mobilehub" },
    { Service::opsworks, "opsworks" },
    { Service::opsworks_cm, "opsworks-cm" },
    { Service::polly, "polly" },
    { Service::rds, "rds" },
    { Service::redshift, "redshift" },
    { Service::route53, "route53" },
    { Service::route53domains, "route53domains" },
    { Service::s3, "s3" },
    { Service::s3vectors, "s3vectors" },
    { Service::sdb, "sdb" },
    { Service::servicecatalog, "servicecatalog" },
    { Service::ses, "ses" },
    { Service::sns, "sns" },
    { Service::sqs, "sqs" },
    { Service::ssm, "ssm" },
    { Service::states, "states" },
    { Service::storagegateway, "storagegateway" },
    { Service::sts, "sts" },
    { Service::support, "support" },
    { Service::swf, "swf" },
    { Service::trustedadvisor, "trustedadvisor" },
    { Service::waf, "waf" },
    { Service::workmail, "workmail" },
    { Service::workspaces, "workspaces" }};

  // 服务名与分区分别转换，避免依赖枚举的数值顺序。
  auto i = services.find(service);
  // 命中表项才输出具体服务名。
  if (i != services.end()) {
    s.append(i->second);
  } else {
    // 通配服务没有具体名称，未命中时写星号。
    s.push_back('*');
  }
  s.push_back(':');

  // 即使区域和账户为空也保留各自的字段边界。
  s.append(region);
  s.push_back(':');

  s.append(account);
  s.push_back(':');

  // 末段原样追加，保留对象键内的斜杠。
  s.append(resource);

  return s;
}

// 精确比较五段，大小写与通配符都按存储值处理。
bool operator ==(const ARN& l, const ARN& r) {
  return ((l.partition == r.partition) &&
	  (l.service == r.service) &&
	  (l.region == r.region) &&
	  (l.account == r.account) &&
	  (l.resource == r.resource));
}
// 各字段的小于判断以逻辑或连接，前一段较大也可能因后一段较小而返回真。
bool operator <(const ARN& l, const ARN& r) {
  return ((l.partition < r.partition) ||
	  (l.service < r.service) ||
	  (l.region < r.region) ||
	  (l.account < r.account) ||
	  (l.resource < r.resource));
}

// The candidate is not allowed to have wildcards. The only way to
// do that sanely would be to use unification rather than matching.
// 由策略语句选择正向或排除语义，这里仅判断一个模式是否命中。
bool ARN::match(const ARN& candidate) const {
  // 候选分区必须具体，模式则允许通配或与候选相等。
  if ((candidate.partition == Partition::wildcard) ||
      (partition != candidate.partition && partition
       != Partition::wildcard)) {
    return false;
  }

  // 候选服务即使面对通配模式也不能自身为通配枚举。
  if ((candidate.service == Service::wildcard) ||
      (service != candidate.service && service != Service::wildcard)) {
    return false;
  }

  // 区域按不区分大小写的通配规则检查。
  if (!match_wildcards(region, candidate.region, MATCH_CASE_INSENSITIVE)) {
    return false;
  }

  // 账户段也忽略大小写，模式与候选不能交换。
  if (!match_wildcards(account, candidate.account, MATCH_CASE_INSENSITIVE)) {
    return false;
  }

  // 资源段保留大小写差异，键名只差大小写也可能不命中。
  if (!match_wildcards(resource, candidate.resource, 0)) {
    return false;
  }

  // 五段全部通过才报告命中，策略层还要区分资源包含与排除并检查动作和条件。
  return true;
}

// 仅解析资源后缀，返回的三个部分不包含完整 ARN 前缀。
boost::optional<ARNResource> ARNResource::parse(const std::string& s) {
  // 前两组以冒号或斜杠分隔，后续路径由最后一组保留。
  static const std::regex rx("^([^:/]*)[:/]?([^:/]*)?[:/]?(.*)$",
			     std::regex_constants::ECMAScript |
			     std::regex_constants::optimize);
  std::smatch match;
  // 无法整体匹配时不返回部分字段。
  if (!regex_match(s, match, rx)) {
    return boost::none;
  }
  // 后两组都为空时首组按资源名解释，因此单独的星号也能通过。
  if (match[2].str().empty() && match[3].str().empty()) {
    // only resource exist
    return rgw::ARNResource("", match[1], "");
  }

  // resource type also exist, and cannot be wildcard
  // 复合形式只拒绝类型恰为星号的情况。
  if (match[1] != std::string(wildcard)) {
    // resource type cannot be wildcard
    // 保留名称和限定串，即使其中一项为空。
    return rgw::ARNResource(match[1], match[2], match[3]);
  }

  // 带通配类型的复合资源解析失败。
  return boost::none;
}

// 输出规范化资源文本，无法从结果反推出原来用了哪种分隔符。
std::string ARNResource::to_string() const {
  std::string s;

  // 有类型时始终输出三段，空限定串也保留末尾冒号。
  if (!resource_type.empty()) {
    s.append(resource_type);
    s.push_back(':');

    s.append(resource);
    s.push_back(':');

    s.append(qualifier);
  } else {
    // 无类型时只输出资源名。
    s.append(resource);
  }

  return s;
}

}

