// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <bitset>
#include <chrono>
#include <cstdint>
#include <iostream>
#include <sstream>
#include <string>
#include <string_view>
#include <variant>

#include <boost/algorithm/string/predicate.hpp>
#include <boost/container/flat_map.hpp>
#include <boost/container/flat_set.hpp>
#include <boost/optional.hpp>
#include <boost/thread/shared_mutex.hpp>
#include <boost/variant.hpp>

#include <fmt/format.h>
#include <fmt/ostream.h>

#include "common/ceph_time.h"
#include "common/iso_8601.h"
#include "log/Log.h"

#include "rapidjson/error/error.h"
#include "rapidjson/error/en.h"

#include "rgw_acl.h"
#include "rgw_basic_types.h"
#include "rgw_iam_policy_keywords.h"
#include "rgw_string.h"
#include "rgw_arn.h"

namespace rgw {
namespace auth {
class Identity;
}
}

namespace rgw {
namespace IAM {

// 动作枚举值直接用作位图下标，各服务的具体动作必须连续排列。
enum action_t {
  // 指定对象版本的读取有独立权限位，普通读取位不能替代它。
  s3GetObject,
  s3GetObjectVersion,
  s3PutObject,
  s3GetObjectAcl,
  s3GetObjectVersionAcl,
  s3PutObjectAcl,
  s3PutObjectVersionAcl,
  s3DeleteObject,
  s3DeleteObjectVersion,
  s3ListMultipartUploadParts,
  s3AbortMultipartUpload,
  s3GetObjectTorrent,
  s3GetObjectVersionTorrent,
  s3RestoreObject,
  // 桶级操作单独编号，列桶与读取桶内对象分别授权。
  s3CreateBucket,
  s3DeleteBucket,
  s3ListBucket,
  s3ListBucketVersions,
  s3ListAllMyBuckets,
  s3ListBucketMultipartUploads,
  s3GetAccelerateConfiguration,
  s3PutAccelerateConfiguration,
  s3GetBucketAcl,
  s3PutBucketAcl,
  s3GetBucketOwnershipControls,
  s3PutBucketOwnershipControls,
  s3GetBucketCORS,
  s3PutBucketCORS,
  s3GetBucketVersioning,
  s3PutBucketVersioning,
  s3GetBucketRequestPayment,
  s3PutBucketRequestPayment,
  s3GetBucketLocation,
  s3GetBucketPolicy,
  s3DeleteBucketPolicy,
  s3PutBucketPolicy,
  s3GetBucketNotification,
  s3PutBucketNotification,
  s3GetBucketLogging,
  s3PutBucketLogging,
  s3PostBucketLogging,
  s3GetBucketTagging,
  s3PutBucketTagging,
  s3GetBucketWebsite,
  s3PutBucketWebsite,
  s3DeleteBucketWebsite,
  s3GetLifecycleConfiguration,
  s3PutLifecycleConfiguration,
  s3PutReplicationConfiguration,
  s3GetReplicationConfiguration,
  s3DeleteReplicationConfiguration,
  // 对象标签和指定版本的标签使用不同动作。
  s3GetObjectTagging,
  s3PutObjectTagging,
  s3DeleteObjectTagging,
  s3GetObjectVersionTagging,
  s3PutObjectVersionTagging,
  s3DeleteObjectVersionTagging,
  // 设置桶级对象锁与读写对象的保留属性分别判权。
  s3PutBucketObjectLockConfiguration,
  s3GetBucketObjectLockConfiguration,
  s3PutObjectRetention,
  s3GetObjectRetention,
  s3PutObjectLegalHold,
  s3GetObjectLegalHold,
  s3BypassGovernanceRetention,
  s3GetBucketPolicyStatus,
  s3PutPublicAccessBlock,
  s3GetPublicAccessBlock,
  s3DeletePublicAccessBlock,
  s3GetBucketPublicAccessBlock,
  s3PutBucketPublicAccessBlock,
  s3DeleteBucketPublicAccessBlock,
  s3GetBucketEncryption,
  s3PutBucketEncryption,
  s3DescribeJob,
  s3GetObjectAttributes,
  s3GetObjectVersionAttributes,
  // 复制请求可检查专用读取位，区别于一般版本读取。
  s3ReplicateDelete,
  s3ReplicateObject,
  s3GetObjectVersionForReplication,
  s3ReplicateTags,
  s3PutAccountPublicAccessBlock,
  s3GetAccountPublicAccessBlock,
  // 服务末尾的汇总位不属于该服务具体动作的掩码。
  s3All,

  // 对象转换服务与普通 S3 即使动作同名也占用不同位。
  s3objectlambdaGetObject,
  s3objectlambdaListBucket,
  s3objectlambdaAll,

  // 身份管理动作包含内联策略和托管策略关联等不同权限。
  iamPutUserPolicy,
  iamGetUserPolicy,
  iamDeleteUserPolicy,
  iamListUserPolicies,
  iamAttachUserPolicy,
  iamDetachUserPolicy,
  iamListAttachedUserPolicies,
  iamCreateRole,
  iamDeleteRole,
  iamModifyRoleTrustPolicy,
  iamGetRole,
  iamListRoles,
  iamPutRolePolicy,
  iamGetRolePolicy,
  iamListRolePolicies,
  iamDeleteRolePolicy,
  iamAttachRolePolicy,
  iamDetachRolePolicy,
  iamListAttachedRolePolicies,
  // 身份提供者的配置权限与使用它换取会话的权限分开。
  iamCreateOIDCProvider,
  iamDeleteOIDCProvider,
  iamGetOIDCProvider,
  iamListOIDCProviders,
  iamAddClientIdToOIDCProvider,
  iamRemoveClientIdFromOIDCProvider,
  iamUpdateOIDCProviderThumbprint,
  iamTagRole,
  iamListRoleTags,
  iamUntagRole,
  iamUpdateRole,
  iamCreateUser,
  iamGetUser,
  iamUpdateUser,
  iamDeleteUser,
  iamListUsers,
  iamCreateAccessKey,
  iamUpdateAccessKey,
  iamDeleteAccessKey,
  iamListAccessKeys,
  // 组成员关系和组策略变更各有独立权限。
  iamCreateGroup,
  iamGetGroup,
  iamUpdateGroup,
  iamDeleteGroup,
  iamListGroups,
  iamAddUserToGroup,
  iamRemoveUserFromGroup,
  iamListGroupsForUser,
  iamPutGroupPolicy,
  iamGetGroupPolicy,
  iamListGroupPolicies,
  iamDeleteGroupPolicy,
  iamAttachGroupPolicy,
  iamDetachGroupPolicy,
  iamListAttachedGroupPolicies,
  iamGenerateCredentialReport,
  iamGenerateServiceLastAccessedDetails,
  iamSimulateCustomPolicy,
  iamSimulatePrincipalPolicy,
  iamGetAccountSummary,
  iamAll,

  // 代入角色、获取会话和传入会话标签分开检查。
  stsAssumeRole,
  stsAssumeRoleWithWebIdentity,
  stsGetSessionToken,
  stsTagSession,
  stsAll,

  // 允许发布消息不自动授予修改主题属性的动作位。
  snsGetTopicAttributes,
  snsDeleteTopic,
  snsPublish,
  snsSetTopicAttributes,
  snsCreateTopic,
  snsListTopics,
  snsAll,

  // 组织查询使用独立的服务区间。
  organizationsDescribeAccount,
  organizationsDescribeOrganization,
  organizationsDescribeOrganizationalUnit,
  organizationsDescribePolicy,
  organizationsListChildren,
  organizationsListParents,
  organizationsListPoliciesForTarget,
  organizationsListRoots,
  organizationsListPolicies,
  organizationsListTargetsForPolicy,
  organizationsAll,

  // 向量桶、索引和向量数据各有对应的操作位。
  s3vectorsCreateIndex,
  s3vectorsCreateVectorBucket,
  s3vectorsDeleteIndex,
  s3vectorsDeleteVectorBucket,
  s3vectorsDeleteVectorBucketPolicy,
  s3vectorsDeleteVectors,
  s3vectorsGetIndex,
  s3vectorsGetIndexStats,
  s3vectorsGetVectorBucket,
  s3vectorsGetVectorBucketPolicy,
  s3vectorsGetVectors,
  s3vectorsListIndexes,
  s3vectorsListVectorBuckets,
  s3vectorsListVectors,
  s3vectorsPutVectorBucketPolicy,
  s3vectorsPutVectors,
  s3vectorsQueryVectors,
  s3vectorsAll,

  // 位图宽度取此哨兵值，实际请求的下标必须小于它。
  allCount
};

boost::optional<rgw::auth::Principal>
parse_principal(std::string&& s, std::string* errmsg);

// 正向动作集合在解析时展开通配符，求值时按单个动作编号查询。
using Action_t = std::bitset<allCount>;
// 排除集合沿用同一编号，命中时跳过当前语句。
using NotAction_t = Action_t;

// 构造低端连续置位的掩码，宽度超过单个整数时分段拼接。
template <size_t N>
constexpr std::bitset<N> make_bitmask(size_t s) {
  // unfortunately none of the shift/logic operators of std::bitset have a constexpr variation
  // 每次最多取六十三位，避免对六十四位整数移位六十四次。
  return s < 64 ? std::bitset<N> ((1ULL << s) - 1) :
    std::bitset<N>((1ULL << 63) - 1) | make_bitmask<N> (s - 63) << 63;
}

// 先按区间长度生成低位掩码，再移至起点，终点本身不置位。
template <size_t N>
constexpr std::bitset<N> set_cont_bits(size_t start, size_t end)
{
  return (make_bitmask<N>(end - start)) << start;
}

// 全零表示没有选中任何动作。
static const Action_t None(0);
// 各服务从前一个汇总位之后开始，到自己的汇总位之前结束。
static const Action_t s3AllValue = set_cont_bits<allCount>(0,s3All);
static const Action_t s3objectlambdaAllValue = set_cont_bits<allCount>(s3All+1,s3objectlambdaAll);
static const Action_t iamAllValue = set_cont_bits<allCount>(s3objectlambdaAll+1,iamAll);
static const Action_t stsAllValue = set_cont_bits<allCount>(iamAll+1,stsAll);
static const Action_t snsAllValue = set_cont_bits<allCount>(stsAll+1, snsAll);
static const Action_t organizationsAllValue = set_cont_bits<allCount>(snsAll+1,organizationsAll);
static const Action_t s3vectorsAllValue = set_cont_bits<allCount>(organizationsAll+1, s3vectorsAll);
// 全局通配符覆盖全部具体动作及各服务汇总位。
static const Action_t allValue = set_cont_bits<allCount>(0,allCount);

namespace {
// Please update the table in doc/radosgw/s3/authentication.rst if you
// modify this function.
// 对象或桶鉴权需要检查 ACL 时，将细粒度动作归并为传统权限位。
inline int op_to_perm(std::uint64_t op) {
  switch (op) {
  // 读取对象、列举和向量查询等共享数据读取权限。
  case s3GetObject:
  case s3GetObjectTorrent:
  case s3GetObjectVersion:
  case s3GetObjectVersionTorrent:
  case s3GetObjectTagging:
  case s3GetObjectVersionTagging:
  case s3GetObjectRetention:
  case s3GetObjectLegalHold:
  case s3GetObjectAttributes:
  case s3GetObjectVersionAttributes:
  case s3ListAllMyBuckets:
  case s3ListBucket:
  case s3ListBucketMultipartUploads:
  case s3ListBucketVersions:
  case s3ListMultipartUploadParts:
  case s3GetObjectVersionForReplication:
  case s3vectorsGetVectors:
  case s3vectorsGetVectorBucket:
  case s3vectorsGetIndex:
  case s3vectorsListVectors:
  case s3vectorsListVectorBuckets:
  case s3vectorsListIndexes:
  case s3vectorsQueryVectors:
    return RGW_PERM_READ;

  // 删除、复制和修改对象等操作归入写权限。
  case s3AbortMultipartUpload:
  case s3CreateBucket:
  case s3DeleteBucket:
  case s3DeleteObject:
  case s3DeleteObjectVersion:
  case s3PutObject:
  case s3PutObjectTagging:
  case s3PutObjectVersionTagging:
  case s3DeleteObjectTagging:
  case s3DeleteObjectVersionTagging:
  case s3RestoreObject:
  case s3PutObjectRetention:
  case s3PutObjectLegalHold:
  case s3BypassGovernanceRetention:
  case s3ReplicateDelete:
  case s3ReplicateObject:
  case s3ReplicateTags:
  case s3vectorsCreateIndex:
  case s3vectorsCreateVectorBucket:
  case s3vectorsDeleteIndex:
  case s3vectorsDeleteVectorBucket:
  case s3vectorsDeleteVectors:
  case s3vectorsPutVectors:
    return RGW_PERM_WRITE;

  // 读取访问控制及所列桶配置要求读取权限控制信息。
  case s3GetAccelerateConfiguration:
  case s3GetBucketAcl:
  case s3GetBucketCORS:
  case s3GetBucketEncryption:
  case s3GetBucketLocation:
  case s3GetBucketLogging:
  case s3GetBucketNotification:
  case s3GetBucketPolicy:
  case s3GetBucketPolicyStatus:
  case s3GetBucketRequestPayment:
  case s3GetBucketTagging:
  case s3GetBucketVersioning:
  case s3GetBucketWebsite:
  case s3GetLifecycleConfiguration:
  case s3GetObjectAcl:
  case s3GetObjectVersionAcl:
  case s3GetReplicationConfiguration:
  case s3GetBucketObjectLockConfiguration:
  case s3GetBucketPublicAccessBlock:
  case s3GetBucketOwnershipControls:
  case s3vectorsGetVectorBucketPolicy:
    return RGW_PERM_READ_ACP;

  // 修改策略、访问控制或所列配置需要写入权限控制信息。
  case s3DeleteBucketPolicy:
  case s3DeleteBucketWebsite:
  case s3DeleteReplicationConfiguration:
  case s3PutAccelerateConfiguration:
  case s3PutBucketAcl:
  case s3PutBucketCORS:
  case s3PutBucketEncryption:
  case s3PutBucketLogging:
  case s3PostBucketLogging:
  case s3PutBucketNotification:
  case s3PutBucketPolicy:
  case s3PutBucketRequestPayment:
  case s3PutBucketTagging:
  case s3PutBucketVersioning:
  case s3PutBucketWebsite:
  case s3PutLifecycleConfiguration:
  case s3PutObjectAcl:
  case s3PutObjectVersionAcl:
  case s3PutReplicationConfiguration:
  case s3PutBucketObjectLockConfiguration:
  case s3PutBucketPublicAccessBlock:
  case s3PutBucketOwnershipControls:
  case s3vectorsDeleteVectorBucketPolicy:
  case s3vectorsPutVectorBucketPolicy:
    return RGW_PERM_WRITE_ACP;

  // 读取主题属性和列举主题只取读权限。
  case snsGetTopicAttributes:
  case snsListTopics:
    return RGW_PERM_READ;

  // 发布消息与管理主题在此都归入写权限。
  case snsCreateTopic:
  case snsSetTopicAttributes:
  case snsDeleteTopic:
  case snsPublish:
    return RGW_PERM_WRITE;

  // 这两个服务的汇总动作对应完全控制。
  case s3All:
  case s3vectorsAll:
    return RGW_PERM_FULL_CONTROL;
  }
  // 未列出的动作没有此处可用的 ACL 权限映射。
  return RGW_PERM_INVALID;
}
}

// 将单个动作编号还原为可用于权限错误消息的名称。
std::string_view action_bit_string(action_t action);

// 同一请求条件键可能有多个值，字符串条件会检查整个等键区间。
using Environment = std::unordered_multimap<std::string, std::string>;

// 两种地址共用一百二十八位，IPv4 只写入低三十二位。
using Address = std::bitset<128>;
// 地址与前缀一起参与条件比较，支持单个主机和地址段。
struct MaskedIP {
  // 地址族决定从多少位中扣除网络前缀。
  bool v6;
  // 网络序首字节放在对应地址宽度的高端。
  Address addr;
  // Since we're mapping IPv6 to IPv4 addresses, we may want to
  // consider making the prefix always be in terms of a v6 address
  // and just use the v6 bit to rewrite it as a v4 prefix for
  // output.
  // 前缀按位计，未带斜杠的地址采用完整位宽。
  unsigned int prefix;
};

std::ostream& operator <<(std::ostream& m, const MaskedIP& ip);

// 按两侧较大的主机位数同时右移，同族地址因此只比较较短的网络前缀。
inline bool operator ==(const MaskedIP& l, const MaskedIP& r) {
  auto shift = std::max((l.v6 ? 128 : 32) - ((int) l.prefix),
			(r.v6 ? 128 : 32) - ((int) r.prefix));
  // 前缀不能超过地址宽度，解析时已按地址族检查。
  ceph_assert(shift >= 0);
  // 此处直接比较移位结果，没有另外要求地址族相同。
  return (l.addr >> shift) == (r.addr >> shift);
}

class LogOut {
  template <class... Ts>
  struct overloaded : Ts... {
    using Ts::operator()...;
  };

  mutable std::variant<std::monostate, std::ostream*, const DoutPrefixProvider*> log;
  std::string prefix;

public:
  LogOut() : log(std::monostate{}) {}
  LogOut(std::nullptr_t) : log(std::monostate{}) {}
  LogOut(std::ostream& m) : log(&m) {}
  LogOut(const DoutPrefixProvider* dpp)
    : log(dpp) {
    if (!dpp || !dpp->get_cct()->_conf->rgw_copious_policy_logging) {
      log = std::monostate{};
    } else {
      std::ostringstream ostr;
      dpp->gen_prefix(ostr);
      prefix = std::move(ostr).str();
    }
  }

  operator bool() const { return !std::holds_alternative<std::monostate>(log); };
  void vformat(fmt::string_view fmt, fmt::format_args args) const {
    std::visit(
        overloaded{
            [](std::monostate) {},
            [&fmt, &args](std::ostream* o) {
              assert(o); // We're constructing from a reference so `o` can't be null.
              fmt::vprint(*o, fmt, args);
              *o << std::endl;
            },
            [&fmt, &args, this](const DoutPrefixProvider* dpp) {
              assert(dpp); // If we're given null, we switch to monostate

              // The user has explicitly turned on policy logging, so
              // we don't bother with the conditional logging
              // business.
              ceph::logging::StringEntry e(0, ceph_subsys_rgw, prefix);
              fmt::vformat_to(e.get_inserter(), fmt, args);
              dpp->get_cct()->_log->submit_entry(std::move(e));
              return;
            }
            }, log);
  }
  template <typename... Args>
  void format(fmt::format_string<Args...> fmt, Args&&... args) const
  {
    vformat(fmt, fmt::make_format_args(args...));
  }
};


// 一个条件绑定一个环境键和一组候选值，同一语句内的条件要全部成立。
struct Condition {
  // 操作符决定比较方式、类型转换以及缺键时的特殊规则。
  TokenID op;
  // Originally I was going to use a perfect hash table, but Marcus
  // says keys are to be added at run-time not compile time.

  // In future development, use symbol internment.
  // 保存输入中的完整键名，求值时按原文查找请求环境。
  std::string key;
  // 普通条件带此后缀时允许请求省略对应键。
  bool ifexists = false;
  // 发现变量引用后按条件整体标记，求值时从末项提取变量名。
  bool isruntime = false; //Is evaluated during run-time
  // Much to my annoyance there is no actual way to do this in a
  // typed way that is compatible with AWS. I know this because I've
  // seen examples where the same value is used as a string in one
  // context and a date in another.
  // 保留候选的文本形式及顺序，到比较时再按操作符解释。
  std::vector<std::string> vals;

  // 默认构造未指定操作符，求值前需填入具体条件。
  Condition() = default;
  // 从解析回调给出的字节范围复制键名，并继承操作符上的缺键标志。
  Condition(TokenID op, const char* s, std::size_t len, bool ifexists)
    : op(op), key(s, len), ifexists(ifexists) {}
  // 用本次请求环境判断条件是否成立，结果只影响所属语句。
  bool eval(const Environment& e, const LogOut& eval_log) const;

  // 转换数值要求输入被完整消费，避免把带单位的字符串当作纯数字。
  static boost::optional<double> as_number(const std::string& s) {
    std::size_t p = 0;

    try {
      // 记录数值结束位置，后面还有字符时放弃该值。
      double d = std::stod(s, &p);
      if (p < s.length()) {
	return boost::none;
      }

      return d;
    // 无法转换或数值超出范围时返回空值，由比较器区分请求侧和策略侧。
    } catch (const std::logic_error& e) {
      return boost::none;
    }
  }

  // 日期可写成纪元秒数，也可写成带日期分隔符的时间文本。
  static std::optional<ceph::real_time> as_date(const std::string& s) {
    std::size_t p = 0;

    try {
      double d = std::stod(s, &p);
      // 整串为数值时，将整数秒和小数部分换算出的纳秒相加。
      if (p == s.length()) {
	return ceph::real_time(
	  std::chrono::seconds(static_cast<uint64_t>(d)) +
	  std::chrono::nanoseconds(
	    static_cast<uint64_t>((d - static_cast<uint64_t>(d))
				  * 1000000000)));
      }

      // 数值只消费了前缀时，用完整原文做严格的日期解析。
      return from_iso_8601(std::string_view(s), ceph::iso_8601_mode::strict);
    // 数值转换直接抛错时返回空值，不进入日期格式解析。
    } catch (const std::logic_error& e) {
      return std::nullopt;
    }
  }

  // 布尔条件按文本内容判真，转换失败的非空普通字符串也可为真。
  static boost::optional<bool> as_bool(const std::string& s) {
    std::size_t p = 0;

    // 空串和任意大小写的 false 都表示假。
    if (s.empty() || boost::iequals(s, "false")) {
      return false;
    }

    try {
      double d = std::stod(s, &p);
      // 仅完整数值采用数值规则，正负零及非数值浮点量均判假。
      if (p == s.length()) {
	return !((d == +0.0) || (d == -0.0) || std::isnan(d));
      }
    } catch (const std::logic_error& e) {
      // Fallthrough
    }

    // 未被前面规则判假的文本统一为真。
    return true;
  }

  // 将编码文本解为字节串供二进制相等条件比较。
  static boost::optional<ceph::bufferlist> as_binary(const std::string& s) {
    // In a just world
    ceph::bufferlist base64;
    // I could populate a bufferlist
    // 临时缓冲区借用输入字符串的存储，只在本次同步解码中读取。
    base64.push_back(buffer::create_static(
		       s.length(),
		       const_cast<char*>(s.data()))); // Yuck
    // From a base64 encoded std::string.
    ceph::bufferlist bin;

    try {
      // 解码结果写入独立缓冲区，可在输入视图销毁后返回。
      bin.decode_base64(base64);
    // 编码损坏按转换失败处理，不能当作空字节串匹配。
    } catch (const ceph::buffer::malformed_input& e) {
      return boost::none;
    }
    return bin;
  }

  // 接受带可选前缀的两种地址，不能解析时返回空值。
  static boost::optional<MaskedIP> as_network(const std::string& s);


  // 忽略大小写的相等谓词也用于预查策略引用了哪些条件键。
  struct ci_equal_to {
    // 两侧都按完整字符串比较，不展开通配符。
    bool operator ()(const std::string& s1,
		     const std::string& s2) const {
      return boost::iequals(s1, s2);
    }
  };

  // 字符串模式来自策略候选，请求值始终作为待匹配文本。
  struct string_like {
    bool operator ()(const std::string& input,
                     const std::string& pattern) const {
      // 调用通配符接口时把第二个实参调到模式位置。
      return match_wildcards(pattern, input, 0);
    }
  };

  // 前缀查询可一次识别带不同标签名称的同类条件。
  struct ci_starts_with {
    bool operator()(const std::string& s1,
		    const std::string& s2) const {
      // 用查询串作为前缀，忽略大小写检查策略中的文本。
      return boost::istarts_with(s1, s2);
    }
  };

  // 两个只读迭代器限定一个环境键的所有值，结束位置不参与比较。
  using unordered_multimap_it_pair = std::pair<
    std::unordered_multimap<std::string, std::string>::const_iterator,
    std::unordered_multimap<std::string, std::string>::const_iterator>;

  // 全称比较要求每个请求值至少命中一个候选，各值可以命中不同候选。
  template<typename F>
  static bool multimap_all(F&& f,
                           const unordered_multimap_it_pair& it,
                           const std::vector<std::string>& v,
                           const LogOut& eval_log) {
    // 每换一个请求值就重新记账，前一次成功不能覆盖本轮失败。
    for (auto itr = it.first; itr != it.second; itr++) {
      bool matched = false;
      std::string failmatch;
      // 逐项应用谓词，后续不相等的候选不会撤销已有匹配。
      for (const auto& d : v) {
        if (f(itr->second, d)) {
          matched = true;
        } else if (eval_log && failmatch.empty()) {
          failmatch = fmt::format("({}, {})", itr->second, d);
        }
      }
      // 当前请求值没有可匹配项就能判定整个全称条件失败。
      if (!matched) {
        if (failmatch.empty()) {
          eval_log.format("Values matched against were empty.");
        } else {
          eval_log.format("Predicate false for {}", failmatch);
        }
        return false;
      }
    }
    // 遍历结束仍无反例即成立，空请求区间也符合这一规则。
    return true;
  }

  // 存在性比较只要找到一对匹配的请求值和策略值即可。
  template <typename F>
  static bool
  multimap_any(F&& f,
               const unordered_multimap_it_pair& it,
               const std::vector<std::string>& v,
               const LogOut& eval_log) {
    // 外层遍历同名环境值，内层遍历可供选择的候选。
    for (auto itr = it.first; itr != it.second; itr++) {
      for (const auto& d : v) {
        // 首次命中即可停止，无须其余请求值也命中。
        if (f(itr->second, d)) {
          eval_log.format("Predicate true for ({}, {})", itr->second, d);
          return true;
        }
      }
    }
    eval_log.format("No predicate true. Returning false.");
    // 任一侧为空或全部组合都不匹配时失败。
    return false;
  }

  // 否定条件要求所有组合都不匹配，单个不相等的值不足以判真。
  template<typename F>
  static bool multimap_none(F&& f, const unordered_multimap_it_pair& it,
                            const std::vector<std::string>& v,
                            const LogOut& eval_log) {
    // 对每个请求值检查全部候选，任一正向命中就是反例。
    for (auto itr = it.first; itr != it.second; itr++) {
      for (const auto& d : v) {
        if (f(itr->second, d)) {
          eval_log.format("Predicate true for ({}, {})", itr->second, d);
          return false;
        }
      }
    }
    eval_log.format("No predicate true. Returning true.");
    // 候选为空时也没有反例，返回真。
    return true;
  }

  // 对单个请求值做类型转换，再与能转换的候选逐一比较。
  template<typename F, typename X>
  static bool typed_any(F&& f, X&& x, const std::string& c,
                        const std::vector<std::string>& v,
                        const LogOut& eval_log) {
    // 请求值只转换一次，失败时没有可用的左操作数。
    auto xc = x(c);
    if (!xc) {
      eval_log.format("Failed to convert `{}`. Returning false.", c);
      return false;
    }

    // 每个候选独立转换，坏值只跳过本轮。
    for (const auto& d : v) {
      auto xd = x(d);
      if (!xd) {
        eval_log.format("Failed to convert `{}`. Skipping.", d);
        continue;
      }

      // 保持请求值在左侧，大小关系由传入的谓词决定。
      if (f(*xc, *xd)) {
        eval_log.format("Predicate true for ({}, {})", *xc, *xd);
        return true;
      }
    }
    eval_log.format("No predicate true for `{}`. Returning false.", *xc);
    // 候选全部无效时也没有成功比较。
    return false;
  }

  // 类型化否定同样要求请求值有效，不能简单取正向结果的反值。
  template<typename F, typename X>
  static bool typed_none(F&& f, X&& x, const std::string& c,
                         const std::vector<std::string>& v,
                         const LogOut& eval_log) {
    auto xc = x(c);
    // 请求值无效时即使是排除条件也不成立。
    if (!xc) {
      eval_log.format("Failed to convert `{}`. Returning false.", c);
      return false;
    }

    // 只有转换成功的策略值才可能排除当前请求值。
    for (const auto& d : v) {
      auto xd = x(d);
      if (!xd) {
        eval_log.format("Failed to convert `{}`. Skipping.", d);
        continue;
      }

      // 找到一个相等值就推翻否定条件。
      if (f(*xc, *xd)) {
        eval_log.format("Predicate true for ({}, {})", *xc, *xd);
        return false;
      }
    }
    eval_log.format("No predicate true for `{}`. Returning true.", *xc);
    // 请求值有效而候选全被跳过时，仍满足没有命中的要求。
    return true;
  }

  // 按调用方指定的相等或前缀规则查条件键，无需请求环境。
  template <typename F>
  bool has_key_p(const std::string& _key, F p) const {
    return p(key, _key);
  }

  // 预查候选原文中的引用，尚未代入实际请求值。
  template <typename F>
  bool has_val_p(const std::string& _val, F p) const {
    // 任意候选满足谓词就能确认依赖，无需检查其余候选。
    for (auto val : vals) {
      if (p(val, _val))
        return true;
    }
    return false;
  }
};

std::ostream& operator <<(std::ostream& m, const Condition& c);

// 一条语句先限定适用范围，全部匹配后才贡献声明的效果。
struct Statement {
  // 可选语句标识用于区分规则，不参与权限匹配。
  boost::optional<std::string> sid = boost::none;

  // 提供请求身份时，需在正向主体集合中找到匹配项。
  boost::container::flat_set<rgw::auth::Principal> princ;
  // 排除主体优先检查，命中即使整条语句不适用。
  boost::container::flat_set<rgw::auth::Principal> noprinc;

  // Every statement MUST provide an effect. I just initialize it to
  // deny as defensive programming.
  // 未读入效果时保留拒绝初值，只有适用语句才会返回它。
  Effect effect = Effect::Deny;

  // 正向位图初始为空，未置位的动作不能命中。
  Action_t action = 0;
  // 已选中的动作仍可被排除位过滤。
  NotAction_t notaction = 0;

  // 正向资源模式非空时，至少要有一个匹配请求 ARN。
  boost::container::flat_set<ARN> resource;
  // 仅在正向集合为空时走排除资源分支。
  boost::container::flat_set<ARN> notresource;

  // 按解析顺序保留条件，空列表没有额外限制。
  std::vector<Condition> conditions;

  // 返回语句效果或未命中，主体输出可能在资源检查前就已写入。
  Effect eval(const Environment& e,
              boost::optional<const rgw::auth::Identity&> ida,
              std::uint64_t action,
              boost::optional<const ARN&> resource,
              const LogOut& eval_log,
              boost::optional<rgw::auth::Principal>& principal) const;

  // 单独检查主体时用拒绝表示不匹配，完整求值会将其转成跳过。
  Effect eval_principal(
    const Environment& e,
    boost::optional<const rgw::auth::Identity&> ida,
    const LogOut& eval_log,
    boost::optional<rgw::auth::Principal>& principal) const;

  // 仅判断条件合取是否成立，不读取语句的允许或拒绝效果。
  Effect
  eval_conditions(const Environment& e,
                  const LogOut& eval_log) const;
};

std::ostream& operator <<(std::ostream& m, const Statement& s);

// 解析失败时携带输入位置和原因，供设置策略的操作回填请求错误。
struct PolicyParseException : public std::exception {
  // 保存读取器返回的错误码和偏移量。
  rapidjson::ParseResult pr;
  // 异常自己持有消息，解析栈销毁后仍可读取。
  std::string msg;

  // 回调主动终止时选用策略语义错误，其余错误采用解析库说明。
  explicit PolicyParseException(const rapidjson::ParseResult pr,
				const std::string& annotation)
    : pr(pr),
      msg(fmt::format("At character offset {}, {}",
		      pr.Offset(),
		      (pr.Code() == rapidjson::kParseErrorTermination ?
		       annotation :
		       rapidjson::GetParseError_En(pr.Code())))) {}

  // 返回的指针依赖异常对象中的消息存储。
  const char* what() const noexcept override {
    return msg.c_str();
  }
};

// 一份策略同时保留原文和供多次权限检查使用的语句集合。
struct Policy {
  // 桶策略写入属性时使用原文，无需由位图反推通配符。
  std::string text;
  // 输入未指定版本时沿用较早的策略版本。
  Version version = Version::v2008_10_17;
  // 策略级标识独立于各条语句的标识。
  boost::optional<std::string> id = boost::none;

  // 保留语句顺序，完整求值遇到显式拒绝即可停止。
  std::vector<Statement> statements;

  // reject_invalid_principals should be set to
  // `cct->_conf.get_val<bool>("rgw_policy_reject_invalid_principals")`
  // when executing operations that *set* a bucket policy, but should
  // be false when reading a stored bucket policy so as not to break
  // backwards configuration.
  // 构造时同步解析全文，非空租户指针会约束资源账户，失败抛出解析异常。
  Policy(CephContext* cct, const std::string* tenant,
	 std::string text,
	 bool reject_invalid_principals);

  Effect eval(std::ostream& out, const Environment& e,
              boost::optional<const rgw::auth::Identity&> ida,
              std::uint64_t action,
              boost::optional<const ARN&> resource,
              boost::optional<rgw::auth::Principal>& principal) const {
    return eval(e, ida, action, resource, out, principal);
  }

  // 身份和会话策略可省略身份匹配，调用方仍需提供动作及资源。
  Effect eval(const Environment& e,
              boost::optional<const rgw::auth::Identity&> ida,
              std::uint64_t action,
              boost::optional<const ARN&> resource,
              boost::optional<rgw::auth::Principal>& principal) const {
    return eval(e, ida, action, resource, {}, principal);
  }

  // 资源策略入口借用已认证身份，并向调用方返回匹配的主体。
  Effect eval(const DoutPrefixProvider* dpp,
              const Environment& e,
              boost::optional<const rgw::auth::Identity&> ida,
              std::uint64_t action,
              boost::optional<const ARN&> resource,
              boost::optional<rgw::auth::Principal>& principal) const {
      return eval(e, ida, action, resource, dpp, principal);
  }

  // 仅检查主体时要求每条语句的主体检查都通过，空策略返回拒绝。
  Effect eval_principal(
      const Environment& e,
      boost::optional<const rgw::auth::Identity&> ida,
      const LogOut& eval_log,
      boost::optional<rgw::auth::Principal>& principal) const;

  // 单独检查条件时任何一条失败都返回拒绝，空策略也拒绝。
  Effect eval_conditions(const Environment& e,
                         const LogOut& eval_log) const;

  // 预查所有语句是否引用指定条件键，供请求按需补充标签。
  template <typename F>
  bool has_conditional(const std::string& conditional, F p) const {
    // 只要一条语句有匹配键就停止，此时尚未判断语句是否适用。
    for (const auto&s: statements){
      if (std::any_of(s.conditions.begin(), s.conditions.end(),
		      [&](const Condition& c) { return c.has_key_p(conditional, p);}))
	return true;
    }
    return false;
  }

  // 变量引用也能出现在条件右侧，因此还要能按候选内容检索。
  template <typename F>
  bool has_conditional_value(const std::string& conditional, F p) const {
    // 遍历各语句的条件，找到任一符合谓词的候选就返回。
    for (const auto&s: statements){
      if (std::any_of(s.conditions.begin(), s.conditions.end(),
		      [&](const Condition& c) { return c.has_val_p(conditional, p);}))
	    return true;
    }
    return false;
  }

  // 完整键名预查忽略大小写，实际求值仍使用保存的键名。
  bool has_conditional(const std::string& c) const {
    return has_conditional(c, Condition::ci_equal_to());
  }

  // 按前缀发现带具体标签名的条件键。
  bool has_partial_conditional(const std::string& c) const {
    return has_conditional(c, Condition::ci_starts_with());
  }

  // Example: ${s3:ResourceTag}
  // 查找变量引用前缀，使仅在候选中使用的资源标签也能被加载。
  bool has_partial_conditional_value(const std::string& c) const {
    return has_conditional_value(c, Condition::ci_starts_with());
  }

private:

  // 汇总完整语句结果，显式拒绝优先，只有允许语句才更新输出主体。
  Effect eval(const Environment& e,
              boost::optional<const rgw::auth::Identity&> ida,
              std::uint64_t action,
              boost::optional<const ARN&> resource,
              const LogOut& eval_log,
              boost::optional<rgw::auth::Principal>& principal) const;

};

std::ostream& operator <<(std::ostream& m, const Policy& p);
// 用固定环境探测是否存在允许通配主体的语句，供公共访问限制检查。
bool is_public(const Policy& p, const LogOut& eval_log);

// 请求入口按配置选择是否记录探测过程，两条路径都执行公开性判断。
inline bool is_public(const DoutPrefixProvider* dpp, const Policy& p)
{
  bool b = false;
  // 没有请求上下文时无法读取配置，直接用无日志方式求值。
  if (dpp) {
    bool copious_logging = dpp->get_cct()->_conf->rgw_copious_policy_logging;
    b = is_public(p, {copious_logging ? dpp : nullptr});
  } else {
    b = is_public(p, nullptr);
  }
  return b;
}

boost::optional<action_t> parse_action(std::string_view s);
}
}

template <> struct fmt::formatter<rgw::IAM::MaskedIP> : ostream_formatter {};
template <> struct fmt::formatter<rgw::IAM::Condition> : ostream_formatter {};
template <> struct fmt::formatter<rgw::IAM::Statement> : ostream_formatter {};
template <> struct fmt::formatter<rgw::IAM::Policy> : ostream_formatter {};
