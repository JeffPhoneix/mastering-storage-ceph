// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <list>
#include <string>
#include <string_view>
#include <vector>

#include "common/ceph_json.h"
#include "common/ceph_time.h"

// 保存 IAM 管理和 STS 验证共同使用的身份提供方元数据。
struct RGWOIDCProviderInfo
{
  // 独立保存记录标识，不能假定它等于提供方地址。
  std::string id;
  // 保存配置的签发方地址，生成策略主体时还会去除协议前缀。
  std::string provider_url;
  // 账户级提供方的资源名，全局记录输出时另行构造。
  std::string arn;
  // 保存带毫秒和 UTC 标记的创建时间文本。
  std::string creation_date;
  // 用租户名、账户编号或全局保留值划分记录归属。
  std::string tenant; // tenant-name or account-id
  // STS 在列表非空时据此检查令牌的客户端身份。
  std::vector<std::string> client_ids;
  // 证书校验路径使用的已登记指纹集合。
  std::vector<std::string> thumbprints;

  // 按版本三写入记录，声明最低兼容版本为一。
  void encode(bufferlist& bl) const {
    ENCODE_START(3, 1, bl);
    // 先写标识、地址和原始资源名，不做全局主体转换。
    encode(id, bl);
    encode(provider_url, bl);
    encode(arn, bl);
    // 创建时间与归属之后依次保存客户端列表和指纹列表。
    encode(creation_date, bl);
    encode(tenant, bl);
    encode(client_ids, bl);
    encode(thumbprints, bl);
    ENCODE_FINISH(bl);
  }

  // 从二进制元数据恢复提供方，字段顺序与编码端一致。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(3, bl);
    // 读取持久化的资源名，保留其原始表示。
    decode(id, bl);
    decode(provider_url, bl);
    decode(arn, bl);
    decode(creation_date, bl);
    decode(tenant, bl);
    // 两个字符串列表按位置区分，不能交换读取顺序。
    decode(client_ids, bl);
    decode(thumbprints, bl);
    DECODE_FINISH(bl);
  }

  // 输出供元数据消费者使用的字段，全局主体按地址规范化。
  void dump(Formatter *f) const;
  // 从 JSON 读取已提供的属性，不执行令牌验证。
  void decode_json(JSONObj *obj);
  static std::list<RGWOIDCProviderInfo> generate_test_instances();
};
// 使通用元数据编码接口能够调用此类型的成员函数。
WRITE_CLASS_ENCODER(RGWOIDCProviderInfo)

// Reserved identifier for global OIDC providers (not tied to any account).
// Uses '.' prefix which is invalid in account names and does not conflict with
// metadata separators ('$' for key, ':' for section).
// 使用保留归属值将全局提供方与账户记录区分开。
static constexpr std::string_view global_oidc_id = ".global";

// 仅凭归属字段判定全局范围，不从资源名推断。
inline bool is_global_oidc_provider(const RGWOIDCProviderInfo& info) {
  return info.tenant == global_oidc_id;
}

// Format a timestamp as ISO 8601 for OIDC provider creation_date field.
// 将创建时刻转换为提供方记录所需的 UTC 文本。
std::string format_creation_date(ceph::real_time now);
