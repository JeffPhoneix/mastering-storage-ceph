// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_oidc_provider.h"
#include "rgw_common.h"

#include <cstring>
#include <ctime>

#define dout_subsys ceph_subsys_rgw

// 为创建提供方时写入的时间戳生成带毫秒的 UTC 表示。
std::string format_creation_date(ceph::real_time now)
{
  struct timeval tv;
  // 拆出整秒和秒内微秒，分别格式化。
  ceph::real_clock::to_timeval(now, tv);

  struct tm result;
  // 用线程独立的结果缓冲区取得 UTC 日历时间。
  gmtime_r(&tv.tv_sec, &result);
  char buf[30];
  // 日期和整秒写在前面，后续从字符串末尾追加小数部分。
  strftime(buf, 30, "%Y-%m-%dT%H:%M:%S", &result);
  // 微秒除以一千截断到毫秒，以三位数字和 UTC 标志结尾。
  sprintf(buf + strlen(buf), ".%03dZ", (int)tv.tv_usec / 1000);
  return buf;
}

// 将提供方元数据输出为可供策略引用的表示。
void RGWOIDCProviderInfo::dump(Formatter *f) const
{
  // 保留原始地址，资源名的规范化只影响下方输出。
  encode_json("id", id, f);
  encode_json("provider_url", provider_url, f);
  // 全局提供方按去掉协议前缀的签发方地址参与联邦主体匹配。
  if (is_global_oidc_provider(*this)) {
    // arn == provider url for global providers, but scheme-normalized so the
    // returned value can be used directly as Principal.Federated (trust-policy
    // matching compares against the scheme-stripped issuer).
    encode_json("arn", url_remove_prefix(provider_url), f);
  } else {
    // 账户范围直接输出保存的资源名。
    encode_json("arn", arn, f);
  }
  // 连同归属与创建时间输出客户端和证书校验所需的列表。
  encode_json("creation_date", creation_date, f);
  encode_json("tenant", tenant, f);
  encode_json("client_ids", client_ids, f);
  encode_json("thumbprints", thumbprints, f);
}

// 按字段读取提供方数据，资源名沿用输入表示。
void RGWOIDCProviderInfo::decode_json(JSONObj *obj)
{
  // 分别恢复标识、地址和资源名，不从地址重新推导资源名。
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("provider_url", provider_url, obj);
  JSONDecoder::decode_json("arn", arn, obj);
  // 时间戳按字符串读取，归属字段决定以后是否视为全局记录。
  JSONDecoder::decode_json("creation_date", creation_date, obj);
  JSONDecoder::decode_json("tenant", tenant, obj);
  // 客户端标识与证书指纹分别还原为列表。
  JSONDecoder::decode_json("client_ids", client_ids, obj);
  JSONDecoder::decode_json("thumbprints", thumbprints, obj);
}

std::list<RGWOIDCProviderInfo> RGWOIDCProviderInfo::generate_test_instances()
{
  std::list<RGWOIDCProviderInfo> l;
  RGWOIDCProviderInfo p;
  p.id = "id";
  p.provider_url = "server.example.com";
  p.arn = "arn:aws:iam::acct:oidc-provider/server.example.com";
  p.creation_date = "someday";
  p.client_ids = {"a", "b"};
  p.thumbprints = {"c", "d"};
  l.push_back(std::move(p));
  l.emplace_back();
  return l;
}
