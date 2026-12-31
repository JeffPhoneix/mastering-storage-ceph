// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <chrono>
#include <cstddef>
#include <string>
#include <string_view>
#include "common/ceph_time.h"
#include "rgw_sal_fwd.h"

namespace rgw::bucketlogging {

// Per-record input metadata for log_record(). The req_state* overloads populate
// this from the request state; no-req_state callers (e.g. the lifecycle thread)
// build it directly. Non-owning views point into request-lifetime storage.
// 将请求和生命周期任务统一成一条记录的输入，借用的数据须保持到格式化结束。
struct record_input {
  // 源桶提供配置、租户和策略条件，直接传配置的入口要求此指针有效。
  rgw::sal::Bucket* bucket{nullptr};
  // Requester field for Standard records. HTTP callers: assumed-role ARN,
  // account name, or user id. LC callers: the source bucket's owner.
  // std::string (not view) because the populate code builds it in place.
  // 保存拼出的请求者标识，角色请求优先使用调用者 ARN。
  std::string user_or_account;
  // 记录事件发生时间，日志对象取名时另读当前时钟。
  ceph::coarse_real_time time;
  // Object's version id for the record. HTTP callers derive this from the
  // request's object; LC callers pass the pre-deletion instance.
  // 借用对象版本串，生命周期删除可传入删除前保存的版本。
  std::string_view version_id;
  // Where to write the Journal-mode error message on failure. HTTP callers
  // point at s->err.message; no-req_state callers leave it null.
  // 允许 Journal 将失败原因写回请求，后台任务可只接收返回码。
  std::string* journal_err_out{nullptr};

  // Standard-mode-only fields. Views point at request-lifetime storage in
  // req_state / env_map. The four std::string fields below are built in
  // place by the populate code and therefore cannot be views.
  // 从请求开始到采集记录时的毫秒数，尚未包含后续传输时间。
  std::chrono::milliseconds time_elapsed{};
  // 客户端地址取自 REMOTE_ADDR，缺失时输出短横线。
  std::string_view remote_addr;
  // 请求事务标识用于关联同一次访问。
  std::string_view trans_id;
  // HTTP 方法放在引号内的请求行开头。
  std::string_view method;
  // 请求路径与查询参数分开保存，拼接时才决定是否加问号。
  std::string_view request_uri;
  // 无参数时不在路径尾部补分隔符。
  std::string_view request_params;
  // 来源页面取自 HTTP_REFERER。
  std::string_view referrer;
  // 客户端标识在标准记录中单独加引号。
  std::string_view user_agent;
  // HTTPS 协商的密码套件，普通 HTTP 可缺省。
  std::string_view ssl_cipher;
  // TLS 协议版本与密码套件分列输出。
  std::string_view tls_version;
  // 主机名可能需要追加域名，持有拼接后的完整字符串。
  std::string fqdn;          // appended in place with the domain suffix
  // 从请求元数据借用主机标识，区别于请求事务标识。
  std::string_view x_amz_id_2;
  // 保存鉴权解析出的签名版本。
  std::string aws_version;   // written by get_aws_version_and_auth_type
  // 记录签名通过请求头还是查询参数传入。
  std::string auth_type;     // written by get_aws_version_and_auth_type
  // 采集时的 HTTP 状态码，零值在记录中显示为短横线。
  int http_ret{0};
  // S3 错误代码与供调用方阅读的错误消息分开保存。
  std::string_view err_code;
  // 仅依赖 ACL 授权时在对应列输出 Yes。
  bool granted_by_acl{false};

  // For COPY operations (used only with log_source_bucket=true, Standard mode).
  // 借用复制源对象以查找源桶所有者，记录源端时还要求能取得其桶。
  const sal::Object* src_object{nullptr};
  // 复制源端记录直接使用请求提供的源桶名。
  std::string_view src_bucket_name;
};

} // namespace rgw::bucketlogging
