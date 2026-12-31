// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

namespace rgw {
namespace web_idp {

//WebToken contains some claims from the decoded token which are of interest to us.
// 保存已解码的身份声明，结构本身不验证令牌。
struct WebTokenClaims {
  //Subject of the token
  // 主体标识在签发者的范围内解释。
  std::string sub;
  //Intended audience for this token
  // 受众声明描述令牌面向的接收方。
  std::string aud;
  //Issuer of this token
  // 签发者标识给出主体的来源。
  std::string iss;
  //Human-readable id for the resource owner
  // 可读用户名与主体标识分开保存。
  std::string user_name;
  //Client Id
  // 客户端标识保留为独立声明。
  std::string client_id;
  //azp
  // 获授权方单独记录，不能由受众字段直接推定。
  std::string azp;
};

}; /* namespace web_idp */
}; /* namespace rgw */
